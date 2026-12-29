//! Current human-work projection. Request owners supply only safe pending
//! evidence; Run visibility is checked before composing it in one read snapshot.
//! Revisions are content-addressed, not authority or a history of human actions.

use crate::lifecycle::RunRecord;
use coral_db::Transaction;
use coral_workspace::{Principal, PrincipalKind, WorkspaceId};
use sha2::{Digest as _, Sha256};
use std::time::Duration;
use unicode_general_category::{GeneralCategory, get_general_category};

use crate::{Error, approval};

/// Who must act outside the Program runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequiredActor {
    /// Only the User who invoked the Run.
    InvokingUser,
    /// A designated Owner of the Agent's Workspace.
    WorkspaceOwner,
}

/// An opaque request address, granting no inspection or decision authority.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RequiredActionRequest {
    /// A User-private Account connection.
    AccountConnection(coral_provider::account::ConnectionRequestId),
    /// Approval of one exact Invocation, with no arguments or Account details.
    InvocationApproval(approval::ApprovalId),
}

impl RequiredActionRequest {
    pub(crate) const APPROVAL: &str = "approval";
    pub(crate) const CONNECTION: &str = "connection";

    /// Stable kind label shared by cursors and repository rows.
    #[must_use]
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::InvocationApproval(_) => Self::APPROVAL,
            Self::AccountConnection(_) => Self::CONNECTION,
        }
    }

    /// The request's id alone, without its kind.
    #[must_use]
    pub fn id(&self) -> String {
        match self {
            Self::InvocationApproval(id) => id.to_string(),
            Self::AccountConnection(id) => id.to_string(),
        }
    }

    /// Inverse of [`Self::kind`] and [`Self::id`]. `None` for an unknown kind or identity.
    #[must_use]
    pub fn from_parts(kind: &str, id: &str) -> Option<Self> {
        match kind {
            Self::APPROVAL => approval::ApprovalId::parse(id)
                .ok()
                .map(Self::InvocationApproval),
            Self::CONNECTION => coral_provider::account::ConnectionRequestId::parse(id)
                .ok()
                .map(Self::AccountConnection),
            _ => None,
        }
    }

    /// Parses the stable `kind/id` text form, which grants no authority.
    /// # Errors
    /// Rejects malformed request kinds and noncanonical identities.
    pub fn parse(value: &str) -> Result<Self, Error> {
        value
            .split_once('/')
            .and_then(|(kind, id)| Self::from_parts(kind, id))
            .ok_or_else(|| Error::InvalidInput("invalid required action request".into()))
    }

    /// How long a notification of this request waits from first observation.
    /// The invoking User has that long to answer through the assistant's
    /// link before a notification interrupts them. An Agent's Approval
    /// Request waits for no one.
    #[must_use]
    pub const fn notification_delay(&self, principal: PrincipalKind) -> Duration {
        match (self, principal) {
            (Self::InvocationApproval(_), PrincipalKind::Agent) => Duration::ZERO,
            _ => Duration::from_secs(10),
        }
    }
}

impl std::fmt::Display for RequiredActionRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.kind(), self.id())
    }
}

/// One kind of current request, which a queue read can select.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequiredActionKind {
    /// Approval of one exact Invocation.
    Approval,
    /// A User-private Account connection.
    AccountConnection,
}

/// Opaque fingerprint of one caller's current requests of one kind. Equal
/// revisions mean the same requests, whatever their count. It covers identities
/// the caller can already list, so it reveals nothing else and grants no authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequiredActionSetRevision([u8; 32]);

impl std::fmt::Display for RequiredActionSetRevision {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

/// Distinct current requests by kind. A connection request shared by several
/// Runs counts once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequiredActionCounts {
    /// Current Approval Requests.
    pub approvals: i64,
    /// Current Account Connection Requests.
    pub connections: i64,
    /// Changes whenever the set of current Approval Requests changes.
    pub approval_revision: RequiredActionSetRevision,
    /// Changes whenever the set of current Account Connection Requests changes.
    pub connection_revision: RequiredActionSetRevision,
}

impl RequiredActionCounts {
    /// Folds current requests, each once and in a stable order.
    pub(crate) fn of(requests: &[(WorkspaceId, RequiredActionRequest)]) -> Self {
        let tally = |kind: &str| {
            let mut digest = Sha256::new();
            let mut count = 0;
            for (workspace, request) in requests.iter().filter(|(_, r)| r.kind() == kind) {
                digest.update(format!("{workspace}/{request}\n"));
                count += 1;
            }
            (count, RequiredActionSetRevision(digest.finalize().into()))
        };
        let (approvals, approval_revision) = tally(RequiredActionRequest::APPROVAL);
        let (connections, connection_revision) = tally(RequiredActionRequest::CONNECTION);
        Self {
            approvals,
            connections,
            approval_revision,
            connection_revision,
        }
    }

    /// Current requests of every kind.
    #[must_use]
    pub const fn total(&self) -> i64 {
        self.approvals + self.connections
    }
}

/// One visible Request, even if several Invocations wait on it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequiredAction {
    /// Request kind and non-authorizing identifier.
    pub request: RequiredActionRequest,
    /// Actor needed to resolve the request, not authority granted to the observer.
    pub required_actor: RequiredActor,
    /// Request deadline in Unix nanoseconds.
    pub deadline_at_unix_nanos: i64,
    /// Stable, non-secret root-relative Reef path of the page where the person
    /// decides this request: the Approval Request's own address, which opens
    /// it in review, or the invoking User's account page for the Provider for
    /// a connection request. Adapters resolve the Reef origin. Kept short: a
    /// client shows it on one line.
    pub action_path: String,
    /// The waiting Tool's Call Path; absent when one shared connection request
    /// spans Invocations of different Tools.
    pub call_path: Option<String>,
    /// The waiting Tool's Provider display label; absent once the Provider is removed.
    pub provider_label: Option<String>,
}

/// Non-authorizing keyset position in one Run's current action summaries.
/// The addressed request need not remain pending or retained to continue after it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActionCursor(pub(crate) RequiredActionRequest);

impl ActionCursor {
    /// Parses the opaque continuation returned with an action summary window.
    /// # Errors
    /// Rejects malformed request kinds and noncanonical identities.
    pub fn parse(value: &str) -> Result<Self, Error> {
        RequiredActionRequest::parse(value)
            .map(Self)
            .map_err(|_error| Error::InvalidInput("invalid action cursor".into()))
    }
}
impl std::fmt::Display for ActionCursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// Human-only summary of current work, without arguments, source, comments or Accounts.
#[derive(Debug, Clone)]
pub struct ActionSummary {
    /// Opaque, non-authorizing request identity.
    pub request: RequiredActionRequest,
    /// Retained Tool path; empty when a shared connection spans different Tools.
    pub call_path: String,
    /// Current Provider display label, absent after the Provider is removed.
    pub provider_label: Option<String>,
    /// Effective wait deadline for this Run, not the shared connection's lifetime.
    pub deadline_at_unix_nanos: i64,
}

/// One explicitly observed current action window, distinct from unrequested history metadata.
#[derive(Debug, Clone)]
pub struct ActionPage {
    /// At most 100 safe current requests, with shared connections deduplicated.
    pub actions: Vec<ActionSummary>,
    /// Whole-Run current distinct-request count, independent of this window.
    pub total: i64,
    /// Stable request-kind/identity continuation, absent at the end.
    pub next_action: Option<ActionCursor>,
}

/// One current request in the human action queue, shown with a Run that waits on it.
/// A connection request shared by several Runs appears once, with the Run whose
/// deadline comes first.
#[derive(Debug)]
pub struct QueuedAction<R = crate::RunSummary> {
    /// The request and its current summary.
    pub action: ActionSummary,
    /// Safe to show outside Reef, independently of the Run context.
    pub notification: RequiredActionNotification,
    /// Context for the request. Callers that attach their own evidence keep this shape.
    pub run: R,
}

/// Lock-screen content for one current request. Each consumer tracks when
/// it first saw the request and whether it has already notified the User.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequiredActionNotification {
    /// Stable across changes to the waiting Run, labels and deadline.
    pub id: String,
    /// Notification heading.
    pub title: String,
    /// Notification detail.
    pub body: String,
    /// Root-relative Reef path shared with the assistant's link.
    pub action_path: String,
    /// Current effective deadline, for delivery only.
    pub deadline: coral_db::UnixNanos,
    /// Wait from first observation while the request stays visible.
    pub delay: Duration,
}

fn approval_path(workspace: &WorkspaceId, id: &approval::ApprovalId) -> String {
    format!("/workspaces/{workspace}/approvals/{id}")
}

fn account_path(workspace: &WorkspaceId, provider: &coral_provider::ProviderId) -> String {
    format!("/workspaces/{workspace}/accounts/{provider}")
}

/// Four labels at most. Even if every byte needs JSON quoting, leave
/// 512 bytes of a 2 KiB message for the fixed text, ID, path and envelope.
fn notification_label(label: &str, fallback: &str) -> String {
    const LIMIT: usize = 192;
    // Keep labels on one line and remove invisible formatting before measuring the text.
    let mut text: String = label
        .chars()
        .filter_map(|c| match get_general_category(c) {
            GeneralCategory::Format => None,
            GeneralCategory::LineSeparator | GeneralCategory::ParagraphSeparator => Some(' '),
            _ => Some(c),
        })
        .skip_while(|c| c.is_whitespace())
        .take(LIMIT + 1)
        .collect();
    if text.is_empty() {
        return fallback.to_owned();
    }
    if text.len() > LIMIT {
        text.truncate(text.floor_char_boundary(LIMIT - '…'.len_utf8()));
        text.push('…');
    }
    text
}

/// Keeps a label on one line, removes invisible formatting, and bounds it to
/// `max_chars` Unicode scalar values. Returns `None` when the cleaned text is empty.
fn notification_title_part(label: &str, max_chars: usize) -> Option<String> {
    let cleaned: String = label
        .chars()
        .filter_map(|c| match get_general_category(c) {
            GeneralCategory::Format => None,
            GeneralCategory::LineSeparator | GeneralCategory::ParagraphSeparator => Some(' '),
            _ => Some(c),
        })
        .skip_while(|c| c.is_whitespace())
        .take(max_chars + 1)
        .collect();
    let trimmed = cleaned.trim_end();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.chars().count() > max_chars {
        let mut truncated: String = trimmed.chars().take(max_chars.saturating_sub(1)).collect();
        while truncated.ends_with(char::is_whitespace) {
            truncated.pop();
        }
        truncated.push('…');
        Some(truncated)
    } else {
        Some(trimmed.to_owned())
    }
}

#[derive(Clone, Copy)]
struct NotificationSource<'a> {
    workspace_id: &'a WorkspaceId,
    workspace_label: &'a str,
    principal: PrincipalKind,
    agent_label: Option<&'a str>,
    provider: &'a coral_provider::ProviderId,
}

fn notification(
    action: &ActionSummary,
    source: NotificationSource<'_>,
) -> RequiredActionNotification {
    const MAX_TITLE_CHARS: usize = 39;
    let raw_provider = action.provider_label.as_deref().unwrap_or_default();
    let provider_label = notification_label(raw_provider, "Provider");
    let workspace = notification_label(source.workspace_label, "Workspace");
    let (title, body, action_path) = match &action.request {
        RequiredActionRequest::InvocationApproval(id) => {
            const AGENT_SUFFIX: &str = " needs approval";
            let title = match source.principal {
                PrincipalKind::User => "Approve tool call".to_owned(),
                PrincipalKind::Agent => {
                    let max_agent = MAX_TITLE_CHARS - AGENT_SUFFIX.chars().count();
                    match notification_title_part(source.agent_label.unwrap_or_default(), max_agent)
                    {
                        Some(agent) => format!("{agent}{AGENT_SUFFIX}"),
                        None => "An agent needs approval".to_owned(),
                    }
                }
            };
            let tool = action
                .call_path
                .strip_prefix("coral.providers.")
                .unwrap_or(&action.call_path);
            (
                title,
                format!(
                    "{provider_label}: {} · {workspace}",
                    notification_label(tool, "tool call")
                ),
                approval_path(source.workspace_id, id),
            )
        }
        RequiredActionRequest::AccountConnection(_) => {
            const CONNECT_PREFIX: &str = "Connect ";
            let max_provider = MAX_TITLE_CHARS - CONNECT_PREFIX.chars().count();
            let title = match notification_title_part(raw_provider, max_provider) {
                Some(provider) => format!("{CONNECT_PREFIX}{provider}"),
                None => "Connect an account".to_owned(),
            };
            (
                title,
                format!("In {workspace}"),
                account_path(source.workspace_id, source.provider),
            )
        }
    };
    RequiredActionNotification {
        id: format!("{}/{}", source.workspace_id, action.request),
        title,
        body,
        action_path,
        deadline: coral_db::UnixNanos::new(action.deadline_at_unix_nanos),
        delay: action.request.notification_delay(source.principal),
    }
}

impl RequiredActionNotification {
    /// Recheck one request for one recipient in the caller's send snapshot:
    /// the User's own request, or an Agent's Approval Request in a Workspace
    /// the User owns. Only the queue's safe labels and path leave this module.
    /// # Errors
    /// A failed read is not evidence that the request left the queue.
    pub async fn current_in_transaction(
        tx: &mut Transaction<'_>,
        user: &coral_workspace::UserId,
        workspace: &WorkspaceId,
        request: &RequiredActionRequest,
        now: coral_db::UnixNanos,
    ) -> Result<Option<Self>, Error> {
        let Some(row) =
            crate::required_actions_repository::notified_request(tx, user, workspace, request, now)
                .await?
        else {
            return Ok(None);
        };
        Ok(Some(notification(
            &summary(row.action),
            NotificationSource {
                workspace_id: workspace,
                workspace_label: &row.workspace_label,
                principal: row.principal,
                agent_label: row.agent_label.as_deref(),
                provider: &row.provider,
            },
        )))
    }
}

/// Non-authorizing position in the deadline-ordered queue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueCursor {
    deadline_at_unix_nanos: i64,
    request: RequiredActionRequest,
}

impl QueueCursor {
    /// Parses the opaque continuation returned with a queue page.
    /// # Errors
    /// Rejects malformed positions.
    pub fn parse(value: &str) -> Result<Self, Error> {
        value
            .split_once('/')
            .and_then(|(deadline, request)| {
                Some(Self {
                    deadline_at_unix_nanos: deadline.parse().ok()?,
                    request: RequiredActionRequest::parse(request).ok()?,
                })
            })
            .ok_or_else(|| Error::InvalidInput("invalid action queue cursor".into()))
    }
}

impl std::fmt::Display for QueueCursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.deadline_at_unix_nanos, self.request)
    }
}

/// Bounded human action queue: one entry per current request, most urgent first.
#[derive(Debug)]
pub struct RequiredActions<R = crate::RunSummary> {
    /// Distinct current requests of the selected kind across the complete
    /// authorized scope, not this page.
    pub action_count: i64,
    /// This page, ordered by deadline.
    pub actions: Vec<QueuedAction<R>>,
    /// Continuation after this page, absent at the end.
    pub next: Option<QueueCursor>,
}

impl crate::RunModule {
    /// Counts distinct requests by kind, with each kind's revision, without
    /// loading Runs or exact evidence.
    /// # Errors
    /// Rejects Agent callers and inaccessible scopes.
    pub async fn required_action_counts(
        &self,
        actor: &coral_workspace::AuthenticatedPrincipal,
        workspace: Option<&coral_workspace::WorkspaceId>,
    ) -> Result<RequiredActionCounts, Error> {
        let mut tx = self.shared.database.begin_read_snapshot().await?;
        let authority = self
            .shared
            .workspaces
            .action_history_authority_in_transaction(&mut tx, actor, workspace)
            .await?;
        let requests =
            crate::required_actions_repository::current_requests(&mut tx, &authority, self.now())
                .await?;
        let counts = RequiredActionCounts::of(&requests);
        tx.commit().await?;
        Ok(counts)
    }

    /// Collects the caller's current notifications across all Workspaces.
    /// One snapshot and one instant keep both the queue and time-dependent
    /// visibility fixed across pages. Release the snapshot before delivery.
    /// # Errors
    /// Rejects Agent callers and returns no partial list on a failed read.
    pub async fn required_action_notifications(
        &self,
        actor: &coral_workspace::AuthenticatedPrincipal,
    ) -> Result<Vec<RequiredActionNotification>, Error> {
        let mut tx = self.shared.database.begin_read_snapshot().await?;
        let authority = self
            .shared
            .workspaces
            .action_history_authority_in_transaction(&mut tx, actor, None)
            .await?;
        let now = self.now();
        let mut notifications = Vec::new();
        let mut after = None;
        loop {
            let (actions, next) =
                queue_page(&mut tx, &authority, None, after.as_ref(), 100, now).await?;
            notifications.extend(actions.into_iter().map(|entry| entry.notification));
            let Some(cursor) = next else { break };
            after = Some(cursor);
            #[cfg(test)]
            self.execution_observer
                .before_next_notification_page()
                .await;
        }
        tx.commit().await?;
        Ok(notifications)
    }

    /// Lists own actions and Agent approvals across currently authorized Workspaces,
    /// one entry per request, most urgent first. Selection and count share the
    /// caller's snapshot, where `authority` came from
    /// `action_history_authority_in_transaction`. A `kind` selects that kind alone,
    /// for the list and its count, and `after` continues only a read of the same
    /// kind. No arguments are loaded.
    /// # Errors
    /// Rejects page sizes outside 1–100.
    pub async fn required_actions_in_transaction(
        &self,
        tx: &mut Transaction<'_>,
        authority: &coral_workspace::HistoryAuthority,
        kind: Option<RequiredActionKind>,
        after: Option<&QueueCursor>,
        limit: u16,
    ) -> Result<RequiredActions, Error> {
        if !(1..=100).contains(&limit) {
            return Err(Error::InvalidInput("invalid action page size".into()));
        }
        let now = self.now();
        let action_count =
            crate::required_actions_repository::count(tx, authority, kind, now).await?;
        let (actions, next) = queue_page(tx, authority, kind, after, limit, now).await?;
        Ok(RequiredActions {
            action_count,
            actions,
            next,
        })
    }
}

/// The queue and notification snapshot share selection, ordering and summaries.
/// Only the paged queue needs a total.
async fn queue_page(
    tx: &mut Transaction<'_>,
    authority: &coral_workspace::HistoryAuthority,
    kind: Option<RequiredActionKind>,
    after: Option<&QueueCursor>,
    limit: u16,
    now: i64,
) -> Result<(Vec<QueuedAction>, Option<QueueCursor>), Error> {
    let (rows, has_more) = crate::required_actions_repository::queue(
        tx,
        authority,
        kind,
        after.map(|cursor| (cursor.deadline_at_unix_nanos, &cursor.request)),
        now,
        limit,
    )
    .await?;
    let runs = crate::history_repository::run_summaries(
        tx,
        authority,
        rows.iter().map(|row| (&row.workspace, &row.run)),
        now,
    )
    .await?;
    let actions = rows
        .into_iter()
        .map(|row| {
            let run = runs.of(&row.workspace, &row.run)?;
            let action = summary(row.action);
            Ok(QueuedAction {
                notification: notification(
                    &action,
                    NotificationSource {
                        workspace_id: &run.workspace,
                        workspace_label: &run.workspace_label,
                        principal: run.principal.kind(),
                        agent_label: run.agent_label.as_deref(),
                        provider: &row.provider,
                    },
                ),
                run,
                action,
            })
        })
        .collect::<Result<Vec<_>, Error>>()?;
    let next = actions.last().filter(|_| has_more).map(|last| QueueCursor {
        deadline_at_unix_nanos: last.action.deadline_at_unix_nanos,
        request: last.action.request.clone(),
    });
    Ok((actions, next))
}

fn summary(row: crate::required_actions_repository::ActionEvidence) -> ActionSummary {
    ActionSummary {
        call_path: row.shared_call_path().to_owned(),
        request: row.request,
        provider_label: row.provider_label,
        deadline_at_unix_nanos: row.request_deadline.min(row.run_deadline),
    }
}

/// Populate bounded cards only after exact Run authorization in this snapshot.
pub(crate) async fn populate_summaries(
    tx: &mut Transaction<'_>,
    run: &mut crate::RunSummary,
    after: Option<&ActionCursor>,
    now: i64,
) -> Result<(), Error> {
    let (evidence, total, has_more) =
        crate::required_actions_repository::page(tx, &run.workspace, &run.id, after, now, 100)
            .await?;
    run.requires_action = total > 0;
    let actions: Vec<_> = evidence.into_iter().map(summary).collect();
    let next_action = actions
        .last()
        .filter(|_| has_more)
        .map(|action| ActionCursor(action.request.clone()));
    run.action_page = Some(ActionPage {
        actions,
        total,
        next_action,
    });
    Ok(())
}

/// Whether the Run still takes human actions, as recorded: running. A Run
/// past its deadline keeps its actions until its loop or the sweeper records
/// the timeout; readers never derive it from the clock.
pub(crate) fn run_accepts_actions(run: &RunRecord) -> bool {
    !run.state.is_terminal()
}

/// The Run's current actions as recorded, each with its deadline. `now`
/// dates only the invoking authority, whose expiry is the one time-dependent
/// visibility here.
pub(crate) async fn snapshot(
    tx: &mut Transaction<'_>,
    run: &RunRecord,
    observer: &Principal,
    now: i64,
) -> Result<Vec<RequiredAction>, Error> {
    if !run_accepts_actions(run)
        || !crate::history_repository::invoking_authority_current(tx, run, now).await?
    {
        return Ok(Vec::new());
    }
    let required_actor = match run.principal.kind() {
        PrincipalKind::User => RequiredActor::InvokingUser,
        PrincipalKind::Agent => RequiredActor::WorkspaceOwner,
    };
    let mut actions = Vec::new();
    for (id, deadline) in approval::pending_for_run(tx, run).await? {
        let action_path = approval_path(&run.workspace_id, &id);
        actions.push(RequiredAction {
            request: RequiredActionRequest::InvocationApproval(id),
            required_actor,
            deadline_at_unix_nanos: deadline,
            action_path,
            call_path: None,
            provider_label: None,
        });
    }
    if observer.kind() == PrincipalKind::User && observer == &run.principal {
        for id in crate::invocation_repository::connection_requests_for_run(tx, run).await? {
            if let Some(pending) = coral_provider::account::pending_connection_in_transaction(
                tx,
                &run.workspace_id,
                observer,
                id,
            )
            .await?
            {
                // The User connects on their own account page for the Provider.
                let action_path = account_path(&run.workspace_id, &pending.provider_id);
                actions.push(RequiredAction {
                    request: RequiredActionRequest::AccountConnection(id),
                    required_actor: RequiredActor::InvokingUser,
                    deadline_at_unix_nanos: pending.expires_at.get(),
                    action_path,
                    call_path: None,
                    provider_label: None,
                });
            }
        }
    }
    name_waiting_tools(tx, run, now, &mut actions).await?;
    Ok(actions)
}

/// Names each action's waiting Tool and Provider from the Run's Invocation
/// evidence, so the assistant can say what is asked without the arguments.
async fn name_waiting_tools(
    tx: &mut Transaction<'_>,
    run: &RunRecord,
    now: i64,
    actions: &mut [RequiredAction],
) -> Result<(), Error> {
    if actions.is_empty() {
        return Ok(());
    }
    let mut after = None;
    loop {
        let (evidence, _total, has_more) = crate::required_actions_repository::page(
            tx,
            &run.workspace_id,
            &run.id,
            after.as_ref(),
            now,
            100,
        )
        .await?;
        let last = evidence.last().map(|row| ActionCursor(row.request.clone()));
        for row in evidence {
            if let Some(action) = actions
                .iter_mut()
                .find(|action| action.request == row.request)
            {
                let call_path = row.shared_call_path();
                action.call_path = (!call_path.is_empty()).then(|| call_path.to_owned());
                action.provider_label = row.provider_label;
            }
        }
        if !has_more {
            return Ok(());
        }
        after = last;
    }
}

pub(crate) fn revision(actions: &[RequiredAction]) -> [u8; 32] {
    if actions.is_empty() {
        return [0; 32];
    }
    let mut digest = Sha256::new();
    for action in actions {
        let (kind, id) = match &action.request {
            RequiredActionRequest::AccountConnection(id) => (0_u8, id.to_string()),
            RequiredActionRequest::InvocationApproval(id) => (1_u8, id.to_string()),
        };
        digest.update([kind]);
        digest.update(id.as_bytes());
        digest.update(action.deadline_at_unix_nanos.to_be_bytes());
        digest.update([match action.required_actor {
            RequiredActor::InvokingUser => 0,
            RequiredActor::WorkspaceOwner => 1,
        }]);
        // What names the entry is part of it too: a renamed Provider wakes a wait.
        for name in [&action.call_path, &action.provider_label] {
            let name = name.as_deref().unwrap_or_default();
            digest.update((name.len() as u64).to_be_bytes());
            digest.update(name.as_bytes());
        }
    }
    digest.finalize().into()
}
