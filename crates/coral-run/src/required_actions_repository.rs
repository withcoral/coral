//! Summary-only request evidence. Pages are bounded; shared connection waiters
//! collapse before the page limit. Call only after authorizing in the same snapshot.
use std::collections::HashSet;

use crate::{
    Error, RequiredActionInvoker, RequiredActionKind, RequiredActionRequest, RunId,
    UserRequiredAction,
};
use coral_db::{DatabaseSystem, Transaction, UnixNanos, col, column};
use coral_workspace::{PrincipalKind, UserId, WorkspaceId};
use sea_query::{Alias, Expr, ExprTrait as _, JoinType, Query, SelectStatement, UnionType};

/// One queued request with the waiting Run it is shown with.
pub(crate) struct QueuedEvidence {
    pub workspace: WorkspaceId,
    pub run: RunId,
    pub action: ActionEvidence,
}

pub(crate) struct ActionEvidence {
    pub request: RequiredActionRequest,
    pub first_call_path: String,
    pub last_call_path: String,
    pub provider_label: Option<String>,
    pub request_deadline: i64,
    pub run_deadline: i64,
}

/// The waiting Tool path, absent when empty or when a shared connection spans
/// Invocations of different Tools.
fn shared_call_path<'a>(first: &'a str, last: &'a str) -> Option<&'a str> {
    (first == last && !first.is_empty()).then_some(first)
}

impl ActionEvidence {
    /// The waiting Tool path, empty when a shared connection spans several.
    pub(crate) fn shared_call_path(&self) -> &str {
        shared_call_path(&self.first_call_path, &self.last_call_path).unwrap_or("")
    }
}

fn candidates(now: i64) -> SelectStatement {
    Query::select()
        .from_as(Alias::new("program_run_records"), Alias::new("r"))
        .join_as(
            JoinType::InnerJoin,
            Alias::new("tool_invocations"),
            Alias::new("i"),
            col("i", "workspace_id")
                .eq(col("r", "workspace_id"))
                .and(col("i", "run_id").eq(col("r", "id"))),
        )
        .join_as(
            JoinType::LeftJoin,
            Alias::new("invocation_approvals"),
            Alias::new("a"),
            crate::approval_repository::pending_invocation(),
        )
        .expr_as(col("r", "workspace_id"), Alias::new("workspace"))
        .expr_as(col("r", "id"), Alias::new("run"))
        .expr_as(col("r", "principal_id"), Alias::new("principal_id"))
        .expr_as(col("r", "principal_kind"), Alias::new("principal_kind"))
        .expr_as(
            coral_workspace::history_repository::invoker_deadline(
                column("r", "workspace_id"),
                column("r", "principal_id"),
                column("r", "principal_kind"),
            ),
            Alias::new("authority_deadline"),
        )
        .expr_as(col("i", "call_path"), Alias::new("call_path"))
        .expr_as(col("i", "provider_id"), Alias::new("provider_id"))
        .expr_as(
            coral_provider::history_repository::display_label(
                column("i", "workspace_id"),
                column("i", "provider_id"),
            ),
            Alias::new("provider_label"),
        )
        .expr_as(
            col("r", "deadline_at_unix_nanos"),
            Alias::new("run_deadline"),
        )
        .expr_as(col("a", "id"), Alias::new(RequiredActionRequest::APPROVAL))
        .expr_as(
            col("a", "deadline_at_unix_nanos"),
            Alias::new("approval_deadline"),
        )
        .expr_as(
            col("i", "account_connection_request_id"),
            Alias::new(RequiredActionRequest::CONNECTION),
        )
        .expr_as(
            Expr::case(
                col("r", "principal_kind").eq("user"),
                coral_provider::account::history_repository::pending_connection_deadline(
                    column("i", "workspace_id"),
                    column("r", "principal_id"),
                    column("i", "account_connection_request_id"),
                ),
            )
            .finally(Expr::val(Option::<i64>::None)),
            Alias::new("connection_deadline"),
        )
        .and_where(crate::history_repository::active_run(now))
        .and_where(crate::history_repository::invocation_pending())
        .to_owned()
}
fn requests(candidates: &SelectStatement) -> SelectStatement {
    let branch = |kind: &str, deadline: &str| {
        Query::select()
            .from_subquery(candidates.clone(), Alias::new("candidate"))
            .expr_as(col("candidate", "workspace"), Alias::new("workspace"))
            .expr_as(col("candidate", "run"), Alias::new("run"))
            .expr_as(col("candidate", "principal_id"), Alias::new("principal_id"))
            .expr_as(
                col("candidate", "principal_kind"),
                Alias::new("principal_kind"),
            )
            .expr_as(Expr::val(kind), Alias::new("kind"))
            .expr_as(col("candidate", kind), Alias::new("request"))
            .expr_as(col("candidate", "call_path"), Alias::new("call_path"))
            .expr_as(col("candidate", "provider_id"), Alias::new("provider_id"))
            .expr_as(
                col("candidate", "provider_label"),
                Alias::new("provider_label"),
            )
            .expr_as(col("candidate", "run_deadline"), Alias::new("run_deadline"))
            .expr_as(
                col("candidate", "authority_deadline"),
                Alias::new("authority_deadline"),
            )
            .expr_as(col("candidate", deadline), Alias::new("request_deadline"))
            .and_where(col("candidate", deadline).is_not_null())
            .to_owned()
    };
    let mut requests = branch(RequiredActionRequest::APPROVAL, "approval_deadline");
    requests.union(
        UnionType::All,
        branch(RequiredActionRequest::CONNECTION, "connection_deadline"),
    );
    requests
}

/// Current candidates restricted to `authority`, resolved in the same snapshot.
fn authorized_candidates(
    authority: &coral_workspace::HistoryAuthority,
    now: i64,
) -> SelectStatement {
    let mut candidates = candidates(now);
    crate::history_repository::restrict(&mut candidates, authority);
    candidates
}

/// Earliest expiry of the invoking authority behind a current action,
/// including requests outside loaded pages: the one time-dependent
/// visibility of the queue, since a Run's or a request's deadline changes
/// nothing a reader shows until the loop records it. Scheduling
/// evidence only: reads do not settle requests or renew retention.
pub(crate) async fn next_authority_deadline(
    tx: &mut Transaction<'_>,
    authority: &coral_workspace::HistoryAuthority,
    now: i64,
) -> Result<Option<i64>, Error> {
    let candidates = authorized_candidates(authority, now);
    let (actor,): (Option<i64>,) = tx
        .fetch_optional(
            Query::select()
                .expr(Expr::col(Alias::new("authority_deadline")).min())
                .from_subquery(requests(&candidates), Alias::new("requests"))
                .to_owned(),
        )
        .await?
        .ok_or(Error::RunNotFound)?;
    Ok(actor)
}

/// Each current request once, through the same current-request relation as
/// exact Run summaries.
pub(crate) fn distinct_requests(
    authority: &coral_workspace::HistoryAuthority,
    now: i64,
) -> SelectStatement {
    Query::select()
        .from_subquery(
            requests(&authorized_candidates(authority, now)),
            Alias::new("requests"),
        )
        .columns(["workspace", "kind", "request"].map(Alias::new))
        .distinct()
        .to_owned()
}

fn kind_label(kind: RequiredActionKind) -> &'static str {
    match kind {
        RequiredActionKind::Approval => RequiredActionRequest::APPROVAL,
        RequiredActionKind::AccountConnection => RequiredActionRequest::CONNECTION,
    }
}

/// Counts current requests in SQL, of one kind or every kind.
pub(crate) async fn count(
    tx: &mut Transaction<'_>,
    authority: &coral_workspace::HistoryAuthority,
    kind: Option<RequiredActionKind>,
    now: i64,
) -> Result<i64, Error> {
    let mut query = Query::select();
    query
        .expr(Expr::col(Alias::new("request")).count())
        .from_subquery(distinct_requests(authority, now), Alias::new("identities"));
    if let Some(kind) = kind {
        query.and_where(col("identities", "kind").eq(kind_label(kind)));
    }
    let (count,): (i64,) = tx.fetch_optional(query).await?.ok_or(Error::RunNotFound)?;
    Ok(count)
}

/// Every current request's identity, in a stable order, for the fingerprint of
/// each kind. This reads the caller's whole pending set, unlike the bounded
/// pages here, and returns identities alone, with no exact payload.
pub(crate) async fn current_requests(
    tx: &mut Transaction<'_>,
    authority: &coral_workspace::HistoryAuthority,
    now: i64,
) -> Result<Vec<(WorkspaceId, RequiredActionRequest)>, Error> {
    let rows: Vec<(String, String, String)> = tx
        .fetch_all(
            distinct_requests(authority, now)
                .order_by(Alias::new("workspace"), sea_query::Order::Asc)
                .order_by(Alias::new("kind"), sea_query::Order::Asc)
                .order_by(Alias::new("request"), sea_query::Order::Asc)
                .to_owned(),
        )
        .await?;
    rows.into_iter()
        .map(|(workspace, kind, request)| {
            Ok((
                WorkspaceId::parse(&workspace)?,
                RequiredActionRequest::from_parts(&kind, &request)
                    .ok_or_else(|| Error::CorruptData("invalid action request".into()))?,
            ))
        })
        .collect()
}

fn grouped_requests(workspace: &WorkspaceId, run: &RunId, now: i64) -> SelectStatement {
    let mut candidates = candidates(now);
    candidates
        .and_where(col("r", "workspace_id").eq(workspace.to_string()))
        .and_where(col("r", "id").eq(run.to_string()));
    let fields = [
        "kind",
        "request",
        "provider_label",
        "run_deadline",
        "request_deadline",
    ];
    Query::select()
        .from_subquery(requests(&candidates), Alias::new("requests"))
        .columns(fields.map(Alias::new))
        .expr_as(
            Expr::col(Alias::new("call_path")).min(),
            Alias::new("first_call_path"),
        )
        .expr_as(
            Expr::col(Alias::new("call_path")).max(),
            Alias::new("last_call_path"),
        )
        .group_by_columns(fields.map(Alias::new))
        .to_owned()
}

pub(crate) async fn page(
    tx: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    run: &RunId,
    after: Option<&crate::ActionCursor>,
    now: i64,
    limit: u16,
) -> Result<(Vec<ActionEvidence>, i64, bool), Error> {
    let query = grouped_requests(workspace, run, now);
    let (total,): (i64,) = tx
        .fetch_optional(
            Query::select()
                .expr(Expr::col(Alias::new("request")).count())
                .from_subquery(query.clone(), Alias::new("action_count"))
                .to_owned(),
        )
        .await?
        .ok_or(Error::RunNotFound)?;
    // Seek in the grouped relation, not the live anchor row or a changing ordinal.
    // Resolution/deletion of the cursor request cannot move or invalidate this position.
    let mut window = Query::select();
    window
        .from_subquery(query, Alias::new("actions"))
        .column(sea_query::Asterisk);
    if let Some(after) = after {
        let (kind, id) = (after.0.storage_kind(), after.0.id());
        window.and_where(
            col("actions", "kind").gt(kind).or(col("actions", "kind")
                .eq(kind)
                .and(col("actions", "request").gt(id))),
        );
    }
    window
        .order_by(Alias::new("kind"), sea_query::Order::Asc)
        .order_by(Alias::new("request"), sea_query::Order::Asc)
        .limit(u64::from(limit) + 1);
    let rows: Vec<ActionRow> = tx.fetch_all(window).await?;
    let has_more = rows.len() > usize::from(limit);
    let evidence = rows
        .into_iter()
        .take(usize::from(limit))
        .map(|row| {
            Ok(ActionEvidence {
                request: RequiredActionRequest::from_parts(&row.kind, &row.request)
                    .ok_or_else(|| Error::CorruptData("invalid action request".into()))?,
                first_call_path: row.first_call_path,
                last_call_path: row.last_call_path,
                provider_label: row.provider_label,
                run_deadline: row.run_deadline,
                request_deadline: row.request_deadline,
            })
        })
        .collect::<Result<Vec<_>, Error>>()?;
    Ok((evidence, total, has_more))
}
#[derive(sqlx::FromRow)]
struct ActionRow {
    kind: String,
    request: String,
    first_call_path: String,
    last_call_path: String,
    provider_label: Option<String>,
    run_deadline: i64,
    request_deadline: i64,
}

/// Each current request once, with the waiting Run whose deadline comes first.
/// A shared connection keeps one row however many Runs wait on it.
fn queued_requests(candidates: &SelectStatement) -> SelectStatement {
    let fields = [
        "workspace",
        "kind",
        "request",
        "run",
        "principal_id",
        "principal_kind",
        "provider_id",
        "provider_label",
        "run_deadline",
        "request_deadline",
    ];
    let per_run = Query::select()
        .from_subquery(requests(candidates), Alias::new("requests"))
        .columns(fields.map(Alias::new))
        .expr_as(
            Expr::col(Alias::new("call_path")).min(),
            Alias::new("first_call_path"),
        )
        .expr_as(
            Expr::col(Alias::new("call_path")).max(),
            Alias::new("last_call_path"),
        )
        .group_by_columns(fields.map(Alias::new))
        .to_owned();
    let earlier = Query::select()
        .expr(Expr::val(1))
        .from_subquery(per_run.clone(), Alias::new("other"))
        .and_where(col("other", "workspace").eq(col("chosen", "workspace")))
        .and_where(col("other", "kind").eq(col("chosen", "kind")))
        .and_where(col("other", "request").eq(col("chosen", "request")))
        .and_where(
            col("other", "run_deadline")
                .lt(col("chosen", "run_deadline"))
                .or(col("other", "run_deadline")
                    .eq(col("chosen", "run_deadline"))
                    .and(col("other", "run").lt(col("chosen", "run")))),
        )
        .to_owned();
    Query::select()
        .from_subquery(per_run, Alias::new("chosen"))
        .column(sea_query::Asterisk)
        .expr_as(
            Expr::case(
                col("chosen", "request_deadline").lt(col("chosen", "run_deadline")),
                col("chosen", "request_deadline"),
            )
            .finally(col("chosen", "run_deadline")),
            Alias::new("deadline"),
        )
        .and_where(Expr::exists(earlier).not())
        .to_owned()
}

/// Builds the single-statement multi-User Required Actions query for `users`.
/// Caller ensures `users` is non-empty and deduplicated.
pub(crate) fn for_users_query(
    system: DatabaseSystem,
    users: &[&UserId],
    now: i64,
) -> SelectStatement {
    let mut query = Query::select();
    query
        .from_subquery(queued_requests(&candidates(now)), Alias::new("queue"))
        .expr_as(col("observer", "user_id"), Alias::new("user_id"))
        .expr_as(col("queue", "workspace"), Alias::new("workspace"))
        .expr_as(col("queue", "kind"), Alias::new("kind"))
        .expr_as(col("queue", "request"), Alias::new("request"))
        .expr_as(col("queue", "provider_id"), Alias::new("provider_id"))
        .expr_as(col("queue", "provider_label"), Alias::new("provider_label"))
        .expr_as(
            col("queue", "first_call_path"),
            Alias::new("first_call_path"),
        )
        .expr_as(col("queue", "last_call_path"), Alias::new("last_call_path"))
        .expr_as(col("queue", "principal_kind"), Alias::new("principal_kind"))
        .expr_as(
            Expr::case(
                col("queue", "principal_kind").eq(PrincipalKind::Agent.as_storage_str()),
                coral_workspace::history_repository::agent_label(
                    column("queue", "workspace"),
                    column("queue", "principal_id"),
                ),
            )
            .finally(Expr::val(Option::<String>::None)),
            Alias::new("agent_label"),
        )
        .expr_as(
            coral_workspace::history_repository::workspace_label(column("queue", "workspace")),
            Alias::new("workspace_label"),
        )
        .expr_as(col("queue", "deadline"), Alias::new("deadline"));
    coral_workspace::history_repository::join_action_observers(
        &mut query,
        system,
        users,
        "observer",
        &coral_workspace::history_repository::HistoryColumns {
            workspace: column("queue", "workspace"),
            principal: column("queue", "principal_id"),
            kind: column("queue", "principal_kind"),
        },
    );
    query
        .order_by(column("observer", "user_id"), sea_query::Order::Asc)
        .order_by(column("queue", "deadline"), sea_query::Order::Asc)
        .order_by(column("queue", "kind"), sea_query::Order::Asc)
        .order_by(column("queue", "request"), sea_query::Order::Asc);
    query
}

/// Reads every current Required Action visible to any User in `users` in one
/// statement, applying the same audience and deduplication rules as [`queue`].
pub(crate) async fn for_users(
    tx: &mut Transaction<'_>,
    users: &[UserId],
    now: i64,
) -> Result<Vec<UserRequiredAction>, Error> {
    #[derive(sqlx::FromRow)]
    struct UserActionRow {
        user_id: String,
        workspace: String,
        kind: String,
        request: String,
        provider_id: String,
        provider_label: Option<String>,
        first_call_path: String,
        last_call_path: String,
        principal_kind: String,
        agent_label: Option<String>,
        workspace_label: String,
        deadline: UnixNanos,
    }
    let mut seen = HashSet::with_capacity(users.len());
    let unique: Vec<&UserId> = users
        .iter()
        .filter(|user| seen.insert(user.as_str()))
        .collect();
    if unique.is_empty() {
        return Ok(Vec::new());
    }
    let query = for_users_query(tx.system(), &unique, now);
    let rows: Vec<UserActionRow> = tx.fetch_all(query).await?;
    rows.into_iter()
        .map(|row| {
            let workspace = WorkspaceId::parse(&row.workspace)?;
            let request = RequiredActionRequest::from_parts(&row.kind, &row.request)
                .ok_or_else(|| Error::CorruptData("invalid action request".into()))?;
            let provider_id = coral_provider::ProviderId::parse(&row.provider_id)?;
            let invoker = match PrincipalKind::from_storage_str(&row.principal_kind)? {
                PrincipalKind::User => RequiredActionInvoker::User,
                PrincipalKind::Agent => RequiredActionInvoker::Agent {
                    label: row.agent_label,
                },
            };
            let action_path =
                crate::required_actions::action_path(&workspace, &request, &provider_id);
            Ok(UserRequiredAction {
                user_id: UserId::parse(&row.user_id)?,
                request,
                provider_label: row.provider_label,
                call_path: shared_call_path(&row.first_call_path, &row.last_call_path)
                    .map(str::to_owned),
                invoker,
                workspace_label: row.workspace_label,
                deadline: row.deadline,
                action_path,
            })
        })
        .collect()
}

/// A page of the queue, most urgent first, after `after` = (deadline, request).
/// A `kind` keeps that kind alone.
pub(crate) async fn queue(
    tx: &mut Transaction<'_>,
    authority: &coral_workspace::HistoryAuthority,
    kind: Option<RequiredActionKind>,
    after: Option<(i64, &RequiredActionRequest)>,
    now: i64,
    limit: u16,
) -> Result<(Vec<QueuedEvidence>, bool), Error> {
    #[derive(sqlx::FromRow)]
    struct QueueRow {
        workspace: String,
        run: String,
        kind: String,
        request: String,
        first_call_path: String,
        last_call_path: String,
        provider_label: Option<String>,
        run_deadline: i64,
        request_deadline: i64,
    }
    let mut window = Query::select();
    window
        .from_subquery(
            queued_requests(&authorized_candidates(authority, now)),
            Alias::new("queue"),
        )
        .column(sea_query::Asterisk);
    if let Some(kind) = kind {
        window.and_where(col("queue", "kind").eq(kind_label(kind)));
    }
    // Seek past the position, not the live row: resolving it cannot move the page.
    if let Some((deadline, request)) = after {
        let (kind, id) = (request.storage_kind(), request.id());
        window.and_where(
            col("queue", "deadline")
                .gt(deadline)
                .or(col("queue", "deadline").eq(deadline).and(
                    col("queue", "kind").gt(kind).or(col("queue", "kind")
                        .eq(kind)
                        .and(col("queue", "request").gt(id))),
                )),
        );
    }
    window
        .order_by(Alias::new("deadline"), sea_query::Order::Asc)
        .order_by(Alias::new("kind"), sea_query::Order::Asc)
        .order_by(Alias::new("request"), sea_query::Order::Asc)
        .limit(u64::from(limit) + 1);
    let rows: Vec<QueueRow> = tx.fetch_all(window).await?;
    let has_more = rows.len() > usize::from(limit);
    let queued = rows
        .into_iter()
        .take(usize::from(limit))
        .map(|row| {
            Ok(QueuedEvidence {
                workspace: WorkspaceId::parse(&row.workspace)?,
                run: RunId::parse(&row.run)?,
                action: ActionEvidence {
                    request: RequiredActionRequest::from_parts(&row.kind, &row.request)
                        .ok_or_else(|| Error::CorruptData("invalid action request".into()))?,
                    first_call_path: row.first_call_path,
                    last_call_path: row.last_call_path,
                    provider_label: row.provider_label,
                    run_deadline: row.run_deadline,
                    request_deadline: row.request_deadline,
                },
            })
        })
        .collect::<Result<Vec<_>, Error>>()?;
    Ok((queued, has_more))
}

/// Returns the subset of `requests` that are still non-terminal:
/// - an Approval Request whose row is `pending` and whose Run is still `running`;
/// - an Account Connection Request whose row is `pending`.
///
/// Internal liveness read over Coral-recorded request IDs (never externally
/// influenced); returns only ID presence and grants no authority.
pub(crate) async fn non_terminal_requests(
    tx: &mut Transaction<'_>,
    requests: &[RequiredActionRequest],
) -> Result<HashSet<RequiredActionRequest>, Error> {
    const CHUNK_SIZE: usize = 500;
    let mut approval_ids = Vec::new();
    let mut connection_ids = Vec::new();
    for request in requests {
        match request {
            RequiredActionRequest::InvocationApproval(id) => approval_ids.push(id.clone()),
            RequiredActionRequest::AccountConnection(id) => connection_ids.push(*id),
        }
    }

    let mut non_terminal = HashSet::new();
    for chunk in approval_ids.chunks(CHUNK_SIZE) {
        if chunk.is_empty() {
            continue;
        }
        let values: Vec<String> = chunk.iter().map(ToString::to_string).collect();
        let rows: Vec<(String,)> = tx
            .fetch_all(
                Query::select()
                    .expr(col("a", "id"))
                    .from_as(Alias::new("invocation_approvals"), Alias::new("a"))
                    .join_as(
                        JoinType::InnerJoin,
                        Alias::new("program_run_records"),
                        Alias::new("r"),
                        col("r", "workspace_id")
                            .eq(col("a", "workspace_id"))
                            .and(col("r", "id").eq(col("a", "run_id"))),
                    )
                    .and_where(col("a", "id").is_in(values))
                    .and_where(
                        col("a", "state").eq(crate::approval::ApprovalState::Pending.storage()),
                    )
                    .and_where(crate::history_repository::running())
                    .to_owned(),
            )
            .await?;
        for (id,) in rows {
            non_terminal.insert(RequiredActionRequest::InvocationApproval(
                crate::approval::ApprovalId::parse(&id)?,
            ));
        }
    }

    if !connection_ids.is_empty() {
        let pending_connections =
            coral_provider::account::history_repository::pending_connection_ids_in_transaction(
                tx,
                &connection_ids,
            )
            .await
            .map_err(Error::Provider)?;
        for id in pending_connections {
            non_terminal.insert(RequiredActionRequest::AccountConnection(id));
        }
    }

    Ok(non_terminal)
}
