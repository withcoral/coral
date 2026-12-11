//! Declarative Web Push payload encoding and Required Action Notification copy (ADR 0048).

use coral_db::UnixNanos;
use coral_run::{RequiredActionInvoker, RequiredActionRequest, UserRequiredAction};
use serde::Serialize;

/// The Declarative Web Push marker defined by the specification (`web_push: 8030`).
const DECLARATIVE_WEB_PUSH_MARKER: u16 = 8030;

/// Strict upper bound on plaintext Declarative Web Push JSON bytes (under 2 KB).
pub const MAX_DECLARATIVE_PAYLOAD_BYTES: usize = 2048;

/// Ellipsis appended when a label is cut to fit under [`MAX_DECLARATIVE_PAYLOAD_BYTES`].
const ELLIPSIS: &str = "…";

/// Separator between the action detail and the Workspace label in approval bodies.
const BODY_WORKSPACE_SEPARATOR: &str = " · ";

/// The Reef path opened when a User clicks a test notification.
pub const TEST_NOTIFICATION_PATH: &str = "/settings/notifications";

/// The title shown on a test notification.
pub const TEST_NOTIFICATION_TITLE: &str = "Test notification";

/// The body shown on a test notification.
pub const TEST_NOTIFICATION_BODY: &str = "Notifications are working in this browser.";

/// The tag carried on a test notification.
pub const TEST_NOTIFICATION_TAG: &str = "coral-test";

/// Every kind of Required Action Notification. Naming every kind here keeps the
/// copy table exhaustive: a new Required Action kind fails to compile until its
/// copy row is added.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NotificationKind {
    /// Approval Request for a Run invoked by the recipient User themselves.
    UserApproval,
    /// Approval Request for a Run invoked by a Workspace Agent.
    AgentApproval,
    /// Account Connection Request for the recipient User.
    AccountConnection,
}

/// Safe summary of one Required Action Notification (ADR 0048).
///
/// Holds only labels that Coral owns (Provider, call path, invoker label,
/// Workspace), the deadline, the notification id, and the Reef path. Never
/// holds arguments, comments, source, Account details, intent, or text that a
/// Provider or Program wrote.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NotificationSummary {
    /// Stable notification identifier (also sent as the Web Push `tag`).
    pub notification_id: String,
    /// Which Required Action copy row applies.
    pub kind: NotificationKind,
    /// Current Provider display label, absent if the Provider was removed.
    pub provider_label: Option<String>,
    /// Waiting Tool's Call Path, if applicable.
    pub call_path: Option<String>,
    /// Label of who started the Run (the Agent's name for an Agent's Run).
    pub invoker_label: Option<String>,
    /// Current Workspace display label.
    pub workspace_label: String,
    /// Effective deadline of the Required Action (used for `TTL`, not shown).
    pub deadline: UnixNanos,
    /// Root-relative Reef path that opens the request (`navigate`).
    pub action_path: String,
}

/// Rendered title and body for one Required Action Notification.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NotificationCopy {
    /// Notification title.
    pub title: String,
    /// Notification body.
    pub body: String,
}

impl NotificationSummary {
    /// Builds a safe notification summary from one [`UserRequiredAction`].
    #[must_use]
    pub fn from_required_action(notification_id: String, action: &UserRequiredAction) -> Self {
        let (kind, invoker_label) = match (&action.request, &action.invoker) {
            (RequiredActionRequest::InvocationApproval(_), RequiredActionInvoker::User) => {
                (NotificationKind::UserApproval, None)
            }
            (
                RequiredActionRequest::InvocationApproval(_),
                RequiredActionInvoker::Agent { label },
            ) => (NotificationKind::AgentApproval, label.clone()),
            (
                RequiredActionRequest::AccountConnection(_),
                RequiredActionInvoker::User | RequiredActionInvoker::Agent { .. },
            ) => (NotificationKind::AccountConnection, None),
        };
        Self {
            notification_id,
            kind,
            provider_label: action.provider_label.clone(),
            call_path: action.call_path.clone(),
            invoker_label,
            workspace_label: action.workspace_label.clone(),
            deadline: action.deadline,
            action_path: action.action_path.clone(),
        }
    }

    /// Renders the exact title and body for this Required Action without truncation.
    #[must_use]
    pub fn copy(&self) -> NotificationCopy {
        render_copy(
            self.kind,
            non_empty(self.provider_label.as_deref()),
            non_empty(self.call_path.as_deref()),
            non_empty(self.invoker_label.as_deref()),
            &self.workspace_label,
        )
    }

    /// Encodes the Declarative Web Push JSON payload for this notification,
    /// cutting long labels so the UTF-8 plaintext stays strictly under 2 KB.
    /// # Errors
    /// Returns a JSON serialization error (infallible for string fields).
    pub fn declarative_web_push_json_bytes(&self) -> Result<Vec<u8>, serde_json::Error> {
        let full = self.copy();
        let bytes = DeclarativeWebPushPayload::new(
            &full.title,
            &full.body,
            &self.action_path,
            &self.notification_id,
        )
        .to_json_bytes()?;
        if bytes.len() < MAX_DECLARATIVE_PAYLOAD_BYTES {
            return Ok(bytes);
        }

        // Measure the exact fixed JSON bytes for this kind (envelope, navigate,
        // tag, and static template words) with empty dynamic labels.
        let provider = non_empty(self.provider_label.as_deref()).unwrap_or("");
        let mut call_path = non_empty(self.call_path.as_deref()).unwrap_or("");
        let mut invoker = non_empty(self.invoker_label.as_deref()).unwrap_or("");
        let workspace = self.workspace_label.as_str();

        // Only labels that appear in this kind's copy consume payload bytes.
        match self.kind {
            NotificationKind::UserApproval => {
                invoker = "";
            }
            NotificationKind::AgentApproval => {}
            NotificationKind::AccountConnection => {
                call_path = "";
                invoker = "";
            }
        }

        let label_sizes = [
            json_content_len(provider),
            json_content_len(call_path),
            json_content_len(invoker),
            json_content_len(workspace),
        ];
        let total_label_bytes: usize = label_sizes.iter().sum();
        let overhead = bytes.len().saturating_sub(total_label_bytes);
        let budget = (MAX_DECLARATIVE_PAYLOAD_BYTES - 1).saturating_sub(overhead);

        let caps = allocate_label_budgets(&label_sizes, budget);
        let cut_provider = truncate_json_bytes(provider, caps[0]);
        let cut_call_path = truncate_json_bytes(call_path, caps[1]);
        let cut_invoker = truncate_json_bytes(invoker, caps[2]);
        let cut_workspace = truncate_json_bytes(workspace, caps[3]);

        let mut bounded = render_copy(
            self.kind,
            non_empty(Some(cut_provider.as_str())),
            non_empty(Some(cut_call_path.as_str())),
            non_empty(Some(cut_invoker.as_str())),
            &cut_workspace,
        );

        let mut encoded = DeclarativeWebPushPayload::new(
            &bounded.title,
            &bounded.body,
            &self.action_path,
            &self.notification_id,
        )
        .to_json_bytes()?;

        // Final safety bound if static text + navigate + tag alone left less room.
        if encoded.len() >= MAX_DECLARATIVE_PAYLOAD_BYTES {
            let empty_envelope =
                DeclarativeWebPushPayload::new("", "", &self.action_path, &self.notification_id)
                    .to_json_bytes()?;
            let text_budget =
                (MAX_DECLARATIVE_PAYLOAD_BYTES - 1).saturating_sub(empty_envelope.len());
            let pair_sizes = [
                json_content_len(&bounded.title),
                json_content_len(&bounded.body),
            ];
            let pair_caps = allocate_label_budgets(&pair_sizes, text_budget);
            bounded.title = truncate_json_bytes(&bounded.title, pair_caps[0]);
            bounded.body = truncate_json_bytes(&bounded.body, pair_caps[1]);
            encoded = DeclarativeWebPushPayload::new(
                &bounded.title,
                &bounded.body,
                &self.action_path,
                &self.notification_id,
            )
            .to_json_bytes()?;
        }

        Ok(encoded)
    }
}

fn non_empty(value: Option<&str>) -> Option<&str> {
    value.filter(|text| !text.is_empty())
}

fn render_copy(
    kind: NotificationKind,
    provider: Option<&str>,
    call_path: Option<&str>,
    invoker: Option<&str>,
    workspace: &str,
) -> NotificationCopy {
    match kind {
        NotificationKind::UserApproval => NotificationCopy {
            title: "Approve a tool call".to_owned(),
            body: format_approval_body(provider, call_path, workspace),
        },
        NotificationKind::AgentApproval => NotificationCopy {
            title: match invoker {
                Some(agent_name) => format!("{agent_name} needs approval"),
                None => "An agent needs approval".to_owned(),
            },
            body: format_approval_body(provider, call_path, workspace),
        },
        NotificationKind::AccountConnection => NotificationCopy {
            title: match provider {
                Some(name) => format!("Connect your {name} account"),
                None => "Connect your account".to_owned(),
            },
            body: workspace.to_owned(),
        },
    }
}

fn format_approval_body(
    provider: Option<&str>,
    call_path: Option<&str>,
    workspace: &str,
) -> String {
    let subject = match (provider, call_path) {
        (Some(provider), Some(call_path)) => Some(format!("{provider}: {call_path}")),
        (Some(provider), None) => Some(provider.to_owned()),
        (None, Some(call_path)) => Some(call_path.to_owned()),
        (None, None) => None,
    };
    match (subject, non_empty(Some(workspace))) {
        (Some(subject), Some(workspace)) => {
            format!("{subject}{BODY_WORKSPACE_SEPARATOR}{workspace}")
        }
        (Some(subject), None) => subject,
        (None, Some(workspace)) => workspace.to_owned(),
        (None, None) => String::new(),
    }
}

/// Exact UTF-8 byte length that `ch` occupies inside a JSON string literal.
const fn json_char_len(ch: char) -> usize {
    match ch {
        '"' | '\\' | '\u{0008}' | '\u{000C}' | '\n' | '\r' | '\t' => 2,
        c if (c as u32) < 0x20 => 6,
        c => c.len_utf8(),
    }
}

fn json_content_len(text: &str) -> usize {
    text.chars().map(json_char_len).sum()
}

/// Distributes `budget` across labels using water-filling so short labels keep
/// their full length and only the longest labels are cut.
fn allocate_label_budgets<const N: usize>(sizes: &[usize; N], budget: usize) -> [usize; N] {
    let mut caps = *sizes;
    let total: usize = caps.iter().sum();
    if total <= budget {
        return caps;
    }

    let mut remaining_budget = budget;
    let mut fixed = [false; N];
    loop {
        let active_count = fixed.iter().filter(|is_fixed| !**is_fixed).count();
        if active_count == 0 {
            break;
        }
        let share = remaining_budget / active_count;
        let mut settled_any = false;
        for ((is_fixed, &size), cap) in fixed.iter_mut().zip(sizes.iter()).zip(caps.iter_mut()) {
            if !*is_fixed && size <= share {
                *cap = size;
                remaining_budget = remaining_budget.saturating_sub(size);
                *is_fixed = true;
                settled_any = true;
            }
        }
        if !settled_any {
            let mut extra = remaining_budget % active_count;
            for (is_fixed, cap) in fixed.iter().zip(caps.iter_mut()) {
                if !*is_fixed {
                    let bonus = usize::from(extra > 0);
                    extra = extra.saturating_sub(1);
                    *cap = share + bonus;
                }
            }
            break;
        }
    }
    caps
}

/// Truncates `text` to at most `max_json_bytes` of JSON string content, always
/// cutting at a UTF-8 character boundary and appending `…` when cut and space
/// permits.
fn truncate_json_bytes(text: &str, max_json_bytes: usize) -> String {
    if json_content_len(text) <= max_json_bytes {
        return text.to_owned();
    }
    let append_ellipsis = max_json_bytes >= ELLIPSIS.len();
    let content_limit = if append_ellipsis {
        max_json_bytes - ELLIPSIS.len()
    } else {
        max_json_bytes
    };
    let mut out = String::new();
    let mut used = 0;
    for ch in text.chars() {
        let len = json_char_len(ch);
        if used + len > content_limit {
            break;
        }
        out.push(ch);
        used += len;
    }
    if append_ellipsis {
        out.push_str(ELLIPSIS);
    }
    out
}

/// One Declarative Web Push notification payload.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct DeclarativeWebPushPayload<'a> {
    web_push: u16,
    notification: DeclarativeNotification<'a>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
struct DeclarativeNotification<'a> {
    title: &'a str,
    body: &'a str,
    navigate: &'a str,
    tag: &'a str,
}

impl<'a> DeclarativeWebPushPayload<'a> {
    /// Builds a Declarative Web Push payload for one notification.
    #[must_use]
    pub const fn new(title: &'a str, body: &'a str, navigate: &'a str, tag: &'a str) -> Self {
        Self {
            web_push: DECLARATIVE_WEB_PUSH_MARKER,
            notification: DeclarativeNotification {
                title,
                body,
                navigate,
                tag,
            },
        }
    }

    /// Builds the fixed payload for a test notification.
    #[must_use]
    pub const fn test() -> Self {
        Self::new(
            TEST_NOTIFICATION_TITLE,
            TEST_NOTIFICATION_BODY,
            TEST_NOTIFICATION_PATH,
            TEST_NOTIFICATION_TAG,
        )
    }

    /// Serializes the payload to UTF-8 JSON bytes.
    /// # Errors
    /// Returns a JSON serialization error (infallible for string fields).
    pub fn to_json_bytes(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(self)
    }
}

#[cfg(test)]
mod tests {
    use coral_db::UnixNanos;
    use coral_provider::account::ConnectionRequestId;
    use coral_run::{RequiredActionInvoker, RequiredActionRequest, UserRequiredAction};
    use coral_workspace::UserId;
    use serde_json::Value;

    use super::{MAX_DECLARATIVE_PAYLOAD_BYTES, NotificationCopy, NotificationSummary};

    fn approval_action(invoker: RequiredActionInvoker) -> UserRequiredAction {
        UserRequiredAction {
            user_id: UserId::parse("user:copy-test").expect("user"),
            request: RequiredActionRequest::parse("approval/00000000-0000-4000-8000-000000000001")
                .expect("approval"),
            provider_label: Some("GitHub".to_owned()),
            call_path: Some("coral.providers.github.createIssue".to_owned()),
            invoker,
            workspace_label: "Platform".to_owned(),
            deadline: UnixNanos::new(1_700_000_000_000_000_000),
            action_path: "/workspaces/ws-1/approvals/00000000-0000-4000-8000-000000000001"
                .to_owned(),
        }
    }

    fn connection_action() -> UserRequiredAction {
        let id =
            ConnectionRequestId::parse("00000000-0000-4000-8000-000000000002").expect("connection");
        UserRequiredAction {
            user_id: UserId::parse("user:copy-test").expect("user"),
            request: RequiredActionRequest::AccountConnection(id),
            provider_label: Some("Linear".to_owned()),
            call_path: Some("coral.providers.linear.listIssues".to_owned()),
            invoker: RequiredActionInvoker::User,
            workspace_label: "Engineering".to_owned(),
            deadline: UnixNanos::new(1_700_000_000_000_000_000),
            action_path: "/workspaces/ws-1/accounts/prov-1".to_owned(),
        }
    }

    #[test]
    fn copy_and_declarative_payload_match_every_required_action_kind() {
        struct Case {
            name: &'static str,
            notification_id: &'static str,
            action: UserRequiredAction,
            expected_title: &'static str,
            expected_body: &'static str,
        }

        let cases = [
            Case {
                name: "user approval",
                notification_id: "notif-user-approval",
                action: approval_action(RequiredActionInvoker::User),
                expected_title: "Approve a tool call",
                expected_body: "GitHub: coral.providers.github.createIssue · Platform",
            },
            Case {
                name: "agent approval",
                notification_id: "notif-agent-approval",
                action: approval_action(RequiredActionInvoker::Agent {
                    label: Some("Triage bot".to_owned()),
                }),
                expected_title: "Triage bot needs approval",
                expected_body: "GitHub: coral.providers.github.createIssue · Platform",
            },
            Case {
                name: "account connection",
                notification_id: "notif-account-connection",
                action: connection_action(),
                expected_title: "Connect your Linear account",
                expected_body: "Engineering",
            },
        ];

        for case in cases {
            let summary = NotificationSummary::from_required_action(
                case.notification_id.to_owned(),
                &case.action,
            );
            assert_eq!(
                summary.copy(),
                NotificationCopy {
                    title: case.expected_title.to_owned(),
                    body: case.expected_body.to_owned(),
                },
                "{}",
                case.name
            );

            let bytes = summary.declarative_web_push_json_bytes().expect("encode");
            assert!(bytes.len() < MAX_DECLARATIVE_PAYLOAD_BYTES, "{}", case.name);
            let parsed: Value = serde_json::from_slice(&bytes).expect("json");
            assert_eq!(parsed.get("web_push").and_then(Value::as_u64), Some(8030));
            let notification = parsed
                .get("notification")
                .and_then(Value::as_object)
                .expect("notification");
            assert_eq!(
                notification.get("title").and_then(Value::as_str),
                Some(case.expected_title),
                "{}",
                case.name
            );
            assert_eq!(
                notification.get("body").and_then(Value::as_str),
                Some(case.expected_body),
                "{}",
                case.name
            );
            assert_eq!(
                notification.get("navigate").and_then(Value::as_str),
                Some(case.action.action_path.as_str()),
                "{}",
                case.name
            );
            assert_eq!(
                notification.get("tag").and_then(Value::as_str),
                Some(case.notification_id),
                "{}",
                case.name
            );
            assert!(!notification.contains_key("requireInteraction"));
            assert!(!notification.contains_key("deadline"));
            assert_eq!(notification.len(), 4);
        }
    }

    #[test]
    fn long_labels_are_cut_so_plaintext_payload_stays_under_2kb() {
        struct Case {
            name: &'static str,
            action: UserRequiredAction,
            expected_title_suffix: Option<&'static str>,
            expected_body: Option<&'static str>,
        }

        let approval_with = |provider: String, workspace: String, agent: String| {
            let mut action = approval_action(RequiredActionInvoker::Agent { label: Some(agent) });
            action.provider_label = Some(provider);
            action.workspace_label = workspace;
            action
        };
        let mut long_connection = connection_action();
        long_connection.provider_label = Some("AcmeCloud".repeat(400));

        let cases = [
            Case {
                name: "ascii provider",
                action: approval_with("P".repeat(3000), "ws".to_owned(), "Agent".to_owned()),
                expected_title_suffix: None,
                expected_body: None,
            },
            Case {
                name: "utf8 emoji workspace",
                action: approval_with("GitHub".to_owned(), "🚀".repeat(800), "Agent".to_owned()),
                expected_title_suffix: None,
                expected_body: None,
            },
            Case {
                name: "escaped quotes agent",
                action: approval_with(
                    "GitHub".to_owned(),
                    "Platform".to_owned(),
                    r#""\"#.repeat(900),
                ),
                expected_title_suffix: None,
                expected_body: None,
            },
            Case {
                name: "all labels huge",
                action: approval_with(
                    "Provider".repeat(300),
                    "Workspace".repeat(300),
                    "Agent".repeat(300),
                ),
                expected_title_suffix: None,
                expected_body: None,
            },
            Case {
                name: "account connection long provider",
                action: long_connection,
                expected_title_suffix: Some("… account"),
                expected_body: Some("Engineering"),
            },
        ];

        for case in cases {
            let tag = "00000000-0000-4000-8000-0000000000aa";
            let summary = NotificationSummary::from_required_action(tag.to_owned(), &case.action);
            let bytes = summary
                .declarative_web_push_json_bytes()
                .expect("encode bounded");
            assert!(
                bytes.len() < MAX_DECLARATIVE_PAYLOAD_BYTES,
                "{}: payload len {} reached 2 KB",
                case.name,
                bytes.len()
            );
            let parsed: Value = serde_json::from_slice(&bytes).expect("valid utf8 json");
            let notification = parsed
                .get("notification")
                .and_then(Value::as_object)
                .expect("notification");
            assert_eq!(
                notification.get("navigate").and_then(Value::as_str),
                Some(case.action.action_path.as_str()),
                "{}",
                case.name
            );
            assert_eq!(
                notification.get("tag").and_then(Value::as_str),
                Some(tag),
                "{}",
                case.name
            );
            if let Some(suffix) = case.expected_title_suffix {
                let title = notification
                    .get("title")
                    .and_then(Value::as_str)
                    .expect("title");
                assert!(title.ends_with(suffix), "{}: title {title}", case.name);
            }
            if let Some(body) = case.expected_body {
                assert_eq!(
                    notification.get("body").and_then(Value::as_str),
                    Some(body),
                    "{}",
                    case.name
                );
            }
        }
    }
}
