//! Source/arguments/result-free execution summaries for the activity hierarchy.
use std::collections::HashMap;

use crate::{Error, InvocationId, InvocationResultKind, RunId, RunModule, RunState};
use coral_workspace::{HistoryAuthority, WorkspaceId};

/// Typed Invocation lifecycle, independent of its ended outcome.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InvocationStatus {
    /// Admitted but not dispatched.
    Pending,
    /// Durable Policy Enforcement Point crossed.
    Dispatching,
    /// Durable outcome recorded.
    Ended,
}

impl InvocationStatus {
    pub(crate) const fn as_storage_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Dispatching => "dispatching",
            Self::Ended => "ended",
        }
    }

    pub(crate) fn from_storage_str(value: &str) -> Result<Self, Error> {
        match value {
            "pending" => Ok(Self::Pending),
            "dispatching" => Ok(Self::Dispatching),
            "ended" => Ok(Self::Ended),
            _ => Err(Error::CorruptData("invalid Invocation state".into())),
        }
    }
}
/// The kind of Tool an Invocation called. A Built-in Tool is a Provider
/// Tool of the Built-in Provider.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ToolKind {
    /// A Provider Tool, which Coral dispatches to its Provider.
    Provider,
    /// A Private Tool, whose body Coral performs in the Program.
    Private,
    /// A Shared Tool, whose body Coral performs in the Program.
    Shared {
        /// The Shared Tool Revision the Run linked, which the call ran.
        revision: u64,
    },
}
/// The performed call whose body made an Invocation, in the same Run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InvocationParent {
    /// Stable Invocation identity.
    pub id: InvocationId,
    /// Retained Program call path.
    pub call_path: String,
    /// The kind of Tool it called.
    pub tool_kind: ToolKind,
}
/// Source-free Run summary.
#[derive(Clone, Debug)]
pub struct RunSummary {
    /// Current Workspace display label, independent of its stable identity.
    pub workspace_label: String,
    /// Safe retained Agent label, absent for User work.
    pub agent_label: Option<String>,
    /// Current authorized action window, absent when this history query did not request it.
    /// A present empty page means no actions in that window, not unavailable evidence.
    pub action_page: Option<crate::ActionPage>,
    /// Net retained UTF-8 payload bytes: returned output minus Tool Results.
    /// Absent while running or when an Invocation result is indeterminate.
    pub context_impact_bytes: Option<i64>,
    /// Accountable invoking Principal, also selecting exact child history attribution.
    pub principal: coral_workspace::Principal,
    /// Owning Workspace.
    pub workspace: WorkspaceId,
    /// Stable Run identity.
    pub id: RunId,
    /// Current state.
    pub state: RunState,
    /// Durable admission time.
    pub started_at: i64,
    /// When the Run's execution started; absent while it waits to start, and on
    /// a Run that ended before it started.
    pub execution_started_at: Option<coral_db::UnixNanos>,
    /// Terminal time if ended.
    pub ended_at: Option<i64>,
    /// Elapsed nanoseconds at the page sample time.
    pub duration: i64,
    /// Current human work exists.
    pub requires_action: bool,
    /// W3C Run Trace identifier; absent when no valid Run Trace was stored.
    pub trace_id: Option<coral_telemetry::TraceId>,
}
/// Arguments/result-free Invocation summary.
#[derive(Clone, Debug)]
pub struct InvocationSummary {
    /// Negative retained Tool Result bytes; absent before completion or on uncertainty.
    pub context_impact_bytes: Option<i64>,
    /// Accountable caller, independent of a reviewer or credential owner.
    pub principal: coral_workspace::Principal,
    /// Durable dispatch time, absent before dispatch.
    pub dispatched_at: Option<i64>,
    /// Owning Workspace.
    pub workspace: WorkspaceId,
    /// Stable Invocation identity.
    pub id: InvocationId,
    /// Enclosing Run.
    pub run: RunId,
    /// Retained Provider identity.
    pub provider: coral_provider::ProviderId,
    /// Retained Tool key.
    pub tool: String,
    /// Retained Program call path.
    pub call_path: String,
    /// The kind of Tool it called.
    pub tool_kind: ToolKind,
    /// The call whose body made it; absent for the Program's own calls and
    /// for those a module's top-level code made.
    pub parent: Option<InvocationParent>,
    /// Native lifecycle state.
    pub state: InvocationStatus,
    /// Native ended outcome kind.
    pub outcome: Option<InvocationResultKind>,
    /// Admission time, before gates.
    pub started_at: i64,
    /// Terminal time if ended.
    pub ended_at: Option<i64>,
    /// Elapsed nanoseconds at the page sample time.
    pub duration: i64,
    /// Current human work exists.
    pub requires_action: bool,
    /// Where authored source made the call, when recorded.
    pub source_location: Option<crate::SourceLocation>,
}
/// The summaries of one page's Runs, read in one statement.
pub struct RunSummaries(pub(crate) HashMap<(WorkspaceId, RunId), RunSummary>);

impl RunSummaries {
    /// The summary of the Run `id` in `workspace`.
    /// # Errors
    /// [`Error::RunNotFound`] for a Run the read did not name or that its
    /// authority does not cover.
    pub fn of(&self, workspace: &WorkspaceId, id: &RunId) -> Result<RunSummary, Error> {
        self.0
            .get(&(workspace.clone(), id.clone()))
            .cloned()
            .ok_or(Error::RunNotFound)
    }
}

impl RunModule {
    /// Joins an upper owner's authorized snapshot for one page's source-free Run
    /// summaries, read in one statement; `runs` is at most one page of 100 Runs.
    /// # Errors
    /// Returns a persistence failure; each absent or unauthorized Run
    /// answers [`Error::RunNotFound`] from [`RunSummaries::of`].
    pub async fn summaries_in_transaction<'a>(
        &self,
        tx: &mut coral_db::Transaction<'_>,
        authority: &HistoryAuthority,
        runs: impl IntoIterator<Item = (&'a WorkspaceId, &'a RunId)>,
    ) -> Result<RunSummaries, Error> {
        crate::history_repository::run_summaries(tx, authority, runs, self.now()).await
    }
}
