use std::fmt;

use coral_db::UnixNanos;
use coral_workspace::{Principal, WorkspaceId};
use regex_syntax::hir::{ClassUnicode, ClassUnicodeRange};

use crate::Error;

/// Maximum number of Unicode scalar values in one Task intent.
pub const TASK_INTENT_MAX_CHARS: usize = 80;

/// Maximum number of Unicode scalar values in one stored intent, as the
/// database column constrains it.
pub(crate) const TASK_INTENT_STORED_MAX_CHARS: usize = 4096;

/// Maximum number of Unicode scalar values in optional Task completion feedback.
pub const TASK_FEEDBACK_MAX_CHARS: usize = 4096;

/// Whether `value` is non-blank, has no null character and has at most
/// `max_chars` Unicode scalar values.
fn is_bounded_text(value: &str, max_chars: usize) -> bool {
    !value.trim().is_empty() && !value.contains('\0') && value.chars().count() <= max_chars
}

pub(crate) fn validate_feedback(value: &str) -> Result<(), Error> {
    if !is_bounded_text(value, TASK_FEEDBACK_MAX_CHARS) {
        return Err(Error::InvalidInput(format!(
            "task feedback must be non-blank, contain no null character, and be at most {TASK_FEEDBACK_MAX_CHARS} characters"
        )));
    }
    Ok(())
}

/// Stable Coral-generated Task identity: four words from Coral's word list,
/// such as `random-big-business-store`, or the UUID of a Task started before
/// Coral issued words. The text is the stored primary key.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TaskId(String);

impl TaskId {
    /// Draws a fresh identifier. Only a successful insert proves it unused.
    pub(crate) fn generate() -> Result<Self, Error> {
        coral_identifier::generate()
            .map(Self)
            .map_err(|error| Error::IdentifierIssuance(error.to_string()))
    }

    /// Parses a Task identity at an Adapter boundary.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidInput`] unless `value` is four or five lowercase
    /// words joined by hyphens, or a canonical lowercase UUID.
    pub fn parse(value: &str) -> Result<Self, Error> {
        coral_identifier::validate(value)
            .map_err(|error| Error::InvalidInput(format!("task id is invalid: {error}")))?;
        Ok(Self(value.to_string()))
    }

    /// The identifier text, as stored and shown.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TaskId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Bounded declared intent of one Task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskIntent(String);

impl TaskIntent {
    /// Validates a Task intent.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidInput`] when the intent is blank, contains a
    /// null character, or exceeds [`TASK_INTENT_MAX_CHARS`].
    pub fn parse(value: &str) -> Result<Self, Error> {
        if !is_bounded_text(value, TASK_INTENT_MAX_CHARS) {
            return Err(Error::InvalidInput(format!(
                "task intent must be non-blank, contain no null character, and be at most {TASK_INTENT_MAX_CHARS} characters"
            )));
        }
        Ok(Self(value.to_string()))
    }

    /// Decodes a persisted Task or Interaction intent read from storage.
    ///
    /// Accepts up to [`TASK_INTENT_STORED_MAX_CHARS`] characters so a Coral
    /// Instance reads rows written by a newer release whose write limit exceeds
    /// [`TASK_INTENT_MAX_CHARS`] (#4067, #4095).
    ///
    /// # Errors
    ///
    /// Returns [`Error::CorruptData`] when the stored intent is blank, contains
    /// a null character, or exceeds [`TASK_INTENT_STORED_MAX_CHARS`].
    pub(crate) fn from_storage(value: &str) -> Result<Self, Error> {
        if !is_bounded_text(value, TASK_INTENT_STORED_MAX_CHARS) {
            return Err(Error::CorruptData("stored intent is invalid".to_string()));
        }
        Ok(Self(value.to_string()))
    }

    /// Returns the declared intent exactly as accepted.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Fewest characters an Activity intent search accepts.
pub const INTENT_QUERY_MIN_CHARS: usize = 3;
/// Most characters an Activity intent search accepts. This only bounds the
/// input: a query longer than every stored intent matches nothing.
pub const INTENT_QUERY_MAX_CHARS: usize = 1024;

/// A literal Activity search over Task intent and Run submission intent.
///
/// Matching is substring containment that ignores case by Unicode simple case
/// folding, the same on `SQLite` and Postgres under any locale. One character
/// matches one character: `ß` does not match `SS`, and a composed `é` does not
/// match `e` with a combining accent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IntentQuery(Vec<Vec<char>>);

impl IntentQuery {
    /// Trims surrounding whitespace and validates the query.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidInput`] when the trimmed query has fewer than
    /// [`INTENT_QUERY_MIN_CHARS`] or more than [`INTENT_QUERY_MAX_CHARS`]
    /// characters, or contains a null character.
    pub fn parse(value: &str) -> Result<Self, Error> {
        let value = value.trim();
        let length = value.chars().count();
        if !(INTENT_QUERY_MIN_CHARS..=INTENT_QUERY_MAX_CHARS).contains(&length)
            || value.contains('\0')
        {
            return Err(Error::InvalidInput(format!(
                "intent query must be {INTENT_QUERY_MIN_CHARS} to {INTENT_QUERY_MAX_CHARS} characters with no null character"
            )));
        }
        Ok(Self(value.chars().map(case_variants).collect()))
    }

    /// Whether `intent` contains the query.
    #[must_use]
    pub fn matches(&self, intent: &TaskIntent) -> bool {
        let intent: Vec<char> = intent.as_str().chars().collect();
        intent.windows(self.0.len()).any(|window| {
            window
                .iter()
                .zip(&self.0)
                .all(|(character, variants)| variants.contains(character))
        })
    }

    /// Each query character's case variants, the character included.
    pub(crate) fn variants(&self) -> &[Vec<char>] {
        &self.0
    }
}

/// `character` and every character it equals under Unicode simple case folding.
fn case_variants(character: char) -> Vec<char> {
    let mut class = ClassUnicode::new([ClassUnicodeRange::new(character, character)]);
    class.case_fold_simple();
    class
        .ranges()
        .iter()
        .flat_map(|range| range.start()..=range.end())
        .collect()
}

/// The Run submissions of one Task whose intent contains an activity read's
/// intent query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MatchingRuns {
    /// The intent of the earliest matching submission.
    pub intent: TaskIntent,
    /// Matching submissions, the earliest included.
    pub count: u32,
}

/// Terminal Task outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskOutcome {
    /// The declared unit of work succeeded.
    Success,
    /// The declared unit of work failed.
    Failure,
}

impl TaskOutcome {
    pub(crate) const fn as_storage_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Failure => "failure",
        }
    }

    pub(crate) fn from_storage_str(value: &str) -> Result<Self, Error> {
        match value {
            "success" => Ok(Self::Success),
            "failure" => Ok(Self::Failure),
            _ => Err(Error::CorruptData(format!(
                "Task has unrecognized outcome '{value}'"
            ))),
        }
    }
}

/// A Task's summed context impact in one activity snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ContextImpact {
    pub bytes: i64,
    /// A child Run is still running, so `bytes` covers only finished children.
    pub partial: bool,
}

/// Durable Task lifecycle evidence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Task {
    pub(crate) context_impact: Option<ContextImpact>,
    pub(crate) intent_match: Option<bool>,
    pub(crate) matching_runs: Option<MatchingRuns>,
    last_activity_at: UnixNanos,
    id: TaskId,
    workspace_id: WorkspaceId,
    principal: Principal,
    intent: TaskIntent,
    outcome: Option<TaskOutcome>,
    feedback: Option<String>,
    started_at: UnixNanos,
    ended_at: Option<UnixNanos>,
}

/// The ID of a Task Coral found, as a span field.
#[derive(Debug, Clone, Copy)]
pub struct FoundTaskId<'a>(&'a TaskId);

impl<'a> FoundTaskId<'a> {
    /// Marks a [`TaskId`] read from a stored Task row as a safe telemetry ID.
    pub(crate) const fn of_stored_row(id: &'a TaskId) -> Self {
        Self(id)
    }
}

impl fmt::Display for FoundTaskId<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// Only a Task Coral read makes one. A [`TaskId`] a request names is
/// caller text until Coral finds its Task: its words need not be Coral's.
impl coral_telemetry::safe::Identifier for FoundTaskId<'_> {}

impl Task {
    /// The Task's ID as a span field.
    #[must_use]
    pub const fn telemetry_id(&self) -> FoundTaskId<'_> {
        FoundTaskId(&self.id)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "constructs one complete durable Task snapshot"
    )]
    pub(crate) const fn new(
        id: TaskId,
        workspace_id: WorkspaceId,
        principal: Principal,
        intent: TaskIntent,
        outcome: Option<TaskOutcome>,
        feedback: Option<String>,
        started_at: UnixNanos,
        ended_at: Option<UnixNanos>,
    ) -> Self {
        Self {
            context_impact: None,
            intent_match: None,
            matching_runs: None,
            last_activity_at: started_at,
            id,
            workspace_id,
            principal,
            intent,
            outcome,
            feedback,
            started_at,
            ended_at,
        }
    }

    /// Net retained discovery and execution payload impact in an activity snapshot.
    /// Authoring does not participate. While a child Run is running, this sums the
    /// finished children. A child that cannot be measured adds nothing. Absent if
    /// this is not an activity read.
    #[must_use]
    pub fn context_impact_bytes(&self) -> Option<i64> {
        self.context_impact.map(|impact| impact.bytes)
    }

    /// Whether a child Run is still running, so the impact covers only finished
    /// children and will change. False without an impact.
    #[must_use]
    pub fn context_impact_partial(&self) -> bool {
        self.context_impact.is_some_and(|impact| impact.partial)
    }

    /// Whether the Task's own intent contains an activity read's intent query.
    /// False when the read keeps the Task only for its matching Runs. Absent
    /// without a query.
    #[must_use]
    pub const fn intent_matches(&self) -> Option<bool> {
        self.intent_match
    }

    /// The Task's Run submissions that match an activity root read's intent
    /// query, whether or not the Task's own intent does. Absent without a
    /// match or a query.
    #[must_use]
    pub const fn matching_runs(&self) -> Option<&MatchingRuns> {
        self.matching_runs.as_ref()
    }

    /// When the Task last recorded activity of its own, such as an attempt or a Run
    /// submission. A Run's later work does not move it.
    #[must_use]
    pub const fn last_activity_at(&self) -> UnixNanos {
        self.last_activity_at
    }

    pub(crate) const fn with_last_activity_at(mut self, at: UnixNanos) -> Self {
        self.last_activity_at = at;
        self
    }

    /// Returns the Coral-generated stable identity.
    #[must_use]
    pub const fn id(&self) -> &TaskId {
        &self.id
    }

    /// Returns the Workspace confidentiality boundary.
    #[must_use]
    pub const fn workspace_id(&self) -> &WorkspaceId {
        &self.workspace_id
    }

    /// Returns the unchanged accountable Principal attribution.
    #[must_use]
    pub const fn principal(&self) -> &Principal {
        &self.principal
    }

    /// Returns the declared intent.
    #[must_use]
    pub const fn intent(&self) -> &TaskIntent {
        &self.intent
    }

    /// Returns the terminal outcome, or `None` while the Task is active.
    #[must_use]
    pub const fn outcome(&self) -> Option<TaskOutcome> {
        self.outcome
    }

    /// Returns optional completion feedback, private with this Task.
    #[must_use]
    pub fn feedback(&self) -> Option<&str> {
        self.feedback.as_deref()
    }

    /// Returns when Coral durably started the Task.
    #[must_use]
    pub const fn started_at(&self) -> UnixNanos {
        self.started_at
    }

    /// Returns when the terminal outcome committed.
    #[must_use]
    pub const fn ended_at(&self) -> Option<UnixNanos> {
        self.ended_at
    }
}
