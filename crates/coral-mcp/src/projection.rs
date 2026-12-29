//! MCP-owned structured results. Serialization and advertisements use the same types.
mod diagnostics;
mod run;

use coral_workspace::TraceId;
use rmcp::model::CallToolResult;
use schemars::{
    JsonSchema, Schema,
    generate::SchemaSettings,
    transform::{RestrictFormats, Transform as _},
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

pub(crate) use run::{
    ExecResult, ObservedRun, Reporter, ShownRequiredActions, handoff_progress, run_update,
    shown_required_actions,
};

/// Every Coral-owned result keeps the SDK's compact JSON text of
/// `structuredContent` as `content[0]`, as both served MCP versions advise.
/// Content-only clients, and clients that show tool errors from `content`,
/// read the same result there. Direct rich blocks follow it.
pub(crate) fn success(value: impl Serialize) -> Result<CallToolResult, ToolFailure> {
    let value = serde_json::to_value(value).map_err(|_error| ToolFailure::internal())?;
    Ok(CallToolResult::structured(value))
}

/// A Coral-owned tool failure, named by the trace of the call that failed.
pub(crate) fn failure(error: &ToolFailure, trace: &TraceId) -> CallToolResult {
    CallToolResult::structured_error(
        serde_json::to_value(TracedFailure {
            code: error.code,
            message: &error.message,
            trace_id: trace.as_str(),
        })
        .expect("string-only tool failures serialize"),
    )
}

/// Why Coral could not complete a tool call. Its result names the call's
/// trace beside it, never inside caller-influenced text.
pub struct ToolFailure {
    code: &'static str,
    message: String,
}

#[derive(Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(rename = "ToolFailure")]
struct TracedFailure<'a> {
    code: &'static str,
    message: &'a str,
    /// The W3C trace identifier of this tool call. Give it to the operator
    /// to find the call in Coral's telemetry. It grants no authority.
    trace_id: &'a str,
}

impl ToolFailure {
    pub(crate) const fn code(&self) -> &'static str {
        self.code
    }

    /// A failure whose code and message Coral's own code fixes.
    #[must_use]
    pub fn stable(code: &'static str, message: &'static str) -> Self {
        Self {
            code,
            message: message.to_string(),
        }
    }

    /// A failure whose message a module marks safe to show, cut to 4 KiB.
    #[must_use]
    pub fn safe(code: &'static str, message: impl AsRef<str>) -> Self {
        Self {
            code,
            message: bounded_message(message.as_ref()),
        }
    }

    /// The failure of a call that Coral could not complete, for a reason
    /// the caller cannot act on.
    #[must_use]
    pub fn internal() -> Self {
        Self::stable("internal_error", "Coral could not complete the tool call")
    }

    /// Adds the Run this failed call had already accepted, so the caller
    /// reads that Run rather than running the Program again. The code stays.
    pub(crate) fn naming_accepted_run(self, run: &coral_run::RunId) -> Self {
        Self {
            code: self.code,
            message: format!(
                "{}. This call started Run {run}: pass it as `run_id` to `wait` instead of calling `exec` again.",
                self.message.trim_end_matches('.')
            ),
        }
    }

    /// Adds the Task this failed call had already started, so the caller
    /// continues that Task rather than starting another. The code stays.
    pub(crate) fn naming_started_task(self, task: &coral_task::TaskId) -> Self {
        Self {
            code: self.code,
            message: format!(
                "{}. This call started Task {task}: pass it as `task_id` to later calls instead of `goal`.",
                self.message.trim_end_matches('.')
            ),
        }
    }
}

fn bounded_message(message: &str) -> String {
    const MAXIMUM_BYTES: usize = 4 * 1024;
    message
        .get(..message.floor_char_boundary(MAXIMUM_BYTES.min(message.len())))
        .expect("floor_char_boundary returns a valid UTF-8 boundary")
        .to_string()
}

#[derive(Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct EndedTask {
    #[schemars(schema_with = "crate::arguments::identifier_schema")]
    pub(crate) task_id: String,
    pub(crate) outcome: TaskOutcome,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum TaskOutcome {
    Success,
    Failure,
}

impl From<coral_task::TaskOutcome> for TaskOutcome {
    fn from(outcome: coral_task::TaskOutcome) -> Self {
        match outcome {
            coral_task::TaskOutcome::Success => Self::Success,
            coral_task::TaskOutcome::Failure => Self::Failure,
        }
    }
}

impl From<TaskOutcome> for coral_task::TaskOutcome {
    fn from(outcome: TaskOutcome) -> Self {
        match outcome {
            TaskOutcome::Success => Self::Success,
            TaskOutcome::Failure => Self::Failure,
        }
    }
}

/// The MCP envelope's isError remains authoritative. Terminal Run failures
/// are successful observations, not `ToolFailure` values.
#[derive(JsonSchema)]
#[serde(untagged)]
#[expect(
    dead_code,
    reason = "schema union; the SDK constructs the tool envelope"
)]
enum ToolOutput<T> {
    Success(T),
    Failure(TracedFailure<'static>),
}

pub(crate) fn output_schema<T: JsonSchema>() -> Map<String, Value> {
    let mut schema = SchemaSettings::draft2020_12()
        .for_serialize()
        .into_generator()
        .into_root_schema_for::<ToolOutput<T>>();
    // MCP requires an explicit object root even when the result is a union.
    schema.insert("type".into(), Value::String("object".into()));
    RestrictFormats::default().transform(&mut schema);
    Schema::ensure_object(&mut schema).clone()
}
