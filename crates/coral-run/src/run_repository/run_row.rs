//! Run record row and the lifecycle-evidence checks applied while decoding it.

use coral_workspace::{Principal, PrincipalId, WorkspaceId};
use sqlx::FromRow;

use super::principal_kind_from_storage;
use crate::lifecycle::RunRecord;
use crate::types::HeldRunId;
use crate::{
    Error, FinalValue, ProgramValue, RunFailure, RunFailureCode, RunId, RunState,
    RunTerminalOutcome,
};

#[derive(Debug, FromRow)]
pub(super) struct RunRow {
    id: String,
    workspace_id: String,
    principal_id: String,
    principal_kind: String,
    state: String,
    accepted_at_unix_nanos: i64,
    deadline_at_unix_nanos: Option<i64>,
    holder_instance_id: Option<String>,
    trace_parent: Option<String>,
    execution_claim_id: Option<String>,
    execution_started_at_unix_nanos: Option<i64>,
    cancellation_requested_at_unix_nanos: Option<i64>,
    cancellation_principal_id: Option<String>,
    cancellation_principal_kind: Option<String>,
    terminal_at_unix_nanos: Option<i64>,
    failure_code: Option<String>,
    failure_message: Option<String>,
    failure_error_json: Option<String>,
    final_value_json: Option<String>,
    value_limits_json: String,
    accumulated_output_bytes: i64,
    chunk_sequence: i64,
    time_limit_nanos: Option<i64>,
    run_executor_kind: Option<String>,
    taken_at_unix_nanos: Option<i64>,
    committed_request_number: Option<i64>,
    last_commit_at_unix_nanos: Option<i64>,
    /// Read beside the row; absent under retention's hold of a terminal Run.
    #[sqlx(default)]
    last_event_sequence: Option<i64>,
}

impl RunFailureCode {
    /// The stored code is the public one, so a span's `error.type` and the
    /// stored failure agree.
    pub(crate) const fn as_storage_str(self) -> &'static str {
        self.code()
    }

    pub(crate) fn from_storage_str(value: &str) -> Result<Self, Error> {
        match value {
            "program_rejected" => Ok(Self::ProgramRejected),
            "invalid_program_value" => Ok(Self::InvalidProgramValue),
            "resource_limit_exceeded" => Ok(Self::ResourceLimitExceeded),
            "memory_limit_exceeded" => Ok(Self::MemoryLimitExceeded),
            "cpu_limit_exceeded" => Ok(Self::CpuLimitExceeded),
            "program_execution_failed" => Ok(Self::ProgramExecutionFailed),
            "run_authority_lost" => Ok(Self::RunAuthorityLost),
            _ => Err(Error::CorruptData(format!(
                "Run has unrecognized failure code '{value}'"
            ))),
        }
    }
}

/// Decodes a failed Run's stored Program error.
pub(super) fn decode_program_error(json: &str) -> Result<crate::ProgramError, Error> {
    serde_json::from_str(json)
        .map_err(|_error| Error::CorruptData("Run has invalid Program error".to_string()))
}

/// A Run row that does not decode to a [`RunRecord`]: which Run, when its
/// stored ID is one Coral issues, and why.
#[derive(Debug)]
pub(crate) struct UndecodableRun {
    pub(crate) id: Option<HeldRunId>,
    pub(crate) error: Box<Error>,
}

impl RunRow {
    pub(super) fn decode(self) -> Result<RunRecord, Error> {
        let id = RunId::parse(&self.id)
            .map_err(|_error| Error::CorruptData("Run has invalid identity".to_string()))?;
        let workspace_id = WorkspaceId::parse(&self.workspace_id)
            .map_err(|_error| Error::CorruptData("Run has invalid Workspace".to_string()))?;
        let principal_id = PrincipalId::parse(&self.principal_id)
            .map_err(|_error| Error::CorruptData("Run has invalid Principal".to_string()))?;
        let principal_kind = principal_kind_from_storage(&self.principal_kind)?;
        let principal = Principal::from_parts(principal_id, principal_kind);
        let state = RunState::from_storage_str(&self.state)?;
        let chunk_sequence = u64::try_from(self.chunk_sequence)
            .map_err(|_error| Error::CorruptData("Run has invalid Ledger head".to_string()))?;
        let last_event_sequence = self
            .last_event_sequence
            .map(|last| u64::try_from(last).ok().filter(|last| *last >= 1))
            .map(|last| {
                last.ok_or_else(|| Error::CorruptData("Run has invalid Event sequence".to_string()))
            })
            .transpose()?;

        if self
            .deadline_at_unix_nanos
            .is_some_and(|deadline| deadline < self.accepted_at_unix_nanos)
            // A take writes the claim before the start mark (ADR 0027), so
            // only a running Run has a claim and no start mark.
            || (self.execution_started_at_unix_nanos.is_some() && self.execution_claim_id.is_none())
            || (state == RunState::Running
                && self.execution_started_at_unix_nanos.is_some()
                && self.run_executor_kind.is_none())
            || (state != RunState::Running
                && self.execution_claim_id.is_some()
                && self.execution_started_at_unix_nanos.is_none())
            || self
                .execution_started_at_unix_nanos
                .is_some_and(|started| started < self.accepted_at_unix_nanos)
            || self.cancellation_requested_at_unix_nanos.is_some()
                != self.cancellation_principal_id.is_some()
            || self.cancellation_requested_at_unix_nanos.is_some()
                != self.cancellation_principal_kind.is_some()
            || (state == RunState::Running && self.cancellation_requested_at_unix_nanos.is_some())
        {
            return Err(Error::CorruptData(
                "Run has inconsistent lifecycle evidence".to_string(),
            ));
        }
        if let (Some(id), Some(principal_kind)) = (
            self.cancellation_principal_id.as_deref(),
            self.cancellation_principal_kind.as_deref(),
        ) {
            PrincipalId::parse(id).map_err(|_error| {
                Error::CorruptData("Run has invalid cancellation Principal".to_string())
            })?;
            principal_kind_from_storage(principal_kind)?;
        }

        let value_limits: coral_value::ValueLimits = serde_json::from_str(&self.value_limits_json)
            .map_err(|error| Error::CorruptData(format!("invalid Run limits: {error}")))?;
        let accumulated_output_bytes = usize::try_from(self.accumulated_output_bytes)
            .ok()
            .filter(|total| *total <= value_limits.run_output_bytes())
            .ok_or_else(|| Error::CorruptData("Run has invalid accumulated output bytes".into()))?;
        let terminal_outcome = decode_terminal(
            state,
            self.terminal_at_unix_nanos,
            self.failure_code.as_deref(),
            self.failure_message,
            self.failure_error_json,
            self.final_value_json,
            value_limits,
        )?;
        Ok(RunRecord {
            id,
            workspace_id,
            principal,
            state,
            accepted_at_unix_nanos: self.accepted_at_unix_nanos,
            deadline_at_unix_nanos: self.deadline_at_unix_nanos,
            holder_instance_id: self
                .holder_instance_id
                .map(crate::CoralInstanceId::from_stored),
            execution_claim_id: self.execution_claim_id,
            execution_started_at_unix_nanos: self.execution_started_at_unix_nanos,
            chunk_sequence,
            last_event_sequence,
            accumulated_output_bytes,
            terminal_outcome,
            terminal_at_unix_nanos: self.terminal_at_unix_nanos,
            value_limits,
            trace: decode_trace(self.trace_parent.as_deref()),
            time_limit_nanos: self.time_limit_nanos,
            taken_at_unix_nanos: self.taken_at_unix_nanos,
            run_executor_kind: taken_kind(self.run_executor_kind.as_deref()),
            committed_request_number: self
                .committed_request_number
                .map(u64::try_from)
                .transpose()
                .map_err(|_error| {
                    Error::CorruptData("Run has invalid committed request number".to_string())
                })?,
            last_commit_at_unix_nanos: self.last_commit_at_unix_nanos,
        })
    }
}

/// A stored Run Trace that does not parse is lost telemetry, never a corrupt
/// Run: the Run's phases then start a new trace.
fn decode_trace(stored: Option<&str>) -> Option<coral_telemetry::RunTrace> {
    let stored = stored?;
    coral_telemetry::RunTrace::parse(stored)
        .inspect_err(|_| {
            tracing::warn!(
                error.type = "invalid_run_trace",
                "Run row has an invalid Run Trace"
            );
        })
        .ok()
}

fn decode_terminal(
    state: RunState,
    terminal_at_unix_nanos: Option<i64>,
    failure_code: Option<&str>,
    failure_message: Option<String>,
    failure_error_json: Option<String>,
    final_value_json: Option<String>,
    limits: coral_value::ValueLimits,
) -> Result<Option<RunTerminalOutcome>, Error> {
    if state == RunState::Running {
        if terminal_at_unix_nanos.is_some()
            || failure_code.is_some()
            || failure_message.is_some()
            || failure_error_json.is_some()
            || final_value_json.is_some()
        {
            return Err(Error::CorruptData(
                "running Run has terminal fields".to_string(),
            ));
        }
        return Ok(None);
    }
    if terminal_at_unix_nanos.is_none() {
        return Err(Error::CorruptData(
            "terminal Run has no terminal timestamp".to_string(),
        ));
    }
    let outcome = match state {
        RunState::Running => unreachable!("handled above"),
        RunState::Succeeded => {
            if failure_code.is_some() || failure_message.is_some() || failure_error_json.is_some() {
                return Err(Error::CorruptData(
                    "successful Run has failure evidence".to_string(),
                ));
            }
            let final_value = match final_value_json {
                None => FinalValue::Absent,
                Some(encoded) => {
                    FinalValue::Present(ProgramValue::from_persisted_json(encoded, limits)?)
                }
            };
            RunTerminalOutcome::Succeeded { final_value }
        }
        RunState::Failed => {
            if final_value_json.is_some() {
                return Err(Error::CorruptData(
                    "failed Run has a Final Value".to_string(),
                ));
            }
            let code = failure_code
                .ok_or_else(|| Error::CorruptData("failed Run has no code".to_string()))
                .and_then(RunFailureCode::from_storage_str)?;
            let message = failure_message
                .ok_or_else(|| Error::CorruptData("failed Run has no message".to_string()))?;
            let mut failure = RunFailure::new(code, message);
            if let Some(json) = failure_error_json {
                failure = failure.with_error(decode_program_error(&json)?);
            }
            RunTerminalOutcome::Failed(failure)
        }
        RunState::Canceled => RunTerminalOutcome::Canceled,
        RunState::TimedOut => RunTerminalOutcome::TimedOut,
        RunState::Interrupted => RunTerminalOutcome::Interrupted,
    };
    Ok(Some(outcome))
}

/// The Run Executor kind a take recorded on a row, `None` on a row no take
/// wrote. Text no release writes reads as dialed.
pub(super) fn taken_kind(stored: Option<&str>) -> Option<coral_run_executor::Kind> {
    stored.map(|stored| {
        coral_run_executor::Kind::from_storage_str(stored)
            .unwrap_or(coral_run_executor::Kind::Dialed)
    })
}

#[cfg(test)]
mod tests {
    use super::RunFailureCode as C;
    use crate::RunState;
    use crate::lifecycle::RunTerminationKind as K;

    /// Catches: a code stored under one name and read back as another, or
    /// a termination kind that ends the Run in the wrong state.
    #[test]
    fn failure_codes_round_trip_through_storage_and_termination_kinds_map_to_outcomes() {
        for (code, stored) in [
            (C::ProgramRejected, "program_rejected"),
            (C::InvalidProgramValue, "invalid_program_value"),
            (C::ResourceLimitExceeded, "resource_limit_exceeded"),
            (C::MemoryLimitExceeded, "memory_limit_exceeded"),
            (C::CpuLimitExceeded, "cpu_limit_exceeded"),
            (C::ProgramExecutionFailed, "program_execution_failed"),
            (C::RunAuthorityLost, "run_authority_lost"),
        ] {
            assert_eq!(code.as_storage_str(), stored);
            assert_eq!(C::from_storage_str(stored).unwrap(), code);
        }

        for (kind, state, failure) in [
            (K::Canceled, RunState::Canceled, None),
            (K::TimedOut, RunState::TimedOut, Some("timed_out")),
            (K::Interrupted, RunState::Interrupted, Some("interrupted")),
            (
                K::MemoryLimitExceeded,
                RunState::Failed,
                Some("memory_limit_exceeded"),
            ),
            (
                K::CpuLimitExceeded,
                RunState::Failed,
                Some("cpu_limit_exceeded"),
            ),
        ] {
            let outcome = kind.outcome();
            assert_eq!(
                (outcome.state(), outcome.failure_code()),
                (state, failure),
                "{kind:?}"
            );
        }
    }
}
