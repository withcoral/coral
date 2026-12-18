//! A reopened stream's Program reader takes the Run back from its rows: each
//! open Invocation answers its request when it ends, and each request the Run
//! Executor still waits on that the watermark covers is answered again from
//! what Coral recorded, as the call would have answered it. The Run Executor
//! ignores an answer it has.

use std::collections::HashMap;
use std::sync::Arc;

use coral_catalog::ExecutionBinding;
use coral_run_executor::wire::v1::{
    CoralFailure as WireCoralFailure, Fatal, Permitted, UpstreamOutcome, invocation_result,
};

use super::{Performed, Reader, send_outcome};
use crate::invocation::ToolBody;
use crate::invocation_lifecycle::InvocationState;
use crate::invocation_repository::RecordedOutcome;
use crate::run_stream::Resume;
use crate::{CoralFailure, InvocationId};

impl Reader {
    /// Starts after `resume`'s watermark, with its open Invocations taken
    /// back and its answered requests answered again.
    pub(super) fn resume(&mut self, resume: Resume) {
        self.last = resume.watermark;
        self.covered = resume.watermark;
        self.completed.extend(resume.ended_performs);
        // Each request's recorded end, `None` while open, and whether it is
        // a Perform, whose permit is never a value.
        let mut ends: HashMap<u64, (Option<RecordedOutcome>, bool)> = HashMap::new();
        // Open Invocations in admission order, so a body's call follows its body.
        let mut bodies: HashMap<InvocationId, Arc<ToolBody>> = HashMap::new();
        for (mut row, target) in resume.invocations {
            let linked_perform = self.linked_snapshots.contains_key(&row.call_path);
            ends.insert(row.request_number, (row.outcome.take(), linked_perform));
            let Some(target) = target else {
                continue;
            };
            let number = row.request_number;
            let body = row
                .parent
                .as_ref()
                .and_then(|parent| bodies.get(parent))
                .cloned();
            let performs = matches!(target.tool().execution_binding(), ExecutionBinding::Code(_));
            match (row.state, performs) {
                (InvocationState::Dispatching, true) => {
                    let performed = self.invoker.resumed_perform(&row, target, body.as_ref());
                    bodies.insert(row.id.clone(), performed.body());
                    self.performed.insert(number, Performed::new(performed));
                    send_outcome(
                        &self.link,
                        number,
                        0,
                        invocation_result::Outcome::Permitted(Permitted {}),
                    );
                }
                (InvocationState::Pending, true) => {
                    let invoker = self.invoker.clone();
                    self.spawn_permit(number, async move {
                        invoker.resume_perform(&row, target, body.as_ref()).await
                    });
                }
                (InvocationState::Pending, false) => {
                    let invoker = self.invoker.clone();
                    self.spawn_answer(number, async move {
                        invoker.resume_invoke(&row, target, body.as_ref()).await
                    });
                }
                // The reopen settled every other dispatch.
                (InvocationState::Dispatching | InvocationState::Ended, _) => {}
            }
        }
        for awaited in resume.awaited {
            let (end, permits) = if awaited.perform == 0 {
                ends.remove(&awaited.number)
                    .map_or((None, false), |(end, performs)| (Some(end), performs))
            } else {
                (ends.remove(&awaited.perform).map(|(end, _)| end), false)
            };
            let outcome = match end {
                // Open: it answers when it ends.
                Some(None) => continue,
                Some(Some(outcome)) => outcome,
                // Refused before admission: nothing records the answer.
                None => RecordedOutcome::failed(CoralFailure::InvocationNotAdmitted),
            };
            let (bytes, replayed) = self.replayed(outcome, permits);
            send_outcome(&self.link, awaited.number, bytes, replayed);
        }
    }

    /// What the call that ended as `outcome` answered the Program.
    fn replayed(
        &self,
        outcome: RecordedOutcome,
        permits: bool,
    ) -> (usize, invocation_result::Outcome) {
        let rejected = |failure: CoralFailure, message: String| {
            (
                0,
                invocation_result::Outcome::CoralFailure(WireCoralFailure {
                    code: failure.code().to_owned(),
                    message,
                    trace_id: self.trace_id.clone().unwrap_or_default(),
                    suggestions: Vec::new(),
                }),
            )
        };
        match outcome {
            RecordedOutcome::Returned(json) if !permits => {
                (json.len(), invocation_result::Outcome::ResultJson(json))
            }
            RecordedOutcome::Rejected {
                rejection,
                outcome_json,
            } if !permits => (
                0,
                invocation_result::Outcome::UpstreamOutcome(UpstreamOutcome {
                    code: rejection.code().to_owned(),
                    message: rejection.message().to_owned(),
                    outcome_json,
                }),
            ),
            RecordedOutcome::Failed { failure, message } => rejected(failure, message),
            RecordedOutcome::Indeterminate => rejected(
                CoralFailure::UpstreamIncomplete,
                CoralFailure::UpstreamIncomplete.message().to_owned(),
            ),
            // A permitted Perform's own end answers its `Complete`, and a
            // terminated Run stops the Program.
            RecordedOutcome::Returned(_)
            | RecordedOutcome::Rejected { .. }
            | RecordedOutcome::RunTerminated => (0, invocation_result::Outcome::Fatal(Fatal {})),
        }
    }
}
