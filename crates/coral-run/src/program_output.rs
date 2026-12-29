//! Run-bound Program Emission and Program Log requests to the loop.

use coral_telemetry::metric::{self, OutputKind};
use coral_v8::ProgramOutputHostError;

use crate::run_stream::run_loop::{LoopHandle, RequestTicket};
use crate::{Error, PROGRAM_LOG_MESSAGE_MAX_BYTES, ProgramLogLevel, ProgramValue, SourceLocation};

/// Validates Program output and asks the loop to apply it. The loop
/// decides the Run Output Budget against its exact total and answers at
/// Applied; above the Applied cap it answers once the chunk is recorded.
pub(crate) struct ProgramOutputWriter {
    run_loop: LoopHandle,
    limits: coral_value::ValueLimits,
}

impl ProgramOutputWriter {
    pub(crate) const fn new(run_loop: LoopHandle, limits: coral_value::ValueLimits) -> Self {
        Self { run_loop, limits }
    }

    pub(crate) async fn emit(
        &self,
        ticket: RequestTicket,
        encoded_json: &str,
        location: Option<SourceLocation>,
    ) -> Result<(), ProgramOutputHostError> {
        let written = self.write_emission(ticket, encoded_json, location).await;
        record(OutputKind::Emission, encoded_json.len(), written);
        written
    }

    pub(crate) async fn log(
        &self,
        ticket: RequestTicket,
        level: ProgramLogLevel,
        message: &str,
        location: Option<SourceLocation>,
    ) -> Result<(), ProgramOutputHostError> {
        let written = self.write_log(ticket, level, message, location).await;
        record(OutputKind::Log, message.len(), written);
        written
    }

    async fn write_emission(
        &self,
        ticket: RequestTicket,
        encoded_json: &str,
        location: Option<SourceLocation>,
    ) -> Result<(), ProgramOutputHostError> {
        let value =
            ProgramValue::with_limits(encoded_json.to_string(), self.limits).map_err(|error| {
                match error {
                    Error::ProgramValueTooLarge => ProgramOutputHostError::LimitExceeded,
                    Error::ProgramValueJson(_) | Error::InvalidProgramValue => {
                        ProgramOutputHostError::InvalidValue
                    }
                    _other => ProgramOutputHostError::Fatal,
                }
            })?;
        self.run_loop
            .emit(value, location, ticket)
            .await
            .map_err(|error| output_error(&error))
    }

    async fn write_log(
        &self,
        ticket: RequestTicket,
        level: ProgramLogLevel,
        message: &str,
        location: Option<SourceLocation>,
    ) -> Result<(), ProgramOutputHostError> {
        if message.len() > PROGRAM_LOG_MESSAGE_MAX_BYTES {
            return Err(ProgramOutputHostError::LimitExceeded);
        }
        self.run_loop
            .log(level, message.to_string(), location, ticket)
            .await
            .map_err(|error| output_error(&error))
    }
}

/// Records an output of `kind` and `size` by whether the Run kept it. One
/// too large or invalid is rejected; a fatal error keeps nothing, but
/// rejects nothing either.
fn record(kind: OutputKind, size: usize, written: Result<(), ProgramOutputHostError>) {
    match written {
        Ok(()) => metric::output_kept(kind, size),
        Err(ProgramOutputHostError::Fatal) => {}
        Err(ProgramOutputHostError::InvalidValue | ProgramOutputHostError::LimitExceeded) => {
            metric::output_rejected(kind);
        }
    }
}

const fn output_error(error: &Error) -> ProgramOutputHostError {
    match error {
        Error::ProgramValueTooLarge => ProgramOutputHostError::LimitExceeded,
        _other => ProgramOutputHostError::Fatal,
    }
}
