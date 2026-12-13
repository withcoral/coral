//! Run-bound Program Emission and Program Log requests to the loop.

use coral_telemetry::metric::{self, OutputKind};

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
    ) -> Result<(), ProgramOutputWriteError> {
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
    ) -> Result<(), ProgramOutputWriteError> {
        let written = self.write_log(ticket, level, message, location).await;
        record(OutputKind::Log, message.len(), written);
        written
    }

    async fn write_emission(
        &self,
        ticket: RequestTicket,
        encoded_json: &str,
        location: Option<SourceLocation>,
    ) -> Result<(), ProgramOutputWriteError> {
        let value =
            ProgramValue::with_limits(encoded_json.to_string(), self.limits).map_err(|error| {
                match error {
                    Error::ProgramValueTooLarge => ProgramOutputWriteError::LimitExceeded,
                    Error::ProgramValueJson(_) | Error::InvalidProgramValue => {
                        ProgramOutputWriteError::InvalidValue
                    }
                    _other => ProgramOutputWriteError::Fatal,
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
    ) -> Result<(), ProgramOutputWriteError> {
        if message.len() > PROGRAM_LOG_MESSAGE_MAX_BYTES {
            return Err(ProgramOutputWriteError::LimitExceeded);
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
fn record(kind: OutputKind, size: usize, written: Result<(), ProgramOutputWriteError>) {
    match written {
        Ok(()) | Err(ProgramOutputWriteError::Fatal) => {
            if written.is_ok() {
                metric::output_kept(kind, size);
            }
        }
        Err(ProgramOutputWriteError::InvalidValue | ProgramOutputWriteError::LimitExceeded) => {
            metric::output_rejected(kind);
        }
    }
}

const fn output_error(error: &Error) -> ProgramOutputWriteError {
    match error {
        Error::ProgramValueTooLarge => ProgramOutputWriteError::LimitExceeded,
        _other => ProgramOutputWriteError::Fatal,
    }
}

#[derive(Clone, Copy)]
pub(crate) enum ProgramOutputWriteError {
    InvalidValue,
    LimitExceeded,
    Fatal,
}
