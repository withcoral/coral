//! Shared HTML notices and error classification for Sign-in Credential forms.

use std::fmt::Display;
use std::time::Duration;

use coral_auth::sign_in_credentials::SignInCredentialError;

/// Notice shown above a Sign-in Credential check form.
#[derive(Clone, Copy)]
pub(super) enum CredentialCheckNotice {
    None,
    InvalidCredentials,
    Wait(Duration),
}

impl CredentialCheckNotice {
    pub(super) fn render(self) -> String {
        match self {
            Self::None => String::new(),
            Self::InvalidCredentials => render_error_notice("Incorrect email or password."),
            Self::Wait(remaining) => render_error_notice(wait_message(remaining)),
        }
    }
}

/// Renders a static or pre-escaped error notice paragraph.
pub(super) fn render_error_notice(message: impl Display) -> String {
    format!("\n      <p class=\"notice error\" role=\"alert\">{message}</p>")
}

pub(super) fn wait_seconds(remaining: Duration) -> u64 {
    let seconds = remaining.as_secs();
    if remaining.subsec_nanos() > 0 {
        seconds.saturating_add(1)
    } else {
        seconds.max(1)
    }
}

pub(super) fn wait_message(remaining: Duration) -> String {
    let seconds = wait_seconds(remaining);
    if seconds == 1 {
        "Too many attempts. Wait 1 second, then try again.".to_owned()
    } else {
        format!("Too many attempts. Wait {seconds} seconds, then try again.")
    }
}

pub(super) fn sign_in_credential_error_code(error: &SignInCredentialError) -> &'static str {
    if let Some(database_error) = error.database_error() {
        return database_error.code();
    }
    match error {
        SignInCredentialError::Database(database_error) => database_error.code(),
        SignInCredentialError::Organization(_) => "organization",
        SignInCredentialError::CorruptData => "corrupt_data",
        SignInCredentialError::Hashing => "hashing",
    }
}
