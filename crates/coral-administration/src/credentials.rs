//! Replacing a Sign-in Credential ends every browser subscription,
//! including the browser whose Web Session survives a password change.

use coral_auth::credential_links::{self, CredentialLinkEligibility, CredentialLinkError};
use coral_auth::sign_in_credentials::{CredentialChange, NewPassword};
use coral_auth::user_tokens::{
    PasswordChange, PasswordChangeError, PasswordChangeOutcome, UserTokens,
    WebSessionPasswordTicket,
};
use coral_db::{Database, UnixNanos};
use coral_workspace::{ProfileName, UserId};

async fn commit(change: CredentialChange<'_>) -> Result<UserId, coral_db::Error> {
    let CredentialChange {
        user_id,
        mut transaction,
    } = change;
    coral_notifications::remove_user_subscriptions_in_transaction(&mut transaction, &user_id)
        .await?;
    transaction.commit().await?;
    Ok(user_id)
}

/// Replace the password from a live Web Session and end the User's subscriptions.
///
/// # Errors
/// A hashing or storage failure leaves the credential, grants and subscriptions unchanged.
pub async fn change_web_session_password(
    tokens: &UserTokens,
    ticket: &WebSessionPasswordTicket,
    current_password: &str,
    new_password: &str,
    now: UnixNanos,
) -> Result<PasswordChangeOutcome, PasswordChangeError> {
    match tokens
        .begin_web_session_password_change(ticket, current_password, new_password, now)
        .await?
    {
        PasswordChange::Unchanged(outcome) => Ok(outcome),
        PasswordChange::Pending(change) => {
            commit(change).await?;
            Ok(PasswordChangeOutcome::Changed)
        }
    }
}

/// Consume a Credential Link and end the User's subscriptions in the same transaction.
///
/// # Errors
/// An invalid link, ineligible User, hashing or storage failure changes nothing.
pub async fn consume_credential_link(
    database: &Database,
    link: &str,
    name: &ProfileName,
    password: &NewPassword,
    eligibility: CredentialLinkEligibility,
    now: UnixNanos,
) -> Result<UserId, CredentialLinkError> {
    let change =
        credential_links::begin_consumption(database, link, name, password, eligibility, now)
            .await?;
    Ok(commit(change).await?)
}
