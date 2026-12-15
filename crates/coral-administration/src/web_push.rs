//! Only an explicit registration from a live Reef Web Session may transfer a browser.

use coral_auth::user_tokens::hold_web_session_in_transaction;
use coral_db::UnixNanos;
use coral_notifications::{Error, WebPush};
use coral_workspace::AuthenticatedUser;

/// Hold the caller's membership, then the session grant, through registration.
/// Sign-out either finishes before the session check or waits for this write.
///
/// # Errors
/// Refuses an invalid browser, inactive User, ended or mismatched session,
/// unavailable Web Push or a storage failure.
pub async fn register_web_push(
    push: &WebPush,
    user: &AuthenticatedUser,
    session_digest: &str,
    endpoint: &str,
    p256dh: &str,
    auth: &str,
    now: UnixNanos,
) -> Result<(), Error> {
    let mut registration = push
        .begin_registration(user, endpoint, p256dh, auth)
        .await?;
    if !hold_web_session_in_transaction(
        registration.transaction(),
        user.user_id(),
        session_digest,
        now,
    )
    .await?
    {
        return Err(Error::PermissionDenied);
    }
    registration.commit(now).await
}
