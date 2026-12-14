//! Only an explicit registration from a live Reef Web Session may transfer a browser.

use coral_auth::user_tokens::hold_web_session_in_transaction;
use coral_db::UnixNanos;
use coral_notifications::{Error, WebPush};
use coral_workspace::AuthenticatedUser;

/// A browser change requested by a Reef Web Session.
#[derive(Clone, Copy)]
pub enum SubscriptionChange<'a> {
    /// Explicit opt-in may transfer a browser from a different User.
    Register(&'a str),
    /// A page load can only renew or restore the caller's own subscription.
    Renew(&'a str),
}

/// Hold the caller's membership, then the session grant, through registration.
/// Sign-out either finishes before the session check or waits for this write.
///
/// # Errors
/// Refuses an invalid browser, inactive User, ended or mismatched session,
/// unavailable Web Push or a storage failure.
pub async fn update_web_push(
    push: &WebPush,
    user: &AuthenticatedUser,
    change: SubscriptionChange<'_>,
    endpoint: &str,
    p256dh: &str,
    auth: &str,
    now: UnixNanos,
) -> Result<(), Error> {
    let session_digest = match change {
        SubscriptionChange::Renew("") => {
            return push.renew(user, endpoint, p256dh, auth, now).await;
        }
        SubscriptionChange::Register(session) | SubscriptionChange::Renew(session) => session,
    };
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
    match change {
        SubscriptionChange::Register(_) => registration.commit(now).await,
        SubscriptionChange::Renew(_) => registration.renew(now).await,
    }
}
