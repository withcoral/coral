//! Web Push delivery for Required Actions and browser tests.
use super::{BrowserKeys, Error, SecretKey, URL_SAFE_NO_PAD, WebPush, repository};
use crate::approval_repository as deliveries;
use base64::Engine as _;
use coral_db::{Clock, Transaction, UnixNanos};
use coral_outbound::{EndpointUrl, PushClient, PushEndpoint, PushFailure, PushHosts};
use coral_run::history_repository::NOTIFICATION_QUEUE;
use coral_run::{RequiredActionNotification, RequiredActionRequest};
use coral_telemetry::metric::{self, WebPushFailure};
use coral_telemetry::safe;
use coral_workspace::{AuthenticatedUser, OrganizationModule, UserId, WorkspaceId};
use http::{Request, StatusCode, header};
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::task::JoinSet;
use web_push_native::{
    WebPushBuilder,
    p256::{elliptic_curve::sec1::ToSec1Point as _, pkcs8::EncodePrivateKey as _},
};

struct Notification<'a> {
    title: &'a str,
    body: &'a str,
    path: &'a str,
    tag: &'a str,
    request: Option<(&'a WorkspaceId, &'a RequiredActionRequest)>,
    ttl: Duration,
}

impl Notification<'_> {
    fn encrypted_post(
        &self,
        endpoint: &EndpointUrl<PushEndpoint>,
        browser: &BrowserKeys,
        key: &SecretKey,
        reef: &str,
        now: UnixNanos,
    ) -> Result<Request<Vec<u8>>, Error> {
        // JSON quoting and the configured origin also count against the byte
        // budget. Shorten only visible text, never the address or identity.
        let mut title = self.title.to_owned();
        let mut body = self.body.to_owned();
        let mut notification = serde_json::Map::new();
        notification.insert("navigate".into(), format!("{reef}{}", self.path).into());
        notification.insert("tag".into(), self.tag.into());
        notification.insert(
            "icon".into(),
            format!("{reef}/notification-icon.png").into(),
        );
        if let Some((workspace, RequiredActionRequest::InvocationApproval(id))) = self.request {
            notification.insert(
                "data".into(),
                serde_json::json!({
                    "approval": format!("workspaces/{workspace}/approvals/{id}")
                }),
            );
        }
        let plaintext = loop {
            notification.insert("title".into(), title.as_str().into());
            notification.insert("body".into(), body.as_str().into());
            let bytes = serde_json::to_vec(&serde_json::json!({
                "web_push": 8030,
                "notification": notification,
            }))
            .map_err(|_failure| Error::Unavailable)?;
            if bytes.len() < 2048 {
                break bytes;
            }
            let text = if body.len() >= title.len() {
                &mut body
            } else {
                &mut title
            };
            if text.len() <= 12 {
                return Err(Error::Unavailable);
            }
            text.truncate(text.floor_char_boundary(text.len() * 3 / 4));
            text.push('…');
        };
        let url = endpoint.as_url();
        let mut post = WebPushBuilder::new(
            url.as_str().parse().map_err(|_failure| Error::Endpoint)?,
            browser.public,
            browser.auth,
        )
        .with_valid_duration(self.ttl)
        .build(plaintext)
        .map_err(|_failure| Error::Unavailable)?;
        let signing = key.to_pkcs8_der().map_err(|_failure| Error::Unavailable)?;
        let claims = serde_json::json!({
            "aud": url.origin().ascii_serialization(),
            "sub": reef,
            "exp": now.saturating_add(Duration::from_hours(1)).whole_seconds(),
        });
        let token = jsonwebtoken::encode(
            &Header::new(Algorithm::ES256),
            &claims,
            &EncodingKey::from_ec_der(signing.as_bytes()),
        )
        .map_err(|_failure| Error::Unavailable)?;
        let public =
            URL_SAFE_NO_PAD.encode(key.public_key().as_affine().to_sec1_point(false).as_bytes());
        let mut authorization =
            header::HeaderValue::from_str(&format!("vapid t={token}, k={public}"))
                .map_err(|_failure| Error::Unavailable)?;
        authorization.set_sensitive(true);
        post.headers_mut()
            .insert(header::AUTHORIZATION, authorization);
        post.headers_mut()
            .insert("urgency", header::HeaderValue::from_static("high"));
        Ok(post)
    }
}

/// Whether a batch drops the deliveries of requests that left the queue.
#[derive(Clone, Copy)]
pub(super) enum Departed {
    Discard,
    Keep,
}

/// Waits for a ring of `queue` or for `until`. An outage of the signal reads
/// as a ring: the pass that follows finds no subscription and waits its
/// backstop.
async fn rung_or(queue: &mut Option<coral_db::ChangeSubscription>, until: tokio::time::Instant) {
    match queue {
        Some(queue) => drop(tokio::time::timeout_at(until, queue.changed()).await),
        None => tokio::time::sleep_until(until).await,
    }
}

/// Web Push of Approval Requests and Account Connection Requests for one
/// Coral Instance. A pass starts its sends and does not wait for them, so a
/// slow push service holds up only its own browser. If a send is cut off,
/// its claim lapses and any Coral Instance retries it.
#[derive(Clone)]
pub struct ApprovalDeliveries {
    push: WebPush,
    clock: Arc<dyn Clock>,
    /// The sends in flight, at most [`Self::PARALLEL`]. Only the pass, of
    /// which one runs at a time, takes the lock.
    sends: Arc<Mutex<JoinSet<Result<(), Error>>>>,
}

impl ApprovalDeliveries {
    /// How soon a pass that sent a full batch runs again.
    pub const INTERVAL: Duration = Duration::from_millis(100);

    /// How many sends run at once.
    const PARALLEL: u64 = 8;

    /// Maximum wait of an idle pass, so lapsed claims retry. A pass that
    /// failed waits this long, so a lasting failure is not logged at the
    /// interval.
    const BACKSTOP: Duration = Duration::from_secs(3);

    /// How often cleanup checks every delivery. It only frees storage: each
    /// batch already drops a delivery whose request left the queue, and one
    /// of a browser that ended counts for nothing.
    pub const CLEANUP_INTERVAL: Duration = Duration::from_mins(1);

    /// How long a claim holds a delivery: five seconds to prepare the message,
    /// then the full timeout of the POST.
    pub(crate) const LEASE: Duration = PushClient::TIMEOUT.saturating_add(Duration::from_secs(5));

    /// Bootstrap's Web Push module and its one clock.
    #[must_use]
    pub fn new(push: WebPush, clock: Arc<dyn Clock>) -> Self {
        Self {
            push,
            clock,
            sends: Arc::default(),
        }
    }

    /// Start one batch, then wait for a ring of the queue signal
    /// ([`NOTIFICATION_QUEUE`]) or the backstop. Until then, the end of a
    /// send, of the next hold, of the next wait before a retry or of the
    /// next claim starts another batch, which keeps the deliveries of
    /// requests that left: only a ring or the backstop tells of those. A
    /// full batch returns at once, so the next pass follows at the interval.
    /// A failure returns after the backstop.
    /// # Errors
    /// Returns a storage or setup failure without inferring any missing requests.
    pub async fn pass(&self) -> Result<(), Error> {
        let outcome = self.batch_then_wait(Self::BACKSTOP).await;
        if outcome.is_err() {
            tokio::time::sleep(Self::BACKSTOP).await;
        }
        outcome
    }

    /// One pass with `backstop` as its longest wait.
    pub(super) async fn batch_then_wait(&self, backstop: Duration) -> Result<(), Error> {
        // Subscribe before the read, so a ring during it ends the wait. With
        // no subscription, the backstop alone ends it.
        let mut read_at = tokio::time::Instant::now();
        let backstop = read_at + backstop;
        let mut queue = self.push.database.subscribe_signal(NOTIFICATION_QUEUE).ok();
        let mut departed = Departed::Discard;
        loop {
            // One reading decides what is due now and what is due next.
            let now = self.clock.now();
            if self.batch(now, departed).await? {
                return Ok(());
            }
            // A hold or a wait before a retry ends with no commit to announce
            // it. With Web Push off, nothing is held.
            let next = match self.push.client {
                Some(_) => deliveries::next_due(&self.push.database, now).await?,
                None => None,
            };
            let due = next.map_or(backstop, |due| {
                backstop.min(read_at + due.saturating_duration_since(now))
            });
            tokio::select! {
                () = rung_or(&mut queue, backstop) => {
                    // A busy queue costs no pass per ring.
                    let gap = read_at + coral_db::ChangeWait::MIN_REREAD_GAP;
                    tokio::time::sleep_until(backstop.min(gap)).await;
                    return Ok(());
                }
                () = tokio::time::sleep_until(due), if due < backstop => {}
                // Its place is free, and the next batch reads when its retry
                // is due.
                sent = self.next_send_outcome() => sent?,
            }
            // Neither a due time nor the end of a send removed a request.
            departed = Departed::Keep;
            read_at = tokio::time::Instant::now();
        }
    }

    /// The result of the next send to end. Never returns with no send in flight.
    async fn next_send_outcome(&self) -> Result<(), Error> {
        match self.sends.lock().await.join_next().await {
            Some(sent) => Self::send_outcome(sent),
            None => std::future::pending().await,
        }
    }

    /// A send that panicked or was canceled reads as unavailable.
    fn send_outcome(sent: Result<Result<(), Error>, tokio::task::JoinError>) -> Result<(), Error> {
        sent.map_err(|_join| Error::Unavailable)?
    }

    /// Collect the sends that ended, and return how many more may start.
    async fn collect_ended_sends(&self) -> (Result<(), Error>, u64) {
        let mut sends = self.sends.lock().await;
        let mut outcome = Ok(());
        while let Some(sent) = sends.try_join_next() {
            outcome = outcome.and(Self::send_outcome(sent));
        }
        let free = Self::PARALLEL.saturating_sub(sends.len() as u64);
        (outcome, free)
    }

    /// Drop deliveries of requests that left, unless `departed` keeps them,
    /// observe new requests, then start the sends that are due, as far as
    /// places are free.
    /// Returns whether more is left to do at once. Reports the first failure
    /// of the sends that ended since the last batch.
    pub(super) async fn batch(&self, now: UnixNanos, departed: Departed) -> Result<bool, Error> {
        const DISCOVERY: u64 = 16;
        const DEPARTED: u64 = 64;
        if self.push.client.is_none() {
            return Ok(false);
        }
        let (outcome, free) = self.collect_ended_sends().await;
        // Before discovery, so a request that left and returned is seen as new.
        let more_departed = matches!(departed, Departed::Discard)
            && deliveries::discard_departed(&self.push.database, now, DEPARTED).await? == DEPARTED;
        // A read that fills every free place may have left more behind.
        // With no place free, the pass waits for a send to end instead.
        let fills_free_places = |due: &[deliveries::Due]| free > 0 && due.len() as u64 == free;
        let mut due = if free == 0 {
            Vec::new()
        } else {
            deliveries::due(&self.push.database, now, free).await?
        };
        let mut more = more_departed || fills_free_places(&due);
        // A full batch is already waiting: observe nothing new, so that
        // unsent deliveries stay below one batch and one discovery.
        if !more {
            let unseen = deliveries::unseen(&self.push.database, now, DISCOVERY).await?;
            let mut unheld = false;
            for seen in &unseen {
                let hold = seen.recipient.request.notification_delay(seen.principal);
                unheld |= hold.is_zero();
                let due = now.saturating_add(hold);
                match self.push.observe_approval(&seen.recipient, now, due).await {
                    Ok(()) | Err(Error::PermissionDenied) => (),
                    Err(error) => return Err(error),
                }
            }
            // A held request is not due in the pass that first sees it.
            if unheld && free > 0 {
                due = deliveries::due(&self.push.database, now, free).await?;
            }
            more = unseen.len() as u64 == DISCOVERY || fills_free_places(&due);
        }
        if due.is_empty() {
            return outcome.map(|()| more);
        }
        // One read of the key serves the whole batch.
        let mut tx = self.push.database.begin_read_snapshot().await?;
        let key = repository::signing_key(&mut tx, &self.push.vault).await?;
        tx.commit().await?;
        let mut sends = self.sends.lock().await;
        for item in due {
            let (push, clock, key) = (self.push.clone(), Arc::clone(&self.clock), key.clone());
            sends.spawn(async move { push.attempt(item, &key, clock.as_ref()).await });
        }
        drop(sends);
        outcome.map(|()| more)
    }

    /// Check every delivery, one bounded page per statement, even with Web
    /// Push off.
    /// # Errors
    /// Returns a storage failure. The next run starts again from the first page.
    pub async fn discard_obsolete(&self) -> Result<(), Error> {
        let now = self.clock.now();
        let mut after = None;
        loop {
            after = deliveries::discard_obsolete(&self.push.database, now, after).await?;
            if after.is_none() {
                return Ok(());
            }
        }
    }
}

/// A POST that the push service did not accept.
pub(super) struct Rejection {
    error: Error,
    /// Whether a later POST of the same notification may be accepted.
    retry: bool,
    /// How long the service asked the sender to wait.
    retry_after: Option<Duration>,
}

impl Rejection {
    /// Why the service did not accept the POST, from a status that is no
    /// success. A 404 or 410 ends the subscription. The service is busy or
    /// failing on 429, 408 and 5xx. The Windows push service is also busy on
    /// 406, its answer to too many notifications. Any other status refuses
    /// this request for good.
    pub(super) fn reason(status: StatusCode, windows: bool) -> WebPushFailure {
        let busy = status.is_server_error()
            || matches!(
                status,
                StatusCode::TOO_MANY_REQUESTS | StatusCode::REQUEST_TIMEOUT
            )
            || (windows && status == StatusCode::NOT_ACCEPTABLE);
        match status {
            StatusCode::NOT_FOUND | StatusCode::GONE => WebPushFailure::Gone,
            _ if busy => WebPushFailure::Busy,
            _ => WebPushFailure::Refused,
        }
    }

    /// Only a busy service may accept a later POST.
    pub(super) fn refused(reason: WebPushFailure, retry_after: Option<Duration>) -> Self {
        Self {
            error: Error::Refused,
            retry: reason == WebPushFailure::Busy,
            retry_after,
        }
    }

    /// The wait before the attempt after this one, when `failed` earlier
    /// attempts were not accepted either. None stops the delivery.
    ///
    /// Waits start at ten seconds, double and stay at five minutes. A wait
    /// that the service asks for counts up to one hour, and never shortens
    /// Coral's own.
    fn wait(&self, failed: u32) -> Option<Duration> {
        const FIRST: Duration = Duration::from_secs(10);
        const LONGEST: Duration = Duration::from_mins(5);
        const LONGEST_ASKED: Duration = Duration::from_hours(1);
        let own = FIRST
            .saturating_mul(2_u32.saturating_pow(failed))
            .min(LONGEST);
        self.retry.then(|| {
            self.retry_after
                .map_or(own, |asked| asked.min(LONGEST_ASKED).max(own))
        })
    }
}

impl From<Error> for Rejection {
    /// The service may not have seen an unconfirmed request at all.
    fn from(error: Error) -> Self {
        Self {
            retry: matches!(error, Error::Unconfirmed),
            retry_after: None,
            error,
        }
    }
}

enum Preparation {
    Obsolete,
    Blocked,
    LostClaim,
    Ready(Box<PreparedApproval>),
}

struct PreparedApproval {
    action: RequiredActionNotification,
    browser: repository::RegisteredBrowser,
}

impl WebPush {
    async fn attempt(
        &self,
        due: deliveries::Due,
        key: &SecretKey,
        clock: &dyn Clock,
    ) -> Result<(), Error> {
        let client = self.client.as_ref().ok_or(Error::Disabled)?;
        let now = clock.now();
        let until = now.saturating_add(ApprovalDeliveries::LEASE);
        let Some(claim) = deliveries::claim(&self.database, due, now, until).await? else {
            return Ok(());
        };
        let mut tx = self.database.begin_read_snapshot().await?;
        let prepared = self.prepare(&mut tx, client.hosts(), &claim, now).await?;
        tx.commit().await?;

        let sent = match prepared {
            Preparation::Obsolete => return claim.discard(&self.database, clock.now()).await,
            Preparation::LostClaim => return Ok(()),
            // Skip the send and keep the subscription: the operator may allow
            // the host again.
            Preparation::Blocked => {
                metric::web_push_failed(WebPushFailure::Blocked);
                Err(Error::HostNotAllowed.into())
            }
            Preparation::Ready(approval) => {
                let now = clock.now();
                if now.saturating_add(PushClient::TIMEOUT) >= until {
                    return Ok(());
                }
                self.send_approval(client, &claim, &approval, key, now)
                    .await
            }
        };
        self.settle(&claim, sent, clock).await
    }

    /// Record what a send ended with. A service that may accept a later POST
    /// gets the delivery again after its wait. Any other answer completes the
    /// delivery. A failed write keeps the claim, so the send repeats once it
    /// lapses, as does a failed removal of a gone browser.
    ///
    /// A result that arrives after the claim lapsed changes nothing: the
    /// holder of the next claim decides.
    pub(super) async fn settle(
        &self,
        claim: &deliveries::Claim,
        sent: Result<(), Rejection>,
        clock: &dyn Clock,
    ) -> Result<(), Error> {
        let wait = match sent {
            Ok(()) => None,
            Err(Rejection {
                error: error @ Error::Database(_),
                ..
            }) => return Err(error),
            Err(rejection) => rejection.wait(claim.due.attempts),
        };
        let now = clock.now();
        match wait {
            Some(wait) => {
                claim
                    .retry(&self.database, now, now.saturating_add(wait))
                    .await?;
            }
            None => {
                claim.finish(&self.database, now).await?;
            }
        }
        Ok(())
    }

    async fn prepare(
        &self,
        tx: &mut Transaction<'_>,
        hosts: &PushHosts,
        claim: &deliveries::Claim,
        now: UnixNanos,
    ) -> Result<Preparation, Error> {
        let recipient = &claim.due.recipient;
        let Some(action) = RequiredActionNotification::current_in_transaction(
            tx,
            &recipient.user,
            &recipient.workspace,
            &recipient.request,
            now,
        )
        .await?
        else {
            return Ok(Preparation::Obsolete);
        };
        let browser = match repository::browser(
            tx,
            &self.vault,
            &recipient.user,
            &claim.due.browser,
            hosts,
            now,
        )
        .await
        {
            Ok(Some(browser)) => browser,
            Ok(None) => return Ok(Preparation::Obsolete),
            Err(Error::HostNotAllowed) => return Ok(Preparation::Blocked),
            Err(error) => return Err(error),
        };
        if !claim.current(tx, now).await? {
            return Ok(Preparation::LostClaim);
        }
        Ok(Preparation::Ready(Box::new(PreparedApproval {
            action,
            browser,
        })))
    }

    /// A request whose deadline passed is sent to no one.
    async fn send_approval(
        &self,
        client: &PushClient,
        claim: &deliveries::Claim,
        approval: &PreparedApproval,
        key: &SecretKey,
        now: UnixNanos,
    ) -> Result<(), Rejection> {
        let recipient = &claim.due.recipient;
        let action = &approval.action;
        let ttl = action.deadline.saturating_duration_since(now);
        if ttl.is_zero() {
            return Ok(());
        }
        let message = Notification {
            title: &action.title,
            body: &action.body,
            path: &action.action_path,
            tag: &action.id,
            request: Some((&recipient.workspace, &recipient.request)),
            ttl,
        };
        self.post(
            client,
            &recipient.user,
            &approval.browser,
            key,
            &message,
            now,
        )
        .await
    }

    /// Record the first observation. The first send is due at `due`.
    pub(super) async fn observe_approval(
        &self,
        recipient: &deliveries::Recipient,
        now: UnixNanos,
        due: UnixNanos,
    ) -> Result<(), Error> {
        let mut tx = self.begin(&recipient.user).await?;
        deliveries::observe(&mut tx, recipient, now, due).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Send one test to an existing browser. Success means service acceptance.
    /// # Errors
    /// Refuses disabled Web Push, inactive or unowned browsers and failed delivery.
    pub async fn send_test(
        &self,
        user: &AuthenticatedUser,
        endpoint: &str,
        now: UnixNanos,
    ) -> Result<(), Error> {
        let client = self.client.as_ref().ok_or(Error::Disabled)?;
        let endpoint = client.hosts().endpoint(endpoint)?;
        let mut tx = self.database.begin_read_snapshot().await?;
        OrganizationModule::new(self.database.clone())
            .check_inspection_in_transaction(&mut tx, user)
            .await?;
        let browser = repository::browser(
            &mut tx,
            &self.vault,
            user.user_id(),
            &repository::digest(&endpoint),
            client.hosts(),
            now,
        )
        .await?
        .ok_or(Error::NotRegistered)?;
        let key = repository::signing_key(&mut tx, &self.vault).await?;
        tx.commit().await?;

        let message = Notification {
            title: "Coral test notification",
            body: "Notifications are on in this browser.",
            path: "/settings/notifications",
            tag: "coral-test",
            request: None,
            ttl: Duration::from_secs(60),
        };
        self.post(client, user.user_id(), &browser, &key, &message, now)
            .await
            .map_err(|rejection| rejection.error)
    }

    /// Success means service acceptance. A 404 or 410 ends this User's
    /// registration of the browser.
    async fn post(
        &self,
        client: &PushClient,
        user: &UserId,
        browser: &repository::RegisteredBrowser,
        key: &SecretKey,
        message: &Notification<'_>,
        now: UnixNanos,
    ) -> Result<(), Rejection> {
        let endpoint = &browser.endpoint;
        let (parts, encrypted) = message
            .encrypted_post(endpoint, &browser.keys, key, &self.reef, now)?
            .into_parts();
        let answer = client
            .post(endpoint, parts.headers, encrypted)
            .await
            .map_err(|failure| {
                let (reason, error) = match failure {
                    PushFailure::Blocked => (WebPushFailure::Blocked, Error::HostNotAllowed),
                    PushFailure::Timeout => (WebPushFailure::Timeout, Error::Unconfirmed),
                    PushFailure::Network => (WebPushFailure::Network, Error::Unconfirmed),
                };
                metric::web_push_failed(reason);
                tracing::warn!(error.type = safe::kind(reason.as_str()), "Web Push failed");
                error
            })?;
        let status = answer.status;
        if status.is_success() {
            return Ok(());
        }
        let reason = Rejection::reason(status, endpoint.is_windows());
        metric::web_push_failed(reason);
        tracing::warn!(
            http.response.status_code = safe::number(status.as_u16()),
            error.type = safe::kind(reason.as_str()),
            "Web Push failed"
        );
        // Only tell Reef to unsubscribe if this response ended its registration.
        if reason == WebPushFailure::Gone && self.remove_gone(user, endpoint).await? {
            return Err(Error::Gone.into());
        }
        Err(Rejection::refused(reason, answer.retry_after))
    }

    async fn remove_gone(
        &self,
        user: &UserId,
        endpoint: &EndpointUrl<PushEndpoint>,
    ) -> Result<bool, Error> {
        let mut tx = self.database.begin().await?;
        let removed = repository::remove(&mut tx, user, endpoint).await?;
        tx.commit().await?;
        Ok(removed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coral_outbound::PushHosts;
    use jsonwebtoken::{DecodingKey, Validation};
    use web_push_native::p256::elliptic_curve::Generate as _;

    /// A send marked complete after a busy answer never reaches the browser.
    /// One repeated after a final answer never stops.
    #[test]
    fn only_a_busy_or_unconfirmed_service_is_asked_again() {
        let refused =
            |status, windows| Rejection::refused(Rejection::reason(status, windows), None);
        for (status, windows, retry) in [
            (StatusCode::TOO_MANY_REQUESTS, false, true),
            (StatusCode::REQUEST_TIMEOUT, false, true),
            (StatusCode::SERVICE_UNAVAILABLE, false, true),
            (StatusCode::INTERNAL_SERVER_ERROR, false, true),
            (StatusCode::NOT_ACCEPTABLE, true, true),
            (StatusCode::NOT_ACCEPTABLE, false, false),
            (StatusCode::BAD_REQUEST, true, false),
            (StatusCode::BAD_REQUEST, false, false),
            (StatusCode::FORBIDDEN, false, false),
            (StatusCode::PAYLOAD_TOO_LARGE, false, false),
            (StatusCode::GONE, false, false),
            (StatusCode::TEMPORARY_REDIRECT, false, false),
        ] {
            let rejection = refused(status, windows);
            assert!(matches!(rejection.error, Error::Refused));
            assert_eq!(rejection.retry, retry, "{status} {windows}");
            assert_eq!(rejection.wait(0).is_some(), retry, "{status} {windows}");
        }
        for (error, retry) in [
            (Error::Unconfirmed, true),
            (Error::HostNotAllowed, false),
            (Error::Gone, false),
            (Error::Unavailable, false),
        ] {
            let rejection = Rejection::from(error);
            assert_eq!(rejection.retry, retry);
            assert_eq!(rejection.wait(0).is_some(), retry);
        }
    }

    /// A wait that stays short hammers a failing service. One that grows
    /// past its limit leaves a browser unnotified after the service is back.
    #[test]
    fn waits_double_from_ten_seconds_to_five_minutes_and_obey_the_service_up_to_an_hour() {
        let busy = |asked: Option<u64>| {
            Rejection::refused(WebPushFailure::Busy, asked.map(Duration::from_secs))
        };
        for (failed, wait) in [
            (0, 10),
            (1, 20),
            (2, 40),
            (3, 80),
            (4, 160),
            (5, 300),
            (6, 300),
            (u32::MAX, 300),
        ] {
            assert_eq!(
                busy(None).wait(failed),
                Some(Duration::from_secs(wait)),
                "{failed}"
            );
        }
        for (failed, asked, wait) in [
            (0, 120, 120),
            (0, 3600, 3600),
            (0, 86_400, 3600),
            (0, 0, 10),
            (3, 30, 80),
            (9, 600, 600),
        ] {
            assert_eq!(
                busy(Some(asked)).wait(failed),
                Some(Duration::from_secs(wait)),
                "{failed} {asked}"
            );
        }
    }

    #[test]
    fn encrypted_notification_keeps_the_service_origin_and_signs_independently_of_ttl() {
        let endpoint = PushHosts::new(&["push.example.test".into()])
            .unwrap()
            .endpoint("https://push.example.test:8443/send/1")
            .unwrap();
        let key = SecretKey::generate();
        let secret = SecretKey::generate();
        let browser = BrowserKeys {
            public: secret.public_key(),
            auth: [7; 16],
        };
        let message = Notification {
            title: "Test",
            body: "Hello",
            path: "/settings/notifications",
            tag: "test",
            request: None,
            ttl: Duration::from_secs(30),
        };
        let build = |message: &Notification<'_>| {
            message.encrypted_post(
                &endpoint,
                &browser,
                &key,
                "https://reef.example.test",
                UnixNanos::new(5_000_000_000),
            )
        };
        let post = build(&message).unwrap();
        assert_eq!(post.headers()["ttl"], "30");
        assert_eq!(post.headers()["urgency"], "high");
        assert_eq!(post.headers()["content-encoding"], "aes128gcm");
        let auth = post.headers()["authorization"].to_str().unwrap();
        let (token, encoded) = auth
            .strip_prefix("vapid t=")
            .unwrap()
            .split_once(", k=")
            .unwrap();
        let public = key.public_key().as_affine().to_sec1_point(false);
        assert_eq!(encoded, URL_SAFE_NO_PAD.encode(public.as_bytes()));
        let mut validation = Validation::new(Algorithm::ES256);
        validation.validate_exp = false;
        validation.set_audience(&["https://push.example.test:8443"]);
        let verified = jsonwebtoken::decode::<serde_json::Value>(
            token,
            &DecodingKey::from_ec_der(public.as_bytes()),
            &validation,
        )
        .unwrap();
        assert_eq!(verified.claims.get("exp"), Some(&serde_json::json!(3605)));
        assert_eq!(
            verified.claims.get("sub"),
            Some(&serde_json::json!("https://reef.example.test"))
        );
        let plaintext = web_push_native::decrypt(post.into_body(), &secret, &browser.auth).unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&plaintext).unwrap(),
            serde_json::json!({
                "web_push": 8030,
                "notification": { "title": "Test", "body": "Hello", "tag": "test",
                    "navigate": "https://reef.example.test/settings/notifications",
                    "icon": "https://reef.example.test/notification-icon.png" }
            })
        );
        let long_body = "🌊\"".repeat(512);
        let workspace = WorkspaceId::parse("11111111-1111-4111-8111-111111111111").unwrap();
        for (request, data) in [
            (
                "approval/22222222-2222-4222-8222-222222222222",
                Some(serde_json::json!({
                    "approval": "workspaces/11111111-1111-4111-8111-111111111111/approvals/22222222-2222-4222-8222-222222222222"
                })),
            ),
            ("connection/33333333-3333-4333-8333-333333333333", None),
        ] {
            let request = RequiredActionRequest::parse(request).unwrap();
            let oversized = build(&Notification {
                body: &long_body,
                request: Some((&workspace, &request)),
                ..message
            })
            .unwrap();
            let trimmed =
                web_push_native::decrypt(oversized.into_body(), &secret, &browser.auth).unwrap();
            assert!(trimmed.len() < 2048);
            let value: serde_json::Value = serde_json::from_slice(&trimmed).unwrap();
            let notification = value.get("notification").unwrap();
            assert_eq!(
                notification.get("navigate").unwrap(),
                "https://reef.example.test/settings/notifications"
            );
            assert_eq!(notification.get("tag").unwrap(), "test");
            assert_eq!(notification.get("data"), data.as_ref());
            let body = notification.get("body").unwrap().as_str().unwrap();
            assert!(body.ends_with('…'));
        }
    }
}
