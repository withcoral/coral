//! Managed-service (`[cloud]`) Control Plane synchronization, durable
//! Enterprise Features and pause caching, Execution bucket metering, and
//! Organization Owner billing and deletion workflows.

#![cfg_attr(
    test,
    allow(
        unused_crate_dependencies,
        reason = "dev-dependencies serve the unit test suite"
    )
)]

use std::collections::HashSet;
use std::fmt;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use coral_db::{Clock, Database, Transaction, UnixNanos};
use coral_edition::{CloudEdition, Edition, EditionCheck, LicenseRefusal};
use coral_outbound::{Configured, DestinationPolicy, EndpointUrl, read_bounded_body};
use coral_workspace::{AuthenticatedUser, AuthorityRefusal, OrganizationModule};
use serde::{Deserialize, Serialize};
use url::Url;
use zeroize::Zeroizing;

mod repository;

#[cfg(test)]
mod tests;

/// Base periodic-pass cadence for `[cloud]` state refresh and dirty bucket pushes.
pub const SYNC_PASS_INTERVAL: Duration = Duration::from_secs(15);

/// Poll cadence against `POST ${cloud.url}/usage` while Executions are paused.
pub const PAUSED_POLL_INTERVAL: Duration = Duration::from_secs(30);

/// Backstop poll cadence against `POST ${cloud.url}/usage` while unpaused and idle.
pub const IDLE_POLL_INTERVAL: Duration = Duration::from_secs(60);

/// Maximum 5-minute UTC Execution buckets pushed in one `POST ${cloud.url}/usage` call.
pub const MAX_BUCKETS_PER_PUSH: usize = 288;

/// Timeout applied to each outbound Control Plane HTTPS request.
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

pub use coral_credentials::{BearerToken as CloudToken, BearerTokenError as CloudTokenError};

/// Minimum character length for a Cell Control Plane bearer token.
pub const MIN_CLOUD_TOKEN_CHARS: usize = CloudToken::MIN_LEN;

/// Maximum IEEE-754 exact JSON integer (`Number.MAX_SAFE_INTEGER`, `2^53 - 1`).
const MAX_JSON_SAFE_INTEGER: u64 = (1 << 53) - 1;

const MAX_CONTROL_PLANE_RESPONSE_BYTES: usize = 64 * 1024;

/// Reason new `Program Run` Executions are paused on a `[cloud]` Organization.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionsPausedReason {
    /// Subscription is `unpaid` or `canceled`.
    PaymentRequired,
    /// Current billing-period overage spend reached `monthlySpendLimitCents`.
    SpendLimitReached,
}

impl ExecutionsPausedReason {
    /// Storage and wire spelling of this pause reason.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PaymentRequired => "payment_required",
            Self::SpendLimitReached => "spend_limit_reached",
        }
    }

    /// Parses `"payment_required"` or `"spend_limit_reached"`.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "payment_required" => Some(Self::PaymentRequired),
            "spend_limit_reached" => Some(Self::SpendLimitReached),
            _ => None,
        }
    }
}

/// Runtime grant persisted in `cloud_grant`. Commercial Plans never enter the cache.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CloudStateSnapshot {
    /// Edition the Control Plane grants to this Cell.
    #[serde(deserialize_with = "deserialize_edition")]
    pub edition: Edition,
    /// Enabled Enterprise Feature IDs.
    pub features: Vec<String>,
    /// Why new runs are paused, or `None` when live.
    pub executions_paused_reason: Option<ExecutionsPausedReason>,
}

impl CloudStateSnapshot {
    /// Converts the grant into the [`CloudEdition`] installed in [`EditionCheck`].
    #[must_use]
    pub fn cloud_edition(&self) -> CloudEdition {
        CloudEdition::new(self.edition, self.features.iter().cloned())
    }
}

fn parse_edition(value: &str) -> Option<Edition> {
    match value {
        "community" => Some(Edition::Community),
        "enterprise" => Some(Edition::Enterprise),
        _ => None,
    }
}

fn deserialize_edition<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Edition, D::Error> {
    parse_edition(&String::deserialize(deserializer)?)
        .ok_or_else(|| serde::de::Error::custom("unknown cloud edition"))
}

/// Subscription lifecycle state reported by `GET ${cloud.url}/billing`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CloudSubscriptionState {
    /// Self-serve free trial period.
    Trialing,
    /// Paid and current.
    Active,
    /// Payment retry in progress (Executions still live).
    PastDue,
    /// Retries exhausted (Executions paused with `payment_required`).
    Unpaid,
    /// Subscription canceled (Executions paused with `payment_required`).
    Canceled,
    /// Staff billing-exempt Organization.
    Exempt,
}

/// Payment collection method reported by `GET ${cloud.url}/billing`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CloudCollectionMethod {
    /// Self-serve card or automatic payment method.
    ChargeAutomatically,
    /// Custom invoiced Subscription.
    SendInvoice,
}

/// Current billing-period Execution usage reported by `GET ${cloud.url}/billing`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CloudExecutionUsage {
    /// Executions used in the current billing period.
    pub used: u64,
    /// Included Executions, if the Control Plane knows the allowance.
    pub included: Option<u64>,
    /// Estimated overage in cents, if the Control Plane knows the price.
    pub estimated_overage_cents: Option<u64>,
}

/// Commercial terms and allowed actions, rendered as plain text in Reef.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BillingDisplay {
    /// Plan comparisons, with exactly one current Plan.
    pub plans: Vec<BillingOption>,
    /// Pending change and effective date.
    pub scheduled_change: Option<String>,
    /// Rate description for additional runs.
    pub overage_rate: Option<String>,
    /// Action to open the payment portal, if available.
    pub portal_label: Option<String>,
    /// Whether the Owner can edit the overage limit.
    pub can_set_spend_limit: bool,
}

/// One Plan on the comparison page. Only the Control Plane interprets its terms.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BillingOption {
    /// Display name.
    pub name: String,
    /// Formatted price or contract label.
    pub price: String,
    /// Billing frequency, empty for custom pricing.
    pub cadence: String,
    /// Included runs or contract duration.
    pub allowance: String,
    /// Introduction to the highlights.
    pub lead: String,
    /// Included benefits.
    pub highlights: Vec<String>,
    /// This is the Organization's current Plan.
    pub current: bool,
    /// Offer a link to contact sales.
    pub contact_sales: bool,
    /// Change the Owner can currently confirm, if any.
    pub change: Option<BillingChange>,
    /// Optional terms for comparing prices across billing periods.
    pub comparison: Option<BillingComparison>,
}

/// Display text only. An offer is still accepted by its opaque change ID.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BillingComparison {
    /// Options with the same period label appear together.
    pub period: String,
    /// Optional savings beside the period label.
    pub savings: Option<String>,
    /// Short display name within the period.
    pub name: String,
    /// Price for comparison.
    pub price: String,
    /// Unit of the comparison price.
    pub unit: String,
    /// Amount and frequency actually billed.
    pub billing: String,
}

/// An offer to change the Subscription.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BillingChange {
    /// Opaque precondition to return unchanged on submission.
    pub id: String,
    /// Action and confirmation title.
    pub label: String,
    /// Terms the Owner confirms.
    pub confirmation: String,
    /// Emphasize this action in the comparison.
    pub primary: bool,
}

/// Organization billing summary returned by Control Plane `/billing*` endpoints.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CloudBilling {
    /// Commercial terms for the Owner.
    pub display: BillingDisplay,
    /// Runtime grant returned with the view to apply changes immediately.
    pub grant: CloudStateSnapshot,
    /// Current Subscription state.
    pub state: CloudSubscriptionState,
    /// ISO-8601 trial end timestamp when `state == Trialing`.
    pub trial_ends_at: Option<String>,
    /// ISO-8601 current billing-period start timestamp.
    pub current_period_start: String,
    /// ISO-8601 current billing-period end timestamp.
    pub current_period_end: String,
    /// Payment collection method (`Card` vs `Invoice`).
    pub collection_method: CloudCollectionMethod,
    /// Current billing-period Execution counts and estimated overage.
    pub executions: CloudExecutionUsage,
    /// Optional monthly overage spend limit in cents (`None` when uncapped).
    pub monthly_spend_limit_cents: Option<u64>,
}

/// Startup failure when booting [`CloudModule`].
#[derive(Debug, thiserror::Error)]
pub enum CloudBootError {
    /// The Edition source rejected `[cloud].url` (e.g. untrusted origin on a released build).
    #[error(transparent)]
    Edition(#[from] LicenseRefusal),
    /// Outbound HTTP client construction failed.
    #[error("failed to build [cloud] HTTP client: {0}")]
    HttpClient(#[source] reqwest::Error),
    /// Reading persisted `cloud_grant` failed.
    #[error(transparent)]
    Cloud(#[from] CloudError),
}

/// Failure of a [`CloudModule`] operation.
#[derive(Debug, thiserror::Error)]
pub enum CloudError {
    /// Caller does not hold the enabled Organization Owner role.
    #[error("permission denied")]
    PermissionDenied,
    /// Caller or Control Plane rejected request input (`HTTP 400`).
    #[error("invalid cloud request: {0}")]
    InvalidInput(&'static str),
    /// Control Plane reported a state conflict (`HTTP 404` / `HTTP 409`).
    #[error("cloud billing state conflict")]
    Conflict,
    /// Control Plane rate-limited the request (`HTTP 429`).
    #[error("cloud control plane rate limit exceeded")]
    RateLimited,
    /// Control Plane was unreachable, unauthorized, or returned an unexpected response.
    #[error("cloud control plane is unavailable")]
    ControlPlaneUnavailable,
    /// Organization authority could not be verified.
    #[error("Organization authority is unavailable")]
    Unavailable,
    /// Stored `cloud_grant` or `cloud_execution_buckets` data does not match Coral's schema.
    #[error("cloud state is corrupt: {0}")]
    CorruptData(&'static str),
    /// Database error.
    #[error("cloud storage failed: {0}")]
    Database(#[from] coral_db::Error),
}

impl CloudError {
    /// Stable telemetry error code.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::PermissionDenied => "permission_denied",
            Self::InvalidInput(_) => "invalid_input",
            Self::Conflict => "conflict",
            Self::RateLimited => "rate_limited",
            Self::ControlPlaneUnavailable => "control_plane_unavailable",
            Self::Unavailable => "unavailable",
            Self::CorruptData(_) => "corrupt_data",
            Self::Database(_) => "database",
        }
    }

    /// The database error behind this failure, if any.
    #[must_use]
    pub const fn database_error(&self) -> Option<&coral_db::Error> {
        match self {
            Self::Database(error) => Some(error),
            Self::PermissionDenied
            | Self::InvalidInput(_)
            | Self::Conflict
            | Self::RateLimited
            | Self::ControlPlaneUnavailable
            | Self::Unavailable
            | Self::CorruptData(_) => None,
        }
    }

    /// The database error behind this failure, by value, or this error back when none is present.
    ///
    /// # Errors
    ///
    /// Returns `self` when no database error is behind it.
    pub fn into_database_error(self) -> Result<coral_db::Error, Self> {
        match self {
            Self::Database(error) => Ok(error),
            other => Err(other),
        }
    }

    /// The Workspace refusal this error wraps, if any.
    #[must_use]
    pub const fn workspace_refusal(&self) -> Option<AuthorityRefusal> {
        match self {
            Self::PermissionDenied => Some(AuthorityRefusal::PermissionDenied),
            Self::InvalidInput(_)
            | Self::Conflict
            | Self::RateLimited
            | Self::ControlPlaneUnavailable
            | Self::Unavailable
            | Self::CorruptData(_)
            | Self::Database(_) => None,
        }
    }
}

impl From<coral_workspace::Error> for CloudError {
    fn from(error: coral_workspace::Error) -> Self {
        match error.into_database_error() {
            Ok(db_error) => Self::Database(db_error),
            Err(other) if other.refusal() == Some(AuthorityRefusal::PermissionDenied) => {
                Self::PermissionDenied
            }
            Err(_other) => Self::Unavailable,
        }
    }
}

/// Configuration passed to [`CloudModule::boot`].
pub struct CloudBootConfig {
    /// Initialized deployment database.
    pub database: Arc<Database>,
    /// Shared instance clock (`Launcher::clock()`).
    pub clock: Arc<dyn Clock>,
    /// Operator outbound destination policy.
    pub policy: DestinationPolicy,
    /// Control Plane Cell endpoint (`[cloud].url`).
    pub url: EndpointUrl<Configured>,
    /// Cell Control Plane bearer token (`[cloud].token_env`).
    pub token: CloudToken,
    /// Shared process [`EditionCheck`] handle.
    pub edition: EditionCheck,
    /// Organization Host URL (`[listeners.web].public_url`).
    pub human_interface: Url,
}

/// Deep module owning `[cloud]` Control Plane communication, durable `cloud_grant`
/// caching, live [`EditionCheck`] updates, Execution bucket metering, and
/// Organization Owner billing and deletion workflows.
#[derive(Clone)]
pub struct CloudModule {
    inner: Arc<Inner>,
}

struct CachedState {
    revision: Option<i64>,
    paused_reason: Option<ExecutionsPausedReason>,
    last_polled_at: Option<UnixNanos>,
    synced_since_boot: bool,
}

struct Inner {
    database: Arc<Database>,
    clock: Arc<dyn Clock>,
    organization: OrganizationModule,
    client: coral_outbound::Client,
    url: EndpointUrl<Configured>,
    token: CloudToken,
    edition: EditionCheck,
    organization_name: String,
    human_interface_origin: String,
    billing_url: String,
    cached: RwLock<CachedState>,
}

impl fmt::Debug for CloudModule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CloudModule")
            .field("url", &self.inner.url)
            .field("token", &self.inner.token)
            .field("organization_name", &self.inner.organization_name)
            .finish_non_exhaustive()
    }
}

impl CloudModule {
    /// Loads any persisted `cloud_grant` snapshot, configures `edition` for `[cloud]`,
    /// and initializes [`CloudModule`] with cached Enterprise Features and pause state.
    ///
    /// # Errors
    ///
    /// Fails if `edition` refuses `url`, if persisted `cloud_grant` cannot be read,
    /// or if the outbound HTTP client cannot be constructed.
    pub async fn boot(config: CloudBootConfig) -> Result<Self, CloudBootError> {
        let CloudBootConfig {
            database,
            clock,
            policy,
            url,
            token,
            edition,
            human_interface,
        } = config;
        let stored = {
            let mut tx = database
                .begin_read_snapshot()
                .await
                .map_err(CloudError::from)?;
            let loaded = repository::load_state(&mut tx).await?;
            tx.commit().await.map_err(CloudError::from)?;
            loaded
        };
        let initial_edition = stored.as_ref().map(|state| state.snapshot.cloud_edition());
        edition.configure_cloud(url.as_url(), initial_edition)?;
        let client = coral_outbound::Client::new(policy, REQUEST_TIMEOUT)
            .map_err(CloudBootError::HttpClient)?;
        let cached = match stored {
            Some(state) => CachedState {
                revision: Some(state.revision),
                paused_reason: state.snapshot.executions_paused_reason,
                last_polled_at: Some(state.synced_at),
                synced_since_boot: false,
            },
            None => CachedState {
                revision: None,
                paused_reason: None,
                last_polled_at: None,
                synced_since_boot: false,
            },
        };
        let host = human_interface.host_str().unwrap_or_default();
        let organization_name = host.split('.').next().unwrap_or_default().to_owned();
        let human_interface_origin = human_interface.origin().ascii_serialization();
        let billing_url = format!("{human_interface_origin}/organization/billing");
        let organization = OrganizationModule::new(Arc::clone(&database));
        Ok(Self {
            inner: Arc::new(Inner {
                database,
                clock,
                organization,
                client,
                url,
                token,
                edition,
                organization_name,
                human_interface_origin,
                billing_url,
                cached: RwLock::new(cached),
            }),
        })
    }

    fn install_in_memory(
        &self,
        stored: &repository::StoredCloudState,
        local_activity_at: Option<UnixNanos>,
        mark_boot_synced: bool,
    ) {
        let mut cached = self
            .inner
            .cached
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if cached
            .revision
            .is_none_or(|existing| stored.revision >= existing)
        {
            self.inner
                .edition
                .set_cloud_edition(stored.snapshot.cloud_edition());
            cached.revision = Some(stored.revision);
            cached.paused_reason = stored.snapshot.executions_paused_reason;
        }
        if let Some(at) = local_activity_at {
            cached.last_polled_at = Some(at);
        }
        if mark_boot_synced {
            cached.synced_since_boot = true;
        }
    }

    fn endpoint(&self, suffix: &str) -> Url {
        let mut target = self.inner.url.as_url().clone();
        let base = target.path().trim_end_matches('/');
        target.set_path(&format!("{base}/{suffix}"));
        target
    }

    fn auth_header(&self) -> Result<reqwest::header::HeaderValue, CloudError> {
        let bearer = Zeroizing::new(format!("Bearer {}", self.inner.token.expose()));
        let mut header = reqwest::header::HeaderValue::from_str(&bearer)
            .map_err(|_error| CloudError::ControlPlaneUnavailable)?;
        header.set_sensitive(true);
        Ok(header)
    }

    fn request_control_plane(
        &self,
        method: reqwest::Method,
        suffix: &str,
    ) -> Result<reqwest::RequestBuilder, CloudError> {
        let url = self.endpoint(suffix);
        Ok(self
            .inner
            .client
            .request(method, &url)
            .map_err(|_rejected| CloudError::ControlPlaneUnavailable)?
            .header(reqwest::header::AUTHORIZATION, self.auth_header()?))
    }

    /// Organization Name derived from the first DNS label of the Organization Host.
    #[must_use]
    pub fn organization_name(&self) -> &str {
        &self.inner.organization_name
    }

    /// Full Reef Billing & Usage URL (`https://<Organization Host>/organization/billing`).
    #[must_use]
    pub fn billing_url(&self) -> &str {
        &self.inner.billing_url
    }

    /// Cached Execution pause reason, or `None` when Executions are live.
    #[must_use]
    pub fn paused_reason(&self) -> Option<ExecutionsPausedReason> {
        self.inner
            .cached
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .paused_reason
    }

    /// Records one accepted `Program Run` Execution in its 5-minute UTC bucket inside `tx`.
    ///
    /// # Errors
    ///
    /// Returns any database write error so acceptance and metering commit or roll back together.
    pub async fn record_execution_in_transaction(
        &self,
        tx: &mut Transaction<'_>,
        accepted_at: UnixNanos,
    ) -> Result<(), coral_db::Error> {
        repository::increment_bucket(tx, accepted_at).await
    }

    /// Persists an inbound Control Plane state snapshot and updates [`EditionCheck`] and
    /// cached pause state in memory immediately.
    ///
    /// # Errors
    ///
    /// Returns a database error if `cloud_grant` cannot be persisted.
    pub async fn apply_pushed_state(
        &self,
        snapshot: CloudStateSnapshot,
        now: UnixNanos,
    ) -> Result<(), CloudError> {
        let mut tx = self.inner.database.begin().await?;
        let stored = repository::upsert_authoritative_state(&mut tx, &snapshot, now).await?;
        tx.commit().await?;
        self.install_in_memory(&stored, Some(now), false);
        Ok(())
    }

    /// Refreshes [`EditionCheck`] and cached pause state from persisted `cloud_grant`.
    ///
    /// # Errors
    ///
    /// Returns a database or corruption error if `cloud_grant` cannot be read or decoded.
    pub async fn refresh_from_database(&self) -> Result<(), CloudError> {
        let _revision = self.observe_database_revision().await?;
        Ok(())
    }

    async fn observe_database_revision(&self) -> Result<Option<i64>, CloudError> {
        let mut tx = self.inner.database.begin_read_snapshot().await?;
        let stored = repository::load_state(&mut tx).await?;
        tx.commit().await?;
        if let Some(stored) = &stored {
            self.install_in_memory(stored, None, false);
        }
        Ok(stored.map(|state| state.revision))
    }

    /// Runs one periodic `[cloud]` pass: refreshes in-memory state from `cloud_grant`
    /// and syncs dirty Execution buckets or due polls with `POST ${cloud.url}/usage`.
    ///
    /// # Errors
    ///
    /// Returns any database or Control Plane error from the sync attempt.
    pub async fn sync_pass(&self) -> Result<(), CloudError> {
        let observed_revision = self.observe_database_revision().await?;
        let started_at = self.inner.clock.now();
        let dirty = self.read_dirty_buckets(started_at).await?;
        if !dirty.is_empty() || self.poll_due(started_at) {
            self.push_usage(&dirty, observed_revision).await?;
        }
        Ok(())
    }

    fn poll_due(&self, now: UnixNanos) -> bool {
        let cached = self
            .inner
            .cached
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        if !cached.synced_since_boot {
            return true;
        }
        let required = if cached.paused_reason.is_some() {
            PAUSED_POLL_INTERVAL
        } else {
            IDLE_POLL_INTERVAL
        };
        let Some(last_polled_at) = cached.last_polled_at else {
            return true;
        };
        now.saturating_duration_since(last_polled_at) >= required
    }

    /// Best-effort shutdown flush: pushes up to [`MAX_BUCKETS_PER_PUSH`] dirty buckets
    /// to `POST ${cloud.url}/usage` when any bucket has `count > synced_count`.
    ///
    /// # Errors
    ///
    /// Returns any database or Control Plane error from the flush attempt.
    pub async fn flush_dirty(&self) -> Result<(), CloudError> {
        let observed_revision = self.observe_database_revision().await?;
        let started_at = self.inner.clock.now();
        let dirty = self.read_dirty_buckets(started_at).await?;
        if dirty.is_empty() {
            return Ok(());
        }
        self.push_usage(&dirty, observed_revision).await
    }

    async fn read_dirty_buckets(
        &self,
        now: UnixNanos,
    ) -> Result<Vec<repository::ExecutionBucket>, CloudError> {
        let min_bucket_start = min_bucket_cutoff(now);
        let mut tx = self.inner.database.begin_read_snapshot().await?;
        let dirty =
            repository::unsynced_buckets(&mut tx, min_bucket_start, MAX_BUCKETS_PER_PUSH).await?;
        tx.commit().await?;
        Ok(dirty)
    }

    async fn push_usage(
        &self,
        dirty: &[repository::ExecutionBucket],
        observed_revision: Option<i64>,
    ) -> Result<(), CloudError> {
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct UsageBucketPayload {
            bucket_start: String,
            count: i64,
        }

        #[derive(Serialize)]
        struct UsagePayload {
            buckets: Vec<UsageBucketPayload>,
        }

        let buckets: Vec<UsageBucketPayload> = dirty
            .iter()
            .map(|entry| UsageBucketPayload {
                bucket_start: DateTime::<Utc>::from_timestamp_nanos(entry.bucket_start.get())
                    .format("%Y-%m-%dT%H:%M:%SZ")
                    .to_string(),
                count: entry.count,
            })
            .collect();

        let response = self
            .request_control_plane(reqwest::Method::POST, "usage")?
            .json(&UsagePayload { buckets })
            .send()
            .await
            .map_err(|_error| CloudError::ControlPlaneUnavailable)?;

        let snapshot = decode_control_plane_json::<CloudStateSnapshot>(response).await?;
        let synced_at = self.inner.clock.now();
        let mut tx = self.inner.database.begin().await?;
        repository::advance_synced_buckets(&mut tx, dirty).await?;
        repository::prune_buckets(&mut tx, synced_at, min_bucket_cutoff(synced_at)).await?;
        let stored =
            repository::upsert_polled_state(&mut tx, &snapshot, synced_at, observed_revision)
                .await?;
        tx.commit().await?;
        self.install_in_memory(&stored, Some(synced_at), true);
        Ok(())
    }

    /// Reads active directory emails for the Owner's Members page. These are
    /// display hints only, never evidence for admission or linking a User.
    ///
    /// # Errors
    ///
    /// Denies non-Owners before any HTTP call. Returns no partial list if
    /// the Control Plane fails or repeats a continuation.
    pub async fn active_member_emails(
        &self,
        actor: &AuthenticatedUser,
    ) -> Result<HashSet<String>, CloudError> {
        self.active_member_emails_with_clock(actor, Instant::now)
            .await
    }

    async fn active_member_emails_with_clock(
        &self,
        actor: &AuthenticatedUser,
        now: impl Fn() -> Instant,
    ) -> Result<HashSet<String>, CloudError> {
        #[derive(Deserialize)]
        struct ActiveMembers {
            emails: Vec<String>,
            after: Option<String>,
        }

        self.inner.organization.check_owner(actor).await?;
        let mut emails = HashSet::new();
        let mut cursors = HashSet::new();
        let mut after = None;
        // All pages share one timeout so a directory outage cannot block the
        // Members page for a full request timeout per page.
        let deadline = now() + REQUEST_TIMEOUT;
        loop {
            let remaining = deadline
                .checked_duration_since(now())
                .filter(|duration| !duration.is_zero())
                .ok_or(CloudError::ControlPlaneUnavailable)?;
            let mut request =
                self.request_control_plane(reqwest::Method::GET, "memberships/active")?;
            if let Some(cursor) = after {
                request = request.query(&[("after", cursor)]);
            }
            let response = request
                .timeout(remaining)
                .send()
                .await
                .map_err(|_error| CloudError::ControlPlaneUnavailable)?;
            let page: ActiveMembers = decode_control_plane_json(response).await?;
            emails.extend(
                page.emails
                    .into_iter()
                    .map(|email| email.trim().to_ascii_lowercase()),
            );
            let Some(cursor) = page.after else {
                return Ok(emails);
            };
            if !cursors.insert(cursor.clone()) {
                return Err(CloudError::ControlPlaneUnavailable);
            }
            after = Some(cursor);
        }
    }

    /// Reads the Organization's billing summary from `GET ${cloud.url}/billing` (Owner-only).
    ///
    /// # Errors
    ///
    /// Denies non-Owners with [`CloudError::PermissionDenied`] before making any HTTP call.
    pub async fn billing(&self, actor: &AuthenticatedUser) -> Result<CloudBilling, CloudError> {
        self.inner.organization.check_owner(actor).await?;
        let observed_revision = self.observe_database_revision().await?;
        let response = self
            .request_control_plane(reqwest::Method::GET, "billing")?
            .send()
            .await
            .map_err(|_error| CloudError::ControlPlaneUnavailable)?;
        self.persist_polled_billing_response(response, observed_revision)
            .await
    }

    /// Switches the Organization's self-serve Plan via `POST ${cloud.url}/billing/plan` (Owner-only).
    ///
    /// # Errors
    ///
    /// Denies non-Owners, maps Control Plane conflicts, and updates `cloud_grant` + [`EditionCheck`] before returning.
    pub async fn switch_plan(
        &self,
        actor: &AuthenticatedUser,
        change_id: &str,
    ) -> Result<CloudBilling, CloudError> {
        self.inner.organization.check_owner(actor).await?;
        if change_id.is_empty()
            || change_id.len() > 128
            || !change_id.bytes().all(|b| b.is_ascii_graphic())
        {
            return Err(CloudError::InvalidInput("invalid change ID"));
        }
        let response = self
            .request_control_plane(reqwest::Method::POST, "billing/plan")?
            .json(&serde_json::json!({"changeId": change_id}))
            .send()
            .await
            .map_err(|_error| CloudError::ControlPlaneUnavailable)?;
        self.persist_authoritative_billing_response(response).await
    }

    /// Sets or clears the Organization's monthly overage spend cap via `PUT ${cloud.url}/billing/spend-cap` (Owner-only).
    ///
    /// # Errors
    ///
    /// Denies non-Owners and rejects values that exceed JSON safe-integer precision.
    pub async fn set_spend_limit(
        &self,
        actor: &AuthenticatedUser,
        monthly_spend_limit_cents: Option<u64>,
    ) -> Result<CloudBilling, CloudError> {
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct SpendCapPayload {
            monthly_spend_limit_cents: Option<u64>,
        }

        self.inner.organization.check_owner(actor).await?;
        if let Some(cents) = monthly_spend_limit_cents
            && cents > MAX_JSON_SAFE_INTEGER
        {
            return Err(CloudError::InvalidInput(
                "monthly overage limit is out of range",
            ));
        }
        let response = self
            .request_control_plane(reqwest::Method::PUT, "billing/spend-cap")?
            .json(&SpendCapPayload {
                monthly_spend_limit_cents,
            })
            .send()
            .await
            .map_err(|_error| CloudError::ControlPlaneUnavailable)?;
        self.persist_authoritative_billing_response(response).await
    }

    /// Opens a Stripe Billing Portal session via `POST ${cloud.url}/billing/portal` (Owner-only).
    ///
    /// An empty `return_url` defaults to [`Self::billing_url`].
    ///
    /// # Errors
    ///
    /// Denies non-Owners and rejects `return_url` values outside the Organization Host.
    pub async fn open_billing_portal(
        &self,
        actor: &AuthenticatedUser,
        return_url: &str,
    ) -> Result<String, CloudError> {
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct PortalRequest<'a> {
            return_url: &'a str,
        }

        #[derive(Deserialize)]
        struct PortalResponse {
            url: String,
        }

        self.inner.organization.check_owner(actor).await?;
        let trimmed = return_url.trim();
        let resolved_return_url = if trimmed.is_empty() {
            self.billing_url()
        } else {
            let parsed = Url::parse(trimmed)
                .map_err(|_error| CloudError::InvalidInput("invalid billing portal returnUrl"))?;
            if !parsed.username().is_empty()
                || parsed.password().is_some()
                || parsed.origin().ascii_serialization() != self.inner.human_interface_origin
            {
                return Err(CloudError::InvalidInput(
                    "billing portal returnUrl must match the Organization Host",
                ));
            }
            trimmed
        };
        let response = self
            .request_control_plane(reqwest::Method::POST, "billing/portal")?
            .json(&PortalRequest {
                return_url: resolved_return_url,
            })
            .send()
            .await
            .map_err(|_error| CloudError::ControlPlaneUnavailable)?;
        let portal: PortalResponse = decode_control_plane_json(response).await?;
        let parsed_portal =
            Url::parse(&portal.url).map_err(|_error| CloudError::ControlPlaneUnavailable)?;
        if parsed_portal.scheme() != "https" {
            return Err(CloudError::ControlPlaneUnavailable);
        }
        Ok(portal.url)
    }

    /// Triggers Organization deletion via `POST ${cloud.url}/delete` after verifying `confirm_name` (Owner-only).
    ///
    /// # Errors
    ///
    /// Denies non-Owners and rejects mismatched `confirm_name` without calling the Control Plane.
    pub async fn delete_organization(
        &self,
        actor: &AuthenticatedUser,
        confirm_name: &str,
    ) -> Result<(), CloudError> {
        #[derive(Serialize)]
        struct DeletePayload<'a> {
            user: &'a str,
        }

        self.inner.organization.check_owner(actor).await?;
        if self.inner.organization_name.is_empty()
            || confirm_name.trim() != self.inner.organization_name
        {
            return Err(CloudError::InvalidInput(
                "confirmation does not match the Organization Name",
            ));
        }
        let response = self
            .request_control_plane(reqwest::Method::POST, "delete")?
            .json(&DeletePayload {
                user: actor.user_id().as_str(),
            })
            .send()
            .await
            .map_err(|_error| CloudError::ControlPlaneUnavailable)?;
        let _ignored = read_control_plane_success_bytes(response).await?;
        Ok(())
    }

    async fn persist_polled_billing_response(
        &self,
        response: reqwest::Response,
        observed_revision: Option<i64>,
    ) -> Result<CloudBilling, CloudError> {
        let billing: CloudBilling = decode_control_plane_json(response).await?;
        let synced_at = self.inner.clock.now();
        let mut tx = self.inner.database.begin().await?;
        let stored =
            repository::upsert_polled_state(&mut tx, &billing.grant, synced_at, observed_revision)
                .await?;
        tx.commit().await?;
        self.install_in_memory(&stored, Some(synced_at), true);
        Ok(billing)
    }

    async fn persist_authoritative_billing_response(
        &self,
        response: reqwest::Response,
    ) -> Result<CloudBilling, CloudError> {
        let billing: CloudBilling = decode_control_plane_json(response).await?;
        let synced_at = self.inner.clock.now();
        let mut tx = self.inner.database.begin().await?;
        let stored =
            repository::upsert_authoritative_state(&mut tx, &billing.grant, synced_at).await?;
        tx.commit().await?;
        self.install_in_memory(&stored, Some(synced_at), true);
        Ok(billing)
    }
}

fn min_bucket_cutoff(now: UnixNanos) -> UnixNanos {
    now.checked_sub(repository::MAX_BUCKET_AGE)
        .unwrap_or(UnixNanos::new(0))
}

async fn read_control_plane_success_bytes(
    response: reqwest::Response,
) -> Result<Vec<u8>, CloudError> {
    let status = response.status();
    match status.as_u16() {
        200..=299 => read_bounded_body(response, MAX_CONTROL_PLANE_RESPONSE_BYTES)
            .await
            .map_err(|_error| CloudError::ControlPlaneUnavailable),
        400 => Err(CloudError::InvalidInput("control plane rejected request")),
        404 | 409 => Err(CloudError::Conflict),
        429 => Err(CloudError::RateLimited),
        _ => Err(CloudError::ControlPlaneUnavailable),
    }
}

async fn decode_control_plane_json<T: serde::de::DeserializeOwned>(
    response: reqwest::Response,
) -> Result<T, CloudError> {
    let bytes = read_control_plane_success_bytes(response).await?;
    serde_json::from_slice(&bytes).map_err(|_error| CloudError::ControlPlaneUnavailable)
}
