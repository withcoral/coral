//! Server-owned RFC 8628 device authorization. Browser reads never drive polling.
use std::time::Duration;

use coral_db::UnixNanos;
use coral_telemetry::safe;
use coral_workspace::{ChangeContext, WorkspaceId};
use serde::Deserialize;

use super::device_schedule::{Outcome, PollSchedule, Step, Timing};
use super::setup::{SetupAuthorizationState, StoredRequirement};
use super::setup_oauth::{advanced, end_open_authorization};
use super::{
    AccountModule, TokenExchangeFailure, device_repository, oauth, repository, setup_repository,
};
use crate::{Error, LifecycleAction, LifecycleOutcome, ProviderSetupId, ProviderSetupState};

#[derive(Deserialize)]
pub(super) struct DeviceResponse {
    pub(super) device_code: String,
    pub(super) user_code: String,
    pub(super) verification_uri: String,
    pub(super) expires_in: u64,
    #[serde(default = "default_interval")]
    pub(super) interval: u64,
}

/// The interval of a device code whose service names none (RFC 8628
/// section 3.2).
const DEFAULT_INTERVAL: Duration = Duration::from_secs(5);
/// The longest interval Coral accepts from a service.
const LONGEST_INTERVAL: Duration = Duration::from_hours(1);

const fn default_interval() -> u64 {
    DEFAULT_INTERVAL.as_secs()
}

impl DeviceResponse {
    /// How long the service asks a client to wait between polls. The
    /// response and the sealed flow hold it in whole seconds.
    const fn poll_interval(&self) -> Duration {
        Duration::from_secs(self.interval)
    }

    fn validate(&self, now: UnixNanos) -> Result<UnixNanos, Error> {
        let bounded = |value: &str, limit| {
            !value.is_empty() && value.len() <= limit && !value.chars().any(char::is_control)
        };
        if !bounded(&self.device_code, 4096)
            || !bounded(&self.user_code, 256)
            || self.expires_in == 0
            || self.interval == 0
            || self.interval > LONGEST_INTERVAL.as_secs()
        {
            return Err(Error::OAuthTokenExchange(
                TokenExchangeFailure::ResponseInvalid,
            ));
        }
        // Verification is browser navigation, not Coral's registered callback.
        // ConsentPolicy screens the address every time it is issued to Reef.
        let uri = url::Url::parse(&self.verification_uri)
            .map_err(|_error| Error::OAuthTokenExchange(TokenExchangeFailure::ResponseInvalid))?;
        if !bounded(&self.verification_uri, 4096)
            || !matches!(uri.scheme(), "http" | "https")
            || uri.host_str().is_none()
            || !uri.username().is_empty()
            || uri.password().is_some()
            || uri.fragment().is_some()
        {
            return Err(Error::OAuthTokenExchange(
                TokenExchangeFailure::ResponseInvalid,
            ));
        }
        now.checked_add(Duration::from_secs(self.expires_in))
            .ok_or(Error::OAuthTokenExchange(
                TokenExchangeFailure::ResponseInvalid,
            ))
    }
}

async fn request_device(
    policy: coral_outbound::DestinationPolicy,
    requirement: &StoredRequirement,
    authentication: &oauth::TokenAuthentication<'_>,
) -> Result<DeviceResponse, Error> {
    let client = authentication.policy.ok_or(Error::AccountInput)?;
    let scopes = requirement.scope_format.encode(&requirement.scopes);
    let mut form = vec![("client_id", client.client_id.as_str())];
    if !scopes.is_empty() {
        form.push(("scope", scopes.as_str()));
    }
    if let Some(resource) = &requirement.resource {
        form.push(("resource", resource));
    }
    let (status, body) = oauth::form_request(
        oauth::TokenEndpoint {
            url: &requirement.authorization_endpoint,
            destination_policy: policy,
        },
        &form,
        authentication,
    )
    .await?;
    oauth::check_response(status, &body)?;
    serde_json::from_slice(&body)
        .map_err(|_error| Error::OAuthTokenExchange(TokenExchangeFailure::ResponseInvalid))
}

impl AccountModule {
    pub(super) fn spawn_setup_device(
        &self,
        context: &ChangeContext,
        owner: &WorkspaceId,
        id: &ProviderSetupId,
        generation: String,
        requirement: StoredRequirement,
    ) {
        let module = self.clone();
        let context = context.clone();
        let owner = owner.clone();
        let id = id.clone();
        self.track_device_task(async move {
            let started = module.started();
            let lease = match module.claim_device(&owner, &generation, &context).await {
                Ok(Some(lease)) => lease,
                // Another worker holds the job.
                Ok(None) => return,
                Err(error) => return log_worker_stop(&owner, WorkerStop::Claim, &error),
            };
            let result = module
                .poll_setup_device(&context, &owner, &id, &requirement, started, &lease)
                .await;
            if let Some(error) = says_nothing_about_the_grant(&result) {
                return log_worker_stop(&owner, WorkerStop::Poll, error);
            }
            let context = advanced(&context, started);
            if let Err(error) = lease.renew(context.occurred_at()).await {
                return log_worker_stop(&owner, WorkerStop::Renew, &error);
            }
            // A failed fence must not affect a replacement flow. Settlement checks it again.
            match module
                .finish_setup_device(&context, &owner, &id, &generation, result, &lease)
                .await
            {
                Ok(settled) => {
                    if let SettledSetupDevice::Publish(grant_id, publish) = &settled
                        && let Err(error) = module
                            .settle_setup_publication(
                                &context,
                                &owner,
                                &id,
                                *grant_id,
                                publish.clone(),
                            )
                            .await
                    {
                        return log_worker_stop(&owner, WorkerStop::Settle, &error);
                    }
                    if let Err(error) = lease.finish().await {
                        log_worker_stop(&owner, WorkerStop::Finish, &error);
                    }
                    // The sign-in is settled; only the discovery it unblocked failed.
                    if matches!(settled, SettledSetupDevice::Discover)
                        && let Err(error) =
                            module.retry_setup_discovery(&context, &owner, &id).await
                    {
                        tracing::warn!(
                            coral.workspace.id = safe::id(&owner),
                            error.type = safe::kind(error.code()),
                            "failed to retry a Provider Setup's discovery after its device sign-in"
                        );
                    }
                }
                Err(error) => log_worker_stop(&owner, WorkerStop::Settle, &error),
            }
        });
    }

    async fn poll_setup_device(
        &self,
        context: &ChangeContext,
        owner: &WorkspaceId,
        id: &ProviderSetupId,
        requirement: &StoredRequirement,
        started: super::Started<'_>,
        lease: &Lease,
    ) -> Result<oauth::TokenResponse, Error> {
        let generation = &lease.job.id;
        let mut tx = self.providers.database.begin().await?;
        self.lock_pre_ready(&mut tx, &advanced(context, started), owner, id)
            .await?;
        let row = setup_repository::load(&mut tx, owner, id)
            .await?
            .ok_or(Error::AccountNotFound)?;
        require_setup_flow(&row, generation)?;
        let secret = self
            .client_secret(
                &mut tx,
                owner,
                &super::oauth_client_secret_repository::Target::Setup(id),
                row.contract.oauth_client(),
            )
            .await?;
        tx.commit().await?;
        let authentication = oauth::TokenAuthentication {
            policy: row.contract.oauth_client(),
            secret: secret.as_ref(),
        };
        // Read before any request leaves Coral, so that a missing deadline is
        // never masked by what the service answers.
        let deadline = row
            .authorization_expires_at
            .ok_or_else(no_stored_deadline)?;
        let (device, schedule) = if row.user_code.is_some() {
            let private = row.private_flow.as_deref().ok_or_else(no_stored_flow)?;
            let device =
                repository::decode_device(&self.vault.open_sealed(&id.to_string(), private)?)?;
            let schedule = PollSchedule::resumed(lease.timing(), deadline);
            (device, schedule)
        } else {
            let device =
                request_device(self.providers.outbound_policy, requirement, &authentication)
                    .await?;
            let now = advanced(context, started);
            let expires = device.validate(now.occurred_at())?.min(deadline);
            let private = self
                .vault
                .seal(&id.to_string(), &repository::encode_device(&device)?)?;
            let schedule = PollSchedule::issued(now.occurred_at(), device.poll_interval(), expires);
            let mut tx = self.providers.database.begin().await?;
            lease.hold(&mut tx, now.occurred_at()).await?;
            self.lock_pre_ready(&mut tx, &now, owner, id).await?;
            let current = setup_repository::load(&mut tx, owner, id)
                .await?
                .ok_or(Error::AccountNotFound)?;
            require_setup_flow(&current, generation)?;
            setup_repository::set_device(
                &mut tx, owner, id, generation, &device, &private, expires,
            )
            .await?;
            lease.store(&mut tx, schedule.timing()).await?;
            tx.commit().await?;
            (device, schedule)
        };
        Polling {
            device,
            schedule,
            context,
            started,
            requirement,
            authentication,
            lease,
        }
        .run(self.providers.outbound_policy, |now| async move {
            let mut tx = self.providers.database.begin().await?;
            self.lock_pre_ready(&mut tx, &now, owner, id).await?;
            let current = setup_repository::load(&mut tx, owner, id)
                .await?
                .ok_or(Error::AccountNotFound)?;
            require_setup_flow(&current, generation)?;
            tx.commit().await?;
            Ok(())
        })
        .await
    }

    async fn finish_setup_device(
        &self,
        context: &ChangeContext,
        owner: &WorkspaceId,
        id: &ProviderSetupId,
        generation: &str,
        result: Result<oauth::TokenResponse, Error>,
        lease: &Lease,
    ) -> Result<SettledSetupDevice, Error> {
        let mut tx = self.providers.database.begin().await?;
        lease.hold(&mut tx, context.occurred_at()).await?;
        let (authority, loaded) = self.lock_pre_ready(&mut tx, context, owner, id).await?;
        let row = setup_repository::load(&mut tx, owner, id)
            .await?
            .ok_or(Error::AccountNotFound)?;
        if require_setup_flow(&row, generation).is_err()
            || !matches!(
                loaded.setup.state(),
                ProviderSetupState::Ready | ProviderSetupState::AwaitingAuthorization
            )
        {
            tx.commit().await?;
            return Ok(SettledSetupDevice::None);
        }
        let discover =
            result.is_ok() && loaded.setup.state() == ProviderSetupState::AwaitingAuthorization;
        let settled = if discover {
            SettledSetupDevice::Discover
        } else if result.is_ok()
            && let Some(publish) = row.publish.clone()
        {
            SettledSetupDevice::Publish(row.grant_id, publish)
        } else {
            SettledSetupDevice::None
        };
        let outcome = match result {
            Ok(token) => {
                let ciphertext = self
                    .vault
                    .seal(generation, &repository::encode_token(&token)?)?;
                setup_repository::seal_authorization(
                    &mut tx,
                    owner,
                    id,
                    &ciphertext,
                    &token.granted_scope(),
                    token
                        .refresh_token
                        .as_ref()
                        .is_some_and(|token| !token.is_empty()),
                    token.expires_at,
                )
                .await?;
                if discover {
                    crate::repository::update_setup_state(
                        &mut tx,
                        owner,
                        id,
                        &[ProviderSetupState::AwaitingAuthorization],
                        &ProviderSetupState::AwaitingDiscovery,
                    )
                    .await?;
                }
                LifecycleOutcome::Succeeded
            }
            Err(error) => {
                let state = if matches!(
                    error,
                    Error::OAuthTokenExchange(TokenExchangeFailure::DeviceExpired)
                ) {
                    SetupAuthorizationState::Expired
                } else {
                    SetupAuthorizationState::Failed
                };
                end_open_authorization(
                    &mut tx,
                    owner,
                    id,
                    state,
                    Some(oauth::authorization_failure_code(&error)),
                )
                .await?;
                LifecycleOutcome::Failed
            }
        };
        super::event(
            &mut tx,
            context,
            owner,
            authority,
            LifecycleAction::AccountAuthorizationCompleted,
            false,
            &id.to_string(),
            outcome,
        )
        .await?;
        tx.commit().await?;
        Ok(settled)
    }
}

enum SettledSetupDevice {
    None,
    Discover,
    Publish(super::ProviderAccountId, super::SetupPublication),
}

fn require_setup_flow(row: &super::setup::Provisional, generation: &str) -> Result<(), Error> {
    if row.credential_generation != generation
        || row.authorization_state != SetupAuthorizationState::Pending
    {
        return Err(Error::ProviderSetupNotApplicable);
    }
    Ok(())
}

impl AccountModule {
    pub(super) fn spawn_account_device(
        &self,
        context: &ChangeContext,
        owner: &WorkspaceId,
        id: super::AuthorizationId,
        requirement: StoredRequirement,
    ) {
        let module = self.clone();
        let context = context.clone();
        let owner = owner.clone();
        self.track_device_task(async move {
            let started = module.started();
            let lease = match module.claim_device(&owner, &id.to_string(), &context).await {
                Ok(Some(lease)) => lease,
                // Another worker holds the job.
                Ok(None) => return,
                Err(error) => return log_worker_stop(&owner, WorkerStop::Claim, &error),
            };
            let result = module
                .poll_account_device(&context, &owner, id, &requirement, started, &lease)
                .await;
            if let Some(error) = says_nothing_about_the_grant(&result) {
                return log_worker_stop(&owner, WorkerStop::Poll, error);
            }
            let context = advanced(&context, started);
            if let Err(error) = lease.renew(context.occurred_at()).await {
                return log_worker_stop(&owner, WorkerStop::Renew, &error);
            }
            let settled = match result {
                Ok(token) => module
                    .complete(
                        &context,
                        &owner,
                        id,
                        super::CredentialMaterial::OAuth(token),
                    )
                    .await
                    .map(|_| ()),
                Err(error) => {
                    let outcome = if matches!(
                        error,
                        Error::OAuthTokenExchange(TokenExchangeFailure::DeviceExpired)
                    ) {
                        super::TerminatedAuthorization::Expired
                    } else {
                        super::TerminatedAuthorization::Failed
                    };
                    module
                        .end_authorization(
                            &context,
                            &owner,
                            id,
                            outcome,
                            Some(oauth::authorization_failure_code(&error)),
                        )
                        .await
                        .map(|_| ())
                }
            };
            match settled {
                Ok(()) => {
                    if let Err(error) = lease.finish().await {
                        log_worker_stop(&owner, WorkerStop::Finish, &error);
                    }
                }
                Err(error) => log_worker_stop(&owner, WorkerStop::Settle, &error),
            }
        });
    }

    async fn device_account(
        &self,
        tx: &mut coral_db::Transaction<'_>,
        context: &ChangeContext,
        owner: &WorkspaceId,
        id: super::AuthorizationId,
    ) -> Result<super::LoadedAuthorization, Error> {
        self.scope_authority(tx, context.actor(), owner).await?;
        let row = super::load_authorization(tx, owner, id).await?;
        self.check_authorization_actor(tx, context.actor(), owner, &row)
            .await?;
        if !row.is_open()
            || context.occurred_at() >= row.expires_at
            || super::provider_contract(tx, owner, &row.provider_id).await? != row.contract
        {
            return Err(Error::AccountInput);
        }
        Ok(row)
    }

    async fn poll_account_device(
        &self,
        context: &ChangeContext,
        owner: &WorkspaceId,
        id: super::AuthorizationId,
        requirement: &StoredRequirement,
        started: super::Started<'_>,
        lease: &Lease,
    ) -> Result<oauth::TokenResponse, Error> {
        use super::state::{AuthorizationPhase, PendingAuthorizationFlow};
        let mut tx = self.providers.database.begin().await?;
        let row = self
            .device_account(&mut tx, &advanced(context, started), owner, id)
            .await?;
        let saved = match &row.phase {
            AuthorizationPhase::DeviceTokenStaged { sealed_token, .. } => {
                let token = repository::decode_token(
                    &self.vault.open_sealed(&id.to_string(), sealed_token)?,
                )?;
                tx.commit().await?;
                return Ok(token);
            }
            AuthorizationPhase::Pending(PendingAuthorizationFlow::DevicePolling {
                sealed_flow,
                ..
            }) => Some(sealed_flow),
            AuthorizationPhase::Pending(PendingAuthorizationFlow::DeviceAwaitingCode) => None,
            _ => return Err(Error::AccountInput),
        };
        let secret = self
            .provider_client_secret(
                &mut tx,
                owner,
                &row.provider_id,
                row.contract.oauth_client(),
            )
            .await?;
        tx.commit().await?;
        let authentication = oauth::TokenAuthentication {
            policy: row.contract.oauth_client(),
            secret: secret.as_ref(),
        };
        let (device, schedule) = if let Some(sealed_flow) = saved {
            let device =
                repository::decode_device(&self.vault.open_sealed(&id.to_string(), sealed_flow)?)?;
            let schedule = PollSchedule::resumed(lease.timing(), row.expires_at);
            (device, schedule)
        } else {
            let device =
                request_device(self.providers.outbound_policy, requirement, &authentication)
                    .await?;
            let now = advanced(context, started);
            let expires = device.validate(now.occurred_at())?.min(row.expires_at);
            let private = self
                .vault
                .seal(&id.to_string(), &repository::encode_device(&device)?)?;
            let schedule = PollSchedule::issued(now.occurred_at(), device.poll_interval(), expires);
            let mut tx = self.providers.database.begin().await?;
            lease.hold(&mut tx, now.occurred_at()).await?;
            self.device_account(&mut tx, &now, owner, id).await?;
            repository::set_device(&mut tx, owner, id, &device, &private, expires).await?;
            lease.store(&mut tx, schedule.timing()).await?;
            tx.commit().await?;
            (device, schedule)
        };
        let token = Polling {
            device,
            schedule,
            context,
            started,
            requirement,
            authentication,
            lease,
        }
        .run(self.providers.outbound_policy, |now| async move {
            let mut tx = self.providers.database.begin().await?;
            self.device_account(&mut tx, &now, owner, id).await?;
            tx.commit().await?;
            Ok(())
        })
        .await?;
        let now = advanced(context, started);
        let mut tx = self.providers.database.begin().await?;
        let current = self.device_account(&mut tx, &now, owner, id).await?;
        let authority = self.scope_authority(&mut tx, now.actor(), owner).await?;
        lease.hold(&mut tx, now.occurred_at()).await?;
        let private = self
            .vault
            .seal(&id.to_string(), &repository::encode_token(&token)?)?;
        repository::stage_device_token(&mut tx, owner, id, &private).await?;
        super::event(
            &mut tx,
            &now,
            owner,
            authority,
            LifecycleAction::AccountAuthorizationExchanging,
            current.is_user_caller(),
            &id.to_string(),
            LifecycleOutcome::Accepted,
        )
        .await?;
        tx.commit().await?;
        Ok(token)
    }
}

/// Protocol state shared by setup and published Accounts; each owner supplies its live fence.
struct Polling<'a> {
    device: DeviceResponse,
    schedule: PollSchedule,
    context: &'a ChangeContext,
    started: super::Started<'a>,
    requirement: &'a StoredRequirement,
    authentication: oauth::TokenAuthentication<'a>,
    lease: &'a Lease,
}

impl Polling<'_> {
    async fn run<F: std::future::Future<Output = Result<(), Error>> + Send>(
        mut self,
        policy: coral_outbound::DestinationPolicy,
        mut check: impl FnMut(ChangeContext) -> F + Send,
    ) -> Result<oauth::TokenResponse, Error> {
        let client_id = &self
            .authentication
            .policy
            .ok_or(Error::AccountInput)?
            .client_id;
        loop {
            let now = advanced(self.context, self.started);
            let at = now.occurred_at();
            let step = self.schedule.step(at);
            if step == Step::Expired {
                return Err(Error::OAuthTokenExchange(
                    TokenExchangeFailure::DeviceExpired,
                ));
            }
            self.lease.renew(at).await?;
            if let Step::Wait(wait) = step {
                tokio::time::sleep(wait).await;
                continue;
            }
            check(now).await?;
            // A lost response may have requested slow_down or consumed the whole
            // request timeout. Persist conservative timing before the request leaves Coral.
            let mut tx = self.lease.module.providers.database.begin().await?;
            self.lease.hold(&mut tx, at).await?;
            self.lease
                .store(&mut tx, self.schedule.before_request(at))
                .await?;
            tx.commit().await?;
            let mut form = vec![
                ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
                ("device_code", self.device.device_code.as_str()),
                ("client_id", client_id.as_str()),
            ];
            if let Some(resource) = &self.requirement.resource {
                form.push(("resource", resource));
            }
            let result = oauth::token_request(
                oauth::TokenEndpoint {
                    url: &self.requirement.token_endpoint,
                    destination_policy: policy,
                },
                &form,
                &self.authentication,
            )
            .await;
            let at = self.started.now_from(self.context.occurred_at());
            let outcome = match result {
                Err(Error::OAuthTokenExchange(TokenExchangeFailure::AuthorizationPending)) => {
                    Outcome::Pending
                }
                Err(Error::OAuthTokenExchange(TokenExchangeFailure::SlowDown)) => Outcome::SlowDown,
                Err(Error::OAuthTokenExchange(TokenExchangeFailure::Timeout)) => Outcome::NoAnswer,
                Ok(token) => return token.usable(&self.requirement.scopes, client_id, at),
                Err(error) => return Err(error),
            };
            let next = self.schedule.after_poll(at, outcome);
            let mut tx = self.lease.module.providers.database.begin().await?;
            self.lease.hold(&mut tx, at).await?;
            self.lease.store(&mut tx, next).await?;
            tx.commit().await?;
        }
    }
}

/// A device sign-in that shows a user code, or is exchanging, stored its
/// flow. A row without it is corrupt: the worker reads it for no caller.
fn no_stored_flow() -> Error {
    Error::CorruptData("device sign-in holds no stored flow".into())
}

/// A Setup's device sign-in stored its deadline when it opened.
fn no_stored_deadline() -> Error {
    Error::CorruptData("device sign-in holds no stored deadline".into())
}

/// The error of a poll that stopped because the database gave no answer, or
/// because the worker lost its lease. Neither says anything about the device
/// grant, so the worker ends nothing. After an unanswered write it keeps its
/// lease unfinished, and recovery resumes the job once the lease lapses. After
/// a lost lease the job is another worker's already, or recovery's to resume.
fn says_nothing_about_the_grant(result: &Result<oauth::TokenResponse, Error>) -> Option<&Error> {
    result
        .as_ref()
        .err()
        .filter(|error| error.is_operational() || matches!(error, Error::DeviceLeaseLost))
}

/// The step at which a device worker stopped before it settled its sign-in
/// and removed its job.
#[derive(Clone, Copy)]
enum WorkerStop {
    Claim,
    Poll,
    Renew,
    Settle,
    Finish,
}

/// Records why a device worker stopped early. Its job stays, so recovery
/// resumes or removes it once the lease has ended. The record names the
/// Workspace and the error's code, never a device code, a user code or a
/// token.
fn log_worker_stop(owner: &WorkspaceId, stop: WorkerStop, error: &Error) {
    match stop {
        WorkerStop::Claim => tracing::warn!(
            coral.workspace.id = safe::id(owner),
            error.type = safe::kind(error.code()),
            "a device sign-in worker failed to claim its job"
        ),
        WorkerStop::Poll => tracing::warn!(
            coral.workspace.id = safe::id(owner),
            error.type = safe::kind(error.code()),
            "a device sign-in worker stopped polling: the database gave no answer, or the lease was lost"
        ),
        WorkerStop::Renew => tracing::warn!(
            coral.workspace.id = safe::id(owner),
            error.type = safe::kind(error.code()),
            "a device sign-in worker failed to renew its lease before it recorded the result"
        ),
        WorkerStop::Settle => tracing::warn!(
            coral.workspace.id = safe::id(owner),
            error.type = safe::kind(error.code()),
            "a device sign-in worker failed to record the sign-in's result"
        ),
        WorkerStop::Finish => tracing::warn!(
            coral.workspace.id = safe::id(owner),
            error.type = safe::kind(error.code()),
            "a device sign-in worker failed to remove its job after it recorded the result"
        ),
    }
}

/// How long a worker's lease on its job runs from a claim or a renewal. A job
/// whose worker died waits this long for recovery, and so does a job that
/// recovery could not resume.
pub(crate) const LEASE: Duration = Duration::from_secs(45);

/// The instant a lease that is claimed or renewed at `now` ends.
fn lease_end(now: UnixNanos) -> UnixNanos {
    now.saturating_add(LEASE)
}

struct Lease {
    module: AccountModule,
    owner: WorkspaceId,
    job: device_repository::Job,
    token: String,
}
impl Lease {
    /// The timing the job stored when this worker claimed it.
    const fn timing(&self) -> Timing {
        Timing {
            interval: self.job.interval,
            next_poll_at: self.job.next_poll_at,
        }
    }
    async fn hold(&self, tx: &mut coral_db::Transaction<'_>, now: UnixNanos) -> Result<(), Error> {
        device_repository::renew(
            tx,
            &self.owner,
            &self.job.id,
            &self.token,
            now,
            lease_end(now),
        )
        .await
    }
    async fn renew(&self, now: UnixNanos) -> Result<(), Error> {
        let mut tx = self.module.providers.database.begin().await?;
        self.hold(&mut tx, now).await?;
        tx.commit().await?;
        Ok(())
    }
    /// Stores the timing the poll schedule gave.
    async fn store(&self, tx: &mut coral_db::Transaction<'_>, timing: Timing) -> Result<(), Error> {
        device_repository::schedule(
            tx,
            &self.owner,
            &self.job.id,
            &self.token,
            timing.interval,
            timing.next_poll_at,
        )
        .await
    }
    async fn finish(&self) -> Result<(), Error> {
        let mut tx = self.module.providers.database.begin().await?;
        device_repository::finish(&mut tx, &self.owner, &self.job.id, &self.token).await?;
        tx.commit().await?;
        Ok(())
    }
}

impl AccountModule {
    fn track_device_task(&self, task: impl Future<Output = ()> + Send + 'static) {
        let mut tasks = self
            .runtime
            .device_tasks
            .lock()
            .expect("device tasks mutex poisoned");
        if self
            .runtime
            .device_stopped
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return;
        }
        tasks.retain(|task| !task.is_finished());
        tasks.push(tokio::spawn(task));
    }

    async fn claim_device(
        &self,
        owner: &WorkspaceId,
        id: &str,
        context: &ChangeContext,
    ) -> Result<Option<Lease>, Error> {
        let mut tx = self.providers.database.begin().await?;
        let token = uuid::Uuid::new_v4().to_string();
        let job = device_repository::claim(
            &mut tx,
            owner,
            id,
            &self.runtime.device_worker_id,
            &token,
            context.occurred_at(),
            lease_end(context.occurred_at()),
        )
        .await?;
        tx.commit().await?;
        Ok(job.map(|job| Lease {
            module: self.clone(),
            owner: owner.clone(),
            job,
            token,
        }))
    }

    /// Resumes durable device authorizations whose previous worker lease has ended.
    /// Bootstrap calls this periodically; browser reads never schedule token requests.
    /// A job that cannot be resumed is logged and its lease is moved one lease
    /// on, behind the other jobs, so it never holds them back. Recovery tries
    /// it again after each later lease for as long as it fails, and never
    /// removes it. A job whose lease cannot be moved is logged too. It keeps
    /// the lease it had, so it stays ahead of the jobs that were moved.
    /// # Errors
    /// Returns a failure to read the jobs, and any failure in which the
    /// database gave no answer: every later job would fail the same way.
    pub async fn recover_device_authorizations(&self, now: UnixNanos) -> Result<(), Error> {
        let mut tx = self.providers.database.begin_read_snapshot().await?;
        let recoverable = device_repository::recoverable(&mut tx, now).await?;
        tx.commit().await?;
        let organization =
            coral_workspace::OrganizationModule::new(self.providers.database.clone());
        for device_repository::Recoverable { key, job } in recoverable {
            let recovered = match job {
                Ok(job) => self.recover_device_job(&organization, job, now).await,
                Err(error) => Err(error),
            };
            let Err(error) = recovered else {
                continue;
            };
            if error.is_operational() {
                return Err(error);
            }
            // A definite answer is about this job alone: stored data that does
            // not decode, or a lookup that fails for it.
            tracing::warn!(
                coral.workspace.id = key.workspace().as_ref().map(safe::id),
                error.type = safe::kind(error.code()),
                "failed to recover a device sign-in job; recovery tries it again later"
            );
            let Err(error) = self.defer_device_job(&key, now).await else {
                continue;
            };
            if error.is_operational() {
                return Err(error);
            }
            // The job keeps its place ahead of the others. They still get
            // their turn in this pass.
            tracing::warn!(
                coral.workspace.id = key.workspace().as_ref().map(safe::id),
                error.type = safe::kind(error.code()),
                "failed to move a device sign-in job that recovery could not resume behind the other jobs"
            );
        }
        Ok(())
    }

    /// Moves a job that recovery could not resume one lease on.
    async fn defer_device_job(
        &self,
        key: &device_repository::StoredKey,
        now: UnixNanos,
    ) -> Result<(), Error> {
        let mut tx = self.providers.database.begin().await?;
        device_repository::defer(&mut tx, key, now, lease_end(now)).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Resumes one recoverable job: restarts its worker while its authorization
    /// is still open, and removes the job when it is not.
    async fn recover_device_job(
        &self,
        organization: &coral_workspace::OrganizationModule,
        job: device_repository::Job,
        now: UnixNanos,
    ) -> Result<(), Error> {
        let owner = job.workspace_id.clone();
        let user = job.actor_user_id.clone();
        let actor = match organization.resolve_user_authority(&user).await {
            Ok(actor) => actor,
            // The User left the Organization, or was disabled in it.
            Err(coral_workspace::Error::PermissionDenied(
                coral_workspace::Denial::NoOrganizationMembership
                | coral_workspace::Denial::OrganizationMembershipRequired,
            )) => coral_workspace::AuthenticatedUser::without_organization_membership(user),
            Err(error) => return Err(error.into()),
        };
        let trace = job.trace_id;
        let context = ChangeContext::new(actor, now, trace);
        let mut tx = self.providers.database.begin().await?;
        if let device_repository::Target::Setup(id) = &job.target {
            if let Some(row) = setup_repository::load(&mut tx, &owner, id).await?
                && row.credential_generation == job.id
            {
                if row.authorization_state == SetupAuthorizationState::Pending
                    && let Some(requirement) = StoredRequirement::from_contract(&row.contract)
                {
                    tx.commit().await?;
                    self.spawn_setup_device(&context, &owner, id, job.id, requirement);
                    return Ok(());
                }
                if row.authorization_state == SetupAuthorizationState::Succeeded
                    && let Some(publish) = row.publish
                {
                    let grant_id = row.grant_id;
                    tx.commit().await?;
                    if let Some(lease) = self.claim_device(&owner, &job.id, &context).await? {
                        self.settle_setup_publication(&context, &owner, id, grant_id, publish)
                            .await?;
                        lease.finish().await?;
                    }
                    return Ok(());
                }
            }
        } else if let device_repository::Target::Account(id) = job.target {
            let row = match super::load_authorization(&mut tx, &owner, id).await {
                Ok(row) => Some(row),
                Err(Error::AccountNotFound) => None,
                Err(error) => return Err(error),
            };
            if let Some(row) = row
                && row.is_open()
                && let Some(requirement) = StoredRequirement::from_contract(&row.contract)
            {
                tx.commit().await?;
                self.spawn_account_device(&context, &owner, id, requirement);
                return Ok(());
            }
        }
        tx.commit().await?;
        if let Some(lease) = self.claim_device(&owner, &job.id, &context).await? {
            lease.finish().await?;
        }
        Ok(())
    }

    /// Stops this instance's pollers and releases their leases for another server.
    /// Durable authorization, device codes, deadlines and polling schedules remain intact.
    /// # Errors
    /// Returns persistence failures while releasing leases.
    /// # Panics
    /// Panics if a previous worker poisoned the task registry mutex.
    pub async fn stop_device_authorizations(&self) -> Result<(), Error> {
        self.abort_device_authorizations();
        let tasks = {
            let mut tasks = self
                .runtime
                .device_tasks
                .lock()
                .expect("device tasks mutex poisoned");
            self.runtime
                .device_stopped
                .store(true, std::sync::atomic::Ordering::SeqCst);
            std::mem::take(&mut *tasks)
        };
        for task in &tasks {
            task.abort();
        }
        for task in tasks {
            drop(task.await);
        }
        let mut tx = self.providers.database.begin().await?;
        device_repository::release(&mut tx, &self.runtime.device_worker_id).await?;
        tx.commit().await?;
        Ok(())
    }
}

impl AccountModule {
    /// Cancels local device workers without discarding their durable work.
    /// Use `stop_device_authorizations` when shutdown can await lease release.
    /// # Panics
    /// Panics if a previous worker poisoned the task registry mutex.
    pub fn abort_device_authorizations(&self) {
        let tasks = self
            .runtime
            .device_tasks
            .lock()
            .expect("device tasks mutex poisoned");
        self.runtime
            .device_stopped
            .store(true, std::sync::atomic::Ordering::SeqCst);
        for task in tasks.iter() {
            task.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Error, says_nothing_about_the_grant};

    // Catches: a worker that lost its lease, or whose write got no answer,
    // ending a sign-in that another worker or a later recovery still holds.
    #[test]
    fn a_lost_lease_or_an_unanswered_write_says_nothing_about_the_grant() {
        let stops: [(Error, bool); 4] = [
            (Error::DeviceLeaseLost, true),
            (Error::Database(coral_db::Error::WriterBusy), true),
            (Error::AccountInput, false),
            (
                Error::CorruptData("stored token does not decode".into()),
                false,
            ),
        ];
        for (error, says_nothing) in stops {
            let label = format!("{error:?}");
            assert_eq!(
                says_nothing_about_the_grant(&Err(error)).is_some(),
                says_nothing,
                "{label}"
            );
        }
    }
}
