//! User access tokens issued at Coral's token endpoint, and the Refresh Grants
//! that renew them without another interactive sign-in.
//!
//! # Interface
//!
//! - [`UserTokens::redeem_code`] spends an authorization code and issues an
//!   access token for the target the Adapter resolved. When the client
//!   declared the `refresh_token` grant, it also starts a Refresh Grant and
//!   returns its first refresh token.
//! - [`UserTokens::refresh`] exchanges a current refresh token for a new
//!   access token and its single-use successor.
//! - [`UserTokens::revoke`] ends the Refresh Grant a current or consumed
//!   refresh token belongs to.
//! - [`UserTokens::start_web_session`] takes a Reef Refresh Grant from its
//!   client and holds it behind an opaque session handle;
//!   [`UserTokens::web_session_token`] mints that session's Reef access
//!   tokens; [`UserTokens::end_web_session`] ends the session and its grant.
//! - [`retire_for_access_removal_in_transaction`] ends the Refresh Grants an
//!   access removal takes away, in the removal's transaction.
//!
//! # Invariants
//!
//! A Refresh Grant fixes the User, client, canonical resource, private
//! audience, and Workspace of its sign-in; a refresh can never change them.
//! Its absolute expiry is fixed at the sign-in, and rotation never extends it.
//! Each refresh token is spent at most once: presenting a consumed token, or
//! two refreshes racing on one token, ends the whole grant, including the
//! newest token. A presentation with the wrong client, resource, or audience
//! changes nothing. Refresh rechecks current enabled Organization Membership
//! and, for a Workspace-scoped grant, current Workspace inspection authority,
//! holding the rows that removal and disablement change. Losing either
//! refuses the refresh; losing a Membership deletes the grants it supported,
//! so rejoining revives none. Revocation ends only refresh: access tokens
//! already issued keep their own expiry and live authority checks.
//!
//! An authorization code is spent in the transaction that writes what it
//! issues. A redemption that cannot issue (storage does not answer, or a
//! token cannot be made) rolls the spend back and leaves the code
//! redeemable. One refusal spends the code and issues nothing: a code that
//! repeats every binding and is presented for a target it does not support.
//! A spent code is refused, and that refusal changes nothing.
//!
//! Only the SHA-256 digest of a refresh token is stored. Nothing is returned
//! before its writes commit. A storage failure is reported as
//! [`TokenRefusal::Unavailable`] and a stored row that does not decode as
//! [`TokenRefusal::Corrupt`], never as a rejected credential.

mod repository;
pub use repository::hold_web_session_in_transaction;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod web_session_tests;

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use coral_db::{Database, QueryExecutor, Transaction, UnixNanos};
use coral_workspace::{
    AuthenticatedPrincipal, AuthenticatedUser, ChangeContext, OrganizationModule, OrganizationRole,
    PreparedAccessRemoval, PrincipalKind, UserId, WorkspaceId, WorkspaceModule,
};
use ring::rand::{SecureRandom as _, SystemRandom};
use sha2::{Digest as _, Sha256};
use zeroize::Zeroizing;

use crate::authorization_codes::{
    AuthorizationCodeError, AuthorizationCodes, AuthorizationGrant, CodeRedemption,
};
use crate::oauth_clients::AuthenticatedClient;
use crate::repository::{StoredUpstreamSubject, upstream_subject};
use crate::session::{LifetimeBound, UserAccessTokenInput};
use crate::sign_in_credentials::{
    self, CredentialFingerprint, NewPassword, PasswordCheck, PasswordRefusal, SignInCredentialError,
};
use crate::{IssuedAccessToken, PrivateAudience, SessionTokenIssuer};

/// How long a Refresh Grant can refresh when the operator sets no lifetime.
pub const DEFAULT_REFRESH_GRANT_LIFETIME: Duration = Duration::from_hours(24 * 30);

/// The most Refresh Grants one User holds through one client. Starting
/// another ends that client's oldest, never another client's.
const MAX_GRANTS_PER_CLIENT: u64 = 64;

/// How long a Web Session's access token lasts at most. Each serves one
/// request, so few remain valid once the session ends.
const WEB_SESSION_TOKEN_LIFETIME: Duration = Duration::from_mins(5);

/// The longest a Web Session lasts; a longer request is shortened to it.
const MAX_WEB_SESSION_AGE: Duration = Duration::from_hours(24 * 365);

/// The most times one Refresh Grant rotates. A client refreshing more often
/// than this over the grant's lifetime has to sign in again.
const MAX_ROTATIONS: i64 = 10_000;

/// The most expired grants one cleanup pass deletes, so no sign-in pays for
/// a backlog.
const PURGE_BATCH: u64 = 128;

const REFRESH_TOKEN_PREFIX: &str = "coral_rt_";
const WEB_SESSION_PREFIX: &str = "coral_ws_";

/// What the access tokens from a sign-in are for, as the Adapter resolved it
/// from the token request's resource and audience.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AccessTarget {
    /// The approved resource itself, with no Workspace scope.
    Resource,
    /// One Workspace's public MCP URL. Its tokens name no Workspace, since
    /// the URL fixes it, but the grant answers to that Workspace's authority.
    WorkspaceResource(WorkspaceId),
    /// The approved resource, scoped to the Workspace picked at sign-in.
    PickedWorkspace,
    /// The private MCP surface of one Workspace.
    PrivateMcp(WorkspaceId),
    /// Reef, with no Workspace scope.
    Reef,
}

/// The bindings a refresh presents beside its refresh token.
#[derive(Clone, Copy, Debug)]
pub struct RefreshRequest<'a> {
    /// The client the grant was issued to, which has already authenticated,
    /// so no refresh spends a token before its client's check.
    pub client: &'a AuthenticatedClient,
    /// The canonical resource, when the request names one.
    pub resource: Option<&'a str>,
    /// The private audience, when the request names one.
    pub audience: Option<PrivateAudience>,
}

/// One refresh token, shown only to the client it was issued to.
pub struct RefreshToken(Zeroizing<String>);

/// A fresh high-entropy secret named by `prefix`, and the digest stored for it.
fn generate_secret(prefix: &str) -> Result<(Zeroizing<String>, String), TokenRefusal> {
    let mut bytes = Zeroizing::new([0_u8; 32]);
    SystemRandom::new()
        .fill(bytes.as_mut())
        .map_err(|_error| TokenRefusal::Issuance)?;
    let secret = Zeroizing::new(format!(
        "{prefix}{}",
        URL_SAFE_NO_PAD.encode(bytes.as_ref())
    ));
    let digest = digest(&secret).ok_or(TokenRefusal::Issuance)?;
    Ok((secret, digest))
}

impl RefreshToken {
    fn generate() -> Result<(Self, String), TokenRefusal> {
        let (token, digest) = generate_secret(REFRESH_TOKEN_PREFIX)?;
        Ok((Self(token), digest))
    }

    /// The token, for the token response alone.
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for RefreshToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RefreshToken(<redacted>)")
    }
}

/// One Web Session handle, shown only to the client that started it. It is
/// a bearer secret: whoever holds it gets that session's access tokens.
pub struct WebSessionHandle(Zeroizing<String>);

impl WebSessionHandle {
    /// The handle, for the client's own protected session storage alone.
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for WebSessionHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("WebSessionHandle(<redacted>)")
    }
}

/// A Web Session that just started.
#[derive(Debug)]
pub struct StartedWebSession {
    /// The session's handle.
    pub handle: WebSessionHandle,
    /// When the session ends; never extended.
    pub expires_at: UnixNanos,
}

/// An access token a Web Session minted.
pub struct WebSessionToken {
    /// The new access token. It never outlives its session.
    pub access_token: IssuedAccessToken,
    /// When the session ends.
    pub session_expires_at: UnixNanos,
}

/// The Web Session and Sign-in Credential digests a short-lived password
/// ticket binds to. Neither the Web Session handle nor the password hash is
/// carried in it.
#[derive(Clone, PartialEq, Eq)]
pub struct WebSessionPasswordTicket {
    session_digest: String,
    credential_fingerprint: [u8; 32],
}

impl WebSessionPasswordTicket {
    /// Builds a ticket binding from its stored SHA-256 base64url session digest
    /// and 32-byte Sign-in Credential fingerprint, rejecting a malformed digest.
    #[must_use]
    pub fn try_from_parts(
        session_digest: String,
        credential_fingerprint: [u8; 32],
    ) -> Option<Self> {
        is_valid_digest(&session_digest).then_some(Self {
            session_digest,
            credential_fingerprint,
        })
    }

    fn from_verified(session_digest: String, credential_fingerprint: [u8; 32]) -> Self {
        Self {
            session_digest,
            credential_fingerprint,
        }
    }

    /// The SHA-256 base64url digest of the Web Session handle.
    #[must_use]
    pub fn session_digest(&self) -> &str {
        &self.session_digest
    }

    /// The 32-byte SHA-256 fingerprint of the User's stored password hash when
    /// the ticket was issued.
    #[must_use]
    pub const fn credential_fingerprint(&self) -> &[u8; 32] {
        &self.credential_fingerprint
    }
}

impl fmt::Debug for WebSessionPasswordTicket {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("WebSessionPasswordTicket(<redacted>)")
    }
}

/// A validated Web Session binding for issuing a short-lived password ticket.
#[derive(Debug)]
pub struct PreparedWebSessionPasswordChange {
    /// The digests the short-lived ticket binds to.
    pub ticket: WebSessionPasswordTicket,
    /// When the Web Session itself ends; a password ticket never outlives it.
    pub session_expires_at: UnixNanos,
}

/// Auth commits failed-attempt accounting itself. Only a successful password
/// change needs the caller to finish the transaction.
pub enum PasswordChange<'db> {
    /// No credential changed.
    Unchanged(PasswordChangeOutcome),
    /// The credential and grants have changed in the open transaction.
    Pending(sign_in_credentials::CredentialChange<'db>),
}

/// What a password-change attempt for a Web Session decided.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PasswordChangeOutcome {
    /// The Sign-in Credential was replaced, failed attempts were cleared, and
    /// every other Refresh Grant of the User ended while keeping this Web
    /// Session's grant live.
    Changed,
    /// The Web Session ended or expired, the User is no longer an enabled
    /// Organization Member, or the User's Sign-in Credential changed since the
    /// ticket was issued.
    SessionInactive,
    /// Too many failed attempts in a row; wait this span before trying again.
    Wait(Duration),
    /// `current_password` did not match; failed attempts were incremented.
    WrongCurrentPassword,
    /// `current_password` matched, and `new_password` broke the password rules.
    InvalidNewPassword(PasswordRefusal),
}

/// An infrastructure or stored-data failure during a Web Session password
/// inspection or change. Never holds a password, hash, handle, or ticket.
#[derive(Debug, thiserror::Error)]
pub enum PasswordChangeError {
    /// The database failed.
    #[error(transparent)]
    Database(#[from] coral_db::Error),
    /// A stored row holds a value Coral could not have written.
    #[error("stored password-change state is corrupt")]
    Corrupt(&'static str),
    /// Password verification or hashing could not run.
    #[error("the Sign-in Credential could not be hashed")]
    Hashing,
}

impl PasswordChangeError {
    /// The database error behind this one, if any.
    #[must_use]
    pub const fn database_error(&self) -> Option<&coral_db::Error> {
        match self {
            Self::Database(error) => Some(error),
            Self::Corrupt(_) | Self::Hashing => None,
        }
    }

    /// The database error behind this one, by value, or this error back when
    /// it holds none.
    ///
    /// # Errors
    ///
    /// Returns the error itself when no database error is behind it.
    pub fn into_database_error(self) -> Result<coral_db::Error, Self> {
        match self {
            Self::Database(error) => Ok(error),
            Self::Corrupt(_) | Self::Hashing => Err(self),
        }
    }

    /// The stable kind of this failure, for an event's `error.type`.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::Database(error) => error.code(),
            Self::Corrupt(code) => code,
            Self::Hashing => "hashing",
        }
    }
}

/// What a successful token request returns.
pub struct IssuedTokens {
    /// The new access token.
    pub access_token: IssuedAccessToken,
    /// The next refresh token, when the grant can refresh.
    pub refresh_token: Option<RefreshToken>,
}

/// Why a token request issued nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TokenRefusal {
    /// The code or refresh token is unknown, spent, expired, revoked, bound
    /// to another client or target, or its User lost the authority it needs.
    #[error("the grant is invalid")]
    InvalidGrant,
    /// The database did not accept or answer a statement.
    #[error("token storage is unavailable")]
    Unavailable,
    /// A stored row holds a value Coral could not have written, so a retry
    /// fails the same way. The code names the value, for `error.type`.
    #[error("stored token state is corrupt")]
    Corrupt(&'static str),
    /// The access or refresh token could not be generated.
    #[error("token issuance failed")]
    Issuance,
}

impl TokenRefusal {
    /// The refusal's stable kind, for an event's `error.type`.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::InvalidGrant => "invalid_grant",
            Self::Unavailable => "unavailable",
            Self::Corrupt(code) => code,
            Self::Issuance => "issuance",
        }
    }
}

/// Issues User access tokens and keeps the Refresh Grants that renew them.
#[derive(Clone)]
pub struct UserTokens {
    database: Arc<Database>,
    codes: AuthorizationCodes,
    issuer: SessionTokenIssuer,
    organization: OrganizationModule,
    workspaces: WorkspaceModule,
    refresh_grant_lifetime: Duration,
}

impl UserTokens {
    /// Issues tokens signed by `issuer` over the deployment `database`.
    #[must_use]
    pub fn new(database: Arc<Database>, issuer: SessionTokenIssuer) -> Self {
        Self {
            codes: AuthorizationCodes::new(database.clone()),
            organization: OrganizationModule::new(database.clone()),
            workspaces: WorkspaceModule::new(database.clone()),
            database,
            issuer,
            refresh_grant_lifetime: DEFAULT_REFRESH_GRANT_LIFETIME,
        }
    }

    /// Sets how long a Refresh Grant can refresh after its sign-in.
    #[must_use]
    pub const fn with_refresh_grant_lifetime(mut self, lifetime: Duration) -> Self {
        self.refresh_grant_lifetime = lifetime;
        self
    }

    /// Spends `code` when `redemption` repeats its bindings, and issues an
    /// access token for `target` at host time `now`.
    ///
    /// A code whose client declared the `refresh_token` grant also starts a
    /// Refresh Grant when the User holds the authority a refresh would need;
    /// otherwise it issues the access token alone, as for any other client.
    ///
    /// One transaction spends the code and writes what it issues. A
    /// redemption that fails there rolls the spend back, so the client can
    /// present the same code again.
    ///
    /// # Errors
    ///
    /// [`TokenRefusal::InvalidGrant`] for a code that cannot be spent or a
    /// target the code does not support. Every other refusal issued nothing
    /// and leaves the code unspent.
    pub async fn redeem_code(
        &self,
        code: &str,
        redemption: CodeRedemption<'_>,
        target: AccessTarget,
        now: UnixNanos,
    ) -> Result<IssuedTokens, TokenRefusal> {
        let (mut tx, grant) = self
            .codes
            .spend(code, redemption, now)
            .await
            .map_err(|error| match error {
                AuthorizationCodeError::Corrupt(code) => TokenRefusal::Corrupt(code),
                AuthorizationCodeError::EmptySecret
                | AuthorizationCodeError::ClockOutOfRange
                | AuthorizationCodeError::Unavailable => TokenRefusal::Unavailable,
            })?
            .ok_or(TokenRefusal::InvalidGrant)?;
        // A code that repeats every binding but does not support `target` is
        // refused for good, so the attempt spends it. Only a redemption that
        // could not issue leaves the code for a retry.
        let scope = match Scope::for_code(target, &grant) {
            Ok(scope) => scope,
            Err(refusal) => {
                tx.commit().await.map_err(unavailable)?;
                return Err(refusal);
            }
        };
        let issued = match self
            .issue_for_code(&mut tx, &scope, grant.refresh_eligible, now)
            .await
        {
            Ok(issued) => issued,
            Err(refusal) => {
                rollback(tx).await;
                return Err(refusal);
            }
        };
        tx.commit().await.map_err(unavailable)?;
        if issued.refresh_token.is_some() {
            self.purge_expired(now).await;
        }
        Ok(issued)
    }

    /// Issues what a code spent in `tx` gives its client: an access token
    /// for `scope` and, for a client that declared the `refresh_token`
    /// grant, the first refresh token of a Refresh Grant written to `tx`.
    ///
    /// Minting signs with the issuer's key in memory, so the transaction
    /// waits for nothing but the database. Any refusal requires rollback.
    async fn issue_for_code(
        &self,
        tx: &mut Transaction<'_>,
        scope: &Scope,
        refresh_eligible: bool,
        now: UnixNanos,
    ) -> Result<IssuedTokens, TokenRefusal> {
        let refresh_token = if refresh_eligible {
            self.start_grant(tx, scope, now).await?
        } else {
            None
        };
        Ok(IssuedTokens {
            access_token: self.mint(&mut *tx, scope, None, now).await?,
            refresh_token,
        })
    }

    /// Starts a Refresh Grant for `scope` in `tx` and returns its first
    /// refresh token, or `None`, having written nothing, when the User lacks
    /// the authority a refresh would need.
    async fn start_grant(
        &self,
        tx: &mut Transaction<'_>,
        scope: &Scope,
        now: UnixNanos,
    ) -> Result<Option<RefreshToken>, TokenRefusal> {
        let expires_at = now
            .checked_add(self.refresh_grant_lifetime)
            .ok_or(TokenRefusal::Issuance)?;
        match self.hold_authority(tx, scope, now).await {
            Ok(()) => {}
            // A decision, not a failed statement: the transaction goes on to
            // commit the spend.
            Err(TokenRefusal::InvalidGrant) => return Ok(None),
            Err(refusal) => return Err(refusal),
        }
        repository::evict_oldest(
            tx,
            &scope.user_id,
            &scope.client_id,
            MAX_GRANTS_PER_CLIENT - 1,
        )
        .await?;
        let grant_id = uuid::Uuid::new_v4().to_string();
        repository::insert_grant(tx, &grant_id, scope, now, expires_at).await?;
        let (refresh_token, digest) = RefreshToken::generate()?;
        repository::insert_token(tx, &digest, &grant_id).await?;
        Ok(Some(refresh_token))
    }

    /// Deletes a bounded batch of grants that can no longer refresh, in a
    /// transaction of its own. A failed pass is retried by the next sign-in.
    async fn purge_expired(&self, now: UnixNanos) {
        let Ok(mut tx) = self.database.begin().await else {
            return;
        };
        if repository::purge_expired(&mut tx, now, PURGE_BATCH)
            .await
            .is_ok()
        {
            let _result = tx.commit().await;
        }
    }

    /// Exchanges `refresh_token` for a new access token and its successor at
    /// host time `now`.
    ///
    /// # Errors
    ///
    /// [`TokenRefusal::InvalidGrant`] for an unknown, expired, or revoked
    /// token, one `request` does not match, or a User who lost the authority
    /// the grant needs. A consumed token ends its grant before the refusal.
    pub async fn refresh(
        &self,
        refresh_token: &str,
        request: RefreshRequest<'_>,
        now: UnixNanos,
    ) -> Result<IssuedTokens, TokenRefusal> {
        let (digest, presented) = self
            .current_refresh_token(refresh_token, |scope| scope.accepts(request), now)
            .await?;
        let (scope, grant_id) = (&presented.grant.scope, presented.grant.grant_id.as_str());
        let mut tx = self.spend(&digest, &presented, now).await?;
        if !repository::record_rotation(&mut tx, grant_id, MAX_ROTATIONS).await? {
            repository::delete_grant(&mut tx, grant_id).await?;
            tx.commit().await.map_err(unavailable)?;
            return Err(TokenRefusal::InvalidGrant);
        }
        let (successor, successor_digest) = RefreshToken::generate()?;
        repository::insert_token(&mut tx, &successor_digest, grant_id).await?;
        let access_token = match self.mint(&mut tx, scope, None, now).await {
            Ok(token) => token,
            Err(refusal) => {
                rollback(tx).await;
                return Err(refusal);
            }
        };
        tx.commit().await.map_err(unavailable)?;
        Ok(IssuedTokens {
            access_token,
            refresh_token: Some(successor),
        })
    }

    /// Ends the Refresh Grant `refresh_token` belongs to, current or
    /// consumed, when `client` is the client it was issued to.
    ///
    /// An unknown token, or one issued to another client, changes nothing
    /// and is not reported, so revocation discloses no token's existence.
    ///
    /// # Errors
    ///
    /// [`TokenRefusal::Unavailable`] when the database does not answer.
    pub async fn revoke(
        &self,
        refresh_token: &str,
        client: &AuthenticatedClient,
    ) -> Result<(), TokenRefusal> {
        let Some(digest) = digest(refresh_token) else {
            return Ok(());
        };
        match repository::find(&self.database, &digest).await? {
            Some(presented) if presented.grant.scope.client_id == client.client_id() => {
                self.end_grant(&presented.grant.grant_id).await
            }
            _ => Ok(()),
        }
    }

    /// Takes the Reef Refresh Grant `refresh_token` belongs to from
    /// `client` and holds it in a new Web Session that lasts `max_age`, a
    /// year at most, and never past the grant's own expiry.
    ///
    /// The refresh token is spent: presenting it again is a replay that ends
    /// the grant and its session. The client then keeps only the handle.
    ///
    /// # Errors
    ///
    /// [`TokenRefusal::InvalidGrant`] for a token that could not refresh, one
    /// issued to another client, or one whose grant is not for Reef. Only a
    /// Reef grant may back a Web Session, so an MCP grant never reaches
    /// management access.
    pub async fn start_web_session(
        &self,
        refresh_token: &str,
        client: &AuthenticatedClient,
        max_age: Duration,
        now: UnixNanos,
    ) -> Result<StartedWebSession, TokenRefusal> {
        let reef_grant = |scope: &Scope| {
            scope.client_id == client.client_id()
                && scope.private_audience == Some(PrivateAudience::Reef)
        };
        let (digest, presented) = self
            .current_refresh_token(refresh_token, reef_grant, now)
            .await?;
        let grant_id = presented.grant.grant_id.as_str();
        let expires_at = now
            .saturating_add(max_age.min(MAX_WEB_SESSION_AGE))
            .min(presented.grant.expires_at);
        if expires_at <= now {
            return Err(TokenRefusal::InvalidGrant);
        }
        let mut tx = self.spend(&digest, &presented, now).await?;
        let (handle, session_digest) = generate_secret(WEB_SESSION_PREFIX)?;
        repository::insert_session(&mut tx, &session_digest, grant_id, expires_at).await?;
        tx.commit().await.map_err(unavailable)?;
        self.purge_expired_sessions(now).await;
        Ok(StartedWebSession {
            handle: WebSessionHandle(handle),
            expires_at,
        })
    }

    /// Mints a Reef access token for the Web Session `handle` names, under
    /// the User's current authority, at host time `now`.
    ///
    /// Minting writes nothing, so any number of requests and processes can
    /// resolve one session at once. Each token serves one request, so it
    /// lasts `WEB_SESSION_TOKEN_LIFETIME` at most, and never past its
    /// session.
    ///
    /// # Errors
    ///
    /// [`TokenRefusal::InvalidGrant`] for an unknown, ended, or expired
    /// session, another client's session, or a User who is no longer an
    /// enabled Organization Member.
    pub async fn web_session_token(
        &self,
        handle: &str,
        client: &AuthenticatedClient,
        now: UnixNanos,
    ) -> Result<WebSessionToken, TokenRefusal> {
        let digest = digest(handle).ok_or(TokenRefusal::InvalidGrant)?;
        let session = repository::find_session(&*self.database, &digest)
            .await?
            .ok_or(TokenRefusal::InvalidGrant)?;
        let scope = &session.scope;
        if scope.client_id != client.client_id() || session.expires_at <= now {
            return Err(TokenRefusal::InvalidGrant);
        }
        self.organization
            .resolve_user_authority(&scope.user_id)
            .await
            .map_err(|error| refusal(&error))?;
        // Tokens carry whole seconds. A session in its last second can carry
        // no token that ends with it, so it is already over.
        if !session_is_live(session.expires_at, now) {
            return Err(TokenRefusal::InvalidGrant);
        }
        // A Web Session starts from a Reef grant alone, so a session whose
        // grant names no audience is not one Coral wrote.
        if scope.private_audience.is_none() {
            return Err(TokenRefusal::Corrupt("corrupt_session_audience"));
        }
        let access_token = self
            .mint(
                &*self.database,
                scope,
                Some(LifetimeBound {
                    max_lifetime: WEB_SESSION_TOKEN_LIFETIME,
                    latest_expires_at: session.expires_at,
                }),
                now,
            )
            .await?;
        Ok(WebSessionToken {
            access_token,
            session_expires_at: session.expires_at,
        })
    }

    /// Ends the Web Session `handle` names, with its grant, when `client`
    /// started it. An unknown or ended session, or another client's, changes
    /// nothing and is not reported.
    ///
    /// # Errors
    ///
    /// [`TokenRefusal::Unavailable`] when the database does not answer.
    pub async fn end_web_session(
        &self,
        handle: &str,
        client: &AuthenticatedClient,
    ) -> Result<(), TokenRefusal> {
        let Some(digest) = digest(handle) else {
            return Ok(());
        };
        match repository::find_session(&*self.database, &digest).await? {
            Some(session) if session.scope.client_id == client.client_id() => {
                self.end_grant(&session.grant_id).await
            }
            _ => Ok(()),
        }
    }

    /// Validates that `handle` names a live Reef Web Session of `client` whose
    /// User is a current enabled Organization Member holding a Sign-in
    /// Credential, and returns the digests a short-lived password ticket binds
    /// to. Writes nothing.
    ///
    /// # Errors
    ///
    /// [`TokenRefusal::InvalidGrant`] when the Web Session is unknown, ended,
    /// expired, owned by another client, or its User lacks an enabled
    /// Organization Membership or Sign-in Credential.
    pub async fn prepare_web_session_password_change(
        &self,
        handle: &str,
        client: &AuthenticatedClient,
        now: UnixNanos,
    ) -> Result<PreparedWebSessionPasswordChange, TokenRefusal> {
        let session_digest = digest(handle).ok_or(TokenRefusal::InvalidGrant)?;
        let (session, stored) = self
            .read_live_credentialed_session(&session_digest, now)
            .await
            .map_err(|error| match error {
                PasswordChangeError::Database(db) => repository::unavailable(&db),
                PasswordChangeError::Corrupt(code) => TokenRefusal::Corrupt(code),
                PasswordChangeError::Hashing => TokenRefusal::Issuance,
            })?
            .filter(|(session, _)| session.scope.client_id == client.client_id())
            .ok_or(TokenRefusal::InvalidGrant)?;
        let fingerprint = stored.fingerprint();
        Ok(PreparedWebSessionPasswordChange {
            ticket: WebSessionPasswordTicket::from_verified(session_digest, fingerprint),
            session_expires_at: session.expires_at,
        })
    }

    /// Checks in a read snapshot whether `ticket` still names a live Web
    /// Session of an enabled Organization Member whose Sign-in Credential has
    /// not changed since `ticket` was issued. Writes nothing.
    ///
    /// # Errors
    ///
    /// Returns database or corrupt-state failures.
    pub async fn inspect_web_session_password_change(
        &self,
        ticket: &WebSessionPasswordTicket,
        now: UnixNanos,
    ) -> Result<bool, PasswordChangeError> {
        Ok(self
            .read_password_change_candidate(ticket, now)
            .await?
            .is_some())
    }

    #[cfg(test)]
    async fn change_web_session_password(
        &self,
        ticket: &WebSessionPasswordTicket,
        current_password: &str,
        new_password: &str,
        now: UnixNanos,
    ) -> Result<PasswordChangeOutcome, PasswordChangeError> {
        match self
            .begin_web_session_password_change(ticket, current_password, new_password, now)
            .await?
        {
            PasswordChange::Unchanged(outcome) => Ok(outcome),
            PasswordChange::Pending(change) => {
                change.transaction.commit().await?;
                Ok(PasswordChangeOutcome::Changed)
            }
        }
    }

    /// Checks `current_password` and replaces the User's Sign-in Credential
    /// with `new_password` for the live Web Session `ticket` names, at `now`.
    ///
    /// Uses the same failed-attempt counting and doubling wait (1s..60s after
    /// 5 failures) as [`sign_in_credentials::check_sign_in`]. On a valid
    /// change, one transaction replaces the Sign-in Credential, clears failed
    /// attempts, and ends every Refresh Grant of the User except the one
    /// backing `ticket`'s Web Session. The caller commits that transaction.
    ///
    /// # Errors
    ///
    /// Returns database, hashing, or corrupt-state failures. Every refusal and
    /// error leaves the password and grants unchanged.
    pub async fn begin_web_session_password_change(
        &self,
        ticket: &WebSessionPasswordTicket,
        current_password: &str,
        new_password: &str,
        now: UnixNanos,
    ) -> Result<PasswordChange<'_>, PasswordChangeError> {
        let Some((user_id, stored)) = self.read_password_change_candidate(ticket, now).await?
        else {
            return Ok(PasswordChange::Unchanged(
                PasswordChangeOutcome::SessionInactive,
            ));
        };
        if let Some(remaining) = stored.active_wait(now) {
            return Ok(PasswordChange::Unchanged(PasswordChangeOutcome::Wait(
                remaining,
            )));
        }
        let verified = stored
            .verify(current_password)
            .await
            .map_err(password_change_credential_error)?;
        let update = match verified {
            PasswordCheck::DoesNotMatch => PreparedPasswordUpdate::WrongCurrentPassword,
            PasswordCheck::Matches => match NewPassword::parse(new_password) {
                Ok(parsed) => {
                    let new_hash = parsed
                        .hash()
                        .await
                        .map_err(password_change_credential_error)?;
                    PreparedPasswordUpdate::Replace(new_hash)
                }
                Err(refusal) => PreparedPasswordUpdate::InvalidNewPassword(refusal),
            },
            PasswordCheck::NoCredential => unreachable!("checked against a stored hash"),
        };
        self.finish_web_session_password_change(ticket, &user_id, &stored, update, now)
            .await
    }

    async fn read_password_change_candidate(
        &self,
        ticket: &WebSessionPasswordTicket,
        now: UnixNanos,
    ) -> Result<Option<(UserId, sign_in_credentials::StoredCredential)>, PasswordChangeError> {
        let Some((session, stored)) = self
            .read_live_credentialed_session(&ticket.session_digest, now)
            .await?
        else {
            return Ok(None);
        };
        let matches_ticket =
            same_fingerprint(&stored.fingerprint(), &ticket.credential_fingerprint);
        Ok(matches_ticket.then_some((session.scope.user_id, stored)))
    }

    async fn read_live_credentialed_session(
        &self,
        session_digest: &str,
        now: UnixNanos,
    ) -> Result<
        Option<(
            repository::PresentedSession,
            sign_in_credentials::StoredCredential,
        )>,
        PasswordChangeError,
    > {
        let mut tx = self.database.begin_read_snapshot().await?;
        let session = match repository::find_stored_session(&mut tx, session_digest).await? {
            None => {
                tx.commit().await?;
                return Ok(None);
            }
            Some(repository::StoredSession::Valid(session)) => session,
            Some(repository::StoredSession::Corrupt(code)) => {
                rollback(tx).await;
                return Err(PasswordChangeError::Corrupt(code));
            }
        };
        if !session_is_live(session.expires_at, now) {
            tx.commit().await?;
            return Ok(None);
        }
        if session.scope.private_audience.is_none() {
            rollback(tx).await;
            return Err(PasswordChangeError::Corrupt("corrupt_session_audience"));
        }
        let probe = AuthenticatedUser::organization_member(
            session.scope.user_id.clone(),
            OrganizationRole::Member,
        );
        match MemberAuthority::from_organization_result(
            self.organization
                .check_inspection_in_transaction(&mut tx, &probe)
                .await,
        ) {
            Ok(MemberAuthority::Enabled) => {}
            Ok(MemberAuthority::Inactive) => {
                tx.commit().await?;
                return Ok(None);
            }
            Err(failure) => {
                rollback(tx).await;
                return Err(failure);
            }
        }
        let stored =
            sign_in_credentials::read_stored_credential(&mut tx, &session.scope.user_id).await?;
        tx.commit().await?;
        Ok(stored.map(|stored| (session, stored)))
    }

    async fn finish_web_session_password_change(
        &self,
        ticket: &WebSessionPasswordTicket,
        user_id: &UserId,
        checked: &sign_in_credentials::StoredCredential,
        update: PreparedPasswordUpdate,
        now: UnixNanos,
    ) -> Result<PasswordChange<'_>, PasswordChangeError> {
        let mut tx = self.database.begin().await?;
        if self.hold_enabled_member(&mut tx, user_id).await? == MemberAuthority::Inactive {
            rollback(tx).await;
            return Ok(PasswordChange::Unchanged(
                PasswordChangeOutcome::SessionInactive,
            ));
        }
        let Some(current) =
            sign_in_credentials::hold_matching_credential_in_transaction(&mut tx, user_id, checked)
                .await?
        else {
            rollback(tx).await;
            return Ok(PasswordChange::Unchanged(
                PasswordChangeOutcome::SessionInactive,
            ));
        };
        let Some((kept_grant_id, session_expires_at)) =
            repository::hold_live_session_grant(&mut tx, &ticket.session_digest, user_id, now)
                .await?
        else {
            rollback(tx).await;
            return Ok(PasswordChange::Unchanged(
                PasswordChangeOutcome::SessionInactive,
            ));
        };
        if !session_is_live(session_expires_at, now) {
            rollback(tx).await;
            return Ok(PasswordChange::Unchanged(
                PasswordChangeOutcome::SessionInactive,
            ));
        }
        if let Some(remaining) = current
            .clamp_or_active_wait_in_transaction(&mut tx, user_id, now)
            .await?
        {
            tx.commit().await?;
            return Ok(PasswordChange::Unchanged(PasswordChangeOutcome::Wait(
                remaining,
            )));
        }
        match update {
            PreparedPasswordUpdate::WrongCurrentPassword => {
                current
                    .record_failed_attempt_in_transaction(&mut tx, user_id, now)
                    .await?;
                tx.commit().await?;
                Ok(PasswordChange::Unchanged(
                    PasswordChangeOutcome::WrongCurrentPassword,
                ))
            }
            PreparedPasswordUpdate::InvalidNewPassword(refusal) => {
                rollback(tx).await;
                Ok(PasswordChange::Unchanged(
                    PasswordChangeOutcome::InvalidNewPassword(refusal),
                ))
            }
            PreparedPasswordUpdate::Replace(new_hash) => {
                sign_in_credentials::set_in_transaction(&mut tx, user_id, &new_hash, now)
                    .await
                    .map_err(password_change_credential_error)?;
                repository::delete_user_grants_except(&mut tx, user_id, &kept_grant_id).await?;
                Ok(PasswordChange::Pending(
                    sign_in_credentials::CredentialChange {
                        user_id: user_id.clone(),
                        transaction: tx,
                    },
                ))
            }
        }
    }

    async fn hold_enabled_member(
        &self,
        tx: &mut Transaction<'_>,
        user_id: &UserId,
    ) -> Result<MemberAuthority, PasswordChangeError> {
        MemberAuthority::from_organization_result(
            self.organization
                .hold_member_in_transaction(tx, user_id)
                .await,
        )
    }

    /// Deletes a bounded batch of grants whose Web Session expired.
    async fn purge_expired_sessions(&self, now: UnixNanos) {
        let Ok(mut tx) = self.database.begin().await else {
            return;
        };
        if repository::purge_expired_sessions(&mut tx, now, PURGE_BATCH)
            .await
            .is_ok()
        {
            let _result = tx.commit().await;
        }
    }

    /// Finds the unexpired grant a presented refresh token belongs to, when
    /// `binds` accepts its scope. A token that does not bind changes nothing;
    /// a consumed one that does is a replay, and its grant ends before the
    /// refusal. Returns the token's digest and what was found.
    ///
    /// Anyone can present a token, and on SQLite every writer queues behind
    /// `BEGIN`. Only a replay that must end its grant opens a write here.
    async fn current_refresh_token(
        &self,
        refresh_token: &str,
        binds: impl FnOnce(&Scope) -> bool,
        now: UnixNanos,
    ) -> Result<(String, repository::PresentedToken), TokenRefusal> {
        let digest = digest(refresh_token).ok_or(TokenRefusal::InvalidGrant)?;
        let presented = repository::find(&self.database, &digest)
            .await?
            .ok_or(TokenRefusal::InvalidGrant)?;
        if !binds(&presented.grant.scope) || presented.grant.expires_at <= now {
            return Err(TokenRefusal::InvalidGrant);
        }
        if presented.consumed {
            self.end_grant(&presented.grant.grant_id).await?;
            return Err(TokenRefusal::InvalidGrant);
        }
        Ok((digest, presented))
    }

    /// Spends a current refresh token under its grant's current authority,
    /// and returns the write transaction for the caller to finish.
    ///
    /// The grant row is held after the authority rows, in the order access
    /// removal takes them, so a revocation or removal racing the spend either
    /// ends the grant first or ends what the spend goes on to write. A spend
    /// that loses the race for its token is a replay: the grant ends, and that
    /// commits before the refusal.
    async fn spend(
        &self,
        digest: &str,
        presented: &repository::PresentedToken,
        now: UnixNanos,
    ) -> Result<Transaction<'_>, TokenRefusal> {
        let grant_id = presented.grant.grant_id.as_str();
        let mut tx = self.database.begin().await.map_err(unavailable)?;
        if let Err(refusal) = self
            .hold_authority(&mut tx, &presented.grant.scope, now)
            .await
        {
            rollback(tx).await;
            return Err(refusal);
        }
        if !repository::hold_live_grant(&mut tx, grant_id, now).await? {
            rollback(tx).await;
            return Err(TokenRefusal::InvalidGrant);
        }
        if !repository::consume(&mut tx, digest, now).await? {
            repository::delete_grant(&mut tx, grant_id).await?;
            tx.commit().await.map_err(unavailable)?;
            return Err(TokenRefusal::InvalidGrant);
        }
        Ok(tx)
    }

    async fn end_grant(&self, grant_id: &str) -> Result<(), TokenRefusal> {
        let mut tx = self.database.begin().await.map_err(unavailable)?;
        repository::delete_grant(&mut tx, grant_id).await?;
        tx.commit().await.map_err(unavailable)
    }

    /// Holds the authority a grant for `scope` needs until the commit.
    async fn hold_authority(
        &self,
        tx: &mut Transaction<'_>,
        scope: &Scope,
        now: UnixNanos,
    ) -> Result<(), TokenRefusal> {
        let user = self
            .organization
            .hold_member_in_transaction(tx, &scope.user_id)
            .await
            .map_err(|error| refusal(&error))?;
        if let Some(workspace) = scope.workspace.authority() {
            self.workspaces
                .check_principal_inspection_in_transaction(
                    tx,
                    &AuthenticatedPrincipal::user(user),
                    workspace,
                    now,
                )
                .await
                .map_err(|error| refusal(&error))?;
        }
        Ok(())
    }

    async fn mint(
        &self,
        executor: impl QueryExecutor,
        scope: &Scope,
        bound: Option<LifetimeBound>,
        now: UnixNanos,
    ) -> Result<IssuedAccessToken, TokenRefusal> {
        let upstream = match upstream_subject(executor, &scope.user_id)
            .await
            .map_err(unavailable)?
        {
            StoredUpstreamSubject::Present(upstream) => Some(upstream),
            StoredUpstreamSubject::Absent => None,
            StoredUpstreamSubject::MissingRow | StoredUpstreamSubject::Corrupt => {
                return Err(TokenRefusal::Corrupt("corrupt_user_identity"));
            }
        };
        let audience = match scope.private_audience {
            Some(audience) => audience.as_str(),
            None => scope.resource.as_str(),
        };
        self.issuer
            .issue_user_access_token(
                UserAccessTokenInput {
                    user_id: scope.user_id.as_str(),
                    client_id: &scope.client_id,
                    audience,
                    workspace: scope.workspace.in_token(),
                    upstream: upstream.as_ref(),
                    bound,
                },
                now,
            )
            .map_err(|_text| TokenRefusal::Issuance)
    }
}

/// Start a Reef session for a test that already has a User. Return only its digest.
/// # Errors
/// Fails if the grant or session cannot be created.
#[cfg(feature = "test-support")]
pub async fn test_web_session_digest(
    database: &Database,
    user: &UserId,
    now: UnixNanos,
) -> Result<String, TokenRefusal> {
    let scope = Scope {
        user_id: user.clone(),
        client_id: "test".into(),
        resource: "https://reef.example.test".into(),
        private_audience: Some(PrivateAudience::Reef),
        workspace: WorkspaceBinding::None,
    };
    let grant_id = uuid::Uuid::new_v4().to_string();
    let (_, digest) = generate_secret(WEB_SESSION_PREFIX)?;
    let expires = now.saturating_add(Duration::from_hours(1));
    let mut tx = database.begin().await.map_err(unavailable)?;
    repository::insert_grant(&mut tx, &grant_id, &scope, now, expires).await?;
    repository::insert_session(&mut tx, &digest, &grant_id, expires).await?;
    tx.commit().await.map_err(unavailable)?;
    Ok(digest)
}

/// Ends every Refresh Grant (and cascading Web Session) that `user` holds, in
/// the caller's transaction, such as when upstream suspends the User.
///
/// # Errors
///
/// Returns a persistence failure; any failure requires rollback.
pub async fn retire_user_grants_in_transaction(
    tx: &mut Transaction<'_>,
    user: &UserId,
) -> Result<(), coral_db::Error> {
    repository::delete_user_grants(tx, user).await
}

/// Ends the Refresh Grants that an access removal takes away, in its
/// transaction: a departing Organization Member's every grant, and a User's
/// grants scoped to each Workspace where their access ends.
///
/// # Errors
///
/// Rejects evidence from another transaction; any failure requires rollback.
pub async fn retire_for_access_removal_in_transaction(
    tx: &mut Transaction<'_>,
    context: &ChangeContext,
    prepared: &PreparedAccessRemoval,
) -> Result<(), crate::Error> {
    prepared.verify_transaction(tx, context)?;
    if let Some(user) = prepared.departing_organization_member() {
        retire_user_grants_in_transaction(tx, user).await?;
        return Ok(());
    }
    for lost in prepared.lost_access() {
        if lost.principal().kind() == PrincipalKind::User {
            let user = UserId::parse(lost.principal().id().as_str())?;
            repository::delete_workspace_grants(tx, lost.workspace_id(), &user).await?;
        }
    }
    Ok(())
}

/// Everything a grant fixes about the access tokens it issues.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Scope {
    user_id: UserId,
    client_id: String,
    resource: String,
    private_audience: Option<PrivateAudience>,
    workspace: WorkspaceBinding,
}

/// The Workspace a grant answers to, if any, and whether its tokens name it.
#[derive(Clone, Debug, PartialEq, Eq)]
enum WorkspaceBinding {
    /// No Workspace: Reef, or a registered resource.
    None,
    /// A Workspace's public MCP URL fixes the Workspace, so tokens name none.
    ByUrl(WorkspaceId),
    /// Each token names the Workspace.
    InToken(WorkspaceId),
}

impl WorkspaceBinding {
    /// The Workspace whose authority the grant answers to.
    const fn authority(&self) -> Option<&WorkspaceId> {
        match self {
            Self::None => None,
            Self::ByUrl(workspace) | Self::InToken(workspace) => Some(workspace),
        }
    }

    /// The Workspace each access token names.
    const fn in_token(&self) -> Option<&WorkspaceId> {
        match self {
            Self::InToken(workspace) => Some(workspace),
            Self::None | Self::ByUrl(_) => None,
        }
    }
}

impl Scope {
    fn for_code(target: AccessTarget, grant: &AuthorizationGrant) -> Result<Self, TokenRefusal> {
        let (private_audience, workspace) = match target {
            AccessTarget::Resource => (None, WorkspaceBinding::None),
            AccessTarget::WorkspaceResource(workspace) => {
                (None, WorkspaceBinding::ByUrl(workspace))
            }
            // Only the Workspace picker issues a code for the Organization
            // MCP Endpoint, so a code naming no Workspace is not one.
            AccessTarget::PickedWorkspace => (
                None,
                WorkspaceBinding::InToken(
                    grant
                        .workspace_id
                        .clone()
                        .ok_or(TokenRefusal::InvalidGrant)?,
                ),
            ),
            AccessTarget::PrivateMcp(workspace) => (
                Some(PrivateAudience::Mcp),
                WorkspaceBinding::InToken(workspace),
            ),
            AccessTarget::Reef => (Some(PrivateAudience::Reef), WorkspaceBinding::None),
        };
        Ok(Self {
            user_id: UserId::parse(&grant.user_id).map_err(|_error| TokenRefusal::InvalidGrant)?,
            client_id: grant.client_id.clone(),
            resource: grant.resource.clone(),
            private_audience,
            workspace,
        })
    }

    /// Whether a refresh presenting `request` is bound to this grant. An
    /// omitted resource or audience keeps the grant's own; a supplied one
    /// must equal it, so a refresh can never retarget the grant.
    fn accepts(&self, request: RefreshRequest<'_>) -> bool {
        self.client_id == request.client.client_id()
            && request
                .resource
                .is_none_or(|resource| resource == self.resource)
            && request
                .audience
                .is_none_or(|audience| self.private_audience == Some(audience))
    }
}

fn digest(secret: &str) -> Option<String> {
    (!secret.is_empty()).then(|| URL_SAFE_NO_PAD.encode(Sha256::digest(secret.as_bytes())))
}

/// An authority decision becomes a refusal unless storage failed to answer
/// or holds authority that does not decode.
fn refusal(error: &coral_workspace::Error) -> TokenRefusal {
    if let Some(error) = error.database_error() {
        return repository::unavailable(error);
    }
    match error {
        coral_workspace::Error::CorruptData(_) | coral_workspace::Error::EventFields(_) => {
            TokenRefusal::Corrupt("corrupt_authority")
        }
        _ => TokenRefusal::InvalidGrant,
    }
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "`map_err` passes the database error by value"
)]
fn unavailable(error: coral_db::Error) -> TokenRefusal {
    repository::unavailable(&error)
}

/// Rolls back a transaction that issued nothing. A rollback that fails ends
/// the transaction when its connection closes, so the refusal stands.
async fn rollback(tx: Transaction<'_>) {
    let _result = tx.rollback().await;
}

enum PreparedPasswordUpdate {
    WrongCurrentPassword,
    InvalidNewPassword(PasswordRefusal),
    Replace(sign_in_credentials::PasswordHash),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum MemberAuthority {
    Enabled,
    Inactive,
}

impl MemberAuthority {
    fn from_organization_result<T>(
        result: Result<T, coral_workspace::Error>,
    ) -> Result<Self, PasswordChangeError> {
        let Err(error) = result else {
            return Ok(Self::Enabled);
        };
        if error.refusal() == Some(coral_workspace::AuthorityRefusal::PermissionDenied) {
            return Ok(Self::Inactive);
        }
        match error.into_database_error() {
            Ok(database) => Err(PasswordChangeError::Database(database)),
            Err(_) => Err(PasswordChangeError::Corrupt("corrupt_authority")),
        }
    }
}

fn session_is_live(expires_at: UnixNanos, now: UnixNanos) -> bool {
    expires_at > now && expires_at.whole_seconds() > now.whole_seconds()
}

fn is_valid_digest(value: &str) -> bool {
    value.len() == 43
        && URL_SAFE_NO_PAD
            .decode(value)
            .is_ok_and(|bytes| bytes.len() == 32)
}

fn same_fingerprint(left: &CredentialFingerprint, right: &CredentialFingerprint) -> bool {
    use subtle::ConstantTimeEq as _;
    left.ct_eq(right).into()
}

fn password_change_credential_error(error: SignInCredentialError) -> PasswordChangeError {
    if error.workspace_refusal() == Some(coral_workspace::AuthorityRefusal::PermissionDenied) {
        return PasswordChangeError::Corrupt("corrupt_authority");
    }
    match error.into_database_error() {
        Ok(database) | Err(SignInCredentialError::Database(database)) => {
            PasswordChangeError::Database(database)
        }
        Err(SignInCredentialError::CorruptData) => {
            PasswordChangeError::Corrupt("corrupt_sign_in_credential")
        }
        Err(SignInCredentialError::Hashing) => PasswordChangeError::Hashing,
        Err(SignInCredentialError::Organization(_)) => {
            PasswordChangeError::Corrupt("corrupt_authority")
        }
    }
}
