//! Coral User access-token issuance, credential-to-Principal authentication, and
//! stable User identity provisioning for verified sign-ins.
//!
//! This private domain Module owns the durable mapping from one verified
//! [`UserIdentifier`] to one opaque Coral [`UserId`]. The authorization-server Adapter
//! validates the upstream protocol and supplies the resulting identity; this
//! Module performs transactional identity and initial Membership provisioning
//! without exposing database rows to application composition. Organization role
//! and disablement rules remain owned by `coral-workspace::OrganizationModule`.
//!
//! # Interface
//!
//! - [`UserDirectory::provision_login`] and
//!   [`UserDirectory::provision_login_in_transaction`] create or refresh one
//!   verified login and return its stable Coral User identity.
//! - [`SessionTokenIssuer`] holds resolved signing and verification material;
//!   [`user_tokens::UserTokens`] issues User access tokens and Refresh Grants.
//! - [`PrincipalAuthentication::authenticate`] verifies a presented credential for
//!   an exact caller-supplied audience and Workspace, returning canonical evidence
//!   with current Organization or Agent Registration authority. JWT machinery is
//!   private; Adapters own URL projection and protocol error responses.
//!   [`PrincipalAuthentication::local`] serves auth-disabled deployments with the
//!   same interface: a missing credential is the implicit local Owner, except where
//!   the credential must pick the Workspace, and any credential must be an Agent's.
//! - [`sign_in_credentials`] holds the password hash that Built-in Sign-in checks.
//!
//! # Invariants
//!
//! Every login looks for its User in the store for User Identifiers first. A
//! Subject that the store lacks is then looked for in `users.subject`, among
//! the Users that hold no sign-in identifier (`subject` or `name_id`) in the
//! store yet, and linked: the release before this one writes only that column. A first login mints one random Coral User identity. Concurrent first logins
//! converge on that identity, and later logins preserve it. A subject already
//! bound to another configured issuer is never rebound automatically. Failed
//! provisioning commits no directory or Membership change. Only the explicitly
//! configured bootstrap identifier selects an initial Owner; ordinary login
//! provisions a Member and cannot reset a current role or disabled state.
//! User access tokens carry `idp_iss` and `idp_sub` when the User's sign-in
//! recorded them, while `display_name` remains private authentication data.
//! Coral never authenticates on an upstream identifier: authentication uses
//! `sub` alone.
//! Authentication never grants Workspace or resource access: domain Modules still
//! authorize each operation and recheck authority in their transactions. Missing,
//! invalid, expired, or disabled credentials fail closed with bounded errors;
//! persistence failures report unavailability without exposing token material.

mod audience;
mod authentication;
pub mod authorization_codes;
pub mod credential_links;
pub mod oauth_clients;
pub use audience::PrivateAudience;
mod repository;
mod session;
pub mod sign_in_credentials;
mod user_identifiers;
pub mod user_tokens;

pub use authentication::{AuthenticationError, PrincipalAuthentication, WorkspaceFixedBy};
pub use repository::DirectoryUserMetadata;
pub use session::{IssuedAccessToken, SessionTokenError, SessionTokenIssuer};
pub use user_identifiers::{
    DirectoryIdentifierError, DirectoryIdentifierKind, DirectorySignInTarget,
    DirectoryUserNameMatch, SignInIdentifierMatch, StoredDirectoryIdentifiers, UserIdentifier,
    UserIdentifierKind, UserIdentifierMatch,
};

use std::collections::HashMap;
use std::sync::Arc;

use coral_db::{Database, Transaction, UnixNanos};
use coral_telemetry::safe;
pub use coral_workspace::UserId;
use coral_workspace::{
    AuthenticatedUser, ChangeContext, EmailAdmission, EmailChanges, FirstOwnerClaim,
    FirstOwnerClaimInput, IfMatch, OrganizationMembership, OrganizationModule, OrganizationRole,
    ProfileNameChanges, RequestId, TraceId,
};
use sign_in_credentials::{NewPassword, PasswordRefusal, SignInCredentialError};
use user_identifiers::LinkOutcome;

/// External credentials may identify a User, but never an internal Coral actor.
fn external_user_id(value: &str) -> Result<UserId, ()> {
    let id = UserId::parse(value).map_err(|_error| ())?;
    if id.is_internal() {
        return Err(());
    }
    Ok(id)
}

/// Logs why the database failed a statement and returns `refusal`, which
/// reports the failure to the caller. The refusal is all the caller sees and
/// `coral-db` logs nothing, so this record is the only trace of the cause. It
/// names the error's kind and whether the database answered, never the
/// error's text.
fn database_failure<R>(error: &coral_db::Error, refusal: R) -> R {
    if error.is_unanswered() {
        tracing::warn!(
            error.type = safe::kind(error.code()),
            "the database did not answer the authorization server"
        );
    } else {
        tracing::error!(
            error.type = safe::kind(error.code()),
            "the database failed a statement of the authorization server"
        );
    }
    refusal
}

/// One verified sign-in supplied by the authorization-server Adapter. Each kind
/// of identifier has its own constructor, so a Subject always comes with the
/// issuer that verified it.
pub struct VerifiedLogin<'a> {
    target: LoginTarget<'a>,
    occurred_at: UnixNanos,
}

enum LoginTarget<'a> {
    Upstream(UpstreamLogin<'a>),
    UserId(&'a UserId),
}

pub(crate) struct UpstreamLogin<'a> {
    identifier: UserIdentifier<'a>,
    /// The verified issuer of an OIDC login. Its User keeps it and the Subject
    /// in `users` for User access-token `idp_iss` and `idp_sub` claims, and so
    /// the release before this one can read them there.
    oidc_issuer: Option<&'a str>,
    pub(crate) display_name: Option<&'a str>,
    profile: coral_workspace::VerifiedUserProfile<'a>,
    profile_observed_at: UnixNanos,
}

impl<'a> UpstreamLogin<'a> {
    /// The issuer and the Subject that a new User of this login keeps in
    /// `users`. An OIDC login keeps both, for User access-token `idp_iss` and
    /// `idp_sub` claims and for the release before this one. Any other login
    /// keeps neither.
    pub(crate) fn kept_columns(&self) -> Option<(&'a str, &'a str)> {
        self.oidc_issuer
            .map(|issuer| (issuer, self.identifier.value()))
    }
}

impl<'a> VerifiedLogin<'a> {
    /// Builds the persistence input for one successfully verified OIDC login:
    /// the Subject `subject`, verified under `issuer`.
    #[must_use]
    pub const fn oidc(
        issuer: &'a str,
        subject: &'a str,
        display_name: Option<&'a str>,
        occurred_at: UnixNanos,
    ) -> Self {
        Self::upstream(
            UserIdentifier::new(UserIdentifierKind::Subject, subject),
            Some(issuer),
            display_name,
            occurred_at,
        )
    }

    /// Builds the persistence input for a verified sign-in that names its
    /// person by the value of a `NameId`. A new User of such a sign-in keeps no
    /// issuer and no Subject in `users`, so the release before this one cannot
    /// find it.
    #[must_use]
    pub const fn name_id(
        value: &'a str,
        display_name: Option<&'a str>,
        occurred_at: UnixNanos,
    ) -> Self {
        Self::upstream(
            UserIdentifier::new(UserIdentifierKind::NameId, value),
            None,
            display_name,
            occurred_at,
        )
    }

    const fn upstream(
        identifier: UserIdentifier<'a>,
        oidc_issuer: Option<&'a str>,
        display_name: Option<&'a str>,
        occurred_at: UnixNanos,
    ) -> Self {
        Self {
            target: LoginTarget::Upstream(UpstreamLogin {
                identifier,
                oidc_issuer,
                display_name,
                profile: coral_workspace::VerifiedUserProfile::new(None, None, None, None),
                profile_observed_at: occurred_at,
            }),
            occurred_at,
        }
    }

    /// Builds the persistence input for a verified sign-in that names a User
    /// that Coral already holds, by Coral's own [`UserId`]. Such a sign-in
    /// finds that User and records the sign-in; it never creates a User, never
    /// rejoins a removed Organization Membership, and never overwrites the
    /// User's stored profile or display name.
    #[must_use]
    pub const fn user_id(user_id: &'a UserId, occurred_at: UnixNanos) -> Self {
        Self {
            target: LoginTarget::UserId(user_id),
            occurred_at,
        }
    }

    /// Supplies separately configured trusted name, email, and verification
    /// claims for an upstream identity-provider login ([`Self::oidc`] or
    /// [`Self::name_id`]); a [`Self::user_id`] login keeps Coral's stored
    /// profile.
    #[must_use]
    pub fn with_profile(mut self, profile: coral_workspace::VerifiedUserProfile<'a>) -> Self {
        if let LoginTarget::Upstream(upstream) = &mut self.target {
            upstream.profile = profile;
        }
        self
    }

    /// Pins profile freshness for an upstream identity-provider login to the
    /// verified token's issuance time, independently of the callback's
    /// completion/event time; a [`Self::user_id`] login keeps Coral's stored
    /// profile. Older completions cannot win.
    #[must_use]
    pub const fn with_profile_observed_at(mut self, observed_at: UnixNanos) -> Self {
        if let LoginTarget::Upstream(upstream) = &mut self.target {
            upstream.profile_observed_at = observed_at;
        }
        self
    }

    /// The instant this verified login occurred at.
    #[must_use]
    pub const fn occurred_at(&self) -> UnixNanos {
        self.occurred_at
    }
}

/// Verified upstream identity-provider identifier for inbound directory sync
/// and Organization Owner recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpstreamIdentity<'a> {
    /// An OIDC `(issuer, subject)` pair.
    Oidc {
        /// Upstream OIDC issuer URL.
        issuer: &'a str,
        /// Upstream OIDC `sub` claim.
        subject: &'a str,
    },
    /// A SAML `NameID` value.
    NameId(&'a str),
}

impl<'a> UpstreamIdentity<'a> {
    const fn identifier(self) -> UserIdentifier<'a> {
        match self {
            Self::Oidc { subject, .. } => UserIdentifier::new(UserIdentifierKind::Subject, subject),
            Self::NameId(value) => UserIdentifier::new(UserIdentifierKind::NameId, value),
        }
    }

    const fn oidc_issuer(self) -> Option<&'a str> {
        match self {
            Self::Oidc { issuer, .. } => Some(issuer),
            Self::NameId(_) => None,
        }
    }

    const fn kept_columns(self) -> Option<(&'a str, &'a str)> {
        match self {
            Self::Oidc { issuer, subject } => Some((issuer, subject)),
            Self::NameId(_) => None,
        }
    }
}

/// Result of resolving an [`UpstreamIdentity`] in the directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UpstreamLookup {
    /// The Coral User holding this upstream identity.
    Found(UserId),
    /// No Coral User holds this upstream identity.
    NotFound,
    /// The subject is already bound to another OIDC issuer.
    IssuerMismatch,
}

/// Upstream identity-provider attributes recorded for one Coral User.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StoredUpstreamIdentifiers {
    /// OIDC `iss` recorded on the User's `users` row, when present.
    pub idp_iss: Option<String>,
    /// OIDC `sub` recorded in `user_identifiers` or on `users.subject`, when present.
    pub idp_sub: Option<String>,
    /// SAML `NameID` recorded in `user_identifiers`, when present.
    pub name_id: Option<String>,
}

/// Result of resolving a current Organization Member by email.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EmailMemberLookup {
    /// Exactly one eligible current Organization Member matched.
    Found(UserId),
    /// No eligible current Organization Member matched.
    NotFound,
    /// More than one eligible current Organization Member matched.
    Ambiguous,
}

/// Result of resolving a current Organization Member without an upstream
/// identifier by email for inbound directory synchronization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnboundEmailMember {
    /// An unjoined email invitation holding neither an upstream identifier nor
    /// a Sign-in Credential.
    UnjoinedInvitation(UserId),
    /// A Member holding a Sign-in Credential and no upstream identifier yet.
    SignInCredential(UserId),
    /// No current Organization Member without an upstream identifier matched.
    NotFound,
    /// More than one current Organization Member without an upstream identifier
    /// matched.
    Ambiguous,
}

/// Who [`UserDirectory::provision_login`] admits on first sign-in.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LoginAdmission {
    /// Any verified login provisions a User.
    #[default]
    Open,
    /// Only a current Member, the configured bootstrap Owner, or an unjoined
    /// invited Member matched on verified email is admitted.
    Invited,
}

/// Why Directory-first sign-in matching refused a login without writing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DirectoryJoinConflict {
    /// A stored `directory_user_name` on this User matched only across a
    /// difference of case.
    UserNameCaseMismatch(UserId),
    /// A stored `directory_external_id` on this User matched only across a
    /// difference of case.
    ExternalIdCaseMismatch(UserId),
    /// Multiple Users held case-equivalent `directory_external_id` values.
    AmbiguousExternalId,
    /// The matched Directory User already holds another sign-in identifier of
    /// the incoming sign-in kind.
    ExistingSignInIdentifier(UserId),
    /// The matched Directory User already holds a different legacy upstream
    /// subject on its `users` row.
    ConflictingUpstreamSubject(UserId),
}

impl DirectoryJoinConflict {
    /// Stable conflict code for `error.type` logs and telemetry.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::UserNameCaseMismatch(_) => "directory_user_name_case_mismatch",
            Self::ExternalIdCaseMismatch(_) => "directory_external_id_case_mismatch",
            Self::AmbiguousExternalId => "directory_external_id_ambiguous",
            Self::ExistingSignInIdentifier(_) => "directory_existing_sign_in_identifier",
            Self::ConflictingUpstreamSubject(_) => "directory_conflicting_upstream_subject",
        }
    }
}

/// Result of provisioning one verified login.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LoginProvisioning {
    /// The stable Coral User identity for this upstream login.
    Provisioned(UserId),
    /// The subject is already bound to another configured issuer.
    IssuerMismatch,
    /// Directory-first sign-in matching stopped on a case/spelling mismatch or
    /// incompatible existing sign-in identifier without falling through.
    DirectoryJoinConflict(DirectoryJoinConflict),
    /// Coral-side disablement persists across otherwise valid logins.
    Disabled,
    /// Invite-only admission refused an uninvited or removed User.
    NotInvited,
    /// The Coral User ID names no current Organization Member.
    NoOrganizationMembership,
}

/// Result of resolving one verified login before offering the password-join
/// page for deployments migrating from Built-in Sign-in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LoginResolution<T = LoginProvisioning> {
    /// The login finished without needing the password-join page.
    Completed(T),
    /// The login's identifier found no User and joined nobody by email, while
    /// some current member still holds a Sign-in Credential and no User
    /// Identifier; nothing was written.
    UnjoinedSignInCredentialRemains,
}

/// Result of joining a User who holds a Sign-in Credential to their first
/// identity-provider sign-in once the caller has checked the password.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignInCredentialJoin {
    /// Joined the enabled User, binding the identifier and deleting their
    /// Sign-in Credential.
    Joined(UserId),
    /// Joined a disabled User (binding the identifier and deleting their
    /// Sign-in Credential), while refusing sign-in because the User is disabled.
    Disabled,
    /// No single current unjoined Organization Member holding a Sign-in
    /// Credential matched the email; nothing was written.
    UserNotEligible,
    /// The sign-in's identifier already belongs to a User; nothing was written.
    IdentifierAlreadyBound,
}

/// Logs one structured record after an existing unjoined User joins their first
/// identity-provider sign-in. Never records an email, upstream identifier, or
/// credential.
fn log_user_joined(user: &AuthenticatedUser) {
    let principal = coral_workspace::AuthenticatedPrincipal::user(user.clone());
    tracing::info!(
        coral.principal.id = safe::id(&principal.telemetry_id()),
        coral.principal.kind = safe::kind("user"),
        "joined an existing User at first identity-provider sign-in"
    );
}

/// Outcome of [`UserDirectory::provision_login_in_transaction`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransactionLogin {
    /// Enabled User provisioned in the caller's transaction; caller commits.
    Provisioned {
        /// Current enabled Organization authority for this User.
        actor: AuthenticatedUser,
        /// Whether the login matched the configured bootstrap Owner identifier.
        bootstrap_owner: bool,
        /// Whether this login joined an existing unjoined User.
        joined: bool,
    },
    /// Disabled Membership; caller commits to retain login and profile evidence.
    Disabled {
        /// Present when this login joined an existing unjoined disabled User.
        joined_user: Option<AuthenticatedUser>,
    },
    /// Subject is bound to another issuer; caller must roll back so no link commits.
    IssuerMismatch,
    /// Directory-first sign-in matching stopped on a conflict; caller must roll back.
    DirectoryJoinConflict(DirectoryJoinConflict),
    /// Invite-only admission refused an uninvited or removed User; caller must roll back.
    NotInvited,
    /// The Coral User ID names no current Organization Member; caller must roll back.
    NoOrganizationMembership,
}

impl TransactionLogin {
    /// Commits a provisioned or disabled login, or rolls back a refused login
    /// so no partial state commits.
    ///
    /// # Errors
    ///
    /// Returns any database commit or rollback failure.
    pub async fn finish(
        self,
        transaction: Transaction<'_>,
    ) -> Result<LoginProvisioning, coral_db::Error> {
        match self {
            Self::Provisioned { actor, joined, .. } => {
                transaction.commit().await?;
                if joined {
                    log_user_joined(&actor);
                }
                Ok(LoginProvisioning::Provisioned(actor.user_id().clone()))
            }
            Self::Disabled { joined_user } => {
                transaction.commit().await?;
                if let Some(joined) = &joined_user {
                    log_user_joined(joined);
                }
                Ok(LoginProvisioning::Disabled)
            }
            Self::IssuerMismatch => {
                transaction.rollback().await?;
                Ok(LoginProvisioning::IssuerMismatch)
            }
            Self::DirectoryJoinConflict(conflict) => {
                transaction.rollback().await?;
                Ok(LoginProvisioning::DirectoryJoinConflict(conflict))
            }
            Self::NotInvited => {
                transaction.rollback().await?;
                Ok(LoginProvisioning::NotInvited)
            }
            Self::NoOrganizationMembership => {
                transaction.rollback().await?;
                Ok(LoginProvisioning::NoOrganizationMembership)
            }
        }
    }
}

/// Outcome of [`UserDirectory::resolve_login_in_transaction`].
pub type TransactionLoginResolution = LoginResolution<TransactionLogin>;

impl TransactionLoginResolution {
    /// Commits a completed login (or rolls back a refused one) via
    /// [`TransactionLogin::finish`], or rolls back when an unjoined Sign-in
    /// Credential remains.
    ///
    /// # Errors
    ///
    /// Returns any database commit or rollback failure.
    pub async fn finish(
        self,
        transaction: Transaction<'_>,
    ) -> Result<LoginResolution, coral_db::Error> {
        match self {
            Self::Completed(outcome) => Ok(LoginResolution::Completed(
                outcome.finish(transaction).await?,
            )),
            Self::UnjoinedSignInCredentialRemains => {
                transaction.rollback().await?;
                Ok(LoginResolution::UnjoinedSignInCredentialRemains)
            }
        }
    }
}

/// Outcome of [`UserDirectory::join_with_sign_in_credential_in_transaction`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransactionCredentialJoin {
    /// Enabled User joined in the caller's transaction; caller commits.
    Joined {
        /// Current enabled Organization authority for this User.
        actor: AuthenticatedUser,
        /// Whether the login matched the configured bootstrap Owner identifier.
        bootstrap_owner: bool,
    },
    /// Disabled User joined in the caller's transaction; caller commits so the
    /// bound identifier and deleted Sign-in Credential persist.
    Disabled {
        /// Joined User identity for the structured join log after commit.
        joined_user: AuthenticatedUser,
    },
    /// No single current unjoined Organization Member holding a Sign-in
    /// Credential matched; caller must roll back.
    UserNotEligible,
    /// The sign-in's identifier already belongs to a User; caller must roll back.
    IdentifierAlreadyBound,
}

impl TransactionCredentialJoin {
    /// Commits a joined User (enabled or disabled) and logs the join, or rolls
    /// back a non-eligible or already-bound outcome.
    ///
    /// # Errors
    ///
    /// Returns any database commit or rollback failure.
    pub async fn finish(
        self,
        transaction: Transaction<'_>,
    ) -> Result<SignInCredentialJoin, coral_db::Error> {
        match self {
            Self::Joined { actor, .. } => {
                transaction.commit().await?;
                log_user_joined(&actor);
                Ok(SignInCredentialJoin::Joined(actor.user_id().clone()))
            }
            Self::Disabled { joined_user } => {
                transaction.commit().await?;
                log_user_joined(&joined_user);
                Ok(SignInCredentialJoin::Disabled)
            }
            Self::UserNotEligible => {
                transaction.rollback().await?;
                Ok(SignInCredentialJoin::UserNotEligible)
            }
            Self::IdentifierAlreadyBound => {
                transaction.rollback().await?;
                Ok(SignInCredentialJoin::IdentifierAlreadyBound)
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum UnjoinedCredentialsPolicy {
    CreateUser,
    PauseForJoin,
}

/// A failure to provision a verified login.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Persistent authentication data violated the Module's invariants.
    #[error("authentication directory contains corrupt data: {0}")]
    CorruptData(String),
    /// The persistence Adapter failed.
    #[error(transparent)]
    Database(#[from] coral_db::Error),
    /// Organization provisioning failed; identity and Membership roll back together.
    #[error("Organization Membership provisioning failed")]
    Organization(#[from] coral_workspace::Error),
}

impl Error {
    /// The database error behind this one, if any.
    #[must_use]
    pub const fn database_error(&self) -> Option<&coral_db::Error> {
        match self {
            Self::Database(error) => Some(error),
            Self::Organization(error) => error.database_error(),
            Self::CorruptData(_) => None,
        }
    }

    /// The database error behind this one, by value, or this error back when
    /// it holds none. [`Self::database_error`] says which it is.
    ///
    /// # Errors
    ///
    /// Returns the error itself when no database error is behind it.
    pub fn into_database_error(self) -> Result<coral_db::Error, Self> {
        match self {
            Self::Database(error) => Ok(error),
            Self::Organization(error) => error.into_database_error().map_err(Self::Organization),
            Self::CorruptData(_) => Err(self),
        }
    }

    /// The Workspace refusal this error wraps, if any.
    #[must_use]
    pub const fn workspace_refusal(&self) -> Option<coral_workspace::AuthorityRefusal> {
        match self {
            Self::Organization(error) => error.refusal(),
            Self::Database(_) | Self::CorruptData(_) => None,
        }
    }
}

/// Composable `eq` predicates combined with `AND` for listing visible
/// Directory-managed Users.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DirectoryUserFilter {
    /// Case-insensitive `directory_user_name` filter.
    pub user_name: Option<String>,
    /// Case-insensitive primary-email filter (`user_profiles.email_key`).
    pub email: Option<String>,
    /// Byte-exact `directory_external_id` filter.
    pub external_id: Option<String>,
    /// Exact Coral `UserId` filter. Kept as a raw string rather than
    /// [`UserId`] so an inbound filter carrying a non-UUID value matches zero
    /// Users instead of failing parse.
    pub user_id: Option<String>,
    /// Active (`!upstream_disabled`) state filter.
    pub active: Option<bool>,
}

/// Deployment-wide sign-in context for computing per-Membership management
/// capabilities.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrganizationMemberCapabilityContext {
    /// Whether `[auth]` is configured (`false` in auth-disabled local mode).
    pub signs_in: bool,
    /// Whether `[auth.provider]` selects Built-in Sign-in (`mode = "built-in"`).
    pub built_in_sign_in: bool,
}

/// Per-Membership management capabilities projected onto `OrganizationMembership`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "five independent per-Membership management capabilities projected onto OrganizationMembership"
)]
pub struct OrganizationMemberCapabilities {
    /// Whether the User can change their own Built-in Sign-in password.
    pub can_change_password: bool,
    /// Whether the User can change their own display name on the profile page.
    pub can_change_profile_name: bool,
    /// Whether an Organization Owner can issue a one-time Credential Link for this Member.
    pub can_make_credential_link: bool,
    /// Whether an Organization Owner can change this Member's email address.
    pub can_change_email: bool,
    /// Whether an Organization Owner can remove this Member from the Organization.
    pub can_remove: bool,
}

/// One current Organization Membership alongside its safe profile,
/// authentication directory presence, Directory lock state, and sole-Owner
/// state for management projections.
#[derive(Debug, Clone, PartialEq, Eq)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "four independent Membership directory and lock facts hydrated in one snapshot"
)]
pub struct ListedOrganizationMember {
    /// Current Organization Membership role, state, and concurrency version.
    pub membership: OrganizationMembership,
    /// Safe display name and email profile.
    pub profile: coral_workspace::UserProfile,
    /// Whether the User holds a Sign-in Credential.
    pub has_sign_in_credential: bool,
    /// Whether the User holds a User Identifier from an identity provider.
    pub has_user_identifier: bool,
    /// Whether Directory provisioning is configured and the User holds a
    /// Directory identifier (`directory_user_name` or `directory_external_id`).
    pub is_directory_managed: bool,
    /// Whether this Member is the sole enabled Organization Owner.
    pub is_last_enabled_owner: bool,
}

impl ListedOrganizationMember {
    /// Computes the per-Membership management capabilities for this Member
    /// under `context` (ADR 0045, ADR 0049).
    #[must_use]
    pub const fn capabilities(
        &self,
        context: OrganizationMemberCapabilityContext,
    ) -> OrganizationMemberCapabilities {
        let built_in = context.signs_in && context.built_in_sign_in;
        let enabled = self.membership.enabled();
        let issuance = crate::credential_links::CredentialLinkIssuance::for_sign_in(
            context.signs_in,
            built_in,
        );
        let can_make_credential_link = match issuance {
            crate::credential_links::CredentialLinkIssuance::BuiltIn => {
                enabled && !self.has_user_identifier
            }
            crate::credential_links::CredentialLinkIssuance::UnjoinedCredentialHolders => {
                enabled && self.has_sign_in_credential && !self.has_user_identifier
            }
            crate::credential_links::CredentialLinkIssuance::Off => false,
        };
        let local_built_in_profile = built_in && !self.is_directory_managed;
        let can_remove = !(self.is_last_enabled_owner || self.is_directory_managed && enabled);
        OrganizationMemberCapabilities {
            can_change_password: built_in,
            can_change_profile_name: local_built_in_profile,
            can_make_credential_link,
            can_change_email: local_built_in_profile,
            can_remove,
        }
    }
}

/// A failure to make the first Organization Owner. It never holds a password or
/// a hash.
#[derive(Debug, thiserror::Error)]
pub enum FirstOwnerError {
    /// The password breaks the password rules.
    #[error(transparent)]
    Password(#[from] PasswordRefusal),
    /// The password hash could not be computed.
    #[error("the Sign-in Credential could not be hashed")]
    Hashing,
    /// Persistent authentication data violated the Module's invariants.
    #[error("authentication directory contains corrupt data: {0}")]
    CorruptData(String),
    /// The persistence Adapter failed.
    #[error(transparent)]
    Database(#[from] coral_db::Error),
    /// Organization Membership provisioning failed; identity, Membership, and
    /// Sign-in Credential roll back together.
    #[error("Organization Membership provisioning failed")]
    Organization(#[from] coral_workspace::Error),
}

impl FirstOwnerError {
    /// The database error behind this one, if any.
    #[must_use]
    pub const fn database_error(&self) -> Option<&coral_db::Error> {
        match self {
            Self::Database(error) => Some(error),
            Self::Organization(error) => error.database_error(),
            Self::Password(_) | Self::Hashing | Self::CorruptData(_) => None,
        }
    }

    /// The database error behind this one, by value, or this error back when
    /// it holds none. [`Self::database_error`] says which it is.
    ///
    /// # Errors
    ///
    /// Returns the error itself when no database error is behind it.
    pub fn into_database_error(self) -> Result<coral_db::Error, Self> {
        match self {
            Self::Database(error) => Ok(error),
            Self::Organization(error) => error.into_database_error().map_err(Self::Organization),
            Self::Password(_) | Self::Hashing | Self::CorruptData(_) => Err(self),
        }
    }

    /// The Workspace refusal this error wraps, if any.
    #[must_use]
    pub const fn workspace_refusal(&self) -> Option<coral_workspace::AuthorityRefusal> {
        match self {
            Self::Organization(error) => error.refusal(),
            Self::Password(_) | Self::Hashing | Self::Database(_) | Self::CorruptData(_) => None,
        }
    }
}

impl From<SignInCredentialError> for FirstOwnerError {
    fn from(error: SignInCredentialError) -> Self {
        match error {
            SignInCredentialError::Database(error) => Self::Database(error),
            SignInCredentialError::Organization(error) => Self::Organization(error),
            SignInCredentialError::CorruptData => {
                Self::CorruptData("a stored Sign-in Credential is corrupt".into())
            }
            SignInCredentialError::Hashing => Self::Hashing,
        }
    }
}

#[derive(Clone)]
struct DirectoryJoinConfig {
    link_by: DirectoryIdentifierKind,
    is_enabled: Arc<dyn Fn() -> bool + Send + Sync>,
}

/// Transactional directory for stable Coral User identities.
#[derive(Clone)]
pub struct UserDirectory {
    database: Arc<Database>,
    bootstrap_owner: Option<(UserIdentifierKind, String)>,
    admission: LoginAdmission,
    trust_provider_emails: bool,
    directory_provisioning: coral_workspace::DirectoryProvisioning,
    directory_provisioning_enabled: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    directory_join: Option<DirectoryJoinConfig>,
}

impl UserDirectory {
    /// Builds the Module over initialized persistence mechanics.
    #[must_use]
    pub const fn new(database: Arc<Database>) -> Self {
        Self {
            database,
            bootstrap_owner: None,
            admission: LoginAdmission::Open,
            trust_provider_emails: false,
            directory_provisioning: coral_workspace::DirectoryProvisioning::Unconfigured,
            directory_provisioning_enabled: None,
            directory_join: None,
        }
    }

    /// Configures whether a Directory provisioning mode is configured, keeping
    /// Directory-managed User Profiles untouched on sign-in while
    /// [`coral_workspace::DirectoryProvisioning::Configured`] (ADR 0049).
    /// Setting [`coral_workspace::DirectoryProvisioning::Unconfigured`] also
    /// clears any configured Directory provisioning gate and Directory-first
    /// sign-in join policy.
    #[must_use]
    pub fn with_directory_provisioning(
        mut self,
        directory_provisioning: coral_workspace::DirectoryProvisioning,
    ) -> Self {
        self.directory_provisioning = directory_provisioning;
        if directory_provisioning == coral_workspace::DirectoryProvisioning::Unconfigured {
            self.directory_provisioning_enabled = None;
            self.directory_join = None;
        }
        self
    }

    /// Whether a Directory provisioning mode is configured on this directory.
    #[must_use]
    pub const fn directory_provisioning(&self) -> coral_workspace::DirectoryProvisioning {
        self.directory_provisioning
    }

    /// Supplies the live Enterprise Feature gate for Directory provisioning so
    /// `/claim` and first-owner promotion pause immediately if the Enterprise
    /// Feature is disabled while leaving
    /// [`coral_workspace::DirectoryProvisioning::Configured`] profile locks
    /// active (ADR 0045, ADR 0049).
    #[must_use]
    pub fn with_directory_provisioning_enabled(
        mut self,
        is_enabled: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> Self {
        self.directory_provisioning = coral_workspace::DirectoryProvisioning::Configured;
        self.directory_provisioning_enabled = Some(is_enabled);
        self
    }

    /// Whether Directory provisioning is configured and its Enterprise Feature
    /// gate currently allows Directory-backed flows.
    #[must_use]
    pub fn is_directory_provisioning_active(&self) -> bool {
        self.directory_provisioning == coral_workspace::DirectoryProvisioning::Configured
            && self
                .directory_provisioning_enabled
                .as_ref()
                .is_none_or(|is_enabled| is_enabled())
    }

    /// Enables Directory-first sign-in matching for Identity Provider sign-ins
    /// under `link_by`, consulting `is_enabled` live on every sign-in so
    /// disabling the Enterprise Feature pauses new Directory joins immediately
    /// while leaving [`coral_workspace::DirectoryProvisioning::Configured`]
    /// profile locks active (ADR 0049).
    #[must_use]
    pub fn with_directory_join(
        mut self,
        link_by: DirectoryIdentifierKind,
        is_enabled: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> Self {
        self.directory_provisioning = coral_workspace::DirectoryProvisioning::Configured;
        self.directory_provisioning_enabled = Some(Arc::clone(&is_enabled));
        self.directory_join = Some(DirectoryJoinConfig {
            link_by,
            is_enabled,
        });
        self
    }

    /// Selects who this deployment admits on first sign-in.
    #[must_use]
    pub const fn with_login_admission(mut self, admission: LoginAdmission) -> Self {
        self.admission = admission;
        self
    }

    /// Whether an OIDC login whose `email_verified` claim is absent (`None`)
    /// counts when joining an unjoined User who holds no Sign-in Credential.
    /// An explicit `false` never counts, and a User who holds a Sign-in
    /// Credential never joins on email alone.
    #[must_use]
    pub const fn with_trusted_provider_emails(mut self, trust: bool) -> Self {
        self.trust_provider_emails = trust;
        self
    }

    /// Selects the exact verified identifier eligible for initial Owner
    /// provisioning: its kind and its value. The issuer is no part of it, since
    /// an OIDC login is always verified under the configured issuer.
    /// This operator setting is never taken from client metadata or an email address.
    /// It has no effect on an existing Membership's role or disabled state.
    #[must_use]
    pub fn with_bootstrap_owner(mut self, identifier: UserIdentifier<'_>) -> Self {
        self.bootstrap_owner = Some((identifier.kind(), identifier.value().to_owned()));
        self
    }

    /// Creates or refreshes the directory mapping for one verified login.
    ///
    /// # Errors
    ///
    /// Returns a persistence or corrupt-data error. Failure commits no change.
    pub async fn provision_login(
        &self,
        login: VerifiedLogin<'_>,
    ) -> Result<LoginProvisioning, Error> {
        let mut transaction = self.database.begin().await?;
        let outcome = self
            .provision_login_in_transaction(&mut transaction, login, TraceId::current_or_new())
            .await?;
        Ok(outcome.finish(transaction).await?)
    }

    /// Resolves one verified login: returns an existing User or joins an
    /// unjoined User who holds no Sign-in Credential on verified email, pauses
    /// without writing when nobody joined and some current member still holds a
    /// Sign-in Credential and no User Identifier, and otherwise creates a new
    /// User (or refuses under [`LoginAdmission::Invited`]).
    ///
    /// # Errors
    ///
    /// Returns a persistence or corrupt-data error. Failure commits no change.
    pub async fn resolve_login(&self, login: VerifiedLogin<'_>) -> Result<LoginResolution, Error> {
        let mut transaction = self.database.begin().await?;
        let outcome = self
            .resolve_login_in_transaction(&mut transaction, login, TraceId::current_or_new())
            .await?;
        Ok(outcome.finish(transaction).await?)
    }

    /// Resolves one verified login inside `transaction`, without committing.
    ///
    /// See [`Self::resolve_login`] for resolution rules and
    /// [`TransactionLoginResolution::finish`] for commit/rollback handling.
    ///
    /// # Errors
    ///
    /// Returns a persistence or corrupt-data error. An error may follow writes;
    /// do not commit `transaction` after one.
    pub async fn resolve_login_in_transaction(
        &self,
        transaction: &mut Transaction<'_>,
        login: VerifiedLogin<'_>,
        trace_id: TraceId,
    ) -> Result<TransactionLoginResolution, Error> {
        self.login_in_transaction(
            transaction,
            login,
            trace_id,
            UnjoinedCredentialsPolicy::PauseForJoin,
        )
        .await
    }

    /// Creates or refreshes the directory mapping and Organization Membership
    /// for one verified login inside `transaction`, without committing.
    ///
    /// Holds Organization administration exclusively so concurrent logins never
    /// interleave. On [`TransactionLogin::IssuerMismatch`], the caller must roll
    /// back `transaction` so no unlinked-Subject link commits.
    ///
    /// # Errors
    ///
    /// Returns a persistence or corrupt-data error. An error may follow writes;
    /// do not commit `transaction` after one.
    pub async fn provision_login_in_transaction(
        &self,
        transaction: &mut Transaction<'_>,
        login: VerifiedLogin<'_>,
        trace_id: TraceId,
    ) -> Result<TransactionLogin, Error> {
        match self
            .login_in_transaction(
                transaction,
                login,
                trace_id,
                UnjoinedCredentialsPolicy::CreateUser,
            )
            .await?
        {
            TransactionLoginResolution::Completed(outcome) => Ok(outcome),
            TransactionLoginResolution::UnjoinedSignInCredentialRemains => {
                unreachable!("only requested under PauseForJoin")
            }
        }
    }

    /// Joins the current Organization Member `verified_user` holding `email`,
    /// a Sign-in Credential, and no User Identifier to `login` once the caller
    /// has checked their password ([`sign_in_credentials::check_sign_in`]):
    /// revalidates that `email` still uniquely resolves to `verified_user`,
    /// binds `login`'s identifier, and deletes the Sign-in Credential in one
    /// transaction, comparing the stored email before refreshing the User's
    /// profile.
    ///
    /// # Errors
    ///
    /// Returns a persistence or corrupt-data error. Failure commits no change.
    pub async fn join_with_sign_in_credential(
        &self,
        login: VerifiedLogin<'_>,
        verified_user: &UserId,
        email: &str,
    ) -> Result<SignInCredentialJoin, Error> {
        let mut tx = self.database.begin().await?;
        let outcome = self
            .join_with_sign_in_credential_in_transaction(
                &mut tx,
                login,
                verified_user,
                email,
                TraceId::current_or_new(),
            )
            .await?;
        Ok(outcome.finish(tx).await?)
    }

    /// Joins `verified_user` holding `email`, a Sign-in Credential, and no User
    /// Identifier to `login` inside `tx`, without committing.
    ///
    /// See [`Self::join_with_sign_in_credential`] and
    /// [`TransactionCredentialJoin::finish`].
    ///
    /// # Errors
    ///
    /// Returns a persistence or corrupt-data error. An error may follow writes;
    /// do not commit `tx` after one.
    pub async fn join_with_sign_in_credential_in_transaction(
        &self,
        tx: &mut Transaction<'_>,
        login: VerifiedLogin<'_>,
        verified_user: &UserId,
        email: &str,
        trace_id: TraceId,
    ) -> Result<TransactionCredentialJoin, Error> {
        let occurred_at = login.occurred_at;
        let LoginTarget::Upstream(upstream) = login.target else {
            return Ok(TransactionCredentialJoin::UserNotEligible);
        };
        OrganizationModule::hold_profile_updates_in_transaction(tx).await?;
        if find_identifier_holder(tx, upstream.identifier)
            .await?
            .is_some()
        {
            return Ok(TransactionCredentialJoin::IdentifierAlreadyBound);
        }
        let UnboundEmailMember::SignInCredential(user_id) =
            Self::find_member_without_upstream_identity_by_email_in_transaction(tx, email).await?
        else {
            return Ok(TransactionCredentialJoin::UserNotEligible);
        };
        if &user_id != verified_user {
            return Ok(TransactionCredentialJoin::UserNotEligible);
        }
        let deleted = sign_in_credentials::delete_raw_in_transaction(tx, &user_id).await?;
        if !deleted {
            return Ok(TransactionCredentialJoin::UserNotEligible);
        }
        bind_unjoined_user(
            tx,
            &user_id,
            upstream.identifier,
            upstream.oidc_issuer,
            upstream.display_name,
            occurred_at,
        )
        .await?;
        repository::record_login(tx, &user_id, &upstream, occurred_at).await?;
        let bootstrap_owner = self.matches_bootstrap_owner(upstream.identifier);
        let (actor, enabled) = provision_membership_and_profile(
            tx,
            user_id,
            upstream,
            occurred_at,
            bootstrap_owner,
            self.directory_provisioning,
            trace_id,
        )
        .await?;
        if !enabled {
            return Ok(TransactionCredentialJoin::Disabled { joined_user: actor });
        }
        Ok(TransactionCredentialJoin::Joined {
            actor,
            bootstrap_owner,
        })
    }

    fn matches_bootstrap_owner(&self, identifier: UserIdentifier<'_>) -> bool {
        self.bootstrap_owner
            .as_ref()
            .is_some_and(|(kind, value)| UserIdentifier::new(*kind, value) == identifier)
    }

    async fn login_in_transaction(
        &self,
        transaction: &mut Transaction<'_>,
        login: VerifiedLogin<'_>,
        trace_id: TraceId,
        unjoined_credentials: UnjoinedCredentialsPolicy,
    ) -> Result<TransactionLoginResolution, Error> {
        // Every login holds this row before it reads or writes a User, in this
        // release and in the one before it, so two logins never interleave.
        OrganizationModule::hold_profile_updates_in_transaction(transaction).await?;
        let occurred_at = login.occurred_at;
        let upstream = match login.target {
            LoginTarget::Upstream(upstream) => upstream,
            LoginTarget::UserId(user_id) => {
                return Ok(TransactionLoginResolution::Completed(
                    self.provision_user_id_login_in_transaction(transaction, user_id, occurred_at)
                        .await?,
                ));
            }
        };
        let bootstrap_owner = self.matches_bootstrap_owner(upstream.identifier);
        let (user_id, joined) = match self
            .locate_user(
                transaction,
                &upstream,
                occurred_at,
                bootstrap_owner,
                unjoined_credentials,
            )
            .await?
        {
            Located::Created(user_id) => (user_id, false),
            Located::Joined(user_id) => {
                repository::record_login(transaction, &user_id, &upstream, occurred_at).await?;
                (user_id, true)
            }
            Located::Existing(user_id) => {
                if issuer_conflicts(transaction, &user_id, upstream.oidc_issuer).await? {
                    return Ok(TransactionLoginResolution::Completed(
                        TransactionLogin::IssuerMismatch,
                    ));
                }
                if self.admission != LoginAdmission::Open
                    && !bootstrap_owner
                    && let Some(refusal) =
                        refuse_removed_under_invited_admission(transaction, &user_id).await?
                {
                    return Ok(TransactionLoginResolution::Completed(refusal));
                }
                repository::record_login(transaction, &user_id, &upstream, occurred_at).await?;
                (user_id, false)
            }
            Located::DirectoryJoinConflict(conflict) => {
                return Ok(TransactionLoginResolution::Completed(
                    TransactionLogin::DirectoryJoinConflict(conflict),
                ));
            }
            Located::IssuerMismatch => {
                return Ok(TransactionLoginResolution::Completed(
                    TransactionLogin::IssuerMismatch,
                ));
            }
            Located::DisabledWithoutJoin => {
                return Ok(TransactionLoginResolution::Completed(
                    TransactionLogin::Disabled { joined_user: None },
                ));
            }
            Located::UnjoinedSignInCredentialRemains => {
                return Ok(TransactionLoginResolution::UnjoinedSignInCredentialRemains);
            }
            Located::NotInvited => {
                return Ok(TransactionLoginResolution::Completed(
                    TransactionLogin::NotInvited,
                ));
            }
        };
        let (actor, enabled) = provision_membership_and_profile(
            transaction,
            user_id,
            upstream,
            occurred_at,
            bootstrap_owner,
            self.directory_provisioning,
            trace_id,
        )
        .await?;
        if !enabled {
            return Ok(TransactionLoginResolution::Completed(
                TransactionLogin::Disabled {
                    joined_user: joined.then_some(actor),
                },
            ));
        }

        Ok(TransactionLoginResolution::Completed(
            TransactionLogin::Provisioned {
                actor,
                bootstrap_owner,
                joined,
            },
        ))
    }

    /// Finds the User that holds `login`'s identifier, joins an eligible
    /// unjoined Member by email, pauses when an unjoined Sign-in Credential
    /// remains under [`UnjoinedCredentialsPolicy::PauseForJoin`], or creates a
    /// new User.
    ///
    /// A first login links the identifier to a new Coral User ID, then `users`
    /// gains the User's row. The link inserts with `ON CONFLICT DO NOTHING` and
    /// reads again, so a login of the same person that linked first wins.
    async fn locate_user(
        &self,
        transaction: &mut Transaction<'_>,
        login: &UpstreamLogin<'_>,
        occurred_at: UnixNanos,
        bootstrap_owner: bool,
        unjoined_credentials: UnjoinedCredentialsPolicy,
    ) -> Result<Located, Error> {
        let identifier = login.identifier;
        if let Some(user_id) = find_or_link_identifier(transaction, identifier, occurred_at).await?
        {
            return Ok(Located::Existing(user_id));
        }
        if self.directory_provisioning == coral_workspace::DirectoryProvisioning::Configured
            && let Some(config) = &self.directory_join
            && (config.is_enabled)()
            && let Some(outcome) = match_directory_join(
                transaction,
                login,
                config.link_by,
                self.admission,
                bootstrap_owner,
                occurred_at,
            )
            .await?
        {
            return Ok(outcome);
        }
        if let Some(email) = login.profile.email()
            && login_email_counts_as_verified(login, self.trust_provider_emails)
            && let UnboundEmailMember::UnjoinedInvitation(user_id) =
                Self::find_member_without_upstream_identity_by_email_in_transaction(
                    transaction,
                    email,
                )
                .await?
        {
            bind_unjoined_user(
                transaction,
                &user_id,
                identifier,
                login.oidc_issuer,
                login.display_name,
                occurred_at,
            )
            .await?;
            return Ok(Located::Joined(user_id));
        }
        if unjoined_credentials == UnjoinedCredentialsPolicy::PauseForJoin
            && sign_in_credentials::has_unjoined_current_member(transaction).await?
        {
            return Ok(Located::UnjoinedSignInCredentialRemains);
        }
        if self.admission != LoginAdmission::Open && !bootstrap_owner {
            return Ok(Located::NotInvited);
        }
        let candidate = UserId::parse(&uuid::Uuid::new_v4().to_string())?;
        let outcome =
            user_identifiers::link(transaction, identifier, &candidate, occurred_at).await?;
        let holder = holder_after_link(outcome, &candidate)?;
        if holder != candidate {
            return Ok(Located::Existing(holder));
        }
        repository::insert_user(transaction, &candidate, login, occurred_at).await?;
        Ok(Located::Created(candidate))
    }

    async fn provision_user_id_login_in_transaction(
        &self,
        transaction: &mut Transaction<'_>,
        user_id: &UserId,
        occurred_at: UnixNanos,
    ) -> Result<TransactionLogin, Error> {
        if user_id.is_internal() {
            return Ok(TransactionLogin::NoOrganizationMembership);
        }
        let actor = match OrganizationModule::new(self.database.clone())
            .hold_member_in_transaction(transaction, user_id)
            .await
        {
            Ok(actor) => actor,
            Err(coral_workspace::Error::PermissionDenied(
                coral_workspace::Denial::NoOrganizationMembership,
            )) => return Ok(TransactionLogin::NoOrganizationMembership),
            Err(coral_workspace::Error::PermissionDenied(
                coral_workspace::Denial::OrganizationMembershipRequired,
            )) => return Ok(TransactionLogin::Disabled { joined_user: None }),
            Err(error) => return Err(Error::Organization(error)),
        };
        repository::record_existing_user_login(transaction, user_id, occurred_at).await?;
        Ok(TransactionLogin::Provisioned {
            actor,
            bootstrap_owner: false,
            joined: false,
        })
    }

    /// Finds the Coral User holding `identity` in `tx`, linking a legacy
    /// unlinked `users.subject` row if needed, and checks OIDC issuer affinity.
    ///
    /// The caller must hold [`OrganizationModule::hold_profile_updates_in_transaction`].
    ///
    /// # Errors
    ///
    /// Returns a persistence or corrupt-data error.
    pub async fn find_by_upstream_identity_in_transaction(
        tx: &mut Transaction<'_>,
        identity: UpstreamIdentity<'_>,
        occurred_at: UnixNanos,
    ) -> Result<UpstreamLookup, Error> {
        let Some(user_id) = find_or_link_identifier(tx, identity.identifier(), occurred_at).await?
        else {
            return Ok(UpstreamLookup::NotFound);
        };
        if issuer_conflicts(tx, &user_id, identity.oidc_issuer()).await? {
            return Ok(UpstreamLookup::IssuerMismatch);
        }
        Ok(UpstreamLookup::Found(user_id))
    }

    /// Finds the current Organization Member matching `email` who holds no
    /// Identity Provider sign-in identifier, distinguishing an unjoined
    /// invitation (holding neither any User Identifier nor a Sign-in
    /// Credential) from a Member holding a Sign-in Credential (even if they
    /// hold a Directory identifier). A Member holding a Directory identifier
    /// without a Sign-in Credential is excluded from verified-email join and
    /// resolves as [`UnboundEmailMember::NotFound`] (ADR 0045).
    ///
    /// The caller must hold [`OrganizationModule::hold_profile_updates_in_transaction`].
    /// Holds the matched Member's Organization Membership before checking for a
    /// Sign-in Credential so a concurrent [`sign_in_credentials::set_in_transaction`]
    /// cannot commit between the check and the caller's write.
    ///
    /// # Errors
    ///
    /// Returns a persistence or corrupt-data error.
    pub async fn find_member_without_upstream_identity_by_email_in_transaction(
        tx: &mut Transaction<'_>,
        email: &str,
    ) -> Result<UnboundEmailMember, Error> {
        match select_current_email_member(tx, email, EmailMatchPolicy::NoUpstreamIdentity).await? {
            EmailMemberLookup::Found(user_id) => {
                if !hold_current_membership_if_present(tx, &user_id).await? {
                    return Ok(UnboundEmailMember::NotFound);
                }
                if sign_in_credentials::exists(&mut *tx, &user_id).await? {
                    Ok(UnboundEmailMember::SignInCredential(user_id))
                } else if user_identifiers::has_any_directory(&mut *tx, &user_id).await? {
                    Ok(UnboundEmailMember::NotFound)
                } else {
                    Ok(UnboundEmailMember::UnjoinedInvitation(user_id))
                }
            }
            EmailMemberLookup::NotFound => Ok(UnboundEmailMember::NotFound),
            EmailMemberLookup::Ambiguous => Ok(UnboundEmailMember::Ambiguous),
        }
    }

    /// Finds the current unjoined Organization Member (holding neither an
    /// upstream identifier nor a Sign-in Credential) matching `email`.
    ///
    /// The caller must hold [`OrganizationModule::hold_profile_updates_in_transaction`].
    /// Holds each unbound candidate's Organization Membership before checking
    /// for a Sign-in Credential so a concurrent
    /// [`sign_in_credentials::set_in_transaction`] cannot commit between the
    /// check and the caller's bind.
    ///
    /// # Errors
    ///
    /// Returns a persistence or corrupt-data error.
    pub async fn find_unjoined_member_by_email_in_transaction(
        tx: &mut Transaction<'_>,
        email: &str,
    ) -> Result<EmailMemberLookup, Error> {
        select_current_email_member(tx, email, EmailMatchPolicy::UnjoinedOnly).await
    }

    /// Finds the Organization Member (current, or previously joined and removed
    /// in Reef) eligible for Owner designation by `email`:
    /// - Current (`removed = 0`) Members with a verified email (`Some(true)`),
    ///   unjoined pre-provisioned status, or a SAML (`NameID`) identifier;
    /// - Removed (`removed = 1`) **joined** Members (`has_upstream_identity`)
    ///   with a verified or SAML email, so designating a previously removed
    ///   person by email rejoins their permanent User ID instead of creating an
    ///   unjoinable duplicate.
    ///
    /// # Errors
    ///
    /// Returns a persistence or corrupt-data error.
    pub async fn find_owner_designation_member_by_email_in_transaction(
        tx: &mut Transaction<'_>,
        email: &str,
    ) -> Result<EmailMemberLookup, Error> {
        let mut candidates: Vec<(UserId, Option<bool>, bool)> =
            OrganizationModule::current_members_by_email_in_transaction(tx, email)
                .await?
                .into_iter()
                .map(|(id, verified)| (id, verified, false))
                .collect();
        for (id, verified) in
            OrganizationModule::removed_members_by_email_in_transaction(tx, email).await?
        {
            candidates.push((id, verified, true));
        }
        select_unique_email_member(tx, candidates, EmailMatchPolicy::OwnerDesignation).await
    }

    /// Whether `user_id` holds an Identity Provider sign-in identifier
    /// (`subject`, `name_id`, or legacy `users.subject`). Directory identifiers
    /// alone do not count.
    ///
    /// # Errors
    ///
    /// Returns a persistence or corrupt-data error.
    pub async fn has_upstream_identity_in_transaction(
        tx: &mut Transaction<'_>,
        user_id: &UserId,
    ) -> Result<bool, Error> {
        if user_identifiers::has_any_sign_in(&mut *tx, user_id).await? {
            return Ok(true);
        }
        repository::has_subject(&mut *tx, user_id).await
    }

    /// Whether any User in the deployment holds an Identity Provider sign-in
    /// identifier (`subject` or `name_id`) — either in `user_identifiers` or on
    /// an unlinked legacy `users` row written by an earlier release during a
    /// rolling upgrade. Directory identifiers alone do not count, leaving
    /// Built-in Sign-in available (ADR 0045).
    ///
    /// Opens a read snapshot so `SQLite` does not take a write lock.
    ///
    /// # Errors
    ///
    /// Returns a database failure.
    pub async fn has_any_upstream_identity(database: &Database) -> Result<bool, coral_db::Error> {
        let mut transaction = database.begin_read_snapshot().await?;
        let exists = user_identifiers::any_sign_in_exists(&mut transaction).await?
            || repository::any_subject_exists(&mut transaction).await?;
        transaction.commit().await?;
        Ok(exists)
    }

    /// Reads the upstream identity-provider identifiers recorded for `user_id`
    /// inside `tx`.
    ///
    /// # Errors
    ///
    /// Returns a persistence or corrupt-data error.
    pub async fn upstream_identifiers_in_transaction(
        tx: &mut Transaction<'_>,
        user_id: &UserId,
    ) -> Result<StoredUpstreamIdentifiers, Error> {
        let mut subject = None;
        let mut name_id = None;
        for (kind, value) in user_identifiers::list_for_user(&mut *tx, user_id).await? {
            match kind {
                UserIdentifierKind::Subject => subject = Some(value),
                UserIdentifierKind::NameId => name_id = Some(value),
                UserIdentifierKind::DirectoryUserName | UserIdentifierKind::DirectoryExternalId => {
                }
            }
        }
        let (idp_iss, stored_subject) = match repository::upstream_subject(&mut *tx, user_id)
            .await?
        {
            repository::StoredUpstreamSubject::Present(upstream) => {
                (Some(upstream.issuer), Some(upstream.subject))
            }
            repository::StoredUpstreamSubject::Absent
            | repository::StoredUpstreamSubject::MissingRow => (None, None),
            repository::StoredUpstreamSubject::Corrupt => {
                return Err(Error::CorruptData(
                    "authentication directory row holds only one of issuer or subject".to_string(),
                ));
            }
        };
        Ok(StoredUpstreamIdentifiers {
            idp_iss,
            idp_sub: subject.or(stored_subject),
            name_id,
        })
    }

    /// Reads the active Identity Provider sign-in identifier of `kind` for
    /// `user_id` inside `tx`, obeying ADR 0047: checks `user_identifiers`
    /// first, falling back on a missing OIDC `Subject` to an unlinked
    /// `users.subject` row only when `user_id` holds no stored sign-in
    /// identifier yet. Non-sign-in kinds (`DirectoryUserName`,
    /// `DirectoryExternalId`) return `Ok(None)`.
    ///
    /// # Errors
    ///
    /// Returns a persistence or corrupt-data error.
    pub async fn active_sign_in_identifier_in_transaction(
        tx: &mut Transaction<'_>,
        user_id: &UserId,
        kind: UserIdentifierKind,
    ) -> Result<Option<String>, Error> {
        if !kind.is_sign_in_identifier() {
            return Ok(None);
        }
        let mut subject = None;
        let mut name_id = None;
        for (stored_kind, value) in user_identifiers::list_for_user(&mut *tx, user_id).await? {
            match stored_kind {
                UserIdentifierKind::Subject => subject = Some(value),
                UserIdentifierKind::NameId => name_id = Some(value),
                UserIdentifierKind::DirectoryUserName | UserIdentifierKind::DirectoryExternalId => {
                }
            }
        }
        match kind {
            UserIdentifierKind::NameId => Ok(name_id),
            UserIdentifierKind::Subject => {
                if subject.is_some() || name_id.is_some() {
                    return Ok(subject);
                }
                match repository::upstream_subject(&mut *tx, user_id).await? {
                    repository::StoredUpstreamSubject::Present(upstream) => {
                        Ok(Some(upstream.subject))
                    }
                    repository::StoredUpstreamSubject::Absent
                    | repository::StoredUpstreamSubject::MissingRow => Ok(None),
                    repository::StoredUpstreamSubject::Corrupt => Err(Error::CorruptData(
                        "authentication directory row holds only one of issuer or subject"
                            .to_string(),
                    )),
                }
            }
            UserIdentifierKind::DirectoryUserName | UserIdentifierKind::DirectoryExternalId => {
                Ok(None)
            }
        }
    }

    /// Reads the OIDC issuer (`users.issuer`) stored for `user_id` inside `tx`,
    /// returning `None` for non-OIDC Users (ADR 0047).
    ///
    /// # Errors
    ///
    /// Returns a persistence or corrupt-data error.
    pub async fn oidc_issuer_in_transaction(
        tx: &mut Transaction<'_>,
        user_id: &UserId,
    ) -> Result<Option<String>, Error> {
        match repository::upstream_subject(&mut *tx, user_id).await? {
            repository::StoredUpstreamSubject::Present(upstream) => Ok(Some(upstream.issuer)),
            repository::StoredUpstreamSubject::Absent
            | repository::StoredUpstreamSubject::MissingRow => Ok(None),
            repository::StoredUpstreamSubject::Corrupt => Err(Error::CorruptData(
                "authentication directory row holds only one of issuer or subject".to_string(),
            )),
        }
    }

    /// Links `user_id`'s legacy `users.subject` into `user_identifiers` when
    /// `user_id` holds no stored sign-in identifier yet (ADR 0047), returning
    /// `true` when a new `subject` row was linked.
    ///
    /// # Errors
    ///
    /// Returns a persistence or corrupt-data error.
    pub async fn ensure_legacy_subject_linked_in_transaction(
        tx: &mut Transaction<'_>,
        user_id: &UserId,
        linked_at: UnixNanos,
    ) -> Result<bool, Error> {
        if user_identifiers::has_any_sign_in(&mut *tx, user_id).await? {
            return Ok(false);
        }
        let upstream = match repository::upstream_subject(&mut *tx, user_id).await? {
            repository::StoredUpstreamSubject::Present(upstream) => upstream,
            repository::StoredUpstreamSubject::Absent
            | repository::StoredUpstreamSubject::MissingRow => return Ok(false),
            repository::StoredUpstreamSubject::Corrupt => {
                return Err(Error::CorruptData(
                    "authentication directory row holds only one of issuer or subject".to_string(),
                ));
            }
        };
        let identifier = UserIdentifier::new(UserIdentifierKind::Subject, &upstream.subject);
        match user_identifiers::link(tx, identifier, user_id, linked_at).await? {
            user_identifiers::LinkOutcome::Linked => Ok(true),
            user_identifiers::LinkOutcome::AlreadyLinked => Ok(false),
            user_identifiers::LinkOutcome::HeldBy(_)
            | user_identifiers::LinkOutcome::UserHoldsAnother => Err(Error::CorruptData(
                "legacy users.subject conflicts with an existing user_identifiers row".to_string(),
            )),
        }
    }

    /// Counts and reads one offset/limit page of visible Directory-managed
    /// current (`removed = 0`) Organization Memberships matching `filter` in
    /// deterministic `UserId` byte order inside `tx`.
    ///
    /// # Errors
    ///
    /// Returns persistence or corrupt-data failures.
    pub async fn list_visible_directory_memberships_in_transaction(
        tx: &mut Transaction<'_>,
        filter: &DirectoryUserFilter,
        offset: u64,
        limit: u64,
    ) -> Result<(u64, Vec<OrganizationMembership>), Error> {
        repository::list_visible_directory_memberships_query(tx, filter, offset, limit).await
    }

    /// Reads auth-owned creation timestamps and stored Directory identifiers
    /// for `users` in one statement inside `tx`.
    ///
    /// # Errors
    ///
    /// Returns persistence or corrupt-data failures.
    pub async fn directory_user_metadata_among_in_transaction(
        tx: &mut Transaction<'_>,
        users: &[&UserId],
    ) -> Result<HashMap<UserId, DirectoryUserMetadata>, Error> {
        repository::directory_user_metadata_among(tx, users).await
    }

    /// Reads the Directory identifiers (`directory_user_name`,
    /// `directory_external_id`) stored for `user_id` inside `tx`.
    ///
    /// # Errors
    ///
    /// Returns a persistence or corrupt-data error.
    pub async fn directory_identifiers_in_transaction(
        tx: &mut Transaction<'_>,
        user_id: &UserId,
    ) -> Result<StoredDirectoryIdentifiers, Error> {
        user_identifiers::directory_identifiers(&mut *tx, user_id).await
    }

    /// Sets or replaces `user_id`'s Directory identifier of `kind` to `value`
    /// inside `tx`, storing `value` with its exact original bytes and returning
    /// `true` when inserted or changed (`false` when `user_id` already holds
    /// those exact bytes).
    ///
    /// # Errors
    ///
    /// Returns [`DirectoryIdentifierError::Conflict`] when another User already
    /// holds `value` (case-insensitively for `DirectoryIdentifierKind::UserName`,
    /// byte-for-byte for `DirectoryIdentifierKind::ExternalId`), or a
    /// persistence or corrupt-data error.
    pub async fn set_directory_identifier_in_transaction(
        tx: &mut Transaction<'_>,
        user_id: &UserId,
        kind: DirectoryIdentifierKind,
        value: &str,
        linked_at: UnixNanos,
    ) -> Result<bool, DirectoryIdentifierError> {
        user_identifiers::set_directory_identifier(tx, user_id, kind, value, linked_at).await
    }

    /// Removes `user_id`'s Directory identifier of `kind` inside `tx`,
    /// returning `true` when one existed. Never affects sign-in identifiers.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub async fn remove_directory_identifier_in_transaction(
        tx: &mut Transaction<'_>,
        user_id: &UserId,
        kind: DirectoryIdentifierKind,
    ) -> Result<bool, Error> {
        Ok(user_identifiers::remove_directory_identifier(tx, user_id, kind).await?)
    }

    /// Finds the Coral User holding `directory_external_id` with exact bytes
    /// `value` inside `tx`.
    ///
    /// # Errors
    ///
    /// Returns a persistence or corrupt-data error.
    pub async fn find_by_directory_external_id_in_transaction(
        tx: &mut Transaction<'_>,
        value: &str,
    ) -> Result<Option<UserId>, Error> {
        user_identifiers::find(
            &mut *tx,
            UserIdentifier::new(UserIdentifierKind::DirectoryExternalId, value),
        )
        .await
    }

    /// Case-insensitively finds the Coral User holding `directory_user_name`
    /// matching `value` inside `tx`, returning both the `UserId` and the stored
    /// exact bytes.
    ///
    /// # Errors
    ///
    /// Returns a persistence or corrupt-data error.
    pub async fn find_by_directory_user_name_in_transaction(
        tx: &mut Transaction<'_>,
        value: &str,
    ) -> Result<Option<DirectoryUserNameMatch>, Error> {
        user_identifiers::find_directory_user_name(&mut *tx, value).await
    }

    /// Case-insensitively finds every Coral User holding a sign-in identifier
    /// of `kind` (`Subject`, including unlinked legacy `users.subject` rows,
    /// or `NameId`) matching `value` under Unicode `str::to_lowercase()`,
    /// returning each holder's `UserId` and stored exact bytes so Directory
    /// adoption can require one unambiguous byte-for-byte match (ADR 0049).
    /// Non-sign-in kinds (`DirectoryUserName`, `DirectoryExternalId`) return
    /// an empty list.
    ///
    /// # Errors
    ///
    /// Returns a persistence or corrupt-data error.
    pub async fn find_sign_in_identifier_candidates_in_transaction(
        tx: &mut Transaction<'_>,
        kind: UserIdentifierKind,
        value: &str,
    ) -> Result<Vec<SignInIdentifierMatch>, Error> {
        if !kind.is_sign_in_identifier() {
            return Ok(Vec::new());
        }
        let mut matches = user_identifiers::find_sign_in_candidates(tx, kind, value).await?;
        if kind == UserIdentifierKind::Subject {
            let legacy = repository::find_unlinked_subject_candidates(tx, value).await?;
            matches.extend(legacy);
        }
        matches.sort_by(|left, right| {
            left.user_id
                .as_str()
                .cmp(right.user_id.as_str())
                .then_with(|| left.value.cmp(&right.value))
        });
        matches.dedup();
        Ok(matches)
    }

    /// Whether `user_id` holds any Directory identifier (`directory_user_name`
    /// or `directory_external_id`) inside `tx`.
    ///
    /// # Errors
    ///
    /// Returns a persistence or corrupt-data error.
    pub async fn has_directory_identifier_in_transaction(
        tx: &mut Transaction<'_>,
        user_id: &UserId,
    ) -> Result<bool, Error> {
        user_identifiers::has_any_directory(&mut *tx, user_id).await
    }

    /// The Users among `users` holding any Directory identifier
    /// (`directory_user_name` or `directory_external_id`), read in one
    /// statement inside `tx`.
    ///
    /// # Errors
    ///
    /// Returns a persistence or corrupt-data error.
    pub async fn directory_identifier_holders_among_in_transaction(
        tx: &mut Transaction<'_>,
        users: &[&UserId],
    ) -> Result<std::collections::HashSet<UserId>, Error> {
        user_identifiers::directory_holders_among(tx, users).await
    }

    /// Creates a pre-provisioned User row with no upstream identifier yet.
    ///
    /// The caller must hold [`OrganizationModule::hold_profile_updates_in_transaction`].
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub async fn create_preprovisioned_user_in_transaction(
        tx: &mut Transaction<'_>,
        display_name: Option<&str>,
        occurred_at: UnixNanos,
    ) -> Result<UserId, Error> {
        let user_id = UserId::parse(&uuid::Uuid::new_v4().to_string())?;
        repository::insert_user_columns(tx, &user_id, None, None, display_name, occurred_at)
            .await?;
        Ok(user_id)
    }

    /// Creates a User row bound to `identity`.
    ///
    /// The caller must hold [`OrganizationModule::hold_profile_updates_in_transaction`].
    ///
    /// # Errors
    ///
    /// Returns a persistence or corrupt-data error.
    pub async fn create_upstream_user_in_transaction(
        tx: &mut Transaction<'_>,
        identity: UpstreamIdentity<'_>,
        display_name: Option<&str>,
        occurred_at: UnixNanos,
    ) -> Result<UserId, Error> {
        let candidate = UserId::parse(&uuid::Uuid::new_v4().to_string())?;
        let outcome =
            user_identifiers::link(tx, identity.identifier(), &candidate, occurred_at).await?;
        let holder = holder_after_link(outcome, &candidate)?;
        if holder != candidate {
            return Ok(holder);
        }
        let (issuer, subject) = identity.kept_columns().unzip();
        repository::insert_user_columns(tx, &candidate, issuer, subject, display_name, occurred_at)
            .await?;
        Ok(candidate)
    }

    /// Binds `identity` to an existing unjoined pre-provisioned User.
    ///
    /// The caller must hold [`OrganizationModule::hold_profile_updates_in_transaction`].
    ///
    /// # Errors
    ///
    /// Returns a persistence or corrupt-data error.
    pub async fn bind_upstream_identity_in_transaction(
        tx: &mut Transaction<'_>,
        user_id: &UserId,
        identity: UpstreamIdentity<'_>,
        display_name: Option<&str>,
        occurred_at: UnixNanos,
    ) -> Result<(), Error> {
        bind_unjoined_user(
            tx,
            user_id,
            identity.identifier(),
            identity.oidc_issuer(),
            display_name,
            occurred_at,
        )
        .await
    }

    /// Creates a User from the email that an Organization Owner gives, with
    /// no sign-in: a new User ID, an enabled Member, and a profile with the
    /// email, which Coral does not mark verified. The User holds no User
    /// Identifier and no Sign-in Credential. Every call creates a new User:
    /// the email of a removed User finds nobody.
    ///
    /// `admission` is what the deployment's sign-in allows, and `request`
    /// runs once.
    /// # Errors
    /// Returns the refusals of
    /// [`OrganizationModule::create_member_from_email_in_transaction`] as
    /// [`Error::Organization`], or a persistence failure. A refusal commits
    /// nothing.
    pub async fn create_from_email(
        &self,
        context: &ChangeContext,
        request: &RequestId,
        email: &str,
        admission: EmailAdmission,
    ) -> Result<ListedOrganizationMember, Error> {
        let user = UserId::parse(&uuid::Uuid::new_v4().to_string())?;
        let mut transaction = self.database.begin().await?;
        // The guard that every sign-in holds first is taken here, before any
        // read or write of a User.
        let (membership, profile) = OrganizationModule::create_member_from_email_in_transaction(
            &mut transaction,
            context,
            request,
            &user,
            email,
            admission,
        )
        .await?;
        // `last_login_at_unix_nanos` cannot be empty, so an unjoined User's row
        // holds the creation instant; whether the person has signed in is read
        // from their Sign-in Credential or User Identifier, never from there.
        repository::insert_user_columns(
            &mut transaction,
            &user,
            None,
            None,
            None,
            context.occurred_at(),
        )
        .await?;
        transaction.commit().await?;
        Ok(ListedOrganizationMember {
            membership,
            profile,
            has_sign_in_credential: false,
            has_user_identifier: false,
            is_directory_managed: false,
            is_last_enabled_owner: false,
        })
    }

    /// Inspects the requesting User's own current Organization Membership,
    /// safe profile, and capability facts in one read snapshot without reading
    /// the administration directory.
    ///
    /// # Errors
    ///
    /// Denies absent or disabled Membership with [`Error::Organization`], or
    /// returns a persistence or corrupt-data failure.
    pub async fn inspect_current_organization_membership(
        &self,
        actor: &AuthenticatedUser,
    ) -> Result<ListedOrganizationMember, Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        let (membership, profile) =
            OrganizationModule::inspect_current_membership_in_transaction(&mut tx, actor).await?;
        let member = hydrate_member_in_transaction(
            &mut tx,
            membership,
            profile,
            self.directory_provisioning,
        )
        .await?;
        tx.commit().await?;
        Ok(member)
    }

    /// Changes `user`'s email under current Organization Owner authority and
    /// `changes`, returning the updated Membership and hydrated capability
    /// facts from the same transaction.
    ///
    /// # Errors
    ///
    /// Returns the refusals of [`OrganizationModule::change_email`] as
    /// [`Error::Organization`], or a persistence or corrupt-data failure.
    pub async fn change_email(
        &self,
        context: &ChangeContext,
        user: &UserId,
        if_match: &IfMatch,
        email: &str,
        changes: EmailChanges,
    ) -> Result<ListedOrganizationMember, Error> {
        let organization = OrganizationModule::new(self.database.clone())
            .with_directory_provisioning(self.directory_provisioning);
        let mut tx = if changes == EmailChanges::Off {
            self.database.begin_read_snapshot().await?
        } else {
            self.database.begin().await?
        };
        let (membership, profile) = organization
            .change_email_in_transaction(&mut tx, context, user, if_match, email, changes)
            .await?;
        let member = hydrate_member_in_transaction(
            &mut tx,
            membership,
            profile,
            self.directory_provisioning,
        )
        .await?;
        tx.commit().await?;
        Ok(member)
    }

    /// Sets the requesting User's own profile name when `changes` allows it,
    /// returning their current Membership and hydrated capability facts from
    /// the same transaction.
    ///
    /// # Errors
    ///
    /// Returns the refusals of [`OrganizationModule::set_own_profile_name`] as
    /// [`Error::Organization`], or a persistence or corrupt-data failure.
    pub async fn set_own_profile_name(
        &self,
        actor: &AuthenticatedUser,
        display_name: &str,
        changes: ProfileNameChanges,
    ) -> Result<ListedOrganizationMember, Error> {
        let organization = OrganizationModule::new(self.database.clone())
            .with_directory_provisioning(self.directory_provisioning);
        let mut tx = if changes == ProfileNameChanges::Off {
            self.database.begin_read_snapshot().await?
        } else {
            self.database.begin().await?
        };
        let (membership, profile) = organization
            .set_own_profile_name_in_transaction(&mut tx, actor, display_name, changes)
            .await?;
        let member = hydrate_member_in_transaction(
            &mut tx,
            membership,
            profile,
            self.directory_provisioning,
        )
        .await?;
        tx.commit().await?;
        Ok(member)
    }

    /// Changes `user`'s Organization role at `if_match` under current
    /// Organization Owner authority, returning the updated Membership and
    /// hydrated capability facts from the same transaction.
    ///
    /// # Errors
    ///
    /// Returns the refusals of [`OrganizationModule::set_role`] as
    /// [`Error::Organization`], or a persistence or corrupt-data failure.
    pub async fn set_organization_membership_role(
        &self,
        context: &ChangeContext,
        user: &UserId,
        if_match: &IfMatch,
        role: OrganizationRole,
    ) -> Result<ListedOrganizationMember, Error> {
        let mut tx = self.database.begin().await?;
        let (membership, profile) =
            OrganizationModule::set_role_in_transaction(&mut tx, context, user, if_match, role)
                .await?;
        let member = hydrate_member_in_transaction(
            &mut tx,
            membership,
            profile,
            self.directory_provisioning,
        )
        .await?;
        tx.commit().await?;
        Ok(member)
    }

    /// Reads one forward page of current Organization Memberships, ordered by
    /// User in byte order, with their safe profiles, credential/identifier
    /// presence, Directory lock state, and sole-Owner state in one read
    /// snapshot.
    ///
    /// # Errors
    ///
    /// Rejects oversized page requests, denies absent, disabled, or non-Owner
    /// authority before reading the directory, or returns a persistence or
    /// corrupt-data failure.
    pub async fn list_organization_memberships(
        &self,
        actor: &AuthenticatedUser,
        request: &coral_db::PageRequest<UserId>,
    ) -> Result<coral_db::Page<ListedOrganizationMember, UserId>, Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        let page =
            OrganizationModule::list_memberships_page_in_transaction(&mut tx, actor, request)
                .await?;
        let items =
            hydrate_members_in_transaction(&mut tx, page.items, self.directory_provisioning)
                .await?;
        tx.commit().await?;
        Ok(coral_db::Page {
            items,
            next_after: page.next_after,
        })
    }

    /// Reads one sorted, filtered forward page of current Organization
    /// Memberships with safe profile evidence, credential/identifier flags,
    /// Directory lock state, and sole-Owner state in one Owner-authorized read
    /// snapshot.
    ///
    /// # Errors
    ///
    /// Rejects oversized page requests or mismatched cursors, denies absent,
    /// disabled, or non-Owner authority, or returns a persistence or
    /// corrupt-data failure.
    pub async fn list_organization_memberships_query(
        &self,
        actor: &AuthenticatedUser,
        invite_mode: coral_workspace::InviteMode,
        built_in_sign_in: bool,
        query: &coral_workspace::OrganizationMembershipQuery,
    ) -> Result<coral_db::Page<ListedOrganizationMember, coral_workspace::MemberCursor>, Error>
    {
        let mut tx = self.database.begin_read_snapshot().await?;
        OrganizationModule::require_owner_directory_page_in_transaction(
            &mut tx,
            actor,
            query.page.size,
        )
        .await?;
        let mut memberships = repository::list_organization_memberships_query(
            &mut tx,
            invite_mode,
            built_in_sign_in,
            query,
        )
        .await?;
        let size = usize::try_from(query.page.size.get()).unwrap_or(usize::MAX);
        let has_more = memberships.len() > size;
        memberships.truncate(size);
        let rows =
            OrganizationModule::hydrate_memberships_in_transaction(&mut tx, memberships).await?;
        let items =
            hydrate_members_in_transaction(&mut tx, rows, self.directory_provisioning).await?;
        tx.commit().await?;
        let unjoined = coral_workspace::OrganizationMemberState::unjoined(
            invite_mode,
            query.can_resend_invitation,
        );
        let next_after = items.last().filter(|_| has_more).map(|item| {
            let joined = match (built_in_sign_in, invite_mode) {
                (true, _) | (_, coral_workspace::InviteMode::CredentialLink) => {
                    item.has_sign_in_credential
                }
                (false, coral_workspace::InviteMode::IdentityProvider) => {
                    item.has_user_identifier || query.active_in_directory(&item.profile)
                }
                (false, coral_workspace::InviteMode::None) => item.has_user_identifier,
            };
            let state = coral_workspace::OrganizationMemberState::classify(
                !item.membership.enabled(),
                joined,
                unjoined,
            );
            coral_workspace::MemberCursor::for_organization_member(
                query.page.order,
                &item.profile,
                item.membership.role(),
                state,
            )
        });
        Ok(coral_db::Page { items, next_after })
    }

    /// Creates the first User as an Organization Owner with their email,
    /// display name, and Sign-in Credential in one transaction, when the
    /// Organization has no current Owner.
    ///
    /// When [`coral_workspace::DirectoryProvisioning::Configured`] is active on
    /// this directory and `email` matches an existing enabled Directory-managed
    /// Member with no Sign-in Credential and no upstream sign-in identifier,
    /// promotes that Member to Owner while keeping their Directory-managed
    /// profile untouched and sets their Sign-in Credential (ADR 0049).
    ///
    /// Checks whether a current Owner exists, validates the inputs, and hashes
    /// `password` off the Tokio runtime before opening a write transaction.
    /// Inside the transaction, holds the Organization administration guard so
    /// concurrent calls serialize on both SQLite and Postgres: one creates or
    /// promotes the Owner and every other is refused without writing anything.
    ///
    /// # Errors
    ///
    /// Returns [`FirstOwnerError::Organization`] wrapping
    /// [`coral_workspace::Error::OrganizationOwnerAlreadyExists`] once a
    /// current Owner exists, [`coral_workspace::Error::InvalidInput`] for an
    /// invalid email or display name,
    /// [`coral_workspace::Error::MemberTargetNotEnabled`] if a matching
    /// Directory-managed Member is disabled, or
    /// [`coral_workspace::Error::EmailHeld`] if a non-Directory Member (or a
    /// Member that already holds a Sign-in Credential or upstream sign-in
    /// identifier) holds the email;
    /// [`FirstOwnerError::Password`] for a password that breaks the password
    /// rules; [`FirstOwnerError::Hashing`] if password hashing fails; or a
    /// persistence/corrupt-data failure. A refusal commits nothing.
    pub async fn create_first_owner(
        &self,
        email: &str,
        name: &str,
        password: &str,
        occurred_at: UnixNanos,
        trace_id: TraceId,
    ) -> Result<OrganizationMembership, FirstOwnerError> {
        let claim_provisioning = if self.is_directory_provisioning_active() {
            coral_workspace::DirectoryProvisioning::Configured
        } else {
            coral_workspace::DirectoryProvisioning::Unconfigured
        };
        let organization = OrganizationModule::new(self.database.clone())
            .with_directory_provisioning(claim_provisioning);
        if organization.has_owner().await? {
            return Err(FirstOwnerError::Organization(
                coral_workspace::Error::OrganizationOwnerAlreadyExists,
            ));
        }
        let input = FirstOwnerClaimInput::parse(email, name, claim_provisioning)?;
        let password = NewPassword::parse(password)?;
        let hash = password.hash().await?;
        let user = UserId::parse(&uuid::Uuid::new_v4().to_string())?;
        let mut transaction = self.database.begin().await?;
        let membership = match organization
            .resolve_first_owner_claim_in_transaction(
                &mut transaction,
                &user,
                &input,
                occurred_at,
                trace_id.clone(),
            )
            .await?
        {
            FirstOwnerClaim::Created(membership) => {
                // `last_login_at_unix_nanos` cannot be empty, so the new User's
                // row holds the creation instant; the claim sets a password and
                // signs nobody in.
                repository::insert_user_columns(
                    &mut transaction,
                    &user,
                    None,
                    None,
                    input.name(),
                    occurred_at,
                )
                .await?;
                sign_in_credentials::set_in_transaction(
                    &mut transaction,
                    &user,
                    &hash,
                    occurred_at,
                )
                .await?;
                membership
            }
            FirstOwnerClaim::DirectoryMember(membership) => {
                let target = membership.user_id();
                if Self::has_upstream_identity_in_transaction(&mut transaction, target)
                    .await
                    .map_err(|error| match error {
                        Error::Database(db) => FirstOwnerError::Database(db),
                        Error::CorruptData(msg) => FirstOwnerError::CorruptData(msg),
                        Error::Organization(org) => FirstOwnerError::Organization(org),
                    })?
                    || sign_in_credentials::exists(&mut transaction, target).await?
                {
                    return Err(FirstOwnerError::Organization(
                        coral_workspace::Error::EmailHeld(target.clone()),
                    ));
                }
                let promoted = OrganizationModule::promote_first_owner_in_transaction(
                    &mut transaction,
                    &membership,
                    occurred_at,
                    trace_id,
                )
                .await?;
                sign_in_credentials::set_in_transaction(
                    &mut transaction,
                    promoted.user_id(),
                    &hash,
                    occurred_at,
                )
                .await?;
                promoted
            }
        };
        transaction.commit().await?;
        Ok(membership)
    }
}

/// Hydrates one Member's credential, sign-in identifier, Directory lock, and
/// sole-Owner facts inside the caller's transaction using the same hydration
/// rules as page reads.
async fn hydrate_member_in_transaction(
    tx: &mut Transaction<'_>,
    membership: OrganizationMembership,
    profile: coral_workspace::UserProfile,
    directory_provisioning: coral_workspace::DirectoryProvisioning,
) -> Result<ListedOrganizationMember, Error> {
    let mut items =
        hydrate_members_in_transaction(tx, vec![(membership, profile)], directory_provisioning)
            .await?;
    items
        .pop()
        .ok_or_else(|| Error::CorruptData("hydrated single membership vanished".into()))
}

/// Hydrates a page of Members' credential, sign-in identifier, Directory lock,
/// and sole-Owner facts in a constant number of SQL statements inside the
/// caller's read snapshot.
async fn hydrate_members_in_transaction(
    tx: &mut Transaction<'_>,
    rows: Vec<(OrganizationMembership, coral_workspace::UserProfile)>,
    directory_provisioning: coral_workspace::DirectoryProvisioning,
) -> Result<Vec<ListedOrganizationMember>, Error> {
    let users: Vec<&UserId> = rows
        .iter()
        .map(|(membership, _profile)| membership.user_id())
        .collect();
    let credentials = sign_in_credentials::holders_among(tx, &users).await?;
    let identifiers = repository::identifier_holders_among(tx, &users).await?;
    let directory_managed =
        if directory_provisioning == coral_workspace::DirectoryProvisioning::Configured {
            user_identifiers::directory_holders_among(tx, &users).await?
        } else {
            std::collections::HashSet::new()
        };
    let enabled_owner_count = if rows.is_empty() {
        0
    } else {
        OrganizationModule::enabled_owner_count_in_transaction(tx).await?
    };
    Ok(rows
        .into_iter()
        .map(|(membership, profile)| {
            let user_id = membership.user_id();
            let has_sign_in_credential = credentials.contains(user_id);
            let has_user_identifier = identifiers.contains(user_id);
            let is_directory_managed = directory_managed.contains(user_id);
            let is_last_enabled_owner = membership.role() == OrganizationRole::Owner
                && membership.enabled()
                && enabled_owner_count <= 1;
            ListedOrganizationMember {
                membership,
                profile,
                has_sign_in_credential,
                has_user_identifier,
                is_directory_managed,
                is_last_enabled_owner,
            }
        })
        .collect())
}

/// The User of a login, and whether this login joined or made it.
enum Located {
    Existing(UserId),
    Joined(UserId),
    Created(UserId),
    DirectoryJoinConflict(DirectoryJoinConflict),
    IssuerMismatch,
    DisabledWithoutJoin,
    UnjoinedSignInCredentialRemains,
    NotInvited,
}

async fn refuse_removed_under_invited_admission(
    transaction: &mut Transaction<'_>,
    user_id: &UserId,
) -> Result<Option<TransactionLogin>, Error> {
    match OrganizationModule::hold_membership_state_in_transaction(transaction, user_id).await? {
        coral_workspace::OrganizationMembershipState::Current(_) => Ok(None),
        coral_workspace::OrganizationMembershipState::Removed {
            upstream_disabled: true,
        } => Ok(Some(TransactionLogin::Disabled { joined_user: None })),
        coral_workspace::OrganizationMembershipState::Removed {
            upstream_disabled: false,
        }
        | coral_workspace::OrganizationMembershipState::Absent => {
            Ok(Some(TransactionLogin::NotInvited))
        }
    }
}

async fn match_directory_join(
    transaction: &mut Transaction<'_>,
    login: &UpstreamLogin<'_>,
    link_by: DirectoryIdentifierKind,
    admission: LoginAdmission,
    bootstrap_owner: bool,
    occurred_at: UnixNanos,
) -> Result<Option<Located>, Error> {
    let incoming = login.identifier.value();
    let candidate = match link_by {
        DirectoryIdentifierKind::UserName => {
            match user_identifiers::find_directory_user_name(&mut *transaction, incoming).await? {
                None => return Ok(None),
                Some(matched) if matched.value != incoming => {
                    return Ok(Some(Located::DirectoryJoinConflict(
                        DirectoryJoinConflict::UserNameCaseMismatch(matched.user_id),
                    )));
                }
                Some(matched) => matched.user_id,
            }
        }
        DirectoryIdentifierKind::ExternalId => {
            let candidates = user_identifiers::find_directory_external_id_candidates(
                &mut *transaction,
                incoming,
            )
            .await?;
            match candidates.as_slice() {
                [] => return Ok(None),
                [matched] if matched.value == incoming => matched.user_id.clone(),
                [matched] => {
                    return Ok(Some(Located::DirectoryJoinConflict(
                        DirectoryJoinConflict::ExternalIdCaseMismatch(matched.user_id.clone()),
                    )));
                }
                [_, _, ..] => {
                    return Ok(Some(Located::DirectoryJoinConflict(
                        DirectoryJoinConflict::AmbiguousExternalId,
                    )));
                }
            }
        }
    };

    if let Some(conflict) =
        check_directory_join_sign_in_conflict(transaction, &candidate, login).await?
    {
        return Ok(Some(conflict));
    }

    match OrganizationModule::hold_membership_state_in_transaction(transaction, &candidate).await? {
        coral_workspace::OrganizationMembershipState::Current(membership)
            if membership.upstream_disabled() =>
        {
            return Ok(Some(Located::DisabledWithoutJoin));
        }
        coral_workspace::OrganizationMembershipState::Removed {
            upstream_disabled: true,
        } => {
            return Ok(Some(Located::DisabledWithoutJoin));
        }
        coral_workspace::OrganizationMembershipState::Current(_) => {}
        coral_workspace::OrganizationMembershipState::Removed {
            upstream_disabled: false,
        }
        | coral_workspace::OrganizationMembershipState::Absent => {
            if admission != LoginAdmission::Open && !bootstrap_owner {
                return Ok(Some(Located::NotInvited));
            }
        }
    }

    bind_unjoined_user(
        transaction,
        &candidate,
        login.identifier,
        login.oidc_issuer,
        login.display_name,
        occurred_at,
    )
    .await?;
    sign_in_credentials::delete_raw_in_transaction(transaction, &candidate).await?;
    Ok(Some(Located::Joined(candidate)))
}

async fn check_directory_join_sign_in_conflict(
    transaction: &mut Transaction<'_>,
    candidate: &UserId,
    login: &UpstreamLogin<'_>,
) -> Result<Option<Located>, Error> {
    if user_identifiers::has_kind(&mut *transaction, candidate, login.identifier.kind()).await? {
        return Ok(Some(Located::DirectoryJoinConflict(
            DirectoryJoinConflict::ExistingSignInIdentifier(candidate.clone()),
        )));
    }
    match repository::upstream_subject(&mut *transaction, candidate).await? {
        repository::StoredUpstreamSubject::MissingRow => Err(Error::CorruptData(
            "a User Identifier names a User that the authentication directory lacks".to_string(),
        )),
        repository::StoredUpstreamSubject::Corrupt => Err(Error::CorruptData(
            "authentication directory row holds only one of issuer or subject".to_string(),
        )),
        repository::StoredUpstreamSubject::Present(stored) => {
            if let Some(incoming_issuer) = login.oidc_issuer {
                if stored.subject != login.identifier.value() {
                    return Ok(Some(Located::DirectoryJoinConflict(
                        DirectoryJoinConflict::ConflictingUpstreamSubject(candidate.clone()),
                    )));
                }
                if stored.issuer != incoming_issuer {
                    return Ok(Some(Located::IssuerMismatch));
                }
            }
            Ok(None)
        }
        repository::StoredUpstreamSubject::Absent => Ok(None),
    }
}

async fn provision_membership_and_profile(
    transaction: &mut Transaction<'_>,
    user_id: UserId,
    login: UpstreamLogin<'_>,
    occurred_at: UnixNanos,
    bootstrap_owner: bool,
    directory_provisioning: coral_workspace::DirectoryProvisioning,
    trace_id: TraceId,
) -> Result<(AuthenticatedUser, bool), Error> {
    let initial_role = if bootstrap_owner {
        OrganizationRole::Owner
    } else {
        OrganizationRole::Member
    };
    let membership = match OrganizationModule::provision_login_in_transaction(
        transaction,
        &ChangeContext::new(
            AuthenticatedUser::organization_member(user_id.clone(), initial_role),
            occurred_at,
            trace_id,
        ),
    )
    .await
    {
        Ok(membership) => membership,
        Err(coral_workspace::Error::PermissionDenied(
            coral_workspace::Denial::OrganizationMembershipRequired,
        )) => {
            return Ok((
                AuthenticatedUser::without_organization_membership(user_id),
                false,
            ));
        }
        Err(error) => return Err(Error::Organization(error)),
    };
    OrganizationModule::refresh_profile_for_provisioning_in_transaction(
        transaction,
        &user_id,
        login.profile,
        login.profile_observed_at,
        directory_provisioning,
    )
    .await?;
    let actor = AuthenticatedUser::organization_member(user_id, membership.role());
    Ok((actor, membership.enabled()))
}

enum FoundIdentifier {
    InStore(UserId),
    UnlinkedSubject(UserId),
}

async fn find_identifier_holder(
    transaction: &mut Transaction<'_>,
    identifier: UserIdentifier<'_>,
) -> Result<Option<FoundIdentifier>, Error> {
    if let Some(user_id) = user_identifiers::find(&mut *transaction, identifier).await? {
        return Ok(Some(FoundIdentifier::InStore(user_id)));
    }
    if identifier.kind() == UserIdentifierKind::Subject
        && let Some(user_id) =
            repository::find_unlinked_subject(transaction, identifier.value()).await?
    {
        return Ok(Some(FoundIdentifier::UnlinkedSubject(user_id)));
    }
    Ok(None)
}

/// Finds the User that holds `identifier` in the store, or links a User from
/// the release before this one whose Subject lives only in `users.subject`
/// while holding no sign-in identifier (`subject` or `name_id`) in the store
/// yet.
async fn find_or_link_identifier(
    transaction: &mut Transaction<'_>,
    identifier: UserIdentifier<'_>,
    occurred_at: UnixNanos,
) -> Result<Option<UserId>, Error> {
    match find_identifier_holder(transaction, identifier).await? {
        Some(FoundIdentifier::InStore(user_id)) => Ok(Some(user_id)),
        Some(FoundIdentifier::UnlinkedSubject(user_id)) => {
            let outcome =
                user_identifiers::link(transaction, identifier, &user_id, occurred_at).await?;
            holder_after_link(outcome, &user_id).map(Some)
        }
        None => Ok(None),
    }
}

async fn issuer_conflicts(
    transaction: &mut Transaction<'_>,
    user_id: &UserId,
    oidc_issuer: Option<&str>,
) -> Result<bool, Error> {
    let stored_issuer = repository::issuer(transaction, user_id).await?;
    Ok(matches!(
        (stored_issuer, oidc_issuer),
        (Some(stored), Some(issuer)) if stored != issuer
    ))
}

/// The User that the store names for an identifier after a link of it to
/// `user_id`. A User that held no identifier cannot hold another of the kind.
fn holder_after_link(outcome: LinkOutcome, user_id: &UserId) -> Result<UserId, Error> {
    match outcome {
        LinkOutcome::Linked | LinkOutcome::AlreadyLinked => Ok(user_id.clone()),
        LinkOutcome::HeldBy(holder) => Ok(holder),
        LinkOutcome::UserHoldsAnother => Err(Error::CorruptData(
            "the store refused a link for a User that held no identifier of its kind".to_string(),
        )),
    }
}

fn login_email_counts_as_verified(login: &UpstreamLogin<'_>, trust_provider_emails: bool) -> bool {
    match login.identifier.kind() {
        UserIdentifierKind::Subject => match login.profile.email_verified() {
            Some(true) => true,
            None => trust_provider_emails,
            Some(false) => false,
        },
        UserIdentifierKind::NameId => true,
        UserIdentifierKind::DirectoryUserName | UserIdentifierKind::DirectoryExternalId => false,
    }
}

#[derive(Clone, Copy)]
enum EmailMatchPolicy {
    UnjoinedOnly,
    NoUpstreamIdentity,
    OwnerDesignation,
}

async fn select_current_email_member(
    tx: &mut Transaction<'_>,
    email: &str,
    policy: EmailMatchPolicy,
) -> Result<EmailMemberLookup, Error> {
    let candidates = OrganizationModule::current_members_by_email_in_transaction(tx, email)
        .await?
        .into_iter()
        .map(|(id, verified)| (id, verified, false))
        .collect();
    select_unique_email_member(tx, candidates, policy).await
}

async fn hold_current_membership_if_present(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
) -> Result<bool, Error> {
    match OrganizationModule::hold_current_membership_in_transaction(tx, user_id).await {
        Ok(()) => Ok(true),
        Err(coral_workspace::Error::PermissionDenied(
            coral_workspace::Denial::NoOrganizationMembership,
        )) => Ok(false),
        Err(error) => Err(Error::Organization(error)),
    }
}

async fn select_unique_email_member(
    tx: &mut Transaction<'_>,
    candidates: Vec<(UserId, Option<bool>, bool)>,
    policy: EmailMatchPolicy,
) -> Result<EmailMemberLookup, Error> {
    let mut matched = None;
    for (candidate, verified, removed) in candidates {
        let has_upstream_identity =
            UserDirectory::has_upstream_identity_in_transaction(tx, &candidate).await?;
        let eligible = match policy {
            EmailMatchPolicy::UnjoinedOnly => {
                !removed
                    && !has_upstream_identity
                    && !user_identifiers::has_any(&mut *tx, &candidate).await?
                    && hold_current_membership_if_present(tx, &candidate).await?
                    && !sign_in_credentials::exists(&mut *tx, &candidate).await?
            }
            EmailMatchPolicy::NoUpstreamIdentity => !removed && !has_upstream_identity,
            EmailMatchPolicy::OwnerDesignation => {
                let trusted_email = verified == Some(true)
                    || user_identifiers::has_kind(&mut *tx, &candidate, UserIdentifierKind::NameId)
                        .await?;
                if removed {
                    has_upstream_identity && trusted_email
                } else {
                    !has_upstream_identity || trusted_email
                }
            }
        };
        if eligible {
            if matched.is_some() {
                return Ok(EmailMemberLookup::Ambiguous);
            }
            matched = Some(candidate);
        }
    }
    Ok(matched.map_or(EmailMemberLookup::NotFound, EmailMemberLookup::Found))
}

async fn bind_unjoined_user(
    transaction: &mut Transaction<'_>,
    user_id: &UserId,
    identifier: UserIdentifier<'_>,
    oidc_issuer: Option<&str>,
    display_name: Option<&str>,
    occurred_at: UnixNanos,
) -> Result<(), Error> {
    let outcome = user_identifiers::link(transaction, identifier, user_id, occurred_at).await?;
    let holder = holder_after_link(outcome, user_id)?;
    if &holder != user_id {
        return Err(Error::CorruptData(
            "upstream identifier already belongs to another User".to_string(),
        ));
    }
    let oidc_subject = oidc_issuer.map(|issuer| repository::UpstreamSubject {
        issuer,
        subject: identifier.value(),
    });
    repository::bind_unjoined_user_columns(transaction, user_id, oidc_subject, display_name)
        .await?;
    credential_links::delete_in_transaction(transaction, user_id).await?;
    Ok(())
}

#[cfg(test)]
mod create_from_email_tests;
#[cfg(test)]
mod directory_join_tests;
#[cfg(test)]
mod first_owner_tests;
#[cfg(test)]
mod join_on_sign_in_tests;
#[cfg(test)]
mod organization_memberships_tests;

#[cfg(test)]
pub(crate) mod tests {
    use super::{LoginProvisioning, UserDirectory, UserId, VerifiedLogin};
    use crate::user_identifiers::tests::{
        ISSUER, assert_holders, insert_user_as_the_release_before, name_id, subject,
    };
    use coral_test_support::TestDatabase;
    use sea_query::{Alias, Query};

    #[tokio::test]
    async fn trusted_profile_refresh_preserves_identity_and_rejects_stale_login_updates() {
        let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let directory = UserDirectory::new(fixture.database());
        let user = provisioned(
            directory
                .provision_login(
                    login("https://issuer.test", "ada", Some("not-a-profile-name"), 10)
                        .with_profile(coral_workspace::VerifiedUserProfile::new(
                            Some("Ada"),
                            Some("Ada@Example.test"),
                            Some(true),
                            None,
                        )),
                )
                .await
                .unwrap(),
        );
        let organization = coral_workspace::OrganizationModule::new(fixture.database());
        let actor = organization.resolve_user_authority(&user).await.unwrap();
        let workspaces = coral_workspace::WorkspaceModule::new(fixture.database());
        let context = coral_workspace::ChangeContext::new(
            actor.clone(),
            coral_db::UnixNanos::new(11),
            coral_workspace::TraceId::current_or_new(),
        );
        let workspace = workspaces
            .create(
                &context,
                coral_workspace::WorkspaceDisplayName::parse("Profiles").unwrap(),
            )
            .await
            .unwrap();
        let profile = workspaces
            .inspect_user_profile(&actor, workspace.id(), &user)
            .await
            .unwrap();
        assert_eq!(profile.name.as_deref(), Some("Ada"));
        assert_eq!(profile.email.as_deref(), Some("Ada@Example.test"));
        assert_eq!(
            provisioned(
                directory
                    .provision_login(
                        login("https://issuer.test", "ada", None, 30)
                            .with_profile(coral_workspace::VerifiedUserProfile::new(
                                Some("Stale"),
                                None,
                                None,
                                None
                            ))
                            .with_profile_observed_at(coral_db::UnixNanos::new(5))
                    )
                    .await
                    .unwrap()
            ),
            user
        );
        assert_eq!(
            workspaces
                .inspect_user_profile(&actor, workspace.id(), &user)
                .await
                .unwrap(),
            profile
        );
    }

    /// Email is profile data, never identity: a verified login that claims
    /// another User's address gets its own User and leaves the other intact.
    #[tokio::test]
    async fn a_colliding_verified_email_neither_overwrites_nor_transfers_identity() {
        use coral_workspace::{
            ChangeContext, OrganizationModule, TraceId, VerifiedUserProfile, WorkspaceDisplayName,
            WorkspaceModule, WorkspaceRole,
        };
        let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let directory = UserDirectory::new(fixture.database()).with_bootstrap_owner(
            super::UserIdentifier::new(super::UserIdentifierKind::Subject, "owner"),
        );
        let verified = |email| VerifiedUserProfile::new(None, Some(email), Some(true), None);
        let owner = provisioned(
            directory
                .provision_login(login("https://issuer.test", "owner", None, 1))
                .await
                .unwrap(),
        );
        let alice = provisioned(
            directory
                .provision_login(
                    login("https://issuer.test", "alice", None, 2)
                        .with_profile(verified("alice@example.test")),
                )
                .await
                .unwrap(),
        );
        let bob = provisioned(
            directory
                .provision_login(
                    login("https://issuer.test", "bob", None, 3)
                        .with_profile(verified("alice@example.test")),
                )
                .await
                .unwrap(),
        );
        assert_ne!(bob, alice);

        let organization = OrganizationModule::new(fixture.database());
        let owner = organization.resolve_user_authority(&owner).await.unwrap();
        let workspaces = WorkspaceModule::new(fixture.database());
        let context = ChangeContext::new(
            owner.clone(),
            coral_db::UnixNanos::new(10),
            TraceId::current_or_new(),
        );
        let workspace = workspaces
            .create(&context, WorkspaceDisplayName::parse("Collisions").unwrap())
            .await
            .unwrap();
        workspaces
            .set_membership(
                &context,
                workspace.id(),
                &organization.resolve_user_authority(&alice).await.unwrap(),
                WorkspaceRole::Member,
            )
            .await
            .unwrap();
        let profile = workspaces
            .inspect_user_profile(&owner, workspace.id(), &alice)
            .await
            .unwrap();
        assert_eq!(profile.user_id, alice);
        assert_eq!(profile.email.as_deref(), Some("alice@example.test"));
        assert_eq!(
            provisioned(
                directory
                    .provision_login(
                        login("https://issuer.test", "alice", None, 20)
                            .with_profile(verified("alice@example.test")),
                    )
                    .await
                    .unwrap()
            ),
            alice
        );
    }

    #[tokio::test]
    async fn verified_login_provisions_membership_and_cannot_undo_disablement() {
        let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let directory = UserDirectory::new(fixture.database()).with_bootstrap_owner(
            super::UserIdentifier::new(super::UserIdentifierKind::Subject, "owner"),
        );
        let owner_id = provisioned(
            directory
                .provision_login(login("https://issuer.test", "owner", None, 1))
                .await
                .unwrap(),
        );
        let member_id = provisioned(
            directory
                .provision_login(login("https://issuer.test", "member", None, 1))
                .await
                .unwrap(),
        );
        let organization = coral_workspace::OrganizationModule::new(fixture.database());
        let owner = organization
            .resolve_user_authority(&owner_id)
            .await
            .unwrap();
        assert_eq!(
            owner.organization_role(),
            Some(coral_workspace::OrganizationRole::Owner)
        );
        assert_eq!(
            organization
                .resolve_user_authority(&member_id)
                .await
                .unwrap()
                .organization_role(),
            Some(coral_workspace::OrganizationRole::Member)
        );
        coral_test_support::set_upstream_disabled(&fixture.database(), &member_id, true).await;
        assert_eq!(
            directory
                .provision_login(login("https://issuer.test", "member", None, 3))
                .await
                .unwrap(),
            LoginProvisioning::Disabled
        );
    }

    #[tokio::test]
    async fn login_provisioning_contract_holds_for_selected_database() {
        let fixture = TestDatabase::new(coral_db::migration_plan())
            .await
            .expect("create authentication test database");
        let directory = UserDirectory::new(fixture.database());

        let first = provisioned(
            directory
                .provision_login(login("https://issuer.test", "subject", Some("Ada"), 10))
                .await
                .expect("first login"),
        );
        let refreshed = provisioned(
            directory
                .provision_login(login(
                    "https://issuer.test",
                    "subject",
                    Some("Ada Lovelace"),
                    20,
                ))
                .await
                .expect("later login"),
        );
        let stale = provisioned(
            directory
                .provision_login(login(
                    "https://issuer.test",
                    "subject",
                    Some("Stale Name"),
                    5,
                ))
                .await
                .expect("out-of-order login"),
        );
        assert_eq!(refreshed, first);
        assert_eq!(stale, first);

        assert_eq!(
            directory
                .provision_login(login("https://other.test", "subject", None, 30))
                .await
                .expect("issuer mismatch is a domain result"),
            LoginProvisioning::IssuerMismatch,
        );
        assert_eq!(
            provisioned(
                directory
                    .provision_login(login("https://issuer.test", "subject", None, 40))
                    .await
                    .expect("original binding remains")
            ),
            first,
        );
    }

    /// Concurrent first logins of one person make one User, whose identifier
    /// the store holds, for each kind. Both kinds use one value on purpose:
    /// the `NameId` case finds no User of the Subject case.
    #[tokio::test]
    async fn concurrent_first_logins_converge_for_selected_database() {
        type Login = fn(Option<&'static str>, i64) -> VerifiedLogin<'static>;
        let fixture = TestDatabase::new(coral_db::migration_plan())
            .await
            .expect("create authentication test database");
        let directory = UserDirectory::new(fixture.database());
        let cases: [(&str, super::UserIdentifier<'static>, Login); 2] = [
            ("an OIDC Subject", subject("subject"), |name, at| {
                login(ISSUER, "subject", name, at)
            }),
            ("a NameID", name_id("subject"), |name, at| {
                name_id_login("subject", name, at)
            }),
        ];

        for (case, identifier, login) in cases {
            let (first, second, third) = tokio::join!(
                directory.provision_login(login(Some("A"), 10)),
                directory.provision_login(login(Some("B"), 20)),
                directory.provision_login(login(Some("C"), 30)),
            );

            let first = provisioned(first.expect("first concurrent login"));
            assert_eq!(
                provisioned(second.expect("second concurrent login")),
                first,
                "{case}"
            );
            assert_eq!(
                provisioned(third.expect("third concurrent login")),
                first,
                "{case}"
            );
            assert_holders(&fixture, &[(identifier, Some(&first))]).await;
        }
    }

    /// A User that the release before this one made during the upgrade holds
    /// its Subject in `users.subject` and no row in the store. Its sign-in
    /// finds it there, and the store gains the row. A sign-in under another
    /// issuer is refused and links nothing.
    #[tokio::test]
    async fn a_user_with_a_subject_in_its_column_and_no_row_is_found_and_linked() {
        let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let directory = UserDirectory::new(fixture.database());
        let dana = insert_user_as_the_release_before(&fixture, "dana").await;

        // Even if a Directory identifier was linked before the legacy Subject
        // migrated into `user_identifiers`, the legacy Subject fallback still
        // finds Dana rather than creating a duplicate User.
        let db = fixture.database();
        let mut tx = db.begin().await.unwrap();
        UserDirectory::set_directory_identifier_in_transaction(
            &mut tx,
            &dana,
            crate::DirectoryIdentifierKind::UserName,
            "dana@example.test",
            coral_db::UnixNanos::new(1),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();

        assert_eq!(
            directory
                .provision_login(login("https://other.test", "dana", None, 1))
                .await
                .unwrap(),
            LoginProvisioning::IssuerMismatch
        );
        assert_holders(&fixture, &[(subject("dana"), None)]).await;
        for at in [2, 3] {
            let user = directory.provision_login(login(ISSUER, "dana", None, at));
            assert_eq!(provisioned(user.await.unwrap()), dana);
            assert_holders(&fixture, &[(subject("dana"), Some(&dana))]).await;
        }
    }

    /// A sign-in by another kind than a Subject makes a User whose issuer and
    /// Subject in `users` are empty. The store finds it again, and a Subject of
    /// the same value names another person, whose row keeps both.
    #[tokio::test]
    async fn a_user_whose_two_columns_are_empty_is_found_through_the_store() {
        let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let directory = UserDirectory::new(fixture.database());
        let gil = provisioned(
            directory
                .provision_login(name_id_login("gil", None, 1))
                .await
                .unwrap(),
        );
        assert_eq!(columns(&fixture, &gil).await, (None, None));
        let again = directory.provision_login(name_id_login("gil", None, 2));
        assert_eq!(provisioned(again.await.unwrap()), gil);

        let subject_gil = directory.provision_login(login(ISSUER, "gil", None, 3));
        let subject_gil = provisioned(subject_gil.await.unwrap());
        assert_ne!(subject_gil, gil);
        assert_eq!(
            columns(&fixture, &subject_gil).await,
            (Some(ISSUER.to_owned()), Some("gil".to_owned()))
        );
        assert_holders(
            &fixture,
            &[
                (name_id("gil"), Some(&gil)),
                (subject("gil"), Some(&subject_gil)),
            ],
        )
        .await;
    }

    /// A disabled User whom the release before this one made is refused at
    /// each sign-in. The refused sign-in still links the Subject, as it records
    /// the login: the link names the person and grants nothing.
    #[tokio::test]
    async fn a_disabled_user_of_the_release_before_stays_refused() {
        use coral_test_support::provision_user;
        use coral_workspace::OrganizationRole;
        let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let directory =
            UserDirectory::new(fixture.database()).with_bootstrap_owner(subject("owner"));
        let erin = insert_user_as_the_release_before(&fixture, "erin").await;
        provision_user(fixture.database(), erin.as_str(), OrganizationRole::Member).await;
        coral_test_support::set_upstream_disabled(&fixture.database(), &erin, true).await;

        assert_holders(&fixture, &[(subject("erin"), None)]).await;
        for at in [3, 4] {
            assert_eq!(
                directory
                    .provision_login(login(ISSUER, "erin", None, at))
                    .await
                    .unwrap(),
                LoginProvisioning::Disabled
            );
            assert_holders(&fixture, &[(subject("erin"), Some(&erin))]).await;
        }
    }

    async fn authority_row(db: &coral_db::Database, user: &UserId) -> (i64, i64, i64) {
        use sea_query::ExprTrait as _;

        db.fetch_optional(
            Query::select()
                .columns(["revision", "upstream_disabled", "removed"].map(Alias::new))
                .from(Alias::new("organization_authority_records"))
                .and_where(sea_query::Expr::col(Alias::new("user_id")).eq(user.as_str()))
                .to_owned(),
        )
        .await
        .unwrap()
        .unwrap()
    }

    /// ADR 0049: a User whose Organization Membership is both removed
    /// (`removed = 1`) and suspended (`upstream_disabled = 1`) cannot return
    /// by signing in — `removed` stays `1`, revision and lifecycle events stay
    /// unchanged, and the login resolves as `Disabled` across OIDC Subject,
    /// `NameID`, and legacy `users.subject` rows.
    #[tokio::test]
    async fn a_removed_and_suspended_user_cannot_return_by_signing_in() {
        use coral_test_support::{change, provision_user};
        use coral_workspace::{IfMatch, OrganizationModule, OrganizationRole};

        type MakeLogin = fn(i64) -> VerifiedLogin<'static>;

        let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let db = fixture.database();
        let organization = OrganizationModule::new(db.clone());
        let directory = UserDirectory::new(db.clone()).with_bootstrap_owner(subject("owner"));
        let owner_id = provisioned(
            directory
                .provision_login(login(ISSUER, "owner", Some("Owner"), 1))
                .await
                .unwrap(),
        );
        let owner = organization
            .resolve_user_authority(&owner_id)
            .await
            .unwrap();

        let oidc_id = provisioned(
            directory
                .provision_login(login(ISSUER, "gone-oidc", Some("Oidc"), 2))
                .await
                .unwrap(),
        );
        let nid_id = provisioned(
            directory
                .provision_login(name_id_login("gone-nid", Some("Nid"), 3))
                .await
                .unwrap(),
        );
        let legacy_id = insert_user_as_the_release_before(&fixture, "gone-legacy").await;
        provision_user(db.clone(), legacy_id.as_str(), OrganizationRole::Member).await;

        for (idx, user_id) in [&oidc_id, &nid_id, &legacy_id].into_iter().enumerate() {
            coral_test_support::set_upstream_disabled(&db, user_id, true).await;
            remove_organization_member(
                db.clone(),
                &change(owner.clone(), 10 + i64::try_from(idx).unwrap(), 'a'),
                user_id,
                &IfMatch::any(),
            )
            .await;
            let (_rev, upstream_disabled, removed) = authority_row(&db, user_id).await;
            assert_eq!((upstream_disabled, removed), (1, 1));
        }

        let events_before = organization
            .list_lifecycle_events(&owner)
            .await
            .unwrap()
            .len();
        let cases: [(&str, &UserId, MakeLogin); 3] = [
            ("OIDC Subject", &oidc_id, |at| {
                login(ISSUER, "gone-oidc", Some("Return"), at)
            }),
            ("NameID", &nid_id, |at| {
                name_id_login("gone-nid", Some("Return"), at)
            }),
            ("legacy users.subject", &legacy_id, |at| {
                login(ISSUER, "gone-legacy", Some("Return"), at)
            }),
        ];

        for (case, user_id, make_login) in cases {
            let row_before = authority_row(&db, user_id).await;
            assert_eq!(
                directory.provision_login(make_login(50)).await.unwrap(),
                LoginProvisioning::Disabled,
                "{case}"
            );
            assert_eq!(
                directory.resolve_login(make_login(51)).await.unwrap(),
                super::LoginResolution::Completed(LoginProvisioning::Disabled),
                "{case}"
            );
            assert_eq!(authority_row(&db, user_id).await, row_before, "{case}");
            let members = directory
                .list_organization_memberships(&owner, &coral_test_support::page_request(None, 100))
                .await
                .unwrap()
                .items;
            assert!(members.iter().all(|m| m.membership.user_id() != user_id));
        }
        assert_eq!(
            organization
                .list_lifecycle_events(&owner)
                .await
                .unwrap()
                .len(),
            events_before
        );
        assert_holders(&fixture, &[(subject("gone-legacy"), Some(&legacy_id))]).await;

        coral_test_support::set_upstream_disabled(&db, &oidc_id, false).await;
        assert_eq!(
            directory
                .provision_login(login(ISSUER, "gone-oidc", Some("Returned"), 60))
                .await
                .unwrap(),
            LoginProvisioning::Provisioned(oidc_id.clone())
        );
        let (_rev, upstream_disabled, removed) = authority_row(&db, &oidc_id).await;
        assert_eq!((upstream_disabled, removed), (0, 0));
    }

    /// The first Owner is named by a kind and a value. An OIDC login is always
    /// verified under the configured issuer, so for every OIDC login this gives
    /// the answer that the match on the issuer and the Subject gave.
    #[tokio::test]
    async fn the_first_owner_is_the_login_with_the_configured_kind_and_value() {
        use coral_workspace::OrganizationRole::{Member, Owner};
        let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let cases = [
            (
                "the configured Subject",
                subject("o1"),
                login(ISSUER, "o1", None, 1),
                Owner,
            ),
            (
                "another Subject",
                subject("o2"),
                login(ISSUER, "m2", None, 1),
                Member,
            ),
            (
                "the Subject in another case",
                subject("o3"),
                login(ISSUER, "O3", None, 1),
                Member,
            ),
            (
                "the Subject's value as a NameID",
                subject("o4"),
                name_id_login("o4", None, 1),
                Member,
            ),
            (
                "the configured NameID",
                name_id("o5"),
                name_id_login("o5", None, 1),
                Owner,
            ),
            (
                "the NameID's value as a Subject",
                name_id("o6"),
                login(ISSUER, "o6", None, 1),
                Member,
            ),
        ];
        let organization = coral_workspace::OrganizationModule::new(fixture.database());
        for (case, owner, login, expected) in cases {
            let directory = UserDirectory::new(fixture.database()).with_bootstrap_owner(owner);
            let user = provisioned(directory.provision_login(login).await.unwrap());
            let role = organization
                .resolve_user_authority(&user)
                .await
                .unwrap()
                .organization_role();
            assert_eq!(role, Some(expected), "{case}");
        }
    }

    /// ADR 0045: a User who holds a Sign-in Credential never joins an
    /// upstream login on email alone, under either Subject or `NameID`; a User
    /// who holds neither an upstream identifier nor a Sign-in Credential joins
    /// on email and records `display_name` for both kinds.
    #[tokio::test]
    async fn a_user_holding_a_sign_in_credential_is_not_claimed_by_email_without_password_proof() {
        use crate::sign_in_credentials::{self, NewPassword, PasswordCheck};
        use coral_workspace::{OrganizationRole, VerifiedUserProfile};

        let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let db = fixture.database();
        let directory = UserDirectory::new(db.clone());
        let password = "correct horse battery";
        let hash = NewPassword::parse(password).unwrap().hash().await.unwrap();
        let credentialed = create_email_member(
            &fixture,
            "owner@example.test",
            OrganizationRole::Owner,
            Some(&hash),
        )
        .await;
        let unjoined_name_id = create_email_member(
            &fixture,
            "invited-nid@example.test",
            OrganizationRole::Member,
            None,
        )
        .await;

        let verified =
            |name, email| VerifiedUserProfile::new(Some(name), Some(email), Some(true), None);
        let oidc_claimant = provisioned(
            directory
                .provision_login(
                    login(ISSUER, "oidc-claimant", Some("OIDC"), 10)
                        .with_profile(verified("OIDC", "OWNER@example.test")),
                )
                .await
                .unwrap(),
        );
        let name_id_claimant = provisioned(
            directory
                .provision_login(
                    name_id_login("nid-claimant", Some("NID"), 11)
                        .with_profile(verified("NID", "owner@example.test")),
                )
                .await
                .unwrap(),
        );
        assert_ne!(oidc_claimant, credentialed);
        assert_ne!(name_id_claimant, credentialed);
        assert_ne!(oidc_claimant, name_id_claimant);
        assert_eq!(
            sign_in_credentials::check(&db, &credentialed, password)
                .await
                .unwrap(),
            PasswordCheck::Matches
        );
        assert_holders(
            &fixture,
            &[
                (subject("oidc-claimant"), Some(&oidc_claimant)),
                (name_id("nid-claimant"), Some(&name_id_claimant)),
            ],
        )
        .await;

        // An unjoined invitation with no Sign-in Credential still joins on
        // email, and binding a NameID updates `users.display_name` even when
        // the login timestamp precedes pre-provisioning.
        let joined = provisioned(
            directory
                .provision_login(
                    name_id_login("invited-nid-val", Some("Invited Display"), 50).with_profile(
                        VerifiedUserProfile::new(
                            Some("Invited"),
                            Some("invited-nid@example.test"),
                            None,
                            None,
                        ),
                    ),
                )
                .await
                .unwrap(),
        );
        assert_eq!(joined, unjoined_name_id);
        assert_eq!(
            user_row(&fixture, &unjoined_name_id).await,
            (None, None, Some("Invited Display".to_owned()))
        );

        // Even if a credentialed Member shares an email with an unjoined
        // invitation, `find_unjoined_member_by_email_in_transaction` finds the
        // sole unjoined invitation rather than reporting `Ambiguous`.
        let sole_unjoined = create_email_member(
            &fixture,
            "owner@example.test",
            OrganizationRole::Member,
            None,
        )
        .await;
        let mut tx = db.begin().await.unwrap();
        coral_workspace::OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
            .await
            .unwrap();
        assert_eq!(
            UserDirectory::find_unjoined_member_by_email_in_transaction(
                &mut tx,
                "owner@example.test"
            )
            .await
            .unwrap(),
            super::EmailMemberLookup::Found(sole_unjoined)
        );
        tx.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn find_member_without_upstream_identity_classifies_all_four_outcomes() {
        use crate::sign_in_credentials::NewPassword;
        use coral_workspace::{OrganizationModule, OrganizationRole, VerifiedUserProfile};

        let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let db = fixture.database();
        let directory = UserDirectory::new(db.clone());
        let hash = NewPassword::parse("correct horse battery")
            .unwrap()
            .hash()
            .await
            .unwrap();

        let unjoined = create_email_member(
            &fixture,
            "invited@example.test",
            OrganizationRole::Member,
            None,
        )
        .await;
        let credentialed = create_email_member(
            &fixture,
            "credentialed@example.test",
            OrganizationRole::Member,
            Some(&hash),
        )
        .await;
        let _joined = provisioned(
            directory
                .provision_login(
                    login(ISSUER, "joined-sub", Some("Joined"), 10).with_profile(
                        VerifiedUserProfile::new(
                            Some("Joined"),
                            Some("joined@example.test"),
                            Some(true),
                            None,
                        ),
                    ),
                )
                .await
                .unwrap(),
        );
        let _ambiguous_credentialed = create_email_member(
            &fixture,
            "shared@example.test",
            OrganizationRole::Member,
            Some(&hash),
        )
        .await;
        let _ambiguous_unjoined = create_email_member(
            &fixture,
            "shared@example.test",
            OrganizationRole::Member,
            None,
        )
        .await;

        let cases = [
            (
                "invited@example.test",
                super::UnboundEmailMember::UnjoinedInvitation(unjoined),
            ),
            (
                "CREDENTIALED@example.test",
                super::UnboundEmailMember::SignInCredential(credentialed),
            ),
            ("joined@example.test", super::UnboundEmailMember::NotFound),
            ("absent@example.test", super::UnboundEmailMember::NotFound),
            ("shared@example.test", super::UnboundEmailMember::Ambiguous),
        ];

        for (email, expected) in cases {
            let mut tx = db.begin().await.unwrap();
            OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
                .await
                .unwrap();
            assert_eq!(
                UserDirectory::find_member_without_upstream_identity_by_email_in_transaction(
                    &mut tx, email
                )
                .await
                .unwrap(),
                expected,
                "{email}"
            );
            tx.rollback().await.unwrap();
        }
    }

    #[tokio::test]
    async fn email_lookup_serializes_with_in_flight_sign_in_credential_set() {
        use crate::sign_in_credentials::{self, NewPassword};
        use coral_workspace::{OrganizationModule, OrganizationRole, VerifiedUserProfile};
        use std::sync::Arc;

        coral_test_support::database_only!(Postgres);

        let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let db = fixture.database();
        let hash = NewPassword::parse("correct horse battery")
            .unwrap()
            .hash()
            .await
            .unwrap();
        let at = coral_db::UnixNanos::new(200);

        // 1. Concurrent `provision_login` must wait for an in-flight
        // `sign_in_credentials::set_in_transaction` and must not claim the
        // User once the credential commits.
        let login_target = create_email_member(
            &fixture,
            "race-login@example.test",
            OrganizationRole::Member,
            None,
        )
        .await;
        let set_db = Arc::new(fixture.connect_peer().await.unwrap());
        let mut set_tx = set_db.begin().await.unwrap();
        sign_in_credentials::set_in_transaction(&mut set_tx, &login_target, &hash, at)
            .await
            .unwrap();

        let login_db = Arc::new(fixture.connect_peer().await.unwrap());
        let login_task = tokio::spawn(async move {
            UserDirectory::new(login_db)
                .provision_login(
                    login(ISSUER, "race-oidc-sub", Some("Race"), 201).with_profile(
                        VerifiedUserProfile::new(
                            Some("Race"),
                            Some("race-login@example.test"),
                            Some(true),
                            None,
                        ),
                    ),
                )
                .await
                .unwrap()
        });
        wait_for_membership_lock(
            &db,
            &|| login_task.is_finished(),
            "provision_login must wait on organization_authority_records before checking sign_in_credentials",
        )
        .await;
        set_tx.commit().await.unwrap();
        let provisioned_user = provisioned(login_task.await.unwrap());
        assert_ne!(provisioned_user, login_target);

        // 2. Concurrent `find_member_without_upstream_identity_by_email_in_transaction`
        // must wait for an in-flight `sign_in_credentials::set_in_transaction`
        // and classify the User as `SignInCredential`, not `UnjoinedInvitation`.
        let sync_target = create_email_member(
            &fixture,
            "race-sync@example.test",
            OrganizationRole::Member,
            None,
        )
        .await;
        let mut set_tx = set_db.begin().await.unwrap();
        sign_in_credentials::set_in_transaction(&mut set_tx, &sync_target, &hash, at)
            .await
            .unwrap();

        let sync_db = Arc::new(fixture.connect_peer().await.unwrap());
        let sync_task = tokio::spawn(async move {
            let mut tx = sync_db.begin().await.unwrap();
            OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
                .await
                .unwrap();
            let outcome =
                UserDirectory::find_member_without_upstream_identity_by_email_in_transaction(
                    &mut tx,
                    "race-sync@example.test",
                )
                .await
                .unwrap();
            tx.rollback().await.unwrap();
            outcome
        });
        wait_for_membership_lock(
            &db,
            &|| sync_task.is_finished(),
            "unbound email lookup must wait on organization_authority_records before checking sign_in_credentials",
        )
        .await;
        set_tx.commit().await.unwrap();
        assert_eq!(
            sync_task.await.unwrap(),
            super::UnboundEmailMember::SignInCredential(sync_target)
        );
    }

    /// A sign-in naming a Coral User ID admits a current enabled Member and
    /// records `last_login_at_unix_nanos` monotonically without altering stored
    /// profile, `display_name`, `user_identifiers`, or lifecycle events.
    #[tokio::test]
    async fn a_login_naming_a_coral_user_id_records_current_enabled_members() {
        use coral_test_support::change;
        use coral_workspace::{
            AuthenticatedUser, EmailAdmission, OrganizationModule, OrganizationRole, RequestId,
            TraceId, VerifiedUserProfile,
        };

        let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let db = fixture.database();
        let organization = OrganizationModule::new(db.clone());
        let directory = UserDirectory::new(db.clone())
            .with_bootstrap_owner(subject("owner"))
            .with_login_admission(super::LoginAdmission::Invited);

        let owner_profile = VerifiedUserProfile::new(
            Some("Ada Lovelace"),
            Some("ada@example.test"),
            Some(true),
            None,
        );
        let owner_login = login(ISSUER, "owner", Some("Ada"), 100).with_profile(owner_profile);
        let owner_id = provisioned(directory.provision_login(owner_login).await.unwrap());
        let owner = organization
            .resolve_user_authority(&owner_id)
            .await
            .unwrap();
        let invited = directory
            .create_from_email(
                &change(owner.clone(), 110, '1'),
                &RequestId::generate(),
                "grace@example.test",
                EmailAdmission::On,
            )
            .await
            .unwrap()
            .membership;

        let members_before = directory
            .list_organization_memberships(&owner, &coral_test_support::page_request(None, 100))
            .await
            .unwrap()
            .items;
        let events_before = organization
            .list_lifecycle_events(&owner)
            .await
            .unwrap()
            .len();

        for (target, expected_role) in [
            (&owner_id, OrganizationRole::Owner),
            (invited.user_id(), OrganizationRole::Member),
        ] {
            let expected_record = UserRecord {
                last_login_at_unix_nanos: coral_db::UnixNanos::new(200),
                ..user_record(&fixture, target).await
            };
            let mut tx = db.begin().await.unwrap();
            let tx_outcome = directory
                .provision_login_in_transaction(
                    &mut tx,
                    VerifiedLogin::user_id(target, coral_db::UnixNanos::new(200)),
                    TraceId::current_or_new(),
                )
                .await
                .unwrap();
            assert_eq!(
                tx_outcome,
                super::TransactionLogin::Provisioned {
                    actor: AuthenticatedUser::organization_member(target.clone(), expected_role),
                    bootstrap_owner: false,
                    joined: false,
                }
            );
            assert_eq!(
                tx_outcome.finish(tx).await.unwrap(),
                LoginProvisioning::Provisioned(target.clone())
            );
            assert_eq!(user_record(&fixture, target).await, expected_record);
            let stale = VerifiedLogin::user_id(target, coral_db::UnixNanos::new(150));
            assert_eq!(
                directory.provision_login(stale).await.unwrap(),
                LoginProvisioning::Provisioned(target.clone())
            );
            assert_eq!(user_record(&fixture, target).await, expected_record);
        }
        assert_holders(&fixture, &[(subject("owner"), Some(&owner_id))]).await;
        assert_eq!(
            directory
                .list_organization_memberships(
                    &owner,
                    &coral_test_support::page_request(None, 100),
                )
                .await
                .unwrap()
                .items,
            members_before
        );
        assert_eq!(
            organization
                .list_lifecycle_events(&owner)
                .await
                .unwrap()
                .len(),
            events_before
        );
    }

    async fn arrange_refused_coral_users(
        fixture: &TestDatabase,
    ) -> (coral_workspace::AuthenticatedUser, UserId, UserId) {
        use coral_test_support::change;
        use coral_workspace::{IfMatch, OrganizationModule, OrganizationRole};

        let db = fixture.database();
        let organization = OrganizationModule::new(db.clone());
        let owner_id =
            create_email_member(fixture, "owner@example.test", OrganizationRole::Owner, None).await;
        let owner = organization
            .resolve_user_authority(&owner_id)
            .await
            .unwrap();
        let member = |email| create_email_member(fixture, email, OrganizationRole::Member, None);
        let upstream_disabled = member("suspended@example.test").await;
        coral_test_support::set_upstream_disabled(&db, &upstream_disabled, true).await;
        let removed = member("removed@example.test").await;
        remove_organization_member(
            db,
            &change(owner.clone(), 116, '6'),
            &removed,
            &IfMatch::any(),
        )
        .await;
        (owner, upstream_disabled, removed)
    }

    /// A sign-in naming a Coral User ID refuses a disabled Member as
    /// `Disabled`, refuses a removed, unknown, or internal User ID as
    /// `NoOrganizationMembership` while writing nothing, and flags an enabled
    /// Membership missing its `users` row as `CorruptData`.
    #[tokio::test]
    async fn a_login_naming_a_coral_user_id_refuses_disabled_removed_or_unknown_users_without_writing()
     {
        use coral_test_support::provision_user;
        use coral_workspace::{OrganizationModule, OrganizationRole};

        let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let db = fixture.database();
        let organization = OrganizationModule::new(db.clone());
        let directory = UserDirectory::new(db.clone());
        let (owner, upstream_disabled, removed) = arrange_refused_coral_users(&fixture).await;

        let users_before = all_user_records(&fixture).await;
        let members_before = directory
            .list_organization_memberships(&owner, &coral_test_support::page_request(None, 100))
            .await
            .unwrap()
            .items;
        let events_before = organization
            .list_lifecycle_events(&owner)
            .await
            .unwrap()
            .len();
        let unknown = UserId::parse("00000000-0000-0000-0000-000000000099").unwrap();
        let internal = UserId::parse("coral:local").unwrap();
        for (case, target, expected) in [
            (
                "upstream disabled",
                &upstream_disabled,
                LoginProvisioning::Disabled,
            ),
            (
                "removed member",
                &removed,
                LoginProvisioning::NoOrganizationMembership,
            ),
            (
                "unknown User ID",
                &unknown,
                LoginProvisioning::NoOrganizationMembership,
            ),
            (
                "internal Coral actor",
                &internal,
                LoginProvisioning::NoOrganizationMembership,
            ),
        ] {
            assert_eq!(
                directory
                    .provision_login(VerifiedLogin::user_id(
                        target,
                        coral_db::UnixNanos::new(400)
                    ))
                    .await
                    .unwrap(),
                expected,
                "{case}"
            );
            assert_eq!(all_user_records(&fixture).await, users_before, "{case}");
            assert_eq!(
                directory
                    .list_organization_memberships(
                        &owner,
                        &coral_test_support::page_request(None, 100),
                    )
                    .await
                    .unwrap()
                    .items,
                members_before,
                "{case}"
            );
            assert_eq!(
                organization
                    .list_lifecycle_events(&owner)
                    .await
                    .unwrap()
                    .len(),
                events_before,
                "{case}"
            );
        }

        let orphan = provision_user(db, "orphan-without-users-row", OrganizationRole::Member).await;
        let err = directory
            .provision_login(VerifiedLogin::user_id(
                orphan.user_id(),
                coral_db::UnixNanos::new(500),
            ))
            .await
            .expect_err("missing users row is corrupt data");
        assert!(matches!(err, super::Error::CorruptData(_)), "{err:?}");
    }

    #[derive(Debug, PartialEq, Eq, sqlx::FromRow)]
    struct UserRecord {
        user_id: String,
        issuer: Option<String>,
        subject: Option<String>,
        display_name: Option<String>,
        last_login_at_unix_nanos: coral_db::UnixNanos,
    }

    async fn all_user_records(fixture: &TestDatabase) -> Vec<UserRecord> {
        fixture
            .database()
            .fetch_all(
                Query::select()
                    .columns([
                        Alias::new("user_id"),
                        Alias::new("issuer"),
                        Alias::new("subject"),
                        Alias::new("display_name"),
                        Alias::new("last_login_at_unix_nanos"),
                    ])
                    .from(Alias::new("users"))
                    .order_by(Alias::new("user_id"), sea_query::Order::Asc)
                    .to_owned(),
            )
            .await
            .unwrap()
    }

    async fn user_record(fixture: &TestDatabase, user_id: &UserId) -> UserRecord {
        all_user_records(fixture)
            .await
            .into_iter()
            .find(|record| record.user_id == user_id.as_str())
            .expect("the User has a users row")
    }

    async fn wait_for_membership_lock(
        db: &std::sync::Arc<coral_db::Database>,
        is_finished: &dyn Fn() -> bool,
        message: &str,
    ) {
        loop {
            assert!(!is_finished(), "{message}");
            let mut snapshot = db.begin_read_snapshot().await.unwrap();
            let [(waiting,)]: [(i64,); 1] = snapshot
                .fetch_all_sql(
                    "SELECT count(*) FROM pg_locks waiter \
                     JOIN pg_locks rel ON rel.pid = waiter.pid \
                     WHERE NOT waiter.granted \
                       AND rel.database = (SELECT oid FROM pg_database WHERE datname = current_database()) \
                       AND rel.relation = 'organization_authority_records'::regclass",
                    sea_query::Values(Vec::new()),
                )
                .await
                .unwrap()
                .try_into()
                .unwrap();
            snapshot.rollback().await.unwrap();
            if waiting > 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
    }

    pub(super) async fn create_email_member(
        fixture: &TestDatabase,
        email: &str,
        role: coral_workspace::OrganizationRole,
        hash: Option<&crate::sign_in_credentials::PasswordHash>,
    ) -> UserId {
        use coral_workspace::{
            AuthenticatedUser, ChangeContext, OrganizationModule, TraceId, VerifiedUserProfile,
        };
        let at = coral_db::UnixNanos::new(100);
        let db = fixture.database();
        let mut tx = db.begin().await.unwrap();
        OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
            .await
            .unwrap();
        let user_id = UserDirectory::create_preprovisioned_user_in_transaction(&mut tx, None, at)
            .await
            .unwrap();
        OrganizationModule::provision_login_in_transaction(
            &mut tx,
            &ChangeContext::new(
                AuthenticatedUser::organization_member(user_id.clone(), role),
                at,
                TraceId::current_or_new(),
            ),
        )
        .await
        .unwrap();
        OrganizationModule::refresh_profile_in_transaction(
            &mut tx,
            &user_id,
            VerifiedUserProfile::new(None, Some(email), None, None),
            at,
        )
        .await
        .unwrap();
        if let Some(hash) = hash {
            crate::sign_in_credentials::set_in_transaction(&mut tx, &user_id, hash, at)
                .await
                .unwrap();
        }
        tx.commit().await.unwrap();
        user_id
    }

    /// The issuer, Subject, and `display_name` that the User's `users` row keeps.
    async fn user_row(
        fixture: &TestDatabase,
        user_id: &UserId,
    ) -> (Option<String>, Option<String>, Option<String>) {
        let record = user_record(fixture, user_id).await;
        (record.issuer, record.subject, record.display_name)
    }

    async fn columns(fixture: &TestDatabase, user_id: &UserId) -> (Option<String>, Option<String>) {
        let (issuer, subject, _) = user_row(fixture, user_id).await;
        (issuer, subject)
    }

    const fn name_id_login<'a>(
        value: &'a str,
        display_name: Option<&'a str>,
        occurred_at_unix_nanos: i64,
    ) -> VerifiedLogin<'a> {
        VerifiedLogin::name_id(
            value,
            display_name,
            coral_db::UnixNanos::new(occurred_at_unix_nanos),
        )
    }

    const fn login<'a>(
        issuer: &'a str,
        subject: &'a str,
        display_name: Option<&'a str>,
        occurred_at_unix_nanos: i64,
    ) -> VerifiedLogin<'a> {
        VerifiedLogin::oidc(
            issuer,
            subject,
            display_name,
            coral_db::UnixNanos::new(occurred_at_unix_nanos),
        )
    }

    pub(crate) async fn provision_oidc(
        database: std::sync::Arc<coral_db::Database>,
        issuer: &str,
        subject: &str,
        occurred_at_unix_nanos: i64,
    ) -> super::UserId {
        provisioned(
            UserDirectory::new(database)
                .provision_login(login(issuer, subject, None, occurred_at_unix_nanos))
                .await
                .unwrap(),
        )
    }

    pub(crate) fn provisioned(outcome: LoginProvisioning) -> super::UserId {
        match outcome {
            LoginProvisioning::Provisioned(user_id) => user_id,
            LoginProvisioning::IssuerMismatch
            | LoginProvisioning::DirectoryJoinConflict(_)
            | LoginProvisioning::Disabled
            | LoginProvisioning::NotInvited
            | LoginProvisioning::NoOrganizationMembership => {
                panic!("expected provisioned login")
            }
        }
    }

    pub(crate) async fn remove_organization_member(
        database: std::sync::Arc<coral_db::Database>,
        removal: &coral_workspace::ChangeContext,
        user: &super::UserId,
        if_match: &coral_workspace::IfMatch,
    ) {
        let workspaces = coral_workspace::WorkspaceModule::new(database.clone());
        let mut tx = database.begin().await.unwrap();
        let prepared = workspaces
            .prepare_access_removal_in_transaction(
                &mut tx,
                removal,
                coral_workspace::AccessRemovalTarget::OrganizationMember {
                    user,
                    if_match,
                    transfer_to: None,
                },
            )
            .await
            .unwrap();
        workspaces
            .apply_access_removal_in_transaction(&mut tx, removal, prepared)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
}
