//! Creating the first Organization Owner, creating a Member from an email, and
//! changing a User's email.
//!
//! The email is what an Owner wrote (or the first Owner wrote at claim): Coral
//! does not check that the person holds it, so it never marks it verified. No
//! two current members, enabled or disabled, hold one email, compared with
//! spaces trimmed and ASCII case ignored. Every operation here holds the
//! Organization administration guard before it compares, as every sign-in does
//! before it writes a profile, so two of them cannot race.
//!
//! The caller says what the deployment's sign-in allows. This module reads no
//! configuration.

use coral_db::{Transaction, UnixNanos};

use super::{
    DirectoryProvisioning, OrganizationLifecycleAction, OrganizationMembership, OrganizationModule,
    absent_target, hold_target, next_version, read_membership, repository, require_owner,
};
use crate::profile::{ProfileName, parse_email};
use crate::{
    AuthenticatedUser, ChangeContext, Error, IfMatch, OrganizationRole, RequestId, TraceId, UserId,
};

/// How an Organization Owner invites people in this deployment.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum InviteMode {
    /// Sign-in admits people without an invitation, or sign-in is off.
    #[default]
    None,
    /// Built-in Sign-in: an invite issues a one-time Credential Link.
    CredentialLink,
    /// Identity-provider invitations: an invite creates the User by email so
    /// their first verified sign-in joins it.
    IdentityProvider,
}

impl InviteMode {
    /// Whether an Organization Owner may change a Member's email: only with
    /// Built-in Sign-in.
    #[must_use]
    pub const fn can_change_email(self) -> bool {
        matches!(self, Self::CredentialLink)
    }

    /// The [`EmailChanges`] policy for this invitation mode.
    #[must_use]
    pub const fn email_changes(self) -> EmailChanges {
        match self {
            Self::CredentialLink => EmailChanges::On,
            Self::None | Self::IdentityProvider => EmailChanges::Off,
        }
    }

    /// The [`ProfileNameChanges`] policy for this invitation mode.
    #[must_use]
    pub const fn profile_name_changes(self) -> ProfileNameChanges {
        match self {
            Self::CredentialLink => ProfileNameChanges::On,
            Self::None | Self::IdentityProvider => ProfileNameChanges::Off,
        }
    }
}

/// Whether the deployment lets an Organization Owner create a Member from an
/// email before any sign-in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EmailAdmission {
    /// An Owner may create a Member from an email.
    On,
    /// Creating a Member from an email is refused: [`Error::EmailAdmissionOff`].
    Off,
}

/// Whether the deployment lets an Organization Owner change a User's email:
/// only with Built-in Sign-in, since an identity provider owns the email
/// otherwise.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EmailChanges {
    /// An Owner may change an email.
    On,
    /// No one may change one: [`Error::EmailChangesOff`].
    Off,
}

impl EmailChanges {
    /// Selects whether email changes are enabled from whether the deployment
    /// uses Built-in Sign-in.
    #[must_use]
    pub const fn for_built_in_sign_in(built_in_sign_in: bool) -> Self {
        if built_in_sign_in {
            Self::On
        } else {
            Self::Off
        }
    }
}

/// Validated email and optional display name for claiming the first
/// Organization Owner. Intentionally not `Debug` so raw profile input stays
/// out of debug logs.
pub struct FirstOwnerClaimInput<'a> {
    email: OwnerEmail<'a>,
    name: Option<ProfileName>,
}

impl<'a> FirstOwnerClaimInput<'a> {
    /// Trims and validates `email` and `name` for `directory_provisioning`.
    ///
    /// When `directory_provisioning` is [`DirectoryProvisioning::Unconfigured`],
    /// `name` is required. When [`DirectoryProvisioning::Configured`], a blank
    /// `name` is permitted so an existing Directory-managed Member can be
    /// promoted without supplying a display name; any non-blank `name` is still
    /// validated with [`ProfileName::parse`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidInput`] for an invalid email, a missing name
    /// when unconfigured, or a non-blank name that [`ProfileName::parse`]
    /// refuses.
    pub fn parse(
        email: &'a str,
        name: &str,
        directory_provisioning: DirectoryProvisioning,
    ) -> Result<Self, Error> {
        let email = OwnerEmail::parse(email)?;
        let name = if directory_provisioning == DirectoryProvisioning::Configured
            && name.trim().is_empty()
        {
            None
        } else {
            Some(ProfileName::parse(name)?)
        };
        Ok(Self { email, name })
    }

    /// The validated, trimmed display name, when supplied.
    #[must_use]
    pub fn name(&self) -> Option<&str> {
        self.name.as_ref().map(ProfileName::as_str)
    }
}

/// Single-use proof from
/// [`OrganizationModule::resolve_first_owner_claim_in_transaction`] that the
/// Organization had no current Owner, the administration guard was held, and
/// this Directory-managed Membership was exclusively held in the active
/// transaction. Cannot be constructed or cloned outside `coral-workspace`.
#[derive(Debug, PartialEq, Eq)]
pub struct PendingFirstOwnerPromotion {
    membership: OrganizationMembership,
}

impl PendingFirstOwnerPromotion {
    /// The Directory-managed User whose Membership will be promoted.
    #[must_use]
    pub const fn user_id(&self) -> &UserId {
        self.membership.user_id()
    }
}

/// Resolution of a first-owner claim before promoting a Directory-managed
/// Member.
#[derive(Debug, PartialEq, Eq)]
pub enum FirstOwnerClaim {
    /// Created a new Owner Membership and profile for the supplied User ID.
    Created(OrganizationMembership),
    /// Found and exclusively held a single existing Directory-managed Member
    /// matching the email. The caller verifies auth-layer eligibility (no
    /// existing Sign-in Credential or upstream sign-in identifier) before
    /// passing this proof to
    /// [`OrganizationModule::promote_first_owner_in_transaction`].
    DirectoryMember(PendingFirstOwnerPromotion),
}

/// Validated email and display name for the first Organization Owner.
/// Intentionally not `Debug` so raw profile input stays out of debug logs.
pub struct FirstOwnerProfile<'a> {
    email: OwnerEmail<'a>,
    name: ProfileName,
}

impl<'a> FirstOwnerProfile<'a> {
    /// Trims and validates `email` and `name`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidInput`] for an invalid email or a name that
    /// [`ProfileName::parse`] refuses.
    pub fn parse(email: &'a str, name: &str) -> Result<Self, Error> {
        let email = OwnerEmail::parse(email)?;
        let name = ProfileName::parse(name)?;
        Ok(Self { email, name })
    }

    /// The trimmed display name, as written.
    #[must_use]
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    pub(crate) const fn email(&self) -> &'a str {
        self.email.text
    }

    pub(crate) fn email_key(&self) -> &str {
        &self.email.key
    }
}

/// Whether the deployment lets a signed-in User change their own profile name:
/// only with Built-in Sign-in, since an identity provider owns the name
/// otherwise.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProfileNameChanges {
    /// A current enabled Member may change their own profile name.
    On,
    /// No one may change their own profile name: [`Error::ProfileNameChangesOff`].
    Off,
}

impl ProfileNameChanges {
    /// Selects whether self-service profile name changes are enabled from
    /// whether the deployment uses Built-in Sign-in.
    #[must_use]
    pub const fn for_built_in_sign_in(built_in_sign_in: bool) -> Self {
        if built_in_sign_in {
            Self::On
        } else {
            Self::Off
        }
    }
}

impl OrganizationModule {
    /// Checks in the caller's read snapshot that `actor` may invite `email`
    /// under `request` and `admission`, returning the trimmed email without
    /// writing or holding rows.
    ///
    /// # Errors
    /// Denies a caller who is not a current enabled Owner, refuses with
    /// [`Error::EmailAdmissionOff`], [`Error::InvalidInput`],
    /// [`Error::RequestAlreadyApplied`], and [`Error::EmailHeld`]; never writes
    /// or commits.
    pub async fn precheck_create_member_from_email_in_transaction(
        tx: &mut Transaction<'_>,
        actor: &crate::AuthenticatedUser,
        request: &RequestId,
        email: &str,
        admission: EmailAdmission,
    ) -> Result<String, Error> {
        let email = validate_new_member_email(tx, actor, email, admission).await?;
        crate::management::ensure_request_unclaimed(tx, actor.user_id(), request).await?;
        refuse_held(tx, &email, None).await?;
        Ok(email.text.to_owned())
    }

    /// Checks in the caller's read snapshot that `actor` is an enabled Owner,
    /// `request` has not been claimed, and `target` is an enabled current
    /// Member, returning `target`'s stored email without writing or holding rows.
    ///
    /// # Errors
    /// Denies a caller who is not a current enabled Owner, refuses with
    /// [`Error::RequestAlreadyApplied`], [`Error::OrganizationMembershipNotFound`],
    /// and [`Error::MemberTargetNotEnabled`]; never writes or commits.
    pub async fn precheck_invitation_resend_in_transaction(
        tx: &mut Transaction<'_>,
        actor: &crate::AuthenticatedUser,
        request: &RequestId,
        target: &UserId,
    ) -> Result<Option<String>, Error> {
        require_owner(tx, actor).await?;
        crate::management::ensure_request_unclaimed(tx, actor.user_id(), request).await?;
        let membership = read_membership(tx, target).await.map_err(absent_target)?;
        if !membership.enabled() {
            return Err(Error::MemberTargetNotEnabled);
        }
        crate::profile::stored_email(tx, target).await
    }

    /// Claims `request` for `actor` inside an existing transaction that already
    /// holds the Organization administration guard and verified Owner authority.
    ///
    /// # Errors
    /// Refuses with [`Error::RequestAlreadyApplied`] or returns a persistence
    /// error; never commits independently.
    pub async fn claim_owner_request_in_transaction(
        tx: &mut Transaction<'_>,
        actor: &crate::AuthenticatedUser,
        request: &RequestId,
    ) -> Result<(), Error> {
        crate::management::claim_request(tx, actor.user_id(), request).await
    }

    /// Claims `request` for an enabled Organization Owner so the external
    /// action it names runs once.
    ///
    /// # Errors
    /// Denies a caller who is not a current enabled Owner, refuses with
    /// [`Error::RequestAlreadyApplied`], or returns a persistence error.
    pub async fn claim_owner_request(
        &self,
        actor: &crate::AuthenticatedUser,
        request: &RequestId,
    ) -> Result<(), Error> {
        let mut tx = self.database.begin().await?;
        repository::hold_administration(&mut tx).await?;
        require_owner(&mut tx, actor).await?;
        Self::claim_owner_request_in_transaction(&mut tx, actor, request).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Resolves a first-owner claim inside `tx` while the Organization has no
    /// current Owner. Holds the Organization administration guard first so
    /// concurrent claims serialize cleanly on SQLite and Postgres.
    ///
    /// - When no current Member holds `input`'s email, validates that `input`
    ///   carries a display name and creates a new Owner Membership and profile
    ///   under `new_user`, returning [`FirstOwnerClaim::Created`].
    /// - When [`DirectoryProvisioning::Configured`] is active on this Module
    ///   and exactly one current Member holds `input`'s email and is
    ///   Directory-managed, exclusively holds that Membership row and returns
    ///   [`FirstOwnerClaim::DirectoryMember`] without promoting yet so the
    ///   caller can verify auth-layer eligibility before calling
    ///   [`Self::promote_first_owner_in_transaction`].
    ///
    /// # Errors
    ///
    /// Refuses with [`Error::OrganizationOwnerAlreadyExists`] once any current
    /// Owner exists (enabled or disabled), [`Error::InvalidInput`] when no
    /// Member holds the email and `input` has no display name,
    /// [`Error::EmailHeld`] if a non-Directory Member (or any Member when
    /// unconfigured, or multiple Members) already holds the email, or a
    /// persistence/corrupt-data failure; never commits independently.
    pub async fn resolve_first_owner_claim_in_transaction(
        &self,
        tx: &mut Transaction<'_>,
        new_user: &UserId,
        input: &FirstOwnerClaimInput<'_>,
        occurred_at: UnixNanos,
        trace_id: TraceId,
    ) -> Result<FirstOwnerClaim, Error> {
        repository::hold_administration(tx).await?;
        if repository::has_current_owner(tx).await? {
            return Err(Error::OrganizationOwnerAlreadyExists);
        }
        let holders = crate::profile::current_holders(tx, &input.email.key).await?;
        match holders.as_slice() {
            [] => {
                let Some(parsed_name) = input.name.clone() else {
                    return Err(ProfileName::parse("")
                        .err()
                        .unwrap_or_else(|| Error::InvalidInput("name must be non-empty".into())));
                };
                let profile = FirstOwnerProfile {
                    email: OwnerEmail {
                        text: input.email.text,
                        key: input.email.key.clone(),
                    },
                    name: parsed_name,
                };
                insert_first_owner_membership_and_profile(
                    tx,
                    new_user,
                    &profile,
                    occurred_at,
                    trace_id,
                )
                .await
                .map(FirstOwnerClaim::Created)
            }
            [existing_user] => {
                if !self
                    .is_directory_managed_in_transaction(tx, existing_user)
                    .await?
                {
                    return Err(Error::EmailHeld(existing_user.clone()));
                }
                let membership = repository::hold_membership(tx, existing_user)
                    .await?
                    .ok_or_else(|| {
                        Error::CorruptData(
                            "current email holder has no Organization Membership".into(),
                        )
                    })?;
                Ok(FirstOwnerClaim::DirectoryMember(
                    PendingFirstOwnerPromotion { membership },
                ))
            }
            [first, ..] => Err(Error::EmailHeld(first.clone())),
        }
    }

    /// Promotes an enabled Directory-managed Member previously held by
    /// [`Self::resolve_first_owner_claim_in_transaction`] into the first
    /// Organization Owner inside the same transaction, leaving their
    /// Directory-managed profile untouched (ADR 0045, ADR 0049).
    ///
    /// Consumes the single-use [`PendingFirstOwnerPromotion`] proof and
    /// re-verifies that no current Owner exists in `tx` before updating the
    /// Membership.
    ///
    /// # Errors
    ///
    /// Refuses with [`Error::OrganizationOwnerAlreadyExists`] if an Owner
    /// already exists in `tx`, refuses a disabled Member with
    /// [`Error::MemberTargetNotEnabled`], or returns persistence/corrupt-data
    /// failures; never commits independently.
    pub async fn promote_first_owner_in_transaction(
        tx: &mut Transaction<'_>,
        pending: PendingFirstOwnerPromotion,
        occurred_at: UnixNanos,
        trace_id: TraceId,
    ) -> Result<OrganizationMembership, Error> {
        if repository::has_current_owner(tx).await? {
            return Err(Error::OrganizationOwnerAlreadyExists);
        }
        let membership = pending.membership;
        if !membership.enabled() {
            return Err(Error::MemberTargetNotEnabled);
        }
        let user_id = membership.user_id();
        let version = next_version(membership.version)?;
        repository::update_membership(tx, user_id, OrganizationRole::Owner, version.get()).await?;
        let context = ChangeContext::new(
            AuthenticatedUser::organization_member(user_id.clone(), OrganizationRole::Owner),
            occurred_at,
            trace_id,
        );
        repository::record_event(
            tx,
            &context,
            user_id,
            &OrganizationLifecycleAction::RoleUpdated,
        )
        .await?;
        read_membership(tx, user_id).await
    }

    /// Makes `user` an enabled Member whose profile holds `email`, for an
    /// Organization Owner admitting a person by email with no sign-in,
    /// returning the created Membership and safe profile from the same
    /// transaction. The User holds no identifier and no Sign-in Credential.
    /// `user` is a new User ID that the caller made; the caller writes the
    /// rest of the User in the same transaction.
    ///
    /// `request` runs once: a second call with it is refused.
    /// # Errors
    /// Denies a caller who is not a current enabled Owner, refuses with
    /// [`Error::EmailAdmissionOff`], [`Error::InvalidInput`] for a text that is
    /// not an email, [`Error::RequestAlreadyApplied`], and
    /// [`Error::EmailHeld`]; never commits independently.
    pub async fn create_member_from_email_in_transaction(
        tx: &mut Transaction<'_>,
        context: &ChangeContext,
        request: &RequestId,
        user: &UserId,
        email: &str,
        admission: EmailAdmission,
    ) -> Result<(OrganizationMembership, crate::UserProfile), Error> {
        repository::hold_administration(tx).await?;
        let email = validate_new_member_email(tx, context.actor(), email, admission).await?;
        crate::management::claim_request(tx, context.actor().user_id(), request).await?;
        refuse_held(tx, &email, None).await?;
        if !repository::insert_membership_if_absent(tx, user, OrganizationRole::Member).await? {
            return Err(Error::CorruptData(
                "a new User already has an Organization Membership".into(),
            ));
        }
        repository::record_event(tx, context, user, &OrganizationLifecycleAction::Created).await?;
        crate::profile::write_owner_email(tx, user, email.text, email.key).await?;
        let membership = read_membership(tx, user).await?;
        let profile = crate::profile::read_profile(tx, user).await?;
        Ok((membership, profile))
    }

    /// Changes the email of the User whose Organization Membership, enabled
    /// or disabled, the caller read at `if_match`, under current Organization
    /// Owner authority, returning the updated Membership and safe profile from
    /// the same transaction. The change raises that Membership's version. The
    /// email the User already holds, spelled the same, changes nothing.
    /// # Errors
    /// Denies a caller who is not a current enabled Owner, refuses with
    /// [`Error::EmailChangesOff`], [`Error::InvalidInput`],
    /// [`Error::OrganizationMembershipNotFound`],
    /// [`Error::OrganizationAuthorityConflict`],
    /// [`Error::ProfileManagedByDirectory`], and [`Error::EmailHeld`].
    pub async fn change_email(
        &self,
        context: &ChangeContext,
        user: &UserId,
        if_match: &IfMatch,
        email: &str,
        changes: EmailChanges,
    ) -> Result<(OrganizationMembership, crate::UserProfile), Error> {
        let mut tx = if changes == EmailChanges::Off {
            self.database.begin_read_snapshot().await?
        } else {
            self.database.begin().await?
        };
        let updated = self
            .change_email_in_transaction(&mut tx, context, user, if_match, email, changes)
            .await?;
        tx.commit().await?;
        Ok(updated)
    }

    /// Changes `user`'s email inside the caller's transaction when `changes`
    /// allows it, returning the updated Membership and safe profile from the
    /// same transaction.
    ///
    /// # Errors
    /// Denies a caller who is not a current enabled Owner, refuses with
    /// [`Error::EmailChangesOff`], [`Error::InvalidInput`],
    /// [`Error::OrganizationMembershipNotFound`],
    /// [`Error::OrganizationAuthorityConflict`],
    /// [`Error::ProfileManagedByDirectory`], and [`Error::EmailHeld`]; never
    /// commits independently.
    pub async fn change_email_in_transaction(
        &self,
        tx: &mut Transaction<'_>,
        context: &ChangeContext,
        user: &UserId,
        if_match: &IfMatch,
        email: &str,
        changes: EmailChanges,
    ) -> Result<(OrganizationMembership, crate::UserProfile), Error> {
        if changes == EmailChanges::Off {
            require_owner(tx, context.actor()).await?;
            return Err(Error::EmailChangesOff);
        }
        repository::hold_administration(tx).await?;
        require_owner(tx, context.actor()).await?;
        let email = OwnerEmail::parse(email)?;
        hold_target(tx, context.actor(), user).await?;
        let mut membership = read_membership(tx, user).await.map_err(absent_target)?;
        if !if_match.admits(membership.version) {
            return Err(Error::OrganizationAuthorityConflict);
        }
        if self.is_directory_managed_in_transaction(tx, user).await? {
            return Err(Error::ProfileManagedByDirectory);
        }
        refuse_held(tx, &email, Some(user)).await?;
        if crate::profile::stored_email(tx, user).await?.as_deref() == Some(email.text) {
            let profile = crate::profile::read_profile(tx, user).await?;
            return Ok((membership, profile));
        }
        let version = next_version(membership.version)?;
        repository::update_membership(tx, user, membership.role, version.get()).await?;
        crate::profile::write_owner_email(tx, user, email.text, email.key).await?;
        repository::record_event(
            tx,
            context,
            user,
            &OrganizationLifecycleAction::EmailUpdated,
        )
        .await?;
        let profile = crate::profile::read_profile(tx, user).await?;
        membership.version = version;
        Ok((membership, profile))
    }
}

/// An email as an Organization Owner wrote it, trimmed, and its key.
struct OwnerEmail<'a> {
    text: &'a str,
    key: String,
}

impl<'a> OwnerEmail<'a> {
    /// Accepts one `@` between two parts that are not empty, with no space or
    /// control character, and a key of at most [`crate::profile::MAX_EMAIL_BYTES`].
    fn parse(written: &'a str) -> Result<Self, Error> {
        let (text, key) = parse_email(written)?;
        Ok(Self { text, key })
    }
}

async fn validate_new_member_email<'a>(
    tx: &mut Transaction<'_>,
    actor: &crate::AuthenticatedUser,
    email: &'a str,
    admission: EmailAdmission,
) -> Result<OwnerEmail<'a>, Error> {
    require_owner(tx, actor).await?;
    if admission == EmailAdmission::Off {
        return Err(Error::EmailAdmissionOff);
    }
    OwnerEmail::parse(email)
}

async fn insert_first_owner_membership_and_profile(
    tx: &mut Transaction<'_>,
    user: &UserId,
    profile: &FirstOwnerProfile<'_>,
    occurred_at: UnixNanos,
    trace_id: TraceId,
) -> Result<OrganizationMembership, Error> {
    if !repository::insert_membership_if_absent(tx, user, OrganizationRole::Owner).await? {
        return Err(Error::CorruptData(
            "a new User already has an Organization Membership".into(),
        ));
    }
    let context = ChangeContext::new(
        AuthenticatedUser::organization_member(user.clone(), OrganizationRole::Owner),
        occurred_at,
        trace_id,
    );
    repository::record_event(tx, &context, user, &OrganizationLifecycleAction::Created).await?;
    crate::profile::insert_owner_profile(tx, user, profile).await?;
    read_membership(tx, user).await
}

/// Refuses an email that a current member other than `except` holds, and
/// names one such member.
async fn refuse_held(
    tx: &mut Transaction<'_>,
    email: &OwnerEmail<'_>,
    except: Option<&UserId>,
) -> Result<(), Error> {
    let holders = crate::profile::current_holders(tx, &email.key).await?;
    match holders.into_iter().find(|holder| Some(holder) != except) {
        Some(holder) => Err(Error::EmailHeld(holder)),
        None => Ok(()),
    }
}
