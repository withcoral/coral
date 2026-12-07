//! An Organization Owner creates a Member from an email, and changes a User's email.
//!
//! The email is what an Owner wrote: Coral does not check that the person
//! holds it, so it never marks it verified. No two current members, enabled or
//! disabled, hold one email, compared with spaces trimmed and ASCII case
//! ignored. Both operations hold the Organization administration guard before
//! they compare, as every sign-in does before it writes a profile, so two of
//! them cannot give one email to two Users.
//!
//! The caller says what the deployment's sign-in allows. This module reads no
//! configuration.

use coral_db::Transaction;

use super::{
    OrganizationLifecycleAction, OrganizationMembership, OrganizationModule, absent_target,
    hold_target, next_version, read_membership, repository, require_owner,
};
use crate::profile::MAX_EMAIL_BYTES;
use crate::{ChangeContext, Error, IfMatch, OrganizationRole, RequestId, UserId};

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
        crate::management::claim_request(&mut tx, actor.user_id(), request).await?;
        tx.commit().await?;
        Ok(())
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
        repository::record_event(tx, context, user, OrganizationLifecycleAction::Created).await?;
        crate::profile::write_owner_email(tx, user, email.text, email.key).await?;
        let membership = read_membership(tx, user).await?;
        let profile = crate::profile::read_profile(tx, user).await?;
        Ok((membership, profile))
    }

    /// Changes the email of the User whose Organization Membership, enabled
    /// or disabled, the caller read at `if_match`, under current Organization
    /// Owner authority. The change raises that Membership's version. The
    /// email the User already holds, spelled the same, changes nothing.
    /// # Errors
    /// Denies a caller who is not a current enabled Owner, refuses with
    /// [`Error::EmailChangesOff`], [`Error::InvalidInput`],
    /// [`Error::OrganizationMembershipNotFound`],
    /// [`Error::OrganizationAuthorityConflict`] and [`Error::EmailHeld`].
    pub async fn change_email(
        &self,
        context: &ChangeContext,
        user: &UserId,
        if_match: &IfMatch,
        email: &str,
        changes: EmailChanges,
    ) -> Result<OrganizationMembership, Error> {
        let mut tx = self.database.begin().await?;
        repository::hold_administration(&mut tx).await?;
        require_owner(&mut tx, context.actor()).await?;
        if changes == EmailChanges::Off {
            return Err(Error::EmailChangesOff);
        }
        let email = OwnerEmail::parse(email)?;
        hold_target(&mut tx, context.actor(), user).await?;
        let mut membership = read_membership(&mut tx, user)
            .await
            .map_err(absent_target)?;
        if !if_match.admits(membership.version) {
            return Err(Error::OrganizationAuthorityConflict);
        }
        refuse_held(&mut tx, &email, Some(user)).await?;
        if crate::profile::stored_email(&mut tx, user)
            .await?
            .as_deref()
            == Some(email.text)
        {
            return Ok(membership);
        }
        let version = next_version(membership.version)?;
        repository::update_membership(
            &mut tx,
            user,
            membership.role,
            membership.owner_enabled,
            version.get(),
        )
        .await?;
        crate::profile::write_owner_email(&mut tx, user, email.text, email.key).await?;
        repository::record_event(
            &mut tx,
            context,
            user,
            OrganizationLifecycleAction::EmailUpdated,
        )
        .await?;
        tx.commit().await?;
        membership.version = version;
        Ok(membership)
    }
}

/// An email as an Organization Owner wrote it, trimmed, and its key.
struct OwnerEmail<'a> {
    text: &'a str,
    key: String,
}

impl<'a> OwnerEmail<'a> {
    /// Accepts one `@` between two parts that are not empty, with no space or
    /// control character, and a key of at most [`MAX_EMAIL_BYTES`].
    fn parse(written: &'a str) -> Result<Self, Error> {
        let text = written.trim();
        let key = crate::profile::email_key(text);
        let one_at = text.split_once('@').is_some_and(|(local, domain)| {
            !local.is_empty() && !domain.is_empty() && !domain.contains('@')
        });
        if !one_at
            || key.len() > MAX_EMAIL_BYTES
            || text.chars().any(|c| c.is_whitespace() || c.is_control())
        {
            return Err(Error::InvalidInput(
                "an email needs one @ between two parts, with no spaces".into(),
            ));
        }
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
