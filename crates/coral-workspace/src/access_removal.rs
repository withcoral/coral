//! Authority preparation is separate from destructive writes so owning domains
//! can retire current work and record evidence before authority disappears.
use crate::{
    AuthoritySource, ChangeContext, DirectoryProvisioning, Error, EventDetail, IfMatch,
    LifecycleAction, LifecycleTargetKind, Principal, PrincipalId, PrincipalKind, UserId,
    WorkspaceAction, WorkspaceId, WorkspaceModule,
};
use coral_db::{Transaction, TransactionToken, Version};

/// Exact authority mutation requested by Administration.
pub enum AccessRemovalTarget<'a> {
    /// Remove the explicit Membership that the caller read at this
    /// precondition, including self-service leave.
    WorkspaceMember(&'a WorkspaceId, &'a UserId, &'a IfMatch),
    /// Remove the current authority of the Agent that the caller read at
    /// this precondition, retaining attribution.
    Agent(&'a WorkspaceId, &'a PrincipalId, &'a IfMatch),
    /// Remove the Organization Membership that the caller read at
    /// `if_match`. The transfer target becomes the designated Owner of every
    /// Workspace the User solely owns.
    OrganizationMember {
        /// Departing User.
        user: &'a UserId,
        /// The etag the caller read of the Organization Membership.
        if_match: &'a IfMatch,
        /// New designated Owner, required when the User solely owns a Workspace.
        transfer_to: Option<&'a UserId>,
    },
    /// Remove an unjoined email invitation whose upstream directory invitation
    /// was removed. Requires [`OrganizationModule::upstream_lifecycle_context`]
    /// and refuses to remove an Organization Owner when no other enabled Owner
    /// exists or orphan a Workspace whose sole designated Owner is `user`.
    UnjoinedInvitation {
        /// Invited User with no upstream identifier.
        user: &'a UserId,
    },
}

enum PreparedTarget {
    /// The Membership, at the version the removal was checked against.
    WorkspaceMember(WorkspaceId, UserId, Version),
    /// The Agent, at the version the removal was checked against.
    Agent(WorkspaceId, PrincipalId, Version),
    OrganizationMember {
        user: UserId,
        transfer: Option<(UserId, Vec<WorkspaceId>)>,
    },
}

/// One exact scope where access ends. Only Workspace can construct this evidence.
pub struct LostWorkspaceAccess {
    workspace: WorkspaceId,
    principal: Principal,
}
impl LostWorkspaceAccess {
    /// Workspace whose current work must be retired.
    #[must_use]
    pub const fn workspace_id(&self) -> &WorkspaceId {
        &self.workspace
    }
    /// Exact Principal losing access; never the provisioning human for an Agent.
    #[must_use]
    pub const fn principal(&self) -> &Principal {
        &self.principal
    }
}

/// Opaque, non-cloneable authority and cleanup evidence held until transaction completion.
pub struct PreparedAccessRemoval {
    transaction: TransactionToken,
    context: ChangeContext,
    target: PreparedTarget,
    lost: Vec<LostWorkspaceAccess>,
    authority: AuthoritySource,
}
impl PreparedAccessRemoval {
    /// Validates transaction affinity before any cleanup or authority mutation.
    /// # Errors
    /// Evidence from another or completed transaction is rejected.
    pub fn verify_transaction(
        &self,
        tx: &Transaction<'_>,
        context: &ChangeContext,
    ) -> Result<(), Error> {
        if !self.transaction.matches(tx) || &self.context != context {
            return Err(Error::AccessRemovalMismatch);
        }
        Ok(())
    }
    /// Exact scopes where access ends.
    #[must_use]
    pub fn lost_access(&self) -> &[LostWorkspaceAccess] {
        &self.lost
    }
    /// The User whose Organization Membership ends, when it does. Their
    /// authority ends everywhere, including outside every Workspace.
    #[must_use]
    pub const fn departing_organization_member(&self) -> Option<&UserId> {
        match &self.target {
            PreparedTarget::OrganizationMember { user, .. } => Some(user),
            PreparedTarget::WorkspaceMember(..) | PreparedTarget::Agent(..) => None,
        }
    }
    /// Authorized source for domain-owned lifecycle evidence.
    #[must_use]
    pub const fn authority_source(&self) -> AuthoritySource {
        self.authority
    }
}

impl WorkspaceModule {
    /// Checks in the caller's read snapshot that `actor` may remove `user` at
    /// `if_match` with `transfer_to` under `directory_provisioning`, returning
    /// `(membership, stored_email)` without writing or holding rows.
    ///
    /// # Errors
    /// Rejects absent Owner authority, missing target Membership, a stale
    /// `if_match`, loss of the last enabled Organization Owner, an active
    /// Directory-managed User ([`Error::DirectoryManagedUserActive`]) when
    /// `directory_provisioning` is [`DirectoryProvisioning::Configured`], and
    /// loss of a Workspace's sole designated Owner without an enabled transfer
    /// target.
    pub async fn precheck_organization_member_removal_in_transaction(
        &self,
        tx: &mut Transaction<'_>,
        actor: &crate::AuthenticatedUser,
        user: &UserId,
        if_match: &IfMatch,
        transfer_to: Option<&UserId>,
        directory_provisioning: DirectoryProvisioning,
    ) -> Result<(crate::OrganizationMembership, Option<String>), Error> {
        let membership = crate::organization::precheck_removal(
            tx,
            actor,
            user,
            if_match,
            directory_provisioning,
        )
        .await?;
        check_sole_owner_transfer(tx, user, transfer_to).await?;
        let email = crate::profile::stored_email(tx, user).await?;
        Ok((membership, email))
    }

    /// Authorizes, locks, and prepares exact access loss without removing authority.
    /// # Errors
    /// Rejects absent authority, a stale precondition, loss of the last enabled Organization
    /// Owner, and loss of a Workspace's last designated Owner without a transfer target.
    pub async fn prepare_access_removal_in_transaction(
        &self,
        tx: &mut Transaction<'_>,
        context: &ChangeContext,
        target: AccessRemovalTarget<'_>,
    ) -> Result<PreparedAccessRemoval, Error> {
        self.prepare_access_removal_with_provisioning_in_transaction(
            tx,
            context,
            target,
            DirectoryProvisioning::Unconfigured,
        )
        .await
    }

    /// Authorizes, locks, and prepares exact access loss under
    /// `directory_provisioning` without removing authority.
    ///
    /// # Errors
    /// Rejects absent authority, a stale precondition, loss of the last enabled
    /// Organization Owner, removing an active Directory-managed User
    /// ([`Error::DirectoryManagedUserActive`]) when `directory_provisioning` is
    /// [`DirectoryProvisioning::Configured`], and loss of a Workspace's last
    /// designated Owner without a transfer target.
    #[expect(
        clippy::too_many_lines,
        reason = "keep the removal targets and their ordered authority holds together"
    )]
    pub async fn prepare_access_removal_with_provisioning_in_transaction(
        &self,
        tx: &mut Transaction<'_>,
        context: &ChangeContext,
        target: AccessRemovalTarget<'_>,
        directory_provisioning: DirectoryProvisioning,
    ) -> Result<PreparedAccessRemoval, Error> {
        // The Organization guard precedes ordered User holds and Workspace holds.
        // Organization removal holds the target User while enumerating Workspaces;
        // concurrent grants and authoring require the same User hold.
        crate::organization::hold_administration(tx).await?;
        let mut lost = Vec::new();
        let (target, authority) = match target {
            AccessRemovalTarget::WorkspaceMember(workspace, user, if_match) => {
                let action = crate::AuthorityAction::Public(if context.actor().user_id() == user {
                    WorkspaceAction::Author
                } else {
                    WorkspaceAction::Configure
                });
                // Conceal target existence before taking target-dependent holds.
                crate::current_user_workspace_authority(
                    tx,
                    context.actor().user_id(),
                    workspace,
                    action,
                )
                .await?;
                let target_held =
                    crate::organization::hold_actor_and_target(tx, context.actor(), user).await?;
                let evidence =
                    crate::locked_authority(tx, context.actor(), workspace, action).await?;
                // No row was there to hold, so the User is no Member here,
                // and one created since is not held.
                if !target_held {
                    return Err(Error::MembershipNotFound);
                }
                let (role, read) =
                    crate::repository::membership_in_transaction(tx, workspace, user)
                        .await?
                        .ok_or(Error::MembershipNotFound)?;
                crate::management::check(if_match, read.version)?;
                crate::keep_an_owner(tx, workspace, Some(role)).await?;
                lost.push(LostWorkspaceAccess {
                    workspace: workspace.clone(),
                    principal: Principal::from_parts(
                        PrincipalId::parse(user.as_str())?,
                        PrincipalKind::User,
                    ),
                });
                (
                    PreparedTarget::WorkspaceMember(workspace.clone(), user.clone(), read.version),
                    evidence.authority_source(),
                )
            }
            AccessRemovalTarget::Agent(workspace, agent, if_match) => {
                let evidence = self
                    .check_configuration_in_transaction(tx, context.actor(), workspace)
                    .await?;
                let (agent, read) =
                    crate::agent_repository::find_with_metadata(&mut *tx, workspace, agent).await?;
                crate::management::check(if_match, read.version)?;
                lost.push(LostWorkspaceAccess {
                    workspace: workspace.clone(),
                    principal: agent.principal().clone(),
                });
                (
                    PreparedTarget::Agent(
                        workspace.clone(),
                        agent.principal().id().clone(),
                        read.version,
                    ),
                    evidence.authority_source(),
                )
            }
            AccessRemovalTarget::OrganizationMember {
                user,
                if_match,
                transfer_to,
            } => {
                crate::organization::prepare_removal(
                    tx,
                    context,
                    user,
                    if_match,
                    transfer_to,
                    directory_provisioning,
                )
                .await?;
                hold_all_workspaces_for_user(tx, user, &mut lost).await?;
                // Every Workspace is held, so no Membership change can alter the
                // Owner counts before the transfer commits.
                let transfer = check_sole_owner_transfer(tx, user, transfer_to).await?;
                (
                    PreparedTarget::OrganizationMember {
                        user: user.clone(),
                        transfer,
                    },
                    AuthoritySource::OrganizationOwner,
                )
            }
            AccessRemovalTarget::UnjoinedInvitation { user } => {
                crate::organization::prepare_unjoined_invitation_removal(tx, context, user).await?;
                hold_all_workspaces_for_user(tx, user, &mut lost).await?;
                if !crate::repository::sole_owner_workspace_ids(tx, user)
                    .await?
                    .is_empty()
                {
                    return Err(Error::OwnerTransferRequired);
                }
                (
                    PreparedTarget::OrganizationMember {
                        user: user.clone(),
                        transfer: None,
                    },
                    AuthoritySource::OrganizationOwner,
                )
            }
        };
        Ok(PreparedAccessRemoval {
            transaction: tx.token(),
            context: context.clone(),
            target,
            lost,
            authority,
        })
    }

    /// Applies prepared authority removal after every owning cleanup facet succeeds.
    /// # Errors
    /// A failed authority write or lifecycle event requires rollback of the whole transaction.
    pub async fn apply_access_removal_in_transaction(
        &self,
        tx: &mut Transaction<'_>,
        context: &ChangeContext,
        prepared: PreparedAccessRemoval,
    ) -> Result<(), Error> {
        prepared.verify_transaction(tx, context)?;
        let (workspace, action, kind, target, fields) = match prepared.target {
            PreparedTarget::WorkspaceMember(workspace, user, read) => {
                crate::repository::delete_membership_at_version(tx, &workspace, &user, read)
                    .await?;
                (
                    workspace,
                    LifecycleAction::MembershipRemoved,
                    LifecycleTargetKind::WorkspaceMembership,
                    user.to_string(),
                    &["role"][..],
                )
            }
            PreparedTarget::Agent(workspace, agent, read) => {
                crate::agent_repository::delete_current(
                    tx,
                    &workspace,
                    &agent,
                    read,
                    context.occurred_at(),
                )
                .await?;
                (
                    workspace,
                    LifecycleAction::AgentDeleted,
                    LifecycleTargetKind::Agent,
                    agent.to_string(),
                    &["registration", "state"][..],
                )
            }
            PreparedTarget::OrganizationMember { user, transfer } => {
                if let Some((target, workspaces)) = transfer {
                    for workspace in &workspaces {
                        crate::governance::make_owner(tx, context, workspace, &target).await?;
                    }
                }
                for scope in &prepared.lost {
                    if crate::repository::delete_membership(tx, &scope.workspace, &user).await? {
                        crate::record_event(
                            tx,
                            context,
                            &scope.workspace,
                            EventDetail {
                                authority_source: prepared.authority,
                                action: LifecycleAction::MembershipRemoved,
                                target_kind: LifecycleTargetKind::WorkspaceMembership,
                                target_id: user.as_str(),
                                changed_field_paths: &["role"],
                            },
                        )
                        .await?;
                    }
                }
                return crate::organization::apply_removal(tx, context, &user).await;
            }
        };
        crate::record_event(
            tx,
            context,
            &workspace,
            EventDetail {
                authority_source: prepared.authority,
                action,
                target_kind: kind,
                target_id: &target,
                changed_field_paths: fields,
            },
        )
        .await
    }
}

async fn check_sole_owner_transfer(
    tx: &mut Transaction<'_>,
    user: &UserId,
    transfer_to: Option<&UserId>,
) -> Result<Option<(UserId, Vec<WorkspaceId>)>, Error> {
    let sole = crate::repository::sole_owner_workspace_ids(tx, user).await?;
    match (sole.is_empty(), transfer_to) {
        (true, _) => Ok(None),
        (false, None) => Err(Error::OwnerTransferRequired),
        (false, Some(target)) => {
            if target == user || !crate::organization::is_enabled(tx, target).await? {
                return Err(Error::OwnerTargetNotEnabled);
            }
            Ok(Some((target.clone(), sole)))
        }
    }
}

async fn hold_all_workspaces_for_user(
    tx: &mut Transaction<'_>,
    user: &UserId,
    lost: &mut Vec<LostWorkspaceAccess>,
) -> Result<(), Error> {
    let principal_id = PrincipalId::parse(user.as_str())?;
    for workspace in crate::repository::all_workspace_ids(tx).await? {
        crate::repository::hold_workspace(tx, &workspace).await?;
        lost.push(LostWorkspaceAccess {
            workspace,
            principal: Principal::from_parts(principal_id.clone(), PrincipalKind::User),
        });
    }
    Ok(())
}
