//! Organization Owner governance over Workspaces the Owner is not a Member of.
//! It lists Workspaces and assigns designated Owners; it grants no authority
//! inside a Workspace.
use std::collections::{BTreeSet, HashMap};

use coral_db::{Page, PageRequest, Transaction};

use crate::{
    AuthenticatedUser, AuthoritySource, ChangeContext, Error, EventDetail, IfMatch,
    LifecycleAction, LifecycleTargetKind, OrganizationRole, RequestId, ResourceMetadata, UserId,
    UserProfile, Workspace, WorkspaceId, WorkspaceModule, WorkspaceRole, WorkspaceState,
};

/// One designated Owner on record.
#[derive(Debug, Clone)]
pub struct WorkspaceOwner {
    /// Safe name and email.
    pub profile: UserProfile,
    /// Whether the Owner's Organization Membership is enabled. A disabled Owner
    /// is still the Owner on record.
    pub enabled: bool,
}

/// One Workspace as an Organization Owner sees it without a Membership.
#[derive(Debug, Clone)]
pub struct OrganizationWorkspace {
    /// Identity, name, and lifecycle state.
    pub workspace: Workspace,
    /// Concurrency metadata for archive and restore.
    pub metadata: ResourceMetadata,
    /// Designated Owners on record.
    pub owners: Vec<WorkspaceOwner>,
}

/// Projects designated Owner Memberships into [`WorkspaceOwner`] entries in
/// one profile statement and one Organization authority statement.
pub(super) async fn workspace_owners(
    tx: &mut Transaction<'_>,
    memberships: &[crate::WorkspaceMembership],
) -> Result<Vec<WorkspaceOwner>, Error> {
    let users: Vec<&UserId> = memberships
        .iter()
        .map(crate::WorkspaceMembership::user_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let profiles = crate::profile::read_profiles_for_users(tx, &users).await?;
    let enabled = crate::organization::enabled_among_users(tx, &users).await?;
    Ok(memberships
        .iter()
        .map(|membership| WorkspaceOwner {
            profile: profiles.of(membership.user_id()),
            enabled: enabled.contains(membership.user_id()),
        })
        .collect())
}

/// The designated Owners of each of `workspaces`, keyed by Workspace, ordered
/// by User in byte order within each Workspace. The statements this sends do
/// not grow with the Owners or the Workspaces.
async fn owners_for_workspaces(
    tx: &mut Transaction<'_>,
    workspaces: &[&WorkspaceId],
) -> Result<HashMap<WorkspaceId, Vec<WorkspaceOwner>>, Error> {
    let memberships = crate::repository::owner_memberships_for_workspaces(tx, workspaces).await?;
    let projected = workspace_owners(tx, &memberships).await?;
    let mut owners: HashMap<WorkspaceId, Vec<WorkspaceOwner>> = HashMap::new();
    for (membership, owner) in memberships.into_iter().zip(projected) {
        owners
            .entry(membership.workspace_id().clone())
            .or_default()
            .push(owner);
    }
    Ok(owners)
}

/// Makes one User a designated Owner under Organization Owner authority. The
/// caller holds the Workspace and has checked the target's eligibility.
pub(super) async fn make_owner(
    tx: &mut Transaction<'_>,
    context: &ChangeContext,
    workspace: &WorkspaceId,
    target: &UserId,
) -> Result<(), Error> {
    let stored = crate::repository::membership_in_transaction(tx, workspace, target).await?;
    let previous = stored.map(|(role, _metadata)| role);
    if previous == Some(WorkspaceRole::Owner) {
        return Ok(());
    }
    crate::repository::write_membership_role(
        tx,
        workspace,
        target,
        WorkspaceRole::Owner,
        stored.map(|(_role, read)| read.version),
        context.occurred_at(),
    )
    .await?;
    crate::record_event(
        tx,
        context,
        workspace,
        EventDetail {
            authority_source: AuthoritySource::OrganizationOwner,
            action: if previous.is_some() {
                LifecycleAction::MembershipRoleUpdated
            } else {
                LifecycleAction::MembershipCreated
            },
            target_kind: LifecycleTargetKind::WorkspaceMembership,
            target_id: target.as_str(),
            changed_field_paths: &["role"],
        },
    )
    .await
}

impl WorkspaceModule {
    /// Reads one forward page of Workspaces in the Organization with their
    /// designated Owners, ordered by Workspace id in byte order.
    /// This grants no access to anything inside a Workspace.
    ///
    /// # Errors
    ///
    /// Rejects oversized page requests, or requires current Organization Owner
    /// authority.
    pub async fn list_organization_workspaces(
        &self,
        actor: &AuthenticatedUser,
        request: &PageRequest<WorkspaceId>,
    ) -> Result<Page<OrganizationWorkspace, WorkspaceId>, Error> {
        crate::management::require_page_size(request.size)?;
        let mut tx = self.database.begin_read_snapshot().await?;
        require_organization_owner(
            &crate::organization::current_user(&mut tx, actor.user_id()).await?,
        )?;
        let page = crate::repository::workspaces_page(&mut tx, request).await?;
        let workspace_ids: Vec<&WorkspaceId> = page.items.iter().map(Workspace::id).collect();
        let mut owners = owners_for_workspaces(&mut tx, &workspace_ids).await?;
        tx.commit().await?;
        let items = page
            .items
            .into_iter()
            .map(|workspace| OrganizationWorkspace {
                metadata: workspace.metadata(),
                owners: owners.remove(workspace.id()).unwrap_or_default(),
                workspace,
            })
            .collect();
        Ok(Page {
            items,
            next_after: page.next_after,
        })
    }

    /// Lists one sorted, filtered forward page of every Workspace in the
    /// Organization, with its state and designated Owners.
    ///
    /// # Errors
    ///
    /// Rejects oversized page requests or mismatched cursors, or requires
    /// current Organization Owner authority.
    pub async fn list_organization_workspaces_query(
        &self,
        actor: &AuthenticatedUser,
        query: &crate::OrganizationWorkspaceQuery,
    ) -> Result<Page<OrganizationWorkspace, crate::OrganizationWorkspaceCursor>, Error> {
        crate::management::require_page_size(query.size)?;
        let mut tx = self.database.begin_read_snapshot().await?;
        require_organization_owner(
            &crate::organization::current_user(&mut tx, actor.user_id()).await?,
        )?;
        let page = crate::repository::workspaces_query(&mut tx, query).await?;
        let workspace_ids: Vec<&WorkspaceId> = page.items.iter().map(Workspace::id).collect();
        let mut owners = owners_for_workspaces(&mut tx, &workspace_ids).await?;
        tx.commit().await?;
        let items = page
            .items
            .into_iter()
            .map(|workspace| OrganizationWorkspace {
                metadata: workspace.metadata(),
                owners: owners.remove(workspace.id()).unwrap_or_default(),
                workspace,
            })
            .collect();
        Ok(Page {
            items,
            next_after: page.next_after,
        })
    }

    /// Inspects one Workspace as an Organization Owner sees it.
    ///
    /// # Errors
    ///
    /// Requires current Organization Owner authority.
    pub async fn inspect_organization_workspace(
        &self,
        actor: &AuthenticatedUser,
        workspace: &WorkspaceId,
    ) -> Result<OrganizationWorkspace, Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        require_organization_owner(
            &crate::organization::current_user(&mut tx, actor.user_id()).await?,
        )?;
        let found = crate::repository::find_workspace(&mut tx, workspace)
            .await?
            .ok_or(Error::WorkspaceNotFound)?;
        let view = organization_workspace(&mut tx, found).await?;
        tx.commit().await?;
        Ok(view)
    }

    /// Lists the Events that Organization Owner governance authorized in any
    /// Workspace: Owner assignment, archive, restore, ownership transfer, and
    /// Secret Store grants and revocations.
    /// Every other Workspace Event needs a Membership there.
    ///
    /// # Errors
    ///
    /// Requires current Organization Owner authority.
    pub async fn list_governance_events(
        &self,
        actor: &AuthenticatedUser,
    ) -> Result<Vec<crate::AdministrativeLifecycleEvent>, Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        require_organization_owner(
            &crate::organization::current_user(&mut tx, actor.user_id()).await?,
        )?;
        let events = crate::repository::list_governance_events(&mut tx).await?;
        tx.commit().await?;
        Ok(events)
    }

    /// Archives the Workspace that the caller read at `if_match`, as an
    /// Organization Owner, with or without a Membership.
    ///
    /// # Errors
    ///
    /// Requires current Organization Owner authority and an active Workspace.
    /// Returns [`Error::EtagMismatch`] for a Workspace that changed since. A
    /// rejected request changes nothing.
    pub async fn archive_as_organization_owner(
        &self,
        context: &ChangeContext,
        workspace: &WorkspaceId,
        if_match: &IfMatch,
    ) -> Result<Workspace, Error> {
        self.change_lifecycle(
            context,
            workspace,
            if_match,
            crate::AuthorityAction::GovernArchive,
            WorkspaceState::Archived,
            LifecycleAction::WorkspaceArchived,
        )
        .await
    }

    /// Restores the Workspace that the caller read at `if_match`, as an
    /// Organization Owner, with or without a Membership.
    ///
    /// # Errors
    ///
    /// Requires current Organization Owner authority and an archived Workspace.
    /// Returns [`Error::EtagMismatch`] for a Workspace that changed since. A
    /// rejected request changes nothing.
    pub async fn restore_as_organization_owner(
        &self,
        context: &ChangeContext,
        workspace: &WorkspaceId,
        if_match: &IfMatch,
    ) -> Result<Workspace, Error> {
        self.change_lifecycle(
            context,
            workspace,
            if_match,
            crate::AuthorityAction::GovernRestore,
            WorkspaceState::Active,
            LifecycleAction::WorkspaceRestored,
        )
        .await
    }

    /// Makes one User a designated Owner of an active Workspace. A current
    /// Member is promoted; a current Owner is left unchanged with no Event.
    /// `request` names the assignment, so that a repeat of it does not run again.
    ///
    /// # Errors
    ///
    /// Requires current Organization Owner authority, an active Workspace, and
    /// an enabled Organization Membership for the target. Returns
    /// [`Error::RequestAlreadyApplied`] for a request that already assigned an
    /// Owner. A rejected assignment changes nothing.
    pub async fn assign_owner(
        &self,
        context: &ChangeContext,
        request: &RequestId,
        workspace: &WorkspaceId,
        target: &UserId,
    ) -> Result<(), Error> {
        let mut tx = self.database.begin().await?;
        // Same order as access removal: Organization guard, Users, Workspace.
        crate::organization::hold_administration(&mut tx).await?;
        require_organization_owner(
            &crate::organization::hold_user(&mut tx, context.actor().user_id()).await?,
        )?;
        if !crate::repository::hold_workspace(&mut tx, workspace).await? {
            return Err(Error::WorkspaceNotFound);
        }
        let state = crate::repository::find_workspace(&mut tx, workspace)
            .await?
            .ok_or(Error::WorkspaceNotFound)?
            .state();
        if state == WorkspaceState::Archived {
            return Err(Error::WorkspaceArchived);
        }
        // Disablement takes the Organization guard first, so the target cannot
        // be disabled between this check and the write.
        if !crate::organization::is_enabled(&mut tx, target).await? {
            return Err(Error::OwnerTargetNotEnabled);
        }
        crate::management::claim_request(&mut tx, context.actor().user_id(), request).await?;
        make_owner(&mut tx, context, workspace, target).await?;
        tx.commit().await?;
        Ok(())
    }
}

async fn organization_workspace(
    tx: &mut Transaction<'_>,
    workspace: Workspace,
) -> Result<OrganizationWorkspace, Error> {
    let mut owners = owners_for_workspaces(tx, &[workspace.id()]).await?;
    Ok(OrganizationWorkspace {
        metadata: workspace.metadata(),
        owners: owners.remove(workspace.id()).unwrap_or_default(),
        workspace,
    })
}

pub(super) fn require_organization_owner(actor: &AuthenticatedUser) -> Result<(), Error> {
    if actor.organization_role() != Some(OrganizationRole::Owner) {
        return Err(Error::PermissionDenied(
            crate::Denial::OrganizationOwnerRequired,
        ));
    }
    Ok(())
}
