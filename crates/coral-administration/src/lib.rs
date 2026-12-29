//! Transport-neutral workflows above domain Modules. A workflow owns a
//! transaction only when one atomic write spans Modules; a change that stays
//! inside one Module commits there. A workflow tells Universal Search what a
//! committed change altered, because `coral-search` depends on the domain
//! Modules and they cannot call it.
//!
//! # Interface
//!
//! [`ProviderWorkflow`] runs each Provider change that search indexes:
//! publication, regeneration, removal, rename, and at boot the install of
//! each Provider Coral defines and the Built-in Provider's catalog update.
//! Provider owns each change's transaction and returns the
//! [`coral_provider::SearchChange`] it committed. The workflow
//! hands it to search after the commit, through the one mapping every
//! workflow here shares.
//!
//! [`WorkspaceWorkflow`] owns the transaction that creates a Workspace together
//! with the Providers Coral defines in it: the Built-in, Private and Shared
//! Providers. It is the only production Workspace creation path. Provider
//! joins that transaction and returns each one's search change, which the
//! workflow hands on after the commit.
//!
//! [`LoginWorkflow`] owns the transaction that provisions a verified sign-in
//! through [`coral_auth::UserDirectory`] and, when the sign-in provisions or
//! matches the configured bootstrap Organization Owner while the Organization
//! has zero Workspaces, creates the initial `General` Workspace through
//! [`WorkspaceWorkflow`] in the same transaction.
//!
//! [`SharedToolWorkflow`] publishes and removes Shared Tools. Tools owns a
//! publish's transaction. The workflow types a publish from the Tools its
//! publishing Owner can discover, owns the transaction that removes a Shared
//! Tool together with its exact rule, and hands search the Shared Tool's id
//! after each commit.
//!
//! [`PrivateToolWorkflow`] deletes a Private Tool for a management surface.
//! It owns the transaction that deletes the Private Tool together with its
//! exact rule, and hands search the Private Tool's id after the commit.
//!
//! [`AccessLifecycleModule`] removes Workspace Membership (including self-service
//! leave), Organization Membership, or an exact Workspace-owned Agent. Callers
//! submit one command with its change context and target, not a cleanup scope
//! list.
//!
//! Workspace authorizes and locks the mutation and prepares transaction-bound
//! lost-access evidence. Provider retires credentials and pending workflows;
//! Tools removes current Private Tools and writes private deletion evidence;
//! Policy removes the exact rules that name those Private Tools;
//! Auth retires the Refresh Grants for the access being removed.
//! Notifications removes subscriptions when Organization Membership ends.
//! Workspace then removes authority in the caller's transaction. Standalone
//! commands open and commit that transaction; [`AccessLifecycleModule::apply_in_transaction`]
//! joins an existing one without committing. Any failed facet or lifecycle event
//! requires rollback of the whole transaction. Removing a Membership always
//! ends access there and always runs cleanup. Organization removal hands each
//! Workspace the User solely owns to a transfer target in the same transaction.
//!
//! [`SubAgentModelWorkflow`] owns the transaction that changes the model of the
//! Organization's Sub-agents together with the rules that turn `coral.agent`
//! off, and updates each Workspace's Built-in catalog after the commit.
//!
//! [`SecretStoreAdministration`] shows an Organization Owner the Secret Stores the
//! operator defined and manages their grants to Workspaces, and shows a Workspace
//! Owner the stores granted to their Workspace.
//!
//! This Module depends on Workspace (with its Organization governance), Provider,
//! Tools, Policy, Auth, Notifications, Secret Store, and the private database foundation. It
//! never calls Run or Task, deletes retained history, initializes a compiler, or
//! performs network revocation. For access removal, current authority at the
//! commit is sufficient to block later dispatch at the Policy Enforcement Point;
//! no post-commit cleanup is required.
mod credentials;
mod directory_provisioning;
mod logins;
mod people_directory;
mod private_tools;
mod providers;
mod secret_stores;
mod shared_tools;
mod sub_agent_model;
mod tool_rules;
mod upstream_lifecycle;
mod web_push;
mod workspaces;

pub use credentials::{change_web_session_password, consume_credential_link};
pub use directory_provisioning::{
    DirectoryIdentifierKind, DirectoryLinkMapping, DirectoryProvisioningError,
    DirectoryProvisioningWorkflow, DirectoryRequestContext, DirectorySignInTarget,
    DirectoryUserAttributes, DirectoryUserFilter, DirectoryUserInput, DirectoryUserList,
    DirectoryUserPatch, DirectoryUserRecord, DirectoryUserUpdate, MAX_DIRECTORY_LIST_COUNT,
    OptionalFieldPatch,
};
pub use logins::LoginWorkflow;
pub use people_directory::{
    DIRECTORY_REQUEST_TIMEOUT, DirectoryHook, DirectoryToken, InvitedOrganizationMember,
    OrganizationPeopleWorkflow, PeopleError,
};
pub use private_tools::PrivateToolWorkflow;
pub use providers::ProviderWorkflow;
pub use secret_stores::{
    GrantedSecretStore, OrganizationSecretStoreGrant, SecretStoreAdministration,
};
pub use shared_tools::SharedToolWorkflow;
pub use sub_agent_model::SubAgentModelWorkflow;
pub use upstream_lifecycle::{
    DesignateOwner, DesignatedOwner, LifecycleError, LifecycleTarget, MemberSyncOutcome,
    SyncMember, UpstreamLifecycleWorkflow,
};
pub use web_push::{SubscriptionChange, update_web_push};
pub use workspaces::WorkspaceWorkflow;

use coral_db::{Database, Transaction};
pub use coral_workspace::DirectoryProvisioning;
use coral_workspace::{
    AccessRemovalTarget, ChangeContext, IfMatch, PrincipalId, UserId, WorkspaceId, WorkspaceModule,
};
use std::sync::Arc;

/// Owns atomic access removal and cleanup, joining one transaction.
#[derive(Clone)]
pub struct AccessLifecycleModule {
    database: Arc<Database>,
    workspaces: WorkspaceModule,
    directory_provisioning: DirectoryProvisioning,
    #[cfg(test)]
    pause_after_prepare: Option<Arc<RemovalGate>>,
}
impl AccessLifecycleModule {
    /// Composes access removal over the initialized domain database, defaulting
    /// to [`DirectoryProvisioning::Unconfigured`].
    #[must_use]
    pub const fn new(database: Arc<Database>, workspaces: WorkspaceModule) -> Self {
        Self {
            database,
            workspaces,
            directory_provisioning: DirectoryProvisioning::Unconfigured,
            #[cfg(test)]
            pause_after_prepare: None,
        }
    }

    /// Configures whether a Directory provisioning mode is active for
    /// Organization Membership removal checks.
    #[must_use]
    pub const fn with_directory_provisioning(
        mut self,
        directory_provisioning: DirectoryProvisioning,
    ) -> Self {
        self.directory_provisioning = directory_provisioning;
        self
    }

    /// Whether a Directory provisioning mode is configured on this Module.
    #[must_use]
    pub const fn directory_provisioning(&self) -> DirectoryProvisioning {
        self.directory_provisioning
    }
    /// Removes the Workspace Membership that the caller read at `if_match`,
    /// and the User's current private work there.
    /// # Errors
    /// Rejects absent authority, a Membership that changed since, and removal
    /// of the last designated Owner, and rolls back failed cleanup.
    pub async fn remove_workspace_member(
        &self,
        context: &ChangeContext,
        workspace: &WorkspaceId,
        user: &UserId,
        if_match: &IfMatch,
    ) -> Result<(), Error> {
        self.remove(
            context,
            AccessRemovalTarget::WorkspaceMember(workspace, user, if_match),
        )
        .await
    }
    /// Removes the Organization Membership that the caller read at `if_match`,
    /// and current private work across Workspaces.
    /// `transfer_to` becomes the designated Owner of every Workspace the User solely owns.
    /// # Errors
    /// Rejects a Membership that changed since, missing authority, removal of the
    /// last enabled Organization Owner, removal of an active Directory-managed
    /// User while Directory provisioning is configured
    /// ([`coral_workspace::Error::DirectoryManagedUserActive`]), and a sole
    /// Workspace Owner without an enabled transfer target.
    pub async fn remove_organization_member(
        &self,
        context: &ChangeContext,
        user: &UserId,
        if_match: &IfMatch,
        transfer_to: Option<&UserId>,
    ) -> Result<(), Error> {
        self.remove(
            context,
            AccessRemovalTarget::OrganizationMember {
                user,
                if_match,
                transfer_to,
            },
        )
        .await
    }
    /// Removes the current work and Registration of the Agent that the caller
    /// read at `if_match`, retaining attribution.
    /// # Errors
    /// Requires current Owner authority, rejects an Agent that changed since,
    /// and rolls back all failed cleanup.
    pub async fn delete_agent(
        &self,
        context: &ChangeContext,
        workspace: &WorkspaceId,
        agent: &PrincipalId,
        if_match: &IfMatch,
    ) -> Result<(), Error> {
        self.remove(
            context,
            AccessRemovalTarget::Agent(workspace, agent, if_match),
        )
        .await
    }
    async fn remove(
        &self,
        context: &ChangeContext,
        target: AccessRemovalTarget<'_>,
    ) -> Result<(), Error> {
        let mut tx = self.database.begin().await?;
        self.apply_in_transaction(&mut tx, context, target).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Authorizes and applies exact access removal with all owning cleanup and evidence.
    ///
    /// Joins the caller's transaction without committing or publishing changes.
    /// Workspace owns the lost-access decision.
    /// The caller must commit on success or roll back the whole transaction on error.
    ///
    /// # Errors
    /// Rejects absent or stale authority and failed cleanup or lifecycle evidence.
    /// An error may follow writes; do not commit the transaction after failure.
    pub async fn apply_in_transaction(
        &self,
        tx: &mut Transaction<'_>,
        context: &ChangeContext,
        target: AccessRemovalTarget<'_>,
    ) -> Result<(), Error> {
        let prepared = self
            .workspaces
            .prepare_access_removal_with_provisioning_in_transaction(
                tx,
                context,
                target,
                self.directory_provisioning,
            )
            .await?;
        #[cfg(test)]
        if let Some(gate) = &self.pause_after_prepare {
            gate.prepared.notify_one();
            gate.proceed.notified().await;
        }
        coral_provider::account::retire_for_access_removal_in_transaction(tx, context, &prepared)
            .await?;
        let deleted =
            coral_tools::delete_current_for_access_removal_in_transaction(tx, context, &prepared)
                .await?;
        for (workspace, tools) in deleted {
            let keys: Vec<_> = tools
                .iter()
                .map(coral_tools::PrivateToolId::tool_key)
                .collect();
            coral_policy::remove_authored_tool_rules_in_transaction(
                tx,
                &workspace,
                coral_catalog::AuthoredToolKind::Private,
                &keys,
            )
            .await?;
        }
        coral_auth::user_tokens::retire_for_access_removal_in_transaction(tx, context, &prepared)
            .await?;
        coral_auth::sign_in_credentials::delete_for_access_removal_in_transaction(
            tx, context, &prepared,
        )
        .await?;
        coral_auth::credential_links::delete_for_access_removal_in_transaction(
            tx, context, &prepared,
        )
        .await?;
        if let Some(user) = prepared.departing_organization_member() {
            coral_notifications::remove_user_subscriptions_in_transaction(tx, user).await?;
        }
        self.workspaces
            .apply_access_removal_in_transaction(tx, context, prepared)
            .await?;
        Ok(())
    }
}
/// An access-removal or Secret Store administration failure; no facet commits
/// independently.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Database transaction failure.
    #[error(transparent)]
    Database(#[from] coral_db::Error),
    /// Authority rejected or failed.
    #[error(transparent)]
    Workspace(#[from] coral_workspace::Error),
    /// Credential cleanup failed.
    #[error(transparent)]
    Provider(#[from] coral_provider::Error),
    /// Current Private Tool cleanup failed.
    #[error(transparent)]
    Tools(#[from] coral_tools::Error),
    /// Removing the exact rules of the removed Private Tools failed.
    #[error(transparent)]
    Policy(#[from] coral_policy::Error),
    /// Refresh Grant retirement or Sign-in Credential deletion failed.
    #[error(transparent)]
    Auth(#[from] coral_auth::Error),
    /// Deployment config defines no Secret Store with this name.
    #[error("deployment config defines no such Secret Store")]
    UndefinedSecretStore,
}

impl Error {
    /// The database error behind this failure, if any.
    #[must_use]
    pub const fn database_error(&self) -> Option<&coral_db::Error> {
        match self {
            Self::Database(error) => Some(error),
            Self::Workspace(error) => error.database_error(),
            Self::Provider(error) => error.database_error(),
            Self::Tools(error) => error.database_error(),
            Self::Policy(error) => error.database_error(),
            Self::Auth(error) => error.database_error(),
            Self::UndefinedSecretStore => None,
        }
    }

    /// The database error behind this failure, by value, or this error back
    /// when it holds none. [`Self::database_error`] says which it is.
    ///
    /// # Errors
    ///
    /// Returns the error itself when no database error is behind it.
    pub fn into_database_error(self) -> Result<coral_db::Error, Self> {
        match self {
            Self::Database(error) => Ok(error),
            Self::Workspace(error) => error.into_database_error().map_err(Self::Workspace),
            Self::Provider(error) => error.into_database_error().map_err(Self::Provider),
            Self::Tools(error) => error.into_database_error().map_err(Self::Tools),
            Self::Policy(error) => error.into_database_error().map_err(Self::Policy),
            Self::Auth(error) => error.into_database_error().map_err(Self::Auth),
            Self::UndefinedSecretStore => Err(self),
        }
    }

    /// The Workspace refusal this error wraps, directly or through another
    /// module's error.
    #[must_use]
    pub const fn workspace_refusal(&self) -> Option<coral_workspace::AuthorityRefusal> {
        match self {
            Self::Workspace(error) => error.refusal(),
            Self::Provider(error) => error.workspace_refusal(),
            Self::Tools(error) => error.workspace_refusal(),
            Self::Policy(error) => error.workspace_refusal(),
            Self::Auth(error) => error.workspace_refusal(),
            Self::Database(_) | Self::UndefinedSecretStore => None,
        }
    }
}
#[cfg(test)]
mod organization_rejoin_tests;
#[cfg(test)]
mod refresh_grant_tests;
#[cfg(test)]
mod sign_in_credential_tests;
#[cfg(test)]
mod tests;

#[cfg(test)]
#[derive(Default)]
struct RemovalGate {
    prepared: tokio::sync::Notify,
    proceed: tokio::sync::Notify,
}
