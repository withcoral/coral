//! The Workspace workflow owns the one transaction that creates a Workspace
//! together with the Providers Coral defines in it.
//!
//! Workspace writes the Workspace and the creator's Owner Membership; Provider
//! then writes its Built-in, Private and Shared Providers with the creator as
//! their actor. The workflow commits only when all succeed, so a failure
//! leaves none.
//!
//! Per ADR 0017, the workflow notifies Universal Search after the commit,
//! through the mapping every Provider change shares. The reconcile task
//! converges what a lost notification missed.
use std::sync::Arc;

use coral_db::{Database, Transaction, UnixNanos};
use coral_provider::{Committed, Provider, ProviderModule};
use coral_search::SearchIndex;
use coral_telemetry::safe;
use coral_workspace::{ChangeContext, RequestId, Workspace, WorkspaceDisplayName, WorkspaceModule};

use crate::Error;

/// A Workspace created inside a caller's transaction, awaiting post-commit
/// search and Built-in catalog updates.
pub(crate) struct CreatedWorkspace {
    workspace: Workspace,
    installed: Vec<Committed<Provider>>,
    occurred_at: UnixNanos,
}

/// Creates Workspaces, each with the Providers Coral defines, one transaction
/// each.
#[derive(Clone)]
pub struct WorkspaceWorkflow {
    database: Arc<Database>,
    workspaces: WorkspaceModule,
    providers: ProviderModule,
    search: SearchIndex,
}

impl WorkspaceWorkflow {
    /// Composes the workflow over the initialized domain database and the
    /// process's one search index.
    #[must_use]
    pub const fn new(
        database: Arc<Database>,
        workspaces: WorkspaceModule,
        providers: ProviderModule,
        search: SearchIndex,
    ) -> Self {
        Self {
            database,
            workspaces,
            providers,
            search,
        }
    }

    /// The Provider Module this workflow installs Coral-defined Providers
    /// through.
    #[must_use]
    pub const fn providers(&self) -> &ProviderModule {
        &self.providers
    }

    /// Creates an active Workspace, the creator's Owner Membership, and the
    /// Workspace's Built-in, Private and Shared Providers. `request` names
    /// the creation, so that a repeat of it creates no second Workspace.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`WorkspaceModule::create_in_transaction`] and
    /// [`ProviderModule::install_every_coral_defined_in_transaction`]. Failure
    /// writes nothing.
    pub async fn create_workspace(
        &self,
        context: &ChangeContext,
        request: &RequestId,
        display_name: WorkspaceDisplayName,
    ) -> Result<Workspace, Error> {
        let mut transaction = self.database.begin().await?;
        let created = self
            .create_in_transaction(&mut transaction, context, request, display_name)
            .await?;
        transaction.commit().await?;
        Ok(self.finish_created(created).await)
    }

    /// Creates `display_name` with Coral-defined Providers inside `transaction`
    /// only when the Organization currently has zero Workspaces (active or
    /// archived).
    pub(crate) async fn create_if_organization_empty_in_transaction(
        &self,
        transaction: &mut Transaction<'_>,
        context: &ChangeContext,
        display_name: WorkspaceDisplayName,
    ) -> Result<Option<CreatedWorkspace>, Error> {
        if self.workspaces.has_any_in_transaction(transaction).await? {
            return Ok(None);
        }
        self.create_in_transaction(transaction, context, &RequestId::generate(), display_name)
            .await
            .map(Some)
    }

    async fn create_in_transaction(
        &self,
        transaction: &mut Transaction<'_>,
        context: &ChangeContext,
        request: &RequestId,
        display_name: WorkspaceDisplayName,
    ) -> Result<CreatedWorkspace, Error> {
        let workspace = self
            .workspaces
            .create_in_transaction(transaction, context, request, display_name)
            .await?;
        let installed = self
            .providers
            .install_every_coral_defined_in_transaction(transaction, context, workspace.id())
            .await?;
        Ok(CreatedWorkspace {
            workspace,
            installed,
            occurred_at: context.occurred_at(),
        })
    }

    pub(crate) async fn finish_created(&self, created: CreatedWorkspace) -> Workspace {
        let CreatedWorkspace {
            workspace,
            installed,
            occurred_at,
        } = created;
        for provider in installed {
            crate::providers::notify(&self.search, provider);
        }
        // A Workspace is created with the base catalog. While the Organization
        // has a Sub-agent model, the update gives it the Sub-agent's Tools,
        // with their rule. One that fails waits for the next update.
        let updated = crate::providers::update_builtin_catalogs(
            &self.providers,
            &self.search,
            Some(workspace.id()),
            occurred_at,
        )
        .await;
        if let Err(error) = updated {
            tracing::warn!(
                coral.workspace.id = safe::id(workspace.id()),
                error.type = safe::kind(error.code()),
                "failed to read a new Workspace's Built-in catalog"
            );
        }
        workspace
    }
}
