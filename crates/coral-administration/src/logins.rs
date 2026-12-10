//! The login workflow owns the transaction that provisions a verified sign-in
//! together with the Organization's initial `General` Workspace when the
//! bootstrap Organization Owner signs in to an Organization with zero
//! Workspaces.

use std::sync::Arc;

use coral_auth::{LoginProvisioning, TransactionLogin, UserDirectory, VerifiedLogin};
use coral_db::Database;
use coral_workspace::{ChangeContext, OrganizationRole, TraceId, WorkspaceDisplayName};

use crate::{Error, WorkspaceWorkflow};

const INITIAL_WORKSPACE_NAME: &str = "General";

/// Provisions verified sign-ins, creating the initial `General` Workspace
/// alongside the bootstrap Organization Owner when the Organization has no
/// Workspaces.
#[derive(Clone)]
pub struct LoginWorkflow {
    database: Arc<Database>,
    directory: UserDirectory,
    workspace_workflow: WorkspaceWorkflow,
}

impl LoginWorkflow {
    /// Composes login provisioning over `database`, `directory`, and
    /// `workspace_workflow`.
    #[must_use]
    pub const fn new(
        database: Arc<Database>,
        directory: UserDirectory,
        workspace_workflow: WorkspaceWorkflow,
    ) -> Self {
        Self {
            database,
            directory,
            workspace_workflow,
        }
    }

    /// Provisions one verified sign-in, and when it matches the configured
    /// bootstrap Organization Owner with enabled Owner authority and the
    /// Organization has zero Workspaces, creates `General` with that User as
    /// designated Workspace Owner in the same transaction.
    ///
    /// # Errors
    ///
    /// Returns persistence, corrupt-data, Workspace, or Provider installation
    /// failures. Failure commits nothing.
    pub async fn provision_login(
        &self,
        login: VerifiedLogin<'_>,
    ) -> Result<LoginProvisioning, Error> {
        let occurred_at = login.occurred_at();
        let trace_id = TraceId::current_or_new();
        let mut transaction = self.database.begin().await?;
        let outcome = self
            .directory
            .provision_login_in_transaction(&mut transaction, login, trace_id.clone())
            .await?;
        let created = match &outcome {
            TransactionLogin::Provisioned {
                actor,
                bootstrap_owner: true,
                ..
            } if actor.organization_role() == Some(OrganizationRole::Owner) => {
                let display_name = WorkspaceDisplayName::parse(INITIAL_WORKSPACE_NAME)?;
                let context = ChangeContext::new(actor.clone(), occurred_at, trace_id);
                self.workspace_workflow
                    .create_if_organization_empty_in_transaction(
                        &mut transaction,
                        &context,
                        display_name,
                    )
                    .await?
            }
            _ => None,
        };
        let provisioned = outcome.finish(transaction).await?;
        if let Some(created) = created {
            let _workspace = self.workspace_workflow.finish_created(created).await;
        }
        Ok(provisioned)
    }
}
