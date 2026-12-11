//! The login workflow owns the transaction that provisions a verified sign-in
//! together with the Organization's initial `General` Workspace when the
//! bootstrap Organization Owner signs in to an Organization with zero
//! Workspaces.

use std::sync::Arc;

use coral_auth::{
    LoginProvisioning, LoginResolution, SignInCredentialJoin, TransactionCredentialJoin,
    TransactionLogin, TransactionLoginResolution, UserDirectory, VerifiedLogin,
};
use coral_db::{Database, Transaction, UnixNanos};
use coral_workspace::{
    AuthenticatedUser, ChangeContext, OrganizationRole, TraceId, UserId, WorkspaceDisplayName,
};

use crate::workspaces::CreatedWorkspace;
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
            } => {
                self.create_initial_workspace_if_eligible(
                    &mut transaction,
                    actor,
                    occurred_at,
                    trace_id,
                )
                .await?
            }
            _ => None,
        };
        let provisioned = outcome.finish(transaction).await?;
        self.finish_initial_workspace(created).await;
        Ok(provisioned)
    }

    /// Resolves one verified sign-in before offering the password-join page:
    /// pauses without writing when nobody matched or joined on verified email
    /// while some current member still holds a Sign-in Credential and no User
    /// Identifier, and otherwise completes provisioning (including initial
    /// `General` creation for the bootstrap Organization Owner).
    ///
    /// # Errors
    ///
    /// Returns persistence, corrupt-data, Workspace, or Provider installation
    /// failures. Failure commits nothing.
    pub async fn resolve_login(&self, login: VerifiedLogin<'_>) -> Result<LoginResolution, Error> {
        let occurred_at = login.occurred_at();
        let trace_id = TraceId::current_or_new();
        let mut transaction = self.database.begin().await?;
        let outcome = self
            .directory
            .resolve_login_in_transaction(&mut transaction, login, trace_id.clone())
            .await?;
        let created = match &outcome {
            TransactionLoginResolution::Completed(TransactionLogin::Provisioned {
                actor,
                bootstrap_owner: true,
                ..
            }) => {
                self.create_initial_workspace_if_eligible(
                    &mut transaction,
                    actor,
                    occurred_at,
                    trace_id,
                )
                .await?
            }
            _ => None,
        };
        let resolved = outcome.finish(transaction).await?;
        self.finish_initial_workspace(created).await;
        Ok(resolved)
    }

    /// Joins the current Organization Member `verified_user` holding `email`,
    /// a Sign-in Credential, and no User Identifier to `login` once the caller
    /// has checked their password, creating `General` in the same transaction
    /// when the joined User matches the bootstrap Organization Owner on an
    /// empty Organization.
    ///
    /// # Errors
    ///
    /// Returns persistence, corrupt-data, Workspace, or Provider installation
    /// failures. Failure commits nothing.
    pub async fn join_with_sign_in_credential(
        &self,
        login: VerifiedLogin<'_>,
        verified_user: &UserId,
        email: &str,
    ) -> Result<SignInCredentialJoin, Error> {
        let occurred_at = login.occurred_at();
        let trace_id = TraceId::current_or_new();
        let mut transaction = self.database.begin().await?;
        let outcome = self
            .directory
            .join_with_sign_in_credential_in_transaction(
                &mut transaction,
                login,
                verified_user,
                email,
                trace_id.clone(),
            )
            .await?;
        let created = match &outcome {
            TransactionCredentialJoin::Joined {
                actor,
                bootstrap_owner: true,
            } => {
                self.create_initial_workspace_if_eligible(
                    &mut transaction,
                    actor,
                    occurred_at,
                    trace_id,
                )
                .await?
            }
            _ => None,
        };
        let joined = outcome.finish(transaction).await?;
        self.finish_initial_workspace(created).await;
        Ok(joined)
    }

    async fn create_initial_workspace_if_eligible(
        &self,
        transaction: &mut Transaction<'_>,
        actor: &AuthenticatedUser,
        occurred_at: UnixNanos,
        trace_id: TraceId,
    ) -> Result<Option<CreatedWorkspace>, Error> {
        if actor.organization_role() != Some(OrganizationRole::Owner) {
            return Ok(None);
        }
        let display_name = WorkspaceDisplayName::parse(INITIAL_WORKSPACE_NAME)?;
        let context = ChangeContext::new(actor.clone(), occurred_at, trace_id);
        self.workspace_workflow
            .create_if_organization_empty_in_transaction(transaction, &context, display_name)
            .await
    }

    async fn finish_initial_workspace(&self, created: Option<CreatedWorkspace>) {
        if let Some(created) = created {
            let _workspace = self.workspace_workflow.finish_created(created).await;
        }
    }
}
