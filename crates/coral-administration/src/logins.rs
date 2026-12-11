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
        let (mut transaction, trace_id) = self.begin_login_transaction().await?;
        let outcome = self
            .directory
            .provision_login_in_transaction(&mut transaction, login, trace_id.clone())
            .await?;
        self.finish_login_transaction(transaction, outcome, occurred_at, trace_id)
            .await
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
        let (mut transaction, trace_id) = self.begin_login_transaction().await?;
        let outcome = self
            .directory
            .resolve_login_in_transaction(&mut transaction, login, trace_id.clone())
            .await?;
        self.finish_login_transaction(transaction, outcome, occurred_at, trace_id)
            .await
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
        let (mut transaction, trace_id) = self.begin_login_transaction().await?;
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
        self.finish_login_transaction(transaction, outcome, occurred_at, trace_id)
            .await
    }

    async fn begin_login_transaction(&self) -> Result<(Transaction<'_>, TraceId), Error> {
        let trace_id = TraceId::current_or_new();
        let transaction = self.database.begin().await?;
        Ok((transaction, trace_id))
    }

    async fn finish_login_transaction<O: LoginTransactionOutcome>(
        &self,
        mut transaction: Transaction<'_>,
        outcome: O,
        occurred_at: UnixNanos,
        trace_id: TraceId,
    ) -> Result<O::Output, Error> {
        let created = if let Some(actor) = outcome.bootstrap_owner() {
            self.create_initial_workspace_if_eligible(
                &mut transaction,
                actor,
                occurred_at,
                trace_id,
            )
            .await?
        } else {
            None
        };
        let finished = outcome.finish(transaction).await?;
        self.finish_initial_workspace(created).await;
        Ok(finished)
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

trait LoginTransactionOutcome: Sized {
    type Output;

    fn bootstrap_owner(&self) -> Option<&AuthenticatedUser>;

    async fn finish(self, transaction: Transaction<'_>) -> Result<Self::Output, coral_db::Error>;
}

impl LoginTransactionOutcome for TransactionLogin {
    type Output = LoginProvisioning;

    fn bootstrap_owner(&self) -> Option<&AuthenticatedUser> {
        match self {
            Self::Provisioned {
                actor,
                bootstrap_owner: true,
                ..
            } => Some(actor),
            _ => None,
        }
    }

    async fn finish(self, transaction: Transaction<'_>) -> Result<Self::Output, coral_db::Error> {
        Self::finish(self, transaction).await
    }
}

impl LoginTransactionOutcome for TransactionLoginResolution {
    type Output = LoginResolution;

    fn bootstrap_owner(&self) -> Option<&AuthenticatedUser> {
        match self {
            Self::Completed(login) => login.bootstrap_owner(),
            Self::UnjoinedSignInCredentialRemains => None,
        }
    }

    async fn finish(self, transaction: Transaction<'_>) -> Result<Self::Output, coral_db::Error> {
        Self::finish(self, transaction).await
    }
}

impl LoginTransactionOutcome for TransactionCredentialJoin {
    type Output = SignInCredentialJoin;

    fn bootstrap_owner(&self) -> Option<&AuthenticatedUser> {
        match self {
            Self::Joined {
                actor,
                bootstrap_owner: true,
            } => Some(actor),
            _ => None,
        }
    }

    async fn finish(self, transaction: Transaction<'_>) -> Result<Self::Output, coral_db::Error> {
        Self::finish(self, transaction).await
    }
}
