//! Account connection commits against accepted Account identifier, authorization version and state.
//! Network work and Setup authorization stay outside runtime Accounts. Publication
//! alone may create an already-connected Account from an explicitly reviewed grant.
use super::{
    AccountModule, Authorization, AuthorizationId, AuthorizationState, CredentialMaterial,
    ProviderAccountId, TerminatedAuthorization, connection, event, expire, finish_authorization,
    intent, load_authorization, provider_contract, repository,
};
use crate::{Error, LifecycleAction, LifecycleOutcome, ProviderId};
use coral_catalog::{AuthenticationConfiguration, ProviderCredentialContract};
use coral_db::{Transaction, UnixNanos};
use coral_workspace::WorkspaceId;
use coral_workspace::{AuthoritySource, ChangeContext};
use uuid::Uuid;

/// Sealed credential ciphertext with any Secret References and token expiry
/// recorded beside it. Discarded together on expiry, consumption or challenge.
pub(super) struct SealedMaterial {
    pub(super) ciphertext: String,
    /// The stored Secret References, for material that names any.
    pub(super) secret_references: Option<String>,
    /// When the sealed access token expires, recorded beside the material.
    pub(super) token_expires_at: Option<UnixNanos>,
}

pub(super) struct AuthorizedAccount<'a> {
    pub(super) automatic_refresh: Option<bool>,
    pub(super) provider: &'a ProviderId,
    pub(super) id: ProviderAccountId,
    pub(super) generation: &'a str,
    pub(super) contract: &'a ProviderCredentialContract,
    pub(super) material: &'a SealedMaterial,
    pub(super) granted_scope: &'a str,
}

/// Publication joins this facet after validating the exact provisional grant.
pub(super) async fn create_account(
    tx: &mut Transaction<'_>,
    context: &ChangeContext,
    owner: &WorkspaceId,
    authority: AuthoritySource,
    caller: Option<&intent::Caller>,
    account: AuthorizedAccount<'_>,
) -> Result<(), Error> {
    repository::insert_account(tx, context, owner, caller, &account).await?;
    event(
        tx,
        context,
        owner,
        authority,
        LifecycleAction::AccountConnected,
        matches!(caller, Some(intent::Caller::User(_))),
        &account.id.to_string(),
        LifecycleOutcome::Succeeded,
    )
    .await
}

impl AccountModule {
    #[expect(
        clippy::too_many_lines,
        reason = "one terminal transaction validates and connects the exact accepted Account"
    )]
    pub(super) async fn complete(
        &self,
        context: &ChangeContext,
        owner: &WorkspaceId,
        id: AuthorizationId,
        material: CredentialMaterial,
    ) -> Result<Authorization, Error> {
        let mut tx = self.providers.database.begin().await?;
        let authority = self
            .scope_authority(&mut tx, context.actor(), owner)
            .await?;
        let provider = repository::authorization_provider(&mut tx, owner, id).await?;
        // Hold the Provider before the Authorization, so a concurrent
        // Provider change waits. A disabled Provider is held too, which
        // decides nothing: `provider_contract` below refuses it for an open
        // Authorization.
        crate::repository::current_provider(
            &mut tx,
            owner,
            crate::repository::ProviderKey::Id(&provider),
            coral_db::RowLock::Exclusive,
        )
        .await?;
        let mut row = load_authorization(&mut tx, owner, id).await?;
        self.check_authorization_actor(&mut tx, context.actor(), owner, &row)
            .await?;
        expire(&mut tx, context, owner, authority, &mut row).await?;
        if !row.is_open() {
            tx.commit().await?;
            return Ok(row.view());
        }
        match (&material, row.contract.authentication()) {
            (CredentialMaterial::Values(values), _) => super::check_values(&row.contract, values)?,
            // The caller checked the fields' values against this contract when it
            // read them. A contract that changed since ends the Authorization below.
            (CredentialMaterial::Fields { references, .. }, _) => {
                self.admit_references_in_transaction(&mut tx, owner, &row, references)
                    .await?;
            }
            (
                CredentialMaterial::OAuth(_),
                AuthenticationConfiguration::OAuthAuthorizationCode { .. }
                | AuthenticationConfiguration::OAuthDeviceCode { .. },
            ) if row.state() == AuthorizationState::Exchanging => {}
            _ => return Err(Error::AccountInput),
        }
        if let Some(intent::Caller::Agent(agent)) = row.intent.caller() {
            self.providers
                .workspaces
                .agent_in_transaction(&mut tx, owner, &agent)
                .await?;
        }
        if provider_contract(&mut tx, owner, &provider).await? != row.contract {
            finish_authorization(
                &mut tx,
                context,
                owner,
                authority,
                &mut row,
                TerminatedAuthorization::Canceled,
                Some("configuration_changed"),
            )
            .await?;
            tx.commit().await?;
            return Ok(row.view());
        }
        let access = crate::access::exact_in_transaction(&mut tx, owner, &provider)
            .await?
            .ok_or(Error::ProviderNotFound)?;
        let expected_route = match &row.intent.caller {
            Some(_) => access.credential_route() == crate::CredentialRoute::Caller,
            None => access.credential_route() == crate::CredentialRoute::Fixed,
        };
        if access.version() != row.intent.provider_account_setting_version || !expected_route {
            finish_authorization(
                &mut tx,
                context,
                owner,
                authority,
                &mut row,
                TerminatedAuthorization::Failed,
                Some("configuration_changed"),
            )
            .await?;
            tx.commit().await?;
            return Ok(row.view());
        }
        let account =
            repository::scoped_account(&mut tx, owner, &provider, row.intent.caller.as_ref())
                .await?;
        let current = account.as_ref().is_some_and(|account| {
            account.id == row.intent.account
                && account.authorization_version == row.intent.authorization_version
                && (row.intent.kind == intent::ConnectionIntent::Replace
                    || account.is_disconnected())
        });
        if !current {
            finish_authorization(
                &mut tx,
                context,
                owner,
                authority,
                &mut row,
                TerminatedAuthorization::Failed,
                Some("authorization_failed"),
            )
            .await?;
            tx.commit().await?;
            return Ok(row.view());
        }
        let account = account.ok_or(Error::AccountRequired)?;
        let generation = Uuid::new_v4().to_string();
        let ciphertext = material.seal(&self.vault, &generation)?;
        let granted_scope = match &material {
            CredentialMaterial::OAuth(token) => Some(token.granted_scope()),
            CredentialMaterial::Values(_) | CredentialMaterial::Fields { .. } => None,
        };
        let automatic_refresh = match &material {
            CredentialMaterial::OAuth(token) => Some(
                token
                    .refresh_token
                    .as_ref()
                    .is_some_and(|value| !value.is_empty()),
            ),
            CredentialMaterial::Values(_) | CredentialMaterial::Fields { .. } => None,
        };
        let secret_references = match &material {
            CredentialMaterial::Fields { references, .. } => {
                Some(repository::encode_references(references)?)
            }
            CredentialMaterial::Values(_) | CredentialMaterial::OAuth(_) => None,
        };
        let sealed = SealedMaterial {
            ciphertext,
            secret_references,
            token_expires_at: material.token_expires_at(),
        };
        let authorized = AuthorizedAccount {
            automatic_refresh,
            provider: &provider,
            id: account.id,
            generation: &generation,
            contract: &row.contract,
            material: &sealed,
            granted_scope: granted_scope.as_deref().unwrap_or_default(),
        };
        if repository::connect_account(
            &mut tx,
            context,
            &account,
            &authorized,
            &row.intent.authorization_version,
            row.intent.kind,
        )
        .await?
            != 1
        {
            return Err(Error::AccountRequired);
        }
        if let Some(intent::Caller::User(user)) = row.intent.caller() {
            connection::satisfy_pending(
                &mut tx,
                context,
                &user,
                &access,
                account.id,
                &row.contract,
                authority,
            )
            .await?;
        }
        let action = if row.intent.kind == intent::ConnectionIntent::Replace {
            LifecycleAction::AccountReconnected
        } else {
            LifecycleAction::AccountConnected
        };
        event(
            &mut tx,
            context,
            owner,
            authority,
            action,
            row.is_user_caller(),
            &account.id.to_string(),
            LifecycleOutcome::Succeeded,
        )
        .await?;
        repository::succeed_authorization(
            &mut tx,
            owner,
            &row,
            account.id,
            granted_scope.as_deref(),
            automatic_refresh,
        )
        .await?;
        event(
            &mut tx,
            context,
            owner,
            authority,
            LifecycleAction::AccountAuthorizationCompleted,
            row.is_user_caller(),
            &id.to_string(),
            LifecycleOutcome::Succeeded,
        )
        .await?;
        row.transition_succeeded(
            account.id,
            granted_scope.unwrap_or_default(),
            automatic_refresh,
        );
        tx.commit().await?;
        Ok(row.view())
    }
}
