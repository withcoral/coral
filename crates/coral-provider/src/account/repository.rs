//! Account persistence. Every operation joins a supplied transaction; the domain
//! owns authorization, deadlines, credential work, lifecycle timing, and commit.

mod accounts;
mod encoding;
mod intent;
pub(super) use accounts::{ensure_account, scoped_account, scoped_account_locked};
pub(super) use encoding::{
    decode_device, decode_flow, decode_sealed_fields, decode_token, decode_values, encode_device,
    encode_flow, encode_references, encode_sealed_fields, encode_token, encode_values,
};

use super::connection::{LoadedConnection, PendingConnection};
use super::management::AccountInspection;
use super::state::{
    AuthorizationPhase, ConnectedAccount, LoadedAccount, LoadedAccountState, LoadedAuthorization,
    PendingAuthorizationFlow, RefreshLease, TerminatedAuthorization,
};
use super::{
    AuthorizationId, AuthorizationState, ConnectionRequest, ConnectionRequestId, ConnectionState,
    CredentialEvidence, CredentialSelection, ProviderAccountId,
};
use super::{AuthorizationReplay, AuthorizationRequest};
use crate::access::ProviderAccess;
use crate::{Error, ProviderId};
use coral_catalog::ProviderCredentialContract;
use coral_db::{Transaction, UnixNanos};
use coral_workspace::{Principal, PrincipalKind, UserId, WorkspaceId};
use sea_query::{Expr, ExprTrait as _, Iden, OnConflict, Query};

const fn authorization_state_storage(state: AuthorizationState) -> &'static str {
    match state {
        AuthorizationState::Pending => "pending",
        AuthorizationState::Exchanging => "exchanging",
        AuthorizationState::Succeeded => "succeeded",
        AuthorizationState::Failed => "failed",
        AuthorizationState::Canceled => "canceled",
        AuthorizationState::Expired => "expired",
    }
}

fn parse_authorization_state(value: &str) -> Result<AuthorizationState, Error> {
    match value {
        "pending" => Ok(AuthorizationState::Pending),
        "exchanging" => Ok(AuthorizationState::Exchanging),
        "succeeded" => Ok(AuthorizationState::Succeeded),
        "failed" => Ok(AuthorizationState::Failed),
        "canceled" => Ok(AuthorizationState::Canceled),
        "expired" => Ok(AuthorizationState::Expired),
        _ => Err(Error::CorruptData(
            "stored authorization state is not known".into(),
        )),
    }
}

impl TryFrom<String> for ConnectionState {
    type Error = Error;
    fn try_from(value: String) -> Result<Self, Error> {
        match value.as_str() {
            "pending" => Ok(Self::Pending),
            "connected" => Ok(Self::Connected),
            "declined" => Ok(Self::Declined),
            "expired" => Ok(Self::Expired),
            "route_changed" => Ok(Self::RouteChanged),
            "authorization_changed" => Ok(Self::AuthorizationChanged),
            _ => Err(Error::CorruptData(
                "stored connection state is not known".into(),
            )),
        }
    }
}
impl ConnectionState {
    const fn storage(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Connected => "connected",
            Self::Declined => "declined",
            Self::Expired => "expired",
            Self::RouteChanged => "route_changed",
            Self::AuthorizationChanged => "authorization_changed",
        }
    }
}

#[derive(Iden)]
enum ProviderAccountAuthorizations {
    Table,
    ActorUserId,
    AgentId,
    AuthorizationUrl,
    UserCode,
    ConnectionIntent,
    Contract,
    ExpiresAtUnixNanos,
    FailureCode,
    GrantedScope,
    AutomaticRefresh,
    Id,
    AccountId,
    ExpectedAccountId,
    ExpectedAuthorizationVersion,
    ProviderAccountSettingVersion,
    PrivateFlow,
    ProviderId,
    RequestContent,
    RequestId,
    State,
    UserId,
    WorkspaceId,
}

#[derive(Iden)]
enum ProviderAccounts {
    Table,
    AgentId,
    Contract,
    MaterialRevision,
    AuthorizationVersion,
    ConnectedAtUnixNanos,
    ConfiguredByUserId,
    EncryptedCredentials,
    GrantedScope,
    AutomaticRefresh,
    Id,
    ProviderId,
    RefreshAttemptId,
    RefreshDeadline,
    RequiresAuthorization,
    Retired,
    SecretReferences,
    TokenExpiresAtUnixNanos,
    UserId,
    WorkspaceId,
}

#[derive(Iden)]
pub(super) enum AccountConnectionRequests {
    Table,
    AccountId,
    AccountAuthorizationVersion,
    Contract,
    ContractKey,
    ExpiresAtUnixNanos,
    Id,
    ProviderAccountSettingVersion,
    ProviderId,
    ResolvedAccountAuthorizationVersion,
    State,
    UserId,
    WorkspaceId,
}

#[derive(Iden)]
enum ProviderAccountAuthorizationRequests {
    Table,
    WorkspaceId,
    RequestId,
}

fn lost_account_scope(lost: &coral_workspace::LostWorkspaceAccess) -> sea_query::Expr {
    let principal = lost.principal();
    let caller = match principal.kind() {
        PrincipalKind::Agent => ProviderAccounts::AgentId,
        PrincipalKind::User => ProviderAccounts::UserId,
    };
    Expr::col(ProviderAccounts::WorkspaceId)
        .eq(lost.workspace_id().to_string())
        .and(Expr::col(caller).eq(principal.id().as_str()))
}

pub(super) async fn access_authorizations(
    tx: &mut Transaction<'_>,
    lost: &coral_workspace::LostWorkspaceAccess,
) -> Result<Vec<AuthorizationId>, Error> {
    let accounts = lost_account_scope(lost);
    let target = match lost.principal().kind() {
        PrincipalKind::User => {
            Expr::col(ProviderAccountAuthorizations::ActorUserId).eq(lost.principal().id().as_str())
        }
        PrincipalKind::Agent => {
            Expr::col(ProviderAccountAuthorizations::AgentId).eq(lost.principal().id().as_str())
        }
    };
    let rows: Vec<(String,)> = tx
        .fetch_all(
            Query::select()
                .column(ProviderAccountAuthorizations::Id)
                .from(ProviderAccountAuthorizations::Table)
                .and_where(
                    Expr::col(ProviderAccountAuthorizations::WorkspaceId)
                        .eq(lost.workspace_id().to_string()),
                )
                .and_where(
                    target.or(Expr::col(ProviderAccountAuthorizations::ExpectedAccountId)
                        .in_subquery(
                            current_accounts()
                                .column(ProviderAccounts::Id)
                                .and_where(accounts)
                                .to_owned(),
                        )),
                )
                .and_where(
                    Expr::col(ProviderAccountAuthorizations::State)
                        .is_in(["pending", "exchanging"]),
                )
                .to_owned(),
        )
        .await?;
    rows.into_iter()
        .map(|(id,)| AuthorizationId::parse(&id))
        .collect()
}

pub(super) async fn access_accounts(
    tx: &mut Transaction<'_>,
    lost: &coral_workspace::LostWorkspaceAccess,
) -> Result<Vec<ProviderAccountId>, Error> {
    let scope = lost_account_scope(lost);
    let rows: Vec<(String,)> = tx
        .fetch_all(
            current_accounts()
                .column(ProviderAccounts::Id)
                .and_where(scope)
                .to_owned(),
        )
        .await?;
    rows.into_iter()
        .map(|(id,)| ProviderAccountId::parse(&id))
        .collect()
}

pub(super) async fn workspace_provider_open_authorizations(
    tx: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    provider: &ProviderId,
) -> Result<Vec<AuthorizationId>, Error> {
    let rows: Vec<(String,)> = tx
        .fetch_all(
            Query::select()
                .column(ProviderAccountAuthorizations::Id)
                .from(ProviderAccountAuthorizations::Table)
                .and_where(
                    Expr::col(ProviderAccountAuthorizations::WorkspaceId).eq(workspace.to_string()),
                )
                .and_where(
                    Expr::col(ProviderAccountAuthorizations::ProviderId).eq(provider.to_string()),
                )
                .and_where(
                    Expr::col(ProviderAccountAuthorizations::State)
                        .is_in(["pending", "exchanging"]),
                )
                .order_by(ProviderAccountAuthorizations::Id, sea_query::Order::Asc)
                .to_owned(),
        )
        .await?;
    rows.into_iter()
        .map(|(id,)| AuthorizationId::parse(&id))
        .collect()
}

/// Every current Account for one exact Workspace Provider, including private callers.
pub(super) async fn workspace_provider_accounts(
    tx: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    provider: &ProviderId,
) -> Result<Vec<LoadedAccount>, Error> {
    let rows: Vec<AccountRow> = tx
        .fetch_all(
            current_accounts()
                .columns(ACCOUNT_COLUMNS)
                .and_where(Expr::col(ProviderAccounts::WorkspaceId).eq(workspace.to_string()))
                .and_where(Expr::col(ProviderAccounts::ProviderId).eq(provider.to_string()))
                .order_by(ProviderAccounts::Id, sea_query::Order::Asc)
                .to_owned(),
        )
        .await?;
    rows.into_iter().map(AccountRow::decode).collect()
}

pub(super) async fn delete_account(
    tx: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    account: ProviderAccountId,
) -> Result<(), Error> {
    tx.execute(
        Query::delete()
            .from_table(ProviderAccounts::Table)
            .and_where(Expr::col(ProviderAccounts::Id).eq(account.to_string()))
            .and_where(Expr::col(ProviderAccounts::WorkspaceId).eq(workspace.to_string()))
            .to_owned(),
    )
    .await?;
    Ok(())
}

/// A deleted Provider can never accept another callback or reuse its slots.
/// Drop its already-retired fences without duplicating Account deletion events.
pub(super) async fn delete_retired_provider_accounts(
    tx: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    provider: &ProviderId,
) -> Result<(), Error> {
    tx.execute(
        Query::delete()
            .from_table(ProviderAccounts::Table)
            .and_where(Expr::col(ProviderAccounts::WorkspaceId).eq(workspace.to_string()))
            .and_where(Expr::col(ProviderAccounts::ProviderId).eq(provider.to_string()))
            .and_where(Expr::col(ProviderAccounts::Retired).eq(1_i64))
            .to_owned(),
    )
    .await?;
    Ok(())
}

pub(super) async fn retire_access_account(
    tx: &mut Transaction<'_>,
    lost: &coral_workspace::LostWorkspaceAccess,
    account: ProviderAccountId,
    version: &str,
) -> Result<(), Error> {
    let scope = lost_account_scope(lost);
    tx.execute(
        Query::update()
            .table(ProviderAccounts::Table)
            .values([
                (ProviderAccounts::Retired, Expr::val(1_i64)),
                (ProviderAccounts::EncryptedCredentials, Expr::val("")),
                (
                    ProviderAccounts::SecretReferences,
                    Expr::val(Option::<String>::None),
                ),
                (
                    ProviderAccounts::TokenExpiresAtUnixNanos,
                    Expr::val(Option::<UnixNanos>::None),
                ),
                (ProviderAccounts::AuthorizationVersion, Expr::val(version)),
                (ProviderAccounts::MaterialRevision, Expr::val(version)),
                (ProviderAccounts::RequiresAuthorization, Expr::val(1_i64)),
                (
                    ProviderAccounts::RefreshAttemptId,
                    Expr::val(Option::<String>::None),
                ),
                (
                    ProviderAccounts::RefreshDeadline,
                    Expr::val(Option::<UnixNanos>::None),
                ),
            ])
            .and_where(scope)
            .and_where(Expr::col(ProviderAccounts::Retired).eq(0_i64))
            .and_where(Expr::col(ProviderAccounts::Id).eq(account.to_string()))
            .to_owned(),
    )
    .await?;
    Ok(())
}

fn scope(owner: &WorkspaceId, column: impl sea_query::IntoColumnRef) -> sea_query::Expr {
    Expr::col(column).eq(owner.to_string())
}

/// All normal reads exclude offboarding fences. These records are not Accounts
/// that inspection, reconnect, refresh, or dispatch may select.
fn current_accounts() -> sea_query::SelectStatement {
    Query::select()
        .from(ProviderAccounts::Table)
        .and_where(Expr::col(ProviderAccounts::Retired).eq(0_i64))
        .to_owned()
}

const ACCOUNT_COLUMNS: [ProviderAccounts; 14] = [
    ProviderAccounts::Id,
    ProviderAccounts::ProviderId,
    ProviderAccounts::WorkspaceId,
    ProviderAccounts::MaterialRevision,
    ProviderAccounts::AuthorizationVersion,
    ProviderAccounts::Contract,
    ProviderAccounts::EncryptedCredentials,
    ProviderAccounts::SecretReferences,
    ProviderAccounts::UserId,
    ProviderAccounts::AgentId,
    ProviderAccounts::RequiresAuthorization,
    ProviderAccounts::RefreshAttemptId,
    ProviderAccounts::RefreshDeadline,
    ProviderAccounts::TokenExpiresAtUnixNanos,
];

pub(super) async fn load_authorization(
    tx: &mut Transaction<'_>,
    owner: &WorkspaceId,
    id: AuthorizationId,
) -> Result<LoadedAuthorization, Error> {
    // One caller at a time loads an authorization, and its writers wait: on
    // Postgres by this exclusive hold, on SQLite by the write transaction.
    let row: AuthorizationRow = tx
        .fetch_optional_locked(
            Query::select()
                .columns([
                    ProviderAccountAuthorizations::Id,
                    ProviderAccountAuthorizations::ProviderId,
                    ProviderAccountAuthorizations::ActorUserId,
                    ProviderAccountAuthorizations::State,
                    ProviderAccountAuthorizations::Contract,
                    ProviderAccountAuthorizations::AccountId,
                    ProviderAccountAuthorizations::AuthorizationUrl,
                    ProviderAccountAuthorizations::UserCode,
                    ProviderAccountAuthorizations::PrivateFlow,
                    ProviderAccountAuthorizations::ExpiresAtUnixNanos,
                    ProviderAccountAuthorizations::ExpectedAccountId,
                    ProviderAccountAuthorizations::ExpectedAuthorizationVersion,
                    ProviderAccountAuthorizations::ProviderAccountSettingVersion,
                    ProviderAccountAuthorizations::ConnectionIntent,
                    ProviderAccountAuthorizations::AgentId,
                    ProviderAccountAuthorizations::UserId,
                    ProviderAccountAuthorizations::FailureCode,
                    ProviderAccountAuthorizations::GrantedScope,
                    ProviderAccountAuthorizations::AutomaticRefresh,
                ])
                .from(ProviderAccountAuthorizations::Table)
                .and_where(scope(owner, ProviderAccountAuthorizations::WorkspaceId))
                .and_where(Expr::col(ProviderAccountAuthorizations::Id).eq(id.to_string()))
                .to_owned(),
            coral_db::RowLock::Exclusive,
        )
        .await?
        .ok_or(Error::AccountNotFound)?;
    row.decode()
}

pub(super) async fn shared_account(
    tx: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    provider: &ProviderId,
    id: ProviderAccountId,
) -> Result<LoadedAccount, Error> {
    let row: Option<AccountRow> = tx
        .fetch_optional(
            current_accounts()
                .columns(ACCOUNT_COLUMNS)
                .and_where(Expr::col(ProviderAccounts::UserId).is_null())
                .and_where(Expr::col(ProviderAccounts::AgentId).is_null())
                .and_where(Expr::col(ProviderAccounts::WorkspaceId).eq(workspace.to_string()))
                .and_where(Expr::col(ProviderAccounts::Id).eq(id.to_string()))
                .and_where(Expr::col(ProviderAccounts::ProviderId).eq(provider.to_string()))
                .to_owned(),
        )
        .await?;
    row.ok_or(Error::AccountRequired)?.decode()
}

pub(super) async fn user_account(
    tx: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    provider: &ProviderId,
    user: &UserId,
    id: ProviderAccountId,
) -> Result<LoadedAccount, Error> {
    let row: AccountRow = tx
        .fetch_optional(
            current_accounts()
                .columns(ACCOUNT_COLUMNS)
                .and_where(Expr::col(ProviderAccounts::WorkspaceId).eq(workspace.to_string()))
                .and_where(Expr::col(ProviderAccounts::UserId).eq(user.as_str()))
                .and_where(Expr::col(ProviderAccounts::ProviderId).eq(provider.to_string()))
                .and_where(Expr::col(ProviderAccounts::Id).eq(id.to_string()))
                .to_owned(),
        )
        .await?
        .ok_or(Error::AccountRequired)?;
    row.decode()
}

pub(super) async fn caller_account(
    tx: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    provider: &ProviderId,
    principal: &Principal,
    id: ProviderAccountId,
) -> Result<LoadedAccount, Error> {
    if principal.kind() == PrincipalKind::User {
        return user_account(
            tx,
            workspace,
            provider,
            &UserId::parse(principal.id().as_str())?,
            id,
        )
        .await;
    }
    let row: AccountRow = tx
        .fetch_optional(
            current_accounts()
                .columns(ACCOUNT_COLUMNS)
                .and_where(Expr::col(ProviderAccounts::WorkspaceId).eq(workspace.to_string()))
                .and_where(Expr::col(ProviderAccounts::AgentId).eq(principal.id().as_str()))
                .and_where(Expr::col(ProviderAccounts::ProviderId).eq(provider.to_string()))
                .and_where(Expr::col(ProviderAccounts::Id).eq(id.to_string()))
                .to_owned(),
        )
        .await?
        .ok_or(Error::AccountRequired)?;
    row.decode()
}

pub(super) async fn load_connection(
    tx: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    user: &UserId,
    id: ConnectionRequestId,
) -> Result<LoadedConnection, Error> {
    let row: ConnectionRow = tx
        .fetch_optional(
            Query::select()
                .columns([
                    AccountConnectionRequests::Id,
                    AccountConnectionRequests::ProviderAccountSettingVersion,
                    AccountConnectionRequests::ProviderId,
                    AccountConnectionRequests::Contract,
                    AccountConnectionRequests::AccountId,
                    AccountConnectionRequests::AccountAuthorizationVersion,
                    AccountConnectionRequests::ResolvedAccountAuthorizationVersion,
                    AccountConnectionRequests::State,
                    AccountConnectionRequests::ExpiresAtUnixNanos,
                ])
                .from(AccountConnectionRequests::Table)
                .and_where(
                    Expr::col(AccountConnectionRequests::WorkspaceId).eq(workspace.to_string()),
                )
                .and_where(Expr::col(AccountConnectionRequests::UserId).eq(user.as_str()))
                .and_where(Expr::col(AccountConnectionRequests::Id).eq(id.to_string()))
                .to_owned(),
        )
        .await?
        .ok_or(Error::AccountNotFound)?;
    row.decode()
}

fn account_scope(row: &LoadedAccount) -> sea_query::Expr {
    let workspace = Expr::col(ProviderAccounts::WorkspaceId).eq(row.workspace_id.to_string());
    workspace
        .and(Expr::col(ProviderAccounts::Retired).eq(0_i64))
        .and(Expr::col(ProviderAccounts::ProviderId).eq(row.provider_id.to_string()))
        .and(Expr::col(ProviderAccounts::Id).eq(row.id.to_string()))
}

pub(super) async fn hold_evidence(
    tx: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    provider: &ProviderId,
    evidence: &CredentialEvidence,
) -> Result<(), Error> {
    let allowed = match &evidence.selection {
        CredentialSelection::Fixed => Expr::col(ProviderAccounts::UserId)
            .is_null()
            .and(Expr::col(ProviderAccounts::AgentId).is_null())
            .and(Expr::col(ProviderAccounts::WorkspaceId).eq(workspace.to_string())),
        CredentialSelection::Caller { principal, .. }
            if principal.kind() == PrincipalKind::User =>
        {
            Expr::col(ProviderAccounts::UserId)
                .eq(principal.id().as_str())
                .and(Expr::col(ProviderAccounts::WorkspaceId).eq(workspace.to_string()))
        }
        CredentialSelection::Caller { principal, .. } => Expr::col(ProviderAccounts::WorkspaceId)
            .eq(workspace.to_string())
            .and(Expr::col(ProviderAccounts::AgentId).eq(principal.id().as_str())),
    };
    let _held: Option<(String,)> = tx
        .fetch_optional_locked(
            Query::select()
                .column(ProviderAccounts::MaterialRevision)
                .from(ProviderAccounts::Table)
                .and_where(allowed)
                .and_where(Expr::col(ProviderAccounts::Id).eq(evidence.account_id.to_string()))
                .and_where(Expr::col(ProviderAccounts::ProviderId).eq(provider.to_string()))
                .to_owned(),
            coral_db::RowLock::Exclusive,
        )
        .await?;
    Ok(())
}

pub(super) async fn reserve_authorization_request(
    tx: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    request_id: &crate::ManagementRequestId,
) -> Result<u64, Error> {
    Ok(tx
        .execute(
            Query::insert()
                .into_table(ProviderAccountAuthorizationRequests::Table)
                .columns([
                    ProviderAccountAuthorizationRequests::WorkspaceId,
                    ProviderAccountAuthorizationRequests::RequestId,
                ])
                .values_panic([
                    Expr::val(workspace.to_string()),
                    Expr::val(request_id.to_string()),
                ])
                .on_conflict(
                    sea_query::OnConflict::columns([
                        ProviderAccountAuthorizationRequests::WorkspaceId,
                        ProviderAccountAuthorizationRequests::RequestId,
                    ])
                    .do_nothing()
                    .to_owned(),
                )
                .to_owned(),
        )
        .await?)
}

/// Returns one exact principal's open workflows while the caller holds the
/// Provider lock. The domain settles deadlines before applying its pending cap.
pub(super) async fn principal_open_authorizations(
    tx: &mut Transaction<'_>,
    owner: &WorkspaceId,
    provider: &ProviderId,
    principal: &super::intent::AuthorizationPrincipal,
) -> Result<Vec<AuthorizationId>, Error> {
    let mut query = Query::select()
        .column(ProviderAccountAuthorizations::Id)
        .from(ProviderAccountAuthorizations::Table)
        .and_where(scope(owner, ProviderAccountAuthorizations::WorkspaceId))
        .and_where(Expr::col(ProviderAccountAuthorizations::ProviderId).eq(provider.to_string()))
        .and_where(Expr::col(ProviderAccountAuthorizations::State).is_in(["pending", "exchanging"]))
        .to_owned();
    match principal {
        super::intent::AuthorizationPrincipal::User(user) => {
            query.and_where(Expr::col(ProviderAccountAuthorizations::UserId).eq(user.as_str()));
        }
        super::intent::AuthorizationPrincipal::Agent(agent) => {
            query.and_where(Expr::col(ProviderAccountAuthorizations::AgentId).eq(agent.as_str()));
        }
        super::intent::AuthorizationPrincipal::Administrative(actor) => {
            query
                .and_where(Expr::col(ProviderAccountAuthorizations::UserId).is_null())
                .and_where(Expr::col(ProviderAccountAuthorizations::AgentId).is_null())
                .and_where(
                    Expr::col(ProviderAccountAuthorizations::ActorUserId).eq(actor.as_str()),
                );
        }
    }
    let rows: Vec<(String,)> = tx.fetch_all(query).await?;
    rows.into_iter()
        .map(|(id,)| AuthorizationId::parse(&id))
        .collect()
}

pub(super) async fn authorization_replay(
    tx: &mut Transaction<'_>,
    owner: &WorkspaceId,
    request_id: &crate::ManagementRequestId,
) -> Result<Option<AuthorizationReplay>, Error> {
    let row: Option<(String, String, String, String)> = tx
        .fetch_optional(
            Query::select()
                .columns([
                    ProviderAccountAuthorizations::Id,
                    ProviderAccountAuthorizations::ActorUserId,
                    ProviderAccountAuthorizations::ProviderId,
                    ProviderAccountAuthorizations::RequestContent,
                ])
                .from(ProviderAccountAuthorizations::Table)
                .and_where(scope(owner, ProviderAccountAuthorizations::WorkspaceId))
                .and_where(
                    Expr::col(ProviderAccountAuthorizations::RequestId).eq(request_id.to_string()),
                )
                .to_owned(),
        )
        .await?;
    row.map(|(id, user, provider, content)| {
        Ok(AuthorizationReplay {
            id: AuthorizationId::parse(&id)?,
            actor_user_id: UserId::parse(&user)?,
            provider_id: ProviderId::parse(&provider)?,
            request: encoding::decode_authorization_request(&content)?,
        })
    })
    .transpose()
}

pub(super) async fn insert_authorization(
    tx: &mut Transaction<'_>,
    owner: &WorkspaceId,
    request_id: &crate::ManagementRequestId,
    request: &AuthorizationRequest,
    row: &LoadedAuthorization,
) -> Result<(), Error> {
    let request_content = encoding::encode_authorization_request(request)?;
    let intent = intent::IntentColumns::encode(&row.intent);
    let (authorization_url, private_flow) = match &row.phase {
        AuthorizationPhase::Pending(PendingAuthorizationFlow::OAuthCode {
            authorization_url,
            sealed_flow,
        }) => (Some(authorization_url.as_str()), Some(sealed_flow.as_str())),
        AuthorizationPhase::Pending(
            PendingAuthorizationFlow::CredentialSubmission
            | PendingAuthorizationFlow::DeviceAwaitingCode,
        ) => (None, None),
        // Polling starts only after the device endpoint issues a code.
        _ => return Err(Error::Internal(crate::InternalFault::Encoding)),
    };
    tx.execute(
        Query::insert()
            .into_table(ProviderAccountAuthorizations::Table)
            .columns([
                ProviderAccountAuthorizations::Id,
                ProviderAccountAuthorizations::RequestId,
                ProviderAccountAuthorizations::RequestContent,
                ProviderAccountAuthorizations::WorkspaceId,
                ProviderAccountAuthorizations::ProviderId,
                ProviderAccountAuthorizations::ActorUserId,
                ProviderAccountAuthorizations::State,
                ProviderAccountAuthorizations::Contract,
                ProviderAccountAuthorizations::AuthorizationUrl,
                ProviderAccountAuthorizations::PrivateFlow,
                ProviderAccountAuthorizations::ExpiresAtUnixNanos,
                ProviderAccountAuthorizations::ExpectedAccountId,
                ProviderAccountAuthorizations::ExpectedAuthorizationVersion,
                ProviderAccountAuthorizations::ProviderAccountSettingVersion,
                ProviderAccountAuthorizations::ConnectionIntent,
                ProviderAccountAuthorizations::AgentId,
                ProviderAccountAuthorizations::UserId,
            ])
            .values_panic([
                Expr::val(row.id.to_string()),
                Expr::val(request_id.to_string()),
                Expr::val(request_content),
                Expr::val(Some(ToString::to_string(owner))),
                Expr::val(row.provider_id.to_string()),
                Expr::val(row.actor_user_id.to_string()),
                Expr::val(authorization_state_storage(AuthorizationState::Pending)),
                Expr::val(row.contract.to_storage()?),
                Expr::val(authorization_url),
                Expr::val(private_flow),
                Expr::val(row.expires_at),
                Expr::val(intent.expected_account_id),
                Expr::val(intent.expected_authorization_version),
                Expr::val(intent.provider_account_setting_version),
                Expr::val(intent.connection_intent),
                Expr::val(intent.agent_id),
                Expr::val(intent.user_id),
            ])
            .to_owned(),
    )
    .await?;
    Ok(())
}

pub(super) async fn insert_account(
    tx: &mut Transaction<'_>,
    context: &coral_workspace::ChangeContext,
    owner: &WorkspaceId,
    caller: Option<&super::intent::Caller>,
    account: &super::completion::AuthorizedAccount<'_>,
) -> Result<(), Error> {
    use super::intent::Caller;
    let (workspace, user, agent) = match caller {
        None => (Some(owner), None, None),
        Some(Caller::User(user)) => (Some(owner), Some(user), None),
        Some(Caller::Agent(agent)) => (Some(owner), None, Some(agent)),
    };
    tx.execute(
        Query::insert()
            .into_table(ProviderAccounts::Table)
            .columns([
                ProviderAccounts::Id,
                ProviderAccounts::WorkspaceId,
                ProviderAccounts::ProviderId,
                ProviderAccounts::MaterialRevision,
                ProviderAccounts::AuthorizationVersion,
                ProviderAccounts::ConnectedAtUnixNanos,
                ProviderAccounts::ConfiguredByUserId,
                ProviderAccounts::Contract,
                ProviderAccounts::EncryptedCredentials,
                ProviderAccounts::SecretReferences,
                ProviderAccounts::GrantedScope,
                ProviderAccounts::AutomaticRefresh,
                ProviderAccounts::TokenExpiresAtUnixNanos,
                ProviderAccounts::UserId,
                ProviderAccounts::AgentId,
            ])
            .values_panic([
                Expr::val(account.id.to_string()),
                Expr::val(workspace.map(ToString::to_string)),
                Expr::val(account.provider.to_string()),
                Expr::val(account.generation),
                Expr::val(account.generation),
                Expr::val(context.occurred_at()),
                Expr::val(context.actor().user_id().as_str()),
                Expr::val(account.contract.to_storage()?),
                Expr::val(account.material.ciphertext.as_str()),
                Expr::val(account.material.secret_references.as_deref()),
                Expr::val(account.granted_scope),
                Expr::val(account.automatic_refresh.map(i64::from)),
                Expr::val(account.material.token_expires_at),
                Expr::val(user.map(UserId::as_str)),
                Expr::val(agent.map(ToString::to_string)),
            ])
            .to_owned(),
    )
    .await?;
    Ok(())
}

pub(super) async fn succeed_authorization(
    tx: &mut Transaction<'_>,
    owner: &WorkspaceId,
    row: &LoadedAuthorization,
    account_id: ProviderAccountId,
    granted_scope: Option<&str>,
    automatic_refresh: Option<bool>,
) -> Result<(), Error> {
    tx.execute(
        Query::update()
            .table(ProviderAccountAuthorizations::Table)
            .values([
                (
                    ProviderAccountAuthorizations::AutomaticRefresh,
                    Expr::val(automatic_refresh.map(i64::from)),
                ),
                (
                    ProviderAccountAuthorizations::State,
                    Expr::val(authorization_state_storage(AuthorizationState::Succeeded)),
                ),
                (
                    ProviderAccountAuthorizations::GrantedScope,
                    Expr::val(granted_scope),
                ),
                (
                    ProviderAccountAuthorizations::AccountId,
                    Expr::val(account_id.to_string()),
                ),
                (
                    ProviderAccountAuthorizations::PrivateFlow,
                    Expr::val(Option::<String>::None),
                ),
            ])
            .and_where(scope(owner, ProviderAccountAuthorizations::WorkspaceId))
            .and_where(Expr::col(ProviderAccountAuthorizations::Id).eq(row.id.to_string()))
            .to_owned(),
    )
    .await?;
    Ok(())
}

pub(super) async fn end_authorization(
    tx: &mut Transaction<'_>,
    owner: &WorkspaceId,
    row: &LoadedAuthorization,
    outcome: TerminatedAuthorization,
    failure_code: Option<&str>,
) -> Result<(), Error> {
    tx.execute(
        Query::update()
            .table(ProviderAccountAuthorizations::Table)
            .values([
                (
                    ProviderAccountAuthorizations::State,
                    Expr::val(authorization_state_storage(outcome.as_state())),
                ),
                (
                    ProviderAccountAuthorizations::FailureCode,
                    Expr::val(failure_code),
                ),
                (
                    ProviderAccountAuthorizations::PrivateFlow,
                    Expr::val(Option::<String>::None),
                ),
            ])
            .and_where(scope(owner, ProviderAccountAuthorizations::WorkspaceId))
            .and_where(Expr::col(ProviderAccountAuthorizations::Id).eq(row.id.to_string()))
            .to_owned(),
    )
    .await?;
    Ok(())
}

pub(super) async fn start_exchange(
    tx: &mut Transaction<'_>,
    owner: &WorkspaceId,
    id: AuthorizationId,
) -> Result<(), Error> {
    tx.execute(
        Query::update()
            .table(ProviderAccountAuthorizations::Table)
            .value(
                ProviderAccountAuthorizations::State,
                authorization_state_storage(AuthorizationState::Exchanging),
            )
            .and_where(scope(owner, ProviderAccountAuthorizations::WorkspaceId))
            .and_where(Expr::col(ProviderAccountAuthorizations::Id).eq(id.to_string()))
            .to_owned(),
    )
    .await?;
    Ok(())
}

pub(super) async fn inspect_account(
    tx: &mut Transaction<'_>,
    owner: &WorkspaceId,
    provider: &ProviderId,
    caller: Option<&super::AccountCaller>,
) -> Result<Option<AccountInspection>, Error> {
    let predicate = match caller {
        Some(super::AccountCaller::User(user)) => Expr::col(ProviderAccounts::WorkspaceId)
            .eq(owner.to_string())
            .and(Expr::col(ProviderAccounts::UserId).eq(user.as_str())),
        Some(super::AccountCaller::Agent(agent)) => scope(owner, ProviderAccounts::WorkspaceId)
            .and(Expr::col(ProviderAccounts::AgentId).eq(agent.as_str())),
        None => scope(owner, ProviderAccounts::WorkspaceId)
            .and(Expr::col(ProviderAccounts::UserId).is_null())
            .and(Expr::col(ProviderAccounts::AgentId).is_null()),
    };
    let row: Option<AccountInspectionRow> = tx
        .fetch_optional(
            account_inspection_query()
                .and_where(Expr::col(ProviderAccounts::ProviderId).eq(provider.to_string()))
                .and_where(predicate)
                .order_by(ProviderAccounts::Id, sea_query::Order::Asc)
                .to_owned(),
        )
        .await?;
    row.map(AccountInspectionRow::decode).transpose()
}

fn account_inspection_query() -> sea_query::SelectStatement {
    current_accounts()
        .columns([
            ProviderAccounts::Id,
            ProviderAccounts::ConnectedAtUnixNanos,
            ProviderAccounts::ConfiguredByUserId,
            ProviderAccounts::Contract,
            ProviderAccounts::RequiresAuthorization,
            ProviderAccounts::GrantedScope,
            ProviderAccounts::AutomaticRefresh,
            ProviderAccounts::SecretReferences,
        ])
        // Decode the persistence tombstone without loading credential material,
        // private generations, or refresh bookkeeping into the inspection path.
        .expr_as(
            Expr::case(
                Expr::col(ProviderAccounts::EncryptedCredentials).eq(""),
                1_i64,
            )
            .finally(0_i64),
            sea_query::Alias::new("disconnected"),
        )
        .to_owned()
}

pub(super) async fn disconnect_account(
    tx: &mut Transaction<'_>,
    row: &LoadedAccount,
    generation: &str,
) -> Result<(), Error> {
    // Empty ciphertext is the persistence tombstone for an explicitly disconnected Account.
    // Advance generation and clear the refresh claim so an in-flight exchange cannot restore it.
    tx.execute(
        Query::update()
            .table(ProviderAccounts::Table)
            .values([
                (ProviderAccounts::EncryptedCredentials, Expr::val("")),
                (
                    ProviderAccounts::SecretReferences,
                    Expr::val(Option::<String>::None),
                ),
                (
                    ProviderAccounts::TokenExpiresAtUnixNanos,
                    Expr::val(Option::<UnixNanos>::None),
                ),
                (
                    ProviderAccounts::AuthorizationVersion,
                    Expr::val(generation),
                ),
                (ProviderAccounts::MaterialRevision, Expr::val(generation)),
                (ProviderAccounts::RequiresAuthorization, Expr::val(1_i64)),
                (
                    ProviderAccounts::RefreshAttemptId,
                    Expr::val(Option::<String>::None),
                ),
                (
                    ProviderAccounts::RefreshDeadline,
                    Expr::val(Option::<UnixNanos>::None),
                ),
            ])
            .and_where(account_scope(row))
            .to_owned(),
    )
    .await?;
    Ok(())
}

pub(super) async fn account_for_reconnect(
    tx: &mut Transaction<'_>,
    owner: &WorkspaceId,
    user: &UserId,
    provider: &ProviderId,
    id: ProviderAccountId,
) -> Result<LoadedAccount, Error> {
    let allowed = scope(owner, ProviderAccounts::WorkspaceId).and(
        Expr::col(ProviderAccounts::UserId)
            .is_null()
            .or(Expr::col(ProviderAccounts::UserId).eq(user.as_str())),
    );
    let row: AccountRow = tx
        .fetch_optional(
            current_accounts()
                .columns(ACCOUNT_COLUMNS)
                .and_where(allowed)
                .and_where(Expr::col(ProviderAccounts::ProviderId).eq(provider.to_string()))
                .and_where(Expr::col(ProviderAccounts::Id).eq(id.to_string()))
                .to_owned(),
        )
        .await?
        .ok_or(Error::AccountNotFound)?;
    row.decode()
}

pub(super) async fn connect_account(
    tx: &mut Transaction<'_>,
    context: &coral_workspace::ChangeContext,
    row: &LoadedAccount,
    authorized: &super::completion::AuthorizedAccount<'_>,
    expected_authorization: &str,
    kind: super::intent::ConnectionIntent,
) -> Result<u64, Error> {
    Ok(tx
        .execute(
            Query::update()
                .table(ProviderAccounts::Table)
                .values([
                    (
                        ProviderAccounts::AutomaticRefresh,
                        Expr::val(authorized.automatic_refresh.map(i64::from)),
                    ),
                    (
                        ProviderAccounts::MaterialRevision,
                        Expr::val(authorized.generation),
                    ),
                    (
                        ProviderAccounts::AuthorizationVersion,
                        Expr::val(authorized.generation),
                    ),
                    (
                        ProviderAccounts::ConnectedAtUnixNanos,
                        Expr::val(context.occurred_at()),
                    ),
                    (
                        ProviderAccounts::ConfiguredByUserId,
                        Expr::val(context.actor().user_id().as_str()),
                    ),
                    (
                        ProviderAccounts::Contract,
                        Expr::val(authorized.contract.to_storage()?),
                    ),
                    (
                        ProviderAccounts::EncryptedCredentials,
                        Expr::val(authorized.material.ciphertext.as_str()),
                    ),
                    (
                        ProviderAccounts::SecretReferences,
                        Expr::val(authorized.material.secret_references.as_deref()),
                    ),
                    (
                        ProviderAccounts::TokenExpiresAtUnixNanos,
                        Expr::val(authorized.material.token_expires_at),
                    ),
                    (ProviderAccounts::RequiresAuthorization, Expr::val(0_i64)),
                    (
                        ProviderAccounts::GrantedScope,
                        Expr::val(authorized.granted_scope),
                    ),
                    (
                        ProviderAccounts::RefreshAttemptId,
                        Expr::val(Option::<String>::None),
                    ),
                    (
                        ProviderAccounts::RefreshDeadline,
                        Expr::val(Option::<UnixNanos>::None),
                    ),
                ])
                .and_where(account_scope(row))
                .and_where(
                    Expr::col(ProviderAccounts::AuthorizationVersion).eq(expected_authorization),
                )
                .and_where(if kind == super::intent::ConnectionIntent::Initial {
                    Expr::col(ProviderAccounts::EncryptedCredentials).eq("")
                } else {
                    Expr::val(true)
                })
                .to_owned(),
        )
        .await?)
}

/// The Account still as `row` read it: the same authorization over the same
/// material. A reconnect, a disconnect, an access removal and a stored renewal
/// each move one of the two.
fn as_read(row: &LoadedAccount) -> sea_query::Expr {
    account_scope(row)
        .and(Expr::col(ProviderAccounts::AuthorizationVersion).eq(&row.authorization_version))
        .and(Expr::col(ProviderAccounts::MaterialRevision).eq(&row.material_revision))
}

/// Claims the refresh of the material `row` read, and reports whether this
/// caller took the claim. `row` was read without a hold, so the write itself
/// decides: it requires the Account still as `row` read it, usable, and with
/// no claim. Of the callers that read the same expired token, one takes the
/// claim. A caller whose read came before another's claim, stored renewal or
/// rejected refresh changes nothing.
pub(super) async fn claim_refresh(
    tx: &mut Transaction<'_>,
    row: &LoadedAccount,
    attempt: &str,
    deadline: UnixNanos,
) -> Result<bool, Error> {
    let claimed = tx
        .execute(
            Query::update()
                .table(ProviderAccounts::Table)
                .values([
                    (ProviderAccounts::RefreshAttemptId, Expr::val(attempt)),
                    (ProviderAccounts::RefreshDeadline, Expr::val(deadline)),
                ])
                .and_where(as_read(row))
                .and_where(Expr::col(ProviderAccounts::RequiresAuthorization).eq(0_i64))
                .and_where(Expr::col(ProviderAccounts::RefreshAttemptId).is_null())
                .to_owned(),
        )
        .await?;
    Ok(claimed == 1)
}

pub(super) async fn release_refresh(
    tx: &mut Transaction<'_>,
    row: &LoadedAccount,
    attempt: &str,
    now: UnixNanos,
) -> Result<u64, Error> {
    Ok(tx
        .execute(
            Query::update()
                .table(ProviderAccounts::Table)
                .values([
                    (
                        ProviderAccounts::RefreshAttemptId,
                        Expr::val(Option::<String>::None),
                    ),
                    (
                        ProviderAccounts::RefreshDeadline,
                        Expr::val(Option::<UnixNanos>::None),
                    ),
                ])
                .and_where(account_scope(row))
                .and_where(
                    Expr::col(ProviderAccounts::AuthorizationVersion)
                        .eq(&row.authorization_version),
                )
                .and_where(Expr::col(ProviderAccounts::MaterialRevision).eq(&row.material_revision))
                .and_where(Expr::col(ProviderAccounts::RefreshAttemptId).eq(attempt))
                .and_where(Expr::col(ProviderAccounts::RefreshDeadline).gt(now))
                .to_owned(),
        )
        .await?)
}

pub(super) async fn replace_refreshed_credentials(
    tx: &mut Transaction<'_>,
    row: &LoadedAccount,
    material_revision: &str,
    ciphertext: &str,
    granted_scope: &str,
    token_expires_at: Option<UnixNanos>,
) -> Result<(), Error> {
    tx.execute(
        Query::update()
            .table(ProviderAccounts::Table)
            .values([
                (
                    ProviderAccounts::MaterialRevision,
                    Expr::val(material_revision),
                ),
                (
                    ProviderAccounts::EncryptedCredentials,
                    Expr::val(ciphertext),
                ),
                (
                    ProviderAccounts::TokenExpiresAtUnixNanos,
                    Expr::val(token_expires_at),
                ),
                (ProviderAccounts::GrantedScope, Expr::val(granted_scope)),
            ])
            .and_where(account_scope(row))
            .to_owned(),
    )
    .await?;
    Ok(())
}

/// Marks an Account as needing a new authorization and clears its claim.
fn require_authorization() -> sea_query::UpdateStatement {
    Query::update()
        .table(ProviderAccounts::Table)
        .values([
            (ProviderAccounts::RequiresAuthorization, Expr::val(1_i64)),
            (
                ProviderAccounts::TokenExpiresAtUnixNanos,
                Expr::val(Option::<UnixNanos>::None),
            ),
            (
                ProviderAccounts::RefreshAttemptId,
                Expr::val(Option::<String>::None),
            ),
            (
                ProviderAccounts::RefreshDeadline,
                Expr::val(Option::<UnixNanos>::None),
            ),
        ])
        .to_owned()
}

/// For the caller that held the Account's refresh claim: [`release_refresh`]
/// changed its row earlier in this transaction.
pub(super) async fn mark_requires_authorization(
    tx: &mut Transaction<'_>,
    row: &LoadedAccount,
) -> Result<(), Error> {
    tx.execute(
        require_authorization()
            .and_where(account_scope(row))
            .to_owned(),
    )
    .await?;
    Ok(())
}

/// Ends the refresh claim `attempt`, which outlived its deadline, by marking
/// the Account as needing a new authorization, and reports whether it did.
/// `row` was read without a hold, so the write requires the Account still as
/// `row` read it, under that claim: a claim that its exchange released, or
/// that a reconnect or a disconnect cleared, changes nothing.
pub(super) async fn lapse_refresh(
    tx: &mut Transaction<'_>,
    row: &LoadedAccount,
    attempt: &str,
) -> Result<bool, Error> {
    let lapsed = tx
        .execute(
            require_authorization()
                .and_where(as_read(row))
                .and_where(Expr::col(ProviderAccounts::RefreshAttemptId).eq(attempt))
                .to_owned(),
        )
        .await?;
    Ok(lapsed == 1)
}

pub(super) async fn provider_pending_connections(
    tx: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    provider: &ProviderId,
) -> Result<Vec<(UserId, ConnectionRequestId)>, Error> {
    let rows: Vec<(String, String)> = tx
        .fetch_all(
            Query::select()
                .columns([
                    AccountConnectionRequests::UserId,
                    AccountConnectionRequests::Id,
                ])
                .from(AccountConnectionRequests::Table)
                .and_where(
                    Expr::col(AccountConnectionRequests::WorkspaceId).eq(workspace.to_string()),
                )
                .and_where(
                    Expr::col(AccountConnectionRequests::ProviderId).eq(provider.to_string()),
                )
                .and_where(
                    Expr::col(AccountConnectionRequests::State)
                        .eq(ConnectionState::Pending.storage()),
                )
                .order_by(AccountConnectionRequests::Id, sea_query::Order::Asc)
                .to_owned(),
        )
        .await?;
    rows.into_iter()
        .map(|(user, id)| Ok((UserId::parse(&user)?, ConnectionRequestId::parse(&id)?)))
        .collect()
}

pub(super) async fn pending_connections(
    tx: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    user: &UserId,
) -> Result<Vec<ConnectionRequestId>, Error> {
    let rows: Vec<(String,)> = tx
        .fetch_all(
            Query::select()
                .column(AccountConnectionRequests::Id)
                .from(AccountConnectionRequests::Table)
                .and_where(
                    Expr::col(AccountConnectionRequests::WorkspaceId).eq(workspace.to_string()),
                )
                .and_where(Expr::col(AccountConnectionRequests::UserId).eq(user.as_str()))
                .and_where(
                    Expr::col(AccountConnectionRequests::State)
                        .eq(ConnectionState::Pending.storage()),
                )
                .order_by(AccountConnectionRequests::Id, sea_query::Order::Asc)
                .to_owned(),
        )
        .await?;
    rows.into_iter()
        .map(|(id,)| ConnectionRequestId::parse(&id))
        .collect()
}

pub(super) async fn end_connection(
    tx: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    user: &UserId,
    row: &LoadedConnection,
    state: ConnectionState,
    account_authorization_version: Option<&str>,
) -> Result<u64, Error> {
    Ok(tx
        .execute(
            Query::update()
                .table(AccountConnectionRequests::Table)
                .values([
                    (AccountConnectionRequests::State, Expr::val(state.storage())),
                    (
                        AccountConnectionRequests::ResolvedAccountAuthorizationVersion,
                        Expr::val(account_authorization_version),
                    ),
                ])
                .and_where(
                    Expr::col(AccountConnectionRequests::WorkspaceId).eq(workspace.to_string()),
                )
                .and_where(Expr::col(AccountConnectionRequests::UserId).eq(user.as_str()))
                .and_where(Expr::col(AccountConnectionRequests::Id).eq(row.request.id.to_string()))
                .and_where(
                    Expr::col(AccountConnectionRequests::State)
                        .eq(ConnectionState::Pending.storage()),
                )
                .to_owned(),
        )
        .await?)
}

pub(super) async fn connection_history_exists(
    tx: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    user: &UserId,
    request: ConnectionRequestId,
) -> Result<bool, Error> {
    let row: Option<(String,)> = tx
        .fetch_optional(
            Query::select()
                .column(AccountConnectionRequests::Id)
                .from(AccountConnectionRequests::Table)
                .and_where(
                    Expr::col(AccountConnectionRequests::WorkspaceId).eq(workspace.to_string()),
                )
                .and_where(Expr::col(AccountConnectionRequests::UserId).eq(user.as_str()))
                .and_where(Expr::col(AccountConnectionRequests::Id).eq(request.to_string()))
                .to_owned(),
        )
        .await?;
    Ok(row.is_some())
}

pub(super) async fn pending_connection_by_id(
    tx: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    user: &UserId,
    request: ConnectionRequestId,
) -> Result<Option<PendingConnection>, Error> {
    let row: Option<(UnixNanos, String)> = tx
        .fetch_optional(
            pending_connection_statement(
                Expr::val(workspace.to_string()),
                Expr::val(user.as_str()),
                Expr::val(request.to_string()),
            )
            .column(AccountConnectionRequests::ProviderId)
            .to_owned(),
        )
        .await?;
    row.map(|(expires_at, provider)| {
        Ok(PendingConnection {
            provider_id: ProviderId::parse(&provider)?,
            expires_at,
        })
    })
    .transpose()
}

/// One request's deadline while it is recorded `pending`: a request past
/// its deadline stays pending until a holder records its expiry, so readers
/// show the recorded state beside the deadline.
pub(super) fn pending_connection_statement(
    workspace: sea_query::SimpleExpr,
    user: sea_query::SimpleExpr,
    request: sea_query::SimpleExpr,
) -> sea_query::SelectStatement {
    Query::select()
        .column(AccountConnectionRequests::ExpiresAtUnixNanos)
        .from(AccountConnectionRequests::Table)
        .and_where(Expr::col(AccountConnectionRequests::WorkspaceId).eq(workspace))
        .and_where(Expr::col(AccountConnectionRequests::UserId).eq(user))
        .and_where(Expr::col(AccountConnectionRequests::Id).eq(request))
        .and_where(
            Expr::col(AccountConnectionRequests::State).eq(ConnectionState::Pending.storage()),
        )
        .to_owned()
}

pub(super) async fn pending_connection(
    tx: &mut Transaction<'_>,
    target_provider: &ProviderAccess,
    user: &UserId,
    contract: &ProviderCredentialContract,
) -> Result<Option<ConnectionRequestId>, Error> {
    let workspace = target_provider.workspace_id();
    let contract_key = connection_contract_key(&contract.to_storage()?);
    let row: Option<(String,)> = tx
        .fetch_optional(
            Query::select()
                .column(AccountConnectionRequests::Id)
                .from(AccountConnectionRequests::Table)
                .and_where(
                    Expr::col(AccountConnectionRequests::WorkspaceId).eq(workspace.to_string()),
                )
                .and_where(
                    Expr::col(AccountConnectionRequests::ProviderId)
                        .eq(target_provider.id().to_string()),
                )
                .and_where(Expr::col(AccountConnectionRequests::UserId).eq(user.as_str()))
                .and_where(Expr::col(AccountConnectionRequests::ContractKey).eq(contract_key))
                .and_where(
                    Expr::col(AccountConnectionRequests::State)
                        .eq(ConnectionState::Pending.storage()),
                )
                .to_owned(),
        )
        .await?;
    row.map(|(id,)| ConnectionRequestId::parse(&id)).transpose()
}

/// Inserts the User's pending connection request and reports whether it
/// did: the unique pending index keeps the request another writer created
/// meanwhile, and the insert then changes nothing.
pub(super) async fn insert_connection(
    tx: &mut Transaction<'_>,
    target_provider: &ProviderAccess,
    id: ConnectionRequestId,
    contract: &ProviderCredentialContract,
    expires: UnixNanos,
    account: &LoadedAccount,
) -> Result<bool, Error> {
    let workspace = target_provider.workspace_id();
    let serialized = contract.to_storage()?;
    let contract_key = connection_contract_key(&serialized);
    let inserted = tx
        .execute_change(
            Query::insert()
                .into_table(AccountConnectionRequests::Table)
                .columns([
                    AccountConnectionRequests::Id,
                    AccountConnectionRequests::WorkspaceId,
                    AccountConnectionRequests::ProviderAccountSettingVersion,
                    AccountConnectionRequests::ProviderId,
                    AccountConnectionRequests::UserId,
                    AccountConnectionRequests::AccountId,
                    AccountConnectionRequests::AccountAuthorizationVersion,
                    AccountConnectionRequests::Contract,
                    AccountConnectionRequests::ContractKey,
                    AccountConnectionRequests::State,
                    AccountConnectionRequests::ExpiresAtUnixNanos,
                ])
                .values_panic([
                    Expr::val(id.to_string()),
                    Expr::val(workspace.to_string()),
                    Expr::val(target_provider.version()),
                    Expr::val(target_provider.id().to_string()),
                    Expr::val(account.user_id().ok_or(Error::AccountInput)?.as_str()),
                    Expr::val(account.id.to_string()),
                    Expr::val(&account.authorization_version),
                    Expr::val(serialized),
                    Expr::val(contract_key),
                    Expr::val(ConnectionState::Pending.storage()),
                    Expr::val(expires),
                ])
                .on_conflict(OnConflict::new().do_nothing().to_owned())
                .to_owned(),
        )
        .await?;
    Ok(inserted > 0)
}

fn connection_contract_key(serialized: &str) -> String {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    use sha2::{Digest as _, Sha256};
    URL_SAFE_NO_PAD.encode(Sha256::digest(serialized.as_bytes()))
}

/// A value that Coral stored. One that no longer parses is corrupt data, and
/// never the caller's input.
fn stored<T, E>(value: Result<T, E>, what: &'static str) -> Result<T, Error> {
    value.map_err(|_invalid| Error::CorruptData(format!("stored {what} is not valid")))
}

#[derive(sqlx::FromRow)]
struct AuthorizationRow {
    automatic_refresh: Option<i64>,
    id: String,
    provider_id: String,
    actor_user_id: String,
    state: String,
    contract: String,
    account_id: Option<String>,
    authorization_url: Option<String>,
    user_code: Option<String>,
    private_flow: Option<String>,
    expires_at_unix_nanos: UnixNanos,
    #[sqlx(flatten)]
    intent: intent::IntentColumns,
    failure_code: Option<String>,
    granted_scope: Option<String>,
}

fn decode_pending_authorization_flow(
    auth: &coral_catalog::AuthenticationConfiguration,
    authorization_url: Option<String>,
    user_code: Option<String>,
    private_flow: Option<String>,
) -> Result<PendingAuthorizationFlow, Error> {
    use coral_catalog::AuthenticationConfiguration;
    match auth {
        AuthenticationConfiguration::OAuthDeviceCode { .. } => match user_code {
            Some(user_code) => Ok(PendingAuthorizationFlow::DevicePolling {
                verification_uri: authorization_url.ok_or_else(|| {
                    Error::CorruptData("device sign-in holds no verification URI".into())
                })?,
                user_code,
                sealed_flow: private_flow.ok_or_else(|| {
                    Error::CorruptData("device sign-in holds no stored flow".into())
                })?,
            }),
            None => Ok(PendingAuthorizationFlow::DeviceAwaitingCode),
        },
        AuthenticationConfiguration::OAuthAuthorizationCode { .. } => {
            Ok(PendingAuthorizationFlow::OAuthCode {
                authorization_url: authorization_url.ok_or_else(|| {
                    Error::CorruptData("OAuth sign-in holds no authorization URL".into())
                })?,
                sealed_flow: private_flow.ok_or_else(|| {
                    Error::CorruptData("OAuth sign-in holds no stored flow".into())
                })?,
            })
        }
        _ => Ok(PendingAuthorizationFlow::CredentialSubmission),
    }
}

impl AuthorizationRow {
    fn decode(self) -> Result<LoadedAuthorization, Error> {
        use coral_catalog::AuthenticationConfiguration;

        let actor_user_id = stored(
            coral_workspace::UserId::parse(&self.actor_user_id),
            "authorization User id",
        )?;
        let intent = self.intent.decode(&actor_user_id)?;
        let id = stored(AuthorizationId::parse(&self.id), "authorization id")?;
        let provider_id = stored(ProviderId::parse(&self.provider_id), "Provider id")?;
        let state = parse_authorization_state(&self.state)?;
        let contract = stored(
            ProviderCredentialContract::from_storage(&self.contract),
            "credential contract",
        )?;
        let account_id = stored(
            self.account_id
                .as_deref()
                .map(ProviderAccountId::parse)
                .transpose(),
            "Provider Account id",
        )?;
        let is_device = matches!(
            contract.authentication(),
            AuthenticationConfiguration::OAuthDeviceCode { .. }
        );
        let phase = match state {
            AuthorizationState::Pending => {
                AuthorizationPhase::Pending(decode_pending_authorization_flow(
                    contract.authentication(),
                    self.authorization_url,
                    self.user_code,
                    self.private_flow,
                )?)
            }
            AuthorizationState::Exchanging if is_device => AuthorizationPhase::DeviceTokenStaged {
                user_code: self.user_code,
                sealed_token: self.private_flow.ok_or_else(|| {
                    Error::CorruptData("device sign-in holds no stored flow".into())
                })?,
            },
            AuthorizationState::Exchanging => AuthorizationPhase::ExchangingCode,
            AuthorizationState::Succeeded => AuthorizationPhase::Succeeded {
                account_id: account_id.ok_or_else(|| {
                    Error::CorruptData("succeeded authorization holds no Account id".into())
                })?,
                granted_scope: self.granted_scope.unwrap_or_default(),
                automatic_refresh: self.automatic_refresh.map(|value| value != 0),
            },
            AuthorizationState::Failed => AuthorizationPhase::Ended {
                outcome: TerminatedAuthorization::Failed,
                failure_code: self.failure_code,
            },
            AuthorizationState::Canceled => AuthorizationPhase::Ended {
                outcome: TerminatedAuthorization::Canceled,
                failure_code: self.failure_code,
            },
            AuthorizationState::Expired => AuthorizationPhase::Ended {
                outcome: TerminatedAuthorization::Expired,
                failure_code: self.failure_code,
            },
        };
        Ok(LoadedAuthorization {
            id,
            provider_id,
            actor_user_id,
            contract,
            expires_at: self.expires_at_unix_nanos,
            intent,
            phase,
        })
    }
}

#[derive(sqlx::FromRow)]
struct AccountInspectionRow {
    connected_at_unix_nanos: Option<UnixNanos>,
    configured_by_user_id: Option<String>,
    automatic_refresh: Option<i64>,
    id: String,
    contract: String,
    requires_authorization: i64,
    disconnected: i64,
    granted_scope: String,
    secret_references: Option<String>,
}

impl AccountInspectionRow {
    fn decode(self) -> Result<AccountInspection, Error> {
        Ok(AccountInspection {
            connected_at: self.connected_at_unix_nanos,
            configured_by_user_id: stored(
                self.configured_by_user_id
                    .as_deref()
                    .map(UserId::parse)
                    .transpose(),
                "configuring User id",
            )?,
            automatic_refresh: self.automatic_refresh.map(|value| value != 0),
            id: stored(ProviderAccountId::parse(&self.id), "Provider Account id")?,
            contract: stored(
                ProviderCredentialContract::from_storage(&self.contract),
                "credential contract",
            )?,
            requires_authorization: self.requires_authorization != 0,
            disconnected: self.disconnected != 0,
            granted_scope: self.granted_scope,
            // A reference that does not parse leaves no usable Account at dispatch.
            // Inspection still opens, so a Workspace Owner can reconnect it.
            secret_references: self
                .secret_references
                .as_deref()
                .and_then(|stored| encoding::decode_references(stored).ok())
                .unwrap_or_default(),
        })
    }
}

#[derive(sqlx::FromRow)]
struct AccountRow {
    id: String,
    provider_id: String,
    workspace_id: String,
    material_revision: String,
    authorization_version: String,
    contract: String,
    encrypted_credentials: String,
    secret_references: Option<String>,
    user_id: Option<String>,
    agent_id: Option<String>,
    requires_authorization: i64,
    refresh_attempt_id: Option<String>,
    refresh_deadline: Option<UnixNanos>,
    token_expires_at_unix_nanos: Option<UnixNanos>,
}

/// An Account's Secret References as stored, not yet decoded.
pub(super) struct StoredReferences(String);

impl StoredReferences {
    /// Each field's reference, by field name.
    /// # Errors
    /// Rejects a value that is not a set of valid references.
    pub(super) fn decode(
        &self,
    ) -> Result<std::collections::BTreeMap<String, coral_credentials::SecretReference>, Error> {
        encoding::decode_references(&self.0)
    }
}

impl AccountRow {
    fn decode(self) -> Result<LoadedAccount, Error> {
        let id = stored(ProviderAccountId::parse(&self.id), "Provider Account id")?;
        let provider_id = stored(ProviderId::parse(&self.provider_id), "Provider id")?;
        let workspace_id = stored(WorkspaceId::parse(&self.workspace_id), "Workspace id")?;
        let contract = stored(
            ProviderCredentialContract::from_storage(&self.contract),
            "credential contract",
        )?;
        let user_id = stored(
            self.user_id
                .as_deref()
                .map(coral_workspace::UserId::parse)
                .transpose(),
            "Account User id",
        )?;
        let agent_id = stored(
            self.agent_id
                .as_deref()
                .map(coral_workspace::PrincipalId::parse)
                .transpose(),
            "Account Agent id",
        )?;
        let caller = match (user_id, agent_id) {
            (None, None) => None,
            (Some(user), None) => Some(super::intent::Caller::User(user)),
            (None, Some(agent)) => Some(super::intent::Caller::Agent(agent)),
            (Some(_), Some(_)) => {
                return Err(Error::CorruptData(
                    "stored Account names both a User and an Agent".into(),
                ));
            }
        };
        let state = if self.encrypted_credentials.is_empty() {
            LoadedAccountState::Disconnected
        } else if self.requires_authorization != 0 {
            LoadedAccountState::RequiresAuthorization
        } else {
            LoadedAccountState::Connected(Box::new(ConnectedAccount {
                contract,
                encrypted_credentials: self.encrypted_credentials,
                secret_references: self.secret_references.map(StoredReferences),
                token_expires_at: self.token_expires_at_unix_nanos,
                refresh: match self.refresh_attempt_id {
                    Some(attempt_id) => RefreshLease::Claimed {
                        attempt_id,
                        deadline: self.refresh_deadline,
                    },
                    None => RefreshLease::Idle,
                },
            }))
        };
        Ok(LoadedAccount {
            id,
            provider_id,
            workspace_id,
            caller,
            material_revision: self.material_revision,
            authorization_version: self.authorization_version,
            state,
        })
    }
}

#[derive(sqlx::FromRow)]
struct ConnectionRow {
    id: String,
    provider_account_setting_version: i64,
    provider_id: String,
    contract: String,
    account_id: String,
    account_authorization_version: String,
    resolved_account_authorization_version: Option<String>,
    state: String,
    expires_at_unix_nanos: UnixNanos,
}

impl ConnectionRow {
    fn decode(self) -> Result<LoadedConnection, Error> {
        Ok(LoadedConnection {
            request: ConnectionRequest {
                id: stored(
                    ConnectionRequestId::parse(&self.id),
                    "connection request id",
                )?,
                provider_id: stored(ProviderId::parse(&self.provider_id), "Provider id")?,
                state: ConnectionState::try_from(self.state)?,
                expires_at: self.expires_at_unix_nanos,
            },
            provider_account_setting_version: self.provider_account_setting_version,
            contract: stored(
                ProviderCredentialContract::from_storage(&self.contract),
                "credential contract",
            )?,
            account_id: stored(
                ProviderAccountId::parse(&self.account_id),
                "Provider Account id",
            )?,
            account_authorization_version: self.account_authorization_version,
            resolved_account_authorization_version: self.resolved_account_authorization_version,
        })
    }
}

/// A locked, owner-authorized Workspace Provider's open flows.
pub(super) async fn provider_open_authorizations(
    tx: &mut Transaction<'_>,
    owner: &WorkspaceId,
    provider: &ProviderId,
) -> Result<Vec<(WorkspaceId, AuthorizationId)>, Error> {
    let mut query = Query::select();
    query
        .columns([
            ProviderAccountAuthorizations::WorkspaceId,
            ProviderAccountAuthorizations::Id,
        ])
        .from(ProviderAccountAuthorizations::Table)
        .and_where(Expr::col(ProviderAccountAuthorizations::ProviderId).eq(provider.to_string()))
        .and_where(
            Expr::col(ProviderAccountAuthorizations::State).is_in(["pending", "exchanging"]),
        );
    query.and_where(Expr::col(ProviderAccountAuthorizations::WorkspaceId).eq(owner.to_string()));
    let rows: Vec<(Option<String>, String)> = tx.fetch_all(query).await?;
    rows.into_iter()
        .map(|(workspace, id)| {
            Ok((
                match workspace {
                    Some(workspace) => stored(WorkspaceId::parse(&workspace), "Workspace id")?,
                    None => return Err(Error::CorruptData("Provider has no Workspace".into())),
                },
                stored(AuthorizationId::parse(&id), "authorization id")?,
            ))
        })
        .collect()
}

/// Reads immutable target evidence before any authorization row is locked.
pub(super) async fn authorization_provider(
    tx: &mut Transaction<'_>,
    owner: &WorkspaceId,
    id: AuthorizationId,
) -> Result<ProviderId, Error> {
    let row: Option<(String,)> = tx
        .fetch_optional(
            Query::select()
                .column(ProviderAccountAuthorizations::ProviderId)
                .from(ProviderAccountAuthorizations::Table)
                .and_where(scope(owner, ProviderAccountAuthorizations::WorkspaceId))
                .and_where(Expr::col(ProviderAccountAuthorizations::Id).eq(id.to_string()))
                .to_owned(),
        )
        .await?;
    ProviderId::parse(&row.ok_or(Error::AccountNotFound)?.0)
}

pub(super) async fn set_device(
    tx: &mut Transaction<'_>,
    owner: &WorkspaceId,
    id: AuthorizationId,
    device: &super::device::DeviceResponse,
    private: &str,
    expires: UnixNanos,
) -> Result<(), Error> {
    use ProviderAccountAuthorizations as C;
    tx.execute(
        Query::update()
            .table(C::Table)
            .value(C::UserCode, Some(device.user_code.clone()))
            .value(C::AuthorizationUrl, Some(device.verification_uri.clone()))
            .value(C::PrivateFlow, Some(private))
            .value(C::ExpiresAtUnixNanos, expires)
            .and_where(scope(owner, C::WorkspaceId))
            .and_where(Expr::col(C::Id).eq(id.to_string()))
            .and_where(Expr::col(C::State).eq("pending"))
            .to_owned(),
    )
    .await?;
    Ok(())
}

/// Persist a received device token before moving to crash-recoverable completion.
pub(super) async fn stage_device_token(
    tx: &mut Transaction<'_>,
    owner: &WorkspaceId,
    id: AuthorizationId,
    private: &str,
) -> Result<(), Error> {
    use ProviderAccountAuthorizations as C;
    let changed = tx
        .execute(
            Query::update()
                .table(C::Table)
                .value(C::State, "exchanging")
                .value(C::PrivateFlow, private)
                .and_where(scope(owner, C::WorkspaceId))
                .and_where(Expr::col(C::Id).eq(id.to_string()))
                .and_where(Expr::col(C::State).eq("pending"))
                .to_owned(),
        )
        .await?;
    if changed == 0 {
        return Err(Error::AccountInput);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        AccountInspectionRow, AccountRow, AuthorizationRow, ConnectionRow, Error, UnixNanos,
        intent::IntentColumns,
    };

    const ID: &str = "00000000-0000-4000-8000-000000000000";
    const WORKSPACE: &str = "0199f7a2-6a6e-7c3d-9a51-2f4e8b7d1c06";

    // Catches: a stored authorization that does not decode read as invalid
    // input from a caller, or as a database failure.
    #[test]
    fn a_stored_authorization_that_does_not_decode_is_corrupt_data() {
        type Break = fn(&mut AuthorizationRow);
        let row = || AuthorizationRow {
            automatic_refresh: None,
            id: ID.into(),
            provider_id: ID.into(),
            actor_user_id: "user:actor".into(),
            state: "pending".into(),
            contract: "none".into(),
            account_id: Some(ID.into()),
            authorization_url: None,
            user_code: None,
            private_flow: None,
            expires_at_unix_nanos: UnixNanos::new(0),
            intent: IntentColumns {
                expected_account_id: ID.into(),
                expected_authorization_version: "v1".into(),
                provider_account_setting_version: 1,
                connection_intent: "initial".into(),
                agent_id: None,
                user_id: Some("user:actor".into()),
            },
            failure_code: None,
            granted_scope: None,
        };
        row().decode().expect("a valid row decodes");
        let corrupt: [(&str, Break); 8] = [
            ("id", |row| row.id = "not-an-id".into()),
            ("provider id", |row| row.provider_id = "not-an-id".into()),
            ("actor", |row| row.actor_user_id = String::new()),
            ("state", |row| row.state = "unknown".into()),
            ("account id", |row| {
                row.account_id = Some("not-an-id".into());
            }),
            ("expected account", |row| {
                row.intent.expected_account_id = "not-an-id".into();
            }),
            ("caller agent", |row| {
                row.intent.user_id = None;
                row.intent.agent_id = Some(String::new());
            }),
            ("contract", |row| row.contract = "{".into()),
        ];
        for (field, break_it) in corrupt {
            let mut row = row();
            break_it(&mut row);
            assert!(
                matches!(row.decode(), Err(Error::CorruptData(_))),
                "{field}"
            );
        }
    }

    // Catches: a stored Account that does not decode read as invalid input.
    #[test]
    fn a_stored_account_that_does_not_decode_is_corrupt_data() {
        type Break = fn(&mut AccountRow);
        let row = || AccountRow {
            id: ID.into(),
            provider_id: ID.into(),
            workspace_id: WORKSPACE.into(),
            material_revision: "r1".into(),
            authorization_version: "v1".into(),
            contract: "none".into(),
            encrypted_credentials: "sealed".into(),
            secret_references: None,
            user_id: Some("user:holder".into()),
            agent_id: None,
            requires_authorization: 0,
            refresh_attempt_id: None,
            refresh_deadline: None,
            token_expires_at_unix_nanos: None,
        };
        row().decode().expect("a valid row decodes");
        let corrupt: [(&str, Break); 6] = [
            ("id", |row| row.id = "not-an-id".into()),
            ("provider id", |row| row.provider_id = "not-an-id".into()),
            ("workspace id", |row| row.workspace_id = "not-an-id".into()),
            ("user id", |row| row.user_id = Some(String::new())),
            ("agent id", |row| row.agent_id = Some(String::new())),
            ("contract", |row| row.contract = "{".into()),
        ];
        for (field, break_it) in corrupt {
            let mut row = row();
            break_it(&mut row);
            assert!(
                matches!(row.decode(), Err(Error::CorruptData(_))),
                "{field}"
            );
        }

        let inspection = |id: &str, configured_by: Option<&str>| AccountInspectionRow {
            connected_at_unix_nanos: None,
            configured_by_user_id: configured_by.map(str::to_owned),
            automatic_refresh: None,
            id: id.into(),
            contract: "none".into(),
            requires_authorization: 0,
            disconnected: 0,
            granted_scope: String::new(),
            secret_references: None,
        };
        inspection(ID, Some("user:owner"))
            .decode()
            .expect("a valid row decodes");
        for (field, row) in [
            ("id", inspection("not-an-id", None)),
            ("configuring user", inspection(ID, Some(""))),
        ] {
            assert!(
                matches!(row.decode(), Err(Error::CorruptData(_))),
                "{field}"
            );
        }
    }

    // Catches: a stored connection request that does not decode read as
    // invalid input from a caller, or as a database failure.
    #[test]
    fn a_stored_connection_request_that_does_not_decode_is_corrupt_data() {
        type Break = fn(&mut ConnectionRow);
        let row = || ConnectionRow {
            id: ID.into(),
            provider_account_setting_version: 1,
            provider_id: ID.into(),
            contract: "none".into(),
            account_id: ID.into(),
            account_authorization_version: "v1".into(),
            resolved_account_authorization_version: None,
            state: "pending".into(),
            expires_at_unix_nanos: UnixNanos::new(0),
        };
        row().decode().expect("a valid row decodes");
        let corrupt: [(&str, Break); 5] = [
            ("id", |row| row.id = "not-an-id".into()),
            ("provider id", |row| row.provider_id = "not-an-id".into()),
            ("account id", |row| row.account_id = "not-an-id".into()),
            ("state", |row| row.state = "unknown".into()),
            ("contract", |row| row.contract = "{".into()),
        ];
        for (field, break_it) in corrupt {
            let mut row = row();
            break_it(&mut row);
            assert!(
                matches!(row.decode(), Err(Error::CorruptData(_))),
                "{field}"
            );
        }
    }
}
