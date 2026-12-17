//! Refresh Grant persistence. Grants are deployment-level OAuth state: a
//! presented refresh token finds its grant by the token's digest, because the
//! token is a secret rather than an ID. Removal facets match the Workspace and
//! User they retire.
//!
//! Nothing observes these rows, so writes use `execute`, not `execute_change`:
//! a grant changing must not wake activity observers or Run waits.

use coral_db::{Database, QueryExecutor, RowLock, Transaction, UnixNanos};
use coral_workspace::{UserId, WorkspaceId};
use sea_query::{Expr, ExprTrait as _, Iden, Order, Query};

use super::{Scope, TokenRefusal, WorkspaceBinding};
use crate::PrivateAudience;

#[derive(Iden)]
enum Grants {
    #[iden = "oauth_refresh_grants"]
    Table,
    GrantId,
    UserId,
    ClientId,
    Resource,
    PrivateAudience,
    WorkspaceId,
    ScopedTokens,
    CreatedAtUnixNanos,
    ExpiresAtUnixNanos,
    Rotations,
}

#[derive(Iden)]
enum Sessions {
    #[iden = "oauth_web_sessions"]
    Table,
    SessionDigest,
    GrantId,
    ExpiresAtUnixNanos,
}

#[derive(Iden)]
enum Tokens {
    #[iden = "oauth_refresh_tokens"]
    Table,
    TokenDigest,
    GrantId,
    ConsumedAtUnixNanos,
}

/// A presented Web Session and the grant it holds.
pub(super) struct PresentedSession {
    pub(super) grant_id: String,
    pub(super) scope: Scope,
    pub(super) expires_at: UnixNanos,
}

/// A presented refresh token's grant, and whether the token was spent.
pub(super) struct PresentedToken {
    pub(super) grant_id: String,
    pub(super) scope: Scope,
    pub(super) expires_at: UnixNanos,
    pub(super) consumed: bool,
}

#[derive(sqlx::FromRow)]
struct PresentedRow {
    grant_id: String,
    user_id: String,
    client_id: String,
    resource: String,
    private_audience: Option<String>,
    workspace_id: Option<String>,
    scoped_tokens: bool,
    expires_at_unix_nanos: UnixNanos,
    consumed_at_unix_nanos: Option<UnixNanos>,
}

impl PresentedRow {
    /// Decodes the row; a value no grant could have written names the corrupt
    /// field.
    fn decode_raw(self) -> Result<PresentedToken, &'static str> {
        let private_audience = match self.private_audience.as_deref() {
            Some(audience) => {
                Some(PrivateAudience::parse(audience).ok_or("corrupt_grant_audience")?)
            }
            None => None,
        };
        let corrupt_workspace = |_error| "corrupt_grant_workspace";
        Ok(PresentedToken {
            grant_id: self.grant_id,
            scope: Scope {
                user_id: UserId::parse(&self.user_id).map_err(|_error| "corrupt_grant_user")?,
                client_id: self.client_id,
                resource: self.resource,
                private_audience,
                workspace: match self.workspace_id.as_deref().map(WorkspaceId::parse) {
                    None => WorkspaceBinding::None,
                    Some(workspace) if self.scoped_tokens => {
                        WorkspaceBinding::InToken(workspace.map_err(corrupt_workspace)?)
                    }
                    Some(workspace) => {
                        WorkspaceBinding::ByUrl(workspace.map_err(corrupt_workspace)?)
                    }
                },
            },
            expires_at: self.expires_at_unix_nanos,
            consumed: self.consumed_at_unix_nanos.is_some(),
        })
    }

    /// Decodes the row; a value no grant could have written is corrupt.
    fn decode(self) -> Result<PresentedToken, TokenRefusal> {
        self.decode_raw().map_err(TokenRefusal::Corrupt)
    }
}

/// Logs the database's failure and reports it as storage that is unavailable.
pub(super) fn unavailable(error: &coral_db::Error) -> TokenRefusal {
    crate::database_failure(error, TokenRefusal::Unavailable)
}

#[derive(sqlx::FromRow)]
struct SessionRow {
    grant_id: String,
    user_id: String,
    client_id: String,
    resource: String,
    private_audience: Option<String>,
    workspace_id: Option<String>,
    scoped_tokens: bool,
    expires_at_unix_nanos: UnixNanos,
}

/// What reading a Web Session row found before authority checks.
pub(super) enum StoredSession {
    /// The row decoded into a Web Session and its Refresh Grant.
    Valid(PresentedSession),
    /// A column holds a value Coral could not have written.
    Corrupt(&'static str),
}

/// Reads the session a handle digest names and the grant it holds, without
/// holding a writer, preserving raw database and decode failures.
pub(super) async fn find_stored_session(
    executor: impl QueryExecutor,
    session_digest: &str,
) -> Result<Option<StoredSession>, coral_db::Error> {
    let row: Option<SessionRow> = executor
        .fetch_optional(
            Query::select()
                .columns([
                    (Grants::Table, Grants::GrantId),
                    (Grants::Table, Grants::UserId),
                    (Grants::Table, Grants::ClientId),
                    (Grants::Table, Grants::Resource),
                    (Grants::Table, Grants::PrivateAudience),
                    (Grants::Table, Grants::WorkspaceId),
                    (Grants::Table, Grants::ScopedTokens),
                ])
                .column((Sessions::Table, Sessions::ExpiresAtUnixNanos))
                .from(Sessions::Table)
                .inner_join(
                    Grants::Table,
                    Expr::col((Sessions::Table, Sessions::GrantId))
                        .equals((Grants::Table, Grants::GrantId)),
                )
                .and_where(Expr::col((Sessions::Table, Sessions::SessionDigest)).eq(session_digest))
                .to_owned(),
        )
        .await?;
    Ok(row.map(|row| {
        match (PresentedRow {
            grant_id: row.grant_id,
            user_id: row.user_id,
            client_id: row.client_id,
            resource: row.resource,
            private_audience: row.private_audience,
            workspace_id: row.workspace_id,
            scoped_tokens: row.scoped_tokens,
            expires_at_unix_nanos: row.expires_at_unix_nanos,
            consumed_at_unix_nanos: None,
        })
        .decode_raw()
        {
            Ok(token) => StoredSession::Valid(PresentedSession {
                grant_id: token.grant_id,
                scope: token.scope,
                expires_at: token.expires_at,
            }),
            Err(code) => StoredSession::Corrupt(code),
        }
    }))
}

/// Reads the session a handle digest names and the grant it holds, without
/// holding a writer.
pub(super) async fn find_session(
    executor: impl QueryExecutor,
    session_digest: &str,
) -> Result<Option<PresentedSession>, TokenRefusal> {
    match find_stored_session(executor, session_digest)
        .await
        .map_err(|error| unavailable(&error))?
    {
        None => Ok(None),
        Some(StoredSession::Valid(session)) => Ok(Some(session)),
        Some(StoredSession::Corrupt(code)) => Err(TokenRefusal::Corrupt(code)),
    }
}

pub(super) async fn insert_session(
    tx: &mut Transaction<'_>,
    session_digest: &str,
    grant_id: &str,
    expires_at: UnixNanos,
) -> Result<(), TokenRefusal> {
    tx.execute(
        Query::insert()
            .into_table(Sessions::Table)
            .columns([
                Sessions::SessionDigest,
                Sessions::GrantId,
                Sessions::ExpiresAtUnixNanos,
            ])
            .values_panic([session_digest.into(), grant_id.into(), expires_at.into()])
            .to_owned(),
    )
    .await
    .map_err(|error| unavailable(&error))?;
    Ok(())
}

/// Deletes up to `batch` of the grants whose Web Session expired, with the
/// session and its tokens.
pub(super) async fn purge_expired_sessions(
    tx: &mut Transaction<'_>,
    now: UnixNanos,
    batch: u64,
) -> Result<(), TokenRefusal> {
    tx.execute(
        Query::delete()
            .from_table(Grants::Table)
            .and_where(
                Expr::col(Grants::GrantId).in_subquery(
                    Query::select()
                        .column(Sessions::GrantId)
                        .from(Sessions::Table)
                        .and_where(Expr::col(Sessions::ExpiresAtUnixNanos).lte(now))
                        .order_by(Sessions::ExpiresAtUnixNanos, Order::Asc)
                        .limit(batch)
                        .to_owned(),
                ),
            )
            .to_owned(),
    )
    .await
    .map_err(|error| unavailable(&error))?;
    Ok(())
}

/// Reads the grant a token digest belongs to, without holding a writer.
pub(super) async fn find(
    database: &Database,
    token_digest: &str,
) -> Result<Option<PresentedToken>, TokenRefusal> {
    let row: Option<PresentedRow> = database
        .fetch_optional(
            Query::select()
                .columns([
                    (Grants::Table, Grants::GrantId),
                    (Grants::Table, Grants::UserId),
                    (Grants::Table, Grants::ClientId),
                    (Grants::Table, Grants::Resource),
                    (Grants::Table, Grants::PrivateAudience),
                    (Grants::Table, Grants::WorkspaceId),
                    (Grants::Table, Grants::ScopedTokens),
                    (Grants::Table, Grants::ExpiresAtUnixNanos),
                ])
                .column((Tokens::Table, Tokens::ConsumedAtUnixNanos))
                .from(Tokens::Table)
                .inner_join(
                    Grants::Table,
                    Expr::col((Tokens::Table, Tokens::GrantId))
                        .equals((Grants::Table, Grants::GrantId)),
                )
                .and_where(Expr::col((Tokens::Table, Tokens::TokenDigest)).eq(token_digest))
                .to_owned(),
        )
        .await
        .map_err(|error| unavailable(&error))?;
    row.map(PresentedRow::decode).transpose()
}

pub(super) async fn insert_grant(
    tx: &mut Transaction<'_>,
    grant_id: &str,
    scope: &Scope,
    created_at: UnixNanos,
    expires_at: UnixNanos,
) -> Result<(), TokenRefusal> {
    tx.execute(
        Query::insert()
            .into_table(Grants::Table)
            .columns([
                Grants::GrantId,
                Grants::UserId,
                Grants::ClientId,
                Grants::Resource,
                Grants::PrivateAudience,
                Grants::WorkspaceId,
                Grants::ScopedTokens,
                Grants::CreatedAtUnixNanos,
                Grants::ExpiresAtUnixNanos,
                Grants::Rotations,
            ])
            .values_panic([
                grant_id.into(),
                scope.user_id.as_str().into(),
                scope.client_id.clone().into(),
                scope.resource.clone().into(),
                scope
                    .private_audience
                    .map(|audience| audience.as_str().to_owned())
                    .into(),
                scope.workspace.authority().map(ToString::to_string).into(),
                scope.workspace.in_token().is_some().into(),
                created_at.into(),
                expires_at.into(),
                0_i64.into(),
            ])
            .to_owned(),
    )
    .await
    .map_err(|error| unavailable(&error))?;
    Ok(())
}

pub(super) async fn insert_token(
    tx: &mut Transaction<'_>,
    token_digest: &str,
    grant_id: &str,
) -> Result<(), TokenRefusal> {
    tx.execute(
        Query::insert()
            .into_table(Tokens::Table)
            .columns([Tokens::TokenDigest, Tokens::GrantId])
            .values_panic([token_digest.into(), grant_id.into()])
            .to_owned(),
    )
    .await
    .map_err(|error| unavailable(&error))?;
    Ok(())
}

/// Holds the User's live Reef Web Session through commit. Sign-out deletes
/// the grant, so it must either finish before this check or wait for the write.
/// # Errors
/// Returns a persistence error if the database cannot check the session.
pub async fn hold_web_session_in_transaction(
    tx: &mut Transaction<'_>,
    user: &UserId,
    session_digest: &str,
    now: UnixNanos,
) -> Result<bool, coral_db::Error> {
    use Grants as G;
    use Sessions as S;
    let session = Query::select()
        .column(S::GrantId)
        .from(S::Table)
        .and_where(Expr::col(S::SessionDigest).eq(session_digest))
        .and_where(Expr::col(S::ExpiresAtUnixNanos).gt(now))
        .to_owned();
    let held: Option<(i32,)> = tx
        .fetch_optional_locked(
            Query::select()
                .expr(Expr::val(1_i32))
                .from(G::Table)
                .and_where(Expr::col(G::GrantId).in_subquery(session))
                .and_where(Expr::col(G::UserId).eq(user.as_str()))
                .and_where(Expr::col(G::PrivateAudience).eq(PrivateAudience::Reef.as_str()))
                .and_where(Expr::col(G::ExpiresAtUnixNanos).gt(now))
                .to_owned(),
            coral_db::RowLock::Shared,
        )
        .await?;
    Ok(held.is_some())
}

/// Holds an unexpired grant's row until the commit; reports whether it exists.
pub(super) async fn hold_live_grant(
    tx: &mut Transaction<'_>,
    grant_id: &str,
    now: UnixNanos,
) -> Result<bool, TokenRefusal> {
    let held: Option<(i64,)> = tx
        .fetch_optional_locked(
            Query::select()
                .column(Grants::Rotations)
                .from(Grants::Table)
                .and_where(Expr::col(Grants::GrantId).eq(grant_id))
                .and_where(Expr::col(Grants::ExpiresAtUnixNanos).gt(now))
                .to_owned(),
            coral_db::RowLock::Exclusive,
        )
        .await
        .map_err(|error| unavailable(&error))?;
    Ok(held.is_some())
}

/// Spends a current token; reports whether this call spent it.
pub(super) async fn consume(
    tx: &mut Transaction<'_>,
    token_digest: &str,
    now: UnixNanos,
) -> Result<bool, TokenRefusal> {
    let rows = tx
        .execute(
            Query::update()
                .table(Tokens::Table)
                .value(Tokens::ConsumedAtUnixNanos, now)
                .and_where(Expr::col(Tokens::TokenDigest).eq(token_digest))
                .and_where(Expr::col(Tokens::ConsumedAtUnixNanos).is_null())
                .to_owned(),
        )
        .await
        .map_err(|error| unavailable(&error))?;
    Ok(rows == 1)
}

/// Counts one rotation unless the grant already rotated `limit` times.
pub(super) async fn record_rotation(
    tx: &mut Transaction<'_>,
    grant_id: &str,
    limit: i64,
) -> Result<bool, TokenRefusal> {
    let rows = tx
        .execute(
            Query::update()
                .table(Grants::Table)
                .value(Grants::Rotations, Expr::col(Grants::Rotations).add(1))
                .and_where(Expr::col(Grants::GrantId).eq(grant_id))
                .and_where(Expr::col(Grants::Rotations).lt(limit))
                .to_owned(),
        )
        .await
        .map_err(|error| unavailable(&error))?;
    Ok(rows == 1)
}

/// Deletes a grant with every token it issued.
pub(super) async fn delete_grant(
    tx: &mut Transaction<'_>,
    grant_id: &str,
) -> Result<(), TokenRefusal> {
    tx.execute(
        Query::delete()
            .from_table(Grants::Table)
            .and_where(Expr::col(Grants::GrantId).eq(grant_id))
            .to_owned(),
    )
    .await
    .map_err(|error| unavailable(&error))?;
    Ok(())
}

/// Deletes up to `batch` of the grants that expired longest ago, with their
/// tokens.
pub(super) async fn purge_expired(
    tx: &mut Transaction<'_>,
    now: UnixNanos,
    batch: u64,
) -> Result<(), TokenRefusal> {
    tx.execute(
        Query::delete()
            .from_table(Grants::Table)
            .and_where(
                Expr::col(Grants::GrantId).in_subquery(
                    Query::select()
                        .column(Grants::GrantId)
                        .from(Grants::Table)
                        .and_where(Expr::col(Grants::ExpiresAtUnixNanos).lte(now))
                        .order_by(Grants::ExpiresAtUnixNanos, Order::Asc)
                        .limit(batch)
                        .to_owned(),
                ),
            )
            .to_owned(),
    )
    .await
    .map_err(|error| unavailable(&error))?;
    Ok(())
}

/// Deletes the oldest grants a User holds through `client_id` until at most
/// `keep` remain.
pub(super) async fn evict_oldest(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    client_id: &str,
    keep: u64,
) -> Result<(), TokenRefusal> {
    let grants: Vec<(String,)> = tx
        .fetch_all(
            Query::select()
                .column(Grants::GrantId)
                .from(Grants::Table)
                .and_where(Expr::col(Grants::UserId).eq(user_id.as_str()))
                .and_where(Expr::col(Grants::ClientId).eq(client_id))
                .order_by(Grants::CreatedAtUnixNanos, Order::Desc)
                .order_by(Grants::GrantId, Order::Desc)
                .to_owned(),
        )
        .await
        .map_err(|error| unavailable(&error))?;
    let keep = usize::try_from(keep).unwrap_or(usize::MAX);
    let evicted: Vec<String> = grants.into_iter().skip(keep).map(|(id,)| id).collect();
    if evicted.is_empty() {
        return Ok(());
    }
    tx.execute(
        Query::delete()
            .from_table(Grants::Table)
            .and_where(Expr::col(Grants::GrantId).is_in(evicted))
            .to_owned(),
    )
    .await
    .map_err(|error| unavailable(&error))?;
    Ok(())
}

/// Holds an unexpired Web Session's grant row for `user_id` until the commit,
/// and returns its `(grant_id, session_expires_at)` when both the session and
/// its grant are unexpired at `now`.
pub(super) async fn hold_live_session_grant(
    tx: &mut Transaction<'_>,
    session_digest: &str,
    user_id: &UserId,
    now: UnixNanos,
) -> Result<Option<(String, UnixNanos)>, coral_db::Error> {
    let Some((grant_id,)): Option<(String,)> = tx
        .fetch_optional_locked(
            Query::select()
                .column(Grants::GrantId)
                .from(Grants::Table)
                .and_where(Expr::col(Grants::UserId).eq(user_id.as_str()))
                .and_where(Expr::col(Grants::ExpiresAtUnixNanos).gt(now))
                .and_where(
                    Expr::col(Grants::GrantId).in_subquery(
                        Query::select()
                            .column(Sessions::GrantId)
                            .from(Sessions::Table)
                            .and_where(Expr::col(Sessions::SessionDigest).eq(session_digest))
                            .and_where(Expr::col(Sessions::ExpiresAtUnixNanos).gt(now))
                            .to_owned(),
                    ),
                )
                .to_owned(),
            RowLock::Exclusive,
        )
        .await?
    else {
        return Ok(None);
    };
    let session_expiry: Option<(UnixNanos,)> = tx
        .fetch_optional(
            Query::select()
                .column(Sessions::ExpiresAtUnixNanos)
                .from(Sessions::Table)
                .and_where(Expr::col(Sessions::SessionDigest).eq(session_digest))
                .and_where(Expr::col(Sessions::GrantId).eq(&grant_id))
                .to_owned(),
        )
        .await?;
    Ok(session_expiry.map(|(expires_at,)| (grant_id, expires_at)))
}

/// Deletes every grant a User holds except `kept_grant_id`.
pub(super) async fn delete_user_grants_except(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    kept_grant_id: &str,
) -> Result<(), coral_db::Error> {
    tx.execute(
        Query::delete()
            .from_table(Grants::Table)
            .and_where(Expr::col(Grants::UserId).eq(user_id.as_str()))
            .and_where(Expr::col(Grants::GrantId).ne(kept_grant_id))
            .to_owned(),
    )
    .await?;
    Ok(())
}

/// Deletes every grant a User holds.
pub(super) async fn delete_user_grants(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
) -> Result<(), coral_db::Error> {
    tx.execute(
        Query::delete()
            .from_table(Grants::Table)
            .and_where(Expr::col(Grants::UserId).eq(user_id.as_str()))
            .to_owned(),
    )
    .await?;
    Ok(())
}

/// Deletes the grants a User holds that are scoped to one Workspace.
pub(super) async fn delete_workspace_grants(
    tx: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    user_id: &UserId,
) -> Result<(), coral_db::Error> {
    tx.execute(
        Query::delete()
            .from_table(Grants::Table)
            .and_where(Expr::col(Grants::WorkspaceId).eq(workspace_id.to_string()))
            .and_where(Expr::col(Grants::UserId).eq(user_id.as_str()))
            .to_owned(),
    )
    .await?;
    Ok(())
}
