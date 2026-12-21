use coral_db::{QueryExecutor, Transaction, UnixNanos, Version};
use sea_query::{CaseStatement, Expr, ExprTrait as _, Iden, Order, Query};
use sqlx::FromRow;

use crate::list_query::{AgentCursor, AgentOrder, AgentQuery, AgentStatusFilter};
use crate::management_repository::{changed_at_version, row_metadata};
use crate::{
    Agent, AgentDisplayName, AgentRegistration, AgentRegistrationId, AgentState, Error, Principal,
    PrincipalId, PrincipalKind, ResourceMetadata, UserId, WorkspaceId, WorkspaceState,
};

#[derive(Iden)]
enum WorkspaceAgents {
    Table,
    Id,
    WorkspaceId,
    DisplayName,
    CreatedBy,
    Deleted,
    State,
    Version,
    CreatedAtUnixNanos,
    UpdatedAtUnixNanos,
}

#[derive(Iden)]
enum AgentRegistrations {
    Table,
    Id,
    WorkspaceId,
    AgentId,
    Enabled,
    ExpiresAtUnixNanos,
    CredentialVerifier,
    Version,
    CreatedAtUnixNanos,
    UpdatedAtUnixNanos,
}

pub(super) async fn has_creator(
    tx: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    user: &UserId,
) -> Result<bool, Error> {
    let row: Option<(String,)> = tx
        .fetch_optional(
            Query::select()
                .column(WorkspaceAgents::Id)
                .from(WorkspaceAgents::Table)
                .and_where(Expr::col(WorkspaceAgents::WorkspaceId).eq(workspace.to_string()))
                .and_where(Expr::col(WorkspaceAgents::CreatedBy).eq(user.as_str()))
                .limit(1)
                .to_owned(),
        )
        .await?;
    Ok(row.is_some())
}

#[derive(FromRow)]
struct AgentRow {
    id: String,
    workspace_id: String,
    display_name: String,
    created_by: String,
    state: String,
    version: i64,
    created_at_unix_nanos: Option<UnixNanos>,
    updated_at_unix_nanos: Option<UnixNanos>,
}

impl AgentRow {
    /// The Agent with the concurrency metadata its row holds. The row of an
    /// Agent that a Coral from before the row kept its times created has
    /// none.
    fn decode(self) -> Result<(Agent, ResourceMetadata), Error> {
        let metadata = row_metadata(
            self.version,
            self.created_at_unix_nanos,
            self.updated_at_unix_nanos,
        )?;
        let principal_id = PrincipalId::parse(&self.id).map_err(|_parse_error| {
            Error::CorruptData("Agent row has invalid Principal identity".into())
        })?;
        let workspace_id = WorkspaceId::parse(&self.workspace_id).map_err(|_parse_error| {
            Error::CorruptData("Agent row has invalid Workspace identity".into())
        })?;
        let display_name = AgentDisplayName::parse(&self.display_name).map_err(|_parse_error| {
            Error::CorruptData("Agent row has invalid display name".into())
        })?;
        let created_by = UserId::parse(&self.created_by).map_err(|_parse_error| {
            Error::CorruptData("Agent row has invalid creator User identity".into())
        })?;
        let agent = Agent {
            principal: Principal::from_parts(principal_id, PrincipalKind::Agent),
            workspace_id,
            display_name,
            created_by,
            state: AgentState::from_storage_str(&self.state)?,
        };
        Ok((agent, metadata))
    }
}

#[derive(FromRow)]
struct RegistrationRow {
    id: String,
    workspace_id: String,
    agent_id: String,
    enabled: i64,
    expires_at_unix_nanos: Option<UnixNanos>,
    version: i64,
    created_at_unix_nanos: Option<UnixNanos>,
    updated_at_unix_nanos: Option<UnixNanos>,
}

impl RegistrationRow {
    /// The Registration with the concurrency metadata its row holds, which
    /// has no times where a Coral from before the row kept them created it.
    fn decode(self) -> Result<(AgentRegistration, ResourceMetadata), Error> {
        let metadata = row_metadata(
            self.version,
            self.created_at_unix_nanos,
            self.updated_at_unix_nanos,
        )?;
        let id = AgentRegistrationId::parse(&self.id).map_err(|_parse_error| {
            Error::CorruptData("Agent Registration row has invalid identity".into())
        })?;
        let workspace_id = WorkspaceId::parse(&self.workspace_id).map_err(|_parse_error| {
            Error::CorruptData("Agent Registration row has invalid Workspace identity".into())
        })?;
        let agent_id = PrincipalId::parse(&self.agent_id).map_err(|_parse_error| {
            Error::CorruptData("Agent Registration row has invalid Agent identity".into())
        })?;
        let registration = AgentRegistration {
            id,
            workspace_id,
            agent_id,
            enabled: match self.enabled {
                0 => false,
                1 => true,
                _ => return Err(Error::CorruptData("invalid Registration state".to_string())),
            },
            expires_at: self.expires_at_unix_nanos,
        };
        Ok((registration, metadata))
    }

    /// The Registration alone, for a reader that takes no part in a change.
    fn registration(self) -> Result<AgentRegistration, Error> {
        self.decode().map(|(registration, _metadata)| registration)
    }
}

/// Creates the Agent and its Registration, each at the first version, with
/// `created_at` as the time of creation and of the last change.
pub(super) async fn insert(
    transaction: &mut Transaction<'_>,
    agent: &Agent,
    registration: &AgentRegistration,
    verifier: &str,
    created_at: UnixNanos,
) -> Result<(), Error> {
    transaction
        .execute(
            Query::insert()
                .into_table(WorkspaceAgents::Table)
                .columns([
                    WorkspaceAgents::Id,
                    WorkspaceAgents::WorkspaceId,
                    WorkspaceAgents::DisplayName,
                    WorkspaceAgents::CreatedBy,
                    WorkspaceAgents::State,
                    WorkspaceAgents::CreatedAtUnixNanos,
                    WorkspaceAgents::UpdatedAtUnixNanos,
                ])
                .values_panic([
                    Expr::val(agent.principal().id().as_str()),
                    Expr::val(agent.workspace_id().to_string()),
                    Expr::val(agent.display_name().as_str()),
                    Expr::val(agent.created_by().as_str()),
                    Expr::val(agent.state().as_storage_str()),
                    Expr::val(created_at),
                    Expr::val(created_at),
                ])
                .to_owned(),
        )
        .await?;
    transaction
        .execute(
            Query::insert()
                .into_table(AgentRegistrations::Table)
                .columns([
                    AgentRegistrations::Id,
                    AgentRegistrations::WorkspaceId,
                    AgentRegistrations::AgentId,
                    AgentRegistrations::Enabled,
                    AgentRegistrations::ExpiresAtUnixNanos,
                    AgentRegistrations::CredentialVerifier,
                    AgentRegistrations::CreatedAtUnixNanos,
                    AgentRegistrations::UpdatedAtUnixNanos,
                ])
                .values_panic([
                    Expr::val(registration.id().to_string()),
                    Expr::val(registration.workspace_id().to_string()),
                    Expr::val(registration.agent_id().as_str()),
                    Expr::val(i64::from(registration.is_enabled())),
                    Expr::val(registration.expires_at()),
                    Expr::val(verifier),
                    Expr::val(created_at),
                    Expr::val(created_at),
                ])
                .to_owned(),
        )
        .await?;
    Ok(())
}

fn agents(workspace_id: &WorkspaceId) -> sea_query::SelectStatement {
    Query::select()
        .columns([
            WorkspaceAgents::Id,
            WorkspaceAgents::WorkspaceId,
            WorkspaceAgents::DisplayName,
            WorkspaceAgents::CreatedBy,
            WorkspaceAgents::State,
            WorkspaceAgents::Version,
            WorkspaceAgents::CreatedAtUnixNanos,
            WorkspaceAgents::UpdatedAtUnixNanos,
        ])
        .from(WorkspaceAgents::Table)
        .and_where(Expr::col(WorkspaceAgents::Deleted).eq(0))
        .and_where(Expr::col(WorkspaceAgents::WorkspaceId).eq(workspace_id.to_string()))
        .to_owned()
}

/// The Agents of one Workspace that are not deleted, each with its
/// concurrency metadata.
pub(super) async fn list(
    executor: impl QueryExecutor,
    workspace_id: &WorkspaceId,
) -> Result<Vec<(Agent, ResourceMetadata)>, Error> {
    let rows: Vec<AgentRow> = executor.fetch_all(agents(workspace_id)).await?;
    rows.into_iter().map(AgentRow::decode).collect()
}

/// One page of the Agents of one Workspace that are not deleted, ordered by id
/// in byte order, each with its concurrency metadata.
pub(super) async fn list_page(
    tx: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    request: &coral_db::PageRequest<PrincipalId>,
) -> Result<coral_db::Page<(Agent, ResourceMetadata), PrincipalId>, Error> {
    let key = coral_db::text_key_order(tx.system(), WorkspaceAgents::Id);
    let mut statement = agents(workspace_id);
    if let Some(after) = &request.after {
        statement.and_where(key.clone().gt(after.as_str()));
    }
    statement
        .order_by_expr(key, sea_query::Order::Asc)
        .limit(request.size.lookahead_limit());
    let rows: Vec<AgentRow> = tx.fetch_all(statement).await?;
    let decoded = rows
        .into_iter()
        .map(AgentRow::decode)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(coral_db::Page::from_lookahead(
        decoded,
        request.size,
        |(agent, _metadata)| agent.principal().id().clone(),
    ))
}

/// One sorted, filtered page of the Agents of one Workspace that are not
/// deleted, returning up to `query.size + 1` rows.
pub(super) async fn list_page_query(
    tx: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    workspace_state: WorkspaceState,
    now: UnixNanos,
    query: &AgentQuery,
) -> Result<Vec<(Agent, ResourceMetadata)>, Error> {
    if let Some(cursor) = &query.after
        && !cursor.matches_order(query.order)
    {
        return Err(Error::InvalidInput(
            "list cursor does not match requested order".to_string(),
        ));
    }
    let system = tx.system();
    let mut statement = Query::select();
    statement
        .columns([
            (WorkspaceAgents::Table, WorkspaceAgents::Id),
            (WorkspaceAgents::Table, WorkspaceAgents::WorkspaceId),
            (WorkspaceAgents::Table, WorkspaceAgents::DisplayName),
            (WorkspaceAgents::Table, WorkspaceAgents::CreatedBy),
            (WorkspaceAgents::Table, WorkspaceAgents::State),
            (WorkspaceAgents::Table, WorkspaceAgents::Version),
            (WorkspaceAgents::Table, WorkspaceAgents::CreatedAtUnixNanos),
            (WorkspaceAgents::Table, WorkspaceAgents::UpdatedAtUnixNanos),
        ])
        .from(WorkspaceAgents::Table)
        .and_where(
            Expr::col((WorkspaceAgents::Table, WorkspaceAgents::WorkspaceId))
                .eq(workspace_id.to_string()),
        )
        .and_where(Expr::col((WorkspaceAgents::Table, WorkspaceAgents::Deleted)).eq(0_i64));

    let needs_status = query.status.is_some()
        || matches!(query.order, AgentOrder::StatusAsc | AgentOrder::StatusDesc);
    if needs_status && workspace_state == WorkspaceState::Active {
        statement.inner_join(
            AgentRegistrations::Table,
            Expr::col((AgentRegistrations::Table, AgentRegistrations::WorkspaceId))
                .equals((WorkspaceAgents::Table, WorkspaceAgents::WorkspaceId))
                .and(
                    Expr::col((AgentRegistrations::Table, AgentRegistrations::AgentId))
                        .equals((WorkspaceAgents::Table, WorkspaceAgents::Id)),
                ),
        );
    }
    if matches!(
        query.order,
        AgentOrder::CreatorAsc | AgentOrder::CreatorDesc
    ) {
        crate::profile_repository::left_join(
            &mut statement,
            (WorkspaceAgents::Table, WorkspaceAgents::CreatedBy),
        );
    }
    let status_rank_expr = agent_status_rank_expr(needs_status, workspace_state, now);
    if let Some(status) = query.status {
        let wanted = match status {
            AgentStatusFilter::Blocked => 0_i64,
            AgentStatusFilter::Ready => 1_i64,
        };
        statement.and_where(status_rank_expr.clone().eq(wanted));
    }
    if let Some(needle) = query.query.as_deref() {
        statement.and_where(coral_db::ascii_contains(
            system,
            Expr::col((WorkspaceAgents::Table, WorkspaceAgents::DisplayName)),
            needle,
        ));
    }
    apply_agent_order_and_cursor(
        &mut statement,
        system,
        status_rank_expr,
        query.order,
        query.after.as_ref(),
    );
    statement.limit(query.size.lookahead_limit());
    let rows: Vec<AgentRow> = tx.fetch_all(statement).await?;
    rows.into_iter().map(AgentRow::decode).collect()
}

fn agent_status_rank_expr(
    needs_status: bool,
    workspace_state: WorkspaceState,
    now: UnixNanos,
) -> Expr {
    if !needs_status || workspace_state == WorkspaceState::Archived {
        return Expr::val(0_i64);
    }
    let ready = Expr::col((WorkspaceAgents::Table, WorkspaceAgents::State))
        .eq(AgentState::Enabled.as_storage_str())
        .and(Expr::col((AgentRegistrations::Table, AgentRegistrations::Enabled)).eq(1_i64))
        .and(
            Expr::col((
                AgentRegistrations::Table,
                AgentRegistrations::ExpiresAtUnixNanos,
            ))
            .is_null()
            .or(Expr::col((
                AgentRegistrations::Table,
                AgentRegistrations::ExpiresAtUnixNanos,
            ))
            .gt(now)),
        );
    CaseStatement::new()
        .case(ready, 1_i64)
        .finally(0_i64)
        .into()
}

fn apply_agent_order_and_cursor(
    statement: &mut sea_query::SelectStatement,
    system: coral_db::DatabaseSystem,
    status_rank_expr: Expr,
    order: AgentOrder,
    after: Option<&AgentCursor>,
) {
    let id_col = coral_db::text_key_order(system, (WorkspaceAgents::Table, WorkspaceAgents::Id));
    let name_expr = coral_db::ascii_lowercase_key(
        system,
        Expr::col((WorkspaceAgents::Table, WorkspaceAgents::DisplayName)),
    );
    match order {
        AgentOrder::AgentId => {
            if let Some(AgentCursor::AgentId(after_id)) = after {
                statement.and_where(id_col.clone().gt(after_id.as_str()));
            }
            statement.order_by_expr(id_col, Order::Asc);
        }
        AgentOrder::NameAsc | AgentOrder::NameDesc => {
            let dir = if order == AgentOrder::NameAsc {
                Order::Asc
            } else {
                Order::Desc
            };
            if let Some(AgentCursor::Name {
                name: after_name,
                agent_id: after_id,
            }) = after
            {
                statement.and_where(coral_db::keyset_after(&[
                    (name_expr.clone(), after_name.as_str().into(), dir.clone()),
                    (id_col.clone(), after_id.as_str().into(), Order::Asc),
                ]));
            }
            statement
                .order_by_expr(name_expr, dir)
                .order_by_expr(id_col, Order::Asc);
        }
        AgentOrder::StatusAsc | AgentOrder::StatusDesc => {
            let dir = if order == AgentOrder::StatusAsc {
                Order::Asc
            } else {
                Order::Desc
            };
            if let Some(AgentCursor::Status {
                status_rank,
                name: after_name,
                agent_id: after_id,
            }) = after
            {
                statement.and_where(coral_db::keyset_after(&[
                    (
                        status_rank_expr.clone(),
                        i64::from(*status_rank).into(),
                        dir.clone(),
                    ),
                    (name_expr.clone(), after_name.as_str().into(), Order::Asc),
                    (id_col.clone(), after_id.as_str().into(), Order::Asc),
                ]));
            }
            statement
                .order_by_expr(status_rank_expr, dir)
                .order_by_expr(name_expr, Order::Asc)
                .order_by_expr(id_col, Order::Asc);
        }
        AgentOrder::CreatorAsc | AgentOrder::CreatorDesc => {
            let dir = if order == AgentOrder::CreatorAsc {
                Order::Asc
            } else {
                Order::Desc
            };
            let has_no_name = crate::profile_repository::has_no_name_expr((
                WorkspaceAgents::Table,
                WorkspaceAgents::CreatedBy,
            ));
            let creator_label = crate::profile_repository::name_sort_label_expr(
                system,
                (WorkspaceAgents::Table, WorkspaceAgents::CreatedBy),
            );
            if let Some(AgentCursor::Creator {
                has_no_name: flag,
                creator_label: after_creator,
                name: after_name,
                agent_id: after_id,
            }) = after
            {
                statement.and_where(coral_db::keyset_after(&[
                    (has_no_name.clone(), i64::from(*flag).into(), Order::Asc),
                    (
                        creator_label.clone(),
                        after_creator.as_str().into(),
                        dir.clone(),
                    ),
                    (name_expr.clone(), after_name.as_str().into(), Order::Asc),
                    (id_col.clone(), after_id.as_str().into(), Order::Asc),
                ]));
            }
            statement
                .order_by_expr(has_no_name, Order::Asc)
                .order_by_expr(creator_label, dir)
                .order_by_expr(name_expr, Order::Asc)
                .order_by_expr(id_col, Order::Asc);
        }
    }
}

pub(super) async fn find(
    executor: impl QueryExecutor,
    workspace_id: &WorkspaceId,
    agent_id: &PrincipalId,
) -> Result<Agent, Error> {
    find_with_metadata(executor, workspace_id, agent_id)
        .await
        .map(|(agent, _metadata)| agent)
}

/// One Agent that is not deleted, with its concurrency metadata.
pub(super) async fn find_with_metadata(
    executor: impl QueryExecutor,
    workspace_id: &WorkspaceId,
    agent_id: &PrincipalId,
) -> Result<(Agent, ResourceMetadata), Error> {
    let row: Option<AgentRow> = executor
        .fetch_optional(
            agents(workspace_id)
                .and_where(Expr::col(WorkspaceAgents::Id).eq(agent_id.as_str()))
                .to_owned(),
        )
        .await?;
    row.ok_or(Error::AgentNotFound)?.decode()
}

pub(super) async fn history(
    tx: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    agent: &PrincipalId,
) -> Result<crate::AgentHistory, Error> {
    let row: Option<(String, i64)> = tx
        .fetch_optional(
            Query::select()
                .columns([WorkspaceAgents::DisplayName, WorkspaceAgents::Deleted])
                .from(WorkspaceAgents::Table)
                .and_where(Expr::col(WorkspaceAgents::WorkspaceId).eq(workspace.to_string()))
                .and_where(Expr::col(WorkspaceAgents::Id).eq(agent.as_str()))
                .to_owned(),
        )
        .await?;
    let (display_name, deleted) = row.ok_or(Error::AgentNotFound)?;
    Ok(crate::AgentHistory {
        id: agent.clone(),
        workspace: workspace.clone(),
        display_name: AgentDisplayName::parse(&display_name).map_err(|_parse_error| {
            Error::CorruptData("Agent row has invalid display name".into())
        })?,
        deleted: match deleted {
            0 => false,
            1 => true,
            _ => return Err(Error::CorruptData("invalid Agent deletion marker".into())),
        },
    })
}

fn registrations(workspace_id: &WorkspaceId) -> sea_query::SelectStatement {
    any_workspace_registrations()
        .and_where(Expr::col(AgentRegistrations::WorkspaceId).eq(workspace_id.to_string()))
        .to_owned()
}

/// Every Workspace's Registrations. Only [`registration_by_verifier_alone`] reads
/// this unscoped: authentication there finds out the Workspace.
fn any_workspace_registrations() -> sea_query::SelectStatement {
    Query::select()
        .columns([
            AgentRegistrations::Id,
            AgentRegistrations::WorkspaceId,
            AgentRegistrations::AgentId,
            AgentRegistrations::Enabled,
            AgentRegistrations::ExpiresAtUnixNanos,
            AgentRegistrations::Version,
            AgentRegistrations::CreatedAtUnixNanos,
            AgentRegistrations::UpdatedAtUnixNanos,
        ])
        .from(AgentRegistrations::Table)
        .to_owned()
}

/// The Registration of each of `agents` in one Workspace, with its concurrency
/// metadata.
pub(super) async fn registrations_for_agents(
    tx: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    agents: &[&PrincipalId],
) -> Result<Vec<(AgentRegistration, ResourceMetadata)>, Error> {
    if agents.is_empty() {
        return Ok(Vec::new());
    }
    let rows: Vec<RegistrationRow> = tx
        .fetch_all(
            registrations(workspace_id)
                .and_where(
                    Expr::col(AgentRegistrations::AgentId)
                        .is_in(agents.iter().map(|id| id.as_str())),
                )
                .to_owned(),
        )
        .await?;
    rows.into_iter().map(RegistrationRow::decode).collect()
}

pub(super) async fn registration(
    executor: impl QueryExecutor,
    workspace_id: &WorkspaceId,
    agent_id: &PrincipalId,
) -> Result<AgentRegistration, Error> {
    registration_with_metadata(executor, workspace_id, agent_id)
        .await
        .map(|(registration, _metadata)| registration)
}

/// The Registration of one Agent, with its concurrency metadata.
pub(super) async fn registration_with_metadata(
    executor: impl QueryExecutor,
    workspace_id: &WorkspaceId,
    agent_id: &PrincipalId,
) -> Result<(AgentRegistration, ResourceMetadata), Error> {
    let row: Option<RegistrationRow> = executor
        .fetch_optional(
            registrations(workspace_id)
                .and_where(Expr::col(AgentRegistrations::AgentId).eq(agent_id.as_str()))
                .to_owned(),
        )
        .await?;
    row.ok_or(Error::AgentNotFound)?.decode()
}

pub(super) async fn registration_by_id(
    executor: impl QueryExecutor,
    workspace_id: &WorkspaceId,
    id: &AgentRegistrationId,
) -> Result<AgentRegistration, Error> {
    registration_by_id_with_metadata(executor, workspace_id, id)
        .await
        .map(|(registration, _metadata)| registration)
}

/// One Registration, with its concurrency metadata.
pub(super) async fn registration_by_id_with_metadata(
    executor: impl QueryExecutor,
    workspace_id: &WorkspaceId,
    id: &AgentRegistrationId,
) -> Result<(AgentRegistration, ResourceMetadata), Error> {
    let row: Option<RegistrationRow> = executor
        .fetch_optional(
            registrations(workspace_id)
                .and_where(Expr::col(AgentRegistrations::Id).eq(id.to_string()))
                .to_owned(),
        )
        .await?;
    row.ok_or(Error::AgentNotFound)?.decode()
}

/// Marks the Agent that is at version `expected` deleted, which raises its
/// version by one, and deletes its Registration.
///
/// # Errors
///
/// Returns [`Error::EtagMismatch`] for an Agent that is not at `expected`.
pub(super) async fn delete_current(
    transaction: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    agent: &PrincipalId,
    expected: Version,
    deleted_at: UnixNanos,
) -> Result<(), Error> {
    // The Agent's row stays, so the Registration that refers to it can go
    // after the Agent is checked and marked. The retained row is attribution
    // only; no current Agent interface can restore it.
    let marked = transaction
        .execute(
            Query::update()
                .table(WorkspaceAgents::Table)
                .value(WorkspaceAgents::Deleted, 1)
                .value(
                    WorkspaceAgents::State,
                    AgentState::Disabled.as_storage_str(),
                )
                .value(
                    WorkspaceAgents::Version,
                    Expr::col(WorkspaceAgents::Version).add(1_i64),
                )
                .value(WorkspaceAgents::UpdatedAtUnixNanos, deleted_at)
                .and_where(Expr::col(WorkspaceAgents::WorkspaceId).eq(workspace.to_string()))
                .and_where(Expr::col(WorkspaceAgents::Id).eq(agent.as_str()))
                .and_where(Expr::col(WorkspaceAgents::Version).eq(expected.get()))
                .to_owned(),
        )
        .await?;
    changed_at_version(marked)?;
    transaction
        .execute(
            Query::delete()
                .from_table(AgentRegistrations::Table)
                .and_where(Expr::col(AgentRegistrations::WorkspaceId).eq(workspace.to_string()))
                .and_where(Expr::col(AgentRegistrations::AgentId).eq(agent.as_str()))
                .to_owned(),
        )
        .await?;
    Ok(())
}

/// Replaces the verifier of the Registration that is at version `expected`,
/// and raises its version by one.
///
/// # Errors
///
/// Returns [`Error::EtagMismatch`] for a Registration that is not at
/// `expected`.
pub(super) async fn update_verifier(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    id: &AgentRegistrationId,
    verifier: &str,
    expected: Version,
    updated_at: UnixNanos,
) -> Result<(), Error> {
    let changed = transaction
        .execute(
            Query::update()
                .table(AgentRegistrations::Table)
                .value(AgentRegistrations::CredentialVerifier, verifier)
                .value(
                    AgentRegistrations::Version,
                    Expr::col(AgentRegistrations::Version).add(1_i64),
                )
                .value(AgentRegistrations::UpdatedAtUnixNanos, updated_at)
                .and_where(Expr::col(AgentRegistrations::WorkspaceId).eq(workspace_id.to_string()))
                .and_where(Expr::col(AgentRegistrations::Id).eq(id.to_string()))
                .and_where(Expr::col(AgentRegistrations::Version).eq(expected.get()))
                .to_owned(),
        )
        .await?;
    changed_at_version(changed)
}

/// Replaces the enabled state and expiration of the Registration that is at
/// version `expected`, and raises its version by one.
///
/// # Errors
///
/// Returns [`Error::EtagMismatch`] for a Registration that is not at
/// `expected`.
pub(super) async fn update_registration(
    transaction: &mut Transaction<'_>,
    registration: &AgentRegistration,
    expected: Version,
    updated_at: UnixNanos,
) -> Result<(), Error> {
    let changed = transaction
        .execute(
            Query::update()
                .table(AgentRegistrations::Table)
                .value(
                    AgentRegistrations::Enabled,
                    i64::from(registration.is_enabled()),
                )
                .value(
                    AgentRegistrations::ExpiresAtUnixNanos,
                    registration.expires_at(),
                )
                .value(
                    AgentRegistrations::Version,
                    Expr::col(AgentRegistrations::Version).add(1_i64),
                )
                .value(AgentRegistrations::UpdatedAtUnixNanos, updated_at)
                .and_where(
                    Expr::col(AgentRegistrations::WorkspaceId)
                        .eq(registration.workspace_id().to_string()),
                )
                .and_where(Expr::col(AgentRegistrations::Id).eq(registration.id().to_string()))
                .and_where(Expr::col(AgentRegistrations::Version).eq(expected.get()))
                .to_owned(),
        )
        .await?;
    changed_at_version(changed)
}

/// Replaces the state of the Agent that is at version `expected`, and raises
/// its version by one.
///
/// # Errors
///
/// Returns [`Error::EtagMismatch`] for an Agent that is not at `expected`.
pub(super) async fn update_state(
    transaction: &mut Transaction<'_>,
    agent: &Agent,
    expected: Version,
    updated_at: UnixNanos,
) -> Result<(), Error> {
    let changed = transaction
        .execute(
            Query::update()
                .table(WorkspaceAgents::Table)
                .value(WorkspaceAgents::State, agent.state().as_storage_str())
                .value(
                    WorkspaceAgents::Version,
                    Expr::col(WorkspaceAgents::Version).add(1_i64),
                )
                .value(WorkspaceAgents::UpdatedAtUnixNanos, updated_at)
                .and_where(
                    Expr::col(WorkspaceAgents::WorkspaceId).eq(agent.workspace_id().to_string()),
                )
                .and_where(Expr::col(WorkspaceAgents::Id).eq(agent.principal().id().as_str()))
                .and_where(Expr::col(WorkspaceAgents::Version).eq(expected.get()))
                .to_owned(),
        )
        .await?;
    changed_at_version(changed)
}

pub(super) async fn registration_by_verifier(
    executor: impl QueryExecutor,
    workspace_id: &WorkspaceId,
    verifier: &str,
) -> Result<AgentRegistration, Error> {
    let row: Option<RegistrationRow> = executor
        .fetch_optional(
            registrations(workspace_id)
                .and_where(Expr::col(AgentRegistrations::CredentialVerifier).eq(verifier))
                .to_owned(),
        )
        .await?;
    row.ok_or(Error::InvalidAgentCredential)?.registration()
}

/// Finds a Registration by its credential verifier in any Workspace. The
/// credential is a secret, not an ID, so this one lookup is not scoped by
/// Workspace; the Registration's own Workspace scopes every later read.
pub(super) async fn registration_by_verifier_alone(
    executor: impl QueryExecutor,
    verifier: &str,
) -> Result<AgentRegistration, Error> {
    let row: Option<RegistrationRow> = executor
        .fetch_optional(
            any_workspace_registrations()
                .and_where(Expr::col(AgentRegistrations::CredentialVerifier).eq(verifier))
                .to_owned(),
        )
        .await?;
    row.ok_or(Error::InvalidAgentCredential)?.registration()
}

/// Counts the Agents not deleted, in every Workspace.
pub(crate) async fn agent_total(tx: &mut Transaction<'_>) -> Result<u64, Error> {
    let total: Option<(i64,)> = tx
        .fetch_optional(
            Query::select()
                .expr(Expr::col(WorkspaceAgents::Id).count())
                .from(WorkspaceAgents::Table)
                .and_where(Expr::col(WorkspaceAgents::Deleted).eq(0))
                .to_owned(),
        )
        .await?;
    Ok(total.map_or(0, |(total,)| u64::try_from(total).unwrap_or_default()))
}

#[cfg(test)]
mod tests {
    use super::{AgentRow, RegistrationRow};

    // Catches: `AgentRow::decode` or `RegistrationRow::decode` propagating
    // `InvalidInput` instead of `CorruptData` for malformed persisted IDs so
    // `Error::is_corrupt` misclassifies corrupt rows.
    #[test]
    fn corrupt_persisted_agent_and_registration_rows_report_is_corrupt() {
        let bad_agent = AgentRow {
            id: String::new(),
            workspace_id: "ws-valid".into(),
            display_name: "Valid Agent".into(),
            created_by: "user-valid".into(),
            state: "enabled".into(),
            version: 1,
            created_at_unix_nanos: None,
            updated_at_unix_nanos: None,
        };
        assert!(bad_agent.decode().unwrap_err().is_corrupt());

        let bad_registration = RegistrationRow {
            id: String::new(),
            workspace_id: "ws-valid".into(),
            agent_id: "agent-valid".into(),
            enabled: 1,
            expires_at_unix_nanos: None,
            version: 1,
            created_at_unix_nanos: None,
            updated_at_unix_nanos: None,
        };
        assert!(bad_registration.decode().unwrap_err().is_corrupt());
    }
}
