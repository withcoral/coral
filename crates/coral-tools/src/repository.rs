use std::collections::BTreeMap;

use coral_catalog::ToolAccessState;
use coral_db::{Page, PageRequest, RowLock, Transaction, UnixNanos, text_key_order};
use coral_workspace::{Principal, PrincipalId, PrincipalKind};
use coral_workspace::{TraceId, WorkspaceId};
use sea_query::{Cond, Expr, ExprTrait as _, Iden, Order, Query};
use sqlx::FromRow;

use crate::Error;
#[cfg(any(test, feature = "test-fixtures"))]
use crate::types::AdministrativeLifecycleEvent;
use crate::types::{
    AUTHORED_TOOL_DIAGNOSTIC_MAX_COUNT, AUTHORED_TOOL_DIAGNOSTIC_MESSAGE_MAX_BYTES,
    AuthoredToolDeclaration, AuthoredToolDeclarationFieldProjection, AuthoredToolDescription,
    AuthoredToolDiagnostic, AuthoredToolSource, LifecycleAction, LifecycleOutcome, PrivateTool,
    PrivateToolId, PrivateToolPath, PrivateToolSummary,
};

#[derive(Iden)]
pub(crate) enum PrivateToolRecords {
    Table,
    Id,
    WorkspaceId,
    PrincipalId,
    PrincipalKind,
    Path,
    Description,
    Source,
    Declaration,
    DeclarationFieldsFormat,
    DeclarationFieldsStatus,
    DeclarationFieldsJson,
    DeclarationFieldsFailure,
    DiagnosticsJson,
    DiagnosticsTruncated,
    SavedAtUnixNanos,
    DefinitionRevision,
    DefaultAccessState,
}

#[derive(Iden)]
enum PrivateToolLifecycleEvents {
    Table,
    Id,
    WorkspaceId,
    ActorPrincipalId,
    ActorPrincipalKind,
    PrivateUserId,
    Action,
    TargetPrivateToolId,
    TargetPath,
    Outcome,
    ChangedFieldPaths,
    OccurredAtUnixNanos,
    TraceId,
}

#[derive(Debug, FromRow)]
struct PrivateToolRow {
    id: String,
    workspace_id: String,
    principal_id: String,
    principal_kind: String,
    path: String,
    description: String,
    source: String,
    declaration: String,
    declaration_fields_format: String,
    declaration_fields_status: String,
    declaration_fields_json: Option<String>,
    declaration_fields_failure: Option<String>,
    diagnostics_json: String,
    diagnostics_truncated: bool,
    saved_at_unix_nanos: UnixNanos,
    definition_revision: i64,
    default_access_state: String,
}

impl PrivateToolRow {
    fn decode(self) -> Result<PrivateTool, Error> {
        let id = PrivateToolId::parse(&self.id).map_err(|_error| {
            Error::CorruptData("Private Tool has invalid identity".to_string())
        })?;
        let workspace_id = WorkspaceId::parse(&self.workspace_id).map_err(|_error| {
            Error::CorruptData("Private Tool has invalid Workspace identity".to_string())
        })?;
        let principal_id = PrincipalId::parse(&self.principal_id).map_err(|_error| {
            Error::CorruptData("Private Tool has invalid Principal identity".to_string())
        })?;
        let principal = Principal::from_parts(
            principal_id,
            principal_kind_from_storage(&self.principal_kind)?,
        );
        let path = PrivateToolPath::parse(&self.path)
            .map_err(|_error| Error::CorruptData("Private Tool has invalid path".to_string()))?;
        let description = AuthoredToolDescription::parse(&self.description).map_err(|_error| {
            Error::CorruptData("Private Tool has invalid description".to_string())
        })?;
        let source = AuthoredToolSource::parse(&self.source)
            .map_err(|_error| Error::CorruptData("Private Tool has invalid source".to_string()))?;
        let declaration = AuthoredToolDeclaration::from_persisted(&self.declaration)?;
        let declaration_field_projection = AuthoredToolDeclarationFieldProjection::from_storage(
            &self.declaration_fields_format,
            &self.declaration_fields_status,
            self.declaration_fields_json.as_deref(),
            self.declaration_fields_failure.as_deref(),
        )?;
        let diagnostics = decode_diagnostics(&self.diagnostics_json, self.diagnostics_truncated)?;
        let revision = decode_revision(self.definition_revision)?;
        Ok(PrivateTool::new(
            id,
            workspace_id,
            principal,
            path,
            description,
            source,
            declaration,
            declaration_field_projection,
            diagnostics,
            self.diagnostics_truncated,
            self.saved_at_unix_nanos,
            revision,
            access_state_from_storage(&self.default_access_state)?,
        ))
    }
}

#[derive(Debug, FromRow)]
struct PrivateToolSummaryRow {
    path: String,
    description: String,
    saved_at_unix_nanos: UnixNanos,
}

impl PrivateToolSummaryRow {
    fn decode(self) -> Result<PrivateToolSummary, Error> {
        let path = PrivateToolPath::parse(&self.path).map_err(|_error| {
            Error::CorruptData("Private Tool summary has invalid path".to_string())
        })?;
        let description = AuthoredToolDescription::parse(&self.description).map_err(|_error| {
            Error::CorruptData("Private Tool summary has invalid description".to_string())
        })?;
        Ok(PrivateToolSummary::new(
            path,
            description,
            self.saved_at_unix_nanos,
        ))
    }
}

#[cfg(any(test, feature = "test-fixtures"))]
#[derive(Debug, FromRow)]
struct LifecycleEventRow {
    workspace_id: String,
    actor_principal_id: String,
    actor_principal_kind: String,
    action: String,
    target_private_tool_id: String,
    target_path: String,
    outcome: String,
    changed_field_paths: String,
    occurred_at_unix_nanos: UnixNanos,
    trace_id: String,
}

#[cfg(any(test, feature = "test-fixtures"))]
impl LifecycleEventRow {
    fn decode(self) -> Result<AdministrativeLifecycleEvent, Error> {
        let workspace_id = WorkspaceId::parse(&self.workspace_id).map_err(|_error| {
            Error::CorruptData("Private Tool lifecycle Event has invalid Workspace".to_string())
        })?;
        let actor_id = PrincipalId::parse(&self.actor_principal_id).map_err(|_error| {
            Error::CorruptData("Private Tool lifecycle Event has invalid actor".to_string())
        })?;
        let actor = Principal::from_parts(
            actor_id,
            principal_kind_from_storage(&self.actor_principal_kind)?,
        );
        let target_id = PrivateToolId::parse(&self.target_private_tool_id).map_err(|_error| {
            Error::CorruptData("Private Tool lifecycle Event has invalid target".to_string())
        })?;
        let target_path = PrivateToolPath::parse(&self.target_path).map_err(|_error| {
            Error::CorruptData("Private Tool lifecycle Event has invalid target path".to_string())
        })?;
        let changed_field_paths =
            serde_json::from_str(&self.changed_field_paths).map_err(|error| {
                Error::CorruptData(format!(
                    "Private Tool lifecycle Event has invalid changed fields: {error}"
                ))
            })?;
        let trace_id = TraceId::parse(&self.trace_id).map_err(|message| {
            Error::CorruptData(format!("Private Tool lifecycle Event {message}"))
        })?;
        Ok(AdministrativeLifecycleEvent::new(
            workspace_id,
            actor,
            LifecycleAction::from_storage_str(&self.action)?,
            LifecycleOutcome::from_storage_str(&self.outcome)?,
            target_id,
            target_path,
            changed_field_paths,
            self.occurred_at_unix_nanos,
            trace_id,
        ))
    }
}

/// One current Private Tool without its definition: what names it, guards
/// a write to it, and carries its default to the next save. It keeps the
/// Workspace and the owner it was read under, so a write to it names the
/// same scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PrivateToolRecord {
    pub(crate) workspace_id: WorkspaceId,
    pub(crate) owner: Principal,
    pub(crate) id: PrivateToolId,
    pub(crate) path: PrivateToolPath,
    pub(crate) revision: u64,
    pub(crate) default_access_state: ToolAccessState,
}

#[derive(Debug, FromRow)]
struct PrivateToolRecordRow {
    id: String,
    path: String,
    definition_revision: i64,
    default_access_state: String,
}

impl PrivateToolRecordRow {
    /// The record of a row read for `owner` in the Workspace.
    fn decode(
        self,
        workspace_id: &WorkspaceId,
        owner: &Principal,
    ) -> Result<PrivateToolRecord, Error> {
        Ok(PrivateToolRecord {
            workspace_id: workspace_id.clone(),
            owner: owner.clone(),
            id: PrivateToolId::parse(&self.id).map_err(|_error| {
                Error::CorruptData("Private Tool has invalid identity".to_string())
            })?,
            path: PrivateToolPath::parse(&self.path).map_err(|_error| {
                Error::CorruptData("Private Tool has invalid path".to_string())
            })?,
            revision: decode_revision(self.definition_revision)?,
            default_access_state: access_state_from_storage(&self.default_access_state)?,
        })
    }
}

/// Selects `columns` of every current Private Tool of `principal` in the
/// Workspace.
fn owned_statement<const N: usize>(
    workspace_id: &WorkspaceId,
    principal: &Principal,
    columns: [PrivateToolRecords; N],
) -> sea_query::SelectStatement {
    Query::select()
        .columns(columns)
        .from(PrivateToolRecords::Table)
        .and_where(Expr::col(PrivateToolRecords::WorkspaceId).eq(workspace_id.to_string()))
        .and_where(Expr::col(PrivateToolRecords::PrincipalId).eq(principal.id().as_str()))
        .and_where(
            Expr::col(PrivateToolRecords::PrincipalKind).eq(principal.kind().as_storage_str()),
        )
        .to_owned()
}

const RECORD_COLUMNS: [PrivateToolRecords; 4] = [
    PrivateToolRecords::Id,
    PrivateToolRecords::Path,
    PrivateToolRecords::DefinitionRevision,
    PrivateToolRecords::DefaultAccessState,
];

pub(crate) async fn find_current_in_transaction(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    principal: &Principal,
    path: &PrivateToolPath,
) -> Result<Option<PrivateTool>, Error> {
    let row: Option<PrivateToolRow> = transaction
        .fetch_optional(current_statement(workspace_id, principal, path))
        .await?;
    row.map(PrivateToolRow::decode).transpose()
}

/// The current Private Tool of `principal` at `path`, without its
/// definition.
pub(crate) async fn find_current_record_in_transaction(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    principal: &Principal,
    path: &PrivateToolPath,
) -> Result<Option<PrivateToolRecord>, Error> {
    let mut statement = owned_statement(workspace_id, principal, RECORD_COLUMNS);
    statement.and_where(Expr::col(PrivateToolRecords::Path).eq(path.as_str()));
    let row: Option<PrivateToolRecordRow> = transaction.fetch_optional(statement).await?;
    row.map(|row| row.decode(workspace_id, principal))
        .transpose()
}

/// Every current Private Tool of `principal` in the Workspace, in path
/// order, without its definition.
pub(crate) async fn list_current_records_in_transaction(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    principal: &Principal,
) -> Result<Vec<PrivateToolRecord>, Error> {
    let mut statement = owned_statement(workspace_id, principal, RECORD_COLUMNS);
    statement.order_by(PrivateToolRecords::Path, Order::Asc);
    let rows: Vec<PrivateToolRecordRow> = transaction.fetch_all(statement).await?;
    rows.into_iter()
        .map(|row| row.decode(workspace_id, principal))
        .collect()
}

/// How many Tool Keys one path read binds, well under SQLite's parameter
/// limit alongside the Workspace and Principal predicates.
const TOOLS_PER_STATEMENT: usize = 500;

/// The path relative to `coral.private` of each of `tools` that names one of
/// `principal`'s own current Private Tools in the Workspace, by Tool Key.
pub(crate) async fn own_tool_paths_in_transaction(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    principal: &Principal,
    tools: &[coral_catalog::ToolKey],
) -> Result<BTreeMap<coral_catalog::ToolKey, PrivateToolPath>, Error> {
    if tools.is_empty() {
        return Ok(BTreeMap::new());
    }
    let mut paths = BTreeMap::new();
    for chunk in tools.chunks(TOOLS_PER_STATEMENT) {
        let mut statement = owned_statement(
            workspace_id,
            principal,
            [PrivateToolRecords::Id, PrivateToolRecords::Path],
        );
        statement.and_where(
            Expr::col(PrivateToolRecords::Id)
                .is_in(chunk.iter().map(coral_catalog::ToolKey::as_str)),
        );
        let rows: Vec<(String, String)> = transaction.fetch_all(statement).await?;
        for (id, path) in rows {
            let id = PrivateToolId::parse(&id).map_err(|_error| {
                Error::CorruptData("Private Tool has invalid identity".to_string())
            })?;
            let path = PrivateToolPath::parse(&path).map_err(|_error| {
                Error::CorruptData("Private Tool has invalid path".to_string())
            })?;
            paths.insert(id.tool_key(), path);
        }
    }
    Ok(paths)
}

/// The current declaration of each Private Tool of `principal` at `paths`.
/// A path that names none is left out.
pub(crate) async fn current_declarations_in_transaction(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    principal: &Principal,
    paths: &[&PrivateToolPath],
) -> Result<BTreeMap<PrivateToolPath, AuthoredToolDeclaration>, Error> {
    if paths.is_empty() {
        return Ok(BTreeMap::new());
    }
    let mut statement = owned_statement(
        workspace_id,
        principal,
        [PrivateToolRecords::Path, PrivateToolRecords::Declaration],
    );
    statement.and_where(
        Expr::col(PrivateToolRecords::Path).is_in(paths.iter().map(|path| path.as_str())),
    );
    let rows: Vec<(String, String)> = transaction.fetch_all(statement).await?;
    rows.into_iter()
        .map(|(path, declaration)| {
            let path = PrivateToolPath::parse(&path).map_err(|_error| {
                Error::CorruptData("Private Tool has invalid path".to_string())
            })?;
            Ok((path, AuthoredToolDeclaration::from_persisted(&declaration)?))
        })
        .collect()
}

/// Whether `principal` has a Private Tool at `path`, holding its row
/// exclusively for the rest of the transaction.
pub(crate) async fn hold_current_path_in_transaction(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    principal: &Principal,
    path: &PrivateToolPath,
) -> Result<bool, Error> {
    let statement = Query::select()
        .column(PrivateToolRecords::DefinitionRevision)
        .from(PrivateToolRecords::Table)
        .and_where(Expr::col(PrivateToolRecords::WorkspaceId).eq(workspace_id.to_string()))
        .and_where(Expr::col(PrivateToolRecords::PrincipalId).eq(principal.id().as_str()))
        .and_where(
            Expr::col(PrivateToolRecords::PrincipalKind).eq(principal.kind().as_storage_str()),
        )
        .and_where(Expr::col(PrivateToolRecords::Path).eq(path.as_str()))
        .to_owned();
    let held: Option<(i64,)> = transaction
        .fetch_optional_locked(statement, RowLock::Exclusive)
        .await?;
    Ok(held.is_some())
}

/// The rows of the Private Tools within `scope` of `reader`: its own and,
/// for [`crate::PrivateToolScope::OwnAndAgents`], every Agent's.
fn readable_owners(reader: &Principal, scope: crate::PrivateToolScope) -> Cond {
    let owners = Cond::any().add(
        Cond::all()
            .add(Expr::col(PrivateToolRecords::PrincipalId).eq(reader.id().as_str()))
            .add(Expr::col(PrivateToolRecords::PrincipalKind).eq(reader.kind().as_storage_str())),
    );
    if scope == crate::PrivateToolScope::OwnAndAgents {
        owners.add(
            Expr::col(PrivateToolRecords::PrincipalKind).eq(PrincipalKind::Agent.as_storage_str()),
        )
    } else {
        owners
    }
}

/// One page of the Private Tools within `scope` of `reader`, in Tool Key
/// order after `after`, with one row more than `page_size` when another
/// page follows.
pub(crate) async fn readable_page_in_transaction(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    reader: &Principal,
    scope: crate::PrivateToolScope,
    after: Option<&coral_catalog::ToolKey>,
    page_size: u32,
) -> Result<Vec<crate::ReadablePrivateTool>, Error> {
    // Match Rust string ordering regardless of the Postgres locale, so the
    // exclusive cursor predicate agrees with the page order.
    let id = match transaction.system() {
        coral_db::DatabaseSystem::Sqlite => Expr::col(PrivateToolRecords::Id),
        coral_db::DatabaseSystem::Postgres => Expr::cust("\"id\" COLLATE \"C\""),
    };
    let mut condition = Cond::all()
        .add(Expr::col(PrivateToolRecords::WorkspaceId).eq(workspace_id.to_string()))
        .add(readable_owners(reader, scope));
    if let Some(after) = after {
        condition = condition.add(id.clone().gt(after.as_str()));
    }
    let rows: Vec<(String, String, String, String, String)> = transaction
        .fetch_all(
            Query::select()
                .columns([
                    PrivateToolRecords::Id,
                    PrivateToolRecords::Path,
                    PrivateToolRecords::PrincipalKind,
                    PrivateToolRecords::PrincipalId,
                    PrivateToolRecords::DefaultAccessState,
                ])
                .from(PrivateToolRecords::Table)
                .cond_where(condition)
                .order_by_expr(id, Order::Asc)
                .limit(u64::from(page_size) + 1)
                .to_owned(),
        )
        .await?;
    rows.into_iter()
        .map(|(id, path, kind, principal, state)| {
            let corrupt = || Error::CorruptData("Private Tool has an invalid row".to_string());
            let id = PrivateToolId::parse(&id).map_err(|_error| corrupt())?;
            let path = PrivateToolPath::parse(&path).map_err(|_error| corrupt())?;
            let agent = match PrincipalKind::from_storage_str(&kind).map_err(|_error| corrupt())? {
                PrincipalKind::Agent => {
                    Some(PrincipalId::parse(&principal).map_err(|_error| corrupt())?)
                }
                PrincipalKind::User => None,
            };
            Ok(crate::ReadablePrivateTool::new(
                id.tool_key(),
                path,
                agent,
                access_state_from_storage(&state)?,
            ))
        })
        .collect()
}

/// The default Tool Access State of each of `tools` that names a current
/// Private Tool of the Workspace within `scope` of `reader`.
pub(crate) async fn readable_defaults_in_transaction(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    reader: &Principal,
    scope: crate::PrivateToolScope,
    tools: &[coral_catalog::ToolKey],
) -> Result<std::collections::BTreeMap<coral_catalog::ToolKey, ToolAccessState>, Error> {
    let owners = readable_owners(reader, scope);
    let rows: Vec<(String, String)> = transaction
        .fetch_all(
            Query::select()
                .columns([
                    PrivateToolRecords::Id,
                    PrivateToolRecords::DefaultAccessState,
                ])
                .from(PrivateToolRecords::Table)
                .cond_where(
                    Cond::all()
                        .add(
                            Expr::col(PrivateToolRecords::WorkspaceId).eq(workspace_id.to_string()),
                        )
                        .add(
                            Expr::col(PrivateToolRecords::Id)
                                .is_in(tools.iter().map(|key| key.as_str().to_owned())),
                        )
                        .add(owners),
                )
                .to_owned(),
        )
        .await?;
    rows.into_iter()
        .map(|(id, state)| {
            let id = PrivateToolId::parse(&id).map_err(|_error| {
                Error::CorruptData("Private Tool has an invalid id".to_string())
            })?;
            Ok((id.tool_key(), access_state_from_storage(&state)?))
        })
        .collect()
}

#[cfg(test)]
pub(crate) async fn list_current_in_transaction(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    principal: &Principal,
) -> Result<Vec<PrivateTool>, Error> {
    let mut statement = owned_statement(workspace_id, principal, private_tool_columns());
    statement.order_by(PrivateToolRecords::Path, Order::Asc);
    let rows: Vec<PrivateToolRow> = transaction.fetch_all(statement).await?;
    rows.into_iter().map(PrivateToolRow::decode).collect()
}

/// Reads one page of the source-free summaries of `principal`'s own Private
/// Tools in the Workspace, in path order.
pub(crate) async fn list_summary_page_in_transaction(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    principal: &Principal,
    request: &PageRequest<PrivateToolPath>,
) -> Result<Page<PrivateToolSummary, PrivateToolPath>, Error> {
    let path = text_key_order(transaction.system(), PrivateToolRecords::Path);
    let mut statement = owned_statement(
        workspace_id,
        principal,
        [
            PrivateToolRecords::Path,
            PrivateToolRecords::Description,
            PrivateToolRecords::SavedAtUnixNanos,
        ],
    );
    statement
        .order_by_expr(path.clone(), Order::Asc)
        .limit(request.size.lookahead_limit());
    if let Some(after) = &request.after {
        statement.and_where(path.gt(after.as_str()));
    }
    let rows: Vec<PrivateToolSummaryRow> = transaction.fetch_all(statement).await?;
    let summaries = rows
        .into_iter()
        .map(PrivateToolSummaryRow::decode)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Page::from_lookahead(summaries, request.size, |summary| {
        summary.path().clone()
    }))
}

pub(crate) async fn insert_current(
    transaction: &mut Transaction<'_>,
    tool: &PrivateTool,
) -> Result<(), Error> {
    let diagnostics_json = serde_json::to_string(tool.diagnostics())?;
    let revision = stored_revision(tool.revision)?;
    let statement = Query::insert()
        .into_table(PrivateToolRecords::Table)
        .columns([
            PrivateToolRecords::Id,
            PrivateToolRecords::WorkspaceId,
            PrivateToolRecords::PrincipalId,
            PrivateToolRecords::PrincipalKind,
            PrivateToolRecords::Path,
            PrivateToolRecords::Description,
            PrivateToolRecords::Source,
            PrivateToolRecords::Declaration,
            PrivateToolRecords::DeclarationFieldsFormat,
            PrivateToolRecords::DeclarationFieldsStatus,
            PrivateToolRecords::DeclarationFieldsJson,
            PrivateToolRecords::DeclarationFieldsFailure,
            PrivateToolRecords::DiagnosticsJson,
            PrivateToolRecords::DiagnosticsTruncated,
            PrivateToolRecords::SavedAtUnixNanos,
            PrivateToolRecords::DefinitionRevision,
            PrivateToolRecords::DefaultAccessState,
        ])
        .values_panic([
            Expr::val(tool.id().to_string()),
            Expr::val(tool.workspace_id().to_string()),
            Expr::val(tool.principal().id().as_str()),
            Expr::val(tool.principal().kind().as_storage_str()),
            Expr::val(tool.path().as_str()),
            Expr::val(tool.description().as_str()),
            Expr::val(tool.source().as_str()),
            Expr::val(tool.declaration().as_str()),
            Expr::val(AuthoredToolDeclarationFieldProjection::format()),
            Expr::val(tool.declaration_field_projection().status()),
            Expr::val(
                tool.declaration_field_projection()
                    .fields()
                    .map(serde_json::to_string)
                    .transpose()?,
            ),
            Expr::val(tool.declaration_field_projection().failure_reason()),
            Expr::val(diagnostics_json),
            Expr::val(tool.diagnostics_truncated()),
            Expr::val(tool.saved_at()),
            Expr::val(revision),
            Expr::val(tool.default_access_state().as_storage_str()),
        ])
        .to_owned();
    transaction.execute(statement).await?;
    Ok(())
}

/// Replaces the definition of `previous`, in the Workspace and for the
/// owner it was read under, with that of `replacement`.
pub(crate) async fn replace_current(
    transaction: &mut Transaction<'_>,
    previous: &PrivateToolRecord,
    replacement: &PrivateTool,
) -> Result<(), Error> {
    let diagnostics_json = serde_json::to_string(replacement.diagnostics())?;
    let previous_revision = stored_revision(previous.revision)?;
    let replacement_revision = stored_revision(replacement.revision)?;
    let statement = Query::update()
        .table(PrivateToolRecords::Table)
        .values([
            (
                PrivateToolRecords::Description,
                Expr::val(replacement.description().as_str()),
            ),
            (
                PrivateToolRecords::Source,
                Expr::val(replacement.source().as_str()),
            ),
            (
                PrivateToolRecords::Declaration,
                Expr::val(replacement.declaration().as_str()),
            ),
            (
                PrivateToolRecords::DeclarationFieldsFormat,
                Expr::val(AuthoredToolDeclarationFieldProjection::format()),
            ),
            (
                PrivateToolRecords::DeclarationFieldsStatus,
                Expr::val(replacement.declaration_field_projection().status()),
            ),
            (
                PrivateToolRecords::DeclarationFieldsJson,
                Expr::val(
                    replacement
                        .declaration_field_projection()
                        .fields()
                        .map(serde_json::to_string)
                        .transpose()?,
                ),
            ),
            (
                PrivateToolRecords::DeclarationFieldsFailure,
                Expr::val(replacement.declaration_field_projection().failure_reason()),
            ),
            (
                PrivateToolRecords::DiagnosticsJson,
                Expr::val(diagnostics_json),
            ),
            (
                PrivateToolRecords::DiagnosticsTruncated,
                Expr::val(replacement.diagnostics_truncated()),
            ),
            (
                PrivateToolRecords::SavedAtUnixNanos,
                Expr::val(replacement.saved_at()),
            ),
            (
                PrivateToolRecords::DefaultAccessState,
                Expr::val(replacement.default_access_state().as_storage_str()),
            ),
            (
                PrivateToolRecords::DefinitionRevision,
                Expr::val(replacement_revision),
            ),
        ])
        .and_where(Expr::col(PrivateToolRecords::WorkspaceId).eq(previous.workspace_id.to_string()))
        .and_where(Expr::col(PrivateToolRecords::Id).eq(previous.id.to_string()))
        .and_where(Expr::col(PrivateToolRecords::PrincipalId).eq(previous.owner.id().as_str()))
        .and_where(
            Expr::col(PrivateToolRecords::PrincipalKind).eq(previous.owner.kind().as_storage_str()),
        )
        .and_where(Expr::col(PrivateToolRecords::Path).eq(previous.path.as_str()))
        .and_where(Expr::col(PrivateToolRecords::DefinitionRevision).eq(previous_revision))
        .to_owned();
    if transaction.execute(statement).await? != 1 {
        return Err(Error::CorruptData(
            "Private Tool replacement lost its held current definition".to_string(),
        ));
    }
    Ok(())
}

/// Deletes `tool`, in the Workspace and for the owner it was read under.
pub(crate) async fn delete_current(
    transaction: &mut Transaction<'_>,
    tool: &PrivateToolRecord,
) -> Result<(), Error> {
    let statement = Query::delete()
        .from_table(PrivateToolRecords::Table)
        .and_where(Expr::col(PrivateToolRecords::WorkspaceId).eq(tool.workspace_id.to_string()))
        .and_where(Expr::col(PrivateToolRecords::Id).eq(tool.id.to_string()))
        .and_where(Expr::col(PrivateToolRecords::PrincipalId).eq(tool.owner.id().as_str()))
        .and_where(
            Expr::col(PrivateToolRecords::PrincipalKind).eq(tool.owner.kind().as_storage_str()),
        )
        .and_where(Expr::col(PrivateToolRecords::Path).eq(tool.path.as_str()))
        .and_where(
            Expr::col(PrivateToolRecords::DefinitionRevision).eq(stored_revision(tool.revision)?),
        )
        .to_owned();
    if transaction.execute(statement).await? != 1 {
        return Err(Error::CorruptData(
            "Private Tool deletion lost its held current definition".to_string(),
        ));
    }
    Ok(())
}

pub(crate) struct NewLifecycleEvent<'a> {
    pub(crate) workspace_id: &'a WorkspaceId,
    pub(crate) actor: &'a Principal,
    pub(crate) private_user_id: Option<&'a PrincipalId>,
    pub(crate) action: LifecycleAction,
    pub(crate) target_id: &'a PrivateToolId,
    pub(crate) target_path: &'a PrivateToolPath,
    pub(crate) changed_field_paths: &'a [&'a str],
    pub(crate) occurred_at: UnixNanos,
    pub(crate) trace_id: &'a TraceId,
}

pub(crate) async fn insert_lifecycle_event(
    transaction: &mut Transaction<'_>,
    event: NewLifecycleEvent<'_>,
) -> Result<(), Error> {
    let changed_field_paths = serde_json::to_string(event.changed_field_paths)?;
    let statement = Query::insert()
        .into_table(PrivateToolLifecycleEvents::Table)
        .columns([
            PrivateToolLifecycleEvents::Id,
            PrivateToolLifecycleEvents::WorkspaceId,
            PrivateToolLifecycleEvents::ActorPrincipalId,
            PrivateToolLifecycleEvents::ActorPrincipalKind,
            PrivateToolLifecycleEvents::PrivateUserId,
            PrivateToolLifecycleEvents::Action,
            PrivateToolLifecycleEvents::TargetPrivateToolId,
            PrivateToolLifecycleEvents::TargetPath,
            PrivateToolLifecycleEvents::Outcome,
            PrivateToolLifecycleEvents::ChangedFieldPaths,
            PrivateToolLifecycleEvents::OccurredAtUnixNanos,
            PrivateToolLifecycleEvents::TraceId,
        ])
        .values_panic([
            Expr::val(uuid::Uuid::new_v4().hyphenated().to_string()),
            Expr::val(event.workspace_id.to_string()),
            Expr::val(event.actor.id().as_str()),
            Expr::val(event.actor.kind().as_storage_str()),
            Expr::val(event.private_user_id.map(PrincipalId::as_str)),
            Expr::val(event.action.as_storage_str()),
            Expr::val(event.target_id.to_string()),
            Expr::val(event.target_path.as_str()),
            Expr::val(LifecycleOutcome::Accepted.as_storage_str()),
            Expr::val(changed_field_paths),
            Expr::val(event.occurred_at),
            Expr::val(event.trace_id.as_str()),
        ])
        .to_owned();
    transaction.execute(statement).await?;
    Ok(())
}

#[cfg(any(test, feature = "test-fixtures"))]
pub(crate) async fn list_lifecycle_events_in_transaction(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    principal: &Principal,
) -> Result<Vec<AdministrativeLifecycleEvent>, Error> {
    let statement = Query::select()
        .columns([
            PrivateToolLifecycleEvents::WorkspaceId,
            PrivateToolLifecycleEvents::ActorPrincipalId,
            PrivateToolLifecycleEvents::ActorPrincipalKind,
            PrivateToolLifecycleEvents::Action,
            PrivateToolLifecycleEvents::TargetPrivateToolId,
            PrivateToolLifecycleEvents::TargetPath,
            PrivateToolLifecycleEvents::Outcome,
            PrivateToolLifecycleEvents::ChangedFieldPaths,
            PrivateToolLifecycleEvents::OccurredAtUnixNanos,
            PrivateToolLifecycleEvents::TraceId,
        ])
        .from(PrivateToolLifecycleEvents::Table)
        .and_where(Expr::col(PrivateToolLifecycleEvents::WorkspaceId).eq(workspace_id.to_string()))
        .and_where(
            Expr::col(PrivateToolLifecycleEvents::PrivateUserId)
                .eq(principal.id().as_str())
                .or(Expr::col(PrivateToolLifecycleEvents::PrivateUserId)
                    .is_null()
                    .and(
                        Expr::col(PrivateToolLifecycleEvents::ActorPrincipalId)
                            .eq(principal.id().as_str()),
                    )
                    .and(
                        Expr::col(PrivateToolLifecycleEvents::ActorPrincipalKind)
                            .eq(principal.kind().as_storage_str()),
                    )),
        )
        .order_by(PrivateToolLifecycleEvents::OccurredAtUnixNanos, Order::Asc)
        .order_by(PrivateToolLifecycleEvents::Id, Order::Asc)
        .to_owned();
    let rows: Vec<LifecycleEventRow> = transaction.fetch_all(statement).await?;
    rows.into_iter().map(LifecycleEventRow::decode).collect()
}

/// Whether `revision` is still the current definition of the Private Tool
/// `key` of `principal` at `path`, holding its row exclusively for the rest
/// of the transaction: only its owner links it.
pub(crate) async fn hold_current_revision(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    principal: &Principal,
    key: &coral_catalog::ToolKey,
    path: &PrivateToolPath,
    revision: u64,
) -> Result<bool, Error> {
    let statement = Query::select()
        .column(PrivateToolRecords::DefinitionRevision)
        .from(PrivateToolRecords::Table)
        .and_where(Expr::col(PrivateToolRecords::WorkspaceId).eq(workspace_id.to_string()))
        .and_where(Expr::col(PrivateToolRecords::Id).eq(key.as_str()))
        .and_where(Expr::col(PrivateToolRecords::PrincipalId).eq(principal.id().as_str()))
        .and_where(
            Expr::col(PrivateToolRecords::PrincipalKind).eq(principal.kind().as_storage_str()),
        )
        .and_where(Expr::col(PrivateToolRecords::Path).eq(path.as_str()))
        .and_where(Expr::col(PrivateToolRecords::DefinitionRevision).eq(stored_revision(revision)?))
        .to_owned();
    let held: Option<(i64,)> = transaction
        .fetch_optional_locked(statement, RowLock::Exclusive)
        .await?;
    Ok(held.is_some())
}

pub(crate) fn decode_diagnostics(
    json: &str,
    truncated: bool,
) -> Result<Vec<AuthoredToolDiagnostic>, Error> {
    let diagnostics: Vec<AuthoredToolDiagnostic> = serde_json::from_str(json).map_err(|error| {
        Error::CorruptData(format!("authored Tool has invalid diagnostics: {error}"))
    })?;
    if diagnostics.len() > AUTHORED_TOOL_DIAGNOSTIC_MAX_COUNT
        || diagnostics.iter().any(|diagnostic| {
            diagnostic.message().len() > AUTHORED_TOOL_DIAGNOSTIC_MESSAGE_MAX_BYTES
        })
        || (truncated && diagnostics.len() != AUTHORED_TOOL_DIAGNOSTIC_MAX_COUNT)
    {
        return Err(Error::CorruptData(
            "authored Tool diagnostics exceed their stored bounds".to_string(),
        ));
    }
    Ok(diagnostics)
}

fn current_statement(
    workspace_id: &WorkspaceId,
    principal: &Principal,
    path: &PrivateToolPath,
) -> sea_query::SelectStatement {
    let mut statement = owned_statement(workspace_id, principal, private_tool_columns());
    statement.and_where(Expr::col(PrivateToolRecords::Path).eq(path.as_str()));
    statement
}

fn private_tool_columns() -> [PrivateToolRecords; 17] {
    [
        PrivateToolRecords::Id,
        PrivateToolRecords::WorkspaceId,
        PrivateToolRecords::PrincipalId,
        PrivateToolRecords::PrincipalKind,
        PrivateToolRecords::Path,
        PrivateToolRecords::Description,
        PrivateToolRecords::Source,
        PrivateToolRecords::Declaration,
        PrivateToolRecords::DeclarationFieldsFormat,
        PrivateToolRecords::DeclarationFieldsStatus,
        PrivateToolRecords::DeclarationFieldsJson,
        PrivateToolRecords::DeclarationFieldsFailure,
        PrivateToolRecords::DiagnosticsJson,
        PrivateToolRecords::DiagnosticsTruncated,
        PrivateToolRecords::SavedAtUnixNanos,
        PrivateToolRecords::DefinitionRevision,
        PrivateToolRecords::DefaultAccessState,
    ]
}

pub(crate) fn principal_kind_from_storage(value: &str) -> Result<PrincipalKind, Error> {
    PrincipalKind::from_storage_str(value).map_err(|_error| {
        Error::CorruptData(format!(
            "Private Tool has unrecognized Principal kind '{value}'"
        ))
    })
}

pub(crate) fn stored_revision(revision: u64) -> Result<i64, Error> {
    i64::try_from(revision)
        .map_err(|_error| Error::CorruptData("authored Tool revision overflowed".to_string()))
}

pub(crate) fn access_state_from_storage(value: &str) -> Result<ToolAccessState, Error> {
    ToolAccessState::from_storage_str(value).ok_or_else(|| {
        Error::CorruptData("authored Tool has an invalid default Tool Access State".to_string())
    })
}

fn decode_revision(stored: i64) -> Result<u64, Error> {
    u64::try_from(stored)
        .ok()
        .filter(|revision| *revision > 0)
        .ok_or_else(|| {
            Error::CorruptData("Private Tool has invalid definition revision".to_string())
        })
}

/// Counts the Private Tools created in `[start, end)`,
/// across every Workspace. A replacement is not a new one. The caller
/// authorizes the read.
///
/// # Errors
///
/// Returns a database failure.
pub async fn private_tools_created(
    tx: &mut Transaction<'_>,
    start: UnixNanos,
    end: UnixNanos,
) -> Result<u64, Error> {
    let created: Option<(i64,)> = tx
        .fetch_optional(
            Query::select()
                .expr(Expr::col(PrivateToolLifecycleEvents::Id).count())
                .from(PrivateToolLifecycleEvents::Table)
                .and_where(
                    Expr::col(PrivateToolLifecycleEvents::Action)
                        .eq(LifecycleAction::Created.as_storage_str()),
                )
                .and_where(Expr::col(PrivateToolLifecycleEvents::OccurredAtUnixNanos).gte(start))
                .and_where(Expr::col(PrivateToolLifecycleEvents::OccurredAtUnixNanos).lt(end))
                .to_owned(),
        )
        .await?;
    Ok(created.map_or(0, |(created,)| u64::try_from(created).unwrap_or_default()))
}

/// When the first Private Tool was created, before `end`.
/// The caller authorizes the read.
///
/// # Errors
///
/// Returns a database failure.
pub async fn first_created_before(
    tx: &mut Transaction<'_>,
    end: UnixNanos,
) -> Result<Option<UnixNanos>, Error> {
    let first: Option<(Option<UnixNanos>,)> = tx
        .fetch_optional(
            Query::select()
                .expr(Expr::col(PrivateToolLifecycleEvents::OccurredAtUnixNanos).min())
                .from(PrivateToolLifecycleEvents::Table)
                .and_where(
                    Expr::col(PrivateToolLifecycleEvents::Action)
                        .eq(LifecycleAction::Created.as_storage_str()),
                )
                .and_where(Expr::col(PrivateToolLifecycleEvents::OccurredAtUnixNanos).lt(end))
                .to_owned(),
        )
        .await?;
    Ok(first.and_then(|(at,)| at))
}

/// Counts the Private Tools that exist now, across every Workspace. The
/// caller authorizes the read.
///
/// # Errors
///
/// Returns a database failure.
pub async fn private_tool_total(tx: &mut Transaction<'_>) -> Result<u64, Error> {
    let total: Option<(i64,)> = tx
        .fetch_optional(
            Query::select()
                .expr(Expr::col(PrivateToolRecords::Id).count())
                .from(PrivateToolRecords::Table)
                .to_owned(),
        )
        .await?;
    Ok(total.map_or(0, |(total,)| u64::try_from(total).unwrap_or_default()))
}
