use crate::authored::AuthoredToolKind;
use coral_db::{Transaction, UnixNanos};
use sea_query::{Expr, ExprTrait as _, Iden, Order, Query};
use sqlx::FromRow;

#[cfg(test)]
mod tests;

use crate::{
    BuiltinCatalogIdentity, CatalogDiagnostic, Error, ExecutionBinding, HttpMethod,
    MaterializedTool, PreparedProviderCatalog, ProviderGenerationId, ProviderSetupInput,
    ProviderSetupInputDigest, ProviderSetupInputKind, SchemaGraph, SchemaId, ToolAvailability,
    ToolKey,
};

#[derive(Iden)]
enum ProviderGenerations {
    Table,
    Id,
    InputKind,
    PinnedInput,
    InputDigest,
    Configuration,
    CredentialContract,
    SchemaGraphJson,
    TypescriptView,
    MaterializerVersion,
    CreatedAtUnixNanos,
}

#[derive(Iden)]
enum MaterializedTools {
    Table,
    ProviderGenerationId,
    ToolKey,
    RelativePath,
    Protocol,
    Method,
    Path,
    ServerUrl,
    Summary,
    Title,
    Description,
    Deprecated,
    TagsJson,
    Guidance,
    ReadOnlyHint,
    DestructiveHint,
    IdempotentHint,
    OpenWorldHint,
    DefinitionJson,
    InputSchemaJson,
    OutputSchemaJson,
    TypescriptDeclaration,
    Availability,
    DiagnosticCode,
    DiagnosticMessage,
    InputSchemaId,
    DiagnosticsJson,
    TypeReferencesJson,
    EnabledByDefault,
}

const BUILTIN_INPUT_KIND: &str = "builtin";

/// The exact input one Generation pins: a Setup's input, the identity of
/// the Built-in Provider's Coral-defined catalog, or the Private Provider's
/// catalog, which declares no Tool.
#[derive(Clone, Copy)]
pub(super) enum GenerationInput<'a> {
    Setup(&'a ProviderSetupInput),
    Builtin(&'a BuiltinCatalogIdentity),
    Code(AuthoredToolKind),
}

impl<'a> GenerationInput<'a> {
    const fn kind(self) -> &'static str {
        match self {
            Self::Setup(input) => input.kind().as_str(),
            Self::Builtin(_) => BUILTIN_INPUT_KIND,
            Self::Code(catalog) => catalog.input_kind(),
        }
    }

    fn pinned(self) -> &'a str {
        match self {
            Self::Setup(input) => input.as_str(),
            Self::Builtin(identity) => identity.as_str(),
            Self::Code(catalog) => catalog.call_root(),
        }
    }

    fn configuration(self) -> Option<&'a crate::ProviderConfiguration> {
        match self {
            Self::Setup(input) => input.configuration(),
            Self::Builtin(_) | Self::Code(_) => None,
        }
    }
}

/// A stored Generation's decoded pinned input.
enum StoredGenerationInput {
    Setup(ProviderSetupInput),
    Builtin(BuiltinCatalogIdentity),
    Code(AuthoredToolKind),
}

impl StoredGenerationInput {
    fn from_storage(kind: &str, pinned: &str) -> Result<Self, Error> {
        if let Some(catalog) = AuthoredToolKind::from_input_kind(kind) {
            return if pinned == catalog.call_root() {
                Ok(Self::Code(catalog))
            } else {
                Err(Error::CorruptData(format!(
                    "{kind} Generation pins an unknown catalog"
                )))
            };
        }
        if kind == BUILTIN_INPUT_KIND {
            return BuiltinCatalogIdentity::parse(pinned)
                .map(Self::Builtin)
                .ok_or_else(|| {
                    Error::CorruptData(
                        "built-in Generation pins a malformed catalog identity".to_string(),
                    )
                });
        }
        ProviderSetupInput::from_storage(ProviderSetupInputKind::from_storage(kind)?, pinned)
            .map(Self::Setup)
    }

    fn digest(&self) -> ProviderSetupInputDigest {
        match self {
            Self::Setup(input) => ProviderSetupInputDigest::of_setup_input(input),
            Self::Builtin(identity) => {
                ProviderSetupInputDigest::of_bytes(identity.as_str().as_bytes())
            }
            Self::Code(catalog) => {
                ProviderSetupInputDigest::of_bytes(catalog.call_root().as_bytes())
            }
        }
    }
}

#[derive(Iden)]
enum ProviderGenerationTypes {
    Table,
    ProviderGenerationId,
    Name,
    Declaration,
    ReferencesJson,
}

/// Shared types written per insert, within every database's bind limit.
const SHARED_TYPE_ROWS_PER_INSERT: usize = 256;
/// Shared type names looked up per select, within every database's bind limit.
const SHARED_TYPE_NAMES_PER_SELECT: usize = 256;
/// Tool Keys looked up per select, within every database's bind limit.
const TOOL_KEYS_PER_SELECT: usize = 256;

/// The columns of a Tool row other than its Generation, which
/// [`tool_columns`] names.
const TOOL_COLUMNS: usize = 27;
/// The values one Tool row binds: its Generation and each other column.
const TOOL_ROW_BINDS: usize = 1 + TOOL_COLUMNS;
/// Tool rows written per insert, within every database's bind limit: `SQLite`
/// binds 32,766 values per statement by default and Postgres 65,535.
const TOOL_ROWS_PER_INSERT: usize = 256;
const _: () = assert!(TOOL_ROWS_PER_INSERT * TOOL_ROW_BINDS <= 32_766);
/// An insert takes no further Tool row once the text it binds reaches this
/// many bytes, so it carries this much and one row at most. A Tool's row
/// grows with its parameters: one with 1,000 of them is about 340 KB.
const TOOL_TEXT_BYTES_PER_INSERT: usize = 4 * 1024 * 1024;

#[derive(Debug, FromRow)]
struct GenerationRow {
    id: String,
    input_kind: String,
    pinned_input: String,
    input_digest: String,
    credential_contract: String,
    schema_graph_json: String,
    typescript_view: String,
}

impl GenerationRow {
    fn decode(
        self,
    ) -> Result<(ProviderGenerationId, ProviderSetupInputDigest, SchemaGraph), Error> {
        let id = ProviderGenerationId::parse(&self.id).map_err(|_error| {
            Error::CorruptData("Provider Generation has invalid identity".to_string())
        })?;
        let pinned = StoredGenerationInput::from_storage(&self.input_kind, &self.pinned_input)
            .map_err(|_error| {
                Error::CorruptData("Provider Generation has invalid pinned input".to_string())
            })?;
        let input_digest = ProviderSetupInputDigest::parse(self.input_digest)?;
        crate::ProviderCredentialContract::from_storage(&self.credential_contract)?;
        if self.schema_graph_json.is_empty() || self.typescript_view.is_empty() {
            return Err(Error::CorruptData(
                "Provider Generation has incomplete credential or authoring material".to_string(),
            ));
        }
        if pinned.digest() != input_digest {
            return Err(Error::CorruptData(
                "Provider Generation pinned input does not match its digest".to_string(),
            ));
        }
        let schema_graph = SchemaGraph::from_storage_json(&self.schema_graph_json)?;
        Ok((id, input_digest, schema_graph))
    }
}

/// Declared effect hints; NULL is an undeclared hint.
#[derive(Debug, PartialEq, Eq, FromRow)]
struct HintColumns {
    #[sqlx(rename = "read_only_hint")]
    read_only: Option<bool>,
    #[sqlx(rename = "destructive_hint")]
    destructive: Option<bool>,
    #[sqlx(rename = "idempotent_hint")]
    idempotent: Option<bool>,
    #[sqlx(rename = "open_world_hint")]
    open_world: Option<bool>,
}

impl HintColumns {
    const fn decode(self) -> crate::ToolHints {
        crate::ToolHints::new(
            self.read_only,
            self.destructive,
            self.idempotent,
            self.open_world,
        )
    }
}

/// What a Tool's default Tool Access State is decided from.
#[derive(Debug, FromRow)]
struct PolicyColumns {
    method: Option<String>,
    #[sqlx(flatten)]
    hints: HintColumns,
    enabled_by_default: bool,
}

/// The columns a [`PolicyColumns`] decodes.
const POLICY_COLUMNS: [MaterializedTools; 6] = [
    MaterializedTools::Method,
    MaterializedTools::ReadOnlyHint,
    MaterializedTools::DestructiveHint,
    MaterializedTools::IdempotentHint,
    MaterializedTools::OpenWorldHint,
    MaterializedTools::EnabledByDefault,
];

impl PolicyColumns {
    fn decode(self) -> Result<crate::ToolPolicyFacts, Error> {
        Ok(crate::ToolPolicyFacts::new(
            self.hints.decode(),
            decode_http_method(self.method.as_deref())?,
        )
        .declaring_default(
            self.enabled_by_default
                .then_some(crate::ToolAccessState::Enabled),
        ))
    }
}

/// Reads a Tool's method column; NULL for a protocol other than HTTP.
fn decode_http_method(method: Option<&str>) -> Result<Option<HttpMethod>, Error> {
    method
        .map(|method| {
            HttpMethod::parse(method).ok_or_else(|| {
                Error::CorruptData("Materialized Tool has invalid HTTP method".to_string())
            })
        })
        .transpose()
}

#[derive(Debug, FromRow)]
struct SearchTargetRow {
    tool_key: String,
    relative_path: String,
    #[sqlx(flatten)]
    policy: PolicyColumns,
}

impl SearchTargetRow {
    fn decode(self) -> Result<crate::CatalogSearchTarget, Error> {
        let key = ToolKey::parse(&self.tool_key).map_err(|_error| {
            Error::CorruptData("search target has an invalid Tool Key".to_string())
        })?;
        if !crate::paths::valid_relative_path(&self.relative_path) {
            return Err(Error::CorruptData(
                "search target has an invalid Tool-relative path".to_string(),
            ));
        }
        Ok(crate::CatalogSearchTarget::new(
            key,
            self.relative_path,
            self.policy.decode()?,
        ))
    }
}

/// Rejects a binding whose own input schema or Tool Key disagrees with
/// the row's index columns. An HTTP binding names neither.
fn verify_schema_index(
    binding: &ExecutionBinding,
    key: &ToolKey,
    input_schema: &SchemaId,
) -> Result<(), Error> {
    match binding {
        ExecutionBinding::Mcp(binding) if binding.input_schema() != input_schema => {
            Err(Error::CorruptData(
                "MCP-backed Tool binding disagrees with its schema index".to_string(),
            ))
        }
        ExecutionBinding::Builtin(binding)
            if binding.input_schema() != input_schema || binding.tool_key() != key =>
        {
            Err(Error::CorruptData(
                "built-in Tool binding disagrees with its index".to_string(),
            ))
        }
        ExecutionBinding::Code(_) => Err(Error::CorruptData(
            "a stored Tool has a code binding, which no catalog stores".to_string(),
        )),
        ExecutionBinding::Http(_) | ExecutionBinding::Mcp(_) | ExecutionBinding::Builtin(_) => {
            Ok(())
        }
    }
}

fn decode_presentation(
    title: Option<String>,
    description: String,
    deprecated: bool,
    tags_json: &str,
    guidance: Option<String>,
) -> Result<crate::ToolPresentation, Error> {
    let presentation = crate::ToolPresentation::new(
        title,
        description,
        deprecated,
        serde_json::from_str(tags_json).map_err(|_error| {
            Error::CorruptData("Materialized Tool tags are not valid JSON".to_string())
        })?,
        guidance,
    );
    if !presentation.is_valid() {
        return Err(Error::CorruptData(
            "Materialized Tool has invalid presentation metadata".to_string(),
        ));
    }
    Ok(presentation)
}

/// The columns the search index reads of one Tool.
#[derive(Debug, FromRow)]
struct SearchableToolRow {
    tool_key: String,
    relative_path: String,
    protocol: String,
    title: Option<String>,
    description: String,
    deprecated: bool,
    tags_json: String,
    guidance: Option<String>,
    definition_json: String,
    input_schema_id: Option<String>,
}

impl SearchableToolRow {
    fn decode(
        self,
        credential_contract: &std::sync::Arc<crate::ProviderCredentialContract>,
    ) -> Result<crate::SearchableTool, Error> {
        let key = ToolKey::parse(&self.tool_key).map_err(|_error| {
            Error::CorruptData("Materialized Tool has invalid key".to_string())
        })?;
        if !crate::paths::valid_relative_path(&self.relative_path) {
            return Err(Error::CorruptData(
                "Materialized Tool has an invalid Tool-relative path".to_string(),
            ));
        }
        let presentation = decode_presentation(
            self.title,
            self.description,
            self.deprecated,
            &self.tags_json,
            self.guidance,
        )?;
        let binding = ExecutionBinding::from_storage_json(
            &self.protocol,
            &self.definition_json,
            credential_contract,
        )?;
        let input_schema = SchemaId::from_storage(self.input_schema_id.ok_or_else(|| {
            Error::CorruptData("Materialized Tool has no input schema identity".to_string())
        })?)?;
        verify_schema_index(&binding, &key, &input_schema)?;
        Ok(crate::SearchableTool::new(
            key,
            self.relative_path,
            presentation,
            binding,
            input_schema,
        ))
    }
}

#[derive(Debug, FromRow)]
struct ToolListingRow {
    tool_key: String,
    relative_path: String,
    tags_json: String,
    #[sqlx(flatten)]
    policy: PolicyColumns,
    availability: String,
    diagnostics_json: Option<String>,
}

impl ToolListingRow {
    fn decode(self) -> Result<crate::ToolListing, Error> {
        let key = ToolKey::parse(&self.tool_key)
            .map_err(|_error| Error::CorruptData("Tool listing has invalid key".into()))?;
        if !crate::paths::valid_relative_path(&self.relative_path) {
            return Err(Error::CorruptData("Tool listing has invalid path".into()));
        }
        let tags: Vec<String> = serde_json::from_str(&self.tags_json)
            .map_err(|_error| Error::CorruptData("Tool listing tags are invalid".into()))?;
        if tags.iter().any(|tag| tag.trim().is_empty()) {
            return Err(Error::CorruptData("Tool listing has an empty tag".into()));
        }
        let availability = ToolAvailability::from_storage_str(&self.availability)?;
        let diagnostics = CatalogDiagnostic::list_from_storage(
            self.diagnostics_json
                .as_deref()
                .ok_or_else(|| Error::CorruptData("Tool listing has no diagnostics".into()))?,
        )?;
        let unavailable = diagnostics
            .iter()
            .any(crate::CatalogDiagnostic::is_blocking);
        if unavailable != (availability == ToolAvailability::Unavailable) {
            return Err(Error::CorruptData(
                "Tool listing has inconsistent availability".into(),
            ));
        }
        Ok(crate::ToolListing {
            key,
            relative_path: self.relative_path,
            tags,
            policy: self.policy.decode()?,
            availability,
            diagnostics,
        })
    }
}

#[derive(Debug, FromRow)]
struct ToolSummaryRow {
    summary: String,
    description: String,
    #[sqlx(flatten)]
    listing: ToolListingRow,
}

impl ToolSummaryRow {
    fn decode(self) -> Result<crate::ToolSummary, Error> {
        if self.summary.is_empty() {
            return Err(Error::CorruptData("Tool summary has no summary".into()));
        }
        if !crate::types::valid_presentation_text(&self.description) {
            return Err(Error::CorruptData(
                "Tool summary has invalid description".into(),
            ));
        }
        let listing = self.listing.decode()?;
        Ok(crate::ToolSummary {
            key: listing.key,
            relative_path: listing.relative_path,
            summary: self.summary,
            description: self.description,
            tags: listing.tags,
            hints: listing.policy.hints(),
            availability: listing.availability,
            diagnostics: listing.diagnostics,
        })
    }
}

#[derive(Debug, PartialEq, Eq, FromRow)]
struct ToolRow {
    tool_key: String,
    relative_path: String,
    protocol: String,
    method: Option<String>,
    path: Option<String>,
    server_url: Option<String>,
    summary: String,
    title: Option<String>,
    description: String,
    deprecated: bool,
    tags_json: String,
    guidance: Option<String>,
    #[sqlx(flatten)]
    hints: HintColumns,
    definition_json: String,
    input_schema_json: String,
    output_schema_json: String,
    typescript_declaration: String,
    availability: String,
    diagnostic_code: Option<String>,
    diagnostic_message: Option<String>,
    input_schema_id: Option<String>,
    diagnostics_json: Option<String>,
    type_references_json: String,
    enabled_by_default: bool,
}

impl ToolRow {
    #[expect(
        clippy::too_many_lines,
        reason = "one persisted Tool row validates every protocol-specific invariant"
    )]
    fn decode(
        self,
        credential_contract: &std::sync::Arc<crate::ProviderCredentialContract>,
    ) -> Result<MaterializedTool, Error> {
        let key = ToolKey::parse(&self.tool_key).map_err(|_error| {
            Error::CorruptData("Materialized Tool has invalid key".to_string())
        })?;
        if self.relative_path.is_empty()
            || self.summary.is_empty()
            || self.definition_json.is_empty()
            || self.input_schema_json.is_empty()
            || self.output_schema_json.is_empty()
        {
            return Err(Error::CorruptData(
                "Materialized Tool has incomplete binding or summary".to_string(),
            ));
        }
        if self.typescript_declaration.is_empty() {
            return Err(Error::CorruptData(
                "Materialized Tool has no TypeScript declaration".to_string(),
            ));
        }
        let type_references: Vec<String> = serde_json::from_str(&self.type_references_json)
            .map_err(|_error| {
                Error::CorruptData(
                    "Materialized Tool type references are not valid JSON".to_string(),
                )
            })?;
        let presentation = decode_presentation(
            self.title,
            self.description,
            self.deprecated,
            &self.tags_json,
            self.guidance,
        )?;
        let binding = ExecutionBinding::from_storage_json(
            &self.protocol,
            &self.definition_json,
            credential_contract,
        )?;
        let hints = self.hints.decode();
        let availability = ToolAvailability::from_storage_str(&self.availability)?;
        let stored_diagnostic = match (self.diagnostic_code, self.diagnostic_message) {
            (Some(code), Some(message)) => Some(CatalogDiagnostic::from_storage(code, message)?),
            (None, None) => None,
            _ => {
                return Err(Error::CorruptData(
                    "Materialized Tool has partial diagnostic evidence".to_string(),
                ));
            }
        };
        let input_schema = SchemaId::from_storage(self.input_schema_id.ok_or_else(|| {
            Error::CorruptData("Materialized Tool has no input schema identity".to_string())
        })?)?;
        let diagnostics_json = self.diagnostics_json.ok_or_else(|| {
            Error::CorruptData("Materialized Tool has no diagnostic collection".to_string())
        })?;
        let diagnostics = CatalogDiagnostic::list_from_storage(&diagnostics_json)?;
        let diagnostic = diagnostics
            .iter()
            .find(|diagnostic| diagnostic.is_blocking());
        if diagnostic != stored_diagnostic.as_ref()
            || diagnostic.is_some() != (availability == ToolAvailability::Unavailable)
        {
            return Err(Error::CorruptData(
                "Materialized Tool has inconsistent availability evidence".to_string(),
            ));
        }
        verify_schema_index(&binding, &key, &input_schema)?;
        let binding_json = match &binding {
            ExecutionBinding::Http(binding) => {
                let method = self
                    .method
                    .as_deref()
                    .and_then(HttpMethod::parse)
                    .ok_or_else(|| {
                        Error::CorruptData("Materialized Tool has invalid HTTP method".to_string())
                    })?;
                let path = self
                    .path
                    .as_deref()
                    .ok_or_else(|| Error::CorruptData("HTTP Tool has no path index".to_string()))?;
                if binding.method() != method
                    || binding.path_template() != path
                    || binding.server_url() != self.server_url.as_deref()
                    || (availability == ToolAvailability::Available
                        && self.server_url.as_deref().is_none_or(str::is_empty))
                    || hints != crate::ToolHints::default()
                {
                    return Err(Error::CorruptData(
                        "Materialized Tool binding disagrees with its index".to_string(),
                    ));
                }
                // A binding stored with its own contract re-encodes without
                // it, so it compares equal to the same binding prepared today.
                binding.to_storage_json()?
            }
            ExecutionBinding::Mcp(_) => {
                if self.method.is_some() || self.path.is_some() || self.server_url.is_some() {
                    return Err(Error::CorruptData(
                        "MCP-backed Tool has an HTTP index".to_string(),
                    ));
                }
                self.definition_json
            }
            ExecutionBinding::Builtin(_) => {
                if self.method.is_some() || self.path.is_some() || self.server_url.is_some() {
                    return Err(Error::CorruptData(
                        "built-in Tool has an HTTP index".to_string(),
                    ));
                }
                self.definition_json
            }
            // `verify_schema_index` refused it above.
            ExecutionBinding::Code(_) => {
                return Err(Error::CorruptData(
                    "a stored Tool has a code binding, which no catalog stores".to_string(),
                ));
            }
        };
        Ok(MaterializedTool::new(
            key,
            self.relative_path,
            self.summary,
            presentation,
            hints,
            binding,
            binding_json,
            input_schema,
            self.input_schema_json,
            self.output_schema_json,
            self.typescript_declaration,
            type_references,
            diagnostics,
            diagnostics_json,
        )
        .declaring_default(
            self.enabled_by_default
                .then_some(crate::ToolAccessState::Enabled),
        ))
    }
}

pub(super) async fn publish_generation(
    transaction: &mut Transaction<'_>,
    input: GenerationInput<'_>,
    input_digest: &ProviderSetupInputDigest,
    prepared: PreparedProviderCatalog,
    materializer_version: &str,
    created_at: UnixNanos,
) -> Result<ProviderGenerationId, Error> {
    let generation_id = ProviderGenerationId::generate();
    let contract = prepared.credential_contract().to_storage()?;
    let parts = prepared.into_parts();
    insert_generation(
        transaction,
        &generation_id,
        input,
        input_digest,
        &contract,
        &parts.schema_graph_json,
        &parts.typescript_view,
        materializer_version,
        created_at,
    )
    .await?;
    insert_tools(transaction, &generation_id, &parts.tools).await?;
    insert_shared_types(transaction, &generation_id, &parts.shared_types).await?;
    Ok(generation_id)
}

async fn insert_shared_types(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
    shared_types: &crate::schema::SharedTypes,
) -> Result<(), Error> {
    let rows = shared_types.iter().collect::<Vec<_>>();
    for chunk in rows.chunks(SHARED_TYPE_ROWS_PER_INSERT) {
        let mut statement = Query::insert()
            .into_table(ProviderGenerationTypes::Table)
            .columns([
                ProviderGenerationTypes::ProviderGenerationId,
                ProviderGenerationTypes::Name,
                ProviderGenerationTypes::Declaration,
                ProviderGenerationTypes::ReferencesJson,
            ])
            .to_owned();
        for (name, shared) in chunk {
            let references = serde_json::to_string(&shared.references).map_err(|_error| {
                Error::CorruptData("shared type references cannot be encoded".to_string())
            })?;
            statement.values_panic([
                Expr::val(generation_id.to_string()),
                Expr::val(*name),
                Expr::val(shared.declaration.as_str()),
                Expr::val(references),
            ]);
        }
        transaction.execute(statement).await?;
    }
    Ok(())
}

/// Loads the shared types of one Generation with the given names. A name with
/// no shared type is left out.
pub(super) async fn load_shared_types(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
    names: &[String],
) -> Result<Vec<(String, crate::schema::SharedType)>, Error> {
    #[derive(FromRow)]
    struct TypeRow {
        name: String,
        declaration: String,
        references_json: String,
    }
    let mut shared_types = Vec::with_capacity(names.len());
    for chunk in names.chunks(SHARED_TYPE_NAMES_PER_SELECT) {
        let rows: Vec<TypeRow> = transaction
            .fetch_all(
                Query::select()
                    .columns([
                        ProviderGenerationTypes::Name,
                        ProviderGenerationTypes::Declaration,
                        ProviderGenerationTypes::ReferencesJson,
                    ])
                    .from(ProviderGenerationTypes::Table)
                    .and_where(
                        Expr::col(ProviderGenerationTypes::ProviderGenerationId)
                            .eq(generation_id.to_string()),
                    )
                    .and_where(
                        Expr::col(ProviderGenerationTypes::Name)
                            .is_in(chunk.iter().map(String::as_str)),
                    )
                    .to_owned(),
            )
            .await?;
        for row in rows {
            let references = serde_json::from_str(&row.references_json).map_err(|_error| {
                Error::CorruptData("shared type references are not valid JSON".to_string())
            })?;
            shared_types.push((
                row.name,
                crate::schema::SharedType {
                    declaration: row.declaration,
                    references,
                },
            ));
        }
    }
    Ok(shared_types)
}

/// The only write to a Generation's row. `SchemaGraphCache` never invalidates
/// an entry because the row is never updated and its id is never reused.
#[expect(
    clippy::too_many_arguments,
    reason = "one immutable Generation row receives its complete package evidence"
)]
async fn insert_generation(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
    input: GenerationInput<'_>,
    input_digest: &ProviderSetupInputDigest,
    credential_contract: &str,
    schema_graph_json: &str,
    typescript_view: &str,
    materializer_version: &str,
    created_at: UnixNanos,
) -> Result<(), Error> {
    let statement = Query::insert()
        .into_table(ProviderGenerations::Table)
        .columns([
            ProviderGenerations::Id,
            ProviderGenerations::InputKind,
            ProviderGenerations::PinnedInput,
            ProviderGenerations::InputDigest,
            ProviderGenerations::Configuration,
            ProviderGenerations::CredentialContract,
            ProviderGenerations::SchemaGraphJson,
            ProviderGenerations::TypescriptView,
            ProviderGenerations::MaterializerVersion,
            ProviderGenerations::CreatedAtUnixNanos,
        ])
        .values_panic([
            Expr::val(generation_id.to_string()),
            Expr::val(input.kind()),
            Expr::val(input.pinned()),
            Expr::val(input_digest.as_str()),
            Expr::val(
                input
                    .configuration()
                    .map(serde_json::to_string)
                    .transpose()
                    .map_err(|_invalid| Error::CorruptData("invalid configuration".into()))?,
            ),
            Expr::val(credential_contract),
            Expr::val(schema_graph_json),
            Expr::val(typescript_view),
            Expr::val(materializer_version),
            Expr::val(created_at),
        ])
        .to_owned();
    transaction.execute(statement).await?;
    Ok(())
}

/// Writes a Generation's Tool rows, many per statement. A statement per Tool
/// is a round trip to Postgres for each Tool of a large Provider, inside the
/// publication's transaction.
///
/// The rows and their order are the ones a statement per Tool writes, so a
/// row the database rejects fails the publish at the same Tool.
async fn insert_tools(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
    tools: &[MaterializedTool],
) -> Result<(), Error> {
    let generation_id = generation_id.to_string();
    let mut tools = tools.iter().peekable();
    while tools.peek().is_some() {
        let mut statement = Query::insert()
            .into_table(MaterializedTools::Table)
            .columns(std::iter::once(MaterializedTools::ProviderGenerationId).chain(tool_columns()))
            .to_owned();
        let mut rows = 0;
        let mut text_bytes = 0;
        while rows < TOOL_ROWS_PER_INSERT && text_bytes < TOOL_TEXT_BYTES_PER_INSERT {
            let Some(tool) = tools.next() else {
                break;
            };
            let values = tool_values(&generation_id, tool)?;
            text_bytes += values.iter().map(text_bytes_of).sum::<usize>();
            rows += 1;
            statement.values_panic(values);
        }
        transaction.execute(statement).await?;
    }
    Ok(())
}

/// The bytes a bound text value carries; nothing for any other expression.
fn text_bytes_of(value: &Expr) -> usize {
    match value {
        Expr::Value(sea_query::Value::String(Some(text))) => text.len(),
        _ => 0,
    }
}

/// One Tool row: its Generation, then a value for each of [`tool_columns`],
/// in that order.
fn tool_values(
    generation_id: &str,
    tool: &MaterializedTool,
) -> Result<[Expr; TOOL_ROW_BINDS], Error> {
    let (method, path, server_url) = tool.http_index();
    Ok([
        Expr::val(generation_id),
        Expr::val(tool.key().as_str()),
        Expr::val(tool.relative_path()),
        Expr::val(tool.binding_kind()),
        Expr::val(method),
        Expr::val(path),
        Expr::val(server_url),
        Expr::val(tool.summary()),
        Expr::val(tool.presentation().title()),
        Expr::val(tool.presentation().description()),
        Expr::val(tool.presentation().deprecated()),
        Expr::val(
            serde_json::to_string(tool.presentation().tags())
                .map_err(|_error| Error::CorruptData("Tool tags cannot be encoded".to_string()))?,
        ),
        Expr::val(tool.presentation().guidance()),
        Expr::val(tool.hints().read_only()),
        Expr::val(tool.hints().destructive()),
        Expr::val(tool.hints().idempotent()),
        Expr::val(tool.hints().open_world()),
        Expr::val(tool.binding_json()),
        Expr::val(tool.input_schema_json()),
        Expr::val(tool.output_schema_json()),
        Expr::val(tool.typescript_declaration()),
        Expr::val(tool.availability().as_storage_str()),
        Expr::val(
            tool.diagnostic()
                .map(|diagnostic| diagnostic.code().to_string()),
        ),
        Expr::val(
            tool.diagnostic()
                .map(|diagnostic| diagnostic.message().to_string()),
        ),
        Expr::val(tool.input_schema().as_str()),
        Expr::val(tool.diagnostics_json()),
        Expr::val(
            serde_json::to_string(tool.type_references()).map_err(|_error| {
                Error::CorruptData("Tool type references cannot be encoded".to_string())
            })?,
        ),
        Expr::val(tool.policy_facts().declares_enabled_by_default()),
    ])
}

/// Reads the Setup input kind a Generation pins; `None` for a built-in Generation.
pub(super) async fn load_setup_input_kind(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<Option<ProviderSetupInputKind>, Error> {
    let row: Option<(String,)> = transaction
        .fetch_optional(
            Query::select()
                .column(ProviderGenerations::InputKind)
                .from(ProviderGenerations::Table)
                .and_where(Expr::col(ProviderGenerations::Id).eq(generation_id.to_string()))
                .to_owned(),
        )
        .await?;
    let (kind,) =
        row.ok_or_else(|| Error::CorruptData("Provider has no active Generation".to_string()))?;
    if kind == BUILTIN_INPUT_KIND {
        return Ok(None);
    }
    ProviderSetupInputKind::from_storage(&kind).map(Some)
}

/// Reads the exact Setup input a Generation pins; `None` for a built-in Generation.
pub(super) async fn load_setup_input(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<Option<ProviderSetupInput>, Error> {
    let row = load_generation(transaction, generation_id).await?;
    if row.input_kind == BUILTIN_INPUT_KIND {
        row.decode()?;
        return Ok(None);
    }
    let input = ProviderSetupInput::from_storage(
        ProviderSetupInputKind::from_storage(&row.input_kind)?,
        &row.pinned_input,
    )?;
    row.decode()?;
    Ok(Some(input))
}

/// Reports whether a Generation's Tools have code Execution Bindings: it
/// pins the Private or the Shared Provider's catalog, whose Tools Coral
/// performs from their source.
pub(super) async fn generation_binds_code(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<bool, Error> {
    let row: Option<(String,)> = transaction
        .fetch_optional(
            Query::select()
                .column(ProviderGenerations::InputKind)
                .from(ProviderGenerations::Table)
                .and_where(Expr::col(ProviderGenerations::Id).eq(generation_id.to_string()))
                .to_owned(),
        )
        .await?;
    let (kind,) =
        row.ok_or_else(|| Error::CorruptData("Provider has no retained Generation".to_string()))?;
    Ok(AuthoredToolKind::from_input_kind(&kind).is_some())
}

/// Reads the catalog identity a built-in Generation pins, checked against
/// the Generation's input digest.
pub(super) async fn load_builtin_identity(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<BuiltinCatalogIdentity, Error> {
    let row: Option<(String, String, String)> = transaction
        .fetch_optional(
            Query::select()
                .columns([
                    ProviderGenerations::InputKind,
                    ProviderGenerations::PinnedInput,
                    ProviderGenerations::InputDigest,
                ])
                .from(ProviderGenerations::Table)
                .and_where(Expr::col(ProviderGenerations::Id).eq(generation_id.to_string()))
                .to_owned(),
        )
        .await?;
    let (kind, pinned, digest) =
        row.ok_or_else(|| Error::CorruptData("Provider has no active Generation".to_string()))?;
    let pinned = StoredGenerationInput::from_storage(&kind, &pinned)?;
    if pinned.digest() != ProviderSetupInputDigest::parse(digest)? {
        return Err(Error::CorruptData(
            "Provider Generation pinned input does not match its digest".to_string(),
        ));
    }
    match pinned {
        StoredGenerationInput::Builtin(identity) => Ok(identity),
        StoredGenerationInput::Setup(_) | StoredGenerationInput::Code(_) => Err(
            Error::CorruptData("the Built-in Provider's Generation pins another input".to_string()),
        ),
    }
}

async fn load_generation(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<GenerationRow, Error> {
    transaction
        .fetch_optional(
            Query::select()
                .columns([
                    ProviderGenerations::Id,
                    ProviderGenerations::InputKind,
                    ProviderGenerations::PinnedInput,
                    ProviderGenerations::InputDigest,
                    ProviderGenerations::CredentialContract,
                    ProviderGenerations::SchemaGraphJson,
                    ProviderGenerations::TypescriptView,
                ])
                .from(ProviderGenerations::Table)
                .and_where(Expr::col(ProviderGenerations::Id).eq(generation_id.to_string()))
                .to_owned(),
        )
        .await?
        .ok_or_else(|| Error::CorruptData("Provider has no active Generation".to_string()))
}

pub(super) async fn load_configuration(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<Option<crate::ProviderConfiguration>, Error> {
    #[derive(FromRow)]
    struct ConfigurationRow {
        configuration: Option<String>,
    }
    let row: Option<ConfigurationRow> = transaction
        .fetch_optional(
            Query::select()
                .column(ProviderGenerations::Configuration)
                .from(ProviderGenerations::Table)
                .and_where(Expr::col(ProviderGenerations::Id).eq(generation_id.to_string()))
                .to_owned(),
        )
        .await?;
    row.ok_or_else(|| Error::CorruptData("missing provider generation".into()))?
        .configuration
        .map(|value| {
            serde_json::from_str(&value)
                .map_err(|_invalid| Error::CorruptData("invalid provider configuration".into()))
        })
        .transpose()
}

pub(super) async fn generation_fingerprint(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<crate::ProviderGenerationFingerprint, Error> {
    let row = load_generation(transaction, generation_id).await?;
    let schema_graph_json = row.schema_graph_json.clone();
    let typescript_view = row.typescript_view.clone();
    let (stored_id, _input_digest, schema_graph) = row.decode()?;
    let credential_contract = retained_credential_contract(transaction, &stored_id).await?;
    let tools = catalog_tools_under(transaction, &stored_id, &credential_contract).await?;
    verify_tool_schema_references(&schema_graph, &tools)?;
    let configuration_json = load_configuration(transaction, generation_id)
        .await?
        .map(|configuration| serde_json::to_string(&configuration))
        .transpose()
        .map_err(|_invalid| Error::CorruptData("invalid provider configuration".into()))?;
    Ok(crate::ProviderGenerationFingerprint::from_material(
        &schema_graph_json,
        &typescript_view,
        &tools,
        configuration_json.as_deref(),
        &credential_contract,
    ))
}

pub(super) async fn load_credential_contract(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<crate::ProviderCredentialContract, Error> {
    retained_credential_contract(transaction, generation_id)
        .await
        .map(std::sync::Arc::unwrap_or_clone)
}

/// The credential contract a retained Generation keeps once for all its
/// Tools, read in the one query that also proves the Generation exists.
async fn retained_credential_contract(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<std::sync::Arc<crate::ProviderCredentialContract>, Error> {
    let row: Option<(String,)> = transaction
        .fetch_optional(
            Query::select()
                .column(ProviderGenerations::CredentialContract)
                .from(ProviderGenerations::Table)
                .and_where(Expr::col(ProviderGenerations::Id).eq(generation_id.to_string()))
                .to_owned(),
        )
        .await?;
    let (value,) = row.ok_or_else(no_retained_generation)?;
    crate::ProviderCredentialContract::from_storage(&value).map(std::sync::Arc::new)
}

pub(super) async fn generation_publication_times(
    transaction: &mut Transaction<'_>,
    ids: &[ProviderGenerationId],
) -> Result<std::collections::BTreeMap<ProviderGenerationId, UnixNanos>, Error> {
    let mut times = std::collections::BTreeMap::new();
    for ids in ids.chunks(256) {
        let rows: Vec<(String, UnixNanos)> = transaction
            .fetch_all(
                Query::select()
                    .columns([
                        ProviderGenerations::Id,
                        ProviderGenerations::CreatedAtUnixNanos,
                    ])
                    .from(ProviderGenerations::Table)
                    .and_where(
                        Expr::col(ProviderGenerations::Id)
                            .is_in(ids.iter().map(ToString::to_string)),
                    )
                    .to_owned(),
            )
            .await?;
        for (id, at) in rows {
            let id = ProviderGenerationId::parse(&id)
                .map_err(|_error| Error::CorruptData("invalid publication identity".to_string()))?;
            times.insert(id, at);
        }
    }
    Ok(times)
}

pub(super) async fn load_schema_graph(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<SchemaGraph, Error> {
    load_stored_schema_graph(transaction, generation_id)
        .await?
        .parse()
}

/// One Generation's schema graph as its row stores it, read and not yet
/// parsed.
pub(super) struct StoredSchemaGraph(String);

impl StoredSchemaGraph {
    /// Parses and checks the stored graph. It computes without awaiting: see
    /// [`SchemaGraphCache`](crate::SchemaGraphCache) for how long.
    pub(super) fn parse(self) -> Result<SchemaGraph, Error> {
        SchemaGraph::from_storage_json(&self.0)
    }
}

/// Reads one Generation's stored schema graph and leaves the parse to the
/// caller, who may run it off its task.
pub(super) async fn load_stored_schema_graph(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<StoredSchemaGraph, Error> {
    let row: Option<(String,)> = transaction
        .fetch_optional(
            Query::select()
                .column(ProviderGenerations::SchemaGraphJson)
                .from(ProviderGenerations::Table)
                .and_where(Expr::col(ProviderGenerations::Id).eq(generation_id.to_string()))
                .to_owned(),
        )
        .await?;
    let (schema_graph_json,) = row.ok_or_else(|| {
        Error::CorruptData("Provider has no retained Generation schema graph".to_string())
    })?;
    Ok(StoredSchemaGraph(schema_graph_json))
}

pub(super) async fn verify_generation(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<(), Error> {
    let row = load_generation(transaction, generation_id).await?;
    let (stored_id, _input_digest, schema_graph) = row.decode()?;
    let tools = load_catalog_tools(transaction, &stored_id).await?;
    verify_tool_schema_references(&schema_graph, &tools)?;
    if tools.is_empty() {
        return Err(Error::CorruptData(
            "Materialized Catalog contains no Tools".to_string(),
        ));
    }
    Ok(())
}

pub(super) async fn available_search_targets(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<Vec<crate::CatalogSearchTarget>, Error> {
    require_generation(transaction, generation_id).await?;
    let rows: Vec<SearchTargetRow> = transaction
        .fetch_all(
            Query::select()
                .columns([MaterializedTools::ToolKey, MaterializedTools::RelativePath])
                .columns(POLICY_COLUMNS)
                .from(MaterializedTools::Table)
                .and_where(
                    Expr::col(MaterializedTools::ProviderGenerationId)
                        .eq(generation_id.to_string()),
                )
                .and_where(
                    Expr::col(MaterializedTools::Availability)
                        .eq(ToolAvailability::Available.as_storage_str()),
                )
                .order_by(MaterializedTools::ToolKey, Order::Asc)
                .to_owned(),
        )
        .await?;
    rows.into_iter().map(SearchTargetRow::decode).collect()
}

const SEARCHABLE_TOOL_COLUMNS: [MaterializedTools; 10] = [
    MaterializedTools::ToolKey,
    MaterializedTools::RelativePath,
    MaterializedTools::Protocol,
    MaterializedTools::Title,
    MaterializedTools::Description,
    MaterializedTools::Deprecated,
    MaterializedTools::TagsJson,
    MaterializedTools::Guidance,
    MaterializedTools::DefinitionJson,
    MaterializedTools::InputSchemaId,
];

fn searchable_tools_query(generation_id: &ProviderGenerationId) -> sea_query::SelectStatement {
    Query::select()
        .columns(SEARCHABLE_TOOL_COLUMNS)
        .from(MaterializedTools::Table)
        .and_where(Expr::col(MaterializedTools::ProviderGenerationId).eq(generation_id.to_string()))
        .and_where(
            Expr::col(MaterializedTools::Availability)
                .eq(ToolAvailability::Available.as_storage_str()),
        )
        .order_by(MaterializedTools::ToolKey, Order::Asc)
        .to_owned()
}

pub(super) async fn searchable_tools(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<Vec<crate::SearchableTool>, Error> {
    let contract = retained_credential_contract(transaction, generation_id).await?;
    let rows: Vec<SearchableToolRow> = transaction
        .fetch_all(searchable_tools_query(generation_id))
        .await?;
    rows.into_iter().map(|row| row.decode(&contract)).collect()
}

pub(super) async fn searchable_tools_by_keys(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
    keys: &[ToolKey],
) -> Result<Vec<crate::SearchableTool>, Error> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let contract = retained_credential_contract(transaction, generation_id).await?;
    let unique_keys: Vec<&str> = keys
        .iter()
        .map(ToolKey::as_str)
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    let mut tools = Vec::with_capacity(unique_keys.len());
    for chunk in unique_keys.chunks(TOOL_KEYS_PER_SELECT) {
        let mut query = searchable_tools_query(generation_id);
        query.and_where(Expr::col(MaterializedTools::ToolKey).is_in(chunk.iter().copied()));
        let rows: Vec<SearchableToolRow> = transaction.fetch_all(query).await?;
        for row in rows {
            tools.push(row.decode(&contract)?);
        }
    }
    Ok(tools)
}

/// The columns a [`ToolListingRow`] decodes.
const TOOL_LISTING_COLUMNS: [MaterializedTools; 11] = [
    MaterializedTools::ToolKey,
    MaterializedTools::RelativePath,
    MaterializedTools::TagsJson,
    MaterializedTools::ReadOnlyHint,
    MaterializedTools::DestructiveHint,
    MaterializedTools::IdempotentHint,
    MaterializedTools::OpenWorldHint,
    MaterializedTools::Method,
    MaterializedTools::EnabledByDefault,
    MaterializedTools::Availability,
    MaterializedTools::DiagnosticsJson,
];

/// One page of `columns` in Tool Key order, with one lookahead row.
fn tool_page_query(
    system: coral_db::DatabaseSystem,
    columns: impl IntoIterator<Item = MaterializedTools>,
    generation_id: &ProviderGenerationId,
    after: Option<&ToolKey>,
    page_size: u32,
) -> sea_query::SelectStatement {
    // Match ToolKey's ordinal ordering regardless of the Postgres locale.
    // SQLite's TEXT columns use BINARY by default. This also keeps the exclusive
    // cursor predicate consistent with the transport's continuation ordering.
    let key = match system {
        coral_db::DatabaseSystem::Sqlite => Expr::col(MaterializedTools::ToolKey),
        coral_db::DatabaseSystem::Postgres => Expr::cust("\"tool_key\" COLLATE \"C\""),
    };
    let mut query = Query::select();
    query
        .columns(columns)
        .from(MaterializedTools::Table)
        .and_where(Expr::col(MaterializedTools::ProviderGenerationId).eq(generation_id.to_string()))
        .order_by_expr(key.clone(), Order::Asc)
        .limit(u64::from(page_size) + 1);
    if let Some(after) = after {
        query.and_where(key.gt(after.as_str()));
    }
    query
}

pub(super) async fn load_tool_summaries(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
    after: Option<&ToolKey>,
    page_size: u32,
) -> Result<Vec<crate::ToolSummary>, Error> {
    require_generation(transaction, generation_id).await?;
    let query = tool_page_query(
        transaction.system(),
        TOOL_LISTING_COLUMNS
            .into_iter()
            .chain([MaterializedTools::Summary, MaterializedTools::Description]),
        generation_id,
        after,
        page_size,
    );
    let rows: Vec<ToolSummaryRow> = transaction.fetch_all(query).await?;
    rows.into_iter().map(ToolSummaryRow::decode).collect()
}

pub(super) async fn load_tool_listings(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
    after: Option<&ToolKey>,
    page_size: u32,
) -> Result<Vec<crate::ToolListing>, Error> {
    require_generation(transaction, generation_id).await?;
    let query = tool_page_query(
        transaction.system(),
        TOOL_LISTING_COLUMNS,
        generation_id,
        after,
        page_size,
    );
    let rows: Vec<ToolListingRow> = transaction.fetch_all(query).await?;
    rows.into_iter().map(ToolListingRow::decode).collect()
}

pub(super) async fn load_tool_summary_by_relative_path(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
    relative_path: &str,
) -> Result<Option<crate::ToolSummary>, Error> {
    require_generation(transaction, generation_id).await?;
    let row: Option<ToolSummaryRow> = transaction
        .fetch_optional(
            Query::select()
                .columns(TOOL_LISTING_COLUMNS)
                .columns([MaterializedTools::Summary, MaterializedTools::Description])
                .from(MaterializedTools::Table)
                .and_where(
                    Expr::col(MaterializedTools::ProviderGenerationId)
                        .eq(generation_id.to_string()),
                )
                .and_where(Expr::col(MaterializedTools::RelativePath).eq(relative_path))
                .to_owned(),
        )
        .await?;
    row.map(ToolSummaryRow::decode).transpose()
}

pub(super) async fn load_catalog_tools(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<Vec<MaterializedTool>, Error> {
    let contract = retained_credential_contract(transaction, generation_id).await?;
    catalog_tools_under(transaction, generation_id, &contract).await
}

/// Every Tool of a Generation whose credential contract is `contract`.
async fn catalog_tools_under(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
    contract: &std::sync::Arc<crate::ProviderCredentialContract>,
) -> Result<Vec<MaterializedTool>, Error> {
    let rows: Vec<ToolRow> = transaction
        .fetch_all(
            Query::select()
                .columns(tool_columns())
                .from(MaterializedTools::Table)
                .and_where(
                    Expr::col(MaterializedTools::ProviderGenerationId)
                        .eq(generation_id.to_string()),
                )
                .order_by(MaterializedTools::ToolKey, Order::Asc)
                .to_owned(),
        )
        .await?;
    rows.into_iter().map(|row| row.decode(contract)).collect()
}

pub(super) async fn load_tool_paths(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<Vec<crate::ToolPathAssignment>, Error> {
    require_generation(transaction, generation_id).await?;
    let rows: Vec<(String, String)> = transaction
        .fetch_all(
            Query::select()
                .columns([MaterializedTools::ToolKey, MaterializedTools::RelativePath])
                .from(MaterializedTools::Table)
                .and_where(
                    Expr::col(MaterializedTools::ProviderGenerationId)
                        .eq(generation_id.to_string()),
                )
                .order_by(MaterializedTools::ToolKey, Order::Asc)
                .to_owned(),
        )
        .await?;
    rows.into_iter()
        .map(|(key, relative_path)| {
            let key = ToolKey::parse(&key).map_err(|_error| {
                Error::CorruptData("Tool path has an invalid Tool Key".to_string())
            })?;
            if !crate::paths::valid_relative_path(&relative_path) {
                return Err(Error::CorruptData(
                    "Tool path has an invalid Tool-relative path".to_string(),
                ));
            }
            Ok(crate::ToolPathAssignment::new(key, relative_path))
        })
        .collect()
}

pub(super) async fn tool_exists(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
    tool_key: &ToolKey,
) -> Result<bool, Error> {
    let row: Option<(i32,)> = transaction
        .fetch_optional(
            Query::select()
                .expr(Expr::val(1_i32))
                .from(MaterializedTools::Table)
                .and_where(
                    Expr::col(MaterializedTools::ProviderGenerationId)
                        .eq(generation_id.to_string()),
                )
                .and_where(Expr::col(MaterializedTools::ToolKey).eq(tool_key.as_str()))
                .to_owned(),
        )
        .await?;
    Ok(row.is_some())
}

pub(super) async fn load_tool(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
    tool_key: &ToolKey,
) -> Result<Option<MaterializedTool>, Error> {
    load_one_tool(
        transaction,
        generation_id,
        Expr::col(MaterializedTools::ToolKey).eq(tool_key.as_str()),
    )
    .await
}

pub(super) async fn load_tool_policy_facts(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
    keys: &[ToolKey],
) -> Result<std::collections::BTreeMap<ToolKey, crate::ToolPolicyFacts>, Error> {
    #[derive(FromRow)]
    struct Row {
        tool_key: String,
        #[sqlx(flatten)]
        policy: PolicyColumns,
    }
    require_generation(transaction, generation_id).await?;
    let rows: Vec<Row> = transaction
        .fetch_all(
            Query::select()
                .column(MaterializedTools::ToolKey)
                .columns(POLICY_COLUMNS)
                .from(MaterializedTools::Table)
                .and_where(
                    Expr::col(MaterializedTools::ProviderGenerationId)
                        .eq(generation_id.to_string()),
                )
                .and_where(
                    Expr::col(MaterializedTools::ToolKey).is_in(keys.iter().map(ToolKey::as_str)),
                )
                .to_owned(),
        )
        .await?;
    rows.into_iter()
        .map(|row| {
            let key = ToolKey::parse(&row.tool_key)
                .map_err(|_error| Error::CorruptData("Tool hints have an invalid key".into()))?;
            Ok((key, row.policy.decode()?))
        })
        .collect()
}

pub(super) async fn load_tool_by_relative_path(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
    relative_path: &str,
) -> Result<Option<MaterializedTool>, Error> {
    load_one_tool(
        transaction,
        generation_id,
        Expr::col(MaterializedTools::RelativePath).eq(relative_path),
    )
    .await
}

async fn require_generation(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<(), Error> {
    let generation: Option<(String,)> = transaction
        .fetch_optional(
            Query::select()
                .column(ProviderGenerations::Id)
                .from(ProviderGenerations::Table)
                .and_where(Expr::col(ProviderGenerations::Id).eq(generation_id.to_string()))
                .to_owned(),
        )
        .await?;
    generation.map(|_| ()).ok_or_else(no_retained_generation)
}

fn no_retained_generation() -> Error {
    Error::CorruptData("Provider has no retained Generation".to_string())
}

async fn load_one_tool(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
    predicate: sea_query::SimpleExpr,
) -> Result<Option<MaterializedTool>, Error> {
    let contract = retained_credential_contract(transaction, generation_id).await?;
    let row: Option<ToolRow> = transaction
        .fetch_optional(
            Query::select()
                .columns(tool_columns())
                .from(MaterializedTools::Table)
                .and_where(
                    Expr::col(MaterializedTools::ProviderGenerationId)
                        .eq(generation_id.to_string()),
                )
                .and_where(predicate)
                .to_owned(),
        )
        .await?;
    row.map(|row| row.decode(&contract)).transpose()
}

fn verify_tool_schema_references(
    graph: &SchemaGraph,
    tools: &[MaterializedTool],
) -> Result<(), Error> {
    for tool in tools {
        if !graph.contains(tool.input_schema())
            || tool
                .schema_ids()
                .any(|schema_id| !graph.contains(schema_id))
        {
            return Err(Error::CorruptData(
                "Materialized Tool references a missing authoritative schema".to_string(),
            ));
        }
    }
    Ok(())
}

/// Every column of a Tool row but its Generation: what [`ToolRow`] reads and,
/// after the Generation, what [`tool_values`] writes.
fn tool_columns() -> [MaterializedTools; TOOL_COLUMNS] {
    [
        MaterializedTools::ToolKey,
        MaterializedTools::RelativePath,
        MaterializedTools::Protocol,
        MaterializedTools::Method,
        MaterializedTools::Path,
        MaterializedTools::ServerUrl,
        MaterializedTools::Summary,
        MaterializedTools::Title,
        MaterializedTools::Description,
        MaterializedTools::Deprecated,
        MaterializedTools::TagsJson,
        MaterializedTools::Guidance,
        MaterializedTools::ReadOnlyHint,
        MaterializedTools::DestructiveHint,
        MaterializedTools::IdempotentHint,
        MaterializedTools::OpenWorldHint,
        MaterializedTools::DefinitionJson,
        MaterializedTools::InputSchemaJson,
        MaterializedTools::OutputSchemaJson,
        MaterializedTools::TypescriptDeclaration,
        MaterializedTools::Availability,
        MaterializedTools::DiagnosticCode,
        MaterializedTools::DiagnosticMessage,
        MaterializedTools::InputSchemaId,
        MaterializedTools::DiagnosticsJson,
        MaterializedTools::TypeReferencesJson,
        MaterializedTools::EnabledByDefault,
    ]
}
