//! Private Provider Generation and Materialized Tool Catalog semantics.
//!
//! This Module owns OpenAPI and credential-free normalized MCP materialization,
//! immutable Provider Generation packages, Tool availability, typed HTTP
//! and MCP Execution Binding facts, exact Tool Key and relative-path
//! resolution, and Provider-scoped catalog persistence independent of any
//! installation Workspace. OpenAPI and MCP are private materialization profiles
//! behind [`materialize`], and callers inspect their recipes through one
//! [`ExecutionBinding`] enum.
//!
//! Provider Publication materializes through this Interface outside a write
//! transaction, then joins the narrow transaction-compatible publication facet
//! to its own terminal transaction.

mod binding;
mod builtin;
pub use builtin::{
    AddProviderArguments, AddProviderResult, AgentArguments, AgentRequiredAction, AgentResult,
    AgentStep, ArgumentProblem, BUILTIN_PROVIDER_DISPLAY_NAME, BuiltinArguments, BuiltinCatalog,
    BuiltinCatalogIdentity, BuiltinCredentialRoute, BuiltinExecutionBinding, BuiltinTool,
    CancelAgentArguments, ConfigurationChoices, ConfigurationOutput, ConfigurationPatch,
    DeclaredHints, Description, DescriptionAuthoring, GetPolicyArguments, GetPolicyResult,
    GetProviderArguments, GetProviderResult, ListProvidersResult, ListedProvider,
    ListedProviderState, ListedSetup, ListedSetupState, MissingPath, NON_TOOL_ROOT_MEMBERS,
    PathsResult, ProviderArgument, ProviderFacts, ProviderSourceArgument, ProviderSourceOutput,
    RemoveToolArguments, RemovedToolResult, SEARCH_PATH_MAX_BYTES, SEARCH_PATHS_MAX,
    SEARCH_PROVIDERS_MAX, SavedDetail, SavedDiagnostic, SavedDiagnosticCategory, SavedToolResult,
    SearchArguments, SearchHit, SearchOutput, SearchResult, SearchRetriever,
    SearchRetrieverCoverage, SearchRetrieverState, SearchRetrieverStatus, SourceChange,
    ToolSaveArguments, UpdatePolicyArguments, UpdatePolicyResult, UpdateProviderArguments,
    UpdateProviderResult,
};
mod configuration;
pub use configuration::{
    ConfigurationFieldError, CredentialField, DISPLAY_NAME_MAX_BYTES, ProviderConfiguration,
    ProviderConfigurationReview, ServerGroup, ServerOption, ServerSelection, ServerVariable,
    normalize_display_name, normalize_request_headers,
};
mod authored;
mod declaration_path;
mod error;
mod inspection;
mod mcp;
mod openapi;
mod paths;
pub use authored::{AuthoredToolKind, CodeExecutionBinding, authored_tool};
/// Reads one retained Generation's normalized, secret-free credential contract.
/// # Errors
/// Returns a persistence or corrupt-evidence error.
pub async fn credential_contract_in_transaction(
    transaction: &mut coral_db::Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<ProviderCredentialContract, Error> {
    repository::load_credential_contract(transaction, generation_id).await
}

/// Reads how one retained Generation presents its Credential Fields; empty when
/// it has no confirmed configuration.
/// # Errors
/// Returns a persistence or corrupt-evidence error.
pub async fn credential_fields_in_transaction(
    transaction: &mut coral_db::Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<std::collections::BTreeMap<String, CredentialField>, Error> {
    Ok(repository::load_configuration(transaction, generation_id)
        .await?
        .map_or_default(|configuration| configuration.credential_fields))
}

/// Returns the exact pinned input for an owner-authorized settings-only Update.
/// # Errors
/// Returns missing, corrupt, or persistence errors; authority belongs to Provider.
pub async fn setup_input_in_transaction(
    transaction: &mut coral_db::Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<ProviderSetupInput, Error> {
    repository::load_setup_input(transaction, generation_id)
        .await?
        .ok_or_else(no_setup_input)
}

/// Reads only the source kind for an owner-authorized Provider inspection.
/// # Errors
/// Returns missing, corrupt, or persistence errors; authority belongs to Provider.
pub async fn setup_input_kind_in_transaction(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<ProviderSetupInputKind, Error> {
    repository::load_setup_input_kind(transaction, generation_id)
        .await?
        .ok_or_else(no_setup_input)
}

/// The Built-in Provider's Generation pins Coral's own catalog, not a Setup input.
fn no_setup_input() -> Error {
    Error::InvalidInput("the Built-in Provider has no Setup input".to_string())
}

mod credentials;
pub use credentials::{
    AuthenticationConfiguration, AuthenticationKind, CredentialSource, HeaderBinding,
    OAuthClientAuthenticationMethod, OAuthClientBootstrap, OAuthClientPolicy, OAuthPkcePolicy,
    OAuthScopeFormat, ProviderCredentialContract, oauth_endpoint_is_valid,
    oauth_parameter_is_reserved, validate_oauth_client_id,
};
pub mod history_repository;
mod repository;
mod schema;
mod schema_graph_cache;
mod search;
mod types;
mod validators;

use coral_db::{Transaction, UnixNanos};

#[cfg(test)]
use coral_v8 as _;
// The dev-dependency on this crate exists for the integration tests' feature.
#[cfg(test)]
use coral_catalog as _;

pub use binding::ExecutionBinding;
pub use declaration_path::{DECLARATION_PATH_MAX_BYTES, DeclarationPath};
pub use error::Error;
pub use inspection::{ToolListing, ToolSummary};
pub use mcp::{
    MCP_DISCOVERY_SNAPSHOT_MAX_BYTES, MCP_PROTOCOL_VERSIONS, McpDiscoverySnapshot,
    McpExecutionBinding, McpInvocationMethod, McpTaskSupport, McpToolAnnotations, McpTransport,
};
pub use openapi::{
    HTTP_RESULT, HttpContentBinding, HttpCredentialSlot, HttpEncodingBinding, HttpExecutionBinding,
    HttpHeaderBinding, HttpMethod, HttpParameterBinding, HttpParameterLocation, HttpParameterStyle,
    HttpRedirectPolicy, HttpRequestBodyBinding, HttpResponseBinding, HttpResponseStatus,
    OPENAPI_DOCUMENT_MAX_BYTES, OpenApiDocument, SuccessSelection, validate_openapi_configuration,
};
pub use paths::{
    ToolPathAssignment, call_path_segment_is_reserved, provider_namespace_is_valid,
    unknown_call_path_message,
};
pub use schema_graph_cache::SchemaGraphCache;
pub use search::{DeclarationIndexEntry, PreparedDeclarationFields, StoredDeclarationFields};
pub use types::{
    CatalogDiagnostic, CatalogDiagnosticSeverity, CatalogSearchTarget, DiagnosticCode,
    MaterializationOutcome, MaterializedTool, PreparedProviderCatalog,
    ProviderGenerationFingerprint, ProviderGenerationId, ProviderSetupInput,
    ProviderSetupInputDigest, ProviderSetupInputKind, SchemaGraph, SchemaId, SchemaSemantics,
    SearchableTool, TOOL_AUTHORING_DESCRIPTION_MAX_BYTES, ToolAccessState, ToolAvailability,
    ToolHints, ToolKey, ToolPolicyFacts, ToolPresentation,
};

/// Materializes one pinned Provider Setup input with the deployment-selected policy.
///
/// Active Tool-relative paths are carried forward only for Tool Keys
/// that remain present in the replacement catalog.
#[must_use]
pub fn materialize(
    policy: coral_outbound::DestinationPolicy,
    setup_input: &ProviderSetupInput,
    previous_paths: &[ToolPathAssignment],
) -> MaterializationOutcome {
    let outcome = match setup_input {
        ProviderSetupInput::OpenApi(document) => openapi::materialize(document, previous_paths),
        ProviderSetupInput::Mcp(snapshot) => mcp::materialize(snapshot, previous_paths),
    };
    if let MaterializationOutcome::Ready(catalog) = &outcome {
        let destinations =
            catalog
                .tools()
                .iter()
                .filter_map(|tool| match tool.execution_binding() {
                    ExecutionBinding::Http(binding) => binding.server_url(),
                    ExecutionBinding::Mcp(binding) => Some(binding.server_url()),
                    ExecutionBinding::Builtin(_) | ExecutionBinding::Code(_) => None,
                });
        if let Err(diagnostic) =
            validate_provider_destinations(policy, destinations, &catalog.credential_contract())
        {
            return MaterializationOutcome::Rejected(diagnostic);
        }
    }
    outcome
}

/// Checks Coral-requested Provider destinations under the current server-egress policy.
/// Cached previews and final materialization share this rule and its safe diagnostic.
/// DNS validation belongs to outbound dispatch. Browser consent is screened separately
/// by Provider authorization at issuance, not by this materialization check.
/// # Errors
/// Returns a structural diagnostic without echoing a rejected address.
pub fn validate_provider_destinations<'a>(
    policy: coral_outbound::DestinationPolicy,
    destinations: impl IntoIterator<Item = &'a str>,
    contract: &'a ProviderCredentialContract,
) -> Result<(), CatalogDiagnostic> {
    let oauth = match contract.authentication() {
        // Authorization URLs belong to the browser, not server egress. The
        // Provider Module screens each initial consent navigation when issued.
        AuthenticationConfiguration::OAuthAuthorizationCode {
            token_url, issuer, ..
        } => [Some(token_url.as_str()), issuer.as_deref()],
        AuthenticationConfiguration::OAuthDeviceCode {
            device_authorization_url,
            token_url,
            ..
        } => [
            Some(device_authorization_url.as_str()),
            Some(token_url.as_str()),
        ],
        _ => [None, None],
    };
    for address in destinations.into_iter().chain(oauth.into_iter().flatten()) {
        if !url::Url::parse(address).is_ok_and(|url| policy.validate(&url).is_ok()) {
            return Err(CatalogDiagnostic::stable(
                "outbound_destination_rejected",
                "Provider destination is not permitted",
            ));
        }
    }
    Ok(())
}

/// Identifies the algorithm used to derive catalog and Setup preview facts.
#[must_use]
pub const fn materializer_version(kind: ProviderSetupInputKind) -> &'static str {
    match kind {
        ProviderSetupInputKind::OpenApi => openapi::MATERIALIZER_VERSION,
        ProviderSetupInputKind::Mcp => mcp::MATERIALIZER_VERSION,
    }
}

/// Publishes one completely prepared immutable Generation package.
///
/// The caller owns the transaction and must commit the Provider's active
/// Generation selection atomically with this facet.
///
/// # Errors
///
/// Returns a persistence failure; dropping the transaction removes every
/// Generation and Tool row written by this call.
pub async fn publish_generation_in_transaction(
    transaction: &mut Transaction<'_>,
    setup_input: &ProviderSetupInput,
    input_digest: &ProviderSetupInputDigest,
    prepared: PreparedProviderCatalog,
    created_at: UnixNanos,
) -> Result<ProviderGenerationId, Error> {
    repository::publish_generation(
        transaction,
        repository::GenerationInput::Setup(setup_input),
        input_digest,
        prepared,
        materializer_version(setup_input.kind()),
        created_at,
    )
    .await
}

/// Publishes one Workspace's own Generation of `catalog`. The caller owns
/// the transaction and commits the Provider that selects it atomically with
/// this facet.
///
/// # Errors
///
/// Returns a persistence failure.
pub async fn publish_builtin_generation_in_transaction(
    transaction: &mut Transaction<'_>,
    catalog: &BuiltinCatalog,
    created_at: UnixNanos,
) -> Result<ProviderGenerationId, Error> {
    let identity = catalog.identity();
    repository::publish_generation(
        transaction,
        repository::GenerationInput::Builtin(identity),
        &ProviderSetupInputDigest::of_bytes(identity.as_str().as_bytes()),
        catalog.prepared(),
        builtin::MATERIALIZER_VERSION,
        created_at,
    )
    .await
}

/// Publishes one Workspace's Generation of the Provider for Tools of `kind`,
/// the Private or the Shared Provider. It declares no Tool: each Private
/// Tool and each Shared Tool is a row coral-tools keeps. The caller owns the
/// transaction and commits the Provider that selects it atomically with this
/// facet.
///
/// # Errors
///
/// Returns a persistence failure.
pub async fn publish_authored_generation_in_transaction(
    transaction: &mut Transaction<'_>,
    kind: AuthoredToolKind,
    created_at: UnixNanos,
) -> Result<ProviderGenerationId, Error> {
    repository::publish_generation(
        transaction,
        repository::GenerationInput::Code(kind),
        &ProviderSetupInputDigest::of_bytes(kind.call_root().as_bytes()),
        authored::prepared(kind)?,
        kind.materializer_version(),
        created_at,
    )
    .await
}

/// Reports whether a Workspace's Built-in Generation pins `catalog`, by the
/// catalog identity it pinned when Coral published it.
///
/// # Errors
///
/// Returns a persistence failure, or corrupt data for a Generation that pins
/// no well-formed catalog identity.
pub async fn builtin_generation_pins_in_transaction(
    transaction: &mut Transaction<'_>,
    catalog: &BuiltinCatalog,
    generation_id: &ProviderGenerationId,
) -> Result<bool, Error> {
    Ok(&repository::load_builtin_identity(transaction, generation_id).await? == catalog.identity())
}

/// Reads confirmed secret-free OpenAPI configuration for Update review.
/// # Errors
/// Returns persistence or corrupt-data errors. The caller owns Provider authority.
pub async fn configuration_in_transaction(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<Option<ProviderConfiguration>, Error> {
    repository::load_configuration(transaction, generation_id).await
}

/// Computes opaque canonical equality evidence for one persisted Generation.
///
/// Pinned Setup input and materializer provenance are intentionally excluded. The
/// Provider Module reads this before replacement materialization, so its final
/// activation transaction can remain short.
///
/// # Errors
///
/// Returns a persistence or corrupt-package failure.
pub async fn generation_fingerprint_in_transaction(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<ProviderGenerationFingerprint, Error> {
    repository::generation_fingerprint(transaction, generation_id).await
}

/// Loads each Tool's Tool-relative path, in Tool Key order,
/// without loading its definition or schemas. Regeneration carries them
/// forward, and a Tool's rules are read by them.
///
/// # Errors
///
/// Returns a persistence or corrupt-package failure.
pub async fn tool_paths_in_transaction(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<Vec<ToolPathAssignment>, Error> {
    repository::load_tool_paths(transaction, generation_id).await
}

/// Verifies one active private Generation and complete Catalog package.
///
/// # Errors
///
/// Returns a persistence or corrupt-package failure.
pub async fn verify_generation_in_transaction(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<(), Error> {
    repository::verify_generation(transaction, generation_id).await
}

/// Reads the stored publication times of owner-selected Generations in bounded
/// batches. These timestamps precede the publication transaction's commit.
///
/// # Errors
/// Returns a persistence or corrupt identity failure.
pub async fn generation_publication_times_in_transaction(
    transaction: &mut Transaction<'_>,
    ids: &[ProviderGenerationId],
) -> Result<std::collections::BTreeMap<ProviderGenerationId, UnixNanos>, Error> {
    repository::generation_publication_times(transaction, ids).await
}

/// Loads the authoritative schema graph for one retained private Generation
/// from the database: it reads, parses and checks the whole stored graph on
/// every call. A Tool call resolves its graph through a [`SchemaGraphCache`]
/// instead.
///
/// # Errors
///
/// Returns a persistence or corrupt-package failure.
pub async fn schema_graph_in_transaction(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<SchemaGraph, Error> {
    repository::load_schema_graph(transaction, generation_id).await
}

/// Loads only structurally available Tool identities needed before ranking.
///
/// This facet deliberately omits presentation metadata, TypeScript declarations,
/// schemas, and Execution Bindings so complete descriptions remain lazy.
///
/// # Errors
///
/// Returns a persistence or minimal-index corruption failure.
pub async fn available_search_targets_in_transaction(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<Vec<CatalogSearchTarget>, Error> {
    repository::available_search_targets(transaction, generation_id).await
}

/// Loads what the search index reads of each structurally available
/// Tool, in Tool Key order: presentation, binding and input schema,
/// without separately materialized schemas, declarations or diagnostics.
///
/// # Errors
///
/// Returns a persistence or corrupt-package failure.
pub async fn searchable_tools_in_transaction(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<Vec<SearchableTool>, Error> {
    repository::searchable_tools(transaction, generation_id).await
}

/// Loads what the search index reads of the requested structurally available
/// Tools of one Generation: presentation, binding and input schema, without
/// separately materialized schemas, declarations or diagnostics. Absent or
/// unavailable keys are omitted.
///
/// # Errors
///
/// Returns a persistence or corrupt-package failure.
pub async fn searchable_tools_by_keys_in_transaction(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
    keys: &[ToolKey],
) -> Result<Vec<SearchableTool>, Error> {
    repository::searchable_tools_by_keys(transaction, generation_id, keys).await
}

/// Whether the exact private Generation still holds the Tool, by one
/// existence read of its row: a Generation's package is immutable, so a row
/// that exists is the one admission retained.
///
/// # Errors
///
/// Returns a persistence failure.
pub async fn tool_exists_in_transaction(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
    tool_key: &ToolKey,
) -> Result<bool, Error> {
    repository::tool_exists(transaction, generation_id, tool_key).await
}

/// Reports whether a Generation's Tools have code Execution Bindings, as
/// the Private Provider's do: Coral performs each one by running the
/// definition its Invocation retains in the Run, so no catalog stores them.
///
/// # Errors
///
/// Returns a persistence failure, or corrupt data for a Generation that is
/// not stored.
pub async fn generation_binds_code_in_transaction(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<bool, Error> {
    repository::generation_binds_code(transaction, generation_id).await
}

/// Loads one Tool from an exact private Generation package.
///
/// # Errors
///
/// Returns a persistence or corrupt-package failure. `Ok(None)` means the
/// Generation has no matching Tool Key.
pub async fn tool_in_transaction(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
    tool_key: &ToolKey,
) -> Result<Option<MaterializedTool>, Error> {
    repository::load_tool(transaction, generation_id, tool_key).await
}

/// Loads a Tool's complete self-contained declaration: its own
/// declaration and every shared type of the Generation that it reaches.
///
/// # Errors
///
/// Returns a persistence or corrupt-package failure.
pub async fn authoring_declaration_in_transaction(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
    tool: &MaterializedTool,
) -> Result<String, Error> {
    let mut closure = schema::TypeClosure::new(tool.type_references());
    loop {
        let names = closure.pending();
        if names.is_empty() {
            break;
        }
        let found = repository::load_shared_types(transaction, generation_id, &names).await?;
        closure.reach(&names, found)?;
    }
    Ok(closure.compose(tool.typescript_declaration()))
}

/// Reads what the default Tool Access State of 1–100 exact keys is decided
/// from, without loading executable definitions or schemas. Absent keys are
/// omitted; structurally unavailable Tools remain included.
/// # Errors
/// Returns invalid-size, persistence or corrupt-generation failures.
pub async fn tool_policy_facts_in_transaction(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
    keys: &[ToolKey],
) -> Result<std::collections::BTreeMap<ToolKey, ToolPolicyFacts>, Error> {
    if !(1..=100).contains(&keys.len()) {
        return Err(Error::InvalidInput(
            "invalid Tool policy facts batch size".into(),
        ));
    }
    repository::load_tool_policy_facts(transaction, generation_id, keys).await
}

/// Reads one summary page in Tool Key order, plus at most one lookahead row.
///
/// The caller owns authority and continuation encoding. `after` is exclusive;
/// `page_size` must be 1..=100. Definitions, schemas, and declarations stay lazy.
///
/// # Errors
/// Returns an invalid size, persistence, or summary corruption failure.
pub async fn tool_summaries_in_transaction(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
    after: Option<&ToolKey>,
    page_size: u32,
) -> Result<Vec<ToolSummary>, Error> {
    if !(1..=100).contains(&page_size) {
        return Err(Error::InvalidInput("invalid catalog page size".into()));
    }
    repository::load_tool_summaries(transaction, generation_id, after, page_size).await
}

/// The most Tool listings one page can hold.
pub const MAX_TOOL_LISTING_PAGE: u32 = 1000;

/// Reads one listing page in Tool Key order, plus at most one lookahead row.
///
/// The caller owns authority and continuation encoding. `after` is exclusive;
/// `page_size` must be 1..=[`MAX_TOOL_LISTING_PAGE`]. Prose, definitions and
/// schemas stay lazy, which is what lets a page be this large.
///
/// # Errors
/// Returns an invalid size, persistence, or listing corruption failure.
pub async fn tool_listings_in_transaction(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
    after: Option<&ToolKey>,
    page_size: u32,
) -> Result<Vec<ToolListing>, Error> {
    if !(1..=MAX_TOOL_LISTING_PAGE).contains(&page_size) {
        return Err(Error::InvalidInput("invalid catalog page size".into()));
    }
    repository::load_tool_listings(transaction, generation_id, after, page_size).await
}

/// Reads one Tool's summary by its exact Generation-relative Call Path
/// projection. The caller owns authority.
///
/// # Errors
/// Returns a persistence or summary corruption failure. `Ok(None)` means the
/// Generation has no such Tool.
pub async fn tool_summary_by_relative_path_in_transaction(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
    relative_path: &str,
) -> Result<Option<ToolSummary>, Error> {
    repository::load_tool_summary_by_relative_path(transaction, generation_id, relative_path).await
}

/// Loads the bounded current catalog for authorized administrative inspection.
///
/// Unavailable Tools remain visible with their structural diagnostics.
///
/// # Errors
/// Returns persistence or corrupt-package failures.
pub async fn tools_in_transaction(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
) -> Result<Vec<MaterializedTool>, Error> {
    repository::load_catalog_tools(transaction, generation_id).await
}

/// Loads one Tool by its exact Generation-relative Call Path projection.
///
/// A Tool call's resolution reads it in the read snapshot that read the
/// Provider; callers still retain the returned Tool Key as the callable
/// address.
///
/// # Errors
///
/// Returns a persistence or corrupt-package failure. `Ok(None)` means the
/// Generation has no matching active projection.
pub async fn tool_by_relative_path_in_transaction(
    transaction: &mut Transaction<'_>,
    generation_id: &ProviderGenerationId,
    relative_path: &str,
) -> Result<Option<MaterializedTool>, Error> {
    repository::load_tool_by_relative_path(transaction, generation_id, relative_path).await
}
