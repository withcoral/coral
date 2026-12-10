//! What Provider hands to Universal Search: the entries it may index about a
//! Generation, and Provider reads that load no Tool catalog.
//!
//! Provider decides what may be searched; Universal Search decides how it is
//! stored and ranked. The entries are secret-free and carry no visibility:
//! Universal Search asks the owners about visibility at query time.

use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};

use coral_catalog::{
    CatalogDiagnostic, DeclarationIndexEntry, MaterializedTool, PreparedDeclarationFields,
    ProviderGenerationId, SearchableTool, StoredDeclarationFields, ToolAvailability, ToolKey,
};
use coral_db::{Transaction, UnixNanos};
use coral_workspace::WorkspaceId;

use crate::access::ProviderCallRoot;
use crate::{Error, Provider, ProviderId, ToolAuthoringMaterial, repository};

/// Everything Universal Search may index about one Generation: the Provider's
/// identity and one entry per structurally available Tool.
///
/// It holds the Generation's schema graph and prepares each entry's
/// declaration fields as [`Self::tools`] reads it. A caller that turns
/// each entry into what it keeps, and drops the entry, holds one Tool's
/// fields at a time: a large Provider's fields together run to gigabytes.
pub struct GenerationEntries {
    published_at: UnixNanos,
    workspace_id: WorkspaceId,
    provider_id: ProviderId,
    call_root: ProviderCallRoot,
    display_name: String,
    generation_id: ProviderGenerationId,
    tools: Vec<SearchableTool>,
    /// Behind a mutex because its type names are built on first use, and
    /// boxed so a future that holds the entries stays small.
    fields: Box<Mutex<StoredDeclarationFields>>,
}

impl GenerationEntries {
    /// The Generation's stored publication time, before its publishing commit.
    #[must_use]
    pub const fn published_at(&self) -> UnixNanos {
        self.published_at
    }

    /// Returns the Workspace that owns the Provider.
    #[must_use]
    pub const fn workspace_id(&self) -> &WorkspaceId {
        &self.workspace_id
    }

    /// Returns the Provider's stable identity.
    #[must_use]
    pub const fn provider_id(&self) -> &ProviderId {
        &self.provider_id
    }

    /// Returns the Provider's immutable Call Root, the start of every Call Path.
    #[must_use]
    pub const fn call_root(&self) -> &ProviderCallRoot {
        &self.call_root
    }

    /// Returns the Provider's display name.
    #[must_use]
    pub fn display_name(&self) -> &str {
        &self.display_name
    }

    /// Returns the Generation the entries describe.
    #[must_use]
    pub const fn generation_id(&self) -> &ProviderGenerationId {
        &self.generation_id
    }

    /// Prepares one entry per structurally available Tool, in
    /// Tool-Key order, each when it is read.
    ///
    /// # Errors
    ///
    /// An item is corrupt data when the stored package can no longer be
    /// prepared.
    pub fn tools(&self) -> impl Iterator<Item = Result<ToolEntry<'_>, Error>> {
        self.tools.iter().map(|tool| {
            Ok(ToolEntry {
                tool,
                // A walk that panicked leaves at most a partly built type-name
                // cache, which the next walk extends; the graph is unchanged.
                declaration_fields: self
                    .fields
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .searchable_tool(tool)?,
            })
        })
    }

    /// Drops every Tool, as if the Generation held none.
    #[cfg(any(test, feature = "test-fixtures"))]
    #[must_use]
    pub fn without_tools(mut self) -> Self {
        self.tools.clear();
        self
    }
}

/// What Universal Search may index about one structurally available Tool:
/// typed fields, never JSON, and nothing secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolEntry<'a> {
    tool: &'a SearchableTool,
    declaration_fields: PreparedDeclarationFields,
}

impl<'a> ToolEntry<'a> {
    /// Returns the Tool Key inside its Generation.
    #[must_use]
    pub const fn key(&self) -> &'a ToolKey {
        self.tool.key()
    }

    /// Returns the Call Path below the Provider Call Root.
    #[must_use]
    pub fn relative_path(&self) -> &'a str {
        self.tool.relative_path()
    }

    /// Returns whether the Provider marks the Tool deprecated. This is an
    /// attribute, not searchable text.
    #[must_use]
    pub const fn deprecated(&self) -> bool {
        self.tool.presentation().deprecated()
    }

    /// Returns the short title, when the Provider gives one.
    #[must_use]
    pub fn title(&self) -> Option<&'a str> {
        self.tool.presentation().title()
    }

    /// Returns the description.
    #[must_use]
    pub fn description(&self) -> &'a str {
        self.tool.presentation().description()
    }

    /// Returns the tags.
    #[must_use]
    pub fn tags(&self) -> &'a [String] {
        self.tool.presentation().tags()
    }

    /// Returns the guidance, when the Provider gives some.
    #[must_use]
    pub fn guidance(&self) -> Option<&'a str> {
        self.tool.presentation().guidance()
    }

    /// Returns the readable declaration paths with the values the schema lists.
    #[must_use]
    pub fn declaration_fields(&self) -> &[DeclarationIndexEntry] {
        self.declaration_fields.entries()
    }

    /// Returns the warnings left while preparing the declaration fields: a
    /// bound that stopped the walk, or a schema it could not read. They
    /// concern search only and never change the Tool's availability.
    #[must_use]
    pub fn search_warnings(&self) -> &[CatalogDiagnostic] {
        self.declaration_fields.warnings()
    }
}

/// Reads the entries of the Provider's active Generation from what the
/// catalog stores: its schema graph and what search reads of its Tool
/// rows. The entries rebuild each Tool's declaration fields by the
/// current materialization rules as they are read. The search index runs this
/// after the commit that activated the Generation, and its reconcile task runs
/// it for a Generation that no notification indexed. `Ok(None)` means the
/// Workspace has no such Provider.
///
/// The Generation is the one active when this reads, not one the caller names.
/// When an update replaces the Generation after the caller listed the Provider,
/// the entries describe the new Generation. A publication can still replace it
/// after this read and before the caller writes the index. Search tolerates
/// that: retrieval reads only each Provider's active Generation, and the next
/// reconcile pass removes a replaced Generation's rows. The entries name the
/// Generation they describe; record [`GenerationEntries::generation_id`], not
/// the id the caller listed.
///
/// # Errors
///
/// Returns a shared persistence failure, or corrupt data when the stored
/// package can no longer be read.
pub async fn prepare_active_generation_entries_in_transaction(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    provider_id: &ProviderId,
) -> Result<Option<GenerationEntries>, Error> {
    let Some(stored) = repository::current_provider(
        transaction,
        workspace_id,
        repository::ProviderKey::Id(provider_id),
        coral_db::RowLock::None,
    )
    .await?
    else {
        return Ok(None);
    };
    // Read from the database, not through the cache that Tool calls resolve
    // from: a reindex of every Provider must not evict the graphs in use.
    let graph =
        coral_catalog::schema_graph_in_transaction(transaction, &stored.generation_id).await?;
    let tools =
        coral_catalog::searchable_tools_in_transaction(transaction, &stored.generation_id).await?;
    let provider = &stored.provider;
    let published_at = coral_catalog::generation_publication_times_in_transaction(
        transaction,
        std::slice::from_ref(&stored.generation_id),
    )
    .await?
    .get(&stored.generation_id)
    .copied()
    .ok_or_else(|| Error::CorruptData("active Generation has no publication time".to_string()))?;
    Ok(Some(GenerationEntries {
        published_at,
        workspace_id: provider.owner().clone(),
        provider_id: provider.id().clone(),
        call_root: provider.access().call_root().clone(),
        display_name: provider.display_name().to_string(),
        generation_id: stored.generation_id,
        tools,
        fields: Box::new(Mutex::new(StoredDeclarationFields::new(graph))),
    }))
}

/// Prepares declaration fields for the requested structurally available Tools
/// of `generation_id` when `(workspace_id, provider_id)` owns it as its
/// active Generation.
///
/// Reads the Generation's schema graph once from the database without touching
/// [`coral_catalog::SchemaGraphCache`], walks only the requested `tool_keys`,
/// and drops the graph before returning. Disabled Providers are included,
/// matching [`prepare_active_generation_entries_in_transaction`]. Returns an
/// empty map when `tool_keys` is empty, when the Generation was replaced or
/// deleted, when the Provider belongs to another Workspace, or when none of
/// the requested keys are structurally available.
///
/// # Errors
///
/// Returns a shared persistence failure, or corrupt data when the stored
/// package can no longer be read.
pub async fn active_generation_declaration_fields_in_transaction(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    provider_id: &ProviderId,
    generation_id: &ProviderGenerationId,
    tool_keys: &[ToolKey],
) -> Result<BTreeMap<ToolKey, PreparedDeclarationFields>, Error> {
    if tool_keys.is_empty() {
        return Ok(BTreeMap::new());
    }
    let Some(stored) = repository::current_provider(
        transaction,
        workspace_id,
        repository::ProviderKey::Id(provider_id),
        coral_db::RowLock::None,
    )
    .await?
    else {
        return Ok(BTreeMap::new());
    };
    if &stored.generation_id != generation_id {
        return Ok(BTreeMap::new());
    }
    let tools = coral_catalog::searchable_tools_by_keys_in_transaction(
        transaction,
        generation_id,
        tool_keys,
    )
    .await?;
    if tools.is_empty() {
        return Ok(BTreeMap::new());
    }
    // Read from the database, not through the cache that Tool calls resolve
    // from: background embedding must not evict the graphs in use.
    let graph = coral_catalog::schema_graph_in_transaction(transaction, generation_id).await?;
    let stored = StoredDeclarationFields::new(graph);
    let mut prepared = BTreeMap::new();
    for tool in &tools {
        prepared.insert(tool.key().clone(), stored.searchable_tool(tool)?);
    }
    Ok(prepared)
}

/// One Active Provider of a Workspace with its active Generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveProvider {
    provider: Provider,
    generation_id: ProviderGenerationId,
}

impl ActiveProvider {
    /// Returns the Provider: its identity, Call Root, display name, and
    /// account-setting evidence.
    #[must_use]
    pub const fn provider(&self) -> &Provider {
        &self.provider
    }

    /// Returns the Provider's active Generation.
    #[must_use]
    pub const fn generation_id(&self) -> &ProviderGenerationId {
        &self.generation_id
    }
}

/// One Provider's active Generation and display name, as the search index's
/// reconcile task compares them with what the index holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveGeneration {
    workspace: WorkspaceId,
    provider: ProviderId,
    generation: ProviderGenerationId,
    display_name: String,
}

impl ActiveGeneration {
    pub(crate) const fn new(
        workspace_id: WorkspaceId,
        provider_id: ProviderId,
        generation_id: ProviderGenerationId,
        display_name: String,
    ) -> Self {
        Self {
            workspace: workspace_id,
            provider: provider_id,
            generation: generation_id,
            display_name,
        }
    }

    /// Returns the Workspace that owns the Provider.
    #[must_use]
    pub const fn workspace_id(&self) -> &WorkspaceId {
        &self.workspace
    }

    /// Returns the Provider's stable identity.
    #[must_use]
    pub const fn provider_id(&self) -> &ProviderId {
        &self.provider
    }

    /// Returns the Provider's active Generation.
    #[must_use]
    pub const fn generation_id(&self) -> &ProviderGenerationId {
        &self.generation
    }

    /// Returns the Provider's current display name. A rename keeps the
    /// Generation, so the index compares the name on its own.
    #[must_use]
    pub fn display_name(&self) -> &str {
        &self.display_name
    }
}

/// Reads every Provider's active Generation and display name in every
/// Workspace, for the search index's reconcile task.
///
/// Disabled Providers are included: disabling changes what a caller sees at
/// query time, not what the index holds. The Private and Shared Providers
/// are left out: their Generations hold no Tool, and search finds their
/// Tools through coral-tools. This facet reads no Tool catalog.
///
/// # Errors
///
/// Returns a shared persistence or corrupt Provider failure.
pub async fn active_generations_in_transaction(
    transaction: &mut Transaction<'_>,
) -> Result<Vec<ActiveGeneration>, Error> {
    repository::catalog_active_generations(transaction).await
}

/// Reads the active Generation of each of a Workspace's Providers, or of the
/// one Provider the filter names, for the search index's state read.
///
/// Disabled Providers are included and the Private Provider is left out, as
/// in [`active_generations_in_transaction`]. The caller checks Workspace
/// authority. This facet reads no Tool catalog.
///
/// # Errors
///
/// Returns a shared persistence or corrupt Provider failure.
pub async fn workspace_active_generations_in_transaction(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    provider_filter: Option<&ProviderId>,
) -> Result<Vec<ActiveGeneration>, Error> {
    Ok(
        crate::listed_providers(transaction, workspace_id, provider_filter)
            .await?
            .into_iter()
            .map(|stored| {
                ActiveGeneration::new(
                    workspace_id.clone(),
                    stored.provider.id().clone(),
                    stored.generation_id,
                    stored.provider.display_name().to_owned(),
                )
            })
            .collect(),
    )
}

/// Reads a Workspace's Active Providers with their active Generations.
///
/// This facet reads no Tool catalog, so it stays cheap for a Workspace
/// with large catalogs. Disabled Providers are left out, and so is the
/// Private Provider, as in [`active_generations_in_transaction`].
///
/// # Errors
///
/// Returns a shared persistence or corrupt Provider failure.
pub async fn active_providers_in_transaction(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
) -> Result<Vec<ActiveProvider>, Error> {
    active_providers(transaction, workspace_id, None).await
}

pub(crate) async fn active_providers(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    provider_filter: Option<&ProviderId>,
) -> Result<Vec<ActiveProvider>, Error> {
    Ok(
        crate::listed_providers(transaction, workspace_id, provider_filter)
            .await?
            .into_iter()
            .filter_map(repository::ProviderWithActiveGeneration::into_active)
            .map(|stored| ActiveProvider {
                provider: stored.provider,
                generation_id: stored.generation_id,
            })
            .collect(),
    )
}

/// Reads one Tool of the Provider's active Generation by its Tool Key, for
/// a search hit. Reads that Tool and the shared types its declaration
/// names, never the whole schema graph.
///
/// `Ok(None)` when the Generation has no structurally available Tool
/// under the key. The caller decides visibility.
///
/// # Errors
///
/// Returns a shared persistence or corrupt-package failure.
pub async fn tool_material_in_transaction(
    transaction: &mut Transaction<'_>,
    provider: &ActiveProvider,
    tool_key: &ToolKey,
) -> Result<Option<ToolAuthoringMaterial>, Error> {
    let tool =
        coral_catalog::tool_in_transaction(transaction, provider.generation_id(), tool_key).await?;
    available_material(transaction, provider, tool).await
}

/// Reads one Tool of the Provider's active Generation by its path below
/// the Call Root, for an exact description. Reads no other Tool.
///
/// `Ok(None)` when no structurally available Tool has the path. The
/// caller decides visibility.
///
/// # Errors
///
/// Returns a shared persistence or corrupt-package failure.
pub async fn tool_material_by_relative_path_in_transaction(
    transaction: &mut Transaction<'_>,
    provider: &ActiveProvider,
    relative_path: &str,
) -> Result<Option<ToolAuthoringMaterial>, Error> {
    let tool = coral_catalog::tool_by_relative_path_in_transaction(
        transaction,
        provider.generation_id(),
        relative_path,
    )
    .await?;
    available_material(transaction, provider, tool).await
}

/// The authoring material of `tool` when it is structurally available.
async fn available_material(
    transaction: &mut Transaction<'_>,
    provider: &ActiveProvider,
    tool: Option<MaterializedTool>,
) -> Result<Option<ToolAuthoringMaterial>, Error> {
    let Some(tool) = tool.filter(|tool| tool.availability() == ToolAvailability::Available) else {
        return Ok(None);
    };
    let declaration = coral_catalog::authoring_declaration_in_transaction(
        transaction,
        provider.generation_id(),
        &tool,
    )
    .await?;
    Ok(Some(ToolAuthoringMaterial::new(
        provider.provider().access(),
        provider.provider(),
        &tool,
        declaration,
    )))
}
