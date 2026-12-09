//! What coral-provider hands to Universal Search: the catalog-free Provider
//! reads and the entries prepared for the search index.
use std::collections::BTreeMap;

use coral_catalog::{ProviderGenerationId, ToolKey};
use coral_workspace::{IfMatch, OrganizationRole, WorkspaceDisplayName, WorkspaceId};

use super::tests::{
    CREDENTIAL_FREE_OPENAPI, change_context, organization_user, publish_provider, test_modules,
};
use crate::access::CredentialRoute;
use crate::{ProviderModule, SearchChange};

const CITIES_OPENAPI: &str = r##"openapi: 3.1.0
info:
  title: Cities
  version: 1.0.0
servers:
  - url: https://cities.example
security: []
paths:
  /cities/{city}:
    get:
      operationId: getCity
      summary: Get one city
      description: Read one city by its name.
      tags: [places]
      parameters:
        - name: city
          in: path
          required: true
          schema: { type: string }
        - name: units
          in: query
          schema: { type: string, enum: [metric, imperial] }
      responses:
        "200":
          description: City
          content:
            application/json:
              schema:
                $ref: "#/components/schemas/City"
        "404":
          description: City not found
          content:
            application/json:
              schema:
                type: object
                properties:
                  errorCode: { type: string }
  /cities:
    get:
      operationId: listCities
      summary: List cities
      deprecated: true
      responses:
        "200":
          description: Cities
          content:
            application/json:
              schema:
                type: array
                items:
                  $ref: "#/components/schemas/City"
components:
  schemas:
    City:
      type: object
      properties:
        name: { type: string }
        population: { type: integer }
"##;

pub(crate) const MIXED_MCP: &str = r#"{
  "protocolVersion": "2025-11-25",
  "serverInfo": { "name": "mixed-mcp", "title": "Mixed MCP", "version": "1" },
  "server": { "transport": "streamable_http", "url": "https://mixed.example.test/mcp" },
  "capabilities": { "tools": {}, "resources": {}, "tasks": {} },
  "tools": [
    {
      "name": "lookup",
      "description": "Look up one value.",
      "inputSchema": {
        "type": "object",
        "required": ["query"],
        "properties": { "query": { "type": "string", "minLength": 1 } },
        "additionalProperties": false
      },
      "outputSchema": {
        "type": "object",
        "required": ["value"],
        "properties": { "value": { "type": "string" } },
        "additionalProperties": false
      },
      "annotations": { "readOnlyHint": true }
    },
    {
      "name": "task_only",
      "inputSchema": { "type": "object", "additionalProperties": false },
      "execution": { "taskSupport": "required" }
    }
  ]
}"#;

#[tokio::test]
async fn every_indexed_tool_hydrates_from_the_stored_generation() {
    let (fixture, workspaces, providers) = test_modules().await;
    let owner =
        organization_user(fixture.database(), "user:entries", OrganizationRole::Owner).await;
    let context = change_context(owner, 10, '1');
    let workspace = workspaces
        .create(&context, WorkspaceDisplayName::parse("Entries").unwrap())
        .await
        .unwrap();
    let cities = publish_provider(
        &providers,
        &context,
        workspace.id(),
        CITIES_OPENAPI,
        "cities",
        CredentialRoute::None,
    )
    .await;
    let setup = providers
        .prepare_mcp_fixture(
            &context,
            workspace.id(),
            crate::McpDiscoverySnapshot::parse(MIXED_MCP).unwrap(),
        )
        .await
        .unwrap();
    let mixed = providers
        .publish_workspace_provider(
            &context,
            crate::WorkspaceProviderPublicationRequest::new(
                crate::ManagementRequestId::parse(&coral_test_support::fixture_request_id())
                    .unwrap(),
                workspace.id().clone(),
                setup.id().clone(),
                crate::ProviderNamespace::parse("mixed").unwrap(),
                CredentialRoute::None,
            ),
        )
        .await
        .unwrap()
        .skip_search()
        .published_provider()
        .expect("published MCP Provider")
        .clone();

    let mut entries = Vec::new();
    for provider in [&cities, &mixed] {
        let mut transaction = providers.database.begin().await.unwrap();
        let stored = crate::prepare_active_generation_entries_in_transaction(
            &mut transaction,
            workspace.id(),
            provider.id(),
        )
        .await
        .expect("rebuild entries from the stored Generation")
        .expect("the Provider exists");
        transaction.rollback().await.unwrap();
        assert_indexed_tools_hydrate(&providers, &stored).await;
        entries.push(stored);
    }

    let [cities, mixed] = entries.as_slice() else {
        panic!("two Providers");
    };
    assert!(
        cities
            .tools()
            .all(|tool| !tool.unwrap().declaration_fields().is_empty()),
        "the entries carry declaration fields"
    );
    assert_eq!(
        mixed
            .tools()
            .map(|tool| tool.unwrap().key().as_str())
            .collect::<Vec<_>>(),
        ["lookup", "resources/read"],
        "the unavailable task-only tool has no entry"
    );
}

/// Hydrates every entry of `prepared` as a search hit and checks each one
/// gives the material of its own Tool: the path and the presentation its
/// entry indexed.
async fn assert_indexed_tools_hydrate(
    providers: &crate::ProviderModule,
    prepared: &crate::GenerationEntries,
) {
    let mut transaction = providers.database.begin_read_snapshot().await.unwrap();
    let active = crate::active_providers_in_transaction(&mut transaction, prepared.workspace_id())
        .await
        .unwrap()
        .into_iter()
        .find(|active| active.provider().id() == prepared.provider_id())
        .expect("the Provider is active");
    for tool in prepared.tools() {
        let tool = tool.unwrap();
        let material = crate::tool_material_in_transaction(&mut transaction, &active, tool.key())
            .await
            .unwrap()
            .expect("an indexed Tool hydrates");
        let presentation = material.presentation();
        assert_eq!(
            (
                material.tool_key(),
                material.relative_path(),
                presentation.title(),
                presentation.description(),
                presentation.tags(),
                presentation.guidance(),
                presentation.deprecated(),
            ),
            (
                tool.key(),
                tool.relative_path(),
                tool.title(),
                tool.description(),
                tool.tags(),
                tool.guidance(),
                tool.deprecated(),
            ),
            "a hit hydrates the material its entry indexed: {}",
            tool.key().as_str()
        );
    }
    transaction.rollback().await.unwrap();
}

#[tokio::test]
async fn stored_entries_follow_the_providers_active_generation() {
    let (fixture, workspaces, providers) = test_modules().await;
    let owner = organization_user(
        fixture.database(),
        "user:entries-follow",
        OrganizationRole::Owner,
    )
    .await;
    let context = change_context(owner, 10, '1');
    let workspace = workspaces
        .create(&context, WorkspaceDisplayName::parse("Follow").unwrap())
        .await
        .unwrap();
    let provider = publish_provider(
        &providers,
        &context,
        workspace.id(),
        CREDENTIAL_FREE_OPENAPI,
        "weather",
        CredentialRoute::None,
    )
    .await;
    let listed = active_generation(&providers, workspace.id(), &provider).await;

    // A caller listed the Provider with `listed`; an update replaces that
    // Generation before the caller prepares its entries.
    let setup = providers
        .prepare_openapi_fixture(
            &context,
            workspace.id(),
            crate::OpenApiDocument::parse(CITIES_OPENAPI).unwrap(),
        )
        .await
        .unwrap();
    let regeneration = providers
        .regenerate_provider(
            &context,
            &IfMatch::any(),
            crate::ProviderRegenerationRequest::new(
                crate::ManagementRequestId::parse(&setup.id().to_string()).unwrap(),
                workspace.id().clone(),
                provider.id().clone(),
                setup.id().clone(),
                1,
            )
            .with_incompatible_configuration_confirmation(),
        )
        .await
        .unwrap()
        .skip_search();
    assert_eq!(
        regeneration.outcome(),
        crate::ProviderPublicationOutcome::Succeeded
    );
    let active = active_generation(&providers, workspace.id(), &provider).await;
    assert_ne!(active, listed, "the update made a new Generation");

    let mut transaction = providers.database.begin().await.unwrap();
    let entries = crate::prepare_active_generation_entries_in_transaction(
        &mut transaction,
        workspace.id(),
        provider.id(),
    )
    .await
    .unwrap()
    .expect("the Provider exists");
    transaction.rollback().await.unwrap();
    assert_eq!(
        entries.generation_id(),
        &active,
        "the entries describe the active Generation and name it"
    );
    assert_eq!(
        entries
            .tools()
            .map(|tool| tool.unwrap().key().as_str())
            .collect::<Vec<_>>(),
        ["getCity", "listCities"],
        "the entries are the new Generation's Tools"
    );
}

#[tokio::test]
async fn a_committed_change_names_what_search_must_reread() {
    let (fixture, workspaces, providers) = test_modules().await;
    let owner = organization_user(
        fixture.database(),
        "user:search-change",
        OrganizationRole::Owner,
    )
    .await;
    let context = change_context(owner.clone(), 10, '1');
    let workspace = workspaces
        .create(&context, WorkspaceDisplayName::parse("Changes").unwrap())
        .await
        .unwrap();
    let provider = publish_provider(
        &providers,
        &context,
        workspace.id(),
        CREDENTIAL_FREE_OPENAPI,
        "weather",
        CredentialRoute::None,
    )
    .await;
    let any = IfMatch::any();
    let rename = || {
        providers.rename_provider(
            &context,
            workspace.id(),
            provider.id(),
            &any,
            crate::ProviderDisplayName::parse("Renamed").unwrap(),
        )
    };

    // Search copies the display name, so it reads the Provider again.
    let (renamed, search) = rename().await.unwrap().into_parts();
    assert_eq!(renamed.display_name(), "Renamed");
    assert_eq!(
        search,
        SearchChange::Refreshed {
            workspace: workspace.id().clone(),
            provider: provider.id().clone(),
        }
    );
    // The same name again writes nothing, so search has nothing to read.
    let stored = || async {
        let etag = providers
            .inspect_provider(&owner, workspace.id(), provider.id())
            .await
            .unwrap()
            .etag();
        let events = providers
            .list_lifecycle_events(&owner, workspace.id())
            .await
            .unwrap()
            .len();
        (etag, events)
    };
    let before = stored().await;
    assert_eq!(
        rename().await.unwrap().into_parts().1,
        SearchChange::Unchanged
    );
    assert_eq!(stored().await, before, "the etag and the lifecycle events");

    let removed = providers
        .delete_provider(&context, workspace.id(), provider.id(), &IfMatch::any())
        .await
        .unwrap()
        .into_parts();
    assert_eq!(
        removed.1,
        SearchChange::Removed {
            workspace: workspace.id().clone(),
            provider: provider.id().clone(),
        }
    );
}

#[tokio::test]
async fn active_provider_reads_skip_disabled_providers_and_other_workspaces() {
    let (fixture, workspaces, providers) = test_modules().await;
    let owner = organization_user(
        fixture.database(),
        "user:active-providers",
        OrganizationRole::Owner,
    )
    .await;
    let context = change_context(owner, 10, '1');
    let workspace = workspaces
        .create(&context, WorkspaceDisplayName::parse("Active").unwrap())
        .await
        .unwrap();
    let other = workspaces
        .create(&context, WorkspaceDisplayName::parse("Other").unwrap())
        .await
        .unwrap();
    let active = publish_provider(
        &providers,
        &context,
        workspace.id(),
        CREDENTIAL_FREE_OPENAPI,
        "weather",
        CredentialRoute::None,
    )
    .await;
    let disabled = publish_provider(
        &providers,
        &context,
        workspace.id(),
        CREDENTIAL_FREE_OPENAPI,
        "weather_disabled",
        CredentialRoute::None,
    )
    .await;
    providers
        .disable_provider(&context, workspace.id(), disabled.id(), &IfMatch::any())
        .await
        .unwrap();
    publish_provider(
        &providers,
        &context,
        other.id(),
        CREDENTIAL_FREE_OPENAPI,
        "weather",
        CredentialRoute::None,
    )
    .await;
    let generation_id = active_generation(&providers, workspace.id(), &active).await;

    let mut transaction = providers.database.begin().await.unwrap();
    let read = crate::active_providers_in_transaction(&mut transaction, workspace.id())
        .await
        .unwrap();
    let foreign_entries = crate::prepare_active_generation_entries_in_transaction(
        &mut transaction,
        other.id(),
        active.id(),
    )
    .await
    .unwrap();
    transaction.rollback().await.unwrap();
    assert!(
        foreign_entries.is_none(),
        "another Workspace cannot read this Provider's entries"
    );

    assert_eq!(
        read.iter()
            .map(|provider| (
                provider.provider().id().clone(),
                provider.provider().access().call_root().name().to_string(),
                provider.provider().display_name().to_string(),
                provider.generation_id().clone(),
            ))
            .collect::<Vec<_>>(),
        [(
            active.id().clone(),
            "weather".to_string(),
            "Weather".to_string(),
            generation_id,
        )],
        "only this Workspace's Active Provider, with its active Generation"
    );
}

#[tokio::test]
async fn active_generations_read_covers_every_provider_of_every_workspace() {
    let (fixture, workspaces, providers) = test_modules().await;
    let owner = organization_user(
        fixture.database(),
        "user:active-generations",
        OrganizationRole::Owner,
    )
    .await;
    let context = change_context(owner, 10, '1');
    let first = workspaces
        .create(&context, WorkspaceDisplayName::parse("First").unwrap())
        .await
        .unwrap();
    let second = workspaces
        .create(&context, WorkspaceDisplayName::parse("Second").unwrap())
        .await
        .unwrap();
    let mut expected = Vec::new();
    for (workspace, namespace) in [
        (&first, "weather"),
        (&first, "weather_disabled"),
        (&second, "weather"),
    ] {
        let provider = publish_provider(
            &providers,
            &context,
            workspace.id(),
            CREDENTIAL_FREE_OPENAPI,
            namespace,
            CredentialRoute::None,
        )
        .await;
        if namespace == "weather_disabled" {
            providers
                .disable_provider(&context, first.id(), provider.id(), &IfMatch::any())
                .await
                .unwrap();
        }
        expected.push((
            workspace.id().clone(),
            provider.id().clone(),
            active_generation(&providers, workspace.id(), &provider).await,
            provider.display_name().to_string(),
        ));
    }

    let mut transaction = providers.database.begin().await.unwrap();
    let mut read = crate::active_generations_in_transaction(&mut transaction)
        .await
        .unwrap()
        .into_iter()
        .map(|active| {
            (
                active.workspace_id().clone(),
                active.provider_id().clone(),
                active.generation_id().clone(),
                active.display_name().to_string(),
            )
        })
        .collect::<Vec<_>>();
    transaction.rollback().await.unwrap();
    read.sort();
    expected.sort();
    assert_eq!(
        read, expected,
        "every Provider's active Generation and display name, a disabled Provider's too"
    );
}

async fn active_generation(
    providers: &ProviderModule,
    workspace_id: &WorkspaceId,
    provider: &crate::Provider,
) -> ProviderGenerationId {
    let mut transaction = providers.database.begin_read_snapshot().await.unwrap();
    let stored = crate::repository::current_provider(
        &mut transaction,
        workspace_id,
        crate::repository::ProviderKey::Id(provider.id()),
        coral_db::RowLock::None,
    )
    .await
    .unwrap()
    .expect("stored Provider");
    transaction.rollback().await.unwrap();
    stored.generation_id
}

struct DeclarationFieldReader<'a> {
    fixture: &'a coral_test_support::TestDatabase,
    providers: &'a ProviderModule,
    workspace_id: &'a WorkspaceId,
    provider_id: &'a crate::ProviderId,
    generation_id: &'a ProviderGenerationId,
}

impl DeclarationFieldReader<'_> {
    async fn read_in_tx(
        &self,
        transaction: &mut coral_db::Transaction<'_>,
        tool_keys: &[ToolKey],
    ) -> (
        BTreeMap<ToolKey, coral_catalog::PreparedDeclarationFields>,
        u64,
    ) {
        let before = self.fixture.statements_sent();
        let fields = crate::active_generation_declaration_fields_in_transaction(
            transaction,
            self.workspace_id,
            self.provider_id,
            self.generation_id,
            tool_keys,
        )
        .await
        .unwrap();
        (fields, self.fixture.statements_sent() - before)
    }

    async fn read_snapshot(
        &self,
        tool_keys: &[ToolKey],
    ) -> (
        BTreeMap<ToolKey, coral_catalog::PreparedDeclarationFields>,
        u64,
    ) {
        let mut transaction = self.providers.database.begin_read_snapshot().await.unwrap();
        let result = self.read_in_tx(&mut transaction, tool_keys).await;
        transaction.rollback().await.unwrap();
        result
    }
}

async fn publish_mcp_provider(
    providers: &ProviderModule,
    context: &coral_workspace::ChangeContext,
    workspace_id: &WorkspaceId,
    snapshot: &str,
    namespace: &str,
) -> crate::Provider {
    let setup = providers
        .prepare_mcp_fixture(
            context,
            workspace_id,
            crate::McpDiscoverySnapshot::parse(snapshot).unwrap(),
        )
        .await
        .unwrap();
    providers
        .publish_workspace_provider(
            context,
            crate::WorkspaceProviderPublicationRequest::new(
                crate::ManagementRequestId::parse(&coral_test_support::fixture_request_id())
                    .unwrap(),
                workspace_id.clone(),
                setup.id().clone(),
                crate::ProviderNamespace::parse(namespace).unwrap(),
                CredentialRoute::None,
            ),
        )
        .await
        .unwrap()
        .skip_search()
        .published_provider()
        .expect("published MCP Provider")
        .clone()
}

async fn regenerate_openapi_provider(
    providers: &ProviderModule,
    context: &coral_workspace::ChangeContext,
    workspace_id: &WorkspaceId,
    provider_id: &crate::ProviderId,
    document: &str,
) {
    let setup = providers
        .prepare_openapi_fixture(
            context,
            workspace_id,
            crate::OpenApiDocument::parse(document).unwrap(),
        )
        .await
        .unwrap();
    let regeneration = providers
        .regenerate_provider(
            context,
            &IfMatch::any(),
            crate::ProviderRegenerationRequest::new(
                crate::ManagementRequestId::parse(&setup.id().to_string()).unwrap(),
                workspace_id.clone(),
                provider_id.clone(),
                setup.id().clone(),
                1,
            )
            .with_incompatible_configuration_confirmation(),
        )
        .await
        .unwrap()
        .skip_search();
    assert_eq!(
        regeneration.outcome(),
        crate::ProviderPublicationOutcome::Succeeded
    );
}

fn success_output_flags(fields: &coral_catalog::PreparedDeclarationFields) -> BTreeMap<&str, bool> {
    fields
        .entries()
        .iter()
        .map(|entry| (entry.path().as_str(), entry.is_success_output()))
        .collect()
}

#[tokio::test]
async fn active_generation_declaration_fields_reads_only_requested_keys_with_success_tags() {
    let (fixture, workspaces, providers) = test_modules().await;
    let owner = organization_user(
        fixture.database(),
        "user:lazy-declaration-fields",
        OrganizationRole::Owner,
    )
    .await;
    let context = change_context(owner, 10, '1');
    let workspace = workspaces
        .create(&context, WorkspaceDisplayName::parse("LazyFields").unwrap())
        .await
        .unwrap();
    let cities = publish_provider(
        &providers,
        &context,
        workspace.id(),
        CITIES_OPENAPI,
        "cities",
        CredentialRoute::None,
    )
    .await;
    let cities_gen = active_generation(&providers, workspace.id(), &cities).await;
    let reader = DeclarationFieldReader {
        fixture: &fixture,
        providers: &providers,
        workspace_id: workspace.id(),
        provider_id: cities.id(),
        generation_id: &cities_gen,
    };
    let get_city = ToolKey::parse("getCity").unwrap();
    let list_cities = ToolKey::parse("listCities").unwrap();
    let missing = ToolKey::parse("notInGeneration").unwrap();
    let mut tx = providers.database.begin_read_snapshot().await.unwrap();

    // Empty and all-missing requests skip the schema graph; 1 vs 2 keys send equal statements.
    assert_eq!(reader.read_in_tx(&mut tx, &[]).await, (BTreeMap::new(), 0));
    let (none_found, stmts_missing) = reader
        .read_in_tx(&mut tx, std::slice::from_ref(&missing))
        .await;
    assert_eq!(none_found, BTreeMap::new());

    let (subset, stmts_one) = reader
        .read_in_tx(&mut tx, &[get_city.clone(), missing])
        .await;
    assert!(
        stmts_missing < stmts_one,
        "unmatched keys skip the schema graph"
    );
    assert_eq!(subset.keys().collect::<Vec<_>>(), vec![&get_city]);

    let (both, stmts_two) = reader
        .read_in_tx(&mut tx, &[get_city.clone(), list_cities.clone()])
        .await;
    assert_eq!(stmts_one, stmts_two);
    assert_eq!(
        both.keys().collect::<Vec<_>>(),
        vec![&get_city, &list_cities]
    );

    // Entries match full Generation preparation and preserve 2xx vs 404 tagging.
    let full = crate::prepare_active_generation_entries_in_transaction(
        &mut tx,
        workspace.id(),
        cities.id(),
    )
    .await
    .unwrap()
    .expect("active Generation entries");
    let full_get_city = full
        .tools()
        .map(Result::unwrap)
        .find(|tool| tool.key() == &get_city)
        .expect("getCity entry");
    let subset_get_city = subset.get(&get_city).expect("getCity fields");
    assert_eq!(
        subset_get_city.entries(),
        full_get_city.declaration_fields()
    );
    let flags = success_output_flags(subset_get_city);
    assert_eq!(flags.get("input.city"), Some(&false));
    assert_eq!(flags.get("result.data.errorCode"), Some(&false));
    assert_eq!(flags.get("result.data.name"), Some(&true));
    assert_eq!(flags.get("result.data.population"), Some(&true));
    tx.rollback().await.unwrap();

    // Disabling a Provider keeps its active Generation readable for search indexing.
    providers
        .disable_provider(&context, workspace.id(), cities.id(), &IfMatch::any())
        .await
        .unwrap();
    let (disabled_fields, _) = reader.read_snapshot(std::slice::from_ref(&get_city)).await;
    assert_eq!(disabled_fields.keys().collect::<Vec<_>>(), vec![&get_city]);
}

#[tokio::test]
async fn active_generation_declaration_fields_skips_unavailable_mcp_tools_and_tags_output_schema() {
    let (fixture, workspaces, providers) = test_modules().await;
    let owner = organization_user(
        fixture.database(),
        "user:lazy-mcp-fields",
        OrganizationRole::Owner,
    )
    .await;
    let context = change_context(owner, 10, '1');
    let workspace = workspaces
        .create(&context, WorkspaceDisplayName::parse("LazyMcp").unwrap())
        .await
        .unwrap();
    let mixed =
        publish_mcp_provider(&providers, &context, workspace.id(), MIXED_MCP, "mixed").await;
    let mixed_gen = active_generation(&providers, workspace.id(), &mixed).await;
    let reader = DeclarationFieldReader {
        fixture: &fixture,
        providers: &providers,
        workspace_id: workspace.id(),
        provider_id: mixed.id(),
        generation_id: &mixed_gen,
    };

    let lookup = ToolKey::parse("lookup").unwrap();
    let task_only = ToolKey::parse("task_only").unwrap();
    let missing = ToolKey::parse("notInGeneration").unwrap();
    let (mcp_fields, _) = reader
        .read_snapshot(&[lookup.clone(), task_only, missing])
        .await;
    assert_eq!(mcp_fields.keys().collect::<Vec<_>>(), vec![&lookup]);
    let mcp_flags = success_output_flags(mcp_fields.get(&lookup).expect("lookup fields"));
    assert_eq!(mcp_flags.get("input.query"), Some(&false));
    assert_eq!(
        mcp_flags.get("result.data.structuredContent.value"),
        Some(&true)
    );
}

#[tokio::test]
async fn active_generation_declaration_fields_returns_empty_when_superseded_deleted_or_foreign_workspace()
 {
    let (fixture, workspaces, providers) = test_modules().await;
    let owner = organization_user(
        fixture.database(),
        "user:lazy-declaration-lifecycle",
        OrganizationRole::Owner,
    )
    .await;
    let context = change_context(owner, 10, '1');
    let workspace = workspaces
        .create(&context, WorkspaceDisplayName::parse("Owner").unwrap())
        .await
        .unwrap();
    let other_workspace = workspaces
        .create(&context, WorkspaceDisplayName::parse("Other").unwrap())
        .await
        .unwrap();
    let provider = publish_provider(
        &providers,
        &context,
        workspace.id(),
        CREDENTIAL_FREE_OPENAPI,
        "weather",
        CredentialRoute::None,
    )
    .await;
    let initial_gen = active_generation(&providers, workspace.id(), &provider).await;
    let forecast = ToolKey::parse("getForecast").unwrap();

    // Foreign Workspace gets a clean empty result without reading the catalog.
    let foreign_reader = DeclarationFieldReader {
        fixture: &fixture,
        providers: &providers,
        workspace_id: other_workspace.id(),
        provider_id: provider.id(),
        generation_id: &initial_gen,
    };
    assert_eq!(
        foreign_reader
            .read_snapshot(std::slice::from_ref(&forecast))
            .await,
        (BTreeMap::new(), 1)
    );

    // Regenerate Provider so `initial_gen` is superseded.
    regenerate_openapi_provider(
        &providers,
        &context,
        workspace.id(),
        provider.id(),
        CITIES_OPENAPI,
    )
    .await;
    let replacement_gen = active_generation(&providers, workspace.id(), &provider).await;
    assert_ne!(replacement_gen, initial_gen);

    // Stale Generation returns empty without reading the catalog; active Generation resolves.
    let stale_reader = DeclarationFieldReader {
        fixture: &fixture,
        providers: &providers,
        workspace_id: workspace.id(),
        provider_id: provider.id(),
        generation_id: &initial_gen,
    };
    assert_eq!(
        stale_reader
            .read_snapshot(std::slice::from_ref(&forecast))
            .await,
        (BTreeMap::new(), 1)
    );

    let get_city = ToolKey::parse("getCity").unwrap();
    let current_reader = DeclarationFieldReader {
        fixture: &fixture,
        providers: &providers,
        workspace_id: workspace.id(),
        provider_id: provider.id(),
        generation_id: &replacement_gen,
    };
    let (current, _) = current_reader
        .read_snapshot(std::slice::from_ref(&get_city))
        .await;
    assert_eq!(current.keys().collect::<Vec<_>>(), vec![&get_city]);

    // Deleted Provider returns empty without reading the catalog.
    providers
        .delete_provider(&context, workspace.id(), provider.id(), &IfMatch::any())
        .await
        .unwrap()
        .skip_search();
    assert_eq!(
        current_reader
            .read_snapshot(std::slice::from_ref(&get_city))
            .await,
        (BTreeMap::new(), 1)
    );
}

coral_test_support::provider_setup_fixtures!(crate);
