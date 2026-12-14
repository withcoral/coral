//! Built-in Provider catalog acceptance at the public Module seam.
#![allow(
    unused_crate_dependencies,
    reason = "integration targets inherit the library's direct dependency set"
)]

use coral_catalog::{
    BuiltinCatalog, BuiltinTool, Error, ExecutionBinding, ToolAvailability, ToolHints, ToolKey,
};
use coral_db::UnixNanos;
use coral_test_support::TestDatabase;
use sea_query::{Alias, Expr, ExprTrait as _, Query};
use sha2::{Digest as _, Sha256};
use std::fmt::Write as _;

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one table checks each Built-in Tool's retained contract"
)]
async fn each_published_builtin_generation_retains_the_coral_defined_catalog() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let catalog = BuiltinCatalog::with_sub_agent().unwrap();
    let mut transaction = database.begin().await.unwrap();
    let first = coral_catalog::publish_builtin_generation_in_transaction(
        &mut transaction,
        &catalog,
        UnixNanos::new(1),
    )
    .await
    .unwrap();
    let second = coral_catalog::publish_builtin_generation_in_transaction(
        &mut transaction,
        &BuiltinCatalog::running().unwrap(),
        UnixNanos::new(2),
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();
    assert_ne!(first, second, "each Workspace gets its own Generation");

    let mut transaction = database.begin_read_snapshot().await.unwrap();
    coral_catalog::generation_fingerprint_in_transaction(&mut transaction, &first)
        .await
        .unwrap();
    let targets = coral_catalog::available_search_targets_in_transaction(&mut transaction, &first)
        .await
        .unwrap();
    // Each declared contract: hints, so the default Tool Access State
    // follows, and the declaration a Program reads.
    for (tool_key, hints, declared) in [
        (
            BuiltinTool::AddProvider,
            // Not read-only, so the default Tool Access State is approval_required.
            ToolHints::new(Some(false), Some(false), Some(false), Some(true)),
            &[
                "type ProviderSourceInput =",
                "\"openapi_document\"",
                "\"openapi_url\"",
                "\"mcp_url\"",
                "export default function (input: {",
                r#""credentialRoute": "none" | "fixed" | "caller""#,
                r#""displayName"?: string"#,
                r#""namespace": string"#,
                r#""source": ProviderSourceInput"#,
                r#"{ "namespace": string; "status": "needs_person"; "url": string }"#,
                "metadata: { kind: \"builtin\" }",
            ][..],
        ),
        (
            BuiltinTool::ListProviders,
            // Read-only, so the default Tool Access State is enabled.
            ToolHints::new(Some(true), None, Some(true), None),
            &[
                // It takes no input, so a call passes no argument.
                "export default function ():",
                r#"{ "providers": Array<Provider>; "setups": Array<ProviderSetup> }"#,
                // What a person does next on a Setup a Program asked for.
                r#""state": "awaiting_configuration" | "awaiting_sign_in" | "awaiting_discovery" | "ready""#,
                // Every Provider, Coral's own too, has a Call Root.
                r#""callRoot": string"#,
                r#""state": "active" | "disabled""#,
                r#""accountRequired": boolean"#,
                "metadata: { kind: \"builtin\" }",
            ][..],
        ),
        (
            BuiltinTool::GetProvider,
            // Read-only, so the default Tool Access State is enabled.
            ToolHints::new(Some(true), None, Some(true), None),
            &[
                r#"export default function (input: { "namespace": string })"#,
                r#""source": PublishedProviderSource"#,
                r#""authentication": ConfiguredAuthentication"#,
                r#""requestHeaders": ({} & Record<string, string>)"#,
                r#""state": "active" | "disabled""#,
                "metadata: { kind: \"builtin\" }",
            ][..],
        ),
        (
            BuiltinTool::UpdateProvider,
            // Not read-only, so its default Tool Access State requires approval.
            ToolHints::new(Some(false), Some(true), Some(false), Some(true)),
            &[
                r#""namespace": string"#,
                r#""refresh"?: true"#,
                r#""credentialRoute"?: "none" | "fixed" | "caller""#,
                r#""status": "published""#,
                r#""status": "needs_person""#,
                "metadata: { kind: \"builtin\" }",
            ][..],
        ),
        (
            BuiltinTool::GetPolicy,
            // Read-only, so the default Tool Access State is enabled.
            ToolHints::new(Some(true), None, Some(true), None),
            &[
                r#"export default function (input: { "under"?: string })"#,
                r#""rules": ({} & Record<string, "enabled" | "approval_required" | "disabled">)"#,
                "metadata: { kind: \"builtin\" }",
            ][..],
        ),
        (
            BuiltinTool::UpdatePolicy,
            // Not read-only, so the default Tool Access State is approval_required.
            ToolHints::new(Some(false), Some(true), Some(true), Some(false)),
            &[
                r#"export default function (input: { "tools": ({} & Record<string, "enabled" | "approval_required" | "disabled">) })"#,
                r#""tools": ({} & Record<string, "enabled" | "approval_required" | "disabled">)"#,
                "metadata: { kind: \"builtin\" }",
            ][..],
        ),
        (
            BuiltinTool::Search,
            // Read-only, so the default Tool Access State is enabled.
            ToolHints::new(Some(true), None, Some(true), None),
            &[
                // One overload per mode, each returning only its own result.
                r#"export default function (input: { "limit"?: number; "offset"?: number; "provider"?: (string | Array<string>); "query"?: string }): Promise<{ data: SearchResult; metadata: { kind: "builtin" } }>;"#,
                r#"export default function (input: { "paths": Array<string> }): Promise<{ data: PathsResult; metadata: { kind: "builtin" } }>;"#,
                r#"export default function (input: { "paths": [string]; "types": Array<string> }): Promise<{ data: PathsResult; metadata: { kind: "builtin" } }>;"#,
                r#""hits": Array<SearchHit>"#,
                r#""next_offset"?: number"#,
                // A hit says nothing of why it matched.
                r#"type SearchHit = { "approval_required"?: boolean; "call_path": string; "complete": boolean; "deprecated"?: boolean; "description_snippet": string; "hints"?: Hints; "signature_line": string };"#,
                r#""missing": Array<MissingPath>"#,
                r#""suggestions": Array<string>"#,
                r#""kind": "provider_tool""#,
                r#""kind": "private_tool""#,
                "metadata: { kind: \"builtin\" }",
            ][..],
        ),
        (
            BuiltinTool::AddCustomTool,
            // A second add at the path fails, and it replaces nothing.
            ToolHints::new(Some(false), Some(false), Some(false), Some(false)),
            &[
                r#"export default function (input: { "description": string; "path": string; "policy"?: "enabled" | "approval_required" | "disabled"; "source": (...args: never[]) => unknown })"#,
                r#""revision": number"#,
                r#""declaration": string"#,
                "metadata: { kind: \"builtin\" }",
            ][..],
        ),
        (
            BuiltinTool::UpdateCustomTool,
            // A replace discards the previous source and adds a revision.
            ToolHints::new(Some(false), Some(true), Some(false), Some(false)),
            &[
                r#"export default function (input: { "description": string; "expectedRevision"?: number; "path": string; "policy"?: "enabled" | "approval_required" | "disabled"; "source": (...args: never[]) => unknown })"#,
                r#""revision": number"#,
                "metadata: { kind: \"builtin\" }",
            ][..],
        ),
        (
            BuiltinTool::RemoveCustomTool,
            // Removing again fails, so it is not idempotent.
            ToolHints::new(Some(false), Some(true), Some(false), Some(false)),
            &[
                r#"export default function (input: { "path": string })"#,
                r#""call_path": string"#,
                "metadata: { kind: \"builtin\" }",
            ][..],
        ),
        (
            BuiltinTool::Agent,
            // It starts a Sub-agent or a Turn, so it is not read-only.
            ToolHints::new(Some(false), Some(false), Some(false), Some(true)),
            &[
                r#"(input: ({ "message": string; "wait_ms"?: number } | { "cursor"?: string; "message"?: string; "sub_agent_id": string; "wait_ms"?: number }))"#,
                r#""state": "running" | "needs_action" | "completed" | "failed" | "canceled" | "interrupted""#,
            ][..],
        ),
        (
            BuiltinTool::CancelAgent,
            // A second cancel changes nothing more.
            ToolHints::new(Some(false), Some(true), Some(true), Some(false)),
            &[r#"export default function (input: { "sub_agent_id": string })"#][..],
        ),
    ] {
        let key = tool_key.key();
        let parsed_key = coral_catalog::ToolKey::parse(key).unwrap();
        let tool = coral_catalog::tool_in_transaction(&mut transaction, &first, &parsed_key)
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("the catalog defines {key}"));
        assert_eq!(tool.relative_path(), key);
        assert_eq!(tool.availability(), ToolAvailability::Available);
        assert_eq!(tool.hints(), hints, "{key}");
        assert_eq!(
            tool.policy_facts().declares_enabled_by_default(),
            [
                "addCustomTool",
                "updateCustomTool",
                "removeCustomTool",
                "agent",
                "cancelAgent"
            ]
            .contains(&key),
            "{key}"
        );
        let ExecutionBinding::Builtin(binding) = tool.execution_binding() else {
            panic!("a built-in Tool has a built-in Execution Binding");
        };
        assert_eq!(binding.tool(), Some(tool_key));
        let declaration =
            coral_catalog::authoring_declaration_in_transaction(&mut transaction, &first, &tool)
                .await
                .unwrap();
        for expected in declared {
            assert!(
                declaration.contains(expected),
                "{key} declaration lacks {expected}: {declaration}"
            );
        }
    }
    // Every built-in Tool is a search target, and nothing else is.
    let mut target_keys = targets
        .iter()
        .map(|target| target.key().as_str())
        .collect::<Vec<_>>();
    target_keys.sort_unstable();
    assert_eq!(
        target_keys,
        [
            "addCustomTool",
            "addProvider",
            "agent",
            "cancelAgent",
            "getPolicy",
            "getProvider",
            "listProviders",
            "removeCustomTool",
            "search",
            "updateCustomTool",
            "updatePolicy",
            "updateProvider"
        ]
    );
    // A deployment that configures no Sub-agent serves neither of its Tools.
    let without = coral_catalog::available_search_targets_in_transaction(&mut transaction, &second)
        .await
        .unwrap();
    let without: Vec<_> = without.iter().map(|target| target.key().as_str()).collect();
    let mut core = target_keys.clone();
    core.retain(|key| !["agent", "cancelAgent"].contains(key));
    assert_eq!(without, core);
    // The retained Generation keeps the enabled default the catalog declares
    // for the Tools that change only the caller's own Private Tools and for
    // the Sub-agent's two, and for no other Tool, so policy reads it from storage.
    let enabled_by_default = |facts: coral_catalog::ToolPolicyFacts, key: &str| {
        assert_eq!(
            facts.declares_enabled_by_default(),
            [
                "addCustomTool",
                "updateCustomTool",
                "removeCustomTool",
                "agent",
                "cancelAgent"
            ]
            .contains(&key),
            "{key}"
        );
    };
    for target in &targets {
        enabled_by_default(target.policy_facts(), target.key().as_str());
    }

    let graph = coral_catalog::schema_graph_in_transaction(&mut transaction, &first)
        .await
        .unwrap();
    // Search reads the same Tools as the search targets, and the same
    // fields as a full Tool gives.
    let searchable = coral_catalog::searchable_tools_in_transaction(&mut transaction, &first)
        .await
        .unwrap();
    assert_eq!(
        searchable
            .iter()
            .map(|tool| tool.key().as_str())
            .collect::<Vec<_>>(),
        target_keys
    );
    let fields = coral_catalog::StoredDeclarationFields::new(graph);
    let key = ToolKey::parse("addProvider").unwrap();
    let add_provider = searchable
        .iter()
        .find(|tool| tool.key() == &key)
        .expect("addProvider is searchable");
    let full = coral_catalog::tool_in_transaction(&mut transaction, &first, &key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(add_provider.relative_path(), full.relative_path());
    assert_eq!(add_provider.presentation(), full.presentation());
    let prepared = fields.searchable_tool(add_provider).unwrap();
    let paths = prepared
        .entries()
        .iter()
        .map(|entry| entry.path().as_str())
        .collect::<Vec<_>>();
    for path in [
        "input.namespace",
        "input.credentialRoute",
        "input.displayName",
        "input.servers",
        "input.authentication",
        "input.requestHeaders",
    ] {
        assert!(paths.contains(&path), "{path} in {paths:?}");
    }
    assert!(paths.contains(&"result.data.url"), "{paths:?}");

    assert_eq!(
        coral_catalog::credential_contract_in_transaction(&mut transaction, &first)
            .await
            .unwrap(),
        coral_catalog::ProviderCredentialContract::NONE
    );
    assert!(matches!(
        coral_catalog::setup_input_kind_in_transaction(&mut transaction, &first).await,
        Err(Error::InvalidInput(_))
    ));
    assert!(matches!(
        coral_catalog::setup_input_in_transaction(&mut transaction, &first).await,
        Err(Error::InvalidInput(_))
    ));
    transaction.commit().await.unwrap();
}

#[tokio::test]
async fn a_builtin_generation_pins_its_catalog_identity_and_decodes_any_well_formed_one() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let catalog = BuiltinCatalog::running().unwrap();
    let mut transaction = database.begin().await.unwrap();
    let first = coral_catalog::publish_builtin_generation_in_transaction(
        &mut transaction,
        &catalog,
        UnixNanos::new(1),
    )
    .await
    .unwrap();
    let second = coral_catalog::publish_builtin_generation_in_transaction(
        &mut transaction,
        &catalog,
        UnixNanos::new(2),
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    let mut transaction = database.begin_read_snapshot().await.unwrap();
    let pinned = pinned_input(&mut transaction, &first).await;
    assert_eq!(
        pinned_input(&mut transaction, &second).await,
        pinned,
        "one catalog pins one identity"
    );
    assert_eq!(pinned, catalog.identity().as_str());
    transaction.rollback().await.unwrap();
    let digest = pinned
        .strip_prefix("coral-admin-catalog:")
        .unwrap_or_else(|| panic!("{pinned} names no catalog identity"));
    assert!(
        digest.len() == 64
            && digest
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')),
        "{digest} is not lowercase SHA-256"
    );

    // Another Coral version pins its own catalog's identity, and this one still reads it.
    let digest = "0123456789abcdef".repeat(4);
    for (pinned, decodes) in [
        (format!("coral-admin-catalog:{digest}"), true),
        ("coral-admin-catalog-v1".to_string(), false),
        ("coral-admin-catalog:".to_string(), false),
        (
            format!("coral-admin-catalog:{}", "0123456789abcdef".repeat(2)),
            false,
        ),
        (
            format!("coral-admin-catalog:{}", digest.to_uppercase()),
            false,
        ),
        (format!("coral-admin-catalog:{digest}0"), false),
        (digest.clone(), false),
    ] {
        fixture
            .execute_fixture_sql(&format!(
                "UPDATE provider_generations SET pinned_input = '{pinned}', input_digest = '{}' \
                 WHERE id = '{first}'",
                sha256_hex(&pinned)
            ))
            .await
            .unwrap();
        let mut transaction = database.begin_read_snapshot().await.unwrap();
        let outcome =
            coral_catalog::generation_fingerprint_in_transaction(&mut transaction, &first).await;
        transaction.rollback().await.unwrap();
        if decodes {
            assert!(outcome.is_ok(), "{pinned}: {outcome:?}");
        } else {
            assert!(
                matches!(outcome, Err(Error::CorruptData(_))),
                "{pinned}: {outcome:?}"
            );
        }
    }
}

// Catches: a Workspace whose Generation already holds the served catalog
// taking a new Generation at every boot, one that holds another catalog
// keeping it, or a corrupt Generation passing as current.
#[tokio::test]
async fn a_builtin_generation_pins_its_own_catalog_and_no_other() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let running = BuiltinCatalog::running().unwrap();
    let other =
        BuiltinCatalog::with_unknown_tools([("archiveThings", ToolHints::default())]).unwrap();
    let with_sub_agent = BuiltinCatalog::with_sub_agent().unwrap();
    let mut transaction = database.begin().await.unwrap();
    let generation = coral_catalog::publish_builtin_generation_in_transaction(
        &mut transaction,
        &running,
        UnixNanos::new(1),
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    let mut transaction = database.begin_read_snapshot().await.unwrap();
    for (catalog, pins) in [(&running, true), (&other, false), (&with_sub_agent, false)] {
        assert_eq!(
            coral_catalog::builtin_generation_pins_in_transaction(
                &mut transaction,
                catalog,
                &generation,
            )
            .await
            .unwrap(),
            pins,
            "{}",
            catalog.identity()
        );
    }
    transaction.rollback().await.unwrap();

    // A pinned identity that disagrees with the Generation's digest is corrupt.
    fixture
        .execute_fixture_sql(&format!(
            "UPDATE provider_generations SET input_digest = '{}' WHERE id = '{generation}'",
            sha256_hex("another catalog")
        ))
        .await
        .unwrap();
    let mut transaction = database.begin_read_snapshot().await.unwrap();
    let corrupt = coral_catalog::builtin_generation_pins_in_transaction(
        &mut transaction,
        &running,
        &generation,
    )
    .await;
    transaction.rollback().await.unwrap();
    assert!(matches!(corrupt, Err(Error::CorruptData(_))), "{corrupt:?}");
}

async fn pinned_input(
    transaction: &mut coral_db::Transaction<'_>,
    generation: &coral_catalog::ProviderGenerationId,
) -> String {
    let (pinned,): (String,) = transaction
        .fetch_optional(
            Query::select()
                .column(Alias::new("pinned_input"))
                .from(Alias::new("provider_generations"))
                .and_where(Expr::col(Alias::new("id")).eq(generation.to_string()))
                .to_owned(),
        )
        .await
        .expect("read the pinned input")
        .expect("the Generation exists");
    pinned
}

fn sha256_hex(value: &str) -> String {
    Sha256::digest(value.as_bytes())
        .iter()
        .fold(String::new(), |mut hex, byte| {
            write!(hex, "{byte:02x}").expect("writing to a String succeeds");
            hex
        })
}

#[tokio::test]
async fn a_builtin_binding_disagreeing_with_its_index_fails_full_and_search_reads() {
    for (case, corruption) in [
        (
            "Tool Key",
            "SET tool_key = 'renamedProvider' WHERE tool_key = 'addProvider'",
        ),
        (
            "input schema",
            "SET input_schema_id = (SELECT input_schema_id FROM materialized_tools \
             WHERE tool_key = 'listProviders') WHERE tool_key = 'addProvider'",
        ),
    ] {
        let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let database = fixture.database();
        let catalog = BuiltinCatalog::running().unwrap();
        let mut transaction = database.begin().await.unwrap();
        let generation = coral_catalog::publish_builtin_generation_in_transaction(
            &mut transaction,
            &catalog,
            UnixNanos::new(1),
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();
        fixture
            .execute_fixture_sql(&format!(
                "UPDATE materialized_tools {corruption} \
                 AND provider_generation_id = '{generation}'"
            ))
            .await
            .unwrap();

        let mut transaction = database.begin_read_snapshot().await.unwrap();
        let full =
            coral_catalog::generation_fingerprint_in_transaction(&mut transaction, &generation)
                .await;
        let searchable =
            coral_catalog::searchable_tools_in_transaction(&mut transaction, &generation).await;
        transaction.rollback().await.unwrap();
        assert!(
            matches!(full, Err(Error::CorruptData(_))),
            "{case}: {full:?}"
        );
        assert!(
            matches!(searchable, Err(Error::CorruptData(_))),
            "{case}: {searchable:?}"
        );
    }
}
