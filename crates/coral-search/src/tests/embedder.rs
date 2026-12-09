//! The Embedder: it gives each Search Entity a vector of the current
//! Embedder revision and source stamp, in the background, on both
//! databases.
//!
//! Every test indexes through `SearchIndex`, waits for the index to settle and
//! for the Embedder to drain, then reads the vector table beside the entity
//! table. The model is a fixed-vector stand-in, so no test loads the real one.
//!
//! A test that runs reconcile passes of its own starts the Embedder alone,
//! with `spawn_embedder`. The reconcile task starts a pass as it starts, and
//! nothing the test awaits waits for that pass: on a loaded host it runs
//! between the test's own steps and indexes a row the test left stale.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use coral_catalog::ToolAccessState;
use coral_embed::{Embed, EmbedError, MANIFEST};
use coral_telemetry::testing::{ExportCapture, MetricCapture, SpanCapture, attribute};
use coral_tools::{
    AuthoredToolDescription, AuthoredToolSource, SharedToolOrigin, SharedToolPath,
    SharedToolPublish,
};
use coral_workspace::{AuthenticatedPrincipal, AuthenticatedUser, IfMatch, WorkspaceId};
use sea_query::{Alias, Expr, ExprTrait as _, Query};
use sha2::{Digest as _, Sha256};
use tokio::sync::watch;
use tracing_subscriber::layer::SubscriberExt as _;
use wiremock::MockServer;

use super::{TestModules, change, exported_keys, organization_user};
use crate::index::BATCH_ROWS;
use crate::{ModelLoad, SearchIndex, SearchLimit, SearchQuery, SearchRequest};

const USER: &str = "user:search-embedder";

const RECONCILE_INTERVAL: std::time::Duration = std::time::Duration::from_mins(5);

#[tokio::test]
async fn the_embedder_embeds_the_text_the_bench_measured() {
    let upstream = MockServer::start().await;
    let world = World::publish_tracer(&upstream).await;
    let model = FixedVectors::default();
    let index = world.index_with(&model);
    let _background = Background(index.spawn_reconcile_task());

    index.index_active_generation(world.workspace.clone(), world.tracer.clone());
    index.settled().await;
    index.embedded().await;

    // The harness's `path_title_desc_params` gives this text for the same
    // row: the Provider's display name with the words of the path, the
    // title, the description with its guidance, and the field names.
    assert_eq!(
        model.documents(),
        ["Weather Tracer get forecast\n\
          Get one weather forecast\n\
          Fetch the current conditions for one forecast location.\n\
          Use a stable location identifier when one is available.\n\
          data temperature c"]
    );
}

#[tokio::test]
async fn a_private_tool_gets_a_vector_of_its_path_description_and_input_names() {
    let upstream = MockServer::start().await;
    let world = World::publish_tracer(&upstream).await;
    let principal = coral_workspace::AuthenticatedPrincipal::user(world.user.clone());
    let saved = world
        .modules
        .save_source(
            &principal,
            &world.workspace,
            "internal.summarizeTides",
            "Summarize the tides",
            "export default function run(input: { limit: number }): { highWater: number } \
             { return { highWater: input.limit }; }",
            60,
        )
        .await;
    let model = FixedVectors::default();
    let index = world.index_with(&model);
    let _background = Background(index.spawn_reconcile_task());

    index.sync_authored_tool(world.workspace.clone(), saved.id().clone());
    index.settled().await;
    index.embedded().await;

    assert!(world.vectors().await.contains_key(&saved.id().to_string()));
    // A Private Tool has no Provider and no title. Its text names its input,
    // `limit`, and not its result, `highWater`.
    assert!(
        model
            .documents()
            .contains(&"internal summarize tides\nSummarize the tides\nlimit".to_owned()),
        "{:?}",
        model.documents()
    );
}

#[tokio::test]
async fn a_row_an_older_coral_changed_gets_no_vector_until_a_pass_indexes_it_again() {
    let upstream = MockServer::start().await;
    let world = World::publish_tracer(&upstream).await;
    let principal = coral_workspace::AuthenticatedPrincipal::user(world.user.clone());
    let saved = world
        .modules
        .save_private_tool(
            &principal,
            &world.workspace,
            "internal.summarizeTides",
            "Summarize the tides",
            60,
        )
        .await;
    let doc_id = saved.id().to_string();
    let model = FixedVectors::default();
    let index = world.index_with(&model);
    let _background = Background(index.spawn_embedder());
    index.sync_authored_tool(world.workspace.clone(), saved.id().clone());
    index.settled().await;
    index.embedded().await;
    let stamp = world
        .entity_stamps()
        .await
        .get(&doc_id)
        .copied()
        .expect("the Private Tool's row");

    // During a rolling update, the previous release writes a new revision
    // of the row. Its upsert does not know the field names, so it leaves
    // those of the revision before. The ledger's first index write then
    // wakes the Embedder before any reconcile pass.
    world
        .execute(&format!(
            "UPDATE search_entities SET description = 'Summarize the tides and currents', \
             fingerprint = '2.2', indexed_at_unix_nanos = indexed_at_unix_nanos + 1 \
             WHERE doc_id = '{doc_id}'"
        ))
        .await;
    let ledger = world.publish_ledger().await;
    index.index_active_generation(world.workspace.clone(), ledger.clone());
    index.settled().await;
    index.embedded().await;
    assert!(
        !world.vectors_of(&ledger).await.is_empty(),
        "the ledger's write woke the Embedder"
    );

    assert_eq!(
        model.documents_with("currents"),
        0,
        "no text joins one revision's description to another's field names"
    );
    assert_eq!(
        world
            .vectors()
            .await
            .get(&doc_id)
            .map(|(_, source)| *source),
        Some(stamp),
        "the vector keeps the stamp it was made from"
    );

    index.reconcile().await;
    index.settled().await;
    index.embedded().await;
    world.assert_every_vector_current().await;
}

#[tokio::test]
async fn a_missing_vector_another_revision_or_a_changed_row_is_embedded_again_and_a_current_row_is_not()
 {
    // Each case changes what the Embedder finds, and names the rows it
    // embeds again: one of the ledger's three, all three, or none.
    let cases: [(&str, Staleness, usize); 4] = [
        ("current rows", Staleness::None, 0),
        ("a missing vector", Staleness::MissingVector, 1),
        ("another revision", Staleness::OtherRevision, 1),
        ("changed rows", Staleness::ChangedRows, 3),
    ];
    let upstream = MockServer::start().await;
    let world = World::publish_tracer(&upstream).await;
    let ledger = world.publish_ledger().await;
    let model = FixedVectors::default();
    let index = world.index_with(&model);
    let _background = Background(index.spawn_embedder());
    world
        .index_and_embed(&index, &[&world.tracer, &ledger])
        .await;
    // Each case starts and ends with every vector current.
    for (case, staleness, embedded_again) in cases {
        let before = model.documents().len();

        world.make_stale(&index, &ledger, staleness).await;
        index.reconcile().await;
        index.settled().await;
        index.embedded().await;

        assert_eq!(
            model.documents().len() - before,
            embedded_again,
            "{case}: rows embedded again"
        );
        world.assert_every_vector_current().await;
    }
}

#[tokio::test]
async fn a_row_written_again_with_the_same_text_keeps_its_vector_and_the_model_does_not_run() {
    let upstream = MockServer::start().await;
    let world = World::publish_tracer(&upstream).await;
    let ledger = world.publish_ledger().await;
    let model = FixedVectors::default();
    let index = world.index_with(&model);
    let _background = Background(index.spawn_embedder());
    world
        .index_and_embed(&index, &[&world.tracer, &ledger])
        .await;
    let stamps = world.entity_stamps().await;
    let embeddings = world.embeddings().await;
    let embedded = model.documents().len();

    // An older indexer revision wrote other words for lexical search. The
    // current revision writes each row again: new words, so a new stamp,
    // and the same text for the model.
    world
        .execute(
            "UPDATE search_entities SET searchable_text = 'words of an older indexer'; \
             UPDATE search_index_states SET indexer_revision = 0 WHERE kind = 'provider_tool'",
        )
        .await;
    index.reconcile().await;
    index.settled().await;
    index.embedded().await;

    assert_ne!(
        world.entity_stamps().await,
        stamps,
        "the pass wrote the rows again"
    );
    assert_eq!(model.documents().len(), embedded, "the model did not run");
    assert_eq!(
        world.embeddings().await,
        embeddings,
        "each row keeps its vector"
    );
    world.assert_every_vector_current().await;
}

#[tokio::test]
async fn a_new_generation_runs_the_model_only_for_the_tools_whose_text_changed() {
    // Each case publishes a new Generation of the ledger and names the
    // Tools whose text changed. The model runs for those alone, and every
    // other Tool keeps its vector.
    let cases: [(&str, String, &[&str]); 2] = [
        (
            "a new server, which no Tool text holds",
            ledger_on_another_server(),
            &[],
        ),
        (
            "one Tool of three changed",
            LEDGER.replace("List ledger entries", "List every entry"),
            &["listEntries"],
        ),
    ];
    let upstream = MockServer::start().await;
    let world = World::publish_tracer(&upstream).await;
    let ledger = world.publish_ledger().await;
    let model = FixedVectors::default();
    let index = world.index_with(&model);
    let _background = Background(index.spawn_embedder());
    world
        .index_and_embed(&index, &[&world.tracer, &ledger])
        .await;
    for (at, (case, document, changed)) in (61..).zip(cases) {
        let before = world.tool_embeddings(&ledger).await;
        let embedded = model.documents().len();

        world
            .publish_generation(&index, &ledger, &document, at)
            .await;

        assert_eq!(
            model.documents().len() - embedded,
            changed.len(),
            "{case}: model runs"
        );
        // The pass removes the replaced Generation's rows and vectors.
        index.reconcile().await;
        index.embedded().await;
        world.assert_every_vector_current().await;
        let after = world.tool_embeddings(&ledger).await;
        assert_eq!(
            after.keys().collect::<Vec<_>>(),
            before.keys().collect::<Vec<_>>(),
            "{case}"
        );
        for (tool, (generation, vector)) in after {
            let (old_generation, old_vector) = before.get(&tool).expect("the Tool before");
            assert_ne!(&generation, old_generation, "{case}: a new Generation");
            assert_eq!(
                &vector != old_vector,
                changed.contains(&tool.as_str()),
                "{case}: {tool} has a new vector exactly when its text changed"
            );
        }
    }
}

/// Prior shipped `IndexText` revision (`PathTitleDescriptionParameterNames`)
/// on the same model, retained in `MANIFEST.reusable_embedder_revisions()`.
const PRIOR_REUSABLE_REVISION: &str = "a7566a6108994f30";
const NON_REUSABLE_REVISION: &str = "other-model-revision";

#[tokio::test]
async fn a_vector_is_a_source_only_of_a_reusable_revision_and_with_its_digest_written_beside_it() {
    // Each case changes the vectors of a replaced Generation whose rows are
    // gone, and names how many of the new Generation's three Tools, with
    // the same text, run the model. A digest beside a vector of another
    // stamp has its own test: an older Coral's write.
    let cases = [
        ("a vector of a replaced Generation", None, 0_usize, true),
        (
            "a vector of a prior reusable Embedder revision",
            Some(format!("embedder_revision = '{PRIOR_REUSABLE_REVISION}'")),
            0_usize,
            true,
        ),
        (
            "a vector of a non-reusable Embedder revision",
            Some(format!("embedder_revision = '{NON_REUSABLE_REVISION}'")),
            3_usize,
            false,
        ),
        (
            "a vector an older Coral wrote without a digest",
            Some("text_sha256 = NULL, text_sha256_source_indexed_at_unix_nanos = NULL".to_owned()),
            3_usize,
            false,
        ),
    ];
    for (case, change, embedded_again, expect_copied) in cases {
        let upstream = MockServer::start().await;
        let world = World::publish_tracer(&upstream).await;
        let ledger = world.publish_ledger().await;
        {
            let seed = world.index_with(&FixedVectors::default());
            let _background = Background(seed.spawn_embedder());
            world
                .index_and_embed(&seed, &[&world.tracer, &ledger])
                .await;
        }
        let before = world.tool_embeddings(&ledger).await;
        let replaced = world.vectors_of(&ledger).await;
        world
            .execute(&format!(
                "DELETE FROM search_entities WHERE provider_id = '{ledger}'"
            ))
            .await;
        if let Some(change) = change {
            world
                .execute(&format!(
                    "UPDATE search_entity_embeddings SET {change} WHERE doc_id IN ('{}')",
                    replaced.join("', '")
                ))
                .await;
        }
        // A salted model produces different vectors if it runs, proving reused
        // peer rows copied the stored vectors rather than re-embedding.
        let model = FixedVectors::with_salt(1);
        let index = world.index_with(&model);
        let _background = Background(index.spawn_embedder());

        world
            .publish_generation(&index, &ledger, &ledger_on_another_server(), 61)
            .await;

        assert_eq!(
            model.documents().len(),
            embedded_again,
            "{case}: model runs"
        );
        index.reconcile().await;
        index.embedded().await;
        world.assert_every_vector_current().await;
        let after = world.tool_embeddings(&ledger).await;
        assert_eq!(
            after.keys().collect::<Vec<_>>(),
            before.keys().collect::<Vec<_>>(),
            "{case}"
        );
        for (tool, (generation, vector)) in after {
            let (old_generation, old_vector) = before.get(&tool).expect("the Tool before");
            assert_ne!(&generation, old_generation, "{case}: new Generation");
            assert_eq!(
                vector == *old_vector,
                expect_copied,
                "{case}: {tool} keeps the prior stored vector exactly when reused"
            );
        }
    }
}

#[tokio::test]
async fn a_prior_reusable_revision_promotes_in_place_without_running_the_model() {
    // Each case rewrites stored vector rows and names how many rows run the
    // model on the next drain.
    let cases = [
        (
            "prior reusable revision at the same stamp promotes in place",
            format!(
                "UPDATE search_entity_embeddings SET embedder_revision = '{PRIOR_REUSABLE_REVISION}'"
            ),
            0_usize,
            true,
        ),
        (
            "prior reusable revision with a new source stamp promotes in place",
            format!(
                "UPDATE search_entity_embeddings SET embedder_revision = '{PRIOR_REUSABLE_REVISION}'; \
                 UPDATE search_entities SET indexed_at_unix_nanos = indexed_at_unix_nanos + 1"
            ),
            0_usize,
            true,
        ),
        (
            "prior reusable revision with a stale digest re-embeds",
            format!(
                "UPDATE search_entity_embeddings SET embedder_revision = '{PRIOR_REUSABLE_REVISION}', \
                 text_sha256_source_indexed_at_unix_nanos = source_indexed_at_unix_nanos - 1"
            ),
            4_usize,
            false,
        ),
        (
            "non-reusable revision re-embeds",
            format!(
                "UPDATE search_entity_embeddings SET embedder_revision = '{NON_REUSABLE_REVISION}'"
            ),
            4_usize,
            false,
        ),
    ];

    for (case, setup_sql, expected_embedded, expect_in_place) in cases {
        assert_cross_revision_promotion_case(case, &setup_sql, expected_embedded, expect_in_place)
            .await;
    }
}

async fn assert_cross_revision_promotion_case(
    case: &str,
    setup_sql: &str,
    expected_embedded: usize,
    expect_in_place: bool,
) {
    let upstream = MockServer::start().await;
    let world = World::publish_tracer(&upstream).await;
    let ledger = world.publish_ledger().await;
    {
        let seed = world.index_with(&FixedVectors::default());
        let _background = Background(seed.spawn_embedder());
        world
            .index_and_embed(&seed, &[&world.tracer, &ledger])
            .await;
    }
    let vectors_before = world.stored_vectors().await;
    world.execute(setup_sql).await;
    if expect_in_place {
        world
            .refuse_vector_writes(Some(VectorWriteGuard::RewritesOnly))
            .await;
    }

    let spans = SpanCapture::default();
    let _traced = tracing::subscriber::set_default(spans.subscriber());
    // A salted model returns different vectors if it runs, proving promoted
    // rows kept their original stored vectors untouched.
    let model = FixedVectors::with_salt(1);
    let index = world.index_with(&model);
    let _background = Background(index.spawn_embedder());
    index.embedded().await;
    if expect_in_place {
        world.refuse_vector_writes(None).await;
    }

    assert_eq!(model.documents().len(), expected_embedded, "{case}");
    world.assert_every_vector_current().await;
    assert!(
        world.digest_stamps_match_source().await,
        "{case}: text_sha256_source_indexed_at_unix_nanos equals source_indexed_at_unix_nanos"
    );
    if expect_in_place {
        assert_eq!(
            world.stored_vectors().await,
            vectors_before,
            "{case}: stored vectors stay identical"
        );
        let reused: usize = spans
            .finished()
            .iter()
            .filter(|span| span.name == "coral.search.embed_batch")
            .filter_map(|span| attribute(span, "coral.search.embedder.vectors_reused"))
            .map(|count| count.parse::<usize>().unwrap())
            .sum();
        assert_eq!(reused, vectors_before.len(), "{case}: vectors_reused");
    } else {
        assert_ne!(
            world.stored_vectors().await,
            vectors_before,
            "{case}: re-embedded rows receive new vectors from the model"
        );
    }
}

struct UpgradeFixture {
    long_description: String,
    long_responses_doc: String,
    long_inputs_doc: String,
    promoted_ids: Vec<String>,
}

async fn seed_prior_revision_upgrade_workspace(
    world: &World,
    principal: &AuthenticatedPrincipal,
) -> UpgradeFixture {
    let long_description = long_provider_description();
    let long_provider_doc = long_provider_openapi(&long_description);
    let long_provider = world
        .modules
        .publish_openapi(
            &world.user,
            &world.workspace,
            &long_provider_doc,
            "docs",
            55,
        )
        .await;
    let short_private = world
        .modules
        .save_source(
            principal,
            &world.workspace,
            "internal.shortHelper",
            "Short private helper description",
            "export default function run(input: { query: string }): { ok: boolean } { return { ok: true }; }",
            60,
        )
        .await;
    let long_private_desc = (0..550)
        .map(|i| format!("r{i:03}"))
        .collect::<Vec<_>>()
        .join(" ");
    let long_private = world
        .modules
        .save_source(
            principal,
            &world.workspace,
            "internal.longRunbook",
            &long_private_desc,
            "export default function run(input: { ticket: string }): { done: boolean } { return { done: true }; }",
            61,
        )
        .await;
    let shared_tool = world
        .modules
        .publish_shared_tool(
            &world.user,
            &world.workspace,
            SharedToolPublish::review(
                SharedToolPath::parse("team.sharedDigest").unwrap(),
                SharedToolOrigin::PrivateTool {
                    owner: principal.principal().clone(),
                    path: short_private.path().clone(),
                },
                AuthoredToolDescription::parse("Weekly team digest shared tool").unwrap(),
                AuthoredToolSource::parse(
                    "export default function run(input: { teamId: string }): { summary: string } { return { summary: input.teamId }; }",
                )
                .unwrap(),
                ToolAccessState::Enabled,
                0,
            ),
        )
        .await;

    {
        let seed_model = FixedVectors::default();
        let seed = world.index_with(&seed_model);
        let _background = Background(seed.spawn_embedder());
        seed.index_active_generation(world.workspace.clone(), world.tracer.clone());
        seed.index_active_generation(world.workspace.clone(), long_provider.clone());
        seed.sync_authored_tool(world.workspace.clone(), short_private.id().clone());
        seed.sync_authored_tool(world.workspace.clone(), long_private.id().clone());
        seed.sync_authored_tool(world.workspace.clone(), shared_tool.id().clone());
        seed.settled().await;
        seed.embedded().await;
        world.assert_every_vector_current().await;
    }

    let long_responses_doc = world.newest_doc_id_titled("Long responses tool").await;
    let long_inputs_doc = world.newest_doc_id_titled("Long inputs tool").await;
    let short_op_doc = world.newest_doc_id_titled("Short op").await;
    let tracer_doc = world.newest_doc_id_titled("Get one weather forecast").await;

    assert_f3_equals_f0_on_105_inputs(world, &long_inputs_doc).await;

    world
        .seed_prior_revision_with_c0_digests(PRIOR_REUSABLE_REVISION)
        .await;
    UpgradeFixture {
        long_description,
        long_responses_doc,
        long_inputs_doc,
        promoted_ids: vec![
            tracer_doc,
            short_op_doc,
            short_private.id().to_string(),
            long_private.id().to_string(),
            shared_tool.id().to_string(),
        ],
    }
}

async fn assert_f3_equals_f0_on_105_inputs(world: &World, long_inputs_doc: &str) {
    // `input.body` plus the first 99 of 105 body properties saturate all 100 F0 slots before any result path.
    let f0 = world.entity_field_names(long_inputs_doc).await;
    assert!(f0.starts_with("body "));
    assert_eq!(
        f0.split(' ').filter(|word| *word == "in").count(),
        99,
        "`body` plus 99 input properties fill all 100 F0 slots so F3 == F0"
    );
    assert!(
        !f0.contains("output only field"),
        "output field is beyond the 100-input cap in both F0 and F3"
    );
}

fn assert_shaped_upgrade_documents(model: &FixedVectors, embedded_docs: &[String]) {
    assert_eq!(
        embedded_docs.len(),
        2,
        "only the two >512 Provider Tools run the model: {embedded_docs:?}"
    );
    let shaped_responses = embedded_docs
        .iter()
        .find(|text| text.contains("Long responses tool"))
        .expect("longWithResponses was re-embedded");
    assert!(
        model.count_tokens(shaped_responses, true).unwrap() <= MANIFEST.max_tokens,
        "shaped longWithResponses fits within 512 tokens"
    );
    assert!(
        !shaped_responses.contains("Signature verification object")
            && !shaped_responses.contains("zephyrappendixword")
            && !shaped_responses.contains("https://")
            && !shaped_responses.contains("curl ")
            && !shaped_responses.contains("| 200 |"),
        "boilerplate stripped from embedded copy: {shaped_responses}"
    );
    assert!(
        shaped_responses.contains("## Commit Details"),
        "non-appendix headings preserved: {shaped_responses}"
    );
    let responses_tail = shaped_responses.lines().last().unwrap_or_default();
    assert_eq!(
        responses_tail, "body branch ref repo name a deep content z shallow nested leaf",
        "F3 tail preserves inputs + shallow 2xx outputs (including HTTP content) and excludes 4xx and wrapper roots"
    );
    assert!(
        !responses_tail.contains("error code") && !responses_tail.contains("documentation url"),
        "4xx error fields excluded from F3 tail"
    );

    let shaped_inputs = embedded_docs
        .iter()
        .find(|text| text.contains("Long inputs tool"))
        .expect("longInputsOnly (F3 == F0) was re-embedded");
    assert!(
        model.count_tokens(shaped_inputs, true).unwrap() <= MANIFEST.max_tokens,
        "shaped F3 == F0 Provider Tool fits within 512 tokens"
    );
    let inputs_tail = shaped_inputs.lines().last().unwrap_or_default();
    assert_eq!(
        model.count_tokens(inputs_tail, false).unwrap(),
        96,
        "TailReserve(K = 96) preserves 96 tail field tokens on F3 == F0 row"
    );
}

#[tokio::test]
async fn upgrading_from_the_prior_index_text_revision_promotes_short_and_authored_tools_and_shapes_long_provider_tools()
 {
    let upstream = MockServer::start().await;
    let world = World::publish_tracer(&upstream).await;
    let principal = AuthenticatedPrincipal::user(world.user.clone());
    let fixture = seed_prior_revision_upgrade_workspace(&world, &principal).await;
    let vectors_before = world.stored_vectors().await;

    // Upgrade drain with a salted model: any row promoted in place via `move_stamps`
    // keeps its prior vector untouched; any row that re-embeds gets a new vector.
    let model = FixedVectors::with_salt(1);
    let index = world.index_with(&model);
    let _background = Background(index.spawn_embedder());
    index.embedded().await;

    world.assert_every_vector_current().await;
    assert!(world.digest_stamps_match_source().await);
    assert_shaped_upgrade_documents(&model, &model.documents());

    let vectors_after = world.stored_vectors().await;
    for doc_id in &fixture.promoted_ids {
        assert_eq!(
            vectors_after.get(doc_id),
            vectors_before.get(doc_id),
            "<=512 Provider Tool or Private/Shared Tool {doc_id} promoted in place without rewriting vector"
        );
    }
    for doc_id in [&fixture.long_responses_doc, &fixture.long_inputs_doc] {
        assert_ne!(
            vectors_after.get(doc_id),
            vectors_before.get(doc_id),
            ">512 Provider Tool {doc_id} re-embedded with its shaped C5p text"
        );
    }

    // Raw description stays unstripped in `search_entities.description`, Search Hit
    // `Description Snippet`, and lexical search.
    assert_eq!(
        world.entity_description(&fixture.long_responses_doc).await,
        fixture.long_description,
        "search_entities.description retains raw unstripped text"
    );
    let page = world
        .modules
        .search
        .search(
            &principal,
            &world.workspace,
            &SearchRequest::query(SearchQuery::parse("zephyrappendixword").unwrap())
                .with_limit(SearchLimit::parse(10).unwrap()),
        )
        .await
        .expect("lexical search for word stripped from embedded copy");
    let hit = page
        .hits()
        .iter()
        .find(|hit| hit.call_path().as_str().ends_with("longWithResponses"))
        .expect("lexical search matches word stripped from embedded copy");
    assert!(
        hit.description_snippet()
            .contains("[commit guide](https://docs.example.test/commits)"),
        "Description Snippet retains raw unstripped description: {:?}",
        hit.description_snippet()
    );
}

#[tokio::test]
async fn a_long_provider_tool_whose_generation_was_replaced_or_deleted_is_skipped_cleanly() {
    for case in ["replaced Generation", "deleted Provider"] {
        let upstream = MockServer::start().await;
        let world = World::publish_tracer(&upstream).await;
        let long_doc = long_provider_openapi(&long_provider_description());
        let long_provider = world
            .modules
            .publish_openapi(&world.user, &world.workspace, &long_doc, "docs", 55)
            .await;
        // Index both Providers without vectors so their rows share one stale batch.
        world
            .index_without_vectors(&[&world.tracer, &long_provider])
            .await;

        if case == "replaced Generation" {
            // Publish a replacement Generation without updating the search index yet.
            world.regenerate(&long_provider, LEDGER, 61).await;
        } else {
            world
                .modules
                .providers
                .delete_provider(
                    &change(world.user.clone(), 80, '9'),
                    &world.workspace,
                    &long_provider,
                    &IfMatch::any(),
                )
                .await
                .expect("delete Provider")
                .skip_search();
        }

        let metrics = MetricCapture::default();
        let _measured = tracing::subscriber::set_default(metrics.subscriber());
        let model = FixedVectors::default();
        let index = world.index_with(&model);
        let _background = Background(index.spawn_embedder());

        index.embedded().await;
        index.observe_backlog().await;

        assert_eq!(
            world.vectors_of(&world.tracer).await.len(),
            1,
            "{case}: healthy <=512 sibling in the same batch still embeds"
        );
        // `shortOp` (<=512) inside `long_provider` needed no catalog snapshot so it embedded;
        // the two >512 Tools whose Generation was superseded/deleted were skipped cleanly.
        assert_eq!(
            world.vectors_of(&long_provider).await.len(),
            1,
            "{case}: only the <=512 sibling embedded; both >512 rows skipped cleanly"
        );
        assert_eq!(
            batch_outcomes(&metrics),
            ["ok".to_owned()].into(),
            "{case}: skipping superseded/deleted >512 rows never fails the batch"
        );
        assert_eq!(
            gauge(&metrics, "coral.search.embed.skipped"),
            Some(0.0),
            "{case}: skipped superseded rows do not pollute the model skip list"
        );
    }
}

#[tokio::test]
async fn a_tokenizer_error_during_shaping_triggers_retry_probe_and_row_skip() {
    // Subcase 1: single-row tokenizer failure (both `count_tokens` and `slice_content_tokens`)
    // fails the batch, passes the `PROBE_TEXT` probe, writes healthy rows, and skips the bad row.
    for fault_stage in ["count_tokens", "slice_content_tokens"] {
        let upstream = MockServer::start().await;
        let world = World::publish_tracer(&upstream).await;
        let long_doc = long_provider_openapi(&long_provider_description());
        let long_provider = world
            .modules
            .publish_openapi(&world.user, &world.workspace, &long_doc, "docs", 55)
            .await;
        world
            .index_without_vectors(&[&world.tracer, &long_provider])
            .await;
        let bad_doc = world.newest_doc_id_titled("Long responses tool").await;

        let metrics = MetricCapture::default();
        let spans = SpanCapture::default();
        let _measured = tracing::subscriber::set_default(
            tracing_subscriber::Registry::default()
                .with(metrics.layer())
                .with(spans.layer()),
        );
        let model = FixedVectors::default();
        if fault_stage == "count_tokens" {
            model.fail_count_tokens_with("Long responses tool");
        } else {
            model.fail_slice_tokens_with("nested leaf");
        }
        let index = world.index_with(&model);
        let _background = Background(index.spawn_embedder());

        index.embedded().await;
        index.observe_backlog().await;

        let vectors = world.vectors().await;
        assert!(
            !vectors.contains_key(&bad_doc),
            "{fault_stage}: bad row has no vector"
        );
        assert_eq!(
            vectors.len(),
            world.entity_stamps().await.len() - 1,
            "{fault_stage}: every other row in the batch embedded cleanly"
        );
        assert_eq!(
            gauge(&metrics, "coral.search.embed.skipped"),
            Some(1.0),
            "{fault_stage}: bad row lands on the skip list"
        );
        assert_eq!(
            batch_outcomes(&metrics),
            ["failed".to_owned(), "ok".to_owned()].into(),
            "{fault_stage}: batch failed then healthy rows succeeded"
        );
        assert!(
            spans
                .finished()
                .iter()
                .filter(|span| span.name == "coral.search.embed_batch")
                .any(|span| attribute(span, "error.type").as_deref() == Some("embed_failed")),
            "{fault_stage}: failed batch span recorded embed_failed"
        );
    }

    // Subcase 2: global tokenizer failure fails the `PROBE_TEXT` health probe and skips nothing;
    // once cleared, the next pass embeds every row.
    let upstream = MockServer::start().await;
    let world = World::publish_tracer(&upstream).await;
    world.index_without_vectors(&[&world.tracer]).await;
    let metrics = MetricCapture::default();
    let _measured = tracing::subscriber::set_default(metrics.subscriber());
    let model = FixedVectors::default();
    model.fail_count_tokens_with("");
    let index = world.index_with(&model);
    let _background = Background(index.spawn_embedder());

    index.embedded().await;
    index.observe_backlog().await;
    assert_eq!(world.vectors().await, BTreeMap::new());
    assert_eq!(
        gauge(&metrics, "coral.search.embed.skipped"),
        Some(0.0),
        "global tokenizer outage skips no row"
    );

    model.clear_tokenizer_faults();
    index.reconcile().await;
    index.embedded().await;
    world.assert_every_vector_current().await;
}

#[tokio::test]
async fn a_vector_an_older_coral_writes_with_its_column_list_is_kept_and_is_no_source() {
    let upstream = MockServer::start().await;
    let world = World::publish_tracer(&upstream).await;
    let ledger = world.publish_ledger().await;
    let model = FixedVectors::default();
    let index = world.index_with(&model);
    let _background = Background(index.spawn_embedder());
    world
        .index_and_embed(&index, &[&world.tracer, &ledger])
        .await;
    let list_entries = world.newest_doc_id_titled("List ledger entries").await;

    // During a rolling update, an older Coral writes other text for the
    // Tool and the vector of that text, with the column list it knows. The
    // digest of the text before stays on the vector row.
    world
        .execute(&format!(
            "UPDATE search_entities SET description = 'Words of an older Coral', \
             indexed_at_unix_nanos = indexed_at_unix_nanos + 1 WHERE doc_id = '{list_entries}'"
        ))
        .await;
    world
        .write_as_an_older_coral(
            &list_entries,
            &FixedVectors::vector("Words of an older Coral"),
        )
        .await;
    world.assert_every_vector_current().await;
    let embedded = model.documents().len();

    // The new Generation's Tool has the text that stale digest names.
    world
        .publish_generation(&index, &ledger, &ledger_on_another_server(), 61)
        .await;

    assert_eq!(
        model.documents().len() - embedded,
        1,
        "the older Coral's vector is no source; the other two Tools reuse theirs"
    );
}

#[tokio::test]
async fn a_reused_vector_does_not_reach_a_row_that_changed_or_went_before_the_write() {
    // In each case one batch holds the ledger's three rows: the model holds
    // the one whose text changed, and the other two reuse a vector. Before
    // the write, one of those two changes and the other goes.
    for case in ["a copy of another row's vector", "a row's own vector"] {
        let upstream = MockServer::start().await;
        let world = World::publish_tracer(&upstream).await;
        let ledger = world.publish_ledger().await;
        {
            let index = world.index_with(&FixedVectors::default());
            let _background = Background(index.spawn_embedder());
            world
                .index_and_embed(&index, &[&world.tracer, &ledger])
                .await;
        }
        let held = Arc::new(std::sync::Barrier::new(2));
        let model = FixedVectors::default().holding_first_text_at(&held);
        let spans = SpanCapture::default();
        let _traced = tracing::subscriber::set_default(spans.subscriber());
        let index = world.index_with(&model);
        let _background = Background(index.spawn_embedder());
        if case == "a copy of another row's vector" {
            world
                .regenerate(
                    &ledger,
                    &LEDGER.replace("List ledger entries", "List every entry"),
                    61,
                )
                .await;
            index.index_active_generation(world.workspace.clone(), ledger.clone());
            index.settled().await;
        } else {
            // New words for lexical search give each row a new stamp; one
            // row gets new text too.
            world
                .execute(&format!(
                    "UPDATE search_entities SET searchable_text = 'new words', \
                     indexed_at_unix_nanos = indexed_at_unix_nanos + 1 \
                     WHERE provider_id = '{ledger}'; \
                     UPDATE search_entities SET description = 'List every entry' \
                     WHERE title = 'List ledger entries'"
                ))
                .await;
            index.reconcile().await;
        }
        meet(&held).await;
        let changed = world.newest_doc_id_titled("Record a ledger entry").await;
        let gone = world.newest_doc_id_titled("Delete a ledger entry").await;
        let gone_vector = world.vectors().await.get(&gone).cloned();

        world
            .execute(&format!(
                "UPDATE search_entities SET description = 'Changed while the model ran', \
                 indexed_at_unix_nanos = indexed_at_unix_nanos + 1 WHERE doc_id = '{changed}'; \
                 DELETE FROM search_entities WHERE doc_id = '{gone}'"
            ))
            .await;
        meet(&held).await;
        index.embedded().await;

        let documents = model.documents();
        let [changed_text] = documents
            .iter()
            .filter(|text| text.contains("Changed while the model ran"))
            .collect::<Vec<_>>()[..]
        else {
            panic!("{case}: the model embeds the changed row's new text once");
        };
        assert_eq!(
            world.embeddings().await.get(&changed),
            Some(&FixedVectors::vector(changed_text)),
            "{case}: the changed row's vector is of its new text"
        );
        assert_eq!(
            world.vectors().await.get(&changed).map(|(_, stamp)| *stamp),
            world.entity_stamps().await.get(&changed).copied(),
            "{case}: the changed row's vector is current"
        );
        assert_eq!(
            world.vectors().await.get(&gone).cloned(),
            gone_vector,
            "{case}: no write touched the vector row of the row that went"
        );
        let reused = spans
            .finished()
            .iter()
            .filter(|span| span.name == "coral.search.embed_batch")
            .map(|span| attribute(span, "coral.search.embedder.vectors_reused"))
            .collect::<Vec<_>>();
        assert!(
            !reused.is_empty() && reused.iter().all(|count| count.as_deref() == Some("0")),
            "{case}: no write reports a reused vector it did not write: {reused:?}"
        );
    }
}

#[tokio::test]
async fn each_write_exports_the_vectors_it_reused_and_those_the_model_made() {
    let upstream = MockServer::start().await;
    let world = World::publish_tracer(&upstream).await;
    let ledger = world.publish_ledger().await;
    let exported = ExportCapture::default();
    let spans = SpanCapture::exporting_to(&exported);
    let _traced = tracing::subscriber::set_default(spans.subscriber());
    let index = world.index_with(&FixedVectors::default());
    let _background = Background(index.spawn_embedder());
    world
        .index_and_embed(&index, &[&world.tracer, &ledger])
        .await;
    let before = exported.spans().len();

    world
        .publish_generation(
            &index,
            &ledger,
            &LEDGER.replace("List ledger entries", "List every entry"),
            61,
        )
        .await;

    let batches = exported
        .spans()
        .into_iter()
        .skip(before)
        .filter(|span| span.name == "coral.search.embed_batch")
        .collect::<Vec<_>>();
    let [batch] = &batches[..] else {
        panic!("one write of the new Generation: {batches:#?}");
    };
    assert_eq!(
        exported_keys(batch),
        [
            "coral.search.embedder.rows",
            "coral.search.embedder.vectors_embedded",
            "coral.search.embedder.vectors_reused",
            "coral.search.embedder.vectors_written",
            "coral.workspace.id",
        ],
        "no text and no digest leaves the host"
    );
    let count = |key: &str| attribute(batch, key);
    assert_eq!(
        [
            count("coral.search.embedder.rows"),
            count("coral.search.embedder.vectors_reused"),
            count("coral.search.embedder.vectors_embedded"),
            count("coral.search.embedder.vectors_written"),
        ],
        [3, 2, 1, 3].map(|count: u8| Some(count.to_string())),
        "rows, reused, embedded, written"
    );
}

#[tokio::test]
async fn the_same_text_in_another_workspace_runs_the_model() {
    let upstream = MockServer::start().await;
    let world = World::publish_tracer(&upstream).await;
    let ledger = world.publish_ledger().await;
    let other = world.modules.create_workspace(&world.user).await;
    let model = FixedVectors::default();
    let index = world.index_with(&model);
    let _background = Background(index.spawn_embedder());
    world
        .index_and_embed(&index, &[&world.tracer, &ledger])
        .await;
    let embedded = model.documents();

    let other_ledger = world
        .modules
        .publish_openapi(&world.user, &other, LEDGER, "ledger", 50)
        .await;
    index.index_active_generation(other.clone(), other_ledger);
    index.settled().await;
    index.embedded().await;

    let added = model.documents().split_off(embedded.len());
    assert_eq!(
        added.len(),
        3,
        "the model ran for each of the ledger's Tools"
    );
    assert!(
        added.iter().all(|text| embedded.contains(text)),
        "each text has a vector in the first Workspace: {added:?}"
    );
    assert_eq!(world.vectors_in(&other).await.len(), 3);
}

#[tokio::test]
async fn two_embedders_on_the_same_rows_write_each_vector_once() {
    let upstream = MockServer::start().await;
    let world = World::publish_tracer(&upstream).await;
    let ledger = world.publish_ledger().await;
    world.index_without_vectors(&[&world.tracer, &ledger]).await;
    let spans = SpanCapture::default();
    let _traced = tracing::subscriber::set_default(spans.subscriber());
    // Each model waits at its first text until the other reaches its own,
    // so both Embedders read the same stale rows before either writes.
    let both_embedding = Arc::new(std::sync::Barrier::new(2));
    let first = FixedVectors::default().waiting_once_at(&both_embedding);
    let second = FixedVectors::default().waiting_once_at(&both_embedding);
    let indexes = [world.index_with(&first), world.index_with(&second)];
    let _background = indexes
        .iter()
        .map(|index| Background(index.spawn_reconcile_task()))
        .collect::<Vec<_>>();

    for index in &indexes {
        index.embedded().await;
    }

    world.assert_every_vector_current().await;
    assert!(
        !first.documents().is_empty() && !second.documents().is_empty(),
        "both Embedders embedded"
    );
    let written = spans
        .finished()
        .iter()
        .filter(|span| span.name == "coral.search.embed_batch")
        .filter_map(|span| attribute(span, "coral.search.embedder.vectors_written"))
        .map(|written| written.parse::<usize>().unwrap())
        .sum::<usize>();
    assert_eq!(written, world.entity_stamps().await.len());
}

#[tokio::test]
async fn a_reconcile_pass_removes_the_vectors_of_a_deleted_provider_and_keeps_the_rest() {
    let upstream = MockServer::start().await;
    let world = World::publish_tracer(&upstream).await;
    let ledger = world.publish_ledger().await;
    let model = FixedVectors::default();
    let index = world.index_with(&model);
    let _background = Background(index.spawn_embedder());
    world
        .index_and_embed(&index, &[&world.tracer, &ledger])
        .await;
    let ledger_vectors = world.vectors_of(&ledger).await;
    assert!(!ledger_vectors.is_empty(), "the ledger has vectors");
    let mut tracer_vectors = world.vectors().await;
    tracer_vectors.retain(|doc_id, _| !ledger_vectors.contains(doc_id));

    world
        .modules
        .providers
        .delete_provider(
            &change(world.user.clone(), 80, '9'),
            &world.workspace,
            &ledger,
            &IfMatch::any(),
        )
        .await
        .expect("delete the ledger")
        .skip_search();
    index.reconcile().await;

    assert_eq!(world.vectors().await, tracer_vectors);
    assert_eq!(
        world.unkeyed_vectors().await,
        0,
        "the ledger's vectors are gone"
    );
}

#[tokio::test]
async fn a_batch_that_fails_with_the_model_or_the_database_down_skips_nothing_and_the_next_pass_embeds_it()
 {
    // With four cores, four batches fail at once.
    for (down, cores) in [
        ("the model", 1),
        ("the database", 1),
        ("the model", 4),
        ("the database", 4),
    ] {
        let upstream = MockServer::start().await;
        let world = World::publish_tracer(&upstream).await;
        let ledger = world.publish_ledger().await;
        let many = world.publish_many(4 * BATCH_ROWS).await;
        let model = FixedVectors::default();
        if down == "the model" {
            model.fail_texts_with("");
        } else {
            world
                .refuse_vector_writes(Some(VectorWriteGuard::AllWrites))
                .await;
        }
        let index = world.index_with_cores(&model, cores);
        let _background = Background(index.spawn_embedder());
        for provider in [&world.tracer, &ledger, &many] {
            index.index_active_generation(world.workspace.clone(), provider.clone());
        }
        index.settled().await;
        index.embedded().await;
        assert_eq!(
            world.vectors().await,
            BTreeMap::new(),
            "{down} is down, {cores} cores"
        );

        model.fail_texts_with_nothing();
        world.refuse_vector_writes(None).await;
        index.reconcile().await;
        index.embedded().await;

        world.assert_every_vector_current().await;
    }
}

#[tokio::test]
async fn a_row_that_always_fails_is_skipped_until_its_row_changes_and_holds_back_no_other_row() {
    let upstream = MockServer::start().await;
    let world = World::publish_tracer(&upstream).await;
    // More Tools than one batch holds; the first in document order fails.
    let many = world.publish_many(40).await;
    let model = FixedVectors::default();
    model.fail_texts_with(BROKEN);
    let index = world.index_with(&model);
    let _background = Background(index.spawn_embedder());
    index.index_active_generation(world.workspace.clone(), many.clone());
    index.index_active_generation(world.workspace.clone(), world.tracer.clone());
    index.settled().await;
    index.embedded().await;
    let broken = world.broken_doc_id().await;
    let mut vectors = world.vectors().await;
    assert_eq!(
        vectors.remove(&broken),
        None,
        "the broken row has no vector"
    );
    assert_eq!(vectors.len(), world.entity_stamps().await.len() - 1);

    // The model would embed it now, but the row did not change.
    model.fail_texts_with_nothing();
    let tried = model.documents_with(BROKEN);
    index.reconcile().await;
    index.embedded().await;
    assert_eq!(
        model.documents_with(BROKEN),
        tried,
        "a skipped row is not tried"
    );
    assert!(!world.vectors().await.contains_key(&broken));

    world.rename(&many, "Many More").await;
    index.index_active_generation(world.workspace.clone(), many.clone());
    index.settled().await;
    index.embedded().await;
    world.assert_every_vector_current().await;
}

/// Four batches, one for each core: each core's first text waits until the
/// other three are in the model too. With fewer texts at once, the first
/// ones wait forever, the drain never ends, and the test runner ends the
/// test. No timer of the test's own races the database writes.
#[tokio::test]
async fn four_cores_embed_four_texts_at_once_and_each_search_entity_once() {
    let upstream = MockServer::start().await;
    let world = World::publish_tracer(&upstream).await;
    let many = world.publish_many(4 * BATCH_ROWS).await;
    world.index_without_vectors(&[&many]).await;
    let four_texts = Arc::new(std::sync::Barrier::new(4));
    let model = FixedVectors::default().meeting_at(&four_texts, 4);
    let index = world.index_with_cores(&model, 4);
    let _background = Background(index.spawn_embedder());

    index.embedded().await;

    world.assert_every_vector_current().await;
    let documents = model.documents();
    assert_eq!(
        documents.len(),
        world.entity_stamps().await.len(),
        "the model got as many texts as there are Search Entities"
    );
    assert_eq!(
        documents.iter().collect::<BTreeSet<_>>().len(),
        documents.len(),
        "the model got each text once"
    );
}

#[tokio::test]
async fn four_cores_write_the_vectors_one_core_writes() {
    let upstream = MockServer::start().await;
    let world = World::publish_tracer(&upstream).await;
    let many = world.publish_many(4 * BATCH_ROWS).await;
    world.index_without_vectors(&[&world.tracer, &many]).await;
    let mut written = Vec::new();

    for cores in [1, 4] {
        let index = world.index_with_cores(&FixedVectors::default(), cores);
        let _background = Background(index.spawn_embedder());
        index.embedded().await;
        world.assert_every_vector_current().await;
        written.push(world.stored_vectors().await);
        world
            .execute("UPDATE search_entity_embeddings SET embedder_revision = 'older'")
            .await;
    }

    let [one, four] = <[_; 2]>::try_from(written).unwrap();
    assert_eq!(four, one);
}

#[tokio::test]
async fn the_backlog_goes_to_zero_once_the_embedder_drains_a_provider() {
    for cores in [1, 4] {
        assert_the_backlog_goes_to_zero_on(cores).await;
    }
}

async fn assert_the_backlog_goes_to_zero_on(cores: usize) {
    let upstream = MockServer::start().await;
    let world = World::publish_tracer(&upstream).await;
    let metrics = MetricCapture::default();
    let _measured = tracing::subscriber::set_default(metrics.subscriber());
    let (model, index) = world.index_waiting_for_model(cores);
    let _background = Background(index.spawn_reconcile_task());
    index.index_active_generation(world.workspace.clone(), world.tracer.clone());
    index.settled().await;
    index.observe_backlog().await;
    let backlog = || gauge(&metrics, "coral.search.embed.backlog");
    let entities = world.entity_stamps().await.len();
    assert!(entities > 0, "the tracer has Search Entities");
    assert_eq!(
        backlog(),
        Some(f64::from(u32::try_from(entities).unwrap())),
        "{cores} cores: each row waits for its vector while the model is pending"
    );

    model.send_replace(ModelLoad::Ready(Arc::new(FixedVectors::default())));
    index.embedded().await;
    index.observe_backlog().await;

    assert_eq!(backlog(), Some(0.0), "{cores} cores");
}

#[tokio::test]
async fn a_row_on_the_skip_list_shows_in_the_skipped_rows_and_its_batch_as_failed() {
    for cores in [1, 4] {
        assert_a_skipped_row_shows_in_the_metrics_on(cores).await;
    }
}

async fn assert_a_skipped_row_shows_in_the_metrics_on(cores: usize) {
    let upstream = MockServer::start().await;
    let world = World::publish_tracer(&upstream).await;
    let many = world.publish_many(40).await;
    let metrics = MetricCapture::default();
    let _measured = tracing::subscriber::set_default(metrics.subscriber());
    let model = FixedVectors::default();
    model.fail_texts_with(BROKEN);
    let index = world.index_with_cores(&model, cores);
    let _background = Background(index.spawn_reconcile_task());

    index.index_active_generation(world.workspace.clone(), many);
    index.settled().await;
    index.embedded().await;
    index.observe_backlog().await;

    assert_eq!(
        gauge(&metrics, "coral.search.embed.skipped"),
        Some(1.0),
        "{cores} cores"
    );
    assert_eq!(
        gauge(&metrics, "coral.search.embed.backlog"),
        Some(1.0),
        "{cores} cores"
    );
    assert_eq!(
        batch_outcomes(&metrics),
        ["failed".to_owned(), "ok".to_owned()].into(),
        "{cores} cores: the batch with the broken row failed, the rows tried alone after it were written"
    );
}

/// With four cores, the other batches end on their threads, and new threads
/// embed the rest.
#[tokio::test]
async fn a_model_panic_fails_its_batch_and_a_new_thread_embeds_the_rows() {
    for cores in [1, 4] {
        assert_a_model_panic_fails_one_batch_on(cores).await;
    }
}

async fn assert_a_model_panic_fails_one_batch_on(cores: usize) {
    let upstream = MockServer::start().await;
    let world = World::publish_tracer(&upstream).await;
    let many = world.publish_many(4 * BATCH_ROWS).await;
    let metrics = MetricCapture::default();
    let spans = SpanCapture::default();
    let _measured = tracing::subscriber::set_default(
        tracing_subscriber::Registry::default()
            .with(metrics.layer())
            .with(spans.layer()),
    );
    let index = world.index_with_cores(&FixedVectors::default().panicking_once(), cores);
    let _background = Background(index.spawn_reconcile_task());

    world.index_and_embed(&index, &[&world.tracer, &many]).await;

    assert_eq!(
        batch_outcomes(&metrics),
        ["failed".to_owned(), "ok".to_owned()].into(),
        "{cores} cores: the batch the model panicked in failed, the other batches were written"
    );
    let failed = metrics
        .named("coral.search.embed.batch.duration")
        .into_iter()
        .filter(|point| point.attributes.get("outcome").map(String::as_str) == Some("failed"))
        .map(|point| point.count)
        .sum::<u64>();
    assert_eq!(
        failed, 1,
        "{cores} cores: one batch failed, the one the model panicked in"
    );
    let failures = spans
        .finished()
        .iter()
        .filter(|span| span.name == "coral.search.embed_batch")
        .filter_map(|span| {
            attribute(span, "error.type").map(|failure| {
                (
                    failure,
                    attribute(span, "coral.search.embedder.vectors_embedded"),
                )
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(
        failures,
        [("thread_gone".to_owned(), None)],
        "{cores} cores: the batch the model panicked in reports no vector the model made"
    );
}

/// The outcomes of the Embedder's batches.
fn batch_outcomes(metrics: &MetricCapture) -> std::collections::BTreeSet<String> {
    metrics
        .named("coral.search.embed.batch.duration")
        .into_iter()
        .filter_map(|point| point.attributes.get("outcome").cloned())
        .collect()
}

/// The last value of the gauge `name`, when one was observed.
fn gauge(metrics: &MetricCapture, name: &str) -> Option<f64> {
    metrics.values(name).last().copied()
}

#[tokio::test]
async fn a_failing_row_alone_in_its_batch_is_skipped_and_holds_back_no_other_workspace() {
    let upstream = MockServer::start().await;
    let world = World::publish_tracer(&upstream).await;
    let other = world.modules.create_workspace(&world.user).await;
    let ledger = world
        .modules
        .publish_openapi(&world.user, &other, LEDGER, "ledger", 50)
        .await;
    let model = FixedVectors::default();
    model.fail_texts_with("Get one weather forecast");
    let index = world.index_with(&model);
    let _background = Background(index.spawn_embedder());
    // The tracer's row is older, so its batch, of one row, comes first.
    index.index_active_generation(world.workspace.clone(), world.tracer.clone());
    index.settled().await;
    index.index_active_generation(other.clone(), ledger);
    index.settled().await;
    index.embedded().await;
    assert_eq!(world.vectors().await, BTreeMap::new());
    assert_eq!(world.vectors_in(&other).await.len(), 3, "the ledger's rows");

    model.fail_texts_with_nothing();
    index.reconcile().await;
    index.embedded().await;

    assert_eq!(
        world.vectors().await,
        BTreeMap::new(),
        "the row stays skipped"
    );
}

#[tokio::test]
async fn an_index_write_does_not_wait_for_the_embedder() {
    let upstream = MockServer::start().await;
    let world = World::publish_tracer(&upstream).await;
    let ledger = world.publish_ledger().await;
    let held = Arc::new(std::sync::Barrier::new(2));
    let model = FixedVectors::default().holding_first_text_at(&held);
    let index = world.index_with(&model);
    let _background = Background(index.spawn_reconcile_task());
    index.index_active_generation(world.workspace.clone(), world.tracer.clone());
    index.settled().await;
    meet(&held).await;

    // The Embedder holds its first text while the ledger is published,
    // renamed and indexed.
    world.rename(&ledger, "Day Book").await;
    index.index_active_generation(world.workspace.clone(), ledger.clone());
    tokio::time::timeout(std::time::Duration::from_secs(30), index.settled())
        .await
        .expect("the index write finishes while the Embedder holds its text");
    assert!(
        world.vectors().await.is_empty(),
        "the Embedder still holds its first text"
    );

    meet(&held).await;
    index.embedded().await;
    world.assert_every_vector_current().await;
}

/// Waits at `barrier` on a blocking thread, beside the Embedder's.
async fn meet(barrier: &Arc<std::sync::Barrier>) {
    let barrier = barrier.clone();
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        tokio::task::spawn_blocking(move || {
            barrier.wait();
        }),
    )
    .await
    .expect("the Embedder reaches the barrier")
    .unwrap();
}

/// The summary of the Tool of [`many_tools`] that comes first in document
/// order.
const BROKEN: &str = "Broken tool";

/// An OpenAPI document with `count` Tools, `op00` first.
fn many_tools(count: usize) -> String {
    let paths = (0..count)
        .map(|tool| {
            let summary = if tool == 0 {
                BROKEN.to_owned()
            } else {
                format!("Tool number {tool}")
            };
            format!(
                r#""/items{tool}": {{ "get": {{ "operationId": "op{tool:02}", "summary": "{summary}", "responses": {{ "200": {{ "description": "OK" }} }} }} }}"#
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        r#"{{ "openapi": "3.1.0", "info": {{ "title": "Many", "version": "1.0.0" }}, "servers": [{{ "url": "https://many.example" }}], "paths": {{ {paths} }} }}"#
    )
}

#[derive(Clone, Copy)]
enum Staleness {
    None,
    MissingVector,
    OtherRevision,
    ChangedRows,
}

fn long_provider_description() -> String {
    let prose = (0..520)
        .map(|i| format!("p{i:03}"))
        .collect::<Vec<_>>()
        .join(" ");
    format!(
        "Read the [commit guide](https://docs.example.test/commits) or https://api.example.test/status.\n\n\
         ```bash\ncurl -s https://api.example.test/repos/o/r/commits\n```\n\n\
         | Code | Reason |\n| --- | --- |\n| 200 | OK |\n\n\
         **Signature verification object**\n\
         Stripped appendix marker zephyrappendixword for lexical search.\n\n\
         ## Commit Details\n\
         {prose}"
    )
}

fn long_responses_operation(long_description: &str) -> serde_json::Value {
    serde_json::json!({
        "post": {
            "operationId": "longWithResponses",
            "summary": "Long responses tool",
            "description": long_description,
            "requestBody": {
                "required": true,
                "content": {
                    "application/json": {
                        "schema": {
                            "type": "object",
                            "additionalProperties": false,
                            "properties": {
                                "repoName": { "type": "string" },
                                "branchRef": { "type": "string" }
                            }
                        }
                    }
                }
            },
            "responses": {
                "200": {
                    "description": "OK",
                    "content": {
                        "application/json": {
                            "schema": {
                                "type": "object",
                                "additionalProperties": false,
                                "properties": {
                                    "aDeep": {
                                        "type": "object",
                                        "additionalProperties": false,
                                        "properties": { "nestedLeaf": { "type": "string" } }
                                    },
                                    "zShallow": { "type": "integer" },
                                    "content": { "type": "string" }
                                }
                            }
                        }
                    }
                },
                "400": {
                    "description": "Bad Request",
                    "content": {
                        "application/json": {
                            "schema": {
                                "type": "object",
                                "additionalProperties": false,
                                "properties": {
                                    "errorCode": { "type": "string" },
                                    "documentationUrl": { "type": "string" }
                                }
                            }
                        }
                    }
                }
            }
        }
    })
}

fn long_provider_openapi(long_description: &str) -> String {
    let many_inputs = (0..105)
        .map(|i| (format!("in{i:03}"), serde_json::json!({ "type": "string" })))
        .collect::<serde_json::Map<_, _>>();
    let long_inputs_desc = (0..550)
        .map(|i| format!("q{i:03}"))
        .collect::<Vec<_>>()
        .join(" ");
    serde_json::json!({
        "openapi": "3.1.0",
        "info": { "title": "Docs", "version": "1.0.0" },
        "servers": [{ "url": "https://docs.example.test" }],
        "paths": {
            "/short": {
                "get": {
                    "operationId": "shortOp",
                    "summary": "Short op",
                    "description": "Short operation under the token limit.",
                    "responses": { "200": { "description": "OK" } }
                }
            },
            "/long-responses": long_responses_operation(long_description),
            "/long-inputs": {
                "post": {
                    "operationId": "longInputsOnly",
                    "summary": "Long inputs tool",
                    "description": long_inputs_desc,
                    "requestBody": {
                        "required": true,
                        "content": {
                            "application/json": {
                                "schema": {
                                    "type": "object",
                                    "additionalProperties": false,
                                    "properties": many_inputs
                                }
                            }
                        }
                    },
                    "responses": {
                        "200": {
                            "description": "OK",
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "type": "object",
                                        "additionalProperties": false,
                                        "properties": { "outputOnlyField": { "type": "string" } }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    })
    .to_string()
}

/// [`LEDGER`] on another server: a new Generation whose Tool texts, which
/// name no server, stay the same.
fn ledger_on_another_server() -> String {
    LEDGER.replace("https://ledger.example", "https://books.example")
}

/// A Provider with three Tools, one with parameters.
const LEDGER: &str = r#"{
  "openapi": "3.1.0",
  "info": { "title": "Ledger", "version": "1.0.0" },
  "servers": [{ "url": "https://ledger.example" }],
  "paths": {
    "/entries": {
      "get": {
        "operationId": "listEntries",
        "summary": "List ledger entries",
        "responses": { "200": { "description": "OK" } }
      },
      "post": {
        "operationId": "createEntry",
        "summary": "Record a ledger entry",
        "requestBody": {
          "content": {
            "application/json": {
              "schema": {
                "type": "object",
                "properties": {
                  "amountCents": { "type": "integer" },
                  "memo": { "type": "string" }
                }
              }
            }
          }
        },
        "responses": { "200": { "description": "OK" } }
      }
    },
    "/entries/{entryId}": {
      "delete": {
        "operationId": "deleteEntry",
        "summary": "Delete a ledger entry",
        "parameters": [
          { "name": "entryId", "in": "path", "required": true, "schema": { "type": "string" } }
        ],
        "responses": { "200": { "description": "OK" } }
      }
    }
  }
}"#;

/// A barrier that the first texts wait at.
struct Meeting {
    barrier: Arc<std::sync::Barrier>,
    /// How many more texts wait at it.
    texts: usize,
    /// How many times each of them waits.
    times: usize,
}

/// A model that gives each text a fixed vector and records each text it
/// embeds.
#[derive(Clone, Default)]
struct FixedVectors {
    documents: Arc<Mutex<Vec<String>>>,
    /// A barrier the first texts wait at.
    meeting: Arc<Mutex<Option<Meeting>>>,
    /// Texts that hold this fail in `embed_document`; `None` fails none.
    failing: Arc<Mutex<Option<String>>>,
    /// Texts that hold this fail in `count_tokens`; `None` fails none.
    failing_count_tokens: Arc<Mutex<Option<String>>>,
    /// Texts that hold this fail in `slice_content_tokens`; `None` fails none.
    failing_slice_tokens: Arc<Mutex<Option<String>>>,
    /// The next text panics, which ends the Embedder thread that embeds it.
    panic_next: Arc<AtomicBool>,
    /// Salt mixed into generated vectors so a test can tell stored vectors
    /// apart from freshly embedded ones.
    salt: u64,
}

impl FixedVectors {
    /// A model whose generated vectors differ from [`Self::default`].
    fn with_salt(salt: u64) -> Self {
        Self {
            salt,
            ..Self::default()
        }
    }
    /// This model waits at `barrier` once, before its first text.
    fn waiting_once_at(self, barrier: &Arc<std::sync::Barrier>) -> Self {
        self.meeting_at_times(barrier, 1, 1)
    }

    /// Each of this model's first `texts` texts waits at `barrier` once.
    fn meeting_at(self, barrier: &Arc<std::sync::Barrier>, texts: usize) -> Self {
        self.meeting_at_times(barrier, texts, 1)
    }

    /// This model meets the test at `barrier` when its first text starts,
    /// and again before it embeds that text.
    fn holding_first_text_at(self, barrier: &Arc<std::sync::Barrier>) -> Self {
        self.meeting_at_times(barrier, 1, 2)
    }

    fn meeting_at_times(
        self,
        barrier: &Arc<std::sync::Barrier>,
        texts: usize,
        times: usize,
    ) -> Self {
        *self.meeting.lock().unwrap() = Some(Meeting {
            barrier: barrier.clone(),
            texts,
            times,
        });
        self
    }

    /// This model panics on its first text, once.
    fn panicking_once(self) -> Self {
        self.panic_next.store(true, Ordering::SeqCst);
        self
    }

    /// Fails each later text that holds `part`; an empty `part` fails
    /// every text.
    fn fail_texts_with(&self, part: &str) {
        *self.failing.lock().unwrap() = Some(part.to_owned());
    }

    fn fail_texts_with_nothing(&self) {
        *self.failing.lock().unwrap() = None;
    }

    fn fail_count_tokens_with(&self, part: &str) {
        *self.failing_count_tokens.lock().unwrap() = Some(part.to_owned());
    }

    fn fail_slice_tokens_with(&self, part: &str) {
        *self.failing_slice_tokens.lock().unwrap() = Some(part.to_owned());
    }

    fn clear_tokenizer_faults(&self) {
        *self.failing_count_tokens.lock().unwrap() = None;
        *self.failing_slice_tokens.lock().unwrap() = None;
    }

    /// The texts embedded or tried that hold `part`.
    fn documents_with(&self, part: &str) -> usize {
        self.documents()
            .iter()
            .filter(|text| text.contains(part))
            .count()
    }

    fn documents(&self) -> Vec<String> {
        self.documents.lock().unwrap().clone()
    }

    /// A vector of two slots that a hash of the whole text picks, so two
    /// texts of a test rarely share one. Both values are exact in `halfvec`.
    fn vector(text: &str) -> Vec<f32> {
        Self::vector_with_salt(text, 0)
    }

    fn vector_with_salt(text: &str, salt: u64) -> Vec<f32> {
        let mut vector = vec![0.0; MANIFEST.dimension];
        let hash = text
            .bytes()
            .fold(0xcbf2_9ce4_8422_2325_u64 ^ salt, |hash, byte| {
                (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
            });
        let dimension = u64::try_from(MANIFEST.dimension).unwrap();
        for (bits, value) in [(hash, 1.0), (hash >> 32, 0.5)] {
            let slot = usize::try_from(bits % dimension).unwrap();
            if let Some(slot) = vector.get_mut(slot) {
                *slot += value;
            }
        }
        vector
    }
}

impl Embed for FixedVectors {
    fn embed_query(&self, text: &str) -> Result<Vec<f32>, EmbedError> {
        Ok(Self::vector_with_salt(text, self.salt))
    }

    #[expect(
        clippy::panic_in_result_fn,
        reason = "the model panics on purpose, to end an Embedder thread"
    )]
    fn embed_document(&self, text: &str) -> Result<Vec<f32>, EmbedError> {
        assert!(
            !self.panic_next.swap(false, Ordering::SeqCst),
            "injected model panic"
        );
        let wait = lock(&self.meeting)
            .as_mut()
            .filter(|meeting| meeting.texts > 0)
            .map(|meeting| {
                meeting.texts -= 1;
                (meeting.barrier.clone(), meeting.times)
            });
        if let Some((barrier, times)) = wait {
            for _ in 0..times {
                barrier.wait();
            }
        }
        lock(&self.documents).push(text.to_owned());
        let failing = lock(&self.failing).clone();
        if failing.is_some_and(|part| text.contains(&part)) {
            return Err(EmbedError::Output("injected embedding fault".to_owned()));
        }
        Ok(Self::vector_with_salt(text, self.salt))
    }

    fn count_tokens(&self, text: &str, add_special_tokens: bool) -> Result<usize, EmbedError> {
        let failing = lock(&self.failing_count_tokens).clone();
        if failing.is_some_and(|part| text.contains(&part)) {
            return Err(EmbedError::Output("injected count_tokens fault".to_owned()));
        }
        Ok(text.split_whitespace().count() + if add_special_tokens { 2 } else { 0 })
    }

    fn slice_content_tokens<'a>(
        &self,
        text: &'a str,
        max_tokens: usize,
    ) -> Result<&'a str, EmbedError> {
        let failing = lock(&self.failing_slice_tokens).clone();
        if failing.is_some_and(|part| text.contains(&part)) {
            return Err(EmbedError::Output(
                "injected slice_content_tokens fault".to_owned(),
            ));
        }
        DefaultSlicer.slice_content_tokens(text, max_tokens)
    }
}

/// Delegates to `Embed`'s default whitespace-word token slicer.
struct DefaultSlicer;

impl Embed for DefaultSlicer {
    fn embed_query(&self, _text: &str) -> Result<Vec<f32>, EmbedError> {
        Ok(Vec::new())
    }

    fn embed_document(&self, _text: &str) -> Result<Vec<f32>, EmbedError> {
        Ok(Vec::new())
    }
}

/// `count` as a count of cores, which is never zero.
fn nonzero(count: usize) -> NonZeroUsize {
    NonZeroUsize::new(count).expect("an Embedder has at least one core")
}

/// Locks `mutex`, poisoned or not: a test's assertion fails first.
fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Aborts the background task when the test ends.
struct Background(tokio::task::JoinHandle<()>);

impl Drop for Background {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Which vector-table writes a test trigger rejects.
#[derive(Clone, Copy)]
enum VectorWriteGuard {
    /// Reject every insert and update (simulates a database write fault).
    AllWrites,
    /// Reject inserts and Postgres `embedding` updates while allowing in-place
    /// revision/stamp updates.
    RewritesOnly,
}

struct World {
    modules: TestModules,
    workspace: WorkspaceId,
    tracer: coral_provider::ProviderId,
    user: AuthenticatedUser,
}

impl World {
    async fn publish_tracer(upstream: &MockServer) -> Self {
        let modules = TestModules::new().await;
        let user = organization_user(modules.search.database.clone(), USER).await;
        let workspace = modules.create_workspace(&user).await;
        let tracer = modules
            .publish_tracer(&user, &workspace, &upstream.uri())
            .await
            .provider_id;
        modules.prepare_vectors().await;
        Self {
            modules,
            workspace,
            tracer,
            user,
        }
    }

    /// Publishes [`many_tools`] with `count` Tools.
    async fn publish_many(&self, count: usize) -> coral_provider::ProviderId {
        self.modules
            .publish_openapi(&self.user, &self.workspace, &many_tools(count), "many", 60)
            .await
    }

    /// Publishes [`LEDGER`].
    async fn publish_ledger(&self) -> coral_provider::ProviderId {
        self.modules
            .publish_openapi(&self.user, &self.workspace, LEDGER, "ledger", 50)
            .await
    }

    /// Indexes each of `providers` with an index whose vector side is off.
    async fn index_without_vectors(&self, providers: &[&coral_provider::ProviderId]) {
        let index = SearchIndex::new(self.modules.search.database.clone(), RECONCILE_INTERVAL);
        for provider in providers {
            index.index_active_generation(self.workspace.clone(), (*provider).clone());
        }
        index.settled().await;
    }

    /// Indexes each of `providers`, then waits for the index and the
    /// Embedder.
    async fn index_and_embed(
        &self,
        index: &SearchIndex,
        providers: &[&coral_provider::ProviderId],
    ) {
        for provider in providers {
            index.index_active_generation(self.workspace.clone(), (*provider).clone());
        }
        index.settled().await;
        index.embedded().await;
        self.assert_every_vector_current().await;
    }

    /// Makes the Embedder find `provider`'s rows stale as `staleness` says.
    async fn make_stale(
        &self,
        index: &SearchIndex,
        provider: &coral_provider::ProviderId,
        staleness: Staleness,
    ) {
        let one_vector = format!(
            "WHERE doc_id = (SELECT min(doc_id) FROM search_entities \
             WHERE workspace_id = '{}' AND provider_id = '{provider}')",
            self.workspace
        );
        match staleness {
            Staleness::None => {}
            Staleness::MissingVector => {
                self.execute(&format!(
                    "DELETE FROM search_entity_embeddings {one_vector}"
                ))
                .await;
            }
            Staleness::OtherRevision => {
                self.execute(&format!(
                    "UPDATE search_entity_embeddings SET embedder_revision = 'older' {one_vector}"
                ))
                .await;
            }
            Staleness::ChangedRows => {
                self.rename(provider, "Day Book").await;
                index.index_active_generation(self.workspace.clone(), provider.clone());
                index.settled().await;
            }
        }
    }

    /// The document ids of the vectors of `provider`'s Tools.
    async fn vectors_of(&self, provider: &coral_provider::ProviderId) -> Vec<String> {
        let rows: Vec<(String,)> = self
            .modules
            .search
            .database
            .fetch_all(
                Query::select()
                    .column(Alias::new("doc_id"))
                    .from(Alias::new("search_entity_embeddings"))
                    .and_where(Expr::col(Alias::new("workspace_id")).eq(self.workspace.to_string()))
                    .and_where(
                        Expr::col(Alias::new("doc_id")).in_subquery(
                            Query::select()
                                .column(Alias::new("doc_id"))
                                .from(Alias::new("search_entities"))
                                .and_where(
                                    Expr::col(Alias::new("workspace_id"))
                                        .eq(self.workspace.to_string()),
                                )
                                .and_where(
                                    Expr::col(Alias::new("provider_id")).eq(provider.to_string()),
                                )
                                .to_owned(),
                        ),
                    )
                    .to_owned(),
            )
            .await
            .expect("read the vectors of a Provider");
        rows.into_iter().map(|(doc_id,)| doc_id).collect()
    }

    /// Publishes `document` as `provider`'s new Generation at `at`, indexes
    /// it, and waits for the Embedder.
    async fn publish_generation(
        &self,
        index: &SearchIndex,
        provider: &coral_provider::ProviderId,
        document: &str,
        at: i64,
    ) {
        self.regenerate(provider, document, at).await;
        index.index_active_generation(self.workspace.clone(), provider.clone());
        index.settled().await;
        index.embedded().await;
    }

    /// Publishes `document` as `provider`'s new Generation, at `at`.
    async fn regenerate(&self, provider: &coral_provider::ProviderId, document: &str, at: i64) {
        self.modules
            .regenerate_workspace_provider(
                &change(self.user.clone(), at, '6'),
                &self.workspace,
                provider,
                &serde_json::from_str(document).expect("an OpenAPI document"),
            )
            .await;
    }

    /// The vector of each of `provider`'s Tools, with the Generation of its
    /// row, by Tool Key.
    async fn tool_embeddings(
        &self,
        provider: &coral_provider::ProviderId,
    ) -> BTreeMap<String, (String, Vec<f32>)> {
        let tools = self.vectors_of(provider).await;
        self.embeddings()
            .await
            .into_iter()
            .filter(|(doc_id, _)| tools.contains(doc_id))
            .map(|(doc_id, vector)| {
                let (generation, tool) = doc_id
                    .split_once(':')
                    .expect("a Provider Tool's document id");
                (tool.to_owned(), (generation.to_owned(), vector))
            })
            .collect()
    }

    /// Renames `provider` to `display_name` in the catalog.
    async fn rename(&self, provider: &coral_provider::ProviderId, display_name: &str) {
        self.modules
            .providers
            .rename_provider(
                &change(self.user.clone(), 70, '7'),
                &self.workspace,
                provider,
                &IfMatch::any(),
                coral_provider::ProviderDisplayName::parse(display_name).unwrap(),
            )
            .await
            .unwrap()
            .skip_search();
    }

    /// The document id of the [`BROKEN`] Tool.
    async fn broken_doc_id(&self) -> String {
        let rows: Vec<(String,)> = self
            .modules
            .search
            .database
            .fetch_all(
                Query::select()
                    .column(Alias::new("doc_id"))
                    .from(Alias::new("search_entities"))
                    .and_where(Expr::col(Alias::new("workspace_id")).eq(self.workspace.to_string()))
                    .and_where(Expr::col(Alias::new("title")).eq(BROKEN))
                    .to_owned(),
            )
            .await
            .expect("read the broken row");
        let [(doc_id,)] = rows.as_slice() else {
            panic!("one broken row: {rows:?}");
        };
        doc_id.clone()
    }

    /// Reads the raw stored `description` of `doc_id` from `search_entities`.
    async fn entity_description(&self, doc_id: &str) -> String {
        let rows: Vec<(String,)> = self
            .modules
            .search
            .database
            .fetch_all(
                Query::select()
                    .column(Alias::new("description"))
                    .from(Alias::new("search_entities"))
                    .and_where(Expr::col(Alias::new("workspace_id")).eq(self.workspace.to_string()))
                    .and_where(Expr::col(Alias::new("doc_id")).eq(doc_id))
                    .to_owned(),
            )
            .await
            .expect("read entity description");
        let [(description,)] = rows.as_slice() else {
            panic!("one description row for {doc_id}: {rows:?}");
        };
        description.clone()
    }

    /// Reads the stored `field_names` (`F0`) of `doc_id` from `search_entities`.
    async fn entity_field_names(&self, doc_id: &str) -> String {
        let rows: Vec<(String,)> = self
            .modules
            .search
            .database
            .fetch_all(
                Query::select()
                    .column(Alias::new("field_names"))
                    .from(Alias::new("search_entities"))
                    .and_where(Expr::col(Alias::new("workspace_id")).eq(self.workspace.to_string()))
                    .and_where(Expr::col(Alias::new("doc_id")).eq(doc_id))
                    .to_owned(),
            )
            .await
            .expect("read entity field_names");
        let [(field_names,)] = rows.as_slice() else {
            panic!("one field_names row for {doc_id}: {rows:?}");
        };
        field_names.clone()
    }

    /// Rewrites every stored vector in the Workspace to `prior_revision` with
    /// the SHA-256 of each Search Entity's baseline `C0` index text, simulating
    /// a Workspace embedded under `prior_revision` before upgrade.
    async fn seed_prior_revision_with_c0_digests(&self, prior_revision: &str) {
        let rows: Vec<(String, String, String, String, String, String, String)> = self
            .read(
                match self.modules.search.database.system() {
                    coral_db::DatabaseSystem::Postgres => {
                        "SELECT doc_id, kind, qualified_name, title, description, provider_name, field_names \
                         FROM search_entities WHERE workspace_id = $1"
                    }
                    coral_db::DatabaseSystem::Sqlite => {
                        "SELECT doc_id, kind, qualified_name, title, description, provider_name, field_names \
                         FROM search_entities WHERE workspace_id = ?1"
                    }
                },
                vec![self.workspace.to_string().into()],
            )
            .await;
        let sql = match self.modules.search.database.system() {
            coral_db::DatabaseSystem::Postgres => {
                "UPDATE search_entity_embeddings \
                 SET embedder_revision = $1, \
                     text_sha256 = $2, \
                     text_sha256_source_indexed_at_unix_nanos = source_indexed_at_unix_nanos \
                 WHERE workspace_id = $3 AND doc_id = $4"
            }
            coral_db::DatabaseSystem::Sqlite => {
                "UPDATE search_entity_embeddings \
                 SET embedder_revision = ?1, \
                     text_sha256 = ?2, \
                     text_sha256_source_indexed_at_unix_nanos = source_indexed_at_unix_nanos \
                 WHERE workspace_id = ?3 AND doc_id = ?4"
            }
        };
        let mut transaction = self
            .modules
            .search
            .database
            .begin()
            .await
            .expect("begin prior revision seed");
        for (doc_id, kind, qualified_name, title, description, provider_name, field_names) in rows {
            let kind = match kind.as_str() {
                "provider_tool" => crate::types::EntityKind::ProviderTool,
                "private_tool" => crate::types::EntityKind::PrivateTool,
                "shared_tool" => crate::types::EntityKind::SharedTool,
                other => panic!("unexpected search entity kind {other:?}"),
            };
            let c0_text = crate::index_text::index_text(&crate::index_text::IndexTextSource {
                kind,
                qualified_name: &qualified_name,
                title: &title,
                description: &description,
                provider_name: &provider_name,
                field_names: &field_names,
            });
            let digest = Sha256::digest(c0_text.as_bytes()).to_vec();
            transaction
                .execute_sql(
                    sql,
                    sea_query::Values(vec![
                        prior_revision.into(),
                        digest.into(),
                        self.workspace.to_string().into(),
                        doc_id.into(),
                    ]),
                )
                .await
                .expect("update vector row to prior revision");
        }
        transaction
            .commit()
            .await
            .expect("commit prior revision seed");
    }

    /// Reads the document id of the Workspace's newest row titled `title`.
    async fn newest_doc_id_titled(&self, title: &str) -> String {
        let rows: Vec<(String,)> = self
            .modules
            .search
            .database
            .fetch_all(
                Query::select()
                    .column(Alias::new("doc_id"))
                    .from(Alias::new("search_entities"))
                    .and_where(Expr::col(Alias::new("workspace_id")).eq(self.workspace.to_string()))
                    .and_where(Expr::col(Alias::new("title")).eq(title))
                    .order_by(Alias::new("indexed_at_unix_nanos"), sea_query::Order::Desc)
                    .to_owned(),
            )
            .await
            .expect("read the rows by title");
        rows.into_iter()
            .next()
            .map_or_else(|| panic!("a row titled {title:?}"), |(doc_id,)| doc_id)
    }

    /// Writes `vector` for the row of `doc_id` as a Coral older than vector
    /// reuse writes it: its statements, with the columns it knows.
    async fn write_as_an_older_coral(&self, doc_id: &str, vector: &[f32]) {
        let workspace = &self.workspace;
        let revision = MANIFEST.embedder_revision();
        let vector = crate::storage::vector_literal(vector);
        let sql = match self.modules.search.database.system() {
            coral_db::DatabaseSystem::Postgres => format!(
                "INSERT INTO search_entity_embeddings (\
                    workspace_id, doc_id, kind, provider_id, provider_generation_id, tool_key, \
                    embedder_revision, source_indexed_at_unix_nanos, embedding) \
                 SELECT s.workspace_id, s.doc_id, s.kind, s.provider_id, \
                    s.provider_generation_id, s.tool_key, '{revision}', \
                    s.indexed_at_unix_nanos, '{vector}'::halfvec \
                 FROM search_entities s \
                 WHERE s.workspace_id = '{workspace}' AND s.doc_id = '{doc_id}' \
                 ON CONFLICT (workspace_id, doc_id) DO UPDATE SET \
                    kind = EXCLUDED.kind, \
                    provider_id = EXCLUDED.provider_id, \
                    provider_generation_id = EXCLUDED.provider_generation_id, \
                    tool_key = EXCLUDED.tool_key, \
                    embedder_revision = EXCLUDED.embedder_revision, \
                    source_indexed_at_unix_nanos = EXCLUDED.source_indexed_at_unix_nanos, \
                    embedding = EXCLUDED.embedding \
                 WHERE search_entity_embeddings.embedder_revision <> EXCLUDED.embedder_revision \
                 OR search_entity_embeddings.source_indexed_at_unix_nanos \
                     <> EXCLUDED.source_indexed_at_unix_nanos"
            ),
            coral_db::DatabaseSystem::Sqlite => format!(
                "INSERT INTO search_entity_embeddings (\
                    workspace_id, doc_id, embedder_revision, source_indexed_at_unix_nanos) \
                 SELECT s.workspace_id, s.doc_id, '{revision}', s.indexed_at_unix_nanos \
                 FROM search_entities AS s \
                 WHERE s.workspace_id = '{workspace}' AND s.doc_id = '{doc_id}' \
                 ON CONFLICT (workspace_id, doc_id) DO UPDATE SET \
                    embedder_revision = excluded.embedder_revision, \
                    source_indexed_at_unix_nanos = excluded.source_indexed_at_unix_nanos \
                 WHERE search_entity_embeddings.embedder_revision <> excluded.embedder_revision \
                 OR search_entity_embeddings.source_indexed_at_unix_nanos \
                     <> excluded.source_indexed_at_unix_nanos; \
                 DELETE FROM search_entity_embedding_vectors WHERE rowid = (\
                     SELECT vector_rowid FROM search_entity_embeddings \
                     WHERE workspace_id = '{workspace}' AND doc_id = '{doc_id}'); \
                 INSERT INTO search_entity_embedding_vectors (rowid, embedding) VALUES ((\
                     SELECT vector_rowid FROM search_entity_embeddings \
                     WHERE workspace_id = '{workspace}' AND doc_id = '{doc_id}'), '{vector}')"
            ),
        };
        self.execute(&sql).await;
    }

    /// Installs a trigger blocking vector writes according to `guard`, or
    /// removes it when `guard` is `None`.
    async fn refuse_vector_writes(&self, guard: Option<VectorWriteGuard>) {
        let sql = match (self.modules.search.database.system(), guard) {
            (coral_db::DatabaseSystem::Postgres, Some(guard)) => {
                let events = match guard {
                    VectorWriteGuard::AllWrites => "BEFORE INSERT OR UPDATE",
                    VectorWriteGuard::RewritesOnly => "BEFORE INSERT OR UPDATE OF embedding",
                };
                format!(
                    "CREATE FUNCTION refuse_vector_write() RETURNS trigger LANGUAGE plpgsql AS \
                         $$ BEGIN RAISE EXCEPTION 'injected vector write fault'; END $$; \
                     CREATE TRIGGER refuse_vector_write \
                         {events} ON search_entity_embeddings \
                         FOR EACH ROW EXECUTE FUNCTION refuse_vector_write()"
                )
            }
            (coral_db::DatabaseSystem::Postgres, None) => {
                "DROP TRIGGER IF EXISTS refuse_vector_write ON search_entity_embeddings; \
                 DROP FUNCTION IF EXISTS refuse_vector_write()"
                    .to_owned()
            }
            (coral_db::DatabaseSystem::Sqlite, Some(VectorWriteGuard::AllWrites)) => {
                "CREATE TRIGGER refuse_vector_insert BEFORE INSERT ON search_entity_embeddings \
                     BEGIN SELECT RAISE(ABORT, 'injected vector write fault'); END; \
                 CREATE TRIGGER refuse_vector_update BEFORE UPDATE ON search_entity_embeddings \
                     BEGIN SELECT RAISE(ABORT, 'injected vector write fault'); END"
                    .to_owned()
            }
            (coral_db::DatabaseSystem::Sqlite, Some(VectorWriteGuard::RewritesOnly)) => {
                "CREATE TRIGGER refuse_vector_insert BEFORE INSERT ON search_entity_embeddings \
                     BEGIN SELECT RAISE(ABORT, 'injected vector write fault'); END"
                    .to_owned()
            }
            (coral_db::DatabaseSystem::Sqlite, None) => {
                "DROP TRIGGER IF EXISTS refuse_vector_insert; \
                 DROP TRIGGER IF EXISTS refuse_vector_update"
                    .to_owned()
            }
        };
        self.execute(&sql).await;
    }

    async fn execute(&self, sql: &str) {
        self.modules
            .fixture
            .execute_fixture_sql(sql)
            .await
            .expect("change the vector table");
    }

    /// Asserts that each Search Entity of the Workspace has a vector of the
    /// current revision and of its row's stamp, and no other vector exists.
    async fn assert_every_vector_current(&self) {
        let revision = MANIFEST.embedder_revision().to_string();
        let expected = self
            .entity_stamps()
            .await
            .into_iter()
            .map(|(doc_id, stamp)| (doc_id, (revision.clone(), stamp)))
            .collect::<BTreeMap<_, _>>();
        assert!(!expected.is_empty(), "the Workspace has Search Entities");
        assert_eq!(self.vectors().await, expected);
    }

    /// An index whose Embedder embeds with `model`, ready at once.
    fn index_with(&self, model: &(impl Embed + Clone + 'static)) -> SearchIndex {
        self.index_with_cores(model, 1)
    }

    /// An index whose Embedder embeds with `model` on `cores` threads,
    /// ready at once.
    fn index_with_cores(
        &self,
        model: &(impl Embed + Clone + 'static),
        cores: usize,
    ) -> SearchIndex {
        self.modules
            .index_with_cores(Arc::new(model.clone()), nonzero(cores))
    }

    /// An index whose Embedder, on `cores` threads, waits until the test
    /// sends it a model.
    fn index_waiting_for_model(&self, cores: usize) -> (watch::Sender<ModelLoad>, SearchIndex) {
        let (model, slot) = watch::channel(ModelLoad::Pending);
        let index = SearchIndex::new(self.modules.search.database.clone(), RECONCILE_INTERVAL)
            .with_embedder(slot, nonzero(cores));
        (model, index)
    }

    /// Each stored vector of the Workspace, as the database prints it.
    async fn stored_vectors(&self) -> BTreeMap<String, String> {
        let sql = match self.modules.search.database.system() {
            coral_db::DatabaseSystem::Postgres => {
                "SELECT doc_id, embedding::text FROM search_entity_embeddings \
                 WHERE workspace_id = $1"
            }
            coral_db::DatabaseSystem::Sqlite => {
                "SELECT k.doc_id, hex(v.embedding) \
                 FROM search_entity_embeddings AS k \
                 JOIN search_entity_embedding_vectors AS v ON v.rowid = k.vector_rowid \
                 WHERE k.workspace_id = ?1"
            }
        };
        let rows: Vec<(String, String)> = self
            .read(sql, vec![self.workspace.to_string().into()])
            .await;
        rows.into_iter().collect()
    }

    /// Whether every vector row in the Workspace has
    /// `text_sha256_source_indexed_at_unix_nanos = source_indexed_at_unix_nanos`.
    async fn digest_stamps_match_source(&self) -> bool {
        let workspace_bind = match self.modules.search.database.system() {
            coral_db::DatabaseSystem::Postgres => "$1",
            coral_db::DatabaseSystem::Sqlite => "?1",
        };
        let sql = format!(
            "SELECT count(*) FROM search_entity_embeddings \
             WHERE workspace_id = {workspace_bind} \
             AND (text_sha256_source_indexed_at_unix_nanos IS NULL \
                 OR text_sha256_source_indexed_at_unix_nanos <> source_indexed_at_unix_nanos)"
        );
        let rows: Vec<(i64,)> = self
            .read(&sql, vec![self.workspace.to_string().into()])
            .await;
        rows.first().is_some_and(|(mismatched,)| *mismatched == 0)
    }

    /// Each Search Entity of the Workspace with its source stamp.
    async fn entity_stamps(&self) -> BTreeMap<String, i64> {
        let rows: Vec<(String, i64)> = self
            .modules
            .search
            .database
            .fetch_all(
                Query::select()
                    .columns(["doc_id", "indexed_at_unix_nanos"].map(Alias::new))
                    .from(Alias::new("search_entities"))
                    .and_where(Expr::col(Alias::new("workspace_id")).eq(self.workspace.to_string()))
                    .to_owned(),
            )
            .await
            .expect("read the Search Entities");
        rows.into_iter().collect()
    }

    /// Each vector of the Workspace with its Embedder revision and source
    /// stamp.
    async fn vectors(&self) -> BTreeMap<String, (String, i64)> {
        self.vectors_in(&self.workspace).await
    }

    /// Each vector of `workspace` with its Embedder revision and source
    /// stamp.
    /// On `SQLite`, a key row counts only beside its vector.
    async fn vectors_in(&self, workspace: &WorkspaceId) -> BTreeMap<String, (String, i64)> {
        let sql = match self.modules.search.database.system() {
            coral_db::DatabaseSystem::Postgres => {
                "SELECT doc_id, embedder_revision, source_indexed_at_unix_nanos \
                 FROM search_entity_embeddings WHERE workspace_id = $1"
            }
            coral_db::DatabaseSystem::Sqlite => {
                "SELECT k.doc_id, k.embedder_revision, k.source_indexed_at_unix_nanos \
                 FROM search_entity_embeddings AS k \
                 JOIN search_entity_embedding_vectors AS v ON v.rowid = k.vector_rowid \
                 WHERE k.workspace_id = ?1"
            }
        };
        let rows: Vec<(String, String, i64)> =
            self.read(sql, vec![workspace.to_string().into()]).await;
        rows.into_iter()
            .map(|(doc_id, revision, stamp)| (doc_id, (revision, stamp)))
            .collect()
    }

    /// Each vector of the Workspace, by document id.
    async fn embeddings(&self) -> BTreeMap<String, Vec<f32>> {
        let sql = match self.modules.search.database.system() {
            coral_db::DatabaseSystem::Postgres => {
                "SELECT doc_id, embedding::text FROM search_entity_embeddings \
                 WHERE workspace_id = $1"
            }
            coral_db::DatabaseSystem::Sqlite => {
                "SELECT k.doc_id, vec_to_json(v.embedding) \
                 FROM search_entity_embeddings AS k \
                 JOIN search_entity_embedding_vectors AS v ON v.rowid = k.vector_rowid \
                 WHERE k.workspace_id = ?1"
            }
        };
        let rows: Vec<(String, String)> = self
            .read(sql, vec![self.workspace.to_string().into()])
            .await;
        rows.into_iter()
            .map(|(doc_id, vector)| {
                let values = vector
                    .trim_start_matches('[')
                    .trim_end_matches(']')
                    .split(',')
                    .map(|value| value.parse::<f32>().expect("a vector value"))
                    .collect();
                (doc_id, values)
            })
            .collect()
    }

    /// How many stored vectors no key row names: on `SQLite`, rows of the
    /// sqlite-vec table whose key row is gone. Postgres keeps each vector in
    /// its key row.
    async fn unkeyed_vectors(&self) -> i64 {
        match self.modules.search.database.system() {
            coral_db::DatabaseSystem::Postgres => 0,
            coral_db::DatabaseSystem::Sqlite => {
                let rows: Vec<(i64,)> = self
                    .read(
                        "SELECT count(*) FROM search_entity_embedding_vectors \
                         WHERE rowid NOT IN (SELECT vector_rowid FROM search_entity_embeddings)",
                        Vec::new(),
                    )
                    .await;
                rows.first().map_or(0, |(count,)| *count)
            }
        }
    }

    /// Rows of one statement written for the test database's backend.
    async fn read<T>(&self, sql: &str, values: Vec<sea_query::Value>) -> Vec<T>
    where
        T: Send + Unpin,
        for<'row> T: sqlx::FromRow<'row, sqlx::sqlite::SqliteRow>,
        for<'row> T: sqlx::FromRow<'row, sqlx::postgres::PgRow>,
    {
        let mut transaction = self
            .modules
            .search
            .database
            .begin_read_snapshot()
            .await
            .expect("begin a read");
        let rows = transaction
            .fetch_all_sql(sql, sea_query::Values(values))
            .await
            .expect("read the vector tables");
        transaction.rollback().await.expect("end the read");
        rows
    }
}
