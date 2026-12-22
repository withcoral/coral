//! `discover` with exact Call Paths: several at once, with the ones the
//! caller cannot discover reported missing, each with the nearest paths it
//! can. The visibility and abridging rules are tested at `describe` and
//! `signature::abridge`.

use super::index::CapturedLogs;
use super::{TestModules, TracerScope};
use crate::retriever::{
    EntityRetriever, LexicalReason, QueryRequest, RequestCache, RequestContext, begin_query,
    end_query,
};
use crate::suggestion::{SUGGESTIONS_MAX, suggestions as suggest};
use crate::{
    Discovery, DiscoveryRequest, EntityKind, Error, ExactLookup, ExactPaths, ProviderCallRoot,
    ProviderFilter, query_terms,
};
use coral_catalog::{SEARCH_PATH_MAX_BYTES, SEARCH_PATHS_MAX, ToolKey};
use coral_policy::{ToolAccessState, ToolPolicyTarget};
use coral_test_support::{change, trace};
use coral_tools::{
    AuthoredToolDescription, AuthoredToolSource, PrivateToolChangeContext, PrivateToolPath,
    PrivateToolSave,
};
use coral_workspace::AuthenticatedPrincipal;

async fn look_up(fixture: &TestModules, scope: &TracerScope, paths: &[&str]) -> ExactLookup {
    let paths = ExactPaths::new(paths.iter().map(ToString::to_string).collect(), Vec::new())
        .expect("a bounded lookup");
    let found = fixture
        .search
        .discover(
            &scope.principal,
            &scope.workspace_id,
            &DiscoveryRequest::Paths(paths),
        )
        .await
        .expect("an exact lookup");
    let Discovery::Exact(lookup) = found else {
        panic!("paths return an exact lookup: {found:?}");
    };
    lookup
}

/// [`look_up`], and the statements it sent.
async fn counted_look_up(
    fixture: &TestModules,
    scope: &TracerScope,
    paths: &[&str],
) -> (ExactLookup, u64) {
    let before = fixture.fixture.statements_sent();
    let lookup = look_up(fixture, scope, paths).await;
    (lookup, fixture.fixture.statements_sent() - before)
}

fn missing_paths(lookup: &ExactLookup) -> Vec<&str> {
    lookup
        .missing()
        .iter()
        .map(crate::MissingPath::call_path)
        .collect()
}

// Catches: a lookup that fails as a whole for one path it cannot describe,
// tells a disabled Tool from an absent one, or describes a path otherwise
// than `describe` does.
#[tokio::test]
async fn a_lookup_describes_each_path_it_can_and_reports_the_rest_missing_in_order() {
    let fixture = TestModules::new().await;
    let scope = TracerScope::new(&fixture).await;
    let tool = scope.describe(&fixture, TracerScope::TOOL).await.unwrap();
    let function = scope
        .describe(&fixture, TracerScope::FUNCTION)
        .await
        .unwrap();
    let absent = "coral.providers.weather.getForecasts";
    let malformed = "coral.providers.weather.get-forecast";

    let lookup = look_up(
        &fixture,
        &scope,
        &[absent, TracerScope::TOOL, malformed, TracerScope::FUNCTION],
    )
    .await;

    assert_eq!(lookup.descriptions(), [tool, function.clone()]);
    assert_eq!(
        lookup
            .missing()
            .iter()
            .map(crate::MissingPath::call_path)
            .collect::<Vec<_>>(),
        [absent, malformed]
    );

    fixture
        .policies
        .set_access_state(
            &change(scope.user.clone(), 50, '5'),
            scope.published.policy_target.clone(),
            ToolAccessState::Disabled,
        )
        .await
        .expect("disable the tracer Tool");
    let lookup = look_up(
        &fixture,
        &scope,
        &[TracerScope::TOOL, TracerScope::FUNCTION],
    )
    .await;
    assert_eq!(lookup.descriptions(), [function]);
    assert_eq!(
        lookup
            .missing()
            .iter()
            .map(crate::MissingPath::call_path)
            .collect::<Vec<_>>(),
        [TracerScope::TOOL]
    );
}

// Catches: a lookup bound that the Built-in Tool's contract states but the
// operation does not hold, or one that refuses a lookup at its limit.
#[test]
fn a_lookup_is_bounded_before_it_reads_anything() {
    let path = |bytes: usize| {
        format!(
            "coral.private.{}",
            "a".repeat(bytes - "coral.private.".len())
        )
    };
    let names = |count: usize| vec!["Repository".to_owned(); count];
    for (story, paths, types, accepted) in [
        ("no path", Vec::new(), Vec::new(), false),
        (
            "the most paths",
            vec![path(20); SEARCH_PATHS_MAX],
            Vec::new(),
            true,
        ),
        (
            "too many paths",
            vec![path(20); SEARCH_PATHS_MAX + 1],
            Vec::new(),
            false,
        ),
        (
            "the longest path",
            vec![path(SEARCH_PATH_MAX_BYTES)],
            Vec::new(),
            true,
        ),
        (
            "a path too long",
            vec![path(SEARCH_PATH_MAX_BYTES + 1)],
            Vec::new(),
            false,
        ),
        ("types for one path", vec![path(20)], names(1), true),
        ("types for two paths", vec![path(20); 2], names(1), false),
    ] {
        let bounded = ExactPaths::new(paths, types);
        assert_eq!(bounded.is_ok(), accepted, "{story}: {bounded:?}");
        if !accepted {
            assert!(
                matches!(bounded, Err(Error::InvalidInput(_))),
                "{story}: {bounded:?}"
            );
        }
    }
    assert!(matches!(
        ExactPaths::new(vec![path(20)], names(crate::DESCRIBE_TYPES_MAX + 1)),
        Err(Error::TypesLimit)
    ));
}

/// Notion's page Tools, named as Notion's operation ids name them.
const NOTION: &str = r#"{
  "openapi": "3.1.0",
  "info": { "title": "Notion", "version": "1.0.0" },
  "servers": [{ "url": "https://api.notion.example" }],
  "security": [],
  "paths": {
    "/pages/{page_id}": {
      "get": {
        "operationId": "retrieve-a-page",
        "summary": "Retrieve a page",
        "parameters": [{ "name": "page_id", "in": "path", "required": true, "schema": { "type": "string" } }],
        "responses": { "200": { "description": "OK" } }
      },
      "patch": {
        "operationId": "update-page",
        "summary": "Update page properties",
        "parameters": [{ "name": "page_id", "in": "path", "required": true, "schema": { "type": "string" } }],
        "responses": { "200": { "description": "OK" } }
      }
    },
    "/pages/{page_id}/properties/{property_id}": {
      "get": {
        "operationId": "retrieve-a-page-property",
        "summary": "Retrieve a page property item",
        "parameters": [
          { "name": "page_id", "in": "path", "required": true, "schema": { "type": "string" } },
          { "name": "property_id", "in": "path", "required": true, "schema": { "type": "string" } }
        ],
        "responses": { "200": { "description": "OK" } }
      }
    },
    "/databases/{database_id}/query": {
      "post": {
        "operationId": "query-a-database",
        "summary": "Query a database",
        "parameters": [{ "name": "database_id", "in": "path", "required": true, "schema": { "type": "string" } }],
        "responses": { "200": { "description": "OK" } }
      }
    }
  }
}"#;

/// GitHub's repository and issue Tools, namespaced as GitHub's operation
/// ids namespace them.
const GITHUB: &str = r#"{
  "openapi": "3.1.0",
  "info": { "title": "GitHub", "version": "1.0.0" },
  "servers": [{ "url": "https://api.github.example" }],
  "security": [],
  "paths": {
    "/repos/{owner}/{repo}": {
      "get": {
        "operationId": "repos/get",
        "summary": "Get a repository",
        "parameters": [
          { "name": "owner", "in": "path", "required": true, "schema": { "type": "string" } },
          { "name": "repo", "in": "path", "required": true, "schema": { "type": "string" } }
        ],
        "responses": { "200": { "description": "OK" } }
      }
    },
    "/orgs/{org}/repos": {
      "get": {
        "operationId": "repos/list-for-org",
        "summary": "List organization repositories",
        "parameters": [{ "name": "org", "in": "path", "required": true, "schema": { "type": "string" } }],
        "responses": { "200": { "description": "OK" } }
      }
    },
    "/repos/{owner}/{repo}/issues": {
      "get": {
        "operationId": "issues/list-for-repo",
        "summary": "List repository issues",
        "parameters": [
          { "name": "owner", "in": "path", "required": true, "schema": { "type": "string" } },
          { "name": "repo", "in": "path", "required": true, "schema": { "type": "string" } }
        ],
        "responses": { "200": { "description": "OK" } }
      }
    },
    "/user": {
      "get": {
        "operationId": "users/get-authenticated",
        "summary": "Get the authenticated user",
        "responses": { "200": { "description": "OK" } }
      }
    }
  }
}"#;

fn suggestions(lookup: &ExactLookup) -> Vec<(&str, Vec<&str>)> {
    lookup
        .missing()
        .iter()
        .map(|missing| {
            (
                missing.call_path(),
                missing.suggestions().iter().map(String::as_str).collect(),
            )
        })
        .collect()
}

// Catches: a guessed path that names its Tool's words in another order or
// spelling, but is reported with nothing to call instead; a suggestion
// from another Call Root, or one the caller cannot call.
#[tokio::test]
async fn a_missing_path_names_the_nearest_paths_the_caller_can_call_in_its_call_root() {
    let fixture = TestModules::new().await;
    let scope = TracerScope::new(&fixture).await;
    let notion = fixture
        .publish_openapi(&scope.user, &scope.workspace_id, NOTION, "notion", 45)
        .await;
    fixture
        .publish_openapi(&scope.user, &scope.workspace_id, GITHUB, "github", 46)
        .await;
    fixture.converge().await;

    // Each path and the first path it suggests. One that does not parse,
    // `retrieve-page`, still names its words.
    let nearest = [
        (
            "coral.providers.notion.retrievePage",
            Some("notion.retrieveAPage"),
        ),
        ("coral.providers.github.getRepo", Some("github.repos.get")),
        (
            "coral.providers.github.repos.listForOrganization",
            Some("github.repos.listForOrg"),
        ),
        ("coral.providers.absent.retrievePage", None),
        ("coral.private.retrievePage", None),
        ("coral.shared.retrievePage", None),
        (
            "coral.providers.notion.retrieve-page",
            Some("notion.retrieveAPage"),
        ),
    ];
    let written = nearest.map(|(path, _)| path);
    let lookup = look_up(&fixture, &scope, &written).await;
    let found = suggestions(&lookup);
    assert_eq!(
        found
            .iter()
            .map(|(missing, _)| *missing)
            .collect::<Vec<_>>(),
        written,
        "every path is missing, in the order named"
    );
    assert_eq!(
        found.first().map(|(_, suggested)| suggested.as_slice()),
        Some(
            &[
                "coral.providers.notion.retrieveAPage",
                "coral.providers.notion.retrieveAPageProperty",
                "coral.providers.notion.updatePage",
            ][..]
        ),
        "the Tool with the same words comes first, then ranked ones"
    );
    for ((missing, suggested), (_, first)) in found.iter().zip(nearest) {
        assert_eq!(
            suggested.first().copied(),
            first
                .map(|path| format!("coral.providers.{path}"))
                .as_deref(),
            "{missing}"
        );
        assert!(suggested.len() <= crate::SUGGESTIONS_MAX, "{missing}");
        let call_root = missing.split('.').take(3).collect::<Vec<_>>().join(".");
        assert!(
            suggested
                .iter()
                .all(|path| path.starts_with(&format!("{call_root}."))),
            "{missing} under {call_root}: {suggested:?}"
        );
    }

    fixture
        .policies
        .set_access_state(
            &change(scope.user.clone(), 50, '5'),
            ToolPolicyTarget::new(
                scope.workspace_id.clone(),
                notion,
                ToolKey::parse("retrieve-a-page").expect("Tool Key"),
            ),
            ToolAccessState::Disabled,
        )
        .await
        .expect("disable retrieveAPage");
    fixture.converge().await;
    let lookup = look_up(&fixture, &scope, &["coral.providers.notion.retrievePage"]).await;
    let found = suggestions(&lookup);
    let [(_, suggested)] = found.as_slice() else {
        panic!("one missing path: {found:?}");
    };
    assert!(
        !suggested.contains(&"coral.providers.notion.retrieveAPage"),
        "a disabled Tool is never suggested: {found:?}"
    );
    assert!(!suggested.is_empty(), "the others still are");
}

// Catches: a suggestion order led by a Tool whose name shares no word with
// the guessed path, because only its schema text holds one: the types of
// `coral.search` name retrievers, so a ranked query for
// `retrieve policy` puts it first on SQLite, ahead of the Tools named for
// policies.
#[tokio::test]
async fn a_tool_named_with_a_word_of_the_path_is_suggested_before_one_whose_name_shares_none() {
    let fixture = TestModules::new().await;
    let scope = TracerScope::new(&fixture).await;
    let database = fixture.search.database.clone();
    let mut transaction = database.begin().await.unwrap();
    fixture
        .providers
        .install_coral_defined_in_transaction(
            &mut transaction,
            &change(scope.user.clone(), 50, '5'),
            &scope.workspace_id,
            coral_provider::CoralDefinedProvider::Builtin,
        )
        .await
        .unwrap()
        .skip_search();
    transaction.commit().await.unwrap();
    fixture.converge().await;

    let lookup = look_up(&fixture, &scope, &["coral.retrievePolicy"]).await;
    let found = suggestions(&lookup);
    let [(_, suggested)] = found.as_slice() else {
        panic!("one missing path: {found:?}");
    };
    let mut named = suggested.iter().take(2).copied().collect::<Vec<_>>();
    named.sort_unstable();
    assert_eq!(
        named,
        ["coral.getPolicy", "coral.updatePolicy"],
        "the Tools named for policies come first: {suggested:?}"
    );
}

// Catches: a ranked statement that fails while it suggests paths and leaves
// no trace, or a lookup that fails with it instead of suggesting the Tools
// whose names have the path's words.
#[tokio::test]
async fn a_ranking_failure_leaves_the_exact_suggestions_and_is_logged() {
    use tracing_subscriber::layer::SubscriberExt as _;

    let fixture = TestModules::new().await;
    let scope = TracerScope::new(&fixture).await;
    fixture
        .publish_openapi(&scope.user, &scope.workspace_id, NOTION, "notion", 45)
        .await;
    fixture.converge().await;
    let logs = CapturedLogs::default();
    let _logged = tracing::subscriber::set_default(
        tracing_subscriber::Registry::default().with(logs.clone()),
    );
    let paths = ExactPaths::new(
        vec!["coral.providers.notion.retrievePage".to_owned()],
        Vec::new(),
    )
    .expect("a bounded lookup");
    let found = fixture
        .failing_search(&[EntityKind::ProviderTool])
        .discover(
            &scope.principal,
            &scope.workspace_id,
            &DiscoveryRequest::Paths(paths),
        )
        .await
        .expect("an exact lookup");
    let Discovery::Exact(lookup) = found else {
        panic!("paths return an exact lookup: {found:?}");
    };
    assert_eq!(
        suggestions(&lookup),
        [(
            "coral.providers.notion.retrievePage",
            vec!["coral.providers.notion.retrieveAPage"]
        )]
    );
    let events = logs.events();
    assert!(
        events
            .iter()
            .any(|event| event.level == tracing::Level::ERROR
                && event
                    .fields
                    .get("coral.search.retriever")
                    .map(String::as_str)
                    == Some("\"provider_tool\"")),
        "{events:?}"
    );
}

// Catches: a guessed Private Tool path reported with nothing to call though
// the caller has a Tool by that name, because suggestions read only the
// Provider Tools; or a suggestion of another Principal's Private Tool.
#[tokio::test]
async fn a_missing_private_path_names_the_callers_own_nearest_private_tools() {
    let fixture = TestModules::new().await;
    let route = super::AgentRoute::new(&fixture).await;
    let owner = AuthenticatedPrincipal::user(route.user.clone());
    let save = |principal: &AuthenticatedPrincipal, path: &str, at: i64| {
        let (fixture, workspace, principal, path) = (
            &fixture,
            &route.workspace,
            principal.clone(),
            path.to_owned(),
        );
        async move {
            fixture
                .private_tools
                .save(
                    &PrivateToolChangeContext::new(principal, coral_db::UnixNanos::new(at), trace('6')),
                    workspace,
                    PrivateToolSave::new(
                        PrivateToolPath::parse(&path).expect("a path"),
                        AuthoredToolDescription::parse("Format one value").expect("a description"),
                        AuthoredToolSource::parse(
                            "export default async ({ value }: { value: number }): Promise<string> => `${value}`;",
                        )
                        .expect("a source"),
                    ),
                )
                .await
                .expect("save the Private Tool");
        }
    };
    save(&owner, "people.greet", 30).await;
    save(&route.agent, "people.greetAll", 31).await;
    fixture.converge().await;

    let paths = ExactPaths::new(
        vec![
            "coral.private.people.greets".to_string(),
            "coral.private.people.greetEveryone".to_string(),
        ],
        Vec::new(),
    )
    .expect("a bounded lookup");
    let Discovery::Exact(lookup) = fixture
        .search
        .discover(&owner, &route.workspace, &DiscoveryRequest::Paths(paths))
        .await
        .expect("an exact lookup")
    else {
        panic!("paths return an exact lookup");
    };
    assert_eq!(
        suggestions(&lookup),
        [
            (
                "coral.private.people.greets",
                vec!["coral.private.people.greet"]
            ),
            (
                "coral.private.people.greetEveryone",
                vec!["coral.private.people.greet"]
            ),
        ],
        "only the caller's own Private Tools, never the Agent's"
    );
}

// Catches: a repeated Call Path that is read or reported again, or that moves
// a path from the place where the caller first named it.
#[tokio::test]
async fn a_lookup_deduplicates_repeated_paths_in_first_seen_order_without_extra_queries() {
    let fixture = TestModules::new().await;
    let scope = TracerScope::new(&fixture).await;
    let tool = scope.describe(&fixture, TracerScope::TOOL).await.unwrap();
    let function = scope
        .describe(&fixture, TracerScope::FUNCTION)
        .await
        .unwrap();
    let absent = "coral.providers.weather.getForecasts";
    let malformed = "coral.providers.weather.get-forecast";

    let (_unique, unique_sent) = counted_look_up(
        &fixture,
        &scope,
        &[absent, TracerScope::TOOL, malformed, TracerScope::FUNCTION],
    )
    .await;
    let (repeated, repeated_sent) = counted_look_up(
        &fixture,
        &scope,
        &[
            absent,
            TracerScope::TOOL,
            TracerScope::TOOL,
            malformed,
            absent,
            TracerScope::FUNCTION,
            TracerScope::TOOL,
            malformed,
        ],
    )
    .await;

    assert_eq!(repeated.descriptions(), [tool, function]);
    assert_eq!(missing_paths(&repeated), [absent, malformed]);
    assert_eq!(repeated_sent, unique_sent);
}

// Catches: a missing path under a Call Root the caller cannot search that
// reads anything of its own, such as a check of every Provider.
#[tokio::test]
async fn missing_paths_under_unknown_call_roots_share_every_read() {
    let fixture = TestModules::new().await;
    let scope = TracerScope::new(&fixture).await;
    let paths = (0..SEARCH_PATHS_MAX)
        .map(|index| format!("coral.providers.absent_{index}.getForecast"))
        .collect::<Vec<_>>();
    let paths = paths.iter().map(String::as_str).collect::<Vec<_>>();

    let (_one, one_sent) =
        counted_look_up(&fixture, &scope, &["coral.providers.absent_0.getForecast"]).await;
    let (all, all_sent) = counted_look_up(&fixture, &scope, &paths).await;

    assert_eq!(missing_paths(&all), paths);
    assert_eq!(all_sent, one_sent);
}

// Catches: a found path that reads the policy or its Provider again.
#[tokio::test]
async fn found_paths_share_the_policy_and_provider_reads() {
    let fixture = TestModules::new().await;
    let scope = TracerScope::new(&fixture).await;
    for (path, at) in [("batch.one", 40), ("batch.two", 41), ("batch.three", 42)] {
        fixture
            .save_private_tool(
                &scope.principal,
                &scope.workspace_id,
                path,
                "Batch lookup fixture",
                at,
            )
            .await;
    }
    let one = ["coral.private.batch.one"];
    let two = ["coral.private.batch.one", "coral.private.batch.two"];
    let three = [
        "coral.private.batch.one",
        "coral.private.batch.two",
        "coral.private.batch.three",
    ];

    let (_found, one_sent) = counted_look_up(&fixture, &scope, &one).await;
    let (_found, two_sent) = counted_look_up(&fixture, &scope, &two).await;
    let (found, three_sent) = counted_look_up(&fixture, &scope, &three).await;

    assert_eq!(found.descriptions().len(), three.len());
    // Each further path reads only its own Tool row.
    assert_eq!(two_sent - one_sent, 1);
    assert_eq!(three_sent - two_sent, 1);
}

/// Reads into `cache` the owners' answers that `tools` lists and ranks by.
async fn fill_with_owners_reads(
    transaction: &mut coral_db::Transaction<'_>,
    context: RequestContext<'_>,
    tools: &dyn EntityRetriever,
    filter: &ProviderFilter,
    cache: &mut RequestCache,
) {
    if tools.kind() == EntityKind::ProviderTool {
        cache
            .rules(transaction, context.workspace_id)
            .await
            .unwrap();
        cache
            .visible_providers(transaction, context, filter)
            .await
            .unwrap();
    } else {
        // The list of Authored Tools is nothing but owners' reads.
        tools
            .list(transaction, context, filter, cache)
            .await
            .unwrap();
    }
}

// Catches: a missing path under a Call Root the caller searches that reads
// the policy, the Providers or the Authored Tools again to list or to rank
// the paths near it.
#[tokio::test]
async fn missing_paths_under_one_call_root_share_the_owners_reads() {
    let fixture = TestModules::new().await;
    let scope = TracerScope::new(&fixture).await;
    fixture.converge().await;
    let search = &fixture.search;
    let sent = || fixture.fixture.statements_sent();
    let mut transaction = search.database.begin_read_snapshot().await.unwrap();
    let authority = search
        .authorize(&mut transaction, &scope.principal, &scope.workspace_id)
        .await
        .unwrap();
    let context = RequestContext {
        actor: &scope.principal,
        authority: &authority,
        workspace_id: &scope.workspace_id,
    };
    let before = sent();
    begin_query(&mut transaction).await.unwrap();
    end_query(&mut transaction).await.unwrap();
    let savepoint = sent() - before;

    for (kind, written, words) in [
        (
            EntityKind::ProviderTool,
            "coral.providers.weather.getForecasts",
            "get forecasts",
        ),
        (
            EntityKind::PrivateTool,
            "coral.private.internal.formatForecasts",
            "internal format forecasts",
        ),
    ] {
        let (call_root, _relative) = ProviderCallRoot::split_call_path(written).unwrap();
        let filter = ProviderFilter::one(&call_root);
        let tools = search
            .retrievers
            .iter()
            .find(|retriever| retriever.kind() == kind)
            .unwrap();

        let (mut cache, mut cold) = (RequestCache::default(), RequestCache::default());
        let before = sent();
        fill_with_owners_reads(
            &mut transaction,
            context,
            tools.as_ref(),
            &filter,
            &mut cache,
        )
        .await;
        let owners = sent() - before;
        assert!(owners > 0, "{written}");

        let before = sent();
        tools
            .list(&mut transaction, context, &filter, &mut cache)
            .await
            .unwrap();
        let warm_list = sent() - before;
        let before = sent();
        tools
            .list(&mut transaction, context, &filter, &mut cold)
            .await
            .unwrap();
        assert_eq!(sent() - before, owners + warm_list, "{written}");

        let before = sent();
        let _answer = tools
            .query(
                &mut transaction,
                context,
                &QueryRequest {
                    terms: &query_terms(words),
                    vector: Err(LexicalReason::Disabled),
                    provider_filter: &filter,
                    window: SUGGESTIONS_MAX * 2,
                },
                &mut RequestCache::default(),
            )
            .await
            .unwrap();
        let cold_query = sent() - before;

        // The first missing path lists the Call Root; the next one only ranks.
        for first in [true, false] {
            let before = sent();
            let near = suggest(
                &mut transaction,
                context,
                &search.retrievers,
                &mut cache,
                written,
            )
            .await
            .unwrap();
            let listed = if first { warm_list } else { 0 };
            assert_eq!(near.len(), 1, "{written}: {near:?}");
            assert_eq!(
                sent() - before + owners,
                listed + savepoint + cold_query,
                "{written}, first: {first}"
            );
        }
    }
}
