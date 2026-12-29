mod builtin;
mod describe;
mod describe_tools;
mod discover;
mod embedder;
mod index;
mod ranking;
mod retrieval;
mod shared_tools;
mod storage;
mod vector_retrieval;
mod vector_storage;

use coral_outbound::DestinationPolicy;
use coral_test_support::{change, eventually_holds, trace};
use std::fmt::Write as _;

use coral_catalog::{OpenApiDocument, ToolHints, ToolKey};
use coral_policy::{ToolAccessState, ToolPolicyModule, ToolPolicyTarget};
use coral_provider::access::{CredentialRoute, ProviderNamespace};
use coral_provider::test_fixtures_repository as provider_faults;
use coral_provider::{
    ManagementRequestId, McpDiscoverySnapshot, ProviderModule, ProviderPublicationOutcome,
    ProviderRegenerationRequest, WorkspaceProviderPublicationRequest,
};
use coral_test_support::TestDatabase;
use coral_tools::test_fixtures_repository as tool_faults;
use coral_tools::{
    AuthoredToolDescription, AuthoredToolSource, PrivateToolChangeContext, PrivateToolModule,
    PrivateToolPath, PrivateToolSave, SharedToolModule, SharedToolPublish,
};
use coral_workspace::AuthenticatedPrincipal;
use coral_workspace::{
    AuthenticatedUser, ChangeContext, IfMatch, OrganizationRole, RequestId, UserId,
    WorkspaceDisplayName, WorkspaceId, WorkspaceModule,
};

use crate::hit::CUT_MARKER;
use crate::signature::SIGNATURE_LINE_MAX_BYTES;
use crate::snippet::SNIPPET_MAX_BYTES;
use crate::{
    ApprovalRequirement, AuthoringDescription, CallPath, EntityKind, Error, SearchLimit,
    SearchQuery, SearchRequest, UniversalSearchModule,
};

const ACCOUNT_LABEL_CANARY: &str = "private-account-label-canary";
const RAW_SCHEMA_CANARY: &str = "private-raw-schema-canary";
const EXECUTION_BINDING_CANARY: &str = "private-execution-binding-canary";
const SAVED_SOURCE_CANARY: &str = "private-saved-source-canary";
const TRACER_UPSTREAM_URL: &str = "https://weather.example.test";
const RECONCILE_INTERVAL: std::time::Duration = std::time::Duration::from_mins(5);

/// One User's Workspace with the tracer Tool and the tracer Private Tool.
struct TracerScope {
    user: AuthenticatedUser,
    principal: AuthenticatedPrincipal,
    workspace_id: WorkspaceId,
    published: PublishedTracer,
    saved: coral_tools::PrivateTool,
}

impl TracerScope {
    const TOOL: &str = "coral.providers.weather.getForecast";
    const FUNCTION: &str = "coral.private.internal.formatForecast";

    async fn new(fixture: &TestModules) -> Self {
        Self::at(fixture, TRACER_UPSTREAM_URL).await
    }

    async fn at(fixture: &TestModules, upstream_url: &str) -> Self {
        let user = organization_user(fixture.search.database.clone(), "user:search-tracer").await;
        let principal = AuthenticatedPrincipal::user(user.clone());
        let workspace_id = fixture.create_workspace(&user).await;
        let published = fixture
            .publish_tracer(&user, &workspace_id, upstream_url)
            .await;
        let saved = fixture
            .save_tracer(&principal, &workspace_id, "Format one weather forecast", 40)
            .await;
        fixture.converge().await;
        Self {
            user,
            principal,
            workspace_id,
            published,
            saved,
        }
    }

    async fn describe(
        &self,
        fixture: &TestModules,
        path: &str,
    ) -> Result<crate::ExactAuthoringDescription, Error> {
        fixture
            .search
            .describe(
                &self.principal,
                &self.workspace_id,
                &CallPath::parse(path).expect("Call Path"),
                &[],
            )
            .await
    }

    async fn query(&self, fixture: &TestModules, query: &str) -> crate::SearchPage {
        fixture
            .search
            .search(
                &self.principal,
                &self.workspace_id,
                &SearchRequest::query(SearchQuery::parse(query).expect("query")),
            )
            .await
            .expect("search tracer Workspace")
    }
}

#[tokio::test]
async fn listing_orders_hits_by_call_path() {
    let fixture = TestModules::new().await;
    let scope = TracerScope::new(&fixture).await;
    let listed = fixture
        .search
        .search(
            &scope.principal,
            &scope.workspace_id,
            &SearchRequest::list(),
        )
        .await
        .expect("list visible authoring descriptions");
    let listed = listed.hits();
    assert_eq!(
        listed
            .iter()
            .map(|result| result.call_path().as_str())
            .collect::<Vec<_>>(),
        [TracerScope::FUNCTION, TracerScope::TOOL],
        "an omitted query uses deterministic complete Call Path order"
    );
    assert_eq!(
        listed
            .iter()
            .map(crate::SearchHit::kind)
            .collect::<Vec<_>>(),
        [EntityKind::PrivateTool, EntityKind::ProviderTool]
    );

    let saved_hit = listed.first().expect("Private Tool hit");
    assert_eq!(
        saved_hit.description_snippet(),
        "Format one weather forecast"
    );
    assert_eq!(
        saved_hit.signature_line(),
        "formatForecast(value: { temperatureC: number }): string",
        "the named input's members appear inline"
    );
    assert!(saved_hit.complete(), "the line shows every type it names");
    assert!(
        saved_hit.tool().is_none(),
        "a Private Tool hit has no Provider display name and no hints"
    );

    let tool_hit = listed.get(1).expect("Tool hit");
    assert_eq!(
        tool_hit.signature_line(),
        "getForecast(): Promise<{ data: { temperatureC } }>",
        "the result shows its top-level field names"
    );
    assert!(tool_hit.complete());
    assert_eq!(
        tool_hit.description_snippet(),
        "Fetch the current conditions for one forecast location."
    );
    let tool = tool_hit.tool().expect("Tool facts");
    assert_eq!(tool.title(), Some("Get one weather forecast"));
    assert!(tool.deprecated());
    assert_eq!(tool.provider_display_name(), "Weather Tracer");
    assert_eq!(tool.hints(), ToolHints::default());
    assert_eq!(
        tool.approval_requirement(),
        ApprovalRequirement::NotRequired
    );
}

#[tokio::test]
async fn private_tool_signature_lines_show_the_inferred_result_fields() {
    let fixture = TestModules::new().await;
    let user = organization_user(fixture.search.database.clone(), "user:saved-result").await;
    let principal = AuthenticatedPrincipal::user(user.clone());
    let workspace_id = fixture.create_workspace(&user).await;
    fixture
        .save_source(
            &principal,
            &workspace_id,
            "github.pullRequestDetails",
            "Summarize one pull request",
            r#"export default async function pullRequestDetails(input: { repo: string; number: number }) {
    return { title: "t", merged_at: null as string | null, base: { ref: "main" }, linked: [input.repo] };
}"#,
            20,
        )
        .await;
    fixture.converge().await;

    let page = fixture
        .search
        .search(&principal, &workspace_id, &SearchRequest::list())
        .await
        .expect("list Private Tools");

    let [hit] = page.hits() else {
        panic!("one Private Tool hit: {:?}", page.hits());
    };
    let line = hit.signature_line();
    for field in ["title:", "merged_at:", "base:", "linked:"] {
        assert!(
            line.contains(field),
            "the fields of a result the compiler infers appear: {line}"
        );
    }
}

#[tokio::test]
async fn tool_signature_lines_follow_the_published_declaration() {
    let fixture = TestModules::new().await;
    let user = organization_user(fixture.search.database.clone(), "user:signature-lines").await;
    let principal = AuthenticatedPrincipal::user(user.clone());
    let workspace_id = fixture.create_workspace(&user).await;
    let document = r##"{
      "openapi":"3.1.0",
      "info":{"title":"Issues","version":"1"},
      "servers":[{"url":"https://example.test"}],
      "security":[],
      "components":{"schemas":{
        "Issue":{"type":"object","properties":{"id":{"type":"integer"},"title":{"type":"string"}}}
      }},
      "paths":{"/repos/{owner}/issues":{
        "get":{"operationId":"listIssues","parameters":[
          {"name":"owner","in":"path","required":true,"schema":{"type":"string"}},
          {"name":"state","in":"query","schema":{"type":"string","enum":["open","closed"]}}
        ],"responses":{
          "200":{"description":"ok","content":{"application/json":{"schema":{"type":"array","items":{"$ref":"#/components/schemas/Issue"}}}}},
          "404":{"description":"missing","content":{"application/json":{"schema":{"type":"object"}}}}
        }},
        "post":{"operationId":"createIssue","parameters":[
          {"name":"owner","in":"path","required":true,"schema":{"type":"string"}}
        ],"requestBody":{"required":true,"content":{"application/json":{"schema":{"type":"object","properties":{"title":{"type":"string"}},"required":["title"]}}}},
        "responses":{"201":{"description":"ok","content":{"application/json":{"schema":{"$ref":"#/components/schemas/Issue"}}}}}}
      }}
    }"##;
    fixture
        .publish_openapi(&user, &workspace_id, document, "github", 20)
        .await;

    let page = fixture
        .search
        .search(&principal, &workspace_id, &SearchRequest::list())
        .await
        .expect("list Tools");

    assert_eq!(
        page.hits()
            .iter()
            .map(|hit| (
                hit.call_path().as_str(),
                hit.signature_line(),
                hit.complete()
            ))
            .collect::<Vec<_>>(),
        [
            (
                "coral.providers.github.createIssue",
                "createIssue(input: { body: PostReposOwnerIssuesBodyInput; owner: string }): Promise<{ data: { id?; title? } }>",
                false,
            ),
            (
                "coral.providers.github.listIssues",
                r#"listIssues(input: { owner: string; state?: "open" | "closed" }): Promise<{ data: Array<{ id?; title? }> }>"#,
                true,
            ),
        ],
        "a flat input shows its members inline and is complete; a nested body shows its type \
         by name, so its line is not; each result shows its field names"
    );
}

#[tokio::test]
async fn queries_match_safe_tool_fields_and_private_tool_declarations() {
    let fixture = TestModules::new().await;
    let scope = TracerScope::new(&fixture).await;
    for query in [
        "weather tracer",
        "getForecast",
        "get_forecast",
        "get-forecast",
        "weather.getForecast",
        "temperatureC",
        "current conditions",
        "stable location identifier",
    ] {
        assert!(
            scope
                .query(&fixture, query)
                .await
                .hits()
                .iter()
                .any(|result| result.call_path().as_str() == TracerScope::TOOL),
            "query {query:?} must return the Tool"
        );
    }
    let authored_tool_results = scope.query(&fixture, "formatForecast").await;
    assert_eq!(
        authored_tool_results
            .hits()
            .first()
            .map(|result| result.call_path().as_str()),
        Some(TracerScope::FUNCTION)
    );
    assert!(
        scope
            .query(&fixture, "temperatureC")
            .await
            .hits()
            .iter()
            .any(|result| result.call_path().as_str() == TracerScope::FUNCTION),
        "a Private Tool matches by the fields of its compiled declaration"
    );
}

// Catches: a full 50-hit search page exceeding SEARCH_PAGE_MAX_BYTES,
// leaking full declarations into search hits, exceeding signature or snippet
// bounds, or constructing snippets as late-match excerpts instead of prefixes.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "compiles one huge declaration, clones 49 siblings, indexes all 50, and checks page/signature/snippet budgets"
)]
async fn a_page_of_fifty_hits_fits_the_budget_with_bounded_text() {
    use sea_query::ExprTrait as _;
    let fixture = TestModules::new().await;
    let user = organization_user(fixture.search.database.clone(), "user:search-budget").await;
    let principal = AuthenticatedPrincipal::user(user.clone());
    let workspace_id = fixture.create_workspace(&user).await;

    // Compile one genuinely huge 1,800-field declaration (~45 KB, so 50 copies
    // exceed the 2 MB SEARCH_PAGE_MAX_BYTES if declarations were included) and
    // clone its compiled row into 49 sibling Private Tools so the full search
    // indexing, retrieval, signature-truncation, snippet-truncation, and page
    // projection pipeline runs on all 50 hits without redundant compiles.
    // Putting the 1,800 fields on the returned type and 40 fields on the input
    // keeps both the input and result over SIGNATURE_LINE_MAX_BYTES while
    // avoiding quadratic debug-mode work in signature input trimming.
    let mut wide_fields = String::with_capacity(1_800 * 24);
    for i in 0..1_800 {
        writeln!(&mut wide_fields, "  field{i}: string;").unwrap();
    }
    let mut input_fields = String::with_capacity(45 * 24);
    for i in 0..45 {
        writeln!(&mut input_fields, "  param{i}: string;").unwrap();
    }
    let source = format!(
        "interface WidePayload {{\n{wide_fields}}}\n\
         interface WideInput {{\n  detail: WidePayload;\n{input_fields}}}\n\
         export default function wideTool(input: WideInput): WidePayload {{ return input.detail; }}"
    );
    let description = format!(
        "Filler words before the match. {}paging",
        "filler ".repeat(120)
    );
    assert!(
        description.len() > SNIPPET_MAX_BYTES,
        "description must place 'paging' well past SNIPPET_MAX_BYTES"
    );

    let seed = fixture
        .save_source(
            &principal,
            &workspace_id,
            "budget.tool0",
            &description,
            &source,
            20,
        )
        .await;
    assert!(
        seed.declaration().as_str().contains("field1799"),
        "seed declaration must contain field1799"
    );

    let (
        fields_format,
        fields_status,
        fields_json,
        fields_failure,
        diagnostics_json,
        diagnostics_truncated,
        default_access_state,
    ): (
        String,
        String,
        Option<String>,
        Option<String>,
        String,
        bool,
        String,
    ) = fixture
        .search
        .database
        .fetch_all(
            sea_query::Query::select()
                .columns([
                    sea_query::Alias::new("declaration_fields_format"),
                    sea_query::Alias::new("declaration_fields_status"),
                    sea_query::Alias::new("declaration_fields_json"),
                    sea_query::Alias::new("declaration_fields_failure"),
                    sea_query::Alias::new("diagnostics_json"),
                    sea_query::Alias::new("diagnostics_truncated"),
                    sea_query::Alias::new("default_access_state"),
                ])
                .from(sea_query::Alias::new("private_tool_records"))
                .and_where(
                    sea_query::Expr::col(sea_query::Alias::new("id")).eq(seed.id().to_string()),
                )
                .to_owned(),
        )
        .await
        .expect("read seed private_tool_records row")
        .into_iter()
        .next()
        .expect("seed row");

    let mut tx = fixture.search.database.begin().await.unwrap();
    let mut insert = sea_query::Query::insert();
    insert
        .into_table(sea_query::Alias::new("private_tool_records"))
        .columns([
            sea_query::Alias::new("id"),
            sea_query::Alias::new("workspace_id"),
            sea_query::Alias::new("principal_id"),
            sea_query::Alias::new("principal_kind"),
            sea_query::Alias::new("path"),
            sea_query::Alias::new("description"),
            sea_query::Alias::new("source"),
            sea_query::Alias::new("declaration"),
            sea_query::Alias::new("declaration_fields_format"),
            sea_query::Alias::new("declaration_fields_status"),
            sea_query::Alias::new("declaration_fields_json"),
            sea_query::Alias::new("declaration_fields_failure"),
            sea_query::Alias::new("diagnostics_json"),
            sea_query::Alias::new("diagnostics_truncated"),
            sea_query::Alias::new("saved_at_unix_nanos"),
            sea_query::Alias::new("definition_revision"),
            sea_query::Alias::new("default_access_state"),
        ]);
    for index in 1..50_usize {
        insert.values_panic([
            sea_query::Expr::val(format!("53000000-0000-4000-8000-{index:012}")),
            sea_query::Expr::val(workspace_id.to_string()),
            sea_query::Expr::val(principal.principal().id().as_str()),
            sea_query::Expr::val(principal.principal().kind().as_storage_str()),
            sea_query::Expr::val(format!("budget.tool{index}")),
            sea_query::Expr::val(description.as_str()),
            sea_query::Expr::val(source.as_str()),
            sea_query::Expr::val(seed.declaration().as_str()),
            sea_query::Expr::val(fields_format.as_str()),
            sea_query::Expr::val(fields_status.as_str()),
            sea_query::Expr::val(fields_json.clone()),
            sea_query::Expr::val(fields_failure.clone()),
            sea_query::Expr::val(diagnostics_json.as_str()),
            sea_query::Expr::val(diagnostics_truncated),
            sea_query::Expr::val(coral_db::UnixNanos::new(20 + i64::try_from(index).unwrap())),
            sea_query::Expr::val(1_i64),
            sea_query::Expr::val(default_access_state.as_str()),
        ]);
    }
    tx.execute(insert)
        .await
        .expect("clone 49 wide Private Tools");
    tx.commit().await.unwrap();

    fixture.converge().await;

    let page = fixture
        .search
        .search(
            &principal,
            &workspace_id,
            &SearchRequest::query(SearchQuery::parse("paging").expect("query"))
                .with_limit(SearchLimit::parse(50).expect("limit 50")),
        )
        .await
        .expect("search 50 wide hits");

    assert_eq!(page.hits().len(), 50);

    let projected = serde_json::to_string(&crate::projection::search(&page)).unwrap();
    assert!(
        projected.len() <= crate::SEARCH_PAGE_MAX_BYTES,
        "projected page {} bytes exceeds SEARCH_PAGE_MAX_BYTES ({})",
        projected.len(),
        crate::SEARCH_PAGE_MAX_BYTES
    );
    assert!(
        !projected.contains("field1799"),
        "declarations must be excluded from search hits"
    );

    for hit in page.hits() {
        let sig = hit.signature_line();
        assert!(
            sig.len() <= SIGNATURE_LINE_MAX_BYTES,
            "signature line too long ({} > {SIGNATURE_LINE_MAX_BYTES}): {sig}",
            sig.len()
        );
        assert!(
            sig.ends_with(CUT_MARKER),
            "wide signature line must end with CUT_MARKER: {sig}"
        );
        assert!(!hit.complete(), "wide signature line must not be complete");

        let snippet = hit.description_snippet();
        assert!(
            snippet.len() <= SNIPPET_MAX_BYTES,
            "description snippet too long ({} > {SNIPPET_MAX_BYTES}): {snippet}",
            snippet.len()
        );
        assert!(
            snippet.starts_with("Filler words before the match."),
            "description snippet must start with the description prefix: {snippet}"
        );
        assert!(
            snippet.ends_with(CUT_MARKER),
            "long description snippet must end with CUT_MARKER: {snippet}"
        );
        assert!(
            !snippet.contains("paging"),
            "description snippet must be a prefix, not a late-match excerpt: {snippet}"
        );
    }
}

/// The Private Provider of `scope`'s Workspace.
async fn private_provider(fixture: &TestModules, scope: &TracerScope) -> coral_provider::Provider {
    let mut transaction = fixture.search.database.begin_read_snapshot().await.unwrap();
    let provider = coral_provider::authored_tool_provider_in_transaction(
        &mut transaction,
        &scope.workspace_id,
        coral_catalog::AuthoredToolKind::Private,
    )
    .await
    .unwrap()
    .expect("the Workspace's Private Provider");
    transaction.rollback().await.unwrap();
    provider
}

// Catches: a Private Tool's description that ignores an Owner's rule over
// its declared default, or a search or describe that shows a Private Tool a rule or
// a disabled Private Provider stops.
#[tokio::test]
async fn search_and_describe_read_a_private_tools_rule_and_its_providers_state() {
    let fixture = TestModules::new().await;
    let scope = TracerScope::new(&fixture).await;
    let provider = private_provider(&fixture, &scope).await;
    let target = ToolPolicyTarget::new(
        scope.workspace_id.clone(),
        provider.id().clone(),
        scope.saved.id().tool_key(),
    );
    let found = || async {
        scope
            .query(&fixture, "formatForecast")
            .await
            .hits()
            .iter()
            .any(|hit| hit.call_path().as_str() == TracerScope::FUNCTION)
    };
    let approval = || async {
        match scope.describe(&fixture, TracerScope::FUNCTION).await {
            Ok(described) => match described.authoring() {
                AuthoringDescription::AuthoredTool(private) => Some(private.approval_requirement()),
                AuthoringDescription::Tool(_) => panic!("the tracer function is a Private Tool"),
            },
            Err(Error::AuthoringDescriptionNotFound) => None,
            Err(error) => panic!("describe failed: {error:?}"),
        }
    };
    for (at, state, described) in [
        (
            40,
            ToolAccessState::ApprovalRequired,
            Some(ApprovalRequirement::Required),
        ),
        (41, ToolAccessState::Disabled, None),
        (
            42,
            ToolAccessState::Enabled,
            Some(ApprovalRequirement::NotRequired),
        ),
    ] {
        fixture
            .policies
            .set_access_state(&change(scope.user.clone(), at, 'c'), target.clone(), state)
            .await
            .expect("set the Owner's rule");
        assert_eq!(approval().await, described, "{state:?}");
        assert_eq!(found().await, described.is_some(), "{state:?}");
    }
    fixture
        .providers
        .disable_provider(
            &change(scope.user.clone(), 50, 'd'),
            &scope.workspace_id,
            provider.id(),
            &provider.if_match(),
        )
        .await
        .expect("disable the Private Provider");
    assert_eq!(approval().await, None, "a disabled Private Provider");
    assert!(!found().await, "a disabled Private Provider");
}

// Catches: the Private Provider reported as having no Tool ready because its
// own Generation holds none, whatever Private Tools exist, or its lifecycle
// blocker lost with it.
#[tokio::test]
async fn the_private_provider_is_not_blocked_for_tools_its_generation_never_holds() {
    let fixture = TestModules::new().await;
    let scope = TracerScope::new(&fixture).await;
    let provider = private_provider(&fixture, &scope).await;
    let blockers = || async {
        fixture
            .search
            .inspect_provider_readiness_for(&scope.user, &scope.workspace_id, provider.id())
            .await
            .expect("inspect the Private Provider")
            .blockers
    };
    assert_eq!(blockers().await, vec![]);
    fixture
        .providers
        .disable_provider(
            &change(scope.user.clone(), 50, 'd'),
            &scope.workspace_id,
            provider.id(),
            &provider.if_match(),
        )
        .await
        .expect("disable the Private Provider");
    assert_eq!(
        blockers().await,
        vec![coral_provider::access::ProviderBlocker::ProviderDisabled]
    );
}

#[tokio::test]
async fn describe_returns_exact_descriptions_and_only_owned_source() {
    let fixture = TestModules::new().await;
    let scope = TracerScope::new(&fixture).await;
    let described_tool = scope
        .describe(&fixture, TracerScope::TOOL)
        .await
        .expect("describe exact Tool");
    let AuthoringDescription::Tool(tool) = described_tool.authoring() else {
        panic!("the tracer path is a Tool");
    };
    assert_eq!(tool.call_path().as_str(), TracerScope::TOOL);
    assert_eq!(tool.tags(), ["forecast", "weather"]);
    assert_eq!(
        tool.guidance(),
        Some("Use a stable location identifier when one is available.")
    );
    assert_eq!(
        tool.provider_call_root().as_str(),
        "coral.providers.weather"
    );
    assert_eq!(tool.provider_id(), &scope.published.provider_id);
    let declaration = tool.typescript_declaration();
    assert!(
        declaration.contains(
            "export default function (): Promise<HttpResult<{ \"temperatureC\": number }"
        )
    );
    assert!(declaration.ends_with(", 200, \"application/json\">>;"));
    assert!(described_tool.authored_tool_detail().is_none());

    let described_private_tool = scope
        .describe(&fixture, TracerScope::FUNCTION)
        .await
        .expect("describe exact Private Tool");
    let declaration = described_private_tool.authoring().typescript_declaration();
    assert_eq!(
        declaration,
        scope.saved.declaration().as_str(),
        "describe returns the exact compiler-emitted self-contained declaration"
    );
    assert!(declaration.contains("interface Forecast"));
    assert!(!declaration.contains(SAVED_SOURCE_CANARY));
    let editable = described_private_tool
        .authored_tool_detail()
        .expect("owned Private Tool editable detail");
    assert!(editable.source().as_str().contains(SAVED_SOURCE_CANARY));
    assert_eq!(editable.diagnostics(), scope.saved.diagnostics());
    assert_eq!(
        editable.diagnostics_truncated(),
        scope.saved.diagnostics_truncated()
    );

    // A Private Tool's description is a Tool Description of the
    // Workspace's Private Provider.
    let AuthoringDescription::AuthoredTool(private) = described_private_tool.authoring() else {
        panic!("the tracer function is a Private Tool");
    };
    let provider = private_provider(&fixture, &scope).await;
    assert_eq!(private.provider_id(), provider.id());
    assert_eq!(private.provider_display_name(), "Private");
    assert_eq!(
        private.approval_requirement(),
        ApprovalRequirement::NotRequired
    );
    assert_eq!(private.revision(), scope.saved.revision());
    let projected = crate::projection::exact_description(&described_private_tool);
    for (field, expected) in [
        ("/kind", serde_json::json!("private_tool")),
        ("/provider_id", serde_json::json!(provider.id().to_string())),
        ("/provider_display_name", serde_json::json!("Private")),
        ("/approval_required", serde_json::json!(false)),
        ("/revision", serde_json::json!(scope.saved.revision())),
    ] {
        assert_eq!(projected.pointer(field), Some(&expected), "{field}");
    }

    // Another Principal of the Workspace describes nothing at that path.
    let member = organization_user(fixture.search.database.clone(), "user:describe-member").await;
    fixture
        .workspaces
        .set_membership(
            &change(scope.user.clone(), 50, '5'),
            &scope.workspace_id,
            &member,
            coral_workspace::WorkspaceRole::Member,
        )
        .await
        .unwrap();
    let elsewhere = fixture
        .search
        .describe(
            &AuthenticatedPrincipal::user(member),
            &scope.workspace_id,
            &CallPath::parse(TracerScope::FUNCTION).expect("Call Path"),
            &[],
        )
        .await;
    assert!(
        matches!(elsewhere, Err(Error::AuthoringDescriptionNotFound)),
        "{elsewhere:?}"
    );
}

#[tokio::test]
async fn search_and_describe_never_read_private_material_or_dispatch_upstream() {
    let fixture = TestModules::new().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback listener");
    let upstream_url = format!("http://{}", listener.local_addr().expect("listener addr"));
    let scope = TracerScope::at(&fixture, &upstream_url).await;
    for private_term in [
        ACCOUNT_LABEL_CANARY,
        RAW_SCHEMA_CANARY,
        EXECUTION_BINDING_CANARY,
        SAVED_SOURCE_CANARY,
    ] {
        assert!(
            scope.query(&fixture, private_term).await.hits().is_empty(),
            "search leaked {private_term}"
        );
    }
    for path in [TracerScope::TOOL, TracerScope::FUNCTION] {
        scope
            .describe(&fixture, path)
            .await
            .expect("describe tracer");
    }
    tokio::task::yield_now().await;
    let _no_dispatch =
        tokio::time::timeout(std::time::Duration::from_millis(50), listener.accept())
            .await
            .expect_err("search and describe must never dispatch upstream");
}

#[tokio::test]
async fn disabled_tool_leaves_search_and_describe() {
    let fixture = TestModules::new().await;
    let scope = TracerScope::new(&fixture).await;
    fixture
        .policies
        .set_access_state(
            &change(scope.user.clone(), 50, '5'),
            scope.published.policy_target.clone(),
            ToolAccessState::Disabled,
        )
        .await
        .expect("disable tracer Tool");
    let after_disable = fixture
        .search
        .search(
            &scope.principal,
            &scope.workspace_id,
            &SearchRequest::list(),
        )
        .await
        .expect("list after policy change");
    assert_eq!(
        after_disable
            .hits()
            .iter()
            .map(|result| result.call_path().as_str())
            .collect::<Vec<_>>(),
        [TracerScope::FUNCTION]
    );
    assert!(matches!(
        scope.describe(&fixture, TracerScope::TOOL).await,
        Err(Error::AuthoringDescriptionNotFound)
    ));
}

#[tokio::test]
async fn private_tool_replacement_and_corrupt_relevance_keep_exact_descriptions() {
    let fixture = TestModules::new().await;
    let scope = TracerScope::new(&fixture).await;
    let replaced = fixture
        .save_tracer(
            &scope.principal,
            &scope.workspace_id,
            "Format the current weather forecast",
            60,
        )
        .await;
    let described_replacement = scope
        .describe(&fixture, TracerScope::FUNCTION)
        .await
        .expect("describe replacement");
    assert_eq!(
        described_replacement.authoring().description(),
        "Format the current weather forecast"
    );
    assert_eq!(
        described_replacement.authoring().typescript_declaration(),
        replaced.declaration().as_str()
    );

    tool_faults::corrupt_declaration_fields(
        &fixture.search.database,
        &scope.workspace_id,
        replaced.id(),
    )
    .await;
    // The Private Tool's row still holds this declaration field.
    assert!(
        scope
            .query(&fixture, "temperatureC")
            .await
            .hits()
            .iter()
            .any(|item| item.call_path().as_str() == TracerScope::FUNCTION),
        "a hit never reads the declaration fields, so their corruption hides nothing"
    );
    let listing_with_corrupt_relevance = fixture
        .search
        .search(
            &scope.principal,
            &scope.workspace_id,
            &SearchRequest::list(),
        )
        .await
        .expect("listing must not consult relevance material");
    assert!(
        listing_with_corrupt_relevance
            .hits()
            .iter()
            .any(|item| item.call_path().as_str() == TracerScope::FUNCTION)
    );
    scope
        .describe(&fixture, TracerScope::FUNCTION)
        .await
        .expect("exact description must not decode relevance material");
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one fixture specifies both independent ranking lanes"
)]
async fn relevance_combines_metadata_and_schema_lanes_before_call_path_ties() {
    let fixture = TestModules::new().await;
    let user = organization_user(fixture.search.database.clone(), "user:search-ranking").await;
    let principal = AuthenticatedPrincipal::user(user.clone());
    let workspace_id = fixture.create_workspace(&user).await;
    let document = r#"{
      "openapi": "3.1.0",
      "info": {"title": "Ranking Provider", "version": "1"},
      "servers": [{"url": "https://example.test"}],
      "security": [],
      "paths": {
        "/alpha": {
          "get": {
            "operationId": "alphaData",
            "summary": "Retrieve a report",
            "parameters": [{
              "name": "weather",
              "in": "query",
              "schema": {"type": "string", "description": "Weather station"}
            }],
            "responses": {"200": {"description": "Report"}}
          }
        },
        "/zeta": {
          "get": {
            "operationId": "zetaReport",
            "summary": "Weather forecast",
            "responses": {"200": {"description": "Forecast"}}
          }
        }
      }
    }"#;
    let setup = fixture
        .providers
        .prepare_openapi_fixture(
            &change(user.clone(), 20, '2'),
            &workspace_id,
            OpenApiDocument::parse(document).expect("OpenAPI document"),
        )
        .await
        .expect("create Provider Setup");
    fixture
        .providers
        .publish_workspace_provider(
            &change(user, 30, '3'),
            WorkspaceProviderPublicationRequest::new(
                ManagementRequestId::parse("61000000-0000-4000-8000-000000000001")
                    .expect("request id"),
                workspace_id.clone(),
                setup.id().clone(),
                ProviderNamespace::parse("ranking").expect("namespace"),
                CredentialRoute::None,
            ),
        )
        .await
        .expect("publish ranking Provider")
        .skip_search();

    fixture.converge().await;
    let results = fixture
        .search
        .search(
            &principal,
            &workspace_id,
            &SearchRequest::query(SearchQuery::parse("weather").expect("query")),
        )
        .await
        .expect("rank search results");

    assert_eq!(
        results
            .hits()
            .iter()
            .map(|result| result.call_path().as_str())
            .collect::<Vec<_>>(),
        [
            "coral.providers.ranking.zetaReport",
            "coral.providers.ranking.alphaData",
        ],
        "a strong metadata match ranks ahead of a schema-field-only match"
    );

    let call_path_results = fixture
        .search
        .search(
            &principal,
            &workspace_id,
            &SearchRequest::query(SearchQuery::parse("alphaData").expect("query")),
        )
        .await
        .expect("search complete Call Path");
    assert_eq!(
        call_path_results
            .hits()
            .first()
            .map(|result| result.call_path().as_str()),
        Some("coral.providers.ranking.alphaData"),
        "a Tool's name finds it first"
    );

    let schema_description_results = fixture
        .search
        .search(
            &principal,
            &workspace_id,
            &SearchRequest::query(SearchQuery::parse("station").expect("query")),
        )
        .await
        .expect("search authoritative schema descriptions");
    assert_eq!(
        schema_description_results
            .hits()
            .iter()
            .map(|result| result.call_path().as_str())
            .collect::<Vec<_>>(),
        ["coral.providers.ranking.alphaData"],
        "schema-field retrieval derives from authoritative schemas rather than generated TypeScript text"
    );
}

#[tokio::test]
async fn openapi_declaration_paths_follow_references_unions_arrays_and_recursion() {
    let fixture = TestModules::new().await;
    let user =
        organization_user(fixture.search.database.clone(), "user:openapi-search-paths").await;
    let principal = AuthenticatedPrincipal::user(user.clone());
    let workspace_id = fixture.create_workspace(&user).await;
    let document = r##"{
      "openapi": "3.1.0",
      "info": {"title": "Graph Search", "version": "1"},
      "servers": [{"url": "https://example.test"}],
      "security": [],
      "paths": {
        "/graph": {
          "get": {
            "operationId": "inspectGraph",
            "parameters": [{
              "name": "filters",
              "in": "query",
              "schema": {
                "type": "array",
                "items": {"$ref": "#/components/schemas/Filter"}
              }
            }],
            "responses": {
              "200": {
                "description": "ok",
                "content": {
                  "application/json": {
                    "schema": {
                      "type": "array",
                      "items": {
                        "oneOf": [
                          {"$ref": "#/components/schemas/Result"},
                          {
                            "type": "object",
                            "properties": {
                              "alternate": {
                                "type": "string",
                                "description": "Fallback branch marker"
                              }
                            }
                          }
                        ]
                      }
                    }
                  }
                }
              }
            }
          }
        }
      },
      "components": {
        "schemas": {
          "Filter": {
            "type": "object",
            "properties": {
              "label": {"type": "string", "description": "Recursive filter label"},
              "next": {"$ref": "#/components/schemas/Filter"}
            }
          },
          "Result": {
            "type": "object",
            "properties": {
              "status": {"type": "string", "enum": ["ready", "waiting"]}
            }
          }
        }
      }
    }"##;
    fixture
        .publish_openapi(&user, &workspace_id, document, "graph", 20)
        .await;

    fixture.converge().await;
    // Only `input.filters[].label`, `result.data[].status` and
    // `result.data[].alternate` hold these words.
    for query in ["recursive filter", "waiting", "fallback branch"] {
        let page = fixture
            .search
            .search(
                &principal,
                &workspace_id,
                &SearchRequest::query(SearchQuery::parse(query).expect("query")),
            )
            .await
            .expect("search schema graph fields");
        assert_eq!(
            page.hits()
                .iter()
                .map(|hit| hit.call_path().as_str())
                .collect::<Vec<_>>(),
            ["coral.providers.graph.inspectGraph"],
            "query {query:?}"
        );
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one compact corpus covers Provider projection path semantics"
)]
async fn provider_declaration_paths_match_the_authoritative_typescript_surface() {
    let fixture = TestModules::new().await;
    let user = organization_user(
        fixture.search.database.clone(),
        "user:provider-declaration-path-semantics",
    )
    .await;
    let principal = AuthenticatedPrincipal::user(user.clone());
    let workspace_id = fixture.create_workspace(&user).await;
    let document = r#"{
      "openapi":"3.1.0",
      "info":{"title":"Projection Corpus","version":"1"},
      "servers":[{"url":"https://example.test"}],
      "security":[],
      "paths":{"/project":{"post":{
        "operationId":"projectSurface",
        "requestBody":{"content":{"application/json":{"schema":{
          "type":"object",
          "properties":{
            "visibleInput":{"type":"string","description":"visiblealpha"},
            "hiddenInput":{"type":"string","readOnly":true,"description":"hiddenalpha"}
          },
          "additionalProperties":false
        }}}},
        "responses":{"200":{
          "description":"ok",
          "headers":{"X-Hidden":{"schema":{"type":"string","description":"headergamma"}}},
          "content":{"application/json":{"schema":{
            "type":"object",
            "properties":{
              "visibleOutput":{"type":"string","description":"visiblebeta"},
              "hiddenOutput":{"type":"string","writeOnly":true,"description":"hiddenbeta"},
              "tuple":{"type":"array","prefixItems":[{"type":"object","properties":{"tupleMember":{"type":"string","description":"tuplegamma"}}}],"items":false}
            },
            "additionalProperties":false
          }}}
        }}
      }}}
    }"#;
    fixture
        .publish_openapi(&user, &workspace_id, document, "projection", 20)
        .await;
    fixture
        .publish_openapi(
            &user,
            &workspace_id,
            r#"{
              "openapi":"3.1.0",
              "info":{"title":"Argumentless","version":"1"},
              "servers":[{"url":"https://example.test"}],
              "security":[],
              "paths":{"/ping":{"get":{"operationId":"ping","summary":"Ping","responses":{"200":{"description":"ok","content":{"application/json":{"schema":{"type":"string"}}}}}}}}
            }"#,
            "argumentless",
            30,
        )
        .await;

    fixture.converge().await;
    // Only `input.body.visibleInput`, `result.data.visibleOutput` and
    // `result.data.tuple[].tupleMember` hold these words.
    for query in ["visiblealpha", "visiblebeta", "tuplegamma"] {
        let page = fixture
            .search
            .search(
                &principal,
                &workspace_id,
                &SearchRequest::query(SearchQuery::parse(query).expect("query")),
            )
            .await
            .expect("search visible declaration field");
        assert_eq!(
            page.hits()
                .first()
                .map(|result| result.call_path().as_str()),
            Some("coral.providers.projection.projectSurface"),
            "query {query:?}"
        );
    }
    let argumentless = fixture
        .search
        .search(
            &principal,
            &workspace_id,
            &SearchRequest::query(SearchQuery::parse("input").expect("query")).with_provider(
                &crate::ProviderCallRoot::parse("coral.providers.argumentless").expect("namespace"),
            ),
        )
        .await
        .expect("search argumentless Tool");
    assert!(
        argumentless.hits().is_empty(),
        "an omitted input parameter is not indexed"
    );

    for omitted in ["hiddenalpha", "hiddenbeta", "headergamma", "false"] {
        let page = fixture
            .search
            .search(
                &principal,
                &workspace_id,
                &SearchRequest::query(SearchQuery::parse(omitted).expect("query")),
            )
            .await
            .expect("search omitted declaration field");
        assert!(
            page.hits().is_empty(),
            "indexed omitted field {omitted:?}: {:?}",
            page.hits()
                .iter()
                .map(|item| item.call_path().as_str())
                .collect::<Vec<_>>()
        );
    }
}

#[tokio::test]
#[expect(
    clippy::indexing_slicing,
    reason = "the committed ranking corpus asserts known nonempty result pages"
)]
async fn synthetic_ranking_corpus_covers_phrase_weights_coverage_and_ties() {
    let fixture = TestModules::new().await;
    let user = organization_user(
        fixture.search.database.clone(),
        "user:synthetic-ranking-corpus",
    )
    .await;
    let principal = AuthenticatedPrincipal::user(user.clone());
    let workspace_id = fixture.create_workspace(&user).await;
    let document = r#"{
      "openapi":"3.1.0",
      "info":{"title":"Synthetic Corpus","version":"1"},
      "servers":[{"url":"https://example.test"}],
      "security":[],
      "paths":{
        "/cross":{"get":{"operationId":"opCross","summary":"Invoice records","parameters":[{"name":"archive","in":"query","schema":{"type":"string"}}],"responses":{"200":{"description":"ok"}}}},
        "/metadata":{"get":{"operationId":"opMetadata","summary":"Invoice archive","responses":{"200":{"description":"ok"}}}},
        "/declaration":{"get":{"operationId":"opDeclaration","summary":"General records","parameters":[{"name":"invoice","in":"query","schema":{"type":"string"}},{"name":"archive","in":"query","schema":{"type":"string"}}],"responses":{"200":{"description":"ok"}}}},
        "/coverage":{"get":{"operationId":"opCoverage","summary":"Ledger recent","responses":{"200":{"description":"ok"}}}},
        "/partial":{"get":{"operationId":"opPartial","summary":"Ledger entries","responses":{"200":{"description":"ok"}}}},
        "/tie-a":{"get":{"operationId":"alphaTie","summary":"Quartz lookup","responses":{"200":{"description":"ok"}}}},
        "/tie-b":{"get":{"operationId":"gammaTie","summary":"Quartz lookup","responses":{"200":{"description":"ok"}}}}
      }
    }"#;
    fixture
        .publish_openapi(&user, &workspace_id, document, "corpus", 20)
        .await;

    fixture.converge().await;
    let fusion = fixture
        .search
        .search(
            &principal,
            &workspace_id,
            &SearchRequest::query(SearchQuery::parse("invoice archive").expect("query")),
        )
        .await
        .expect("rank fused corpus");
    assert_eq!(
        fusion
            .hits()
            .iter()
            .map(|item| item.call_path().as_str())
            .collect::<Vec<_>>(),
        [
            "coral.providers.corpus.opMetadata",
            "coral.providers.corpus.opCross",
            "coral.providers.corpus.opDeclaration",
        ],
        "a whole-query phrase ranks first, then a title match over declaration paths alone"
    );

    let coverage = fixture
        .search
        .search(
            &principal,
            &workspace_id,
            &SearchRequest::query(SearchQuery::parse("ledger recent").expect("query")),
        )
        .await
        .expect("rank term coverage");
    assert_eq!(
        coverage.hits()[0].call_path().as_str(),
        "coral.providers.corpus.opCoverage"
    );

    let ties = fixture
        .search
        .search(
            &principal,
            &workspace_id,
            &SearchRequest::query(SearchQuery::parse("quartz").expect("query")),
        )
        .await
        .expect("rank deterministic ties");
    assert_eq!(
        ties.hits()
            .iter()
            .map(|item| item.call_path().as_str())
            .collect::<Vec<_>>(),
        [
            "coral.providers.corpus.alphaTie",
            "coral.providers.corpus.gammaTie",
        ],
        "rows of equal text and length tie and follow Call Path order"
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one phrase corpus and one table cover the phrase rule of each field"
)]
async fn phrase_points_match_whole_words_and_favor_a_whole_field() {
    let fixture = TestModules::new().await;
    let user = organization_user(fixture.search.database.clone(), "user:phrase-points").await;
    let principal = AuthenticatedPrincipal::user(user.clone());
    let workspace_id = fixture.create_workspace(&user).await;
    // The two tools an agent wants carry long text, as their large
    // schemas do in the GitHub catalog, so their length lowers their score
    // below the short decoys'.
    let long = "Drafts are available in public repositories with paid plans. ".repeat(12);
    let document = r#"{
      "openapi":"3.1.0",
      "info":{"title":"Pull Requests","version":"1"},
      "servers":[{"url":"https://example.test"}],
      "security":[],
      "paths":{
        "/bypass":{"get":{"operationId":"interactions/getBypassList","summary":"Get the creation cap bypass list","description":"Users on this list can create pull requests regardless of the cap.","responses":{"200":{"description":"ok"}}}},
        "/pulls":{"post":{"operationId":"pulls/create","summary":"Create a pull request","description":"LONG","responses":{"200":{"description":"ok"}}}},
        "/pulls/{number}":{"get":{"operationId":"pulls/get","summary":"Get a pull request","description":"LONG","parameters":[{"name":"number","in":"path","required":true,"schema":{"type":"integer"}}],"responses":{"200":{"description":"ok"}}}},
        "/pulls/{number}/reviews/{id}":{"get":{"operationId":"pulls/getReview","summary":"Get a review for a pull request","parameters":[{"name":"number","in":"path","required":true,"schema":{"type":"integer"}},{"name":"id","in":"path","required":true,"schema":{"type":"integer"}}],"responses":{"200":{"description":"ok"}}}},
        "/pulls/{number}/reviews":{"post":{"operationId":"pulls/createReview","summary":"Create a review for a pull request","parameters":[{"name":"number","in":"path","required":true,"schema":{"type":"integer"}}],"responses":{"200":{"description":"ok"}}}},
        "/stacks":{"post":{"operationId":"pullRequestStacks/create","summary":"Create a pull request stack","responses":{"200":{"description":"ok"}}}},
        "/checks/rerun":{"get":{"operationId":"checks/getRerun","summary":"Tracer rerun details","description":"LONG","responses":{"200":{"description":"ok"}}}},
        "/runs":{"get":{"operationId":"runs/list","summary":"Get every rerun now","responses":{"200":{"description":"ok"}}}},
        "/drafts":{"post":{"operationId":"drafts/open","summary":"Open a draft review for a team","description":"LONG","responses":{"200":{"description":"ok"}}}},
        "/drafts/all":{"get":{"operationId":"drafts/list","summary":"Open draft and review drafts","responses":{"200":{"description":"ok"}}}},
        "/pulls/merge":{"put":{"operationId":"pulls/merge","summary":"Merge a pull request now","description":"LONG","responses":{"200":{"description":"ok"}}}},
        "/merges":{"get":{"operationId":"merges/list","summary":"MERGE PULL REQUESTS","responses":{"200":{"description":"ok"}}}},
        "/merges/tool":{"get":{"operationId":"merges/tool","summary":"MERGE PULLREQUEST NOW","responses":{"200":{"description":"ok"}}}},
        "/hooks/then":{"post":{"operationId":"hooks/then","summary":"Chain a hook","responses":{"200":{"description":"ok"}}}},
        "/hooks/then/review":{"post":{"operationId":"hooks/thenReview","summary":"Chain a hook review","responses":{"200":{"description":"ok"}}}},
        "/widgets":{"get":{"operationId":"widgets/lookup","summary":"Look up a widget","parameters":[{"name":"zorble_quint","in":"query","schema":{"type":"string"}}],"responses":{"200":{"description":"ok"}}}},
        "/gadgets":{"get":{"operationId":"gadgets/list","summary":"Quint values for each zorble","responses":{"200":{"description":"ok"}}}}
      }
    }"#
    .replace("LONG", long.trim_end());
    fixture
        .publish_openapi(&user, &workspace_id, &document, "github", 20)
        .await;

    fixture.converge().await;
    for (query, expected_first, reason) in [
        (
            "create pull request",
            "pulls.create",
            "a plural in a description is not the phrase, and a title equal to the query \
             but for `a` outranks a title that only contains it",
        ),
        (
            "create a pull request",
            "pulls.create",
            "a whole title outranks a title that contains it",
        ),
        (
            "pulls.create",
            "pulls.create",
            "a whole name outranks the camelCase names it begins",
        ),
        (
            "hooks.then",
            "hooks._then",
            "`_` separates words, so the escaped name `_then` is the whole name",
        ),
        (
            "create a pull request stack",
            "pullRequestStacks.create",
            "an exact title still ranks first",
        ),
        (
            "get rerun",
            "checks.getRerun",
            "a camelCase edge also separates the phrase's words, so the name \
             `getRerun` holds `get rerun`",
        ),
        (
            "open draft review",
            "drafts.open",
            "a field holds the phrase with a/an/the between its words",
        ),
        (
            "merge pull request",
            "pulls.merge",
            "a capital is a camelCase edge only after a lowercase letter or a digit, \
             so neither `REQUESTS` nor `PULLREQUEST` holds the phrase",
        ),
        (
            "zorble quint",
            "gadgets.list",
            "schema text adds no phrase points, so a parameter that holds the phrase \
             ranks below a title that holds its words in another order",
        ),
    ] {
        let page = fixture
            .search
            .search(
                &principal,
                &workspace_id,
                &SearchRequest::query(SearchQuery::parse(query).expect("query")),
            )
            .await
            .expect("rank phrase corpus");
        let order = page
            .hits()
            .iter()
            .map(|item| item.call_path().as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            order.first().copied(),
            Some(format!("coral.providers.github.{expected_first}").as_str()),
            "query {query:?}: {reason}; order {order:?}"
        );
    }
}

#[tokio::test]
async fn mcp_publication_prepares_schema_field_paths_for_search() {
    let fixture = TestModules::new().await;
    let user = organization_user(fixture.search.database.clone(), "user:mcp-search-index").await;
    let principal = AuthenticatedPrincipal::user(user.clone());
    let workspace_id = fixture.create_workspace(&user).await;
    let snapshot = r#"{
      "protocolVersion": "2025-11-25",
      "serverInfo": {"name": "records", "title": "Records", "version": "1"},
      "server": {"transport": "streamable_http", "url": "https://example.test/mcp"},
      "capabilities": {"tools": {}},
      "tools": [{
        "name": "lookup_records",
        "title": "Record lookup",
        "description": "Find records in one tenant.",
        "inputSchema": {
          "type": "object",
          "properties": {
            "tenant": {"type": "string", "description": "Tenant partition identifier"}
          }
        },
        "outputSchema": {
          "type": "object",
          "properties": {
            "status": {"type": "string", "enum": ["active", "archived"]}
          }
        },
        "annotations": {"readOnlyHint": true}
      }]
    }"#;
    let setup = fixture
        .providers
        .prepare_mcp_fixture(
            &change(user.clone(), 20, '2'),
            &workspace_id,
            McpDiscoverySnapshot::parse(snapshot).expect("MCP snapshot"),
        )
        .await
        .expect("create MCP Provider Setup");
    fixture
        .providers
        .publish_workspace_provider(
            &change(user, 30, '3'),
            WorkspaceProviderPublicationRequest::new(
                ManagementRequestId::parse("61000000-0000-4000-8000-000000000004")
                    .expect("request id"),
                workspace_id.clone(),
                setup.id().clone(),
                ProviderNamespace::parse("records").expect("namespace"),
                CredentialRoute::None,
            ),
        )
        .await
        .expect("publish MCP Provider")
        .skip_search();

    fixture.converge().await;
    // Only `input.tenant` and `result.data.structuredContent.status` hold
    // these words.
    for query in ["tenant partition", "archived"] {
        let page = fixture
            .search
            .search(
                &principal,
                &workspace_id,
                &SearchRequest::query(SearchQuery::parse(query).expect("query")),
            )
            .await
            .expect("search MCP schema fields");
        let result = page.hits().first().expect("MCP search result");
        assert_eq!(
            result.call_path().as_str(),
            "coral.providers.records.lookupRecords",
            "query {query:?}"
        );
    }
}

#[tokio::test]
async fn an_mcp_listing_without_an_output_schema_keeps_its_inputs_and_text_result_in_the_line() {
    let fixture = TestModules::new().await;
    let user = organization_user(fixture.search.database.clone(), "user:mcp-signature").await;
    let principal = AuthenticatedPrincipal::user(user.clone());
    let workspace_id = fixture.create_workspace(&user).await;
    // Shaped like an issue tracker's `list_issues`: a long `fields` enum
    // declared first, and no output schema, so the result is text.
    let fields = "id identifier title description priority estimate state assignee creator \
                  team project cycle labels parent children createdAt updatedAt startedAt \
                  completedAt canceledAt dueDate url branchName attachments comments \
                  subscribers relations reactions"
        .split_whitespace()
        .collect::<Vec<_>>();
    let snapshot = serde_json::json!({
      "protocolVersion": "2025-11-25",
      "serverInfo": {"name": "tracker", "title": "Tracker", "version": "1"},
      "server": {"transport": "streamable_http", "url": "https://example.test/mcp"},
      "capabilities": {"tools": {}},
      "tools": [{
        "name": "list_issues",
        "description": "List issues in the workspace.",
        "inputSchema": {
          "type": "object",
          "properties": {
            "fields": {"type": "array", "items": {"type": "string", "enum": fields}},
            "query": {"type": "string"},
            "team": {"type": "string"},
            "limit": {"type": "integer"}
          }
        },
        "annotations": {"readOnlyHint": true}
      }]
    });
    let setup = fixture
        .providers
        .prepare_mcp_fixture(
            &change(user.clone(), 20, '2'),
            &workspace_id,
            McpDiscoverySnapshot::parse(&snapshot.to_string()).expect("MCP snapshot"),
        )
        .await
        .expect("create MCP Provider Setup");
    fixture
        .providers
        .publish_workspace_provider(
            &change(user, 30, '3'),
            WorkspaceProviderPublicationRequest::new(
                ManagementRequestId::parse("61000000-0000-4000-8000-000000000005")
                    .expect("request id"),
                workspace_id.clone(),
                setup.id().clone(),
                ProviderNamespace::parse("tracker").expect("namespace"),
                CredentialRoute::None,
            ),
        )
        .await
        .expect("publish MCP Provider")
        .skip_search();
    fixture.converge().await;

    let page = fixture
        .search
        .search(&principal, &workspace_id, &SearchRequest::list())
        .await
        .expect("list MCP Tools");

    let [hit] = page.hits() else {
        panic!("one MCP Tool hit: {:?}", page.hits());
    };
    let line = "listIssues(input: { limit?: number; query?: string; team?: string; … }): Promise<{ data: { content: Array<McpContentBlock> } }> // text, usually JSON, in data.content[0].text";
    assert_eq!(
        (hit.signature_line(), hit.complete()),
        (line, false),
        "the enum gives way to the other inputs, and the line says where the result is"
    );
    let projected = crate::projection::search(&page);
    assert_eq!(
        (
            projected.pointer("/hits/0/signature_line"),
            projected.pointer("/hits/0/complete")
        ),
        (
            Some(&serde_json::json!(line)),
            Some(&serde_json::json!(false))
        )
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "the fixture proves old and replacement search data switch at publication"
)]
async fn regeneration_atomically_replaces_the_active_search_generation() {
    let fixture = TestModules::new().await;
    let user = organization_user(fixture.search.database.clone(), "user:search-regeneration").await;
    let principal = AuthenticatedPrincipal::user(user.clone());
    let workspace_id = fixture.create_workspace(&user).await;
    let published = fixture
        .publish_tracer(&user, &workspace_id, "https://example.test")
        .await;

    fixture.converge().await;
    let before = fixture
        .search
        .search(
            &principal,
            &workspace_id,
            &SearchRequest::query(SearchQuery::parse("temperatureC").expect("query")),
        )
        .await
        .expect("search active Generation");
    assert_eq!(before.hits().len(), 1);

    let replacement = r#"{
      "openapi": "3.1.0",
      "info": {"title": "Weather Tracer v2", "version": "2"},
      "servers": [{"url": "https://example.test"}],
      "security": [],
      "paths": {
        "/forecast": {
          "get": {
            "operationId": "getForecast",
            "summary": "Get current humidity",
            "parameters": [{
              "name": "location",
              "in": "query",
              "schema": {"type": "string", "description": "Moisture station identifier"}
            }],
            "responses": {
              "200": {
                "description": "Humidity",
                "content": {
                  "application/json": {
                    "schema": {
                      "type": "object",
                      "properties": {"humidityPercent": {"type": "number"}},
                      "required": ["humidityPercent"]
                    }
                  }
                }
              }
            }
          }
        }
      }
    }"#;
    let setup = fixture
        .providers
        .prepare_openapi_fixture(
            &change(user.clone(), 50, '5'),
            &workspace_id,
            OpenApiDocument::parse(replacement).expect("replacement OpenAPI"),
        )
        .await
        .expect("create replacement Setup");
    fixture
        .providers
        .regenerate_provider(
            &change(user, 60, '6'),
            &IfMatch::any(),
            ProviderRegenerationRequest::new(
                ManagementRequestId::parse("61000000-0000-4000-8000-000000000002")
                    .expect("request id"),
                workspace_id.clone(),
                published.provider_id,
                setup.id().clone(),
                1,
            )
            .with_incompatible_configuration_confirmation(),
        )
        .await
        .expect("activate replacement Generation")
        .skip_search();

    fixture.converge().await;
    let old = fixture
        .search
        .search(
            &principal,
            &workspace_id,
            &SearchRequest::query(SearchQuery::parse("temperatureC").expect("query")),
        )
        .await
        .expect("search after activation");
    assert_eq!(old.hits(), []);
    let current = fixture
        .search
        .search(
            &principal,
            &workspace_id,
            &SearchRequest::query(SearchQuery::parse("moisture").expect("query")),
        )
        .await
        .expect("search replacement Generation");
    assert_eq!(current.hits().len(), 1);
    assert_eq!(
        current
            .hits()
            .first()
            .expect("current search result")
            .call_path()
            .as_str(),
        "coral.providers.weather.getForecast"
    );
}

#[tokio::test]
async fn oversized_declaration_regenerates_with_its_shallow_fields_searchable() {
    let fixture = TestModules::new().await;
    let user = organization_user(
        fixture.search.database.clone(),
        "user:search-oversized-declaration",
    )
    .await;
    let principal = AuthenticatedPrincipal::user(user.clone());
    let workspace_id = fixture.create_workspace(&user).await;
    let published = fixture
        .publish_tracer(&user, &workspace_id, "https://example.test")
        .await;
    let bulk = (0..8_300)
        .map(|index| {
            (
                format!("f{index:04}"),
                serde_json::json!({"type": "boolean"}),
            )
        })
        .collect::<serde_json::Map<_, _>>();
    let replacement = serde_json::json!({
        "openapi": "3.1.0",
        "info": {"title": "Oversized Declaration", "version": "2"},
        "servers": [{"url": "https://example.test"}],
        "security": [],
        "paths": {"/forecast": {"get": {
            "operationId": "getForecast",
            "summary": "Replacement with more fields than search indexes",
            "responses": {"200": {
                "description": "ok",
                "content": {"application/json": {"schema": {
                    "type": "object",
                    "properties": {
                        "bulk": {"type": "object", "properties": bulk},
                        "humidityPercent": {"type": "number"},
                    },
                }}},
            }},
        }}},
    });
    fixture
        .regenerate_workspace_provider(
            &change(user, 60, '6'),
            &workspace_id,
            &published.provider_id,
            &replacement,
        )
        .await;

    fixture.converge().await;
    let current = fixture
        .search
        .search(
            &principal,
            &workspace_id,
            &SearchRequest::query(SearchQuery::parse("humidityPercent").expect("query")),
        )
        .await
        .expect("search the oversized replacement");
    let [item] = current.hits() else {
        panic!("one oversized Tool match");
    };
    assert_eq!(
        item.call_path().as_str(),
        "coral.providers.weather.getForecast"
    );
    let deep = fixture
        .search
        .search(
            &principal,
            &workspace_id,
            &SearchRequest::query(SearchQuery::parse("f8299").expect("query")),
        )
        .await
        .expect("search a field past the index bound");
    assert!(
        deep.hits().is_empty(),
        "fields past the bound stay unindexed"
    );
}

#[tokio::test]
#[expect(
    clippy::indexing_slicing,
    reason = "the lazy-hydration fixture asserts one known result"
)]
#[expect(
    clippy::too_many_lines,
    reason = "one fixture covers lazy hydration, isolated corruption, and exact description"
)]
async fn relevance_retrieves_before_hydrating_complete_descriptions() {
    let fixture = TestModules::new().await;
    let user = organization_user(
        fixture.search.database.clone(),
        "user:search-lazy-hydration",
    )
    .await;
    let principal = AuthenticatedPrincipal::user(user.clone());
    let workspace_id = fixture.create_workspace(&user).await;
    let document = r#"{
      "openapi":"3.1.0",
      "info":{"title":"Lazy Provider","version":"1"},
      "servers":[{"url":"https://example.test"}],
      "security":[],
      "paths":{
        "/healthy":{"get":{"operationId":"healthyLookup","summary":"Find sapphire records","responses":{"200":{"description":"ok"}}}},
        "/broken":{"get":{"operationId":"brokenLookup","summary":"Find vermilion records","responses":{"200":{"description":"ok"}}}}
      }
    }"#;
    let lazy = fixture
        .publish_openapi(&user, &workspace_id, document, "lazy", 20)
        .await;
    fixture.converge().await;
    provider_faults::corrupt_tool_tags(
        &fixture.search.database,
        &workspace_id,
        &lazy,
        "brokenLookup",
    )
    .await;
    fixture
        .publish_openapi(
            &user,
            &workspace_id,
            r#"{
              "openapi":"3.1.0",
              "info":{"title":"Survivor","version":"1"},
              "servers":[{"url":"https://example.test"}],
              "security":[],
              "paths":{"/records":{"get":{"operationId":"durableLookup","summary":"Durable records","responses":{"200":{"description":"ok"}}}}}
            }"#,
            "survivor",
            30,
        )
        .await;

    fixture.converge().await;
    let partial = fixture
        .search
        .search(
            &principal,
            &workspace_id,
            &SearchRequest::query(SearchQuery::parse("records").expect("query")),
        )
        .await
        .expect("a healthy Provider survives authoritative corruption");
    let mut paths = partial
        .hits()
        .iter()
        .map(|item| item.call_path().as_str())
        .collect::<Vec<_>>();
    paths.sort_unstable();
    assert_eq!(
        paths,
        [
            "coral.providers.lazy.healthyLookup",
            "coral.providers.survivor.durableLookup",
        ],
        "a corrupt Tool leaves the page; its healthy sibling stays"
    );

    let healthy = fixture
        .search
        .search(
            &principal,
            &workspace_id,
            &SearchRequest::query(SearchQuery::parse("sapphire").expect("query")),
        )
        .await
        .expect("an unranked corrupt description must not be loaded");
    assert_eq!(healthy.hits().len(), 1);
    assert_eq!(
        healthy.hits()[0].call_path().as_str(),
        "coral.providers.lazy.healthyLookup"
    );
    assert!(matches!(
        fixture
            .search
            .search(
                &principal,
                &workspace_id,
                &SearchRequest::query(SearchQuery::parse("vermilion").expect("query")),
            )
            .await,
        Err(Error::ServiceUnavailable)
    ));
    assert!(matches!(
        fixture
            .search
            .describe(
                &principal,
                &workspace_id,
                &CallPath::parse("coral.providers.lazy.brokenLookup").expect("Call Path"),
                &[],
            )
            .await,
        Err(Error::Provider(_))
    ));
}

#[tokio::test]
async fn oversized_complete_tool_description_is_unavailable_not_truncated() {
    let fixture = TestModules::new().await;
    let user = organization_user(
        fixture.search.database.clone(),
        "user:search-description-bound",
    )
    .await;
    let principal = AuthenticatedPrincipal::user(user.clone());
    let workspace_id = fixture.create_workspace(&user).await;
    let properties = (0..3_000)
        .map(|index| {
            format!(
                "\"field_{index:04}_{}\":{{\"type\":\"string\"}}",
                "x".repeat(80)
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    let document = format!(
        r#"{{
          "openapi": "3.1.0",
          "info": {{"title": "Large Provider", "version": "1"}},
          "servers": [{{"url": "https://example.test"}}],
          "security": [],
          "paths": {{
            "/large": {{
              "get": {{
                "operationId": "getLarge",
                "responses": {{
                  "200": {{
                    "description": "Large response",
                    "content": {{
                      "application/json": {{
                        "schema": {{"type": "object", "properties": {{{properties}}}}}
                      }}
                    }}
                  }}
                }}
              }}
            }}
          }}
        }}"#
    );
    let setup = fixture
        .providers
        .prepare_openapi_fixture(
            &change(user.clone(), 20, '2'),
            &workspace_id,
            OpenApiDocument::parse(&document).expect("large OpenAPI document"),
        )
        .await
        .expect("create Provider Setup");
    fixture
        .providers
        .publish_workspace_provider(
            &change(user, 30, '3'),
            WorkspaceProviderPublicationRequest::new(
                ManagementRequestId::parse("61000000-0000-4000-8000-000000000003")
                    .expect("request id"),
                workspace_id.clone(),
                setup.id().clone(),
                ProviderNamespace::parse("large").expect("namespace"),
                CredentialRoute::None,
            ),
        )
        .await
        .expect("publish catalog with unavailable large Tool")
        .skip_search();

    let page = fixture
        .search
        .search(&principal, &workspace_id, &SearchRequest::list())
        .await
        .expect("list discovery");
    assert_eq!(page.hits(), []);
    assert!(matches!(
        fixture
            .search
            .describe(
                &principal,
                &workspace_id,
                &CallPath::parse("coral.providers.large.getLarge").expect("Call Path"),
                &[],
            )
            .await,
        Err(Error::AuthoringDescriptionNotFound)
    ));
}

#[tokio::test]
async fn ordinary_private_tool_search_never_loads_source() {
    let fixture = TestModules::new().await;
    let user = organization_user(
        fixture.search.database.clone(),
        "user:search-does-not-load-source",
    )
    .await;
    let principal = AuthenticatedPrincipal::user(user.clone());
    let workspace_id = fixture.create_workspace(&user).await;
    let saved = fixture
        .save_tracer(&principal, &workspace_id, "Source-free metadata", 20)
        .await;
    tool_faults::corrupt_source(&fixture.search.database, &workspace_id, saved.id()).await;

    fixture.converge().await;
    let page = fixture
        .search
        .search(
            &principal,
            &workspace_id,
            &SearchRequest::query(SearchQuery::parse("source-free").expect("query")),
        )
        .await
        .expect("ordinary search must not load source");
    assert_eq!(page.hits().len(), 1);
    assert!(matches!(
        fixture
            .search
            .describe(
                &principal,
                &workspace_id,
                &CallPath::parse("coral.private.internal.formatForecast").expect("Call Path"),
                &[],
            )
            .await,
        Err(Error::Tools(coral_tools::Error::CorruptData(_)))
    ));
}

#[tokio::test]
#[expect(
    clippy::indexing_slicing,
    reason = "the projection-bound fixture asserts one known metadata result"
)]
async fn private_tool_projection_bounds_do_not_become_authoring_limits() {
    let fixture = TestModules::new().await;
    let user = organization_user(
        fixture.search.database.clone(),
        "user:private-tool-projection-bound",
    )
    .await;
    let principal = AuthenticatedPrincipal::user(user.clone());
    let workspace_id = fixture.create_workspace(&user).await;
    let mut fields = String::new();
    for index in 0..4_200 {
        write!(fields, "a{index}:0;").expect("write field fixture");
    }
    let function = fixture
        .private_tools
        .save(
            &PrivateToolChangeContext::new(
                principal.clone(),
                coral_db::UnixNanos::new(20),
                trace('2'),
            ),
            &workspace_id,
            PrivateToolSave::new(
                PrivateToolPath::parse("largeProjection").expect("path"),
                AuthoredToolDescription::parse("Large searchable metadata").expect("description"),
                AuthoredToolSource::parse(&format!(
                    "interface X{{{fields}}} export default function f(input:X):number{{return 1}}"
                ))
                .expect("bounded source"),
            ),
        )
        .await
        .expect("private projection bound must not reject valid authoring");
    assert!(matches!(
        function.declaration_field_projection(),
        coral_tools::AuthoredToolDeclarationFieldProjection::Failed(_)
    ));

    fixture.converge().await;
    let metadata = fixture
        .search
        .search(
            &principal,
            &workspace_id,
            &SearchRequest::query(SearchQuery::parse("searchable metadata").expect("query")),
        )
        .await
        .expect("metadata search remains healthy");
    assert_eq!(metadata.hits().len(), 1);
    assert_eq!(
        metadata.hits()[0].call_path().as_str(),
        "coral.private.largeProjection"
    );
    let declaration = fixture
        .search
        .search(
            &principal,
            &workspace_id,
            &SearchRequest::query(SearchQuery::parse("a4199").expect("query")),
        )
        .await
        .expect("failed per-function declaration lane does not fail metadata search");
    assert_eq!(declaration.hits(), []);
}

#[tokio::test]
async fn response_bytes_bound_pages_that_continue_without_repeats() {
    let fixture = TestModules::new().await;
    let user = organization_user(fixture.search.database.clone(), "user:search-byte-pages").await;
    let principal = AuthenticatedPrincipal::user(user.clone());
    let workspace_id = fixture.create_workspace(&user).await;
    // A hit names no field of its declaration, so only a long Call Path
    // makes it large: these are about 40 KiB, and the bound counts six bytes
    // for each byte of text.
    let long = "Segment".repeat(5_800);
    let operations = (0..12)
        .map(|index| {
            format!(
                r#""/paged{index:02}":{{"get":{{"operationId":"paged{index:02}{long}","summary":"Paged contract","responses":{{"200":{{"description":"ok"}}}}}}}}"#
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    fixture
        .publish_openapi(
            &user,
            &workspace_id,
            &format!(
                r#"{{"openapi":"3.1.0","info":{{"title":"Paged","version":"1"}},"servers":[{{"url":"https://example.test"}}],"security":[],"paths":{{{operations}}}}}"#
            ),
            "paged",
            20,
        )
        .await;
    let expected = (0..12)
        .map(|index| format!("coral.providers.paged.paged{index:02}{long}"))
        .collect::<std::collections::BTreeSet<_>>();
    fixture.converge().await;

    let limit = SearchLimit::parse(50).expect("maximum page limit");
    let mut offset = None;
    let mut observed = std::collections::BTreeSet::new();
    let mut page_count = 0;
    loop {
        page_count += 1;
        let mut request =
            SearchRequest::query(SearchQuery::parse("paged contract").expect("query"))
                .with_limit(limit);
        if let Some(next) = offset {
            request = request.with_offset(next);
        }
        let page = fixture
            .search
            .search(&principal, &workspace_id, &request)
            .await
            .expect("read byte-bounded page");
        assert!(!page.hits().is_empty(), "every continuation must progress");
        for hit in page.hits() {
            assert!(
                observed.insert(hit.call_path().as_str().to_string()),
                "unchanged paging must not repeat a hit"
            );
        }
        let Some(next) = page.next_offset() else {
            break;
        };
        offset = Some(next);
    }
    assert!(
        page_count > 1,
        "response bytes, not count, bound these pages"
    );
    assert_eq!(observed, expected);
}

#[tokio::test]
async fn provider_filter_selects_one_provider_and_keeps_private_tools() {
    let fixture = TestModules::new().await;
    let user = organization_user(
        fixture.search.database.clone(),
        "user:search-provider-filter",
    )
    .await;
    let principal = AuthenticatedPrincipal::user(user.clone());
    let workspace_id = fixture.create_workspace(&user).await;
    fixture
        .publish_tracer(&user, &workspace_id, "https://example.test")
        .await;
    let mut document = credential_document();
    *document.get_mut("security").unwrap() = serde_json::json!([]);
    fixture
        .publish_configured(
            &change(user.clone(), 40, '4'),
            &workspace_id,
            &document,
            "weatherAgain",
            CredentialRoute::None,
        )
        .await;
    fixture
        .save_tracer(&principal, &workspace_id, "Format a forecast", 50)
        .await;

    let filtered = fixture
        .search
        .search(
            &principal,
            &workspace_id,
            &SearchRequest::list().with_provider(
                &crate::ProviderCallRoot::parse("coral.providers.weather").expect("namespace"),
            ),
        )
        .await
        .expect("filter by stable Provider");
    assert_eq!(
        filtered
            .hits()
            .iter()
            .map(|item| item.call_path().as_str())
            .collect::<Vec<_>>(),
        [
            "coral.private.internal.formatForecast",
            "coral.providers.weather.getForecast",
        ]
    );
}

#[tokio::test]
async fn pages_current_results_by_offset_and_reapplies_visibility_on_each_page() {
    let fixture = TestModules::new().await;
    let user = organization_user(fixture.search.database.clone(), "user:search-pages").await;
    let principal = AuthenticatedPrincipal::user(user.clone());
    let workspace_id = fixture.create_workspace(&user).await;
    let published = fixture
        .publish_tracer(&user, &workspace_id, "https://example.test")
        .await;
    fixture
        .save_tracer(&principal, &workspace_id, "Format a forecast", 40)
        .await;
    let one = SearchLimit::parse(1).expect("one-result page limit");

    let first = fixture
        .search
        .search(
            &principal,
            &workspace_id,
            &SearchRequest::list().with_limit(one),
        )
        .await
        .expect("first page");
    assert_eq!(first.hits().len(), 1);
    assert_eq!(first.next_offset(), Some(1));

    let second = fixture
        .search
        .search(
            &principal,
            &workspace_id,
            &SearchRequest::list().with_limit(one).with_offset(1),
        )
        .await
        .expect("second page");
    assert_eq!(paths(&second), ["coral.providers.weather.getForecast"]);
    assert_eq!(second.next_offset(), None);

    let filtered = fixture
        .search
        .search(
            &principal,
            &workspace_id,
            &SearchRequest::list().with_provider(
                &crate::ProviderCallRoot::parse("coral.providers.weather").expect("namespace"),
            ),
        )
        .await
        .expect("Provider-filtered page");
    assert_eq!(
        paths(&filtered),
        [
            "coral.private.internal.formatForecast",
            "coral.providers.weather.getForecast",
        ]
    );

    fixture
        .policies
        .set_access_state(
            &change(user, 60, '6'),
            published.policy_target,
            ToolAccessState::Disabled,
        )
        .await
        .expect("disable Tool after first page");
    let after_visibility_change = fixture
        .search
        .search(
            &principal,
            &workspace_id,
            &SearchRequest::list().with_limit(one).with_offset(1),
        )
        .await
        .expect("a later page reapplies current visibility");
    assert_eq!(after_visibility_change.hits(), []);
    assert_eq!(after_visibility_change.next_offset(), None);
}

#[tokio::test]
async fn any_offset_pages_and_an_offset_past_the_end_is_an_empty_final_page() {
    let fixture = TestModules::new().await;
    let scope = TracerScope::new(&fixture).await;
    let search = |request: SearchRequest| {
        let (search, principal, workspace) =
            (&fixture.search, &scope.principal, &scope.workspace_id);
        async move { search.search(principal, workspace, &request).await }
    };
    let everything = search(SearchRequest::list()).await.unwrap();
    assert_eq!(
        paths(&everything),
        [TracerScope::FUNCTION, TracerScope::TOOL]
    );

    let one = SearchRequest::list().with_limit(SearchLimit::parse(1).unwrap());
    let at = search(one.clone().with_offset(1)).await.unwrap();
    assert_eq!(paths(&at), [TracerScope::TOOL]);
    assert_eq!(at.next_offset(), None);

    for past_the_end in [2, 3, u32::MAX] {
        let page = search(one.clone().with_offset(past_the_end)).await.unwrap();
        assert!(page.hits().is_empty(), "offset {past_the_end}");
        assert_eq!(page.next_offset(), None, "offset {past_the_end}");
    }
}

#[test]
fn describe_requires_one_complete_safe_call_path() {
    for invalid in [
        "weather.getForecast",
        "coral.weather.getForecast",
        "coral.workspace.search",
        "coral.functions.internal.formatForecast",
        "coral.private",
        "coral.providers.weather",
        "coral.emit.value",
        "coral.providers.weather.bad-segment",
        "coral.private.internal.bad-segment",
        "coral.shared",
        "coral.shared.internal.bad-segment",
    ] {
        assert!(CallPath::parse(invalid).is_err(), "accepted {invalid:?}");
    }
    for valid in [
        "coral.providers.weather.getForecast",
        "coral.addProvider",
        "coral.weather",
        "coral.private.internal.formatForecast",
        "coral.private.天気.予報",
        "coral.shared.internal.formatForecast",
    ] {
        assert_eq!(
            CallPath::parse(valid).expect("valid Call Path").as_str(),
            valid
        );
    }
}

struct PublishedTracer {
    provider_id: coral_provider::ProviderId,
    policy_target: ToolPolicyTarget,
}

/// One caller-routed Provider and an Agent that its Organization Owner provisions.
struct AgentRoute {
    user: AuthenticatedUser,
    workspace: WorkspaceId,
    context: ChangeContext,
    agent: AuthenticatedPrincipal,
    provider: coral_provider::Provider,
    accounts: coral_provider::account::AccountModule,
    _key: tempfile::TempDir,
}

impl AgentRoute {
    const CALL_PATH: &str = "coral.providers.weather.getForecast";
    const SECRET: &str = "agent-discovery-secret";

    async fn new(fixture: &TestModules) -> Self {
        let user = AuthenticatedUser::organization_member(
            UserId::parse("user:agent-search").unwrap(),
            OrganizationRole::Owner,
        );
        let workspace = fixture.create_workspace(&user).await;
        let context = change(user.clone(), 20, '2');
        let issued = fixture
            .workspaces
            .create_agent(
                &context,
                &RequestId::generate(),
                &workspace,
                coral_workspace::AgentDisplayName::parse("Worker").unwrap(),
                None,
            )
            .await
            .unwrap();
        let agent = fixture
            .workspaces
            .authenticate_agent(
                &workspace,
                issued.credential.expose(),
                coral_db::UnixNanos::new(21),
            )
            .await
            .unwrap();
        let provider = fixture
            .publish_configured(
                &context,
                &workspace,
                &credential_document(),
                "weather",
                CredentialRoute::Caller,
            )
            .await;
        let key = tempfile::tempdir().unwrap();
        let accounts = coral_provider::account::AccountModule::new(
            fixture.providers.clone(),
            coral_credentials::CredentialVault::open(&key.path().join("key")).unwrap(),
        );
        Self {
            user,
            workspace,
            context,
            agent,
            provider,
            accounts,
            _key: key,
        }
    }

    fn secret() -> coral_credentials::CredentialValues {
        coral_credentials::CredentialValues::token(
            coral_credentials::Secret::new(Self::SECRET.into()).unwrap(),
        )
    }

    async fn connect(&self) -> coral_provider::account::ProviderAccountId {
        let authorization = self
            .accounts
            .start_agent_authorization(
                &self.context,
                &self.workspace,
                self.agent.principal().id(),
                self.provider.id(),
                ManagementRequestId::parse("73000000-0000-4000-8000-000000000002").unwrap(),
                None,
            )
            .await
            .unwrap();
        self.accounts
            .submit_secret(
                &self.context,
                &self.workspace,
                authorization.id,
                Self::secret(),
            )
            .await
            .unwrap()
            .account_id
            .unwrap()
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one Agent walks missing, substituted, disconnected, and reconnected Account states"
)]
async fn agent_readiness_and_discovery_use_the_exact_agents_account() {
    use coral_provider::access::{AgentAccountUse, ProviderBlocker};
    let fixture = TestModules::new().await;
    let route = AgentRoute::new(&fixture).await;
    let (agent, workspace, context) = (&route.agent, &route.workspace, &route.context);
    let inspect = || {
        fixture
            .search
            .inspect_agent_providers(&route.user, workspace, agent.principal().id())
    };
    let initial = inspect().await.unwrap().remove(0);
    assert_eq!(
        initial.readiness.blockers,
        vec![ProviderBlocker::CallerAccountRequired]
    );
    let AgentAccountUse::Separate(account) = initial.account else {
        panic!("separate Agent Account expected")
    };
    assert!(account.account.is_none());
    assert!(account.can_connect);
    assert!(!account.can_reconnect);
    fixture
        .assert_discovery(agent, workspace, &[], &[AgentRoute::CALL_PATH])
        .await;
    let target = ToolPolicyTarget::new(
        workspace.clone(),
        route.provider.id().clone(),
        coral_catalog::ToolKey::parse("getForecast").unwrap(),
    );
    fixture
        .policies
        .set_access_state(context, target.clone(), ToolAccessState::Disabled)
        .await
        .unwrap();
    assert_eq!(
        inspect().await.unwrap().first().unwrap().readiness.blockers,
        vec![
            ProviderBlocker::CallerAccountRequired,
            ProviderBlocker::NoToolsReady
        ]
    );
    fixture
        .policies
        .set_access_state(context, target, ToolAccessState::ApprovalRequired)
        .await
        .unwrap();
    // Another User's personal Account never substitutes for the Agent's.
    let member =
        organization_user(fixture.search.database.clone(), "user:agent-search-member").await;
    fixture
        .workspaces
        .set_membership(
            context,
            workspace,
            &member,
            coral_workspace::WorkspaceRole::Member,
        )
        .await
        .unwrap();
    let member_context = change(member.clone(), 22, '2');
    let member_authorization = route
        .accounts
        .start_user_authorization(
            &member_context,
            workspace,
            route.provider.id(),
            ManagementRequestId::parse("73000000-0000-4000-8000-000000000004").unwrap(),
            None,
        )
        .await
        .unwrap();
    route
        .accounts
        .submit_secret(
            &member_context,
            workspace,
            member_authorization.id,
            coral_credentials::CredentialValues::token(
                coral_credentials::Secret::new("member-discovery-secret".into()).unwrap(),
            ),
        )
        .await
        .unwrap();
    fixture
        .assert_discovery(agent, workspace, &[], &[AgentRoute::CALL_PATH])
        .await;
    assert_eq!(
        inspect().await.unwrap().remove(0).readiness.blockers,
        vec![ProviderBlocker::CallerAccountRequired]
    );
    // A disconnected Agent Account hides discovery again until it is provisioned.
    let agent_account = route.connect().await;
    route
        .accounts
        .disconnect(context, workspace, route.provider.id(), agent_account)
        .await
        .unwrap();
    fixture
        .assert_discovery(agent, workspace, &[], &[AgentRoute::CALL_PATH])
        .await;
    let reconnect = route
        .accounts
        .start_reconnect(
            context,
            workspace,
            route.provider.id(),
            agent_account,
            ManagementRequestId::parse("73000000-0000-4000-8000-000000000005").unwrap(),
            None,
        )
        .await
        .unwrap();
    route
        .accounts
        .submit_secret(context, workspace, reconnect.id, AgentRoute::secret())
        .await
        .unwrap();
    let connected = inspect().await.unwrap().remove(0);
    assert_eq!(
        connected.readiness.blockers,
        [] as [coral_provider::access::ProviderBlocker; 0]
    );
    let AgentAccountUse::Separate(account) = connected.account else {
        panic!("separate Agent Account expected")
    };
    assert_eq!(
        account.account.unwrap().state,
        coral_provider::account::AccountState::Ready
    );
    assert!(!account.can_connect);
    assert!(account.can_reconnect);
    assert_eq!(
        fixture
            .search
            .inspect_provider_readiness(&route.user, workspace)
            .await
            .unwrap()
            .first()
            .unwrap()
            .blockers,
        vec![],
        "the provisioner's missing personal Account is not Provider readiness"
    );
    fixture
        .assert_discovery(agent, workspace, &[AgentRoute::CALL_PATH], &[])
        .await;
    let page = fixture
        .search
        .search(agent, workspace, &SearchRequest::list())
        .await
        .unwrap();
    assert!(!format!("{page:?}").contains(AgentRoute::SECRET));
    // Provisioning the Agent's Account gives its provisioner no personal Account.
    assert!(
        route
            .accounts
            .get_account(
                context,
                workspace,
                route.provider.id(),
                &coral_provider::account::AccountScope::User
            )
            .await
            .unwrap()
            .account
            .is_none()
    );
}

#[tokio::test]
async fn agent_provider_inspection_requires_the_agents_workspace_and_owner_authority() {
    let fixture = TestModules::new().await;
    let route = AgentRoute::new(&fixture).await;
    let agent = route.agent.principal().id();
    let other_workspace = fixture.create_workspace(&route.user).await;
    assert!(matches!(
        fixture
            .search
            .inspect_agent_providers(&route.user, &other_workspace, agent)
            .await,
        Err(Error::Workspace(coral_workspace::Error::AgentNotFound))
    ));
    let member = organization_user(
        fixture.search.database.clone(),
        "user:agent-inspection-stranger",
    )
    .await;
    fixture
        .workspaces
        .set_membership(
            &route.context,
            &route.workspace,
            &member,
            coral_workspace::WorkspaceRole::Member,
        )
        .await
        .unwrap();
    assert!(matches!(
        fixture
            .search
            .inspect_agent_providers(&member, &route.workspace, agent)
            .await,
        Err(Error::Workspace(coral_workspace::Error::AgentNotFound))
    ));
}

#[tokio::test]
async fn agent_discovery_hides_an_incompatible_account_and_rejects_a_disabled_agent() {
    let fixture = TestModules::new().await;
    let route = AgentRoute::new(&fixture).await;
    let (agent, workspace, context) = (&route.agent, &route.workspace, &route.context);
    route.connect().await;
    fixture
        .assert_discovery(agent, workspace, &[AgentRoute::CALL_PATH], &[])
        .await;

    let mut incompatible = credential_document();
    *incompatible
        .pointer_mut("/components/securitySchemes/bearer")
        .unwrap() = serde_json::json!({"type":"apiKey", "in":"header", "name":"x-api-key"});
    fixture
        .regenerate_workspace_provider(context, workspace, route.provider.id(), &incompatible)
        .await;
    fixture
        .assert_discovery(agent, workspace, &[], &[AgentRoute::CALL_PATH])
        .await;
    assert!(
        route
            .accounts
            .list_connection_requests(context, workspace)
            .await
            .unwrap()
            .is_empty(),
        "discovery never starts an interactive Account connection"
    );

    fixture
        .workspaces
        .set_agent_state(
            context,
            workspace,
            agent.principal().id(),
            &IfMatch::any(),
            coral_workspace::AgentState::Disabled,
        )
        .await
        .unwrap();
    assert!(matches!(
        fixture
            .search
            .search(agent, workspace, &SearchRequest::list())
            .await,
        Err(Error::Workspace(coral_workspace::Error::AgentDisabled))
    ));
}

/// One caller-routed Provider, the Workspace's creator, and a second designated Owner.
struct CallerRoute {
    owner: AuthenticatedUser,
    user: AuthenticatedUser,
    principal: AuthenticatedPrincipal,
    workspace: WorkspaceId,
    admin: ChangeContext,
    provider: coral_provider::Provider,
    accounts: coral_provider::account::AccountModule,
    _key: tempfile::TempDir,
}

impl CallerRoute {
    const CALL_PATH: &str = "coral.providers.weather.getForecast";
    const SECRET: &str = "user-discovery-secret-canary";

    async fn new(fixture: &TestModules) -> Self {
        let owner = AuthenticatedUser::organization_member(
            UserId::parse("user:search-admin").unwrap(),
            OrganizationRole::Owner,
        );
        let user = organization_user(fixture.search.database.clone(), "user:search-caller").await;
        let workspace = fixture.create_workspace(&user).await;
        let admin = change(owner.clone(), 20, '2');
        coral_workspace::OrganizationModule::new(fixture.search.database.clone())
            .provision_login(&admin)
            .await
            .unwrap();
        fixture
            .workspaces
            .set_membership(
                &change(user.clone(), 15, '1'),
                &workspace,
                &owner,
                coral_workspace::WorkspaceRole::Owner,
            )
            .await
            .unwrap();
        let provider = fixture
            .publish_configured(
                &admin,
                &workspace,
                &credential_document(),
                "weather",
                CredentialRoute::Caller,
            )
            .await;
        let key = tempfile::tempdir().unwrap();
        let accounts = coral_provider::account::AccountModule::new(
            fixture.providers.clone(),
            coral_credentials::CredentialVault::open(&key.path().join("key")).unwrap(),
        );
        Self {
            owner,
            principal: AuthenticatedPrincipal::user(user.clone()),
            user,
            workspace,
            admin,
            provider,
            accounts,
            _key: key,
        }
    }

    fn context(&self) -> ChangeContext {
        change(self.user.clone(), 30, '3')
    }

    async fn connect(&self) -> coral_provider::account::ProviderAccountId {
        let authorization = self
            .accounts
            .start_user_authorization(
                &self.context(),
                &self.workspace,
                self.provider.id(),
                ManagementRequestId::parse("75000000-0000-4000-8000-000000000002").unwrap(),
                None,
            )
            .await
            .unwrap();
        self.accounts
            .submit_secret(
                &self.context(),
                &self.workspace,
                authorization.id,
                coral_credentials::CredentialValues::token(
                    coral_credentials::Secret::new(Self::SECRET.into()).unwrap(),
                ),
            )
            .await
            .unwrap()
            .account_id
            .unwrap()
    }
}

#[tokio::test]
async fn user_caller_discovery_does_not_wait_for_a_personal_account() {
    let fixture = TestModules::new().await;
    let route = CallerRoute::new(&fixture).await;
    let (principal, workspace) = (&route.principal, &route.workspace);
    let call_path = CallerRoute::CALL_PATH;
    let readiness = || {
        fixture
            .search
            .inspect_provider_readiness_for(&route.user, workspace, route.provider.id())
    };

    // Missing: the User connects when invoking, so discovery shows the Tool
    // and Provider readiness reports no personal Account state.
    fixture
        .assert_discovery(principal, workspace, &[call_path], &[])
        .await;
    assert_eq!(
        readiness().await.unwrap().blockers,
        [] as [coral_provider::access::ProviderBlocker; 0]
    );
    // Another Workspace Owner needs no personal Account either.
    fixture
        .assert_discovery(
            &AuthenticatedPrincipal::user(route.owner.clone()),
            workspace,
            &[call_path],
            &[],
        )
        .await;

    // Ready.
    let account_id = route.connect().await;
    fixture
        .assert_discovery(principal, workspace, &[call_path], &[])
        .await;
    assert_eq!(
        readiness().await.unwrap().blockers,
        [] as [coral_provider::access::ProviderBlocker; 0]
    );

    // Incompatible after the Provider's credential contract changes.
    let mut document = credential_document();
    *document
        .pointer_mut("/components/securitySchemes/bearer")
        .unwrap() = serde_json::json!({"type":"apiKey", "in":"header", "name":"x-api-key"});
    fixture
        .regenerate_workspace_provider(&route.admin, workspace, route.provider.id(), &document)
        .await;
    fixture
        .assert_discovery(principal, workspace, &[call_path], &[])
        .await;
    assert!(
        readiness().await.unwrap().blockers.is_empty(),
        "an incompatible personal Account is not Provider readiness"
    );
    let reconnect = route
        .accounts
        .start_reconnect(
            &route.context(),
            workspace,
            route.provider.id(),
            account_id,
            ManagementRequestId::parse("75000000-0000-4000-8000-000000000004").unwrap(),
            None,
        )
        .await
        .unwrap();
    route
        .accounts
        .submit_secret(
            &route.context(),
            workspace,
            reconnect.id,
            // The header key's field is named after the document's `bearer` scheme.
            coral_credentials::CredentialValues::new(std::collections::BTreeMap::from([(
                "bearer".into(),
                coral_credentials::Secret::new(CallerRoute::SECRET.into()).unwrap(),
            )]))
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        readiness().await.unwrap().blockers,
        [] as [coral_provider::access::ProviderBlocker; 0]
    );

    // Disconnected.
    route
        .accounts
        .disconnect(&route.context(), workspace, route.provider.id(), account_id)
        .await
        .unwrap();
    fixture
        .assert_discovery(principal, workspace, &[call_path], &[])
        .await;
    assert_eq!(
        readiness().await.unwrap().blockers,
        [] as [coral_provider::access::ProviderBlocker; 0]
    );
}

#[tokio::test]
async fn user_caller_discovery_exposes_no_account_evidence_and_starts_no_connection() {
    let fixture = TestModules::new().await;
    let route = CallerRoute::new(&fixture).await;
    let (principal, workspace) = (&route.principal, &route.workspace);
    let private_account_id = route.connect().await.to_string();

    let page = fixture
        .search
        .search(principal, workspace, &SearchRequest::list())
        .await
        .unwrap();
    assert!(!format!("{page:?}").contains(&private_account_id));
    for item in page.hits() {
        let exact = fixture
            .search
            .describe(principal, workspace, item.call_path(), &[])
            .await
            .unwrap();
        assert!(!format!("{exact:?}").contains(&private_account_id));
    }
    assert_eq!(
        fixture
            .search
            .search(
                principal,
                workspace,
                &SearchRequest::query(SearchQuery::parse(CallerRoute::SECRET).unwrap())
            )
            .await
            .unwrap()
            .hits(),
        []
    );
    for actor in [&route.user, &route.owner] {
        assert!(
            route
                .accounts
                .list_connection_requests(&change(actor.clone(), 90, '9'), workspace)
                .await
                .unwrap()
                .is_empty(),
            "discovery never starts an interactive Account connection"
        );
    }
    fixture
        .save_tracer(principal, workspace, "Private forecast helper", 40)
        .await;
    fixture
        .assert_discovery(
            &AuthenticatedPrincipal::user(route.owner.clone()),
            workspace,
            &[CallerRoute::CALL_PATH],
            &["coral.private.internal.formatForecast"],
        )
        .await;
}

#[tokio::test]
async fn user_caller_discovery_fails_closed_on_a_corrupt_credential_contract() {
    let fixture = TestModules::new().await;
    let user = organization_user(fixture.search.database.clone(), "user:corrupt-contract").await;
    let principal = AuthenticatedPrincipal::user(user.clone());
    let workspace = fixture.create_workspace(&user).await;
    let provider = fixture
        .publish_configured(
            &change(user, 20, '2'),
            &workspace,
            &credential_document(),
            "weather",
            CredentialRoute::Caller,
        )
        .await;
    provider_faults::corrupt_credential_contract(
        &fixture.search.database,
        &workspace,
        provider.id(),
    )
    .await;
    // Discovery reads no User Account, but corrupt Provider evidence is never discoverable.
    let corrupt = |result: Result<(), Error>| {
        matches!(
            result,
            Err(Error::Provider(coral_provider::Error::Catalog(
                coral_catalog::Error::CorruptData(_)
            )))
        )
    };
    assert!(corrupt(
        fixture
            .search
            .search(&principal, &workspace, &SearchRequest::list())
            .await
            .map(drop)
    ));
    assert!(corrupt(
        fixture
            .search
            .describe(
                &principal,
                &workspace,
                &CallPath::parse("coral.providers.weather.getForecast").unwrap(),
                &[]
            )
            .await
            .map(drop)
    ));
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "fixed-route discovery keeps per-Provider policy and Account selection without fallback"
)]
async fn fixed_route_discovery_rechecks_routes_policy_and_exact_account() {
    use coral_credentials::{CredentialVault, Secret};
    use coral_provider::account::AccountModule;

    let fixture = TestModules::new().await;
    let user = AuthenticatedUser::organization_member(
        UserId::parse("user:fixed-search").unwrap(),
        OrganizationRole::Owner,
    );
    let principal = AuthenticatedPrincipal::user(user.clone());
    let context = change(user.clone(), 20, '2');
    let workspace = fixture.create_workspace(&user).await;
    let issued = fixture
        .workspaces
        .create_agent(
            &context,
            &RequestId::generate(),
            &workspace,
            coral_workspace::AgentDisplayName::parse("Worker").unwrap(),
            None,
        )
        .await
        .unwrap();
    let agent = fixture
        .workspaces
        .authenticate_agent(
            &workspace,
            issued.credential.expose(),
            coral_db::UnixNanos::new(21),
        )
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let accounts = AccountModule::new(
        fixture.providers.clone(),
        CredentialVault::open(&dir.path().join("key")).unwrap(),
    );
    let mut providers = Vec::new();
    for namespace in ["aWeather", "zWeather"] {
        let provider = fixture
            .providers
            .publish_shared_fixture(
                &context,
                &workspace,
                OpenApiDocument::parse(&credential_document().to_string()).unwrap(),
                namespace,
                &accounts,
                coral_credentials::CredentialValues::token(
                    Secret::new("user-discovery-secret-canary".into()).unwrap(),
                ),
            )
            .await
            .unwrap();
        let account_id = accounts
            .get_account(
                &context,
                &workspace,
                provider.id(),
                &coral_provider::account::AccountScope::Shared,
            )
            .await
            .unwrap()
            .account
            .unwrap()
            .id;
        providers.push((provider, account_id));
    }
    let [(first, first_account_id), (second, second_account_id)] = providers.as_slice() else {
        unreachable!()
    };
    let ready = fixture
        .search
        .inspect_agent_providers(&user, &workspace, agent.principal().id())
        .await
        .unwrap();
    assert_eq!(ready.len(), 2);
    assert!(
        ready
            .iter()
            .all(|provider| provider.readiness.blockers.is_empty()),
        "shared Accounts require no per-Agent connection"
    );
    let first_path = "coral.providers.aWeather.getForecast";
    let second_path = "coral.providers.zWeather.getForecast";
    let request = SearchRequest::list().with_limit(SearchLimit::parse(1).unwrap());
    let mut offsets = Vec::new();
    for actor in [&principal, &agent] {
        fixture
            .assert_discovery(actor, &workspace, &[first_path, second_path], &[])
            .await;
        let page = fixture
            .search
            .search(actor, &workspace, &request)
            .await
            .unwrap();
        offsets.push(page.next_offset().unwrap());
    }
    fixture
        .providers
        .change_account_setting_fixture(
            &context,
            &workspace,
            second.id(),
            &IfMatch::any(),
            CredentialRoute::Caller,
        )
        .await
        .unwrap();
    // The User connects its own Account during Invocation; the Agent needs one now.
    fixture
        .assert_discovery(&principal, &workspace, &[first_path, second_path], &[])
        .await;
    fixture
        .assert_discovery(&agent, &workspace, &[first_path], &[second_path])
        .await;
    let [user_offset, agent_offset] = <[_; 2]>::try_from(offsets).unwrap();
    // A later page does not retain the old fixed route.
    let user_page = fixture
        .search
        .search(
            &principal,
            &workspace,
            &request.clone().with_offset(user_offset),
        )
        .await
        .unwrap();
    assert_eq!(
        user_page
            .hits()
            .iter()
            .map(|item| item.call_path().as_str())
            .collect::<Vec<_>>(),
        [second_path]
    );
    assert_eq!(
        fixture
            .search
            .search(
                &agent,
                &workspace,
                &request.clone().with_offset(agent_offset)
            )
            .await
            .unwrap()
            .hits(),
        []
    );
    let setup = fixture
        .providers
        .prepare_update_fixture(
            &context,
            &workspace,
            second.id(),
            OpenApiDocument::parse(&credential_document().to_string()).unwrap(),
        )
        .await
        .unwrap();
    let grant = accounts
        .authorize_setup(
            &context,
            &workspace,
            setup.id(),
            2,
            coral_credentials::CredentialValues::token(
                Secret::new("new-shared-consent".into()).unwrap(),
            ),
        )
        .await
        .unwrap()
        .provisional_grant_id
        .unwrap();
    fixture
        .providers
        .regenerate_provider(
            &context,
            &IfMatch::any(),
            ProviderRegenerationRequest::new(
                ManagementRequestId::parse(&setup.id().to_string()).unwrap(),
                workspace.clone(),
                second.id().clone(),
                setup.id().clone(),
                2,
            )
            .with_account_setting(CredentialRoute::Fixed)
            .with_account_grant(grant)
            .with_incompatible_configuration_confirmation(),
        )
        .await
        .unwrap()
        .skip_search();
    let target = ToolPolicyTarget::new(
        workspace.clone(),
        second.id().clone(),
        ToolKey::parse("getForecast").unwrap(),
    );
    fixture
        .policies
        .set_access_state(&context, target.clone(), ToolAccessState::Disabled)
        .await
        .unwrap();
    for actor in [&principal, &agent] {
        fixture
            .assert_discovery(actor, &workspace, &[first_path], &[second_path])
            .await;
    }
    fixture
        .policies
        .set_access_state(&context, target, ToolAccessState::Enabled)
        .await
        .unwrap();
    fixture
        .policies
        .set_access_state(
            &context,
            ToolPolicyTarget::new(
                workspace.clone(),
                first.id().clone(),
                ToolKey::parse("getForecast").unwrap(),
            ),
            ToolAccessState::ApprovalRequired,
        )
        .await
        .unwrap();
    for (path, approval) in [
        (first_path, ApprovalRequirement::Required),
        (second_path, ApprovalRequirement::NotRequired),
    ] {
        let exact = fixture
            .search
            .describe(&principal, &workspace, &CallPath::parse(path).unwrap(), &[])
            .await
            .unwrap();
        let AuthoringDescription::Tool(tool) = exact.authoring() else {
            unreachable!()
        };
        assert_eq!(tool.approval_requirement(), approval);
    }
    // Explicit disconnection removes readiness; incompatible shared Update can no
    // longer publish an unusable configuration/account pair (Provider tests cover rejection).
    accounts
        .disconnect(&context, &workspace, first.id(), *first_account_id)
        .await
        .unwrap();
    accounts
        .disconnect(&context, &workspace, second.id(), *second_account_id)
        .await
        .unwrap();
    for actor in [&principal, &agent] {
        fixture
            .assert_discovery(actor, &workspace, &[], &[first_path, second_path])
            .await;
    }
    let reconnect = accounts
        .start_reconnect(
            &context,
            &workspace.clone(),
            first.id(),
            *first_account_id,
            ManagementRequestId::parse("75000000-0000-4000-8000-000000000012").unwrap(),
            None,
        )
        .await
        .unwrap();
    accounts
        .submit_secret(
            &context,
            &workspace.clone(),
            reconnect.id,
            coral_credentials::CredentialValues::token(
                Secret::new("user-discovery-secret-canary".into()).unwrap(),
            ),
        )
        .await
        .unwrap();
    for actor in [&principal, &agent] {
        fixture
            .assert_discovery(actor, &workspace, &[first_path], &[second_path])
            .await;
    }
    // Relevance health never controls exact description, even for a credentialed route.
    let failing = fixture.failing_search(&[
        EntityKind::ProviderTool,
        EntityKind::PrivateTool,
        EntityKind::SharedTool,
    ]);
    for actor in [&principal, &agent] {
        assert!(matches!(
            failing
                .search(
                    actor,
                    &workspace,
                    &SearchRequest::query(SearchQuery::parse("forecast").unwrap())
                )
                .await,
            Err(Error::ServiceUnavailable)
        ));
        failing
            .describe(
                actor,
                &workspace,
                &CallPath::parse(first_path).unwrap(),
                &[],
            )
            .await
            .unwrap();
        assert!(matches!(
            failing
                .describe(
                    actor,
                    &workspace,
                    &CallPath::parse(second_path).unwrap(),
                    &[]
                )
                .await,
            Err(Error::AuthoringDescriptionNotFound)
        ));
    }
}

#[tokio::test]
async fn none_route_discovery_requires_a_credential_free_current_contract() {
    let fixture = TestModules::new().await;
    let user = AuthenticatedUser::organization_member(
        UserId::parse("user:none-search").unwrap(),
        OrganizationRole::Owner,
    );
    let principal = AuthenticatedPrincipal::user(user.clone());
    let workspace = fixture.create_workspace(&user).await;
    let context = change(user, 20, '2');
    let issued = fixture
        .workspaces
        .create_agent(
            &context,
            &RequestId::generate(),
            &workspace,
            coral_workspace::AgentDisplayName::parse("Worker").unwrap(),
            None,
        )
        .await
        .unwrap();
    let agent = fixture
        .workspaces
        .authenticate_agent(
            &workspace,
            issued.credential.expose(),
            coral_db::UnixNanos::new(21),
        )
        .await
        .unwrap();
    let mut document = credential_document();
    *document.get_mut("security").unwrap() = serde_json::json!([]);
    let published = fixture
        .publish_configured(
            &context,
            &workspace,
            &document,
            "weather",
            CredentialRoute::None,
        )
        .await;
    let provider = published.id();
    let path = "coral.providers.weather.getForecast";
    for actor in [&principal, &agent] {
        fixture
            .assert_discovery(actor, &workspace, &[path], &[])
            .await;
    }
    fixture
        .providers
        .disable_provider(&context, &workspace, provider, &IfMatch::any())
        .await
        .unwrap();
    fixture
        .assert_discovery(&principal, &workspace, &[], &[path])
        .await;
    fixture
        .providers
        .restore_provider(&context, &workspace, provider, &IfMatch::any())
        .await
        .unwrap();
    fixture
        .assert_discovery(&principal, &workspace, &[path], &[])
        .await;
    let setup = fixture
        .providers
        .prepare_update_fixture(
            &context,
            &workspace,
            provider,
            OpenApiDocument::parse(&credential_document().to_string()).unwrap(),
        )
        .await
        .unwrap();
    fixture
        .providers
        .regenerate_provider(
            &context,
            &IfMatch::any(),
            ProviderRegenerationRequest::new(
                ManagementRequestId::parse(&setup.id().to_string()).unwrap(),
                workspace.clone(),
                provider.clone(),
                setup.id().clone(),
                2,
            )
            .with_account_setting(CredentialRoute::Caller)
            .with_incompatible_configuration_confirmation(),
        )
        .await
        .unwrap()
        .skip_search();
    // The credentialed contract hides the Tool until the Agent has an Account.
    // The User connects its own Account during Invocation instead.
    fixture
        .assert_discovery(&agent, &workspace, &[], &[path])
        .await;
    fixture
        .assert_discovery(&principal, &workspace, &[path], &[])
        .await;
}

/// The search module reads the clock it was given. An Agent whose
/// Registration ends an hour after the clock's start, in 2001, searches,
/// lists the searchable Providers and reads a description until the clock
/// reaches the Registration's end.
///
/// Catches: the module reading the host's clock, a quarter of a century
/// later. It would refuse the Agent from the start.
#[tokio::test]
async fn an_agents_discovery_is_checked_on_the_modules_clock() {
    const PATH: &str = "coral.providers.weather.getForecast";
    // 2001-01-01.
    let start = coral_db::UnixNanos::new(978_307_200 * 1_000_000_000);
    let expiry = start
        .checked_add(std::time::Duration::from_hours(1))
        .unwrap();
    let clock = coral_test_support::ManualClock::starting_at(start);
    let fixture = TestModules::new().await;
    let search = fixture
        .search
        .clone()
        .with_clock(std::sync::Arc::new(clock.clone()));
    let user = organization_user(fixture.search.database.clone(), "user:clock-search").await;
    let workspace = fixture.create_workspace(&user).await;
    let issued = fixture
        .workspaces
        .create_agent(
            &change(user.clone(), 20, '2'),
            &RequestId::generate(),
            &workspace,
            coral_workspace::AgentDisplayName::parse("Expiring worker").unwrap(),
            Some(expiry),
        )
        .await
        .unwrap();
    let agent = fixture
        .workspaces
        .authenticate_agent(&workspace, issued.credential.expose(), start)
        .await
        .unwrap();
    fixture
        .publish_tracer(&user, &workspace, "https://example.test")
        .await;
    fixture.converge().await;
    let path = CallPath::parse(PATH).unwrap();
    let found = async || {
        let page = search
            .search(&agent, &workspace, &SearchRequest::list())
            .await?;
        Ok::<_, Error>(
            page.hits()
                .iter()
                .map(|hit| hit.call_path().as_str().to_owned())
                .collect::<Vec<_>>(),
        )
    };
    let call_roots = async || {
        let providers = search.searchable_providers(&agent, &workspace).await?;
        Ok::<_, Error>(
            providers
                .iter()
                .map(|provider| provider.call_root().as_str().to_owned())
                .collect::<Vec<_>>(),
        )
    };

    assert_eq!(found().await.unwrap(), [PATH]);
    assert_eq!(call_roots().await.unwrap(), ["coral.providers.weather"]);
    search
        .check_description_visibility(&agent, &workspace, &path)
        .await
        .expect("the Registration lasts on the module's clock");

    clock.set(expiry);
    let expired = |result: Result<(), Error>| {
        matches!(
            result,
            Err(Error::Workspace(
                coral_workspace::Error::AgentRegistrationExpired
            ))
        )
    };
    assert!(expired(found().await.map(drop)));
    assert!(expired(call_roots().await.map(drop)));
    assert!(expired(
        search
            .check_description_visibility(&agent, &workspace, &path)
            .await
    ));
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "all Principals recheck Workspace lifecycle and Membership authority on later pages"
)]
async fn discovery_rechecks_workspace_authority_on_every_page() {
    let fixture = TestModules::new().await;
    let user = organization_user(fixture.search.database.clone(), "user:workspace-search").await;
    let principal = AuthenticatedPrincipal::user(user.clone());
    let workspace = fixture.create_workspace(&user).await;
    let context = change(user, 20, '2');
    let member = AuthenticatedPrincipal::user(
        organization_user(fixture.search.database.clone(), "user:member-search").await,
    );
    let organization = coral_workspace::OrganizationModule::new(fixture.search.database.clone());
    fixture
        .workspaces
        .set_membership(
            &context,
            &workspace,
            member.authenticated_user().unwrap(),
            coral_workspace::WorkspaceRole::Member,
        )
        .await
        .unwrap();
    let issued = fixture
        .workspaces
        .create_agent(
            &context,
            &RequestId::generate(),
            &workspace,
            coral_workspace::AgentDisplayName::parse("Worker").unwrap(),
            None,
        )
        .await
        .unwrap();
    let agent = fixture
        .workspaces
        .authenticate_agent(
            &workspace,
            issued.credential.expose(),
            coral_db::UnixNanos::new(21),
        )
        .await
        .unwrap();
    fixture
        .publish_tracer(context.actor(), &workspace, "https://example.test")
        .await;
    let mut document = credential_document();
    *document.get_mut("security").unwrap() = serde_json::json!([]);
    fixture
        .publish_configured(
            &context,
            &workspace,
            &document,
            "weatherAgain",
            CredentialRoute::None,
        )
        .await;
    let request = SearchRequest::list().with_limit(SearchLimit::parse(1).unwrap());
    let mut offsets = Vec::new();
    for actor in [&principal, &agent, &member] {
        let page = fixture
            .search
            .search(actor, &workspace, &request)
            .await
            .unwrap();
        offsets.push(page.next_offset().unwrap());
    }
    fixture
        .workspaces
        .archive(&context, &workspace, &IfMatch::any())
        .await
        .unwrap();
    let path = CallPath::parse("coral.providers.weatherAgain.getForecast").unwrap();
    for (actor, offset) in [&principal, &agent, &member].into_iter().zip(&offsets) {
        assert!(matches!(
            fixture
                .search
                .search(actor, &workspace, &request.clone().with_offset(*offset))
                .await,
            Err(Error::Workspace(coral_workspace::Error::WorkspaceArchived))
        ));
        assert!(matches!(
            fixture.search.describe(actor, &workspace, &path, &[]).await,
            Err(Error::Workspace(coral_workspace::Error::WorkspaceArchived))
        ));
        // An agent still lists tools in an archived Workspace, and the list
        // names the Call Roots, as an inspection of the Workspace may.
        assert_eq!(
            fixture
                .search
                .searchable_providers(actor, &workspace)
                .await
                .unwrap()
                .iter()
                .map(|provider| provider.call_root().as_str())
                .collect::<Vec<_>>(),
            ["coral.providers.weather", "coral.providers.weatherAgain"]
        );
    }
    fixture
        .workspaces
        .restore(&context, &workspace, &IfMatch::any())
        .await
        .unwrap();
    for actor in [&principal, &agent, &member] {
        fixture
            .assert_discovery(
                actor,
                &workspace,
                &[
                    "coral.providers.weather.getForecast",
                    "coral.providers.weatherAgain.getForecast",
                ],
                &[],
            )
            .await;
    }
    fixture
        .workspaces
        .update_agent_registration(
            &context,
            &workspace,
            issued.inspection.registration.id(),
            &IfMatch::any(),
            true,
            Some(coral_db::UnixNanos::new(1)),
        )
        .await
        .unwrap();
    assert!(matches!(
        fixture
            .search
            .search(
                &agent,
                &workspace,
                &request
                    .clone()
                    .with_offset(*offsets.get(1).expect("Agent offset"))
            )
            .await,
        Err(Error::Workspace(
            coral_workspace::Error::AgentRegistrationExpired
        ))
    ));
    assert!(matches!(
        fixture
            .search
            .describe(&agent, &workspace, &path, &[])
            .await,
        Err(Error::Workspace(
            coral_workspace::Error::AgentRegistrationExpired
        ))
    ));
    let administrator = change(
        AuthenticatedUser::organization_member(
            UserId::parse("user:search-role-admin").unwrap(),
            OrganizationRole::Owner,
        ),
        1,
        '1',
    );
    organization.provision_login(&administrator).await.unwrap();
    coral_test_support::set_upstream_disabled(
        &fixture.search.database,
        member.authenticated_user().unwrap().user_id(),
        true,
    )
    .await;
    // A disabled Member is denied on a later page, and an Organization Owner
    // without a Membership on a first page, like any non-Member.
    let organization_owner = AuthenticatedPrincipal::user(administrator.actor().clone());
    for (actor, request) in [
        (
            &member,
            request.clone().with_offset(*offsets.last().unwrap()),
        ),
        (&organization_owner, request),
    ] {
        assert!(matches!(
            fixture.search.search(actor, &workspace, &request).await,
            Err(Error::Workspace(coral_workspace::Error::WorkspaceNotFound))
        ));
        assert!(matches!(
            fixture.search.describe(actor, &workspace, &path, &[]).await,
            Err(Error::AuthoringDescriptionNotFound)
        ));
    }
}

#[tokio::test]
async fn exact_provider_readiness_does_not_read_unrelated_providers() {
    let fixture = TestModules::new().await;
    let user = organization_user(fixture.search.database.clone(), "user:exact-readiness").await;
    let workspace = fixture.create_workspace(&user).await;
    let wanted = fixture
        .publish_tracer(&user, &workspace, TRACER_UPSTREAM_URL)
        .await;
    let unrelated = fixture
        .publish_configured(
            &change(user.clone(), 40, '4'),
            &workspace,
            &credential_document(),
            "unrelated",
            CredentialRoute::Caller,
        )
        .await;
    provider_faults::make_provider_unreadable(&fixture.search.database, &workspace, unrelated.id())
        .await;
    assert!(
        matches!(
            fixture
                .search
                .inspect_provider_readiness(&user, &workspace)
                .await,
            Err(Error::Provider(_))
        ),
        "the repository fault must affect whole-Workspace inspection"
    );
    let exact = fixture
        .search
        .inspect_provider_readiness_for(&user, &workspace, &wanted.provider_id)
        .await
        .expect("one Provider must not depend on an unrelated catalog");
    assert_eq!(exact.provider.id(), &wanted.provider_id);
    assert_eq!(
        exact.blockers,
        [] as [coral_provider::access::ProviderBlocker; 0]
    );
}

#[tokio::test]
async fn readiness_inspection_does_not_require_private_tool_persistence() {
    // Drop the Private Tool schema and the search index: any accidental
    // repository read must fail, even when no Private Tools exist. Readiness
    // depends only on Tool domains and reads no index.
    let fixture = TestModules::new().await;
    fixture
        .fixture
        .execute_fixture_sql(
            "DROP TABLE search_entities; DROP TABLE search_index_states; DROP TABLE private_tool_records; DROP TABLE private_tool_lifecycle_events;",
        )
        .await
        .expect("drop Functions and the search index");
    let user = organization_user(fixture.search.database.clone(), "user:focused-readiness").await;
    let workspace = fixture.create_workspace(&user).await;
    fixture
        .publish_tracer(&user, &workspace, TRACER_UPSTREAM_URL)
        .await;

    let inspections = fixture
        .search
        .inspect_provider_readiness(&user, &workspace)
        .await
        .expect("readiness never reads Private Tools");
    assert_eq!(inspections.len(), 1);
    assert_eq!(
        inspections.first().unwrap().blockers,
        [] as [coral_provider::access::ProviderBlocker; 0]
    );
    let agent = fixture
        .workspaces
        .create_agent(
            &change(user.clone(), 50, '5'),
            &RequestId::generate(),
            &workspace,
            coral_workspace::AgentDisplayName::parse("No function reads").unwrap(),
            None,
        )
        .await
        .unwrap();
    let inspected = fixture
        .search
        .inspect_agent_providers(&user, &workspace, agent.inspection.agent.principal().id())
        .await
        .expect("Agent readiness never reads Private Tools either");
    assert_eq!(
        inspected
            .into_iter()
            .map(|value| value.readiness)
            .collect::<Vec<_>>(),
        inspections
    );
}

#[tokio::test]
async fn readiness_ignores_unreadable_private_tools_for_the_same_caller() {
    let fixture = TestModules::new().await;
    let user = organization_user(
        fixture.search.database.clone(),
        "user:readiness-many-functions",
    )
    .await;
    let principal = AuthenticatedPrincipal::user(user.clone());
    let workspace = fixture.create_workspace(&user).await;
    fixture
        .publish_tracer(&user, &workspace, TRACER_UPSTREAM_URL)
        .await;
    let change =
        PrivateToolChangeContext::new(principal.clone(), coral_db::UnixNanos::new(40), trace('4'));
    let mut saved = Vec::new();
    for index in 0..32 {
        let function = fixture
            .private_tools
            .save(
                &change,
                &workspace,
                PrivateToolSave::new(
                    PrivateToolPath::parse(&format!("helpers.function{index}")).unwrap(),
                    AuthoredToolDescription::parse("Return a number").unwrap(),
                    AuthoredToolSource::parse(
                        "export default function value(): number { return 1; }",
                    )
                    .unwrap(),
                ),
            )
            .await
            .unwrap();
        saved.push(function);
    }
    let before = fixture
        .search
        .inspect_provider_readiness(&user, &workspace)
        .await
        .unwrap();
    for function in &saved {
        tool_faults::corrupt_description(&fixture.search.database, &workspace, function.id()).await;
    }
    assert!(
        matches!(
            fixture
                .search
                .search(&principal, &workspace, &SearchRequest::list())
                .await,
            Err(Error::Tools(coral_tools::Error::CorruptData(_)))
        ),
        "the fault must affect real Private Tool repository reads"
    );
    let after = fixture
        .search
        .inspect_provider_readiness(&user, &workspace)
        .await
        .expect("unrelated authoring persistence must not affect readiness");
    assert_eq!(after, before);
}

#[tokio::test]
#[expect(
    clippy::indexing_slicing,
    reason = "one Workspace has exactly one Provider to inspect"
)]
async fn provider_inspection_reports_policy_and_lifecycle_blockers() {
    use coral_provider::access::ProviderBlocker;
    let fixture = TestModules::new().await;
    let user = organization_user(fixture.search.database.clone(), "user:inspect-ready").await;
    let workspace = fixture.create_workspace(&user).await;
    let published = fixture
        .publish_tracer(&user, &workspace, TRACER_UPSTREAM_URL)
        .await;
    let ready = fixture
        .search
        .inspect_provider_readiness(&user, &workspace)
        .await
        .expect("inspect Providers");
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].provider.id(), &published.provider_id);
    assert_eq!(
        ready[0].blockers,
        [] as [coral_provider::access::ProviderBlocker; 0]
    );
    assert!(!format!("{ready:?}").contains(ACCOUNT_LABEL_CANARY));

    // Disabling the only Tool leaves the Provider with nothing to call.
    fixture
        .policies
        .set_access_state(
            &change(user.clone(), 50, '5'),
            published.policy_target.clone(),
            ToolAccessState::Disabled,
        )
        .await
        .unwrap();
    let disabled = fixture
        .search
        .inspect_provider_readiness(&user, &workspace)
        .await
        .unwrap();
    assert_eq!(disabled[0].blockers, vec![ProviderBlocker::NoToolsReady]);

    // Revocation is reported by the Provider Module, ahead of discovery evidence.
    fixture
        .providers
        .disable_provider(
            &change(user.clone(), 60, '6'),
            &workspace.clone(),
            &published.provider_id,
            &IfMatch::any(),
        )
        .await
        .unwrap();
    let revoked = fixture
        .search
        .inspect_provider_readiness(&user, &workspace)
        .await
        .unwrap();
    assert_eq!(revoked[0].blockers, vec![ProviderBlocker::ProviderDisabled]);

    // A User without Workspace access cannot inspect Providers at all.
    let stranger =
        organization_user(fixture.search.database.clone(), "user:inspect-stranger").await;
    assert!(matches!(
        fixture
            .search
            .inspect_provider_readiness(&stranger, &workspace)
            .await,
        Err(Error::Workspace(coral_workspace::Error::WorkspaceNotFound))
    ));
}

fn credential_document() -> serde_json::Value {
    serde_json::json!({
        "openapi":"3.1.0", "info":{"title":"Private weather","version":"1"},
        "servers":[{"url":"https://weather.example"}], "security":[{"bearer":[]}],
        "components":{"securitySchemes":{"bearer":{"type":"http","scheme":"bearer"}}},
        "paths":{"/forecast":{"get":{"operationId":"getForecast","responses":{"200":{"description":"Forecast"}}}}}
    })
}

/// The source of a small Authored Tool whose one input is `limit`.
const SMALL_TOOL_SOURCE: &str =
    "export default function run(input: { limit: number }): number { return input.limit; }";

struct TestModules {
    fixture: TestDatabase,
    workspaces: WorkspaceModule,
    providers: ProviderModule,
    policies: ToolPolicyModule,
    private_tools: PrivateToolModule,
    shared_tools: SharedToolModule,
    search: UniversalSearchModule,
    index: crate::SearchIndex,
}

impl TestModules {
    async fn new() -> Self {
        Self::with_plan(coral_db::migration_plan()).await
    }

    /// The modules over a database that `plan` migrated, such as one from
    /// before a search step.
    async fn with_plan(plan: &coral_db::MigrationPlan) -> Self {
        let fixture = TestDatabase::new(plan)
            .await
            .expect("create Universal Search test database");
        let database = fixture.database();
        let workspaces = WorkspaceModule::new(database.clone());
        let providers = ProviderModule::with_running_catalog(
            DestinationPolicy::default().with_loopback(coral_outbound::NetworkAccess::HttpAndHttps),
            database.clone(),
            workspaces.clone(),
        );
        let policies = ToolPolicyModule::new(database.clone(), workspaces.clone());
        let compiler = coral_run_executor::testing::LazyTestCompiler::client();
        let private_tools = PrivateToolModule::with_compiler_client(
            database.clone(),
            workspaces.clone(),
            compiler.clone(),
            coral_test_support::TEST_COMPILATION_TIMEOUT,
        );
        let shared_tools = SharedToolModule::with_compiler_client(
            database.clone(),
            workspaces.clone(),
            compiler,
            coral_test_support::TEST_COMPILATION_TIMEOUT,
        );
        let index = crate::SearchIndex::new(database.clone(), std::time::Duration::from_mins(5));
        let search = UniversalSearchModule::new(database, workspaces.clone());
        Self {
            fixture,
            workspaces,
            providers,
            policies,
            private_tools,
            shared_tools,
            search,
            index,
        }
    }

    /// Converges the search index on what the owners hold: one reconcile pass.
    async fn converge(&self) {
        self.index.reconcile().await;
    }

    /// Creates the vector table of the manifest's dimension, as boot does
    /// with the vector side on.
    async fn prepare_vectors(&self) {
        crate::prepare_vector_table(
            &self.search.database,
            crate::VectorStorage::On {
                dimension: coral_embed::MANIFEST.dimension,
            },
        )
        .await
        .expect("create the vector table");
    }

    /// An index whose Embedder embeds with `model`, ready at once, and
    /// retries a failed batch after a short pause.
    fn index_with(&self, model: std::sync::Arc<dyn coral_embed::Embed>) -> crate::SearchIndex {
        self.index_with_cores(model, std::num::NonZeroUsize::MIN)
    }

    /// [`Self::index_with`], with the Embedder on `cores` threads.
    fn index_with_cores(
        &self,
        model: std::sync::Arc<dyn coral_embed::Embed>,
        cores: std::num::NonZeroUsize,
    ) -> crate::SearchIndex {
        let (_ready, model) = tokio::sync::watch::channel(crate::ModelLoad::Ready(model));
        crate::SearchIndex::new(
            self.search.database.clone(),
            std::time::Duration::from_mins(5),
        )
        .with_embedder(model, cores)
        .with_embedder_retry_pause(std::time::Duration::from_millis(10))
    }

    /// Saves one small Private Tool at `path` with `description`.
    async fn save_private_tool(
        &self,
        principal: &AuthenticatedPrincipal,
        workspace_id: &WorkspaceId,
        path: &str,
        description: &str,
        occurred_at_unix_nanos: i64,
    ) -> coral_tools::PrivateTool {
        self.save_source(
            principal,
            workspace_id,
            path,
            description,
            SMALL_TOOL_SOURCE,
            occurred_at_unix_nanos,
        )
        .await
    }

    /// Publishes `review` as the Workspace Owner `owner`, and notifies
    /// nothing. Returns the published Shared Tool.
    async fn publish_shared_tool(
        &self,
        owner: &AuthenticatedUser,
        workspace_id: &WorkspaceId,
        review: SharedToolPublish,
    ) -> coral_tools::SharedTool {
        self.shared_tools
            .publish_as_reviewed(&change(owner.clone(), 60, '6'), workspace_id, review, None)
            .await
            .expect("publish the Shared Tool")
            .published()
            .expect("the published Shared Tool")
            .clone()
    }

    /// Adds a new User, `id`, to the Workspace as a Member, as its Owner
    /// `owner`.
    async fn add_member(
        &self,
        owner: &AuthenticatedUser,
        workspace_id: &WorkspaceId,
        id: &str,
    ) -> AuthenticatedPrincipal {
        let member = organization_user(self.search.database.clone(), id).await;
        self.workspaces
            .set_membership(
                &change(owner.clone(), 50, '5'),
                workspace_id,
                &member,
                coral_workspace::WorkspaceRole::Member,
            )
            .await
            .expect("add the Member");
        AuthenticatedPrincipal::user(member)
    }

    /// Saves `source` as the Private Tool at `path` with `description`.
    async fn save_source(
        &self,
        principal: &AuthenticatedPrincipal,
        workspace_id: &WorkspaceId,
        path: &str,
        description: &str,
        source: &str,
        occurred_at_unix_nanos: i64,
    ) -> coral_tools::PrivateTool {
        self.private_tools
            .save(
                &PrivateToolChangeContext::new(
                    principal.clone(),
                    coral_db::UnixNanos::new(occurred_at_unix_nanos),
                    trace('5'),
                ),
                workspace_id,
                PrivateToolSave::new(
                    PrivateToolPath::parse(path).expect("Private Tool path"),
                    AuthoredToolDescription::parse(description).expect("description"),
                    AuthoredToolSource::parse(source).expect("source"),
                ),
            )
            .await
            .expect("save Private Tool")
    }

    /// Deletes the Private Tool at `path`. Its row stays in the index, and
    /// no index write follows: a reconcile pass removes it.
    async fn delete_private_tool(
        &self,
        principal: &AuthenticatedPrincipal,
        workspace_id: &WorkspaceId,
        path: &str,
        occurred_at_unix_nanos: i64,
    ) {
        self.private_tools
            .delete(
                &PrivateToolChangeContext::new(
                    principal.clone(),
                    coral_db::UnixNanos::new(occurred_at_unix_nanos),
                    trace('5'),
                ),
                workspace_id,
                &PrivateToolPath::parse(path).expect("Private Tool path"),
            )
            .await
            .expect("delete Private Tool");
    }

    async fn publish_configured(
        &self,
        context: &ChangeContext,
        workspace: &WorkspaceId,
        document: &serde_json::Value,
        namespace: &str,
        route: CredentialRoute,
    ) -> coral_provider::Provider {
        coral_workspace::OrganizationModule::new(self.search.database.clone())
            .provision_login(context)
            .await
            .unwrap();
        self.providers
            .publish_openapi_fixture(
                context,
                workspace,
                OpenApiDocument::parse(&document.to_string()).unwrap(),
                namespace,
                route,
            )
            .await
            .unwrap()
    }

    async fn regenerate_workspace_provider(
        &self,
        context: &ChangeContext,
        workspace: &WorkspaceId,
        provider: &coral_provider::ProviderId,
        document: &serde_json::Value,
    ) {
        let setup = self
            .providers
            .prepare_openapi_fixture(
                context,
                workspace,
                OpenApiDocument::parse(&document.to_string()).unwrap(),
            )
            .await
            .unwrap();
        let publication = self
            .providers
            .regenerate_provider(
                context,
                &IfMatch::any(),
                ProviderRegenerationRequest::new(
                    ManagementRequestId::parse(&setup.id().to_string()).unwrap(),
                    workspace.clone(),
                    provider.clone(),
                    setup.id().clone(),
                    1,
                )
                .with_incompatible_configuration_confirmation(),
            )
            .await
            .unwrap()
            .skip_search();
        assert_eq!(publication.outcome(), ProviderPublicationOutcome::Succeeded);
    }

    async fn assert_discovery(
        &self,
        principal: &AuthenticatedPrincipal,
        workspace: &WorkspaceId,
        visible: &[&str],
        hidden: &[&str],
    ) {
        self.converge().await;
        for request in [
            SearchRequest::list(),
            SearchRequest::query(SearchQuery::parse("forecast").unwrap()),
        ] {
            let page = self
                .search
                .search(principal, workspace, &request)
                .await
                .unwrap();
            let mut paths = page
                .hits()
                .iter()
                .map(|item| item.call_path().as_str())
                .collect::<Vec<_>>();
            paths.sort_unstable();
            assert_eq!(paths, visible);
            for item in page.hits() {
                let exact = self
                    .search
                    .describe(principal, workspace, item.call_path(), &[])
                    .await
                    .unwrap();
                assert_eq!(exact.authoring().call_path(), item.call_path());
                assert!(!format!("{exact:?}").contains("user-discovery-secret-canary"));
            }
            assert!(!format!("{page:?}").contains("user-discovery-secret-canary"));
        }
        if let Some(user) = principal.authenticated_user() {
            let inspections = self
                .search
                .inspect_provider_readiness(user, workspace)
                .await
                .unwrap();
            for inspection in inspections {
                let prefix = format!("{}.", inspection.provider.call_root().as_str());
                // A User's personal Account is not readiness, so it agrees with discovery.
                assert_eq!(
                    inspection.blockers.is_empty(),
                    visible.iter().any(|path| path.starts_with(&prefix)),
                    "User readiness must agree with discovery",
                );
            }
        }
        for path in hidden
            .iter()
            .copied()
            .chain(["coral.providers.absent.getForecast"])
        {
            assert!(matches!(
                self.search
                    .describe(principal, workspace, &CallPath::parse(path).unwrap(), &[])
                    .await,
                Err(Error::AuthoringDescriptionNotFound)
            ));
        }
    }

    async fn create_workspace(&self, user: &AuthenticatedUser) -> WorkspaceId {
        coral_workspace::OrganizationModule::new(self.search.database.clone())
            .provision_login(&change(user.clone(), 1, '1'))
            .await
            .unwrap();
        let workspace_id = self
            .workspaces
            .create(
                &change(user.clone(), 10, '1'),
                WorkspaceDisplayName::parse("Search tracer").expect("display name"),
            )
            .await
            .expect("create Workspace")
            .id()
            .clone();
        // Every Workspace Coral serves has its Private and Shared Providers.
        let mut transaction = self.search.database.begin().await.unwrap();
        for provider in [
            coral_provider::CoralDefinedProvider::Private,
            coral_provider::CoralDefinedProvider::Shared,
        ] {
            self.providers
                .install_coral_defined_in_transaction(
                    &mut transaction,
                    &change(user.clone(), 10, '1'),
                    &workspace_id,
                    provider,
                )
                .await
                .expect("install a Provider Coral defines")
                .skip_search();
        }
        transaction.commit().await.unwrap();
        workspace_id
    }

    async fn publish_openapi(
        &self,
        user: &AuthenticatedUser,
        workspace_id: &WorkspaceId,
        document: &str,
        namespace: &str,
        occurred_at_unix_nanos: i64,
    ) -> coral_provider::ProviderId {
        self.providers
            .publish_openapi_fixture(
                &change(user.clone(), occurred_at_unix_nanos, '8'),
                workspace_id,
                OpenApiDocument::parse(document).expect("OpenAPI document"),
                namespace,
                CredentialRoute::None,
            )
            .await
            .expect("publish Provider")
            .id()
            .clone()
    }

    /// Discovery over the same database whose named retrievers fail to rank.
    fn failing_search(&self, kinds: &[EntityKind]) -> UniversalSearchModule {
        UniversalSearchModule::with_failing_rankings(
            self.search.database.clone(),
            self.workspaces.clone(),
            kinds,
        )
    }

    async fn publish_tracer(
        &self,
        user: &AuthenticatedUser,
        workspace_id: &WorkspaceId,
        upstream_url: &str,
    ) -> PublishedTracer {
        let document = format!(
            r#"{{
              "openapi": "3.1.0",
              "info": {{
                "title": "Weather Tracer",
                "version": "1.0.0",
                "x-account-label": "{ACCOUNT_LABEL_CANARY}"
              }},
              "servers": [{{ "url": "{upstream_url}/{EXECUTION_BINDING_CANARY}" }}],
              "security": [],
              "paths": {{
                "/forecast": {{
                  "get": {{
                    "operationId": "getForecast",
                    "summary": "Get one weather forecast",
                    "description": "Fetch the current conditions for one forecast location.",
                    "deprecated": true,
                    "tags": ["forecast", "weather"],
                    "externalDocs": {{
                      "description": "Use a stable location identifier when one is available.",
                      "url": "https://docs.example.test/forecast"
                    }},
                    "x-private-schema": "{RAW_SCHEMA_CANARY}",
                    "responses": {{
                      "200": {{
                        "description": "Forecast",
                        "content": {{
                          "application/json": {{
                            "schema": {{
                              "type": "object",
                              "properties": {{
                                "temperatureC": {{ "type": "number" }}
                              }},
                              "required": ["temperatureC"]
                            }}
                          }}
                        }}
                      }}
                    }}
                  }}
                }}
              }}
            }}"#
        );
        let setup = self
            .providers
            .prepare_openapi_fixture(
                &change(user.clone(), 20, '2'),
                workspace_id,
                OpenApiDocument::parse(&document).expect("OpenAPI document"),
            )
            .await
            .expect("create Provider Setup");
        let publication = self
            .providers
            .publish_workspace_provider(
                &change(user.clone(), 30, '3'),
                WorkspaceProviderPublicationRequest::new(
                    ManagementRequestId::parse("52000000-0000-4000-8000-000000000001")
                        .expect("request id"),
                    workspace_id.clone(),
                    setup.id().clone(),
                    ProviderNamespace::parse("weather").expect("namespace"),
                    CredentialRoute::None,
                ),
            )
            .await
            .expect("publish tracer Provider")
            .skip_search();
        let published = publication
            .published_provider()
            .expect("successful Provider publication");
        let tool_key = ToolKey::parse("getForecast").expect("Tool Key");
        PublishedTracer {
            provider_id: published.id().clone(),
            policy_target: ToolPolicyTarget::new(
                workspace_id.clone(),
                published.access().id().clone(),
                tool_key,
            ),
        }
    }

    async fn save_tracer(
        &self,
        principal: &AuthenticatedPrincipal,
        workspace_id: &WorkspaceId,
        description: &str,
        occurred_at_unix_nanos: i64,
    ) -> coral_tools::PrivateTool {
        self.private_tools
            .save(
                &PrivateToolChangeContext::new(
                    principal.clone(),
                    coral_db::UnixNanos::new(occurred_at_unix_nanos),
                    trace('4'),
                ),
                workspace_id,
                PrivateToolSave::new(
                    PrivateToolPath::parse("internal.formatForecast").expect("Saved path"),
                    AuthoredToolDescription::parse(description).expect("description"),
                    AuthoredToolSource::parse(&format!(
                        r#"interface Forecast {{ temperatureC: number }}
const sourceEvidence = "{SAVED_SOURCE_CANARY}";
export default function formatForecast(value: Forecast): string {{
    void sourceEvidence;
    return `${{value.temperatureC}} C`;
}}"#
                    ))
                    .expect("source"),
                ),
            )
            .await
            .expect("save tracer Private Tool")
    }
}

/// Shared single-Workspace harness with one published tracer Provider for
/// index and Embedder tests.
struct World {
    modules: TestModules,
    user: AuthenticatedUser,
    workspace: WorkspaceId,
    tracer: coral_provider::ProviderId,
    index: crate::SearchIndex,
}

impl World {
    async fn publish_tracer() -> Self {
        Self::publish_with_modules(TestModules::new().await).await
    }

    async fn publish_with_modules(modules: TestModules) -> Self {
        let user = organization_user(modules.search.database.clone(), "user:search-world").await;
        let workspace = modules.create_workspace(&user).await;
        let tracer = modules
            .publish_tracer(&user, &workspace, TRACER_UPSTREAM_URL)
            .await
            .provider_id;
        let index = crate::SearchIndex::new(modules.search.database.clone(), RECONCILE_INTERVAL);
        Self {
            modules,
            user,
            workspace,
            tracer,
            index,
        }
    }

    async fn publish_tracer_with_vectors() -> Self {
        let world = Self::publish_tracer().await;
        world.modules.prepare_vectors().await;
        world
    }

    /// Publishes a second Provider, `"ledger"`, from `document`.
    async fn publish_ledger(&self, document: &str) -> coral_provider::ProviderId {
        self.modules
            .publish_openapi(&self.user, &self.workspace, document, "ledger", 50)
            .await
    }

    /// When each of the Workspace's Search Entity rows last changed, by
    /// document id.
    async fn row_stamps(&self) -> Vec<(String, coral_db::UnixNanos)> {
        use sea_query::{Alias, Expr, ExprTrait as _, Order, Query};
        self.modules
            .search
            .database
            .fetch_all(
                Query::select()
                    .columns(["doc_id", "indexed_at_unix_nanos"].map(Alias::new))
                    .from(Alias::new("search_entities"))
                    .and_where(Expr::col(Alias::new("workspace_id")).eq(self.workspace.to_string()))
                    .order_by(Alias::new("doc_id"), Order::Asc)
                    .to_owned(),
            )
            .await
            .expect("read the row stamps")
    }

    async fn execute(&self, sql: &str) {
        self.modules
            .fixture
            .execute_fixture_sql(sql)
            .await
            .expect("execute fixture SQL");
    }
}

/// The Call Paths of a page's hits, in rank order.
fn paths(page: &crate::SearchPage) -> Vec<&str> {
    page.hits()
        .iter()
        .map(|item| item.call_path().as_str())
        .collect()
}

/// The keys of an exported span, in order, less the `code.*` and `thread.*`
/// keys the tracing bridge adds to every span.
fn exported_keys(span: &opentelemetry_sdk::trace::SpanData) -> Vec<&str> {
    let mut keys = span
        .attributes
        .iter()
        .map(|attribute| attribute.key.as_str())
        .filter(|key| !key.starts_with("code.") && !key.starts_with("thread."))
        .collect::<Vec<_>>();
    keys.sort_unstable();
    keys
}

async fn organization_user(
    database: std::sync::Arc<coral_db::Database>,
    id: &str,
) -> AuthenticatedUser {
    coral_test_support::provision_user(database, id, OrganizationRole::Member).await
}

/// Waits until `ready` holds: the backlog observer samples in the
/// background.
async fn wait_for_observation(ready: impl Fn() -> bool) {
    assert!(
        eventually_holds(std::time::Duration::from_secs(5), async || ready()).await,
        "background backlog observation converges"
    );
}
