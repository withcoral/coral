//! The model's `search` tool.

use coral_catalog::{
    SearchArguments, SearchHit, SearchOutput, SearchResult, SearchRetriever, SearchRetrieverState,
};
use coral_search::{
    DiscoveryRequest, ExactPaths, SearchInput, SearchRequest, UniversalSearchModule,
};
use serde::Serialize;
use serde_json::json;

use crate::run_tools::{Caller, RunTools, ToolOutput, shortened};

/// Runs one tool call of the model's, `search` here and the rest in
/// `run_tools`, and shortens its result.
pub(crate) async fn call(
    module: &UniversalSearchModule,
    run_tools: &RunTools,
    caller: &Caller,
    name: &str,
    arguments: &str,
) -> ToolOutput {
    let mut output = match name {
        "search" => {
            let (content, is_error) = search(module, caller, arguments).await;
            ToolOutput {
                content,
                is_error,
                run_id: None,
            }
        }
        _ => run_tools.call(caller, name, arguments).await,
    };
    output.content = shortened(output.content);
    output
}

/// Core's discovery as the lead's caller, written as the model reads it.
async fn search(
    module: &UniversalSearchModule,
    caller: &Caller,
    arguments: &str,
) -> (String, bool) {
    let request = match request(arguments) {
        Ok(request) => request,
        Err((code, message)) => return (error(code, &message), true),
    };
    let found = module
        .discover(&caller.principal, &caller.workspace_id, &request)
        .await;
    match found.as_ref().map(coral_search::projection::discovery) {
        Ok(SearchOutput::Page(page)) => (json!(Page::from(&page)).to_string(), false),
        Ok(SearchOutput::Paths(paths)) => (json!(&paths).to_string(), false),
        Err(failure) => {
            let (code, message) = reason(failure);
            (error(code, &message), true)
        }
    }
}

/// A page of hits.
#[derive(Serialize)]
struct Page<'a> {
    hits: &'a [SearchHit],
    #[serde(skip_serializing_if = "Option::is_none")]
    next_offset: Option<u32>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    retriever_statuses: Vec<RetrieverStatus>,
}

/// A retriever whose results may be missing from the page.
#[derive(Serialize)]
struct RetrieverStatus {
    retriever: SearchRetriever,
    state: SearchRetrieverState,
}

impl<'a> From<&'a SearchResult> for Page<'a> {
    fn from(page: &'a SearchResult) -> Self {
        Self {
            hits: &page.hits,
            next_offset: page.next_offset,
            retriever_statuses: page
                .retriever_statuses
                .iter()
                .map(|status| RetrieverStatus {
                    retriever: status.retriever,
                    state: status.state,
                })
                .collect(),
        }
    }
}

/// The model's arguments as a discovery request, or what to correct.
fn request(arguments: &str) -> Result<DiscoveryRequest, (&'static str, String)> {
    let invalid = |message: String| ("invalid_arguments", message);
    let arguments = serde_json::from_str(arguments)
        .map_err(|_not_json| invalid("Pass the arguments as a JSON object.".to_owned()))?;
    let arguments = SearchArguments::parse(&arguments).map_err(|problems| {
        let problems = problems
            .iter()
            .map(|problem| format!("{}: {}", problem.field(), problem.reason()));
        invalid(problems.collect::<Vec<_>>().join("; "))
    })?;
    let request = match arguments {
        SearchArguments::Query {
            query,
            provider,
            limit,
            offset,
        } => {
            let provider = provider.map(|provider| provider.values());
            let input = SearchInput {
                query,
                provider: provider.unwrap_or_default(),
                limit,
                offset,
            };
            SearchRequest::try_from(input).map(DiscoveryRequest::Query)
        }
        SearchArguments::Paths { paths, types } => {
            ExactPaths::new(paths, types).map(DiscoveryRequest::Paths)
        }
    };
    request.map_err(|failure| reason(&failure))
}

/// The code and text that core marks safe to show, or a general message.
fn reason(failure: &coral_search::Error) -> (&'static str, String) {
    failure
        .safe_rejection()
        .unwrap_or_else(|| ("internal_error", "Search failed. Try again.".to_owned()))
}

/// A failure in the shape that `exec`, `wait` and `cancel` write one, recorded on the call's span.
fn error(code: &'static str, message: &str) -> String {
    coral_telemetry::record_failure(&tracing::Span::current(), code);
    json!({"error": {"code": code, "message": message}}).to_string()
}
