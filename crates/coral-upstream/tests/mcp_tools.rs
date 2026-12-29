//! MCP wire evidence through the upstream Adapter's public interface.
#![allow(
    unused_crate_dependencies,
    reason = "integration targets inherit library dependencies"
)]
#![expect(clippy::indexing_slicing, reason = "assert known fixture JSON members")]

use coral_catalog::AuthenticationConfiguration;
use coral_catalog::{MaterializationOutcome, McpDiscoverySnapshot, ProviderSetupInput};
use coral_outbound::DestinationPolicy;
use coral_upstream::{
    DispatchAttribution, McpRejection, McpResources, McpUpstream, ReadyMcpDispatch,
};
use serde_json::{Value, json};
use std::sync::Arc;
use wiremock::matchers::{body_partial_json, method};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

fn loopback() -> DestinationPolicy {
    DestinationPolicy::default().with_loopback(coral_outbound::NetworkAccess::HttpAndHttps)
}

fn materialize_snapshot(snapshot: &Value) -> coral_catalog::PreparedProviderCatalog {
    let snapshot = McpDiscoverySnapshot::parse(&snapshot.to_string()).expect("snapshot");
    match coral_catalog::materialize(loopback(), &ProviderSetupInput::from(snapshot), &[]) {
        MaterializationOutcome::Ready(catalog) => catalog,
        MaterializationOutcome::Rejected(reason) => panic!("{}", reason.message()),
    }
}

fn tool_named<'a>(
    catalog: &'a coral_catalog::PreparedProviderCatalog,
    key: &str,
) -> &'a coral_catalog::MaterializedTool {
    catalog
        .tools()
        .iter()
        .find(|op| op.key().as_str() == key)
        .unwrap_or_else(|| panic!("tool {key}"))
}

fn catalog(url: &str) -> coral_catalog::PreparedProviderCatalog {
    catalog_with_contract(url, None)
}

fn catalog_with_contract(
    url: &str,
    credential_contract: Option<Value>,
) -> coral_catalog::PreparedProviderCatalog {
    let mut snapshot = json!({
        "protocolVersion": "2025-11-25",
        "serverInfo": {"name": "fixture", "version": "1"},
        "server": {"transport": "streamable_http", "url": url},
        "capabilities": {"tools": {}, "resources": {}, "tasks": {"requests": {"tools": {"call": {}}}}},
        "tools": [{
            "name": "mixed", "inputSchema": {"type": "object"},
            "outputSchema": {"type": "object", "properties": {"count": {"type": "integer"}}},
            "execution": {"taskSupport": "optional"},
            "annotations": {"readOnlyHint": true}
        }]
    });
    if let Some(contract) = credential_contract {
        snapshot["credentialContract"] = contract;
    }
    materialize_snapshot(&snapshot)
}

async fn server(result: Value) -> MockServer {
    server_with_response(
        move |request: &Request| {
            let request: Value = request.body_json().expect("tool call");
            assert_eq!(request["params"]["name"], "mixed");
            assert_eq!(request["params"]["arguments"], json!({"page": 2}));
            assert!(request["params"].get("task").is_none());
            assert!(request["params"].get("inputResponses").is_none());
            ResponseTemplate::new(200).set_body_json(json!({
                "jsonrpc": "2.0", "id": request["id"], "result": result
            }))
        },
        false,
    )
    .await
}

async fn server_with_response(
    response: impl wiremock::Respond + 'static,
    session: bool,
) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"method": "initialize"})))
        .respond_with(move |request: &Request| {
            let request: Value = request.body_json().expect("initialize");
            assert_eq!(request["params"]["capabilities"], json!({}));
            let response = ResponseTemplate::new(200).set_body_json(json!({
                "jsonrpc": "2.0", "id": request["id"],
                "result": {"protocolVersion": "2025-11-25", "capabilities": {"tools": {}, "resources": {}},
                           "serverInfo": {"name": "fixture", "version": "1"}}
            }));
            if session { response.insert_header("mcp-session-id", "private-session") } else { response }
        })
        .mount(&server).await;
    Mock::given(method("POST"))
        .and(body_partial_json(
            json!({"method": "notifications/initialized"}),
        ))
        .respond_with(ResponseTemplate::new(202))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"method": "tools/call"})))
        .respond_with(response)
        .expect(1)
        .mount(&server)
        .await;
    server
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one resource-link scenario asserts projection, provenance and explicit read"
)]
async fn resource_references_preserve_position_and_only_read_with_the_issuing_provider() {
    let server = server(json!({"content": [
        {"type": "text", "text": "before"},
        {"type": "resource_link", "uri": "private://bucket/secret?token=hidden", "name": "report", "title": "Report", "description": "Read separately", "mimeType": "text/plain", "size": 123,
         "annotations": {"priority": 0.7}, "_meta": {"vendor/version": 2}},
        {"type": "resource", "resource": {"uri": "private://inline/secret", "text": "inline", "mimeType": "text/plain", "_meta": {"vendor/encoding": "utf-8"}}},
        {"type": "text", "text": "after"}
    ]})).await;
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"method": "resources/read"})))
        .respond_with(|request: &Request| {
            let request: Value = request.body_json().expect("read request");
            assert_eq!(request["params"]["uri"], "private://bucket/secret?token=hidden");
            ResponseTemplate::new(200).set_body_json(json!({
                "jsonrpc": "2.0", "id": request["id"], "result": {
                    "contents": [{"uri": "private://bucket/secret?token=hidden", "text": "report body", "mimeType": "text/plain", "_meta": {"vendor/page": 1}}],
                    "_meta": {"vendor/read": true}, "content": ["read extension, not a tool block"], "ttlMs": "provider extension",
                    "isError": true
                }
            }))
        }).expect(1).mount(&server).await;
    let catalog = catalog(&server.uri());
    let tool = catalog
        .tools()
        .iter()
        .find(|op| op.key().as_str() == "mixed")
        .expect("tool");
    let read = catalog
        .tools()
        .iter()
        .find(|op| op.key().as_str() == "resources/read")
        .expect("resource Tool");
    let resources = Arc::new(McpResources::default());
    let upstream = McpUpstream::new(
        DestinationPolicy::default().with_loopback(coral_outbound::NetworkAccess::HttpAndHttps),
    )
    .expect("client");
    let dispatch = ReadyMcpDispatch::plan(
        tool,
        &json!({"page": 2}),
        "provider-a",
        resources.clone(),
        coral_value::ValueLimits::default(),
    )
    .expect("plan");
    let outcome = upstream.send(dispatch).await.expect("links");
    let content = &outcome.tool_result()["data"]["content"];
    assert_eq!(content[0], json!({"type": "text", "text": "before"}));
    assert_eq!(content[1]["name"], "report");
    assert_eq!(content[1]["title"], "Report");
    assert_eq!(content[1]["description"], "Read separately");
    assert_eq!(content[1]["mimeType"], "text/plain");
    assert_eq!(content[1]["size"], 123);
    assert_eq!(content[1]["annotations"], json!({"priority": 0.7}));
    assert_eq!(content[1]["_meta"], json!({"vendor/version": 2}));
    assert_eq!(content[2]["resource"]["text"], "inline");
    assert_eq!(content[3], json!({"type": "text", "text": "after"}));
    assert!(!outcome.tool_result().to_string().contains("private://"));
    assert_eq!(
        server.received_requests().await.expect("requests").len(),
        3,
        "links are never auto-read"
    );
    let args = json!({"reference": content[1]["resource"]});
    for invalid in [
        json!({"reference": "private://bucket/secret?token=hidden"}),
        json!({"uri": "private://bucket/secret"}),
        json!({"reference": {"$coralMcpResource": "forged"}}),
    ] {
        assert!(
            ReadyMcpDispatch::plan(
                read,
                &invalid,
                "provider-a",
                resources.clone(),
                coral_value::ValueLimits::default()
            )
            .is_err()
        );
    }
    assert!(
        ReadyMcpDispatch::plan(
            read,
            &args,
            "provider-b",
            resources.clone(),
            coral_value::ValueLimits::default()
        )
        .is_err(),
        "same server URL does not mean same Provider"
    );
    assert!(
        ReadyMcpDispatch::plan(
            read,
            &args,
            "provider-a",
            Arc::new(McpResources::default()),
            coral_value::ValueLimits::default()
        )
        .is_err(),
        "another Run has no authority to use the reference"
    );
    let dispatch = ReadyMcpDispatch::plan(
        read,
        &args,
        "provider-a",
        resources,
        coral_value::ValueLimits::default(),
    )
    .expect("exact Provider reference");
    let outcome = upstream.send(dispatch).await.expect("resource read");
    // `isError` belongs to tool results; on a read it is an extension field.
    assert_eq!(outcome.class(), coral_upstream::OutcomeClass::Success);
    assert_eq!(
        outcome.tool_result()["data"]["contents"][0]["text"],
        "report body"
    );
    assert_eq!(
        outcome.tool_result()["data"]["contents"][0]["_meta"],
        json!({"vendor/page": 1})
    );
    assert_eq!(
        outcome.tool_result()["metadata"],
        json!({"kind": "mcp", "_meta": {"vendor/read": true}})
    );
    assert_eq!(
        outcome.tool_result()["data"]["content"],
        json!(["read extension, not a tool block"])
    );
    assert_eq!(outcome.tool_result()["data"]["ttlMs"], "provider extension");
    assert!(!outcome.tool_result().to_string().contains("private://"));
    assert_eq!(server.received_requests().await.expect("requests").len(), 6);
}

async fn call_once(
    server: &MockServer,
    limit: usize,
) -> Result<coral_upstream::McpOutcome, coral_upstream::SendError> {
    let catalog = catalog(&server.uri());
    let tool = catalog
        .tools()
        .iter()
        .find(|op| op.key().as_str() == "mixed")
        .expect("tool");
    let dispatch = ReadyMcpDispatch::plan(
        tool,
        &json!({"page": 2}),
        "provider-a",
        Arc::new(McpResources::default()),
        coral_value::ValueLimits::new(8 << 20, 16 << 20, limit, 64 << 20).expect("limits"),
    )
    .expect("plan");
    McpUpstream::new(
        DestinationPolicy::default().with_loopback(coral_outbound::NetworkAccess::HttpAndHttps),
    )
    .expect("client")
    .send(dispatch)
    .await
}

#[tokio::test]
async fn request_associated_sse_preserves_an_empty_complete_result_and_absent_fields() {
    let server = server_with_response(
        |request: &Request| {
            let request: Value = request.body_json().expect("call");
            let result = json!({"jsonrpc": "2.0", "id": request["id"], "result": {"content": []}});
            ResponseTemplate::new(200).set_body_raw(
                format!(": heartbeat\r\n\r\nevent: message\r\ndata: {result}\r\n\r\n"),
                "text/event-stream",
            )
        },
        true,
    )
    .await;
    let outcome = call_once(&server, 4096)
        .await
        .expect("SSE complete response");
    assert_eq!(
        outcome.tool_result(),
        &json!({"data": {"content": []}, "metadata": {"kind": "mcp"}})
    );
    server.verify().await;
    let requests = server.received_requests().await.expect("requests");
    assert!(
        requests.iter().all(|request| request.method != "GET"),
        "no unsolicited resource stream"
    );
    assert_eq!(
        requests
            .iter()
            .filter(|request| request
                .body_json::<Value>()
                .is_ok_and(|value| value["method"] == "tools/call"))
            .count(),
        1
    );
}

#[test]
fn mcp_request_limit_includes_the_wire_envelope_before_dispatch() {
    let catalog = catalog("http://127.0.0.1:1/mcp");
    let tool = catalog
        .tools()
        .iter()
        .find(|op| op.key().as_str() == "mixed")
        .expect("Tool");
    let arguments = json!({"text":"x".repeat(950)});
    assert!(arguments.to_string().len() < 1024);
    assert!(matches!(
        ReadyMcpDispatch::plan(
            tool,
            &arguments,
            "provider-a",
            Arc::new(McpResources::default()),
            coral_value::ValueLimits::new(512, 2048, 1024, 4096).expect("limits")
        ),
        Err(coral_upstream::PlanError::InputTooLarge)
    ));
}

#[test]
fn an_http_plan_refuses_an_mcp_binding() {
    let catalog = catalog("http://127.0.0.1:1/mcp");
    let tool = catalog
        .tools()
        .iter()
        .find(|op| op.key().as_str() == "mixed")
        .expect("Tool");
    assert!(matches!(
        coral_upstream::ReadyHttpDispatch::plan(
            tool,
            &Arc::new(catalog.schema_graph().clone()),
            &json!({}),
            coral_value::ValueLimits::default()
        ),
        Err(coral_upstream::PlanError::UnsupportedProtocol)
    ));
}

async fn modern_server_with_response(response: impl wiremock::Respond + 'static) -> MockServer {
    let server = MockServer::start().await;
    mount_modern_discover(&server).await;
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"method": "tools/call"})))
        .respond_with(response)
        .mount(&server)
        .await;
    server
}

async fn send_tool_once(
    catalog: &coral_catalog::PreparedProviderCatalog,
    arguments: &Value,
    limits: coral_value::ValueLimits,
) -> Result<coral_upstream::McpOutcome, coral_upstream::SendError> {
    let dispatch = ReadyMcpDispatch::plan(
        tool_named(catalog, "mixed"),
        arguments,
        "provider-a",
        Arc::new(McpResources::default()),
        limits,
    )
    .expect("plan");
    McpUpstream::new(loopback())
        .expect("client")
        .send(dispatch)
        .await
}

#[tokio::test]
async fn mcp_request_at_the_wire_byte_limit_is_sent_once() {
    let limit = 1024;
    let limits = coral_value::ValueLimits::new(512, 2048, limit, 4096).expect("limits");

    for modern in [false, true] {
        let respond = move |request: &Request| {
            let req: Value = request.body_json().expect("call");
            let result = if modern {
                json!({"resultType": "complete", "content": []})
            } else {
                json!({"content": []})
            };
            ResponseTemplate::new(200)
                .set_body_json(json!({"jsonrpc": "2.0", "id": req["id"], "result": result}))
        };
        let (server, catalog) = if modern {
            let server = modern_server_with_response(respond).await;
            let catalog = modern_catalog(&server.uri());
            (server, catalog)
        } else {
            let server = server_with_response(respond, true).await;
            let catalog = catalog(&server.uri());
            (server, catalog)
        };
        let (empty_len, expected_calls) = if modern {
            send_tool_once(
                &catalog,
                &json!({"text": ""}),
                coral_value::ValueLimits::default(),
            )
            .await
            .expect("probe outcome");
            let probe_len = server
                .received_requests()
                .await
                .expect("requests")
                .into_iter()
                .find(|req| {
                    req.body_json::<Value>()
                        .is_ok_and(|value| value["method"] == "tools/call")
                })
                .expect("probe call")
                .body
                .len();
            (probe_len, 2)
        } else {
            let empty_wire = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"mixed","arguments":{"text":""},"_meta":{"progressToken":0}}}"#;
            (empty_wire.len(), 1)
        };

        let exact = json!({"text": "x".repeat(limit - empty_len)});
        send_tool_once(&catalog, &exact, limits)
            .await
            .expect("complete outcome");
        let calls: Vec<_> = server
            .received_requests()
            .await
            .expect("requests")
            .into_iter()
            .filter(|req| {
                req.body_json::<Value>()
                    .is_ok_and(|value| value["method"] == "tools/call")
            })
            .collect();
        assert_eq!(calls.len(), expected_calls, "modern={modern}");
        assert_eq!(
            calls.last().expect("call").body.len(),
            limit,
            "modern={modern}"
        );

        let oversized = json!({"text": "x".repeat(limit + 1 - empty_len)});
        assert!(
            matches!(
                ReadyMcpDispatch::plan(
                    tool_named(&catalog, "mixed"),
                    &oversized,
                    "provider-a",
                    Arc::new(McpResources::default()),
                    limits,
                ),
                Err(coral_upstream::PlanError::InputTooLarge)
            ),
            "modern={modern}"
        );
    }
}

#[tokio::test]
async fn oversized_json_and_sse_results_keep_the_size_failure_category() {
    for media in ["application/json", "text/event-stream"] {
        let server = server_with_response(
            ResponseTemplate::new(200).set_body_raw("x".repeat(5000), media),
            true,
        )
        .await;
        assert!(matches!(
            call_once(&server, 4096).await,
            Err(coral_upstream::SendError::ResultTooLarge)
        ));
        server.verify().await;
    }
}

#[tokio::test]
async fn expired_sessions_protocol_errors_and_oversized_results_never_repeat_the_call() {
    for response in [
        ResponseTemplate::new(404),
        ResponseTemplate::new(503),
        ResponseTemplate::new(200).set_body_raw("not JSON", "application/json"),
        ResponseTemplate::new(200).set_body_raw("x".repeat(5000), "application/json"),
        ResponseTemplate::new(200)
            .set_body_raw(format!("data: {}", "x".repeat(5000)), "text/event-stream"),
    ] {
        let server = server_with_response(response, true).await;
        call_once(&server, 4096)
            .await
            .expect_err("no complete result");
        server.verify().await;
        let requests = server.received_requests().await.expect("requests");
        assert_eq!(
            requests
                .iter()
                .filter(|request| request
                    .body_json::<Value>()
                    .is_ok_and(|value| value["method"] == "initialize"))
                .count(),
            1,
            "expired session must not cause reinitialization and replay"
        );
        assert_eq!(
            requests
                .iter()
                .filter(|request| request
                    .body_json::<Value>()
                    .is_ok_and(|value| value["method"] == "tools/call"))
                .count(),
            1
        );
    }
}

/// What the peer's `tools/list` says about the called tool once `tools/call`
/// is refused with JSON-RPC `-32602`.
#[derive(Clone, Copy, Debug)]
enum ToolListing {
    Lists,
    ListsOnSecondPage,
    Omits,
    Fails,
}

async fn mount_tool_listing(server: &MockServer, listing: ToolListing) {
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"method": "tools/list"})))
        .respond_with(move |request: &Request| {
            let request: Value = request.body_json().expect("tools/list");
            let tools = |names: &[&str]| -> Vec<Value> {
                names
                    .iter()
                    .map(|name| json!({"name": name, "inputSchema": {"type": "object"}}))
                    .collect()
            };
            let result = match listing {
                ToolListing::Fails => return ResponseTemplate::new(500),
                ToolListing::Lists => json!({"tools": tools(&["other", "mixed"])}),
                ToolListing::ListsOnSecondPage
                    if request["params"]["cursor"] == json!("page-2") =>
                {
                    json!({"tools": tools(&["mixed"])})
                }
                ToolListing::ListsOnSecondPage => {
                    json!({"tools": tools(&["other"]), "nextCursor": "page-2"})
                }
                ToolListing::Omits => json!({"tools": tools(&["other"])}),
            };
            ResponseTemplate::new(200)
                .set_body_json(json!({"jsonrpc": "2.0", "id": request["id"], "result": result}))
        })
        .mount(server)
        .await;
}

async fn requests_for(server: &MockServer, method: &str) -> usize {
    server
        .received_requests()
        .await
        .expect("requests")
        .iter()
        .filter(|request| {
            request
                .body_json::<Value>()
                .is_ok_and(|value| value["method"] == method)
        })
        .count()
}

async fn assert_json_rpc_rejection(
    modern: bool,
    code: i64,
    sse: bool,
    listing: ToolListing,
    expected: McpRejection,
    listings: usize,
) {
    let respond = move |request: &Request| {
        let request: Value = request.body_json().expect("call");
        let envelope = json!({"jsonrpc": "2.0", "id": request["id"], "error": {
            "code": code, "message": "Invalid params: message-canary",
            "data": {"field": "zzzUnknown", "secret": "data-canary"}
        }});
        if sse {
            ResponseTemplate::new(200)
                .set_body_raw(format!("data: {envelope}\n\n"), "text/event-stream")
        } else {
            ResponseTemplate::new(200).set_body_json(envelope)
        }
    };
    let server = if modern {
        modern_server_with_response(respond).await
    } else {
        server_with_response(respond, true).await
    };
    mount_tool_listing(&server, listing).await;
    let error = if modern {
        let catalog = modern_catalog(&server.uri());
        send_tool_once(&catalog, &json!({}), coral_value::ValueLimits::default())
            .await
            .expect_err("a JSON-RPC error is an answer, not a result")
    } else {
        call_once(&server, 4096)
            .await
            .expect_err("a JSON-RPC error is an answer, not a result")
    };
    assert!(
        matches!(error, coral_upstream::SendError::McpRejected(rejection) if rejection == expected),
        "modern={modern} {listing:?}: {error:?}"
    );
    assert!(
        !error.to_string().contains("canary"),
        "the peer's error payload never leaves the Adapter: {error}"
    );
    server.verify().await;
    assert_eq!(requests_for(&server, "tools/call").await, 1);
    assert_eq!(requests_for(&server, "tools/list").await, listings);
    if modern && listings > 0 {
        let list_req = server
            .received_requests()
            .await
            .expect("requests")
            .into_iter()
            .find(|req| {
                req.body_json::<Value>()
                    .is_ok_and(|value| value["method"] == "tools/list")
            })
            .expect("tools/list request");
        assert_eq!(
            list_req
                .headers
                .get("mcp-method")
                .and_then(|v| v.to_str().ok()),
            Some("tools/list")
        );
    }
}

#[tokio::test]
async fn json_rpc_errors_are_typed_rejections_that_never_repeat_the_call() {
    for (modern, code, sse, listing, expected, listings) in [
        (
            false,
            -32602,
            false,
            ToolListing::Lists,
            McpRejection::InvalidParams,
            1,
        ),
        (
            false,
            -32602,
            true,
            ToolListing::Lists,
            McpRejection::InvalidParams,
            1,
        ),
        (
            false,
            -32602,
            false,
            ToolListing::ListsOnSecondPage,
            McpRejection::InvalidParams,
            2,
        ),
        (
            false,
            -32602,
            false,
            ToolListing::Omits,
            McpRejection::UnknownTool,
            1,
        ),
        (
            true,
            -32602,
            false,
            ToolListing::Omits,
            McpRejection::UnknownTool,
            1,
        ),
        // An unreadable listing keeps the peer's own answer.
        (
            false,
            -32602,
            false,
            ToolListing::Fails,
            McpRejection::InvalidParams,
            1,
        ),
        (
            false,
            -32603,
            false,
            ToolListing::Lists,
            McpRejection::Other(-32603),
            0,
        ),
        // On 2025-* protocols, -32022 is not a defined protocol-drift code and
        // stays a peer rejection rather than McpProtocolChanged.
        (
            false,
            -32022,
            false,
            ToolListing::Lists,
            McpRejection::Other(-32022),
            0,
        ),
    ] {
        assert_json_rpc_rejection(modern, code, sse, listing, expected, listings).await;
    }
}

#[tokio::test]
async fn a_json_rpc_error_on_resources_read_is_a_typed_rejection_without_a_listing_read() {
    for (code, expected) in [
        (-32602, McpRejection::InvalidParams),
        (-32603, McpRejection::Other(-32603)),
    ] {
        let server = server(json!({"content": [
            {"type": "resource_link", "uri": "private://bucket/report", "name": "report"}
        ]}))
        .await;
        Mock::given(method("POST"))
            .and(body_partial_json(json!({"method": "resources/read"})))
            .respond_with(move |request: &Request| {
                let request: Value = request.body_json().expect("read request");
                ResponseTemplate::new(200).set_body_json(json!({
                    "jsonrpc": "2.0", "id": request["id"], "error": {
                        "code": code, "message": "Resource not found: message-canary",
                        "data": {"uri": "private://bucket/report", "secret": "data-canary"}
                    }
                }))
            })
            .expect(1)
            .mount(&server)
            .await;
        let catalog = catalog(&server.uri());
        let tool = catalog
            .tools()
            .iter()
            .find(|op| op.key().as_str() == "mixed")
            .expect("tool");
        let read = catalog
            .tools()
            .iter()
            .find(|op| op.key().as_str() == "resources/read")
            .expect("resource Tool");
        let resources = Arc::new(McpResources::default());
        let upstream = McpUpstream::new(
            DestinationPolicy::default().with_loopback(coral_outbound::NetworkAccess::HttpAndHttps),
        )
        .expect("client");
        let dispatch = ReadyMcpDispatch::plan(
            tool,
            &json!({"page": 2}),
            "provider-a",
            resources.clone(),
            coral_value::ValueLimits::default(),
        )
        .expect("plan");
        let outcome = upstream.send(dispatch).await.expect("link");
        let args = json!({"reference": outcome.tool_result()["data"]["content"][0]["resource"]});
        let dispatch = ReadyMcpDispatch::plan(
            read,
            &args,
            "provider-a",
            resources,
            coral_value::ValueLimits::default(),
        )
        .expect("reference");
        let error = upstream
            .send(dispatch)
            .await
            .expect_err("a JSON-RPC error is an answer, not a result");
        assert!(
            matches!(error, coral_upstream::SendError::McpRejected(rejection) if rejection == expected),
            "{code}: {error:?}"
        );
        assert!(
            !error.to_string().contains("canary"),
            "the peer's error payload never leaves the Adapter: {error}"
        );
        server.verify().await;
        assert_eq!(
            requests_for(&server, "resources/read").await,
            1,
            "{code}: a rejection is never retried"
        );
        assert_eq!(
            requests_for(&server, "tools/list").await,
            0,
            "{code}: only a tools/call rejection reads the listing"
        );
    }
}

#[tokio::test]
async fn a_malformed_json_rpc_error_is_not_a_rejection() {
    for error in [
        json!({"code": -32602}),
        json!({"message": "no code"}),
        json!({"code": "-32602", "message": "code must be an integer"}),
    ] {
        let server = server_with_response(
            move |request: &Request| {
                let request: Value = request.body_json().expect("call");
                ResponseTemplate::new(200)
                    .set_body_json(json!({"jsonrpc": "2.0", "id": request["id"], "error": error}))
            },
            false,
        )
        .await;
        let error = call_once(&server, 4096)
            .await
            .expect_err("a malformed error envelope is no answer");
        assert!(
            matches!(error, coral_upstream::SendError::McpRequest),
            "{error:?}"
        );
        server.verify().await;
    }
}

/// A complete result that Coral cannot use is malformed. A result that the
/// SDK cannot decode never completes the request, so it is no answer.
#[tokio::test]
async fn an_unusable_result_is_malformed_and_an_undecodable_one_is_no_answer() {
    for (result, malformed) in [
        (json!({"structuredContent": {"count": 1}}), true),
        (
            json!({"content": [{"type": "resource_link", "name": "n", "uri": ""}]}),
            true,
        ),
        (
            json!({"content": [{"type": "resource", "resource": {"uri": "", "text": "x"}}]}),
            true,
        ),
        (json!({"content": "not blocks"}), false),
    ] {
        let case = result.to_string();
        let server = server_with_response(
            move |request: &Request| {
                let request: Value = request.body_json().expect("call");
                ResponseTemplate::new(200)
                    .set_body_json(json!({"jsonrpc": "2.0", "id": request["id"], "result": result}))
            },
            false,
        )
        .await;
        let error = call_once(&server, 4096)
            .await
            .expect_err("the result is unusable");
        assert!(
            if malformed {
                matches!(error, coral_upstream::SendError::MalformedResult)
            } else {
                matches!(error, coral_upstream::SendError::McpRequest)
            },
            "{case}: {error:?}"
        );
        server.verify().await;
    }
}

#[tokio::test]
async fn a_refused_initialize_is_an_incomplete_request_not_a_rejection() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(|request: &Request| {
            let request: Value = request.body_json().expect("json-rpc");
            ResponseTemplate::new(200).set_body_json(json!({
                "jsonrpc": "2.0", "id": request["id"],
                "error": {"code": -32602, "message": "unsupported protocol version"}
            }))
        })
        .mount(&server)
        .await;
    let error = call_once(&server, 4096)
        .await
        .expect_err("no session was established");
    assert!(
        matches!(error, coral_upstream::SendError::McpRequest),
        "{error:?}"
    );
    assert!(
        !server
            .received_requests()
            .await
            .expect("requests")
            .iter()
            .any(|request| request
                .body_json::<Value>()
                .is_ok_and(|value| value["method"] == "tools/call")),
        "the Tool request is never sent without a session"
    );
}

#[tokio::test]
async fn tool_extension_fields_do_not_change_the_result_method() {
    let expected = json!({"content": [], "isError": true, "tools": [], "resources": [], "contents": ["extra"], "resultType": "provider extension"});
    for sse in [false, true] {
        let response = expected.clone();
        let server = server_with_response(
            move |request: &Request| {
                let request: Value = request.body_json().expect("call");
                let envelope = json!({"jsonrpc": "2.0", "id": request["id"], "result": response});
                if sse {
                    ResponseTemplate::new(200)
                        .set_body_raw(format!("data: {envelope}\n\n"), "text/event-stream")
                } else {
                    ResponseTemplate::new(200).set_body_json(envelope)
                }
            },
            false,
        )
        .await;
        let outcome = call_once(&server, 4096)
            .await
            .expect("extensions cannot reclassify a complete tool result");
        assert_eq!(
            outcome.tool_result(),
            &json!({"data": expected, "metadata": {"kind": "mcp"}})
        );
        server.verify().await;
    }
}

#[tokio::test]
async fn incomplete_tool_response_is_not_a_complete_outcome() {
    let server = server(json!({"structuredContent": {"only": "partial"}})).await;
    call_once(&server, 16 * 1024 * 1024)
        .await
        .expect_err("a missing required content field cannot be silently manufactured");
    server.verify().await;
}

#[tokio::test]
async fn complete_tool_outcomes_preserve_content_and_only_is_error_is_an_error_response() {
    for is_error in [None, Some(false), Some(true)] {
        let mut result = json!({
            "content": [
                {"type": "text", "text": "before", "annotations": {"audience": ["assistant"], "priority": 0.7}, "_meta": {"vendor/part": 1}},
                {"type": "image", "data": "AAE=", "mimeType": "image/png"},
                {"type": "audio", "data": "AgM=", "mimeType": "audio/wav"},
                {"type": "text", "text": "after"}
            ],
            "structuredContent": {"count": "not the declared integer", "cursor": "next-page"},
            "_meta": {"vendor/request": "r-123"}
        });
        if let Some(value) = is_error {
            result["isError"] = json!(value);
        }
        let server = server(result.clone()).await;
        let outcome = call_once(&server, 16 * 1024 * 1024)
            .await
            .expect("complete outcome, even isError");
        let meta = result
            .as_object_mut()
            .expect("result")
            .remove("_meta")
            .expect("metadata");
        assert_eq!(
            outcome.tool_result(),
            &json!({"data": result, "metadata": {"kind": "mcp", "_meta": meta}})
        );
        assert_eq!(
            outcome.class(),
            if is_error == Some(true) {
                coral_upstream::OutcomeClass::ErrorResponse
            } else {
                coral_upstream::OutcomeClass::Success
            },
            "isError {is_error:?}"
        );
        server.verify().await;
        // Count JSON-RPC posts only: a session close from an earlier test can land
        // on a reused loopback port before this server's handshake.
        let posts = server
            .received_requests()
            .await
            .expect("requests")
            .iter()
            .filter(|request| request.method == "POST")
            .count();
        assert_eq!(
            posts, 3,
            "handshake and one call only; no discovery, pagination or task requests"
        );
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one fixture proves header injection, missing-credential refusal and contract rejection"
)]
async fn bearer_contract_sends_the_host_credential_and_credential_free_dispatch_refuses_one() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(wiremock::matchers::header(
            "authorization",
            "Bearer dispatch-canary",
        ))
        .and(body_partial_json(json!({"method": "initialize"})))
        .respond_with(|request: &Request| {
            let request: Value = request.body_json().expect("initialize");
            ResponseTemplate::new(200).set_body_json(json!({
                "jsonrpc": "2.0", "id": request["id"],
                "result": {"protocolVersion": "2025-11-25", "capabilities": {"tools": {}},
                           "serverInfo": {"name": "fixture", "version": "1"}}
            }))
        })
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(wiremock::matchers::header(
            "authorization",
            "Bearer dispatch-canary",
        ))
        .and(body_partial_json(
            json!({"method": "notifications/initialized"}),
        ))
        .respond_with(ResponseTemplate::new(202))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(wiremock::matchers::header(
            "authorization",
            "Bearer dispatch-canary",
        ))
        .and(body_partial_json(json!({"method": "tools/call"})))
        .respond_with(|request: &Request| {
            let request: Value = request.body_json().expect("call");
            ResponseTemplate::new(200).set_body_json(json!({
                "jsonrpc": "2.0", "id": request["id"], "result": {"content": []}
            }))
        })
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(401).insert_header("www-authenticate", "Bearer"))
        .mount(&server)
        .await;
    let url = format!("{}/mcp", server.uri());
    let authenticated = catalog_with_contract(
        &url,
        Some(json!(coral_catalog::ProviderCredentialContract::from(
            AuthenticationConfiguration::Bearer
        ))),
    );
    let tool = authenticated
        .tools()
        .iter()
        .find(|tool| tool.relative_path() == "mixed")
        .expect("tool");
    let resources = Arc::new(McpResources::default());
    let mut ready = ReadyMcpDispatch::plan(
        tool,
        &json!({"page": 2}),
        "provider",
        resources.clone(),
        coral_value::ValueLimits::default(),
    )
    .expect("plan");
    assert!(matches!(
        McpUpstream::new(
            DestinationPolicy::default().with_loopback(coral_outbound::NetworkAccess::HttpAndHttps),
        )
        .unwrap()
        .send(
            ReadyMcpDispatch::plan(
                tool,
                &json!({"page": 2}),
                "provider",
                resources.clone(),
                coral_value::ValueLimits::default()
            )
            .unwrap()
        )
        .await,
        Err(coral_upstream::SendError::CredentialRequired)
    ));
    let token = coral_credentials::CredentialValues::token(
        coral_credentials::Secret::new("dispatch-canary".into()).unwrap(),
    );
    ready.authorize(&token).expect("authorize bearer dispatch");
    assert_eq!(
        ready.authorize(&token),
        Err(coral_upstream::AuthorizeError::AlreadyAuthorized)
    );
    let outcome = McpUpstream::new(
        DestinationPolicy::default().with_loopback(coral_outbound::NetworkAccess::HttpAndHttps),
    )
    .unwrap()
    .send(ready)
    .await
    .expect("authenticated call");
    assert_eq!(outcome.tool_result()["data"]["content"], json!([]));

    let credential_free = catalog(&url);
    let tool = credential_free
        .tools()
        .iter()
        .find(|tool| tool.relative_path() == "mixed")
        .expect("tool");
    let mut ready = ReadyMcpDispatch::plan(
        tool,
        &json!({"page": 2}),
        "provider",
        resources,
        coral_value::ValueLimits::default(),
    )
    .expect("plan");
    assert_eq!(
        ready.authorize(&token),
        Err(coral_upstream::AuthorizeError::CredentialRequired)
    );
}

#[tokio::test]
async fn mcp_tools_send_confirmed_service_headers_without_credentials() {
    let server = server(json!({"content": []})).await;
    let snapshot = McpDiscoverySnapshot::parse(&json!({
        "protocolVersion": "2025-11-25", "serverInfo": {"name": "fixture", "version": "1"},
        "server": {"transport": "streamable_http", "url": server.uri()},
        "capabilities": {"tools": {}}, "tools": [{"name": "mixed", "inputSchema": {"type": "object"}}]
    }).to_string()).unwrap().restore_configuration(&json!({
        "authentication": {"method": "none"}, "display_name": "Fixture", "servers": {},
        "request_headers": {"x-tenant": "example"}
    }).to_string(), 1).unwrap();
    let policy =
        DestinationPolicy::default().with_loopback(coral_outbound::NetworkAccess::HttpAndHttps);
    let MaterializationOutcome::Ready(catalog) =
        coral_catalog::materialize(policy, &snapshot.into(), &[])
    else {
        panic!("catalog");
    };
    let dispatch = ReadyMcpDispatch::plan(
        catalog.tools().first().unwrap(),
        &json!({"page": 2}),
        "provider-a",
        Arc::new(McpResources::default()),
        coral_value::ValueLimits::default(),
    )
    .unwrap();
    McpUpstream::new(policy)
        .unwrap()
        .send(dispatch)
        .await
        .unwrap();
    for request in server.received_requests().await.unwrap() {
        assert_eq!(request.headers.get("x-tenant").unwrap(), "example");
        assert!(!request.headers.contains_key("authorization"));
    }
}

/// An MCP dispatch is one client span of the Invocation that sends it, and
/// every request of its session carries that span's `traceparent` and no
/// other trace context. A tool result with `isError: true` marks only the
/// client span as an error.
#[tokio::test]
async fn an_mcp_dispatch_carries_only_its_client_span_trace_context() {
    use coral_telemetry::testing::attribute;
    use opentelemetry::trace::{SpanKind, Status};
    use tracing::Instrument as _;

    let capture = coral_telemetry::testing::process_spans();
    let server = server(json!({"content": [], "isError": true})).await;
    let invocation = tracing::info_span!("coral.invocation");
    let trace = {
        use opentelemetry::trace::TraceContextExt as _;
        use tracing_opentelemetry::OpenTelemetrySpanExt as _;
        invocation.context().span().span_context().trace_id()
    };
    call_once(&server, 16 * 1024 * 1024)
        .instrument(invocation.clone())
        .await
        .expect("a complete isError outcome");
    drop(invocation);

    // The SDK's session task ends, and drops its spans, after the call returns.
    let mut spans = capture.finished();
    for _ in 0..200 {
        if spans
            .iter()
            .any(|span| span.span_context.trace_id() == trace)
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        spans = capture.finished();
    }
    let parent = spans
        .iter()
        .find(|span| span.span_context.trace_id() == trace && span.name == "coral.invocation")
        .expect("Invocation span");
    let client = spans
        .iter()
        .find(|span| span.span_context.trace_id() == trace && span.span_kind == SpanKind::Client)
        .expect("MCP client span");
    assert_eq!(client.name, "tools/call mixed");
    assert_eq!(client.parent_span_id, parent.span_context.span_id());
    for (key, value) in [
        ("mcp.method.name", "tools/call"),
        ("gen_ai.tool.name", "mixed"),
        ("server.address", "127.0.0.1"),
        ("error.type", "tool_error"),
    ] {
        assert_eq!(attribute(client, key).as_deref(), Some(value), "{key}");
    }
    assert!(attribute(client, "server.port").is_some());
    assert!(matches!(client.status, Status::Error { .. }));

    let expected = format!(
        "00-{}-{}-01",
        client.span_context.trace_id(),
        client.span_context.span_id()
    );
    let posts = server.received_requests().await.expect("requests");
    let posts = posts
        .iter()
        .filter(|request| request.method == "POST")
        .collect::<Vec<_>>();
    assert_eq!(posts.len(), 3);
    for request in posts {
        assert_eq!(
            request
                .headers
                .get_all("traceparent")
                .iter()
                .map(|value| value.to_str().expect("ASCII"))
                .collect::<Vec<_>>(),
            vec![expected.as_str()]
        );
        assert!(request.headers.get("tracestate").is_none());
        assert!(request.headers.get("baggage").is_none());
    }
}

/// An MCP dispatch records one exchange: its whole session's request and
/// response body bytes, and a complete outcome, even one with `isError`.
#[tokio::test]
async fn an_mcp_dispatch_records_its_exchange() {
    // Installed before the scoped capture, so no thread keeps none.
    coral_telemetry::testing::process_spans();
    let metrics = coral_telemetry::testing::MetricCapture::default();
    let _metrics = tracing::subscriber::set_default(metrics.subscriber());
    let server = server(json!({"content": [], "isError": true})).await;
    call_once(&server, 16 * 1024 * 1024)
        .await
        .expect("a complete isError outcome");

    let sent = server
        .received_requests()
        .await
        .expect("requests")
        .iter()
        .filter(|request| request.method == "POST")
        .map(|request| request.body.len())
        .sum::<usize>();
    let points = |name: &str| {
        metrics
            .named(name)
            .into_iter()
            .map(|point| (point.attributes, point.count, point.value))
            .collect::<Vec<_>>()
    };
    let protocol = |extra: &[(&str, &str)]| {
        [("provider.protocol", "mcp")]
            .iter()
            .chain(extra)
            .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let durations = points("coral.upstream.duration");
    let [(attributes, 1, _)] = durations.as_slice() else {
        panic!("one exchange");
    };
    assert_eq!(*attributes, protocol(&[("outcome", "response")]));
    assert_eq!(
        points("coral.upstream.request.size"),
        [(
            protocol(&[]),
            1,
            f64::from(u32::try_from(sent).expect("small"))
        )]
    );
    let responses = points("coral.upstream.response.size");
    let [(attributes, 1, received)] = responses.as_slice() else {
        panic!("one response size");
    };
    assert_eq!(*attributes, protocol(&[]));
    assert!(*received > 0.0);
}

async fn stateful_attribution_server() -> (MockServer, Arc<tokio::sync::Notify>) {
    let deleted = Arc::new(tokio::sync::Notify::new());
    let deleted_signal = Arc::clone(&deleted);
    let assert_meta_clean = |body: &Value| {
        assert!(
            body["params"]
                .get("_meta")
                .and_then(Value::as_object)
                .is_none_or(|meta| {
                    !meta.contains_key("coral-run-id") && !meta.contains_key("coral-invocation-id")
                }),
            "MCP params._meta must stay unchanged"
        );
    };
    let server = server_with_response(
        move |request: &Request| {
            let body: Value = request.body_json().expect("tool call");
            assert_meta_clean(&body);
            ResponseTemplate::new(200).set_body_json(json!({
                "jsonrpc": "2.0",
                "id": body["id"],
                "result": {
                    "content": [{
                        "type": "resource_link",
                        "uri": "private://bucket/report",
                        "name": "report"
                    }]
                }
            }))
        },
        true,
    )
    .await;
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"method": "resources/read"})))
        .respond_with(move |request: &Request| {
            let body: Value = request.body_json().expect("resources/read");
            assert_meta_clean(&body);
            ResponseTemplate::new(200).set_body_json(json!({
                "jsonrpc": "2.0",
                "id": body["id"],
                "result": {
                    "contents": [{
                        "uri": "private://bucket/report",
                        "text": "report body",
                        "mimeType": "text/plain"
                    }]
                }
            }))
        })
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .respond_with(move |_request: &Request| {
            deleted_signal.notify_one();
            ResponseTemplate::new(204)
        })
        .mount(&server)
        .await;
    (server, deleted)
}

fn attribution_catalog(
    policy: DestinationPolicy,
    uri: &str,
) -> coral_catalog::PreparedProviderCatalog {
    let snapshot = McpDiscoverySnapshot::parse(
        &json!({
            "protocolVersion": "2025-11-25",
            "serverInfo": {"name": "fixture", "version": "1"},
            "server": {"transport": "streamable_http", "url": uri},
            "capabilities": {"tools": {}, "resources": {}},
            "tools": [{"name": "mixed", "inputSchema": {"type": "object"}}]
        })
        .to_string(),
    )
    .expect("snapshot")
    .restore_configuration(
        &json!({
            "authentication": {"method": "none"},
            "display_name": "Fixture",
            "servers": {},
            "request_headers": {
                "x-tenant": "example",
                "coral-run-id": "spoofed-run",
                "coral-invocation-id": "spoofed-invocation"
            }
        })
        .to_string(),
        1,
    )
    .expect("restored snapshot");
    let MaterializationOutcome::Ready(catalog) =
        coral_catalog::materialize(policy, &snapshot.into(), &[])
    else {
        panic!("catalog");
    };
    catalog
}

fn assert_mcp_session_headers(
    case: &str,
    session_requests: &[Request],
    expected_method: &str,
    expected_attribution: Option<(&str, &str)>,
) {
    let methods = session_requests
        .iter()
        .map(|request| {
            if request.method == "DELETE" {
                "DELETE".to_owned()
            } else {
                request
                    .body_json::<Value>()
                    .expect("json-rpc")
                    .get("method")
                    .and_then(Value::as_str)
                    .expect("method")
                    .to_owned()
            }
        })
        .collect::<Vec<_>>();
    assert_eq!(
        methods,
        vec![
            "initialize",
            "notifications/initialized",
            expected_method,
            "DELETE",
        ],
        "{case}"
    );
    for (request, label) in session_requests.iter().zip(&methods) {
        let values = |name: &str| {
            request
                .headers
                .get_all(name)
                .iter()
                .map(|value| value.to_str().expect("ASCII"))
                .collect::<Vec<_>>()
        };
        if let Some((run_id, invocation_id)) = expected_attribution {
            assert_eq!(values("coral-run-id"), vec![run_id], "{case} {label}");
            assert_eq!(
                values("coral-invocation-id"),
                vec![invocation_id],
                "{case} {label}"
            );
        } else {
            assert!(values("coral-run-id").is_empty(), "{case} {label}");
            assert!(values("coral-invocation-id").is_empty(), "{case} {label}");
        }
    }
}

async fn mcp_attribution_target<'a>(
    catalog: &'a coral_catalog::PreparedProviderCatalog,
    policy: DestinationPolicy,
    resources: &Arc<McpResources>,
    deleted: &tokio::sync::Notify,
    read_resource: bool,
) -> (&'a coral_catalog::MaterializedTool, Value) {
    let call_tool = catalog
        .tools()
        .iter()
        .find(|op| op.key().as_str() == "mixed")
        .expect("tool");
    if !read_resource {
        return (call_tool, json!({"page": 2}));
    }
    let seed = McpUpstream::new(policy)
        .expect("client")
        .send(
            ReadyMcpDispatch::plan(
                call_tool,
                &json!({"page": 2}),
                "provider-a",
                Arc::clone(resources),
                coral_value::ValueLimits::default(),
            )
            .expect("seed plan"),
        )
        .await
        .expect("seed outcome");
    tokio::time::timeout(std::time::Duration::from_secs(2), deleted.notified())
        .await
        .expect("seed session delete");
    let read_tool = catalog
        .tools()
        .iter()
        .find(|op| op.key().as_str() == "resources/read")
        .expect("resources/read tool");
    (
        read_tool,
        json!({"reference": seed.tool_result()["data"]["content"][0]["resource"]}),
    )
}

#[tokio::test]
async fn mcp_attribution_headers_apply_to_every_session_request_only_when_enabled() {
    const RUN_ID: &str = "height-word-database-library";
    const INVOCATION_ID: &str = "550e8400-e29b-41d4-a716-446655440000";

    let policy =
        DestinationPolicy::default().with_loopback(coral_outbound::NetworkAccess::HttpAndHttps);

    for (case, enabled, with_attribution, read_resource, expect_headers) in [
        ("default off tools/call", None, true, false, false),
        ("explicit false tools/call", Some(false), true, false, false),
        (
            "enabled without attribution",
            Some(true),
            false,
            false,
            false,
        ),
        ("enabled tools/call", Some(true), true, false, true),
        ("enabled resources/read", Some(true), true, true, true),
    ] {
        let (server, deleted) = stateful_attribution_server().await;
        let catalog = attribution_catalog(policy, &server.uri());
        let resources = Arc::new(McpResources::default());
        let (tool, arguments) =
            mcp_attribution_target(&catalog, policy, &resources, &deleted, read_resource).await;

        let before_count = server.received_requests().await.expect("requests").len();
        let mut dispatch = ReadyMcpDispatch::plan(
            tool,
            &arguments,
            "provider-a",
            Arc::clone(&resources),
            coral_value::ValueLimits::default(),
        )
        .expect("plan");
        if with_attribution {
            dispatch = dispatch.with_attribution(DispatchAttribution::new(RUN_ID, INVOCATION_ID));
        }
        let mut upstream = McpUpstream::new(policy).expect("client");
        if let Some(enabled) = enabled {
            upstream = upstream.with_attribution_headers(enabled);
        }
        upstream.send(dispatch).await.expect(case);
        tokio::time::timeout(std::time::Duration::from_secs(2), deleted.notified())
            .await
            .expect("session delete");

        let all_requests = server.received_requests().await.expect("requests");
        let session_requests = all_requests
            .get(before_count..)
            .expect("session request slice");
        assert_mcp_session_headers(
            case,
            session_requests,
            if read_resource {
                "resources/read"
            } else {
                "tools/call"
            },
            expect_headers.then_some((RUN_ID, INVOCATION_ID)),
        );
    }
}

fn modern_catalog(url: &str) -> coral_catalog::PreparedProviderCatalog {
    materialize_snapshot(&json!({
        "protocolVersion": "2026-07-28",
        "resultType": "complete",
        "supportedVersions": ["2026-07-28"],
        "ttlMs": 0,
        "cacheScope": "private",
        "_meta": {
            "io.modelcontextprotocol/serverInfo": {"name": "modern", "version": "1"}
        },
        "server": {"transport": "streamable_http", "url": url},
        "capabilities": {"tools": {}, "resources": {}},
        "tools": [{
            "name": "mixed",
            "inputSchema": {"type": "object"},
            "outputSchema": {"type": "array", "items": {"type": "string"}},
            "annotations": {"readOnlyHint": true}
        }]
    }))
}

async fn mount_modern_discover(server: &MockServer) {
    Mock::given(method("POST"))
        .and(wiremock::matchers::header(
            "mcp-protocol-version",
            "2026-07-28",
        ))
        .and(wiremock::matchers::header("mcp-method", "server/discover"))
        .and(body_partial_json(json!({"method": "server/discover"})))
        .respond_with(|request: &Request| {
            let body: Value = request.body_json().expect("discover");
            ResponseTemplate::new(200).set_body_json(json!({
                "jsonrpc": "2.0",
                "id": body["id"],
                "result": {
                    "resultType": "complete",
                    "supportedVersions": ["2026-07-28"],
                    "capabilities": {"tools": {}, "resources": {}},
                    "ttlMs": 0,
                    "cacheScope": "private"
                }
            }))
        })
        .mount(server)
        .await;
}

#[tokio::test]
async fn modern_2026_07_28_rejects_non_complete_result_types_as_malformed() {
    let upstream = McpUpstream::new(loopback()).expect("client");
    for (case, body) in [
        (
            "input_required",
            json!({
                "resultType": "input_required",
                "requestState": "state-1",
                "inputRequests": {"q1": {"method": "elicitation/create", "params": {"mode": "form", "message": "Confirm", "requestedSchema": {"type": "object", "properties": {}}}}}
            }),
        ),
        (
            "task",
            json!({
                "resultType": "task",
                "taskId": "task-1",
                "status": "working",
                "createdAt": "2026-12-20T00:00:00Z",
                "lastUpdatedAt": "2026-12-20T00:00:00Z",
                "ttlMs": 60_000
            }),
        ),
        (
            "missing_result_type",
            json!({
                "content": [{"type": "text", "text": "missing resultType"}]
            }),
        ),
        (
            "undecodable_non_complete_with_content",
            json!({
                "resultType": "input_required",
                "content": [{"type": "text", "text": "not complete"}]
            }),
        ),
    ] {
        let server = MockServer::start().await;
        mount_modern_discover(&server).await;
        let response = body.clone();
        Mock::given(method("POST"))
            .and(body_partial_json(json!({"method": "tools/call"})))
            .respond_with(move |request: &Request| {
                let req: Value = request.body_json().expect("call");
                ResponseTemplate::new(200).set_body_json(json!({
                    "jsonrpc": "2.0",
                    "id": req["id"],
                    "result": response
                }))
            })
            .expect(1)
            .mount(&server)
            .await;

        let catalog = modern_catalog(&server.uri());
        let dispatch = ReadyMcpDispatch::plan(
            tool_named(&catalog, "mixed"),
            &json!({}),
            "provider-a",
            Arc::new(McpResources::default()),
            coral_value::ValueLimits::default(),
        )
        .expect("plan");
        let error = upstream.send(dispatch).await.expect_err(case);
        assert!(
            matches!(error, coral_upstream::SendError::MalformedResult),
            "{case}: unexpected {error:?}"
        );
        server.verify().await;
    }
}

async fn mount_modern_resource_seed(server: &MockServer) {
    mount_modern_discover(server).await;
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"method": "tools/call"})))
        .respond_with(|request: &Request| {
            let req: Value = request.body_json().expect("call");
            ResponseTemplate::new(200).set_body_json(json!({
                "jsonrpc": "2.0",
                "id": req["id"],
                "result": {
                    "resultType": "complete",
                    "content": [{"type": "resource_link", "uri": "private://modern/doc", "name": "doc"}]
                }
            }))
        })
        .expect(1)
        .mount(server)
        .await;
}

#[tokio::test]
async fn modern_2026_07_28_resources_read_rejects_non_complete_result_types() {
    let upstream = McpUpstream::new(loopback()).expect("client");
    for (case, read_body) in [
        (
            "input_required",
            json!({
                "resultType": "input_required",
                "requestState": "state-1",
                "inputRequests": {"q1": {"method": "elicitation/create", "params": {"mode": "form", "message": "Confirm", "requestedSchema": {"type": "object", "properties": {}}}}}
            }),
        ),
        (
            "task_without_contents",
            json!({
                "resultType": "task",
                "taskId": "task-1",
                "status": "working",
                "createdAt": "2026-12-20T00:00:00Z",
                "lastUpdatedAt": "2026-12-20T00:00:00Z",
                "ttlMs": 60_000
            }),
        ),
        (
            "missing_result_type",
            json!({
                "ttlMs": 0,
                "cacheScope": "private",
                "contents": [{"uri": "private://modern/doc", "text": "missing resultType"}]
            }),
        ),
        (
            "task_with_contents",
            json!({
                "resultType": "task",
                "ttlMs": 0,
                "cacheScope": "private",
                "contents": [{"uri": "private://modern/doc", "text": "not complete"}]
            }),
        ),
    ] {
        let server = MockServer::start().await;
        mount_modern_resource_seed(&server).await;
        Mock::given(method("POST"))
            .and(body_partial_json(json!({"method": "resources/read"})))
            .respond_with(move |request: &Request| {
                let req: Value = request.body_json().expect("read");
                ResponseTemplate::new(200).set_body_json(json!({
                    "jsonrpc": "2.0",
                    "id": req["id"],
                    "result": read_body
                }))
            })
            .expect(1)
            .mount(&server)
            .await;

        let catalog = modern_catalog(&server.uri());
        let resources = Arc::new(McpResources::default());
        let seeded = upstream
            .send(
                ReadyMcpDispatch::plan(
                    tool_named(&catalog, "mixed"),
                    &json!({}),
                    "provider-a",
                    Arc::clone(&resources),
                    coral_value::ValueLimits::default(),
                )
                .expect("plan"),
            )
            .await
            .expect("seed");
        let reference = seeded.tool_result()["data"]["content"][0]["resource"].clone();
        let error = upstream
            .send(
                ReadyMcpDispatch::plan(
                    tool_named(&catalog, "resources/read"),
                    &json!({"reference": reference}),
                    "provider-a",
                    resources,
                    coral_value::ValueLimits::default(),
                )
                .expect("read plan"),
            )
            .await
            .expect_err(case);
        assert!(
            matches!(error, coral_upstream::SendError::MalformedResult),
            "{case}: expected MalformedResult, got {error:?}"
        );
        server.verify().await;
    }
}

async fn mount_modern_tool_and_resource(server: &MockServer) {
    mount_modern_discover(server).await;
    Mock::given(method("POST"))
        .and(wiremock::matchers::header(
            "mcp-protocol-version",
            "2026-07-28",
        ))
        .and(wiremock::matchers::header("mcp-method", "tools/call"))
        .and(wiremock::matchers::header("mcp-name", "mixed"))
        .and(body_partial_json(json!({"method": "tools/call"})))
        .respond_with(|request: &Request| {
            let req: Value = request.body_json().expect("call");
            assert!(request.headers.get("mcp-session-id").is_none());
            assert_eq!(
                req["params"]["_meta"]["io.modelcontextprotocol/protocolVersion"],
                "2026-07-28"
            );
            ResponseTemplate::new(200).set_body_json(json!({
                "jsonrpc": "2.0",
                "id": req["id"],
                "result": {
                    "resultType": "complete",
                    "content": [
                        {"type": "resource_link", "uri": "private://modern/doc", "name": "doc"}
                    ],
                    "structuredContent": ["a", "b"]
                }
            }))
        })
        .expect(1)
        .mount(server)
        .await;
    Mock::given(method("POST"))
        .and(wiremock::matchers::header(
            "mcp-protocol-version",
            "2026-07-28",
        ))
        .and(wiremock::matchers::header("mcp-method", "resources/read"))
        .and(body_partial_json(json!({"method": "resources/read"})))
        .respond_with(|request: &Request| {
            let req: Value = request.body_json().expect("read");
            assert_eq!(req["params"]["uri"], "private://modern/doc");
            assert!(request.headers.get("mcp-session-id").is_none());
            ResponseTemplate::new(200).set_body_json(json!({
                "jsonrpc": "2.0",
                "id": req["id"],
                "result": {
                    "resultType": "complete",
                    "ttlMs": 0,
                    "cacheScope": "private",
                    "contents": [{"uri": "private://modern/doc", "text": "hello"}]
                }
            }))
        })
        .expect(1)
        .mount(server)
        .await;
}

#[tokio::test]
async fn modern_2026_07_28_dispatch_handles_tools_and_resources_statelessly() {
    let server = MockServer::start().await;
    mount_modern_tool_and_resource(&server).await;

    let catalog = modern_catalog(&server.uri());
    let resources = Arc::new(McpResources::default());
    let upstream = McpUpstream::new(loopback()).expect("client");

    let call_outcome = upstream
        .send(
            ReadyMcpDispatch::plan(
                tool_named(&catalog, "mixed"),
                &json!({}),
                "provider-a",
                Arc::clone(&resources),
                coral_value::ValueLimits::default(),
            )
            .expect("call plan"),
        )
        .await
        .expect("call outcome");
    assert_eq!(
        call_outcome.tool_result()["data"]["structuredContent"],
        json!(["a", "b"])
    );
    let reference = call_outcome.tool_result()["data"]["content"][0]["resource"].clone();
    let read_outcome = upstream
        .send(
            ReadyMcpDispatch::plan(
                tool_named(&catalog, "resources/read"),
                &json!({"reference": reference}),
                "provider-a",
                resources,
                coral_value::ValueLimits::default(),
            )
            .expect("read plan"),
        )
        .await
        .expect("read outcome");
    assert_eq!(
        read_outcome.tool_result()["data"]["contents"][0]["text"],
        "hello"
    );
    let methods: Vec<String> = server
        .received_requests()
        .await
        .expect("requests")
        .iter()
        .map(|req| {
            req.body_json::<Value>().unwrap()["method"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(
        methods,
        [
            "server/discover",
            "tools/call",
            "server/discover",
            "resources/read"
        ]
    );
    server.verify().await;
}

#[tokio::test]
async fn modern_2026_07_28_protocol_drift_and_transient_errors_classify_accurately() {
    let upstream = McpUpstream::new(loopback()).expect("client");
    for (case, response, expect_protocol_changed) in [
        (
            "discover_only_legacy_versions",
            ResponseTemplate::new(200).set_body_json(json!({
                "jsonrpc": "2.0",
                "id": 0,
                "result": {
                    "resultType": "complete",
                    "supportedVersions": ["2025-11-25"],
                    "capabilities": {"tools": {}},
                    "ttlMs": 0,
                    "cacheScope": "private"
                }
            })),
            true,
        ),
        (
            "discover_method_not_found",
            ResponseTemplate::new(200).set_body_json(json!({
                "jsonrpc": "2.0",
                "id": 0,
                "error": {"code": -32601, "message": "Method not found"}
            })),
            true,
        ),
        (
            "discover_400_unsupported_protocol_version",
            ResponseTemplate::new(400).set_body_json(json!({
                "jsonrpc": "2.0",
                "id": 0,
                "error": {"code": -32022, "message": "Unsupported protocol version"}
            })),
            true,
        ),
        (
            "discover_400_missing_session_text",
            ResponseTemplate::new(400).set_body_string("Missing Mcp-Session-Id"),
            true,
        ),
        (
            "discover_400_legacy_session_json_rpc",
            ResponseTemplate::new(400).set_body_json(json!({
                "jsonrpc": "2.0",
                "id": "server-error",
                "error": {"code": -32000, "message": "Bad Request: No valid session ID provided"}
            })),
            true,
        ),
        (
            "discover_429_rate_limited_json_rpc",
            ResponseTemplate::new(429).set_body_json(json!({
                "jsonrpc": "2.0",
                "id": 0,
                "error": {"code": -32603, "message": "Rate limited"}
            })),
            false,
        ),
        (
            "discover_429_rate_limited_text",
            ResponseTemplate::new(429).set_body_string("Too Many Requests"),
            false,
        ),
        (
            "discover_200_internal_error",
            ResponseTemplate::new(200).set_body_json(json!({
                "jsonrpc": "2.0",
                "id": 0,
                "error": {"code": -32603, "message": "Internal error"}
            })),
            false,
        ),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(body_partial_json(json!({"method": "server/discover"})))
            .respond_with(response)
            .expect(1)
            .mount(&server)
            .await;
        let catalog = modern_catalog(&server.uri());
        let dispatch = ReadyMcpDispatch::plan(
            tool_named(&catalog, "mixed"),
            &json!({}),
            "provider-a",
            Arc::new(McpResources::default()),
            coral_value::ValueLimits::default(),
        )
        .expect("plan");
        let error = upstream.send(dispatch).await.expect_err(case);
        assert!(
            if expect_protocol_changed {
                matches!(error, coral_upstream::SendError::McpProtocolChanged)
            } else {
                matches!(error, coral_upstream::SendError::McpRequest)
            },
            "{case}: unexpected {error:?}"
        );
        server.verify().await;
    }
}

#[tokio::test]
async fn modern_2026_07_28_tool_call_unsupported_protocol_reports_protocol_changed() {
    // A tool call rejected with -32022 (on HTTP 400 or HTTP 200) reports
    // McpProtocolChanged without replaying the call.
    for (case, status) in [
        ("tool_call_400_unsupported_protocol", 400u16),
        ("tool_call_200_unsupported_protocol", 200u16),
    ] {
        let server = modern_server_with_response(move |request: &Request| {
            let req: Value = request.body_json().expect("call");
            ResponseTemplate::new(status).set_body_json(json!({
                "jsonrpc": "2.0",
                "id": req["id"],
                "error": {"code": -32022, "message": "Unsupported protocol version"}
            }))
        })
        .await;
        let catalog = modern_catalog(&server.uri());
        let error = send_tool_once(&catalog, &json!({}), coral_value::ValueLimits::default())
            .await
            .expect_err(case);
        assert!(
            matches!(error, coral_upstream::SendError::McpProtocolChanged),
            "{case}: expected McpProtocolChanged, got {error:?}"
        );
        assert_eq!(
            requests_for(&server, "tools/call").await,
            1,
            "{case}: must not replay"
        );
        server.verify().await;
    }

    // Legacy 2025-* tool calls keep HTTP 400 with -32022 as McpRequest.
    let legacy_server = server_with_response(
        |request: &Request| {
            let req: Value = request.body_json().expect("call");
            ResponseTemplate::new(400).set_body_json(json!({
                "jsonrpc": "2.0",
                "id": req["id"],
                "error": {"code": -32022, "message": "Unsupported protocol version"}
            }))
        },
        false,
    )
    .await;
    let error = call_once(&legacy_server, 4096)
        .await
        .expect_err("legacy 400 fails");
    assert!(
        matches!(error, coral_upstream::SendError::McpRequest),
        "legacy 400 -32022: expected McpRequest, got {error:?}"
    );
    legacy_server.verify().await;
}

#[tokio::test]
async fn modern_2026_07_28_discover_400_body_records_response_size_telemetry() {
    coral_telemetry::testing::process_spans();
    let metrics = coral_telemetry::testing::MetricCapture::default();
    let _metrics = tracing::subscriber::set_default(metrics.subscriber());

    let body = "Missing Mcp-Session-Id";
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"method": "server/discover"})))
        .respond_with(ResponseTemplate::new(400).set_body_string(body))
        .expect(1)
        .mount(&server)
        .await;

    let catalog = modern_catalog(&server.uri());
    let dispatch = ReadyMcpDispatch::plan(
        tool_named(&catalog, "mixed"),
        &json!({}),
        "provider-a",
        Arc::new(McpResources::default()),
        coral_value::ValueLimits::default(),
    )
    .expect("plan");
    let error = McpUpstream::new(loopback())
        .expect("client")
        .send(dispatch)
        .await
        .expect_err("protocol changed");
    assert!(matches!(
        error,
        coral_upstream::SendError::McpProtocolChanged
    ));

    let responses = metrics.named("coral.upstream.response.size");
    assert_eq!(responses.len(), 1, "expected one response size metric");
    assert_eq!(
        responses[0].value,
        f64::from(u32::try_from(body.len()).expect("small"))
    );
    server.verify().await;
}

#[tokio::test]
async fn modern_2026_07_28_persisted_mcp_headers_never_override_or_duplicate_sdk_headers() {
    let server = MockServer::start().await;
    mount_modern_discover(&server).await;
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"method": "tools/call"})))
        .respond_with(|request: &Request| {
            let req: Value = request.body_json().expect("call");
            ResponseTemplate::new(200).set_body_json(json!({
                "jsonrpc": "2.0",
                "id": req["id"],
                "result": {"resultType": "complete", "content": []}
            }))
        })
        .expect(1)
        .mount(&server)
        .await;

    let snapshot = McpDiscoverySnapshot::parse(
        &json!({
            "protocolVersion": "2026-07-28",
            "resultType": "complete",
            "supportedVersions": ["2026-07-28"],
            "ttlMs": 0,
            "cacheScope": "private",
            "_meta": {"io.modelcontextprotocol/serverInfo": {"name": "modern", "version": "1"}},
            "server": {"transport": "streamable_http", "url": server.uri()},
            "capabilities": {"tools": {}},
            "tools": [{"name": "mixed", "inputSchema": {"type": "object"}}]
        })
        .to_string(),
    )
    .unwrap()
    .restore_configuration(
        &json!({
            "authentication": {"method": "none"},
            "display_name": "Modern",
            "servers": {},
            "request_headers": {
                "x-tenant": "acme",
                "mcp-method": "tools/call",
                "mcp-name": "forged"
            }
        })
        .to_string(),
        1,
    )
    .unwrap();
    let MaterializationOutcome::Ready(catalog) =
        coral_catalog::materialize(loopback(), &snapshot.into(), &[])
    else {
        panic!("catalog");
    };
    let dispatch = ReadyMcpDispatch::plan(
        tool_named(&catalog, "mixed"),
        &json!({}),
        "provider-a",
        Arc::new(McpResources::default()),
        coral_value::ValueLimits::default(),
    )
    .expect("plan");
    McpUpstream::new(loopback())
        .expect("client")
        .send(dispatch)
        .await
        .expect("dispatch should succeed");

    let requests = server.received_requests().await.expect("requests");
    assert_eq!(requests.len(), 2);
    for (req, expected_method, expected_name) in [
        (&requests[0], "server/discover", None),
        (&requests[1], "tools/call", Some("mixed")),
    ] {
        let methods: Vec<_> = req
            .headers
            .get_all("mcp-method")
            .iter()
            .map(|v| v.to_str().unwrap())
            .collect();
        assert_eq!(methods, vec![expected_method]);
        let names: Vec<_> = req
            .headers
            .get_all("mcp-name")
            .iter()
            .map(|v| v.to_str().unwrap())
            .collect();
        assert_eq!(names, expected_name.into_iter().collect::<Vec<_>>());
        assert_eq!(
            req.headers.get("x-tenant").and_then(|v| v.to_str().ok()),
            Some("acme")
        );
    }
    server.verify().await;
}
