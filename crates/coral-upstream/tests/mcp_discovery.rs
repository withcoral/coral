//! Bounded MCP discovery for Provider Setup through the upstream Adapter's public seam.
#![allow(
    unused_crate_dependencies,
    reason = "integration targets inherit library dependencies"
)]
#![expect(clippy::indexing_slicing, reason = "assert known fixture JSON members")]

use coral_catalog::AuthenticationConfiguration;
use coral_catalog::{MaterializationOutcome, ProviderCredentialContract, ProviderSetupInput};
use coral_credentials::Secret;
use coral_outbound::DestinationPolicy;
use coral_upstream::{
    McpDiscoveryError, McpResources, McpUpstream, ReadyMcpDispatch, discover_mcp,
};
use serde_json::{Value, json};
use wiremock::matchers::{body_partial_json, header, method};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

const TOKEN: &str = "setup-bearer-canary";

fn loopback() -> DestinationPolicy {
    DestinationPolicy::default().with_loopback(coral_outbound::NetworkAccess::HttpAndHttps)
}

/// Discovery against a loopback fixture without service headers.
async fn discover_catalog(
    url: &str,
    token: Option<&str>,
    contract: &ProviderCredentialContract,
) -> Result<coral_catalog::McpDiscoverySnapshot, McpDiscoveryError> {
    let token = token.map(|token| Secret::new(token.into()).expect("fixture token"));
    discover_mcp(
        loopback(),
        url,
        token.as_ref(),
        contract,
        &std::collections::BTreeMap::new(),
    )
    .await
}

fn initialize_result() -> Value {
    json!({
        "protocolVersion": "2025-11-25",
        "capabilities": {"tools": {}},
        "serverInfo": {"name": "fixture", "title": "Fixture", "version": "1"}
    })
}

fn envelope(request: &Request, result: &Value) -> ResponseTemplate {
    let request: Value = request.body_json().expect("json-rpc request");
    ResponseTemplate::new(200).set_body_json(json!({
        "jsonrpc": "2.0", "id": request["id"], "result": result
    }))
}

fn method_not_found(request: &Request) -> ResponseTemplate {
    let request: Value = request.body_json().expect("json-rpc request");
    ResponseTemplate::new(200).set_body_json(json!({
        "jsonrpc": "2.0", "id": request["id"],
        "error": {"code": -32601, "message": "Method not found"}
    }))
}

async fn authenticated_server() -> MockServer {
    let server = MockServer::start().await;
    let bearer = format!("Bearer {TOKEN}");
    Mock::given(method("POST"))
        .and(header("authorization", bearer.as_str()))
        .and(body_partial_json(json!({"method": "initialize"})))
        .respond_with(|request: &Request| envelope(request, &initialize_result()))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(header("authorization", bearer.as_str()))
        .and(body_partial_json(
            json!({"method": "notifications/initialized"}),
        ))
        .respond_with(ResponseTemplate::new(202))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(header("authorization", bearer.as_str()))
        .and(body_partial_json(json!({"method": "tools/list"})))
        .respond_with(|request: &Request| {
            let body: Value = request.body_json().expect("tools/list");
            let result = if body["params"]["cursor"] == json!("page-2") {
                json!({"tools": [{"name": "second", "inputSchema": {"type": "object"}}]})
            } else {
                json!({
                    "tools": [{"name": "first", "inputSchema": {"type": "object"},
                               "annotations": {"readOnlyHint": true}}],
                    "nextCursor": "page-2"
                })
            };
            envelope(request, &result)
        })
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(header("authorization", bearer.as_str()))
        .and(body_partial_json(json!({"method": "server/discover"})))
        .respond_with(method_not_found)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(401).insert_header(
                "www-authenticate",
                r#"Bearer realm="OAuth", resource_metadata="https://fixture.example/.well-known/oauth-protected-resource/mcp", scope="read write", error="invalid_token""#,
            ),
        )
        .mount(&server)
        .await;
    server
}

#[tokio::test]
async fn authenticated_discovery_pins_every_page_and_stamps_the_supplied_contract() {
    let server = authenticated_server().await;
    let url = format!("{}/mcp", server.uri());
    let snapshot = discover_catalog(
        &url,
        Some(TOKEN),
        &AuthenticationConfiguration::Bearer.into(),
    )
    .await
    .expect("authenticated discovery");
    let snapshot: Value = serde_json::from_str(snapshot.as_str()).unwrap();
    assert_eq!(snapshot["protocolVersion"], "2025-11-25");
    assert_eq!(snapshot["server"]["url"], url);
    assert_eq!(snapshot["server"]["transport"], "streamable_http");
    assert_eq!(
        snapshot["credentialContract"],
        json!({"authentication": {"method": "bearer"}, "base_urls": []})
    );
    let names: Vec<&str> = snapshot["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["first", "second"]);
    assert_eq!(snapshot["tools"][0]["annotations"]["readOnlyHint"], true);
    assert!(!snapshot.to_string().contains(TOKEN));
    let methods: Vec<String> = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .map(|request| {
            request.body_json::<Value>().unwrap()["method"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert!(!methods.iter().any(|m| m == "tools/call"));
    assert_eq!(methods.iter().filter(|m| *m == "tools/list").count(), 2);
}

async fn mount_modern_version_server(server: &MockServer) {
    Mock::given(method("POST"))
        .and(header("mcp-protocol-version", "2026-07-28"))
        .and(header("mcp-method", "server/discover"))
        .and(body_partial_json(json!({"method": "server/discover"})))
        .respond_with(|request: &Request| {
            envelope(
                request,
                &json!({
                    "resultType": "complete",
                    "supportedVersions": ["2026-07-28"],
                    "capabilities": {"tools": {}},
                    "ttlMs": 0,
                    "cacheScope": "private",
                    "_meta": {
                        "io.modelcontextprotocol/serverInfo": {"name": "fixture", "version": "1"}
                    }
                }),
            )
        })
        .mount(server)
        .await;
    Mock::given(method("POST"))
        .and(header("mcp-protocol-version", "2026-07-28"))
        .and(header("mcp-method", "tools/list"))
        .and(body_partial_json(json!({"method": "tools/list"})))
        .respond_with(|request: &Request| {
            envelope(
                request,
                &json!({
                    "tools": [{"name": "query", "inputSchema": {"type": "object"}}],
                    "ttlMs": 0,
                    "cacheScope": "private"
                }),
            )
        })
        .mount(server)
        .await;
    Mock::given(method("POST"))
        .and(header("mcp-protocol-version", "2026-07-28"))
        .and(header("mcp-method", "tools/call"))
        .and(header("mcp-name", "query"))
        .and(body_partial_json(json!({"method": "tools/call"})))
        .respond_with(|request: &Request| {
            envelope(
                request,
                &json!({"resultType": "complete", "content": [{"type": "text", "text": "42"}]}),
            )
        })
        .expect(1)
        .mount(server)
        .await;
}

async fn mount_legacy_version_server(server: &MockServer, version: &'static str) {
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"method": "initialize"})))
        .respond_with(move |request: &Request| {
            envelope(
                request,
                &json!({
                    "protocolVersion": version,
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "fixture", "version": "1"}
                }),
            )
        })
        .mount(server)
        .await;
    Mock::given(method("POST"))
        .and(body_partial_json(
            json!({"method": "notifications/initialized"}),
        ))
        .respond_with(ResponseTemplate::new(202))
        .mount(server)
        .await;
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"method": "tools/list"})))
        .respond_with(|request: &Request| {
            envelope(
                request,
                &json!({"tools": [{"name": "query", "inputSchema": {"type": "object"}}]}),
            )
        })
        .mount(server)
        .await;
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"method": "tools/call"})))
        .respond_with(|request: &Request| {
            envelope(
                request,
                &json!({"content": [{"type": "text", "text": "42"}]}),
            )
        })
        .expect(1)
        .mount(server)
        .await;
}

/// Every protocol version that Coral speaks reaches a Tool call. A server
/// names one version and answers it to every client, as Metabase answers
/// 2025-03-26, so Coral must discover, materialize and call at that version.
#[tokio::test]
async fn a_server_at_each_supported_protocol_version_is_discovered_materialized_and_called() {
    for version in ["2025-03-26", "2025-06-18", "2025-11-25", "2026-07-28"] {
        let server = MockServer::start().await;
        if version == "2026-07-28" {
            mount_modern_version_server(&server).await;
        } else {
            mount_legacy_version_server(&server, version).await;
        }

        let snapshot = discover_catalog(
            &format!("{}/mcp", server.uri()),
            None,
            &ProviderCredentialContract::NONE,
        )
        .await
        .unwrap_or_else(|error| panic!("discovery at {version}: {error:?}"));
        let prepared = match coral_catalog::materialize(
            loopback(),
            &ProviderSetupInput::from(snapshot),
            &[],
        ) {
            MaterializationOutcome::Ready(prepared) => prepared,
            MaterializationOutcome::Rejected(diagnostic) => {
                panic!("materialization at {version}: {}", diagnostic.code())
            }
        };
        let dispatch = ReadyMcpDispatch::plan(
            &prepared.tools()[0],
            &json!({}),
            "provider-a",
            std::sync::Arc::new(McpResources::default()),
            coral_value::ValueLimits::new(8 << 20, 16 << 20, 16 << 20, 64 << 20).expect("limits"),
        )
        .expect("plan");
        let outcome = McpUpstream::new(loopback())
            .expect("client")
            .send(dispatch)
            .await
            .unwrap_or_else(|error| panic!("call at {version}: {error:?}"));
        assert_eq!(
            outcome.tool_result()["data"]["content"][0]["text"],
            "42",
            "{version}"
        );
        server.verify().await;
    }
}

fn sse_envelope(request: &Request, result: &Value) -> ResponseTemplate {
    let request: Value = request.body_json().expect("json-rpc request");
    ResponseTemplate::new(200).set_body_raw(
        format!(
            "event: message\ndata: {}\n\n",
            json!({"jsonrpc": "2.0", "id": request["id"], "result": result})
        ),
        "text/event-stream",
    )
}

#[tokio::test]
async fn authenticated_sse_discovery_materializes_large_catalog_without_truncation() {
    let server = authenticated_server().await;
    let bearer = format!("Bearer {TOKEN}");
    Mock::given(method("POST"))
        .and(header("authorization", bearer.as_str()))
        .and(body_partial_json(json!({"method": "initialize"})))
        .respond_with(|request: &Request| sse_envelope(request, &initialize_result()))
        .with_priority(1)
        .mount(&server)
        .await;
    // Above both the former cap and a plausible replacement cap: only the byte
    // budget, not the number of Tools, bounds this small valid catalog.
    let tools: Vec<Value> = (0..1025)
        .map(|i| json!({"name": format!("operation_{i}"), "inputSchema": {"type": "object"}}))
        .collect();
    let result = json!({"tools": tools});
    Mock::given(method("POST"))
        .and(header("authorization", bearer.as_str()))
        .and(body_partial_json(json!({"method": "tools/list"})))
        .respond_with(move |request: &Request| sse_envelope(request, &result))
        .with_priority(1)
        .mount(&server)
        .await;
    let snapshot = discover_catalog(
        &format!("{}/mcp", server.uri()),
        Some(TOKEN),
        &AuthenticationConfiguration::Bearer.into(),
    )
    .await
    .expect("a byte-bounded catalog has no Tool-count cap");
    let pinned: Value = serde_json::from_str(snapshot.as_str()).unwrap();
    assert_eq!(pinned["tools"].as_array().unwrap().len(), 1025);
    assert!(!snapshot.as_str().contains(TOKEN));
    let MaterializationOutcome::Ready(prepared) =
        coral_catalog::materialize(loopback(), &ProviderSetupInput::from(snapshot), &[])
    else {
        panic!("every discovered Tool must also reach the materialized catalog");
    };
    assert_eq!(prepared.tools().len(), 1025);
    for i in 0..1025 {
        assert!(
            prepared
                .tools()
                .iter()
                .any(|operation| { operation.key().as_str() == format!("operation_{i}") })
        );
    }
}

#[tokio::test]
async fn discovery_still_rejects_an_oversized_sse_response() {
    let server = authenticated_server().await;
    let result = json!({"tools": [{
        "name": "oversized", "inputSchema": {"type": "object"},
        "description": "x".repeat(coral_catalog::MCP_DISCOVERY_SNAPSHOT_MAX_BYTES)
    }]});
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"method": "tools/list"})))
        .respond_with(move |request: &Request| sse_envelope(request, &result))
        .with_priority(1)
        .mount(&server)
        .await;
    let error = discover_catalog(
        &format!("{}/mcp", server.uri()),
        Some(TOKEN),
        &AuthenticationConfiguration::Bearer.into(),
    )
    .await
    .expect_err("the response byte budget still applies");
    assert!(
        matches!(error, McpDiscoveryError::SnapshotTooLarge),
        "{error:?}"
    );
}

#[tokio::test]
async fn discovery_still_bounds_an_endless_sequence_of_distinct_pages() {
    let server = authenticated_server().await;
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"method": "tools/list"})))
        .respond_with(|request: &Request| {
            let body: Value = request.body_json().expect("tools/list");
            let page = body["params"]["cursor"]
                .as_str()
                .map_or(0, |cursor| cursor.parse::<u32>().unwrap());
            sse_envelope(request, &json!({
                "tools": [{"name": format!("operation_{page}"), "inputSchema": {"type": "object"}}],
                "nextCursor": (page + 1).to_string()
            }))
        })
        .with_priority(1)
        .mount(&server)
        .await;
    let error = discover_catalog(
        &format!("{}/mcp", server.uri()),
        Some(TOKEN),
        &AuthenticationConfiguration::Bearer.into(),
    )
    .await
    .expect_err("the pagination budget still applies");
    assert!(
        matches!(error, McpDiscoveryError::SnapshotTooLarge),
        "{error:?}"
    );
}

#[tokio::test]
async fn unauthenticated_discovery_returns_the_parsed_bearer_challenge() {
    let server = authenticated_server().await;
    let url = format!("{}/mcp", server.uri());
    let error = discover_catalog(&url, None, &ProviderCredentialContract::NONE)
        .await
        .expect_err("challenge");
    let McpDiscoveryError::Unauthorized(Some(challenge)) = error else {
        panic!("expected a typed Bearer challenge, got {error:?}");
    };
    assert_eq!(
        challenge.resource_metadata(),
        Some("https://fixture.example/.well-known/oauth-protected-resource/mcp")
    );
    assert_eq!(challenge.scopes(), ["read", "write"]);
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert!(requests[0].headers.get("authorization").is_none());
}

#[tokio::test]
async fn a_challenge_after_initialization_is_still_typed() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"method": "initialize"})))
        .respond_with(|request: &Request| envelope(request, &initialize_result()))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(body_partial_json(
            json!({"method": "notifications/initialized"}),
        ))
        .respond_with(ResponseTemplate::new(202))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"method": "tools/list"})))
        .respond_with(ResponseTemplate::new(403).insert_header(
            "www-authenticate",
            r#"Bearer error="insufficient_scope", scope="read write admin""#,
        ))
        .mount(&server)
        .await;
    let error = discover_catalog(
        &format!("{}/mcp", server.uri()),
        Some(TOKEN),
        &AuthenticationConfiguration::Bearer.into(),
    )
    .await
    .expect_err("scope challenge");
    let McpDiscoveryError::Unauthorized(Some(challenge)) = error else {
        panic!("expected a typed Bearer challenge, got {error:?}");
    };
    assert_eq!(challenge.resource_metadata(), None);
    assert_eq!(challenge.scopes(), ["read", "write", "admin"]);
}

#[tokio::test]
async fn an_unauthorized_answer_without_a_bearer_challenge_is_typed_as_unsupported() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(401).insert_header("www-authenticate", "Basic realm=\"x\""),
        )
        .mount(&server)
        .await;
    let error = discover_catalog(
        &format!("{}/mcp", server.uri()),
        None,
        &ProviderCredentialContract::NONE,
    )
    .await
    .expect_err("basic challenge");
    assert!(
        matches!(error, McpDiscoveryError::AuthenticationUnsupported),
        "{error:?}"
    );
}

#[tokio::test]
async fn credential_free_discovery_stamps_no_credential_and_sends_no_header() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"method": "initialize"})))
        .respond_with(|request: &Request| envelope(request, &initialize_result()))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(body_partial_json(
            json!({"method": "notifications/initialized"}),
        ))
        .respond_with(ResponseTemplate::new(202))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"method": "tools/list"})))
        .respond_with(|request: &Request| {
            envelope(
                request,
                &json!({"tools": [{"name": "only", "inputSchema": {"type": "object"}}]}),
            )
        })
        .mount(&server)
        .await;
    let snapshot = discover_catalog(
        &format!("{}/mcp", server.uri()),
        None,
        &ProviderCredentialContract::NONE,
    )
    .await
    .unwrap();
    let snapshot: Value = serde_json::from_str(snapshot.as_str()).unwrap();
    assert_eq!(
        snapshot["credentialContract"],
        json!({"authentication": {"method": "none"}, "base_urls": []})
    );
    assert_eq!(snapshot["tools"][0]["name"], "only");
    for request in server.received_requests().await.unwrap() {
        assert!(request.headers.get("authorization").is_none());
    }
}

#[tokio::test]
async fn discovery_sends_configured_service_headers_on_every_catalog_request() {
    let server = authenticated_server().await;
    let headers = std::collections::BTreeMap::from([("x-tenant".into(), "example".into())]);
    discover_mcp(
        loopback(),
        &format!("{}/mcp", server.uri()),
        Some(&Secret::new(TOKEN.into()).unwrap()),
        &AuthenticationConfiguration::Bearer.into(),
        &headers,
    )
    .await
    .unwrap();
    let requests = server.received_requests().await.unwrap();
    assert!(!requests.is_empty());
    for request in requests {
        assert_eq!(request.headers.get("x-tenant").unwrap(), "example");
    }
}

#[tokio::test]
async fn discovery_never_sends_attribution_headers() {
    let server = authenticated_server().await;
    let headers = std::collections::BTreeMap::from([
        ("x-tenant".into(), "example".into()),
        ("Coral-Run-Id".into(), "spoofed-run".into()),
        ("Coral-Invocation-Id".into(), "spoofed-invocation".into()),
    ]);
    discover_mcp(
        loopback(),
        &format!("{}/mcp", server.uri()),
        Some(&Secret::new(TOKEN.into()).unwrap()),
        &AuthenticationConfiguration::Bearer.into(),
        &headers,
    )
    .await
    .unwrap();
    let requests = server.received_requests().await.unwrap();
    assert!(!requests.is_empty());
    for request in requests {
        assert_eq!(request.headers.get("x-tenant").unwrap(), "example");
        assert!(!request.headers.contains_key("coral-run-id"));
        assert!(!request.headers.contains_key("coral-invocation-id"));
    }
}

#[tokio::test]
async fn discovery_uses_server_discover_for_2026_07_28_without_initialize() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(header("mcp-protocol-version", "2026-07-28"))
        .and(header("mcp-method", "server/discover"))
        .and(body_partial_json(json!({"method": "server/discover"})))
        .respond_with(|request: &Request| {
            envelope(
                request,
                &json!({
                    "resultType": "complete",
                    "supportedVersions": ["2025-11-25", "2026-07-28"],
                    "capabilities": {"tools": {}},
                    "ttlMs": 0,
                    "cacheScope": "private",
                    "_meta": {
                        "io.modelcontextprotocol/serverInfo": {
                            "name": "modern",
                            "title": "Modern MCP",
                            "version": "1.0.0"
                        }
                    }
                }),
            )
        })
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(header("mcp-protocol-version", "2026-07-28"))
        .and(header("mcp-method", "tools/list"))
        .and(body_partial_json(json!({"method": "tools/list"})))
        .respond_with(|request: &Request| {
            envelope(
                request,
                &json!({
                    "tools": [{"name": "lookup", "inputSchema": {"type": "object"}}],
                    "ttlMs": 0,
                    "cacheScope": "private"
                }),
            )
        })
        .expect(1)
        .mount(&server)
        .await;

    let url = format!("{}/mcp", server.uri());
    let snapshot = discover_catalog(&url, None, &ProviderCredentialContract::NONE)
        .await
        .expect("2026-07-28 discovery");
    assert_eq!(snapshot.server_name().as_deref(), Some("Modern MCP"));
    let pinned: Value = serde_json::from_str(snapshot.as_str()).unwrap();
    assert_eq!(pinned["protocolVersion"], "2026-07-28");
    assert_eq!(pinned["tools"][0]["name"], "lookup");
    let methods: Vec<String> = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .map(|request| {
            request.body_json::<Value>().unwrap()["method"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(methods, ["server/discover", "tools/list"]);
    server.verify().await;
}

#[tokio::test]
async fn legacy_discovery_falls_back_from_server_discover_rejections() {
    for rejection in [
        // Legacy JSON-RPC method-not-found on HTTP 200.
        ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 0,
            "error": {"code": -32601, "message": "Method not found"}
        })),
        // Legacy HTTP 400 with uncorrelated id (Python SDK middleware pattern).
        ResponseTemplate::new(400).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": "server-error",
            "error": {"code": -32000, "message": "Bad Request: No valid session ID provided"}
        })),
        // Legacy HTTP 400 plain-text rejection.
        ResponseTemplate::new(400).set_body_string("Missing Mcp-Session-Id"),
        // JSON-RPC -32600 with null id on HTTP 200.
        ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": null,
            "error": {"code": -32600, "message": "Invalid Request"}
        })),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(body_partial_json(json!({"method": "server/discover"})))
            .respond_with(rejection)
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(body_partial_json(json!({"method": "initialize"})))
            .respond_with(|request: &Request| envelope(request, &initialize_result()))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(body_partial_json(
                json!({"method": "notifications/initialized"}),
            ))
            .respond_with(ResponseTemplate::new(202))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(body_partial_json(json!({"method": "tools/list"})))
            .respond_with(|request: &Request| {
                envelope(
                    request,
                    &json!({"tools": [{"name": "legacy_tool", "inputSchema": {"type": "object"}}]}),
                )
            })
            .expect(1)
            .mount(&server)
            .await;

        let snapshot = discover_catalog(
            &format!("{}/mcp", server.uri()),
            None,
            &ProviderCredentialContract::NONE,
        )
        .await
        .expect("legacy fallback should succeed");
        let pinned: Value = serde_json::from_str(snapshot.as_str()).unwrap();
        assert_eq!(pinned["protocolVersion"], "2025-11-25");
        assert_eq!(pinned["tools"][0]["name"], "legacy_tool");
        server.verify().await;
    }
}

#[tokio::test]
async fn discovery_rejects_incompatible_2026_07_28_server_versions_without_falling_back() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"method": "server/discover"})))
        .respond_with(|request: &Request| {
            envelope(
                request,
                &json!({
                    "resultType": "complete",
                    "supportedVersions": ["2099-01-01"],
                    "capabilities": {"tools": {}},
                    "ttlMs": 0,
                    "cacheScope": "private"
                }),
            )
        })
        .expect(1)
        .mount(&server)
        .await;

    let error = discover_catalog(
        &format!("{}/mcp", server.uri()),
        None,
        &ProviderCredentialContract::NONE,
    )
    .await
    .expect_err("incompatible supportedVersions must fail");
    assert!(
        matches!(error, McpDiscoveryError::UnsupportedProtocol),
        "{error:?}"
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
    server.verify().await;
}

#[tokio::test]
async fn legacy_fallback_to_unsupported_protocol_version_reports_unsupported_protocol() {
    // Reject both pre-2025 versions and modern versions negotiated through
    // legacy `initialize` (which cannot succeed on `server/discover` dispatch).
    for version in ["2024-11-05", "2020-01-01", "2026-07-28"] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(body_partial_json(json!({"method": "server/discover"})))
            .respond_with(method_not_found)
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(body_partial_json(json!({"method": "initialize"})))
            .respond_with(move |request: &Request| {
                envelope(
                    request,
                    &json!({
                        "protocolVersion": version,
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "ancient", "version": "1"}
                    }),
                )
            })
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(body_partial_json(
                json!({"method": "notifications/initialized"}),
            ))
            .respond_with(ResponseTemplate::new(202))
            .mount(&server)
            .await;

        let error = discover_catalog(
            &format!("{}/mcp", server.uri()),
            None,
            &ProviderCredentialContract::NONE,
        )
        .await
        .expect_err("unsupported legacy version must fail");
        assert!(
            matches!(error, McpDiscoveryError::UnsupportedProtocol),
            "{version}: {error:?}"
        );
        server.verify().await;
    }
}

#[tokio::test]
async fn initial_403_on_server_discover_fails_in_one_request_without_fallback() {
    for (case, response, expected_scopes) in [
        (
            "403_with_bearer_challenge",
            ResponseTemplate::new(403).insert_header(
                "www-authenticate",
                r#"Bearer error="insufficient_scope", scope="read write""#,
            ),
            Some(vec!["read", "write"]),
        ),
        ("403_without_challenge", ResponseTemplate::new(403), None),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(body_partial_json(json!({"method": "server/discover"})))
            .respond_with(response)
            .expect(1)
            .mount(&server)
            .await;

        let error = discover_catalog(
            &format!("{}/mcp", server.uri()),
            Some(TOKEN),
            &AuthenticationConfiguration::Bearer.into(),
        )
        .await
        .expect_err(case);
        match (error, expected_scopes) {
            (McpDiscoveryError::Unauthorized(Some(challenge)), Some(scopes)) => {
                assert_eq!(challenge.scopes(), scopes, "{case}");
            }
            (McpDiscoveryError::Unauthorized(None), None) => {}
            (other, _) => panic!("{case}: unexpected {other:?}"),
        }
        assert_eq!(
            server.received_requests().await.unwrap().len(),
            1,
            "{case}: must not fall back to initialize"
        );
        server.verify().await;
    }
}

#[tokio::test]
async fn rate_limited_server_discover_fails_in_one_request_without_fallback() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"method": "server/discover"})))
        .respond_with(ResponseTemplate::new(429).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 0,
            "error": {"code": -32603, "message": "Rate limited"}
        })))
        .expect(1)
        .mount(&server)
        .await;

    let error = discover_catalog(
        &format!("{}/mcp", server.uri()),
        None,
        &ProviderCredentialContract::NONE,
    )
    .await
    .expect_err("429 must fail without falling back");
    assert!(
        matches!(error, McpDiscoveryError::Request),
        "expected Request, got {error:?}"
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
    server.verify().await;
}

#[tokio::test]
async fn discovery_never_duplicates_sdk_mcp_method_or_name_headers() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"method": "server/discover"})))
        .respond_with(|request: &Request| {
            envelope(
                request,
                &json!({
                    "resultType": "complete",
                    "supportedVersions": ["2026-07-28"],
                    "capabilities": {"tools": {}},
                    "ttlMs": 0,
                    "cacheScope": "private"
                }),
            )
        })
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"method": "tools/list"})))
        .respond_with(|request: &Request| {
            envelope(
                request,
                &json!({
                    "tools": [{"name": "query", "inputSchema": {"type": "object"}}],
                    "ttlMs": 0,
                    "cacheScope": "private"
                }),
            )
        })
        .expect(1)
        .mount(&server)
        .await;

    let mut headers = std::collections::BTreeMap::new();
    headers.insert("x-tenant".to_string(), "acme".to_string());
    headers.insert("mcp-method".to_string(), "tools/call".to_string());
    headers.insert("mcp-name".to_string(), "forged".to_string());

    let snapshot = coral_upstream::discover_mcp(
        DestinationPolicy::default().with_loopback(coral_outbound::NetworkAccess::HttpAndHttps),
        &format!("{}/mcp", server.uri()),
        None,
        &ProviderCredentialContract::NONE,
        &headers,
    )
    .await
    .expect("discovery should succeed with SDK headers intact");
    let pinned: Value = serde_json::from_str(snapshot.as_str()).unwrap();
    assert_eq!(pinned["protocolVersion"], "2026-07-28");

    for request in server.received_requests().await.unwrap() {
        let method_values: Vec<_> = request
            .headers
            .get_all("mcp-method")
            .iter()
            .map(|v| v.to_str().unwrap())
            .collect();
        assert_eq!(
            method_values.len(),
            1,
            "expected single mcp-method header, got {method_values:?}"
        );
        assert!(
            request.headers.get("mcp-name").is_none(),
            "persisted mcp-name must not leak onto discovery requests"
        );
        assert_eq!(
            request
                .headers
                .get("x-tenant")
                .and_then(|v| v.to_str().ok()),
            Some("acme")
        );
    }
}
