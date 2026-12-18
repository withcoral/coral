//! Current-catalog Update and borrowed runtime authorization through the Account interface.
use super::*;
use coral_db::UnixNanos;

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one current-catalog Update retains source metadata through application change, fresh consent, discovery and atomic replacement"
)]
async fn current_mcp_catalog_can_change_application_and_complete_fresh_discovery() {
    let upstream = OAuthMcp::start().await;
    let h = harness(None).await;
    let (actor, workspace) = workspace_owner(&h, "current-application-owner").await;
    let context = change_context(actor.clone(), 10, '1');
    let owner = workspace.id();
    let setup = h
        .accounts
        .prepare_remote_fixture(
            &context,
            owner,
            crate::tests::mcp_url(upstream.mcp_url()),
            None,
        )
        .await
        .unwrap();
    let started = h
        .accounts
        .start_setup_authorization(&context, owner, setup.id(), 1, client())
        .await
        .unwrap();
    let completed = h
        .accounts
        .complete_setup_code(
            &context,
            &state_of(&started.authorization.unwrap().authorization_url.unwrap()),
            CODE,
        )
        .await
        .unwrap();
    let provider = h
        .providers
        .publish_workspace_provider(
            &context,
            WorkspaceProviderPublicationRequest::new(
                crate::account_tests::authorization_request(),
                owner.clone(),
                setup.id().clone(),
                crate::ProviderNamespace::parse("application_update").unwrap(),
                CredentialRoute::Fixed,
            )
            .with_account_grant(completed.authentication.provisional_grant_id.unwrap()),
        )
        .await
        .unwrap()
        .skip_search()
        .published_provider()
        .unwrap()
        .clone();
    let before = h
        .accounts
        .get_account(&context, owner, provider.id(), &AccountScope::Shared)
        .await
        .unwrap();
    let update = h
        .providers
        .prepare_setup(
            &context,
            owner,
            ProviderSetupSource::Current,
            Some(provider.id()),
        )
        .await
        .unwrap();
    let review = h
        .providers
        .review_setup_configuration(&actor, owner, update.id())
        .await
        .unwrap();
    let application = SetupOAuthClient::new(
        "https://reef.example/callback".into(),
        Some("replacement-application".into()),
    )
    .unwrap();
    let confirmed = h
        .accounts
        .confirm_setup_configuration(
            &context,
            owner,
            update.id(),
            review.revision,
            review.confirmed.unwrap(),
            Some(application),
        )
        .await
        .expect("configuration remains inspectable after discarding the old snapshot");
    assert!(confirmed.errors.is_empty(), "{:?}", confirmed.errors);
    let inspected = h
        .providers
        .inspect_setup(&actor, owner, update.id(), UnixNanos::new(11))
        .await
        .unwrap();
    assert_eq!(
        inspected.setup.state(),
        ProviderSetupState::AwaitingAuthorization
    );
    let authorization = h
        .accounts
        .start_setup_authorization(
            &context,
            owner,
            update.id(),
            confirmed.revision,
            SetupOAuthClient::new(
                "https://reef.example/callback".into(),
                Some("replacement-application".into()),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let navigation = authorization
        .authorization
        .unwrap()
        .authorization_url
        .unwrap();
    assert_eq!(
        query(&navigation, "client_id").as_deref(),
        Some("replacement-application")
    );
    let completed = h
        .accounts
        .complete_setup_code(&context, &state_of(&navigation), CODE)
        .await
        .unwrap();
    assert!(completed.authentication.authorized);
    assert_eq!(
        h.providers
            .get_setup(&actor, owner, update.id())
            .await
            .unwrap()
            .state(),
        ProviderSetupState::Ready
    );
    assert_eq!(
        h.accounts
            .get_account(&context, owner, provider.id(), &AccountScope::Shared)
            .await
            .unwrap(),
        before
    );
    let result = h
        .providers
        .regenerate_provider(
            &context,
            &IfMatch::any(),
            crate::ProviderRegenerationRequest::new(
                crate::account_tests::authorization_request(),
                owner.clone(),
                provider.id().clone(),
                update.id().clone(),
                confirmed.revision,
            )
            .with_account_grant(completed.authentication.provisional_grant_id.unwrap())
            .with_incompatible_configuration_confirmation(),
        )
        .await
        .unwrap()
        .skip_search();
    assert_eq!(result.outcome(), ProviderPublicationOutcome::Succeeded);
    assert_eq!(
        h.accounts
            .oauth_client_status(&context, owner, provider.id())
            .await
            .unwrap()
            .policy
            .unwrap()
            .client_id,
        "replacement-application"
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one real OAuth discovery verifies renewal and unchanged connection metadata"
)]
async fn authenticated_update_renews_expired_borrowed_material_without_reconnecting() {
    let upstream = OAuthMcp::start().await;
    let h = harness(None).await;
    let (actor, workspace) = workspace_owner(&h, "borrow-renewal-owner").await;
    let context = change_context(actor.clone(), 10, '1');
    let owner = workspace.id();
    let setup = h
        .accounts
        .prepare_remote_fixture(
            &context,
            owner,
            crate::tests::mcp_url(upstream.mcp_url()),
            None,
        )
        .await
        .unwrap();
    let started = h
        .accounts
        .start_setup_authorization(&context, owner, setup.id(), 1, client())
        .await
        .unwrap();
    let completed = h
        .accounts
        .complete_setup_code(
            &context,
            &state_of(&started.authorization.unwrap().authorization_url.unwrap()),
            CODE,
        )
        .await
        .unwrap();
    let provider = h
        .providers
        .publish_workspace_provider(
            &context,
            WorkspaceProviderPublicationRequest::new(
                crate::account_tests::authorization_request(),
                owner.clone(),
                setup.id().clone(),
                crate::ProviderNamespace::parse("borrowed").unwrap(),
                CredentialRoute::Fixed,
            )
            .with_account_grant(completed.authentication.provisional_grant_id.unwrap()),
        )
        .await
        .unwrap()
        .skip_search()
        .published_provider()
        .unwrap()
        .clone();
    let before = h
        .accounts
        .get_account(&context, owner, provider.id(), &AccountScope::Shared)
        .await
        .unwrap();
    Mock::given(method("POST")).and(path("/token"))
        .and(wiremock::matchers::body_string_contains("grant_type=refresh_token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"access_token": ACCESS, "token_type":"Bearer", "expires_in":3600, "scope":"read write"})))
        .with_priority(1).expect(1).mount(&upstream.server).await;
    let later = change_context(actor.clone(), 2 * HOUR, '2');
    let update = h
        .providers
        .prepare_setup(
            &later,
            owner,
            crate::tests::mcp_url(upstream.mcp_url()),
            Some(provider.id()),
        )
        .await
        .unwrap();
    let review = h
        .providers
        .review_setup_configuration(&actor, owner, update.id())
        .await
        .unwrap();
    let review = h
        .providers
        .confirm_setup_configuration(
            &later,
            owner,
            update.id(),
            review.revision,
            review.confirmed.unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        review.errors,
        [] as [coral_catalog::ConfigurationFieldError; 0]
    );
    let ready = h
        .accounts
        .discover_setup_with_account(&later, owner, update.id(), review.revision)
        .await
        .unwrap();
    assert_eq!(ready.state(), ProviderSetupState::Ready);
    assert!(
        !h.providers
            .setup_authentication(&actor, owner, update.id(), UnixNanos::new(2 * HOUR + 1))
            .await
            .unwrap()
            .authorized
    );
    assert_eq!(
        h.accounts
            .get_account(&later, owner, provider.id(), &AccountScope::Shared)
            .await
            .unwrap(),
        before
    );
}

fn device_auth(upstream: &OAuthMcp) -> AuthenticationConfiguration {
    AuthenticationConfiguration::OAuthDeviceCode {
        device_authorization_url: format!("{}/device", upstream.server.uri()),
        token_url: format!("{}/token", upstream.server.uri()),
        scopes: vec!["read".into()],
        scope_format: coral_catalog::OAuthScopeFormat::Space,
        resource: None,
        issuer: None,
        client: None,
    }
}

async fn start_plain_mcp() -> MockServer {
    let plain = MockServer::start().await;
    for (rpc, result) in [
        (
            "initialize",
            json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"plain-mcp","version":"1"}}),
        ),
        (
            "tools/list",
            json!({"tools":[{"name":"ping","inputSchema":{"type":"object"}}]}),
        ),
    ] {
        Mock::given(method("POST"))
            .and(body_partial_json(json!({"method": rpc})))
            .respond_with(move |request: &Request| envelope(request, &result))
            .mount(&plain)
            .await;
    }
    Mock::given(method("POST"))
        .and(body_partial_json(
            json!({"method": "notifications/initialized"}),
        ))
        .respond_with(ResponseTemplate::new(202))
        .mount(&plain)
        .await;
    plain
}

async fn current_update_review(
    h: &Harness,
    context: &coral_workspace::ChangeContext,
    owner: &WorkspaceId,
    provider_id: &crate::ProviderId,
) -> (crate::ProviderSetup, crate::SetupConfigurationReview) {
    let update = h
        .providers
        .prepare_setup(
            context,
            owner,
            ProviderSetupSource::Current,
            Some(provider_id),
        )
        .await
        .unwrap();
    let review = h
        .providers
        .review_setup_configuration(context.actor(), owner, update.id())
        .await
        .unwrap();
    (update, review)
}

#[expect(
    clippy::too_many_arguments,
    reason = "test fixture helper configures one MCP publication across initial method, route and client"
)]
async fn publish_anonymous_mcp(
    h: &Harness,
    context: &coral_workspace::ChangeContext,
    owner: &WorkspaceId,
    url: String,
    namespace: &str,
    authentication: Option<AuthenticationConfiguration>,
    route: CredentialRoute,
    application: Option<SetupOAuthClient>,
) -> crate::Provider {
    let setup = h
        .providers
        .prepare_setup(context, owner, crate::tests::mcp_url(url), None)
        .await
        .unwrap();
    let review = h
        .providers
        .review_setup_configuration(context.actor(), owner, setup.id())
        .await
        .unwrap();
    let mut values = review.document.unwrap().suggested;
    if let Some(authentication) = authentication {
        values.authentication = Some(authentication);
    }
    let confirmed = h
        .accounts
        .confirm_setup_configuration(
            context,
            owner,
            setup.id(),
            review.revision,
            values,
            application,
        )
        .await
        .unwrap();
    assert!(confirmed.errors.is_empty(), "{:?}", confirmed.errors);
    h.providers
        .publish_workspace_provider(
            context,
            WorkspaceProviderPublicationRequest::new(
                crate::account_tests::authorization_request(),
                owner.clone(),
                setup.id().clone(),
                crate::ProviderNamespace::parse(namespace).unwrap(),
                route,
            ),
        )
        .await
        .unwrap()
        .skip_search()
        .published_provider()
        .unwrap()
        .clone()
}

#[expect(
    clippy::too_many_arguments,
    reason = "test helper mirrors regeneration request builders cleanly"
)]
async fn regenerate(
    h: &Harness,
    context: &coral_workspace::ChangeContext,
    owner: &WorkspaceId,
    provider_id: &crate::ProviderId,
    setup_id: &crate::ProviderSetupId,
    revision: i64,
    route: Option<CredentialRoute>,
    grant: Option<crate::account::ProviderAccountId>,
    allow_incompatible: bool,
) -> crate::ProviderRegenerationPublication {
    let mut request = crate::ProviderRegenerationRequest::new(
        crate::account_tests::authorization_request(),
        owner.clone(),
        provider_id.clone(),
        setup_id.clone(),
        revision,
    );
    if let Some(route) = route {
        request = request.with_account_setting(route);
    }
    if let Some(grant) = grant {
        request = request.with_account_grant(grant);
    }
    if allow_incompatible {
        request = request.with_incompatible_configuration_confirmation();
    }
    h.providers
        .regenerate_provider(context, &IfMatch::any(), request)
        .await
        .unwrap()
        .skip_search()
}

async fn full_anonymous_oauth_catalog() -> OAuthMcp {
    let upstream = public_oauth_catalog().await;
    upstream.knobs.dcr.store(true, Ordering::SeqCst);
    upstream.knobs.cimd.store(true, Ordering::SeqCst);
    upstream.knobs.device.store(true, Ordering::SeqCst);
    upstream
}

async fn assert_discovered_oauth(
    h: &Harness,
    actor: &coral_workspace::AuthenticatedUser,
    update: &crate::ProviderSetup,
    review: &crate::SetupConfigurationReview,
    upstream: &OAuthMcp,
    expected_methods: &[coral_catalog::AuthenticationKind],
    label: &str,
) {
    assert_eq!(review.authentication_methods, expected_methods, "{label}");
    assert_eq!(
        review.issuer.as_deref(),
        Some(upstream.server.uri().as_str()),
        "{label}"
    );
    assert_eq!(
        review.resource.as_deref(),
        Some(upstream.resource().as_str()),
        "{label}"
    );
    assert_eq!(
        review.device_authorization_url.as_deref(),
        Some(format!("{}/device", upstream.server.uri()).as_str()),
        "{label}"
    );
    assert!(
        h.accounts
            .setup_automatic_client_available(actor, update.owner(), update.id())
            .await
            .unwrap(),
        "{label}: automatic client bootstrap stays available"
    );
}

async fn replace_with_plain_mcp(
    h: &Harness,
    context: &coral_workspace::ChangeContext,
    owner: &WorkspaceId,
    provider_id: &crate::ProviderId,
) -> crate::ProviderRegenerationPublication {
    let plain = start_plain_mcp().await;
    let replace = h
        .providers
        .prepare_setup(
            context,
            owner,
            crate::tests::mcp_url(format!("{}/mcp", plain.uri())),
            Some(provider_id),
        )
        .await
        .unwrap();
    let review = h
        .providers
        .review_setup_configuration(context.actor(), owner, replace.id())
        .await
        .unwrap();
    let mut values = review.document.unwrap().suggested;
    values.authentication = Some(AuthenticationConfiguration::Bearer);
    let confirmed = h
        .providers
        .confirm_setup_configuration(context, owner, replace.id(), review.revision, values)
        .await
        .unwrap();
    assert!(confirmed.errors.is_empty(), "{:?}", confirmed.errors);
    regenerate(
        h,
        context,
        owner,
        provider_id,
        replace.id(),
        confirmed.revision,
        None,
        None,
        true,
    )
    .await
}

async fn publish_protected_bearer_mcp(
    h: &Harness,
    context: &coral_workspace::ChangeContext,
    owner: &WorkspaceId,
    url: String,
    namespace: &str,
) -> crate::Provider {
    let setup = h
        .providers
        .prepare_setup(context, owner, crate::tests::mcp_url(url), None)
        .await
        .unwrap();
    let review = h
        .providers
        .review_setup_configuration(context.actor(), owner, setup.id())
        .await
        .unwrap();
    let mut values = review.document.unwrap().suggested;
    values.authentication = Some(AuthenticationConfiguration::Bearer);
    let confirmed = h
        .providers
        .confirm_setup_configuration(context, owner, setup.id(), review.revision, values)
        .await
        .unwrap();
    assert!(confirmed.errors.is_empty(), "{:?}", confirmed.errors);
    let authorized = h
        .accounts
        .authorize_setup(
            context,
            owner,
            setup.id(),
            confirmed.revision,
            coral_credentials::CredentialValues::token(Secret::new(ACCESS.into()).unwrap()),
        )
        .await
        .unwrap();
    h.providers
        .publish_workspace_provider(
            context,
            WorkspaceProviderPublicationRequest::new(
                crate::account_tests::authorization_request(),
                owner.clone(),
                setup.id().clone(),
                crate::ProviderNamespace::parse(namespace).unwrap(),
                CredentialRoute::Fixed,
            )
            .with_account_grant(authorized.provisional_grant_id.unwrap()),
        )
        .await
        .unwrap()
        .skip_search()
        .published_provider()
        .unwrap()
        .clone()
}

async fn switch_current_to_device_code(
    h: &Harness,
    context: &coral_workspace::ChangeContext,
    owner: &WorkspaceId,
    provider_id: &crate::ProviderId,
    upstream: &OAuthMcp,
    expected_methods: &[coral_catalog::AuthenticationKind],
    label: &str,
) {
    let (device_update, device_review) =
        current_update_review(h, context, owner, provider_id).await;
    let mut device_values = device_review.confirmed.unwrap();
    device_values.authentication = Some(device_auth(upstream));
    let device_saved = h
        .accounts
        .confirm_setup_configuration(
            context,
            owner,
            device_update.id(),
            device_review.revision,
            device_values,
            Some(explicit("device-client")),
        )
        .await
        .unwrap();
    assert!(device_saved.errors.is_empty(), "{:?}", device_saved.errors);
    let device_regenerated = regenerate(
        h,
        context,
        owner,
        provider_id,
        device_update.id(),
        device_saved.revision,
        None,
        None,
        true,
    )
    .await;
    assert_eq!(
        device_regenerated.outcome(),
        ProviderPublicationOutcome::Succeeded
    );
    let (after_device, after_review) = current_update_review(h, context, owner, provider_id).await;
    assert_discovered_oauth(
        h,
        context.actor(),
        &after_device,
        &after_review,
        upstream,
        expected_methods,
        label,
    )
    .await;
}

async fn attempt_broken_openapi_replacement(
    h: &Harness,
    context: &coral_workspace::ChangeContext,
    owner: &WorkspaceId,
    provider_id: &crate::ProviderId,
) -> crate::ProviderRegenerationPublication {
    let broken = h
        .providers
        .prepare_setup(
            context,
            owner,
            ProviderSetupSource::OpenApiDocument(
                coral_catalog::OpenApiDocument::parse("not openapi").unwrap(),
            ),
            Some(provider_id),
        )
        .await
        .unwrap();
    let review = h
        .providers
        .review_setup_configuration(context.actor(), owner, broken.id())
        .await
        .unwrap();
    let confirmed = h
        .providers
        .confirm_setup_configuration(
            context,
            owner,
            broken.id(),
            review.revision,
            coral_catalog::ProviderConfiguration {
                display_name: "Broken".into(),
                request_headers: std::collections::BTreeMap::new(),
                authentication: Some(AuthenticationConfiguration::None),
                credential_fields: std::collections::BTreeMap::new(),
                servers: std::collections::BTreeMap::new(),
            },
        )
        .await
        .unwrap();
    regenerate(
        h,
        context,
        owner,
        provider_id,
        broken.id(),
        confirmed.revision,
        None,
        None,
        true,
    )
    .await
}

const ANONYMOUS_OAUTH_METHODS: [coral_catalog::AuthenticationKind; 4] = [
    coral_catalog::AuthenticationKind::None,
    coral_catalog::AuthenticationKind::Bearer,
    coral_catalog::AuthenticationKind::OAuthAuthorizationCode,
    coral_catalog::AuthenticationKind::OAuthDeviceCode,
];

fn anonymous_initial_cases() -> [(
    &'static str,
    Option<AuthenticationConfiguration>,
    CredentialRoute,
    Option<&'static str>,
); 3] {
    [
        (
            "oauth",
            None,
            CredentialRoute::Caller,
            Some("manual-google"),
        ),
        (
            "none",
            Some(AuthenticationConfiguration::None),
            CredentialRoute::None,
            None,
        ),
        (
            "bearer",
            Some(AuthenticationConfiguration::Bearer),
            CredentialRoute::Caller,
            None,
        ),
    ]
}

// Catches: Edit configuration (ProviderSetupSource::Current) on an anonymous-catalog
// MCP provider (such as Gmail MCP) reading NONE from the snapshot instead of the
// discovered OAuth capabilities, dropping OAuth from offered methods and rejecting
// confirmation of the provider's own OAuth configuration.
#[tokio::test]
async fn current_update_on_anonymous_mcp_catalog_preserves_discovered_oauth_capabilities() {
    for (case, initial_auth, route, initial_client) in anonymous_initial_cases() {
        let upstream = full_anonymous_oauth_catalog().await;
        let h = harness(Some("https://coral.example/oauth/client-metadata.json")).await;
        let (actor, workspace) =
            workspace_owner(&h, &format!("anonymous-current-{case}-owner")).await;
        let context = change_context(actor.clone(), 10, '1');
        let owner = workspace.id();
        let provider = publish_anonymous_mcp(
            &h,
            &context,
            owner,
            upstream.mcp_url(),
            "gmail_mcp",
            initial_auth,
            route,
            initial_client.map(explicit),
        )
        .await;

        let requests_before = upstream.server.received_requests().await.unwrap().len();
        let (update, review) = current_update_review(&h, &context, owner, provider.id()).await;
        assert_eq!(
            upstream.server.received_requests().await.unwrap().len(),
            requests_before,
            "{case}: Current preparation makes no network call"
        );
        assert!(!review.discovery_authorization_required, "{case}");
        assert_discovered_oauth(
            &h,
            &actor,
            &update,
            &review,
            &upstream,
            &ANONYMOUS_OAUTH_METHODS,
            case,
        )
        .await;

        // Confirm switching to (or editing) OAuth authorization code with automatic CIMD bootstrap.
        let mut oauth_values = review.document.clone().unwrap().suggested;
        oauth_values.display_name = format!("Gmail {case}");
        let saved = h
            .accounts
            .confirm_setup_configuration(
                &context,
                owner,
                update.id(),
                review.revision,
                oauth_values,
                Some(client()),
            )
            .await
            .unwrap();
        assert!(saved.errors.is_empty(), "{case}: {:?}", saved.errors);
        assert!(saved.configuration_confirmed && !saved.discovery_authorization_required);
        let auth = saved.confirmed.unwrap().authentication.unwrap();
        assert_eq!(
            auth.oauth_client().unwrap().bootstrap,
            OAuthClientBootstrap::ClientIdMetadataDocument,
            "{case}"
        );
        let regenerated = regenerate(
            &h,
            &context,
            owner,
            provider.id(),
            update.id(),
            saved.revision,
            Some(CredentialRoute::Caller),
            None,
            true,
        )
        .await;
        assert_eq!(regenerated.outcome(), ProviderPublicationOutcome::Succeeded);

        // Switch OAuthAuthorizationCode -> OAuthDeviceCode via Current and verify it stays reversible.
        switch_current_to_device_code(
            &h,
            &context,
            owner,
            provider.id(),
            &upstream,
            &ANONYMOUS_OAUTH_METHODS,
            case,
        )
        .await;
    }
}

// Catches: Ready anonymous-catalog MCP Setup confirmed without an explicit OAuth
// application (such as Program setup or Current switch from None to OAuth) losing
// DCR bootstrap endpoints when starting sign-in.
#[tokio::test]
async fn ready_anonymous_mcp_current_setup_bootstraps_dcr_on_sign_in() {
    let upstream = public_oauth_catalog().await;
    upstream.knobs.dcr.store(true, Ordering::SeqCst);
    let h = harness(None).await;
    let (actor, workspace) = workspace_owner(&h, "anonymous-ready-dcr-owner").await;
    let context = change_context(actor.clone(), 10, '1');
    let owner = workspace.id();
    let provider = publish_anonymous_mcp(
        &h,
        &context,
        owner,
        upstream.mcp_url(),
        "ready_dcr",
        Some(AuthenticationConfiguration::None),
        CredentialRoute::None,
        None,
    )
    .await;

    let (update, review) = current_update_review(&h, &context, owner, provider.id()).await;
    let confirmed = h
        .providers
        .confirm_setup_configuration(
            &context,
            owner,
            update.id(),
            review.revision,
            review.document.unwrap().suggested,
        )
        .await
        .unwrap();
    assert!(confirmed.errors.is_empty(), "{:?}", confirmed.errors);
    assert_eq!(
        h.providers
            .get_setup(&actor, owner, update.id())
            .await
            .unwrap()
            .state(),
        ProviderSetupState::Ready
    );

    let started = h
        .accounts
        .start_setup_authorization(&context, owner, update.id(), confirmed.revision, client())
        .await
        .expect("Ready MCP Setup uses preserved DCR endpoint for automatic sign-in");
    assert_eq!(
        started.authorization.unwrap().client_bootstrap,
        Some(OAuthClientBootstrap::DynamicClientRegistration)
    );
    assert_eq!(upstream.knobs.registrations.load(Ordering::SeqCst), 1);
}

// Catches: Protected-catalog MCP provider published with Bearer losing discovered
// OAuth + device + DCR capabilities when edited via ProviderSetupSource::Current.
#[tokio::test]
async fn current_update_on_bearer_protected_mcp_preserves_discovered_oauth_and_dcr() {
    use coral_catalog::AuthenticationKind;

    let upstream = OAuthMcp::start().await;
    upstream.knobs.dcr.store(true, Ordering::SeqCst);
    upstream.knobs.device.store(true, Ordering::SeqCst);
    let h = harness(None).await;
    let (actor, workspace) = workspace_owner(&h, "protected-bearer-current-owner").await;
    let context = change_context(actor.clone(), 10, '1');
    let owner = workspace.id();
    let provider =
        publish_protected_bearer_mcp(&h, &context, owner, upstream.mcp_url(), "protected_bearer")
            .await;

    let requests_before = upstream.server.received_requests().await.unwrap().len();
    let (update, review) = current_update_review(&h, &context, owner, provider.id()).await;
    assert_eq!(
        upstream.server.received_requests().await.unwrap().len(),
        requests_before,
        "Current preparation makes no network call"
    );
    assert_discovered_oauth(
        &h,
        &actor,
        &update,
        &review,
        &upstream,
        &[
            AuthenticationKind::Bearer,
            AuthenticationKind::OAuthAuthorizationCode,
            AuthenticationKind::OAuthDeviceCode,
        ],
        "protected bearer",
    )
    .await;

    // Switching Bearer -> automatic OAuthAuthorizationCode discards the Bearer snapshot
    // and drives DCR + consent + authenticated discovery cleanly.
    let confirmed = h
        .accounts
        .confirm_setup_configuration(
            &context,
            owner,
            update.id(),
            review.revision,
            review.document.unwrap().suggested,
            Some(client()),
        )
        .await
        .unwrap();
    assert!(confirmed.errors.is_empty(), "{:?}", confirmed.errors);
    assert_eq!(
        h.providers
            .get_setup(&actor, owner, update.id())
            .await
            .unwrap()
            .state(),
        ProviderSetupState::AwaitingAuthorization
    );
    let started = h
        .accounts
        .start_setup_authorization(&context, owner, update.id(), confirmed.revision, client())
        .await
        .unwrap();
    let completed = h
        .accounts
        .complete_setup_code(
            &context,
            &state_of(&started.authorization.unwrap().authorization_url.unwrap()),
            CODE,
        )
        .await
        .unwrap();
    assert!(completed.authentication.authorized);
    let regenerated = regenerate(
        &h,
        &context,
        owner,
        provider.id(),
        update.id(),
        confirmed.revision,
        None,
        completed.authentication.provisional_grant_id,
        true,
    )
    .await;
    assert_eq!(regenerated.outcome(), ProviderPublicationOutcome::Succeeded);
}

// Catches: Refreshing an MCP server whose tools did not change (reusing the active
// Generation) dropping newly advertised OAuth capabilities, or replacing an MCP
// server with one without OAuth leaking the previous server's OAuth metadata.
#[tokio::test]
async fn mcp_provenance_updates_on_unchanged_generation_and_clears_on_replacement() {
    use coral_catalog::AuthenticationKind;

    let upstream = public_oauth_catalog().await;
    upstream.knobs.dcr.store(false, Ordering::SeqCst);
    upstream.knobs.device.store(false, Ordering::SeqCst);
    let h = harness(None).await;
    let (actor, workspace) = workspace_owner(&h, "mcp-provenance-refresh-owner").await;
    let context = change_context(actor.clone(), 10, '1');
    let owner = workspace.id();
    let provider = publish_anonymous_mcp(
        &h,
        &context,
        owner,
        upstream.mcp_url(),
        "provenance_mcp",
        Some(AuthenticationConfiguration::Bearer),
        CredentialRoute::Caller,
        None,
    )
    .await;

    // Upstream adds DCR and device code while its tools and saved Bearer config stay unchanged.
    upstream.knobs.dcr.store(true, Ordering::SeqCst);
    upstream.knobs.device.store(true, Ordering::SeqCst);
    let refresh = h
        .providers
        .prepare_setup(
            &context,
            owner,
            crate::tests::mcp_url(upstream.mcp_url()),
            Some(provider.id()),
        )
        .await
        .unwrap();
    let refresh_review = h
        .providers
        .review_setup_configuration(&actor, owner, refresh.id())
        .await
        .unwrap();
    let confirmed = h
        .providers
        .confirm_setup_configuration(
            &context,
            owner,
            refresh.id(),
            refresh_review.revision,
            refresh_review.confirmed.unwrap(),
        )
        .await
        .unwrap();
    let regenerated = regenerate(
        &h,
        &context,
        owner,
        provider.id(),
        refresh.id(),
        confirmed.revision,
        None,
        None,
        false,
    )
    .await;
    assert_eq!(regenerated.outcome(), ProviderPublicationOutcome::Succeeded);
    let refreshed_provider = h
        .providers
        .inspect_provider(&actor, owner, provider.id())
        .await
        .unwrap();
    assert_ne!(
        refreshed_provider.etag(),
        provider.etag(),
        "a requirement-only provenance change advances the Provider etag"
    );
    let (after_refresh, after_refresh_review) =
        current_update_review(&h, &context, owner, provider.id()).await;
    assert_discovered_oauth(
        &h,
        &actor,
        &after_refresh,
        &after_refresh_review,
        &upstream,
        &ANONYMOUS_OAUTH_METHODS,
        "after unchanged-Generation refresh",
    )
    .await;

    // A failed replacement leaves the active Provider's stored requirement intact.
    let failed = attempt_broken_openapi_replacement(&h, &context, owner, provider.id()).await;
    assert_eq!(failed.outcome(), ProviderPublicationOutcome::Failed);
    let (_, after_failed_review) = current_update_review(&h, &context, owner, provider.id()).await;
    assert_eq!(
        after_failed_review.authentication_methods,
        ANONYMOUS_OAUTH_METHODS
    );

    // Replacing with an anonymous MCP server that publishes no OAuth metadata clears
    // the stored requirement so stale OAuth metadata is never offered.
    let replaced = replace_with_plain_mcp(&h, &context, owner, provider.id()).await;
    assert_eq!(replaced.outcome(), ProviderPublicationOutcome::Succeeded);
    let (_, after_replace_review) = current_update_review(&h, &context, owner, provider.id()).await;
    assert_eq!(
        after_replace_review.authentication_methods,
        [AuthenticationKind::None, AuthenticationKind::Bearer]
    );
    assert_eq!(after_replace_review.issuer, None);
    assert_eq!(after_replace_review.resource, None);
}

// Catches: Rolling-upgrade skew where an older Coral creates a Provider without
// setting `authorization_requirement` or replaces an OAuth MCP Provider with a
// plain MCP server without clearing the stale column.
#[tokio::test]
async fn rolling_upgrade_recovers_unstamped_and_discards_stale_mcp_authorization_requirement() {
    use coral_catalog::AuthenticationKind;

    let upstream = public_oauth_catalog().await;
    upstream.knobs.dcr.store(true, Ordering::SeqCst);
    upstream.knobs.device.store(true, Ordering::SeqCst);
    let h = harness(None).await;
    let (actor, workspace) = workspace_owner(&h, "rolling-upgrade-mcp-owner").await;
    let context = change_context(actor.clone(), 10, '1');
    let owner = workspace.id();
    let provider = publish_anonymous_mcp(
        &h,
        &context,
        owner,
        upstream.mcp_url(),
        "rolling_mcp",
        Some(AuthenticationConfiguration::Bearer),
        CredentialRoute::Caller,
        None,
    )
    .await;

    let mut tx = h.database.begin_read_snapshot().await.unwrap();
    let initial_rows: Vec<(String, Option<String>, Option<String>)> = tx
        .fetch_all_sql(
            &format!(
                "SELECT active_generation_id, authorization_requirement, \
                 authorization_requirement_generation_id \
                 FROM provider_records WHERE id = '{}'",
                provider.id()
            ),
            sea_query::Values(vec![]),
        )
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let [(old_generation_id, old_requirement, old_stamp)] = initial_rows.as_slice() else {
        panic!("expected one provider row, got {initial_rows:?}");
    };
    assert_eq!(old_stamp.as_deref(), Some(old_generation_id.as_str()));
    let old_requirement = old_requirement.clone().unwrap();

    // 1. Older Coral created the Provider without writing either new provenance column.
    h.fixture
        .execute_fixture_sql(&format!(
            "UPDATE provider_records \
             SET authorization_requirement = NULL, authorization_requirement_generation_id = NULL \
             WHERE id = '{}'",
            provider.id()
        ))
        .await
        .unwrap();
    let (unstamped_update, unstamped_review) =
        current_update_review(&h, &context, owner, provider.id()).await;
    assert_discovered_oauth(
        &h,
        &actor,
        &unstamped_update,
        &unstamped_review,
        &upstream,
        &[
            AuthenticationKind::None,
            AuthenticationKind::Bearer,
            AuthenticationKind::OAuthAuthorizationCode,
            AuthenticationKind::OAuthDeviceCode,
        ],
        "unstamped rolling-upgrade row",
    )
    .await;

    // 2. Older Coral replaced the OAuth MCP Provider with a plain MCP server,
    // advancing `active_generation_id` while leaving stale `authorization_requirement`
    // stamped with the previous Generation.
    let replaced = replace_with_plain_mcp(&h, &context, owner, provider.id()).await;
    assert_eq!(replaced.outcome(), ProviderPublicationOutcome::Succeeded);
    let escaped_req = old_requirement.replace('\'', "''");
    h.fixture
        .execute_fixture_sql(&format!(
            "UPDATE provider_records \
             SET authorization_requirement = '{escaped_req}', \
                 authorization_requirement_generation_id = '{old_generation_id}' \
             WHERE id = '{}'",
            provider.id()
        ))
        .await
        .unwrap();
    let (_, stale_review) = current_update_review(&h, &context, owner, provider.id()).await;
    assert_eq!(
        stale_review.authentication_methods,
        [AuthenticationKind::None, AuthenticationKind::Bearer],
        "stale Generation stamp discards prior server's OAuth metadata"
    );
    assert_eq!(stale_review.issuer, None);
    assert_eq!(stale_review.resource, None);
}

// Catches: A Provider with no stored Setup authorization requirement (such as an
// uploaded snapshot or legacy row) failing Edit configuration on an anonymous-catalog
// OAuth MCP server because the snapshot still carries NONE.
#[tokio::test]
async fn legacy_anonymous_mcp_provider_without_stored_requirement_recovers_oauth_from_generation() {
    use coral_catalog::AuthenticationKind;

    for (case, use_device) in [("authorization_code", false), ("device_code", true)] {
        let upstream = public_oauth_catalog().await;
        upstream.knobs.dcr.store(false, Ordering::SeqCst);
        upstream.knobs.device.store(true, Ordering::SeqCst);
        let h = harness(None).await;
        let (actor, workspace) = workspace_owner(&h, &format!("legacy-mcp-{case}-owner")).await;
        let context = change_context(actor.clone(), 10, '1');
        let owner = workspace.id();
        let provider = publish_anonymous_mcp(
            &h,
            &context,
            owner,
            upstream.mcp_url(),
            "legacy_mcp",
            use_device.then(|| device_auth(&upstream)),
            CredentialRoute::Caller,
            Some(explicit("legacy-client")),
        )
        .await;

        // Clear stored requirement on both the Provider and its Setup to exercise
        // the active-Generation contract fallback directly.
        h.fixture
            .execute_fixture_sql(&format!(
                "UPDATE provider_records \
                 SET authorization_requirement = NULL, authorization_requirement_generation_id = NULL \
                 WHERE id = '{id}'; \
                 UPDATE provider_setups SET authorization_requirement = NULL",
                id = provider.id()
            ))
            .await
            .unwrap();

        let (update, edit_review) = current_update_review(&h, &context, owner, provider.id()).await;
        let expected_method = if use_device {
            AuthenticationKind::OAuthDeviceCode
        } else {
            AuthenticationKind::OAuthAuthorizationCode
        };
        assert_eq!(
            edit_review.authentication_methods,
            [
                AuthenticationKind::None,
                AuthenticationKind::Bearer,
                expected_method,
            ],
            "{case}"
        );
        assert_eq!(
            edit_review.issuer.as_deref(),
            Some(upstream.server.uri().as_str()),
            "{case}"
        );
        assert_eq!(
            edit_review.resource.as_deref(),
            Some(upstream.resource().as_str()),
            "{case}"
        );
        let mut edited = edit_review.confirmed.unwrap();
        edited.display_name = format!("Legacy {case} edited");
        let saved = h
            .accounts
            .confirm_setup_configuration(
                &context,
                owner,
                update.id(),
                edit_review.revision,
                edited,
                Some(explicit("legacy-client")),
            )
            .await
            .unwrap();
        assert!(saved.errors.is_empty(), "{case}: {:?}", saved.errors);
        assert!(saved.configuration_confirmed, "{case}");
    }
}
