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

const ANONYMOUS_OAUTH_METHODS: [coral_catalog::AuthenticationKind; 4] = [
    coral_catalog::AuthenticationKind::None,
    coral_catalog::AuthenticationKind::Bearer,
    coral_catalog::AuthenticationKind::OAuthAuthorizationCode,
    coral_catalog::AuthenticationKind::OAuthDeviceCode,
];

struct UpdateFixture {
    h: Harness,
    ctx: coral_workspace::ChangeContext,
    owner: WorkspaceId,
}

impl UpdateFixture {
    async fn new(owner_name: &str, cimd: Option<&str>) -> Self {
        let h = harness(cimd).await;
        let (actor, workspace) = workspace_owner(&h, owner_name).await;
        Self {
            h,
            ctx: change_context(actor, 10, '1'),
            owner: workspace.id().clone(),
        }
    }

    async fn exec_sql(&self, sql: &str) {
        self.h.fixture.execute_fixture_sql(sql).await.unwrap();
    }

    async fn setup_state(&self, setup: &crate::ProviderSetupId) -> ProviderSetupState {
        self.h
            .providers
            .get_setup(self.ctx.actor(), &self.owner, setup)
            .await
            .unwrap()
            .state()
    }

    async fn prepare_review(
        &self,
        source: ProviderSetupSource,
        target: Option<&crate::ProviderId>,
    ) -> (crate::ProviderSetup, crate::SetupConfigurationReview) {
        let setup = self
            .h
            .providers
            .prepare_setup(&self.ctx, &self.owner, source, target)
            .await
            .unwrap();
        let review = self
            .h
            .providers
            .review_setup_configuration(self.ctx.actor(), &self.owner, setup.id())
            .await
            .unwrap();
        (setup, review)
    }

    async fn current_review(
        &self,
        provider: &crate::ProviderId,
    ) -> (crate::ProviderSetup, crate::SetupConfigurationReview) {
        self.prepare_review(ProviderSetupSource::Current, Some(provider))
            .await
    }

    async fn current_review_offline(
        &self,
        upstream: &OAuthMcp,
        provider: &crate::ProviderId,
    ) -> (crate::ProviderSetup, crate::SetupConfigurationReview) {
        let before = upstream.server.received_requests().await.unwrap().len();
        let pair = self.current_review(provider).await;
        assert_eq!(
            upstream.server.received_requests().await.unwrap().len(),
            before,
            "Current preparation makes no network call"
        );
        pair
    }

    async fn confirm(
        &self,
        setup: &crate::ProviderSetupId,
        revision: i64,
        values: coral_catalog::ProviderConfiguration,
        application: Option<SetupOAuthClient>,
    ) -> crate::SetupConfigurationReview {
        let saved = self
            .h
            .accounts
            .confirm_setup_configuration(
                &self.ctx,
                &self.owner,
                setup,
                revision,
                values,
                application,
            )
            .await
            .unwrap();
        assert!(saved.errors.is_empty(), "{:?}", saved.errors);
        saved
    }

    async fn publish_mcp(
        &self,
        url: String,
        auth: Option<AuthenticationConfiguration>,
        route: CredentialRoute,
        application: Option<SetupOAuthClient>,
        bearer_token: Option<&str>,
    ) -> crate::Provider {
        let (setup, review) = self.prepare_review(crate::tests::mcp_url(url), None).await;
        let mut values = review.document.unwrap().suggested;
        if let Some(auth) = auth {
            values.authentication = Some(auth);
        }
        let confirmed = self
            .confirm(setup.id(), review.revision, values, application)
            .await;
        let mut request = WorkspaceProviderPublicationRequest::new(
            crate::account_tests::authorization_request(),
            self.owner.clone(),
            setup.id().clone(),
            crate::ProviderNamespace::parse("mcp_target").unwrap(),
            route,
        );
        if let Some(token) = bearer_token {
            let grant = self
                .h
                .accounts
                .authorize_setup(
                    &self.ctx,
                    &self.owner,
                    setup.id(),
                    confirmed.revision,
                    coral_credentials::CredentialValues::token(Secret::new(token.into()).unwrap()),
                )
                .await
                .unwrap();
            request = request.with_account_grant(grant.provisional_grant_id.unwrap());
        }
        self.h
            .providers
            .publish_workspace_provider(&self.ctx, request)
            .await
            .unwrap()
            .skip_search()
            .published_provider()
            .unwrap()
            .clone()
    }

    async fn publish_bearer(&self, url: String, protected: bool) -> crate::Provider {
        let route = if protected {
            CredentialRoute::Fixed
        } else {
            CredentialRoute::Caller
        };
        self.publish_mcp(
            url,
            Some(AuthenticationConfiguration::Bearer),
            route,
            None,
            protected.then_some(ACCESS),
        )
        .await
    }

    async fn regenerate_with(
        &self,
        provider: &crate::ProviderId,
        setup: &crate::ProviderSetupId,
        revision: i64,
        configure: impl FnOnce(crate::ProviderRegenerationRequest) -> crate::ProviderRegenerationRequest,
    ) -> ProviderPublicationOutcome {
        let request = configure(crate::ProviderRegenerationRequest::new(
            crate::account_tests::authorization_request(),
            self.owner.clone(),
            provider.clone(),
            setup.clone(),
            revision,
        ));
        self.h
            .providers
            .regenerate_provider(&self.ctx, &IfMatch::any(), request)
            .await
            .unwrap()
            .skip_search()
            .outcome()
    }

    async fn regenerate_incompatible(
        &self,
        provider: &crate::ProviderId,
        setup: &crate::ProviderSetupId,
        revision: i64,
    ) -> ProviderPublicationOutcome {
        self.regenerate_with(provider, setup, revision, |r| {
            r.with_incompatible_configuration_confirmation()
        })
        .await
    }

    async fn replace_with_plain_mcp(&self, provider: &crate::ProviderId) {
        let plain = MockServer::start().await;
        mount_anonymous_mcp(&plain, "plain-mcp", "ping").await;
        let url = crate::tests::mcp_url(format!("{}/mcp", plain.uri()));
        let (setup, review) = self.prepare_review(url, Some(provider)).await;
        let mut values = review.document.unwrap().suggested;
        values.authentication = Some(AuthenticationConfiguration::Bearer);
        let saved = self
            .confirm(setup.id(), review.revision, values, None)
            .await;
        let outcome = self
            .regenerate_incompatible(provider, setup.id(), saved.revision)
            .await;
        assert_eq!(outcome, ProviderPublicationOutcome::Succeeded);
    }

    async fn switch_current_auth(
        &self,
        provider: &crate::ProviderId,
        authentication: AuthenticationConfiguration,
        route: Option<CredentialRoute>,
        application: Option<SetupOAuthClient>,
    ) {
        let (update, review) = self.current_review(provider).await;
        let mut values = review.confirmed.unwrap();
        values.authentication = Some(authentication);
        let saved = self
            .confirm(update.id(), review.revision, values, application)
            .await;
        let outcome = self
            .regenerate_with(provider, update.id(), saved.revision, |mut r| {
                if let Some(route) = route {
                    r = r.with_account_setting(route);
                }
                r.with_incompatible_configuration_confirmation()
            })
            .await;
        assert_eq!(outcome, ProviderPublicationOutcome::Succeeded);
    }

    async fn assert_discovered_oauth(
        &self,
        update: &crate::ProviderSetup,
        review: &crate::SetupConfigurationReview,
        upstream: &OAuthMcp,
        expected_methods: &[coral_catalog::AuthenticationKind],
        label: &str,
    ) {
        let device_url = format!("{}/device", upstream.server.uri());
        assert_eq!(review.authentication_methods, expected_methods, "{label}");
        assert_eq!(
            (
                review.issuer.as_deref(),
                review.resource.as_deref(),
                review.device_authorization_url.as_deref()
            ),
            (
                Some(upstream.server.uri().as_str()),
                Some(upstream.resource().as_str()),
                Some(device_url.as_str())
            ),
            "{label}"
        );
        assert!(
            self.h
                .accounts
                .setup_automatic_client_available(self.ctx.actor(), &self.owner, update.id())
                .await
                .unwrap(),
            "{label}: automatic client bootstrap stays available"
        );
    }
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

// Catches: Edit configuration (ProviderSetupSource::Current) on an anonymous-catalog
// MCP Provider (such as Gmail MCP) reading NONE from the snapshot instead of the
// discovered OAuth capabilities, dropping OAuth from offered methods and rejecting
// confirmation of the Provider's own OAuth configuration.
#[tokio::test]
async fn current_update_on_anonymous_mcp_catalog_preserves_discovered_oauth_capabilities() {
    for (case, initial_auth, route, initial_client) in [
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
    ] {
        let upstream = public_oauth_catalog().await;
        upstream.knobs.dcr.store(true, Ordering::SeqCst);
        upstream.knobs.cimd.store(true, Ordering::SeqCst);
        upstream.knobs.device.store(true, Ordering::SeqCst);
        let f = UpdateFixture::new(
            &format!("anonymous-current-{case}-owner"),
            Some("https://coral.example/oauth/client-metadata.json"),
        )
        .await;
        let provider = f
            .publish_mcp(
                upstream.mcp_url(),
                initial_auth,
                route,
                initial_client.map(explicit),
                None,
            )
            .await;

        let (update, review) = f.current_review_offline(&upstream, provider.id()).await;
        assert!(!review.discovery_authorization_required, "{case}");
        f.assert_discovered_oauth(&update, &review, &upstream, &ANONYMOUS_OAUTH_METHODS, case)
            .await;

        // Confirm switching to (or editing) OAuth authorization code with automatic CIMD bootstrap.
        let mut oauth_values = review.document.clone().unwrap().suggested;
        oauth_values.display_name = format!("Gmail {case}");
        let saved = f
            .confirm(update.id(), review.revision, oauth_values, Some(client()))
            .await;
        assert!(saved.configuration_confirmed && !saved.discovery_authorization_required);
        let auth = saved.confirmed.unwrap().authentication.unwrap();
        assert_eq!(
            auth.oauth_client().unwrap().bootstrap,
            OAuthClientBootstrap::ClientIdMetadataDocument,
            "{case}"
        );
        let outcome = f
            .regenerate_with(provider.id(), update.id(), saved.revision, |r| {
                r.with_account_setting(CredentialRoute::Caller)
                    .with_incompatible_configuration_confirmation()
            })
            .await;
        assert_eq!(outcome, ProviderPublicationOutcome::Succeeded);

        // Verify bidirectional switches: AuthCode -> DeviceCode -> None -> Bearer,
        // keeping all four methods and automatic bootstrap intact after each step.
        f.switch_current_auth(
            provider.id(),
            device_auth(&upstream),
            None,
            Some(explicit("device-client")),
        )
        .await;
        f.switch_current_auth(
            provider.id(),
            AuthenticationConfiguration::None,
            Some(CredentialRoute::None),
            None,
        )
        .await;
        f.switch_current_auth(
            provider.id(),
            AuthenticationConfiguration::Bearer,
            Some(CredentialRoute::Caller),
            None,
        )
        .await;
        let (after, after_review) = f.current_review(provider.id()).await;
        f.assert_discovered_oauth(
            &after,
            &after_review,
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
    let f = UpdateFixture::new("anonymous-ready-dcr-owner", None).await;
    let provider = f
        .publish_mcp(
            upstream.mcp_url(),
            Some(AuthenticationConfiguration::None),
            CredentialRoute::None,
            None,
            None,
        )
        .await;

    let (update, review) = f.current_review(provider.id()).await;
    let confirmed = f
        .confirm(
            update.id(),
            review.revision,
            review.document.unwrap().suggested,
            None,
        )
        .await;
    assert_eq!(f.setup_state(update.id()).await, ProviderSetupState::Ready);
    let started =
        f.h.accounts
            .start_setup_authorization(&f.ctx, &f.owner, update.id(), confirmed.revision, client())
            .await
            .expect("Ready MCP Setup uses preserved DCR endpoint for automatic sign-in");
    assert_eq!(
        started.authorization.unwrap().client_bootstrap,
        Some(OAuthClientBootstrap::DynamicClientRegistration)
    );
    assert_eq!(upstream.knobs.registrations.load(Ordering::SeqCst), 1);
}

// Catches: Protected-catalog MCP Provider published with Bearer losing discovered
// OAuth + device + DCR capabilities when edited via ProviderSetupSource::Current.
#[tokio::test]
async fn current_update_on_bearer_protected_mcp_preserves_discovered_oauth_and_dcr() {
    use coral_catalog::AuthenticationKind;

    let upstream = OAuthMcp::start().await;
    upstream.knobs.dcr.store(true, Ordering::SeqCst);
    upstream.knobs.device.store(true, Ordering::SeqCst);
    let f = UpdateFixture::new("protected-bearer-current-owner", None).await;
    let provider = f.publish_bearer(upstream.mcp_url(), true).await;

    let (update, review) = f.current_review_offline(&upstream, provider.id()).await;
    f.assert_discovered_oauth(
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

    let confirmed = f
        .confirm(
            update.id(),
            review.revision,
            review.document.unwrap().suggested,
            Some(client()),
        )
        .await;
    assert_eq!(
        f.setup_state(update.id()).await,
        ProviderSetupState::AwaitingAuthorization
    );
    let started =
        f.h.accounts
            .start_setup_authorization(&f.ctx, &f.owner, update.id(), confirmed.revision, client())
            .await
            .unwrap();
    let completed =
        f.h.accounts
            .complete_setup_code(
                &f.ctx,
                &state_of(&started.authorization.unwrap().authorization_url.unwrap()),
                CODE,
            )
            .await
            .unwrap();
    assert!(completed.authentication.authorized);
    let outcome = f
        .regenerate_with(provider.id(), update.id(), confirmed.revision, |r| {
            r.with_account_grant(completed.authentication.provisional_grant_id.unwrap())
                .with_incompatible_configuration_confirmation()
        })
        .await;
    assert_eq!(outcome, ProviderPublicationOutcome::Succeeded);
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
    let f = UpdateFixture::new("mcp-provenance-refresh-owner", None).await;
    let provider = f.publish_bearer(upstream.mcp_url(), false).await;

    // Upstream adds DCR and device code while its tools and saved Bearer config stay unchanged.
    upstream.knobs.dcr.store(true, Ordering::SeqCst);
    upstream.knobs.device.store(true, Ordering::SeqCst);
    let (refresh, refresh_review) = f
        .prepare_review(
            crate::tests::mcp_url(upstream.mcp_url()),
            Some(provider.id()),
        )
        .await;
    let confirmed = f
        .confirm(
            refresh.id(),
            refresh_review.revision,
            refresh_review.confirmed.unwrap(),
            None,
        )
        .await;
    let outcome = f
        .regenerate_with(provider.id(), refresh.id(), confirmed.revision, |r| r)
        .await;
    assert_eq!(outcome, ProviderPublicationOutcome::Succeeded);
    let inspected =
        f.h.providers
            .inspect_provider(f.ctx.actor(), &f.owner, provider.id())
            .await
            .unwrap();
    assert_ne!(
        inspected.etag(),
        provider.etag(),
        "a requirement-only provenance change advances the Provider etag"
    );
    let (after_refresh, after_refresh_review) = f.current_review(provider.id()).await;
    f.assert_discovered_oauth(
        &after_refresh,
        &after_refresh_review,
        &upstream,
        &ANONYMOUS_OAUTH_METHODS,
        "after unchanged-Generation refresh",
    )
    .await;

    // A failed replacement leaves the active Provider's stored requirement intact.
    let (broken, broken_review) = f
        .prepare_review(
            ProviderSetupSource::OpenApiDocument(
                coral_catalog::OpenApiDocument::parse("not openapi").unwrap(),
            ),
            Some(provider.id()),
        )
        .await;
    let broken_confirmed = f
        .confirm(
            broken.id(),
            broken_review.revision,
            coral_catalog::ProviderConfiguration {
                display_name: "Broken".into(),
                request_headers: std::collections::BTreeMap::new(),
                authentication: Some(AuthenticationConfiguration::None),
                credential_fields: std::collections::BTreeMap::new(),
                servers: std::collections::BTreeMap::new(),
            },
            None,
        )
        .await;
    let failed = f
        .regenerate_incompatible(provider.id(), broken.id(), broken_confirmed.revision)
        .await;
    assert_eq!(failed, ProviderPublicationOutcome::Failed);
    let (_, after_failed) = f.current_review(provider.id()).await;
    assert_eq!(after_failed.authentication_methods, ANONYMOUS_OAUTH_METHODS);

    // Replacing with an anonymous MCP server that publishes no OAuth metadata clears it.
    f.replace_with_plain_mcp(provider.id()).await;
    let (_, after_replace) = f.current_review(provider.id()).await;
    assert_eq!(
        after_replace.authentication_methods,
        [AuthenticationKind::None, AuthenticationKind::Bearer]
    );
    assert_eq!((after_replace.issuer, after_replace.resource), (None, None));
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
    let f = UpdateFixture::new("rolling-upgrade-mcp-owner", None).await;
    let provider = f.publish_bearer(upstream.mcp_url(), false).await;

    let mut tx = f.h.database.begin_read_snapshot().await.unwrap();
    let rows: Vec<(String, Option<String>, Option<String>)> = tx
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
    let [(old_gen, old_req, old_stamp)] = rows.as_slice() else {
        panic!("expected one provider row, got {rows:?}");
    };
    assert_eq!(old_stamp.as_deref(), Some(old_gen.as_str()));
    let escaped_req = old_req.as_ref().unwrap().replace('\'', "''");

    // 1. Older Coral created the Provider without writing either new provenance column.
    f.exec_sql(&format!(
        "UPDATE provider_records SET authorization_requirement = NULL, \
         authorization_requirement_generation_id = NULL WHERE id = '{}'",
        provider.id()
    ))
    .await;
    let (unstamped, unstamped_review) = f.current_review(provider.id()).await;
    f.assert_discovered_oauth(
        &unstamped,
        &unstamped_review,
        &upstream,
        &ANONYMOUS_OAUTH_METHODS,
        "unstamped rolling-upgrade row",
    )
    .await;

    // 2. Older Coral replaced the OAuth MCP Provider with a plain MCP server, advancing
    // `active_generation_id` while leaving stale metadata stamped with the previous Generation.
    f.replace_with_plain_mcp(provider.id()).await;
    f.exec_sql(&format!(
        "UPDATE provider_records SET authorization_requirement = '{escaped_req}', \
         authorization_requirement_generation_id = '{old_gen}' WHERE id = '{}'",
        provider.id()
    ))
    .await;
    let (_, stale) = f.current_review(provider.id()).await;
    assert_eq!(
        stale.authentication_methods,
        [AuthenticationKind::None, AuthenticationKind::Bearer],
        "stale Generation stamp discards prior server's OAuth metadata"
    );
    assert_eq!((stale.issuer, stale.resource), (None, None));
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
        let f = UpdateFixture::new(&format!("legacy-mcp-{case}-owner"), None).await;
        let provider = f
            .publish_mcp(
                upstream.mcp_url(),
                use_device.then(|| device_auth(&upstream)),
                CredentialRoute::Caller,
                Some(explicit("legacy-client")),
                None,
            )
            .await;

        f.exec_sql(&format!(
            "UPDATE provider_records SET authorization_requirement = NULL, \
             authorization_requirement_generation_id = NULL WHERE id = '{}'; \
             UPDATE provider_setups SET authorization_requirement = NULL",
            provider.id()
        ))
        .await;

        let (update, review) = f.current_review(provider.id()).await;
        let expected = if use_device {
            AuthenticationKind::OAuthDeviceCode
        } else {
            AuthenticationKind::OAuthAuthorizationCode
        };
        assert_eq!(
            review.authentication_methods,
            [
                AuthenticationKind::None,
                AuthenticationKind::Bearer,
                expected
            ],
            "{case}"
        );
        assert_eq!(
            (review.issuer.as_deref(), review.resource.as_deref()),
            (
                Some(upstream.server.uri().as_str()),
                Some(upstream.resource().as_str())
            ),
            "{case}"
        );
        let mut edited = review.confirmed.unwrap();
        edited.display_name = format!("Legacy {case} edited");
        let saved = f
            .confirm(
                update.id(),
                review.revision,
                edited,
                Some(explicit("legacy-client")),
            )
            .await;
        assert!(saved.configuration_confirmed, "{case}");
    }
}
