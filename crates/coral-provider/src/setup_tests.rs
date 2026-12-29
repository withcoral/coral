//! Provider Setup from remote sources and setup-scoped credentials at the Module seam.
#![expect(
    clippy::indexing_slicing,
    reason = "fixtures assert known JSON-RPC envelope members"
)]
use super::account_tests::authorization_request;
use super::tests::{change_context, organization_user, publication_request};
use crate::ProviderSetupSource;
use crate::access::{CredentialRoute, ProviderNamespace};
use crate::account::AccountScope;
use crate::{
    Error, LifecycleAction, ManagementRequestId, ProviderPublicationOutcome,
    ProviderRegenerationRequest, ProviderSetupState, WorkspaceProviderPublicationRequest,
};
use coral_catalog::AuthenticationConfiguration;
use coral_catalog::ProviderCredentialContract;
use coral_credentials::{CredentialValues, Secret};
use coral_db::UnixNanos;
use coral_outbound::DestinationPolicy;
use coral_workspace::{IfMatch, OrganizationRole, RequestId, WorkspaceDisplayName};
use serde_json::{Value, json};
use wiremock::matchers::{body_partial_json, header, method, path};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

#[tokio::test]
async fn unconfirmed_authentication_review_does_not_require_a_materializable_catalog() {
    let h = harness().await;
    let (actor, workspace) = workspace_owner(&h, "review-before-materialization").await;
    let context = change_context(actor.clone(), 2, '2');
    let document = coral_catalog::OpenApiDocument::parse(&json!({
        "openapi": "3.0.3",
        // Missing info is a terminal catalog error, not a reason to lose authentication review.
        "servers": [{ "url": "https://api.example.test" }],
        "security": [{ "token": [] }],
        "components": { "securitySchemes": { "token": { "type": "http", "scheme": "bearer" } } },
        "paths": { "/data": { "get": { "responses": { "200": { "description": "OK" } } } } }
    }).to_string()).unwrap();
    let setup = h
        .providers
        .prepare_setup(
            &context,
            workspace.id(),
            ProviderSetupSource::OpenApiDocument(document),
            None,
        )
        .await
        .unwrap();
    let owner = workspace.id().clone();
    let inspected = h
        .providers
        .inspect_setup(&actor, &owner, setup.id(), UnixNanos::new(3))
        .await
        .unwrap();
    assert_eq!(
        inspected.setup.state(),
        ProviderSetupState::AwaitingConfiguration
    );
    assert_eq!(
        inspected.authentication.contract.authentication(),
        &AuthenticationConfiguration::Bearer
    );
    assert!(!inspected.authentication.authorized);
    assert!(!inspected.configuration.configuration_confirmed);
    assert!(inspected.configuration.destinations.is_empty());
}

// Catches: the namespace and route a Program asked for living only in a link,
// or a listing that shows a Setup nobody can finish any more, one another User
// started, or one no Program asked for.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one listing is checked against every way a Setup leaves it"
)]
async fn a_requested_setup_keeps_its_request_and_is_listed_while_open() {
    let harness = harness().await;
    let (actor, workspace) = workspace_owner(&harness, "requested-owner").await;
    let owner = workspace.id().clone();
    let other = organization_user(
        harness.database.clone(),
        "requested-other",
        OrganizationRole::Owner,
    )
    .await;
    super::tests::join_as_owner(&harness.workspaces, &other, &owner).await;
    let server = MockServer::start().await;
    let document = || {
        ProviderSetupSource::OpenApiDocument(
            coral_catalog::OpenApiDocument::parse(&credential_free_openapi(&server)).unwrap(),
        )
    };
    let request = |namespace: &str, route| crate::SetupRequest {
        namespace: ProviderNamespace::parse(namespace).unwrap(),
        route,
    };
    let prepare = |context, namespace: &'static str, route| {
        let providers = &harness.providers;
        let owner = &owner;
        let source = document();
        async move {
            providers
                .prepare_requested_setup(&context, owner, source, request(namespace, route))
                .await
                .unwrap()
        }
    };
    let context = || change_context(actor.clone(), 2, '2');
    let weather = prepare(context(), "weather", CredentialRoute::Caller).await;
    let tides = prepare(
        change_context(actor.clone(), 3, '3'),
        "tides",
        CredentialRoute::Fixed,
    )
    .await;
    let abandoned = prepare(context(), "abandoned", CredentialRoute::Fixed).await;
    let published = prepare(context(), "published", CredentialRoute::None).await;
    // Only the Programs' Setups are listed, and each only to the User who started it.
    harness
        .providers
        .prepare_setup(&context(), &owner, document(), None)
        .await
        .unwrap();
    prepare(
        change_context(other.clone(), 2, '2'),
        "theirs",
        CredentialRoute::Fixed,
    )
    .await;
    harness
        .providers
        .abandon_setup(&owner, abandoned.id(), UnixNanos::new(3))
        .await
        .unwrap();
    let review = harness
        .providers
        .review_setup_configuration(&actor, &owner, published.id())
        .await
        .unwrap();
    let mut configuration = review.document.unwrap().suggested;
    configuration.authentication = Some(AuthenticationConfiguration::None);
    let confirmed = harness
        .providers
        .confirm_setup_configuration(
            &context(),
            &owner,
            published.id(),
            review.revision,
            configuration,
        )
        .await
        .unwrap();
    assert_eq!(
        confirmed.errors,
        [] as [coral_catalog::ConfigurationFieldError; 0]
    );
    harness
        .providers
        .publish_workspace_provider(
            &context(),
            publication_request(
                &owner,
                published.id(),
                "published",
                CredentialRoute::None,
                "00000000-0000-4000-8000-000000000001",
            ),
        )
        .await
        .unwrap()
        .skip_search();

    let inspected = harness
        .providers
        .inspect_setup(&actor, &owner, weather.id(), UnixNanos::new(3))
        .await
        .unwrap();
    assert_eq!(
        inspected.setup.request(),
        Some(&request("weather", CredentialRoute::Caller))
    );
    let listed = |now| {
        let providers = &harness.providers;
        let (actor, owner) = (&actor, &owner);
        async move {
            providers
                .open_requested_setups(
                    &coral_workspace::AuthenticatedPrincipal::user(actor.clone()),
                    owner,
                    now,
                )
                .await
                .unwrap()
                .iter()
                .map(|setup| (setup.id().clone(), setup.request().cloned()))
                .collect::<Vec<_>>()
        }
    };
    let both = [
        (
            weather.id().clone(),
            Some(request("weather", CredentialRoute::Caller)),
        ),
        (
            tides.id().clone(),
            Some(request("tides", CredentialRoute::Fixed)),
        ),
    ];
    assert_eq!(listed(UnixNanos::new(3)).await, both);
    // Acting on a Setup configures the Workspace: a User demoted to Member
    // lists none, and their Setups stay open for when they are an Owner again.
    for (role, expected) in [
        (coral_workspace::WorkspaceRole::Member, &[][..]),
        (coral_workspace::WorkspaceRole::Owner, &both[..]),
    ] {
        harness
            .workspaces
            .set_membership(&change_context(other.clone(), 3, '4'), &owner, &actor, role)
            .await
            .unwrap();
        assert_eq!(listed(UnixNanos::new(3)).await, expected, "{role:?}");
    }
    // Each Setup expires an hour after it was created.
    let deadline = |created: i64| created + HOUR;
    assert_eq!(listed(UnixNanos::new(deadline(2) - 1)).await, both);
    assert_eq!(
        listed(UnixNanos::new(deadline(2))).await,
        [(
            tides.id().clone(),
            Some(request("tides", CredentialRoute::Fixed))
        )]
    );
    assert_eq!(
        listed(UnixNanos::new(deadline(3))).await,
        [] as [(crate::ProviderSetupId, Option<crate::SetupRequest>); 0]
    );
}

/// The migration version of the step that gives a Setup without a stored
/// deadline the one its creation time sets.
const SETUP_DEADLINES_MIGRATION_VERSION: i64 = 74;

// Catches: a Setup without a stored deadline read as one that never expires,
// an upgrade that leaves such a Setup unreadable, or one that gives it a
// deadline other than the one creation stores or moves a deadline a Setup
// already holds.
#[tokio::test]
async fn upgrade_gives_a_setup_without_a_deadline_the_one_creation_stores() {
    let before = coral_test_support::migration_plan_before(SETUP_DEADLINES_MIGRATION_VERSION);
    let fixture = coral_test_support::TestDatabase::new(&before)
        .await
        .expect("create a database from before the deadline step");
    let database = fixture.database();
    let workspaces = coral_workspace::WorkspaceModule::new(database.clone());
    let providers = crate::ProviderModule::with_running_catalog(
        DestinationPolicy::default(),
        database.clone(),
        workspaces.clone(),
    );
    // This version writes the columns added after the fixture's schema when it
    // provisions the Organization Membership and creates the Workspace. The
    // fixture holds them until the upgrade.
    coral_test_support::add_resource_version_columns(&fixture).await;
    let actor = organization_user(database.clone(), "user:upgrade", OrganizationRole::Member).await;
    let context = change_context(actor.clone(), 10, '1');
    let workspace = workspaces
        .create(&context, WorkspaceDisplayName::parse("Upgrade").unwrap())
        .await
        .unwrap();
    let owner = workspace.id();
    let server = MockServer::start().await;
    let create = || async {
        providers
            .prepare_openapi_fixture(
                &context,
                owner,
                coral_catalog::OpenApiDocument::parse(&credential_free_openapi(&server)).unwrap(),
            )
            .await
            .unwrap()
    };
    let (without, moved) = (create().await, create().await);
    assert_eq!(without.expires_at(), UnixNanos::new(10 + HOUR));
    for (setup, stored) in [(&without, "NULL"), (&moved, "5000")] {
        fixture
            .execute_fixture_sql(&format!(
                "UPDATE provider_setups SET expires_at_unix_nanos = {stored} WHERE id = '{}'",
                setup.id()
            ))
            .await
            .unwrap();
    }
    let read = providers
        .review_setup_configuration(&actor, owner, without.id())
        .await;
    assert!(
        matches!(&read, Err(Error::CorruptData(reason)) if reason == "Provider Setup has no deadline"),
        "{read:?}"
    );

    coral_test_support::drop_resource_version_columns(&fixture).await;
    fixture.upgrade().await.expect("apply the upgrade");

    for (setup, deadline) in [(&without, 10 + HOUR), (&moved, 5_000)] {
        let inspected = providers
            .inspect_setup(&actor, owner, setup.id(), UnixNanos::new(11))
            .await
            .expect("the upgraded Setup decodes");
        assert_eq!(inspected.setup.expires_at(), UnixNanos::new(deadline));
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one setup journey verifies configuration, authorization invalidation, and persisted input"
)]
async fn configuration_confirmation_pins_input_and_invalid_edits_preserve_authorization() {
    let harness = harness().await;
    let (actor, workspace) = workspace_owner(&harness, "configure-owner").await;
    let context = change_context(actor.clone(), 2, '2');
    let server = MockServer::start().await;
    let setup = harness
        .providers
        .prepare_setup(
            &context,
            workspace.id(),
            ProviderSetupSource::OpenApiDocument(
                coral_catalog::OpenApiDocument::parse(&credential_free_openapi(&server)).unwrap(),
            ),
            None,
        )
        .await
        .unwrap();
    let owner = workspace.id().clone();
    assert_eq!(setup.state(), ProviderSetupState::AwaitingConfiguration);
    harness
        .accounts
        .authorize_setup(
            &context,
            &owner,
            setup.id(),
            1,
            coral_credentials::CredentialValues::token(Secret::new(TOKEN.into()).unwrap()),
        )
        .await
        .unwrap_err();
    let review = harness
        .providers
        .review_setup_configuration(&actor, &owner, setup.id())
        .await
        .unwrap();
    let mut configuration = review.document.unwrap().suggested;
    assert!(configuration.authentication.is_none());
    configuration.authentication = Some(AuthenticationConfiguration::Bearer);
    let confirmed = harness
        .providers
        .confirm_setup_configuration(&context, &owner, setup.id(), 0, configuration.clone())
        .await
        .unwrap();
    assert_eq!(
        confirmed.errors,
        [] as [coral_catalog::ConfigurationFieldError; 0]
    );
    harness
        .accounts
        .authorize_setup(
            &context,
            &owner,
            setup.id(),
            1,
            coral_credentials::CredentialValues::token(Secret::new(TOKEN.into()).unwrap()),
        )
        .await
        .unwrap();
    let mut invalid = configuration.clone();
    invalid.authentication = None;
    let rejected = harness
        .providers
        .confirm_setup_configuration(&context, &owner, setup.id(), 1, invalid)
        .await
        .unwrap();
    assert_ne!(
        rejected.errors,
        [] as [coral_catalog::ConfigurationFieldError; 0]
    );
    assert!(
        harness
            .providers
            .setup_authentication(&actor, &owner, setup.id(), UnixNanos::new(3))
            .await
            .unwrap()
            .authorized
    );
    configuration.authentication = Some(AuthenticationConfiguration::None);
    let changed = harness
        .providers
        .confirm_setup_configuration(&context, &owner, setup.id(), 1, configuration)
        .await
        .unwrap();
    assert_eq!(
        changed.errors,
        [] as [coral_catalog::ConfigurationFieldError; 0]
    );
    assert!(
        !harness
            .providers
            .setup_authentication(&actor, &owner, setup.id(), UnixNanos::new(3))
            .await
            .unwrap()
            .authorized
    );
    let restarted = crate::ProviderModule::with_running_catalog(
        DestinationPolicy::default().with_loopback(coral_outbound::NetworkAccess::HttpAndHttps),
        harness.database.clone(),
        harness.workspaces.clone(),
    );
    let reloaded = restarted
        .review_setup_configuration(&actor, &owner, setup.id())
        .await
        .unwrap();
    assert_eq!(reloaded.revision, 2);
    assert!(reloaded.confirmed.is_some());
    assert!(reloaded.unavailable_tools.is_empty());
    assert_eq!(
        harness
            .providers
            .get_setup(&actor, workspace.id(), setup.id())
            .await
            .unwrap()
            .input_digest(),
        setup.input_digest()
    );
}

#[tokio::test]
async fn update_reviews_saved_configuration_instead_of_new_document_defaults() {
    let harness = harness().await;
    let (actor, workspace) = workspace_owner(&harness, "user:update-configuration").await;
    let context = change_context(actor.clone(), 10, '2');
    let server = MockServer::start().await;
    let setup = harness
        .providers
        .prepare_openapi_fixture(
            &context,
            workspace.id(),
            coral_catalog::OpenApiDocument::parse(&bearer_openapi(&server)).unwrap(),
        )
        .await
        .unwrap();
    let publication = harness
        .providers
        .publish_workspace_provider(
            &context,
            publication_request(
                workspace.id(),
                setup.id(),
                "configured",
                CredentialRoute::Caller,
                "a0000000-0000-4000-8000-000000000099",
            ),
        )
        .await
        .unwrap()
        .skip_search();
    let provider = publication.published_provider().unwrap();
    let replacement = harness
        .providers
        .prepare_setup(
            &context,
            provider.owner(),
            ProviderSetupSource::OpenApiDocument(
                coral_catalog::OpenApiDocument::parse(&credential_free_openapi(&server)).unwrap(),
            ),
            Some(provider.id()),
        )
        .await
        .unwrap();
    let review = harness
        .providers
        .review_setup_configuration(&actor, provider.owner(), replacement.id())
        .await
        .unwrap();
    assert_eq!(
        review.confirmed.unwrap().authentication,
        Some(AuthenticationConfiguration::Bearer)
    );
    assert_eq!(
        harness
            .providers
            .get_setup(&actor, workspace.id(), replacement.id())
            .await
            .unwrap()
            .state(),
        ProviderSetupState::AwaitingConfiguration
    );
    let mut configuration = review.document.unwrap().suggested;
    configuration.authentication = Some(AuthenticationConfiguration::None);
    harness
        .providers
        .confirm_setup_configuration(
            &context,
            provider.owner(),
            replacement.id(),
            1,
            configuration,
        )
        .await
        .unwrap();
    let request = ProviderRegenerationRequest::new(
        ManagementRequestId::parse("a0000000-0000-4000-8000-000000000098").unwrap(),
        provider.owner().clone(),
        provider.id().clone(),
        replacement.id().clone(),
        2,
    );
    assert!(matches!(
        harness
            .providers
            .regenerate_provider(&context, &IfMatch::any(), request.clone())
            .await,
        Err(Error::IncompatibleConfigurationConfirmationRequired)
    ));
    let result = harness
        .providers
        .regenerate_provider(
            &context,
            &IfMatch::any(),
            request
                .with_incompatible_configuration_confirmation()
                .with_account_setting(CredentialRoute::None),
        )
        .await
        .unwrap()
        .skip_search();
    assert_eq!(result.outcome(), ProviderPublicationOutcome::Succeeded);
}

#[tokio::test]
async fn protected_mcp_reviews_metadata_before_bearer_authorization_and_pins_after_discovery() {
    let harness = harness().await;
    let (actor, workspace) = workspace_owner(&harness, "user:mcp-configuration").await;
    let context = change_context(actor.clone(), 10, '1');
    let owner = workspace.id().clone();
    let server = mcp_server(TOKEN).await;
    let setup = harness
        .providers
        .prepare_setup(&context, &owner, crate::tests::mcp_url(server.uri()), None)
        .await
        .unwrap();
    assert_eq!(setup.state(), ProviderSetupState::AwaitingConfiguration);
    assert!(setup.input_digest().is_none());
    assert!(matches!(
        harness
            .accounts
            .authorize_setup(
                &context,
                &owner,
                setup.id(),
                1,
                coral_credentials::CredentialValues::token(Secret::new(TOKEN.into()).unwrap())
            )
            .await,
        Err(Error::ProviderSetupNotReady)
    ));
    let review = harness
        .providers
        .review_setup_configuration(&actor, &owner, setup.id())
        .await
        .unwrap();
    let mut values = review.document.unwrap().suggested;
    assert!(
        values.authentication.is_none(),
        "missing OAuth metadata must not silently choose a method"
    );
    values.authentication = Some(AuthenticationConfiguration::Bearer);
    let confirmed = harness
        .providers
        .confirm_setup_configuration(&context, &owner, setup.id(), review.revision, values)
        .await
        .unwrap();
    assert_eq!(
        confirmed.errors,
        [] as [coral_catalog::ConfigurationFieldError; 0]
    );
    let auth = harness
        .accounts
        .authorize_setup(
            &context,
            &owner,
            setup.id(),
            1,
            coral_credentials::CredentialValues::token(Secret::new(TOKEN.into()).unwrap()),
        )
        .await
        .unwrap();
    assert!(auth.authorized);
    let ready = harness
        .providers
        .get_setup(&actor, workspace.id(), setup.id())
        .await
        .unwrap();
    assert_eq!(ready.state(), ProviderSetupState::Ready);
    assert!(ready.input_digest().is_some());
    let review = harness
        .providers
        .review_setup_configuration(&actor, &owner, setup.id())
        .await
        .unwrap();
    assert!(review.confirmed.is_some());
    assert!(!format!("{review:?}").contains(TOKEN));
}

#[tokio::test]
async fn protected_mcp_update_preserves_the_shared_account_and_discards_discovery_grant() {
    Box::pin(protected_update(false, CredentialRoute::Fixed)).await;
}

#[tokio::test]
async fn protected_mcp_update_explicitly_borrows_the_shared_account_without_reconnecting() {
    Box::pin(protected_update(true, CredentialRoute::Fixed)).await;
}

#[tokio::test]
async fn protected_mcp_update_borrows_only_the_configuring_users_own_account() {
    Box::pin(protected_update(true, CredentialRoute::Caller)).await;
}

#[expect(
    clippy::too_many_lines,
    reason = "one discovery journey proves the active Account and its connection evidence remain unchanged"
)]
async fn protected_update(borrow: bool, route: CredentialRoute) {
    let harness = harness().await;
    let (actor, workspace) = workspace_owner(&harness, "user:mcp-update").await;
    let context = change_context(actor.clone(), 10, '2');
    let owner = workspace.id().clone();
    let server = mcp_server(TOKEN).await;
    let initial = harness
        .accounts
        .prepare_remote_fixture(
            &context,
            &owner,
            crate::tests::mcp_url(server.uri()),
            Some(Secret::new(TOKEN.into()).unwrap()),
        )
        .await
        .unwrap();
    let grant_id = harness
        .providers
        .setup_authentication(&actor, &owner, initial.id(), UnixNanos::new(11))
        .await
        .unwrap()
        .provisional_grant_id
        .unwrap();
    let publication = harness
        .providers
        .publish_workspace_provider(
            &context,
            publication_request(
                workspace.id(),
                initial.id(),
                "mcp_update",
                route,
                "a0000000-0000-4000-8000-000000000096",
            )
            .with_account_grant(grant_id),
        )
        .await
        .unwrap()
        .skip_search();
    let provider = publication.published_provider().unwrap();
    let account_scope = if route == CredentialRoute::Caller {
        AccountScope::User
    } else {
        AccountScope::Shared
    };
    let before = harness
        .accounts
        .get_account(&context, &owner, provider.id(), &account_scope)
        .await
        .unwrap()
        .account
        .unwrap();
    let replacement = harness
        .providers
        .prepare_setup(
            &context,
            &owner,
            crate::tests::mcp_url(server.uri()),
            Some(provider.id()),
        )
        .await
        .unwrap();
    let review = harness
        .providers
        .review_setup_configuration(&actor, &owner, replacement.id())
        .await
        .unwrap();
    assert!(review.updating);
    let confirmation = harness
        .providers
        .confirm_setup_configuration(
            &context,
            &owner,
            replacement.id(),
            review.revision,
            review.confirmed.unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        confirmation.errors,
        [] as [coral_catalog::ConfigurationFieldError; 0]
    );
    let reserved = if borrow {
        harness
            .accounts
            .discover_setup_with_account(&context, &owner, replacement.id(), confirmation.revision)
            .await
            .unwrap();
        None
    } else {
        harness
            .accounts
            .authorize_setup(
                &context,
                &owner,
                replacement.id(),
                confirmation.revision,
                coral_credentials::CredentialValues::token(Secret::new(TOKEN.into()).unwrap()),
            )
            .await
            .unwrap()
            .provisional_grant_id
    };
    let result = harness
        .providers
        .regenerate_provider(
            &context,
            &IfMatch::any(),
            ProviderRegenerationRequest::new(
                ManagementRequestId::parse("a0000000-0000-4000-8000-000000000095").unwrap(),
                owner.clone(),
                provider.id().clone(),
                replacement.id().clone(),
                confirmation.revision,
            ),
        )
        .await
        .unwrap()
        .skip_search();
    assert_eq!(result.outcome(), ProviderPublicationOutcome::Succeeded);
    assert_eq!(
        harness
            .accounts
            .get_account(&context, &owner, provider.id(), &account_scope)
            .await
            .unwrap()
            .account
            .unwrap(),
        before
    );
    assert_ne!(
        Some(before.id),
        reserved,
        "discovery never replaces the stable Account"
    );
    assert!(
        !harness
            .providers
            .setup_authentication(&actor, &owner, replacement.id(), UnixNanos::new(12))
            .await
            .unwrap()
            .authorized
    );
}

#[tokio::test]
async fn changing_mcp_url_requires_fresh_discovery_without_forwarding_old_credentials() {
    let harness = harness().await;
    let (actor, workspace) = workspace_owner(&harness, "user:mcp-url-change").await;
    let context = change_context(actor.clone(), 10, '3');
    let owner = workspace.id().clone();
    let first = mcp_server(TOKEN).await;
    let second = mcp_server("replacement-token").await;
    let setup = harness
        .accounts
        .prepare_remote_fixture(
            &context,
            &owner,
            crate::tests::mcp_url(first.uri()),
            Some(Secret::new(TOKEN.into()).unwrap()),
        )
        .await
        .unwrap();
    let review = harness
        .providers
        .review_setup_configuration(&actor, &owner, setup.id())
        .await
        .unwrap();
    let mut values = review.confirmed.unwrap();
    values.servers.insert(
        "#/servers".into(),
        coral_catalog::ServerSelection::Custom { url: second.uri() },
    );
    let rejected = harness
        .providers
        .confirm_setup_configuration(&context, &owner, setup.id(), review.revision, values)
        .await
        .unwrap();
    assert_ne!(
        rejected.errors,
        [] as [coral_catalog::ConfigurationFieldError; 0]
    );
    assert!(second.received_requests().await.unwrap().is_empty());
    assert!(
        harness
            .providers
            .setup_authentication(&actor, &owner, setup.id(), UnixNanos::new(11))
            .await
            .unwrap()
            .authorized
    );
    harness
        .accounts
        .cancel_setup(&context, &owner, setup.id())
        .await
        .unwrap();
    assert!(
        !harness
            .providers
            .setup_authentication(&actor, &owner, setup.id(), UnixNanos::new(11))
            .await
            .unwrap()
            .authorized
    );
    assert!(second.received_requests().await.unwrap().is_empty());
    let fresh = harness
        .providers
        .prepare_setup(&context, &owner, crate::tests::mcp_url(second.uri()), None)
        .await
        .unwrap();
    assert_eq!(fresh.state(), ProviderSetupState::AwaitingConfiguration);
    assert!(fresh.input_digest().is_none());
    for request in second.received_requests().await.unwrap() {
        assert!(!request.headers.contains_key("authorization"));
        assert!(!String::from_utf8_lossy(&request.body).contains(TOKEN));
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one MCP journey covers confirmation, publication and the update that follows"
)]
async fn anonymous_mcp_catalog_still_requires_explicit_configuration_confirmation() {
    let harness = harness().await;
    let (actor, workspace) = workspace_owner(&harness, "user:mcp-anonymous").await;
    let context = change_context(actor.clone(), 10, '4');
    let owner = workspace.id().clone();
    let server = MockServer::start().await;
    anonymous_catalog(&server, "one", "lookup").await;
    let setup = harness
        .providers
        .prepare_setup(
            &context,
            &owner,
            ProviderSetupSource::McpUrl {
                url: server.uri(),
                request_headers: std::collections::BTreeMap::from([(
                    "x-tenant".into(),
                    "one".into(),
                )]),
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(setup.state(), ProviderSetupState::AwaitingConfiguration);
    assert!(setup.input_digest().is_some());
    let publication = publication_request(
        workspace.id(),
        setup.id(),
        "anonymous",
        CredentialRoute::None,
        "a0000000-0000-4000-8000-000000000093",
    );
    assert!(matches!(
        harness
            .providers
            .publish_workspace_provider(&context, publication.clone())
            .await,
        Err(Error::ProviderSetupNotReady)
    ));
    let review = harness
        .providers
        .review_setup_configuration(&actor, &owner, setup.id())
        .await
        .unwrap();
    assert!(!review.configuration_confirmed);
    assert!(!review.discovery_authorization_required);
    let values = review.document.unwrap().suggested;
    assert_eq!(
        values.request_headers.get("x-tenant").map(String::as_str),
        Some("one")
    );
    assert_eq!(
        values.authentication,
        Some(AuthenticationConfiguration::None)
    );
    let confirmed = harness
        .providers
        .confirm_setup_configuration(&context, &owner, setup.id(), 0, values.clone())
        .await
        .unwrap();
    assert!(confirmed.configuration_confirmed);
    server.reset().await;
    anonymous_catalog(&server, "two", "search").await;
    let mut changed = values;
    changed
        .request_headers
        .insert("x-tenant".into(), "two".into());
    let refreshed = harness
        .providers
        .confirm_setup_configuration(&context, &owner, setup.id(), 1, changed)
        .await
        .unwrap();
    assert_eq!(
        refreshed.errors,
        [] as [coral_catalog::ConfigurationFieldError; 0]
    );
    let requests = server.received_requests().await.unwrap();
    let tool_lists = requests.iter().filter(|request| {
        request
            .body_json::<serde_json::Value>()
            .is_ok_and(|body| body["method"] == "tools/list")
    });
    assert_eq!(
        tool_lists
            .map(|request| request.headers.get("x-tenant"))
            .collect::<Vec<_>>(),
        [Some(&wiremock::http::HeaderValue::from_static("two"))],
        "the refreshed discovery lists tools with the edited header"
    );
    let published = harness
        .providers
        .publish_workspace_provider(&context, publication)
        .await
        .unwrap()
        .skip_search();
    assert_eq!(published.outcome(), ProviderPublicationOutcome::Succeeded);
    // The confirmation pinned what the edited header read, and Publication
    // materializes exactly that.
    assert_eq!(
        refreshed
            .tools
            .iter()
            .map(|tool| tool.key.as_str())
            .collect::<Vec<_>>(),
        ["search"]
    );
    let inspect = async |tool: &str| {
        harness
            .providers
            .inspect_tool_summary(
                &actor,
                &owner,
                published.published_provider().unwrap().id(),
                tool,
            )
            .await
            .map(|tool| tool.listing.key.as_str().to_owned())
    };
    assert_eq!(inspect("search").await.unwrap(), "search");
    assert!(matches!(inspect("lookup").await, Err(Error::ToolNotFound)));
    assert!(
        harness
            .providers
            .setup_authentication(&actor, &owner, setup.id(), UnixNanos::new(11))
            .await
            .unwrap()
            .provisional_grant_id
            .is_none()
    );
    // Before discovery, an MCP server has not named itself or its sign-in, so
    // an update has nothing read to compare with the saved choices.
    let protected = mcp_server(TOKEN).await;
    let update = harness
        .providers
        .prepare_setup(
            &context,
            &owner,
            crate::tests::mcp_url(protected.uri()),
            Some(published.published_provider().unwrap().id()),
        )
        .await
        .unwrap();
    let review = harness
        .providers
        .review_setup_configuration(&actor, &owner, update.id())
        .await
        .unwrap();
    assert!(review.discovery_authorization_required);
    assert_eq!(review.differences, []);
}

#[tokio::test]
async fn setup_inspection_settles_expiry_before_returning_consistent_state_and_configuration() {
    let harness = harness().await;
    let (actor, workspace) = workspace_owner(&harness, "user:inspection-expiry").await;
    let context = change_context(actor.clone(), 10, '4');
    let owner = workspace.id().clone();
    let server = mcp_server(TOKEN).await;
    let setup = harness
        .providers
        .prepare_setup(&context, &owner, crate::tests::mcp_url(server.uri()), None)
        .await
        .unwrap();
    let inspected = harness
        .providers
        .inspect_setup(&actor, &owner, setup.id(), UnixNanos::new(11 + HOUR))
        .await
        .unwrap();
    assert_eq!(inspected.setup.state(), ProviderSetupState::Expired);
    assert!(!inspected.configuration.configuration_confirmed);
    assert!(!inspected.authentication.authorized);
    assert_eq!(
        harness
            .providers
            .get_setup(&actor, workspace.id(), setup.id())
            .await
            .unwrap()
            .state(),
        ProviderSetupState::Expired
    );
}

#[tokio::test]
async fn mcp_without_a_challenge_offers_explicit_bearer_without_fabricating_oauth() {
    // The well-known OAuth locations either hold nothing or sit behind the
    // credential the server asks for on every path.
    for well_known in [404, 401] {
        let harness = harness().await;
        let (actor, workspace) = workspace_owner(&harness, "user:mcp-no-challenge").await;
        let context = change_context(actor.clone(), 10, '5');
        let owner = workspace.id().clone();
        let server = mcp_server(TOKEN).await;
        Mock::given(method("POST"))
            .and(|request: &Request| !request.headers.contains_key("authorization"))
            .respond_with(ResponseTemplate::new(401))
            .with_priority(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(well_known))
            .mount(&server)
            .await;
        let setup = harness
            .providers
            .prepare_setup(&context, &owner, crate::tests::mcp_url(server.uri()), None)
            .await
            .unwrap_or_else(|error| panic!("well-known answers {well_known}: {error:?}"));
        let review = harness
            .providers
            .review_setup_configuration(&actor, &owner, setup.id())
            .await
            .unwrap();
        assert_eq!(
            review.authentication_methods,
            [coral_catalog::AuthenticationKind::Bearer],
            "well-known answers {well_known}"
        );
        assert!(review.document.unwrap().suggested.authentication.is_none());
        assert!(review.issuer.is_none());
        assert!(review.resource.is_none());
    }
}

#[tokio::test]
async fn stale_secret_submission_cannot_authorize_replacement_configuration() {
    let harness = harness().await;
    let (actor, workspace) = workspace_owner(&harness, "user:stale-secret-submit").await;
    let context = change_context(actor.clone(), 10, '6');
    let owner = workspace.id().clone();
    let server = MockServer::start().await;
    let setup = harness
        .providers
        .prepare_openapi_fixture(
            &context,
            workspace.id(),
            coral_catalog::OpenApiDocument::parse(&bearer_openapi(&server)).unwrap(),
        )
        .await
        .unwrap();
    let review = harness
        .providers
        .review_setup_configuration(&actor, &owner, setup.id())
        .await
        .unwrap();
    let mut values = review.confirmed.unwrap();
    values.authentication = Some(crate::configuration_tests::header_key("x-new-key"));
    values.credential_fields =
        crate::configuration_tests::presented(values.authentication.as_ref().unwrap());
    let changed = harness
        .providers
        .confirm_setup_configuration(&context, &owner, setup.id(), review.revision, values)
        .await
        .unwrap();
    assert!(matches!(
        harness
            .accounts
            .authorize_setup(
                &context,
                &owner,
                setup.id(),
                review.revision,
                coral_credentials::CredentialValues::token(Secret::new(TOKEN.into()).unwrap())
            )
            .await,
        Err(Error::EtagMismatch)
    ));
    assert!(
        !harness
            .providers
            .setup_authentication(&actor, &owner, setup.id(), UnixNanos::new(11))
            .await
            .unwrap()
            .authorized
    );
    let fresh = harness
        .accounts
        .authorize_setup(
            &context,
            &owner,
            setup.id(),
            changed.revision,
            // The replacement sends one key from the field the document's scheme names.
            field_values(&[("account", "newly-authorized-key")]),
        )
        .await
        .unwrap();
    assert!(fresh.authorized);
}

#[tokio::test]
async fn header_credentials_setup_seals_only_exactly_its_credential_fields() {
    let harness = harness().await;
    let (owner, workspace) = workspace_owner(&harness, "user:openapi-header-keys").await;
    let server = MockServer::start().await;
    let setup = harness
        .providers
        .prepare_openapi_fixture(
            &change_context(owner.clone(), 10, '2'),
            workspace.id(),
            crate::OpenApiDocument::parse(&header_keys_openapi(&server)).unwrap(),
        )
        .await
        .unwrap();
    let context = change_context(owner.clone(), 12, '3');
    for pairs in [
        &[("api_key_auth", "api")][..],
        &[
            ("api_key_auth", "api"),
            ("app_key_auth", "app"),
            ("spare", "extra"),
        ][..],
        &[("token", "bearer")][..],
    ] {
        assert!(
            matches!(
                harness
                    .accounts
                    .authorize_setup(&context, workspace.id(), setup.id(), 1, field_values(pairs))
                    .await,
                Err(Error::AccountInput)
            ),
            "{pairs:?} must not match the declared fields"
        );
    }
    let authorized = harness
        .accounts
        .authorize_setup(
            &context,
            workspace.id(),
            setup.id(),
            1,
            field_values(&[("api_key_auth", "api"), ("app_key_auth", "app")]),
        )
        .await
        .unwrap();
    assert!(authorized.authorized);
}

#[tokio::test]
async fn basic_auth_setup_refuses_a_username_with_a_colon() {
    let harness = harness().await;
    let (owner, workspace) = workspace_owner(&harness, "user:openapi-basic").await;
    let server = MockServer::start().await;
    let document = json!({
        "openapi": "3.1.0", "info": {"title": "Basic", "version": "1"},
        "servers": [{"url": server.uri()}],
        "security": [{"basicAuth": []}],
        "components": {"securitySchemes": {"basicAuth": {"type": "http", "scheme": "basic"}}},
        "paths": {"/data": {"get": {"operationId": "getData", "responses": {"200": {"description": "Data"}}}}}
    });
    let setup = harness
        .providers
        .prepare_openapi_fixture(
            &change_context(owner.clone(), 10, '2'),
            workspace.id(),
            crate::OpenApiDocument::parse(&document.to_string()).unwrap(),
        )
        .await
        .unwrap();
    let context = change_context(owner.clone(), 12, '3');
    // Basic splits the pair at its first colon, so the service would read another username.
    assert!(matches!(
        harness
            .accounts
            .authorize_setup(
                &context,
                workspace.id(),
                setup.id(),
                1,
                field_values(&[("password", "secret"), ("username", "person:other")]),
            )
            .await,
        Err(Error::AccountInput)
    ));
    let authorized = harness
        .accounts
        .authorize_setup(
            &context,
            workspace.id(),
            setup.id(),
            1,
            field_values(&[("password", "secret:with:colons"), ("username", "person")]),
        )
        .await
        .unwrap();
    assert!(authorized.authorized);
}

const TOKEN: &str = "setup-bearer-canary";
pub(super) const HOUR: i64 = 3_600_000_000_000;

fn envelope(request: &Request, result: &Value) -> ResponseTemplate {
    let request: Value = request.body_json().expect("json-rpc");
    ResponseTemplate::new(200).set_body_json(json!({
        "jsonrpc": "2.0", "id": request["id"], "result": result
    }))
}

pub(super) fn method_not_found(request: &Request) -> ResponseTemplate {
    let request: Value = request.body_json().expect("json-rpc");
    ResponseTemplate::new(200).set_body_json(json!({
        "jsonrpc": "2.0", "id": request["id"],
        "error": {"code": -32601, "message": "Method not found"}
    }))
}

/// An MCP server that lists one read-only tool once a bearer credential is presented.
pub(super) async fn mcp_server(token: &str) -> MockServer {
    let server = MockServer::start().await;
    let bearer = format!("Bearer {token}");
    Mock::given(method("POST"))
        .and(header("authorization", bearer.as_str()))
        .and(body_partial_json(json!({"method": "initialize"})))
        .respond_with(|request: &Request| {
            envelope(
                request,
                &json!({
                    "protocolVersion": "2025-11-25",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "fixture", "title": "Fixture MCP", "version": "1"}
                }),
            )
        })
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
            envelope(
                request,
                &json!({"tools": [{"name": "lookup", "inputSchema": {"type": "object"},
                                   "annotations": {"readOnlyHint": true}}]}),
            )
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
            ResponseTemplate::new(401)
                .insert_header("www-authenticate", "Bearer realm=\"fixture\""),
        )
        .mount(&server)
        .await;
    server
}

fn bearer_openapi(server: &MockServer) -> String {
    json!({
        "openapi": "3.1.0", "info": {"title": "Bearer", "version": "1"},
        "servers": [{"url": server.uri()}],
        "security": [{"bearer": []}],
        "components": {"securitySchemes": {"bearer": {"type": "http", "scheme": "bearer"}}},
        "paths": {"/data": {"get": {"operationId": "getData", "responses": {"200": {"description": "Data"}}}}}
    })
    .to_string()
}

fn oauth_openapi(server: &MockServer) -> String {
    json!({
        "openapi": "3.1.0", "info": {"title": "OAuth", "version": "1"},
        "servers": [{"url": server.uri()}],
        "security": [{"oauth": ["read"]}],
        "components": {"securitySchemes": {"oauth": {"type": "oauth2", "flows": {"authorizationCode": {
            "authorizationUrl": format!("{}/authorize", server.uri()),
            "tokenUrl": format!("{}/token", server.uri()),
            "scopes": {"read": "Read"}
        }}}}},
        "paths": {"/data": {"get": {"operationId": "getData", "responses": {"200": {"description": "Data"}}}}}
    })
    .to_string()
}

fn header_keys_openapi(server: &MockServer) -> String {
    json!({
        "openapi": "3.1.0", "info": {"title": "Header keys", "version": "1"},
        "servers": [{"url": server.uri()}],
        "security": [{"apiKeyAuth": [], "appKeyAuth": []}],
        "components": {"securitySchemes": {
            "apiKeyAuth": {"type": "apiKey", "in": "header", "name": "DD-API-KEY"},
            "appKeyAuth": {"type": "apiKey", "in": "header", "name": "DD-APPLICATION-KEY"}
        }},
        "paths": {"/data": {"get": {"operationId": "getData", "responses": {"200": {"description": "Data"}}}}}
    })
    .to_string()
}

pub(super) fn field_values(pairs: &[(&str, &str)]) -> CredentialValues {
    CredentialValues::new(
        pairs
            .iter()
            .map(|(name, value)| {
                (
                    (*name).to_string(),
                    Secret::new((*value).to_string()).unwrap(),
                )
            })
            .collect(),
    )
    .unwrap()
}

fn credential_free_openapi(server: &MockServer) -> String {
    json!({
        "openapi": "3.1.0", "info": {"title": "Open", "version": "1"},
        "servers": [{"url": server.uri()}],
        "paths": {"/data": {"get": {"operationId": "getData", "responses": {"200": {"description": "Data"}}}}}
    })
    .to_string()
}

pub(super) use crate::tests::Harness;

pub(super) async fn harness() -> Harness {
    Harness::new().await
}

pub(super) async fn workspace_owner(
    harness: &Harness,
    user: &str,
) -> (
    coral_workspace::AuthenticatedUser,
    coral_workspace::Workspace,
) {
    let owner = organization_user(harness.database.clone(), user, OrganizationRole::Member).await;
    let workspace = harness
        .workspaces
        .create(
            &change_context(owner.clone(), 1, '1'),
            WorkspaceDisplayName::parse("Setup").unwrap(),
        )
        .await
        .unwrap();
    (owner, workspace)
}

/// Resolves one Tool and selects the credential evidence an Invocation
/// by `principal` would carry.
pub(super) async fn credential_evidence(
    database: &coral_db::Database,
    workspace: &coral_workspace::WorkspaceId,
    namespace: &str,
    relative_path: &str,
    principal: &coral_workspace::Principal,
) -> Result<crate::account::CredentialEvidence, Error> {
    let mut tx = database.begin().await.unwrap();
    let target = crate::resolve_owner_tool_in_transaction(
        &mut tx,
        workspace,
        &format!("coral.providers.{namespace}.{relative_path}"),
    )
    .await?
    .expect("callable Tool");
    let evidence = crate::account::select_in_transaction(&mut tx, &target, principal)
        .await?
        .expect("route evidence");
    tx.commit().await.unwrap();
    Ok(evidence)
}

/// The credential values an Invocation by `principal` would send at `now`.
pub(super) async fn credential_for(
    harness: &Harness,
    workspace: &coral_workspace::WorkspaceId,
    provider: &crate::ProviderId,
    namespace: &str,
    relative_path: &str,
    principal: &coral_workspace::Principal,
    now: i64,
) -> Result<CredentialValues, Error> {
    let evidence = credential_evidence(
        &harness.database,
        workspace,
        namespace,
        relative_path,
        principal,
    )
    .await?;
    harness
        .accounts
        .credentials(workspace, provider, &evidence, UnixNanos::new(now))
        .await
}

pub(super) fn user_principal(
    user: &coral_workspace::AuthenticatedUser,
) -> coral_workspace::Principal {
    coral_workspace::Principal::from_parts(
        coral_workspace::PrincipalId::parse(user.user_id().as_str()).unwrap(),
        coral_workspace::PrincipalKind::User,
    )
}

#[tokio::test]
async fn openapi_url_source_is_pinned_once_and_publication_never_refetches() {
    let harness = harness().await;
    let (owner, workspace) = workspace_owner(&harness, "user:openapi-url").await;
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/openapi.json"))
        .respond_with(ResponseTemplate::new(200).set_body_string(credential_free_openapi(&server)))
        .expect(1)
        .mount(&server)
        .await;
    let scope = workspace.id().clone();
    let setup = harness
        .accounts
        .prepare_remote_fixture(
            &change_context(owner.clone(), 10, '2'),
            &scope,
            ProviderSetupSource::OpenApiUrl(format!("{}/openapi.json", server.uri())),
            None,
        )
        .await
        .expect("pin the fetched document");
    assert_eq!(setup.state(), ProviderSetupState::AwaitingConfiguration);
    let mut configuration = harness
        .providers
        .review_setup_configuration(&owner, &scope, setup.id())
        .await
        .unwrap()
        .document
        .unwrap()
        .suggested;
    configuration.authentication = Some(AuthenticationConfiguration::None);
    harness
        .providers
        .confirm_setup_configuration(
            &change_context(owner.clone(), 11, '2'),
            &scope,
            setup.id(),
            0,
            configuration,
        )
        .await
        .unwrap();
    assert_eq!(setup.input_kind(), crate::ProviderSetupInputKind::OpenApi);
    let authentication = harness
        .providers
        .setup_authentication(&owner, &scope, setup.id(), UnixNanos::new(11))
        .await
        .unwrap();
    assert_eq!(authentication.contract, ProviderCredentialContract::NONE);
    assert!(!authentication.authorized);
    assert_eq!(authentication.provisional_grant_id, None);
    let publication = harness
        .providers
        .publish_workspace_provider(
            &change_context(owner.clone(), 20, '3'),
            publication_request(
                workspace.id(),
                setup.id(),
                "open",
                CredentialRoute::None,
                "a0000000-0000-4000-8000-000000000001",
            ),
        )
        .await
        .unwrap()
        .skip_search();
    assert_eq!(publication.outcome(), ProviderPublicationOutcome::Succeeded);
    server.verify().await;
}

/// Tailscale serves its document only at `/api/v2?outputOpenapiSchema=true`.
#[tokio::test]
async fn openapi_url_source_keeps_the_query_that_selects_the_document() {
    let harness = harness().await;
    let (owner, workspace) = workspace_owner(&harness, "user:openapi-query").await;
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/v2"))
        .and(wiremock::matchers::query_param(
            "outputOpenapiSchema",
            "true",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_string(credential_free_openapi(&server)))
        .expect(1)
        .mount(&server)
        .await;
    let source = format!("{}/api/v2?outputOpenapiSchema=true", server.uri());
    let setup = harness
        .accounts
        .prepare_remote_fixture(
            &change_context(owner.clone(), 10, '2'),
            workspace.id(),
            ProviderSetupSource::OpenApiUrl(source.clone()),
            None,
        )
        .await
        .expect("pin the fetched document");
    assert_eq!(setup.state(), ProviderSetupState::AwaitingConfiguration);
    assert_eq!(setup.input_url(), Some(source.as_str()));
    server.verify().await;
}

/// Anthropic's SDKs publish their document only as `scripts/mock-spec.json.gz`.
#[tokio::test]
async fn openapi_url_source_unzips_a_gzipped_document() {
    let harness = harness().await;
    let (owner, workspace) = workspace_owner(&harness, "user:openapi-gzip").await;
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/openapi.json.gz"))
        .respond_with(
            ResponseTemplate::new(200).set_body_bytes(gzip(&credential_free_openapi(&server))),
        )
        .mount(&server)
        .await;
    let setup = harness
        .accounts
        .prepare_remote_fixture(
            &change_context(owner.clone(), 10, '2'),
            workspace.id(),
            ProviderSetupSource::OpenApiUrl(format!("{}/openapi.json.gz", server.uri())),
            None,
        )
        .await
        .expect("pin the unzipped document");
    assert_eq!(setup.state(), ProviderSetupState::AwaitingConfiguration);
    let suggested = harness
        .providers
        .review_setup_configuration(&owner, workspace.id(), setup.id())
        .await
        .unwrap()
        .document
        .expect("the unzipped text is an OpenAPI document")
        .suggested;
    assert_eq!(suggested.display_name, "Open");
}

fn gzip(text: &str) -> Vec<u8> {
    use std::io::Write as _;
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    encoder.write_all(text.as_bytes()).unwrap();
    encoder.finish().unwrap()
}

#[tokio::test]
async fn remote_openapi_accepts_a_32_mib_document() {
    let harness = harness().await;
    let (owner, workspace) = workspace_owner(&harness, "user:large-openapi-url").await;
    let server = MockServer::start().await;
    let mut document = credential_free_openapi(&server);
    document.extend(std::iter::repeat_n(' ', 32 * 1024 * 1024 - document.len()));
    Mock::given(method("GET"))
        .and(path("/large.json"))
        .respond_with(ResponseTemplate::new(200).set_body_string(document))
        .mount(&server)
        .await;
    let setup = harness
        .accounts
        .prepare_remote_fixture(
            &change_context(owner.clone(), 10, '2'),
            &workspace.id().clone(),
            ProviderSetupSource::OpenApiUrl(format!("{}/large.json", server.uri())),
            None,
        )
        .await
        .expect("the full 32 MiB document budget also applies to URL input");
    assert_eq!(setup.state(), ProviderSetupState::AwaitingConfiguration);
    let retained = harness
        .providers
        .get_setup(&owner, workspace.id(), setup.id())
        .await
        .unwrap();
    assert_eq!(retained, setup);
}

#[tokio::test]
async fn unsafe_input_urls_and_upstream_failures_are_safe_errors() {
    let harness = harness().await;
    let (owner, workspace) = workspace_owner(&harness, "user:unsafe-url").await;
    let scope = workspace.id().clone();
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/redirect"))
        .respond_with(ResponseTemplate::new(302).insert_header("location", "/openapi.json"))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/huge"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_string("x".repeat(crate::OPENAPI_DOCUMENT_MAX_BYTES + 1)),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/missing"))
        .respond_with(ResponseTemplate::new(404).set_body_string("body-canary"))
        .mount(&server)
        .await;
    for source in [
        "ftp://example.test/openapi.json".to_owned(),
        "https://user:secret-canary@example.test/openapi.json".to_owned(),
        "https://example.test/openapi.json#fragment".to_owned(),
        "not a url".to_owned(),
    ] {
        let error = harness
            .accounts
            .prepare_remote_fixture(
                &change_context(owner.clone(), 10, '2'),
                &scope,
                ProviderSetupSource::OpenApiUrl(source),
                None,
            )
            .await
            .expect_err("unsafe source");
        assert!(matches!(error, Error::AccountInput), "{error:?}");
        assert!(!format!("{error:?}").contains("secret-canary"));
    }
    for suffix in ["/redirect", "/huge", "/missing"] {
        let error = harness
            .accounts
            .prepare_remote_fixture(
                &change_context(owner.clone(), 10, '2'),
                &scope,
                ProviderSetupSource::OpenApiUrl(format!("{}{suffix}", server.uri())),
                None,
            )
            .await
            .expect_err("unavailable source");
        if suffix == "/huge" {
            assert!(
                matches!(
                    error,
                    Error::Catalog(coral_catalog::Error::OpenApiDocumentTooLarge)
                ),
                "oversized documents must not look like network failures: {error:?}"
            );
        } else {
            assert!(matches!(error, Error::InputUnavailable), "{error:?}");
        }
        assert!(!format!("{error:?}").contains("body-canary"));
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one journey asserts sealing, promotion, runtime resolution, consumption and leak safety"
)]
async fn mcp_bearer_source_seals_a_credential_that_publication_promotes_to_the_shared_account() {
    let harness = harness().await;
    let (owner, workspace) = workspace_owner(&harness, "user:mcp-bearer").await;
    let scope = workspace.id().clone();
    let server = mcp_server(TOKEN).await;
    let setup = harness
        .accounts
        .prepare_remote_fixture(
            &change_context(owner.clone(), 10, '2'),
            &scope,
            crate::tests::mcp_url(format!("{}/mcp", server.uri())),
            Some(Secret::new(TOKEN.into()).unwrap()),
        )
        .await
        .expect("authenticated discovery");
    assert_eq!(setup.state(), ProviderSetupState::Ready);
    assert_eq!(setup.input_kind(), crate::ProviderSetupInputKind::Mcp);
    let authentication = harness
        .providers
        .setup_authentication(&owner, &scope, setup.id(), UnixNanos::new(11))
        .await
        .unwrap();
    assert_eq!(
        authentication.contract.authentication(),
        &AuthenticationConfiguration::Bearer
    );
    assert!(authentication.authorized);
    let grant_id = authentication
        .provisional_grant_id
        .expect("reviewed provisional grant");
    assert_eq!(authentication.expires_at, Some(UnixNanos::new(10 + HOUR)));

    let publication = harness
        .providers
        .publish_workspace_provider(
            &change_context(owner.clone(), 20, '3'),
            publication_request(
                workspace.id(),
                setup.id(),
                "fixture",
                CredentialRoute::Fixed,
                "a0000000-0000-4000-8000-000000000002",
            )
            .with_account_grant(grant_id),
        )
        .await
        .unwrap()
        .skip_search();
    assert_eq!(publication.outcome(), ProviderPublicationOutcome::Succeeded);
    let published = publication.published_provider().unwrap();
    assert_eq!(
        published.access().credential_route(),
        CredentialRoute::Fixed
    );
    let stored = harness
        .accounts
        .get_account(
            &change_context(owner.clone(), 21, '4'),
            &scope,
            published.id(),
            &AccountScope::Shared,
        )
        .await
        .unwrap()
        .account
        .expect("promoted Account");
    assert_eq!(stored.id, grant_id);
    assert_eq!(stored.connected_at, Some(UnixNanos::new(20)));
    assert_eq!(stored.configured_by_user_id.as_ref(), Some(owner.user_id()));
    assert_eq!(stored.management_scope, scope);
    assert!(stored.can_manage);
    // The promoted credential is the one the normal runtime resolves.
    let secret = credential_for(
        &harness,
        workspace.id(),
        published.id(),
        "fixture",
        "lookup",
        &user_principal(&owner),
        30,
    )
    .await
    .expect("fixed route credential");
    assert_eq!(
        secret
            .get(coral_credentials::CredentialValues::TOKEN)
            .unwrap()
            .expose(),
        TOKEN
    );
    // Publication consumed the Setup and scrubbed the setup-scoped copy.
    let after = harness
        .providers
        .setup_authentication(&owner, &scope, setup.id(), UnixNanos::new(31))
        .await
        .unwrap();
    assert!(!after.authorized);
    assert!(matches!(
        harness
            .providers
            .get_setup(&owner, workspace.id(), setup.id())
            .await
            .unwrap()
            .state(),
        ProviderSetupState::Consumed(_)
    ));
    let events = harness
        .providers
        .list_lifecycle_events(&owner, workspace.id())
        .await
        .unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event.action() == LifecycleAction::AccountConnected)
            .count(),
        1
    );
    let safe = format!("{setup:?}{authentication:?}{after:?}{publication:?}{stored:?}{events:?}");
    assert!(!safe.contains(TOKEN));
    let requests = server.received_requests().await.unwrap();
    assert!(
        !requests.iter().any(|request| {
            request
                .body_json::<Value>()
                .is_ok_and(|body| body["method"] == "tools/call")
        }),
        "discovery never invokes a Tool"
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one journey verifies discovery discard, no implicit account, private evidence and no fallback"
)]
async fn caller_route_discards_discovery_credentials_without_creating_a_personal_account() {
    let harness = harness().await;
    let (owner, workspace) = workspace_owner(&harness, "user:mcp-caller").await;
    let scope = workspace.id().clone();
    let server = mcp_server(TOKEN).await;
    let setup = harness
        .accounts
        .prepare_remote_fixture(
            &change_context(owner.clone(), 10, '2'),
            &scope,
            crate::tests::mcp_url(format!("{}/mcp", server.uri())),
            Some(Secret::new(TOKEN.into()).unwrap()),
        )
        .await
        .unwrap();
    let publication = harness
        .providers
        .publish_workspace_provider(
            &change_context(owner.clone(), 20, '3'),
            publication_request(
                workspace.id(),
                setup.id(),
                "fixture",
                CredentialRoute::Caller,
                "a0000000-0000-4000-8000-000000000003",
            ),
        )
        .await
        .unwrap()
        .skip_search();
    assert_eq!(publication.outcome(), ProviderPublicationOutcome::Succeeded);
    let provider = publication.published_provider().unwrap().clone();
    assert!(matches!(
        credential_for(
            &harness,
            workspace.id(),
            provider.id(),
            "fixture",
            "lookup",
            &user_principal(&owner),
            30,
        )
        .await,
        Err(Error::AccountRequired)
    ));
    assert!(
        harness
            .accounts
            .get_account(
                &change_context(owner.clone(), 30, '4'),
                &scope,
                provider.id(),
                &AccountScope::User,
            )
            .await
            .unwrap()
            .account
            .is_none()
    );
    assert!(
        !harness
            .providers
            .setup_authentication(&owner, &scope, setup.id(), UnixNanos::new(30))
            .await
            .unwrap()
            .authorized
    );
    // Another User receives no discovery credential either; there is no fallback.
    let other = organization_user(
        harness.database.clone(),
        "user:mcp-caller-other",
        OrganizationRole::Member,
    )
    .await;
    harness
        .workspaces
        .set_membership(
            &change_context(owner.clone(), 40, '5'),
            workspace.id(),
            &other,
            coral_workspace::WorkspaceRole::Member,
        )
        .await
        .unwrap();
    assert!(matches!(
        credential_for(
            &harness,
            workspace.id(),
            provider.id(),
            "fixture",
            "lookup",
            &user_principal(&other),
            41
        )
        .await,
        Err(Error::AccountRequired)
    ));
    let events = harness
        .providers
        .list_lifecycle_events(&owner, workspace.id())
        .await
        .unwrap();
    let private = harness
        .accounts
        .list_user_lifecycle_events(&change_context(owner.clone(), 50, '6'), workspace.id())
        .await
        .unwrap();
    assert!(!private.iter().any(|event| matches!(
        event.action(),
        LifecycleAction::AccountAuthorizationStarted | LifecycleAction::AccountConnected
    )));
    assert!(!format!("{events:?}{private:?}").contains(TOKEN));
}

#[tokio::test]
async fn workspace_publication_promotes_the_exact_grant_to_the_shared_account() {
    let harness = harness().await;
    let owner = organization_user(
        harness.database.clone(),
        "user:org-mcp",
        OrganizationRole::Owner,
    )
    .await;
    let workspace = harness
        .workspaces
        .create(
            &change_context(owner.clone(), 9, '1'),
            WorkspaceDisplayName::parse("Shared").unwrap(),
        )
        .await
        .unwrap();
    let server = mcp_server(TOKEN).await;
    let setup = harness
        .accounts
        .prepare_remote_fixture(
            &change_context(owner.clone(), 10, '2'),
            &workspace.id().clone(),
            crate::tests::mcp_url(format!("{}/mcp", server.uri())),
            Some(Secret::new(TOKEN.into()).unwrap()),
        )
        .await
        .unwrap();
    let grant_id = harness
        .providers
        .setup_authentication(
            &owner,
            &workspace.id().clone(),
            setup.id(),
            UnixNanos::new(11),
        )
        .await
        .unwrap()
        .provisional_grant_id
        .unwrap();
    let publication = harness
        .providers
        .publish_workspace_provider(
            &change_context(owner.clone(), 20, '3'),
            WorkspaceProviderPublicationRequest::new(
                authorization_request(),
                workspace.id().clone(),
                setup.id().clone(),
                ProviderNamespace::parse("shared").unwrap(),
                CredentialRoute::Fixed,
            )
            .with_account_grant(grant_id),
        )
        .await
        .unwrap()
        .skip_search();
    assert_eq!(publication.outcome(), ProviderPublicationOutcome::Succeeded);
    let provider = publication.published_provider().unwrap().clone();
    let stored = harness
        .accounts
        .get_account(
            &change_context(owner.clone(), 21, '4'),
            &workspace.id().clone(),
            provider.id(),
            &AccountScope::Shared,
        )
        .await
        .unwrap()
        .account
        .expect("Organization-owned shared account");
    assert_eq!(stored.id, grant_id);
    assert_eq!(stored.management_scope, workspace.id().clone());
    assert!(stored.can_manage);
    let secret = credential_for(
        &harness,
        workspace.id(),
        provider.id(),
        "shared",
        "lookup",
        &user_principal(&owner),
        32,
    )
    .await
    .unwrap();
    assert_eq!(
        secret
            .get(coral_credentials::CredentialValues::TOKEN)
            .unwrap()
            .expose(),
        TOKEN
    );
    let events = harness
        .providers
        .list_lifecycle_events(&owner, workspace.id())
        .await
        .unwrap();
    assert!(!format!("{events:?}{publication:?}").contains(TOKEN));
}

#[tokio::test]
async fn route_none_with_a_sealed_credential_fails_publication_and_scrubs_it() {
    let harness = harness().await;
    let (owner, workspace) = workspace_owner(&harness, "user:mcp-none").await;
    let scope = workspace.id().clone();
    let server = mcp_server(TOKEN).await;
    let setup = harness
        .accounts
        .prepare_remote_fixture(
            &change_context(owner.clone(), 10, '2'),
            &scope,
            crate::tests::mcp_url(format!("{}/mcp", server.uri())),
            Some(Secret::new(TOKEN.into()).unwrap()),
        )
        .await
        .unwrap();
    assert!(
        harness
            .providers
            .setup_authentication(&owner, &scope, setup.id(), UnixNanos::new(11))
            .await
            .unwrap()
            .authorized
    );
    let publication = harness
        .providers
        .publish_workspace_provider(
            &change_context(owner.clone(), 20, '3'),
            publication_request(
                workspace.id(),
                setup.id(),
                "fixture",
                CredentialRoute::None,
                "a0000000-0000-4000-8000-000000000004",
            ),
        )
        .await
        .unwrap()
        .skip_search();
    assert_eq!(publication.outcome(), ProviderPublicationOutcome::Failed);
    assert_eq!(publication.diagnostic().unwrap().code(), "account_required");
    assert!(publication.published_provider().is_none());
    assert_eq!(
        harness
            .providers
            .listed_providers(&owner, &scope)
            .await
            .unwrap(),
        [] as [crate::Provider; 0]
    );
    let after = harness
        .providers
        .setup_authentication(&owner, &scope, setup.id(), UnixNanos::new(22))
        .await
        .unwrap();
    assert!(!after.authorized);
    assert!(matches!(
        harness
            .providers
            .get_setup(&owner, workspace.id(), setup.id())
            .await
            .unwrap()
            .state(),
        ProviderSetupState::Consumed(_)
    ));
}

/// A request to add a Provider from `document` under `route`.
fn program_setup_request(
    document: &str,
    route: CredentialRoute,
    choices: coral_catalog::ConfigurationChoices,
) -> crate::ProgramSetupRequest {
    crate::ProgramSetupRequest {
        source: ProviderSetupSource::OpenApiDocument(
            crate::OpenApiDocument::parse(document).unwrap(),
        ),
        purpose: crate::ProgramSetupPurpose::Add {
            namespace: ProviderNamespace::parse("weather").unwrap(),
            route,
            choices,
        },
    }
}

/// What the Program chooses for a Setup.
#[derive(Debug, Clone, Copy)]
enum Choices {
    /// Nothing: Coral confirms what the source suggests.
    None,
    /// A confidential OAuth application, whose secret only a person can give.
    ConfidentialApplication,
}

impl Choices {
    /// The choices for a Setup of `document`.
    async fn for_document(
        self,
        harness: &Harness,
        owner: &coral_workspace::AuthenticatedUser,
        scope: &coral_workspace::WorkspaceId,
        document: &str,
    ) -> coral_catalog::ConfigurationChoices {
        let mut choices = coral_catalog::ConfigurationChoices::default();
        if let Self::ConfidentialApplication = self {
            let setup = harness
                .providers
                .prepare_openapi_fixture(
                    &change_context(owner.clone(), 10, '1'),
                    scope,
                    crate::OpenApiDocument::parse(document).unwrap(),
                )
                .await
                .unwrap();
            let review = harness
                .providers
                .review_setup_configuration(owner, scope, setup.id())
                .await
                .unwrap();
            let application = coral_catalog::OAuthClientPolicy {
                bootstrap: coral_catalog::OAuthClientBootstrap::Manual,
                client_id: "weather-app".into(),
                authentication: coral_catalog::OAuthClientAuthenticationMethod::ClientSecretPost,
                pkce: coral_catalog::OAuthPkcePolicy::S256,
                authorization_parameters: std::collections::BTreeMap::new(),
            };
            choices.authentication = review
                .document
                .unwrap()
                .suggested
                .authentication
                .map(|method| method.with_oauth_client(&application));
            harness
                .providers
                .abandon_setup(scope, setup.id(), UnixNanos::new(10))
                .await
                .unwrap();
        }
        choices
    }
}

// Catches: a source that does not say how to sign in failing a Program that said
// it needs no credential, or a Setup that guesses a sign-in nobody chose.
#[tokio::test]
async fn a_source_that_does_not_say_how_to_sign_in_takes_the_programs_word() {
    let mut document = json!({
        "openapi": "3.1.0",
        "info": {"title": "Weather", "version": "1"},
        "servers": [{"url": "https://weather.example"}],
        "paths": {
            "/forecast": {"get": {
                "operationId": "getForecast",
                "responses": {"200": {"description": "Forecast"}},
            }},
        },
    });
    let silent = document.to_string();
    document["components"] = json!({
        "securitySchemes": {"bearer": {"type": "http", "scheme": "bearer"}},
    });
    let unused = document.to_string();
    let suggested = coral_catalog::ConfigurationChoices::default;
    let bearer = coral_catalog::ConfigurationChoices {
        authentication: Some(AuthenticationConfiguration::Bearer),
        ..suggested()
    };
    for (document, route, choices, expected) in [
        (
            &silent,
            CredentialRoute::None,
            suggested(),
            Some(AuthenticationConfiguration::None),
        ),
        (
            &silent,
            CredentialRoute::Fixed,
            bearer,
            Some(AuthenticationConfiguration::Bearer),
        ),
        (&silent, CredentialRoute::Fixed, suggested(), None),
        // The document names a sign-in, so "none" is likely a mistake.
        (&unused, CredentialRoute::None, suggested(), None),
    ] {
        let harness = harness().await;
        let (owner, workspace) = workspace_owner(&harness, "user:program-setup-silent").await;
        let prepared = harness
            .providers
            .prepare_program_setup(
                &change_context(owner.clone(), 11, '1'),
                workspace.id(),
                Some(&harness.accounts),
                program_setup_request(document, route, choices),
                std::future::pending(),
            )
            .await;
        match (prepared, expected) {
            (Ok(prepared), Some(expected)) => {
                let confirmed = harness
                    .providers
                    .review_setup_configuration(&owner, workspace.id(), &prepared.setup)
                    .await
                    .unwrap()
                    .confirmed
                    .unwrap();
                assert_eq!(confirmed.authentication, Some(expected), "{route:?}");
            }
            (
                Err(crate::ProgramSetupError::Configuration {
                    errors,
                    diagnostic: None,
                }),
                None,
            ) => {
                let [error] = errors.as_slice() else {
                    panic!("{route:?}: {errors:?}")
                };
                assert_eq!(error.field, "authentication", "{route:?}");
                assert_eq!(
                    error.message, "The source does not say how to sign in. Give `authentication`.",
                    "{route:?}"
                );
                let open = open_setups(&harness, &owner, workspace.id()).await;
                assert!(open.is_empty(), "{route:?}: {open:?}");
            }
            (other, expected) => panic!("{route:?}: {other:?}, expected {expected:?}"),
        }
        assert_eq!(publications(&harness, &owner, workspace.id()).await, 0);
    }
}

#[derive(Clone, Copy, Debug)]
enum RouteFitOutcome {
    Ok,
    SourceNeedsNoCredential,
    SourceNeedsCredential,
}

struct RouteFitCase<'a> {
    label: &'a str,
    document: &'a str,
    choice: Choices,
    route: CredentialRoute,
    expected: RouteFitOutcome,
}

async fn assert_program_setup_route_case(
    harness: &Harness,
    owner: &coral_workspace::AuthenticatedUser,
    index: usize,
    case: RouteFitCase<'_>,
) {
    let RouteFitCase {
        label,
        document,
        choice,
        route,
        expected,
    } = case;
    let workspace = harness
        .workspaces
        .create(
            &change_context(owner.clone(), 1, '1'),
            WorkspaceDisplayName::parse(&format!("Route {index}")).unwrap(),
        )
        .await
        .unwrap();
    let choices = choice
        .for_document(harness, owner, workspace.id(), document)
        .await;
    let prepared = harness
        .providers
        .prepare_program_setup(
            &change_context(owner.clone(), 11, '1'),
            workspace.id(),
            Some(&harness.accounts),
            program_setup_request(document, route, choices),
            std::future::pending(),
        )
        .await;

    let open = open_setups(harness, owner, workspace.id()).await;
    match expected {
        RouteFitOutcome::Ok => {
            let prepared = prepared.unwrap_or_else(|e| panic!("{label}: {e:?}"));
            assert_eq!(open, [prepared.setup], "{label}");
        }
        RouteFitOutcome::SourceNeedsNoCredential => {
            assert!(
                matches!(
                    prepared,
                    Err(crate::ProgramSetupError::SourceNeedsNoCredential)
                ),
                "{label}: {prepared:?}"
            );
            assert!(open.is_empty(), "{label}: {open:?}");
        }
        RouteFitOutcome::SourceNeedsCredential => {
            assert!(
                matches!(
                    prepared,
                    Err(crate::ProgramSetupError::SourceNeedsCredential)
                ),
                "{label}: {prepared:?}"
            );
            assert!(open.is_empty(), "{label}: {open:?}");
        }
    }
    assert_eq!(
        publications(harness, owner, workspace.id()).await,
        0,
        "{label}"
    );
}

#[tokio::test]
async fn a_program_setup_takes_only_a_route_that_suits_its_source() {
    let harness = harness().await;
    let server = MockServer::start().await;
    let owner = organization_user(
        harness.database.clone(),
        "user:program-setup-routes",
        OrganizationRole::Member,
    )
    .await;

    let free = crate::tests::CREDENTIAL_FREE_OPENAPI.to_owned();
    let bearer = bearer_openapi(&server);
    let oauth = oauth_openapi(&server);

    let cases = [
        (
            "free + none",
            &free,
            Choices::None,
            CredentialRoute::None,
            RouteFitOutcome::Ok,
        ),
        (
            "free + fixed",
            &free,
            Choices::None,
            CredentialRoute::Fixed,
            RouteFitOutcome::SourceNeedsNoCredential,
        ),
        (
            "free + caller",
            &free,
            Choices::None,
            CredentialRoute::Caller,
            RouteFitOutcome::SourceNeedsNoCredential,
        ),
        (
            "bearer + none",
            &bearer,
            Choices::None,
            CredentialRoute::None,
            RouteFitOutcome::SourceNeedsCredential,
        ),
        (
            "bearer + fixed",
            &bearer,
            Choices::None,
            CredentialRoute::Fixed,
            RouteFitOutcome::Ok,
        ),
        (
            "bearer + caller",
            &bearer,
            Choices::None,
            CredentialRoute::Caller,
            RouteFitOutcome::Ok,
        ),
        (
            "oauth + caller",
            &oauth,
            Choices::ConfidentialApplication,
            CredentialRoute::Caller,
            RouteFitOutcome::Ok,
        ),
    ];

    for (index, (label, document, choice, route, expected)) in cases.into_iter().enumerate() {
        assert_program_setup_route_case(
            &harness,
            &owner,
            index,
            RouteFitCase {
                label,
                document,
                choice,
                route,
                expected,
            },
        )
        .await;
    }
}

/// Every Setup in the Workspace still open, from its creation evidence.
async fn open_setups(
    harness: &Harness,
    owner: &coral_workspace::AuthenticatedUser,
    scope: &coral_workspace::WorkspaceId,
) -> Vec<crate::ProviderSetupId> {
    let events = harness
        .providers
        .list_lifecycle_events(owner, scope)
        .await
        .unwrap();
    let mut open = Vec::new();
    for event in events {
        if event.action() == crate::LifecycleAction::SetupCreated {
            let id = crate::ProviderSetupId::parse(event.target_id()).unwrap();
            let setup = harness
                .providers
                .get_setup(owner, scope, &id)
                .await
                .unwrap();
            if setup.state().is_open() {
                open.push(id);
            }
        }
    }
    open
}

/// How many Publications the Workspace's evidence records.
async fn publications(
    harness: &Harness,
    owner: &coral_workspace::AuthenticatedUser,
    scope: &coral_workspace::WorkspaceId,
) -> usize {
    harness
        .providers
        .list_lifecycle_events(owner, scope)
        .await
        .unwrap()
        .iter()
        .filter(|event| event.action() == crate::LifecycleAction::PublicationCompleted)
        .count()
}

// Catches: a namespace in use or a Run that stops reaching a fetch or a Setup,
// or a stop that is ignored while nothing exists to end.
#[tokio::test]
async fn a_program_setup_fails_before_any_fetch_or_setup() {
    let harness = harness().await;
    let (owner, workspace) = workspace_owner(&harness, "user:program-setup-early").await;
    let context = change_context(owner.clone(), 11, '1');
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/openapi.json"))
        .respond_with(
            ResponseTemplate::new(200).set_body_string(crate::tests::CREDENTIAL_FREE_OPENAPI),
        )
        .mount(&server)
        .await;
    let request = |namespace: &str| crate::ProgramSetupRequest {
        source: ProviderSetupSource::OpenApiUrl(format!("{}/openapi.json", server.uri())),
        purpose: crate::ProgramSetupPurpose::Add {
            namespace: ProviderNamespace::parse(namespace).unwrap(),
            route: CredentialRoute::None,
            choices: coral_catalog::ConfigurationChoices::default(),
        },
    };
    let taken = harness
        .providers
        .prepare_openapi_fixture(
            &context,
            workspace.id(),
            crate::OpenApiDocument::parse(crate::tests::CREDENTIAL_FREE_OPENAPI).unwrap(),
        )
        .await
        .unwrap();
    harness
        .providers
        .publish_workspace_provider(
            &context,
            publication_request(
                workspace.id(),
                taken.id(),
                "taken",
                CredentialRoute::None,
                "00000000-0000-4000-8000-000000000001",
            ),
        )
        .await
        .unwrap()
        .skip_search();
    let published = publications(&harness, &owner, workspace.id()).await;

    let in_use = harness
        .providers
        .prepare_program_setup(
            &context,
            workspace.id(),
            None,
            request("taken"),
            std::future::pending(),
        )
        .await;
    assert!(
        matches!(in_use, Err(crate::ProgramSetupError::NamespaceInUse)),
        "{in_use:?}"
    );

    let stopped = harness
        .providers
        .prepare_program_setup(
            &context,
            workspace.id(),
            None,
            request("weather"),
            std::future::ready(()),
        )
        .await;
    assert!(
        matches!(stopped, Err(crate::ProgramSetupError::Stopped)),
        "{stopped:?}"
    );

    assert!(server.received_requests().await.unwrap().is_empty());
    assert_eq!(
        open_setups(&harness, &owner, workspace.id()).await,
        [] as [crate::ProviderSetupId; 0]
    );
    assert_eq!(
        publications(&harness, &owner, workspace.id()).await,
        published
    );
}

/// Why a Setup in [`a_program_setup_that_cannot_be_finished_ends`] ends.
#[derive(Debug, Clone, Copy)]
enum Ends {
    /// The Program's choices do not suit the source.
    Configuration,
    /// Coral cannot build a Provider from the source.
    Source,
    /// Nobody can sign in, for want of an OAuth application.
    OAuthApplicationMissing,
}

// Catches: a configuration the source cannot take, a source that yields no
// configuration, or a sign-in with no OAuth application leaving its Setup open
// though nobody will finish it, with or without accounts to register an
// application.
#[tokio::test]
async fn a_program_setup_that_cannot_be_finished_ends() {
    let server = MockServer::start().await;
    let oauth = oauth_openapi(&server);
    let unbuildable = json!({
        "openapi": "3.1.0",
        "info": {"title": "Weather", "version": "1"},
        "servers": [{"url": "https://weather.example"}],
        "paths": {
            "/a": {"get": {"operationId": "same", "responses": {"200": {"description": "A"}}}},
            "/b": {"get": {"operationId": "same", "responses": {"200": {"description": "B"}}}},
        },
    })
    .to_string();
    let unnamed = coral_catalog::ConfigurationChoices {
        display_name: Some(" ".into()),
        ..coral_catalog::ConfigurationChoices::default()
    };
    let suggested = coral_catalog::ConfigurationChoices::default;
    for (document, route, choices, with_accounts, ends) in [
        (
            crate::tests::CREDENTIAL_FREE_OPENAPI,
            CredentialRoute::None,
            unnamed,
            true,
            Ends::Configuration,
        ),
        (
            unbuildable.as_str(),
            CredentialRoute::None,
            suggested(),
            true,
            Ends::Source,
        ),
        (
            oauth.as_str(),
            CredentialRoute::Fixed,
            suggested(),
            true,
            Ends::OAuthApplicationMissing,
        ),
        (
            oauth.as_str(),
            CredentialRoute::Fixed,
            suggested(),
            false,
            Ends::OAuthApplicationMissing,
        ),
    ] {
        let harness = harness().await;
        let (owner, workspace) = workspace_owner(&harness, "user:program-setup-ends").await;
        let prepared = harness
            .providers
            .prepare_program_setup(
                &change_context(owner.clone(), 11, '1'),
                workspace.id(),
                with_accounts.then_some(&harness.accounts),
                program_setup_request(document, route, choices),
                std::future::pending(),
            )
            .await;
        match (ends, prepared) {
            (Ends::Configuration, Err(crate::ProgramSetupError::Configuration { errors, .. })) => {
                assert_eq!(
                    errors
                        .iter()
                        .map(|error| error.field.as_str())
                        .collect::<Vec<_>>(),
                    ["display_name"]
                );
            }
            (Ends::Source, Err(crate::ProgramSetupError::Configuration { errors, diagnostic })) => {
                assert!(errors.is_empty(), "{errors:?}");
                assert_eq!(diagnostic.as_deref(), Some("duplicate_tool_key"));
            }
            (
                Ends::OAuthApplicationMissing,
                Err(crate::ProgramSetupError::OAuthApplicationMissing),
            ) => {}
            (ends, other) => panic!("{ends:?}: {other:?}"),
        }
        let open = open_setups(&harness, &owner, workspace.id()).await;
        assert!(open.is_empty(), "{ends:?}: {open:?}");
        assert_eq!(publications(&harness, &owner, workspace.id()).await, 0);
    }
}

/// A Provider published from `document` under `route`, for an update to start from.
async fn published_for_update(
    harness: &Harness,
    context: &coral_workspace::ChangeContext,
    scope: &coral_workspace::WorkspaceId,
    document: &str,
    route: CredentialRoute,
) -> crate::Provider {
    let setup = harness
        .providers
        .prepare_openapi_fixture(
            context,
            scope,
            crate::OpenApiDocument::parse(document).unwrap(),
        )
        .await
        .unwrap();
    harness
        .providers
        .publish_workspace_provider(
            context,
            publication_request(
                scope,
                setup.id(),
                "weather",
                route,
                "00000000-0000-4000-8000-000000000002",
            ),
        )
        .await
        .unwrap()
        .skip_search()
        .published_provider()
        .expect("a published Provider")
        .clone()
}

/// An Update of `provider` that reads `source`.
fn update_request(
    provider: &crate::ProviderId,
    source: ProviderSetupSource,
    route: Option<CredentialRoute>,
    patch: coral_catalog::ConfigurationPatch,
) -> crate::ProgramSetupRequest {
    crate::ProgramSetupRequest {
        source,
        purpose: crate::ProgramSetupPurpose::Update {
            provider: provider.clone(),
            route,
            patch,
        },
    }
}

// Catches: an update that starts from what the source suggests instead of the
// saved configuration, one that checks a route the Program never sent, or one
// that hides a change that breaks access.
#[tokio::test]
async fn an_update_starts_from_the_saved_configuration() {
    let server = MockServer::start().await;
    let open = credential_free_openapi(&server);
    let bearer = bearer_openapi(&server);
    let harness = harness().await;
    let (owner, workspace) = workspace_owner(&harness, "user:program-update").await;
    let context = change_context(owner.clone(), 11, '1');
    let provider = published_for_update(
        &harness,
        &context,
        workspace.id(),
        &open,
        CredentialRoute::None,
    )
    .await;
    let renamed = coral_catalog::ConfigurationPatch {
        display_name: Some("Forecasts".into()),
        ..coral_catalog::ConfigurationPatch::default()
    };

    let kept = harness
        .providers
        .prepare_program_setup(
            &context,
            workspace.id(),
            None,
            update_request(
                provider.id(),
                ProviderSetupSource::Current,
                None,
                renamed.clone(),
            ),
            std::future::pending(),
        )
        .await
        .unwrap();
    let review = harness
        .providers
        .review_setup_configuration(&owner, workspace.id(), &kept.setup)
        .await
        .unwrap();
    assert_eq!(review.confirmed.unwrap().display_name, "Forecasts");
    assert!(!kept.interrupts_access);

    let open = open_setups(&harness, &owner, workspace.id()).await;
    let unsuited = harness
        .providers
        .prepare_program_setup(
            &context,
            workspace.id(),
            None,
            update_request(
                provider.id(),
                ProviderSetupSource::Current,
                Some(CredentialRoute::Fixed),
                renamed,
            ),
            std::future::pending(),
        )
        .await;
    assert!(
        matches!(
            unsuited,
            Err(crate::ProgramSetupError::SourceNeedsNoCredential)
        ),
        "{unsuited:?}"
    );
    assert_eq!(open_setups(&harness, &owner, workspace.id()).await, open);
    assert_eq!(
        harness
            .providers
            .inspect_provider(&owner, workspace.id(), provider.id())
            .await
            .unwrap()
            .etag(),
        provider.etag()
    );

    // A saved configuration that sends no credential cannot call a source
    // that now needs one.
    let interrupting = harness
        .providers
        .prepare_program_setup(
            &context,
            workspace.id(),
            None,
            update_request(
                provider.id(),
                ProviderSetupSource::OpenApiDocument(
                    crate::OpenApiDocument::parse(&bearer).unwrap(),
                ),
                Some(CredentialRoute::Fixed),
                coral_catalog::ConfigurationPatch {
                    authentication: Some(AuthenticationConfiguration::Bearer),
                    ..coral_catalog::ConfigurationPatch::default()
                },
            ),
            std::future::pending(),
        )
        .await
        .unwrap();
    assert!(interrupting.interrupts_access);
}

// Catches: an update of a Provider nobody holds preparing a Setup.
#[tokio::test]
async fn an_update_of_an_absent_provider_prepares_nothing() {
    let harness = harness().await;
    let (owner, workspace) = workspace_owner(&harness, "user:program-update-absent").await;
    let absent = crate::ProviderId::parse("00000000-0000-4000-8000-000000000003").unwrap();

    let prepared = harness
        .providers
        .prepare_program_setup(
            &change_context(owner.clone(), 11, '1'),
            workspace.id(),
            None,
            update_request(
                &absent,
                ProviderSetupSource::Current,
                None,
                coral_catalog::ConfigurationPatch::default(),
            ),
            std::future::pending(),
        )
        .await;

    assert!(
        matches!(
            prepared,
            Err(crate::ProgramSetupError::Provider(Error::ProviderNotFound))
        ),
        "{prepared:?}"
    );
    assert_eq!(
        open_setups(&harness, &owner, workspace.id()).await,
        [] as [crate::ProviderSetupId; 0]
    );
}

// Catches: a failure after the Setup exists leaving it open, or an update that
// goes on without the configuration it starts from.
#[tokio::test]
async fn an_update_with_no_saved_configuration_ends_its_setup() {
    let harness = harness().await;
    let (owner, workspace) = workspace_owner(&harness, "user:program-update-corrupt").await;
    let context = change_context(owner.clone(), 11, '1');
    let document = crate::tests::CREDENTIAL_FREE_OPENAPI;
    let provider = published_for_update(
        &harness,
        &context,
        workspace.id(),
        document,
        CredentialRoute::None,
    )
    .await;
    harness
        .fixture
        .execute_fixture_sql("UPDATE provider_generations SET configuration = NULL")
        .await
        .unwrap();

    let prepared = harness
        .providers
        .prepare_program_setup(
            &context,
            workspace.id(),
            None,
            update_request(
                provider.id(),
                ProviderSetupSource::OpenApiDocument(
                    crate::OpenApiDocument::parse(document).unwrap(),
                ),
                None,
                coral_catalog::ConfigurationPatch::default(),
            ),
            std::future::pending(),
        )
        .await;

    assert!(
        matches!(
            prepared,
            Err(crate::ProgramSetupError::Provider(Error::CorruptData(_)))
        ),
        "{prepared:?}"
    );
    assert_eq!(
        open_setups(&harness, &owner, workspace.id()).await,
        [] as [crate::ProviderSetupId; 0]
    );
    assert_eq!(
        harness
            .providers
            .inspect_provider(&owner, workspace.id(), provider.id())
            .await
            .unwrap()
            .etag(),
        provider.etag()
    );
}

// Catches: an update of an MCP Provider that keeps the saved server when its
// new source reports another.
#[tokio::test]
async fn an_mcp_update_takes_the_server_it_reads() {
    let harness = harness().await;
    let (owner, workspace) = workspace_owner(&harness, "user:program-update-mcp").await;
    let context = change_context(owner.clone(), 11, '1');
    let source = |server: &MockServer| ProviderSetupSource::McpUrl {
        url: server.uri(),
        request_headers: std::collections::BTreeMap::from([("x-tenant".into(), "one".into())]),
    };
    let saved = MockServer::start().await;
    anonymous_catalog(&saved, "one", "lookup").await;
    let setup = harness
        .providers
        .prepare_setup(&context, workspace.id(), source(&saved), None)
        .await
        .unwrap();
    let suggested = harness
        .providers
        .review_setup_configuration(&owner, workspace.id(), setup.id())
        .await
        .unwrap()
        .document
        .unwrap()
        .suggested;
    harness
        .providers
        .confirm_setup_configuration(&context, workspace.id(), setup.id(), 0, suggested)
        .await
        .unwrap();
    let published = harness
        .providers
        .publish_workspace_provider(
            &context,
            publication_request(
                workspace.id(),
                setup.id(),
                "anonymous",
                CredentialRoute::None,
                "00000000-0000-4000-8000-000000000004",
            ),
        )
        .await
        .unwrap()
        .skip_search();
    let provider = published
        .published_provider()
        .expect("a published Provider");
    let moved = MockServer::start().await;
    anonymous_catalog(&moved, "one", "lookup").await;

    let prepared = harness
        .providers
        .prepare_program_setup(
            &context,
            workspace.id(),
            None,
            update_request(
                provider.id(),
                source(&moved),
                None,
                coral_catalog::ConfigurationPatch::default(),
            ),
            std::future::pending(),
        )
        .await
        .unwrap();

    let confirmed = harness
        .providers
        .review_setup_configuration(&owner, workspace.id(), &prepared.setup)
        .await
        .unwrap()
        .confirmed
        .unwrap();
    assert_eq!(
        confirmed.servers,
        std::collections::BTreeMap::from([(
            "#/servers".into(),
            coral_catalog::ServerSelection::Custom {
                url: format!("{}/", moved.uri()),
            },
        )])
    );
}

#[tokio::test]
async fn expired_setup_credential_fails_publication_and_creates_no_account() {
    let harness = harness().await;
    let (owner, workspace) = workspace_owner(&harness, "user:mcp-expired").await;
    let scope = workspace.id().clone();
    let server = mcp_server(TOKEN).await;
    let setup = harness
        .accounts
        .prepare_remote_fixture(
            &change_context(owner.clone(), 10, '2'),
            &scope,
            crate::tests::mcp_url(format!("{}/mcp", server.uri())),
            Some(Secret::new(TOKEN.into()).unwrap()),
        )
        .await
        .unwrap();
    let grant_id = harness
        .providers
        .setup_authentication(&owner, &scope, setup.id(), UnixNanos::new(11))
        .await
        .unwrap()
        .provisional_grant_id
        .unwrap();
    assert!(
        !harness
            .providers
            .setup_authentication(&owner, &scope, setup.id(), UnixNanos::new(10 + HOUR))
            .await
            .unwrap()
            .authorized
    );
    // The read past the deadline scrubbed the sealed material and recorded it.
    let events = harness
        .providers
        .list_lifecycle_events(&owner, workspace.id())
        .await
        .unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event.action() == LifecycleAction::SetupExpired)
            .count(),
        1
    );
    let publication = harness
        .providers
        .publish_workspace_provider(
            &change_context(owner.clone(), 10 + HOUR, '3'),
            publication_request(
                workspace.id(),
                setup.id(),
                "fixture",
                CredentialRoute::Fixed,
                "a0000000-0000-4000-8000-000000000005",
            )
            .with_account_grant(grant_id),
        )
        .await;
    // The read past the deadline expired the Setup, so it publishes nothing.
    assert!(
        matches!(publication, Err(Error::ProviderSetupNotReady)),
        "{publication:?}"
    );
    assert_eq!(
        harness
            .providers
            .listed_providers(&owner, &scope)
            .await
            .unwrap(),
        [] as [crate::Provider; 0]
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one secret-entry journey checks ownership, exact revision, promotion and expiry"
)]
async fn secret_entry_authorizes_an_openapi_bearer_setup_for_its_configuring_user_only() {
    let harness = harness().await;
    let (owner, workspace) = workspace_owner(&harness, "user:openapi-bearer").await;
    let scope = workspace.id().clone();
    let server = MockServer::start().await;
    let setup = harness
        .providers
        .prepare_openapi_fixture(
            &change_context(owner.clone(), 10, '2'),
            workspace.id(),
            crate::OpenApiDocument::parse(&bearer_openapi(&server)).unwrap(),
        )
        .await
        .unwrap();
    let before = harness
        .providers
        .setup_authentication(&owner, &scope, setup.id(), UnixNanos::new(11))
        .await
        .unwrap();
    assert_eq!(
        before.contract.authentication(),
        &AuthenticationConfiguration::Bearer
    );
    assert!(!before.authorized);
    let authorized = harness
        .accounts
        .authorize_setup(
            &change_context(owner.clone(), 12 + 50 * 60_000_000_000, '3'),
            &scope,
            setup.id(),
            1,
            coral_credentials::CredentialValues::token(Secret::new(TOKEN.into()).unwrap()),
        )
        .await
        .unwrap();
    assert!(authorized.authorized);
    assert_eq!(
        authorized.expires_at,
        Some(UnixNanos::new(10 + HOUR)),
        "the deadline runs from Setup creation, not from secret entry"
    );
    let grant_id = authorized.provisional_grant_id.unwrap();
    // Past the Setup deadline nothing can be sealed any more.
    assert!(matches!(
        harness
            .accounts
            .authorize_setup(
                &change_context(owner.clone(), 10 + HOUR, '3'),
                &scope,
                setup.id(),
                1,
                coral_credentials::CredentialValues::token(Secret::new(TOKEN.into()).unwrap()),
            )
            .await,
        Err(Error::ProviderSetupNotApplicable)
    ));
    // Only the User who started a Setup acts on it. To a second Owner it does
    // not exist, so they cannot read, replace, end or promote its secret.
    let other = organization_user(
        harness.database.clone(),
        "user:openapi-bearer-owner",
        OrganizationRole::Owner,
    )
    .await;
    crate::tests::join_as_owner(&harness.workspaces, &other, &scope).await;
    let events_before = harness
        .providers
        .list_lifecycle_events(&owner, &scope)
        .await
        .unwrap();
    let review = harness
        .providers
        .review_setup_configuration(&owner, &scope, setup.id())
        .await
        .unwrap();
    let as_other = || change_context(other.clone(), 14, '4');
    let canary = || CredentialValues::token(Secret::new("other-canary".into()).unwrap());
    let client =
        || crate::SetupOAuthClient::new("https://reef.example/callback".into(), None).unwrap();
    let refusals: [(&str, Result<(), Error>); 11] = [
        (
            "get",
            harness
                .providers
                .get_setup(&other, &scope, setup.id())
                .await
                .map(drop),
        ),
        (
            "review",
            harness
                .providers
                .review_setup_configuration(&other, &scope, setup.id())
                .await
                .map(drop),
        ),
        (
            "inspect",
            harness
                .providers
                .inspect_setup(&other, &scope, setup.id(), UnixNanos::new(13))
                .await
                .map(drop),
        ),
        (
            "confirm",
            harness
                .providers
                .confirm_setup_configuration(
                    &as_other(),
                    &scope,
                    setup.id(),
                    review.revision,
                    review.confirmed.clone().unwrap(),
                )
                .await
                .map(drop),
        ),
        (
            "automatic client",
            harness
                .accounts
                .setup_automatic_client_available(&other, &scope, setup.id())
                .await
                .map(drop),
        ),
        (
            "authorize",
            harness
                .accounts
                .authorize_setup(&as_other(), &scope, setup.id(), 1, canary())
                .await
                .map(drop),
        ),
        (
            "start sign-in",
            harness
                .accounts
                .start_setup_authorization(
                    &as_other(),
                    &scope,
                    setup.id(),
                    review.revision,
                    client(),
                )
                .await
                .map(drop),
        ),
        (
            "retry discovery",
            harness
                .accounts
                .retry_setup_discovery(&as_other(), &scope, setup.id())
                .await
                .map(drop),
        ),
        (
            "discover with account",
            harness
                .accounts
                .discover_setup_with_account(&as_other(), &scope, setup.id(), review.revision)
                .await
                .map(drop),
        ),
        (
            "cancel",
            harness
                .accounts
                .cancel_setup(&as_other(), &scope, setup.id())
                .await
                .map(drop),
        ),
        (
            "publish",
            harness
                .providers
                .publish_workspace_provider(
                    &as_other(),
                    publication_request(
                        workspace.id(),
                        setup.id(),
                        "bearer",
                        CredentialRoute::Fixed,
                        "a0000000-0000-4000-8000-000000000007",
                    )
                    .with_account_grant(grant_id),
                )
                .await
                .map(drop),
        ),
    ];
    for (action, refused) in refusals {
        assert!(
            matches!(refused, Err(Error::ProviderSetupNotFound)),
            "{action}: {refused:?}"
        );
        assert!(!format!("{refused:?}").contains(TOKEN), "{action}");
    }
    assert!(!format!("{authorized:?}").contains(TOKEN));
    // The refusals changed nothing: the configuring User still holds the sign-in.
    let kept = harness
        .providers
        .setup_authentication(&owner, &scope, setup.id(), UnixNanos::new(16))
        .await
        .unwrap();
    assert!(kept.authorized);
    assert_eq!(kept.provisional_grant_id, Some(grant_id));
    assert_eq!(
        harness
            .providers
            .list_lifecycle_events(&owner, &scope)
            .await
            .unwrap(),
        events_before
    );
    // Nor did the refused publication record its request: the configuring
    // User publishes with the same one.
    let published = harness
        .providers
        .publish_workspace_provider(
            &change_context(owner.clone(), 13 + 50 * 60_000_000_000, '5'),
            publication_request(
                workspace.id(),
                setup.id(),
                "bearer",
                CredentialRoute::Fixed,
                "a0000000-0000-4000-8000-000000000007",
            )
            .with_account_grant(grant_id),
        )
        .await
        .unwrap()
        .skip_search();
    assert_eq!(
        published.outcome(),
        ProviderPublicationOutcome::Succeeded,
        "{:?}",
        published.diagnostic()
    );
}

#[tokio::test]
async fn secret_entry_rejects_credential_free_and_oauth_contracts() {
    let harness = harness().await;
    let (owner, workspace) = workspace_owner(&harness, "user:secret-shape").await;
    let scope = workspace.id().clone();
    let server = MockServer::start().await;
    let oauth = oauth_openapi(&server);
    for (document, contract) in [
        (credential_free_openapi(&server), "credential-free"),
        (oauth, "OAuth"),
    ] {
        let setup = harness
            .providers
            .prepare_openapi_fixture(
                &change_context(owner.clone(), 10, '2'),
                workspace.id(),
                crate::OpenApiDocument::parse(&document).unwrap(),
            )
            .await
            .unwrap();
        let before = harness
            .providers
            .setup_authentication(&owner, &scope, setup.id(), UnixNanos::new(11))
            .await
            .unwrap();
        assert!(
            matches!(
                harness
                    .accounts
                    .authorize_setup(
                        &change_context(owner.clone(), 12, '3'),
                        &scope,
                        setup.id(),
                        1,
                        coral_credentials::CredentialValues::token(
                            Secret::new(TOKEN.into()).unwrap()
                        ),
                    )
                    .await,
                Err(Error::AccountInput)
            ),
            "{contract}"
        );
        assert_eq!(
            harness
                .providers
                .setup_authentication(&owner, &scope, setup.id(), UnixNanos::new(11))
                .await
                .unwrap(),
            before,
            "a refused {contract} secret changes nothing"
        );
    }
}

#[tokio::test]
async fn publication_replay_returns_the_committed_result_without_a_second_account() {
    let harness = harness().await;
    let (owner, workspace) = workspace_owner(&harness, "user:mcp-replay").await;
    let scope = workspace.id().clone();
    let server = mcp_server(TOKEN).await;
    let setup = harness
        .accounts
        .prepare_remote_fixture(
            &change_context(owner.clone(), 10, '2'),
            &scope,
            crate::tests::mcp_url(format!("{}/mcp", server.uri())),
            Some(Secret::new(TOKEN.into()).unwrap()),
        )
        .await
        .unwrap();
    let grant_id = harness
        .providers
        .setup_authentication(&owner, &scope, setup.id(), UnixNanos::new(11))
        .await
        .unwrap()
        .provisional_grant_id
        .unwrap();
    let publication_request = publication_request(
        workspace.id(),
        setup.id(),
        "fixture",
        CredentialRoute::Fixed,
        "a0000000-0000-4000-8000-000000000007",
    )
    .with_account_grant(grant_id);
    let first = harness
        .providers
        .publish_workspace_provider(
            &change_context(owner.clone(), 20, '3'),
            publication_request.clone(),
        )
        .await
        .unwrap()
        .skip_search();
    let replay = harness
        .providers
        .publish_workspace_provider(&change_context(owner.clone(), 25, '4'), publication_request)
        .await
        .unwrap()
        .skip_search();
    assert_eq!(first, replay);
    let events = harness
        .providers
        .list_lifecycle_events(&owner, workspace.id())
        .await
        .unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event.action() == LifecycleAction::AccountConnected)
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event.action() == LifecycleAction::PublicationCompleted)
            .count(),
        1
    );
}

#[tokio::test]
async fn compatible_regeneration_discards_temporary_credentials_without_reconnecting() {
    let harness = harness().await;
    let (owner, workspace) = workspace_owner(&harness, "user:mcp-regenerate").await;
    let scope = workspace.id().clone();
    let server = mcp_server(TOKEN).await;
    let first = harness
        .accounts
        .prepare_remote_fixture(
            &change_context(owner.clone(), 10, '2'),
            &scope,
            crate::tests::mcp_url(format!("{}/mcp", server.uri())),
            Some(Secret::new(TOKEN.into()).unwrap()),
        )
        .await
        .unwrap();
    let grant_id = harness
        .providers
        .setup_authentication(&owner, &scope, first.id(), UnixNanos::new(11))
        .await
        .unwrap()
        .provisional_grant_id
        .unwrap();
    let provider = harness
        .providers
        .publish_workspace_provider(
            &change_context(owner.clone(), 20, '3'),
            publication_request(
                workspace.id(),
                first.id(),
                "fixture",
                CredentialRoute::Fixed,
                "a0000000-0000-4000-8000-000000000008",
            )
            .with_account_grant(grant_id),
        )
        .await
        .unwrap()
        .skip_search()
        .published_provider()
        .unwrap()
        .clone();
    let second = harness
        .accounts
        .prepare_remote_fixture(
            &change_context(owner.clone(), 30, '4'),
            &scope,
            crate::tests::mcp_url(format!("{}/mcp", server.uri())),
            Some(Secret::new(TOKEN.into()).unwrap()),
        )
        .await
        .unwrap();
    let result = harness
        .providers
        .regenerate_provider(
            &change_context(owner.clone(), 40, '5'),
            &IfMatch::any(),
            ProviderRegenerationRequest::new(
                ManagementRequestId::parse("a0000000-0000-4000-8000-000000000009").unwrap(),
                scope.clone(),
                provider.id().clone(),
                second.id().clone(),
                1,
            ),
        )
        .await
        .unwrap()
        .skip_search();
    assert_eq!(result.outcome(), ProviderPublicationOutcome::Succeeded);
    assert!(
        !harness
            .providers
            .setup_authentication(&owner, &scope, second.id(), UnixNanos::new(41))
            .await
            .unwrap()
            .authorized
    );
    let account = harness
        .accounts
        .get_account(
            &change_context(owner, 41, '6'),
            &scope,
            provider.id(),
            &AccountScope::Shared,
        )
        .await
        .unwrap()
        .account
        .unwrap();
    assert_eq!(account.id, grant_id);
    assert_eq!(account.connected_at, Some(UnixNanos::new(20)));
}

#[tokio::test]
async fn public_setup_refuses_local_source_and_mcp_urls_before_sending() {
    let h = harness().await;
    let (actor, workspace) = workspace_owner(&h, "public-egress").await;
    let providers = crate::ProviderModule::with_running_catalog(
        DestinationPolicy::default(),
        h.providers.database.clone(),
        h.providers.workspaces.clone(),
    );
    let context = change_context(actor, 2, '2');
    let owner = workspace.id().clone();
    let sink = MockServer::start().await;
    for source in [
        ProviderSetupSource::OpenApiUrl(sink.uri()),
        crate::tests::mcp_url(sink.uri()),
    ] {
        let error = providers
            .prepare_setup(&context, &owner, source, None)
            .await
            .unwrap_err();
        assert!(matches!(error, Error::OutboundDestinationRejected));
    }
    assert!(sink.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn public_configuration_preview_reports_a_loopback_destination() {
    let h = harness().await;
    let (actor, workspace) = workspace_owner(&h, "public-preview").await;
    let sink = MockServer::start().await;
    let setup = h
        .providers
        .prepare_openapi_fixture(
            &change_context(actor.clone(), 10, '1'),
            workspace.id(),
            coral_catalog::OpenApiDocument::parse(&credential_free_openapi(&sink)).unwrap(),
        )
        .await
        .unwrap();
    let providers = crate::ProviderModule::with_running_catalog(
        DestinationPolicy::default(),
        h.providers.database.clone(),
        h.providers.workspaces.clone(),
    );
    let review = providers
        .review_setup_configuration(&actor, &workspace.id().clone(), setup.id())
        .await
        .unwrap();
    assert_eq!(
        review.diagnostic.as_deref(),
        Some("outbound_destination_rejected")
    );
    assert!(review.destinations.is_empty());
}

/// An MCP server that lists one Tool, `tool`, without sign-in, to requests
/// that carry `tenant` in `x-tenant`.
async fn anonymous_catalog(server: &MockServer, tenant: &str, tool: &'static str) {
    Mock::given(method("POST")).and(wiremock::matchers::header("x-tenant", tenant)).and(body_partial_json(json!({"method":"initialize"})))
        .respond_with(|request: &Request| envelope(request, &json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"anonymous","version":"1"}}))).mount(server).await;
    Mock::given(method("POST"))
        .and(wiremock::matchers::header("x-tenant", tenant))
        .and(body_partial_json(
            json!({"method":"notifications/initialized"}),
        ))
        .respond_with(ResponseTemplate::new(202))
        .mount(server)
        .await;
    Mock::given(method("POST"))
        .and(wiremock::matchers::header("x-tenant", tenant))
        .and(body_partial_json(json!({"method":"tools/list"})))
        .respond_with(move |request: &Request| {
            envelope(
                request,
                &json!({"tools":[{"name":tool,"inputSchema":{"type":"object"}}]}),
            )
        })
        .mount(server)
        .await;
}

/// A store that runs one change the first time a read reaches it once armed, as
/// another request could between that read and the final lock.
#[derive(Default)]
struct InterferingStore {
    inner: coral_test_support::InMemorySecretStore,
    change: std::sync::Mutex<Option<std::pin::Pin<Box<dyn Future<Output = ()> + Send>>>>,
}

#[async_trait::async_trait]
impl coral_secret_store::SecretStore for InterferingStore {
    async fn read(
        &self,
        reference: &coral_secret_store::SecretReference,
    ) -> Result<Secret, coral_secret_store::Error> {
        let value = self.inner.read(reference).await;
        let change = self.change.lock().unwrap().take();
        if let Some(change) = change {
            change.await;
        }
        value
    }
    fn reference_form(&self) -> coral_secret_store::ReferenceForm {
        self.inner.reference_form()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StoreBackedDiscovery {
    Reads,
    StoreFails,
    GrantRevokedAfterRead,
    AccountDisconnectedAfterRead,
}

/// Discovery with a store-backed Account reads before its final lock, and what
/// changed since that read decides under the lock.
#[tokio::test]
async fn store_backed_discovery_reads_before_the_lock_and_rechecks_under_it() {
    for scenario in [
        StoreBackedDiscovery::Reads,
        StoreBackedDiscovery::StoreFails,
        StoreBackedDiscovery::GrantRevokedAfterRead,
        StoreBackedDiscovery::AccountDisconnectedAfterRead,
    ] {
        Box::pin(store_backed_discovery(scenario)).await;
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "one discovery journey arranges a published store-backed Account and its update"
)]
async fn store_backed_discovery(scenario: StoreBackedDiscovery) {
    let harness = harness().await;
    let (actor, workspace) = workspace_owner(&harness, "user:store-update").await;
    let context = change_context(actor.clone(), 10, '2');
    let owner = workspace.id().clone();
    let governor = change_context(
        organization_user(
            harness.database.clone(),
            "user:governor",
            OrganizationRole::Owner,
        )
        .await,
        10,
        '3',
    );
    harness
        .workspaces
        .grant_secret_store(&governor, &RequestId::generate(), &owner, "team")
        .await
        .unwrap();
    let store = std::sync::Arc::new(InterferingStore::default());
    store.inner.set("team/mcp", "token", TOKEN);
    let accounts = harness
        .accounts
        .clone()
        .with_secret_stores(coral_test_support::secret_stores([(
            "team",
            std::sync::Arc::clone(&store) as _,
        )]));
    let server = mcp_server(TOKEN).await;
    let initial = accounts
        .prepare_remote_fixture(
            &context,
            &owner,
            crate::tests::mcp_url(server.uri()),
            Some(Secret::new(TOKEN.into()).unwrap()),
        )
        .await
        .unwrap();
    let grant_id = harness
        .providers
        .setup_authentication(&actor, &owner, initial.id(), UnixNanos::new(11))
        .await
        .unwrap()
        .provisional_grant_id
        .unwrap();
    let publication = harness
        .providers
        .publish_workspace_provider(
            &context,
            publication_request(
                workspace.id(),
                initial.id(),
                "store_update",
                CredentialRoute::Fixed,
                "a0000000-0000-4000-8000-000000000097",
            )
            .with_account_grant(grant_id),
        )
        .await
        .unwrap()
        .skip_search();
    let provider = publication.published_provider().unwrap();
    let account = accounts
        .get_account(&context, &owner, provider.id(), &AccountScope::Shared)
        .await
        .unwrap()
        .account
        .unwrap()
        .id;
    let reconnect = accounts
        .start_reconnect(
            &context,
            &owner,
            provider.id(),
            account,
            authorization_request(),
            None,
        )
        .await
        .unwrap();
    accounts
        .submit_fields(
            &context,
            &owner,
            reconnect.id,
            std::collections::BTreeMap::from([(
                CredentialValues::TOKEN.to_owned(),
                coral_credentials::CredentialField::Reference(
                    coral_credentials::SecretReference::new(
                        "team".into(),
                        "team/mcp".into(),
                        Some("token".into()),
                    )
                    .unwrap(),
                ),
            )]),
        )
        .await
        .unwrap();
    let replacement = harness
        .providers
        .prepare_setup(
            &context,
            &owner,
            crate::tests::mcp_url(server.uri()),
            Some(provider.id()),
        )
        .await
        .unwrap();
    let review = harness
        .providers
        .review_setup_configuration(&actor, &owner, replacement.id())
        .await
        .unwrap();
    let confirmation = harness
        .providers
        .confirm_setup_configuration(
            &context,
            &owner,
            replacement.id(),
            review.revision,
            review.confirmed.unwrap(),
        )
        .await
        .unwrap();
    let reads = store.inner.reads();
    match scenario {
        StoreBackedDiscovery::Reads => {}
        StoreBackedDiscovery::StoreFails => store
            .inner
            .fail_with(Some(coral_secret_store::Error::PermissionDenied)),
        StoreBackedDiscovery::GrantRevokedAfterRead => {
            let workspaces = harness.workspaces.clone();
            let (governor, owner) = (governor.clone(), owner.clone());
            *store.change.lock().unwrap() = Some(Box::pin(async move {
                workspaces
                    .revoke_secret_store(&governor, &RequestId::generate(), &owner, "team")
                    .await
                    .unwrap();
            }));
        }
        StoreBackedDiscovery::AccountDisconnectedAfterRead => {
            let module = accounts.clone();
            let (context, owner, provider) =
                (context.clone(), owner.clone(), provider.id().clone());
            *store.change.lock().unwrap() = Some(Box::pin(async move {
                module
                    .disconnect(&context, &owner, &provider, account)
                    .await
                    .unwrap();
            }));
        }
    }

    let setup_before = harness
        .providers
        .get_setup(&actor, &owner, replacement.id())
        .await
        .unwrap();
    let shared = || {
        accounts.get_account(
            &context,
            &owner,
            provider.id(),
            &crate::account::AccountScope::Shared,
        )
    };
    let account_before = shared().await.unwrap();

    let result = accounts
        .discover_setup_with_account(&context, &owner, replacement.id(), confirmation.revision)
        .await;

    match scenario {
        StoreBackedDiscovery::Reads => {
            result.unwrap();
        }
        StoreBackedDiscovery::StoreFails => assert!(
            matches!(
                result,
                Err(Error::SecretStoreRead(
                    coral_secret_store::Error::PermissionDenied
                ))
            ),
            "{result:?}"
        ),
        StoreBackedDiscovery::GrantRevokedAfterRead
        | StoreBackedDiscovery::AccountDisconnectedAfterRead => {
            assert!(
                matches!(result, Err(Error::AccountRequired)),
                "{scenario:?}: {result:?}"
            );
        }
    }
    assert_eq!(store.inner.reads(), reads + 1, "{scenario:?} reads once");
    if !matches!(scenario, StoreBackedDiscovery::Reads) {
        // Discovery claims the Setup before it reads any credentials, and a
        // refusal leaves it there to try again; the Account stays as the
        // injected change left it.
        let setup_after = harness
            .providers
            .get_setup(&actor, &owner, replacement.id())
            .await
            .unwrap();
        assert_eq!(
            setup_before.state(),
            crate::ProviderSetupState::AwaitingAuthorization
        );
        assert_eq!(
            setup_after.state(),
            crate::ProviderSetupState::AwaitingDiscovery,
            "{scenario:?}"
        );
        if !matches!(scenario, StoreBackedDiscovery::AccountDisconnectedAfterRead) {
            assert_eq!(shared().await.unwrap(), account_before, "{scenario:?}");
        }
    }
}

/// A grant revoked between a Setup's check read and its save stops the save, as
/// the Account authorization page's lock does.
#[tokio::test]
async fn a_grant_revoked_after_a_setups_read_saves_nothing() {
    let harness = harness().await;
    let (actor, workspace) = workspace_owner(&harness, "user:store-setup").await;
    let context = change_context(actor.clone(), 10, '2');
    let owner = workspace.id().clone();
    let governor = change_context(
        organization_user(
            harness.database.clone(),
            "user:setup-governor",
            OrganizationRole::Owner,
        )
        .await,
        10,
        '3',
    );
    harness
        .workspaces
        .grant_secret_store(&governor, &RequestId::generate(), &owner, "team")
        .await
        .unwrap();
    let store = std::sync::Arc::new(InterferingStore::default());
    store.inner.set("team/api", "token", TOKEN);
    let accounts = harness
        .accounts
        .clone()
        .with_secret_stores(coral_test_support::secret_stores([(
            "team",
            std::sync::Arc::clone(&store) as _,
        )]));
    let setup = harness
        .providers
        .prepare_openapi_fixture(
            &context,
            &owner,
            crate::OpenApiDocument::parse(crate::account_tests::CREDENTIAL_REQUIRED_OPENAPI)
                .unwrap(),
        )
        .await
        .unwrap();
    let review = harness
        .providers
        .review_setup_configuration(&actor, &owner, setup.id())
        .await
        .unwrap();
    let workspaces = harness.workspaces.clone();
    let revoker = (governor.clone(), owner.clone());
    *store.change.lock().unwrap() = Some(Box::pin(async move {
        workspaces
            .revoke_secret_store(&revoker.0, &RequestId::generate(), &revoker.1, "team")
            .await
            .unwrap();
    }));

    let result = accounts
        .authorize_setup_fields(
            &context,
            &owner,
            setup.id(),
            review.revision,
            std::collections::BTreeMap::from([(
                CredentialValues::TOKEN.to_owned(),
                coral_credentials::CredentialField::Reference(
                    coral_credentials::SecretReference::new(
                        "team".into(),
                        "team/api".into(),
                        Some("token".into()),
                    )
                    .unwrap(),
                ),
            )]),
            None,
        )
        .await;

    assert!(
        matches!(result, Err(Error::SecretStoreNotGranted)),
        "{result:?}"
    );
    // The refusal saved neither a typed value nor a reference.
    let authentication = harness
        .providers
        .setup_authentication(&actor, &owner, setup.id(), UnixNanos::new(11))
        .await
        .unwrap();
    assert!(!authentication.authorized);
    assert!(!authentication.holds_secret_references);
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "single table-driven matrix covering all 8 (ender, start) setup ending transitions"
)]
async fn ending_cancels_an_open_setup_and_expires_one_past_its_deadline() {
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Ender {
        User,
        Coral,
    }
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Start {
        Open,
        PastDeadline,
        Canceled,
        Published,
    }

    let harness = harness().await;
    let (owner, workspace) = workspace_owner(&harness, "user:setup-ender").await;
    let scope = workspace.id().clone();
    let server = MockServer::start().await;
    let document =
        || coral_catalog::OpenApiDocument::parse(&credential_free_openapi(&server)).unwrap();

    let mut case_index = 0u32;
    for ender in [Ender::User, Ender::Coral] {
        for start in [
            Start::Open,
            Start::PastDeadline,
            Start::Canceled,
            Start::Published,
        ] {
            case_index += 1;
            let setup = harness
                .providers
                .prepare_openapi_fixture(
                    &change_context(owner.clone(), 10, '1'),
                    &scope,
                    document(),
                )
                .await
                .unwrap();

            match start {
                Start::Open | Start::PastDeadline => {}
                Start::Canceled => {
                    harness
                        .accounts
                        .cancel_setup(&change_context(owner.clone(), 15, '2'), &scope, setup.id())
                        .await
                        .unwrap();
                }
                Start::Published => {
                    let request_id = format!("f6000000-0000-4000-8000-{case_index:012}");
                    harness
                        .providers
                        .publish_workspace_provider(
                            &change_context(owner.clone(), 15, '2'),
                            publication_request(
                                &scope,
                                setup.id(),
                                &format!("pub_{case_index}"),
                                CredentialRoute::None,
                                &request_id,
                            ),
                        )
                        .await
                        .unwrap()
                        .skip_search();
                }
            }

            let state_before = harness
                .providers
                .get_setup(&owner, &scope, setup.id())
                .await
                .unwrap()
                .state();
            let setup_target = setup.id().to_string();
            let events_before: Vec<_> = harness
                .providers
                .list_lifecycle_events(&owner, &scope)
                .await
                .unwrap()
                .into_iter()
                .filter(|event| event.target_id() == setup_target)
                .collect();

            let now = match start {
                Start::PastDeadline => 10 + HOUR,
                Start::Open | Start::Canceled | Start::Published => 20,
            };
            let result = match ender {
                Ender::User => harness
                    .accounts
                    .cancel_setup(&change_context(owner.clone(), now, '5'), &scope, setup.id())
                    .await
                    .map(drop),
                Ender::Coral => {
                    harness
                        .providers
                        .abandon_setup(&scope, setup.id(), UnixNanos::new(now))
                        .await
                }
            };

            let state_after = harness
                .providers
                .get_setup(&owner, &scope, setup.id())
                .await
                .unwrap()
                .state();
            let events_after: Vec<_> = harness
                .providers
                .list_lifecycle_events(&owner, &scope)
                .await
                .unwrap()
                .into_iter()
                .filter(|event| event.target_id() == setup_target)
                .collect();
            let new_events = &events_after[events_before.len()..];
            let label = format!("{ender:?}/{start:?}");

            match start {
                Start::Open => {
                    result.unwrap_or_else(|e| panic!("{label}: expected Ok, got {e:?}"));
                    assert_eq!(state_after, ProviderSetupState::Canceled, "{label}");
                    let [event] = new_events else {
                        panic!("{label}: expected 1 new event, got {new_events:?}");
                    };
                    assert_eq!(event.action(), LifecycleAction::SetupCanceled, "{label}");
                    assert_eq!(
                        matches!(event.actor(), crate::LifecycleActor::Coral),
                        ender == Ender::Coral,
                        "{label}: actor {:?}",
                        event.actor()
                    );
                }
                Start::PastDeadline => {
                    result.unwrap_or_else(|e| panic!("{label}: expected Ok, got {e:?}"));
                    assert_eq!(state_after, ProviderSetupState::Expired, "{label}");
                    let [event] = new_events else {
                        panic!("{label}: expected 1 new event, got {new_events:?}");
                    };
                    assert_eq!(event.action(), LifecycleAction::SetupExpired, "{label}");
                    assert_eq!(
                        matches!(event.actor(), crate::LifecycleActor::Coral),
                        ender == Ender::Coral,
                        "{label}: actor {:?}",
                        event.actor()
                    );
                }
                Start::Canceled | Start::Published => {
                    match ender {
                        Ender::User => {
                            assert!(
                                matches!(result, Err(Error::ProviderSetupNotApplicable)),
                                "{label}: expected ProviderSetupNotApplicable, got {result:?}"
                            );
                        }
                        Ender::Coral => {
                            result.unwrap_or_else(|e| panic!("{label}: expected Ok, got {e:?}"));
                        }
                    }
                    assert_eq!(state_after, state_before, "{label}");
                    assert!(
                        new_events.is_empty(),
                        "{label}: expected 0 new events, got {new_events:?}"
                    );
                }
            }
        }
    }
}
