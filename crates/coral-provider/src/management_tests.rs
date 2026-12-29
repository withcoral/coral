//! Provider management inspection and etag preconditions at the Module seam.
use super::tests::{change_context, organization_user, test_modules};
use crate::access::{CredentialRoute, ProviderNamespace};
use crate::{
    Error, ManagementRequestId, ProviderPublicationOutcome, ProviderRegenerationRequest,
    ProviderSetupState, ProviderState, WorkspaceProviderPublicationRequest,
};
use coral_workspace::{IfMatch, OrganizationRole, WorkspaceDisplayName};

fn document(title: &str) -> crate::OpenApiDocument {
    crate::OpenApiDocument::parse(&format!(
        r#"{{"openapi":"3.1.0","info":{{"title":"{title}","version":"1"}},
"servers":[{{"url":"https://{title}.example.test"}}],"security":[{{"bearer":[]}}],
"components":{{"securitySchemes":{{"bearer":{{"type":"http","scheme":"bearer"}}}}}},
"paths":{{"/data":{{"get":{{"operationId":"getData","responses":{{"200":{{"description":"Data"}}}}}}}}}}}}"#
    ))
    .unwrap()
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one journey proves every etag-guarded Provider lifecycle and credential route change"
)]
async fn stale_etag_preconditions_abort_lifecycle_and_configuration_changes() {
    let (db, workspaces, providers) = test_modules().await;
    let owner = organization_user(db.database(), "user:etags", OrganizationRole::Owner).await;
    let workspace = workspaces
        .create(
            &change_context(owner.clone(), 1, '1'),
            WorkspaceDisplayName::parse("Etags").unwrap(),
        )
        .await
        .unwrap();
    let setup = providers
        .prepare_openapi_fixture(
            &change_context(owner.clone(), 2, '2'),
            workspace.id(),
            document("etag"),
        )
        .await
        .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let accounts = super::tests::accounts_for(&providers, directory.path());
    let grant = accounts
        .authorize_setup(
            &change_context(owner.clone(), 2, '2'),
            workspace.id(),
            setup.id(),
            1,
            coral_credentials::CredentialValues::token(
                coral_credentials::Secret::new("etag-secret".into()).unwrap(),
            ),
        )
        .await
        .unwrap()
        .provisional_grant_id
        .unwrap();
    let provider = providers
        .publish_workspace_provider(
            &change_context(owner.clone(), 3, '3'),
            WorkspaceProviderPublicationRequest::new(
                ManagementRequestId::parse("c0000000-0000-4000-8000-000000000001").unwrap(),
                workspace.id().clone(),
                setup.id().clone(),
                ProviderNamespace::parse("etag").unwrap(),
                CredentialRoute::Fixed,
            )
            .with_account_grant(grant),
        )
        .await
        .unwrap()
        .skip_search()
        .published_provider()
        .unwrap()
        .clone();
    let stale = provider.if_match();
    let scope = workspace.id().clone();
    providers
        .rename_provider(
            &change_context(owner.clone(), 5, '5'),
            &scope,
            provider.id(),
            &stale,
            crate::ProviderDisplayName::parse("Renamed").unwrap(),
        )
        .await
        .unwrap()
        .skip_search();
    let current = providers
        .listed_providers(&owner, &scope)
        .await
        .unwrap()
        .into_iter()
        .find(|inspection| inspection.id() == provider.id())
        .unwrap();
    assert_ne!(current.if_match(), stale);
    assert!(matches!(
        providers
            .disable_provider(
                &change_context(owner.clone(), 6, '6'),
                &scope,
                provider.id(),
                &stale,
            )
            .await,
        Err(Error::EtagMismatch)
    ));
    assert_eq!(current.state(), ProviderState::Active);
    let revoked = providers
        .disable_provider(
            &change_context(owner.clone(), 7, '7'),
            &scope,
            provider.id(),
            &current.if_match(),
        )
        .await
        .unwrap();
    assert_eq!(revoked.state(), ProviderState::Disabled);
    assert_ne!(revoked.etag(), current.etag());
    assert!(matches!(
        providers
            .restore_provider(
                &change_context(owner.clone(), 8, '8'),
                &scope,
                provider.id(),
                &current.if_match(),
            )
            .await,
        Err(Error::EtagMismatch)
    ));
    let restored = providers
        .restore_provider(
            &change_context(owner.clone(), 9, '9'),
            &scope,
            provider.id(),
            &revoked.if_match(),
        )
        .await
        .unwrap();
    assert_eq!(restored.state(), ProviderState::Active);

    // Route changes use the Provider resource etag and advance account-setting evidence.
    let provider_access = restored.access();
    let stale_provider = restored.if_match();
    assert!(matches!(
        providers
            .change_account_setting_fixture(
                &change_context(owner.clone(), 10, 'a'),
                workspace.id(),
                provider_access.id(),
                &IfMatch::token(uuid::Uuid::new_v4()),
                CredentialRoute::Caller,
            )
            .await,
        Err(Error::EtagMismatch)
    ));
    let rerouted = providers
        .change_account_setting_fixture(
            &change_context(owner.clone(), 11, 'b'),
            workspace.id(),
            provider_access.id(),
            &stale_provider,
            CredentialRoute::Caller,
        )
        .await
        .unwrap();
    let rerouted_provider = providers
        .inspect_provider(&owner, &scope, provider.id())
        .await
        .unwrap();
    assert_ne!(rerouted_provider.if_match(), stale_provider);
    assert_eq!(rerouted_provider.access(), &rerouted);
    assert!(matches!(
        providers
            .delete_provider(
                &change_context(owner.clone(), 12, 'c'),
                workspace.id(),
                provider_access.id(),
                &stale_provider,
            )
            .await,
        Err(Error::EtagMismatch)
    ));
    // Regeneration checks the Provider etag before materializing and leaves the
    // Setup reusable on mismatch; success advances the etag.
    let replacement = providers
        .prepare_openapi_fixture(
            &change_context(owner.clone(), 14, 'e'),
            workspace.id(),
            document("etag-two"),
        )
        .await
        .unwrap();
    let request = ProviderRegenerationRequest::new(
        ManagementRequestId::parse("c0000000-0000-4000-8000-000000000002").unwrap(),
        scope.clone(),
        provider.id().clone(),
        replacement.id().clone(),
        1,
    )
    // A new destination interrupts each person's bearer Account.
    .with_incompatible_configuration_confirmation();
    assert!(matches!(
        providers
            .regenerate_provider(
                &change_context(owner.clone(), 15, 'f'),
                &stale,
                request.clone(),
            )
            .await,
        Err(Error::EtagMismatch)
    ));
    assert_eq!(
        providers
            .get_setup(&owner, &scope, replacement.id())
            .await
            .unwrap()
            .state(),
        ProviderSetupState::Ready
    );
    let regenerated = providers
        .regenerate_provider(
            &change_context(owner.clone(), 16, '1'),
            &rerouted_provider.if_match(),
            request,
        )
        .await
        .unwrap()
        .skip_search();
    assert_eq!(regenerated.outcome(), ProviderPublicationOutcome::Succeeded);
    let after = providers
        .listed_providers(&owner, &scope)
        .await
        .unwrap()
        .into_iter()
        .find(|inspection| inspection.id() == provider.id())
        .unwrap();
    assert_ne!(after.etag(), restored.etag());
    assert_eq!(after.display_name(), "etag-two");
    // Deletion checks the etag too, and a context without one still deletes.
    assert!(matches!(
        providers
            .delete_provider(
                &change_context(owner.clone(), 17, '2'),
                &scope,
                provider.id(),
                &restored.if_match(),
            )
            .await,
        Err(Error::EtagMismatch)
    ));
    providers
        .delete_provider(
            &change_context(owner.clone(), 18, '3'),
            &scope,
            provider.id(),
            &IfMatch::any(),
        )
        .await
        .unwrap()
        .skip_search();
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one visibility journey checks scope, membership, lifecycle, and secret-free catalog inspection"
)]
async fn provider_and_catalog_inspection_require_current_workspace_access() {
    use coral_workspace::WorkspaceRole;
    let (db, workspaces, providers) = test_modules().await;
    let owner = organization_user(
        db.database(),
        "user:inspection-owner",
        OrganizationRole::Member,
    )
    .await;
    let member = organization_user(
        db.database(),
        "user:inspection-member",
        OrganizationRole::Member,
    )
    .await;
    let stranger = organization_user(
        db.database(),
        "user:inspection-stranger",
        OrganizationRole::Member,
    )
    .await;
    let administrator = organization_user(
        db.database(),
        "user:inspection-administrator",
        OrganizationRole::Owner,
    )
    .await;
    let context = change_context(owner.clone(), 10, 'a');
    let workspace = workspaces
        .create(&context, WorkspaceDisplayName::parse("Inspection").unwrap())
        .await
        .unwrap();
    let other = workspaces
        .create(&context, WorkspaceDisplayName::parse("Other").unwrap())
        .await
        .unwrap();
    workspaces
        .set_membership(&context, workspace.id(), &member, WorkspaceRole::Member)
        .await
        .unwrap();
    let provider = crate::tests::publish_provider(
        &providers,
        &context,
        workspace.id(),
        crate::tests::CREDENTIAL_FREE_OPENAPI,
        "weather",
        CredentialRoute::None,
    )
    .await;
    for actor in [&owner, &member] {
        assert_eq!(
            providers
                .listed_providers(actor, workspace.id())
                .await
                .unwrap(),
            std::slice::from_ref(&provider)
        );
        assert_eq!(
            providers
                .inspect_provider(actor, workspace.id(), provider.id())
                .await
                .unwrap(),
            provider
        );
        assert_eq!(
            providers
                .inspect_catalog_page(
                    actor,
                    workspace.id(),
                    provider.id(),
                    &coral_test_support::page_request(None, 10),
                )
                .await
                .unwrap()
                .items
                .len(),
            1
        );
        assert_eq!(
            crate::tests::published_providers(
                &providers,
                &coral_workspace::AuthenticatedPrincipal::user(actor.clone()),
                workspace.id(),
            )
            .await
            .unwrap()
            .into_iter()
            .map(|published| published.provider)
            .collect::<Vec<_>>(),
            std::slice::from_ref(&provider)
        );
    }
    // An Organization Owner without a Membership is as much a stranger as any non-Member.
    for actor in [&stranger, &administrator] {
        assert!(matches!(
            providers.listed_providers(actor, workspace.id()).await,
            Err(Error::Workspace(coral_workspace::Error::WorkspaceNotFound))
        ));
        assert!(matches!(
            providers
                .inspect_provider(actor, workspace.id(), provider.id())
                .await,
            Err(Error::Workspace(coral_workspace::Error::WorkspaceNotFound))
        ));
        assert!(matches!(
            providers
                .inspect_catalog_page(
                    actor,
                    workspace.id(),
                    provider.id(),
                    &coral_test_support::page_request(None, 10),
                )
                .await,
            Err(Error::Workspace(coral_workspace::Error::WorkspaceNotFound))
        ));
        assert!(matches!(
            crate::tests::published_providers(
                &providers,
                &coral_workspace::AuthenticatedPrincipal::user(actor.clone()),
                workspace.id(),
            )
            .await,
            Err(Error::Workspace(coral_workspace::Error::WorkspaceNotFound))
        ));
    }
    assert!(matches!(
        providers.listed_providers(&member, other.id()).await,
        Err(Error::Workspace(_))
    ));
    assert!(matches!(
        providers
            .inspect_provider(&owner, other.id(), provider.id())
            .await,
        Err(Error::ProviderNotFound)
    ));
    assert!(matches!(
        providers
            .inspect_catalog_page(
                &owner,
                other.id(),
                provider.id(),
                &coral_test_support::page_request(None, 10),
            )
            .await,
        Err(Error::ProviderNotFound)
    ));
    let disabled = providers
        .disable_provider(&context, workspace.id(), provider.id(), &IfMatch::any())
        .await
        .unwrap();
    workspaces
        .archive(&context, workspace.id(), &IfMatch::any())
        .await
        .unwrap();
    assert_eq!(
        providers
            .inspect_provider(&member, workspace.id(), provider.id())
            .await
            .unwrap(),
        disabled
    );
    assert_eq!(
        providers
            .inspect_catalog_page(
                &member,
                workspace.id(),
                provider.id(),
                &coral_test_support::page_request(None, 10),
            )
            .await
            .unwrap()
            .items
            .len(),
        1
    );
    coral_test_support::set_upstream_disabled(&db.database(), member.user_id(), true).await;
    assert!(matches!(
        providers
            .inspect_provider(&member, workspace.id(), provider.id())
            .await,
        Err(Error::Workspace(_))
    ));
    assert!(matches!(
        providers
            .inspect_catalog_page(
                &member,
                workspace.id(),
                provider.id(),
                &coral_test_support::page_request(None, 10),
            )
            .await,
        Err(Error::Workspace(_))
    ));
}

// Catches: a read that shows an older name than the Provider's, that misses a
// disabled Provider, that crosses Workspaces, that reaches the Built-in
// Provider by a namespace, or that shows a member what only an Owner
// configures.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one read and the table of every lookup that finds nothing"
)]
async fn an_owner_reads_a_providers_configuration_by_namespace() {
    use coral_workspace::WorkspaceRole;
    let (db, workspaces, providers) = test_modules().await;
    let owner =
        organization_user(db.database(), "user:saved-owner", OrganizationRole::Member).await;
    let member =
        organization_user(db.database(), "user:saved-member", OrganizationRole::Member).await;
    let context = change_context(owner.clone(), 10, 'a');
    let workspace = workspaces
        .create(&context, WorkspaceDisplayName::parse("Saved").unwrap())
        .await
        .unwrap();
    let database = db.database();
    let mut transaction = database.begin().await.unwrap();
    providers
        .install_coral_defined_in_transaction(
            &mut transaction,
            &context,
            workspace.id(),
            crate::CoralDefinedProvider::Builtin,
        )
        .await
        .unwrap()
        .skip_search();
    transaction.commit().await.unwrap();
    let other = workspaces
        .create(&context, WorkspaceDisplayName::parse("Other").unwrap())
        .await
        .unwrap();
    workspaces
        .set_membership(&context, workspace.id(), &member, WorkspaceRole::Member)
        .await
        .unwrap();
    let published = crate::tests::publish_provider(
        &providers,
        &context,
        workspace.id(),
        crate::tests::CREDENTIAL_FREE_OPENAPI,
        "weather",
        CredentialRoute::None,
    )
    .await;
    // A rename publishes no Generation.
    let renamed = providers
        .rename_provider(
            &change_context(owner.clone(), 11, 'b'),
            workspace.id(),
            published.id(),
            &published.if_match(),
            crate::ProviderDisplayName::parse("Forecasts").unwrap(),
        )
        .await
        .unwrap()
        .skip_search();
    let disabled = providers
        .disable_provider(
            &change_context(owner.clone(), 12, 'c'),
            workspace.id(),
            published.id(),
            &renamed.if_match(),
        )
        .await
        .unwrap();
    let weather = ProviderNamespace::parse("weather").unwrap();

    let inspected = providers
        .inspect_provider_configuration(&owner, workspace.id(), &weather)
        .await
        .unwrap();
    assert_eq!(inspected.provider, disabled);
    assert_eq!(inspected.provider.display_name(), "Forecasts");
    assert_eq!(
        inspected.source,
        crate::ProviderSource {
            url: None,
            kind: coral_catalog::ProviderSetupInputKind::OpenApi,
        }
    );
    assert_eq!(inspected.configuration.display_name, "Forecasts");
    assert_eq!(
        inspected.configuration.servers,
        std::collections::BTreeMap::from([(
            "#/servers".to_owned(),
            coral_catalog::ServerSelection::Declared {
                url: "https://weather.example".to_owned(),
                variables: std::collections::BTreeMap::new(),
            },
        )])
    );
    assert_eq!(
        inspected.configuration.authentication,
        Some(coral_catalog::AuthenticationConfiguration::None)
    );
    assert!(inspected.configuration.request_headers.is_empty());
    assert!(inspected.configuration.credential_fields.is_empty());

    let not_found: fn(&Error) -> bool = |error| matches!(error, Error::ProviderNotFound);
    let not_an_owner: fn(&Error) -> bool = |error| {
        matches!(
            error,
            Error::Workspace(coral_workspace::Error::PermissionDenied(_))
        )
    };
    let forecasts = ProviderNamespace::parse("forecasts").unwrap();
    // The Built-in Provider's Tools are directly on coral.
    let builtin = ProviderNamespace::parse("workspace").unwrap();
    for (actor, workspace, namespace, expected, denial) in [
        (
            &owner,
            workspace.id(),
            &forecasts,
            not_found,
            "no Provider holds the namespace",
        ),
        (
            &owner,
            workspace.id(),
            &builtin,
            not_found,
            "the Built-in Provider",
        ),
        (&owner, other.id(), &weather, not_found, "another Workspace"),
        (&member, workspace.id(), &weather, not_an_owner, "a member"),
    ] {
        let error = providers
            .inspect_provider_configuration(actor, workspace, namespace)
            .await
            .expect_err(denial);
        assert!(expected(&error), "{denial}: {error:?}");
    }
}

/// A credential-free OpenAPI source titled `title`.
fn credential_free(title: &str) -> String {
    format!(
        r#"{{"openapi":"3.1.0","info":{{"title":"{title}","version":"1"}},
"servers":[{{"url":"https://{title}.example.test"}}],
"paths":{{"/data":{{"get":{{"operationId":"getData","responses":{{"200":{{"description":"Data"}}}}}}}}}}}}"#
    )
}

/// Catches: a name shown from a Workspace the reader cannot inspect, a
/// Disabled or Built-in Provider named as one the client could use, or the
/// names in an order that changes between sign-ins.
#[tokio::test]
async fn active_provider_names_cover_only_inspectable_workspaces() {
    use coral_workspace::WorkspaceRole;
    let (db, workspaces, providers) = test_modules().await;
    let owner =
        organization_user(db.database(), "user:names-owner", OrganizationRole::Member).await;
    let member =
        organization_user(db.database(), "user:names-member", OrganizationRole::Member).await;
    let context = change_context(owner.clone(), 20, 'c');
    let [used, empty, foreign] =
        ["Used", "Empty", "Foreign"].map(|name| WorkspaceDisplayName::parse(name).unwrap());
    let used = workspaces.create(&context, used).await.unwrap();
    let empty = workspaces.create(&context, empty).await.unwrap();
    let foreign = workspaces.create(&context, foreign).await.unwrap();
    for workspace in [&used, &empty] {
        workspaces
            .set_membership(&context, workspace.id(), &member, WorkspaceRole::Member)
            .await
            .unwrap();
    }
    let database = db.database();
    let mut transaction = database.begin().await.unwrap();
    providers
        .install_coral_defined_in_transaction(
            &mut transaction,
            &context,
            used.id(),
            crate::CoralDefinedProvider::Builtin,
        )
        .await
        .unwrap()
        .skip_search();
    transaction.commit().await.unwrap();
    for (workspace, title, namespace) in [
        (&used, "Zebra", "zebra"),
        (&used, "apple", "apple"),
        (&foreign, "Hidden", "hidden"),
    ] {
        crate::tests::publish_provider(
            &providers,
            &context,
            workspace.id(),
            &credential_free(title),
            namespace,
            CredentialRoute::None,
        )
        .await;
    }
    let gone = crate::tests::publish_provider(
        &providers,
        &context,
        used.id(),
        &credential_free("Gone"),
        "gone",
        CredentialRoute::None,
    )
    .await;
    providers
        .disable_provider(&context, used.id(), gone.id(), &IfMatch::any())
        .await
        .unwrap();

    let names = providers
        .active_provider_names(
            &member,
            &[used.id().clone(), empty.id().clone(), foreign.id().clone()],
        )
        .await
        .unwrap();
    assert_eq!(
        names.into_iter().collect::<Vec<_>>(),
        {
            let mut expected = vec![
                (
                    used.id().clone(),
                    vec!["apple".to_owned(), "Zebra".to_owned()],
                ),
                (empty.id().clone(), Vec::new()),
            ];
            expected.sort();
            expected
        },
        "the foreign Workspace is left out, and the Built-in and Disabled Providers are not named"
    );
    assert!(
        providers
            .active_provider_names(&member, &[])
            .await
            .unwrap()
            .is_empty()
    );
}

// Catches: a Provider change that a Workspace Member, not an Owner, can make,
// or a refused change that still writes the Provider or an event.
#[tokio::test]
async fn a_member_cannot_change_a_provider_and_the_refusal_changes_nothing() {
    let (db, workspaces, providers) = test_modules().await;
    let owner =
        organization_user(db.database(), "user:change-owner", OrganizationRole::Owner).await;
    let member = organization_user(
        db.database(),
        "user:change-member",
        OrganizationRole::Member,
    )
    .await;
    let context = change_context(owner.clone(), 1, '1');
    let workspace = workspaces
        .create(&context, WorkspaceDisplayName::parse("Changes").unwrap())
        .await
        .unwrap();
    workspaces
        .set_membership(
            &context,
            workspace.id(),
            &member,
            coral_workspace::WorkspaceRole::Member,
        )
        .await
        .unwrap();
    let provider = super::tests::publish_provider(
        &providers,
        &context,
        workspace.id(),
        super::tests::CREDENTIAL_FREE_OPENAPI,
        "member_change",
        CredentialRoute::None,
    )
    .await;
    let stored = || async {
        let inspected = providers
            .inspect_provider(&owner, workspace.id(), provider.id())
            .await
            .unwrap();
        let events = providers
            .list_lifecycle_events(&owner, workspace.id())
            .await
            .unwrap();
        (inspected.etag(), inspected.state(), events)
    };
    let before = stored().await;

    let by_member = change_context(member.clone(), 2, '2');
    for (change, result) in [
        (
            "rename",
            providers
                .rename_provider(
                    &by_member,
                    workspace.id(),
                    provider.id(),
                    &IfMatch::any(),
                    crate::ProviderDisplayName::parse("Taken over").unwrap(),
                )
                .await
                .map(|committed| committed.skip_search().etag()),
        ),
        (
            "set icon",
            providers
                .set_provider_icon(
                    &by_member,
                    workspace.id(),
                    provider.id(),
                    &IfMatch::any(),
                    Some(crate::ProviderIcon::parse(b"<svg/>".to_vec()).unwrap()),
                )
                .await
                .map(|changed| changed.etag()),
        ),
        (
            "disable",
            providers
                .disable_provider(&by_member, workspace.id(), provider.id(), &IfMatch::any())
                .await
                .map(|disabled| disabled.etag()),
        ),
        (
            "delete",
            providers
                .delete_provider(&by_member, workspace.id(), provider.id(), &IfMatch::any())
                .await
                .map(crate::Committed::skip_search)
                .map(|()| String::new()),
        ),
    ] {
        assert!(
            matches!(
                result,
                Err(Error::Workspace(coral_workspace::Error::PermissionDenied(
                    _
                )))
            ),
            "{change}: {result:?}"
        );
        assert_eq!(stored().await, before, "{change} changed nothing");
    }
}

// Catches: an icon that a member cannot read, that another Workspace can
// read, that leaves the etag or the projected digest stale, that a stale etag
// still replaces, or a repeated upload or removal that writes an event.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one journey through every icon change and read"
)]
async fn an_owner_sets_and_removes_a_providers_icon_that_members_read() {
    let (db, workspaces, providers) = test_modules().await;
    let owner = organization_user(db.database(), "user:icon-owner", OrganizationRole::Owner).await;
    let member =
        organization_user(db.database(), "user:icon-member", OrganizationRole::Member).await;
    let context = change_context(owner.clone(), 1, '1');
    let workspace = workspaces
        .create(&context, WorkspaceDisplayName::parse("Icons").unwrap())
        .await
        .unwrap();
    let other = workspaces
        .create(&context, WorkspaceDisplayName::parse("Elsewhere").unwrap())
        .await
        .unwrap();
    workspaces
        .set_membership(
            &context,
            workspace.id(),
            &member,
            coral_workspace::WorkspaceRole::Member,
        )
        .await
        .unwrap();
    let provider = super::tests::publish_provider(
        &providers,
        &context,
        workspace.id(),
        super::tests::CREDENTIAL_FREE_OPENAPI,
        "iconic",
        CredentialRoute::None,
    )
    .await;
    assert_eq!(provider.icon_digest(), None);
    let events = || async {
        providers
            .list_lifecycle_events(&owner, workspace.id())
            .await
            .unwrap()
    };
    let before = events().await.len();
    let icon = crate::ProviderIcon::parse(b"\x89PNG\r\n\x1a\nicon".to_vec()).unwrap();

    let set = providers
        .set_provider_icon(
            &change_context(owner.clone(), 2, '2'),
            workspace.id(),
            provider.id(),
            &provider.if_match(),
            Some(icon.clone()),
        )
        .await
        .unwrap();
    assert_eq!(set.icon_digest(), Some(icon.digest()));
    assert_ne!(set.etag(), provider.etag());
    let recorded = events().await;
    assert_eq!(recorded.len(), before + 1);
    let event = recorded
        .iter()
        .find(|event| event.changed_field_paths() == ["icon"])
        .expect("the icon change is recorded");
    assert_eq!(event.action(), crate::LifecycleAction::ProviderUpdated);
    assert_eq!(
        providers
            .inspect_provider_icon(&member, workspace.id(), provider.id())
            .await
            .unwrap(),
        Some(icon.clone()),
        "a member reads the icon"
    );
    assert_eq!(
        providers
            .listed_providers(&member, workspace.id())
            .await
            .unwrap()
            .into_iter()
            .find(|listed| listed.id() == provider.id())
            .unwrap()
            .icon_digest(),
        Some(icon.digest()),
        "the list carries the digest"
    );
    assert!(
        matches!(
            providers
                .inspect_provider_icon(&owner, other.id(), provider.id())
                .await,
            Err(Error::ProviderNotFound)
        ),
        "another Workspace finds no Provider"
    );

    // The schema refuses a stored icon that loses one part, whatever writes it.
    // Each case clears or changes one column of the icon set above, so no case
    // needs a binary literal, which the two databases spell differently.
    for (case, column) in [
        ("no media type", "icon_media_type = NULL"),
        ("no content", "icon_content = NULL"),
        ("no digest", "icon_digest = NULL"),
        ("an unknown media type", "icon_media_type = 'image/gif'"),
    ] {
        let refused = db
            .execute_fixture_sql(&format!(
                "UPDATE provider_records SET {column} WHERE id = '{}'",
                provider.id()
            ))
            .await
            .expect_err(case);
        assert!(
            refused
                .to_string()
                .contains("provider_records_icon_complete"),
            "{case}: {refused}"
        );
    }
    assert_eq!(
        providers
            .inspect_provider_icon(&owner, workspace.id(), provider.id())
            .await
            .unwrap(),
        Some(icon.clone()),
        "a refused row changes nothing"
    );

    let unchanged = providers
        .set_provider_icon(
            &change_context(owner.clone(), 3, '3'),
            workspace.id(),
            provider.id(),
            &set.if_match(),
            Some(icon.clone()),
        )
        .await
        .unwrap();
    assert_eq!(unchanged, set, "the same icon writes nothing");
    assert_eq!(events().await.len(), before + 1);

    let replacement = crate::ProviderIcon::parse(b"<svg/>".to_vec()).unwrap();
    assert!(matches!(
        providers
            .set_provider_icon(
                &change_context(owner.clone(), 4, '4'),
                workspace.id(),
                provider.id(),
                &provider.if_match(),
                Some(replacement),
            )
            .await,
        Err(Error::EtagMismatch)
    ));
    assert_eq!(
        providers
            .inspect_provider_icon(&owner, workspace.id(), provider.id())
            .await
            .unwrap(),
        Some(icon),
        "a stale etag replaces nothing"
    );
    assert_eq!(events().await.len(), before + 1);

    let removed = providers
        .set_provider_icon(
            &change_context(owner.clone(), 5, '5'),
            workspace.id(),
            provider.id(),
            &set.if_match(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(removed.icon_digest(), None);
    assert_eq!(
        providers
            .inspect_provider_icon(&owner, workspace.id(), provider.id())
            .await
            .unwrap(),
        None
    );
    assert_eq!(events().await.len(), before + 2);
    let again = providers
        .set_provider_icon(
            &change_context(owner.clone(), 6, '6'),
            workspace.id(),
            provider.id(),
            &removed.if_match(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(again, removed, "removing no icon writes nothing");
    assert_eq!(events().await.len(), before + 2);
}

#[tokio::test]
async fn inspect_catalog_page_sends_as_many_statements_for_twelve_tools_as_for_two() {
    async fn catalog_sent(tool_count: usize) -> (usize, u64) {
        let paths = (0..tool_count)
            .map(|index| {
                format!(
                    r#""/items/{index:02}":{{"get":{{"operationId":"item{index:02}","responses":{{"200":{{"description":"Item"}}}}}}}}"#
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        let doc = crate::OpenApiDocument::parse(&format!(
            r#"{{"openapi":"3.1.0","info":{{"title":"Items","version":"1"}},"servers":[{{"url":"https://items.example.test"}}],"paths":{{{paths}}}}}"#
        ))
        .unwrap();
        let (db, workspaces, providers) = test_modules().await;
        let owner =
            organization_user(db.database(), "user:catalog-page", OrganizationRole::Owner).await;
        let workspace = workspaces
            .create(
                &change_context(owner.clone(), 1, '1'),
                WorkspaceDisplayName::parse("Catalog page").unwrap(),
            )
            .await
            .unwrap();
        let setup = providers
            .prepare_openapi_fixture(&change_context(owner.clone(), 2, '2'), workspace.id(), doc)
            .await
            .unwrap();
        let provider = providers
            .publish_workspace_provider(
                &change_context(owner.clone(), 3, '3'),
                WorkspaceProviderPublicationRequest::new(
                    ManagementRequestId::parse("10000000-0000-4000-8000-000000000099").unwrap(),
                    workspace.id().clone(),
                    setup.id().clone(),
                    ProviderNamespace::parse("items").unwrap(),
                    CredentialRoute::None,
                ),
            )
            .await
            .unwrap()
            .skip_search()
            .published_provider()
            .cloned()
            .unwrap();
        let before = db.statements_sent();
        let page = providers
            .inspect_catalog_page(
                &owner,
                workspace.id(),
                provider.id(),
                &coral_test_support::page_request(None, 20),
            )
            .await
            .unwrap();
        let sent = db.statements_sent() - before;
        let paged = coral_test_support::read_pages(3, |request| {
            let (providers, owner, workspace, provider) = (
                providers.clone(),
                owner.clone(),
                workspace.id().clone(),
                provider.id().clone(),
            );
            async move {
                providers
                    .inspect_catalog_page(&owner, &workspace, &provider, &request)
                    .await
            }
        })
        .await;
        assert_eq!(paged.into_iter().flatten().collect::<Vec<_>>(), page.items);
        (page.items.len(), sent)
    }

    let (few_rows, few_sent) = catalog_sent(2).await;
    let (many_rows, many_sent) = catalog_sent(12).await;
    assert_eq!((few_rows, many_rows), (2, 12));
    assert_eq!(few_sent, many_sent);
}
