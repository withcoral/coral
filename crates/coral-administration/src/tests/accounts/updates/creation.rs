use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn offboarding_and_initial_publication_never_leave_a_departed_users_account() {
    let env = SharedAccountEnv::new().await;
    let mut index = 0;
    for removal in [Removal::Workspace, Removal::Organization] {
        for shared in [false, true] {
            for removal_first in [false, true] {
                assert_initial_publication_case(&env, index, removal, shared, removal_first).await;
                index += 1;
            }
        }
    }
}

fn assert_offboarding_publish_refusal(err: &coral_provider::Error, label: &str) {
    assert!(
        err.workspace_refusal()
            .is_some_and(coral_workspace::AuthorityRefusal::denies_access)
            || matches!(
                err,
                coral_provider::Error::ProviderSetupNotReady
                    | coral_provider::Error::ProviderSetupNotApplicable
            ),
        "{label}: expected offboarding refusal (Workspace access or canceled setup), got {err:?}"
    );
}

async fn assert_initial_publication_case(
    env: &SharedAccountEnv,
    index: usize,
    removal: Removal,
    shared: bool,
    removal_first: bool,
) {
    let label = format!("{removal:?} shared={shared} removal_first={removal_first}");
    let scope = env.scope(index).await;
    let context = change(&scope.member);
    let setup = env
        .providers
        .prepare_openapi_fixture(
            &context,
            scope.workspace.id(),
            OpenApiDocument::parse(BEARER_OPENAPI).unwrap(),
        )
        .await
        .unwrap();
    let review = env
        .providers
        .review_setup_configuration(&scope.member, scope.workspace.id(), setup.id())
        .await
        .unwrap();
    let grant = env
        .accounts
        .authorize_setup(
            &context,
            scope.workspace.id(),
            setup.id(),
            review.revision,
            coral_credentials::CredentialValues::token(
                Secret::new("new-account-secret".into()).unwrap(),
            ),
        )
        .await
        .unwrap()
        .provisional_grant_id
        .unwrap();
    let route = if shared {
        CredentialRoute::Fixed
    } else {
        CredentialRoute::Caller
    };
    let publication = WorkspaceProviderPublicationRequest::new(
        request(),
        scope.workspace.id().clone(),
        setup.id().clone(),
        ProviderNamespace::parse("newProvider").unwrap(),
        route,
    )
    .with_account_grant(grant);

    let published = if removal_first {
        let (gate, removal_task) = env.spawn_paused_remove(&scope, removal).await;
        let (result, ()) = tokio::join!(
            biased;
            env.providers.publish_workspace_provider(&context, publication.clone()),
            async { gate.proceed.notify_one(); },
        );
        removal_task.await.unwrap().unwrap();
        let err = result.expect_err("publish must be refused after offboarding");
        assert_offboarding_publish_refusal(&err, &label);
        None
    } else {
        let result = env
            .providers
            .publish_workspace_provider(&context, publication.clone())
            .await
            .unwrap()
            .skip_search();
        assert_eq!(
            result.outcome(),
            ProviderPublicationOutcome::Succeeded,
            "{label}"
        );
        env.remove(&scope, removal).await;
        Some(result)
    };

    let before = env
        .providers
        .list_lifecycle_events(&env.owner, scope.workspace.id())
        .await
        .unwrap();
    env.rejoin(&scope, removal).await;
    assert_post_rejoin_initial_publication(
        env,
        &scope,
        &label,
        setup.id(),
        grant,
        shared,
        removal_first,
        publication,
        published,
        &before,
    )
    .await;
}

#[expect(
    clippy::too_many_arguments,
    reason = "verifies post-rejoin setup, account, replay, provider count, and event invariants"
)]
async fn assert_post_rejoin_initial_publication(
    env: &SharedAccountEnv,
    scope: &CaseScope,
    label: &str,
    setup_id: &coral_provider::ProviderSetupId,
    grant: coral_provider::account::ProviderAccountId,
    shared: bool,
    removal_first: bool,
    publication: WorkspaceProviderPublicationRequest,
    published: Option<coral_provider::ProviderPublication>,
    before: &[coral_provider::AdministrativeLifecycleEvent],
) {
    let context = change(&scope.member);
    assert!(
        !env.providers
            .setup_authentication(
                &scope.member,
                scope.workspace.id(),
                setup_id,
                coral_db::UnixNanos::new(100),
            )
            .await
            .unwrap()
            .authorized,
        "{label}"
    );

    if let Some(published) = published {
        let provider_id = published.published_provider().unwrap().id();
        if shared {
            let shared_account = env
                .accounts
                .get_account(
                    &context,
                    scope.workspace.id(),
                    provider_id,
                    &AccountScope::Shared,
                )
                .await
                .unwrap()
                .account
                .expect("shared account preserved");
            assert_eq!(shared_account.id, grant, "{label}");
        } else {
            assert!(
                env.accounts
                    .get_account(
                        &context,
                        scope.workspace.id(),
                        provider_id,
                        &AccountScope::User,
                    )
                    .await
                    .unwrap()
                    .account
                    .is_none(),
                "{label}"
            );
        }
        let replay = env
            .providers
            .publish_workspace_provider(&context, publication)
            .await
            .unwrap()
            .skip_search();
        assert_eq!(replay, published, "{label}");
    } else {
        let err = env
            .providers
            .publish_workspace_provider(&context, publication)
            .await
            .expect_err("canceled setup cannot publish after rejoin");
        assert!(
            matches!(err, coral_provider::Error::ProviderSetupNotReady),
            "{label}: expected ProviderSetupNotReady, got {err:?}"
        );
    }

    let expected_providers = if removal_first { 1 } else { 2 };
    assert_eq!(
        env.providers
            .published_providers(
                &AuthenticatedPrincipal::user(scope.member.clone()),
                scope.workspace.id(),
                coral_db::UnixNanos::new(100),
            )
            .await
            .unwrap()
            .len(),
        expected_providers,
        "{label}"
    );
    assert_eq!(
        env.providers
            .list_lifecycle_events(&env.owner, scope.workspace.id())
            .await
            .unwrap(),
        before,
        "{label}"
    );
}
