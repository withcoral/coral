//! Joint account-update and offboarding acceptance through the Administration and Provider interfaces.
mod agents;
mod creation;

use super::*;
use coral_credentials::Secret;
use coral_provider::{
    ProviderPublicationOutcome, ProviderRegenerationRequest, ProviderSetupSource,
};

#[derive(Clone, Copy, Debug)]
enum Removal {
    Workspace,
    Organization,
}

// Catalog-only, caller-to-shared, shared replacement, shared-to-caller.
const SETTINGS: [(bool, bool); 4] = [(false, false), (false, true), (true, true), (true, false)];

async fn candidate(
    f: &AccountFixture,
    providers: &ProviderModule,
    shared: bool,
    secret: &str,
) -> ProviderRegenerationRequest {
    let context = change(&f.member);
    let setup = providers
        .prepare_setup(
            &context,
            f.workspace.id(),
            ProviderSetupSource::Current,
            Some(&f.provider),
        )
        .await
        .unwrap();
    let review = providers
        .review_setup_configuration(&f.member, f.workspace.id(), setup.id())
        .await
        .unwrap();
    let review = providers
        .confirm_setup_configuration(
            &context,
            f.workspace.id(),
            setup.id(),
            review.revision,
            review.confirmed.unwrap(),
        )
        .await
        .unwrap();
    let request = ProviderRegenerationRequest::new(
        request(),
        f.workspace.id().clone(),
        f.provider.clone(),
        setup.id().clone(),
        review.revision,
    );
    if shared {
        let grant = f
            .accounts
            .authorize_setup(
                &context,
                f.workspace.id(),
                setup.id(),
                review.revision,
                coral_credentials::CredentialValues::token(Secret::new(secret.into()).unwrap()),
            )
            .await
            .unwrap()
            .provisional_grant_id
            .unwrap();
        request
            .with_account_setting(CredentialRoute::Fixed)
            .with_account_grant(grant)
            .with_incompatible_configuration_confirmation()
    } else {
        request
            .with_account_setting(CredentialRoute::Caller)
            .with_incompatible_configuration_confirmation()
    }
}

/// Shared database and modules across independent `(member, workspace)` cases,
/// eliminating redundant DB + migration builds while keeping every case isolated.
struct SharedAccountEnv {
    base: TestBase,
    _key: tempfile::TempDir,
    organization: coral_workspace::OrganizationModule,
    providers: ProviderModule,
    accounts: AccountModule,
    owner: AuthenticatedUser,
}

struct CaseScope {
    member: AuthenticatedUser,
    workspace: coral_workspace::Workspace,
    provider: ProviderId,
}

impl SharedAccountEnv {
    async fn new() -> Self {
        let base = TestBase::new().await;
        let owner = base.user("user:owner", OrganizationRole::Owner).await;
        let providers = ProviderModule::with_running_catalog(
            coral_outbound::DestinationPolicy::default()
                .with_loopback(coral_outbound::NetworkAccess::HttpAndHttps),
            base.database.clone(),
            base.workspaces.clone(),
        );
        let key = tempfile::tempdir().unwrap();
        let accounts = AccountModule::new(
            providers.clone(),
            coral_credentials::CredentialVault::open(&key.path().join("key")).unwrap(),
        );
        let organization = base.organization();
        Self {
            base,
            _key: key,
            organization,
            providers,
            accounts,
            owner,
        }
    }

    async fn scope(&self, index: usize) -> CaseScope {
        let member = self
            .base
            .user(&format!("user:member-{index}"), OrganizationRole::Member)
            .await;
        let workspace = self
            .base
            .create_workspace(&member, &format!("Accounts {index}"))
            .await;
        join_as_owner(&self.base.workspaces, &self.owner, workspace.id()).await;
        let provider = self
            .providers
            .publish_openapi_fixture(
                &change(&self.owner),
                workspace.id(),
                OpenApiDocument::parse(BEARER_OPENAPI).unwrap(),
                "private",
                CredentialRoute::Caller,
            )
            .await
            .unwrap()
            .access()
            .id()
            .clone();
        CaseScope {
            member,
            workspace,
            provider,
        }
    }

    async fn remove(&self, scope: &CaseScope, removal: Removal) {
        let lifecycle = self.base.lifecycle();
        match removal {
            Removal::Workspace => lifecycle
                .remove_workspace_member(
                    &change(&self.owner),
                    scope.workspace.id(),
                    scope.member.user_id(),
                    &IfMatch::any(),
                )
                .await
                .unwrap(),
            Removal::Organization => lifecycle
                .remove_organization_member(
                    &change(&self.owner),
                    scope.member.user_id(),
                    &IfMatch::any(),
                    None,
                )
                .await
                .unwrap(),
        }
    }

    async fn spawn_paused_remove(
        &self,
        scope: &CaseScope,
        removal: Removal,
    ) -> (
        Arc<RemovalGate>,
        tokio::task::JoinHandle<Result<(), crate::Error>>,
    ) {
        let gate = Arc::new(RemovalGate::default());
        let mut lifecycle = self.base.lifecycle();
        lifecycle.pause_after_prepare = Some(gate.clone());
        let context = change(&self.owner);
        let workspace_id = scope.workspace.id().clone();
        let user_id = scope.member.user_id().clone();
        let handle = tokio::spawn(async move {
            match removal {
                Removal::Workspace => {
                    lifecycle
                        .remove_workspace_member(&context, &workspace_id, &user_id, &IfMatch::any())
                        .await
                }
                Removal::Organization => {
                    lifecycle
                        .remove_organization_member(&context, &user_id, &IfMatch::any(), None)
                        .await
                }
            }
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), gate.prepared.notified())
            .await
            .unwrap();
        (gate, handle)
    }

    async fn rejoin(&self, scope: &CaseScope, removal: Removal) {
        if matches!(removal, Removal::Organization) {
            self.organization
                .provision_login(&change(&scope.member))
                .await
                .unwrap();
        }
        self.base
            .workspaces
            .set_membership(
                &change(&self.owner),
                scope.workspace.id(),
                &scope.member,
                coral_workspace::WorkspaceRole::Owner,
            )
            .await
            .unwrap();
    }

    async fn connect_user(&self, scope: &CaseScope) -> coral_provider::account::Authorization {
        let authorization = self
            .accounts
            .start_user_authorization(
                &change(&scope.member),
                scope.workspace.id(),
                &scope.provider,
                request(),
                None,
            )
            .await
            .unwrap();
        self.accounts
            .submit_secret(
                &change(&scope.member),
                scope.workspace.id(),
                authorization.id,
                coral_credentials::CredentialValues::token(
                    Secret::new("fixture-secret".into()).unwrap(),
                ),
            )
            .await
            .unwrap()
    }

    async fn candidate(
        &self,
        scope: &CaseScope,
        shared: bool,
        secret: &str,
    ) -> ProviderRegenerationRequest {
        let context = change(&scope.member);
        let setup = self
            .providers
            .prepare_setup(
                &context,
                scope.workspace.id(),
                ProviderSetupSource::Current,
                Some(&scope.provider),
            )
            .await
            .unwrap();
        let review = self
            .providers
            .review_setup_configuration(&scope.member, scope.workspace.id(), setup.id())
            .await
            .unwrap();
        let review = self
            .providers
            .confirm_setup_configuration(
                &context,
                scope.workspace.id(),
                setup.id(),
                review.revision,
                review.confirmed.unwrap(),
            )
            .await
            .unwrap();
        let req = ProviderRegenerationRequest::new(
            request(),
            scope.workspace.id().clone(),
            scope.provider.clone(),
            setup.id().clone(),
            review.revision,
        );
        if shared {
            let grant = self
                .accounts
                .authorize_setup(
                    &context,
                    scope.workspace.id(),
                    setup.id(),
                    review.revision,
                    coral_credentials::CredentialValues::token(Secret::new(secret.into()).unwrap()),
                )
                .await
                .unwrap()
                .provisional_grant_id
                .unwrap();
            req.with_account_setting(CredentialRoute::Fixed)
                .with_account_grant(grant)
                .with_incompatible_configuration_confirmation()
        } else {
            req.with_account_setting(CredentialRoute::Caller)
                .with_incompatible_configuration_confirmation()
        }
    }

    async fn connected_account(
        &self,
        scope: &CaseScope,
        initially_shared: bool,
    ) -> coral_provider::account::ProviderAccountId {
        if initially_shared {
            let initial = self.candidate(scope, true, "initial-shared-secret").await;
            self.providers
                .regenerate_provider(&change(&scope.member), &IfMatch::any(), initial)
                .await
                .unwrap()
                .skip_search();
            self.accounts
                .get_account(
                    &change(&scope.member),
                    scope.workspace.id(),
                    &scope.provider,
                    &AccountScope::Shared,
                )
                .await
                .unwrap()
                .account
                .unwrap()
                .id
        } else {
            self.connect_user(scope).await.account_id.unwrap()
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn offboarding_serializes_prepared_catalog_updates_replacements_and_setting_changes() {
    let env = SharedAccountEnv::new().await;
    let mut index = 0;
    for removal in [Removal::Workspace, Removal::Organization] {
        for (initially_shared, shared) in SETTINGS {
            assert_offboarding_race_case(&env, index, removal, initially_shared, shared).await;
            index += 1;
        }
    }
}

async fn assert_offboarding_race_case(
    env: &SharedAccountEnv,
    index: usize,
    removal: Removal,
    initially_shared: bool,
    shared: bool,
) {
    let label = format!("{removal:?} ({initially_shared}, {shared})");
    let scope = env.scope(index).await;
    let connected = env.connected_account(&scope, initially_shared).await;
    let pending = env
        .accounts
        .start_reconnect(
            &change(&scope.member),
            scope.workspace.id(),
            &scope.provider,
            connected,
            request(),
            None,
        )
        .await
        .unwrap();
    let update = env.candidate(&scope, shared, "candidate-secret").await;
    let before = env
        .providers
        .inspect_provider(&scope.member, scope.workspace.id(), &scope.provider)
        .await
        .unwrap();

    let (gate, removal_task) = env.spawn_paused_remove(&scope, removal).await;
    let any = IfMatch::any();
    let context = change(&scope.member);
    let (regenerated, ()) = tokio::join!(
        biased;
        env.providers.regenerate_provider(&context, &any, update.clone()),
        async { gate.proceed.notify_one(); },
    );
    removal_task.await.unwrap().unwrap();
    let err = regenerated.expect_err("regeneration must be refused after offboarding");
    assert!(
        err.workspace_refusal()
            .is_some_and(coral_workspace::AuthorityRefusal::denies_access),
        "{label}: expected Workspace access refusal, got {err:?}"
    );
    assert_eq!(
        env.providers
            .inspect_provider(&env.owner, scope.workspace.id(), &scope.provider)
            .await
            .unwrap(),
        before,
        "{label}"
    );
    let events_after_offboarding = env
        .providers
        .list_lifecycle_events(&env.owner, scope.workspace.id())
        .await
        .unwrap();

    env.rejoin(&scope, removal).await;
    assert_rejoined_race_state(
        env,
        &scope,
        &label,
        initially_shared,
        connected,
        pending.id,
        update,
        &events_after_offboarding,
    )
    .await;
}

#[expect(
    clippy::too_many_arguments,
    reason = "verifies post-rejoin setup, reconnect, account, and event invariants together"
)]
async fn assert_rejoined_race_state(
    env: &SharedAccountEnv,
    scope: &CaseScope,
    label: &str,
    initially_shared: bool,
    connected: coral_provider::account::ProviderAccountId,
    pending_id: coral_provider::account::AuthorizationId,
    update: ProviderRegenerationRequest,
    events_after_offboarding: &[coral_provider::AdministrativeLifecycleEvent],
) {
    let ws = scope.workspace.id();
    let context = change(&scope.member);
    assert_eq!(
        env.providers
            .get_setup(&scope.member, ws, update.setup_id())
            .await
            .unwrap()
            .state(),
        coral_provider::ProviderSetupState::Canceled,
        "{label}"
    );
    assert!(
        !env.providers
            .setup_authentication(
                &scope.member,
                ws,
                update.setup_id(),
                coral_db::UnixNanos::new(100)
            )
            .await
            .unwrap()
            .authorized,
        "{label}"
    );
    let late = coral_credentials::CredentialValues::token(
        Secret::new("late-reconnect-secret".into()).unwrap(),
    );
    assert_eq!(
        env.accounts
            .submit_secret(&context, ws, pending_id, late)
            .await
            .unwrap()
            .state,
        AuthorizationState::Canceled,
        "{label}"
    );
    let err = env
        .providers
        .regenerate_provider(&context, &IfMatch::any(), update)
        .await
        .expect_err("canceled setup cannot regenerate after rejoin");
    assert!(
        matches!(err, coral_provider::Error::ProviderSetupNotReady),
        "{label}: expected ProviderSetupNotReady, got {err:?}"
    );
    if initially_shared {
        let shared_account = env
            .accounts
            .get_account(&context, ws, &scope.provider, &AccountScope::Shared)
            .await
            .unwrap()
            .account
            .expect("shared account preserved");
        assert_eq!(shared_account.id, connected, "{label}");
        let evidence = credential_evidence(&env.base.database, ws, &scope.member).await;
        let creds = env
            .accounts
            .credentials(
                ws,
                &scope.provider,
                &evidence,
                coral_db::UnixNanos::new(100),
            )
            .await
            .unwrap();
        assert_eq!(
            creds
                .get(coral_credentials::CredentialValues::TOKEN)
                .unwrap()
                .expose(),
            "initial-shared-secret",
            "{label}"
        );
    } else {
        assert!(
            env.accounts
                .get_account(&context, ws, &scope.provider, &AccountScope::User)
                .await
                .unwrap()
                .account
                .is_none(),
            "{label}"
        );
    }
    assert_eq!(
        env.providers
            .list_lifecycle_events(&env.owner, ws)
            .await
            .unwrap(),
        events_after_offboarding,
        "{label}"
    );
}

#[tokio::test]
async fn publication_before_offboarding_preserves_shared_accounts_but_retires_caller_accounts() {
    let env = SharedAccountEnv::new().await;
    let mut index = 0;
    for removal in [Removal::Workspace, Removal::Organization] {
        for (initially_shared, shared) in SETTINGS {
            assert_publication_before_offboarding_case(
                &env,
                index,
                removal,
                initially_shared,
                shared,
            )
            .await;
            index += 1;
        }
    }
}

async fn assert_publication_before_offboarding_case(
    env: &SharedAccountEnv,
    index: usize,
    removal: Removal,
    initially_shared: bool,
    shared: bool,
) {
    let label = format!("{removal:?} ({initially_shared}, {shared})");
    let scope = env.scope(index).await;
    env.connected_account(&scope, initially_shared).await;
    let update = env.candidate(&scope, shared, "candidate-secret").await;
    let context = change(&scope.member);
    let result = env
        .providers
        .regenerate_provider(&context, &IfMatch::any(), update)
        .await
        .unwrap()
        .skip_search();
    assert_eq!(
        result.outcome(),
        ProviderPublicationOutcome::Succeeded,
        "{label}"
    );
    let before = env
        .providers
        .inspect_provider(&scope.member, scope.workspace.id(), &scope.provider)
        .await
        .unwrap();
    let account_scope = if shared {
        AccountScope::Shared
    } else {
        AccountScope::User
    };
    let account_before = env
        .accounts
        .get_account(
            &context,
            scope.workspace.id(),
            &scope.provider,
            &account_scope,
        )
        .await
        .unwrap();

    env.remove(&scope, removal).await;
    env.rejoin(&scope, removal).await;

    assert_eq!(
        env.providers
            .inspect_provider(&scope.member, scope.workspace.id(), &scope.provider)
            .await
            .unwrap(),
        before,
        "{label}"
    );
    if shared {
        assert_eq!(
            env.accounts
                .get_account(
                    &context,
                    scope.workspace.id(),
                    &scope.provider,
                    &AccountScope::Shared,
                )
                .await
                .unwrap(),
            account_before,
            "{label}"
        );
        let evidence =
            credential_evidence(&env.base.database, scope.workspace.id(), &scope.member).await;
        assert_eq!(
            env.accounts
                .credentials(
                    scope.workspace.id(),
                    &scope.provider,
                    &evidence,
                    coral_db::UnixNanos::new(100),
                )
                .await
                .unwrap()
                .get(coral_credentials::CredentialValues::TOKEN)
                .unwrap()
                .expose(),
            "candidate-secret",
            "{label}"
        );
    } else {
        assert!(
            env.accounts
                .get_account(
                    &context,
                    scope.workspace.id(),
                    &scope.provider,
                    &AccountScope::User,
                )
                .await
                .unwrap()
                .account
                .is_none(),
            "{label}"
        );
    }
}
