//! The Built-in Provider: one per Workspace at `coral`. Each of its
//! Tools is discoverable and callable by the Principals whose authority
//! permits the Workspace action it declares.
use coral_db::UnixNanos;
use coral_workspace::{
    AgentDisplayName, AuthenticatedPrincipal, IfMatch, OrganizationRole, RequestId,
    WorkspaceAction, WorkspaceDisplayName, WorkspaceId, WorkspaceRole,
};

use coral_catalog::{AuthenticationKind, BuiltinCatalog, ToolHints};
use coral_credentials::Secret;

use super::tests::{
    CREDENTIAL_FREE_OPENAPI, Harness, change_context, organization_user, publish_provider,
    test_modules,
};
use crate::access::CredentialRoute;
use crate::{
    CoralDefinedProvider, Error, LifecycleAction, LifecycleActor, ManagementRequestId,
    MissingCoralDefinedProvider, OpenApiDocument, ProviderCallRoot, ProviderDisplayName,
    ProviderModule, ProviderRegenerationRequest, ProviderSetupInputKind, ProviderSetupSource,
    ProviderState,
};

// Catches: discovery and Invocation disagreeing on who reaches a Built-in
// Tool, one Tool's rule applying to the whole Call Root, or an
// Tool another Coral version defines reaching anyone but an Owner.
#[tokio::test]
async fn each_builtin_tool_reaches_the_principals_its_workspace_action_permits() {
    let arranged = BuiltinWorkspace::new().await;
    let database = arranged.fixture.database();
    let workspace = arranged.workspace.id();
    arranged.boot(&catalog_b(), 11).await;
    let member = arranged.member("user:member").await;
    let agent = arranged.agent(12).await;

    let keys = ["addProvider", "listProviders", "listThings"];
    for (principal, reached) in [
        (
            AuthenticatedPrincipal::user(arranged.owner.clone()),
            &keys[..],
        ),
        (AuthenticatedPrincipal::user(member), &["listProviders"][..]),
        (agent, &["listProviders"][..]),
    ] {
        let mut transaction = database.begin_read_snapshot().await.unwrap();
        let authority = arranged
            .workspaces
            .check_discovery_in_transaction(
                &mut transaction,
                &principal,
                workspace,
                coral_db::UnixNanos::new(13),
            )
            .await
            .unwrap();
        let [builtin] = crate::active_providers_in_transaction(&mut transaction, workspace)
            .await
            .unwrap()
            .try_into()
            .expect("the Workspace has only its Built-in Provider");
        assert_eq!(builtin.provider().call_root(), &ProviderCallRoot::BUILTIN);
        assert!(
            crate::account::discoverable_in_transaction(
                &mut transaction,
                &builtin,
                principal.principal(),
                &authority,
            )
            .await
            .unwrap(),
            "discover as {principal:?}"
        );
        let unreached = crate::unreached_tools_in_transaction(
            &mut transaction,
            &builtin,
            authority.effective_user_role(),
        )
        .await
        .unwrap();
        transaction.rollback().await.unwrap();

        for key in keys {
            let reaches = reached.contains(&key);
            assert_eq!(
                unreached.iter().all(|unreached| unreached.as_str() != key),
                reaches,
                "discover {key} as {principal:?}"
            );
            let mut transaction = database.begin().await.unwrap();
            let resolved = arranged
                .providers
                .resolve_invocation_tool_in_transaction(
                    &mut transaction,
                    workspace,
                    crate::InvocationCaller::new(
                        &arranged.workspaces,
                        &principal,
                        UnixNanos::new(13),
                    ),
                    &format!("coral.{key}"),
                )
                .await
                .unwrap();
            assert_eq!(resolved.is_some(), reaches, "call {key} as {principal:?}");
            transaction.rollback().await.unwrap();
        }
    }
    // An Agent and a Member reach the Sub-agent's Tools, as they reach `search`.
    for key in ["agent", "cancelAgent"] {
        let key = coral_catalog::ToolKey::parse(key).unwrap();
        for role in [None, Some(coral_workspace::WorkspaceRole::Member)] {
            assert!(crate::reaches(&ProviderCallRoot::BUILTIN, &key, role));
        }
    }
}

// Catches: a Tool call that parses its Generation's schema graph again, and
// a call that plans against the graph of a Generation its Provider replaced.
#[tokio::test]
async fn tool_calls_share_one_schema_graph_for_each_generation() {
    let arranged = BuiltinWorkspace::new().await;

    let first = arranged.resolved("coral.listProviders", 11).await;
    let second = arranged.resolved("coral.getProvider", 11).await;
    assert_eq!(
        first.provider_generation_id(),
        second.provider_generation_id()
    );
    assert!(std::sync::Arc::ptr_eq(
        first.schema_graph(),
        second.schema_graph()
    ));

    // A later Coral version's catalog replaces the Generation.
    assert_eq!(
        arranged.boot(&catalog_b(), 12).await,
        [arranged.builtin.id().clone()]
    );
    let replaced = arranged.resolved("coral.listProviders", 13).await;
    assert_ne!(
        replaced.provider_generation_id(),
        first.provider_generation_id()
    );
    let database = arranged.fixture.database();
    let mut transaction = database.begin_read_snapshot().await.unwrap();
    let stored = coral_catalog::schema_graph_in_transaction(
        &mut transaction,
        replaced.provider_generation_id(),
    )
    .await
    .unwrap();
    transaction.rollback().await.unwrap();
    assert_eq!(**replaced.schema_graph(), stored);
    assert_ne!(replaced.schema_graph(), first.schema_graph());
    assert!(std::sync::Arc::ptr_eq(
        replaced.schema_graph(),
        arranged
            .resolved("coral.getProvider", 13)
            .await
            .schema_graph()
    ));
}

#[tokio::test]
async fn a_workspace_has_one_builtin_provider_beside_an_owner_provider_named_workspace() {
    let (fixture, workspaces, providers) = test_modules().await;
    let database = fixture.database();
    let owner = organization_user(database.clone(), "user:owner", OrganizationRole::Member).await;
    let context = change_context(owner, 10, '1');
    let workspace = workspaces
        .create(&context, WorkspaceDisplayName::parse("Builtin").unwrap())
        .await
        .unwrap();
    let mut transaction = database.begin().await.unwrap();
    let builtin = providers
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

    let namesake = publish_provider(
        &providers,
        &context,
        workspace.id(),
        CREDENTIAL_FREE_OPENAPI,
        "workspace",
        CredentialRoute::None,
    )
    .await;
    assert_eq!(builtin.call_root().as_str(), "coral");
    assert_eq!(namesake.call_root().as_str(), "coral.providers.workspace");

    let mut transaction = database.begin().await.unwrap();
    assert!(matches!(
        providers
            .install_coral_defined_in_transaction(
                &mut transaction,
                &context,
                workspace.id(),
                crate::CoralDefinedProvider::Builtin
            )
            .await,
        Err(Error::ProviderCallRootConflict)
    ));
    transaction.rollback().await.unwrap();
    let mut transaction = database.begin_read_snapshot().await.unwrap();
    let mut roots = crate::active_providers_in_transaction(&mut transaction, workspace.id())
        .await
        .unwrap()
        .iter()
        .map(|provider| provider.provider().call_root().as_str().to_string())
        .collect::<Vec<_>>();
    roots.sort_unstable();
    assert_eq!(roots, ["coral", "coral.providers.workspace"]);
    transaction.rollback().await.unwrap();
}

#[tokio::test]
async fn a_member_cannot_install_the_builtin_provider() {
    let (fixture, workspaces, providers) = test_modules().await;
    let database = fixture.database();
    let owner = organization_user(database.clone(), "user:owner", OrganizationRole::Member).await;
    let context = change_context(owner, 10, '1');
    let workspace = workspaces
        .create(&context, WorkspaceDisplayName::parse("Builtin").unwrap())
        .await
        .unwrap();
    let member = organization_user(database.clone(), "user:member", OrganizationRole::Member).await;
    workspaces
        .set_membership(&context, workspace.id(), &member, WorkspaceRole::Member)
        .await
        .unwrap();

    let mut transaction = database.begin().await.unwrap();
    let denied = providers
        .install_coral_defined_in_transaction(
            &mut transaction,
            &change_context(member, 11, '2'),
            workspace.id(),
            crate::CoralDefinedProvider::Builtin,
        )
        .await;
    assert!(
        matches!(
            denied,
            Err(Error::Workspace(coral_workspace::Error::PermissionDenied(
                _
            )))
        ),
        "{denied:?}"
    );
    assert_eq!(
        crate::active_providers_in_transaction(&mut transaction, workspace.id())
            .await
            .unwrap(),
        [] as [crate::ActiveProvider; 0]
    );
    transaction.rollback().await.unwrap();
}

#[derive(Debug, Clone, Copy)]
enum BuiltinChange {
    Rename,
    SetIcon,
    Reconfigure,
    Regenerate,
    ConnectAccount,
    RotateOAuthClientSecret,
    Delete,
}

/// An Owner can only disable or restore the Providers Coral defines, and
/// set their Tools' policy: disabling the Private Provider stops every
/// Private Tool. Every other change is rejected and changes nothing.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one table covers every change the Providers Coral defines refuse and the two the Built-in Provider allows"
)]
async fn an_owner_can_only_disable_and_restore_the_providers_coral_defines() {
    let harness = Harness::new().await;
    let (database, providers) = (harness.database.clone(), &harness.providers);
    let owner = organization_user(database.clone(), "user:owner", OrganizationRole::Member).await;
    let context = change_context(owner.clone(), 10, '1');
    let workspace = harness
        .workspaces
        .create(&context, WorkspaceDisplayName::parse("Builtin").unwrap())
        .await
        .unwrap();
    let mut transaction = database.begin().await.unwrap();
    let builtin = providers
        .install_coral_defined_in_transaction(
            &mut transaction,
            &context,
            workspace.id(),
            crate::CoralDefinedProvider::Builtin,
        )
        .await
        .unwrap()
        .skip_search();
    let private = providers
        .install_coral_defined_in_transaction(
            &mut transaction,
            &context,
            workspace.id(),
            crate::CoralDefinedProvider::Private,
        )
        .await
        .unwrap()
        .skip_search();
    transaction.commit().await.unwrap();
    let document = || {
        ProviderSetupSource::OpenApiDocument(
            OpenApiDocument::parse(CREDENTIAL_FREE_OPENAPI).expect("OpenAPI input"),
        )
    };
    // A Setup for a new Provider, so regeneration reaches the Built-in check.
    let unrelated_setup = providers
        .prepare_setup(&context, workspace.id(), document(), None)
        .await
        .unwrap();
    let events = || async {
        providers
            .list_lifecycle_events(&owner, workspace.id())
            .await
            .unwrap()
    };

    let refused = [
        BuiltinChange::Rename,
        BuiltinChange::SetIcon,
        BuiltinChange::Reconfigure,
        BuiltinChange::Regenerate,
        BuiltinChange::ConnectAccount,
        BuiltinChange::RotateOAuthClientSecret,
        BuiltinChange::Delete,
    ];
    for (provider, change) in refused
        .map(|change| (&builtin, change))
        .into_iter()
        .chain(refused.map(|change| (&private, change)))
    {
        let before = events().await.len();
        // The etag is current, so the refusal is the Call Root's.
        let read = provider.if_match();
        let result = match change {
            BuiltinChange::Rename => providers
                .rename_provider(
                    &context,
                    workspace.id(),
                    provider.id(),
                    &read,
                    ProviderDisplayName::parse("Renamed").unwrap(),
                )
                .await
                .map(drop),
            BuiltinChange::SetIcon => providers
                .set_provider_icon(
                    &context,
                    workspace.id(),
                    provider.id(),
                    &read,
                    Some(crate::ProviderIcon::parse(b"<svg/>".to_vec()).unwrap()),
                )
                .await
                .map(drop),
            BuiltinChange::Reconfigure => providers
                .prepare_setup(&context, workspace.id(), document(), Some(provider.id()))
                .await
                .map(drop),
            BuiltinChange::Regenerate => providers
                .prepare_regeneration(
                    &context,
                    &read,
                    ProviderRegenerationRequest::new(
                        ManagementRequestId::parse("15000000-0000-4000-8000-000000000611").unwrap(),
                        workspace.id().clone(),
                        provider.id().clone(),
                        unrelated_setup.id().clone(),
                        1,
                    ),
                )
                .await
                .map(drop),
            BuiltinChange::ConnectAccount => harness
                .accounts
                .start_authorization(
                    &context,
                    workspace.id(),
                    provider.id(),
                    crate::account::OAuthClient::from_provider(
                        "https://coral.example.test/oauth/callback".into(),
                    )
                    .unwrap(),
                    ManagementRequestId::parse("15000000-0000-4000-8000-000000000612").unwrap(),
                )
                .await
                .map(drop),
            BuiltinChange::RotateOAuthClientSecret => {
                harness
                    .accounts
                    .rotate_oauth_client_secret(
                        &context,
                        workspace.id(),
                        provider.id(),
                        "client",
                        Secret::new("rotated-secret".into()).unwrap(),
                    )
                    .await
            }
            BuiltinChange::Delete => providers
                .delete_provider(&context, workspace.id(), provider.id(), &read)
                .await
                .map(drop),
        };
        assert!(
            matches!(result, Err(Error::BuiltinProviderManaged)),
            "{change:?}: {result:?}"
        );
        assert_eq!(events().await.len(), before, "{change:?} records no event");
        let mut transaction = database.begin_read_snapshot().await.unwrap();
        let current = if provider.call_root() == &ProviderCallRoot::PRIVATE {
            crate::authored_tool_provider_in_transaction(
                &mut transaction,
                workspace.id(),
                coral_catalog::AuthoredToolKind::Private,
            )
            .await
            .unwrap()
        } else {
            crate::active_providers_in_transaction(&mut transaction, workspace.id())
                .await
                .unwrap()
                .into_iter()
                .map(|active| active.provider().clone())
                .find(|current| current.id() == provider.id())
        };
        assert_eq!(current.as_ref(), Some(provider), "{change:?}");
        transaction.rollback().await.unwrap();
    }

    for (provider, at) in [(&builtin, 20), (&private, 40)] {
        let before = events().await.len();
        let disabled = providers
            .disable_provider(
                &change_context(owner.clone(), at, '2'),
                workspace.id(),
                provider.id(),
                &provider.if_match(),
            )
            .await
            .unwrap();
        assert_eq!(disabled.state(), ProviderState::Disabled);
        let restored = providers
            .restore_provider(
                &change_context(owner.clone(), at + 10, '3'),
                workspace.id(),
                provider.id(),
                &disabled.if_match(),
            )
            .await
            .unwrap();
        assert_eq!(restored.state(), ProviderState::Active);
        let actions = events()
            .await
            .iter()
            .skip(before)
            .map(crate::AdministrativeLifecycleEvent::action)
            .collect::<Vec<_>>();
        assert_eq!(
            actions,
            [
                LifecycleAction::ProviderDisabled,
                LifecycleAction::ProviderRestored
            ],
            "{:?}",
            provider.call_root()
        );
    }
}

/// Coral defines the Built-in Provider's catalog in Rust, so it has no source
/// for an Owner to read, refresh or replace. A Provider an Owner adds keeps its
/// source beside it.
#[tokio::test]
async fn only_a_provider_an_owner_adds_has_a_source_to_inspect() {
    let (fixture, workspaces, providers) = test_modules().await;
    let database = fixture.database();
    let owner = organization_user(database.clone(), "user:owner", OrganizationRole::Member).await;
    let context = change_context(owner.clone(), 10, '1');
    let workspace = workspaces
        .create(&context, WorkspaceDisplayName::parse("Builtin").unwrap())
        .await
        .unwrap();
    let mut transaction = database.begin().await.unwrap();
    let builtin = providers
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
    let added = publish_provider(
        &providers,
        &context,
        workspace.id(),
        CREDENTIAL_FREE_OPENAPI,
        "added",
        CredentialRoute::None,
    )
    .await;

    let source = providers
        .inspect_provider_source(&owner, workspace.id(), builtin.id())
        .await;
    assert!(
        matches!(source, Err(Error::BuiltinProviderManaged)),
        "{source:?}"
    );
    let source = providers
        .inspect_provider_source(&owner, workspace.id(), added.id())
        .await
        .unwrap();
    assert_eq!(
        (source.url, source.kind),
        (None, ProviderSetupInputKind::OpenApi),
        "an uploaded OpenAPI document has no URL"
    );
}

/// Catalog B: this Coral version's Tools plus a read-only one it does
/// not perform, as a later Coral version could define.
fn catalog_b() -> BuiltinCatalog {
    BuiltinCatalog::with_unknown_tools([(
        "listThings",
        ToolHints::new(Some(true), None, None, None),
    )])
    .unwrap()
}

/// `keys` plus catalog B's `listThings`, in Tool Key order.
fn with_list_things(keys: &[String]) -> Vec<String> {
    let mut keys = keys.to_vec();
    keys.push("listThings".to_string());
    keys.sort();
    keys
}

fn running() -> BuiltinCatalog {
    BuiltinCatalog::running().unwrap()
}

/// A Provider Module over the same database that serves `catalog`, as a
/// process of another Coral version would.
fn serving(providers: &ProviderModule, catalog: BuiltinCatalog) -> ProviderModule {
    ProviderModule::new(
        coral_outbound::DestinationPolicy::default(),
        providers.database.clone(),
        providers.workspaces.clone(),
        catalog,
        coral_catalog::SchemaGraphCache::with_default_budget(),
    )
}

/// A Workspace created at time 10 by `owner` with this Coral version's catalog.
struct BuiltinWorkspace {
    fixture: coral_test_support::TestDatabase,
    workspaces: coral_workspace::WorkspaceModule,
    providers: ProviderModule,
    owner: coral_workspace::AuthenticatedUser,
    workspace: coral_workspace::Workspace,
    builtin: crate::Provider,
}

impl BuiltinWorkspace {
    async fn new() -> Self {
        let (fixture, workspaces, providers) = test_modules().await;
        let database = fixture.database();
        let owner =
            organization_user(database.clone(), "user:owner", OrganizationRole::Member).await;
        let context = change_context(owner.clone(), 10, '1');
        let workspace = workspaces
            .create(&context, WorkspaceDisplayName::parse("Builtin").unwrap())
            .await
            .unwrap();
        let mut transaction = database.begin().await.unwrap();
        let builtin = providers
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
        Self {
            fixture,
            workspaces,
            providers,
            owner,
            workspace,
            builtin,
        }
    }

    async fn current(&self) -> crate::Provider {
        self.providers
            .inspect_provider(&self.owner, self.workspace.id(), self.builtin.id())
            .await
            .unwrap()
    }

    /// A process that serves `served` boots at `at`: it replaces each outdated
    /// Generation in its own transaction. Returns the Providers it updated.
    async fn boot(&self, served: &BuiltinCatalog, at: i64) -> Vec<crate::ProviderId> {
        let process = serving(&self.providers, served.clone());
        let mut updated = Vec::new();
        for outdated in process.outdated_builtin_generations(None).await.unwrap() {
            if process
                .update_builtin_catalog(&outdated, UnixNanos::new(at))
                .await
                .unwrap()
                .skip_search()
            {
                updated.push(outdated.provider_id().clone());
            }
        }
        updated
    }

    /// The Tool at `call_path` as the Owner's call resolves it at `at`.
    async fn resolved(&self, call_path: &str, at: i64) -> crate::ResolvedInvocationTool {
        let owner = AuthenticatedPrincipal::user(self.owner.clone());
        let database = self.fixture.database();
        let mut transaction = database.begin().await.unwrap();
        let resolved = self
            .providers
            .resolve_invocation_tool_in_transaction(
                &mut transaction,
                self.workspace.id(),
                crate::InvocationCaller::new(&self.workspaces, &owner, UnixNanos::new(at)),
                call_path,
            )
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("the Owner reaches {call_path}"));
        transaction.rollback().await.unwrap();
        resolved
    }

    /// The Tool Keys the Built-in Provider serves.
    async fn keys(&self) -> Vec<String> {
        self.providers
            .inspect_catalog_page(
                &self.owner,
                self.workspace.id(),
                self.builtin.id(),
                &coral_test_support::page_request(None, 100),
            )
            .await
            .unwrap()
            .items
            .into_iter()
            .map(|tool| tool.listing.key.as_str().to_string())
            .collect()
    }

    async fn events(&self) -> Vec<crate::AdministrativeLifecycleEvent> {
        self.providers
            .list_lifecycle_events(&self.owner, self.workspace.id())
            .await
            .unwrap()
    }

    /// An Agent the Owner registers at `at`, authenticated then.
    async fn agent(&self, at: i64) -> AuthenticatedPrincipal {
        let issued = self
            .workspaces
            .create_agent(
                &change_context(self.owner.clone(), at, '3'),
                &RequestId::generate(),
                self.workspace.id(),
                AgentDisplayName::parse("Worker").unwrap(),
                None,
            )
            .await
            .unwrap();
        self.workspaces
            .authenticate_agent(
                self.workspace.id(),
                issued.credential.expose(),
                coral_db::UnixNanos::new(at),
            )
            .await
            .unwrap()
    }

    async fn member(&self, name: &str) -> coral_workspace::AuthenticatedUser {
        let member =
            organization_user(self.fixture.database(), name, OrganizationRole::Member).await;
        self.workspaces
            .set_membership(
                &change_context(self.owner.clone(), 11, '1'),
                self.workspace.id(),
                &member,
                WorkspaceRole::Member,
            )
            .await
            .unwrap();
        member
    }
}

#[derive(Debug, Clone, Copy)]
enum Arranged {
    Active,
    Disabled,
    Archived,
}

/// Each boot moves the Built-in Provider to the booting Coral's catalog once,
/// forward or back, in any Provider or Workspace state, and records one
/// `provider.updated` event with Coral as actor. A boot with the catalog the
/// Workspace already pins changes nothing, and an Owner-added Provider never
/// updates.
#[tokio::test]
async fn each_boot_moves_the_builtin_provider_to_the_booting_catalog_once() {
    for arranged_as in [Arranged::Active, Arranged::Disabled, Arranged::Archived] {
        let arranged = BuiltinWorkspace::new().await;
        let context = change_context(arranged.owner.clone(), 15, '2');
        publish_provider(
            &arranged.providers,
            &context,
            arranged.workspace.id(),
            CREDENTIAL_FREE_OPENAPI,
            "weather",
            CredentialRoute::None,
        )
        .await;
        match arranged_as {
            Arranged::Active => {}
            Arranged::Disabled => {
                arranged
                    .providers
                    .disable_provider(
                        &context,
                        arranged.workspace.id(),
                        arranged.builtin.id(),
                        &arranged.builtin.if_match(),
                    )
                    .await
                    .unwrap();
            }
            Arranged::Archived => {
                arranged
                    .workspaces
                    .archive(&context, arranged.workspace.id(), &IfMatch::any())
                    .await
                    .unwrap();
            }
        }
        let state = arranged.current().await.state();
        let before = arranged.events().await.len();
        assert!(
            arranged.boot(&running(), 20).await.is_empty(),
            "{arranged_as:?}: the Workspace already pins this catalog"
        );
        let running_keys = arranged.keys().await;

        let mut with_sub_agent = running_keys.clone();
        with_sub_agent.splice(2..2, ["agent", "cancelAgent"].map(String::from));
        // A newer Coral boots, a rollback boots this one again, then the
        // deployment configures a Sub-agent.
        for (served, at, keys) in [
            (catalog_b(), 30, with_list_things(&running_keys)),
            (running(), 40, running_keys.clone()),
            (
                BuiltinCatalog::with_sub_agent().unwrap(),
                50,
                with_sub_agent,
            ),
        ] {
            assert_eq!(
                arranged.boot(&served, at).await,
                [arranged.builtin.id().clone()],
                "{arranged_as:?}"
            );
            assert_eq!(arranged.keys().await, keys, "{arranged_as:?}");
            assert!(
                arranged.boot(&served, at + 1).await.is_empty(),
                "{arranged_as:?}: the next boot finds the catalog pinned"
            );
        }

        assert_eq!(arranged.current().await.state(), state, "{arranged_as:?}");
        let events = arranged.events().await;
        let Some(updates @ [_, _, _]) = events.get(before..) else {
            panic!("{arranged_as:?}: each move records one event: {events:?}");
        };
        for event in updates {
            assert_eq!(event.action(), LifecycleAction::ProviderUpdated);
            assert!(matches!(event.actor(), LifecycleActor::Coral), "{event:?}");
            assert_eq!(event.target_id(), arranged.builtin.id().to_string());
            assert_eq!(
                event.changed_field_paths(),
                ["provider.active_generation", "catalog"]
            );
        }
    }
}

/// Two processes that boot together each try the update; one replaces the
/// Generation, and the other then finds another one active.
#[tokio::test]
async fn two_processes_that_boot_together_activate_one_generation() {
    let arranged = BuiltinWorkspace::new().await;
    let before = arranged.events().await.len();
    let keys = with_list_things(&arranged.keys().await);
    let first = serving(&arranged.providers, catalog_b());
    let peer = std::sync::Arc::new(arranged.fixture.connect_peer().await.unwrap());
    let second = ProviderModule::new(
        coral_outbound::DestinationPolicy::default(),
        peer.clone(),
        coral_workspace::WorkspaceModule::new(peer.clone()),
        catalog_b(),
        coral_catalog::SchemaGraphCache::with_default_budget(),
    );
    let [outdated] = first
        .outdated_builtin_generations(None)
        .await
        .unwrap()
        .try_into()
        .expect("the Built-in Provider pins the running catalog");
    let update = |process: &ProviderModule, at| {
        let process = process.clone();
        let outdated = outdated.clone();
        async move { process.update_builtin_catalog(&outdated, at).await.unwrap() }
    };

    let (left, right) = tokio::join!(
        update(&first, UnixNanos::new(20)),
        update(&second, UnixNanos::new(21)),
    );

    // The winner tells search to read its Generation and drop the outdated
    // one; the process that found it replaced tells search nothing.
    let (left, right) = (left.into_parts(), right.into_parts());
    let (winner, loser) = if left.0 { (left, right) } else { (right, left) };
    assert!(winner.0 && !loser.0, "{winner:?} {loser:?}");
    let crate::SearchChange::Activated(activated) = &winner.1 else {
        panic!("an update activates a Generation: {:?}", winner.1);
    };
    assert_eq!(activated.provider(), outdated.provider_id());
    assert_eq!(activated.replaced(), Some(outdated.generation_id()));
    assert_ne!(activated.generation(), outdated.generation_id());
    assert_eq!(loser.1, crate::SearchChange::Unchanged);
    assert_eq!(arranged.keys().await, keys);
    assert_eq!(arranged.events().await.len(), before + 1);
}

// Catches: a disabled Provider left out of the list though it still holds its
// namespace, one that still offers Tools to call, or a list whose order
// or account facts a Program cannot rely on.
#[tokio::test]
async fn published_providers_lists_every_provider_in_creation_order() {
    let arranged = BuiltinWorkspace::new().await;
    let workspace = arranged.workspace.id();
    let weather = publish_provider(
        &arranged.providers,
        &change_context(arranged.owner.clone(), 15, '2'),
        workspace,
        CREDENTIAL_FREE_OPENAPI,
        "weather",
        CredentialRoute::None,
    )
    .await;
    publish_provider(
        &arranged.providers,
        &change_context(arranged.owner.clone(), 16, '3'),
        workspace,
        crate::account_tests::CREDENTIAL_REQUIRED_OPENAPI,
        "private",
        CredentialRoute::Caller,
    )
    .await;
    arranged
        .providers
        .disable_provider(
            &change_context(arranged.owner.clone(), 17, '4'),
            workspace,
            weather.id(),
            &weather.if_match(),
        )
        .await
        .unwrap();

    let listed = crate::tests::published_providers(
        &arranged.providers,
        &AuthenticatedPrincipal::user(arranged.owner.clone()),
        workspace,
    )
    .await
    .unwrap();

    assert_eq!(
        listed
            .iter()
            .map(|published| (
                published.provider.call_root().as_str(),
                published.provider.state(),
                published.authentication,
                published.tools.len(),
                published.account_required,
            ))
            .collect::<Vec<_>>(),
        [
            (
                "coral",
                ProviderState::Active,
                AuthenticationKind::None,
                arranged.keys().await.len(),
                false,
            ),
            // A disabled Provider offers no Tool to call.
            (
                "coral.providers.weather",
                ProviderState::Disabled,
                AuthenticationKind::None,
                0,
                false,
            ),
            // The Owner has not connected an Account yet.
            (
                "coral.providers.private",
                ProviderState::Active,
                AuthenticationKind::Bearer,
                1,
                true,
            ),
        ]
    );
}

// Catches: a management read that disagrees with discovery on what a
// Principal reaches: in the list, by its ID, or through its Tools; or
// listProviders refusing an Agent.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one table walks each management read for each Principal"
)]
async fn management_reads_show_each_principal_the_builtin_tools_it_reaches() {
    let arranged = BuiltinWorkspace::new().await;
    let workspace = arranged.workspace.id();
    publish_provider(
        &arranged.providers,
        &change_context(arranged.owner.clone(), 15, '2'),
        workspace,
        CREDENTIAL_FREE_OPENAPI,
        "added",
        CredentialRoute::None,
    )
    .await;
    let member = arranged.member("user:member").await;
    let agent = arranged.agent(16).await;
    let listed = ["coral", "coral.providers.added"];
    let roots = |providers: Vec<&crate::Provider>| {
        providers
            .into_iter()
            .map(|provider| provider.call_root().as_str().to_owned())
            .collect::<Vec<_>>()
    };

    for (principal, reached) in [
        (
            AuthenticatedPrincipal::user(arranged.owner.clone()),
            &[
                "addCustomTool",
                "addProvider",
                "getPolicy",
                "getProvider",
                "listProviders",
                "removeCustomTool",
                "search",
                "updateCustomTool",
                "updatePolicy",
                "updateProvider",
            ][..],
        ),
        (
            AuthenticatedPrincipal::user(member),
            &[
                "addCustomTool",
                "getPolicy",
                "listProviders",
                "removeCustomTool",
                "search",
                "updateCustomTool",
            ][..],
        ),
        (
            agent,
            &[
                "addCustomTool",
                "getPolicy",
                "listProviders",
                "removeCustomTool",
                "search",
                "updateCustomTool",
            ][..],
        ),
    ] {
        let providers = &arranged.providers;
        let published = crate::tests::published_providers(providers, &principal, workspace)
            .await
            .unwrap();
        assert_eq!(
            roots(
                published
                    .iter()
                    .map(|published| &published.provider)
                    .collect()
            ),
            listed,
            "{principal:?}"
        );
        let builtin_keys = published
            .first()
            .expect("the Built-in Provider comes first")
            .tools
            .iter()
            .map(|tool| tool.key().as_str())
            .collect::<Vec<_>>();
        assert_eq!(builtin_keys, reached, "{principal:?}");
        // Only a User inspects the Workspace's Providers in Reef.
        let Some(actor) = principal.authenticated_user() else {
            continue;
        };
        let inspected = providers.listed_providers(actor, workspace).await.unwrap();
        assert_eq!(roots(inspected.iter().collect()), listed, "{actor:?}");
        let database = arranged.fixture.database();
        let mut tx = database.begin_read_snapshot().await.unwrap();
        let evidence = arranged
            .workspaces
            .check_in_transaction(&mut tx, actor, workspace, WorkspaceAction::Inspect)
            .await
            .unwrap();
        let readiness = crate::access::inspect_provider_readiness_in_transaction(
            &mut tx, actor, &evidence, None,
        )
        .await
        .unwrap();
        tx.rollback().await.unwrap();
        assert_eq!(
            roots(readiness.iter().map(|ready| &ready.provider).collect()),
            listed,
            "{actor:?}"
        );

        let builtin = arranged.builtin.id();
        let one = providers.inspect_provider(actor, workspace, builtin).await;
        assert_eq!(one.unwrap().id(), builtin, "{actor:?}");
        // One Tool a page: a Tool left out must not cost the
        // page its lookahead row, nor add one.
        for page_size in [1, 100] {
            let page = providers
                .inspect_catalog_page(
                    actor,
                    workspace,
                    builtin,
                    &coral_test_support::page_request(None, page_size),
                )
                .await
                .unwrap();
            let keys = page
                .items
                .iter()
                .map(|tool| tool.listing.key.as_str())
                .collect::<Vec<_>>();
            let limit = usize::try_from(page_size).unwrap();
            let expected_items = reached.iter().copied().take(limit).collect::<Vec<_>>();
            let expected_next = (reached.len() > limit)
                .then(|| reached.get(limit - 1).copied())
                .flatten();
            assert_eq!(keys, expected_items, "{actor:?}, page of {page_size}");
            assert_eq!(
                page.next_after.as_ref().map(coral_catalog::ToolKey::as_str),
                expected_next,
                "{actor:?}, next_after for page of {page_size}"
            );

            let mut tx = database.begin_read_snapshot().await.unwrap();
            let listed =
                crate::tool_listings_in_transaction(&mut tx, &evidence, builtin, None, page_size)
                    .await
                    .unwrap();
            tx.rollback().await.unwrap();
            let keys = listed
                .iter()
                .map(|tool| tool.key.as_str())
                .collect::<Vec<_>>();
            let expected_lookahead = reached.iter().copied().take(limit + 1).collect::<Vec<_>>();
            assert_eq!(
                keys, expected_lookahead,
                "listing for {actor:?}, page of {page_size}"
            );
        }
        for key in [
            "addProvider",
            "listProviders",
            "getProvider",
            "getPolicy",
            "search",
            "updatePolicy",
            "updateProvider",
        ] {
            let summary = providers
                .inspect_tool_summary(actor, workspace, builtin, key)
                .await;
            if reached.contains(&key) {
                assert_eq!(summary.unwrap().listing.key.as_str(), key, "{actor:?}");
            } else {
                assert!(matches!(summary, Err(Error::ToolNotFound)), "{actor:?}");
            }
        }
    }
}

/// One Provider a boot installed in a Workspace, and the change it hands
/// Universal Search.
type BootInstall = (
    WorkspaceId,
    CoralDefinedProvider,
    crate::Provider,
    crate::SearchChange,
);

/// What `process`'s boot at `at` installed. An install that lost a race
/// reports no Provider, and it is left out.
async fn boot_installs(process: &ProviderModule, at: i64) -> Vec<BootInstall> {
    let installs: Vec<MissingCoralDefinedProvider> = process
        .install_missing_coral_defined(UnixNanos::new(at))
        .await
        .unwrap();
    installs
        .into_iter()
        .filter_map(|missing| {
            let (workspace, provider) = (missing.workspace_id().clone(), missing.provider());
            let (installed, search) = missing.into_installed().unwrap().into_parts();
            installed.map(|installed| (workspace, provider, installed, search))
        })
        .collect()
}

/// The lifecycle action that records a Coral-defined Provider's install.
const fn install_action(provider: CoralDefinedProvider) -> LifecycleAction {
    match provider {
        CoralDefinedProvider::Builtin => LifecycleAction::BuiltinProviderInstalled,
        CoralDefinedProvider::Private => LifecycleAction::PrivateProviderInstalled,
        CoralDefinedProvider::Shared => LifecycleAction::SharedProviderInstalled,
    }
}

// Catches: a boot that misses a Workspace without the Built-in, Private or
// Shared Provider (one created before Coral had it, or archived), installs a second
// one where it exists, records anyone but Coral as its actor, or leaves
// Universal Search without the Built-in Provider's first Generation.
#[tokio::test]
async fn a_boot_installs_each_coral_defined_provider_only_where_a_workspace_has_none() {
    // `arranged`'s Workspace has only its Built-in Provider, as one created
    // before Coral had the Private and Shared Providers.
    let arranged = BuiltinWorkspace::new().await;
    let context = change_context(arranged.owner.clone(), 15, '2');
    let mut created = Vec::new();
    for name in ["Complete", "Earlier", "Archived"] {
        created.push(
            arranged
                .workspaces
                .create(&context, WorkspaceDisplayName::parse(name).unwrap())
                .await
                .unwrap(),
        );
    }
    let [complete, earlier, archived] = created.as_slice() else {
        unreachable!("three Workspaces were created");
    };
    // `complete` has every one, as creating a Workspace installs them.
    let database = arranged.fixture.database();
    let mut transaction = database.begin().await.unwrap();
    let at_creation = arranged
        .providers
        .install_every_coral_defined_in_transaction(&mut transaction, &context, complete.id())
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    assert_eq!(
        at_creation
            .into_iter()
            .map(|installed| installed.skip_search().call_root().clone())
            .collect::<Vec<_>>(),
        CoralDefinedProvider::ALL.map(CoralDefinedProvider::call_root),
    );
    arranged
        .workspaces
        .archive(&context, archived.id(), &IfMatch::any())
        .await
        .unwrap();
    let events = async |workspace: &coral_workspace::Workspace| {
        arranged
            .providers
            .list_lifecycle_events(&arranged.owner, workspace.id())
            .await
            .unwrap()
    };
    let before = events(complete).await.len();

    let boot = boot_installs(&arranged.providers, 20).await;

    let mut lacked = boot
        .iter()
        .map(|(workspace, provider, _installed, _search)| (workspace.clone(), *provider))
        .collect::<Vec<_>>();
    let mut expected = vec![
        (
            arranged.workspace.id().clone(),
            CoralDefinedProvider::Private,
        ),
        (
            arranged.workspace.id().clone(),
            CoralDefinedProvider::Shared,
        ),
    ];
    for workspace in [earlier, archived] {
        expected
            .extend(CoralDefinedProvider::ALL.map(|provider| (workspace.id().clone(), provider)));
    }
    let order = |(workspace, provider): &(WorkspaceId, CoralDefinedProvider)| {
        (workspace.clone(), provider.call_root().as_str().to_owned())
    };
    lacked.sort_by_key(order);
    expected.sort_by_key(order);
    assert_eq!(lacked, expected);
    for (workspace, provider, installed, search) in &boot {
        assert_eq!(installed.workspace_id(), workspace, "{provider:?}");
        assert_eq!(installed.call_root(), &provider.call_root(), "{provider:?}");
        // Search reads the installed Built-in Provider's first Generation;
        // the Private and Shared Providers' declare no Tool.
        match (provider, search) {
            (CoralDefinedProvider::Builtin, crate::SearchChange::Activated(activated)) => {
                assert_eq!(activated.workspace(), workspace);
                assert_eq!(activated.provider(), installed.id());
                assert_eq!(activated.replaced(), None);
            }
            (
                CoralDefinedProvider::Private | CoralDefinedProvider::Shared,
                crate::SearchChange::Unchanged,
            ) => {}
            other => panic!("an install names what it activated: {other:?}"),
        }
    }

    // A second boot finds every Workspace complete.
    assert_eq!(boot_installs(&arranged.providers, 21).await, []);
    assert_eq!(events(complete).await.len(), before);
    let recorded = events(earlier).await;
    for provider in CoralDefinedProvider::ALL {
        let [event] = recorded
            .iter()
            .filter(|event| event.action() == install_action(provider))
            .collect::<Vec<_>>()
            .try_into()
            .expect("the install records one event");
        assert!(
            matches!(event.actor(), LifecycleActor::Coral),
            "{provider:?}: {event:?}"
        );
    }
}

/// Two processes that boot together each try every install; one installs
/// each Provider, and the other then finds the Workspace has it.
#[tokio::test]
async fn two_processes_that_boot_together_install_each_coral_defined_provider_once() {
    let (fixture, workspaces, first) = test_modules().await;
    let owner = organization_user(fixture.database(), "user:owner", OrganizationRole::Member).await;
    let workspace = workspaces
        .create(
            &change_context(owner, 10, '1'),
            WorkspaceDisplayName::parse("Earlier").unwrap(),
        )
        .await
        .unwrap();
    let peer = std::sync::Arc::new(fixture.connect_peer().await.unwrap());
    let second = ProviderModule::new(
        coral_outbound::DestinationPolicy::default(),
        peer.clone(),
        coral_workspace::WorkspaceModule::new(peer.clone()),
        running(),
        coral_catalog::SchemaGraphCache::with_default_budget(),
    );
    let (left, right) = tokio::join!(boot_installs(&first, 20), boot_installs(&second, 21));

    for provider in CoralDefinedProvider::ALL {
        let installs = left
            .iter()
            .chain(&right)
            .filter(|(installed_in, installed, _provider, _search)| {
                installed_in == workspace.id() && *installed == provider
            })
            .count();
        assert_eq!(installs, 1, "{provider:?}: {left:?} {right:?}");
    }
    assert!(
        boot_installs(&first, 22).await.is_empty(),
        "a later boot finds the Workspace complete"
    );
}

/// ADR 0036: a Program cannot set or change a Secret Reference, so it cannot probe a
/// store through the setup check. Only the private gRPC adapter calls the entry points
/// that save one; the gRPC wire test shows the MCP audience has no such RPC.
#[test]
fn only_the_private_grpc_adapter_saves_a_secret_reference() {
    fn sources(dir: &std::path::Path, found: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            if path.is_dir() {
                if !matches!(name.as_str(), "tests" | "target" | "generated") {
                    sources(&path, found);
                }
            } else if path.extension().is_some_and(|extension| extension == "rs")
                && !name.ends_with("tests.rs")
            {
                found.push(path);
            }
        }
    }
    let crates = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap();
    let mut found = Vec::new();
    sources(crates, &mut found);
    let mut callers: Vec<String> = found
        .iter()
        .filter(|path| {
            let text = std::fs::read_to_string(path).unwrap();
            ["submit_fields(", "authorize_setup_fields("]
                .iter()
                .any(|entry| text.contains(entry))
        })
        .map(|path| {
            path.strip_prefix(crates)
                .unwrap()
                .components()
                .next()
                .unwrap()
                .as_os_str()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    callers.sort();
    callers.dedup();
    assert!(!callers.is_empty(), "the scan found the entry points");
    for caller in &callers {
        assert!(
            ["coral-provider", "coral-grpc"].contains(&caller.as_str()),
            "{caller} saves a Secret Reference"
        );
    }
}
