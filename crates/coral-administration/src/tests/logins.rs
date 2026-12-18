//! Login provisioning creates `General` for the bootstrap Organization Owner
//! when the Organization has zero Workspaces.
use std::sync::Arc;

use crate::{Error, LoginWorkflow, WorkspaceWorkflow};
use coral_auth::{
    LoginProvisioning, LoginResolution, SignInCredentialJoin, UserDirectory, UserIdentifier,
    UserIdentifierKind, VerifiedLogin,
};
use coral_db::{Database, UnixNanos};
use coral_provider::{LifecycleAction, LifecycleActor, ProviderModule};
use coral_search::SearchIndex;
use coral_search::test_fixtures::indexed_tools;
use coral_test_support::TestDatabase;
use coral_workspace::{
    AuthenticatedUser, AuthoritySource, ChangeContext, IfMatch, OrganizationModule,
    OrganizationRole, RequestId, TraceId, UserId, WorkspaceDisplayName, WorkspaceModule,
    WorkspaceRole, WorkspaceState,
};

const ISSUER: &str = "https://issuer.example.test";

struct Fixture {
    db: TestDatabase,
    organization: OrganizationModule,
    workspaces: WorkspaceModule,
    providers: ProviderModule,
    index: SearchIndex,
}

impl Fixture {
    async fn new() -> Self {
        let db = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let database = db.database();
        let organization = OrganizationModule::new(database.clone());
        let (workspaces, providers) = workspace_and_providers(&database);
        let index = SearchIndex::new(database, std::time::Duration::from_mins(5));
        Self {
            db,
            organization,
            workspaces,
            providers,
            index,
        }
    }

    fn login_workflow(&self, bootstrap_owner: Option<UserIdentifier<'_>>) -> LoginWorkflow {
        build_workflow(self.db.database(), self.index.clone(), bootstrap_owner)
    }

    async fn assert_general_workspace_ready(
        &self,
        owner: &AuthenticatedUser,
        owner_id: &UserId,
        case: &str,
    ) {
        let listed = self.workspaces.list(owner).await.unwrap();
        let [general] = listed.as_slice() else {
            panic!("{case}: expected 1 Workspace, got {listed:?}");
        };
        assert_eq!(general.display_name().as_str(), "General", "{case}");
        assert_eq!(general.state(), WorkspaceState::Active, "{case}");

        let (membership, _meta, enabled) = self
            .workspaces
            .inspect_membership(owner, general.id(), owner_id)
            .await
            .unwrap();
        assert_eq!(membership.role(), WorkspaceRole::Owner, "{case}");
        assert!(enabled, "{case}");

        let events = self
            .providers
            .list_lifecycle_events(owner, general.id())
            .await
            .unwrap();
        let expected_actor = LifecycleActor::User {
            user_id: owner_id.clone(),
            authority_source: AuthoritySource::WorkspaceMembership,
        };
        for expected in [
            LifecycleAction::BuiltinProviderInstalled,
            LifecycleAction::PrivateProviderInstalled,
            LifecycleAction::SharedProviderInstalled,
        ] {
            let event = events
                .iter()
                .find(|event| event.action() == expected)
                .unwrap_or_else(|| panic!("{case}: missing {expected:?}"));
            assert_eq!(event.actor(), &expected_actor, "{case}: {expected:?}");
        }
        assert!(
            !indexed_tools(&self.db.database(), general.id())
                .await
                .unwrap()
                .is_empty(),
            "{case}"
        );
    }
}

fn workspace_and_providers(database: &Arc<Database>) -> (WorkspaceModule, ProviderModule) {
    let workspaces = WorkspaceModule::new(database.clone());
    let providers = ProviderModule::with_running_catalog(
        coral_outbound::DestinationPolicy::default(),
        database.clone(),
        workspaces.clone(),
    );
    (workspaces, providers)
}

fn build_workflow(
    database: Arc<Database>,
    index: SearchIndex,
    bootstrap_owner: Option<UserIdentifier<'_>>,
) -> LoginWorkflow {
    let (workspaces_module, providers) = workspace_and_providers(&database);
    let mut directory = UserDirectory::new(database.clone());
    if let Some(owner) = bootstrap_owner {
        directory = directory.with_bootstrap_owner(owner);
    }
    LoginWorkflow::new(
        database.clone(),
        directory,
        WorkspaceWorkflow::new(database, workspaces_module, providers, index),
    )
}

fn peer_workflow(database: Arc<Database>, bootstrap_owner: UserIdentifier<'_>) -> LoginWorkflow {
    let index = SearchIndex::inert(database.clone());
    build_workflow(database, index, Some(bootstrap_owner))
}

fn subject_login(subject: &str, at: i64) -> VerifiedLogin<'_> {
    VerifiedLogin::oidc(ISSUER, subject, None, UnixNanos::new(at))
}

fn name_id_login(name_id: &str, at: i64) -> VerifiedLogin<'_> {
    VerifiedLogin::name_id(name_id, None, UnixNanos::new(at))
}

#[tokio::test]
async fn bootstrap_owner_sign_in_to_empty_organization_creates_general_once_for_each_identifier_kind()
 {
    type MakeLogin = fn(&'static str, i64) -> VerifiedLogin<'static>;
    let cases: [(&str, UserIdentifier<'static>, MakeLogin, MakeLogin); 2] = [
        (
            "OIDC Subject after an earlier Member sign-in",
            UserIdentifier::new(UserIdentifierKind::Subject, "owner-id"),
            subject_login,
            subject_login,
        ),
        (
            "SAML NameID on a fresh deployment",
            UserIdentifier::new(UserIdentifierKind::NameId, "owner-id"),
            name_id_login,
            name_id_login,
        ),
    ];

    for (case, bootstrap_owner, member_login, owner_login) in cases {
        let f = Fixture::new().await;
        let workflow = f.login_workflow(Some(bootstrap_owner));

        // Even if a regular Member signs in first (creating zero Workspaces),
        // the Organization still has zero Workspaces when the bootstrap Owner arrives.
        let LoginProvisioning::Provisioned(early_member_id) = workflow
            .provision_login(member_login("member-id", 50))
            .await
            .unwrap()
        else {
            panic!("{case}: expected provisioned Member");
        };
        let early_member = f
            .organization
            .resolve_user_authority(&early_member_id)
            .await
            .unwrap();
        assert!(
            f.workspaces.list(&early_member).await.unwrap().is_empty(),
            "{case}: regular Member's first sign-in creates no Workspace"
        );

        let LoginProvisioning::Provisioned(owner_id) = workflow
            .provision_login(owner_login("owner-id", 100))
            .await
            .unwrap()
        else {
            panic!("{case}: expected provisioned bootstrap Owner");
        };
        f.index.settled().await;

        let owner = f
            .organization
            .resolve_user_authority(&owner_id)
            .await
            .unwrap();
        assert_eq!(
            owner.organization_role(),
            Some(OrganizationRole::Owner),
            "{case}"
        );
        f.assert_general_workspace_ready(&owner, &owner_id, case)
            .await;
        assert!(
            f.workspaces.list(&early_member).await.unwrap().is_empty(),
            "{case}: earlier Member receives no Membership in General"
        );

        // Repeated sign-in by the bootstrap Owner creates no second Workspace.
        assert_eq!(
            workflow
                .provision_login(owner_login("owner-id", 200))
                .await
                .unwrap(),
            LoginProvisioning::Provisioned(owner_id),
            "{case}"
        );
        assert_eq!(
            f.workspaces
                .list_organization_workspaces(&owner, &coral_test_support::page_request(None, 100))
                .await
                .unwrap()
                .items
                .len(),
            1,
            "{case}"
        );
        f.index.stop();
        f.index.stopped().await;
    }
}

#[derive(Clone, Copy)]
enum NoCreationCase {
    NoBootstrapConfigured,
    NonBootstrapSubject,
    WrongIdentifierKind,
    ExistingActiveWorkspace,
    ExistingArchivedWorkspace,
    DisabledBootstrapOwner,
    DemotedBootstrapIdentifier,
    IssuerMismatch,
}

impl NoCreationCase {
    async fn prepare(
        self,
        f: &Fixture,
        inspector: &AuthenticatedUser,
        configured: UserIdentifier<'_>,
    ) {
        match self {
            Self::ExistingActiveWorkspace | Self::ExistingArchivedWorkspace => {
                let creator = coral_test_support::provision_user(
                    f.db.database(),
                    "user:creator",
                    OrganizationRole::Member,
                )
                .await;
                let existing = f
                    .workspaces
                    .create(
                        &coral_test_support::change(creator.clone(), 1, '1'),
                        WorkspaceDisplayName::parse("Existing").unwrap(),
                    )
                    .await
                    .unwrap();
                if matches!(self, Self::ExistingArchivedWorkspace) {
                    f.workspaces
                        .archive(
                            &coral_test_support::change(creator, 2, '2'),
                            existing.id(),
                            &IfMatch::any(),
                        )
                        .await
                        .unwrap();
                }
            }
            Self::DisabledBootstrapOwner
            | Self::DemotedBootstrapIdentifier
            | Self::IssuerMismatch => {
                let seed_issuer = if matches!(self, Self::IssuerMismatch) {
                    "https://other-issuer.example.test"
                } else {
                    ISSUER
                };
                let LoginProvisioning::Provisioned(seeded_id) = UserDirectory::new(f.db.database())
                    .with_bootstrap_owner(configured)
                    .provision_login(VerifiedLogin::oidc(
                        seed_issuer,
                        "owner-sub",
                        None,
                        UnixNanos::new(1),
                    ))
                    .await
                    .unwrap()
                else {
                    panic!("seed bootstrap user");
                };
                if matches!(self, Self::DisabledBootstrapOwner) {
                    coral_test_support::set_upstream_disabled(&f.db.database(), &seeded_id, true)
                        .await;
                } else if matches!(self, Self::DemotedBootstrapIdentifier) {
                    f.organization
                        .set_role(
                            &coral_test_support::change(inspector.clone(), 2, '1'),
                            &seeded_id,
                            &IfMatch::any(),
                            OrganizationRole::Member,
                        )
                        .await
                        .unwrap();
                }
            }
            Self::NoBootstrapConfigured | Self::NonBootstrapSubject | Self::WrongIdentifierKind => {
            }
        }
    }
}

#[tokio::test]
async fn sign_ins_outside_the_empty_organization_bootstrap_owner_rule_create_no_workspace() {
    let configured = UserIdentifier::new(UserIdentifierKind::Subject, "owner-sub");
    for case in [
        NoCreationCase::NoBootstrapConfigured,
        NoCreationCase::NonBootstrapSubject,
        NoCreationCase::WrongIdentifierKind,
        NoCreationCase::ExistingActiveWorkspace,
        NoCreationCase::ExistingArchivedWorkspace,
        NoCreationCase::DisabledBootstrapOwner,
        NoCreationCase::DemotedBootstrapIdentifier,
        NoCreationCase::IssuerMismatch,
    ] {
        let f = Fixture::new().await;
        let inspector = coral_test_support::provision_user(
            f.db.database(),
            "user:inspector",
            OrganizationRole::Owner,
        )
        .await;
        case.prepare(&f, &inspector, configured).await;

        let before = f
            .workspaces
            .list_organization_workspaces(&inspector, &coral_test_support::page_request(None, 100))
            .await
            .unwrap()
            .items
            .len();

        let bootstrap =
            (!matches!(case, NoCreationCase::NoBootstrapConfigured)).then_some(configured);
        let login = match case {
            NoCreationCase::NonBootstrapSubject => subject_login("member-sub", 10),
            NoCreationCase::WrongIdentifierKind => name_id_login("owner-sub", 10),
            _ => subject_login("owner-sub", 10),
        };
        let outcome = f
            .login_workflow(bootstrap)
            .provision_login(login)
            .await
            .unwrap();
        match case {
            NoCreationCase::DisabledBootstrapOwner => {
                assert_eq!(outcome, LoginProvisioning::Disabled);
            }
            NoCreationCase::IssuerMismatch => {
                assert_eq!(outcome, LoginProvisioning::IssuerMismatch);
            }
            _ => assert!(matches!(outcome, LoginProvisioning::Provisioned(_))),
        }

        let after = f
            .workspaces
            .list_organization_workspaces(&inspector, &coral_test_support::page_request(None, 100))
            .await
            .unwrap()
            .items
            .len();
        assert_eq!(
            after - before,
            0,
            "unexpected Workspace created in {case:?}"
        );
        f.index.stop();
        f.index.stopped().await;
    }
}

impl std::fmt::Debug for NoCreationCase {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let label = match self {
            Self::NoBootstrapConfigured => "no_bootstrap_configured",
            Self::NonBootstrapSubject => "non_bootstrap_subject",
            Self::WrongIdentifierKind => "wrong_identifier_kind",
            Self::ExistingActiveWorkspace => "existing_active_workspace",
            Self::ExistingArchivedWorkspace => "existing_archived_workspace",
            Self::DisabledBootstrapOwner => "disabled_bootstrap_owner",
            Self::DemotedBootstrapIdentifier => "demoted_bootstrap_identifier",
            Self::IssuerMismatch => "issuer_mismatch",
        };
        formatter.write_str(label)
    }
}

#[tokio::test]
async fn concurrent_bootstrap_owner_first_sign_ins_create_general_once() {
    type MakeLogin = fn(&'static str, i64) -> VerifiedLogin<'static>;
    let cases: [(&str, UserIdentifier<'static>, MakeLogin); 2] = [
        (
            "OIDC Subject",
            UserIdentifier::new(UserIdentifierKind::Subject, "owner"),
            subject_login,
        ),
        (
            "SAML NameID",
            UserIdentifier::new(UserIdentifierKind::NameId, "owner"),
            name_id_login,
        ),
    ];

    for (case, bootstrap_owner, make_login) in cases {
        let f = Fixture::new().await;
        let w1 = peer_workflow(
            Arc::new(f.db.connect_peer().await.unwrap()),
            bootstrap_owner,
        );
        let w2 = peer_workflow(
            Arc::new(f.db.connect_peer().await.unwrap()),
            bootstrap_owner,
        );
        let w3 = peer_workflow(
            Arc::new(f.db.connect_peer().await.unwrap()),
            bootstrap_owner,
        );
        let w4 = peer_workflow(
            Arc::new(f.db.connect_peer().await.unwrap()),
            bootstrap_owner,
        );

        let (r1, r2, r3, r4) = tokio::join!(
            w1.provision_login(make_login("owner", 10)),
            w2.provision_login(make_login("owner", 20)),
            w3.provision_login(make_login("owner", 30)),
            w4.provision_login(make_login("owner", 40)),
        );

        let LoginProvisioning::Provisioned(owner_id) = r1.unwrap() else {
            panic!("{case}: r1");
        };
        for (index, result) in [(2, r2), (3, r3), (4, r4)] {
            assert_eq!(
                result.unwrap(),
                LoginProvisioning::Provisioned(owner_id.clone()),
                "{case}: login {index}"
            );
        }

        let owner = f
            .organization
            .resolve_user_authority(&owner_id)
            .await
            .unwrap();
        let all = f
            .workspaces
            .list_organization_workspaces(&owner, &coral_test_support::page_request(None, 100))
            .await
            .unwrap()
            .items;
        let [general] = all.as_slice() else {
            panic!("{case}: concurrent sign-ins must create General once, got {all:?}");
        };
        assert_eq!(
            general.workspace.display_name().as_str(),
            "General",
            "{case}"
        );
        let [designated] = general.owners.as_slice() else {
            panic!("{case}: expected 1 designated Owner");
        };
        assert_eq!(designated.profile.user_id, owner_id, "{case}");

        f.index.stop();
        f.index.stopped().await;
    }
}

#[tokio::test]
async fn in_flight_workspace_creation_serializes_with_bootstrap_owner_sign_in() {
    coral_test_support::database_only!(Postgres);
    let f = Fixture::new().await;
    let member = coral_test_support::provision_user(
        f.db.database(),
        "member-before-owner",
        OrganizationRole::Member,
    )
    .await;

    let create_db = Arc::new(f.db.connect_peer().await.unwrap());
    let create_workspaces = WorkspaceModule::new(create_db.clone());
    let mut create_tx = create_db.begin().await.unwrap();
    create_workspaces
        .create_in_transaction(
            &mut create_tx,
            &ChangeContext::new(member, UnixNanos::new(10), TraceId::current_or_new()),
            &RequestId::generate(),
            WorkspaceDisplayName::parse("Research").unwrap(),
        )
        .await
        .unwrap();

    let login_db = Arc::new(f.db.connect_peer().await.unwrap());
    let login_workflow = peer_workflow(
        login_db,
        UserIdentifier::new(UserIdentifierKind::Subject, "owner-sub"),
    );
    let login_task = tokio::spawn(async move {
        login_workflow
            .provision_login(subject_login("owner-sub", 20))
            .await
    });

    let database = f.db.database();
    loop {
        assert!(
            !login_task.is_finished(),
            "bootstrap Owner sign-in must wait for in-flight Workspace creation"
        );
        let mut snapshot = database.begin_read_snapshot().await.unwrap();
        let [(waiting,)]: [(i64,); 1] = snapshot
            .fetch_all_sql(
                "SELECT count(*) FROM pg_locks waiter \
                 JOIN pg_locks rel ON rel.pid = waiter.pid \
                 WHERE NOT waiter.granted \
                   AND rel.database = (SELECT oid FROM pg_database WHERE datname = current_database()) \
                   AND rel.relation = 'organization_authority_guard'::regclass",
                sea_query::Values(Vec::new()),
            )
            .await
            .unwrap()
            .try_into()
            .unwrap();
        snapshot.rollback().await.unwrap();
        if waiting > 0 {
            break;
        }
        tokio::task::yield_now().await;
    }

    create_tx.commit().await.unwrap();
    let LoginProvisioning::Provisioned(owner_id) = login_task.await.unwrap().unwrap() else {
        panic!("expected provisioned bootstrap Owner");
    };
    let owner = f
        .organization
        .resolve_user_authority(&owner_id)
        .await
        .unwrap();
    let all = f
        .workspaces
        .list_organization_workspaces(&owner, &coral_test_support::page_request(None, 100))
        .await
        .unwrap()
        .items;
    let [only] = all.as_slice() else {
        panic!("expected only Research after serialized creation, got {all:?}");
    };
    assert_eq!(only.workspace.display_name().as_str(), "Research");

    f.index.stop();
    f.index.stopped().await;
}

#[tokio::test]
async fn failed_initial_workspace_or_provider_write_rolls_back_user_and_membership() {
    let f = Fixture::new().await;
    let workflow = f.login_workflow(Some(UserIdentifier::new(
        UserIdentifierKind::Subject,
        "owner-sub",
    )));

    for (table, away, is_workspace_fault) in [
        ("workspace_lifecycle_events", "workspace_events_away", true),
        ("provider_lifecycle_events", "provider_events_away", false),
    ] {
        f.db.execute_fixture_sql(&format!("ALTER TABLE {table} RENAME TO {away}"))
            .await
            .unwrap();
        let error = workflow
            .provision_login(subject_login("owner-sub", 100))
            .await
            .unwrap_err();
        f.db.execute_fixture_sql(&format!("ALTER TABLE {away} RENAME TO {table}"))
            .await
            .unwrap();

        assert!(
            error.database_error().is_some(),
            "expected underlying database error, got {error:?}"
        );
        if is_workspace_fault {
            assert!(
                matches!(error, Error::Workspace(_)),
                "expected Workspace error, got {error:?}"
            );
        } else {
            assert!(
                matches!(error, Error::Provider(_)),
                "expected Provider error, got {error:?}"
            );
        }

        let database = f.db.database();
        let mut snapshot = database.begin_read_snapshot().await.unwrap();
        for clean_table in [
            "users",
            "user_identifiers",
            "organization_authority_records",
            "workspace_records",
            "workspace_memberships",
            "provider_records",
        ] {
            let count: Vec<(i64,)> = snapshot
                .fetch_all_sql(
                    &format!("SELECT COUNT(*) FROM {clean_table}"),
                    sea_query::Values(Vec::new()),
                )
                .await
                .unwrap();
            assert_eq!(count, [(0,)], "rollback left rows in {clean_table}");
        }
        snapshot.rollback().await.unwrap();
    }

    // Once storage recovers, the bootstrap Owner's sign-in succeeds cleanly.
    let LoginProvisioning::Provisioned(owner_id) = workflow
        .provision_login(subject_login("owner-sub", 101))
        .await
        .unwrap()
    else {
        panic!("expected recovery sign-in to succeed");
    };
    f.index.settled().await;
    let owner = f
        .organization
        .resolve_user_authority(&owner_id)
        .await
        .unwrap();
    let listed = f.workspaces.list(&owner).await.unwrap();
    let [general] = listed.as_slice() else {
        panic!("expected 1 Workspace after recovery");
    };
    assert_eq!(general.display_name().as_str(), "General");
    f.index.stop();
    f.index.stopped().await;
}

// Catches: `LoginWorkflow::resolve_login` failing to pause when an unjoined
// Sign-in Credential remains, creating `General` prematurely during that pause,
// failing to join and delete the Sign-in Credential through
// `join_with_sign_in_credential`, or skipping initial `General` creation when
// `resolve_login` completes for the bootstrap Organization Owner.
#[tokio::test]
async fn resolve_login_pauses_for_unjoined_credentials_joins_and_provisions_general_for_bootstrap_owner()
 {
    let f = Fixture::new().await;
    let owner_identifier = UserIdentifier::new(UserIdentifierKind::Subject, "owner-sub");
    let workflow = f.login_workflow(Some(owner_identifier));

    // Seed an unjoined Built-in Organization Owner with a Sign-in Credential and no Workspace.
    let seeded_owner = UserDirectory::new(f.db.database())
        .create_first_owner(
            "owner.old@example.test",
            "Built-in Owner",
            "correct horse battery",
            UnixNanos::new(10),
            TraceId::current_or_new(),
        )
        .await
        .unwrap();
    let owner_id = seeded_owner.user_id().clone();

    // First IdP sign-in pauses without creating a User or General Workspace.
    assert_eq!(
        workflow
            .resolve_login(subject_login("owner-sub", 20))
            .await
            .unwrap(),
        LoginResolution::UnjoinedSignInCredentialRemains
    );
    let owner_actor = f
        .organization
        .resolve_user_authority(&owner_id)
        .await
        .unwrap();
    assert!(
        f.workspaces.list(&owner_actor).await.unwrap().is_empty(),
        "pausing for unjoined Sign-in Credential must create no Workspace"
    );

    // Joining with the Sign-in Credential binds the bootstrap Owner, deletes
    // their password credential, and creates General.
    assert_eq!(
        workflow
            .join_with_sign_in_credential(
                subject_login("owner-sub", 30),
                &owner_id,
                "owner.old@example.test",
            )
            .await
            .unwrap(),
        SignInCredentialJoin::Joined(owner_id.clone())
    );
    assert_eq!(
        coral_auth::sign_in_credentials::check(
            &f.db.database(),
            &owner_id,
            "correct horse battery",
        )
        .await
        .unwrap(),
        coral_auth::sign_in_credentials::PasswordCheck::NoCredential,
        "joining with a Sign-in Credential must delete the password credential"
    );
    assert_eq!(
        workflow
            .resolve_login(subject_login("owner-sub", 35))
            .await
            .unwrap(),
        LoginResolution::Completed(LoginProvisioning::Provisioned(owner_id.clone())),
        "post-join resolve_login must complete directly without pausing"
    );
    f.index.settled().await;
    f.assert_general_workspace_ready(&owner_actor, &owner_id, "joined bootstrap owner")
        .await;
    f.index.stop();
    f.index.stopped().await;

    // On a fresh empty Organization with no unjoined credentials, `resolve_login`
    // creates General directly for the bootstrap Owner.
    let fresh = Fixture::new().await;
    let fresh_workflow = fresh.login_workflow(Some(owner_identifier));
    let LoginResolution::Completed(LoginProvisioning::Provisioned(fresh_owner_id)) = fresh_workflow
        .resolve_login(subject_login("owner-sub", 40))
        .await
        .unwrap()
    else {
        panic!("expected bootstrap Owner provisioned directly");
    };
    fresh.index.settled().await;
    let fresh_owner = fresh
        .organization
        .resolve_user_authority(&fresh_owner_id)
        .await
        .unwrap();
    fresh
        .assert_general_workspace_ready(&fresh_owner, &fresh_owner_id, "direct resolve_login")
        .await;
    fresh.index.stop();
    fresh.index.stopped().await;
}
