//! Creating a User from an email, with no sign-in.

use coral_db::UnixNanos;
use coral_test_support::{TestDatabase, change, provision_user};
use coral_workspace::{
    EmailAdmission, Error as Workspace, IfMatch, OrganizationRole, RequestId, VerifiedUserProfile,
    WorkspaceDisplayName, WorkspaceModule, WorkspaceRole,
};
use sea_query::{Alias, Expr, ExprTrait as _, Query};

use crate::sign_in_credentials::{self, PasswordCheck};
use crate::tests::remove_organization_member;
use crate::{
    Error, LoginAdmission, LoginProvisioning, StoredUpstreamIdentifiers, UserDirectory,
    UserIdentifier, UserIdentifierKind, VerifiedLogin, user_identifiers,
};

/// The `issuer` and `subject` of each `users` row, by User ID.
async fn users(fixture: &TestDatabase) -> Vec<(String, Option<String>, Option<String>)> {
    fixture
        .database()
        .fetch_all(
            Query::select()
                .columns(["user_id", "issuer", "subject"].map(Alias::new))
                .from(Alias::new("users"))
                .order_by(Alias::new("user_id"), sea_query::Order::Asc)
                .to_owned(),
        )
        .await
        .unwrap()
}

// Catches: `create_from_email` giving the User an issuer, a Subject, a User
// Identifier or a Sign-in Credential, or bringing a removed User back instead
// of creating a new one.
#[tokio::test]
async fn create_from_email_makes_a_new_user_with_no_identifier_and_no_sign_in_credential() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let owner = provision_user(database.clone(), "user:owner", OrganizationRole::Owner).await;
    let directory = UserDirectory::new(database.clone());

    let created = directory
        .create_from_email(
            &change(owner.clone(), 10, '2'),
            &RequestId::generate(),
            "ada@example.test",
            EmailAdmission::On,
        )
        .await
        .unwrap()
        .membership;
    let ada = created.user_id().clone();
    assert_eq!(
        users(&fixture).await,
        [(ada.as_str().to_owned(), None, None)]
    );
    assert!(
        !user_identifiers::has_any(database.as_ref(), &ada)
            .await
            .unwrap()
    );
    let check = sign_in_credentials::check(&database, &ada, "any password at all").await;
    assert_eq!(check.unwrap(), PasswordCheck::NoCredential);

    remove_organization_member(
        database.clone(),
        &change(owner.clone(), 20, '4'),
        &ada,
        &IfMatch::version(created.version()),
    )
    .await;

    let returning = directory
        .create_from_email(
            &change(owner, 30, '6'),
            &RequestId::generate(),
            "Ada@Example.test",
            EmailAdmission::On,
        )
        .await
        .unwrap()
        .membership;
    assert_ne!(returning.user_id(), &ada);
    assert_eq!(returning.version(), created.version());
}

// Catches: Workspace email grants missing a User created from email whose
// `users` row has `subject = NULL`, matching a removed User, or losing the User
// after a same-second OIDC join (`iat <= created_at`) skips refreshing
// `email_verified`.
#[tokio::test]
async fn email_grants_match_user_created_from_email_before_and_after_same_second_join() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let owner = provision_user(database.clone(), "user:owner", OrganizationRole::Owner).await;
    let directory = UserDirectory::new(database.clone());
    let workspaces = WorkspaceModule::new(database.clone());
    let workspace = workspaces
        .create(
            &change(owner.clone(), 5, '1'),
            WorkspaceDisplayName::parse("General").unwrap(),
        )
        .await
        .unwrap();
    let grant = async |at: i64, digit: char, email: &str| {
        workspaces
            .grant_membership_by_email(
                &change(owner.clone(), at, digit),
                &RequestId::generate(),
                workspace.id(),
                email,
                WorkspaceRole::Member,
            )
            .await
    };

    let created = directory
        .create_from_email(
            &change(owner.clone(), 10, '2'),
            &RequestId::generate(),
            "ada@example.test",
            EmailAdmission::On,
        )
        .await
        .unwrap()
        .membership;
    let ada = created.user_id().clone();
    assert_eq!(
        grant(15, '3', " ADA@example.test ")
            .await
            .unwrap()
            .user_id(),
        &ada
    );

    remove_organization_member(
        database.clone(),
        &change(owner.clone(), 20, '4'),
        &ada,
        &IfMatch::version(created.version()),
    )
    .await;
    assert!(matches!(
        grant(25, '5', "ada@example.test").await,
        Err(Workspace::MembershipNotFound)
    ));

    let returning = directory
        .create_from_email(
            &change(owner.clone(), 30_500_000_000, '6'),
            &RequestId::generate(),
            "Ada@Example.test",
            EmailAdmission::On,
        )
        .await
        .unwrap()
        .membership;
    let login = VerifiedLogin::oidc(
        "https://idp.example.test",
        "sub-ada",
        Some("Ada"),
        UnixNanos::new(30_600_000_000),
    )
    .with_profile(VerifiedUserProfile::new(
        Some("Ada"),
        Some("ada@example.test"),
        Some(true),
        None,
    ))
    .with_profile_observed_at(UnixNanos::new(30_000_000_000));
    assert_eq!(
        directory.provision_login(login).await.unwrap(),
        LoginProvisioning::Provisioned(returning.user_id().clone())
    );
    assert_eq!(
        grant(31_000_000_000, '7', "ada@example.test")
            .await
            .unwrap()
            .user_id(),
        returning.user_id()
    );
}

// Catches: two `create_from_email` calls for one email that both commit because
// each compared before the other wrote, and a refused call that leaves a
// `users` row.
#[tokio::test(flavor = "multi_thread")]
async fn two_creates_from_one_email_at_the_same_moment_make_one_user() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let owner = provision_user(database.clone(), "user:owner", OrganizationRole::Owner).await;
    let directory = UserDirectory::new(database);
    let create = async |email: &str| {
        directory
            .create_from_email(
                &change(owner.clone(), 10, 'c'),
                &RequestId::generate(),
                email,
                EmailAdmission::On,
            )
            .await
    };

    let (first, second) = tokio::join!(create("bea@example.test"), create("BEA@example.test "));

    let (made, refused) = match (first, second) {
        (Ok(made), Err(refused)) | (Err(refused), Ok(made)) => (made, refused),
        other => panic!("one call commits and the other is refused: {other:?}"),
    };
    assert!(
        matches!(&refused, Error::Organization(Workspace::EmailHeld(held)) if held == made.membership.user_id()),
        "{refused:?}"
    );
    assert_eq!(
        users(&fixture).await,
        [(made.membership.user_id().as_str().to_owned(), None, None)]
    );
}

// Catches: `LoginAdmission::Invited` admitting an uninvited first sign-in on
// OIDC or SAML, writing partial `users` or `user_identifiers` rows on refusal,
// or blocking the configured bootstrap Owner.
#[tokio::test]
async fn invited_admission_refuses_uninvited_logins_and_admits_bootstrap_owner() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let directory = UserDirectory::new(fixture.database())
        .with_bootstrap_owner(UserIdentifier::new(
            UserIdentifierKind::Subject,
            "sub-owner",
        ))
        .with_login_admission(LoginAdmission::Invited);

    let stranger_oidc = VerifiedLogin::oidc(
        "https://idp.example.test",
        "sub-stranger",
        Some("Stranger"),
        UnixNanos::new(10),
    )
    .with_profile(VerifiedUserProfile::new(
        Some("Stranger"),
        Some("stranger@example.test"),
        Some(true),
        None,
    ));
    let stranger_saml = VerifiedLogin::name_id(
        "name-id-stranger",
        Some("Stranger SAML"),
        UnixNanos::new(11),
    )
    .with_profile(VerifiedUserProfile::new(
        Some("Stranger SAML"),
        Some("stranger-saml@example.test"),
        None,
        None,
    ));
    let before = users(&fixture).await;
    for candidate in [stranger_oidc, stranger_saml] {
        assert_eq!(
            directory.provision_login(candidate).await.unwrap(),
            LoginProvisioning::NotInvited
        );
    }
    assert_eq!(users(&fixture).await, before);

    let provisioned = directory
        .provision_login(VerifiedLogin::oidc(
            "https://idp.example.test",
            "sub-owner",
            Some("Owner"),
            UnixNanos::new(20),
        ))
        .await
        .unwrap();
    assert!(matches!(provisioned, LoginProvisioning::Provisioned(_)));
}

async fn invite_and_grant_workspace(
    directory: &UserDirectory,
    workspaces: &WorkspaceModule,
    owner: &coral_workspace::AuthenticatedUser,
    workspace_id: &coral_workspace::WorkspaceId,
    at: i64,
    ch: char,
    email: &str,
) -> coral_workspace::UserId {
    let invited = directory
        .create_from_email(
            &change(owner.clone(), at, ch),
            &RequestId::generate(),
            email,
            EmailAdmission::On,
        )
        .await
        .unwrap()
        .membership;
    workspaces
        .grant_membership_by_email(
            &change(owner.clone(), at + 5, ch),
            &RequestId::generate(),
            workspace_id,
            email,
            WorkspaceRole::Member,
        )
        .await
        .unwrap();
    invited.user_id().clone()
}

// Catches: `LoginAdmission::Invited` binding an unverified OIDC email to an
// invited member, or losing Workspace Memberships granted before first sign-in
// when an invited OIDC or SAML member joins.
#[tokio::test]
async fn invited_admission_joins_verified_email_and_preserves_invited_workspace_grants() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let owner = provision_user(database.clone(), "user:owner", OrganizationRole::Owner).await;
    let directory =
        UserDirectory::new(database.clone()).with_login_admission(LoginAdmission::Invited);
    let workspaces = WorkspaceModule::new(database.clone());
    let workspace = workspaces
        .create(
            &change(owner.clone(), 25, '1'),
            WorkspaceDisplayName::parse("Engineering").unwrap(),
        )
        .await
        .unwrap();

    let invited_oidc = invite_and_grant_workspace(
        &directory,
        &workspaces,
        &owner,
        workspace.id(),
        30,
        '2',
        "ada@example.test",
    )
    .await;
    let invited_saml = invite_and_grant_workspace(
        &directory,
        &workspaces,
        &owner,
        workspace.id(),
        31,
        '3',
        "grace@example.test",
    )
    .await;

    let unverified = VerifiedLogin::oidc(
        "https://idp.example.test",
        "sub-unverified",
        Some("Ada"),
        UnixNanos::new(40),
    )
    .with_profile(VerifiedUserProfile::new(
        Some("Ada"),
        Some("ada@example.test"),
        Some(false),
        None,
    ));
    let before_unverified = users(&fixture).await;
    assert_eq!(
        directory.provision_login(unverified).await.unwrap(),
        LoginProvisioning::NotInvited
    );
    assert_eq!(users(&fixture).await, before_unverified);

    let joined_oidc = VerifiedLogin::oidc(
        "https://idp.example.test",
        "sub-ada",
        Some("Ada"),
        UnixNanos::new(50),
    )
    .with_profile(VerifiedUserProfile::new(
        Some("Ada"),
        Some("ADA@example.test"),
        Some(true),
        None,
    ));
    assert_eq!(
        directory.provision_login(joined_oidc).await.unwrap(),
        LoginProvisioning::Provisioned(invited_oidc.clone())
    );
    let joined_saml =
        VerifiedLogin::name_id("saml-grace", Some("Grace"), UnixNanos::new(51)).with_profile(
            VerifiedUserProfile::new(Some("Grace"), Some("grace@example.test"), None, None),
        );
    assert_eq!(
        directory.provision_login(joined_saml).await.unwrap(),
        LoginProvisioning::Provisioned(invited_saml.clone())
    );

    let members: Vec<_> = workspaces
        .list_memberships(&owner, workspace.id())
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.user_id().clone())
        .collect();
    assert!(members.contains(&invited_oidc) && members.contains(&invited_saml));
    assert_eq!(
        directory
            .provision_login(VerifiedLogin::oidc(
                "https://idp.example.test",
                "sub-ada",
                Some("Ada"),
                UnixNanos::new(60)
            ))
            .await
            .unwrap(),
        LoginProvisioning::Provisioned(invited_oidc)
    );
}

// Catches: `upstream_identifiers_in_transaction` omitting `idp_iss`/`idp_sub`
// or `name_id`, returning values for an unjoined invited member, or silently
// treating a half-populated `(issuer, subject)` row as absent instead of corrupt.
#[tokio::test]
async fn upstream_identifiers_reads_oidc_and_saml_identities_and_rejects_corrupt_subject_rows() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let owner = provision_user(database.clone(), "user:owner", OrganizationRole::Owner).await;
    let directory = UserDirectory::new(database.clone());

    let invited = directory
        .create_from_email(
            &change(owner, 10, '1'),
            &RequestId::generate(),
            "invited@example.test",
            EmailAdmission::On,
        )
        .await
        .unwrap()
        .membership;
    let LoginProvisioning::Provisioned(oidc_id) = directory
        .provision_login(VerifiedLogin::oidc(
            "https://idp.example.test",
            "sub-oidc",
            Some("Oidc"),
            UnixNanos::new(11),
        ))
        .await
        .unwrap()
    else {
        panic!("expected provisioned OIDC user");
    };
    let LoginProvisioning::Provisioned(saml_id) = directory
        .provision_login(VerifiedLogin::name_id(
            "saml-name@example.test",
            Some("Saml"),
            UnixNanos::new(12),
        ))
        .await
        .unwrap()
    else {
        panic!("expected provisioned SAML user");
    };

    let mut snap = database.begin_read_snapshot().await.unwrap();
    assert_eq!(
        UserDirectory::upstream_identifiers_in_transaction(&mut snap, invited.user_id())
            .await
            .unwrap(),
        StoredUpstreamIdentifiers::default()
    );
    assert_eq!(
        UserDirectory::upstream_identifiers_in_transaction(&mut snap, &oidc_id)
            .await
            .unwrap(),
        StoredUpstreamIdentifiers {
            idp_iss: Some("https://idp.example.test".into()),
            idp_sub: Some("sub-oidc".into()),
            name_id: None,
        }
    );
    assert_eq!(
        UserDirectory::upstream_identifiers_in_transaction(&mut snap, &saml_id)
            .await
            .unwrap(),
        StoredUpstreamIdentifiers {
            idp_iss: None,
            idp_sub: None,
            name_id: Some("saml-name@example.test".into()),
        }
    );
    drop(snap);

    database
        .execute(
            Query::update()
                .table(Alias::new("users"))
                .value(Alias::new("issuer"), "https://idp.example.test")
                .and_where(Expr::col(Alias::new("user_id")).eq(invited.user_id().as_str()))
                .to_owned(),
        )
        .await
        .unwrap();
    let mut corrupt_snap = database.begin_read_snapshot().await.unwrap();
    let err =
        UserDirectory::upstream_identifiers_in_transaction(&mut corrupt_snap, invited.user_id())
            .await
            .unwrap_err();
    assert!(matches!(err, Error::CorruptData(_)), "{err:?}");
}

// Catches: `LoginAdmission::Invited` letting an explicitly removed Member
// self-rejoin on sign-in because `user_identifiers` still holds their upstream
// identifier, or misclassifying a disabled current Member / bootstrap Owner.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one end-to-end invited-admission journey covers OIDC, SAML, disabled, and open rejoin"
)]
async fn invited_admission_refuses_removed_members_while_keeping_disabled_and_bootstrap_behavior() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let organization = coral_workspace::OrganizationModule::new(database.clone());
    let bootstrap_sub = UserIdentifier::new(UserIdentifierKind::Subject, "sub-owner");
    let invited_dir = UserDirectory::new(database.clone())
        .with_bootstrap_owner(bootstrap_sub)
        .with_login_admission(LoginAdmission::Invited);
    let open_dir = UserDirectory::new(database.clone()).with_bootstrap_owner(bootstrap_sub);

    // Bootstrap Owner provisions under `Invited` admission, and a subsequent
    // sign-in (matching `Located::Existing`) remains admitted.
    let LoginProvisioning::Provisioned(owner_id) = invited_dir
        .provision_login(VerifiedLogin::oidc(
            "https://idp.example.test",
            "sub-owner",
            Some("Owner"),
            UnixNanos::new(10),
        ))
        .await
        .unwrap()
    else {
        panic!("expected bootstrap owner");
    };
    assert_eq!(
        invited_dir
            .provision_login(VerifiedLogin::oidc(
                "https://idp.example.test",
                "sub-owner",
                Some("Owner"),
                UnixNanos::new(10),
            ))
            .await
            .unwrap(),
        LoginProvisioning::Provisioned(owner_id.clone())
    );
    let owner = organization
        .resolve_user_authority(&owner_id)
        .await
        .unwrap();

    // Invite two Members by email and have them join via OIDC and SAML.
    let oidc_member = invited_dir
        .create_from_email(
            &change(owner.clone(), 11, '1'),
            &RequestId::generate(),
            "removed-oidc@example.test",
            EmailAdmission::On,
        )
        .await
        .unwrap()
        .membership;
    let saml_member = invited_dir
        .create_from_email(
            &change(owner.clone(), 12, '2'),
            &RequestId::generate(),
            "removed-saml@example.test",
            EmailAdmission::On,
        )
        .await
        .unwrap()
        .membership;
    let disabled_member = invited_dir
        .create_from_email(
            &change(owner.clone(), 13, '3'),
            &RequestId::generate(),
            "disabled-oidc@example.test",
            EmailAdmission::On,
        )
        .await
        .unwrap()
        .membership;

    assert_eq!(
        invited_dir
            .provision_login(
                VerifiedLogin::oidc(
                    "https://idp.example.test",
                    "sub-removed-oidc",
                    Some("OIDC"),
                    UnixNanos::new(20),
                )
                .with_profile(VerifiedUserProfile::new(
                    Some("OIDC"),
                    Some("removed-oidc@example.test"),
                    Some(true),
                    None,
                )),
            )
            .await
            .unwrap(),
        LoginProvisioning::Provisioned(oidc_member.user_id().clone())
    );
    assert_eq!(
        invited_dir
            .provision_login(
                VerifiedLogin::name_id("nid-removed-saml", Some("SAML"), UnixNanos::new(21))
                    .with_profile(VerifiedUserProfile::new(
                        Some("SAML"),
                        Some("removed-saml@example.test"),
                        None,
                        None,
                    )),
            )
            .await
            .unwrap(),
        LoginProvisioning::Provisioned(saml_member.user_id().clone())
    );
    assert_eq!(
        invited_dir
            .provision_login(
                VerifiedLogin::oidc(
                    "https://idp.example.test",
                    "sub-disabled-oidc",
                    Some("Disabled"),
                    UnixNanos::new(22),
                )
                .with_profile(VerifiedUserProfile::new(
                    Some("Disabled"),
                    Some("disabled-oidc@example.test"),
                    Some(true),
                    None,
                )),
            )
            .await
            .unwrap(),
        LoginProvisioning::Provisioned(disabled_member.user_id().clone())
    );

    // Explicitly remove both `oidc_member` and `saml_member` from the Organization,
    // and suspend `disabled_member` upstream.
    remove_organization_member(
        database.clone(),
        &change(owner.clone(), 30, '4'),
        oidc_member.user_id(),
        &IfMatch::version(oidc_member.version()),
    )
    .await;
    remove_organization_member(
        database.clone(),
        &change(owner.clone(), 31, '5'),
        saml_member.user_id(),
        &IfMatch::version(saml_member.version()),
    )
    .await;
    let mut tx = database.begin().await.unwrap();
    coral_workspace::OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    coral_workspace::OrganizationModule::set_upstream_disabled_in_transaction(
        &mut tx,
        disabled_member.user_id(),
        true,
        UnixNanos::new(32),
        &coral_workspace::TraceId::parse(&"a".repeat(32)).unwrap(),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    // Under `Invited` admission, removed Members must be refused (`NotInvited`)
    // on both `provision_login` and `resolve_login`, leaving persisted login
    // metadata, profiles, Memberships, and lifecycle Events unchanged.
    let persisted_snapshot = async || {
        type UserRow = (String, Option<String>, Option<i64>);
        type ProfileRow = (String, Option<String>, Option<String>, Option<i64>);
        type MembershipRow = (String, i64, String, i64, i64);
        type EventRow = (String, String, String);

        let mut snap = database.begin_read_snapshot().await.unwrap();
        let empty = || sea_query::Values(Vec::new());
        let user_rows: Vec<UserRow> = snap
            .fetch_all_sql(
                "SELECT user_id, display_name, last_login_at_unix_nanos \
                 FROM users ORDER BY user_id",
                empty(),
            )
            .await
            .unwrap();
        let profile_rows: Vec<ProfileRow> = snap
            .fetch_all_sql(
                "SELECT user_id, name, email, observed_at \
                 FROM user_profiles ORDER BY user_id",
                empty(),
            )
            .await
            .unwrap();
        let membership_rows: Vec<MembershipRow> = snap
            .fetch_all_sql(
                "SELECT user_id, revision, role, upstream_disabled, removed \
                 FROM organization_authority_records ORDER BY user_id",
                empty(),
            )
            .await
            .unwrap();
        let event_rows: Vec<EventRow> = snap
            .fetch_all_sql(
                "SELECT id, target_user_id, action \
                 FROM organization_lifecycle_events ORDER BY occurred_at_unix_nanos, id",
                empty(),
            )
            .await
            .unwrap();
        snap.rollback().await.unwrap();
        (user_rows, profile_rows, membership_rows, event_rows)
    };

    let oidc_retry = |at| {
        VerifiedLogin::oidc(
            "https://idp.example.test",
            "sub-removed-oidc",
            Some("OIDC Changed"),
            UnixNanos::new(at),
        )
        .with_profile(VerifiedUserProfile::new(
            Some("OIDC Changed"),
            Some("changed-oidc@example.test"),
            Some(true),
            None,
        ))
    };
    let saml_retry =
        VerifiedLogin::name_id("nid-removed-saml", Some("SAML Changed"), UnixNanos::new(41))
            .with_profile(VerifiedUserProfile::new(
                Some("SAML Changed"),
                Some("changed-saml@example.test"),
                None,
                None,
            ));

    let before_retries = persisted_snapshot().await;
    assert_eq!(
        invited_dir.provision_login(oidc_retry(40)).await.unwrap(),
        LoginProvisioning::NotInvited
    );
    assert_eq!(
        invited_dir.resolve_login(oidc_retry(40)).await.unwrap(),
        crate::LoginResolution::Completed(LoginProvisioning::NotInvited)
    );
    assert_eq!(
        invited_dir.provision_login(saml_retry).await.unwrap(),
        LoginProvisioning::NotInvited
    );
    assert_eq!(persisted_snapshot().await, before_retries);
    assert!(matches!(
        organization
            .resolve_user_authority(oidc_member.user_id())
            .await,
        Err(coral_workspace::Error::PermissionDenied(
            coral_workspace::Denial::NoOrganizationMembership
        ))
    ));
    assert!(matches!(
        organization
            .resolve_user_authority(saml_member.user_id())
            .await,
        Err(coral_workspace::Error::PermissionDenied(
            coral_workspace::Denial::NoOrganizationMembership
        ))
    ));

    // A suspended current Member still gets `Disabled` (not `NotInvited`).
    assert_eq!(
        invited_dir
            .provision_login(VerifiedLogin::oidc(
                "https://idp.example.test",
                "sub-disabled-oidc",
                Some("Disabled"),
                UnixNanos::new(42),
            ))
            .await
            .unwrap(),
        LoginProvisioning::Disabled
    );

    // Under `Open` admission, a removed Member can still rejoin their stable User ID.
    assert_eq!(
        open_dir.provision_login(oidc_retry(43)).await.unwrap(),
        LoginProvisioning::Provisioned(oidc_member.user_id().clone())
    );
    organization
        .resolve_user_authority(oidc_member.user_id())
        .await
        .unwrap();

    // Even if the configured bootstrap Owner is removed after another Owner is
    // promoted, the bootstrap Owner can still rejoin under `Invited` admission.
    let (rejoined_mem, _) = organization
        .inspect_current_membership(
            &organization
                .resolve_user_authority(oidc_member.user_id())
                .await
                .unwrap(),
        )
        .await
        .unwrap();
    organization
        .set_role(
            &change(owner.clone(), 44, '6'),
            oidc_member.user_id(),
            &IfMatch::version(rejoined_mem.version()),
            OrganizationRole::Owner,
        )
        .await
        .unwrap();
    let (owner_mem, _) = organization
        .inspect_current_membership(&owner)
        .await
        .unwrap();
    remove_organization_member(
        database.clone(),
        &change(owner.clone(), 45, '7'),
        &owner_id,
        &IfMatch::version(owner_mem.version()),
    )
    .await;
    assert_eq!(
        invited_dir
            .provision_login(VerifiedLogin::oidc(
                "https://idp.example.test",
                "sub-owner",
                Some("Owner"),
                UnixNanos::new(46),
            ))
            .await
            .unwrap(),
        LoginProvisioning::Provisioned(owner_id.clone())
    );
    assert_eq!(
        organization
            .resolve_user_authority(&owner_id)
            .await
            .unwrap()
            .organization_role(),
        Some(OrganizationRole::Owner)
    );
}
