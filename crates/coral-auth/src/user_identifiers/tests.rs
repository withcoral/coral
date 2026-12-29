use coral_db::UnixNanos;
use coral_test_support::TestDatabase;

use super::{LinkOutcome, UserIdentifier, UserIdentifierKind};
use crate::{LoginProvisioning, UserDirectory, UserId, VerifiedLogin};

const NOW: UnixNanos = UnixNanos::new(1_800_000_000_000_000_000);
pub(crate) const ISSUER: &str = "https://issuer.test";
/// The version of the first of the store's two steps. It makes
/// `users.issuer` and `users.subject` optional, and the next step adds the
/// table and copies each Subject.
const FIRST_STORE_MIGRATION_VERSION: i64 = 88;

pub(crate) const fn subject(value: &str) -> UserIdentifier<'_> {
    UserIdentifier::new(UserIdentifierKind::Subject, value)
}

pub(crate) const fn name_id(value: &str) -> UserIdentifier<'_> {
    UserIdentifier::new(UserIdentifierKind::NameId, value)
}

/// The ID of a User that holds no identifier.
fn new_user_id() -> UserId {
    UserId::parse(&uuid::Uuid::new_v4().to_string()).unwrap()
}

async fn link(
    fixture: &TestDatabase,
    identifier: UserIdentifier<'_>,
    user_id: &UserId,
) -> LinkOutcome {
    let database = fixture.database();
    let mut transaction = database.begin().await.unwrap();
    let outcome = super::link(&mut transaction, identifier, user_id, NOW)
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    outcome
}

async fn holder(fixture: &TestDatabase, identifier: UserIdentifier<'_>) -> Option<UserId> {
    super::find(&*fixture.database(), identifier).await.unwrap()
}

/// Asserts the holder of each identifier, or that it has none.
pub(crate) async fn assert_holders(
    fixture: &TestDatabase,
    expected: &[(UserIdentifier<'_>, Option<&UserId>)],
) {
    for (identifier, expected) in expected {
        assert_eq!(
            holder(fixture, *identifier).await.as_ref(),
            *expected,
            "{identifier:?}"
        );
    }
}

/// One identifier belongs to at most one User, and a User holds at most one
/// of each kind. A refused link changes nothing.
#[tokio::test]
async fn a_link_keeps_both_uniqueness_rules() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let ana = new_user_id();
    let ben = new_user_id();

    let cases = [
        (
            "a new identifier",
            name_id("ana-1"),
            &ana,
            LinkOutcome::Linked,
        ),
        (
            "the same link again",
            name_id("ana-1"),
            &ana,
            LinkOutcome::AlreadyLinked,
        ),
        (
            "an identifier that another User holds",
            name_id("ana-1"),
            &ben,
            LinkOutcome::HeldBy(ana.clone()),
        ),
        (
            "a second identifier of one kind",
            name_id("ana-2"),
            &ana,
            LinkOutcome::UserHoldsAnother,
        ),
        // Had the link that was refused for this User written a row, this
        // one would be refused too.
        (
            "the first identifier of a User whose link was refused",
            name_id("ben-1"),
            &ben,
            LinkOutcome::Linked,
        ),
        (
            "an identifier that another User holds, for a User who holds one of the kind",
            name_id("ana-1"),
            &ben,
            LinkOutcome::HeldBy(ana.clone()),
        ),
        (
            "the same value under another kind",
            subject("ana-1"),
            &ben,
            LinkOutcome::Linked,
        ),
    ];
    for (case, identifier, user_id, expected) in cases {
        assert_eq!(
            link(&fixture, identifier, user_id).await,
            expected,
            "{case}"
        );
    }

    // No refused link left a row: each identifier has the holder that a
    // `Linked` answer gave it, or none.
    assert_holders(
        &fixture,
        &[
            (name_id("ana-1"), Some(&ana)),
            (name_id("ana-2"), None),
            (name_id("ben-1"), Some(&ben)),
            (subject("ana-1"), Some(&ben)),
            (subject("ben-1"), None),
        ],
    )
    .await;
}

/// The lookup and the uniqueness rule compare a value by its bytes, on both
/// databases: a value that only looks like a held one is another identifier.
#[tokio::test]
async fn a_value_is_compared_by_its_bytes() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let held = "José";
    let first = new_user_id();
    assert_eq!(
        link(&fixture, name_id(held), &first).await,
        LinkOutcome::Linked
    );

    let lookalikes = [
        ("another case", "josé"),
        ("a trailing space", "José "),
        ("a leading space", " José"),
        ("a decomposed accent", "Jose\u{301}"),
    ];
    for (case, value) in lookalikes {
        assert_eq!(
            holder(&fixture, name_id(value)).await,
            None,
            "{case} finds nobody"
        );
        let other = new_user_id();
        assert_eq!(
            link(&fixture, name_id(value), &other).await,
            LinkOutcome::Linked,
            "{case} is its own identifier"
        );
        assert_eq!(
            holder(&fixture, name_id(value)).await,
            Some(other),
            "{case}"
        );
    }
    assert_eq!(holder(&fixture, name_id(held)).await, Some(first));
}

/// The two steps of the store keep each User and copy its Subject: a User
/// from before the upgrade is found through the store, and by the sign-in.
#[tokio::test]
async fn the_upgrade_keeps_each_user_and_copies_its_subject_into_the_store() {
    let before = coral_test_support::migration_plan_before(FIRST_STORE_MIGRATION_VERSION);
    let fixture = TestDatabase::new(&before).await.unwrap();
    let ana = insert_user_as_the_release_before(&fixture, "ana").await;
    let ben = insert_user_as_the_release_before(&fixture, "ben").await;

    fixture.upgrade().await.unwrap();

    assert_holders(
        &fixture,
        &[
            (subject("ana"), Some(&ana)),
            (subject("ben"), Some(&ben)),
            (subject("cleo"), None),
            (name_id("ana"), None),
        ],
    )
    .await;
    let login = VerifiedLogin::oidc(ISSUER, "ana", None, NOW);
    assert_eq!(
        UserDirectory::new(fixture.database())
            .provision_login(login)
            .await
            .unwrap(),
        LoginProvisioning::Provisioned(ana)
    );
}

/// Two links of one identifier to two Users that arrive together: one is
/// linked, and the other reads the holder and changes nothing.
#[tokio::test]
async fn two_links_together_leave_one_holder() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let ana = new_user_id();
    let ben = new_user_id();
    let outcomes = tokio::join!(
        link(&fixture, name_id("joy"), &ana),
        link(&fixture, name_id("joy"), &ben),
    );
    let winner = match outcomes {
        (LinkOutcome::Linked, LinkOutcome::HeldBy(holder))
        | (LinkOutcome::HeldBy(holder), LinkOutcome::Linked) => holder,
        outcomes => panic!("expected one link and one holder, got {outcomes:?}"),
    };
    assert_holders(&fixture, &[(name_id("joy"), Some(&winner))]).await;
}

/// Writes a `users` row as the release before this one does, and no row in
/// the store.
pub(crate) async fn insert_user_as_the_release_before(
    fixture: &TestDatabase,
    oidc_subject: &str,
) -> UserId {
    let user_id = new_user_id();
    fixture
        .execute_fixture_sql(&format!(
            "INSERT INTO users (user_id, issuer, subject, display_name, \
             created_at_unix_nanos, last_login_at_unix_nanos) \
             VALUES ('{}', '{ISSUER}', '{oidc_subject}', NULL, 1, 1)",
            user_id.as_str()
        ))
        .await
        .unwrap();
    user_id
}

async fn assert_built_in_and_directory_only_allow_built_in() {
    use coral_test_support::{change, trace};
    use coral_workspace::{AuthenticatedUser, EmailAdmission, IfMatch, RequestId};

    let built_in_only = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = built_in_only.database();
    assert!(!UserDirectory::has_any_upstream_identity(&db).await.unwrap());

    let directory = UserDirectory::new(db.clone());
    let owner = directory
        .create_first_owner(
            "owner@example.test",
            "Owner",
            "correct horse battery",
            NOW,
            trace('1'),
        )
        .await
        .unwrap();
    let owner_actor = AuthenticatedUser::organization_member(owner.user_id().clone(), owner.role());
    let invited = directory
        .create_from_email(
            &change(owner_actor.clone(), NOW.get() + 1, '2'),
            &RequestId::generate(),
            "member@example.test",
            EmailAdmission::On,
        )
        .await
        .unwrap()
        .membership;
    assert!(!UserDirectory::has_any_upstream_identity(&db).await.unwrap());

    for (kind, value) in [
        (
            crate::DirectoryIdentifierKind::UserName,
            "member@example.test",
        ),
        (crate::DirectoryIdentifierKind::ExternalId, "ext-member"),
    ] {
        set_dir(&built_in_only, invited.user_id(), kind, value)
            .await
            .unwrap();
    }
    assert!(
        !UserDirectory::has_any_upstream_identity(&db).await.unwrap(),
        "Directory identifiers alone leave Built-in Sign-in available"
    );
    crate::tests::remove_organization_member(
        db.clone(),
        &change(owner_actor, NOW.get() + 2, '9'),
        invited.user_id(),
        &IfMatch::any(),
    )
    .await;
    assert!(
        !UserDirectory::has_any_upstream_identity(&db).await.unwrap(),
        "removed Member holding only Directory identifiers leaves Built-in Sign-in available"
    );
}

/// Reports whether any User holds an upstream identity-provider identifier:
/// false for an empty database, Built-in Users, or Users holding only
/// Directory identifiers, and true once any User holds an OIDC Subject, a
/// `NameID`, or an unlinked legacy `users.subject` row from an earlier release,
/// even after that User's Organization Membership is removed.
#[tokio::test]
async fn has_any_upstream_identity_distinguishes_built_in_from_identity_provider_users() {
    use coral_test_support::{change, trace};
    use coral_workspace::{AuthenticatedUser, IfMatch};

    assert_built_in_and_directory_only_allow_built_in().await;

    // An OIDC Subject or NameID User makes `has_any_upstream_identity` true,
    // and removing that User's Organization Membership keeps their identifier.
    for (case, login) in [
        (
            "OIDC Subject",
            VerifiedLogin::oidc(ISSUER, "ana", None, NOW),
        ),
        ("NameID", VerifiedLogin::name_id("ana-name-id", None, NOW)),
    ] {
        let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let db = fixture.database();
        let directory = UserDirectory::new(db.clone());
        let owner = directory
            .create_first_owner(
                "owner@example.test",
                "Owner",
                "correct horse battery",
                NOW,
                trace('3'),
            )
            .await
            .unwrap();
        let owner_actor =
            AuthenticatedUser::organization_member(owner.user_id().clone(), owner.role());
        let LoginProvisioning::Provisioned(user_id) =
            directory.provision_login(login).await.unwrap()
        else {
            panic!("{case}: login must provision a User");
        };
        assert!(
            UserDirectory::has_any_upstream_identity(&db).await.unwrap(),
            "{case}: User holds a User Identifier"
        );

        crate::tests::remove_organization_member(
            db.clone(),
            &change(owner_actor, NOW.get() + 10, '4'),
            &user_id,
            &IfMatch::any(),
        )
        .await;
        assert!(
            UserDirectory::has_any_upstream_identity(&db).await.unwrap(),
            "{case}: removed Member still holds their User Identifier"
        );
    }

    // An unlinked legacy OIDC User (whose Subject lives only in `users.subject`
    // because an earlier release wrote it concurrently during a rolling upgrade)
    // is also detected.
    let legacy = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let _legacy_user = insert_user_as_the_release_before(&legacy, "legacy-sub").await;
    assert!(
        !super::any_sign_in_exists(&*legacy.database())
            .await
            .unwrap(),
        "legacy row is not yet in user_identifiers"
    );
    assert!(
        UserDirectory::has_any_upstream_identity(&legacy.database())
            .await
            .unwrap(),
        "unlinked legacy users.subject row counts as an upstream identifier"
    );
}

#[test]
fn user_identifier_kind_classifies_sign_in_and_directory_kinds() {
    let cases = [
        (UserIdentifierKind::Subject, "subject", true, false),
        (UserIdentifierKind::NameId, "name_id", true, false),
        (
            UserIdentifierKind::DirectoryUserName,
            "directory_user_name",
            false,
            true,
        ),
        (
            UserIdentifierKind::DirectoryExternalId,
            "directory_external_id",
            false,
            true,
        ),
    ];
    for (kind, name, is_sign_in, is_directory) in cases {
        assert_eq!(kind.as_str(), name, "{kind:?}");
        assert_eq!(kind.is_sign_in_identifier(), is_sign_in, "{kind:?}");
        assert_eq!(kind.is_directory_identifier(), is_directory, "{kind:?}");
    }
}

async fn set_dir(
    fixture: &TestDatabase,
    user_id: &UserId,
    kind: crate::DirectoryIdentifierKind,
    value: &str,
) -> Result<bool, crate::DirectoryIdentifierError> {
    let db = fixture.database();
    let mut tx = db.begin().await.unwrap();
    let changed =
        UserDirectory::set_directory_identifier_in_transaction(&mut tx, user_id, kind, value, NOW)
            .await?;
    tx.commit().await.unwrap();
    Ok(changed)
}

async fn remove_dir(
    fixture: &TestDatabase,
    user_id: &UserId,
    kind: crate::DirectoryIdentifierKind,
) -> bool {
    let db = fixture.database();
    let mut tx = db.begin().await.unwrap();
    let removed = UserDirectory::remove_directory_identifier_in_transaction(&mut tx, user_id, kind)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    removed
}

async fn stored_dir(fixture: &TestDatabase, user_id: &UserId) -> crate::StoredDirectoryIdentifiers {
    let db = fixture.database();
    let mut tx = db.begin_read_snapshot().await.unwrap();
    let ids = UserDirectory::directory_identifiers_in_transaction(&mut tx, user_id)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    ids
}

async fn has_dir(fixture: &TestDatabase, user_id: &UserId) -> bool {
    let db = fixture.database();
    let mut tx = db.begin_read_snapshot().await.unwrap();
    let held = UserDirectory::has_directory_identifier_in_transaction(&mut tx, user_id)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    held
}

async fn find_dir_user_name(
    fixture: &TestDatabase,
    value: &str,
) -> Option<crate::DirectoryUserNameMatch> {
    let db = fixture.database();
    let mut snap = db.begin_read_snapshot().await.unwrap();
    let found = UserDirectory::find_by_directory_user_name_in_transaction(&mut snap, value)
        .await
        .unwrap();
    snap.commit().await.unwrap();
    found
}

async fn find_dir_external_id(fixture: &TestDatabase, value: &str) -> Option<UserId> {
    let db = fixture.database();
    let mut snap = db.begin_read_snapshot().await.unwrap();
    let found = UserDirectory::find_by_directory_external_id_in_transaction(&mut snap, value)
        .await
        .unwrap();
    snap.commit().await.unwrap();
    found
}

async fn assert_external_id_and_removal_rules(fixture: &TestDatabase, ana: &UserId, ben: &UserId) {
    use crate::{DirectoryIdentifierError, DirectoryIdentifierKind as DirKind};

    assert!(
        set_dir(fixture, ana, DirKind::ExternalId, "ext-1")
            .await
            .unwrap()
    );
    assert!(matches!(
        set_dir(fixture, ben, DirKind::ExternalId, "ext-1").await,
        Err(DirectoryIdentifierError::Conflict)
    ));
    assert!(
        set_dir(fixture, ben, DirKind::ExternalId, "EXT-1")
            .await
            .unwrap()
    );
    assert_eq!(
        find_dir_external_id(fixture, "ext-1").await,
        Some(ana.clone())
    );
    assert_eq!(
        find_dir_external_id(fixture, "EXT-1").await,
        Some(ben.clone())
    );
    assert_eq!(find_dir_external_id(fixture, "Ext-1").await, None);

    assert!(remove_dir(fixture, ana, DirKind::ExternalId).await);
    assert!(!remove_dir(fixture, ana, DirKind::ExternalId).await);
    assert!(has_dir(fixture, ana).await);
    assert!(
        set_dir(fixture, ben, DirKind::ExternalId, "ext-1")
            .await
            .unwrap()
    );
    assert!(remove_dir(fixture, ana, DirKind::UserName).await);
    assert!(!has_dir(fixture, ana).await);
    assert_holders(fixture, &[(subject("Ada@Example.test"), Some(ana))]).await;
}

/// Directory `userName` is case-insensitively unique while stored as exact
/// bytes, `externalId` is byte-exact unique, replacements and removals never
/// touch held sign-in identifiers, and conflicts are distinct from database
/// errors.
#[tokio::test]
async fn directory_identifiers_enforce_uniqueness_preserve_exact_bytes_and_keep_sign_in_identifiers()
 {
    use crate::{
        DirectoryIdentifierError, DirectoryIdentifierKind as DirKind, DirectoryUserNameMatch,
        StoredDirectoryIdentifiers,
    };

    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let (ana, ben) = (new_user_id(), new_user_id());

    assert_eq!(
        link(&fixture, subject("Ada@Example.test"), &ana).await,
        LinkOutcome::Linked
    );
    assert!(!has_dir(&fixture, &ana).await);
    assert!(
        set_dir(&fixture, &ana, DirKind::UserName, "Ada@Example.test")
            .await
            .unwrap()
    );
    assert!(has_dir(&fixture, &ana).await);
    assert_eq!(
        stored_dir(&fixture, &ana).await,
        StoredDirectoryIdentifiers {
            user_name: Some("Ada@Example.test".into()),
            external_id: None,
        }
    );
    assert_eq!(
        find_dir_user_name(&fixture, "ada@example.TEST").await,
        Some(DirectoryUserNameMatch {
            user_id: ana.clone(),
            value: "Ada@Example.test".into(),
        })
    );

    assert!(
        !set_dir(&fixture, &ana, DirKind::UserName, "Ada@Example.test")
            .await
            .unwrap()
    );
    assert!(
        set_dir(&fixture, &ana, DirKind::UserName, "ADA@example.test")
            .await
            .unwrap()
    );
    assert_eq!(
        stored_dir(&fixture, &ana).await.user_name.as_deref(),
        Some("ADA@example.test")
    );

    let conflict = set_dir(&fixture, &ben, DirKind::UserName, "ada@EXAMPLE.test")
        .await
        .unwrap_err();
    assert!(matches!(conflict, DirectoryIdentifierError::Conflict));
    assert!(conflict.database_error().is_none());
    let _conflict = conflict.into_database_error().unwrap_err();
    assert_eq!(
        stored_dir(&fixture, &ben).await,
        StoredDirectoryIdentifiers::default()
    );

    assert!(
        set_dir(&fixture, &ana, DirKind::UserName, "alicia@example.test")
            .await
            .unwrap()
    );
    assert!(
        set_dir(&fixture, &ben, DirKind::UserName, "Ada@Example.test")
            .await
            .unwrap()
    );
    assert!(
        set_dir(&fixture, &ana, DirKind::ExternalId, "Ada@Example.test")
            .await
            .unwrap()
    );
    assert!(matches!(
        set_dir(&fixture, &ben, DirKind::UserName, "ALICIA@example.test").await,
        Err(DirectoryIdentifierError::Conflict)
    ));
    assert_eq!(
        stored_dir(&fixture, &ben).await.user_name.as_deref(),
        Some("Ada@Example.test")
    );

    assert_external_id_and_removal_rules(&fixture, &ana, &ben).await;

    let db_err = DirectoryIdentifierError::Database(coral_db::Error::WriterBusy);
    assert!(db_err.database_error().is_some());
    let _inner = db_err.into_database_error().unwrap();
    let corrupt = DirectoryIdentifierError::CorruptData("corrupt".into());
    assert!(corrupt.database_error().is_none());
    let _corrupt = corrupt.into_database_error().unwrap_err();
}

/// Batch lookup of Directory-identifier holders separates Directory identifiers
/// from sign-in identifiers in one statement regardless of batch size.
#[tokio::test]
async fn directory_identifier_holders_among_batches_in_constant_statements() {
    use crate::DirectoryIdentifierKind as DirKind;

    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = fixture.database();
    let mut users = Vec::new();
    let mut expected_holders = std::collections::HashSet::new();
    for idx in 0..12 {
        let user = new_user_id();
        match idx % 4 {
            0 => {
                set_dir(&fixture, &user, DirKind::UserName, &format!("user-{idx}"))
                    .await
                    .unwrap();
                expected_holders.insert(user.clone());
            }
            1 => {
                set_dir(&fixture, &user, DirKind::ExternalId, &format!("ext-{idx}"))
                    .await
                    .unwrap();
                expected_holders.insert(user.clone());
            }
            2 => {
                link(&fixture, subject(&format!("sub-{idx}")), &user).await;
            }
            _ => {}
        }
        users.push(user);
    }

    let small_refs: Vec<&UserId> = users.iter().take(2).collect();
    let before_small = fixture.statements_sent();
    let mut snap = db.begin_read_snapshot().await.unwrap();
    let small =
        UserDirectory::directory_identifier_holders_among_in_transaction(&mut snap, &small_refs)
            .await
            .unwrap();
    snap.commit().await.unwrap();
    let small_sent = fixture.statements_sent() - before_small;

    let all_refs: Vec<&UserId> = users.iter().collect();
    let before_large = fixture.statements_sent();
    let mut snap = db.begin_read_snapshot().await.unwrap();
    let large =
        UserDirectory::directory_identifier_holders_among_in_transaction(&mut snap, &all_refs)
            .await
            .unwrap();
    snap.commit().await.unwrap();
    let large_sent = fixture.statements_sent() - before_large;

    assert_eq!(small_sent, large_sent);
    assert_eq!(large, expected_holders);
    assert_eq!(small.len(), 2);

    let mut snap = db.begin_read_snapshot().await.unwrap();
    assert!(
        UserDirectory::directory_identifier_holders_among_in_transaction(&mut snap, &[])
            .await
            .unwrap()
            .is_empty()
    );
    snap.commit().await.unwrap();
}

/// Two concurrent inserts of case-variant `directory_user_name` values converge
/// on one winner and report `Conflict` to the loser.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_directory_user_name_case_variants_leave_one_winner() {
    use crate::{DirectoryIdentifierError, DirectoryIdentifierKind as DirKind};

    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let ana = new_user_id();
    let ben = new_user_id();

    let (first, second) = tokio::join!(
        set_dir(&fixture, &ana, DirKind::UserName, "Alice@Example.test"),
        set_dir(&fixture, &ben, DirKind::UserName, "alice@example.test"),
    );
    let (winner, winner_value, loser) = match (first, second) {
        (Ok(true), Err(DirectoryIdentifierError::Conflict)) => (&ana, "Alice@Example.test", &ben),
        (Err(DirectoryIdentifierError::Conflict), Ok(true)) => (&ben, "alice@example.test", &ana),
        other => panic!("expected one winner and one Conflict, got {other:?}"),
    };
    assert_eq!(
        stored_dir(&fixture, winner).await.user_name.as_deref(),
        Some(winner_value)
    );
    assert_eq!(stored_dir(&fixture, loser).await.user_name, None);
}

/// Non-ASCII `directory_user_name` case variants collide and match identically
/// on SQLite and Postgres while preserving the stored exact bytes.
#[tokio::test]
async fn directory_user_name_non_ascii_case_folding_is_consistent_and_preserves_bytes() {
    use crate::{
        DirectoryIdentifierError, DirectoryIdentifierKind as DirKind, DirectoryUserNameMatch,
        UserDirectory,
    };

    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let asa = new_user_id();
    let saul = new_user_id();
    let other = new_user_id();

    assert!(
        set_dir(&fixture, &asa, DirKind::UserName, "Åsa@Example.test")
            .await
            .unwrap()
    );
    assert!(
        set_dir(&fixture, &saul, DirKind::UserName, "Saúl@Example.test")
            .await
            .unwrap()
    );

    let db = fixture.database();
    let mut snap = db.begin_read_snapshot().await.unwrap();
    assert_eq!(
        UserDirectory::find_by_directory_user_name_in_transaction(&mut snap, "åsa@example.test")
            .await
            .unwrap(),
        Some(DirectoryUserNameMatch {
            user_id: asa.clone(),
            value: "Åsa@Example.test".to_string(),
        })
    );
    assert_eq!(
        UserDirectory::find_by_directory_user_name_in_transaction(&mut snap, "SAÚL@EXAMPLE.TEST")
            .await
            .unwrap(),
        Some(DirectoryUserNameMatch {
            user_id: saul.clone(),
            value: "Saúl@Example.test".to_string(),
        })
    );
    snap.commit().await.unwrap();

    for colliding in ["åsa@example.test", "ÅSA@EXAMPLE.TEST", "SAÚL@example.test"] {
        assert!(matches!(
            set_dir(&fixture, &other, DirKind::UserName, colliding).await,
            Err(DirectoryIdentifierError::Conflict)
        ));
    }

    assert!(
        set_dir(&fixture, &asa, DirKind::UserName, "åsa@example.test")
            .await
            .unwrap(),
        "same User can case-rename non-ASCII directory_user_name in place"
    );
    assert_eq!(
        stored_dir(&fixture, &asa).await.user_name.as_deref(),
        Some("åsa@example.test")
    );
}

/// Concurrent writes of distinct values for the same `(user_id, kind)` both
/// succeed (the later writer replaces the earlier) instead of returning a
/// false `DirectoryIdentifierError::Conflict`.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_same_user_directory_identifier_writes_replace_without_false_conflict() {
    use crate::DirectoryIdentifierKind as DirKind;

    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    for round in 0..5 {
        let user = new_user_id();
        let first_name = format!("first-{round}@example.test");
        let second_name = format!("second-{round}@example.test");
        let (first, second) = tokio::join!(
            set_dir(&fixture, &user, DirKind::UserName, &first_name),
            set_dir(&fixture, &user, DirKind::UserName, &second_name),
        );
        assert!(
            matches!(first, Ok(true)),
            "round {round} first write must succeed without false Conflict: {first:?}"
        );
        assert!(
            matches!(second, Ok(true)),
            "round {round} second write must succeed without false Conflict: {second:?}"
        );
        let stored = stored_dir(&fixture, &user).await.user_name;
        assert!(
            stored.as_deref() == Some(first_name.as_str())
                || stored.as_deref() == Some(second_name.as_str()),
            "round {round} stored value must be one of the two concurrent writes: {stored:?}"
        );
    }
}

/// Case-insensitive sign-in candidate lookup finds ASCII and non-ASCII Unicode
/// case variants identically on SQLite and Postgres, includes legacy unlinked
/// `users.subject` rows for `Subject`, deduplicates linked `Subject` rows, and
/// keeps `Subject` and `NameId` isolated.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "covers Unicode, Kelvin-sign, legacy users.subject, and ambiguous candidate lookups"
)]
async fn find_sign_in_identifier_candidates_handles_unicode_legacy_subjects_and_ambiguity() {
    use crate::{SignInIdentifierMatch, UserDirectory};

    async fn provision(directory: &UserDirectory, login: VerifiedLogin<'_>) -> UserId {
        match directory.provision_login(login).await.unwrap() {
            LoginProvisioning::Provisioned(id) => id,
            other => panic!("expected provisioned user, got {other:?}"),
        }
    }

    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = fixture.database();
    let directory = UserDirectory::new(db.clone());

    let oidc_lower = provision(
        &directory,
        VerifiedLogin::oidc(ISSUER, "müller@example.test", None, UnixNanos::new(1)),
    )
    .await;
    let legacy_upper = insert_user_as_the_release_before(&fixture, "MÜLLER@Example.test").await;
    let ascii_kelvin_subject = provision(
        &directory,
        VerifiedLogin::oidc(ISSUER, "k@example.test", None, UnixNanos::new(5)),
    )
    .await;
    let legacy_ascii_kelvin =
        insert_user_as_the_release_before(&fixture, "kelvin@example.test").await;
    let name_id_user = provision(
        &directory,
        VerifiedLogin::name_id("Åsa@Example.test", None, UnixNanos::new(2)),
    )
    .await;
    let ascii_a = provision(
        &directory,
        VerifiedLogin::name_id("alice@example.test", None, UnixNanos::new(3)),
    )
    .await;
    let ascii_b = provision(
        &directory,
        VerifiedLogin::name_id("Alice@Example.test", None, UnixNanos::new(4)),
    )
    .await;

    let mut snap = db.begin_read_snapshot().await.unwrap();

    // Unicode Subject finds both the stored `user_identifiers` row and the
    // unlinked legacy `users.subject` row without duplicating `oidc_lower`.
    let mut expected_subjects = vec![
        SignInIdentifierMatch {
            user_id: oidc_lower,
            value: "müller@example.test".into(),
        },
        SignInIdentifierMatch {
            user_id: legacy_upper,
            value: "MÜLLER@Example.test".into(),
        },
    ];
    expected_subjects.sort_by(|a, b| a.user_id.as_str().cmp(b.user_id.as_str()));
    assert_eq!(
        UserDirectory::find_sign_in_identifier_candidates_in_transaction(
            &mut snap,
            UserIdentifierKind::Subject,
            "Müller@example.test",
        )
        .await
        .unwrap(),
        expected_subjects
    );

    // Non-ASCII inputs whose Unicode lowercase is ASCII (e.g. Kelvin sign
    // `\u{212A}` -> `k`) still find pure-ASCII stored rows in both
    // `user_identifiers` and unlinked legacy `users.subject`.
    assert_eq!(
        UserDirectory::find_sign_in_identifier_candidates_in_transaction(
            &mut snap,
            UserIdentifierKind::Subject,
            "\u{212A}@example.test",
        )
        .await
        .unwrap(),
        vec![SignInIdentifierMatch {
            user_id: ascii_kelvin_subject,
            value: "k@example.test".into(),
        }]
    );
    assert_eq!(
        UserDirectory::find_sign_in_identifier_candidates_in_transaction(
            &mut snap,
            UserIdentifierKind::Subject,
            "\u{212A}elvin@example.test",
        )
        .await
        .unwrap(),
        vec![SignInIdentifierMatch {
            user_id: legacy_ascii_kelvin,
            value: "kelvin@example.test".into(),
        }]
    );

    // NameId lookup does not see Subject rows, and matches non-ASCII Unicode.
    assert_eq!(
        UserDirectory::find_sign_in_identifier_candidates_in_transaction(
            &mut snap,
            UserIdentifierKind::NameId,
            "müller@example.test",
        )
        .await
        .unwrap(),
        Vec::new()
    );
    assert_eq!(
        UserDirectory::find_sign_in_identifier_candidates_in_transaction(
            &mut snap,
            UserIdentifierKind::NameId,
            "åsa@example.test",
        )
        .await
        .unwrap(),
        vec![SignInIdentifierMatch {
            user_id: name_id_user,
            value: "Åsa@Example.test".into(),
        }]
    );

    // Multiple ASCII case-equivalent NameId holders are both returned.
    let mut expected_ascii = vec![
        SignInIdentifierMatch {
            user_id: ascii_a,
            value: "alice@example.test".into(),
        },
        SignInIdentifierMatch {
            user_id: ascii_b,
            value: "Alice@Example.test".into(),
        },
    ];
    expected_ascii.sort_by(|a, b| a.user_id.as_str().cmp(b.user_id.as_str()));
    assert_eq!(
        UserDirectory::find_sign_in_identifier_candidates_in_transaction(
            &mut snap,
            UserIdentifierKind::NameId,
            "alice@example.test",
        )
        .await
        .unwrap(),
        expected_ascii
    );
    assert_eq!(
        UserDirectory::find_sign_in_identifier_candidates_in_transaction(
            &mut snap,
            UserIdentifierKind::DirectoryUserName,
            "alice@example.test",
        )
        .await
        .unwrap(),
        Vec::new()
    );

    snap.commit().await.unwrap();
}
