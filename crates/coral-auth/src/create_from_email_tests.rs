//! Creating a User from an email, with no sign-in.

use coral_db::UnixNanos;
use coral_test_support::{TestDatabase, change, provision_user};
use coral_workspace::{
    AccessRemovalTarget, EmailAdmission, Error as Workspace, IfMatch, OrganizationRole, RequestId,
    VerifiedUserProfile, WorkspaceDisplayName, WorkspaceModule, WorkspaceRole,
};
use sea_query::{Alias, Query};

use crate::sign_in_credentials::{self, PasswordCheck};
use crate::{Error, LoginProvisioning, UserDirectory, VerifiedLogin, user_identifiers};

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
        .unwrap();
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

    let workspaces = WorkspaceModule::new(database.clone());
    let removal = change(owner.clone(), 20, '4');
    let mut tx = database.begin().await.unwrap();
    let target = AccessRemovalTarget::OrganizationMember {
        user: &ada,
        if_match: &IfMatch::version(created.version()),
        transfer_to: None,
    };
    let prepared = workspaces
        .prepare_access_removal_in_transaction(&mut tx, &removal, target)
        .await
        .unwrap();
    workspaces
        .apply_access_removal_in_transaction(&mut tx, &removal, prepared)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let returning = directory
        .create_from_email(
            &change(owner, 30, '6'),
            &RequestId::generate(),
            "Ada@Example.test",
            EmailAdmission::On,
        )
        .await
        .unwrap();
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
        .unwrap();
    let ada = created.user_id().clone();
    assert_eq!(
        grant(15, '3', " ADA@example.test ")
            .await
            .unwrap()
            .user_id(),
        &ada
    );

    let removal = change(owner.clone(), 20, '4');
    let mut tx = database.begin().await.unwrap();
    let target = AccessRemovalTarget::OrganizationMember {
        user: &ada,
        if_match: &IfMatch::version(created.version()),
        transfer_to: None,
    };
    let prepared = workspaces
        .prepare_access_removal_in_transaction(&mut tx, &removal, target)
        .await
        .unwrap();
    workspaces
        .apply_access_removal_in_transaction(&mut tx, &removal, prepared)
        .await
        .unwrap();
    tx.commit().await.unwrap();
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
        .unwrap();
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
        matches!(&refused, Error::Organization(Workspace::EmailHeld(held)) if held == made.user_id()),
        "{refused:?}"
    );
    assert_eq!(
        users(&fixture).await,
        [(made.user_id().as_str().to_owned(), None, None)]
    );
}
