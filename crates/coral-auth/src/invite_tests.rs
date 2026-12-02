//! The User that an Organization Owner's invite creates.

use coral_test_support::{TestDatabase, provision_user};
use coral_workspace::{
    AccessRemovalTarget, AuthenticatedUser, ChangeContext, Error as Workspace, IfMatch,
    Invitations, OrganizationRole, RequestId, TraceId, WorkspaceModule,
};
use sea_query::{Alias, Expr, ExprTrait as _, Query};

use crate::sign_in_credentials::{self, PasswordCheck};
use crate::{Error, UserDirectory, UserId};

fn change(actor: &AuthenticatedUser, at: i64) -> ChangeContext {
    ChangeContext::new(
        actor.clone(),
        coral_db::UnixNanos::new(at),
        TraceId::parse(&"c".repeat(32)).unwrap(),
    )
}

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

/// The count of User Identifiers that a User holds.
async fn identifiers(fixture: &TestDatabase, user: &UserId) -> i64 {
    let (count,): (i64,) = fixture
        .database()
        .fetch_optional(
            Query::select()
                .expr(Expr::col(Alias::new("user_id")).count())
                .from(Alias::new("user_identifiers"))
                .and_where(Expr::col(Alias::new("user_id")).eq(user.as_str()))
                .to_owned(),
        )
        .await
        .unwrap()
        .unwrap();
    count
}

// Catches: an invite that gives the User an issuer, a Subject, a User
// Identifier or a Sign-in Credential, and one that brings a removed User back
// instead of creating a new one.
#[tokio::test]
async fn an_invite_creates_a_new_user_with_no_identifier_and_no_sign_in_credential() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let owner = provision_user(database.clone(), "user:owner", OrganizationRole::Owner).await;
    let directory = UserDirectory::new(database.clone());

    let invited = directory
        .create_from_email(
            &change(&owner, 10),
            &RequestId::generate(),
            "ada@example.test",
            Invitations::On,
        )
        .await
        .unwrap();
    let ada = invited.user_id().clone();
    assert_eq!(
        users(&fixture).await,
        [(ada.as_str().to_owned(), None, None)]
    );
    assert_eq!(identifiers(&fixture, &ada).await, 0);
    let check = sign_in_credentials::check(&database, &ada, "any password at all").await;
    assert_eq!(check.unwrap(), PasswordCheck::NoCredential);

    let workspaces = WorkspaceModule::new(database.clone());
    let removal = change(&owner, 20);
    let mut tx = database.begin().await.unwrap();
    let prepared = workspaces
        .prepare_access_removal_in_transaction(
            &mut tx,
            &removal,
            AccessRemovalTarget::OrganizationMember {
                user: &ada,
                if_match: &IfMatch::version(invited.version()),
                transfer_to: None,
            },
        )
        .await
        .unwrap();
    workspaces
        .apply_access_removal_in_transaction(&mut tx, &removal, prepared)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let returning = directory
        .create_from_email(
            &change(&owner, 30),
            &RequestId::generate(),
            "Ada@Example.test",
            Invitations::On,
        )
        .await
        .unwrap();
    assert_ne!(returning.user_id(), &ada);
    assert_eq!(returning.version(), invited.version());
}

// Catches: two invites of one email that both commit because each compared
// before the other wrote, and a refused invite that leaves a `users` row.
#[tokio::test(flavor = "multi_thread")]
async fn two_invites_of_one_email_at_the_same_moment_make_one_user() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let owner = provision_user(database.clone(), "user:owner", OrganizationRole::Owner).await;
    let directory = UserDirectory::new(database);
    let invite = async |email: &str| {
        directory
            .create_from_email(
                &change(&owner, 10),
                &RequestId::generate(),
                email,
                Invitations::On,
            )
            .await
    };

    let (first, second) = tokio::join!(invite("bea@example.test"), invite("BEA@example.test "));

    let (made, refused) = match (first, second) {
        (Ok(made), Err(refused)) | (Err(refused), Ok(made)) => (made, refused),
        other => panic!("one invite commits and the other is refused: {other:?}"),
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
