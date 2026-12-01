//! Removing an Organization Membership deletes the User's Sign-in Credential,
//! and a removed User cannot set one again.
use coral_auth::sign_in_credentials::{self, CredentialError, NewPassword, PasswordCheck};
use coral_test_support::{TestDatabase, provision_user};
use coral_workspace::{Denial, IfMatch, OrganizationRole, UserId, WorkspaceModule};

use crate::AccessLifecycleModule;

const PASSWORD: &str = "correct horse battery";

#[tokio::test]
async fn removing_an_organization_membership_deletes_the_credential() {
    let database = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = database.database();
    let owner = provision_user(db.clone(), "user:owner", OrganizationRole::Owner).await;
    let member = provision_user(db.clone(), "user:member", OrganizationRole::Member).await;
    let hash = NewPassword::parse(PASSWORD).unwrap().hash().await.unwrap();
    let set = |user: UserId| {
        let (db, hash) = (db.clone(), &hash);
        async move {
            let mut tx = db.begin().await.unwrap();
            let at = coral_db::UnixNanos::new(1);
            sign_in_credentials::set_in_transaction(&mut tx, &user, hash, at).await?;
            tx.commit().await.unwrap();
            Ok::<_, CredentialError>(())
        }
    };
    let check = |user: UserId| {
        let db = db.clone();
        async move {
            sign_in_credentials::check(&db, &user, PASSWORD)
                .await
                .unwrap()
        }
    };
    set(owner.user_id().clone()).await.unwrap();
    set(member.user_id().clone()).await.unwrap();

    AccessLifecycleModule::new(db.clone(), WorkspaceModule::new(db.clone()))
        .remove_organization_member(
            &coral_test_support::change(owner.clone(), 100, '1'),
            member.user_id(),
            &IfMatch::any(),
            None,
        )
        .await
        .unwrap();

    assert_eq!(
        check(member.user_id().clone()).await,
        PasswordCheck::NoCredential
    );
    assert_eq!(check(owner.user_id().clone()).await, PasswordCheck::Matches);
    let refused = set(member.user_id().clone()).await;
    assert!(
        matches!(
            refused,
            Err(CredentialError::Organization(
                coral_workspace::Error::PermissionDenied(Denial::NoOrganizationMembership)
            ))
        ),
        "{refused:?}"
    );
    assert_eq!(
        check(member.user_id().clone()).await,
        PasswordCheck::NoCredential
    );
}
