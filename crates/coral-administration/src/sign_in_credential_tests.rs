//! Removing an Organization Membership deletes the User's Sign-in Credential
//! and Credential Link.
use coral_auth::credential_links::{self, CredentialLinkError};
use coral_auth::sign_in_credentials::{self, NewPassword, PasswordCheck};
use coral_test_support::{TestDatabase, provision_user};
use coral_workspace::{
    IfMatch, OrganizationRole, ProfileName, UserId, WorkspaceDisplayName, WorkspaceModule,
    WorkspaceRole,
};

use crate::AccessLifecycleModule;

const PASSWORD: &str = "correct horse battery";

#[tokio::test]
async fn removing_an_organization_membership_deletes_the_credential() {
    let database = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = database.database();
    let owner = provision_user(db.clone(), "user:owner", OrganizationRole::Owner).await;
    let member = provision_user(db.clone(), "user:member", OrganizationRole::Member).await;
    let pw = NewPassword::parse(PASSWORD).unwrap();
    let hash = pw.hash().await.unwrap();
    let at = coral_db::UnixNanos::new(1);
    for user in [owner.user_id(), member.user_id()] {
        let mut tx = db.begin().await.unwrap();
        sign_in_credentials::set_in_transaction(&mut tx, user, &hash, at)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    let owner_link = credential_links::create(&db, &owner, owner.user_id(), at)
        .await
        .unwrap();
    let member_link = credential_links::create(&db, &owner, member.user_id(), at)
        .await
        .unwrap();
    let workspaces = WorkspaceModule::new(db.clone());
    let workspace = workspaces
        .create(
            &coral_test_support::change(owner.clone(), 50, 'a'),
            WorkspaceDisplayName::parse("General").unwrap(),
        )
        .await
        .unwrap();
    workspaces
        .set_membership(
            &coral_test_support::change(owner.clone(), 60, 'b'),
            workspace.id(),
            &member,
            WorkspaceRole::Member,
        )
        .await
        .unwrap();
    let lifecycle = AccessLifecycleModule::new(db.clone(), workspaces);

    // Removing a Workspace Membership keeps the User's Credential Link.
    lifecycle
        .remove_workspace_member(
            &coral_test_support::change(owner.clone(), 70, 'c'),
            workspace.id(),
            member.user_id(),
            &IfMatch::any(),
        )
        .await
        .unwrap();
    let name = ProfileName::parse("Ada").unwrap();
    assert_eq!(
        credential_links::consume(&db, member_link.value.expose(), &name, &pw, at)
            .await
            .unwrap(),
        *member.user_id()
    );
    let member_link = credential_links::create(&db, &owner, member.user_id(), at)
        .await
        .unwrap();

    let check = |user: &UserId| {
        let (db, user) = (db.clone(), user.clone());
        async move {
            sign_in_credentials::check(&db, &user, PASSWORD)
                .await
                .unwrap()
        }
    };

    lifecycle
        .remove_organization_member(
            &coral_test_support::change(owner.clone(), 100, '1'),
            member.user_id(),
            &IfMatch::any(),
            None,
        )
        .await
        .unwrap();

    assert_eq!(check(member.user_id()).await, PasswordCheck::NoCredential);
    assert_eq!(check(owner.user_id()).await, PasswordCheck::Matches);
    // Rejoining the member must not revive the deleted Credential Link.
    coral_workspace::OrganizationModule::new(db.clone())
        .provision_login(&coral_test_support::change(member.clone(), 110, '2'))
        .await
        .unwrap();
    assert!(matches!(
        credential_links::consume(&db, member_link.value.expose(), &name, &pw, at).await,
        Err(CredentialLinkError::InvalidLink)
    ));
    assert_eq!(
        credential_links::consume(&db, owner_link.value.expose(), &name, &pw, at)
            .await
            .unwrap(),
        *owner.user_id()
    );
}
