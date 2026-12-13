//! Listing Organization Memberships with their Sign-in Credential and User
//! Identifier presence.

use coral_db::UnixNanos;
use coral_test_support::{TestDatabase, change};
use coral_workspace::{
    AuthenticatedUser, Denial, EmailAdmission, Error as Workspace, IfMatch, OrganizationModule,
    OrganizationRole, RequestId,
};

use crate::sign_in_credentials::{self, NewPassword, PasswordHash};
use crate::tests::{provision_oidc, provisioned, remove_organization_member};
use crate::user_identifiers::tests::insert_user_as_the_release_before;
use crate::{
    Error, ListedOrganizationMember, UserDirectory, UserId, UserIdentifier, UserIdentifierKind,
    VerifiedLogin,
};

async fn bootstrap_owner(fixture: &TestDatabase) -> (UserDirectory, AuthenticatedUser, UserId) {
    let directory = UserDirectory::new(fixture.database()).with_bootstrap_owner(
        UserIdentifier::new(UserIdentifierKind::Subject, "owner-sub"),
    );
    let owner_id = provisioned(
        directory
            .provision_login(VerifiedLogin::oidc(
                "https://issuer.test",
                "owner-sub",
                Some("Owner"),
                UnixNanos::new(1),
            ))
            .await
            .unwrap(),
    );
    let owner = AuthenticatedUser::organization_member(owner_id.clone(), OrganizationRole::Owner);
    (directory, owner, owner_id)
}

async fn set_password(fixture: &TestDatabase, user: &UserId, hash: &PasswordHash, at: i64) {
    let db = fixture.database();
    let mut tx = db.begin().await.unwrap();
    sign_in_credentials::set_in_transaction(&mut tx, user, hash, UnixNanos::new(at))
        .await
        .unwrap();
    tx.commit().await.unwrap();
}

async fn create_credentialed_member(
    fixture: &TestDatabase,
    directory: &UserDirectory,
    owner: &AuthenticatedUser,
    email: &str,
    hash: &PasswordHash,
    at: i64,
) -> UserId {
    let created = directory
        .create_from_email(
            &change(owner.clone(), at, '2'),
            &RequestId::generate(),
            email,
            EmailAdmission::On,
        )
        .await
        .unwrap()
        .membership;
    set_password(fixture, created.user_id(), hash, at + 1).await;
    created.user_id().clone()
}

async fn create_legacy_subject_member(fixture: &TestDatabase, subject: &str, at: i64) -> UserId {
    let legacy = insert_user_as_the_release_before(fixture, subject).await;
    let db = fixture.database();
    let mut tx = db.begin().await.unwrap();
    OrganizationModule::provision_login_in_transaction(
        &mut tx,
        &change(
            AuthenticatedUser::organization_member(legacy.clone(), OrganizationRole::Member),
            at,
            '3',
        ),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    legacy
}

async fn remove_email_member(
    fixture: &TestDatabase,
    directory: &UserDirectory,
    owner: &AuthenticatedUser,
    email: &str,
    at: i64,
) {
    let departing = directory
        .create_from_email(
            &change(owner.clone(), at, '4'),
            &RequestId::generate(),
            email,
            EmailAdmission::On,
        )
        .await
        .unwrap()
        .membership;
    remove_organization_member(
        fixture.database(),
        &change(owner.clone(), at + 1, '5'),
        departing.user_id(),
        &IfMatch::version(departing.version()),
    )
    .await;
}

// Catches: non-Owners reading the Organization directory, removed Members
// appearing in the list, or listed Memberships misreporting `has_sign_in_credential`
// or `has_user_identifier` across unjoined email invites, Sign-in Credential
// holders, OIDC `Subject` and SAML `NameID` holders, and Users from before the
// User Identifier store whose Subject lives only on `users.subject`.
#[tokio::test]
async fn listing_organization_memberships_requires_an_owner_and_reports_directory_facts() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let (directory, owner, owner_id) = bootstrap_owner(&fixture).await;
    let hash = NewPassword::parse("correct horse battery")
        .unwrap()
        .hash()
        .await
        .unwrap();

    let oidc_member =
        provision_oidc(fixture.database(), "https://issuer.test", "member-sub", 2).await;
    let saml_member = provisioned(
        directory
            .provision_login(VerifiedLogin::name_id(
                "saml-name-id",
                Some("Saml"),
                UnixNanos::new(3),
            ))
            .await
            .unwrap(),
    );
    let invited = directory
        .create_from_email(
            &change(owner.clone(), 10, '1'),
            &RequestId::generate(),
            "invited@example.test",
            EmailAdmission::On,
        )
        .await
        .unwrap()
        .membership;
    let credentialed = create_credentialed_member(
        &fixture,
        &directory,
        &owner,
        "credential@example.test",
        &hash,
        11,
    )
    .await;
    let both = provision_oidc(fixture.database(), "https://issuer.test", "both-sub", 12).await;
    set_password(&fixture, &both, &hash, 12).await;
    let legacy_subject_only = create_legacy_subject_member(&fixture, "legacy-sub-only", 13).await;
    remove_email_member(&fixture, &directory, &owner, "departing@example.test", 14).await;

    let non_owner =
        AuthenticatedUser::organization_member(oidc_member.clone(), OrganizationRole::Member);
    assert!(matches!(
        directory
            .list_organization_memberships(&non_owner, &coral_test_support::page_request(None, 20))
            .await,
        Err(Error::Organization(Workspace::PermissionDenied(
            Denial::OrganizationOwnerRequired
        )))
    ));
    let too_wide = coral_test_support::page_request(None, coral_workspace::MAX_LIST_PAGE_SIZE + 1);
    assert!(matches!(
        directory
            .list_organization_memberships(&owner, &too_wide)
            .await,
        Err(Error::Organization(Workspace::InvalidInput(_)))
    ));

    let listed: Vec<ListedOrganizationMember> = coral_test_support::read_pages(2, |request| {
        let (directory, owner) = (directory.clone(), owner.clone());
        async move {
            directory
                .list_organization_memberships(&owner, &request)
                .await
        }
    })
    .await
    .into_iter()
    .flatten()
    .collect();
    let flags: Vec<_> = listed
        .iter()
        .map(|entry| {
            (
                entry.membership.user_id().clone(),
                entry.has_sign_in_credential,
                entry.has_user_identifier,
            )
        })
        .collect();
    let mut expected = vec![
        (owner_id, false, true),
        (oidc_member, false, true),
        (saml_member, false, true),
        (invited.user_id().clone(), false, false),
        (credentialed, true, false),
        (both, true, true),
        (legacy_subject_only, false, true),
    ];
    expected.sort_by(|left, right| left.0.cmp(&right.0));
    assert_eq!(flags, expected);
}

async fn sent_for_member_count(member_count: usize) -> (usize, u64) {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let (directory, owner, _owner_id) = bootstrap_owner(&fixture).await;
    let hash = NewPassword::parse("correct horse battery")
        .unwrap()
        .hash()
        .await
        .unwrap();

    for index in 1..member_count {
        let at = i64::try_from(index).unwrap() * 10;
        match index % 4 {
            1 => {
                provision_oidc(
                    fixture.database(),
                    "https://issuer.test",
                    &format!("oidc-{index}"),
                    at,
                )
                .await;
            }
            2 => {
                create_credentialed_member(
                    &fixture,
                    &directory,
                    &owner,
                    &format!("cred{index}@example.test"),
                    &hash,
                    at,
                )
                .await;
            }
            3 => {
                create_legacy_subject_member(&fixture, &format!("legacy-{index}"), at).await;
            }
            _ => {
                directory
                    .create_from_email(
                        &change(owner.clone(), at, 'c'),
                        &RequestId::generate(),
                        &format!("invited{index}@example.test"),
                        EmailAdmission::On,
                    )
                    .await
                    .unwrap();
            }
        }
    }

    let before = fixture.statements_sent();
    let listed = directory
        .list_organization_memberships(&owner, &coral_test_support::page_request(None, 20))
        .await
        .unwrap()
        .items;
    (listed.len(), fixture.statements_sent() - before)
}

// Catches: `list_organization_memberships` issuing a statement per Member when
// reading profiles, Sign-in Credentials, User Identifiers, or legacy Subjects.
#[tokio::test]
async fn listing_organization_memberships_sends_as_many_statements_for_twelve_members_as_for_two() {
    let (few_rows, few_sent) = sent_for_member_count(2).await;
    let (many_rows, many_sent) = sent_for_member_count(12).await;
    assert_eq!(few_rows, 2);
    assert_eq!(many_rows, 12);
    assert_eq!(few_sent, many_sent);
}
