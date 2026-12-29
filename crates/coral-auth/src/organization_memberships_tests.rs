//! Listing Organization Memberships with their Sign-in Credential and User
//! Identifier presence.

use std::collections::HashSet;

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
    let directory =
        directory.with_directory_provisioning(coral_workspace::DirectoryProvisioning::Configured);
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
                let uid = directory
                    .create_from_email(
                        &change(owner.clone(), at, 'c'),
                        &RequestId::generate(),
                        &format!("invited{index}@example.test"),
                        EmailAdmission::On,
                    )
                    .await
                    .unwrap()
                    .membership
                    .user_id()
                    .clone();
                let db = fixture.database();
                link_directory_id(
                    &db,
                    &uid,
                    crate::DirectoryIdentifierKind::ExternalId,
                    &format!("ext-{index}"),
                    at,
                )
                .await;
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

async fn refresh_profile(
    db: &coral_db::Database,
    user: &UserId,
    name: Option<&str>,
    email: Option<&str>,
    at: i64,
) {
    let mut tx = db.begin().await.unwrap();
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    OrganizationModule::refresh_profile_in_transaction(
        &mut tx,
        user,
        coral_workspace::VerifiedUserProfile::new(name, email, Some(true), None),
        UnixNanos::new(at),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
}

async fn walk_org_members_query(
    directory: &UserDirectory,
    owner: &AuthenticatedUser,
    invite_mode: coral_workspace::InviteMode,
    mut query: coral_workspace::OrganizationMembershipQuery,
) -> Vec<UserId> {
    let mut out = Vec::new();
    loop {
        let page = directory
            .list_organization_memberships_query(
                owner,
                invite_mode,
                invite_mode == coral_workspace::InviteMode::CredentialLink,
                &query,
            )
            .await
            .unwrap();
        out.extend(
            page.items
                .into_iter()
                .map(|m| m.membership.user_id().clone()),
        );
        match page.next_after {
            Some(cursor) => {
                let parsed = coral_workspace::MemberCursor::from_organization_cursor(
                    query.page.order,
                    &cursor.to_cursor(),
                )
                .expect("cursor parses");
                assert_eq!(parsed, cursor);
                query.page.after = Some(parsed);
            }
            None => break,
        }
    }
    out
}

async fn walk_org_members(
    directory: &UserDirectory,
    owner: &AuthenticatedUser,
    invite_mode: coral_workspace::InviteMode,
    order: coral_workspace::MemberOrder,
    role: Option<OrganizationRole>,
    state: Option<coral_workspace::OrganizationMemberState>,
    query: Option<&str>,
) -> Vec<UserId> {
    walk_org_members_query(
        directory,
        owner,
        invite_mode,
        coral_workspace::OrganizationMembershipQuery {
            page: coral_workspace::ListQuery {
                order,
                after: None,
                size: coral_db::PageSize::new(2).unwrap(),
                query: query.map(str::to_owned),
            },
            active_directory_emails: HashSet::new(),
            can_resend_invitation: false,
            role,
            state,
        },
    )
    .await
}

struct OrgMemberQueryFixture {
    _db: TestDatabase,
    directory: UserDirectory,
    owner: AuthenticatedUser,
    owner_id: UserId,
    alberto_id: UserId,
    ludo_id: UserId,
    anna_id: UserId,
    brad_id: UserId,
}

async fn org_member_query_fixture() -> OrgMemberQueryFixture {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = fixture.database();
    let (directory, owner, owner_id) = bootstrap_owner(&fixture).await;
    let hash = NewPassword::parse("correct horse battery")
        .unwrap()
        .hash()
        .await
        .unwrap();
    set_password(&fixture, &owner_id, &hash, 10).await;
    refresh_profile(
        &db,
        &owner_id,
        Some("Saúl Hernandez"),
        Some("saul@withcoral.com"),
        15,
    )
    .await;

    let alberto_id = create_credentialed_member(
        &fixture,
        &directory,
        &owner,
        "alberto@withcoral.com",
        &hash,
        20,
    )
    .await;
    refresh_profile(
        &db,
        &alberto_id,
        Some("Alberto Morabito"),
        Some("alberto@withcoral.com"),
        25,
    )
    .await;

    let brad_id = directory
        .create_from_email(
            &change(owner.clone(), 30, 'b'),
            &RequestId::generate(),
            "brad@withcoral.com",
            EmailAdmission::On,
        )
        .await
        .unwrap()
        .membership
        .user_id()
        .clone();
    let anna_id = directory
        .create_from_email(
            &change(owner.clone(), 31, 'c'),
            &RequestId::generate(),
            "anna%100_@withcoral.com",
            EmailAdmission::On,
        )
        .await
        .unwrap()
        .membership
        .user_id()
        .clone();
    let ludo_id = provision_oidc(fixture.database(), "https://issuer.test", "ludo-sub", 32).await;
    refresh_profile(
        &db,
        &ludo_id,
        Some("Ludovic Fardel"),
        Some("ludo@withcoral.com"),
        33,
    )
    .await;
    coral_test_support::set_upstream_disabled(&db, &ludo_id, true).await;

    OrgMemberQueryFixture {
        _db: fixture,
        directory,
        owner,
        owner_id,
        alberto_id,
        ludo_id,
        anna_id,
        brad_id,
    }
}

// Catches: organization membership sorting or composite keyset pagination
// disagreeing across Name, Email, Role, and State orders on SQLite or Postgres.
#[tokio::test]
async fn organization_memberships_query_sorts_and_pages_across_orders() {
    use coral_workspace::{InviteMode, MemberOrder};

    let f = org_member_query_fixture().await;
    let check = |order, expected: Vec<UserId>| {
        let directory = f.directory.clone();
        let owner = f.owner.clone();
        async move {
            assert_eq!(
                walk_org_members(
                    &directory,
                    &owner,
                    InviteMode::CredentialLink,
                    order,
                    None,
                    None,
                    None,
                )
                .await,
                expected,
                "{order:?}"
            );
        }
    };

    check(
        MemberOrder::NameAsc,
        vec![
            f.alberto_id.clone(),
            f.ludo_id.clone(),
            f.owner_id.clone(),
            f.anna_id.clone(),
            f.brad_id.clone(),
        ],
    )
    .await;
    check(
        MemberOrder::NameDesc,
        vec![
            f.owner_id.clone(),
            f.ludo_id.clone(),
            f.alberto_id.clone(),
            f.brad_id.clone(),
            f.anna_id.clone(),
        ],
    )
    .await;
    check(
        MemberOrder::EmailAsc,
        vec![
            f.alberto_id.clone(),
            f.anna_id.clone(),
            f.brad_id.clone(),
            f.ludo_id.clone(),
            f.owner_id.clone(),
        ],
    )
    .await;
    check(
        MemberOrder::RoleAsc,
        vec![
            f.owner_id.clone(),
            f.alberto_id.clone(),
            f.ludo_id.clone(),
            f.anna_id.clone(),
            f.brad_id.clone(),
        ],
    )
    .await;
    check(
        MemberOrder::StateAsc,
        vec![
            f.alberto_id.clone(),
            f.owner_id.clone(),
            f.anna_id.clone(),
            f.brad_id.clone(),
            f.ludo_id.clone(),
        ],
    )
    .await;
    check(
        MemberOrder::StateDesc,
        vec![f.ludo_id, f.anna_id, f.brad_id, f.alberto_id, f.owner_id],
    )
    .await;
}

// Catches: an accepted invitation still being filtered as Invited before
// first sign-in, or a cursor ranking it differently from the database.
#[tokio::test]
async fn accepted_invitation_is_active_before_first_sign_in() {
    use coral_workspace::{
        InviteMode, ListQuery, MemberOrder, OrganizationMemberState, OrganizationMembershipQuery,
    };
    let f = org_member_query_fixture().await;
    let mut query = OrganizationMembershipQuery {
        page: ListQuery {
            order: MemberOrder::StateAsc,
            after: None,
            size: coral_db::PageSize::new(1).unwrap(),
            query: None,
        },
        active_directory_emails: [
            "brad@withcoral.com".to_owned(),
            "ludo@withcoral.com".to_owned(),
        ]
        .into(),
        can_resend_invitation: true,
        role: None,
        state: None,
    };
    let mut rows = Vec::new();
    loop {
        let page = f
            .directory
            .list_organization_memberships_query(
                &f.owner,
                InviteMode::IdentityProvider,
                false,
                &query,
            )
            .await
            .unwrap();
        for item in page.items {
            if item.membership.user_id() == &f.brad_id {
                assert!(!item.has_user_identifier);
                assert!(query.active_in_directory(&item.profile));
            }
            rows.push(item.membership.user_id().clone());
        }
        query.page.after = page.next_after;
        if query.page.after.is_none() {
            break;
        }
        assert!(rows.len() <= 5, "cursor repeated a member");
    }
    assert_eq!(rows.len(), 5);
    assert_eq!(rows.iter().collect::<HashSet<_>>().len(), 5);
    let position = |id: &UserId| rows.iter().position(|row| row == id).unwrap();
    assert!(position(&f.brad_id) < position(&f.anna_id));
    assert_eq!(rows.last(), Some(&f.ludo_id));
    // Both the filter and the ordering repeat the directory predicate. One
    // bind per email would exceed the backend parameter limit on this page.
    query
        .active_directory_emails
        .extend((0..33_000).map(|id| format!("member{id}@example.test")));
    query.page.size = coral_db::PageSize::new(10).unwrap();
    for (state, expect_brad) in [
        (OrganizationMemberState::Enabled, true),
        (OrganizationMemberState::Invited, false),
    ] {
        query.state = Some(state);
        let page = f
            .directory
            .list_organization_memberships_query(
                &f.owner,
                InviteMode::IdentityProvider,
                false,
                &query,
            )
            .await
            .unwrap();
        let contains = |id: &UserId| {
            page.items
                .iter()
                .any(|item| item.membership.user_id() == id)
        };
        assert_eq!(contains(&f.brad_id), expect_brad);
        assert_eq!(contains(&f.anna_id), !expect_brad);
        assert!(!contains(&f.ludo_id));
    }
}

async fn walk_state_filter(
    directory: &UserDirectory,
    owner: &AuthenticatedUser,
    invite_mode: coral_workspace::InviteMode,
    can_resend_invitation: bool,
    order: coral_workspace::MemberOrder,
    state: coral_workspace::OrganizationMemberState,
) -> Vec<UserId> {
    walk_org_members_query(
        directory,
        owner,
        invite_mode,
        coral_workspace::OrganizationMembershipQuery {
            page: coral_workspace::ListQuery {
                order,
                after: None,
                size: coral_db::PageSize::new(2).unwrap(),
                query: None,
            },
            active_directory_emails: HashSet::new(),
            can_resend_invitation,
            role: None,
            state: Some(state),
        },
    )
    .await
}

// Catches: organization membership role/state/query filters misbehaving across
// invite modes or SQLite/Postgres, or accepting a mismatched cursor shape.
#[tokio::test]
async fn organization_memberships_query_filters_and_rejects_mismatched_cursors() {
    use coral_workspace::{
        InviteMode as Mode, MemberCursor, MemberOrder, OrganizationMemberState as State,
        OrganizationMembershipQuery,
    };

    let f = org_member_query_fixture().await;
    let unjoined = vec![f.alberto_id.clone(), f.anna_id.clone(), f.brad_id.clone()];
    for (mode, resend, state, expected) in [
        (
            Mode::CredentialLink,
            false,
            State::Invited,
            vec![f.anna_id.clone(), f.brad_id.clone()],
        ),
        (Mode::None, false, State::NotJoined, unjoined.clone()),
        (
            Mode::IdentityProvider,
            false,
            State::NotJoined,
            unjoined.clone(),
        ),
        (Mode::IdentityProvider, false, State::Invited, Vec::new()),
        (Mode::IdentityProvider, true, State::Invited, unjoined),
        (Mode::IdentityProvider, true, State::NotJoined, Vec::new()),
    ] {
        let got = walk_state_filter(
            &f.directory,
            &f.owner,
            mode,
            resend,
            MemberOrder::NameAsc,
            state,
        )
        .await;
        assert_eq!(got, expected, "{mode:?} resend={resend} {state:?}");
    }
    assert_eq!(
        walk_org_members(
            &f.directory,
            &f.owner,
            Mode::CredentialLink,
            MemberOrder::NameAsc,
            Some(OrganizationRole::Member),
            None,
            Some("%100_"),
        )
        .await,
        vec![f.anna_id]
    );
    assert_eq!(
        walk_org_members(
            &f.directory,
            &f.owner,
            Mode::CredentialLink,
            MemberOrder::NameAsc,
            None,
            None,
            Some("hernandez"),
        )
        .await,
        vec![f.owner_id.clone()]
    );
    assert!(matches!(
        f.directory
            .list_organization_memberships_query(
                &f.owner,
                Mode::CredentialLink,
                true,
                &OrganizationMembershipQuery {
                    page: coral_workspace::ListQuery {
                        order: MemberOrder::NameAsc,
                        after: Some(MemberCursor::UserId(f.owner_id)),
                        size: coral_db::PageSize::new(2).unwrap(),
                        query: None,
                    },
                    active_directory_emails: HashSet::new(),
                    can_resend_invitation: false,
                    role: None,
                    state: None,
                },
            )
            .await,
        Err(Error::Organization(Workspace::InvalidInput(_)))
    ));
}

// Catches: `coral:local` (whose profile is projected as "Local user" with no
// stored `user_profiles` row) sorting differently in SQL than its cursor key,
// which would repeat or skip rows across pages.
#[tokio::test]
async fn organization_memberships_query_sorts_and_paginates_local_user_consistently() {
    use coral_workspace::{InviteMode, MemberOrder, OrganizationRole};

    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = fixture.database();
    let org = OrganizationModule::new(db.clone());
    let directory = UserDirectory::new(db.clone());
    let local = coral_workspace::local_organization_owner();
    let local_id = local.user_id().clone();
    org.provision_login(&change(local.clone(), 10, '1'))
        .await
        .unwrap();

    let alberto_id = UserId::parse("10000000-0000-0000-0000-000000000001").unwrap();
    let saul_id = UserId::parse("10000000-0000-0000-0000-000000000002").unwrap();
    let unnamed_id = UserId::parse("10000000-0000-0000-0000-000000000003").unwrap();
    for (digit, id, name, email) in [
        (
            '2',
            &alberto_id,
            Some("Alberto Morabito"),
            Some("alberto@example.test"),
        ),
        (
            '3',
            &saul_id,
            Some("Saúl Hernandez"),
            Some("saul@example.test"),
        ),
        ('4', &unnamed_id, None, Some("anna@example.test")),
    ] {
        let user = AuthenticatedUser::organization_member(id.clone(), OrganizationRole::Member);
        org.provision_login(&change(user, 20, digit)).await.unwrap();
        let mut tx = db.begin().await.unwrap();
        OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
            .await
            .unwrap();
        OrganizationModule::refresh_profile_in_transaction(
            &mut tx,
            id,
            coral_workspace::VerifiedUserProfile::new(name, email, Some(true), None),
            UnixNanos::new(100),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }

    for (order, query, expected) in [
        (
            MemberOrder::NameAsc,
            None,
            vec![
                alberto_id.clone(),
                local_id.clone(),
                saul_id.clone(),
                unnamed_id.clone(),
            ],
        ),
        (
            MemberOrder::NameDesc,
            None,
            vec![
                saul_id.clone(),
                local_id.clone(),
                alberto_id.clone(),
                unnamed_id.clone(),
            ],
        ),
        (
            MemberOrder::EmailAsc,
            None,
            vec![
                alberto_id.clone(),
                unnamed_id.clone(),
                saul_id.clone(),
                local_id.clone(),
            ],
        ),
        (
            MemberOrder::EmailDesc,
            None,
            vec![saul_id, unnamed_id, alberto_id, local_id.clone()],
        ),
        (MemberOrder::NameAsc, Some("local user"), vec![local_id]),
    ] {
        assert_eq!(
            walk_org_members(
                &directory,
                &local,
                InviteMode::None,
                order,
                None,
                None,
                query
            )
            .await,
            expected,
            "order={order:?} query={query:?}"
        );
    }
}

async fn seed_directory_only_members(
    db: &coral_db::Database,
    directory: &UserDirectory,
    owner: &AuthenticatedUser,
) -> Vec<UserId> {
    use crate::DirectoryIdentifierKind as DirKind;

    let mut ids = Vec::new();
    for (i, (email, kind, val)) in [
        (
            "dir-a@example.test",
            DirKind::UserName,
            "dir-a@example.test",
        ),
        ("dir-b@example.test", DirKind::ExternalId, "ext-dir-b"),
        (
            "dir-c@example.test",
            DirKind::UserName,
            "dir-c@example.test",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let idx = i64::try_from(i).unwrap();
        let member = directory
            .create_from_email(
                &change(owner.clone(), 10 + idx, '1'),
                &RequestId::generate(),
                email,
                EmailAdmission::On,
            )
            .await
            .unwrap()
            .membership
            .user_id()
            .clone();
        let mut tx = db.begin().await.unwrap();
        UserDirectory::set_directory_identifier_in_transaction(
            &mut tx,
            &member,
            kind,
            val,
            UnixNanos::new(30 + idx),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        ids.push(member);
    }
    ids
}

// Catches: `list_organization_memberships` or `list_organization_memberships_query`
// counting Directory identifiers as Identity Provider sign-in identifiers
// (`has_user_identifier`), or letting SQL state filtering disagree with cursor
// classification.
#[tokio::test]
async fn directory_identifier_only_members_report_has_user_identifier_false_across_list_and_query()
{
    use crate::DirectoryIdentifierKind as DirKind;
    use coral_workspace::{InviteMode, MemberOrder, OrganizationMemberState};

    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = fixture.database();
    let (directory, owner, owner_id) = bootstrap_owner(&fixture).await;
    let hash = NewPassword::parse("correct horse battery")
        .unwrap()
        .hash()
        .await
        .unwrap();
    set_password(&fixture, &owner_id, &hash, 5).await;

    let dir_only_ids = seed_directory_only_members(&db, &directory, &owner).await;
    let dir_with_pw = create_credentialed_member(
        &fixture,
        &directory,
        &owner,
        "dir-pw@example.test",
        &hash,
        20,
    )
    .await;
    let mut tx = db.begin().await.unwrap();
    UserDirectory::set_directory_identifier_in_transaction(
        &mut tx,
        &dir_with_pw,
        DirKind::ExternalId,
        "ext-dir-pw",
        UnixNanos::new(35),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let listed = directory
        .list_organization_memberships(&owner, &coral_test_support::page_request(None, 20))
        .await
        .unwrap()
        .items;
    for (target, expected_cred) in dir_only_ids
        .iter()
        .map(|id| (id, false))
        .chain(std::iter::once((&dir_with_pw, true)))
    {
        let entry = listed
            .iter()
            .find(|item| item.membership.user_id() == target)
            .unwrap();
        assert_eq!(
            (entry.has_sign_in_credential, entry.has_user_identifier),
            (expected_cred, false)
        );
    }

    let mut all_four = dir_only_ids.clone();
    all_four.push(dir_with_pw.clone());
    // `walk_state_filter` uses page size 2; 3+ matching members force `next_after`
    // cursor continuation across multiple pages in both `EmailAsc` and `StateAsc`.
    for order in [MemberOrder::EmailAsc, MemberOrder::StateAsc] {
        for (mode, can_resend, state, expected) in [
            (
                InviteMode::IdentityProvider,
                false,
                OrganizationMemberState::NotJoined,
                all_four.as_slice(),
            ),
            (
                InviteMode::IdentityProvider,
                true,
                OrganizationMemberState::Invited,
                all_four.as_slice(),
            ),
            (
                InviteMode::None,
                false,
                OrganizationMemberState::NotJoined,
                all_four.as_slice(),
            ),
            (
                InviteMode::CredentialLink,
                false,
                OrganizationMemberState::Invited,
                dir_only_ids.as_slice(),
            ),
        ] {
            let mut actual =
                walk_state_filter(&directory, &owner, mode, can_resend, order, state).await;
            let mut want = expected.to_vec();
            if order == MemberOrder::StateAsc {
                actual.sort();
                want.sort();
            }
            assert_eq!(
                actual, want,
                "{order:?} {mode:?} resend={can_resend} {state:?}"
            );
        }
    }
}

// Catches: `list_visible_directory_memberships_in_transaction` broken filters,
// ordering, removed/non-Directory leaks, or `u64::MAX` limit failures;
// `directory_user_metadata_among_in_transaction` issuing N+1 queries; or
// ADR 0047 legacy `users.subject` fallback/linking regressions.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "covers auth-owned Directory listing, metadata batch proof, and ADR 0047 sign-in identifier helpers"
)]
async fn directory_listing_metadata_batch_and_active_sign_in_primitives() {
    use crate::{DirectoryIdentifierKind, DirectoryUserFilter};
    use coral_workspace::DirectoryUserProfile;

    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = fixture.database();
    let (_directory, owner, _owner_id) = bootstrap_owner(&fixture).await;
    let trace_id = coral_test_support::trace('f');

    let seed_dir = |user_name: &str, ext: Option<&str>, email: &str, active: bool, at: i64| {
        let db = db.clone();
        let user_name = user_name.to_owned();
        let ext = ext.map(str::to_owned);
        let email = email.to_owned();
        let trace_id = trace_id.clone();
        async move {
            let mut tx = db.begin().await.unwrap();
            OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
                .await
                .unwrap();
            let id = UserDirectory::create_preprovisioned_user_in_transaction(
                &mut tx,
                Some("Dir User"),
                UnixNanos::new(at),
            )
            .await
            .unwrap();
            OrganizationModule::create_or_readd_directory_member_in_transaction(
                &mut tx,
                &id,
                active,
                UnixNanos::new(at),
                &trace_id,
            )
            .await
            .unwrap();
            let profile =
                DirectoryUserProfile::parse(Some("Dir User"), None, None, Some(&email)).unwrap();
            OrganizationModule::write_directory_profile_in_transaction(&mut tx, &id, &profile)
                .await
                .unwrap();
            UserDirectory::set_directory_identifier_in_transaction(
                &mut tx,
                &id,
                DirectoryIdentifierKind::UserName,
                &user_name,
                UnixNanos::new(at),
            )
            .await
            .unwrap();
            if let Some(ext) = ext.as_deref() {
                UserDirectory::set_directory_identifier_in_transaction(
                    &mut tx,
                    &id,
                    DirectoryIdentifierKind::ExternalId,
                    ext,
                    UnixNanos::new(at),
                )
                .await
                .unwrap();
            }
            tx.commit().await.unwrap();
            id
        }
    };

    let saul = seed_dir(
        "Saúl@Example.test",
        Some("Ext-1"),
        "Saul@Example.test",
        true,
        10,
    )
    .await;
    let inactive = seed_dir(
        "bob@example.test",
        Some("ext-1"),
        "bob@example.test",
        false,
        11,
    )
    .await;
    let removed = seed_dir(
        "gone@example.test",
        Some("ext-gone"),
        "gone@example.test",
        true,
        12,
    )
    .await;
    remove_organization_member(
        db.clone(),
        &change(owner.clone(), 13, '1'),
        &removed,
        &IfMatch::any(),
    )
    .await;
    let _non_dir = provision_oidc(db.clone(), "https://issuer.test", "plain-sub", 14).await;

    let mut snap = db.begin_read_snapshot().await.unwrap();
    let (total, all) = UserDirectory::list_visible_directory_memberships_in_transaction(
        &mut snap,
        &DirectoryUserFilter::default(),
        0,
        u64::MAX,
    )
    .await
    .unwrap();
    assert_eq!(total, 2);
    let mut expected_order = vec![saul.clone(), inactive.clone()];
    expected_order.sort_by(|a, b| a.as_str().cmp(b.as_str()));
    assert_eq!(
        all.iter().map(|m| m.user_id().clone()).collect::<Vec<_>>(),
        expected_order
    );

    // Combined eq filters: Unicode user_name, trimmed email, byte-exact external_id, active.
    let (matched_total, matched) =
        UserDirectory::list_visible_directory_memberships_in_transaction(
            &mut snap,
            &DirectoryUserFilter {
                user_name: Some("SAÚL@example.test".into()),
                email: Some("  saul@example.test ".into()),
                external_id: Some("Ext-1".into()),
                user_id: Some(saul.as_str().into()),
                active: Some(true),
            },
            0,
            10,
        )
        .await
        .unwrap();
    assert_eq!(matched_total, 1);
    assert_eq!(matched.first().unwrap().user_id(), &saul);

    // Non-UUID user_id, wrong-case external_id, and blank email all return 0.
    for empty_filter in [
        DirectoryUserFilter {
            user_id: Some("not-a-uuid".into()),
            ..DirectoryUserFilter::default()
        },
        DirectoryUserFilter {
            external_id: Some("EXT-1".into()),
            ..DirectoryUserFilter::default()
        },
        DirectoryUserFilter {
            email: Some("   ".into()),
            ..DirectoryUserFilter::default()
        },
    ] {
        let (count, rows) = UserDirectory::list_visible_directory_memberships_in_transaction(
            &mut snap,
            &empty_filter,
            0,
            10,
        )
        .await
        .unwrap();
        assert_eq!((count, rows.len()), (0, 0), "{empty_filter:?}");
    }
    snap.commit().await.unwrap();

    // Constant SQL statement count proof for `directory_user_metadata_among_in_transaction`.
    let mut batch_ids = vec![saul.clone(), inactive.clone()];
    for idx in 0..6_i64 {
        batch_ids.push(
            seed_dir(
                &format!("batch-{idx}@example.test"),
                Some(&format!("b-{idx}")),
                &format!("batch-{idx}@example.test"),
                true,
                30 + idx,
            )
            .await,
        );
    }
    let measure = |ids: &[UserId]| {
        let db = db.clone();
        let fixture = &fixture;
        let ids = ids.to_vec();
        async move {
            let refs: Vec<&UserId> = ids.iter().collect();
            let mut snap = db.begin_read_snapshot().await.unwrap();
            let before = fixture.statements_sent();
            let meta =
                UserDirectory::directory_user_metadata_among_in_transaction(&mut snap, &refs)
                    .await
                    .unwrap();
            let delta = fixture.statements_sent() - before;
            snap.commit().await.unwrap();
            (delta, meta)
        }
    };
    let (small_stmts, small_meta) = measure(&[saul.clone(), inactive.clone()]).await;
    let (large_stmts, large_meta) = measure(&batch_ids).await;
    assert_eq!(small_stmts, large_stmts);
    assert_eq!(
        small_meta
            .get(&saul)
            .and_then(|meta| meta.user_name.as_deref()),
        Some("Saúl@Example.test")
    );
    assert_eq!(large_meta.len(), batch_ids.len());

    // ADR 0047: `active_sign_in_identifier_in_transaction`, `oidc_issuer_in_transaction`,
    // and `ensure_legacy_subject_linked_in_transaction`.
    let legacy_a = insert_user_as_the_release_before(&fixture, "legacy-a").await;
    let legacy_b = insert_user_as_the_release_before(&fixture, "legacy-b").await;
    {
        let mut tx = db.begin().await.unwrap();
        assert_eq!(
            UserDirectory::oidc_issuer_in_transaction(&mut tx, &legacy_a)
                .await
                .unwrap()
                .as_deref(),
            Some("https://issuer.test")
        );
        assert_eq!(
            UserDirectory::active_sign_in_identifier_in_transaction(
                &mut tx,
                &legacy_a,
                UserIdentifierKind::Subject,
            )
            .await
            .unwrap()
            .as_deref(),
            Some("legacy-a")
        );
        assert_eq!(
            UserDirectory::active_sign_in_identifier_in_transaction(
                &mut tx,
                &legacy_a,
                UserIdentifierKind::DirectoryUserName,
            )
            .await
            .unwrap(),
            None
        );
        assert!(
            UserDirectory::ensure_legacy_subject_linked_in_transaction(
                &mut tx,
                &legacy_a,
                UnixNanos::new(42),
            )
            .await
            .unwrap()
        );
        assert!(
            !UserDirectory::ensure_legacy_subject_linked_in_transaction(
                &mut tx,
                &legacy_a,
                UnixNanos::new(43),
            )
            .await
            .unwrap()
        );

        // Linking a `name_id` onto `legacy_b` suppresses legacy `users.subject` fallback.
        crate::user_identifiers::link(
            &mut tx,
            UserIdentifier::new(UserIdentifierKind::NameId, "name-b"),
            &legacy_b,
            UnixNanos::new(44),
        )
        .await
        .unwrap();
        assert_eq!(
            UserDirectory::active_sign_in_identifier_in_transaction(
                &mut tx,
                &legacy_b,
                UserIdentifierKind::Subject,
            )
            .await
            .unwrap(),
            None
        );
        assert_eq!(
            UserDirectory::active_sign_in_identifier_in_transaction(
                &mut tx,
                &legacy_b,
                UserIdentifierKind::NameId,
            )
            .await
            .unwrap()
            .as_deref(),
            Some("name-b")
        );
        tx.commit().await.unwrap();
    }
}

async fn link_directory_id(
    db: &coral_db::Database,
    user: &UserId,
    kind: crate::DirectoryIdentifierKind,
    val: &str,
    at: i64,
) {
    let mut tx = db.begin().await.unwrap();
    let t = UnixNanos::new(at);
    UserDirectory::set_directory_identifier_in_transaction(&mut tx, user, kind, val, t)
        .await
        .unwrap();
    tx.commit().await.unwrap();
}

// Catches: `UserDirectory` failing to hydrate `is_directory_managed` or
// `is_last_enabled_owner` across list/query/inspect/mutations, allowing
// `EmailChanges::Off` / `ProfileNameChanges::Off`, ignoring `signs_in` in
// `capabilities`, or misclassifying Built-in Sign-in state under `InviteMode::None`.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies capability hydration, policy refusals, and Built-in InviteMode::None state filtering"
)]
async fn organization_member_capability_hydration_and_built_in_none_state_filter() {
    use crate::{DirectoryIdentifierKind as DirKind, OrganizationMemberCapabilityContext as Ctx};
    use coral_workspace::{
        DirectoryProvisioning as Prov, EmailChanges, InviteMode, MemberOrder,
        OrganizationMemberState as State, OrganizationMembershipQuery as Query, ProfileNameChanges,
    };

    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = fixture.database();
    let (base_dir, owner, owner_id) = bootstrap_owner(&fixture).await;
    let cfg = base_dir
        .clone()
        .with_directory_provisioning(Prov::Configured);
    let pw = NewPassword::parse("correct horse battery")
        .unwrap()
        .hash()
        .await
        .unwrap();
    let local = create_credentialed_member(&fixture, &cfg, &owner, "l@x.test", &pw, 10).await;
    let dir_on = seed_directory_only_members(&db, &cfg, &owner)
        .await
        .into_iter()
        .next()
        .unwrap();
    let dir_off = create_credentialed_member(&fixture, &cfg, &owner, "ds@x.test", &pw, 12).await;
    link_directory_id(&db, &dir_off, DirKind::UserName, "ds@x.test", 20).await;
    coral_test_support::set_upstream_disabled(&db, &dir_off, true).await;

    let mut q = Query {
        page: coral_workspace::ListQuery {
            order: MemberOrder::StateAsc,
            after: None,
            size: coral_db::PageSize::new(20).unwrap(),
            query: None,
        },
        active_directory_emails: HashSet::new(),
        can_resend_invitation: false,
        role: None,
        state: None,
    };
    let page = cfg
        .list_organization_memberships_query(&owner, InviteMode::None, true, &q)
        .await
        .unwrap();
    let by_id = |id: &UserId| {
        page.items
            .iter()
            .find(|i| i.membership.user_id() == id)
            .unwrap()
    };
    let ctx = |signs_in, built_in_sign_in| Ctx {
        signs_in,
        built_in_sign_in,
    };
    let bi = ctx(true, true);
    let caps = |m: &ListedOrganizationMember, c: Ctx| {
        let f = m.capabilities(c);
        [
            f.can_change_password,
            f.can_change_profile_name,
            f.can_make_credential_link,
            f.can_change_email,
            f.can_remove,
        ]
    };
    assert_eq!(caps(by_id(&owner_id), bi), [true, true, false, true, false]);
    assert_eq!(caps(by_id(&local), bi), [true, true, true, true, true]);
    assert_eq!(
        caps(by_id(&local), ctx(true, false)),
        [false, false, true, false, true]
    );
    assert_eq!(
        caps(by_id(&local), ctx(false, true)),
        [false, false, false, false, true]
    );
    assert_eq!(caps(by_id(&dir_on), bi), [true, false, true, false, false]);
    assert_eq!(caps(by_id(&dir_off), bi), [true, false, false, false, true]);

    let dir_actor =
        AuthenticatedUser::organization_member(dir_on.clone(), OrganizationRole::Member);
    assert!(
        cfg.inspect_current_organization_membership(&owner)
            .await
            .unwrap()
            .is_last_enabled_owner
    );
    assert_eq!(
        cfg.inspect_current_organization_membership(&dir_actor)
            .await
            .unwrap(),
        *by_id(&dir_on)
    );
    let c30 = change(owner.clone(), 30, '2');
    let email_off = cfg
        .change_email(
            &c30,
            &local,
            &IfMatch::any(),
            "no@x.test",
            EmailChanges::Off,
        )
        .await;
    assert!(matches!(
        email_off,
        Err(Error::Organization(Workspace::EmailChangesOff))
    ));
    let name_off = cfg
        .set_own_profile_name(&owner, "No", ProfileNameChanges::Off)
        .await;
    assert!(matches!(
        name_off,
        Err(Error::Organization(Workspace::ProfileNameChangesOff))
    ));

    let emailed = cfg
        .change_email(
            &c30,
            &owner_id,
            &IfMatch::any(),
            "o@x.test",
            EmailChanges::On,
        )
        .await
        .unwrap();
    let named = cfg
        .set_own_profile_name(&owner, "Sole Owner", ProfileNameChanges::On)
        .await
        .unwrap();
    assert!(emailed.is_last_enabled_owner && named.is_last_enabled_owner);
    assert!(!emailed.is_directory_managed && !named.is_directory_managed);
    let c31 = change(owner.clone(), 31, '3');
    let promoted = cfg
        .set_organization_membership_role(&c31, &dir_on, &IfMatch::any(), OrganizationRole::Owner)
        .await
        .unwrap();
    assert_eq!(
        (
            promoted.is_directory_managed,
            promoted.is_last_enabled_owner,
            promoted.capabilities(bi).can_remove
        ),
        (true, false, false)
    );
    assert!(
        !cfg.inspect_current_organization_membership(&owner)
            .await
            .unwrap()
            .is_last_enabled_owner
    );

    let uncfg = base_dir
        .list_organization_memberships_query(&owner, InviteMode::CredentialLink, true, &q)
        .await
        .unwrap();
    assert!(uncfg.items.iter().all(|item| !item.is_directory_managed));
    q.state = Some(State::Enabled);
    let on = cfg
        .list_organization_memberships_query(&owner, InviteMode::None, true, &q)
        .await
        .unwrap();
    assert_eq!(
        on.items
            .iter()
            .map(|m| m.membership.user_id())
            .collect::<Vec<_>>(),
        vec![&local]
    );
}
