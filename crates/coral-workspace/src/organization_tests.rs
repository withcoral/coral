use crate::tests::at_version;
use crate::{
    AuthenticatedUser, ChangeContext, IfMatch, OrganizationModule, OrganizationRole, TraceId,
    UserId,
};
use coral_db::UnixNanos;
use coral_test_support::TestDatabase;

fn context(id: &str, role: OrganizationRole) -> ChangeContext {
    ChangeContext::new(
        AuthenticatedUser::organization_member(UserId::parse(id).unwrap(), role),
        UnixNanos::new(1),
        TraceId::parse(&"a".repeat(32)).unwrap(),
    )
}

#[tokio::test]
async fn only_current_organization_owners_can_inspect_members_for_removal() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let organization = OrganizationModule::new(fixture.database());
    let owner = context("owner", OrganizationRole::Owner);
    let member = context("member", OrganizationRole::Member);
    organization.provision_login(&owner).await.unwrap();
    organization.provision_login(&member).await.unwrap();
    organization
        .list_memberships(member.actor())
        .await
        .unwrap_err();
    let (own, profile) = organization
        .inspect_current_membership(member.actor())
        .await
        .unwrap();
    assert_eq!(own.user_id(), member.actor().user_id());
    assert_eq!(&profile.user_id, member.actor().user_id());
    assert_eq!(own.role(), OrganizationRole::Member);
    let disabled = organization
        .set_enabled(&owner, member.actor().user_id(), &at_version(1), false)
        .await
        .unwrap();
    let members = organization.list_memberships(owner.actor()).await.unwrap();
    assert_eq!(members.len(), 2);
    let (membership, profile) = members
        .iter()
        .find(|(membership, _)| membership.user_id() == member.actor().user_id())
        .unwrap();
    organization
        .inspect_current_membership(member.actor())
        .await
        .unwrap_err();
    assert_eq!(membership, &disabled);
    assert_eq!(&profile.user_id, member.actor().user_id());
    organization
        .set_role(
            &owner,
            member.actor().user_id(),
            &IfMatch::version(disabled.version()),
            OrganizationRole::Owner,
        )
        .await
        .unwrap();
    organization
        .list_memberships(member.actor())
        .await
        .unwrap_err();
}

#[tokio::test]
async fn concurrent_administration_cannot_remove_the_last_enabled_owner() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let organization = OrganizationModule::new(fixture.database());
    let first = context("first", OrganizationRole::Owner);
    let second = context("second", OrganizationRole::Owner);
    organization.provision_login(&first).await.unwrap();
    assert!(matches!(
        organization
            .set_role(
                &first,
                first.actor().user_id(),
                &at_version(1),
                OrganizationRole::Member
            )
            .await,
        Err(crate::Error::LastOrganizationOwner)
    ));
    assert!(matches!(
        organization
            .set_enabled(&first, first.actor().user_id(), &at_version(1), false)
            .await,
        Err(crate::Error::LastOrganizationOwner)
    ));
    organization.provision_login(&second).await.unwrap();
    let read = at_version(1);
    let (a, b) = tokio::join!(
        organization.set_enabled(&first, first.actor().user_id(), &read, false),
        organization.set_enabled(&second, second.actor().user_id(), &read, false),
    );
    assert_ne!(a.is_ok(), b.is_ok());
    let refused = if a.is_ok() { b } else { a };
    assert!(matches!(refused, Err(crate::Error::LastOrganizationOwner)));
    let first_current = organization
        .resolve_user_authority(first.actor().user_id())
        .await;
    let second_current = organization
        .resolve_user_authority(second.actor().user_id())
        .await;
    assert_ne!(first_current.is_ok(), second_current.is_ok());
    let survivor = first_current.or(second_current).unwrap();
    let events = organization.list_lifecycle_events(&survivor).await.unwrap();
    assert_eq!(events.len(), 3, "rejected changes must not write events");
}

// Catches: an Owner who names a User with no Membership being told they
// lack permission, and a caller without Owner authority learning from the
// answer whether that User exists.
#[tokio::test]
async fn a_user_with_no_membership_is_absent_to_an_owner_and_concealed_from_a_member() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let organization = OrganizationModule::new(fixture.database());
    let owner = context("owner", OrganizationRole::Owner);
    let member = context("member", OrganizationRole::Member);
    let stranger = context("stranger", OrganizationRole::Member);
    organization.provision_login(&owner).await.unwrap();
    organization.provision_login(&member).await.unwrap();
    let unknown = stranger.actor().user_id();
    let events_before = organization
        .list_lifecycle_events(owner.actor())
        .await
        .unwrap()
        .len();

    assert!(matches!(
        organization
            .set_role(&owner, unknown, &at_version(1), OrganizationRole::Owner)
            .await,
        Err(crate::Error::OrganizationMembershipNotFound)
    ));
    assert!(matches!(
        organization
            .set_role(&member, unknown, &at_version(1), OrganizationRole::Owner)
            .await,
        Err(crate::Error::PermissionDenied(
            crate::Denial::OrganizationOwnerRequired
        ))
    ));
    let events = organization
        .list_lifecycle_events(owner.actor())
        .await
        .unwrap();
    assert_eq!(
        events.len(),
        events_before,
        "a refused change writes no event"
    );
}

#[tokio::test]
async fn disabled_user_cannot_use_retained_owner_context_or_dispatch() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let organization = OrganizationModule::new(fixture.database());
    let workspaces = crate::WorkspaceModule::new(fixture.database());
    let administrator = context("administrator", OrganizationRole::Owner);
    let owner = context("owner", OrganizationRole::Owner);
    organization.provision_login(&administrator).await.unwrap();
    let membership = organization.provision_login(&owner).await.unwrap();
    let workspace = workspaces
        .create(
            &owner,
            crate::WorkspaceDisplayName::parse("Private").unwrap(),
        )
        .await
        .unwrap();
    organization
        .set_enabled(
            &administrator,
            owner.actor().user_id(),
            &IfMatch::version(membership.version()),
            false,
        )
        .await
        .unwrap();
    workspaces
        .create(
            &owner,
            crate::WorkspaceDisplayName::parse("Denied").unwrap(),
        )
        .await
        .unwrap_err();
    workspaces.list(owner.actor()).await.unwrap_err();
    workspaces
        .check(
            owner.actor(),
            workspace.id(),
            crate::WorkspaceAction::Inspect,
        )
        .await
        .unwrap_err();
    let principal = crate::AuthenticatedPrincipal::user(owner.actor().clone());
    workspaces
        .check_run_admission(&principal, workspace.id(), UnixNanos::new(1))
        .await
        .unwrap_err();
    let database = fixture.database();
    let mut tx = database.begin().await.unwrap();
    workspaces
        .check_dispatch_in_transaction(
            &mut tx,
            &principal,
            workspace.id(),
            UnixNanos::new(1),
            coral_db::RowLock::Shared,
        )
        .await
        .unwrap_err();
}

#[tokio::test]
async fn login_preserves_coral_role_and_disablement() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let organization = OrganizationModule::new(fixture.database());
    let owner = context("owner", OrganizationRole::Owner);
    let member = context("member", OrganizationRole::Member);
    organization.provision_login(&owner).await.unwrap();
    let initial = organization.provision_login(&member).await.unwrap();
    let disabled = organization
        .set_enabled(
            &owner,
            member.actor().user_id(),
            &IfMatch::version(initial.version()),
            false,
        )
        .await
        .unwrap();
    let replay = organization
        .provision_login(&context("member", OrganizationRole::Owner))
        .await
        .unwrap();
    assert_eq!(replay, disabled);
    assert_eq!(replay.role(), OrganizationRole::Member);
    assert!(!replay.enabled());
    organization
        .resolve_user_authority(member.actor().user_id())
        .await
        .unwrap_err();
    assert_eq!(
        organization
            .list_lifecycle_events(owner.actor())
            .await
            .unwrap()
            .len(),
        3
    );
}

/// Removal must not lift a disablement: the next sign-in brings the Membership
/// back in the enabled or disabled state it had when it was removed.
#[tokio::test]
async fn rejoin_after_removal_keeps_the_recorded_disablement() {
    for enabled_when_removed in [true, false] {
        let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let organization = OrganizationModule::new(fixture.database());
        let workspaces = crate::WorkspaceModule::new(fixture.database());
        let owner = context("owner", OrganizationRole::Owner);
        let member = context("member", OrganizationRole::Member);
        let member_id = member.actor().user_id();
        organization.provision_login(&owner).await.unwrap();
        let mut current = organization.provision_login(&member).await.unwrap();
        if !enabled_when_removed {
            current = organization
                .set_enabled(
                    &owner,
                    member_id,
                    &IfMatch::version(current.version()),
                    false,
                )
                .await
                .unwrap();
        }
        let removal = crate::AccessRemovalTarget::OrganizationMember {
            user: member_id,
            if_match: &IfMatch::version(current.version()),
            transfer_to: None,
        };
        crate::tests::remove_access(&workspaces, &owner, removal)
            .await
            .unwrap();
        let listed = organization.list_memberships(owner.actor()).await.unwrap();
        assert!(
            listed
                .iter()
                .all(|(listed, _)| listed.user_id() != member_id),
            "enabled_when_removed={enabled_when_removed}: removal leaves no current Membership"
        );

        let rejoined = organization.provision_login(&member).await.unwrap();

        assert_eq!(
            rejoined.enabled(),
            enabled_when_removed,
            "enabled_when_removed={enabled_when_removed}: rejoin keeps the recorded state"
        );
        assert_eq!(rejoined.role(), OrganizationRole::Member);
        let listed = organization.list_memberships(owner.actor()).await.unwrap();
        assert!(
            listed.iter().any(|(listed, _)| listed == &rejoined),
            "enabled_when_removed={enabled_when_removed}: rejoin restores the Membership"
        );
        let authority = organization.resolve_user_authority(member_id).await;
        if enabled_when_removed {
            assert_eq!(
                authority.unwrap().organization_role(),
                Some(OrganizationRole::Member)
            );
        } else {
            assert!(
                matches!(
                    authority,
                    Err(crate::Error::PermissionDenied(
                        crate::Denial::OrganizationMembershipRequired
                    ))
                ),
                "a rejoined disabled Membership holds no authority: {authority:?}"
            );
        }
    }
}

// Catches: a role change or a disablement that passes a precondition the
// Membership no longer meets, or one in a form its etag never has, and a
// refused change that writes the Membership or an Event.
#[tokio::test]
async fn a_change_of_an_organization_membership_refuses_a_precondition_it_does_not_meet() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let organization = OrganizationModule::new(fixture.database());
    let owner = context("owner", OrganizationRole::Owner);
    let member = context("member", OrganizationRole::Member);
    organization.provision_login(&owner).await.unwrap();
    let read = organization.provision_login(&member).await.unwrap();
    let member_id = member.actor().user_id();
    // Every Membership as it stands, and every Event as its debug text.
    let kept = || async {
        let memberships: Vec<_> = organization
            .list_memberships(owner.actor())
            .await
            .unwrap()
            .into_iter()
            .map(|(membership, _profile)| membership)
            .collect();
        let events = organization
            .list_lifecycle_events(owner.actor())
            .await
            .unwrap();
        (memberships, format!("{events:?}"))
    };

    // The disablement leaves the Membership at its second version.
    let disabled = organization
        .set_enabled(&owner, member_id, &IfMatch::version(read.version()), false)
        .await
        .unwrap();
    assert_eq!(disabled.version(), read.version().next().unwrap());
    let before = kept().await;
    for (case, stale) in [
        ("the version before", IfMatch::version(read.version())),
        ("a later version", at_version(3)),
        ("a UUID", IfMatch::token(uuid::Uuid::new_v4())),
    ] {
        let enabled = organization
            .set_enabled(&owner, member_id, &stale, true)
            .await;
        assert!(
            matches!(enabled, Err(crate::Error::OrganizationAuthorityConflict)),
            "{case}: {enabled:?}"
        );
        let promoted = organization
            .set_role(&owner, member_id, &stale, OrganizationRole::Owner)
            .await;
        assert!(
            matches!(promoted, Err(crate::Error::OrganizationAuthorityConflict)),
            "{case}: {promoted:?}"
        );
        assert_eq!(kept().await, before, "{case}: a refusal changes nothing");
    }

    let current = IfMatch::version(disabled.version());
    let promoted = organization
        .set_role(&owner, member_id, &current, OrganizationRole::Owner)
        .await
        .unwrap();
    assert_eq!(promoted.role(), OrganizationRole::Owner);
    organization
        .set_enabled(
            &owner,
            member_id,
            &IfMatch::version(promoted.version()),
            true,
        )
        .await
        .unwrap();
}

/// The hold that a write about a User takes admits a current Membership,
/// enabled or disabled, and refuses a removed or a missing one.
#[tokio::test]
async fn a_hold_on_a_current_membership_admits_a_disabled_one_and_refuses_a_removed_one() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let organization = OrganizationModule::new(fixture.database());
    let owner = context("owner", OrganizationRole::Owner);
    organization.provision_login(&owner).await.unwrap();
    for id in ["enabled", "disabled", "removed"] {
        let member = context(id, OrganizationRole::Member);
        organization.provision_login(&member).await.unwrap();
    }
    let user = |id: &str| UserId::parse(id).unwrap();
    let (disabled, removed) = (user("disabled"), user("removed"));
    organization
        .set_enabled(&owner, &disabled, &at_version(1), false)
        .await
        .unwrap();
    let removal = crate::AccessRemovalTarget::OrganizationMember {
        user: &removed,
        if_match: &at_version(1),
        transfer_to: None,
    };
    let workspaces = crate::WorkspaceModule::new(fixture.database());
    crate::tests::remove_access(&workspaces, &owner, removal)
        .await
        .unwrap();

    let refused = Err(crate::Denial::NoOrganizationMembership);
    let cases = [
        ("enabled", Ok(())),
        ("disabled", Ok(())),
        ("removed", refused),
        ("missing", refused),
    ];
    for (id, expected) in cases {
        let database = fixture.database();
        let mut tx = database.begin().await.unwrap();
        let held = OrganizationModule::hold_current_membership_in_transaction(&mut tx, &user(id))
            .await
            .map_err(|error| match error {
                crate::Error::PermissionDenied(denial) => denial,
                other => panic!("{id}: {other:?}"),
            });
        assert_eq!(held, expected, "{id}");
    }
}
