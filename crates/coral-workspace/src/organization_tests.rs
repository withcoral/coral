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
    let (first_after_denial, _) = organization
        .inspect_current_membership(first.actor())
        .await
        .unwrap();
    assert_eq!(first_after_denial.version().get(), 1);
    assert!(!first_after_denial.manually_disabled());
    assert!(first_after_denial.enabled());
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
    let (promoted, promoted_profile) = organization
        .set_role(&owner, member_id, &current, OrganizationRole::Owner)
        .await
        .unwrap();
    assert_eq!(promoted.role(), OrganizationRole::Owner);
    assert_eq!(&promoted_profile.user_id, member_id);
    organization
        .set_enabled(
            &owner,
            member_id,
            &IfMatch::version(promoted.version()),
            true,
        )
        .await
        .unwrap();
    // Self-demotion with another enabled Owner returns the updated Membership and profile.
    let (demoted_self, self_profile) = organization
        .set_role(
            &owner,
            owner.actor().user_id(),
            &at_version(1),
            OrganizationRole::Member,
        )
        .await
        .unwrap();
    assert_eq!(demoted_self.role(), OrganizationRole::Member);
    assert_eq!(&self_profile.user_id, owner.actor().user_id());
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

async fn set_upstream(
    database: &coral_db::Database,
    user_id: &UserId,
    disabled: bool,
    at: i64,
) -> crate::UpstreamSyncState {
    let trace_id = TraceId::parse(&"b".repeat(32)).unwrap();
    let mut tx = database.begin().await.unwrap();
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    let updated = OrganizationModule::set_upstream_disabled_in_transaction(
        &mut tx,
        user_id,
        disabled,
        UnixNanos::new(at),
        &trace_id,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    updated
}

async fn designate_owner(
    database: &coral_db::Database,
    user_id: &UserId,
    at: i64,
) -> (crate::OrganizationMembership, crate::OwnerDesignationChange) {
    let trace_id = TraceId::parse(&"c".repeat(32)).unwrap();
    let mut tx = database.begin().await.unwrap();
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    let designated = OrganizationModule::designate_owner_in_transaction(
        &mut tx,
        user_id,
        UnixNanos::new(at),
        &trace_id,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    designated
}

#[expect(
    clippy::too_many_lines,
    reason = "one sequential journey exercises all four enabled/disabled state combinations"
)]
// Catches: upstream reactivation clearing a manual Owner disablement, manual
// enablement lifting an upstream suspension, or any read/dispatch/invoker path
// treating `upstream_disabled` as still enabled.
#[tokio::test]
async fn upstream_suspension_and_manual_disablement_compose_across_all_four_states() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let organization = OrganizationModule::new(database.clone());
    let workspaces = crate::WorkspaceModule::new(database.clone());
    let owner = context("owner", OrganizationRole::Owner);
    let member = context("member", OrganizationRole::Member);
    let member_id = member.actor().user_id();

    let mut snap = database.begin_read_snapshot().await.unwrap();
    let users_before = crate::usage_repository::workspace_totals(&mut snap)
        .await
        .unwrap()
        .users;
    snap.commit().await.unwrap();

    organization.provision_login(&owner).await.unwrap();
    let initial = organization.provision_login(&member).await.unwrap();
    let workspace = workspaces
        .create(
            &owner,
            crate::WorkspaceDisplayName::parse("Shared").unwrap(),
        )
        .await
        .unwrap();
    workspaces
        .set_membership(
            &owner,
            workspace.id(),
            member.actor(),
            crate::WorkspaceRole::Member,
        )
        .await
        .unwrap();

    let assert_state =
        |expected_manual: bool, expected_upstream: bool, expected_effective: bool| {
            let database = database.clone();
            let organization = organization.clone();
            let workspaces = workspaces.clone();
            let owner = owner.clone();
            let member = member.clone();
            let workspace_id = workspace.id().clone();
            async move {
                let member_id = member.actor().user_id();
                let listed = organization.list_memberships(owner.actor()).await.unwrap();
                let (current, _) = listed
                    .iter()
                    .find(|(m, _)| m.user_id() == member_id)
                    .unwrap();
                assert_eq!(current.manually_disabled(), expected_manual);
                assert_eq!(current.upstream_disabled(), expected_upstream);
                assert_eq!(current.enabled(), expected_effective);

                let principal = crate::AuthenticatedPrincipal::user(member.actor().clone());
                let authority = organization.resolve_user_authority(member_id).await;
                let run_admission = workspaces
                    .check_run_admission(&principal, &workspace_id, UnixNanos::new(10))
                    .await;
                let mut tx = database.begin().await.unwrap();
                let dispatch = workspaces
                    .check_dispatch_in_transaction(
                        &mut tx,
                        &principal,
                        &workspace_id,
                        UnixNanos::new(10),
                        coral_db::RowLock::Shared,
                    )
                    .await;
                let invoker = workspaces
                    .check_invoking_principal_in_snapshot(
                        &mut tx,
                        &workspace_id,
                        principal.principal(),
                        UnixNanos::new(10),
                    )
                    .await;
                let totals = crate::usage_repository::workspace_totals(&mut tx)
                    .await
                    .unwrap();
                tx.commit().await.unwrap();

                if expected_effective {
                    authority.unwrap();
                    run_admission.unwrap();
                    dispatch.unwrap();
                    invoker.unwrap();
                    assert_eq!(totals.users - users_before, 2);
                } else {
                    assert!(matches!(
                        authority,
                        Err(crate::Error::PermissionDenied(
                            crate::Denial::OrganizationMembershipRequired
                        ))
                    ));
                    assert!(matches!(
                        run_admission,
                        Err(crate::Error::WorkspaceNotFound)
                    ));
                    assert!(matches!(dispatch, Err(crate::Error::WorkspaceNotFound)));
                    assert!(matches!(invoker, Err(crate::Error::WorkspaceNotFound)));
                    assert_eq!(totals.users - users_before, 1);
                }
                current.clone()
            }
        };

    // 1. Enabled (!manual && !upstream)
    assert!(!initial.manually_disabled());
    assert!(!initial.upstream_disabled());
    let state = assert_state(false, false, true).await;

    // 2. Upstream disabled (!manual && upstream)
    let suspended = set_upstream(&database, member_id, true, 2).await;
    assert!(suspended.changed);
    assert!(!suspended.enabled);
    assert_eq!(suspended.version, state.version().next().unwrap());
    let repeat = set_upstream(&database, member_id, true, 3).await;
    assert!(!repeat.changed, "idempotent upstream sync writes no change");
    let state = assert_state(false, true, false).await;

    // Repeated login never lifts upstream suspension.
    let after_login = organization.provision_login(&member).await.unwrap();
    assert_eq!(after_login, state);

    // 3. Both (manual && upstream): an Owner can still manually disable an upstream-suspended Member.
    let both = organization
        .set_enabled(&owner, member_id, &IfMatch::version(state.version()), false)
        .await
        .unwrap();
    assert_eq!(both.version(), state.version().next().unwrap());
    let state = assert_state(true, true, false).await;

    // 4. Manual disabled only (manual && !upstream): upstream reactivation preserves manual disablement.
    let reactivated_upstream = set_upstream(&database, member_id, false, 4).await;
    assert!(reactivated_upstream.changed);
    assert!(!reactivated_upstream.enabled);
    assert_eq!(
        reactivated_upstream.version,
        state.version().next().unwrap()
    );
    assert_state(true, false, false).await;

    // Re-suspend upstream -> back to `both`, then manually enable in Reef -> `upstream disabled` only.
    let both_again = set_upstream(&database, member_id, true, 5).await;
    let manual_cleared = organization
        .set_enabled(
            &owner,
            member_id,
            &IfMatch::version(both_again.version),
            true,
        )
        .await
        .unwrap();
    assert!(!manual_cleared.manually_disabled());
    assert!(manual_cleared.upstream_disabled());
    assert_state(false, true, false).await;

    // Finally reactivate upstream -> back to `enabled`.
    let restored = set_upstream(&database, member_id, false, 6).await;
    assert!(restored.changed);
    assert!(restored.enabled);
    let state = assert_state(false, false, true).await;

    // 5. Reef removal + upstream sync interaction:
    // Suspend upstream, remove in Reef, reactivate upstream while removed -> rejoin is enabled.
    let before_remove = set_upstream(&database, member_id, true, 7).await;
    crate::tests::remove_access(
        &workspaces,
        &owner,
        crate::AccessRemovalTarget::OrganizationMember {
            user: member_id,
            if_match: &IfMatch::version(before_remove.version),
            transfer_to: None,
        },
    )
    .await
    .unwrap();
    let while_removed = set_upstream(&database, member_id, false, 8).await;
    assert!(while_removed.changed);
    assert!(!while_removed.enabled, "still removed in Reef");
    let rejoined = organization.provision_login(&member).await.unwrap();
    assert!(
        rejoined.enabled(),
        "upstream reactivation while removed clears stale upstream_disabled on rejoin"
    );
    assert_eq!(
        rejoined.version(),
        state
            .version()
            .next()
            .unwrap()
            .next()
            .unwrap()
            .next()
            .unwrap()
            .next()
            .unwrap()
    );
}

// Catches: upstream suspension refusing the last enabled Owner, an upstream-
// suspended second Owner letting the remaining Owner disable themselves, or
// Owner designation clearing a manual Owner disablement.
#[tokio::test]
async fn upstream_can_suspend_the_last_owner_and_designate_a_replacement_without_clearing_manual_disablement()
 {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let organization = OrganizationModule::new(database.clone());
    let first = context("first-owner", OrganizationRole::Owner);
    let second = context("second-owner", OrganizationRole::Owner);
    let member = context("member", OrganizationRole::Member);
    let manually_disabled = context("manually-disabled", OrganizationRole::Member);

    organization.provision_login(&first).await.unwrap();
    organization.provision_login(&second).await.unwrap();
    organization.provision_login(&member).await.unwrap();
    let md_initial = organization
        .provision_login(&manually_disabled)
        .await
        .unwrap();
    organization
        .set_enabled(
            &first,
            manually_disabled.actor().user_id(),
            &IfMatch::version(md_initial.version()),
            false,
        )
        .await
        .unwrap();

    // Suspend `second` upstream; `first` is now the last effectively enabled Owner.
    set_upstream(&database, second.actor().user_id(), true, 2).await;

    let events_before_denials = organization
        .list_lifecycle_events(first.actor())
        .await
        .unwrap()
        .len();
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
    let (first_after_denial, _) = organization
        .inspect_current_membership(first.actor())
        .await
        .unwrap();
    assert_eq!(first_after_denial.version().get(), 1);
    assert_eq!(first_after_denial.role(), OrganizationRole::Owner);
    assert!(!first_after_denial.manually_disabled());
    assert!(first_after_denial.enabled());
    assert_eq!(
        organization
            .list_lifecycle_events(first.actor())
            .await
            .unwrap()
            .len(),
        events_before_denials,
        "refusing demotion or disablement of the last enabled Owner writes no event"
    );

    // Upstream suspension of `first` (the last enabled Owner) succeeds.
    let suspended_last = set_upstream(&database, first.actor().user_id(), true, 3).await;
    assert!(suspended_last.changed);
    assert!(!suspended_last.enabled);
    assert!(matches!(
        organization
            .resolve_user_authority(first.actor().user_id())
            .await,
        Err(crate::Error::PermissionDenied(
            crate::Denial::OrganizationMembershipRequired
        ))
    ));

    // Designating a manually disabled Member promotes them to Owner and clears
    // `upstream_disabled`, while preserving `manually_disabled`.
    let (designated_md, md_change) =
        designate_owner(&database, manually_disabled.actor().user_id(), 4).await;
    assert_eq!(md_change, crate::OwnerDesignationChange::Updated);
    assert_eq!(designated_md.role(), OrganizationRole::Owner);
    assert!(designated_md.manually_disabled());
    assert!(!designated_md.upstream_disabled());
    assert!(!designated_md.enabled());

    // Designating `member` promotes them to an enabled Owner and restores administration.
    let (recovered, change) = designate_owner(&database, member.actor().user_id(), 5).await;
    assert_eq!(change, crate::OwnerDesignationChange::Updated);
    assert_eq!(recovered.role(), OrganizationRole::Owner);
    assert!(recovered.enabled());

    // Repeating designation is idempotent.
    let (repeat, repeat_change) = designate_owner(&database, member.actor().user_id(), 6).await;
    assert_eq!(repeat_change, crate::OwnerDesignationChange::Unchanged);
    assert_eq!(repeat, recovered);

    let recovered_actor = AuthenticatedUser::organization_member(
        member.actor().user_id().clone(),
        OrganizationRole::Owner,
    );
    organization.check_owner(&recovered_actor).await.unwrap();
}

#[expect(
    clippy::too_many_lines,
    reason = "one removal journey covers both ordinary and sole-Owner unjoined invitations"
)]
// Catches: removing an unjoined invitation failing when no Organization Owner
// is enabled, or orphaning a Workspace whose sole designated Owner is that
// unjoined User.
#[tokio::test]
async fn unjoined_invitation_removal_succeeds_without_an_enabled_owner_and_protects_sole_workspace_owners()
 {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let organization = OrganizationModule::new(database.clone());
    let workspaces = crate::WorkspaceModule::new(database.clone());
    let owner = context("owner", OrganizationRole::Owner);
    let invited = context("invited", OrganizationRole::Member);
    let sole_invited = context("sole-invited", OrganizationRole::Member);
    let trace_id = TraceId::parse(&"d".repeat(32)).unwrap();

    organization.provision_login(&owner).await.unwrap();
    organization.provision_login(&invited).await.unwrap();
    organization.provision_login(&sole_invited).await.unwrap();

    let shared_ws = workspaces
        .create(
            &owner,
            crate::WorkspaceDisplayName::parse("Shared").unwrap(),
        )
        .await
        .unwrap();
    workspaces
        .set_membership(
            &owner,
            shared_ws.id(),
            invited.actor(),
            crate::WorkspaceRole::Member,
        )
        .await
        .unwrap();

    let sole_ws = workspaces
        .create(
            &sole_invited,
            crate::WorkspaceDisplayName::parse("Sole").unwrap(),
        )
        .await
        .unwrap();

    let mut tx = database.begin().await.unwrap();
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    OrganizationModule::refresh_profile_in_transaction(
        &mut tx,
        invited.actor().user_id(),
        crate::VerifiedUserProfile::new(Some("Invited"), Some(" Invited@Example.com "), None, None),
        UnixNanos::new(2),
    )
    .await
    .unwrap();
    let matches =
        OrganizationModule::current_members_by_email_in_transaction(&mut tx, "invited@example.com")
            .await
            .unwrap();
    assert_eq!(matches, vec![(invited.actor().user_id().clone(), None)]);
    tx.commit().await.unwrap();

    // Suspend the only Organization Owner upstream so zero Owners remain enabled.
    set_upstream(&database, owner.actor().user_id(), true, 2).await;

    let lifecycle_ctx =
        OrganizationModule::upstream_lifecycle_context(UnixNanos::new(3), trace_id.clone());

    // Sole Workspace Owner invitation cannot be removed without orphaning `sole_ws`.
    let sole_attempt = crate::tests::remove_access(
        &workspaces,
        &lifecycle_ctx,
        crate::AccessRemovalTarget::UnjoinedInvitation {
            user: sole_invited.actor().user_id(),
        },
    )
    .await;
    assert!(matches!(
        sole_attempt,
        Err(crate::Error::OwnerTransferRequired)
    ));
    organization
        .resolve_user_authority(sole_invited.actor().user_id())
        .await
        .unwrap();

    // Ordinary unjoined invitation is removed even with zero enabled Organization Owners.
    crate::tests::remove_access(
        &workspaces,
        &lifecycle_ctx,
        crate::AccessRemovalTarget::UnjoinedInvitation {
            user: invited.actor().user_id(),
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        organization
            .resolve_user_authority(invited.actor().user_id())
            .await,
        Err(crate::Error::PermissionDenied(
            crate::Denial::NoOrganizationMembership
        ))
    ));
    let mut tx = database.begin_read_snapshot().await.unwrap();
    assert!(
        OrganizationModule::current_members_by_email_in_transaction(&mut tx, "invited@example.com")
            .await
            .unwrap()
            .is_empty(),
        "removed invitation must no longer match by email"
    );
    tx.commit().await.unwrap();

    set_upstream(&database, owner.actor().user_id(), false, 4).await;

    let shared_members = workspaces
        .list_memberships(owner.actor(), shared_ws.id())
        .await
        .unwrap();
    assert!(
        shared_members
            .iter()
            .all(|m| m.user_id() != invited.actor().user_id())
    );
    let sole_owners = workspaces
        .list_owners(sole_invited.actor(), sole_ws.id())
        .await
        .unwrap();
    assert_eq!(sole_owners.len(), 1);
}

#[tokio::test]
async fn hold_owner_target_enforces_authority_without_writing() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = fixture.database();
    let org = OrganizationModule::new(db.clone());
    let workspaces = crate::WorkspaceModule::new(db.clone());
    let (owner, member, disabled_owner, removed) = (
        context("owner", OrganizationRole::Owner),
        context("member", OrganizationRole::Member),
        context("disabled-owner", OrganizationRole::Owner),
        context("removed", OrganizationRole::Member),
    );
    for ctx in [&owner, &member, &disabled_owner, &removed] {
        org.provision_login(ctx).await.unwrap();
    }
    org.set_enabled(
        &owner,
        disabled_owner.actor().user_id(),
        &IfMatch::any(),
        false,
    )
    .await
    .unwrap();
    crate::tests::remove_access(
        &workspaces,
        &owner,
        crate::AccessRemovalTarget::OrganizationMember {
            user: removed.actor().user_id(),
            if_match: &IfMatch::any(),
            transfer_to: None,
        },
    )
    .await
    .unwrap();
    let stranger = UserId::parse("stranger").unwrap();
    let stranger_actor = AuthenticatedUser::without_organization_membership(stranger.clone());

    for target in [
        member.actor().user_id(),
        disabled_owner.actor().user_id(),
        owner.actor().user_id(),
    ] {
        let mut tx = db.begin().await.unwrap();
        OrganizationModule::hold_owner_target_in_transaction(&mut tx, owner.actor(), target)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    let before = org.list_memberships(owner.actor()).await.unwrap();
    for (label, actor, target, denial) in [
        (
            "non-owner",
            member.actor(),
            &stranger,
            Some(crate::Denial::OrganizationOwnerRequired),
        ),
        (
            "disabled owner",
            disabled_owner.actor(),
            member.actor().user_id(),
            Some(crate::Denial::OrganizationOwnerRequired),
        ),
        (
            "unknown actor",
            &stranger_actor,
            member.actor().user_id(),
            Some(crate::Denial::NoOrganizationMembership),
        ),
        ("unknown target", owner.actor(), &stranger, None),
        (
            "removed target",
            owner.actor(),
            removed.actor().user_id(),
            None,
        ),
    ] {
        let mut tx = db.begin().await.unwrap();
        let err = OrganizationModule::hold_owner_target_in_transaction(&mut tx, actor, target)
            .await
            .unwrap_err();
        tx.commit().await.unwrap();
        match denial {
            Some(want) => assert!(
                matches!(err, crate::Error::PermissionDenied(got) if got == want),
                "{label}: {err:?}"
            ),
            None => assert!(
                matches!(err, crate::Error::OrganizationMembershipNotFound),
                "{label}: {err:?}"
            ),
        }
    }
    assert_eq!(org.list_memberships(owner.actor()).await.unwrap(), before);
}

#[tokio::test]
async fn set_profile_name_preserves_verified_email_and_observation_time() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = fixture.database();
    let org = OrganizationModule::new(db.clone());
    let member = context("member", OrganizationRole::Member);
    org.provision_login(&member).await.unwrap();

    for bad in ["", "   ", "Ada\nLovelace", "Ada\0", &"a".repeat(257)] {
        assert!(
            matches!(
                crate::ProfileName::parse(bad),
                Err(crate::Error::InvalidInput(_))
            ),
            "{bad:?}"
        );
    }
    let name = crate::ProfileName::parse("  Ada Lovelace  ").unwrap();
    let mut tx = db.begin().await.unwrap();
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    OrganizationModule::refresh_profile_in_transaction(
        &mut tx,
        member.actor().user_id(),
        crate::VerifiedUserProfile::new(
            Some("Old Name"),
            Some("ada@example.test"),
            Some(true),
            None,
        ),
        UnixNanos::new(50),
    )
    .await
    .unwrap();
    OrganizationModule::set_profile_name_in_transaction(&mut tx, member.actor().user_id(), &name)
        .await
        .unwrap();
    // Stale login (observed_at = 40 < 50) must still be ignored, proving observed_at stayed 50.
    OrganizationModule::refresh_profile_in_transaction(
        &mut tx,
        member.actor().user_id(),
        crate::VerifiedUserProfile::new(
            Some("Stale"),
            Some("stale@example.test"),
            Some(false),
            None,
        ),
        UnixNanos::new(40),
    )
    .await
    .unwrap();
    let email_rows =
        OrganizationModule::current_members_by_email_in_transaction(&mut tx, "ada@example.test")
            .await
            .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        email_rows,
        vec![(member.actor().user_id().clone(), Some(true))]
    );
    let (_, profile) = org
        .inspect_current_membership(member.actor())
        .await
        .unwrap();
    assert_eq!(
        (profile.name.as_deref(), profile.email.as_deref()),
        (Some("Ada Lovelace"), Some("ada@example.test"))
    );
}

// Catches: `set_own_profile_name` allowing name changes when `ProfileNameChanges::Off`,
// allowing disabled/removed/unknown actors, accepting blank/control-char/overlong
// names, overwriting email or raising membership version, or mutating stored
// profiles on a refusal.
#[tokio::test]
async fn set_own_profile_name_enforces_enabled_membership_mode_and_validation() {
    use crate::{Denial as D, Error, IfMatch, ProfileNameChanges, VerifiedUserProfile};

    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = fixture.database();
    let org = OrganizationModule::new(db.clone());
    let owner = context("owner", OrganizationRole::Owner);
    let [member, manual_off, upstream_off, removed, stranger] =
        ["m", "d1", "d2", "r", "s"].map(|id| context(id, OrganizationRole::Member));
    for actor in [&owner, &member, &manual_off, &upstream_off, &removed] {
        org.provision_login(actor).await.unwrap();
    }
    org.set_enabled(&owner, manual_off.actor().user_id(), &IfMatch::any(), false)
        .await
        .unwrap();
    let mut tx = db.begin().await.unwrap();
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    OrganizationModule::set_upstream_disabled_in_transaction(
        &mut tx,
        upstream_off.actor().user_id(),
        true,
        UnixNanos::new(20),
        owner.trace_id(),
    )
    .await
    .unwrap();
    let seeded = VerifiedUserProfile::new(Some("Init"), Some("member@example.test"), None, None);
    OrganizationModule::refresh_profile_in_transaction(
        &mut tx,
        member.actor().user_id(),
        seeded,
        UnixNanos::new(30),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let target = crate::AccessRemovalTarget::OrganizationMember {
        user: removed.actor().user_id(),
        if_match: &IfMatch::any(),
        transfer_to: None,
    };
    crate::tests::remove_access(&crate::WorkspaceModule::new(db), &owner, target)
        .await
        .unwrap();

    let before = org.list_memberships(owner.actor()).await.unwrap();
    for (actor, expected) in [
        (manual_off.actor(), D::OrganizationMembershipRequired),
        (upstream_off.actor(), D::OrganizationMembershipRequired),
        (removed.actor(), D::NoOrganizationMembership),
        (stranger.actor(), D::NoOrganizationMembership),
    ] {
        let err = org
            .set_own_profile_name(actor, "Ada", ProfileNameChanges::On)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::PermissionDenied(d) if d == expected));
    }
    assert!(matches!(
        org.set_own_profile_name(member.actor(), "Ada", ProfileNameChanges::Off)
            .await,
        Err(Error::ProfileNameChangesOff)
    ));
    for bad in ["", "   ", "Ada\nByron", "Ada\0", &"a".repeat(257)] {
        assert!(matches!(
            org.set_own_profile_name(member.actor(), bad, ProfileNameChanges::On)
                .await,
            Err(Error::InvalidInput(_))
        ));
    }
    assert_eq!(org.list_memberships(owner.actor()).await.unwrap(), before);

    for (actor, email) in [
        (member.actor(), Some("member@example.test")),
        (owner.actor(), None),
    ] {
        let (m, p) = org
            .set_own_profile_name(actor, "  Ada Lovelace  ", ProfileNameChanges::On)
            .await
            .unwrap();
        assert_eq!(
            (m.version().get(), p.name.as_deref(), p.email.as_deref()),
            (1, Some("Ada Lovelace"), email)
        );
    }
}

async fn seed_profile_emails(
    database: &std::sync::Arc<coral_db::Database>,
    entries: &[(&ChangeContext, &str)],
) {
    let mut tx = database.begin().await.unwrap();
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    for (actor, email) in entries {
        OrganizationModule::refresh_profile_in_transaction(
            &mut tx,
            actor.actor().user_id(),
            crate::VerifiedUserProfile::new(Some("Person"), Some(email), None, None),
            UnixNanos::new(10),
        )
        .await
        .unwrap();
    }
    tx.commit().await.unwrap();
}

#[tokio::test]
async fn hold_owner_by_email_selects_enabled_or_disabled_sole_owner() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let org = OrganizationModule::new(database.clone());
    let enabled_owner = context("owner-enabled", OrganizationRole::Owner);
    let disabled_owner = context("owner-disabled", OrganizationRole::Owner);

    for actor in [&enabled_owner, &disabled_owner] {
        org.provision_login(actor).await.unwrap();
    }
    seed_profile_emails(
        &database,
        &[
            (&enabled_owner, "Owner@Example.Test"),
            (&disabled_owner, "disabled@example.test"),
        ],
    )
    .await;
    org.set_enabled(
        &enabled_owner,
        disabled_owner.actor().user_id(),
        &IfMatch::any(),
        false,
    )
    .await
    .unwrap();

    // Matches enabled Owner ignoring surrounding whitespace and ASCII case.
    let mut tx = database.begin().await.unwrap();
    let found =
        OrganizationModule::hold_owner_by_email_in_transaction(&mut tx, "  owner@EXAMPLE.test  ")
            .await
            .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(found.user_id(), enabled_owner.actor().user_id());
    assert!(found.enabled());

    // Returns a disabled Owner with enabled() == false so callers distinguish it from absent.
    let mut tx = database.begin().await.unwrap();
    let disabled =
        OrganizationModule::hold_owner_by_email_in_transaction(&mut tx, "disabled@example.test")
            .await
            .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(disabled.user_id(), disabled_owner.actor().user_id());
    assert!(!disabled.enabled());
}

#[tokio::test]
async fn hold_owner_by_email_refuses_non_owners_and_ambiguous_emails_without_writing() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let org = OrganizationModule::new(database.clone());
    let enabled_owner = context("owner-enabled", OrganizationRole::Owner);
    let removed_owner = context("owner-removed", OrganizationRole::Owner);
    let member = context("member", OrganizationRole::Member);
    let dup_owner_a = context("dup-owner-a", OrganizationRole::Owner);
    let dup_owner_b = context("dup-owner-b", OrganizationRole::Owner);
    let mixed_owner = context("mixed-owner", OrganizationRole::Owner);
    let mixed_member = context("mixed-member", OrganizationRole::Member);

    for actor in [
        &enabled_owner,
        &removed_owner,
        &member,
        &dup_owner_a,
        &dup_owner_b,
        &mixed_owner,
        &mixed_member,
    ] {
        org.provision_login(actor).await.unwrap();
    }
    seed_profile_emails(
        &database,
        &[
            (&enabled_owner, "owner@example.test"),
            (&removed_owner, "removed@example.test"),
            (&member, "member@example.test"),
            (&dup_owner_a, "dup@example.test"),
            (&dup_owner_b, "DUP@example.test"),
            (&mixed_owner, "mixed@example.test"),
            (&mixed_member, "MIXED@example.test"),
        ],
    )
    .await;
    let workspaces = crate::WorkspaceModule::new(database.clone());
    let mut tx = database.begin().await.unwrap();
    let prepared = workspaces
        .prepare_access_removal_in_transaction(
            &mut tx,
            &enabled_owner,
            crate::AccessRemovalTarget::OrganizationMember {
                user: removed_owner.actor().user_id(),
                if_match: &IfMatch::any(),
                transfer_to: None,
            },
        )
        .await
        .unwrap();
    workspaces
        .apply_access_removal_in_transaction(&mut tx, &enabled_owner, prepared)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let memberships_before = org.list_memberships(enabled_owner.actor()).await.unwrap();
    let events_before = org
        .list_lifecycle_events(enabled_owner.actor())
        .await
        .unwrap()
        .len();

    // Commit each denied transaction to prove the call itself performed no writes.
    for email in [
        "",
        "   ",
        "nobody@example.test",
        "removed@example.test",
        "member@example.test",
    ] {
        let mut tx = database.begin().await.unwrap();
        assert!(
            matches!(
                OrganizationModule::hold_owner_by_email_in_transaction(&mut tx, email).await,
                Err(crate::Error::OrganizationMembershipNotFound)
            ),
            "{email:?}"
        );
        tx.commit().await.unwrap();
    }

    for email in ["dup@example.test", "mixed@example.test"] {
        let mut tx = database.begin().await.unwrap();
        assert!(
            matches!(
                OrganizationModule::hold_owner_by_email_in_transaction(&mut tx, email).await,
                Err(crate::Error::AmbiguousEmail)
            ),
            "{email:?}"
        );
        tx.commit().await.unwrap();
    }

    assert_eq!(
        org.list_memberships(enabled_owner.actor()).await.unwrap(),
        memberships_before
    );
    assert_eq!(
        org.list_lifecycle_events(enabled_owner.actor())
            .await
            .unwrap()
            .len(),
        events_before
    );
}
