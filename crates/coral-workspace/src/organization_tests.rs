use crate::tests::{
    at_version, list_organization_memberships as list_memberships,
    set_upstream_disabled_at as set_upstream,
};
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
    let database = fixture.database();
    let organization = OrganizationModule::new(database.clone());
    let owner = context("owner", OrganizationRole::Owner);
    let member = context("member", OrganizationRole::Member);
    organization.provision_login(&owner).await.unwrap();
    organization.provision_login(&member).await.unwrap();
    assert!(matches!(
        crate::tests::list_organization_memberships(&organization, member.actor()).await,
        Err(crate::Error::PermissionDenied(
            crate::Denial::OrganizationOwnerRequired
        ))
    ));
    let (own, profile) = organization
        .inspect_current_membership(member.actor())
        .await
        .unwrap();
    assert_eq!(own.user_id(), member.actor().user_id());
    assert_eq!(&profile.user_id, member.actor().user_id());
    assert_eq!(own.role(), OrganizationRole::Member);
    let disabled = set_upstream(&database, member.actor().user_id(), true, 2).await;
    let members = crate::tests::list_organization_memberships(&organization, owner.actor())
        .await
        .unwrap();
    assert_eq!(members.len(), 2);
    let (membership, profile) = members
        .iter()
        .find(|(membership, _)| membership.user_id() == member.actor().user_id())
        .unwrap();
    organization
        .inspect_current_membership(member.actor())
        .await
        .unwrap_err();
    assert!(!membership.enabled());
    assert!(membership.upstream_disabled());
    assert_eq!(membership.version(), disabled.version);
    assert_eq!(&profile.user_id, member.actor().user_id());
    organization
        .set_role(
            &owner,
            member.actor().user_id(),
            &IfMatch::version(disabled.version),
            OrganizationRole::Owner,
        )
        .await
        .unwrap();
    assert!(matches!(
        crate::tests::list_organization_memberships(&organization, member.actor()).await,
        Err(crate::Error::PermissionDenied(
            crate::Denial::OrganizationOwnerRequired
        ))
    ));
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
    let (first_after_denial, _) = organization
        .inspect_current_membership(first.actor())
        .await
        .unwrap();
    assert_eq!(first_after_denial.version().get(), 1);
    assert!(first_after_denial.enabled());
    organization.provision_login(&second).await.unwrap();
    let read = at_version(1);
    let (a, b) = tokio::join!(
        organization.set_role(
            &first,
            first.actor().user_id(),
            &read,
            OrganizationRole::Member
        ),
        organization.set_role(
            &second,
            second.actor().user_id(),
            &read,
            OrganizationRole::Member
        ),
    );
    assert_ne!(a.is_ok(), b.is_ok());
    let refused = if a.is_ok() { b } else { a };
    assert!(matches!(refused, Err(crate::Error::LastOrganizationOwner)));
    let first_role = organization
        .resolve_user_authority(first.actor().user_id())
        .await
        .unwrap()
        .organization_role();
    let second_role = organization
        .resolve_user_authority(second.actor().user_id())
        .await
        .unwrap()
        .organization_role();
    assert_ne!(
        first_role == Some(OrganizationRole::Owner),
        second_role == Some(OrganizationRole::Owner)
    );
    let survivor = if first_role == Some(OrganizationRole::Owner) {
        first.actor()
    } else {
        second.actor()
    };
    let events = organization.list_lifecycle_events(survivor).await.unwrap();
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
    let owner = context("owner", OrganizationRole::Owner);
    organization.provision_login(&owner).await.unwrap();
    let workspace = workspaces
        .create(
            &owner,
            crate::WorkspaceDisplayName::parse("Private").unwrap(),
        )
        .await
        .unwrap();
    let database = fixture.database();
    set_upstream(&database, owner.actor().user_id(), true, 2).await;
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
    let database = fixture.database();
    let organization = OrganizationModule::new(database.clone());
    let owner = context("owner", OrganizationRole::Owner);
    let member = context("member", OrganizationRole::Member);
    organization.provision_login(&owner).await.unwrap();
    let initial = organization.provision_login(&member).await.unwrap();
    let disabled = set_upstream(&database, member.actor().user_id(), true, 2).await;
    assert_eq!(disabled.version, initial.version().next().unwrap());
    let replay = organization
        .provision_login(&context("member", OrganizationRole::Owner))
        .await
        .unwrap();
    assert_eq!(replay.version(), disabled.version);
    assert_eq!(replay.role(), OrganizationRole::Member);
    assert!(!replay.enabled());
    assert!(replay.upstream_disabled());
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

async fn authority_row(database: &coral_db::Database, user_id: &UserId) -> Option<(i64, i64, i64)> {
    use sea_query::{Alias, Expr, ExprTrait as _, Query};

    database
        .fetch_optional(
            Query::select()
                .columns([
                    Alias::new("revision"),
                    Alias::new("removed"),
                    Alias::new("upstream_disabled"),
                ])
                .from(Alias::new("organization_authority_records"))
                .and_where(Expr::col(Alias::new("user_id")).eq(user_id.as_str()))
                .to_owned(),
        )
        .await
        .unwrap()
}

async fn assert_removed_suspended_refuses_return(
    database: &coral_db::Database,
    organization: &OrganizationModule,
    owner: &ChangeContext,
    member: &ChangeContext,
    events_before: usize,
    authority_row_before: Option<(i64, i64, i64)>,
) {
    let member_id = member.actor().user_id();
    let outcome = organization.provision_login(member).await;
    assert!(
        matches!(
            outcome,
            Err(crate::Error::PermissionDenied(
                crate::Denial::OrganizationMembershipRequired
            ))
        ),
        "removed+suspended provision_login must refuse return: {outcome:?}"
    );
    let authority_row_after = authority_row(database, member_id).await;
    assert_eq!(
        authority_row_after, authority_row_before,
        "refused return must leave persisted removed Membership revision and flags unchanged"
    );
    assert!(
        matches!(authority_row_after, Some((_, 1, 1))),
        "persisted row must remain removed=1 and upstream_disabled=1: {authority_row_after:?}"
    );
    let listed = crate::tests::list_organization_memberships(organization, owner.actor())
        .await
        .unwrap();
    assert!(
        listed
            .iter()
            .all(|(listed, _)| listed.user_id() != member_id),
        "removed+suspended User must remain absent from current Memberships"
    );
    assert_eq!(
        organization
            .list_lifecycle_events(owner.actor())
            .await
            .unwrap()
            .len(),
        events_before,
        "refused return must record no Created lifecycle event"
    );
    assert!(matches!(
        organization.resolve_user_authority(member_id).await,
        Err(crate::Error::PermissionDenied(
            crate::Denial::NoOrganizationMembership
        ))
    ));

    // Once upstream reactivates the removed User, signing in can rejoin.
    let reactivated = set_upstream(database, member_id, false, 3).await;
    assert!(reactivated.changed);
    assert!(!reactivated.enabled, "still removed until sign-in rejoins");
    let rejoined = organization.provision_login(member).await.unwrap();
    assert!(rejoined.enabled());
    assert_eq!(rejoined.version(), reactivated.version.next().unwrap());
}

/// ADR 0049: signing in can rejoin a removed enabled User, while a removed and
/// upstream-suspended User (`removed = 1` and `upstream_disabled = 1`) cannot
/// return by signing in — `removed` stays `1`, revision and lifecycle events do
/// not change, and only upstream reactivation lets a later sign-in rejoin.
#[tokio::test]
async fn rejoin_after_removal_admits_enabled_users_and_refuses_suspended_users() {
    for enabled_when_removed in [true, false] {
        let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let database = fixture.database();
        let organization = OrganizationModule::new(database.clone());
        let workspaces = crate::WorkspaceModule::new(database.clone());
        let owner = context("owner", OrganizationRole::Owner);
        let member = context("member", OrganizationRole::Member);
        let member_id = member.actor().user_id();
        organization.provision_login(&owner).await.unwrap();
        let current = organization.provision_login(&member).await.unwrap();
        let version = if enabled_when_removed {
            current.version()
        } else {
            set_upstream(&database, member_id, true, 2).await.version
        };
        let removal = crate::AccessRemovalTarget::OrganizationMember {
            user: member_id,
            if_match: &IfMatch::version(version),
            transfer_to: None,
        };
        crate::tests::remove_access(&workspaces, &owner, removal)
            .await
            .unwrap();
        let listed = crate::tests::list_organization_memberships(&organization, owner.actor())
            .await
            .unwrap();
        assert!(
            listed
                .iter()
                .all(|(listed, _)| listed.user_id() != member_id),
            "enabled_when_removed={enabled_when_removed}: removal leaves no current Membership"
        );
        let events_before = organization
            .list_lifecycle_events(owner.actor())
            .await
            .unwrap()
            .len();
        let authority_row_before = authority_row(&database, member_id).await;

        if enabled_when_removed {
            let rejoined = organization.provision_login(&member).await.unwrap();
            assert!(rejoined.enabled());
            assert_eq!(rejoined.role(), OrganizationRole::Member);
            let listed = crate::tests::list_organization_memberships(&organization, owner.actor())
                .await
                .unwrap();
            assert!(listed.iter().any(|(listed, _)| listed == &rejoined));
            let authority = organization.resolve_user_authority(member_id).await;
            assert_eq!(
                authority.unwrap().organization_role(),
                Some(OrganizationRole::Member)
            );
        } else {
            assert_removed_suspended_refuses_return(
                &database,
                &organization,
                &owner,
                &member,
                events_before,
                authority_row_before,
            )
            .await;
        }
    }
}

// Catches: a role change that passes a precondition the Membership no longer
// meets, or one in a form its etag never has, and a refused change that writes
// the Membership or an Event.
#[tokio::test]
async fn a_change_of_an_organization_membership_refuses_a_precondition_it_does_not_meet() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let organization = OrganizationModule::new(database.clone());
    let owner = context("owner", OrganizationRole::Owner);
    let member = context("member", OrganizationRole::Member);
    organization.provision_login(&owner).await.unwrap();
    let read = organization.provision_login(&member).await.unwrap();
    let member_id = member.actor().user_id();
    // Every Membership as it stands, and every Event as its debug text.
    let kept = || async {
        let memberships: Vec<_> =
            crate::tests::list_organization_memberships(&organization, owner.actor())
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

    // Upstream suspension leaves the Membership at its second version.
    let disabled = set_upstream(&database, member_id, true, 2).await;
    assert_eq!(disabled.version, read.version().next().unwrap());
    let before = kept().await;
    for (case, stale) in [
        ("the version before", IfMatch::version(read.version())),
        ("a later version", at_version(3)),
        ("a UUID", IfMatch::token(uuid::Uuid::new_v4())),
    ] {
        let promoted = organization
            .set_role(&owner, member_id, &stale, OrganizationRole::Owner)
            .await;
        assert!(
            matches!(promoted, Err(crate::Error::OrganizationAuthorityConflict)),
            "{case}: {promoted:?}"
        );
        assert_eq!(kept().await, before, "{case}: a refusal changes nothing");
    }

    let current = IfMatch::version(disabled.version);
    let (promoted, promoted_profile) = organization
        .set_role(&owner, member_id, &current, OrganizationRole::Owner)
        .await
        .unwrap();
    assert_eq!(promoted.role(), OrganizationRole::Owner);
    assert_eq!(&promoted_profile.user_id, member_id);
    set_upstream(&database, member_id, false, 3).await;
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
    let database = fixture.database();
    let organization = OrganizationModule::new(database.clone());
    let owner = context("owner", OrganizationRole::Owner);
    organization.provision_login(&owner).await.unwrap();
    for id in ["enabled", "disabled", "removed"] {
        let member = context(id, OrganizationRole::Member);
        organization.provision_login(&member).await.unwrap();
    }
    let user = |id: &str| UserId::parse(id).unwrap();
    let (disabled, removed) = (user("disabled"), user("removed"));
    set_upstream(&database, &disabled, true, 2).await;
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
    reason = "one sequential journey exercises upstream suspension, reactivation, totals, and removal rejoin"
)]
// Catches: any read/dispatch/invoker/totals path treating `upstream_disabled`
// as still enabled, repeated login lifting upstream suspension, or upstream
// reactivation while removed failing to clear stale suspension on rejoin.
#[tokio::test]
async fn upstream_suspension_governs_authority_dispatch_totals_and_rejoin() {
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

    let assert_state = |expected_upstream: bool| {
        let database = database.clone();
        let organization = organization.clone();
        let workspaces = workspaces.clone();
        let owner = owner.clone();
        let member = member.clone();
        let workspace_id = workspace.id().clone();
        async move {
            let expected_enabled = !expected_upstream;
            let member_id = member.actor().user_id();
            let listed = crate::tests::list_organization_memberships(&organization, owner.actor())
                .await
                .unwrap();
            let (current, _) = listed
                .iter()
                .find(|(m, _)| m.user_id() == member_id)
                .unwrap();
            assert_eq!(current.upstream_disabled(), expected_upstream);
            assert_eq!(current.enabled(), expected_enabled);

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

            if expected_enabled {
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

    // 1. Enabled (!upstream)
    assert!(!initial.upstream_disabled());
    let state = assert_state(false).await;

    // 2. Upstream disabled
    let suspended = set_upstream(&database, member_id, true, 2).await;
    assert!(suspended.changed);
    assert!(!suspended.enabled);
    assert_eq!(suspended.version, state.version().next().unwrap());
    let repeat = set_upstream(&database, member_id, true, 3).await;
    assert!(!repeat.changed, "idempotent upstream sync writes no change");
    let state = assert_state(true).await;

    // Repeated login never lifts upstream suspension.
    let after_login = organization.provision_login(&member).await.unwrap();
    assert_eq!(after_login, state);

    // 3. Reactivate upstream -> back to `enabled`.
    let restored = set_upstream(&database, member_id, false, 4).await;
    assert!(restored.changed);
    assert!(restored.enabled);
    let state = assert_state(false).await;

    // 4. Reef removal + upstream sync interaction:
    // Suspend upstream, remove in Reef, reactivate upstream while removed -> rejoin is enabled.
    let before_remove = set_upstream(&database, member_id, true, 5).await;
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
    let while_removed = set_upstream(&database, member_id, false, 6).await;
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
// suspended second Owner letting the remaining Owner demote themselves, or
// Owner designation failing to clear upstream suspension.
#[tokio::test]
async fn upstream_can_suspend_the_last_owner_and_designate_a_replacement() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let organization = OrganizationModule::new(database.clone());
    let first = context("first-owner", OrganizationRole::Owner);
    let second = context("second-owner", OrganizationRole::Owner);
    let member = context("member", OrganizationRole::Member);
    let suspended_member = context("suspended-member", OrganizationRole::Member);

    organization.provision_login(&first).await.unwrap();
    organization.provision_login(&second).await.unwrap();
    organization.provision_login(&member).await.unwrap();
    organization
        .provision_login(&suspended_member)
        .await
        .unwrap();
    set_upstream(&database, suspended_member.actor().user_id(), true, 2).await;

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
    let (first_after_denial, _) = organization
        .inspect_current_membership(first.actor())
        .await
        .unwrap();
    assert_eq!(first_after_denial.version().get(), 1);
    assert_eq!(first_after_denial.role(), OrganizationRole::Owner);
    assert!(first_after_denial.enabled());
    assert_eq!(
        organization
            .list_lifecycle_events(first.actor())
            .await
            .unwrap()
            .len(),
        events_before_denials,
        "refusing demotion of the last enabled Owner writes no event"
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

    // Designating an upstream-suspended Member promotes them to Owner and clears
    // `upstream_disabled`.
    let (designated_suspended, suspended_change) =
        designate_owner(&database, suspended_member.actor().user_id(), 4).await;
    assert_eq!(suspended_change, crate::OwnerDesignationChange::Updated);
    assert_eq!(designated_suspended.role(), OrganizationRole::Owner);
    assert!(!designated_suspended.upstream_disabled());
    assert!(designated_suspended.enabled());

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
        .list_owners(
            sole_invited.actor(),
            sole_ws.id(),
            &coral_test_support::page_request(None, 100),
        )
        .await
        .unwrap()
        .items;
    assert_eq!(sole_owners.len(), 1);
}

// Catches: removing an unjoined invitation who is the last enabled (or last
// current, even when already suspended) Organization Owner, which would drop
// `enabled_owner_count` to zero by removal or flip `has_owner` back to false.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "covers enabled refusal, suspended refusal with state snapshots, and removal once another Owner exists"
)]
async fn unjoined_invitation_removal_protects_last_organization_owner() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let organization = OrganizationModule::new(database.clone());
    let workspaces = crate::WorkspaceModule::new(database.clone());
    let first_owner = context("owner-1", OrganizationRole::Owner);
    let invited_owner = context("invited-owner", OrganizationRole::Member);
    let trace_id = TraceId::parse(&"e".repeat(32)).unwrap();

    let first_mem = organization.provision_login(&first_owner).await.unwrap();
    let invited_mem = organization.provision_login(&invited_owner).await.unwrap();

    // Promote the unjoined invitation to Owner, then demote the original Owner
    // so `invited_owner` is the sole Organization Owner on record.
    organization
        .set_role(
            &first_owner,
            invited_owner.actor().user_id(),
            &IfMatch::version(invited_mem.version()),
            OrganizationRole::Owner,
        )
        .await
        .unwrap();
    organization
        .set_role(
            &first_owner,
            first_owner.actor().user_id(),
            &IfMatch::version(first_mem.version()),
            OrganizationRole::Member,
        )
        .await
        .unwrap();

    let lifecycle_ctx =
        OrganizationModule::upstream_lifecycle_context(UnixNanos::new(10), trace_id.clone());

    let snapshot_state = async || {
        use sea_query::{Alias, Expr, ExprTrait as _, Order, Query};

        let authority: Option<(i64, String, i64, i64)> = database
            .fetch_optional(
                Query::select()
                    .columns([
                        Alias::new("revision"),
                        Alias::new("role"),
                        Alias::new("upstream_disabled"),
                        Alias::new("removed"),
                    ])
                    .from(Alias::new("organization_authority_records"))
                    .and_where(
                        Expr::col(Alias::new("user_id"))
                            .eq(invited_owner.actor().user_id().as_str()),
                    )
                    .to_owned(),
            )
            .await
            .unwrap();
        let events: Vec<(String, String, String)> = database
            .fetch_all(
                Query::select()
                    .columns([
                        Alias::new("id"),
                        Alias::new("target_user_id"),
                        Alias::new("action"),
                    ])
                    .from(Alias::new("organization_lifecycle_events"))
                    .order_by(Alias::new("occurred_at_unix_nanos"), Order::Asc)
                    .order_by(Alias::new("id"), Order::Asc)
                    .to_owned(),
            )
            .await
            .unwrap();
        (authority, events)
    };

    // Removing the sole enabled Organization Owner is refused without mutating
    // the target Membership or recording any lifecycle Event.
    let (membership_before_enabled, _) = organization
        .inspect_current_membership(invited_owner.actor())
        .await
        .unwrap();
    let state_before_enabled = snapshot_state().await;
    let err = crate::tests::remove_access(
        &workspaces,
        &lifecycle_ctx,
        crate::AccessRemovalTarget::UnjoinedInvitation {
            user: invited_owner.actor().user_id(),
        },
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err, crate::Error::LastOrganizationOwner),
        "{err:?}"
    );
    assert!(organization.has_owner().await.unwrap());
    let (membership_after_enabled, _) = organization
        .inspect_current_membership(invited_owner.actor())
        .await
        .unwrap();
    assert_eq!(membership_after_enabled, membership_before_enabled);
    assert_eq!(snapshot_state().await, state_before_enabled);

    // Even after suspending the sole Owner first, removing them is still
    // refused without mutating their Membership or lifecycle Events so
    // `has_owner` cannot flip back to false.
    set_upstream(&database, invited_owner.actor().user_id(), true, 11).await;
    let state_before_suspended = snapshot_state().await;
    let err = crate::tests::remove_access(
        &workspaces,
        &lifecycle_ctx,
        crate::AccessRemovalTarget::UnjoinedInvitation {
            user: invited_owner.actor().user_id(),
        },
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err, crate::Error::LastOrganizationOwner),
        "{err:?}"
    );
    assert!(organization.has_owner().await.unwrap());
    assert_eq!(snapshot_state().await, state_before_suspended);

    // Once another enabled Organization Owner exists, removal succeeds.
    designate_owner(&database, first_owner.actor().user_id(), 12).await;
    crate::tests::remove_access(
        &workspaces,
        &lifecycle_ctx,
        crate::AccessRemovalTarget::UnjoinedInvitation {
            user: invited_owner.actor().user_id(),
        },
    )
    .await
    .unwrap();
    assert!(organization.has_owner().await.unwrap());
    assert!(matches!(
        organization
            .resolve_user_authority(invited_owner.actor().user_id())
            .await,
        Err(crate::Error::PermissionDenied(
            crate::Denial::NoOrganizationMembership
        ))
    ));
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
    set_upstream(&db, disabled_owner.actor().user_id(), true, 2).await;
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
    let before = crate::tests::list_organization_memberships(&org, owner.actor())
        .await
        .unwrap();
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
    assert_eq!(
        crate::tests::list_organization_memberships(&org, owner.actor())
            .await
            .unwrap(),
        before
    );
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
    let [member, upstream_off, removed, stranger] =
        ["m", "d", "r", "s"].map(|id| context(id, OrganizationRole::Member));
    for actor in [&owner, &member, &upstream_off, &removed] {
        org.provision_login(actor).await.unwrap();
    }
    set_upstream(&db, upstream_off.actor().user_id(), true, 20).await;
    let mut tx = db.begin().await.unwrap();
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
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

    let before = crate::tests::list_organization_memberships(&org, owner.actor())
        .await
        .unwrap();
    for (actor, expected) in [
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
    assert_eq!(
        crate::tests::list_organization_memberships(&org, owner.actor())
            .await
            .unwrap(),
        before
    );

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

async fn drop_legacy_enabled_column(fixture: &TestDatabase) {
    for sql in [
        "CREATE TABLE organization_authority_records_without_enabled (
            user_id TEXT NOT NULL PRIMARY KEY,
            revision BIGINT NOT NULL CHECK (revision > 0),
            role TEXT NOT NULL CHECK (role IN ('owner', 'member')),
            removed BIGINT NOT NULL DEFAULT 0 CHECK (removed IN (0, 1)),
            upstream_disabled BIGINT NOT NULL DEFAULT 0 CHECK (upstream_disabled IN (0, 1))
        )",
        "INSERT INTO organization_authority_records_without_enabled
            (user_id, revision, role, removed, upstream_disabled)
         SELECT user_id, revision, role, removed, upstream_disabled
         FROM organization_authority_records",
        "DROP TABLE organization_authority_records",
        "ALTER TABLE organization_authority_records_without_enabled
            RENAME TO organization_authority_records",
    ] {
        fixture.execute_fixture_sql(sql).await.unwrap();
    }
}

async fn user_count_and_invoker_active(
    db: &coral_db::Database,
    workspace: &crate::WorkspaceId,
    user: &UserId,
) -> (u64, bool) {
    use sea_query::{Alias, Expr, IntoColumnRef as _, Query};

    let col = |name| (Alias::new("m"), Alias::new(name)).into_column_ref();
    let active_query = Query::select()
        .expr(Expr::val(1_i64))
        .from_subquery(
            Query::select()
                .expr_as(Expr::val(workspace.to_string()), Alias::new("workspace_id"))
                .expr_as(Expr::val(user.as_str()), Alias::new("user_id"))
                .expr_as(Expr::val("user"), Alias::new("kind"))
                .to_owned(),
            Alias::new("m"),
        )
        .and_where(crate::history_repository::invoker_active(
            col("workspace_id"),
            col("user_id"),
            col("kind"),
            UnixNanos::new(10),
        ))
        .to_owned();
    let mut snap = db.begin_read_snapshot().await.unwrap();
    let users = crate::usage_repository::workspace_totals(&mut snap)
        .await
        .unwrap()
        .users;
    let active: Option<(i64,)> = snap.fetch_optional(active_query).await.unwrap();
    snap.commit().await.unwrap();
    (users, active.is_some())
}

#[expect(
    clippy::too_many_lines,
    reason = "one dropped-column journey exercises every Organization Membership and invoker read and write"
)]
// Catches: any Organization Membership or history invoker query still touching
// the retired `organization_authority_records.enabled` column, so a future
// release that drops the column after step 0101 fails or a legacy `enabled = 0`
// row disagrees with `upstream_disabled`.
#[tokio::test]
async fn organization_authority_operates_with_the_legacy_enabled_column_dropped() {
    use crate::{AccessRemovalTarget, EmailAdmission, EmailChanges, RequestId};

    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = fixture.database();
    let (org, workspaces) = (
        OrganizationModule::new(db.clone()),
        crate::WorkspaceModule::new(db.clone()),
    );
    let (owner, member) = (
        context("owner", OrganizationRole::Owner),
        context("member", OrganizationRole::Member),
    );
    let mut snap = db.begin_read_snapshot().await.unwrap();
    let users_before = crate::usage_repository::workspace_totals(&mut snap)
        .await
        .unwrap()
        .users;
    snap.commit().await.unwrap();

    org.provision_login(&owner).await.unwrap();
    org.provision_login(&member).await.unwrap();
    let ws = workspaces
        .create(&member, crate::WorkspaceDisplayName::parse("Work").unwrap())
        .await
        .unwrap();
    fixture
        .execute_fixture_sql(
            "UPDATE organization_authority_records SET enabled = 0 WHERE user_id = 'member'",
        )
        .await
        .unwrap();
    assert!(
        org.inspect_current_membership(member.actor())
            .await
            .unwrap()
            .0
            .enabled()
    );
    assert!(
        user_count_and_invoker_active(&db, ws.id(), member.actor().user_id())
            .await
            .1
    );

    drop_legacy_enabled_column(&fixture).await;

    assert!(org.has_owner().await.unwrap());
    assert!(
        org.inspect_current_membership(member.actor())
            .await
            .unwrap()
            .0
            .enabled()
    );
    org.resolve_user_authority(member.actor().user_id())
        .await
        .unwrap();
    assert!(
        crate::tests::list_organization_memberships(&org, owner.actor())
            .await
            .unwrap()
            .iter()
            .all(|(m, _)| m.enabled())
    );
    assert!(
        workspaces
            .inspect_memberships(
                member.actor(),
                ws.id(),
                &coral_test_support::page_request(None, 100),
            )
            .await
            .unwrap()
            .items
            .iter()
            .all(|(_, _, _, enabled)| *enabled)
    );

    let invited_id = UserId::parse("invited").unwrap();
    let mut tx = db.begin().await.unwrap();
    let req = RequestId::generate();
    let (invited, _) = OrganizationModule::create_member_from_email_in_transaction(
        &mut tx,
        &owner,
        &req,
        &invited_id,
        "invited@example.test",
        EmailAdmission::On,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    assert!(invited.enabled());

    let at = IfMatch::version(invited.version());
    let (changed, profile) = org
        .change_email(
            &owner,
            &invited_id,
            &at,
            "new@example.test",
            EmailChanges::On,
        )
        .await
        .unwrap();
    assert_eq!(profile.email.as_deref(), Some("new@example.test"));

    let at = IfMatch::version(changed.version());
    let (promoted, _) = org
        .set_role(&owner, &invited_id, &at, OrganizationRole::Owner)
        .await
        .unwrap();
    assert_eq!(promoted.role(), OrganizationRole::Owner);

    let suspended = set_upstream(&db, &invited_id, true, 10).await;
    assert!(!suspended.enabled);
    let demote_last = org
        .set_role(
            &owner,
            owner.actor().user_id(),
            &at_version(1),
            OrganizationRole::Member,
        )
        .await;
    assert!(matches!(
        demote_last,
        Err(crate::Error::LastOrganizationOwner)
    ));

    let (designated, _) = designate_owner(&db, member.actor().user_id(), 11).await;
    assert!(designated.role() == OrganizationRole::Owner && designated.enabled());

    let (users_after, member_active) =
        user_count_and_invoker_active(&db, ws.id(), member.actor().user_id()).await;
    assert_eq!(users_after - users_before, 2);
    assert!(member_active);

    let removal = AccessRemovalTarget::OrganizationMember {
        user: &invited_id,
        if_match: &IfMatch::version(suspended.version),
        transfer_to: None,
    };
    crate::tests::remove_access(&workspaces, &owner, removal)
        .await
        .unwrap();
    let refused_rejoin = org
        .provision_login(&context("invited", OrganizationRole::Member))
        .await;
    assert!(
        matches!(
            refused_rejoin,
            Err(crate::Error::PermissionDenied(
                crate::Denial::OrganizationMembershipRequired
            ))
        ),
        "removed+suspended User cannot return by signing in: {refused_rejoin:?}"
    );
    assert!(
        crate::tests::list_organization_memberships(&org, owner.actor())
            .await
            .unwrap()
            .iter()
            .all(|(m, _)| m.user_id() != &invited_id),
        "removed+suspended User stays absent from current Memberships"
    );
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
    set_upstream(&database, disabled_owner.actor().user_id(), true, 11).await;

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

    let memberships_before = list_memberships(&org, enabled_owner.actor()).await.unwrap();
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
        list_memberships(&org, enabled_owner.actor()).await.unwrap(),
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

#[tokio::test]
async fn read_current_member_profile_reads_enabled_or_disabled_and_denies_removed_or_unknown() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = fixture.database();
    let org = OrganizationModule::new(db.clone());
    let owner = context("owner", OrganizationRole::Owner);
    let member = context("member", OrganizationRole::Member);
    let removed = context("removed", OrganizationRole::Member);
    for person in [&owner, &member, &removed] {
        org.provision_login(person).await.unwrap();
    }
    let mut tx = db.begin().await.unwrap();
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    OrganizationModule::refresh_profile_in_transaction(
        &mut tx,
        member.actor().user_id(),
        crate::VerifiedUserProfile::new(
            Some("Ada Lovelace"),
            Some("ada@example.test"),
            Some(true),
            None,
        ),
        UnixNanos::new(50),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    // Enabled member reads cleanly in a read snapshot.
    let mut snap = db.begin_read_snapshot().await.unwrap();
    let enabled = OrganizationModule::read_current_member_profile_in_transaction(
        &mut snap,
        member.actor().user_id(),
    )
    .await
    .unwrap();
    snap.commit().await.unwrap();
    assert_eq!(
        (enabled.name.as_deref(), enabled.email.as_deref()),
        (Some("Ada Lovelace"), Some("ada@example.test"))
    );

    // Disabled member still holds a current Organization Membership and reads cleanly.
    set_upstream(&db, member.actor().user_id(), true, 60).await;
    let mut snap = db.begin_read_snapshot().await.unwrap();
    let disabled = OrganizationModule::read_current_member_profile_in_transaction(
        &mut snap,
        member.actor().user_id(),
    )
    .await
    .unwrap();
    snap.commit().await.unwrap();
    assert_eq!(disabled, enabled);

    // Removed member and unknown User are denied with NoOrganizationMembership.
    let workspaces = crate::WorkspaceModule::new(db.clone());
    let mut tx = db.begin().await.unwrap();
    let prepared = workspaces
        .prepare_access_removal_in_transaction(
            &mut tx,
            &owner,
            crate::AccessRemovalTarget::OrganizationMember {
                user: removed.actor().user_id(),
                if_match: &IfMatch::any(),
                transfer_to: None,
            },
        )
        .await
        .unwrap();
    workspaces
        .apply_access_removal_in_transaction(&mut tx, &owner, prepared)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let unknown = UserId::parse("unknown").unwrap();
    for absent in [removed.actor().user_id(), &unknown] {
        let mut snap = db.begin_read_snapshot().await.unwrap();
        let err = OrganizationModule::read_current_member_profile_in_transaction(&mut snap, absent)
            .await
            .unwrap_err();
        snap.commit().await.unwrap();
        assert!(
            matches!(
                err,
                crate::Error::PermissionDenied(crate::Denial::NoOrganizationMembership)
            ),
            "{err:?}"
        );
    }
}
