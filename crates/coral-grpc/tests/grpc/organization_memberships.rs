use super::*;

async fn set_upstream(
    db: &coral_db::Database,
    user: &UserId,
    disabled: bool,
    at: i64,
) -> coral_workspace::UpstreamSyncState {
    let mut tx = db.begin().await.unwrap();
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    let state = OrganizationModule::set_upstream_disabled_in_transaction(
        &mut tx,
        user,
        disabled,
        coral_db::UnixNanos::new(at),
        &TraceId::current_or_new(),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    state
}

/// coral-workspace and coral-administration own who may inspect and remove
/// members, the last Owner, and rejoin revisions
/// (`only_current_organization_owners_can_inspect_members_for_removal`,
/// `concurrent_administration_cannot_remove_the_last_enabled_owner`,
/// `organization_rejoin_tests.rs`). This checks the membership projection,
/// the removal RPC, and one denial.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "single gRPC fixture check for membership projection, disablement flags, and removal authority"
)]
async fn organization_memberships_project_members_and_removal_needs_an_owner() {
    let f = Fixture::new().await;
    let db = f.database.database();
    let mut client = f.organization_memberships();
    let owner = f.token(&f.owner, "reef");
    let member = f.token(&f.member, "reef");
    let own = client
        .get_current_organization_membership(request(
            management::GetCurrentOrganizationMembershipRequest::default(),
            &member,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(own.name, "organizationMemberships/member");
    assert_eq!(own.role, management::OrganizationRole::Member as i32);
    assert!(own.enabled);
    assert_eq!(own.upstream_disabled, Some(false));
    assert_eq!(own.manually_disabled, Some(false));
    assert_eq!(own.profile.unwrap().user, "users/member");

    // Project distinct `upstream_disabled` and `manually_disabled` flags through `ListOrganizationMemberships`.
    let organization = OrganizationModule::new(db.clone());
    organization
        .set_enabled(
            &change(&f.owner),
            f.member.user_id(),
            &IfMatch::parse(&own.etag).unwrap(),
            false,
        )
        .await
        .unwrap();
    let split_list = client
        .list_organization_memberships(request(
            management::ListOrganizationMembershipsRequest::default(),
            &owner,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    let split = split_list
        .memberships
        .iter()
        .find(|m| m.name == "organizationMemberships/member")
        .unwrap();
    assert!(!split.enabled);
    assert_eq!(split.upstream_disabled, Some(false));
    assert_eq!(split.manually_disabled, Some(true));

    set_upstream(&db, f.member.user_id(), true, 2).await;

    let list = client
        .list_organization_memberships(request(
            management::ListOrganizationMembershipsRequest::default(),
            &owner,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    let target = list
        .memberships
        .iter()
        .find(|m| m.name == "organizationMemberships/member")
        .unwrap();
    assert!(!target.enabled);
    assert_eq!(target.upstream_disabled, Some(true));
    assert_eq!(target.manually_disabled, Some(true));

    // Re-enable `member` so `member` can authenticate and receive the non-Owner denial below.
    let cleared_upstream = set_upstream(&db, f.member.user_id(), false, 3).await;
    let restored = organization
        .set_enabled(
            &change(&f.owner),
            f.member.user_id(),
            &IfMatch::version(cleared_upstream.version),
            true,
        )
        .await
        .unwrap();
    let target_name = target.name.clone();
    let target_etag = restored.version().to_string();
    // A present and an absent membership are refused alike.
    for name in [target_name.clone(), "organizationMemberships/absent".into()] {
        let error = client
            .delete_organization_membership(request(
                management::DeleteOrganizationMembershipRequest {
                    name: name.clone(),
                    etag: target_etag.clone(),
                    transfer_to: String::new(),
                },
                &member,
                "reef",
            ))
            .await
            .unwrap_err();
        assert_eq!(
            (error.code(), error_reason(&error).as_str()),
            (tonic::Code::PermissionDenied, "PERMISSION_DENIED"),
            "{name}"
        );
    }
    client
        .delete_organization_membership(request(
            management::DeleteOrganizationMembershipRequest {
                name: target_name.clone(),
                etag: target_etag,
                transfer_to: String::new(),
            },
            &owner,
            "reef",
        ))
        .await
        .unwrap();
    let remaining = client
        .list_organization_memberships(request(
            management::ListOrganizationMembershipsRequest::default(),
            &owner,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(
        remaining
            .memberships
            .iter()
            .all(|membership| membership.name != target_name)
    );
}

// Catches: a removal that answers the etag of the earlier form, a UUID, as a
// malformed one, so that Reef blames the form's fields when the page only
// needs a reload; and a refused removal that moves the Membership's etag.
#[tokio::test]
async fn removing_an_organization_membership_answers_a_stale_etag_as_a_mismatch() {
    let f = Fixture::new().await;
    let mut client = f.organization_memberships();
    let owner = f.token(&f.owner, "reef");
    let name = "organizationMemberships/member";
    let mut reader = f.organization_memberships();
    let mut etag = async || {
        reader
            .list_organization_memberships(request(
                management::ListOrganizationMembershipsRequest::default(),
                &owner,
                "reef",
            ))
            .await
            .unwrap()
            .into_inner()
            .memberships
            .into_iter()
            .find(|membership| membership.name == name)
            .map(|membership| membership.etag)
    };
    assert_eq!(etag().await.as_deref(), Some("1"));
    let earlier_form = uuid::Uuid::new_v4().to_string();
    for (sent, expected) in [
        ("", (tonic::Code::InvalidArgument, "INVALID_ARGUMENT")),
        ("0", (tonic::Code::InvalidArgument, "INVALID_ARGUMENT")),
        ("stale", (tonic::Code::InvalidArgument, "INVALID_ARGUMENT")),
        ("2", (tonic::Code::Aborted, "ETAG_MISMATCH")),
        (
            earlier_form.as_str(),
            (tonic::Code::Aborted, "ETAG_MISMATCH"),
        ),
    ] {
        let error = client
            .delete_organization_membership(request(
                management::DeleteOrganizationMembershipRequest {
                    name: name.into(),
                    etag: sent.into(),
                    transfer_to: String::new(),
                },
                &owner,
                "reef",
            ))
            .await
            .unwrap_err();
        assert_eq!(
            (error.code(), error_reason(&error).as_str()),
            expected,
            "{sent:?}"
        );
        assert_eq!(etag().await.as_deref(), Some("1"), "{sent:?}");
    }
}
