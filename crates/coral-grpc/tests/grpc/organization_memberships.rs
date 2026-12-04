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

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "single table-driven gRPC contract check for role and manual state RPCs"
)]
// Catches: unspecified or unknown proto enum values defaulting silently,
// non-Owner or absent-target status leaks, `LAST_ORGANIZATION_OWNER` or stale
// etags mapping to the wrong reason, or self-demotion failing to return its
// updated projection.
async fn setting_organization_membership_role_and_state_validates_inputs_and_maps_refusals() {
    let f = Fixture::new().await;
    let db = f.database.database();
    let mut client = f.organization_memberships();
    let owner = f.token(&f.owner, "reef");
    let member = f.token(&f.member, "reef");
    let earlier_uuid = uuid::Uuid::new_v4().to_string();
    let before_refusals = client
        .list_organization_memberships(request(
            management::ListOrganizationMembershipsRequest::default(),
            &owner,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner()
        .memberships;

    for (name, etag, role, expected) in [
        (
            "",
            "1",
            management::OrganizationRole::Owner as i32,
            (tonic::Code::InvalidArgument, "INVALID_ARGUMENT"),
        ),
        (
            "users/member",
            "1",
            management::OrganizationRole::Owner as i32,
            (tonic::Code::InvalidArgument, "INVALID_ARGUMENT"),
        ),
        (
            "organizationMemberships/member/extra",
            "1",
            management::OrganizationRole::Owner as i32,
            (tonic::Code::InvalidArgument, "INVALID_ARGUMENT"),
        ),
        (
            "organizationMemberships/member",
            "",
            management::OrganizationRole::Owner as i32,
            (tonic::Code::InvalidArgument, "INVALID_ARGUMENT"),
        ),
        (
            "organizationMemberships/member",
            "0",
            management::OrganizationRole::Owner as i32,
            (tonic::Code::InvalidArgument, "INVALID_ARGUMENT"),
        ),
        (
            "organizationMemberships/member",
            "1",
            management::OrganizationRole::Unspecified as i32,
            (tonic::Code::InvalidArgument, "INVALID_ARGUMENT"),
        ),
        (
            "organizationMemberships/member",
            "1",
            99,
            (tonic::Code::InvalidArgument, "INVALID_ARGUMENT"),
        ),
        (
            "organizationMemberships/member",
            "2",
            management::OrganizationRole::Owner as i32,
            (tonic::Code::Aborted, "ETAG_MISMATCH"),
        ),
        (
            "organizationMemberships/member",
            earlier_uuid.as_str(),
            management::OrganizationRole::Owner as i32,
            (tonic::Code::Aborted, "ETAG_MISMATCH"),
        ),
        (
            "organizationMemberships/absent",
            "1",
            management::OrganizationRole::Owner as i32,
            (tonic::Code::NotFound, "NOT_FOUND"),
        ),
        (
            "organizationMemberships/owner",
            "1",
            management::OrganizationRole::Member as i32,
            (tonic::Code::FailedPrecondition, "LAST_ORGANIZATION_OWNER"),
        ),
    ] {
        let err = client
            .set_organization_membership_role(request(
                management::SetOrganizationMembershipRoleRequest {
                    name: name.into(),
                    etag: etag.into(),
                    role,
                },
                &owner,
                "reef",
            ))
            .await
            .unwrap_err();
        assert_eq!(
            (err.code(), error_reason(&err).as_str()),
            expected,
            "role({name:?}, {etag:?}, {role})"
        );
    }

    for (name, etag, state, expected) in [
        (
            "",
            "1",
            management::OrganizationMembershipState::Disabled as i32,
            (tonic::Code::InvalidArgument, "INVALID_ARGUMENT"),
        ),
        (
            "organizationMemberships/member",
            "",
            management::OrganizationMembershipState::Disabled as i32,
            (tonic::Code::InvalidArgument, "INVALID_ARGUMENT"),
        ),
        (
            "organizationMemberships/member",
            "1",
            management::OrganizationMembershipState::Unspecified as i32,
            (tonic::Code::InvalidArgument, "INVALID_ARGUMENT"),
        ),
        (
            "organizationMemberships/member",
            "1",
            99,
            (tonic::Code::InvalidArgument, "INVALID_ARGUMENT"),
        ),
        (
            "organizationMemberships/member",
            "2",
            management::OrganizationMembershipState::Disabled as i32,
            (tonic::Code::Aborted, "ETAG_MISMATCH"),
        ),
        (
            "organizationMemberships/member",
            earlier_uuid.as_str(),
            management::OrganizationMembershipState::Disabled as i32,
            (tonic::Code::Aborted, "ETAG_MISMATCH"),
        ),
        (
            "organizationMemberships/absent",
            "1",
            management::OrganizationMembershipState::Disabled as i32,
            (tonic::Code::NotFound, "NOT_FOUND"),
        ),
        (
            "organizationMemberships/owner",
            "1",
            management::OrganizationMembershipState::Disabled as i32,
            (tonic::Code::FailedPrecondition, "LAST_ORGANIZATION_OWNER"),
        ),
    ] {
        let err = client
            .set_organization_membership_enabled(request(
                management::SetOrganizationMembershipEnabledRequest {
                    name: name.into(),
                    etag: etag.into(),
                    state,
                },
                &owner,
                "reef",
            ))
            .await
            .unwrap_err();
        assert_eq!(
            (err.code(), error_reason(&err).as_str()),
            expected,
            "state({name:?}, {etag:?}, {state})"
        );
    }

    // Non-Owners receive PERMISSION_DENIED for both present and absent targets.
    for target in [
        "organizationMemberships/member",
        "organizationMemberships/absent",
    ] {
        let role_err = client
            .set_organization_membership_role(request(
                management::SetOrganizationMembershipRoleRequest {
                    name: target.into(),
                    etag: "1".into(),
                    role: management::OrganizationRole::Owner as i32,
                },
                &member,
                "reef",
            ))
            .await
            .unwrap_err();
        assert_eq!(
            (role_err.code(), error_reason(&role_err).as_str()),
            (tonic::Code::PermissionDenied, "PERMISSION_DENIED"),
            "{target}"
        );
        let state_err = client
            .set_organization_membership_enabled(request(
                management::SetOrganizationMembershipEnabledRequest {
                    name: target.into(),
                    etag: "1".into(),
                    state: management::OrganizationMembershipState::Disabled as i32,
                },
                &member,
                "reef",
            ))
            .await
            .unwrap_err();
        assert_eq!(
            (state_err.code(), error_reason(&state_err).as_str()),
            (tonic::Code::PermissionDenied, "PERMISSION_DENIED"),
            "{target}"
        );
    }
    let after_refusals = client
        .list_organization_memberships(request(
            management::ListOrganizationMembershipsRequest::default(),
            &owner,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner()
        .memberships;
    assert_eq!(
        after_refusals, before_refusals,
        "refused role and state requests must leave stored memberships unchanged"
    );

    // Promote `member` to Owner, then have `owner` self-demote to Member.
    let promoted = client
        .set_organization_membership_role(request(
            management::SetOrganizationMembershipRoleRequest {
                name: "organizationMemberships/member".into(),
                etag: "1".into(),
                role: management::OrganizationRole::Owner as i32,
            },
            &owner,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(promoted.role, management::OrganizationRole::Owner as i32);
    assert_eq!(promoted.etag, "2");
    assert_eq!(promoted.profile.unwrap().user, "users/member");

    let self_demoted = client
        .set_organization_membership_role(request(
            management::SetOrganizationMembershipRoleRequest {
                name: "organizationMemberships/owner".into(),
                etag: "1".into(),
                role: management::OrganizationRole::Member as i32,
            },
            &owner,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        self_demoted.role,
        management::OrganizationRole::Member as i32
    );
    assert_eq!(self_demoted.etag, "2");
    assert_eq!(self_demoted.profile.unwrap().user, "users/owner");

    // Promoted `member` toggles `owner`'s manual state, projecting both flags.
    let disabled = client
        .set_organization_membership_enabled(request(
            management::SetOrganizationMembershipEnabledRequest {
                name: "organizationMemberships/owner".into(),
                etag: self_demoted.etag,
                state: management::OrganizationMembershipState::Disabled as i32,
            },
            &member,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(!disabled.enabled);
    assert_eq!(disabled.manually_disabled, Some(true));
    assert_eq!(disabled.upstream_disabled, Some(false));

    let restored = client
        .set_organization_membership_enabled(request(
            management::SetOrganizationMembershipEnabledRequest {
                name: "organizationMemberships/owner".into(),
                etag: disabled.etag,
                state: management::OrganizationMembershipState::Enabled as i32,
            },
            &member,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(restored.enabled);
    assert_eq!(restored.manually_disabled, Some(false));
    assert_eq!(restored.upstream_disabled, Some(false));

    let disabled_again = client
        .set_organization_membership_enabled(request(
            management::SetOrganizationMembershipEnabledRequest {
                name: "organizationMemberships/owner".into(),
                etag: restored.etag,
                state: management::OrganizationMembershipState::Disabled as i32,
            },
            &member,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(!disabled_again.enabled);
    let upstream = set_upstream(&db, f.owner.user_id(), true, 10).await;
    let manual_cleared = client
        .set_organization_membership_enabled(request(
            management::SetOrganizationMembershipEnabledRequest {
                name: "organizationMemberships/owner".into(),
                etag: upstream.version.to_string(),
                state: management::OrganizationMembershipState::Enabled as i32,
            },
            &member,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(!manual_cleared.enabled);
    assert_eq!(manual_cleared.manually_disabled, Some(false));
    assert_eq!(manual_cleared.upstream_disabled, Some(true));
}

async fn provision_oidc_member(
    directory: &coral_auth::UserDirectory,
    subject: &str,
    name: &str,
    at: i64,
) -> UserId {
    match directory
        .provision_login(coral_auth::VerifiedLogin::oidc(
            "https://issuer.test",
            subject,
            Some(name),
            coral_db::UnixNanos::new(at),
        ))
        .await
        .unwrap()
    {
        coral_auth::LoginProvisioning::Provisioned(id) => id,
        other => panic!("expected provisioned OIDC user, got {other:?}"),
    }
}

async fn arrange_directory_combinations(
    f: &Fixture,
    hash: &coral_auth::sign_in_credentials::PasswordHash,
) -> [(String, (Option<bool>, Option<bool>)); 5] {
    let db = f.database.database();
    let directory = coral_auth::UserDirectory::new(db.clone());
    let credentialed = directory
        .create_from_email(
            &change(&f.owner),
            &RequestId::generate(),
            "credential@example.test",
            coral_workspace::EmailAdmission::On,
        )
        .await
        .unwrap();
    let oidc_user = provision_oidc_member(&directory, "oidc-sub", "Oidc", 2).await;
    let both_user = provision_oidc_member(&directory, "both-sub", "Both", 3).await;
    let mut tx = db.begin().await.unwrap();
    for user in [credentialed.user_id(), &both_user] {
        coral_auth::sign_in_credentials::set_in_transaction(
            &mut tx,
            user,
            hash,
            coral_db::UnixNanos::new(4),
        )
        .await
        .unwrap();
    }
    tx.commit().await.unwrap();
    [
        (
            format!("organizationMemberships/{}", f.owner.user_id()),
            (Some(false), Some(false)),
        ),
        (
            format!("organizationMemberships/{}", f.member.user_id()),
            (Some(false), Some(false)),
        ),
        (
            format!("organizationMemberships/{}", credentialed.user_id()),
            (Some(true), Some(false)),
        ),
        (
            format!("organizationMemberships/{oidc_user}"),
            (Some(false), Some(true)),
        ),
        (
            format!("organizationMemberships/{both_user}"),
            (Some(true), Some(true)),
        ),
    ]
}

async fn assert_member_workspace_invite_mode(f: &Fixture, member_token: &str, expected_mode: i32) {
    let mut ws = f.workspace_service();
    let got = ws
        .get_workspace(request(
            management::GetWorkspaceRequest {
                name: format!("workspaces/{}", f.workspace.id()),
            },
            member_token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(got.invite_mode, expected_mode);

    let member_workspaces = ws
        .list_workspaces(request(
            management::ListWorkspacesRequest::default(),
            member_token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        member_workspaces.workspaces.first().unwrap().invite_mode,
        expected_mode
    );
}

// Catches: `invite_mode`, `can_change_email`, `has_sign_in_credential`, or
// `has_user_identifier` projecting the wrong wire value in any deployment mode,
// ordinary enabled Organization Members not seeing `invite_mode` on `Workspace`,
// or `ListOrganizationMemberships` opening to non-Owners.
#[tokio::test]
async fn people_management_capabilities_and_member_flags_project_across_invite_modes() {
    let hash = coral_auth::sign_in_credentials::NewPassword::parse("correct horse battery")
        .unwrap()
        .hash()
        .await
        .unwrap();
    for (configured, expected_mode, expected_can_change_email) in [
        (
            coral_workspace::InviteMode::None,
            management::InviteMode::None as i32,
            false,
        ),
        (
            coral_workspace::InviteMode::CredentialLink,
            management::InviteMode::CredentialLink as i32,
            true,
        ),
        (
            coral_workspace::InviteMode::IdentityProvider,
            management::InviteMode::IdentityProvider as i32,
            false,
        ),
    ] {
        let f = Fixture::with_invite_mode(configured).await;
        let expected_members = arrange_directory_combinations(&f, &hash).await;
        let owner = f.token(&f.owner, "reef");
        let member = f.token(&f.member, "reef");
        let mut org = f.organization_memberships();

        let denied = org
            .list_organization_memberships(request(
                management::ListOrganizationMembershipsRequest::default(),
                &member,
                "reef",
            ))
            .await
            .unwrap_err();
        assert_eq!(
            (denied.code(), error_reason(&denied).as_str()),
            DENIED,
            "{configured:?}"
        );

        let own = org
            .get_current_organization_membership(request(
                management::GetCurrentOrganizationMembershipRequest::default(),
                &member,
                "reef",
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(own.has_sign_in_credential, None, "{configured:?}");
        assert_eq!(own.has_user_identifier, None, "{configured:?}");

        let listed = org
            .list_organization_memberships(request(
                management::ListOrganizationMembershipsRequest::default(),
                &owner,
                "reef",
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(listed.invite_mode, expected_mode, "{configured:?}");
        assert_eq!(
            listed.can_change_email, expected_can_change_email,
            "{configured:?}"
        );
        assert_eq!(
            listed.memberships.len(),
            expected_members.len(),
            "{configured:?}"
        );
        let by_name: std::collections::HashMap<_, _> = listed
            .memberships
            .iter()
            .map(|m| {
                (
                    m.name.as_str(),
                    (m.has_sign_in_credential, m.has_user_identifier),
                )
            })
            .collect();
        for (name, expected_flags) in &expected_members {
            assert_eq!(
                by_name.get(name.as_str()).copied(),
                Some(*expected_flags),
                "{configured:?} {name}"
            );
        }

        assert_member_workspace_invite_mode(&f, &member, expected_mode).await;
    }
}
