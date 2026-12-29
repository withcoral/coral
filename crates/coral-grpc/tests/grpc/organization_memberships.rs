use super::*;

/// coral-workspace and coral-administration own who may inspect and remove
/// members, the last Owner, and rejoin revisions
/// (`only_current_organization_owners_can_inspect_members_for_removal`,
/// `concurrent_administration_cannot_remove_the_last_enabled_owner`,
/// `organization_rejoin_tests.rs`). This checks the membership projection,
/// the removal RPC, and one denial.
#[tokio::test]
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
    assert_eq!(own.profile.unwrap().user, "users/member");

    // Project `upstream_disabled` through `ListOrganizationMemberships`.
    coral_test_support::set_upstream_disabled(&db, f.member.user_id(), true).await;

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

    // Re-enable `member` so `member` can authenticate and receive the non-Owner denial below.
    let restored = coral_test_support::set_upstream_disabled(&db, f.member.user_id(), false).await;
    let target_name = target.name.clone();
    let target_etag = restored.version.to_string();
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
    reason = "single table-driven gRPC contract check for role updates and retired manual state RPC"
)]
// Catches: unspecified or unknown proto enum values defaulting silently,
// non-Owner or absent-target status leaks, `LAST_ORGANIZATION_OWNER` or stale
// etags mapping to the wrong reason, self-demotion failing to return its
// updated projection, or `SetOrganizationMembershipEnabled` still being served.
async fn setting_organization_membership_role_validates_inputs_and_maps_refusals() {
    let f = Fixture::new().await;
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
    }

    // Retired SetOrganizationMembershipEnabled RPC returns UNIMPLEMENTED.
    let mut raw = tonic::client::Grpc::new(f.channel.clone());
    raw.ready().await.unwrap();
    let retired_err = raw
        .unary::<(), (), _>(
            request((), &owner, "reef"),
            tonic::codegen::http::uri::PathAndQuery::from_static(
                "/coral.management.v1.OrganizationMembershipService/SetOrganizationMembershipEnabled",
            ),
            tonic_prost::ProstCodec::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(retired_err.code(), tonic::Code::Unimplemented);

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
        "refused role requests must leave stored memberships unchanged"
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
        .unwrap()
        .membership;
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

async fn assert_member_workspace_invite_capabilities(
    f: &Fixture,
    member_token: &str,
    expected_mode: i32,
    expected_can_resend: bool,
) {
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
    assert_eq!(got.can_resend_invitation, Some(expected_can_resend));

    let member_workspaces = ws
        .list_workspaces(request(
            management::ListWorkspacesRequest::default(),
            member_token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    let listed = member_workspaces.workspaces.first().unwrap();
    assert_eq!(listed.invite_mode, expected_mode);
    assert_eq!(listed.can_resend_invitation, Some(expected_can_resend));
}

async fn assert_zero_workspace_member_invite_mode(
    f: &Fixture,
    membership_name: &str,
    expected_mode: i32,
) {
    let user_id = membership_name
        .strip_prefix("organizationMemberships/")
        .unwrap();
    let user = AuthenticatedUser::organization_member(
        UserId::parse(user_id).unwrap(),
        coral_workspace::OrganizationRole::Member,
    );
    let token = f.token(&user, "reef");
    let workspaces = f
        .workspace_service()
        .list_workspaces(request(
            management::ListWorkspacesRequest::default(),
            &token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(workspaces.workspaces, Vec::new());
    let own = f
        .organization_memberships()
        .get_current_organization_membership(request(
            management::GetCurrentOrganizationMembershipRequest::default(),
            &token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(own.invite_mode, expected_mode);
}

// Catches: `invite_mode`, `can_change_email`, `has_sign_in_credential`, or
// `has_user_identifier` projecting the wrong wire value in any deployment mode,
// ordinary or 0-workspace Organization Members not seeing `invite_mode` on
// `OrganizationMembership` or `Workspace`, or `ListOrganizationMemberships`
// opening to non-Owners.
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
        assert_eq!(own.invite_mode, expected_mode, "{configured:?}");
        let [_, _, (credentialed, _), ..] = &expected_members;
        assert_zero_workspace_member_invite_mode(&f, credentialed, expected_mode).await;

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
        assert!(!listed.can_resend_invitation, "{configured:?}");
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

        assert_member_workspace_invite_capabilities(&f, &member, expected_mode, false).await;
    }
}

type MembershipClient =
    management::organization_membership_service_client::OrganizationMembershipServiceClient<
        Channel,
    >;

async fn current_memberships(
    org: &mut MembershipClient,
    token: &str,
) -> Vec<management::OrganizationMembership> {
    org.list_organization_memberships(request(
        management::ListOrganizationMembershipsRequest::default(),
        token,
        "reef",
    ))
    .await
    .unwrap()
    .into_inner()
    .memberships
}

// Catches: looking up directory status for other lists, linking an identity
// for display, or failing the Members page against an older Control Plane.
#[tokio::test]
async fn cloud_members_list_uses_directory_status_only_when_requested_and_available() {
    use coral_edition::{EditionCheck, test_fixtures::SwitchedEdition};
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers};
    let server = MockServer::start().await;
    let f = Fixture::from_options(FixtureOptions {
        invite_mode: coral_workspace::InviteMode::IdentityProvider,
        cloud_boot: Some(CloudFixtureBoot {
            url: coral_outbound::EndpointUrl::<coral_outbound::Configured>::parse(&format!(
                "{}/internal/v1/cell",
                server.uri()
            ))
            .unwrap(),
            token: coral_cloud::CloudToken::new(zeroize::Zeroizing::new(DIRECTORY_TOKEN.into()))
                .unwrap(),
            edition_check: EditionCheck::new(Arc::new(SwitchedEdition::default())),
            human_interface: url::Url::parse("https://acme.example.test").unwrap(),
        }),
        ..FixtureOptions::default()
    })
    .await;
    let owner = f.token(&f.owner, "reef");
    let mut org = f.organization_memberships();
    let invited = invite_call(
        &mut org,
        &owner,
        "ada@example.test",
        &uuid::Uuid::new_v4().to_string(),
    )
    .await
    .unwrap();
    let local = current_memberships(&mut org, &owner).await;
    assert!(local.iter().all(|m| m.active_in_directory.is_none()));
    assert!(server.received_requests().await.unwrap().is_empty());

    Mock::given(matchers::method("GET"))
        .and(matchers::path("/internal/v1/cell/memberships/active"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "emails": ["ada@example.test"], "after": null
        })))
        .up_to_n_times(1)
        .expect(1)
        .mount(&server)
        .await;
    // The second request sees the 404 from an older Control Plane.
    for expected in [Some(true), None] {
        let response = org
            .list_organization_memberships(request(
                management::ListOrganizationMembershipsRequest {
                    include_directory_status: true,
                    ..Default::default()
                },
                &owner,
                "reef",
            ))
            .await
            .unwrap()
            .into_inner();
        let ada = response
            .memberships
            .iter()
            .find(|m| m.name == invited.name)
            .unwrap();
        assert_eq!(ada.active_in_directory, expected);
        assert_eq!(ada.has_user_identifier, Some(false));
        assert!(response.memberships.iter().any(|member| {
            member.name != invited.name && member.active_in_directory == expected.map(|_| false)
        }));
    }
}

// Catches: `InviteOrganizationMember` omitting the trimmed profile or directory
// flags on the created `OrganizationMembership`, setting `credential_link` in
// `identity_provider` mode, omitting or failing to store a 7-day consumable
// `credential_link` in `credential_link` mode, or diverging from
// `ListOrganizationMemberships`.
#[tokio::test]
async fn inviting_an_organization_member_projects_membership_and_mode_specific_credential_link() {
    for mode in [
        coral_workspace::InviteMode::IdentityProvider,
        coral_workspace::InviteMode::CredentialLink,
    ] {
        let f = Fixture::with_invite_mode(mode).await;
        let owner = f.token(&f.owner, "reef");
        let mut org = f.organization_memberships();

        let response = org
            .invite_organization_member(request(
                management::InviteOrganizationMemberRequest {
                    email: "  Ada@Example.test ".into(),
                    request_id: uuid::Uuid::new_v4().to_string(),
                },
                &owner,
                "reef",
            ))
            .await
            .unwrap()
            .into_inner();
        let created = response.membership.expect("created membership");
        let user_id = created
            .name
            .strip_prefix("organizationMemberships/")
            .expect("canonical membership name");
        assert_ne!(user_id, "", "{mode:?}");
        assert_eq!(created.role, management::OrganizationRole::Member as i32);
        assert!(created.enabled);
        assert_eq!(created.etag, "1");
        assert_eq!(created.upstream_disabled, Some(false));
        assert_eq!(created.has_sign_in_credential, Some(false));
        assert_eq!(created.has_user_identifier, Some(false));
        assert_eq!(
            created.profile,
            Some(management::UserProfile {
                user: format!("users/{user_id}"),
                display_name: String::new(),
                email: "Ada@Example.test".into(),
                local: false,
            })
        );
        assert!(
            current_memberships(&mut org, &owner)
                .await
                .contains(&created),
            "{mode:?}"
        );

        match mode {
            coral_workspace::InviteMode::IdentityProvider => {
                assert_eq!(response.credential_link, None);
            }
            coral_workspace::InviteMode::CredentialLink => {
                let link = response
                    .credential_link
                    .expect("one-time Credential Link in credential_link mode");
                assert_credential_link_url(&link);
            }
            coral_workspace::InviteMode::None => unreachable!(),
        }
    }
}

// Catches: `InviteOrganizationMember` admitting email invitations when
// `invite_mode` is `none`, leaking `NOT_ALLOWED_BY_SIGN_IN` to non-Owners
// before checking Owner authority, or mutating stored memberships on a refused
// invite.
#[tokio::test]
async fn inviting_an_organization_member_enforces_owner_authority_and_invite_mode() {
    for mode in [
        coral_workspace::InviteMode::None,
        coral_workspace::InviteMode::CredentialLink,
        coral_workspace::InviteMode::IdentityProvider,
    ] {
        let f = Fixture::with_invite_mode(mode).await;
        let owner = f.token(&f.owner, "reef");
        let member = f.token(&f.member, "reef");
        let mut org = f.organization_memberships();
        let before = current_memberships(&mut org, &owner).await;

        let denied = org
            .invite_organization_member(request(
                management::InviteOrganizationMemberRequest {
                    email: "non-owner@example.test".into(),
                    request_id: uuid::Uuid::new_v4().to_string(),
                },
                &member,
                "reef",
            ))
            .await
            .unwrap_err();
        assert_eq!(
            (denied.code(), error_reason(&denied).as_str()),
            DENIED,
            "{mode:?}"
        );

        if mode == coral_workspace::InviteMode::None {
            let refused = org
                .invite_organization_member(request(
                    management::InviteOrganizationMemberRequest {
                        email: "ada@example.test".into(),
                        request_id: uuid::Uuid::new_v4().to_string(),
                    },
                    &owner,
                    "reef",
                ))
                .await
                .unwrap_err();
            assert_eq!(
                (refused.code(), error_reason(&refused).as_str()),
                (tonic::Code::FailedPrecondition, "NOT_ALLOWED_BY_SIGN_IN"),
                "{mode:?}"
            );
        }

        assert_eq!(
            current_memberships(&mut org, &owner).await,
            before,
            "{mode:?}"
        );
    }
}

// Catches: `InviteOrganizationMember` accepting a malformed `email`, replaying
// a committed `request_id`, omitting the holder's `membership` from
// `EMAIL_HELD` `ErrorInfo` metadata, or mutating stored memberships on a
// refusal.
#[tokio::test]
async fn inviting_an_organization_member_maps_validation_replay_and_held_email_refusals() {
    for mode in [
        coral_workspace::InviteMode::IdentityProvider,
        coral_workspace::InviteMode::CredentialLink,
    ] {
        let f = Fixture::with_invite_mode(mode).await;
        let owner = f.token(&f.owner, "reef");
        let mut org = f.organization_memberships();
        let invite = async |email: &str, request_id: &str| {
            f.organization_memberships()
                .invite_organization_member(request(
                    management::InviteOrganizationMemberRequest {
                        email: email.into(),
                        request_id: request_id.into(),
                    },
                    &owner,
                    "reef",
                ))
                .await
        };

        let first_request = uuid::Uuid::new_v4().to_string();
        let invited = invite("Ada@Example.test", &first_request)
            .await
            .unwrap()
            .into_inner()
            .membership
            .unwrap();
        let before = current_memberships(&mut org, &owner).await;

        let fresh_request = uuid::Uuid::new_v4().to_string();
        for (label, email, request_id, expected) in [
            (
                "malformed email",
                "bea.example.test",
                fresh_request.as_str(),
                INVALID,
            ),
            (
                "replayed request_id",
                "bea@example.test",
                first_request.as_str(),
                (tonic::Code::FailedPrecondition, "REQUEST_ALREADY_APPLIED"),
            ),
        ] {
            let err = invite(email, request_id).await.unwrap_err();
            assert_eq!(
                (err.code(), error_reason(&err).as_str()),
                expected,
                "{mode:?} {label}"
            );
        }

        let held = invite(" ada@EXAMPLE.test ", &uuid::Uuid::new_v4().to_string())
            .await
            .unwrap_err();
        let info = error_info(&held);
        assert_eq!(
            (held.code(), info.reason.as_str()),
            (tonic::Code::AlreadyExists, "EMAIL_HELD"),
            "{mode:?}"
        );
        assert_eq!(
            info.metadata.get("membership").map(String::as_str),
            Some(invited.name.as_str()),
            "{mode:?}"
        );
        assert_eq!(
            current_memberships(&mut org, &owner).await,
            before,
            "{mode:?}"
        );
    }
}

const DIRECTORY_TOKEN: &str = "dir-bearer-token-canary-0123456789";

fn test_directory_hook(url: &str) -> coral_administration::DirectoryHook {
    let policy =
        DestinationPolicy::default().with_loopback(coral_outbound::NetworkAccess::HttpAndHttps);
    let endpoint = coral_outbound::EndpointUrl::<coral_outbound::Configured>::parse(url).unwrap();
    coral_administration::DirectoryHook::new(
        policy,
        endpoint,
        coral_administration::DirectoryToken::new(zeroize::Zeroizing::new(
            DIRECTORY_TOKEN.to_owned(),
        ))
        .unwrap(),
    )
    .unwrap()
}

async fn invite_call(
    org: &mut MembershipClient,
    token: &str,
    email: &str,
    request_id: &str,
) -> Result<management::OrganizationMembership, tonic::Status> {
    org.invite_organization_member(request(
        management::InviteOrganizationMemberRequest {
            email: email.into(),
            request_id: request_id.into(),
        },
        token,
        "reef",
    ))
    .await
    .map(|resp| resp.into_inner().membership.unwrap())
}

async fn resend_call(
    org: &mut MembershipClient,
    token: &str,
    name: &str,
    request_id: &str,
) -> Result<(), tonic::Status> {
    org.resend_organization_member_invitation(request(
        management::ResendOrganizationMemberInvitationRequest {
            name: name.into(),
            request_id: request_id.into(),
        },
        token,
        "reef",
    ))
    .await
    .map(drop)
}

/// `coral-administration::tests::people_directory` owns precheck ordering,
/// payload shapes, replay protection, and rollback rules. These two tests check
/// the gRPC adapter contract: `can_resend_invitation` projection, wire-field
/// validation on `ResendOrganizationMemberInvitation`, and `PeopleError` status
/// mapping without echoing untrusted response text.
async fn assert_can_resend_invitation(
    f: &Fixture,
    owner_token: &str,
    member_token: &str,
    expected: bool,
) {
    let mut org = f.organization_memberships();
    let listed = org
        .list_organization_memberships(request(
            management::ListOrganizationMembershipsRequest::default(),
            owner_token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(listed.can_resend_invitation, expected);
    assert_member_workspace_invite_capabilities(
        f,
        member_token,
        management::InviteMode::IdentityProvider as i32,
        expected,
    )
    .await;
}

async fn assert_unjoined_state_filter(
    org: &mut MembershipClient,
    owner_token: &str,
    member_name: &str,
    expected: management::OrganizationMemberState,
    empty: management::OrganizationMemberState,
) {
    let matching = org
        .list_organization_memberships(request(
            management::ListOrganizationMembershipsRequest {
                order_by: management::OrganizationMembershipOrder::StateAsc as i32,
                state: expected as i32,
                ..Default::default()
            },
            owner_token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner()
        .memberships;
    assert!(
        matching.iter().any(|m| m.name == member_name),
        "expected {member_name} under {expected:?}"
    );
    let non_matching = org
        .list_organization_memberships(request(
            management::ListOrganizationMembershipsRequest {
                order_by: management::OrganizationMembershipOrder::StateAsc as i32,
                state: empty as i32,
                ..Default::default()
            },
            owner_token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner()
        .memberships;
    assert!(
        non_matching.is_empty(),
        "expected no members under {empty:?}, got {non_matching:?}"
    );
}

// Catches: `can_resend_invitation` misprojecting whether `[auth.directory]` is
// configured on Organization or Workspace views, `ListOrganizationMemberships`
// filtering plain identity-provider unjoined Members as `Invited` instead of
// `NotJoined`, or `ResendOrganizationMemberInvitation` accepting malformed
// wire `name` or `request_id` values.
#[tokio::test]
async fn resend_organization_member_invitation_validates_wire_inputs_and_projects_capability() {
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

    let without_hook =
        Fixture::with_invite_mode(coral_workspace::InviteMode::IdentityProvider).await;
    let owner_no_hook = without_hook.token(&without_hook.owner, "reef");
    let member_no_hook = without_hook.token(&without_hook.member, "reef");
    assert_can_resend_invitation(&without_hook, &owner_no_hook, &member_no_hook, false).await;
    let mut org_no_hook = without_hook.organization_memberships();
    let invited_no_hook = invite_call(
        &mut org_no_hook,
        &owner_no_hook,
        "ada@example.test",
        &uuid::Uuid::new_v4().to_string(),
    )
    .await
    .unwrap();
    assert_unjoined_state_filter(
        &mut org_no_hook,
        &owner_no_hook,
        &invited_no_hook.name,
        management::OrganizationMemberState::NotJoined,
        management::OrganizationMemberState::Invited,
    )
    .await;
    for (token, expected) in [
        (member_no_hook.as_str(), DENIED),
        (
            owner_no_hook.as_str(),
            (tonic::Code::FailedPrecondition, "NOT_ALLOWED_BY_SIGN_IN"),
        ),
    ] {
        let err = resend_call(
            &mut org_no_hook,
            token,
            &invited_no_hook.name,
            &uuid::Uuid::new_v4().to_string(),
        )
        .await
        .unwrap_err();
        assert_eq!((err.code(), error_reason(&err).as_str()), expected);
    }

    let directory = MockServer::start().await;
    let f = Fixture::with_directory_hook(test_directory_hook(&format!(
        "{}/v1/directory",
        directory.uri()
    )))
    .await;
    let owner = f.token(&f.owner, "reef");
    let member = f.token(&f.member, "reef");
    assert_can_resend_invitation(&f, &owner, &member, true).await;
    let mut org = f.organization_memberships();

    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(2)
        .mount(&directory)
        .await;
    let invited = invite_call(
        &mut org,
        &owner,
        "pending@x.test",
        &uuid::Uuid::new_v4().to_string(),
    )
    .await
    .unwrap();
    assert_unjoined_state_filter(
        &mut org,
        &owner,
        &invited.name,
        management::OrganizationMemberState::Invited,
        management::OrganizationMemberState::NotJoined,
    )
    .await;
    let valid_req = uuid::Uuid::new_v4().to_string();
    for (name, req_id) in [
        ("users/pending", valid_req.as_str()),
        (invited.name.as_str(), "not-a-uuid"),
    ] {
        let err = resend_call(&mut org, &owner, name, req_id)
            .await
            .unwrap_err();
        assert_eq!((err.code(), error_reason(&err).as_str()), INVALID);
    }
    resend_call(&mut org, &owner, &invited.name, &valid_req)
        .await
        .unwrap();
    directory.verify().await;
}

// Catches: `people_error` mis-mapping directory `429`/`400`/`409`/`401`/`5xx`
// or `NotPendingInvitation` to gRPC codes/reasons, or leaking untrusted hook
// body text or bearer tokens into `tonic::Status`.
#[tokio::test]
async fn directory_hook_maps_people_errors_to_grpc_statuses_without_echoing_untrusted_text() {
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

    let directory = MockServer::start().await;
    let f = Fixture::with_directory_hook(test_directory_hook(&format!(
        "{}/v1/directory",
        directory.uri()
    )))
    .await;
    let owner = f.token(&f.owner, "reef");
    let mut org = f.organization_memberships();
    let req_id = uuid::Uuid::new_v4().to_string();

    for (http_status, expected) in [
        (
            429,
            (tonic::Code::ResourceExhausted, "DIRECTORY_RATE_LIMITED"),
        ),
        (400, INVALID),
        (
            409,
            (tonic::Code::FailedPrecondition, "FAILED_PRECONDITION"),
        ),
        (401, (tonic::Code::Unavailable, "UNAVAILABLE")),
        (503, (tonic::Code::Unavailable, "UNAVAILABLE")),
    ] {
        directory.reset().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(http_status)
                    .set_body_json(serde_json::json!({ "detail": "untrusted-canary-body" })),
            )
            .expect(1)
            .mount(&directory)
            .await;
        let err = invite_call(&mut org, &owner, "ada@example.test", &req_id)
            .await
            .unwrap_err();
        assert_eq!(
            (err.code(), error_reason(&err).as_str()),
            expected,
            "status {http_status}"
        );
        assert!(!err.message().contains("untrusted-canary-body"));
        assert!(!err.message().contains(DIRECTORY_TOKEN));
    }

    let joined = provision_oidc_member(
        &coral_auth::UserDirectory::new(f.database.database()),
        "sub-joined",
        "Joined",
        10,
    )
    .await;
    let not_pending = resend_call(
        &mut org,
        &owner,
        &format!("organizationMemberships/{joined}"),
        &uuid::Uuid::new_v4().to_string(),
    )
    .await
    .unwrap_err();
    assert_eq!(
        (not_pending.code(), error_reason(&not_pending).as_str()),
        (tonic::Code::FailedPrecondition, "FAILED_PRECONDITION")
    );
}

/// Asserts that `link` is a canonical Credential Link URL for the test fixture's
/// auth origin (`https://auth.example.test/credential-link?value=coral_cl_...`)
/// and returns its raw `value` query parameter.
fn assert_credential_link_url(link: &str) -> String {
    let parsed = url::Url::parse(link).expect("Credential Link must be a URL");
    assert_eq!(
        parsed.origin().ascii_serialization(),
        "https://auth.example.test",
        "{link}"
    );
    assert_eq!(
        parsed.path(),
        coral_auth::credential_links::CREDENTIAL_LINK_PATH,
        "{link}"
    );
    let pairs: Vec<(String, String)> = parsed.query_pairs().into_owned().collect();
    let [(key, value)] = pairs.as_slice() else {
        panic!("expected only value query param: {link}");
    };
    assert_eq!(key, "value", "{link}");
    assert!(value.starts_with("coral_cl_"), "{link}");
    value.clone()
}

async fn make_link_call(
    org: &mut MembershipClient,
    token: &str,
    name: &str,
    request_id: &str,
) -> Result<String, tonic::Status> {
    org.make_credential_link(request(
        management::MakeCredentialLinkRequest {
            name: name.into(),
            request_id: request_id.into(),
        },
        token,
        "reef",
    ))
    .await
    .map(|resp| resp.into_inner().credential_link)
}

async fn change_email_call(
    org: &mut MembershipClient,
    token: &str,
    name: &str,
    etag: &str,
    email: &str,
) -> Result<management::OrganizationMembership, tonic::Status> {
    org.change_email(request(
        management::ChangeEmailRequest {
            name: name.into(),
            etag: etag.into(),
            email: email.into(),
        },
        token,
        "reef",
    ))
    .await
    .map(tonic::Response::into_inner)
}

async fn set_name_call(
    org: &mut MembershipClient,
    token: &str,
    display_name: &str,
) -> Result<management::OrganizationMembership, tonic::Status> {
    org.set_current_user_profile_name(request(
        management::SetCurrentUserProfileNameRequest {
            display_name: display_name.into(),
        },
        token,
        "reef",
    ))
    .await
    .map(tonic::Response::into_inner)
}

fn local_reef_request<T>(msg: T) -> tonic::Request<T> {
    let mut r = tonic::Request::new(msg);
    r.metadata_mut()
        .insert("coral-audience", "reef".parse().unwrap());
    r
}

async fn local_organization_memberships() -> (Fixture, MembershipClient) {
    let local = Fixture::with_session_auth(false).await;
    OrganizationModule::new(local.database.database())
        .provision_login(&change(&coral_workspace::local_organization_owner()))
        .await
        .unwrap();
    let client = local.organization_memberships();
    (local, client)
}

// Catches: `MakeCredentialLink` allowing non-Owners or local mode, mis-mapping
// `InviteMode::CredentialLink` vs post-IdP-move recovery, failing to map
// invalid resource/absent-member/replay statuses, mutating memberships on a
// refusal, or leaking Credential Link values into gRPC spans.
#[tokio::test]
async fn make_credential_link_enforces_modes_and_maps_refusals() {
    const NOT_ALLOWED: (tonic::Code, &str) =
        (tonic::Code::FailedPrecondition, "NOT_ALLOWED_BY_SIGN_IN");
    let capture = coral_telemetry::testing::process_spans();
    let pw_hash = coral_auth::sign_in_credentials::NewPassword::parse("correct horse battery")
        .unwrap()
        .hash()
        .await
        .unwrap();
    let fresh = || uuid::Uuid::new_v4().to_string();

    for mode in [
        coral_workspace::InviteMode::None,
        coral_workspace::InviteMode::IdentityProvider,
        coral_workspace::InviteMode::CredentialLink,
    ] {
        let f = Fixture::with_invite_mode(mode).await;
        let [_, (uncredentialed, _), (credentialed, _), (oidc_only, _), _] =
            &arrange_directory_combinations(&f, &pw_hash).await;
        let (owner, member) = (f.token(&f.owner, "reef"), f.token(&f.member, "reef"));
        let mut org = f.organization_memberships();
        let before = current_memberships(&mut org, &owner).await;

        let denied = make_link_call(&mut org, &member, uncredentialed, &fresh())
            .await
            .unwrap_err();
        assert_eq!((denied.code(), error_reason(&denied).as_str()), DENIED);

        if mode != coral_workspace::InviteMode::CredentialLink {
            for target in [uncredentialed.as_str(), oidc_only.as_str()] {
                let err = make_link_call(&mut org, &owner, target, &fresh())
                    .await
                    .unwrap_err();
                assert_eq!((err.code(), error_reason(&err).as_str()), NOT_ALLOWED);
            }
            assert_eq!(current_memberships(&mut org, &owner).await, before);
            let recovery = make_link_call(&mut org, &owner, credentialed, &fresh())
                .await
                .unwrap();
            assert_credential_link_url(&recovery);
            continue;
        }

        let id = fresh();
        for (target, req_id, expected) in [
            ("users/member", id.as_str(), INVALID),
            ("organizationMemberships/absent", id.as_str(), NOT_FOUND),
            (oidc_only.as_str(), id.as_str(), NOT_ALLOWED),
        ] {
            let err = make_link_call(&mut org, &owner, target, req_id)
                .await
                .unwrap_err();
            assert_eq!((err.code(), error_reason(&err).as_str()), expected);
        }
        assert_eq!(current_memberships(&mut org, &owner).await, before);

        let uncred_link = make_link_call(&mut org, &owner, uncredentialed, &id)
            .await
            .unwrap();
        let uncred_secret = assert_credential_link_url(&uncred_link);
        let replay = make_link_call(&mut org, &owner, uncredentialed, &id)
            .await
            .unwrap_err();
        assert_eq!(
            (replay.code(), error_reason(&replay).as_str()),
            (tonic::Code::FailedPrecondition, "REQUEST_ALREADY_APPLIED")
        );

        let invited = org
            .invite_organization_member(request(
                management::InviteOrganizationMemberRequest {
                    email: "secret-check@example.test".into(),
                    request_id: fresh(),
                },
                &owner,
                "reef",
            ))
            .await
            .unwrap()
            .into_inner();
        let invite_link = invited.credential_link.unwrap();
        let invite_secret = assert_credential_link_url(&invite_link);
        let span_dump = format!("{:?}", capture.finished());
        for secret in [
            uncred_link.as_str(),
            uncred_secret.as_str(),
            invite_link.as_str(),
            invite_secret.as_str(),
            "coral_cl_",
        ] {
            assert!(!span_dump.contains(secret), "{secret} leaked in gRPC spans");
        }
    }

    let (_local, mut local_org) = local_organization_memberships().await;
    let local_err = local_org
        .make_credential_link(local_reef_request(management::MakeCredentialLinkRequest {
            name: "organizationMemberships/member".into(),
            request_id: fresh(),
        }))
        .await
        .unwrap_err();
    assert_eq!(
        (local_err.code(), error_reason(&local_err).as_str()),
        NOT_ALLOWED
    );
}

// Catches: an unparseable or non-HTTP(S) auth issuer returning a bare token or
// mutating memberships or Credential Links before failing closed with INTERNAL.
#[tokio::test]
async fn credential_link_rpcs_fail_closed_when_auth_issuer_is_not_an_http_url() {
    use coral_auth::credential_links::{CredentialLinkEligibility, inspect, invite};

    let fresh = || uuid::Uuid::new_v4().to_string();
    for bad_issuer in ["not-a-url", "urn:coral:test"] {
        let f = Fixture::from_options(FixtureOptions {
            issuer: bad_issuer,
            invite_mode: coral_workspace::InviteMode::CredentialLink,
            ..FixtureOptions::default()
        })
        .await;
        let owner = f.token(&f.owner, "reef");
        let mut org = f.organization_memberships();
        let (invited_member, existing_link) = invite(
            &f.database.database(),
            &ChangeContext::new(f.owner.clone(), f.clock.now(), TraceId::current_or_new()),
            &RequestId::parse(&fresh()).unwrap(),
            "existing-link@example.test",
        )
        .await
        .unwrap();
        let target_name = format!(
            "organizationMemberships/{}",
            invited_member.membership.user_id()
        );
        let before = current_memberships(&mut org, &owner).await;

        let invite_err = org
            .invite_organization_member(request(
                management::InviteOrganizationMemberRequest {
                    email: "bad-issuer@example.test".into(),
                    request_id: fresh(),
                },
                &owner,
                "reef",
            ))
            .await
            .unwrap_err();
        assert_eq!(
            (invite_err.code(), error_reason(&invite_err).as_str()),
            (tonic::Code::Internal, "INTERNAL"),
            "{bad_issuer}"
        );
        let make_err = make_link_call(&mut org, &owner, &target_name, &fresh())
            .await
            .unwrap_err();
        assert_eq!(
            (make_err.code(), error_reason(&make_err).as_str()),
            (tonic::Code::Internal, "INTERNAL"),
            "{bad_issuer}"
        );
        assert_eq!(current_memberships(&mut org, &owner).await, before);
        let still_live = inspect(
            &f.database.database(),
            existing_link.value.expose(),
            CredentialLinkEligibility::AnyMember,
            f.clock.now(),
        )
        .await
        .unwrap();
        assert_eq!(
            still_live.email.as_deref(),
            Some("existing-link@example.test"),
            "{bad_issuer}: failed MakeCredentialLink must not replace existing Credential Link"
        );
    }
}

// Catches: `InviteOrganizationMember` mutating storage when `InviteMode::CredentialLink`
// is configured without a sign-in issuer instead of failing closed with INTERNAL.
#[tokio::test]
async fn invite_organization_member_fails_closed_when_auth_issuer_is_absent() {
    let local = Fixture::from_options(FixtureOptions {
        enabled: false,
        invite_mode: coral_workspace::InviteMode::CredentialLink,
        ..FixtureOptions::default()
    })
    .await;
    OrganizationModule::new(local.database.database())
        .provision_login(&change(&coral_workspace::local_organization_owner()))
        .await
        .unwrap();
    let mut local_org = local.organization_memberships();
    let before = local_org
        .list_organization_memberships(local_reef_request(
            management::ListOrganizationMembershipsRequest::default(),
        ))
        .await
        .unwrap()
        .into_inner()
        .memberships;
    let err = local_org
        .invite_organization_member(local_reef_request(
            management::InviteOrganizationMemberRequest {
                email: "absent-issuer@example.test".into(),
                request_id: uuid::Uuid::new_v4().to_string(),
            },
        ))
        .await
        .unwrap_err();
    assert_eq!(
        (err.code(), error_reason(&err).as_str()),
        (tonic::Code::Internal, "INTERNAL")
    );
    let after = local_org
        .list_organization_memberships(local_reef_request(
            management::ListOrganizationMembershipsRequest::default(),
        ))
        .await
        .unwrap()
        .into_inner()
        .memberships;
    assert_eq!(after, before);
}

// Catches: `InviteOrganizationMember` or `MakeCredentialLink` stamping link
// expiry from `SystemClock` instead of the deployment clock, or a fresh
// `MakeCredentialLink` leaving the older link usable.
#[tokio::test]
async fn invite_and_make_credential_link_stamp_seven_day_links_from_server_clock() {
    use coral_auth::credential_links::{CREDENTIAL_LINK_LIFETIME, CredentialLinkError, consume};
    use coral_auth::sign_in_credentials::NewPassword;

    let start = coral_db::UnixNanos::new(1_800_000_000_000_000_000);
    let clock = coral_test_support::ManualClock::starting_at(start);
    let f = Fixture::with_invite_mode_and_clock(
        coral_workspace::InviteMode::CredentialLink,
        clock.clone(),
    )
    .await;
    let owner = f.token(&f.owner, "reef");
    let mut org = f.organization_memberships();
    let db = f.database.database();
    let name = coral_workspace::ProfileName::parse("Ada Lovelace").unwrap();
    let pw = NewPassword::parse("correct horse battery").unwrap();
    let invite_at_current_clock = async |email: &str, token: &str| {
        let res = f
            .organization_memberships()
            .invite_organization_member(request(
                management::InviteOrganizationMemberRequest {
                    email: email.into(),
                    request_id: uuid::Uuid::new_v4().to_string(),
                },
                token,
                "reef",
            ))
            .await
            .unwrap()
            .into_inner();
        (res.membership.unwrap().name, res.credential_link.unwrap())
    };

    let (invite_member, invite_link_url) =
        invite_at_current_clock("invite-clock@example.test", &owner).await;
    let invite_link = assert_credential_link_url(&invite_link_url);
    let invite_user_id = invite_member
        .strip_prefix("organizationMemberships/")
        .unwrap();
    let invite_expires = start.checked_add(CREDENTIAL_LINK_LIFETIME).unwrap();
    assert!(matches!(
        consume(&db, &invite_link, &name, &pw, invite_expires).await,
        Err(CredentialLinkError::InvalidLink)
    ));
    let invite_last_valid = coral_db::UnixNanos::new(invite_expires.get() - 1);
    assert_eq!(
        consume(&db, &invite_link, &name, &pw, invite_last_valid)
            .await
            .unwrap()
            .as_str(),
        invite_user_id
    );

    let (member_name, first_link_url) =
        invite_at_current_clock("reissued@example.test", &owner).await;
    let first_link = assert_credential_link_url(&first_link_url);
    let user_id = member_name
        .strip_prefix("organizationMemberships/")
        .unwrap();

    clock.advance(std::time::Duration::from_hours(24));
    let owner = f.token(&f.owner, "reef");
    let reissued_at = coral_db::Clock::now(&clock);
    let second_link_url = make_link_call(
        &mut org,
        &owner,
        &member_name,
        &uuid::Uuid::new_v4().to_string(),
    )
    .await
    .unwrap();
    let second_link = assert_credential_link_url(&second_link_url);

    assert!(matches!(
        consume(&db, &first_link, &name, &pw, reissued_at).await,
        Err(CredentialLinkError::InvalidLink)
    ));
    let expires_at = reissued_at.checked_add(CREDENTIAL_LINK_LIFETIME).unwrap();
    assert!(matches!(
        consume(&db, &second_link, &name, &pw, expires_at).await,
        Err(CredentialLinkError::InvalidLink)
    ));
    let last_valid = coral_db::UnixNanos::new(expires_at.get() - 1);
    let consumed = consume(&db, &second_link, &name, &pw, last_valid)
        .await
        .unwrap();
    assert_eq!(consumed.as_str(), user_id);
}

// Catches: `ChangeEmail` allowing non-Owners or non-Built-in Sign-in modes,
// failing to map resource/etag/held-email/absent-member statuses, or failing to
// project the updated `etag` and trimmed `email`.
#[tokio::test]
async fn change_email_enforces_modes_and_maps_refusals() {
    const NOT_ALLOWED: (tonic::Code, &str) =
        (tonic::Code::FailedPrecondition, "NOT_ALLOWED_BY_SIGN_IN");

    for mode in [
        coral_workspace::InviteMode::None,
        coral_workspace::InviteMode::IdentityProvider,
        coral_workspace::InviteMode::CredentialLink,
    ] {
        let f = Fixture::with_invite_mode(mode).await;
        f.sign_in_profiles(&[
            (&f.owner, "Owner", "owner@example.test", false),
            (&f.member, "Member", "member@example.test", false),
        ])
        .await;
        let (owner, member) = (f.token(&f.owner, "reef"), f.token(&f.member, "reef"));
        let mut org = f.organization_memberships();
        let before = current_memberships(&mut org, &owner).await;
        let target = "organizationMemberships/member";

        let denied = change_email_call(&mut org, &member, target, "1", "x@example.test")
            .await
            .unwrap_err();
        assert_eq!((denied.code(), error_reason(&denied).as_str()), DENIED);

        if mode != coral_workspace::InviteMode::CredentialLink {
            let err = change_email_call(&mut org, &owner, target, "1", "x@example.test")
                .await
                .unwrap_err();
            assert_eq!((err.code(), error_reason(&err).as_str()), NOT_ALLOWED);
            assert_eq!(current_memberships(&mut org, &owner).await, before);
            continue;
        }

        for (name, etag, email, expected) in [
            ("users/member", "1", "new@example.test", INVALID),
            (target, "1", "not-an-email", INVALID),
            (
                target,
                "2",
                "new@example.test",
                (tonic::Code::Aborted, "ETAG_MISMATCH"),
            ),
            (
                "organizationMemberships/absent",
                "1",
                "new@example.test",
                NOT_FOUND,
            ),
        ] {
            let err = change_email_call(&mut org, &owner, name, etag, email)
                .await
                .unwrap_err();
            assert_eq!((err.code(), error_reason(&err).as_str()), expected);
        }
        let held = change_email_call(&mut org, &owner, target, "1", " OWNER@example.test ")
            .await
            .unwrap_err();
        let held_info = error_info(&held);
        assert_eq!(
            (
                held.code(),
                held_info.reason.as_str(),
                held_info.metadata.get("membership").map(String::as_str)
            ),
            (
                tonic::Code::AlreadyExists,
                "EMAIL_HELD",
                Some("organizationMemberships/owner")
            )
        );
        assert_eq!(current_memberships(&mut org, &owner).await, before);

        let updated = change_email_call(&mut org, &owner, target, "1", "  Renamed@Example.test ")
            .await
            .unwrap();
        assert_eq!(
            (
                updated.etag.as_str(),
                updated.profile.unwrap().email.as_str()
            ),
            ("2", "Renamed@Example.test")
        );
    }

    let (_local, mut local_org) = local_organization_memberships().await;
    let local_err = local_org
        .change_email(local_reef_request(management::ChangeEmailRequest {
            name: "organizationMemberships/member".into(),
            etag: "1".into(),
            email: "local@example.test".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(
        (local_err.code(), error_reason(&local_err).as_str()),
        NOT_ALLOWED
    );
}

// Catches: `SetCurrentUserProfileName` allowing edits outside Built-in Sign-in
// or for disabled Members, failing to map invalid names to `INVALID_ARGUMENT`,
// mutating stored profiles on a refusal, or failing to project the updated
// profile name across membership and Workspace reads.
#[tokio::test]
async fn set_current_user_profile_name_enforces_modes_and_projects_updated_name() {
    const NOT_ALLOWED: (tonic::Code, &str) =
        (tonic::Code::FailedPrecondition, "NOT_ALLOWED_BY_SIGN_IN");

    for mode in [
        coral_workspace::InviteMode::None,
        coral_workspace::InviteMode::IdentityProvider,
    ] {
        let f = Fixture::with_invite_mode(mode).await;
        f.sign_in_profiles(&[(&f.member, "Old Name", "member@example.test", false)])
            .await;
        let (owner, member) = (f.token(&f.owner, "reef"), f.token(&f.member, "reef"));
        let mut org = f.organization_memberships();
        let before = current_memberships(&mut org, &owner).await;
        let err = set_name_call(&mut org, &member, "New Name")
            .await
            .unwrap_err();
        assert_eq!((err.code(), error_reason(&err).as_str()), NOT_ALLOWED);
        assert_eq!(current_memberships(&mut org, &owner).await, before);
    }

    let (_local, mut local_org) = local_organization_memberships().await;
    let local_req = management::SetCurrentUserProfileNameRequest {
        display_name: "Local".into(),
    };
    let local_err = local_org
        .set_current_user_profile_name(local_reef_request(local_req))
        .await
        .unwrap_err();
    assert_eq!(
        (local_err.code(), error_reason(&local_err).as_str()),
        NOT_ALLOWED
    );

    let f = Fixture::with_invite_mode(coral_workspace::InviteMode::CredentialLink).await;
    f.sign_in_profiles(&[(&f.member, "Old Name", "member@example.test", false)])
        .await;
    let (owner, member) = (f.token(&f.owner, "reef"), f.token(&f.member, "reef"));
    let mut org = f.organization_memberships();
    let before = current_memberships(&mut org, &owner).await;

    let bad = set_name_call(&mut org, &member, "   ").await.unwrap_err();
    assert_eq!((bad.code(), error_reason(&bad).as_str()), INVALID);
    assert_eq!(current_memberships(&mut org, &owner).await, before);

    let updated = set_name_call(&mut org, &member, "  Ada Lovelace  ")
        .await
        .unwrap();
    let expected_profile = Some(management::UserProfile {
        user: "users/member".into(),
        display_name: "Ada Lovelace".into(),
        email: "member@example.test".into(),
        local: false,
    });
    assert_eq!(updated.profile, expected_profile);
    assert_eq!(
        updated.invite_mode,
        management::InviteMode::CredentialLink as i32
    );
    let current = org
        .get_current_organization_membership(request(
            management::GetCurrentOrganizationMembershipRequest::default(),
            &member,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(current.profile, expected_profile);
    let listed = current_memberships(&mut org, &owner)
        .await
        .into_iter()
        .find(|m| m.name == "organizationMemberships/member")
        .unwrap();
    assert_eq!(listed.profile, expected_profile);
    let ws_req = management::GetWorkspaceRequest {
        name: format!("workspaces/{}", f.workspace.id()),
    };
    let ws = f
        .workspace_service()
        .get_workspace(request(ws_req, &member, "reef"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(ws.current_user_profile, expected_profile);

    coral_test_support::set_upstream_disabled(&f.database.database(), f.member.user_id(), true)
        .await;
    let before_disabled = current_memberships(&mut org, &owner).await;
    let disabled_err = set_name_call(&mut org, &member, "Blocked")
        .await
        .unwrap_err();
    assert_eq!(
        (disabled_err.code(), error_reason(&disabled_err).as_str()),
        (tonic::Code::Unauthenticated, "UNAUTHENTICATED")
    );
    assert_eq!(current_memberships(&mut org, &owner).await, before_disabled);
}

const fn caps(m: &management::OrganizationMembership) -> [Option<bool>; 5] {
    [
        m.can_change_password,
        m.can_change_profile_name,
        m.can_make_credential_link,
        m.can_change_email,
        m.can_remove,
    ]
}

fn assert_precondition(err: &tonic::Status, reason: &str) {
    assert_eq!(
        (err.code(), error_reason(err).as_str()),
        (tonic::Code::FailedPrecondition, reason)
    );
}

async fn current_own(org: &mut MembershipClient, tok: &str) -> management::OrganizationMembership {
    let req = management::GetCurrentOrganizationMembershipRequest::default();
    org.get_current_organization_membership(request(req, tok, "reef"))
        .await
        .unwrap()
        .into_inner()
}

async fn set_role_call(
    org: &mut MembershipClient,
    tok: &str,
    name: &str,
    etag: &str,
    role: management::OrganizationRole,
) -> management::OrganizationMembership {
    let req = management::SetOrganizationMembershipRoleRequest {
        name: name.into(),
        etag: etag.into(),
        role: role as i32,
    };
    org.set_organization_membership_role(request(req, tok, "reef"))
        .await
        .unwrap()
        .into_inner()
}

async fn delete_member_call(
    org: &mut MembershipClient,
    tok: &str,
    name: &str,
    etag: &str,
) -> Result<(), tonic::Status> {
    let req = management::DeleteOrganizationMembershipRequest {
        name: name.into(),
        etag: etag.into(),
        transfer_to: String::new(),
    };
    org.delete_organization_membership(request(req, tok, "reef"))
        .await
        .map(drop)
}

async fn mode_fixture(
    invite_mode: coral_workspace::InviteMode,
    built_in: bool,
    directory_provisioning: coral_workspace::DirectoryProvisioning,
) -> Fixture {
    let options = FixtureOptions {
        invite_mode,
        built_in_sign_in: Some(built_in),
        directory_provisioning,
        ..FixtureOptions::default()
    };
    Fixture::from_options(options).await
}

async fn seed_member(
    db: &Arc<coral_db::Database>,
    owner: &AuthenticatedUser,
    email: &str,
    dir: Option<(coral_auth::DirectoryIdentifierKind, &str)>,
    pw: Option<&coral_auth::sign_in_credentials::PasswordHash>,
    suspended: bool,
) -> UserId {
    use coral_auth::{UserDirectory as Dir, sign_in_credentials as creds};
    let admit = coral_workspace::EmailAdmission::On;
    let uid = Dir::new(Arc::clone(db))
        .create_from_email(&change(owner), &RequestId::generate(), email, admit)
        .await
        .unwrap()
        .membership
        .user_id()
        .clone();
    if dir.is_some() || pw.is_some() {
        let mut tx = db.begin().await.unwrap();
        let t = coral_db::UnixNanos::new(10);
        if let Some((k, v)) = dir {
            Dir::set_directory_identifier_in_transaction(&mut tx, &uid, k, v, t)
                .await
                .unwrap();
        }
        if let Some(h) = pw {
            creds::set_in_transaction(&mut tx, &uid, h, t)
                .await
                .unwrap();
        }
        tx.commit().await.unwrap();
    }
    if suspended {
        coral_test_support::set_upstream_disabled(db, &uid, true).await;
    }
    uid
}

// Catches: Built-in Sign-in mutations still gated on `InviteMode::CredentialLink` when
// `[auth.provisioning]` sets `InviteMode::None`, missing `PROFILE_MANAGED_BY_DIRECTORY` or
// `DIRECTORY_MANAGED_USER_ACTIVE` refusals, or any of the six `OrganizationMembership`-returning
// RPCs omitting or miscomputing capability flags.
#[tokio::test]
async fn built_in_with_directory_provisioning_decouples_mutations_enforces_locks_and_matches_all_projections()
 {
    use coral_auth::DirectoryIdentifierKind as DirKind;
    use coral_workspace::{DirectoryProvisioning as Prov, InviteMode as Mode};
    use management::OrganizationRole as WireRole;

    let f = mode_fixture(Mode::None, true, Prov::Configured).await;
    let db = f.database.database();
    let profiles = [
        (&f.owner, "Owner", "o@x.test", false),
        (&f.member, "Local", "l@x.test", false),
    ];
    f.sign_in_profiles(&profiles).await;
    let dir_id = Some((DirKind::UserName, "d@x.test"));
    let dir_u = seed_member(&db, &f.owner, "d@x.test", dir_id, None, false).await;
    let dir_name = format!("organizationMemberships/{dir_u}");
    let dir_actor = AuthenticatedUser::organization_member(dir_u.clone(), OrganizationRole::Member);
    let owner = f.token(&f.owner, "reef");
    let member = f.token(&f.member, "reef");
    let dir_tok = f.token(&dir_actor, "reef");
    let mut org = f.organization_memberships();
    let m_name = "organizationMemberships/member";
    let o_name = "organizationMemberships/owner";

    for target in [m_name, dir_name.as_str()] {
        let req_id = uuid::Uuid::new_v4().to_string();
        let link = make_link_call(&mut org, &owner, target, &req_id)
            .await
            .unwrap();
        assert_credential_link_url(&link);
    }

    let emailed = change_email_call(&mut org, &owner, m_name, "1", "l2@x.test")
        .await
        .unwrap();
    assert_eq!(caps(&emailed), [true; 5].map(Some));
    assert!(
        current_memberships(&mut org, &owner)
            .await
            .contains(&emailed)
    );

    let named = set_name_call(&mut org, &member, "Local Renamed")
        .await
        .unwrap();
    assert_eq!(named, current_own(&mut org, &member).await);
    assert_eq!(caps(&named), [true; 5].map(Some));
    assert_eq!(
        (named.has_sign_in_credential, named.has_user_identifier),
        (None, None)
    );

    let noop = set_role_call(&mut org, &owner, o_name, "1", WireRole::Owner).await;
    assert_eq!(caps(&noop), [true, true, true, true, false].map(Some));

    let before_dir = current_own(&mut org, &dir_tok).await;
    let locked_email = change_email_call(&mut org, &owner, &dir_name, "1", "no@x.test")
        .await
        .unwrap_err();
    let locked_name = set_name_call(&mut org, &dir_tok, "No").await.unwrap_err();
    assert_precondition(&locked_email, "PROFILE_MANAGED_BY_DIRECTORY");
    assert_precondition(&locked_name, "PROFILE_MANAGED_BY_DIRECTORY");
    let dir_own = current_own(&mut org, &dir_tok).await;
    assert_eq!(dir_own, before_dir);
    assert_eq!(caps(&dir_own), [true, false, true, false, false].map(Some));

    let promoted = set_role_call(&mut org, &owner, &dir_name, "1", WireRole::Owner).await;
    assert_eq!(caps(&promoted), [true, false, true, false, false].map(Some));
    assert!(
        current_memberships(&mut org, &owner)
            .await
            .contains(&promoted)
    );

    let del_err = delete_member_call(&mut org, &owner, &dir_name, &promoted.etag)
        .await
        .unwrap_err();
    assert_precondition(&del_err, "DIRECTORY_MANAGED_USER_ACTIVE");
    assert!(
        current_memberships(&mut org, &owner)
            .await
            .contains(&promoted)
    );

    let suspended = coral_test_support::set_upstream_disabled(&db, &dir_u, true).await;
    let listed = current_memberships(&mut org, &owner).await;
    let listed_s = listed.iter().find(|m| m.name == dir_name).unwrap();
    assert_eq!(caps(listed_s), [true, false, false, false, true].map(Some));
    let ver = suspended.version.to_string();
    delete_member_call(&mut org, &owner, &dir_name, &ver)
        .await
        .unwrap();
    assert!(
        current_memberships(&mut org, &owner)
            .await
            .iter()
            .all(|m| m.name != dir_name)
    );

    let f_inv = mode_fixture(Mode::CredentialLink, true, Prov::Configured).await;
    let inv_owner = f_inv.token(&f_inv.owner, "reef");
    let mut inv_org = f_inv.organization_memberships();
    let req_id = uuid::Uuid::new_v4().to_string();
    let invited = invite_call(&mut inv_org, &inv_owner, "inv@x.test", &req_id)
        .await
        .unwrap();
    assert_eq!(caps(&invited), [true; 5].map(Some));
    assert!(
        current_memberships(&mut inv_org, &inv_owner)
            .await
            .contains(&invited)
    );
}

// Catches: `ListOrganizationMemberships` sending SQL statements proportional to Organization size
// when hydrating per-Membership capability flags on SQLite or Postgres.
#[tokio::test]
async fn list_organization_memberships_sends_constant_sql_statements_across_org_sizes() {
    use coral_auth::DirectoryIdentifierKind as DirKind;
    use coral_workspace::{DirectoryProvisioning as Prov, InviteMode as Mode};

    let pw = coral_auth::sign_in_credentials::NewPassword::parse("correct horse battery")
        .unwrap()
        .hash()
        .await
        .unwrap();
    let measure = |extra: usize| {
        let pw = &pw;
        async move {
            let mut f = mode_fixture(Mode::None, true, Prov::Configured).await;
            // Stop the background Run Executor take loop so `statements_sent()` counts only this RPC.
            f.stop_background_serving().await;
            let db = f.database.database();
            for i in 0..extra {
                let dv = format!("d-{i}@x.test");
                let dir = (i % 3 == 0).then_some((DirKind::UserName, dv.as_str()));
                seed_member(
                    &db,
                    &f.owner,
                    &format!("u-{i}@x.test"),
                    dir,
                    (i % 2 == 0).then_some(pw),
                    i % 6 == 0,
                )
                .await;
            }
            let owner = f.token(&f.owner, "reef");
            let mut org = f.organization_memberships();
            let req = management::ListOrganizationMembershipsRequest {
                page_size: 50,
                order_by: management::OrganizationMembershipOrder::StateAsc as i32,
                ..Default::default()
            };
            let before = f.database.statements_sent();
            let resp = org
                .list_organization_memberships(request(req, &owner, "reef"))
                .await
                .unwrap()
                .into_inner();
            (
                resp.memberships.len(),
                f.database.statements_sent() - before,
            )
        }
    };
    let (small_count, small_sql) = measure(2).await;
    let (large_count, large_sql) = measure(18).await;
    assert_eq!((small_count, large_count, small_sql), (4, 20, large_sql));
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "single table-driven matrix verifying per-membership capabilities across local and all 6 auth modes"
)]
async fn per_membership_capabilities_project_across_deployment_modes_and_user_states() {
    use coral_auth::{DirectoryIdentifierKind as DirKind, UpstreamIdentity, UserDirectory};
    use coral_workspace::{DirectoryProvisioning as Prov, InviteMode as Mode};
    use management::OrganizationRole as WireRole;

    // 1. Auth-disabled local mode alongside building the shared authenticated DB + password hash.
    let local_fut = async {
        let f = Fixture::from_options(FixtureOptions {
            enabled: false,
            serve_runs: false,
            ..FixtureOptions::default()
        })
        .await;
        OrganizationModule::new(f.database.database())
            .provision_login(&change(&coral_workspace::local_organization_owner()))
            .await
            .unwrap();
        let mut org = f.organization_memberships();
        let list = org
            .list_organization_memberships(local_reef_request(
                management::ListOrganizationMembershipsRequest::default(),
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(!list.can_change_email, "local mode: can_change_email");
        let local_row = list
            .memberships
            .iter()
            .find(|m| m.name == "organizationMemberships/coral:local")
            .expect("local membership row");
        assert_eq!(
            caps(local_row),
            [false, false, false, false, true].map(Some),
            "local mode with second owner"
        );
        // Demoting organizationMemberships/owner leaves coral:local as sole enabled Owner.
        org.set_organization_membership_role(local_reef_request(
            management::SetOrganizationMembershipRoleRequest {
                name: "organizationMemberships/owner".into(),
                etag: "1".into(),
                role: WireRole::Member as i32,
            },
        ))
        .await
        .unwrap();
        let own = org
            .get_current_organization_membership(local_reef_request(
                management::GetCurrentOrganizationMembershipRequest::default(),
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(own.name, "organizationMemberships/coral:local");
        assert_eq!(
            caps(&own),
            [false, false, false, false, false].map(Some),
            "local mode as sole enabled owner"
        );
    };

    // 2. All 6 authenticated deployment modes sharing one seeded DB and one password hash.
    let auth_modes_fut = async {
        let (f, pw) = tokio::join!(
            Fixture::from_options(FixtureOptions {
                serve_runs: false,
                ..FixtureOptions::default()
            }),
            async {
                coral_auth::sign_in_credentials::NewPassword::parse("correct horse battery")
                    .unwrap()
                    .hash()
                    .await
                    .unwrap()
            }
        );
        let db = f.database.database();
        let da = seed_member(
            &db,
            &f.owner,
            "da@x.test",
            Some((DirKind::UserName, "da@x.test")),
            None,
            false,
        )
        .await;
        let ds = seed_member(
            &db,
            &f.owner,
            "ds@x.test",
            Some((DirKind::ExternalId, "ds-ext")),
            Some(&pw),
            true,
        )
        .await;
        let dp = seed_member(
            &db,
            &f.owner,
            "dp@x.test",
            Some((DirKind::UserName, "dp@x.test")),
            Some(&pw),
            false,
        )
        .await;
        let ls = seed_member(&db, &f.owner, "ls@x.test", None, None, true).await;

        let owner_tok = f.token(&f.owner, "reef");
        let modes = [
            ("built-in", Mode::CredentialLink, true, Prov::Unconfigured),
            ("built-in+dir(none)", Mode::None, true, Prov::Configured),
            (
                "built-in+dir(inv)",
                Mode::CredentialLink,
                true,
                Prov::Configured,
            ),
            ("idp", Mode::IdentityProvider, false, Prov::Unconfigured),
            ("idp+dir(none)", Mode::None, false, Prov::Configured),
            (
                "idp+dir(inv)",
                Mode::IdentityProvider,
                false,
                Prov::Configured,
            ),
        ];

        let mut servers = Vec::with_capacity(modes.len());
        for (label, mode, bi, prov) in modes {
            let server = f.server_for_mode(mode, bi, prov).await;
            servers.push((label, bi, prov, server));
        }

        let owner_name = "organizationMemberships/owner".to_owned();
        let member_name = "organizationMemberships/member".to_owned();
        let local_suspended_name = format!("organizationMemberships/{ls}");
        let dir_active_name = format!("organizationMemberships/{da}");
        let dir_suspended_name = format!("organizationMemberships/{ds}");
        let dir_password_name = format!("organizationMemberships/{dp}");

        // Phase A: verify list.can_change_email and all 6 users' capability tuples across all 6 modes.
        for &(label, bi, prov, ref server) in &servers {
            let mut org =
                management::organization_membership_service_client::OrganizationMembershipServiceClient::new(
                    server.channel(),
                );
            let list = org
                .list_organization_memberships(request(
                    management::ListOrganizationMembershipsRequest::default(),
                    &owner_tok,
                    "reef",
                ))
                .await
                .unwrap()
                .into_inner();
            assert_eq!(list.can_change_email, bi, "{label}: list.can_change_email");
            let row = |name: &str| {
                list.memberships
                    .iter()
                    .find(|m| m.name == name)
                    .unwrap_or_else(|| panic!("{label}: missing {name}"))
            };
            let locked = prov == Prov::Configured;
            let lp = bi && !locked;

            // [can_change_password, can_change_profile_name, can_make_credential_link, can_change_email, can_remove]
            assert_eq!(
                caps(row(&owner_name)),
                [bi, bi, bi, bi, false].map(Some),
                "{label}: sole owner"
            );
            assert_eq!(
                caps(row(&member_name)),
                [bi, bi, bi, bi, true].map(Some),
                "{label}: local member"
            );
            assert_eq!(
                caps(row(&local_suspended_name)),
                [bi, bi, false, bi, true].map(Some),
                "{label}: local suspended"
            );
            assert_eq!(
                caps(row(&dir_active_name)),
                [bi, lp, bi, lp, !locked].map(Some),
                "{label}: dir active"
            );
            assert_eq!(
                caps(row(&dir_suspended_name)),
                [bi, lp, false, lp, true].map(Some),
                "{label}: dir suspended"
            );
            assert_eq!(
                caps(row(&dir_password_name)),
                [bi, lp, true, lp, !locked].map(Some),
                "{label}: dir+unjoined pw"
            );
        }

        // Phase B: bind UpstreamIdentity::NameId("dp-saml") to dp, then verify all !bi modes.
        {
            let mut tx = db.begin().await.unwrap();
            OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
                .await
                .unwrap();
            UserDirectory::bind_upstream_identity_in_transaction(
                &mut tx,
                &dp,
                UpstreamIdentity::NameId("dp-saml"),
                None,
                coral_db::UnixNanos::new(20),
            )
            .await
            .unwrap();
            tx.commit().await.unwrap();
        }
        for &(label, bi, _prov, ref server) in &servers {
            if bi {
                continue;
            }
            let mut org =
                management::organization_membership_service_client::OrganizationMembershipServiceClient::new(
                    server.channel(),
                );
            let list = org
                .list_organization_memberships(request(
                    management::ListOrganizationMembershipsRequest::default(),
                    &owner_tok,
                    "reef",
                ))
                .await
                .unwrap()
                .into_inner();
            let dp_row = list
                .memberships
                .iter()
                .find(|m| m.name == dir_password_name)
                .expect("dp row");
            assert_eq!(
                (dp_row.has_user_identifier, dp_row.can_make_credential_link),
                (Some(true), Some(false)),
                "{label}: dp after NameId bind"
            );
        }

        // Phase C: promote organizationMemberships/member to Owner, then verify owner's can_remove == Some(true) in all 6 modes.
        {
            let mut org =
                management::organization_membership_service_client::OrganizationMembershipServiceClient::new(
                    servers.first().unwrap().3.channel(),
                );
            set_role_call(&mut org, &owner_tok, &member_name, "1", WireRole::Owner).await;
        }
        for &(label, _bi, _prov, ref server) in &servers {
            let mut org =
                management::organization_membership_service_client::OrganizationMembershipServiceClient::new(
                    server.channel(),
                );
            let own = current_own(&mut org, &owner_tok).await;
            assert_eq!(
                own.can_remove,
                Some(true),
                "{label}: owner can_remove after promoting member"
            );
        }
    };

    tokio::join!(local_fut, auth_modes_fut);
}
