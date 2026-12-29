use super::*;

#[tokio::test]
async fn management_rejects_unspecified_and_unknown_membership_roles() {
    let f = Fixture::new().await;
    let token = f.token(&f.owner, "reef");
    let mut members = f.memberships();
    let member = members
        .get_workspace_membership(request(
            management::GetWorkspaceMembershipRequest {
                name: format!(
                    "workspaces/{}/memberships/{}",
                    f.workspace.id(),
                    f.member.user_id()
                ),
            },
            &token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(member.role, management::WorkspaceRole::Member as i32);
    for role in [management::WorkspaceRole::Unspecified as i32, 999] {
        let error = members
            .update_workspace_membership(request(
                management::UpdateWorkspaceMembershipRequest {
                    membership: Some(management::WorkspaceMembership {
                        role,
                        ..member.clone()
                    }),
                    update_mask: Some(prost_types::FieldMask {
                        paths: vec!["role".into()],
                    }),
                },
                &token,
                "reef",
            ))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(error_reason(&error), "INVALID_ARGUMENT");
    }
    let unchanged = members
        .get_workspace_membership(request(
            management::GetWorkspaceMembershipRequest {
                name: member.name.clone(),
            },
            &token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(unchanged, member);
}

#[tokio::test]
async fn management_rejects_unspecified_and_unknown_agent_states() {
    let f = Fixture::new().await;
    let token = f.token(&f.owner, "reef");
    let mut agents = f.agents();
    let agent = agents
        .create_agent(request(
            management::CreateAgentRequest {
                parent: format!("workspaces/{}", f.workspace.id()),
                display_name: "Enum validation".into(),
                request_id: uuid::Uuid::new_v4().to_string(),
                expire_time: None,
            },
            &token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner()
        .agent
        .unwrap();
    assert_eq!(agent.state, management::AgentState::Enabled as i32);
    for state in [management::AgentState::Unspecified as i32, 999] {
        let error = agents
            .update_agent(request(
                management::UpdateAgentRequest {
                    agent: Some(management::Agent {
                        state,
                        ..agent.clone()
                    }),
                    update_mask: Some(prost_types::FieldMask {
                        paths: vec!["state".into()],
                    }),
                },
                &token,
                "reef",
            ))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(error_reason(&error), "INVALID_ARGUMENT");
    }
    let unchanged = agents
        .get_agent(request(
            management::GetAgentRequest {
                name: agent.name.clone(),
            },
            &token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(unchanged, agent);
}

#[tokio::test]
async fn management_validation_returns_standard_safe_error_info_and_preserves_trace_parent() {
    let capture = coral_telemetry::testing::process_spans();
    let f = Fixture::new().await;
    let mut client = f.workspace_service();
    let mut update = request(
        management::UpdateWorkspaceRequest {
            workspace: None,
            update_mask: Some(prost_types::FieldMask {
                paths: vec!["private-injected-path".into()],
            }),
        },
        &f.token(&f.owner, "reef"),
        "reef",
    );
    update.metadata_mut().insert(
        "traceparent",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
            .parse()
            .unwrap(),
    );
    let failure = client.update_workspace(update).await.unwrap_err();
    assert_eq!(failure.code(), tonic::Code::InvalidArgument);
    let detail = error_info(&failure);
    assert_eq!(detail.reason, "INVALID_ARGUMENT");
    assert_eq!(detail.domain, "coral.management");
    assert_eq!(detail.metadata.len(), 1);
    let (key, trace) = detail.metadata.into_iter().next().unwrap();
    assert_eq!(key, "trace_id");
    assert_eq!(trace, "4bf92f3577b34da6a3ce929d0e0e4736");
    // The message is the reason again: no text about the request or the rule it broke.
    assert_eq!(failure.message(), "INVALID_ARGUMENT");

    // The request span continues the caller's trace and names the method. It
    // ends once the server has written the response, which can be a moment
    // after the client reads it.
    let request_span = || {
        let spans = capture.finished();
        let found = spans.iter().any(|span| {
            span.span_context.trace_id().to_string() == "4bf92f3577b34da6a3ce929d0e0e4736"
                && span.name == "coral.management.v1.WorkspaceService/UpdateWorkspace"
        });
        (found, spans)
    };
    let mut found = request_span();
    for _ in 0..200 {
        if found.0 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        found = request_span();
    }
    assert!(found.0, "{:?}", found.1);

    // A health probe opens no span, as on the HTTP listeners.
    let mut probe = tonic::Request::new(tonic_health::pb::HealthCheckRequest {
        service: String::new(),
    });
    probe.metadata_mut().insert(
        "traceparent",
        "00-0000000000000000000000000000beef-00f067aa0ba902b7-01"
            .parse()
            .unwrap(),
    );
    tonic_health::pb::health_client::HealthClient::new(f.channel.clone())
        .check(probe)
        .await
        .expect("health check");
    let spans = capture.finished();
    assert!(
        !spans
            .iter()
            .any(|span| span.span_context.trace_id().to_string()
                == "0000000000000000000000000000beef"),
        "{spans:?}"
    );
}

#[tokio::test]
async fn management_membership_creation_conceals_targets_before_eligibility() {
    let f = Fixture::new().await;
    let private = f
        .workspaces
        .create(
            &change(&f.owner),
            WorkspaceDisplayName::parse("concealed").unwrap(),
        )
        .await
        .unwrap();
    let mut client = f.memberships();
    for user in ["users/owner", "users/absent"] {
        let failure = client
            .create_workspace_membership(request(
                management::CreateWorkspaceMembershipRequest {
                    parent: format!("workspaces/{}", private.id()),
                    email: format!("{user}@example.test"),
                    role: management::WorkspaceRole::Member.into(),
                    request_id: uuid::Uuid::new_v4().to_string(),
                },
                &f.token(&f.member, "reef"),
                "reef",
            ))
            .await
            .unwrap_err();
        assert_eq!(failure.code(), tonic::Code::NotFound);
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "private profile projections follow one creator through membership loss and disablement"
)]
async fn management_profiles_follow_people_and_retained_creator_visibility() {
    let f = Fixture::new().await;
    let database = f.database.database();
    let organization = OrganizationModule::new(database.clone());
    let third = AuthenticatedUser::organization_member(
        UserId::parse("third").unwrap(),
        OrganizationRole::Member,
    );
    organization.provision_login(&change(&third)).await.unwrap();
    f.workspaces
        .set_membership(
            &change(&f.owner),
            f.workspace.id(),
            &third,
            WorkspaceRole::Member,
        )
        .await
        .unwrap();
    f.sign_in_profiles(&[
        (&f.owner, "Owner Name", "owner@example.test", false),
        (&f.member, "Creator Name", "creator@example.test", false),
        (&third, "Private Member", "private@example.test", false),
    ])
    .await;
    let mut people = f.memberships();
    let parent = format!("workspaces/{}", f.workspace.id());
    let token = f.token(&f.member, "reef");
    let owners = people
        .list_workspace_owners(request(
            management::ListWorkspaceOwnersRequest {
                parent: parent.clone(),
                ..Default::default()
            },
            &token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        owners
            .owners
            .first()
            .unwrap()
            .profile
            .as_ref()
            .unwrap()
            .email,
        "owner@example.test"
    );
    let own = people
        .get_workspace_membership(request(
            management::GetWorkspaceMembershipRequest {
                name: format!("{parent}/memberships/member"),
            },
            &token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(own.profile.unwrap().display_name, "Creator Name");
    for user in ["third", "missing"] {
        assert_eq!(
            people
                .get_workspace_membership(request(
                    management::GetWorkspaceMembershipRequest {
                        name: format!("{parent}/memberships/{user}")
                    },
                    &token,
                    "reef"
                ))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::NotFound
        );
    }
    let members = people
        .list_workspace_memberships(request(
            management::ListWorkspaceMembershipsRequest {
                parent: parent.clone(),
                ..Default::default()
            },
            &f.token(&f.owner, "reef"),
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(
        members
            .memberships
            .iter()
            .any(|m| m.profile.as_ref().unwrap().email == "private@example.test")
    );
    f.workspaces
        .set_membership(
            &change(&f.owner),
            f.workspace.id(),
            &f.member,
            WorkspaceRole::Owner,
        )
        .await
        .unwrap();
    let issued = f
        .workspaces
        .create_agent(
            &change(&f.member),
            &RequestId::generate(),
            f.workspace.id(),
            coral_workspace::AgentDisplayName::parse("Attribution").unwrap(),
            None,
        )
        .await
        .unwrap();
    coral_administration::AccessLifecycleModule::new(f.database.database(), f.workspaces.clone())
        .remove_workspace_member(
            &change(&f.owner),
            f.workspace.id(),
            f.member.user_id(),
            &IfMatch::any(),
        )
        .await
        .unwrap();
    coral_test_support::set_upstream_disabled(&f.database.database(), f.member.user_id(), true)
        .await;
    let name = format!(
        "{parent}/agents/{}",
        issued.inspection.agent.principal().id()
    );
    let mut agents = f.agents();
    let retained = agents
        .get_agent(request(
            management::GetAgentRequest { name: name.clone() },
            &f.token(&f.owner, "reef"),
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        retained.creator_profile.unwrap().email,
        "creator@example.test"
    );
    assert_eq!(
        agents
            .get_agent(request(
                management::GetAgentRequest { name },
                &f.token(&third, "reef"),
                "reef"
            ))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::NotFound
    );
}

#[tokio::test]
async fn paged_memberships_carry_each_members_role_and_enabled_state() {
    let f = Fixture::new().await;
    let mut client = f.memberships();
    let parent = format!("workspaces/{}", f.workspace.id());
    let token = f.token(&f.owner, "reef");
    let mut next = String::new();
    let mut members = Vec::new();
    loop {
        let page = client
            .list_workspace_memberships(request(
                management::ListWorkspaceMembershipsRequest {
                    parent: parent.clone(),
                    page_size: 1,
                    page_token: next,
                    ..Default::default()
                },
                &token,
                "reef",
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(page.memberships.len(), 1);
        members.extend(page.memberships);
        next = page.next_page_token;
        if next.is_empty() {
            break;
        }
    }
    let mut members: Vec<_> = members
        .iter()
        .map(|m| (m.user.as_str(), m.role, m.enabled))
        .collect();
    members.sort_unstable();
    assert_eq!(
        members,
        [
            (
                "users/member",
                management::WorkspaceRole::Member as i32,
                true
            ),
            ("users/owner", management::WorkspaceRole::Owner as i32, true),
        ]
    );
}

#[tokio::test]
async fn management_email_grant_conceals_disabled_and_absent_users() {
    let f = Fixture::new().await;
    f.sign_in_profiles(&[(&f.member, "Member", "Member@Example.test", true)])
        .await;
    let mut client = f.memberships();
    let parent = format!("workspaces/{}", f.workspace.id());
    let grant = management::CreateWorkspaceMembershipRequest {
        parent: parent.clone(),
        email: " member@example.test ".into(),
        role: management::WorkspaceRole::Member.into(),
        request_id: uuid::Uuid::new_v4().to_string(),
    };
    let token = f.token(&f.owner, "reef");
    assert_eq!(
        client
            .create_workspace_membership(request(
                grant.clone(),
                &f.token(&f.member, "reef"),
                "reef"
            ))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    coral_administration::AccessLifecycleModule::new(f.database.database(), f.workspaces.clone())
        .remove_workspace_member(
            &change(&f.owner),
            f.workspace.id(),
            f.member.user_id(),
            &IfMatch::any(),
        )
        .await
        .unwrap();
    let added = client
        .create_workspace_membership(request(grant.clone(), &token, "reef"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(added.user, "users/member");
    let profile = added.profile.unwrap();
    assert_eq!(profile.display_name, "Member");
    assert_eq!(profile.email, "Member@Example.test");
    coral_test_support::set_upstream_disabled(&f.database.database(), f.member.user_id(), true)
        .await;
    let disabled = client
        .create_workspace_membership(request(
            management::CreateWorkspaceMembershipRequest {
                request_id: uuid::Uuid::new_v4().to_string(),
                ..grant
            },
            &token,
            "reef",
        ))
        .await
        .unwrap_err();
    let absent = client
        .create_workspace_membership(request(
            management::CreateWorkspaceMembershipRequest {
                parent,
                email: "absent@example.test".into(),
                role: management::WorkspaceRole::Member.into(),
                request_id: uuid::Uuid::new_v4().to_string(),
            },
            &token,
            "reef",
        ))
        .await
        .unwrap_err();
    assert_eq!(disabled.code(), tonic::Code::NotFound);
    assert_eq!(
        (disabled.code(), disabled.message()),
        (absent.code(), absent.message())
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one resource is followed through replay, pagination, and archive over native gRPC"
)]
async fn management_pagination_replay_and_archived_configuration_are_bounded() {
    let f = Fixture::new().await;
    let mut client = f.workspace_service();
    let token = f.token(&f.owner, "reef");
    // A name this long still leaves a page token that fits its limit.
    let long_name = format!("Archive{}", " of every receipt".repeat(300));
    let create = management::CreateWorkspaceRequest {
        display_name: long_name.clone(),
        request_id: uuid::Uuid::new_v4().to_string(),
    };
    let w = client
        .create_workspace(request(create.clone(), &token, "reef"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        client
            .create_workspace(request(create, &token, "reef"))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    let first = client
        .list_workspaces(request(
            management::ListWorkspacesRequest {
                page_size: 1,
                page_token: String::new(),
            },
            &token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(first.workspaces.len(), 1);
    assert_ne!(first.next_page_token, "");
    let second = client
        .list_workspaces(request(
            management::ListWorkspacesRequest {
                page_size: 1,
                page_token: first.next_page_token.clone(),
            },
            &token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(second.workspaces.len(), 1);
    assert_eq!(second.next_page_token, "");
    assert_eq!(
        [&first, &second].map(|page| page.workspaces.first().unwrap().display_name.as_str()),
        [long_name.as_str(), "private"],
        "pages follow the alphabetical order"
    );
    assert_eq!(
        client
            .list_workspaces(request(
                management::ListWorkspacesRequest {
                    page_size: 1,
                    page_token: first.next_page_token
                },
                &f.token(&f.member, "reef"),
                "reef"
            ))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
    let archived = client
        .archive_workspace(request(
            management::ArchiveWorkspaceRequest {
                name: w.name.clone(),
                etag: w.etag,
            },
            &token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        client
            .update_workspace(request(
                management::UpdateWorkspaceRequest {
                    workspace: Some(management::Workspace {
                        display_name: "Rejected".into(),
                        ..archived.clone()
                    }),
                    update_mask: Some(prost_types::FieldMask {
                        paths: vec!["display_name".into()]
                    })
                },
                &token,
                "reef"
            ))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        client
            .update_workspace(request(
                management::UpdateWorkspaceRequest {
                    workspace: Some(archived),
                    update_mask: Some(prost_types::FieldMask {
                        paths: vec!["name".into()]
                    })
                },
                &token,
                "reef"
            ))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
    assert_eq!(
        client
            .get_workspace(request(
                management::GetWorkspaceRequest { name: w.name },
                &f.token(&f.member, "mcp"),
                "mcp"
            ))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one Agent is followed through authorization, exact-target cleanup, and retained attribution"
)]
async fn management_agent_deletion_preserves_attribution_and_checks_exact_workspace() {
    let f = Fixture::new().await;
    let mut agents = f.agents();
    let token = f.token(&f.owner, "reef");
    let create = management::CreateAgentRequest {
        parent: format!("workspaces/{}", f.workspace.id()),
        display_name: "Retained attribution".into(),
        request_id: uuid::Uuid::new_v4().to_string(),
        expire_time: None,
    };
    let issued = agents
        .create_agent(request(create.clone(), &token, "reef"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        agents
            .create_agent(request(create.clone(), &token, "reef"))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        agents
            .create_agent(request(create.clone(), &f.token(&f.member, "reef"), "reef"))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    assert_eq!(
        agents
            .create_agent(request(create, &issued.credential, "reef"))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
    let principal = f
        .workspaces
        .authenticate_agent(
            f.workspace.id(),
            &issued.credential,
            coral_db::UnixNanos::new(1),
        )
        .await
        .unwrap();
    let task = f.task(&principal).await;
    let agent = issued.agent.unwrap();
    let other = f
        .workspaces
        .create(
            &change(&f.owner),
            WorkspaceDisplayName::parse("Other").unwrap(),
        )
        .await
        .unwrap();
    let cross = agent
        .name
        .replace(&f.workspace.id().to_string(), &other.id().to_string());
    assert_eq!(
        agents
            .delete_agent(request(
                management::DeleteAgentRequest {
                    name: cross,
                    etag: agent.etag.clone()
                },
                &token,
                "reef"
            ))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::NotFound
    );
    agents
        .delete_agent(request(
            management::DeleteAgentRequest {
                name: agent.name.clone(),
                etag: agent.etag,
            },
            &token,
            "reef",
        ))
        .await
        .unwrap();
    assert_eq!(
        agents
            .get_agent(request(
                management::GetAgentRequest { name: agent.name },
                &token,
                "reef"
            ))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::NotFound
    );
    f.workspaces
        .authenticate_agent(
            f.workspace.id(),
            &issued.credential,
            coral_db::UnixNanos::new(1),
        )
        .await
        .unwrap_err();
    let mut tasks = f.task_service();
    let retained = tasks
        .get_task(request(
            management::GetTaskRequest {
                name: format!("workspaces/{}/tasks/{}", f.workspace.id(), task.id()),
            },
            &token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(retained.intent, "private-intent");
}

#[tokio::test]
async fn management_registration_masks_preserve_unmasked_fields_and_reject_stale_etags() {
    let f = Fixture::new().await;
    let created = f
        .workspaces
        .create_agent(
            &change(&f.owner),
            &RequestId::generate(),
            f.workspace.id(),
            AgentDisplayName::parse("masked").unwrap(),
            None,
        )
        .await
        .unwrap();
    let name = format!(
        "workspaces/{}/agents/{}/registration",
        f.workspace.id(),
        created.inspection.agent.principal().id()
    );
    let mut client = f.registrations();
    let token = f.token(&f.owner, "reef");
    let original = client
        .get_agent_registration(request(
            management::GetAgentRegistrationRequest { name: name.clone() },
            &token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    let updated = client
        .update_agent_registration(request(
            management::UpdateAgentRegistrationRequest {
                registration: Some(management::AgentRegistration {
                    enabled: false,
                    expire_time: Some(prost_types::Timestamp {
                        seconds: 1,
                        nanos: 0,
                    }),
                    ..original.clone()
                }),
                update_mask: Some(prost_types::FieldMask {
                    paths: vec!["expire_time".into()],
                }),
            },
            &token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(updated.enabled);
    assert_eq!(updated.expire_time.unwrap().seconds, 1);
    assert_eq!(
        client
            .update_agent_registration(request(
                management::UpdateAgentRegistrationRequest {
                    registration: Some(original),
                    update_mask: Some(prost_types::FieldMask {
                        paths: vec!["enabled".into()]
                    })
                },
                &token,
                "reef"
            ))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Aborted
    );
}

/// What [`assert_shows_its_version_and_no_time_its_row_lacks`] reads of an
/// Agent or an Agent Registration on the wire.
trait Versioned: Clone + PartialEq + std::fmt::Debug {
    fn etag(&self) -> &str;
    /// The creation time and the time of the last change.
    fn times(&self) -> [Option<prost_types::Timestamp>; 2];
    fn with_etag(self, etag: &str) -> Self;
    fn without_times(self) -> Self;
}

impl Versioned for management::Agent {
    fn etag(&self) -> &str {
        &self.etag
    }
    fn times(&self) -> [Option<prost_types::Timestamp>; 2] {
        [self.create_time, self.update_time]
    }
    fn with_etag(self, etag: &str) -> Self {
        Self {
            etag: etag.into(),
            ..self
        }
    }
    fn without_times(self) -> Self {
        Self {
            create_time: None,
            update_time: None,
            ..self
        }
    }
}

impl Versioned for management::AgentRegistration {
    fn etag(&self) -> &str {
        &self.etag
    }
    fn times(&self) -> [Option<prost_types::Timestamp>; 2] {
        [self.create_time, self.update_time]
    }
    fn with_etag(self, etag: &str) -> Self {
        Self {
            etag: etag.into(),
            ..self
        }
    }
    fn without_times(self) -> Self {
        Self {
            create_time: None,
            update_time: None,
            ..self
        }
    }
}

/// Follows one resource that was just created, whose row is the one row of
/// `table`. `shown` reads it, and `disable` sends the update that disables
/// it with the resource it is given, etag and all.
///
/// The resource shows the first version as its etag, with both times. Once
/// its row holds no times, as a Coral from before the row kept them left it,
/// it shows none. A stale version and the etag of the earlier form, a UUID,
/// are both an etag mismatch and change nothing. The current version is
/// accepted. Returns the resource as that update shows it: at the next
/// version, with the time of the change and still no creation time.
async fn assert_shows_its_version_and_no_time_its_row_lacks<T: Versioned>(
    f: &Fixture,
    table: &str,
    mut shown: impl AsyncFnMut() -> T,
    mut disable: impl AsyncFnMut(T) -> Result<T, tonic::Status>,
) -> T {
    let first = shown().await;
    assert_eq!(first.etag(), "1");
    let [created, updated] = first.times();
    assert!(created.is_some());
    assert_eq!(updated, created);

    f.database
        .execute_fixture_sql(&format!(
            "UPDATE {table} SET created_at_unix_nanos = NULL, updated_at_unix_nanos = NULL"
        ))
        .await
        .unwrap();
    let without_times = shown().await;
    assert_eq!(without_times, first.without_times());

    let earlier_form = uuid::Uuid::new_v4().to_string();
    for sent in ["2", earlier_form.as_str()] {
        let error = disable(without_times.clone().with_etag(sent))
            .await
            .unwrap_err();
        assert_eq!(
            (error.code(), error_reason(&error).as_str()),
            (tonic::Code::Aborted, "ETAG_MISMATCH"),
            "{sent:?}"
        );
        assert_eq!(shown().await, without_times, "{sent:?}");
    }
    let disabled = disable(without_times.with_etag("1")).await.unwrap();
    assert_eq!(disabled.etag(), "2");
    let [created, updated] = disabled.times();
    assert_eq!(created, None);
    assert!(updated.is_some());
    disabled
}

// Catches: an Adapter that shows another etag than the text of the version,
// sends a time that the row does not hold, or answers the etag of the earlier
// form, a UUID, as malformed, so that Reef blames the form's fields when the
// page only needs a reload.
#[tokio::test]
async fn a_registration_shows_its_version_as_its_etag_and_no_time_that_its_row_lacks() {
    let f = Fixture::new().await;
    let created = f
        .workspaces
        .create_agent(
            &change(&f.owner),
            &RequestId::generate(),
            f.workspace.id(),
            AgentDisplayName::parse("versioned").unwrap(),
            None,
        )
        .await
        .unwrap();
    let name = format!(
        "workspaces/{}/agents/{}/registration",
        f.workspace.id(),
        created.inspection.agent.principal().id()
    );
    let token = f.token(&f.owner, "reef");
    let (mut reader, mut client) = (f.registrations(), f.registrations());
    let shown = async || {
        reader
            .get_agent_registration(request(
                management::GetAgentRegistrationRequest { name: name.clone() },
                &token,
                "reef",
            ))
            .await
            .unwrap()
            .into_inner()
    };
    let disable = async |registration: management::AgentRegistration| {
        client
            .update_agent_registration(request(
                management::UpdateAgentRegistrationRequest {
                    registration: Some(management::AgentRegistration {
                        enabled: false,
                        ..registration
                    }),
                    update_mask: Some(prost_types::FieldMask {
                        paths: vec!["enabled".into()],
                    }),
                },
                &token,
                "reef",
            ))
            .await
            .map(tonic::Response::into_inner)
    };
    let disabled = assert_shows_its_version_and_no_time_its_row_lacks(
        &f,
        "agent_registrations",
        shown,
        disable,
    )
    .await;
    assert!(!disabled.enabled);
}

// Catches, for the Agent's own projection, what the test above catches for
// its Registration's, and a creation that shows another etag or other times
// than the Agent and the Registration then have.
#[tokio::test]
async fn an_agent_shows_its_version_as_its_etag_and_no_time_that_its_row_lacks() {
    let f = Fixture::new().await;
    let token = f.token(&f.owner, "reef");
    let (mut reader, mut client) = (f.agents(), f.agents());
    let issued = client
        .create_agent(request(
            management::CreateAgentRequest {
                parent: format!("workspaces/{}", f.workspace.id()),
                display_name: "versioned".into(),
                request_id: uuid::Uuid::new_v4().to_string(),
                expire_time: None,
            },
            &token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    // The creation shows the etag and the times of both rows.
    let (created, registration) = (issued.agent.unwrap(), issued.registration.unwrap());
    for [create_time, update_time] in [created.times(), registration.times()] {
        assert!(create_time.is_some());
        assert_eq!(update_time, create_time);
    }
    assert_eq!((created.etag(), registration.etag()), ("1", "1"));
    let name = created.name.clone();
    let mut shown = async || {
        reader
            .get_agent(request(
                management::GetAgentRequest { name: name.clone() },
                &token,
                "reef",
            ))
            .await
            .unwrap()
            .into_inner()
    };
    assert_eq!(shown().await, created);

    let disable = async |agent: management::Agent| {
        client
            .update_agent(request(
                management::UpdateAgentRequest {
                    agent: Some(management::Agent {
                        state: management::AgentState::Disabled.into(),
                        ..agent
                    }),
                    update_mask: Some(prost_types::FieldMask {
                        paths: vec!["state".into()],
                    }),
                },
                &token,
                "reef",
            ))
            .await
            .map(tonic::Response::into_inner)
    };
    let disabled =
        assert_shows_its_version_and_no_time_its_row_lacks(&f, "workspace_agents", shown, disable)
            .await;
    assert_eq!(disabled.state, management::AgentState::Disabled as i32);
}

/// A second Organization Owner and designated Workspace Owner, who may list
/// the same collections.
async fn second_owner(f: &Fixture) -> AuthenticatedUser {
    let owner = f
        .organization_user("second-owner", OrganizationRole::Owner)
        .await;
    f.workspaces
        .set_membership(
            &change(&f.owner),
            f.workspace.id(),
            &owner,
            WorkspaceRole::Owner,
        )
        .await
        .unwrap();
    owner
}

/// Pages each item once in name order; a token is bound to the caller who got it.
#[tokio::test]
async fn agent_and_organization_membership_pages_round_trip_and_bind_their_token() {
    let f = Fixture::new().await;
    for name in ["first", "second"] {
        f.workspaces
            .create_agent(
                &change(&f.owner),
                &RequestId::generate(),
                f.workspace.id(),
                AgentDisplayName::parse(name).unwrap(),
                None,
            )
            .await
            .unwrap();
    }
    let other = second_owner(&f).await;
    let parent = format!("workspaces/{}", f.workspace.id());
    let agents = async |user: &AuthenticatedUser, page_token: String| {
        f.agents()
            .list_agents(request(
                management::ListAgentsRequest {
                    parent: parent.clone(),
                    page_size: 1,
                    page_token,
                    ..Default::default()
                },
                &f.token(user, "reef"),
                "reef",
            ))
            .await
            .map(|page| {
                let page = page.into_inner();
                let names = page.agents.into_iter().map(|a| a.name).collect::<Vec<_>>();
                (names, page.next_page_token)
            })
    };
    let memberships = async |user: &AuthenticatedUser, page_token: String| {
        f.organization_memberships()
            .list_organization_memberships(request(
                management::ListOrganizationMembershipsRequest {
                    page_size: 1,
                    page_token,
                    ..Default::default()
                },
                &f.token(user, "reef"),
                "reef",
            ))
            .await
            .map(|page| {
                let page = page.into_inner();
                let names = page
                    .memberships
                    .into_iter()
                    .map(|m| m.name)
                    .collect::<Vec<_>>();
                (names, page.next_page_token)
            })
    };
    let (first, token) = agents(&f.owner, String::new()).await.unwrap();
    let (second, last) = agents(&f.owner, token.clone()).await.unwrap();
    assert_eq!((first.len(), second.len()), (1, 1));
    assert!(first < second, "name order without repeats");
    assert_eq!(last, "");
    let foreign = agents(&other, token).await.unwrap_err();
    assert_eq!(
        (foreign.code(), error_reason(&foreign).as_str()),
        (tonic::Code::InvalidArgument, "INVALID_ARGUMENT")
    );
    let mut seen = Vec::new();
    let mut token = String::new();
    loop {
        let (names, next) = memberships(&f.owner, token).await.unwrap();
        assert_eq!(names.len(), 1);
        seen.extend(names);
        if next.is_empty() {
            break;
        }
        token = next;
    }
    assert_eq!(
        seen,
        [
            "organizationMemberships/member",
            "organizationMemberships/owner",
            "organizationMemberships/second-owner"
        ],
        "each membership once, in name order"
    );
    let (_, token) = memberships(&f.owner, String::new()).await.unwrap();
    let foreign = memberships(&other, token).await.unwrap_err();
    assert_eq!(
        (foreign.code(), error_reason(&foreign).as_str()),
        (tonic::Code::InvalidArgument, "INVALID_ARGUMENT")
    );
}

async fn check_rolling_cursor_contract(
    label: &str,
    owner: &AuthenticatedUser,
    other_owner: &AuthenticatedUser,
    prefix: &str,
    bad_cursor: &str,
    call: impl AsyncFn(&AuthenticatedUser, String) -> Result<(Vec<String>, String), tonic::Status>,
) -> (String, String, String) {
    let (first, scoped_token) = call(owner, String::new()).await.unwrap();
    assert_eq!(first.len(), 1, "{label}: first page");
    assert!(!scoped_token.is_empty(), "{label}: continuation token");
    let (second, second_next) = call(owner, scoped_token.clone()).await.unwrap();
    assert_eq!(second.len(), 1, "{label}: second page");
    let first_item = first.into_iter().next().unwrap();
    let second_item = second.into_iter().next().unwrap();
    assert!(first_item < second_item, "{label}: byte order");
    let plain_cursor = first_item
        .strip_prefix(prefix)
        .unwrap_or_else(|| panic!("{label}: {first_item} starts with {prefix}"))
        .to_owned();
    let (from_plain, plain_next) = call(owner, plain_cursor).await.unwrap();
    assert_eq!(
        (from_plain.as_slice(), plain_next.as_str()),
        (std::slice::from_ref(&second_item), second_next.as_str()),
        "{label}: plain cursor matches scoped token"
    );
    assert_eq!(
        call(other_owner, scoped_token).await.unwrap_err().code(),
        tonic::Code::InvalidArgument,
        "{label}: cross-user scoped token rejected"
    );
    assert_eq!(
        call(owner, bad_cursor.to_owned()).await.unwrap_err().code(),
        tonic::Code::InvalidArgument,
        "{label}: malformed cursor rejected"
    );
    (first_item, second_item, second_next)
}

macro_rules! check_rolling_list {
    (
        $f:ident,
        $other:ident,
        $client:ident . $method:ident ( $req:ident $( { parent: $parent:ident } )? ),
        $prefix:expr,
        $bad:expr => $items:ident . $field:ident
    ) => {
        check_rolling_cursor_contract(
            stringify!($method),
            &$f.owner,
            &$other,
            $prefix,
            $bad,
            async |user: &AuthenticatedUser, page_token: String| {
                $f.$client()
                    .$method(request(
                        management::$req {
                            $( parent: $parent.clone(), )?
                            page_size: 1,
                            page_token,
                            ..Default::default()
                        },
                        &$f.token(user, "reef"),
                        "reef",
                    ))
                    .await
                    .map(|res| {
                        let inner = res.into_inner();
                        (
                            inner.$items.into_iter().map(|item| item.$field).collect(),
                            inner.next_page_token,
                        )
                    })
            },
        )
        .await
    };
}

#[tokio::test]
async fn workspace_and_organization_lists_accept_plain_cursors_and_bind_scoped_tokens() {
    let f = Fixture::new().await;
    let other = second_owner(&f).await;
    let parent = format!("workspaces/{}", f.workspace.id());
    for name in ["first", "second"] {
        f.workspaces
            .create_agent(
                &change(&f.owner),
                &RequestId::generate(),
                f.workspace.id(),
                AgentDisplayName::parse(name).unwrap(),
                None,
            )
            .await
            .unwrap();
    }
    f.workspaces
        .set_membership(
            &change(&f.owner),
            f.workspace.id(),
            &other,
            coral_workspace::WorkspaceRole::Owner,
        )
        .await
        .unwrap();
    f.workspaces
        .create(
            &change(&f.owner),
            WorkspaceDisplayName::parse("second").unwrap(),
        )
        .await
        .unwrap();

    let (_, _, agents_next) = check_rolling_list!(
        f,
        other,
        agents.list_agents(ListAgentsRequest { parent: parent }),
        &format!("{parent}/agents/"),
        "not an agent" => agents.name
    );
    assert_eq!(agents_next, "");

    let (org_m1, org_m2, _) = check_rolling_list!(
        f,
        other,
        organization_memberships.list_organization_memberships(ListOrganizationMembershipsRequest),
        "organizationMemberships/",
        "not a user" => memberships.name
    );
    assert_eq!(
        (org_m1.as_str(), org_m2.as_str()),
        (
            "organizationMemberships/member",
            "organizationMemberships/owner"
        )
    );

    let (ws_m1, ws_m2, _) = check_rolling_list!(
        f,
        other,
        memberships.list_workspace_memberships(ListWorkspaceMembershipsRequest { parent: parent }),
        "users/",
        "not a user" => memberships.user
    );
    assert_eq!(
        (ws_m1.as_str(), ws_m2.as_str()),
        ("users/member", "users/owner")
    );

    let (owner_1, owner_2, owners_next) = check_rolling_list!(
        f,
        other,
        memberships.list_workspace_owners(ListWorkspaceOwnersRequest { parent: parent }),
        "users/",
        "not a user" => owners.user
    );
    assert_eq!(
        (owner_1.as_str(), owner_2.as_str(), owners_next.as_str()),
        ("users/owner", "users/second-owner", "")
    );

    let (_, _, org_ws_next) = check_rolling_list!(
        f,
        other,
        organization_workspaces.list_organization_workspaces(ListOrganizationWorkspacesRequest),
        "workspaces/",
        "not-a-uuid" => workspaces.name
    );
    assert_eq!(org_ws_next, "");
}

/// Reef sends a unary call again after Coral drops the shared HTTP/2
/// session only when its method declares that repeating it is safe. A read
/// without that fails the page whenever a session ends under it.
#[test]
fn every_read_method_declares_that_repeating_it_is_safe() {
    const READS: [&str; 6] = ["Get", "List", "Browse", "Count", "Inspect", "Summarize"];
    const SAFE: [&str; 2] = [
        "idempotency_level = NO_SIDE_EFFECTS;",
        "idempotency_level = IDEMPOTENT;",
    ];
    let mut undeclared = Vec::new();
    let mut pending = vec![std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("proto/coral")];
    while let Some(path) = pending.pop() {
        if path.is_dir() {
            pending.extend(
                std::fs::read_dir(&path)
                    .unwrap()
                    .map(|entry| entry.unwrap().path()),
            );
            continue;
        }
        let source = std::fs::read_to_string(&path).unwrap();
        // Each method runs from `rpc` to its `;` or the `}` that closes its
        // options, so comments and other options inside it do not matter.
        for method in source.split("rpc ").skip(1) {
            let name = method.split('(').next().unwrap().trim();
            // `rpc X(..) returns (..) { option ...; }` keeps its options
            // in braces; `rpc X(..) returns (..);` has none.
            let has_options = method
                .find('{')
                .is_some_and(|open| method.find(';').is_some_and(|end| open < end));
            let block = if has_options {
                method.split_once('{').unwrap().1.split_once('}').unwrap().0
            } else {
                ""
            };
            let declared = SAFE.iter().any(|level| {
                block
                    .lines()
                    .map(|line| line.split("//").next().unwrap().trim())
                    .any(|line| line.ends_with(level) && line.starts_with("option "))
            });
            if READS.iter().any(|read| name.starts_with(read)) && !declared {
                undeclared.push(name.to_owned());
            }
        }
    }
    assert!(
        undeclared.is_empty(),
        "add `option idempotency_level = NO_SIDE_EFFECTS;` (or IDEMPOTENT when it records state) to {undeclared:?}"
    );
}

// Catches: a handler that passes a change on without the etag its caller
// read, or a once-only action without its request identity. Each is an
// argument of the domain method, so the Adapter must read it from the
// request: an absent one is an invalid argument. The second pass sends a
// well-formed value in the same requests, so that the absent value is the
// one fault of the first.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one table names every handler that takes an etag or a request identity"
)]
async fn a_change_without_its_etag_or_its_request_identity_is_an_invalid_argument() {
    /// The call's status and stable reason, or `None` when it is accepted.
    type Answer = (&'static str, Option<(tonic::Code, String)>);
    let f = Fixture::new().await;
    let token = f.token(&f.owner, "reef");
    macro_rules! answer {
        ($client:expr, $method:ident, $message:expr $(,)?) => {
            (
                stringify!($method),
                $client
                    .$method(request($message, &token, "reef"))
                    .await
                    .err()
                    .map(|status| (status.code(), error_reason(&status))),
            )
        };
    }
    let workspace = format!("workspaces/{}", f.workspace.id());
    let issued = f
        .workspaces
        .create_agent(
            &change(&f.owner),
            &RequestId::generate(),
            f.workspace.id(),
            AgentDisplayName::parse("contract").unwrap(),
            None,
        )
        .await
        .unwrap();
    let agent = format!(
        "{workspace}/agents/{}",
        issued.inspection.agent.principal().id()
    );
    let registration = format!("{agent}/registration");
    let membership = format!("{workspace}/memberships/member");
    // No such Provider or Setup exists: a handler reads the etag first.
    let provider = format!("{workspace}/providers/{}", uuid::Uuid::new_v4());
    let setup = format!("{workspace}/providerSetups/{}", uuid::Uuid::new_v4());
    let mask = |path: &str| {
        Some(prost_types::FieldMask {
            paths: vec![path.into()],
        })
    };
    let fresh = || uuid::Uuid::new_v4().to_string();

    let with_etag = async |etag: &dyn Fn() -> String| -> Vec<Answer> {
        vec![
            answer!(
                f.workspace_service(),
                update_workspace,
                management::UpdateWorkspaceRequest {
                    workspace: Some(management::Workspace {
                        name: workspace.clone(),
                        display_name: "Renamed".into(),
                        etag: etag(),
                        ..Default::default()
                    }),
                    update_mask: mask("display_name"),
                },
            ),
            answer!(
                f.workspace_service(),
                archive_workspace,
                management::ArchiveWorkspaceRequest {
                    name: workspace.clone(),
                    etag: etag(),
                },
            ),
            answer!(
                f.workspace_service(),
                restore_workspace,
                management::RestoreWorkspaceRequest {
                    name: workspace.clone(),
                    etag: etag(),
                },
            ),
            answer!(
                f.organization_workspaces(),
                archive_organization_workspace,
                management::ArchiveOrganizationWorkspaceRequest {
                    name: workspace.clone(),
                    etag: etag(),
                },
            ),
            answer!(
                f.organization_workspaces(),
                restore_organization_workspace,
                management::RestoreOrganizationWorkspaceRequest {
                    name: workspace.clone(),
                    etag: etag(),
                },
            ),
            answer!(
                f.memberships(),
                update_workspace_membership,
                management::UpdateWorkspaceMembershipRequest {
                    membership: Some(management::WorkspaceMembership {
                        name: membership.clone(),
                        role: management::WorkspaceRole::Owner as i32,
                        etag: etag(),
                        ..Default::default()
                    }),
                    update_mask: mask("role"),
                },
            ),
            answer!(
                f.memberships(),
                delete_workspace_membership,
                management::DeleteWorkspaceMembershipRequest {
                    name: membership.clone(),
                    etag: etag(),
                },
            ),
            answer!(
                f.organization_memberships(),
                change_email,
                management::ChangeEmailRequest {
                    name: "organizationMemberships/member".into(),
                    etag: etag(),
                    email: "ada@example.test".into(),
                },
            ),
            answer!(
                f.organization_memberships(),
                delete_organization_membership,
                management::DeleteOrganizationMembershipRequest {
                    name: "organizationMemberships/member".into(),
                    etag: etag(),
                    transfer_to: String::new(),
                },
            ),
            answer!(
                f.agents(),
                update_agent,
                management::UpdateAgentRequest {
                    agent: Some(management::Agent {
                        name: agent.clone(),
                        state: management::AgentState::Disabled as i32,
                        etag: etag(),
                        ..Default::default()
                    }),
                    update_mask: mask("state"),
                },
            ),
            answer!(
                f.agents(),
                delete_agent,
                management::DeleteAgentRequest {
                    name: agent.clone(),
                    etag: etag(),
                },
            ),
            answer!(
                f.registrations(),
                update_agent_registration,
                management::UpdateAgentRegistrationRequest {
                    registration: Some(management::AgentRegistration {
                        name: registration.clone(),
                        enabled: false,
                        etag: etag(),
                        ..Default::default()
                    }),
                    update_mask: mask("enabled"),
                },
            ),
            answer!(
                f.registrations(),
                rotate_agent_credential,
                management::RotateAgentCredentialRequest {
                    name: registration.clone(),
                    etag: etag(),
                    request_id: fresh(),
                },
            ),
            answer!(
                f.providers(),
                update_provider,
                management::UpdateProviderRequest {
                    name: provider.clone(),
                    etag: etag(),
                    display_name: "Renamed".into(),
                },
            ),
            answer!(
                f.providers(),
                set_provider_icon,
                management::SetProviderIconRequest {
                    name: provider.clone(),
                    etag: etag(),
                    content: b"<svg/>".to_vec(),
                },
            ),
            answer!(
                f.providers(),
                delete_provider_icon,
                management::DeleteProviderIconRequest {
                    name: provider.clone(),
                    etag: etag(),
                },
            ),
            answer!(
                f.providers(),
                disable_provider,
                management::DisableProviderRequest {
                    name: provider.clone(),
                    etag: etag(),
                },
            ),
            answer!(
                f.providers(),
                restore_provider,
                management::RestoreProviderRequest {
                    name: provider.clone(),
                    etag: etag(),
                },
            ),
            answer!(
                f.providers(),
                delete_provider,
                management::DeleteProviderRequest {
                    name: provider.clone(),
                    etag: etag(),
                },
            ),
            // A Publication that names a Provider regenerates it.
            answer!(
                f.providers(),
                publish_provider,
                management::PublishProviderRequest {
                    parent: workspace.clone(),
                    setup: setup.clone(),
                    request_id: fresh(),
                    provider: provider.clone(),
                    etag: etag(),
                    ..Default::default()
                },
            ),
        ]
    };
    let with_request_id = async |id: &dyn Fn() -> String| -> Vec<Answer> {
        vec![
            answer!(
                f.workspace_service(),
                create_workspace,
                management::CreateWorkspaceRequest {
                    display_name: "Created".into(),
                    request_id: id(),
                },
            ),
            answer!(
                f.memberships(),
                create_workspace_membership,
                management::CreateWorkspaceMembershipRequest {
                    parent: workspace.clone(),
                    request_id: id(),
                    email: "nobody@example.test".into(),
                    role: management::WorkspaceRole::Member as i32,
                },
            ),
            answer!(
                f.agents(),
                create_agent,
                management::CreateAgentRequest {
                    parent: workspace.clone(),
                    display_name: "Created".into(),
                    expire_time: None,
                    request_id: id(),
                },
            ),
            answer!(
                f.registrations(),
                rotate_agent_credential,
                management::RotateAgentCredentialRequest {
                    name: registration.clone(),
                    etag: fresh(),
                    request_id: id(),
                },
            ),
            answer!(
                f.organization_memberships(),
                invite_organization_member,
                management::InviteOrganizationMemberRequest {
                    email: "ada@example.test".into(),
                    request_id: id(),
                },
            ),
            answer!(
                f.organization_memberships(),
                make_credential_link,
                management::MakeCredentialLinkRequest {
                    name: "organizationMemberships/member".into(),
                    request_id: id(),
                },
            ),
            answer!(
                f.organization_workspaces(),
                assign_workspace_owner,
                management::AssignWorkspaceOwnerRequest {
                    name: workspace.clone(),
                    owner: "organizationMemberships/member".into(),
                    request_id: id(),
                },
            ),
            answer!(
                f.secret_stores(),
                grant_secret_store,
                management::GrantSecretStoreRequest {
                    workspace: workspace.clone(),
                    secret_store: "secretStores/absent".into(),
                    request_id: id(),
                },
            ),
            answer!(
                f.secret_stores(),
                revoke_secret_store,
                management::RevokeSecretStoreRequest {
                    workspace: workspace.clone(),
                    secret_store: "secretStores/absent".into(),
                    request_id: id(),
                },
            ),
        ]
    };

    let invalid = Some((INVALID.0, INVALID.1.to_owned()));
    for (method, answer) in with_etag(&String::new).await {
        assert_eq!(answer, invalid, "{method} without an etag");
    }
    for (method, answer) in with_request_id(&String::new).await {
        assert_eq!(answer, invalid, "{method} without a request id");
    }
    // A UUID that no resource has as its etag, and a request id never used.
    for (method, answer) in with_etag(&fresh).await {
        assert_ne!(answer, invalid, "{method} with a well-formed etag");
    }
    for (method, answer) in with_request_id(&fresh).await {
        assert_ne!(answer, invalid, "{method} with a well-formed request id");
    }
}

async fn seed_sorted_profiles(f: &Fixture) {
    let db = f.database.database();
    for (user, name, email) in [
        (
            f.owner.user_id(),
            Some("Saúl Hernandez"),
            Some("saul@example.test"),
        ),
        (
            f.member.user_id(),
            Some("Alberto Morabito"),
            Some("alberto@example.test"),
        ),
    ] {
        let mut tx = db.begin().await.unwrap();
        coral_workspace::OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
            .await
            .unwrap();
        coral_workspace::OrganizationModule::refresh_profile_in_transaction(
            &mut tx,
            user,
            coral_workspace::VerifiedUserProfile::new(name, email, Some(true), None),
            coral_db::UnixNanos::new(100),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }
}

// Catches: ListOrganizationMemberships ignoring order_by, omitting applied_order,
// dropping tie-broken rows with equal primary sort keys, or accepting invalid orders/cursors.
#[tokio::test]
async fn organization_members_list_sorts_pages_and_rejects_invalid_orders() {
    let f = Fixture::new().await;
    seed_sorted_profiles(&f).await;
    let org = OrganizationModule::new(f.database.database());
    let twin = AuthenticatedUser::organization_member(
        UserId::parse("alberto-twin").unwrap(),
        OrganizationRole::Member,
    );
    org.provision_login(&change(&twin)).await.unwrap();
    f.sign_in_profiles(&[(
        &twin,
        "Alberto Morabito",
        "alberto-twin@example.test",
        false,
    )])
    .await;
    let token = f.token(&f.owner, "reef");

    let mut org_members = f.organization_memberships();
    let mut page_token = String::new();
    let mut got: Vec<(String, String)> = Vec::new();
    loop {
        let page = org_members
            .list_organization_memberships(request(
                management::ListOrganizationMembershipsRequest {
                    page_size: 1,
                    page_token,
                    order_by: management::OrganizationMembershipOrder::NameAsc as i32,
                    ..Default::default()
                },
                &token,
                "reef",
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            page.applied_order,
            management::OrganizationMembershipOrder::NameAsc as i32
        );
        for item in page.memberships {
            let profile = item.profile.as_ref().unwrap();
            got.push((profile.user.clone(), profile.display_name.clone()));
        }
        if page.next_page_token.is_empty() {
            break;
        }
        page_token = page.next_page_token;
    }
    let mut alberto_ids = [
        format!("users/{}", f.member.user_id()),
        format!("users/{}", twin.user_id()),
    ];
    alberto_ids.sort();
    let [first_alberto, second_alberto] = alberto_ids;
    assert_eq!(
        got,
        vec![
            (first_alberto, "Alberto Morabito".to_string()),
            (second_alberto, "Alberto Morabito".to_string()),
            (
                format!("users/{}", f.owner.user_id()),
                "Saúl Hernandez".to_string()
            ),
        ]
    );

    for bad_req in [
        management::ListOrganizationMembershipsRequest {
            order_by: 999,
            ..Default::default()
        },
        management::ListOrganizationMembershipsRequest {
            order_by: management::OrganizationMembershipOrder::EmailAsc as i32,
            page_token: "bad-cursor".into(),
            ..Default::default()
        },
    ] {
        assert_eq!(
            org_members
                .list_organization_memberships(request(bad_req, &token, "reef"))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
    }
}

async fn add_workspace_member(f: &Fixture, id: &str, name: &str, email: &str, role: WorkspaceRole) {
    let org = OrganizationModule::new(f.database.database());
    let user = AuthenticatedUser::organization_member(
        UserId::parse(id).unwrap(),
        OrganizationRole::Member,
    );
    org.provision_login(&change(&user)).await.unwrap();
    f.workspaces
        .set_membership(&change(&f.owner), f.workspace.id(), &user, role)
        .await
        .unwrap();
    f.sign_in_profiles(&[(&user, name, email, false)]).await;
}

fn membership_names(rows: &[management::WorkspaceMembership]) -> Vec<&str> {
    rows.iter()
        .map(|m| m.profile.as_ref().unwrap().display_name.as_str())
        .collect()
}

// Catches: ListWorkspaceMemberships and ListWorkspaceOwners ignoring order_by,
// omitting applied_order, or failing to exclude non-matching rows under role/query filters.
#[tokio::test]
async fn workspace_members_and_owners_lists_sort_and_filter() {
    let f = Fixture::new().await;
    seed_sorted_profiles(&f).await;
    add_workspace_member(
        &f,
        "aaron-member",
        "Aaron Vance",
        "aaron@example.test",
        WorkspaceRole::Member,
    )
    .await;
    add_workspace_member(
        &f,
        "zoe-owner",
        "Zoe Owner",
        "zoe@example.test",
        WorkspaceRole::Owner,
    )
    .await;
    let parent = format!("workspaces/{}", f.workspace.id());
    let token = f.token(&f.owner, "reef");
    let mut ws_members = f.memberships();

    // Role=Member + query="alberto" excludes Aaron (sorts before Alberto), Saúl, and Zoe.
    let ws_p1 = ws_members
        .list_workspace_memberships(request(
            management::ListWorkspaceMembershipsRequest {
                parent: parent.clone(),
                order_by: management::WorkspaceMembershipOrder::NameAsc as i32,
                role: management::WorkspaceRole::Member as i32,
                query: "alberto".into(),
                ..Default::default()
            },
            &token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        ws_p1.applied_order,
        management::WorkspaceMembershipOrder::NameAsc as i32
    );
    assert_eq!(
        membership_names(&ws_p1.memberships),
        vec!["Alberto Morabito"]
    );

    let ws_owners_only = ws_members
        .list_workspace_memberships(request(
            management::ListWorkspaceMembershipsRequest {
                parent: parent.clone(),
                order_by: management::WorkspaceMembershipOrder::NameDesc as i32,
                role: management::WorkspaceRole::Owner as i32,
                ..Default::default()
            },
            &token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        membership_names(&ws_owners_only.memberships),
        vec!["Zoe Owner", "Saúl Hernandez"]
    );

    // Query="saúl" on ListWorkspaceOwners excludes Zoe Owner.
    let owners = ws_members
        .list_workspace_owners(request(
            management::ListWorkspaceOwnersRequest {
                parent,
                order_by: management::WorkspaceMembershipOrder::NameDesc as i32,
                query: "saúl".into(),
                ..Default::default()
            },
            &f.token(&f.member, "reef"),
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        owners.applied_order,
        management::WorkspaceMembershipOrder::NameDesc as i32
    );
    assert_eq!(
        owners
            .owners
            .iter()
            .map(|o| o.profile.as_ref().unwrap().display_name.as_str())
            .collect::<Vec<_>>(),
        vec!["Saúl Hernandez"]
    );
}

// Catches: ListOrganizationWorkspaces ignoring order_by, omitting applied_order,
// or failing to exclude archived workspaces under the Active state filter.
#[tokio::test]
async fn organization_workspaces_list_sorts_filters_and_echoes_applied_order() {
    let f = Fixture::new().await;
    let token = f.token(&f.owner, "reef");
    let ws_a = f
        .workspaces
        .create(
            &change(&f.owner),
            coral_workspace::WorkspaceDisplayName::parse("Aardvark").unwrap(),
        )
        .await
        .unwrap();
    let ws_archived = f
        .workspaces
        .create(
            &change(&f.owner),
            coral_workspace::WorkspaceDisplayName::parse("Aaa Archived").unwrap(),
        )
        .await
        .unwrap();
    f.workspaces
        .archive(&change(&f.owner), ws_archived.id(), &IfMatch::any())
        .await
        .unwrap();

    let ws_page = f
        .organization_workspaces()
        .list_organization_workspaces(request(
            management::ListOrganizationWorkspacesRequest {
                order_by: management::OrganizationWorkspaceOrder::NameAsc as i32,
                state: management::WorkspaceState::Active as i32,
                ..Default::default()
            },
            &token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        ws_page.applied_order,
        management::OrganizationWorkspaceOrder::NameAsc as i32
    );
    assert_eq!(
        ws_page
            .workspaces
            .iter()
            .map(|w| w.name.as_str())
            .collect::<Vec<_>>(),
        vec![
            format!("workspaces/{}", ws_a.id()),
            format!("workspaces/{}", f.workspace.id()),
        ]
    );
}

// Catches: ListAgents ignoring order_by, omitting applied_order, or failing to
// exclude blocked agents under the Ready status filter.
#[tokio::test]
async fn agents_list_sorts_filters_and_echoes_applied_order() {
    let f = Fixture::new().await;
    let parent = format!("workspaces/{}", f.workspace.id());
    let token = f.token(&f.owner, "reef");
    let blocked_agent = f
        .workspaces
        .create_agent(
            &change(&f.owner),
            &RequestId::generate(),
            f.workspace.id(),
            coral_workspace::AgentDisplayName::parse("Aaa Blocked").unwrap(),
            None,
        )
        .await
        .unwrap();
    f.workspaces
        .set_agent_state(
            &change(&f.owner),
            f.workspace.id(),
            blocked_agent.inspection.agent.principal().id(),
            &IfMatch::any(),
            coral_workspace::AgentState::Disabled,
        )
        .await
        .unwrap();
    for label in ["Zebra Agent", "Alpha Agent"] {
        f.workspaces
            .create_agent(
                &change(&f.owner),
                &RequestId::generate(),
                f.workspace.id(),
                coral_workspace::AgentDisplayName::parse(label).unwrap(),
                None,
            )
            .await
            .unwrap();
    }
    let agent_page = f
        .agents()
        .list_agents(request(
            management::ListAgentsRequest {
                parent,
                order_by: management::AgentOrder::NameAsc as i32,
                status: management::AgentStatusFilter::Ready as i32,
                ..Default::default()
            },
            &token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        agent_page.applied_order,
        management::AgentOrder::NameAsc as i32
    );
    assert_eq!(
        agent_page
            .agents
            .iter()
            .map(|a| a.display_name.as_str())
            .collect::<Vec<_>>(),
        vec!["Alpha Agent", "Zebra Agent"]
    );
}
