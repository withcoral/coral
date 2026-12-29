use std::collections::BTreeMap;
use std::fmt::Debug;

use coral_db::UnixNanos;
use coral_test_support::TestDatabase;

use super::{change, organization_user, remove_access, set_upstream_disabled, test_module};
use crate::{
    AccessRemovalTarget, AgentDisplayName, AgentState, AuthenticatedUser, IfMatch,
    OrganizationModule, OrganizationRole, PrincipalId, RequestId, UserId, VerifiedUserProfile,
    Workspace, WorkspaceDisplayName, WorkspaceId, WorkspaceModule, WorkspaceOwner, WorkspaceRole,
};

/// One Organization whose lists have about `rows` rows each.
struct Lists {
    fixture: TestDatabase,
    module: WorkspaceModule,
    organization: OrganizationModule,
    /// An Organization Owner with a Membership in every Workspace but one.
    owner: AuthenticatedUser,
    /// The Workspace whose Members and Agents are listed.
    workspace: Workspace,
    /// The Users with a Membership in [`Self::workspace`], ordered by User.
    members: Vec<UserId>,
    /// The Members whose Organization Membership is disabled.
    disabled: Vec<UserId>,
    /// The Agents of [`Self::workspace`] that are not deleted, ordered by id.
    agents: Vec<PrincipalId>,
    /// The Workspaces where [`Self::owner`] holds a Membership, ordered by id.
    workspaces: Vec<WorkspaceId>,
    /// Every Workspace in the Organization, ordered by id.
    every_workspace: Vec<WorkspaceId>,
}

/// Builds an Organization where `rows` Users hold a Membership in one
/// Workspace, that Workspace has `rows` Agents, and its first Owner is the
/// one designated Owner of at least `rows / 2` Workspaces. The rows differ in
/// what a list reads about them: role, profile, Organization Membership
/// state, Agent state, expiry, creator and Workspace state.
async fn lists(rows: usize) -> Lists {
    let (fixture, module) = test_module().await;
    let organization = OrganizationModule::new(module.database.clone());
    let owner = organization_user(
        module.database.clone(),
        "user:lists:00",
        OrganizationRole::Owner,
    )
    .await;
    let workspace = module
        .create(
            &change(owner.clone(), 10, '1'),
            WorkspaceDisplayName::parse("Lists").unwrap(),
        )
        .await
        .unwrap();
    let mut lists = Lists {
        fixture,
        module,
        organization,
        owner,
        workspace,
        members: Vec::new(),
        disabled: Vec::new(),
        agents: Vec::new(),
        workspaces: Vec::new(),
        every_workspace: Vec::new(),
    };
    let co_owner = lists.add_members(rows).await;
    lists.add_agents(rows, co_owner.as_ref()).await;
    lists.add_workspaces(rows, co_owner.as_ref()).await;
    // A disabled User stays in each list, as disabled.
    for user in &lists.disabled {
        set_upstream_disabled(&lists.module.database, user, true).await;
    }
    lists
}

impl Lists {
    /// Gives the Workspace `rows` Members. Returns a second designated Owner
    /// when there is one, who keeps an enabled Organization Membership.
    async fn add_members(&mut self, rows: usize) -> Option<AuthenticatedUser> {
        let database = self.module.database.clone();
        self.members.push(self.owner.user_id().clone());
        let mut co_owner = None;
        // Members join in the reverse of the order the list returns them in.
        for index in (1..rows).rev() {
            let user = organization_user(
                database.clone(),
                &format!("user:lists:{index:02}"),
                OrganizationRole::Member,
            )
            .await;
            let role = if index % 2 == 0 {
                WorkspaceRole::Owner
            } else {
                WorkspaceRole::Member
            };
            self.module
                .set_membership(
                    &change(self.owner.clone(), 11, '2'),
                    self.workspace.id(),
                    &user,
                    role,
                )
                .await
                .unwrap();
            if index % 3 != 0 {
                let mut tx = database.begin().await.unwrap();
                OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
                    .await
                    .unwrap();
                OrganizationModule::refresh_profile_in_transaction(
                    &mut tx,
                    user.user_id(),
                    VerifiedUserProfile::new(
                        Some(&format!("Person {index}")),
                        Some(&format!("person{index}@example.test")),
                        Some(true),
                        None,
                    ),
                    UnixNanos::new(12),
                )
                .await
                .unwrap();
                tx.commit().await.unwrap();
            }
            self.members.push(user.user_id().clone());
            match index {
                // A Member and, where the fixture has one, a designated Owner.
                1 | 4 => self.disabled.push(user.user_id().clone()),
                2 => co_owner = Some(user),
                _ => {}
            }
        }
        self.members.sort();
        self.disabled.sort();
        co_owner
    }

    /// Gives the Workspace `rows` Agents and one deleted Agent.
    async fn add_agents(&mut self, rows: usize, co_owner: Option<&AuthenticatedUser>) {
        let (module, workspace) = (&self.module, self.workspace.id());
        for index in 0..=rows {
            let creator = co_owner.filter(|_| index % 2 == 1).unwrap_or(&self.owner);
            let issued = module
                .create_agent(
                    &change(creator.clone(), 13, '3'),
                    &RequestId::generate(),
                    workspace,
                    AgentDisplayName::parse(&format!("Agent {index}")).unwrap(),
                    (index % 3 == 0).then_some(UnixNanos::new(1_000)),
                )
                .await
                .unwrap();
            let id = issued.inspection.agent.principal().id().clone();
            let context = change(self.owner.clone(), 14, '4');
            if index == rows {
                // A deleted Agent is in no list.
                let removal = AccessRemovalTarget::Agent(workspace, &id, &IfMatch::any());
                remove_access(module, &context, removal).await.unwrap();
                continue;
            }
            if index == 0 {
                module
                    .set_agent_state(
                        &context,
                        workspace,
                        &id,
                        &IfMatch::any(),
                        AgentState::Disabled,
                    )
                    .await
                    .unwrap();
            }
            self.agents.push(id);
        }
        self.agents.sort();
    }

    /// Gives the first Owner a Membership in `rows + 1` Workspaces, and the
    /// Organization one more Workspace.
    async fn add_workspaces(&mut self, rows: usize, co_owner: Option<&AuthenticatedUser>) {
        let (module, owner) = (&self.module, &self.owner);
        self.workspaces.push(self.workspace.id().clone());
        for index in (1..rows).rev() {
            let other = module
                .create(
                    &change(owner.clone(), 15, '5'),
                    WorkspaceDisplayName::parse(&format!("Lists {index:02}")).unwrap(),
                )
                .await
                .unwrap();
            // The first Owner is not the only designated Owner of this one.
            if let Some(co_owner) = co_owner.filter(|_| index % 2 == 0) {
                module
                    .set_membership(
                        &change(owner.clone(), 16, '6'),
                        other.id(),
                        co_owner,
                        WorkspaceRole::Owner,
                    )
                    .await
                    .unwrap();
            }
            if index == 1 {
                module
                    .archive(&change(owner.clone(), 17, '7'), other.id(), &IfMatch::any())
                    .await
                    .unwrap();
            }
            self.workspaces.push(other.id().clone());
        }
        // The first Owner is a Member of one of the outsider's Workspaces and
        // holds no Membership in the other.
        let outsider = organization_user(
            module.database.clone(),
            "user:lists:outsider",
            OrganizationRole::Member,
        )
        .await;
        let mut created = Vec::new();
        for name in ["Joined", "Elsewhere"] {
            let workspace = module
                .create(
                    &change(outsider.clone(), 18, '8'),
                    WorkspaceDisplayName::parse(name).unwrap(),
                )
                .await
                .unwrap();
            created.push(workspace.id().clone());
        }
        let [joined, elsewhere] = created.try_into().unwrap();
        module
            .set_membership(
                &change(outsider, 19, '9'),
                &joined,
                owner,
                WorkspaceRole::Member,
            )
            .await
            .unwrap();
        self.workspaces.push(joined);
        self.workspaces.sort();
        self.every_workspace.clone_from(&self.workspaces);
        self.every_workspace.push(elsewhere);
        self.every_workspace.sort();
    }

    /// Runs one list and returns its rows with the statements it sent.
    async fn sent<T>(&self, list: impl Future<Output = Vec<T>>) -> (usize, u64) {
        let before = self.fixture.statements_sent();
        let rows = list.await.len();
        (rows, self.fixture.statements_sent() - before)
    }

    /// Runs every list once. Returns the rows each one returned and the
    /// statements it sent, by list.
    async fn sent_by_list(&self) -> BTreeMap<&'static str, (usize, u64)> {
        let (module, owner, workspace) = (&self.module, &self.owner, self.workspace.id());
        let page = coral_test_support::page_request(None, 20);
        let mut sent = BTreeMap::new();
        sent.insert(
            "Workspace Member inspections",
            self.sent(async {
                module
                    .inspect_memberships(owner, workspace, &page)
                    .await
                    .unwrap()
                    .items
            })
            .await,
        );
        sent.insert(
            "Workspace Memberships",
            self.sent(async { module.list_memberships(owner, workspace).await.unwrap() })
                .await,
        );
        sent.insert(
            "Workspace Owners",
            self.sent(async {
                module
                    .list_owners(owner, workspace, &page)
                    .await
                    .unwrap()
                    .items
            })
            .await,
        );
        sent.insert(
            "Agent inspections",
            self.sent(async {
                module
                    .inspect_agents(
                        owner,
                        workspace,
                        &coral_test_support::page_request(None, 20),
                    )
                    .await
                    .unwrap()
                    .items
            })
            .await,
        );
        sent.insert(
            "Agents",
            self.sent(async { module.list_agents(owner, workspace).await.unwrap() })
                .await,
        );
        sent.insert(
            "Workspace inspections",
            self.sent(async { module.inspect_workspaces(owner).await.unwrap().workspaces })
                .await,
        );
        sent.insert(
            "Workspaces",
            self.sent(async { module.list(owner).await.unwrap() }).await,
        );
        sent.insert(
            "Sign-in choices",
            self.sent(async { module.list_sign_in_choices(owner.user_id()).await.unwrap() })
                .await,
        );
        sent.insert(
            "Organization Workspaces",
            self.sent(async {
                module
                    .list_organization_workspaces(
                        owner,
                        &coral_test_support::page_request(None, 20),
                    )
                    .await
                    .unwrap()
                    .items
            })
            .await,
        );
        sent.insert(
            "Organization Memberships",
            self.sent(async {
                crate::tests::list_organization_memberships_page(
                    &self.organization,
                    owner,
                    &coral_test_support::page_request(None, 20),
                )
                .await
                .unwrap()
                .items
            })
            .await,
        );
        sent.insert(
            "Workspaces with one designated Owner",
            self.sent(self.sole_owner_workspaces(owner.user_id())).await,
        );
        sent
    }

    /// The Workspaces where `user` is the only designated Owner.
    async fn sole_owner_workspaces(&self, user: &UserId) -> Vec<WorkspaceId> {
        let mut tx = self.module.database.begin_read_snapshot().await.unwrap();
        let sole = crate::repository::sole_owner_workspace_ids(&mut tx, user)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        sole
    }
}

/// The text two values share when every field of them is equal, for views
/// that carry no equality of their own.
fn shown(value: &impl Debug) -> String {
    format!("{value:#?}")
}

// Catches: a list that reads about its rows one row at a time. Each such read
// is a round trip to the database inside the list's read snapshot, so the
// list slows with every row it has.
#[tokio::test]
async fn a_list_sends_as_many_statements_for_twelve_rows_as_for_two() {
    let few = lists(2).await.sent_by_list().await;
    let many = lists(12).await.sent_by_list().await;

    assert_eq!(
        few.keys().collect::<Vec<_>>(),
        many.keys().collect::<Vec<_>>()
    );
    for ((list, (few_rows, few_sent)), (many_rows, many_sent)) in few.iter().zip(many.values()) {
        assert!(
            few_rows < many_rows,
            "{list}: the larger fixture lists more rows than {few_rows}: {many_rows}"
        );
        assert_eq!(few_sent, many_sent, "{list}");
    }
}

// Catches: a list that reads about all its rows at once and then gives a row
// what it read about another row, drops a row that has nothing stored about
// it, keeps a row that is not in the list, or returns the rows in an order
// other than the one a row-by-row read returned.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one fixture is compared with a row-by-row read of each list"
)]
async fn a_list_returns_each_row_as_its_own_inspection_does_in_the_order_of_the_list() {
    let lists = lists(12).await;
    let (module, owner, workspace) = (&lists.module, &lists.owner, lists.workspace.id());

    // Members, ordered by User.
    let mut members = Vec::new();
    for user in &lists.members {
        let (membership, metadata, enabled) = module
            .inspect_membership(owner, workspace, user)
            .await
            .unwrap();
        let profile = module
            .inspect_user_profile(owner, workspace, user)
            .await
            .unwrap();
        members.push((membership, metadata, profile, enabled));
    }
    let paged_members = coral_test_support::read_pages(3, |request| {
        let (module, owner, workspace) = (module.clone(), owner.clone(), workspace.clone());
        async move {
            module
                .inspect_memberships(&owner, &workspace, &request)
                .await
        }
    })
    .await
    .into_iter()
    .flatten()
    .collect::<Vec<_>>();
    assert_eq!(shown(&paged_members), shown(&members));
    assert_eq!(
        module.list_memberships(owner, workspace).await.unwrap(),
        members
            .iter()
            .map(|(membership, ..)| membership.clone())
            .collect::<Vec<_>>()
    );
    let disabled = members
        .iter()
        .filter(|(_, _, _, enabled)| !enabled)
        .map(|(membership, ..)| membership.user_id().clone())
        .collect::<Vec<_>>();
    assert_eq!(disabled, lists.disabled);

    // Designated Owners, in the order of the Members.
    let owners = members
        .iter()
        .filter(|(membership, ..)| membership.role() == WorkspaceRole::Owner)
        .map(|(_, _, profile, enabled)| WorkspaceOwner {
            profile: profile.clone(),
            enabled: *enabled,
        })
        .collect::<Vec<_>>();
    assert!(owners.iter().any(|owner| !owner.enabled));
    let paged_owners = coral_test_support::read_pages(3, |request| {
        let (module, owner, workspace) = (module.clone(), owner.clone(), workspace.clone());
        async move { module.list_owners(&owner, &workspace, &request).await }
    })
    .await
    .into_iter()
    .flatten()
    .collect::<Vec<_>>();
    assert_eq!(shown(&paged_owners), shown(&owners));

    // Agents, ordered by id.
    let listed = module.list_agents(owner, workspace).await.unwrap();
    let mut agents = Vec::new();
    for id in &lists.agents {
        agents.push(module.inspect_agent(owner, workspace, id).await.unwrap());
    }
    let paged_agents = coral_test_support::read_pages(3, |request| {
        let (module, owner, workspace) = (module.clone(), owner.clone(), workspace.clone());
        async move { module.inspect_agents(&owner, &workspace, &request).await }
    })
    .await
    .into_iter()
    .flatten()
    .collect::<Vec<_>>();
    assert_eq!(shown(&paged_agents), shown(&agents));
    let mut ids = listed
        .iter()
        .map(|agent| agent.principal().id().clone())
        .collect::<Vec<_>>();
    ids.sort();
    assert_eq!(ids, lists.agents);

    // The User's Workspaces, in listing order, with the User's own profile.
    let inspected = module.inspect_workspaces(owner).await.unwrap();
    let mut workspaces = Vec::new();
    for listed in module.list(owner).await.unwrap() {
        workspaces.push(module.inspect_workspace(owner, listed.id()).await.unwrap());
        assert_eq!(
            inspected.profile,
            module
                .inspect_user_profile(owner, listed.id(), owner.user_id())
                .await
                .unwrap()
        );
    }
    assert_eq!(shown(&inspected.workspaces), shown(&workspaces));
    let mut ids = inspected
        .workspaces
        .iter()
        .map(|(evidence, _)| evidence.workspace().id().clone())
        .collect::<Vec<_>>();
    ids.sort();
    assert_eq!(ids, lists.workspaces);
    let roles = inspected
        .workspaces
        .iter()
        .map(|(evidence, _)| evidence.effective_role());
    assert!(roles.clone().any(|role| role == WorkspaceRole::Member));
    assert!(roles.clone().any(|role| role == WorkspaceRole::Owner));

    // Every Workspace of the Organization, in the stable order of Workspaces.
    let mut tx = module.database.begin_read_snapshot().await.unwrap();
    let ids = module.workspace_ids_in_transaction(&mut tx).await.unwrap();
    tx.commit().await.unwrap();
    let mut every_workspace = Vec::new();
    for id in &ids {
        every_workspace.push(
            module
                .inspect_organization_workspace(owner, id)
                .await
                .unwrap(),
        );
    }
    let paged_every_workspace = coral_test_support::read_pages(3, |request| {
        let (module, owner) = (module.clone(), owner.clone());
        async move { module.list_organization_workspaces(&owner, &request).await }
    })
    .await
    .into_iter()
    .flatten()
    .collect::<Vec<_>>();
    assert_eq!(shown(&paged_every_workspace), shown(&every_workspace));
    let mut sorted = ids.clone();
    sorted.sort();
    assert_eq!(sorted, lists.every_workspace);

    // Organization Memberships, ordered by User. An enabled User inspects
    // their own; a disabled one cannot, and is a Member of the Workspace.
    let listed = coral_test_support::read_pages(3, |request| {
        let (organization, owner) = (lists.organization.clone(), owner.clone());
        async move {
            crate::tests::list_organization_memberships_page(&organization, &owner, &request).await
        }
    })
    .await
    .into_iter()
    .flatten()
    .collect::<Vec<_>>();
    for (membership, profile) in &listed {
        let user = membership.user_id();
        if membership.enabled() {
            let own = AuthenticatedUser::organization_member(user.clone(), membership.role());
            assert_eq!(
                (membership.clone(), profile.clone()),
                lists
                    .organization
                    .inspect_current_membership(&own)
                    .await
                    .unwrap()
            );
        } else {
            assert!(lists.disabled.contains(user), "{user}");
            assert_eq!(
                profile,
                &module
                    .inspect_user_profile(owner, workspace, user)
                    .await
                    .unwrap()
            );
        }
    }
    let users = listed
        .iter()
        .map(|(membership, _)| membership.user_id().clone())
        .collect::<Vec<_>>();
    let mut expected = lists.members.clone();
    expected.push(UserId::parse("user:lists:outsider").unwrap());
    assert_eq!(users, expected);

    // The Workspaces a User is the only designated Owner of, in the stable
    // order of Workspaces.
    for user in &lists.members {
        let sole = every_workspace
            .iter()
            .filter(|found| {
                found
                    .owners
                    .iter()
                    .map(|owner| &owner.profile.user_id)
                    .eq([user])
            })
            .map(|found| found.workspace.id().clone())
            .collect::<Vec<_>>();
        assert_eq!(lists.sole_owner_workspaces(user).await, sole, "{user}");
    }
    assert_ne!(lists.sole_owner_workspaces(owner.user_id()).await, []);
}

// Catches: a deleted cursor row breaking continuation, or an oversized page
// request escaping domain bounds.
#[tokio::test]
async fn paged_workspace_lists_continue_past_a_deleted_cursor_and_bound_page_size() {
    let lists = lists(4).await;
    let (module, owner, workspace) = (&lists.module, &lists.owner, lists.workspace.id());

    assert!(matches!(
        module
            .inspect_agents(
                owner,
                workspace,
                &coral_test_support::page_request(None, crate::MAX_LIST_PAGE_SIZE + 1),
            )
            .await,
        Err(crate::Error::InvalidInput(_))
    ));
    assert!(matches!(
        module
            .inspect_memberships(
                owner,
                workspace,
                &coral_test_support::page_request(None, crate::MAX_LIST_PAGE_SIZE + 1),
            )
            .await,
        Err(crate::Error::InvalidInput(_))
    ));
    assert!(matches!(
        module
            .list_owners(
                owner,
                workspace,
                &coral_test_support::page_request(None, crate::MAX_LIST_PAGE_SIZE + 1),
            )
            .await,
        Err(crate::Error::InvalidInput(_))
    ));
    assert!(matches!(
        module
            .list_organization_workspaces(
                owner,
                &coral_test_support::page_request(None, crate::MAX_LIST_PAGE_SIZE + 1),
            )
            .await,
        Err(crate::Error::InvalidInput(_))
    ));
    assert!(matches!(
        crate::tests::list_organization_memberships_page(
            &lists.organization,
            owner,
            &coral_test_support::page_request(None, crate::MAX_LIST_PAGE_SIZE + 1),
        )
        .await,
        Err(crate::Error::InvalidInput(_))
    ));

    let first_agent = module
        .inspect_agents(owner, workspace, &coral_test_support::page_request(None, 1))
        .await
        .unwrap();
    let deleted_cursor = first_agent.next_after.expect("more Agents follow");
    remove_access(
        module,
        &change(owner.clone(), 99, 'a'),
        AccessRemovalTarget::Agent(workspace, &deleted_cursor, &IfMatch::any()),
    )
    .await
    .unwrap();
    let after_deleted = module
        .inspect_agents(
            owner,
            workspace,
            &coral_test_support::page_request(Some(deleted_cursor), 10),
        )
        .await
        .unwrap();
    let remaining_ids = after_deleted
        .items
        .iter()
        .map(|view| view.agent.principal().id().clone())
        .collect::<Vec<_>>();
    assert_eq!(
        remaining_ids,
        lists.agents.iter().skip(1).cloned().collect::<Vec<_>>()
    );
}

#[test]
fn workspace_page_keys_round_trip_valid_cursors_and_refuse_invalid_text() {
    use coral_db::PageKey;

    fn check<K: PageKey + PartialEq + Debug>(valid: &[&str], refused: &[&str]) {
        for cursor in valid {
            let parsed = K::from_cursor(cursor).unwrap_or_else(|| panic!("{cursor} is valid"));
            assert_eq!(parsed.to_cursor(), *cursor);
        }
        for bad in refused {
            assert_eq!(K::from_cursor(bad), None, "{bad:?}");
        }
    }

    check::<UserId>(&["user:01", "ada"], &["", "has space", "ctrl\0", "line\n"]);
    check::<PrincipalId>(
        &["agent:00000000-0000-4000-8000-000000000001"],
        &["", "has space", "tab\t"],
    );
    check::<WorkspaceId>(
        &["a0000000-0000-4000-8000-00000000000b"],
        &[
            "",
            "not-a-uuid",
            "A0000000-0000-4000-8000-00000000000B",
            "a000000000004000800000000000000b",
        ],
    );
}

async fn set_profile(
    database: &coral_db::Database,
    user: &UserId,
    name: Option<&str>,
    email: Option<&str>,
) {
    let mut tx = database.begin().await.unwrap();
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    OrganizationModule::refresh_profile_in_transaction(
        &mut tx,
        user,
        VerifiedUserProfile::new(name, email, Some(true), None),
        UnixNanos::new(50),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
}

struct SortedListFixture {
    _db: TestDatabase,
    module: WorkspaceModule,
    alberto: AuthenticatedUser,
    saul: AuthenticatedUser,
    brad: AuthenticatedUser,
    anna: AuthenticatedUser,
    ws_alpha: Workspace,
    ws_beta: Workspace,
    ws_gamma: Workspace,
}

async fn sorted_list_fixture() -> SortedListFixture {
    let (fixture, module) = test_module().await;
    let db = module.database.clone();

    let alberto = organization_user(db.clone(), "u-zz-alberto", OrganizationRole::Owner).await;
    let saul = organization_user(db.clone(), "u-aa-saul", OrganizationRole::Member).await;
    let brad = organization_user(db.clone(), "u-mm-brad", OrganizationRole::Member).await;
    let anna = organization_user(db.clone(), "u-bb-anna", OrganizationRole::Member).await;
    for (user, name, email) in [
        (
            &alberto,
            Some("Alberto Morabito"),
            Some("alberto@withcoral.com"),
        ),
        (&saul, Some("Saúl Hernandez"), Some("saul@withcoral.com")),
        (&brad, None, Some("brad@withcoral.com")),
        (&anna, None, Some("anna%100_@withcoral.com")),
    ] {
        set_profile(&db, user.user_id(), name, email).await;
    }

    let ws_beta = module
        .create(
            &change(alberto.clone(), 10, '1'),
            WorkspaceDisplayName::parse("Beta Ops").unwrap(),
        )
        .await
        .unwrap();
    let ws_alpha = module
        .create(
            &change(alberto.clone(), 11, '2'),
            WorkspaceDisplayName::parse("alpha core").unwrap(),
        )
        .await
        .unwrap();
    let ws_gamma = module
        .create(
            &change(alberto.clone(), 12, '3'),
            WorkspaceDisplayName::parse("Gamma Lab").unwrap(),
        )
        .await
        .unwrap();
    module
        .archive(
            &change(alberto.clone(), 13, '4'),
            ws_gamma.id(),
            &IfMatch::any(),
        )
        .await
        .unwrap();

    for (user, role) in [
        (&saul, WorkspaceRole::Owner),
        (&brad, WorkspaceRole::Member),
        (&anna, WorkspaceRole::Member),
    ] {
        module
            .set_membership(&change(alberto.clone(), 14, '5'), ws_beta.id(), user, role)
            .await
            .unwrap();
    }
    set_upstream_disabled(&db, saul.user_id(), true).await;
    module
        .set_membership(
            &change(alberto.clone(), 15, '6'),
            ws_alpha.id(),
            &brad,
            WorkspaceRole::Owner,
        )
        .await
        .unwrap();

    SortedListFixture {
        _db: fixture,
        module,
        alberto,
        saul,
        brad,
        anna,
        ws_alpha,
        ws_beta,
        ws_gamma,
    }
}

async fn walk_workspace_members(
    f: &SortedListFixture,
    order: crate::MemberOrder,
    role: Option<WorkspaceRole>,
    query: Option<&str>,
) -> Vec<UserId> {
    let mut after = None;
    let mut out = Vec::new();
    loop {
        let page = f
            .module
            .inspect_memberships_query(
                &f.alberto,
                f.ws_beta.id(),
                &crate::WorkspaceMembershipQuery {
                    page: crate::ListQuery {
                        order,
                        after,
                        size: coral_db::PageSize::new(2).unwrap(),
                        query: query.map(str::to_owned),
                    },
                    role,
                },
            )
            .await
            .unwrap();
        out.extend(
            page.items
                .into_iter()
                .map(|(m, _, _, _)| m.user_id().clone()),
        );
        match page.next_after {
            Some(cursor) => {
                let parsed = crate::MemberCursor::from_workspace_cursor(order, &cursor.to_cursor())
                    .expect("cursor parses");
                assert_eq!(parsed, cursor);
                after = Some(parsed);
            }
            None => break,
        }
    }
    out
}

async fn walk_org_workspaces(
    f: &SortedListFixture,
    order: crate::OrganizationWorkspaceOrder,
    state: Option<crate::WorkspaceState>,
    query: Option<&str>,
) -> Vec<WorkspaceId> {
    let mut after = None;
    let mut out = Vec::new();
    loop {
        let page = f
            .module
            .list_organization_workspaces_query(
                &f.alberto,
                &crate::OrganizationWorkspaceQuery {
                    page: crate::ListQuery {
                        order,
                        after,
                        size: coral_db::PageSize::new(2).unwrap(),
                        query: query.map(str::to_owned),
                    },
                    state,
                },
            )
            .await
            .unwrap();
        out.extend(page.items.into_iter().map(|w| w.workspace.id().clone()));
        match page.next_after {
            Some(cursor) => {
                let parsed =
                    crate::OrganizationWorkspaceCursor::from_cursor(order, &cursor.to_cursor())
                        .expect("cursor parses");
                assert_eq!(parsed, cursor);
                after = Some(parsed);
            }
            None => break,
        }
    }
    out
}

async fn walk_agents(
    f: &SortedListFixture,
    now: UnixNanos,
    order: crate::AgentOrder,
    status: Option<crate::AgentStatusFilter>,
    query: Option<&str>,
) -> Vec<PrincipalId> {
    let mut after = None;
    let mut out = Vec::new();
    loop {
        let page = f
            .module
            .inspect_agents_query(
                &f.alberto,
                f.ws_beta.id(),
                now,
                &crate::AgentQuery {
                    page: crate::ListQuery {
                        order,
                        after,
                        size: coral_db::PageSize::new(2).unwrap(),
                        query: query.map(str::to_owned),
                    },
                    status,
                },
            )
            .await
            .unwrap();
        out.extend(
            page.items
                .into_iter()
                .map(|v| v.agent.principal().id().clone()),
        );
        match page.next_after {
            Some(cursor) => {
                let parsed = crate::AgentCursor::from_cursor(order, &cursor.to_cursor())
                    .expect("cursor parses");
                assert_eq!(parsed, cursor);
                after = Some(parsed);
            }
            None => break,
        }
    }
    out
}

// Catches: workspace members ignoring sort order, dropping/duplicating rows
// across composite keyset pages, or mis-applying role/query filters or cursors.
#[tokio::test]
async fn workspace_members_sort_filter_page_and_reject_mismatched_cursors() {
    let f = sorted_list_fixture().await;
    let (alberto, saul, anna, brad) = (
        f.alberto.user_id().clone(),
        f.saul.user_id().clone(),
        f.anna.user_id().clone(),
        f.brad.user_id().clone(),
    );

    assert_eq!(
        walk_workspace_members(&f, crate::MemberOrder::NameAsc, None, None).await,
        vec![alberto.clone(), saul.clone(), anna.clone(), brad.clone()]
    );
    assert_eq!(
        walk_workspace_members(&f, crate::MemberOrder::NameDesc, None, None).await,
        vec![saul.clone(), alberto.clone(), brad.clone(), anna.clone()]
    );
    assert_eq!(
        walk_workspace_members(&f, crate::MemberOrder::EmailAsc, None, None).await,
        vec![alberto.clone(), anna.clone(), brad.clone(), saul.clone()]
    );
    assert_eq!(
        walk_workspace_members(&f, crate::MemberOrder::RoleAsc, None, None).await,
        vec![alberto.clone(), saul.clone(), anna.clone(), brad.clone()]
    );
    assert_eq!(
        walk_workspace_members(&f, crate::MemberOrder::RoleDesc, None, None).await,
        vec![anna.clone(), brad.clone(), alberto.clone(), saul.clone()]
    );
    assert_eq!(
        walk_workspace_members(&f, crate::MemberOrder::StateAsc, None, None).await,
        vec![alberto.clone(), anna.clone(), brad.clone(), saul.clone()]
    );
    assert_eq!(
        walk_workspace_members(&f, crate::MemberOrder::StateDesc, None, None).await,
        vec![saul, alberto.clone(), anna.clone(), brad]
    );
    assert_eq!(
        walk_workspace_members(
            &f,
            crate::MemberOrder::NameAsc,
            Some(WorkspaceRole::Member),
            Some("%100_"),
        )
        .await,
        vec![anna]
    );
    assert!(matches!(
        f.module
            .inspect_memberships_query(
                &f.alberto,
                f.ws_beta.id(),
                &crate::WorkspaceMembershipQuery {
                    page: crate::ListQuery {
                        order: crate::MemberOrder::NameAsc,
                        after: Some(crate::MemberCursor::UserId(alberto)),
                        size: coral_db::PageSize::new(2).unwrap(),
                        query: None,
                    },
                    role: None,
                },
            )
            .await,
        Err(crate::Error::InvalidInput(_))
    ));
}

// Catches: workspace owners ignoring sort order, query filters, or mismatched cursors.
#[tokio::test]
async fn workspace_owners_sort_filter_and_reject_mismatched_cursors() {
    let f = sorted_list_fixture().await;
    let (alberto, saul) = (f.alberto.user_id().clone(), f.saul.user_id().clone());

    let owners_p1 = f
        .module
        .list_owners_query(
            &f.brad,
            f.ws_beta.id(),
            &crate::WorkspaceOwnerQuery {
                order: crate::MemberOrder::NameDesc,
                after: None,
                size: coral_db::PageSize::new(1).unwrap(),
                query: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        owners_p1
            .items
            .iter()
            .map(|o| o.profile.user_id.clone())
            .collect::<Vec<_>>(),
        vec![saul.clone()]
    );
    let owners_p2 = f
        .module
        .list_owners_query(
            &f.brad,
            f.ws_beta.id(),
            &crate::WorkspaceOwnerQuery {
                order: crate::MemberOrder::NameDesc,
                after: owners_p1.next_after,
                size: coral_db::PageSize::new(1).unwrap(),
                query: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        owners_p2
            .items
            .iter()
            .map(|o| o.profile.user_id.clone())
            .collect::<Vec<_>>(),
        vec![alberto.clone()]
    );
    assert!(owners_p2.next_after.is_none());
    let owners_filtered = f
        .module
        .list_owners_query(
            &f.brad,
            f.ws_beta.id(),
            &crate::WorkspaceOwnerQuery {
                order: crate::MemberOrder::NameAsc,
                after: None,
                size: coral_db::PageSize::new(10).unwrap(),
                query: Some("saúl".to_string()),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        owners_filtered
            .items
            .iter()
            .map(|o| o.profile.user_id.clone())
            .collect::<Vec<_>>(),
        vec![saul]
    );
    assert!(matches!(
        f.module
            .list_owners_query(
                &f.brad,
                f.ws_beta.id(),
                &crate::WorkspaceOwnerQuery {
                    order: crate::MemberOrder::EmailAsc,
                    after: Some(crate::MemberCursor::UserId(alberto)),
                    size: coral_db::PageSize::new(2).unwrap(),
                    query: None,
                },
            )
            .await,
        Err(crate::Error::InvalidInput(_))
    ));
}

// Catches: organization workspaces ignoring sort order, state/owner-email filters,
// or mismatched cursors on SQLite or Postgres.
#[tokio::test]
async fn organization_workspaces_sort_filter_page_and_reject_mismatched_cursors() {
    let f = sorted_list_fixture().await;
    assert_eq!(
        walk_org_workspaces(&f, crate::OrganizationWorkspaceOrder::NameAsc, None, None).await,
        vec![
            f.ws_alpha.id().clone(),
            f.ws_beta.id().clone(),
            f.ws_gamma.id().clone(),
        ]
    );
    assert_eq!(
        walk_org_workspaces(&f, crate::OrganizationWorkspaceOrder::NameDesc, None, None).await,
        vec![
            f.ws_gamma.id().clone(),
            f.ws_beta.id().clone(),
            f.ws_alpha.id().clone(),
        ]
    );
    assert_eq!(
        walk_org_workspaces(&f, crate::OrganizationWorkspaceOrder::StateDesc, None, None).await,
        vec![
            f.ws_gamma.id().clone(),
            f.ws_alpha.id().clone(),
            f.ws_beta.id().clone(),
        ]
    );
    assert_eq!(
        walk_org_workspaces(
            &f,
            crate::OrganizationWorkspaceOrder::NameAsc,
            Some(crate::WorkspaceState::Archived),
            None,
        )
        .await,
        vec![f.ws_gamma.id().clone()]
    );
    assert_eq!(
        walk_org_workspaces(
            &f,
            crate::OrganizationWorkspaceOrder::NameAsc,
            None,
            Some("brad@")
        )
        .await,
        vec![f.ws_alpha.id().clone()]
    );
    assert!(matches!(
        f.module
            .list_organization_workspaces_query(
                &f.alberto,
                &crate::OrganizationWorkspaceQuery {
                    page: crate::ListQuery {
                        order: crate::OrganizationWorkspaceOrder::NameAsc,
                        after: Some(crate::OrganizationWorkspaceCursor::WorkspaceId(
                            f.ws_alpha.id().clone(),
                        )),
                        size: coral_db::PageSize::new(2).unwrap(),
                        query: None,
                    },
                    state: None,
                },
            )
            .await,
        Err(crate::Error::InvalidInput(_))
    ));
}

async fn seed_agents(f: &SortedListFixture) -> (PrincipalId, PrincipalId, PrincipalId) {
    let zeta = f
        .module
        .create_agent(
            &change(f.alberto.clone(), 20, 'a'),
            &RequestId::generate(),
            f.ws_beta.id(),
            AgentDisplayName::parse("Zeta Bot").unwrap(),
            None,
        )
        .await
        .unwrap()
        .inspection
        .agent;
    let alpha = f
        .module
        .create_agent(
            &change(f.alberto.clone(), 21, 'b'),
            &RequestId::generate(),
            f.ws_beta.id(),
            AgentDisplayName::parse("alpha runner").unwrap(),
            Some(UnixNanos::new(500)),
        )
        .await
        .unwrap()
        .inspection
        .agent;
    f.module
        .set_membership(
            &change(f.alberto.clone(), 22, 'c'),
            f.ws_beta.id(),
            &f.brad,
            WorkspaceRole::Owner,
        )
        .await
        .unwrap();
    let mid = f
        .module
        .create_agent(
            &change(f.brad.clone(), 23, 'd'),
            &RequestId::generate(),
            f.ws_beta.id(),
            AgentDisplayName::parse("Mid Sync").unwrap(),
            None,
        )
        .await
        .unwrap()
        .inspection
        .agent;
    f.module
        .set_agent_state(
            &change(f.alberto.clone(), 24, 'e'),
            f.ws_beta.id(),
            mid.principal().id(),
            &IfMatch::any(),
            AgentState::Disabled,
        )
        .await
        .unwrap();
    (
        alpha.principal().id().clone(),
        mid.principal().id().clone(),
        zeta.principal().id().clone(),
    )
}

// Catches: workspace agents ignoring Name/Status/Creator sort order, live
// readiness status filters, text queries, or mismatched cursors.
#[tokio::test]
async fn workspace_agents_sort_filter_page_and_reject_mismatched_cursors() {
    let f = sorted_list_fixture().await;
    let (alpha_id, mid_id, zeta_id) = seed_agents(&f).await;
    let now = UnixNanos::new(600);

    assert_eq!(
        walk_agents(&f, now, crate::AgentOrder::NameAsc, None, None).await,
        vec![alpha_id.clone(), mid_id.clone(), zeta_id.clone()]
    );
    assert_eq!(
        walk_agents(&f, now, crate::AgentOrder::NameDesc, None, None).await,
        vec![zeta_id.clone(), mid_id.clone(), alpha_id.clone()]
    );
    assert_eq!(
        walk_agents(&f, now, crate::AgentOrder::StatusAsc, None, None).await,
        vec![alpha_id.clone(), mid_id.clone(), zeta_id.clone()]
    );
    assert_eq!(
        walk_agents(&f, now, crate::AgentOrder::StatusDesc, None, None).await,
        vec![zeta_id.clone(), alpha_id.clone(), mid_id.clone()]
    );
    assert_eq!(
        walk_agents(&f, now, crate::AgentOrder::CreatorAsc, None, None).await,
        vec![alpha_id.clone(), zeta_id.clone(), mid_id.clone()]
    );
    assert_eq!(
        walk_agents(
            &f,
            now,
            crate::AgentOrder::NameAsc,
            Some(crate::AgentStatusFilter::Ready),
            None,
        )
        .await,
        vec![zeta_id]
    );
    assert_eq!(
        walk_agents(
            &f,
            now,
            crate::AgentOrder::NameAsc,
            Some(crate::AgentStatusFilter::Blocked),
            Some("sync"),
        )
        .await,
        vec![mid_id]
    );
    assert!(matches!(
        f.module
            .inspect_agents_query(
                &f.alberto,
                f.ws_beta.id(),
                now,
                &crate::AgentQuery {
                    page: crate::ListQuery {
                        order: crate::AgentOrder::StatusAsc,
                        after: Some(crate::AgentCursor::AgentId(alpha_id)),
                        size: coral_db::PageSize::new(2).unwrap(),
                        query: None,
                    },
                    status: None,
                },
            )
            .await,
        Err(crate::Error::InvalidInput(_))
    ));
}
