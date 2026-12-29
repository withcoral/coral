mod accounts;
mod agents;
mod builtin_catalog;
mod directory_provisioning;
mod logins;
mod owner_transfer;
mod people_directory;
mod providers;
mod provisional;
mod repository;
mod search_eval;
mod setup;
mod shared_tools;
mod sub_agent_model;
mod tool_removal;
mod upstream_lifecycle;
mod workspaces;

use super::*;
use coral_catalog::AuthoredToolKind;
use coral_test_support::provision_user;
use coral_tools::{
    AuthoredToolDescription, AuthoredToolSource, PrivateToolChangeContext, PrivateToolModule,
    PrivateToolPath, PrivateToolSave,
};
use coral_workspace::{
    AuthenticatedPrincipal, AuthenticatedUser, IfMatch, OrganizationModule, OrganizationRole,
    RequestId, TraceId, WorkspaceDisplayName,
};
use repository::{EventFault, fixture};

/// Minimal administration test base over an isolated [`TestDatabase`] and
/// [`WorkspaceModule`]. Heavy dependencies (V8 compiler, Provider catalog,
/// credential vault, search index) stay opt-in.
pub(crate) struct TestBase {
    pub(crate) db: coral_test_support::TestDatabase,
    pub(crate) database: Arc<Database>,
    pub(crate) workspaces: WorkspaceModule,
    compiler: Arc<dyn coral_run_executor::CompilerClient>,
}

impl TestBase {
    /// Base over the production migration plan.
    pub(crate) async fn new() -> Self {
        Self::from_db(
            coral_test_support::TestDatabase::new(coral_db::migration_plan())
                .await
                .expect("create administration test database"),
            coral_run_executor::testing::LazyTestCompiler::client(),
        )
    }

    /// Base over the fault-trigger migration plan ([`repository::fixture`]).
    pub(crate) async fn with_faults() -> Self {
        Self::with_faults_and_compiler(coral_run_executor::testing::LazyTestCompiler::client())
            .await
    }

    pub(crate) async fn with_faults_and_compiler(
        compiler: Arc<dyn coral_run_executor::CompilerClient>,
    ) -> Self {
        Self::from_db(fixture().await, compiler)
    }

    fn from_db(
        db: coral_test_support::TestDatabase,
        compiler: Arc<dyn coral_run_executor::CompilerClient>,
    ) -> Self {
        let database = db.database();
        let workspaces = WorkspaceModule::new(database.clone());
        Self {
            db,
            database,
            workspaces,
            compiler,
        }
    }

    /// Provisions `id` in the Organization with `role`.
    pub(crate) async fn user(&self, id: &str, role: OrganizationRole) -> AuthenticatedUser {
        provision_user(self.database.clone(), id, role).await
    }

    /// Creates an active Workspace owned by `owner`.
    pub(crate) async fn create_workspace(
        &self,
        owner: &AuthenticatedUser,
        name: &str,
    ) -> coral_workspace::Workspace {
        self.workspaces
            .create(&change(owner), WorkspaceDisplayName::parse(name).unwrap())
            .await
            .unwrap()
    }

    /// Builds [`OrganizationModule`] over this base's database.
    pub(crate) fn organization(&self) -> OrganizationModule {
        OrganizationModule::new(self.database.clone())
    }

    /// Builds [`AccessLifecycleModule`] over this base's database and Workspaces.
    pub(crate) fn lifecycle(&self) -> AccessLifecycleModule {
        AccessLifecycleModule::new(self.database.clone(), self.workspaces.clone())
    }

    /// Opt-in [`PrivateToolModule`] sharing this base's lazy compiler.
    pub(crate) fn private_tools(&self) -> PrivateToolModule {
        PrivateToolModule::with_compiler_client(
            self.database.clone(),
            self.workspaces.clone(),
            self.compiler.clone(),
            coral_test_support::TEST_COMPILATION_TIMEOUT,
        )
    }

    /// Opt-in [`coral_tools::SharedToolModule`] sharing this base's lazy compiler.
    pub(crate) fn shared_tools(&self) -> coral_tools::SharedToolModule {
        coral_tools::SharedToolModule::with_compiler_client(
            self.database.clone(),
            self.workspaces.clone(),
            self.compiler.clone(),
            coral_test_support::TEST_COMPILATION_TIMEOUT,
        )
    }

    /// Opt-in [`coral_notifications::WebPush`] backed by a temporary vault.
    pub(crate) fn web_push(&self) -> (tempfile::TempDir, coral_notifications::WebPush) {
        let dir = tempfile::tempdir().unwrap();
        let push = coral_notifications::WebPush::new(
            self.database.clone(),
            coral_credentials::CredentialVault::open(&dir.path().join("vault")).unwrap(),
            Some(coral_outbound::PushHosts::default()),
            TEST_REEF_RESOURCE,
            coral_outbound::DestinationPolicy::default(),
        )
        .unwrap();
        (dir, push)
    }

    /// Registers a Web Push browser subscription for `user` through the
    /// production [`update_web_push`] boundary.
    pub(crate) async fn register_web_push(
        &self,
        push: &coral_notifications::WebPush,
        user: &AuthenticatedUser,
        url: &str,
        now: coral_db::UnixNanos,
    ) {
        const P256DH: &str = "BLn9b-VR0ca83knDNZ32dCHGyjJp-1riX9ZTN40MqV8K_LpQmLqxC_DoHvqvFXO_nGdAB4W9dogZb_sM-uV4JbY";
        let session =
            coral_auth::user_tokens::test_web_session_digest(&self.database, user.user_id(), now)
                .await
                .unwrap();
        crate::update_web_push(
            push,
            user,
            crate::SubscriptionChange::Register(&session),
            url,
            P256DH,
            "_ordMnz7uTCmrpBTeUV4Bw",
            now,
        )
        .await
        .unwrap();
    }
}

pub(crate) const TEST_OAUTH_CLIENT: &str = "https://client.example.test/oauth/client.json";
pub(crate) const TEST_REEF_RESOURCE: &str = "https://reef.example.test";

/// Test [`coral_auth::oauth_clients::ClientMetadataResolver`] that fails if any
/// client authentication attempt tries to make an outbound fetch.
pub(crate) struct NoFetch;

#[async_trait::async_trait]
impl coral_auth::oauth_clients::ClientMetadataResolver for NoFetch {
    async fn resolve(
        &self,
        _: &str,
    ) -> Result<
        coral_auth::oauth_clients::OAuthClientRegistration,
        coral_auth::oauth_clients::ClientMetadataError,
    > {
        panic!("client authentication must never fetch URLs")
    }
}

/// Redeems an authorization code for `user` and returns `(access_token, refresh_token)`.
pub(crate) async fn issue_user_tokens(
    database: &Arc<coral_db::Database>,
    tokens: &coral_auth::user_tokens::UserTokens,
    client: &coral_auth::oauth_clients::AuthenticatedClient,
    now: coral_db::UnixNanos,
    code: &str,
    user: &UserId,
    target: coral_auth::user_tokens::AccessTarget,
) -> (String, String) {
    use coral_auth::authorization_codes::{AuthorizationCodes, AuthorizationGrant, CodeRedemption};
    use coral_auth::user_tokens::AccessTarget;

    let resource = match &target {
        AccessTarget::PrivateMcp(ws) | AccessTarget::WorkspaceResource(ws) => {
            format!("https://mcp.example.test/workspaces/{ws}/mcp")
        }
        _ => TEST_REEF_RESOURCE.to_owned(),
    };
    let grant = AuthorizationGrant {
        user_id: user.to_string(),
        client_id: TEST_OAUTH_CLIENT.into(),
        redirect_uri: "http://127.0.0.1/callback".into(),
        code_challenge: "challenge".into(),
        resource: resource.clone(),
        workspace_id: None,
        refresh_eligible: true,
    };
    AuthorizationCodes::new(database.clone())
        .issue(code, &format!("sign-in-{code}"), &grant, now)
        .await
        .unwrap();
    let issued = tokens
        .redeem_code(
            code,
            CodeRedemption {
                client,
                redirect_uri: &grant.redirect_uri,
                code_challenge: "challenge",
                resource: &resource,
            },
            target,
            now,
        )
        .await
        .unwrap();
    (
        issued.access_token.access_token,
        issued.refresh_token.unwrap().expose().to_owned(),
    )
}

/// The precondition of a change to an Organization Membership that no change
/// has touched since the User's first sign-in.
const AT_FIRST_VERSION: IfMatch = IfMatch::version(coral_db::Version::FIRST);

/// The precondition that a resource's row is at its `count`th version, as a
/// caller holds who read the resource then.
pub(crate) fn at_version(count: i64) -> IfMatch {
    IfMatch::version(coral_db::Version::new(count).expect("a positive version"))
}

/// One change context per injected lifecycle-event failure. Each fails the owning
/// domain's real insert, so the whole removal must roll back on both databases.
fn failure_contexts(actor: &AuthenticatedUser, events: &[EventFault]) -> Vec<ChangeContext> {
    events.iter().map(|event| event.context(actor)).collect()
}

/// Exercise the same removal through the standalone wrapper and caller-owned facet.
#[derive(Clone, Copy)]
enum RemovalAttempt {
    CallerRollback,
    CallerFailure(EventFault),
    StandaloneFailure(EventFault),
}

impl RemovalAttempt {
    fn cases(events: &[EventFault]) -> Vec<Self> {
        std::iter::once(Self::CallerRollback)
            .chain(
                events.iter().flat_map(|event| {
                    [Self::StandaloneFailure(*event), Self::CallerFailure(*event)]
                }),
            )
            .collect()
    }

    async fn assert_rolled_back(
        self,
        lifecycle: &AccessLifecycleModule,
        database: &Database,
        actor: &AuthenticatedUser,
        target: AccessRemovalTarget<'_>,
    ) {
        let fault = match self {
            Self::CallerRollback => None,
            Self::CallerFailure(event) | Self::StandaloneFailure(event) => Some(event),
        };
        let context = fault.map_or_else(|| change(actor), |event| event.context(actor));
        let result = if matches!(self, Self::StandaloneFailure(_)) {
            match target {
                AccessRemovalTarget::WorkspaceMember(workspace, user, if_match) => {
                    lifecycle
                        .remove_workspace_member(&context, workspace, user, if_match)
                        .await
                }
                AccessRemovalTarget::OrganizationMember {
                    user,
                    if_match,
                    transfer_to,
                } => {
                    lifecycle
                        .remove_organization_member(&context, user, if_match, transfer_to)
                        .await
                }
                AccessRemovalTarget::Agent(workspace, agent, if_match) => {
                    lifecycle
                        .delete_agent(&context, workspace, agent, if_match)
                        .await
                }
                AccessRemovalTarget::UnjoinedInvitation { .. } => {
                    let mut tx = database.begin().await.unwrap();
                    let result = lifecycle
                        .apply_in_transaction(&mut tx, &context, target)
                        .await;
                    if result.is_ok() {
                        tx.commit().await.unwrap();
                    }
                    result
                }
            }
        } else {
            let mut tx = database.begin().await.unwrap();
            let result = lifecycle
                .apply_in_transaction(&mut tx, &context, target)
                .await;
            tx.rollback().await.unwrap();
            result
        };
        if let Some(fault) = fault {
            fault.assert_error(&result.unwrap_err());
        } else {
            result.unwrap();
        }
    }
}

/// Creates `owner`'s Workspace as production does, with the Providers Coral
/// defines, and tells `index` of them.
async fn workspace_with_coral_defined_providers(
    database: &Arc<Database>,
    workspaces: &WorkspaceModule,
    index: &coral_search::SearchIndex,
    owner: &AuthenticatedUser,
) -> WorkspaceId {
    WorkspaceWorkflow::new(
        database.clone(),
        workspaces.clone(),
        coral_provider::ProviderModule::with_running_catalog(
            coral_outbound::DestinationPolicy::default(),
            database.clone(),
            workspaces.clone(),
        ),
        index.clone(),
    )
    .create_workspace(
        &coral_test_support::change(owner.clone(), 10, '1'),
        &RequestId::generate(),
        WorkspaceDisplayName::parse("Ops").unwrap(),
    )
    .await
    .expect("create the Workspace")
    .id()
    .clone()
}

/// How many rows of `kind` the search index holds in the Workspace. Search
/// hydrates a hit from the Tool itself, so only the row shows a change that
/// search was not told of.
async fn indexed_rows(database: &Database, workspace: &WorkspaceId, kind: &str) -> usize {
    use sea_query::{Alias, Expr, ExprTrait as _, Query};
    let rows: Vec<(String,)> = database
        .fetch_all(
            Query::select()
                .column(Alias::new("doc_id"))
                .from(Alias::new("search_entities"))
                .and_where(Expr::col(Alias::new("workspace_id")).eq(workspace.to_string()))
                .and_where(Expr::col(Alias::new("kind")).eq(kind))
                .to_owned(),
        )
        .await
        .expect("read the index rows");
    rows.len()
}

pub(crate) fn change(user: &AuthenticatedUser) -> ChangeContext {
    coral_test_support::change(user.clone(), 100, '1')
}

/// Gives an Organization Owner a designated Owner Membership through the
/// governance surface. Without one they have no authority inside the Workspace.
pub(crate) async fn join_as_owner(
    workspaces: &WorkspaceModule,
    user: &AuthenticatedUser,
    workspace: &WorkspaceId,
) {
    workspaces
        .assign_owner(
            &change(user),
            &RequestId::generate(),
            workspace,
            user.user_id(),
        )
        .await
        .unwrap();
}

// Catches: a Workspace Owner learning from the answer whether a User they
// name has an Organization Membership.
#[tokio::test]
async fn removing_a_user_who_is_no_member_answers_the_same_with_or_without_an_organization_membership()
 {
    let base = TestBase::with_faults().await;
    let workspaces = &base.workspaces;
    let owner = base.user("user:owner", OrganizationRole::Member).await;
    let workspace = base.create_workspace(&owner, "Workspace").await;
    let outsider = base.user("user:outsider", OrganizationRole::Member).await;
    let stranger = coral_workspace::UserId::parse("user:no-organization-membership").unwrap();
    let lifecycle = base.lifecycle();
    // The Memberships, and the events that record a change to them.
    let state = || async {
        (
            format!(
                "{:?}",
                workspaces
                    .list_memberships(&owner, workspace.id())
                    .await
                    .unwrap()
            ),
            workspaces
                .list_lifecycle_events(&owner, workspace.id())
                .await
                .unwrap()
                .len(),
        )
    };
    let before = state().await;

    for user in [outsider.user_id(), &stranger] {
        let absent = lifecycle
            .remove_workspace_member(&change(&owner), workspace.id(), user, &IfMatch::any())
            .await;
        assert!(
            matches!(
                absent,
                Err(Error::Workspace(coral_workspace::Error::MembershipNotFound))
            ),
            "{user:?}: {absent:?}"
        );
    }
    assert_eq!(state().await, before, "a refusal changes nothing");
}

/// One bearer-token Tool, so every published Provider needs an Account.
const BEARER_OPENAPI: &str = r#"{"openapi":"3.0.3","info":{"title":"Private","version":"1"},"servers":[{"url":"https://example.com"}],"security":[{"token":[]}],"components":{"securitySchemes":{"token":{"type":"http","scheme":"bearer"}}},"paths":{"/value":{"get":{"operationId":"value","responses":{"200":{"description":"OK"}}}}}}"#;
/// An Organization Owner keeps nothing when their Workspace Membership ends, and
/// the sole designated Owner cannot leave until another Owner exists.
#[tokio::test]
async fn organization_owner_leaving_loses_current_private_tools_once_another_owner_exists() {
    let base = TestBase::with_faults().await;
    let workspaces = &base.workspaces;
    let owner = base.user("user:owner", OrganizationRole::Member).await;
    let workspace = base.create_workspace(&owner, "Workspace").await;
    let private_tools = base.private_tools();
    let path = PrivateToolPath::parse("answer").unwrap();
    let administrator = base
        .user("user:administrator", OrganizationRole::Owner)
        .await;
    coral_workspace::OrganizationModule::new(base.database.clone())
        .set_role(
            &change(&administrator),
            owner.user_id(),
            &at_version(1),
            OrganizationRole::Owner,
        )
        .await
        .unwrap();
    let owner =
        AuthenticatedUser::organization_member(owner.user_id().clone(), OrganizationRole::Owner);
    let author = AuthenticatedPrincipal::user(owner.clone());
    save_answer(&private_tools, &author, workspace.id()).await;
    let state = async || {
        (
            workspaces
                .list_memberships(&owner, workspace.id())
                .await
                .unwrap(),
            workspaces
                .list_lifecycle_events(&owner, workspace.id())
                .await
                .unwrap(),
            private_tools
                .get(&author, workspace.id(), &path)
                .await
                .unwrap(),
            private_tools
                .list_lifecycle_events(&author, workspace.id())
                .await
                .unwrap(),
        )
    };
    let before = state().await;
    let lifecycle = base.lifecycle();

    let denied = lifecycle
        .remove_workspace_member(
            &change(&owner),
            workspace.id(),
            owner.user_id(),
            &IfMatch::any(),
        )
        .await;
    assert!(
        matches!(
            denied,
            Err(Error::Workspace(coral_workspace::Error::LastWorkspaceOwner))
        ),
        "{denied:?}"
    );
    assert_eq!(state().await, before, "a denial changes nothing");

    join_as_owner(workspaces, &administrator, workspace.id()).await;
    lifecycle
        .remove_workspace_member(
            &change(&owner),
            workspace.id(),
            owner.user_id(),
            &IfMatch::any(),
        )
        .await
        .unwrap();
    // Organization Owner authority gives no way back into the Workspace.
    assert!(matches!(
        workspaces.list_memberships(&owner, workspace.id()).await,
        Err(coral_workspace::Error::WorkspaceNotFound)
    ));
    assert!(
        workspaces
            .list_memberships(&administrator, workspace.id())
            .await
            .unwrap()
            .iter()
            .all(|membership| membership.user_id() != owner.user_id())
    );
    // A new Membership cannot restore the deleted definition.
    join_as_owner(workspaces, &owner, workspace.id()).await;
    assert!(matches!(
        private_tools.get(&author, workspace.id(), &path).await,
        Err(coral_tools::Error::NotFound(AuthoredToolKind::Private))
    ));
}

/// A Workspace Member with a connected personal Account, a pending reconnect, and one
/// current Private Tool, in a Workspace an Organization Owner created. The Member's
/// Organization role must not change what removal cleans up.
struct MemberRemoval {
    db: coral_test_support::TestDatabase,
    workspaces: WorkspaceModule,
    lifecycle: AccessLifecycleModule,
    private_tools: PrivateToolModule,
    owner: AuthenticatedUser,
    member: AuthenticatedUser,
    author: AuthenticatedPrincipal,
    workspace: coral_workspace::Workspace,
    connected: accounts::ConnectedScope,
}

impl MemberRemoval {
    async fn new() -> Self {
        Self::with_member_role(OrganizationRole::Member).await
    }

    async fn with_member_role(role: OrganizationRole) -> Self {
        let base = TestBase::with_faults().await;
        let owner = base.user("user:owner", OrganizationRole::Owner).await;
        let member = base.user("user:member", role).await;
        let workspace = base.create_workspace(&owner, "Workspace").await;
        base.workspaces
            .set_membership(
                &change(&owner),
                workspace.id(),
                &member,
                coral_workspace::WorkspaceRole::Member,
            )
            .await
            .unwrap();
        let connected = accounts::ConnectedScope::new(
            base.database.clone(),
            base.workspaces.clone(),
            &owner,
            &member,
            workspace.id(),
        )
        .await;
        let private_tools = base.private_tools();
        let author = AuthenticatedPrincipal::user(member.clone());
        save_answer(&private_tools, &author, workspace.id()).await;
        let lifecycle = base.lifecycle();
        Self {
            db: base.db,
            lifecycle,
            workspaces: base.workspaces,
            private_tools,
            owner,
            member,
            author,
            workspace,
            connected,
        }
    }

    async fn remove(&self) {
        self.lifecycle
            .remove_workspace_member(
                &change(&self.owner),
                self.workspace.id(),
                self.member.user_id(),
                &IfMatch::any(),
            )
            .await
            .unwrap();
    }

    async fn rejoin(&self) {
        self.workspaces
            .set_membership(
                &change(&self.owner),
                self.workspace.id(),
                &self.member,
                coral_workspace::WorkspaceRole::Member,
            )
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn failed_member_removal_changes_no_credentials_private_tools_or_events() {
    let f = MemberRemoval::new().await;
    let path = PrivateToolPath::parse("answer").unwrap();
    let saved = f
        .private_tools
        .get(&f.author, f.workspace.id(), &path)
        .await
        .unwrap();
    let private_tool_events = f
        .private_tools
        .list_lifecycle_events(&f.author, f.workspace.id())
        .await
        .unwrap();
    let before = f
        .workspaces
        .list_lifecycle_events(&f.owner, f.workspace.id())
        .await
        .unwrap();
    let memberships = f
        .workspaces
        .list_memberships(&f.owner, f.workspace.id())
        .await
        .unwrap();
    let attempts = RemovalAttempt::cases(&[
        EventFault::AuthorizationCompleted,
        EventFault::AccountDeleted,
        EventFault::PrivateToolDeleted,
        EventFault::MembershipRemoved,
    ]);
    for attempt in attempts {
        attempt
            .assert_rolled_back(
                &f.lifecycle,
                &f.db.database(),
                &f.owner,
                AccessRemovalTarget::WorkspaceMember(
                    f.workspace.id(),
                    f.member.user_id(),
                    &IfMatch::any(),
                ),
            )
            .await;
        assert_eq!(
            f.workspaces
                .list_memberships(&f.owner, f.workspace.id())
                .await
                .unwrap(),
            memberships
        );
        f.connected.assert_unchanged(&f.member).await;
        assert_eq!(
            f.private_tools
                .get(&f.author, f.workspace.id(), &path)
                .await
                .unwrap(),
            saved
        );
        assert_eq!(
            f.private_tools
                .list_lifecycle_events(&f.author, f.workspace.id())
                .await
                .unwrap(),
            private_tool_events
        );
        assert_eq!(
            f.workspaces
                .list_lifecycle_events(&f.owner, f.workspace.id())
                .await
                .unwrap(),
            before
        );
    }
}

/// Removal always ends access there: an Organization Owner keeps no more of
/// their private work than an ordinary Member does.
#[tokio::test]
async fn member_removal_retires_credentials_pending_connections_and_private_tools() {
    for role in [OrganizationRole::Member, OrganizationRole::Owner] {
        member_removal_retires_current_work(role).await;
    }
}

async fn member_removal_retires_current_work(role: OrganizationRole) {
    use coral_provider::account::AuthorizationState;
    let f = MemberRemoval::with_member_role(role).await;
    f.remove().await;
    f.rejoin().await;
    f.connected.assert_retired(&f.member).await;
    // `losing_a_workspace_removes_only_that_principals_private_tools`
    // covers which Private Tools go; this checks who the deletion names.
    let deletions = f
        .private_tools
        .list_lifecycle_events(&f.author, f.workspace.id())
        .await
        .unwrap();
    assert!(deletions.iter().any(
        |event| event.action() == coral_tools::LifecycleAction::Deleted
            && event.actor().id().as_str() == f.owner.user_id().as_str()
    ));
    assert!(
        f.private_tools
            .list_lifecycle_events(
                &AuthenticatedPrincipal::user(f.owner.clone()),
                f.workspace.id()
            )
            .await
            .unwrap()
            .is_empty(),
        "the remover gains no private deletion evidence"
    );
    // A secret that arrives after removal cannot revive the canceled connection.
    assert_eq!(
        f.connected
            .accounts
            .submit_secret(
                &change(&f.member),
                f.workspace.id(),
                f.connected.pending,
                coral_credentials::CredentialValues::token(
                    coral_credentials::Secret::new("late-secret".into()).unwrap()
                )
            )
            .await
            .unwrap()
            .state,
        AuthorizationState::Canceled
    );
}

#[tokio::test]
async fn rejoined_member_connects_a_fresh_account_and_cannot_reconnect_the_old_one() {
    use coral_provider::account::AccountScope;
    let f = MemberRemoval::new().await;
    let accounts = &f.connected.accounts;
    f.remove().await;
    f.rejoin().await;
    assert!(matches!(
        accounts
            .start_reconnect(
                &change(&f.member),
                f.workspace.id(),
                &f.connected.provider,
                f.connected.account,
                accounts::request(),
                None
            )
            .await,
        Err(coral_provider::Error::AccountNotFound)
    ));
    let rejoined = accounts
        .start_user_authorization(
            &change(&f.member),
            f.workspace.id(),
            &f.connected.provider,
            accounts::request(),
            None,
        )
        .await
        .unwrap();
    let fresh = accounts
        .get_account(
            &change(&f.member),
            f.workspace.id(),
            &f.connected.provider,
            &AccountScope::User,
        )
        .await
        .unwrap()
        .account
        .unwrap();
    assert_ne!(fresh.id, f.connected.account);
    assert_eq!(fresh.connected_at, None);
    accounts
        .cancel(&change(&f.member), f.workspace.id(), rejoined.id)
        .await
        .unwrap();
}

#[tokio::test]
async fn member_removal_keeps_the_agents_they_provisioned() {
    use coral_provider::account::AccountScope;
    // Provisioning attribution is not Account ownership. Offboarding this
    // human must leave the Workspace-owned Agent and its credentials intact.
    let f = MemberRemoval::new().await;
    let accounts = &f.connected.accounts;
    f.workspaces
        .set_membership(
            &change(&f.owner),
            f.workspace.id(),
            &f.member,
            coral_workspace::WorkspaceRole::Owner,
        )
        .await
        .unwrap();
    let issued = f
        .workspaces
        .create_agent(
            &change(&f.member),
            &RequestId::generate(),
            f.workspace.id(),
            coral_workspace::AgentDisplayName::parse("Provisioned worker").unwrap(),
            None,
        )
        .await
        .unwrap();
    let agent_scope = AccountScope::Agent(issued.inspection.agent.principal().id().clone());
    let authorization = accounts
        .start_agent_authorization(
            &change(&f.member),
            f.workspace.id(),
            issued.inspection.agent.principal().id(),
            &f.connected.provider,
            accounts::request(),
            None,
        )
        .await
        .unwrap();
    accounts
        .submit_secret(
            &change(&f.member),
            f.workspace.id(),
            authorization.id,
            coral_credentials::CredentialValues::token(
                coral_credentials::Secret::new("agent-keeps-its-own-secret".into()).unwrap(),
            ),
        )
        .await
        .unwrap();
    let agent_account = || async {
        accounts
            .get_account(
                &change(&f.owner),
                f.workspace.id(),
                &f.connected.provider,
                &agent_scope,
            )
            .await
            .unwrap()
            .account
            .unwrap()
    };
    let provisioned = agent_account().await;
    assert_eq!(
        provisioned.configured_by_user_id.as_ref(),
        Some(f.member.user_id())
    );
    f.remove().await;
    assert_eq!(agent_account().await, provisioned);
    let agent = f
        .workspaces
        .authenticate_agent(
            f.workspace.id(),
            issued.credential.expose(),
            coral_db::UnixNanos::new(100),
        )
        .await
        .unwrap();
    f.workspaces
        .check_run_admission(&agent, f.workspace.id(), coral_db::UnixNanos::new(100))
        .await
        .unwrap();
}

#[derive(Debug, Clone, Copy)]
enum AccessLoss {
    /// The Owner removes the User's Workspace Membership. An Organization
    /// Owner keeps no more of their Private Tools than a Member does.
    WorkspaceMembership(OrganizationRole),
    OrganizationMembership,
    AgentDeletion,
}

/// Each way a Principal loses a Workspace removes that Principal's Private
/// Tools there, and nobody else's.
// Catches: a removal that keeps the departed Principal's Private Tools, or
// one that removes another Principal's.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one table covers every way a Principal loses a Workspace"
)]
async fn losing_a_workspace_removes_only_that_principals_private_tools() {
    let path = PrivateToolPath::parse("answer").unwrap();
    let compiler = coral_run_executor::testing::LazyTestCompiler::client();
    for loss in [
        AccessLoss::WorkspaceMembership(OrganizationRole::Member),
        AccessLoss::WorkspaceMembership(OrganizationRole::Owner),
        AccessLoss::OrganizationMembership,
        AccessLoss::AgentDeletion,
    ] {
        let base = TestBase::with_faults_and_compiler(compiler.clone()).await;
        let workspaces = &base.workspaces;
        let private_tools = base.private_tools();
        let owner = base.user("user:owner", OrganizationRole::Owner).await;
        let member_role = match loss {
            AccessLoss::WorkspaceMembership(role) => role,
            AccessLoss::OrganizationMembership | AccessLoss::AgentDeletion => {
                OrganizationRole::Member
            }
        };
        let member = base.user("user:member", member_role).await;
        let workspace = base.create_workspace(&owner, "Workspace").await;
        workspaces
            .set_membership(
                &change(&owner),
                workspace.id(),
                &member,
                coral_workspace::WorkspaceRole::Member,
            )
            .await
            .unwrap();
        let issued = workspaces
            .create_agent(
                &change(&owner),
                &RequestId::generate(),
                workspace.id(),
                coral_workspace::AgentDisplayName::parse("Worker").unwrap(),
                None,
            )
            .await
            .unwrap();
        let agent = workspaces
            .authenticate_agent(
                workspace.id(),
                issued.credential.expose(),
                coral_db::UnixNanos::new(100),
            )
            .await
            .unwrap();
        let owner_principal = AuthenticatedPrincipal::user(owner.clone());
        let member_principal = AuthenticatedPrincipal::user(member.clone());
        for author in [&owner_principal, &member_principal, &agent] {
            save_answer(&private_tools, author, workspace.id()).await;
        }
        let tool = async |author: &AuthenticatedPrincipal| {
            private_tools
                .get(author, workspace.id(), &path)
                .await
                .unwrap()
        };
        let (owner_tool, member_tool, agent_tool) = (
            tool(&owner_principal).await,
            tool(&member_principal).await,
            tool(&agent).await,
        );
        let lifecycle = base.lifecycle();

        match loss {
            AccessLoss::WorkspaceMembership(_) => lifecycle
                .remove_workspace_member(
                    &change(&owner),
                    workspace.id(),
                    member.user_id(),
                    &IfMatch::any(),
                )
                .await
                .unwrap(),
            AccessLoss::OrganizationMembership => lifecycle
                .remove_organization_member(&change(&owner), member.user_id(), &at_version(1), None)
                .await
                .unwrap(),
            AccessLoss::AgentDeletion => lifecycle
                .delete_agent(
                    &change(&owner),
                    workspace.id(),
                    agent.principal().id(),
                    &IfMatch::any(),
                )
                .await
                .unwrap(),
        }

        assert_eq!(tool(&owner_principal).await, owner_tool, "{loss:?}");
        match loss {
            AccessLoss::WorkspaceMembership(_) | AccessLoss::OrganizationMembership => {
                assert_eq!(tool(&agent).await, agent_tool, "{loss:?}");
                // A fresh Membership finds nothing at the departed path.
                let returned = match loss {
                    AccessLoss::OrganizationMembership => {
                        base.user("user:member", OrganizationRole::Member).await
                    }
                    _ => member.clone(),
                };
                workspaces
                    .set_membership(
                        &change(&owner),
                        workspace.id(),
                        &returned,
                        coral_workspace::WorkspaceRole::Member,
                    )
                    .await
                    .unwrap();
                let gone = private_tools
                    .get(
                        &AuthenticatedPrincipal::user(returned),
                        workspace.id(),
                        &path,
                    )
                    .await;
                assert!(
                    matches!(
                        gone,
                        Err(coral_tools::Error::NotFound(AuthoredToolKind::Private))
                    ),
                    "{loss:?}: {gone:?}"
                );
            }
            AccessLoss::AgentDeletion => {
                assert_eq!(tool(&member_principal).await, member_tool, "{loss:?}");
                // The Owner reads the deletion of the Agent's Private Tool.
                let deleted = private_tools
                    .list_lifecycle_events(&owner_principal, workspace.id())
                    .await
                    .unwrap()
                    .into_iter()
                    .filter(|event| event.action() == coral_tools::LifecycleAction::Deleted)
                    .map(|event| event.target_id().clone())
                    .collect::<Vec<_>>();
                assert_eq!(deleted, [agent_tool.id().clone()], "{loss:?}");
            }
        }
    }
}

/// How a Shared Tool's author loses the Workspace or stops existing.
#[derive(Debug, Clone, Copy)]
enum AuthorLoss {
    WorkspaceMembership,
    OrganizationMembership,
    UserDisablement,
    AgentDeletion,
}

/// A Shared Tool is the Workspace's: its author is attribution only.
// Catches: a removal, a disablement or an Agent deletion that removes,
// changes or hides a Shared Tool the departed Principal wrote or published.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one table covers every way a Shared Tool's author is lost"
)]
async fn a_shared_tool_survives_the_loss_of_its_author() {
    let compiler = coral_run_executor::testing::LazyTestCompiler::client();
    for loss in [
        AuthorLoss::WorkspaceMembership,
        AuthorLoss::OrganizationMembership,
        AuthorLoss::UserDisablement,
        AuthorLoss::AgentDeletion,
    ] {
        let base = TestBase::with_faults_and_compiler(compiler.clone()).await;
        let workspaces = &base.workspaces;
        let private_tools = base.private_tools();
        let shared_tools = base.shared_tools();
        let owner = base.user("user:owner", OrganizationRole::Owner).await;
        let author = base.user("user:author", OrganizationRole::Member).await;
        let workspace = base.create_workspace(&owner, "Workspace").await;
        // The author is a second Owner, so they publish their own tool.
        workspaces
            .set_membership(
                &change(&owner),
                workspace.id(),
                &author,
                coral_workspace::WorkspaceRole::Owner,
            )
            .await
            .unwrap();
        let issued = workspaces
            .create_agent(
                &change(&owner),
                &RequestId::generate(),
                workspace.id(),
                coral_workspace::AgentDisplayName::parse("Worker").unwrap(),
                None,
            )
            .await
            .unwrap();
        let agent = workspaces
            .authenticate_agent(
                workspace.id(),
                issued.credential.expose(),
                coral_db::UnixNanos::new(100),
            )
            .await
            .unwrap();
        // The publisher and the Principal whose Private Tool it copies: the
        // author's own, or the Agent's, which the Owner publishes.
        let (publisher, source_owner) = match loss {
            AuthorLoss::AgentDeletion => (&owner, agent.clone()),
            _ => (&author, AuthenticatedPrincipal::user(author.clone())),
        };
        save_answer(&private_tools, &source_owner, workspace.id()).await;
        let path = coral_tools::SharedToolPath::parse("team.answer").unwrap();
        shared_tools
            .publish_as_reviewed(
                &change(publisher),
                workspace.id(),
                coral_tools::SharedToolPublish::review(
                    path.clone(),
                    coral_tools::SharedToolOrigin::PrivateTool {
                        owner: source_owner.principal().clone(),
                        path: PrivateToolPath::parse("answer").unwrap(),
                    },
                    AuthoredToolDescription::parse("Answer").unwrap(),
                    AuthoredToolSource::parse("export default () => 42;").unwrap(),
                    coral_catalog::ToolAccessState::Enabled,
                    0,
                ),
                None,
            )
            .await
            .unwrap_or_else(|error| panic!("{loss:?}: {error}"));
        let reader = AuthenticatedPrincipal::user(owner.clone());
        // The Shared Tool, its revisions and its history.
        let read = async || {
            let tool = shared_tools
                .get(&reader, workspace.id(), &path)
                .await
                .unwrap_or_else(|error| panic!("{loss:?}: {error}"));
            let revisions = shared_tools
                .list_revision_summaries(&reader, workspace.id(), tool.id())
                .await
                .unwrap_or_else(|error| panic!("{loss:?}: {error}"));
            let events = shared_tools
                .list_lifecycle_events(
                    &reader,
                    workspace.id(),
                    Some(tool.id()),
                    &coral_test_support::page_request(None, 100),
                )
                .await
                .unwrap_or_else(|error| panic!("{loss:?}: {error}"));
            (tool, revisions, events)
        };
        let before = read().await;
        let lifecycle = base.lifecycle();

        match loss {
            AuthorLoss::WorkspaceMembership => lifecycle
                .remove_workspace_member(
                    &change(&owner),
                    workspace.id(),
                    author.user_id(),
                    &IfMatch::any(),
                )
                .await
                .unwrap(),
            AuthorLoss::OrganizationMembership => lifecycle
                .remove_organization_member(&change(&owner), author.user_id(), &at_version(1), None)
                .await
                .unwrap(),
            AuthorLoss::UserDisablement => {
                coral_test_support::set_upstream_disabled(&base.database, author.user_id(), true)
                    .await;
            }
            AuthorLoss::AgentDeletion => lifecycle
                .delete_agent(
                    &change(&owner),
                    workspace.id(),
                    agent.principal().id(),
                    &IfMatch::any(),
                )
                .await
                .unwrap(),
        }

        let after = read().await;
        assert_eq!(after, before, "{loss:?}");
        assert_eq!(
            after.0.current().published_by(),
            publisher.user_id(),
            "{loss:?}"
        );
    }
}

async fn save_answer(
    private_tools: &PrivateToolModule,
    actor: &AuthenticatedPrincipal,
    workspace: &WorkspaceId,
) {
    private_tools
        .save(
            &PrivateToolChangeContext::new(
                actor.clone(),
                coral_db::UnixNanos::new(100),
                TraceId::parse("11111111111111111111111111111111").unwrap(),
            ),
            workspace,
            PrivateToolSave::new(
                PrivateToolPath::parse("answer").unwrap(),
                AuthoredToolDescription::parse("Answer").unwrap(),
                AuthoredToolSource::parse("export default () => 42;").unwrap(),
            ),
        )
        .await
        .unwrap();
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one offboarding journey compares all domain state across rollback and rejoining"
)]
async fn organization_removal_cleans_all_workspaces_atomically_and_protects_last_owner() {
    let base = TestBase::with_faults().await;
    let database = &base.database;
    let workspaces = &base.workspaces;
    let organization = coral_workspace::OrganizationModule::new(database.clone());
    let owner = base.user("user:owner", OrganizationRole::Owner).await;
    let member = base.user("user:member", OrganizationRole::Member).await;
    let author = AuthenticatedPrincipal::user(member.clone());
    let private_tools = base.private_tools();
    let mut scopes = Vec::new();
    let mut account_scopes = Vec::new();
    for name in ["First", "Second"] {
        let workspace = base.create_workspace(&member, name).await;
        // A second designated Owner: removal needs no transfer target.
        join_as_owner(workspaces, &owner, workspace.id()).await;
        save_answer(&private_tools, &author, workspace.id()).await;
        account_scopes.push(
            accounts::ConnectedScope::new(
                database.clone(),
                workspaces.clone(),
                &owner,
                &member,
                workspace.id(),
            )
            .await,
        );
        scopes.push(workspace);
    }
    let before = organization
        .list_lifecycle_events(&owner)
        .await
        .unwrap()
        .len();
    let lifecycle = base.lifecycle();
    assert!(matches!(
        lifecycle
            .remove_organization_member(&change(&owner), owner.user_id(), &at_version(1), None)
            .await,
        Err(Error::Workspace(
            coral_workspace::Error::LastOrganizationOwner
        ))
    ));
    assert!(matches!(
        lifecycle
            .remove_organization_member(&change(&owner), member.user_id(), &at_version(2), None)
            .await,
        Err(Error::Workspace(
            coral_workspace::Error::OrganizationAuthorityConflict
        ))
    ));
    let attempts = RemovalAttempt::cases(&[
        EventFault::PrivateToolDeleted,
        EventFault::MembershipRemoved,
        EventFault::OrganizationMembershipRemoved,
    ]);
    let membership_before = organization
        .resolve_user_authority(member.user_id())
        .await
        .unwrap();
    let mut workspace_before = Vec::new();
    for workspace in &scopes {
        workspace_before.push((
            workspaces
                .list_memberships(&owner, workspace.id())
                .await
                .unwrap(),
            workspaces
                .list_lifecycle_events(&owner, workspace.id())
                .await
                .unwrap(),
            private_tools
                .get(
                    &author,
                    workspace.id(),
                    &PrivateToolPath::parse("answer").unwrap(),
                )
                .await
                .unwrap(),
            private_tools
                .list_lifecycle_events(&author, workspace.id())
                .await
                .unwrap(),
        ));
    }
    for attempt in attempts {
        attempt
            .assert_rolled_back(
                &lifecycle,
                database,
                &owner,
                AccessRemovalTarget::OrganizationMember {
                    user: member.user_id(),
                    if_match: &AT_FIRST_VERSION,
                    transfer_to: None,
                },
            )
            .await;
        for account in &account_scopes {
            account.assert_unchanged(&member).await;
        }
        assert_eq!(
            organization
                .resolve_user_authority(member.user_id())
                .await
                .unwrap(),
            membership_before
        );
        for (workspace, before) in scopes.iter().zip(&workspace_before) {
            assert_eq!(
                workspaces
                    .list_memberships(&owner, workspace.id())
                    .await
                    .unwrap(),
                before.0
            );
            assert_eq!(
                workspaces
                    .list_lifecycle_events(&owner, workspace.id())
                    .await
                    .unwrap(),
                before.1
            );
            assert_eq!(
                private_tools
                    .get(
                        &author,
                        workspace.id(),
                        &PrivateToolPath::parse("answer").unwrap()
                    )
                    .await
                    .unwrap(),
                before.2
            );
            assert_eq!(
                private_tools
                    .list_lifecycle_events(&author, workspace.id())
                    .await
                    .unwrap(),
                before.3
            );
            assert_eq!(
                private_tools
                    .list_lifecycle_events(
                        &AuthenticatedPrincipal::user(owner.clone()),
                        workspace.id()
                    )
                    .await
                    .unwrap(),
                [] as [coral_tools::AdministrativeLifecycleEvent; 0]
            );
        }
        assert_eq!(
            organization
                .list_lifecycle_events(&owner)
                .await
                .unwrap()
                .len(),
            before
        );
    }
    let fault = ChangeContext::new(
        owner.clone(),
        coral_db::UnixNanos::new(200),
        TraceId::parse("eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee").unwrap(),
    );
    assert!(matches!(
        lifecycle
            .remove_organization_member(&fault, member.user_id(), &at_version(1), None)
            .await,
        Err(Error::Tools(_))
    ));
    for account in &account_scopes {
        account.assert_unchanged(&member).await;
    }
    organization
        .resolve_user_authority(member.user_id())
        .await
        .unwrap();
    for workspace in &scopes {
        private_tools
            .get(
                &author,
                workspace.id(),
                &PrivateToolPath::parse("answer").unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            private_tools
                .list_lifecycle_events(&AuthenticatedPrincipal::user(owner.clone()), workspace.id())
                .await
                .unwrap(),
            [] as [coral_tools::AdministrativeLifecycleEvent; 0]
        );
    }
    lifecycle
        .remove_organization_member(&change(&owner), member.user_id(), &at_version(1), None)
        .await
        .unwrap();
    organization
        .resolve_user_authority(member.user_id())
        .await
        .unwrap_err();
    // A fresh eligible login and grant cannot restore the previous definitions.
    let returned = base.user("user:member", OrganizationRole::Member).await;
    for (workspace, before) in scopes.iter().zip(&workspace_before) {
        // Only the departed Membership is gone, and nobody gained one.
        assert_eq!(
            workspaces
                .list_memberships(&owner, workspace.id())
                .await
                .unwrap(),
            before
                .0
                .iter()
                .filter(|membership| membership.user_id() != member.user_id())
                .cloned()
                .collect::<Vec<_>>()
        );
        workspaces
            .set_membership(
                &change(&owner),
                workspace.id(),
                &returned,
                coral_workspace::WorkspaceRole::Member,
            )
            .await
            .unwrap();
        assert!(matches!(
            private_tools
                .get(
                    &AuthenticatedPrincipal::user(returned.clone()),
                    workspace.id(),
                    &PrivateToolPath::parse("answer").unwrap()
                )
                .await,
            Err(coral_tools::Error::NotFound(AuthoredToolKind::Private))
        ));
        assert_eq!(
            private_tools
                .list_lifecycle_events(
                    &AuthenticatedPrincipal::user(returned.clone()),
                    workspace.id()
                )
                .await
                .unwrap()
                .len(),
            2
        );
    }
    for account in &account_scopes {
        account.assert_retired(&returned).await;
    }
    assert!(
        organization
            .list_lifecycle_events(&owner)
            .await
            .unwrap()
            .iter()
            .any(|event| event.action == coral_workspace::OrganizationLifecycleAction::Removed)
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one offboarding fixture proves credentials, authorizations, functions, authority and events roll back together"
)]
async fn agent_removal_rolls_back_registration_private_tools_and_events_together() {
    let base = TestBase::with_faults().await;
    let database = &base.database;
    let workspaces = &base.workspaces;
    let owner = base.user("user:owner", OrganizationRole::Owner).await;
    let workspace = base.create_workspace(&owner, "Agents").await;
    let issued = workspaces
        .create_agent(
            &change(&owner),
            &RequestId::generate(),
            workspace.id(),
            coral_workspace::AgentDisplayName::parse("Worker").unwrap(),
            None,
        )
        .await
        .unwrap();
    let agent = workspaces
        .authenticate_agent(
            workspace.id(),
            issued.credential.expose(),
            coral_db::UnixNanos::new(100),
        )
        .await
        .unwrap();
    let providers = coral_provider::ProviderModule::with_running_catalog(
        coral_outbound::DestinationPolicy::default()
            .with_loopback(coral_outbound::NetworkAccess::HttpAndHttps),
        database.clone(),
        workspaces.clone(),
    );
    let published = providers
        .publish_openapi_fixture(
            &change(&owner),
            workspace.id(),
            coral_provider::OpenApiDocument::parse(BEARER_OPENAPI).unwrap(),
            "agentAccount",
            coral_provider::access::CredentialRoute::Caller,
        )
        .await
        .unwrap();
    let request =
        || coral_provider::ManagementRequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap();
    let provider_id = published.access().id();
    let scope = workspace.id().clone();
    let dir = tempfile::tempdir().unwrap();
    let accounts = coral_provider::account::AccountModule::new(
        providers.clone(),
        coral_credentials::CredentialVault::open(&dir.path().join("key")).unwrap(),
    );
    let initial = accounts
        .start_agent_authorization(
            &change(&owner),
            workspace.id(),
            agent.principal().id(),
            provider_id,
            request(),
            None,
        )
        .await
        .unwrap();
    let pending = accounts
        .start_agent_authorization(
            &change(&owner),
            workspace.id(),
            agent.principal().id(),
            provider_id,
            request(),
            None,
        )
        .await
        .unwrap();
    let connected = accounts
        .submit_secret(
            &change(&owner),
            &scope,
            initial.id,
            coral_credentials::CredentialValues::token(
                coral_credentials::Secret::new("agent-offboarding-secret".into()).unwrap(),
            ),
        )
        .await
        .unwrap();
    let reconnect = accounts
        .start_reconnect(
            &change(&owner),
            &scope,
            published.id(),
            connected.account_id.unwrap(),
            request(),
            None,
        )
        .await
        .unwrap();
    // Agent cleanup must atomically remove its current credentials and pending flows.
    let provider_events = providers
        .list_lifecycle_events(&owner, workspace.id())
        .await
        .unwrap();
    let private_tools = base.private_tools();
    save_answer(&private_tools, &agent, workspace.id()).await;
    let before = workspaces
        .list_lifecycle_events(&owner, workspace.id())
        .await
        .unwrap();
    let registration = workspaces
        .get_agent_registration(&owner, workspace.id(), agent.principal().id())
        .await
        .unwrap();
    let path = PrivateToolPath::parse("answer").unwrap();
    let saved = private_tools
        .get(&agent, workspace.id(), &path)
        .await
        .unwrap();
    let inspector = AuthenticatedPrincipal::user(owner.clone());
    let private_tool_events = private_tools
        .list_lifecycle_events(&inspector, workspace.id())
        .await
        .unwrap();
    let lifecycle = base.lifecycle();
    let attempts = RemovalAttempt::cases(&[
        EventFault::AuthorizationCompleted,
        EventFault::AccountDeleted,
        EventFault::PrivateToolDeleted,
        EventFault::AgentDeleted,
    ]);
    for attempt in attempts {
        attempt
            .assert_rolled_back(
                &lifecycle,
                database,
                &owner,
                AccessRemovalTarget::Agent(workspace.id(), agent.principal().id(), &IfMatch::any()),
            )
            .await;
        assert_eq!(
            workspaces
                .get_agent_registration(&owner, workspace.id(), agent.principal().id())
                .await
                .unwrap(),
            registration
        );
        workspaces
            .authenticate_agent(
                workspace.id(),
                issued.credential.expose(),
                coral_db::UnixNanos::new(100),
            )
            .await
            .unwrap();
        assert_eq!(
            accounts
                .get_account(
                    &change(&owner),
                    workspace.id(),
                    provider_id,
                    &coral_provider::account::AccountScope::Agent(agent.principal().id().clone())
                )
                .await
                .map(|view| view.account.map(|account| account.id))
                .unwrap(),
            connected.account_id
        );
        for authorization in [pending.id, reconnect.id] {
            assert_eq!(
                accounts
                    .get_authorization(&change(&owner), &scope, authorization)
                    .await
                    .unwrap()
                    .state,
                coral_provider::account::AuthorizationState::Pending
            );
        }
        assert_eq!(
            providers
                .list_lifecycle_events(&owner, workspace.id())
                .await
                .unwrap(),
            provider_events
        );
        assert_eq!(
            private_tools
                .get(&agent, workspace.id(), &path)
                .await
                .unwrap(),
            saved
        );
        assert_eq!(
            private_tools
                .list_lifecycle_events(&inspector, workspace.id())
                .await
                .unwrap(),
            private_tool_events
        );
        assert_eq!(
            workspaces
                .list_lifecycle_events(&owner, workspace.id())
                .await
                .unwrap(),
            before
        );
    }
    lifecycle
        .delete_agent(
            &change(&owner),
            workspace.id(),
            agent.principal().id(),
            &IfMatch::any(),
        )
        .await
        .unwrap();
    workspaces
        .authenticate_agent(
            workspace.id(),
            issued.credential.expose(),
            coral_db::UnixNanos::new(100),
        )
        .await
        .unwrap_err();
    for authorization in [pending.id, reconnect.id] {
        assert_eq!(
            accounts
                .get_authorization(&change(&owner), &scope, authorization)
                .await
                .unwrap()
                .state,
            coral_provider::account::AuthorizationState::Canceled
        );
        assert_eq!(
            accounts
                .submit_secret(
                    &change(&owner),
                    &scope,
                    authorization,
                    coral_credentials::CredentialValues::token(
                        coral_credentials::Secret::new("late-agent-secret".into()).unwrap()
                    )
                )
                .await
                .unwrap()
                .state,
            coral_provider::account::AuthorizationState::Canceled
        );
    }
    assert_eq!(
        workspaces
            .list_agents(&owner, workspace.id())
            .await
            .unwrap(),
        [] as [coral_workspace::Agent; 0]
    );
}

#[tokio::test]
async fn prepared_removal_cannot_be_reattributed_or_reused_after_rollback() {
    let base = TestBase::with_faults().await;
    let database = &base.database;
    let workspaces = &base.workspaces;
    let owner = base.user("user:owner", OrganizationRole::Owner).await;
    let member = base.user("user:member", OrganizationRole::Member).await;
    let workspace = base.create_workspace(&member, "Workspace").await;
    join_as_owner(workspaces, &owner, workspace.id()).await;
    let memberships = workspaces
        .list_memberships(&owner, workspace.id())
        .await
        .unwrap();
    let context = change(&owner);
    let mut tx = database.begin().await.unwrap();
    let prepared = workspaces
        .prepare_access_removal_in_transaction(
            &mut tx,
            &context,
            AccessRemovalTarget::WorkspaceMember(workspace.id(), member.user_id(), &IfMatch::any()),
        )
        .await
        .unwrap();
    assert!(matches!(
        coral_tools::delete_current_for_access_removal_in_transaction(
            &mut tx,
            &change(&member),
            &prepared
        )
        .await,
        Err(coral_tools::Error::Workspace(
            coral_workspace::Error::AccessRemovalMismatch
        ))
    ));
    tx.rollback().await.unwrap();
    let mut other = database.begin().await.unwrap();
    assert!(matches!(
        coral_tools::delete_current_for_access_removal_in_transaction(
            &mut other, &context, &prepared
        )
        .await,
        Err(coral_tools::Error::Workspace(
            coral_workspace::Error::AccessRemovalMismatch
        ))
    ));
    assert!(matches!(
        coral_provider::account::retire_for_access_removal_in_transaction(
            &mut other, &context, &prepared
        )
        .await,
        Err(coral_provider::Error::Workspace(
            coral_workspace::Error::AccessRemovalMismatch
        ))
    ));
    assert!(matches!(
        workspaces
            .apply_access_removal_in_transaction(&mut other, &context, prepared)
            .await,
        Err(coral_workspace::Error::AccessRemovalMismatch)
    ));
    other.rollback().await.unwrap();
    assert_eq!(
        workspaces
            .list_memberships(&owner, workspace.id())
            .await
            .unwrap(),
        memberships
    );
}

#[tokio::test]
async fn unauthorized_removal_conceals_whether_the_target_user_exists() {
    let base = TestBase::with_faults().await;
    let owner = base.user("user:owner", OrganizationRole::Owner).await;
    let member = base.user("user:member", OrganizationRole::Member).await;
    let workspace = base.create_workspace(&owner, "Private").await;
    let lifecycle = base.lifecycle();
    let absent = UserId::parse("user:absent").unwrap();
    let known = lifecycle
        .remove_workspace_member(
            &change(&member),
            workspace.id(),
            owner.user_id(),
            &IfMatch::any(),
        )
        .await
        .unwrap_err();
    let unknown = lifecycle
        .remove_workspace_member(&change(&member), workspace.id(), &absent, &IfMatch::any())
        .await
        .unwrap_err();
    assert_eq!(known.to_string(), unknown.to_string());
    let known = lifecycle
        .remove_organization_member(&change(&member), owner.user_id(), &at_version(1), None)
        .await
        .unwrap_err();
    let unknown = lifecycle
        .remove_organization_member(&change(&member), &absent, &at_version(1), None)
        .await
        .unwrap_err();
    assert_eq!(known.to_string(), unknown.to_string());
}
