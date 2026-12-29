//! Actual native gRPC over the same SQLite/Postgres domain owners as production.
#![allow(
    clippy::unwrap_used,
    reason = "test fixture construction fails the contract test if setup cannot complete"
)]
#![allow(
    unused_crate_dependencies,
    reason = "transport tests exercise a subset of the library dependencies"
)]
#[path = "grpc/activity.rs"]
mod activity;
#[path = "grpc/cloud.rs"]
mod cloud;
#[path = "grpc/completion_feedback.rs"]
mod completion_feedback;
#[path = "grpc/health.rs"]
mod health;
#[path = "grpc/listener.rs"]
mod listener;
#[path = "grpc/load.rs"]
mod load;
#[path = "grpc/management_contracts.rs"]
mod management_contracts;
#[path = "grpc/organization_memberships.rs"]
mod organization_memberships;
#[path = "grpc/organization_workspaces.rs"]
mod organization_workspaces;
#[path = "grpc/private_access.rs"]
mod private_access;
#[path = "grpc/private_tools.rs"]
mod private_tools;
#[path = "grpc/providers.rs"]
mod providers;
#[path = "grpc/shared_tools.rs"]
mod shared_tools;
#[path = "grpc/sub_agent_models.rs"]
mod sub_agent_models;
use coral_auth::{PrincipalAuthentication, SessionTokenIssuer};
use coral_grpc::coral::{internal::v1 as internal, management::v1 as management};
use coral_outbound::DestinationPolicy;
use coral_test_support::TestDatabase;
use coral_workspace::{
    AgentDisplayName, AuthenticatedPrincipal, AuthenticatedUser, ChangeContext, IfMatch,
    OrganizationModule, OrganizationRole, RequestId, TraceId, UserId, Workspace,
    WorkspaceDisplayName, WorkspaceModule, WorkspaceRole,
};
use listener::TestServer;
use std::sync::{Arc, OnceLock};
use tonic::transport::Channel;

struct Fixture {
    /// Serves the Runs on a Run Executor in this process.
    serving: Option<coral_run::testing::Serving>,
    database: TestDatabase,
    vault_dir: tempfile::TempDir,
    _server: TestServer,
    channel: Channel,
    mcp_origin: Arc<OnceLock<String>>,
    ready: Arc<std::sync::atomic::AtomicBool>,
    /// Tells the services that the listener is stopping, as bootstrap does.
    stop: tokio::sync::watch::Sender<bool>,
    issuer: SessionTokenIssuer,
    /// The server's clock, which also dates the tokens [`Self::token`] issues.
    clock: Arc<dyn coral_db::Clock>,
    owner: AuthenticatedUser,
    member: AuthenticatedUser,
    workspace: Workspace,
    workspaces: WorkspaceModule,
    /// The Provider module the server composes, for arrangement only.
    provider_module: coral_provider::ProviderModule,
    tasks: coral_task::TaskModule,
    runs: coral_run::RunModule,
    private_tools: coral_tools::PrivateToolModule,
    /// The settings module the server composes, to give it a tester.
    agent_models: coral_agent_model::AgentModels,
    cloud: Option<coral_cloud::CloudModule>,
}

fn change(user: &AuthenticatedUser) -> ChangeContext {
    ChangeContext::new(
        user.clone(),
        coral_db::UnixNanos::new(1),
        TraceId::current_or_new(),
    )
}

fn request<T>(message: T, token: &str, audience: &str) -> tonic::Request<T> {
    let mut request = tonic::Request::new(message);
    request
        .metadata_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    request
        .metadata_mut()
        .insert("coral-audience", audience.parse().unwrap());
    request
}

/// The `google.rpc.ErrorInfo` a management failure carries: the stable reason Reef reads.
#[derive(prost::Message)]
struct ErrorInfo {
    #[prost(string, tag = "1")]
    reason: String,
    #[prost(string, tag = "2")]
    domain: String,
    #[prost(map = "string, string", tag = "3")]
    metadata: std::collections::HashMap<String, String>,
}

fn error_info(status: &tonic::Status) -> ErrorInfo {
    use prost::Message as _;
    #[derive(prost::Message)]
    struct RpcStatus {
        #[prost(message, repeated, tag = "3")]
        details: Vec<prost_types::Any>,
    }
    let details = RpcStatus::decode(status.details()).unwrap().details;
    let [any] = details.as_slice() else {
        panic!("one ErrorInfo detail: {details:?}")
    };
    assert_eq!(any.type_url, "type.googleapis.com/google.rpc.ErrorInfo");
    ErrorInfo::decode(any.value.as_slice()).unwrap()
}

fn error_reason(status: &tonic::Status) -> String {
    error_info(status).reason
}

/// A refusal's code with its stable reason, as a test compares them.
const NOT_FOUND: (tonic::Code, &str) = (tonic::Code::NotFound, "NOT_FOUND");
const INVALID: (tonic::Code, &str) = (tonic::Code::InvalidArgument, "INVALID_ARGUMENT");
const DENIED: (tonic::Code, &str) = (tonic::Code::PermissionDenied, "PERMISSION_DENIED");

struct CloudFixtureBoot {
    url: coral_outbound::EndpointUrl<coral_outbound::Configured>,
    token: coral_cloud::CloudToken,
    edition_check: coral_edition::EditionCheck,
    human_interface: url::Url,
}

struct FixtureOptions {
    enabled: bool,
    issuer: &'static str,
    releases: Option<coral_release::ReleaseCheck>,
    secret_stores: coral_secret_store::SecretStores,
    clock: Arc<dyn coral_db::Clock>,
    edition: coral_edition::EditionInspection,
    invite_mode: coral_workspace::InviteMode,
    built_in_sign_in: Option<bool>,
    directory_provisioning: coral_workspace::DirectoryProvisioning,
    directory_hook: Option<coral_administration::DirectoryHook>,
    cloud_boot: Option<CloudFixtureBoot>,
    serve_runs: bool,
}

impl Default for FixtureOptions {
    fn default() -> Self {
        Self {
            enabled: true,
            issuer: "https://auth.example.test",
            releases: None,
            secret_stores: coral_secret_store::SecretStores::default(),
            clock: Arc::new(coral_db::SystemClock),
            edition: coral_edition::EditionInspection::default(),
            invite_mode: coral_workspace::InviteMode::None,
            built_in_sign_in: None,
            directory_provisioning: coral_workspace::DirectoryProvisioning::Unconfigured,
            directory_hook: None,
            cloud_boot: None,
            serve_runs: true,
        }
    }
}

impl Fixture {
    async fn new() -> Self {
        Self::from_options(FixtureOptions::default()).await
    }

    async fn with_session_auth(enabled: bool) -> Self {
        Self::from_options(FixtureOptions {
            enabled,
            ..FixtureOptions::default()
        })
        .await
    }

    /// A server with sign-in that reads `clock`, for a test that moves time.
    async fn at(clock: coral_test_support::ManualClock) -> Self {
        Self::from_options(FixtureOptions {
            clock: Arc::new(clock),
            ..FixtureOptions::default()
        })
        .await
    }

    /// A server with sign-in that reports `edition`.
    async fn with_edition(edition: coral_edition::EditionInspection) -> Self {
        Self::from_options(FixtureOptions {
            edition,
            ..FixtureOptions::default()
        })
        .await
    }

    /// A server with sign-in that reports `invite_mode`.
    async fn with_invite_mode(invite_mode: coral_workspace::InviteMode) -> Self {
        Self::from_options(FixtureOptions {
            invite_mode,
            ..FixtureOptions::default()
        })
        .await
    }

    /// A server with sign-in that reports `invite_mode` and reads `clock`.
    async fn with_invite_mode_and_clock(
        invite_mode: coral_workspace::InviteMode,
        clock: coral_test_support::ManualClock,
    ) -> Self {
        Self::from_options(FixtureOptions {
            clock: Arc::new(clock),
            invite_mode,
            ..FixtureOptions::default()
        })
        .await
    }

    /// A server with sign-in and an outbound external directory hook.
    async fn with_directory_hook(hook: coral_administration::DirectoryHook) -> Self {
        Self::from_options(FixtureOptions {
            invite_mode: coral_workspace::InviteMode::IdentityProvider,
            directory_hook: Some(hook),
            ..FixtureOptions::default()
        })
        .await
    }

    /// A server with `[cloud]` configured against `cloud_url`.
    async fn with_cloud(
        cloud_url: coral_outbound::EndpointUrl<coral_outbound::Configured>,
        token: coral_cloud::CloudToken,
        edition_check: coral_edition::EditionCheck,
        edition_inspection: coral_edition::EditionInspection,
        human_interface: url::Url,
    ) -> Self {
        Self::from_options(FixtureOptions {
            edition: edition_inspection,
            cloud_boot: Some(CloudFixtureBoot {
                url: cloud_url,
                token,
                edition_check,
                human_interface,
            }),
            ..FixtureOptions::default()
        })
        .await
    }

    async fn compose(
        enabled: bool,
        releases: Option<coral_release::ReleaseCheck>,
        secret_stores: coral_secret_store::SecretStores,
    ) -> Self {
        Self::from_options(FixtureOptions {
            enabled,
            releases,
            secret_stores,
            ..FixtureOptions::default()
        })
        .await
    }

    #[expect(
        clippy::too_many_lines,
        reason = "composes the real domain graph and authenticated test principals once"
    )]
    async fn from_options(options: FixtureOptions) -> Self {
        let FixtureOptions {
            enabled,
            issuer: issuer_url,
            releases,
            secret_stores,
            clock,
            edition,
            invite_mode,
            built_in_sign_in,
            directory_provisioning,
            directory_hook,
            cloud_boot,
            serve_runs,
        } = options;
        let built_in_sign_in = built_in_sign_in
            .unwrap_or(enabled && invite_mode == coral_workspace::InviteMode::CredentialLink);
        let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let database = fixture.database();
        let cloud = match cloud_boot {
            Some(boot) => Some(
                coral_cloud::CloudModule::boot(coral_cloud::CloudBootConfig {
                    database: database.clone(),
                    clock: clock.clone(),
                    policy: DestinationPolicy::default()
                        .with_loopback(coral_outbound::NetworkAccess::HttpAndHttps),
                    url: boot.url,
                    token: boot.token,
                    edition: boot.edition_check,
                    human_interface: boot.human_interface,
                })
                .await
                .unwrap(),
            ),
            None => None,
        };
        let issuer = SessionTokenIssuer::new(
            Some(issuer_url),
            coral_test_support::p256_pkcs8(),
            std::time::Duration::from_hours(1),
        )
        .unwrap();
        let organization = OrganizationModule::new(database.clone());
        let owner = AuthenticatedUser::organization_member(
            UserId::parse("owner").unwrap(),
            OrganizationRole::Owner,
        );
        let member = AuthenticatedUser::organization_member(
            UserId::parse("member").unwrap(),
            OrganizationRole::Member,
        );
        organization.provision_login(&change(&owner)).await.unwrap();
        organization
            .provision_login(&change(&member))
            .await
            .unwrap();
        let workspaces = WorkspaceModule::new(database.clone());
        let workspace = workspaces
            .create(
                &change(&owner),
                WorkspaceDisplayName::parse("private").unwrap(),
            )
            .await
            .unwrap();
        workspaces
            .set_membership(
                &change(&owner),
                workspace.id(),
                &member,
                WorkspaceRole::Member,
            )
            .await
            .unwrap();
        let tasks = coral_task::TaskModule::new(database.clone(), workspaces.clone());
        let authentication = if enabled {
            PrincipalAuthentication::new(&issuer, organization, workspaces.clone(), clock.clone())
        } else {
            PrincipalAuthentication::local(workspaces.clone(), clock.clone())
        };
        let vault_dir = tempfile::tempdir().unwrap();
        let vault =
            coral_credentials::CredentialVault::open(&vault_dir.path().join("key")).unwrap();
        let providers = coral_provider::ProviderModule::with_running_catalog(
            DestinationPolicy::default().with_loopback(coral_outbound::NetworkAccess::HttpAndHttps),
            database.clone(),
            workspaces.clone(),
        );
        // Every Workspace Coral serves has its Private and Shared Providers.
        let mut tx = database.begin().await.unwrap();
        providers
            .install_coral_defined_in_transaction(
                &mut tx,
                &change(&owner),
                workspace.id(),
                coral_provider::CoralDefinedProvider::Private,
            )
            .await
            .unwrap()
            .skip_search();
        providers
            .install_coral_defined_in_transaction(
                &mut tx,
                &change(&owner),
                workspace.id(),
                coral_provider::CoralDefinedProvider::Shared,
            )
            .await
            .unwrap()
            .skip_search();
        tx.commit().await.unwrap();
        let agent_models = coral_agent_model::AgentModels::new(
            database.clone(),
            vault.clone(),
            DestinationPolicy::default(),
        );
        let web_push = coral_notifications::WebPush::new(
            database.clone(),
            vault.clone(),
            Some(coral_outbound::PushHosts::default()),
            "https://reef.example.test",
            coral_outbound::DestinationPolicy::default(),
        )
        .unwrap();
        let accounts = coral_provider::account::AccountModule::new(providers.clone(), vault)
            .with_secret_stores(secret_stores.clone())
            .with_client_id_metadata_document(
                "https://reef.example/.well-known/oauth-client".into(),
            );
        let compiler = coral_run_executor::testing::LazyTestCompiler::client();
        let runs = coral_run::RunModule::with_compiler_client(
            coral_run::RunOutbound::new(
                DestinationPolicy::default()
                    .with_loopback(coral_outbound::NetworkAccess::HttpAndHttps),
            ),
            database.clone(),
            workspaces.clone(),
            providers.clone(),
            coral_run::RuntimeLimits::default()
                .with_compilation_timeout(coral_test_support::TEST_COMPILATION_TIMEOUT),
            compiler.clone(),
            coral_run::CoralInstanceId::generate(),
        )
        .unwrap()
        .with_accounts(accounts.clone());
        let (runs, serving) = if serve_runs {
            let (runs, serving) = coral_run::testing::serve_on_run_executor(runs).await;
            (runs, Some(serving))
        } else {
            (runs, None)
        };
        let private_tools = coral_tools::PrivateToolModule::with_compiler_client(
            database.clone(),
            workspaces.clone(),
            compiler.clone(),
            coral_test_support::TEST_COMPILATION_TIMEOUT,
        );
        // Search notification tests drive the workflow at its owner.
        let search_index = coral_search::SearchIndex::inert(database.clone());
        let provider_workflow =
            coral_administration::ProviderWorkflow::new(providers.clone(), search_index.clone());
        let accounts = accounts.with_provider_publisher(Arc::new(provider_workflow.clone()));
        let shared_tools = coral_tools::SharedToolModule::with_compiler_client(
            database.clone(),
            workspaces.clone(),
            compiler,
            coral_test_support::TEST_COMPILATION_TIMEOUT,
        );
        let mcp_origin = Arc::new(OnceLock::new());
        let ready = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let readiness = ready.clone();
        let (stop, stopping) = tokio::sync::watch::channel(false);
        let org_module = OrganizationModule::new(database.clone())
            .with_directory_provisioning(directory_provisioning);
        let user_directory = coral_auth::UserDirectory::new(database.clone())
            .with_directory_provisioning(directory_provisioning);
        let access_lifecycle =
            coral_administration::AccessLifecycleModule::new(database.clone(), workspaces.clone())
                .with_directory_provisioning(directory_provisioning);
        let organization_people = coral_administration::OrganizationPeopleWorkflow::new(
            database.clone(),
            org_module.clone(),
            workspaces.clone(),
            user_directory.clone(),
            access_lifecycle.clone(),
            directory_hook,
        );
        let server = TestServer::start(coral_grpc::routes(
            coral_grpc::Dependencies {
                web_push,
                organization: org_module,
                user_directory,
                organization_people,
                sub_agent_models: coral_administration::SubAgentModelWorkflow::new(
                    agent_models.clone(),
                    coral_administration::ProviderWorkflow::new(
                        providers.clone(),
                        search_index.clone(),
                    ),
                ),
                providers: providers.clone(),
                runs: runs.clone(),
                accounts: Some(accounts),
                provider_readiness: coral_search::UniversalSearchModule::new(
                    database.clone(),
                    workspaces.clone(),
                ),
                policies: coral_policy::ToolPolicyModule::new(database.clone(), workspaces.clone()),
                access_lifecycle,
                provider_workflow,
                workspace_workflow: coral_administration::WorkspaceWorkflow::new(
                    database.clone(),
                    workspaces.clone(),
                    providers.clone(),
                    search_index.clone(),
                ),
                workspaces: workspaces.clone(),
                tasks: tasks.clone(),
                private_tools: coral_tools::PrivateToolInspection::new(
                    database.clone(),
                    workspaces.clone(),
                ),
                private_tool_workflow: coral_administration::PrivateToolWorkflow::new(
                    database.clone(),
                    coral_tools::PrivateToolDeletion::new(workspaces.clone()),
                    search_index.clone(),
                ),
                shared_tool_workflow: coral_administration::SharedToolWorkflow::new(
                    database.clone(),
                    shared_tools.clone(),
                    coral_search::UniversalSearchModule::new(database.clone(), workspaces.clone()),
                    search_index.clone(),
                ),
                shared_tools,
                releases,
                edition,
                usage: Some(coral_usage::UsageData::new(
                    database.clone(),
                    coral_usage::Host {
                        version: "1.5.0".into(),
                        kind: coral_usage::HostKind::Server,
                        auth: coral_usage::HostAuth::Required,
                        database: database.system(),
                    },
                    coral_usage::Build::Source,
                    &coral_usage::SendEnvironment::default(),
                )),
                secret_stores: coral_administration::SecretStoreAdministration::new(
                    OrganizationModule::new(database.clone()),
                    workspaces.clone(),
                    secret_stores,
                ),
                cloud: cloud.clone(),
            },
            coral_grpc::TransportContext {
                authentication,
                clock: clock.clone(),
                mcp_origin: mcp_origin.clone(),
                invite_mode,
                built_in_sign_in,
                readiness: Arc::new(move || {
                    Box::pin(std::future::ready(
                        readiness.load(std::sync::atomic::Ordering::SeqCst),
                    ))
                }),
                stopping,
            },
        ))
        .await;
        Self {
            database: fixture,
            serving,
            vault_dir,
            channel: server.channel(),
            _server: server,
            mcp_origin,
            ready,
            stop,
            issuer,
            clock,
            owner,
            member,
            workspace,
            workspaces,
            provider_module: providers,
            runs,
            tasks,
            private_tools,
            agent_models,
            cloud,
        }
    }

    /// Stops the background Run Executor take loop so database statement counts
    /// reflect only the RPC under test.
    async fn stop_background_serving(&mut self) {
        if let Some(serving) = self.serving.take() {
            serving.stop().await;
        }
    }

    /// Starts an additional gRPC server over this fixture's existing database
    /// configured with a different `(invite_mode, built_in_sign_in, directory_provisioning)`
    /// deployment mode, avoiding redundant database migrations and Run Executors.
    async fn server_for_mode(
        &self,
        invite_mode: coral_workspace::InviteMode,
        built_in_sign_in: bool,
        directory_provisioning: coral_workspace::DirectoryProvisioning,
    ) -> TestServer {
        self.server_for_mode_with_auth(true, invite_mode, built_in_sign_in, directory_provisioning)
            .await
    }

    /// Starts an additional auth-disabled local gRPC server over this fixture's
    /// existing database.
    async fn local_server(&self) -> TestServer {
        self.server_for_mode_with_auth(
            false,
            coral_workspace::InviteMode::None,
            false,
            coral_workspace::DirectoryProvisioning::Unconfigured,
        )
        .await
    }

    #[expect(
        clippy::too_many_lines,
        reason = "wires coral_grpc::routes with the selected mode over the shared database"
    )]
    async fn server_for_mode_with_auth(
        &self,
        enabled: bool,
        invite_mode: coral_workspace::InviteMode,
        built_in_sign_in: bool,
        directory_provisioning: coral_workspace::DirectoryProvisioning,
    ) -> TestServer {
        let database = self.database.database();
        let org_module = OrganizationModule::new(database.clone())
            .with_directory_provisioning(directory_provisioning);
        let user_directory = coral_auth::UserDirectory::new(database.clone())
            .with_directory_provisioning(directory_provisioning);
        let access_lifecycle = coral_administration::AccessLifecycleModule::new(
            database.clone(),
            self.workspaces.clone(),
        )
        .with_directory_provisioning(directory_provisioning);
        let organization_people = coral_administration::OrganizationPeopleWorkflow::new(
            database.clone(),
            org_module.clone(),
            self.workspaces.clone(),
            user_directory.clone(),
            access_lifecycle.clone(),
            None,
        );
        let authentication = if enabled {
            PrincipalAuthentication::new(
                &self.issuer,
                OrganizationModule::new(database.clone()),
                self.workspaces.clone(),
                self.clock.clone(),
            )
        } else {
            PrincipalAuthentication::local(self.workspaces.clone(), self.clock.clone())
        };
        let vault =
            coral_credentials::CredentialVault::open(&self.vault_dir.path().join("key")).unwrap();
        let web_push = coral_notifications::WebPush::new(
            database.clone(),
            vault,
            Some(coral_outbound::PushHosts::default()),
            "https://reef.example.test",
            coral_outbound::DestinationPolicy::default(),
        )
        .unwrap();
        let search_index = coral_search::SearchIndex::inert(database.clone());
        let provider_workflow = coral_administration::ProviderWorkflow::new(
            self.provider_module.clone(),
            search_index.clone(),
        );
        let compiler = coral_run_executor::testing::LazyTestCompiler::client();
        let shared_tools = coral_tools::SharedToolModule::with_compiler_client(
            database.clone(),
            self.workspaces.clone(),
            compiler,
            coral_test_support::TEST_COMPILATION_TIMEOUT,
        );
        let ready = self.ready.clone();
        let stopping = self.stop.subscribe();
        TestServer::start(coral_grpc::routes(
            coral_grpc::Dependencies {
                web_push,
                organization: org_module,
                user_directory,
                organization_people,
                sub_agent_models: coral_administration::SubAgentModelWorkflow::new(
                    self.agent_models.clone(),
                    coral_administration::ProviderWorkflow::new(
                        self.provider_module.clone(),
                        search_index.clone(),
                    ),
                ),
                providers: self.provider_module.clone(),
                runs: self.runs.clone(),
                accounts: None,
                provider_readiness: coral_search::UniversalSearchModule::new(
                    database.clone(),
                    self.workspaces.clone(),
                ),
                policies: coral_policy::ToolPolicyModule::new(
                    database.clone(),
                    self.workspaces.clone(),
                ),
                access_lifecycle,
                provider_workflow,
                workspace_workflow: coral_administration::WorkspaceWorkflow::new(
                    database.clone(),
                    self.workspaces.clone(),
                    self.provider_module.clone(),
                    search_index.clone(),
                ),
                workspaces: self.workspaces.clone(),
                tasks: self.tasks.clone(),
                private_tools: coral_tools::PrivateToolInspection::new(
                    database.clone(),
                    self.workspaces.clone(),
                ),
                private_tool_workflow: coral_administration::PrivateToolWorkflow::new(
                    database.clone(),
                    coral_tools::PrivateToolDeletion::new(self.workspaces.clone()),
                    search_index.clone(),
                ),
                shared_tool_workflow: coral_administration::SharedToolWorkflow::new(
                    database.clone(),
                    shared_tools.clone(),
                    coral_search::UniversalSearchModule::new(
                        database.clone(),
                        self.workspaces.clone(),
                    ),
                    search_index,
                ),
                shared_tools,
                releases: None,
                edition: coral_edition::EditionInspection::default(),
                usage: None,
                secret_stores: coral_administration::SecretStoreAdministration::new(
                    OrganizationModule::new(database),
                    self.workspaces.clone(),
                    coral_secret_store::SecretStores::default(),
                ),
                cloud: None,
            },
            coral_grpc::TransportContext {
                authentication,
                clock: self.clock.clone(),
                mcp_origin: self.mcp_origin.clone(),
                invite_mode,
                built_in_sign_in,
                readiness: Arc::new(move || {
                    Box::pin(std::future::ready(
                        ready.load(std::sync::atomic::Ordering::SeqCst),
                    ))
                }),
                stopping,
            },
        ))
        .await
    }

    /// Gives the Workspace its Built-in Provider, as creating one in
    /// production does.
    async fn install_builtin(&self) {
        let database = self.database.database();
        let mut tx = database.begin().await.unwrap();
        self.provider_module
            .install_coral_defined_in_transaction(
                &mut tx,
                &change(&self.owner),
                self.workspace.id(),
                coral_provider::CoralDefinedProvider::Builtin,
            )
            .await
            .unwrap()
            .skip_search();
        tx.commit().await.unwrap();
    }

    fn token(&self, user: &AuthenticatedUser, audience: &str) -> String {
        let now = self.clock.now();
        if audience == "mcp" {
            self.issuer
                .issue_workspace_access_token(
                    user.user_id().as_str(),
                    "test",
                    audience,
                    self.workspace.id(),
                    now,
                )
                .unwrap()
                .access_token
        } else {
            self.issuer
                .issue_access_token(user.user_id().as_str(), "test", audience, now)
                .unwrap()
                .access_token
        }
    }

    fn workspace_service(
        &self,
    ) -> management::workspace_service_client::WorkspaceServiceClient<Channel> {
        management::workspace_service_client::WorkspaceServiceClient::new(self.channel.clone())
    }

    fn memberships(
        &self,
    ) -> management::workspace_membership_service_client::WorkspaceMembershipServiceClient<Channel>
    {
        management::workspace_membership_service_client::WorkspaceMembershipServiceClient::new(
            self.channel.clone(),
        )
    }

    fn organization_memberships(
        &self,
    ) -> management::organization_membership_service_client::OrganizationMembershipServiceClient<
        Channel,
    > {
        management::organization_membership_service_client::OrganizationMembershipServiceClient::new(
            self.channel.clone(),
        )
    }

    fn agents(&self) -> management::agent_service_client::AgentServiceClient<Channel> {
        management::agent_service_client::AgentServiceClient::new(self.channel.clone())
    }

    fn registrations(
        &self,
    ) -> management::agent_registration_service_client::AgentRegistrationServiceClient<Channel>
    {
        management::agent_registration_service_client::AgentRegistrationServiceClient::new(
            self.channel.clone(),
        )
    }

    fn task_service(&self) -> management::task_service_client::TaskServiceClient<Channel> {
        management::task_service_client::TaskServiceClient::new(self.channel.clone())
    }

    fn internal_task_service(&self) -> internal::task_service_client::TaskServiceClient<Channel> {
        internal::task_service_client::TaskServiceClient::new(self.channel.clone())
    }

    fn activity(&self) -> management::activity_service_client::ActivityServiceClient<Channel> {
        management::activity_service_client::ActivityServiceClient::new(self.channel.clone())
    }

    fn setups(
        &self,
    ) -> management::provider_setup_service_client::ProviderSetupServiceClient<Channel> {
        management::provider_setup_service_client::ProviderSetupServiceClient::new(
            self.channel.clone(),
        )
    }

    fn providers(&self) -> management::provider_service_client::ProviderServiceClient<Channel> {
        management::provider_service_client::ProviderServiceClient::new(self.channel.clone())
    }

    fn cloud_service(&self) -> management::cloud_service_client::CloudServiceClient<Channel> {
        management::cloud_service_client::CloudServiceClient::new(self.channel.clone())
    }

    fn accounts(
        &self,
    ) -> management::provider_account_service_client::ProviderAccountServiceClient<Channel> {
        management::provider_account_service_client::ProviderAccountServiceClient::new(
            self.channel.clone(),
        )
    }

    fn private_tools(
        &self,
    ) -> management::private_tool_service_client::PrivateToolServiceClient<Channel> {
        management::private_tool_service_client::PrivateToolServiceClient::new(self.channel.clone())
    }

    fn shared_tools(
        &self,
    ) -> management::shared_tool_service_client::SharedToolServiceClient<Channel> {
        management::shared_tool_service_client::SharedToolServiceClient::new(self.channel.clone())
    }

    fn policies(&self) -> management::tool_policy_service_client::ToolPolicyServiceClient<Channel> {
        management::tool_policy_service_client::ToolPolicyServiceClient::new(self.channel.clone())
    }

    fn usage_data(&self) -> management::usage_data_service_client::UsageDataServiceClient<Channel> {
        management::usage_data_service_client::UsageDataServiceClient::new(self.channel.clone())
    }

    fn editions(&self) -> management::edition_service_client::EditionServiceClient<Channel> {
        management::edition_service_client::EditionServiceClient::new(self.channel.clone())
    }

    fn releases(&self) -> management::release_service_client::ReleaseServiceClient<Channel> {
        management::release_service_client::ReleaseServiceClient::new(self.channel.clone())
    }

    fn secret_stores(
        &self,
    ) -> management::secret_store_service_client::SecretStoreServiceClient<Channel> {
        management::secret_store_service_client::SecretStoreServiceClient::new(self.channel.clone())
    }

    fn organization_workspaces(
        &self,
    ) -> management::organization_workspace_service_client::OrganizationWorkspaceServiceClient<
        Channel,
    > {
        management::organization_workspace_service_client::OrganizationWorkspaceServiceClient::new(
            self.channel.clone(),
        )
    }

    /// Provisions another User with a current Organization Membership.
    async fn organization_user(&self, id: &str, role: OrganizationRole) -> AuthenticatedUser {
        coral_test_support::provision_user(self.database.database(), id, role).await
    }

    /// Records verified login profiles the way `coral-auth` does at sign-in.
    async fn sign_in_profiles(&self, profiles: &[(&AuthenticatedUser, &str, &str, bool)]) {
        let database = self.database.database();
        let mut tx = database.begin().await.unwrap();
        OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
            .await
            .unwrap();
        for (user, name, email, verified) in profiles {
            OrganizationModule::refresh_profile_in_transaction(
                &mut tx,
                user.user_id(),
                coral_workspace::VerifiedUserProfile::new(
                    Some(name),
                    Some(email),
                    Some(*verified),
                    None,
                ),
                coral_db::UnixNanos::new(1),
            )
            .await
            .unwrap();
        }
        tx.commit().await.unwrap();
    }

    /// Waits on the Run's change notifications, not a poll, until it is terminal. An
    /// observation also returns while a request waits on a person, so it observes again.
    async fn settle(&self, actor: &AuthenticatedPrincipal, run: &coral_run::RunId) {
        let observe = async || {
            self.runs
                .observe(
                    actor,
                    self.workspace.id(),
                    run,
                    &coral_run::RunObservation::initial(std::time::Duration::from_secs(30))
                        .unwrap(),
                )
                .await
                .unwrap()
        };
        let mut settled = observe().await;
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        while !settled.state().is_terminal() && tokio::time::Instant::now() < deadline {
            settled = observe().await;
        }
        assert!(settled.state().is_terminal(), "{:?}", settled.state());
    }

    async fn task(&self, actor: &AuthenticatedPrincipal) -> coral_task::Task {
        self.tasks
            .start(
                actor,
                self.workspace.id(),
                coral_task::TaskIntent::parse("private-intent").unwrap(),
                coral_db::UnixNanos::new(1),
            )
            .await
            .unwrap()
    }
}

#[tokio::test]
async fn workspace_management_requires_a_membership_even_for_an_organization_owner() {
    let f = Fixture::new().await;
    let mut client = f.workspace_service();
    let creator = f.token(&f.member, "reef");
    let created = client
        .create_workspace(request(
            management::CreateWorkspaceRequest {
                display_name: "Alice's Workspace".into(),
                request_id: uuid::Uuid::new_v4().to_string(),
            },
            &creator,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(created.display_name, "Alice's Workspace");
    assert_eq!(created.mcp_endpoint, "");
    assert_eq!(created.organization_mcp_endpoint, "");
    assert_eq!(
        created.effective_role,
        management::WorkspaceRole::Owner as i32
    );
    f.mcp_origin.set("https://mcp.example.test".into()).unwrap();
    let get = management::GetWorkspaceRequest {
        name: created.name.clone(),
    };
    let inspected = client
        .get_workspace(request(get.clone(), &creator, "reef"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(inspected.state, management::WorkspaceState::Active as i32);
    assert_eq!(
        inspected.mcp_endpoint,
        format!("https://mcp.example.test/{}/mcp", inspected.name)
    );
    assert_eq!(
        inspected.organization_mcp_endpoint,
        "https://mcp.example.test/mcp"
    );
    assert_eq!(
        inspected.effective_role,
        management::WorkspaceRole::Owner as i32
    );
    assert_eq!(inspected.current_user, "users/member");
    assert_ne!(inspected.etag, "");
    let rename = management::UpdateWorkspaceRequest {
        workspace: Some(management::Workspace {
            display_name: "Renamed".into(),
            ..inspected.clone()
        }),
        update_mask: Some(prost_types::FieldMask {
            paths: vec!["display_name".into()],
        }),
    };
    // The Organization Owner holds no Membership here: the Workspace is concealed.
    let outsider = f.token(&f.owner, "reef");
    let denied = [
        client
            .get_workspace(request(get.clone(), &outsider, "reef"))
            .await
            .unwrap_err(),
        client
            .update_workspace(request(rename.clone(), &outsider, "reef"))
            .await
            .unwrap_err(),
    ];
    for error in denied {
        assert_eq!(
            (error.code(), error_reason(&error).as_str()),
            (tonic::Code::NotFound, "NOT_FOUND")
        );
    }
    assert_eq!(
        client
            .get_workspace(request(get, &creator, "reef"))
            .await
            .unwrap()
            .into_inner(),
        inspected,
        "the denied rename changed nothing"
    );
    let changed = client
        .update_workspace(request(rename, &creator, "reef"))
        .await
        .unwrap()
        .into_inner();
    assert_ne!(changed.etag, inspected.etag);
    let stale = client
        .archive_workspace(request(
            management::ArchiveWorkspaceRequest {
                name: created.name,
                etag: inspected.etag,
            },
            &creator,
            "reef",
        ))
        .await
        .unwrap_err();
    assert_eq!(stale.code(), tonic::Code::Aborted);
    assert_eq!(error_reason(&stale), "ETAG_MISMATCH");
}

/// coral-workspace owns who is listed. This checks the `enabled` projection of
/// both listings and that a Member reads the Owner directory but not the Members.
#[tokio::test]
async fn membership_listings_project_enabled_and_hide_members_from_members() {
    let f = Fixture::new().await;
    let mut client = f.memberships();
    let parent = format!("workspaces/{}", f.workspace.id());
    let disabled = f
        .organization_user("disabled", OrganizationRole::Member)
        .await;
    f.workspaces
        .set_membership(
            &change(&f.owner),
            f.workspace.id(),
            &disabled,
            WorkspaceRole::Owner,
        )
        .await
        .unwrap();
    coral_test_support::set_upstream_disabled(&f.database.database(), disabled.user_id(), true)
        .await;
    let listed = client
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
    let mut memberships: Vec<_> = listed
        .memberships
        .iter()
        .map(|m| (m.user.as_str(), m.role, m.enabled))
        .collect();
    memberships.sort_unstable();
    let (owner_role, member_role) = (
        management::WorkspaceRole::Owner as i32,
        management::WorkspaceRole::Member as i32,
    );
    assert_eq!(
        memberships,
        [
            ("users/disabled", owner_role, false),
            ("users/member", member_role, true),
            ("users/owner", owner_role, true),
        ]
    );
    assert_eq!(
        client
            .list_workspace_memberships(request(
                management::ListWorkspaceMembershipsRequest {
                    parent: parent.clone(),
                    ..Default::default()
                },
                &f.token(&f.member, "reef"),
                "reef"
            ))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    let owners = client
        .list_workspace_owners(request(
            management::ListWorkspaceOwnersRequest {
                parent: parent.clone(),
                ..Default::default()
            },
            &f.token(&f.member, "reef"),
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    let mut owners: Vec<_> = owners
        .owners
        .iter()
        .map(|owner| {
            let profile = owner.profile.as_ref().unwrap();
            assert_eq!(profile.user, owner.user);
            (owner.user.as_str(), owner.enabled)
        })
        .collect();
    owners.sort_unstable();
    assert_eq!(owners, [("users/disabled", false), ("users/owner", true)]);
    let mine = client
        .get_workspace_membership(request(
            management::GetWorkspaceMembershipRequest {
                name: format!("{parent}/memberships/member"),
            },
            &f.token(&f.member, "reef"),
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(mine.role, management::WorkspaceRole::Member as i32);
    assert!(mine.enabled);
}

/// coral-workspace owns rotation and lifecycle rules
/// (`rotation_preserves_identity_and_lifecycle_loss_blocks_stale_authority`).
/// Over the wire, each credential a management RPC returns is the one the MCP
/// audience accepts: an accepted Agent finds no Task, a rejected one is unauthenticated.
#[tokio::test]
async fn agent_management_rotates_once_and_revokes_real_credentials() {
    let f = Fixture::new().await;
    let token = f.token(&f.owner, "reef");
    let issued = f
        .agents()
        .create_agent(request(
            management::CreateAgentRequest {
                parent: format!("workspaces/{}", f.workspace.id()),
                display_name: "Worker".into(),
                request_id: uuid::Uuid::new_v4().to_string(),
                expire_time: None,
            },
            &token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    let task = format!(
        "workspaces/{}/tasks/{}",
        f.workspace.id(),
        uuid::Uuid::new_v4()
    );
    let probe = async |credential: &str| {
        f.internal_task_service()
            .get_task(request(
                internal::GetTaskRequest { name: task.clone() },
                credential,
                "mcp",
            ))
            .await
            .unwrap_err()
            .code()
    };
    assert_eq!(probe(&issued.credential).await, tonic::Code::NotFound);
    let registration = issued.registration.unwrap();
    let rotate = management::RotateAgentCredentialRequest {
        name: registration.name,
        etag: registration.etag,
        request_id: uuid::Uuid::new_v4().to_string(),
    };
    let rotated = f
        .registrations()
        .rotate_agent_credential(request(rotate.clone(), &token, "reef"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        probe(&issued.credential).await,
        tonic::Code::Unauthenticated
    );
    assert_eq!(probe(&rotated.credential).await, tonic::Code::NotFound);
    let again = f
        .registrations()
        .rotate_agent_credential(request(rotate, &token, "reef"))
        .await
        .unwrap_err();
    assert_eq!(
        (again.code(), error_reason(&again).as_str()),
        (tonic::Code::Aborted, "ETAG_MISMATCH")
    );
    assert_eq!(
        probe(&rotated.credential).await,
        tonic::Code::NotFound,
        "a refused rotation changed nothing"
    );
    let mut agent = rotated.agent.unwrap();
    agent.state = management::AgentState::Disabled.into();
    f.agents()
        .update_agent(request(
            management::UpdateAgentRequest {
                agent: Some(agent),
                update_mask: Some(prost_types::FieldMask {
                    paths: vec!["state".into()],
                }),
            },
            &token,
            "reef",
        ))
        .await
        .unwrap();
    assert_eq!(
        probe(&rotated.credential).await,
        tonic::Code::Unauthenticated
    );
}

/// Two instants for a server's clock, in 2001 and in 2100: the host's clock
/// is decades after one and decades before the other. A handler that reads
/// the host's clock finds a deadline set by the first long past, and one set
/// by the second never reached.
const CLOCK_STARTS: [coral_db::UnixNanos; 2] = [
    coral_db::UnixNanos::new(978_307_200 * 1_000_000_000),
    coral_db::UnixNanos::new(4_102_444_800 * 1_000_000_000),
];

fn timestamp(instant: coral_db::UnixNanos) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: i64::try_from(instant.whole_seconds()).unwrap(),
        nanos: 0,
    }
}

/// coral-workspace owns what blocks an Agent's access
/// (`inspection_reports_all_coral_access_blockers_without_clearing_them`). Over the wire, the
/// instant that decides `EXPIRED` is the request's: the server's clock as
/// authentication read it.
///
/// Catches: a handler that reads the host's clock, which blocks the Agent
/// from its first answer, or never.
#[tokio::test]
async fn an_agent_is_blocked_as_expired_once_the_servers_clock_reaches_its_registrations_expiry() {
    let lifetime = std::time::Duration::from_hours(1);
    for start in CLOCK_STARTS {
        let clock = coral_test_support::ManualClock::starting_at(start);
        let f = Fixture::at(clock.clone()).await;
        let parent = format!("workspaces/{}", f.workspace.id());
        let issued = f
            .agents()
            .create_agent(request(
                management::CreateAgentRequest {
                    parent: parent.clone(),
                    display_name: "Worker".into(),
                    request_id: uuid::Uuid::new_v4().to_string(),
                    expire_time: Some(timestamp(start.checked_add(lifetime).unwrap())),
                },
                &f.token(&f.owner, "reef"),
                "reef",
            ))
            .await
            .unwrap()
            .into_inner();
        let created = issued.agent.unwrap();
        // The blockers `GetAgent` and `ListAgents` show at the clock's
        // instant, to a token issued at it.
        let shown = async || {
            let token = f.token(&f.owner, "reef");
            let got = f
                .agents()
                .get_agent(request(
                    management::GetAgentRequest {
                        name: created.name.clone(),
                    },
                    &token,
                    "reef",
                ))
                .await
                .unwrap()
                .into_inner();
            let listed = f
                .agents()
                .list_agents(request(
                    management::ListAgentsRequest {
                        parent: parent.clone(),
                        page_size: 0,
                        page_token: String::new(),
                        ..Default::default()
                    },
                    &token,
                    "reef",
                ))
                .await
                .unwrap()
                .into_inner()
                .agents;
            let [listed] = listed.as_slice() else {
                panic!("one Agent: {listed:?}")
            };
            [got.access_blockers, listed.access_blockers.clone()]
        };
        let none = Vec::<i32>::new();
        let expired = vec![management::AgentAccessBlocker::Expired as i32];

        assert_eq!(created.access_blockers, none, "created at {start:?}");
        assert_eq!(shown().await, [none.clone(), none], "at {start:?}");

        clock.advance(lifetime);

        assert_eq!(
            shown().await,
            [expired.clone(), expired],
            "an hour after {start:?}"
        );
    }
}

#[tokio::test]
async fn local_agent_authentication_reports_database_outages_as_unavailable() {
    let f = Fixture::with_session_auth(false).await;
    let issued = f
        .workspaces
        .create_agent(
            &change(&f.owner),
            &RequestId::generate(),
            f.workspace.id(),
            AgentDisplayName::parse("agent").unwrap(),
            None,
        )
        .await
        .unwrap();
    let principal = f
        .workspaces
        .authenticate_agent(
            f.workspace.id(),
            issued.credential.expose(),
            coral_db::UnixNanos::new(1),
        )
        .await
        .unwrap();
    let task = f
        .tasks
        .start(
            &principal,
            f.workspace.id(),
            coral_task::TaskIntent::parse("Private goal").unwrap(),
            coral_db::UnixNanos::new(1),
        )
        .await
        .unwrap();
    let name = format!("workspaces/{}/tasks/{}", f.workspace.id(), task.id());
    let mut client = f.internal_task_service();
    let get = |credential: &str| {
        request(
            internal::GetTaskRequest { name: name.clone() },
            credential,
            "mcp",
        )
    };
    assert_eq!(
        client.get_task(get("invalid")).await.unwrap_err().code(),
        tonic::Code::Unauthenticated
    );
    assert_eq!(
        client
            .get_task(get(issued.credential.expose()))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::NotFound
    );

    f.database.database().close().await;
    let error = client
        .get_task(get(issued.credential.expose()))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable);
    assert_eq!(error.message(), "AUTHENTICATION_UNAVAILABLE");
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one transport scenario includes authority changes and a retained credential"
)]
async fn audience_reachability_is_not_principal_authority() {
    let f = Fixture::new().await;
    let issued = f
        .workspaces
        .create_agent(
            &change(&f.owner),
            &RequestId::generate(),
            f.workspace.id(),
            AgentDisplayName::parse("agent").unwrap(),
            None,
        )
        .await
        .unwrap();
    let name = format!(
        "workspaces/{}/agents/{}/registration",
        f.workspace.id(),
        issued.inspection.agent.principal().id()
    );
    let mut client = f.registrations();
    for (user, token_audience, claimed_audience, expected) in [
        (&f.owner, "mcp", "mcp", tonic::Code::PermissionDenied),
        (&f.owner, "mcp", "reef", tonic::Code::Unauthenticated),
        (
            &f.owner,
            "https://reef.example.test",
            "reef",
            tonic::Code::Unauthenticated,
        ),
        (&f.member, "reef", "reef", tonic::Code::NotFound),
    ] {
        let error = client
            .get_agent_registration(request(
                management::GetAgentRegistrationRequest { name: name.clone() },
                &f.token(user, token_audience),
                claimed_audience,
            ))
            .await
            .unwrap_err();
        assert_eq!(error.code(), expected);
    }
    assert_eq!(
        client
            .get_agent_registration(management::GetAgentRegistrationRequest { name: name.clone() })
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
    let registered = client
        .get_agent_registration(request(
            management::GetAgentRegistrationRequest { name: name.clone() },
            &f.token(&f.owner, "reef"),
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(registered.name, name);
    assert_eq!(
        registered.uid,
        issued.inspection.registration.id().to_string()
    );
    assert!(registered.enabled);
    // The same token does not retain a role after the owning domain changes it.
    let retained = f.token(&f.member, "reef");
    f.workspaces
        .set_membership(
            &change(&f.owner),
            f.workspace.id(),
            &f.member,
            WorkspaceRole::Owner,
        )
        .await
        .unwrap();
    client
        .get_agent_registration(request(
            management::GetAgentRegistrationRequest { name: name.clone() },
            &retained,
            "reef",
        ))
        .await
        .unwrap();
    // An Organization Owner who leaves the Workspace keeps no authority in it.
    coral_administration::AccessLifecycleModule::new(f.database.database(), f.workspaces.clone())
        .remove_workspace_member(
            &change(&f.owner),
            f.workspace.id(),
            f.owner.user_id(),
            &IfMatch::any(),
        )
        .await
        .unwrap();
    let left = client
        .get_agent_registration(request(
            management::GetAgentRegistrationRequest { name: name.clone() },
            &f.token(&f.owner, "reef"),
            "reef",
        ))
        .await
        .unwrap_err();
    assert_eq!(
        (left.code(), error_reason(&left).as_str()),
        (tonic::Code::NotFound, "NOT_FOUND")
    );
    f.workspaces
        .set_membership(
            &change(&f.member),
            f.workspace.id(),
            &f.owner,
            WorkspaceRole::Owner,
        )
        .await
        .unwrap();
    f.workspaces
        .set_membership(
            &change(&f.owner),
            f.workspace.id(),
            &f.member,
            WorkspaceRole::Member,
        )
        .await
        .unwrap();
    assert_eq!(
        client
            .get_agent_registration(request(
                management::GetAgentRegistrationRequest { name },
                &retained,
                "reef"
            ))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::NotFound
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "both real transports share one confidentiality and revocation scenario"
)]
async fn task_concealment_and_live_membership_survive_both_audiences() {
    let f = Fixture::new().await;
    // The designated Owner cannot read a Member's private Task.
    let task = f
        .task(&AuthenticatedPrincipal::user(f.member.clone()))
        .await;
    let name = format!("workspaces/{}/tasks/{}", f.workspace.id(), task.id());
    let mut reef = f.task_service();
    let hidden = reef
        .get_task(request(
            management::GetTaskRequest { name: name.clone() },
            &f.token(&f.owner, "reef"),
            "reef",
        ))
        .await
        .unwrap_err();
    let absent = reef
        .get_task(request(
            management::GetTaskRequest {
                name: format!(
                    "workspaces/{}/tasks/{}",
                    f.workspace.id(),
                    uuid::Uuid::new_v4()
                ),
            },
            &f.token(&f.owner, "reef"),
            "reef",
        ))
        .await
        .unwrap_err();
    assert_eq!(hidden.code(), tonic::Code::NotFound);
    assert_eq!(
        (hidden.code(), hidden.message()),
        (absent.code(), absent.message())
    );
    let visible = reef
        .get_task(request(
            management::GetTaskRequest { name: name.clone() },
            &f.token(&f.member, "reef"),
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(visible.intent, "private-intent");
    let mut mcp = f.internal_task_service();
    let scoped = f.token(&f.member, "mcp");
    assert_eq!(
        mcp.get_task(request(
            internal::GetTaskRequest { name: name.clone() },
            &scoped,
            "mcp"
        ))
        .await
        .unwrap()
        .into_inner()
        .intent,
        "private-intent"
    );
    let hidden = mcp
        .get_task(request(
            internal::GetTaskRequest { name: name.clone() },
            &f.token(&f.owner, "mcp"),
            "mcp",
        ))
        .await
        .unwrap_err();
    assert_eq!(hidden.code(), tonic::Code::NotFound);
    let unscoped = f
        .issuer
        .issue_access_token(
            f.member.user_id().as_str(),
            "test",
            "mcp",
            coral_db::UnixNanos::new(coral_test_support::now_unix_nanos()),
        )
        .unwrap()
        .access_token;
    for token in [
        unscoped,
        f.token(&f.member, "reef"),
        f.token(&f.member, "https://mcp.example.test"),
    ] {
        assert_eq!(
            mcp.get_task(request(
                internal::GetTaskRequest { name: name.clone() },
                &token,
                "mcp"
            ))
            .await
            .unwrap_err()
            .code(),
            tonic::Code::Unauthenticated
        );
    }
    assert_eq!(
        mcp.get_task(request(
            internal::GetTaskRequest { name: name.clone() },
            &f.token(&f.member, "reef"),
            "reef"
        ))
        .await
        .unwrap_err()
        .code(),
        tonic::Code::PermissionDenied
    );
    let other = f
        .workspaces
        .create(
            &change(&f.member),
            WorkspaceDisplayName::parse("other").unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        mcp.get_task(request(
            internal::GetTaskRequest {
                name: format!("workspaces/{}/tasks/{}", other.id(), task.id())
            },
            &scoped,
            "mcp"
        ))
        .await
        .unwrap_err()
        .code(),
        tonic::Code::Unauthenticated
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
    assert_eq!(
        mcp.get_task(request(internal::GetTaskRequest { name }, &scoped, "mcp"))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::NotFound
    );
}

/// `GetEdition` projects the Edition and each registered feature's state, as
/// the server holds them when asked. A source build, which registers no
/// Enterprise Feature, answers Community with none. Only a signed-in User may
/// ask. `coral-edition` owns how a state follows the Edition.
#[tokio::test]
async fn edition_inspection_projects_the_edition_and_its_features() {
    let ask = |fixture: &Fixture| {
        let request = request(
            management::GetEditionRequest {},
            &fixture.token(&fixture.member, "reef"),
            "reef",
        );
        let mut client = fixture.editions();
        async move { client.get_edition(request).await.unwrap().into_inner() }
    };
    let feature = |id: &str, display_name: &str, state: management::EnterpriseFeatureState| {
        management::EnterpriseFeature {
            id: id.into(),
            display_name: display_name.into(),
            state: state.into(),
        }
    };

    let source = Fixture::new().await;
    assert_eq!(
        ask(&source).await,
        management::GetEditionResponse {
            edition: management::Edition::Community.into(),
            features: vec![],
            cloud_managed: false,
            executions_paused_reason: management::CloudExecutionsPausedReason::Unspecified.into(),
            organization_name: String::new(),
        }
    );

    let switch = Arc::new(coral_edition::test_fixtures::SwitchedEdition::default());
    let check = coral_edition::EditionCheck::new(switch.clone());
    let licensed = Fixture::with_edition(coral_edition::EditionInspection::new(
        check.clone(),
        coral_edition::EnterpriseFeatures::default()
            .with(coral_edition::EnterpriseFeature::new(
                coral_edition::EnterpriseFeatureId::new("example-feature"),
                "Example feature",
            ))
            .with(coral_edition::EnterpriseFeature::new(
                coral_edition::EnterpriseFeatureId::new("other-feature"),
                "Other feature",
            )),
    ))
    .await;
    for (source, edition, first, second) in [
        (
            None,
            management::Edition::Community,
            management::EnterpriseFeatureState::NeedsEnterprise,
            management::EnterpriseFeatureState::NeedsEnterprise,
        ),
        (
            Some(vec!["example-feature"]),
            management::Edition::Enterprise,
            management::EnterpriseFeatureState::Enabled,
            management::EnterpriseFeatureState::NeedsEnterprise,
        ),
        (
            Some(vec!["example-feature", "other-feature"]),
            management::Edition::Enterprise,
            management::EnterpriseFeatureState::Enabled,
            management::EnterpriseFeatureState::Enabled,
        ),
    ] {
        match source {
            None => switch.set(coral_edition::Edition::Community),
            Some(enabled) => check.set_cloud_edition(coral_edition::CloudEdition::new(
                coral_edition::Edition::Enterprise,
                enabled,
            )),
        }
        assert_eq!(
            ask(&licensed).await,
            management::GetEditionResponse {
                edition: edition.into(),
                features: vec![
                    feature("example-feature", "Example feature", first),
                    feature("other-feature", "Other feature", second),
                ],
                cloud_managed: false,
                executions_paused_reason: management::CloudExecutionsPausedReason::Unspecified
                    .into(),
                organization_name: String::new(),
            }
        );
    }

    let denied = licensed
        .editions()
        .get_edition(tonic::Request::new(management::GetEditionRequest {}))
        .await
        .unwrap_err();
    assert_eq!(
        (denied.code(), error_reason(&denied).as_str()),
        (tonic::Code::Unauthenticated, "UNAUTHENTICATED")
    );
}

/// The release projection names what the check found, and nothing when the
/// operator turned the check off. Only a signed-in User may ask.
#[tokio::test]
async fn release_inspection_projects_the_newer_release() {
    let feed = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .respond_with(
            wiremock::ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({ "tag_name": "v99.0.0" })),
        )
        .mount(&feed)
        .await;
    let check = coral_release::ReleaseCheck::new(
        coral_outbound::Client::new(
            DestinationPolicy::default().with_loopback(coral_outbound::NetworkAccess::HttpAndHttps),
            std::time::Duration::from_secs(5),
        )
        .unwrap(),
        url::Url::parse(&feed.uri()).unwrap(),
        semver::Version::parse("1.0.0").unwrap(),
    );
    check.refresh().await.unwrap();

    let on = Fixture::compose(
        true,
        Some(check),
        coral_secret_store::SecretStores::default(),
    )
    .await;
    let off = Fixture::new().await;
    for (fixture, expected) in [
        (
            &on,
            Some(management::NewerRelease {
                version: "99.0.0".into(),
                notes_url: "https://github.com/withcoral/coral/releases/tag/v99.0.0".into(),
            }),
        ),
        (&off, None),
    ] {
        let answer = fixture
            .releases()
            .get_newer_release(request(
                management::GetNewerReleaseRequest {},
                &fixture.token(&fixture.member, "reef"),
                "reef",
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(answer.release, expected);
    }

    let denied = on
        .releases()
        .get_newer_release(tonic::Request::new(management::GetNewerReleaseRequest {}))
        .await
        .unwrap_err();
    assert_eq!(denied.code(), tonic::Code::Unauthenticated);
}

/// An Owner reads usage data with its exact report JSON and changes the
/// setting. A Member does neither, and a denial is `PERMISSION_DENIED`.
#[tokio::test]
async fn usage_data_projects_the_view_and_denies_members() {
    let fixture = Fixture::new().await;
    let member = fixture.token(&fixture.member, "reef");
    let owner = fixture.token(&fixture.owner, "reef");

    let denied = fixture
        .usage_data()
        .get_usage_data(request(management::GetUsageDataRequest {}, &member, "reef"))
        .await
        .unwrap_err();
    assert_eq!(denied.code(), tonic::Code::PermissionDenied);
    assert_eq!(error_reason(&denied), "PERMISSION_DENIED");

    let view = fixture
        .usage_data()
        .get_usage_data(request(management::GetUsageDataRequest {}, &owner, "reef"))
        .await
        .unwrap()
        .into_inner();
    assert!(view.sharing);
    assert_eq!(view.block(), management::UsageSendBlock::SourceBuild);
    assert_eq!(view.kind(), management::UsageHostKind::Server);
    assert_eq!(view.last_sent, None);
    let next: serde_json::Value = serde_json::from_str(&view.next_report_json).unwrap();
    assert_eq!(
        next.pointer("/coral/auth"),
        Some(&serde_json::json!("required"))
    );

    let denied = fixture
        .usage_data()
        .set_usage_data_sharing(request(
            management::SetUsageDataSharingRequest { sharing: false },
            &member,
            "reef",
        ))
        .await
        .unwrap_err();
    assert_eq!(denied.code(), tonic::Code::PermissionDenied);
    assert_eq!(error_reason(&denied), "PERMISSION_DENIED");

    let changed = fixture
        .usage_data()
        .set_usage_data_sharing(request(
            management::SetUsageDataSharingRequest { sharing: false },
            &owner,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(!changed.sharing);
}

/// The projection names each store, its kind and its state, and a denial is a denial.
#[tokio::test]
async fn only_an_organization_owner_lists_the_defined_secret_stores() {
    let named = |name| coral_secret_store::SecretStoreName::parse(name).unwrap();
    let fixture = Fixture::compose(
        true,
        None,
        coral_secret_store::SecretStores::new([
            (
                named("zeta"),
                coral_secret_store::SecretStoreKind::new("test", "Test store").unwrap(),
                Arc::new(coral_test_support::InMemorySecretStore::new()) as _,
            ),
            (
                named("alpha"),
                coral_secret_store::SecretStoreKind::missing("absent").unwrap(),
                Arc::new(coral_secret_store::MissingKind) as _,
            ),
        ])
        .unwrap(),
    )
    .await;
    let list = |principal, audience| {
        let mut client = fixture.secret_stores();
        let request = request(
            management::ListSecretStoresRequest {},
            &fixture.token(principal, audience),
            audience,
        );
        async move { client.list_secret_stores(request).await }
    };

    let answer = list(&fixture.owner, "reef").await.unwrap().into_inner();
    assert_eq!(
        answer.secret_stores,
        [
            management::SecretStore {
                name: "secretStores/alpha".into(),
                kind: "absent".into(),
                kind_label: "absent".into(),
                state: management::SecretStoreState::KindMissing.into(),
                reference_form: None,
            },
            management::SecretStore {
                name: "secretStores/zeta".into(),
                kind: "test".into(),
                kind_label: "Test store".into(),
                state: management::SecretStoreState::Available.into(),
                reference_form: None,
            },
        ]
    );

    let denied = list(&fixture.member, "reef").await.unwrap_err();
    assert_eq!(denied.code(), tonic::Code::PermissionDenied);
    let anonymous = fixture
        .secret_stores()
        .list_secret_stores(tonic::Request::new(management::ListSecretStoresRequest {}))
        .await
        .unwrap_err();
    assert_eq!(anonymous.code(), tonic::Code::Unauthenticated);

    // Defining none yet and turning Secret Stores off answer apart, so Reef
    // still shows how to define one in the first case.
    for (stores, disabled) in [
        (coral_secret_store::SecretStores::default(), false),
        (coral_secret_store::SecretStores::disabled(), true),
    ] {
        let none = Fixture::compose(true, None, stores).await;
        let answer = none
            .secret_stores()
            .list_secret_stores(request(
                management::ListSecretStoresRequest {},
                &none.token(&none.owner, "reef"),
                "reef",
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            answer,
            management::ListSecretStoresResponse {
                secret_stores: Vec::new(),
                disabled,
            }
        );
    }
}

/// A deployment that defines only the `platform` store.
async fn platform_store_fixture() -> Fixture {
    Fixture::compose(
        true,
        None,
        coral_secret_store::SecretStores::new([(
            coral_secret_store::SecretStoreName::parse("platform").unwrap(),
            coral_secret_store::SecretStoreKind::new("test", "Test store").unwrap(),
            Arc::new(coral_test_support::InMemorySecretStore::new()) as _,
        )])
        .unwrap(),
    )
    .await
}

fn grant_request(
    fixture: &Fixture,
    store: &str,
    request_id: &str,
) -> management::GrantSecretStoreRequest {
    management::GrantSecretStoreRequest {
        workspace: format!("workspaces/{}", fixture.workspace.id()),
        secret_store: store.into(),
        request_id: request_id.into(),
    }
}

/// Each refusal has its status and reason. The rules themselves are the domain's.
#[tokio::test]
async fn a_refused_grant_has_its_status_and_reason() {
    let fixture = platform_store_fixture().await;
    let owner = fixture.token(&fixture.owner, "reef");
    let member = fixture.token(&fixture.member, "reef");
    for (i, (token, store, code, reason)) in [
        (
            &member,
            "secretStores/platform",
            tonic::Code::PermissionDenied,
            "PERMISSION_DENIED",
        ),
        (
            &owner,
            "secretStores/undefined",
            tonic::Code::FailedPrecondition,
            "SECRET_STORE_NOT_DEFINED",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let input = grant_request(
            &fixture,
            store,
            &format!("00000000-0000-4000-8000-00000000001{i}"),
        );
        let status = fixture
            .secret_stores()
            .grant_secret_store(request(input, token, "reef"))
            .await
            .unwrap_err();
        assert_eq!(
            (status.code(), error_reason(&status).as_str()),
            (code, reason)
        );
    }
    let input = grant_request(
        &fixture,
        "secretStores/Not A Name",
        "00000000-0000-4000-8000-000000000020",
    );
    let malformed = fixture
        .secret_stores()
        .grant_secret_store(request(input, &owner, "reef"))
        .await
        .unwrap_err();
    assert_eq!(malformed.code(), tonic::Code::InvalidArgument);
}

/// Both readers see the store's availability, and a revocation takes a removed store.
#[tokio::test]
async fn grants_cross_the_wire_with_their_availability() {
    let fixture = platform_store_fixture().await;
    let owner = fixture.token(&fixture.owner, "reef");
    let workspace = format!("workspaces/{}", fixture.workspace.id());
    let input = grant_request(
        &fixture,
        "secretStores/platform",
        "00000000-0000-4000-8000-000000000001",
    );
    fixture
        .secret_stores()
        .grant_secret_store(request(input, &owner, "reef"))
        .await
        .unwrap();
    // Config defined this store once.
    fixture
        .workspaces
        .grant_secret_store(
            &change(&fixture.owner),
            &RequestId::generate(),
            fixture.workspace.id(),
            "removed",
        )
        .await
        .unwrap();

    // A granted store says what a reference to it holds; the in-memory store
    // holds a path and a key.
    let platform = management::SecretStore {
        name: "secretStores/platform".into(),
        kind: "test".into(),
        kind_label: "Test store".into(),
        state: management::SecretStoreState::Available.into(),
        reference_form: Some(management::SecretReferenceForm {
            path_label: "Path".into(),
            path_prefix: String::new(),
            key_label: "Key".into(),
            key_required: true,
        }),
    };
    let removed = management::SecretStore {
        name: "secretStores/removed".into(),
        state: management::SecretStoreState::Removed.into(),
        ..management::SecretStore::default()
    };
    let all = fixture
        .secret_stores()
        .list_secret_store_grants(request(
            management::ListSecretStoreGrantsRequest {},
            &owner,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    let [first, second] = all.grants.as_slice() else {
        panic!("expected two grants, got {:?}", all.grants);
    };
    assert_eq!(first.workspace, workspace);
    assert_eq!(
        first.workspace_state,
        management::WorkspaceState::Active as i32
    );
    assert_ne!(first.workspace_display_name, "");
    assert_eq!(first.secret_store.as_ref(), Some(&platform));
    assert_eq!(second.secret_store.as_ref(), Some(&removed));

    let own = fixture
        .secret_stores()
        .list_workspace_secret_stores(request(
            management::ListWorkspaceSecretStoresRequest {
                parent: workspace.clone(),
            },
            &owner,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(own.secret_stores, [platform, removed]);

    fixture
        .secret_stores()
        .revoke_secret_store(request(
            management::RevokeSecretStoreRequest {
                workspace,
                secret_store: "secretStores/removed".into(),
                request_id: "00000000-0000-4000-8000-000000000030".into(),
            },
            &owner,
            "reef",
        ))
        .await
        .unwrap();
}
