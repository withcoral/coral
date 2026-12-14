//! Recorded authored source locations survive a server restart and reach Reef
//! through the server's own private gRPC listener.
#![allow(
    clippy::unwrap_used,
    reason = "fixture setup fails the restart test if it cannot complete"
)]

use std::sync::Arc;

use coral_app::ServerBuilder;
use coral_grpc::coral::management::v1::{
    self as wire, activity_service_client::ActivityServiceClient,
    activity_source_location::Document,
};
use coral_workspace::{
    AuthenticatedPrincipal, ChangeContext, TraceId, WorkspaceDisplayName, WorkspaceModule,
    local_organization_owner,
};
use tempfile::TempDir;

const PRIVATE_TOOL: &str =
    "export default function forecast({ city }: { city: string }) {\n    console.info(city);\n}";
const PROGRAM: &str = "console.log(\"l\");\nawait coral.emit({ step: 1 });\nawait coral.private.report.forecast({ city: \"Oslo\" });";

/// Accepts one Run in the server's database and waits for it to succeed.
async fn record_run(
    database: Arc<coral_db::Database>,
) -> (coral_workspace::WorkspaceId, coral_run::RunId) {
    let owner = local_organization_owner();
    let context = ChangeContext::new(
        owner.clone(),
        coral_db::UnixNanos::new(1),
        TraceId::current_or_new(),
    );
    let workspaces = WorkspaceModule::new(database.clone());
    let workspace = workspaces
        .create(&context, WorkspaceDisplayName::parse("Locations").unwrap())
        .await
        .unwrap();
    let workspace = workspace.id().clone();
    let principal = AuthenticatedPrincipal::user(owner);
    let compiler = coral_run_executor::testing::LazyTestCompiler::client();
    coral_tools::PrivateToolModule::with_compiler_client(
        database.clone(),
        workspaces.clone(),
        compiler.clone(),
        coral_test_support::TEST_COMPILATION_TIMEOUT,
    )
    .save(
        &coral_tools::PrivateToolChangeContext::new(
            principal.clone(),
            coral_db::UnixNanos::new(1),
            TraceId::current_or_new(),
        ),
        &workspace,
        coral_tools::PrivateToolSave::new(
            coral_tools::PrivateToolPath::parse("report.forecast").unwrap(),
            coral_tools::AuthoredToolDescription::parse("Forecast one city").unwrap(),
            coral_tools::AuthoredToolSource::parse(PRIVATE_TOOL).unwrap(),
        ),
    )
    .await
    .unwrap();
    let providers = coral_provider::ProviderModule::new(
        coral_outbound::DestinationPolicy::default(),
        database.clone(),
        workspaces.clone(),
        coral_catalog::BuiltinCatalog::running().unwrap(),
        coral_catalog::SchemaGraphCache::with_default_budget(),
    );
    // Every Workspace Coral serves has its Private Provider.
    let mut transaction = database.begin().await.unwrap();
    providers
        .install_coral_defined_in_transaction(
            &mut transaction,
            &context,
            &workspace,
            coral_provider::CoralDefinedProvider::Private,
        )
        .await
        .unwrap()
        .skip_search();
    transaction.commit().await.unwrap();
    let runs = coral_run::RunModule::with_compiler_client(
        coral_run::RunOutbound::new(coral_outbound::DestinationPolicy::default()),
        database.clone(),
        workspaces,
        providers,
        coral_run::RuntimeLimits::default()
            .with_compilation_timeout(coral_test_support::TEST_COMPILATION_TIMEOUT),
        compiler,
        coral_run::CoralInstanceId::generate(),
    )
    .unwrap();
    let (runs, _serving) = coral_run::testing::serve_on_run_executor(runs).await;
    let run = runs
        .start(
            &principal,
            &workspace,
            coral_run::RunSubmission::new(
                coral_run::ProgramSource::parse(PROGRAM).unwrap(),
                coral_run::RunTimeout::from_millis(60_000).unwrap(),
            ),
        )
        .await
        .unwrap()
        .run_id()
        .clone();
    let settled = runs
        .observe(
            &principal,
            &workspace,
            &run,
            &coral_run::RunObservation::initial(std::time::Duration::from_secs(30)).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(settled.state(), coral_run::RunState::Succeeded);
    (workspace, run)
}

fn reef<T>(message: T) -> tonic::Request<T> {
    let mut request = tonic::Request::new(message);
    request
        .metadata_mut()
        .insert("coral-audience", "reef".parse().unwrap());
    request
}

#[tokio::test]
async fn recorded_locations_survive_a_restart_on_the_private_listener() {
    let temp = TempDir::new().unwrap();
    coral_test_support::write_server_config(
        temp.path(),
        "[listeners.web]\npublic_url = 'http://127.0.0.1:5173'\n",
    );

    let first = ServerBuilder::new()
        .with_config_dir(temp.path())
        .start()
        .await
        .unwrap();
    let (workspace, run) = record_run(first.database()).await;
    first.shutdown().await.unwrap();

    let second = ServerBuilder::new()
        .with_config_dir(temp.path())
        .start()
        .await
        .unwrap();
    let mut client = ActivityServiceClient::connect(second.endpoint_uri().to_owned())
        .await
        .unwrap();
    let run_name = format!("workspaces/{workspace}/runs/{run}");
    let detail = client
        .inspect_run(reef(wire::InspectRunRequest {
            name: run_name,
            page_size: 100,
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    let [snapshot] = detail.linked_private_tools.as_slice() else {
        panic!("one linked snapshot")
    };
    let at = |document: Document, line, column| {
        Some(wire::ActivitySourceLocation {
            document: Some(document),
            line,
            column,
        })
    };
    let program = |line, column| at(Document::Program(wire::ActivityEmpty {}), line, column);
    let in_snapshot = |line, column| {
        at(
            Document::PrivateTool(snapshot.private_tool.clone()),
            line,
            column,
        )
    };
    let outputs = detail
        .events
        .iter()
        .filter(|event| {
            matches!(
                event.payload,
                Some(
                    wire::activity_run_event::Payload::ProgramEmitted(_)
                        | wire::activity_run_event::Payload::ProgramLogged(_)
                )
            )
        })
        .map(|event| event.source_location.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        outputs,
        vec![program(1, 9), program(2, 13), in_snapshot(2, 13)]
    );
    second.shutdown().await.unwrap();
}
