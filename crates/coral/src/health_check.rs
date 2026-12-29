//! Check readiness for either role without starting Coral or opening state.

use std::time::Duration;

use anyhow::{Context as _, Result, ensure};
use tonic::transport::Endpoint;
use tonic_health::pb::{
    HealthCheckRequest, health_check_response::ServingStatus, health_client::HealthClient,
};

#[derive(Debug, clap::Args)]
pub(super) struct Args {
    /// gRPC address of the Coral Instance or Run Executor.
    #[arg(
        long,
        env = "CORAL_HEALTHCHECK_ADDR",
        default_value = "127.0.0.1:14555"
    )]
    address: String,
}

pub(super) async fn check(args: Args) -> Result<()> {
    let endpoint = Endpoint::from_shared(format!("http://{}", args.address))?;
    let status = tokio::time::timeout(Duration::from_secs(2), async {
        let mut client = HealthClient::new(endpoint.connect().await?);
        let response = client
            .check(HealthCheckRequest {
                service: "coral.readiness".into(),
            })
            .await?;
        anyhow::Ok(response.into_inner().status())
    })
    .await
    .context("readiness check timed out")??;
    ensure!(
        status == ServingStatus::Serving,
        "coral.readiness is {status:?}"
    );
    Ok(())
}
