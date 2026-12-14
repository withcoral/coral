//! Shared Provider Setup and Publication choreography for tests, through the
//! same Setup interface Reef calls.
//!
//! Fixture authors explicitly choose anonymous authentication when their
//! document has no supported default; production never makes that decision for
//! an Owner. The `test-fixtures` feature enables this module for
//! dev-dependencies; production builds never do.

use std::collections::BTreeMap;

use coral_catalog::{
    AuthenticationConfiguration, McpDiscoverySnapshot, OpenApiDocument, ProviderConfiguration,
};
use coral_credentials::CredentialValues;
use coral_workspace::{ChangeContext, IfMatch, WorkspaceId};

use crate::account::AccountModule;
use crate::{
    Committed, CredentialRoute, Error, ManagementRequestId, Provider, ProviderAccess,
    ProviderModule, ProviderNamespace, ProviderPublication, ProviderPublicationOutcome,
    ProviderRegenerationRequest, ProviderSetup, ProviderSetupId, ProviderSetupSource,
    WorkspaceProviderPublicationRequest,
};

/// Shared fixture choreography on [`ProviderModule`], exercising the same Setup
/// and Publication workflow Reef calls.
#[async_trait::async_trait]
pub trait ConfiguredProviderFixtures {
    /// Prepares and confirms an OpenAPI update Setup for `provider` using the
    /// document's suggested configuration.
    ///
    /// # Errors
    ///
    /// Returns any Setup or configuration refusal from [`ProviderModule`].
    ///
    /// # Panics
    ///
    /// Panics when `document` has no valid configuration review.
    async fn prepare_update_fixture(
        &self,
        context: &ChangeContext,
        workspace: &WorkspaceId,
        provider: &ProviderId,
        document: OpenApiDocument,
    ) -> Result<ProviderSetup, Error>;

    /// Regenerates `provider` from its current configuration with `route` as
    /// its new credential route.
    ///
    /// # Errors
    ///
    /// Returns any Setup, configuration, or Regeneration refusal from
    /// [`ProviderModule`].
    ///
    /// # Panics
    ///
    /// Panics when the current Setup review holds no confirmed configuration.
    async fn change_account_setting_fixture(
        &self,
        context: &ChangeContext,
        workspace: &WorkspaceId,
        provider: &ProviderId,
        if_match: &IfMatch,
        route: CredentialRoute,
    ) -> Result<ProviderAccess, Error>;

    /// Prepares, authorizes with `values`, and publishes a shared-credential
    /// OpenAPI Provider at `namespace`.
    ///
    /// # Errors
    ///
    /// Returns any Setup, Account authorization, or Publication refusal.
    ///
    /// # Panics
    ///
    /// Panics when `namespace` is invalid, authorization produces no
    /// provisional grant, or Publication does not produce a Provider.
    async fn publish_shared_fixture(
        &self,
        context: &ChangeContext,
        workspace: &WorkspaceId,
        document: OpenApiDocument,
        namespace: &str,
        accounts: &AccountModule,
        values: CredentialValues,
    ) -> Result<Provider, Error>;

    /// Creates and confirms an MCP discovery Setup in `workspace`.
    ///
    /// # Errors
    ///
    /// Returns any Setup or configuration refusal from [`ProviderModule`].
    ///
    /// # Panics
    ///
    /// Panics when the fixture's suggested configuration reports validation
    /// errors.
    async fn prepare_mcp_fixture(
        &self,
        context: &ChangeContext,
        workspace: &WorkspaceId,
        snapshot: McpDiscoverySnapshot,
    ) -> Result<ProviderSetup, Error>;

    /// Creates and confirms an OpenAPI Setup in `workspace`, defaulting to
    /// anonymous authentication when `document` declares none.
    ///
    /// # Errors
    ///
    /// Returns any Setup or configuration refusal from [`ProviderModule`].
    ///
    /// # Panics
    ///
    /// Panics when the fixture configuration reports validation errors.
    async fn prepare_openapi_fixture(
        &self,
        context: &ChangeContext,
        workspace: &WorkspaceId,
        document: OpenApiDocument,
    ) -> Result<ProviderSetup, Error>;

    /// Prepares and publishes an OpenAPI Provider at `namespace` with `route`.
    ///
    /// # Errors
    ///
    /// Returns any Setup or Publication refusal from [`ProviderModule`].
    ///
    /// # Panics
    ///
    /// Panics when `namespace` is invalid or Publication produces diagnostics
    /// instead of a published Provider.
    async fn publish_openapi_fixture(
        &self,
        context: &ChangeContext,
        workspace: &WorkspaceId,
        document: OpenApiDocument,
        namespace: &str,
        route: CredentialRoute,
    ) -> Result<Provider, Error>;

    /// Attempts the Publication of a configured `setup` at `namespace` with
    /// `route`, as the Owner does in Reef.
    ///
    /// # Errors
    ///
    /// Returns any Publication refusal from [`ProviderModule`].
    ///
    /// # Panics
    ///
    /// Panics when `namespace` is invalid.
    async fn publish_setup_fixture(
        &self,
        context: &ChangeContext,
        workspace: &WorkspaceId,
        setup: &ProviderSetupId,
        namespace: &str,
        route: CredentialRoute,
    ) -> Result<ProviderPublication, Error>;
}

use crate::ProviderId;

#[async_trait::async_trait]
impl ConfiguredProviderFixtures for ProviderModule {
    async fn prepare_update_fixture(
        &self,
        context: &ChangeContext,
        workspace: &WorkspaceId,
        provider: &ProviderId,
        document: OpenApiDocument,
    ) -> Result<ProviderSetup, Error> {
        let values = document
            .configuration_review()
            .expect("fixture configuration")
            .suggested;
        let setup = self
            .prepare_setup(
                context,
                workspace,
                ProviderSetupSource::OpenApiDocument(document),
                Some(provider),
            )
            .await?;
        let review = self
            .review_setup_configuration(context.actor(), workspace, setup.id())
            .await?;
        self.confirm_setup_configuration(context, workspace, setup.id(), review.revision, values)
            .await?;
        self.get_setup(context.actor(), workspace, setup.id()).await
    }

    async fn change_account_setting_fixture(
        &self,
        context: &ChangeContext,
        workspace: &WorkspaceId,
        provider: &ProviderId,
        if_match: &IfMatch,
        route: CredentialRoute,
    ) -> Result<ProviderAccess, Error> {
        let setup = self
            .prepare_setup(
                context,
                workspace,
                ProviderSetupSource::Current,
                Some(provider),
            )
            .await?;
        let review = self
            .review_setup_configuration(context.actor(), workspace, setup.id())
            .await?;
        let review = self
            .confirm_setup_configuration(
                context,
                workspace,
                setup.id(),
                review.revision,
                review.confirmed.expect("current configuration"),
            )
            .await?;
        let publication = self
            .regenerate_provider(
                context,
                if_match,
                ProviderRegenerationRequest::new(
                    fixture_management_request_id(),
                    workspace.clone(),
                    provider.clone(),
                    setup.id().clone(),
                    review.revision,
                )
                .with_account_setting(route)
                .with_incompatible_configuration_confirmation(),
            )
            .await?
            .skip_search();
        if publication.outcome() == ProviderPublicationOutcome::Failed {
            return Err(Error::ProviderChangedDuringPublication);
        }
        Ok(self
            .inspect_provider(context.actor(), workspace, provider)
            .await?
            .access()
            .clone())
    }

    async fn publish_shared_fixture(
        &self,
        context: &ChangeContext,
        workspace: &WorkspaceId,
        document: OpenApiDocument,
        namespace: &str,
        accounts: &AccountModule,
        values: CredentialValues,
    ) -> Result<Provider, Error> {
        let setup = self
            .prepare_openapi_fixture(context, workspace, document)
            .await?;
        let review = self
            .review_setup_configuration(context.actor(), workspace, setup.id())
            .await?;
        let grant = accounts
            .authorize_setup(context, workspace, setup.id(), review.revision, values)
            .await?;
        let publication = self
            .publish_workspace_provider(
                context,
                WorkspaceProviderPublicationRequest::new(
                    fixture_management_request_id(),
                    workspace.clone(),
                    setup.id().clone(),
                    ProviderNamespace::parse(namespace).expect("namespace"),
                    CredentialRoute::Fixed,
                )
                .with_account_grant(grant.provisional_grant_id.expect("provisional grant")),
            )
            .await?
            .skip_search();
        Ok(publication
            .published_provider()
            .expect("published shared Provider")
            .clone())
    }

    async fn prepare_mcp_fixture(
        &self,
        context: &ChangeContext,
        workspace: &WorkspaceId,
        snapshot: McpDiscoverySnapshot,
    ) -> Result<ProviderSetup, Error> {
        let setup = Box::pin(self.prepare_setup(
            context,
            workspace,
            ProviderSetupSource::McpSnapshot(snapshot),
            None,
        ))
        .await?;
        let review = self
            .review_setup_configuration(context.actor(), setup.owner(), setup.id())
            .await?;
        let values = review.document.map_or_else(
            || ProviderConfiguration {
                request_headers: BTreeMap::new(),
                authentication: Some(AuthenticationConfiguration::None),
                credential_fields: BTreeMap::new(),
                servers: BTreeMap::new(),
                display_name: "MCP fixture".into(),
            },
            |review| review.suggested,
        );
        let confirmed = self
            .confirm_setup_configuration(
                context,
                setup.owner(),
                setup.id(),
                review.revision,
                values,
            )
            .await?;
        assert!(
            confirmed.errors.is_empty(),
            "fixture configuration: {:?}",
            confirmed.errors
        );
        self.get_setup(context.actor(), workspace, setup.id()).await
    }

    async fn prepare_openapi_fixture(
        &self,
        context: &ChangeContext,
        workspace: &WorkspaceId,
        document: OpenApiDocument,
    ) -> Result<ProviderSetup, Error> {
        let configuration = fixture_configuration(&document);
        let setup = Box::pin(self.prepare_setup(
            context,
            workspace,
            ProviderSetupSource::OpenApiDocument(document),
            None,
        ))
        .await?;
        let confirmed = self
            .confirm_setup_configuration(context, setup.owner(), setup.id(), 0, configuration)
            .await?;
        assert!(
            confirmed.errors.is_empty(),
            "fixture configuration: {:?}",
            confirmed.errors
        );
        self.get_setup(context.actor(), workspace, setup.id()).await
    }

    async fn publish_openapi_fixture(
        &self,
        context: &ChangeContext,
        workspace: &WorkspaceId,
        document: OpenApiDocument,
        namespace: &str,
        route: CredentialRoute,
    ) -> Result<Provider, Error> {
        let setup = self
            .prepare_openapi_fixture(context, workspace, document)
            .await?;
        let publication = self
            .publish_setup_fixture(context, workspace, setup.id(), namespace, route)
            .await?;
        Ok(publication
            .published_provider()
            .unwrap_or_else(|| {
                panic!(
                    "fixture publication failed: {:?} {:?}",
                    publication.outcome(),
                    publication.diagnostic()
                )
            })
            .clone())
    }

    async fn publish_setup_fixture(
        &self,
        context: &ChangeContext,
        workspace: &WorkspaceId,
        setup: &ProviderSetupId,
        namespace: &str,
        route: CredentialRoute,
    ) -> Result<ProviderPublication, Error> {
        self.publish_workspace_provider(
            context,
            WorkspaceProviderPublicationRequest::new(
                fixture_management_request_id(),
                workspace.clone(),
                setup.clone(),
                ProviderNamespace::parse(namespace).expect("namespace"),
                route,
            ),
        )
        .await
        .map(Committed::skip_search)
    }
}

fn fixture_management_request_id() -> ManagementRequestId {
    ManagementRequestId::parse(&uuid::Uuid::new_v4().to_string()).expect("request")
}

fn fixture_configuration(document: &OpenApiDocument) -> ProviderConfiguration {
    let mut configuration = document.configuration_review().map_or_else(
        |_| ProviderConfiguration {
            request_headers: BTreeMap::new(),
            authentication: None,
            credential_fields: BTreeMap::new(),
            servers: BTreeMap::new(),
            display_name: "Fixture".into(),
        },
        |review| review.suggested,
    );
    configuration
        .authentication
        .get_or_insert(AuthenticationConfiguration::None);
    configuration
}
