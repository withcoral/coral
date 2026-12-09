//! Resource-specific Reef projection of Provider Setup and Publication. Domain
//! Modules own authority, sealing, promotion, and the terminal transaction.
use super::status::{self, invalid, safe_status};
use super::workspaces::{change, page, page_start, timestamp, workspace_id};
use super::{GrpcServices, management as wire};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use coral_catalog::AuthenticationKind;
use coral_db::UnixNanos;
use coral_provider::access::{CredentialRoute, ProviderCallRoot, ProviderNamespace};
use coral_provider::{
    self as domain, ManagementRequestId, ProviderId, ProviderSetupId, WorkspaceId,
};
use coral_workspace::{AuthenticatedUser, IfMatch};
use tonic::{Request, Response, Status};
use wire::create_provider_setup_request::Input;
mod configuration;

pub(super) fn scope(parent: &str) -> Result<WorkspaceId, Status> {
    workspace_id(parent)
}

pub(super) fn parent(owner: &WorkspaceId) -> String {
    format!("workspaces/{owner}")
}

pub(super) fn resource<'a>(
    name: &'a str,
    collection: &str,
) -> Result<(WorkspaceId, &'a str), Status> {
    let (prefix, id) = name
        .rsplit_once(&format!("/{collection}/"))
        .ok_or_else(invalid)?;
    if id.is_empty() || id.contains('/') {
        return Err(invalid());
    }
    Ok((scope(prefix)?, id))
}

pub(super) fn provider_name(provider: &domain::Provider) -> String {
    format!("{}/providers/{}", parent(provider.owner()), provider.id())
}

fn credential_route(route: CredentialRoute) -> wire::CredentialRoute {
    let kind = match route {
        CredentialRoute::None => wire::credential_route::Kind::None,
        CredentialRoute::Caller => wire::credential_route::Kind::Caller,
        CredentialRoute::Fixed => wire::credential_route::Kind::Fixed,
    };
    wire::CredentialRoute { kind: kind.into() }
}

pub(super) fn provider_view(
    provider: &domain::Provider,
    blockers: &[domain::access::ProviderBlocker],
    search_index: Option<coral_search::SearchIndexState>,
) -> wire::Provider {
    let call_root = provider.call_root();
    wire::Provider {
        name: provider_name(provider),
        display_name: provider.display_name().into(),
        state: match provider.state() {
            domain::ProviderState::Active => wire::ProviderState::Active,
            domain::ProviderState::Disabled => wire::ProviderState::Disabled,
        }
        .into(),
        etag: provider.etag(),
        namespace: call_root
            .namespace()
            .map_or_default(|namespace| namespace.as_str().into()),
        call_root: call_root.as_str().into(),
        builtin: matches!(call_root, ProviderCallRoot::Builtin),
        icon_digest: provider.icon_digest().unwrap_or_default().into(),
        credential_route: Some(credential_route(provider.credential_route())),
        account_setting_version: provider.account_setting_version(),
        blockers: blockers
            .iter()
            .map(|blocker| {
                match blocker {
                    domain::access::ProviderBlocker::WorkspaceArchived => {
                        wire::ProviderBlocker::WorkspaceArchived
                    }
                    domain::access::ProviderBlocker::ProviderDisabled => {
                        wire::ProviderBlocker::ProviderDisabled
                    }
                    domain::access::ProviderBlocker::CallerAccountRequired => {
                        wire::ProviderBlocker::CallerAccountRequired
                    }
                    domain::access::ProviderBlocker::SharedAccountRequired => {
                        wire::ProviderBlocker::SharedAccountRequired
                    }
                    domain::access::ProviderBlocker::AccountSettingIncompatible => {
                        wire::ProviderBlocker::AccountSettingIncompatible
                    }
                    domain::access::ProviderBlocker::NoToolsReady => {
                        wire::ProviderBlocker::NoToolsReady
                    }
                }
                .into()
            })
            .collect(),
        search_index_state: match search_index {
            None => wire::SearchIndexState::Unspecified,
            Some(coral_search::SearchIndexState::Pending) => wire::SearchIndexState::Pending,
            Some(coral_search::SearchIndexState::Indexed) => wire::SearchIndexState::Indexed,
            Some(coral_search::SearchIndexState::Failed { .. }) => wire::SearchIndexState::Failed,
        }
        .into(),
        search_index_failure_reason: match search_index {
            Some(coral_search::SearchIndexState::Failed {
                reason: Some(reason),
            }) => search_index_failure_reason(reason),
            _ => wire::SearchIndexFailureReason::Unspecified,
        }
        .into(),
    }
}

const fn search_index_failure_reason(
    reason: coral_search::SearchIndexFailure,
) -> wire::SearchIndexFailureReason {
    use coral_search::SearchIndexFailure as Failure;
    match reason {
        Failure::InvalidEntry => wire::SearchIndexFailureReason::InvalidEntry,
        Failure::TimedOut => wire::SearchIndexFailureReason::TimedOut,
        Failure::Clock => wire::SearchIndexFailureReason::Clock,
        Failure::Corrupt => wire::SearchIndexFailureReason::Corrupt,
        Failure::Provider => wire::SearchIndexFailureReason::Provider,
        Failure::Database => wire::SearchIndexFailureReason::Database,
    }
}

/// The canonical resource name of one Tool of the Provider `parent`.
pub(super) fn tool_name(parent: &str, key: &coral_catalog::ToolKey) -> String {
    format!("{parent}/tools/{}", URL_SAFE_NO_PAD.encode(key.as_str()))
}

pub(super) fn tool_hints(hints: coral_catalog::ToolHints) -> wire::ToolHints {
    wire::ToolHints {
        read_only: hints.read_only(),
        destructive: hints.destructive(),
        idempotent: hints.idempotent(),
        open_world: hints.open_world(),
    }
}

fn tool_view(parent: &str, tool: &coral_catalog::ToolSummary) -> wire::ProviderTool {
    wire::ProviderTool {
        name: tool_name(parent, &tool.key),
        relative_path: tool.relative_path.clone(),
        summary: tool.summary.clone(),
        description: tool.description.clone(),
        hints: Some(tool_hints(tool.hints)),
        available: tool.availability == coral_catalog::ToolAvailability::Available,
        diagnostics: blocking_diagnostics(&tool.diagnostics),
        tags: tool.tags.clone(),
    }
}

/// The reasons a Tool cannot run. Warnings about how its TypeScript types widen
/// leave it runnable, so they are not among them.
pub(super) fn blocking_diagnostics(
    diagnostics: &[domain::PublicationDiagnostic],
) -> Vec<wire::ProviderDiagnostic> {
    diagnostics
        .iter()
        .filter(|value| value.is_blocking())
        .map(diagnostic)
        .collect()
}

pub(super) fn consent_navigation(
    value: coral_provider::account::ConsentNavigation,
) -> wire::ProviderConsentNavigation {
    wire::ProviderConsentNavigation {
        url: value.into_url(),
    }
}

fn authorization_view(
    authorization: domain::SetupAuthorization,
) -> wire::ProviderSetupAuthorization {
    wire::ProviderSetupAuthorization {
        state: match authorization.state {
            domain::SetupAuthorizationState::Pending => wire::SetupAuthorizationState::Pending,
            domain::SetupAuthorizationState::Exchanging => {
                wire::SetupAuthorizationState::Exchanging
            }
            domain::SetupAuthorizationState::Succeeded => wire::SetupAuthorizationState::Succeeded,
            domain::SetupAuthorizationState::Failed => wire::SetupAuthorizationState::Failed,
            domain::SetupAuthorizationState::Canceled => wire::SetupAuthorizationState::Canceled,
            domain::SetupAuthorizationState::Expired => wire::SetupAuthorizationState::Expired,
        }
        .into(),
        user_code: authorization.user_code,
        consent_navigation: authorization.authorization_url.map(consent_navigation),
        consent_rejected: authorization.consent_rejected,
        requested_scopes: authorization.requested_scopes,
        client_bootstrap: match authorization.client_bootstrap {
            Some(coral_catalog::OAuthClientBootstrap::ClientIdMetadataDocument) => {
                wire::ClientBootstrap::ClientIdMetadataDocument
            }
            Some(coral_catalog::OAuthClientBootstrap::DynamicClientRegistration) => {
                wire::ClientBootstrap::DynamicClientRegistration
            }
            Some(coral_catalog::OAuthClientBootstrap::Manual) => wire::ClientBootstrap::Manual,
            None => wire::ClientBootstrap::Unspecified,
        }
        .into(),
        expire_time: Some(timestamp(authorization.expires_at)),
        failure_code: authorization.failure_code.unwrap_or_default(),
        client_id: authorization.client_id.unwrap_or_default(),
        publish: authorization
            .publish
            .map(|publish| wire::ProviderSetupPublication {
                request_id: publish.request_id().to_string(),
                namespace: publish.namespace().as_str().to_owned(),
                credential_route: Some(credential_route(publish.route())),
            }),
    }
}

fn publication_view(publication: &domain::ProviderPublication) -> wire::ProviderPublication {
    wire::ProviderPublication {
        name: format!(
            "{}/providerPublications/{}",
            parent(publication.request().workspace_id()),
            publication.id()
        ),
        outcome: outcome(publication.outcome()).into(),
        diagnostic: publication.diagnostic().map(diagnostic),
        provider: publication
            .published_provider()
            .map_or_default(provider_name),
    }
}

fn setup_publication(
    value: Option<wire::ProviderSetupPublication>,
) -> Result<Option<domain::SetupPublication>, Status> {
    value
        .map(|publish| {
            domain::SetupPublication::new(
                ManagementRequestId::parse(&publish.request_id).map_err(error)?,
                ProviderNamespace::parse(&publish.namespace).map_err(error)?,
                route(publish.credential_route)?,
            )
            .map_err(error)
        })
        .transpose()
}
pub(super) fn diagnostic(value: &domain::PublicationDiagnostic) -> wire::ProviderDiagnostic {
    wire::ProviderDiagnostic {
        code: value.code().into(),
        message: value.message().into(),
    }
}

fn outcome(value: domain::ProviderPublicationOutcome) -> wire::ProviderPublicationOutcome {
    match value {
        domain::ProviderPublicationOutcome::Succeeded => {
            wire::ProviderPublicationOutcome::Succeeded
        }
        domain::ProviderPublicationOutcome::Failed => wire::ProviderPublicationOutcome::Failed,
    }
}

pub(super) fn route(value: Option<wire::CredentialRoute>) -> Result<CredentialRoute, Status> {
    let value = value.ok_or_else(invalid)?;
    match wire::credential_route::Kind::try_from(value.kind) {
        Ok(wire::credential_route::Kind::None) => Ok(CredentialRoute::None),
        Ok(wire::credential_route::Kind::Caller) => Ok(CredentialRoute::Caller),
        Ok(wire::credential_route::Kind::Fixed) => Ok(CredentialRoute::Fixed),
        _ => Err(invalid()),
    }
}

pub(super) fn error(value: domain::Error) -> Status {
    use domain::Error as E;
    use tonic::Code;
    let (code, reason) = match value {
        E::Workspace(inner) => return super::workspaces::error(inner),
        E::InvalidInput(_)
        | E::AccountInput
        | E::Credentials(coral_credentials::Error::InvalidSecret)
        | E::Catalog(coral_catalog::Error::InvalidInput(_)) => {
            (Code::InvalidArgument, "INVALID_PROVIDER_INPUT")
        }
        E::ProviderNotFound
        | E::ProviderSetupNotFound
        | E::ProviderPublicationNotFound
        | E::ToolNotFound
        | E::AccountNotFound => (Code::NotFound, "NOT_FOUND"),
        E::ConsentDestinationRejected => (Code::FailedPrecondition, "CONSENT_DESTINATION_REJECTED"),
        E::OutboundDestinationRejected => {
            (Code::FailedPrecondition, "OUTBOUND_DESTINATION_REJECTED")
        }
        E::InputUnavailable => (Code::FailedPrecondition, "INPUT_UNAVAILABLE"),
        E::Catalog(coral_catalog::Error::OpenApiDocumentTooLarge) => {
            (Code::InvalidArgument, "OPENAPI_DOCUMENT_TOO_LARGE")
        }
        E::Catalog(coral_catalog::Error::OpenApiDocumentNotText) => {
            (Code::InvalidArgument, "OPENAPI_DOCUMENT_NOT_TEXT")
        }
        E::ProviderSetupConsumed => (Code::FailedPrecondition, "SETUP_CONSUMED"),
        E::ProviderSetupNotApplicable => (Code::FailedPrecondition, "SETUP_NOT_APPLICABLE"),
        E::ProviderSetupNotReady => (Code::FailedPrecondition, "SETUP_NOT_READY"),
        E::ClientBootstrapUnavailable => (Code::FailedPrecondition, "CLIENT_BOOTSTRAP_UNAVAILABLE"),
        E::ClientMetadataNotPublic => (Code::FailedPrecondition, "CLIENT_METADATA_NOT_PUBLIC"),
        E::ClientMetadataUnresolved => (Code::FailedPrecondition, "CLIENT_METADATA_UNRESOLVED"),
        E::AuthorizationDiscovery(failure) => {
            return safe_status(
                Code::FailedPrecondition,
                &format!(
                    "AUTHORIZATION_DISCOVERY_{}",
                    failure.code().to_ascii_uppercase()
                ),
            );
        }
        E::ProviderCallRootConflict => (Code::AlreadyExists, "NAMESPACE_IN_USE"),
        E::BuiltinProviderManaged => (Code::FailedPrecondition, "BUILTIN_PROVIDER_MANAGED"),
        E::OAuthClientConfiguration => (Code::FailedPrecondition, "OAUTH_CLIENT_CONFIGURATION"),
        E::AccountRequired => (Code::FailedPrecondition, "ACCOUNT_REQUIRED"),
        E::SecretReferenceNotAllowed => (Code::FailedPrecondition, "SECRET_REFERENCE_NOT_ALLOWED"),
        E::SecretStoreNotGranted => (Code::FailedPrecondition, "SECRET_STORE_NOT_GRANTED"),
        E::SecretStoreRead(read) => (
            // A store that did not answer may answer a retry.
            if read == coral_secret_store::Error::Unreachable {
                Code::Unavailable
            } else {
                Code::FailedPrecondition
            },
            match read {
                coral_secret_store::Error::Unreachable => "SECRET_STORE_UNREACHABLE",
                coral_secret_store::Error::EntryNotFound => "SECRET_ENTRY_NOT_FOUND",
                coral_secret_store::Error::KeyNotFound => "SECRET_KEY_NOT_FOUND",
                coral_secret_store::Error::PermissionDenied => "SECRET_STORE_PERMISSION_DENIED",
                coral_secret_store::Error::MalformedResponse => "SECRET_STORE_MALFORMED_RESPONSE",
                coral_secret_store::Error::NeedsEnterprise => "SECRET_STORE_NEEDS_ENTERPRISE",
                coral_secret_store::Error::KindMissing => "SECRET_STORE_KIND_MISSING",
            },
        ),
        E::RequestIdConflict => (Code::AlreadyExists, "REQUEST_ID_CONFLICT"),
        E::PendingAuthorizationLimit => (Code::ResourceExhausted, "PENDING_AUTHORIZATION_LIMIT"),
        E::ProviderChangedDuringPublication | E::CredentialRouteChanged => {
            (Code::Aborted, "PROVIDER_CHANGED")
        }
        E::EtagMismatch => (Code::Aborted, "ETAG_MISMATCH"),
        E::IncompatibleConfigurationConfirmationRequired => (
            Code::FailedPrecondition,
            "INCOMPATIBLE_CONFIGURATION_CONFIRMATION_REQUIRED",
        ),
        E::ProviderAlreadyActive | E::ProviderAlreadyDisabled => {
            (Code::FailedPrecondition, "INVALID_LIFECYCLE_STATE")
        }
        E::AccountConnectionDeclined => (Code::FailedPrecondition, "ACCOUNT_CONNECTION_DECLINED"),
        E::AccountConnectionExpired => (Code::FailedPrecondition, "ACCOUNT_CONNECTION_EXPIRED"),
        E::AccountAuthorizationChanged => (Code::Aborted, "ACCOUNT_CHANGED"),
        // A fault inside Coral, which no change to the request corrects.
        E::Internal(_) => (Code::Internal, "INTERNAL"),
        // Retrying can succeed: an upstream, worker, or storage dependency failed.
        // Name every variant so a new domain error needs an explicit wire decision.
        E::SetupPreparationUnavailable
        | E::DeviceLeaseLost
        | E::CredentialRefreshFailed
        | E::OAuthTokenExchange(_)
        | E::Credentials(_)
        | E::ProviderAccountSettingVersionOverflow
        | E::OperationalPublication(_)
        | E::CorruptData(_)
        | E::Catalog(_)
        | E::Database(_)
        | E::EventFields(_) => (Code::Unavailable, "UNAVAILABLE"),
    };
    safe_status(code, reason)
}

fn setup_name(owner: &WorkspaceId, id: &ProviderSetupId) -> String {
    format!("{}/providerSetups/{id}", parent(owner))
}

/// Every method kind has a wire value; a new kind fails to compile until it has one.
pub(super) const fn wire_method(kind: AuthenticationKind) -> wire::CredentialMethod {
    match kind {
        AuthenticationKind::None => wire::CredentialMethod::None,
        AuthenticationKind::Bearer => wire::CredentialMethod::Bearer,
        AuthenticationKind::HeaderCredentials => wire::CredentialMethod::HeaderCredentials,
        AuthenticationKind::BasicAuth => wire::CredentialMethod::BasicAuth,
        AuthenticationKind::QueryCredentials => wire::CredentialMethod::QueryCredentials,
        AuthenticationKind::OAuthDeviceCode => wire::CredentialMethod::OauthDeviceCode,
        AuthenticationKind::OAuthAuthorizationCode => {
            wire::CredentialMethod::OauthAuthorizationCode
        }
    }
}

pub(super) fn credential_fields(
    fields: std::collections::BTreeMap<String, coral_catalog::CredentialField>,
) -> std::collections::HashMap<String, wire::CredentialField> {
    fields
        .into_iter()
        .map(|(name, field)| (name, configuration::credential_field(field)))
        .collect()
}

impl GrpcServices {
    pub(super) async fn provider_access(
        &self,
        actor: &AuthenticatedUser,
        workspace: &coral_workspace::WorkspaceId,
        id: &ProviderId,
    ) -> Result<domain::access::ProviderAccess, Status> {
        self.providers
            .inspect_provider(actor, workspace, id)
            .await
            .map(|provider| provider.access().clone())
            .map_err(error)
    }

    pub(super) fn accounts(&self) -> Result<&domain::account::AccountModule, Status> {
        self.accounts.as_ref().ok_or_else(status::unavailable)
    }

    /// Resolves one Provider through the scope's visibility; concealed ones are absent.
    pub(super) async fn visible_provider(
        &self,
        user: &AuthenticatedUser,
        owner: &WorkspaceId,
        id: &domain::ProviderId,
    ) -> Result<domain::Provider, Status> {
        self.providers
            .inspect_provider(user, owner, id)
            .await
            .map_err(error)
    }

    async fn setup_view(
        &self,
        user: &AuthenticatedUser,
        inspected: domain::ProviderSetupInspection,
    ) -> Result<Response<wire::ProviderSetup>, Status> {
        let allowed_credential_routes = inspected
            .configuration
            .allowed_routes()
            .into_iter()
            .map(credential_route)
            .collect();
        let readiness = match &self.accounts {
            Some(accounts) => Some(
                accounts
                    .setup_connect_readiness(user, &inspected)
                    .await
                    .map_err(error)?,
            ),
            None => None,
        };
        let setup = inspected.setup;
        let authentication = inspected.authentication;
        let method = wire_method(authentication.contract.authentication().kind());
        let prompts = credential_fields(inspected.credential_fields);
        let (state, publication) = match setup.state() {
            domain::ProviderSetupState::AwaitingConfiguration => (
                wire::ProviderSetupState::AwaitingConfiguration,
                String::new(),
            ),
            domain::ProviderSetupState::AwaitingAuthorization => (
                wire::ProviderSetupState::AwaitingAuthorization,
                String::new(),
            ),
            domain::ProviderSetupState::AwaitingDiscovery => {
                (wire::ProviderSetupState::AwaitingDiscovery, String::new())
            }
            domain::ProviderSetupState::Ready => (wire::ProviderSetupState::Ready, String::new()),
            domain::ProviderSetupState::Expired => {
                (wire::ProviderSetupState::Expired, String::new())
            }
            domain::ProviderSetupState::Canceled => {
                (wire::ProviderSetupState::Canceled, String::new())
            }
            domain::ProviderSetupState::Consumed(publication) => (
                wire::ProviderSetupState::Consumed,
                format!(
                    "{}/providerPublications/{publication}",
                    parent(setup.owner())
                ),
            ),
        };
        let authorization = authentication.authorization.map(authorization_view);
        let mut review = configuration::review(inspected.configuration);
        review.automatic_client_available = match &self.accounts {
            Some(accounts) => accounts
                .setup_automatic_client_available(user, setup.owner(), setup.id())
                .await
                .map_err(error)?,
            None => false,
        };
        Ok(Response::new(wire::ProviderSetup {
            client_secret_configured: authentication.client_secret_configured,
            name: setup_name(setup.owner(), setup.id()),
            input_kind: match setup.input_kind() {
                domain::ProviderSetupInputKind::OpenApi => wire::ProviderSetupInputKind::Openapi,
                domain::ProviderSetupInputKind::Mcp => wire::ProviderSetupInputKind::Mcp,
            }
            .into(),
            state: state.into(),
            credential_method: method.into(),
            credential_fields: prompts,
            authorized: authentication.authorized,
            provisional_grant_id: authentication
                .provisional_grant_id
                .map_or_default(|id| id.to_string()),
            automatic_refresh: authentication.automatic_refresh,
            holds_secret_references: authentication.holds_secret_references,
            granted_scope: authentication.granted_scope,
            credential_expire_time: authentication.expires_at.map(timestamp),
            publication,
            create_time: Some(timestamp(setup.created_at())),
            input_url: setup.input_url().unwrap_or_default().to_owned(),
            authorization,
            discovery_failure: authentication.discovery_failure.map(|code| {
                wire::ProviderDiagnostic {
                    code,
                    message: "authenticated discovery did not complete".into(),
                }
            }),
            expire_time: Some(timestamp(setup.expires_at())),
            configuration: Some(review),
            request: setup.request().map(|request| wire::ProviderSetupRequest {
                namespace: request.namespace.as_str().to_owned(),
                credential_route: Some(credential_route(request.route)),
            }),
            allowed_credential_routes,
            // Without credential storage, nobody can connect an account.
            connect_available: readiness.is_some_and(|readiness| readiness.now),
            connect_later_available: readiness.is_some_and(|readiness| readiness.later),
            publication_result: inspected.publication.as_ref().map(publication_view),
        }))
    }

    /// The Setup as `user` sees it at `now`, which settles its expiry.
    async fn setup_response(
        &self,
        user: &AuthenticatedUser,
        owner: &WorkspaceId,
        id: &ProviderSetupId,
        now: UnixNanos,
    ) -> Result<Response<wire::ProviderSetup>, Status> {
        let inspected = self
            .providers
            .inspect_setup(user, owner, id, now)
            .await
            .map_err(error)?;
        self.setup_view(user, inspected).await
    }
}

#[tonic::async_trait]
impl wire::provider_setup_service_server::ProviderSetupService for GrpcServices {
    #[tracing::instrument(skip_all, name = "coral.private.confirm_provider_setup_configuration")]
    async fn confirm_provider_setup_configuration(
        &self,
        request: Request<wire::ConfirmProviderSetupConfigurationRequest>,
    ) -> Result<Response<wire::ProviderSetup>, Status> {
        let context = change(self.management_user(&request).await?);
        let req = request.into_inner();
        let (owner, id) = resource(&req.name, "providerSetups")?;
        let id = ProviderSetupId::parse(id).map_err(error)?;
        let mut configuration = req.configuration.ok_or_else(invalid)?;
        let application = match configuration.authentication.as_mut() {
            Some(wire::provider_configuration::Authentication::OauthDeviceCode(settings)) => {
                settings
                    .application
                    .take()
                    .map(|application| {
                        configuration::application_input(
                            Some(application),
                            req.redirect_uri.clone(),
                        )
                    })
                    .transpose()?
            }
            Some(wire::provider_configuration::Authentication::OauthAuthorizationCode(
                settings,
            )) => settings
                .application
                .take()
                .map(|application| {
                    configuration::application_input(Some(application), req.redirect_uri)
                })
                .transpose()?,
            _ => None,
        };
        let input = configuration::input(configuration)?;
        let review = if application.is_some() {
            self.accounts()?
                .confirm_setup_configuration(
                    &context,
                    &owner,
                    &id,
                    req.expected_revision,
                    input,
                    application,
                )
                .await
        } else {
            self.providers
                .confirm_setup_configuration(&context, &owner, &id, req.expected_revision, input)
                .await
        }
        .map_err(error)?;
        // Confirmation may have waited on the provider.
        let now = self.now_after_outside_work();
        let mut response = self
            .setup_response(context.actor(), &owner, &id, now)
            .await?;
        // Keep the state/authentication/configuration snapshot coherent if another
        // edit wins after confirmation. Only field diagnostics belong to this action.
        if let Some(current) = response.get_mut().configuration.as_mut() {
            current.errors = configuration::review(review).errors;
        }
        Ok(response)
    }
    #[tracing::instrument(skip_all, name = "coral.private.create_provider_setup")]
    async fn create_provider_setup(
        &self,
        request: Request<wire::CreateProviderSetupRequest>,
    ) -> Result<Response<wire::ProviderSetup>, Status> {
        let context = change(self.management_user(&request).await?);
        let req = request.into_inner();
        let owner = scope(&req.parent)?;
        let input = req.input.ok_or_else(invalid)?;
        if !req.discovery_credential.is_empty() {
            return Err(invalid());
        }
        let update_target = if req.provider.is_empty() {
            None
        } else {
            let (target_owner, target) = resource(&req.provider, "providers")?;
            if target_owner != owner {
                return Err(invalid());
            }
            Some(domain::ProviderId::parse(target).map_err(error)?)
        };
        if !req.request_headers.is_empty() && !matches!(input, Input::McpUrl(_)) {
            return Err(invalid());
        }
        let source = match input {
            Input::OpenapiDocument(bytes) => domain::ProviderSetupSource::OpenApiDocument(
                domain::OpenApiDocument::from_bytes(bytes)
                    .map_err(domain::Error::from)
                    .map_err(error)?,
            ),
            Input::McpSnapshot(text) => domain::ProviderSetupSource::McpSnapshot(
                domain::McpDiscoverySnapshot::parse(&text)
                    .map_err(domain::Error::from)
                    .map_err(error)?,
            ),
            Input::OpenapiUrl(url) => domain::ProviderSetupSource::OpenApiUrl(url),
            Input::McpUrl(url) => domain::ProviderSetupSource::McpUrl {
                url,
                request_headers: req.request_headers.into_iter().collect(),
            },
            Input::Current(()) => domain::ProviderSetupSource::Current,
        };
        let setup = self
            .providers
            .prepare_setup(&context, &owner, source, update_target.as_ref())
            .await
            .map_err(error)?;
        // Preparation may have waited on the provider for its document.
        let now = self.now_after_outside_work();
        self.setup_response(context.actor(), &owner, setup.id(), now)
            .await
    }

    #[tracing::instrument(skip_all, name = "coral.private.start_provider_setup_authorization")]
    async fn start_provider_setup_authorization(
        &self,
        request: Request<wire::StartProviderSetupAuthorizationRequest>,
    ) -> Result<Response<wire::ProviderSetup>, Status> {
        let context = change(self.management_user(&request).await?);
        let req = request.into_inner();
        let (owner, id) = resource(&req.name, "providerSetups")?;
        let id = ProviderSetupId::parse(id).map_err(error)?;
        let client = configuration::application_input(req.application, req.redirect_uri)?;
        let client = if req.replacement_grant.is_empty() {
            client
        } else {
            client.replacing_grant(
                domain::account::ProviderAccountId::parse(&req.replacement_grant).map_err(error)?,
            )
        };
        let client = match setup_publication(req.publish)? {
            Some(publish) => client.publishing(publish),
            None => client,
        };
        self.accounts()?
            .start_setup_authorization(&context, &owner, &id, req.configuration_revision, client)
            .await
            .map_err(error)?;
        // Starting it may have waited on the provider's authorization server.
        let now = self.now_after_outside_work();
        self.setup_response(context.actor(), &owner, &id, now).await
    }

    #[tracing::instrument(skip_all, name = "coral.private.retry_provider_setup_discovery")]
    async fn retry_provider_setup_discovery(
        &self,
        request: Request<wire::RetryProviderSetupDiscoveryRequest>,
    ) -> Result<Response<wire::ProviderSetup>, Status> {
        let context = change(self.management_user(&request).await?);
        let (owner, id) = resource(&request.get_ref().name, "providerSetups")?;
        let id = ProviderSetupId::parse(id).map_err(error)?;
        if request.get_ref().use_existing_account {
            self.accounts()?
                .discover_setup_with_account(
                    &context,
                    &owner,
                    &id,
                    request.get_ref().configuration_revision,
                )
                .await
                .map_err(error)?;
        } else {
            self.accounts()?
                .retry_setup_discovery(&context, &owner, &id)
                .await
                .map_err(error)?;
        }
        // Discovery waited on the provider.
        let now = self.now_after_outside_work();
        self.setup_response(context.actor(), &owner, &id, now).await
    }

    #[tracing::instrument(skip_all, name = "coral.private.cancel_provider_setup")]
    async fn cancel_provider_setup(
        &self,
        request: Request<wire::CancelProviderSetupRequest>,
    ) -> Result<Response<wire::ProviderSetup>, Status> {
        let context = change(self.management_user(&request).await?);
        let (owner, id) = resource(&request.get_ref().name, "providerSetups")?;
        let id = ProviderSetupId::parse(id).map_err(error)?;
        self.accounts()?
            .cancel_setup(&context, &owner, &id)
            .await
            .map_err(error)?;
        self.setup_response(context.actor(), &owner, &id, context.occurred_at())
            .await
    }

    #[tracing::instrument(skip_all, name = "coral.private.get_provider_setup")]
    async fn get_provider_setup(
        &self,
        request: Request<wire::GetProviderSetupRequest>,
    ) -> Result<Response<wire::ProviderSetup>, Status> {
        let user = self.management_user(&request).await?;
        let (owner, id) = resource(&request.get_ref().name, "providerSetups")?;
        let id = ProviderSetupId::parse(id).map_err(error)?;
        self.setup_response(&user, &owner, &id, user.now()).await
    }

    #[tracing::instrument(skip_all, name = "coral.private.authorize_provider_setup")]
    async fn authorize_provider_setup(
        &self,
        request: Request<wire::AuthorizeProviderSetupRequest>,
    ) -> Result<Response<wire::ProviderSetup>, Status> {
        let context = change(self.management_user(&request).await?);
        let req = request.into_inner();
        let (owner, id) = resource(&req.name, "providerSetups")?;
        let id = ProviderSetupId::parse(id).map_err(error)?;
        let publish = setup_publication(req.publish)?;
        let authentication = self
            .accounts()?
            .authorize_setup_fields(
                &context,
                &owner,
                &id,
                req.configuration_revision,
                super::accounts::credential_fields(req.credential_values, req.secret_references)?,
                publish,
            )
            .await
            .map_err(error)?;
        // Authorization may have waited on a Secret Store or the provider.
        let now = self.now_after_outside_work();
        let mut inspected = self
            .providers
            .inspect_setup(context.actor(), &owner, &id, now)
            .await
            .map_err(error)?;
        // Grant selection must use this mutation's receipt, never another command's
        // newer grant. Publication will reject this receipt if it has become stale.
        inspected.authentication = authentication;
        self.setup_view(context.actor(), inspected).await
    }
}

#[tonic::async_trait]
impl wire::provider_service_server::ProviderService for GrpcServices {
    #[tracing::instrument(skip_all, name = "coral.private.get_provider_oauth_client")]
    async fn get_provider_o_auth_client(
        &self,
        request: Request<wire::GetProviderOAuthClientRequest>,
    ) -> Result<Response<wire::ProviderOAuthClient>, Status> {
        let context = change(self.management_user(&request).await?);
        let (owner, id) = resource(&request.get_ref().name, "providers")?;
        let id = domain::ProviderId::parse(id).map_err(error)?;
        let status = self
            .accounts()?
            .oauth_client_status(&context, &owner, &id)
            .await
            .map_err(error)?;
        Ok(Response::new(wire::ProviderOAuthClient {
            application: status.policy.as_ref().map(configuration::application_view),
            secret_configured: status.secret_configured,
            failure_code: status.failure_code.unwrap_or_default(),
        }))
    }

    #[tracing::instrument(skip_all, name = "coral.private.rotate_provider_oauth_client_secret")]
    async fn rotate_provider_o_auth_client_secret(
        &self,
        request: Request<wire::RotateProviderOAuthClientSecretRequest>,
    ) -> Result<Response<()>, Status> {
        let context = change(self.management_user(&request).await?);
        let request = request.into_inner();
        let (owner, id) = resource(&request.name, "providers")?;
        let id = domain::ProviderId::parse(id).map_err(error)?;
        let secret =
            coral_credentials::Secret::new(request.client_secret).map_err(|_error| invalid())?;
        self.accounts()?
            .rotate_oauth_client_secret(&context, &owner, &id, &request.client_id, secret)
            .await
            .map_err(error)?;
        Ok(Response::new(()))
    }

    #[tracing::instrument(skip_all, name = "coral.private.publish_provider")]
    async fn publish_provider(
        &self,
        request: Request<wire::PublishProviderRequest>,
    ) -> Result<Response<wire::ProviderPublication>, Status> {
        let context = change(self.management_user(&request).await?);
        let req = request.into_inner();
        let owner = scope(&req.parent)?;
        let (setup_owner, setup_id) = resource(&req.setup, "providerSetups")?;
        if setup_owner != owner {
            return Err(invalid());
        }
        let setup_id = ProviderSetupId::parse(setup_id).map_err(error)?;
        let request_id = ManagementRequestId::parse(&req.request_id).map_err(error)?;
        if !req.provider.is_empty() {
            let (target_owner, id) = resource(&req.provider, "providers")?;
            if target_owner != owner {
                return Err(invalid());
            }
            if !req.namespace.is_empty() {
                return Err(invalid());
            }
            let if_match = IfMatch::parse(&req.etag).map_err(super::workspaces::error)?;
            let publication_request = domain::ProviderRegenerationRequest::new(
                request_id,
                owner,
                domain::ProviderId::parse(id).map_err(error)?,
                setup_id,
                req.configuration_revision,
            );
            let publication_request = if req.account_grant.is_empty() {
                publication_request
            } else {
                publication_request.with_account_grant(
                    domain::account::ProviderAccountId::parse(&req.account_grant).map_err(error)?,
                )
            };
            let publication_request = if req.credential_route.is_some() {
                publication_request.with_account_setting(route(req.credential_route)?)
            } else {
                publication_request
            };
            let publication_request = if req.allow_incompatible_configuration {
                publication_request.with_incompatible_configuration_confirmation()
            } else {
                publication_request
            };
            let publication = self
                .provider_workflow
                .regenerate_provider(&context, &if_match, publication_request)
                .await
                .map_err(error)?;
            return Ok(Response::new(wire::ProviderPublication {
                name: format!("{}/providerPublications/{}", req.parent, publication.id()),
                outcome: outcome(publication.outcome()).into(),
                diagnostic: publication.diagnostic().map(diagnostic),
                provider: req.provider,
            }));
        }
        if !req.etag.is_empty() {
            return Err(invalid());
        }
        let publication_request = domain::WorkspaceProviderPublicationRequest::new(
            request_id,
            owner,
            setup_id,
            ProviderNamespace::parse(&req.namespace).map_err(error)?,
            route(req.credential_route)?,
        );
        let publication_request = if req.account_grant.is_empty() {
            publication_request
        } else {
            publication_request.with_account_grant(
                domain::account::ProviderAccountId::parse(&req.account_grant).map_err(error)?,
            )
        };
        let publication = self
            .provider_workflow
            .publish_workspace_provider(&context, publication_request)
            .await
            .map_err(error)?;
        Ok(Response::new(publication_view(&publication)))
    }

    #[tracing::instrument(skip_all, name = "coral.private.list_providers")]
    async fn list_providers(
        &self,
        request: Request<wire::ListProvidersRequest>,
    ) -> Result<Response<wire::ListProvidersResponse>, Status> {
        let user = self.management_user(&request).await?;
        let req = request.into_inner();
        let workspace = scope(&req.parent)?;
        let inspections = self
            .provider_readiness
            .inspect_provider_readiness(&user, &workspace)
            .await
            .map_err(search_error)?;
        let search_index = self
            .provider_readiness
            .inspect_search_index_states(&user, &workspace, None)
            .await
            .map_err(search_error)?;
        let (inspections, next_page_token) = page(
            inspections,
            req.page_size,
            &req.page_token,
            &format!("{}:{}:providers", user.user_id(), req.parent),
            |inspection| inspection.provider.id().to_string(),
        )?;
        Ok(Response::new(wire::ListProvidersResponse {
            providers: inspections
                .iter()
                .map(|inspection| {
                    provider_view(
                        &inspection.provider,
                        &inspection.blockers,
                        search_index.get(inspection.provider.id()).copied(),
                    )
                })
                .collect(),
            next_page_token,
        }))
    }

    #[tracing::instrument(skip_all, name = "coral.private.get_provider")]
    async fn get_provider(
        &self,
        request: Request<wire::GetProviderRequest>,
    ) -> Result<Response<wire::Provider>, Status> {
        let user = self.management_user(&request).await?;
        let req = request.into_inner();
        let (owner, id) = resource(&req.name, "providers")?;
        let id = domain::ProviderId::parse(id).map_err(error)?;
        self.provider_projection(&user, &owner, &id)
            .await
            .map(Response::new)
    }

    #[tracing::instrument(skip_all, name = "coral.private.get_provider_source")]
    async fn get_provider_source(
        &self,
        request: Request<wire::GetProviderSourceRequest>,
    ) -> Result<Response<wire::ProviderSource>, Status> {
        let user = self.management_user(&request).await?;
        let (owner, id) = resource(&request.get_ref().name, "providers")?;
        let id = domain::ProviderId::parse(id).map_err(error)?;
        let source = self
            .providers
            .inspect_provider_source(&user, &owner, &id)
            .await
            .map_err(error)?;
        Ok(Response::new(wire::ProviderSource {
            url: source.url.unwrap_or_default(),
            kind: match source.kind {
                domain::ProviderSetupInputKind::OpenApi => wire::ProviderSetupInputKind::Openapi,
                domain::ProviderSetupInputKind::Mcp => wire::ProviderSetupInputKind::Mcp,
            }
            .into(),
        }))
    }

    async fn update_provider(
        &self,
        request: Request<wire::UpdateProviderRequest>,
    ) -> Result<Response<wire::Provider>, Status> {
        let context = change(self.management_user(&request).await?);
        let if_match = IfMatch::parse(&request.get_ref().etag).map_err(super::workspaces::error)?;
        let req = request.into_inner();
        let (workspace, id) = resource(&req.name, "providers")?;
        let provider = self
            .provider_workflow
            .rename_provider(
                &context,
                &workspace,
                &domain::ProviderId::parse(id).map_err(error)?,
                &if_match,
                domain::ProviderDisplayName::parse(&req.display_name).map_err(error)?,
            )
            .await
            .map_err(error)?;
        self.provider_projection(context.actor(), &workspace, provider.id())
            .await
            .map(Response::new)
    }

    #[tracing::instrument(skip_all, name = "coral.private.get_provider_icon")]
    async fn get_provider_icon(
        &self,
        request: Request<wire::GetProviderIconRequest>,
    ) -> Result<Response<wire::ProviderIcon>, Status> {
        let user = self.management_user(&request).await?;
        let (workspace, id) = resource(&request.get_ref().name, "providers")?;
        let icon = self
            .providers
            .inspect_provider_icon(
                &user,
                &workspace,
                &domain::ProviderId::parse(id).map_err(error)?,
            )
            .await
            .map_err(error)?
            .ok_or_else(|| safe_status(tonic::Code::NotFound, "NOT_FOUND"))?;
        Ok(Response::new(wire::ProviderIcon {
            media_type: icon.media_type().as_str().into(),
            digest: icon.digest().into(),
            content: icon.into_content(),
        }))
    }

    #[tracing::instrument(skip_all, name = "coral.private.set_provider_icon")]
    async fn set_provider_icon(
        &self,
        request: Request<wire::SetProviderIconRequest>,
    ) -> Result<Response<wire::Provider>, Status> {
        let context = change(self.management_user(&request).await?);
        let if_match = IfMatch::parse(&request.get_ref().etag).map_err(super::workspaces::error)?;
        let req = request.into_inner();
        let (workspace, id) = resource(&req.name, "providers")?;
        let id = domain::ProviderId::parse(id).map_err(error)?;
        let icon = domain::ProviderIcon::parse(req.content).map_err(error)?;
        let provider = self
            .providers
            .set_provider_icon(&context, &workspace, &id, &if_match, Some(icon))
            .await
            .map_err(error)?;
        self.provider_projection(context.actor(), &workspace, provider.id())
            .await
            .map(Response::new)
    }

    #[tracing::instrument(skip_all, name = "coral.private.delete_provider_icon")]
    async fn delete_provider_icon(
        &self,
        request: Request<wire::DeleteProviderIconRequest>,
    ) -> Result<Response<wire::Provider>, Status> {
        let context = change(self.management_user(&request).await?);
        let if_match = IfMatch::parse(&request.get_ref().etag).map_err(super::workspaces::error)?;
        let (workspace, id) = resource(&request.get_ref().name, "providers")?;
        let id = domain::ProviderId::parse(id).map_err(error)?;
        let provider = self
            .providers
            .set_provider_icon(&context, &workspace, &id, &if_match, None)
            .await
            .map_err(error)?;
        self.provider_projection(context.actor(), &workspace, provider.id())
            .await
            .map(Response::new)
    }

    #[tracing::instrument(skip_all, name = "coral.private.disable_provider")]
    async fn disable_provider(
        &self,
        request: Request<wire::DisableProviderRequest>,
    ) -> Result<Response<wire::Provider>, Status> {
        let context = change(self.management_user(&request).await?);
        let if_match = IfMatch::parse(&request.get_ref().etag).map_err(super::workspaces::error)?;
        let (owner, id) = resource(&request.get_ref().name, "providers")?;
        let provider = self
            .providers
            .disable_provider(
                &context,
                &owner,
                &domain::ProviderId::parse(id).map_err(error)?,
                &if_match,
            )
            .await
            .map_err(error)?;
        self.provider_projection(context.actor(), provider.workspace_id(), provider.id())
            .await
            .map(Response::new)
    }

    #[tracing::instrument(skip_all, name = "coral.private.restore_provider")]
    async fn restore_provider(
        &self,
        request: Request<wire::RestoreProviderRequest>,
    ) -> Result<Response<wire::Provider>, Status> {
        let context = change(self.management_user(&request).await?);
        let if_match = IfMatch::parse(&request.get_ref().etag).map_err(super::workspaces::error)?;
        let (owner, id) = resource(&request.get_ref().name, "providers")?;
        let provider = self
            .providers
            .restore_provider(
                &context,
                &owner,
                &domain::ProviderId::parse(id).map_err(error)?,
                &if_match,
            )
            .await
            .map_err(error)?;
        self.provider_projection(context.actor(), provider.workspace_id(), provider.id())
            .await
            .map(Response::new)
    }

    #[tracing::instrument(skip_all, name = "coral.private.delete_provider")]
    async fn delete_provider(
        &self,
        request: Request<wire::DeleteProviderRequest>,
    ) -> Result<Response<()>, Status> {
        let context = change(self.management_user(&request).await?);
        let if_match = IfMatch::parse(&request.get_ref().etag).map_err(super::workspaces::error)?;
        let (owner, id) = resource(&request.get_ref().name, "providers")?;
        self.provider_workflow
            .delete_provider(
                &context,
                &owner,
                &domain::ProviderId::parse(id).map_err(error)?,
                &if_match,
            )
            .await
            .map_err(error)?;
        Ok(Response::new(()))
    }

    #[tracing::instrument(skip_all, name = "coral.private.list_tools")]
    async fn list_tools(
        &self,
        request: Request<wire::ListToolsRequest>,
    ) -> Result<Response<wire::ListToolsResponse>, Status> {
        let user = self.management_user(&request).await?;
        let req = request.into_inner();
        let (owner, id) = resource(&req.parent, "providers")?;
        let id = domain::ProviderId::parse(id).map_err(error)?;
        self.visible_provider(&user, &owner, &id).await?;
        let scope = format!("{}:{}:tools", user.user_id(), req.parent);
        let (page_size, after) = page_start(req.page_size, &req.page_token, &scope)?;
        let after = if after.is_empty() {
            None
        } else {
            Some(coral_catalog::ToolKey::parse(&after).map_err(|_error| invalid())?)
        };
        let tools = self
            .providers
            .inspect_catalog_page(&user, &owner, &id, after.as_ref(), page_size)
            .await
            .map_err(error)?;
        let (tools, next_page_token) =
            page(tools, req.page_size, &req.page_token, &scope, |tool| {
                tool.key.as_str().to_owned()
            })?;
        Ok(Response::new(wire::ListToolsResponse {
            tools: tools
                .iter()
                .map(|tool| tool_view(&req.parent, tool))
                .collect(),
            next_page_token,
        }))
    }

    #[tracing::instrument(skip_all, name = "coral.private.get_tool")]
    async fn get_tool(
        &self,
        request: Request<wire::GetToolRequest>,
    ) -> Result<Response<wire::ProviderTool>, Status> {
        let user = self.management_user(&request).await?;
        let req = request.into_inner();
        let (owner, id) = resource(&req.parent, "providers")?;
        let id = domain::ProviderId::parse(id).map_err(error)?;
        let tool = self
            .providers
            .inspect_tool_summary(&user, &owner, &id, &req.relative_path)
            .await
            .map_err(error)?;
        Ok(Response::new(tool_view(&req.parent, &tool)))
    }
}

impl GrpcServices {
    async fn provider_projection(
        &self,
        actor: &AuthenticatedUser,
        workspace: &WorkspaceId,
        id: &ProviderId,
    ) -> Result<wire::Provider, Status> {
        let inspection = self
            .provider_readiness
            .inspect_provider_readiness_for(actor, workspace, id)
            .await
            .map_err(search_error)?;
        let search_index = self
            .provider_readiness
            .inspect_search_index_states(actor, workspace, Some(id))
            .await
            .map_err(search_error)?;
        Ok(provider_view(
            &inspection.provider,
            &inspection.blockers,
            search_index.get(id).copied(),
        ))
    }
}

pub(super) fn search_error(failure: coral_search::Error) -> Status {
    match failure {
        coral_search::Error::Workspace(inner) => super::workspaces::error(inner),
        coral_search::Error::Provider(inner) => error(inner),
        coral_search::Error::Policy(inner) => super::policies::error(inner),
        coral_search::Error::Tools(inner) => super::authored_tools::error(inner),
        coral_search::Error::InvalidInput(_)
        | coral_search::Error::UnknownProviderCallRoot { .. }
        | coral_search::Error::TypesLimit
        | coral_search::Error::UndeclaredTypes { .. } => {
            safe_status(tonic::Code::InvalidArgument, "INVALID_ARGUMENT")
        }
        coral_search::Error::PermissionDenied(_) => {
            safe_status(tonic::Code::PermissionDenied, "PERMISSION_DENIED")
        }
        coral_search::Error::AuthoringDescriptionNotFound => {
            safe_status(tonic::Code::NotFound, "NOT_FOUND")
        }
        // Retrying can succeed. Name every variant so a new one needs a wire decision.
        coral_search::Error::ServiceUnavailable | coral_search::Error::Database(_) => {
            safe_status(tonic::Code::Unavailable, "UNAVAILABLE")
        }
    }
}

#[cfg(test)]
mod tests {
    use coral_provider::Error as E;
    use tonic::Code;

    /// Reef turns these reasons into form messages (`apps/reef/app/lib/providers.server.ts`)
    /// and these codes into HTTP statuses. A changed pair silently changes what people see.
    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "one table lists every code Reef explains"
    )]
    fn provider_errors_keep_the_codes_and_reasons_reef_explains() {
        let cases = [
            (E::EtagMismatch, Code::Aborted, "ETAG_MISMATCH"),
            (
                E::ProviderChangedDuringPublication,
                Code::Aborted,
                "PROVIDER_CHANGED",
            ),
            (
                E::ProviderCallRootConflict,
                Code::AlreadyExists,
                "NAMESPACE_IN_USE",
            ),
            (
                E::BuiltinProviderManaged,
                Code::FailedPrecondition,
                "BUILTIN_PROVIDER_MANAGED",
            ),
            (
                E::AccountRequired,
                Code::FailedPrecondition,
                "ACCOUNT_REQUIRED",
            ),
            (
                E::AccountInput,
                Code::InvalidArgument,
                "INVALID_PROVIDER_INPUT",
            ),
            // Stored data that does not decode and a fault inside Coral are
            // not the caller's input.
            (
                E::CorruptData("stored token does not decode".into()),
                Code::Unavailable,
                "UNAVAILABLE",
            ),
            (
                E::Internal(coral_provider::InternalFault::Random),
                Code::Internal,
                "INTERNAL",
            ),
            (E::DeviceLeaseLost, Code::Unavailable, "UNAVAILABLE"),
            (
                E::Workspace(coral_workspace::Error::WorkspaceArchived),
                Code::FailedPrecondition,
                "WORKSPACE_ARCHIVED",
            ),
            (
                E::ProviderAlreadyActive,
                Code::FailedPrecondition,
                "INVALID_LIFECYCLE_STATE",
            ),
            (
                E::ProviderAlreadyDisabled,
                Code::FailedPrecondition,
                "INVALID_LIFECYCLE_STATE",
            ),
            (
                E::RequestIdConflict,
                Code::AlreadyExists,
                "REQUEST_ID_CONFLICT",
            ),
            (
                E::ProviderSetupConsumed,
                Code::FailedPrecondition,
                "SETUP_CONSUMED",
            ),
            (
                E::ConsentDestinationRejected,
                Code::FailedPrecondition,
                "CONSENT_DESTINATION_REJECTED",
            ),
            (
                E::ProviderSetupNotReady,
                Code::FailedPrecondition,
                "SETUP_NOT_READY",
            ),
            (
                E::ProviderSetupNotApplicable,
                Code::FailedPrecondition,
                "SETUP_NOT_APPLICABLE",
            ),
            (
                E::InputUnavailable,
                Code::FailedPrecondition,
                "INPUT_UNAVAILABLE",
            ),
            (
                E::Catalog(coral_catalog::Error::OpenApiDocumentTooLarge),
                Code::InvalidArgument,
                "OPENAPI_DOCUMENT_TOO_LARGE",
            ),
            (
                E::Catalog(coral_catalog::Error::OpenApiDocumentNotText),
                Code::InvalidArgument,
                "OPENAPI_DOCUMENT_NOT_TEXT",
            ),
            (
                E::ClientBootstrapUnavailable,
                Code::FailedPrecondition,
                "CLIENT_BOOTSTRAP_UNAVAILABLE",
            ),
            (
                E::ClientMetadataNotPublic,
                Code::FailedPrecondition,
                "CLIENT_METADATA_NOT_PUBLIC",
            ),
            (
                E::ClientMetadataUnresolved,
                Code::FailedPrecondition,
                "CLIENT_METADATA_UNRESOLVED",
            ),
            (
                E::InvalidInput("private detail".into()),
                Code::InvalidArgument,
                "INVALID_PROVIDER_INPUT",
            ),
            (
                E::AuthorizationDiscovery(
                    coral_provider::account::AuthorizationDiscoveryFailure::ChallengeUnsupported,
                ),
                Code::FailedPrecondition,
                "AUTHORIZATION_DISCOVERY_CHALLENGE_UNSUPPORTED",
            ),
            (E::ProviderNotFound, Code::NotFound, "NOT_FOUND"),
            (
                E::Workspace(coral_workspace::Error::PermissionDenied(
                    coral_workspace::Denial::WorkspaceOwnerRequired,
                )),
                Code::PermissionDenied,
                "PERMISSION_DENIED",
            ),
        ];
        for (failure, code, reason) in cases {
            let label = format!("{failure:?}");
            let status = super::error(failure);
            assert_eq!((status.code(), status.message()), (code, reason), "{label}");
        }
    }

    /// A declined, expired, or changed connection needs a new request, not a retry.
    #[test]
    fn account_connection_states_are_not_retryable() {
        let cases = [
            (
                E::AccountConnectionDeclined,
                Code::FailedPrecondition,
                "ACCOUNT_CONNECTION_DECLINED",
            ),
            (
                E::AccountConnectionExpired,
                Code::FailedPrecondition,
                "ACCOUNT_CONNECTION_EXPIRED",
            ),
            (
                E::AccountAuthorizationChanged,
                Code::Aborted,
                "ACCOUNT_CHANGED",
            ),
            (E::CredentialRouteChanged, Code::Aborted, "PROVIDER_CHANGED"),
        ];
        for (failure, code, reason) in cases {
            let label = format!("{failure:?}");
            let status = super::error(failure);
            assert_eq!((status.code(), status.message()), (code, reason), "{label}");
        }
    }

    /// A resource name is exactly `workspaces/{canonical id}/{collection}/{id}`.
    /// Both name parsers must refuse anything else before a domain lookup.
    #[test]
    fn resource_names_parse_only_the_exact_canonical_form() {
        let workspace = "a0000000-0000-4000-8000-00000000000b";
        let exact = format!("workspaces/{workspace}/providers/p1");
        for parse in [super::resource, super::super::resource] {
            let (owner, id) = parse(&exact, "providers").unwrap();
            assert_eq!((owner.to_string().as_str(), id), (workspace, "p1"));
        }
        for name in [
            format!("{exact}/"),
            format!("workspaces/{workspace}/providers/"),
            format!("{exact}/tools/o1"),
            format!("workspaces/{workspace}/agents/a1/providers/p1"),
            format!("workspaces/{workspace}//providers/p1"),
            format!("workspaces/{}/providers/p1", workspace.to_uppercase()),
            format!("workspaces/{{{workspace}}}/providers/p1"),
            format!("workspaces/{workspace}/providerSetups/p1"),
            "providers/p1".into(),
        ] {
            for parse in [super::resource, super::super::resource] {
                let status = parse(&name, "providers").unwrap_err();
                assert_eq!(status.code(), Code::InvalidArgument, "{name}");
            }
        }
    }

    #[test]
    fn workspace_names_parse_only_the_exact_canonical_form() {
        let workspace = "a0000000-0000-4000-8000-00000000000b";
        assert_eq!(
            super::scope(&format!("workspaces/{workspace}"))
                .unwrap()
                .to_string(),
            workspace
        );
        for name in [
            format!("workspaces/{workspace}/"),
            "workspaces/".into(),
            format!("workspaces/{}", workspace.to_uppercase()),
            format!("workspaces/{}", workspace.replace('-', "")),
            format!("workspace/{workspace}"),
            workspace.into(),
        ] {
            let status = super::scope(&name).unwrap_err();
            assert_eq!(status.code(), Code::InvalidArgument, "{name}");
        }
    }

    /// Only failures that a retry can fix are reported as retryable.
    #[test]
    fn search_errors_report_retryable_only_for_dependencies() {
        let cases = [
            (
                coral_search::Error::InvalidInput("private detail".into()),
                Code::InvalidArgument,
                "INVALID_ARGUMENT",
            ),
            (
                coral_search::Error::UnknownProviderCallRoot {
                    searchable: Vec::new(),
                    unmatched: vec![0],
                },
                Code::InvalidArgument,
                "INVALID_ARGUMENT",
            ),
            (
                coral_search::Error::PermissionDenied("private detail"),
                Code::PermissionDenied,
                "PERMISSION_DENIED",
            ),
            (
                coral_search::Error::AuthoringDescriptionNotFound,
                Code::NotFound,
                "NOT_FOUND",
            ),
            (
                coral_search::Error::Policy(coral_policy::Error::ToolNotFound),
                Code::NotFound,
                "NOT_FOUND",
            ),
            // A wrapped authored Tool error reports its own status, and is
            // retryable only when that error is.
            (
                coral_search::Error::Tools(coral_tools::Error::PrivateToolExists),
                Code::AlreadyExists,
                "ALREADY_EXISTS",
            ),
            (
                coral_search::Error::Tools(coral_tools::Error::Database(
                    coral_db::Error::WriterBusy,
                )),
                Code::Unavailable,
                "UNAVAILABLE",
            ),
            (
                coral_search::Error::ServiceUnavailable,
                Code::Unavailable,
                "UNAVAILABLE",
            ),
        ];
        for (failure, code, reason) in cases {
            let label = format!("{failure:?}");
            let status = super::search_error(failure);
            assert_eq!((status.code(), status.message()), (code, reason), "{label}");
        }
    }
}
