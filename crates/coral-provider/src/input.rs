//! Provider-owned input acquisition and atomic Setup/Update preparation.
//! Network inspection runs between authority checks, never inside a write transaction.
use coral_catalog::{McpDiscoverySnapshot, ProviderCredentialContract, ProviderSetupInput};
use coral_workspace::ChangeContext;
use coral_workspace::WorkspaceAction;
use coral_workspace::WorkspaceId;

use crate::setup_credentials::{InspectedAuthorization, StoredRequirement};
use crate::{
    Error, OpenApiDocument, ProviderId, ProviderModule, ProviderSetup, SetupRequest, repository,
};

const SOURCE_FETCH_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// One explicit input source. Acquisition never accepts account credentials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProviderSetupSource {
    /// The Update target's exact current input; no catalog discovery or network call.
    Current,
    /// An exact uploaded OpenAPI document.
    OpenApiDocument(OpenApiDocument),
    /// An exact normalized MCP discovery snapshot.
    McpSnapshot(McpDiscoverySnapshot),
    /// One OpenAPI document fetched from this URL.
    OpenApiUrl(String),
    /// One Streamable HTTP MCP server inspected without credentials.
    McpUrl {
        /// Server endpoint.
        url: String,
        /// Non-secret headers needed for initial catalog discovery.
        request_headers: std::collections::BTreeMap<String, String>,
    },
}

/// What a new Setup is for.
#[derive(Debug, Clone, Copy)]
pub(crate) enum SetupPurpose<'a> {
    /// A new Provider, with what a Program asked for, if a Program prepared it.
    Create(Option<&'a SetupRequest>),
    /// A new Generation of this Provider.
    Update(&'a ProviderId),
}

impl<'a> SetupPurpose<'a> {
    pub(crate) const fn update_target(self) -> Option<&'a ProviderId> {
        match self {
            Self::Create(_) => None,
            Self::Update(target) => Some(target),
        }
    }

    pub(crate) const fn request(self) -> Option<&'a SetupRequest> {
        match self {
            Self::Create(request) => request,
            Self::Update(_) => None,
        }
    }
}

impl ProviderModule {
    /// Acquires an input and prepares a Setup for the Provider a Program asked
    /// for, recording `request` on it so that the person who finishes it, and
    /// the Program, can read it back.
    /// # Errors
    /// As [`Self::prepare_setup`] for a new Provider.
    pub(crate) async fn prepare_requested_setup(
        &self,
        context: &ChangeContext,
        owner: &WorkspaceId,
        source: ProviderSetupSource,
        request: SetupRequest,
    ) -> Result<ProviderSetup, Error> {
        Box::pin(self.prepare(context, owner, source, SetupPurpose::Create(Some(&request)))).await
    }

    /// Acquires an input and prepares its Setup, optionally for an exact Update target.
    /// Target identity and authority are checked before acquisition and again when
    /// the Setup, saved configuration and lifecycle evidence are committed together.
    /// # Errors
    /// Rejects missing/out-of-scope targets, unsafe or unavailable input and authority
    /// lost during acquisition. Failure creates no Setup or Setup lifecycle event.
    pub async fn prepare_setup(
        &self,
        context: &ChangeContext,
        owner: &WorkspaceId,
        source: ProviderSetupSource,
        update_target: Option<&ProviderId>,
    ) -> Result<ProviderSetup, Error> {
        let purpose = match update_target {
            Some(target) => SetupPurpose::Update(target),
            None => SetupPurpose::Create(None),
        };
        Box::pin(self.prepare(context, owner, source, purpose)).await
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one acquisition sequence keeps preflight, protocol inspection and atomic persistence together"
    )]
    async fn prepare(
        &self,
        context: &ChangeContext,
        owner: &WorkspaceId,
        source: ProviderSetupSource,
        purpose: SetupPurpose<'_>,
    ) -> Result<ProviderSetup, Error> {
        let update_target = purpose.update_target();
        let mut tx = self.database.begin_read_snapshot().await?;
        self.workspaces
            .check_in_transaction(&mut tx, context.actor(), owner, WorkspaceAction::Configure)
            .await?;
        let target_provider = if let Some(target) = update_target {
            Some(
                crate::change::load_for_change(
                    &mut tx,
                    owner,
                    target,
                    crate::change::ProviderChange::Unguarded(
                        crate::change::UnguardedChange::Reconfigure,
                    ),
                )
                .await?,
            )
        } else {
            None
        };
        if source == ProviderSetupSource::Current {
            let current = target_provider.ok_or(Error::ProviderSetupNotApplicable)?;
            let current = Box::pin(load_current_source(&mut tx, owner, current)).await?;
            tx.rollback().await?;
            return Box::pin(self.create_setup(
                context,
                owner,
                Some(current.input),
                &std::collections::BTreeMap::new(),
                current.metadata,
                current.input_url,
                purpose,
            ))
            .await;
        }
        tx.rollback().await?;
        let mut initial_headers = match &source {
            ProviderSetupSource::McpUrl {
                request_headers, ..
            } => request_headers.clone(),
            _ => std::collections::BTreeMap::new(),
        };
        coral_catalog::normalize_request_headers(&mut initial_headers, None, true)
            .map_err(|_invalid| Error::AccountInput)?;
        match source {
            ProviderSetupSource::Current => unreachable!("handled above"),
            ProviderSetupSource::OpenApiDocument(document) => {
                self.create_setup(
                    context,
                    owner,
                    Some(document.into()),
                    &initial_headers,
                    None,
                    None,
                    purpose,
                )
                .await
            }
            ProviderSetupSource::McpSnapshot(snapshot) => {
                self.create_setup(
                    context,
                    owner,
                    Some(snapshot.into()),
                    &initial_headers,
                    None,
                    None,
                    purpose,
                )
                .await
            }
            ProviderSetupSource::OpenApiUrl(url) => {
                let document =
                    fetch_openapi(self.outbound_policy, validate_input_url(&url)?).await?;
                self.create_setup(
                    context,
                    owner,
                    Some(document.into()),
                    &initial_headers,
                    None,
                    Some(url),
                    purpose,
                )
                .await
            }
            ProviderSetupSource::McpUrl {
                url,
                request_headers: _,
            } => {
                let validated = validate_input_url(&url)?;
                let snapshot = match coral_upstream::discover_mcp(
                    self.outbound_policy,
                    validated.as_str(),
                    None,
                    &ProviderCredentialContract::NONE,
                    &initial_headers,
                )
                .await
                {
                    Ok(snapshot) => snapshot,
                    Err(coral_upstream::McpDiscoveryError::Unauthorized(challenge)) => {
                        let challenge = challenge.unwrap_or_else(|| {
                            coral_upstream::BearerChallenge::from_parts(None, Vec::new())
                        });
                        let requirement = match coral_upstream::discover_authorization(self.outbound_policy, validated.as_str(), &challenge, &initial_headers).await {
                            Ok(requirement) => Some(StoredRequirement::from_discovery(&requirement)),
                            // The server refused this request and named no
                            // metadata. Well-known locations that hold none,
                            // or refuse the same way, mean it has no OAuth.
                            Err(
                                coral_upstream::AuthorizationDiscoveryError::ResourceMetadataMissing
                                | coral_upstream::AuthorizationDiscoveryError::ResourceMetadataUnauthorized,
                            ) => None,
                            Err(error) => return Err(Error::AuthorizationDiscovery(error.into())),
                        };
                        return self
                            .create_setup(
                                context,
                                owner,
                                None,
                                &initial_headers,
                                Some(InspectedAuthorization {
                                    requirement,
                                    failure_code: None,
                                }),
                                Some(url),
                                purpose,
                            )
                            .await;
                    }
                    Err(coral_upstream::McpDiscoveryError::AuthenticationUnsupported) => {
                        return Err(Error::AuthorizationDiscovery(
                            crate::account::AuthorizationDiscoveryFailure::ChallengeUnsupported,
                        ));
                    }
                    Err(coral_upstream::McpDiscoveryError::DestinationRejected) => {
                        return Err(Error::OutboundDestinationRejected);
                    }
                    // Name every variant so a new one needs a decision here.
                    Err(
                        coral_upstream::McpDiscoveryError::Client(_)
                        | coral_upstream::McpDiscoveryError::UnsupportedProtocol
                        | coral_upstream::McpDiscoveryError::Request
                        | coral_upstream::McpDiscoveryError::Deadline
                        | coral_upstream::McpDiscoveryError::RequestTooLarge
                        | coral_upstream::McpDiscoveryError::SnapshotTooLarge
                        | coral_upstream::McpDiscoveryError::MalformedResult
                        | coral_upstream::McpDiscoveryError::EncodeJson(_)
                        | coral_upstream::McpDiscoveryError::Internal,
                    ) => return Err(Error::InputUnavailable),
                };
                // Anonymous catalog access does not imply absent OAuth metadata for calls.
                let hint = coral_upstream::BearerChallenge::from_parts(None, Vec::new());
                let metadata = match coral_upstream::discover_authorization(
                    self.outbound_policy,
                    validated.as_str(),
                    &hint,
                    &initial_headers,
                )
                .await
                {
                    Ok(requirement) => Some(InspectedAuthorization {
                        requirement: Some(StoredRequirement::from_discovery(&requirement)),
                        failure_code: None,
                    }),
                    Err(coral_upstream::AuthorizationDiscoveryError::ResourceMetadataMissing) => {
                        None
                    }
                    Err(error) => Some(InspectedAuthorization {
                        requirement: None,
                        failure_code: Some(error.code()),
                    }),
                };
                self.create_setup(
                    context,
                    owner,
                    Some(ProviderSetupInput::Mcp(snapshot)),
                    &initial_headers,
                    metadata,
                    Some(url),
                    purpose,
                )
                .await
            }
        }
    }
}

/// Snapshot inputs already carry their source. Invalid snapshots still receive
/// their structural diagnostic through the normal preparation/publication path.
pub(super) fn snapshot_source_url(input: Option<&ProviderSetupInput>) -> Option<String> {
    match input {
        Some(ProviderSetupInput::Mcp(snapshot)) => {
            snapshot.connection().ok().map(|(url, _contract)| url)
        }
        _ => None,
    }
}

struct CurrentSource {
    input: ProviderSetupInput,
    input_url: Option<String>,
    metadata: Option<InspectedAuthorization>,
}

/// Loads an Update target's pinned input and source provenance without making
/// any network call. Authentication edits can discard a protected MCP snapshot,
/// so the source URL and discovered OAuth requirement are kept independently.
async fn load_current_source(
    tx: &mut coral_db::Transaction<'_>,
    owner: &WorkspaceId,
    current: repository::ProviderWithActiveGeneration,
) -> Result<CurrentSource, Error> {
    let input = coral_catalog::setup_input_in_transaction(tx, &current.generation_id).await?;
    let (input_url, metadata) = match &input {
        ProviderSetupInput::Mcp(snapshot) => {
            let (url, snapshot_contract) = snapshot
                .connection()
                .map_err(|_invalid| Error::ProviderSetupNotApplicable)?;
            let provenance =
                repository::provider_source_provenance(tx, owner, current.provider.id()).await?;
            let stored = match provenance.into_requirement_for(&current.generation_id) {
                repository::StampedRequirement::Current(requirement) => requirement,
                repository::StampedRequirement::Stale => {
                    // During a rolling upgrade an older Coral may create a Provider or
                    // regenerate it to another Generation without updating these columns.
                    // Ignore any unstamped or stale value and read the latest succeeded Setup.
                    match crate::publication::latest_succeeded_setup_id_in_transaction(
                        tx,
                        owner,
                        current.provider.id(),
                    )
                    .await?
                    {
                        Some(setup_id) => {
                            repository::mcp_setup_authorization_requirement(tx, owner, &setup_id)
                                .await?
                        }
                        None => None,
                    }
                }
            };
            let requirement = if let Some(stored) = stored {
                Some(stored.into_discovered())
            } else {
                // A Provider published from an uploaded snapshot (or without recorded
                // Setup metadata) still recovers OAuth endpoints from its active Generation.
                let active_contract =
                    coral_catalog::credential_contract_in_transaction(tx, &current.generation_id)
                        .await?;
                StoredRequirement::from_contract(&active_contract)
                    .or_else(|| StoredRequirement::from_contract(&snapshot_contract))
                    .map(StoredRequirement::into_discovered)
            };
            (
                current.source_url.or(Some(url)),
                Some(InspectedAuthorization {
                    requirement,
                    failure_code: None,
                }),
            )
        }
        ProviderSetupInput::OpenApi(_) => (current.source_url, None),
    };
    Ok(CurrentSource {
        input,
        input_url,
        metadata,
    })
}

/// Checks input shape. The shared policy owns transport and destination access.
/// A query can select the document or server, as Tailscale's
/// `?outputOpenapiSchema=true` does, so it is kept.
fn validate_input_url(value: &str) -> Result<url::Url, Error> {
    let parsed = url::Url::parse(value).map_err(|_invalid| Error::AccountInput)?;
    if !matches!(parsed.scheme(), "http" | "https")
        || parsed.host_str().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.fragment().is_some()
    {
        return Err(Error::AccountInput);
    }
    Ok(parsed)
}

async fn fetch_openapi(
    policy: coral_outbound::DestinationPolicy,
    url: url::Url,
) -> Result<OpenApiDocument, Error> {
    let client = coral_outbound::Client::new(policy, SOURCE_FETCH_TIMEOUT)
        .map_err(|_client| Error::InputUnavailable)?;
    let mut response = client
        .get(url.as_str())
        .map_err(|_error| Error::OutboundDestinationRejected)?
        .send()
        .await
        .map_err(Error::source_fetch)?;
    if !response.status().is_success() {
        return Err(Error::InputUnavailable);
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_body| Error::InputUnavailable)?
    {
        if bytes.len().saturating_add(chunk.len()) > crate::OPENAPI_DOCUMENT_MAX_BYTES {
            return Err(coral_catalog::Error::OpenApiDocumentTooLarge.into());
        }
        bytes.extend_from_slice(&chunk);
    }
    OpenApiDocument::from_bytes(bytes).map_err(Error::from)
}
