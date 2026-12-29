//! Synchronous Provider Publication, behind typed creation and regeneration commands.
//!
//! The Provider module's publication and inspection methods are implemented here.
//! One protocol owns exact replay, pinning, transaction-free materialization, final
//! validation, terminal persistence, Setup consumption, and lifecycle evidence.
//! Preparation runs outside any transaction. The terminal write joins the caller's
//! transaction and returns evidence of what it changed; the caller commits.
//! Commands retain exact creation or regeneration evidence. Workspace owns authority;
//! Catalog owns materialization and immutable Generations. Provider prepares its
//! immutable Call Root and promotes provisional credentials in the final transaction.
//! Every terminal transaction scrubs remaining provisional credentials.
//!
//! Safe structural/domain failures consume the Setup with a failed terminal result.
//! Authority, etag, configuration, and operational failures before commit publish
//! nothing and leave the Setup reusable. Exact replay returns the stored snapshot
//! without materialization or duplicate evidence, including after Provider deletion.
//! Regeneration's etag is a current-state precondition, not a new replay encoding.
//! Distinct terminal snapshots preserve the existing management projections.
use coral_workspace::WorkspaceId;

pub(crate) mod materialization;
mod regeneration;
#[cfg(test)]
mod regeneration_tests;
mod repository;
#[cfg(test)]
mod tests;
mod types;

/// Renames one Workspace-owned Provider in its own transaction and notifies
/// Universal Search after the commit. The workflow that owns that transaction
/// implements it, so a Built-in Tool renames exactly as Reef does.
#[async_trait::async_trait]
pub trait ProviderRenamer: Send + Sync {
    /// Renames the Provider `provider` that the caller read at `if_match`,
    /// and keeps its Generation.
    ///
    /// # Errors
    ///
    /// Returns authority, etag, not-found and operational failures, which
    /// rename nothing.
    async fn rename_provider(
        &self,
        context: &coral_workspace::ChangeContext,
        workspace: &WorkspaceId,
        provider: &crate::ProviderId,
        if_match: &coral_workspace::IfMatch,
        display_name: crate::ProviderDisplayName,
    ) -> Result<crate::Provider, crate::Error>;
}

/// Publishes one Workspace-owned Provider and notifies Universal Search after
/// the commit, so a Setup whose credential settles into publication indexes its
/// Tools exactly as `PublishProvider` does.
#[async_trait::async_trait]
pub trait WorkspaceProviderPublisher: Send + Sync {
    /// Publishes `request` and notifies Universal Search after its commit.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`ProviderModule::publish_workspace_provider`].
    async fn publish_workspace_provider(
        &self,
        context: &coral_workspace::ChangeContext,
        request: WorkspaceProviderPublicationRequest,
    ) -> Result<ProviderPublication, crate::Error>;
}

pub(crate) use repository::{
    latest_succeeded_setup_id_in_transaction, publication_by_id_in_transaction,
    publication_by_request_in_transaction, publication_request_actor_in_transaction,
    publication_request_key_exists_in_transaction,
};
pub use types::{
    ActivatedGeneration, ProviderPublication, ProviderPublicationId, ProviderPublicationOutcome,
    ProviderRegenerationPublication, ProviderRegenerationRequest, Publication,
    WorkspaceProviderPublicationRequest,
};
pub(crate) use types::{PublicationEvidence, Published};

use coral_catalog::{AuthenticationConfiguration, MaterializationOutcome, ProviderSetupInput};
use coral_db::{Transaction, UnixNanos};
use coral_workspace::{
    AuthenticatedUser, AuthoritySource, ChangeContext, IfMatch, WorkspaceAction,
};

use crate::account::setup as setup_credentials;
use crate::change::{Committed, SearchChange};
use crate::repository as provider_repository;
#[cfg(any(test, feature = "test-fixtures"))]
use crate::require_owner;
use crate::{
    Error, LifecycleAction, LifecycleActor, LifecycleOutcome, ManagementRequestId, Provider,
    ProviderDisplayName, ProviderId, ProviderModule, ProviderSetupId, ProviderState,
    PublicationDiagnostic, Started, access, require_ready,
};
use regeneration::Effect;

/// The request carries its target's evidence through both stages. Regeneration
/// advances from an etag precondition to a pinned baseline; creation needs neither.
enum Command<R = RegenerationPrecondition> {
    Workspace(WorkspaceProviderPublicationRequest),
    Regenerate {
        request: ProviderRegenerationRequest,
        regeneration: R,
    },
}

impl<R> Command<R> {
    fn owner(&self) -> WorkspaceId {
        match self {
            Self::Workspace(request) => request.workspace_id().clone(),

            Self::Regenerate { request, .. } => request.owner().clone(),
        }
    }

    fn request_id(&self) -> &ManagementRequestId {
        match self {
            Self::Workspace(request) => request.request_id(),

            Self::Regenerate { request, .. } => request.request_id(),
        }
    }

    fn setup_id(&self) -> &ProviderSetupId {
        match self {
            Self::Workspace(request) => request.setup_id(),

            Self::Regenerate { request, .. } => request.setup_id(),
        }
    }
}

enum Terminal {
    Workspace(ProviderPublication),
    Regeneration(ProviderRegenerationPublication),
}

impl Terminal {
    fn id(&self) -> &ProviderPublicationId {
        match self {
            Self::Workspace(result) => result.id(),

            Self::Regeneration(result) => result.id(),
        }
    }

    fn outcome(&self) -> ProviderPublicationOutcome {
        match self {
            Self::Workspace(result) => result.outcome(),

            Self::Regeneration(result) => result.outcome(),
        }
    }

    fn into_workspace(self) -> Result<ProviderPublication, Error> {
        match self {
            Self::Workspace(publication) => Ok(publication),
            Self::Regeneration(_) => Err(mismatched_command_result()),
        }
    }

    fn into_regeneration(self) -> Result<ProviderRegenerationPublication, Error> {
        match self {
            Self::Regeneration(publication) => Ok(publication),
            Self::Workspace(_) => Err(mismatched_command_result()),
        }
    }
}

fn mismatched_command_result() -> Error {
    Error::CorruptData("Publication returned another command's result".to_string())
}

/// The etag the caller read of the Provider that a regeneration replaces.
/// It is checked in the terminal transaction and is no part of the stored
/// request, so a replay carries none.
struct RegenerationPrecondition {
    if_match: IfMatch,
}

struct RegenerationBaseline {
    precondition: RegenerationPrecondition,
    generation_id: coral_catalog::ProviderGenerationId,
    fingerprint: coral_catalog::ProviderGenerationFingerprint,
    display_name: ProviderDisplayName,
    tool_paths: Vec<coral_catalog::ToolPathAssignment>,
}

struct PinnedPublication {
    setup_input: ProviderSetupInput,
    command: Command<RegenerationBaseline>,
}

enum Preflight {
    Replay(Terminal),
    Materialize(PinnedPublication),
}

/// What preparation returns: a stored result, or a publication to write.
pub(crate) enum PreparedPublication<'a, T> {
    /// The request had already committed. Nothing is left to write.
    Replayed(T),
    /// A materialized publication for [`ProviderModule::publish_in_transaction`].
    Materialized(Box<MaterializedPublication<'a, T>>),
}

/// A materialized publication that holds no transaction.
///
/// It carries the Module's clock and that clock's reading when preparation
/// began: lock waits and materialization count against the Setup's lifetime
/// and its grant's.
pub(crate) struct MaterializedPublication<'a, T> {
    pinned: PinnedPublication,
    materialized: MaterializationOutcome,
    started: Started<'a>,
    result: fn(Terminal) -> Result<T, Error>,
}

/// Final authority checks follow replay for regeneration, so deletion/archive
/// does not invalidate a previously committed response. Creation locks already
/// supply its current authority before replay.
enum TerminalLock {
    Creation(AuthoritySource),
    Regeneration { provider_exists: bool },
}

struct AppliedPublication {
    terminal: Terminal,
    changed_field_paths: &'static [&'static str],
    evidence: PublicationEvidence,
}

const TERMINAL_ONLY_FIELDS: &[&str] = &["setup.state", "publication"];

impl AppliedPublication {
    /// A regeneration that succeeded: it activated a new Generation, or kept
    /// the active one because the catalog is the same.
    fn regenerated(
        id: ProviderPublicationId,
        request: ProviderRegenerationRequest,
        activated: Option<ActivatedGeneration>,
        completed_at: UnixNanos,
    ) -> Self {
        Self {
            terminal: Terminal::Regeneration(ProviderRegenerationPublication::succeeded(
                id,
                request,
                completed_at,
            )),
            changed_field_paths: if activated.is_some() {
                &[
                    "setup.state",
                    "provider.display_name",
                    "provider.active_generation",
                    "catalog",
                    "search_material",
                ]
            } else {
                TERMINAL_ONLY_FIELDS
            },
            evidence: activated.map_or(
                PublicationEvidence::ReusedActiveGeneration,
                PublicationEvidence::Activated,
            ),
        }
    }

    fn failed_regeneration(
        id: ProviderPublicationId,
        request: ProviderRegenerationRequest,
        diagnostic: PublicationDiagnostic,
        completed_at: UnixNanos,
    ) -> Self {
        Self {
            terminal: Terminal::Regeneration(ProviderRegenerationPublication::failed(
                id,
                request,
                diagnostic,
                completed_at,
            )),
            changed_field_paths: TERMINAL_ONLY_FIELDS,
            evidence: PublicationEvidence::Failed,
        }
    }
}

impl ProviderModule {
    async fn prepare_command<T>(
        &self,
        context: &ChangeContext,
        command: Command,
        result: fn(Terminal) -> Result<T, Error>,
    ) -> Result<PreparedPublication<'_, T>, Error> {
        let started = self.started();
        let pinned = match self.publication_preflight(context, command).await? {
            Preflight::Replay(terminal) => {
                return Ok(PreparedPublication::Replayed(result(terminal)?));
            }
            Preflight::Materialize(pinned) => pinned,
        };
        let paths = match &pinned.command {
            Command::Regenerate { regeneration, .. } => regeneration.tool_paths.as_slice(),
            Command::Workspace(_) => &[],
        };
        // No transaction survives preflight. Cancellation here accepts no Publication.
        let materialized = self
            .materializer
            .materialize(&pinned.setup_input, paths)
            .await
            .map_err(|error| Error::OperationalPublication(error.message().to_string()))?;
        Ok(PreparedPublication::Materialized(Box::new(
            MaterializedPublication {
                pinned,
                materialized,
                started,
                result,
            },
        )))
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one preflight keeps replay, the row lock, and the regeneration baseline in order"
    )]
    async fn publication_preflight(
        &self,
        context: &ChangeContext,
        command: Command,
    ) -> Result<Preflight, Error> {
        let owner = command.owner();
        let actor = context.actor();

        let mut replay = self.database.begin_read_snapshot().await?;
        self.check_owner_inspection_in_transaction(&mut replay, actor, &owner)
            .await?;
        if let Some(terminal) = exact_replay(&mut replay, context.actor(), &command).await? {
            replay.rollback().await?;
            return Ok(Preflight::Replay(terminal));
        }
        replay.rollback().await?;

        match &command {
            Command::Workspace(request) => {
                self.workspaces
                    .check(actor, request.workspace_id(), WorkspaceAction::Configure)
                    .await?;
            }
            Command::Regenerate { .. } => {
                #[cfg(test)]
                self.publication_observer
                    .reached(PublicationPoint::RegenerationReplayMissed)
                    .await;
            }
        }
        let mut transaction = self.database.begin().await?;
        let provider_exists = match &command {
            Command::Regenerate { request, .. } => {
                self.lock_regeneration_in_transaction(&mut transaction, actor, request)
                    .await?
            }
            Command::Workspace(_) => true,
        };
        if let Some(terminal) = exact_replay(&mut transaction, context.actor(), &command).await? {
            transaction.rollback().await?;
            return Ok(Preflight::Replay(terminal));
        }
        // Creation and regeneration share the exact Workspace's request Call Root.
        // Re-read after a key appears: a concurrent exact request may
        // have committed since the first read (Postgres READ COMMITTED).
        if repository::request_key_exists(&mut transaction, &command).await? {
            if let Some(terminal) =
                exact_replay(&mut transaction, context.actor(), &command).await?
            {
                transaction.rollback().await?;
                return Ok(Preflight::Replay(terminal));
            }
            return Err(Error::RequestIdConflict);
        }
        let command = match command {
            Command::Regenerate {
                request,
                regeneration,
            } => {
                self.check_owner_configuration_in_transaction(&mut transaction, actor, &owner)
                    .await?;
                if !provider_exists {
                    return Err(Error::ProviderNotFound);
                }
                let provider = crate::change::load_for_change(
                    &mut transaction,
                    &owner,
                    request.provider_id(),
                    crate::change::ProviderChange::Regenerate,
                )
                .await?;
                if provider.provider.state() != ProviderState::Active {
                    return Err(Error::ProviderNotFound);
                }
                // The terminal transaction checks the etag after settling an
                // irreversibly stale account decision and its provisional material.
                Command::Regenerate {
                    request,
                    regeneration: RegenerationBaseline {
                        precondition: regeneration,
                        fingerprint: coral_catalog::generation_fingerprint_in_transaction(
                            &mut transaction,
                            &provider.generation_id,
                        )
                        .await?,
                        tool_paths: coral_catalog::tool_paths_in_transaction(
                            &mut transaction,
                            &provider.generation_id,
                        )
                        .await?,
                        display_name: provider.provider.display_name_metadata().clone(),
                        generation_id: provider.generation_id,
                    },
                }
            }
            Command::Workspace(request) => Command::Workspace(request),
        };
        // Before anything reads the source on another User's behalf.
        let loaded = crate::started_setup(
            &mut transaction,
            context.actor(),
            &owner,
            command.setup_id(),
        )
        .await?;
        require_ready(&loaded.setup)?;
        if let Command::Regenerate { request, .. } = &command {
            validate_regeneration_setup(request, &loaded)?;
        }
        let setup_input = loaded.pinned_input()?.clone();
        transaction.rollback().await?;
        Ok(Preflight::Materialize(PinnedPublication {
            setup_input,
            command,
        }))
    }

    async fn lock_publication_target(
        &self,
        transaction: &mut Transaction<'_>,
        context: &ChangeContext,
        command: &Command<RegenerationBaseline>,
    ) -> Result<TerminalLock, Error> {
        match command {
            Command::Workspace(request) => {
                let evidence = self
                    .workspaces
                    .check_configuration_in_transaction(
                        transaction,
                        context.actor(),
                        request.workspace_id(),
                    )
                    .await?;
                Ok(TerminalLock::Creation(evidence.authority_source()))
            }

            Command::Regenerate { request, .. } => Ok(TerminalLock::Regeneration {
                provider_exists: self
                    .lock_regeneration_in_transaction(transaction, context.actor(), request)
                    .await?,
            }),
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one owning transaction commits target state, consumption, and evidence"
    )]
    async fn write_terminal(
        &self,
        transaction: &mut Transaction<'_>,
        context: &ChangeContext,
        pinned: PinnedPublication,
        materialized: MaterializationOutcome,
        started: Started<'_>,
    ) -> Result<(Terminal, PublicationEvidence), Error> {
        let PinnedPublication {
            setup_input,
            command,
        } = pinned;
        let owner = command.owner();
        let setup_id = command.setup_id().clone();
        let locked = self
            .lock_publication_target(transaction, context, &command)
            .await?;
        // The locks above are same-value holds; the caller may commit a replay.
        if let Some(terminal) = exact_replay(transaction, context.actor(), &command).await? {
            return Ok((terminal, PublicationEvidence::Replayed));
        }
        let authority = match locked {
            TerminalLock::Creation(authority) => authority,
            TerminalLock::Regeneration { provider_exists } => {
                let authority = self
                    .check_owner_configuration_in_transaction(transaction, context.actor(), &owner)
                    .await?;
                if !provider_exists {
                    return Err(Error::ProviderNotFound);
                }
                authority
            }
        };
        lock_setup(transaction, &owner, &setup_id).await?;
        let current_setup =
            crate::started_setup(&mut *transaction, context.actor(), &owner, &setup_id).await?;
        require_ready(&current_setup.setup)?;
        if current_setup.setup_input.as_ref() != Some(&setup_input) {
            return Err(Error::EtagMismatch);
        }
        // A Setup that reached its deadline publishes nothing, ready or not.
        let decision = credential_decision_context(context, started);
        let materialized = if current_setup.setup.is_past_deadline(decision.occurred_at()) {
            MaterializationOutcome::Rejected(PublicationDiagnostic::stable(
                "setup_expired",
                "the Setup expired before Publication",
            ))
        } else {
            materialized
        };
        let terminal_context = TerminalContext {
            context,
            started,
            current_setup: &current_setup,
            setup_input: &setup_input,
            authority,
        };
        let (previous_generation, applied) = match command {
            Command::Workspace(request) => (
                None,
                self.apply_workspace_creation(
                    transaction,
                    &terminal_context,
                    request,
                    materialized,
                )
                .await?,
            ),

            Command::Regenerate {
                request,
                regeneration: baseline,
            } => {
                validate_regeneration_setup(&request, &current_setup)?;
                let current_provider = provider_repository::current_provider(
                    transaction,
                    &owner,
                    provider_repository::ProviderKey::Id(request.provider_id()),
                    coral_db::RowLock::None,
                )
                .await?
                .and_then(provider_repository::ProviderWithActiveGeneration::into_active)
                .ok_or(Error::ProviderNotFound)?;
                let access = current_provider.provider.access();
                let destructive = request.account_grant().is_some()
                    || request
                        .account_setting()
                        .is_some_and(|route| route != access.credential_route());
                let materialized = match crate::account::update::check(
                    transaction,
                    request.owner(),
                    request.setup_id(),
                    access,
                    destructive,
                )
                .await
                {
                    Err(Error::ProviderChangedDuringPublication) => {
                        MaterializationOutcome::Rejected(PublicationDiagnostic::stable(
                            "update_account_changed",
                            "the reviewed account setting or authorization changed; start a new Update",
                        ))
                    }
                    Err(error) => return Err(error),
                    Ok(()) => {
                        current_provider
                            .provider
                            .admit(&baseline.precondition.if_match)?;
                        if current_provider.generation_id != baseline.generation_id
                            || current_provider.provider.display_name_metadata()
                                != &baseline.display_name
                        {
                            return Err(Error::ProviderChangedDuringPublication);
                        }
                        materialized
                    }
                };
                let previous_generation = baseline.generation_id.clone();
                let applied = self
                    .apply_regeneration(
                        transaction,
                        &terminal_context,
                        request,
                        baseline,
                        materialized,
                    )
                    .await?;
                (Some(previous_generation), applied)
            }
        };
        // Source provenance follows every successful Setup, including a publication
        // that reuses the canonical Generation. Failed publication retains it.
        let source_target = match &applied.terminal {
            Terminal::Workspace(result) => result.published_provider().map(Provider::id),
            Terminal::Regeneration(result)
                if result.outcome() == ProviderPublicationOutcome::Succeeded =>
            {
                Some(result.request().provider_id())
            }
            Terminal::Regeneration(_) => None,
        };
        let mut changed_field_paths = applied.changed_field_paths.to_vec();
        if let Some(provider_id) = source_target {
            let provenance_changes = Box::pin(record_source_provenance(
                transaction,
                &owner,
                provider_id,
                &current_setup,
                previous_generation.as_ref(),
            ))
            .await?;
            changed_field_paths.extend(provenance_changes);
        }
        repository::insert_terminal(transaction, context.actor().user_id(), &applied.terminal)
            .await
            .map_err(request_conflict)?;
        if !provider_repository::consume_setup(
            transaction,
            &owner,
            &setup_id,
            applied.terminal.id(),
        )
        .await?
        {
            return Err(Error::ProviderSetupConsumed);
        }
        crate::account::finish_publication(
            transaction,
            crate::account::SetupActor::User {
                context: &decision,
                authority,
            },
            &owner,
            &setup_id,
        )
        .await?;
        let target_id = applied.terminal.id().to_string();
        provider_repository::insert_lifecycle_event(
            transaction,
            provider_repository::NewLifecycleEvent {
                workspace_id: Some(&owner),
                actor: LifecycleActor::User {
                    user_id: context.actor().user_id().clone(),
                    authority_source: authority,
                },
                action: LifecycleAction::PublicationCompleted,
                target_id: &target_id,
                outcome: match applied.terminal.outcome() {
                    ProviderPublicationOutcome::Succeeded => LifecycleOutcome::Succeeded,
                    ProviderPublicationOutcome::Failed => LifecycleOutcome::Failed,
                },
                changed_field_paths: &changed_field_paths,
                occurred_at: context.occurred_at(),
                trace_id: context.trace_id(),
            },
        )
        .await?;
        Ok((applied.terminal, applied.evidence))
    }
}

/// Updates the Provider's source URL and discovered MCP authorization requirement
/// from a succeeded Setup, advancing its resource version on regeneration when
/// either provenance field changed, and returns the changed field paths.
async fn record_source_provenance(
    transaction: &mut Transaction<'_>,
    owner: &WorkspaceId,
    provider_id: &ProviderId,
    current_setup: &provider_repository::LoadedSetup,
    previous_generation: Option<&coral_catalog::ProviderGenerationId>,
) -> Result<Vec<&'static str>, Error> {
    let current = provider_repository::current_provider(
        transaction,
        owner,
        provider_repository::ProviderKey::Id(provider_id),
        coral_db::RowLock::None,
    )
    .await?
    .ok_or(Error::ProviderNotFound)?;
    let provenance =
        provider_repository::provider_source_provenance(transaction, owner, provider_id).await?;
    let is_mcp = current_setup.setup.input_kind() == coral_catalog::ProviderSetupInputKind::Mcp;
    let next_requirement = is_mcp
        .then_some(current_setup.authorization_requirement.as_ref())
        .flatten();
    let next_generation_id = is_mcp.then_some(&current.generation_id);
    let source_url_changed = current.source_url.as_deref() != current_setup.setup.input_url();
    let previous_requirement =
        match previous_generation.map(|generation| provenance.requirement_for(generation)) {
            Some(provider_repository::StampedRequirement::Current(requirement)) => requirement,
            Some(provider_repository::StampedRequirement::Stale) | None => None,
        };
    let requirement_changed = previous_requirement != next_requirement;
    let mut changed = Vec::new();
    if source_url_changed {
        changed.push("provider.source_url");
    }
    if requirement_changed {
        changed.push("provider.authorization_requirement");
    }
    // A source-only change still changes the next refresh or configuration edit.
    // Fence other reviewed updates even when the catalog is identical.
    if (source_url_changed || requirement_changed) && previous_generation.is_some() {
        provider_repository::advance_provider_version(
            transaction,
            owner,
            provider_id,
            current.provider.version(),
        )
        .await?;
    }
    provider_repository::update_source_provenance(
        transaction,
        owner,
        provider_id,
        provider_repository::SourceProvenanceUpdate {
            source_url: current_setup.setup.input_url(),
            authorization_requirement: next_requirement,
            authorization_requirement_generation_id: next_generation_id,
        },
    )
    .await?;
    Ok(changed)
}

struct TerminalContext<'a> {
    context: &'a ChangeContext,
    started: Started<'a>,
    current_setup: &'a provider_repository::LoadedSetup,
    setup_input: &'a ProviderSetupInput,
    authority: AuthoritySource,
}

impl TerminalContext<'_> {
    async fn publish_new_provider(
        &self,
        transaction: &mut Transaction<'_>,
        access: crate::ProviderAccess,
        owner: WorkspaceId,
        prepared: coral_catalog::PreparedProviderCatalog,
        promotion: &setup_credentials::Promotion,
    ) -> Result<(Provider, coral_catalog::ProviderGenerationId), Error> {
        let prepared = with_setup_client(prepared, promotion)?;
        crate::account::oauth_client::require_oauth_application(&prepared.credential_contract())?;
        crate::account::oauth_client::require_configured(
            transaction,
            &owner,
            self.current_setup.setup.id(),
            &prepared.credential_contract(),
        )
        .await?;
        let provider = Provider::new(
            access,
            ProviderDisplayName::parse(prepared.display_name())?,
            ProviderState::Active,
        );
        let generation = coral_catalog::publish_generation_in_transaction(
            transaction,
            self.setup_input,
            self.current_setup
                .setup
                .input_digest()
                .ok_or(Error::ProviderSetupNotReady)?,
            prepared,
            self.context.occurred_at(),
        )
        .await?;
        provider_repository::insert_provider(
            transaction,
            &provider,
            &generation,
            self.context.occurred_at(),
        )
        .await?;
        crate::account::oauth_client_secret_repository::promote(
            transaction,
            provider.owner(),
            self.current_setup.setup.id(),
            provider.id(),
        )
        .await?;
        Ok((provider, generation))
    }
}

// Retain the accepted change's actor, event timestamp and replay evidence separately
// from credential freshness. Materialization and lock waits consume grant lifetime:
// the context is dated by the request's instant plus the span the Module's clock
// measured since preparation began, in one reading of that clock.
fn credential_decision_context(context: &ChangeContext, started: Started<'_>) -> ChangeContext {
    ChangeContext::new(
        context.actor().clone(),
        started.now_from(context.occurred_at()),
        context.trace_id().clone(),
    )
}

async fn lock_setup(
    transaction: &mut Transaction<'_>,
    owner: &WorkspaceId,
    setup_id: &ProviderSetupId,
) -> Result<(), Error> {
    if provider_repository::lock_setup_for_publication(transaction, owner, setup_id).await? {
        Ok(())
    } else {
        Err(Error::ProviderSetupNotFound)
    }
}

fn validate_regeneration_setup(
    request: &ProviderRegenerationRequest,
    loaded: &provider_repository::LoadedSetup,
) -> Result<(), Error> {
    if loaded.configuration_revision != request.configuration_revision() {
        return Err(Error::EtagMismatch);
    }
    if loaded
        .update_provider_id
        .as_ref()
        .is_some_and(|id| id != request.provider_id())
    {
        return Err(Error::ProviderSetupNotApplicable);
    }
    Ok(())
}

fn request_conflict(error: Error) -> Error {
    match error {
        Error::Database(error) if error.is_unique_violation() => Error::RequestIdConflict,
        other => other,
    }
}

async fn exact_replay<R>(
    transaction: &mut Transaction<'_>,
    actor: &AuthenticatedUser,
    command: &Command<R>,
) -> Result<Option<Terminal>, Error> {
    let stored = repository::terminal_for_command(transaction, command).await?;
    let Some(terminal) = stored else {
        return Ok(None);
    };
    let initiator = repository::publication_request_actor_in_transaction(
        transaction,
        &command.owner(),
        command.request_id(),
    )
    .await?
    .ok_or_else(|| Error::CorruptData("Publication has no request identity".into()))?;
    if &initiator != actor.user_id() {
        return Err(Error::RequestIdConflict);
    }
    let exact = match (command, &terminal) {
        (Command::Workspace(request), Terminal::Workspace(result)) => request == result.request(),
        (Command::Regenerate { request, .. }, Terminal::Regeneration(result)) => {
            request == result.request()
        }
        _ => false,
    };
    if !exact {
        return Err(Error::RequestIdConflict);
    }
    Ok(Some(terminal))
}

/// Where a test may hold a Publication. Holding only synchronizes timing: a
/// test injects a crash or a lost response by canceling the held request,
/// which is the path production takes when a caller goes away.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PublicationPoint {
    /// A regeneration's first replay read found no terminal result.
    RegenerationReplayMissed,
    /// Materialization finished; the terminal transaction has not begun.
    TerminalAttempt,
    /// The terminal writes are staged; the transaction has not committed.
    TerminalCommit,
    /// The terminal transaction committed; the caller has no response yet.
    Committed,
}

#[cfg(test)]
#[async_trait::async_trait]
pub(crate) trait PublicationObserver: Send + Sync {
    async fn reached(&self, point: PublicationPoint);
}

#[cfg(test)]
pub(crate) struct NoopPublicationObserver;

#[cfg(test)]
#[async_trait::async_trait]
impl PublicationObserver for NoopPublicationObserver {
    async fn reached(&self, _point: PublicationPoint) {}
}

impl ProviderModule {
    /// Prepares one Workspace-owned Provider creation outside any transaction.
    ///
    /// Runs the preflight and the replay check, then materializes the pinned
    /// Setup. An exact replay of a committed `request_id` returns the stored
    /// result and materializes nothing. Reuse with different request content
    /// fails safely.
    ///
    /// # Errors
    ///
    /// Returns authority, Setup, request-conflict, operational, or persistence
    /// failures. None of them changes state.
    pub(crate) async fn prepare_publication(
        &self,
        context: &ChangeContext,
        request: WorkspaceProviderPublicationRequest,
    ) -> Result<PreparedPublication<'_, ProviderPublication>, Error> {
        self.prepare_command(
            context,
            Command::Workspace(request),
            Terminal::into_workspace,
        )
        .await
    }

    /// Prepares one replacement Provider Generation outside any transaction.
    ///
    /// The active Generation stays available while the exact pinned Setup is
    /// materialized. `if_match` is the etag the caller read of the Provider,
    /// which the terminal transaction checks. An exact replay returns the
    /// committed result, whatever the etag.
    ///
    /// # Errors
    ///
    /// Requires current owner authority and an active exact Provider. A failure
    /// leaves the Setup ready for retry.
    pub(crate) async fn prepare_regeneration(
        &self,
        context: &ChangeContext,
        if_match: &IfMatch,
        request: ProviderRegenerationRequest,
    ) -> Result<PreparedPublication<'_, ProviderRegenerationPublication>, Error> {
        self.prepare_command(
            context,
            Command::Regenerate {
                request,
                regeneration: RegenerationPrecondition {
                    if_match: *if_match,
                },
            },
            Terminal::into_regeneration,
        )
        .await
    }

    /// Writes one prepared publication's terminal result in the caller's transaction.
    ///
    /// Rechecks authority and invariants, checks replay again, then writes the
    /// terminal result, consumes the Setup, and records lifecycle evidence. A
    /// safe structural or domain failure is a terminal result whose outcome is
    /// `Failed`. Commit after every success; the evidence says what the commit
    /// changes.
    ///
    /// # Errors
    ///
    /// Returns authority, Setup, request-conflict, current-state race, or
    /// persistence failures. Some come after earlier writes: never commit the
    /// transaction after an error.
    pub(crate) async fn publish_in_transaction<T>(
        &self,
        transaction: &mut Transaction<'_>,
        context: &ChangeContext,
        publication: MaterializedPublication<'_, T>,
    ) -> Result<Published<T>, Error> {
        let MaterializedPublication {
            pinned,
            materialized,
            started,
            result,
        } = publication;
        let (terminal, evidence) = self
            .write_terminal(transaction, context, pinned, materialized, started)
            .await?;
        Ok(Published {
            publication: result(terminal)?,
            evidence,
        })
    }
}

impl ProviderModule {
    /// Prepares, writes, and commits one Workspace-owned Provider creation.
    ///
    /// An exact replay of a committed request returns the same terminal
    /// result. Safe structural and domain failures are successful calls whose
    /// returned outcome is `Failed`.
    ///
    /// # Errors
    ///
    /// Returns authority, Setup, request-conflict, current-state race,
    /// materialization or persistence failures, which commit nothing.
    pub async fn publish_workspace_provider(
        &self,
        context: &ChangeContext,
        request: WorkspaceProviderPublicationRequest,
    ) -> Result<Committed<ProviderPublication>, Error> {
        let prepared = Box::pin(self.prepare_publication(context, request)).await?;
        Box::pin(self.commit_publication(context, prepared)).await
    }

    /// Prepares, writes, and commits one regeneration of the Provider that
    /// the caller read at `if_match`. The etag is an argument and no part of
    /// the request, which Coral stores and rebuilds for a replay.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Self::publish_workspace_provider`];
    /// [`Error::ProviderNotFound`] for an absent or disabled Provider;
    /// [`Error::ProviderSetupNotApplicable`] for a Setup that does not update
    /// this Provider; and [`Error::EtagMismatch`] when the Provider changed
    /// since the caller read it.
    pub async fn regenerate_provider(
        &self,
        context: &ChangeContext,
        if_match: &IfMatch,
        request: ProviderRegenerationRequest,
    ) -> Result<Committed<ProviderRegenerationPublication>, Error> {
        let prepared = Box::pin(self.prepare_regeneration(context, if_match, request)).await?;
        Box::pin(self.commit_publication(context, prepared)).await
    }

    /// Writes a prepared Publication's terminal result in its own transaction.
    /// A replay, a reuse of the active Generation, or a failed outcome leaves
    /// search as it is.
    async fn commit_publication<T>(
        &self,
        context: &ChangeContext,
        prepared: PreparedPublication<'_, T>,
    ) -> Result<Committed<T>, Error> {
        let publication = match prepared {
            PreparedPublication::Replayed(value) => return Ok(Committed::unchanged(value)),
            PreparedPublication::Materialized(publication) => *publication,
        };
        #[cfg(test)]
        self.publication_observer
            .reached(PublicationPoint::TerminalAttempt)
            .await;
        let mut transaction = self.database.begin().await?;
        let published = self
            .publish_in_transaction(&mut transaction, context, publication)
            .await?;
        #[cfg(test)]
        let replayed = published.evidence == PublicationEvidence::Replayed;
        #[cfg(test)]
        if !replayed {
            self.publication_observer
                .reached(PublicationPoint::TerminalCommit)
                .await;
        }
        transaction.commit().await?;
        #[cfg(test)]
        if !replayed {
            self.publication_observer
                .reached(PublicationPoint::Committed)
                .await;
        }
        Ok(Committed::new(
            published.publication,
            match published.evidence {
                PublicationEvidence::Activated(activated) => SearchChange::Activated(activated),
                PublicationEvidence::Replayed
                | PublicationEvidence::ReusedActiveGeneration
                | PublicationEvidence::Failed => SearchChange::Unchanged,
            },
        ))
    }
}

impl ProviderModule {
    /// Inspects one terminal Provider regeneration Publication.
    ///
    /// # Errors
    ///
    /// Requires current owner inspection authority. An absent Publication or an
    /// owner mismatch returns [`Error::ProviderPublicationNotFound`].
    #[cfg(any(test, feature = "test-fixtures"))]
    pub async fn get_regeneration_publication(
        &self,
        actor: &AuthenticatedUser,
        owner: &WorkspaceId,
        request_id: &ManagementRequestId,
    ) -> Result<ProviderRegenerationPublication, Error> {
        let mut transaction = self.database.begin_read_snapshot().await?;
        self.check_owner_inspection_in_transaction(&mut transaction, actor, owner)
            .await?;
        let publication = repository::regeneration_publication_by_request_in_transaction(
            &mut transaction,
            owner,
            request_id,
        )
        .await?
        .filter(|publication| publication.request().owner() == owner)
        .ok_or(Error::ProviderPublicationNotFound)?;
        transaction.rollback().await?;
        Ok(publication)
    }

    /// Inspects one terminal Publication by management request identity.
    ///
    /// # Errors
    ///
    /// Requires current Workspace Owner authority. An absent Publication
    /// or one from another Workspace returns
    /// [`Error::ProviderPublicationNotFound`].
    #[cfg(any(test, feature = "test-fixtures"))]
    pub async fn get_publication(
        &self,
        actor: &AuthenticatedUser,
        workspace_id: &WorkspaceId,
        request_id: &ManagementRequestId,
    ) -> Result<ProviderPublication, Error> {
        let mut transaction = self.database.begin_read_snapshot().await?;
        let evidence = self
            .workspaces
            .check_in_transaction(
                &mut transaction,
                actor,
                workspace_id,
                WorkspaceAction::Inspect,
            )
            .await?;
        require_owner(&evidence)?;
        let publication = repository::publication_by_request_in_transaction(
            &mut transaction,
            workspace_id,
            request_id,
        )
        .await?
        .ok_or(Error::ProviderPublicationNotFound)?;
        if publication.request().workspace_id() != workspace_id {
            return Err(Error::ProviderPublicationNotFound);
        }
        transaction.rollback().await?;
        Ok(publication)
    }

    // Acquire write locks before any reads so later reads see the state they protect.
    // Administration allows archived Workspaces, and an absent Provider is only
    // rejected after checking replay: neither state invalidates a committed result.
    async fn lock_regeneration_in_transaction(
        &self,
        transaction: &mut coral_db::Transaction<'_>,
        actor: &AuthenticatedUser,
        request: &ProviderRegenerationRequest,
    ) -> Result<bool, Error> {
        let workspace_id = request.owner();
        {
            self.workspaces
                .check_administration_in_transaction(transaction, actor, workspace_id)
                .await?;
        }
        Ok(provider_repository::current_provider(
            transaction,
            request.owner(),
            provider_repository::ProviderKey::Id(request.provider_id()),
            coral_db::RowLock::Exclusive,
        )
        .await?
        .is_some())
    }

    #[expect(
        clippy::too_many_lines,
        reason = "Provider configuration and credential promotion remain one explicit creation decision"
    )]
    async fn apply_workspace_creation(
        &self,
        transaction: &mut Transaction<'_>,
        terminal: &TerminalContext<'_>,
        request: WorkspaceProviderPublicationRequest,
        materialized: MaterializationOutcome,
    ) -> Result<AppliedPublication, Error> {
        let TerminalContext {
            context, authority, ..
        } = *terminal;
        let provider_id = ProviderId::generate();
        let prepared = match access::prepare(
            transaction,
            request.workspace_id(),
            provider_id.clone(),
            request.call_root(),
            request.credential_route(),
        )
        .await?
        {
            access::PreparedProviderAccess::Ready(provider_access) => match materialized {
                MaterializationOutcome::Ready(prepared) => {
                    let contract = prepared.credential_contract();
                    match setup_credentials::decide(
                        transaction,
                        &credential_decision_context(context, terminal.started),
                        &request.workspace_id().clone(),
                        request.setup_id(),
                        request.credential_route(),
                        request.account_grant(),
                        &contract,
                    )
                    .await?
                    {
                        Ok(promotion) => Ok((prepared, provider_access, promotion)),
                        Err(diagnostic) => Err(diagnostic),
                    }
                }
                MaterializationOutcome::Rejected(diagnostic) => Err(diagnostic),
            },
            access::PreparedProviderAccess::CallRootConflict => Err(PublicationDiagnostic::stable(
                types::NAMESPACE_CONFLICT,
                "the requested Provider namespace is already in use",
            )),
        };
        let publication_id = ProviderPublicationId::generate();
        let (publication, evidence) = match prepared {
            Ok((prepared, provider_access, promotion)) => {
                let (provider, generation) = terminal
                    .publish_new_provider(
                        transaction,
                        provider_access,
                        request.workspace_id().clone(),
                        prepared,
                        &promotion,
                    )
                    .await?;
                if let setup_credentials::Promotion::Promote { row, .. } = promotion {
                    setup_credentials::promote(
                        transaction,
                        context,
                        setup_credentials::PromotionTarget {
                            owner: &request.workspace_id().clone(),
                            provider: provider.id(),
                            authority,
                            route: request.credential_route(),
                        },
                        &row,
                    )
                    .await?;
                }
                let evidence = PublicationEvidence::Activated(ActivatedGeneration::new(
                    request.workspace_id().clone(),
                    provider.id().clone(),
                    generation,
                    None,
                ));
                (
                    ProviderPublication::succeeded(
                        publication_id,
                        request,
                        provider,
                        context.occurred_at(),
                    ),
                    evidence,
                )
            }
            Err(diagnostic) => (
                ProviderPublication::failed(
                    publication_id,
                    request,
                    diagnostic,
                    context.occurred_at(),
                ),
                PublicationEvidence::Failed,
            ),
        };

        let changed_field_paths = if publication.outcome() == ProviderPublicationOutcome::Succeeded
        {
            &[
                "setup.state",
                "provider",
                "active_generation",
                "catalog",
                "provider_access",
            ]
        } else {
            TERMINAL_ONLY_FIELDS
        };
        Ok(AppliedPublication {
            terminal: Terminal::Workspace(publication),
            changed_field_paths,
            evidence,
        })
    }

    /// Loads what a regeneration decides from, plans it, then applies the plan.
    /// Nothing is written before the plan stands, so a refusal or a failed
    /// terminal result leaves the Provider as it was.
    async fn apply_regeneration(
        &self,
        transaction: &mut Transaction<'_>,
        terminal: &TerminalContext<'_>,
        request: ProviderRegenerationRequest,
        baseline: RegenerationBaseline,
        materialized: MaterializationOutcome,
    ) -> Result<AppliedPublication, Error> {
        let context = terminal.context;
        let publication_id = ProviderPublicationId::generate();
        let prepared = match materialized {
            MaterializationOutcome::Ready(prepared) => prepared,
            MaterializationOutcome::Rejected(diagnostic) => {
                return Ok(AppliedPublication::failed_regeneration(
                    publication_id,
                    request,
                    diagnostic,
                    context.occurred_at(),
                ));
            }
        };
        let same_catalog = prepared.display_name() == baseline.display_name.as_str()
            && prepared.fingerprint() == baseline.fingerprint;
        let active_contract =
            coral_catalog::credential_contract_in_transaction(transaction, &baseline.generation_id)
                .await?;
        let prepared = with_active_client(prepared, &active_contract)?;
        let replacement_contract = prepared.credential_contract();
        let access = crate::access::exact_in_transaction(
            transaction,
            request.owner(),
            request.provider_id(),
        )
        .await?
        .ok_or(Error::ProviderNotFound)?;
        let plan = regeneration::plan(regeneration::Facts {
            allows_incompatible_configuration: request.allows_incompatible_configuration(),
            account_setting: request.account_setting(),
            account_grant: request.account_grant().is_some(),
            current_route: access.credential_route(),
            active_contract: &active_contract,
            replacement_contract: &replacement_contract,
            same_catalog,
        })?;
        let grant = if plan.includes(Effect::ReplaceSharedAccount) {
            match setup_credentials::decide(
                transaction,
                &credential_decision_context(context, terminal.started),
                request.owner(),
                request.setup_id(),
                plan.route,
                request.account_grant(),
                &replacement_contract,
            )
            .await?
            {
                Ok(setup_credentials::Promotion::Promote { row, .. }) => Some(row),
                // The plan takes a grant only for the shared Account, which
                // the decision either promotes or refuses with a diagnostic.
                Ok(
                    setup_credentials::Promotion::Discard { .. }
                    | setup_credentials::Promotion::NotRequired,
                ) => return Err(Error::AccountRequired),
                Err(diagnostic) => {
                    return Ok(AppliedPublication::failed_regeneration(
                        publication_id,
                        request,
                        diagnostic,
                        context.occurred_at(),
                    ));
                }
            }
        } else {
            None
        };
        crate::account::oauth_client::require_oauth_application(&replacement_contract)?;
        crate::account::oauth_client::require_configured(
            transaction,
            request.owner(),
            request.setup_id(),
            &replacement_contract,
        )
        .await?;
        let display_name = ProviderDisplayName::parse(prepared.display_name())?;
        let activated = self
            .write_regeneration(
                transaction,
                terminal,
                &RegenerationTarget {
                    access: &access,
                    active_generation: &baseline.generation_id,
                    setup: request.setup_id(),
                },
                &plan,
                Replacement {
                    prepared,
                    display_name,
                    grant,
                },
            )
            .await?;
        Ok(AppliedPublication::regenerated(
            publication_id,
            request,
            activated,
            context.occurred_at(),
        ))
    }

    /// Writes an accepted plan's effects, in this order. Every rule about what
    /// a regeneration changes is in [`regeneration::plan`]. Two facts are known
    /// only here: whether another writer moved the active Generation, and
    /// whether the Setup held an application secret to promote. An error here
    /// comes after earlier writes, so the caller never commits past one.
    async fn write_regeneration(
        &self,
        transaction: &mut Transaction<'_>,
        terminal: &TerminalContext<'_>,
        target: &RegenerationTarget<'_>,
        plan: &regeneration::Plan,
        replacement: Replacement,
    ) -> Result<Option<ActivatedGeneration>, Error> {
        let context = terminal.context;
        let (owner, provider) = (target.access.workspace_id(), target.access.id());
        let active_generation = target.active_generation;
        let activated = if plan.includes(Effect::ActivateGeneration) {
            let generation_id = coral_catalog::publish_generation_in_transaction(
                transaction,
                terminal.setup_input,
                terminal
                    .current_setup
                    .setup
                    .input_digest()
                    .ok_or(Error::ProviderSetupNotReady)?,
                replacement.prepared,
                context.occurred_at(),
            )
            .await?;
            if !provider_repository::activate_generation(
                transaction,
                owner,
                provider,
                active_generation,
                &generation_id,
                &replacement.display_name,
            )
            .await?
            {
                return Err(Error::ProviderChangedDuringPublication);
            }
            Some(ActivatedGeneration::new(
                owner.clone(),
                provider.clone(),
                generation_id,
                Some(active_generation.clone()),
            ))
        } else {
            None
        };
        if plan.includes(Effect::ChangeRoute) {
            change_credential_route(transaction, terminal, target.access, plan.route).await?;
        }
        if let Some(row) = &replacement.grant {
            setup_credentials::replace_shared(
                transaction,
                context,
                setup_credentials::PromotionTarget {
                    owner,
                    provider,
                    authority: terminal.authority,
                    route: plan.route,
                },
                row,
            )
            .await?;
        }
        if plan.includes(Effect::CancelAuthorizations) {
            crate::account::cancel_obsolete_authorizations(
                transaction,
                context,
                owner,
                provider,
                terminal.authority,
            )
            .await?;
        }
        if plan.includes(Effect::DropClientSecret) {
            crate::account::oauth_client_secret_repository::delete(
                transaction,
                owner,
                &crate::account::oauth_client_secret_repository::Target::Provider(provider),
            )
            .await?;
        }
        // A secret the Setup holds for the application always follows it to
        // the Provider, and repairs a recorded application failure as a new
        // contract does.
        let promoted_secret = crate::account::oauth_client_secret_repository::promote(
            transaction,
            owner,
            target.setup,
            provider,
        )
        .await?;
        if promoted_secret || plan.includes(Effect::ClearClientFailure) {
            provider_repository::set_oauth_client_failure(transaction, owner, provider, None)
                .await?;
        }
        Ok(activated)
    }
}

/// The Provider one regeneration replaces, as its terminal transaction holds
/// it, and the Setup that replaces it.
struct RegenerationTarget<'a> {
    access: &'a crate::ProviderAccess,
    active_generation: &'a coral_catalog::ProviderGenerationId,
    setup: &'a ProviderSetupId,
}

/// What an accepted regeneration puts in the Provider's place.
struct Replacement {
    prepared: coral_catalog::PreparedProviderCatalog,
    display_name: ProviderDisplayName,
    /// The reviewed Setup grant that replaces the shared Account.
    grant: Option<Box<setup_credentials::PromotableGrant>>,
}

/// Moves the Provider to `route`: disconnects the Accounts connected under
/// the old route, advances the account setting's version, and records the
/// change.
async fn change_credential_route(
    transaction: &mut Transaction<'_>,
    terminal: &TerminalContext<'_>,
    access: &crate::ProviderAccess,
    route: crate::CredentialRoute,
) -> Result<(), Error> {
    let context = terminal.context;
    let (owner, provider) = (access.workspace_id(), access.id());
    crate::account::update::retire_old_setting(transaction, context, access, terminal.authority)
        .await?;
    access::update_credential_route(transaction, access, route).await?;
    let current = provider_repository::current_provider(
        transaction,
        owner,
        provider_repository::ProviderKey::Id(provider),
        coral_db::RowLock::None,
    )
    .await?
    .ok_or(Error::ProviderNotFound)?;
    provider_repository::advance_provider_version(
        transaction,
        owner,
        provider,
        current.provider.version(),
    )
    .await?;
    provider_repository::insert_lifecycle_event(
        transaction,
        provider_repository::NewLifecycleEvent {
            workspace_id: Some(owner),
            actor: LifecycleActor::User {
                user_id: context.actor().user_id().clone(),
                authority_source: terminal.authority,
            },
            action: LifecycleAction::ProviderCredentialRouteChanged,
            target_id: &provider.to_string(),
            outcome: LifecycleOutcome::Accepted,
            changed_field_paths: &["credential_route", "account_setting_version"],
            occurred_at: context.occurred_at(),
            trace_id: context.trace_id(),
        },
    )
    .await
}

/// Stamps the discovery application's policy independently of account retention.
/// Discarding an account grant must not discard its Provider application settings.
fn with_setup_client(
    prepared: coral_catalog::PreparedProviderCatalog,
    promotion: &setup_credentials::Promotion,
) -> Result<coral_catalog::PreparedProviderCatalog, Error> {
    match promotion {
        setup_credentials::Promotion::Promote {
            client: Some(policy),
            ..
        }
        | setup_credentials::Promotion::Discard {
            client: Some(policy),
        } => Ok(prepared.with_oauth_client(policy)?),
        setup_credentials::Promotion::Promote { client: None, .. }
        | setup_credentials::Promotion::Discard { client: None }
        | setup_credentials::Promotion::NotRequired => Ok(prepared),
    }
}

/// Regeneration keeps the client ownership the active Generation promoted: an
/// OpenAPI document declares its OAuth flow but never the client, so a
/// replacement whose contract differs only by that client stays compatible.
fn with_active_client(
    prepared: coral_catalog::PreparedProviderCatalog,
    active: &coral_catalog::ProviderCredentialContract,
) -> Result<coral_catalog::PreparedProviderCatalog, Error> {
    let replacement = prepared.credential_contract();
    if replacement.oauth_client().is_some()
        || !matches!(
            replacement.authentication(),
            AuthenticationConfiguration::OAuthAuthorizationCode { .. }
        )
    {
        return Ok(prepared);
    }
    match active.oauth_client() {
        Some(policy) => Ok(prepared.with_oauth_client(policy)?),
        _ => Ok(prepared),
    }
}
