//! Current Workspace authority and exact Provider inspection.
use std::collections::BTreeMap;

use crate::{
    Error, Provider, ProviderCallRoot, ProviderId, ProviderModule, ProviderNamespace, repository,
};
use coral_catalog::{
    AuthenticationConfiguration, CredentialField, ProviderConfiguration, ServerSelection, ToolKey,
    ToolSummary,
};
use coral_workspace::AuthenticatedUser;
use coral_workspace::WorkspaceAction;
use coral_workspace::WorkspaceEvidence;
use coral_workspace::WorkspaceId;
use coral_workspace::WorkspaceRole;

/// Owner-only source provenance, without descriptors or credential material.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderSource {
    /// Latest successfully published source URL; absent for an uploaded document.
    pub url: Option<String>,
    /// Protocol of the current published input.
    pub kind: crate::ProviderSetupInputKind,
}

/// One Provider and its Provider Configuration, as an Owner reads it. An OAuth
/// application's secret and every Provider Account's credentials are stored
/// apart, so it holds neither. A fixed credential part keeps its value, which
/// a result for a Program must leave out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderWithConfiguration {
    /// The Provider, with its state, display name and Credential Route.
    pub provider: Provider,
    /// Where it was last published from.
    pub source: ProviderSource,
    /// A server per server declaration.
    pub servers: BTreeMap<String, ServerSelection>,
    /// The authentication method, with the OAuth application in use.
    pub authentication: AuthenticationConfiguration,
    /// Non-secret headers sent with every request.
    pub request_headers: BTreeMap<String, String>,
    /// The values a person enters when they sign in.
    pub credential_fields: BTreeMap<String, CredentialField>,
}

impl ProviderWithConfiguration {
    /// The Provider Configuration, with the Provider's display name.
    #[must_use]
    pub fn configuration(&self) -> ProviderConfiguration {
        ProviderConfiguration {
            display_name: self.provider.display_name().to_owned(),
            servers: self.servers.clone(),
            authentication: Some(self.authentication.clone()),
            request_headers: self.request_headers.clone(),
            credential_fields: self.credential_fields.clone(),
        }
    }
}

impl ProviderModule {
    /// Reads the Provider Configuration of the Provider at `namespace`, in any
    /// state, under current Owner authority.
    ///
    /// # Errors
    /// Returns current Owner authority, [`Error::ProviderNotFound`] when no
    /// Provider in the Workspace holds `namespace`, or persistence or
    /// corrupt-evidence failures.
    pub async fn inspect_provider_configuration(
        &self,
        actor: &AuthenticatedUser,
        workspace: &WorkspaceId,
        namespace: &ProviderNamespace,
    ) -> Result<ProviderWithConfiguration, Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        self.check_owner_inspection_in_transaction(&mut tx, actor, workspace)
            .await?;
        let active = repository::current_provider(
            &mut tx,
            workspace,
            repository::ProviderKey::CallRoot(&ProviderCallRoot::Owner(namespace.clone())),
            coral_db::RowLock::None,
        )
        .await?
        .ok_or(Error::ProviderNotFound)?;
        let configuration =
            crate::configuration::current_configuration_in_transaction(&mut tx, &active).await?;
        // Publication requires a confirmed method, so every Generation retains one.
        let Some(ProviderConfiguration {
            authentication: Some(authentication),
            servers,
            request_headers,
            credential_fields,
            ..
        }) = configuration
        else {
            return Err(Error::CorruptData(
                "a published Provider has no confirmed configuration".into(),
            ));
        };
        let kind =
            coral_catalog::setup_input_kind_in_transaction(&mut tx, &active.generation_id).await?;
        tx.rollback().await?;
        Ok(ProviderWithConfiguration {
            provider: active.provider,
            source: ProviderSource {
                url: active.source_url,
                kind,
            },
            servers,
            authentication,
            request_headers,
            credential_fields,
        })
    }

    /// Inspects the saved source for one exact Provider under current Owner authority.
    ///
    /// # Errors
    /// Returns current Owner authority, missing Provider, or persistence failures, and
    /// [`Error::BuiltinProviderManaged`] for the Built-in Provider, whose catalog Coral
    /// defines without a source.
    pub async fn inspect_provider_source(
        &self,
        actor: &AuthenticatedUser,
        workspace: &WorkspaceId,
        provider: &ProviderId,
    ) -> Result<ProviderSource, Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        self.check_owner_inspection_in_transaction(&mut tx, actor, workspace)
            .await?;
        let stored = repository::current_provider(
            &mut tx,
            workspace,
            repository::ProviderKey::Id(provider),
            coral_db::RowLock::None,
        )
        .await?
        .ok_or(Error::ProviderNotFound)?;
        match stored.provider.call_root() {
            ProviderCallRoot::Owner(_) => {}
            ProviderCallRoot::Builtin | ProviderCallRoot::Private | ProviderCallRoot::Shared => {
                return Err(Error::BuiltinProviderManaged);
            }
        }
        let kind =
            coral_catalog::setup_input_kind_in_transaction(&mut tx, &stored.generation_id).await?;
        tx.rollback().await?;
        Ok(ProviderSource {
            url: stored.source_url,
            kind,
        })
    }

    /// Names the Active Providers an Owner added to each of `workspaces` that
    /// `actor` may inspect, alphabetically ignoring case, for display. Every
    /// Principal reaches such a Provider, so no per-Provider check applies; the
    /// Built-in Provider is left out. A Workspace `actor` cannot inspect is
    /// absent from the result; one without such Providers maps to no names.
    ///
    /// # Errors
    /// Returns persistence or corrupt-data failures.
    pub async fn active_provider_names(
        &self,
        actor: &AuthenticatedUser,
        workspaces: &[WorkspaceId],
    ) -> Result<BTreeMap<WorkspaceId, Vec<String>>, Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        let mut names = BTreeMap::new();
        for workspace in workspaces {
            match self.management_authority(&mut tx, actor, workspace).await {
                Ok(_evidence) => {
                    names.insert(workspace.clone(), Vec::new());
                }
                Err(error)
                    if error
                        .workspace_refusal()
                        .is_some_and(coral_workspace::AuthorityRefusal::denies_access) => {}
                Err(error) => return Err(error),
            }
        }
        let inspectable = names.keys().cloned().collect::<Vec<_>>();
        for (workspace, name) in
            repository::active_added_provider_names(&mut tx, &inspectable).await?
        {
            if let Some(listed) = names.get_mut(&workspace) {
                listed.push(name);
            }
        }
        tx.rollback().await?;
        for listed in names.values_mut() {
            listed.sort_by_cached_key(|name| (name.to_lowercase(), name.clone()));
        }
        Ok(names)
    }

    /// Lists every Workspace Provider that `actor` reaches, in any state and in
    /// creation order, with what each offers `actor`, in the caller's read
    /// snapshot. The Built-in Provider, created with the Workspace, comes first.
    ///
    /// # Errors
    /// Returns current Workspace authority, persistence, or corrupt-evidence failures.
    pub async fn published_providers_in_snapshot(
        &self,
        tx: &mut coral_db::Transaction<'_>,
        actor: &coral_workspace::AuthenticatedPrincipal,
        workspace: &WorkspaceId,
        now: coral_db::UnixNanos,
    ) -> Result<Vec<crate::PublishedProvider>, Error> {
        let role = self
            .workspaces
            .check_principal_inspection_in_snapshot(tx, actor, workspace, now)
            .await?
            .effective_user_role();
        let providers = crate::listed_providers(tx, workspace, None).await?;
        let mut published = Vec::with_capacity(providers.len());
        for active in providers {
            if !crate::reach::reaches_provider_in_transaction(
                tx,
                active.provider.call_root(),
                &active.generation_id,
                role,
            )
            .await?
            {
                continue;
            }
            published.push(
                crate::program_setup::published_active_provider_in_transaction(
                    tx,
                    active,
                    actor.principal(),
                    role,
                )
                .await?,
            );
        }
        Ok(published)
    }

    /// Lists every Workspace Provider that `actor` reaches at `now` in a read
    /// snapshot.
    ///
    /// # Errors
    /// Returns current Workspace authority, persistence, or corrupt-evidence failures.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub async fn published_providers(
        &self,
        actor: &coral_workspace::AuthenticatedPrincipal,
        workspace: &WorkspaceId,
        now: coral_db::UnixNanos,
    ) -> Result<Vec<crate::PublishedProvider>, Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        let published = self
            .published_providers_in_snapshot(&mut tx, actor, workspace, now)
            .await;
        tx.rollback().await?;
        published
    }

    /// Returns the Workspace's Built-in Provider id in a read snapshot.
    ///
    /// # Errors
    /// Returns a persistence or corrupt-data failure.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub async fn builtin_provider(
        &self,
        workspace: &WorkspaceId,
    ) -> Result<Option<ProviderId>, Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        let builtin = crate::builtin_provider_in_transaction(&mut tx, workspace).await;
        tx.rollback().await?;
        builtin
    }

    /// Whether a Provider in this Workspace already uses `namespace`, so a
    /// Publication under it would fail with a namespace conflict.
    ///
    /// # Errors
    /// Returns current Workspace authority or persistence failures.
    pub(crate) async fn namespace_in_use(
        &self,
        actor: &AuthenticatedUser,
        workspace: &WorkspaceId,
        namespace: &crate::ProviderNamespace,
    ) -> Result<bool, Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        self.management_authority(&mut tx, actor, workspace).await?;
        let in_use = crate::access::call_root_exists(
            &mut tx,
            workspace,
            &crate::ProviderCallRoot::Owner(namespace.clone()),
        )
        .await?;
        tx.rollback().await?;
        Ok(in_use)
    }

    /// Inspects one Provider, concealing other Workspaces, and a Provider
    /// whose Tools `actor` does not reach, as absent.
    ///
    /// # Errors
    /// Returns current Workspace authority, missing Provider or persistence failures.
    pub async fn inspect_provider(
        &self,
        actor: &AuthenticatedUser,
        workspace: &WorkspaceId,
        provider: &ProviderId,
    ) -> Result<Provider, Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        let (stored, _role) = self
            .inspected_provider(&mut tx, actor, workspace, provider)
            .await?;
        tx.rollback().await?;
        Ok(stored.provider)
    }
    /// Returns the Workspace's Provider for Tools of `kind`, the Private or
    /// the Shared Provider, which every User who inspects the Workspace
    /// inspects: coral-tools decides which of its Tools each one sees.
    ///
    /// # Errors
    /// Returns current Workspace authority or persistence failures, and
    /// [`Error::ProviderNotFound`] for a Workspace Coral has not yet given one.
    pub async fn inspect_authored_tool_provider(
        &self,
        actor: &AuthenticatedUser,
        workspace: &WorkspaceId,
        kind: coral_catalog::AuthoredToolKind,
    ) -> Result<Provider, Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        self.management_authority(&mut tx, actor, workspace).await?;
        let provider = crate::authored_tool_provider_in_transaction(&mut tx, workspace, kind)
            .await?
            .ok_or(Error::ProviderNotFound)?;
        tx.rollback().await?;
        Ok(provider)
    }

    /// Reads the icon of one Provider that `actor` may inspect; none when
    /// it has no uploaded icon.
    ///
    /// # Errors
    /// Returns current Workspace authority, missing Provider or persistence
    /// failures.
    pub async fn inspect_provider_icon(
        &self,
        actor: &AuthenticatedUser,
        workspace: &WorkspaceId,
        provider: &ProviderId,
    ) -> Result<Option<crate::ProviderIcon>, Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        self.inspected_provider(&mut tx, actor, workspace, provider)
            .await?;
        let icon = repository::provider_icon(&mut tx, workspace, provider).await?;
        tx.rollback().await?;
        Ok(icon)
    }
    /// Reads one page of the current catalog without exposing private
    /// execution bindings. It leaves out each Tool `actor` does not reach.
    ///
    /// # Errors
    /// Returns current Workspace authority, missing Provider, an invalid page
    /// size, or catalog persistence failures.
    pub async fn inspect_catalog_page(
        &self,
        actor: &AuthenticatedUser,
        workspace: &WorkspaceId,
        provider: &ProviderId,
        request: &coral_db::PageRequest<ToolKey>,
    ) -> Result<coral_db::Page<ToolSummary, ToolKey>, Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        let (stored, role) = self
            .inspected_provider(&mut tx, actor, workspace, provider)
            .await?;
        let call_root = stored.provider.call_root();
        let page_size = request.size.get();
        // Read on past each Tool left out, so a full page still carries
        // its one lookahead row.
        let lookahead = usize::try_from(page_size).unwrap_or(usize::MAX);
        let mut tools = Vec::new();
        let mut after = request.after.clone();
        loop {
            let page = coral_catalog::tool_summaries_in_transaction(
                &mut tx,
                &stored.generation_id,
                after.as_ref(),
                page_size,
            )
            .await?;
            let exhausted = page.len() <= lookahead;
            after = page.last().map(|tool| tool.key.clone());
            tools.extend(
                page.into_iter()
                    .filter(|tool| crate::reaches(call_root, &tool.key, Some(role))),
            );
            if exhausted || tools.len() > lookahead {
                break;
            }
        }
        tools.truncate(lookahead.saturating_add(1));
        tx.rollback().await?;
        Ok(coral_db::Page::from_lookahead(
            tools,
            request.size,
            |tool| tool.key.clone(),
        ))
    }
    /// Reads one Tool of the current catalog by its Tool-relative Call Path,
    /// without exposing private execution bindings.
    ///
    /// # Errors
    /// Returns current Workspace authority, a missing Provider, a Tool that
    /// `actor` does not reach or that does not exist as [`Error::ToolNotFound`],
    /// or catalog persistence failures.
    pub async fn inspect_tool_summary(
        &self,
        actor: &AuthenticatedUser,
        workspace: &WorkspaceId,
        provider: &ProviderId,
        relative_path: &str,
    ) -> Result<ToolSummary, Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        let (stored, role) = self
            .inspected_provider(&mut tx, actor, workspace, provider)
            .await?;
        let tool = coral_catalog::tool_summary_by_relative_path_in_transaction(
            &mut tx,
            &stored.generation_id,
            relative_path,
        )
        .await?
        .filter(|tool| crate::reaches(stored.provider.call_root(), &tool.key, Some(role)))
        .ok_or(Error::ToolNotFound)?;
        tx.rollback().await?;
        Ok(tool)
    }
    pub(super) async fn management_authority(
        &self,
        tx: &mut coral_db::Transaction<'_>,
        actor: &AuthenticatedUser,
        workspace: &WorkspaceId,
    ) -> Result<WorkspaceEvidence, Error> {
        Ok(self
            .workspaces
            .check_in_transaction(tx, actor, workspace, WorkspaceAction::Inspect)
            .await?)
    }

    /// Loads one Provider that `actor` may inspect, with the role it inspects
    /// under; anything else is absent.
    async fn inspected_provider(
        &self,
        tx: &mut coral_db::Transaction<'_>,
        actor: &AuthenticatedUser,
        workspace: &WorkspaceId,
        provider: &ProviderId,
    ) -> Result<(repository::ProviderWithActiveGeneration, WorkspaceRole), Error> {
        let evidence = self.management_authority(tx, actor, workspace).await?;
        let stored = crate::inspected_provider_in_transaction(tx, &evidence, provider).await?;
        Ok((stored, evidence.effective_role()))
    }
}

impl ProviderModule {
    /// Replaces the icon of the Provider that the caller read at `if_match`
    /// or, with `None`, removes it, in its own transaction. The same icon, or
    /// removing an absent one, writes nothing. Search indexes no icon, so the
    /// change hands it nothing.
    ///
    /// # Errors
    /// Requires current owner authority and an exact Provider that an Owner
    /// added. Returns [`Error::EtagMismatch`] for a Provider that changed
    /// since.
    pub async fn set_provider_icon(
        &self,
        context: &coral_workspace::ChangeContext,
        workspace: &WorkspaceId,
        id: &ProviderId,
        if_match: &coral_workspace::IfMatch,
        icon: Option<crate::ProviderIcon>,
    ) -> Result<Provider, Error> {
        let mut tx = self.database.begin().await?;
        let held = self
            .hold_for_change(
                &mut tx,
                context,
                workspace,
                id,
                crate::change::GuardedChange::SetIcon,
                if_match,
            )
            .await?;
        if held.current.provider.icon_digest() == icon.as_ref().map(crate::ProviderIcon::digest) {
            tx.rollback().await?;
            return Ok(held.current.provider);
        }
        repository::update_icon(&mut tx, &held.current.provider, icon.as_ref()).await?;
        held.record(
            &mut tx,
            context,
            crate::LifecycleAction::ProviderUpdated,
            &["icon"],
        )
        .await?;
        let updated = repository::current_provider(
            &mut tx,
            workspace,
            repository::ProviderKey::Id(id),
            coral_db::RowLock::None,
        )
        .await?
        .ok_or(Error::ProviderNotFound)?
        .provider;
        tx.commit().await?;
        Ok(updated)
    }

    /// Changes the safe display metadata of the Provider that the caller
    /// read at `if_match`, in its own transaction, retaining identity,
    /// namespace, route and policy. An unchanged display name writes nothing.
    ///
    /// # Errors
    /// Requires current owner authority and an exact Provider. Returns
    /// [`Error::EtagMismatch`] for a Provider that changed since.
    pub async fn rename_provider(
        &self,
        context: &coral_workspace::ChangeContext,
        workspace: &WorkspaceId,
        id: &ProviderId,
        if_match: &coral_workspace::IfMatch,
        display_name: crate::ProviderDisplayName,
    ) -> Result<crate::Committed<Provider>, Error> {
        let mut tx = self.database.begin().await?;
        let held = self
            .hold_for_change(
                &mut tx,
                context,
                workspace,
                id,
                crate::change::GuardedChange::Rename,
                if_match,
            )
            .await?;
        if held.current.provider.display_name() == display_name.as_str() {
            tx.rollback().await?;
            return Ok(crate::Committed::unchanged(held.current.provider));
        }
        repository::update_display_name(&mut tx, &held.current.provider, &display_name).await?;
        held.record(
            &mut tx,
            context,
            crate::LifecycleAction::ProviderUpdated,
            &["display_name"],
        )
        .await?;
        let updated = repository::current_provider(
            &mut tx,
            workspace,
            repository::ProviderKey::Id(id),
            coral_db::RowLock::None,
        )
        .await?
        .ok_or(Error::ProviderNotFound)?
        .provider;
        tx.commit().await?;
        Ok(crate::Committed::new(
            updated,
            crate::SearchChange::Refreshed {
                workspace: workspace.clone(),
                provider: id.clone(),
            },
        ))
    }
}
