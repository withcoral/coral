//! The read side of Universal Search: one [`EntityRetriever`] per Search
//! Entity kind, the sibling of the indexer that writes the same rows.
//!
//! A retriever applies its owners' visibility rules once per request, puts
//! the answer into its ranked statement over the search-owned table, and
//! hands the engine its window in rank order, each Entity marked strong or
//! weak by the retriever's own rule, and with its distance from the query
//! when its vector list holds it. When the request carries the query's
//! vector, the query has a word to rank, and some of what the caller may
//! search is in the index, the retriever also runs a vector query with its
//! own visibility rules and merges the two lists ([`vector_list`]). It
//! hydrates and describes the Entities of its kind. Every method joins the
//! caller's read snapshot and opens no connection of its own.

pub(crate) mod authored_tools;
pub(crate) mod plan;
mod repository;
pub(crate) mod tools;
pub(crate) mod vector_list;

pub(crate) use repository::{abandon_query, begin_query, end_query};
pub(crate) use vector_list::{Distance, LexicalReason, Semantic};

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use coral_catalog::AuthoredToolKind;
use coral_db::Transaction;
use coral_policy::ExactToolRules;
use coral_provider::ActiveProvider;
use coral_tools::AuthoredToolSearchMaterial;
use coral_workspace::{AuthenticatedPrincipal, PrincipalWorkspaceEvidence, WorkspaceId};

use crate::suggestion::SuggestionPath;
use crate::{
    CallPath, EntityKind, Error, ExactAuthoringDescription, ProviderCallRoot, ProviderFilter,
    RetrieverCoverage, SearchHit,
};

/// The request one retriever call serves: who asks, and in which Workspace.
#[derive(Clone, Copy)]
pub(crate) struct RequestContext<'a> {
    pub(crate) actor: &'a AuthenticatedPrincipal,
    /// The caller's Workspace authority, checked once for this request.
    pub(crate) authority: &'a PrincipalWorkspaceEvidence,
    pub(crate) workspace_id: &'a WorkspaceId,
}

/// One ranked or listed Search Entity. The payload is the hydration handle
/// of the retriever that produced it; the engine reads only the Call Path.
#[derive(Clone)]
pub(crate) enum EntityRef {
    Tool(ToolRef),
    AuthoredTool(AuthoredToolRef),
}

/// A Tool of a Provider's active Generation, with what hydration needs:
/// the Provider as the visibility step read it, the Tool Key, and the
/// Workspace's exact rules, loaded once per request.
#[derive(Clone)]
pub(crate) struct ToolRef {
    provider: Arc<ActiveProvider>,
    tool_key: coral_catalog::ToolKey,
    rules: Arc<ExactToolRules>,
    call_path: CallPath,
}

/// An Authored Tool the requesting Principal can discover, one of its own
/// Private Tools or a Shared Tool of the Workspace.
#[derive(Clone)]
pub(crate) struct AuthoredToolRef {
    material: AuthoredToolSearchMaterial,
    call_path: CallPath,
}

impl EntityRef {
    pub(crate) const fn call_path(&self) -> &CallPath {
        match self {
            Self::Tool(tool) => &tool.call_path,
            Self::AuthoredTool(tool) => &tool.call_path,
        }
    }
}

/// Every Entity of one kind the Principal may see, and how many units they
/// come from: Providers for Tools, and each Private or Shared Tool for
/// itself.
pub(crate) struct Listing {
    pub(crate) entities: Vec<EntityRef>,
    pub(crate) units: usize,
}

/// What one retriever's `query` asks: the engine's normalized terms, the
/// query's vector, the Provider Call Root filter, and the window size.
pub(crate) struct QueryRequest<'a> {
    pub(crate) terms: &'a [String],
    /// The query's vector, embedded once for every retriever, or why there
    /// is none.
    pub(crate) vector: Result<&'a [f32], LexicalReason>,
    pub(crate) provider_filter: &'a ProviderFilter,
    pub(crate) window: usize,
}

/// One retriever's answer to a query: the window in rank order and its
/// coverage. The state follows from the coverage.
pub(crate) struct Answer {
    pub(crate) window: Vec<WindowEntry>,
    pub(crate) coverage: RetrieverCoverage,
    /// Whether the window merged a vector list; `None` for a retriever
    /// that keeps no vectors.
    pub(crate) semantic: Option<Semantic>,
    /// The distances of the retriever's vector list, nearest first, as the
    /// list stood before the merge cut it to the window: the window can lose
    /// the nearest entries. Empty without a vector list.
    pub(crate) vector_distances: Vec<Distance>,
}

/// One Entity of a ranked window and its mark. A retriever marks an Entity
/// strong when, by its own rule and over its own signals, the Entity plainly
/// answers the query, and weak otherwise; the rerank step can change the mark
/// of an Authored Tool. Scores stay in the retriever, since they do not
/// compare across kinds.
pub(crate) struct WindowEntry {
    pub(crate) entity: EntityRef,
    pub(crate) mark: Mark,
    /// The Entity's distance from the query when its retriever's vector
    /// list holds it.
    pub(crate) distance: Option<Distance>,
    /// A rare content word of the query starts a word of the Entity's path.
    /// The Authored Tool retriever sets it for a weak entry; the rerank step
    /// decides whether it makes the entry strong. Always false for a
    /// Provider Tool.
    pub(crate) rare_path_word: bool,
}

/// Where the engine puts a window entry: every strong entry of every window
/// before every weak one, and every weak one before every last one, each
/// group by position.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Mark {
    /// The Entity plainly answers the query.
    Strong,
    /// The Entity matched the query, and no rule makes it strong.
    Weak,
    /// An Authored Tool that no rule makes strong. Only the rerank step
    /// gives this mark.
    Last,
}

impl Mark {
    /// A retriever's mark: strong when its own rule holds, weak otherwise.
    pub(crate) const fn of(strong: bool) -> Self {
        if strong { Self::Strong } else { Self::Weak }
    }
}

/// Why a retriever could not answer.
#[derive(Debug, thiserror::Error)]
pub(crate) enum QueryError {
    /// This retriever's ranked statement failed. The engine reports `error`
    /// for it and keeps the other retrievers' results.
    #[error("the retriever's ranked statement failed")]
    Retriever(#[source] RetrievalError),
    /// A shared read failed, such as an owner's visibility read, or the
    /// request names a Provider the caller cannot search. The request fails.
    #[error(transparent)]
    Shared(#[from] Error),
}

/// Why a retriever's own read of the search-owned tables failed.
#[derive(Debug, thiserror::Error)]
pub(crate) enum RetrievalError {
    /// The statement failed.
    #[error(transparent)]
    Database(#[from] coral_db::Error),
    /// A search-owned row holds a value its column does not admit.
    #[error("corrupt search index: {0}")]
    Corrupt(&'static str),
}

impl RetrievalError {
    /// The error's stable kind, for an event's `error.type`: a bounded
    /// code that never carries the error's text.
    pub(crate) const fn code(&self) -> &'static str {
        match self {
            Self::Database { .. } => "database",
            Self::Corrupt { .. } => "corrupt",
        }
    }
}

impl QueryError {
    /// A failed read of the search-owned tables: this retriever's error.
    pub(crate) fn retrieval(error: impl Into<RetrievalError>) -> Self {
        Self::Retriever(error.into())
    }
}

/// What hydrating one ranked or listed Entity gives.
pub(crate) enum Hydrated {
    /// The page item. A ranked Entity stays a hit even when its current
    /// material no longer holds the query's words (the index row is stale).
    Hit(Box<SearchHit>),
    /// The Entity leaves the page: it vanished, or policy disables it now.
    /// The page goes on.
    Dropped,
    /// The Entity's authoritative material cannot be read. The page goes on;
    /// a page whose every candidate is unreadable is unavailable.
    Unreadable,
}

/// The owners' answers that every retriever call of one request shares: the
/// Workspace's exact rules, its Active Providers and which of them the caller
/// discovers, and the Authored Tools the caller can call. Each is read at most
/// once. It holds for one read snapshot and one [`RequestContext`] only.
#[derive(Default)]
pub(crate) struct RequestCache {
    rules: Option<Arc<ExactToolRules>>,
    active_providers: Option<Arc<[Arc<ActiveProvider>]>>,
    discoverable: HashMap<ProviderCallRoot, bool>,
    authored_providers: HashMap<AuthoredToolKind, Option<Arc<coral_provider::Provider>>>,
    authored_tools: HashMap<AuthoredToolKind, Arc<[AuthoredToolSearchMaterial]>>,
    suggestion_paths: HashMap<ProviderCallRoot, Option<Arc<[SuggestionPath]>>>,
}

impl RequestCache {
    /// The Workspace's exact Tool policy rules.
    pub(crate) async fn rules(
        &mut self,
        transaction: &mut Transaction<'_>,
        workspace_id: &WorkspaceId,
    ) -> Result<Arc<ExactToolRules>, Error> {
        if let Some(rules) = &self.rules {
            return Ok(Arc::clone(rules));
        }
        let rules = Arc::new(
            coral_policy::exact_tool_rules_in_transaction(transaction, workspace_id).await?,
        );
        self.rules = Some(Arc::clone(&rules));
        Ok(rules)
    }

    /// The Workspace's Active Providers that are ready for the caller, cut to
    /// the Call Root filter. Checks only the Providers the filter names. Reads
    /// no Tool catalog, apart from the Built-in Provider's Tool identities
    /// that reach is decided on.
    pub(crate) async fn visible_providers(
        &mut self,
        transaction: &mut Transaction<'_>,
        context: RequestContext<'_>,
        provider_filter: &ProviderFilter,
    ) -> Result<Vec<Arc<ActiveProvider>>, Error> {
        let mut visible = Vec::new();
        for provider in self
            .active_providers(transaction, context.workspace_id)
            .await?
            .iter()
        {
            let call_root = provider.provider().call_root();
            if !provider_filter.admits(call_root) {
                continue;
            }
            let discoverable = if let Some(known) = self.discoverable.get(call_root) {
                *known
            } else {
                // Boxed: the check's future is large, and every caller of the
                // cache would hold it.
                let discoverable = Box::pin(coral_provider::account::discoverable_in_transaction(
                    transaction,
                    provider,
                    context.actor.principal(),
                    context.authority,
                ))
                .await?;
                self.discoverable.insert(call_root.clone(), discoverable);
                discoverable
            };
            if discoverable {
                visible.push(Arc::clone(provider));
            }
        }
        Ok(visible)
    }

    /// The Active Provider at `call_root`, when it is ready for the caller.
    pub(crate) async fn visible_provider(
        &mut self,
        transaction: &mut Transaction<'_>,
        context: RequestContext<'_>,
        call_root: &ProviderCallRoot,
    ) -> Result<Option<Arc<ActiveProvider>>, Error> {
        Ok(self
            .visible_providers(transaction, context, &ProviderFilter::one(call_root))
            .await?
            .into_iter()
            .next())
    }

    async fn active_providers(
        &mut self,
        transaction: &mut Transaction<'_>,
        workspace_id: &WorkspaceId,
    ) -> Result<Arc<[Arc<ActiveProvider>]>, Error> {
        if let Some(providers) = &self.active_providers {
            return Ok(Arc::clone(providers));
        }
        let providers = coral_provider::active_providers_in_transaction(transaction, workspace_id)
            .await?
            .into_iter()
            .map(Arc::new)
            .collect::<Arc<[_]>>();
        self.active_providers = Some(Arc::clone(&providers));
        Ok(providers)
    }

    /// The Workspace's Provider of the Authored Tools of `kind`, `None` while
    /// an Owner disables it.
    pub(crate) async fn authored_provider(
        &mut self,
        transaction: &mut Transaction<'_>,
        workspace_id: &WorkspaceId,
        kind: AuthoredToolKind,
    ) -> Result<Option<Arc<coral_provider::Provider>>, Error> {
        if let Some(provider) = self.authored_providers.get(&kind) {
            return Ok(provider.clone());
        }
        let provider =
            coral_provider::authored_tool_provider_in_transaction(transaction, workspace_id, kind)
                .await?
                .filter(|provider| provider.state() == coral_provider::ProviderState::Active)
                .map(Arc::new);
        self.authored_providers.insert(kind, provider.clone());
        Ok(provider)
    }

    /// The paths a missing path under `call_root` can be near: every Entity
    /// that `tools` lists there. `None` when the caller cannot search the root.
    pub(crate) async fn suggestion_paths(
        &mut self,
        transaction: &mut Transaction<'_>,
        context: RequestContext<'_>,
        tools: &dyn EntityRetriever,
        call_root: &ProviderCallRoot,
    ) -> Result<Option<Arc<[SuggestionPath]>>, Error> {
        if let Some(paths) = self.suggestion_paths.get(call_root) {
            return Ok(paths.clone());
        }
        let searchable = match call_root {
            // Asked first: `list` refuses an unknown root with every root the
            // caller can search, which checks every Provider.
            ProviderCallRoot::Owner(_) | ProviderCallRoot::Builtin => self
                .visible_provider(transaction, context, call_root)
                .await?
                .is_some(),
            ProviderCallRoot::Private | ProviderCallRoot::Shared => true,
        };
        let paths = if searchable {
            let listing = tools
                .list(transaction, context, &ProviderFilter::one(call_root), self)
                .await?;
            Some(
                listing
                    .entities
                    .iter()
                    .map(|entity| SuggestionPath::new(entity.call_path()))
                    .collect(),
            )
        } else {
            None
        };
        self.suggestion_paths
            .insert(call_root.clone(), paths.clone());
        Ok(paths)
    }
}

/// Reads one Search Entity kind for Universal Search.
#[async_trait]
pub(crate) trait EntityRetriever: Send + Sync {
    /// The kind this retriever ranks, named on its status.
    fn kind(&self) -> EntityKind;

    /// Every Entity of this kind the Principal may see now that the Provider
    /// filter leaves, unordered. Reads no index.
    async fn list(
        &self,
        transaction: &mut Transaction<'_>,
        context: RequestContext<'_>,
        provider_filter: &ProviderFilter,
        cache: &mut RequestCache,
    ) -> Result<Listing, Error>;

    /// Applies the owners' visibility rules, runs this kind's ranked
    /// statement over the search-owned table, and returns one ranked window.
    async fn query(
        &self,
        transaction: &mut Transaction<'_>,
        context: RequestContext<'_>,
        request: &QueryRequest<'_>,
        cache: &mut RequestCache,
    ) -> Result<Answer, QueryError>;

    /// One page item from the entity's payload, in the same snapshot. The
    /// query does not change it.
    async fn hydrate(
        &self,
        transaction: &mut Transaction<'_>,
        context: RequestContext<'_>,
        entity: &EntityRef,
    ) -> Result<Hydrated, Error>;

    /// The exact Authoring Description by Call Path. Reads no index. `None`
    /// for another kind's path, an absent path, and an invisible path alike.
    async fn describe(
        &self,
        transaction: &mut Transaction<'_>,
        context: RequestContext<'_>,
        call_path: &CallPath,
        cache: &mut RequestCache,
    ) -> Result<Option<ExactAuthoringDescription>, Error>;
}

/// Counts for a coverage: `usize` values the host cannot exceed as `u64`.
pub(crate) fn count(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}
