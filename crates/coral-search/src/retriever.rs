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

/// Per-snapshot cache shared across every path in one `look_up` call so
/// Workspace policy rules, active Providers, per-Call-Root visibility, and
/// missing-path suggestion listings are loaded at most once per Call Root.
#[derive(Default)]
pub(crate) struct LookupCache {
    rules: Option<Arc<ExactToolRules>>,
    active_providers: Option<Vec<ActiveProvider>>,
    visible_providers: HashMap<ProviderCallRoot, Option<ActiveProvider>>,
    authored_providers: HashMap<AuthoredToolKind, Option<coral_provider::Provider>>,
    suggestion_paths: HashMap<ProviderCallRoot, Option<Vec<String>>>,
}

impl LookupCache {
    /// Loads the Workspace's exact Tool policy rules once per snapshot.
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

    /// Resolves whether `call_root` is an Active Provider visible to the caller,
    /// caching both the Workspace's active Provider list and each Call Root's
    /// discoverability check.
    pub(crate) async fn visible_provider(
        &mut self,
        transaction: &mut Transaction<'_>,
        context: RequestContext<'_>,
        call_root: &ProviderCallRoot,
    ) -> Result<Option<ActiveProvider>, Error> {
        if let Some(cached) = self.visible_providers.get(call_root) {
            return Ok(cached.clone());
        }
        if self.active_providers.is_none() {
            let active =
                coral_provider::active_providers_in_transaction(transaction, context.workspace_id)
                    .await?;
            self.active_providers = Some(active);
        }
        let candidate = self
            .active_providers
            .as_ref()
            .and_then(|providers| {
                providers
                    .iter()
                    .find(|provider| provider.provider().call_root() == call_root)
            })
            .cloned();
        let visible = match candidate {
            Some(provider)
                if coral_provider::account::discoverable_in_transaction(
                    transaction,
                    &provider,
                    context.actor.principal(),
                    context.authority,
                )
                .await? =>
            {
                Some(provider)
            }
            _ => None,
        };
        self.visible_providers
            .insert(call_root.clone(), visible.clone());
        Ok(visible)
    }

    /// Loads the Workspace's Active Private or Shared Provider once per kind.
    pub(crate) async fn authored_provider(
        &mut self,
        transaction: &mut Transaction<'_>,
        context: RequestContext<'_>,
        kind: AuthoredToolKind,
    ) -> Result<Option<coral_provider::Provider>, Error> {
        if let Some(cached) = self.authored_providers.get(&kind) {
            return Ok(cached.clone());
        }
        let provider = coral_provider::authored_tool_provider_in_transaction(
            transaction,
            context.workspace_id,
            kind,
        )
        .await?
        .filter(|provider| provider.state() == coral_provider::ProviderState::Active);
        self.authored_providers.insert(kind, provider.clone());
        Ok(provider)
    }

    /// Loads the discoverable Call Paths under `call_root` at most once per
    /// snapshot for missing-path suggestions. `None` means the Call Root is
    /// absent or not searchable for the caller.
    pub(crate) async fn suggestion_paths(
        &mut self,
        transaction: &mut Transaction<'_>,
        context: RequestContext<'_>,
        tools: &dyn EntityRetriever,
        call_root: &ProviderCallRoot,
    ) -> Result<Option<&[String]>, Error> {
        if !self.suggestion_paths.contains_key(call_root) {
            let paths = match tools
                .list(transaction, context, &ProviderFilter::one(call_root))
                .await
            {
                Ok(listing) => Some(
                    listing
                        .entities
                        .into_iter()
                        .map(|entity| entity.call_path().as_str().to_owned())
                        .collect(),
                ),
                Err(Error::UnknownProviderCallRoot { .. }) => None,
                Err(error) => return Err(error),
            };
            self.suggestion_paths.insert(call_root.clone(), paths);
        }
        Ok(self
            .suggestion_paths
            .get(call_root)
            .and_then(Option::as_deref))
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
    ) -> Result<Listing, Error>;

    /// Applies the owners' visibility rules, runs this kind's ranked
    /// statement over the search-owned table, and returns one ranked window.
    async fn query(
        &self,
        transaction: &mut Transaction<'_>,
        context: RequestContext<'_>,
        request: &QueryRequest<'_>,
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
        cache: &mut LookupCache,
    ) -> Result<Option<ExactAuthoringDescription>, Error>;
}

/// Counts for a coverage: `usize` values the host cannot exceed as `u64`.
pub(crate) fn count(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}
