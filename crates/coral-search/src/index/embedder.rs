//! The Embedder: the third background task of [`SearchIndex`], beside the
//! backlog observer and the reconcile task. It gives each Search Entity a
//! vector of its text (ADR 0035, "The Embedder").
//!
//! It drains a predicate, not a queue: a Search Entity needs a vector when it
//! has none, or one of another Embedder revision, or one made from another
//! source stamp than its row's. A drain reads such rows oldest write first,
//! cuts them into batches, and gives each batch to one of its low-priority OS
//! threads, one for each of `[search] embedder_cores`. Each row of a read is
//! in one batch only. Each batch is written in one transaction under the
//! Workspace's index lock. The write checks staleness again, so two Embedders
//! on the same rows write each vector once. An index write wakes it, so does
//! each reconcile pass, and it drains once when the model is ready.
//!
//! The model runs only for a text that has no reusable vector in the same
//! Workspace: one of a same-model Embedder revision whose row keeps the
//! SHA-256 of the text it was made from, written with its stamp. Before
//! the model runs on a batch, a row whose own vector was made from its text
//! keeps that vector and promotes its revision and stamp in place, and a row
//! whose text another row's vector was made from takes that vector through
//! the same write as a model vector. Unchanged Tools in a new Generation,
//! unchanged texts after a same-model index-text change, and rows written
//! again with the same text therefore run no model when a reusable vector
//! holds a valid matching text digest.
//!
//! A batch that fails is retried once after a pause. If the database failed,
//! the drain starts no other batch, lets the running ones end, and the next
//! wake tries again. If the model failed, the Embedder embeds a fixed probe
//! text: when the model fails that too, it is down, and the drain stops the
//! same way. Otherwise each row of the batch is tried alone, and a row whose
//! text the model still refuses goes on an in-memory skip list until its
//! row's stamp changes or the process restarts, so it does not hold back the
//! rows behind it.

mod repository;

use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::{Arc, PoisonError};
use std::time::{Duration, Instant};

use coral_catalog::{PreparedDeclarationFields, ProviderGenerationId, ToolKey};
use coral_db::UnixNanos;
use coral_embed::{Embed, EmbedError, EmbedderRevision, IndexText, MANIFEST};
use coral_provider::ProviderId;
use coral_telemetry::metric::{self, EmbedBatchOutcome};
use coral_telemetry::safe;
use coral_workspace::WorkspaceId;
use futures_util::stream::{FuturesUnordered, StreamExt as _};
use sha2::{Digest as _, Sha256};
use tokio::sync::{Notify, oneshot, watch};
use tracing::Instrument as _;
use tracing::field::Empty;

use super::SearchIndex;
use crate::index_text::{
    IndexTextSource, bounded_provider_field_names, bounded_provider_index_text, index_text,
};
use crate::indexer::{self, IndexError};
use crate::types::EntityKind;

use repository::{EntityText, EntityVector, StaleEntity, StampMove, TextSha256};

/// The rows one write holds at most.
pub(crate) const BATCH_ROWS: usize = 32;

/// The batches one read of a drain holds at least.
const READ_BATCHES: usize = 32;

/// The batches one read of a drain holds for each thread at least, so that
/// few threads wait for the last batches of a read.
const READ_BATCHES_PER_THREAD: usize = 8;

/// The stale rows one read of a drain takes for `cores` threads, beside the
/// rows the last read returned that the drain leaves out.
fn read_rows(cores: NonZeroUsize) -> usize {
    BATCH_ROWS * READ_BATCHES.max(READ_BATCHES_PER_THREAD.saturating_mul(cores.get()))
}

/// The pause before a failed batch's retry.
pub(super) const RETRY_PAUSE: Duration = Duration::from_secs(5);

/// A text any working model embeds: a batch whose texts fail while this one
/// does not holds a text the model refuses.
const PROBE_TEXT: &str = "Coral";

/// The model a running Embedder embeds with, once it is ready.
pub(crate) type EmbedderModel = watch::Receiver<crate::ModelLoad>;

/// What the Embedder of one Coral Instance shares across its restarts and
/// with the index writes that wake it.
pub(super) struct EmbedderState {
    model: EmbedderModel,
    /// How many threads embed, each one batch at a time.
    cores: NonZeroUsize,
    wake: Notify,
    /// How many times something woke the Embedder, boot counting as one.
    requested: watch::Sender<u64>,
    /// The highest wake count a finished drain started after. Only tests
    /// read it, through [`Self::drained`].
    #[cfg(any(test, feature = "test-fixtures"))]
    drained: watch::Sender<u64>,
    /// Rows that failed while others succeeded, by key, with the stamp of
    /// the row that failed.
    skipped: std::sync::Mutex<HashMap<EntityKey, UnixNanos>>,
}

impl EmbedderState {
    pub(super) fn new(model: EmbedderModel, cores: NonZeroUsize) -> Self {
        Self {
            model,
            cores,
            wake: Notify::new(),
            // The drain at boot answers the first wake.
            requested: watch::Sender::new(1),
            #[cfg(any(test, feature = "test-fixtures"))]
            drained: watch::Sender::new(0),
            skipped: std::sync::Mutex::new(HashMap::new()),
        }
    }

    /// Asks for a drain that starts after this call.
    pub(super) fn wake(&self) {
        self.requested.send_modify(|requested| *requested += 1);
        self.wake.notify_one();
    }

    /// Waits until a drain that started after every wake before this call
    /// has finished.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub(super) async fn drained(&self) {
        let target = *self.requested.borrow();
        let mut drained = self.drained.subscribe();
        // This state holds the sender, so the channel stays open.
        drop(drained.wait_for(|drained| *drained >= target).await);
    }

    /// The model, once it is ready. Never returns when the model's source
    /// ends without one.
    async fn ready_model(&self) -> Arc<dyn Embed> {
        let mut model = self.model.clone();
        let ready = model
            .wait_for(|model| model.model().is_ok())
            .await
            .ok()
            .and_then(|model| model.model().ok());
        match ready {
            Some(model) => model,
            None => std::future::pending().await,
        }
    }

    /// How many rows are on the skip list.
    fn skipped_count(&self) -> u64 {
        u64::try_from(self.skipped().len()).unwrap_or(u64::MAX)
    }

    fn skipped(&self) -> std::sync::MutexGuard<'_, HashMap<EntityKey, UnixNanos>> {
        // No code panics while holding this lock, so a poisoned one still
        // holds a valid list.
        self.skipped.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether `entity` is on the skip list at its row's current stamp. An
    /// entry of another stamp leaves the list: the row changed.
    fn is_skipped(&self, entity: &StaleEntity) -> bool {
        let key = EntityKey::of(entity);
        let mut skipped = self.skipped();
        match skipped.get(&key) {
            Some(stamp) if *stamp == entity.indexed_at => true,
            Some(_) => {
                skipped.remove(&key);
                false
            }
            None => false,
        }
    }

    /// Forgets each skipped row that is not in `stale`, every stale row
    /// there is: the row went, or it got its vector.
    fn keep_skipped(&self, stale: &[StaleEntity]) {
        let stale = stale.iter().map(EntityKey::of).collect::<HashSet<_>>();
        self.skipped().retain(|key, _stamp| stale.contains(key));
    }

    fn skip(&self, entities: impl IntoIterator<Item = StaleEntity>) {
        let mut skipped = self.skipped();
        for entity in entities {
            tracing::warn!(
                coral.workspace.id = safe::id(&entity.workspace_id),
                "skipping a Search Entity whose vector keeps failing until its row changes"
            );
            skipped.insert(EntityKey::of(&entity), entity.indexed_at);
        }
    }
}

/// A Search Entity's key.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct EntityKey {
    workspace_id: WorkspaceId,
    doc_id: String,
}

impl EntityKey {
    fn of(entity: &StaleEntity) -> Self {
        Self {
            workspace_id: entity.workspace_id.clone(),
            doc_id: entity.doc_id.clone(),
        }
    }
}

impl SearchIndex {
    /// Runs the Embedder until the caller aborts it: waits for the model,
    /// then drains once and again after each wake. Returns when one of its
    /// OS threads is gone, so its supervisor starts it again with new ones.
    pub(super) async fn embed_loop(&self, state: Arc<EmbedderState>) {
        let model = state.ready_model().await;
        let threads = match EmbedThreads::spawn(&model, state.cores) {
            Ok(threads) => threads,
            Err(error) => {
                tracing::error!(
                    error.type = safe::kind(io_error_kind(&error)),
                    "failed to start the search Embedder's threads"
                );
                return;
            }
        };
        loop {
            let target = *state.requested.borrow();
            if self.drain(&state, &threads).await.is_err() {
                tracing::error!(
                    error.type = safe::kind("thread_gone"),
                    "a search Embedder thread stopped"
                );
                return;
            }
            #[cfg(any(test, feature = "test-fixtures"))]
            state
                .drained
                .send_modify(|drained| *drained = (*drained).max(target));
            if *state.requested.borrow() == target {
                state.wake.notified().await;
            }
        }
    }

    /// Runs the Embedder without the reconcile task beside it. That task
    /// starts a pass as it starts, beside whatever a test does next. A test
    /// that says when each pass runs starts the Embedder with this instead.
    #[cfg(test)]
    pub(crate) fn spawn_embedder(&self) -> tokio::task::JoinHandle<()> {
        use tracing::instrument::WithSubscriber as _;

        let index = self.clone();
        let embed = async move {
            if let Some(state) = index.embedder.clone() {
                index.embed_loop(state).await;
            }
        };
        tokio::spawn(embed.with_current_subscriber())
    }

    /// Embeds every stale row the skip list leaves, until none is left or a
    /// batch finds the database or the model down.
    async fn drain(&self, state: &EmbedderState, threads: &EmbedThreads) -> Result<(), ThreadGone> {
        let revision = MANIFEST.embedder_revision();
        let mut attempted = HashSet::new();
        // A written row leaves the stale rows, so the next read takes only
        // as many more rows as this read returned and left out.
        let mut passed_over = 0;
        loop {
            let limit = read_rows(state.cores) + passed_over;
            let found = self
                .read_snapshot(async |transaction| {
                    repository::stale_entities(transaction, revision.as_str(), limit).await
                })
                .await;
            let found = match found {
                Ok(found) => found,
                Err(error) => {
                    tracing::error!(
                        error.type = safe::kind(error.code()),
                        "failed to read the Search Entities that need a vector"
                    );
                    return Ok(());
                }
            };
            let pending = found
                .iter()
                .filter(|entity| !attempted.contains(*entity) && !state.is_skipped(entity))
                .cloned()
                .collect::<Vec<_>>();
            passed_over = found.len() - pending.len();
            if pending.is_empty() {
                if found.len() < limit {
                    // This read returned every stale row.
                    state.keep_skipped(&found);
                    return Ok(());
                }
                // Every row read is one to leave out: read past them.
                continue;
            }
            attempted.extend(pending.iter().cloned());
            match self
                .embed_batches(state, threads, batches(&pending))
                .await?
            {
                Drain::Continue => {}
                Drain::Stop => return Ok(()),
            }
        }
    }

    /// Embeds and writes `batches`, oldest first, as many at once as the
    /// Embedder has threads. Once a batch finds the database or the model
    /// down, or its thread gone, starts no other batch, and answers when the
    /// running ones have ended.
    async fn embed_batches(
        &self,
        state: &EmbedderState,
        threads: &EmbedThreads,
        batches: Vec<&[StaleEntity]>,
    ) -> Result<Drain, ThreadGone> {
        let mut waiting = batches.into_iter();
        let mut running = FuturesUnordered::new();
        let mut stopped = None;
        loop {
            while stopped.is_none() && running.len() < state.cores.get() {
                let Some(batch) = waiting.next() else {
                    break;
                };
                running.push(self.embed_batch(threads, batch));
            }
            let Some(outcome) = running.next().await else {
                return stopped.unwrap_or(Ok(Drain::Continue));
            };
            match outcome {
                Ok(BatchOutcome::Written { refused }) => state.skip(refused),
                Ok(BatchOutcome::Down) => {
                    stopped.get_or_insert(Ok(Drain::Stop));
                }
                Err(gone) => stopped = Some(Err(gone)),
            }
        }
    }

    /// Embeds and writes one batch, retrying it once after a pause. When
    /// the model fails the batch but embeds [`PROBE_TEXT`], tries each row
    /// alone and answers the rows whose text the model refuses.
    async fn embed_batch(
        &self,
        threads: &EmbedThreads,
        batch: &[StaleEntity],
    ) -> Result<BatchOutcome, ThreadGone> {
        let written = Ok(BatchOutcome::Written {
            refused: Vec::new(),
        });
        if self.embed_rows(threads, batch).await?.is_ok() {
            return written;
        }
        tokio::time::sleep(self.embedder_retry_pause).await;
        match self.embed_rows(threads, batch).await? {
            Ok(()) => return written,
            Err(BatchError::Index(_)) => return Ok(BatchOutcome::Down),
            Err(BatchError::Embed) => {}
        }
        let tokenizer_ok = threads.model().count_tokens(PROBE_TEXT, true).is_ok()
            && threads.model().slice_content_tokens(PROBE_TEXT, 1).is_ok();
        let probe_ok = if tokenizer_ok {
            let probe = threads.embed(vec![PROBE_TEXT.to_owned()]).await?;
            probe
                .iter()
                .all(|vector| vector.as_deref().is_ok_and(finite))
        } else {
            false
        };
        if !probe_ok {
            tracing::warn!(
                error.type = safe::kind("model_down"),
                "the search model embeds no text; the Embedder tries again at its next wake"
            );
            return Ok(BatchOutcome::Down);
        }
        let mut refused = Vec::new();
        for entity in batch {
            match self
                .embed_rows(threads, std::slice::from_ref(entity))
                .await?
            {
                Ok(()) => {}
                Err(BatchError::Embed) => refused.push(entity.clone()),
                Err(BatchError::Index(_)) => return Ok(BatchOutcome::Down),
            }
        }
        Ok(BatchOutcome::Written { refused })
    }

    /// Reads the rows of `entities`, which share one Workspace, as they stand
    /// now, embeds their text and writes their vectors in one transaction
    /// under the Workspace's index lock. A row that changed or went since the
    /// drain read it is embedded as it stands, or left out.
    async fn embed_rows(
        &self,
        threads: &EmbedThreads,
        entities: &[StaleEntity],
    ) -> Result<Result<(), BatchError>, ThreadGone> {
        let Some(workspace_id) = entities.first().map(|entity| &entity.workspace_id) else {
            return Ok(Ok(()));
        };
        let span = tracing::info_span!(
            parent: None,
            "coral.search.embed_batch",
            coral.workspace.id = safe::id(workspace_id),
            coral.search.embedder.rows = Empty,
            coral.search.embedder.vectors_reused = Empty,
            coral.search.embedder.vectors_embedded = Empty,
            coral.search.embedder.vectors_written = Empty,
            error.type = Empty,
        );
        let started = Instant::now();
        let written = self
            .embed_rows_in_span(threads, workspace_id, entities)
            .instrument(span.clone())
            .await;
        metric::embed_batch_ended(
            if matches!(written, Ok(Ok(_))) {
                EmbedBatchOutcome::Ok
            } else {
                EmbedBatchOutcome::Failed
            },
            started.elapsed(),
        );
        // The thread is gone with the batch, as when the model panics.
        let written = written.inspect_err(|_gone| {
            coral_telemetry::record_failure(&span, "thread_gone");
        })?;
        match &written {
            Ok(vectors) => {
                span.record(
                    "coral.search.embedder.vectors_written",
                    safe::number(*vectors),
                );
            }
            Err(error) => {
                coral_telemetry::record_failure(&span, error.code());
                tracing::warn!(
                    parent: &span,
                    coral.workspace.id = safe::id(workspace_id),
                    error.type = safe::kind(error.code()),
                    "failed to embed a batch of Search Entities"
                );
            }
        }
        Ok(written.map(drop))
    }

    async fn embed_rows_in_span(
        &self,
        threads: &EmbedThreads,
        workspace_id: &WorkspaceId,
        entities: &[StaleEntity],
    ) -> Result<Result<u64, BatchError>, ThreadGone> {
        let doc_ids = entities
            .iter()
            .map(|entity| entity.doc_id.as_str())
            .collect::<Vec<_>>();
        let rows = self
            .read_snapshot(async |transaction| {
                repository::entity_texts(transaction, workspace_id, &doc_ids).await
            })
            .await;
        let rows = match rows {
            Ok(rows) => rows,
            Err(error) => return Ok(Err(BatchError::Index(error))),
        };
        tracing::Span::current().record("coral.search.embedder.rows", safe::number(rows.len()));
        if rows.is_empty() {
            return Ok(Ok(0));
        }
        let prepared = match self
            .prepare_batch_texts(threads.model(), workspace_id, rows)
            .await
        {
            Ok(prepared) => prepared,
            Err(error) => return Ok(Err(error)),
        };
        if prepared.is_empty() {
            return Ok(Ok(0));
        }
        let (rows, texts): (Vec<_>, Vec<_>) = prepared.into_iter().unzip();
        let digests = texts
            .iter()
            .map(|text| text_sha256(text))
            .collect::<Vec<_>>();
        let revision = MANIFEST.embedder_revision();
        let reusable_revisions_owned = MANIFEST.reusable_embedder_revisions();
        let reusable_revisions = reusable_revisions_owned
            .iter()
            .map(EmbedderRevision::as_str)
            .collect::<Vec<_>>();
        let reusable = match self
            .read_reusable(workspace_id, &reusable_revisions, &rows, &digests)
            .await
        {
            Ok(reusable) => reusable,
            Err(error) => return Ok(Err(BatchError::Index(error))),
        };
        let BatchPlan {
            moves,
            copies,
            embedded,
            texts,
        } = reusable.plan(&rows, texts, &digests);
        let model_vectors = if texts.is_empty() {
            Vec::new()
        } else {
            threads.embed(texts).await?
        };
        let model_vectors = match model_vectors.into_iter().collect::<Result<Vec<_>, _>>() {
            Ok(vectors) if vectors.iter().all(|vector| finite(vector)) => vectors,
            Ok(_) | Err(_) => return Ok(Err(BatchError::Embed)),
        };
        let span = tracing::Span::current();
        span.record(
            "coral.search.embedder.vectors_embedded",
            safe::number(model_vectors.len()),
        );
        let model_vectors = embedded
            .iter()
            .zip(&model_vectors)
            .map(|((row, digest), vector)| EntityVector {
                doc_id: &row.doc_id,
                indexed_at: row.indexed_at,
                text_sha256: digest,
                vector,
            })
            .collect::<Vec<_>>();
        let written = self
            .write_batch(
                workspace_id,
                revision.as_str(),
                &reusable_revisions,
                &moves,
                &copies,
                &model_vectors,
            )
            .await;
        Ok(written
            .map(|written| {
                span.record(
                    "coral.search.embedder.vectors_reused",
                    safe::number(written.reused),
                );
                written.reused + written.embedded
            })
            .map_err(BatchError::Index))
    }

    async fn read_reusable(
        &self,
        workspace_id: &WorkspaceId,
        reusable_revisions: &[&str],
        rows: &[EntityText],
        digests: &[TextSha256],
    ) -> Result<Reusable, IndexError> {
        self.read_snapshot(async |transaction| {
            Reusable::read(transaction, workspace_id, reusable_revisions, rows, digests).await
        })
        .await
    }

    /// Builds the embed text for each row in the batch.
    ///
    /// Keeps baseline `C0` text for every Private Tool, every Shared Tool, and
    /// every Provider Tool whose `C0` text fits within [`MANIFEST`]'s token
    /// limit. Only when a batch holds at least one `> 512`-token Provider Tool
    /// does this read `PreparedDeclarationFields` grouped by Generation in a
    /// read snapshot (dropping the `SchemaGraph` before ONNX runs), skip any
    /// row whose Generation was replaced or deleted, and shape the remaining
    /// `> 512` Provider Tools to `C5p`.
    async fn prepare_batch_texts(
        &self,
        model: &dyn Embed,
        workspace_id: &WorkspaceId,
        rows: Vec<EntityText>,
    ) -> Result<Vec<(EntityText, String)>, BatchError> {
        let c0_texts = rows.iter().map(entity_index_text).collect::<Vec<_>>();
        let shapes_long_provider_tools = match MANIFEST.index_text {
            IndexText::PathTitleDescriptionParameterNames => false,
            IndexText::BoundedProviderPathTitleDescriptionFieldNames => true,
        };
        if !shapes_long_provider_tools {
            return Ok(rows.into_iter().zip(c0_texts).collect());
        }

        let mut needs_shaping = HashSet::new();
        let mut grouped: HashMap<(ProviderId, ProviderGenerationId), Vec<ToolKey>> = HashMap::new();
        for (index, (row, c0_text)) in rows.iter().zip(&c0_texts).enumerate() {
            if row.kind != EntityKind::ProviderTool {
                continue;
            }
            let Ok(tokens) = model.count_tokens(c0_text, true) else {
                return Err(BatchError::Embed);
            };
            if tokens <= MANIFEST.max_tokens {
                continue;
            }
            let (Some(provider_id), Some(generation_id), Some(tool_key)) = (
                row.provider_id.as_ref(),
                row.provider_generation_id.as_ref(),
                row.tool_key.as_ref(),
            ) else {
                return Err(BatchError::Index(IndexError::Corrupt(
                    "provider tool identity missing",
                )));
            };
            needs_shaping.insert(index);
            grouped
                .entry((provider_id.clone(), generation_id.clone()))
                .or_default()
                .push(tool_key.clone());
        }

        if needs_shaping.is_empty() {
            return Ok(rows.into_iter().zip(c0_texts).collect());
        }

        let fields_by_tool: HashMap<(ProviderGenerationId, ToolKey), PreparedDeclarationFields> =
            self.read_snapshot(async |transaction| {
                let mut fields_by_tool = HashMap::new();
                for ((provider_id, generation_id), tool_keys) in &grouped {
                    let prepared =
                        coral_provider::active_generation_declaration_fields_in_transaction(
                            transaction,
                            workspace_id,
                            provider_id,
                            generation_id,
                            tool_keys,
                        )
                        .await?;
                    for (tool_key, fields) in prepared {
                        fields_by_tool.insert((generation_id.clone(), tool_key), fields);
                    }
                }
                Ok(fields_by_tool)
            })
            .await
            .map_err(BatchError::Index)?;

        let mut prepared = Vec::with_capacity(rows.len());
        for (index, (row, c0_text)) in rows.into_iter().zip(c0_texts).enumerate() {
            if !needs_shaping.contains(&index) {
                prepared.push((row, c0_text));
                continue;
            }
            let (Some(generation_id), Some(tool_key)) =
                (row.provider_generation_id.as_ref(), row.tool_key.as_ref())
            else {
                return Err(BatchError::Index(IndexError::Corrupt(
                    "provider tool identity missing",
                )));
            };
            let Some(fields) = fields_by_tool.get(&(generation_id.clone(), tool_key.clone()))
            else {
                // The Generation was replaced or deleted before our catalog
                // snapshot; skip this row cleanly and let reconcile remove it.
                continue;
            };
            let f3 = bounded_provider_field_names(fields.entries());
            let Ok(shaped) = bounded_provider_index_text(&entity_text_source(&row), &f3, model)
            else {
                return Err(BatchError::Embed);
            };
            prepared.push((row, shaped));
        }
        Ok(prepared)
    }

    /// Writes one batch in one transaction under the Workspace's index lock:
    /// promotes each row of `moves` in place on its own vector, and writes
    /// `copies` and `model_vectors`.
    async fn write_batch(
        &self,
        workspace_id: &WorkspaceId,
        revision: &str,
        reusable_revisions: &[&str],
        moves: &[StampMove<'_>],
        copies: &[EntityVector<'_>],
        model_vectors: &[EntityVector<'_>],
    ) -> Result<BatchWritten, IndexError> {
        self.within_limit(async {
            let mut transaction = self.database.begin().await?;
            indexer::lock_workspace(&mut transaction, workspace_id).await?;
            let restamped = repository::move_stamps(
                &mut transaction,
                workspace_id,
                revision,
                reusable_revisions,
                moves,
            )
            .await?;
            let taken =
                repository::write_vectors(&mut transaction, workspace_id, revision, copies).await?;
            let embedded =
                repository::write_vectors(&mut transaction, workspace_id, revision, model_vectors)
                    .await?;
            transaction.commit().await?;
            Ok(BatchWritten {
                reused: restamped + taken,
                embedded,
            })
        })
        .await
    }

    /// The Embedder's work for the backlog observer: the rows that need a
    /// vector, and the rows on the skip list. `None` while the vector side
    /// is off.
    pub(super) async fn embedder_backlog(
        &self,
        transaction: &mut coral_db::Transaction<'_>,
    ) -> Result<Option<metric::EmbedderBacklog>, IndexError> {
        let Some(embedder) = &self.embedder else {
            return Ok(None);
        };
        Ok(Some(metric::EmbedderBacklog {
            stale: repository::count_stale(transaction, MANIFEST.embedder_revision().as_str())
                .await?,
            skipped: embedder.skipped_count(),
        }))
    }

    /// Removes each vector whose Search Entity or Workspace is gone. The
    /// caller runs it only while the vector side is on. Best effort.
    pub(super) async fn remove_orphaned_vectors(&self) -> Result<(), ()> {
        let removed = self
            .within_limit(async {
                let mut transaction = self.database.begin().await?;
                let removed = repository::delete_orphaned_vectors(&mut transaction).await?;
                transaction.commit().await?;
                Ok(removed)
            })
            .await;
        if let Err(error) = removed {
            tracing::error!(
                error.type = safe::kind(error.code()),
                "failed to remove orphaned search vectors"
            );
            return Err(());
        }
        Ok(())
    }

    /// Wakes the Embedder, when the vector side is on.
    pub(super) fn wake_embedder(&self) {
        if let Some(embedder) = &self.embedder {
            embedder.wake();
        }
    }
}

/// `entities` cut into batches of one Workspace each, in order.
fn batches(entities: &[StaleEntity]) -> Vec<&[StaleEntity]> {
    let mut batches = Vec::new();
    let mut rest = entities;
    while let Some(first) = rest.first() {
        let length = rest
            .iter()
            .take(BATCH_ROWS)
            .take_while(|entity| entity.workspace_id == first.workspace_id)
            .count();
        let (batch, after) = rest.split_at(length);
        batches.push(batch);
        rest = after;
    }
    batches
}

/// What one batch can take from the vectors its Workspace stores.
struct Reusable {
    /// The rows, by document id, whose own vector was made from the text
    /// they hold now.
    own_matches: HashSet<String>,
    /// For the other rows, a stored vector of another row made from the
    /// same text, by the text's digest.
    by_text: HashMap<TextSha256, Vec<f32>>,
}

impl Reusable {
    /// Reads, from the vectors of `reusable_revisions` in the Workspace, the
    /// vectors `rows` can reuse. `digests` holds the digest of each row's text.
    async fn read(
        transaction: &mut coral_db::Transaction<'_>,
        workspace_id: &WorkspaceId,
        reusable_revisions: &[&str],
        rows: &[EntityText],
        digests: &[TextSha256],
    ) -> Result<Self, IndexError> {
        let stored =
            repository::vectors_of_texts(transaction, workspace_id, reusable_revisions, digests)
                .await?;
        let own_matches = rows
            .iter()
            .zip(digests)
            .filter(|(row, digest)| {
                stored
                    .iter()
                    .any(|stored| stored.doc_id == row.doc_id && stored.text_sha256 == **digest)
            })
            .map(|(row, _digest)| row.doc_id.clone())
            .collect::<HashSet<_>>();
        let wanted = rows
            .iter()
            .zip(digests)
            .filter(|(row, _digest)| !own_matches.contains(&row.doc_id))
            .map(|(_row, digest)| digest)
            .collect::<HashSet<_>>();
        // One source for each text: each vector made from it is the same.
        let mut sources = HashMap::new();
        for stored in &stored {
            if wanted.contains(&stored.text_sha256) {
                sources
                    .entry(stored.text_sha256)
                    .or_insert(stored.doc_id.as_str());
            }
        }
        let doc_ids = sources.values().copied().collect::<Vec<_>>();
        let mut vectors = repository::stored_vectors(transaction, workspace_id, &doc_ids)
            .await?
            .into_iter()
            .map(|stored| (stored.doc_id, stored.vector))
            .collect::<HashMap<_, _>>();
        let by_text = sources
            .into_iter()
            .filter_map(|(digest, doc_id)| vectors.remove(doc_id).map(|vector| (digest, vector)))
            .collect();
        Ok(Self {
            own_matches,
            by_text,
        })
    }

    /// Sorts `rows`, whose texts are `texts` and their digests `digests`,
    /// by where each gets its vector.
    fn plan<'a>(
        &'a self,
        rows: &'a [EntityText],
        texts: Vec<String>,
        digests: &'a [TextSha256],
    ) -> BatchPlan<'a> {
        let mut plan = BatchPlan {
            moves: Vec::new(),
            copies: Vec::new(),
            embedded: Vec::new(),
            texts: Vec::new(),
        };
        for ((row, text), digest) in rows.iter().zip(texts).zip(digests) {
            if self.own_matches.contains(&row.doc_id) {
                plan.moves.push(StampMove {
                    doc_id: &row.doc_id,
                    indexed_at: row.indexed_at,
                    text_sha256: digest,
                });
            } else if let Some(vector) = self.by_text.get(digest) {
                plan.copies.push(EntityVector {
                    doc_id: &row.doc_id,
                    indexed_at: row.indexed_at,
                    text_sha256: digest,
                    vector,
                });
            } else {
                plan.embedded.push((row, digest));
                plan.texts.push(text);
            }
        }
        plan
    }
}

/// Where each row of one batch gets its vector.
struct BatchPlan<'a> {
    /// The rows whose own vector stays and takes the row's stamp.
    moves: Vec<StampMove<'a>>,
    /// The rows that take another row's stored vector.
    copies: Vec<EntityVector<'a>>,
    /// The rows the model embeds, with their digests, in the order of
    /// `texts`.
    embedded: Vec<(&'a EntityText, &'a TextSha256)>,
    /// The index text of each row of `embedded`, for the model.
    texts: Vec<String>,
}

/// The vectors one batch's write made current.
struct BatchWritten {
    /// Stored vectors: moved stamps and copies of another row's vector.
    reused: u64,
    /// Vectors the model made.
    embedded: u64,
}

/// The SHA-256 of an index text, as its vector row keeps it.
fn text_sha256(text: &str) -> TextSha256 {
    Sha256::digest(text.as_bytes()).into()
}

fn entity_text_source(row: &EntityText) -> IndexTextSource<'_> {
    IndexTextSource {
        kind: row.kind,
        qualified_name: &row.qualified_name,
        title: &row.title,
        description: &row.description,
        provider_name: &row.provider_name,
        field_names: &row.field_names,
    }
}

fn entity_index_text(row: &EntityText) -> String {
    index_text(&entity_text_source(row))
}

enum BatchOutcome {
    /// The batch was written but for `refused`, whose text the model refuses
    /// while it embeds other text.
    Written { refused: Vec<StaleEntity> },
    /// The database failed, or the model embeds no text.
    Down,
}

/// Whether `vector` holds only finite numbers. pgvector and sqlite-vec
/// refuse any other; that is the text's failure, not the database's.
fn finite(vector: &[f32]) -> bool {
    vector.iter().all(|value| value.is_finite())
}

/// Why one write of the Embedder failed. The model's error is not logged:
/// its text may quote the catalog.
enum BatchError {
    Embed,
    Index(IndexError),
}

impl BatchError {
    const fn code(&self) -> &'static str {
        match self {
            Self::Embed => "embed_failed",
            Self::Index(error) => error.code(),
        }
    }
}

/// What a drain does after the batches of one read.
enum Drain {
    /// Read again: each batch was written but for the rows on the skip list.
    Continue,
    /// End: a batch found the database or the model down.
    Stop,
}

/// An Embedder's OS thread is gone, and its job with it.
#[derive(Debug)]
struct ThreadGone;

/// The OS threads that run the model for the Embedder, at low priority,
/// each one batch at a time. They stop when the Embedder drops this handle.
struct EmbedThreads {
    model: Arc<dyn Embed>,
    jobs: std::sync::mpsc::Sender<EmbedJob>,
}

struct EmbedJob {
    texts: Vec<String>,
    vectors: oneshot::Sender<Vec<Result<Vec<f32>, EmbedError>>>,
}

/// The queue that the Embedder's threads take their jobs from.
type EmbedJobs = std::sync::Mutex<std::sync::mpsc::Receiver<EmbedJob>>;

impl EmbedThreads {
    fn spawn(model: &Arc<dyn Embed>, count: NonZeroUsize) -> std::io::Result<Self> {
        let (jobs, receiver) = std::sync::mpsc::channel::<EmbedJob>();
        let receiver = Arc::new(EmbedJobs::new(receiver));
        let dispatch = tracing::dispatcher::get_default(Clone::clone);
        for _ in 0..count.get() {
            let model = Arc::clone(model);
            let receiver = Arc::clone(&receiver);
            let dispatch = dispatch.clone();
            std::thread::Builder::new()
                .name("coral-search-embedder".to_owned())
                .spawn(move || {
                    tracing::dispatcher::with_default(&dispatch, || {
                        lower_priority();
                        while let Some(job) = next_job(&receiver) {
                            let vectors = job
                                .texts
                                .iter()
                                .map(|text| model.embed_document(text))
                                .collect();
                            // The drain that sent the job may be gone.
                            drop(job.vectors.send(vectors));
                        }
                    });
                })?;
        }
        Ok(Self {
            model: Arc::clone(model),
            jobs,
        })
    }

    fn model(&self) -> &dyn Embed {
        self.model.as_ref()
    }

    async fn embed(
        &self,
        texts: Vec<String>,
    ) -> Result<Vec<Result<Vec<f32>, EmbedError>>, ThreadGone> {
        let (vectors, answer) = oneshot::channel();
        self.jobs
            .send(EmbedJob { texts, vectors })
            .map_err(|_closed| ThreadGone)?;
        answer.await.map_err(|_closed| ThreadGone)
    }
}

/// The next job from `jobs`, or `None` once the Embedder dropped its
/// handle. One thread waits for a job while the others embed.
fn next_job(jobs: &EmbedJobs) -> Option<EmbedJob> {
    // A thread holds the lock only while it waits for a job, so no panic
    // of the model poisons it.
    jobs.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .recv()
        .ok()
}

/// Lowers the calling thread's priority to the lowest its scheduling policy
/// allows, so embedding gives way to every other thread of the process.
fn lower_priority() {
    if thread_priority::set_current_thread_priority(thread_priority::ThreadPriority::Min).is_err() {
        tracing::warn!(
            error.type = safe::kind("thread_priority"),
            "failed to lower the search Embedder's thread priority"
        );
    }
}

fn io_error_kind(error: &std::io::Error) -> &'static str {
    match error.kind() {
        std::io::ErrorKind::OutOfMemory => "out_of_memory",
        _ => "io",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A read gives each thread a batch at least, so no value of
    /// `[search] embedder_cores` leaves a thread without work.
    #[test]
    fn a_read_holds_a_batch_for_each_thread() {
        for cores in [1, 4, 32, 33, 64, 1_000] {
            let cores = NonZeroUsize::new(cores).unwrap();
            assert!(
                read_rows(cores) / BATCH_ROWS >= cores.get(),
                "{cores} cores"
            );
        }
    }
}
