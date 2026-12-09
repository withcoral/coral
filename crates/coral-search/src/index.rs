//! [`SearchIndex`]: the object the committing workflows notify after their
//! commits, so Universal Search writes its own index in the background, and
//! the reconcile task that converges what a notification missed.

use std::future::Future;
use std::sync::{Arc, PoisonError};
use std::time::{Duration, Instant};

use coral_catalog::ProviderGenerationId;
use coral_db::{Database, Transaction, UnixNanos};
use coral_provider::{GenerationEntries, ProviderId};
use coral_telemetry::{metric, safe};
use coral_tools::{AuthoredToolEntry, AuthoredToolId};
use coral_workspace::WorkspaceId;
use tokio::sync::{Mutex, watch};
use tokio::task::JoinHandle;
use tracing::Instrument as _;
use tracing::field::Empty;
use tracing::instrument::WithSubscriber as _;

use crate::indexer::authored_tools::{self, AuthoredToolIndexer, AuthoredToolSync};
use crate::indexer::tools::{self, AttemptedGeneration, ToolIndexer, ToolRemoval};
use crate::indexer::{self, EntityIndexer, IndexError};

#[cfg(test)]
pub(crate) use embedder::BATCH_ROWS;
pub(crate) use embedder::EmbedderModel;
use embedder::EmbedderState;

mod embedder;
mod reconcile;
mod statistics;
mod telemetry;
#[cfg(any(test, feature = "test-fixtures"))]
mod write_probe;

#[cfg(any(test, feature = "test-fixtures"))]
pub use write_probe::{WritePoint, WriteProbe};

/// How long one index write may run before it is rolled back and logged as
/// failed. The limit frees the mutex: a write stalled on a database lock would
/// otherwise hold back every later write in the process. An entry's write
/// starts its limit once it holds its Workspace's lock.
const WRITE_LIMIT: Duration = Duration::from_mins(2);

/// How long an entry's write may wait to begin and to take its Workspace's
/// lock, behind another writer, before it is rolled back and logged as failed.
const WRITER_WAIT_LIMIT: Duration = Duration::from_mins(1);

/// Universal Search's write side.
///
/// Every notify method spawns the write and returns at once. It never fails
/// the caller: a failed write is logged, a failed Generation or Authored Tool
/// attempt leaves a `failed` state row, and the reconcile task converges what a notification
/// missed. Each notified write is the root of a trace of its own, linked to
/// the span that notified it, such as the request that saved a Private
/// Tool, and a failed write marks its span. Notified writes run in the
/// order of the notifications. One in-process mutex serializes every write,
/// and a reconcile pass takes it for one item at a time. A write that runs
/// past its limit is rolled back and counts as failed. On Postgres, a write
/// counts no ranking statistics: once it commits, it schedules its Workspace's
/// recount, as the `statistics` module describes. [`Self::stop`] ends every
/// task the index runs, and [`Self::stopped`] waits for them. Cloning is
/// cheap; every clone shares the database handle, the order, the mutex, the
/// reconcile interval and the stop.
#[derive(Clone)]
pub struct SearchIndex {
    database: Arc<Database>,
    writes: Arc<Mutex<()>>,
    write_limit: Duration,
    writer_wait_limit: Duration,
    reconcile_interval: Duration,
    /// The last notified write; the next one waits for it.
    last_write: Arc<std::sync::Mutex<Option<JoinHandle<()>>>>,
    in_flight: Arc<watch::Sender<usize>>,
    /// Set once by [`Self::stop`].
    stop: Arc<watch::Sender<bool>>,
    /// Counts each task the index runs until the task ends: every notified
    /// write, recount and visibility observation, and the reconcile task
    /// and each of its lanes.
    running: Arc<watch::Sender<usize>>,
    /// The Workspaces whose statistics recount is due.
    recounts: Arc<statistics::PendingRecounts>,
    recount_delay: Duration,
    /// Whether a committed write schedules its Workspace's recount. A
    /// reconcile pass's copy does not: the pass recounts what it changed.
    schedules_recounts: bool,
    telemetry: Arc<telemetry::IndexTelemetry>,
    /// Stamps each row and attempt, and says when a retry rule is due.
    clock: Arc<dyn coral_db::Clock>,
    /// The Embedder, when the vector side is on.
    embedder: Option<Arc<EmbedderState>>,
    /// The Embedder revisions whose stored vectors share the shipped model and
    /// can be reused by text digest. Temporary test seam while
    /// `IndexText::ALL` has one variant; remove this field in #3781 once a
    /// second `IndexText` variant ships and read
    /// `MANIFEST.reusable_embedder_revisions()` directly.
    embedder_reusable_revisions: Arc<[String]>,
    /// The pause before the Embedder retries a failed batch.
    embedder_retry_pause: Duration,
    #[cfg(test)]
    row_build_pause: Option<Arc<RowBuildPause>>,
    /// A test's view of each write, and the clock of the write's limits.
    #[cfg(any(test, feature = "test-fixtures"))]
    write_probe: Option<Arc<WriteProbe>>,
    /// A test-only index whose notifications write nothing.
    #[cfg(any(test, feature = "test-fixtures"))]
    inert: bool,
    /// A test-only pause in each write after it builds its rows, before it
    /// begins its transaction.
    #[cfg(any(test, feature = "test-fixtures"))]
    stall_before_write: Option<Duration>,
}

// A timing-only hook: exercise synchronous row work without building an
// artificial large catalog or tying the test to its machine's throughput.
#[cfg(test)]
struct RowBuildPause {
    entered: Arc<tokio::sync::Notify>,
    release: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
}
#[cfg(test)]
pub(crate) struct RowBuildHold {
    entered: Arc<tokio::sync::Notify>,
    release: std::sync::mpsc::Sender<()>,
}
#[cfg(test)]
impl RowBuildHold {
    pub(crate) async fn entered(&self) {
        self.entered.notified().await;
    }
}
#[cfg(test)]
impl Drop for RowBuildHold {
    fn drop(&mut self) {
        let _sent = self.release.send(());
    }
}

impl SearchIndex {
    #[cfg(test)]
    pub(crate) fn hold_row_building(&mut self) -> RowBuildHold {
        let entered = Arc::new(tokio::sync::Notify::new());
        let (release, receiver) = std::sync::mpsc::channel();
        self.row_build_pause = Some(Arc::new(RowBuildPause {
            entered: entered.clone(),
            release: std::sync::Mutex::new(Some(receiver)),
        }));
        RowBuildHold { entered, release }
    }

    /// Probes each later write. From then on the writer wait limit and the
    /// write limit of a write run on the probe's clock, which only the test
    /// advances, so neither passes while the database is slow.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn probe_writes(&mut self) -> Arc<WriteProbe> {
        let probe = Arc::new(WriteProbe::new());
        self.write_probe = Some(probe.clone());
        probe
    }

    /// Builds the write side over migrated domain persistence. The reconcile task
    /// runs a pass every `reconcile_interval`, and a pass retries a failed
    /// Generation or Authored Tool by the retry module's rule, whose waits
    /// start at that interval. The index reads the host's clock until
    /// [`Self::with_clock`] replaces it.
    #[must_use]
    pub fn new(database: Arc<Database>, reconcile_interval: Duration) -> Self {
        Self {
            database,
            writes: Arc::new(Mutex::new(())),
            write_limit: WRITE_LIMIT,
            writer_wait_limit: WRITER_WAIT_LIMIT,
            reconcile_interval,
            last_write: Arc::new(std::sync::Mutex::new(None)),
            in_flight: Arc::new(watch::Sender::new(0)),
            stop: Arc::new(watch::Sender::new(false)),
            running: Arc::new(watch::Sender::new(0)),
            recounts: Arc::new(statistics::PendingRecounts::default()),
            recount_delay: statistics::RECOUNT_DELAY,
            schedules_recounts: true,
            telemetry: Arc::new(telemetry::IndexTelemetry::default()),
            clock: Arc::new(coral_db::SystemClock),
            embedder: None,
            embedder_reusable_revisions: coral_embed::MANIFEST
                .reusable_embedder_revisions()
                .into_iter()
                .map(|revision| revision.as_str().to_owned())
                .collect(),
            embedder_retry_pause: embedder::RETRY_PAUSE,
            #[cfg(test)]
            row_build_pause: None,
            #[cfg(any(test, feature = "test-fixtures"))]
            write_probe: None,
            #[cfg(any(test, feature = "test-fixtures"))]
            inert: false,
            #[cfg(any(test, feature = "test-fixtures"))]
            stall_before_write: None,
        }
    }

    /// Replaces the system clock, so that bootstrap gives the index the
    /// Coral Instance's one clock and a test drives time: the stamp of each
    /// row and attempt, and the instant a pass compares each retry rule
    /// with. The write limits and the reconcile interval are spans the
    /// runtime's timer measures, not this clock.
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn coral_db::Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// Turns the vector side on: the Embedder runs beside the reconcile
    /// task, embeds with `model` once it holds one, on `cores` low-priority
    /// threads, and the reconcile task removes vectors whose Search Entity is
    /// gone. Saving or publishing a source never calls the model: only the
    /// Embedder does, in the background.
    #[must_use]
    pub fn with_embedder(
        mut self,
        model: tokio::sync::watch::Receiver<crate::ModelLoad>,
        cores: std::num::NonZeroUsize,
    ) -> Self {
        self.embedder = Some(Arc::new(EmbedderState::new(model, cores)));
        self
    }

    /// Replaces the pause before the Embedder retries a failed batch, so a
    /// test does not wait out the real one.
    #[cfg(any(test, feature = "test-fixtures"))]
    #[must_use]
    pub const fn with_embedder_retry_pause(mut self, pause: Duration) -> Self {
        self.embedder_retry_pause = pause;
        self
    }

    /// Replaces the Embedder revisions treated as reusable by text digest, so
    /// tests can exercise cross-revision promotion while `IndexText::ALL` has
    /// one variant. Remove this setter (and `embedder_reusable_revisions`) in
    /// #3781 once the second `IndexText` variant ships.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn with_embedder_reusable_revisions(mut self, revisions: Vec<String>) -> Self {
        self.embedder_reusable_revisions = revisions.into();
        self
    }

    /// Waits until the Embedder has finished a drain that started after
    /// every index write before this call, and every reconcile pass. Returns
    /// at once when the vector side is off. Waits for the model first, so a
    /// test awaits this only once the model is ready.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub async fn embedded(&self) {
        if let Some(embedder) = &self.embedder {
            embedder.drained().await;
        }
    }

    /// Builds the no-op stand-in for tests that need no index: every
    /// notification returns without a write, and [`Self::settled`] returns at
    /// once. The `test-fixtures` feature gates it, so production always has the
    /// real index.
    #[cfg(any(test, feature = "test-fixtures"))]
    #[must_use]
    pub fn inert(database: Arc<Database>) -> Self {
        Self {
            inert: true,
            // No pass runs on an inert index; the interval is never read.
            ..Self::new(database, Duration::from_mins(5))
        }
    }

    /// A Generation became its Provider's active Generation: prepares its
    /// entries from what the catalog stores, then writes the Generation's rows
    /// and its `complete` state row in one transaction. The committing
    /// workflow sends ids alone and never waits for the preparation (ADR
    /// 0017). A failed preparation or write leaves a `failed` state row, and
    /// the reconcile task retries the Generation when its retry rule is due.
    ///
    /// A Generation that another publication replaced before the write runs
    /// is skipped: the replacing publication's notification indexes its own.
    /// A Generation that a reconcile pass has already indexed is skipped too.
    pub fn index_generation(
        &self,
        workspace_id: WorkspaceId,
        provider_id: ProviderId,
        generation_id: ProviderGenerationId,
    ) {
        self.index_stored_generation(workspace_id, provider_id, Some(generation_id));
    }

    /// A Provider was renamed: prepares its active Generation's entries from
    /// what the catalog stores and rewrites that Generation's rows under the
    /// new name. The rename's response does not wait for the rebuild. A
    /// failed rebuild is logged, and the reconcile task re-indexes a Provider
    /// whose name differs from the indexed one.
    pub fn index_active_generation(&self, workspace_id: WorkspaceId, provider_id: ProviderId) {
        self.index_stored_generation(workspace_id, provider_id, None);
    }

    /// Prepares the Provider's active Generation from what the catalog stores
    /// and writes it, when it is still `expected`, if one is named.
    fn index_stored_generation(
        &self,
        workspace_id: WorkspaceId,
        provider_id: ProviderId,
        expected: Option<ProviderGenerationId>,
    ) {
        let span = generation_span(&workspace_id, &provider_id, expected.as_ref());
        let index = self.clone();
        self.spawn(span, async move {
            let _write = index.writes.lock().await;
            if index
                .holds_active_generation(&workspace_id, &provider_id, expected.as_ref())
                .await
            {
                skipped("already_indexed");
                return Ok(());
            }
            match index
                .prepare_stored_generation(&workspace_id, &provider_id)
                .await
            {
                Ok(Some(entries))
                    if expected
                        .as_ref()
                        .is_none_or(|expected| expected == entries.generation_id()) =>
                {
                    index.write_generation(&entries).await
                }
                // A later publication replaced the Generation; its own
                // notification follows.
                Ok(Some(_)) => {
                    skipped("generation_replaced");
                    Ok(())
                }
                // The Provider was deleted; its deletion's removal follows.
                Ok(None) => {
                    skipped("provider_deleted");
                    Ok(())
                }
                Err(error) => {
                    index
                        .fail_preparation(&workspace_id, &provider_id, expected.as_ref(), &error)
                        .await;
                    Err(error)
                }
            }
        });
    }

    /// Whether the index already holds the Provider's active Generation, when
    /// it is still `expected`, if one is named. Under load a pass reaches a
    /// Generation before its notification does, and rewriting it would spend
    /// the preparation and a turn at the writer on nothing. A failed read
    /// answers `false`, so the write goes ahead.
    async fn holds_active_generation(
        &self,
        workspace_id: &WorkspaceId,
        provider_id: &ProviderId,
        expected: Option<&ProviderGenerationId>,
    ) -> bool {
        let held = self
            .read_snapshot(async |transaction| {
                let active = coral_provider::workspace_active_generations_in_transaction(
                    transaction,
                    workspace_id,
                    Some(provider_id),
                )
                .await?;
                let Some(active) = active.first() else {
                    return Ok(false);
                };
                if expected.is_some_and(|expected| expected != active.generation_id()) {
                    return Ok(false);
                }
                let held = ToolIndexer.holds_current(transaction, active).await?;
                Ok(held)
            })
            .await;
        matches!(held, Ok(true))
    }

    /// Logs a failed preparation and records a `failed` state row for the
    /// Provider's active Generation, as a reconcile pass does, so the
    /// Provider does not read as pending until the next pass. Records
    /// nothing when the Provider is gone or `expected` was replaced.
    async fn fail_preparation(
        &self,
        workspace_id: &WorkspaceId,
        provider_id: &ProviderId,
        expected: Option<&ProviderGenerationId>,
        error: &IndexError,
    ) {
        match self.active_generation(workspace_id, provider_id).await {
            Ok(Some(active))
                if expected.is_none_or(|expected| expected == active.generation_id()) =>
            {
                self.fail_generation((&active).into(), error).await;
            }
            Ok(_) => {}
            Err(_) => {
                // TODO: an error monitor for failed index writes is still to be set up.
                tracing::error!(
                    coral.workspace.id = safe::id(&workspace_id),
                    coral.provider.id = safe::id(&provider_id),
                    coral.search.generation.id = expected.map(safe::id),
                    error.type = safe::kind(error.code()),
                    "failed to prepare a Provider Generation for the search index"
                );
            }
        }
    }

    /// The Provider's active Generation, or `None` when the Provider is gone.
    async fn active_generation(
        &self,
        workspace_id: &WorkspaceId,
        provider_id: &ProviderId,
    ) -> Result<Option<coral_provider::ActiveGeneration>, IndexError> {
        self.read_snapshot(async |transaction| {
            let active = coral_provider::workspace_active_generations_in_transaction(
                transaction,
                workspace_id,
                Some(provider_id),
            )
            .await?;
            Ok(active.into_iter().next())
        })
        .await
    }

    /// A Generation stopped being active: removes its rows and state row.
    /// Best effort; the reconcile task removes what this misses.
    pub fn remove_generation(&self, generation_id: ProviderGenerationId) {
        let span = tracing::info_span!(
            parent: None,
            "coral.search.remove_generation",
            coral.search.generation.id = safe::id(&generation_id),
            coral.search.write.trigger = Empty,
            error.type = Empty,
        );
        let index = self.clone();
        self.spawn(span, async move {
            let _write = index.writes.lock().await;
            let removal = ToolRemoval::Generation(generation_id.clone());
            let removed = index.erase(&ToolIndexer, &removal).await;
            if let Err(error) = &removed {
                // TODO: an error monitor for failed index writes is still to be set up.
                tracing::error!(
                    coral.search.generation.id = safe::id(&generation_id),
                    error.type = safe::kind(error.code()),
                    "failed to remove a Provider Generation from the search index"
                );
            }
            removed
        });
    }

    /// A Provider was deleted: removes the rows and state rows of all its
    /// Generations.
    pub fn remove_provider(&self, workspace_id: WorkspaceId, provider_id: ProviderId) {
        let span = tracing::info_span!(
            parent: None,
            "coral.search.remove_provider",
            coral.workspace.id = safe::id(&workspace_id),
            coral.provider.id = safe::id(&provider_id),
            coral.search.write.trigger = Empty,
            error.type = Empty,
        );
        let index = self.clone();
        self.spawn(span, async move {
            let _write = index.writes.lock().await;
            let removal = ToolRemoval::Provider {
                workspace_id: workspace_id.clone(),
                provider_id: provider_id.clone(),
            };
            let removed = index.erase(&ToolIndexer, &removal).await;
            if let Err(error) = &removed {
                // TODO: an error monitor for failed index writes is still to be set up.
                tracing::error!(
                    coral.workspace.id = safe::id(&workspace_id),
                    coral.provider.id = safe::id(&provider_id),
                    error.type = safe::kind(error.code()),
                    "failed to remove a Provider from the search index"
                );
            }
            removed
        });
    }

    /// An Authored Tool changed: a Private Tool was saved, saved over or
    /// deleted, or a Shared Tool was published or removed. Brings the index
    /// in line with the Tool as it stands when the write runs. The
    /// committing workflow sends ids alone, so a notification may run late,
    /// twice or out of order, and may be lost: a reconcile pass finds the
    /// same difference.
    ///
    /// The write upserts the Tool's row and removes the `failed` state row
    /// an earlier attempt left, or removes both when the Tool is gone. A
    /// failed attempt rolls back, removes the Tool's row, and leaves a
    /// `failed` state row.
    pub fn sync_authored_tool(&self, workspace_id: WorkspaceId, id: impl Into<AuthoredToolId>) {
        let id = id.into();
        let span = authored_tool_span(&workspace_id, &id);
        let index = self.clone();
        self.spawn(span, async move {
            let _write = index.writes.lock().await;
            index
                .sync_authored_tool_held(&workspace_id, &id)
                .await
                .map(drop)
        });
    }

    /// Brings the index in line with one Authored Tool. The caller holds
    /// the mutex. Answers whether it indexed the Tool.
    async fn sync_authored_tool_held(
        &self,
        workspace_id: &WorkspaceId,
        id: &AuthoredToolId,
    ) -> Result<bool, IndexError> {
        let now = self.clock.now();
        let sync = self
            .read_snapshot(async |transaction| {
                AuthoredToolIndexer
                    .sync(transaction, workspace_id, id, now)
                    .await
            })
            .await;
        let sync = sync.inspect_err(|error| {
            // TODO: an error monitor for failed index writes is still to be set up.
            tracing::error!(
                coral.workspace.id = safe::id(&workspace_id),
                coral.private_tool.id = id.private().map(safe::id),
                coral.shared_tool.id = id.shared().map(safe::id),
                error.type = safe::kind(error.code()),
                "failed to read an Authored Tool before syncing it"
            );
        })?;
        match sync {
            AuthoredToolSync::Index(entry) => self.write_authored_tool(&entry).await.map(|()| true),
            AuthoredToolSync::Remove(removal) => {
                self.erase(&AuthoredToolIndexer, &removal)
                    .await
                    .inspect_err(|error| {
                        // TODO: an error monitor for failed index writes is still to be set up.
                        tracing::error!(
                            coral.workspace.id = safe::id(&workspace_id),
                            coral.private_tool.id = id.private().map(safe::id),
                            coral.shared_tool.id = id.shared().map(safe::id),
                            error.type = safe::kind(error.code()),
                            "failed to remove an Authored Tool from the search index"
                        );
                    })?;
                Ok(false)
            }
            AuthoredToolSync::Nothing => {
                skipped("nothing_to_sync");
                Ok(false)
            }
        }
    }

    /// Waits until notified writes, the statistics recounts they scheduled,
    /// and committed visibility observations finish. A scheduled recount runs
    /// at once rather than after its delay.
    ///
    /// A caller that must observe the index after a notification, a test
    /// above all, awaits this first.
    pub async fn settled(&self) {
        self.recounts.flush();
        let mut in_flight = self.in_flight.subscribe();
        // This index holds the sender, so the channel stays open while this
        // waits and the wait cannot fail.
        drop(in_flight.wait_for(|writes| *writes == 0).await);
    }

    /// Stops the index for good: a later notification starts no write, and
    /// each task the index runs ends at its next await. A write that ends
    /// there rolls back its open transaction and records no failure; the
    /// reconcile pass after the next start indexes what it would have
    /// written (ADR 0017). Returns at once; [`Self::stopped`] waits for the
    /// tasks to end.
    pub fn stop(&self) {
        self.stop.send_replace(true);
    }

    /// Waits until no task of the index runs. Call it after [`Self::stop`],
    /// before the Tokio runtime shuts down.
    ///
    /// An index write builds its rows in `tokio::task::block_in_place`,
    /// which hands the worker's other tasks to a new thread. A runtime that
    /// shuts down meanwhile also shuts down its timer, and the write's poll
    /// still runs on to its next timer, where Tokio panics. This wait ends
    /// only after each task has stopped polling.
    pub async fn stopped(&self) {
        let mut running = self.running.subscribe();
        // This index holds the sender, so the channel stays open while this
        // waits and the wait cannot fail.
        drop(running.wait_for(|tasks| *tasks == 0).await);
    }

    /// Runs `work` until it ends or the index stops, whichever is first.
    /// The task that runs it counts as running from this call until `work`
    /// is dropped. Every task the index spawns runs its work through this,
    /// so that [`Self::stopped`] waits for it.
    fn until_stopped<W: Future<Output = ()>>(&self, work: W) -> impl Future<Output = ()> + use<W> {
        // Counted before the task exists, so a stop never sees it missing.
        self.running.send_modify(|tasks| *tasks += 1);
        let running = InFlightWork(self.running.clone());
        let mut stop = self.stop.subscribe();
        async move {
            let _running = running;
            tokio::select! {
                // A stopped index starts no more work, even work that is ready.
                biased;
                // The work holds a clone of the index, so the sender outlives
                // this wait.
                _stopped = stop.wait_for(|stopped| *stopped) => {}
                () = work => {}
            }
        }
    }

    /// Runs one write in the background after the previously notified one,
    /// counted until it finishes. The write logs to the caller's subscriber
    /// and runs in `span`, the root of a trace of its own that links to the
    /// caller's span. A failed write marks `span` failed; it has already
    /// logged and recorded its error.
    ///
    /// Tasks reach the mutex in no fixed order, so each write first awaits its
    /// predecessor: a rename's rewrite and a later removal of the same
    /// Generation then land in the order they were notified.
    fn spawn(
        &self,
        span: tracing::Span,
        write: impl Future<Output = Result<(), IndexError>> + Send + 'static,
    ) {
        #[cfg(any(test, feature = "test-fixtures"))]
        if self.inert {
            return;
        }
        if *self.stop.borrow() {
            return;
        }
        // The write outlives the notifier's span, so it runs in a root span
        // of its own and links back.
        coral_telemetry::link_to_current(&span);
        self.in_flight.send_modify(|writes| *writes += 1);
        let in_flight = InFlightWork(self.in_flight.clone());
        // No code panics while holding this lock, so a poisoned one still
        // holds a valid handle.
        let mut last_write = self
            .last_write
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let previous = last_write.take();
        let write = self.until_stopped(async move {
            let _in_flight = in_flight;
            if let Some(previous) = previous {
                // A predecessor that panicked has finished all the same.
                drop(previous.await);
            }
            drop(in_write_span(span, WriteTrigger::Notified, write).await);
        });
        *last_write = Some(tokio::spawn(write.with_current_subscriber()));
    }

    /// Replaces both default limits of each index write, the two-minute
    /// write and the one-minute wait for the writer, with `limit`. A test can
    /// shorten them rather than wait out the real ones; a search-quality eval
    /// can lengthen them to index a Provider too large for the default.
    #[cfg(any(test, feature = "test-fixtures"))]
    #[must_use]
    pub const fn with_write_limit(mut self, limit: Duration) -> Self {
        self.write_limit = limit;
        self.writer_wait_limit = limit;
        self
    }

    /// Replaces the delay between the first change of a Workspace's rows and
    /// its statistics recount, so a test can observe the rows before the
    /// recount.
    #[cfg(any(test, feature = "test-fixtures"))]
    #[must_use]
    pub const fn with_recount_delay(mut self, delay: Duration) -> Self {
        self.recount_delay = delay;
        self
    }

    /// Pauses each later write for `stall` once it has built its rows,
    /// before it begins its transaction, so a test can stand in for a slow
    /// row build.
    #[cfg(any(test, feature = "test-fixtures"))]
    #[must_use]
    pub const fn with_stall_before_write(mut self, stall: Duration) -> Self {
        self.stall_before_write = Some(stall);
        self
    }

    /// Writes one Generation's entries, then logs each search warning their
    /// preparation left. A failure is logged and recorded, then returned.
    /// The caller holds the mutex. Records the Generation on its write span,
    /// which named none, or an older one, before the entries were prepared.
    pub(crate) async fn write_generation(
        &self,
        entries: &GenerationEntries,
    ) -> Result<(), IndexError> {
        tracing::Span::current().record(
            "coral.search.generation.id",
            safe::id(entries.generation_id()),
        );
        let rows = match self.write(&ToolIndexer, entries).await {
            Ok(rows) => rows,
            Err(error) => {
                self.fail_generation(entries.into(), &error).await;
                return Err(error);
            }
        };
        for (_, warning) in rows.warnings() {
            tracing::warn!(
                coral.workspace.id = safe::id(&entries.workspace_id()),
                coral.provider.id = safe::id(&entries.provider_id()),
                coral.search.generation.id = safe::id(&entries.generation_id()),
                coral.search.warning.code = safe::id(warning.diagnostic_code()),
                "a Tool was indexed with a catalog warning"
            );
        }
        Ok(())
    }

    /// Writes one Authored Tool's entry. A failure is logged and recorded,
    /// then returned. The caller holds the mutex.
    async fn write_authored_tool(&self, entry: &AuthoredToolEntry) -> Result<(), IndexError> {
        let Err(error) = self.write(&AuthoredToolIndexer, entry).await else {
            return Ok(());
        };
        // TODO: an error monitor for failed index writes is still to be set up.
        tracing::error!(
            coral.workspace.id = safe::id(&entry.workspace_id()),
            coral.private_tool.id = entry.id().private().map(safe::id),
            coral.shared_tool.id = entry.id().shared().map(safe::id),
            error.type = safe::kind(error.code()),
            "failed to index an Authored Tool"
        );
        if let Err(record_error) = self.record_failed_authored_tool(entry, &error).await {
            tracing::error!(
                coral.workspace.id = safe::id(&entry.workspace_id()),
                coral.private_tool.id = entry.id().private().map(safe::id),
                coral.shared_tool.id = entry.id().shared().map(safe::id),
                error.type = safe::kind(record_error.code()),
                "failed to record a failed Authored Tool index attempt"
            );
        }
        Err(error)
    }

    /// Logs a failed Generation attempt and records its `failed` state row.
    async fn fail_generation(&self, generation: AttemptedGeneration<'_>, error: &IndexError) {
        // TODO: an error monitor for failed index writes is still to be set up.
        tracing::error!(
            coral.workspace.id = safe::id(&generation.workspace_id()),
            coral.provider.id = safe::id(&generation.provider_id()),
            coral.search.generation.id = safe::id(&generation.generation_id()),
            error.type = safe::kind(error.code()),
            "failed to index a Provider Generation"
        );
        if let Err(record_error) = self.record_failed_generation(generation, error).await {
            tracing::error!(
                coral.workspace.id = safe::id(&generation.workspace_id()),
                coral.provider.id = safe::id(&generation.provider_id()),
                coral.search.generation.id = safe::id(&generation.generation_id()),
                error.type = safe::kind(record_error.code()),
                "failed to record a failed Provider Generation index attempt"
            );
        }
    }

    /// Runs one transaction's work within the write limit. A write that
    /// overruns is dropped, and dropping its transaction rolls it back.
    async fn within_limit<T>(
        &self,
        write: impl Future<Output = Result<T, IndexError>>,
    ) -> Result<T, IndexError> {
        tokio::time::timeout(self.write_limit, write)
            .await
            .map_err(|_elapsed| IndexError::TimedOut(self.write_limit))?
    }

    /// Runs `work` until `limit` passes, and answers `None` when the limit
    /// passes first. Dropping the work rolls back its transaction.
    async fn before_limit<T>(&self, limit: Duration, work: impl Future<Output = T>) -> Option<T> {
        #[cfg(any(test, feature = "test-fixtures"))]
        if let Some(probe) = &self.write_probe {
            return probe.before_limit(limit, work).await;
        }
        tokio::time::timeout(limit, work).await.ok()
    }

    /// Tells a test's probe that the write is at `point`.
    #[cfg(any(test, feature = "test-fixtures"))]
    async fn at(&self, point: WritePoint) {
        if let Some(probe) = &self.write_probe {
            probe.at(point).await;
        }
    }

    /// Runs `read` in one read snapshot, within the write limit, and rolls
    /// the snapshot back. A read takes no write lock, so it never queues for
    /// the writer.
    async fn read_snapshot<T>(
        &self,
        read: impl AsyncFnOnce(&mut Transaction<'_>) -> Result<T, IndexError>,
    ) -> Result<T, IndexError> {
        self.within_limit(async {
            let mut transaction = self.database.begin_read_snapshot().await?;
            let value = read(&mut transaction).await?;
            transaction.rollback().await?;
            Ok(value)
        })
        .await
    }

    /// Writes one entry under its Workspace's lock. It builds the entry's
    /// rows before it begins: on `SQLite` the write holds the one writer of
    /// the process, which every other write waits for, so the text work must
    /// not hold it. The wait to begin and to take the lock has a limit of its
    /// own, so a write that waited long for another writer still has its
    /// whole write limit. A write that overruns
    /// its wait fails as [`IndexError::WriterBusy`], which may pass on a
    /// later try. A write that overruns after it takes the lock fails as
    /// [`IndexError::Overran`], which repeats until something changes. A
    /// write that took the lock records how long it waited and wrote on its
    /// write span. Once it commits, it schedules the Workspace's statistics
    /// recount. Returns the rows it wrote.
    async fn write<'e, I: EntityIndexer + 'e>(
        &self,
        indexer: &I,
        entry: &'e I::Entry,
    ) -> Result<I::Rows<'e>, IndexError> {
        let workspace_id = indexer.workspace_id(entry);
        #[cfg(any(test, feature = "test-fixtures"))]
        let _ended = self.write_probe.as_deref().map(WriteProbe::starts);
        let rows = without_starving_other_tasks(|| {
            #[cfg(test)]
            if let Some(pause) = &self.row_build_pause {
                let receiver = pause.release.lock().unwrap().take();
                if let Some(receiver) = receiver {
                    pause.entered.notify_one();
                    let _released = receiver.recv_timeout(Duration::from_secs(5));
                }
            }
            indexer.rows(entry)
        })?;
        #[cfg(any(test, feature = "test-fixtures"))]
        if let Some(stall) = self.stall_before_write {
            tokio::time::sleep(stall).await;
        }
        #[cfg(any(test, feature = "test-fixtures"))]
        self.at(WritePoint::BuiltRows).await;
        let started = Instant::now();
        let mut transaction = self
            .before_limit(self.writer_wait_limit, async {
                #[cfg(any(test, feature = "test-fixtures"))]
                self.at(WritePoint::WaitingForWriter).await;
                let mut transaction = self.database.begin().await?;
                if let Err(error) = indexer::lock_workspace(&mut transaction, workspace_id).await {
                    rollback(transaction).await;
                    return Err(error);
                }
                Ok(transaction)
            })
            .await
            .ok_or(IndexError::WriterBusy(self.writer_wait_limit))??;
        let locked = Instant::now();
        // Borrowed, so the rows outlive the `async move` write and return.
        let written_rows = &rows;
        let write = async move {
            #[cfg(any(test, feature = "test-fixtures"))]
            self.at(WritePoint::HoldsLock).await;
            let effect = match indexer
                .index(&mut transaction, entry, written_rows, self.clock.as_ref())
                .await
            {
                Ok(effect) => effect,
                Err(error) => {
                    rollback(transaction).await;
                    return Err(error);
                }
            };
            transaction.commit().await?;
            Ok((effect, self.clock.now()))
        };
        let written = self
            .before_limit(self.write_limit, write)
            .await
            .unwrap_or(Err(IndexError::Overran(self.write_limit)));
        let span = tracing::Span::current();
        span.record(
            "coral.search.writer_wait_ms",
            safe::number(millis(locked - started)),
        );
        span.record(
            "coral.search.write_ms",
            safe::number(millis(locked.elapsed())),
        );
        let (effect, committed_at) = written?;
        self.rows_changed(workspace_id);
        self.wake_embedder();
        self.observe_committed_visibility(workspace_id.clone(), effect, committed_at);
        Ok(rows)
    }

    /// Verification is best effort and independently scheduled. It neither
    /// holds the write mutex nor becomes a predecessor of the next write.
    fn observe_committed_visibility(
        &self,
        workspace: WorkspaceId,
        effect: indexer::IndexEffect,
        committed_at: UnixNanos,
    ) {
        if effect.catalog().is_none() || !metric::enabled() {
            return;
        }
        let index = self.clone();
        self.in_flight.send_modify(|work| *work += 1);
        let work = InFlightWork(self.in_flight.clone());
        let span = tracing::info_span!(parent: None, "coral.search.verify_visibility");
        coral_telemetry::link_to_current(&span);
        let observe = async move {
            let _work = work;
            let Some(target) = effect.catalog() else {
                return;
            };
            let check = async {
                let mut tx = index.database.begin_read_snapshot().await?;
                let active = coral_provider::workspace_active_generations_in_transaction(
                    &mut tx,
                    &workspace,
                    Some(&target.provider_id),
                )
                .await?;
                tx.rollback().await?;
                Ok::<_, IndexError>(
                    active
                        .iter()
                        .any(|active| active.generation_id() == &target.generation_id),
                )
            };
            match tokio::time::timeout(Duration::from_secs(1), check).await {
                Ok(Ok(true)) => {}
                Ok(Ok(false)) => return,
                Ok(Err(error)) => {
                    tracing::warn!(error.type = safe::kind(error.code()), "could not verify committed catalog visibility; sample omitted");
                    return;
                }
                Err(_elapsed) => {
                    tracing::warn!(error.type = "timed_out", "committed catalog visibility check timed out; sample omitted");
                    return;
                }
            }
            match effect {
                indexer::IndexEffect::FirstVisible {
                    published_at, path, ..
                } => {
                    if let Some(elapsed) = elapsed_at(published_at, committed_at) {
                        metric::publication_visible(path, elapsed);
                    }
                }
                indexer::IndexEffect::Recovered {
                    unavailable_since, ..
                } => {
                    if let Some(elapsed) = elapsed_at(unavailable_since, committed_at) {
                        metric::index_recovered(elapsed);
                    }
                }
                indexer::IndexEffect::Updated => {}
            }
        };
        let _observation = tokio::spawn(
            self.until_stopped(observe.instrument(span))
                .with_current_subscriber(),
        );
    }

    /// Removes what `removal` names in a transaction of its own, then
    /// schedules the statistics recount of the Workspace it changed.
    async fn erase<I: EntityIndexer>(
        &self,
        indexer: &I,
        removal: &I::Removal,
    ) -> Result<(), IndexError> {
        let changed = self
            .within_limit(async {
                let mut transaction = self.database.begin().await?;
                let changed = match indexer.remove(&mut transaction, removal).await {
                    Ok(changed) => changed,
                    Err(error) => {
                        rollback(transaction).await;
                        return Err(error);
                    }
                };
                transaction.commit().await?;
                Ok(changed)
            })
            .await?;
        if let Some(workspace_id) = changed {
            self.rows_changed(&workspace_id);
        }
        Ok(())
    }

    /// Begins a write, waiting again while the writer is busy, in this
    /// process or another. A write that overran its limit keeps the writer
    /// until its statement ends, and the failure it leaves must still be
    /// recorded. The caller's limit bounds the wait.
    async fn begin_when_writer_free(&self) -> Result<Transaction<'_>, IndexError> {
        loop {
            match self.database.begin().await {
                Err(error) if error.is_serialization_conflict() => {}
                begun => return Ok(begun?),
            }
        }
    }

    async fn record_failed_generation(
        &self,
        generation: AttemptedGeneration<'_>,
        error: &IndexError,
    ) -> Result<(), IndexError> {
        let removed = self
            .within_limit(async {
                let mut transaction = self.begin_when_writer_free().await?;
                let removed = tools::record_failed_attempt(
                    &mut transaction,
                    generation,
                    error,
                    self.reconcile_interval,
                    self.clock.as_ref(),
                )
                .await?;
                transaction.commit().await?;
                Ok(removed)
            })
            .await?;
        if removed {
            self.rows_changed(generation.workspace_id());
        }
        Ok(())
    }
    async fn record_failed_authored_tool(
        &self,
        entry: &AuthoredToolEntry,
        error: &IndexError,
    ) -> Result<(), IndexError> {
        let removed = self
            .within_limit(async {
                let mut transaction = self.begin_when_writer_free().await?;
                let removed = authored_tools::record_failed_attempt(
                    &mut transaction,
                    entry,
                    error,
                    self.reconcile_interval,
                    self.clock.as_ref(),
                )
                .await?;
                transaction.commit().await?;
                Ok(removed)
            })
            .await?;
        if removed {
            self.rows_changed(entry.workspace_id());
        }
        Ok(())
    }
}

/// The span of one Provider Generation's index write, notified or made by a
/// reconcile pass. The write records the Generation it prepared when none was
/// named, how long it waited for the writer and wrote, or why it wrote
/// nothing.
fn generation_span(
    workspace_id: &WorkspaceId,
    provider_id: &ProviderId,
    generation_id: Option<&ProviderGenerationId>,
) -> tracing::Span {
    tracing::info_span!(
        parent: None,
        "coral.search.index_generation",
        coral.workspace.id = safe::id(&workspace_id),
        coral.provider.id = safe::id(&provider_id),
        coral.search.generation.id = generation_id.map(safe::id),
        coral.search.skipped = Empty,
        coral.search.writer_wait_ms = Empty,
        coral.search.write_ms = Empty,
        coral.search.write.trigger = Empty,
        error.type = Empty,
    )
}

/// The span of one Authored Tool's sync, notified or made by a reconcile
/// pass, named after the Tool's kind. The sync records how long it waited for
/// the writer and wrote, or why it wrote nothing.
fn authored_tool_span(workspace_id: &WorkspaceId, id: &AuthoredToolId) -> tracing::Span {
    match id {
        AuthoredToolId::Private(id) => tracing::info_span!(
            parent: None,
            "coral.search.sync_private_tool",
            coral.workspace.id = safe::id(&workspace_id),
            coral.private_tool.id = safe::id(&id),
            coral.search.skipped = Empty,
            coral.search.writer_wait_ms = Empty,
            coral.search.write_ms = Empty,
            coral.search.write.trigger = Empty,
            error.type = Empty,
        ),
        AuthoredToolId::Shared(id) => tracing::info_span!(
            parent: None,
            "coral.search.sync_shared_tool",
            coral.workspace.id = safe::id(&workspace_id),
            coral.shared_tool.id = safe::id(&id),
            coral.search.skipped = Empty,
            coral.search.writer_wait_ms = Empty,
            coral.search.write_ms = Empty,
            coral.search.write.trigger = Empty,
            error.type = Empty,
        ),
    }
}

/// Records on the current write span why the write wrote nothing.
fn skipped(reason: &'static str) {
    tracing::Span::current().record("coral.search.skipped", safe::kind(reason));
}

/// What started an index write, recorded on its span, so a trace query can
/// tell the writes a reconcile pass had to repair from those a change
/// notified.
#[derive(Debug, Clone, Copy)]
enum WriteTrigger {
    /// A committing workflow's notification.
    Notified,
    /// A reconcile pass.
    Reconcile,
    /// Committed writes that changed a Workspace's rows: a statistics
    /// recount.
    RowsChanged,
}

impl WriteTrigger {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Notified => "notified",
            Self::Reconcile => "reconcile",
            Self::RowsChanged => "rows_changed",
        }
    }
}

/// Runs one write in `span`, a root span, records its `trigger`, links it to
/// the current span, such as a reconcile pass's, and marks it with the
/// error's kind when the write fails. The write is boxed, so a pass's
/// future holds one pointer for it rather than a second copy.
fn in_write_span<T>(
    span: tracing::Span,
    trigger: WriteTrigger,
    write: impl Future<Output = Result<T, IndexError>>,
) -> impl Future<Output = Result<T, IndexError>> {
    span.record("coral.search.write.trigger", safe::kind(trigger.as_str()));
    coral_telemetry::link_to_current(&span);
    let write = Box::pin(write.instrument(span.clone()));
    async move {
        let written = write.await;
        if let Err(error) = &written {
            coral_telemetry::record_failure(&span, error.code());
        }
        written
    }
}

/// Rolls back a failed write. A failed rollback is logged on its own, so the
/// caller still reports the write's error, the cause.
async fn rollback(transaction: Transaction<'_>) {
    if let Err(error) = transaction.rollback().await {
        tracing::error!(
            error.type = safe::kind(error.code()),
            "failed to roll back a search index write"
        );
    }
}

/// Runs `work`, which computes without awaiting, while the runtime's other
/// tasks go on. A large Generation's rows take a minute to build. The worker
/// that builds them would otherwise run nothing else for that long, and the
/// runtime may accept no connection meanwhile, however many workers it has:
/// the Coral Instance then fails its health checks.
///
/// On the multi-thread runtime the worker first hands its other tasks to
/// another thread. A current-thread runtime, which only tests use, has none
/// to hand them to, so `work` runs where it is. The rows borrow from their
/// entry, so they cannot move to a blocking task of their own.
fn without_starving_other_tasks<T>(work: impl FnOnce() -> T) -> T {
    use tokio::runtime::{Handle, RuntimeFlavor};
    if matches!(
        Handle::current().runtime_flavor(),
        RuntimeFlavor::MultiThread
    ) {
        tokio::task::block_in_place(work)
    } else {
        work()
    }
}

/// A duration in whole milliseconds, for a span field.
fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Counts one piece of work in its counter until dropped, so work that
/// panics or is dropped still stops counting.
struct InFlightWork(Arc<watch::Sender<usize>>);

impl Drop for InFlightWork {
    fn drop(&mut self) {
        self.0.send_modify(|writes| *writes -= 1);
    }
}

fn elapsed_at(since: UnixNanos, committed_at: UnixNanos) -> Option<Duration> {
    let elapsed = committed_at.get().checked_sub(since.get())?;
    Some(Duration::from_nanos(u64::try_from(elapsed).ok()?))
}
