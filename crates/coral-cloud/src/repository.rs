//! Persistence for `cloud_state` and `cloud_execution_buckets`.

use std::time::Duration;

use coral_db::{Transaction, UnixNanos};
use sea_query::{Cond, Expr, ExprTrait as _, Iden, OnConflict, Order, Query};

use crate::{CloudError, CloudStateSnapshot, ExecutionsPausedReason};
use coral_edition::Edition;

pub(crate) const BUCKET_SPAN: Duration = Duration::from_mins(5);
/// Control Plane rejects buckets older than 35 days (`840` hours; `coral-cloud#618`).
pub(crate) const MAX_BUCKET_AGE: Duration = Duration::from_hours(840);
/// Synced buckets older than 1 hour cannot receive new increments and are pruned.
const SYNCED_BUCKET_RETENTION: Duration = Duration::from_hours(1);
const BUCKET_SPAN_NANOS: i64 = 300_000_000_000;
const _: () = assert!(BUCKET_SPAN.as_secs() * 1_000_000_000 == 300_000_000_000);

#[derive(Iden)]
enum CloudState {
    Table,
    Singleton,
    Revision,
    Plan,
    FeaturesJson,
    ExecutionsPausedReason,
    SyncedAt,
}

#[derive(Iden)]
enum CloudExecutionBuckets {
    Table,
    BucketStart,
    Count,
    SyncedCount,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ExecutionBucket {
    pub bucket_start: UnixNanos,
    pub count: i64,
}

#[derive(sqlx::FromRow)]
struct ExecutionBucketRow {
    bucket_start: UnixNanos,
    count: i64,
}

pub(crate) const fn align_bucket_start(at: UnixNanos) -> UnixNanos {
    UnixNanos::new(at.get().div_euclid(BUCKET_SPAN_NANOS) * BUCKET_SPAN_NANOS)
}

pub(crate) async fn increment_bucket(
    tx: &mut Transaction<'_>,
    accepted_at: UnixNanos,
) -> Result<(), coral_db::Error> {
    let bucket_start = align_bucket_start(accepted_at);
    tx.execute(
        Query::insert()
            .into_table(CloudExecutionBuckets::Table)
            .columns([
                CloudExecutionBuckets::BucketStart,
                CloudExecutionBuckets::Count,
                CloudExecutionBuckets::SyncedCount,
            ])
            .values_panic([Expr::val(bucket_start), Expr::val(1_i64), Expr::val(0_i64)])
            .on_conflict(
                OnConflict::column(CloudExecutionBuckets::BucketStart)
                    .value(
                        CloudExecutionBuckets::Count,
                        Expr::col((CloudExecutionBuckets::Table, CloudExecutionBuckets::Count))
                            .add(1_i64),
                    )
                    .to_owned(),
            )
            .to_owned(),
    )
    .await?;
    Ok(())
}

pub(crate) async fn unsynced_buckets(
    tx: &mut Transaction<'_>,
    min_bucket_start: UnixNanos,
    limit: usize,
) -> Result<Vec<ExecutionBucket>, CloudError> {
    let limit_u64 = u64::try_from(limit)
        .map_err(|_error| CloudError::CorruptData("invalid unsynced bucket limit"))?;
    let rows: Vec<ExecutionBucketRow> = tx
        .fetch_all(
            Query::select()
                .columns([
                    CloudExecutionBuckets::BucketStart,
                    CloudExecutionBuckets::Count,
                ])
                .from(CloudExecutionBuckets::Table)
                .and_where(
                    Expr::col(CloudExecutionBuckets::Count)
                        .gt(Expr::col(CloudExecutionBuckets::SyncedCount)),
                )
                .and_where(Expr::col(CloudExecutionBuckets::BucketStart).gte(min_bucket_start))
                .order_by(CloudExecutionBuckets::BucketStart, Order::Asc)
                .limit(limit_u64)
                .to_owned(),
        )
        .await?;
    let mut buckets = Vec::with_capacity(rows.len());
    for row in rows {
        if row.count < 0 || row.bucket_start.get().rem_euclid(BUCKET_SPAN_NANOS) != 0 {
            return Err(CloudError::CorruptData(
                "invalid cloud_execution_buckets row",
            ));
        }
        buckets.push(ExecutionBucket {
            bucket_start: row.bucket_start,
            count: row.count,
        });
    }
    Ok(buckets)
}

pub(crate) async fn advance_synced_buckets(
    tx: &mut Transaction<'_>,
    sent: &[ExecutionBucket],
) -> Result<(), CloudError> {
    for bucket in sent {
        tx.execute(
            Query::update()
                .table(CloudExecutionBuckets::Table)
                .value(CloudExecutionBuckets::SyncedCount, bucket.count)
                .and_where(Expr::col(CloudExecutionBuckets::BucketStart).eq(bucket.bucket_start))
                .and_where(Expr::col(CloudExecutionBuckets::SyncedCount).lt(bucket.count))
                .to_owned(),
        )
        .await?;
    }
    Ok(())
}

pub(crate) async fn prune_buckets(
    tx: &mut Transaction<'_>,
    now: UnixNanos,
    min_unsynced_bucket_start: UnixNanos,
) -> Result<(), CloudError> {
    let synced_cutoff = now
        .checked_sub(SYNCED_BUCKET_RETENTION)
        .unwrap_or(UnixNanos::new(0));
    tx.execute(
        Query::delete()
            .from_table(CloudExecutionBuckets::Table)
            .cond_where(
                Cond::any()
                    .add(
                        Expr::col(CloudExecutionBuckets::BucketStart).lt(min_unsynced_bucket_start),
                    )
                    .add(
                        Cond::all()
                            .add(
                                Expr::col(CloudExecutionBuckets::Count)
                                    .eq(Expr::col(CloudExecutionBuckets::SyncedCount)),
                            )
                            .add(Expr::col(CloudExecutionBuckets::BucketStart).lt(synced_cutoff)),
                    ),
            )
            .to_owned(),
    )
    .await?;
    Ok(())
}

// Keep the two existing storage spellings while the previous release shares this
// database. They encode Edition alone, regardless of the Subscription's Plan.
const fn stored_edition(edition: Edition) -> &'static str {
    match edition {
        Edition::Community => "team",
        Edition::Enterprise => "enterprise",
    }
}

pub(crate) struct StoredCloudState {
    pub revision: i64,
    pub snapshot: CloudStateSnapshot,
    pub synced_at: UnixNanos,
}

#[derive(sqlx::FromRow)]
struct CloudStateRow {
    revision: i64,
    plan: String,
    features_json: String,
    executions_paused_reason: Option<String>,
    synced_at: UnixNanos,
}

impl TryFrom<CloudStateRow> for StoredCloudState {
    type Error = CloudError;

    fn try_from(row: CloudStateRow) -> Result<Self, Self::Error> {
        if row.revision < 1 {
            return Err(CloudError::CorruptData("invalid cloud_state.revision"));
        }
        let edition = match row.plan.as_str() {
            "team" => Edition::Community,
            "enterprise" => Edition::Enterprise,
            _ => return Err(CloudError::CorruptData("unrecognized cloud_state.plan")),
        };
        let features: Vec<String> = serde_json::from_str(&row.features_json)
            .map_err(|_error| CloudError::CorruptData("invalid cloud_state.features_json"))?;
        let executions_paused_reason = match row.executions_paused_reason.as_deref() {
            None => None,
            Some(raw) => Some(ExecutionsPausedReason::parse(raw).ok_or(
                CloudError::CorruptData("unrecognized cloud_state.executions_paused_reason"),
            )?),
        };
        Ok(Self {
            revision: row.revision,
            snapshot: CloudStateSnapshot {
                edition,
                features,
                executions_paused_reason,
            },
            synced_at: row.synced_at,
        })
    }
}

pub(crate) async fn load_state(
    tx: &mut Transaction<'_>,
) -> Result<Option<StoredCloudState>, CloudError> {
    let row: Option<CloudStateRow> = tx
        .fetch_optional(
            Query::select()
                .columns([
                    CloudState::Revision,
                    CloudState::Plan,
                    CloudState::FeaturesJson,
                    CloudState::ExecutionsPausedReason,
                    CloudState::SyncedAt,
                ])
                .from(CloudState::Table)
                .and_where(Expr::col(CloudState::Singleton).eq(1_i64))
                .to_owned(),
        )
        .await?;
    row.map(StoredCloudState::try_from).transpose()
}

pub(crate) async fn upsert_authoritative_state(
    tx: &mut Transaction<'_>,
    snapshot: &CloudStateSnapshot,
    synced_at: UnixNanos,
) -> Result<StoredCloudState, CloudError> {
    let features_json = serde_json::to_string(&snapshot.features)
        .map_err(|_error| CloudError::CorruptData("failed to encode cloud_state.features_json"))?;
    let paused = snapshot
        .executions_paused_reason
        .map(ExecutionsPausedReason::as_str);
    tx.execute(
        Query::insert()
            .into_table(CloudState::Table)
            .columns([
                CloudState::Singleton,
                CloudState::Revision,
                CloudState::Plan,
                CloudState::FeaturesJson,
                CloudState::ExecutionsPausedReason,
                CloudState::SyncedAt,
            ])
            .values_panic([
                Expr::val(1_i64),
                Expr::val(1_i64),
                Expr::val(stored_edition(snapshot.edition)),
                Expr::val(features_json),
                Expr::val(paused),
                Expr::val(synced_at),
            ])
            .on_conflict(
                OnConflict::column(CloudState::Singleton)
                    .value(
                        CloudState::Revision,
                        Expr::col((CloudState::Table, CloudState::Revision)).add(1_i64),
                    )
                    .update_columns([
                        CloudState::Plan,
                        CloudState::FeaturesJson,
                        CloudState::ExecutionsPausedReason,
                        CloudState::SyncedAt,
                    ])
                    .to_owned(),
            )
            .to_owned(),
    )
    .await?;
    load_state(tx).await?.ok_or(CloudError::CorruptData(
        "missing cloud_state row after upsert",
    ))
}

pub(crate) async fn upsert_polled_state(
    tx: &mut Transaction<'_>,
    snapshot: &CloudStateSnapshot,
    synced_at: UnixNanos,
    observed_revision: Option<i64>,
) -> Result<StoredCloudState, CloudError> {
    let features_json = serde_json::to_string(&snapshot.features)
        .map_err(|_error| CloudError::CorruptData("failed to encode cloud_state.features_json"))?;
    let paused = snapshot
        .executions_paused_reason
        .map(ExecutionsPausedReason::as_str);
    match observed_revision {
        None => {
            tx.execute(
                Query::insert()
                    .into_table(CloudState::Table)
                    .columns([
                        CloudState::Singleton,
                        CloudState::Revision,
                        CloudState::Plan,
                        CloudState::FeaturesJson,
                        CloudState::ExecutionsPausedReason,
                        CloudState::SyncedAt,
                    ])
                    .values_panic([
                        Expr::val(1_i64),
                        Expr::val(1_i64),
                        Expr::val(stored_edition(snapshot.edition)),
                        Expr::val(features_json),
                        Expr::val(paused),
                        Expr::val(synced_at),
                    ])
                    .on_conflict(
                        OnConflict::column(CloudState::Singleton)
                            .do_nothing()
                            .to_owned(),
                    )
                    .to_owned(),
            )
            .await?;
        }
        Some(revision) => {
            tx.execute(
                Query::update()
                    .table(CloudState::Table)
                    .values([
                        (
                            CloudState::Revision,
                            Expr::col((CloudState::Table, CloudState::Revision)).add(1_i64),
                        ),
                        (
                            CloudState::Plan,
                            Expr::val(stored_edition(snapshot.edition)),
                        ),
                        (CloudState::FeaturesJson, Expr::val(features_json)),
                        (CloudState::ExecutionsPausedReason, Expr::val(paused)),
                        (CloudState::SyncedAt, Expr::val(synced_at)),
                    ])
                    .and_where(Expr::col(CloudState::Singleton).eq(1_i64))
                    .and_where(Expr::col(CloudState::Revision).eq(revision))
                    .to_owned(),
            )
            .await?;
        }
    }
    load_state(tx).await?.ok_or(CloudError::CorruptData(
        "missing cloud_state row after polled upsert",
    ))
}
