//! The Embedder's statements: which Search Entities have no current vector,
//! their text, the vectors they can reuse, the vector write, the stamp move
//! and the orphan sweep.
//!
//! On Postgres one table holds each vector beside its key, revision, source
//! stamp and the digest of its text. On `SQLite` the table of that name holds
//! the key, revision, stamp, digest and the rowid of the vector in the
//! sqlite-vec table `search_entity_embedding_vectors`, so the statements
//! that read only revisions, stamps and digests are the same on both.
//!
//! The digest is valid only while `text_sha256_source_indexed_at_unix_nanos`,
//! written with it, equals the vector's source stamp: a Coral older than
//! vector reuse writes a vector with the columns it knows and leaves both
//! as they were.
//!
//! Every function joins the caller's transaction; the Embedder owns when
//! each transaction begins, commits or rolls back.

use std::fmt::Write as _;

use coral_catalog::{ProviderGenerationId, ToolKey};
use coral_db::{DatabaseSystem, Error, Transaction, UnixNanos};
use coral_provider::ProviderId;
use coral_workspace::WorkspaceId;
use sea_query::{Value, Values};

use crate::indexer::IndexError;
use crate::storage::vector_literal;
use crate::types::EntityKind;

/// One Search Entity without a current vector: its key and the stamp of its
/// row.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct StaleEntity {
    pub(super) workspace_id: WorkspaceId,
    pub(super) doc_id: String,
    pub(super) indexed_at: UnixNanos,
}

/// A Provider Tool's catalog coordinates read from `search_entities`, present
/// if and only if [`EntityText::kind`] is [`EntityKind::ProviderTool`].
pub(super) struct ProviderToolIdentity {
    pub(super) provider_id: ProviderId,
    pub(super) provider_generation_id: ProviderGenerationId,
    pub(super) tool_key: ToolKey,
}

/// The columns of one Search Entity's row that its text reads.
pub(super) struct EntityText {
    pub(super) doc_id: String,
    pub(super) kind: EntityKind,
    pub(super) provider_tool: Option<ProviderToolIdentity>,
    pub(super) qualified_name: String,
    pub(super) title: String,
    pub(super) description: String,
    pub(super) provider_name: String,
    pub(super) field_names: String,
    pub(super) indexed_at: UnixNanos,
}

/// The SHA-256 of a Search Entity's index text, before the model's
/// document prefix.
pub(super) type TextSha256 = [u8; 32];

/// A Search Entity row's identity, stamp, and text digest: used both when
/// promoting an existing vector's stamp in place and when writing a vector.
pub(super) struct EntityStamp<'a> {
    pub(super) doc_id: &'a str,
    pub(super) indexed_at: UnixNanos,
    pub(super) text_sha256: &'a TextSha256,
}

impl<'a> EntityStamp<'a> {
    pub(super) fn for_row(row: &'a EntityText, text_sha256: &'a TextSha256) -> Self {
        Self {
            doc_id: &row.doc_id,
            indexed_at: row.indexed_at,
            text_sha256,
        }
    }
}

/// One vector to write for the row identified by `stamp`.
pub(super) struct EntityVector<'a> {
    pub(super) stamp: EntityStamp<'a>,
    pub(super) vector: &'a [f32],
}

/// The FROM and WHERE clauses that select, as `s`, the Search Entities
/// whose vector is missing, of another revision than `revision_bind`
/// binds, or of another source stamp than the row's. A row whose field
/// names an older indexer did not write, or did not update with the rest of
/// the row, waits until a reconcile pass indexes it again.
fn from_stale_entities(revision_bind: &str) -> String {
    format!(
        "FROM search_entities s \
         LEFT JOIN search_entity_embeddings e \
             ON e.workspace_id = s.workspace_id AND e.doc_id = s.doc_id \
         WHERE s.field_names_fingerprint = s.fingerprint \
         AND (e.doc_id IS NULL \
             OR e.embedder_revision <> {revision_bind} \
             OR e.source_indexed_at_unix_nanos <> s.indexed_at_unix_nanos)"
    )
}

/// How many Search Entities need a vector of `revision`. The count reads
/// the entity table and the vector table whole.
pub(super) async fn count_stale(
    transaction: &mut Transaction<'_>,
    revision: &str,
) -> Result<u64, IndexError> {
    let stale = from_stale_entities(&bind(transaction, 1));
    let rows: Vec<(i64,)> = transaction
        .fetch_all_sql(
            &format!("SELECT count(*) {stale}"),
            Values(vec![revision.into()]),
        )
        .await?;
    let (stale,) = rows
        .first()
        .ok_or(IndexError::Corrupt("a count returned no row"))?;
    u64::try_from(*stale).map_err(|_negative| IndexError::Corrupt("a negative count"))
}

/// The Search Entities that need a vector of `revision`, at most `limit`,
/// oldest write first.
pub(super) async fn stale_entities(
    transaction: &mut Transaction<'_>,
    revision: &str,
    limit: usize,
) -> Result<Vec<StaleEntity>, IndexError> {
    let [revision_bind, limit_bind] = [1, 2].map(|position| bind(transaction, position));
    let rows: Vec<(String, String, UnixNanos)> = transaction
        .fetch_all_sql(
            &format!(
                "SELECT s.workspace_id, s.doc_id, s.indexed_at_unix_nanos {} \
                 ORDER BY s.indexed_at_unix_nanos, s.workspace_id, s.doc_id \
                 LIMIT {limit_bind}",
                from_stale_entities(&revision_bind)
            ),
            Values(vec![
                revision.into(),
                i64::try_from(limit).unwrap_or(i64::MAX).into(),
            ]),
        )
        .await?;
    rows.into_iter()
        .map(|(workspace_id, doc_id, indexed_at)| {
            Ok(StaleEntity {
                workspace_id: WorkspaceId::parse(&workspace_id)
                    .map_err(|_error| IndexError::Corrupt("search entity workspace id"))?,
                doc_id,
                indexed_at,
            })
        })
        .collect()
}

/// The kind whose stable name a search row stores as `kind`.
pub(crate) fn entity_kind(kind: &str) -> Option<EntityKind> {
    [
        EntityKind::ProviderTool,
        EntityKind::PrivateTool,
        EntityKind::SharedTool,
    ]
    .into_iter()
    .find(|candidate| candidate.as_str() == kind)
}

/// The text columns of the Workspace's rows among `doc_ids` whose field
/// names are of the row's fingerprint, as they stand now.
pub(super) async fn entity_texts(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    doc_ids: &[&str],
) -> Result<Vec<EntityText>, IndexError> {
    let sql = format!(
        "SELECT doc_id, kind, provider_id, provider_generation_id, tool_key, qualified_name, \
         title, description, provider_name, field_names, indexed_at_unix_nanos \
         FROM search_entities \
         WHERE workspace_id = {} AND field_names_fingerprint = fingerprint AND doc_id IN ({})",
        bind(transaction, 1),
        binds(transaction, 2, doc_ids.len())
    );
    let mut values = vec![Value::from(workspace_id.to_string())];
    values.extend(doc_ids.iter().map(|doc_id| Value::from(*doc_id)));
    let rows: Vec<EntityTextRow> = transaction.fetch_all_sql(&sql, Values(values)).await?;
    rows.into_iter()
        .map(|row| {
            let kind = entity_kind(&row.kind).ok_or(IndexError::Corrupt("search entity kind"))?;
            let provider_tool = match kind {
                EntityKind::ProviderTool => Some(ProviderToolIdentity {
                    provider_id: row
                        .provider_id
                        .as_deref()
                        .ok_or(IndexError::Corrupt("provider tool provider id missing"))
                        .and_then(|value| {
                            ProviderId::parse(value)
                                .map_err(|_error| IndexError::Corrupt("search entity provider id"))
                        })?,
                    provider_generation_id: row
                        .provider_generation_id
                        .as_deref()
                        .ok_or(IndexError::Corrupt("provider tool generation id missing"))
                        .and_then(|value| {
                            ProviderGenerationId::parse(value).map_err(|_error| {
                                IndexError::Corrupt("search entity generation id")
                            })
                        })?,
                    tool_key: row
                        .tool_key
                        .as_deref()
                        .ok_or(IndexError::Corrupt("provider tool key missing"))
                        .and_then(|value| {
                            ToolKey::parse(value)
                                .map_err(|_error| IndexError::Corrupt("search entity tool key"))
                        })?,
                }),
                EntityKind::PrivateTool | EntityKind::SharedTool => None,
            };
            Ok(EntityText {
                doc_id: row.doc_id,
                kind,
                provider_tool,
                qualified_name: row.qualified_name,
                title: row.title,
                description: row.description,
                provider_name: row.provider_name,
                field_names: row.field_names,
                indexed_at: row.indexed_at_unix_nanos,
            })
        })
        .collect()
}

#[derive(sqlx::FromRow)]
struct EntityTextRow {
    doc_id: String,
    kind: String,
    provider_id: Option<String>,
    provider_generation_id: Option<String>,
    tool_key: Option<String>,
    qualified_name: String,
    title: String,
    description: String,
    provider_name: String,
    field_names: String,
    indexed_at_unix_nanos: UnixNanos,
}

/// Writes each vector of `vectors` with `revision` and the digest of its
/// text, when its row still holds the stamp the vector was made from and the
/// stored vector is still stale. The filter columns come from the row. A
/// vector taken from another row takes this write too. Returns the vectors
/// written: a
/// vector that another Embedder wrote first, or whose row changed or went,
/// is not.
pub(super) async fn write_vectors(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    revision: &str,
    vectors: &[EntityVector<'_>],
) -> Result<u64, Error> {
    match transaction.system() {
        DatabaseSystem::Postgres => {
            write_postgres_vectors(transaction, workspace_id, revision, vectors).await
        }
        DatabaseSystem::Sqlite => {
            write_sqlite_vectors(transaction, workspace_id, revision, vectors).await
        }
    }
}

async fn write_postgres_vectors(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    revision: &str,
    vectors: &[EntityVector<'_>],
) -> Result<u64, Error> {
    if vectors.is_empty() {
        return Ok(0);
    }
    let mut rows = String::new();
    let mut values = vec![Value::from(workspace_id.to_string()), Value::from(revision)];
    for (position, vector) in vectors.iter().enumerate() {
        let first = values.len() + 1;
        if position > 0 {
            rows.push_str(", ");
        }
        write!(
            rows,
            "(${first}, ${}, ${}, ${})",
            first + 1,
            first + 2,
            first + 3
        )
        .expect("writing to a String does not fail");
        values.push(vector.stamp.doc_id.into());
        values.push(vector.stamp.indexed_at.into());
        values.push(vector.stamp.text_sha256.to_vec().into());
        values.push(vector_literal(vector.vector).into());
    }
    let sql = format!(
        "INSERT INTO search_entity_embeddings (\
            workspace_id, doc_id, kind, provider_id, provider_generation_id, tool_key, \
            embedder_revision, source_indexed_at_unix_nanos, text_sha256, \
            text_sha256_source_indexed_at_unix_nanos, embedding) \
         SELECT s.workspace_id, s.doc_id, s.kind, s.provider_id, s.provider_generation_id, \
            s.tool_key, $2, s.indexed_at_unix_nanos, v.text_sha256, s.indexed_at_unix_nanos, \
            v.embedding::halfvec \
         FROM (VALUES {rows}) AS v(doc_id, indexed_at_unix_nanos, text_sha256, embedding) \
         JOIN search_entities s \
             ON s.workspace_id = $1 \
             AND s.doc_id = v.doc_id \
             AND s.indexed_at_unix_nanos = v.indexed_at_unix_nanos \
         ON CONFLICT (workspace_id, doc_id) DO UPDATE SET \
            kind = EXCLUDED.kind, \
            provider_id = EXCLUDED.provider_id, \
            provider_generation_id = EXCLUDED.provider_generation_id, \
            tool_key = EXCLUDED.tool_key, \
            embedder_revision = EXCLUDED.embedder_revision, \
            source_indexed_at_unix_nanos = EXCLUDED.source_indexed_at_unix_nanos, \
            text_sha256 = EXCLUDED.text_sha256, \
            text_sha256_source_indexed_at_unix_nanos = \
                EXCLUDED.text_sha256_source_indexed_at_unix_nanos, \
            embedding = EXCLUDED.embedding \
         WHERE search_entity_embeddings.embedder_revision <> EXCLUDED.embedder_revision \
         OR search_entity_embeddings.source_indexed_at_unix_nanos \
             <> EXCLUDED.source_indexed_at_unix_nanos"
    );
    transaction.execute_sql(&sql, Values(values)).await
}

/// Writes each vector on `SQLite`, one row at a time: the key row first,
/// under the same conditions as on Postgres, then the vector at the key
/// row's rowid. sqlite-vec 0.1.9 has no upsert, and a rowid that a removed
/// key row left can hold an old vector, so the vector row is deleted before
/// it is written.
async fn write_sqlite_vectors(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    revision: &str,
    vectors: &[EntityVector<'_>],
) -> Result<u64, Error> {
    let mut written = 0;
    for vector in vectors {
        let keyed: Vec<(i64,)> = transaction
            .fetch_all_sql(
                "INSERT INTO search_entity_embeddings (\
                    workspace_id, doc_id, embedder_revision, source_indexed_at_unix_nanos, \
                    text_sha256, text_sha256_source_indexed_at_unix_nanos) \
                 SELECT s.workspace_id, s.doc_id, ?3, s.indexed_at_unix_nanos, ?5, \
                    s.indexed_at_unix_nanos \
                 FROM search_entities AS s \
                 WHERE s.workspace_id = ?1 AND s.doc_id = ?2 AND s.indexed_at_unix_nanos = ?4 \
                 ON CONFLICT (workspace_id, doc_id) DO UPDATE SET \
                    embedder_revision = excluded.embedder_revision, \
                    source_indexed_at_unix_nanos = excluded.source_indexed_at_unix_nanos, \
                    text_sha256 = excluded.text_sha256, \
                    text_sha256_source_indexed_at_unix_nanos = \
                        excluded.text_sha256_source_indexed_at_unix_nanos \
                 WHERE search_entity_embeddings.embedder_revision <> excluded.embedder_revision \
                 OR search_entity_embeddings.source_indexed_at_unix_nanos \
                     <> excluded.source_indexed_at_unix_nanos \
                 RETURNING vector_rowid",
                Values(vec![
                    workspace_id.to_string().into(),
                    vector.stamp.doc_id.into(),
                    revision.into(),
                    vector.stamp.indexed_at.into(),
                    vector.stamp.text_sha256.to_vec().into(),
                ]),
            )
            .await?;
        let Some((vector_rowid,)) = keyed.into_iter().next() else {
            continue;
        };
        transaction
            .execute_sql(
                "DELETE FROM search_entity_embedding_vectors WHERE rowid = ?1",
                Values(vec![vector_rowid.into()]),
            )
            .await?;
        transaction
            .execute_sql(
                "INSERT INTO search_entity_embedding_vectors (rowid, embedding) VALUES (?1, ?2)",
                Values(vec![
                    vector_rowid.into(),
                    vector_literal(vector.vector).into(),
                ]),
            )
            .await?;
        written += 1;
    }
    Ok(written)
}

/// A stored vector of the Workspace whose text digest is valid: the document
/// id of its row and the digest.
pub(super) struct StoredDigest {
    pub(super) doc_id: String,
    pub(super) text_sha256: TextSha256,
}

/// One row's stored vector.
pub(super) struct StoredVector {
    pub(super) doc_id: String,
    pub(super) vector: Vec<f32>,
}

/// The Workspace's vectors of any revision in `reusable_revisions` made from
/// a text whose digest is among `digests`. A digest counts only while its
/// check column equals the vector's source stamp: a Coral older than vector
/// reuse writes a vector without the digest, and leaves the digest of the
/// vector before beside it.
pub(super) async fn vectors_of_texts(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    reusable_revisions: &[&str],
    digests: &[TextSha256],
) -> Result<Vec<StoredDigest>, IndexError> {
    if reusable_revisions.is_empty() || digests.is_empty() {
        return Ok(Vec::new());
    }
    let digest_first = 2 + reusable_revisions.len();
    let sql = format!(
        "SELECT doc_id, text_sha256 FROM search_entity_embeddings \
         WHERE workspace_id = {} AND embedder_revision IN ({}) \
         AND text_sha256_source_indexed_at_unix_nanos = source_indexed_at_unix_nanos \
         AND text_sha256 IN ({})",
        bind(transaction, 1),
        binds(transaction, 2, reusable_revisions.len()),
        binds(transaction, digest_first, digests.len())
    );
    let mut values = Vec::with_capacity(1 + reusable_revisions.len() + digests.len());
    values.push(Value::from(workspace_id.to_string()));
    values.extend(
        reusable_revisions
            .iter()
            .map(|revision| Value::from(*revision)),
    );
    values.extend(digests.iter().map(|digest| Value::from(digest.to_vec())));
    let rows: Vec<(String, Vec<u8>)> = transaction.fetch_all_sql(&sql, Values(values)).await?;
    rows.into_iter()
        .map(|(doc_id, digest)| {
            let text_sha256 = TextSha256::try_from(digest)
                .map_err(|_length| IndexError::Corrupt("search vector text digest"))?;
            Ok(StoredDigest {
                doc_id,
                text_sha256,
            })
        })
        .collect()
}

/// The Workspace's stored vectors of `doc_ids`.
pub(super) async fn stored_vectors(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    doc_ids: &[&str],
) -> Result<Vec<StoredVector>, IndexError> {
    if doc_ids.is_empty() {
        return Ok(Vec::new());
    }
    let doc_id_binds = binds(transaction, 2, doc_ids.len());
    let mut values = vec![Value::from(workspace_id.to_string())];
    values.extend(doc_ids.iter().map(|doc_id| Value::from(*doc_id)));
    match transaction.system() {
        // `halfvec` as text names each value exactly.
        DatabaseSystem::Postgres => {
            let rows: Vec<(String, String)> = transaction
                .fetch_all_sql(
                    &format!(
                        "SELECT doc_id, embedding::text FROM search_entity_embeddings \
                         WHERE workspace_id = $1 AND doc_id IN ({doc_id_binds})"
                    ),
                    Values(values),
                )
                .await?;
            rows.into_iter()
                .map(|(doc_id, vector)| {
                    Ok(StoredVector {
                        doc_id,
                        vector: parse_vector_literal(&vector)?,
                    })
                })
                .collect()
        }
        // sqlite-vec gives a `float[]` vector as its little-endian bytes.
        DatabaseSystem::Sqlite => {
            let rows: Vec<(String, Vec<u8>)> = transaction
                .fetch_all_sql(
                    &format!(
                        "SELECT k.doc_id, v.embedding FROM search_entity_embeddings AS k \
                         JOIN search_entity_embedding_vectors AS v ON v.rowid = k.vector_rowid \
                         WHERE k.workspace_id = ?1 AND k.doc_id IN ({doc_id_binds})"
                    ),
                    Values(values),
                )
                .await?;
            rows.into_iter()
                .map(|(doc_id, bytes)| {
                    Ok(StoredVector {
                        doc_id,
                        vector: float32_vector(&bytes)?,
                    })
                })
                .collect()
        }
    }
}

/// A vector from pgvector's text form, `[0.5,0.25,1]`.
fn parse_vector_literal(literal: &str) -> Result<Vec<f32>, IndexError> {
    literal
        .strip_prefix('[')
        .and_then(|values| values.strip_suffix(']'))
        .ok_or(IndexError::Corrupt("search vector text"))?
        .split(',')
        .map(|value| {
            value
                .parse::<f32>()
                .map_err(|_error| IndexError::Corrupt("search vector value"))
        })
        .collect()
}

/// A vector from its little-endian `f32` bytes.
fn float32_vector(bytes: &[u8]) -> Result<Vec<f32>, IndexError> {
    let (values, remainder) = bytes.as_chunks::<4>();
    if !remainder.is_empty() {
        return Err(IndexError::Corrupt("search vector bytes"));
    }
    Ok(values
        .iter()
        .map(|value| f32::from_le_bytes(*value))
        .collect())
}

/// Promotes each row of `moves` in place on its own vector to
/// `current_revision` and the row's stamp. Updates a row only when its
/// Search Entity still holds that stamp, its stored vector belongs to
/// `reusable_revisions` with a matching valid text digest, and its revision
/// or stamp is still stale. Never reads or rewrites Postgres `halfvec` or
/// `SQLite` `vec0` vectors. Returns the updated row count.
pub(super) async fn move_stamps(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    current_revision: &str,
    reusable_revisions: &[&str],
    moves: &[EntityStamp<'_>],
) -> Result<u64, Error> {
    if moves.is_empty() || reusable_revisions.is_empty() {
        return Ok(0);
    }
    let [
        workspace_bind,
        doc_id_bind,
        current_revision_bind,
        stamp_bind,
        digest_bind,
    ] = [1, 2, 3, 4, 5].map(|position| bind(transaction, position));
    let reusable_binds = binds(transaction, 6, reusable_revisions.len());
    let sql = format!(
        "UPDATE search_entity_embeddings SET \
            embedder_revision = {current_revision_bind}, \
            source_indexed_at_unix_nanos = {stamp_bind}, \
            text_sha256_source_indexed_at_unix_nanos = {stamp_bind} \
         WHERE workspace_id = {workspace_bind} AND doc_id = {doc_id_bind} \
         AND embedder_revision IN ({reusable_binds}) AND text_sha256 = {digest_bind} \
         AND text_sha256_source_indexed_at_unix_nanos = source_indexed_at_unix_nanos \
         AND (embedder_revision <> {current_revision_bind} \
             OR source_indexed_at_unix_nanos <> {stamp_bind}) \
         AND EXISTS (SELECT 1 FROM search_entities s \
             WHERE s.workspace_id = {workspace_bind} AND s.doc_id = {doc_id_bind} \
             AND s.indexed_at_unix_nanos = {stamp_bind})"
    );
    let mut restamped = 0;
    for stamp_move in moves {
        let mut values = Vec::with_capacity(5 + reusable_revisions.len());
        values.push(workspace_id.to_string().into());
        values.push(stamp_move.doc_id.into());
        values.push(current_revision.into());
        values.push(stamp_move.indexed_at.into());
        values.push(stamp_move.text_sha256.to_vec().into());
        values.extend(
            reusable_revisions
                .iter()
                .map(|revision| Value::from(*revision)),
        );
        restamped += transaction.execute_sql(&sql, Values(values)).await?;
    }
    Ok(restamped)
}

/// Deletes each vector whose Search Entity is gone, with its Workspace or
/// alone. Returns the vectors deleted.
pub(super) async fn delete_orphaned_vectors(
    transaction: &mut Transaction<'_>,
) -> Result<u64, Error> {
    match transaction.system() {
        DatabaseSystem::Postgres => {
            transaction
                .execute_sql(
                    "DELETE FROM search_entity_embeddings e \
                     WHERE NOT EXISTS (\
                         SELECT 1 FROM search_entities s \
                         WHERE s.workspace_id = e.workspace_id AND s.doc_id = e.doc_id)",
                    Values(Vec::new()),
                )
                .await
        }
        DatabaseSystem::Sqlite => {
            transaction
                .execute_sql(
                    "DELETE FROM search_entity_embeddings \
                     WHERE NOT EXISTS (\
                         SELECT 1 FROM search_entities s \
                         WHERE s.workspace_id = search_entity_embeddings.workspace_id \
                         AND s.doc_id = search_entity_embeddings.doc_id)",
                    Values(Vec::new()),
                )
                .await?;
            transaction
                .execute_sql(
                    "DELETE FROM search_entity_embedding_vectors \
                     WHERE rowid NOT IN (SELECT vector_rowid FROM search_entity_embeddings)",
                    Values(Vec::new()),
                )
                .await
        }
    }
}

/// The placeholder of the bind at `position`, from 1, in this transaction's
/// backend.
fn bind(transaction: &Transaction<'_>, position: usize) -> String {
    match transaction.system() {
        DatabaseSystem::Postgres => format!("${position}"),
        DatabaseSystem::Sqlite => format!("?{position}"),
    }
}

/// The placeholders of `count` binds from `first`, comma-separated, for an
/// `IN` list.
fn binds(transaction: &Transaction<'_>, first: usize, count: usize) -> String {
    (first..first + count)
        .map(|position| bind(transaction, position))
        .collect::<Vec<_>>()
        .join(", ")
}
