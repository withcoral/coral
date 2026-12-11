//! Owns state-format validation and fresh-state initialization.
//!
//! The [`initialize`] Interface is the only production path from a discovered
//! state layout to a migration-ready database. It first performs every
//! filesystem and database inspection without mutation. Only after both stores
//! are accepted does it publish the filesystem marker, create the layout, check
//! Universal Search's database features, run the embedded database migration,
//! and prepare Universal Search's vector table on top of it. Rejected state is
//! therefore unchanged.
//!
//! Bootstrap supplies one captured configuration document. Database
//! configuration resolution is injected because process bootstrap owns
//! environment access. The resolver is called only after the filesystem
//! fence accepts the state root. Configuration validation is injected too and
//! runs after both inspections and before the first write, so retired state is
//! reported first and invalid configuration leaves a fresh root unchanged. It
//! returns the configuration it decoded, which comes back to the caller, and
//! the one setting storage preparation reads: Universal Search's vector side.
//!
//! The Module also makes one runtime the state root's only user. Once the
//! filesystem root is accepted, it locks the root's existing lock file, so a
//! second runtime is refused before it inspects a database another runtime
//! is using. A root without a lock file gets one only after every inspection
//! accepts it, and the database is inspected again under that lock. The
//! returned [`InitializedState`] carries the lock to whoever uses the state.
//! Callers do not coordinate any part of the state-format sequence themselves.

use std::sync::Arc;

use super::database_format::validate_database_state;
use super::format::{initialize_state_root, validate_state_root};
use super::{AppStateLayout, StateLock};
use crate::bootstrap::AppError;
use coral_db::{Database, DatabaseOptions};

/// State that has passed the format fence and completed fresh initialization.
pub(crate) struct InitializedState {
    database: Arc<Database>,
    credential_key_path: std::path::PathBuf,
    state_dir: std::path::PathBuf,
    lock: StateLock,
}

impl InitializedState {
    /// Returns the database and the state root's lock. Keep the lock for as
    /// long as anything uses the state.
    pub(crate) fn into_parts(self) -> (Arc<Database>, StateLock) {
        (self.database, self.lock)
    }

    /// The migrated database, for read-only startup checks before composition.
    pub(crate) fn database(&self) -> &Database {
        &self.database
    }

    /// The key file the host credential subsystem uses unless the deployment
    /// names a secret-held key instead; bootstrap makes that choice.
    pub(crate) fn credential_key_path(&self) -> &std::path::Path {
        &self.credential_key_path
    }

    /// The state root (the layout's config directory). It holds the
    /// configuration, the SQLite database and the other files of the state.
    pub(crate) fn state_dir(&self) -> &std::path::Path {
        &self.state_dir
    }
}

/// Accepts current or provably fresh state and returns its initialized stores.
///
/// # Errors
///
/// Returns [`AppError::StateRefused`] without mutation when either the
/// filesystem root or configured database contains unmarked or malformed
/// state. Configuration failures are also returned without mutation. Returns
/// [`AppError::StateLocked`] without mutation when another runtime holds the
/// state root. I/O,
/// connection, and migration failures are returned after the latest stage that
/// completed successfully.
pub(crate) async fn initialize<F, V, C>(
    layout: AppStateLayout,
    config: &str,
    resolve_database: F,
    validate_config: V,
    report_migration: coral_db::MigrationReport<'_>,
) -> Result<(InitializedState, C), AppError>
where
    F: FnOnce(&AppStateLayout, &str) -> Result<DatabaseOptions, AppError>,
    V: FnOnce() -> Result<(C, coral_search::VectorStorage), AppError>,
{
    validate_state_root(&layout, config)?;
    let held = StateLock::acquire_existing(&layout)?;
    let database_config = resolve_database(&layout, config)?;
    validate_database_state(&database_config).await?;
    let (accepted, vector_storage) = validate_config()?;

    let lock = if let Some(lock) = held {
        lock
    } else {
        let lock = StateLock::acquire(&layout)?;
        // Another runtime may have used the stores before this lock.
        validate_database_state(&database_config).await?;
        lock
    };
    // This re-inspects the filesystem root under the lock.
    initialize_state_root(&layout, config)?;
    layout.ensure()?;
    let database = Database::connect(database_config).await?;
    // The chain's search steps need the features this checks.
    coral_search::prepare_storage(&database, vector_storage).await?;
    let ahead = std::sync::atomic::AtomicBool::new(false);
    super::migrations::migrate_current(&database, &|progress| {
        if matches!(progress, coral_db::MigrationProgress::Ahead { .. }) {
            ahead.store(true, std::sync::atomic::Ordering::Relaxed);
        }
        report_migration(progress);
    })
    .await?;
    // After the chain: a table in a schema without the state marker reads
    // as pre-v1 state at the next boot.
    if ahead.into_inner() {
        // A newer Coral owns the vector table's shape.
        coral_search::prepare_vector_table_beside_a_newer_coral(&database, vector_storage).await?;
    } else {
        coral_search::prepare_vector_table(&database, vector_storage).await?;
    }

    let state = InitializedState {
        credential_key_path: layout.config_dir().join("credentials.key"),
        state_dir: layout.config_dir().to_path_buf(),
        database: Arc::new(database),
        lock,
    };
    Ok((state, accepted))
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use tempfile::TempDir;

    use crate::bootstrap::AppError;
    use crate::state::{AppStateLayout, LOCK_FILE_NAME, StateLock};

    const CONFIG: &str = "[listeners.web]\npublic_url = 'http://127.0.0.1:5173'\n";

    /// Every path under `root` with its file bytes, so a test can tell that
    /// nothing changed.
    fn snapshot(root: &Path) -> Vec<(PathBuf, Option<Vec<u8>>)> {
        let mut entries = Vec::new();
        let mut pending = vec![root.to_path_buf()];
        while let Some(dir) = pending.pop() {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    pending.push(path.clone());
                    entries.push((path, None));
                } else if path.file_name() == Some(LOCK_FILE_NAME.as_ref()) {
                    // A held lock file cannot be read on Windows. It holds no bytes.
                    assert_eq!(std::fs::metadata(&path).unwrap().len(), 0);
                    entries.push((path, Some(Vec::new())));
                } else {
                    let bytes = std::fs::read(&path).unwrap();
                    entries.push((path, Some(bytes)));
                }
            }
        }
        entries.sort();
        entries
    }

    /// Migrations run before telemetry starts, so the launcher's report is
    /// their only output. A report dropped on the way to the database would
    /// make an upgrade silent again.
    #[tokio::test]
    async fn startup_reports_each_migration_step_to_the_launcher() {
        let temp = TempDir::new().unwrap();
        std::fs::write(temp.path().join("config.toml"), CONFIG).unwrap();
        let planned: Vec<i64> = coral_db::migration_plan()
            .for_system(coral_db::DatabaseSystem::Sqlite)
            .iter()
            .map(|migration| migration.version)
            .collect();

        for (boot, pending) in [("a new state root", planned.len()), ("the next start", 0)] {
            let reported = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
            let report = std::sync::Arc::clone(&reported);
            let prepared = crate::ServerBuilder::new()
                .with_config_dir(temp.path())
                .with_migration_report(std::sync::Arc::new(move |progress| {
                    report.lock().unwrap().push(match progress {
                        coral_db::MigrationProgress::Pending { applied, pending } => {
                            format!("{applied} applied, {pending} pending")
                        }
                        coral_db::MigrationProgress::Ahead { steps } => {
                            format!("{steps} ahead")
                        }
                        coral_db::MigrationProgress::Started { version, .. } => {
                            format!("started {version}")
                        }
                        coral_db::MigrationProgress::Finished { version, .. } => {
                            format!("finished {version}")
                        }
                    });
                }))
                .prepare()
                .await
                .unwrap();
            // The next start needs the state lock.
            drop(prepared);

            let expected: Vec<String> = (pending > 0)
                .then(|| format!("0 applied, {pending} pending"))
                .into_iter()
                .chain(planned.iter().take(pending).flat_map(|version| {
                    [format!("started {version}"), format!("finished {version}")]
                }))
                .collect();
            assert_eq!(*reported.lock().unwrap(), expected, "{boot}");
        }
    }

    /// Catches: configuration judged after the first write, so that startup
    /// publishes the state marker and migrates the database of a fresh root
    /// whose configuration it then refuses.
    #[tokio::test]
    async fn refused_configuration_leaves_a_fresh_root_unchanged() {
        let temp = TempDir::new().unwrap();
        std::fs::write(temp.path().join("config.toml"), CONFIG).unwrap();
        let layout = AppStateLayout::discover(Some(temp.path().to_path_buf())).unwrap();
        let database = temp.path().join("coral.db");
        let before = snapshot(temp.path());

        let refused = super::initialize(
            layout,
            CONFIG,
            |_, _| Ok(coral_db::DatabaseOptions::Sqlite { path: database }),
            || {
                Err::<((), coral_search::VectorStorage), _>(AppError::config(
                    "listeners.web.public_url",
                    "refused",
                ))
            },
            &|_| {},
        )
        .await;

        assert!(
            matches!(
                &refused,
                Err(AppError::Config { setting, .. }) if setting == "listeners.web.public_url"
            ),
            "{:?}",
            refused.as_ref().map(drop)
        );
        assert_eq!(snapshot(temp.path()), before);
    }

    #[tokio::test]
    async fn a_fresh_database_boots_with_a_vector_table_only_while_the_setting_is_on() {
        let system = coral_test_support::selected_database().expect("a test database");
        for (vector_storage, expected) in [
            (coral_search::VectorStorage::On { dimension: 3 }, true),
            (coral_search::VectorStorage::Off, false),
        ] {
            let temp = TempDir::new().unwrap();
            let options = match system {
                coral_db::DatabaseSystem::Postgres => coral_test_support::empty_postgres_schema(
                    coral_test_support::SearchPath::WithPublic,
                )
                .await
                .expect("create an empty schema"),
                coral_db::DatabaseSystem::Sqlite => coral_db::DatabaseOptions::Sqlite {
                    path: temp.path().join("coral.db"),
                },
            };
            let layout = AppStateLayout::discover(Some(temp.path().to_path_buf())).unwrap();

            let (state, ()) = super::initialize(
                layout,
                "",
                |_, _| Ok(options),
                || Ok(((), vector_storage)),
                &|_| {},
            )
            .await
            .unwrap_or_else(|error| panic!("{vector_storage:?}: boot: {error}"));

            let (database, _lock) = state.into_parts();
            // On SQLite the vectors live in a sqlite-vec table.
            let vector_table = match system {
                coral_db::DatabaseSystem::Postgres => {
                    "EXISTS (SELECT 1 FROM pg_catalog.pg_class c \
                     JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                     WHERE n.nspname = current_schema() \
                     AND c.relname = 'search_entity_embeddings')"
                }
                coral_db::DatabaseSystem::Sqlite => {
                    "EXISTS (SELECT 1 FROM sqlite_schema \
                     WHERE name = 'search_entity_embedding_vectors')"
                }
            };
            let (vector_table,): (bool,) = database
                .fetch_optional(
                    sea_query::Query::select()
                        .expr(sea_query::Expr::cust(vector_table))
                        .to_owned(),
                )
                .await
                .expect("read the schema")
                .expect("EXISTS returns one row");
            database.close().await;
            assert_eq!(vector_table, expected, "{vector_storage:?}");
        }
    }

    /// A newer Coral made the vector table and still writes it, so an older
    /// Coral that starts beside it must not drop it.
    #[tokio::test]
    async fn only_a_coral_at_its_plan_replaces_a_vector_table_of_another_dimension() {
        coral_test_support::database_only!(Postgres);
        for (newer_step, expected) in [(false, "halfvec(4)"), (true, "halfvec(3)")] {
            let options = coral_test_support::empty_postgres_schema(
                coral_test_support::SearchPath::WithPublic,
            )
            .await
            .expect("create an empty schema");
            let temp = TempDir::new().unwrap();
            let mut vector_type: Option<String> = None;
            for dimension in [3, 4] {
                let layout = AppStateLayout::discover(Some(temp.path().to_path_buf())).unwrap();
                let options = options.clone();
                let (state, ()) = super::initialize(
                    layout,
                    "",
                    |_, _| Ok(options),
                    || Ok(((), coral_search::VectorStorage::On { dimension })),
                    &|_| {},
                )
                .await
                .unwrap_or_else(|error| panic!("boot with dimension {dimension}: {error}"));
                let (database, _lock) = state.into_parts();
                if newer_step && dimension == 3 {
                    let mut transaction = database.begin().await.unwrap();
                    transaction
                        .execute_script(
                            "INSERT INTO _sqlx_migrations \
                             (version, description, success, checksum, execution_time) \
                             SELECT version + 1, 'from a newer Coral', success, checksum, execution_time \
                             FROM _sqlx_migrations \
                             WHERE version = (SELECT MAX(version) FROM _sqlx_migrations)",
                        )
                        .await
                        .expect("record a newer Coral's migration");
                    transaction.commit().await.unwrap();
                }
                (vector_type,) = database
                    .fetch_optional(
                        sea_query::Query::select()
                            .expr(sea_query::Expr::cust(
                                "(SELECT format_type(a.atttypid, a.atttypmod) \
                                 FROM pg_catalog.pg_attribute a \
                                 JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
                                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                                 WHERE n.nspname = current_schema() \
                                 AND c.relname = 'search_entity_embeddings' \
                                 AND a.attname = 'embedding')",
                            ))
                            .to_owned(),
                    )
                    .await
                    .expect("read the vector column")
                    .expect("the subquery returns one row");
                database.close().await;
            }
            assert_eq!(
                vector_type.as_deref(),
                Some(expected),
                "newer step: {newer_step}"
            );
        }
    }

    #[tokio::test]
    async fn a_held_state_root_refuses_another_runtime_without_change() {
        for initialized in [false, true] {
            let temp = TempDir::new().unwrap();
            std::fs::write(temp.path().join("config.toml"), CONFIG).unwrap();
            // A running server, or one that has only taken the lock on a fresh root.
            let held: Box<dyn std::any::Any> = if initialized {
                Box::new(
                    crate::ServerBuilder::new()
                        .with_config_dir(temp.path())
                        .prepare()
                        .await
                        .unwrap(),
                )
            } else {
                let layout = AppStateLayout::discover(Some(temp.path().to_path_buf())).unwrap();
                Box::new(StateLock::acquire(&layout).unwrap())
            };
            let before = snapshot(temp.path());

            let refused = crate::ServerBuilder::new()
                .with_config_dir(temp.path())
                .prepare()
                .await;

            let Err(AppError::StateLocked { path }) = refused else {
                panic!("initialized {initialized}: a held root must refuse a second runtime");
            };
            assert_eq!(path, temp.path(), "initialized {initialized}");
            assert_eq!(snapshot(temp.path()), before, "initialized {initialized}");
            drop(held);
            crate::ServerBuilder::new()
                .with_config_dir(temp.path())
                .prepare()
                .await
                .unwrap();
        }
    }
}
