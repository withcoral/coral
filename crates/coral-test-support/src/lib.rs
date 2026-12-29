//! Test-only composition for Coral's real database Adapters.
//!
//! [`TestDatabase`] is the process-bootstrap seam for backend-neutral database
//! tests. It selects `SQLite` by default and Postgres only when explicitly
//! requested, gives each fixture isolated storage, applies the caller-owned
//! migration plan, and passes an ordinary [`coral_db::Database`] to Modules.
//! Backend-specific tests use [`database_only!`] to return before arranging a
//! fixture when the other Adapter is selected.

mod context;
mod keys;
mod migration;
mod organization;
mod paging;
mod provider;
mod secret_store;
pub use context::{change, trace};
pub use keys::{RSA_TEST_PRIVATE_KEY_DER, RSA_TEST_PUBLIC_MODULUS, p256_pkcs8};
pub use migration::{
    add_resource_version_columns, drop_resource_version_columns, edited_migration_plan,
    migration_plan_before, migration_plan_with,
};
pub use organization::{provision_user, set_upstream_disabled};
pub use paging::{page_request, read_pages};
pub use provider::fixture_request_id;
pub use secret_store::{InMemorySecretStore, secret_stores};

use std::sync::Arc;
use std::time::Duration;

/// The compilation deadline for tests whose subject is not that deadline, so
/// a starved runner does not fail them on timing. Production keeps the
/// two-second Program Authoring Limit; deadline tests set a short one.
pub const TEST_COMPILATION_TIMEOUT: Duration = Duration::from_secs(30);

/// How long a test waits for something that must happen before it gives up:
/// a bound on liveness, never on an order. A wait returns as soon as its
/// condition holds, so only a broken test waits this long, and a starved
/// runner still passes. A test whose subject is a duration sets its own.
pub const EVENTUALLY: Duration = Duration::from_secs(60);

/// Polls `ready` every 10 ms until it returns `Some`, or returns `None` once
/// `limit` passes.
///
/// Uses [`tokio::time::sleep`] so callers under
/// `#[tokio::test(start_paused = true)]` advance Tokio's fake timer without
/// wall-clock delay. Reserve this helper for background worker convergence
/// (such as the Universal Search supervisor or Run Executor link tasks) where
/// no synchronous observer or database change signal exists; prefer
/// [`ManualClock`] and explicit observer/change signals elsewhere.
pub async fn eventually_within<T>(
    limit: Duration,
    mut ready: impl AsyncFnMut() -> Option<T>,
) -> Option<T> {
    tokio::time::timeout(limit, async {
        loop {
            if let Some(value) = ready().await {
                return value;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .ok()
}

/// Polls `ready` every 10 ms until it holds, or returns `false` once `limit`
/// passes.
///
/// See [`eventually_within`] for fake-timer behavior under
/// `#[tokio::test(start_paused = true)]` and when to prefer an observer signal
/// instead of background-worker polling.
pub async fn eventually_holds(limit: Duration, mut ready: impl AsyncFnMut() -> bool) -> bool {
    eventually_within(limit, async || ready().await.then_some(()))
        .await
        .is_some()
}

/// Polls `ready` every 10 ms until it returns `Some`, failing after
/// [`EVENTUALLY`].
///
/// See [`eventually_within`] for fake-timer behavior under
/// `#[tokio::test(start_paused = true)]` and when to prefer an observer signal
/// instead of background-worker polling.
///
/// # Panics
///
/// Panics when `ready` does not return `Some` within [`EVENTUALLY`].
pub async fn eventually<T>(ready: impl AsyncFnMut() -> Option<T>) -> T {
    eventually_within(EVENTUALLY, ready)
        .await
        .expect("condition did not hold within EVENTUALLY")
}

/// A `config.toml` table that turns semantic search off, for a test server
/// whose subject is not semantic search. With the default on, a start whose
/// state root holds no model, as a test's fresh one does, downloads the
/// search model (133 MB) from GitHub and runs the Embedder.
/// Append it to a config that sets no `[search]` table.
pub const SEMANTIC_SEARCH_OFF: &str = "\n[search]\nsemantic_search_enabled = false\n";

/// Writes `config` and [`SEMANTIC_SEARCH_OFF`] to `config.toml` in
/// `state_root`, for a test server whose subject is not semantic search.
///
/// # Panics
///
/// Panics when the file cannot be written.
pub fn write_server_config(state_root: &std::path::Path, config: &str) {
    std::fs::write(
        state_root.join("config.toml"),
        format!("{config}{SEMANTIC_SEARCH_OFF}"),
    )
    .expect("write config.toml");
}

/// The system clock as Unix nanoseconds, for a test whose subject reads the
/// system clock itself, such as a server that authenticates a token the test
/// issues. A test that passes its subject the time uses a fixed one instead,
/// and a test whose subject holds a [`coral_db::Clock`] gives it a
/// [`ManualClock`].
#[must_use]
pub fn now_unix_nanos() -> i64 {
    coral_db::Clock::now(&coral_db::SystemClock).get()
}

/// A clock that reads the instant a test last set.
///
/// A test gives its subject a clone and keeps one, then moves time with
/// [`ManualClock::advance`]: every clone reads the same instant.
#[derive(Debug, Clone)]
pub struct ManualClock {
    now: Arc<std::sync::atomic::AtomicI64>,
}

impl ManualClock {
    /// A clock that reads `now` until the test moves it.
    #[must_use]
    pub fn starting_at(now: coral_db::UnixNanos) -> Self {
        Self {
            now: Arc::new(std::sync::atomic::AtomicI64::new(now.get())),
        }
    }

    /// A clock that starts at the system clock's reading, for a subject
    /// whose other inputs carry real time, such as a signed token.
    #[must_use]
    pub fn starting_now() -> Self {
        Self::starting_at(coral_db::Clock::now(&coral_db::SystemClock))
    }

    /// Makes every clone read `now`.
    pub fn set(&self, now: coral_db::UnixNanos) {
        self.now
            .store(now.get(), std::sync::atomic::Ordering::SeqCst);
    }

    /// Moves every clone's reading forward by `span`.
    ///
    /// # Panics
    /// Panics when the new instant is past what a row can hold.
    pub fn advance(&self, span: Duration) {
        // One atomic step, so that two advances at once both count.
        self.now
            .try_update(
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
                |now| {
                    coral_db::UnixNanos::new(now)
                        .checked_add(span)
                        .map(coral_db::UnixNanos::get)
                },
            )
            .expect("an instant a row can hold");
    }
}

impl coral_db::Clock for ManualClock {
    fn now(&self) -> coral_db::UnixNanos {
        coral_db::UnixNanos::new(self.now.load(std::sync::atomic::Ordering::SeqCst))
    }
}

/// A [`coral_db::Clock`] that advances by a fixed step on each reading.
///
/// Panics in [`coral_db::Clock::now`] if a reading would cross [`i64::MAX`],
/// matching [`ManualClock::advance`] rather than wrapping negative.
#[derive(Debug, Clone)]
pub struct TickingClock {
    start: i64,
    step_nanos: u128,
    reads: Arc<std::sync::atomic::AtomicU64>,
}

impl TickingClock {
    /// A clock whose first reading is `start` and each reading after it is
    /// `step` later.
    ///
    /// # Panics
    ///
    /// Panics when `step` does not fit in a signed 64-bit nanosecond step.
    #[must_use]
    pub fn starting_at(start: coral_db::UnixNanos, step: Duration) -> Self {
        let _ = i64::try_from(step.as_nanos()).expect("nanosecond step fits in i64");
        Self {
            start: start.get(),
            step_nanos: step.as_nanos(),
            reads: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
    }

    fn reading_at(&self, reads: u64) -> Option<coral_db::UnixNanos> {
        let delta = i128::try_from(u128::from(reads).checked_mul(self.step_nanos)?).ok()?;
        i128::from(self.start)
            .checked_add(delta)
            .and_then(|value| i64::try_from(value).ok())
            .map(coral_db::UnixNanos::new)
    }
}

impl coral_db::Clock for TickingClock {
    fn now(&self) -> coral_db::UnixNanos {
        let reads = self
            .reads
            .try_update(
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
                |reads| {
                    let _ = self.reading_at(reads)?;
                    reads.checked_add(1)
                },
            )
            .expect("an instant a row can hold");
        self.reading_at(reads).expect("checked in try_update")
    }
}

pub use coral_db::DatabaseSystem;
use coral_db::{Database, DatabaseOptions, MigrationPlan};
use tempfile::TempDir;
use thiserror::Error;
use uuid::Uuid;

const TEST_DATABASE_ENV: &str = "CORAL_TEST_DATABASE";
const POSTGRES_URL_ENV: &str = "CORAL_TEST_POSTGRES_URL";

/// A failure to compose an isolated test database.
#[derive(Debug, Error)]
pub enum TestDatabaseError {
    /// Test bootstrap configuration is missing or invalid.
    #[error("{0}")]
    Config(String),
    /// The selected Coral database Adapter failed.
    #[error(transparent)]
    Database(#[from] coral_db::Error),
    /// Postgres fixture administration failed.
    #[error("could not administer the Postgres test fixture: {0}")]
    PostgresAdministration(#[from] sqlx::Error),
    /// The configured Postgres URL could not be scoped to an isolated schema.
    #[error("invalid Postgres test URL: {0}")]
    PostgresUrl(#[from] url::ParseError),
    /// Temporary `SQLite` storage could not be created.
    #[error("could not create temporary SQLite storage: {0}")]
    SqliteStorage(#[from] std::io::Error),
}

/// One isolated real database fixture selected at test-process bootstrap.
///
/// The fixture retains temporary `SQLite` storage for the lifetime of its
/// database handle. Postgres fixtures use a unique schema inside the disposable
/// database supplied by `make postgres-tests`.
pub struct TestDatabase {
    database: Arc<Database>,
    options: DatabaseOptions,
    _sqlite_directory: Option<TempDir>,
}

impl TestDatabase {
    /// Creates an isolated database and applies its half of `plan`.
    ///
    /// With no `CORAL_TEST_DATABASE`, this creates a temporary `SQLite` file.
    /// `CORAL_TEST_DATABASE=postgres` requires `CORAL_TEST_POSTGRES_URL` and
    /// creates a unique schema in that disposable database.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid bootstrap configuration, fixture creation,
    /// connection, or migration failure.
    pub async fn new(plan: &MigrationPlan) -> Result<Self, TestDatabaseError> {
        let selection = optional_environment(TEST_DATABASE_ENV)?;
        let postgres_url = optional_environment(POSTGRES_URL_ENV)?;
        match select_database(selection.as_deref(), postgres_url.as_deref())
            .map_err(TestDatabaseError::Config)?
        {
            DatabaseSystem::Sqlite => Self::sqlite(plan).await,
            DatabaseSystem::Postgres => {
                Self::postgres(
                    plan,
                    postgres_url.as_deref().ok_or_else(|| {
                        TestDatabaseError::Config(format!(
                            "{POSTGRES_URL_ENV} must be set when {TEST_DATABASE_ENV}=postgres"
                        ))
                    })?,
                )
                .await
            }
        }
    }

    /// Returns the database handle passed to domain Modules.
    #[must_use]
    pub fn database(&self) -> Arc<Database> {
        self.database.clone()
    }

    /// How many statements the fixture's database handle has sent, on either
    /// database: one for each call that executes or fetches, inside a
    /// transaction or not.
    ///
    /// A test reads this before and after an operation and asserts on the
    /// difference, for example that a list sends as many statements for
    /// twelve rows as for two. A peer handle keeps its own count.
    #[must_use]
    pub fn statements_sent(&self) -> u64 {
        self.database.statements_sent()
    }

    /// Returns the connection options for this fixture's isolated storage.
    ///
    /// Bootstrap checks that open their own connections use this to inspect
    /// the fixture.
    #[must_use]
    pub fn options(&self) -> &DatabaseOptions {
        &self.options
    }

    /// Opens another independent handle to the same isolated storage.
    ///
    /// This is intended for explicit multi-worker persistence contracts.
    ///
    /// # Errors
    ///
    /// Returns an error when the selected Adapter cannot open another handle.
    pub async fn connect_peer(&self) -> Result<Database, TestDatabaseError> {
        Database::connect(self.options.clone())
            .await
            .map_err(Into::into)
    }

    /// Opens a peer handle whose Postgres notification liveness check runs every `keepalive`.
    ///
    /// # Errors
    ///
    /// Returns an error when the selected Adapter cannot open another handle.
    pub async fn connect_peer_with_notification_keepalive(
        &self,
        keepalive: std::time::Duration,
    ) -> Result<Database, TestDatabaseError> {
        Database::connect_with_notification_keepalive(self.options.clone(), keepalive)
            .await
            .map_err(Into::into)
    }

    /// Opens a peer handle that waits at most `writer_wait` for the `SQLite`
    /// writer before a write fails as busy.
    ///
    /// # Errors
    ///
    /// Returns an error when the selected Adapter cannot open another handle.
    pub async fn connect_peer_with_writer_wait(
        &self,
        writer_wait: std::time::Duration,
    ) -> Result<Database, TestDatabaseError> {
        Database::connect_with_writer_wait(self.options.clone(), writer_wait)
            .await
            .map_err(Into::into)
    }

    /// Runs raw SQL against this fixture's isolated storage on a separate connection.
    ///
    /// Fault-injection tests use this to install or remove a trigger after the
    /// fixture is arranged. Tests must not use it to arrange or read domain state.
    /// Returns the rows the statements changed, so a rewrite can prove it matched.
    ///
    /// # Errors
    ///
    /// Returns an error when the connection or any statement fails.
    pub async fn execute_fixture_sql(&self, sql: &str) -> Result<u64, TestDatabaseError> {
        use sqlx::Connection as _;
        let sql = sqlx::AssertSqlSafe(sql.to_owned());
        match &self.options {
            DatabaseOptions::Sqlite { path } => {
                let mut connection = sqlx::SqliteConnection::connect_with(
                    &sqlx::sqlite::SqliteConnectOptions::new().filename(path),
                )
                .await?;
                let rows = sqlx::raw_sql(sql).execute(&mut connection).await?;
                connection.close().await?;
                Ok(rows.rows_affected())
            }
            DatabaseOptions::Postgres { url } => {
                let mut connection = sqlx::PgConnection::connect(url).await?;
                let rows = sqlx::raw_sql(sql).execute(&mut connection).await?;
                connection.close().await?;
                Ok(rows.rows_affected())
            }
        }
    }

    /// Makes every row delete from `table` fail on either database when
    /// `fail`, and lets deletes through again when not. A fault-injection
    /// test uses it to prove that a write which deletes from `table` rolls
    /// back whole.
    ///
    /// # Errors
    ///
    /// Returns an error when the connection or the trigger statement fails.
    pub async fn fail_deletes(&self, table: &str, fail: bool) -> Result<(), TestDatabaseError> {
        let name = format!("fail_deletes_from_{table}");
        let sql = match (&self.options, fail) {
            (DatabaseOptions::Sqlite { .. }, true) => format!(
                "CREATE TRIGGER {name} BEFORE DELETE ON {table} \
                 BEGIN SELECT RAISE(ABORT, 'injected delete failure'); END;"
            ),
            (DatabaseOptions::Sqlite { .. }, false) => format!("DROP TRIGGER {name};"),
            (DatabaseOptions::Postgres { .. }, true) => format!(
                "CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql \
                 AS $$ BEGIN RAISE EXCEPTION 'injected delete failure'; END $$; \
                 CREATE TRIGGER {name} BEFORE DELETE ON {table} \
                 FOR EACH ROW EXECUTE FUNCTION {name}();"
            ),
            (DatabaseOptions::Postgres { .. }, false) => {
                format!("DROP TRIGGER {name} ON {table}; DROP FUNCTION {name}();")
            }
        };
        self.execute_fixture_sql(&sql).await.map(drop)
    }

    async fn sqlite(plan: &MigrationPlan) -> Result<Self, TestDatabaseError> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("coral.sqlite");
        let options = DatabaseOptions::Sqlite { path: path.clone() };
        let database = if copy_sqlite_template(plan, &path).await? {
            Arc::new(Database::connect(options.clone()).await?)
        } else {
            let database = Arc::new(Database::connect(options.clone()).await?);
            database.migrate(plan).await?;
            database
        };
        connect_virtual_tables(&database, &options).await?;
        Ok(Self {
            database,
            options,
            _sqlite_directory: Some(directory),
        })
    }

    async fn postgres(plan: &MigrationPlan, base_url: &str) -> Result<Self, TestDatabaseError> {
        let options = postgres_schema(base_url, SearchPath::WithPublic).await?;
        let database = Arc::new(Database::connect(options.clone()).await?);
        database.migrate(plan).await?;
        Ok(Self {
            database,
            options,
            _sqlite_directory: None,
        })
    }
}

/// Copies a pre-migrated `SQLite` template for `plan` into `destination`,
/// building and atomically caching the template on first use across test
/// processes (including `cargo nextest` per-test subprocesses).
///
/// Returns `Ok(true)` when `destination` was populated from a migrated
/// template (so callers need not re-run `plan`), or `Ok(false)` if the cache
/// directory could not be used and the caller should migrate directly.
/// Migration errors from `plan` itself are returned directly so tests of
/// failing plans observe the exact error.
async fn copy_sqlite_template(
    plan: &MigrationPlan,
    destination: &std::path::Path,
) -> Result<bool, TestDatabaseError> {
    let Some(cache_dir) = sqlite_template_cache_dir() else {
        return Ok(false);
    };
    let template_path = cache_dir.join(format!("v2-{}.sqlite", sqlite_plan_digest(plan)));

    if copy_existing_template(&template_path, destination) {
        return Ok(true);
    }

    // Build in a sibling temp directory on the same filesystem so the final
    // rename into `template_path` is atomic across concurrent test processes.
    let Ok(staging_dir) = tempfile::tempdir_in(&cache_dir) else {
        return Ok(false);
    };
    let staging_path = staging_dir.path().join("template.sqlite");
    let staging_db = Database::connect(DatabaseOptions::Sqlite {
        path: staging_path.clone(),
    })
    .await?;
    staging_db.migrate(plan).await?;
    staging_db.close().await;

    // Flush the WAL and switch back to DELETE journal mode so the entire
    // migrated database lives in one self-contained `.sqlite` file.
    {
        use sqlx::Connection as _;
        let mut connection = sqlx::SqliteConnection::connect_with(
            &sqlx::sqlite::SqliteConnectOptions::new().filename(&staging_path),
        )
        .await?;
        sqlx::raw_sql("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA journal_mode = DELETE;")
            .execute(&mut connection)
            .await?;
        connection.close().await?;
    }

    // Publish atomically; if another process won the race or a stale
    // unreadable file sits at `template_path`, fall back to copying our fresh
    // `staging_path` or returning `Ok(false)` for direct migration.
    match std::fs::rename(&staging_path, &template_path) {
        Ok(()) => Ok(copy_existing_template(&template_path, destination)),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            if copy_existing_template(&template_path, destination) {
                return Ok(true);
            }
            Ok(copy_existing_template(&staging_path, destination))
        }
        Err(_) => Ok(copy_existing_template(&staging_path, destination)),
    }
}

/// Copies `source` into `destination`, returning `false` on any I/O error
/// (including `NotFound` or `PermissionDenied`) and removing any partial file
/// at `destination` so the caller can fall back cleanly to direct migration.
fn copy_existing_template(source: &std::path::Path, destination: &std::path::Path) -> bool {
    if std::fs::copy(source, destination).is_ok() {
        return true;
    }
    let _ignored = std::fs::remove_file(destination);
    false
}

/// Returns a private per-user template cache directory (`0o700` on Unix),
/// returning `None` if it cannot be created or is owned by another user.
fn sqlite_template_cache_dir() -> Option<std::path::PathBuf> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt as _, MetadataExt as _, PermissionsExt as _};

        let uid = current_unix_uid()?;
        let dir = std::env::temp_dir().join(format!("coral-test-sqlite-templates-{uid}"));
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true).mode(0o700);
        builder.create(&dir).ok()?;
        let meta = std::fs::symlink_metadata(&dir).ok()?;
        if !meta.file_type().is_dir() || meta.uid() != uid {
            return None;
        }
        if meta.permissions().mode() & 0o077 != 0 {
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).ok()?;
        }
        Some(dir)
    }
    #[cfg(not(unix))]
    {
        let dir = std::env::temp_dir().join("coral-test-sqlite-templates");
        std::fs::create_dir_all(&dir).ok()?;
        Some(dir)
    }
}

#[cfg(unix)]
fn current_unix_uid() -> Option<u32> {
    use std::os::unix::fs::MetadataExt as _;
    use std::sync::OnceLock;

    static UID: OnceLock<Option<u32>> = OnceLock::new();
    *UID.get_or_init(|| {
        let probe = tempfile::tempdir().ok()?;
        Some(std::fs::metadata(probe.path()).ok()?.uid())
    })
}

/// Deterministic SHA-256 hex digest of both halves of `plan`, ensuring any
/// change to SQL, ordering, migration type, table name, or rolling-upgrade
/// annotations yields a distinct template file.
fn sqlite_plan_digest(plan: &MigrationPlan) -> String {
    let mut context = ring::digest::Context::new(&ring::digest::SHA256);
    context.update(b"coral-sqlite-template-v2\0");
    for (tag, system) in [
        (b"sqlite\0" as &[u8], DatabaseSystem::Sqlite),
        (b"postgres\0", DatabaseSystem::Postgres),
    ] {
        let migrator = plan.for_system(system);
        context.update(tag);
        update_len_prefixed(&mut context, migrator.table_name.as_bytes());
        for migration in migrator.iter() {
            context.update(&migration.version.to_le_bytes());
            let type_tag: u8 = match migration.migration_type {
                sqlx::migrate::MigrationType::Simple => 0,
                sqlx::migrate::MigrationType::ReversibleUp => 1,
                sqlx::migrate::MigrationType::ReversibleDown => 2,
            };
            context.update(&[type_tag]);
            update_len_prefixed(&mut context, migration.description.as_bytes());
            update_len_prefixed(&mut context, migration.sql.as_str().as_bytes());
            update_len_prefixed(&mut context, migration.checksum.as_ref());
        }
    }
    let digest = context.finish();
    let mut hex = String::with_capacity(digest.as_ref().len() * 2);
    for &byte in digest.as_ref() {
        hex.push(hex_nibble(byte >> 4));
        hex.push(hex_nibble(byte & 0x0f));
    }
    hex
}

const fn hex_nibble(nibble: u8) -> char {
    match nibble {
        0..=9 => (b'0' + nibble) as char,
        _ => (b'a' + (nibble - 10)) as char,
    }
}

fn update_len_prefixed(context: &mut ring::digest::Context, bytes: &[u8]) {
    context.update(&(bytes.len() as u64).to_le_bytes());
    context.update(bytes);
}

/// Connects every virtual table on the `SQLite` writer, as a production writer
/// does on its first write.
///
/// Fault-injection tests change the schema from a separate connection after
/// the writer loaded it. `SQLite` then fails the writer's first statement that
/// fires a trigger into a virtual table it has not connected: it reports the
/// statement's own table as missing when that table has a foreign key.
/// Production changes the schema only while it migrates, before its writer
/// loads the schema.
async fn connect_virtual_tables(
    database: &Database,
    options: &DatabaseOptions,
) -> Result<(), TestDatabaseError> {
    use sqlx::Connection as _;
    let DatabaseOptions::Sqlite { path } = options else {
        return Ok(());
    };
    let mut connection = sqlx::SqliteConnection::connect_with(
        &sqlx::sqlite::SqliteConnectOptions::new().filename(path),
    )
    .await?;
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND sql LIKE 'CREATE VIRTUAL TABLE%'",
    )
    .fetch_all(&mut connection)
    .await?;
    connection.close().await?;
    let mut transaction = database.begin().await?;
    for table in tables {
        transaction
            .execute_script(&format!("SELECT 1 FROM \"{table}\" LIMIT 0"))
            .await?;
    }
    transaction.rollback().await?;
    Ok(())
}

/// Whether a Postgres schema's search path reaches `public`, where the
/// database's shared extensions live.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SearchPath {
    /// The schema, then `public`, like a default deployment's
    /// `"$user", public`.
    WithPublic,
    /// The schema alone, so no extension is on the search path, as on a
    /// Postgres where Coral's role may not create one.
    SchemaOnly,
}

/// Creates an empty schema in the Postgres test database and returns the
/// options that open it, for tests of what runs before the migration chain.
/// The database's shared extensions are in `public`, as for every fixture.
///
/// # Errors
///
/// Returns an error when `CORAL_TEST_POSTGRES_URL` is missing or invalid, or
/// when the schema or the extensions cannot be created.
pub async fn empty_postgres_schema(
    search_path: SearchPath,
) -> Result<DatabaseOptions, TestDatabaseError> {
    let base_url = optional_environment(POSTGRES_URL_ENV)?.ok_or_else(|| {
        TestDatabaseError::Config(format!(
            "{POSTGRES_URL_ENV} must be set for a Postgres schema"
        ))
    })?;
    postgres_schema(&base_url, search_path).await
}

async fn postgres_schema(
    base_url: &str,
    search_path: SearchPath,
) -> Result<DatabaseOptions, TestDatabaseError> {
    coral_db::validate_postgres_url(base_url)?;
    let administration_pool = sqlx::PgPool::connect(base_url).await?;
    let schema = format!("coral_test_{}", Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&administration_pool)
        .await?;
    install_shared_extensions(&administration_pool).await?;
    administration_pool.close().await;

    let mut scoped_url = url::Url::parse(base_url)?;
    scoped_url.query_pairs_mut().append_pair(
        "options[search_path]",
        &match search_path {
            SearchPath::WithPublic => format!("{schema},public"),
            SearchPath::SchemaOnly => schema,
        },
    );
    Ok(DatabaseOptions::Postgres {
        url: scoped_url.into(),
    })
}

/// Installs the extensions Coral's boot checks require once per disposable
/// database, in `public`.
///
/// An extension lives in one schema per database. Created from a fixture, it
/// would land in that fixture's schema, off every other fixture's search
/// path. Concurrent fixtures can race to create it; the loser's duplicate
/// error means it exists.
async fn install_shared_extensions(pool: &sqlx::PgPool) -> Result<(), sqlx::Error> {
    const UNIQUE_VIOLATION: &str = "23505";
    const DUPLICATE_OBJECT: &str = "42710";
    for statement in [
        "CREATE EXTENSION IF NOT EXISTS pg_trgm SCHEMA public",
        // Universal Search's vector side, for tests that turn it on. The
        // test Postgres image ships pgvector.
        "CREATE EXTENSION IF NOT EXISTS vector SCHEMA public",
    ] {
        match sqlx::query(statement).execute(pool).await {
            Ok(_) => {}
            Err(sqlx::Error::Database(error))
                if matches!(
                    error.code().as_deref(),
                    Some(UNIQUE_VIOLATION | DUPLICATE_OBJECT)
                ) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

/// Returns the database system selected for backend-neutral tests.
///
/// # Errors
///
/// Returns an error when test bootstrap configuration is missing or invalid.
pub fn selected_database() -> Result<DatabaseSystem, TestDatabaseError> {
    let selection = optional_environment(TEST_DATABASE_ENV)?;
    let postgres_url = optional_environment(POSTGRES_URL_ENV)?;
    select_database(selection.as_deref(), postgres_url.as_deref())
        .map_err(TestDatabaseError::Config)
}

/// Marks a unit-returning test as meaningful only on one database Adapter.
///
/// On the other selected Adapter, the test returns before arranging its
/// backend-specific fixture. Rust's standard test harness reports that early
/// return as a passing test rather than a distinct skipped state.
#[macro_export]
macro_rules! database_only {
    ($system:ident) => {
        if $crate::selected_database().expect("resolve selected test database")
            != $crate::DatabaseSystem::$system
        {
            return;
        }
    };
}

fn select_database(
    selection: Option<&str>,
    postgres_url: Option<&str>,
) -> Result<DatabaseSystem, String> {
    match selection {
        None | Some("sqlite") => Ok(DatabaseSystem::Sqlite),
        Some("postgres") if postgres_url.is_some_and(|url| !url.is_empty()) => {
            Ok(DatabaseSystem::Postgres)
        }
        Some("postgres") => Err(format!(
            "{POSTGRES_URL_ENV} must be set when {TEST_DATABASE_ENV}=postgres"
        )),
        Some("") => Err(format!(
            "{TEST_DATABASE_ENV} must be sqlite or postgres, got an empty value"
        )),
        Some(selection) => Err(format!(
            "{TEST_DATABASE_ENV} must be sqlite or postgres, got {selection}"
        )),
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "this test-only crate is the database-test process bootstrap"
)]
fn optional_environment(name: &str) -> Result<Option<String>, TestDatabaseError> {
    match std::env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => Err(TestDatabaseError::Config(format!(
            "{name} must contain valid Unicode"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ticking_clock_shares_progress_across_clones_and_never_wraps() {
        use coral_db::{Clock as _, UnixNanos};

        let clock =
            TickingClock::starting_at(UnixNanos::new(i64::MAX - 10), Duration::from_nanos(5));
        let clone = clock.clone();
        assert_eq!(clock.now(), UnixNanos::new(i64::MAX - 10));
        assert_eq!(clone.now(), UnixNanos::new(i64::MAX - 5));
        assert_eq!(clock.now(), UnixNanos::new(i64::MAX));
        std::panic::catch_unwind(|| clock.now()).expect_err("reading past i64::MAX must panic");
    }

    #[tokio::test(start_paused = true)]
    async fn eventually_helpers_poll_until_ready_or_limit() {
        let mut attempts = 0_u8;
        let resolved = eventually(async || {
            attempts += 1;
            (attempts == 2).then_some(42)
        })
        .await;
        assert_eq!(resolved, 42);
        assert!(!eventually_holds(Duration::from_millis(15), async || false).await);
    }

    #[test]
    fn sqlite_is_the_explicit_and_implicit_default() {
        assert_eq!(
            select_database(None, None).expect("implicit SQLite selection"),
            DatabaseSystem::Sqlite
        );
        assert_eq!(
            select_database(Some("sqlite"), None).expect("explicit SQLite selection"),
            DatabaseSystem::Sqlite
        );
    }

    #[test]
    fn postgres_requires_a_nonempty_url() {
        for url in [None, Some("")] {
            assert_eq!(
                select_database(Some("postgres"), url).expect_err("missing URL must fail"),
                format!("{POSTGRES_URL_ENV} must be set when {TEST_DATABASE_ENV}=postgres")
            );
        }
        assert_eq!(
            select_database(Some("postgres"), Some("postgres://localhost/coral_test"))
                .expect("Postgres selection"),
            DatabaseSystem::Postgres
        );
    }

    #[test]
    fn unknown_database_selection_is_rejected() {
        assert_eq!(
            select_database(Some("mysql"), None).expect_err("unknown selection must fail"),
            "CORAL_TEST_DATABASE must be sqlite or postgres, got mysql"
        );
    }

    #[test]
    fn empty_database_selection_is_rejected() {
        assert_eq!(
            select_database(Some(""), None).expect_err("empty selection must fail"),
            "CORAL_TEST_DATABASE must be sqlite or postgres, got an empty value"
        );
    }

    #[tokio::test]
    async fn sqlite_template_isolates_instances_and_distinct_plans() {
        database_only!(Sqlite);
        let plan = coral_db::migration_plan();
        let first = TestDatabase::new(plan).await.expect("first fixture");
        let second = TestDatabase::new(plan).await.expect("second fixture");
        let (
            DatabaseOptions::Sqlite { path: first_path },
            DatabaseOptions::Sqlite { path: second_path },
        ) = (first.options(), second.options())
        else {
            panic!("expected SQLite options");
        };
        assert_ne!(
            first_path, second_path,
            "each fixture owns its own isolated file"
        );

        // Mutating the first database must never leak into the second or into
        // the cached template.
        provision_user(
            first.database(),
            "user:template-isolation",
            coral_workspace::OrganizationRole::Owner,
        )
        .await;
        assert!(
            coral_workspace::OrganizationModule::new(first.database())
                .has_owner()
                .await
                .expect("check owner on first fixture")
        );
        let third = TestDatabase::new(plan).await.expect("third fixture");
        for fixture in [&second, &third] {
            assert!(
                !coral_workspace::OrganizationModule::new(fixture.database())
                    .has_owner()
                    .await
                    .expect("check owner isolation"),
                "template must remain clean and isolated"
            );
        }

        // Different migration plans produce distinct template digests, and a
        // failing migration returns its error without caching a broken template.
        let earlier = migration_plan_before(10);
        assert_ne!(sqlite_plan_digest(plan), sqlite_plan_digest(&earlier));
        let broken = migration_plan_with([sqlx::migrate::Migration::new(
            999_999,
            "broken_template_test".into(),
            sqlx::migrate::MigrationType::Simple,
            sqlx::SqlStr::from_static("NOT VALID SQL;"),
            false,
        )]);
        TestDatabase::new(&broken)
            .await
            .err()
            .expect("broken migration plan must fail");

        // Plans differing only in `migration_type` (e.g. Simple vs ReversibleDown)
        // must produce distinct digests so down-only steps never collide with up steps.
        let simple_plan = migration_plan_with([sqlx::migrate::Migration::new(
            999_998,
            "same_sql_different_type".into(),
            sqlx::migrate::MigrationType::Simple,
            sqlx::SqlStr::from_static("CREATE TABLE template_type_probe (id INTEGER PRIMARY KEY);"),
            false,
        )]);
        let down_plan = migration_plan_with([sqlx::migrate::Migration::new(
            999_998,
            "same_sql_different_type".into(),
            sqlx::migrate::MigrationType::ReversibleDown,
            sqlx::SqlStr::from_static("CREATE TABLE template_type_probe (id INTEGER PRIMARY KEY);"),
            false,
        )]);
        assert_ne!(
            sqlite_plan_digest(&simple_plan),
            sqlite_plan_digest(&down_plan)
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn sqlite_template_unreadable_cache_entry_falls_back_to_direct_migration() {
        use std::os::unix::fs::PermissionsExt as _;

        database_only!(Sqlite);
        let unreadable_plan = migration_plan_with([sqlx::migrate::Migration::new(
            999_997,
            "unreadable_template_fallback".into(),
            sqlx::migrate::MigrationType::Simple,
            sqlx::SqlStr::from_static(
                "CREATE TABLE unreadable_template_probe (id INTEGER PRIMARY KEY);",
            ),
            false,
        )]);
        let cache_dir = sqlite_template_cache_dir().expect("private template cache dir");
        let blocked_path = cache_dir.join(format!(
            "v2-{}.sqlite",
            sqlite_plan_digest(&unreadable_plan)
        ));
        std::fs::write(&blocked_path, b"not readable").expect("seed blocked file");
        std::fs::set_permissions(&blocked_path, std::fs::Permissions::from_mode(0o000))
            .expect("make template unreadable");
        let fallback = TestDatabase::new(&unreadable_plan).await;
        let _restore =
            std::fs::set_permissions(&blocked_path, std::fs::Permissions::from_mode(0o600));
        let _cleanup = std::fs::remove_file(&blocked_path);
        let fallback = fallback.expect("unreadable cached template falls back cleanly");
        assert_eq!(
            fallback
                .execute_fixture_sql("INSERT INTO unreadable_template_probe (id) VALUES (1)")
                .await
                .expect("migrated table exists after fallback"),
            1
        );
    }
}
