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
        let options = DatabaseOptions::Sqlite {
            path: directory.path().join("coral.sqlite"),
        };
        let database = Arc::new(Database::connect(options.clone()).await?);
        database.migrate(plan).await?;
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
    fn every_clone_of_a_manual_clock_reads_what_one_of_them_set() {
        use coral_db::Clock as _;

        let clock = ManualClock::starting_at(coral_db::UnixNanos::new(1_000));
        let held_by_the_subject = clock.clone();

        clock.advance(Duration::from_nanos(500));
        assert_eq!(held_by_the_subject.now(), coral_db::UnixNanos::new(1_500));

        held_by_the_subject.set(coral_db::UnixNanos::new(40));
        assert_eq!(clock.now(), coral_db::UnixNanos::new(40));
    }

    #[test]
    fn ticking_clock_advances_by_its_step_on_each_read() {
        use coral_db::Clock as _;

        let clock =
            TickingClock::starting_at(coral_db::UnixNanos::new(100), Duration::from_nanos(5));
        let clone = clock.clone();

        assert_eq!(clock.now(), coral_db::UnixNanos::new(100));
        assert_eq!(clone.now(), coral_db::UnixNanos::new(105));
        assert_eq!(clock.now(), coral_db::UnixNanos::new(110));
    }

    #[test]
    fn ticking_clock_reaches_i64_max_and_refuses_to_wrap_past_it() {
        use coral_db::Clock as _;

        let clock = TickingClock::starting_at(
            coral_db::UnixNanos::new(i64::MAX - 5),
            Duration::from_nanos(5),
        );
        assert_eq!(clock.now(), coral_db::UnixNanos::new(i64::MAX - 5));
        assert_eq!(clock.now(), coral_db::UnixNanos::new(i64::MAX));
        let _overflow =
            std::panic::catch_unwind(|| clock.now()).expect_err("reading past i64::MAX must panic");
        let _still_overflows = std::panic::catch_unwind(|| clock.now())
            .expect_err("subsequent reading past i64::MAX must still panic");

        let from_negative = TickingClock::starting_at(
            coral_db::UnixNanos::new(i64::MIN),
            Duration::from_nanos(i64::MAX.unsigned_abs()),
        );
        assert_eq!(from_negative.now(), coral_db::UnixNanos::new(i64::MIN));
        assert_eq!(from_negative.now(), coral_db::UnixNanos::new(-1));
        assert_eq!(from_negative.now(), coral_db::UnixNanos::new(i64::MAX - 1));
        let _negative_overflow = std::panic::catch_unwind(|| from_negative.now())
            .expect_err("reading past i64::MAX from negative start must panic");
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

    static MIGRATOR: std::sync::LazyLock<coral_db::MigrationPlan> =
        std::sync::LazyLock::new(|| {
            coral_db::MigrationPlan::shared(&sqlx::migrate!("./tests/migrations").migrations)
        });

    #[tokio::test]
    async fn selected_database_is_live_and_shareable() {
        let fixture = TestDatabase::new(&MIGRATOR)
            .await
            .expect("create selected test database");
        fixture.database().ping().await.expect("ping database");
        let second = fixture.connect_peer().await.expect("connect peer");
        second.ping().await.expect("ping peer");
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
}
