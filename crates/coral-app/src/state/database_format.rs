//! Read-only database state-format checks performed before migrations.

use std::io;
use std::path::Path;
use std::time::Duration;

use coral_db::{DatabaseOptions, DatabaseSystem, ReadOnlyDatabase};
use rusqlite::OpenFlags;
use sea_query::{Alias, Expr, ExprTrait as _, JoinType, Order, Query, SelectStatement};

use super::migrations::{rows_agree_with_migration_plan, rows_match_migration_plan_exactly};
use crate::bootstrap::{AppError, StateRefusal};

const CURRENT_DATABASE_FORMAT: &str = "coral-state-v1";
const DATABASE_FORMAT_TABLE: &str = "coral_state_format";
const SQLITE_INSPECT_BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// Result of inspecting a database read-only against this build's exact schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SchemaCheck {
    /// The database has the current state format marker and its applied
    /// migration ledger matches this build's migration plan step for step,
    /// with no pending migrations and no migrations from a newer build.
    CurrentBuild,
    /// The database is missing, uninitialized, pre-v1, malformed, behind this
    /// build's migrations, ahead of this build's migrations, or has drifted
    /// migrations. Nothing was written or created.
    Mismatch,
}

/// Verifies read-only that `config` already exists and has the current state
/// format marker and exact migration-ledger agreement with this build's plan —
/// without creating any file, table, or migration row.
pub(crate) async fn check_exact_database_schema(
    config: &DatabaseOptions,
) -> Result<SchemaCheck, AppError> {
    match config {
        DatabaseOptions::Sqlite { path } => check_exact_sqlite_schema(path),
        DatabaseOptions::Postgres { url } => check_exact_postgres_schema(url).await,
    }
}

/// Verifies that an existing configured database belongs to the current Coral
/// state format. An empty database is fresh and can be initialized later.
///
/// Every probe is read-only. The state-initialization owner calls this before
/// publishing the filesystem marker or opening a migration-capable pool.
pub(super) async fn validate_database_state(config: &DatabaseOptions) -> Result<(), AppError> {
    match config {
        DatabaseOptions::Sqlite { path } => validate_sqlite(path),
        DatabaseOptions::Postgres { url } => validate_postgres(url).await,
    }
}

fn check_exact_sqlite_schema(path: &Path) -> Result<SchemaCheck, AppError> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => {}
        Ok(_) => return Ok(SchemaCheck::Mismatch),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(SchemaCheck::Mismatch),
        Err(error) => return Err(error.into()),
    }

    let connection = match open_sqlite_read_only(path) {
        Ok(connection) => connection,
        Err(error) => return sqlite_exact_probe_error(&error),
    };
    let marker_exists = match sqlite_table_exists(&connection, DATABASE_FORMAT_TABLE) {
        Ok(exists) => exists,
        Err(error) => return sqlite_exact_probe_error(&error),
    };
    if !marker_exists {
        return Ok(SchemaCheck::Mismatch);
    }
    let marker_rows = match read_sqlite_marker_rows(&connection) {
        Ok(rows) => rows,
        Err(error) => return sqlite_exact_probe_error(&error),
    };
    if validate_marker_rows(&marker_rows).is_err() {
        return Ok(SchemaCheck::Mismatch);
    }
    let ledger_exists = match sqlite_table_exists(&connection, "_sqlx_migrations") {
        Ok(exists) => exists,
        Err(error) => return sqlite_exact_probe_error(&error),
    };
    if !ledger_exists {
        return Ok(SchemaCheck::Mismatch);
    }
    let rows = match read_sqlite_ledger_rows(&connection) {
        Ok(rows) => rows,
        Err(error) => return sqlite_exact_probe_error(&error),
    };
    if rows_match_migration_plan_exactly(&rows, DatabaseSystem::Sqlite) {
        Ok(SchemaCheck::CurrentBuild)
    } else {
        Ok(SchemaCheck::Mismatch)
    }
}

async fn check_exact_postgres_schema(url: &str) -> Result<SchemaCheck, AppError> {
    let database = ReadOnlyDatabase::connect_read_only(DatabaseOptions::Postgres {
        url: url.to_string(),
    })
    .await?;
    let result = check_exact_postgres_schema_on(&database).await;
    database.close().await;
    result
}

async fn check_exact_postgres_schema_on(
    database: &ReadOnlyDatabase,
) -> Result<SchemaCheck, AppError> {
    let current_schema = postgres_current_schema(database).await?;
    if !postgres_table_exists(database, &current_schema, DATABASE_FORMAT_TABLE).await? {
        return Ok(SchemaCheck::Mismatch);
    }
    let marker_rows = match database.fetch_all(postgres_marker_rows()).await {
        Ok(rows) => rows,
        Err(error) => return postgres_exact_probe_error(error),
    };
    if validate_marker_rows(&marker_rows).is_err() {
        return Ok(SchemaCheck::Mismatch);
    }
    if !postgres_table_exists(database, &current_schema, "_sqlx_migrations").await? {
        return Ok(SchemaCheck::Mismatch);
    }
    let rows: Vec<(i64, Vec<u8>, bool)> = match database.fetch_all(postgres_ledger_rows()).await {
        Ok(rows) => rows,
        Err(error) => return postgres_exact_probe_error(error),
    };
    if rows_match_migration_plan_exactly(&rows, DatabaseSystem::Postgres) {
        Ok(SchemaCheck::CurrentBuild)
    } else {
        Ok(SchemaCheck::Mismatch)
    }
}

fn open_sqlite_read_only(path: &Path) -> Result<rusqlite::Connection, rusqlite::Error> {
    let connection = rusqlite::Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    connection.busy_timeout(SQLITE_INSPECT_BUSY_TIMEOUT)?;
    Ok(connection)
}

fn sqlite_table_exists(
    connection: &rusqlite::Connection,
    table_name: &str,
) -> Result<bool, rusqlite::Error> {
    connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1)",
        [table_name],
        |row| row.get(0),
    )
}

fn read_sqlite_marker_rows(
    connection: &rusqlite::Connection,
) -> Result<Vec<(String, String)>, rusqlite::Error> {
    connection
        .prepare("SELECT id, format FROM coral_state_format ORDER BY id")
        .and_then(|mut statement| {
            statement
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?
                .collect::<Result<Vec<_>, _>>()
        })
}

fn read_sqlite_ledger_rows(
    connection: &rusqlite::Connection,
) -> Result<Vec<(i64, Vec<u8>, bool)>, rusqlite::Error> {
    connection
        .prepare("SELECT version, checksum, success FROM _sqlx_migrations ORDER BY version")
        .and_then(|mut statement| {
            statement
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
                .collect::<Result<Vec<_>, _>>()
        })
}

async fn postgres_current_schema(database: &ReadOnlyDatabase) -> Result<String, AppError> {
    let current_schema: Option<(String,)> = database
        .fetch_optional(
            Query::select()
                .expr(Expr::cust("current_schema()"))
                .to_owned(),
        )
        .await?;
    Ok(current_schema
        .ok_or_else(|| {
            AppError::from(coral_db::Error::Config(
                "Postgres has no current schema".to_owned(),
            ))
        })?
        .0)
}

fn postgres_ledger_rows() -> SelectStatement {
    Query::select()
        .columns([
            Alias::new("version"),
            Alias::new("checksum"),
            Alias::new("success"),
        ])
        .from(Alias::new("_sqlx_migrations"))
        .order_by(Alias::new("version"), Order::Asc)
        .to_owned()
}

fn sqlite_exact_probe_error(error: &rusqlite::Error) -> Result<SchemaCheck, AppError> {
    if is_sqlite_unavailable(error) {
        Err(database_probe_unavailable_error())
    } else {
        Ok(SchemaCheck::Mismatch)
    }
}

fn postgres_exact_probe_error(error: coral_db::Error) -> Result<SchemaCheck, AppError> {
    if error.is_schema_shape_error() {
        Ok(SchemaCheck::Mismatch)
    } else {
        Err(error.into())
    }
}

fn validate_sqlite(path: &Path) -> Result<(), AppError> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => {}
        Ok(_) => return Err(pre_v1_database_error()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    }

    let connection = open_sqlite_read_only(path).map_err(pre_v1_database_probe_error)?;
    let marker_exists = sqlite_table_exists(&connection, DATABASE_FORMAT_TABLE)
        .map_err(pre_v1_database_probe_error)?;
    if marker_exists {
        let rows = read_sqlite_marker_rows(&connection).map_err(malformed_database_probe_error)?;
        validate_marker_rows(&rows)?;
        return validate_sqlite_migration_ledger(&connection);
    }

    let object_count: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%'",
            [],
            |row| row.get(0),
        )
        .map_err(pre_v1_database_probe_error)?;
    if object_count == 0 {
        Ok(())
    } else {
        Err(pre_v1_database_error())
    }
}

async fn validate_postgres(url: &str) -> Result<(), AppError> {
    let database = ReadOnlyDatabase::connect_read_only(DatabaseOptions::Postgres {
        url: url.to_string(),
    })
    .await?;
    let result = validate_postgres_on(&database).await;
    database.close().await;
    result
}

async fn validate_postgres_on(database: &ReadOnlyDatabase) -> Result<(), AppError> {
    let current_schema = postgres_current_schema(database).await?;
    if postgres_table_exists(database, &current_schema, DATABASE_FORMAT_TABLE).await? {
        let marker_rows = database
            .fetch_all(postgres_marker_rows())
            .await
            .map_err(malformed_database_probe_error)?;
        validate_marker_rows(&marker_rows)?;
        return validate_postgres_migration_ledger(database, &current_schema).await;
    }

    let schema_has_objects: Option<(i32,)> = database
        .fetch_optional(postgres_schema_objects(&current_schema))
        .await?;
    if schema_has_objects.is_some() {
        Err(pre_v1_database_error())
    } else {
        Ok(())
    }
}

async fn postgres_table_exists(
    database: &ReadOnlyDatabase,
    current_schema: &str,
    table_name: &str,
) -> Result<bool, AppError> {
    let row: Option<(i32,)> = database
        .fetch_optional(
            Query::select()
                .expr(Expr::val(1_i32))
                .from((Alias::new("information_schema"), Alias::new("tables")))
                .and_where(Expr::col(Alias::new("table_schema")).eq(current_schema))
                .and_where(Expr::col(Alias::new("table_name")).eq(table_name))
                .and_where(Expr::col(Alias::new("table_type")).eq("BASE TABLE"))
                .limit(1)
                .to_owned(),
        )
        .await?;
    Ok(row.is_some())
}

fn postgres_marker_rows() -> SelectStatement {
    Query::select()
        .columns([Alias::new("id"), Alias::new("format")])
        .from(Alias::new(DATABASE_FORMAT_TABLE))
        .order_by(Alias::new("id"), Order::Asc)
        .to_owned()
}

fn postgres_schema_objects(current_schema: &str) -> SelectStatement {
    let dependency = Alias::new("dependency");
    let namespace = Alias::new("namespace");
    Query::select()
        .expr(Expr::val(1_i32))
        .from_as(
            (Alias::new("pg_catalog"), Alias::new("pg_depend")),
            dependency.clone(),
        )
        .join_as(
            JoinType::InnerJoin,
            (Alias::new("pg_catalog"), Alias::new("pg_namespace")),
            namespace.clone(),
            Expr::col((dependency.clone(), Alias::new("refobjid")))
                .equals((namespace.clone(), Alias::new("oid"))),
        )
        .and_where(Expr::cust(
            "dependency.refclassid = 'pg_catalog.pg_namespace'::regclass",
        ))
        .and_where(Expr::col((dependency, Alias::new("refobjsubid"))).eq(0_i32))
        .and_where(Expr::col((namespace, Alias::new("nspname"))).eq(current_schema))
        // An administrator may install an extension Coral requires, such as
        // pg_trgm, into Coral's schema before the first boot. The extension
        // and its member objects are not Coral state.
        .and_where(Expr::cust(
            "dependency.classid <> 'pg_catalog.pg_extension'::regclass",
        ))
        // A hosted Postgres, such as Neon, sets default privileges in a new
        // database's schema. They are not Coral state either.
        .and_where(Expr::cust(
            "dependency.classid <> 'pg_catalog.pg_default_acl'::regclass",
        ))
        .and_where(Expr::cust(
            "NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend AS member \
             WHERE member.classid = dependency.classid \
             AND member.objid = dependency.objid \
             AND member.deptype = 'e')",
        ))
        .limit(1)
        .to_owned()
}

fn validate_sqlite_migration_ledger(connection: &rusqlite::Connection) -> Result<(), AppError> {
    if !sqlite_table_exists(connection, "_sqlx_migrations")
        .map_err(malformed_database_probe_error)?
    {
        return Err(malformed_database_marker_error());
    }
    let rows = read_sqlite_ledger_rows(connection).map_err(malformed_database_probe_error)?;
    validate_ledger_rows(&rows, DatabaseSystem::Sqlite)
}

async fn validate_postgres_migration_ledger(
    database: &ReadOnlyDatabase,
    current_schema: &str,
) -> Result<(), AppError> {
    if !postgres_table_exists(database, current_schema, "_sqlx_migrations").await? {
        return Err(malformed_database_marker_error());
    }
    let rows: Vec<(i64, Vec<u8>, bool)> = database
        .fetch_all(postgres_ledger_rows())
        .await
        .map_err(malformed_database_probe_error)?;
    validate_ledger_rows(&rows, DatabaseSystem::Postgres)
}

/// An empty ledger or a failed migration is broken state, not a migration this
/// build does not recognize.
fn validate_ledger_rows(
    rows: &[(i64, Vec<u8>, bool)],
    system: DatabaseSystem,
) -> Result<(), AppError> {
    if rows.is_empty() || rows.iter().any(|(_, _, success)| !success) {
        Err(malformed_database_marker_error())
    } else if rows_agree_with_migration_plan(rows, system) {
        Ok(())
    } else {
        Err(unknown_migrations_error())
    }
}

fn validate_marker_rows(rows: &[(String, String)]) -> Result<(), AppError> {
    if matches!(rows, [(id, format)] if id == "current" && format == CURRENT_DATABASE_FORMAT) {
        Ok(())
    } else {
        Err(malformed_database_marker_error())
    }
}

fn is_sqlite_unavailable(error: &rusqlite::Error) -> bool {
    matches!(
        error,
        rusqlite::Error::SqliteFailure(code, _)
            if matches!(
                code.code,
                rusqlite::ffi::ErrorCode::PermissionDenied
                    | rusqlite::ffi::ErrorCode::DatabaseBusy
                    | rusqlite::ffi::ErrorCode::DatabaseLocked
                    | rusqlite::ffi::ErrorCode::ReadOnly
                    | rusqlite::ffi::ErrorCode::SystemIoFailure
                    | rusqlite::ffi::ErrorCode::CannotOpen
                    | rusqlite::ffi::ErrorCode::FileLockingProtocolFailed
            )
    )
}

fn pre_v1_database_probe_error(error: rusqlite::Error) -> AppError {
    let unavailable = is_sqlite_unavailable(&error);
    drop(error);
    if unavailable {
        database_probe_unavailable_error()
    } else {
        pre_v1_database_error()
    }
}

fn database_probe_unavailable_error() -> AppError {
    StateRefusal::DatabaseUninspectable.into()
}

fn malformed_database_probe_error<E>(error: E) -> AppError {
    drop(error);
    malformed_database_marker_error()
}

fn pre_v1_database_error() -> AppError {
    StateRefusal::PreV1Database.into()
}

fn unknown_migrations_error() -> AppError {
    StateRefusal::UnknownMigrations.into()
}

fn malformed_database_marker_error() -> AppError {
    StateRefusal::MalformedDatabaseMarker.into()
}

#[cfg(test)]
mod tests {
    use sqlx::AssertSqlSafe;
    use sqlx::postgres::PgPoolOptions;

    use sea_query::{Alias, Order, Query};

    use super::validate_database_state;
    use crate::bootstrap::{self, AppError, StateRefusal};
    use coral_db::{Database, DatabaseOptions};
    use coral_test_support::TestDatabase;

    #[tokio::test]
    async fn ledger_problems_are_rejected_without_changing_state() {
        let last = "(SELECT MAX(version) FROM _sqlx_migrations)";
        // The rule itself is tested in `migrations`; these cases pin which
        // error each kind of ledger problem reports.
        let cases = [
            (
                "edited migration",
                format!(
                    "UPDATE _sqlx_migrations SET checksum = \
                     (SELECT checksum FROM _sqlx_migrations WHERE version = {last}) \
                     WHERE version = (SELECT MIN(version) FROM _sqlx_migrations)"
                ),
                StateRefusal::UnknownMigrations,
            ),
            (
                "removed migration",
                "DELETE FROM _sqlx_migrations \
                 WHERE version = (SELECT MIN(version) FROM _sqlx_migrations)"
                    .to_string(),
                StateRefusal::UnknownMigrations,
            ),
            (
                "failed migration",
                format!("UPDATE _sqlx_migrations SET success = FALSE WHERE version = {last}"),
                StateRefusal::MalformedDatabaseMarker,
            ),
            (
                "empty ledger",
                "DELETE FROM _sqlx_migrations".to_string(),
                StateRefusal::MalformedDatabaseMarker,
            ),
        ];
        for (label, fault, expected) in cases {
            let fixture = TestDatabase::new(coral_db::migration_plan())
                .await
                .expect("apply current migrations");
            fixture
                .execute_fixture_sql(&fault)
                .await
                .expect("damage the ledger");
            let before = ledger_rows(&fixture).await;

            let error = validate_database_state(fixture.options())
                .await
                .expect_err("a damaged ledger must be rejected");

            assert_refused(&error, &expected, label);
            assert_eq!(
                ledger_rows(&fixture).await,
                before,
                "{label}: ledger changed"
            );
        }
    }

    /// A rolling upgrade, or a rollback, starts an older Coral after a newer
    /// one migrated the database.
    #[tokio::test]
    async fn a_coral_older_than_its_database_starts_on_it() {
        use sqlx::SqlSafeStr as _;
        // Above every version of the plan, as a later release numbers a step.
        let newer = coral_test_support::migration_plan_with([sqlx::migrate::Migration::new(
            9001,
            "from a newer Coral".into(),
            sqlx::migrate::MigrationType::Simple,
            "CREATE TABLE newer_coral_fixture (id TEXT PRIMARY KEY)".into_sql_str(),
            false,
        )]);
        let fixture = TestDatabase::new(&newer)
            .await
            .expect("apply a newer Coral's migrations");
        let before = ledger_rows(&fixture).await;

        validate_database_state(fixture.options())
            .await
            .expect("recognize a newer Coral's database");
        // What the run reports is coral-db's rule, tested there.
        super::super::migrations::migrate_current(&fixture.database(), &|_| {})
            .await
            .expect("start on a newer Coral's database");

        assert_eq!(ledger_rows(&fixture).await, before);
    }

    /// A refusal names no row, so a refused database's data never reaches
    /// the operator's output.
    #[track_caller]
    fn assert_refused(error: &AppError, expected: &StateRefusal, case: &str) {
        assert!(
            matches!(error, AppError::StateRefused(refusal) if refusal == expected),
            "{case}: {error}"
        );
    }

    async fn ledger_rows(fixture: &TestDatabase) -> Vec<(i64, Vec<u8>)> {
        fixture
            .database()
            .fetch_all(
                Query::select()
                    .columns([Alias::new("version"), Alias::new("checksum")])
                    .from(Alias::new("_sqlx_migrations"))
                    .order_by(Alias::new("version"), Order::Asc)
                    .to_owned(),
            )
            .await
            .expect("read the ledger")
    }

    #[tokio::test]
    async fn database_state_format_contract_on_postgres() {
        coral_test_support::database_only!(Postgres);
        let url = bootstrap::env_var("CORAL_TEST_POSTGRES_URL")
            .expect("read Postgres test URL")
            .expect("the Postgres test selector requires CORAL_TEST_POSTGRES_URL");
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await
            .expect("open Postgres");
        let fresh_schema = create_schema(&pool, "fresh").await;
        let retired_schema = create_schema(&pool, "retired").await;
        let marker_schema = create_schema(&pool, "marker").await;
        let malformed_schema = create_schema(&pool, "malformed").await;

        // As in a default deployment, `public` holds the extensions the
        // chain's search steps use.
        let fresh = postgres_config(&url, &format!("{fresh_schema},public"));
        validate_database_state(&fresh)
            .await
            .expect("recognize fresh Postgres state");
        let db = Database::connect(fresh.clone())
            .await
            .expect("open fresh Postgres schema");
        coral_search::prepare_storage(
            &db,
            coral_search::VectorStorage::On {
                dimension: coral_embed::MANIFEST.dimension,
            },
        )
        .await
        .expect("check the search features");
        super::super::migrations::migrate_current(&db, &|_| {})
            .await
            .expect("migrate fresh Postgres schema");
        validate_database_state(&fresh)
            .await
            .expect("recognize current Postgres state");
        db.close().await;

        sqlx::query(AssertSqlSafe(format!(
            "CREATE TABLE {retired_schema}.legacy_sources (name TEXT NOT NULL)"
        )))
        .execute(&pool)
        .await
        .expect("create retired table");
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO {retired_schema}.legacy_sources VALUES ('canary-retired-source')"
        )))
        .execute(&pool)
        .await
        .expect("seed retired table");
        sqlx::query(AssertSqlSafe(format!(
            "CREATE TABLE {marker_schema}.coral_state_format (id TEXT, format TEXT)"
        )))
        .execute(&pool)
        .await
        .expect("create shadow marker table");
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO {marker_schema}.coral_state_format VALUES ('current', 'coral-state-v1')"
        )))
        .execute(&pool)
        .await
        .expect("seed shadow marker");
        assert_forged_marker_is_rejected(&pool, &url, &marker_schema).await;
        let retired = postgres_config(&url, &format!("{retired_schema},{marker_schema}"));
        let retired_error = validate_database_state(&retired)
            .await
            .expect_err("a later-schema marker must not bless retired current-schema state");
        assert_refused(&retired_error, &StateRefusal::PreV1Database, "retired");
        let retired_rows: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT COUNT(*) FROM {retired_schema}.legacy_sources"
        )))
        .fetch_one(&pool)
        .await
        .expect("count rejected retired rows");
        assert_eq!(retired_rows, 1, "rejection must not mutate retired state");

        assert_non_table_relations_are_rejected(&pool, &url).await;
        assert_malformed_marker_is_rejected(&pool, &url, &malformed_schema).await;

        for schema in [
            fresh_schema,
            retired_schema,
            marker_schema,
            malformed_schema,
        ] {
            sqlx::query(AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
                .execute(&pool)
                .await
                .expect("drop state-format test schema");
        }
        pool.close().await;
    }

    #[tokio::test]
    async fn an_administrators_setup_alone_is_fresh_postgres_state() {
        coral_test_support::database_only!(Postgres);
        let url = bootstrap::env_var("CORAL_TEST_POSTGRES_URL")
            .expect("read Postgres test URL")
            .expect("the Postgres test selector requires CORAL_TEST_POSTGRES_URL");
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await
            .expect("open Postgres");
        let cases = [
            // A role that may not create extensions depends on an
            // administrator installing Universal Search's pg_trgm before the
            // first boot, often in Coral's own schema. The test uses `hstore`
            // in its place: pg_trgm is already in this test database's
            // `public`, and an extension exists once per database.
            ("extension", "CREATE EXTENSION hstore SCHEMA {schema}"),
            // A hosted Postgres, such as Neon, sets default privileges in
            // every new database's `public`.
            (
                "default_acl",
                "ALTER DEFAULT PRIVILEGES IN SCHEMA {schema} GRANT SELECT ON TABLES TO PUBLIC",
            ),
        ];
        for (label, setup) in cases {
            let schema = create_schema(&pool, label).await;
            sqlx::query(AssertSqlSafe(setup.replace("{schema}", &schema)))
                .execute(&pool)
                .await
                .unwrap_or_else(|error| panic!("{label}: run the administrator's setup: {error}"));
            let setup_only = validate_database_state(&postgres_config(&url, &schema)).await;
            sqlx::query(AssertSqlSafe(format!(
                "CREATE TABLE {schema}.legacy_sources (name TEXT NOT NULL)"
            )))
            .execute(&pool)
            .await
            .unwrap_or_else(|error| panic!("{label}: create retired table: {error}"));
            let with_table = validate_database_state(&postgres_config(&url, &schema)).await;
            sqlx::query(AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
                .execute(&pool)
                .await
                .unwrap_or_else(|error| panic!("{label}: drop test schema: {error}"));

            setup_only.unwrap_or_else(|error| {
                panic!("{label}: the administrator's setup alone is fresh state: {error}")
            });
            let error = with_table.expect_err("a table beside the setup is pre-v1 state");
            assert_refused(&error, &StateRefusal::PreV1Database, label);
        }
        pool.close().await;
    }

    async fn assert_forged_marker_is_rejected(pool: &sqlx::PgPool, url: &str, marker_schema: &str) {
        let marker_error = validate_database_state(&postgres_config(url, marker_schema))
            .await
            .expect_err("a marker without the current migration ledger must be rejected");
        assert_refused(
            &marker_error,
            &StateRefusal::MalformedDatabaseMarker,
            "forged marker",
        );
        let marker_rows: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT COUNT(*) FROM {marker_schema}.coral_state_format"
        )))
        .fetch_one(pool)
        .await
        .expect("count rejected forged marker");
        assert_eq!(marker_rows, 1, "rejection must not mutate the marker");
    }

    async fn assert_malformed_marker_is_rejected(
        pool: &sqlx::PgPool,
        url: &str,
        malformed_schema: &str,
    ) {
        sqlx::query(AssertSqlSafe(format!(
            "CREATE TABLE {malformed_schema}.coral_state_format (id TEXT, format TEXT)"
        )))
        .execute(pool)
        .await
        .expect("create malformed marker table");
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO {malformed_schema}.coral_state_format VALUES ('current', 'wrong')"
        )))
        .execute(pool)
        .await
        .expect("seed malformed marker");
        let malformed_error = validate_database_state(&postgres_config(url, malformed_schema))
            .await
            .expect_err("malformed marker must be rejected");
        assert_refused(
            &malformed_error,
            &StateRefusal::MalformedDatabaseMarker,
            "malformed marker",
        );
        let malformed_rows: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT COUNT(*) FROM {malformed_schema}.coral_state_format"
        )))
        .fetch_one(pool)
        .await
        .expect("count malformed marker rows");
        assert_eq!(malformed_rows, 1, "rejection must not mutate the marker");
    }

    async fn assert_non_table_relations_are_rejected(pool: &sqlx::PgPool, url: &str) {
        let view_schema = create_schema(pool, "view").await;
        let sequence_schema = create_schema(pool, "sequence").await;
        sqlx::query(AssertSqlSafe(format!(
            "CREATE VIEW {view_schema}.legacy_sources AS SELECT 'github'::TEXT AS name"
        )))
        .execute(pool)
        .await
        .expect("create retired view");
        let view_error = validate_database_state(&postgres_config(url, &view_schema))
            .await
            .expect_err("a schema containing only a view must be rejected");
        assert_refused(&view_error, &StateRefusal::PreV1Database, "view");
        assert_relation_still_exists(pool, &view_schema, "legacy_sources").await;

        sqlx::query(AssertSqlSafe(format!(
            "CREATE SEQUENCE {sequence_schema}.legacy_sequence"
        )))
        .execute(pool)
        .await
        .expect("create retired sequence");
        let sequence_error = validate_database_state(&postgres_config(url, &sequence_schema))
            .await
            .expect_err("a schema containing only a sequence must be rejected");
        assert_refused(&sequence_error, &StateRefusal::PreV1Database, "sequence");
        assert_relation_still_exists(pool, &sequence_schema, "legacy_sequence").await;

        for schema in [view_schema, sequence_schema] {
            sqlx::query(AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
                .execute(pool)
                .await
                .expect("drop non-table state-format test schema");
        }
    }

    async fn assert_relation_still_exists(pool: &sqlx::PgPool, schema: &str, relation: &str) {
        let qualified = format!("{schema}.{relation}");
        let still_exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(qualified)
            .fetch_one(pool)
            .await
            .expect("inspect rejected relation");
        assert!(still_exists, "rejection must not remove {relation}");
    }

    async fn create_schema(pool: &sqlx::PgPool, label: &str) -> String {
        let schema = format!(
            "coral_state_format_{label}_{}",
            uuid::Uuid::new_v4().simple()
        );
        sqlx::query(AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(pool)
            .await
            .expect("create state-format test schema");
        schema
    }

    fn postgres_config(url: &str, search_path: &str) -> DatabaseOptions {
        let mut url = url::Url::parse(url).expect("parse Postgres test URL");
        url.query_pairs_mut()
            .append_pair("options[search_path]", search_path);
        DatabaseOptions::Postgres { url: url.into() }
    }

    #[tokio::test]
    async fn exact_schema_check_accepts_only_this_builds_plan_without_writing() {
        use sqlx::SqlSafeStr as _;

        // Current build schema is accepted.
        let current = TestDatabase::new(coral_db::migration_plan())
            .await
            .expect("apply current migrations");
        let before = ledger_rows(&current).await;
        assert_eq!(
            super::check_exact_database_schema(current.options())
                .await
                .expect("check current schema"),
            super::SchemaCheck::CurrentBuild
        );
        assert_eq!(ledger_rows(&current).await, before);

        // Missing / uninitialized database is refused without creating a file or table.
        let system = coral_test_support::selected_database().expect("selected database");
        match system {
            coral_db::DatabaseSystem::Sqlite => {
                let temp = tempfile::tempdir().expect("tempdir");
                let missing = temp.path().join("missing.db");
                assert_eq!(
                    super::check_exact_database_schema(&DatabaseOptions::Sqlite {
                        path: missing.clone(),
                    })
                    .await
                    .expect("check missing sqlite"),
                    super::SchemaCheck::Mismatch
                );
                assert!(!missing.exists(), "missing sqlite file must not be created");
            }
            coral_db::DatabaseSystem::Postgres => {
                let empty = coral_test_support::empty_postgres_schema(
                    coral_test_support::SearchPath::WithPublic,
                )
                .await
                .expect("empty postgres schema");
                assert_eq!(
                    super::check_exact_database_schema(&empty)
                        .await
                        .expect("check empty postgres"),
                    super::SchemaCheck::Mismatch
                );
            }
        }

        // Behind by 1 migration (pending migration) is refused without applying it.
        let behind = TestDatabase::new(coral_db::migration_plan())
            .await
            .expect("apply current migrations");
        behind
            .execute_fixture_sql(
                "DELETE FROM _sqlx_migrations \
                 WHERE version = (SELECT MAX(version) FROM _sqlx_migrations)",
            )
            .await
            .expect("drop latest migration ledger row");
        let before_behind = ledger_rows(&behind).await;
        assert_eq!(
            super::check_exact_database_schema(behind.options())
                .await
                .expect("check behind schema"),
            super::SchemaCheck::Mismatch
        );
        assert_eq!(ledger_rows(&behind).await, before_behind);

        // Ahead by 1 migration (newer build) is refused without modifying the ledger.
        let newer = coral_test_support::migration_plan_with([sqlx::migrate::Migration::new(
            9001,
            "from a newer Coral".into(),
            sqlx::migrate::MigrationType::Simple,
            "CREATE TABLE newer_coral_exact_fixture (id TEXT PRIMARY KEY)".into_sql_str(),
            false,
        )]);
        let ahead = TestDatabase::new(&newer)
            .await
            .expect("apply newer migrations");
        let before_ahead = ledger_rows(&ahead).await;
        assert_eq!(
            super::check_exact_database_schema(ahead.options())
                .await
                .expect("check ahead schema"),
            super::SchemaCheck::Mismatch
        );
        assert_eq!(ledger_rows(&ahead).await, before_ahead);
    }

    #[derive(Debug)]
    struct FakePgError(&'static str);

    impl std::fmt::Display for FakePgError {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(formatter, "sqlstate {}", self.0)
        }
    }

    impl std::error::Error for FakePgError {}

    impl sqlx::error::DatabaseError for FakePgError {
        fn message(&self) -> &str {
            self.0
        }

        fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
            Some(std::borrow::Cow::Borrowed(self.0))
        }

        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }

        fn kind(&self) -> sqlx::error::ErrorKind {
            sqlx::error::ErrorKind::Other
        }
    }

    #[test]
    fn postgres_exact_probe_error_preserves_permission_and_operational_errors() {
        for code in ["42703", "42P01", "42804", "42809"] {
            let err = coral_db::Error::Sqlx(sqlx::Error::Database(Box::new(FakePgError(code))));
            assert_eq!(
                super::postgres_exact_probe_error(err).expect(code),
                super::SchemaCheck::Mismatch,
                "{code}"
            );
        }
        assert_eq!(
            super::postgres_exact_probe_error(coral_db::Error::Sqlx(sqlx::Error::ColumnNotFound(
                "format".to_owned()
            )))
            .expect("column not found"),
            super::SchemaCheck::Mismatch
        );

        for (label, err) in [
            (
                "insufficient privilege (42501)",
                coral_db::Error::Sqlx(sqlx::Error::Database(Box::new(FakePgError("42501")))),
            ),
            (
                "admin shutdown (57P01)",
                coral_db::Error::Sqlx(sqlx::Error::Database(Box::new(FakePgError("57P01")))),
            ),
            (
                "pool timeout",
                coral_db::Error::Sqlx(sqlx::Error::PoolTimedOut),
            ),
        ] {
            let result = super::postgres_exact_probe_error(err);
            assert!(
                matches!(result, Err(AppError::Database(_))),
                "{label}: {result:?}"
            );
        }
    }
}
