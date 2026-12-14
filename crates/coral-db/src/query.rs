use sea_query::SelectStatement;
use sea_query_sqlx::SqlxBinder;
use sqlx::postgres::PgRow;
use sqlx::sqlite::SqliteRow;
use sqlx::{FromRow, Postgres, Sqlite};

use crate::backend::DatabaseBackend;
use crate::{Database, Error};
use coral_telemetry::metric;

/// A column of an aliased table, for repository queries that join or nest tables.
#[must_use]
pub fn column(table: &str, field: &str) -> sea_query::ColumnRef {
    use sea_query::IntoColumnRef as _;
    (sea_query::Alias::new(table), sea_query::Alias::new(field)).into_column_ref()
}

/// [`column()`] as an expression.
#[must_use]
pub fn col(table: &str, field: &str) -> sea_query::SimpleExpr {
    sea_query::Expr::col(column(table, field))
}

/// Acquires a pooled connection and builds a `sea-query` statement for the
/// active database backend.
macro_rules! with_connection {
    (
        $self:ident,
        $sqlite_pool:ident,
        $statement:ident,
        $operation:expr,
        $sqlite_error:expr,
        |$connection:ident, $db:ident, $sql:ident, $values:ident| $body:expr
    ) => {{
        $self.observe_pools();
        $self.statements.sent();
        match &$self.backend {
            DatabaseBackend::Sqlite { $sqlite_pool, .. } => {
                type $db = Sqlite;
                let ($sql, $values) = $statement.build_sqlx(sea_query::SqliteQueryBuilder);
                let mut $connection = acquire($sqlite_pool, metric::DbSystem::Sqlite, $operation)
                    .await
                    .map_err($sqlite_error)?;
                ($body).map_err($sqlite_error)
            }
            DatabaseBackend::Postgres(pool) => {
                type $db = Postgres;
                let ($sql, $values) = $statement.build_sqlx(sea_query::PostgresQueryBuilder);
                let mut $connection =
                    acquire(pool, metric::DbSystem::Postgresql, $operation).await?;
                ($body).map_err(Error::from)
            }
        }
    }};
}

impl Database {
    /// Executes one domain-owned statement outside a larger transaction.
    ///
    /// Domain Modules must use [`Database::begin`] when an invariant spans
    /// several statements or repository facets.
    ///
    /// # Errors
    ///
    /// Returns a backend query or constraint error.
    pub async fn execute<S>(&self, statement: S) -> Result<u64, Error>
    where
        S: SqlxBinder,
    {
        with_connection!(
            self,
            writes,
            statement,
            metric::AcquisitionOperation::Execute,
            crate::error::writer_busy,
            |connection, Db, sql, values| {
                sqlx::query_with::<Db, _>(sqlx::AssertSqlSafe(sql), values)
                    .execute(&mut *connection)
                    .await
                    .map(|result| result.rows_affected())
            }
        )
    }
}

impl<Access> Database<Access> {
    /// Fetches the first matching row with a domain-owned select statement.
    ///
    /// Returns `None` when no row matches. This does not verify that the
    /// statement matches at most one row.
    ///
    /// # Errors
    ///
    /// Returns a backend query or row-decoding error.
    pub async fn fetch_optional<T>(&self, statement: SelectStatement) -> Result<Option<T>, Error>
    where
        T: Send + Unpin,
        for<'row> T: FromRow<'row, SqliteRow>,
        for<'row> T: FromRow<'row, PgRow>,
    {
        with_connection!(
            self,
            reads,
            statement,
            metric::AcquisitionOperation::FetchOptional,
            Error::from,
            |connection, Db, sql, values| {
                sqlx::query_as_with::<Db, T, _>(sqlx::AssertSqlSafe(sql), values)
                    .fetch_optional(&mut *connection)
                    .await
            }
        )
    }

    /// Fetches and fully materializes all rows matching a domain-owned select.
    ///
    /// # Errors
    ///
    /// Returns a backend query or row-decoding error.
    pub async fn fetch_all<T>(&self, statement: SelectStatement) -> Result<Vec<T>, Error>
    where
        T: Send + Unpin,
        for<'row> T: FromRow<'row, SqliteRow>,
        for<'row> T: FromRow<'row, PgRow>,
    {
        with_connection!(
            self,
            reads,
            statement,
            metric::AcquisitionOperation::FetchAll,
            Error::from,
            |connection, Db, sql, values| {
                sqlx::query_as_with::<Db, T, _>(sqlx::AssertSqlSafe(sql), values)
                    .fetch_all(&mut *connection)
                    .await
            }
        )
    }
}

pub(crate) async fn acquire<DB: sqlx::Database>(
    pool: &sqlx::Pool<DB>,
    system: metric::DbSystem,
    operation: metric::AcquisitionOperation,
) -> Result<sqlx::pool::PoolConnection<DB>, sqlx::Error> {
    let acquisition = metric::database_acquiring(system, operation);
    let result = pool.acquire().await;
    acquisition.finish(&result);
    result
}
