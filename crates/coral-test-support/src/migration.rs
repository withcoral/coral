//! Coral's migration plan with test-only changes.
use coral_db::{DatabaseSystem, MigrationPlan};
use sqlx::migrate::{Migration, Migrator};

use crate::TestDatabase;

/// Coral's migration plan plus extra migrations, such as a fault trigger,
/// ordered by version. Both databases run the same extras.
#[must_use]
pub fn migration_plan_with(extra: impl IntoIterator<Item = Migration>) -> MigrationPlan {
    let extra: Vec<Migration> = extra.into_iter().collect();
    edited_migration_plan(|mut migrations| {
        migrations.extend(extra.iter().cloned());
        migrations
    })
}

/// Coral's migration plan up to, but not including, `version`: the schema an
/// earlier release left, for an upgrade test to fill before it migrates.
#[must_use]
pub fn migration_plan_before(version: i64) -> MigrationPlan {
    edited_migration_plan(|migrations| {
        migrations
            .into_iter()
            .filter(|migration| migration.version < version)
            .collect()
    })
}

/// Coral's migration plan with each database's migrations passed through
/// `edit`, such as a plan that stops before one version.
#[must_use]
pub fn edited_migration_plan(edit: impl Fn(Vec<Migration>) -> Vec<Migration>) -> MigrationPlan {
    let edited = |system| {
        let migrations = coral_db::migration_plan()
            .for_system(system)
            .migrations
            .to_vec();
        Migrator::with_migrations(edit(migrations))
    };
    MigrationPlan::new(
        edited(DatabaseSystem::Postgres),
        edited(DatabaseSystem::Sqlite),
    )
}

/// Columns added after an older upgrade test's starting schema (migration 80's
/// resource versions plus migration 93's `upstream_disabled`) that the current
/// Workspace and Organization Modules read or write when arranging fixtures.
const POST_SNAPSHOT_FIXTURE_COLUMNS: [(&str, &str, &str); 8] = [
    (
        "organization_authority_records",
        "upstream_disabled",
        "BIGINT NOT NULL DEFAULT 0",
    ),
    (
        "workspace_memberships",
        "version",
        "BIGINT NOT NULL DEFAULT 1",
    ),
    ("workspace_agents", "version", "BIGINT NOT NULL DEFAULT 1"),
    ("workspace_agents", "created_at_unix_nanos", "BIGINT"),
    ("workspace_agents", "updated_at_unix_nanos", "BIGINT"),
    (
        "agent_registrations",
        "version",
        "BIGINT NOT NULL DEFAULT 1",
    ),
    ("agent_registrations", "created_at_unix_nanos", "BIGINT"),
    ("agent_registrations", "updated_at_unix_nanos", "BIGINT"),
];

/// Adds the columns added after an older upgrade test's starting schema
/// (resource versions plus `upstream_disabled`) so the test can arrange
/// Organization Memberships, Workspaces, Memberships and Agents through the
/// current modules before running the upgrade. Coral itself never runs on a
/// schema older than its plan. Call [`drop_resource_version_columns`] before
/// the upgrade, which adds them.
///
/// # Panics
///
/// Panics when a statement fails, such as on a database that has the columns.
pub async fn add_resource_version_columns(fixture: &TestDatabase) {
    for (table, column, definition) in POST_SNAPSHOT_FIXTURE_COLUMNS {
        fixture
            .execute_fixture_sql(&format!(
                "ALTER TABLE {table} ADD COLUMN {column} {definition}"
            ))
            .await
            .expect("add a post-snapshot fixture column");
    }
}

/// Drops the columns that [`add_resource_version_columns`] added, with what
/// the Workspace and Organization Modules wrote there, so that the rows are as
/// an earlier release left them and the upgrade can add the columns.
///
/// # Panics
///
/// Panics when a statement fails.
pub async fn drop_resource_version_columns(fixture: &TestDatabase) {
    for (table, column, _definition) in POST_SNAPSHOT_FIXTURE_COLUMNS {
        fixture
            .execute_fixture_sql(&format!("ALTER TABLE {table} DROP COLUMN {column}"))
            .await
            .expect("drop a post-snapshot fixture column");
    }
}
