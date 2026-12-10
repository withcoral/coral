//! Host-side Organization Owner recovery: `coral recover-owner <email>`
//! (ADR 0045).
//!
//! Opens the configured database directly without starting a server or holding
//! the runtime state-root lock, verifies read-only that the schema matches this
//! build's exact migration plan, and issues one 7-day single-use Credential
//! Link for the matching enabled Organization Owner.

use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;

use coral_auth::credential_links::{self, OwnerRecoveryError};
use coral_db::{Clock, Database, SystemClock, UnixNanos};
use url::Url;
use zeroize::Zeroizing;

use super::env::AppEnvironment;
use super::error::AppError;
use super::runtime::Extensions;
use super::server::resolve_database_config_with;
use super::server_config::LoadedServerConfig;
use crate::auth::BuiltInAvailability;
use crate::state::{SchemaCheck, check_exact_database_schema};

/// Inputs for [`recover_owner`].
#[derive(Default)]
pub struct OwnerRecovery {
    /// A config directory the caller selects. Without one, `CORAL_CONFIG_DIR`
    /// or the platform default selects it, just as the server does.
    config_dir: Option<PathBuf>,
    /// What the launching binary adds to Coral.
    extensions: Extensions,
    /// The clock this command reads. Without one, the host's clock.
    clock: Option<Arc<dyn Clock>>,
    /// Enables `mode = "built-in"` in test configurations before #3608 opens
    /// it in every build.
    built_in_sign_in: BuiltInAvailability,
}

impl OwnerRecovery {
    /// Creates default recovery inputs using `CORAL_CONFIG_DIR` (or the
    /// platform default) and the host's clock.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Overrides the Coral config directory.
    #[must_use]
    pub fn with_config_dir(mut self, config_dir: impl Into<PathBuf>) -> Self {
        self.config_dir = Some(config_dir.into());
        self
    }

    /// Supplies what the launching binary adds to Coral.
    #[must_use]
    pub fn with_extensions(mut self, extensions: Extensions) -> Self {
        self.extensions = extensions;
        self
    }

    /// Supplies the clock this command reads. Without one, it reads the host's
    /// clock.
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = Some(clock);
        self
    }
}

/// The one-time Credential Link issued by [`recover_owner`].
///
/// [`fmt::Debug`] redacts the URL so the secret link value never reaches logs
/// or debug output.
pub struct RecoveredOwnerLink {
    url: Zeroizing<String>,
    expires_at: UnixNanos,
}

impl RecoveredOwnerLink {
    /// The one-line note printed beneath the Credential Link.
    pub const NOTICE: &str = "This link works once, for 7 days.";

    /// The full Credential Link URL, returned once to the operator.
    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Exclusive expiry instant (`now + 7 days`).
    #[must_use]
    pub const fn expires_at(&self) -> UnixNanos {
        self.expires_at
    }

    /// Formats the two-line operator output printed by `coral recover-owner`.
    #[must_use]
    pub fn format_output(&self) -> Zeroizing<String> {
        Zeroizing::new(format!("{}\n{}", self.url.as_str(), Self::NOTICE))
    }
}

impl fmt::Debug for RecoveredOwnerLink {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RecoveredOwnerLink")
            .field("url", &"<redacted>")
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

/// Why `coral recover-owner` did not issue a Credential Link.
///
/// Never holds a link value, verifier, password, or hash.
#[derive(Debug, thiserror::Error)]
pub enum RecoverOwnerError {
    /// `[auth]` is absent or `[auth.provider]` does not select `mode = "built-in"`.
    #[error("Built-in Sign-in is not configured for this deployment.")]
    NotBuiltInSignIn,
    /// The database is uninitialized, behind this build's migrations, ahead of
    /// this build's migrations, or does not match this build's schema.
    #[error("The database schema does not match this build of Coral.")]
    SchemaMismatch,
    /// No current Organization Owner holds the given email.
    #[error("No Organization Owner holds that email.")]
    NoOwner,
    /// More than one current member holds the given email.
    #[error("More than one current member holds that email.")]
    AmbiguousOwner,
    /// The matching Organization Owner is disabled.
    #[error("That Organization Owner is disabled.")]
    OwnerDisabled,
    /// Configuration loading, decoding, or database option resolution failed.
    #[error(transparent)]
    Config(AppError),
    /// The expiry falls outside the range the database can record.
    #[error("Host time is outside the range Credential Links can record.")]
    ClockOutOfRange,
    /// The host could not obtain secure randomness.
    #[error("Could not generate a Credential Link.")]
    Generation,
    /// Database access failed.
    #[error("database error: {0}")]
    Database(coral_db::Error),
    /// Corrupt organization data was found in the database.
    #[error("organization data error: {0}")]
    Organization(coral_workspace::Error),
}

/// Issues a 7-day single-use Credential Link for the one enabled Organization
/// Owner holding `email` in a Built-in Sign-in deployment.
///
/// Runs without starting a server, does not acquire the runtime state-root
/// lock, and runs no migration. Every refusal writes nothing.
///
/// # Errors
///
/// Refuses when the configured sign-in mode is not `built-in`, when the
/// database schema does not match this build's migration plan, when no current
/// Organization Owner holds `email`, when that Owner is disabled, or when
/// configuration or database access fails.
pub async fn recover_owner(
    email: &str,
    recovery: OwnerRecovery,
) -> Result<RecoveredOwnerLink, RecoverOwnerError> {
    recover_owner_with_env(email, recovery, &AppEnvironment::required_env_var).await
}

async fn recover_owner_with_env(
    email: &str,
    recovery: OwnerRecovery,
    read_env: &dyn Fn(&str, &str) -> Result<String, AppError>,
) -> Result<RecoveredOwnerLink, RecoverOwnerError> {
    let environment = AppEnvironment::discover();
    let layout = environment
        .app_state_layout(recovery.config_dir)
        .map_err(RecoverOwnerError::Config)?;
    let captured = LoadedServerConfig::load(&layout).map_err(RecoverOwnerError::Config)?;
    let Some(auth_public_url) = captured
        .built_in_auth_public_url(
            &recovery.extensions.sign_in_modes,
            recovery.built_in_sign_in,
        )
        .map_err(RecoverOwnerError::Config)?
    else {
        return Err(RecoverOwnerError::NotBuiltInSignIn);
    };
    let database_options = resolve_database_config_with(&layout, captured.raw(), read_env)
        .map_err(RecoverOwnerError::Config)?;
    match check_exact_database_schema(&database_options).await {
        Ok(SchemaCheck::CurrentBuild) => {}
        Ok(SchemaCheck::Mismatch) => return Err(RecoverOwnerError::SchemaMismatch),
        Err(AppError::Database(error)) => return Err(RecoverOwnerError::Database(error)),
        Err(error) => return Err(RecoverOwnerError::Config(error)),
    }
    let database = Database::connect(database_options)
        .await
        .map_err(RecoverOwnerError::Database)?;
    let clock = recovery.clock.unwrap_or_else(|| Arc::new(SystemClock));
    let now = clock.now();
    let issued = credential_links::recover_owner(&database, email, now).await;
    database.close().await;
    let issued = issued.map_err(map_recovery_error)?;
    let url = credential_link_url(&auth_public_url, &issued.value);
    Ok(RecoveredOwnerLink {
        url,
        expires_at: issued.expires_at,
    })
}

fn map_recovery_error(error: OwnerRecoveryError) -> RecoverOwnerError {
    match error.into_database_error() {
        Ok(db_error) | Err(OwnerRecoveryError::Database(db_error)) => {
            RecoverOwnerError::Database(db_error)
        }
        Err(OwnerRecoveryError::NoOwner) => RecoverOwnerError::NoOwner,
        Err(OwnerRecoveryError::AmbiguousOwner) => RecoverOwnerError::AmbiguousOwner,
        Err(OwnerRecoveryError::OwnerDisabled) => RecoverOwnerError::OwnerDisabled,
        Err(OwnerRecoveryError::ClockOutOfRange) => RecoverOwnerError::ClockOutOfRange,
        Err(OwnerRecoveryError::Generation) => RecoverOwnerError::Generation,
        Err(OwnerRecoveryError::Organization(org_error)) => {
            RecoverOwnerError::Organization(org_error)
        }
    }
}

/// Builds `<listeners.auth.public_url>/credential-link?value=<value>`.
fn credential_link_url(
    auth_public_url: &Url,
    value: &credential_links::CredentialLinkValue,
) -> Zeroizing<String> {
    let mut url = auth_public_url.clone();
    url.set_path("/credential-link");
    url.set_query(None);
    url.query_pairs_mut().append_pair("value", value.expose());
    Zeroizing::new(url.into())
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Arc;
    use std::time::Duration;

    use coral_auth::credential_links::{self, CREDENTIAL_LINK_LIFETIME, CredentialLinkError};
    use coral_auth::sign_in_credentials::{self, NewPassword, PasswordCheck};
    use coral_db::{Clock as _, Database, DatabaseOptions, DatabaseSystem, UnixNanos};
    use coral_test_support::{ManualClock, TestDatabase, change, provision_user};
    use coral_workspace::{
        AccessRemovalTarget, AuthenticatedUser, IfMatch, OrganizationModule, OrganizationRole,
        ProfileName, TraceId, VerifiedUserProfile, WorkspaceModule,
    };
    use sea_query::{Alias, Order, Query};
    use tempfile::TempDir;
    use url::Url;

    use super::{
        OwnerRecovery, RecoverOwnerError, RecoveredOwnerLink, recover_owner_with_env,
        resolve_database_config_with,
    };
    use crate::auth::BuiltInAvailability;
    use crate::auth::test_config::test_modes;
    use crate::bootstrap::{AppError, Extensions};
    use crate::state::{AppStateLayout, StateLock, initialize_state};

    const NOW: UnixNanos = UnixNanos::new(1_800_000_000_000_000_000);
    const AUTH_PUBLIC_URL: &str = "https://auth.example.test";
    const FIRST_PW: &str = "correct horse battery";
    const SECOND_PW: &str = "staple mountain river";
    const DB_ENV_NAME: &str = "CORAL_TEST_RECOVER_OWNER_DB_URL";

    fn built_in_config(auth_url: &str, db_section: &str) -> String {
        format!(
            "[listeners.auth]\npublic_url = '{auth_url}'\n\
             [listeners.mcp]\npublic_url = 'https://mcp.example.test'\n\
             [listeners.web]\npublic_url = 'https://reef.example.test'\n\
             [auth.session]\nsigning_key_file = 'session.key'\n\
             [auth.provider]\nmode = 'built-in'\n\
             {db_section}"
        )
    }

    fn db_section_for(options: &DatabaseOptions) -> (String, Option<String>) {
        match options {
            DatabaseOptions::Sqlite { path } => (
                format!(
                    "[database]\nbackend = 'sqlite'\npath = '{}'\n",
                    path.to_str().expect("UTF-8 sqlite path")
                ),
                None,
            ),
            DatabaseOptions::Postgres { url } => (
                format!("[database]\nbackend = 'postgres'\nurl_env = '{DB_ENV_NAME}'\n"),
                Some(url.clone()),
            ),
        }
    }

    fn env_reader(pg_url: Option<String>) -> impl Fn(&str, &str) -> Result<String, AppError> {
        move |setting, name| match (&pg_url, name) {
            (Some(url), DB_ENV_NAME) => Ok(url.clone()),
            _ => Err(AppError::MissingSecret {
                setting: setting.to_owned(),
                variable: name.to_owned(),
            }),
        }
    }

    fn test_recovery(config_dir: &Path, clock: Arc<ManualClock>) -> OwnerRecovery {
        OwnerRecovery {
            config_dir: Some(config_dir.to_path_buf()),
            clock: Some(clock),
            built_in_sign_in: BuiltInAvailability::Enabled,
            ..OwnerRecovery::default()
        }
    }

    async fn seed_email(db: &Arc<Database>, user: &coral_workspace::UserId, email: &str) {
        let mut tx = db.begin().await.unwrap();
        OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
            .await
            .unwrap();
        OrganizationModule::refresh_profile_in_transaction(
            &mut tx,
            user,
            VerifiedUserProfile::new(Some("Person"), Some(email), None, None),
            UnixNanos::new(10),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }

    async fn credential_link_rows(db: &Database) -> Vec<(String, String, UnixNanos)> {
        db.fetch_all(
            Query::select()
                .columns(["user_id", "verifier", "expires_at_unix_nanos"].map(Alias::new))
                .from(Alias::new("credential_links"))
                .order_by(Alias::new("user_id"), Order::Asc)
                .to_owned(),
        )
        .await
        .unwrap()
    }

    async fn ledger_rows(db: &Database) -> Vec<(i64, Vec<u8>)> {
        db.fetch_all(
            Query::select()
                .columns([Alias::new("version"), Alias::new("checksum")])
                .from(Alias::new("_sqlx_migrations"))
                .order_by(Alias::new("version"), Order::Asc)
                .to_owned(),
        )
        .await
        .unwrap()
    }

    fn extract_link_value(link: &RecoveredOwnerLink) -> String {
        let parsed = Url::parse(link.url()).expect("valid Credential Link URL");
        assert_eq!(parsed.origin().ascii_serialization(), AUTH_PUBLIC_URL);
        assert_eq!(parsed.path(), "/credential-link");
        let pairs: Vec<(String, String)> = parsed
            .query_pairs()
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        let [(key, value)] = pairs.as_slice() else {
            panic!("expected only `value` query param: {pairs:?}");
        };
        assert_eq!(key, "value");
        value.clone()
    }

    async fn remove_member(
        db: &Arc<Database>,
        actor: &AuthenticatedUser,
        target: &coral_workspace::UserId,
    ) {
        let workspaces = WorkspaceModule::new(Arc::clone(db));
        let ctx = change(actor.clone(), 99, '9');
        let mut tx = db.begin().await.unwrap();
        let prepared = workspaces
            .prepare_access_removal_in_transaction(
                &mut tx,
                &ctx,
                AccessRemovalTarget::OrganizationMember {
                    user: target,
                    if_match: &IfMatch::any(),
                    transfer_to: None,
                },
            )
            .await
            .unwrap();
        workspaces
            .apply_access_removal_in_transaction(&mut tx, &ctx, prepared)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }

    async fn prepare_locked_state(
        system: DatabaseSystem,
        config_dir: &Path,
    ) -> (
        Arc<Database>,
        Option<String>,
        Option<TestDatabase>,
        Box<dyn std::any::Any>,
    ) {
        match system {
            DatabaseSystem::Sqlite => {
                let raw = built_in_config(&format!("{AUTH_PUBLIC_URL}/"), "");
                coral_test_support::write_server_config(config_dir, &raw);
                let layout = AppStateLayout::discover(Some(config_dir.to_path_buf())).unwrap();
                let (initialized, ()) = initialize_state(
                    layout.clone(),
                    &raw,
                    |layout, raw| resolve_database_config_with(layout, raw, &env_reader(None)),
                    || Ok(((), coral_search::VectorStorage::Off)),
                    &|_| {},
                )
                .await
                .expect("initialize sqlite state");
                assert!(matches!(
                    initialize_state(
                        layout,
                        &raw,
                        |layout, raw| resolve_database_config_with(layout, raw, &env_reader(None)),
                        || Ok(((), coral_search::VectorStorage::Off)),
                        &|_| {},
                    )
                    .await,
                    Err(AppError::StateLocked { .. })
                ));
                let (db, lock) = initialized.into_parts();
                (db, None, None, Box::new(lock))
            }
            DatabaseSystem::Postgres => {
                let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
                let (db_section, pg_url) = db_section_for(fixture.options());
                coral_test_support::write_server_config(
                    config_dir,
                    &built_in_config(&format!("{AUTH_PUBLIC_URL}/"), &db_section),
                );
                let layout = AppStateLayout::discover(Some(config_dir.to_path_buf())).unwrap();
                let lock = StateLock::acquire(&layout).unwrap();
                let db = fixture.database();
                (db, pg_url, Some(fixture), Box::new(lock))
            }
        }
    }

    #[tokio::test]
    async fn happy_path_issues_formatted_consumable_link_replaces_older_and_runs_beside_locked_state()
     {
        use tracing_subscriber::layer::SubscriberExt as _;

        let export = coral_telemetry::testing::ExportCapture::default();
        let spans = coral_telemetry::testing::SpanCapture::exporting_to(&export);
        let _subscriber = tracing::subscriber::set_default(
            tracing_subscriber::registry()
                .with(export.log_layer())
                .with(spans.layer()),
        );

        let system = coral_test_support::selected_database().expect("selected database");
        let config_dir = TempDir::new().unwrap();
        let clock = Arc::new(ManualClock::starting_at(NOW));
        let (db, pg_url, _pg_fixture, held_server_or_lock) =
            prepare_locked_state(system, config_dir.path()).await;

        let owner = provision_user(Arc::clone(&db), "user:owner", OrganizationRole::Owner).await;
        seed_email(&db, owner.user_id(), "Owner@Example.Test").await;
        let read_env = env_reader(pg_url);

        // 1. Issue a recovery link while a server / state lock is active (whitespace + mixed case email).
        let first = recover_owner_with_env(
            "  owner@EXAMPLE.test  ",
            test_recovery(config_dir.path(), Arc::clone(&clock)),
            &read_env,
        )
        .await
        .expect("issue first recovery link beside active state lock");
        let first_value = extract_link_value(&first);
        assert!(first_value.starts_with("coral_cl_"));
        assert_eq!(
            first.expires_at(),
            NOW.checked_add(CREDENTIAL_LINK_LIFETIME).unwrap()
        );
        let output = first.format_output();
        let lines: Vec<&str> = output.lines().collect();
        assert_eq!(
            lines,
            vec![first.url(), "This link works once, for 7 days."]
        );
        let debug = format!("{first:?}");
        assert!(debug.contains("<redacted>"), "{debug}");
        assert!(!debug.contains(&first_value), "{debug}");
        assert!(!debug.contains("coral_cl_"), "{debug}");

        // 2. Release the server / state lock and issue a replacement with no server running.
        drop(held_server_or_lock);
        if system == DatabaseSystem::Sqlite {
            db.close().await;
        }
        clock.advance(Duration::from_secs(60));
        let second = recover_owner_with_env(
            "owner@example.test",
            test_recovery(config_dir.path(), Arc::clone(&clock)),
            &read_env,
        )
        .await
        .expect("issue replacement recovery link with no server running");
        let second_value = extract_link_value(&second);
        assert_ne!(first_value, second_value);

        let verify_db = match system {
            DatabaseSystem::Sqlite => Arc::new(
                Database::connect(DatabaseOptions::Sqlite {
                    path: config_dir.path().join("coral.db"),
                })
                .await
                .unwrap(),
            ),
            DatabaseSystem::Postgres => db,
        };
        assert_eq!(credential_link_rows(&verify_db).await.len(), 1);

        // The replaced link is refused; the current link consumes cleanly and sets the password.
        assert!(matches!(
            credential_links::consume(
                &verify_db,
                &first_value,
                &ProfileName::parse("Owner").unwrap(),
                &NewPassword::parse(FIRST_PW).unwrap(),
                clock.now(),
            )
            .await,
            Err(CredentialLinkError::InvalidLink)
        ));
        let consumed_user = credential_links::consume(
            &verify_db,
            &second_value,
            &ProfileName::parse("Recovered Owner").unwrap(),
            &NewPassword::parse(SECOND_PW).unwrap(),
            clock.now(),
        )
        .await
        .expect("consume recovery link");
        assert_eq!(consumed_user, *owner.user_id());
        assert_eq!(
            sign_in_credentials::check(&verify_db, owner.user_id(), SECOND_PW)
                .await
                .unwrap(),
            PasswordCheck::Matches
        );

        let telemetry = export.text();
        for secret in [first_value.as_str(), second_value.as_str(), "coral_cl_"] {
            assert!(
                !telemetry.contains(secret),
                "{secret} leaked into telemetry: {telemetry}"
            );
        }
        verify_db.close().await;
    }

    async fn seed_refusal_people(db: &Arc<Database>) {
        let owner = provision_user(Arc::clone(db), "user:owner", OrganizationRole::Owner).await;
        let disabled_owner = provision_user(
            Arc::clone(db),
            "user:disabled-owner",
            OrganizationRole::Owner,
        )
        .await;
        let suspended_owner = provision_user(
            Arc::clone(db),
            "user:suspended-owner",
            OrganizationRole::Owner,
        )
        .await;
        let removed_owner = provision_user(
            Arc::clone(db),
            "user:removed-owner",
            OrganizationRole::Owner,
        )
        .await;
        let member = provision_user(Arc::clone(db), "user:member", OrganizationRole::Member).await;
        let shared_owner =
            provision_user(Arc::clone(db), "user:shared-owner", OrganizationRole::Owner).await;
        let shared_member = provision_user(
            Arc::clone(db),
            "user:shared-member",
            OrganizationRole::Member,
        )
        .await;

        for (user, email) in [
            (owner.user_id(), "owner@example.test"),
            (disabled_owner.user_id(), "disabled@example.test"),
            (suspended_owner.user_id(), "suspended@example.test"),
            (removed_owner.user_id(), "removed@example.test"),
            (member.user_id(), "member@example.test"),
            (shared_owner.user_id(), "ambiguous@example.test"),
            (shared_member.user_id(), "ambiguous@example.test"),
        ] {
            seed_email(db, user, email).await;
        }
        OrganizationModule::new(Arc::clone(db))
            .set_enabled(
                &change(owner.clone(), 2, '2'),
                disabled_owner.user_id(),
                &IfMatch::any(),
                false,
            )
            .await
            .unwrap();
        let mut tx = db.begin().await.unwrap();
        OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
            .await
            .unwrap();
        OrganizationModule::set_upstream_disabled_in_transaction(
            &mut tx,
            suspended_owner.user_id(),
            true,
            UnixNanos::new(11),
            &TraceId::parse(&"b".repeat(32)).unwrap(),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        remove_member(db, &owner, removed_owner.user_id()).await;
    }

    #[tokio::test]
    async fn mode_refusals_return_one_sentence_and_write_nothing() {
        let clock = Arc::new(ManualClock::starting_at(NOW));
        let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let db = fixture.database();
        let (db_section, pg_url) = db_section_for(fixture.options());
        let read_env = env_reader(pg_url);
        let owner = provision_user(Arc::clone(&db), "user:owner", OrganizationRole::Owner).await;
        seed_email(&db, owner.user_id(), "owner@example.test").await;

        let links_before = credential_link_rows(&db).await;
        let ledger_before = ledger_rows(&db).await;

        for (case, config, use_test_modes) in [
            ("local mode (no config file)", None, false),
            ("local mode (empty config)", Some(db_section.clone()), false),
            (
                "oidc mode",
                Some(format!(
                    "[listeners.auth]\npublic_url = '{AUTH_PUBLIC_URL}'\n\
                     [auth.session]\n\
                     [auth.provider]\nissuer = 'https://idp.example.test'\n\
                     client_id = 'cid'\nclient_secret = 'csec'\n{db_section}"
                )),
                false,
            ),
            (
                "registered sign-in mode",
                Some(format!(
                    "[listeners.auth]\npublic_url = '{AUTH_PUBLIC_URL}'\n\
                     [auth.session]\n\
                     [auth.provider]\nmode = 'test'\n\
                     sign_in_url = 'https://idp.example.test/start'\n{db_section}"
                )),
                true,
            ),
        ] {
            let dir = TempDir::new().unwrap();
            if let Some(raw) = config {
                coral_test_support::write_server_config(dir.path(), &raw);
            }
            let mut recovery = test_recovery(dir.path(), Arc::clone(&clock));
            if use_test_modes {
                recovery = recovery.with_extensions(Extensions {
                    sign_in_modes: test_modes(),
                    ..Extensions::default()
                });
            }
            let err = recover_owner_with_env("owner@example.test", recovery, &read_env)
                .await
                .expect_err(case);
            assert!(
                matches!(err, RecoverOwnerError::NotBuiltInSignIn),
                "{case}: {err:?}"
            );
            assert_eq!(
                err.to_string(),
                "Built-in Sign-in is not configured for this deployment.",
                "{case}"
            );
        }

        // Disabled built-in mode (default before #3608) and unknown/misspelled modes
        // surface auth configuration refusals rather than NotBuiltInSignIn.
        for (case, config, enabled_build) in [
            (
                "disabled built-in build",
                built_in_config(AUTH_PUBLIC_URL, &db_section),
                false,
            ),
            (
                "misspelled mode",
                built_in_config(AUTH_PUBLIC_URL, &db_section)
                    .replace("mode = 'built-in'", "mode = 'builtin'"),
                true,
            ),
        ] {
            let dir = TempDir::new().unwrap();
            coral_test_support::write_server_config(dir.path(), &config);
            let recovery = if enabled_build {
                test_recovery(dir.path(), Arc::clone(&clock))
            } else {
                OwnerRecovery::new()
                    .with_config_dir(dir.path())
                    .with_clock(Arc::clone(&clock) as Arc<dyn coral_db::Clock>)
            };
            let err = recover_owner_with_env("owner@example.test", recovery, &read_env)
                .await
                .expect_err(case);
            assert!(
                matches!(err, RecoverOwnerError::Config(AppError::Auth(_))),
                "{case}: {err:?}"
            );
        }
        assert_eq!(credential_link_rows(&db).await, links_before);
        assert_eq!(ledger_rows(&db).await, ledger_before);
    }

    #[tokio::test]
    async fn owner_refusals_return_one_sentence_and_write_nothing() {
        let clock = Arc::new(ManualClock::starting_at(NOW));
        let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let db = fixture.database();
        let (db_section, pg_url) = db_section_for(fixture.options());
        let read_env = env_reader(pg_url);
        seed_refusal_people(&db).await;

        let built_in_dir = TempDir::new().unwrap();
        coral_test_support::write_server_config(
            built_in_dir.path(),
            &built_in_config(AUTH_PUBLIC_URL, &db_section),
        );
        let links_before = credential_link_rows(&db).await;
        let ledger_before = ledger_rows(&db).await;

        for (case, email) in [
            ("unknown email", "nobody@example.test"),
            ("removed owner", "removed@example.test"),
            ("enabled member", "member@example.test"),
        ] {
            let err = recover_owner_with_env(
                email,
                test_recovery(built_in_dir.path(), Arc::clone(&clock)),
                &read_env,
            )
            .await
            .expect_err(case);
            assert!(matches!(err, RecoverOwnerError::NoOwner), "{case}: {err:?}");
            assert_eq!(
                err.to_string(),
                "No Organization Owner holds that email.",
                "{case}"
            );
        }

        for (case, email) in [
            ("manually disabled owner", "disabled@example.test"),
            ("upstream disabled owner", "suspended@example.test"),
        ] {
            let err = recover_owner_with_env(
                email,
                test_recovery(built_in_dir.path(), Arc::clone(&clock)),
                &read_env,
            )
            .await
            .expect_err(case);
            assert!(
                matches!(err, RecoverOwnerError::OwnerDisabled),
                "{case}: {err:?}"
            );
            assert_eq!(
                err.to_string(),
                "That Organization Owner is disabled.",
                "{case}"
            );
        }

        let ambiguous_err = recover_owner_with_env(
            "ambiguous@example.test",
            test_recovery(built_in_dir.path(), Arc::clone(&clock)),
            &read_env,
        )
        .await
        .expect_err("owner + member sharing email");
        assert!(
            matches!(ambiguous_err, RecoverOwnerError::AmbiguousOwner),
            "{ambiguous_err:?}"
        );
        assert_eq!(
            ambiguous_err.to_string(),
            "More than one current member holds that email."
        );

        assert_eq!(credential_link_rows(&db).await, links_before);
        assert_eq!(ledger_rows(&db).await, ledger_before);
    }

    async fn assert_schema_mismatch_leaves_ledger_unchanged(
        case: &str,
        fixture: &TestDatabase,
        clock: &Arc<ManualClock>,
    ) {
        let before = ledger_rows(&fixture.database()).await;
        let (section, url) = db_section_for(fixture.options());
        let dir = TempDir::new().unwrap();
        coral_test_support::write_server_config(
            dir.path(),
            &built_in_config(AUTH_PUBLIC_URL, &section),
        );
        let err = recover_owner_with_env(
            "owner@example.test",
            test_recovery(dir.path(), Arc::clone(clock)),
            &env_reader(url),
        )
        .await
        .expect_err(case);
        assert!(
            matches!(err, RecoverOwnerError::SchemaMismatch),
            "{case}: {err:?}"
        );
        assert_eq!(
            err.to_string(),
            "The database schema does not match this build of Coral.",
            "{case}"
        );
        assert_eq!(ledger_rows(&fixture.database()).await, before, "{case}");
    }

    #[tokio::test]
    async fn schema_mismatch_refusals_return_one_sentence_and_write_nothing() {
        use sqlx::SqlSafeStr as _;

        let system = coral_test_support::selected_database().expect("selected database");
        let clock = Arc::new(ManualClock::starting_at(NOW));

        match system {
            DatabaseSystem::Sqlite => {
                let dir = TempDir::new().unwrap();
                let missing_db = dir.path().join("coral.db");
                coral_test_support::write_server_config(
                    dir.path(),
                    &built_in_config(AUTH_PUBLIC_URL, ""),
                );
                let err = recover_owner_with_env(
                    "owner@example.test",
                    test_recovery(dir.path(), Arc::clone(&clock)),
                    &env_reader(None),
                )
                .await
                .expect_err("uninitialized sqlite");
                assert!(matches!(err, RecoverOwnerError::SchemaMismatch), "{err:?}");
                assert_eq!(
                    err.to_string(),
                    "The database schema does not match this build of Coral."
                );
                assert!(!missing_db.exists(), "must not create sqlite file");
            }
            DatabaseSystem::Postgres => {
                let empty = coral_test_support::empty_postgres_schema(
                    coral_test_support::SearchPath::WithPublic,
                )
                .await
                .unwrap();
                let (section, url) = db_section_for(&empty);
                let dir = TempDir::new().unwrap();
                coral_test_support::write_server_config(
                    dir.path(),
                    &built_in_config(AUTH_PUBLIC_URL, &section),
                );
                let err = recover_owner_with_env(
                    "owner@example.test",
                    test_recovery(dir.path(), Arc::clone(&clock)),
                    &env_reader(url),
                )
                .await
                .expect_err("uninitialized postgres");
                assert!(matches!(err, RecoverOwnerError::SchemaMismatch), "{err:?}");
                assert_eq!(
                    err.to_string(),
                    "The database schema does not match this build of Coral."
                );
                let inspect = coral_db::ReadOnlyDatabase::connect_read_only(empty)
                    .await
                    .unwrap();
                let (table_count,): (i64,) = inspect
                    .fetch_optional(
                        Query::select()
                            .expr(sea_query::Expr::cust("COUNT(*)"))
                            .from((Alias::new("information_schema"), Alias::new("tables")))
                            .and_where(sea_query::Expr::cust("table_schema = current_schema()"))
                            .to_owned(),
                    )
                    .await
                    .unwrap()
                    .unwrap();
                inspect.close().await;
                assert_eq!(
                    table_count, 0,
                    "uninitialized postgres schema must stay empty"
                );
            }
        }

        // Behind by 1 migration.
        let behind = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        behind
            .execute_fixture_sql(
                "DELETE FROM _sqlx_migrations \
                 WHERE version = (SELECT MAX(version) FROM _sqlx_migrations)",
            )
            .await
            .unwrap();
        assert_schema_mismatch_leaves_ledger_unchanged("behind schema", &behind, &clock).await;

        // Ahead by 1 migration.
        let newer = coral_test_support::migration_plan_with([sqlx::migrate::Migration::new(
            9001,
            "from a newer Coral".into(),
            sqlx::migrate::MigrationType::Simple,
            "CREATE TABLE newer_coral_recover_fixture (id TEXT PRIMARY KEY)".into_sql_str(),
            false,
        )]);
        let ahead = TestDatabase::new(&newer).await.unwrap();
        assert_schema_mismatch_leaves_ledger_unchanged("ahead schema", &ahead, &clock).await;
    }
}
