//! Making the first Organization Owner in one transaction.

use coral_db::UnixNanos;
use coral_test_support::{TestDatabase, trace};
use coral_workspace::{
    AuthorityRefusal, Denial, Error as Workspace, OrganizationLifecycleAction as Action,
    OrganizationModule, OrganizationRole,
};
use sea_query::{Alias, Expr, ExprTrait as _, Order, Query};

use crate::sign_in_credentials::{self, PasswordCheck, PasswordRefusal, SignInCheck};
use crate::{FirstOwnerError, UserDirectory, user_identifiers};

const NOW: UnixNanos = UnixNanos::new(1_800_000_000_000_000_000);
const PASSWORD_A: &str = "correct horse battery";
const PASSWORD_B: &str = "purple monkey dishwasher";

type UserRow = (
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    i64,
    i64,
);
type ProfileRow = (String, Option<String>, Option<String>, Option<i64>, i64);
type MembershipRow = (String, String, i64, i64);
type EventRow = (String, String, String, i64);

#[derive(Debug, PartialEq, Eq)]
struct WrittenState {
    users: Vec<UserRow>,
    profiles: Vec<ProfileRow>,
    memberships: Vec<MembershipRow>,
    credentials: Vec<(String, i64)>,
    events: Vec<EventRow>,
}

async fn written_state(fixture: &TestDatabase) -> WrittenState {
    let db = fixture.database();
    let sel = |table: &str, cols: &[&str], order: &str| {
        Query::select()
            .columns(cols.iter().copied().map(Alias::new))
            .from(Alias::new(table))
            .order_by(Alias::new(order), Order::Asc)
            .to_owned()
    };
    WrittenState {
        users: db
            .fetch_all(sel(
                "users",
                &[
                    "user_id",
                    "issuer",
                    "subject",
                    "display_name",
                    "created_at_unix_nanos",
                    "last_login_at_unix_nanos",
                ],
                "user_id",
            ))
            .await
            .unwrap(),
        profiles: db
            .fetch_all(sel(
                "user_profiles",
                &["user_id", "name", "email", "email_verified", "observed_at"],
                "user_id",
            ))
            .await
            .unwrap(),
        memberships: db
            .fetch_all(sel(
                "organization_authority_records",
                &["user_id", "role", "upstream_disabled", "removed"],
                "user_id",
            ))
            .await
            .unwrap(),
        credentials: db
            .fetch_all(sel(
                "sign_in_credentials",
                &["user_id", "set_at_unix_nanos"],
                "user_id",
            ))
            .await
            .unwrap(),
        events: db
            .fetch_all(sel(
                "organization_lifecycle_events",
                &[
                    "actor_user_id",
                    "target_user_id",
                    "action",
                    "occurred_at_unix_nanos",
                ],
                "target_user_id",
            ))
            .await
            .unwrap(),
    }
}

fn expected_owner_state(user_id: &str, name: &str, email: &str) -> WrittenState {
    WrittenState {
        users: vec![(
            user_id.into(),
            None,
            None,
            Some(name.into()),
            NOW.get(),
            NOW.get(),
        )],
        profiles: vec![(
            user_id.into(),
            Some(name.into()),
            Some(email.into()),
            None,
            0,
        )],
        memberships: vec![(user_id.into(), "owner".into(), 0, 0)],
        credentials: vec![(user_id.into(), NOW.get())],
        events: vec![(
            user_id.into(),
            user_id.into(),
            Action::Created.as_str().into(),
            NOW.get(),
        )],
    }
}

// Catches: `create_first_owner` omitting any of the User, Owner Membership,
// profile, Sign-in Credential, or lifecycle Event writes, setting an upstream
// identifier or verified email, or ignoring the caller's instant.
#[tokio::test]
async fn create_first_owner_writes_owner_profile_user_and_sign_in_credential() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let directory = UserDirectory::new(database.clone());
    let organization = OrganizationModule::new(database.clone());

    let created = directory
        .create_first_owner(
            "  Ada@Example.test ",
            "  Ada Lovelace  ",
            PASSWORD_A,
            NOW,
            trace('1'),
        )
        .await
        .unwrap();
    let ada = created.user_id().clone();
    assert_eq!(
        (created.role(), created.enabled(), created.version().get()),
        (OrganizationRole::Owner, true, 1)
    );
    assert!(organization.has_owner().await.unwrap());
    assert!(
        !user_identifiers::has_any(database.as_ref(), &ada)
            .await
            .unwrap()
    );
    assert_eq!(
        written_state(&fixture).await,
        expected_owner_state(ada.as_str(), "Ada Lovelace", "Ada@Example.test")
    );
    assert_eq!(
        sign_in_credentials::check_sign_in(&database, " ADA@example.test ", PASSWORD_A, NOW)
            .await
            .unwrap(),
        SignInCheck::Matched(ada.clone())
    );
    assert_eq!(
        sign_in_credentials::check(&database, &ada, PASSWORD_B)
            .await
            .unwrap(),
        PasswordCheck::DoesNotMatch
    );
}

// Catches: invalid inputs or an existing Owner not returning their exact
// denial variant, writing partial rows on refusal, leaking passwords or hashes
// into Debug/Display/logs/spans, or `FirstOwnerError` hiding wrapped facts.
#[tokio::test]
async fn refusals_write_nothing_and_secrets_never_leak() {
    use tracing_subscriber::layer::SubscriberExt as _;

    let export = coral_telemetry::testing::ExportCapture::default();
    let spans = coral_telemetry::testing::SpanCapture::exporting_to(&export);
    let _subscriber = tracing::subscriber::set_default(
        tracing_subscriber::registry()
            .with(export.log_layer())
            .with(spans.layer()),
    );

    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let directory = UserDirectory::new(database.clone());
    let empty = written_state(&fixture).await;
    let mut outputs = Vec::new();

    // Representative refusals before hashing prove rollback and non-leakage.
    let bad_input = directory
        .create_first_owner("not-an-email", "Ada", PASSWORD_A, NOW, trace('2'))
        .await
        .unwrap_err();
    assert!(matches!(
        bad_input,
        FirstOwnerError::Organization(Workspace::InvalidInput(_))
    ));
    let short_pw = directory
        .create_first_owner("ada@example.test", "Ada", "short7!", NOW, trace('2'))
        .await
        .unwrap_err();
    assert!(matches!(
        short_pw,
        FirstOwnerError::Password(PasswordRefusal::TooShort)
    ));
    outputs.extend([
        format!("{bad_input:?} {bad_input}"),
        format!("{short_pw:?} {short_pw}"),
    ]);
    assert_eq!(written_state(&fixture).await, empty);

    let owner = directory
        .create_first_owner("ada@example.test", "Ada", PASSWORD_A, NOW, trace('3'))
        .await
        .unwrap();
    let after_first = written_state(&fixture).await;

    for password in [PASSWORD_B, "short7!"] {
        let error = directory
            .create_first_owner("bea@example.test", "Bea", password, NOW, trace('4'))
            .await
            .unwrap_err();
        outputs.push(format!("{error:?} {error}"));
        assert!(matches!(
            error,
            FirstOwnerError::Organization(Workspace::OrganizationOwnerAlreadyExists)
        ));
        assert_eq!(written_state(&fixture).await, after_first);
    }

    outputs.push(export.text());
    let (hash,): (String,) = database
        .fetch_optional(
            Query::select()
                .column(Alias::new("password_hash"))
                .from(Alias::new("sign_in_credentials"))
                .and_where(Expr::col(Alias::new("user_id")).eq(owner.user_id().as_str()))
                .to_owned(),
        )
        .await
        .unwrap()
        .unwrap();
    let salt_and_output: Vec<_> = hash.rsplit('$').take(2).collect();
    for output in outputs {
        for secret in [PASSWORD_A, PASSWORD_B, "short7!", "argon2"] {
            assert!(!output.contains(secret), "{secret} leaked in: {output}");
        }
        assert!(salt_and_output.iter().all(|part| !output.contains(part)));
    }
}

// Catches: `FirstOwnerError` failing to expose wrapped database errors or
// Workspace authority refusals.
#[test]
fn first_owner_error_reports_database_and_workspace_refusal_facts() {
    let db = FirstOwnerError::Database(coral_db::Error::WriterBusy);
    assert!(db.database_error().is_some() && db.workspace_refusal().is_none());
    let _ = db.into_database_error().unwrap();
    let wrapped = FirstOwnerError::Organization(Workspace::Database(coral_db::Error::WriterBusy));
    assert!(wrapped.database_error().is_some());
    let _ = wrapped.into_database_error().unwrap();
    let refusal = FirstOwnerError::Organization(Workspace::PermissionDenied(
        Denial::OrganizationOwnerRequired,
    ));
    assert_eq!(
        refusal.workspace_refusal(),
        Some(AuthorityRefusal::PermissionDenied)
    );
    assert!(refusal.database_error().is_none());
    let _ = refusal.into_database_error().unwrap_err();
    for err in [
        FirstOwnerError::Password(PasswordRefusal::TooShort),
        FirstOwnerError::Hashing,
        FirstOwnerError::CorruptData("bad".into()),
    ] {
        assert!(err.database_error().is_none() && err.workspace_refusal().is_none());
        let _ = err.into_database_error().unwrap_err();
    }
}

// Catches: two `create_first_owner` calls at the same moment committing two
// Owners, or the refused call leaving any row behind on SQLite or Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn two_first_owner_calls_at_the_same_moment_make_one_owner_and_refuse_the_other() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let directory = UserDirectory::new(database.clone());

    let (first, second) = tokio::join!(
        directory.create_first_owner("ada@example.test", "Ada", PASSWORD_A, NOW, trace('a')),
        directory.create_first_owner("bea@example.test", "Bea", PASSWORD_B, NOW, trace('b')),
    );
    let (made, refused, winner, loser) = match (first, second) {
        (Ok(made), Err(refused)) => (
            made,
            refused,
            ("Ada", "ada@example.test", PASSWORD_A),
            ("bea@example.test", PASSWORD_B),
        ),
        (Err(refused), Ok(made)) => (
            made,
            refused,
            ("Bea", "bea@example.test", PASSWORD_B),
            ("ada@example.test", PASSWORD_A),
        ),
        other => panic!("one commits and the other is refused: {other:?}"),
    };
    assert!(matches!(
        refused,
        FirstOwnerError::Organization(Workspace::OrganizationOwnerAlreadyExists)
    ));
    assert_eq!(
        written_state(&fixture).await,
        expected_owner_state(made.user_id().as_str(), winner.0, winner.1)
    );
    assert_eq!(
        sign_in_credentials::check_sign_in(&database, winner.1, winner.2, NOW)
            .await
            .unwrap(),
        SignInCheck::Matched(made.user_id().clone())
    );
    assert_eq!(
        sign_in_credentials::check_sign_in(&database, loser.0, loser.1, NOW)
            .await
            .unwrap(),
        SignInCheck::Invalid
    );
}

async fn seed_directory_user(
    database: &std::sync::Arc<coral_db::Database>,
    display_name: &str,
    email: &str,
    disabled: bool,
) -> coral_workspace::UserId {
    let profile = coral_workspace::DirectoryUserProfile::parse(
        Some(display_name),
        Some("Ada"),
        Some("Lovelace"),
        Some(email),
    )
    .unwrap();
    let mut tx = database.begin().await.unwrap();
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    let user_id =
        UserDirectory::create_preprovisioned_user_in_transaction(&mut tx, Some(display_name), NOW)
            .await
            .unwrap();
    OrganizationModule::create_or_readd_directory_member_in_transaction(
        &mut tx,
        &user_id,
        !disabled,
        NOW,
        &trace('d'),
    )
    .await
    .unwrap();
    OrganizationModule::write_directory_profile_in_transaction(&mut tx, &user_id, &profile)
        .await
        .unwrap();
    UserDirectory::set_directory_identifier_in_transaction(
        &mut tx,
        &user_id,
        crate::DirectoryIdentifierKind::UserName,
        email,
        NOW,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    user_id
}

// Catches: `UserDirectory::create_first_owner` failing to promote an enabled
// Directory-managed Member with no password, overwriting their Directory
// profile or `users` row, failing to refuse a Member who already has a
// Sign-in Credential or is disabled, or leaving partial state on rollback.
#[tokio::test]
async fn create_first_owner_promotes_directory_member_and_refuses_credentialed_or_disabled() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let directory = UserDirectory::new(database.clone())
        .with_directory_provisioning(coral_workspace::DirectoryProvisioning::Configured);

    let ada = seed_directory_user(&database, "Ada Lovelace", "Ada@Corp.test", false).await;
    let _disabled = seed_directory_user(&database, "Disabled User", "off@corp.test", true).await;
    let with_pw = seed_directory_user(&database, "Has Password", "pw@corp.test", false).await;
    let existing_hash = sign_in_credentials::NewPassword::parse(PASSWORD_B)
        .unwrap()
        .hash()
        .await
        .unwrap();
    let mut tx = database.begin().await.unwrap();
    sign_in_credentials::set_in_transaction(&mut tx, &with_pw, &existing_hash, NOW)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let before_refusals = written_state(&fixture).await;
    let ada_user_row_before = before_refusals
        .users
        .iter()
        .find(|row| row.0 == ada.as_str())
        .cloned()
        .expect("Ada users row");

    let disabled_err = directory
        .create_first_owner("off@corp.test", "", PASSWORD_A, NOW, trace('1'))
        .await
        .unwrap_err();
    assert!(matches!(
        disabled_err,
        FirstOwnerError::Organization(Workspace::MemberTargetNotEnabled)
    ));
    let pw_err = directory
        .create_first_owner("pw@corp.test", "", PASSWORD_A, NOW, trace('2'))
        .await
        .unwrap_err();
    assert!(matches!(
        pw_err,
        FirstOwnerError::Organization(Workspace::EmailHeld(ref h)) if h == &with_pw
    ));
    assert_eq!(written_state(&fixture).await, before_refusals);

    // Promote `ada` with blank name: keeps UserId, Directory display_name/profile, sets password.
    let claim_time = UnixNanos::new(NOW.get() + 5_000_000_000);
    let promoted = directory
        .create_first_owner("  ADA@corp.test ", "", PASSWORD_A, claim_time, trace('3'))
        .await
        .unwrap();
    assert_eq!(promoted.user_id(), &ada);
    assert_eq!(
        (
            promoted.role(),
            promoted.enabled(),
            promoted.version().get()
        ),
        (OrganizationRole::Owner, true, 2)
    );
    assert_eq!(
        sign_in_credentials::check_sign_in(&database, "ada@corp.test", PASSWORD_A, claim_time)
            .await
            .unwrap(),
        SignInCheck::Matched(ada.clone())
    );
    let organization = OrganizationModule::new(database.clone())
        .with_directory_provisioning(coral_workspace::DirectoryProvisioning::Configured);
    let actor = organization.resolve_user_authority(&ada).await.unwrap();
    let (_, profile) = organization
        .inspect_current_membership(&actor)
        .await
        .unwrap();
    assert_eq!(
        (
            profile.name.as_deref(),
            profile.given_name.as_deref(),
            profile.family_name.as_deref(),
            profile.email.as_deref(),
        ),
        (
            Some("Ada Lovelace"),
            Some("Ada"),
            Some("Lovelace"),
            Some("Ada@Corp.test"),
        )
    );
    let after = written_state(&fixture).await;
    assert_eq!(
        after.users.iter().find(|row| row.0 == ada.as_str()),
        Some(&ada_user_row_before),
        "promotion preserves Ada's preprovisioned users row"
    );
}

// Catches: `create_first_owner` returning `MemberTargetNotEnabled` instead of
// `EmailHeld` for a disabled Directory Member who already holds a Sign-in
// Credential, or promoting a Directory Member while the Enterprise Feature
// gate for Directory provisioning is disabled.
#[tokio::test]
async fn create_first_owner_checks_credentials_before_disabled_and_respects_feature_gate() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let ada = seed_directory_user(&database, "Ada Lovelace", "ada@corp.test", false).await;
    let disabled_with_pw =
        seed_directory_user(&database, "Disabled With Pw", "both@corp.test", true).await;
    let hash = sign_in_credentials::NewPassword::parse(PASSWORD_B)
        .unwrap()
        .hash()
        .await
        .unwrap();
    let mut tx = database.begin().await.unwrap();
    sign_in_credentials::set_in_transaction(&mut tx, &disabled_with_pw, &hash, NOW)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let baseline = written_state(&fixture).await;

    let active_directory = UserDirectory::new(database.clone())
        .with_directory_provisioning(coral_workspace::DirectoryProvisioning::Configured);
    let both_err = active_directory
        .create_first_owner("both@corp.test", "", PASSWORD_A, NOW, trace('4'))
        .await
        .unwrap_err();
    assert!(matches!(
        both_err,
        FirstOwnerError::Organization(Workspace::EmailHeld(ref h)) if h == &disabled_with_pw
    ));

    let paused_directory = UserDirectory::new(database.clone())
        .with_directory_provisioning_enabled(std::sync::Arc::new(|| false));
    let paused_err = paused_directory
        .create_first_owner("ada@corp.test", "Ada Lovelace", PASSWORD_A, NOW, trace('5'))
        .await
        .unwrap_err();
    assert!(matches!(
        paused_err,
        FirstOwnerError::Organization(Workspace::EmailHeld(ref h)) if h == &ada
    ));
    assert_eq!(written_state(&fixture).await, baseline);
}
