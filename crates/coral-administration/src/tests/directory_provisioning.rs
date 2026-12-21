use super::*;
use crate::{
    DirectoryIdentifierKind, DirectoryProvisioningError, DirectoryProvisioningWorkflow,
    DirectoryRequestContext, DirectoryUserFilter, DirectoryUserInput, MAX_DIRECTORY_LIST_COUNT,
};
use coral_auth::sign_in_credentials::{self, NewPassword, PasswordCheck};
use coral_auth::{
    LoginProvisioning, UserDirectory, UserIdentifier, UserIdentifierKind, VerifiedLogin,
};
use coral_db::UnixNanos;
use coral_test_support::trace;
use coral_workspace::{
    AuthenticatedUser, DirectoryProvisioning, DirectoryUserProfile, EmailAdmission,
    OrganizationLifecycleAction, OrganizationModule, OrganizationRole, TraceId,
    VerifiedUserProfile, WorkspaceModule,
};
use sea_query::{Alias, Expr, ExprTrait as _, Query};

const ISSUER: &str = "https://idp.example.test";
const CHANNEL: &str = "directory";
const PASSWORD: &str = "correct horse battery";

fn req<'a>(method: Option<&'a str>, at: i64, trace_id: &'a TraceId) -> DirectoryRequestContext<'a> {
    DirectoryRequestContext {
        channel: CHANNEL,
        request_method: method,
        occurred_at: UnixNanos::new(at),
        trace_id,
    }
}

type ProfileSnapshotRow = (
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);

#[derive(Debug, PartialEq, Eq)]
struct DbSnapshot {
    users: Vec<(String, Option<String>, Option<String>)>,
    identifiers: Vec<(String, String, Option<String>, String)>,
    profiles: Vec<ProfileSnapshotRow>,
    memberships: Vec<(String, String, i64, i64, i64)>,
    events: usize,
}

async fn db_snapshot(db: &coral_db::Database) -> DbSnapshot {
    let mut tx = db.begin_read_snapshot().await.unwrap();
    let users = tx
        .fetch_all(
            Query::select()
                .columns(["user_id", "issuer", "subject"].map(Alias::new))
                .from(Alias::new("users"))
                .order_by(Alias::new("user_id"), sea_query::Order::Asc)
                .to_owned(),
        )
        .await
        .unwrap();
    let identifiers = tx
        .fetch_all(
            Query::select()
                .columns(["kind", "value", "lowercase_value", "user_id"].map(Alias::new))
                .from(Alias::new("user_identifiers"))
                .order_by(Alias::new("kind"), sea_query::Order::Asc)
                .order_by(Alias::new("value"), sea_query::Order::Asc)
                .to_owned(),
        )
        .await
        .unwrap();
    let profiles = tx
        .fetch_all(
            Query::select()
                .columns(["user_id", "name", "given_name", "family_name", "email"].map(Alias::new))
                .from(Alias::new("user_profiles"))
                .order_by(Alias::new("user_id"), sea_query::Order::Asc)
                .to_owned(),
        )
        .await
        .unwrap();
    let memberships = tx
        .fetch_all(
            Query::select()
                .columns(
                    [
                        "user_id",
                        "role",
                        "upstream_disabled",
                        "removed",
                        "revision",
                    ]
                    .map(Alias::new),
                )
                .from(Alias::new("organization_authority_records"))
                .order_by(Alias::new("user_id"), sea_query::Order::Asc)
                .to_owned(),
        )
        .await
        .unwrap();
    let (events,): (i64,) = tx
        .fetch_optional(
            Query::select()
                .expr(Expr::col(Alias::new("id")).count())
                .from(Alias::new("organization_lifecycle_events"))
                .to_owned(),
        )
        .await
        .unwrap()
        .unwrap();
    tx.commit().await.unwrap();
    DbSnapshot {
        users,
        identifiers,
        profiles,
        memberships,
        events: usize::try_from(events).unwrap(),
    }
}

struct DirectoryFixture {
    base: TestBase,
    directory: UserDirectory,
    organization: OrganizationModule,
    workspaces: WorkspaceModule,
    owner: AuthenticatedUser,
}

impl DirectoryFixture {
    async fn new() -> Self {
        let base = TestBase::new().await;
        let database = base.database.clone();
        let organization = base
            .organization()
            .with_directory_provisioning(DirectoryProvisioning::Configured);
        let workspaces = base.workspaces.clone();
        let directory = UserDirectory::new(database).with_bootstrap_owner(UserIdentifier::new(
            UserIdentifierKind::Subject,
            "owner-sub",
        ));
        let owner_id = match directory
            .provision_login(
                VerifiedLogin::oidc(ISSUER, "owner-sub", Some("Owner"), UnixNanos::new(1))
                    .with_profile(VerifiedUserProfile::new(
                        Some("Owner"),
                        Some("owner@example.test"),
                        Some(true),
                        None,
                    )),
            )
            .await
            .unwrap()
        {
            LoginProvisioning::Provisioned(id) => id,
            other => panic!("expected owner provisioned, got {other:?}"),
        };
        let owner = organization
            .resolve_user_authority(&owner_id)
            .await
            .unwrap();
        let _workspace = base.create_workspace(&owner, "Engineering").await;
        Self {
            base,
            directory,
            organization,
            workspaces,
            owner,
        }
    }

    fn workflow(&self) -> DirectoryProvisioningWorkflow {
        DirectoryProvisioningWorkflow::new(self.base.database.clone())
    }

    async fn provision_oidc(&self, sub: &str, email: &str, at: i64) -> AuthenticatedUser {
        let user_id = match self
            .directory
            .provision_login(
                VerifiedLogin::oidc(ISSUER, sub, Some(sub), UnixNanos::new(at)).with_profile(
                    VerifiedUserProfile::new(Some(sub), Some(email), Some(true), None),
                ),
            )
            .await
            .unwrap()
        {
            LoginProvisioning::Provisioned(id) => id,
            other => panic!("expected provisioned user, got {other:?}"),
        };
        self.organization
            .resolve_user_authority(&user_id)
            .await
            .unwrap()
    }

    async fn provision_builtin(&self, email: &str, at: i64) -> UserId {
        let created = self
            .directory
            .create_from_email(
                &change(&self.owner),
                &RequestId::generate(),
                email,
                EmailAdmission::On,
            )
            .await
            .unwrap();
        let user_id = created.membership.user_id().clone();
        let hash = NewPassword::parse(PASSWORD).unwrap().hash().await.unwrap();
        let mut tx = self.base.database.begin().await.unwrap();
        sign_in_credentials::set_in_transaction(&mut tx, &user_id, &hash, UnixNanos::new(at))
            .await
            .unwrap();
        tx.commit().await.unwrap();
        user_id
    }
}

// Catches: fresh create writing wrong role/state/timestamps/lifecycle events,
// failing validation without zero writes, or adopting existing Built-in or
// OIDC Users.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "covers fresh active/suspended create, lifecycle event fields, non-adoption of existing Users, and invalid input table"
)]
async fn create_user_provisions_member_validates_inputs_and_never_adopts_existing_users() {
    let f = DirectoryFixture::new().await;
    let workflow = f.workflow();
    let t = trace('1');

    // Neither an existing OIDC User (matching incoming user_name) nor an
    // existing Built-in Sign-in Member (matching incoming user_name or email)
    // may be adopted; a primary email collision with an existing Member fails
    // with Conflict and zero writes.
    let existing_oidc = f
        .provision_oidc("builtin.no.adopt@example.test", "existing@example.test", 10)
        .await;
    let existing_builtin = f
        .provision_builtin("builtin.no.adopt@example.test", 11)
        .await;

    let before_collision = db_snapshot(&f.base.database).await;
    assert!(matches!(
        workflow
            .create_user(
                DirectoryUserInput {
                    user_name: "builtin.no.adopt@example.test",
                    external_id: Some("ext-ada"),
                    display_name: None,
                    given_name: Some("Ada"),
                    family_name: Some("Lovelace"),
                    email: Some("builtin.no.adopt@example.test"),
                    active: true,
                },
                req(Some("POST"), 99, &t),
            )
            .await,
        Err(DirectoryProvisioningError::Conflict(
            "primary email is already held by another current Member"
        ))
    ));
    assert_eq!(db_snapshot(&f.base.database).await, before_collision);

    let active_created = workflow
        .create_user(
            DirectoryUserInput {
                user_name: "builtin.no.adopt@example.test",
                external_id: Some("ext-ada"),
                display_name: None,
                given_name: Some("Ada"),
                family_name: Some("Lovelace"),
                email: Some("ada@example.test"),
                active: true,
            },
            req(Some("POST"), 100, &t),
        )
        .await
        .unwrap();
    assert_ne!(&active_created.user_id, existing_oidc.user_id());
    assert_ne!(&active_created.user_id, &existing_builtin);
    assert_eq!(active_created.user_name, "builtin.no.adopt@example.test");
    assert_eq!(active_created.external_id.as_deref(), Some("ext-ada"));
    assert_eq!(active_created.display_name.as_deref(), Some("Ada Lovelace"));
    assert_eq!(active_created.given_name.as_deref(), Some("Ada"));
    assert_eq!(active_created.family_name.as_deref(), Some("Lovelace"));
    assert_eq!(active_created.email.as_deref(), Some("ada@example.test"));
    assert!(active_created.active);
    assert_eq!(active_created.created_at, UnixNanos::new(100));
    assert_eq!(active_created.updated_at, UnixNanos::new(100));

    // Role is Member, zero Workspace Memberships, no Sign-in Credential.
    let authority = f
        .organization
        .resolve_user_authority(&active_created.user_id)
        .await
        .unwrap();
    assert_eq!(
        authority.organization_role(),
        Some(OrganizationRole::Member)
    );
    assert_eq!(f.workspaces.list(&authority).await.unwrap(), Vec::new());
    assert_eq!(
        sign_in_credentials::check(&f.base.database, &active_created.user_id, PASSWORD)
            .await
            .unwrap(),
        PasswordCheck::NoCredential
    );

    // Suspended creation (`active = false`) is readable via `get_user` and has
    // disabled authority.
    let suspended_created = workflow
        .create_user(
            DirectoryUserInput {
                user_name: "suspended@example.test",
                external_id: None,
                display_name: Some("Suspended User"),
                given_name: None,
                family_name: None,
                email: Some("suspended@example.test"),
                active: false,
            },
            req(Some("POST"), 110, &t),
        )
        .await
        .unwrap();
    assert!(!suspended_created.active);
    assert_eq!(
        workflow.get_user(&suspended_created.user_id).await.unwrap(),
        suspended_created
    );
    assert!(matches!(
        f.organization
            .resolve_user_authority(&suspended_created.user_id)
            .await,
        Err(coral_workspace::Error::PermissionDenied(
            coral_workspace::Denial::OrganizationMembershipRequired
        ))
    ));

    // Directory lifecycle event records channel, method, and sorted changed fields.
    let events = f
        .organization
        .list_lifecycle_events(&f.owner)
        .await
        .unwrap();
    let dir_event = events
        .iter()
        .find(|event| {
            event.target_user_id == active_created.user_id
                && matches!(
                    event.action,
                    OrganizationLifecycleAction::DirectoryUserChanged(_)
                )
        })
        .expect("DirectoryUserChanged event recorded on create");
    assert_eq!(dir_event.actor_user_id.as_str(), "coral:lifecycle");
    assert_eq!(dir_event.action.channel(), Some(CHANNEL));
    assert_eq!(dir_event.action.request_method(), Some("POST"));
    assert_eq!(
        dir_event.action.changed_field_paths(),
        vec![
            "active",
            "display_name",
            "email",
            "external_id",
            "family_name",
            "given_name",
            "user_name",
        ]
    );

    // Invalid inputs return `InvalidInput` with zero writes.
    let before = db_snapshot(&f.base.database).await;
    let invalid_cases = [
        (
            "empty user_name",
            DirectoryUserInput {
                user_name: "   ",
                external_id: None,
                display_name: None,
                given_name: None,
                family_name: None,
                email: Some("valid@example.test"),
                active: true,
            },
            req(Some("POST"), 120, &t),
        ),
        (
            "control-char user_name",
            DirectoryUserInput {
                user_name: "bad\nname",
                external_id: None,
                display_name: None,
                given_name: None,
                family_name: None,
                email: Some("valid@example.test"),
                active: true,
            },
            req(Some("POST"), 120, &t),
        ),
        (
            "empty external_id",
            DirectoryUserInput {
                user_name: "ok@example.test",
                external_id: Some(" "),
                display_name: None,
                given_name: None,
                family_name: None,
                email: Some("valid@example.test"),
                active: true,
            },
            req(Some("POST"), 120, &t),
        ),
        (
            "missing email",
            DirectoryUserInput {
                user_name: "noemail@example.test",
                external_id: None,
                display_name: None,
                given_name: None,
                family_name: None,
                email: None,
                active: true,
            },
            req(Some("POST"), 120, &t),
        ),
        (
            "malformed email",
            DirectoryUserInput {
                user_name: "bademail@example.test",
                external_id: None,
                display_name: None,
                given_name: None,
                family_name: None,
                email: Some("not-an-email"),
                active: true,
            },
            req(Some("POST"), 120, &t),
        ),
        (
            "control-char display_name",
            DirectoryUserInput {
                user_name: "badname@example.test",
                external_id: None,
                display_name: Some("Bad\x07Name"),
                given_name: None,
                family_name: None,
                email: Some("valid@example.test"),
                active: true,
            },
            req(Some("POST"), 120, &t),
        ),
        (
            "lowercase request method",
            DirectoryUserInput {
                user_name: "badmethod@example.test",
                external_id: None,
                display_name: None,
                given_name: None,
                family_name: None,
                email: Some("valid@example.test"),
                active: true,
            },
            req(Some("post"), 120, &t),
        ),
    ];
    for (label, input, context) in invalid_cases {
        assert!(
            matches!(
                workflow.create_user(input, context).await,
                Err(DirectoryProvisioningError::InvalidInput(_))
            ),
            "{label}: expected InvalidInput"
        );
    }
    assert_eq!(db_snapshot(&f.base.database).await, before);
}

// Catches: N+1 SQL statements in `list_users`, wrong 0-based pagination or
// limit cap, broken Unicode/case-insensitive filters, or leaking unadopted or
// Owner-removed Users into list results.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "covers filter matrix, 0-based pagination, limit cap, and constant SQL statement count proof"
)]
async fn list_users_filters_paginates_and_runs_in_constant_sql_statements() {
    let small = DirectoryFixture::new().await;
    let large = DirectoryFixture::new().await;
    let small_wf = small.workflow();
    let large_wf = large.workflow();
    let t = trace('4');

    // Seed 2 visible users in `small`.
    let small_a = small_wf
        .create_user(
            DirectoryUserInput {
                user_name: "Saúl@Example.test",
                external_id: Some("Ext-Saul"),
                display_name: Some("Saul"),
                given_name: Some("Saul"),
                family_name: Some("H"),
                email: Some("Saul@Example.test"),
                active: true,
            },
            req(Some("POST"), 400, &t),
        )
        .await
        .unwrap();
    let small_b = small_wf
        .create_user(
            DirectoryUserInput {
                user_name: "inactive@example.test",
                external_id: Some("ext-saul"),
                display_name: Some("Inactive"),
                given_name: None,
                family_name: None,
                email: Some("inactive@example.test"),
                active: false,
            },
            req(Some("POST"), 401, &t),
        )
        .await
        .unwrap();
    // Add an unadopted sign-in User and an Owner-removed Directory User to
    // verify both stay hidden from `list_users` and `get_user`.
    let unadopted = small
        .provision_oidc("unadopted-sub", "unadopted@example.test", 402)
        .await;
    assert!(matches!(
        small_wf.get_user(unadopted.user_id()).await,
        Err(DirectoryProvisioningError::NotFound)
    ));
    let removed_dir = small_wf
        .create_user(
            DirectoryUserInput {
                user_name: "removed.dir@example.test",
                external_id: Some("ext-removed"),
                display_name: Some("Removed Dir"),
                given_name: None,
                family_name: None,
                email: Some("removed.dir@example.test"),
                active: true,
            },
            req(Some("POST"), 403, &t),
        )
        .await
        .unwrap();
    small
        .base
        .lifecycle()
        .remove_organization_member(
            &change(&small.owner),
            &removed_dir.user_id,
            &IfMatch::any(),
            None,
        )
        .await
        .unwrap();
    assert!(matches!(
        small_wf.get_user(&removed_dir.user_id).await,
        Err(DirectoryProvisioningError::NotFound)
    ));
    assert_eq!(
        small_wf
            .list_users(
                &DirectoryUserFilter {
                    user_name: Some("removed.dir@example.test".into()),
                    ..DirectoryUserFilter::default()
                },
                0,
                50,
            )
            .await
            .unwrap()
            .total_results,
        0
    );

    // Seed `MAX_DIRECTORY_LIST_COUNT + 5` (205) visible Directory Users in
    // `large` in a single transaction so the 200-row count cap and bounded
    // constant SQL statement count are genuinely exercised on SQLite & Postgres.
    let large_count = MAX_DIRECTORY_LIST_COUNT + 5;
    {
        let mut tx = large.base.database.begin().await.unwrap();
        OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
            .await
            .unwrap();
        for idx in 0..large_count {
            let idx_i64 = i64::try_from(idx).unwrap();
            let user_name = format!("user-{idx:03}@example.test");
            let ext = format!("ext-{idx:03}");
            let display = format!("User {idx}");
            let email = format!("user-{idx:03}@example.test");
            let at = UnixNanos::new(500 + idx_i64);
            let user_id = UserDirectory::create_preprovisioned_user_in_transaction(
                &mut tx,
                Some(&display),
                at,
            )
            .await
            .unwrap();
            OrganizationModule::create_or_readd_directory_member_in_transaction(
                &mut tx,
                &user_id,
                idx % 2 == 0,
                at,
                &t,
            )
            .await
            .unwrap();
            let profile =
                DirectoryUserProfile::parse(Some(&display), None, None, Some(&email)).unwrap();
            OrganizationModule::write_directory_profile_in_transaction(&mut tx, &user_id, &profile)
                .await
                .unwrap();
            UserDirectory::set_directory_identifier_in_transaction(
                &mut tx,
                &user_id,
                DirectoryIdentifierKind::UserName,
                &user_name,
                at,
            )
            .await
            .unwrap();
            UserDirectory::set_directory_identifier_in_transaction(
                &mut tx,
                &user_id,
                DirectoryIdentifierKind::ExternalId,
                &ext,
                at,
            )
            .await
            .unwrap();
        }
        tx.commit().await.unwrap();
    }

    // Constant SQL statement count across small (2) vs large (205) fixtures.
    let small_before = small.base.db.statements_sent();
    let small_page = small_wf
        .list_users(&DirectoryUserFilter::default(), 0, 100)
        .await
        .unwrap();
    let small_delta = small.base.db.statements_sent() - small_before;

    let large_before = large.base.db.statements_sent();
    let large_page = large_wf
        .list_users(&DirectoryUserFilter::default(), 0, 100)
        .await
        .unwrap();
    let large_delta = large.base.db.statements_sent() - large_before;

    assert_eq!(small_page.total_results, 2);
    assert_eq!(small_page.users.len(), 2);
    assert_eq!(
        large_page.total_results,
        u64::try_from(large_count).unwrap()
    );
    assert_eq!(large_page.users.len(), 100);
    assert_eq!(
        small_delta, large_delta,
        "list_users must execute a constant number of SQL statements regardless of user count"
    );

    // Filter matrix on `small`: Unicode userName, case-insensitive & trimmed
    // email, byte-exact externalId, exact user_id, active flag, and AND.
    let by_user_name = small_wf
        .list_users(
            &DirectoryUserFilter {
                user_name: Some("SAÚL@example.test".into()),
                ..DirectoryUserFilter::default()
            },
            0,
            10,
        )
        .await
        .unwrap();
    assert_eq!(by_user_name.total_results, 1);
    assert_eq!(by_user_name.users, vec![small_a.clone()]);

    let by_email = small_wf
        .list_users(
            &DirectoryUserFilter {
                email: Some("  INACTIVE@EXAMPLE.TEST  ".into()),
                ..DirectoryUserFilter::default()
            },
            0,
            10,
        )
        .await
        .unwrap();
    assert_eq!(by_email.total_results, 1);
    assert_eq!(by_email.users, vec![small_b.clone()]);

    let by_ext_exact = small_wf
        .list_users(
            &DirectoryUserFilter {
                external_id: Some("Ext-Saul".into()),
                ..DirectoryUserFilter::default()
            },
            0,
            10,
        )
        .await
        .unwrap();
    assert_eq!(by_ext_exact.users, vec![small_a.clone()]);

    let by_id = small_wf
        .list_users(
            &DirectoryUserFilter {
                user_id: Some(small_b.user_id.as_str().to_owned()),
                ..DirectoryUserFilter::default()
            },
            0,
            10,
        )
        .await
        .unwrap();
    assert_eq!(by_id.users, vec![small_b.clone()]);

    let combined_match = small_wf
        .list_users(
            &DirectoryUserFilter {
                user_name: Some("saúl@example.test".into()),
                active: Some(true),
                ..DirectoryUserFilter::default()
            },
            0,
            10,
        )
        .await
        .unwrap();
    assert_eq!(combined_match.users, vec![small_a]);

    let combined_miss = small_wf
        .list_users(
            &DirectoryUserFilter {
                user_name: Some("saúl@example.test".into()),
                active: Some(false),
                ..DirectoryUserFilter::default()
            },
            0,
            10,
        )
        .await
        .unwrap();
    assert_eq!(combined_miss.total_results, 0);
    assert_eq!(combined_miss.users, Vec::new());

    // 0-based pagination, `limit = 0`, past-end offset, and limit cap.
    let large_total = u64::try_from(large_count).unwrap();
    let zero_count = large_wf
        .list_users(&DirectoryUserFilter::default(), 0, 0)
        .await
        .unwrap();
    assert_eq!(zero_count.total_results, large_total);
    assert_eq!(zero_count.users, Vec::new());

    let page_2 = large_wf
        .list_users(&DirectoryUserFilter::default(), 5, 5)
        .await
        .unwrap();
    assert_eq!(page_2.total_results, large_total);
    assert_eq!(
        page_2.users,
        large_page
            .users
            .iter()
            .skip(5)
            .take(5)
            .cloned()
            .collect::<Vec<_>>()
    );

    let past_end = large_wf
        .list_users(&DirectoryUserFilter::default(), 500, 10)
        .await
        .unwrap();
    assert_eq!(past_end.total_results, large_total);
    assert_eq!(past_end.users, Vec::new());

    let unknown_id = small_wf
        .list_users(
            &DirectoryUserFilter {
                user_id: Some("not-a-user-id".into()),
                ..DirectoryUserFilter::default()
            },
            0,
            10,
        )
        .await
        .unwrap();
    assert_eq!(unknown_id.total_results, 0);
    assert_eq!(unknown_id.users, Vec::new());

    let capped = large_wf
        .list_users(
            &DirectoryUserFilter::default(),
            0,
            MAX_DIRECTORY_LIST_COUNT + 500,
        )
        .await
        .unwrap();
    assert_eq!(capped.total_results, large_total);
    assert_eq!(capped.users.len(), MAX_DIRECTORY_LIST_COUNT);

    // Corrupt row holding only `directory_external_id` (missing required
    // `directory_user_name`) fails closed with `CorruptData` rather than
    // exposing a fabricated empty `user_name`.
    {
        let mut tx = small.base.database.begin().await.unwrap();
        let corrupt_id = UserDirectory::create_preprovisioned_user_in_transaction(
            &mut tx,
            Some("Corrupt"),
            UnixNanos::new(900),
        )
        .await
        .unwrap();
        OrganizationModule::create_or_readd_directory_member_in_transaction(
            &mut tx,
            &corrupt_id,
            true,
            UnixNanos::new(900),
            &t,
        )
        .await
        .unwrap();
        UserDirectory::set_directory_identifier_in_transaction(
            &mut tx,
            &corrupt_id,
            DirectoryIdentifierKind::ExternalId,
            "ext-corrupt-only",
            UnixNanos::new(900),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        assert!(matches!(
            small_wf.get_user(&corrupt_id).await,
            Err(DirectoryProvisioningError::Administration(Error::Auth(
                coral_auth::Error::CorruptData(_)
            )))
        ));
    }
}

// Catches: DirectoryProvisioningError failing to expose wrapped database or
// Workspace refusal facts.

#[test]
fn directory_provisioning_error_reports_database_and_workspace_refusal_facts() {
    let db_err = DirectoryProvisioningError::from(coral_db::Error::WriterBusy);
    assert!(db_err.database_error().is_some());
    assert!(db_err.workspace_refusal().is_none());
    let _ = db_err.into_database_error().unwrap();

    let refusal_err = DirectoryProvisioningError::from(coral_workspace::Error::PermissionDenied(
        coral_workspace::Denial::OrganizationOwnerRequired,
    ));
    assert!(refusal_err.database_error().is_none());
    assert!(refusal_err.workspace_refusal().is_some());
    let _ = refusal_err.into_database_error().unwrap_err();

    for domain_err in [
        DirectoryProvisioningError::InvalidInput("bad".into()),
        DirectoryProvisioningError::NotFound,
        DirectoryProvisioningError::Conflict("dup"),
    ] {
        assert!(domain_err.database_error().is_none());
        assert!(domain_err.workspace_refusal().is_none());
        let _ = domain_err.into_database_error().unwrap_err();
    }
}
