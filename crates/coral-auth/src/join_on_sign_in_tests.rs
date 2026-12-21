//! Joining an existing unjoined User at the first sign-in through an identity
//! provider (#3593).

use coral_db::UnixNanos;
use coral_telemetry::testing::ExportCapture;
use coral_test_support::{TestDatabase, change};
use coral_workspace::{
    AuthenticatedUser, EmailAdmission, IfMatch, OrganizationModule, OrganizationRole, RequestId,
    VerifiedUserProfile, WorkspaceDisplayName, WorkspaceModule, WorkspaceRole,
};

use crate::sign_in_credentials::{self, NewPassword, PasswordCheck, PasswordHash};
use crate::tests::{create_email_member, provisioned, remove_organization_member};
use crate::user_identifiers::tests::insert_user_as_the_release_before;
use crate::{
    LoginAdmission, LoginProvisioning, LoginResolution, SignInCredentialJoin,
    StoredUpstreamIdentifiers, UserDirectory, UserId, UserIdentifier, UserIdentifierKind,
    VerifiedLogin,
};

pub(super) const ISSUER: &str = "https://idp.example.test";
pub(super) const PASSWORD: &str = "correct horse battery";

pub(super) fn oidc_login<'a>(
    subject: &'a str,
    name: Option<&'a str>,
    email: Option<&'a str>,
    email_verified: Option<bool>,
    at: i64,
) -> VerifiedLogin<'a> {
    VerifiedLogin::oidc(ISSUER, subject, name, UnixNanos::new(at))
        .with_profile(VerifiedUserProfile::new(name, email, email_verified, None))
}

pub(super) fn name_id_login<'a>(
    name_id: &'a str,
    name: Option<&'a str>,
    email: Option<&'a str>,
    at: i64,
) -> VerifiedLogin<'a> {
    VerifiedLogin::name_id(name_id, name, UnixNanos::new(at))
        .with_profile(VerifiedUserProfile::new(name, email, None, None))
}

#[derive(Clone, Copy)]
enum Protocol {
    Oidc(Option<bool>),
    NameId,
}

pub(super) struct Harness {
    pub(super) fixture: TestDatabase,
    pub(super) owner: AuthenticatedUser,
    pub(super) workspace_id: coral_workspace::WorkspaceId,
    pub(super) hash: PasswordHash,
}

impl Harness {
    pub(super) async fn new() -> Self {
        let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let db = fixture.database();
        let owner_sub = UserIdentifier::new(UserIdentifierKind::Subject, "owner-sub");
        let owner_id = provisioned(
            UserDirectory::new(db.clone())
                .with_bootstrap_owner(owner_sub)
                .provision_login(oidc_login("owner-sub", Some("Owner"), None, None, 1))
                .await
                .unwrap(),
        );
        let owner = AuthenticatedUser::organization_member(owner_id, OrganizationRole::Owner);
        let workspace = WorkspaceModule::new(db)
            .create(
                &change(owner.clone(), 2, '1'),
                WorkspaceDisplayName::parse("General").unwrap(),
            )
            .await
            .unwrap();
        let hash = NewPassword::parse(PASSWORD).unwrap().hash().await.unwrap();
        Self {
            fixture,
            owner,
            workspace_id: workspace.id().clone(),
            hash,
        }
    }

    async fn create_member(
        &self,
        email: &str,
        with_credential: bool,
        disabled: bool,
        at: i64,
    ) -> UserId {
        let db = self.fixture.database();
        let created = UserDirectory::new(db.clone())
            .create_from_email(
                &change(self.owner.clone(), at, 'a'),
                &RequestId::generate(),
                email,
                EmailAdmission::On,
            )
            .await
            .unwrap()
            .membership;
        let user_id = created.user_id().clone();
        WorkspaceModule::new(db.clone())
            .grant_membership_by_email(
                &change(self.owner.clone(), at + 1, 'b'),
                &RequestId::generate(),
                &self.workspace_id,
                email,
                WorkspaceRole::Member,
            )
            .await
            .unwrap();
        if with_credential {
            let mut tx = db.begin().await.unwrap();
            sign_in_credentials::set_in_transaction(
                &mut tx,
                &user_id,
                &self.hash,
                UnixNanos::new(at + 2),
            )
            .await
            .unwrap();
            tx.commit().await.unwrap();
        }
        if disabled {
            coral_test_support::set_upstream_disabled(&db, &user_id, true).await;
        }
        user_id
    }

    async fn has_identifier(&self, user_id: &UserId) -> bool {
        let db = self.fixture.database();
        let mut snap = db.begin_read_snapshot().await.unwrap();
        let ids = UserDirectory::upstream_identifiers_in_transaction(&mut snap, user_id)
            .await
            .unwrap();
        snap.commit().await.unwrap();
        ids != StoredUpstreamIdentifiers::default()
    }

    async fn workspace_has_member(&self, user_id: &UserId) -> bool {
        WorkspaceModule::new(self.fixture.database())
            .list_memberships(&self.owner, &self.workspace_id)
            .await
            .unwrap()
            .iter()
            .any(|m| m.user_id() == user_id)
    }

    async fn assert_pre_credential_non_joining_resolve(&self, export: &ExportCapture) {
        let db = self.fixture.database();
        for (idx, stored_email, verified, trust) in [
            (0, "pre.false@example.test", Some(false), true),
            (1, "pre.absent@example.test", None, false),
        ] {
            let at = 10 + idx * 10;
            let target = self.create_member(stored_email, false, false, at).await;
            let open_dir = UserDirectory::new(db.clone()).with_trusted_provider_emails(trust);
            let invited_dir = UserDirectory::new(db.clone())
                .with_login_admission(LoginAdmission::Invited)
                .with_trusted_provider_emails(trust);
            let sub = format!("sub-pre-{idx}");
            let logs_before = auth_logs(export).len();
            let before = db_snapshot(&self.fixture).await;
            assert_eq!(
                invited_dir
                    .resolve_login(oidc_login(
                        &sub,
                        Some("Pre"),
                        Some(stored_email),
                        verified,
                        at + 4,
                    ))
                    .await
                    .unwrap(),
                LoginResolution::Completed(LoginProvisioning::NotInvited)
            );
            assert_eq!(db_snapshot(&self.fixture).await, before);
            let LoginResolution::Completed(LoginProvisioning::Provisioned(created)) = open_dir
                .resolve_login(oidc_login(
                    &sub,
                    Some("Pre"),
                    Some(stored_email),
                    verified,
                    at + 5,
                ))
                .await
                .unwrap()
            else {
                panic!("expected new User when no unjoined Sign-in Credential exists");
            };
            assert_ne!(created, target);
            assert!(!self.has_identifier(&target).await);
            assert_eq!(auth_logs(export).len() - logs_before, 0);
        }
    }

    async fn assert_email_join_table(&self, export: &ExportCapture) {
        let db = self.fixture.database();
        for (idx, case) in EMAIL_JOIN_CASES.iter().enumerate() {
            let at = 100 + i64::try_from(idx).unwrap() * 20;
            let target = self
                .create_member(case.stored_email, false, case.disabled, at)
                .await;
            let open_dir =
                UserDirectory::new(db.clone()).with_trusted_provider_emails(case.trust_emails);
            let invited_dir = UserDirectory::new(db.clone())
                .with_login_admission(LoginAdmission::Invited)
                .with_trusted_provider_emails(case.trust_emails);
            let id_val = format!("id-case-{idx}");
            let make_login = |t| match case.protocol {
                Protocol::Oidc(v) => {
                    oidc_login(&id_val, Some("Joined"), Some(case.login_email), v, t)
                }
                Protocol::NameId => {
                    name_id_login(&id_val, Some("Joined"), Some(case.login_email), t)
                }
            };
            let logs_before = auth_logs(export).len();
            if let Some(enabled) = case.joined_enabled {
                let expected = LoginResolution::Completed(if enabled {
                    LoginProvisioning::Provisioned(target.clone())
                } else {
                    LoginProvisioning::Disabled
                });
                assert_eq!(
                    open_dir.resolve_login(make_login(at + 10)).await.unwrap(),
                    expected,
                    "{}",
                    case.label
                );
                assert!(self.workspace_has_member(&target).await, "{}", case.label);
                assert!(self.has_identifier(&target).await, "{}", case.label);
                assert_logged_single_join(
                    export,
                    logs_before,
                    &target,
                    case.login_email,
                    case.label,
                );
            } else {
                let before = db_snapshot(&self.fixture).await;
                assert_eq!(
                    open_dir.resolve_login(make_login(at + 9)).await.unwrap(),
                    LoginResolution::UnjoinedSignInCredentialRemains,
                    "{}",
                    case.label
                );
                assert_eq!(db_snapshot(&self.fixture).await, before, "{}", case.label);
                assert_eq!(
                    invited_dir
                        .provision_login(make_login(at + 10))
                        .await
                        .unwrap(),
                    LoginProvisioning::NotInvited,
                    "{}",
                    case.label
                );
                assert_eq!(db_snapshot(&self.fixture).await, before, "{}", case.label);
                let created =
                    provisioned(open_dir.provision_login(make_login(at + 11)).await.unwrap());
                assert_ne!(created, target, "{}", case.label);
                assert!(!self.has_identifier(&target).await, "{}", case.label);
                assert_eq!(auth_logs(export).len() - logs_before, 0, "{}", case.label);
            }
        }
    }

    async fn seed_legacy_subject_holder(&self) -> UserId {
        let db = self.fixture.database();
        let legacy_holder =
            insert_user_as_the_release_before(&self.fixture, "legacy-sub-holder").await;
        let mut tx = db.begin().await.unwrap();
        OrganizationModule::provision_login_in_transaction(
            &mut tx,
            &change(
                AuthenticatedUser::organization_member(
                    legacy_holder.clone(),
                    OrganizationRole::Member,
                ),
                301,
                'd',
            ),
        )
        .await
        .unwrap();
        OrganizationModule::refresh_profile_in_transaction(
            &mut tx,
            &legacy_holder,
            VerifiedUserProfile::new(
                Some("Legacy"),
                Some("legacy.joined@example.test"),
                Some(true),
                None,
            ),
            UnixNanos::new(301),
        )
        .await
        .unwrap();
        sign_in_credentials::set_in_transaction(
            &mut tx,
            &legacy_holder,
            &self.hash,
            UnixNanos::new(301),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        legacy_holder
    }

    async fn assert_already_identified_and_ambiguous(&self, export: &ExportCapture) {
        let db = self.fixture.database();
        let store_holder = provisioned(
            UserDirectory::new(db.clone())
                .provision_login(oidc_login(
                    "sub-existing-holder",
                    Some("Holder"),
                    Some("already.joined@example.test"),
                    Some(true),
                    300,
                ))
                .await
                .unwrap(),
        );
        let legacy_holder = self.seed_legacy_subject_holder().await;
        let dup_a = self
            .create_member("dup@example.test", false, false, 305)
            .await;
        let _dup_b = create_email_member(
            &self.fixture,
            "dup@example.test",
            OrganizationRole::Member,
            None,
        )
        .await;

        let logs_before = auth_logs(export).len();
        for (idx, email, candidate, assert_distinct) in [
            (0, "already.joined@example.test", &store_holder, true),
            (1, "legacy.joined@example.test", &legacy_holder, true),
            (2, "dup@example.test", &dup_a, false),
        ] {
            let claimant = provisioned(
                UserDirectory::new(db.clone())
                    .provision_login(oidc_login(
                        &format!("sub-claimant-{idx}"),
                        Some("Claimant"),
                        Some(email),
                        Some(true),
                        320 + idx,
                    ))
                    .await
                    .unwrap(),
            );
            if assert_distinct {
                assert_ne!(&claimant, candidate, "{email}");
            }
            let before = db_snapshot(&self.fixture).await;
            assert_eq!(
                UserDirectory::new(db.clone())
                    .join_with_sign_in_credential(
                        oidc_login(&format!("sub-2nd-{idx}"), None, None, None, 330 + idx),
                        candidate,
                        email,
                    )
                    .await
                    .unwrap(),
                SignInCredentialJoin::UserNotEligible,
                "{email}"
            );
            assert_eq!(db_snapshot(&self.fixture).await, before, "{email}");
        }
        assert_eq!(auth_logs(export).len() - logs_before, 0);
    }

    async fn assert_sign_in_credential_refusals(
        &self,
        export: &ExportCapture,
        pending_cred: &UserId,
        disabled_cred: &UserId,
    ) {
        let db = self.fixture.database();
        let trusted = UserDirectory::new(db.clone()).with_trusted_provider_emails(true);
        let logs_before = auth_logs(export).len();
        let before_resolve = db_snapshot(&self.fixture).await;
        for (sub, email, verified) in [
            ("sub-alice", "ALICE.OLD@example.test", Some(true)),
            ("sub-alice", "alice.old@example.test", None),
            ("sub-dis-cred", "disabled.cred@example.test", Some(true)),
        ] {
            assert_eq!(
                trusted
                    .resolve_login(oidc_login(sub, Some("Cred"), Some(email), verified, 400))
                    .await
                    .unwrap(),
                LoginResolution::UnjoinedSignInCredentialRemains
            );
        }
        assert_eq!(db_snapshot(&self.fixture).await, before_resolve);
        let removed_cred = self
            .create_member("removed.cred@example.test", true, false, 405)
            .await;
        remove_organization_member(
            db.clone(),
            &change(self.owner.clone(), 410, 'e'),
            &removed_cred,
            &IfMatch::any(),
        )
        .await;
        let before = db_snapshot(&self.fixture).await;
        assert_eq!(
            trusted
                .join_with_sign_in_credential(
                    oidc_login("sub-removed", None, None, None, 411),
                    &removed_cred,
                    "removed.cred@example.test",
                )
                .await
                .unwrap(),
            SignInCredentialJoin::UserNotEligible
        );
        assert_eq!(db_snapshot(&self.fixture).await, before);
        assert_eq!(
            trusted
                .join_with_sign_in_credential(
                    oidc_login("sub-reassigned", None, None, None, 412),
                    disabled_cred,
                    "alice.old@example.test",
                )
                .await
                .unwrap(),
            SignInCredentialJoin::UserNotEligible
        );
        assert_eq!(db_snapshot(&self.fixture).await, before);
        assert_eq!(
            trusted
                .join_with_sign_in_credential(
                    oidc_login("owner-sub", None, None, None, 413),
                    pending_cred,
                    "alice.old@example.test",
                )
                .await
                .unwrap(),
            SignInCredentialJoin::IdentifierAlreadyBound
        );
        assert_eq!(db_snapshot(&self.fixture).await, before);
        assert!(!self.has_identifier(pending_cred).await);
        assert_eq!(auth_logs(export).len() - logs_before, 0);
        assert_eq!(
            sign_in_credentials::check(&db, pending_cred, PASSWORD)
                .await
                .unwrap(),
            PasswordCheck::Matches
        );
    }

    async fn assert_sign_in_credential_commits(
        &self,
        export: &ExportCapture,
        pending_cred: &UserId,
        disabled_cred: &UserId,
    ) {
        let db = self.fixture.database();
        let trusted = UserDirectory::new(db.clone()).with_trusted_provider_emails(true);

        let logs_before = auth_logs(export).len();
        assert_eq!(
            trusted
                .join_with_sign_in_credential(
                    oidc_login(
                        "sub-alice",
                        Some("Alice New"),
                        Some("alice.new@example.test"),
                        Some(true),
                        420,
                    ),
                    pending_cred,
                    "  ALICE.OLD@example.test ",
                )
                .await
                .unwrap(),
            SignInCredentialJoin::Joined(pending_cred.clone())
        );
        assert_logged_single_join(
            export,
            logs_before,
            pending_cred,
            "alice.old@example.test",
            "credential join",
        );
        assert_eq!(
            sign_in_credentials::check(&db, pending_cred, PASSWORD)
                .await
                .unwrap(),
            PasswordCheck::NoCredential
        );
        assert!(self.workspace_has_member(pending_cred).await);
        assert_eq!(
            WorkspaceModule::new(db.clone())
                .inspect_user_profile(&self.owner, &self.workspace_id, pending_cred)
                .await
                .unwrap()
                .email
                .as_deref(),
            Some("alice.new@example.test")
        );

        let logs_before = auth_logs(export).len();
        assert_eq!(
            trusted
                .join_with_sign_in_credential(
                    name_id_login(
                        "nid-disabled-cred",
                        Some("Disabled"),
                        Some("disabled.cred@example.test"),
                        421,
                    ),
                    disabled_cred,
                    "disabled.cred@example.test",
                )
                .await
                .unwrap(),
            SignInCredentialJoin::Disabled
        );
        assert_logged_single_join(
            export,
            logs_before,
            disabled_cred,
            "disabled.cred@example.test",
            "disabled credential join",
        );
        assert_eq!(
            sign_in_credentials::check(&db, disabled_cred, PASSWORD)
                .await
                .unwrap(),
            PasswordCheck::NoCredential
        );
        assert!(!export.text().contains(PASSWORD));

        assert!(matches!(
            trusted
                .resolve_login(oidc_login(
                    "sub-fresh-after",
                    Some("Fresh"),
                    Some("fresh@example.test"),
                    Some(true),
                    430,
                ))
                .await
                .unwrap(),
            LoginResolution::Completed(LoginProvisioning::Provisioned(fresh))
                if &fresh != pending_cred
        ));
    }
}

struct EmailJoinCase {
    label: &'static str,
    stored_email: &'static str,
    login_email: &'static str,
    protocol: Protocol,
    trust_emails: bool,
    disabled: bool,
    joined_enabled: Option<bool>,
}

const EMAIL_JOIN_CASES: [EmailJoinCase; 6] = [
    EmailJoinCase {
        label: "invited OIDC verified",
        stored_email: "  Invited.Oidc@Example.test ",
        login_email: "INVITED.OIDC@example.test",
        protocol: Protocol::Oidc(Some(true)),
        trust_emails: false,
        disabled: false,
        joined_enabled: Some(true),
    },
    EmailJoinCase {
        label: "invited NameID email",
        stored_email: "invited.nameid@example.test",
        login_email: "  INVITED.NAMEID@example.test ",
        protocol: Protocol::NameId,
        trust_emails: false,
        disabled: false,
        joined_enabled: Some(true),
    },
    EmailJoinCase {
        label: "OIDC unverified Some(false) with trust",
        stored_email: "unverified@example.test",
        login_email: "unverified@example.test",
        protocol: Protocol::Oidc(Some(false)),
        trust_emails: true,
        disabled: false,
        joined_enabled: None,
    },
    EmailJoinCase {
        label: "OIDC absent email_verified without trust",
        stored_email: "absent.untrusted@example.test",
        login_email: "absent.untrusted@example.test",
        protocol: Protocol::Oidc(None),
        trust_emails: false,
        disabled: false,
        joined_enabled: None,
    },
    EmailJoinCase {
        label: "OIDC absent email_verified with trust",
        stored_email: "absent.trusted@example.test",
        login_email: "ABSENT.TRUSTED@example.test",
        protocol: Protocol::Oidc(None),
        trust_emails: true,
        disabled: false,
        joined_enabled: Some(true),
    },
    EmailJoinCase {
        label: "disabled invited User",
        stored_email: "disabled.invited@example.test",
        login_email: "disabled.invited@example.test",
        protocol: Protocol::Oidc(Some(true)),
        trust_emails: false,
        disabled: true,
        joined_enabled: Some(false),
    },
];

type UserRowSnapshot = (
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    i64,
    i64,
);
type ProfileRowSnapshot = (
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<i64>,
    Option<String>,
    i64,
);

#[derive(Debug, PartialEq, Eq)]
pub(super) struct DbSnapshot {
    users: Vec<UserRowSnapshot>,
    identifiers: Vec<(String, String, String, i64)>,
    profiles: Vec<ProfileRowSnapshot>,
    memberships: Vec<(String, i64, String, i64, i64)>,
    credentials: Vec<(String, String, i64, i64, Option<i64>)>,
    credential_links: Vec<(String, i64)>,
}

pub(super) async fn db_snapshot(fixture: &TestDatabase) -> DbSnapshot {
    let db = fixture.database();
    let mut snap = db.begin_read_snapshot().await.unwrap();
    let empty = || sea_query::Values(Vec::new());
    let users = snap
        .fetch_all_sql(
            "SELECT user_id, issuer, subject, display_name, created_at_unix_nanos, \
             last_login_at_unix_nanos FROM users ORDER BY user_id",
            empty(),
        )
        .await
        .unwrap();
    let identifiers = snap
        .fetch_all_sql(
            "SELECT kind, value, user_id, linked_at_unix_nanos \
             FROM user_identifiers ORDER BY kind, value",
            empty(),
        )
        .await
        .unwrap();
    let profiles = snap
        .fetch_all_sql(
            "SELECT user_id, name, email, email_key, email_verified, hosted_domain, observed_at \
             FROM user_profiles ORDER BY user_id",
            empty(),
        )
        .await
        .unwrap();
    let memberships = snap
        .fetch_all_sql(
            "SELECT user_id, revision, role, upstream_disabled, removed \
             FROM organization_authority_records ORDER BY user_id",
            empty(),
        )
        .await
        .unwrap();
    let credentials = snap
        .fetch_all_sql(
            "SELECT user_id, password_hash, set_at_unix_nanos, failed_attempts, \
             last_failed_at_unix_nanos FROM sign_in_credentials ORDER BY user_id",
            empty(),
        )
        .await
        .unwrap();
    let credential_links = snap
        .fetch_all_sql(
            "SELECT user_id, expires_at_unix_nanos FROM credential_links ORDER BY user_id",
            empty(),
        )
        .await
        .unwrap();
    snap.rollback().await.unwrap();
    DbSnapshot {
        users,
        identifiers,
        profiles,
        memberships,
        credentials,
        credential_links,
    }
}

fn auth_logs(export: &ExportCapture) -> Vec<String> {
    export.log_records_with("joined an existing User at first identity-provider sign-in")
}

fn assert_logged_single_join(
    export: &ExportCapture,
    logs_before: usize,
    target: &UserId,
    email: &str,
    label: &str,
) {
    let records = auth_logs(export);
    let [record] = records.get(logs_before..).unwrap_or_default() else {
        panic!("{label}: expected 1 join log record, got {records:?}");
    };
    assert!(
        record.contains("joined an existing User at first identity-provider sign-in"),
        "{label}: {record}"
    );
    assert!(record.contains(target.as_str()), "{label}: {record}");
    assert!(
        !export
            .text()
            .to_ascii_lowercase()
            .contains(&email.trim().to_ascii_lowercase()),
        "{label}: email leaked in {record}"
    );
}

// Catches: email-only join claiming a `Sign-in Credential` holder or an
// already-identified User, trusting `Some(false)` or untrusted `None` under
// OIDC, failing to trust `None` when configured or `NameId` emails,
// refreshing `user_profiles` before reading the stored email, failing to delete
// `Sign-in Credential` atomically in the second call, re-enabling a disabled
// User on join, writing partial state on refusals, or leaking emails/passwords
// in structured join logs.
#[tokio::test]
async fn join_on_first_identity_provider_sign_in_covers_each_case() {
    let export = ExportCapture::default();
    let _guard = tracing::subscriber::set_default(export.log_subscriber());
    let h = Harness::new().await;

    h.assert_pre_credential_non_joining_resolve(&export).await;

    let pending_cred = h
        .create_member("alice.old@example.test", true, false, 40)
        .await;
    let disabled_cred = h
        .create_member("disabled.cred@example.test", true, true, 50)
        .await;

    h.assert_email_join_table(&export).await;
    h.assert_already_identified_and_ambiguous(&export).await;
    h.assert_sign_in_credential_refusals(&export, &pending_cred, &disabled_cred)
        .await;
    h.assert_sign_in_credential_commits(&export, &pending_cred, &disabled_cred)
        .await;
}

// Catches: two concurrent first sign-ins of one unjoined person creating a
// duplicate `users` row, failing on a unique constraint, or logging more than
// one join.
#[tokio::test(flavor = "multi_thread")]
async fn two_first_sign_ins_of_one_person_at_the_same_moment_join_once() {
    let export = ExportCapture::default();
    let _guard = tracing::subscriber::set_default(export.log_subscriber());
    let h = Harness::new().await;
    let db = h.fixture.database();
    let directory = UserDirectory::new(db.clone());

    let invited = h
        .create_member("race.oidc@example.test", false, false, 10)
        .await;
    let logs_before = auth_logs(&export).len();
    let (left, right) = tokio::join!(
        directory.resolve_login(oidc_login(
            "sub-race-oidc",
            Some("Race A"),
            Some("race.oidc@example.test"),
            Some(true),
            20,
        )),
        directory.resolve_login(oidc_login(
            "sub-race-oidc",
            Some("Race B"),
            Some("RACE.OIDC@example.test "),
            Some(true),
            21,
        )),
    );
    assert_eq!(
        left.unwrap(),
        LoginResolution::Completed(LoginProvisioning::Provisioned(invited.clone()))
    );
    assert_eq!(
        right.unwrap(),
        LoginResolution::Completed(LoginProvisioning::Provisioned(invited))
    );
    assert_eq!(auth_logs(&export).len() - logs_before, 1);

    let cred = h
        .create_member("race.cred@example.test", true, false, 50)
        .await;
    let logs_before = auth_logs(&export).len();
    let (left, right) = tokio::join!(
        directory.join_with_sign_in_credential(
            oidc_login("sub-race-cred", Some("Cred A"), None, None, 60),
            &cred,
            "race.cred@example.test",
        ),
        directory.join_with_sign_in_credential(
            oidc_login("sub-race-cred", Some("Cred B"), None, None, 61),
            &cred,
            "RACE.CRED@example.test",
        ),
    );
    match (left.unwrap(), right.unwrap()) {
        (SignInCredentialJoin::Joined(w), SignInCredentialJoin::IdentifierAlreadyBound)
        | (SignInCredentialJoin::IdentifierAlreadyBound, SignInCredentialJoin::Joined(w)) => {
            assert_eq!(w, cred);
        }
        other => panic!("expected one Joined and one IdentifierAlreadyBound, got {other:?}"),
    }
    assert_eq!(auth_logs(&export).len() - logs_before, 1);
    assert_eq!(
        sign_in_credentials::check(&db, &cred, PASSWORD)
            .await
            .unwrap(),
        PasswordCheck::NoCredential
    );
}

// Catches: `resolve_login` or `provision_login` altering first-login or
// returning-login behavior, pausing for credential join, or emitting join logs
// in a deployment that has no unjoined member.
#[tokio::test]
async fn a_deployment_with_no_unjoined_member_behaves_as_before() {
    let export = ExportCapture::default();
    let _guard = tracing::subscriber::set_default(export.log_subscriber());
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = fixture.database();
    let owner_sub = UserIdentifier::new(UserIdentifierKind::Subject, "owner-sub");
    let open = UserDirectory::new(db.clone()).with_bootstrap_owner(owner_sub);
    let invited = UserDirectory::new(db)
        .with_bootstrap_owner(owner_sub)
        .with_login_admission(LoginAdmission::Invited);

    let logs_before = auth_logs(&export).len();
    let before = db_snapshot(&fixture).await;
    assert_eq!(
        invited
            .resolve_login(oidc_login(
                "stranger-sub",
                Some("Stranger"),
                Some("stranger@example.test"),
                Some(true),
                10,
            ))
            .await
            .unwrap(),
        LoginResolution::Completed(LoginProvisioning::NotInvited)
    );
    assert_eq!(db_snapshot(&fixture).await, before);
    let LoginResolution::Completed(LoginProvisioning::Provisioned(owner_id)) = invited
        .resolve_login(oidc_login(
            "owner-sub",
            Some("Owner"),
            Some("owner@example.test"),
            Some(true),
            11,
        ))
        .await
        .unwrap()
    else {
        panic!("bootstrap owner admitted");
    };
    let LoginResolution::Completed(LoginProvisioning::Provisioned(member_id)) = open
        .resolve_login(oidc_login(
            "member-sub",
            Some("Member"),
            Some("owner@example.test"),
            Some(true),
            12,
        ))
        .await
        .unwrap()
    else {
        panic!("new user provisioned on colliding verified email");
    };
    assert_ne!(member_id, owner_id);
    assert_eq!(
        open.resolve_login(oidc_login("member-sub", Some("Member 2"), None, None, 13))
            .await
            .unwrap(),
        LoginResolution::Completed(LoginProvisioning::Provisioned(member_id))
    );
    let before_mismatch = db_snapshot(&fixture).await;
    assert_eq!(
        open.resolve_login(VerifiedLogin::oidc(
            "https://other-issuer.example.test",
            "member-sub",
            None,
            UnixNanos::new(14),
        ))
        .await
        .unwrap(),
        LoginResolution::Completed(LoginProvisioning::IssuerMismatch)
    );
    assert_eq!(db_snapshot(&fixture).await, before_mismatch);
    assert_eq!(auth_logs(&export).len() - logs_before, 0);
}

async fn attach_directory_id(
    db: &std::sync::Arc<coral_db::Database>,
    user: &UserId,
    kind: crate::DirectoryIdentifierKind,
    value: &str,
    at: i64,
) {
    let mut tx = db.begin().await.unwrap();
    UserDirectory::set_directory_identifier_in_transaction(
        &mut tx,
        user,
        kind,
        value,
        UnixNanos::new(at),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
}

async fn assert_directory_user_excluded_from_verified_email_join(
    h: &Harness,
    open: &UserDirectory,
    invited: &UserDirectory,
) {
    use crate::{DirectoryIdentifierKind as DirKind, EmailMemberLookup, UnboundEmailMember};

    let db = h.fixture.database();
    for (case, email, kind, value, at) in [
        (
            "directory_user_name",
            "dir.user@example.test",
            DirKind::UserName,
            "dir.user@example.test",
            20,
        ),
        (
            "directory_external_id",
            "dir.ext@example.test",
            DirKind::ExternalId,
            "ext-only-1",
            40,
        ),
    ] {
        let user = h.create_member(email, false, false, at).await;
        attach_directory_id(&db, &user, kind, value, at + 3).await;

        let mut tx = db.begin().await.unwrap();
        OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
            .await
            .unwrap();
        assert_eq!(
            UserDirectory::find_member_without_upstream_identity_by_email_in_transaction(
                &mut tx, email
            )
            .await
            .unwrap(),
            UnboundEmailMember::NotFound,
            "{case}: Directory identifier rules out UnjoinedInvitation"
        );
        assert_eq!(
            UserDirectory::find_unjoined_member_by_email_in_transaction(&mut tx, email)
                .await
                .unwrap(),
            EmailMemberLookup::NotFound,
            "{case}: Directory identifier rules out find_unjoined_member"
        );
        tx.rollback().await.unwrap();

        let before = db_snapshot(&h.fixture).await;
        for login in [
            oidc_login(
                &format!("sub-{case}"),
                Some("X"),
                Some(email),
                Some(true),
                at + 5,
            ),
            name_id_login(&format!("nid-{case}"), Some("X"), Some(email), at + 6),
        ] {
            assert_eq!(
                invited.resolve_login(login).await.unwrap(),
                LoginResolution::Completed(LoginProvisioning::NotInvited),
                "{case}: Invited must refuse verified-email join"
            );
        }
        assert_eq!(db_snapshot(&h.fixture).await, before, "{case}");

        let created = provisioned(
            open.provision_login(oidc_login(
                &format!("sub-open-{case}"),
                Some("New"),
                Some(email),
                Some(true),
                at + 7,
            ))
            .await
            .unwrap(),
        );
        assert_ne!(created, user, "{case}: Open must create a distinct User");
        assert!(!h.has_identifier(&user).await, "{case}");
    }
}

// Catches: verified-email join claiming a Directory-provisioned User, or
// post-move password-join / Built-in `check_sign_in` excluding a User who
// holds only Directory identifiers alongside a Sign-in Credential.
#[tokio::test]
async fn directory_identifiers_exclude_verified_email_join_but_allow_password_join() {
    use crate::sign_in_credentials::SignInCheck;
    use crate::{DirectoryIdentifierKind as DirKind, StoredDirectoryIdentifiers};

    let h = Harness::new().await;
    let db = h.fixture.database();
    let open = UserDirectory::new(db.clone()).with_trusted_provider_emails(true);
    let invited = UserDirectory::new(db.clone())
        .with_login_admission(LoginAdmission::Invited)
        .with_trusted_provider_emails(true);

    assert_directory_user_excluded_from_verified_email_join(&h, &open, &invited).await;

    let dir_pw_user = h
        .create_member("dir.pw@example.test", true, false, 100)
        .await;
    attach_directory_id(
        &db,
        &dir_pw_user,
        DirKind::UserName,
        "Dir.Pw@Example.test",
        103,
    )
    .await;
    attach_directory_id(&db, &dir_pw_user, DirKind::ExternalId, "ext-dir-pw", 103).await;

    let before_pause = db_snapshot(&h.fixture).await;
    assert_eq!(
        open.resolve_login(oidc_login(
            "sub-dir-pw",
            Some("Dir Pw"),
            Some("dir.pw@example.test"),
            Some(true),
            110,
        ))
        .await
        .unwrap(),
        LoginResolution::UnjoinedSignInCredentialRemains
    );
    assert_eq!(db_snapshot(&h.fixture).await, before_pause);

    assert_eq!(
        sign_in_credentials::check_sign_in(
            &db,
            "DIR.PW@example.test",
            PASSWORD,
            UnixNanos::new(111)
        )
        .await
        .unwrap(),
        SignInCheck::Matched(dir_pw_user.clone())
    );
    assert_eq!(
        open.join_with_sign_in_credential(
            oidc_login(
                "sub-dir-pw",
                Some("Dir Pw"),
                Some("dir.pw@example.test"),
                Some(true),
                112,
            ),
            &dir_pw_user,
            "dir.pw@example.test",
        )
        .await
        .unwrap(),
        SignInCredentialJoin::Joined(dir_pw_user.clone())
    );
    assert_eq!(
        sign_in_credentials::check(&db, &dir_pw_user, PASSWORD)
            .await
            .unwrap(),
        PasswordCheck::NoCredential
    );
    assert!(h.has_identifier(&dir_pw_user).await);
    let mut snap = db.begin_read_snapshot().await.unwrap();
    assert_eq!(
        UserDirectory::directory_identifiers_in_transaction(&mut snap, &dir_pw_user)
            .await
            .unwrap(),
        StoredDirectoryIdentifiers {
            user_name: Some("Dir.Pw@Example.test".into()),
            external_id: Some("ext-dir-pw".into()),
        }
    );
    snap.commit().await.unwrap();

    assert!(matches!(
        open.resolve_login(oidc_login(
            "sub-after-dir-join",
            Some("After"),
            Some("after@example.test"),
            Some(true),
            120,
        ))
        .await
        .unwrap(),
        LoginResolution::Completed(LoginProvisioning::Provisioned(id)) if id != dir_pw_user
    ));
}
