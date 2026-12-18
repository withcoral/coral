//! Directory-first sign-in matching, live feature pausing, profile lock
//! preservation, and unused Credential Link retirement on join (ADR 0045,
//! ADR 0049).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use coral_db::UnixNanos;
use coral_test_support::{TestDatabase, change};
use coral_workspace::{
    AuthenticatedUser, DirectoryProvisioning, DirectoryUserProfile, EmailAdmission, IfMatch,
    OrganizationModule, OrganizationRole, RequestId, TraceId, VerifiedUserProfile,
    WorkspaceDisplayName, WorkspaceModule, WorkspaceRole,
};
use sea_query::{Alias, Expr, ExprTrait as _, Query};

use crate::credential_links::{self, CredentialLinkEligibility, CredentialLinkError};
use crate::sign_in_credentials::{self, NewPassword, PasswordCheck, PasswordHash};
use crate::tests::{provisioned, remove_organization_member};
use crate::{
    DirectoryIdentifierKind, LoginAdmission, LoginProvisioning, LoginResolution,
    SignInCredentialJoin, StoredUpstreamIdentifiers, UserDirectory, UserId, UserIdentifier,
    UserIdentifierKind, VerifiedLogin,
};

const ISSUER: &str = "https://idp.example.test";
const PASSWORD: &str = "correct horse battery";

fn trace(ch: char) -> TraceId {
    TraceId::parse(&ch.to_string().repeat(32)).unwrap()
}

fn oidc_login<'a>(
    subject: &'a str,
    name: Option<&'a str>,
    email: Option<&'a str>,
    email_verified: Option<bool>,
    at: i64,
) -> VerifiedLogin<'a> {
    VerifiedLogin::oidc(ISSUER, subject, name, UnixNanos::new(at))
        .with_profile(VerifiedUserProfile::new(name, email, email_verified, None))
}

fn name_id_login<'a>(
    name_id: &'a str,
    name: Option<&'a str>,
    email: Option<&'a str>,
    at: i64,
) -> VerifiedLogin<'a> {
    VerifiedLogin::name_id(name_id, name, UnixNanos::new(at))
        .with_profile(VerifiedUserProfile::new(name, email, None, None))
}

type UserSnapshotRow = (String, Option<String>, Option<String>, Option<String>, i64);
type ProfileSnapshotRow = (
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);

#[derive(Debug, PartialEq, Eq)]
struct DbSnapshot {
    users: Vec<UserSnapshotRow>,
    identifiers: Vec<(String, String, Option<String>, String)>,
    profiles: Vec<ProfileSnapshotRow>,
    memberships: Vec<(String, String, i64, i64, i64)>,
    credentials: Vec<(String, i64)>,
    credential_links: Vec<(String, i64)>,
}

async fn db_snapshot(fixture: &TestDatabase) -> DbSnapshot {
    let db = fixture.database();
    let users = db
        .fetch_all(
            Query::select()
                .columns(
                    [
                        "user_id",
                        "issuer",
                        "subject",
                        "display_name",
                        "last_login_at_unix_nanos",
                    ]
                    .map(Alias::new),
                )
                .from(Alias::new("users"))
                .order_by(Alias::new("user_id"), sea_query::Order::Asc)
                .to_owned(),
        )
        .await
        .unwrap();
    let identifiers = db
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
    let profiles = db
        .fetch_all(
            Query::select()
                .columns(["user_id", "name", "given_name", "family_name", "email"].map(Alias::new))
                .from(Alias::new("user_profiles"))
                .order_by(Alias::new("user_id"), sea_query::Order::Asc)
                .to_owned(),
        )
        .await
        .unwrap();
    let memberships = db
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
    let credentials = db
        .fetch_all(
            Query::select()
                .columns(["user_id", "set_at_unix_nanos"].map(Alias::new))
                .from(Alias::new("sign_in_credentials"))
                .order_by(Alias::new("user_id"), sea_query::Order::Asc)
                .to_owned(),
        )
        .await
        .unwrap();
    let credential_links = db
        .fetch_all(
            Query::select()
                .columns(["user_id", "expires_at_unix_nanos"].map(Alias::new))
                .from(Alias::new("credential_links"))
                .order_by(Alias::new("user_id"), sea_query::Order::Asc)
                .to_owned(),
        )
        .await
        .unwrap();
    DbSnapshot {
        users,
        identifiers,
        profiles,
        memberships,
        credentials,
        credential_links,
    }
}

struct Harness {
    fixture: TestDatabase,
    owner: AuthenticatedUser,
    workspace_id: coral_workspace::WorkspaceId,
    hash: PasswordHash,
}

impl Harness {
    async fn new() -> Self {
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

    #[expect(
        clippy::too_many_arguments,
        reason = "test fixture helper configuring each pre-seeded Directory User dimension"
    )]
    async fn seed_directory_user(
        &self,
        user_name: &str,
        external_id: Option<&str>,
        email: &str,
        active: bool,
        with_credential: bool,
        with_link: bool,
        at: i64,
    ) -> (UserId, Option<String>) {
        let db = self.fixture.database();
        let mut tx = db.begin().await.unwrap();
        OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
            .await
            .unwrap();
        let user_id = UserDirectory::create_preprovisioned_user_in_transaction(
            &mut tx,
            Some("Directory Ada"),
            UnixNanos::new(at),
        )
        .await
        .unwrap();
        OrganizationModule::create_or_readd_directory_member_in_transaction(
            &mut tx,
            &user_id,
            active,
            UnixNanos::new(at),
            &trace('a'),
        )
        .await
        .unwrap();
        let profile =
            DirectoryUserProfile::parse(None, Some("Ada"), Some("Lovelace"), Some(email)).unwrap();
        OrganizationModule::write_directory_profile_in_transaction(&mut tx, &user_id, &profile)
            .await
            .unwrap();
        UserDirectory::set_directory_identifier_in_transaction(
            &mut tx,
            &user_id,
            DirectoryIdentifierKind::UserName,
            user_name,
            UnixNanos::new(at),
        )
        .await
        .unwrap();
        if let Some(ext) = external_id {
            UserDirectory::set_directory_identifier_in_transaction(
                &mut tx,
                &user_id,
                DirectoryIdentifierKind::ExternalId,
                ext,
                UnixNanos::new(at),
            )
            .await
            .unwrap();
        }
        if with_credential {
            sign_in_credentials::set_in_transaction(
                &mut tx,
                &user_id,
                &self.hash,
                UnixNanos::new(at + 1),
            )
            .await
            .unwrap();
        }
        tx.commit().await.unwrap();

        if active {
            WorkspaceModule::new(db.clone())
                .grant_membership_by_email(
                    &change(self.owner.clone(), at + 2, 'b'),
                    &RequestId::generate(),
                    &self.workspace_id,
                    email,
                    WorkspaceRole::Member,
                )
                .await
                .unwrap();
        }
        let link = if with_link {
            Some(
                credential_links::create(&db, &self.owner, &user_id, UnixNanos::new(at + 3))
                    .await
                    .unwrap()
                    .value
                    .expose()
                    .to_owned(),
            )
        } else {
            None
        };
        (user_id, link)
    }

    async fn read_profile(&self, user_id: &UserId) -> coral_workspace::UserProfile {
        let db = self.fixture.database();
        let mut snap = db.begin_read_snapshot().await.unwrap();
        let profile =
            OrganizationModule::read_current_member_profile_in_transaction(&mut snap, user_id)
                .await
                .unwrap();
        snap.commit().await.unwrap();
        profile
    }

    async fn read_upstream_ids(&self, user_id: &UserId) -> StoredUpstreamIdentifiers {
        let db = self.fixture.database();
        let mut snap = db.begin_read_snapshot().await.unwrap();
        let ids = UserDirectory::upstream_identifiers_in_transaction(&mut snap, user_id)
            .await
            .unwrap();
        snap.commit().await.unwrap();
        ids
    }
}

#[derive(Clone, Copy)]
enum SignInProtocol {
    Oidc,
    NameId,
}

// Catches: Directory-first sign-in failing to match exact `directory_user_name`
// or `directory_external_id`, leaving `Sign-in Credential` or unused
// `Credential Link` behind on join, overwriting a Directory-controlled profile
// on join or later sign-in, or refusing under `LoginAdmission::Invited`.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "table test covering OIDC/SAML x UserName/ExternalId Directory-first join cases"
)]
async fn directory_first_exact_match_joins_retires_credentials_and_preserves_profile() {
    let h = Harness::new().await;
    let db = h.fixture.database();

    for (idx, protocol, link_by, user_name, external_id, incoming_id, email) in [
        (
            0_i64,
            SignInProtocol::Oidc,
            DirectoryIdentifierKind::UserName,
            "ada.oidc@example.test",
            Some("ext-ada-oidc"),
            "ada.oidc@example.test",
            "ada.oidc@example.test",
        ),
        (
            1,
            SignInProtocol::NameId,
            DirectoryIdentifierKind::UserName,
            "ada.saml@example.test",
            Some("ext-ada-saml"),
            "ada.saml@example.test",
            "ada.saml@example.test",
        ),
        (
            2,
            SignInProtocol::Oidc,
            DirectoryIdentifierKind::ExternalId,
            "grace.oidc@example.test",
            Some("ext-grace-oidc"),
            "ext-grace-oidc",
            "grace.oidc@example.test",
        ),
        (
            3,
            SignInProtocol::NameId,
            DirectoryIdentifierKind::ExternalId,
            "grace.saml@example.test",
            Some("ext-grace-saml"),
            "ext-grace-saml",
            "grace.saml@example.test",
        ),
    ] {
        let base_at = 100 + idx * 50;
        let (user_id, link) = h
            .seed_directory_user(user_name, external_id, email, true, true, true, base_at)
            .await;
        let link = link.unwrap();
        let directory = UserDirectory::new(db.clone())
            .with_login_admission(LoginAdmission::Invited)
            .with_directory_join(link_by, Arc::new(|| true));

        let make_login =
            |at: i64, claim_name: &'static str, claim_email: &'static str| match protocol {
                SignInProtocol::Oidc => oidc_login(
                    incoming_id,
                    Some(claim_name),
                    Some(claim_email),
                    Some(true),
                    at,
                ),
                SignInProtocol::NameId => {
                    name_id_login(incoming_id, Some(claim_name), Some(claim_email), at)
                }
            };

        assert_eq!(
            directory
                .resolve_login(make_login(base_at + 10, "IdP Override", "idp@example.test"))
                .await
                .unwrap(),
            LoginResolution::Completed(LoginProvisioning::Provisioned(user_id.clone())),
            "case {idx}: exact Directory match must join without password proof"
        );

        assert_eq!(
            sign_in_credentials::check(&db, &user_id, PASSWORD)
                .await
                .unwrap(),
            PasswordCheck::NoCredential,
            "case {idx}: Sign-in Credential must retire on Directory join"
        );
        assert!(
            matches!(
                credential_links::inspect(
                    &db,
                    &link,
                    CredentialLinkEligibility::AnyMember,
                    UnixNanos::new(base_at + 11),
                )
                .await,
                Err(CredentialLinkError::InvalidLink)
            ),
            "case {idx}: unused Credential Link must retire on Directory join"
        );

        let ids = h.read_upstream_ids(&user_id).await;
        match protocol {
            SignInProtocol::Oidc => {
                assert_eq!(ids.idp_iss.as_deref(), Some(ISSUER));
                assert_eq!(ids.idp_sub.as_deref(), Some(incoming_id));
                assert_eq!(ids.name_id, None);
            }
            SignInProtocol::NameId => {
                assert_eq!(ids.idp_iss, None);
                assert_eq!(ids.idp_sub, None);
                assert_eq!(ids.name_id.as_deref(), Some(incoming_id));
            }
        }

        let profile = h.read_profile(&user_id).await;
        assert_eq!(profile.name.as_deref(), Some("Ada Lovelace"));
        assert_eq!(profile.given_name.as_deref(), Some("Ada"));
        assert_eq!(profile.family_name.as_deref(), Some("Lovelace"));
        assert_eq!(profile.email.as_deref(), Some(email));

        // Subsequent sign-in resolves through Step 1 and still keeps the
        // Directory-controlled profile intact while provisioning is configured.
        assert_eq!(
            directory
                .resolve_login(make_login(
                    base_at + 20,
                    "Later IdP Name",
                    "later@example.test"
                ))
                .await
                .unwrap(),
            LoginResolution::Completed(LoginProvisioning::Provisioned(user_id.clone())),
        );
        assert_eq!(h.read_profile(&user_id).await, profile);
    }
}

// Catches: case/spelling difference on `directory_user_name` falling through to
// verified-email join, password-join pause, or open admission instead of
// refusing with `DirectoryJoinConflict` and zero writes.
#[tokio::test]
async fn directory_user_name_case_mismatch_refuses_without_falling_through() {
    let h = Harness::new().await;
    let db = h.fixture.database();

    for (idx, stored_user_name, incoming_id, email) in [
        (
            0_i64,
            "Alice@Example.test",
            "alice@example.test",
            "alice@example.test",
        ),
        (
            1,
            "Müller@example.test",
            "müller@example.test",
            "muller@example.test",
        ),
    ] {
        let base_at = 200 + idx * 40;
        let (_user_id, _link) = h
            .seed_directory_user(stored_user_name, None, email, true, true, true, base_at)
            .await;

        let directory = UserDirectory::new(db.clone())
            .with_login_admission(LoginAdmission::Open)
            .with_trusted_provider_emails(true)
            .with_directory_join(DirectoryIdentifierKind::UserName, Arc::new(|| true));

        let before = db_snapshot(&h.fixture).await;
        assert_eq!(
            directory
                .resolve_login(oidc_login(
                    incoming_id,
                    Some("Mismatch"),
                    Some(email),
                    Some(true),
                    base_at + 10,
                ))
                .await
                .unwrap(),
            LoginResolution::Completed(LoginProvisioning::DirectoryJoinConflict),
            "case {idx}: OIDC resolve_login must refuse case mismatch"
        );
        assert_eq!(
            directory
                .provision_login(name_id_login(
                    incoming_id,
                    Some("Mismatch"),
                    Some(email),
                    base_at + 11,
                ))
                .await
                .unwrap(),
            LoginProvisioning::DirectoryJoinConflict,
            "case {idx}: SAML provision_login must refuse case mismatch"
        );
        assert_eq!(
            db_snapshot(&h.fixture).await,
            before,
            "case {idx}: refusal must write nothing"
        );
    }
}

// Catches: Directory-first match linking a second sign-in identifier of the
// same protocol or ignoring OIDC issuer affinity, OR wrongly blocking a
// cross-protocol switch (OIDC <-> SAML) onto the same Directory-managed User.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "covers same-kind refusal, cross-protocol migration, and legacy issuer mismatch"
)]
async fn directory_match_refuses_same_kind_or_issuer_conflict_but_allows_protocol_switch() {
    let h = Harness::new().await;
    let db = h.fixture.database();

    let (oidc_user, _) = h
        .seed_directory_user(
            "carol@example.test",
            Some("ext-carol"),
            "carol@example.test",
            true,
            false,
            false,
            300,
        )
        .await;
    let mut tx = db.begin().await.unwrap();
    UserDirectory::bind_upstream_identity_in_transaction(
        &mut tx,
        &oidc_user,
        crate::UpstreamIdentity::Oidc {
            issuer: ISSUER,
            subject: "carol-original-sub",
        },
        None,
        UnixNanos::new(305),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let by_name = UserDirectory::new(db.clone())
        .with_login_admission(LoginAdmission::Open)
        .with_directory_join(DirectoryIdentifierKind::UserName, Arc::new(|| true));
    let before = db_snapshot(&h.fixture).await;
    // Different incoming OIDC Subject matching Carol's directory_user_name must
    // refuse without creating a duplicate User.
    assert_eq!(
        by_name
            .resolve_login(oidc_login(
                "carol@example.test",
                Some("Carol"),
                Some("carol@example.test"),
                Some(true),
                310,
            ))
            .await
            .unwrap(),
        LoginResolution::Completed(LoginProvisioning::DirectoryJoinConflict)
    );
    assert_eq!(db_snapshot(&h.fixture).await, before);

    // Switching sign-in protocol to SAML with NameID matching Carol's
    // directory_user_name links NameId onto Carol without disturbing her Subject.
    assert_eq!(
        by_name
            .resolve_login(name_id_login(
                "carol@example.test",
                Some("Carol SAML"),
                Some("carol-saml@example.test"),
                315,
            ))
            .await
            .unwrap(),
        LoginResolution::Completed(LoginProvisioning::Provisioned(oidc_user.clone()))
    );
    let ids = h.read_upstream_ids(&oidc_user).await;
    assert_eq!(ids.idp_sub.as_deref(), Some("carol-original-sub"));
    assert_eq!(ids.name_id.as_deref(), Some("carol@example.test"));

    // Now a different SAML NameID matching Carol's externalId must refuse with
    // DirectoryJoinConflict and zero writes.
    let by_ext = UserDirectory::new(db.clone())
        .with_login_admission(LoginAdmission::Open)
        .with_directory_join(DirectoryIdentifierKind::ExternalId, Arc::new(|| true));
    let before_saml_conflict = db_snapshot(&h.fixture).await;
    assert_eq!(
        by_ext
            .resolve_login(name_id_login("ext-carol", Some("Carol"), None, 320))
            .await
            .unwrap(),
        LoginResolution::Completed(LoginProvisioning::DirectoryJoinConflict)
    );
    assert_eq!(db_snapshot(&h.fixture).await, before_saml_conflict);

    // Legacy `users.(issuer, subject)` on a User that already holds a NameId
    // must refuse with `IssuerMismatch` if an OIDC login arrives under another
    // issuer matching `directory_external_id`.
    let (legacy_user, _) = h
        .seed_directory_user(
            "legacy@example.test",
            Some("ext-legacy"),
            "legacy@example.test",
            true,
            false,
            false,
            330,
        )
        .await;
    db.execute(
        Query::update()
            .table(Alias::new("users"))
            .values([
                (Alias::new("issuer"), Expr::val("https://other-idp.test")),
                (Alias::new("subject"), Expr::val("ext-legacy")),
            ])
            .and_where(Expr::col(Alias::new("user_id")).eq(legacy_user.as_str()))
            .to_owned(),
    )
    .await
    .unwrap();
    let mut tx = db.begin().await.unwrap();
    UserDirectory::bind_upstream_identity_in_transaction(
        &mut tx,
        &legacy_user,
        crate::UpstreamIdentity::NameId("legacy-nid"),
        None,
        UnixNanos::new(331),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let before_issuer_conflict = db_snapshot(&h.fixture).await;
    assert_eq!(
        by_ext
            .resolve_login(oidc_login("ext-legacy", None, None, None, 335))
            .await
            .unwrap(),
        LoginResolution::Completed(LoginProvisioning::IssuerMismatch)
    );
    assert_eq!(db_snapshot(&h.fixture).await, before_issuer_conflict);
}

// Catches: caching `is_enabled()` at startup, lifting Directory profile locks
// when the Enterprise Feature is temporarily disabled, or failing to retire
// unused Credential Links on password join.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end live is_enabled toggle, password-join fallback, and switch-off profile test"
)]
async fn disabled_enterprise_feature_pauses_directory_joins_while_keeping_profile_locks() {
    let h = Harness::new().await;
    let db = h.fixture.database();
    let enabled = Arc::new(AtomicBool::new(false));
    let enabled_check = Arc::clone(&enabled);

    let directory = UserDirectory::new(db.clone())
        .with_login_admission(LoginAdmission::Invited)
        .with_directory_join(
            DirectoryIdentifierKind::UserName,
            Arc::new(move || enabled_check.load(Ordering::SeqCst)),
        );

    let (no_pw_user, _) = h
        .seed_directory_user(
            "paused@example.test",
            None,
            "paused@example.test",
            true,
            false,
            false,
            400,
        )
        .await;

    // While disabled: Directory match is paused, so Invited refuses as NotInvited.
    let before = db_snapshot(&h.fixture).await;
    assert_eq!(
        directory
            .resolve_login(oidc_login(
                "paused@example.test",
                Some("IdP Name"),
                Some("paused@example.test"),
                Some(true),
                410,
            ))
            .await
            .unwrap(),
        LoginResolution::Completed(LoginProvisioning::NotInvited)
    );
    assert_eq!(db_snapshot(&h.fixture).await, before);

    // A Directory-managed Member with a Sign-in Credential + unused Credential
    // Link falls through to password-join while disabled, retires both
    // password and Credential Link, and STILL keeps their Directory profile.
    let (pw_user, pw_link) = h
        .seed_directory_user(
            "paused.pw@example.test",
            None,
            "paused.pw@example.test",
            true,
            true,
            true,
            420,
        )
        .await;
    let pw_link = pw_link.unwrap();
    assert_eq!(
        directory
            .resolve_login(oidc_login(
                "paused.pw@example.test",
                Some("IdP Override"),
                Some("other@example.test"),
                Some(true),
                430,
            ))
            .await
            .unwrap(),
        LoginResolution::UnjoinedSignInCredentialRemains
    );
    assert_eq!(
        directory
            .join_with_sign_in_credential(
                oidc_login(
                    "paused.pw@example.test",
                    Some("IdP Override"),
                    Some("other@example.test"),
                    Some(true),
                    431,
                ),
                &pw_user,
                "paused.pw@example.test",
            )
            .await
            .unwrap(),
        SignInCredentialJoin::Joined(pw_user.clone())
    );
    assert!(matches!(
        credential_links::inspect(
            &db,
            &pw_link,
            CredentialLinkEligibility::AnyMember,
            UnixNanos::new(432),
        )
        .await,
        Err(CredentialLinkError::InvalidLink)
    ));
    let locked_profile = h.read_profile(&pw_user).await;
    assert_eq!(locked_profile.name.as_deref(), Some("Ada Lovelace"));
    assert_eq!(
        locked_profile.email.as_deref(),
        Some("paused.pw@example.test")
    );

    // Flipping the feature live to enabled immediately resumes Directory joins
    // on the same UserDirectory instance.
    enabled.store(true, Ordering::SeqCst);
    assert_eq!(
        directory
            .resolve_login(oidc_login(
                "paused@example.test",
                Some("IdP Override"),
                Some("idp@example.test"),
                Some(true),
                440,
            ))
            .await
            .unwrap(),
        LoginResolution::Completed(LoginProvisioning::Provisioned(no_pw_user.clone()))
    );
    assert_eq!(
        h.read_profile(&no_pw_user).await.name.as_deref(),
        Some("Ada Lovelace")
    );

    // Explicit switch-off (`Unconfigured`) restores ordinary profile refreshes
    // and clears stale structured names.
    let unconfigured = UserDirectory::new(db.clone())
        .with_directory_provisioning(DirectoryProvisioning::Unconfigured);
    assert_eq!(
        unconfigured
            .provision_login(oidc_login(
                "paused@example.test",
                Some("Unconfigured Refresh"),
                Some("refreshed@example.test"),
                Some(true),
                450,
            ))
            .await
            .unwrap(),
        LoginProvisioning::Provisioned(no_pw_user.clone())
    );
    let refreshed = h.read_profile(&no_pw_user).await;
    assert_eq!(refreshed.name.as_deref(), Some("Unconfigured Refresh"));
    assert_eq!(refreshed.given_name, None);
    assert_eq!(refreshed.family_name, None);
    assert_eq!(refreshed.email.as_deref(), Some("refreshed@example.test"));
}

// Catches: linking a sign-in identifier onto a suspended Directory User
// (`removed = 0` or `removed = 1`), reviving a removed+suspended User, or
// failing to rejoin a removed non-suspended User onto their preserved ID.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "covers suspended current, removed+suspended, and removed non-suspended Directory Users"
)]
async fn suspended_directory_user_stays_unlinked_and_removed_active_user_rejoins() {
    let h = Harness::new().await;
    let db = h.fixture.database();
    let directory = UserDirectory::new(db.clone())
        .with_login_admission(LoginAdmission::Invited)
        .with_directory_join(DirectoryIdentifierKind::UserName, Arc::new(|| true));

    // Case 1: suspended current Member (`removed = 0, upstream_disabled = 1`).
    let (suspended_current, _) = h
        .seed_directory_user(
            "suspended.current@example.test",
            None,
            "suspended.current@example.test",
            false,
            true,
            true,
            500,
        )
        .await;
    let before_current = db_snapshot(&h.fixture).await;
    assert_eq!(
        directory
            .resolve_login(oidc_login(
                "suspended.current@example.test",
                Some("Suspended"),
                Some("suspended.current@example.test"),
                Some(true),
                510,
            ))
            .await
            .unwrap(),
        LoginResolution::Completed(LoginProvisioning::Disabled)
    );
    assert_eq!(
        db_snapshot(&h.fixture).await,
        before_current,
        "suspended current User must not link identifier or mutate rows"
    );
    assert_eq!(
        h.read_upstream_ids(&suspended_current).await,
        StoredUpstreamIdentifiers::default()
    );

    // Case 2: suspended AND Owner-removed Member (`removed = 1, upstream_disabled = 1`).
    let (suspended_removed, _) = h
        .seed_directory_user(
            "suspended.removed@example.test",
            None,
            "suspended.removed@example.test",
            false,
            false,
            false,
            520,
        )
        .await;
    remove_organization_member(
        db.clone(),
        &change(h.owner.clone(), 525, 'c'),
        &suspended_removed,
        &IfMatch::any(),
    )
    .await;
    let before_removed = db_snapshot(&h.fixture).await;
    assert_eq!(
        directory
            .resolve_login(name_id_login(
                "suspended.removed@example.test",
                Some("Suspended Removed"),
                Some("suspended.removed@example.test"),
                530,
            ))
            .await
            .unwrap(),
        LoginResolution::Completed(LoginProvisioning::Disabled)
    );
    assert_eq!(
        db_snapshot(&h.fixture).await,
        before_removed,
        "removed+suspended User must remain removed with no linked identifier"
    );

    // Case 3: Owner-removed while non-suspended (`removed = 1, upstream_disabled = 0`,
    // e.g. removed while Directory provisioning was previously off).
    let (removed_active, _) = h
        .seed_directory_user(
            "removed.active@example.test",
            None,
            "removed.active@example.test",
            true,
            false,
            false,
            540,
        )
        .await;
    remove_organization_member(
        db.clone(),
        &change(h.owner.clone(), 545, 'd'),
        &removed_active,
        &IfMatch::any(),
    )
    .await;
    assert_eq!(
        directory
            .resolve_login(oidc_login(
                "removed.active@example.test",
                Some("IdP Override"),
                Some("idp@example.test"),
                Some(true),
                550,
            ))
            .await
            .unwrap(),
        LoginResolution::Completed(LoginProvisioning::Provisioned(removed_active.clone()))
    );
    let rejoined_authority = OrganizationModule::new(db.clone())
        .resolve_user_authority(&removed_active)
        .await
        .unwrap();
    assert_eq!(
        rejoined_authority.organization_role(),
        Some(OrganizationRole::Member)
    );
    assert_eq!(
        h.read_upstream_ids(&removed_active)
            .await
            .idp_sub
            .as_deref(),
        Some("removed.active@example.test")
    );
    assert_eq!(
        h.read_profile(&removed_active).await.name.as_deref(),
        Some("Ada Lovelace")
    );
}

// Catches: verified-email join leaving an unused Credential Link live (ADR 0045).
#[tokio::test]
async fn verified_email_join_retires_unused_credential_link() {
    let h = Harness::new().await;
    let db = h.fixture.database();
    let directory = UserDirectory::new(db.clone()).with_login_admission(LoginAdmission::Invited);

    let invited = directory
        .create_from_email(
            &change(h.owner.clone(), 600, 'e'),
            &RequestId::generate(),
            "invited.link@example.test",
            EmailAdmission::On,
        )
        .await
        .unwrap()
        .membership
        .user_id()
        .clone();
    let link = credential_links::create(&db, &h.owner, &invited, UnixNanos::new(605))
        .await
        .unwrap()
        .value
        .expose()
        .to_owned();

    assert_eq!(
        directory
            .resolve_login(oidc_login(
                "invited-sub",
                Some("Invited"),
                Some("invited.link@example.test"),
                Some(true),
                610,
            ))
            .await
            .unwrap(),
        LoginResolution::Completed(LoginProvisioning::Provisioned(invited))
    );
    assert!(matches!(
        credential_links::inspect(
            &db,
            &link,
            CredentialLinkEligibility::AnyMember,
            UnixNanos::new(611),
        )
        .await,
        Err(CredentialLinkError::InvalidLink)
    ));
}
