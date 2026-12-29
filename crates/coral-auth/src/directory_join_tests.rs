//! Directory-first sign-in matching, live feature pausing, profile lock
//! preservation, and unused Credential Link retirement on join (ADR 0045,
//! ADR 0049).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use coral_db::UnixNanos;
use coral_test_support::{change, trace};
use coral_workspace::{
    DirectoryProvisioning, DirectoryUserProfile, EmailAdmission, IfMatch, OrganizationModule,
    OrganizationRole, RequestId, WorkspaceModule, WorkspaceRole,
};

use crate::credential_links::{self, CredentialLinkEligibility, CredentialLinkError};
use crate::join_on_sign_in_tests::{
    Harness, ISSUER, PASSWORD, db_snapshot, name_id_login, oidc_login,
};
use crate::sign_in_credentials::{self, PasswordCheck};
use crate::tests::remove_organization_member;
use crate::{
    DirectoryIdentifierKind, DirectoryJoinConflict, LoginAdmission, LoginProvisioning,
    LoginResolution, SignInCredentialJoin, StoredUpstreamIdentifiers, UserDirectory, UserId,
    UserIdentifier, UserIdentifierKind,
};

struct SeedDir<'a> {
    user_name: &'a str,
    external_id: Option<&'a str>,
    email: &'a str,
    active: bool,
    with_credential: bool,
    with_link: bool,
    at: i64,
}

impl<'a> SeedDir<'a> {
    const fn active(user_name: &'a str, at: i64) -> Self {
        Self {
            user_name,
            external_id: None,
            email: user_name,
            active: true,
            with_credential: false,
            with_link: false,
            at,
        }
    }
}

struct DirectoryHarness(Harness);

impl std::ops::Deref for DirectoryHarness {
    type Target = Harness;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DirectoryHarness {
    async fn new() -> Self {
        Self(Harness::new().await)
    }

    async fn seed_directory_user(&self, spec: SeedDir<'_>) -> (UserId, Option<String>) {
        let db = self.fixture.database();
        let mut tx = db.begin().await.unwrap();
        OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
            .await
            .unwrap();
        let user_id = UserDirectory::create_preprovisioned_user_in_transaction(
            &mut tx,
            Some("Directory Ada"),
            UnixNanos::new(spec.at),
        )
        .await
        .unwrap();
        OrganizationModule::create_or_readd_directory_member_in_transaction(
            &mut tx,
            &user_id,
            spec.active,
            UnixNanos::new(spec.at),
            &trace('a'),
        )
        .await
        .unwrap();
        let profile =
            DirectoryUserProfile::parse(None, Some("Ada"), Some("Lovelace"), Some(spec.email))
                .unwrap();
        OrganizationModule::write_directory_profile_in_transaction(&mut tx, &user_id, &profile)
            .await
            .unwrap();
        UserDirectory::set_directory_identifier_in_transaction(
            &mut tx,
            &user_id,
            DirectoryIdentifierKind::UserName,
            spec.user_name,
            UnixNanos::new(spec.at),
        )
        .await
        .unwrap();
        if let Some(ext) = spec.external_id {
            UserDirectory::set_directory_identifier_in_transaction(
                &mut tx,
                &user_id,
                DirectoryIdentifierKind::ExternalId,
                ext,
                UnixNanos::new(spec.at),
            )
            .await
            .unwrap();
        }
        if spec.with_credential {
            sign_in_credentials::set_in_transaction(
                &mut tx,
                &user_id,
                &self.hash,
                UnixNanos::new(spec.at + 1),
            )
            .await
            .unwrap();
        }
        tx.commit().await.unwrap();

        if spec.active {
            WorkspaceModule::new(db.clone())
                .grant_membership_by_email(
                    &change(self.owner.clone(), spec.at + 2, 'b'),
                    &RequestId::generate(),
                    &self.workspace_id,
                    spec.email,
                    WorkspaceRole::Member,
                )
                .await
                .unwrap();
        }
        let link = if spec.with_link {
            Some(
                credential_links::create(&db, &self.owner, &user_id, UnixNanos::new(spec.at + 3))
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

    async fn seed_active(&self, user_name: &str, external_id: Option<&str>, at: i64) -> UserId {
        self.seed_directory_user(SeedDir {
            external_id,
            ..SeedDir::active(user_name, at)
        })
        .await
        .0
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

    async fn remove_member(&self, user_id: &UserId, at: i64, fill: char) {
        let db = self.fixture.database();
        remove_organization_member(
            db,
            &change(self.owner.clone(), at, fill),
            user_id,
            &IfMatch::any(),
        )
        .await;
    }

    async fn assert_link_invalid(&self, link: &str, at: i64) {
        let db = self.fixture.database();
        assert!(matches!(
            credential_links::inspect(
                &db,
                link,
                CredentialLinkEligibility::AnyMember,
                UnixNanos::new(at)
            )
            .await,
            Err(CredentialLinkError::InvalidLink)
        ));
    }

    async fn bind_upstream(&self, user_id: &UserId, id: crate::UpstreamIdentity<'_>, at: i64) {
        let db = self.fixture.database();
        let mut tx = db.begin().await.unwrap();
        UserDirectory::bind_upstream_identity_in_transaction(
            &mut tx,
            user_id,
            id,
            None,
            UnixNanos::new(at),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }

    async fn assert_provisioned(
        &self,
        dir: &UserDirectory,
        login: crate::VerifiedLogin<'_>,
        expected: &UserId,
    ) {
        assert_eq!(
            dir.resolve_login(login).await.unwrap(),
            LoginResolution::Completed(LoginProvisioning::Provisioned(expected.clone()))
        );
    }

    async fn assert_refused_zero_writes(
        &self,
        dir: &UserDirectory,
        login: crate::VerifiedLogin<'_>,
        expected: LoginProvisioning,
    ) {
        let before = db_snapshot(&self.fixture).await;
        assert_eq!(
            dir.resolve_login(login).await.unwrap(),
            LoginResolution::Completed(expected)
        );
        assert_eq!(db_snapshot(&self.fixture).await, before);
    }

    async fn assert_conflict_both_protocols(
        &self,
        dir: &UserDirectory,
        incoming_id: &str,
        email: &str,
        at: i64,
        expected: DirectoryJoinConflict,
    ) {
        let before = db_snapshot(&self.fixture).await;
        assert_eq!(
            dir.resolve_login(oidc_login(
                incoming_id,
                Some("Mismatch"),
                Some(email),
                Some(true),
                at
            ))
            .await
            .unwrap(),
            LoginResolution::Completed(LoginProvisioning::DirectoryJoinConflict(expected.clone())),
        );
        assert_eq!(
            dir.provision_login(name_id_login(
                incoming_id,
                Some("Mismatch"),
                Some(email),
                at + 1
            ))
            .await
            .unwrap(),
            LoginProvisioning::DirectoryJoinConflict(expected),
        );
        assert_eq!(db_snapshot(&self.fixture).await, before);
    }
}

fn oidc_override(sub: &'static str, email: &'static str, at: i64) -> crate::VerifiedLogin<'static> {
    oidc_login(sub, Some("IdP Override"), Some(email), Some(true), at)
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
async fn directory_first_exact_match_joins_retires_credentials_and_preserves_profile() {
    let h = DirectoryHarness::new().await;
    let db = h.fixture.database();

    for (idx, protocol, link_by, user_name, external_id, incoming_id) in [
        (
            0_i64,
            SignInProtocol::Oidc,
            DirectoryIdentifierKind::UserName,
            "ada.oidc@example.test",
            Some("ext-ada-oidc"),
            "ada.oidc@example.test",
        ),
        (
            1,
            SignInProtocol::NameId,
            DirectoryIdentifierKind::UserName,
            "ada.nameid@example.test",
            Some("ext-ada-nameid"),
            "ada.nameid@example.test",
        ),
        (
            2,
            SignInProtocol::Oidc,
            DirectoryIdentifierKind::ExternalId,
            "grace.oidc@example.test",
            Some("ext-grace-oidc"),
            "ext-grace-oidc",
        ),
        (
            3,
            SignInProtocol::NameId,
            DirectoryIdentifierKind::ExternalId,
            "grace.nameid@example.test",
            Some("ext-grace-nameid"),
            "ext-grace-nameid",
        ),
    ] {
        let email = user_name;
        let base_at = 100 + idx * 50;
        let (user_id, link) = h
            .seed_directory_user(SeedDir {
                external_id,
                email,
                with_credential: true,
                with_link: true,
                ..SeedDir::active(user_name, base_at)
            })
            .await;
        let link = link.unwrap();
        let directory = UserDirectory::new(db.clone())
            .with_login_admission(LoginAdmission::Invited)
            .with_directory_join(link_by, Arc::new(|| true));

        let make_login = |at: i64, name: &'static str, mail: &'static str| match protocol {
            SignInProtocol::Oidc => oidc_login(incoming_id, Some(name), Some(mail), Some(true), at),
            SignInProtocol::NameId => name_id_login(incoming_id, Some(name), Some(mail), at),
        };

        h.assert_provisioned(
            &directory,
            make_login(base_at + 10, "IdP Override", "idp@example.test"),
            &user_id,
        )
        .await;
        assert_eq!(
            sign_in_credentials::check(&db, &user_id, PASSWORD)
                .await
                .unwrap(),
            PasswordCheck::NoCredential,
            "case {idx}: Sign-in Credential must retire on Directory join"
        );
        h.assert_link_invalid(&link, base_at + 11).await;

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

        // Subsequent sign-in resolves through Step 1 and keeps the Directory profile.
        h.assert_provisioned(
            &directory,
            make_login(base_at + 20, "Later IdP Name", "later@example.test"),
            &user_id,
        )
        .await;
        assert_eq!(h.read_profile(&user_id).await, profile);
    }
}

// Catches: case/spelling difference on `directory_user_name` falling through to
// verified-email join, password-join pause, or open admission instead of
// refusing with `DirectoryJoinConflict` and zero writes.
#[tokio::test]
async fn directory_user_name_case_mismatch_refuses_without_falling_through() {
    let h = DirectoryHarness::new().await;
    let db = h.fixture.database();

    let directory = UserDirectory::new(db.clone())
        .with_login_admission(LoginAdmission::Open)
        .with_trusted_provider_emails(true)
        .with_directory_join(DirectoryIdentifierKind::UserName, Arc::new(|| true));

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
        let (user_id, _) = h
            .seed_directory_user(SeedDir {
                email,
                with_credential: true,
                with_link: true,
                ..SeedDir::active(stored_user_name, base_at)
            })
            .await;
        h.assert_conflict_both_protocols(
            &directory,
            incoming_id,
            email,
            base_at + 10,
            DirectoryJoinConflict::UserNameCaseMismatch(user_id),
        )
        .await;
    }
}

// Catches: `directory_external_id` case/spelling differences (including Unicode
// and Kelvin sign `K` -> `k`) or a second case-equivalent candidate falling
// through to verified-email join, password join, or open admission instead of
// refusing with `DirectoryJoinConflict` and zero writes.
#[tokio::test]
async fn directory_external_id_case_mismatch_and_second_candidate_refuse_without_falling_through() {
    let h = DirectoryHarness::new().await;
    let db = h.fixture.database();

    let by_ext = UserDirectory::new(db.clone())
        .with_login_admission(LoginAdmission::Open)
        .with_trusted_provider_emails(true)
        .with_directory_join(DirectoryIdentifierKind::ExternalId, Arc::new(|| true));

    for (idx, user_name, stored_ext, incoming_id) in [
        (
            0_i64,
            "ext-ascii@example.test",
            "Ext-Ascii-1",
            "ext-ascii-1",
        ),
        (1, "ext-unicode@example.test", "Åsa-Ext-1", "åsa-ext-1"),
        (2, "ext-kelvin@example.test", "k-ext-1", "\u{212A}-ext-1"),
    ] {
        let base_at = 260 + idx * 10;
        let (user_id, _) = h
            .seed_directory_user(SeedDir {
                external_id: Some(stored_ext),
                with_credential: true,
                with_link: true,
                ..SeedDir::active(user_name, base_at)
            })
            .await;
        h.assert_conflict_both_protocols(
            &by_ext,
            incoming_id,
            user_name,
            base_at + 1,
            DirectoryJoinConflict::ExternalIdCaseMismatch(user_id),
        )
        .await;
    }

    // Two Users holding case-equivalent `directory_external_id` values
    // (`"Ext-Dup"` and `"ext-dup"`): even an exact byte-for-byte incoming
    // `"Ext-Dup"` must refuse with `AmbiguousExternalId` and zero writes.
    for (at, email, ext) in [
        (290, "dup.a@example.test", "Ext-Dup"),
        (291, "dup.b@example.test", "ext-dup"),
    ] {
        let _ = h
            .seed_directory_user(SeedDir {
                external_id: Some(ext),
                with_credential: true,
                ..SeedDir::active(email, at)
            })
            .await;
    }
    h.assert_conflict_both_protocols(
        &by_ext,
        "Ext-Dup",
        "dup.a@example.test",
        295,
        DirectoryJoinConflict::AmbiguousExternalId,
    )
    .await;
}

// Catches: Directory-first match linking a second sign-in identifier of the
// same protocol or ignoring OIDC issuer affinity, OR wrongly blocking a
// cross-protocol switch (Subject <-> NameId) onto the same Directory-managed User.
#[tokio::test]
async fn directory_match_refuses_same_kind_or_issuer_conflict_but_allows_protocol_switch() {
    let h = DirectoryHarness::new().await;
    let db = h.fixture.database();

    let oidc_user = h
        .seed_active("carol@example.test", Some("ext-carol"), 300)
        .await;
    h.bind_upstream(
        &oidc_user,
        crate::UpstreamIdentity::Oidc {
            issuer: ISSUER,
            subject: "carol-original-sub",
        },
        305,
    )
    .await;

    let by_name = UserDirectory::new(db.clone())
        .with_login_admission(LoginAdmission::Open)
        .with_directory_join(DirectoryIdentifierKind::UserName, Arc::new(|| true));
    // Different incoming OIDC Subject matching Carol's directory_user_name must refuse.
    h.assert_refused_zero_writes(
        &by_name,
        oidc_override("carol@example.test", "carol@example.test", 310),
        LoginProvisioning::DirectoryJoinConflict(DirectoryJoinConflict::ExistingSignInIdentifier(
            oidc_user.clone(),
        )),
    )
    .await;

    // Switching sign-in kind to NameId links NameId without disturbing Subject.
    h.assert_provisioned(
        &by_name,
        name_id_login(
            "carol@example.test",
            Some("Carol NameId"),
            Some("carol-nameid@example.test"),
            315,
        ),
        &oidc_user,
    )
    .await;
    let ids = h.read_upstream_ids(&oidc_user).await;
    assert_eq!(ids.idp_sub.as_deref(), Some("carol-original-sub"));
    assert_eq!(ids.name_id.as_deref(), Some("carol@example.test"));

    // Different NameId matching Carol's externalId must refuse with ExistingSignInIdentifier.
    let by_ext = UserDirectory::new(db.clone())
        .with_login_admission(LoginAdmission::Open)
        .with_directory_join(DirectoryIdentifierKind::ExternalId, Arc::new(|| true));
    h.assert_refused_zero_writes(
        &by_ext,
        name_id_login("ext-carol", Some("Carol"), None, 320),
        LoginProvisioning::DirectoryJoinConflict(DirectoryJoinConflict::ExistingSignInIdentifier(
            oidc_user,
        )),
    )
    .await;

    // Legacy `users.(issuer, subject)` on a User holding NameId: issuer mismatch ->
    // `IssuerMismatch`; different subject -> `ConflictingUpstreamSubject`.
    let legacy_user = h
        .seed_active("legacy@example.test", Some("ext-legacy"), 330)
        .await;
    h.fixture
        .execute_fixture_sql(&format!(
            "UPDATE users SET issuer = 'https://other-idp.test', subject = 'ext-legacy' \
             WHERE user_id = '{}'",
            legacy_user.as_str()
        ))
        .await
        .unwrap();
    h.bind_upstream(
        &legacy_user,
        crate::UpstreamIdentity::NameId("legacy-nid"),
        331,
    )
    .await;

    h.assert_refused_zero_writes(
        &by_ext,
        oidc_login("ext-legacy", None, None, None, 335),
        LoginProvisioning::IssuerMismatch,
    )
    .await;
    h.assert_refused_zero_writes(
        &by_name,
        oidc_login("legacy@example.test", None, None, None, 336),
        LoginProvisioning::DirectoryJoinConflict(
            DirectoryJoinConflict::ConflictingUpstreamSubject(legacy_user),
        ),
    )
    .await;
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
    let h = DirectoryHarness::new().await;
    let db = h.fixture.database();
    let enabled = Arc::new(AtomicBool::new(false));
    let enabled_check = Arc::clone(&enabled);

    let directory = UserDirectory::new(db.clone())
        .with_login_admission(LoginAdmission::Invited)
        .with_directory_join(
            DirectoryIdentifierKind::UserName,
            Arc::new(move || enabled_check.load(Ordering::SeqCst)),
        );

    let no_pw_user = h.seed_active("paused@example.test", None, 400).await;

    // While disabled: Directory match is paused, so Invited refuses as NotInvited.
    h.assert_refused_zero_writes(
        &directory,
        oidc_override("paused@example.test", "paused@example.test", 410),
        LoginProvisioning::NotInvited,
    )
    .await;

    // A Directory-managed Member with a Sign-in Credential + unused Credential
    // Link falls through to password-join while disabled, retires both
    // password and Credential Link, and STILL keeps their Directory profile.
    let (pw_user, pw_link) = h
        .seed_directory_user(SeedDir {
            with_credential: true,
            with_link: true,
            ..SeedDir::active("paused.pw@example.test", 420)
        })
        .await;
    let pw_link = pw_link.unwrap();
    assert_eq!(
        directory
            .resolve_login(oidc_override(
                "paused.pw@example.test",
                "other@example.test",
                430
            ))
            .await
            .unwrap(),
        LoginResolution::UnjoinedSignInCredentialRemains
    );
    assert_eq!(
        directory
            .join_with_sign_in_credential(
                oidc_override("paused.pw@example.test", "other@example.test", 431),
                &pw_user,
                "paused.pw@example.test",
            )
            .await
            .unwrap(),
        SignInCredentialJoin::Joined(pw_user.clone())
    );
    assert_eq!(
        sign_in_credentials::check(&db, &pw_user, PASSWORD)
            .await
            .unwrap(),
        PasswordCheck::NoCredential
    );
    h.assert_link_invalid(&pw_link, 432).await;
    let locked_profile = h.read_profile(&pw_user).await;
    assert_eq!(locked_profile.name.as_deref(), Some("Ada Lovelace"));
    assert_eq!(
        locked_profile.email.as_deref(),
        Some("paused.pw@example.test")
    );

    // Flipping the feature live to enabled immediately resumes Directory joins
    // on the same UserDirectory instance.
    enabled.store(true, Ordering::SeqCst);
    h.assert_provisioned(
        &directory,
        oidc_override("paused@example.test", "idp@example.test", 440),
        &no_pw_user,
    )
    .await;
    assert_eq!(
        h.read_profile(&no_pw_user).await.name.as_deref(),
        Some("Ada Lovelace")
    );

    // Explicit switch-off (`Unconfigured`) clears any previously configured
    // Directory join policy (refusing unjoined Directory Users under `Invited`
    // with zero writes) and restores ordinary profile refreshes.
    let unjoined_after_off = h.seed_active("after.off@example.test", None, 445).await;
    let unconfigured = UserDirectory::new(db.clone())
        .with_login_admission(LoginAdmission::Invited)
        .with_directory_join(DirectoryIdentifierKind::UserName, Arc::new(|| true))
        .with_directory_provisioning(DirectoryProvisioning::Unconfigured);
    h.assert_refused_zero_writes(
        &unconfigured,
        oidc_override("after.off@example.test", "after.off@example.test", 448),
        LoginProvisioning::NotInvited,
    )
    .await;
    assert_eq!(
        h.read_upstream_ids(&unjoined_after_off).await,
        StoredUpstreamIdentifiers::default()
    );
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
    let h = DirectoryHarness::new().await;
    let db = h.fixture.database();
    let directory = UserDirectory::new(db.clone())
        .with_login_admission(LoginAdmission::Invited)
        .with_directory_join(DirectoryIdentifierKind::UserName, Arc::new(|| true));

    // Case 1: suspended current Member (`removed = 0, upstream_disabled = 1`).
    let (suspended_current, _) = h
        .seed_directory_user(SeedDir {
            active: false,
            with_credential: true,
            with_link: true,
            ..SeedDir::active("suspended.current@example.test", 500)
        })
        .await;
    h.assert_refused_zero_writes(
        &directory,
        oidc_override(
            "suspended.current@example.test",
            "suspended.current@example.test",
            510,
        ),
        LoginProvisioning::Disabled,
    )
    .await;
    assert_eq!(
        h.read_upstream_ids(&suspended_current).await,
        StoredUpstreamIdentifiers::default()
    );

    // Case 2: suspended AND Owner-removed Member (`removed = 1, upstream_disabled = 1`).
    let (suspended_removed, _) = h
        .seed_directory_user(SeedDir {
            active: false,
            ..SeedDir::active("suspended.removed@example.test", 520)
        })
        .await;
    h.remove_member(&suspended_removed, 525, 'c').await;
    h.assert_refused_zero_writes(
        &directory,
        name_id_login(
            "suspended.removed@example.test",
            Some("Suspended Removed"),
            Some("suspended.removed@example.test"),
            530,
        ),
        LoginProvisioning::Disabled,
    )
    .await;

    // Case 3: Owner-removed while non-suspended (`removed = 1, upstream_disabled = 0`):
    // `Invited` refuses with `NotInvited` and zero writes; `Open` rejoins preserved ID.
    let removed_active = h
        .seed_active("removed.active@example.test", None, 540)
        .await;
    h.remove_member(&removed_active, 545, 'd').await;
    h.assert_refused_zero_writes(
        &directory,
        oidc_override("removed.active@example.test", "idp@example.test", 548),
        LoginProvisioning::NotInvited,
    )
    .await;
    assert_eq!(
        h.read_upstream_ids(&removed_active).await,
        StoredUpstreamIdentifiers::default()
    );

    let open_directory = UserDirectory::new(db.clone())
        .with_login_admission(LoginAdmission::Open)
        .with_directory_join(DirectoryIdentifierKind::UserName, Arc::new(|| true));
    h.assert_provisioned(
        &open_directory,
        oidc_override("removed.active@example.test", "idp@example.test", 550),
        &removed_active,
    )
    .await;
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

    // Step 1 (`Located::Existing`) on a now-linked User under `Invited`:
    // removed while active -> `NotInvited`; removed while suspended -> `Disabled`.
    h.remove_member(&removed_active, 555, 'f').await;
    h.assert_refused_zero_writes(
        &directory,
        oidc_override("removed.active@example.test", "idp@example.test", 560),
        LoginProvisioning::NotInvited,
    )
    .await;

    {
        let mut tx = db.begin().await.unwrap();
        OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
            .await
            .unwrap();
        OrganizationModule::set_upstream_disabled_in_transaction(
            &mut tx,
            &removed_active,
            true,
            UnixNanos::new(565),
            &trace('2'),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }
    h.assert_refused_zero_writes(
        &directory,
        oidc_override("removed.active@example.test", "idp@example.test", 570),
        LoginProvisioning::Disabled,
    )
    .await;

    // Bootstrap Owner matching a removed non-suspended Directory User rejoins under `Invited`.
    let removed_bootstrap = h
        .seed_active("removed.bootstrap@example.test", None, 575)
        .await;
    h.remove_member(&removed_bootstrap, 576, '3').await;
    let bootstrap_dir = UserDirectory::new(db.clone())
        .with_bootstrap_owner(UserIdentifier::new(
            UserIdentifierKind::Subject,
            "removed.bootstrap@example.test",
        ))
        .with_login_admission(LoginAdmission::Invited)
        .with_directory_join(DirectoryIdentifierKind::UserName, Arc::new(|| true));
    h.assert_provisioned(
        &bootstrap_dir,
        oidc_override(
            "removed.bootstrap@example.test",
            "removed.bootstrap@example.test",
            580,
        ),
        &removed_bootstrap,
    )
    .await;
}

// Catches: verified-email join leaving an unused Credential Link live (ADR 0045).
#[tokio::test]
async fn verified_email_join_retires_unused_credential_link() {
    let h = DirectoryHarness::new().await;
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

    h.assert_provisioned(
        &directory,
        oidc_override("invited-sub", "invited.link@example.test", 610),
        &invited,
    )
    .await;
    h.assert_link_invalid(&link, 611).await;
}
