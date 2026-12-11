use std::time::Duration;

use argon2::{Algorithm, Argon2, Params, PasswordHasher as _, Version};
use coral_db::{Clock as _, UnixNanos};
use coral_test_support::{ManualClock, TestDatabase, provision_user};
use coral_workspace::{Denial, IfMatch, OrganizationModule, OrganizationRole, VerifiedUserProfile};

use super::{
    NewPassword, PasswordCheck, PasswordHash, PasswordRefusal, SignInCheck, SignInCredentialError,
};
use crate::UserId;
use PasswordCheck::{DoesNotMatch, Matches, NoCredential};
use SignInCheck::{Invalid, Matched, Wait};

const NOW: UnixNanos = UnixNanos::new(1_800_000_000_000_000_000);
const RIGHT: &str = "correct horse battery";
const OTHER: &str = "another long password";

const ALICE: &str = "alice@example.com";

struct Fixture {
    database: TestDatabase,
    clock: ManualClock,
    owner: coral_workspace::AuthenticatedUser,
    member: UserId,
}

impl Fixture {
    async fn new() -> Self {
        let database = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let db = database.database();
        let owner = provision_user(db.clone(), "user:owner", OrganizationRole::Owner).await;
        let member = provision_user(db, "user:member", OrganizationRole::Member).await;
        let member = member.user_id().clone();
        Self {
            database,
            clock: ManualClock::starting_at(NOW),
            owner,
            member,
        }
    }

    async fn set(&self, user: &UserId, password: &str) -> Result<(), SignInCredentialError> {
        let hash = NewPassword::parse(password).unwrap().hash().await.unwrap();
        self.store(user, &hash).await
    }

    async fn store(&self, user: &UserId, hash: &PasswordHash) -> Result<(), SignInCredentialError> {
        let database = self.database.database();
        let mut tx = database.begin().await.unwrap();
        super::set_in_transaction(&mut tx, user, hash, NOW).await?;
        tx.commit().await.unwrap();
        Ok(())
    }

    async fn delete(&self, user: &UserId) -> bool {
        let database = self.database.database();
        let mut tx = database.begin().await.unwrap();
        let deleted = super::delete_in_transaction(&mut tx, user).await.unwrap();
        tx.commit().await.unwrap();
        deleted
    }

    async fn set_email(&self, user: &UserId, email: &str) {
        let database = self.database.database();
        let mut tx = database.begin().await.unwrap();
        OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
            .await
            .unwrap();
        OrganizationModule::refresh_profile_in_transaction(
            &mut tx,
            user,
            VerifiedUserProfile::new(Some("Person"), Some(email), None, None),
            NOW,
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }

    async fn sign_in(
        &self,
        email: &str,
        presented: &str,
    ) -> Result<SignInCheck, SignInCredentialError> {
        super::check_sign_in(
            &self.database.database(),
            email,
            presented,
            self.clock.now(),
        )
        .await
    }

    async fn attempt(&self, email: &str, presented: &str) -> SignInCheck {
        self.sign_in(email, presented).await.unwrap()
    }

    async fn remove_member(&self, user: &UserId) {
        crate::tests::remove_organization_member(
            self.database.database(),
            &coral_test_support::change(self.owner.clone(), 9, '9'),
            user,
            &IfMatch::any(),
        )
        .await;
    }

    async fn assert_checks(&self, cases: &[(&UserId, &str, PasswordCheck)]) {
        for (user, presented, expected) in cases {
            let found = super::check(&self.database.database(), user, presented).await;
            assert_eq!(found.unwrap(), *expected, "{user:?} {presented}");
        }
    }
}

/// A password has 8 to 256 characters after NFC normalization, of any
/// Unicode. Characters count, not bytes.
#[test]
fn a_password_keeps_the_length_rule_after_nfc() {
    let e = "e\u{0301}";
    let cases = [
        ("7", "a".repeat(7), Err(PasswordRefusal::TooShort)),
        ("8", "a".repeat(8), Ok(())),
        ("8 of 4 bytes", "🔑".repeat(8), Ok(())),
        ("16 code points, 8 in NFC", e.repeat(8), Ok(())),
        ("256", "a".repeat(256), Ok(())),
        ("512 code points, 256 in NFC", e.repeat(256), Ok(())),
        ("257", "a".repeat(257), Err(PasswordRefusal::TooLong)),
    ];
    for (name, password, expected) in cases {
        assert_eq!(
            NewPassword::parse(&password).map(|_| ()),
            expected,
            "{name}"
        );
    }
}

/// Set, check, replace and delete, each seen through a check. A check
/// normalizes the presented password to NFC, as the set did. A User's change
/// touches no other User's Sign-in Credential.
#[tokio::test]
async fn a_credential_is_set_checked_replaced_and_deleted() {
    let fixture = Fixture::new().await;
    let (member, owner) = (&fixture.member, fixture.owner.user_id());
    fixture
        .assert_checks(&[(member, RIGHT, NoCredential)])
        .await;

    fixture.set(member, RIGHT).await.unwrap();
    fixture.set(owner, "caf\u{00e9} au lait").await.unwrap();
    let too_long = "a".repeat(1_000);
    fixture
        .assert_checks(&[
            (member, RIGHT, Matches),
            (member, OTHER, DoesNotMatch),
            (member, &too_long, DoesNotMatch),
            (owner, "cafe\u{0301} au lait", Matches),
        ])
        .await;

    fixture.set(member, OTHER).await.unwrap();
    fixture
        .assert_checks(&[(member, RIGHT, DoesNotMatch), (member, OTHER, Matches)])
        .await;

    assert!(fixture.delete(member).await);
    assert!(!fixture.delete(member).await, "nothing is left to delete");
    fixture
        .assert_checks(&[
            (member, OTHER, NoCredential),
            (owner, "café au lait", Matches),
        ])
        .await;
}

/// A disabled member may hold one, as User Disablement keeps it. A User with
/// no Organization Membership is refused, and the refusal writes nothing.
#[tokio::test]
async fn a_set_needs_a_current_organization_membership() {
    let fixture = Fixture::new().await;
    let change = coral_test_support::change(fixture.owner.clone(), 5, '2');
    OrganizationModule::new(fixture.database.database())
        .set_enabled(&change, &fixture.member, &IfMatch::any(), false)
        .await
        .unwrap();
    fixture.set(&fixture.member, RIGHT).await.unwrap();

    let stranger = UserId::parse("user:stranger").unwrap();
    let refused = fixture.set(&stranger, RIGHT).await.unwrap_err();
    assert_eq!(
        refused.workspace_refusal(),
        Some(coral_workspace::AuthorityRefusal::PermissionDenied)
    );
    assert!(refused.database_error().is_none());
    let refused = refused.into_database_error().unwrap_err();
    assert!(
        matches!(
            refused,
            SignInCredentialError::Organization(coral_workspace::Error::PermissionDenied(
                Denial::NoOrganizationMembership
            ))
        ),
        "{refused:?}"
    );
    for plain in [
        SignInCredentialError::CorruptData,
        SignInCredentialError::Hashing,
    ] {
        assert!(plain.database_error().is_none());
        assert!(plain.workspace_refusal().is_none());
        plain.into_database_error().unwrap_err();
    }
    fixture
        .assert_checks(&[
            (&fixture.member, RIGHT, Matches),
            (&stranger, RIGHT, NoCredential),
        ])
        .await;
}

/// A check reads the parameters from the stored hash, so a hash made with
/// other parameters still checks.
#[tokio::test]
async fn a_hash_with_other_parameters_still_checks() {
    let fixture = Fixture::new().await;
    let params = Params::new(64, 1, 1, None).unwrap();
    let phc = Argon2::new(Algorithm::Argon2id, Version::V0x13, params)
        .hash_password_with_salt(RIGHT.as_bytes(), b"a sixteen b salt")
        .unwrap()
        .to_string();
    assert!(phc.contains("m=64,t=1,p=1"), "{phc}");
    fixture
        .store(&fixture.member, &PasswordHash(phc))
        .await
        .unwrap();
    fixture
        .assert_checks(&[
            (&fixture.member, RIGHT, Matches),
            (&fixture.member, OTHER, DoesNotMatch),
        ])
        .await;
}

/// A stored value that cannot be checked is corrupt data, never a wrong
/// password, and never increments the sign-in failure count.
#[tokio::test]
async fn a_corrupt_stored_value_is_corrupt_data() {
    let fixture = Fixture::new().await;
    fixture.set_email(&fixture.member, ALICE).await;
    for stored in ["not a hash", "$argon2id$v=19$m=19456,t=2,p=1"] {
        let hash = PasswordHash(stored.to_string());
        fixture.store(&fixture.member, &hash).await.unwrap();
        let found = super::check(&fixture.database.database(), &fixture.member, RIGHT).await;
        assert!(
            matches!(found, Err(SignInCredentialError::CorruptData)),
            "{stored}: {found:?}"
        );
        for attempt in 0..6 {
            let found = fixture.sign_in(ALICE, RIGHT).await;
            assert!(
                matches!(found, Err(SignInCredentialError::CorruptData)),
                "{stored} attempt {attempt}: {found:?}"
            );
        }
    }
}

/// No password and no hash reaches a `Debug` output, an error, a log, or a
/// span.
#[tokio::test]
async fn debug_errors_logs_and_spans_hold_no_secret() {
    use tracing_subscriber::layer::SubscriberExt as _;

    let export = coral_telemetry::testing::ExportCapture::default();
    let spans = coral_telemetry::testing::SpanCapture::exporting_to(&export);
    let _subscriber = tracing::subscriber::set_default(
        tracing_subscriber::registry()
            .with(export.log_layer())
            .with(spans.layer()),
    );

    let fixture = Fixture::new().await;
    fixture.set_email(&fixture.member, ALICE).await;

    let password = NewPassword::parse(RIGHT).unwrap();
    let hash = password.hash().await.unwrap();
    fixture.store(&fixture.member, &hash).await.unwrap();

    let mut outputs = vec![
        format!("{password:?} {hash:?}"),
        format!("{0:?} {0}", SignInCredentialError::CorruptData),
        format!("{0:?} {0}", SignInCredentialError::Hashing),
        format!("{:?}", NewPassword::parse("pw12345")),
        format!("{:?}", Wait(Duration::from_secs(1))),
    ];
    for (email, presented) in [
        ("nobody@example.com", OTHER),
        (ALICE, OTHER),
        (ALICE, RIGHT),
    ] {
        outputs.push(format!("{:?}", fixture.sign_in(email, presented).await));
    }
    outputs.push(export.text());

    let salt_and_output: Vec<_> = hash.0.rsplit('$').take(2).collect();
    for output in outputs {
        for secret in [RIGHT, OTHER, "pw12345", "argon2"] {
            assert!(!output.contains(secret), "{secret} leaked in: {output}");
        }
        assert!(
            salt_and_output.iter().all(|part| !output.contains(part)),
            "hash leaked in: {output}"
        );
    }
}

/// Sign-in by email trims spaces and ignores ASCII case, matches one current
/// member (enabled or disabled), and gives one answer for a wrong email, a
/// wrong password, a User with no Sign-in Credential, or an ambiguous email.
#[tokio::test]
async fn sign_in_matches_one_current_member_by_email_and_hides_which_part_failed() {
    let fixture = Fixture::new().await;
    let member = fixture.member.clone();
    let owner = fixture.owner.user_id().clone();
    fixture.set_email(&member, "Alice@Example.COM").await;
    fixture.set_email(&owner, "owner@example.com").await;
    fixture.set(&member, RIGHT).await.unwrap();

    let too_long = "a".repeat(1_000);
    let ok = Matched(member.clone());
    let cases = [
        ("exact", "Alice@Example.COM", RIGHT, ok.clone()),
        ("trimmed + case", "  aLiCe@eXaMpLe.CoM \t ", RIGHT, ok),
        ("wrong password", ALICE, OTHER, Invalid),
        ("too-long password", ALICE, &too_long, Invalid),
        ("wrong email", "nobody@example.com", RIGHT, Invalid),
        ("empty email", "   ", RIGHT, Invalid),
        ("no credential", "owner@example.com", RIGHT, Invalid),
    ];
    for (name, email, password, expected) in cases {
        assert_eq!(fixture.attempt(email, password).await, expected, "{name}");
    }

    // A disabled current member still checks (authority is checked later).
    let change = coral_test_support::change(fixture.owner.clone(), 5, '2');
    OrganizationModule::new(fixture.database.database())
        .set_enabled(&change, &member, &IfMatch::any(), false)
        .await
        .unwrap();
    assert_eq!(fixture.attempt(ALICE, RIGHT).await, Matched(member.clone()));

    // Two current members sharing an email are ambiguous; removing one makes
    // the other unique again, and a removed member cannot sign in.
    let dup = provision_user(
        fixture.database.database(),
        "user:dup",
        OrganizationRole::Member,
    )
    .await;
    fixture.set_email(dup.user_id(), ALICE).await;
    fixture.set(dup.user_id(), RIGHT).await.unwrap();
    assert_eq!(fixture.attempt(ALICE, RIGHT).await, Invalid);
    fixture.remove_member(dup.user_id()).await;
    assert_eq!(fixture.attempt(ALICE, RIGHT).await, Matched(member.clone()));
    fixture.remove_member(&member).await;
    assert_eq!(fixture.attempt(ALICE, RIGHT).await, Invalid);
}

/// An email never finds a User who holds a User Identifier (or legacy OIDC
/// subject), so already-joined identity-provider Users sharing an email do not
/// block an unjoined Built-in User's password check, nor can a User with a User
/// Identifier or legacy `users.subject` match `check_sign_in`. Statement count
/// stays constant as colliding identified members grow.
#[tokio::test]
async fn sign_in_ignores_members_who_already_hold_a_user_identifier() {
    use crate::{UserDirectory, VerifiedLogin};

    let fixture = Fixture::new().await;
    let built_in = fixture.member.clone();
    fixture.set_email(&built_in, ALICE).await;
    fixture.set(&built_in, RIGHT).await.unwrap();

    let directory = UserDirectory::new(fixture.database.database());
    let provision_idp_with_email = |sub: &str| {
        let directory = directory.clone();
        let sub = sub.to_owned();
        async move {
            let idp_login =
                VerifiedLogin::oidc("https://idp.example.com", &sub, Some("IdP Alice"), NOW)
                    .with_profile(VerifiedUserProfile::new(
                        Some("IdP Alice"),
                        Some(ALICE),
                        Some(true),
                        None,
                    ));
            match directory.provision_login(idp_login).await.unwrap() {
                crate::LoginProvisioning::Provisioned(user_id) => user_id,
                other => panic!("expected Provisioned, got {other:?}"),
            }
        }
    };
    let idp_user = provision_idp_with_email("sub-colliding-alice").await;
    assert_ne!(idp_user, built_in);

    // Even though `idp_user` is a current member with email `ALICE`, `idp_user`
    // holds a User Identifier, so `ALICE` uniquely resolves to `built_in`.
    let before_small = fixture.database.statements_sent();
    assert_eq!(
        fixture.attempt(ALICE, RIGHT).await,
        Matched(built_in.clone())
    );
    let small_statements = fixture.database.statements_sent() - before_small;

    // Add more colliding identified members — including an unlinked legacy
    // `users.subject` row with no row in `user_identifiers` — and verify
    // `check_sign_in` still resolves to `built_in` in the same number of
    // statements.
    let _idp_user_2 = provision_idp_with_email("sub-colliding-alice-2").await;
    let _idp_user_3 = provision_idp_with_email("sub-colliding-alice-3").await;
    let legacy_user = crate::user_identifiers::tests::insert_user_as_the_release_before(
        &fixture.database,
        "legacy-sub-colliding-alice",
    )
    .await;
    assert!(
        !crate::user_identifiers::has_any(&*fixture.database.database(), &legacy_user)
            .await
            .unwrap(),
        "legacy fixture has its Subject only in users.subject"
    );
    provision_user(
        fixture.database.database(),
        legacy_user.as_str(),
        OrganizationRole::Member,
    )
    .await;
    fixture.set_email(&legacy_user, ALICE).await;

    let before_large = fixture.database.statements_sent();
    assert_eq!(
        fixture.attempt("  ALICE@EXAMPLE.COM  ", RIGHT).await,
        Matched(built_in)
    );
    let large_statements = fixture.database.statements_sent() - before_large;
    assert_eq!(
        small_statements, large_statements,
        "email lookup must batch upstream-identity checks instead of querying per candidate"
    );

    // Even if a User with a User Identifier or a legacy `users.subject` row
    // somehow holds a credential row, email lookup never finds them.
    for (case, user, email) in [
        (
            "stored user identifier",
            &idp_user,
            "bound-only@example.com",
        ),
        (
            "legacy users.subject",
            &legacy_user,
            "legacy-only@example.com",
        ),
    ] {
        fixture.set_email(user, email).await;
        fixture.set(user, RIGHT).await.unwrap();
        assert_eq!(fixture.attempt(email, RIGHT).await, Invalid, "{case}");
    }
}

/// Five failed attempts in a row trigger a 1s wait, doubling on each further
/// failure up to 1 minute. Attempts during a wait are refused with the time
/// left without moving the deadline, and a match resets the count.
#[tokio::test]
async fn failed_attempts_enforce_doubling_waits_and_reset_on_match() {
    let fixture = Fixture::new().await;
    let member = fixture.member.clone();
    let owner = fixture.owner.user_id().clone();
    fixture.set_email(&member, ALICE).await;
    fixture.set_email(&owner, "owner@example.com").await;
    fixture.set(&member, RIGHT).await.unwrap();
    fixture.set(&owner, OTHER).await.unwrap();

    let (z, ms, s) = (Duration::ZERO, Duration::from_millis, Duration::from_secs);
    let steps = [
        ("fail 1", z, OTHER, Invalid),
        ("fail 2", z, OTHER, Invalid),
        ("fail 3", z, OTHER, Invalid),
        ("fail 4", z, OTHER, Invalid),
        ("fail 5", z, OTHER, Invalid),
        ("wait 1s", z, OTHER, Wait(s(1))),
        ("right pw mid-wait", ms(400), RIGHT, Wait(ms(600))),
        ("1ms before end", ms(599), RIGHT, Wait(ms(1))),
        ("fail 6", ms(1), OTHER, Invalid),
        ("wait 2s", z, OTHER, Wait(s(2))),
        ("halfway through 2s", s(1), RIGHT, Wait(s(1))),
        ("fail 7", s(1), OTHER, Invalid),
        ("wait 4s", z, OTHER, Wait(s(4))),
        ("fail 8", s(4), OTHER, Invalid),
        ("wait 8s", z, OTHER, Wait(s(8))),
        ("fail 9", s(8), OTHER, Invalid),
        ("wait 16s", z, OTHER, Wait(s(16))),
        ("fail 10", s(16), OTHER, Invalid),
        ("wait 32s", z, OTHER, Wait(s(32))),
        ("fail 11", s(32), OTHER, Invalid),
        ("wait caps at 60s", z, OTHER, Wait(s(60))),
        ("fail 12", s(60), OTHER, Invalid),
        ("wait stays 60s", s(25), RIGHT, Wait(s(35))),
        ("match resets", s(35), RIGHT, Matched(member.clone())),
        ("after reset 1", z, OTHER, Invalid),
        ("after reset 2", z, OTHER, Invalid),
        ("after reset 3", z, OTHER, Invalid),
        ("after reset 4", z, OTHER, Invalid),
        ("after reset 5", z, OTHER, Invalid),
        ("wait restarts at 1s", z, RIGHT, Wait(s(1))),
    ];
    for (name, advance, password, expected) in steps {
        fixture.clock.advance(advance);
        assert_eq!(fixture.attempt(ALICE, password).await, expected, "{name}");
    }

    // One User's wait does not block another User, and replacing the password clears it.
    assert_eq!(
        fixture.attempt("owner@example.com", OTHER).await,
        Matched(owner)
    );
    fixture.set(&member, OTHER).await.unwrap();
    assert_eq!(fixture.attempt(ALICE, OTHER).await, Matched(member.clone()));

    // Wall-clock step-back never extends a wait past 1 minute or carries a future
    // free-failure timestamp forward.
    fixture.clock.set(NOW.saturating_add(s(3600)));
    assert_eq!(fixture.attempt(ALICE, RIGHT).await, Invalid);
    fixture.clock.set(NOW);
    for _ in 0..4 {
        assert_eq!(fixture.attempt(ALICE, RIGHT).await, Invalid);
    }
    fixture.clock.advance(s(1));
    assert_eq!(fixture.attempt(ALICE, OTHER).await, Matched(member.clone()));

    fixture.clock.set(NOW.saturating_add(s(3600)));
    for _ in 0..5 {
        assert_eq!(fixture.attempt(ALICE, RIGHT).await, Invalid);
    }
    fixture.clock.set(NOW);
    assert_eq!(fixture.attempt(ALICE, OTHER).await, Wait(s(1)));
    fixture.clock.advance(s(1));
    assert_eq!(fixture.attempt(ALICE, OTHER).await, Matched(member));
}

/// Two failed attempts at the same moment count as two, and once a wait starts
/// a concurrent attempt cannot bypass it.
#[tokio::test]
async fn two_failed_attempts_at_the_same_moment_count_as_two() {
    let fixture = Fixture::new().await;
    fixture.set_email(&fixture.member, ALICE).await;
    fixture.set(&fixture.member, RIGHT).await.unwrap();

    for _ in 0..3 {
        assert_eq!(fixture.sign_in(ALICE, OTHER).await.unwrap(), Invalid);
    }

    // Two concurrent failures at the exact same instant take the count from 3 to 5.
    let (first, second) =
        tokio::join!(fixture.sign_in(ALICE, OTHER), fixture.sign_in(ALICE, OTHER));
    assert_eq!((first.unwrap(), second.unwrap()), (Invalid, Invalid));
    assert_eq!(
        fixture.sign_in(ALICE, RIGHT).await.unwrap(),
        Wait(Duration::from_secs(1))
    );

    // At the end of the 1s wait, two concurrent failures serialize: one commits
    // failure #6 and the other sees the 2s wait.
    fixture.clock.advance(Duration::from_secs(1));
    let (first, second) =
        tokio::join!(fixture.sign_in(ALICE, OTHER), fixture.sign_in(ALICE, OTHER));
    let mut outcomes = [first.unwrap(), second.unwrap()];
    outcomes.sort_by_key(|outcome| matches!(outcome, Wait(_)));
    assert_eq!(outcomes, [Invalid, Wait(Duration::from_secs(2))]);
}

/// The dummy hash performs the same Argon2id work as a newly stored hash.
#[tokio::test]
async fn dummy_hash_matches_current_argon2_parameters() {
    let real = NewPassword::parse(RIGHT).unwrap().hash().await.unwrap();
    let real = argon2::PasswordHash::new(&real.0).unwrap();
    let dummy = argon2::PasswordHash::new(super::DUMMY_HASH).unwrap();
    assert_eq!(dummy.algorithm, real.algorithm);
    assert_eq!(dummy.version, real.version);
    assert_eq!(
        Params::try_from(&dummy).unwrap(),
        Params::try_from(&real).unwrap()
    );
    assert!(dummy.salt.is_some());
    assert!(dummy.hash.is_some());
}
