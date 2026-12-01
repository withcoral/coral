use argon2::{Algorithm, Argon2, Params, PasswordHasher as _, Version};
use coral_db::UnixNanos;
use coral_test_support::{TestDatabase, provision_user};
use coral_workspace::{Denial, IfMatch, OrganizationModule, OrganizationRole};

use super::{NewPassword, PasswordCheck, PasswordHash, PasswordRefusal, SignInCredentialError};
use crate::UserId;
use PasswordCheck::{DoesNotMatch, Matches, NoCredential};

const NOW: UnixNanos = UnixNanos::new(1_800_000_000_000_000_000);
const RIGHT: &str = "correct horse battery";
const OTHER: &str = "another long password";

struct Fixture {
    database: TestDatabase,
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
    let refused = fixture.set(&stranger, RIGHT).await;
    assert!(
        matches!(
            refused,
            Err(SignInCredentialError::Organization(
                coral_workspace::Error::PermissionDenied(Denial::NoOrganizationMembership)
            ))
        ),
        "{refused:?}"
    );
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
/// password.
#[tokio::test]
async fn a_corrupt_stored_value_is_corrupt_data() {
    let fixture = Fixture::new().await;
    for stored in ["not a hash", "$argon2id$v=19$m=19456,t=2,p=1"] {
        let hash = PasswordHash(stored.to_string());
        fixture.store(&fixture.member, &hash).await.unwrap();
        let found = super::check(&fixture.database.database(), &fixture.member, RIGHT).await;
        assert!(
            matches!(found, Err(SignInCredentialError::CorruptData)),
            "{stored}: {found:?}"
        );
    }
}

/// No password and no hash reaches a `Debug` output or an error.
#[tokio::test]
async fn debug_and_errors_hold_no_secret() {
    let password = NewPassword::parse(RIGHT).unwrap();
    let hash = password.hash().await.unwrap();
    let outputs = [
        format!("{password:?} {hash:?}"),
        format!("{0:?} {0}", SignInCredentialError::CorruptData),
        format!("{0:?} {0}", SignInCredentialError::Hashing),
        format!("{:?}", NewPassword::parse("pw12345")),
    ];
    let salt_and_output: Vec<_> = hash.0.rsplit('$').take(2).collect();
    for output in outputs {
        assert!(
            !output.contains(RIGHT) && !output.contains("pw12345"),
            "{output}"
        );
        assert!(!output.contains("argon2"), "{output}");
        assert!(
            salt_and_output.iter().all(|part| !output.contains(part)),
            "{output}"
        );
    }
}
