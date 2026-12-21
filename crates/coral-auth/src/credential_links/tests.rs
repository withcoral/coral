use std::time::Duration;

use coral_db::{Clock as _, UnixNanos};
use coral_test_support::{ManualClock, TestDatabase, change, provision_user};
use coral_workspace::{
    AccessRemovalTarget, AuthenticatedUser, AuthorityRefusal, Denial, EmailAdmission,
    Error as WorkspaceError, IfMatch, OrganizationModule, OrganizationRole, ProfileName, RequestId,
    WorkspaceModule,
};
use sea_query::{Alias, Query};

use super::{
    CREDENTIAL_LINK_LIFETIME, CredentialLinkEligibility, CredentialLinkError,
    InspectedCredentialLink, Verifier,
};
use crate::authorization_codes::{AuthorizationCodes, AuthorizationGrant, CodeRedemption};
use crate::oauth_clients::test_support::authenticated;
use crate::sign_in_credentials::{self, NewPassword, PasswordCheck, SignInCheck};
use crate::user_tokens::{AccessTarget, RefreshRequest, TokenRefusal, UserTokens};
use crate::{SessionTokenIssuer, UserDirectory, UserId};

const NOW: UnixNanos = UnixNanos::new(1_800_000_000_000_000_000);
const FIRST_PW: &str = "correct horse battery";
const SECOND_PW: &str = "staple mountain river";
const WRONG_PW: &str = "not the right password";
const CLIENT_ID: &str = "https://client.example.test/oauth/client.json";
const REDIRECT_URI: &str = "http://127.0.0.1:14554/callback";
const RESOURCE: &str = "https://mcp.example.test/mcp";

struct Fixture {
    database: TestDatabase,
    clock: ManualClock,
    owner: AuthenticatedUser,
    member: AuthenticatedUser,
}

impl Fixture {
    async fn new() -> Self {
        let database = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let db = database.database();
        let owner = provision_user(db.clone(), "user:owner", OrganizationRole::Owner).await;
        let member = provision_user(db, "user:member", OrganizationRole::Member).await;
        Self {
            database,
            clock: ManualClock::starting_at(NOW),
            owner,
            member,
        }
    }

    async fn invite(&self, email: &str) -> UserId {
        UserDirectory::new(self.database.database())
            .create_from_email(
                &change(self.owner.clone(), 5, '1'),
                &RequestId::generate(),
                email,
                EmailAdmission::On,
            )
            .await
            .unwrap()
            .membership
            .user_id()
            .clone()
    }

    async fn provision_oidc(&self, sub: &'static str) -> UserId {
        match UserDirectory::new(self.database.database())
            .provision_login(crate::VerifiedLogin::oidc(
                "https://issuer.test",
                sub,
                None,
                NOW,
            ))
            .await
            .unwrap()
        {
            crate::LoginProvisioning::Provisioned(id) => id,
            other => panic!("unexpected {other:?}"),
        }
    }

    async fn create(&self, target: &UserId) -> super::IssuedCredentialLink {
        super::create(
            &self.database.database(),
            &self.owner,
            target,
            self.clock.now(),
        )
        .await
        .unwrap()
    }

    async fn consume(
        &self,
        link: &str,
        name: &str,
        pw: &str,
    ) -> Result<UserId, CredentialLinkError> {
        super::consume(
            &self.database.database(),
            link,
            &ProfileName::parse(name).unwrap(),
            &NewPassword::parse(pw).unwrap(),
            self.clock.now(),
        )
        .await
    }

    async fn remove_member(&self, user: &UserId) {
        let db = self.database.database();
        let workspaces = WorkspaceModule::new(db.clone());
        let ctx = change(self.owner.clone(), 99, '9');
        let mut tx = db.begin().await.unwrap();
        let target = AccessRemovalTarget::OrganizationMember {
            user,
            if_match: &IfMatch::any(),
            transfer_to: None,
        };
        let prepared = workspaces
            .prepare_access_removal_in_transaction(&mut tx, &ctx, target)
            .await
            .unwrap();
        workspaces
            .apply_access_removal_in_transaction(&mut tx, &ctx, prepared)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }

    async fn check_pw(&self, user: &UserId, pw: &str) -> PasswordCheck {
        sign_in_credentials::check(&self.database.database(), user, pw)
            .await
            .unwrap()
    }

    async fn issue_refresh_grant(&self, user: &UserId, code: &str) -> (UserTokens, String) {
        let db = self.database.database();
        let issuer = SessionTokenIssuer::new(
            Some("https://auth.example.test"),
            coral_test_support::p256_pkcs8(),
            Duration::from_mins(5),
        )
        .unwrap();
        let client = authenticated(db.clone(), CLIENT_ID).await;
        let grant = AuthorizationGrant {
            user_id: user.as_str().to_owned(),
            client_id: client.client_id().to_owned(),
            redirect_uri: REDIRECT_URI.to_owned(),
            code_challenge: "challenge-1".to_owned(),
            resource: RESOURCE.to_owned(),
            workspace_id: None,
            refresh_eligible: true,
        };
        AuthorizationCodes::new(db.clone())
            .issue(code, &format!("state-{code}"), &grant, self.clock.now())
            .await
            .unwrap();
        let tokens = UserTokens::new(db, issuer);
        let redemption = CodeRedemption {
            client: &client,
            redirect_uri: REDIRECT_URI,
            code_challenge: "challenge-1",
            resource: RESOURCE,
        };
        let redeemed = tokens
            .redeem_code(code, redemption, AccessTarget::Resource, self.clock.now())
            .await
            .unwrap();
        (tokens, redeemed.refresh_token.unwrap().expose().to_owned())
    }

    async fn refresh(
        &self,
        tokens: &UserTokens,
        refresh_token: &str,
    ) -> Result<String, TokenRefusal> {
        let client = authenticated(self.database.database(), CLIENT_ID).await;
        let req = RefreshRequest {
            client: &client,
            resource: Some(RESOURCE),
            audience: None,
        };
        tokens
            .refresh(refresh_token, req, self.clock.now())
            .await
            .map(|r| r.refresh_token.unwrap().expose().to_owned())
    }

    async fn profile(&self, user: &UserId) -> coral_workspace::UserProfile {
        let org = OrganizationModule::new(self.database.database());
        let actor = org.resolve_user_authority(user).await.unwrap();
        org.inspect_current_membership(&actor).await.unwrap().1
    }

    async fn consume_eligible(
        &self,
        link: &str,
        name: &str,
        pw: &str,
        eligibility: CredentialLinkEligibility,
    ) -> Result<UserId, CredentialLinkError> {
        super::consume_with_eligibility(
            &self.database.database(),
            link,
            &ProfileName::parse(name).unwrap(),
            &NewPassword::parse(pw).unwrap(),
            eligibility,
            self.clock.now(),
        )
        .await
    }

    async fn set_password(&self, email: &str, name: &str, pw: &str) -> UserId {
        let user = self.invite(email).await;
        let link = self.create(&user).await;
        self.consume(link.value.expose(), name, pw).await.unwrap();
        user
    }

    async fn bind_identity(&self, user: &UserId, identity: crate::UpstreamIdentity<'_>) {
        let db = self.database.database();
        let mut tx = db.begin().await.unwrap();
        OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
            .await
            .unwrap();
        UserDirectory::bind_upstream_identity_in_transaction(
            &mut tx,
            user,
            identity,
            None,
            self.clock.now(),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }

    async fn assert_ineligible(
        &self,
        case: &str,
        link: &str,
        user: &UserId,
        existing_pw: Option<&str>,
    ) {
        let mode = CredentialLinkEligibility::UnjoinedCredentialHolder;
        assert!(
            matches!(
                super::inspect(&self.database.database(), link, mode, self.clock.now()).await,
                Err(CredentialLinkError::InvalidLink)
            ),
            "inspect {case}"
        );
        assert!(
            matches!(
                self.consume_eligible(link, "Changed", SECOND_PW, mode)
                    .await,
                Err(CredentialLinkError::InvalidLink)
            ),
            "consume {case}"
        );
        let expected = existing_pw.map_or(PasswordCheck::NoCredential, |_| PasswordCheck::Matches);
        assert_eq!(
            self.check_pw(user, existing_pw.unwrap_or(SECOND_PW)).await,
            expected,
            "{case}"
        );
    }

    async fn stored_rows(&self) -> Vec<(String, String, UnixNanos)> {
        self.database
            .database()
            .fetch_all(
                Query::select()
                    .columns(["user_id", "verifier", "expires_at_unix_nanos"].map(Alias::new))
                    .from(Alias::new("credential_links"))
                    .order_by(Alias::new("user_id"), sea_query::Order::Asc)
                    .to_owned(),
            )
            .await
            .unwrap()
    }

    async fn snapshot(
        &self,
    ) -> (
        Vec<String>,
        Vec<(String, String)>,
        Vec<(String, String, UnixNanos)>,
    ) {
        let db = self.database.database();
        let users: Vec<(String,)> = db
            .fetch_all(
                Query::select()
                    .column(Alias::new("user_id"))
                    .from(Alias::new("users"))
                    .order_by(Alias::new("user_id"), sea_query::Order::Asc)
                    .to_owned(),
            )
            .await
            .unwrap();
        let requests: Vec<(String, String)> = db
            .fetch_all(
                Query::select()
                    .columns(["user_id", "request_id"].map(Alias::new))
                    .from(Alias::new("workspace_management_requests"))
                    .order_by(Alias::new("user_id"), sea_query::Order::Asc)
                    .order_by(Alias::new("request_id"), sea_query::Order::Asc)
                    .to_owned(),
            )
            .await
            .unwrap();
        (
            users.into_iter().map(|(id,)| id).collect(),
            requests,
            self.stored_rows().await,
        )
    }
}

#[tokio::test]
async fn create_stores_only_verifier_sets_7_day_expiry_replaces_older_and_denials_write_nothing() {
    let fixture = Fixture::new().await;
    let db = fixture.database.database();
    let disabled_owner =
        provision_user(db.clone(), "user:disabled-owner", OrganizationRole::Owner).await;
    coral_test_support::set_upstream_disabled(&db, disabled_owner.user_id(), true).await;
    let removed = fixture.invite("removed@example.test").await;
    fixture.remove_member(&removed).await;

    let ada = fixture.invite("ada@example.test").await;
    let first = fixture.create(&ada).await;
    let expected_end = NOW.checked_add(CREDENTIAL_LINK_LIFETIME).unwrap();
    assert_eq!(first.expires_at, expected_end);
    let initial_rows = fixture.stored_rows().await;
    let (stored_user, stored_verifier, _) = initial_rows.first().unwrap();
    assert_eq!(
        (initial_rows.len(), stored_user.as_str()),
        (1, ada.as_str())
    );
    assert!(!stored_verifier.contains(first.value.expose()));

    // Denied create calls write nothing and leave Ada's existing link intact.
    let stranger_id = UserId::parse("user:stranger").unwrap();
    let stranger = AuthenticatedUser::without_organization_membership(stranger_id.clone());
    let non_owner = super::create(&db, &fixture.member, &ada, NOW)
        .await
        .unwrap_err();
    assert!(matches!(
        non_owner,
        CredentialLinkError::Organization(WorkspaceError::PermissionDenied(
            Denial::OrganizationOwnerRequired
        ))
    ));
    assert_eq!(
        non_owner.workspace_refusal(),
        Some(AuthorityRefusal::PermissionDenied)
    );
    assert!(matches!(
        super::create(&db, &disabled_owner, &ada, NOW).await,
        Err(CredentialLinkError::Organization(
            WorkspaceError::PermissionDenied(Denial::OrganizationOwnerRequired)
        ))
    ));
    assert!(matches!(
        super::create(&db, &stranger, &ada, NOW).await,
        Err(CredentialLinkError::Organization(
            WorkspaceError::PermissionDenied(Denial::NoOrganizationMembership)
        ))
    ));
    for target in [&stranger_id, &removed] {
        assert!(matches!(
            super::create(&db, &fixture.owner, target, NOW).await,
            Err(CredentialLinkError::Organization(
                WorkspaceError::OrganizationMembershipNotFound
            ))
        ));
    }
    assert!(matches!(
        super::create(&db, &fixture.owner, &ada, UnixNanos::new(i64::MAX)).await,
        Err(CredentialLinkError::ClockOutOfRange)
    ));
    assert_eq!(fixture.stored_rows().await, initial_rows);

    // A second link ends the first; the second still works 1 ns before 7 days.
    fixture.clock.advance(Duration::from_secs(60));
    let second = fixture.create(&ada).await;
    assert_ne!(first.value.expose(), second.value.expose());
    assert_eq!(fixture.stored_rows().await.len(), 1);
    assert!(matches!(
        fixture.consume(first.value.expose(), "Ada", FIRST_PW).await,
        Err(CredentialLinkError::InvalidLink)
    ));

    fixture
        .clock
        .set(UnixNanos::new(second.expires_at.get() - 1));
    assert_eq!(
        fixture
            .consume(second.value.expose(), "  Ada Lovelace  ", FIRST_PW)
            .await
            .unwrap(),
        ada
    );
    assert_eq!(
        fixture.check_pw(&ada, FIRST_PW).await,
        PasswordCheck::Matches
    );
    let profile = fixture.profile(&ada).await;
    assert_eq!(
        (profile.name.as_deref(), profile.email.as_deref()),
        (Some("Ada Lovelace"), Some("ada@example.test"))
    );

    let db_err = CredentialLinkError::Database(coral_db::Error::WriterBusy);
    assert!(db_err.database_error().is_some());
    let _inner = db_err.into_database_error().unwrap();
    let _other = CredentialLinkError::InvalidLink
        .into_database_error()
        .unwrap_err();
}

#[tokio::test]
async fn a_later_link_keeps_existing_password_until_used_clears_failures_revokes_grants_and_refusals_write_nothing()
 {
    let fixture = Fixture::new().await;
    let db = fixture.database.database();
    let ada = fixture.invite("ada@example.test").await;
    let bea = fixture.invite("bea@example.test").await;

    let first_link = fixture.create(&ada).await;
    assert_eq!(
        fixture
            .consume(first_link.value.expose(), "Ada Lovelace", FIRST_PW)
            .await
            .unwrap(),
        ada
    );

    let (tokens, ada_refresh) = fixture.issue_refresh_grant(&ada, "code-ada").await;
    let (_tokens2, other_refresh) = fixture.issue_refresh_grant(&bea, "code-bea").await;

    // Second use, unknown link, empty link, and expired link are refused without modifying password, name, or Refresh Grants.
    let expiring = fixture.create(&ada).await;
    assert_eq!(
        fixture.check_pw(&ada, FIRST_PW).await,
        PasswordCheck::Matches
    );
    let ada_refresh = fixture.refresh(&tokens, &ada_refresh).await.unwrap();

    for bad_link in ["", "coral_cl_unknown", first_link.value.expose()] {
        assert!(matches!(
            fixture.consume(bad_link, "Hijack", SECOND_PW).await,
            Err(CredentialLinkError::InvalidLink)
        ));
    }
    fixture.clock.advance(CREDENTIAL_LINK_LIFETIME);
    assert!(matches!(
        fixture
            .consume(expiring.value.expose(), "Hijack", SECOND_PW)
            .await,
        Err(CredentialLinkError::InvalidLink)
    ));
    assert_eq!(
        fixture.check_pw(&ada, FIRST_PW).await,
        PasswordCheck::Matches
    );
    assert_eq!(
        fixture.profile(&ada).await.name.as_deref(),
        Some("Ada Lovelace")
    );
    let ada_refresh = fixture.refresh(&tokens, &ada_refresh).await.unwrap();

    // Trigger an active sign-in wait, then consume a live link immediately (without advancing the clock):
    // it must clear both the active wait and the failed-attempt count, replace the password, update name,
    // and end Ada's Refresh Grants only.
    for _ in 0..5 {
        assert_eq!(
            sign_in_credentials::check_sign_in(
                &db,
                "ada@example.test",
                WRONG_PW,
                fixture.clock.now()
            )
            .await
            .unwrap(),
            SignInCheck::Invalid
        );
    }
    assert!(matches!(
        sign_in_credentials::check_sign_in(&db, "ada@example.test", FIRST_PW, fixture.clock.now())
            .await
            .unwrap(),
        SignInCheck::Wait(_)
    ));

    let later_link = fixture.create(&ada).await;
    assert_eq!(
        fixture
            .consume(later_link.value.expose(), "Ada Byron", SECOND_PW)
            .await
            .unwrap(),
        ada
    );
    assert_eq!(
        fixture.check_pw(&ada, FIRST_PW).await,
        PasswordCheck::DoesNotMatch
    );
    // One wrong password right after consumption must be Invalid (counter reset), never Wait.
    assert_eq!(
        sign_in_credentials::check_sign_in(&db, "ada@example.test", WRONG_PW, fixture.clock.now())
            .await
            .unwrap(),
        SignInCheck::Invalid
    );
    assert_eq!(
        sign_in_credentials::check_sign_in(&db, "ada@example.test", SECOND_PW, fixture.clock.now())
            .await
            .unwrap(),
        SignInCheck::Matched(ada.clone())
    );
    let profile = fixture.profile(&ada).await;
    assert_eq!(
        (profile.name.as_deref(), profile.email.as_deref()),
        (Some("Ada Byron"), Some("ada@example.test"))
    );
    assert_eq!(
        fixture.refresh(&tokens, &ada_refresh).await.unwrap_err(),
        TokenRefusal::InvalidGrant
    );
    fixture.refresh(&tokens, &other_refresh).await.unwrap();
}

#[tokio::test]
async fn delete_for_access_removal_deletes_only_departing_org_member_link() {
    let fixture = Fixture::new().await;
    let db = fixture.database.database();
    let workspaces = WorkspaceModule::new(db.clone());
    let ada = fixture.invite("ada@example.test").await;
    let bea = fixture.invite("bea@example.test").await;
    let _ada_link = fixture.create(&ada).await;
    let bea_link = fixture.create(&bea).await;

    let ws = workspaces
        .create(
            &change(fixture.owner.clone(), 10, 'a'),
            coral_workspace::WorkspaceDisplayName::parse("General").unwrap(),
        )
        .await
        .unwrap();
    let bea_actor = OrganizationModule::new(db.clone())
        .resolve_user_authority(&bea)
        .await
        .unwrap();
    workspaces
        .set_membership(
            &change(fixture.owner.clone(), 11, 'b'),
            ws.id(),
            &bea_actor,
            coral_workspace::WorkspaceRole::Member,
        )
        .await
        .unwrap();

    // Workspace removal deletes nothing.
    let ws_ctx = change(fixture.owner.clone(), 12, 'c');
    let mut tx = db.begin().await.unwrap();
    let prepared_ws = workspaces
        .prepare_access_removal_in_transaction(
            &mut tx,
            &ws_ctx,
            AccessRemovalTarget::WorkspaceMember(ws.id(), &bea, &IfMatch::any()),
        )
        .await
        .unwrap();
    super::delete_for_access_removal_in_transaction(&mut tx, &ws_ctx, &prepared_ws)
        .await
        .unwrap();
    workspaces
        .apply_access_removal_in_transaction(&mut tx, &ws_ctx, prepared_ws)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(fixture.stored_rows().await.len(), 2);

    // A removal prepared in another transaction is rejected without writing.
    let org_ctx = change(fixture.owner.clone(), 13, 'd');
    let any = IfMatch::any();
    let org_target = || AccessRemovalTarget::OrganizationMember {
        user: &bea,
        if_match: &any,
        transfer_to: None,
    };
    let mut tx = db.begin().await.unwrap();
    let stale_prepared = workspaces
        .prepare_access_removal_in_transaction(&mut tx, &org_ctx, org_target())
        .await
        .unwrap();
    drop(tx);
    let mut other_tx = db.begin().await.unwrap();
    assert!(matches!(
        super::delete_for_access_removal_in_transaction(&mut other_tx, &org_ctx, &stale_prepared)
            .await,
        Err(crate::Error::Organization(
            WorkspaceError::AccessRemovalMismatch
        ))
    ));
    other_tx.commit().await.unwrap();
    assert_eq!(fixture.stored_rows().await.len(), 2);

    // Organization removal deletes Bea's row and keeps Ada's.
    let mut tx = db.begin().await.unwrap();
    let prepared_org = workspaces
        .prepare_access_removal_in_transaction(&mut tx, &org_ctx, org_target())
        .await
        .unwrap();
    super::delete_for_access_removal_in_transaction(&mut tx, &org_ctx, &prepared_org)
        .await
        .unwrap();
    workspaces
        .apply_access_removal_in_transaction(&mut tx, &org_ctx, prepared_org)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let rows = fixture.stored_rows().await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows.first().unwrap().0, ada.as_str());
    assert!(matches!(
        fixture
            .consume(bea_link.value.expose(), "Bea", SECOND_PW)
            .await,
        Err(CredentialLinkError::InvalidLink)
    ));
}

#[tokio::test]
async fn consume_refuses_removed_membership_and_corrupt_rows_without_writing() {
    let fixture = Fixture::new().await;
    let bea = fixture.invite("bea@example.test").await;
    let removed_link = fixture.create(&bea).await;
    fixture.remove_member(&bea).await;
    let before_removed = fixture.stored_rows().await;
    assert!(matches!(
        fixture
            .consume(removed_link.value.expose(), "Bea", SECOND_PW)
            .await,
        Err(CredentialLinkError::InvalidLink)
    ));
    assert_eq!(fixture.stored_rows().await, before_removed);
    assert_eq!(
        fixture.check_pw(&bea, SECOND_PW).await,
        PasswordCheck::NoCredential
    );

    let corrupt_link = "coral_cl_corrupt_fixture";
    let verifier = Verifier::of_non_empty(corrupt_link);
    let end = fixture
        .clock
        .now()
        .checked_add(CREDENTIAL_LINK_LIFETIME)
        .unwrap()
        .get();
    fixture.database.execute_fixture_sql(&format!(
        "INSERT INTO credential_links (user_id, verifier, expires_at_unix_nanos) VALUES ('', '{}', {end})",
        verifier.as_str()
    )).await.unwrap();
    let before_corrupt = fixture.stored_rows().await;
    assert!(matches!(
        fixture.consume(corrupt_link, "Bea", SECOND_PW).await,
        Err(CredentialLinkError::CorruptData)
    ));
    assert_eq!(fixture.stored_rows().await, before_corrupt);
}

#[tokio::test(flavor = "multi_thread")]
async fn two_concurrent_consumes_of_one_link_commit_only_once() {
    let fixture = Fixture::new().await;
    let ada = fixture.invite("ada@example.test").await;
    let link = fixture.create(&ada).await;

    let (first, second) = tokio::join!(
        fixture.consume(link.value.expose(), "First Name", FIRST_PW),
        fixture.consume(link.value.expose(), "Second Name", SECOND_PW),
    );
    let (winner_pw, winner_name, loser_err) = match (first, second) {
        (Ok(user), Err(err)) => {
            assert_eq!(user, ada);
            (FIRST_PW, "First Name", err)
        }
        (Err(err), Ok(user)) => {
            assert_eq!(user, ada);
            (SECOND_PW, "Second Name", err)
        }
        other => panic!("exactly one consume must commit: {other:?}"),
    };
    assert!(
        matches!(loser_err, CredentialLinkError::InvalidLink),
        "{loser_err:?}"
    );
    assert_eq!(
        fixture.check_pw(&ada, winner_pw).await,
        PasswordCheck::Matches
    );
    assert_eq!(
        fixture.profile(&ada).await.name.as_deref(),
        Some(winner_name)
    );
}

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
    let issued = fixture.create(fixture.member.user_id()).await;
    let raw = issued.value.expose().to_owned();
    let verifier = Verifier::of_non_empty(&raw);
    let stored_verifier = fixture.stored_rows().await.first().unwrap().1.clone();

    let outputs = [
        format!("{issued:?} {:?} {verifier:?}", issued.value),
        format!("{:?}", fixture.consume(&raw, "Ada", FIRST_PW).await),
        format!("{:?}", fixture.consume(&raw, "Ada", FIRST_PW).await),
        format!("{0:?} {0}", CredentialLinkError::InvalidLink),
        format!("{0:?} {0}", CredentialLinkError::NotAllowedBySignIn),
        format!("{0:?} {0}", CredentialLinkError::Hashing),
        format!("{0:?} {0}", CredentialLinkError::ClockOutOfRange),
        format!("{0:?} {0}", CredentialLinkError::Generation),
        format!("{0:?} {0}", CredentialLinkError::CorruptData),
        export.text(),
    ];
    for output in outputs {
        for secret in [
            raw.as_str(),
            stored_verifier.as_str(),
            FIRST_PW,
            "coral_cl_",
        ] {
            assert!(!output.contains(secret), "{secret} leaked in: {output}");
        }
    }
}

// Catches: `invite` committing a User or consuming `RequestId` when Credential
// Link creation fails, omitting the trimmed profile or 7-day link, or writing
// on Owner, duplicate-email, or `RequestId` replay refusals.
#[tokio::test]
async fn invite_creates_user_and_link_atomically_and_leaves_no_partial_state_on_refusal() {
    let fixture = Fixture::new().await;
    let db = fixture.database.database();
    let directory = UserDirectory::new(db.clone());
    let ctx = |actor: &AuthenticatedUser, at: UnixNanos| {
        coral_workspace::ChangeContext::new(
            actor.clone(),
            at,
            coral_workspace::TraceId::current_or_new(),
        )
    };

    // Overflowing 7-day expiry neither creates a User nor claims `req`.
    let req = RequestId::generate();
    assert!(matches!(
        super::invite(
            &db,
            &ctx(&fixture.owner, UnixNanos::new(i64::MAX)),
            &req,
            "Ada@Example.test"
        )
        .await,
        Err(CredentialLinkError::ClockOutOfRange)
    ));
    let owner_ctx = ctx(&fixture.owner, NOW);
    let (listed, invited_link) = super::invite(&db, &owner_ctx, &req, "  Ada@Example.test ")
        .await
        .unwrap();
    let ada = listed.membership.user_id().clone();
    assert_eq!(
        invited_link.expires_at,
        NOW.checked_add(CREDENTIAL_LINK_LIFETIME).unwrap()
    );
    assert_eq!(listed.membership.role(), OrganizationRole::Member);
    assert_eq!(listed.profile.email.as_deref(), Some("Ada@Example.test"));
    assert_eq!(
        (listed.has_sign_in_credential, listed.has_user_identifier),
        (false, false)
    );

    let before_refusals = (
        directory
            .list_organization_memberships(
                &fixture.owner,
                &coral_test_support::page_request(None, 100),
            )
            .await
            .unwrap()
            .items,
        fixture.snapshot().await,
    );
    let reusable = RequestId::generate();
    assert!(matches!(
        super::invite(
            &db,
            &ctx(&fixture.member, NOW),
            &reusable,
            "bea@example.test"
        )
        .await,
        Err(CredentialLinkError::Organization(
            WorkspaceError::PermissionDenied(Denial::OrganizationOwnerRequired)
        ))
    ));
    assert!(matches!(
        super::invite(&db, &owner_ctx, &req, "bea@example.test").await,
        Err(CredentialLinkError::Organization(
            WorkspaceError::RequestAlreadyApplied
        ))
    ));
    assert!(matches!(
        super::invite(&db, &owner_ctx, &reusable, "ada@EXAMPLE.test").await,
        Err(CredentialLinkError::Organization(WorkspaceError::EmailHeld(ref h))) if h == &ada
    ));
    assert_eq!(
        (
            directory
                .list_organization_memberships(
                    &fixture.owner,
                    &coral_test_support::page_request(None, 100),
                )
                .await
                .unwrap()
                .items,
            fixture.snapshot().await,
        ),
        before_refusals
    );
    super::invite(&db, &owner_ctx, &reusable, "bea@example.test")
        .await
        .unwrap();
    assert_eq!(
        fixture
            .consume(invited_link.value.expose(), "Ada Lovelace", FIRST_PW)
            .await
            .unwrap(),
        ada
    );
}

// Catches: `issue` violating Owner or target-existence checks, `CredentialLinkIssuance`,
// the post-IdP-move recovery rule (`has_sign_in_credential && !has_user_identifier`),
// denied calls claiming `RequestId`, or retries after target state changes
// losing `RequestAlreadyApplied`.
#[tokio::test]
async fn issue_enforces_owner_issuance_policy_and_request_id_once() {
    use super::CredentialLinkIssuance as Policy;

    let fixture = Fixture::new().await;
    let db = fixture.database.database();
    let owner_ctx = change(fixture.owner.clone(), NOW.get(), 'a');
    let (listed, invited_link) =
        super::invite(&db, &owner_ctx, &RequestId::generate(), "ada@example.test")
            .await
            .unwrap();
    let ada = listed.membership.user_id().clone();
    fixture
        .consume(invited_link.value.expose(), "Ada Lovelace", FIRST_PW)
        .await
        .unwrap();
    let uncredentialed = fixture.invite("uncredentialed@example.test").await;
    let removed = fixture.invite("removed@example.test").await;
    fixture.remove_member(&removed).await;
    let absent = UserId::parse("absent-user").unwrap();
    let (oidc_joined, both_user) = (
        fixture.provision_oidc("oidc-sub").await,
        fixture.provision_oidc("both-sub").await,
    );
    let hash = NewPassword::parse(FIRST_PW).unwrap().hash().await.unwrap();
    let mut tx = db.begin().await.unwrap();
    sign_in_credentials::set_in_transaction(&mut tx, &both_user, &hash, NOW)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let before_refusals = fixture.snapshot().await;
    let denied_req = RequestId::generate();
    let owner_issue = async |target: &UserId, req: &RequestId, policy: Policy| {
        super::issue(&db, &fixture.owner, target, req, policy, NOW).await
    };
    for policy in [
        Policy::Off,
        Policy::UnjoinedCredentialHolders,
        Policy::BuiltIn,
    ] {
        let res = super::issue(&db, &fixture.member, &ada, &denied_req, policy, NOW).await;
        assert!(matches!(
            res,
            Err(CredentialLinkError::Organization(
                WorkspaceError::PermissionDenied(Denial::OrganizationOwnerRequired)
            ))
        ));
    }
    for target in [&absent, &removed] {
        let res = owner_issue(target, &denied_req, Policy::BuiltIn).await;
        assert!(matches!(
            res,
            Err(CredentialLinkError::Organization(
                WorkspaceError::OrganizationMembershipNotFound
            ))
        ));
    }
    for (policy, target) in [
        (Policy::Off, &ada),
        (Policy::Off, &uncredentialed),
        (Policy::UnjoinedCredentialHolders, &uncredentialed),
        (Policy::UnjoinedCredentialHolders, &oidc_joined),
        (Policy::UnjoinedCredentialHolders, &both_user),
        (Policy::BuiltIn, &oidc_joined),
        (Policy::BuiltIn, &both_user),
    ] {
        let res = owner_issue(target, &denied_req, policy).await;
        assert!(matches!(res, Err(CredentialLinkError::NotAllowedBySignIn)));
    }
    assert_eq!(fixture.snapshot().await, before_refusals);

    let ada_req = RequestId::generate();
    for (policy, target, req) in [
        (Policy::BuiltIn, &uncredentialed, &denied_req),
        (Policy::UnjoinedCredentialHolders, &ada, &ada_req),
    ] {
        let issued = owner_issue(target, req, policy).await.unwrap();
        assert_eq!(
            issued.expires_at,
            NOW.checked_add(CREDENTIAL_LINK_LIFETIME).unwrap()
        );
        assert_eq!(
            fixture
                .consume(issued.value.expose(), "Updated", SECOND_PW)
                .await
                .unwrap(),
            *target
        );
    }
    let mut tx = db.begin().await.unwrap();
    sign_in_credentials::delete_in_transaction(&mut tx, &ada)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let before_replay = fixture.snapshot().await;
    let replayed = owner_issue(&ada, &ada_req, Policy::UnjoinedCredentialHolders).await;
    assert!(matches!(
        replayed,
        Err(CredentialLinkError::Organization(
            WorkspaceError::RequestAlreadyApplied
        ))
    ));
    assert_eq!(fixture.snapshot().await, before_replay);
}

// Catches: `CredentialLinkIssuance::for_sign_in` allowing Credential Links when
// sign-in is off or confusing Built-in Sign-in with post-IdP-move recovery.
#[test]
fn credential_link_issuance_follows_sign_in_and_invite_mode() {
    use super::CredentialLinkIssuance as Policy;
    use coral_workspace::InviteMode;

    for (signs_in, mode, expected) in [
        (false, InviteMode::None, Policy::Off),
        (false, InviteMode::IdentityProvider, Policy::Off),
        (false, InviteMode::CredentialLink, Policy::Off),
        (true, InviteMode::CredentialLink, Policy::BuiltIn),
        (
            true,
            InviteMode::IdentityProvider,
            Policy::UnjoinedCredentialHolders,
        ),
        (true, InviteMode::None, Policy::UnjoinedCredentialHolders),
    ] {
        assert_eq!(Policy::for_sign_in(signs_in, mode), expected);
    }
}

async fn seed_owner_recovery_people(fixture: &Fixture) {
    let db = fixture.database.database();
    let disabled_owner =
        provision_user(db.clone(), "user:disabled-owner", OrganizationRole::Owner).await;
    let removed_owner =
        provision_user(db.clone(), "user:removed-owner", OrganizationRole::Owner).await;
    let dup_owner_a = provision_user(db.clone(), "user:dup-owner-a", OrganizationRole::Owner).await;
    let dup_owner_b = provision_user(db.clone(), "user:dup-owner-b", OrganizationRole::Owner).await;

    let mut tx = db.begin().await.unwrap();
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    for (user, email) in [
        (fixture.owner.user_id(), "Owner@Example.Test"),
        (fixture.member.user_id(), "member@example.test"),
        (disabled_owner.user_id(), "disabled@example.test"),
        (removed_owner.user_id(), "removed@example.test"),
        (dup_owner_a.user_id(), "dup@example.test"),
        (dup_owner_b.user_id(), "DUP@example.test"),
    ] {
        OrganizationModule::refresh_profile_in_transaction(
            &mut tx,
            user,
            coral_workspace::VerifiedUserProfile::new(Some("Person"), Some(email), None, None),
            UnixNanos::new(10),
        )
        .await
        .unwrap();
    }
    tx.commit().await.unwrap();
    coral_test_support::set_upstream_disabled(&db, disabled_owner.user_id(), true).await;
    fixture.remove_member(removed_owner.user_id()).await;
}

#[tokio::test]
async fn recover_owner_issues_a_consumable_link_replaces_older_and_refusals_write_nothing() {
    let fixture = Fixture::new().await;
    let db = fixture.database.database();
    seed_owner_recovery_people(&fixture).await;

    // Seed an existing password for the enabled Owner.
    let first = super::recover_owner(&db, "  owner@EXAMPLE.test  ", fixture.clock.now())
        .await
        .unwrap();
    assert_eq!(
        first.expires_at,
        NOW.checked_add(CREDENTIAL_LINK_LIFETIME).unwrap()
    );
    assert_eq!(
        fixture
            .consume(first.value.expose(), "Owner Name", FIRST_PW)
            .await
            .unwrap(),
        *fixture.owner.user_id()
    );
    assert_eq!(
        fixture.check_pw(fixture.owner.user_id(), FIRST_PW).await,
        PasswordCheck::Matches
    );

    // Issue a recovery link, verify existing password still works until used.
    let old_recovery = super::recover_owner(&db, "owner@example.test", fixture.clock.now())
        .await
        .unwrap();
    assert_eq!(
        fixture.check_pw(fixture.owner.user_id(), FIRST_PW).await,
        PasswordCheck::Matches
    );
    let rows_before_refusals = fixture.stored_rows().await;

    // Refusals write nothing and leave the existing link intact.
    for unknown in [
        "",
        "nobody@example.test",
        "member@example.test",
        "removed@example.test",
    ] {
        assert!(
            matches!(
                super::recover_owner(&db, unknown, fixture.clock.now()).await,
                Err(super::OwnerRecoveryError::NoOwner)
            ),
            "{unknown:?}"
        );
    }
    assert!(matches!(
        super::recover_owner(&db, "disabled@example.test", fixture.clock.now()).await,
        Err(super::OwnerRecoveryError::OwnerDisabled)
    ));
    assert!(matches!(
        super::recover_owner(&db, "dup@example.test", fixture.clock.now()).await,
        Err(super::OwnerRecoveryError::AmbiguousEmail)
    ));
    assert!(matches!(
        super::recover_owner(&db, "owner@example.test", UnixNanos::new(i64::MAX)).await,
        Err(super::OwnerRecoveryError::ClockOutOfRange)
    ));
    assert_eq!(fixture.stored_rows().await, rows_before_refusals);

    // A second recovery link replaces the first and consumes cleanly to set a new password.
    fixture.clock.advance(Duration::from_secs(60));
    let replacement = super::recover_owner(&db, "OWNER@example.test", fixture.clock.now())
        .await
        .unwrap();
    assert_ne!(old_recovery.value.expose(), replacement.value.expose());
    assert_eq!(fixture.stored_rows().await.len(), 1);
    assert!(matches!(
        fixture
            .consume(old_recovery.value.expose(), "Owner", SECOND_PW)
            .await,
        Err(CredentialLinkError::InvalidLink)
    ));
    assert_eq!(
        fixture
            .consume(replacement.value.expose(), "Owner Recovered", SECOND_PW)
            .await
            .unwrap(),
        *fixture.owner.user_id()
    );
    assert_eq!(
        fixture.check_pw(fixture.owner.user_id(), SECOND_PW).await,
        PasswordCheck::Matches
    );

    let db_err = super::OwnerRecoveryError::Database(coral_db::Error::WriterBusy);
    assert!(db_err.database_error().is_some());
    assert!(db_err.workspace_refusal().is_none());
    let _inner = db_err.into_database_error().unwrap();
    let _other = super::OwnerRecoveryError::NoOwner
        .into_database_error()
        .unwrap_err();
}

#[tokio::test]
async fn inspect_reads_profile_and_credential_state_without_consuming_and_refuses_unusable_links() {
    let fixture = Fixture::new().await;
    let db = fixture.database.database();
    let ada = fixture.invite("ada@example.test").await;
    let first = fixture.create(&ada).await;

    let inspected = super::inspect(
        &db,
        first.value.expose(),
        CredentialLinkEligibility::AnyMember,
        fixture.clock.now(),
    )
    .await
    .unwrap();
    assert_eq!(
        inspected,
        InspectedCredentialLink {
            email: Some("ada@example.test".into()),
            name: None,
            has_sign_in_credential: false,
        }
    );
    // Inspecting does not consume the link; consuming it works and marks the User as holding a password.
    assert_eq!(
        fixture
            .consume(first.value.expose(), "Ada Lovelace", FIRST_PW)
            .await
            .unwrap(),
        ada
    );
    assert!(matches!(
        super::inspect(
            &db,
            first.value.expose(),
            CredentialLinkEligibility::AnyMember,
            fixture.clock.now(),
        )
        .await,
        Err(CredentialLinkError::InvalidLink)
    ));

    // A later link for the same User reports their existing name and that they already have a password.
    let reset = fixture.create(&ada).await;
    let inspected_reset = super::inspect(
        &db,
        reset.value.expose(),
        CredentialLinkEligibility::AnyMember,
        fixture.clock.now(),
    )
    .await
    .unwrap();
    assert_eq!(
        inspected_reset,
        InspectedCredentialLink {
            email: Some("ada@example.test".into()),
            name: Some("Ada Lovelace".into()),
            has_sign_in_credential: true,
        }
    );

    // Unknown, empty, replaced, expired, and removed-User links are all refused with InvalidLink.
    let replacement = fixture.create(&ada).await;
    for bad in ["", "coral_cl_unknown", reset.value.expose()] {
        assert!(matches!(
            super::inspect(
                &db,
                bad,
                CredentialLinkEligibility::AnyMember,
                fixture.clock.now(),
            )
            .await,
            Err(CredentialLinkError::InvalidLink)
        ));
    }
    assert!(matches!(
        super::inspect(
            &db,
            replacement.value.expose(),
            CredentialLinkEligibility::AnyMember,
            replacement.expires_at,
        )
        .await,
        Err(CredentialLinkError::InvalidLink)
    ));

    let bea = fixture.invite("bea@example.test").await;
    let bea_link = fixture.create(&bea).await;
    fixture.remove_member(&bea).await;
    assert!(matches!(
        super::inspect(
            &db,
            bea_link.value.expose(),
            CredentialLinkEligibility::AnyMember,
            fixture.clock.now(),
        )
        .await,
        Err(CredentialLinkError::InvalidLink)
    ));
}

#[tokio::test]
async fn unjoined_credential_holder_eligibility_permits_only_credentialed_users_without_identifiers()
 {
    let fixture = Fixture::new().await;
    let db = fixture.database.database();

    let invited = fixture.invite("invited@example.test").await;
    let invited_link = fixture.create(&invited).await;

    let unjoined = fixture
        .set_password("unjoined@example.test", "Unjoined", FIRST_PW)
        .await;
    let unjoined_link = fixture.create(&unjoined).await;

    let with_subject = fixture
        .set_password("subject@example.test", "With Subject", FIRST_PW)
        .await;
    fixture
        .bind_identity(
            &with_subject,
            crate::UpstreamIdentity::Oidc {
                issuer: "https://idp.example.test",
                subject: "sub-1",
            },
        )
        .await;
    let subject_link = fixture.create(&with_subject).await;

    let with_name_id = fixture
        .set_password("saml@example.test", "With NameId", FIRST_PW)
        .await;
    fixture
        .bind_identity(&with_name_id, crate::UpstreamIdentity::NameId("name-id-1"))
        .await;
    let name_id_link = fixture.create(&with_name_id).await;

    let legacy_subject = fixture
        .set_password("legacy@example.test", "Legacy", FIRST_PW)
        .await;
    fixture
        .database
        .execute_fixture_sql(&format!(
            "UPDATE users SET issuer = 'https://idp.example.test', subject = 'legacy-sub' WHERE user_id = '{}'",
            legacy_subject.as_str()
        ))
        .await
        .unwrap();
    let legacy_link = fixture.create(&legacy_subject).await;

    let rows_before = fixture.stored_rows().await;
    let mode = CredentialLinkEligibility::UnjoinedCredentialHolder;
    for (case, link, user, expected_pw) in [
        ("no credential", &invited_link, &invited, None),
        ("oidc subject", &subject_link, &with_subject, Some(FIRST_PW)),
        ("saml name_id", &name_id_link, &with_name_id, Some(FIRST_PW)),
        (
            "legacy users.subject",
            &legacy_link,
            &legacy_subject,
            Some(FIRST_PW),
        ),
    ] {
        fixture
            .assert_ineligible(case, link.value.expose(), user, expected_pw)
            .await;
    }
    assert_eq!(fixture.stored_rows().await, rows_before);

    let inspected = super::inspect(&db, unjoined_link.value.expose(), mode, fixture.clock.now())
        .await
        .unwrap();
    assert_eq!(
        inspected,
        InspectedCredentialLink {
            email: Some("unjoined@example.test".into()),
            name: Some("Unjoined".into()),
            has_sign_in_credential: true,
        }
    );
    let consumed = fixture
        .consume_eligible(
            unjoined_link.value.expose(),
            "Unjoined Updated",
            SECOND_PW,
            mode,
        )
        .await
        .unwrap();
    assert_eq!(consumed, unjoined);
    assert_eq!(
        fixture.check_pw(&unjoined, SECOND_PW).await,
        PasswordCheck::Matches
    );
    assert_eq!(
        fixture.profile(&unjoined).await.name.as_deref(),
        Some("Unjoined Updated")
    );
}

#[test]
fn credential_link_url_uses_canonical_path_query_and_redacts_debug() {
    let base = url::Url::parse("https://auth.example.test/ignored?old=1#frag").unwrap();
    let secret = "coral_cl_abc+1/2=";
    let url = super::credential_link_url(&base, secret);
    let expected = "https://auth.example.test/credential-link?value=coral_cl_abc%2B1%2F2%3D";
    assert_eq!(url.expose(), expected);
    let debug = format!("{url:?}");
    assert!(!debug.contains(secret));
    assert!(!debug.contains("coral_cl_"));
    assert_eq!(url.into_zeroizing().as_str(), expected);
}

async fn seed_directory_user(
    fixture: &Fixture,
    email: &str,
    kind: crate::DirectoryIdentifierKind,
    value: &str,
    initial_name: Option<&str>,
) -> UserId {
    let db = fixture.database.database();
    let user = fixture.invite(email).await;
    let mut tx = db.begin().await.unwrap();
    if let Some(name) = initial_name {
        OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
            .await
            .unwrap();
        OrganizationModule::set_profile_name_in_transaction(
            &mut tx,
            &user,
            &ProfileName::parse(name).unwrap(),
        )
        .await
        .unwrap();
    }
    UserDirectory::set_directory_identifier_in_transaction(&mut tx, &user, kind, value, NOW)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    user
}

// Catches: Credential Link issuance or post-move eligibility treating Directory
// identifiers as sign-in identifiers, or consuming a Credential Link
// overwriting a Directory-controlled profile name.
#[tokio::test]
async fn directory_identifier_users_remain_credential_link_eligible_and_keep_profile_name() {
    use super::CredentialLinkIssuance as Policy;
    use crate::DirectoryIdentifierKind as DirKind;

    let fixture = Fixture::new().await;
    let db = fixture.database.database();
    let cases = [
        (
            "directory_user_name with name",
            "ada@dir.test",
            DirKind::UserName,
            "ada@example.test",
            Some("Ada Directory"),
        ),
        (
            "directory_external_id without name",
            "bea@dir.test",
            DirKind::ExternalId,
            "ext-bea",
            None,
        ),
    ];

    for (case, email, kind, value, initial_name) in cases {
        let user = seed_directory_user(&fixture, email, kind, value, initial_name).await;
        let issue = |policy| {
            let db = db.clone();
            let owner = fixture.owner.clone();
            let user = user.clone();
            let now = fixture.clock.now();
            async move { super::issue(&db, &owner, &user, &RequestId::generate(), policy, now).await }
        };

        let built_in_link = issue(Policy::BuiltIn).await.unwrap();
        assert_eq!(
            fixture
                .consume(built_in_link.value.expose(), "Submitted Name", FIRST_PW)
                .await
                .unwrap(),
            user,
            "{case}"
        );
        assert_eq!(
            fixture.check_pw(&user, FIRST_PW).await,
            PasswordCheck::Matches
        );
        assert_eq!(fixture.profile(&user).await.name.as_deref(), initial_name);

        let recovery_link = issue(Policy::UnjoinedCredentialHolders).await.unwrap();
        let inspected = super::inspect(
            &db,
            recovery_link.value.expose(),
            CredentialLinkEligibility::UnjoinedCredentialHolder,
            fixture.clock.now(),
        )
        .await
        .unwrap();
        assert_eq!(
            (inspected.name.as_deref(), inspected.has_sign_in_credential),
            (initial_name, true)
        );
        assert_eq!(
            fixture
                .consume_eligible(
                    recovery_link.value.expose(),
                    "Another Submitted Name",
                    SECOND_PW,
                    CredentialLinkEligibility::UnjoinedCredentialHolder,
                )
                .await
                .unwrap(),
            user
        );
        assert_eq!(
            fixture.check_pw(&user, SECOND_PW).await,
            PasswordCheck::Matches
        );
        assert_eq!(fixture.profile(&user).await.name.as_deref(), initial_name);

        fixture
            .bind_identity(&user, crate::UpstreamIdentity::NameId(value))
            .await;
        assert!(matches!(
            issue(Policy::UnjoinedCredentialHolders).await,
            Err(CredentialLinkError::NotAllowedBySignIn)
        ));
        let after_bind_link = fixture.create(&user).await;
        fixture
            .assert_ineligible(case, after_bind_link.value.expose(), &user, Some(SECOND_PW))
            .await;
    }
}

// Catches: `credential_links::delete_in_transaction` leaving a live link usable
// or failing when called with no link present.
#[tokio::test]
async fn delete_in_transaction_retires_live_link_and_is_idempotent() {
    let fixture = Fixture::new().await;
    let db = fixture.database.database();
    let user = fixture.invite("delete.link@example.test").await;
    let link = fixture.create(&user).await;

    let mut tx = db.begin().await.unwrap();
    super::delete_in_transaction(&mut tx, &user).await.unwrap();
    super::delete_in_transaction(&mut tx, &user).await.unwrap();
    tx.commit().await.unwrap();

    assert!(matches!(
        super::inspect(
            &db,
            link.value.expose(),
            CredentialLinkEligibility::AnyMember,
            fixture.clock.now(),
        )
        .await,
        Err(CredentialLinkError::InvalidLink)
    ));
}
