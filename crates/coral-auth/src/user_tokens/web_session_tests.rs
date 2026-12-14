#![expect(
    clippy::indexing_slicing,
    reason = "fixtures index the claims of tokens they just minted"
)]
use std::time::Duration;

use super::tests::{CLIENT, Fixture, IDP_ISSUER, IDP_SUBJECT, NOW, REEF, SECOND, refresh_token};
use super::{AccessTarget, TokenRefusal, WebSessionToken};
use crate::oauth_clients::test_support::rewrite_past_checks;

const HOUR: Duration = Duration::from_hours(1);

impl Fixture {
    /// Signs in to Reef with a refresh-eligible client and returns the
    /// refresh token Reef would hand to its web session.
    async fn reef_refresh_token(&self) -> String {
        refresh_token(&self.sign_in(REEF, AccessTarget::Reef, true).await.unwrap())
    }

    /// Starts a web session from a fresh Reef sign-in and returns its handle.
    async fn web_session(&self, max_age: Duration) -> String {
        self.web_session_at(max_age, NOW).await
    }

    /// [`Self::web_session`], signing in at `now`.
    async fn web_session_at(&self, max_age: Duration, now: i64) -> String {
        let issued = self
            .sign_in_at(REEF, AccessTarget::Reef, true, now)
            .await
            .unwrap();
        self.tokens
            .start_web_session(
                &refresh_token(&issued),
                &self.client,
                max_age,
                coral_db::UnixNanos::new(now + SECOND),
            )
            .await
            .unwrap()
            .handle
            .expose()
            .to_owned()
    }

    async fn session_token(&self, handle: &str, now: i64) -> Result<WebSessionToken, TokenRefusal> {
        self.tokens
            .web_session_token(handle, &self.client, coral_db::UnixNanos::new(now))
            .await
    }
}

fn claims(token: &WebSessionToken) -> serde_json::Value {
    jsonwebtoken::dangerous::insecure_decode::<serde_json::Value>(&token.access_token.access_token)
        .unwrap()
        .claims
}

#[tokio::test]
async fn a_write_requires_a_live_web_session_even_if_its_access_token_still_works() {
    let fixture = Fixture::new().await;
    let handle = fixture.web_session(HOUR).await;
    let digest = super::digest(&handle).unwrap();
    let db = fixture.database.database();
    for signed_out in [false, true] {
        if signed_out {
            fixture
                .tokens
                .end_web_session(&handle, &fixture.client)
                .await
                .unwrap();
        }
        let mut tx = db.begin().await.unwrap();
        let held = super::hold_web_session_in_transaction(
            &mut tx,
            fixture.user.user_id(),
            &digest,
            coral_db::UnixNanos::new(NOW + 2 * SECOND),
        )
        .await
        .unwrap();
        assert_eq!(held, !signed_out);
        tx.commit().await.unwrap();
    }
}

/// A web session mints Reef access tokens for its User on every request, and
/// ending it stops them.
#[tokio::test]
async fn a_web_session_mints_reef_tokens_until_it_ends() {
    let fixture = Fixture::new().await;
    let now = NOW;
    let handle = fixture.web_session_at(HOUR, now).await;
    assert!(handle.starts_with("coral_ws_"));
    for at in [2, 3] {
        let token = fixture
            .session_token(&handle, now + at * SECOND)
            .await
            .unwrap();
        let claims = claims(&token);
        assert_eq!(claims["aud"], "reef");
        assert_eq!(claims["sub"], fixture.user.user_id().as_str());
        assert_eq!(claims["idp_iss"], IDP_ISSUER);
        assert_eq!(claims["idp_sub"], IDP_SUBJECT);
        assert!(claims.get("workspace_id").is_none());
    }
    let issued = fixture
        .session_token(&handle, now + 4 * SECOND)
        .await
        .unwrap();
    fixture
        .tokens
        .end_web_session(&handle, &fixture.client)
        .await
        .unwrap();
    assert_eq!(
        fixture.session_token(&handle, now + 5 * SECOND).await.err(),
        Some(TokenRefusal::InvalidGrant)
    );
    // Ending a session ends refresh only: a token minted before keeps its
    // expiry and its live authority checks.
    let (reef, _now) = fixture
        .authentication()
        .authenticate_user(Some(&issued.access_token.access_token), "reef")
        .await
        .expect("the earlier token still authenticates");
    assert_eq!(
        reef.principal().id().as_str(),
        fixture.user.user_id().as_str()
    );
}

/// Only a Reef grant, presented by its own client, can back a web session; a
/// refused start changes nothing.
#[tokio::test]
async fn only_a_reef_grant_from_its_own_client_starts_a_session() {
    let fixture = Fixture::new().await;
    let mcp = refresh_token(
        &fixture
            .sign_in(
                &fixture.workspace_resource(),
                AccessTarget::PrivateMcp(fixture.workspace.clone()),
                true,
            )
            .await
            .unwrap(),
    );
    let reef = fixture.reef_refresh_token().await;
    for (case, token, client) in [
        ("an MCP grant", mcp.as_str(), &fixture.client),
        ("another client", reef.as_str(), &fixture.other),
        ("an unknown token", "coral_rt_unknown", &fixture.client),
    ] {
        assert_eq!(
            fixture
                .tokens
                .start_web_session(token, client, HOUR, coral_db::UnixNanos::new(NOW + SECOND))
                .await
                .err(),
            Some(TokenRefusal::InvalidGrant),
            "{case}"
        );
    }
    for token in [mcp, reef] {
        fixture
            .refresh(&token, NOW + 2 * SECOND)
            .await
            .expect("a refused start spends nothing");
    }
}

/// Starting a session spends the refresh token: presenting it again is a
/// replay that ends the grant, and the session with it.
#[tokio::test]
async fn the_spent_refresh_token_cannot_outlive_its_session() {
    let fixture = Fixture::new().await;
    let token = fixture.reef_refresh_token().await;
    let handle = fixture
        .tokens
        .start_web_session(
            &token,
            &fixture.client,
            HOUR,
            coral_db::UnixNanos::new(NOW + SECOND),
        )
        .await
        .unwrap()
        .handle;
    assert_eq!(
        fixture.refresh(&token, NOW + 2 * SECOND).await.err(),
        Some(TokenRefusal::InvalidGrant)
    );
    assert_eq!(
        fixture
            .session_token(handle.expose(), NOW + 3 * SECOND)
            .await
            .err(),
        Some(TokenRefusal::InvalidGrant)
    );
    assert_eq!(format!("{handle:?}"), "WebSessionHandle(<redacted>)");
}

/// A session ends at its own maximum age or its grant's absolute expiry,
/// whichever comes first, and none of its tokens outlives it.
#[tokio::test]
async fn a_session_ends_at_the_earlier_of_its_age_and_its_grant() {
    for (grant_lifetime, max_age, ends_after) in [
        (Duration::from_hours(24), Duration::from_secs(10), 10),
        (Duration::from_secs(5), HOUR, 5),
        // A request for more than a year is shortened to one.
        (
            Duration::from_hours(24 * 730),
            Duration::from_hours(24 * 3650),
            365 * 24 * 3600,
        ),
    ] {
        let fixture = Fixture::with_lifetime(grant_lifetime).await;
        let handle = fixture.web_session(max_age).await;
        // The grant started at NOW and the session one second later.
        let session_end = NOW
            + SECOND
            + i64::try_from(max_age.min(Duration::from_hours(24 * 365)).as_nanos()).unwrap();
        let grant_end = NOW + 1 + i64::try_from(grant_lifetime.as_nanos()).unwrap();
        let end = session_end.min(grant_end);
        // Tokens carry whole seconds, so the session's last usable instant
        // is just before its last second.
        let last_second = (end / SECOND) * SECOND;
        let token = fixture
            .session_token(&handle, last_second - 1)
            .await
            .unwrap();
        assert_eq!(token.session_expires_at.get(), end, "{ends_after}s");
        let exp = claims(&token)["exp"].as_i64().unwrap();
        assert!(
            exp <= end / SECOND,
            "{ends_after}s: token outlives its session"
        );
        assert_eq!(
            fixture.session_token(&handle, end).await.err(),
            Some(TokenRefusal::InvalidGrant),
            "{ends_after}s"
        );
        // Its last second is a refusal too, never an issuance failure.
        assert_eq!(
            fixture.session_token(&handle, last_second).await.err(),
            Some(TokenRefusal::InvalidGrant),
            "{ends_after}s"
        );
    }
}

/// Ending a session is idempotent and bound to the client that started it.
#[tokio::test]
async fn only_the_sessions_own_client_ends_it() {
    let fixture = Fixture::new().await;
    let handle = fixture.web_session(HOUR).await;
    for (client, refused) in [
        (&fixture.other, None),
        (&fixture.client, Some(TokenRefusal::InvalidGrant)),
        (&fixture.client, Some(TokenRefusal::InvalidGrant)),
    ] {
        fixture
            .tokens
            .end_web_session(&handle, client)
            .await
            .unwrap();
        assert_eq!(
            fixture.session_token(&handle, NOW + 2 * SECOND).await.err(),
            refused,
            "{}",
            client.client_id()
        );
    }
    assert_eq!(
        fixture
            .tokens
            .web_session_token(&handle, &fixture.other, coral_db::UnixNanos::new(NOW))
            .await
            .err(),
        Some(TokenRefusal::InvalidGrant)
    );
}

/// Revoking the grant from its spent refresh token ends the session, as
/// signing out at the token endpoint would.
#[tokio::test]
async fn revoking_the_grant_ends_its_session() {
    let fixture = Fixture::new().await;
    let token = fixture.reef_refresh_token().await;
    let handle = fixture
        .tokens
        .start_web_session(
            &token,
            &fixture.client,
            HOUR,
            coral_db::UnixNanos::new(NOW + SECOND),
        )
        .await
        .unwrap()
        .handle;
    fixture
        .tokens
        .revoke(&token, &fixture.client)
        .await
        .unwrap();
    assert_eq!(
        fixture
            .session_token(handle.expose(), NOW + 2 * SECOND)
            .await
            .err(),
        Some(TokenRefusal::InvalidGrant)
    );
}

/// Any number of processes resolve one session at once; nothing they do
/// competes, because minting writes nothing.
#[tokio::test]
async fn processes_resolve_one_session_concurrently() {
    let fixture = Fixture::new().await;
    let peer = fixture.peer().await;
    let handle = fixture.web_session(HOUR).await;
    let mut resolves = tokio::task::JoinSet::new();
    for index in 0..8 {
        let tokens = if index % 2 == 0 {
            fixture.tokens.clone()
        } else {
            peer.clone()
        };
        let (handle, client) = (handle.clone(), fixture.client.clone());
        resolves.spawn(async move {
            tokens
                .web_session_token(&handle, &client, coral_db::UnixNanos::new(NOW + 2 * SECOND))
                .await
        });
    }
    while let Some(outcome) = resolves.join_next().await {
        outcome
            .unwrap()
            .expect("every concurrent resolve mints a token");
    }
}

/// Disablement refuses a session's tokens while it lasts but ends nothing;
/// a storage outage is unavailability, never a rejected session.
#[tokio::test]
async fn resolving_rechecks_membership_and_reports_outages() {
    let fixture = Fixture::new().await;
    let handle = fixture.web_session(HOUR).await;
    let db = fixture.database.database();
    let user = fixture.user.user_id();
    coral_test_support::set_upstream_disabled(&db, user, true).await;
    assert_eq!(
        fixture.session_token(&handle, NOW + 2 * SECOND).await.err(),
        Some(TokenRefusal::InvalidGrant)
    );
    coral_test_support::set_upstream_disabled(&db, user, false).await;
    fixture
        .session_token(&handle, NOW + 3 * SECOND)
        .await
        .unwrap();
    fixture
        .database
        .execute_fixture_sql("ALTER TABLE oauth_web_sessions RENAME TO web_sessions_away")
        .await
        .unwrap();
    assert_eq!(
        fixture.session_token(&handle, NOW + 4 * SECOND).await.err(),
        Some(TokenRefusal::Unavailable)
    );
}

/// A request that reads stored token state.
#[derive(Clone, Copy, Debug)]
enum Request {
    Redeem,
    Refresh,
    Revoke,
    StartSession,
    SessionToken,
    EndSession,
}

/// SQL that makes `column` undecodable in the rows of `table` that `rows`
/// matches, and SQL that restores it. No ID, audience or role holds a space.
fn corruption(table: &str, column: &str, rows: &str) -> (String, String) {
    let update = format!("UPDATE {table} SET {column} =");
    (
        format!("{update} 'corrupt ' || {column} WHERE {rows}"),
        format!("{update} substr({column}, 9) WHERE {rows}"),
    )
}

/// Stored state that does not decode is corrupt data: not an outage that a
/// retry could outlast, and not a rejected credential. Each refusal names the
/// value and changes nothing, so once the rows are repaired the code redeems,
/// the refresh tokens refresh and the Web Session mints.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one table crosses every corrupt stored-state shape with every token operation"
)]
async fn stored_state_that_does_not_decode_is_corrupt_and_stays_as_it_was() {
    use Request::{EndSession, Redeem, Refresh, Revoke, SessionToken, StartSession};

    let fixture = Fixture::new().await;
    let now = NOW + 2 * SECOND;
    // A Workspace-scoped MCP grant, a Reef grant, a Reef grant that a Web
    // Session holds, and the code of a sign-in that has not redeemed it yet.
    let token = fixture.refreshable().await;
    let reef = fixture.reef_refresh_token().await;
    let handle = fixture.web_session(HOUR).await;
    let (resource, target) = (
        "https://mcp.example.test/mcp",
        AccessTarget::PickedWorkspace,
    );
    let code = fixture
        .issue_code(CLIENT, resource, &target, true, now)
        .await;
    let (tokens, client) = (&fixture.tokens, &fixture.client);
    let refusal = async |request: Request| match request {
        Redeem => fixture
            .redeem(&code, CLIENT, resource, target.clone(), now)
            .await
            .err(),
        Refresh => fixture.refresh(&token, now).await.err(),
        Revoke => tokens.revoke(&token, client).await.err(),
        StartSession => tokens
            .start_web_session(&reef, client, HOUR, coral_db::UnixNanos::new(now))
            .await
            .err(),
        SessionToken => fixture.session_token(&handle, now).await.err(),
        EndSession => tokens.end_web_session(&handle, client).await.err(),
    };

    let grants = "oauth_refresh_grants";
    let grant = |column| corruption(grants, column, &format!("{column} IS NOT NULL"));
    let every_grant: &[Request] = &[Refresh, Revoke, StartSession, SessionToken, EndSession];
    let member = format!("user_id = '{}'", fixture.user.user_id());
    // (the refusal's code, the table whose checks forbid the value, the SQL
    // that corrupts and repairs, the rows it changes, the requests refused)
    for (code, checked, (corrupt, repair), rows, refused) in [
        ("corrupt_grant_user", None, grant("user_id"), 3, every_grant),
        (
            "corrupt_grant_audience",
            None,
            grant("private_audience"),
            3,
            every_grant,
        ),
        // Only the MCP grant names a Workspace.
        (
            "corrupt_grant_workspace",
            None,
            grant("workspace_id"),
            1,
            &[Refresh, Revoke],
        ),
        // A Web Session starts from a Reef grant alone, so its grant always
        // names an audience.
        (
            "corrupt_session_audience",
            None,
            (
                format!("UPDATE {grants} SET private_audience = NULL WHERE resource = '{REEF}'"),
                format!("UPDATE {grants} SET private_audience = 'reef' WHERE resource = '{REEF}'"),
            ),
            2,
            &[SessionToken],
        ),
        // The Organization Membership that every grant answers to.
        (
            "corrupt_authority",
            Some("organization_authority_records"),
            corruption("organization_authority_records", "role", &member),
            1,
            &[Refresh, StartSession, SessionToken],
        ),
        (
            "corrupt_code_workspace",
            None,
            corruption(
                "oauth_authorization_codes",
                "workspace_id",
                "workspace_id IS NOT NULL",
            ),
            1,
            &[Redeem],
        ),
        // Every minted User access token reads its User's `users` row, and an
        // OIDC row never holds one column without the other.
        (
            "corrupt_user_identity",
            None,
            (
                format!("DELETE FROM users WHERE {member}"),
                format!(
                    "INSERT INTO users (user_id, issuer, subject, \
                     created_at_unix_nanos, last_login_at_unix_nanos) \
                     VALUES ('{}', '{IDP_ISSUER}', '{IDP_SUBJECT}', 1, 1)",
                    fixture.user.user_id()
                ),
            ),
            1,
            &[Redeem, Refresh, SessionToken],
        ),
        (
            "corrupt_user_identity",
            None,
            (
                format!("UPDATE users SET subject = NULL WHERE {member}"),
                format!("UPDATE users SET subject = '{IDP_SUBJECT}' WHERE {member}"),
            ),
            1,
            &[Redeem, Refresh, SessionToken],
        ),
        (
            "corrupt_user_identity",
            None,
            (
                format!("UPDATE users SET issuer = NULL WHERE {member}"),
                format!("UPDATE users SET issuer = '{IDP_ISSUER}' WHERE {member}"),
            ),
            1,
            &[Redeem, Refresh, SessionToken],
        ),
    ] {
        let rewrite = async |sql: &str| match checked {
            Some(table) => rewrite_past_checks(&fixture.database, table, sql).await,
            None => fixture.database.execute_fixture_sql(sql).await.unwrap(),
        };
        assert_eq!(rewrite(&corrupt).await, rows, "{code}");
        for request in refused {
            assert_eq!(
                refusal(*request).await,
                Some(TokenRefusal::Corrupt(code)),
                "{code}: {request:?}"
            );
        }
        assert_eq!(rewrite(&repair).await, rows, "{code}");
    }

    // No refusal spent the code or a token, or ended a grant or the session.
    for request in [Redeem, Refresh, SessionToken, StartSession] {
        assert_eq!(refusal(request).await, None, "{request:?}");
    }
}

/// A Web Session's tokens serve one request each, so each lasts minutes, not
/// the deployment's access-token lifetime: few outlive a sign-out.
#[tokio::test]
async fn a_web_session_mints_short_lived_tokens() {
    let fixture = Fixture::with_lifetimes(
        super::DEFAULT_REFRESH_GRANT_LIFETIME,
        Duration::from_hours(720),
    )
    .await;
    let handle = fixture.web_session(HOUR).await;
    let claims = claims(
        &fixture
            .session_token(&handle, NOW + 2 * SECOND)
            .await
            .unwrap(),
    );
    // The request's host time issues the token, not the system clock.
    assert_eq!(claims["iat"], (NOW + 2 * SECOND) / SECOND);
    let lifetime = claims["exp"].as_i64().unwrap() - claims["iat"].as_i64().unwrap();
    assert!(
        lifetime <= i64::try_from(super::WEB_SESSION_TOKEN_LIFETIME.as_secs()).unwrap(),
        "a Web Session token lasts {lifetime}s"
    );
}

impl Fixture {
    /// A Built-in Member with `email`, Workspace access, and no upstream
    /// identity (neither `user_identifiers` nor `users.subject`), so
    /// `sign_in_credentials::check_sign_in` resolves them as in Built-in mode.
    async fn built_in(email: &str) -> Self {
        let mut fixture = Self::new().await;
        let db = fixture.database.database();
        let owner = coral_test_support::provision_user(
            db.clone(),
            "owner-for-built-in",
            coral_workspace::OrganizationRole::Owner,
        )
        .await;
        let member_id = crate::UserDirectory::new(db.clone())
            .create_from_email(
                &coral_test_support::change(owner, 2, '2'),
                &coral_workspace::RequestId::generate(),
                email,
                coral_workspace::EmailAdmission::On,
            )
            .await
            .unwrap()
            .membership
            .user_id()
            .clone();
        coral_workspace::WorkspaceModule::new(db.clone())
            .grant_membership_by_email(
                &coral_test_support::change(fixture.user.clone(), 3, '3'),
                &coral_workspace::RequestId::generate(),
                &fixture.workspace,
                email,
                coral_workspace::WorkspaceRole::Member,
            )
            .await
            .unwrap();
        fixture.user = coral_workspace::OrganizationModule::new(db)
            .resolve_user_authority(&member_id)
            .await
            .unwrap();
        fixture
    }

    async fn seed_password(
        &self,
        password: &str,
        now: coral_db::UnixNanos,
    ) -> crate::sign_in_credentials::PasswordHash {
        let db = self.database.database();
        let hash = crate::sign_in_credentials::NewPassword::parse(password)
            .unwrap()
            .hash()
            .await
            .unwrap();
        let mut tx = db.begin().await.unwrap();
        crate::sign_in_credentials::set_in_transaction(&mut tx, self.user.user_id(), &hash, now)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        hash
    }

    async fn other_user_reef_refresh(&self, now: coral_db::UnixNanos) -> String {
        let other =
            crate::tests::provision_oidc(self.database.database(), IDP_ISSUER, "other-person", 1)
                .await;
        let grant = crate::authorization_codes::AuthorizationGrant {
            user_id: other.to_string(),
            client_id: CLIENT.to_owned(),
            redirect_uri: "http://127.0.0.1:14554/callback".to_owned(),
            code_challenge: "challenge".to_owned(),
            resource: REEF.to_owned(),
            workspace_id: None,
            refresh_eligible: true,
        };
        self.codes
            .issue("code-other-user", "sign-in-other-user", &grant, now)
            .await
            .unwrap();
        let redemption = crate::authorization_codes::CodeRedemption {
            client: &self.client,
            redirect_uri: "http://127.0.0.1:14554/callback",
            code_challenge: "challenge",
            resource: REEF,
        };
        refresh_token(
            &self
                .tokens
                .redeem_code("code-other-user", redemption, AccessTarget::Reef, now)
                .await
                .unwrap(),
        )
    }

    async fn prepare_pw(
        &self,
        handle: &str,
        now: coral_db::UnixNanos,
    ) -> super::PreparedWebSessionPasswordChange {
        self.tokens
            .prepare_web_session_password_change(handle, &self.client, now)
            .await
            .unwrap()
    }

    async fn inspect_pw(
        &self,
        ticket: &super::WebSessionPasswordTicket,
        now: coral_db::UnixNanos,
    ) -> bool {
        self.tokens
            .inspect_web_session_password_change(ticket, now)
            .await
            .unwrap()
    }

    async fn change_pw(
        &self,
        ticket: &super::WebSessionPasswordTicket,
        current: &str,
        new_pw: &str,
        now: coral_db::UnixNanos,
    ) -> super::PasswordChangeOutcome {
        self.tokens
            .change_web_session_password(ticket, current, new_pw, now)
            .await
            .unwrap()
    }

    async fn assert_pw(&self, expected_password: &str) {
        let check = crate::sign_in_credentials::check(
            &self.database.database(),
            self.user.user_id(),
            expected_password,
        )
        .await
        .unwrap();
        assert_eq!(check, crate::sign_in_credentials::PasswordCheck::Matches);
    }
}

/// Changing a password from a Web Session replaces the Sign-in Credential,
/// clears failed attempts, keeps that Web Session live, ends every other
/// Refresh Grant and Web Session of that User (leaving another User's grants
/// untouched), and invalidates the used ticket at the same clock instant.
#[tokio::test]
async fn changing_a_password_from_a_web_session_ends_every_other_grant_of_that_user() {
    use super::{PasswordChangeOutcome, RefreshRequest};
    use crate::sign_in_credentials::{self, PasswordCheck, SignInCheck};

    let fixture = Fixture::built_in("ada@example.test").await;
    let db = fixture.database.database();
    let now = coral_db::UnixNanos::new(NOW + 2 * SECOND);
    fixture.seed_password("old-horse-battery", now).await;
    for _ in 0..3 {
        assert_eq!(
            sign_in_credentials::check_sign_in(&db, "ada@example.test", "wrong-pass", now)
                .await
                .unwrap(),
            SignInCheck::Invalid
        );
    }

    let kept_session = fixture.web_session_at(HOUR, NOW).await;
    let other_web_session = fixture.web_session_at(HOUR, NOW).await;
    let mcp_refresh = fixture.refreshable().await;
    let other_user_refresh = fixture.other_user_reef_refresh(now).await;

    let prepared = fixture.prepare_pw(&kept_session, now).await;
    assert_eq!(
        format!("{:?}", prepared.ticket),
        "WebSessionPasswordTicket(<redacted>)"
    );
    assert!(fixture.inspect_pw(&prepared.ticket, now).await);
    assert_eq!(
        fixture
            .change_pw(
                &prepared.ticket,
                "old-horse-battery",
                "new-staple-correct",
                now
            )
            .await,
        PasswordChangeOutcome::Changed
    );

    fixture
        .session_token(&kept_session, now.get())
        .await
        .unwrap();
    assert_eq!(
        fixture
            .session_token(&other_web_session, now.get())
            .await
            .err(),
        Some(TokenRefusal::InvalidGrant)
    );
    assert_eq!(
        fixture.refresh(&mcp_refresh, now.get()).await.err(),
        Some(TokenRefusal::InvalidGrant)
    );
    let other_req = RefreshRequest {
        client: &fixture.client,
        resource: Some(REEF),
        audience: Some(crate::PrivateAudience::Reef),
    };
    fixture
        .tokens
        .refresh(&other_user_refresh, other_req, now)
        .await
        .unwrap();

    fixture.assert_pw("new-staple-correct").await;
    assert_eq!(
        sign_in_credentials::check(&db, fixture.user.user_id(), "old-horse-battery")
            .await
            .unwrap(),
        PasswordCheck::DoesNotMatch
    );
    for _ in 0..5 {
        assert_eq!(
            sign_in_credentials::check_sign_in(&db, "ada@example.test", "wrong-pass", now)
                .await
                .unwrap(),
            SignInCheck::Invalid
        );
    }
    assert!(!fixture.inspect_pw(&prepared.ticket, now).await);
    assert_eq!(
        fixture
            .change_pw(&prepared.ticket, "new-staple-correct", "another-pw", now)
            .await,
        PasswordChangeOutcome::SessionInactive
    );
}

/// Preparing, inspecting, and applying a Web Session password change refuse
/// noncanonical digests, missing credentials, wrong clients, final-second or
/// ended sessions, disabled members, and storage/data faults without mutating.
#[tokio::test]
async fn password_change_refuses_missing_credential_wrong_client_disabled_member_and_ended_session()
{
    use super::PasswordChangeOutcome;

    let fixture = Fixture::built_in("ada@example.test").await;
    let now = coral_db::UnixNanos::new(NOW + 2 * SECOND);
    let handle = fixture
        .web_session_at(Duration::from_secs(60), NOW + 500_000_000)
        .await;
    let mcp_refresh = fixture.refreshable().await;

    assert!(
        super::WebSessionPasswordTicket::try_from_parts(
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAB".to_owned(),
            [0_u8; 32],
        )
        .is_none()
    );
    assert_eq!(
        fixture
            .tokens
            .prepare_web_session_password_change(&handle, &fixture.client, now)
            .await
            .unwrap_err(),
        TokenRefusal::InvalidGrant
    );

    let hash = fixture.seed_password("initial-password", now).await;
    let prepared = fixture.prepare_pw(&handle, now).await;
    let expired = prepared.session_expires_at;
    let final_subsecond = coral_db::UnixNanos::new(expired.get() - 400_000_000);
    for (presented_handle, client, at) in [
        ("", &fixture.client, now),
        ("coral_ws_unknown", &fixture.client, now),
        (handle.as_str(), &fixture.other, now),
        (handle.as_str(), &fixture.client, final_subsecond),
        (handle.as_str(), &fixture.client, expired),
    ] {
        assert_eq!(
            fixture
                .tokens
                .prepare_web_session_password_change(presented_handle, client, at)
                .await
                .unwrap_err(),
            TokenRefusal::InvalidGrant
        );
    }
    for at in [final_subsecond, expired] {
        assert!(!fixture.inspect_pw(&prepared.ticket, at).await);
        assert_eq!(
            fixture
                .change_pw(&prepared.ticket, "initial-password", "new-pass", at)
                .await,
            PasswordChangeOutcome::SessionInactive
        );
    }
    fixture.assert_pw("initial-password").await;

    assert_disablement_and_faults_refuse(&fixture, &handle, &hash, now).await;

    let prepared = fixture.prepare_pw(&handle, now).await;
    fixture
        .tokens
        .end_web_session(&handle, &fixture.client)
        .await
        .unwrap();
    assert!(!fixture.inspect_pw(&prepared.ticket, now).await);
    assert_eq!(
        fixture
            .change_pw(&prepared.ticket, "initial-password", "new-pass", now)
            .await,
        PasswordChangeOutcome::SessionInactive
    );
    fixture.assert_pw("initial-password").await;
    fixture.refresh(&mcp_refresh, now.get()).await.unwrap();
}

async fn assert_disablement_and_faults_refuse(
    fixture: &Fixture,
    handle: &str,
    hash: &crate::sign_in_credentials::PasswordHash,
    now: coral_db::UnixNanos,
) {
    use super::{PasswordChangeError, PasswordChangeOutcome};
    use crate::sign_in_credentials;

    let db = fixture.database.database();
    let user_id = fixture.user.user_id();
    let prepared = fixture.prepare_pw(handle, now).await;

    coral_test_support::set_upstream_disabled(&db, user_id, true).await;
    assert_eq!(
        fixture
            .tokens
            .prepare_web_session_password_change(handle, &fixture.client, now)
            .await
            .unwrap_err(),
        TokenRefusal::InvalidGrant
    );
    assert!(!fixture.inspect_pw(&prepared.ticket, now).await);
    assert_eq!(
        fixture
            .change_pw(&prepared.ticket, "initial-password", "new-pass", now)
            .await,
        PasswordChangeOutcome::SessionInactive
    );
    fixture.assert_pw("initial-password").await;
    coral_test_support::set_upstream_disabled(&db, user_id, false).await;

    fixture
        .database
        .execute_fixture_sql("UPDATE sign_in_credentials SET password_hash = 'not-phc'")
        .await
        .unwrap();
    let corrupt_ticket = fixture.prepare_pw(handle, now).await;
    let corrupt = fixture
        .tokens
        .change_web_session_password(&corrupt_ticket.ticket, "initial-password", "new-pass", now)
        .await
        .unwrap_err();
    assert!(matches!(
        corrupt,
        PasswordChangeError::Corrupt("corrupt_sign_in_credential")
    ));
    assert!(corrupt.database_error().is_none());
    assert_eq!(corrupt.code(), "corrupt_sign_in_credential");
    let _ = corrupt.into_database_error().unwrap_err();

    let mut tx = db.begin().await.unwrap();
    sign_in_credentials::set_in_transaction(&mut tx, user_id, hash, now)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    fixture
        .database
        .execute_fixture_sql("ALTER TABLE oauth_web_sessions RENAME TO web_sessions_away")
        .await
        .unwrap();
    let db_err = fixture
        .tokens
        .inspect_web_session_password_change(&prepared.ticket, now)
        .await
        .unwrap_err();
    assert!(db_err.database_error().is_some());
    let _ = db_err.into_database_error().unwrap();
    fixture
        .database
        .execute_fixture_sql("ALTER TABLE web_sessions_away RENAME TO oauth_web_sessions")
        .await
        .unwrap();
}

/// Failed current-password checks share the User's wait counter with sign-in,
/// clamp backward clocks even on invalid new passwords, and refuse invalid new
/// passwords without mutating credentials or Refresh Grants.
#[tokio::test]
async fn password_change_shares_failed_attempt_waits_and_validates_new_password_rules() {
    use super::PasswordChangeOutcome;
    use crate::sign_in_credentials::{self, PasswordRefusal, SignInCheck};

    let fixture = Fixture::built_in("ada@example.test").await;
    let db = fixture.database.database();
    let mut now = coral_db::UnixNanos::new(NOW + 2 * SECOND);
    fixture.seed_password("right-current-pw", now).await;
    let handle = fixture.web_session_at(HOUR, NOW).await;
    let mcp_refresh = fixture.refreshable().await;
    let prepared = fixture.prepare_pw(&handle, now).await;

    for _ in 0..3 {
        assert_eq!(
            sign_in_credentials::check_sign_in(&db, "ada@example.test", "wrong-pw", now)
                .await
                .unwrap(),
            SignInCheck::Invalid
        );
    }
    for _ in 0..2 {
        assert_eq!(
            fixture
                .change_pw(&prepared.ticket, "wrong-pw", "valid-new-pw", now)
                .await,
            PasswordChangeOutcome::WrongCurrentPassword
        );
    }
    assert_eq!(
        fixture
            .change_pw(&prepared.ticket, "right-current-pw", "valid-new-pw", now)
            .await,
        PasswordChangeOutcome::Wait(Duration::from_secs(1))
    );
    now = now.saturating_add(Duration::from_millis(400));
    assert_eq!(
        sign_in_credentials::check_sign_in(&db, "ada@example.test", "right-current-pw", now)
            .await
            .unwrap(),
        SignInCheck::Wait(Duration::from_millis(600))
    );

    let stepped_back = coral_db::UnixNanos::new(NOW + SECOND);
    assert_eq!(
        fixture
            .change_pw(&prepared.ticket, "right-current-pw", "short", stepped_back)
            .await,
        PasswordChangeOutcome::Wait(Duration::from_secs(1))
    );
    now = stepped_back.saturating_add(Duration::from_secs(1));
    for (bad_new, expected) in [
        ("short77", PasswordRefusal::TooShort),
        (&"a".repeat(257), PasswordRefusal::TooLong),
    ] {
        assert_eq!(
            fixture
                .change_pw(&prepared.ticket, "right-current-pw", bad_new, now)
                .await,
            PasswordChangeOutcome::InvalidNewPassword(expected)
        );
    }
    fixture.assert_pw("right-current-pw").await;
    fixture.refresh(&mcp_refresh, now.get()).await.unwrap();
}
