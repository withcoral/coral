#![expect(
    clippy::indexing_slicing,
    reason = "fixtures index claims and token lists they just built"
)]
use std::sync::Arc;
use std::time::Duration;

use coral_test_support::{TestDatabase, provision_user};
use coral_workspace::{
    AuthenticatedPrincipal, AuthenticatedUser, IfMatch, OrganizationModule, OrganizationRole,
    WorkspaceId, WorkspaceModule,
};

use super::{AccessTarget, IssuedTokens, RefreshRequest, TokenRefusal, UserTokens};
use crate::authorization_codes::{
    AUTHORIZATION_CODE_TTL, AuthorizationCodes, AuthorizationGrant, CodeRedemption,
};
use crate::oauth_clients::AuthenticatedClient;
use crate::oauth_clients::test_support::authenticated;
use crate::{
    PrincipalAuthentication, PrivateAudience, SessionTokenIssuer, UserDirectory, VerifiedLogin,
};

pub(super) const NOW: i64 = 1_800_000_000_000_000_000;
pub(super) const SECOND: i64 = 1_000_000_000;

pub(super) const IDP_ISSUER: &str = "https://idp.example.test";
pub(super) const IDP_SUBJECT: &str = "person-at-idp";
pub(super) const CLIENT: &str = "https://client.example.test/oauth/client.json";
const REDIRECT: &str = "http://127.0.0.1:14554/callback";
pub(super) const REEF: &str = "https://reef.example.test";
const OTHER_CLIENT: &str = "https://other.example.test/oauth/client.json";

pub(super) struct Fixture {
    pub(super) database: TestDatabase,
    pub(super) issuer: SessionTokenIssuer,
    pub(super) tokens: UserTokens,
    pub(super) codes: AuthorizationCodes,
    pub(super) user: AuthenticatedUser,
    pub(super) workspace: WorkspaceId,
    pub(super) codes_issued: std::sync::atomic::AtomicUsize,
    /// `CLIENT`, authenticated.
    pub(super) client: AuthenticatedClient,
    /// `OTHER_CLIENT`, authenticated.
    pub(super) other: AuthenticatedClient,
}

impl Fixture {
    pub(super) async fn new() -> Self {
        Self::with_lifetime(super::DEFAULT_REFRESH_GRANT_LIFETIME).await
    }

    pub(super) async fn with_lifetime(lifetime: Duration) -> Self {
        Self::with_lifetimes(lifetime, Duration::from_mins(5)).await
    }

    /// A deployment whose Refresh Grants last `lifetime` and whose access
    /// tokens last `access_token_ttl`.
    pub(super) async fn with_lifetimes(lifetime: Duration, access_token_ttl: Duration) -> Self {
        let database = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let issuer = SessionTokenIssuer::new(
            Some("https://auth.example.test"),
            coral_test_support::p256_pkcs8(),
            access_token_ttl,
        )
        .unwrap();
        let user_id =
            crate::tests::provision_oidc(database.database(), IDP_ISSUER, IDP_SUBJECT, 1).await;
        let user = OrganizationModule::new(database.database())
            .resolve_user_authority(&user_id)
            .await
            .unwrap();
        let workspace = WorkspaceModule::new(database.database())
            .create(
                &coral_test_support::change(user.clone(), 1, '1'),
                coral_workspace::WorkspaceDisplayName::parse("Research").unwrap(),
            )
            .await
            .unwrap()
            .id()
            .clone();
        let client = authenticated(database.database(), CLIENT).await;
        let other = authenticated(database.database(), OTHER_CLIENT).await;
        Self {
            client,
            other,
            tokens: UserTokens::new(database.database(), issuer.clone())
                .with_refresh_grant_lifetime(lifetime),
            codes: AuthorizationCodes::new(database.database()),
            issuer,
            database,
            user,
            workspace,
            codes_issued: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// The same deployment, reached through another connection pool, as a
    /// second Coral process would.
    pub(super) async fn peer(&self) -> UserTokens {
        UserTokens::new(
            Arc::new(self.database.connect_peer().await.unwrap()),
            self.issuer.clone(),
        )
    }

    pub(super) fn workspace_resource(&self) -> String {
        format!("https://mcp.example.test/workspaces/{}/mcp", self.workspace)
    }

    /// Issues a fresh code for `resource`, then redeems it for `target`.
    pub(super) async fn sign_in(
        &self,
        resource: &str,
        target: AccessTarget,
        refresh_eligible: bool,
    ) -> Result<IssuedTokens, TokenRefusal> {
        self.sign_in_at(resource, target, refresh_eligible, NOW)
            .await
    }

    pub(super) async fn sign_in_at(
        &self,
        resource: &str,
        target: AccessTarget,
        refresh_eligible: bool,
        now: i64,
    ) -> Result<IssuedTokens, TokenRefusal> {
        self.sign_in_with(CLIENT, resource, target, refresh_eligible, now)
            .await
    }

    /// Signs in through `client` instead of the fixture's usual one.
    pub(super) async fn sign_in_with(
        &self,
        client: &str,
        resource: &str,
        target: AccessTarget,
        refresh_eligible: bool,
        now: i64,
    ) -> Result<IssuedTokens, TokenRefusal> {
        let code = self
            .issue_code(client, resource, &target, refresh_eligible, now)
            .await;
        self.redeem(&code, client, resource, target, now + 1).await
    }

    /// Issues a fresh code to `client` for `resource`, as a sign-in for
    /// `target` would, and returns it.
    pub(super) async fn issue_code(
        &self,
        client: &str,
        resource: &str,
        target: &AccessTarget,
        refresh_eligible: bool,
        now: i64,
    ) -> String {
        let index = self
            .codes_issued
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (code, sign_in) = (format!("code-{index}"), format!("sign-in-{index}"));
        let grant = AuthorizationGrant {
            user_id: self.user.user_id().to_string(),
            client_id: client.into(),
            redirect_uri: REDIRECT.into(),
            code_challenge: "challenge".into(),
            resource: resource.into(),
            workspace_id: matches!(target, AccessTarget::PickedWorkspace)
                .then(|| self.workspace.clone()),
            refresh_eligible,
        };
        self.codes
            .issue(&code, &sign_in, &grant, coral_db::UnixNanos::new(now))
            .await
            .unwrap();
        code
    }

    /// Redeems a code that [`Self::issue_code`] issued, with the bindings it
    /// was issued under.
    pub(super) async fn redeem(
        &self,
        code: &str,
        client: &str,
        resource: &str,
        target: AccessTarget,
        now: i64,
    ) -> Result<IssuedTokens, TokenRefusal> {
        let client = authenticated(self.database.database(), client).await;
        self.tokens
            .redeem_code(
                code,
                bindings(&client, resource),
                target,
                coral_db::UnixNanos::new(now),
            )
            .await
    }

    /// Signs in to the private MCP surface of the fixture's Workspace with a
    /// refresh-eligible client and returns the first refresh token.
    pub(super) async fn refreshable(&self) -> String {
        self.refreshable_at(NOW).await
    }

    /// [`Self::refreshable`], signing in at `now`.
    pub(super) async fn refreshable_at(&self, now: i64) -> String {
        let issued = self
            .sign_in_at(
                &self.workspace_resource(),
                AccessTarget::PrivateMcp(self.workspace.clone()),
                true,
                now,
            )
            .await
            .unwrap();
        issued
            .refresh_token
            .expect("refresh token")
            .expose()
            .to_owned()
    }

    pub(super) async fn refresh(
        &self,
        token: &str,
        now: i64,
    ) -> Result<IssuedTokens, TokenRefusal> {
        self.tokens
            .refresh(
                token,
                plain_refresh(&self.client),
                coral_db::UnixNanos::new(now),
            )
            .await
    }

    /// Authentication over the fixture's issuer and database, at a clock
    /// that reads ten seconds after [`NOW`]: every access token these tests
    /// authenticate is issued by then and has not expired.
    pub(super) fn authentication(&self) -> PrincipalAuthentication {
        let soon = coral_db::UnixNanos::new(NOW + 10 * SECOND);
        PrincipalAuthentication::new(
            &self.issuer,
            OrganizationModule::new(self.database.database()),
            WorkspaceModule::new(self.database.database()),
            std::sync::Arc::new(coral_test_support::ManualClock::starting_at(soon)),
        )
    }

    /// Authenticates `access_token` at the fixture Workspace's private MCP
    /// surface.
    pub(super) async fn authenticates(&self, access_token: &str) -> bool {
        self.authentication()
            .authenticate_scoped(&self.workspace, Some(access_token), "mcp")
            .await
            .is_ok_and(|(principal, _now): (AuthenticatedPrincipal, _)| {
                principal.principal().id().as_str() == self.user.user_id().as_str()
            })
    }
}

/// The redemption that repeats every binding of a code that
/// [`Fixture::issue_code`] issued to `client` for `resource`.
fn bindings<'a>(client: &'a AuthenticatedClient, resource: &'a str) -> CodeRedemption<'a> {
    CodeRedemption {
        client,
        redirect_uri: REDIRECT,
        code_challenge: "challenge",
        resource,
    }
}

fn plain_refresh(client: &AuthenticatedClient) -> RefreshRequest<'_> {
    RefreshRequest {
        client,
        resource: None,
        audience: None,
    }
}

pub(super) fn refresh_token(issued: &IssuedTokens) -> String {
    issued
        .refresh_token
        .as_ref()
        .expect("refresh token")
        .expose()
        .to_owned()
}

#[tokio::test]
async fn a_refresh_rotates_the_token_and_keeps_the_user_and_workspace() {
    let fixture = Fixture::new().await;
    let now = NOW;
    let first = fixture.refreshable_at(now).await;
    let refreshed = fixture.refresh(&first, now + SECOND).await.unwrap();
    assert!(
        fixture
            .authenticates(&refreshed.access_token.access_token)
            .await
    );
    let second = refresh_token(&refreshed);
    assert_ne!(second, first);
    assert!(second.starts_with("coral_rt_"));
    let again = fixture.refresh(&second, now + 2 * SECOND).await.unwrap();
    assert!(
        fixture
            .authenticates(&again.access_token.access_token)
            .await
    );
}

#[tokio::test]
async fn a_client_that_did_not_declare_refresh_gets_an_access_token_alone() {
    let fixture = Fixture::new().await;
    let issued = fixture
        .sign_in_at(
            &fixture.workspace_resource(),
            AccessTarget::PrivateMcp(fixture.workspace.clone()),
            false,
            NOW,
        )
        .await
        .unwrap();
    assert!(issued.refresh_token.is_none());
    assert!(
        fixture
            .authenticates(&issued.access_token.access_token)
            .await
    );
}

/// Presenting a spent token again ends the grant, so whoever holds its newest
/// token can no longer refresh either.
#[tokio::test]
async fn replaying_a_consumed_token_ends_the_whole_grant() {
    let fixture = Fixture::new().await;
    let first = fixture.refreshable().await;
    let second = refresh_token(&fixture.refresh(&first, NOW + SECOND).await.unwrap());
    let third = refresh_token(&fixture.refresh(&second, NOW + 2 * SECOND).await.unwrap());
    assert_eq!(
        fixture.refresh(&first, NOW + 3 * SECOND).await.err(),
        Some(TokenRefusal::InvalidGrant)
    );
    assert_eq!(
        fixture.refresh(&third, NOW + 4 * SECOND).await.err(),
        Some(TokenRefusal::InvalidGrant),
        "the replay ended the grant's newest token too"
    );
}

#[tokio::test]
async fn rotation_never_extends_the_grants_absolute_expiry() {
    let fixture = Fixture::with_lifetime(Duration::from_secs(10)).await;
    let mut token = fixture.refreshable().await;
    for at in [3, 6, 9] {
        token = refresh_token(&fixture.refresh(&token, NOW + at * SECOND).await.unwrap());
    }
    assert_eq!(
        fixture.refresh(&token, NOW + 1 + 10 * SECOND).await.err(),
        Some(TokenRefusal::InvalidGrant)
    );
}

/// A refresh that names another client, resource, or audience is refused and
/// changes nothing; naming the grant's own keeps working.
#[tokio::test]
async fn a_refresh_must_repeat_the_grants_bindings_and_a_mismatch_spends_nothing() {
    let fixture = Fixture::new().await;
    let resource = fixture.workspace_resource();
    let mut token = fixture.refreshable().await;
    let mut at = NOW;
    for (case, request, accepted) in [
        (
            "another client",
            RefreshRequest {
                client: &fixture.other,
                ..plain_refresh(&fixture.client)
            },
            false,
        ),
        (
            "another resource",
            RefreshRequest {
                resource: Some("https://mcp.example.test/mcp"),
                ..plain_refresh(&fixture.client)
            },
            false,
        ),
        (
            "another audience",
            RefreshRequest {
                audience: Some(PrivateAudience::Reef),
                ..plain_refresh(&fixture.client)
            },
            false,
        ),
        (
            "its own resource and audience",
            RefreshRequest {
                resource: Some(&resource),
                audience: Some(PrivateAudience::Mcp),
                ..plain_refresh(&fixture.client)
            },
            true,
        ),
    ] {
        at += SECOND;
        let outcome = fixture
            .tokens
            .refresh(&token, request, coral_db::UnixNanos::new(at))
            .await;
        if accepted {
            token = refresh_token(&outcome.expect(case));
        } else {
            assert_eq!(outcome.err(), Some(TokenRefusal::InvalidGrant), "{case}");
        }
    }
    let refreshed = fixture.refresh(&token, at + SECOND).await;
    assert!(
        refreshed.is_ok(),
        "mismatches neither spent nor ended the grant"
    );
}

/// A Workspace picked at the Organization MCP Endpoint and Reef's unscoped
/// access each survive refresh unchanged.
#[tokio::test]
async fn each_target_keeps_its_audience_and_workspace_across_refresh() {
    let fixture = Fixture::new().await;
    for (resource, target, audience, workspace) in [
        (
            "https://mcp.example.test/mcp",
            AccessTarget::PickedWorkspace,
            "https://mcp.example.test/mcp",
            Some(fixture.workspace.to_string()),
        ),
        (REEF, AccessTarget::Reef, "reef", None),
        (
            fixture.workspace_resource().as_str(),
            AccessTarget::WorkspaceResource(fixture.workspace.clone()),
            fixture.workspace_resource().as_str(),
            None,
        ),
        (REEF, AccessTarget::Resource, REEF, None),
    ] {
        let first = fixture.sign_in(resource, target, true).await.unwrap();
        let refreshed = fixture
            .refresh(&refresh_token(&first), NOW + SECOND)
            .await
            .unwrap();
        let claims = jsonwebtoken::dangerous::insecure_decode::<serde_json::Value>(
            &refreshed.access_token.access_token,
        )
        .unwrap()
        .claims;
        assert_eq!(claims["aud"], audience, "{resource}");
        assert_eq!(claims["sub"], fixture.user.user_id().as_str());
        assert_eq!(claims["client_id"], CLIENT);
        // The request's host time issues the token, not the system clock.
        assert_eq!(claims["iat"], (NOW + SECOND) / SECOND, "{resource}");
        assert_eq!(
            claims.get("workspace_id").and_then(|id| id.as_str()),
            workspace.as_deref(),
            "{resource}"
        );
    }
}

/// Revocation ends refresh from any token the grant issued, current or
/// consumed, but only for the client the grant belongs to.
#[tokio::test]
async fn revocation_ends_the_grant_for_its_own_client_only() {
    let fixture = Fixture::new().await;
    assert_eq!(
        fixture
            .tokens
            .revoke("coral_rt_unknown", &fixture.client)
            .await,
        Ok(())
    );
    let now = NOW;
    let first = fixture.refreshable_at(now).await;
    let issued = fixture.refresh(&first, now + SECOND).await.unwrap();
    let current = refresh_token(&issued);
    assert_eq!(fixture.tokens.revoke(&first, &fixture.other).await, Ok(()));
    let current = refresh_token(&fixture.refresh(&current, now + 2 * SECOND).await.unwrap());
    // The consumed first token revokes, as a logout racing a rotation would.
    assert_eq!(fixture.tokens.revoke(&first, &fixture.client).await, Ok(()));
    assert_eq!(
        fixture.refresh(&current, now + 3 * SECOND).await.err(),
        Some(TokenRefusal::InvalidGrant)
    );
    assert!(
        fixture
            .authenticates(&issued.access_token.access_token)
            .await,
        "revocation ends refresh only; issued access tokens keep their expiry"
    );
}

/// Processes sharing the database race to rotate one token: at most one
/// rotation wins, and the losing presentation is a replay that ends the grant.
#[tokio::test]
async fn concurrent_rotations_of_one_token_never_both_succeed() {
    let fixture = Fixture::new().await;
    let peer = fixture.peer().await;
    let token = fixture.refreshable().await;
    let mut refreshes = tokio::task::JoinSet::new();
    for index in 0..6 {
        let tokens = if index % 2 == 0 {
            fixture.tokens.clone()
        } else {
            peer.clone()
        };
        let (token, client) = (token.clone(), fixture.client.clone());
        refreshes.spawn(async move {
            tokens
                .refresh(
                    &token,
                    plain_refresh(&client),
                    coral_db::UnixNanos::new(NOW + SECOND),
                )
                .await
        });
    }
    let mut successors = Vec::new();
    while let Some(outcome) = refreshes.join_next().await {
        match outcome.unwrap() {
            Ok(issued) => successors.push(refresh_token(&issued)),
            Err(refusal) => assert_eq!(refusal, TokenRefusal::InvalidGrant),
        }
    }
    assert!(successors.len() <= 1, "{} rotations won", successors.len());
    for successor in successors {
        assert_eq!(
            peer.refresh(
                &successor,
                plain_refresh(&fixture.client),
                coral_db::UnixNanos::new(NOW + 2 * SECOND)
            )
            .await
            .err(),
            Some(TokenRefusal::InvalidGrant)
        );
    }
}

/// Whichever of a revocation and a refresh commits first, no token can
/// refresh once the revocation has committed.
#[tokio::test]
async fn a_revocation_racing_a_refresh_leaves_nothing_refreshable() {
    let fixture = Fixture::new().await;
    let peer = fixture.peer().await;
    for _ in 0..4 {
        let token = fixture.refreshable().await;
        let (refreshed, revoked) = tokio::join!(
            fixture.refresh(&token, NOW + SECOND),
            peer.revoke(&token, &fixture.client),
        );
        assert_eq!(revoked, Ok(()));
        if let Ok(issued) = refreshed {
            assert_eq!(
                fixture
                    .refresh(&refresh_token(&issued), NOW + 2 * SECOND)
                    .await
                    .err(),
                Some(TokenRefusal::InvalidGrant)
            );
        }
    }
}

/// Disablement refuses refresh while it lasts and starts no grant, though the
/// sign-in still gets an access token. It ends no grant, so re-enabling
/// restores refresh.
#[tokio::test]
async fn refresh_rechecks_current_organization_membership() {
    let fixture = Fixture::new().await;
    let now = NOW;
    let token = fixture.refreshable_at(now).await;
    let owner = provision_user(
        fixture.database.database(),
        "0199f7a2-6a6e-7c3d-9a51-2f4e8b7d1c09",
        OrganizationRole::Owner,
    )
    .await;
    let organization = OrganizationModule::new(fixture.database.database());
    let set_enabled = |enabled: bool| {
        let organization = organization.clone();
        let change = coral_test_support::change(owner.clone(), 5, '2');
        let user = fixture.user.user_id().clone();
        async move {
            organization
                .set_enabled(&change, &user, &IfMatch::any(), enabled)
                .await
                .unwrap();
        }
    };
    let issued = fixture.refresh(&token, now + SECOND).await.unwrap();
    let token = refresh_token(&issued);
    // Before the disablement, the token authenticates: only the live check
    // refuses it below.
    assert!(
        fixture
            .authenticates(&issued.access_token.access_token)
            .await
    );
    set_enabled(false).await;
    assert!(
        !fixture
            .authenticates(&issued.access_token.access_token)
            .await,
        "live checks still block an issued access token"
    );
    assert_eq!(
        fixture.refresh(&token, now + 2 * SECOND).await.err(),
        Some(TokenRefusal::InvalidGrant)
    );
    let code = fixture
        .issue_code(CLIENT, REEF, &AccessTarget::Reef, true, now)
        .await;
    let access_only = fixture
        .redeem(&code, CLIENT, REEF, AccessTarget::Reef, now + 1)
        .await
        .unwrap();
    assert!(
        access_only.refresh_token.is_none(),
        "a disabled User starts no grant"
    );
    assert_eq!(
        fixture
            .redeem(&code, CLIENT, REEF, AccessTarget::Reef, now + 2)
            .await
            .err(),
        Some(TokenRefusal::InvalidGrant),
        "the sign-in that started no grant spent its code"
    );
    set_enabled(true).await;
    fixture.refresh(&token, now + 3 * SECOND).await.unwrap();
}

/// A storage outage is unavailability, never a rejected credential, and
/// leaves the presented token able to refresh once storage recovers. The
/// refusal carries no cause, so each one logs the database error's kind, and
/// never its text, which names the statement.
#[tokio::test]
async fn a_storage_outage_is_unavailable_and_strands_no_token() {
    use tracing_subscriber::layer::SubscriberExt as _;

    let logs = coral_telemetry::testing::ExportCapture::default();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(logs.log_layer()));
    let fixture = Fixture::new().await;
    let token = fixture.refreshable().await;
    fixture
        .database
        .execute_fixture_sql("ALTER TABLE oauth_refresh_tokens RENAME TO refresh_tokens_away")
        .await
        .unwrap();
    assert_eq!(
        fixture.refresh(&token, NOW + SECOND).await.err(),
        Some(TokenRefusal::Unavailable)
    );
    assert_eq!(
        fixture.tokens.revoke(&token, &fixture.client).await,
        Err(TokenRefusal::Unavailable)
    );
    let failures = logs
        .log_records()
        .into_iter()
        .filter(|record| record.contains("the database failed a statement"))
        .collect::<Vec<_>>();
    assert_eq!(
        failures.len(),
        2,
        "one record for each refusal: {failures:?}"
    );
    for failure in &failures {
        assert!(failure.contains("error.type"), "{failure}");
        assert!(failure.contains("sqlx"), "{failure}");
    }
    let exported = logs.text();
    for private in ["oauth_refresh_tokens", token.as_str()] {
        assert!(!exported.contains(private), "{private} in {exported}");
    }
    fixture
        .database
        .execute_fixture_sql("ALTER TABLE refresh_tokens_away RENAME TO oauth_refresh_tokens")
        .await
        .unwrap();
    fixture.refresh(&token, NOW + 2 * SECOND).await.unwrap();
}

/// Each User holds a bounded number of grants per client; starting one past
/// the bound ends that client's oldest, and no other client's.
#[tokio::test]
async fn a_user_holds_a_bounded_number_of_grants_per_client() {
    let fixture = Fixture::new().await;
    let other = refresh_token(
        &fixture
            .sign_in_with(OTHER_CLIENT, REEF, AccessTarget::Reef, true, NOW)
            .await
            .unwrap(),
    );
    let mut tokens = Vec::new();
    for index in 0..=super::MAX_GRANTS_PER_CLIENT {
        let at = NOW + 1 + i64::try_from(index).unwrap();
        let issued = fixture
            .sign_in_at(REEF, AccessTarget::Reef, true, at)
            .await
            .unwrap();
        tokens.push(refresh_token(&issued));
    }
    let later = NOW + SECOND;
    assert_eq!(
        fixture.refresh(&tokens[0], later).await.err(),
        Some(TokenRefusal::InvalidGrant)
    );
    fixture.refresh(&tokens[1], later).await.unwrap();
    fixture
        .refresh(tokens.last().unwrap(), later)
        .await
        .unwrap();
    fixture
        .tokens
        .refresh(
            &other,
            RefreshRequest {
                client: &fixture.other,
                ..plain_refresh(&fixture.client)
            },
            coral_db::UnixNanos::new(later),
        )
        .await
        .expect("another client's grant survives");
}

/// Processes sharing the database race to redeem one code: exactly one gets
/// tokens, and every other gets the refusal a replayed code gets. A replay
/// ends nothing, so the Refresh Grant the code started still refreshes.
#[tokio::test]
async fn a_code_issues_tokens_once_however_many_redemptions_race() {
    let fixture = Fixture::new().await;
    let peer = fixture.peer().await;
    let resource = fixture.workspace_resource();
    let target = AccessTarget::PrivateMcp(fixture.workspace.clone());
    for refresh_eligible in [true, false] {
        let code = fixture
            .issue_code(CLIENT, &resource, &target, refresh_eligible, NOW)
            .await;
        let mut redemptions = tokio::task::JoinSet::new();
        for index in 0..8 {
            let tokens = if index % 2 == 0 {
                fixture.tokens.clone()
            } else {
                peer.clone()
            };
            let (code, client) = (code.clone(), fixture.client.clone());
            let (resource, target) = (resource.clone(), target.clone());
            redemptions.spawn(async move {
                tokens
                    .redeem_code(
                        &code,
                        bindings(&client, &resource),
                        target,
                        coral_db::UnixNanos::new(NOW + 1),
                    )
                    .await
            });
        }
        let mut issued = Vec::new();
        while let Some(outcome) = redemptions.join_next().await {
            match outcome.unwrap() {
                Ok(tokens) => issued.push(tokens),
                Err(refusal) => assert_eq!(refusal, TokenRefusal::InvalidGrant),
            }
        }
        assert_eq!(issued.len(), 1, "refresh eligible: {refresh_eligible}");
        assert_eq!(issued[0].refresh_token.is_some(), refresh_eligible);
        let replayed = fixture
            .redeem(&code, CLIENT, &resource, target.clone(), NOW + 2)
            .await;
        assert_eq!(replayed.err(), Some(TokenRefusal::InvalidGrant));
        if refresh_eligible {
            fixture
                .refresh(&refresh_token(&issued[0]), NOW + SECOND)
                .await
                .expect("no refused redemption ended the grant");
        }
    }
}

/// A code that cannot be spent, and a redemption that does not repeat the
/// code's bindings, are each refused as an invalid grant, and none spends
/// the code.
#[tokio::test]
async fn a_refused_redemption_leaves_the_code_redeemable() {
    let fixture = Fixture::new().await;
    let resource = fixture.workspace_resource();
    let target = AccessTarget::PrivateMcp(fixture.workspace.clone());
    let code = fixture
        .issue_code(CLIENT, &resource, &target, true, NOW)
        .await;
    let expired = fixture
        .issue_code(CLIENT, &resource, &target, true, NOW)
        .await;
    let matching = bindings(&fixture.client, &resource);
    let lifetime = i64::try_from(AUTHORIZATION_CODE_TTL.as_nanos()).unwrap();
    for (case, presented, redemption, at) in [
        ("an unknown code", "guess", matching, NOW + 1),
        (
            "another client",
            code.as_str(),
            CodeRedemption {
                client: &fixture.other,
                ..matching
            },
            NOW + 1,
        ),
        (
            "another redirect URI",
            code.as_str(),
            CodeRedemption {
                redirect_uri: "http://127.0.0.1/other",
                ..matching
            },
            NOW + 1,
        ),
        (
            "another PKCE verifier",
            code.as_str(),
            CodeRedemption {
                code_challenge: "other",
                ..matching
            },
            NOW + 1,
        ),
        (
            "another resource",
            code.as_str(),
            CodeRedemption {
                resource: REEF,
                ..matching
            },
            NOW + 1,
        ),
        (
            "an expired code",
            expired.as_str(),
            matching,
            NOW + lifetime,
        ),
    ] {
        let refused = fixture
            .tokens
            .redeem_code(
                presented,
                redemption,
                target.clone(),
                coral_db::UnixNanos::new(at),
            )
            .await;
        assert_eq!(refused.err(), Some(TokenRefusal::InvalidGrant), "{case}");
    }
    let issued = fixture
        .redeem(&code, CLIENT, &resource, target, NOW + 1)
        .await
        .expect("no refusal spent the code");
    assert!(issued.refresh_token.is_some());
}

/// A code that repeats every binding but cannot serve the target the request
/// names is refused, and that attempt spends it.
#[tokio::test]
async fn a_code_presented_for_a_target_it_does_not_support_is_spent() {
    let fixture = Fixture::new().await;
    let resource = "https://mcp.example.test/mcp";
    // A code for the Organization MCP Endpoint that names no Workspace.
    let code = fixture
        .issue_code(CLIENT, resource, &AccessTarget::Resource, true, NOW)
        .await;
    for (target, at) in [
        (AccessTarget::PickedWorkspace, NOW + 1),
        (AccessTarget::Resource, NOW + 2),
    ] {
        assert_eq!(
            fixture
                .redeem(&code, CLIENT, resource, target.clone(), at)
                .await
                .err(),
            Some(TokenRefusal::InvalidGrant),
            "{target:?}"
        );
    }
}

/// A refresh-eligible sign-in for a Workspace its User cannot inspect gets an
/// access token alone, and spends its code as any other sign-in does.
#[tokio::test]
async fn a_sign_in_that_starts_no_grant_still_spends_its_code() {
    let fixture = Fixture::new().await;
    let elsewhere = WorkspaceId::parse("0199f7a2-6a6e-7c3d-9a51-2f4e8b7d1c0a").unwrap();
    let resource = format!("https://mcp.example.test/workspaces/{elsewhere}/mcp");
    let target = AccessTarget::PrivateMcp(elsewhere);
    let code = fixture
        .issue_code(CLIENT, &resource, &target, true, NOW)
        .await;
    let issued = fixture
        .redeem(&code, CLIENT, &resource, target.clone(), NOW + 1)
        .await
        .unwrap();
    assert!(issued.refresh_token.is_none());
    assert_eq!(
        fixture
            .redeem(&code, CLIENT, &resource, target, NOW + 2)
            .await
            .err(),
        Some(TokenRefusal::InvalidGrant)
    );
}

/// A redemption that fails after it spent the code issued nothing, so it
/// leaves the code unspent: the client redeems the same code once the
/// failure has passed, and the person does not sign in again.
#[tokio::test]
async fn a_redemption_that_fails_leaves_the_code_redeemable() {
    let fixture = Fixture::new().await;
    let resource = fixture.workspace_resource();
    let target = AccessTarget::PrivateMcp(fixture.workspace.clone());

    // The database refuses the Refresh Grant's first token.
    let code = fixture
        .issue_code(CLIENT, &resource, &target, true, NOW)
        .await;
    fixture
        .database
        .execute_fixture_sql("ALTER TABLE oauth_refresh_tokens RENAME TO refresh_tokens_away")
        .await
        .unwrap();
    assert_eq!(
        fixture
            .redeem(&code, CLIENT, &resource, target.clone(), NOW + 1)
            .await
            .err(),
        Some(TokenRefusal::Unavailable)
    );
    fixture
        .database
        .execute_fixture_sql("ALTER TABLE refresh_tokens_away RENAME TO oauth_refresh_tokens")
        .await
        .unwrap();
    let issued = fixture
        .redeem(&code, CLIENT, &resource, target.clone(), NOW + 2)
        .await
        .expect("the storage failure spent no code");
    fixture
        .refresh(&refresh_token(&issued), NOW + SECOND)
        .await
        .unwrap();

    // No access token can be issued at a host time before the Unix epoch.
    for refresh_eligible in [true, false] {
        let code = fixture
            .issue_code(CLIENT, &resource, &target, refresh_eligible, -2)
            .await;
        assert_eq!(
            fixture
                .redeem(&code, CLIENT, &resource, target.clone(), -1)
                .await
                .err(),
            Some(TokenRefusal::Issuance),
            "refresh eligible: {refresh_eligible}"
        );
        let issued = fixture
            .redeem(&code, CLIENT, &resource, target.clone(), 1)
            .await
            .expect("the issuance failure spent no code");
        assert_eq!(issued.refresh_token.is_some(), refresh_eligible);
    }
}

#[tokio::test]
async fn an_access_token_for_every_target_and_a_refresh_carry_the_stored_issuer_and_subject() {
    let fixture = Fixture::new().await;
    let workspace_resource = fixture.workspace_resource();
    let targets = [
        (
            "registered resource",
            "https://app.example.test",
            AccessTarget::Resource,
        ),
        (
            "Workspace MCP endpoint",
            workspace_resource.as_str(),
            AccessTarget::WorkspaceResource(fixture.workspace.clone()),
        ),
        (
            "Organization MCP Endpoint",
            "https://mcp.example.test/mcp",
            AccessTarget::PickedWorkspace,
        ),
        (
            "private MCP audience",
            workspace_resource.as_str(),
            AccessTarget::PrivateMcp(fixture.workspace.clone()),
        ),
        ("Reef private audience", REEF, AccessTarget::Reef),
    ];

    for (case, resource, target) in targets {
        let initial = fixture
            .sign_in_at(resource, target, true, NOW)
            .await
            .unwrap();
        let refreshed = fixture
            .refresh(&refresh_token(&initial), NOW + SECOND)
            .await
            .unwrap();
        for (stage, token) in [
            ("redeemed code", &initial.access_token.access_token),
            ("refreshed grant", &refreshed.access_token.access_token),
        ] {
            let decoded = jsonwebtoken::dangerous::insecure_decode::<serde_json::Value>(token)
                .unwrap()
                .claims;
            assert_eq!(
                decoded["sub"],
                fixture.user.user_id().as_str(),
                "{case} ({stage})"
            );
            assert_eq!(decoded["idp_iss"], IDP_ISSUER, "{case} ({stage})");
            assert_eq!(decoded["idp_sub"], IDP_SUBJECT, "{case} ({stage})");
        }
    }
}

/// A User signed in by `NameID` holds neither column in `users`: every token
/// omits both claims and still authenticates as that User.
#[tokio::test]
async fn a_user_without_stored_subject_omits_upstream_claims() {
    let fixture = Fixture::new().await;
    let name_id_user = crate::tests::provisioned(
        UserDirectory::new(fixture.database.database())
            .provision_login(VerifiedLogin::name_id(
                "name-id-person",
                None,
                coral_db::UnixNanos::new(2),
            ))
            .await
            .unwrap(),
    );
    fixture
        .codes
        .issue(
            "name-id-code",
            "name-id-sign-in",
            &AuthorizationGrant {
                user_id: name_id_user.to_string(),
                client_id: CLIENT.into(),
                redirect_uri: REDIRECT.into(),
                code_challenge: "challenge".into(),
                resource: REEF.into(),
                workspace_id: None,
                refresh_eligible: true,
            },
            coral_db::UnixNanos::new(NOW),
        )
        .await
        .unwrap();
    let initial = fixture
        .redeem("name-id-code", CLIENT, REEF, AccessTarget::Reef, NOW + 1)
        .await
        .unwrap();
    let refreshed = fixture
        .refresh(&refresh_token(&initial), NOW + SECOND)
        .await
        .unwrap();
    let session_handle = fixture
        .tokens
        .start_web_session(
            &refresh_token(&refreshed),
            &fixture.client,
            Duration::from_hours(1),
            coral_db::UnixNanos::new(NOW + 2 * SECOND),
        )
        .await
        .unwrap()
        .handle;
    let session_minted = fixture
        .tokens
        .web_session_token(
            session_handle.expose(),
            &fixture.client,
            coral_db::UnixNanos::new(NOW + 3 * SECOND),
        )
        .await
        .unwrap();
    for (stage, token) in [
        ("redeemed", &initial.access_token.access_token),
        ("refreshed", &refreshed.access_token.access_token),
        ("web session", &session_minted.access_token.access_token),
    ] {
        let decoded = jsonwebtoken::dangerous::insecure_decode::<serde_json::Value>(token)
            .unwrap()
            .claims;
        assert_eq!(decoded["sub"], name_id_user.as_str(), "{stage}");
        assert!(decoded.get("idp_iss").is_none(), "{stage}");
        assert!(decoded.get("idp_sub").is_none(), "{stage}");
        let (principal, _now) = fixture
            .authentication()
            .authenticate_user(Some(token), "reef")
            .await
            .unwrap();
        assert_eq!(
            principal.principal().id().as_str(),
            name_id_user.as_str(),
            "{stage}"
        );
    }
}

#[test]
fn a_refresh_token_never_prints() {
    let (token, _digest) = super::RefreshToken::generate().unwrap();
    assert_eq!(format!("{token:?}"), "RefreshToken(<redacted>)");
}
