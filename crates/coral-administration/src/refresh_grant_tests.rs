//! Access removal ends the Refresh Grants the removed access supported.
use std::sync::Arc;
use std::time::Duration;

use crate::AccessLifecycleModule;
use coral_auth::authorization_codes::{AuthorizationCodes, AuthorizationGrant, CodeRedemption};
use coral_auth::oauth_clients::{
    AuthenticatedClient, ClientMetadataError, ClientMetadataResolver, OAuthClientRegistration,
    OAuthClients, PresentedCredential,
};
use coral_auth::user_tokens::{AccessTarget, RefreshRequest, TokenRefusal, UserTokens};
use coral_auth::{
    LoginProvisioning, SessionTokenIssuer, UserDirectory, UserIdentifier, UserIdentifierKind,
    VerifiedLogin,
};
use coral_test_support::TestDatabase;
use coral_workspace::{
    AuthenticatedUser, ChangeContext, IfMatch, OrganizationModule, WorkspaceDisplayName,
    WorkspaceId, WorkspaceModule, WorkspaceRole,
};

const NOW: i64 = 1_800_000_000_000_000_000;
const CLIENT: &str = "https://client.example.test/oauth/client.json";

struct Fixture {
    database: TestDatabase,
    tokens: UserTokens,
    issuer: SessionTokenIssuer,
    organization: OrganizationModule,
    workspaces: WorkspaceModule,
    administration: AccessLifecycleModule,
    owner: AuthenticatedUser,
    member: AuthenticatedUser,
    workspace: WorkspaceId,
    sign_ins: std::sync::atomic::AtomicUsize,
    /// `CLIENT`, authenticated as its token requests would be.
    client: AuthenticatedClient,
}

/// A URL client authenticates without its metadata document, so no test
/// here ever resolves one.
struct NoFetch;

#[async_trait::async_trait]
impl ClientMetadataResolver for NoFetch {
    async fn resolve(&self, _: &str) -> Result<OAuthClientRegistration, ClientMetadataError> {
        panic!("client authentication must never fetch URLs")
    }
}

fn change(user: &AuthenticatedUser) -> ChangeContext {
    coral_test_support::change(user.clone(), 100, '1')
}

impl Fixture {
    async fn new() -> Self {
        let database = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let db = database.database();
        let issuer = SessionTokenIssuer::new(
            Some("https://auth.example.test"),
            coral_test_support::p256_pkcs8(),
            Duration::from_mins(5),
        )
        .unwrap();
        let workspaces = WorkspaceModule::new(db.clone());
        let organization = OrganizationModule::new(db.clone());
        let directory = UserDirectory::new(db.clone()).with_bootstrap_owner(UserIdentifier::new(
            UserIdentifierKind::Subject,
            "owner-sub",
        ));
        let provision = async |subject, at| match directory
            .provision_login(VerifiedLogin::oidc(
                "https://idp.example.test",
                subject,
                None,
                coral_db::UnixNanos::new(at),
            ))
            .await
            .unwrap()
        {
            LoginProvisioning::Provisioned(user_id) => {
                organization.resolve_user_authority(&user_id).await.unwrap()
            }
            other => panic!("expected provisioned User, got {other:?}"),
        };
        let owner = provision("owner-sub", 1).await;
        let member = provision("member-sub", 2).await;
        let workspace = workspaces
            .create(
                &change(&owner),
                WorkspaceDisplayName::parse("Work").unwrap(),
            )
            .await
            .unwrap()
            .id()
            .clone();
        let client = OAuthClients::new(db.clone(), Arc::new(NoFetch))
            .authenticate(CLIENT, &PresentedCredential::None)
            .await
            .unwrap();
        let fixture = Self {
            client,
            tokens: UserTokens::new(db.clone(), issuer.clone()),
            issuer,
            organization,
            administration: AccessLifecycleModule::new(db, workspaces.clone()),
            workspaces,
            owner,
            member,
            workspace,
            database,
            sign_ins: std::sync::atomic::AtomicUsize::new(0),
        };
        fixture.join_workspace().await;
        fixture
    }

    async fn join_workspace(&self) {
        let member = self
            .organization
            .resolve_user_authority(self.member.user_id())
            .await
            .unwrap();
        self.workspaces
            .set_membership(
                &change(&self.owner),
                &self.workspace,
                &member,
                WorkspaceRole::Member,
            )
            .await
            .unwrap();
    }

    async fn peer(&self) -> UserTokens {
        UserTokens::new(
            Arc::new(self.database.connect_peer().await.unwrap()),
            self.issuer.clone(),
        )
    }

    /// The member signs in for `target` and gets a refresh token.
    async fn sign_in(&self, target: AccessTarget) -> String {
        let index = self
            .sign_ins
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let resource = match target {
            AccessTarget::PrivateMcp(_) | AccessTarget::WorkspaceResource(_) => {
                format!("https://mcp.example.test/workspaces/{}/mcp", self.workspace)
            }
            _ => "https://reef.example.test".to_owned(),
        };
        let grant = AuthorizationGrant {
            user_id: self.member.user_id().to_string(),
            client_id: CLIENT.into(),
            redirect_uri: "http://127.0.0.1/callback".into(),
            code_challenge: "challenge".into(),
            resource: resource.clone(),
            workspace_id: None,
            refresh_eligible: true,
        };
        let code = format!("code-{index}");
        AuthorizationCodes::new(self.database.database())
            .issue(
                &code,
                &format!("sign-in-{index}"),
                &grant,
                coral_db::UnixNanos::new(NOW),
            )
            .await
            .unwrap();
        let issued = self
            .tokens
            .redeem_code(
                &code,
                CodeRedemption {
                    client: &self.client,
                    redirect_uri: &grant.redirect_uri,
                    code_challenge: "challenge",
                    resource: &resource,
                },
                target,
                coral_db::UnixNanos::new(NOW + 1),
            )
            .await
            .unwrap();
        issued.refresh_token.unwrap().expose().to_owned()
    }

    /// Refreshes `token` and returns its successor, or the refusal.
    async fn refresh(&self, tokens: &UserTokens, token: &str) -> Result<String, TokenRefusal> {
        let request = RefreshRequest {
            client: &self.client,
            resource: None,
            audience: None,
        };
        tokens
            .refresh(token, request, coral_db::UnixNanos::new(NOW + 2))
            .await
            .map(|issued| issued.refresh_token.unwrap().expose().to_owned())
    }

    async fn remove_from_workspace(&self) {
        self.administration
            .remove_workspace_member(
                &change(&self.owner),
                &self.workspace,
                self.member.user_id(),
                &IfMatch::any(),
            )
            .await
            .unwrap();
    }
}

/// Losing a Workspace Membership ends that Workspace's grants; losing the
/// Organization Membership ends every grant. Rejoining revives none.
#[tokio::test]
async fn removal_ends_the_grants_it_takes_away_and_rejoining_revives_none() {
    let fixture = Fixture::new().await;
    let workspace_grant = fixture
        .sign_in(AccessTarget::PrivateMcp(fixture.workspace.clone()))
        .await;
    let public_workspace_grant = fixture
        .sign_in(AccessTarget::WorkspaceResource(fixture.workspace.clone()))
        .await;
    let reef_grant = fixture.sign_in(AccessTarget::Reef).await;
    let session = fixture
        .tokens
        .start_web_session(
            &fixture.sign_in(AccessTarget::Reef).await,
            &fixture.client,
            Duration::from_hours(1),
            coral_db::UnixNanos::new(NOW + 2),
        )
        .await
        .unwrap()
        .handle;

    fixture.remove_from_workspace().await;
    fixture.join_workspace().await;
    for grant in [workspace_grant, public_workspace_grant] {
        assert_eq!(
            fixture.refresh(&fixture.tokens, &grant).await,
            Err(TokenRefusal::InvalidGrant),
            "rejoining the Workspace revives no grant"
        );
    }
    let reef_grant = fixture
        .refresh(&fixture.tokens, &reef_grant)
        .await
        .expect("an unscoped grant survives Workspace removal");

    let membership = fixture
        .organization
        .provision_login(&change(&fixture.member))
        .await
        .unwrap();
    fixture
        .administration
        .remove_organization_member(
            &change(&fixture.owner),
            fixture.member.user_id(),
            &IfMatch::version(membership.version()),
            None,
        )
        .await
        .unwrap();
    fixture
        .organization
        .provision_login(&change(&fixture.member))
        .await
        .unwrap();
    assert_eq!(
        fixture.refresh(&fixture.tokens, &reef_grant).await,
        Err(TokenRefusal::InvalidGrant),
        "rejoining the Organization revives no grant"
    );
    assert_eq!(
        fixture
            .tokens
            .web_session_token(
                session.expose(),
                &fixture.client,
                coral_db::UnixNanos::new(NOW + 3)
            )
            .await
            .err(),
        Some(TokenRefusal::InvalidGrant),
        "removal ends the web session with its grant"
    );
}

/// Whichever of a Workspace removal and a refresh commits first, no token
/// for that Workspace refreshes once the removal has committed.
#[tokio::test]
async fn a_removal_racing_a_refresh_leaves_nothing_refreshable() {
    let fixture = Fixture::new().await;
    let peer = fixture.peer().await;
    for round in 0..3 {
        let token = fixture
            .sign_in(AccessTarget::PrivateMcp(fixture.workspace.clone()))
            .await;
        let (refreshed, ()) = tokio::join!(
            fixture.refresh(&peer, &token),
            fixture.remove_from_workspace(),
        );
        // Rejoin first, so only the removal's retirement can refuse what the
        // race left behind, not the missing Membership.
        fixture.join_workspace().await;
        match refreshed {
            Ok(successor) => assert_eq!(
                fixture.refresh(&fixture.tokens, &successor).await,
                Err(TokenRefusal::InvalidGrant),
                "round {round}"
            ),
            Err(refusal) => assert_eq!(refusal, TokenRefusal::InvalidGrant, "round {round}"),
        }
        assert_eq!(
            fixture.refresh(&fixture.tokens, &token).await,
            Err(TokenRefusal::InvalidGrant),
            "round {round}"
        );
    }
}
