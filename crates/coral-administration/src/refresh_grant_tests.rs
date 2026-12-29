//! Access removal ends the Refresh Grants and subscriptions the removed access supported.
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
use coral_db::UnixNanos;
use coral_notifications::WebPush;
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

    fn web_push(&self) -> (tempfile::TempDir, WebPush) {
        let dir = tempfile::tempdir().unwrap();
        let push = WebPush::new(
            self.database.database(),
            coral_credentials::CredentialVault::open(&dir.path().join("vault")).unwrap(),
            Some(coral_outbound::PushHosts::default()),
            "https://reef.example.test",
            coral_outbound::DestinationPolicy::default(),
        )
        .unwrap();
        (dir, push)
    }

    async fn change_password(&self, push: &WebPush, url: &str, at: UnixNanos) {
        use coral_auth::user_tokens::PasswordChangeOutcome;
        let session = self
            .tokens
            .start_web_session(
                &self.sign_in(AccessTarget::Reef).await,
                &self.client,
                Duration::from_hours(1),
                at,
            )
            .await
            .unwrap();
        let prepared = self
            .tokens
            .prepare_web_session_password_change(session.handle.expose(), &self.client, at)
            .await
            .unwrap();
        // Even this browser loses its subscription while its Web Session survives.
        register_browser(
            push,
            &self.member,
            prepared.ticket.session_digest(),
            url,
            at,
        )
        .await
        .unwrap();
        assert_eq!(
            crate::change_web_session_password(
                &self.tokens,
                &prepared.ticket,
                "initial password",
                "a new password",
                at,
            )
            .await
            .unwrap(),
            PasswordChangeOutcome::Changed
        );
        self.tokens
            .web_session_token(session.handle.expose(), &self.client, at)
            .await
            .unwrap();
    }

    async fn reset_password(&self, at: UnixNanos) {
        use coral_auth::credential_links::{self, CredentialLinkEligibility, CredentialLinkError};
        use coral_auth::sign_in_credentials::{self, NewPassword, PasswordCheck};
        let db = self.database.database();
        let link = credential_links::create(&db, &self.owner, self.member.user_id(), at)
            .await
            .unwrap();
        let name = coral_workspace::ProfileName::parse("Ada").unwrap();
        let password = NewPassword::parse("a new password").unwrap();
        let reset = || {
            crate::consume_credential_link(
                &db,
                link.value.expose(),
                &name,
                &password,
                CredentialLinkEligibility::AnyMember,
                at,
            )
        };

        // A failed cleanup must leave both the old password and the single-use link valid.
        self.database
            .execute_fixture_sql(
                "ALTER TABLE notification_subscriptions RENAME TO subscriptions_away",
            )
            .await
            .unwrap();
        assert!(matches!(
            reset().await,
            Err(CredentialLinkError::Database(_))
        ));
        self.database
            .execute_fixture_sql(
                "ALTER TABLE subscriptions_away RENAME TO notification_subscriptions",
            )
            .await
            .unwrap();
        assert_eq!(
            sign_in_credentials::check(&db, self.member.user_id(), "initial password")
                .await
                .unwrap(),
            PasswordCheck::Matches
        );
        assert_eq!(reset().await.unwrap(), *self.member.user_id());
    }

    async fn disable_and_reactivate(&self, at: coral_db::UnixNanos) {
        use crate::{LifecycleTarget, SyncMember, UpstreamLifecycleWorkflow};
        use coral_auth::UpstreamIdentity;
        use coral_workspace::TraceId;

        let sync =
            UpstreamLifecycleWorkflow::new(self.database.database(), self.workspaces.clone());
        for upstream_disabled in [true, false] {
            let input = SyncMember {
                target: LifecycleTarget {
                    identity: Some(UpstreamIdentity::Oidc {
                        issuer: "https://idp.example.test",
                        subject: "member-sub",
                    }),
                    email: None,
                },
                upstream_disabled,
                removed: false,
            };
            let result = sync
                .sync_member(input, at, TraceId::current_or_new())
                .await
                .unwrap();
            assert!(
                matches!(result, crate::MemberSyncOutcome::Updated { enabled, .. } if enabled != upstream_disabled)
            );
        }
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

    /// `user` signs in for `target` and gets `(access_token, refresh_token)`.
    async fn sign_in_user(
        &self,
        user: &coral_workspace::UserId,
        target: AccessTarget,
    ) -> (String, String) {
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
            user_id: user.to_string(),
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
        (
            issued.access_token.access_token,
            issued.refresh_token.unwrap().expose().to_owned(),
        )
    }

    /// The member signs in for `target` and gets a refresh token.
    async fn sign_in(&self, target: AccessTarget) -> String {
        self.sign_in_user(self.member.user_id(), target).await.1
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

async fn register_browser(
    push: &WebPush,
    user: &AuthenticatedUser,
    session: &str,
    url: &str,
    now: UnixNanos,
) -> Result<(), coral_notifications::Error> {
    update_browser(
        push,
        user,
        crate::SubscriptionChange::Register(session),
        url,
        now,
    )
    .await
}

#[tokio::test]
async fn only_a_live_session_can_restore_a_missing_browser() {
    use crate::SubscriptionChange::Renew;
    use coral_auth::user_tokens::test_web_session_digest;
    let f = Fixture::new().await;
    let db = f.database.database();
    let (_dir, push) = f.web_push();
    let now = UnixNanos::new(NOW);
    let url = "https://fcm.googleapis.com/send/returning";
    let owner = test_web_session_digest(&db, f.owner.user_id(), now)
        .await
        .unwrap();
    let member = test_web_session_digest(&db, f.member.user_id(), now)
        .await
        .unwrap();
    for (session, at) in [
        ("", now),
        (owner.as_str(), now),
        (&member, now.saturating_add(Duration::from_hours(1))),
    ] {
        assert!(matches!(
            update_browser(&push, &f.member, Renew(session), url, at).await,
            Err(coral_notifications::Error::PermissionDenied)
        ));
        for user in [&f.member, &f.owner] {
            assert!(!push.remove(user, url).await.unwrap());
        }
    }
    update_browser(&push, &f.member, Renew(&member), url, now)
        .await
        .unwrap();
    assert!(push.remove(&f.member, url).await.unwrap());
    register_browser(&push, &f.owner, &owner, url, now)
        .await
        .unwrap();
    update_browser(&push, &f.member, Renew(&member), url, now)
        .await
        .unwrap();
    assert!(push.remove(&f.owner, url).await.unwrap());
}

async fn update_browser(
    push: &WebPush,
    user: &AuthenticatedUser,
    change: crate::SubscriptionChange<'_>,
    url: &str,
    now: UnixNanos,
) -> Result<(), coral_notifications::Error> {
    const P256DH: &str =
        "BLn9b-VR0ca83knDNZ32dCHGyjJp-1riX9ZTN40MqV8K_LpQmLqxC_DoHvqvFXO_nGdAB4W9dogZb_sM-uV4JbY";
    crate::update_web_push(
        push,
        user,
        change,
        url,
        P256DH,
        "_ordMnz7uTCmrpBTeUV4Bw",
        now,
    )
    .await
}

#[tokio::test]
async fn an_ended_or_expired_session_cannot_reclaim_a_transferred_browser() {
    use coral_auth::user_tokens::{retire_user_grants_in_transaction, test_web_session_digest};
    let f = Fixture::new().await;
    let db = f.database.database();
    let (_dir, push) = f.web_push();
    let now = UnixNanos::new(NOW);
    let url = "https://fcm.googleapis.com/send/shared";
    let owner = test_web_session_digest(&db, f.owner.user_id(), now)
        .await
        .unwrap();
    let member = test_web_session_digest(&db, f.member.user_id(), now)
        .await
        .unwrap();
    register_browser(&push, &f.owner, &owner, url, now)
        .await
        .unwrap();
    register_browser(&push, &f.member, &member, url, now)
        .await
        .unwrap();
    let refused = async |at| {
        assert!(matches!(
            register_browser(&push, &f.owner, &owner, url, at).await,
            Err(coral_notifications::Error::PermissionDenied)
        ));
        assert!(!push.remove(&f.owner, url).await.unwrap());
    };
    refused(now.saturating_add(Duration::from_hours(1))).await;
    let mut tx = db.begin().await.unwrap();
    retire_user_grants_in_transaction(&mut tx, f.owner.user_id())
        .await
        .unwrap();
    tx.commit().await.unwrap();
    refused(now).await;
    assert!(push.remove(&f.member, url).await.unwrap());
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

#[expect(
    clippy::too_many_lines,
    reason = "single table test verifies upstream suspension, grant/session retirement, and reactivation across oidc, saml, and built-in"
)]
// Catches: upstream suspension leaving Refresh Grants or Web Sessions alive,
// reactivation reviving retired grants, or refusing removal of the last enabled
// Organization Owner mutating state or retiring grants.
#[tokio::test]
async fn suspending_an_organization_member_retires_grants_and_sessions_across_sign_in_modes() {
    use crate::{LifecycleTarget, MemberSyncOutcome, SyncMember, UpstreamLifecycleWorkflow};
    use coral_auth::sign_in_credentials::{self, NewPassword, PasswordCheck};
    use coral_auth::{
        AuthenticationError, PrincipalAuthentication, PrivateAudience, UpstreamIdentity,
        WorkspaceFixedBy,
    };
    use coral_test_support::ManualClock;
    use coral_workspace::{OrganizationRole, TraceId, VerifiedUserProfile};

    let fixture = Fixture::new().await;
    let db = fixture.database.database();
    let clock = Arc::new(ManualClock::starting_at(coral_db::UnixNanos::new(NOW + 2)));
    let authentication = PrincipalAuthentication::new(
        &fixture.issuer,
        fixture.organization.clone(),
        fixture.workspaces.clone(),
        clock,
    );
    let directory = UserDirectory::new(db.clone());
    let upstream = UpstreamLifecycleWorkflow::new(db.clone(), fixture.workspaces.clone());
    let ws_resource = format!(
        "https://mcp.example.test/workspaces/{}/mcp",
        fixture.workspace
    );

    // Refusing removal of the last enabled Organization Owner leaves their
    // grants, Web Session, version, and enabled state untouched.
    let (_, owner_rt) = fixture
        .sign_in_user(fixture.owner.user_id(), AccessTarget::Reef)
        .await;
    let (_, owner_session_rt) = fixture
        .sign_in_user(fixture.owner.user_id(), AccessTarget::Reef)
        .await;
    let owner_session = fixture
        .tokens
        .start_web_session(
            &owner_session_rt,
            &fixture.client,
            Duration::from_hours(1),
            coral_db::UnixNanos::new(NOW + 2),
        )
        .await
        .unwrap()
        .handle;
    let last_owner_refusal = fixture
        .administration
        .remove_organization_member(
            &change(&fixture.owner),
            fixture.owner.user_id(),
            &IfMatch::version(coral_db::Version::new(1).unwrap()),
            None,
        )
        .await;
    assert!(matches!(
        last_owner_refusal,
        Err(crate::Error::Workspace(
            coral_workspace::Error::LastOrganizationOwner
        ))
    ));
    let (owner_after, _) = fixture
        .organization
        .inspect_current_membership(&fixture.owner)
        .await
        .unwrap();
    assert_eq!(owner_after.version().get(), 1);
    assert!(owner_after.enabled());
    fixture
        .refresh(&fixture.tokens, &owner_rt)
        .await
        .expect("refused removal keeps the Owner's Refresh Grant");
    fixture
        .tokens
        .web_session_token(
            owner_session.expose(),
            &fixture.client,
            coral_db::UnixNanos::new(NOW + 3),
        )
        .await
        .expect("refused removal keeps the Owner's Web Session");

    let password = "correct horse battery";
    let password_hash = NewPassword::parse(password).unwrap().hash().await.unwrap();

    for mode in ["oidc", "saml", "built-in"] {
        let (user_id, target) = match mode {
            "oidc" => match directory
                .provision_login(
                    VerifiedLogin::oidc(
                        "https://idp.example.test",
                        "oidc-target",
                        Some("OIDC Member"),
                        coral_db::UnixNanos::new(10),
                    )
                    .with_profile(VerifiedUserProfile::new(
                        Some("OIDC Member"),
                        Some("oidc@example.test"),
                        Some(true),
                        None,
                    )),
                )
                .await
                .unwrap()
            {
                LoginProvisioning::Provisioned(id) => (
                    id,
                    LifecycleTarget {
                        identity: Some(UpstreamIdentity::Oidc {
                            issuer: "https://idp.example.test",
                            subject: "oidc-target",
                        }),
                        email: None,
                    },
                ),
                other => panic!("expected provisioned OIDC user, got {other:?}"),
            },
            "saml" => match directory
                .provision_login(
                    VerifiedLogin::name_id(
                        "saml-target@example.test",
                        Some("SAML Member"),
                        coral_db::UnixNanos::new(11),
                    )
                    .with_profile(VerifiedUserProfile::new(
                        Some("SAML Member"),
                        Some("saml@example.test"),
                        Some(true),
                        None,
                    )),
                )
                .await
                .unwrap()
            {
                LoginProvisioning::Provisioned(id) => (
                    id,
                    LifecycleTarget {
                        identity: Some(UpstreamIdentity::NameId("saml-target@example.test")),
                        email: None,
                    },
                ),
                other => panic!("expected provisioned SAML user, got {other:?}"),
            },
            "built-in" => {
                let mut tx = db.begin().await.unwrap();
                OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
                    .await
                    .unwrap();
                let id = UserDirectory::create_preprovisioned_user_in_transaction(
                    &mut tx,
                    Some("Built-in Member"),
                    coral_db::UnixNanos::new(12),
                )
                .await
                .unwrap();
                OrganizationModule::provision_login_in_transaction(
                    &mut tx,
                    &ChangeContext::new(
                        AuthenticatedUser::organization_member(
                            id.clone(),
                            OrganizationRole::Member,
                        ),
                        coral_db::UnixNanos::new(12),
                        TraceId::parse(&"1".repeat(32)).unwrap(),
                    ),
                )
                .await
                .unwrap();
                OrganizationModule::refresh_profile_in_transaction(
                    &mut tx,
                    &id,
                    VerifiedUserProfile::new(
                        Some("Built-in Member"),
                        Some("builtin@example.test"),
                        Some(true),
                        None,
                    ),
                    coral_db::UnixNanos::new(12),
                )
                .await
                .unwrap();
                sign_in_credentials::set_in_transaction(
                    &mut tx,
                    &id,
                    &password_hash,
                    coral_db::UnixNanos::new(12),
                )
                .await
                .unwrap();
                tx.commit().await.unwrap();
                (
                    id,
                    LifecycleTarget {
                        identity: None,
                        email: Some("builtin@example.test"),
                    },
                )
            }
            _ => unreachable!(),
        };

        let user = fixture
            .organization
            .resolve_user_authority(&user_id)
            .await
            .unwrap();
        fixture
            .workspaces
            .set_membership(
                &change(&fixture.owner),
                &fixture.workspace,
                &user,
                WorkspaceRole::Member,
            )
            .await
            .unwrap();

        let (reef_jwt, reef_rt) = fixture.sign_in_user(&user_id, AccessTarget::Reef).await;
        let (ws_jwt, ws_rt) = fixture
            .sign_in_user(
                &user_id,
                AccessTarget::WorkspaceResource(fixture.workspace.clone()),
            )
            .await;
        let (_, session_rt) = fixture.sign_in_user(&user_id, AccessTarget::Reef).await;
        let web_session = fixture
            .tokens
            .start_web_session(
                &session_rt,
                &fixture.client,
                Duration::from_hours(1),
                coral_db::UnixNanos::new(NOW + 2),
            )
            .await
            .unwrap()
            .handle;

        authentication
            .authenticate_user(Some(&reef_jwt), PrivateAudience::Reef.as_str())
            .await
            .expect(mode);
        authentication
            .authenticate(
                WorkspaceFixedBy::Url(&fixture.workspace),
                Some(&ws_jwt),
                &ws_resource,
            )
            .await
            .expect(mode);

        let suspended = upstream
            .sync_member(
                SyncMember {
                    target,
                    upstream_disabled: true,
                    removed: false,
                },
                coral_db::UnixNanos::new(20),
                TraceId::parse(&"2".repeat(32)).unwrap(),
            )
            .await
            .expect(mode);
        assert_eq!(
            suspended,
            MemberSyncOutcome::Updated {
                user_id: user_id.clone(),
                enabled: false,
            },
            "{mode}"
        );

        // Access tokens, Web Sessions, and Refresh Grants are blocked immediately.
        assert_eq!(
            authentication
                .authenticate_user(Some(&reef_jwt), PrivateAudience::Reef.as_str())
                .await
                .unwrap_err(),
            AuthenticationError::Unauthenticated,
            "{mode}"
        );
        assert_eq!(
            authentication
                .authenticate(
                    WorkspaceFixedBy::Url(&fixture.workspace),
                    Some(&ws_jwt),
                    &ws_resource,
                )
                .await
                .unwrap_err(),
            AuthenticationError::Unauthenticated,
            "{mode}"
        );
        assert_eq!(
            fixture
                .tokens
                .web_session_token(
                    web_session.expose(),
                    &fixture.client,
                    coral_db::UnixNanos::new(NOW + 3),
                )
                .await
                .err(),
            Some(TokenRefusal::InvalidGrant),
            "{mode}"
        );
        for rt in [&reef_rt, &ws_rt] {
            assert_eq!(
                fixture.refresh(&fixture.tokens, rt).await,
                Err(TokenRefusal::InvalidGrant),
                "{mode}"
            );
        }
        if mode == "built-in" {
            assert_eq!(
                sign_in_credentials::check(&db, &user_id, password)
                    .await
                    .unwrap(),
                PasswordCheck::Matches,
                "upstream suspension preserves Sign-in Credentials"
            );
        }

        // Upstream reactivation (`upstream_disabled = false`) immediately
        // restores access while keeping retired Refresh Grants and Web Sessions dead.
        let reactivated = upstream
            .sync_member(
                SyncMember {
                    target,
                    upstream_disabled: false,
                    removed: false,
                },
                coral_db::UnixNanos::new(21),
                TraceId::parse(&"3".repeat(32)).unwrap(),
            )
            .await
            .expect(mode);
        assert_eq!(
            reactivated,
            MemberSyncOutcome::Updated {
                user_id: user_id.clone(),
                enabled: true,
            },
            "{mode}"
        );
        authentication
            .authenticate_user(Some(&reef_jwt), PrivateAudience::Reef.as_str())
            .await
            .expect(mode);
        authentication
            .authenticate(
                WorkspaceFixedBy::Url(&fixture.workspace),
                Some(&ws_jwt),
                &ws_resource,
            )
            .await
            .expect(mode);
        assert_eq!(
            fixture.refresh(&fixture.tokens, &reef_rt).await,
            Err(TokenRefusal::InvalidGrant),
            "{mode}: reactivation never revives a retired grant"
        );
        assert_eq!(
            fixture
                .tokens
                .web_session_token(
                    web_session.expose(),
                    &fixture.client,
                    coral_db::UnixNanos::new(NOW + 4),
                )
                .await
                .err(),
            Some(TokenRefusal::InvalidGrant),
            "{mode}: reactivation never revives a retired Web Session"
        );
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "single table-driven check across all five access-loss and credential-change push revocations"
)]
async fn organization_access_loss_or_a_new_credential_ends_every_browser_for_one_user() {
    use coral_auth::sign_in_credentials::{self, NewPassword};
    use coral_auth::user_tokens::test_web_session_digest;

    #[derive(Clone, Copy, Debug)]
    enum Change {
        Workspace,
        Disable,
        Password,
        CredentialLink,
        Organization,
    }

    let (f, initial_hash) = tokio::join!(Fixture::new(), async {
        NewPassword::parse("initial password")
            .unwrap()
            .hash()
            .await
            .unwrap()
    });
    let db = f.database.database();
    let (_dir, push) = f.web_push();
    let at = UnixNanos::new(NOW + 2);
    let a = "https://fcm.googleapis.com/send/a";
    let b = "https://fcm.googleapis.com/send/b";
    let phone = "https://fcm.googleapis.com/send/phone";
    let owner_url = "https://fcm.googleapis.com/send/owner";

    let seed_initial_password = async || {
        let mut tx = db.begin().await.unwrap();
        sign_in_credentials::set_in_transaction(&mut tx, f.member.user_id(), &initial_hash, at)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    };

    // Order runs `Organization` last so `member-sub` stays linked for `Disable`
    // and all 5 changes reuse one migrated database, WebPush vault, and Argon2 hash.
    for (case, member_browsers_remain) in [
        (Change::Workspace, true),
        (Change::Disable, false),
        (Change::Password, false),
        (Change::CredentialLink, false),
        (Change::Organization, false),
    ] {
        let owner_session = test_web_session_digest(&db, f.owner.user_id(), at)
            .await
            .unwrap();
        let member_session = test_web_session_digest(&db, f.member.user_id(), at)
            .await
            .unwrap();
        register_browser(&push, &f.owner, &owner_session, owner_url, at)
            .await
            .unwrap();
        for url in [a, b] {
            register_browser(&push, &f.member, &member_session, url, at)
                .await
                .unwrap();
        }

        match case {
            Change::Workspace => {
                f.remove_from_workspace().await;
            }
            Change::Disable => {
                f.disable_and_reactivate(at).await;
            }
            Change::Password => {
                seed_initial_password().await;
                f.change_password(&push, phone, at).await;
            }
            Change::CredentialLink => {
                seed_initial_password().await;
                f.reset_password(at).await;
            }
            Change::Organization => {
                let membership = f
                    .organization
                    .provision_login(&change(&f.member))
                    .await
                    .unwrap();
                f.administration
                    .remove_organization_member(
                        &change(&f.owner),
                        f.member.user_id(),
                        &IfMatch::version(membership.version()),
                        None,
                    )
                    .await
                    .unwrap();
                f.organization
                    .provision_login(&change(&f.member))
                    .await
                    .unwrap();
            }
        }

        for url in [a, b] {
            assert_eq!(
                push.remove(&f.member, url).await.unwrap(),
                member_browsers_remain,
                "{case:?}: {url}"
            );
        }
        if matches!(case, Change::Password) {
            assert!(
                !push.remove(&f.member, phone).await.unwrap(),
                "Password: session's own browser subscription must also be removed"
            );
        }
        assert!(
            push.remove(&f.owner, owner_url).await.unwrap(),
            "{case:?}: owner's browser must remain"
        );

        if matches!(case, Change::Workspace) {
            f.join_workspace().await;
        }
    }
}
