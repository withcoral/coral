use std::sync::Arc;
use std::time::Duration;

use super::accounts::ConnectedScope;
use super::*;
use crate::{
    DesignateOwner, DesignatedOwner, LifecycleError, LifecycleTarget, MemberSyncOutcome,
    SyncMember, UpstreamLifecycleWorkflow,
};
use coral_auth::authorization_codes::{AuthorizationCodes, AuthorizationGrant, CodeRedemption};
use coral_auth::oauth_clients::{
    AuthenticatedClient, ClientMetadataError, ClientMetadataResolver, OAuthClientRegistration,
    OAuthClients, PresentedCredential,
};
use coral_auth::user_tokens::{AccessTarget, RefreshRequest, TokenRefusal, UserTokens};
use coral_auth::{
    AuthenticationError, LoginProvisioning, PrincipalAuthentication, PrivateAudience,
    SessionTokenIssuer, UpstreamIdentity, UserDirectory, UserIdentifier, UserIdentifierKind,
    VerifiedLogin, WorkspaceFixedBy,
};
use coral_db::{Clock as _, UnixNanos};
use coral_test_support::ManualClock;
use coral_tools::{
    AuthoredToolDescription, AuthoredToolSource, PrivateToolChangeContext, PrivateToolModule,
    PrivateToolPath, PrivateToolSave,
};
use coral_workspace::{
    AuthenticatedPrincipal, AuthenticatedUser, IfMatch, OrganizationModule, OrganizationRole,
    OwnerDesignationChange, TraceId, VerifiedUserProfile, WorkspaceDisplayName, WorkspaceId,
    WorkspaceModule, WorkspaceRole,
};

const NOW: i64 = 1_800_000_000_000_000_000;
const ISSUER: &str = "https://idp.example.test";
const AUTH_ISSUER: &str = "https://auth.example.test";
const CLIENT: &str = "https://client.example.test/oauth/client.json";
const REEF_RESOURCE: &str = "https://reef.example.test";

struct NoFetch;

#[async_trait::async_trait]
impl ClientMetadataResolver for NoFetch {
    async fn resolve(&self, _: &str) -> Result<OAuthClientRegistration, ClientMetadataError> {
        panic!("client authentication must never fetch URLs")
    }
}

fn trace(ch: char) -> TraceId {
    TraceId::parse(&ch.to_string().repeat(32)).unwrap()
}

struct LifecycleFixture {
    base: TestBase,
    clock: Arc<ManualClock>,
    tokens: UserTokens,
    authentication: PrincipalAuthentication,
    directory: UserDirectory,
    organization: OrganizationModule,
    workspaces: WorkspaceModule,
    workflow: UpstreamLifecycleWorkflow,
    client: AuthenticatedClient,
    owner: AuthenticatedUser,
    member: AuthenticatedUser,
    workspace: WorkspaceId,
    sign_ins: std::sync::atomic::AtomicUsize,
}

impl LifecycleFixture {
    async fn new() -> Self {
        let base = TestBase::new().await;
        let database = base.database.clone();
        let clock = Arc::new(ManualClock::starting_at(UnixNanos::new(NOW)));
        let issuer = SessionTokenIssuer::new(
            Some(AUTH_ISSUER),
            coral_test_support::p256_pkcs8(),
            Duration::from_hours(1),
        )
        .unwrap();
        let organization = base.organization();
        let workspaces = base.workspaces.clone();
        let authentication = PrincipalAuthentication::new(
            &issuer,
            organization.clone(),
            workspaces.clone(),
            clock.clone(),
        );
        let directory = UserDirectory::new(database.clone()).with_bootstrap_owner(
            UserIdentifier::new(UserIdentifierKind::Subject, "owner-sub"),
        );
        let provision = async |sub: &str, email: &str, at: i64| {
            let login =
                VerifiedLogin::oidc(ISSUER, sub, Some(sub), UnixNanos::new(at)).with_profile(
                    VerifiedUserProfile::new(Some(sub), Some(email), Some(true), None),
                );
            match directory.provision_login(login).await.unwrap() {
                LoginProvisioning::Provisioned(user_id) => {
                    organization.resolve_user_authority(&user_id).await.unwrap()
                }
                other => panic!("expected provisioned User, got {other:?}"),
            }
        };
        let owner = provision("owner-sub", "owner@example.test", 1).await;
        let member = provision("member-sub", "member@example.test", 2).await;
        let workspace = base
            .create_workspace(&owner, "Engineering")
            .await
            .id()
            .clone();
        workspaces
            .set_membership(&change(&owner), &workspace, &member, WorkspaceRole::Member)
            .await
            .unwrap();
        let client = OAuthClients::new(database.clone(), Arc::new(NoFetch))
            .authenticate(CLIENT, &PresentedCredential::None)
            .await
            .unwrap();
        Self {
            tokens: UserTokens::new(database.clone(), issuer),
            workflow: UpstreamLifecycleWorkflow::new(database, workspaces.clone()),
            authentication,
            directory,
            organization,
            workspaces,
            client,
            owner,
            member,
            workspace,
            clock,
            base,
            sign_ins: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    async fn issue_tokens(&self, user: &UserId, target: AccessTarget) -> (String, String) {
        let index = self
            .sign_ins
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let resource = match &target {
            AccessTarget::PrivateMcp(ws) | AccessTarget::WorkspaceResource(ws) => {
                format!("https://mcp.example.test/workspaces/{ws}/mcp")
            }
            _ => REEF_RESOURCE.to_owned(),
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
        let code = format!("lifecycle-code-{index}");
        AuthorizationCodes::new(self.base.database.clone())
            .issue(&code, &format!("sign-in-{index}"), &grant, self.clock.now())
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
                self.clock.now(),
            )
            .await
            .unwrap();
        (
            issued.access_token.access_token,
            issued.refresh_token.unwrap().expose().to_owned(),
        )
    }

    async fn member_membership(
        &self,
        actor: &AuthenticatedUser,
        user_id: &UserId,
    ) -> coral_workspace::OrganizationMembership {
        self.directory
            .list_organization_memberships(actor, &coral_test_support::page_request(None, 100))
            .await
            .unwrap()
            .items
            .into_iter()
            .find(|m| m.membership.user_id() == user_id)
            .unwrap()
            .membership
    }

    async fn create_builtin_member(&self, email: &str, password: &str) -> AuthenticatedUser {
        use coral_auth::sign_in_credentials::{self, NewPassword};
        let hash = NewPassword::parse(password).unwrap().hash().await.unwrap();
        let at = UnixNanos::new(20);
        let mut tx = self.base.database.begin().await.unwrap();
        OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
            .await
            .unwrap();
        let user_id = UserDirectory::create_preprovisioned_user_in_transaction(
            &mut tx,
            Some("Built-in Member"),
            at,
        )
        .await
        .unwrap();
        let user =
            AuthenticatedUser::organization_member(user_id.clone(), OrganizationRole::Member);
        OrganizationModule::provision_login_in_transaction(
            &mut tx,
            &coral_workspace::ChangeContext::new(user.clone(), at, trace('e')),
        )
        .await
        .unwrap();
        OrganizationModule::refresh_profile_in_transaction(
            &mut tx,
            &user_id,
            VerifiedUserProfile::new(Some("Built-in Member"), Some(email), None, None),
            at,
        )
        .await
        .unwrap();
        sign_in_credentials::set_in_transaction(&mut tx, &user_id, &hash, at)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        self.workspaces
            .set_membership(
                &change(&self.owner),
                &self.workspace,
                &user,
                WorkspaceRole::Member,
            )
            .await
            .unwrap();
        user
    }

    async fn save_private_tool(
        &self,
        author: &AuthenticatedPrincipal,
        name: &str,
    ) -> (
        PrivateToolModule,
        PrivateToolPath,
        coral_tools::PrivateToolId,
    ) {
        let private_tools = self.base.private_tools();
        let path = PrivateToolPath::parse(name).unwrap();
        let saved = private_tools
            .save(
                &PrivateToolChangeContext::new(author.clone(), UnixNanos::new(50), trace('2')),
                &self.workspace,
                PrivateToolSave::new(
                    path.clone(),
                    AuthoredToolDescription::parse("Preserved across upstream lifecycle").unwrap(),
                    AuthoredToolSource::parse("export default () => 'still here';").unwrap(),
                ),
            )
            .await
            .unwrap();
        (private_tools, path, saved.id().clone())
    }
}

// Catches: upstream suspension leaving access tokens valid, leaving Reef Web
// Sessions or Refresh Grants usable after reactivation, or deleting retained
// work (Workspace Memberships, Provider Accounts, Private Tools, history).
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end suspension and reactivation journey across auth, sessions, accounts, and tools"
)]
async fn suspending_a_joined_user_revokes_sessions_and_grants_rejects_tokens_and_preserves_work() {
    let f = LifecycleFixture::new().await;

    // Provision a personal Provider Account and a Private Tool for `member`.
    let account_scope = ConnectedScope::new(
        f.base.database.clone(),
        f.workspaces.clone(),
        &f.owner,
        &f.member,
        &f.workspace,
    )
    .await;
    let author = AuthenticatedPrincipal::user(f.member.clone());
    let (private_tools, tool_path, saved_tool_id) = f.save_private_tool(&author, "kept").await;

    // Issue Reef + Workspace MCP tokens, Refresh Grants, and a Reef Web Session.
    let (reef_jwt, reef_rt) = f.issue_tokens(f.member.user_id(), AccessTarget::Reef).await;
    let (_, session_rt) = f.issue_tokens(f.member.user_id(), AccessTarget::Reef).await;
    let web_session = f
        .tokens
        .start_web_session(
            &session_rt,
            &f.client,
            Duration::from_hours(1),
            f.clock.now(),
        )
        .await
        .unwrap()
        .handle;
    let ws_resource = format!("https://mcp.example.test/workspaces/{}/mcp", f.workspace);
    let (ws_jwt, ws_rt) = f
        .issue_tokens(
            f.member.user_id(),
            AccessTarget::WorkspaceResource(f.workspace.clone()),
        )
        .await;

    // Sanity check: tokens and Web Session authenticate before suspension.
    f.authentication
        .authenticate_user(Some(&reef_jwt), PrivateAudience::Reef.as_str())
        .await
        .unwrap();
    f.authentication
        .authenticate(
            WorkspaceFixedBy::Url(&f.workspace),
            Some(&ws_jwt),
            &ws_resource,
        )
        .await
        .unwrap();

    let events_before = f
        .organization
        .list_lifecycle_events(&f.owner)
        .await
        .unwrap()
        .len();
    let member_version_before = f
        .member_membership(&f.owner, f.member.user_id())
        .await
        .version();

    // Unknown subject is a clean no-op; wrong OIDC issuer is refused without mutating.
    assert_eq!(
        f.workflow
            .sync_member(
                SyncMember {
                    target: LifecycleTarget {
                        identity: Some(UpstreamIdentity::Oidc {
                            issuer: ISSUER,
                            subject: "never-seen",
                        }),
                        email: None,
                    },
                    upstream_disabled: true,
                    removed: false,
                },
                UnixNanos::new(NOW + 10),
                trace('3'),
            )
            .await
            .unwrap(),
        MemberSyncOutcome::NotFound
    );
    assert!(matches!(
        f.workflow
            .sync_member(
                SyncMember {
                    target: LifecycleTarget {
                        identity: Some(UpstreamIdentity::Oidc {
                            issuer: "https://wrong-idp.example.test",
                            subject: "member-sub",
                        }),
                        email: None,
                    },
                    upstream_disabled: true,
                    removed: false,
                },
                UnixNanos::new(NOW + 11),
                trace('3'),
            )
            .await,
        Err(LifecycleError::IssuerMismatch)
    ));
    let member_version_after_denial = f
        .member_membership(&f.owner, f.member.user_id())
        .await
        .version();
    assert_eq!(member_version_after_denial, member_version_before);
    f.authentication
        .authenticate_user(Some(&reef_jwt), PrivateAudience::Reef.as_str())
        .await
        .unwrap();

    // Suspend `member` upstream (even with `removed: true`, ADR 0015 suspends joined Users).
    let outcome = f
        .workflow
        .sync_member(
            SyncMember {
                target: LifecycleTarget {
                    identity: Some(UpstreamIdentity::Oidc {
                        issuer: ISSUER,
                        subject: "member-sub",
                    }),
                    email: Some("member@example.test"),
                },
                upstream_disabled: true,
                removed: true,
            },
            UnixNanos::new(NOW + 12),
            trace('4'),
        )
        .await
        .unwrap();
    assert_eq!(
        outcome,
        MemberSyncOutcome::Updated {
            user_id: f.member.user_id().clone(),
            enabled: false,
        }
    );

    // Access tokens, Web Session, and Refresh Grants are immediately rejected.
    assert_eq!(
        f.authentication
            .authenticate_user(Some(&reef_jwt), PrivateAudience::Reef.as_str())
            .await
            .unwrap_err(),
        AuthenticationError::Unauthenticated
    );
    assert_eq!(
        f.authentication
            .authenticate(
                WorkspaceFixedBy::Url(&f.workspace),
                Some(&ws_jwt),
                &ws_resource
            )
            .await
            .unwrap_err(),
        AuthenticationError::Unauthenticated
    );
    assert_eq!(
        f.tokens
            .web_session_token(web_session.expose(), &f.client, f.clock.now())
            .await
            .err(),
        Some(TokenRefusal::InvalidGrant)
    );
    for rt in [&reef_rt, &ws_rt] {
        assert_eq!(
            f.tokens
                .refresh(
                    rt,
                    RefreshRequest {
                        client: &f.client,
                        resource: None,
                        audience: None,
                    },
                    f.clock.now(),
                )
                .await
                .err(),
            Some(TokenRefusal::InvalidGrant)
        );
    }

    // Reactivating upstream clears `upstream_disabled`: access returns, work was preserved, old grants stay dead.
    let reactivated = f
        .workflow
        .sync_member(
            SyncMember {
                target: LifecycleTarget {
                    identity: Some(UpstreamIdentity::Oidc {
                        issuer: ISSUER,
                        subject: "member-sub",
                    }),
                    email: None,
                },
                upstream_disabled: false,
                removed: false,
            },
            UnixNanos::new(NOW + 13),
            trace('5'),
        )
        .await
        .unwrap();
    assert_eq!(
        reactivated,
        MemberSyncOutcome::Updated {
            user_id: f.member.user_id().clone(),
            enabled: true,
        }
    );
    f.authentication
        .authenticate_user(Some(&reef_jwt), PrivateAudience::Reef.as_str())
        .await
        .unwrap();
    assert_eq!(
        f.tokens
            .web_session_token(web_session.expose(), &f.client, f.clock.now())
            .await
            .err(),
        Some(TokenRefusal::InvalidGrant),
        "reactivation must never revive an ended Web Session"
    );
    assert_eq!(
        f.tokens
            .refresh(
                &reef_rt,
                RefreshRequest {
                    client: &f.client,
                    resource: None,
                    audience: None,
                },
                f.clock.now(),
            )
            .await
            .err(),
        Some(TokenRefusal::InvalidGrant),
        "reactivation must never revive a revoked Refresh Grant"
    );
    account_scope.assert_unchanged(&f.member).await;
    assert_eq!(
        private_tools
            .get(&author, &f.workspace, &tool_path)
            .await
            .unwrap()
            .id(),
        &saved_tool_id
    );
    assert!(
        f.workspaces
            .list_memberships(&f.owner, &f.workspace)
            .await
            .unwrap()
            .iter()
            .any(|m| m.user_id() == f.member.user_id())
    );
    let events_after = f
        .organization
        .list_lifecycle_events(&f.owner)
        .await
        .unwrap();
    assert_eq!(
        events_after.len() - events_before,
        2,
        "upstream suspend and upstream reactivate each record one StateUpdated event"
    );
}

// Catches: last-Owner upstream suspension failing, email-only `sync_member`
// matching an already-joined User, unjoined invitation removal failing or
// orphaning a sole-Owner Workspace, pre-provisioned Owner failing to join on
// verified OIDC sign-in (or missing `idp_iss`/`idp_sub` on minted JWTs), and
// `designate_owner` matching an unverified IdP email.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end owner recovery, verified email join, and unjoined invitation sync journey"
)]
async fn owner_recovery_and_unjoined_invitation_sync_cover_email_and_identity_flows() {
    let f = LifecycleFixture::new().await;

    // 1. Suspend the last (and only) Organization Owner upstream -> succeeds.
    let suspended_owner = f
        .workflow
        .sync_member(
            SyncMember {
                target: LifecycleTarget {
                    identity: Some(UpstreamIdentity::Oidc {
                        issuer: ISSUER,
                        subject: "owner-sub",
                    }),
                    email: None,
                },
                upstream_disabled: true,
                removed: false,
            },
            UnixNanos::new(NOW + 20),
            trace('6'),
        )
        .await
        .unwrap();
    assert_eq!(
        suspended_owner,
        MemberSyncOutcome::Updated {
            user_id: f.owner.user_id().clone(),
            enabled: false,
        }
    );

    // 2. Email-only `sync_member` never targets a User who already holds an IdP identifier.
    assert_eq!(
        f.workflow
            .sync_member(
                SyncMember {
                    target: LifecycleTarget {
                        identity: None,
                        email: Some("member@example.test"),
                    },
                    upstream_disabled: true,
                    removed: false,
                },
                UnixNanos::new(NOW + 21),
                trace('6'),
            )
            .await
            .unwrap(),
        MemberSyncOutcome::NotFound
    );

    // 3. Someone signs in with an UNVERIFIED claim for `ceo@example.test`;
    // `designate_owner` by email must NOT promote that unverified User.
    let unverified_impostor = match f
        .directory
        .provision_login(
            VerifiedLogin::oidc(ISSUER, "impostor-sub", Some("Impostor"), UnixNanos::new(3))
                .with_profile(VerifiedUserProfile::new(
                    Some("Impostor"),
                    Some("ceo@example.test"),
                    Some(false),
                    None,
                )),
        )
        .await
        .unwrap()
    {
        LoginProvisioning::Provisioned(id) => id,
        other => panic!("expected provisioned impostor, got {other:?}"),
    };

    // Designate `ceo@example.test` by email -> creates a pre-provisioned Owner (not the impostor).
    let designated: DesignatedOwner = f
        .workflow
        .designate_owner(
            DesignateOwner {
                target: LifecycleTarget {
                    identity: None,
                    email: Some(" CEO@Example.test "),
                },
                name: Some("Real CEO"),
            },
            UnixNanos::new(NOW + 22),
            trace('7'),
        )
        .await
        .unwrap();
    assert_ne!(designated.user_id, unverified_impostor);
    assert_eq!(designated.change, OwnerDesignationChange::Created);
    assert!(designated.enabled);

    // Repeating `designate_owner` by email is idempotent.
    let repeat = f
        .workflow
        .designate_owner(
            DesignateOwner {
                target: LifecycleTarget {
                    identity: None,
                    email: Some("ceo@example.test"),
                },
                name: Some("Real CEO"),
            },
            UnixNanos::new(NOW + 23),
            trace('7'),
        )
        .await
        .unwrap();
    assert_eq!(repeat.user_id, designated.user_id);
    assert_eq!(repeat.change, OwnerDesignationChange::Unchanged);

    // When the real CEO signs in via OIDC with a VERIFIED email, they join the
    // pre-provisioned Owner record and receive Coral tokens carrying `idp_iss`/`idp_sub`.
    let joined_ceo = f
        .directory
        .provision_login(
            VerifiedLogin::oidc(ISSUER, "real-ceo-sub", Some("Real CEO"), UnixNanos::new(4))
                .with_profile(VerifiedUserProfile::new(
                    Some("Real CEO"),
                    Some("ceo@example.test"),
                    Some(true),
                    None,
                )),
        )
        .await
        .unwrap();
    assert_eq!(
        joined_ceo,
        LoginProvisioning::Provisioned(designated.user_id.clone())
    );
    let ceo_actor = f
        .organization
        .resolve_user_authority(&designated.user_id)
        .await
        .unwrap();
    assert_eq!(ceo_actor.organization_role(), Some(OrganizationRole::Owner));
    let (ceo_jwt, _) = f
        .issue_tokens(&designated.user_id, AccessTarget::Reef)
        .await;
    f.authentication
        .authenticate_user(Some(&ceo_jwt), PrivateAudience::Reef.as_str())
        .await
        .unwrap();

    // Repeating `designate_owner` by email AFTER OIDC join (even with `iat < occurred_at`)
    // remains idempotent and never creates a duplicate Owner.
    let post_join_repeat = f
        .workflow
        .designate_owner(
            DesignateOwner {
                target: LifecycleTarget {
                    identity: None,
                    email: Some("ceo@example.test"),
                },
                name: Some("Real CEO"),
            },
            UnixNanos::new(NOW + 23),
            trace('7'),
        )
        .await
        .unwrap();
    assert_eq!(post_join_repeat.user_id, designated.user_id);
    assert_eq!(post_join_repeat.change, OwnerDesignationChange::Unchanged);

    // 4. Create two unjoined email-provisioned Users: one ordinary Workspace Member,
    // and one sole designated Workspace Owner.
    let invited = f
        .workflow
        .designate_owner(
            DesignateOwner {
                target: LifecycleTarget {
                    identity: None,
                    email: Some("invited-temp@example.test"),
                },
                name: Some("Invited Temp"),
            },
            UnixNanos::new(NOW + 24),
            trace('8'),
        )
        .await
        .unwrap();
    let invited_actor = f
        .organization
        .resolve_user_authority(&invited.user_id)
        .await
        .unwrap();
    // Recover `f.workspace` through Organization Owner governance (`assign_owner`),
    // then add `invited` as a Workspace Member.
    f.workspaces
        .assign_owner(
            &change(&ceo_actor),
            &coral_workspace::RequestId::generate(),
            &f.workspace,
            ceo_actor.user_id(),
        )
        .await
        .unwrap();
    f.workspaces
        .set_membership(
            &change(&ceo_actor),
            &f.workspace,
            &invited_actor,
            WorkspaceRole::Member,
        )
        .await
        .unwrap();

    let sole_invited = f
        .workflow
        .designate_owner(
            DesignateOwner {
                target: LifecycleTarget {
                    identity: None,
                    email: Some("sole-invited@example.test"),
                },
                name: None,
            },
            UnixNanos::new(NOW + 25),
            trace('8'),
        )
        .await
        .unwrap();
    let sole_actor = f
        .organization
        .resolve_user_authority(&sole_invited.user_id)
        .await
        .unwrap();
    f.workspaces
        .create(
            &change(&sole_actor),
            WorkspaceDisplayName::parse("Sole Invited Workspace").unwrap(),
        )
        .await
        .unwrap();

    // Upstream removal (`removed: true`) removes the ordinary unjoined invitation
    // (even when the upstream directory also sends its unknown `idp_sub`).
    let removed_invite = f
        .workflow
        .sync_member(
            SyncMember {
                target: LifecycleTarget {
                    identity: Some(UpstreamIdentity::Oidc {
                        issuer: ISSUER,
                        subject: "idp-unjoined-sub",
                    }),
                    email: Some("invited-temp@example.test"),
                },
                upstream_disabled: true,
                removed: true,
            },
            UnixNanos::new(NOW + 26),
            trace('9'),
        )
        .await
        .unwrap();
    assert_eq!(
        removed_invite,
        MemberSyncOutcome::InvitationRemoved {
            user_id: invited.user_id.clone()
        }
    );
    assert!(matches!(
        f.organization
            .resolve_user_authority(&invited.user_id)
            .await,
        Err(coral_workspace::Error::PermissionDenied(
            coral_workspace::Denial::NoOrganizationMembership
        ))
    ));

    // Upstream removal of the sole Workspace Owner unjoined User falls back to
    // `upstream_disabled = true` instead of orphaning their Workspace.
    let sole_outcome = f
        .workflow
        .sync_member(
            SyncMember {
                target: LifecycleTarget {
                    identity: None,
                    email: Some("sole-invited@example.test"),
                },
                upstream_disabled: true,
                removed: true,
            },
            UnixNanos::new(NOW + 27),
            trace('9'),
        )
        .await
        .unwrap();
    assert_eq!(
        sole_outcome,
        MemberSyncOutcome::Updated {
            user_id: sole_invited.user_id.clone(),
            enabled: false,
        }
    );

    // 5. `designate_owner` by verified email promotes an existing joined Member (`member`).
    let promoted_member = f
        .workflow
        .designate_owner(
            DesignateOwner {
                target: LifecycleTarget {
                    identity: None,
                    email: Some("member@example.test"),
                },
                name: None,
            },
            UnixNanos::new(NOW + 28),
            trace('a'),
        )
        .await
        .unwrap();
    assert_eq!(&promoted_member.user_id, f.member.user_id());
    assert_eq!(promoted_member.change, OwnerDesignationChange::Updated);
    assert!(promoted_member.enabled);

    // 6. SAML (`NameID`) Members (whose assertions carry `email_verified = None`)
    // work across `sync_member` by `NameID` AND `designate_owner` by email / `NameID`.
    let saml_member_id = match f
        .directory
        .provision_login(
            VerifiedLogin::name_id("saml-member-id", Some("SAML Member"), UnixNanos::new(5))
                .with_profile(VerifiedUserProfile::new(
                    Some("SAML Member"),
                    Some("saml-member@example.test"),
                    None,
                    None,
                )),
        )
        .await
        .unwrap()
    {
        LoginProvisioning::Provisioned(id) => id,
        other => panic!("expected provisioned SAML Member, got {other:?}"),
    };
    let saml_suspended = f
        .workflow
        .sync_member(
            SyncMember {
                target: LifecycleTarget {
                    identity: Some(UpstreamIdentity::NameId("saml-member-id")),
                    email: None,
                },
                upstream_disabled: true,
                removed: false,
            },
            UnixNanos::new(NOW + 29),
            trace('b'),
        )
        .await
        .unwrap();
    assert_eq!(
        saml_suspended,
        MemberSyncOutcome::Updated {
            user_id: saml_member_id.clone(),
            enabled: false,
        }
    );
    let saml_promoted_by_email = f
        .workflow
        .designate_owner(
            DesignateOwner {
                target: LifecycleTarget {
                    identity: None,
                    email: Some("saml-member@example.test"),
                },
                name: None,
            },
            UnixNanos::new(NOW + 30),
            trace('b'),
        )
        .await
        .unwrap();
    assert_eq!(saml_promoted_by_email.user_id, saml_member_id);
    assert_eq!(
        saml_promoted_by_email.change,
        OwnerDesignationChange::Updated
    );
    assert!(saml_promoted_by_email.enabled);

    let saml_created_by_name_id = f
        .workflow
        .designate_owner(
            DesignateOwner {
                target: LifecycleTarget {
                    identity: Some(UpstreamIdentity::NameId("saml-owner-id")),
                    email: Some("saml-owner@example.test"),
                },
                name: Some("SAML Owner"),
            },
            UnixNanos::new(NOW + 31),
            trace('c'),
        )
        .await
        .unwrap();
    assert_eq!(
        saml_created_by_name_id.change,
        OwnerDesignationChange::Created
    );
    assert!(saml_created_by_name_id.enabled);

    // 7. Designating a Reef-removed (`removed = 1`) joined User by `email`
    // recovers their permanent User ID instead of creating an unjoinable
    // duplicate (and never triggers `AmbiguousEmail` on repeat or sign-in).
    let departing_id = match f
        .directory
        .provision_login(
            VerifiedLogin::oidc(
                ISSUER,
                "departing-sub",
                Some("Departing"),
                UnixNanos::new(6),
            )
            .with_profile(VerifiedUserProfile::new(
                Some("Departing"),
                Some("departing@example.test"),
                Some(true),
                None,
            )),
        )
        .await
        .unwrap()
    {
        LoginProvisioning::Provisioned(id) => id,
        other => panic!("expected provisioned departing Member, got {other:?}"),
    };
    let departing_row = f.member_membership(&ceo_actor, &departing_id).await;
    f.base
        .lifecycle()
        .remove_organization_member(
            &change(&ceo_actor),
            &departing_id,
            &IfMatch::version(departing_row.version()),
            None,
        )
        .await
        .unwrap();
    assert!(matches!(
        f.workflow
            .designate_owner(
                DesignateOwner {
                    target: LifecycleTarget {
                        identity: None,
                        email: Some("departing@example.test"),
                    },
                    name: Some(&"é".repeat(257)),
                },
                UnixNanos::new(NOW + 32),
                trace('d'),
            )
            .await,
        Err(LifecycleError::InvalidInput(_))
    ));
    let non_ascii_200 = "é".repeat(200);
    let recovered_departing = f
        .workflow
        .designate_owner(
            DesignateOwner {
                target: LifecycleTarget {
                    identity: None,
                    email: Some("departing@example.test"),
                },
                name: Some(&non_ascii_200),
            },
            UnixNanos::new(NOW + 32),
            trace('d'),
        )
        .await
        .unwrap();
    assert_eq!(recovered_departing.user_id, departing_id);
    assert_eq!(recovered_departing.change, OwnerDesignationChange::Created);
    assert!(recovered_departing.enabled);

    let repeat_departing = f
        .workflow
        .designate_owner(
            DesignateOwner {
                target: LifecycleTarget {
                    identity: None,
                    email: Some("departing@example.test"),
                },
                name: None,
            },
            UnixNanos::new(NOW + 33),
            trace('d'),
        )
        .await
        .unwrap();
    assert_eq!(repeat_departing.user_id, departing_id);
    assert_eq!(repeat_departing.change, OwnerDesignationChange::Unchanged);

    let rejoined_login = f
        .directory
        .provision_login(
            VerifiedLogin::oidc(
                ISSUER,
                "departing-sub",
                Some("Departing"),
                UnixNanos::new(7),
            )
            .with_profile(VerifiedUserProfile::new(
                Some("Departing"),
                Some("departing@example.test"),
                Some(true),
                None,
            )),
        )
        .await
        .unwrap();
    assert_eq!(
        rejoined_login,
        LoginProvisioning::Provisioned(departing_id.clone())
    );
    let rejoined_actor = f
        .organization
        .resolve_user_authority(&departing_id)
        .await
        .unwrap();
    assert_eq!(
        rejoined_actor.organization_role(),
        Some(OrganizationRole::Owner)
    );
}

// Catches: `sync_member(removed: true)` either hard-deleting a Built-in
// Sign-in User (`sign_in_credentials`) as `UnjoinedInvitation` or skipping
// them as `NotFound` instead of setting `upstream_disabled = true` and
// retiring Refresh Grants while preserving their work and Sign-in Credential.
#[tokio::test]
async fn built_in_sign_in_credential_member_is_suspended_not_removed_on_upstream_removal() {
    use coral_auth::sign_in_credentials::{self, PasswordCheck};

    let f = LifecycleFixture::new().await;
    let database = f.base.database.clone();
    let password = "correct horse battery";
    let builtin = f
        .create_builtin_member("builtin@example.test", password)
        .await;
    let builtin_id = builtin.user_id().clone();

    let author = AuthenticatedPrincipal::user(builtin);
    let (private_tools, tool_path, saved_tool_id) =
        f.save_private_tool(&author, "builtin_kept").await;

    let (reef_jwt, reef_rt) = f.issue_tokens(&builtin_id, AccessTarget::Reef).await;
    f.authentication
        .authenticate_user(Some(&reef_jwt), PrivateAudience::Reef.as_str())
        .await
        .unwrap();

    // Upstream removal (`removed: true`) must suspend (`upstream_disabled = true`),
    // never hard-delete as `UnjoinedInvitation`.
    let outcome = f
        .workflow
        .sync_member(
            SyncMember {
                target: LifecycleTarget {
                    identity: Some(UpstreamIdentity::NameId("unjoined-saml-id")),
                    email: Some("BUILTIN@example.test"),
                },
                upstream_disabled: true,
                removed: true,
            },
            UnixNanos::new(NOW + 40),
            trace('f'),
        )
        .await
        .unwrap();
    assert_eq!(
        outcome,
        MemberSyncOutcome::Updated {
            user_id: builtin_id.clone(),
            enabled: false,
        }
    );
    assert_eq!(
        f.authentication
            .authenticate_user(Some(&reef_jwt), PrivateAudience::Reef.as_str())
            .await
            .unwrap_err(),
        AuthenticationError::Unauthenticated
    );
    assert_eq!(
        f.tokens
            .refresh(
                &reef_rt,
                RefreshRequest {
                    client: &f.client,
                    resource: None,
                    audience: None,
                },
                f.clock.now(),
            )
            .await
            .err(),
        Some(TokenRefusal::InvalidGrant)
    );
    assert_eq!(
        sign_in_credentials::check(&database, &builtin_id, password)
            .await
            .unwrap(),
        PasswordCheck::Matches,
        "upstream suspension must preserve the User's Sign-in Credential"
    );

    // Designating the Built-in Member as Owner by email lifts `upstream_disabled`
    // on the same User ID and reveals all preserved work intact.
    let recovered = f
        .workflow
        .designate_owner(
            DesignateOwner {
                target: LifecycleTarget {
                    identity: None,
                    email: Some("builtin@example.test"),
                },
                name: None,
            },
            UnixNanos::new(NOW + 41),
            trace('f'),
        )
        .await
        .unwrap();
    assert_eq!(recovered.user_id, builtin_id);
    assert_eq!(recovered.change, OwnerDesignationChange::Updated);
    assert!(recovered.enabled);
    assert_eq!(
        private_tools
            .get(&author, &f.workspace, &tool_path)
            .await
            .unwrap()
            .id(),
        &saved_tool_id
    );
}

// Catches: `sync_member` with `removed: true` removing an unjoined
// email-provisioned User who is the last enabled (or sole current) Organization
// Owner instead of falling back to suspension.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end journey covers recovery Owner removal, repeat suspend-remove, and sole current Owner removal"
)]
async fn upstream_removal_of_unjoined_last_organization_owner_falls_back_to_suspension() {
    let f = LifecycleFixture::new().await;

    // 1. Suspend the initial Owner, then recover by designating a new unjoined
    // email-provisioned Owner (`recovery@example.test`), who is now the sole
    // enabled Organization Owner.
    f.workflow
        .sync_member(
            SyncMember {
                target: LifecycleTarget {
                    identity: Some(UpstreamIdentity::Oidc {
                        issuer: ISSUER,
                        subject: "owner-sub",
                    }),
                    email: None,
                },
                upstream_disabled: true,
                removed: false,
            },
            UnixNanos::new(NOW + 10),
            trace('9'),
        )
        .await
        .unwrap();
    let recovery = f
        .workflow
        .designate_owner(
            DesignateOwner {
                target: LifecycleTarget {
                    identity: None,
                    email: Some("recovery@example.test"),
                },
                name: Some("Recovery Owner"),
            },
            UnixNanos::new(NOW + 11),
            trace('9'),
        )
        .await
        .unwrap();
    assert!(recovery.enabled);

    // Upstream removal of that unjoined sole enabled Owner must fall back to
    // suspension rather than removing the Organization Membership.
    let first_sync = f
        .workflow
        .sync_member(
            SyncMember {
                target: LifecycleTarget {
                    identity: None,
                    email: Some("recovery@example.test"),
                },
                upstream_disabled: true,
                removed: true,
            },
            UnixNanos::new(NOW + 12),
            trace('9'),
        )
        .await
        .unwrap();
    assert_eq!(
        first_sync,
        MemberSyncOutcome::Updated {
            user_id: recovery.user_id.clone(),
            enabled: false,
        }
    );
    assert!(f.organization.has_owner().await.unwrap());

    // Repeating upstream removal while already suspended must remain a no-op
    // suspension, never removing the Owner.
    let repeat_sync = f
        .workflow
        .sync_member(
            SyncMember {
                target: LifecycleTarget {
                    identity: None,
                    email: Some("recovery@example.test"),
                },
                upstream_disabled: true,
                removed: true,
            },
            UnixNanos::new(NOW + 13),
            trace('9'),
        )
        .await
        .unwrap();
    assert_eq!(
        repeat_sync,
        MemberSyncOutcome::Unchanged {
            user_id: recovery.user_id.clone(),
            enabled: false,
        }
    );

    // 2. Reactivate `owner`, remove `recovery` cleanly via upstream removal now
    // that another enabled Owner exists, then demote `owner` after promoting a
    // freshly invited unjoined Owner so the unjoined User is the ONLY current
    // Owner (`has_owner` depends solely on them).
    f.workflow
        .sync_member(
            SyncMember {
                target: LifecycleTarget {
                    identity: Some(UpstreamIdentity::Oidc {
                        issuer: ISSUER,
                        subject: "owner-sub",
                    }),
                    email: None,
                },
                upstream_disabled: false,
                removed: false,
            },
            UnixNanos::new(NOW + 14),
            trace('9'),
        )
        .await
        .unwrap();
    let removed_now = f
        .workflow
        .sync_member(
            SyncMember {
                target: LifecycleTarget {
                    identity: None,
                    email: Some("recovery@example.test"),
                },
                upstream_disabled: true,
                removed: true,
            },
            UnixNanos::new(NOW + 15),
            trace('9'),
        )
        .await
        .unwrap();
    assert_eq!(
        removed_now,
        MemberSyncOutcome::InvitationRemoved {
            user_id: recovery.user_id,
        }
    );

    let invited = f
        .directory
        .create_from_email(
            &change(&f.owner),
            &coral_workspace::RequestId::generate(),
            "sole-unjoined-owner@example.test",
            coral_workspace::EmailAdmission::On,
        )
        .await
        .unwrap()
        .membership;
    f.organization
        .set_role(
            &change(&f.owner),
            invited.user_id(),
            &IfMatch::version(invited.version()),
            OrganizationRole::Owner,
        )
        .await
        .unwrap();
    let owner_mem = f.member_membership(&f.owner, f.owner.user_id()).await;
    f.organization
        .set_role(
            &change(&f.owner),
            f.owner.user_id(),
            &IfMatch::version(owner_mem.version()),
            OrganizationRole::Member,
        )
        .await
        .unwrap();

    // Upstream removal of the sole current Owner must suspend them and preserve
    // `has_owner == true` so first-owner claiming cannot reopen.
    let sole_outcome = f
        .workflow
        .sync_member(
            SyncMember {
                target: LifecycleTarget {
                    identity: None,
                    email: Some("sole-unjoined-owner@example.test"),
                },
                upstream_disabled: true,
                removed: true,
            },
            UnixNanos::new(NOW + 16),
            trace('9'),
        )
        .await
        .unwrap();
    assert_eq!(
        sole_outcome,
        MemberSyncOutcome::Updated {
            user_id: invited.user_id().clone(),
            enabled: false,
        }
    );
    assert!(
        f.organization.has_owner().await.unwrap(),
        "Organization must never lose its last current Owner to upstream invitation removal"
    );
}
