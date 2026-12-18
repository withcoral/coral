use std::sync::Arc;
use std::time::Duration;

use super::accounts::ConnectedScope;
use super::*;
use crate::{
    DirectoryIdentifierKind, DirectoryLinkMapping, DirectoryProvisioningError,
    DirectoryProvisioningWorkflow, DirectoryRequestContext, DirectoryUserFilter,
    DirectoryUserInput, DirectoryUserPatch, DirectoryUserUpdate, MAX_DIRECTORY_LIST_COUNT,
    OptionalFieldPatch, SignInIdentifierKind,
};
use coral_auth::authorization_codes::{AuthorizationCodes, AuthorizationGrant, CodeRedemption};
use coral_auth::credential_links::{self, CredentialLinkEligibility, CredentialLinkError};
use coral_auth::oauth_clients::{
    AuthenticatedClient, ClientMetadataError, ClientMetadataResolver, OAuthClientRegistration,
    OAuthClients, PresentedCredential,
};
use coral_auth::sign_in_credentials::{self, PasswordCheck};
use coral_auth::user_tokens::{AccessTarget, RefreshRequest, TokenRefusal, UserTokens};
use coral_auth::{
    AuthenticationError, LoginProvisioning, PrincipalAuthentication, PrivateAudience,
    SessionTokenIssuer, StoredUpstreamIdentifiers, UserDirectory, UserIdentifier,
    UserIdentifierKind, VerifiedLogin,
};
use coral_db::{Clock as _, UnixNanos};
use coral_notifications::WebPush;
use coral_test_support::ManualClock;
use coral_tools::{
    AuthoredToolDescription, AuthoredToolSource, PrivateToolChangeContext, PrivateToolPath,
    PrivateToolSave,
};
use coral_workspace::{
    AuthenticatedPrincipal, AuthenticatedUser, DirectoryProvisioning, IfMatch,
    OrganizationLifecycleAction, OrganizationModule, OrganizationRole, TraceId, UserId,
    VerifiedUserProfile, WorkspaceId, WorkspaceModule, WorkspaceRole,
};
use sea_query::{Alias, Expr, ExprTrait as _, Query};

const NOW: i64 = 1_800_000_000_000_000_000;
const ISSUER: &str = "https://idp.example.test";
const AUTH_ISSUER: &str = "https://auth.example.test";
const CLIENT: &str = "https://client.example.test/oauth/client.json";
const REEF_RESOURCE: &str = "https://reef.example.test";
const CHANNEL: &str = "directory";
const PASSWORD: &str = "correct horse battery";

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

fn req<'a>(method: Option<&'a str>, at: i64, trace_id: &'a TraceId) -> DirectoryRequestContext<'a> {
    DirectoryRequestContext {
        channel: CHANNEL,
        request_method: method,
        occurred_at: UnixNanos::new(at),
        trace_id,
    }
}

type ProfileSnapshotRow = (
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);

#[derive(Debug, PartialEq, Eq)]
struct DbSnapshot {
    users: Vec<(String, Option<String>, Option<String>)>,
    identifiers: Vec<(String, String, Option<String>, String)>,
    profiles: Vec<ProfileSnapshotRow>,
    memberships: Vec<(String, String, i64, i64, i64)>,
    events: usize,
}

async fn db_snapshot(db: &coral_db::Database) -> DbSnapshot {
    let users = db
        .fetch_all(
            Query::select()
                .columns(["user_id", "issuer", "subject"].map(Alias::new))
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
    let (events,): (i64,) = db
        .fetch_optional(
            Query::select()
                .expr(Expr::col(Alias::new("id")).count())
                .from(Alias::new("organization_lifecycle_events"))
                .to_owned(),
        )
        .await
        .unwrap()
        .unwrap();
    DbSnapshot {
        users,
        identifiers,
        profiles,
        memberships,
        events: usize::try_from(events).unwrap(),
    }
}

struct DirectoryFixture {
    base: TestBase,
    clock: Arc<ManualClock>,
    tokens: UserTokens,
    authentication: PrincipalAuthentication,
    directory: UserDirectory,
    organization: OrganizationModule,
    workspaces: WorkspaceModule,
    client: AuthenticatedClient,
    owner: AuthenticatedUser,
    workspace: WorkspaceId,
    sign_ins: std::sync::atomic::AtomicUsize,
}

impl DirectoryFixture {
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
        let organization = base
            .organization()
            .with_directory_provisioning(DirectoryProvisioning::Configured);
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
        let owner_id = match directory
            .provision_login(
                VerifiedLogin::oidc(ISSUER, "owner-sub", Some("Owner"), UnixNanos::new(1))
                    .with_profile(VerifiedUserProfile::new(
                        Some("Owner"),
                        Some("owner@example.test"),
                        Some(true),
                        None,
                    )),
            )
            .await
            .unwrap()
        {
            LoginProvisioning::Provisioned(id) => id,
            other => panic!("expected owner provisioned, got {other:?}"),
        };
        let owner = organization
            .resolve_user_authority(&owner_id)
            .await
            .unwrap();
        let workspace = base
            .create_workspace(&owner, "Engineering")
            .await
            .id()
            .clone();
        let client = OAuthClients::new(database.clone(), Arc::new(NoFetch))
            .authenticate(CLIENT, &PresentedCredential::None)
            .await
            .unwrap();
        Self {
            tokens: UserTokens::new(database, issuer),
            authentication,
            directory,
            organization,
            workspaces,
            client,
            owner,
            workspace,
            clock,
            base,
            sign_ins: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn workflow(&self, mapping: Option<DirectoryLinkMapping>) -> DirectoryProvisioningWorkflow {
        DirectoryProvisioningWorkflow::new(self.base.database.clone()).with_link_mapping(mapping)
    }

    fn web_push(&self) -> (tempfile::TempDir, WebPush) {
        let dir = tempfile::tempdir().unwrap();
        let push = WebPush::new(
            self.base.database.clone(),
            coral_credentials::CredentialVault::open(&dir.path().join("vault")).unwrap(),
            Some(coral_outbound::PushHosts::default()),
            REEF_RESOURCE,
            coral_outbound::DestinationPolicy::default(),
        )
        .unwrap();
        (dir, push)
    }

    async fn provision_oidc(&self, sub: &str, email: &str, at: i64) -> AuthenticatedUser {
        let user_id = match self
            .directory
            .provision_login(
                VerifiedLogin::oidc(ISSUER, sub, Some(sub), UnixNanos::new(at)).with_profile(
                    VerifiedUserProfile::new(Some(sub), Some(email), Some(true), None),
                ),
            )
            .await
            .unwrap()
        {
            LoginProvisioning::Provisioned(id) => id,
            other => panic!("expected provisioned user, got {other:?}"),
        };
        self.organization
            .resolve_user_authority(&user_id)
            .await
            .unwrap()
    }

    async fn provision_saml(&self, name_id: &str, email: &str, at: i64) -> AuthenticatedUser {
        let user_id = match self
            .directory
            .provision_login(
                VerifiedLogin::name_id(name_id, Some(name_id), UnixNanos::new(at)).with_profile(
                    VerifiedUserProfile::new(Some(name_id), Some(email), None, None),
                ),
            )
            .await
            .unwrap()
        {
            LoginProvisioning::Provisioned(id) => id,
            other => panic!("expected provisioned user, got {other:?}"),
        };
        self.organization
            .resolve_user_authority(&user_id)
            .await
            .unwrap()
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
        let code = format!("dir-code-{index}");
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

    async fn register_push(&self, push: &WebPush, user: &AuthenticatedUser, url: &str) {
        const P256DH: &str = "BLn9b-VR0ca83knDNZ32dCHGyjJp-1riX9ZTN40MqV8K_LpQmLqxC_DoHvqvFXO_nGdAB4W9dogZb_sM-uV4JbY";
        let session = coral_auth::user_tokens::test_web_session_digest(
            &self.base.database,
            user.user_id(),
            self.clock.now(),
        )
        .await
        .unwrap();
        crate::update_web_push(
            push,
            user,
            crate::SubscriptionChange::Register(&session),
            url,
            P256DH,
            "_ordMnz7uTCmrpBTeUV4Bw",
            self.clock.now(),
        )
        .await
        .unwrap();
    }

    async fn subscription_count(&self, user_id: &UserId) -> i64 {
        let (count,): (i64,) = self
            .base
            .database
            .fetch_optional(
                Query::select()
                    .expr(Expr::col(Alias::new("endpoint_digest")).count())
                    .from(Alias::new("notification_subscriptions"))
                    .and_where(Expr::col(Alias::new("user_id")).eq(user_id.as_str()))
                    .to_owned(),
            )
            .await
            .unwrap()
            .unwrap();
        count
    }

    async fn read_upstream_ids(&self, user_id: &UserId) -> StoredUpstreamIdentifiers {
        let mut snap = self.base.database.begin_read_snapshot().await.unwrap();
        let ids = UserDirectory::upstream_identifiers_in_transaction(&mut snap, user_id)
            .await
            .unwrap();
        snap.commit().await.unwrap();
        ids
    }
}

// Catches: fresh create writing wrong role/state/timestamps/lifecycle events,
// failing validation without zero writes, or adopting existing Users when
// `link_mapping` is `None` (Built-in Sign-in).
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "covers fresh active/suspended create, lifecycle event fields, Built-in non-adoption, and invalid input table"
)]
async fn create_user_provisions_member_validates_inputs_and_never_adopts_without_link_mapping() {
    let f = DirectoryFixture::new().await;
    let workflow = f.workflow(None);
    let t = trace('1');

    // Existing sign-in User whose Subject equals incoming user_name must NOT be
    // adopted when `link_mapping` is `None`.
    let existing = f
        .provision_oidc("builtin.no.adopt@example.test", "existing@example.test", 10)
        .await;

    let active_created = workflow
        .create_user(
            DirectoryUserInput {
                user_name: "builtin.no.adopt@example.test",
                external_id: Some("ext-ada"),
                display_name: None,
                given_name: Some("Ada"),
                family_name: Some("Lovelace"),
                email: Some("ada@example.test"),
                active: true,
            },
            req(Some("POST"), 100, &t),
        )
        .await
        .unwrap();
    assert_ne!(&active_created.user_id, existing.user_id());
    assert_eq!(active_created.user_name, "builtin.no.adopt@example.test");
    assert_eq!(active_created.external_id.as_deref(), Some("ext-ada"));
    assert_eq!(active_created.display_name.as_deref(), Some("Ada Lovelace"));
    assert_eq!(active_created.given_name.as_deref(), Some("Ada"));
    assert_eq!(active_created.family_name.as_deref(), Some("Lovelace"));
    assert_eq!(active_created.email.as_deref(), Some("ada@example.test"));
    assert!(active_created.active);
    assert_eq!(active_created.created_at, UnixNanos::new(100));
    assert_eq!(active_created.updated_at, UnixNanos::new(100));

    // Role is Member, zero Workspace Memberships, no Sign-in Credential.
    let authority = f
        .organization
        .resolve_user_authority(&active_created.user_id)
        .await
        .unwrap();
    assert_eq!(
        authority.organization_role(),
        Some(OrganizationRole::Member)
    );
    assert_eq!(f.workspaces.list(&authority).await.unwrap(), Vec::new());
    assert_eq!(
        sign_in_credentials::check(&f.base.database, &active_created.user_id, PASSWORD)
            .await
            .unwrap(),
        PasswordCheck::NoCredential
    );

    // Suspended creation (`active = false`) is readable via `get_user` and has
    // disabled authority.
    let suspended_created = workflow
        .create_user(
            DirectoryUserInput {
                user_name: "suspended@example.test",
                external_id: None,
                display_name: Some("Suspended User"),
                given_name: None,
                family_name: None,
                email: Some("suspended@example.test"),
                active: false,
            },
            req(Some("POST"), 110, &t),
        )
        .await
        .unwrap();
    assert!(!suspended_created.active);
    assert_eq!(
        workflow.get_user(&suspended_created.user_id).await.unwrap(),
        suspended_created
    );
    assert!(matches!(
        f.organization
            .resolve_user_authority(&suspended_created.user_id)
            .await,
        Err(coral_workspace::Error::PermissionDenied(
            coral_workspace::Denial::OrganizationMembershipRequired
        ))
    ));

    // Directory lifecycle event records channel, method, and sorted changed fields.
    let events = f
        .organization
        .list_lifecycle_events(&f.owner)
        .await
        .unwrap();
    let dir_event = events
        .iter()
        .find(|event| {
            event.target_user_id == active_created.user_id
                && matches!(
                    event.action,
                    OrganizationLifecycleAction::DirectoryUserChanged(_)
                )
        })
        .expect("DirectoryUserChanged event recorded on create");
    assert_eq!(dir_event.actor_user_id.as_str(), "coral:lifecycle");
    assert_eq!(dir_event.action.channel(), Some(CHANNEL));
    assert_eq!(dir_event.action.request_method(), Some("POST"));
    assert_eq!(
        dir_event.action.changed_field_paths(),
        vec![
            "active",
            "display_name",
            "email",
            "external_id",
            "family_name",
            "given_name",
            "user_name",
        ]
    );

    // Invalid inputs return `InvalidInput` with zero writes.
    let before = db_snapshot(&f.base.database).await;
    let invalid_cases = [
        (
            "empty user_name",
            DirectoryUserInput {
                user_name: "   ",
                external_id: None,
                display_name: None,
                given_name: None,
                family_name: None,
                email: Some("valid@example.test"),
                active: true,
            },
            req(Some("POST"), 120, &t),
        ),
        (
            "control-char user_name",
            DirectoryUserInput {
                user_name: "bad\nname",
                external_id: None,
                display_name: None,
                given_name: None,
                family_name: None,
                email: Some("valid@example.test"),
                active: true,
            },
            req(Some("POST"), 120, &t),
        ),
        (
            "empty external_id",
            DirectoryUserInput {
                user_name: "ok@example.test",
                external_id: Some(" "),
                display_name: None,
                given_name: None,
                family_name: None,
                email: Some("valid@example.test"),
                active: true,
            },
            req(Some("POST"), 120, &t),
        ),
        (
            "missing email",
            DirectoryUserInput {
                user_name: "noemail@example.test",
                external_id: None,
                display_name: None,
                given_name: None,
                family_name: None,
                email: None,
                active: true,
            },
            req(Some("POST"), 120, &t),
        ),
        (
            "malformed email",
            DirectoryUserInput {
                user_name: "bademail@example.test",
                external_id: None,
                display_name: None,
                given_name: None,
                family_name: None,
                email: Some("not-an-email"),
                active: true,
            },
            req(Some("POST"), 120, &t),
        ),
        (
            "control-char display_name",
            DirectoryUserInput {
                user_name: "badname@example.test",
                external_id: None,
                display_name: Some("Bad\x07Name"),
                given_name: None,
                family_name: None,
                email: Some("valid@example.test"),
                active: true,
            },
            req(Some("POST"), 120, &t),
        ),
        (
            "lowercase request method",
            DirectoryUserInput {
                user_name: "badmethod@example.test",
                external_id: None,
                display_name: None,
                given_name: None,
                family_name: None,
                email: Some("valid@example.test"),
                active: true,
            },
            req(Some("post"), 120, &t),
        ),
    ];
    for (label, input, context) in invalid_cases {
        assert!(
            matches!(
                workflow.create_user(input, context).await,
                Err(DirectoryProvisioningError::InvalidInput(_))
            ),
            "{label}: expected InvalidInput"
        );
    }
    assert_eq!(db_snapshot(&f.base.database).await, before);
}

// Catches: sign-in-first adoption failing to preserve UserId/role/Workspaces/
// Accounts, leaving Sign-in Credential or unused Credential Link alive,
// failing to retire sessions/grants/subscriptions on `active = false`,
// adopting via get/list/update, or accepting case-mismatched or ambiguous
// sign-in candidates.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "covers OIDC, legacy Subject, and SAML sign-in-first adoption and conflict matrix"
)]
async fn sign_in_first_adoption_preserves_access_enforces_unambiguous_match_and_retires_on_inactive()
 {
    let f = DirectoryFixture::new().await;
    let (_push_dir, push) = f.web_push();
    let t = trace('2');

    // Existing OIDC Owner (with Workspace Membership, Provider Account, and
    // unused Credential Link) adopted via `UserName -> Subject`.
    let owner_account = ConnectedScope::new(
        f.base.database.clone(),
        f.workspaces.clone(),
        &f.owner,
        &f.owner,
        &f.workspace,
    )
    .await;
    let owner_link = credential_links::create(
        &f.base.database,
        &f.owner,
        f.owner.user_id(),
        UnixNanos::new(50),
    )
    .await
    .unwrap()
    .value
    .expose()
    .to_owned();

    let oidc_by_name = f.workflow(Some(DirectoryLinkMapping {
        directory_kind: DirectoryIdentifierKind::UserName,
        sign_in_kind: SignInIdentifierKind::Subject,
    }));

    // Unadopted sign-in User is invisible to get/list/replace/suspend.
    assert!(matches!(
        oidc_by_name.get_user(f.owner.user_id()).await,
        Err(DirectoryProvisioningError::NotFound)
    ));
    assert_eq!(
        oidc_by_name
            .list_users(&DirectoryUserFilter::default(), 1, 50)
            .await
            .unwrap()
            .total_results,
        0
    );

    let adopted_owner = oidc_by_name
        .create_user(
            DirectoryUserInput {
                user_name: "owner-sub",
                external_id: Some("ext-owner"),
                display_name: None,
                given_name: Some("Org"),
                family_name: Some("Owner"),
                email: Some("owner@example.test"),
                active: true,
            },
            req(Some("POST"), 200, &t),
        )
        .await
        .unwrap();
    assert_eq!(&adopted_owner.user_id, f.owner.user_id());
    assert_eq!(adopted_owner.created_at, UnixNanos::new(1));
    assert_eq!(adopted_owner.updated_at, UnixNanos::new(200));
    assert_eq!(adopted_owner.display_name.as_deref(), Some("Org Owner"));
    // Owner role, Workspace Membership, and Provider Account are preserved.
    let reloaded_owner = f
        .organization
        .resolve_user_authority(f.owner.user_id())
        .await
        .unwrap();
    assert_eq!(
        reloaded_owner.organization_role(),
        Some(OrganizationRole::Owner)
    );
    assert_eq!(f.workspaces.list(&reloaded_owner).await.unwrap().len(), 1);
    owner_account.assert_unchanged(&reloaded_owner).await;
    // Unused Credential Link retired on adoption.
    assert!(matches!(
        credential_links::inspect(
            &f.base.database,
            &owner_link,
            CredentialLinkEligibility::AnyMember,
            UnixNanos::new(201),
        )
        .await,
        Err(CredentialLinkError::InvalidLink)
    ));

    // Existing SAML Member adopted with `active = false` via `ExternalId -> NameId`
    // immediately suspends and retires Refresh Grants, Web Sessions, and
    // Notification Subscriptions.
    let saml_member = f
        .provision_saml("ext-saml-inactive", "saml.member@example.test", 20)
        .await;
    f.workspaces
        .set_membership(
            &change(&f.owner),
            &f.workspace,
            &saml_member,
            WorkspaceRole::Member,
        )
        .await
        .unwrap();
    let (jwt, rt) = f
        .issue_tokens(saml_member.user_id(), AccessTarget::Reef)
        .await;
    let (_, session_rt) = f
        .issue_tokens(saml_member.user_id(), AccessTarget::Reef)
        .await;
    let session = f
        .tokens
        .start_web_session(
            &session_rt,
            &f.client,
            Duration::from_hours(1),
            f.clock.now(),
        )
        .await
        .unwrap();
    let push_url = "https://fcm.googleapis.com/send/adopted-inactive";
    f.register_push(&push, &saml_member, push_url).await;
    assert_eq!(f.subscription_count(saml_member.user_id()).await, 1);
    let pw_hash = sign_in_credentials::NewPassword::parse(PASSWORD)
        .unwrap()
        .hash()
        .await
        .unwrap();
    {
        let mut tx = f.base.database.begin().await.unwrap();
        sign_in_credentials::set_in_transaction(
            &mut tx,
            saml_member.user_id(),
            &pw_hash,
            UnixNanos::new(55),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }

    let saml_by_ext = f.workflow(Some(DirectoryLinkMapping {
        directory_kind: DirectoryIdentifierKind::ExternalId,
        sign_in_kind: SignInIdentifierKind::NameId,
    }));
    let adopted_inactive = saml_by_ext
        .create_user(
            DirectoryUserInput {
                user_name: "saml.member@example.test",
                external_id: Some("ext-saml-inactive"),
                display_name: Some("Suspended Saml"),
                given_name: None,
                family_name: None,
                email: Some("saml.member@example.test"),
                active: false,
            },
            req(Some("POST"), 210, &t),
        )
        .await
        .unwrap();
    assert_eq!(&adopted_inactive.user_id, saml_member.user_id());
    assert!(!adopted_inactive.active);
    assert_eq!(
        sign_in_credentials::check(&f.base.database, saml_member.user_id(), PASSWORD)
            .await
            .unwrap(),
        PasswordCheck::NoCredential
    );

    // Refresh Grant, Web Session, Notification Subscription, and access token
    // authentication are all revoked/rejected.
    assert_eq!(
        f.tokens
            .refresh(
                &rt,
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
        f.tokens
            .web_session_token(session.handle.expose(), &f.client, f.clock.now())
            .await
            .err(),
        Some(TokenRefusal::InvalidGrant)
    );
    assert_eq!(f.subscription_count(saml_member.user_id()).await, 0);
    assert_eq!(
        f.authentication
            .authenticate_user(Some(&jwt), PrivateAudience::Reef.as_str())
            .await
            .unwrap_err(),
        AuthenticationError::Unauthenticated
    );

    // When `link_by = ExternalId` and incoming `external_id = None`, creation
    // treats it as a true miss and creates a fresh Member.
    let miss_created = saml_by_ext
        .create_user(
            DirectoryUserInput {
                user_name: "fresh.no.ext@example.test",
                external_id: None,
                display_name: Some("No Ext"),
                given_name: None,
                family_name: None,
                email: Some("fresh.no.ext@example.test"),
                active: true,
            },
            req(Some("POST"), 215, &t),
        )
        .await
        .unwrap();
    assert_ne!(&miss_created.user_id, saml_member.user_id());

    // Legacy unlinked `users.subject` row is adopted under `Subject` mapping.
    let legacy_id = UserId::parse(&uuid::Uuid::new_v4().to_string()).unwrap();
    f.base
        .database
        .execute(
            Query::insert()
                .into_table(Alias::new("users"))
                .columns(
                    [
                        "user_id",
                        "issuer",
                        "subject",
                        "display_name",
                        "created_at_unix_nanos",
                        "last_login_at_unix_nanos",
                    ]
                    .map(Alias::new),
                )
                .values_panic([
                    legacy_id.as_str().into(),
                    ISSUER.into(),
                    "legacy-adopt-sub".into(),
                    "Legacy".into(),
                    15_i64.into(),
                    15_i64.into(),
                ])
                .to_owned(),
        )
        .await
        .unwrap();
    provision_user(
        f.base.database.clone(),
        legacy_id.as_str(),
        OrganizationRole::Member,
    )
    .await;
    let adopted_legacy = oidc_by_name
        .create_user(
            DirectoryUserInput {
                user_name: "legacy-adopt-sub",
                external_id: None,
                display_name: Some("Legacy Adopted"),
                given_name: None,
                family_name: None,
                email: Some("legacy.adopted@example.test"),
                active: true,
            },
            req(Some("POST"), 220, &t),
        )
        .await
        .unwrap();
    assert_eq!(adopted_legacy.user_id, legacy_id);

    // Adoption conflict cases: case mismatch (ASCII & Unicode), second
    // case-equivalent candidate (even with exact match), and already-managed
    // User all refuse with `Conflict` and zero writes.
    let _single_upper = f
        .provision_oidc(
            "CaseMismatch@Example.test",
            "case.mismatch@example.test",
            30,
        )
        .await;
    let _unicode_upper = f
        .provision_oidc("MÜLLER@Example.test", "muller.one@example.test", 31)
        .await;
    let _ambig_a = f
        .provision_oidc("ambig@example.test", "ambig.a@example.test", 32)
        .await;
    let _ambig_b = f
        .provision_oidc("Ambig@Example.test", "ambig.b@example.test", 33)
        .await;
    let _uni_ambig_a = f
        .provision_oidc("åsa@example.test", "asa.a@example.test", 34)
        .await;
    let _uni_ambig_b = f
        .provision_oidc("Åsa@Example.test", "asa.b@example.test", 35)
        .await;

    let before_conflicts = db_snapshot(&f.base.database).await;
    for (label, user_name, external_id, email, workflow) in [
        (
            "ASCII case mismatch",
            "casemismatch@example.test",
            None,
            "c1@example.test",
            &oidc_by_name,
        ),
        (
            "Unicode case mismatch",
            "müller@example.test",
            None,
            "c2@example.test",
            &oidc_by_name,
        ),
        (
            "ASCII second equivalent candidate",
            "ambig@example.test",
            None,
            "c3@example.test",
            &oidc_by_name,
        ),
        (
            "Unicode second equivalent candidate",
            "åsa@example.test",
            None,
            "c4@example.test",
            &oidc_by_name,
        ),
        (
            "already Directory-managed sign-in User",
            "other.name@example.test",
            Some("ext-saml-inactive"),
            "c5@example.test",
            &saml_by_ext,
        ),
    ] {
        assert!(
            matches!(
                workflow
                    .create_user(
                        DirectoryUserInput {
                            user_name,
                            external_id,
                            display_name: Some("Conflict"),
                            given_name: None,
                            family_name: None,
                            email: Some(email),
                            active: true,
                        },
                        req(Some("POST"), 250, &t),
                    )
                    .await,
                Err(DirectoryProvisioningError::Conflict(_))
            ),
            "{label}: expected Conflict"
        );
    }
    assert_eq!(db_snapshot(&f.base.database).await, before_conflicts);
}

// Catches: identifier (`userName` case-insensitive including Unicode,
// `externalId` byte-exact) or primary-email collisions across active and
// suspended current Members slipping through create/replace/patch, or leaving
// partial writes on Conflict.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "table test covering userName, externalId, and primary-email collisions across create/replace/patch"
)]
async fn uniqueness_collisions_across_active_and_suspended_members_refuse_with_zero_writes() {
    let f = DirectoryFixture::new().await;
    let workflow = f.workflow(None);
    let t = trace('3');

    let active_user = workflow
        .create_user(
            DirectoryUserInput {
                user_name: "Åsa@Example.test",
                external_id: Some("Ext-Case-1"),
                display_name: Some("Asa"),
                given_name: None,
                family_name: None,
                email: Some("Asa@Example.test"),
                active: true,
            },
            req(Some("POST"), 300, &t),
        )
        .await
        .unwrap();
    let suspended_user = workflow
        .create_user(
            DirectoryUserInput {
                user_name: "Bob@Example.test",
                external_id: Some("ext-case-1"),
                display_name: Some("Bob"),
                given_name: None,
                family_name: None,
                email: Some("Bob@Example.test"),
                active: false,
            },
            req(Some("POST"), 310, &t),
        )
        .await
        .unwrap();
    assert_ne!(active_user.user_id, suspended_user.user_id);

    let before = db_snapshot(&f.base.database).await;
    for (label, input) in [
        (
            "active Unicode userName collision",
            DirectoryUserInput {
                user_name: "åsa@example.test",
                external_id: None,
                display_name: None,
                given_name: None,
                family_name: None,
                email: Some("fresh1@example.test"),
                active: true,
            },
        ),
        (
            "suspended ASCII userName collision",
            DirectoryUserInput {
                user_name: "bob@example.test",
                external_id: None,
                display_name: None,
                given_name: None,
                family_name: None,
                email: Some("fresh2@example.test"),
                active: true,
            },
        ),
        (
            "active externalId exact collision",
            DirectoryUserInput {
                user_name: "fresh3@example.test",
                external_id: Some("Ext-Case-1"),
                display_name: None,
                given_name: None,
                family_name: None,
                email: Some("fresh3@example.test"),
                active: true,
            },
        ),
        (
            "suspended externalId exact collision",
            DirectoryUserInput {
                user_name: "fresh4@example.test",
                external_id: Some("ext-case-1"),
                display_name: None,
                given_name: None,
                family_name: None,
                email: Some("fresh4@example.test"),
                active: true,
            },
        ),
        (
            "active primary email collision",
            DirectoryUserInput {
                user_name: "fresh5@example.test",
                external_id: None,
                display_name: None,
                given_name: None,
                family_name: None,
                email: Some("asa@example.test"),
                active: true,
            },
        ),
        (
            "suspended primary email collision",
            DirectoryUserInput {
                user_name: "fresh6@example.test",
                external_id: None,
                display_name: None,
                given_name: None,
                family_name: None,
                email: Some("BOB@example.test"),
                active: true,
            },
        ),
    ] {
        assert!(
            matches!(
                workflow
                    .create_user(input, req(Some("POST"), 320, &t))
                    .await,
                Err(DirectoryProvisioningError::Conflict(_))
            ),
            "{label}: expected Conflict"
        );
    }

    // Replace/patch colliding on another User's email, userName, or externalId
    // also refuses with Conflict and rolls back partial writes.
    assert!(matches!(
        workflow
            .replace_user(
                &active_user.user_id,
                DirectoryUserInput {
                    user_name: "changed.before.email.collision@example.test",
                    external_id: Some("changed-ext"),
                    display_name: Some("Changed"),
                    given_name: None,
                    family_name: None,
                    email: Some("bob@example.test"),
                    active: true,
                },
                req(Some("PUT"), 325, &t),
            )
            .await,
        Err(DirectoryProvisioningError::Conflict(_))
    ));
    assert!(matches!(
        workflow
            .patch_user(
                &active_user.user_id,
                &DirectoryUserPatch {
                    user_name: Some("BOB@EXAMPLE.TEST".into()),
                    ..DirectoryUserPatch::default()
                },
                req(Some("PATCH"), 326, &t),
            )
            .await,
        Err(DirectoryProvisioningError::Conflict(_))
    ));
    assert!(matches!(
        workflow
            .patch_user(
                &active_user.user_id,
                &DirectoryUserPatch {
                    external_id: OptionalFieldPatch::Set("ext-case-1".into()),
                    ..DirectoryUserPatch::default()
                },
                req(Some("PATCH"), 327, &t),
            )
            .await,
        Err(DirectoryProvisioningError::Conflict(_))
    ));
    assert_eq!(db_snapshot(&f.base.database).await, before);
}

// Catches: N+1 SQL statements in `list_users`, wrong 1-based pagination or
// count cap, broken Unicode/case-insensitive filters, or leaking unadopted or
// Owner-removed Users into list results.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "covers filter matrix, 1-based pagination, count cap, and constant SQL statement count proof"
)]
async fn list_users_filters_paginates_and_runs_in_constant_sql_statements() {
    let small = DirectoryFixture::new().await;
    let large = DirectoryFixture::new().await;
    let small_wf = small.workflow(None);
    let large_wf = large.workflow(None);
    let t = trace('4');

    // Seed 2 visible users in `small`.
    let small_a = small_wf
        .create_user(
            DirectoryUserInput {
                user_name: "Saúl@Example.test",
                external_id: Some("Ext-Saul"),
                display_name: Some("Saul"),
                given_name: Some("Saul"),
                family_name: Some("H"),
                email: Some("Saul@Example.test"),
                active: true,
            },
            req(Some("POST"), 400, &t),
        )
        .await
        .unwrap();
    let small_b = small_wf
        .create_user(
            DirectoryUserInput {
                user_name: "inactive@example.test",
                external_id: Some("ext-saul"),
                display_name: Some("Inactive"),
                given_name: None,
                family_name: None,
                email: Some("inactive@example.test"),
                active: false,
            },
            req(Some("POST"), 401, &t),
        )
        .await
        .unwrap();
    // Add an unadopted sign-in User to verify it stays hidden from list_users.
    let _unadopted = small
        .provision_oidc("unadopted-sub", "unadopted@example.test", 402)
        .await;

    // Seed 24 visible users in `large`.
    for idx in 0..24_i64 {
        large_wf
            .create_user(
                DirectoryUserInput {
                    user_name: &format!("user-{idx:02}@example.test"),
                    external_id: Some(&format!("ext-{idx:02}")),
                    display_name: Some(&format!("User {idx}")),
                    given_name: None,
                    family_name: None,
                    email: Some(&format!("user-{idx:02}@example.test")),
                    active: idx % 2 == 0,
                },
                req(Some("POST"), 500 + idx, &t),
            )
            .await
            .unwrap();
    }

    // Constant SQL statement count across small (2) vs large (24) fixtures.
    let small_before = small.base.db.statements_sent();
    let small_page = small_wf
        .list_users(&DirectoryUserFilter::default(), 1, 100)
        .await
        .unwrap();
    let small_delta = small.base.db.statements_sent() - small_before;

    let large_before = large.base.db.statements_sent();
    let large_page = large_wf
        .list_users(&DirectoryUserFilter::default(), 1, 100)
        .await
        .unwrap();
    let large_delta = large.base.db.statements_sent() - large_before;

    assert_eq!(small_page.total_results, 2);
    assert_eq!(small_page.users.len(), 2);
    assert_eq!(large_page.total_results, 24);
    assert_eq!(large_page.users.len(), 24);
    assert_eq!(
        small_delta, large_delta,
        "list_users must execute a constant number of SQL statements regardless of user count"
    );

    // Filter matrix on `small`: Unicode userName, case-insensitive email,
    // byte-exact externalId, exact user_id, active flag, and AND composition.
    let by_user_name = small_wf
        .list_users(
            &DirectoryUserFilter {
                user_name: Some("SAÚL@example.test".into()),
                ..DirectoryUserFilter::default()
            },
            1,
            10,
        )
        .await
        .unwrap();
    assert_eq!(by_user_name.total_results, 1);
    assert_eq!(by_user_name.users, vec![small_a.clone()]);

    let by_email = small_wf
        .list_users(
            &DirectoryUserFilter {
                email: Some("INACTIVE@EXAMPLE.TEST".into()),
                ..DirectoryUserFilter::default()
            },
            1,
            10,
        )
        .await
        .unwrap();
    assert_eq!(by_email.total_results, 1);
    assert_eq!(by_email.users, vec![small_b.clone()]);

    let by_ext_exact = small_wf
        .list_users(
            &DirectoryUserFilter {
                external_id: Some("Ext-Saul".into()),
                ..DirectoryUserFilter::default()
            },
            1,
            10,
        )
        .await
        .unwrap();
    assert_eq!(by_ext_exact.users, vec![small_a.clone()]);

    let by_id = small_wf
        .list_users(
            &DirectoryUserFilter {
                user_id: Some(small_b.user_id.as_str().to_owned()),
                ..DirectoryUserFilter::default()
            },
            1,
            10,
        )
        .await
        .unwrap();
    assert_eq!(by_id.users, vec![small_b.clone()]);

    let combined_match = small_wf
        .list_users(
            &DirectoryUserFilter {
                user_name: Some("saúl@example.test".into()),
                active: Some(true),
                ..DirectoryUserFilter::default()
            },
            1,
            10,
        )
        .await
        .unwrap();
    assert_eq!(combined_match.users, vec![small_a]);

    let combined_miss = small_wf
        .list_users(
            &DirectoryUserFilter {
                user_name: Some("saúl@example.test".into()),
                active: Some(false),
                ..DirectoryUserFilter::default()
            },
            1,
            10,
        )
        .await
        .unwrap();
    assert_eq!(combined_miss.total_results, 0);
    assert_eq!(combined_miss.users, Vec::new());

    // 1-based pagination, `start_index = 0` clamping, `count = 0`, and cap.
    let zero_count = large_wf
        .list_users(&DirectoryUserFilter::default(), 0, 0)
        .await
        .unwrap();
    assert_eq!(zero_count.total_results, 24);
    assert_eq!(zero_count.start_index, 1);
    assert_eq!(zero_count.users, Vec::new());

    let page_2 = large_wf
        .list_users(&DirectoryUserFilter::default(), 6, 5)
        .await
        .unwrap();
    assert_eq!(page_2.total_results, 24);
    assert_eq!(page_2.start_index, 6);
    assert_eq!(
        page_2.users,
        large_page
            .users
            .iter()
            .skip(5)
            .take(5)
            .cloned()
            .collect::<Vec<_>>()
    );

    let past_end = large_wf
        .list_users(&DirectoryUserFilter::default(), 500, 10)
        .await
        .unwrap();
    assert_eq!(past_end.total_results, 24);
    assert_eq!(past_end.users, Vec::new());

    let unknown_id = small_wf
        .list_users(
            &DirectoryUserFilter {
                user_id: Some("not-a-user-id".into()),
                ..DirectoryUserFilter::default()
            },
            1,
            10,
        )
        .await
        .unwrap();
    assert_eq!(unknown_id.total_results, 0);
    assert_eq!(unknown_id.users, Vec::new());

    let capped = large_wf
        .list_users(
            &DirectoryUserFilter::default(),
            1,
            MAX_DIRECTORY_LIST_COUNT + 500,
        )
        .await
        .unwrap();
    assert_eq!(capped.users.len(), 24);
}

// Catches: renaming user_name or email moving/deleting a held sign-in
// identifier, patch failing to clear optional fields or recompute display name,
// no-op updates writing spurious events, or update_user_with failing to roll
// back on error.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "covers replace, patch, display-name recomputation, no-op event suppression, and update_user_with rollback"
)]
async fn replace_patch_and_update_with_preserve_sign_in_ids_and_record_changed_fields() {
    let f = DirectoryFixture::new().await;
    let workflow = f.workflow(Some(DirectoryLinkMapping {
        directory_kind: DirectoryIdentifierKind::UserName,
        sign_in_kind: SignInIdentifierKind::Subject,
    }));
    let t = trace('5');

    let signed_in = f
        .provision_oidc("grace@example.test", "grace@example.test", 10)
        .await;
    let adopted = workflow
        .create_user(
            DirectoryUserInput {
                user_name: "grace@example.test",
                external_id: Some("ext-grace-1"),
                display_name: None,
                given_name: Some("Grace"),
                family_name: Some("Hopper"),
                email: Some("grace@example.test"),
                active: true,
            },
            req(Some("POST"), 600, &t),
        )
        .await
        .unwrap();
    assert_eq!(&adopted.user_id, signed_in.user_id());

    // Rename user_name & email via `replace_user`: held Subject stays intact.
    let replaced = workflow
        .replace_user(
            &adopted.user_id,
            DirectoryUserInput {
                user_name: "rear.admiral@example.test",
                external_id: Some("ext-grace-2"),
                display_name: Some("Grace Murray Hopper"),
                given_name: Some("Grace"),
                family_name: Some("Hopper"),
                email: Some("admiral@example.test"),
                active: true,
            },
            req(Some("PUT"), 610, &t),
        )
        .await
        .unwrap();
    assert_eq!(replaced.user_name, "rear.admiral@example.test");
    assert_eq!(replaced.external_id.as_deref(), Some("ext-grace-2"));
    assert_eq!(
        replaced.display_name.as_deref(),
        Some("Grace Murray Hopper")
    );
    assert_eq!(replaced.email.as_deref(), Some("admiral@example.test"));
    assert_eq!(replaced.updated_at, UnixNanos::new(610));
    assert_eq!(
        f.read_upstream_ids(&adopted.user_id)
            .await
            .idp_sub
            .as_deref(),
        Some("grace@example.test"),
        "renaming Directory user_name/email must leave held Subject in place"
    );

    // Patch: clear external_id and display_name -> display_name recomputes from
    // given_name + family_name ("Grace Hopper").
    let patched = workflow
        .patch_user(
            &adopted.user_id,
            &DirectoryUserPatch {
                external_id: OptionalFieldPatch::Clear,
                display_name: OptionalFieldPatch::Clear,
                ..DirectoryUserPatch::default()
            },
            req(Some("PATCH"), 620, &t),
        )
        .await
        .unwrap();
    assert_eq!(patched.external_id, None);
    assert_eq!(patched.display_name.as_deref(), Some("Grace Hopper"));

    // Patch: clear given_name while display_name is derived -> recomputes to "Hopper".
    let recomputed = workflow
        .patch_user(
            &adopted.user_id,
            &DirectoryUserPatch {
                given_name: OptionalFieldPatch::Clear,
                ..DirectoryUserPatch::default()
            },
            req(Some("PATCH"), 625, &t),
        )
        .await
        .unwrap();
    assert_eq!(recomputed.given_name, None);
    assert_eq!(recomputed.family_name.as_deref(), Some("Hopper"));
    assert_eq!(recomputed.display_name.as_deref(), Some("Hopper"));

    // No-op replace writes zero new lifecycle events.
    let events_before_noop = f
        .organization
        .list_lifecycle_events(&f.owner)
        .await
        .unwrap()
        .len();
    let noop = workflow
        .replace_user(
            &adopted.user_id,
            DirectoryUserInput {
                user_name: "rear.admiral@example.test",
                external_id: None,
                display_name: Some("Hopper"),
                given_name: None,
                family_name: Some("Hopper"),
                email: Some("admiral@example.test"),
                active: true,
            },
            req(Some("PUT"), 630, &t),
        )
        .await
        .unwrap();
    assert_eq!(noop, recomputed);
    assert_eq!(
        f.organization
            .list_lifecycle_events(&f.owner)
            .await
            .unwrap()
            .len(),
        events_before_noop
    );

    // `update_user_with` returning InvalidInput leaves state unchanged.
    let before_err = db_snapshot(&f.base.database).await;
    assert!(matches!(
        workflow
            .update_user_with(&adopted.user_id, req(Some("PATCH"), 635, &t), |current| {
                let mut next = DirectoryUserUpdate::from_record(current);
                next.email = None;
                Ok(next)
            })
            .await,
        Err(DirectoryProvisioningError::InvalidInput(_))
    ));
    assert_eq!(db_snapshot(&f.base.database).await, before_err);

    // Verify PATCH lifecycle event metadata.
    let events = f
        .organization
        .list_lifecycle_events(&f.owner)
        .await
        .unwrap();
    let patch_event = events
        .iter()
        .find(|e| e.occurred_at == UnixNanos::new(625))
        .expect("PATCH lifecycle event recorded");
    assert_eq!(patch_event.action.channel(), Some(CHANNEL));
    assert_eq!(patch_event.action.request_method(), Some("PATCH"));
    assert_eq!(
        patch_event.action.changed_field_paths(),
        vec!["display_name", "given_name"]
    );
}

// Catches: suspend_user failing to retire grants/sessions/notifications or
// hiding the suspended User from get_user; Owner removal not hiding the User
// as NotFound; or later create_user failing to re-add onto the preserved UserId
// with fresh Member role and zero restored Workspace Memberships/Accounts/Tools.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end suspend -> Owner remove -> NotFound -> re-add lifecycle journey"
)]
async fn suspend_owner_remove_and_readd_preserves_user_id_with_zero_restored_work() {
    let f = DirectoryFixture::new().await;
    let (_push_dir, push) = f.web_push();
    let t = trace('6');
    let workflow = f.workflow(Some(DirectoryLinkMapping {
        directory_kind: DirectoryIdentifierKind::UserName,
        sign_in_kind: SignInIdentifierKind::Subject,
    }));

    // 1. Directory creates Member, Member signs in via Directory-first match,
    // joins Workspace, connects Provider Account, saves Private Tool, and holds
    // active Refresh Grant, Web Session, and Web Push subscription.
    let created = workflow
        .create_user(
            DirectoryUserInput {
                user_name: "katherine@example.test",
                external_id: Some("ext-katherine"),
                display_name: Some("Katherine Johnson"),
                given_name: Some("Katherine"),
                family_name: Some("Johnson"),
                email: Some("katherine@example.test"),
                active: true,
            },
            req(Some("POST"), 700, &t),
        )
        .await
        .unwrap();
    let original_id = created.user_id.clone();

    let dir_login = UserDirectory::new(f.base.database.clone())
        .with_directory_join(DirectoryIdentifierKind::UserName, Arc::new(|| true));
    assert_eq!(
        dir_login
            .provision_login(
                VerifiedLogin::oidc(
                    ISSUER,
                    "katherine@example.test",
                    Some("Katherine"),
                    UnixNanos::new(705),
                )
                .with_profile(VerifiedUserProfile::new(
                    Some("IdP Katherine"),
                    Some("idp@example.test"),
                    Some(true),
                    None,
                )),
            )
            .await
            .unwrap(),
        LoginProvisioning::Provisioned(original_id.clone())
    );
    let member = f
        .organization
        .resolve_user_authority(&original_id)
        .await
        .unwrap();
    f.workspaces
        .set_membership(
            &change(&f.owner),
            &f.workspace,
            &member,
            WorkspaceRole::Member,
        )
        .await
        .unwrap();
    let account_scope = ConnectedScope::new(
        f.base.database.clone(),
        f.workspaces.clone(),
        &f.owner,
        &member,
        &f.workspace,
    )
    .await;
    let private_tools = f.base.private_tools();
    let tool_path = PrivateToolPath::parse("orbit").unwrap();
    let _saved_tool = private_tools
        .save(
            &PrivateToolChangeContext::new(
                AuthenticatedPrincipal::user(member.clone()),
                UnixNanos::new(710),
                trace('7'),
            ),
            &f.workspace,
            PrivateToolSave::new(
                tool_path.clone(),
                AuthoredToolDescription::parse("Trajectory helper").unwrap(),
                AuthoredToolSource::parse("export default () => 42;").unwrap(),
            ),
        )
        .await
        .unwrap();
    let (jwt, rt) = f.issue_tokens(&original_id, AccessTarget::Reef).await;
    let (_, session_rt) = f.issue_tokens(&original_id, AccessTarget::Reef).await;
    let session = f
        .tokens
        .start_web_session(
            &session_rt,
            &f.client,
            Duration::from_hours(1),
            f.clock.now(),
        )
        .await
        .unwrap();
    let push_url = "https://fcm.googleapis.com/send/katherine";
    f.register_push(&push, &member, push_url).await;
    assert_eq!(f.subscription_count(&original_id).await, 1);

    // 2. While active, Owner removal is refused (`DirectoryManagedUserActive`).
    let access_lifecycle =
        AccessLifecycleModule::new(f.base.database.clone(), f.workspaces.clone())
            .with_directory_provisioning(DirectoryProvisioning::Configured);
    assert!(matches!(
        access_lifecycle
            .remove_organization_member(&change(&f.owner), &original_id, &IfMatch::any(), None)
            .await,
        Err(Error::Workspace(
            coral_workspace::Error::DirectoryManagedUserActive
        ))
    ));

    // 3. Directory suspends User (`suspend_user`, e.g. HTTP DELETE).
    let suspended = workflow
        .suspend_user(&original_id, req(Some("DELETE"), 720, &t))
        .await
        .unwrap();
    assert_eq!(suspended.user_id, original_id);
    assert!(!suspended.active);
    assert_eq!(workflow.get_user(&original_id).await.unwrap(), suspended);
    assert_eq!(
        f.tokens
            .refresh(
                &rt,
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
        f.tokens
            .web_session_token(session.handle.expose(), &f.client, f.clock.now())
            .await
            .err(),
        Some(TokenRefusal::InvalidGrant)
    );
    assert_eq!(f.subscription_count(&original_id).await, 0);
    assert_eq!(
        f.authentication
            .authenticate_user(Some(&jwt), PrivateAudience::Reef.as_str())
            .await
            .unwrap_err(),
        AuthenticationError::Unauthenticated
    );
    // Reactivating via patch restores access (leaving work intact and never
    // reviving retired grants, sessions, or subscriptions), then deactivating
    // via patch retires newly issued grants/sessions/subscriptions too.
    let reactivated = workflow
        .patch_user(
            &original_id,
            &DirectoryUserPatch {
                active: Some(true),
                ..DirectoryUserPatch::default()
            },
            req(Some("PATCH"), 722, &t),
        )
        .await
        .unwrap();
    assert!(reactivated.active);
    account_scope.assert_unchanged(&member).await;
    assert_eq!(
        private_tools
            .get(
                &AuthenticatedPrincipal::user(member.clone()),
                &f.workspace,
                &tool_path,
            )
            .await
            .unwrap()
            .path(),
        &tool_path
    );
    assert!(!push.remove(&member, push_url).await.unwrap());
    let (_, rt2) = f.issue_tokens(&original_id, AccessTarget::Reef).await;
    f.register_push(&push, &member, push_url).await;
    assert_eq!(f.subscription_count(&original_id).await, 1);
    let patched_inactive = workflow
        .patch_user(
            &original_id,
            &DirectoryUserPatch {
                active: Some(false),
                ..DirectoryUserPatch::default()
            },
            req(Some("PATCH"), 723, &t),
        )
        .await
        .unwrap();
    assert!(!patched_inactive.active);
    assert_eq!(f.subscription_count(&original_id).await, 0);
    assert_eq!(
        f.tokens
            .refresh(
                &rt2,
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
    let suspended = patched_inactive;

    // Idempotent second suspend_user succeeds without emitting a duplicate event.
    let events_after_first_suspend = f
        .organization
        .list_lifecycle_events(&f.owner)
        .await
        .unwrap()
        .len();
    let suspended_again = workflow
        .suspend_user(&original_id, req(Some("DELETE"), 725, &t))
        .await
        .unwrap();
    assert_eq!(suspended_again, suspended);
    assert_eq!(
        f.organization
            .list_lifecycle_events(&f.owner)
            .await
            .unwrap()
            .len(),
        events_after_first_suspend
    );

    // 4. Owner removes the suspended User.
    access_lifecycle
        .remove_organization_member(&change(&f.owner), &original_id, &IfMatch::any(), None)
        .await
        .unwrap();

    // Now the Owner-removed User is NotFound to get/replace/patch/suspend and
    // omitted from list_users.
    assert!(matches!(
        workflow.get_user(&original_id).await,
        Err(DirectoryProvisioningError::NotFound)
    ));
    assert_eq!(
        workflow
            .list_users(&DirectoryUserFilter::default(), 1, 50)
            .await
            .unwrap()
            .total_results,
        0
    );
    assert!(matches!(
        workflow
            .replace_user(
                &original_id,
                DirectoryUserInput {
                    user_name: "katherine@example.test",
                    external_id: Some("ext-katherine"),
                    display_name: Some("Katherine"),
                    given_name: None,
                    family_name: None,
                    email: Some("katherine@example.test"),
                    active: true,
                },
                req(Some("PUT"), 730, &t),
            )
            .await,
        Err(DirectoryProvisioningError::NotFound)
    ));
    assert!(matches!(
        workflow
            .patch_user(
                &original_id,
                &DirectoryUserPatch {
                    active: Some(true),
                    ..DirectoryUserPatch::default()
                },
                req(Some("PATCH"), 731, &t),
            )
            .await,
        Err(DirectoryProvisioningError::NotFound)
    ));
    assert!(matches!(
        workflow
            .suspend_user(&original_id, req(Some("DELETE"), 732, &t))
            .await,
        Err(DirectoryProvisioningError::NotFound)
    ));

    // 5. Directory re-adds via preserved identifier (case-different user_name,
    // clearing external_id, fresh email/profile): preserves UserId, creates
    // fresh Member Membership, and restores ZERO Workspace Memberships,
    // Provider Accounts, or Private Tools.
    let readded = workflow
        .create_user(
            DirectoryUserInput {
                user_name: "KATHERINE@EXAMPLE.TEST",
                external_id: None,
                display_name: Some("Katherine Readded"),
                given_name: Some("Katherine"),
                family_name: Some("Readded"),
                email: Some("katherine.readded@example.test"),
                active: true,
            },
            req(Some("POST"), 740, &t),
        )
        .await
        .unwrap();
    assert_eq!(readded.user_id, original_id);
    assert_eq!(readded.user_name, "KATHERINE@EXAMPLE.TEST");
    assert_eq!(readded.external_id, None);
    assert_eq!(readded.display_name.as_deref(), Some("Katherine Readded"));
    assert_eq!(
        readded.email.as_deref(),
        Some("katherine.readded@example.test")
    );
    assert!(readded.active);
    assert_eq!(readded.created_at, UnixNanos::new(700));
    assert_eq!(readded.updated_at, UnixNanos::new(740));
    assert_eq!(workflow.get_user(&original_id).await.unwrap(), readded);

    let readded_authority = f
        .organization
        .resolve_user_authority(&original_id)
        .await
        .unwrap();
    assert_eq!(
        readded_authority.organization_role(),
        Some(OrganizationRole::Member)
    );
    assert!(
        f.workspaces
            .list(&readded_authority)
            .await
            .unwrap()
            .is_empty(),
        "re-added User must have zero restored Workspace Memberships"
    );
    // Even if an Owner explicitly invites the re-added User back into the same
    // Workspace on their preserved UserId, deleted Provider Accounts and
    // Private Tools must stay gone.
    f.workspaces
        .set_membership(
            &change(&f.owner),
            &f.workspace,
            &readded_authority,
            WorkspaceRole::Member,
        )
        .await
        .unwrap();
    account_scope.assert_retired(&readded_authority).await;
    assert!(
        private_tools
            .get(
                &AuthenticatedPrincipal::user(readded_authority),
                &f.workspace,
                &tool_path,
            )
            .await
            .is_err(),
        "re-added User must have zero restored Private Tools"
    );

    // Also verify re-add by preserved `external_id`, re-add by preserved
    // sign-in identifier (`link_by`), and Conflict when `user_name` and
    // `external_id` match two DIFFERENT Owner-removed Users!
    let rem_a = workflow
        .create_user(
            DirectoryUserInput {
                user_name: "removed.a@example.test",
                external_id: Some("ext-rem-a"),
                display_name: Some("Rem A"),
                given_name: None,
                family_name: None,
                email: Some("removed.a@example.test"),
                active: false,
            },
            req(Some("POST"), 750, &t),
        )
        .await
        .unwrap();
    let rem_b = workflow
        .create_user(
            DirectoryUserInput {
                user_name: "removed.b@example.test",
                external_id: Some("ext-rem-b"),
                display_name: Some("Rem B"),
                given_name: None,
                family_name: None,
                email: Some("removed.b@example.test"),
                active: false,
            },
            req(Some("POST"), 751, &t),
        )
        .await
        .unwrap();
    for removed in [&rem_a.user_id, &rem_b.user_id] {
        access_lifecycle
            .remove_organization_member(&change(&f.owner), removed, &IfMatch::any(), None)
            .await
            .unwrap();
    }

    // Mismatched removed Users (user_name matches rem_a, external_id matches rem_b) -> Conflict.
    let before_cross = db_snapshot(&f.base.database).await;
    assert!(matches!(
        workflow
            .create_user(
                DirectoryUserInput {
                    user_name: "removed.a@example.test",
                    external_id: Some("ext-rem-b"),
                    display_name: Some("Cross"),
                    given_name: None,
                    family_name: None,
                    email: Some("cross@example.test"),
                    active: true,
                },
                req(Some("POST"), 760, &t),
            )
            .await,
        Err(DirectoryProvisioningError::Conflict(_))
    ));
    assert_eq!(db_snapshot(&f.base.database).await, before_cross);

    // Re-add `rem_a` by preserved `external_id` with a new `user_name` and `active = false`.
    let readded_a = workflow
        .create_user(
            DirectoryUserInput {
                user_name: "renamed.a@example.test",
                external_id: Some("ext-rem-a"),
                display_name: Some("Readded A"),
                given_name: None,
                family_name: None,
                email: Some("renamed.a@example.test"),
                active: false,
            },
            req(Some("POST"), 765, &t),
        )
        .await
        .unwrap();
    assert_eq!(readded_a.user_id, rem_a.user_id);
    assert!(!readded_a.active);

    // Owner-removed sign-in-only User (never Directory-managed before) is
    // re-added onto their preserved UserId via `link_by`.
    let removed_sign_in = f
        .provision_oidc(
            "removed.signin@example.test",
            "removed.signin@example.test",
            770,
        )
        .await;
    access_lifecycle
        .remove_organization_member(
            &change(&f.owner),
            removed_sign_in.user_id(),
            &IfMatch::any(),
            None,
        )
        .await
        .unwrap();
    let readded_sign_in = workflow
        .create_user(
            DirectoryUserInput {
                user_name: "removed.signin@example.test",
                external_id: Some("ext-signin-readd"),
                display_name: Some("SignIn Readded"),
                given_name: None,
                family_name: None,
                email: Some("removed.signin@example.test"),
                active: true,
            },
            req(Some("POST"), 775, &t),
        )
        .await
        .unwrap();
    assert_eq!(&readded_sign_in.user_id, removed_sign_in.user_id());
    assert!(readded_sign_in.active);
}

#[test]
fn directory_provisioning_error_reports_database_and_workspace_refusal_facts() {
    let db_err = DirectoryProvisioningError::from(coral_db::Error::WriterBusy);
    assert!(db_err.database_error().is_some());
    assert!(db_err.workspace_refusal().is_none());
    let _ = db_err.into_database_error().unwrap();

    let refusal_err = DirectoryProvisioningError::from(coral_workspace::Error::PermissionDenied(
        coral_workspace::Denial::OrganizationOwnerRequired,
    ));
    assert!(refusal_err.database_error().is_none());
    assert!(refusal_err.workspace_refusal().is_some());
    let _ = refusal_err.into_database_error().unwrap_err();

    for domain_err in [
        DirectoryProvisioningError::InvalidInput("bad".into()),
        DirectoryProvisioningError::NotFound,
        DirectoryProvisioningError::Conflict("dup"),
    ] {
        assert!(domain_err.database_error().is_none());
        assert!(domain_err.workspace_refusal().is_none());
        let _ = domain_err.into_database_error().unwrap_err();
    }
}
