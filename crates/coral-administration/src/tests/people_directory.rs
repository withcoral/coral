use std::sync::Arc;

use super::TestBase;
use crate::{
    AccessLifecycleModule, DirectoryHook, DirectoryToken, OrganizationPeopleWorkflow, PeopleError,
};
use coral_auth::{LoginProvisioning, UserDirectory, VerifiedLogin};
use coral_db::{Database, UnixNanos, Version};
use coral_outbound::EndpointUrl;
use coral_outbound::{Configured, DestinationPolicy, NetworkAccess};
use coral_test_support::TestDatabase;
use coral_workspace::{
    AuthenticatedUser, AuthorityRefusal, ChangeContext, EmailAdmission, Error as WorkspaceError,
    IfMatch, InviteMode, OrganizationModule, OrganizationRole, RequestId, TraceId, UserId,
    VerifiedUserProfile, WorkspaceDisplayName, WorkspaceModule, WorkspaceRole,
};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};
use zeroize::Zeroizing;

const TOKEN: &str = "dir-secret-token-canary-9876543210";
const NOW: UnixNanos = UnixNanos::new(1_800_000_000_000_000_000);

fn trace() -> TraceId {
    TraceId::parse(&"a".repeat(32)).unwrap()
}

fn context(actor: &AuthenticatedUser) -> ChangeContext {
    ChangeContext::new(actor.clone(), NOW, trace())
}

fn hook(url: &str) -> DirectoryHook {
    let policy = DestinationPolicy::default().with_loopback(NetworkAccess::HttpAndHttps);
    let endpoint = EndpointUrl::<Configured>::parse(url).unwrap();
    DirectoryHook::new(
        policy,
        endpoint,
        DirectoryToken::new(Zeroizing::new(TOKEN.to_owned())).unwrap(),
    )
    .unwrap()
}

struct PeopleFixture {
    _test_db: TestDatabase,
    database: Arc<Database>,
    owner: AuthenticatedUser,
    member: AuthenticatedUser,
    organization: OrganizationModule,
    workspaces: WorkspaceModule,
    user_directory: UserDirectory,
}

impl PeopleFixture {
    async fn new() -> Self {
        let base = TestBase::new().await;
        let owner = base.user("user:owner", OrganizationRole::Owner).await;
        let member = base.user("user:member", OrganizationRole::Member).await;
        let organization = base.organization();
        Self {
            _test_db: base.db,
            organization,
            workspaces: base.workspaces,
            user_directory: UserDirectory::new(base.database.clone()),
            database: base.database,
            owner,
            member,
        }
    }

    fn workflow(&self, directory: Option<&MockServer>) -> OrganizationPeopleWorkflow {
        let url = directory.map(|server| format!("{}/v1/directory", server.uri()));
        self.workflow_at(url.as_deref())
    }

    fn workflow_at(&self, directory_url: Option<&str>) -> OrganizationPeopleWorkflow {
        OrganizationPeopleWorkflow::new(
            self.database.clone(),
            self.organization.clone(),
            self.workspaces.clone(),
            self.user_directory.clone(),
            AccessLifecycleModule::new(self.database.clone(), self.workspaces.clone()),
            directory_url.map(hook),
        )
    }

    async fn snapshot(&self) -> Vec<(UserId, OrganizationRole, bool, Version, Option<String>)> {
        coral_test_support::read_pages(coral_workspace::MAX_LIST_PAGE_SIZE, async |request| {
            self.user_directory
                .list_organization_memberships(&self.owner, &request)
                .await
        })
        .await
        .into_iter()
        .flatten()
        .map(|m| {
            (
                m.membership.user_id().clone(),
                m.membership.role(),
                m.membership.enabled(),
                m.membership.version(),
                m.profile.email,
            )
        })
        .collect()
    }

    async fn provision_oidc(&self, issuer: &str, subject: &str, email: &str) -> UserId {
        let login = VerifiedLogin::oidc(issuer, subject, None, NOW).with_profile(
            VerifiedUserProfile::new(None, Some(email), Some(true), None),
        );
        let LoginProvisioning::Provisioned(id) =
            self.user_directory.provision_login(login).await.unwrap()
        else {
            panic!("expected provisioned OIDC user");
        };
        id
    }

    async fn provision_saml(&self, name_id: &str, email: &str) -> UserId {
        let login = VerifiedLogin::name_id(name_id, None, NOW)
            .with_profile(VerifiedUserProfile::new(None, Some(email), None, None));
        let LoginProvisioning::Provisioned(id) =
            self.user_directory.provision_login(login).await.unwrap()
        else {
            panic!("expected provisioned SAML user");
        };
        id
    }

    async fn invite_email(&self, email: &str) -> coral_workspace::OrganizationMembership {
        self.user_directory
            .create_from_email(
                &context(&self.owner),
                &RequestId::generate(),
                email,
                EmailAdmission::On,
            )
            .await
            .unwrap()
            .membership
    }

    async fn disable(&self, target: &UserId) {
        coral_test_support::set_upstream_disabled(&self.database, target, true).await;
    }

    async fn make_sole_workspace_owner(&self, target: &UserId) {
        let ws = self
            .workspaces
            .create(
                &context(&self.owner),
                WorkspaceDisplayName::parse("SoleOwned").unwrap(),
            )
            .await
            .unwrap();
        let target_actor =
            AuthenticatedUser::organization_member(target.clone(), OrganizationRole::Member);
        self.workspaces
            .set_membership(
                &context(&self.owner),
                ws.id(),
                &target_actor,
                WorkspaceRole::Owner,
            )
            .await
            .unwrap();
        AccessLifecycleModule::new(self.database.clone(), self.workspaces.clone())
            .remove_workspace_member(
                &context(&self.owner),
                ws.id(),
                self.owner.user_id(),
                &IfMatch::any(),
            )
            .await
            .unwrap();
    }
}

async fn assert_single_directory_request(
    server: &MockServer,
    expected_idempotency: &str,
    expected_payload: &serde_json::Value,
) {
    let received = server.received_requests().await.unwrap();
    let [sent] = received.as_slice() else {
        panic!("expected one outbound directory request: {received:?}");
    };
    assert_eq!(sent.url.path(), "/v1/directory");
    assert_eq!(
        sent.headers
            .get("authorization")
            .and_then(|v| v.to_str().ok()),
        Some(format!("Bearer {TOKEN}").as_str())
    );
    assert_eq!(
        sent.headers
            .get("idempotency-key")
            .and_then(|v| v.to_str().ok()),
        Some(expected_idempotency)
    );
    assert_eq!(
        &serde_json::from_slice::<serde_json::Value>(&sent.body).unwrap(),
        expected_payload
    );
}

async fn assert_remove_holds_no_write_lock_across_http(
    f: &PeopleFixture,
    target_id: UserId,
    target_etag: IfMatch,
) {
    let paused_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let paused_url = format!(
        "http://{}/v1/directory",
        paused_listener.local_addr().unwrap()
    );
    let entered = Arc::new(Notify::new());
    let proceed = Arc::new(Notify::new());
    let paused_server = tokio::spawn({
        let entered = Arc::clone(&entered);
        let proceed = Arc::clone(&proceed);
        async move {
            let (mut stream, _) = paused_listener.accept().await.unwrap();
            let mut buf = [0_u8; 1024];
            assert!(stream.read(&mut buf).await.unwrap() > 0);
            entered.notify_one();
            proceed.notified().await;
            stream
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
                .await
                .unwrap();
        }
    });

    let paused_workflow = f.workflow_at(Some(&paused_url));
    let remove_owner = f.owner.clone();
    let removal = tokio::spawn(async move {
        paused_workflow
            .remove(&context(&remove_owner), &target_id, &target_etag, None)
            .await
    });

    entered.notified().await;
    // `proceed.notify_one()` runs after this write: if `remove` held SQLite's
    // write lock across HTTP, `create_from_email` would fail with `WriterBusy`.
    let concurrent_write = f
        .user_directory
        .create_from_email(
            &context(&f.owner),
            &RequestId::generate(),
            "concurrent@example.test",
            EmailAdmission::On,
        )
        .await
        .expect("database write must not block while directory HTTP request is in flight");
    assert_eq!(
        concurrent_write.profile.email.as_deref(),
        Some("concurrent@example.test")
    );

    proceed.notify_one();
    removal.await.unwrap().unwrap();
    paused_server.await.unwrap();
}

// Catches: `DirectoryHook` leaking the bearer token or URL path/query in `Debug`,
// or `PeopleError` failing to expose wrapped database errors and Workspace refusals.
#[test]
fn directory_hook_redacts_secrets_in_debug_and_people_error_exposes_wrapped_facts() {
    let directory = hook("https://directory.example.test/v1/secret-path?key=hidden");
    let rendered = format!("{directory:?}");
    assert!(rendered.contains("<redacted>"), "{rendered}");
    assert!(!rendered.contains(TOKEN), "{rendered}");
    assert!(!rendered.contains("secret-path"), "{rendered}");
    assert!(!rendered.contains("hidden"), "{rendered}");

    let refusal = PeopleError::from(coral_workspace::Error::WorkspaceArchived);
    assert_eq!(
        refusal.workspace_refusal(),
        Some(AuthorityRefusal::WorkspaceArchived)
    );
    assert!(refusal.database_error().is_none());
    let _ = refusal.into_database_error().unwrap_err();

    let db_err = PeopleError::from(coral_db::Error::WriterBusy);
    assert!(matches!(
        db_err.database_error(),
        Some(coral_db::Error::WriterBusy)
    ));
    assert!(matches!(
        db_err.into_database_error(),
        Ok(coral_db::Error::WriterBusy)
    ));

    for own in [
        PeopleError::ResendInvitationOff,
        PeopleError::NotPendingInvitation,
        PeopleError::DirectoryInvalidInput,
        PeopleError::DirectoryConflict,
        PeopleError::DirectoryRateLimited,
        PeopleError::DirectoryUnavailable,
        PeopleError::from(coral_auth::credential_links::CredentialLinkError::NotAllowedBySignIn),
    ] {
        assert!(own.database_error().is_none());
        assert!(own.workspace_refusal().is_none());
        let _ = own.into_database_error().unwrap_err();
    }
    let cl_refusal = PeopleError::from(
        coral_auth::credential_links::CredentialLinkError::Organization(
            coral_workspace::Error::WorkspaceArchived,
        ),
    );
    assert_eq!(
        cl_refusal.workspace_refusal(),
        Some(AuthorityRefusal::WorkspaceArchived)
    );
    let cl_db = PeopleError::from(coral_auth::credential_links::CredentialLinkError::Database(
        coral_db::Error::WriterBusy,
    ));
    assert!(matches!(
        cl_db.into_database_error(),
        Ok(coral_db::Error::WriterBusy)
    ));
}

// Catches: `OrganizationPeopleWorkflow::remove` holding a database write lock
// while the outbound directory HTTP call is in flight, or failing across SQLite
// and PostgreSQL when synchronizing invite, resend, and remove.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn people_workflow_holds_no_write_lock_across_http_on_sqlite_and_postgres() {
    let f = PeopleFixture::new().await;
    let server = MockServer::start().await;
    let workflow = f.workflow(Some(&server));

    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(2)
        .mount(&server)
        .await;
    let invited = workflow
        .invite(
            &context(&f.owner),
            &RequestId::generate(),
            "ada@example.test",
            InviteMode::IdentityProvider,
        )
        .await
        .unwrap()
        .member;
    let invited_actor = AuthenticatedUser::organization_member(
        invited.membership.user_id().clone(),
        OrganizationRole::Member,
    );
    let workspace = f
        .workspaces
        .create(
            &context(&f.owner),
            WorkspaceDisplayName::parse("Engineering").unwrap(),
        )
        .await
        .unwrap();
    f.workspaces
        .set_membership(
            &context(&f.owner),
            workspace.id(),
            &invited_actor,
            WorkspaceRole::Member,
        )
        .await
        .unwrap();
    workflow
        .resend_invitation(
            &f.owner,
            invited.membership.user_id(),
            &RequestId::generate(),
        )
        .await
        .unwrap();
    server.verify().await;

    assert_remove_holds_no_write_lock_across_http(
        &f,
        invited.membership.user_id().clone(),
        IfMatch::version(invited.membership.version()),
    )
    .await;

    assert!(
        !f.snapshot()
            .await
            .iter()
            .any(|(user_id, ..)| user_id == invited.membership.user_id())
    );
}

fn assert_invite_denial(err: &PeopleError, expected: &str, holder: &UserId) {
    match expected {
        "denied" => assert_eq!(
            err.workspace_refusal(),
            Some(AuthorityRefusal::PermissionDenied)
        ),
        "admission_off" => assert!(
            matches!(
                err,
                PeopleError::Administration(crate::Error::Workspace(
                    WorkspaceError::EmailAdmissionOff
                ))
            ),
            "{err:?}"
        ),
        "invalid" => assert!(
            matches!(
                err,
                PeopleError::Administration(crate::Error::Workspace(WorkspaceError::InvalidInput(
                    _
                )))
            ),
            "{err:?}"
        ),
        "held" => assert!(
            matches!(
                err,
                PeopleError::Administration(crate::Error::Workspace(WorkspaceError::EmailHeld(h)))
                    if h == holder
            ),
            "{err:?}"
        ),
        other => panic!("unexpected label: {other}"),
    }
}

// Catches: `invite` calling `[auth.directory]` for non-Owners, disabled email
// admission, invalid emails, or already-held emails; or committing a local User
// or consuming `request_id` when the directory refuses.
#[tokio::test]
async fn invite_prechecks_before_http_and_rolls_back_on_directory_refusal() {
    let f = PeopleFixture::new().await;
    let server = MockServer::start().await;
    let workflow = f.workflow(Some(&server));
    let existing = f.invite_email("held@example.test").await;
    let before = f.snapshot().await;

    for (label, actor, email, mode) in [
        (
            "denied",
            &f.member,
            "ada@example.test",
            InviteMode::IdentityProvider,
        ),
        (
            "admission_off",
            &f.owner,
            "ada@example.test",
            InviteMode::None,
        ),
        (
            "invalid",
            &f.owner,
            "not-an-email",
            InviteMode::IdentityProvider,
        ),
        (
            "held",
            &f.owner,
            " HELD@example.test ",
            InviteMode::IdentityProvider,
        ),
    ] {
        let err = workflow
            .invite(&context(actor), &RequestId::generate(), email, mode)
            .await
            .unwrap_err();
        assert_invite_denial(&err, label, existing.user_id());
    }
    assert!(server.received_requests().await.unwrap().is_empty());
    assert_eq!(f.snapshot().await, before);

    let req_id = RequestId::generate();
    for (status, check) in [
        (429, PeopleError::DirectoryRateLimited),
        (400, PeopleError::DirectoryInvalidInput),
        (409, PeopleError::DirectoryConflict),
        (401, PeopleError::DirectoryUnavailable),
        (503, PeopleError::DirectoryUnavailable),
    ] {
        server.reset().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(status))
            .expect(1)
            .mount(&server)
            .await;
        let err = workflow
            .invite(
                &context(&f.owner),
                &req_id,
                " Ada@Example.test ",
                InviteMode::IdentityProvider,
            )
            .await
            .unwrap_err();
        assert_eq!(
            std::mem::discriminant(&err),
            std::mem::discriminant(&check),
            "status {status}: {err:?}"
        );
        assert_eq!(f.snapshot().await, before);
    }

    server.reset().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;
    let created = workflow
        .invite(
            &context(&f.owner),
            &req_id,
            " Ada@Example.test ",
            InviteMode::IdentityProvider,
        )
        .await
        .unwrap()
        .member;
    assert_single_directory_request(
        &server,
        &req_id.to_string(),
        &serde_json::json!({ "action": "invite", "email": "Ada@Example.test" }),
    )
    .await;
    assert_eq!(created.profile.email.as_deref(), Some("Ada@Example.test"));
}

fn assert_resend_denial(err: &PeopleError, expected: &str) {
    match expected {
        "denied" => assert_eq!(
            err.workspace_refusal(),
            Some(AuthorityRefusal::PermissionDenied)
        ),
        "absent" => assert!(
            matches!(
                err,
                PeopleError::Administration(crate::Error::Workspace(
                    WorkspaceError::OrganizationMembershipNotFound
                ))
            ),
            "{err:?}"
        ),
        "disabled" => assert!(
            matches!(
                err,
                PeopleError::Administration(crate::Error::Workspace(
                    WorkspaceError::MemberTargetNotEnabled
                ))
            ),
            "{err:?}"
        ),
        "joined" => assert!(matches!(err, PeopleError::NotPendingInvitation), "{err:?}"),
        other => panic!("unexpected label: {other}"),
    }
}

// Catches: `resend_invitation` running without `[auth.directory]`, calling the
// hook for non-Owners or non-pending members, consuming `request_id` on hook
// failure, or allowing `request_id` replay after a successful resend.
#[tokio::test]
async fn resend_invitation_prechecks_and_prevents_replay() {
    let f = PeopleFixture::new().await;
    let invited = f.invite_email("pending@example.test").await;
    let without_hook = f.workflow(None);
    assert_eq!(
        without_hook
            .resend_invitation(&f.member, invited.user_id(), &RequestId::generate())
            .await
            .unwrap_err()
            .workspace_refusal(),
        Some(AuthorityRefusal::PermissionDenied)
    );
    assert!(matches!(
        without_hook
            .resend_invitation(&f.owner, invited.user_id(), &RequestId::generate())
            .await,
        Err(PeopleError::ResendInvitationOff)
    ));

    let disabled = f.invite_email("disabled@example.test").await;
    f.disable(disabled.user_id()).await;
    let joined = f
        .provision_oidc("https://idp.example.test", "sub-joined", "joined@x.test")
        .await;
    let before = f.snapshot().await;

    let server = MockServer::start().await;
    let workflow = f.workflow(Some(&server));
    let absent = UserId::parse("absent-member").unwrap();
    for (label, actor, target) in [
        ("denied", &f.member, invited.user_id()),
        ("absent", &f.owner, &absent),
        ("disabled", &f.owner, disabled.user_id()),
        ("joined", &f.owner, &joined),
    ] {
        let err = workflow
            .resend_invitation(actor, target, &RequestId::generate())
            .await
            .unwrap_err();
        assert_resend_denial(&err, label);
    }
    assert!(server.received_requests().await.unwrap().is_empty());
    assert_eq!(f.snapshot().await, before);

    let resend_id = RequestId::generate();
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(409))
        .expect(1)
        .mount(&server)
        .await;
    assert!(matches!(
        workflow
            .resend_invitation(&f.owner, invited.user_id(), &resend_id)
            .await,
        Err(PeopleError::DirectoryConflict)
    ));
    assert_eq!(f.snapshot().await, before);

    server.reset().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;
    workflow
        .resend_invitation(&f.owner, invited.user_id(), &resend_id)
        .await
        .unwrap();
    assert_single_directory_request(
        &server,
        &resend_id.to_string(),
        &serde_json::json!({ "action": "resend", "email": "pending@example.test" }),
    )
    .await;

    server.reset().await;
    assert!(matches!(
        workflow
            .resend_invitation(&f.owner, invited.user_id(), &resend_id)
            .await,
        Err(PeopleError::Administration(crate::Error::Workspace(
            WorkspaceError::RequestAlreadyApplied
        )))
    ));
    assert!(server.received_requests().await.unwrap().is_empty());
}

fn assert_remove_denial(err: &PeopleError, expected: &str) {
    match expected {
        "denied" => assert_eq!(
            err.workspace_refusal(),
            Some(AuthorityRefusal::PermissionDenied)
        ),
        "absent" => assert!(
            matches!(
                err,
                PeopleError::Administration(crate::Error::Workspace(
                    WorkspaceError::OrganizationMembershipNotFound
                ))
            ),
            "{err:?}"
        ),
        "etag" => assert!(
            matches!(
                err,
                PeopleError::Administration(crate::Error::Workspace(
                    WorkspaceError::OrganizationAuthorityConflict
                ))
            ),
            "{err:?}"
        ),
        "last_owner" => assert!(
            matches!(
                err,
                PeopleError::Administration(crate::Error::Workspace(
                    WorkspaceError::LastOrganizationOwner
                ))
            ),
            "{err:?}"
        ),
        "transfer_required" => assert!(
            matches!(
                err,
                PeopleError::Administration(crate::Error::Workspace(
                    WorkspaceError::OwnerTransferRequired
                ))
            ),
            "{err:?}"
        ),
        "target_disabled" => assert!(
            matches!(
                err,
                PeopleError::Administration(crate::Error::Workspace(
                    WorkspaceError::OwnerTargetNotEnabled
                ))
            ),
            "{err:?}"
        ),
        other => panic!("unexpected label: {other}"),
    }
}

// Catches: `remove` calling `[auth.directory]` before read-snapshot prechecks
// or removing a local member when the hook refuses.
#[tokio::test]
async fn remove_prechecks_in_read_snapshot_and_aborts_on_hook_refusal() {
    let f = PeopleFixture::new().await;
    let oidc_id = f
        .provision_oidc("https://idp.example.test", "sub-oidc", "oidc@example.test")
        .await;
    f.make_sole_workspace_owner(&oidc_id).await;
    let disabled_transfer = f
        .provision_saml("disabled-transfer", "disabled@example.test")
        .await;
    f.disable(&disabled_transfer).await;
    let before = f.snapshot().await;

    let server = MockServer::start().await;
    let workflow = f.workflow(Some(&server));
    let absent = UserId::parse("absent-member").unwrap();
    let v1 = super::AT_FIRST_VERSION;
    for (label, actor, target, etag, transfer) in [
        ("denied", &f.member, &oidc_id, v1, None),
        ("absent", &f.owner, &absent, v1, None),
        (
            "etag",
            &f.owner,
            &oidc_id,
            super::at_version(99),
            Some(f.owner.user_id()),
        ),
        ("last_owner", &f.owner, f.owner.user_id(), v1, None),
        ("transfer_required", &f.owner, &oidc_id, v1, None),
        (
            "target_disabled",
            &f.owner,
            &oidc_id,
            v1,
            Some(&disabled_transfer),
        ),
    ] {
        let err = workflow
            .remove(&context(actor), target, &etag, transfer)
            .await
            .unwrap_err();
        assert_remove_denial(&err, label);
    }
    assert!(server.received_requests().await.unwrap().is_empty());
    assert_eq!(f.snapshot().await, before);

    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(429))
        .expect(1)
        .mount(&server)
        .await;
    assert!(matches!(
        workflow
            .remove(&context(&f.owner), &oidc_id, &v1, Some(f.owner.user_id()))
            .await,
        Err(PeopleError::DirectoryRateLimited)
    ));
    assert_eq!(f.snapshot().await, before);
}

// Catches: `remove` omitting `email`, `idp_iss`/`idp_sub`, or `name_id` when
// synchronizing invited, OIDC, and SAML members.
#[tokio::test]
async fn remove_sends_upstream_identifiers_for_each_identity_kind() {
    let f = PeopleFixture::new().await;
    let invited = f.invite_email("invited@example.test").await;
    let oidc_id = f
        .provision_oidc("https://idp.example.test", "sub-oidc", "oidc@example.test")
        .await;
    f.make_sole_workspace_owner(&oidc_id).await;
    let saml_id = f
        .provision_saml("saml-name@example.test", "saml@example.test")
        .await;

    let server = MockServer::start().await;
    let workflow = f.workflow(Some(&server));
    for (target, transfer, expected_key, expected_payload) in [
        (
            invited.user_id().clone(),
            None,
            format!("remove:{}:1", invited.user_id()),
            serde_json::json!({ "action": "remove", "email": "invited@example.test" }),
        ),
        (
            oidc_id.clone(),
            Some(f.owner.user_id()),
            format!("remove:{oidc_id}:1"),
            serde_json::json!({
                "action": "remove",
                "email": "oidc@example.test",
                "idp_iss": "https://idp.example.test",
                "idp_sub": "sub-oidc",
            }),
        ),
        (
            saml_id.clone(),
            None,
            format!("remove:{saml_id}:1"),
            serde_json::json!({
                "action": "remove",
                "email": "saml@example.test",
                "name_id": "saml-name@example.test",
            }),
        ),
    ] {
        server.reset().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;
        workflow
            .remove(
                &context(&f.owner),
                &target,
                &super::AT_FIRST_VERSION,
                transfer,
            )
            .await
            .unwrap();
        assert_single_directory_request(&server, &expected_key, &expected_payload).await;
    }
}

#[test]
fn directory_token_accepts_nonempty_visible_ascii_up_to_16_kib_and_redacts_debug() {
    for valid in ["x", "short-dir-token", TOKEN, &"x".repeat(16 * 1024)] {
        let token = DirectoryToken::new(Zeroizing::new(valid.to_owned())).expect("valid token");
        assert_eq!(token.expose(), valid);
        assert_eq!(format!("{token:?}"), "<redacted>");
    }
    for bad in [
        "",
        " ",
        "two words",
        "line\nbreak",
        "\x00",
        "caf\u{e9}",
        &"x".repeat(16 * 1024 + 1),
    ] {
        assert_eq!(
            DirectoryToken::new(Zeroizing::new(bad.to_owned())).unwrap_err(),
            coral_credentials::BearerTokenError::InvalidFormat,
            "{bad:.16}"
        );
    }
}

async fn seed_directory_identifiers(
    database: &Database,
    entries: &[(&UserId, coral_auth::DirectoryIdentifierKind, &str)],
) {
    let mut tx = database.begin().await.unwrap();
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    for (user_id, kind, value) in entries {
        UserDirectory::set_directory_identifier_in_transaction(&mut tx, user_id, *kind, value, NOW)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
}

async fn read_directory_identifiers(
    database: &Database,
    user_id: &UserId,
) -> coral_auth::StoredDirectoryIdentifiers {
    let mut tx = database.begin_read_snapshot().await.unwrap();
    let retained = UserDirectory::directory_identifiers_in_transaction(&mut tx, user_id)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    retained
}

async fn assert_active_directory_removal_refused(
    lifecycle: &AccessLifecycleModule,
    workflow: &OrganizationPeopleWorkflow,
    owner: &AuthenticatedUser,
    target: &UserId,
) {
    let err = lifecycle
        .remove_organization_member(&context(owner), target, &IfMatch::any(), None)
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::Error::Workspace(WorkspaceError::DirectoryManagedUserActive)
        ),
        "{target}: {err:?}"
    );
    assert!(err.database_error().is_none() && err.workspace_refusal().is_none());
    assert!(matches!(
        err.into_database_error().unwrap_err(),
        crate::Error::Workspace(WorkspaceError::DirectoryManagedUserActive)
    ));

    let people_err = workflow
        .remove(&context(owner), target, &IfMatch::any(), None)
        .await
        .unwrap_err();
    assert!(
        matches!(
            people_err,
            PeopleError::Administration(crate::Error::Workspace(
                WorkspaceError::DirectoryManagedUserActive
            ))
        ),
        "{target}: {people_err:?}"
    );
    assert!(people_err.database_error().is_none() && people_err.workspace_refusal().is_none());
    assert!(matches!(
        people_err.into_database_error().unwrap_err(),
        PeopleError::Administration(crate::Error::Workspace(
            WorkspaceError::DirectoryManagedUserActive
        ))
    ));
}

async fn suspend_user(database: &Database, user_id: &UserId) -> Version {
    let mut tx = database.begin().await.unwrap();
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    let sync = OrganizationModule::set_upstream_disabled_in_transaction(
        &mut tx,
        user_id,
        true,
        NOW,
        &trace(),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    sync.version
}

async fn setup_directory_removal_users(fixture: &PeopleFixture) -> (UserId, UserId, UserId) {
    use coral_auth::DirectoryIdentifierKind;

    let dir_uname = fixture
        .provision_oidc("https://idp.test", "sub-dir-1", "dir1@example.test")
        .await;
    let dir_ext = fixture
        .provision_oidc("https://idp.test", "sub-dir-2", "dir2@example.test")
        .await;
    let plain = fixture
        .provision_oidc("https://idp.test", "sub-plain", "plain@example.test")
        .await;
    seed_directory_identifiers(
        &fixture.database,
        &[
            (
                &dir_uname,
                DirectoryIdentifierKind::UserName,
                "Ada@Corp.Example",
            ),
            (&dir_uname, DirectoryIdentifierKind::ExternalId, "ext-ada-1"),
            (&dir_ext, DirectoryIdentifierKind::ExternalId, "ext-grace-2"),
        ],
    )
    .await;
    (dir_uname, dir_ext, plain)
}

async fn assert_suspended_removal_with_transfer(
    fixture: &PeopleFixture,
    lifecycle: &AccessLifecycleModule,
    target: &UserId,
    owned_ws: &coral_workspace::WorkspaceId,
) {
    let suspended_version = suspend_user(&fixture.database, target).await;
    assert!(matches!(
        lifecycle
            .remove_organization_member(
                &context(&fixture.owner),
                target,
                &IfMatch::version(suspended_version),
                None,
            )
            .await,
        Err(crate::Error::Workspace(
            WorkspaceError::OwnerTransferRequired
        ))
    ));
    lifecycle
        .remove_organization_member(
            &context(&fixture.owner),
            target,
            &IfMatch::version(suspended_version),
            Some(fixture.owner.user_id()),
        )
        .await
        .unwrap();
    assert_eq!(
        fixture
            .workspaces
            .inspect_membership(&fixture.owner, owned_ws, fixture.owner.user_id())
            .await
            .unwrap()
            .0
            .role(),
        WorkspaceRole::Owner
    );
}

// Catches: AccessLifecycleModule or OrganizationPeopleWorkflow allowing Owner
// removal of an active Directory-managed User while DirectoryProvisioning is
// Configured, invoking the outbound directory hook on refusal, mutating state
// on refusal, dropping user_identifiers on post-suspension removal, breaking
// error inspection helpers, or keeping locks stuck when Unconfigured.
#[tokio::test]
async fn active_directory_managed_removal_is_refused_until_suspended_and_preserves_identifiers() {
    use coral_workspace::DirectoryProvisioning;

    let fixture = PeopleFixture::new().await;
    let (dir_uname, dir_ext, plain) = setup_directory_removal_users(&fixture).await;

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&server)
        .await;
    let lifecycle =
        AccessLifecycleModule::new(fixture.database.clone(), fixture.workspaces.clone())
            .with_directory_provisioning(DirectoryProvisioning::Configured);
    assert_eq!(
        lifecycle.directory_provisioning(),
        DirectoryProvisioning::Configured
    );
    let workflow = fixture
        .workflow(Some(&server))
        .with_directory_provisioning(DirectoryProvisioning::Configured);
    let dir_actor =
        AuthenticatedUser::organization_member(dir_uname.clone(), OrganizationRole::Member);
    let owned_ws = fixture
        .workspaces
        .create(
            &context(&dir_actor),
            WorkspaceDisplayName::parse("Directory Owned").unwrap(),
        )
        .await
        .unwrap();

    let snapshot_before = fixture.snapshot().await;
    let events_before = fixture
        .organization
        .list_lifecycle_events(&fixture.owner)
        .await
        .unwrap()
        .len();
    for target in [&dir_uname, &dir_ext] {
        assert_active_directory_removal_refused(&lifecycle, &workflow, &fixture.owner, target)
            .await;
    }
    assert_eq!(fixture.snapshot().await, snapshot_before);
    assert_eq!(
        fixture
            .organization
            .list_lifecycle_events(&fixture.owner)
            .await
            .unwrap()
            .len(),
        events_before
    );
    server.verify().await;

    // Non-managed User can be removed while Configured.
    lifecycle
        .remove_organization_member(&context(&fixture.owner), &plain, &IfMatch::any(), None)
        .await
        .unwrap();

    // Once suspended, sole Workspace Owner requires transfer then removes cleanly, preserving identifiers.
    assert_suspended_removal_with_transfer(&fixture, &lifecycle, &dir_uname, owned_ws.id()).await;
    let retained = read_directory_identifiers(&fixture.database, &dir_uname).await;
    assert_eq!(
        (
            retained.user_name.as_deref(),
            retained.external_id.as_deref()
        ),
        (Some("Ada@Corp.Example"), Some("ext-ada-1"))
    );

    // Explicit switch-off restores removal of active Users with retained Directory identifiers.
    fixture
        .workflow(None)
        .remove(&context(&fixture.owner), &dir_ext, &IfMatch::any(), None)
        .await
        .unwrap();
    assert_eq!(
        read_directory_identifiers(&fixture.database, &dir_ext)
            .await
            .external_id
            .as_deref(),
        Some("ext-grace-2")
    );
}
