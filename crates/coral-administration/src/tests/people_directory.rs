use std::sync::Arc;
use std::time::Duration;

use crate::{AccessLifecycleModule, DirectoryHook, OrganizationPeopleWorkflow, PeopleError};
use coral_auth::{LoginProvisioning, UserDirectory, VerifiedLogin};
use coral_db::{Database, UnixNanos, Version};
use coral_outbound::{Configured, DestinationPolicy, EndpointUrl, NetworkAccess};
use coral_test_support::{TestDatabase, provision_user};
use coral_workspace::{
    AuthenticatedUser, AuthorityRefusal, ChangeContext, EmailAdmission, IfMatch,
    OrganizationModule, OrganizationRole, RequestId, TraceId, UserId, VerifiedUserProfile,
    WorkspaceDisplayName, WorkspaceModule, WorkspaceRole,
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
    DirectoryHook::new(policy, endpoint, Arc::new(Zeroizing::new(TOKEN.to_owned()))).unwrap()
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
        let test_db = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let database = test_db.database();
        let owner = provision_user(database.clone(), "user:owner", OrganizationRole::Owner).await;
        let member =
            provision_user(database.clone(), "user:member", OrganizationRole::Member).await;
        Self {
            _test_db: test_db,
            organization: OrganizationModule::new(database.clone()),
            workspaces: WorkspaceModule::new(database.clone()),
            user_directory: UserDirectory::new(database.clone()),
            database,
            owner,
            member,
        }
    }

    fn workflow(&self, directory: Option<&MockServer>) -> OrganizationPeopleWorkflow {
        OrganizationPeopleWorkflow::new(
            self.database.clone(),
            self.organization.clone(),
            self.workspaces.clone(),
            self.user_directory.clone(),
            AccessLifecycleModule::new(self.database.clone(), self.workspaces.clone()),
            directory.map(|server| hook(&format!("{}/v1/directory", server.uri()))),
        )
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
        self.organization
            .set_enabled(&context(&self.owner), target, &IfMatch::any(), false)
            .await
            .unwrap();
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
    database: Arc<Database>,
    workspaces: WorkspaceModule,
    user_directory: UserDirectory,
    owner: AuthenticatedUser,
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

    let paused_workflow = OrganizationPeopleWorkflow::new(
        database.clone(),
        OrganizationModule::new(database.clone()),
        workspaces.clone(),
        user_directory.clone(),
        AccessLifecycleModule::new(database, workspaces),
        Some(hook(&paused_url)),
    );
    let remove_owner = owner.clone();
    let removal = tokio::spawn(async move {
        paused_workflow
            .remove(&context(&remove_owner), &target_id, &target_etag, None)
            .await
    });

    entered.notified().await;
    let concurrent_req = RequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap();
    let concurrent_write = tokio::time::timeout(
        Duration::from_secs(2),
        user_directory.create_from_email(
            &context(&owner),
            &concurrent_req,
            "concurrent@example.test",
            EmailAdmission::On,
        ),
    )
    .await
    .expect("database write must not block while directory HTTP request is in flight")
    .unwrap();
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
    ] {
        assert!(own.database_error().is_none());
        assert!(own.workspace_refusal().is_none());
        let _ = own.into_database_error().unwrap_err();
    }
}

// Catches: `OrganizationPeopleWorkflow::remove` holding a database write lock
// while the outbound directory HTTP call is in flight, or failing across SQLite
// and PostgreSQL when synchronizing invite, resend, and remove.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn people_workflow_holds_no_write_lock_across_http_on_sqlite_and_postgres() {
    let test_db = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = test_db.database();
    let owner = provision_user(database.clone(), "user:owner", OrganizationRole::Owner).await;
    let workspaces = WorkspaceModule::new(database.clone());
    let user_directory = UserDirectory::new(database.clone());

    let server = MockServer::start().await;
    let workflow = OrganizationPeopleWorkflow::new(
        database.clone(),
        OrganizationModule::new(database.clone()),
        workspaces.clone(),
        user_directory.clone(),
        AccessLifecycleModule::new(database.clone(), workspaces.clone()),
        Some(hook(&format!("{}/v1/directory", server.uri()))),
    );

    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(2)
        .mount(&server)
        .await;
    let invite_req = RequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap();
    let invited = workflow
        .invite(
            &context(&owner),
            &invite_req,
            "ada@example.test",
            EmailAdmission::On,
        )
        .await
        .unwrap();
    let invited_actor = AuthenticatedUser::organization_member(
        invited.membership.user_id().clone(),
        OrganizationRole::Member,
    );
    let workspace = workspaces
        .create(
            &context(&owner),
            WorkspaceDisplayName::parse("Engineering").unwrap(),
        )
        .await
        .unwrap();
    workspaces
        .set_membership(
            &context(&owner),
            workspace.id(),
            &invited_actor,
            WorkspaceRole::Member,
        )
        .await
        .unwrap();
    let resend_req = RequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap();
    workflow
        .resend_invitation(&context(&owner), invited.membership.user_id(), &resend_req)
        .await
        .unwrap();
    server.verify().await;

    assert_remove_holds_no_write_lock_across_http(
        database,
        workspaces,
        user_directory.clone(),
        owner.clone(),
        invited.membership.user_id().clone(),
        IfMatch::version(invited.membership.version()),
    )
    .await;

    let remaining = user_directory
        .list_organization_memberships(&owner)
        .await
        .unwrap();
    assert!(
        !remaining
            .iter()
            .any(|m| m.membership.user_id() == invited.membership.user_id())
    );
}

// Catches: `invite` calling `[auth.directory]` for non-Owners, disabled email
// admission, invalid emails, or already-held emails; or committing a local User
// or consuming `request_id` when the directory refuses.
#[tokio::test]
async fn invite_prechecks_before_http_and_rolls_back_on_directory_refusal() {
    let f = PeopleFixture::new().await;
    let server = MockServer::start().await;
    let workflow = f.workflow(Some(&server));
    let _existing = f.invite_email("held@example.test").await;

    for (actor, email, admission) in [
        (&f.member, "ada@example.test", EmailAdmission::On),
        (&f.owner, "ada@example.test", EmailAdmission::Off),
        (&f.owner, "not-an-email", EmailAdmission::On),
        (&f.owner, " HELD@example.test ", EmailAdmission::On),
    ] {
        let _ = workflow
            .invite(&context(actor), &RequestId::generate(), email, admission)
            .await
            .unwrap_err();
    }
    assert!(server.received_requests().await.unwrap().is_empty());
    let before = f
        .user_directory
        .list_organization_memberships(&f.owner)
        .await
        .unwrap()
        .len();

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
                EmailAdmission::On,
            )
            .await
            .unwrap_err();
        assert_eq!(
            std::mem::discriminant(&err),
            std::mem::discriminant(&check),
            "status {status}: {err:?}"
        );
        assert_eq!(
            f.user_directory
                .list_organization_memberships(&f.owner)
                .await
                .unwrap()
                .len(),
            before
        );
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
            EmailAdmission::On,
        )
        .await
        .unwrap();
    assert_single_directory_request(
        &server,
        &req_id.to_string(),
        &serde_json::json!({ "action": "invite", "email": "Ada@Example.test" }),
    )
    .await;
    assert_eq!(created.profile.email.as_deref(), Some("Ada@Example.test"));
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
            .resend_invitation(
                &context(&f.member),
                invited.user_id(),
                &RequestId::generate()
            )
            .await
            .unwrap_err()
            .workspace_refusal(),
        Some(AuthorityRefusal::PermissionDenied)
    );
    assert!(matches!(
        without_hook
            .resend_invitation(
                &context(&f.owner),
                invited.user_id(),
                &RequestId::generate()
            )
            .await,
        Err(PeopleError::ResendInvitationOff)
    ));

    let disabled = f.invite_email("disabled@example.test").await;
    f.disable(disabled.user_id()).await;
    let joined = f
        .provision_oidc("https://idp.example.test", "sub-joined", "joined@x.test")
        .await;

    let server = MockServer::start().await;
    let workflow = f.workflow(Some(&server));
    let absent = UserId::parse("absent-member").unwrap();
    for (actor, target) in [
        (&f.member, invited.user_id()),
        (&f.owner, &absent),
        (&f.owner, disabled.user_id()),
        (&f.owner, &joined),
    ] {
        let _ = workflow
            .resend_invitation(&context(actor), target, &RequestId::generate())
            .await
            .unwrap_err();
    }
    assert!(server.received_requests().await.unwrap().is_empty());

    let resend_id = RequestId::generate();
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(409))
        .expect(1)
        .mount(&server)
        .await;
    assert!(matches!(
        workflow
            .resend_invitation(&context(&f.owner), invited.user_id(), &resend_id)
            .await,
        Err(PeopleError::DirectoryConflict)
    ));

    server.reset().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;
    workflow
        .resend_invitation(&context(&f.owner), invited.user_id(), &resend_id)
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
            .resend_invitation(&context(&f.owner), invited.user_id(), &resend_id)
            .await,
        Err(PeopleError::Administration(crate::Error::Workspace(
            coral_workspace::Error::RequestAlreadyApplied
        )))
    ));
    assert!(server.received_requests().await.unwrap().is_empty());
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

    let server = MockServer::start().await;
    let workflow = f.workflow(Some(&server));
    let absent = UserId::parse("absent-member").unwrap();
    let v1 = super::AT_FIRST_VERSION;
    for (actor, target, etag, transfer) in [
        (&f.member, &oidc_id, v1, None),
        (&f.owner, &absent, v1, None),
        (
            &f.owner,
            &oidc_id,
            super::at_version(99),
            Some(f.owner.user_id()),
        ),
        (&f.owner, f.owner.user_id(), v1, None),
        (&f.owner, &oidc_id, v1, None),
        (&f.owner, &oidc_id, v1, Some(&disabled_transfer)),
    ] {
        let _ = workflow
            .remove(&context(actor), target, &etag, transfer)
            .await
            .unwrap_err();
    }
    assert!(server.received_requests().await.unwrap().is_empty());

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
    assert!(
        f.user_directory
            .list_organization_memberships(&f.owner)
            .await
            .unwrap()
            .iter()
            .any(|m| m.membership.user_id() == &oidc_id && m.membership.version() == Version::FIRST)
    );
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
