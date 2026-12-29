//! A shared Account or an Agent's whose Credential Fields a Secret Store holds.
use coral_db::UnixNanos;
use std::collections::BTreeMap;
use std::sync::Arc;

use coral_credentials::{CredentialField, CredentialValues, Secret, SecretReference};
use coral_secret_store::{Error as StoreError, SecretStores};
use coral_test_support::InMemorySecretStore;
use coral_workspace::{
    AuthenticatedUser, ChangeContext, IfMatch, OrganizationRole, RequestId, WorkspaceDisplayName,
    WorkspaceId, WorkspaceModule, WorkspaceRole,
};

use super::{
    AccountModule, AccountScope, AccountView, AuthorizationId, AuthorizationState,
    CredentialEvidence, ProviderAccountId,
};
use crate::account_tests::{CREDENTIAL_REQUIRED_OPENAPI, authorization_request};
use crate::tests::{accounts_for, change_context, organization_user, test_modules};
use crate::{Error, ProviderId, ProviderModule};

const PATH: &str = "team/forecast";
const TYPED: &str = "typed-canary";

struct Shared {
    db: coral_test_support::TestDatabase,
    workspaces: WorkspaceModule,
    providers: ProviderModule,
    accounts: AccountModule,
    store: Arc<InMemorySecretStore>,
    _vault: tempfile::TempDir,
    /// An Organization Owner and the Workspace's designated Owner.
    owner: ChangeContext,
    member: AuthenticatedUser,
    workspace: WorkspaceId,
    provider: ProviderId,
    account: ProviderAccountId,
}

/// A connected `fixed` Account with one typed field, in a Workspace granted the
/// `team` store. Config also defines `ungranted`.
async fn shared() -> Shared {
    let (db, workspaces, providers) = test_modules().await;
    let owner = change_context(
        organization_user(db.database(), "user:owner", OrganizationRole::Owner).await,
        10,
        'a',
    );
    let member = organization_user(db.database(), "user:member", OrganizationRole::Member).await;
    let workspace = workspaces
        .create(&owner, WorkspaceDisplayName::parse("Stores").unwrap())
        .await
        .unwrap();
    workspaces
        .set_membership(&owner, workspace.id(), &member, WorkspaceRole::Member)
        .await
        .unwrap();
    workspaces
        .grant_secret_store(&owner, &RequestId::generate(), workspace.id(), "team")
        .await
        .unwrap();
    let store = Arc::new(InMemorySecretStore::new());
    store.set(PATH, "token", "stored-canary");
    let vault = tempfile::tempdir().unwrap();
    let accounts = accounts_for(&providers, vault.path()).with_secret_stores(
        coral_test_support::secret_stores([
            ("team", Arc::clone(&store) as _),
            ("ungranted", Arc::clone(&store) as _),
        ]),
    );
    let provider = providers
        .publish_shared_fixture(
            &owner,
            workspace.id(),
            crate::OpenApiDocument::parse(CREDENTIAL_REQUIRED_OPENAPI).unwrap(),
            "shared",
            &accounts,
            CredentialValues::token(Secret::new(TYPED.into()).unwrap()),
        )
        .await
        .unwrap();
    let account = accounts
        .get_account(&owner, workspace.id(), provider.id(), &AccountScope::Shared)
        .await
        .unwrap()
        .account
        .unwrap()
        .id;
    Shared {
        db,
        workspaces,
        providers,
        accounts,
        store,
        _vault: vault,
        owner,
        member,
        workspace: workspace.id().clone(),
        provider: provider.id().clone(),
        account,
    }
}

fn reference(store: &str, path: &str, key: &str) -> BTreeMap<String, CredentialField> {
    BTreeMap::from([(
        CredentialValues::TOKEN.to_owned(),
        CredentialField::Reference(
            SecretReference::new(store.into(), path.into(), Some(key.into())).unwrap(),
        ),
    )])
}

impl Shared {
    async fn start(&self) -> AuthorizationId {
        self.accounts
            .start_reconnect(
                &self.owner,
                &self.workspace,
                &self.provider,
                self.account,
                authorization_request(),
                None,
            )
            .await
            .unwrap()
            .id
    }

    async fn save(&self, fields: BTreeMap<String, CredentialField>) -> Result<(), Error> {
        let id = self.start().await;
        let saved = self
            .accounts
            .submit_fields(&self.owner, &self.workspace, id, fields)
            .await?;
        assert_eq!(saved.state, AuthorizationState::Succeeded);
        Ok(())
    }

    /// Submits fields Coral refuses, and checks the refusal left the
    /// Authorization open for another try.
    async fn refuse(&self, fields: BTreeMap<String, CredentialField>) -> Error {
        let id = self.start().await;
        let error = self
            .accounts
            .submit_fields(&self.owner, &self.workspace, id, fields)
            .await
            .expect_err("Coral refuses these fields");
        let after = self
            .accounts
            .get_authorization(&self.owner, &self.workspace, id)
            .await
            .unwrap();
        assert_eq!(after.state, AuthorizationState::Pending, "{error}");
        error
    }

    /// The Owner's evidence for the `shared` Provider.
    async fn evidence(&self) -> CredentialEvidence {
        self.evidence_as(
            "shared",
            &crate::setup_tests::user_principal(self.owner.actor()),
        )
        .await
        .unwrap()
    }

    /// Evidence that `principal` may call the Provider published as `namespace`.
    async fn evidence_as(
        &self,
        namespace: &str,
        principal: &coral_workspace::Principal,
    ) -> Result<CredentialEvidence, Error> {
        crate::setup_tests::credential_evidence(
            &self.db.database(),
            &self.workspace,
            namespace,
            "getPrivateForecast",
            principal,
        )
        .await
    }

    /// The `shared` Provider's token, as a dispatch reads it.
    async fn read(&self, evidence: &CredentialEvidence) -> Result<String, Error> {
        self.credentials(&self.provider, evidence)
            .await
            .map(|values| {
                values
                    .get(CredentialValues::TOKEN)
                    .unwrap()
                    .expose()
                    .to_owned()
            })
    }

    /// Every Credential Field of `provider`, as a dispatch reads them.
    async fn credentials(
        &self,
        provider: &ProviderId,
        evidence: &CredentialEvidence,
    ) -> Result<CredentialValues, Error> {
        self.accounts
            .credentials(&self.workspace, provider, evidence, UnixNanos::new(20))
            .await
    }

    async fn view(&self) -> AccountView {
        self.accounts
            .get_account(
                &self.owner,
                &self.workspace,
                &self.provider,
                &AccountScope::Shared,
            )
            .await
            .unwrap()
    }
}

// Catches: a value Coral keeps instead of reading the store, so rotation has no
// effect, or a save that never checks the reference.
#[tokio::test]
async fn a_saved_reference_is_checked_once_and_read_again_for_each_dispatch() {
    let f = shared().await;
    let reads = f.store.reads();
    f.save(reference("team", PATH, "token")).await.unwrap();
    assert_eq!(
        f.store.reads(),
        reads + 1,
        "saving reads the reference once"
    );

    let evidence = f.evidence().await;
    assert_eq!(f.read(&evidence).await.unwrap(), "stored-canary");
    f.store.set(PATH, "token", "rotated-canary");
    assert_eq!(f.read(&evidence).await.unwrap(), "rotated-canary");
    assert_eq!(f.store.reads(), reads + 3);
}

// Catches: a save that passes without reading, an unhelpful cause, or a refusal
// that replaces the Account or ends the Authorization.
#[tokio::test]
async fn a_reference_that_fails_its_check_changes_nothing() {
    let f = shared().await;
    let before = f.view().await;
    let evidence = f.evidence().await;
    for failure in [
        StoreError::Unreachable,
        StoreError::PermissionDenied,
        StoreError::MalformedResponse,
    ] {
        f.store.fail_with(Some(failure));
        let error = f.refuse(reference("team", PATH, "token")).await;
        assert!(matches!(error, Error::SecretStoreRead(read) if read == failure));
    }
    f.store.fail_with(None);
    for (path, key, failure) in [
        ("team/missing", "token", StoreError::EntryNotFound),
        (PATH, "missing", StoreError::KeyNotFound),
    ] {
        let error = f.refuse(reference("team", path, key)).await;
        assert!(matches!(error, Error::SecretStoreRead(read) if read == failure));
    }

    // The Workspace holds no grant for one, and config does not define the other.
    let reads = f.store.reads();
    for store in ["ungranted", "undefined"] {
        let error = f.refuse(reference(store, PATH, "token")).await;
        assert!(matches!(error, Error::SecretStoreNotGranted), "{store}");
    }
    assert_eq!(f.store.reads(), reads, "a refused store is never read");

    // Fields the method does not name are refused before any store is read.
    let named = |name: &str| {
        CredentialField::Reference(
            SecretReference::new(
                "team".into(),
                format!("{PATH}/{name}"),
                Some("token".into()),
            )
            .unwrap(),
        )
    };
    for fields in [
        BTreeMap::from([("other".to_owned(), named("other"))]),
        BTreeMap::from([
            (CredentialValues::TOKEN.to_owned(), named("token")),
            ("other".to_owned(), named("other")),
        ]),
    ] {
        assert!(matches!(f.refuse(fields).await, Error::AccountInput));
    }
    assert_eq!(
        f.store.reads(),
        reads,
        "a field the method lacks is never read"
    );

    assert_eq!(f.view().await, before);
    assert_eq!(f.read(&evidence).await.unwrap(), TYPED);
}

// Catches: a failed Authorization that cannot try again after the Owner fixes it.
#[tokio::test]
async fn a_failed_check_leaves_the_authorization_open_for_another_try() {
    let f = shared().await;
    let id = f.start().await;
    assert!(matches!(
        f.accounts
            .submit_fields(
                &f.owner,
                &f.workspace,
                id,
                reference("team", "wrong", "token")
            )
            .await,
        Err(Error::SecretStoreRead(StoreError::EntryNotFound))
    ));
    let saved = f
        .accounts
        .submit_fields(&f.owner, &f.workspace, id, reference("team", PATH, "token"))
        .await
        .unwrap();
    assert_eq!(saved.state, AuthorizationState::Succeeded);
}

// Catches: a Coral failure that names the path, or a fallback to a field Coral can
// read, or a read during the preparation that runs before enforcement decides.
#[tokio::test]
async fn a_failed_read_fails_closed_without_naming_the_path() {
    let f = shared().await;
    f.save(reference("team", PATH, "token")).await.unwrap();
    let evidence = f.evidence().await;
    for failure in [
        StoreError::Unreachable,
        StoreError::EntryNotFound,
        StoreError::KeyNotFound,
        StoreError::PermissionDenied,
        StoreError::MalformedResponse,
    ] {
        f.store.fail_with(Some(failure));
        let error = f.read(&evidence).await.unwrap_err();
        assert!(matches!(error, Error::SecretStoreRead(read) if read == failure));
        assert!(!format!("{error} {error:?}").contains("team/"), "{error}");
    }
    f.store.fail_with(None);

    let reads = f.store.reads();
    f.accounts
        .prepare_dispatch(&f.workspace, &f.provider, &evidence, UnixNanos::new(20))
        .await
        .unwrap();
    assert_eq!(f.store.reads(), reads, "preparation never reads the store");
}

// Catches: a read the operator can't trace to its store, since the metric never
// names one, or a record that carries the path, the key or the value.
#[tokio::test]
async fn each_read_logs_its_store_and_never_its_path_or_value() {
    use tracing_subscriber::layer::SubscriberExt as _;

    // For the whole process: `set_default` misses a callsite another test's
    // thread registered first. No other test here asserts on logs.
    let exported = coral_telemetry::testing::ExportCapture::default();
    tracing::subscriber::set_global_default(
        tracing_subscriber::registry().with(exported.log_layer()),
    )
    .unwrap();
    let f = shared().await;
    f.store.set(PATH, "key-canary", "stored-canary");
    f.save(reference("team", PATH, "key-canary")).await.unwrap();
    let evidence = f.evidence().await;
    f.read(&evidence).await.unwrap();
    f.store.fail_with(Some(StoreError::PermissionDenied));
    f.read(&evidence).await.unwrap_err();

    let logs = exported.text();
    for expected in [
        "coral.secret_store.name",
        "\"team\"",
        "coral.secret_store.read_ms",
        "permission_denied",
    ] {
        assert!(logs.contains(expected), "{expected} in {logs}");
    }
    for secret in [PATH, "key-canary", "stored-canary"] {
        assert!(!logs.contains(secret), "{secret} in {logs}");
    }
}

// Catches: a revoked store still answering, which ADR 0036 forbids, or a removed
// grant reaching the store at all.
#[tokio::test]
async fn a_store_the_workspace_lost_is_never_read() {
    let f = shared().await;
    f.save(reference("team", PATH, "token")).await.unwrap();
    let evidence = f.evidence().await;
    f.workspaces
        .revoke_secret_store(&f.owner, &RequestId::generate(), &f.workspace, "team")
        .await
        .unwrap();
    let reads = f.store.reads();

    assert!(matches!(
        f.read(&evidence).await,
        Err(Error::AccountRequired)
    ));
    assert!(matches!(
        f.accounts
            .prepare_dispatch(&f.workspace, &f.provider, &evidence, UnixNanos::new(20))
            .await,
        Err(Error::AccountRequired)
    ));
    assert_eq!(f.store.reads(), reads);

    // A store config removed reads the same, from a deployment without it.
    f.workspaces
        .grant_secret_store(&f.owner, &RequestId::generate(), &f.workspace, "team")
        .await
        .unwrap();
    let without = f
        .accounts
        .clone()
        .with_secret_stores(SecretStores::default());
    assert!(matches!(
        without
            .credentials(&f.workspace, &f.provider, &evidence, UnixNanos::new(20))
            .await,
        Err(Error::AccountRequired)
    ));
    assert_eq!(f.store.reads(), reads);
}

// Catches: a changed reference that pending work could still use.
#[tokio::test]
async fn changing_a_reference_replaces_the_authorization() {
    let f = shared().await;
    f.save(reference("team", PATH, "token")).await.unwrap();
    let pending = f.evidence().await;
    f.store.set("team/other", "token", "other-canary");

    f.save(reference("team", "team/other", "token"))
        .await
        .unwrap();

    assert!(matches!(
        f.read(&pending).await,
        Err(Error::AccountRequired)
    ));
    assert_eq!(f.read(&f.evidence().await).await.unwrap(), "other-canary");
}

// Catches: a User, who could name a path holding another person's secret, setting
// a reference on their own Account, or an Account changed by the refusal.
#[tokio::test]
async fn a_users_own_account_refuses_a_reference() {
    let f = shared().await;
    let provider = crate::tests::publish_provider(
        &f.providers,
        &f.owner,
        &f.workspace,
        CREDENTIAL_REQUIRED_OPENAPI,
        "personal",
        crate::access::CredentialRoute::Caller,
    )
    .await;
    let context = change_context(f.member.clone(), 11, 'c');
    let started = f
        .accounts
        .start_user_authorization(
            &context,
            &f.workspace,
            provider.id(),
            authorization_request(),
            None,
        )
        .await
        .unwrap();
    let reads = f.store.reads();
    let before = f
        .accounts
        .get_account(&context, &f.workspace, provider.id(), &AccountScope::User)
        .await
        .unwrap();

    assert!(matches!(
        f.accounts
            .submit_fields(
                &context,
                &f.workspace,
                started.id,
                reference("team", PATH, "token")
            )
            .await,
        Err(Error::SecretReferenceNotAllowed)
    ));

    assert_eq!(f.store.reads(), reads);
    assert_eq!(
        f.accounts
            .get_account(&context, &f.workspace, provider.id(), &AccountScope::User)
            .await
            .unwrap(),
        before
    );
    assert_eq!(
        f.accounts
            .get_authorization(&context, &f.workspace, started.id)
            .await
            .unwrap()
            .state,
        AuthorizationState::Pending
    );
}

// Catches: OAuth taking a reference, whose refresh would have to write to the store.
#[tokio::test]
async fn an_oauth_account_refuses_a_reference() {
    let f = shared().await;
    let document = serde_json::json!({
        "openapi":"3.1.0", "info":{"title":"OAuth","version":"1"},
        "servers":[{"url":"https://oauth.example"}], "security":[{"oauth":["read"]}],
        "components":{"securitySchemes":{"oauth":{"type":"oauth2","flows":{"authorizationCode":{
            "authorizationUrl":"https://oauth.example/authorize",
            "tokenUrl":"https://oauth.example/token", "scopes":{"read":"Read"}
        }}}}},
        "paths":{"/data":{"get":{"operationId":"getData","responses":{"200":{"description":"Data"}}}}}
    });
    let provider = crate::tests::publish_provider(
        &f.providers,
        &f.owner,
        &f.workspace,
        &document.to_string(),
        "oauth",
        crate::access::CredentialRoute::Caller,
    )
    .await;
    let started = f
        .accounts
        .start_user_authorization(
            &f.owner,
            &f.workspace,
            provider.id(),
            authorization_request(),
            Some(
                super::OAuthClient::new(
                    "registered-client".into(),
                    "https://reef.example/callback".into(),
                )
                .unwrap(),
            ),
        )
        .await
        .unwrap();
    let reads = f.store.reads();
    let before = f
        .accounts
        .get_account(&f.owner, &f.workspace, provider.id(), &AccountScope::User)
        .await
        .unwrap();

    assert!(matches!(
        f.accounts
            .submit_fields(
                &f.owner,
                &f.workspace,
                started.id,
                reference("team", PATH, "token")
            )
            .await,
        Err(Error::AccountInput)
    ));
    assert_eq!(f.store.reads(), reads);
    assert_eq!(
        f.accounts
            .get_account(&f.owner, &f.workspace, provider.id(), &AccountScope::User)
            .await
            .unwrap(),
        before
    );
}

// Catches: a disconnect that keeps references, or Coral touching the store.
#[tokio::test]
async fn disconnecting_removes_the_reference_and_leaves_the_store_alone() {
    let f = shared().await;
    f.save(reference("team", PATH, "token")).await.unwrap();
    let evidence = f.evidence().await;
    let reads = f.store.reads();

    f.accounts
        .disconnect(&f.owner, &f.workspace, &f.provider, f.account)
        .await
        .unwrap();

    assert!(matches!(
        f.read(&evidence).await,
        Err(Error::AccountRequired)
    ));
    assert_eq!(f.store.reads(), reads, "cleanup never reaches the store");
    let probe = SecretReference::new("team".into(), PATH.into(), Some("token".into())).unwrap();
    assert_eq!(
        coral_secret_store::SecretStore::read(&*f.store, &probe)
            .await
            .unwrap()
            .expose(),
        "stored-canary"
    );
    let cleared =
        f.db.execute_fixture_sql(&format!(
            "UPDATE provider_accounts SET secret_references = NULL \
             WHERE id = '{}' AND secret_references IS NULL",
            f.account
        ))
        .await
        .unwrap();
    assert_eq!(cleared, 1, "the reference went with the Account's values");
}

/// A Setup in the `shared()` Workspace whose confirmed configuration sends `email`
/// and `api_token` as HTTP Basic, Jira's shape, and its configuration revision.
async fn basic_setup(f: &Shared) -> (crate::ProviderSetupId, i64) {
    let setup = f
        .providers
        .prepare_openapi_fixture(
            &f.owner,
            &f.workspace,
            crate::OpenApiDocument::parse(CREDENTIAL_REQUIRED_OPENAPI).unwrap(),
        )
        .await
        .unwrap();
    let review = f
        .providers
        .review_setup_configuration(f.owner.actor(), &f.workspace, setup.id())
        .await
        .unwrap();
    let mut configuration = review.confirmed.clone().unwrap();
    let field = |label: &str, sensitive| coral_catalog::CredentialField {
        label: label.into(),
        description: String::new(),
        sensitive,
    };
    configuration.credential_fields = BTreeMap::from([
        ("email".to_owned(), field("Email", false)),
        ("api_token".to_owned(), field("API token", true)),
    ]);
    configuration.authentication = Some(coral_catalog::AuthenticationConfiguration::BasicAuth {
        username: coral_catalog::CredentialSource::Field {
            field: "email".into(),
        },
        password: coral_catalog::CredentialSource::Field {
            field: "api_token".into(),
        },
    });
    let confirmed = f
        .providers
        .confirm_setup_configuration(
            &f.owner,
            &f.workspace,
            setup.id(),
            review.revision,
            configuration,
        )
        .await
        .unwrap();
    assert!(confirmed.errors.is_empty(), "{:?}", confirmed.errors);
    (setup.id().clone(), confirmed.revision)
}

/// A connected `fixed` Account in the `shared()` Workspace that sends `email` and
/// `api_token` as HTTP Basic.
async fn publish_basic(f: &Shared) -> (ProviderId, ProviderAccountId) {
    let (setup, revision) = basic_setup(f).await;
    let secret = |value: &str| Secret::new(value.into()).unwrap();
    let grant = f
        .accounts
        .authorize_setup(
            &f.owner,
            &f.workspace,
            &setup,
            revision,
            CredentialValues::new(BTreeMap::from([
                ("email".to_owned(), secret("typed@example.com")),
                ("api_token".to_owned(), secret("typed-token")),
            ]))
            .unwrap(),
        )
        .await
        .unwrap();
    let published = f
        .providers
        .publish_workspace_provider(
            &f.owner,
            crate::tests::publication_request(
                &f.workspace,
                &setup,
                "basic",
                crate::access::CredentialRoute::Fixed,
                "a0000000-0000-4000-8000-000000000098",
            )
            .with_account_grant(grant.provisional_grant_id.unwrap()),
        )
        .await
        .unwrap()
        .skip_search();
    let provider = published.published_provider().unwrap().id().clone();
    let account = f
        .accounts
        .get_account(&f.owner, &f.workspace, &provider, &AccountScope::Shared)
        .await
        .unwrap()
        .account
        .unwrap()
        .id;
    (provider, account)
}

// Catches: a typed field lost beside a reference, or a stored value that Basic
// would split at its colon, so the service reads another username.
#[tokio::test]
async fn one_account_mixes_a_typed_value_and_a_reference() {
    let f = shared().await;
    let (provider, account) = publish_basic(&f).await;
    let start = || async {
        f.accounts
            .start_reconnect(
                &f.owner,
                &f.workspace,
                &provider,
                account,
                authorization_request(),
                None,
            )
            .await
            .unwrap()
            .id
    };
    let fields = |key: &str| {
        BTreeMap::from([
            (
                "email".to_owned(),
                CredentialField::Value(Secret::new("typed@example.com".into()).unwrap()),
            ),
            (
                "api_token".to_owned(),
                CredentialField::Reference(
                    SecretReference::new("team".into(), PATH.into(), Some(key.into())).unwrap(),
                ),
            ),
        ])
    };

    let before = f
        .accounts
        .get_account(&f.owner, &f.workspace, &provider, &AccountScope::Shared)
        .await
        .unwrap();
    // A field the method does not name is no field at all.
    let extra = BTreeMap::from([(
        "other".to_owned(),
        CredentialField::Reference(
            SecretReference::new("team".into(), PATH.into(), Some("token".into())).unwrap(),
        ),
    )]);
    assert!(matches!(
        f.accounts
            .submit_fields(&f.owner, &f.workspace, start().await, extra)
            .await,
        Err(Error::AccountInput)
    ));
    assert_eq!(
        f.accounts
            .get_account(&f.owner, &f.workspace, &provider, &AccountScope::Shared)
            .await
            .unwrap(),
        before
    );

    f.accounts
        .submit_fields(&f.owner, &f.workspace, start().await, fields("token"))
        .await
        .unwrap();
    let evidence = f
        .evidence_as(
            "basic",
            &crate::setup_tests::user_principal(f.owner.actor()),
        )
        .await
        .unwrap();
    let values = f.credentials(&provider, &evidence).await.unwrap();
    assert_eq!(values.get("email").unwrap().expose(), "typed@example.com");
    assert_eq!(values.get("api_token").unwrap().expose(), "stored-canary");

    // The username field, held in the store, with a colon Basic would split at.
    f.store.set("team/email", "value", "a:b");
    let colon = BTreeMap::from([
        (
            "email".to_owned(),
            CredentialField::Reference(
                SecretReference::new("team".into(), "team/email".into(), Some("value".into()))
                    .unwrap(),
            ),
        ),
        (
            "api_token".to_owned(),
            CredentialField::Value(Secret::new("typed-token".into()).unwrap()),
        ),
    ]);
    assert!(matches!(
        f.accounts
            .submit_fields(&f.owner, &f.workspace, start().await, colon)
            .await,
        Err(Error::AccountInput)
    ));
    let connected = f
        .accounts
        .get_account(&f.owner, &f.workspace, &provider, &AccountScope::Shared)
        .await
        .unwrap();
    assert_eq!(
        connected.account.as_ref().unwrap().connected_at,
        Some(UnixNanos::new(10))
    );
    let values = f.credentials(&provider, &evidence).await.unwrap();
    assert_eq!(values.get("email").unwrap().expose(), "typed@example.com");
}

impl Shared {
    /// A confirmed Setup for a new Provider, and its configuration revision.
    async fn setup(&self) -> (crate::ProviderSetupId, i64) {
        let setup = self
            .providers
            .prepare_openapi_fixture(
                &self.owner,
                &self.workspace,
                crate::OpenApiDocument::parse(CREDENTIAL_REQUIRED_OPENAPI).unwrap(),
            )
            .await
            .unwrap();
        let review = self
            .providers
            .review_setup_configuration(self.owner.actor(), &self.workspace, setup.id())
            .await
            .unwrap();
        (setup.id().clone(), review.revision)
    }

    async fn publish(
        &self,
        setup: &crate::ProviderSetupId,
        route: crate::access::CredentialRoute,
        grant: ProviderAccountId,
    ) -> Result<ProviderId, Error> {
        let published = self
            .providers
            .publish_workspace_provider(
                &self.owner,
                crate::tests::publication_request(
                    &self.workspace,
                    setup,
                    "from_setup",
                    route,
                    "a0000000-0000-4000-8000-000000000099",
                )
                .with_account_grant(grant),
            )
            .await?
            .skip_search();
        Ok(published.published_provider().unwrap().id().clone())
    }
}

// Catches: a read value sealed during Setup, or references lost at Publication,
// so the Provider's Account would have nothing to send.
#[tokio::test]
async fn a_reference_set_in_setup_seals_nothing_read_and_reaches_the_published_account() {
    let f = shared().await;
    let (setup, revision) = f.setup().await;
    let reads = f.store.reads();

    let authorized = f
        .accounts
        .authorize_setup_fields(
            &f.owner,
            &f.workspace,
            &setup,
            revision,
            reference("team", PATH, "token"),
            None,
        )
        .await
        .unwrap();

    assert_eq!(f.store.reads(), reads + 1, "the check reads once");
    assert!(authorized.authorized);
    assert!(authorized.holds_secret_references);

    let database = f.db.database();
    let mut tx = database.begin().await.unwrap();
    let row = super::setup_repository::load(&mut tx, &f.workspace, &setup)
        .await
        .unwrap()
        .unwrap();
    tx.rollback().await.unwrap();
    let sealed = f
        .accounts
        .vault
        .open_sealed(
            &row.credential_generation,
            &row.sealed.as_ref().unwrap().ciphertext,
        )
        .unwrap();
    assert_eq!(
        sealed.as_str(),
        "{}",
        "no value read from the store is sealed"
    );

    let provider = f
        .publish(
            &setup,
            crate::access::CredentialRoute::Fixed,
            authorized.provisional_grant_id.unwrap(),
        )
        .await
        .unwrap();
    let view = f
        .accounts
        .get_account(&f.owner, &f.workspace, &provider, &AccountScope::Shared)
        .await
        .unwrap();
    assert_eq!(
        view.account.unwrap().secret_references,
        BTreeMap::from([(
            CredentialValues::TOKEN.to_owned(),
            SecretReference::new("team".into(), PATH.into(), Some("token".into())).unwrap(),
        )])
    );
}

// Catches: a Member saving a reference, so anyone in a Workspace could make Coral
// read a store path, or an OAuth Setup that takes one and stores nothing usable.
#[tokio::test]
async fn setup_refuses_a_reference_from_a_member_and_on_oauth() {
    let f = shared().await;
    let (setup, revision) = f.setup().await;
    let reads = f.store.reads();
    let member = change_context(f.member.clone(), 11, 'c');
    let refused = f
        .accounts
        .authorize_setup_fields(
            &member,
            &f.workspace,
            &setup,
            revision,
            reference("team", PATH, "token"),
            None,
        )
        .await;
    assert!(
        matches!(
            refused,
            Err(Error::Workspace(coral_workspace::Error::PermissionDenied(
                _
            )))
        ),
        "{refused:?}"
    );

    let oauth = serde_json::json!({
        "openapi":"3.1.0", "info":{"title":"OAuth","version":"1"},
        "servers":[{"url":"https://oauth.example"}], "security":[{"oauth":["read"]}],
        "components":{"securitySchemes":{"oauth":{"type":"oauth2","flows":{"authorizationCode":{
            "authorizationUrl":"https://oauth.example/authorize",
            "tokenUrl":"https://oauth.example/token", "scopes":{"read":"Read"}
        }}}}},
        "paths":{"/data":{"get":{"operationId":"getData","responses":{"200":{"description":"Data"}}}}}
    });
    let oauth = f
        .providers
        .prepare_openapi_fixture(
            &f.owner,
            &f.workspace,
            crate::OpenApiDocument::parse(&oauth.to_string()).unwrap(),
        )
        .await
        .unwrap();
    let review = f
        .providers
        .review_setup_configuration(f.owner.actor(), &f.workspace, oauth.id())
        .await
        .unwrap();
    assert!(matches!(
        f.accounts
            .authorize_setup_fields(
                &f.owner,
                &f.workspace,
                oauth.id(),
                review.revision,
                reference("team", PATH, "token"),
                None,
            )
            .await,
        Err(Error::AccountInput)
    ));
    assert_eq!(f.store.reads(), reads);
    for (setup, actor) in [(&setup, f.owner.actor()), (oauth.id(), f.owner.actor())] {
        assert!(
            !f.providers
                .setup_authentication(actor, &f.workspace, setup, UnixNanos::new(11))
                .await
                .unwrap()
                .authorized,
            "a refusal saves nothing"
        );
    }
}

// Catches: discovery taking a reference, which would let a Setup with no account
// choice read a store, and leave the Setup moved on.
#[tokio::test]
async fn discovery_refuses_a_reference() {
    let f = shared().await;
    let server = crate::setup_tests::mcp_server("stored-canary").await;
    let setup = f
        .providers
        .prepare_setup(
            &f.owner,
            &f.workspace,
            crate::tests::mcp_url(server.uri()),
            None,
        )
        .await
        .unwrap();
    let review = f
        .providers
        .review_setup_configuration(f.owner.actor(), &f.workspace, setup.id())
        .await
        .unwrap();
    let mut values = review.document.unwrap().suggested;
    values.authentication = Some(coral_catalog::AuthenticationConfiguration::Bearer);
    let confirmed = f
        .providers
        .confirm_setup_configuration(&f.owner, &f.workspace, setup.id(), review.revision, values)
        .await
        .unwrap();
    let reads = f.store.reads();

    let result = f
        .accounts
        .authorize_setup_fields(
            &f.owner,
            &f.workspace,
            setup.id(),
            confirmed.revision,
            reference("team", PATH, "token"),
            None,
        )
        .await;

    assert!(
        matches!(result, Err(Error::SecretReferenceNotAllowed)),
        "{result:?}"
    );
    assert_eq!(f.store.reads(), reads);
    let inspected = f
        .providers
        .inspect_setup(
            f.owner.actor(),
            &f.workspace,
            setup.id(),
            UnixNanos::new(11),
        )
        .await
        .unwrap();
    assert_eq!(
        inspected.setup.state(),
        crate::ProviderSetupState::AwaitingAuthorization
    );
    assert!(!inspected.authentication.authorized);
}

// Catches: a grant with references becoming a User's own Account, where a User could
// name a path holding another person's secret, or a refusal that spends the Setup.
#[tokio::test]
async fn publication_refuses_references_for_a_callers_account() {
    let f = shared().await;
    let (setup, revision) = f.setup().await;
    let grant = f
        .accounts
        .authorize_setup_fields(
            &f.owner,
            &f.workspace,
            &setup,
            revision,
            reference("team", PATH, "token"),
            None,
        )
        .await
        .unwrap()
        .provisional_grant_id
        .unwrap();
    let providers = f
        .providers
        .listed_providers(f.owner.actor(), &f.workspace)
        .await
        .unwrap()
        .len();

    let refused = f
        .publish(&setup, crate::access::CredentialRoute::Caller, grant)
        .await;

    assert!(
        matches!(refused, Err(Error::SecretReferenceNotAllowed)),
        "{refused:?}"
    );
    assert_eq!(
        f.providers
            .listed_providers(f.owner.actor(), &f.workspace)
            .await
            .unwrap()
            .len(),
        providers
    );
    let provider = f
        .publish(&setup, crate::access::CredentialRoute::Fixed, grant)
        .await
        .unwrap();
    let view = f
        .accounts
        .get_account(&f.owner, &f.workspace, &provider, &AccountScope::Shared)
        .await
        .unwrap();
    assert!(
        view.account
            .unwrap()
            .secret_references
            .contains_key(CredentialValues::TOKEN)
    );
}

// Catches: Reconnect's unchanged references kept as if nothing happened, which would
// let an approval outlive an explicit replacement, or inspection returning typed fields.
#[tokio::test]
async fn saving_an_unchanged_reference_still_replaces_the_authorization() {
    let f = shared().await;
    assert!(
        f.view().await.account.unwrap().secret_references.is_empty(),
        "a typed field is never returned as a reference"
    );
    f.save(reference("team", PATH, "token")).await.unwrap();
    let pending = f.evidence().await;

    f.save(reference("team", PATH, "token")).await.unwrap();

    assert!(matches!(
        f.read(&pending).await,
        Err(Error::AccountRequired)
    ));
    assert_eq!(f.read(&f.evidence().await).await.unwrap(), "stored-canary");
    assert_eq!(
        f.view()
            .await
            .account
            .unwrap()
            .secret_references
            .keys()
            .collect::<Vec<_>>(),
        [CredentialValues::TOKEN]
    );
}

// Catches: an update's Publication dropping references, which would replace the
// shared Account with an empty sealed record and nothing to send.
#[tokio::test]
async fn updating_a_provider_moves_the_setups_references_to_its_shared_account() {
    let f = shared().await;
    let setup = f
        .providers
        .prepare_update_fixture(
            &f.owner,
            &f.workspace,
            &f.provider,
            crate::OpenApiDocument::parse(CREDENTIAL_REQUIRED_OPENAPI).unwrap(),
        )
        .await
        .unwrap();
    let review = f
        .providers
        .review_setup_configuration(f.owner.actor(), &f.workspace, setup.id())
        .await
        .unwrap();
    let grant = f
        .accounts
        .authorize_setup_fields(
            &f.owner,
            &f.workspace,
            setup.id(),
            review.revision,
            reference("team", PATH, "token"),
            None,
        )
        .await
        .unwrap()
        .provisional_grant_id
        .unwrap();

    f.providers
        .regenerate_provider(
            &f.owner,
            &IfMatch::any(),
            crate::ProviderRegenerationRequest::new(
                authorization_request(),
                f.workspace.clone(),
                f.provider.clone(),
                setup.id().clone(),
                review.revision,
            )
            .with_account_grant(grant)
            .with_incompatible_configuration_confirmation(),
        )
        .await
        .unwrap()
        .skip_search();

    let view = f.view().await.account.unwrap();
    assert!(view.secret_references.contains_key(CredentialValues::TOKEN));
    assert_eq!(f.read(&f.evidence().await).await.unwrap(), "stored-canary");
}

/// An Agent's Account on a Provider with the `caller` Credential Route, in the
/// `shared()` Workspace, with an initial connection the Workspace Owner has
/// started and not yet completed.
struct AgentAccount {
    provider: ProviderId,
    namespace: &'static str,
    agent: coral_workspace::Principal,
    started: AuthorizationId,
}

impl Shared {
    /// A Provider on the `caller` route that sends `email` and `api_token` as HTTP Basic,
    /// published as `agentbasic`.
    async fn publish_basic_for_callers(&self) -> ProviderId {
        let (setup, _) = basic_setup(self).await;
        self.providers
            .publish_workspace_provider(
                &self.owner,
                crate::tests::publication_request(
                    &self.workspace,
                    &setup,
                    "agentbasic",
                    crate::access::CredentialRoute::Caller,
                    "a0000000-0000-4000-8000-000000000099",
                ),
            )
            .await
            .unwrap()
            .skip_search()
            .published_provider()
            .unwrap()
            .id()
            .clone()
    }

    /// A new Agent, and the Owner's start of its Account on `provider`.
    async fn agent_account(&self, provider: ProviderId, namespace: &'static str) -> AgentAccount {
        let issued = self
            .workspaces
            .create_agent(
                &self.owner,
                &RequestId::generate(),
                &self.workspace,
                coral_workspace::AgentDisplayName::parse("Worker").unwrap(),
                None,
            )
            .await
            .unwrap();
        let agent = self
            .workspaces
            .authenticate_agent(
                &self.workspace,
                issued.credential.expose(),
                UnixNanos::new(11),
            )
            .await
            .unwrap()
            .principal()
            .clone();
        let started = self
            .accounts
            .start_agent_authorization(
                &self.owner,
                &self.workspace,
                agent.id(),
                &provider,
                authorization_request(),
                None,
            )
            .await
            .unwrap()
            .id;
        AgentAccount {
            provider,
            namespace,
            agent,
            started,
        }
    }
}

// Catches: an Agent's Account refusing a reference as a User's own does, a save
// that skips the check, or a value kept instead of read when the Agent's own
// Account is selected. How a read fails is the same for every Account, and the
// shared Account's tests own it.
#[tokio::test]
async fn an_agents_account_takes_a_reference_read_for_each_dispatch() {
    let f = shared().await;
    let provider = crate::tests::publish_provider(
        &f.providers,
        &f.owner,
        &f.workspace,
        CREDENTIAL_REQUIRED_OPENAPI,
        "agentic",
        crate::access::CredentialRoute::Caller,
    )
    .await;
    let account = f.agent_account(provider.id().clone(), "agentic").await;
    let reads = f.store.reads();

    let saved = f
        .accounts
        .submit_fields(
            &f.owner,
            &f.workspace,
            account.started,
            reference("team", PATH, "token"),
        )
        .await
        .unwrap();

    assert_eq!(saved.state, AuthorizationState::Succeeded);
    assert_eq!(
        f.store.reads(),
        reads + 1,
        "saving reads the reference once"
    );
    let view = f
        .accounts
        .get_account(
            &f.owner,
            &f.workspace,
            &account.provider,
            &AccountScope::Agent(account.agent.id().clone()),
        )
        .await
        .unwrap()
        .account
        .unwrap();
    assert!(view.secret_references.contains_key(CredentialValues::TOKEN));
    let evidence = f
        .evidence_as(account.namespace, &account.agent)
        .await
        .unwrap();
    let token = || async {
        f.credentials(&account.provider, &evidence)
            .await
            .unwrap()
            .get(CredentialValues::TOKEN)
            .unwrap()
            .expose()
            .to_owned()
    };
    assert_eq!(token().await, "stored-canary");
    f.store.set(PATH, "token", "rotated-canary");
    assert_eq!(token().await, "rotated-canary");
}

// Catches: an Agent's removal that keeps its typed values or its references, or
// Coral touching the store.
#[tokio::test]
async fn removing_an_agent_removes_its_typed_values_and_references_and_leaves_the_store_alone() {
    let f = shared().await;
    let account = f
        .agent_account(f.publish_basic_for_callers().await, "agentbasic")
        .await;
    let fields = BTreeMap::from([
        (
            "email".to_owned(),
            CredentialField::Value(Secret::new("typed@example.com".into()).unwrap()),
        ),
        (
            "api_token".to_owned(),
            CredentialField::Reference(
                SecretReference::new("team".into(), PATH.into(), Some("token".into())).unwrap(),
            ),
        ),
    ]);
    let id = f
        .accounts
        .submit_fields(&f.owner, &f.workspace, account.started, fields)
        .await
        .unwrap()
        .account_id
        .unwrap();
    let evidence = f
        .evidence_as(account.namespace, &account.agent)
        .await
        .unwrap();
    let values = f.credentials(&account.provider, &evidence).await.unwrap();
    assert_eq!(values.get("email").unwrap().expose(), "typed@example.com");
    assert_eq!(values.get("api_token").unwrap().expose(), "stored-canary");
    let reads = f.store.reads();

    coral_administration::AccessLifecycleModule::new(f.db.database(), f.workspaces.clone())
        .delete_agent(&f.owner, &f.workspace, account.agent.id(), &IfMatch::any())
        .await
        .unwrap();

    assert!(matches!(
        f.credentials(&account.provider, &evidence).await,
        Err(Error::AccountRequired)
    ));
    assert_eq!(f.store.reads(), reads, "cleanup never reaches the store");
    let scrubbed =
        f.db.execute_fixture_sql(&format!(
            "UPDATE provider_accounts SET secret_references = NULL \
             WHERE id = '{id}' AND secret_references IS NULL \
             AND encrypted_credentials = ''"
        ))
        .await
        .unwrap();
    assert_eq!(
        scrubbed, 1,
        "removal took the typed value and the reference"
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one test covers discovery, update, reference-route, and namespace refusals plus publication settlement and exact replay"
)]
async fn authorize_setup_fields_with_publication_publishes_replays_and_refuses_invalid_targets() {
    let f = shared().await;
    let typed_field = || {
        BTreeMap::from([(
            CredentialValues::TOKEN.to_owned(),
            CredentialField::Value(Secret::new("fresh-token-canary".into()).unwrap()),
        )])
    };
    let pub_for = |request_id, ns: &str, route| {
        crate::SetupPublication::new(
            request_id,
            crate::ProviderNamespace::parse(ns).unwrap(),
            route,
        )
        .unwrap()
    };

    // 1. Discovery Setup refuses a publication commitment without saving anything.
    let mcp = crate::setup_tests::mcp_server("stored-canary").await;
    let discovery = f
        .providers
        .prepare_setup(
            &f.owner,
            &f.workspace,
            crate::tests::mcp_url(mcp.uri()),
            None,
        )
        .await
        .unwrap();
    let rev = f
        .providers
        .review_setup_configuration(f.owner.actor(), &f.workspace, discovery.id())
        .await
        .unwrap();
    let mut vals = rev.document.unwrap().suggested;
    vals.authentication = Some(coral_catalog::AuthenticationConfiguration::Bearer);
    let confirmed = f
        .providers
        .confirm_setup_configuration(&f.owner, &f.workspace, discovery.id(), rev.revision, vals)
        .await
        .unwrap();
    let initial_providers = f
        .providers
        .listed_providers(f.owner.actor(), &f.workspace)
        .await
        .unwrap()
        .len();
    assert!(matches!(
        f.accounts
            .authorize_setup_fields(
                &f.owner,
                &f.workspace,
                discovery.id(),
                confirmed.revision,
                typed_field(),
                Some(pub_for(
                    authorization_request(),
                    "discovered",
                    crate::CredentialRoute::Fixed,
                )),
            )
            .await,
        Err(Error::ProviderSetupNotReady)
    ));
    let after_discovery_refusal = f
        .providers
        .inspect_setup(
            f.owner.actor(),
            &f.workspace,
            discovery.id(),
            UnixNanos::new(11),
        )
        .await
        .unwrap();
    assert_eq!(
        after_discovery_refusal.setup.state(),
        crate::ProviderSetupState::AwaitingAuthorization
    );
    assert!(!after_discovery_refusal.authentication.authorized);
    assert_eq!(
        f.providers
            .listed_providers(f.owner.actor(), &f.workspace)
            .await
            .unwrap()
            .len(),
        initial_providers
    );

    // 2. Update Setup refuses a publication commitment without saving anything.
    let update = f
        .providers
        .prepare_update_fixture(
            &f.owner,
            &f.workspace,
            &f.provider,
            crate::OpenApiDocument::parse(CREDENTIAL_REQUIRED_OPENAPI).unwrap(),
        )
        .await
        .unwrap();
    let update_rev = f
        .providers
        .review_setup_configuration(f.owner.actor(), &f.workspace, update.id())
        .await
        .unwrap();
    assert!(matches!(
        f.accounts
            .authorize_setup_fields(
                &f.owner,
                &f.workspace,
                update.id(),
                update_rev.revision,
                typed_field(),
                Some(pub_for(
                    authorization_request(),
                    "updated",
                    crate::CredentialRoute::Fixed,
                )),
            )
            .await,
        Err(Error::ProviderSetupNotApplicable)
    ));
    let after_update_refusal = f
        .providers
        .inspect_setup(
            f.owner.actor(),
            &f.workspace,
            update.id(),
            UnixNanos::new(11),
        )
        .await
        .unwrap();
    assert_eq!(
        after_update_refusal.setup.state(),
        crate::ProviderSetupState::Ready
    );
    assert!(!after_update_refusal.authentication.authorized);
    assert_eq!(
        f.providers
            .listed_providers(f.owner.actor(), &f.workspace)
            .await
            .unwrap()
            .len(),
        initial_providers
    );

    // 3. Ready Setup refuses Secret References for a Caller route and refuses an in-use namespace,
    //    leaving the Setup ready and reusable.
    let (setup, revision) = f.setup().await;
    let reads = f.store.reads();
    assert!(matches!(
        f.accounts
            .authorize_setup_fields(
                &f.owner,
                &f.workspace,
                &setup,
                revision,
                reference("team", PATH, "token"),
                Some(pub_for(
                    authorization_request(),
                    "fresh",
                    crate::CredentialRoute::Caller,
                )),
            )
            .await,
        Err(Error::SecretReferenceNotAllowed)
    ));
    assert_eq!(f.store.reads(), reads);
    assert!(matches!(
        f.accounts
            .authorize_setup_fields(
                &f.owner,
                &f.workspace,
                &setup,
                revision,
                typed_field(),
                Some(pub_for(
                    authorization_request(),
                    "shared",
                    crate::CredentialRoute::Fixed,
                )),
            )
            .await,
        Err(Error::ProviderCallRootConflict)
    ));
    let before_valid_publish = f
        .providers
        .inspect_setup(f.owner.actor(), &f.workspace, &setup, UnixNanos::new(11))
        .await
        .unwrap();
    assert_eq!(
        before_valid_publish.setup.state(),
        crate::ProviderSetupState::Ready
    );
    assert!(!before_valid_publish.authentication.authorized);
    assert_eq!(
        f.providers
            .listed_providers(f.owner.actor(), &f.workspace)
            .await
            .unwrap()
            .len(),
        initial_providers
    );

    // 4. Ready Setup with a valid publication commitment seals and publishes in one call,
    //    and replays idempotently under the same request_id while refusing a mismatched reuse.
    let req_id = authorization_request();
    let publish = pub_for(req_id.clone(), "forecast", crate::CredentialRoute::Fixed);
    f.accounts
        .authorize_setup_fields(
            &f.owner,
            &f.workspace,
            &setup,
            revision,
            reference("team", PATH, "token"),
            Some(publish.clone()),
        )
        .await
        .unwrap();
    let reads_after_publish = f.store.reads();
    assert_eq!(reads_after_publish, reads + 1);
    let inspected = f
        .providers
        .inspect_setup(f.owner.actor(), &f.workspace, &setup, UnixNanos::new(11))
        .await
        .unwrap();
    let publication = inspected.publication.expect("published");
    assert_eq!(
        publication.outcome(),
        crate::ProviderPublicationOutcome::Succeeded
    );
    let provider = publication.published_provider().unwrap();
    assert_eq!(provider.call_root().as_str(), "coral.providers.forecast");
    let shared_view = f
        .accounts
        .get_account(&f.owner, &f.workspace, provider.id(), &AccountScope::Shared)
        .await
        .unwrap();
    assert_eq!(
        shared_view.account.unwrap().secret_references,
        BTreeMap::from([(
            CredentialValues::TOKEN.to_owned(),
            SecretReference::new("team".into(), PATH.into(), Some("token".into())).unwrap(),
        )])
    );

    // Exact replay returns without touching the Secret Store again.
    f.accounts
        .authorize_setup_fields(
            &f.owner,
            &f.workspace,
            &setup,
            revision,
            reference("team", PATH, "token"),
            Some(publish),
        )
        .await
        .unwrap();
    assert_eq!(f.store.reads(), reads_after_publish);

    // Reusing request_id with a different namespace is refused with RequestIdConflict
    // without creating another provider.
    assert!(matches!(
        f.accounts
            .authorize_setup_fields(
                &f.owner,
                &f.workspace,
                &setup,
                revision,
                typed_field(),
                Some(pub_for(req_id, "other", crate::CredentialRoute::Fixed)),
            )
            .await,
        Err(Error::RequestIdConflict)
    ));
    assert_eq!(
        f.providers
            .listed_providers(f.owner.actor(), &f.workspace)
            .await
            .unwrap()
            .len(),
        initial_providers + 1
    );
}

#[derive(Clone, Copy, Debug)]
enum RefusedSetupCase {
    Ungranted,
    Undefined,
    MissingEntry,
    MissingKey,
    StoreDenies,
    StaleRevision,
    UnknownField,
}

async fn assert_refused_setup_case(
    f: &Shared,
    setup: &crate::ProviderSetupId,
    revision: i64,
    expected_grant: Option<ProviderAccountId>,
    case: RefusedSetupCase,
) {
    let reads_before = f.store.reads();
    let (call_revision, fields, expected_reads) = match case {
        RefusedSetupCase::Ungranted => (revision, reference("ungranted", PATH, "token"), 0),
        RefusedSetupCase::Undefined => (revision, reference("missing", PATH, "token"), 0),
        RefusedSetupCase::MissingEntry => (revision, reference("team", "team/none", "token"), 1),
        RefusedSetupCase::MissingKey => (revision, reference("team", PATH, "none"), 1),
        RefusedSetupCase::StoreDenies => {
            f.store.fail_with(Some(StoreError::PermissionDenied));
            (revision, reference("team", PATH, "token"), 1)
        }
        RefusedSetupCase::StaleRevision => (revision + 1, reference("team", PATH, "token"), 0),
        RefusedSetupCase::UnknownField => {
            let mut fields = reference("team", PATH, "token");
            fields.insert(
                "other".to_owned(),
                CredentialField::Reference(
                    SecretReference::new("team".into(), PATH.into(), Some("token".into())).unwrap(),
                ),
            );
            (revision, fields, 0)
        }
    };

    let result = f
        .accounts
        .authorize_setup_fields(&f.owner, &f.workspace, setup, call_revision, fields, None)
        .await;

    if matches!(case, RefusedSetupCase::StoreDenies) {
        f.store.fail_with(None);
    }

    let ok = match case {
        RefusedSetupCase::Ungranted | RefusedSetupCase::Undefined => {
            matches!(result, Err(Error::SecretStoreNotGranted))
        }
        RefusedSetupCase::MissingEntry => {
            matches!(
                result,
                Err(Error::SecretStoreRead(StoreError::EntryNotFound))
            )
        }
        RefusedSetupCase::MissingKey => {
            matches!(result, Err(Error::SecretStoreRead(StoreError::KeyNotFound)))
        }
        RefusedSetupCase::StoreDenies => matches!(
            result,
            Err(Error::SecretStoreRead(StoreError::PermissionDenied))
        ),
        RefusedSetupCase::StaleRevision => matches!(result, Err(Error::EtagMismatch)),
        RefusedSetupCase::UnknownField => matches!(result, Err(Error::AccountInput)),
    };
    assert!(ok, "{case:?}: {result:?}");
    assert_eq!(
        f.store.reads(),
        reads_before + expected_reads,
        "{case:?}: store reads delta"
    );
    let after = f
        .providers
        .setup_authentication(f.owner.actor(), &f.workspace, setup, UnixNanos::new(11))
        .await
        .unwrap();
    assert_eq!(
        after.provisional_grant_id, expected_grant,
        "{case:?}: existing typed grant must stay unchanged"
    );
    assert!(
        !after.holds_secret_references,
        "{case:?}: refused reference must not be stored"
    );
}

#[tokio::test]
async fn a_reference_refused_in_setup_changes_nothing() {
    let f = shared().await;
    let (setup, revision) = f.setup().await;
    let typed = f
        .accounts
        .authorize_setup(
            &f.owner,
            &f.workspace,
            &setup,
            revision,
            CredentialValues::token(Secret::new(TYPED.into()).unwrap()),
        )
        .await
        .unwrap();
    assert!(typed.provisional_grant_id.is_some());

    for case in [
        RefusedSetupCase::Ungranted,
        RefusedSetupCase::Undefined,
        RefusedSetupCase::MissingEntry,
        RefusedSetupCase::MissingKey,
        RefusedSetupCase::StoreDenies,
        RefusedSetupCase::StaleRevision,
        RefusedSetupCase::UnknownField,
    ] {
        assert_refused_setup_case(&f, &setup, revision, typed.provisional_grant_id, case).await;
    }
}
