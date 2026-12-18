use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use axum::Router;
use coral_auth::DirectoryIdentifierKind;
use coral_credentials::BearerTokenError;
use coral_db::{Clock, Database, DatabaseOptions, UnixNanos};
use url::Url;
use zeroize::Zeroizing;

use super::{
    DirectoryLinkAttribute, InvalidName, ProvisioningCredentials, ProvisioningEnvironment,
    ProvisioningMode, ProvisioningModeFactory, ProvisioningModeName, ProvisioningModes,
    ProvisioningSettings, ProvisioningTokenError, SettingError,
};

#[test]
fn provisioning_mode_names_keep_their_form() {
    for (name, valid) in [
        ("test", true),
        ("test-directory", true),
        ("a-b_9", true),
        (&*"a".repeat(32), true),
        (&*"a".repeat(33), false),
        ("", false),
        ("Test", false),
        ("9test", false),
        ("-test", false),
        ("_test", false),
        ("a b", false),
        ("a/b", false),
    ] {
        assert_eq!(ProvisioningModeName::is_name(name), valid, "{name}");
    }
    assert_eq!(
        ProvisioningModeName::new("test-directory").map(ProvisioningModeName::as_str),
        Ok("test-directory")
    );
    assert_eq!(ProvisioningModeName::new("NotValid"), Err(InvalidName));
}

#[test]
fn directory_link_attribute_maps_and_decodes_without_leaking_values() {
    const SECRET: &str = "Sk_Live_LinkAttr_0123456789";

    #[derive(serde::Deserialize)]
    struct Holder {
        link_by: DirectoryLinkAttribute,
    }

    assert_eq!(DirectoryLinkAttribute::ExternalId.as_str(), "external_id");
    assert_eq!(DirectoryLinkAttribute::UserName.as_str(), "user_name");
    assert_eq!(
        DirectoryIdentifierKind::from(DirectoryLinkAttribute::ExternalId),
        DirectoryIdentifierKind::ExternalId
    );
    assert_eq!(
        DirectoryIdentifierKind::from(DirectoryLinkAttribute::UserName),
        DirectoryIdentifierKind::UserName
    );
    assert_eq!(
        DirectoryLinkAttribute::ExternalId.into_directory_identifier_kind(),
        DirectoryIdentifierKind::ExternalId
    );
    assert_eq!(
        DirectoryLinkAttribute::UserName.into_directory_identifier_kind(),
        DirectoryIdentifierKind::UserName
    );

    assert_eq!(
        DirectoryLinkAttribute::parse("external_id"),
        Some(DirectoryLinkAttribute::ExternalId)
    );
    assert_eq!(
        DirectoryLinkAttribute::parse("user_name"),
        Some(DirectoryLinkAttribute::UserName)
    );
    assert_eq!(DirectoryLinkAttribute::parse(SECRET), None);

    for (raw, expected) in [
        (
            "link_by = 'external_id'",
            DirectoryLinkAttribute::ExternalId,
        ),
        ("link_by = 'user_name'", DirectoryLinkAttribute::UserName),
    ] {
        let holder: Holder = toml::from_str(raw).expect(raw);
        assert_eq!(holder.link_by, expected, "{raw}");
    }
    for (raw, forbidden) in [
        (format!("link_by = '{SECRET}'"), SECRET),
        ("link_by = 987654321".to_owned(), "987654321"),
        ("link_by = true".to_owned(), "true"),
        (format!("link_by = ['{SECRET}']"), SECRET),
    ] {
        let err = toml::from_str::<Holder>(&raw)
            .err()
            .expect("invalid link_by");
        assert!(err.message().contains("external_id"), "{raw}: {err}");
        assert!(err.message().contains("user_name"), "{raw}: {err}");
        assert!(!err.message().contains(forbidden), "{raw}: {err}");
    }
}

#[test]
fn credentials_validate_hash_rotate_admit_and_redact_debug() {
    let token_a = "canary-provisioning-token-alpha-0123456789";
    let token_b = "canary-provisioning-token-bravo-0123456789";
    let wrong = "wrong-provisioning-token-charlie-0123456789";

    let single =
        ProvisioningCredentials::from_tokens([Zeroizing::new(token_a.to_owned())]).unwrap();
    assert_eq!(single.len(), 1);
    assert!(!single.is_empty());
    let debug = format!("{single:?}");
    assert_eq!(debug, "ProvisioningCredentials { tokens: 1 }");
    assert!(!debug.contains(token_a));

    assert!(single.admits(Some(&format!("Bearer {token_a}"))));
    assert!(single.admits(Some(&format!("bearer {token_a}"))));
    assert!(single.admits(Some(&format!("BEARER {token_a}"))));
    for rejected in [
        None,
        Some(""),
        Some("Bearer"),
        Some("Bearer "),
        Some(&format!("Basic {token_a}")),
        Some(&format!("Bearer  {token_a}")),
        Some(&format!("Bearer {token_a} ")),
        Some(&format!("Bearer {token_a}\n")),
        Some(&format!("Bearer {wrong}")),
        Some(&format!("Bearer {}", "x".repeat(16 * 1024 + 1))),
    ] {
        assert!(!single.admits(rejected), "must reject {rejected:?}");
    }

    let rotated = ProvisioningCredentials::from_tokens([
        Zeroizing::new(token_a.to_owned()),
        Zeroizing::new(token_b.to_owned()),
    ])
    .unwrap();
    assert_eq!(rotated.len(), 2);
    assert_eq!(
        format!("{rotated:?}"),
        "ProvisioningCredentials { tokens: 2 }"
    );
    assert!(rotated.admits(Some(&format!("Bearer {token_a}"))));
    assert!(rotated.admits(Some(&format!("Bearer {token_b}"))));
    assert!(!rotated.admits(Some(&format!("Bearer {wrong}"))));

    // Clone shares the underlying verifier storage.
    let cloned = rotated.clone();
    assert!(cloned.admits(Some(&format!("Bearer {token_b}"))));

    // Empty, >2, too-short, spaced, non-ASCII, and >16 KiB tokens are rejected without leaking.
    assert_eq!(
        ProvisioningCredentials::from_tokens(std::iter::empty()).unwrap_err(),
        (0, ProvisioningTokenError::Missing)
    );
    assert_eq!(
        ProvisioningCredentials::from_tokens([
            Zeroizing::new(token_a.to_owned()),
            Zeroizing::new(token_b.to_owned()),
            Zeroizing::new(wrong.to_owned()),
        ])
        .unwrap_err(),
        (2, ProvisioningTokenError::TooMany)
    );
    for (bad, expected) in [
        ("short-canary-secret", BearerTokenError::TooShort),
        (&"x".repeat(31), BearerTokenError::TooShort),
        (
            "canary-secret-with space-0123456789",
            BearerTokenError::InvalidFormat,
        ),
        (
            "canary-secret-newline-0123456789\n",
            BearerTokenError::InvalidFormat,
        ),
        (
            &format!("canary-secret-é-{}", "x".repeat(32)),
            BearerTokenError::InvalidFormat,
        ),
        (&"x".repeat(16 * 1024 + 1), BearerTokenError::InvalidFormat),
    ] {
        let err = ProvisioningCredentials::from_tokens([
            Zeroizing::new(token_a.to_owned()),
            Zeroizing::new(bad.to_owned()),
        ])
        .unwrap_err();
        assert_eq!(
            err,
            (1, ProvisioningTokenError::Invalid(expected)),
            "{bad:.24}"
        );
        let rendered = format!("{} {:?}", err.1, err.1);
        assert!(!rendered.contains("canary"), "{rendered}");
    }
}

const SECRET: &str = "Sk_Live_0123456789abcdef_secret_canary";

struct StubFactory {
    name: ProvisioningModeName,
    enabled: Arc<AtomicBool>,
}

impl StubFactory {
    fn new(name: &'static str) -> Self {
        Self {
            name: ProvisioningModeName::new(name).expect("valid name"),
            enabled: Arc::new(AtomicBool::new(true)),
        }
    }
}

struct StubMode {
    enabled: Arc<AtomicBool>,
}

impl ProvisioningMode for StubMode {
    fn router(&self) -> Router {
        Router::new()
    }

    fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }
}

impl ProvisioningModeFactory for StubFactory {
    fn name(&self) -> ProvisioningModeName {
        self.name
    }

    fn build(
        &self,
        settings: &ProvisioningSettings,
        _environment: ProvisioningEnvironment,
    ) -> Result<Arc<dyn ProvisioningMode>, SettingError> {
        self.validate(settings)?;
        Ok(Arc::new(StubMode {
            enabled: Arc::clone(&self.enabled),
        }))
    }
}

#[test]
fn a_later_provisioning_mode_replaces_one_of_the_same_name() {
    assert!(ProvisioningModes::default().is_empty());
    let later: Arc<dyn ProvisioningModeFactory> = Arc::new(StubFactory::new("test-directory"));
    let modes = ProvisioningModes::default()
        .with(Arc::new(StubFactory::new("test-directory")))
        .with(Arc::new(StubFactory::new("other")))
        .with(Arc::clone(&later));
    assert!(!modes.is_empty());
    assert_eq!(
        modes.names().collect::<Vec<_>>(),
        ["other", "test-directory"]
    );
    assert!(
        modes
            .get("test-directory")
            .is_some_and(|mode| Arc::ptr_eq(mode, &later))
    );
    assert!(modes.get("missing").is_none());
}

#[test]
fn provisioning_settings_check_scrubs_values_and_marks_unknown_fields() {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Sample {
        required_flag: bool,
        #[serde(default)]
        nested: Option<Nested>,
    }

    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Nested {
        limit: u16,
    }

    let ok = ProvisioningSettings::new(
        toml::from_str("required_flag = true\n[nested]\nlimit = 42").unwrap(),
    );
    let parsed: Sample = ok.check().expect("valid sample");
    assert!(parsed.required_flag);
    assert_eq!(parsed.nested.expect("nested").limit, 42);

    // Debug prints no configured values.
    let secret_table =
        ProvisioningSettings::new(toml::from_str(&format!("secret = '{SECRET}'")).unwrap());
    let debug = format!("{secret_table:?}");
    assert_eq!(debug, "ProvisioningSettings { .. }");
    assert!(!debug.contains(SECRET));

    // Value-bearing serde errors scrub values.
    for (raw, expected_field, expected_reason) in [
        (
            format!("required_flag = '{SECRET}'"),
            "required_flag",
            "unsupported value",
        ),
        (
            "required_flag = true\n[nested]\nlimit = -7".to_owned(),
            "nested.limit",
            "unsupported value",
        ),
        (String::new(), "", "missing field `required_flag`"),
    ] {
        let settings = ProvisioningSettings::new(toml::from_str(&raw).unwrap());
        let Err(error) = settings.check::<Sample>() else {
            panic!("{raw}: expected error");
        };
        assert_eq!(
            (error.field(), error.reason(), error.is_unknown()),
            (expected_field, expected_reason, false),
            "{raw}: {error}"
        );
        assert!(!error.to_string().contains(SECRET), "{error}");
        assert!(!error.to_string().contains("-7"), "{error}");
    }

    // Unknown fields are marked so callers can name the provisioning mode.
    for (raw, expected_field) in [
        (format!("required_flag = true\nextra = '{SECRET}'"), "extra"),
        (
            format!("required_flag = true\n[nested]\nlimit = 10\nextra = '{SECRET}'"),
            "nested.extra",
        ),
    ] {
        let settings = ProvisioningSettings::new(toml::from_str(&raw).unwrap());
        let Err(error) = settings.check::<Sample>() else {
            panic!("{raw}: expected unknown field error");
        };
        assert!(error.is_unknown(), "{raw}: {error}");
        assert_eq!(
            (error.field(), error.reason()),
            (expected_field, "not a setting of this provisioning mode"),
            "{raw}"
        );
        assert!(!error.to_string().contains(SECRET), "{error}");
    }

    // Empty key names no field and is not marked unknown.
    let empty_key = ProvisioningSettings::new(
        toml::from_str("required_flag = true\n'' = 'secret-val'").unwrap(),
    );
    let Err(error) = empty_key.check::<Sample>() else {
        panic!("expected empty key error");
    };
    assert!(!error.is_unknown(), "{error}");
    assert_eq!(error.field(), "", "{error}");
    assert!(error.reason().starts_with("unknown field ``"), "{error}");
    assert!(!error.to_string().contains("secret-val"), "{error}");

    // Default factory validation rejects unknown keys and accepts an empty table.
    let factory = StubFactory::new("test-directory");
    factory
        .validate(&ProvisioningSettings::default())
        .expect("empty table accepted by default validate");
    let Err(unknown) = factory.validate(&secret_table) else {
        panic!("default validate must reject unknown fields");
    };
    assert!(unknown.is_unknown());
    assert_eq!(unknown.field(), "secret");
    assert!(!unknown.to_string().contains(SECRET));
}

#[derive(Debug)]
struct FixedClock(UnixNanos);

impl Clock for FixedClock {
    fn now(&self) -> UnixNanos {
        self.0
    }
}

#[tokio::test]
async fn test_provisioning_mode_wires_environment_router_started_and_live_enabled() {
    use axum::body::Body;
    use axum::http::{Request, StatusCode, header};
    use tower::ServiceExt as _;

    let factory = super::testing::TestProvisioningModeFactory::new();
    let token = "canary-test-mode-bearer-token-0123456789";
    let credentials =
        ProvisioningCredentials::from_tokens([Zeroizing::new(token.to_owned())]).unwrap();
    let dir = tempfile::tempdir().expect("tempdir");
    let database = Arc::new(
        Database::connect(DatabaseOptions::Sqlite {
            path: dir.path().join("test.db"),
        })
        .await
        .expect("sqlite test database"),
    );
    let now = UnixNanos::new(1_800_000_000_000_000_000);
    let clock: Arc<dyn Clock> = Arc::new(FixedClock(now));
    let environment = ProvisioningEnvironment {
        coral_url: Url::parse("https://auth.example.test/").unwrap(),
        credentials,
        link_by: Some(DirectoryLinkAttribute::ExternalId),
        allow_owner_invitations: true,
        database,
        clock,
    };
    let debug = format!("{environment:?}");
    assert!(!debug.contains(token), "{debug}");
    assert!(debug.contains("tokens: 1"), "{debug}");

    let mode = factory
        .build(&ProvisioningSettings::default(), environment)
        .expect("build test provisioning mode");
    assert!(mode.is_enabled());
    factory.set_enabled(false);
    assert!(!mode.is_enabled());
    factory.set_enabled(true);
    assert!(mode.is_enabled());

    assert_eq!(factory.started_at(), None);
    mode.started(now);
    assert_eq!(factory.started_at(), Some(now));

    let router = mode.router();
    let unauth = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/test-directory/v1/status")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    let authed = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/test-directory/v1/status")
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(authed.status(), StatusCode::OK);

    factory.set_enabled(false);
    let disabled = router
        .oneshot(
            Request::builder()
                .uri("/test-directory/v1/status")
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(disabled.status(), StatusCode::FORBIDDEN);
}
