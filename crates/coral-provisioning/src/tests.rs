use std::sync::Arc;

use coral_auth::DirectoryIdentifierKind;
use coral_credentials::BearerTokenError;
use zeroize::Zeroizing;

use super::testing::TestProvisioningModeFactory;
use super::{
    DirectoryLinkAttribute, InvalidName, ProvisioningCredentials, ProvisioningModeFactory,
    ProvisioningModeName, ProvisioningModes, ProvisioningSettings, ProvisioningSignInTarget,
    ProvisioningTokenError, deserialize_link_attribute, link_attribute_as_str,
    parse_link_attribute,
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
        #[serde(deserialize_with = "deserialize_link_attribute")]
        link_by: DirectoryLinkAttribute,
    }

    for (value, attribute, kind) in [
        (
            "external_id",
            DirectoryLinkAttribute::ExternalId,
            DirectoryIdentifierKind::ExternalId,
        ),
        (
            "user_name",
            DirectoryLinkAttribute::UserName,
            DirectoryIdentifierKind::UserName,
        ),
    ] {
        let holder: Holder = toml::from_str(&format!("link_by = '{value}'")).unwrap();
        assert_eq!(holder.link_by, attribute);
        assert_eq!(parse_link_attribute(value), Some(kind));
        assert_eq!(link_attribute_as_str(attribute), value);
        assert_eq!(attribute, kind);
    }
    assert_eq!(parse_link_attribute("other"), None);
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
    // Diagnostics can reveal the count, never the tokens or their verifiers.
    assert_eq!(format!("{rotated:?}"), "BearerTokenVerifier { tokens: 2 }");
    assert!(rotated.admits(Some(&format!("Bearer {token_a}"))));
    assert!(rotated.admits(Some(&format!("Bearer {token_b}"))));
    assert!(!rotated.admits(Some(&format!("Bearer {wrong}"))));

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
        (
            "canary-secret-with space-0123456789",
            BearerTokenError::InvalidFormat,
        ),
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

#[test]
fn a_later_provisioning_mode_replaces_one_of_the_same_name() {
    assert!(ProvisioningModes::default().is_empty());
    let later: Arc<dyn ProvisioningModeFactory> = Arc::new(TestProvisioningModeFactory::new());
    let modes = ProvisioningModes::default()
        .with(Arc::new(TestProvisioningModeFactory::new()))
        .with(Arc::new(TestProvisioningModeFactory::named(
            ProvisioningModeName::new("other").unwrap(),
        )))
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
    let factory = TestProvisioningModeFactory::new();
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

#[test]
fn provisioning_sign_in_target_distinguishes_oidc_issuer_and_name_id() {
    let oidc_a = ProvisioningSignInTarget::OidcSubject {
        issuer: "https://idp-a.example.test".to_owned(),
    };
    let oidc_b = ProvisioningSignInTarget::OidcSubject {
        issuer: "https://idp-b.example.test".to_owned(),
    };
    assert_ne!(oidc_a, oidc_b);
    assert_ne!(oidc_a, ProvisioningSignInTarget::NameId);
    assert_eq!(
        oidc_a.clone(),
        ProvisioningSignInTarget::OidcSubject {
            issuer: "https://idp-a.example.test".to_owned(),
        }
    );

    let factory = TestProvisioningModeFactory::new();
    assert_eq!(factory.captured_sign_in_target(), None);
}
