use super::testing::TestModeFactory;
use super::*;

const SECRET: &str = "sk-live-0123456789abcdef";
const CORAL_URL: &str = "https://coral.example.test/";

struct Stub(&'static str);

impl SignInModeFactory for Stub {
    fn name(&self) -> ModeName {
        ModeName(self.0)
    }

    fn build(
        &self,
        _settings: &ModeSettings,
        _environment: &ModeEnvironment,
    ) -> Result<Arc<dyn SignInMode>, SettingError> {
        Err(SettingError::new("", "a stub builds nothing"))
    }
}

fn settings(raw: &str) -> (ModeSettings, ModeEnvironment) {
    let settings = ModeSettings::new(toml::from_str(raw).expect("TOML"));
    (
        settings,
        ModeEnvironment::new(Url::parse(CORAL_URL).expect("URL")),
    )
}

/// A message lists each mode once, and the mode that serves is the last one
/// registered under its name.
#[test]
fn a_later_mode_replaces_one_of_the_same_name() {
    let later: Arc<dyn SignInModeFactory> = Arc::new(Stub("test"));
    let modes = SignInModes::default()
        .with(Arc::new(Stub("test")))
        .with(Arc::new(Stub("other")))
        .with(Arc::clone(&later));
    assert_eq!(modes.names().collect::<Vec<_>>(), ["other", "test"]);
    assert!(
        modes
            .get("test")
            .is_some_and(|mode| Arc::ptr_eq(mode, &later))
    );
    assert!(modes.get("missing").is_none());
}

/// A mode's name is a segment of its URLs.
#[test]
fn names_keep_their_form() {
    for (name, valid) in [
        ("test", true),
        ("a-b_9", true),
        (&*"a".repeat(32), true),
        (&*"a".repeat(33), false),
        ("", false),
        ("Test", false),
        ("9test", false),
        ("a b", false),
        ("a/b", false),
    ] {
        assert_eq!(ModeName::is_name(name), valid, "{name}");
    }
}

const LONGEST_CODE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const TOO_LONG_CODE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

/// Each refusal sends its OAuth error and a text that is either fixed or in
/// the form `<code> <time>`, and [`RefusalCode::new`] enforces the code's form.
#[test]
fn a_refusal_names_its_answer() {
    const LONGEST: RefusalCode = match RefusalCode::new(LONGEST_CODE) {
        Ok(code) => code,
        Err(_) => panic!("longest code is valid"),
    };
    let now = UnixNanos::new(1_500_000_000);
    let form = "sign_in_refused 1970-01-01T00:00:01Z";
    let longest = format!("{LONGEST_CODE} 1970-01-01T00:00:01Z");
    for (refusal, error, description, names_code, expected_code) in [
        (
            Refusal::new(crate::refusal_code!("sign_in_refused"), now),
            RefusalError::AccessDenied,
            form,
            true,
            "sign_in_refused",
        ),
        (
            Refusal::new(LONGEST, now),
            RefusalError::AccessDenied,
            &*longest,
            true,
            LONGEST_CODE,
        ),
        (
            Refusal::denied(crate::refusal_code!("provider_denied")),
            RefusalError::AccessDenied,
            DENIED,
            false,
            "provider_denied",
        ),
        (
            Refusal::failed(crate::refusal_code!("token_exchange")),
            RefusalError::ServerError,
            "authorization failed",
            false,
            "token_exchange",
        ),
        (
            Refusal::invalid(
                crate::refusal_code!("callback_malformed"),
                "callback request is malformed",
            ),
            RefusalError::InvalidRequest,
            "callback request is malformed",
            false,
            "callback_malformed",
        ),
    ] {
        assert_eq!(
            (
                refusal.error(),
                refusal.description(),
                refusal.names_code(),
                refusal.code().as_str()
            ),
            (error, description, names_code, expected_code),
            "{refusal:?}"
        );
    }
    for invalid in [
        "",
        "Refused",
        "1refused",
        "sign-in",
        "refused here",
        TOO_LONG_CODE,
    ] {
        assert_eq!(RefusalCode::new(invalid), Err(InvalidCode), "{invalid}");
    }
    assert_eq!(
        [
            RefusalError::AccessDenied,
            RefusalError::InvalidRequest,
            RefusalError::ServerError
        ]
        .map(RefusalError::as_str),
        ["access_denied", "invalid_request", "server_error"]
    );
}

#[test]
fn a_rejected_mode_setting_names_its_field_and_never_its_value() {
    for (settings, field, reason) in [
        (
            format!("sign_in_url = '{SECRET}'"),
            "sign_in_url",
            "must be a URL",
        ),
        (
            "sign_in_url = 7".to_owned(),
            "sign_in_url",
            "unsupported value",
        ),
        (
            "sign_in_url = 'http://idp.example.test/'".to_owned(),
            "sign_in_url",
            "must be https",
        ),
        (String::new(), "", "missing field `sign_in_url`"),
    ] {
        let (built, environment) = super::tests::settings(&settings);
        let Err(error) = TestModeFactory.build(&built, &environment) else {
            panic!("{settings}: expected a refusal");
        };
        assert_eq!(
            (error.field(), error.reason()),
            (field, reason),
            "{settings}"
        );
        assert!(!error.is_unknown(), "{settings}");
    }

    // A key the mode does not read is marked, so core can name the mode.
    let (built, environment) = settings(&format!(
        "sign_in_url = 'https://idp.example.test/'\nissuer = '{SECRET}'"
    ));
    let Err(error) = TestModeFactory.build(&built, &environment) else {
        panic!("expected a refusal");
    };
    assert!(error.is_unknown());
    assert_eq!(
        (error.field(), error.reason()),
        ("issuer", "not a setting of this sign-in mode")
    );

    // An empty key names no field, so it is not marked.
    let (built, environment) = settings("sign_in_url = 'https://idp.example.test/'\n'' = 1");
    let Err(error) = TestModeFactory.build(&built, &environment) else {
        panic!("expected a refusal");
    };
    assert!(!error.is_unknown(), "{error}");
    assert_eq!(error.field(), "", "{error}");
    assert!(error.reason().starts_with("unknown field ``"), "{error}");
}

/// Settings, a request, a sign-in's value, a person and a rendered page can
/// each hold a secret or personal data, so their `Debug` prints none of it.
#[test]
fn debug_prints_no_value() {
    let request = ModeRequest {
        segment: "answer",
        method: RequestMethod::Post,
        query: "code=SECRET",
        body: b"SECRET",
    };
    let (settings, _) = settings("client_secret = 'SECRET'");
    for (printed, expected) in [
        (format!("{request:?}"), "ModeRequest { .. }"),
        (format!("{settings:?}"), "ModeSettings { .. }"),
        (
            format!("{:?}", SignInValue::new("SECRET".to_owned())),
            "SignInValue(<redacted>)",
        ),
        (
            format!("{:?}", ProvenPerson::name_id("SECRET".to_owned())),
            "ProvenPerson { .. }",
        ),
        (
            format!(
                "{:?}",
                ProvenPerson::user_id(UserId::parse("SECRET").expect("User ID"))
            ),
            "ProvenPerson { .. }",
        ),
        (
            format!("{:?}", Page::new("SECRET".to_owned())),
            "Page { .. }",
        ),
    ] {
        assert_eq!(printed, expected);
    }
}

/// A mode's URLs and static assets stay below `/auth/{name}/`, and each segment
/// answers each method once; a static asset is a GET.
#[test]
fn a_modes_urls_stay_below_its_name() {
    let name = ModeName::new("test").expect("name");
    assert_eq!(ModeUrl::get("answer").path(name), "/auth/test/answer");
    let asset = |segment| StaticAsset::new(segment, "text/plain", String::new());
    assert_eq!(asset("about").path(name), "/auth/test/about");
    for (urls, assets, checked) in [
        (vec![], vec![], Ok(())),
        (
            vec![ModeUrl::get("answer"), ModeUrl::post("answer", 1)],
            vec![],
            Ok(()),
        ),
        (
            vec![ModeUrl::post("a-b_9", 0), ModeUrl::get("metadata")],
            vec![],
            Ok(()),
        ),
        (
            vec![ModeUrl::post("answer", 1)],
            vec![asset("answer"), asset("about")],
            Ok(()),
        ),
        (vec![ModeUrl::get("")], vec![], Err(InvalidUrl::Segment)),
        (vec![ModeUrl::get("a/b")], vec![], Err(InvalidUrl::Segment)),
        (vec![ModeUrl::get("..")], vec![], Err(InvalidUrl::Segment)),
        (
            vec![ModeUrl::post("Answer", 1)],
            vec![],
            Err(InvalidUrl::Segment),
        ),
        (vec![], vec![asset("a/b")], Err(InvalidUrl::Segment)),
        (
            vec![ModeUrl::get("answer"), ModeUrl::get("answer")],
            vec![],
            Err(InvalidUrl::Repeated),
        ),
        (
            vec![ModeUrl::post("answer", 1), ModeUrl::post("answer", 2)],
            vec![],
            Err(InvalidUrl::Repeated),
        ),
        (
            vec![ModeUrl::get("answer")],
            vec![asset("answer")],
            Err(InvalidUrl::Repeated),
        ),
        (
            vec![],
            vec![asset("about"), asset("about")],
            Err(InvalidUrl::Repeated),
        ),
        (
            vec![],
            vec![StaticAsset::new("about", "", String::new())],
            Err(InvalidUrl::MediaType),
        ),
        (
            vec![],
            vec![StaticAsset::new("about", "text/plain\n", String::new())],
            Err(InvalidUrl::MediaType),
        ),
    ] {
        assert_eq!(
            ModeUrl::check_all(&urls, &assets),
            checked,
            "{urls:?} {assets:?}"
        );
    }
}

/// `Admission` defaults to `Open`, accepts only `open` or `invited`, and never
/// echoes a rejected value.
#[test]
fn admission_decodes_only_open_or_invited() {
    #[derive(serde::Deserialize)]
    struct WithAdmission {
        #[serde(default)]
        admission: Admission,
    }
    let mode = super::testing::mode("sign_in_url = 'https://idp.example.test/start'");
    assert_eq!(mode.admission(), Admission::Open);
    for (raw, expected) in [
        ("", Admission::Open),
        ("admission = 'open'", Admission::Open),
        ("admission = 'invited'", Admission::Invited),
    ] {
        let (decoded, _) = settings(raw);
        assert_eq!(
            decoded
                .decode::<WithAdmission>()
                .expect("admission")
                .admission,
            expected,
            "{raw}"
        );
    }
    for (bad, reason) in [
        (
            format!("admission = '{SECRET}'"),
            "must be `open` or `invited`",
        ),
        ("admission = 9".to_owned(), "unsupported value"),
    ] {
        let (decoded, _) = settings(&bad);
        let Err(error) = decoded.decode::<WithAdmission>() else {
            panic!("{bad}: expected a refusal");
        };
        assert_eq!((error.field(), error.reason()), ("admission", reason));
        assert!(!error.to_string().contains(SECRET));
    }
}

/// The test mode's `same_site` setting decodes directly into [`SameSite`]
/// without repeating rejected values.
#[test]
fn test_mode_same_site_decodes_without_repeating_values() {
    for (extra, expected) in [
        ("", SameSite::Lax),
        ("same_site = 'lax'", SameSite::Lax),
        ("same_site = 'none'", SameSite::None),
    ] {
        let mode = super::testing::mode(&format!(
            "sign_in_url = 'https://idp.example.test/start'\n{extra}"
        ));
        assert_eq!(mode.same_site(), expected, "{extra}");
    }
    for (bad, reason) in [
        (
            format!("sign_in_url = 'https://idp.example.test/'\nsame_site = '{SECRET}'"),
            "must be `lax` or `none`",
        ),
        (
            "sign_in_url = 'https://idp.example.test/'\nsame_site = 7".to_owned(),
            "unsupported value",
        ),
    ] {
        let (built, environment) = settings(&bad);
        let Err(error) = TestModeFactory.build(&built, &environment) else {
            panic!("{bad}: expected a refusal");
        };
        assert_eq!((error.field(), error.reason()), ("same_site", reason));
        assert!(!error.to_string().contains(SECRET));
    }
}
