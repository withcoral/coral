//! A sign-in mode that is no real protocol, for tests of the contract and of
//! core.
//!
//! Its settings are `sign_in_url`, which must be `https`; `refuse`, which
//! refuses every check with `test_refused`; `first_owner`, the `NameID` of
//! the first Owner; `same_site`, `"lax"` (the default) or `"none"`; and
//! `hide_static_assets`, which makes it serve no static asset. Its
//! begin URL is `sign_in_url` with the sign-in's value as `sign_in` and
//! Coral's URL as `return_to`. It answers a GET and a POST at `answer`, the
//! POST's body at most [`BODY_LIMIT`] bytes, and a GET at `page` that renders
//! an HTML form naming the client. A request names its sign-in by `sign_in`
//! and its person by `person`, or Coral's own User ID by `user_id`, in the
//! query or a form body; a request with
//! `retry` answers with the page again so the sign-in stays open. A
//! request that names no sign-in is refused, where core answers it, with
//! `test_not_requested`, and one whose cookie core lacks with
//! `test_no_sign_in`. It serves the static asset `about`, which names Coral's
//! URL, and logs one line when the server starts.

use std::borrow::Cow;
use std::sync::Arc;

use coral_db::{Clock, UnixNanos};
use serde::Deserialize;
use url::Url;

use crate::{
    Checked, ModeEnvironment, ModeName, ModeRequest, ModeSettings, ModeUrl, Named, Page,
    PersonIdentifier, ProvenPerson, Refusal, RequestMethod, SameSite, SettingError, SignInClient,
    SignInMode, SignInModeFactory, SignInValue, StaticAsset, UserId, refusal_code,
};

/// The most bytes of body the test mode's POST reads.
pub const BODY_LIMIT: usize = 1024;

/// The media type of the test mode's static asset `about`.
pub const ABOUT_MEDIA_TYPE: &str = "text/plain; charset=utf-8";

/// Builds the test mode, named `test`, a mode of every Edition.
pub struct TestModeFactory;

/// The test mode of `settings`, a TOML table, for a Coral at
/// `https://coral.example.test/`.
///
/// # Panics
/// When `settings` is not TOML, or the test mode refuses it.
#[must_use]
pub fn mode(settings: &str) -> Arc<dyn SignInMode> {
    let settings = ModeSettings::new(toml::from_str(settings).expect("TOML settings"));
    let environment =
        ModeEnvironment::new(Url::parse("https://coral.example.test/").expect("Coral's URL"));
    TestModeFactory
        .build(&settings, &environment)
        .unwrap_or_else(|error| panic!("{error}"))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    sign_in_url: String,
    #[serde(default)]
    refuse: bool,
    #[serde(default)]
    first_owner: Option<String>,
    #[serde(default, deserialize_with = "deserialize_same_site")]
    same_site: SameSite,
    #[serde(default)]
    hide_static_assets: bool,
}

fn deserialize_same_site<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<SameSite, D::Error> {
    let value = String::deserialize(deserializer)?;
    match value.as_str() {
        "lax" => Ok(SameSite::Lax),
        "none" => Ok(SameSite::None),
        _ => Err(serde::de::Error::custom("must be `lax` or `none`")),
    }
}

struct TestMode {
    sign_in_url: Url,
    refuse: bool,
    first_owner: Option<String>,
    same_site: SameSite,
    hide_static_assets: bool,
    coral_url: Url,
}

impl SignInModeFactory for TestModeFactory {
    fn name(&self) -> ModeName {
        ModeName("test")
    }

    fn build(
        &self,
        settings: &ModeSettings,
        environment: &ModeEnvironment,
    ) -> Result<Arc<dyn SignInMode>, SettingError> {
        let settings: Settings = settings.decode()?;
        let sign_in_url = Url::parse(&settings.sign_in_url)
            .map_err(|_error| SettingError::new("sign_in_url", "must be a URL"))?;
        if sign_in_url.scheme() != "https" {
            return Err(SettingError::new("sign_in_url", "must be https"));
        }
        Ok(Arc::new(TestMode {
            sign_in_url,
            refuse: settings.refuse,
            first_owner: settings.first_owner,
            same_site: settings.same_site,
            hide_static_assets: settings.hide_static_assets,
            coral_url: environment.coral_url.clone(),
        }))
    }
}

#[async_trait::async_trait]
impl SignInMode for TestMode {
    fn urls(&self) -> Vec<ModeUrl> {
        vec![
            ModeUrl::get("answer"),
            ModeUrl::post("answer", BODY_LIMIT),
            ModeUrl::get("page"),
        ]
    }

    fn static_assets(&self) -> Vec<StaticAsset> {
        vec![StaticAsset::new(
            "about",
            ABOUT_MEDIA_TYPE,
            format!("the test sign-in mode of {}", self.coral_url),
        )]
    }

    fn serves_static_assets(&self) -> bool {
        !self.hide_static_assets
    }

    fn started(&self, _now: UnixNanos) {
        tracing::info!("the test sign-in mode started");
    }

    fn same_site(&self) -> SameSite {
        self.same_site
    }

    async fn begin(&self, sign_in: &SignInValue, _now: UnixNanos) -> Result<Url, Refusal> {
        let mut url = self.sign_in_url.clone();
        url.query_pairs_mut()
            .append_pair("sign_in", sign_in.as_str())
            .append_pair("return_to", self.coral_url.as_str());
        Ok(url)
    }

    fn names(&self, request: &ModeRequest<'_>, now: UnixNanos) -> Named {
        let mut values = values(request, "sign_in");
        match (values.next(), values.next()) {
            (None, _) => Named::NoSignIn(Refusal::new(refusal_code!("test_not_requested"), now)),
            (Some(value), None) => Named::SignIn(SignInValue::new(value.into_owned())),
            (Some(_), Some(_)) => {
                Named::Refused(Refusal::new(refusal_code!("test_malformed"), now))
            }
        }
    }

    fn no_sign_in_cookie(&self, now: UnixNanos) -> Refusal {
        Refusal::new(refusal_code!("test_no_sign_in"), now)
    }

    async fn check(
        &self,
        request: &ModeRequest<'_>,
        sign_in: &SignInValue,
        client: &SignInClient<'_>,
        clock: &dyn Clock,
    ) -> Result<Checked, Refusal> {
        let now = clock.now();
        if values(request, "sign_in").next().as_deref() != Some(sign_in.as_str()) {
            return Err(Refusal::new(refusal_code!("test_mismatch"), now));
        }
        if self.refuse {
            return Err(Refusal::new(refusal_code!("test_refused"), now));
        }
        if request.segment == "page" && request.method == RequestMethod::Get {
            return Ok(Checked::Page(render_page(sign_in, *client, None)));
        }
        if let Some(message) = values(request, "retry").next() {
            return Ok(Checked::Page(render_page(sign_in, *client, Some(&message))));
        }
        match (
            values(request, "person").next(),
            values(request, "user_id").next(),
        ) {
            (Some(person), None) if !person.trim().is_empty() => Ok(Checked::Person(
                ProvenPerson::name_id(person.clone().into_owned())
                    .with_display_name(Some(person.into_owned()))
                    .with_observed_at(now),
            )),
            (None, Some(user_id)) => UserId::parse(&user_id)
                .map(|user_id| Checked::Person(ProvenPerson::user_id(user_id)))
                .map_err(|_error| Refusal::new(refusal_code!("test_malformed"), now)),
            _ => Err(Refusal::new(refusal_code!("test_malformed"), now)),
        }
    }

    fn first_owner(&self) -> Option<PersonIdentifier<'_>> {
        self.first_owner.as_deref().map(PersonIdentifier::NameId)
    }
}

/// Each value of `name` in the request's query, then in its form body.
fn values<'a>(request: &ModeRequest<'a>, name: &'a str) -> impl Iterator<Item = Cow<'a, str>> {
    url::form_urlencoded::parse(request.query.as_bytes())
        .chain(url::form_urlencoded::parse(request.body))
        .filter(move |(key, _)| key == name)
        .map(|(_, value)| value)
}

fn render_page(sign_in: &SignInValue, client: SignInClient<'_>, message: Option<&str>) -> Page {
    let client_line = match client.name() {
        Some(name) => format!("<p>Client: {}</p>", escape_html(name)),
        None => "<p>Sign in to Coral</p>".to_owned(),
    };
    let message_line = match message {
        Some(text) if !text.is_empty() => format!("<p>{}</p>", escape_html(text)),
        _ => String::new(),
    };
    Page::new(format!(
        "<!doctype html><html><body>{client_line}{message_line}\
         <form method=\"post\" action=\"/auth/test/answer\">\
         <input type=\"hidden\" name=\"sign_in\" value=\"{}\">\
         <input type=\"text\" name=\"person\" required>\
         <button type=\"submit\">Sign in</button>\
         </form></body></html>",
        escape_html(sign_in.as_str()),
    ))
}

fn escape_html(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for character in value.chars() {
        escaped.push_str(match character {
            '&' => "&amp;",
            '<' => "&lt;",
            '>' => "&gt;",
            '"' => "&quot;",
            '\'' => "&#39;",
            _ => {
                escaped.push(character);
                continue;
            }
        });
    }
    escaped
}
