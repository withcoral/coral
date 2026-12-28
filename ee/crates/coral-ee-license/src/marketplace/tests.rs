// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

//! An AWS Marketplace Agreement as an Edition source, against a fake AWS
//! License Manager and a test database.

#![expect(
    clippy::indexing_slicing,
    reason = "tests index known requests and JSON bodies"
)]

use std::ffi::OsString;
use std::sync::Arc;
use std::time::Duration;

use chrono::NaiveDate;
use coral_credentials::Secret;
use coral_db::UnixNanos;
use coral_edition::{
    AGREEMENT_RECHECK_INTERVAL, AwsMarketplace, ContractEnds, ContractKey, Edition, EditionSource,
    EnterpriseFeature, EnterpriseFeatureId, FeatureState, LicenseNotice, LicenseSources,
    Marketplace, MarketplaceCheck, NoticeLevel, ProductId,
};
use coral_outbound::{DestinationPolicy, NetworkAccess};
use coral_test_support::{ManualClock, TestDatabase};
use pasetors::keys::{AsymmetricKeyPair, Generate};
use pasetors::paserk::{FormatAsPaserk, Id};
use pasetors::version4::{PublicToken, V4};
use serde_json::json;
use wiremock::matchers::{header, method};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::aws::{self, Failure};
use super::{MarketplaceRefusal, SavedEnd};
use crate::{Build, Keys, LicensedEdition, Refusal};

const PRODUCT: &str = "prod-q653n3a26keu6";
const LICENSE_ARN: &str =
    "arn:aws:license-manager::294406891311:license:l-0123456789abcdef0123456789abcdef";
const TOKEN: &str = "consumption-token";

/// 2027-01-15, the end of the agreement License Manager reports.
const END: &str = "2027-01-15T12:30:00.000Z";

/// The agreement License Manager's license names in its `agreementUrl`.
const AGREEMENT: &str = "agmt-4vtgkb0rpmczw9mxd9nfg8xwm";

/// The key the Enterprise listing's agreement is saved under.
fn contract() -> ContractKey {
    ContractKey::new("aws-marketplace", PRODUCT)
}

fn date(text: &str) -> NaiveDate {
    NaiveDate::parse_from_str(text, "%Y-%m-%d").expect(text)
}

/// `text`, an instant in RFC 3339, as the database keeps it.
fn instant(text: &str) -> UnixNanos {
    UnixNanos::new(
        chrono::DateTime::parse_from_rfc3339(text)
            .expect(text)
            .timestamp_nanos_opt()
            .expect("in range"),
    )
}

/// A development build, dated `release_date`, that trusts `signer`. Only a
/// build that is not released takes the fake License Manager's endpoint.
fn build(release_date: &str, signer: &Signer) -> LicensedEdition {
    build_as(Build::Development(date(release_date)), signer)
}

fn build_as(build: Build, signer: &Signer) -> LicensedEdition {
    LicensedEdition::new(Keys::new(&[&signer.public()], &[]).expect("keys"), build)
        .with_checkout_retries(vec![Duration::ZERO])
}

/// A throwaway License signing key.
struct Signer(AsymmetricKeyPair<V4>);

impl Signer {
    fn new() -> Self {
        Self(AsymmetricKeyPair::<V4>::generate().expect("key pair"))
    }

    fn public(&self) -> String {
        let mut paserk = String::new();
        self.0.public.fmt(&mut paserk).expect("format");
        paserk
    }

    /// A Commercial License that expires on `exp_date`.
    fn license(&self, exp_date: &str) -> Secret {
        let mut kid = String::new();
        Id::from(&self.0.public).fmt(&mut kid).expect("format");
        let payload = json!({
            "v": 1,
            "kind": "commercial",
            "lid": "lic_01",
            "customer": "Acme Corp",
            "iat": "2026-01-02T03:04:05Z",
            "exp_date": exp_date,
        });
        let token = PublicToken::sign(
            &self.0.secret,
            payload.to_string().as_bytes(),
            Some(json!({ "kid": kid }).to_string().as_bytes()),
            Some(b"coral-license"),
        )
        .expect("sign");
        Secret::new(token).expect("one line")
    }
}

/// A deployment: its database, and the fake License Manager it calls.
struct Deployment {
    db: TestDatabase,
    aws: MockServer,
    /// The clock every Coral Instance of the deployment reads.
    clock: Arc<ManualClock>,
}

impl Deployment {
    async fn new() -> Self {
        Self {
            db: TestDatabase::new(coral_db::migration_plan()).await.unwrap(),
            aws: MockServer::start().await,
            clock: Arc::new(ManualClock::starting_at(instant("2026-12-17T09:00:00Z"))),
        }
    }

    fn ends(&self) -> ContractEnds {
        ContractEnds::new(self.db.database())
    }

    /// The check of `[license.aws_marketplace]`, calling `endpoint`.
    fn check_at(&self, endpoint: &str) -> MarketplaceCheck {
        let vars = [
            ("AWS_ACCESS_KEY_ID", "AKIDCORALTEST"),
            ("AWS_SECRET_ACCESS_KEY", "secret-access-key"),
            ("AWS_CONFIG_FILE", "/nonexistent/aws/config"),
            (
                "AWS_SHARED_CREDENTIALS_FILE",
                "/nonexistent/aws/credentials",
            ),
            ("AWS_EC2_METADATA_DISABLED", "true"),
        ];
        MarketplaceCheck {
            marketplace: Marketplace::Aws {
                settings: AwsMarketplace {
                    product_id: ProductId::parse(PRODUCT).unwrap(),
                    region: coral_aws::Region::parse("eu-west-2").unwrap(),
                    endpoint: Some(url::Url::parse(endpoint).unwrap()),
                },
                environment: coral_aws::Environment::snapshot(
                    vars.map(|(name, value)| (OsString::from(name), OsString::from(value))),
                ),
            },
            ends: self.ends(),
            policy: DestinationPolicy::new(NetworkAccess::HttpAndHttps, NetworkAccess::Deny),
            clock: self.clock.clone(),
        }
    }

    fn check(&self) -> MarketplaceCheck {
        self.check_at(&format!("{}/", self.aws.uri()))
    }

    /// License Manager answers each call as an entitled account's would.
    async fn entitled(&self) {
        self.entitled_with(json!([
            {"Name": "productSKU", "Value": PRODUCT},
            {
                "Name": "agreementUrl",
                "Value": format!("https://aws.amazon.com/marketplace/agreements/{AGREEMENT}"),
            },
        ]))
        .await;
    }

    /// License Manager answers each call as an entitled account's would,
    /// with `metadata` as the license's `LicenseMetadata`.
    async fn entitled_with(&self, metadata: serde_json::Value) {
        self.answer(
            "CheckoutLicense",
            ResponseTemplate::new(200).set_body_json(json!({
                "CheckoutType": "PROVISIONAL",
                "LicenseConsumptionToken": TOKEN,
                "EntitlementsAllowed": [{"Name": "enterprise", "Unit": "Count", "Value": "1"}],
                "LicenseArn": LICENSE_ARN,
                "IssuedAt": "2026-12-17T09:00:00.000Z",
                "Expiration": "2026-12-17T10:00:00.000Z",
            })),
        )
        .await;
        self.answer(
            "GetLicense",
            ResponseTemplate::new(200).set_body_json(json!({
                "License": {
                    "LicenseArn": LICENSE_ARN,
                    "ProductSKU": PRODUCT,
                    "Validity": {"Begin": "2026-01-15T12:30:00.000Z", "End": END},
                    "LicenseMetadata": metadata,
                }
            })),
        )
        .await;
        // AWS documents CheckInLicense's answer as an empty body.
        self.answer("CheckInLicense", ResponseTemplate::new(200))
            .await;
    }

    /// License Manager reports `end` from now on, as after a renewal.
    async fn renewed(&self, end: &str) {
        self.answer_first(
            "GetLicense",
            ResponseTemplate::new(200).set_body_json(json!({
                "License": {"Validity": {"Begin": "2026-01-15T12:30:00.000Z", "End": end}}
            })),
            None,
        )
        .await;
    }

    /// License Manager answers `operation` with `response`, `times` times
    /// or else always, before any answer [`Self::answer`] mounted.
    async fn answer_first(&self, operation: &str, response: ResponseTemplate, times: Option<u64>) {
        let mock = Mock::given(method("POST"))
            .and(header(
                "x-amz-target",
                format!("AWSLicenseManager.{operation}").as_str(),
            ))
            .respond_with(response)
            .with_priority(1);
        let mock = match times {
            Some(times) => mock.up_to_n_times(times),
            None => mock,
        };
        mock.mount(&self.aws).await;
    }

    /// The next hour's recheck is due. Returns the instant it reads.
    fn next_hour(&self) -> UnixNanos {
        self.clock.advance(AGREEMENT_RECHECK_INTERVAL);
        coral_db::Clock::now(self.clock.as_ref())
    }

    /// License Manager answers `operation` with `response`.
    async fn answer(&self, operation: &str, response: ResponseTemplate) {
        Mock::given(method("POST"))
            .and(header(
                "x-amz-target",
                format!("AWSLicenseManager.{operation}").as_str(),
            ))
            .respond_with(response)
            .mount(&self.aws)
            .await;
    }

    /// The calls of `operation` License Manager received.
    async fn calls(&self, operation: &str) -> Vec<serde_json::Value> {
        let target = format!("AWSLicenseManager.{operation}");
        self.aws
            .received_requests()
            .await
            .unwrap_or_default()
            .iter()
            .filter(|request| {
                request
                    .headers
                    .get("x-amz-target")
                    .is_some_and(|value| value == target.as_str())
            })
            .map(|request| serde_json::from_slice(&request.body).expect("a JSON body"))
            .collect()
    }
}

/// An AWS error answer of `code`, saying `message`.
fn failure(status: u16, code: &str, message: &str) -> ResponseTemplate {
    ResponseTemplate::new(status)
        .insert_header("x-amzn-errortype", code)
        .set_body_json(json!({"__type": code, "message": message}))
}

/// A loopback origin that holds its port and closes every connection without
/// answering, so no other listener can bind the port while a test uses it.
struct ClosedOrigin {
    uri: String,
    accept: tokio::task::JoinHandle<()>,
}

impl ClosedOrigin {
    async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("http://{}/", listener.local_addr().unwrap());
        let accept = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                drop(stream);
            }
        });
        Self { uri, accept }
    }

    fn uri(&self) -> &str {
        &self.uri
    }
}

impl Drop for ClosedOrigin {
    fn drop(&mut self) {
        self.accept.abort();
    }
}

async fn apply(
    edition: &LicensedEdition,
    license: Option<&Secret>,
    check: Option<MarketplaceCheck>,
) -> Result<Vec<LicenseNotice>, Refusal> {
    edition
        .apply_sources(
            LicenseSources {
                license,
                marketplace: check,
            },
            date("2026-12-17"),
        )
        .await
}

/// The failure and saved end of a refusal that says the check failed.
fn unchecked(refusal: &Refusal) -> (&Failure, &SavedEnd) {
    match refusal {
        Refusal::Marketplace(MarketplaceRefusal::Unchecked {
            listing,
            failure,
            saved,
        }) if **listing == aws::LISTING => (failure, saved),
        other => panic!("not a failed AWS check: {other:?}"),
    }
}

fn says(notices: &[LicenseNotice], level: NoticeLevel, text: &str) -> bool {
    notices
        .iter()
        .any(|notice| notice.level == level && notice.message.contains(text))
}

// Catches: a checkout that does not turn on Enterprise and every Enterprise
// Feature, a notice that does not name the agreement and its end, an end
// date not saved for the other Coral Instances, a renewal that keeps the end
// it replaced, a unit kept for an hour so that no other Coral Instance can
// check, or a checkout AWS would not accept for the listing.
#[tokio::test]
async fn a_checkout_turns_on_enterprise_saves_the_end_and_checks_the_unit_back_in() {
    let deployment = Deployment::new().await;
    deployment.entitled().await;
    // An earlier check saved the end the agreement had before its renewal.
    deployment
        .ends()
        .save(&contract(), instant("2026-12-31T00:00:00Z"))
        .await
        .unwrap();
    let edition = build("2027-01-15", &Signer::new());

    let notices = apply(&edition, None, Some(deployment.check()))
        .await
        .expect("an entitled account");

    assert_eq!(edition.edition(), Edition::Enterprise);
    let features = [
        EnterpriseFeature::new(EnterpriseFeatureId::new("one"), "One"),
        EnterpriseFeature::new(EnterpriseFeatureId::new("two"), "Two"),
    ];
    assert!(
        edition
            .report(&features)
            .features
            .iter()
            .all(|(_, state)| *state == FeatureState::Enabled)
    );
    assert_eq!(
        deployment.ends().read(&contract()).await.unwrap(),
        Some(instant(END))
    );
    // The operator can name the agreement and its end to support.
    assert!(
        says(&notices, NoticeLevel::Info, "2027-01-15"),
        "{notices:?}"
    );
    assert!(says(&notices, NoticeLevel::Info, AGREEMENT), "{notices:?}");
    // The unit went back, so nothing warns that it is held.
    assert!(
        !says(&notices, NoticeLevel::Warning, "60 minutes"),
        "{notices:?}"
    );
    let checkouts = deployment.calls("CheckoutLicense").await;
    assert_eq!(checkouts.len(), 1);
    let checkout = &checkouts[0];
    assert_eq!(checkout["ProductSKU"], PRODUCT);
    assert_eq!(checkout["CheckoutType"], "PROVISIONAL");
    assert_eq!(
        checkout["KeyFingerprint"],
        "aws:294406891311:AWS/Marketplace:issuer-fingerprint"
    );
    assert_eq!(
        checkout["Entitlements"],
        json!([{"Name": "enterprise", "Unit": "Count", "Value": "1"}])
    );
    assert_eq!(
        deployment.calls("GetLicense").await,
        [json!({"LicenseArn": LICENSE_ARN})]
    );
    assert_eq!(
        deployment.calls("CheckInLicense").await,
        [json!({"LicenseConsumptionToken": TOKEN})]
    );
    // Each call is signed for License Manager in the region Coral runs in.
    let requests = deployment.aws.received_requests().await.unwrap();
    assert!(requests.iter().all(|request| {
        request.headers["authorization"]
            .to_str()
            .unwrap()
            .contains("/eu-west-2/license-manager/aws4_request")
    }));
}

// Catches: a check that fails because the license names no agreement Coral
// reads: metadata only names the agreement, so it must not decide the
// Edition.
#[tokio::test]
async fn a_license_with_no_agreement_url_coral_reads_still_sets_the_edition() {
    for (case, metadata) in [
        (
            "no agreementUrl",
            json!([{"Name": "productSKU", "Value": PRODUCT}]),
        ),
        ("no metadata", serde_json::Value::Null),
        (
            "entries without a value",
            json!([{"Name": "agreementUrl"}, {"Name": "other", "Value": null}, "odd"]),
        ),
        (
            "an agreementUrl that is not text",
            json!([{"Name": "agreementUrl", "Value": 7}]),
        ),
    ] {
        let deployment = Deployment::new().await;
        deployment.entitled_with(metadata).await;
        let edition = build("2027-01-15", &Signer::new());

        let notices = apply(&edition, None, Some(deployment.check()))
            .await
            .expect(case);

        assert_eq!(edition.edition(), Edition::Enterprise, "{case}");
        assert!(
            says(&notices, NoticeLevel::Info, "2027-01-15"),
            "{case}: {notices:?}"
        );
        assert!(
            !says(&notices, NoticeLevel::Warning, "could not check"),
            "{case}: {notices:?}"
        );
        assert!(
            !says(&notices, NoticeLevel::Info, "agmt-"),
            "{case}: {notices:?}"
        );
    }
}

// Catches: an agreement ID Coral misses in a URL that names one, or text it
// logs from a URL that names none.
#[test]
fn the_agreement_id_is_an_agmt_segment_or_query_value_of_its_url() {
    // The longest ID Coral logs: `agmt-` and 64 letters and digits.
    let longest = format!("agmt-{}", "a".repeat(64));
    for (url, expected) in [
        (
            format!("https://aws.amazon.com/marketplace/agreements/{AGREEMENT}"),
            Some(AGREEMENT),
        ),
        (
            format!("https://aws.amazon.com/marketplace/agreements/{AGREEMENT}/"),
            Some(AGREEMENT),
        ),
        (
            format!("https://aws.amazon.com/marketplace/library?agreementId={AGREEMENT}"),
            Some(AGREEMENT),
        ),
        (
            "https://aws.amazon.com/marketplace/library".to_owned(),
            None,
        ),
        (format!("see {AGREEMENT} in the console"), None),
        ("https://aws.amazon.com/agmt-%3Cscript%3E".to_owned(), None),
        ("https://aws.amazon.com/agmt-".to_owned(), None),
        (
            format!("https://aws.amazon.com/{longest}"),
            Some(longest.as_str()),
        ),
        (format!("https://aws.amazon.com/{longest}a"), None),
    ] {
        assert_eq!(aws::agreement_id(&url).as_deref(), expected, "{url}");
    }
}

// Catches: a Coral Instance that refuses to start while AWS is down, though
// another saved an end that covers its build.
#[tokio::test]
async fn a_saved_end_that_covers_the_build_starts_enterprise_while_aws_is_unreachable() {
    let deployment = Deployment::new().await;
    deployment
        .ends()
        .save(&contract(), instant(END))
        .await
        .unwrap();
    let edition = build("2027-01-15", &Signer::new());
    let unreachable = ClosedOrigin::start().await;

    let notices = apply(&edition, None, Some(deployment.check_at(unreachable.uri())))
        .await
        .expect("a covering saved end");

    assert_eq!(edition.edition(), Edition::Enterprise);
    assert!(
        says(&notices, NoticeLevel::Warning, "network access"),
        "{notices:?}"
    );
    // Only the end is saved, so a start on it names no agreement.
    assert!(
        says(&notices, NoticeLevel::Info, "2027-01-15"),
        "{notices:?}"
    );
    assert!(!says(&notices, NoticeLevel::Info, "agmt-"), "{notices:?}");
}

// Catches: a refusal that does not name the fix for its failure, or one that
// does not point a buyer who won't let Coral call AWS to a direct contract.
#[tokio::test]
async fn with_no_covering_end_coral_refuses_to_start_and_names_the_fix() {
    let unreachable = ClosedOrigin::start().await;
    let is_unreachable: fn(&Failure) -> bool =
        |failure| matches!(failure, Failure::Unreachable { .. });
    let saved_before = SavedEnd::Before(date("2027-01-14"));
    for (case, answer, endpoint, saved, failure, saved_end, fix) in [
        (
            "no service-linked role",
            Some(failure(
                400,
                "AccessDeniedException",
                "Service role not found. Create the service-linked role.",
            )),
            None,
            None,
            (|failure| *failure == Failure::ServiceLinkedRole) as fn(&Failure) -> bool,
            &SavedEnd::Missing,
            "service-linked role",
        ),
        (
            "IAM",
            Some(failure(400, "AccessDeniedException", "not authorized")),
            None,
            None,
            |failure| *failure == Failure::Permission,
            &SavedEnd::Missing,
            "AWSLicenseManagerConsumptionPolicy",
        ),
        (
            "no network route",
            None,
            Some(unreachable.uri()),
            None,
            is_unreachable,
            &SavedEnd::Missing,
            "network access",
        ),
        (
            "no entitlement",
            Some(failure(
                400,
                "NoEntitlementsAllowedException",
                "No entitlements allowed",
            )),
            None,
            None,
            |failure| matches!(failure, Failure::NoEntitlement { .. }),
            &SavedEnd::Missing,
            "entitlement",
        ),
        (
            "a saved end before the build",
            None,
            Some(unreachable.uri()),
            Some("2027-01-14T23:59:59Z"),
            is_unreachable,
            &saved_before,
            "network access",
        ),
        (
            "a timeout with no error code",
            Some(ResponseTemplate::new(408)),
            None,
            None,
            is_unreachable,
            &SavedEnd::Missing,
            "network access",
        ),
    ] {
        let deployment = Deployment::new().await;
        if let Some(answer) = answer {
            deployment.answer("CheckoutLicense", answer).await;
        }
        if let Some(saved) = saved {
            deployment
                .ends()
                .save(&contract(), instant(saved))
                .await
                .unwrap();
        }
        let check = match endpoint {
            Some(endpoint) => deployment.check_at(endpoint),
            None => deployment.check(),
        };
        let edition = build("2027-01-15", &Signer::new());

        let refusal = apply(&edition, None, Some(check)).await.expect_err(case);

        let (found, found_saved) = unchecked(&refusal);
        assert!(failure(found), "{case}: {found:?}");
        assert_eq!(found_saved, saved_end, "{case}");
        let message = refusal.to_string();
        for text in [fix, "direct contract", "[license.aws_marketplace]"] {
            assert!(message.contains(text), "{case}: {text:?} in {message}");
        }
        assert_eq!(edition.edition(), Edition::Community, "{case}");
        assert!(
            deployment.calls("CheckInLicense").await.is_empty(),
            "{case}: nothing was checked out"
        );
    }
}

// Catches: an end too far off to keep as an instant that starts Coral
// without saving it, so that other Coral Instances cannot start on it.
#[tokio::test]
async fn an_end_coral_cannot_keep_is_refused_as_a_malformed_answer() {
    let deployment = Deployment::new().await;
    Mock::given(method("POST"))
        .and(header("x-amz-target", "AWSLicenseManager.GetLicense"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "License": {"Validity": {"Begin": "2026-01-15T12:30:00.000Z", "End": "2300-01-01T00:00:00Z"}}
        })))
        .with_priority(1)
        .mount(&deployment.aws)
        .await;
    deployment.entitled().await;
    let edition = build("2027-01-15", &Signer::new());

    let refusal = apply(&edition, None, Some(deployment.check()))
        .await
        .expect_err("an end past 2262");

    assert_eq!(
        unchecked(&refusal),
        (&Failure::Malformed, &SavedEnd::Missing)
    );
    assert_eq!(edition.edition(), Edition::Community);
    assert_eq!(deployment.ends().read(&contract()).await.unwrap(), None);
    assert_eq!(deployment.calls("CheckInLicense").await.len(), 1);
}

// Catches: a refusal that hides that the saved end could not be read, so the
// operator looks for a missing end instead of a database fault.
#[tokio::test]
async fn a_saved_end_that_cannot_be_read_refuses_and_says_so() {
    let deployment = Deployment::new().await;
    deployment
        .db
        .execute_fixture_sql("DROP TABLE edition_contract_ends")
        .await
        .unwrap();
    let edition = build("2027-01-15", &Signer::new());
    let unreachable = ClosedOrigin::start().await;

    let refusal = apply(&edition, None, Some(deployment.check_at(unreachable.uri())))
        .await
        .expect_err("no end to start on");

    let (failure, saved) = unchecked(&refusal);
    assert!(
        matches!(failure, Failure::Unreachable { .. }),
        "{failure:?}"
    );
    assert!(matches!(saved, SavedEnd::Unreadable(_)), "{saved:?}");
    assert!(
        refusal
            .to_string()
            .contains("could not read the end it saved"),
        "{refusal}"
    );
    assert_eq!(edition.edition(), Edition::Community);
}

// Catches: a unit left checked out that gives no warning because GetLicense
// failed too.
#[tokio::test]
async fn a_unit_left_checked_out_warns_when_the_end_cannot_be_read() {
    let deployment = Deployment::new().await;
    for operation in ["GetLicense", "CheckInLicense"] {
        Mock::given(method("POST"))
            .and(header(
                "x-amz-target",
                format!("AWSLicenseManager.{operation}"),
            ))
            .respond_with(ResponseTemplate::new(503))
            .with_priority(1)
            .mount(&deployment.aws)
            .await;
    }
    deployment.entitled().await;
    deployment
        .ends()
        .save(&contract(), instant(END))
        .await
        .unwrap();
    let edition = build("2027-01-15", &Signer::new());

    let notices = apply(&edition, None, Some(deployment.check()))
        .await
        .expect("the saved end covers the build");

    assert!(
        says(&notices, NoticeLevel::Warning, "60 minutes"),
        "{notices:?}"
    );
    assert_eq!(edition.edition(), Edition::Enterprise);
}

// Catches: a build released after the agreement ended that starts as
// Community, so a rolling deploy retires the covered build (ADR 0038).
#[tokio::test]
async fn a_build_released_after_the_agreement_ends_refuses_to_start() {
    let deployment = Deployment::new().await;
    deployment.entitled().await;
    let edition = build("2027-01-16", &Signer::new());

    let refusal = apply(&edition, None, Some(deployment.check()))
        .await
        .expect_err("released the day after the end");

    assert_eq!(
        refusal,
        Refusal::Marketplace(MarketplaceRefusal::Ended {
            listing: &aws::LISTING,
            end: date("2027-01-15"),
            release_date: date("2027-01-16"),
        })
    );
    assert!(refusal.to_string().contains("direct contract"), "{refusal}");
    assert_eq!(edition.edition(), Edition::Community);
    assert_eq!(deployment.calls("CheckInLicense").await.len(), 1);
}

// Catches: a Coral Instance that refuses to start because another held the
// license's one unit for the moment of its own check.
#[tokio::test]
async fn a_checkout_refused_while_another_instance_holds_the_unit_is_retried() {
    let deployment = Deployment::new().await;
    Mock::given(method("POST"))
        .and(header("x-amz-target", "AWSLicenseManager.CheckoutLicense"))
        .respond_with(failure(
            400,
            "NoEntitlementsAllowedException",
            "maximum count reached",
        ))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&deployment.aws)
        .await;
    deployment.entitled().await;
    let edition = build("2027-01-15", &Signer::new());

    apply(&edition, None, Some(deployment.check()))
        .await
        .expect("the second checkout");

    assert_eq!(edition.edition(), Edition::Enterprise);
    assert_eq!(deployment.calls("CheckoutLicense").await.len(), 2);
}

// Catches: a start refused because the unit could not be handed back, though
// the check found the agreement.
#[tokio::test]
async fn a_failed_check_in_warns_and_still_starts_enterprise() {
    let deployment = Deployment::new().await;
    Mock::given(method("POST"))
        .and(header("x-amz-target", "AWSLicenseManager.CheckInLicense"))
        .respond_with(failure(500, "ServerInternalException", "down"))
        .with_priority(1)
        .mount(&deployment.aws)
        .await;
    deployment.entitled().await;
    let edition = build("2027-01-15", &Signer::new());

    let notices = apply(&edition, None, Some(deployment.check()))
        .await
        .expect("the agreement covers the build");

    assert_eq!(edition.edition(), Edition::Enterprise);
    assert!(
        says(&notices, NoticeLevel::Warning, "60 minutes"),
        "{notices:?}"
    );
}

// Catches: a License and an AWS Marketplace Agreement that refuse the start
// when only one of them covers the build, or that start it when neither
// does.
#[tokio::test]
async fn a_license_and_a_contract_start_enterprise_when_either_covers_the_build() {
    let signer = Signer::new();
    let covering = signer.license("2027-06-30");
    let expired = signer.license("2026-06-30");
    for (case, license, entitled, expected) in [
        ("both cover", &covering, true, Some(Edition::Enterprise)),
        (
            "the License alone",
            &covering,
            false,
            Some(Edition::Enterprise),
        ),
        (
            "the contract alone",
            &expired,
            true,
            Some(Edition::Enterprise),
        ),
        ("neither", &expired, false, None),
    ] {
        let deployment = Deployment::new().await;
        if entitled {
            deployment.entitled().await;
        } else {
            deployment
                .answer(
                    "CheckoutLicense",
                    failure(400, "NoEntitlementsAllowedException", "none"),
                )
                .await;
        }
        let edition = build("2027-01-01", &signer);

        let applied = apply(&edition, Some(license), Some(deployment.check())).await;

        if let Some(edition_expected) = expected {
            let notices = applied.expect(case);
            assert_eq!(edition.edition(), edition_expected, "{case}");
            if !entitled {
                assert!(
                    says(&notices, NoticeLevel::Warning, "entitlement"),
                    "{case}: {notices:?}"
                );
            }
        } else {
            let refusal = applied.expect_err(case);
            let Refusal::Neither {
                license,
                marketplace,
            } = &refusal
            else {
                panic!("{case}: {refusal:?}")
            };
            assert!(
                matches!(**license, Refusal::Expired { expiry, .. } if expiry == date("2026-06-30")),
                "{case}: {license:?}"
            );
            let marketplace = Refusal::Marketplace(marketplace.clone());
            let (found, _) = unchecked(&marketplace);
            assert!(
                matches!(found, Failure::NoEntitlement { .. }),
                "{case}: {found:?}"
            );
            assert_eq!(edition.edition(), Edition::Community, "{case}");
        }
    }
}

// Catches: an agreement nearing its end that gives no warning to renew.
#[tokio::test]
async fn an_agreement_ending_within_60_days_warns_to_renew() {
    let deployment = Deployment::new().await;
    deployment.entitled().await;
    let edition = build("2026-12-01", &Signer::new());

    // The check's day, 2026-12-17, is 29 days before the end.
    let notices = apply(&edition, None, Some(deployment.check()))
        .await
        .expect("covered");

    assert!(says(&notices, NoticeLevel::Warning, "Renew"), "{notices:?}");
}

// Catches: a released build that lets another seller's listing, or a server
// that is not AWS, set the Edition.
#[tokio::test]
async fn a_released_build_takes_only_the_enterprise_listing_from_aws_itself() {
    for (case, product_id, endpoint, expected, says) in [
        (
            "another listing",
            "prod-other1234",
            false,
            Failure::OtherProduct {
                product_id: ProductId::parse("prod-other1234").unwrap(),
            },
            "prod-q653n3a26keu6",
        ),
        (
            "a test endpoint",
            PRODUCT,
            true,
            Failure::TestEndpoint,
            "license.aws_marketplace.endpoint",
        ),
    ] {
        let signer = Signer::new();
        // A covering License does not hide settings that are refused.
        for license in [None, Some(signer.license("2027-06-30"))] {
            let deployment = Deployment::new().await;
            deployment.entitled().await;
            let mut check = deployment.check();
            let Marketplace::Aws { settings, .. } = &mut check.marketplace;
            settings.product_id = ProductId::parse(product_id).unwrap();
            if !endpoint {
                settings.endpoint = None;
            }
            let edition = build_as(Build::Released(date("2027-01-01")), &signer);

            let refusal = apply(&edition, license.as_ref(), Some(check))
                .await
                .expect_err(case);

            assert_eq!(
                unchecked(&refusal),
                (&expected, &SavedEnd::Missing),
                "{case}"
            );
            let message = refusal.to_string();
            assert!(message.contains(says), "{case}: {says:?} in {message}");
            assert_eq!(edition.edition(), Edition::Community, "{case}");
            assert!(
                deployment.aws.received_requests().await.unwrap().is_empty(),
                "{case}: nothing calls AWS"
            );
        }
    }
}

// Catches: a License alone that reaches for a Marketplace Agreement, so that
// a direct install calls AWS.
#[tokio::test]
async fn a_license_alone_sets_the_edition_without_calling_a_marketplace() {
    let deployment = Deployment::new().await;
    deployment.entitled().await;
    let signer = Signer::new();
    let edition = build("2027-01-01", &signer);

    let notices = apply(&edition, Some(&signer.license("2027-06-30")), None)
        .await
        .expect("a covering License");

    assert_eq!(edition.edition(), Edition::Enterprise);
    // Nothing about AWS is shown.
    assert!(
        notices.iter().all(|notice| !notice.message.contains("AWS")
            && !notice.message.contains("Marketplace")
            && !notice.message.contains("agmt-")),
        "{notices:?}"
    );
    assert!(deployment.aws.received_requests().await.unwrap().is_empty());
    assert_eq!(deployment.ends().read(&contract()).await.unwrap(), None);
}

// Catches: a renewal that a running Coral does not save until it restarts,
// so that a later start refuses on the old end, or a recheck that keeps the
// license's one unit.
#[tokio::test]
async fn an_hourly_recheck_saves_a_renewed_end_and_checks_the_unit_back_in() {
    let deployment = Deployment::new().await;
    deployment.entitled().await;
    let edition = build("2027-01-15", &Signer::new());
    apply(&edition, None, Some(deployment.check()))
        .await
        .expect("covered");
    deployment.renewed("2028-01-15T12:30:00.000Z").await;
    let checkouts = deployment.calls("CheckoutLicense").await.len();
    let check_ins = deployment.calls("CheckInLicense").await.len();

    let now = deployment.next_hour();
    let notices = edition.recheck_agreement(now).await;

    assert_eq!(
        deployment.ends().read(&contract()).await.unwrap(),
        Some(instant("2028-01-15T12:30:00.000Z"))
    );
    assert!(
        !notices
            .iter()
            .any(|notice| notice.level == NoticeLevel::Warning),
        "{notices:?}"
    );
    assert_eq!(edition.edition(), Edition::Enterprise);
    assert_eq!(
        deployment.calls("CheckoutLicense").await.len(),
        checkouts + 1
    );
    assert_eq!(
        deployment.calls("CheckInLicense").await.len(),
        check_ins + 1
    );
}

// Catches: Coral Instances that each call License Manager every hour, and
// race for the one unit, or a recheck that no Coral Instance makes.
#[tokio::test]
async fn one_coral_instance_calls_license_manager_per_recheck() {
    let deployment = Deployment::new().await;
    deployment.entitled().await;
    let one = build("2027-01-15", &Signer::new());
    let two = build("2027-01-15", &Signer::new());
    apply(&one, None, Some(deployment.check()))
        .await
        .expect("covered");
    let mut peer = deployment.check();
    peer.ends = ContractEnds::new(Arc::new(deployment.db.connect_peer().await.unwrap()));
    apply(&two, None, Some(peer)).await.expect("covered");
    let at_startup = deployment.calls("CheckoutLicense").await.len();

    for hour in 1..=2 {
        let now = deployment.next_hour();
        let (first, second) = tokio::join!(one.recheck_agreement(now), two.recheck_agreement(now));

        assert_eq!(
            deployment.calls("CheckoutLicense").await.len(),
            at_startup + hour,
            "hour {hour}: {first:?} {second:?}"
        );
    }
    assert_eq!(
        deployment.calls("CheckInLicense").await.len(),
        at_startup + 2
    );
}

// Catches: a recheck that gives up because another Coral Instance held the
// license's one unit for the moment of its checkout.
#[tokio::test]
async fn a_recheck_refused_while_the_unit_is_held_is_retried() {
    let deployment = Deployment::new().await;
    deployment.entitled().await;
    let edition = build("2027-01-15", &Signer::new());
    apply(&edition, None, Some(deployment.check()))
        .await
        .expect("covered");
    deployment
        .answer_first(
            "CheckoutLicense",
            failure(
                400,
                "NoEntitlementsAllowedException",
                "maximum count reached",
            ),
            Some(1),
        )
        .await;
    deployment.renewed("2028-01-15T12:30:00.000Z").await;
    let checkouts = deployment.calls("CheckoutLicense").await.len();
    let check_ins = deployment.calls("CheckInLicense").await.len();

    let now = deployment.next_hour();
    let notices = edition.recheck_agreement(now).await;

    assert_eq!(
        deployment.ends().read(&contract()).await.unwrap(),
        Some(instant("2028-01-15T12:30:00.000Z")),
        "{notices:?}"
    );
    // The refused checkout, then one that passed and went back.
    assert_eq!(
        deployment.calls("CheckoutLicense").await.len(),
        checkouts + 2
    );
    assert_eq!(
        deployment.calls("CheckInLicense").await.len(),
        check_ins + 1
    );
}

// Catches: a running Coral that stops or drops to Community because a
// recheck failed, or a failure it does not log with its reason.
#[tokio::test]
async fn a_failing_recheck_keeps_enterprise_and_warns_with_the_reason() {
    let deployment = Deployment::new().await;
    deployment.entitled().await;
    let edition = build("2027-01-15", &Signer::new());
    apply(&edition, None, Some(deployment.check()))
        .await
        .expect("covered");
    deployment
        .answer_first(
            "CheckoutLicense",
            failure(400, "AccessDeniedException", "not authorized"),
            None,
        )
        .await;

    let now = deployment.next_hour();
    let notices = edition.recheck_agreement(now).await;

    assert_eq!(edition.edition(), Edition::Enterprise);
    assert!(
        says(
            &notices,
            NoticeLevel::Warning,
            "AWSLicenseManagerConsumptionPolicy"
        ),
        "{notices:?}"
    );
    assert!(
        says(
            &notices,
            NoticeLevel::Warning,
            "keeps the Enterprise Edition"
        ),
        "{notices:?}"
    );
    assert_eq!(
        deployment.ends().read(&contract()).await.unwrap(),
        Some(instant(END)),
        "the end the last check saved"
    );
}

// Catches: a recheck that never warns that the end is near, one that warns
// while the end is far off, or Coral Instances that each repeat the warning
// though only one of them checked.
#[tokio::test]
async fn the_instance_that_rechecks_warns_when_the_end_is_60_days_away() {
    // The clock reads 2026-12-17 09:00, then 10:00 at the recheck.
    for (case, end, warns) in [
        ("61 days away", "2027-02-16T00:00:00Z", false),
        ("60 days away", "2027-02-15T00:00:00Z", true),
    ] {
        let deployment = Deployment::new().await;
        deployment.entitled().await;
        deployment.renewed(end).await;
        let checker = build("2026-12-01", &Signer::new());
        let other = build("2026-12-01", &Signer::new());
        for edition in [&checker, &other] {
            apply(edition, None, Some(deployment.check()))
                .await
                .expect(case);
        }

        let now = deployment.next_hour();
        let from_checker = checker.recheck_agreement(now).await;
        let from_other = other.recheck_agreement(now).await;

        assert_eq!(
            says(&from_checker, NoticeLevel::Warning, "Renew the agreement"),
            warns,
            "{case}: {from_checker:?}"
        );
        assert_eq!(from_other, [], "{case}");
    }
}
