// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

//! AWS License Manager's answer for an AWS Marketplace Agreement: one
//! provisional checkout of the listing's one unit, the license's end, and the
//! unit checked straight back in.
//!
//! `coral-aws` finds the credentials outside the outbound policy (ADR 0041).
//! Each call goes through `coral-outbound`, signed with `SigV4`.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use chrono::DateTime;
use coral_aws::AwsIdentity;
use coral_aws::Region;
use coral_db::UnixNanos;
use coral_edition::{AwsMarketplace, ContractKey, ProductId};

use super::Listing;
use crate::Build;
use reqwest::StatusCode;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use url::Url;

const SERVICE: &str = "license-manager";
const CONTENT: &str = "application/x-amz-json-1.1";
const SECURITY_TOKEN: &str = "x-amz-security-token";

/// What AWS Marketplace's agreement is called, and the section of
/// `config.toml` that turns its check on.
pub(crate) const LISTING: Listing = Listing {
    agreement: "AWS Marketplace Agreement",
    section: "[license.aws_marketplace]",
};

/// The product ID of the Coral Enterprise Edition listing. Every AWS
/// Marketplace license has the same issuer, so a released build accepts this
/// listing's alone: another seller's listing could carry an `enterprise`
/// entitlement too.
const ENTERPRISE_PRODUCT: &str = "prod-q653n3a26keu6";

/// The issuer of every AWS Marketplace license.
const MARKETPLACE_ISSUER: &str = "aws:294406891311:AWS/Marketplace:issuer-fingerprint";

/// The Enterprise listing's one contract dimension.
const ENTITLEMENT: &str = "enterprise";

/// How long one call to License Manager may take.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// The largest answer Coral reads from License Manager.
const BODY_LIMIT: usize = 1 << 20;

/// Why License Manager gave no end. Each says what the operator can fix.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Failure {
    /// The account has no License Manager service-linked role.
    ServiceLinkedRole,
    /// No credentials, or AWS refused the credentials or the call.
    Permission,
    /// Coral could not reach License Manager, or it failed or throttled.
    Unreachable { endpoint: String },
    /// The account holds no entitlement free to check out.
    NoEntitlement { product_id: ProductId },
    /// License Manager refused the call for another reason, by AWS's code.
    Refused { code: String },
    /// License Manager answered in a form Coral does not read.
    Malformed,
    /// Coral knows no License Manager endpoint for the region.
    NoEndpoint { region: String },
    /// A released build was given another listing's product ID.
    OtherProduct { product_id: ProductId },
    /// A released build was given an endpoint, which is for tests.
    TestEndpoint,
}

impl Failure {
    /// Whether another Coral Instance may hold the license's one unit for
    /// the moment of its own check, so a checkout soon after may pass.
    pub(crate) const fn may_be_held(&self) -> bool {
        matches!(self, Self::NoEntitlement { .. })
    }

    /// Whether the settings themselves are refused, so that no end, saved
    /// or not, may set the Edition with them.
    pub(crate) const fn is_refused_setting(&self) -> bool {
        matches!(
            self,
            Self::OtherProduct { .. } | Self::TestEndpoint | Self::NoEndpoint { .. }
        )
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ServiceLinkedRole => f.write_str(
                "AWS License Manager has no service-linked role in this AWS account. Create it \
                 once: run `aws iam create-service-linked-role --aws-service-name \
                 license-manager.amazonaws.com`, or open License Manager in the AWS console.",
            ),
            Self::Permission => f.write_str(
                "AWS refused Coral's call to License Manager, or Coral found no AWS credentials. \
                 Give Coral's service account an IAM role with the managed policy \
                 AWSLicenseManagerConsumptionPolicy.",
            ),
            Self::Unreachable { endpoint } => write!(
                f,
                "Coral could not reach AWS License Manager at {endpoint}. Open network access \
                 to it. On a private cluster, add License Manager's PrivateLink endpoint."
            ),
            Self::NoEntitlement { product_id } => write!(
                f,
                "This AWS account holds no Coral Enterprise Edition entitlement for {product_id}. \
                 Accept a private offer for the listing in this account. If you have, another \
                 Coral Instance may hold the license's one unit: start this one again in a few \
                 minutes."
            ),
            Self::Refused { code } => {
                write!(f, "AWS License Manager refused Coral's check with {code}.")
            }
            Self::Malformed => {
                f.write_str("AWS License Manager answered in a form Coral does not read.")
            }
            Self::OtherProduct { product_id } => write!(
                f,
                "license.aws_marketplace.product_id is {product_id}, which is not the Coral \
                 Enterprise Edition listing. Set it to {ENTERPRISE_PRODUCT}."
            ),
            Self::TestEndpoint => f.write_str(
                "license.aws_marketplace.endpoint is for tests, and a released build calls AWS \
                 License Manager in its region only. Remove the endpoint.",
            ),
            Self::NoEndpoint { region } => write!(
                f,
                "Coral knows no AWS License Manager endpoint for region {region}, which is in \
                 an isolated AWS partition or the European Sovereign Cloud. Run Coral in a commercial, China or GovCloud region, \
                 or set one in license.aws_marketplace.region."
            ),
        }
    }
}

/// Refuses, in a released build, settings that would let a server other than
/// AWS's, or a listing other than Coral's, set the Edition.
fn check_settings(settings: &AwsMarketplace, build: Build) -> Result<(), Failure> {
    if !matches!(build, Build::Released(_)) {
        return Ok(());
    }
    if settings.product_id.as_str() != ENTERPRISE_PRODUCT {
        return Err(Failure::OtherProduct {
            product_id: settings.product_id.clone(),
        });
    }
    if settings.endpoint.is_some() {
        return Err(Failure::TestEndpoint);
    }
    Ok(())
}

/// The key the end of the agreement for `product_id` is saved under.
pub(crate) fn contract(product_id: &ProductId) -> ContractKey {
    ContractKey::new("aws-marketplace", product_id.as_str())
}

/// What a check that checked the unit out found: the agreement's terms, and
/// whether the unit went back.
pub(crate) struct Agreement {
    /// The terms, or why Coral could not read them.
    pub(crate) terms: Result<Terms, Failure>,
    /// Why the unit could not be checked back in, if it could not.
    pub(crate) check_in: Result<(), Failure>,
}

/// What the license says of its agreement.
pub(crate) struct Terms {
    /// The agreement's end.
    pub(crate) end: UnixNanos,
    /// The agreement's ID, such as `agmt-4vtgkb0rpmczw9mxd9nfg8xwm`, when the
    /// license names one Coral reads. An operator gives it to support.
    pub(crate) id: Option<String>,
}

/// License Manager in one region, called as the AWS identity Coral runs as.
pub(crate) struct LicenseManager {
    client: coral_outbound::Client,
    endpoint: Url,
    region: Region,
    product_id: ProductId,
    identity: AwsIdentity,
    clock: Arc<dyn coral_db::Clock>,
}

impl LicenseManager {
    /// License Manager for `settings`, as `build` may call it. Nothing is
    /// sent until [`Self::check`].
    pub(crate) fn new(
        settings: AwsMarketplace,
        environment: &coral_aws::Environment,
        policy: coral_outbound::DestinationPolicy,
        clock: Arc<dyn coral_db::Clock>,
        build: Build,
    ) -> Result<Self, Failure> {
        check_settings(&settings, build)?;
        let AwsMarketplace {
            product_id,
            region,
            endpoint,
        } = settings;
        let endpoint = match endpoint {
            Some(endpoint) => endpoint,
            None => region
                .endpoint(SERVICE)
                .and_then(|endpoint| Url::parse(&endpoint).ok())
                .ok_or_else(|| Failure::NoEndpoint {
                    region: region.to_string(),
                })?,
        };
        // A proxy that is not a URL is the one setting that fails here.
        let identity = AwsIdentity::new(
            coral_aws::Settings::in_any_account(&region),
            SERVICE,
            environment,
        )
        .map_err(|_unusable_proxy| Failure::Unreachable {
            endpoint: endpoint.to_string(),
        })?;
        let client = coral_outbound::Client::new(policy, REQUEST_TIMEOUT).map_err(|_error| {
            Failure::Unreachable {
                endpoint: endpoint.to_string(),
            }
        })?;
        Ok(Self {
            client,
            endpoint,
            region,
            product_id,
            identity,
            clock,
        })
    }

    /// Checks out the listing's one unit, reads the license's end, and
    /// checks the unit back in, so that no Coral Instance keeps it.
    pub(crate) async fn check(&self) -> Result<Agreement, Failure> {
        let checkout: CheckoutAnswer = self
            .call(
                "CheckoutLicense",
                &CheckoutLicense {
                    product_sku: self.product_id.as_str(),
                    checkout_type: "PROVISIONAL",
                    key_fingerprint: MARKETPLACE_ISSUER,
                    entitlements: [EntitlementData {
                        name: ENTITLEMENT,
                        unit: "Count",
                        value: "1",
                    }],
                    client_token: uuid::Uuid::new_v4().to_string(),
                },
            )
            .await?;
        // Each needs only the checkout's answer.
        let get_license = GetLicense {
            license_arn: &checkout.license_arn,
        };
        let check_in = CheckInLicense {
            license_consumption_token: &checkout.license_consumption_token,
        };
        let (license, check_in) = tokio::join!(
            Box::pin(self.call::<_, LicenseAnswer>("GetLicense", &get_license)),
            Box::pin(self.call::<_, serde::de::IgnoredAny>("CheckInLicense", &check_in)),
        );
        let terms = license.and_then(|LicenseAnswer { license }| {
            let end = license
                .validity
                .end
                .as_deref()
                .and_then(|end| DateTime::parse_from_rfc3339(end).ok())
                // An end Coral cannot keep as an instant is no answer it reads.
                .and_then(|end| end.timestamp_nanos_opt())
                .map(UnixNanos::new)
                .ok_or(Failure::Malformed)?;
            let id = license
                .license_metadata
                .iter()
                .find(|metadata| metadata.name == "agreementUrl")
                .and_then(|metadata| agreement_id(&metadata.value));
            Ok(Terms { end, id })
        });
        Ok(Agreement {
            terms,
            check_in: check_in.map(drop),
        })
    }

    /// Calls `operation` with `body`, and reads its answer.
    async fn call<B: Serialize, A: DeserializeOwned>(
        &self,
        operation: &str,
        body: &B,
    ) -> Result<A, Failure> {
        let unreachable = || Failure::Unreachable {
            endpoint: self.endpoint.to_string(),
        };
        let body = serde_json::to_vec(body).map_err(|_error| Failure::Malformed)?;
        let mut request = http::Request::post(self.endpoint.as_str())
            .header(CONTENT_TYPE, CONTENT)
            .header("x-amz-target", format!("AWSLicenseManager.{operation}"))
            .body(body)
            .map_err(|_error| Failure::Malformed)?;
        self.identity
            .sign(
                &mut request,
                SERVICE,
                self.region.as_str(),
                self.clock.now().to_system_time(),
            )
            .await
            .map_err(|error| {
                if error.is_permission_denied() {
                    Failure::Permission
                } else {
                    unreachable()
                }
            })?;
        for name in [AUTHORIZATION.as_str(), SECURITY_TOKEN] {
            if let Some(value) = request.headers_mut().get_mut(name) {
                value.set_sensitive(true);
            }
        }
        let (parts, body) = request.into_parts();
        let response = self
            .client
            .post(self.endpoint.as_str())
            .map_err(|_error| unreachable())?
            .headers(parts.headers)
            .body(body)
            .send()
            .await
            .map_err(|_error| unreachable())?;
        let status = response.status();
        let error_type = response
            .headers()
            .get("x-amzn-errortype")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let body = coral_outbound::read_bounded_body(response, BODY_LIMIT)
            .await
            .map_err(|_error| unreachable())?;
        if status == StatusCode::OK {
            // An operation with nothing to say, such as CheckInLicense, may
            // answer with no body at all.
            let body: &[u8] = if body.is_empty() { b"{}" } else { &body };
            return serde_json::from_slice(body).map_err(|_error| Failure::Malformed);
        }
        if status.is_server_error()
            || status.is_redirection()
            || status == StatusCode::TOO_MANY_REQUESTS
            || status == StatusCode::REQUEST_TIMEOUT
        {
            return Err(unreachable());
        }
        Err(self.failure(status, error_type.as_deref(), &body))
    }

    /// What a 4xx answer means.
    fn failure(&self, status: StatusCode, header: Option<&str>, body: &[u8]) -> Failure {
        #[derive(Deserialize)]
        struct Error {
            #[serde(rename = "__type")]
            error_type: Option<String>,
            #[serde(alias = "Message")]
            message: Option<String>,
        }
        let error = serde_json::from_slice::<Error>(body).ok();
        let message = error.as_ref().and_then(|error| error.message.as_deref());
        if message.is_some_and(|message| message.contains("Service role not found")) {
            return Failure::ServiceLinkedRole;
        }
        let from_body = error.as_ref().and_then(|error| error.error_type.as_deref());
        match header.or(from_body).map(coral_aws::error_code) {
            Some(
                "ThrottlingException"
                | "Throttling"
                | "RateLimitExceededException"
                | "ServerInternalException"
                | "RequestTimeout",
            ) => Failure::Unreachable {
                endpoint: self.endpoint.to_string(),
            },
            Some(
                "NoEntitlementsAllowedException"
                | "EntitlementNotAllowedException"
                | "ResourceNotFoundException",
            ) => Failure::NoEntitlement {
                product_id: self.product_id.clone(),
            },
            Some(
                "AccessDeniedException"
                | "AuthorizationException"
                | "UnrecognizedClientException"
                | "InvalidClientTokenId"
                | "InvalidSignatureException"
                | "SignatureDoesNotMatch"
                | "IncompleteSignature"
                | "MissingAuthenticationToken"
                | "ExpiredTokenException",
            ) => Failure::Permission,
            _ if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) => {
                Failure::Permission
            }
            Some(code) if is_error_code(code) => Failure::Refused {
                code: code.to_owned(),
            },
            _ => Failure::Malformed,
        }
    }
}

/// The longest agreement ID, after `agmt-`, that Coral logs.
const MAX_AGREEMENT_ID: usize = 64;

/// The agreement ID in `agreement_url`: a path segment or query value of the
/// form `agmt-` and ASCII letters and digits. Coral logs it, so it takes
/// nothing else from the URL.
pub(crate) fn agreement_id(agreement_url: &str) -> Option<String> {
    let url = Url::parse(agreement_url).ok()?;
    let is_id = |value: &str| {
        value.strip_prefix("agmt-").is_some_and(|rest| {
            !rest.is_empty()
                && rest.len() <= MAX_AGREEMENT_ID
                && rest.chars().all(|c| c.is_ascii_alphanumeric())
        })
    };
    let segments = url.path_segments().into_iter().flatten().map(str::to_owned);
    let values = url.query_pairs().map(|(_, value)| value.into_owned());
    segments.chain(values).find(|value| is_id(value))
}

/// Whether `code` looks like an AWS error code, so that a refusal may repeat
/// it: a short word of ASCII letters.
fn is_error_code(code: &str) -> bool {
    !code.is_empty() && code.len() <= 64 && code.chars().all(|c| c.is_ascii_alphabetic())
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct CheckoutLicense<'a> {
    #[serde(rename = "ProductSKU")]
    product_sku: &'a str,
    checkout_type: &'a str,
    key_fingerprint: &'a str,
    entitlements: [EntitlementData<'a>; 1],
    client_token: String,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct EntitlementData<'a> {
    name: &'a str,
    unit: &'a str,
    value: &'a str,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct CheckoutAnswer {
    license_consumption_token: String,
    license_arn: String,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct GetLicense<'a> {
    license_arn: &'a str,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct LicenseAnswer {
    license: LicenseBody,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct LicenseBody {
    validity: Validity,
    #[serde(default)]
    license_metadata: Vec<Metadata>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Metadata {
    name: String,
    value: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Validity {
    end: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct CheckInLicense<'a> {
    license_consumption_token: &'a str,
}
