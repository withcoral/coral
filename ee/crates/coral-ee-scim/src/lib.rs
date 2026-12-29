// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

//! SCIM Provisioning: the provisioning mode `scim`, which needs the Enterprise
//! Edition.
//!
//! [`ScimProvisioningFactory`] builds the mode from `[auth.provisioning]` with
//! `mode = "scim"`. The mode is the Enterprise Feature [`SCIM_PROVISIONING`]:
//! it asks [`EditionCheck::is_enabled`] live on every request and on
//! [`ProvisioningMode::is_enabled`] (never cached at startup). While
//! [`SCIM_PROVISIONING`] is not enabled, startup logs one warning and every
//! `/scim/v2` request fails closed with `403 Forbidden` (`application/scim+json`)
//! before reading the request body.

use std::sync::Arc;

use axum::Router;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::header::{self, HeaderName};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse as _, Response};
use axum::routing::any;
use coral_administration::{
    DirectoryLinkMapping, DirectoryProvisioningWorkflow, DirectorySignInTarget,
};
use coral_db::{Clock, UnixNanos};
use coral_edition::{EditionCheck, EnterpriseFeature, EnterpriseFeatureId};
use coral_provisioning::{
    DirectoryLinkAttribute, ProvisioningCredentials, ProvisioningEnvironment, ProvisioningMode,
    ProvisioningModeFactory, ProvisioningModeName, ProvisioningSettings, ProvisioningSignInTarget,
    SettingError,
};
use url::Url;

mod discovery;
mod filter;
mod patch;
pub mod protocol;
mod users;

use protocol::{MAX_BODY_BYTES, ScimError};

/// The Enterprise Feature that provisions and manages people from a Directory
/// over SCIM 2.0, for a launching binary to register among its Enterprise
/// Features, and the id the mode checks at each use.
pub const SCIM_PROVISIONING: EnterpriseFeature = EnterpriseFeature::new(
    EnterpriseFeatureId::new("scim-provisioning"),
    "SCIM provisioning",
);

const NAME: ProvisioningModeName = match ProvisioningModeName::new("scim") {
    Ok(name) => name,
    Err(_) => panic!("`scim` has the form of a provisioning mode's name"),
};

const SEC_FETCH_SITE: HeaderName = HeaderName::from_static("sec-fetch-site");

/// Builds the SCIM provisioning mode, which works only while `edition` enables
/// [`SCIM_PROVISIONING`].
pub struct ScimProvisioningFactory {
    edition: EditionCheck,
}

impl ScimProvisioningFactory {
    /// The factory of a deployment whose Edition `edition` decides.
    #[must_use]
    pub const fn new(edition: EditionCheck) -> Self {
        Self { edition }
    }
}

impl ProvisioningModeFactory for ScimProvisioningFactory {
    fn name(&self) -> ProvisioningModeName {
        NAME
    }

    fn build(
        &self,
        settings: &ProvisioningSettings,
        environment: ProvisioningEnvironment,
    ) -> Result<Arc<dyn ProvisioningMode>, SettingError> {
        self.validate(settings)?;
        let link_mapping = build_link_mapping(environment.link_by, environment.sign_in_target);
        let workflow = DirectoryProvisioningWorkflow::new(environment.database)
            .with_link_mapping(link_mapping);
        Ok(Arc::new(ScimProvisioningMode {
            state: ScimState {
                edition: self.edition.clone(),
                credentials: environment.credentials,
                scim_base_url: scim_base_url(&environment.coral_url),
                workflow,
                clock: environment.clock,
            },
        }))
    }
}

fn build_link_mapping(
    link_by: Option<DirectoryLinkAttribute>,
    sign_in_target: Option<ProvisioningSignInTarget>,
) -> Option<DirectoryLinkMapping> {
    let (Some(link_by), Some(target)) = (link_by, sign_in_target) else {
        return None;
    };
    let target = match target {
        ProvisioningSignInTarget::OidcSubject { issuer } => {
            DirectorySignInTarget::OidcSubject { issuer }
        }
        ProvisioningSignInTarget::NameId => DirectorySignInTarget::NameId,
    };
    Some(DirectoryLinkMapping {
        directory_kind: link_by.into_directory_identifier_kind(),
        target,
    })
}

#[derive(Clone)]
pub(crate) struct ScimState {
    edition: EditionCheck,
    credentials: ProvisioningCredentials,
    scim_base_url: String,
    pub(crate) workflow: DirectoryProvisioningWorkflow,
    pub(crate) clock: Arc<dyn Clock>,
}

impl ScimState {
    pub(crate) fn location(&self, relative_path: &str) -> String {
        format!("{}{relative_path}", self.scim_base_url)
    }
}

fn scim_base_url(coral_url: &Url) -> String {
    format!("{}/scim/v2", coral_url.as_str().trim_end_matches('/'))
}

struct ScimProvisioningMode {
    state: ScimState,
}

impl ProvisioningMode for ScimProvisioningMode {
    fn router(&self) -> Router {
        scim_router(
            self.state.clone(),
            discovery::routes().merge(users::routes()),
        )
    }

    fn started(&self, _now: UnixNanos) {
        if !self.is_enabled() {
            tracing::warn!(
                "SCIM provisioning needs the Enterprise Edition, so each request is refused"
            );
        }
    }

    fn is_enabled(&self) -> bool {
        self.state.edition.is_enabled(SCIM_PROVISIONING.id())
    }
}

fn scim_router(state: ScimState, routes: Router<ScimState>) -> Router {
    let scim_routes = routes.method_not_allowed_fallback(scim_method_not_allowed);
    Router::new()
        .nest("/scim/v2", scim_routes)
        .route("/scim/v2", any(scim_not_found))
        .route("/scim/v2/", any(scim_not_found))
        .route("/scim/v2/{*rest}", any(scim_not_found))
        .route_layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            enforce_scim_request_policy,
        ))
        .with_state(state)
}

async fn enforce_scim_request_policy(
    State(state): State<ScimState>,
    request: Request,
    next: Next,
) -> Response {
    if !state.edition.is_enabled(SCIM_PROVISIONING.id()) {
        tracing::warn!(
            error.type = "scim_needs_enterprise",
            "refused SCIM provisioning request without Enterprise Edition"
        );
        return ScimError::forbidden("SCIM provisioning requires the Enterprise Edition.")
            .into_response();
    }
    if request.headers().contains_key(header::ORIGIN)
        || request.headers().contains_key(&SEC_FETCH_SITE)
    {
        return ScimError::forbidden("Browser requests are not permitted for SCIM provisioning.")
            .into_response();
    }
    let mut auth_values = request.headers().get_all(header::AUTHORIZATION).iter();
    let presented = match (auth_values.next(), auth_values.next()) {
        (Some(value), None) => value.to_str().ok(),
        _ => None,
    };
    if !state.credentials.admits(presented) {
        return ScimError::unauthorized("Valid bearer token required.").into_response();
    }
    next.run(request).await
}

async fn scim_not_found() -> ScimError {
    ScimError::not_found("SCIM resource not found.")
}

async fn scim_method_not_allowed() -> ScimError {
    ScimError::method_not_allowed("HTTP method is not supported for this SCIM endpoint.")
}

#[cfg(test)]
mod tests;
