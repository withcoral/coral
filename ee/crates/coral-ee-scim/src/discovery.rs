// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

//! RFC 7643 / RFC 7644 SCIM 2.0 discovery endpoints:
//! `ServiceProviderConfig`, `Schemas`, and `ResourceTypes`.

use axum::Router;
use axum::extract::{Request, State};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse as _, Response};
use axum::routing::get;
use serde::Serialize;

use crate::ScimState;
use crate::protocol::{ListResponse, ScimError, ScimJson, ScimPath};

const SERVICE_PROVIDER_CONFIG_SCHEMA: &str =
    "urn:ietf:params:scim:schemas:core:2.0:ServiceProviderConfig";
const SCHEMA_SCHEMA: &str = "urn:ietf:params:scim:schemas:core:2.0:Schema";
const RESOURCE_TYPE_SCHEMA: &str = "urn:ietf:params:scim:schemas:core:2.0:ResourceType";
const USER_SCHEMA_ID: &str = "urn:ietf:params:scim:schemas:core:2.0:User";
const USER_RESOURCE_TYPE_ID: &str = "User";
const FILTER_MAX_RESULTS: usize = 200;

pub(crate) fn routes() -> Router<ScimState> {
    Router::new()
        .route("/ServiceProviderConfig", get(service_provider_config))
        .route("/Schemas", get(list_schemas))
        .route("/Schemas/{id}", get(get_schema))
        .route("/ResourceTypes", get(list_resource_types))
        .route("/ResourceTypes/{id}", get(get_resource_type))
        .route_layer(middleware::from_fn(reject_discovery_filter))
}

async fn reject_discovery_filter(request: Request, next: Next) -> Response {
    if request.uri().query().is_some_and(|query| {
        url::form_urlencoded::parse(query.as_bytes())
            .any(|(key, _)| key.eq_ignore_ascii_case("filter"))
    }) {
        return ScimError::forbidden("Filtering is not supported on SCIM discovery endpoints.")
            .into_response();
    }
    next.run(request).await
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DiscoveryMeta {
    resource_type: &'static str,
    location: String,
}

#[derive(Serialize)]
struct SupportedFlag {
    supported: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BulkConfig {
    supported: bool,
    max_operations: usize,
    max_payload_size: usize,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct FilterConfig {
    supported: bool,
    max_results: usize,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct AuthenticationScheme {
    r#type: &'static str,
    name: &'static str,
    description: &'static str,
    spec_uri: &'static str,
    primary: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ServiceProviderConfig {
    schemas: [&'static str; 1],
    patch: SupportedFlag,
    bulk: BulkConfig,
    filter: FilterConfig,
    change_password: SupportedFlag,
    sort: SupportedFlag,
    etag: SupportedFlag,
    authentication_schemes: [AuthenticationScheme; 1],
    meta: DiscoveryMeta,
}

async fn service_provider_config(
    State(state): State<ScimState>,
) -> ScimJson<ServiceProviderConfig> {
    ScimJson(ServiceProviderConfig {
        schemas: [SERVICE_PROVIDER_CONFIG_SCHEMA],
        patch: SupportedFlag { supported: true },
        bulk: BulkConfig {
            supported: false,
            max_operations: 0,
            max_payload_size: 0,
        },
        filter: FilterConfig {
            supported: true,
            max_results: FILTER_MAX_RESULTS,
        },
        change_password: SupportedFlag { supported: false },
        sort: SupportedFlag { supported: false },
        etag: SupportedFlag { supported: false },
        authentication_schemes: [AuthenticationScheme {
            r#type: "oauthbearertoken",
            name: "OAuth Bearer Token",
            description: "Authentication scheme using the OAuth Bearer Token Standard",
            spec_uri: "https://www.rfc-editor.org/info/rfc6750",
            primary: true,
        }],
        meta: DiscoveryMeta {
            resource_type: "ServiceProviderConfig",
            location: state.location("/ServiceProviderConfig"),
        },
    })
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SchemaAttribute {
    name: &'static str,
    r#type: &'static str,
    multi_valued: bool,
    description: &'static str,
    required: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    case_exact: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    canonical_values: Option<&'static [&'static str]>,
    mutability: &'static str,
    returned: &'static str,
    uniqueness: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    sub_attributes: Option<Vec<SchemaAttribute>>,
}

impl SchemaAttribute {
    fn string(
        name: &'static str,
        description: &'static str,
        required: bool,
        uniqueness: &'static str,
    ) -> Self {
        Self {
            name,
            r#type: "string",
            multi_valued: false,
            description,
            required,
            case_exact: Some(false),
            canonical_values: None,
            mutability: "readWrite",
            returned: "default",
            uniqueness,
            sub_attributes: None,
        }
    }

    fn with_canonical_values(mut self, values: &'static [&'static str]) -> Self {
        self.canonical_values = Some(values);
        self
    }

    fn boolean(name: &'static str, description: &'static str) -> Self {
        Self {
            name,
            r#type: "boolean",
            multi_valued: false,
            description,
            required: false,
            case_exact: None,
            canonical_values: None,
            mutability: "readWrite",
            returned: "default",
            uniqueness: "none",
            sub_attributes: None,
        }
    }

    fn complex(
        name: &'static str,
        description: &'static str,
        multi_valued: bool,
        required: bool,
        sub_attributes: Vec<Self>,
    ) -> Self {
        Self {
            name,
            r#type: "complex",
            multi_valued,
            description,
            required,
            case_exact: None,
            canonical_values: None,
            mutability: "readWrite",
            returned: "default",
            uniqueness: "none",
            sub_attributes: Some(sub_attributes),
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SchemaResource {
    schemas: [&'static str; 1],
    id: &'static str,
    name: &'static str,
    description: &'static str,
    attributes: Vec<SchemaAttribute>,
    meta: DiscoveryMeta,
}

fn user_schema(state: &ScimState) -> SchemaResource {
    SchemaResource {
        schemas: [SCHEMA_SCHEMA],
        id: USER_SCHEMA_ID,
        name: "User",
        description: "User Account",
        attributes: vec![
            SchemaAttribute::string(
                "userName",
                "Unique identifier for the User within the Directory.",
                true,
                "server",
            ),
            SchemaAttribute::complex(
                "name",
                "The components of the User's real name.",
                false,
                false,
                vec![
                    SchemaAttribute::string(
                        "formatted",
                        "The full name, including all middle names, titles, and suffixes as appropriate, formatted for display.",
                        false,
                        "none",
                    ),
                    SchemaAttribute::string(
                        "familyName",
                        "The family name of the User, or last name in most Western languages.",
                        false,
                        "none",
                    ),
                    SchemaAttribute::string(
                        "givenName",
                        "The given name of the User, or first name in most Western languages.",
                        false,
                        "none",
                    ),
                ],
            ),
            SchemaAttribute::string(
                "displayName",
                "The name of the User, suitable for display to end-users.",
                false,
                "none",
            ),
            SchemaAttribute::complex(
                "emails",
                "Email addresses for the User.",
                true,
                true,
                vec![
                    SchemaAttribute::string("value", "Email address value.", true, "none"),
                    SchemaAttribute::string(
                        "type",
                        "A label indicating the email address's function.",
                        false,
                        "none",
                    )
                    .with_canonical_values(&["work", "home", "other"]),
                    SchemaAttribute::boolean(
                        "primary",
                        "A Boolean value indicating the primary email address.",
                    ),
                ],
            ),
            SchemaAttribute::boolean(
                "active",
                "A Boolean value indicating the User's administrative status.",
            ),
        ],
        meta: DiscoveryMeta {
            resource_type: "Schema",
            location: state.location("/Schemas/urn:ietf:params:scim:schemas:core:2.0:User"),
        },
    }
}

async fn list_schemas(State(state): State<ScimState>) -> ScimJson<ListResponse<SchemaResource>> {
    ScimJson(ListResponse::new(1, 1, vec![user_schema(&state)]))
}

async fn get_schema(
    State(state): State<ScimState>,
    ScimPath(id): ScimPath<String>,
) -> Result<ScimJson<SchemaResource>, ScimError> {
    if id == USER_SCHEMA_ID {
        Ok(ScimJson(user_schema(&state)))
    } else {
        Err(ScimError::not_found("SCIM schema not found."))
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SchemaExtension {
    schema: &'static str,
    required: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ResourceTypeResource {
    schemas: [&'static str; 1],
    id: &'static str,
    name: &'static str,
    endpoint: &'static str,
    description: &'static str,
    schema: &'static str,
    schema_extensions: [SchemaExtension; 0],
    meta: DiscoveryMeta,
}

fn user_resource_type(state: &ScimState) -> ResourceTypeResource {
    ResourceTypeResource {
        schemas: [RESOURCE_TYPE_SCHEMA],
        id: USER_RESOURCE_TYPE_ID,
        name: "User",
        endpoint: "/Users",
        description: "User Account",
        schema: USER_SCHEMA_ID,
        schema_extensions: [],
        meta: DiscoveryMeta {
            resource_type: "ResourceType",
            location: state.location("/ResourceTypes/User"),
        },
    }
}

async fn list_resource_types(
    State(state): State<ScimState>,
) -> ScimJson<ListResponse<ResourceTypeResource>> {
    ScimJson(ListResponse::new(1, 1, vec![user_resource_type(&state)]))
}

async fn get_resource_type(
    State(state): State<ScimState>,
    ScimPath(id): ScimPath<String>,
) -> Result<ScimJson<ResourceTypeResource>, ScimError> {
    if id == USER_RESOURCE_TYPE_ID {
        Ok(ScimJson(user_resource_type(&state)))
    } else {
        Err(ScimError::not_found("SCIM resource type not found."))
    }
}
