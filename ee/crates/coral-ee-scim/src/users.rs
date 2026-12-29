// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

//! RFC 7643 / RFC 7644 SCIM 2.0 `/Users` resource mapping and HTTP endpoints
//! over [`coral_administration::DirectoryProvisioningWorkflow`].

use std::fmt;

use axum::Router;
use axum::extract::{RawQuery, State};
use axum::http::StatusCode;
use axum::routing::get;
use chrono::{DateTime, SecondsFormat};
use coral_administration::{
    DirectoryProvisioningError, DirectoryRequestContext, DirectoryUserFilter, DirectoryUserInput,
    DirectoryUserRecord, MAX_DIRECTORY_LIST_COUNT,
};
use coral_db::UnixNanos;
use coral_telemetry::{TraceId, safe};
use coral_workspace::UserId;
use serde::de::{self, Deserializer, Error as _, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Number, Value};

use crate::ScimState;
use crate::filter::{ParsedFilter, parse_filter};
use crate::protocol::{ListResponse, ScimCreated, ScimError, ScimJson, ScimPath, USER_SCHEMA};

const CHANNEL: &str = "scim";
const DEFAULT_LIST_COUNT: usize = 100;

pub(crate) fn routes() -> Router<ScimState> {
    Router::new()
        .route("/Users", get(list_users).post(create_user))
        .route(
            "/Users/{id}",
            get(get_user)
                .put(replace_user)
                .patch(crate::patch::patch_user)
                .delete(delete_user),
        )
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ScimUserResource {
    schemas: [&'static str; 1],
    id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    external_id: Option<String>,
    user_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<ScimUserName>,
    #[serde(skip_serializing_if = "Option::is_none")]
    display_name: Option<String>,
    emails: Vec<ScimEmail>,
    active: bool,
    meta: ScimUserMeta,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ScimUserName {
    #[serde(skip_serializing_if = "Option::is_none")]
    formatted: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    family_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    given_name: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ScimEmail {
    value: String,
    r#type: &'static str,
    primary: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ScimUserMeta {
    resource_type: &'static str,
    created: String,
    last_modified: String,
    location: String,
}

impl ScimUserResource {
    pub(crate) fn from_record(state: &ScimState, record: DirectoryUserRecord) -> Self {
        let id = record.user_id.to_string();
        let location = state.location(&format!("/Users/{id}"));
        let name = if record.display_name.is_some()
            || record.family_name.is_some()
            || record.given_name.is_some()
        {
            Some(ScimUserName {
                formatted: record.display_name.clone(),
                family_name: record.family_name,
                given_name: record.given_name,
            })
        } else {
            None
        };
        let emails = record.email.map_or_default(|value| {
            vec![ScimEmail {
                value,
                r#type: "work",
                primary: true,
            }]
        });
        Self {
            schemas: [USER_SCHEMA],
            id,
            external_id: record.external_id,
            user_name: record.user_name,
            name,
            display_name: record.display_name,
            emails,
            active: record.active,
            meta: ScimUserMeta {
                resource_type: "User",
                created: format_scim_timestamp(record.created_at),
                last_modified: format_scim_timestamp(record.updated_at),
                location,
            },
        }
    }
}

fn format_scim_timestamp(ts: UnixNanos) -> String {
    DateTime::from_timestamp_nanos(ts.get()).to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

pub(crate) fn scim_context<'a>(
    state: &ScimState,
    method: &'static str,
    trace_id: &'a TraceId,
) -> DirectoryRequestContext<'a> {
    DirectoryRequestContext {
        channel: CHANNEL,
        request_method: Some(method),
        occurred_at: state.clock.now(),
        trace_id,
    }
}

/// JSON value deserializer that rejects duplicate identical member names inside
/// any JSON object before constructing [`serde_json::Value`], preventing
/// last-key-wins silent overrides on SCIM payloads.
pub(crate) struct UniqueJsonValue(pub(crate) Value);

impl<'de> Deserialize<'de> for UniqueJsonValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct UniqueJsonVisitor;

        impl<'de> Visitor<'de> for UniqueJsonVisitor {
            type Value = UniqueJsonValue;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a JSON value without duplicate object keys")
            }

            fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E> {
                Ok(UniqueJsonValue(Value::Bool(value)))
            }

            fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
                Ok(UniqueJsonValue(Value::from(value)))
            }

            fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
                Ok(UniqueJsonValue(Value::from(value)))
            }

            fn visit_f64<E: de::Error>(self, value: f64) -> Result<Self::Value, E> {
                Number::from_f64(value)
                    .map(|number| UniqueJsonValue(Value::Number(number)))
                    .ok_or_else(|| E::custom("non-finite JSON number"))
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E> {
                Ok(UniqueJsonValue(Value::String(value.to_owned())))
            }

            fn visit_string<E>(self, value: String) -> Result<Self::Value, E> {
                Ok(UniqueJsonValue(Value::String(value)))
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(UniqueJsonValue(Value::Null))
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut items = Vec::new();
                while let Some(UniqueJsonValue(item)) = seq.next_element::<UniqueJsonValue>()? {
                    items.push(item);
                }
                Ok(UniqueJsonValue(Value::Array(items)))
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut entries = Map::new();
                while let Some((key, UniqueJsonValue(value))) =
                    map.next_entry::<String, UniqueJsonValue>()?
                {
                    if entries.contains_key(&key) {
                        return Err(A::Error::custom("duplicate JSON object key"));
                    }
                    entries.insert(key, value);
                }
                Ok(UniqueJsonValue(Value::Object(entries)))
            }
        }

        deserializer.deserialize_any(UniqueJsonVisitor)
    }
}

async fn create_user(
    State(state): State<ScimState>,
    ScimJson(UniqueJsonValue(payload)): ScimJson<UniqueJsonValue>,
) -> Result<ScimCreated<ScimUserResource>, ScimError> {
    let parsed = parse_user_payload(&payload, None)?;
    let trace_id = TraceId::current_or_new();
    let record = state
        .workflow
        .create_user(parsed.as_input(), scim_context(&state, "POST", &trace_id))
        .await
        .map_err(map_provisioning_error)?;
    let resource = ScimUserResource::from_record(&state, record);
    let location = resource.meta.location.clone();
    Ok(ScimCreated::new(location, resource))
}

async fn get_user(
    State(state): State<ScimState>,
    ScimPath(raw_id): ScimPath<String>,
) -> Result<ScimJson<ScimUserResource>, ScimError> {
    let Ok(user_id) = UserId::parse(&raw_id) else {
        return Err(ScimError::not_found("SCIM User not found."));
    };
    let record = state
        .workflow
        .get_user(&user_id)
        .await
        .map_err(map_provisioning_error)?;
    Ok(ScimJson(ScimUserResource::from_record(&state, record)))
}

async fn replace_user(
    State(state): State<ScimState>,
    ScimPath(raw_id): ScimPath<String>,
    ScimJson(UniqueJsonValue(payload)): ScimJson<UniqueJsonValue>,
) -> Result<ScimJson<ScimUserResource>, ScimError> {
    let parsed = parse_user_payload(&payload, Some(&raw_id))?;
    let Ok(user_id) = UserId::parse(&raw_id) else {
        return Err(ScimError::not_found("SCIM User not found."));
    };
    let trace_id = TraceId::current_or_new();
    let record = state
        .workflow
        .replace_user(
            &user_id,
            parsed.as_input(),
            scim_context(&state, "PUT", &trace_id),
        )
        .await
        .map_err(map_provisioning_error)?;
    Ok(ScimJson(ScimUserResource::from_record(&state, record)))
}

async fn delete_user(
    State(state): State<ScimState>,
    ScimPath(raw_id): ScimPath<String>,
) -> Result<StatusCode, ScimError> {
    let Ok(user_id) = UserId::parse(&raw_id) else {
        return Err(ScimError::not_found("SCIM User not found."));
    };
    let trace_id = TraceId::current_or_new();
    let _suspended = state
        .workflow
        .suspend_user(&user_id, scim_context(&state, "DELETE", &trace_id))
        .await
        .map_err(map_provisioning_error)?;
    Ok(StatusCode::NO_CONTENT)
}

struct ListUsersQuery {
    start_index: u64,
    count: usize,
    filter: ParsedFilter,
}

fn parse_unique_i64_param(
    slot: &mut Option<i64>,
    value: &str,
    name: &'static str,
) -> Result<(), ScimError> {
    if slot.is_some() {
        return Err(ScimError::invalid_value(format!(
            "SCIM {name} query parameter must not be repeated."
        )));
    }
    let parsed = value
        .parse::<i64>()
        .map_err(|_err| ScimError::invalid_value(format!("SCIM {name} must be an integer.")))?;
    *slot = Some(parsed);
    Ok(())
}

fn parse_list_query(raw_query: Option<&str>) -> Result<ListUsersQuery, ScimError> {
    let mut raw_start_index: Option<i64> = None;
    let mut raw_count: Option<i64> = None;
    let mut raw_filter: Option<String> = None;

    if let Some(raw) = raw_query {
        for (key, value) in url::form_urlencoded::parse(raw.as_bytes()) {
            if key.eq_ignore_ascii_case("startIndex") {
                parse_unique_i64_param(&mut raw_start_index, &value, "startIndex")?;
            } else if key.eq_ignore_ascii_case("count") {
                parse_unique_i64_param(&mut raw_count, &value, "count")?;
            } else if key.eq_ignore_ascii_case("filter") {
                if raw_filter.is_some() {
                    return Err(ScimError::invalid_filter(
                        "SCIM filter query parameter must not be repeated.",
                    ));
                }
                raw_filter = Some(value.into_owned());
            }
        }
    }

    let start_index = match raw_start_index {
        None => 1,
        Some(value) if value < 1 => 1,
        Some(value) => u64::try_from(value).unwrap_or(1),
    };
    let count = match raw_count {
        None => DEFAULT_LIST_COUNT,
        Some(value) if value <= 0 => 0,
        Some(value) => usize::try_from(value)
            .unwrap_or(MAX_DIRECTORY_LIST_COUNT)
            .min(MAX_DIRECTORY_LIST_COUNT),
    };
    let filter = match raw_filter.as_deref() {
        None => ParsedFilter::Match(DirectoryUserFilter::default()),
        Some(expr) => parse_filter(expr)?,
    };
    Ok(ListUsersQuery {
        start_index,
        count,
        filter,
    })
}

async fn list_users(
    State(state): State<ScimState>,
    RawQuery(raw_query): RawQuery,
) -> Result<ScimJson<ListResponse<ScimUserResource>>, ScimError> {
    let query = parse_list_query(raw_query.as_deref())?;
    let ParsedFilter::Match(filter) = query.filter else {
        return Ok(ScimJson(ListResponse::new(
            0,
            query.start_index,
            Vec::new(),
        )));
    };
    let offset = query.start_index.saturating_sub(1);
    let listed = state
        .workflow
        .list_users(&filter, offset, query.count)
        .await
        .map_err(map_provisioning_error)?;
    let resources = listed
        .users
        .into_iter()
        .map(|record| ScimUserResource::from_record(&state, record))
        .collect();
    Ok(ScimJson(ListResponse::new(
        listed.total_results,
        query.start_index,
        resources,
    )))
}

struct ParsedScimUser<'a> {
    user_name: &'a str,
    external_id: Option<&'a str>,
    display_name: Option<&'a str>,
    given_name: Option<&'a str>,
    family_name: Option<&'a str>,
    email: &'a str,
    active: bool,
}

impl ParsedScimUser<'_> {
    fn as_input(&self) -> DirectoryUserInput<'_> {
        DirectoryUserInput {
            user_name: self.user_name,
            external_id: self.external_id,
            display_name: self.display_name,
            given_name: self.given_name,
            family_name: self.family_name,
            email: Some(self.email),
            active: self.active,
        }
    }
}

fn parse_user_payload<'a>(
    payload: &'a Value,
    expected_path_id: Option<&str>,
) -> Result<ParsedScimUser<'a>, ScimError> {
    let Some(obj) = payload.as_object() else {
        return Err(ScimError::invalid_syntax(
            "SCIM User payload must be a JSON object.",
        ));
    };

    if let Some(schemas_val) = get_attr(obj, "schemas")? {
        validate_user_schemas(schemas_val)?;
    }

    if let Some(expected_id) = expected_path_id
        && let Some(body_id) = optional_string_attr(obj, "id")?
        && body_id != expected_id
    {
        return Err(ScimError::mutability(
            "SCIM User id is immutable and must match the request path.",
        ));
    }

    let user_name = match get_attr(obj, "userName")? {
        Some(Value::String(value)) => value.as_str(),
        _ => {
            return Err(ScimError::invalid_value(
                "SCIM User userName is required and must be a string.",
            ));
        }
    };

    // An explicit empty string `""` clears/omits `externalId` (tolerating IdPs
    // that send `""` for unmapped attributes); non-empty whitespace or control
    // characters still pass through to domain validation and return 400.
    let external_id = optional_string_attr(obj, "externalId")?.filter(|value| !value.is_empty());

    let active = match get_attr(obj, "active")? {
        None => true,
        Some(value) => parse_scim_bool(value, "active")?,
    };

    let raw_display_name = optional_string_attr(obj, "displayName")?;
    let (formatted, given_name, family_name) = match get_attr(obj, "name")? {
        None | Some(Value::Null) => (None, None, None),
        Some(Value::Object(name_obj)) => (
            optional_string_attr(name_obj, "formatted")?,
            optional_string_attr(name_obj, "givenName")?,
            optional_string_attr(name_obj, "familyName")?,
        ),
        Some(_) => {
            return Err(ScimError::invalid_value(
                "SCIM User name must be a JSON object.",
            ));
        }
    };
    let display_name = select_display_name(raw_display_name, formatted);

    let email = extract_primary_email(get_attr(obj, "emails")?)?;

    Ok(ParsedScimUser {
        user_name,
        external_id,
        display_name,
        given_name,
        family_name,
        email,
        active,
    })
}

fn validate_user_schemas(value: &Value) -> Result<(), ScimError> {
    let Some(items) = value.as_array() else {
        return Err(ScimError::invalid_value(
            "SCIM User schemas must be a non-empty array of schema URIs.",
        ));
    };
    let mut has_core_user = false;
    for item in items {
        let Some(uri) = item.as_str() else {
            return Err(ScimError::invalid_value(
                "SCIM User schemas entries must be strings.",
            ));
        };
        if uri == USER_SCHEMA {
            has_core_user = true;
        }
    }
    if !has_core_user {
        return Err(ScimError::invalid_value(
            "SCIM User schemas must include urn:ietf:params:scim:schemas:core:2.0:User.",
        ));
    }
    Ok(())
}

fn select_display_name<'a>(
    display_name: Option<&'a str>,
    formatted: Option<&'a str>,
) -> Option<&'a str> {
    match display_name {
        Some(value) if value.chars().any(char::is_control) || !value.trim().is_empty() => {
            Some(value)
        }
        _ => formatted,
    }
}

pub(crate) fn extract_primary_email(emails_val: Option<&Value>) -> Result<&str, ScimError> {
    let Some(Value::Array(entries)) = emails_val else {
        return Err(ScimError::invalid_value(
            "SCIM User emails must be a non-empty array.",
        ));
    };
    if entries.is_empty() {
        return Err(ScimError::invalid_value(
            "SCIM User emails must contain at least one email address.",
        ));
    }
    let mut primary_value: Option<&str> = None;
    let mut sole_value: Option<&str> = None;
    for entry in entries {
        let Some(obj) = entry.as_object() else {
            return Err(ScimError::invalid_value(
                "Each SCIM User emails entry must be a JSON object.",
            ));
        };
        let is_primary = match get_attr(obj, "primary")? {
            None | Some(Value::Null) => false,
            Some(value) => parse_scim_bool(value, "emails.primary")?,
        };
        let value = match get_attr(obj, "value")? {
            None | Some(Value::Null) => None,
            Some(Value::String(raw)) => Some(raw.as_str()),
            Some(_) => {
                return Err(ScimError::invalid_value(
                    "SCIM User emails.value must be a string.",
                ));
            }
        };
        if is_primary {
            if primary_value.is_some() {
                return Err(ScimError::invalid_value(
                    "SCIM User emails must not mark more than one entry as primary.",
                ));
            }
            primary_value = Some(value.ok_or_else(|| {
                ScimError::invalid_value("SCIM User primary email must include a value.")
            })?);
        } else if entries.len() == 1 {
            sole_value = value;
        }
    }
    if let Some(value) = primary_value {
        return Ok(value);
    }
    if entries.len() == 1 {
        return sole_value.ok_or_else(|| {
            ScimError::invalid_value("SCIM User email entry must include a value.")
        });
    }
    Err(ScimError::invalid_value(
        "SCIM User with multiple emails must mark exactly one entry as primary.",
    ))
}

pub(crate) fn parse_scim_bool(value: &Value, field: &'static str) -> Result<bool, ScimError> {
    match value {
        Value::Bool(flag) => Ok(*flag),
        Value::String(raw) if raw.eq_ignore_ascii_case("true") => Ok(true),
        Value::String(raw) if raw.eq_ignore_ascii_case("false") => Ok(false),
        _ => Err(ScimError::invalid_value(format!(
            "SCIM User attribute `{field}` must be a boolean."
        ))),
    }
}

pub(crate) fn optional_string_attr<'a>(
    obj: &'a Map<String, Value>,
    name: &'static str,
) -> Result<Option<&'a str>, ScimError> {
    match get_attr(obj, name)? {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.as_str())),
        Some(_) => Err(ScimError::invalid_value(format!(
            "SCIM User attribute `{name}` must be a string."
        ))),
    }
}

pub(crate) fn get_attr<'a>(
    obj: &'a Map<String, Value>,
    canonical: &str,
) -> Result<Option<&'a Value>, ScimError> {
    let mut found = None;
    for (key, value) in obj {
        if key.eq_ignore_ascii_case(canonical) {
            if found.is_some() {
                return Err(ScimError::invalid_syntax(
                    "SCIM payload contains duplicate attribute names.",
                ));
            }
            found = Some(value);
        }
    }
    Ok(found)
}

pub(crate) fn map_provisioning_error(error: DirectoryProvisioningError) -> ScimError {
    match error {
        DirectoryProvisioningError::InvalidInput(message) => ScimError::invalid_value(message),
        DirectoryProvisioningError::NotFound => ScimError::not_found("SCIM User not found."),
        DirectoryProvisioningError::Conflict(message) => ScimError::uniqueness(message),
        DirectoryProvisioningError::Administration(error) => {
            tracing::warn!(
                error.type = safe::kind(administration_error_code(&error)),
                "SCIM provisioning operation failed"
            );
            ScimError::internal("Internal server error.")
        }
    }
}

fn administration_error_code(error: &coral_administration::Error) -> &'static str {
    if let Some(database) = error.database_error() {
        return database.code();
    }
    if error.workspace_refusal().is_some() {
        return "workspace_refusal";
    }
    match error {
        coral_administration::Error::Database(database) => database.code(),
        coral_administration::Error::Workspace(_) => "workspace",
        coral_administration::Error::Provider(_) => "provider",
        coral_administration::Error::Tools(_) => "tools",
        coral_administration::Error::Policy(_) => "policy",
        coral_administration::Error::Auth(_) => "auth",
        coral_administration::Error::UndefinedSecretStore => "undefined_secret_store",
    }
}
