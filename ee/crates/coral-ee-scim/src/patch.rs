// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

//! RFC 7644 Section 3.5.2 SCIM 2.0 `PATCH /scim/v2/Users/{id}` parser and
//! atomic executor over [`coral_administration::DirectoryProvisioningWorkflow`].
//!
//! Supports Okta and Microsoft Entra ID patch shapes: ASCII-case-insensitive
//! `add`/`replace`/`remove` operations, pathless object values (including Entra
//! dotted and value-filtered keys inside `value`), explicit attribute paths with
//! optional `urn:ietf:params:scim:schemas:core:2.0:User:` prefixes, bracket
//! value filters on `emails[...]`, case-insensitive `"True"`/`"False"` string
//! booleans, optional-field clearing with derived display-name recomputation,
//! required-field removal refusals, and tolerance of unadvertised attributes.

use std::collections::HashSet;

use axum::extract::State;
use coral_administration::{DirectoryProvisioningError, DirectoryUserRecord, DirectoryUserUpdate};
use coral_telemetry::TraceId;
use coral_workspace::UserId;
use serde_json::{Map, Value};

use crate::ScimState;
use crate::filter::{
    CompValue, FilterClause, parse_bracket_value_filter, strip_user_schema_prefix_opt,
};
use crate::protocol::{PATCH_OP_SCHEMA, ScimError, ScimJson, ScimPath, USER_SCHEMA};
use crate::users::{
    ScimUserResource, UniqueJsonValue, extract_primary_email, get_attr, map_provisioning_error,
    optional_string_attr, parse_scim_bool, scim_context,
};

const MAX_PATH_BYTES: usize = 4096;

fn bad_syntax(detail: &'static str) -> ScimError {
    ScimError::invalid_syntax(detail)
}
fn bad_val(detail: &'static str) -> ScimError {
    ScimError::invalid_value(detail)
}
fn bad_path(detail: &'static str) -> ScimError {
    ScimError::invalid_path(detail)
}
fn bad_mut(detail: &'static str) -> ScimError {
    ScimError::mutability(detail)
}

pub(crate) async fn patch_user(
    State(state): State<ScimState>,
    ScimPath(raw_id): ScimPath<String>,
    ScimJson(UniqueJsonValue(payload)): ScimJson<UniqueJsonValue>,
) -> Result<ScimJson<ScimUserResource>, ScimError> {
    let operations = parse_patch_request(&payload)?;
    let Ok(user_id) = UserId::parse(&raw_id) else {
        return Err(ScimError::not_found("SCIM User not found."));
    };
    let trace_id = TraceId::current_or_new();
    let mut scim_err: Option<ScimError> = None;
    let result = state
        .workflow
        .update_user_with(
            &user_id,
            scim_context(&state, "PATCH", &trace_id),
            |current| {
                apply_patch_operations(current, &raw_id, &operations).map_err(|err| {
                    scim_err = Some(err);
                    DirectoryProvisioningError::InvalidInput("SCIM patch rejected".to_owned())
                })
            },
        )
        .await;
    match result {
        Ok(record) => Ok(ScimJson(ScimUserResource::from_record(&state, record))),
        Err(err) => Err(scim_err.unwrap_or_else(|| map_provisioning_error(err))),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SetKind {
    Add,
    Replace,
}

enum PatchOperation<'a> {
    Set {
        kind: SetKind,
        target: PatchTarget,
        value: &'a Value,
    },
    Remove(PatchTarget),
}

enum PatchTarget {
    Id,
    UserName,
    ExternalId,
    Active,
    DisplayName,
    Name,
    NameGivenName,
    NameFamilyName,
    NameFormatted,
    Emails {
        filter: Option<EmailFilter>,
        sub_attr: Option<EmailSubAttr>,
    },
    Unadvertised,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum EmailSubAttr {
    Value,
    Type,
    Primary,
    Unadvertised,
}

struct EmailFilter {
    static_match: bool,
    value_eq: Vec<String>,
}

impl EmailFilter {
    fn matches(&self, current_email: Option<&str>) -> bool {
        self.static_match
            && self.value_eq.iter().all(|expected| {
                current_email
                    .is_some_and(|actual| actual.trim().eq_ignore_ascii_case(expected.trim()))
            })
    }
}

fn reject_case_variant_duplicate_keys(obj: &Map<String, Value>) -> Result<(), ScimError> {
    let mut seen = HashSet::with_capacity(obj.len());
    for key in obj.keys() {
        if !seen.insert(key.to_ascii_lowercase()) {
            return Err(bad_syntax("SCIM payload has duplicate keys."));
        }
    }
    Ok(())
}

fn parse_patch_request(payload: &Value) -> Result<Vec<PatchOperation<'_>>, ScimError> {
    let obj = payload
        .as_object()
        .ok_or_else(|| bad_syntax("SCIM PatchOp payload must be an object."))?;
    reject_case_variant_duplicate_keys(obj)?;

    let schemas = get_attr(obj, "schemas")?
        .and_then(Value::as_array)
        .ok_or_else(|| bad_val("SCIM PatchOp schemas must be an array."))?;
    if schemas.iter().any(|item| !item.is_string()) {
        return Err(bad_val("SCIM PatchOp schemas entries must be strings."));
    }
    if !schemas
        .iter()
        .any(|item| item.as_str() == Some(PATCH_OP_SCHEMA))
    {
        return Err(bad_val("SCIM PatchOp schemas must include PatchOp URN."));
    }

    let raw_ops = get_attr(obj, "Operations")?
        .and_then(Value::as_array)
        .filter(|ops| !ops.is_empty())
        .ok_or_else(|| bad_val("SCIM PatchOp Operations must be non-empty."))?;

    let mut parsed = Vec::with_capacity(raw_ops.len());
    for raw_op in raw_ops {
        parse_single_operation(raw_op, &mut parsed)?;
    }
    Ok(parsed)
}

fn parse_single_operation<'a>(
    raw_op: &'a Value,
    out: &mut Vec<PatchOperation<'a>>,
) -> Result<(), ScimError> {
    let op_obj = raw_op
        .as_object()
        .ok_or_else(|| bad_syntax("SCIM PatchOp operation must be an object."))?;
    reject_case_variant_duplicate_keys(op_obj)?;

    let Some(Value::String(op_name)) = get_attr(op_obj, "op")? else {
        return Err(bad_val("SCIM PatchOp `op` must be a string."));
    };
    let set_kind = match op_name.to_ascii_lowercase().as_str() {
        "add" => Some(SetKind::Add),
        "replace" => Some(SetKind::Replace),
        "remove" => None,
        _ => return Err(bad_val("SCIM PatchOp `op` must be add/replace/remove.")),
    };

    let raw_path = match get_attr(op_obj, "path")? {
        None | Some(Value::Null) => None,
        Some(Value::String(path)) if path.is_empty() => None,
        Some(Value::String(path)) => Some(path.as_str()),
        Some(_) => return Err(bad_path("SCIM PatchOp `path` must be a string.")),
    };

    let Some(kind) = set_kind else {
        let Some(path) = raw_path.filter(|path| !path.trim().is_empty()) else {
            return Err(ScimError::no_target("SCIM remove requires a target path."));
        };
        out.push(PatchOperation::Remove(parse_patch_path(path)?));
        return Ok(());
    };

    let value =
        get_attr(op_obj, "value")?.ok_or_else(|| bad_val("SCIM add/replace requires a value."))?;
    if let Some(path) = raw_path {
        out.push(PatchOperation::Set {
            kind,
            target: parse_patch_path(path)?,
            value,
        });
    } else {
        let entries = value
            .as_object()
            .ok_or_else(|| bad_val("Pathless SCIM add/replace needs an object."))?;
        reject_case_variant_duplicate_keys(entries)?;
        for (key, entry_value) in entries {
            out.push(PatchOperation::Set {
                kind,
                target: parse_patch_path(key)?,
                value: entry_value,
            });
        }
    }
    Ok(())
}

fn apply_patch_operations(
    current: &DirectoryUserRecord,
    expected_path_id: &str,
    operations: &[PatchOperation<'_>],
) -> Result<DirectoryUserUpdate, ScimError> {
    let mut update = DirectoryUserUpdate::from_record(current);
    for op in operations {
        match op {
            PatchOperation::Set {
                kind,
                target,
                value,
            } => {
                apply_set(&mut update, expected_path_id, *kind, target, value)?;
            }
            PatchOperation::Remove(target) => apply_remove(&mut update, target)?,
        }
    }
    Ok(update)
}

fn apply_set(
    update: &mut DirectoryUserUpdate,
    expected_path_id: &str,
    kind: SetKind,
    target: &PatchTarget,
    value: &Value,
) -> Result<(), ScimError> {
    match target {
        PatchTarget::Id => match value {
            Value::String(raw) if raw == expected_path_id => {}
            _ => return Err(bad_mut("SCIM User id is immutable.")),
        },
        PatchTarget::UserName => match value {
            Value::String(raw) => update.user_name.clone_from(raw),
            _ => return Err(bad_val("SCIM User userName must be a string.")),
        },
        PatchTarget::ExternalId => {
            update.external_id = match value {
                Value::Null => None,
                Value::String(raw) if raw.is_empty() => None,
                Value::String(raw) => Some(raw.clone()),
                _ => return Err(bad_val("SCIM User `externalId` must be a string.")),
            };
        }
        PatchTarget::Active => update.active = parse_scim_bool(value, "active")?,
        PatchTarget::DisplayName | PatchTarget::NameFormatted => {
            update.display_name = parse_optional_name_value(value, "displayName")?;
        }
        PatchTarget::Name => apply_set_name(update, kind, value)?,
        PatchTarget::NameGivenName => {
            update.given_name = parse_optional_name_value(value, "name.givenName")?;
        }
        PatchTarget::NameFamilyName => {
            update.family_name = parse_optional_name_value(value, "name.familyName")?;
        }
        PatchTarget::Emails { filter, sub_attr } => {
            apply_set_emails(update, kind, filter.as_ref(), *sub_attr, value)?;
        }
        PatchTarget::Unadvertised => {}
    }
    Ok(())
}

fn apply_remove(update: &mut DirectoryUserUpdate, target: &PatchTarget) -> Result<(), ScimError> {
    match target {
        PatchTarget::Id => return Err(bad_mut("SCIM User id cannot be removed.")),
        PatchTarget::UserName => return Err(bad_mut("SCIM User userName cannot be removed.")),
        PatchTarget::Active => return Err(bad_mut("SCIM User active cannot be removed.")),
        PatchTarget::ExternalId => update.external_id = None,
        PatchTarget::DisplayName | PatchTarget::NameFormatted => update.display_name = None,
        PatchTarget::Name => {
            update.given_name = None;
            update.family_name = None;
        }
        PatchTarget::NameGivenName => update.given_name = None,
        PatchTarget::NameFamilyName => update.family_name = None,
        PatchTarget::Emails { filter, sub_attr } => {
            let matches = filter
                .as_ref()
                .is_none_or(|f| f.matches(update.email.as_deref()));
            if matches && !matches!(sub_attr, Some(EmailSubAttr::Unadvertised)) {
                return Err(bad_mut("SCIM User primary email cannot be removed."));
            }
        }
        PatchTarget::Unadvertised => {}
    }
    Ok(())
}

fn parse_optional_name_value(
    value: &Value,
    field: &'static str,
) -> Result<Option<String>, ScimError> {
    match value {
        Value::String(raw) if raw.chars().any(char::is_control) || !raw.trim().is_empty() => {
            Ok(Some(raw.clone()))
        }
        Value::Null | Value::String(_) => Ok(None),
        _ => Err(ScimError::invalid_value(format!(
            "SCIM User attribute `{field}` must be a string."
        ))),
    }
}

fn apply_set_name(
    update: &mut DirectoryUserUpdate,
    kind: SetKind,
    value: &Value,
) -> Result<(), ScimError> {
    if value.is_null() && kind == SetKind::Replace {
        update.given_name = None;
        update.family_name = None;
        return Ok(());
    }
    let name_obj = value
        .as_object()
        .ok_or_else(|| bad_val("SCIM User name must be a JSON object."))?;
    reject_case_variant_duplicate_keys(name_obj)?;
    let opt = |key, field| {
        get_attr(name_obj, key)?
            .map(|val| parse_optional_name_value(val, field))
            .transpose()
    };
    let given = opt("givenName", "name.givenName")?;
    let family = opt("familyName", "name.familyName")?;
    let formatted = opt("formatted", "name.formatted")?;

    if kind == SetKind::Replace {
        update.given_name = given.flatten();
        update.family_name = family.flatten();
    } else {
        if let Some(val) = given {
            update.given_name = val;
        }
        if let Some(val) = family {
            update.family_name = val;
        }
    }
    if let Some(Some(val)) = formatted
        && update.display_name.is_none()
    {
        update.display_name = Some(val);
    }
    Ok(())
}

struct ParsedEmailEntry<'a> {
    primary: Option<bool>,
    email_type: Option<&'a str>,
    value: Option<&'a str>,
}

fn parse_email_entry(obj: &Map<String, Value>) -> Result<ParsedEmailEntry<'_>, ScimError> {
    reject_case_variant_duplicate_keys(obj)?;
    let primary = match get_attr(obj, "primary")? {
        None | Some(Value::Null) => None,
        Some(val) => Some(parse_scim_bool(val, "emails.primary")?),
    };
    let email_type = optional_string_attr(obj, "type")?;
    let value = optional_string_attr(obj, "value")?;
    Ok(ParsedEmailEntry {
        primary,
        email_type,
        value,
    })
}

fn apply_set_emails(
    update: &mut DirectoryUserUpdate,
    kind: SetKind,
    filter: Option<&EmailFilter>,
    sub_attr: Option<EmailSubAttr>,
    value: &Value,
) -> Result<(), ScimError> {
    if !filter.is_none_or(|f| f.matches(update.email.as_deref())) {
        return Ok(());
    }
    match sub_attr {
        Some(EmailSubAttr::Value) => match value {
            Value::String(raw) => {
                update.email = Some(raw.clone());
                Ok(())
            }
            _ => Err(bad_val("SCIM User emails.value must be a string.")),
        },
        Some(EmailSubAttr::Type) => match value {
            Value::String(raw) if raw.eq_ignore_ascii_case("work") => Ok(()),
            Value::String(_) => Err(bad_val("SCIM User primary email type must be `work`.")),
            _ => Err(bad_val("SCIM User emails.type must be a string.")),
        },
        Some(EmailSubAttr::Primary) => {
            if parse_scim_bool(value, "emails.primary")? {
                Ok(())
            } else {
                Err(bad_mut("SCIM User primary email must remain primary."))
            }
        }
        Some(EmailSubAttr::Unadvertised) => Ok(()),
        None if filter.is_some() => {
            let obj = value
                .as_object()
                .ok_or_else(|| bad_val("SCIM User email entry must be a JSON object."))?;
            let entry = parse_email_entry(obj)?;
            if entry
                .email_type
                .is_some_and(|ty| !ty.eq_ignore_ascii_case("work"))
            {
                return Err(bad_val("SCIM primary email type must be `work`."));
            }
            if entry.primary == Some(false) {
                return Err(bad_mut("SCIM primary email must remain primary."));
            }
            match entry.value {
                Some(raw) => {
                    update.email = Some(raw.to_owned());
                    Ok(())
                }
                None if kind == SetKind::Add
                    && !get_attr(obj, "value")?.is_some_and(Value::is_null) =>
                {
                    Ok(())
                }
                None => Err(bad_val("SCIM primary email needs a value.")),
            }
        }
        None => apply_set_emails_collection(update, kind, value),
    }
}

fn apply_set_emails_collection(
    update: &mut DirectoryUserUpdate,
    kind: SetKind,
    value: &Value,
) -> Result<(), ScimError> {
    if kind == SetKind::Add {
        let entries = match value {
            Value::Object(obj) => vec![parse_email_entry(obj)?],
            Value::Array(items) if !items.is_empty() => items
                .iter()
                .map(|item| {
                    let obj = item
                        .as_object()
                        .ok_or_else(|| bad_val("SCIM emails entry must be an object."))?;
                    parse_email_entry(obj)
                })
                .collect::<Result<Vec<_>, _>>()?,
            _ => return Err(bad_val("SCIM emails must be non-empty array or object.")),
        };
        let mut explicit_primary: Option<&str> = None;
        let mut candidate_primary: Option<Option<&str>> = None;
        let mut candidate_count = 0_usize;
        for entry in entries {
            if entry.primary == Some(true) {
                if explicit_primary.is_some() {
                    return Err(bad_val("SCIM User emails allow only one primary entry."));
                }
                explicit_primary = Some(
                    entry
                        .value
                        .ok_or_else(|| bad_val("SCIM User primary email needs a value."))?,
                );
            } else if entry.primary != Some(false)
                && entry
                    .email_type
                    .is_none_or(|ty| ty.eq_ignore_ascii_case("work"))
            {
                candidate_count += 1;
                candidate_primary = Some(entry.value);
            }
        }
        if let Some(raw) = explicit_primary {
            update.email = Some(raw.to_owned());
        } else if candidate_count == 1 {
            let raw = candidate_primary
                .flatten()
                .ok_or_else(|| bad_val("SCIM User email entry needs a value."))?;
            update.email = Some(raw.to_owned());
        } else if candidate_count > 1 {
            return Err(bad_val("Multiple SCIM User emails need one primary entry."));
        }
        return Ok(());
    }
    if let Value::Array(entries) = value {
        for entry in entries {
            if let Some(obj) = entry.as_object() {
                reject_case_variant_duplicate_keys(obj)?;
            }
        }
    }
    update.email = Some(extract_primary_email(Some(value))?.to_owned());
    Ok(())
}

fn parse_patch_path(raw: &str) -> Result<PatchTarget, ScimError> {
    if raw.is_empty() || raw.len() > MAX_PATH_BYTES || raw != raw.trim() {
        return Err(bad_path("SCIM patch path is invalid."));
    }
    if raw.eq_ignore_ascii_case(USER_SCHEMA) {
        return Err(bad_path("SCIM patch path needs an attribute name."));
    }
    if let Some(stripped) = strip_user_schema_prefix_opt(raw) {
        return parse_core_attr_path(stripped);
    }
    let head = raw.split('[').next().unwrap_or(raw);
    if head.contains(':') {
        return parse_extension_schema_path(raw, head);
    }
    parse_core_attr_path(raw)
}

fn parse_extension_schema_path(raw: &str, head: &str) -> Result<PatchTarget, ScimError> {
    let invalid = !head.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
        || head
            .bytes()
            .any(|b| b.is_ascii_whitespace() || b.is_ascii_control() || b == b']')
        || head.ends_with(':')
        || head.contains("::")
        || head.contains("..");
    if invalid {
        return Err(bad_path("SCIM patch path URI is invalid."));
    }
    if let Some((_, after_open)) = raw.split_once('[') {
        let Some((uri, attr)) = head.rsplit_once(':') else {
            return Err(bad_path("SCIM patch path URI is invalid."));
        };
        if uri.is_empty() || !is_attr_name(attr) {
            return Err(bad_path("SCIM patch path is invalid."));
        }
        let _ = parse_bracket_filter_and_sub_attr(after_open)?;
        return Ok(PatchTarget::Unadvertised);
    }
    if raw.contains(']') || raw.ends_with('.') {
        return Err(bad_path("SCIM patch path is invalid."));
    }
    Ok(PatchTarget::Unadvertised)
}

fn parse_core_attr_path(path: &str) -> Result<PatchTarget, ScimError> {
    if path.is_empty() {
        return Err(bad_path("SCIM patch path must not be empty."));
    }
    if let Some((attr, after_open)) = path.split_once('[') {
        if !is_attr_name(attr) {
            return Err(bad_path("SCIM patch value path attribute is invalid."));
        }
        let (clauses, sub_attr) = parse_bracket_filter_and_sub_attr(after_open)?;
        return match attr.to_ascii_lowercase().as_str() {
            "emails" => Ok(PatchTarget::Emails {
                filter: Some(compile_email_filter(clauses)?),
                sub_attr: sub_attr.map(classify_email_sub_attr),
            }),
            "id" | "username" | "externalid" | "active" | "displayname" | "name" => {
                Err(bad_path("SCIM value filter needs multi-valued attr."))
            }
            _ => Ok(PatchTarget::Unadvertised),
        };
    }
    if path.contains(']') {
        return Err(bad_path("SCIM patch path has an unexpected `]`."));
    }
    if let Some((attr, sub)) = path.split_once('.') {
        if !is_attr_name(attr) || !is_attr_name(sub) {
            return Err(bad_path("SCIM patch path is invalid."));
        }
        return match attr.to_ascii_lowercase().as_str() {
            "name" => Ok(match sub.to_ascii_lowercase().as_str() {
                "givenname" => PatchTarget::NameGivenName,
                "familyname" => PatchTarget::NameFamilyName,
                "formatted" => PatchTarget::NameFormatted,
                _ => PatchTarget::Unadvertised,
            }),
            "emails" => Ok(PatchTarget::Emails {
                filter: None,
                sub_attr: Some(classify_email_sub_attr(sub)),
            }),
            "id" | "username" | "externalid" | "active" | "displayname" => {
                Err(bad_path("SCIM attr does not support sub-attributes."))
            }
            _ => Ok(PatchTarget::Unadvertised),
        };
    }
    if !is_attr_name(path) {
        return Err(bad_path("SCIM patch path is invalid."));
    }
    Ok(match path.to_ascii_lowercase().as_str() {
        "id" => PatchTarget::Id,
        "username" => PatchTarget::UserName,
        "externalid" => PatchTarget::ExternalId,
        "active" => PatchTarget::Active,
        "displayname" => PatchTarget::DisplayName,
        "name" => PatchTarget::Name,
        "emails" => PatchTarget::Emails {
            filter: None,
            sub_attr: None,
        },
        _ => PatchTarget::Unadvertised,
    })
}

fn is_attr_name(name: &str) -> bool {
    !name.is_empty()
        && (name.eq_ignore_ascii_case("$ref")
            || (name.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')))
}

fn classify_email_sub_attr(sub: &str) -> EmailSubAttr {
    match sub.to_ascii_lowercase().as_str() {
        "value" => EmailSubAttr::Value,
        "type" => EmailSubAttr::Type,
        "primary" => EmailSubAttr::Primary,
        _ => EmailSubAttr::Unadvertised,
    }
}

fn parse_bracket_filter_and_sub_attr(
    after_open: &str,
) -> Result<(Vec<FilterClause<'_>>, Option<&'_ str>), ScimError> {
    let (clauses, tail) = parse_bracket_value_filter(after_open)?;
    if clauses.iter().any(|clause| !is_attr_name(clause.attr)) {
        return Err(bad_path("SCIM patch value filter attribute is invalid."));
    }
    if tail.is_empty() {
        return Ok((clauses, None));
    }
    let Some(sub) = tail.strip_prefix('.').filter(|sub| is_attr_name(sub)) else {
        return Err(bad_path(
            "SCIM patch sub-attribute after filter is invalid.",
        ));
    };
    Ok((clauses, Some(sub)))
}

fn compile_email_filter(raw_clauses: Vec<FilterClause<'_>>) -> Result<EmailFilter, ScimError> {
    let mut static_match = true;
    let mut value_eq = Vec::new();
    for raw in raw_clauses {
        match raw.attr.to_ascii_lowercase().as_str() {
            "type" => match raw.value {
                CompValue::String(text) => static_match &= text.eq_ignore_ascii_case("work"),
                CompValue::Bool(_) => {
                    return Err(bad_path("SCIM email filter `type` needs string."));
                }
            },
            "primary" => {
                let Some(flag) = raw.value.into_scim_bool() else {
                    return Err(bad_path("SCIM email filter `primary` needs bool."));
                };
                static_match &= flag;
            }
            "value" => match raw.value {
                CompValue::String(text) => value_eq.push(text),
                CompValue::Bool(_) => {
                    return Err(bad_path("SCIM email filter `value` needs string."));
                }
            },
            _ => static_match = false,
        }
    }
    Ok(EmailFilter {
        static_match,
        value_eq,
    })
}
