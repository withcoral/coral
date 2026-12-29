// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

//! RFC 7644 Section 3.4.2.2 SCIM filter parser for `/scim/v2/Users`.
//!
//! Supports case-insensitive `eq` comparisons combined with top-level or
//! parenthesized `and` over `userName` (case-insensitive), `emails.value`
//! (case-insensitive), `externalId` (byte-exact), `id` (byte-exact), and
//! `active` (JSON boolean or Entra case-insensitive `"True"`/`"False"`).
//! Contradictory equality clauses over the same attribute, or string literals
//! containing NUL bytes (`\0`, which stored identifiers and emails forbid),
//! produce [`ParsedFilter::Contradiction`] after validating the entire
//! expression so SQLite and Postgres both answer with an empty `ListResponse`.

use coral_administration::DirectoryUserFilter;

use crate::protocol::{ScimError, USER_SCHEMA};

const MAX_FILTER_BYTES: usize = 4096;
const MAX_FILTER_DEPTH: usize = 32;

/// Validated SCIM `/Users` filter expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ParsedFilter {
    /// Satisfiable conjunction mapped to a [`DirectoryUserFilter`].
    Match(DirectoryUserFilter),
    /// Syntactically valid filter that matches zero resources (contradictory
    /// `and` clauses such as `id eq "a" and id eq "b"`, or a string predicate
    /// containing `\0` which no stored User attribute can hold).
    Contradiction,
}

/// Parses an RFC 7644 `filter` query parameter into a [`ParsedFilter`].
pub(crate) fn parse_filter(raw: &str) -> Result<ParsedFilter, ScimError> {
    if raw.len() > MAX_FILTER_BYTES {
        return Err(ScimError::invalid_filter(
            "SCIM filter expression exceeds maximum supported length.",
        ));
    }
    if raw.trim().is_empty() {
        return Err(ScimError::invalid_filter(
            "SCIM filter expression must not be empty.",
        ));
    }
    let mut parser = Parser {
        input: raw,
        pos: 0,
        make_err: ScimError::invalid_filter,
    };
    let mut clauses = Vec::new();
    parser.parse_and_expr(&mut clauses, 0)?;
    parser.skip_ws();
    if !parser.rest().is_empty() {
        return Err(ScimError::invalid_filter(
            "SCIM filter expression contains unsupported or trailing tokens.",
        ));
    }
    let mut acc = FilterAccumulator::default();
    for clause in clauses {
        apply_attribute_predicate(&mut acc, clause.attr, clause.value)?;
    }
    if acc.contradictory {
        Ok(ParsedFilter::Contradiction)
    } else {
        Ok(ParsedFilter::Match(acc.filter))
    }
}

#[derive(Default)]
struct FilterAccumulator {
    filter: DirectoryUserFilter,
    contradictory: bool,
}

impl FilterAccumulator {
    fn set_str_clause(
        slot: &mut Option<String>,
        contradictory: &mut bool,
        value: String,
        matches: impl Fn(&str, &str) -> bool,
    ) {
        if value.contains('\0') {
            *contradictory = true;
            return;
        }
        if let Some(existing) = slot.as_deref() {
            if !matches(existing, &value) {
                *contradictory = true;
            }
        } else {
            *slot = Some(value);
        }
    }

    fn set_user_name(&mut self, value: String) {
        Self::set_str_clause(
            &mut self.filter.user_name,
            &mut self.contradictory,
            value,
            |existing, candidate| existing.to_lowercase() == candidate.to_lowercase(),
        );
    }

    fn set_email(&mut self, value: String) {
        Self::set_str_clause(
            &mut self.filter.email,
            &mut self.contradictory,
            value,
            |existing, candidate| existing.trim().eq_ignore_ascii_case(candidate.trim()),
        );
    }

    fn set_external_id(&mut self, value: String) {
        Self::set_str_clause(
            &mut self.filter.external_id,
            &mut self.contradictory,
            value,
            |existing, candidate| existing == candidate,
        );
    }

    fn set_user_id(&mut self, value: String) {
        Self::set_str_clause(
            &mut self.filter.user_id,
            &mut self.contradictory,
            value,
            |existing, candidate| existing == candidate,
        );
    }

    fn set_active(&mut self, value: bool) {
        if let Some(existing) = self.filter.active {
            if existing != value {
                self.contradictory = true;
            }
        } else {
            self.filter.active = Some(value);
        }
    }
}

pub(crate) enum CompValue {
    String(String),
    Bool(bool),
}

impl CompValue {
    pub(crate) fn into_scim_bool(self) -> Option<bool> {
        match self {
            Self::Bool(flag) => Some(flag),
            Self::String(text) if text.eq_ignore_ascii_case("true") => Some(true),
            Self::String(text) if text.eq_ignore_ascii_case("false") => Some(false),
            Self::String(_) => None,
        }
    }
}

pub(crate) struct FilterClause<'a> {
    pub(crate) attr: &'a str,
    pub(crate) value: CompValue,
}

/// Parses an RFC 7644 `and`-conjunction of `eq` comparisons inside `[...]` up
/// to the matching closing `]`, returning `(clauses, tail_after_bracket)`.
pub(crate) fn parse_bracket_value_filter(
    after_open: &str,
) -> Result<(Vec<FilterClause<'_>>, &'_ str), ScimError> {
    let mut parser = Parser {
        input: after_open,
        pos: 0,
        make_err: ScimError::invalid_path,
    };
    let mut clauses = Vec::new();
    parser.parse_and_expr(&mut clauses, 0)?;
    parser.skip_ws();
    if parser.peek_byte() != Some(b']') {
        return Err(ScimError::invalid_path(
            "SCIM patch value filter is missing a closing bracket or has trailing tokens.",
        ));
    }
    parser.pos += 1;
    Ok((clauses, parser.rest()))
}

struct Parser<'a> {
    input: &'a str,
    pos: usize,
    make_err: fn(&'static str) -> ScimError,
}

impl<'a> Parser<'a> {
    fn err(&self, detail: &'static str) -> ScimError {
        (self.make_err)(detail)
    }

    fn rest(&self) -> &'a str {
        self.input.get(self.pos..).unwrap_or("")
    }

    fn peek_byte(&self) -> Option<u8> {
        self.rest().as_bytes().first().copied()
    }

    fn skip_ws(&mut self) -> bool {
        let start = self.pos;
        let rest = self.rest().as_bytes();
        let mut offset = 0;
        while let Some(&byte) = rest.get(offset) {
            if byte.is_ascii_whitespace() {
                offset += 1;
            } else {
                break;
            }
        }
        self.pos += offset;
        self.pos > start
    }

    fn parse_and_expr(
        &mut self,
        clauses: &mut Vec<FilterClause<'a>>,
        depth: usize,
    ) -> Result<(), ScimError> {
        self.parse_primary(clauses, depth)?;
        loop {
            let saved = self.pos;
            let had_leading_ws = self.skip_ws();
            if self.try_consume_and(had_leading_ws) {
                self.parse_primary(clauses, depth)?;
            } else {
                self.pos = saved;
                break;
            }
        }
        Ok(())
    }

    fn try_consume_and(&mut self, had_leading_ws: bool) -> bool {
        if !had_leading_ws && self.pos > 0 {
            let prev = self.input.as_bytes().get(self.pos - 1).copied();
            if prev != Some(b')') {
                return false;
            }
        }
        let rest = self.rest();
        let Some(prefix) = rest.get(..3) else {
            return false;
        };
        if !prefix.eq_ignore_ascii_case("and") {
            return false;
        }
        let after = rest.as_bytes().get(3).copied();
        if !matches!(after, Some(b' ' | b'\t' | b'\r' | b'\n' | b'(')) {
            return false;
        }
        self.pos += 3;
        true
    }

    fn parse_primary(
        &mut self,
        clauses: &mut Vec<FilterClause<'a>>,
        depth: usize,
    ) -> Result<(), ScimError> {
        self.skip_ws();
        if self.peek_byte() == Some(b'(') {
            if depth >= MAX_FILTER_DEPTH {
                return Err(self.err("SCIM filter nesting depth exceeds supported limit."));
            }
            self.pos += 1;
            self.parse_and_expr(clauses, depth + 1)?;
            self.skip_ws();
            if self.peek_byte() != Some(b')') {
                return Err(self.err("SCIM filter expression has an unclosed parenthesis."));
            }
            self.pos += 1;
            return Ok(());
        }
        self.parse_attr_exp(clauses)
    }

    fn parse_attr_exp(&mut self, clauses: &mut Vec<FilterClause<'a>>) -> Result<(), ScimError> {
        let attr = self.read_token(|byte| {
            !byte.is_ascii_whitespace() && !matches!(byte, b'(' | b')' | b'[' | b']' | b'"')
        });
        if attr.is_empty() || !self.skip_ws() {
            return Err(self.err("SCIM filter expression is malformed."));
        }

        let op = self.read_token(|byte| byte.is_ascii_alphabetic());
        if !op.eq_ignore_ascii_case("eq") {
            return Err(self.err("Only the `eq` filter operator is supported."));
        }
        if !self.skip_ws() {
            return Err(self.err("SCIM filter comparison requires whitespace before the value."));
        }

        let value = self.parse_comp_value()?;
        clauses.push(FilterClause { attr, value });
        Ok(())
    }

    fn read_token(&mut self, accept: impl Fn(u8) -> bool) -> &'a str {
        let start = self.pos;
        let rest = self.rest().as_bytes();
        let mut offset = 0;
        while let Some(&byte) = rest.get(offset) {
            if accept(byte) {
                offset += 1;
            } else {
                break;
            }
        }
        self.pos += offset;
        self.input.get(start..self.pos).unwrap_or("")
    }

    fn parse_comp_value(&mut self) -> Result<CompValue, ScimError> {
        if self.peek_byte() == Some(b'"') {
            return self.parse_json_string().map(CompValue::String);
        }
        let token = self.read_token(|byte| {
            !byte.is_ascii_whitespace() && !matches!(byte, b'(' | b')' | b'[' | b']' | b'"')
        });
        if token.eq_ignore_ascii_case("true") {
            Ok(CompValue::Bool(true))
        } else if token.eq_ignore_ascii_case("false") {
            Ok(CompValue::Bool(false))
        } else {
            Err(self.err("SCIM filter comparison value is invalid or unsupported."))
        }
    }

    fn parse_json_string(&mut self) -> Result<String, ScimError> {
        let start = self.pos;
        let bytes = self.input.as_bytes();
        let mut idx = start + 1;
        let mut escaped = false;
        while let Some(&byte) = bytes.get(idx) {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                let end = idx + 1;
                let Some(literal) = self.input.get(start..end) else {
                    return Err(self.err("SCIM filter string literal is malformed."));
                };
                let parsed: String = serde_json::from_str(literal)
                    .map_err(|_err| self.err("SCIM filter string literal is malformed."))?;
                self.pos = end;
                return Ok(parsed);
            }
            idx += 1;
        }
        Err(self.err("SCIM filter string literal is unterminated."))
    }
}

pub(crate) fn strip_user_schema_prefix_opt(attr: &str) -> Option<&str> {
    let prefix_len = USER_SCHEMA.len();
    let head = attr.get(..prefix_len)?;
    if !head.eq_ignore_ascii_case(USER_SCHEMA) {
        return None;
    }
    attr.get(prefix_len..)?.strip_prefix(':')
}

fn strip_user_schema_prefix(attr: &str) -> &str {
    strip_user_schema_prefix_opt(attr).unwrap_or(attr)
}

fn expect_string(value: CompValue, attr: &'static str) -> Result<String, ScimError> {
    match value {
        CompValue::String(text) => Ok(text),
        CompValue::Bool(_) => Err(ScimError::invalid_filter(format!(
            "SCIM filter on `{attr}` requires a string value."
        ))),
    }
}

fn apply_attribute_predicate(
    acc: &mut FilterAccumulator,
    raw_attr: &str,
    value: CompValue,
) -> Result<(), ScimError> {
    let attr = strip_user_schema_prefix(raw_attr);
    if attr.eq_ignore_ascii_case("userName") {
        acc.set_user_name(expect_string(value, "userName")?);
    } else if attr.eq_ignore_ascii_case("emails.value") {
        acc.set_email(expect_string(value, "emails.value")?);
    } else if attr.eq_ignore_ascii_case("externalId") {
        acc.set_external_id(expect_string(value, "externalId")?);
    } else if attr.eq_ignore_ascii_case("id") {
        acc.set_user_id(expect_string(value, "id")?);
    } else if attr.eq_ignore_ascii_case("active") {
        let Some(flag) = value.into_scim_bool() else {
            return Err(ScimError::invalid_filter(
                "SCIM filter on `active` requires a boolean value.",
            ));
        };
        acc.set_active(flag);
    } else {
        return Err(ScimError::invalid_filter(
            "SCIM filter names an unsupported attribute.",
        ));
    }
    Ok(())
}
