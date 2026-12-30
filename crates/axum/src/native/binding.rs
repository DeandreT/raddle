use std::collections::BTreeMap;
use std::str::FromStr;

use axum::http::{HeaderMap, StatusCode};
use schemars::JsonSchema;
use serde_json::{Value, json};

use super::Problem;

/// Policy for malformed present query/header values. Missing values keep defaults.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum BindingPolicy {
    /// Preserve scalar defaults; drop malformed collection elements (6.x semantics).
    #[default]
    Lenient,
    /// Reject the entire value or collection with a named 400 problem.
    Strict,
}

/// Route parse failure status. Legacy APIs continue to use their original 400.
#[derive(Clone, Copy, Debug, Default)]
#[non_exhaustive]
pub enum RouteParseFailure {
    /// Native strong identifier compatibility mode.
    #[default]
    NotFound,
    /// Explicit malformed-input mode.
    BadRequest,
}

/// Declarative binding source for OpenAPI metadata.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ParameterSource {
    /// Case-sensitive route argument.
    Path,
    /// Decoded repeated query keys.
    Query,
    /// Case-insensitive HTTP header.
    Header,
    /// Form value (included in the request-body schema).
    Form,
}

/// A typed parameter's external name, schema, default and requiredness.
#[derive(Clone, Debug, PartialEq)]
pub struct Parameter {
    /// Public alias, not necessarily a Rust identifier.
    pub name: String,
    /// Binding location.
    pub source: ParameterSource,
    /// Whether absence is rejected by the application's binder.
    pub required: bool,
    /// Inline JSON schema, including defaults and annotations when supplied.
    pub schema: Value,
}

impl Parameter {
    /// Describes the actual parsed type, including arrays and newtype inner types.
    pub fn typed<T: JsonSchema>(name: &str, source: ParameterSource, required: bool) -> Self {
        Self {
            name: name.into(),
            source,
            required,
            schema: serde_json::to_value(schemars::schema_for!(T)).unwrap_or(Value::Bool(false)),
        }
    }

    /// Adds a declared default to the published schema.
    pub fn default(mut self, value: impl Into<Value>) -> Self {
        self.schema["default"] = value.into();
        self
    }

    pub(crate) fn metadata(&self) -> Value {
        json!({"name":self.name,"in":match self.source {ParameterSource::Path=>"path",ParameterSource::Query=>"query",ParameterSource::Header=>"header",ParameterSource::Form=>"form"},"required":self.required || self.source==ParameterSource::Path,"schema":self.schema})
    }

    pub(crate) fn uses_query_parser(&self) -> bool {
        self.source == ParameterSource::Query && needs_parser(&self.schema)
    }
}

// The diagnostic describes the declared contract. A bare string (including
// nullable strings and repeated strings) has nothing to reject or default.
fn needs_parser(schema: &Value) -> bool {
    let is_type = |name: &str| {
        let kind = &schema["type"];
        kind == name
            || kind.as_array().is_some_and(|types| {
                types.len() == 2
                    && types.iter().any(|t| t == name)
                    && types.iter().any(|t| t == "null")
            })
    };
    if is_type("array") {
        return schema.get("items").is_none_or(needs_parser);
    }
    !is_type("string")
        || [
            "enum",
            "const",
            "format",
            "pattern",
            "minLength",
            "maxLength",
            "allOf",
            "anyOf",
            "oneOf",
            "$ref",
        ]
        .into_iter()
        .any(|key| schema.get(key).is_some())
}

/// Explicit scalar/collection binding using Rust `FromStr`, including strong IDs.
/// Application constructors combine these values into mixed-source models.
#[derive(Debug, Default)]
pub struct Parameters {
    pub(crate) path: BTreeMap<String, String>,
    pub(crate) query: BTreeMap<String, Vec<String>>,
    pub(crate) headers: HeaderMap,
    pub(crate) query_policy: BindingPolicy,
    pub(crate) header_policy: BindingPolicy,
    pub(crate) route_failure: RouteParseFailure,
}

impl Parameters {
    /// Parses an optional case-sensitive route value; malformed is 404 by default.
    pub fn path<T: FromStr>(&self, name: &str) -> Result<Option<T>, Problem> {
        self.path
            .get(name)
            .map(|value| {
                value.parse().map_err(|_| match self.route_failure {
                    RouteParseFailure::NotFound => Problem::new(StatusCode::NOT_FOUND),
                    RouteParseFailure::BadRequest => Problem::invalid(name),
                })
            })
            .transpose()
    }

    /// Requires a route member. A name/case mismatch never falls back to query.
    pub fn required_path<T: FromStr>(&self, name: &str) -> Result<T, Problem> {
        self.path(name)?
            .ok_or_else(|| Problem::new(StatusCode::NOT_FOUND))
    }

    /// Binds a scalar query alias, preserving the explicit default on absence.
    pub fn query<T: FromStr>(&self, alias: &str, default: T) -> Result<T, Problem> {
        Ok(self.query_parsed(alias)?.unwrap_or(default))
    }

    /// Binds repeated query keys. Strict parsing is atomic; lenient drops bad items.
    pub fn query_many<T: FromStr>(&self, alias: &str) -> Result<Vec<T>, Problem> {
        self.query
            .get(alias)
            .into_iter()
            .flatten()
            .filter_map(|value| parsed(Some(value), alias, self.query_policy).transpose())
            .collect()
    }

    /// Preserves an explicit collection initializer when the query key is absent.
    /// Present malformed elements still follow the configured collection policy.
    pub fn query_many_or<T: FromStr>(
        &self,
        alias: &str,
        default: Vec<T>,
    ) -> Result<Vec<T>, Problem> {
        if self.query.contains_key(alias) {
            self.query_many(alias)
        } else {
            Ok(default)
        }
    }

    /// Binds a nullable collection, keeping its initializer when nothing parses.
    /// Strict mode still rejects any nonempty malformed element.
    pub fn query_optional_many<T: FromStr>(
        &self,
        alias: &str,
        default: Option<Vec<T>>,
    ) -> Result<Option<Vec<T>>, Problem> {
        let values = self.query_many(alias)?;
        Ok(if values.is_empty() {
            default
        } else {
            Some(values)
        })
    }

    /// Nullable query value with an explicit optional default.
    pub fn query_optional<T: FromStr>(
        &self,
        alias: &str,
        default: Option<T>,
    ) -> Result<Option<T>, Problem> {
        Ok(self.query_parsed(alias)?.or(default))
    }

    fn query_parsed<T: FromStr>(&self, alias: &str) -> Result<Option<T>, Problem> {
        let value = self.query.get(alias).map(|values| values.join(","));
        parsed(value.as_deref(), alias, self.query_policy)
    }

    /// Binds typed headers; repeated scalar headers are joined by commas.
    /// Credential headers remain the authenticator's responsibility.
    pub fn header<T: FromStr>(&self, alias: &str, default: T) -> Result<T, Problem> {
        Ok(self.header_parsed(alias)?.unwrap_or(default))
    }

    /// Reads a list-valued header in wire order. Split each occurrence on commas,
    /// trim entries and skip empty ones. Missing headers yield an empty list.
    /// Strict mode rejects the whole list on a malformed item; lenient skips it.
    /// Use only for simple lists, not quoted fields or credentials.
    pub fn header_many<T: FromStr>(&self, alias: &str) -> Result<Vec<T>, Problem> {
        let mut items = Vec::new();
        for raw in self.headers.get_all(alias).iter() {
            let raw = raw.to_str().map_err(|_| Problem::invalid(alias))?;
            for item in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                if let Some(value) = parsed(Some(item), alias, self.header_policy)? {
                    items.push(value);
                }
            }
        }
        Ok(items)
    }

    /// Keeps a collection property's initializer when no header item binds.
    /// A strict parse failure still rejects the request before assignment.
    pub fn header_optional_many<T: FromStr>(
        &self,
        alias: &str,
        default: Option<Vec<T>>,
    ) -> Result<Option<Vec<T>>, Problem> {
        let items = self.header_many(alias)?;
        Ok(if items.is_empty() {
            default
        } else {
            Some(items)
        })
    }

    /// Borrows raw headers without treating caller-selected values as identity.
    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    /// Nullable typed header with the same repeated-value and strictness rules.
    pub fn header_optional<T: FromStr>(
        &self,
        alias: &str,
        default: Option<T>,
    ) -> Result<Option<T>, Problem> {
        Ok(self.header_parsed(alias)?.or(default))
    }

    fn header_parsed<T: FromStr>(&self, alias: &str) -> Result<Option<T>, Problem> {
        let values: Result<Vec<_>, _> = self
            .headers
            .get_all(alias)
            .iter()
            .map(|value| value.to_str())
            .collect();
        let values = values.map_err(|_| Problem::invalid(alias))?;
        let value = (!values.is_empty()).then(|| values.join(","));
        parsed(value.as_deref(), alias, self.header_policy)
    }
}

fn parsed<T: FromStr>(
    value: Option<&str>,
    alias: &str,
    policy: BindingPolicy,
) -> Result<Option<T>, Problem> {
    let Some(value) = value else { return Ok(None) };
    match value.parse() {
        Ok(value) => Ok(Some(value)),
        // Empty raw values do not trigger strict rejection in the tagged binder.
        // Parse first so an empty string survives when it is a valid value.
        Err(_) if value.is_empty() || policy == BindingPolicy::Lenient => Ok(None),
        Err(_) => Err(Problem::invalid(alias)),
    }
}
