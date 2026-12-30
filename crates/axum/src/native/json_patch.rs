use std::marker::PhantomData;

use axum::http::StatusCode;
use raddle::RuntimeBuilder;
use schemars::JsonSchema;
use serde::de::{DeserializeOwned, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value, json};

use super::{BodyMode, Endpoint, EndpointContract, EndpointRegistration, Problem};

const MEDIA: &str = "application/json-patch+json";
const MAX_OPS: usize = 128;
pub(super) const APPLICATION_PROBLEM: &str = "urn:raddle:json-patch:application";
const TITLE: &str = "The JSON patch could not be applied";

/// One RFC 6902 operation. Authorize both the destination and any source
/// pointer, including reads by `test` and `copy`, before applying a document.
#[derive(Deserialize, JsonSchema)]
#[serde(tag = "op", rename_all = "lowercase")]
pub enum PatchOperation {
    /// Insert an array element or set an object member or the root.
    Add {
        /// Destination JSON Pointer.
        path: String,
        /// New value, including explicit null.
        value: Value,
    },
    /// Delete an existing value.
    Remove {
        /// Existing JSON Pointer.
        path: String,
    },
    /// Replace an existing value.
    Replace {
        /// Existing JSON Pointer.
        path: String,
        /// Replacement value.
        value: Value,
    },
    /// Remove the source before evaluating the destination.
    Move {
        /// Existing source pointer.
        from: String,
        /// Destination pointer.
        path: String,
    },
    /// Insert a copy of the source.
    Copy {
        /// Existing source pointer.
        from: String,
        /// Destination pointer.
        path: String,
    },
    /// Require equality before continuing.
    Test {
        /// Existing JSON Pointer.
        path: String,
        /// Expected value.
        value: Value,
    },
}

/// An ordered patch for the serialized representation of `T`.
/// Bind with `RequestInput::json_or_422` or the ordinary 400 JSON reader.
pub struct JsonPatch<T> {
    operations: Vec<PatchOperation>,
    model: PhantomData<fn() -> T>,
}

impl<'de, T> Deserialize<'de> for JsonPatch<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Document<T>(PhantomData<fn() -> T>);
        impl<'de, T> Visitor<'de> for Document<T> {
            type Value = JsonPatch<T>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON Patch operation array")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut operations = Vec::new();
                while let Some(op) = seq.next_element()? {
                    if operations.len() == MAX_OPS {
                        return Err(serde::de::Error::custom("too many patch operations"));
                    }
                    operations.push(op);
                }
                Ok(JsonPatch {
                    operations,
                    model: PhantomData,
                })
            }
        }
        deserializer.deserialize_seq(Document::<T>(PhantomData))
    }
}

impl<E: Endpoint> EndpointRegistration<E> {
    /// Register a required typed patch for both JSON Patch and JSON.
    /// The contract supplies `BodyMode::Json { optional: false, max_bytes }`.
    /// Leave `accepts` unset; the registration owns both media aliases.
    pub fn prepare_json_patch<T>(
        runtime: &mut RuntimeBuilder,
        mut contract: EndpointContract,
        endpoint: E,
    ) -> Result<Self, Problem>
    where
        E: Endpoint<Input = JsonPatch<T>>,
        T: Serialize + DeserializeOwned + 'static,
    {
        if contract.accepts.is_some()
            || !matches!(
                contract.body,
                BodyMode::Json {
                    optional: false,
                    ..
                }
            )
        {
            return Err(Problem::invalid("JSON Patch body"));
        }
        contract.accepts = Some(MEDIA.into());
        let mut registration = Self::prepare(runtime, contract, endpoint)?;
        registration.json_patch = true;
        Ok(registration)
    }
}

pub(super) fn describe(operation: &mut Value, name: &str, schemas: &mut Map<String, Value>) {
    let mut schema = schemars::schema_for!(Vec<PatchOperation>).to_value();
    schema["maxItems"] = json!(MAX_OPS);
    let schema = crate::specification::value_schema(schema, &format!("Patch_{name}"), schemas);
    operation["requestBody"] = json!({"required":true, "content":{
        (MEDIA):{"schema":schema}, "application/json":{"schema":schema}
    }});
    let response =
        &mut operation["responses"]["422"]["content"]["application/problem+json"]["schema"];
    *response = json!({"anyOf":[response, {
        "type":"object", "required":["type","status","title","detail","errors"],
        "properties":{
            "type":{"const":APPLICATION_PROBLEM}, "status":{"const":422},
            "title":{"const":TITLE}, "detail":{"type":"string"},
            "errors":{"type":"array","items":{"type":"string"},"minItems":1}
        }
    }]});
}

fn failure(index: usize, reason: &str) -> Problem {
    let mut problem = Problem::new(StatusCode::UNPROCESSABLE_ENTITY);
    problem.kind = APPLICATION_PROBLEM.into();
    problem.title = TITLE.into();
    let detail = format!("Operation {index}: {reason}");
    problem.extensions.insert("errors".into(), json!([detail]));
    problem.detail(detail)
}

impl<T> JsonPatch<T> {
    /// Inspect the ordered operations during authorization or validation.
    pub fn operations(&self) -> &[PatchOperation] {
        &self.operations
    }

    /// Apply to a private JSON snapshot and deserialize the final candidate.
    /// No writes to the target or store occur. Use a round-trippable DTO
    /// with `deny_unknown_fields` and authorize its writable paths explicitly.
    /// The target and each intermediate result must fit `max_bytes` encoded.
    pub fn apply(&self, target: &T, max_bytes: usize) -> Result<T, Problem>
    where
        T: Serialize + DeserializeOwned,
    {
        let value = serde_json::to_value(target).map_err(|_| Problem::internal())?;
        if !fits(&value, max_bytes) {
            return Err(Problem::new(StatusCode::PAYLOAD_TOO_LARGE));
        }
        let mut document = Some(value);
        for (i, op) in self.operations.iter().enumerate() {
            apply_one(&mut document, op)
                .ok_or_else(|| failure(i + 1, "invalid pointer, operation or test"))?;
            if document.as_ref().is_some_and(|v| !fits(v, max_bytes)) {
                return Err(failure(i + 1, "document limit exceeded"));
            }
        }
        let value = document.ok_or_else(|| failure(self.operations.len(), "missing document"))?;
        serde_json::from_value(value).map_err(|_| {
            failure(
                self.operations.len(),
                "result does not match the target type",
            )
        })
    }
}

// Bound copy growth and nesting before the next operation can duplicate a subtree.
fn fits(value: &Value, max_bytes: usize) -> bool {
    fn shallow(v: &Value, depth: usize) -> bool {
        match v {
            Value::Array(a) => depth > 0 && a.iter().all(|v| shallow(v, depth - 1)),
            Value::Object(m) => depth > 0 && m.values().all(|v| shallow(v, depth - 1)),
            _ => true,
        }
    }
    shallow(value, 64) && serde_json::to_vec(value).is_ok_and(|b| b.len() <= max_bytes)
}

fn pointer(path: &str) -> Option<&str> {
    let mut bytes = path.bytes();
    while let Some(b) = bytes.next() {
        if b == b'~' && !matches!(bytes.next(), Some(b'0' | b'1')) {
            return None;
        }
    }
    Some(path)
}

fn parent<'a>(doc: &'a mut Option<Value>, path: &str) -> Option<(&'a mut Value, String)> {
    let (prefix, key) = pointer(path)?.rsplit_once('/')?;
    let container = doc.as_mut()?.pointer_mut(prefix)?;
    Some((container, key.replace("~1", "/").replace("~0", "~")))
}

fn index(key: &str) -> Option<usize> {
    if key.starts_with('+') || (key.len() > 1 && key.starts_with('0')) {
        return None;
    }
    key.parse().ok()
}

fn add(doc: &mut Option<Value>, path: &str, value: Value) -> Option<()> {
    if path.is_empty() {
        *doc = Some(value);
        return Some(());
    }
    match parent(doc, path)? {
        (Value::Object(map), key) => {
            map.insert(key, value);
        }
        (Value::Array(items), key) => {
            let i = if key == "-" {
                items.len()
            } else {
                index(&key)?
            };
            if i > items.len() {
                return None;
            }
            items.insert(i, value);
        }
        _ => return None,
    }
    Some(())
}

fn remove(doc: &mut Option<Value>, path: &str) -> Option<Value> {
    if path.is_empty() {
        return doc.take();
    }
    match parent(doc, path)? {
        (Value::Object(map), key) => map.remove(&key),
        (Value::Array(items), key) => {
            let i = index(&key)?;
            (i < items.len()).then(|| items.remove(i))
        }
        _ => None,
    }
}

fn apply_one(doc: &mut Option<Value>, operation: &PatchOperation) -> Option<()> {
    use PatchOperation::*;
    match operation {
        Add { path, value } => add(doc, path, value.clone()),
        Remove { path } => remove(doc, path).map(drop),
        Replace { path, value } => {
            *doc.as_mut()?.pointer_mut(pointer(path)?)? = value.clone();
            Some(())
        }
        Copy { from, path } => {
            let value = doc.as_ref()?.pointer(pointer(from)?)?.clone();
            add(doc, path, value)
        }
        Move { from, path } => {
            if path
                .strip_prefix(from.as_str())
                .is_some_and(|s| s.starts_with('/'))
            {
                return None;
            }
            let value = remove(doc, from)?;
            add(doc, path, value)
        }
        Test { path, value } => equal(doc.as_ref()?.pointer(pointer(path)?)?, value).then_some(()),
    }
}

// At ±2^53 even a neighboring integer can round to the same parsed float.
// Reject mixed comparisons there and beyond, while retaining 1 == 1.0.
fn equal(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| equal(a, b))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len() && a.iter().all(|(k, v)| b.get(k).is_some_and(|w| equal(v, w)))
        }
        (Value::Number(a), Value::Number(b)) if a.is_f64() != b.is_f64() => {
            let (float, int) = if a.is_f64() { (a, b) } else { (b, a) };
            let int = int
                .as_i64()
                .map(i128::from)
                .or_else(|| int.as_u64().map(i128::from));
            float.as_f64().is_some_and(|n| {
                n.abs() < 9_007_199_254_740_992.0 && n.fract() == 0.0 && Some(n as i128) == int
            })
        }
        _ => left == right,
    }
}
