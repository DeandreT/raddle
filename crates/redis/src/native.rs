use std::collections::HashMap;

use raddle::wire::WireError;
use redis::Value;

pub(crate) const MAX_FIELDS: usize = 32;

/// Bounded, unordered fields on a held Redis entry, including the selected raw
/// body field. Values are publisher data; authorization comes from the binding.
pub struct NativeFields<'a>(&'a HashMap<String, Value>);

impl<'a> NativeFields<'a> {
    pub(crate) fn new(
        fields: &'a HashMap<String, Value>,
        body_field: &str,
        max_body_bytes: usize,
    ) -> Result<Self, WireError> {
        if fields.len() > MAX_FIELDS {
            return Err(WireError::Invalid("stream fields"));
        }
        for (key, value) in fields {
            let Value::BulkString(bytes) = value else {
                return Err(WireError::Invalid("stream field type"));
            };
            if !valid_field(key, bytes, body_field, max_body_bytes) {
                return Err(WireError::Invalid("stream metadata limit"));
            }
        }
        if !fields.contains_key(body_field) {
            return Err(WireError::Invalid("missing stream body"));
        }
        Ok(Self(fields))
    }

    /// Looks up the bytes of a body or metadata field.
    pub fn get(&self, key: &str) -> Option<&'a [u8]> {
        match self.0.get(key)? {
            Value::BulkString(bytes) => Some(bytes),
            _ => None,
        }
    }

    /// Iterates fields without copying values. Redis SDK map semantics apply:
    /// field order and repeated field names are not retained.
    pub fn iter(&self) -> impl Iterator<Item = (&'a str, &'a [u8])> {
        self.0.iter().filter_map(|(key, value)| match value {
            Value::BulkString(bytes) => Some((key.as_str(), bytes.as_slice())),
            _ => None,
        })
    }
}

pub(crate) fn valid_field(
    key: &str,
    value: &[u8],
    body_field: &str,
    max_body_bytes: usize,
) -> bool {
    let max_bytes = if key == body_field {
        max_body_bytes
    } else {
        2048
    };
    !key.is_empty() && key.len() <= 64 && value.len() <= max_bytes
}
