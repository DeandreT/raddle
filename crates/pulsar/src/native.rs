use raddle::wire::EnvelopeLimits;

pub(crate) const MAX_SCHEMA_BYTES: usize = 65_536;

/// A bounded view of a native delivery. Properties, keys and schema version
/// are wire data; they do not select the configured connection or tenant.
pub struct NativeDelivery<'a> {
    /// Raw JSON, Avro or other provider payload bytes.
    pub payload: &'a [u8],
    /// The broker's native key string.
    pub partition_key: Option<&'a str>,
    /// Whether the key is a base64 representation of a binary key.
    pub partition_key_is_base64: bool,
    /// Version selected for this message by the producer and broker.
    pub schema_version: Option<&'a [u8]>,
    /// Native producer name supplied by Pulsar.
    pub producer: &'a str,
    /// Application properties as received, including duplicates if present.
    pub properties: &'a [pulsar::message::proto::KeyValue],
}

pub(crate) fn bounded<'a>(
    body: &[u8],
    key: Option<&str>,
    properties: impl Iterator<Item = (&'a str, &'a str)>,
) -> bool {
    let limits = EnvelopeLimits::default();
    if body.len() > limits.max_bytes || key.is_some_and(|key| key.is_empty() || key.len() > 256) {
        return false;
    }
    let mut bytes = 0;
    for (index, (name, value)) in properties.enumerate() {
        if index >= limits.max_headers
            || !(1..=128).contains(&name.len())
            || !name.bytes().all(|byte| byte.is_ascii_graphic())
            || value.len() > 4096
        {
            return false;
        }
        bytes += name.len() + value.len();
        if bytes > 16 * 1024 {
            return false;
        }
    }
    true
}
