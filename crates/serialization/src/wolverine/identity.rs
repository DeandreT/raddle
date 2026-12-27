//! Deterministic Wolverine V6.62.0 foreign identity derivations and `.NET Guid`
//! mixed-endian byte helpers.
//!
//! Every algorithm in this module matches the verified upstream Wolverine
//! V6.62.0 implementation (`3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e`):
//! - `KafkaRecordIdentity.cs` (`bd28a7ab`)
//! - `RedisStreamEntryIdentity.cs` (`c3251f34`)
//! - `JetStreamMessageIdentity.cs` (`44f04329`)
//! - `SqsMessageIdentity.cs` (`b09ceedb`)
//! - `PubsubMessageIdentity.cs` (`02d206a4`)
//! - `CloudEventsMapper.cs` (`1983b526`)

use sha2::{Digest, Sha256};
use uuid::Uuid;

/// RFC 9562 UUIDv5 namespace from `KafkaRecordIdentity.cs` (`04c92654-fb88-491a-a00f-3935b5dc8935`).
pub const KAFKA_IDENTITY_NAMESPACE: Uuid = Uuid::from_bytes([
    0x04, 0xc9, 0x26, 0x54, 0xfb, 0x88, 0x49, 0x1a, 0xa0, 0x0f, 0x39, 0x35, 0xb5, 0xdc, 0x89, 0x35,
]);

/// RFC 9562 UUIDv5 namespace from `RedisStreamEntryIdentity.cs` (`8d2f3c1e-6b0a-4f7e-9a51-2c4e7d90b3a6`).
pub const REDIS_IDENTITY_NAMESPACE: Uuid = Uuid::from_bytes([
    0x8d, 0x2f, 0x3c, 0x1e, 0x6b, 0x0a, 0x4f, 0x7e, 0x9a, 0x51, 0x2c, 0x4e, 0x7d, 0x90, 0xb3, 0xa6,
]);

/// RFC 9562 UUIDv5 namespace from `JetStreamMessageIdentity.cs` (`8f8b9c32-95aa-4f27-b44f-b5087c0b2830`).
pub const JETSTREAM_IDENTITY_NAMESPACE: Uuid = Uuid::from_bytes([
    0x8f, 0x8b, 0x9c, 0x32, 0x95, 0xaa, 0x4f, 0x27, 0xb4, 0x4f, 0xb5, 0x08, 0x7c, 0x0b, 0x28, 0x30,
]);

/// RFC 9562 UUIDv5 namespace from `SqsMessageIdentity.cs` (`6b0f2f5e-2c87-4d3e-9a51-7f4c1d2e8a93`).
pub const SQS_IDENTITY_NAMESPACE: Uuid = Uuid::from_bytes([
    0x6b, 0x0f, 0x2f, 0x5e, 0x2c, 0x87, 0x4d, 0x3e, 0x9a, 0x51, 0x7f, 0x4c, 0x1d, 0x2e, 0x8a, 0x93,
]);

/// Source discriminator for `SqsMessageIdentity.cs` (`sns` > `fragments` > `sqs`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SqsIdentityKind {
    /// SNS notification `MessageId` inside an SNS-to-SQS delivery.
    Sns,
    /// Multi-fragment reassembly key.
    Fragments,
    /// Native SQS `MessageId`.
    Sqs,
}

impl SqsIdentityKind {
    /// Wire discriminator string included in the UUIDv5 preimage.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Sns => "sns",
            Self::Fragments => "fragments",
            Self::Sqs => "sqs",
        }
    }
}

/// Encodes a UUID into `.NET Guid.ToByteArray()` mixed-endian order
/// (first three fields little-endian, final eight bytes big-endian).
pub fn to_dotnet_guid_bytes(id: Uuid) -> [u8; 16] {
    id.to_bytes_le()
}

/// Decodes `.NET Guid.ToByteArray()` mixed-endian bytes into a UUID.
pub fn from_dotnet_guid_bytes(bytes: [u8; 16]) -> Uuid {
    Uuid::from_bytes_le(bytes)
}

/// Derives Wolverine's deterministic Kafka record identity (`KafkaRecordIdentity.cs`).
pub fn kafka_record_identity(
    broker: &str,
    tenant_id: Option<&str>,
    group_id: &str,
    topic: &str,
    partition: i32,
    offset: i64,
) -> Uuid {
    let mut preimage = Vec::new();
    write_len_prefixed(&mut preimage, broker);
    write_len_prefixed(&mut preimage, tenant_id.unwrap_or(""));
    write_len_prefixed(&mut preimage, group_id);
    write_len_prefixed(&mut preimage, topic);
    preimage.extend_from_slice(&partition.to_be_bytes());
    preimage.extend_from_slice(&offset.to_be_bytes());
    Uuid::new_v5(&KAFKA_IDENTITY_NAMESPACE, &preimage)
}

/// Derives Wolverine's deterministic Redis Streams entry identity
/// (`RedisStreamEntryIdentity.cs`).
pub fn redis_stream_entry_identity(
    broker: &str,
    tenant_id: Option<&str>,
    db: i32,
    consumer_group: &str,
    stream_key: &str,
    entry_id: &str,
) -> Uuid {
    let mut preimage = Vec::new();
    write_len_prefixed(&mut preimage, broker);
    write_len_prefixed(&mut preimage, tenant_id.unwrap_or(""));
    preimage.extend_from_slice(&db.to_be_bytes());
    write_len_prefixed(&mut preimage, consumer_group);
    write_len_prefixed(&mut preimage, stream_key);
    write_len_prefixed(&mut preimage, entry_id);
    Uuid::new_v5(&REDIS_IDENTITY_NAMESPACE, &preimage)
}

/// Derives Wolverine's deterministic NATS JetStream message identity
/// (`JetStreamMessageIdentity.cs`).
pub fn jetstream_message_identity(
    transport: &str,
    tenant_id: Option<&str>,
    stream: &str,
    stream_created_utc_ticks: i64,
    consumer: &str,
    stream_seq: u64,
) -> Uuid {
    let mut preimage = Vec::new();
    write_len_prefixed(&mut preimage, transport);
    write_len_prefixed(&mut preimage, tenant_id.unwrap_or(""));
    write_len_prefixed(&mut preimage, stream);
    preimage.extend_from_slice(&stream_created_utc_ticks.to_be_bytes());
    write_len_prefixed(&mut preimage, consumer);
    preimage.extend_from_slice(&stream_seq.to_be_bytes());
    Uuid::new_v5(&JETSTREAM_IDENTITY_NAMESPACE, &preimage)
}

/// Selects the highest-precedence non-blank SQS identity source matching
/// `SqsMessageIdentity.cs`: `sns` > `fragments` > `sqs`.
pub fn select_sqs_identity_source<'a>(
    sns_message_id: Option<&'a str>,
    fragments_key: Option<&'a str>,
    sqs_message_id: Option<&'a str>,
) -> (SqsIdentityKind, Option<&'a str>) {
    if let Some(id) = sns_message_id.filter(|s| !s.trim().is_empty()) {
        return (SqsIdentityKind::Sns, Some(id));
    }
    if let Some(key) = fragments_key.filter(|s| !s.trim().is_empty()) {
        return (SqsIdentityKind::Fragments, Some(key));
    }
    (SqsIdentityKind::Sqs, sqs_message_id)
}

/// Derives Wolverine's deterministic Amazon SQS message identity
/// (`SqsMessageIdentity.cs`).
pub fn sqs_message_identity(
    broker: &str,
    tenant_id: Option<&str>,
    queue_name: &str,
    kind: SqsIdentityKind,
    message_id: Option<&str>,
) -> Uuid {
    let mut preimage = Vec::new();
    write_len_prefixed(&mut preimage, broker);
    write_len_prefixed(&mut preimage, tenant_id.unwrap_or(""));
    write_len_prefixed(&mut preimage, queue_name);
    write_len_prefixed(&mut preimage, kind.as_str());
    write_len_prefixed(&mut preimage, message_id.unwrap_or(""));
    Uuid::new_v5(&SQS_IDENTITY_NAMESPACE, &preimage)
}

/// Derives Wolverine's deterministic Google Cloud Pub/Sub message identity
/// (`PubsubMessageIdentity.cs`).
///
/// Unlike the other four broker helpers, Wolverine V6.62.0 derives this ID by
/// taking the first 16 bytes of `SHA256("pubsub:{subscription}:{message_id}")`
/// and passing them directly to `.NET new Guid(ReadOnlySpan<byte>)`
/// (mixed-endian, not RFC 9562 UUIDv5).
pub fn pubsub_message_identity(full_subscription_resource: &str, message_id: &str) -> Uuid {
    let mut hasher = Sha256::new();
    hasher.update(b"pubsub:");
    hasher.update(full_subscription_resource.as_bytes());
    hasher.update(b":");
    hasher.update(message_id.as_bytes());
    let digest = hasher.finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    from_dotnet_guid_bytes(bytes)
}

/// Derives Wolverine's deterministic CloudEvents fallback identity for non-GUID
/// `id` attributes (`CloudEventsMapper.cs` lines 546–554).
///
/// Computes `SHA256("{source}\n{id}")[..16]`, stamps version 5 in mixed-endian
/// byte 7 and RFC 4122 variant in byte 8, and constructs via
/// [`from_dotnet_guid_bytes`].
pub fn cloudevents_stable_id(source: Option<&str>, id: Option<&str>) -> Uuid {
    let mut hasher = Sha256::new();
    hasher.update(source.unwrap_or("").as_bytes());
    hasher.update(b"\n");
    hasher.update(id.unwrap_or("").as_bytes());
    let digest = hasher.finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    bytes[7] = (bytes[7] & 0x0F) | 0x50;
    bytes[8] = (bytes[8] & 0x3F) | 0x80;
    from_dotnet_guid_bytes(bytes)
}

fn write_len_prefixed(out: &mut Vec<u8>, value: &str) {
    let len = i32::try_from(value.len()).unwrap_or(i32::MAX);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(value.as_bytes());
}
