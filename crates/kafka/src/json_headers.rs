use std::collections::{BTreeMap, BTreeSet};
use std::str::{Utf8Error, from_utf8};

use rdkafka::message::{Headers, Message, OwnedMessage};

// Wolverine EnvelopeSerializer.ReservedHeaderKeys plus Raddle's tenant spelling.
pub(super) const RESERVED_HEADERS: &[&str] = &[
    "source",
    "message-type",
    "reply-uri",
    "content-type",
    "correlation-id",
    "saga-id",
    "conversation-id",
    "destination",
    "accepted-content-types",
    "id",
    "parent-id",
    "group-id",
    "deduplication-id",
    "reply-requested",
    "ack-requested",
    "is-response",
    "time-to-send",
    "keep-until",
    "attempts",
    "deliver-by",
    "tenant-id",
    "tenant",
    "topic-name",
    "user-name",
    "partition-key",
];

pub(super) fn reserved(name: &str) -> bool {
    let name: String = name
        .chars()
        .filter(|character| !matches!(character, '-' | '_' | '.'))
        .map(|character| character.to_ascii_lowercase())
        .collect();
    name.starts_with("raddle")
        || name.starts_with("wolverine")
        || matches!(
            name.as_str(),
            "id" | "messageid"
                | "tenant"
                | "tenantid"
                | "saga"
                | "sagaid"
                | "correlationid"
                | "causationid"
                | "authorization"
                | "trustedsource"
                | "protocolversion"
        )
}

pub(super) fn v7_headers(
    message: &OwnedMessage,
    selected: Option<&BTreeSet<String>>,
) -> Result<BTreeMap<String, String>, Utf8Error> {
    let mut seen = BTreeSet::new();
    let mut headers = BTreeMap::new();
    for header in message.headers().into_iter().flat_map(Headers::iter) {
        let name = header.key;
        if selected.is_some_and(|names| !names.contains(name))
            || RESERVED_HEADERS.contains(&name)
            || reserved(name)
            || !seen.insert(name)
        {
            continue;
        }
        // Claim the name before dropping a null. Never decode a shadowed value.
        if let Some(bytes) = header.value {
            let value = if selected.is_some() {
                from_utf8(bytes)?.to_owned()
            } else {
                String::from_utf8_lossy(bytes).into_owned()
            };
            headers.insert(name.to_owned(), value);
        }
    }
    headers.insert(
        "wolverine-kafka-record-key".into(),
        from_utf8(message.key().unwrap_or_default())?.to_owned(),
    );
    Ok(headers)
}
