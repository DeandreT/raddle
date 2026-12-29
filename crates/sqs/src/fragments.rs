use std::collections::HashMap;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use sha2::{Digest, Sha256};
use tokio::time::Instant;
use uuid::Uuid;

use crate::receiver::Receipt;
use crate::{Attribute, Error, Message};

const ID: &str = "raddle-fragment-id";
const INDEX: &str = "raddle-fragment-index";
const COUNT: &str = "raddle-fragment-count";
const BODY_HASH: &str = "raddle-fragment-sha256";
pub(crate) const KEYS: [&str; 4] = [ID, INDEX, COUNT, BODY_HASH];
pub(crate) const MAX_FRAGMENTS: usize = 10;
const FRAGMENT_BYTES: usize = 200 * 1024;

pub(crate) fn has_header(message: &Message) -> bool {
    KEYS.iter().any(|key| message.attributes.contains_key(*key))
}

pub(crate) fn split(message: Message, id: Uuid, max_bytes: usize) -> Result<Vec<Message>, Error> {
    if has_header(&message) || message.attributes.len() > 10 - KEYS.len() {
        return Err(Error::Mapping);
    }
    let overhead = message.size()? - message.body.len();
    let max_body = FRAGMENT_BYTES.min(max_bytes.saturating_sub(overhead + 256));
    if max_body < 4 || message.body.len() > max_body * MAX_FRAGMENTS {
        return Err(Error::Mapping);
    }
    let mut body = message.body.as_str();
    let mut parts = Vec::new();
    while !body.is_empty() {
        let mut end = body.len().min(max_body);
        while !body.is_char_boundary(end) {
            end -= 1;
        }
        let (part, remaining) = body.split_at(end);
        parts.push(part.to_owned());
        body = remaining;
    }
    let count = parts.len();
    if !(2..=MAX_FRAGMENTS).contains(&count) {
        return Err(Error::Mapping);
    }
    let hash = URL_SAFE_NO_PAD.encode(Sha256::digest(message.body.as_bytes()));
    Ok(parts
        .into_iter()
        .enumerate()
        .map(|(index, body)| {
            let mut attributes = message.attributes.clone();
            attributes.insert(ID.into(), Attribute::string(id.to_string()));
            attributes.insert(INDEX.into(), number(index));
            attributes.insert(COUNT.into(), number(count));
            attributes.insert(BODY_HASH.into(), Attribute::string(hash.as_str()));
            Message { body, attributes }
        })
        .collect())
}

fn number(value: usize) -> Attribute {
    Attribute::Text {
        data_type: "Number".into(),
        value: value.to_string(),
    }
}

pub(crate) struct Header {
    id: Uuid,
    index: usize,
    count: usize,
    hash: [u8; 32],
}

impl Header {
    pub(crate) fn remove(message: &mut Message) -> Result<Option<Self>, Error> {
        if !has_header(message) {
            return Ok(None);
        }
        let [id, index, count, hash] = KEYS.map(|key| message.attributes.get(key));
        let parse = |attribute: Option<&Attribute>| -> Result<usize, Error> {
            attribute
                .and_then(|attribute| attribute.text()?.parse().ok())
                .ok_or(Error::Mapping)
        };
        let id: Uuid = id
            .and_then(|attr| attr.text()?.parse().ok())
            .ok_or(Error::Mapping)?;
        let index = parse(index)?;
        let count = parse(count)?;
        let hash = hash
            .and_then(Attribute::text)
            .and_then(|encoded| URL_SAFE_NO_PAD.decode(encoded).ok())
            .and_then(|bytes| bytes.try_into().ok())
            .ok_or(Error::Mapping)?;
        if id.is_nil() || !(2..=MAX_FRAGMENTS).contains(&count) || index >= count {
            return Err(Error::Mapping);
        }
        for key in KEYS {
            message.attributes.remove(key);
        }
        Ok(Some(Self {
            id,
            index,
            count,
            hash,
        }))
    }
}

#[derive(Default)]
pub(crate) struct Reassembler {
    sets: HashMap<(Uuid, [u8; 32]), Partial>,
}

struct Partial {
    expires: Instant,
    parts: Vec<Option<(Message, Receipt)>>,
    bytes: usize,
}

pub(crate) struct Assembled {
    pub message: Result<Message, Error>,
    pub receipts: Vec<Receipt>,
}

impl Reassembler {
    pub(crate) fn expire(&mut self) {
        let now = Instant::now();
        self.sets.retain(|_, set| {
            set.expires > now
                && set
                    .parts
                    .iter()
                    .flatten()
                    .all(|(_, receipt)| receipt.valid_at(now))
        });
    }

    pub(crate) fn accept(
        &mut self,
        header: Header,
        message: Message,
        receipt: Receipt,
        timeout: Duration,
        max_bytes: usize,
    ) -> Option<Assembled> {
        let key = (header.id, header.hash);
        let set = self.sets.entry(key).or_insert_with(|| Partial {
            expires: Instant::now() + timeout,
            parts: (0..header.count).map(|_| None).collect(),
            bytes: 0,
        });
        // No receipt in an incomplete or conflicting set ever gets deleted.
        if set.parts.len() != header.count
            || set.parts.iter().flatten().any(|(part, existing)| {
                part.attributes != message.attributes || existing.group != receipt.group
            })
        {
            self.sets.remove(&key);
            return None;
        }
        if let Some((old, previous)) = &set.parts[header.index] {
            if old.body != message.body {
                self.sets.remove(&key);
            } else if previous.message_id == receipt.message_id {
                set.parts[header.index] = Some((message, receipt));
            }
            return None;
        }
        set.bytes += message.body.len();
        if set.bytes > max_bytes {
            self.sets.remove(&key);
            return None;
        }
        set.parts[header.index] = Some((message, receipt));
        if set.parts.iter().any(Option::is_none) {
            return None;
        }
        let set = self.sets.remove(&key)?;
        let mut parts = set.parts.into_iter().flatten();
        let (mut message, first) = parts.next()?;
        let mut receipts = Vec::with_capacity(header.count);
        receipts.push(first);
        for (part, receipt) in parts {
            message.body.push_str(&part.body);
            receipts.push(receipt);
        }
        let digest: [u8; 32] = Sha256::digest(message.body.as_bytes()).into();
        let message = if digest == header.hash {
            Ok(message)
        } else {
            Err(Error::Mapping)
        };
        Some(Assembled { message, receipts })
    }
}
