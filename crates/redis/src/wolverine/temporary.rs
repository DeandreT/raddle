//! Invocation-scoped Redis reply streams. Only Redis owns the expiry clock.

use redis::aio::ConnectionLike;
use redis::streams::StreamRangeReply;

use super::*;
use raddle_serialization::wolverine::ReplyUriAllowlist;

const MARKER: &str = "raddle-temporary-reply";

// Check command permissions before creating anything: script errors do not
// roll back earlier Redis writes. No caller-supplied stream can be adopted.
const CREATE: &str = r#"
if redis.call('EXISTS', KEYS[1]) ~= 0 then return 0 end
if not redis.acl_check_cmd('PEXPIRE', KEYS[1], ARGV[2]) then return 0 end
redis.call('XADD', KEYS[1], '1-0', 'owner', ARGV[1])
return redis.call('PEXPIRE', KEYS[1], ARGV[2])
"#;

// Check and act in one script. Never touch a replacement key or reset its TTL.
const OWNED: &str = r#"
if redis.call('PTTL', KEYS[1]) <= 0 then return nil end
local first = redis.call('XRANGE', KEYS[1], '1-0', '1-0')
if not first[1] or first[1][2][1] ~= 'owner' or first[1][2][2] ~= ARGV[1] then
    return nil
end
if ARGV[2] == 'close' then return redis.call('DEL', KEYS[1]) end
if ARGV[2] == 'read' then
    return redis.call('XRANGE', KEYS[1], '(' .. ARGV[3], '+', 'COUNT', 1)
end
return redis.call('XADD', KEYS[1], 'NOMKSTREAM', '*', unpack(ARGV, 3))
"#;

/// A fresh one-use destination. Install its exact URI in each trusted endpoint
/// binding before dispatch. Neither this plan nor the pending handle is clonable.
pub struct TemporaryReply {
    db: i32,
    stream: String,
    ttl: Duration,
}

impl TemporaryReply {
    /// Generate a random mailbox in a reserved application namespace. The
    /// deadline is fixed at creation (1 ms through 30 minutes); no renewal.
    pub fn new(prefix: &str, db: i32, ttl: Duration) -> Result<Self, Error> {
        let prefix = prefix.strip_suffix(':').unwrap_or(prefix);
        if db < 0
            || prefix.is_empty()
            || !prefix
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
            || ttl < Duration::from_millis(1)
            || ttl > Duration::from_secs(1800)
        {
            return Err(Error::Invalid("temporary reply configuration"));
        }
        let stream = format!("{prefix}:wolverine.response.{}", Uuid::new_v4().simple());
        crate::config::key(&stream)?;
        Ok(Self { db, stream, ttl })
    }

    /// Explicitly grant only this locally generated database/key pair.
    /// Never build a reply allowlist from received message metadata.
    pub fn allow_exact(&self, list: &mut ReplyUriAllowlist) -> Result<(), WolverineError> {
        list.allow_temporary_redis(self.db, &self.stream)
    }

    /// Provision the expiring stream before sending one request to a configured
    /// alias. A cancelled or uncertain send leaves expiry in Redis's custody.
    pub async fn start(
        self,
        peer: &WolverineRedisPeer,
        broker: &Broker,
        alias: &str,
        request: &Envelope,
        mut meta: WolverineMetadata,
    ) -> Result<PendingReply, Error> {
        if broker.connection.get_db() != i64::from(self.db)
            || !broker.routes.contains_key(alias)
            || broker.routes.values().any(|key| key == &self.stream)
            || meta.reply_uri.is_some()
            || meta.is_response
            || meta.foreign_headers.contains_key(MARKER)
            || meta.reply_requested.as_deref().is_none_or(str::is_empty)
        {
            return Err(Error::Invalid("temporary request"));
        }
        meta.reply_uri = Some(format!("redis://stream/{}/{}", self.db, self.stream));
        if !peer
            .codec
            .binding
            .reply_allowlist()
            .is_temporary_redis(self.db, &self.stream)
            || peer.codec.validate_reply_stream(&meta, self.db).as_ref() != Ok(&self.stream)
        {
            return Err(Error::Invalid("unallowlisted reply stream"));
        }
        let nonce = Uuid::new_v4();
        let owner = format!("{}:{nonce}", request.id());
        meta.foreign_headers
            .insert(MARKER.into(), nonce.to_string());
        let correlation = meta
            .correlation_id
            .clone()
            .filter(|s| !s.is_empty())
            .or_else(|| request.correlation_id().map(|id| id.to_string()))
            .unwrap_or_else(|| request.id().to_string());
        meta.correlation_id = Some(correlation.clone());
        let entry = peer
            .codec
            .encode(request, &meta)
            .map_err(|_| Error::Invalid("wolverine encode"))?;
        let created: i64 = broker
            .script(
                redis::Script::new(CREATE)
                    .key(&self.stream)
                    .arg(&owner)
                    .arg(self.ttl.as_millis() as u64),
            )
            .await?;
        if created != 1 {
            return Err(Error::Invalid("temporary reply unavailable"));
        }
        broker
            .send_wolverine_fields(alias, entry.body_field, &entry.as_slices())
            .await?;
        Ok(PendingReply {
            broker: broker.clone(),
            codec: peer.codec.clone(),
            stream: self.stream,
            owner,
            request: request.id(),
            correlation,
            expected: meta.reply_requested.ok_or(Error::Invalid("reply type"))?,
            cursor: "1-0".into(),
        })
    }
}

pub(super) fn reply_owner(
    broker: &Broker,
    db: i32,
    meta: &WolverineMetadata,
    request: Uuid,
) -> Result<String, Error> {
    let raw = meta
        .foreign_headers
        .get(MARKER)
        .ok_or(Error::Invalid("temporary reply marker"))?;
    if broker.connection.get_db() != i64::from(db) || meta.id != Some(request) {
        return Err(Error::Invalid("temporary reply identity"));
    }
    let nonce = Uuid::parse_str(raw).map_err(|_| Error::Invalid("temporary reply marker"))?;
    Ok(format!("{request}:{nonce}"))
}

pub(crate) async fn append(
    broker: &Broker,
    stream: &str,
    owner: &str,
    fields: &[(&str, &[u8])],
) -> Result<Receipt, Error> {
    let script = redis::Script::new(OWNED);
    let mut invocation = script.key(stream);
    invocation.arg(owner).arg("append");
    for (key, value) in fields {
        invocation.arg(*key).arg(*value);
    }
    let id: Option<String> = broker.script(&invocation).await?;
    Ok(Receipt {
        stream: "[temporary]".into(),
        id: id.ok_or(Error::Lost)?,
    })
}

/// The exclusive requester. Dropping the handle needs no runtime or cleanup task.
pub struct PendingReply {
    broker: Broker,
    codec: WolverineRedisCodec,
    stream: String,
    owner: String,
    request: Uuid,
    correlation: String,
    expected: String,
    cursor: String,
}

impl PendingReply {
    /// Examine at most one entry. Unrelated messages advance the cursor without
    /// completing the call. A match closes the mailbox. Expiry returns `Lost`.
    pub async fn try_receive(&mut self) -> Result<Option<Envelope>, Error> {
        let page: Option<StreamRangeReply> = self
            .broker
            .script(
                redis::Script::new(OWNED)
                    .key(&self.stream)
                    .arg(&self.owner)
                    .arg("read")
                    .arg(&self.cursor),
            )
            .await?;
        let Some(row) = page.ok_or(Error::Lost)?.ids.pop() else {
            return Ok(None);
        };
        self.cursor = row.id;
        let native = crate::native::NativeFields::new_interop(
            &row.map,
            BODY_FIELD,
            self.broker.config.envelope.max_bytes,
        )
        .map_err(|_| Error::Invalid("temporary reply fields"))?;
        let fields: Vec<_> = native.iter().collect();
        let decoded = self
            .codec
            .decode_fields(&self.stream, &self.cursor, &fields, None, None)
            .map_err(|_| Error::Invalid("temporary reply decode"))?;
        let WolverineDecoded::Message(message) = decoded else {
            return Ok(None);
        };
        let meta = message.metadata;
        if !meta.is_response
            || meta.conversation_id != Some(self.request)
            || meta.correlation_id.as_ref() != Some(&self.correlation)
            || meta.message_type.as_ref() != Some(&self.expected)
        {
            return Ok(None);
        }
        self.remove().await?;
        Ok(Some(message.envelope))
    }

    /// Explicitly abandon the invocation and remove only its own live stream.
    pub async fn close(self) -> Result<(), Error> {
        self.remove().await
    }

    async fn remove(&self) -> Result<(), Error> {
        let deleted: Option<i64> = self
            .broker
            .script(
                redis::Script::new(OWNED)
                    .key(&self.stream)
                    .arg(&self.owner)
                    .arg("close"),
            )
            .await?;
        if deleted == Some(1) {
            Ok(())
        } else {
            Err(Error::Lost)
        }
    }
}
