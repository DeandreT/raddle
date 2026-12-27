use raddle::wire::{Envelope, WireError};
use redis::streams::StreamId;
use tokio::sync::OwnedSemaphorePermit;

use crate::{AckMode, Broker, Error, NativeFields, Source};

const SETTLE: &str = r#"
local p = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if #p == 0 or p[1][2] ~= ARGV[3] or p[1][4] ~= tonumber(ARGV[4]) then return 0 end
if ARGV[5] == 'delete' then
  local r = redis.call('XACKDEL', KEYS[1], ARGV[1], 'ACKED', 'IDS', 1, ARGV[2])
  if r[1] == 1 or r[1] == 2 then return 1 else return 0 end
end
return redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
"#;

const DEAD_LETTER: &str = r#"
local p = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if #p == 0 or p[1][2] ~= ARGV[3] or p[1][4] ~= tonumber(ARGV[4]) then return false end
local settle = {'XACK', KEYS[1], ARGV[1], ARGV[2]}
if ARGV[5] == 'delete' then
  settle = {'XACKDEL', KEYS[1], ARGV[1], 'ACKED', 'IDS', 1, ARGV[2]}
end
-- Redis scripts do not roll back earlier writes. Check settlement permission
-- before copying the body so a corrected retry cannot create a second copy.
if redis.acl_check_cmd and not redis.acl_check_cmd(unpack(settle)) then
  return redis.error_reply('source settlement permission required')
end
local copy = {'XADD', KEYS[2], '*'}
for i = 7, #ARGV do
  copy[#copy + 1] = ARGV[i]
end
local diagnostics = {'source-stream', KEYS[1], 'source-id', ARGV[2], 'attempt', ARGV[4], 'reason', ARGV[6]}
for _, value in ipairs(diagnostics) do
  copy[#copy + 1] = value
end
local id = redis.call(unpack(copy))
redis.call(unpack(settle))
return id
"#;

const PROGRESS: &str = r#"
local p = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if #p == 0 or p[1][2] ~= ARGV[3] or p[1][4] ~= tonumber(ARGV[4]) then return 0 end
local r = redis.call('XCLAIM', KEYS[1], ARGV[1], ARGV[3], 0, ARGV[2], 'IDLE', 0, 'JUSTID')
return #r
"#;

/// An unsettled native entry. Private consumer/generation fencing prevents an old
/// owner from acknowledging an entry reclaimed by another receiver.
pub struct HeldMessage {
    broker: Broker,
    stream: String,
    group: String,
    consumer: String,
    source: Source,
    entry: StreamId,
    generation: usize,
    permit: Option<OwnedSemaphorePermit>,
    settled: bool,
    received_at: std::time::Instant,
}
impl HeldMessage {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        broker: Broker,
        stream: String,
        group: String,
        consumer: String,
        source: Source,
        entry: StreamId,
        generation: usize,
        permit: OwnedSemaphorePermit,
    ) -> Self {
        Self {
            broker,
            stream,
            group,
            consumer,
            source,
            entry,
            generation,
            permit: Some(permit),
            settled: false,
            received_at: std::time::Instant::now(),
        }
    }
    /// Stable native identity, even for malformed bodies.
    pub fn id(&self) -> &str {
        &self.entry.id
    }
    /// Redis's delivery/claim generation.
    pub fn attempt(&self) -> usize {
        self.generation
    }
    /// Caller-trusted source and tenant.
    pub fn source(&self) -> &Source {
        &self.source
    }
    /// Fenced idle reset for queued/running entries. JUSTID avoids changing the claim
    /// generation; a reclaimed receipt cannot be renewed. Extension is capped at one hour.
    pub async fn progress(&mut self) -> Result<(), Error> {
        self.check()?;
        if self.received_at.elapsed() > std::time::Duration::from_secs(3600) {
            return Err(Error::Lost);
        }
        let script = redis::Script::new(PROGRESS);
        let result: i64 = self
            .broker
            .script(
                script
                    .key(&self.stream)
                    .arg(&self.group)
                    .arg(&self.entry.id)
                    .arg(&self.consumer)
                    .arg(self.generation),
            )
            .await?;
        if result != 1 {
            return Err(Error::Lost);
        }
        Ok(())
    }
    /// Bounded validated envelope, without losing settlement ownership on decode failure.
    pub fn decode(&self) -> Result<Envelope, WireError> {
        Envelope::from_slice(self.body()?, self.broker.config.envelope)
    }
    /// Bounded raw native body. Other native fields have separate small metadata limits.
    pub fn body(&self) -> Result<&[u8], WireError> {
        self.native_fields("body")?
            .get("body")
            .ok_or(WireError::Invalid("missing stream body"))
    }
    /// Borrows a foreign entry's explicit body field and its bounded metadata.
    /// Read `source()` for trusted tenant/endpoint and `id()` for native identity.
    pub fn native_fields(&self, body_field: &str) -> Result<NativeFields<'_>, WireError> {
        self.check()
            .map_err(|_| WireError::Invalid("settled Redis receipt"))?;
        NativeFields::new(
            &self.entry.map,
            body_field,
            self.broker.config.envelope.max_bytes,
        )
    }
    /// Borrows a foreign entry's explicit body field under the opt-in Wolverine
    /// interop budget (up to 64 fields and 16 KiB metadata values).
    #[cfg(feature = "wolverine-interop")]
    pub fn native_interop_fields(&self, body_field: &str) -> Result<NativeFields<'_>, WireError> {
        self.check()
            .map_err(|_| WireError::Invalid("settled Redis receipt"))?;
        NativeFields::new_interop(
            &self.entry.map,
            body_field,
            self.broker.config.envelope.max_bytes,
        )
    }
    /// Appends a Wolverine DLQ copy (`"payload"` + `"wolverine-*"` or binary
    /// `"envelope"`) to a different configured DLQ route alias before settling
    /// this delivery with fenced `XACK`/`XACKDEL`.
    #[cfg(feature = "wolverine-interop")]
    pub async fn dead_letter_wolverine(
        &mut self,
        alias: &str,
        body_field: &str,
        fields: &[(&str, &[u8])],
    ) -> Result<String, Error> {
        self.check()?;
        let target = self
            .broker
            .routes
            .get(alias)
            .ok_or(Error::Invalid("DLQ alias"))?;
        if target == &self.stream {
            return Err(Error::Invalid("DLQ must differ from source"));
        }
        let receipt = self
            .broker
            .send_wolverine_fields(alias, body_field, fields)
            .await?;
        self.complete().await?;
        Ok(receipt.id)
    }
    /// Physical stream identity for caller-owned native/foreign mapper scoping.
    pub fn stream(&self) -> &str {
        &self.stream
    }
    /// Consumer group identity; physical receiver IDs are deliberately not stable IDs.
    pub fn group(&self) -> &str {
        &self.group
    }
    /// Runs a custom raw mapper without surrendering the receipt on failure.
    /// Scope any derived identity by trusted source, stream, group and native entry ID.
    pub fn decode_with<F>(&self, mapper: F) -> Result<Envelope, WireError>
    where
        F: FnOnce(&[u8]) -> Result<Envelope, WireError>,
    {
        let envelope = mapper(self.body()?)?;
        envelope.validate(self.broker.config.envelope)?;
        Ok(envelope)
    }
    /// Applies application-owned mapping for a foreign Redis entry. The mapped
    /// envelope still has to satisfy local bounds. Mapping does not settle receipt.
    pub fn decode_native_with<F>(&self, body_field: &str, mapper: F) -> Result<Envelope, WireError>
    where
        F: FnOnce(NativeFields<'_>) -> Result<Envelope, WireError>,
    {
        let envelope = mapper(self.native_fields(body_field)?)?;
        envelope.validate(self.broker.config.envelope)?;
        Ok(envelope)
    }
    /// Atomically fences ownership and acknowledges after effects/inbox custody committed.
    /// Redis acceptance is not proof that caller-side database custody actually committed.
    pub async fn complete(&mut self) -> Result<(), Error> {
        self.check()?;
        self.settled = true;
        let script = redis::Script::new(SETTLE);
        let result: i64 = self
            .broker
            .script(
                script
                    .key(&self.stream)
                    .arg(&self.group)
                    .arg(&self.entry.id)
                    .arg(&self.consumer)
                    .arg(self.generation)
                    .arg(self.mode()),
            )
            .await?;
        self.permit.take();
        if result != 1 {
            return Err(Error::Lost);
        }
        Ok(())
    }
    /// Confirms the raw DLQ copy before acknowledging, inside one atomic Redis script.
    /// Keys must share a hash slot on Redis Cluster. A failed copy never acknowledges.
    /// Redis 7+ checks settlement permission before copying. Retain mode on older
    /// servers requires a role authorized for both the copy and the ACK.
    pub async fn dead_letter(&mut self, alias: &str, reason: &str) -> Result<String, Error> {
        let script = redis::Script::new(DEAD_LETTER);
        let mut copy = self.prepare_dead_letter(&script, alias, reason)?;
        // Inspect SDK-owned native bytes before `get` makes an owning copy.
        // Keep the conversion and final guard for its other accepted representations.
        if let Some(redis::Value::BulkString(body)) = self.entry.map.get("body")
            && body.len() > self.broker.config.envelope.max_bytes
        {
            return Err(Error::Invalid("DLQ body limit"));
        }
        let body: Vec<u8> = self
            .entry
            .get("body")
            .ok_or(Error::Invalid("missing body"))?;
        if body.len() > self.broker.config.envelope.max_bytes {
            return Err(Error::Invalid("DLQ body limit"));
        }
        copy.arg("body").arg(body);
        self.copy_dead_letter(&copy).await
    }
    /// Dead-letters a bounded foreign entry. The source fields are prefixed with
    /// `original:` so publisher data cannot override the native DLQ diagnostics.
    pub async fn dead_letter_native(
        &mut self,
        alias: &str,
        reason: &str,
        body_field: &str,
    ) -> Result<String, Error> {
        let script = redis::Script::new(DEAD_LETTER);
        let mut copy = self.prepare_dead_letter(&script, alias, reason)?;
        let fields = self
            .native_fields(body_field)
            .map_err(|_| Error::Invalid("DLQ native fields"))?;
        for (key, value) in fields.iter() {
            copy.arg(format!("original:{key}")).arg(value);
        }
        self.copy_dead_letter(&copy).await
    }
    fn prepare_dead_letter<'a>(
        &self,
        script: &'a redis::Script,
        alias: &str,
        reason: &str,
    ) -> Result<redis::ScriptInvocation<'a>, Error> {
        self.check()?;
        let target = self
            .broker
            .routes
            .get(alias)
            .ok_or(Error::Invalid("DLQ alias"))?;
        if target == &self.stream {
            return Err(Error::Invalid("DLQ must differ from source"));
        }
        crate::config::name(reason)?;
        let mut copy = script.prepare_invoke();
        copy.key(&self.stream)
            .key(target)
            .arg(&self.group)
            .arg(&self.entry.id)
            .arg(&self.consumer)
            .arg(self.generation)
            .arg(self.mode())
            .arg(reason);
        Ok(copy)
    }
    async fn copy_dead_letter(
        &mut self,
        copy: &redis::ScriptInvocation<'_>,
    ) -> Result<String, Error> {
        self.settled = true;
        let result: Option<String> = self.broker.script(copy).await?;
        self.permit.take();
        result.ok_or(Error::Lost)
    }
    /// Leaves the entry pending for idle reclamation without acknowledging or republishing.
    pub fn retry(mut self) {
        self.permit.take();
    }
    fn check(&self) -> Result<(), Error> {
        if self.settled {
            Err(Error::Lost)
        } else {
            Ok(())
        }
    }
    fn mode(&self) -> &'static str {
        match self.broker.config.acknowledgement {
            AckMode::Retain => "retain",
            AckMode::DeleteWhenAcknowledged => "delete",
        }
    }
}
