//! Endpoint-local Wolverine V6.62.0 `(contract, version) <-> message-type`
//! alias registry and dispatch-preserving endpoint binding.
//!
//! Unknown wire `message-type` values are never guessed, reflected, or
//! activated into runtime types. Endpoints using `Newtonsoft.Json` reference
//! graphs must opt in explicitly via [`WolverineJsonProfile::NewtonsoftGraph`],
//! avoiding `application/json` MIME-only ambiguity with `System.Text.Json`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use raddle::SubscriptionName;
use raddle::grouping::{Dispatch, GroupId};
use raddle::wire::{Envelope, EnvelopeMetadata, WireMessage};
use uuid::Uuid;

use crate::EndpointCodecs;

use super::binary::{
    self, FAILURE_ACKNOWLEDGEMENT_TYPE, PING_MESSAGE_TYPE, WOLVERINE_INTRINSIC_MEDIA,
};
use super::codecs::{NewtonsoftGraphPolicy, normalize_newtonsoft_graph_to_json};
use super::metadata::WolverineMetadata;
use super::uri::{ReplyUriAllowlist, WolverineEndpointUri};
use super::{
    WolverineControlKind, WolverineDecoded, WolverineEnvelope, WolverineError, WolverineLimits,
};

const MQTT_INTRINSIC_MEDIA: &str = "binary/intrinsic";

/// Formats a Wolverine `[MessageIdentity("alias", Version = n)]` wire name
/// matching `WolverineMessageNaming.cs`: `"{alias}.V{version}"` when
/// `wolverine_version > 0`, or bare `alias` when `wolverine_version == 0`.
pub fn format_message_identity(
    alias_base: &str,
    wolverine_version: u32,
) -> Result<String, WolverineError> {
    if alias_base.is_empty()
        || alias_base.len() > 256
        || alias_base.chars().any(char::is_control)
        || alias_base.trim() != alias_base
    {
        return Err(WolverineError::Configuration);
    }
    if wolverine_version == 0 {
        Ok(alias_base.to_owned())
    } else {
        Ok(format!("{alias_base}.V{wolverine_version}"))
    }
}

/// Validated native Raddle contract and positive schema version pair.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct ContractKey {
    /// Canonical lowercase contract name (`raddle::SubscriptionName`).
    pub contract: SubscriptionName,
    /// Positive canonical schema version (`>= 1`).
    pub version: u32,
}

impl ContractKey {
    /// Builds a contract key, refusing zero versions.
    pub fn new(contract: SubscriptionName, version: u32) -> Result<Self, WolverineError> {
        if version == 0 {
            return Err(WolverineError::Configuration);
        }
        Ok(Self { contract, version })
    }

    /// Builds a validated contract key for a [`WireMessage`] type.
    pub fn for_message<M: WireMessage>() -> Result<Self, WolverineError> {
        let contract =
            SubscriptionName::try_new(M::NAME).map_err(|_| WolverineError::Configuration)?;
        Self::new(contract, M::VERSION)
    }
}

/// Explicit bidirectional mapping between native Raddle `(contract, version)`
/// pairs and Wolverine `message-type` wire strings.
#[derive(Clone, Debug, Default)]
pub struct WolverineAliasRegistry {
    by_wire: BTreeMap<String, ContractKey>,
    by_contract: BTreeMap<ContractKey, String>,
    default_receive_contract: Option<ContractKey>,
}

impl WolverineAliasRegistry {
    /// Registers a `[MessageIdentity("alias_base", Version = wolverine_version)]`
    /// mapping (`"{alias_base}.V{n}"` for `n > 0`, bare `alias_base` for `0`).
    pub fn register_identity<M: WireMessage>(
        &mut self,
        alias_base: &str,
        wolverine_version: u32,
    ) -> Result<(), WolverineError> {
        let wire_name = format_message_identity(alias_base, wolverine_version)?;
        self.register_exact::<M>(&wire_name)
    }

    /// Registers one exact bidirectional wire `message-type` string for `M`.
    /// Duplicate wire aliases, duplicate native contract keys, and reserved
    /// control names are rejected.
    pub fn register_exact<M: WireMessage>(
        &mut self,
        wolverine_message_type: &str,
    ) -> Result<(), WolverineError> {
        validate_wire_type_name(wolverine_message_type)?;
        let key = ContractKey::for_message::<M>()?;
        if self.by_wire.contains_key(wolverine_message_type) || self.by_contract.contains_key(&key)
        {
            return Err(WolverineError::Configuration);
        }
        self.by_wire
            .insert(wolverine_message_type.to_owned(), key.clone());
        self.by_contract
            .insert(key, wolverine_message_type.to_owned());
        Ok(())
    }

    /// Opts a single-contract endpoint (such as `RawJsonSqsEnvelopeMapper` or
    /// Kafka `JsonOnlyMapper`) into resolving absent `message-type` headers to `M`.
    pub fn with_default_receive<M: WireMessage>(mut self) -> Result<Self, WolverineError> {
        let key = ContractKey::for_message::<M>()?;
        self.default_receive_contract = Some(key);
        Ok(self)
    }

    /// Resolves an incoming wire `message-type` header to a registered native
    /// contract key. Absent `message-type` succeeds only when
    /// [`Self::with_default_receive`] was configured.
    pub fn resolve_incoming(
        &self,
        message_type: Option<&str>,
    ) -> Result<&ContractKey, WolverineError> {
        match message_type.filter(|s| !s.is_empty()) {
            Some(wire_type) => self
                .by_wire
                .get(wire_type)
                .ok_or(WolverineError::Unsupported),
            None => self
                .default_receive_contract
                .as_ref()
                .ok_or(WolverineError::Unsupported),
        }
    }

    /// Resolves an outgoing native `(contract, version)` pair to its registered
    /// Wolverine wire `message-type` string.
    pub fn resolve_outgoing(&self, contract: &str, version: u32) -> Result<&str, WolverineError> {
        let name = SubscriptionName::try_new(contract).map_err(|_| WolverineError::Unsupported)?;
        let key = ContractKey::new(name, version).map_err(|_| WolverineError::Unsupported)?;
        self.by_contract
            .get(&key)
            .map(String::as_str)
            .ok_or(WolverineError::Unsupported)
    }
}

/// Explicit per-endpoint JSON dialect selector, resolving `application/json`
/// ambiguity between `System.Text.Json` and `Newtonsoft.Json` reference graphs.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum WolverineJsonProfile {
    /// Standard strict JSON compatible with `System.Text.Json` (default).
    #[default]
    SystemTextJson,
    /// Opt-in bounded `Newtonsoft.Json` `$id`/`$ref`/`$values`/allowlisted `$type`
    /// graph normalization prior to strict JSON decoding (`H2`/`C2`).
    NewtonsoftGraph(NewtonsoftGraphPolicy),
}

/// Shared opt-in endpoint binding combining alias resolution, dispatch-preserving
/// [`EndpointCodecs`], finite [`WolverineLimits`], and a deny-by-default
/// [`ReplyUriAllowlist`].
pub struct WolverineEndpointBinding {
    aliases: Arc<WolverineAliasRegistry>,
    codecs: Arc<EndpointCodecs>,
    limits: WolverineLimits,
    reply_allowlist: Arc<ReplyUriAllowlist>,
    allow_foreign_dispatch: bool,
    project_conversation_to_correlation: bool,
    stock_inline_replies: bool,
    allowlisted_native_headers: BTreeSet<String>,
    json_profile: WolverineJsonProfile,
}

impl WolverineEndpointBinding {
    /// Constructs a new endpoint binding after validating `limits`.
    pub fn new(
        aliases: Arc<WolverineAliasRegistry>,
        codecs: Arc<EndpointCodecs>,
        limits: WolverineLimits,
        reply_allowlist: Arc<ReplyUriAllowlist>,
    ) -> Result<Self, WolverineError> {
        limits.validate()?;
        Ok(Self {
            aliases,
            codecs,
            limits,
            reply_allowlist,
            allow_foreign_dispatch: true,
            project_conversation_to_correlation: false,
            stock_inline_replies: false,
            allowlisted_native_headers: BTreeSet::new(),
            json_profile: WolverineJsonProfile::SystemTextJson,
        })
    }

    /// Controls whether `group-id` and `partition-key` are projected to/from
    /// `raddle::grouping::Dispatch` (default `true`).
    pub fn with_foreign_dispatch(mut self, allow: bool) -> Self {
        self.allow_foreign_dispatch = allow;
        self
    }

    /// Opts into populating `Envelope.correlation_id` from
    /// `WolverineMetadata.conversation_id` on incoming messages (default `false`,
    /// keeping free-form `correlation_id` and UUID `conversation_id` distinct in
    /// the metadata sidecar).
    pub fn with_conversation_as_correlation(mut self, enable: bool) -> Self {
        self.project_conversation_to_correlation = enable;
        self
    }

    /// Selects Wolverine 6.62 `CreateForResponse` metadata for successful typed
    /// binary HTTP Invoke and gRPC Call replies on this endpoint only.
    /// Acknowledgements, failures and structured CloudEvents keep their own shapes.
    #[must_use]
    pub fn with_stock_inline_replies(mut self) -> Self {
        self.stock_inline_replies = true;
        self
    }

    /// Explicitly allowlists one safe lowercase header key (`[a-z0-9-]{1,64}`)
    /// to copy between `WolverineMetadata.foreign_headers` and `Envelope.headers`.
    pub fn with_allowlisted_native_header(mut self, key: &str) -> Result<Self, WolverineError> {
        if !WolverineMetadata::is_valid_native_header(key, "") {
            return Err(WolverineError::Configuration);
        }
        self.allowlisted_native_headers.insert(key.to_owned());
        Ok(self)
    }

    /// Selects the explicit JSON dialect profile for `application/json` bodies.
    pub fn with_json_profile(
        mut self,
        profile: WolverineJsonProfile,
    ) -> Result<Self, WolverineError> {
        if let WolverineJsonProfile::NewtonsoftGraph(ref policy) = profile {
            policy.validate()?;
        }
        self.json_profile = profile;
        Ok(self)
    }

    /// Borrows the alias registry.
    pub fn aliases(&self) -> &WolverineAliasRegistry {
        &self.aliases
    }

    /// Borrows the underlying endpoint body codecs.
    pub fn codecs(&self) -> &EndpointCodecs {
        &self.codecs
    }

    /// Returns the active Wolverine wire limits.
    pub fn limits(&self) -> WolverineLimits {
        self.limits
    }

    /// Borrows the deny-by-default reply-URI allowlist.
    pub fn reply_allowlist(&self) -> &ReplyUriAllowlist {
        &self.reply_allowlist
    }

    /// Validates an incoming `reply-uri` string against this binding's
    /// deny-by-default [`ReplyUriAllowlist`].
    pub fn validate_reply_uri(&self, raw: &str) -> Result<WolverineEndpointUri, WolverineError> {
        self.reply_allowlist.validate_str(raw)
    }

    /// Encodes a validated canonical envelope into `(wolverine_message_type,
    /// content_type, body)` without relaxing native `EndpointCodecs` behavior.
    pub fn encode_wire_parts(
        &self,
        envelope: &Envelope,
        meta: &WolverineMetadata,
        media_override: Option<&str>,
    ) -> Result<(String, String, Vec<u8>), WolverineError> {
        envelope
            .require_plaintext()
            .map_err(|_| WolverineError::UnsupportedProtection)?;
        if let Some(reply_uri) = meta.reply_uri.as_deref()
            && (reply_uri.len() > self.limits.max_uri_bytes
                || reply_uri.bytes().any(|b| b <= 0x20 || b == 0x7F))
        {
            return Err(WolverineError::Malformed);
        }
        let wire_type = self
            .aliases
            .resolve_outgoing(envelope.contract(), envelope.version())?;
        let raw_media = media_override
            .or(meta.content_type.as_deref())
            .unwrap_or_else(|| self.codecs.default_media());
        let media = normalize_media_type(raw_media)?;
        let body = if self.allow_foreign_dispatch {
            self.codecs.encode_body_with_dispatch(envelope, &media)?
        } else {
            self.codecs.encode_body(envelope, &media)?
        };
        Ok((wire_type.to_owned(), media, body))
    }

    /// Encodes a canonical envelope and metadata sidecar directly into one
    /// Wolverine binary `EnvelopeSerializer` single frame.
    pub fn encode_binary_single(
        &self,
        envelope: &Envelope,
        meta: &WolverineMetadata,
        media_override: Option<&str>,
    ) -> Result<Vec<u8>, WolverineError> {
        let (wire_type, media, body) = self.encode_wire_parts(envelope, meta, media_override)?;
        let mut out_meta = meta.clone();
        out_meta.id = Some(envelope.id());
        out_meta.sent_at = Some(envelope.created_at());
        out_meta.message_type = Some(wire_type);
        out_meta.content_type = Some(media);
        if self.allow_foreign_dispatch
            && let Some(dispatch) = envelope.dispatch()
        {
            if let Some(group) = dispatch.group() {
                out_meta.group_id = Some(group.as_str().to_owned());
            }
            if let Some(partition_key) = dispatch.partition_key() {
                out_meta.partition_key = Some(partition_key.to_owned());
            }
        }
        for (key, value) in envelope.headers() {
            if self.allowlisted_native_headers.contains(key) {
                out_meta
                    .foreign_headers
                    .entry(key.clone())
                    .or_insert_with(|| value.clone());
            }
        }
        let raw = out_meta.to_raw_binary_envelope(envelope.created_at(), body)?;
        binary::encode_single(&raw, self.limits.binary)
    }

    /// Encodes a successful typed inline reply after the transport has authorized
    /// `request` against `tenant`. Pass the original binary request headers: the
    /// normalized metadata alone cannot distinguish absent and empty accept lists.
    pub fn encode_inline_reply(
        &self,
        request: &WolverineMetadata,
        request_headers: &[(String, String)],
        tenant: &str,
        envelope: &Envelope,
        media_override: Option<&str>,
    ) -> Result<Vec<u8>, WolverineError> {
        let request_id = request.id.ok_or(WolverineError::Malformed)?;
        if !self.stock_inline_replies {
            let reply = WolverineMetadata::for_response(
                request,
                request_id,
                envelope.id(),
                envelope.created_at(),
            );
            return self.encode_binary_single(envelope, &reply, media_override);
        }

        let (alias, media, body) =
            self.encode_wire_parts(envelope, &WolverineMetadata::default(), media_override)?;
        let mut destination = None;
        // Envelope defaults to JSON. Only a matching requested reply inherits
        // the caller's accepted types; these do not select the body serializer.
        let mut accepted = "application/json";
        if request.reply_requested.as_deref() == Some(alias.as_str()) {
            if let Some(uri) = request.reply_uri.as_deref() {
                self.validate_reply_uri(uri)?;
                destination = Some(uri.to_owned());
            }
            if let Some((_, value)) = request_headers
                .iter()
                .rev()
                .find(|(key, _)| key == "accepted-content-types")
            {
                accepted = value;
            }
        }
        // CreateForResponse's child in EnvelopeSerializer order. Unlike the
        // ordinary metadata writer, stock preserves a present empty accept value
        // (Split(',') yields one element) and doesn't mark inline replies IsResponse.
        let headers = [
            ("message-type", Some(alias)),
            ("content-type", Some(media)),
            ("correlation-id", request.correlation_id.clone()),
            ("conversation-id", Some(request_id.to_string())),
            ("destination", destination),
            ("saga-id", request.saga_id.clone()),
            (
                "tenant-id",
                (request.tenant_id.as_deref() == Some(tenant)).then(|| tenant.to_owned()),
            ),
            ("accepted-content-types", Some(accepted.to_owned())),
            ("id", Some(envelope.id().to_string())),
        ]
        .into_iter()
        .filter_map(|(key, value)| value.map(|v| (key.to_owned(), v)))
        .collect();
        let raw = binary::RawBinaryEnvelope {
            sent_at: envelope.created_at(),
            headers,
            body,
        };
        binary::encode_single(&raw, self.limits.binary)
    }

    /// Decodes wire metadata and payload bytes into a [`WolverineDecoded`]
    /// disposition.
    ///
    /// Recognizes connectivity pings, MQTT 0-byte `binary/intrinsic` clears,
    /// `FailureAcknowledgement`, and empty-body response acknowledgements
    /// before invoking [`EndpointCodecs`], preserving `binary/protobuf`'s strict
    /// refusal of zero-byte normal payloads.
    pub fn decode_wire_parts(
        &self,
        mut meta: WolverineMetadata,
        content_type: Option<&str>,
        body: &[u8],
        fallback_identity: Option<Uuid>,
        fallback_sent_at: Option<DateTime<Utc>>,
    ) -> Result<WolverineDecoded, WolverineError> {
        let effective_media = content_type.or(meta.content_type.as_deref());

        // Control signals and intrinsic frames bypass typed body codecs.
        if meta
            .message_type
            .as_deref()
            .is_some_and(|t| t == PING_MESSAGE_TYPE || t == "ping")
        {
            return Ok(WolverineDecoded::Control {
                kind: WolverineControlKind::Ping,
                metadata: meta,
            });
        }
        if effective_media.is_some_and(|m| m.eq_ignore_ascii_case(MQTT_INTRINSIC_MEDIA))
            && body.is_empty()
        {
            return Ok(WolverineDecoded::Control {
                kind: WolverineControlKind::MqttIntrinsicClear,
                metadata: meta,
            });
        }
        if meta.message_type.as_deref() == Some(FAILURE_ACKNOWLEDGEMENT_TYPE) {
            if let Some(media) = effective_media
                && !normalize_media_type(media)
                    .is_ok_and(|normalized| normalized == WOLVERINE_INTRINSIC_MEDIA)
            {
                return Err(WolverineError::Unsupported);
            }
            let ack = binary::decode_failure_ack(body, self.limits.max_failure_ack_bytes)?;
            return Ok(WolverineDecoded::FailureAck {
                metadata: meta,
                ack,
            });
        }
        if meta.is_response && body.is_empty() {
            return Ok(WolverineDecoded::EmptyAck(meta));
        }

        let contract_key = self
            .aliases
            .resolve_incoming(meta.message_type.as_deref())?;
        let raw_media = effective_media.unwrap_or_else(|| self.codecs.default_media());
        let media = normalize_media_type(raw_media)?;

        let id = meta
            .id
            .or(fallback_identity)
            .ok_or(WolverineError::Malformed)?;
        if id.is_nil() {
            return Err(WolverineError::Malformed);
        }
        let created_at = meta
            .sent_at
            .or(fallback_sent_at)
            .ok_or(WolverineError::Malformed)?;

        let max_native_headers = self.codecs.limits().canonical.max_headers;
        let mut native_headers = BTreeMap::new();
        for (key, value) in &meta.foreign_headers {
            if self.allowlisted_native_headers.contains(key)
                && WolverineMetadata::is_valid_native_header(key, value)
                && native_headers.len() < max_native_headers
            {
                native_headers.insert(key.clone(), value.clone());
            }
        }

        let native_metadata = EnvelopeMetadata {
            id,
            contract: contract_key.contract.as_str().to_owned(),
            version: contract_key.version,
            created_at,
            correlation_id: if self.project_conversation_to_correlation {
                meta.conversation_id.filter(|u| !u.is_nil())
            } else {
                None
            },
            causation_id: None,
            headers: native_headers,
        };

        let dispatch = if self.allow_foreign_dispatch
            && (meta.group_id.is_some() || meta.partition_key.is_some())
        {
            Some(Dispatch::resolved(
                meta.group_id.clone().map(GroupId::new),
                meta.partition_key.clone(),
            ))
        } else {
            None
        };

        let envelope = if media == "application/json"
            && let WolverineJsonProfile::NewtonsoftGraph(policy) = &self.json_profile
        {
            let normalized =
                normalize_newtonsoft_graph_to_json(body, policy, self.codecs.limits())?;
            self.codecs
                .decode_body_with_dispatch(native_metadata, dispatch, &media, &normalized)?
        } else {
            self.codecs
                .decode_body_with_dispatch(native_metadata, dispatch, &media, body)?
        };

        meta.id = Some(id);
        meta.sent_at = Some(created_at);
        meta.content_type = Some(media);
        Ok(WolverineDecoded::Message(WolverineEnvelope {
            envelope,
            metadata: meta,
        }))
    }

    /// Decodes one Wolverine binary `EnvelopeSerializer` single frame into a
    /// [`WolverineDecoded`] disposition.
    pub fn decode_binary_single(&self, bytes: &[u8]) -> Result<WolverineDecoded, WolverineError> {
        let raw = binary::decode_single(bytes, self.limits.binary)?;
        let meta = WolverineMetadata::from_binary_envelope(&raw, self.limits)?;
        self.decode_wire_parts(meta, None, &raw.body, None, Some(raw.sent_at))
    }

    /// Decodes a Wolverine binary `EnvelopeSerializer` batch frame into one
    /// [`WolverineDecoded`] disposition per member envelope.
    pub fn decode_binary_batch(
        &self,
        bytes: &[u8],
    ) -> Result<Vec<WolverineDecoded>, WolverineError> {
        let raws = binary::decode_batch(bytes, self.limits.binary)?;
        let mut decoded = Vec::with_capacity(raws.len());
        for raw in raws {
            let meta = WolverineMetadata::from_binary_envelope(&raw, self.limits)?;
            decoded.push(self.decode_wire_parts(meta, None, &raw.body, None, Some(raw.sent_at))?);
        }
        Ok(decoded)
    }

    /// Wraps a Kafka null-payload tombstone record as a non-application control
    /// disposition without invoking typed body codecs.
    pub fn decode_kafka_tombstone(&self, meta: WolverineMetadata) -> WolverineDecoded {
        WolverineDecoded::Control {
            kind: WolverineControlKind::KafkaTombstone,
            metadata: meta,
        }
    }
}

pub(crate) fn normalize_media_type(raw: &str) -> Result<String, WolverineError> {
    let base = raw.split_once(';').map_or(raw, |(head, _)| head).trim();
    if base.is_empty() || base.len() > 128 {
        return Err(WolverineError::Malformed);
    }
    Ok(base.to_ascii_lowercase())
}

fn validate_wire_type_name(name: &str) -> Result<(), WolverineError> {
    if name.is_empty()
        || name.len() > 512
        || name.chars().any(char::is_control)
        || name.trim() != name
        || name == FAILURE_ACKNOWLEDGEMENT_TYPE
        || name == PING_MESSAGE_TYPE
        || name == "ping"
    {
        return Err(WolverineError::Configuration);
    }
    Ok(())
}
