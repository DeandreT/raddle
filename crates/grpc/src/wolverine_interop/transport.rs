//! Opt-in `G1` (`wolverine_grpc.WolverineTransport`) server facade and inverse Tonic client.
//!
//! Exposes `/wolverine_grpc.WolverineTransport/{Send,SendBatch,Ping,Call}` over HTTP/2 using
//! Wolverine's bounded binary envelope framing without altering native `raddle.v1.Dispatch` or
//! `raddle.peer.v1.Peer`.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use futures_util::future::BoxFuture;
use raddle::wire::Envelope;
use raddle_serialization::wolverine::binary::{
    self, FAILURE_ACKNOWLEDGEMENT_TYPE, FailureAcknowledgement, WOLVERINE_INTRINSIC_MEDIA,
};
use raddle_serialization::wolverine::{
    WolverineDecoded, WolverineEndpointBinding, WolverineEnvelope, WolverineMetadata,
};
use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::transport::{Channel, Endpoint};
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::MAX_MESSAGE_BYTES;

use super::contracts::{
    FAILURE_ERROR_TOKEN, GRPC_TENANT_METADATA_KEY, MemoryPackNameMessage, MemoryPackNameReply,
    MessagePackIndexedName, MessagePackIndexedReply, MessagePackMappedName, MessagePackMappedReply,
    MessagePackRecordName, MessagePackRecordReply, NewtonsoftReadingGraph,
    NewtonsoftReadingReceipt, PutReading, PutReadingAckOnly, PutReadingFail, ReadingReceipt,
    ReadingV0Control, TestProtobufMessage, TestProtobufReply,
};
use super::protocol::wolverine_grpc::wolverine_transport_client::WolverineTransportClient;
use super::protocol::wolverine_grpc::wolverine_transport_server::{
    WolverineTransport, WolverineTransportServer,
};
use super::protocol::wolverine_grpc::{Ack, PingRequest, WolverineMessage, WolverineMessageBatch};
use super::{GrpcBarrier, GrpcEffectRecord, GrpcInteropError, GrpcWitnessLedger};

/// Handler result for one `WolverineTransport.Call` invocation (`G1`).
#[derive(Clone, Debug)]
pub enum GrpcCallOutcome {
    /// Non-empty typed response envelope (transport OK).
    Reply {
        /// Validated canonical response envelope.
        envelope: Envelope,
        /// Optional explicit body media override (e.g., `"binary/protobuf"`).
        content_type: Option<String>,
    },
    /// Ack-style minimal empty-body response envelope (`is_response = true`, `conversation_id`).
    EmptyAck,
    /// Controlled handler failure emitted in-band as `FailureAcknowledgement` (transport OK).
    Failure {
        /// Stable fixture error token carried in `FailureAcknowledgement.message`.
        message: String,
    },
}

/// Application handler seam backing [`WolverineTransportFacade`].
pub trait WolverineGrpcHandler: Send + Sync + 'static {
    /// Handles one-way `Send` or `SendBatch` deliveries under bound `tenant`.
    fn admit_one_way<'a>(
        &'a self,
        envelopes: Vec<WolverineEnvelope>,
        tenant: &'a str,
    ) -> BoxFuture<'a, Result<(), Status>>;

    /// Handles inline unary `Call` request/reply under bound `tenant`.
    fn handle_call<'a>(
        &'a self,
        request: WolverineEnvelope,
        tenant: &'a str,
    ) -> BoxFuture<'a, GrpcCallOutcome>;
}

/// Default G1/C1–C5 handler wired to [`GrpcWitnessLedger`] and [`GrpcBarrier`].
#[derive(Clone)]
pub struct DefaultGrpcInteropHandler {
    ledger: GrpcWitnessLedger,
    barrier: GrpcBarrier,
    profile: String,
}

impl DefaultGrpcInteropHandler {
    /// Creates a handler recording effects under `profile`.
    #[must_use]
    pub fn new(
        ledger: GrpcWitnessLedger,
        barrier: GrpcBarrier,
        profile: impl Into<String>,
    ) -> Self {
        Self {
            ledger,
            barrier,
            profile: profile.into(),
        }
    }

    fn record(
        &self,
        tenant: &str,
        req: &WolverineEnvelope,
        profile_override: Option<&str>,
        sensor: String,
        sequence: u32,
        note: Option<String>,
    ) {
        self.ledger.try_record(GrpcEffectRecord {
            profile: profile_override.unwrap_or(&self.profile).to_owned(),
            tenant: tenant.to_owned(),
            request_id: req.envelope.id().to_string(),
            message_type: req
                .metadata
                .message_type
                .clone()
                .unwrap_or_else(|| req.envelope.contract().to_owned()),
            sensor,
            sequence,
            note,
            correlation_id: req.metadata.correlation_id.clone(),
            recorded_at: Utc::now(),
        });
    }
}

impl WolverineGrpcHandler for DefaultGrpcInteropHandler {
    fn admit_one_way<'a>(
        &'a self,
        envelopes: Vec<WolverineEnvelope>,
        tenant: &'a str,
    ) -> BoxFuture<'a, Result<(), Status>> {
        Box::pin(async move {
            for item in envelopes {
                let (sensor, sequence, note) = extract_summary(&item.envelope);
                self.record(tenant, &item, None, sensor, sequence, note);
            }
            Ok(())
        })
    }

    fn handle_call<'a>(
        &'a self,
        request: WolverineEnvelope,
        tenant: &'a str,
    ) -> BoxFuture<'a, GrpcCallOutcome> {
        Box::pin(async move {
            let now = Utc::now();
            match request.envelope.contract() {
                "interop.put-reading" => {
                    let Ok(msg) = request.envelope.decode::<PutReading>() else {
                        return GrpcCallOutcome::Failure {
                            message: "MALFORMED_PUT_READING".to_owned(),
                        };
                    };
                    self.barrier.wait_if_armed(&msg.sensor).await;
                    self.record(
                        tenant,
                        &request,
                        None,
                        msg.sensor.clone(),
                        msg.sequence,
                        msg.note.clone(),
                    );
                    let receipt = ReadingReceipt {
                        sensor: msg.sensor,
                        sequence: msg.sequence,
                        accepted: true,
                    };
                    reply_outcome(&receipt, now, Some("application/json"))
                }
                "interop.put-reading-ack" => {
                    let Ok(msg) = request.envelope.decode::<PutReadingAckOnly>() else {
                        return GrpcCallOutcome::Failure {
                            message: "MALFORMED_PUT_READING_ACK".to_owned(),
                        };
                    };
                    self.barrier.wait_if_armed(&msg.sensor).await;
                    self.record(tenant, &request, None, msg.sensor, msg.sequence, msg.note);
                    GrpcCallOutcome::EmptyAck
                }
                "interop.put-reading-fail" => {
                    let token = request
                        .envelope
                        .decode::<PutReadingFail>()
                        .ok()
                        .map(|m| m.token)
                        .filter(|t| !t.trim().is_empty())
                        .unwrap_or_else(|| FAILURE_ERROR_TOKEN.to_owned());
                    GrpcCallOutcome::Failure { message: token }
                }
                "interop.reading-v0" => {
                    let Ok(msg) = request.envelope.decode::<ReadingV0Control>() else {
                        return GrpcCallOutcome::Failure {
                            message: "MALFORMED_READING_V0".to_owned(),
                        };
                    };
                    self.record(
                        tenant,
                        &request,
                        None,
                        msg.sensor.clone(),
                        msg.sequence,
                        None,
                    );
                    let receipt = ReadingReceipt {
                        sensor: msg.sensor,
                        sequence: msg.sequence,
                        accepted: true,
                    };
                    reply_outcome(&receipt, now, Some("application/json"))
                }
                "interop.newtonsoft-reading" => {
                    let Ok(graph) = request.envelope.decode::<NewtonsoftReadingGraph>() else {
                        return GrpcCallOutcome::Failure {
                            message: "MALFORMED_NEWTONSOFT_GRAPH".to_owned(),
                        };
                    };
                    self.record(
                        tenant,
                        &request,
                        Some("c2"),
                        graph.sensor.clone(),
                        graph.sequence,
                        Some(graph.primary.text.clone()),
                    );
                    let receipt = NewtonsoftReadingReceipt::from_validated_graph(&graph);
                    reply_outcome(&receipt, now, Some("application/json"))
                }
                "interop.msgpack-indexed" => {
                    let Ok(msg) = request.envelope.decode::<MessagePackIndexedName>() else {
                        return GrpcCallOutcome::Failure {
                            message: "MALFORMED_MSGPACK_INDEXED".to_owned(),
                        };
                    };
                    self.record(
                        tenant,
                        &request,
                        Some("c3"),
                        msg.name.clone(),
                        0,
                        Some(msg.name.clone()),
                    );
                    reply_outcome(
                        &MessagePackIndexedReply {
                            name: msg.name,
                            accepted: true,
                        },
                        now,
                        Some("binary/messagepack"),
                    )
                }
                "interop.msgpack-record" => {
                    let Ok(msg) = request.envelope.decode::<MessagePackRecordName>() else {
                        return GrpcCallOutcome::Failure {
                            message: "MALFORMED_MSGPACK_RECORD".to_owned(),
                        };
                    };
                    self.record(
                        tenant,
                        &request,
                        Some("c3"),
                        msg.name.clone(),
                        0,
                        Some(msg.name.clone()),
                    );
                    reply_outcome(
                        &MessagePackRecordReply {
                            name: msg.name,
                            accepted: true,
                        },
                        now,
                        Some("binary/messagepack"),
                    )
                }
                "interop.msgpack-map" => {
                    let Ok(msg) = request.envelope.decode::<MessagePackMappedName>() else {
                        return GrpcCallOutcome::Failure {
                            message: "MALFORMED_MSGPACK_MAP".to_owned(),
                        };
                    };
                    self.record(
                        tenant,
                        &request,
                        Some("c3"),
                        msg.name.clone(),
                        0,
                        Some(msg.name.clone()),
                    );
                    reply_outcome(
                        &MessagePackMappedReply {
                            name: msg.name,
                            accepted: true,
                        },
                        now,
                        Some("binary/messagepack"),
                    )
                }
                "interop.memorypack-name" => {
                    let Ok(msg) = request.envelope.decode::<MemoryPackNameMessage>() else {
                        return GrpcCallOutcome::Failure {
                            message: "MALFORMED_MEMORYPACK".to_owned(),
                        };
                    };
                    let sensor = msg.name.clone().unwrap_or_else(|| "<null>".to_owned());
                    self.record(tenant, &request, Some("c4"), sensor, 0, msg.name.clone());
                    reply_outcome(
                        &MemoryPackNameReply {
                            name: msg.name,
                            accepted: true,
                        },
                        now,
                        Some("binary/memorypack"),
                    )
                }
                "interop.protobuf-name" => {
                    let Ok(msg) = request.envelope.decode::<TestProtobufMessage>() else {
                        return GrpcCallOutcome::Failure {
                            message: "MALFORMED_PROTOBUF".to_owned(),
                        };
                    };
                    self.record(
                        tenant,
                        &request,
                        Some("c5"),
                        msg.name.clone(),
                        0,
                        Some(msg.name.clone()),
                    );
                    reply_outcome(
                        &TestProtobufReply {
                            name: msg.name,
                            accepted: true,
                        },
                        now,
                        Some("binary/protobuf"),
                    )
                }
                _ => GrpcCallOutcome::Failure {
                    message: "UNREGISTERED_HANDLER".to_owned(),
                },
            }
        })
    }
}

/// Opt-in Tonic server facade for `/wolverine_grpc.WolverineTransport/*` (`G1`).
#[derive(Clone)]
pub struct WolverineTransportFacade {
    tenant: String,
    binding: Arc<WolverineEndpointBinding>,
    handler: Arc<dyn WolverineGrpcHandler>,
}

impl WolverineTransportFacade {
    /// Builds a Wolverine gRPC facade bound to authenticated `tenant`, `binding`, and `handler`.
    #[must_use]
    pub fn new(
        tenant: impl Into<String>,
        binding: Arc<WolverineEndpointBinding>,
        handler: Arc<dyn WolverineGrpcHandler>,
    ) -> Self {
        Self {
            tenant: tenant.into(),
            binding,
            handler,
        }
    }

    fn check_header_tenant(&self, metadata: &MetadataMap) -> Result<(), Status> {
        if let Some(raw) = metadata.get(GRPC_TENANT_METADATA_KEY) {
            let value = raw
                .to_str()
                .map_err(|_| Status::permission_denied("invalid tenant metadata"))?;
            if value != self.tenant {
                return Err(Status::permission_denied(
                    "gRPC tenant metadata does not match configured tenant",
                ));
            }
        }
        Ok(())
    }

    fn authorize_envelope_meta(&self, meta: &WolverineMetadata) -> Result<(), Status> {
        if let Some(claimed) = meta.tenant_id.as_deref().filter(|s| !s.trim().is_empty())
            && claimed != self.tenant
        {
            return Err(Status::permission_denied(
                "envelope tenant-id does not match configured tenant",
            ));
        }
        if let Some(reply_uri) = meta.reply_uri.as_deref().filter(|s| !s.is_empty())
            && self.binding.validate_reply_uri(reply_uri).is_err()
        {
            return Err(Status::permission_denied(
                "envelope reply-uri is not in the configured allowlist",
            ));
        }
        Ok(())
    }

    fn encode_in_band_failure(
        &self,
        request_meta: &WolverineMetadata,
        request_id: Uuid,
        message: String,
    ) -> Result<WolverineMessage, Status> {
        let limits = self.binding.limits();
        let ack = FailureAcknowledgement {
            request_id,
            message,
        };
        let body = binary::encode_failure_ack(&ack, limits.max_failure_ack_bytes)
            .map_err(|_| Status::internal("failed to encode FailureAcknowledgement body"))?;
        let now = Utc::now();
        let mut meta =
            WolverineMetadata::for_response(request_meta, request_id, Uuid::new_v4(), now);
        meta.message_type = Some(FAILURE_ACKNOWLEDGEMENT_TYPE.to_owned());
        meta.content_type = Some(WOLVERINE_INTRINSIC_MEDIA.to_owned());
        let raw = meta
            .to_raw_binary_envelope(now, body)
            .map_err(|_| Status::internal("failed to build failure envelope"))?;
        let data = binary::encode_single(&raw, limits.binary)
            .map_err(|_| Status::internal("failed to serialize failure envelope"))?;
        Ok(WolverineMessage { data })
    }

    fn encode_empty_ack(
        &self,
        request_meta: &WolverineMetadata,
        request_id: Uuid,
    ) -> Result<WolverineMessage, Status> {
        let now = Utc::now();
        let meta = WolverineMetadata::for_response(request_meta, request_id, Uuid::new_v4(), now);
        let raw = meta
            .to_raw_binary_envelope(now, Vec::new())
            .map_err(|_| Status::internal("failed to build empty ack envelope"))?;
        let data = binary::encode_single(&raw, self.binding.limits().binary)
            .map_err(|_| Status::internal("failed to serialize empty ack envelope"))?;
        Ok(WolverineMessage { data })
    }
}

/// Wraps [`WolverineTransportFacade`] in a bounded Tonic server matching [`MAX_MESSAGE_BYTES`].
#[must_use]
pub fn wolverine_transport_server(
    facade: WolverineTransportFacade,
) -> WolverineTransportServer<WolverineTransportFacade> {
    WolverineTransportServer::new(facade)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES)
}

#[tonic::async_trait]
impl WolverineTransport for WolverineTransportFacade {
    async fn send(&self, request: Request<WolverineMessage>) -> Result<Response<Ack>, Status> {
        self.check_header_tenant(request.metadata())?;
        let bytes = request.into_inner().data;
        let decoded = self
            .binding
            .decode_binary_single(&bytes)
            .map_err(|_| Status::invalid_argument("malformed or unsupported Wolverine envelope"))?;
        match decoded {
            WolverineDecoded::Message(env) => {
                self.authorize_envelope_meta(&env.metadata)?;
                self.handler.admit_one_way(vec![env], &self.tenant).await?;
                Ok(Response::new(Ack { success: true }))
            }
            WolverineDecoded::Control { .. } => Ok(Response::new(Ack { success: true })),
            _ => Err(Status::invalid_argument(
                "Send does not accept response or failure envelopes",
            )),
        }
    }

    async fn send_batch(
        &self,
        request: Request<WolverineMessageBatch>,
    ) -> Result<Response<Ack>, Status> {
        self.check_header_tenant(request.metadata())?;
        let bytes = request.into_inner().data;
        let decoded_items = self
            .binding
            .decode_binary_batch(&bytes)
            .map_err(|_| Status::invalid_argument("malformed or unsupported Wolverine batch"))?;
        let mut messages = Vec::with_capacity(decoded_items.len());
        for item in decoded_items {
            match item {
                WolverineDecoded::Message(env) => {
                    self.authorize_envelope_meta(&env.metadata)?;
                    messages.push(env);
                }
                WolverineDecoded::Control { .. } => {}
                _ => {
                    return Err(Status::invalid_argument(
                        "SendBatch does not accept response or failure envelopes",
                    ));
                }
            }
        }
        self.handler.admit_one_way(messages, &self.tenant).await?;
        Ok(Response::new(Ack { success: true }))
    }

    async fn ping(&self, _request: Request<PingRequest>) -> Result<Response<Ack>, Status> {
        Ok(Response::new(Ack { success: true }))
    }

    async fn call(
        &self,
        request: Request<WolverineMessage>,
    ) -> Result<Response<WolverineMessage>, Status> {
        self.check_header_tenant(request.metadata())?;
        let bytes = request.into_inner().data;
        let limits = self.binding.limits();

        // Explicit InvalidArgument on malformed/truncated binary outer frame.
        let raw = binary::decode_single(&bytes, limits.binary)
            .map_err(|_| Status::invalid_argument("malformed Wolverine Call binary frame"))?;
        let meta = WolverineMetadata::from_binary_envelope(&raw, limits)
            .map_err(|_| Status::invalid_argument("malformed Wolverine Call metadata"))?;

        self.authorize_envelope_meta(&meta)?;

        // Unregistered requested reply emits an in-band FailureAcknowledgement (transport OK).
        if let Some(reply_alias) = meta.reply_requested.as_deref().filter(|s| !s.is_empty())
            && self
                .binding
                .aliases()
                .resolve_incoming(Some(reply_alias))
                .is_err()
        {
            let req_id = meta.id.filter(|u| !u.is_nil()).ok_or_else(|| {
                Status::invalid_argument("missing request id for unregistered reply-requested")
            })?;
            let failure = self.encode_in_band_failure(
                &meta,
                req_id,
                format!("UNREGISTERED_REPLY_REQUESTED:{reply_alias}"),
            )?;
            return Ok(Response::new(failure));
        }

        let decoded = self
            .binding
            .decode_wire_parts(meta, None, &raw.body, None, Some(raw.sent_at))
            .map_err(|_| Status::invalid_argument("unsupported alias, codec, or body in Call"))?;

        let WolverineDecoded::Message(env) = decoded else {
            return Err(Status::invalid_argument(
                "Call requires a registered application message",
            ));
        };

        let req_id = env.envelope.id();
        let req_meta = env.metadata.clone();
        match self.handler.handle_call(env, &self.tenant).await {
            GrpcCallOutcome::Reply {
                envelope,
                content_type,
            } => {
                let reply_meta = WolverineMetadata::for_response(
                    &req_meta,
                    req_id,
                    envelope.id(),
                    envelope.created_at(),
                );
                let data = self
                    .binding
                    .encode_binary_single(&envelope, &reply_meta, content_type.as_deref())
                    .map_err(|_| Status::internal("failed to encode Call reply envelope"))?;
                Ok(Response::new(WolverineMessage { data }))
            }
            GrpcCallOutcome::EmptyAck => {
                let msg = self.encode_empty_ack(&req_meta, req_id)?;
                Ok(Response::new(msg))
            }
            GrpcCallOutcome::Failure { message } => {
                let msg = self.encode_in_band_failure(&req_meta, req_id, message)?;
                Ok(Response::new(msg))
            }
        }
    }
}

/// Decoded reply returned by [`WolverineGrpcClient::call`].
#[derive(Clone, Debug)]
pub enum WolverineGrpcCallReply {
    /// Non-empty typed response envelope whose `conversation_id` matched the request ID.
    Typed(WolverineEnvelope),
    /// Ack-style minimal empty-body response envelope correlated to the request ID.
    EmptyAck(WolverineMetadata),
    /// In-band `FailureAcknowledgement` (transport OK) correlated on both outer
    /// `conversation_id` and inner `.NET Guid` `request_id`.
    FailureAck {
        /// Response wire metadata.
        metadata: WolverineMetadata,
        /// Verified inner failure acknowledgement.
        ack: FailureAcknowledgement,
    },
}

/// Opt-in `R→W` Tonic client for `/wolverine_grpc.WolverineTransport/*` (`G1`).
#[derive(Clone)]
pub struct WolverineGrpcClient {
    client: WolverineTransportClient<Channel>,
    binding: Arc<WolverineEndpointBinding>,
    tenant: Option<String>,
}

impl WolverineGrpcClient {
    /// Connects over HTTP/2 to `endpoint` (e.g., `"http://127.0.0.1:50051"`).
    pub async fn connect(
        endpoint: &str,
        binding: Arc<WolverineEndpointBinding>,
        tenant: Option<String>,
    ) -> Result<Self, GrpcInteropError> {
        let channel = Endpoint::from_shared(endpoint.to_owned())
            .map_err(|_| GrpcInteropError::Configuration)?
            .timeout(Duration::from_secs(15))
            .connect()
            .await
            .map_err(|_| GrpcInteropError::Transport)?;
        Ok(Self::from_channel(channel, binding, tenant))
    }

    /// Wraps an already-established Tonic [`Channel`].
    #[must_use]
    pub fn from_channel(
        channel: Channel,
        binding: Arc<WolverineEndpointBinding>,
        tenant: Option<String>,
    ) -> Self {
        let client = WolverineTransportClient::new(channel)
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES);
        Self {
            client,
            binding,
            tenant,
        }
    }

    /// Calls `WolverineTransport.Ping` and returns `Ack.success`.
    pub async fn ping(&mut self) -> Result<bool, GrpcInteropError> {
        let resp = self.client.ping(Request::new(PingRequest {})).await?;
        Ok(resp.into_inner().success)
    }

    /// Calls `WolverineTransport.Send` with one binary Wolverine envelope.
    pub async fn send(
        &mut self,
        envelope: &Envelope,
        metadata: &WolverineMetadata,
        media_override: Option<&str>,
    ) -> Result<bool, GrpcInteropError> {
        let data = self
            .binding
            .encode_binary_single(envelope, metadata, media_override)?;
        let req = self.attach_tenant(Request::new(WolverineMessage { data }))?;
        let resp = self.client.send(req).await?;
        Ok(resp.into_inner().success)
    }

    /// Calls `WolverineTransport.SendBatch` with a count-prefixed binary batch.
    pub async fn send_batch(
        &mut self,
        items: &[(&Envelope, &WolverineMetadata)],
        media_override: Option<&str>,
    ) -> Result<bool, GrpcInteropError> {
        let mut raws = Vec::with_capacity(items.len());
        for &(envelope, meta) in items {
            let (wire_type, media, body) =
                self.binding
                    .encode_wire_parts(envelope, meta, media_override)?;
            let mut out_meta = meta.clone();
            out_meta.id = Some(envelope.id());
            out_meta.sent_at = Some(envelope.created_at());
            out_meta.message_type = Some(wire_type);
            out_meta.content_type = Some(media);
            raws.push(out_meta.to_raw_binary_envelope(envelope.created_at(), body)?);
        }
        let data = binary::encode_batch(&raws, self.binding.limits().binary)?;
        let req = self.attach_tenant(Request::new(WolverineMessageBatch { data }))?;
        let resp = self.client.send_batch(req).await?;
        Ok(resp.into_inner().success)
    }

    /// Calls `WolverineTransport.Call` and verifies response correlation before returning.
    pub async fn call(
        &mut self,
        envelope: &Envelope,
        metadata: &WolverineMetadata,
        media_override: Option<&str>,
    ) -> Result<(WolverineGrpcCallReply, Vec<u8>, Vec<u8>), GrpcInteropError> {
        let request_id = envelope.id();
        let req_bytes = self
            .binding
            .encode_binary_single(envelope, metadata, media_override)?;
        let req = self.attach_tenant(Request::new(WolverineMessage {
            data: req_bytes.clone(),
        }))?;
        let resp_bytes = self.client.call(req).await?.into_inner().data;
        let reply = decode_correlated_call_reply(&self.binding, request_id, &resp_bytes)?;
        Ok((reply, req_bytes, resp_bytes))
    }

    /// Sends raw bytes to `WolverineTransport.Call` for negative framing checks (`InvalidArgument`).
    #[allow(clippy::result_large_err)]
    pub async fn call_raw(&mut self, data: Vec<u8>) -> Result<Vec<u8>, Status> {
        let mut req = Request::new(WolverineMessage { data });
        if let Some(ref tenant) = self.tenant
            && let Ok(val) = MetadataValue::try_from(tenant.as_str())
        {
            req.metadata_mut().insert(GRPC_TENANT_METADATA_KEY, val);
        }
        self.client.call(req).await.map(|r| r.into_inner().data)
    }

    fn attach_tenant<T>(&self, mut req: Request<T>) -> Result<Request<T>, GrpcInteropError> {
        if let Some(ref tenant) = self.tenant {
            let val = MetadataValue::try_from(tenant.as_str())
                .map_err(|_| GrpcInteropError::Configuration)?;
            req.metadata_mut().insert(GRPC_TENANT_METADATA_KEY, val);
        }
        Ok(req)
    }
}

/// Validates and decodes one `Call` response payload against the expected `request_id`.
///
/// Matches real Wolverine V6.62.0 `WolverineGrpcTransportService.Call` / `Envelope.CreateForResponse`
/// semantics: inline unary responses carry `conversation_id == Some(request_id)` (and need not set
/// brokered `is-response`), while empty-body ack envelopes (`message_type: None`, `body: []`) and
/// `FailureAcknowledgement` frames are strictly correlated against `request_id`.
pub fn decode_correlated_call_reply(
    binding: &WolverineEndpointBinding,
    request_id: Uuid,
    resp_bytes: &[u8],
) -> Result<WolverineGrpcCallReply, GrpcInteropError> {
    let limits = binding.limits();
    let raw = binary::decode_single(resp_bytes, limits.binary)?;
    let meta = WolverineMetadata::from_binary_envelope(&raw, limits)?;
    if raw.body.is_empty() && meta.message_type.is_none() {
        if meta.conversation_id != Some(request_id) {
            return Err(GrpcInteropError::CorrelationMismatch);
        }
        return Ok(WolverineGrpcCallReply::EmptyAck(meta));
    }
    match binding.decode_wire_parts(meta, None, &raw.body, None, Some(raw.sent_at))? {
        WolverineDecoded::Message(env) => {
            if env.metadata.conversation_id != Some(request_id) {
                return Err(GrpcInteropError::CorrelationMismatch);
            }
            Ok(WolverineGrpcCallReply::Typed(env))
        }
        WolverineDecoded::EmptyAck(reply_meta) => {
            if reply_meta.conversation_id != Some(request_id) {
                return Err(GrpcInteropError::CorrelationMismatch);
            }
            Ok(WolverineGrpcCallReply::EmptyAck(reply_meta))
        }
        WolverineDecoded::FailureAck { metadata, ack } => {
            if ack.request_id != request_id {
                return Err(GrpcInteropError::CorrelationMismatch);
            }
            if let Some(conv) = metadata.conversation_id
                && conv != request_id
            {
                return Err(GrpcInteropError::CorrelationMismatch);
            }
            Ok(WolverineGrpcCallReply::FailureAck { metadata, ack })
        }
        _ => Err(GrpcInteropError::CorrelationMismatch),
    }
}

fn reply_outcome<M: raddle::wire::WireMessage>(
    message: &M,
    now: chrono::DateTime<Utc>,
    content_type: Option<&str>,
) -> GrpcCallOutcome {
    match Envelope::with_identity(Uuid::new_v4(), now, message) {
        Ok(envelope) => GrpcCallOutcome::Reply {
            envelope,
            content_type: content_type.map(str::to_owned),
        },
        Err(_) => GrpcCallOutcome::Failure {
            message: "REPLY_ENVELOPE_FAILED".to_owned(),
        },
    }
}

fn extract_summary(envelope: &Envelope) -> (String, u32, Option<String>) {
    if let Ok(r) = envelope.decode::<PutReading>() {
        return (r.sensor, r.sequence, r.note);
    }
    if let Ok(r) = envelope.decode::<PutReadingAckOnly>() {
        return (r.sensor, r.sequence, r.note);
    }
    if let Ok(r) = envelope.decode::<ReadingV0Control>() {
        return (r.sensor, r.sequence, None);
    }
    (envelope.contract().to_owned(), 0, None)
}
