//! Opt-in `G2` (`examples.v1.Telemetry`) application protobuf interop server and client.
//!
//! Exercises all four gRPC cardinalities (`Lookup`, `Read`, `Upload`, `Exchange`) with exact
//! `x-interop-tenant` authorization (`PermissionDenied`), typed `NotFound` trailers, cancellable
//! mid-stream barrier checks, and unknown-field decoding assertions.

use std::time::Duration;

use chrono::Utc;
use futures_util::stream;
use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::transport::{Channel, Endpoint};
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

use crate::{GrpcStream, MAX_MESSAGE_BYTES};

use super::contracts::{
    GRPC_ERROR_TRAILER_KEY, GRPC_REQUEST_ID_METADATA_KEY, GRPC_TENANT_METADATA_KEY, MISSING_SENSOR,
    SAMPLE_BYTES, SAMPLE_SEQUENCE,
};
use super::protocol::telemetry_v1::telemetry_client::TelemetryClient;
use super::protocol::telemetry_v1::telemetry_server::{Telemetry, TelemetryServer};
use super::protocol::telemetry_v1::{LookupRequest, ReadRequest, Reading, UploadSummary};
use super::{GrpcBarrier, GrpcEffectRecord, GrpcInteropError, GrpcWitnessLedger};

/// Opt-in `examples.v1.Telemetry` service matching `Phase2.HttpGrpcSignalR.Grpc.TelemetryGrpcService`.
#[derive(Clone)]
pub struct TelemetryInteropService {
    tenant: String,
    ledger: GrpcWitnessLedger,
    barrier: GrpcBarrier,
}

impl TelemetryInteropService {
    /// Builds a G2 `Telemetry` service bound to authenticated `tenant`, `ledger`, and `barrier`.
    #[must_use]
    pub fn new(tenant: impl Into<String>, ledger: GrpcWitnessLedger, barrier: GrpcBarrier) -> Self {
        Self {
            tenant: tenant.into(),
            ledger,
            barrier,
        }
    }

    fn enforce_tenant(&self, metadata: &MetadataMap) -> Result<(), Status> {
        let supplied = metadata
            .get(GRPC_TENANT_METADATA_KEY)
            .and_then(|v| v.to_str().ok());
        if supplied != Some(self.tenant.as_str()) {
            return Err(Status::permission_denied(
                "Metadata 'x-interop-tenant' does not match configured tenant.",
            ));
        }
        Ok(())
    }

    fn request_id(metadata: &MetadataMap) -> String {
        metadata
            .get(GRPC_REQUEST_ID_METADATA_KEY)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map_or_else(|| Uuid::new_v4().to_string(), str::to_owned)
    }
}

/// Wraps [`TelemetryInteropService`] in a bounded Tonic server matching [`MAX_MESSAGE_BYTES`].
#[must_use]
pub fn telemetry_interop_server(
    service: TelemetryInteropService,
) -> TelemetryServer<TelemetryInteropService> {
    TelemetryServer::new(service)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES)
}

#[tonic::async_trait]
impl Telemetry for TelemetryInteropService {
    type ReadStream = GrpcStream<Reading>;
    type ExchangeStream = GrpcStream<Reading>;

    async fn lookup(&self, request: Request<LookupRequest>) -> Result<Response<Reading>, Status> {
        self.enforce_tenant(request.metadata())?;
        let req_id = Self::request_id(request.metadata());
        let msg = request.into_inner();
        if msg.sensor == MISSING_SENSOR {
            let mut status = Status::not_found("sensor-not-found");
            status.metadata_mut().insert(
                GRPC_ERROR_TRAILER_KEY,
                MetadataValue::from_static("sensor-not-found"),
            );
            return Err(status);
        }

        self.barrier.wait_if_armed(&msg.sensor).await;

        self.ledger.try_record(GrpcEffectRecord {
            profile: "g2-lookup".to_owned(),
            tenant: self.tenant.clone(),
            request_id: req_id,
            message_type: "examples.v1.Telemetry/Lookup".to_owned(),
            sensor: msg.sensor.clone(),
            sequence: SAMPLE_SEQUENCE,
            note: None,
            correlation_id: None,
            recorded_at: Utc::now(),
        });

        Ok(Response::new(Reading {
            sensor: msg.sensor,
            sequence: SAMPLE_SEQUENCE,
            sample: SAMPLE_BYTES.to_vec(),
        }))
    }

    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<Self::ReadStream>, Status> {
        self.enforce_tenant(request.metadata())?;
        let req_id = Self::request_id(request.metadata());
        let msg = request.into_inner();
        let service = self.clone();
        let sensor = msg.sensor;
        let limit = msg.limit;

        let output = stream::try_unfold(1u32, move |seq| {
            let service = service.clone();
            let sensor = sensor.clone();
            let req_id = req_id.clone();
            async move {
                if seq > limit {
                    return Ok::<Option<(Reading, u32)>, Status>(None);
                }
                if seq == 2 {
                    // Barrier before item 2 lets cancellation tests verify zero 2nd effect.
                    service.barrier.wait_if_armed(&sensor).await;
                }
                service.ledger.try_record(GrpcEffectRecord {
                    profile: "g2-read".to_owned(),
                    tenant: service.tenant.clone(),
                    request_id: format!("{req_id}:{seq}"),
                    message_type: "examples.v1.Telemetry/Read".to_owned(),
                    sensor: sensor.clone(),
                    sequence: seq,
                    note: None,
                    correlation_id: None,
                    recorded_at: Utc::now(),
                });
                Ok(Some((
                    Reading {
                        sensor,
                        sequence: seq,
                        sample: SAMPLE_BYTES.to_vec(),
                    },
                    seq + 1,
                )))
            }
        });
        Ok(Response::new(Box::pin(output)))
    }

    async fn upload(
        &self,
        request: Request<Streaming<Reading>>,
    ) -> Result<Response<UploadSummary>, Status> {
        self.enforce_tenant(request.metadata())?;
        let req_id = Self::request_id(request.metadata());
        let mut inbound = request.into_inner();
        let mut received = 0u64;

        while let Some(reading) = inbound.message().await? {
            received += 1;
            self.ledger.try_record(GrpcEffectRecord {
                profile: "g2-upload".to_owned(),
                tenant: self.tenant.clone(),
                request_id: format!("{req_id}:{received}"),
                message_type: "examples.v1.Telemetry/Upload".to_owned(),
                sensor: reading.sensor,
                sequence: reading.sequence,
                note: None,
                correlation_id: None,
                recorded_at: Utc::now(),
            });
        }

        Ok(Response::new(UploadSummary { received }))
    }

    async fn exchange(
        &self,
        request: Request<Streaming<ReadRequest>>,
    ) -> Result<Response<Self::ExchangeStream>, Status> {
        self.enforce_tenant(request.metadata())?;
        let req_id = Self::request_id(request.metadata());
        let inbound = request.into_inner();
        let service = self.clone();

        let output = stream::try_unfold((inbound, 0u32), move |(mut stream_in, mut idx)| {
            let service = service.clone();
            let req_id = req_id.clone();
            async move {
                let Some(req) = stream_in.message().await? else {
                    return Ok::<Option<(Reading, (Streaming<ReadRequest>, u32))>, Status>(None);
                };
                idx += 1;
                service.barrier.wait_if_armed(&req.sensor).await;
                service.ledger.try_record(GrpcEffectRecord {
                    profile: "g2-exchange".to_owned(),
                    tenant: service.tenant.clone(),
                    request_id: format!("{req_id}:{idx}"),
                    message_type: "examples.v1.Telemetry/Exchange".to_owned(),
                    sensor: req.sensor.clone(),
                    sequence: req.limit,
                    note: None,
                    correlation_id: None,
                    recorded_at: Utc::now(),
                });
                let reading = Reading {
                    sensor: req.sensor,
                    sequence: req.limit,
                    sample: SAMPLE_BYTES.to_vec(),
                };
                Ok(Some((reading, (stream_in, idx))))
            }
        });
        Ok(Response::new(Box::pin(output)))
    }
}

/// Opt-in `R→W` Tonic client for `examples.v1.Telemetry` (`G2`).
#[derive(Clone)]
pub struct TelemetryInteropClient {
    client: TelemetryClient<Channel>,
    tenant: String,
}

impl TelemetryInteropClient {
    /// Connects over HTTP/2 to `endpoint` with authenticated `tenant`.
    pub async fn connect(
        endpoint: &str,
        tenant: impl Into<String>,
    ) -> Result<Self, GrpcInteropError> {
        let channel = Endpoint::from_shared(endpoint.to_owned())
            .map_err(|_| GrpcInteropError::Configuration)?
            .timeout(Duration::from_secs(15))
            .connect()
            .await
            .map_err(|_| GrpcInteropError::Transport)?;
        Ok(Self::from_channel(channel, tenant))
    }

    /// Wraps an already-established Tonic [`Channel`].
    #[must_use]
    pub fn from_channel(channel: Channel, tenant: impl Into<String>) -> Self {
        let client = TelemetryClient::new(channel)
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES);
        Self {
            client,
            tenant: tenant.into(),
        }
    }

    /// Unary `Lookup`.
    #[allow(clippy::result_large_err)]
    pub async fn lookup(
        &mut self,
        sensor: impl Into<String>,
        request_id: &str,
    ) -> Result<Reading, Status> {
        let req = self.request_with_headers(
            LookupRequest {
                sensor: sensor.into(),
            },
            &self.tenant,
            request_id,
        )?;
        Ok(self.client.lookup(req).await?.into_inner())
    }

    /// Unary `Lookup` with an explicit override tenant (for `PermissionDenied` negative checks).
    #[allow(clippy::result_large_err)]
    pub async fn lookup_as_tenant(
        &mut self,
        sensor: impl Into<String>,
        tenant: &str,
        request_id: &str,
    ) -> Result<Reading, Status> {
        let req = self.request_with_headers(
            LookupRequest {
                sensor: sensor.into(),
            },
            tenant,
            request_id,
        )?;
        Ok(self.client.lookup(req).await?.into_inner())
    }

    /// Server-streaming `Read`, returning the open stream so callers can cancel mid-stream.
    #[allow(clippy::result_large_err)]
    pub async fn read_stream(
        &mut self,
        sensor: impl Into<String>,
        limit: u32,
        request_id: &str,
    ) -> Result<Streaming<Reading>, Status> {
        let req = self.request_with_headers(
            ReadRequest {
                sensor: sensor.into(),
                limit,
            },
            &self.tenant,
            request_id,
        )?;
        Ok(self.client.read(req).await?.into_inner())
    }

    /// Client-streaming `Upload`, half-closing after sending `readings`.
    #[allow(clippy::result_large_err)]
    pub async fn upload(
        &mut self,
        readings: Vec<Reading>,
        request_id: &str,
    ) -> Result<UploadSummary, Status> {
        let req = self.request_with_headers(stream::iter(readings), &self.tenant, request_id)?;
        Ok(self.client.upload(req).await?.into_inner())
    }

    /// Bidirectional `Exchange`, returning interleaved replies in request order.
    #[allow(clippy::result_large_err)]
    pub async fn exchange(
        &mut self,
        requests: Vec<ReadRequest>,
        request_id: &str,
    ) -> Result<Vec<Reading>, Status> {
        let req = self.request_with_headers(stream::iter(requests), &self.tenant, request_id)?;
        let mut outbound = self.client.exchange(req).await?.into_inner();
        let mut replies = Vec::new();
        while let Some(item) = outbound.message().await? {
            replies.push(item);
        }
        Ok(replies)
    }

    #[allow(clippy::result_large_err)]
    fn request_with_headers<T>(
        &self,
        body: T,
        tenant: &str,
        request_id: &str,
    ) -> Result<Request<T>, Status> {
        let mut req = Request::new(body);
        let tenant_val = MetadataValue::try_from(tenant)
            .map_err(|_| Status::invalid_argument("invalid tenant metadata"))?;
        let req_id_val = MetadataValue::try_from(request_id)
            .map_err(|_| Status::invalid_argument("invalid request id metadata"))?;
        req.metadata_mut()
            .insert(GRPC_TENANT_METADATA_KEY, tenant_val);
        req.metadata_mut()
            .insert(GRPC_REQUEST_ID_METADATA_KEY, req_id_val);
        Ok(req)
    }
}
