//! Application-owned protobuf models and service shim.
#![allow(clippy::unwrap_used, clippy::expect_used, missing_docs)]

use std::pin::Pin;

use futures_util::Stream;
use raddle_grpc::{ConfigurationError, GrpcStream, MAX_MESSAGE_BYTES, TypedGrpc, TypedService};
use tonic::{Request, Response, Status, Streaming};

tonic::include_proto!("examples.v1");

#[derive(Debug, thiserror::Error)]
#[error("telemetry source unavailable")]
pub struct TelemetryError;

pub type Readings = Pin<Box<dyn Stream<Item = Result<Reading, TelemetryError>> + Send>>;
pub type Upload = raddle_grpc::GrpcInput<Reading, UploadSummary, TelemetryError>;

impl raddle::Request for LookupRequest {
    type Reply = Reading;
    type Error = TelemetryError;
}

impl raddle::Request for ReadRequest {
    type Reply = Readings;
    type Error = TelemetryError;
}

#[derive(Clone)]
pub struct TelemetryRpc(TypedGrpc);

#[tonic::async_trait]
impl telemetry_server::Telemetry for TelemetryRpc {
    type ReadStream = GrpcStream<Reading>;
    type ExchangeStream = GrpcStream<Reading>;

    async fn lookup(&self, request: Request<LookupRequest>) -> Result<Response<Reading>, Status> {
        self.0.unary(request).await
    }

    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<Self::ReadStream>, Status> {
        self.0.server_streaming(request).await
    }

    async fn upload(
        &self,
        request: Request<Streaming<Reading>>,
    ) -> Result<Response<UploadSummary>, Status> {
        self.0
            .client_streaming::<_, _, TelemetryError>(request)
            .await
    }

    async fn exchange(
        &self,
        request: Request<Streaming<ReadRequest>>,
    ) -> Result<Response<Self::ExchangeStream>, Status> {
        self.0.bidirectional(request).await
    }
}

pub fn service(
    grpc: &TypedGrpc,
) -> Result<TypedService<telemetry_server::TelemetryServer<TelemetryRpc>>, ConfigurationError> {
    grpc.service(
        telemetry_server::TelemetryServer::new(TelemetryRpc(grpc.clone()))
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES),
        &[
            ("Lookup", "telemetry.read"),
            ("Read", "telemetry.read"),
            ("Upload", "telemetry.write"),
            ("Exchange", "telemetry.read"),
        ],
    )
}
