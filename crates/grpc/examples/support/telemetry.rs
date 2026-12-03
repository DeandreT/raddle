//! Application-owned protobuf models and service shim.
#![allow(clippy::unwrap_used, clippy::expect_used, missing_docs)]

use std::pin::Pin;

use futures_util::Stream;
use raddle_grpc::{
    ConfigurationError, GrpcStream, MAX_MESSAGE_BYTES, Rejection, RichDetail, TypedGrpc,
    TypedService, google_rpc,
};
use tonic::{Code, Request, Response, Status, Streaming};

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
        self.0.validate(&request, |message, _, _| {
            if message.sensor.chars().any(char::is_control) {
                let detail = google_rpc::BadRequest {
                    field_violations: vec![google_rpc::FieldViolation {
                        field: "sensor".into(),
                        description: "sensor cannot contain control characters".into(),
                    }],
                };
                return Err(Rejection::new(Code::InvalidArgument, "invalid sensor")
                    .with_details(RichDetail::bad_request(&detail)));
            }
            Ok(())
        })?;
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
    service_with_methods(
        grpc,
        &[
            ("Lookup", "telemetry.read"),
            ("Read", "telemetry.read"),
            ("Upload", "telemetry.write"),
            ("Exchange", "telemetry.read"),
        ],
    )
}

pub fn service_with_methods(
    grpc: &TypedGrpc,
    methods: &[(&str, &str)],
) -> Result<TypedService<telemetry_server::TelemetryServer<TelemetryRpc>>, ConfigurationError> {
    grpc.service_with_descriptors(
        generated_server(grpc),
        methods,
        tonic::include_file_descriptor_set!("raddle_grpc_descriptor"),
    )
}

pub fn generated_server(grpc: &TypedGrpc) -> telemetry_server::TelemetryServer<TelemetryRpc> {
    telemetry_server::TelemetryServer::new(TelemetryRpc(grpc.clone()))
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES)
}
