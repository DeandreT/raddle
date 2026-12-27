//! Run a self-contained generated gRPC client/server on a disposable loopback port.
mod support {
    pub mod telemetry;
}

use std::time::Duration;

use futures_util::{StreamExt, stream};
use raddle::RuntimeBuilder;
use raddle_grpc::{Authenticated, AuthenticationError, GrpcBuilder, GrpcCall, Principal};
use support::telemetry::{
    self, ReadRequest, Reading, Readings, TelemetryError, Upload, UploadSummary,
    telemetry_client::TelemetryClient,
};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut runtime = RuntimeBuilder::default();
    runtime.handle(
        |request: Authenticated<telemetry::LookupRequest>| async move {
            Ok(Reading {
                sensor: format!(
                    "{}/{}",
                    request.principal().tenant(),
                    request.message().sensor
                ),
                ..Default::default()
            })
        },
    )?;
    runtime.handle(|request: Authenticated<ReadRequest>| async move {
        let (principal, _, request) = request.into_parts();
        let sensor = format!("{}/{}", principal.tenant(), request.sensor);
        let output: Readings = Box::pin(stream::iter((0..request.limit).map(move |sequence| {
            Ok(Reading {
                sensor: sensor.clone(),
                sequence,
                sample: Vec::new(),
            })
        })));
        Ok(output)
    })?;
    runtime.handle(|request: Authenticated<Upload>| async move {
        let (_, _, mut input) = request.into_parts();
        let mut received = 0;
        while let Some(reading) = input.next().await {
            reading.map_err(|_| TelemetryError)?;
            received += 1;
        }
        Ok(UploadSummary { received })
    })?;
    let grpc = GrpcBuilder::new(runtime.build(), |token: String| async move {
        if token != "local-demo" {
            return Err(AuthenticationError::Rejected);
        }
        Principal::new("demo", "sensor", &["telemetry.read", "telemetry.write"])
            .map_err(|_| AuthenticationError::Unavailable)
    })
    .build();

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let service = telemetry::service(&grpc.typed())?;
    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(grpc)
            .add_service(service)
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = stopped.await;
            })
            .await
    });
    let mut client = TelemetryClient::connect(format!("http://{address}")).await?;
    let mut call = GrpcCall::new("local-demo", Duration::from_secs(5))?;
    let request = call.request(ReadRequest {
        sensor: "temperature".into(),
        limit: 3,
    });
    let mut readings = call.stream(client.read(request)).await?.into_inner();
    while let Some(reading) = readings.message().await? {
        println!("{} #{}", reading.sensor, reading.sequence);
    }
    drop(client);
    let _ = stop.send(());
    server.await??;
    Ok(())
}
