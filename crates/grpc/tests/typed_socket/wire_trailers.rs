use std::io::Write;
use std::process::{Command, Output, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use prost::Message;
use tonic::Code;

use super::{
    BUDGET, ErrorPolicy, GrpcCall, Rejection, RichDetail, RpcFailureKind, Socket, TelemetryError,
    google_rpc, read, telemetry::Reading,
};

pub(super) fn filter(command: &mut Command, input: &[u8]) -> Output {
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(input).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{:?}: {}",
        command,
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

fn wire_details(address: std::net::SocketAddr) -> Vec<u8> {
    let payload = read("fail", 2).encode_to_vec();
    let mut body = vec![0];
    body.extend_from_slice(&u32::try_from(payload.len()).unwrap().to_be_bytes());
    body.extend_from_slice(&payload);
    let output = filter(
        Command::new("curl").args([
            "--silent",
            "--show-error",
            "--noproxy",
            "*",
            "--max-time",
            "6",
            "--http2-prior-knowledge",
            "--dump-header",
            "/dev/stderr",
            "-H",
            "content-type: application/grpc",
            "-H",
            "te: trailers",
            "-H",
            "authorization: Bearer valid",
            "--data-binary",
            "@-",
            &format!("http://{address}/examples.v1.Telemetry/Read"),
        ]),
        &body,
    );
    let headers = String::from_utf8(output.stderr)
        .unwrap()
        .replace("\r\n", "\n");
    let (initial, trailers) = headers.split_once("\n\n").unwrap();
    assert!(initial.starts_with("HTTP/2 200"));
    assert!(!initial.contains("\ngrpc-status:"));
    let trailer = |name: &str| {
        trailers
            .lines()
            .find_map(|line| {
                line.split_once(": ")
                    .filter(|(header, _)| *header == name)
                    .map(|(_, value)| value)
            })
            .unwrap_or_else(|| panic!("missing {name} trailer: {trailers}"))
    };
    assert_eq!(trailer("grpc-status"), "3");
    let message = trailer("grpc-message");
    assert_eq!(message.replace("%20", " "), "validation failed");
    assert!(!headers.contains("telemetry source unavailable"));

    let body = output.stdout;
    assert_eq!(body[0], 0, "expected an uncompressed gRPC response");
    let len = u32::from_be_bytes(body[1..5].try_into().unwrap()) as usize;
    assert_eq!(
        body.len(),
        5 + len,
        "exactly one response item precedes trailers"
    );
    let item = Reading::decode(&body[5..]).unwrap();
    assert_eq!((item.sensor.as_str(), item.sequence), ("trusted/fail", 0));

    let mut encoded = trailer("grpc-status-details-bin").as_bytes().to_vec();
    while !encoded.len().is_multiple_of(4) {
        encoded.push(b'=');
    }
    let details = filter(
        Command::new("openssl").args(["base64", "-d", "-A"]),
        &encoded,
    )
    .stdout;
    let decoder = filter(
        Command::new("protoc")
            .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/typed_socket"))
            .args([
                "--decode=google.rpc.Status",
                "--proto_path=.",
                "google_rpc_wire.proto",
            ]),
        &details,
    );
    let decoded = String::from_utf8(decoder.stdout).unwrap();
    assert!(decoded.contains("code: 3\n"), "{decoded}");
    assert!(
        decoded.contains("message: \"validation failed\""),
        "{decoded}"
    );
    assert!(
        decoded.contains("type.googleapis.com/google.rpc.BadRequest"),
        "{decoded}"
    );
    assert!(
        decoded.contains("type.googleapis.com/google.rpc.ErrorInfo"),
        "{decoded}"
    );
    assert!(
        decoded.contains("sensor") && decoded.contains("FIXTURE_INVALID"),
        "{decoded}"
    );
    details
}

#[tokio::test]
#[ignore = "requires local curl with HTTP/2, openssl, and protoc"]
async fn independent_http2_client_decodes_terminal_status_and_native_override_preserves_it() {
    let mut policy = ErrorPolicy::default();
    policy.provide::<TelemetryError>(|_, _, _| {
        let field = google_rpc::BadRequest {
            field_violations: vec![google_rpc::FieldViolation {
                field: "sensor".into(),
                description: "invalid sensor".into(),
            }],
        };
        let domain = google_rpc::ErrorInfo {
            reason: "FIXTURE_INVALID".into(),
            domain: "fixture.raddle".into(),
        };
        Some(
            Rejection::new(Code::InvalidArgument, "validation failed").with_details([
                RichDetail::bad_request(&field).unwrap(),
                RichDetail::error_info(&domain).unwrap(),
            ]),
        )
    });
    let mut socket = Socket::start_with_policy(BUDGET, 2, policy).await;
    let address = socket.address;
    let actual_wire = tokio::task::spawn_blocking(move || wire_details(address))
        .await
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let mut call = GrpcCall::new("valid", BUDGET)
        .unwrap()
        .with_status_mapping({
            let calls = Arc::clone(&calls);
            move |status| {
                calls.fetch_add(1, Ordering::Relaxed);
                (status.code() == Code::InvalidArgument)
                    .then_some(RpcFailureKind::FailedPrecondition)
            }
        });
    let request = call.request(read("fail", 2));
    let mut replies = call
        .stream(socket.client.read(request))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(replies.message().await.unwrap().unwrap().sequence, 0);
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    let failure = replies.message().await.unwrap_err();
    assert_eq!(failure.kind(), RpcFailureKind::FailedPrecondition);
    assert_eq!(failure.status().code(), Code::InvalidArgument);
    assert_eq!(failure.status().message(), "validation failed");
    assert_eq!(failure.status().details(), actual_wire);
    assert!(replies.message().await.unwrap().is_none());
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    socket.close().await;
}
