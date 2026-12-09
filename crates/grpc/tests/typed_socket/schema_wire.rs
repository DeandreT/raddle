use std::net::SocketAddr;
use std::process::Command;

use super::{BUDGET, Socket, wire_trailers::filter};

fn telemetry_protoc(mode: &str, input: &[u8]) -> Vec<u8> {
    filter(
        Command::new("protoc")
            .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/proto"))
            .args([mode, "--proto_path=.", "examples/v1/telemetry.proto"]),
        input,
    )
    .stdout
}

fn exchange(address: SocketAddr, method: &str, encode: &str, request: &[u8]) -> Vec<String> {
    let payload = telemetry_protoc(encode, request);
    let mut frame = vec![0];
    frame.extend_from_slice(&u32::try_from(payload.len()).unwrap().to_be_bytes());
    frame.extend_from_slice(&payload);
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
            &format!("http://{address}/examples.v1.Telemetry/{method}"),
        ]),
        &frame,
    );
    let headers = String::from_utf8(output.stderr)
        .unwrap()
        .replace("\r\n", "\n");
    let (initial, trailers) = headers.split_once("\n\n").unwrap();
    assert!(initial.starts_with("HTTP/2 200"), "{headers}");
    assert!(!initial.contains("\ngrpc-status:"), "{headers}");
    assert!(
        trailers.lines().any(|line| line == "grpc-status: 0"),
        "{headers}"
    );

    let mut readings = Vec::new();
    let mut frames = output.stdout.as_slice();
    while !frames.is_empty() {
        let (prefix, remaining) = frames.split_at_checked(5).unwrap();
        assert_eq!(prefix[0], 0, "expected an uncompressed response frame");
        let len = u32::from_be_bytes(prefix[1..].try_into().unwrap()) as usize;
        let (payload, rest) = remaining.split_at_checked(len).unwrap();
        let text = telemetry_protoc("--decode=examples.v1.Reading", payload);
        readings.push(String::from_utf8(text).unwrap());
        frames = rest;
    }
    readings
}

#[tokio::test]
#[ignore = "requires local curl with HTTP/2 and protoc"]
async fn independent_schema_client_exchanges_typed_unary_and_streaming_messages() {
    let socket = Socket::start(BUDGET, 2).await;
    let address = socket.address;
    let (unary, stream) = tokio::task::spawn_blocking(move || {
        (
            exchange(
                address,
                "Lookup",
                "--encode=examples.v1.LookupRequest",
                b"sensor: \"schema-unary\"",
            ),
            exchange(
                address,
                "Read",
                "--encode=examples.v1.ReadRequest",
                b"sensor: \"schema-stream\"\nlimit: 2",
            ),
        )
    })
    .await
    .unwrap();
    assert_eq!(unary, ["sensor: \"trusted/schema-unary\"\n"]);
    assert_eq!(
        stream,
        [
            "sensor: \"trusted/schema-stream\"\n",
            "sensor: \"trusted/schema-stream\"\nsequence: 1\n",
        ],
    );
    socket.close().await;
}
