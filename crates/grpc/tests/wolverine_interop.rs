//! Offline feature-gated tests for opt-in Wolverine V6.62.0 gRPC (`G1`, `G2`) and body-codec
//! (`C1`–`C5` over `G1 Call`) adapters.
#![cfg(feature = "wolverine-interop")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;
use std::time::Duration;

use prost::Message;
use prost_types::FileDescriptorProto;
use raddle::wire::Envelope;
use raddle_grpc::wolverine_interop::contracts::{
    FAILURE_ERROR_TOKEN, GRPC_ERROR_TRAILER_KEY, GrpcCodecProfile, MISSING_SENSOR,
    MemoryPackGoldenTable, MemoryPackNameMessage, MemoryPackNameReply, MessagePackIndexedName,
    MessagePackIndexedReply, MessagePackMappedName, MessagePackMappedReply, MessagePackRecordName,
    MessagePackRecordReply, NewtonsoftReadingGraph, NewtonsoftReadingReceipt, PutReading,
    PutReadingAckOnly, PutReadingFail, ReadingReceipt, ReadingV0Control, SAMPLE_BYTES, SAMPLE_NOTE,
    SAMPLE_REQUEST_DOTNET_GUID_BYTES, SAMPLE_REQUEST_ID, SAMPLE_SECONDARY_REQUEST_ID,
    SAMPLE_SENSOR, SAMPLE_SEQUENCE, TENANT_A, TENANT_B, TestProtobufMessage, TestProtobufReply,
    build_grpc_endpoint_binding, default_newtonsoft_policy, fixed_utc_timestamp,
};
use raddle_grpc::wolverine_interop::protocol::telemetry_v1::{LookupRequest, ReadRequest, Reading};
use raddle_grpc::wolverine_interop::protocol::{
    RADDLE_GRPC_DESCRIPTOR_SET, WOLVERINE_GRPC_DESCRIPTOR_SET, compare_normalized_descriptors,
    extract_normalized_descriptor, extract_raw_file_descriptor_bytes,
};
use raddle_grpc::wolverine_interop::telemetry::{
    TelemetryInteropClient, TelemetryInteropService, telemetry_interop_server,
};
use raddle_grpc::wolverine_interop::transport::{
    DefaultGrpcInteropHandler, WolverineGrpcCallReply, WolverineGrpcClient,
    WolverineTransportFacade, decode_correlated_call_reply, wolverine_transport_server,
};
use raddle_grpc::wolverine_interop::{GrpcBarrier, GrpcInteropError, GrpcWitnessLedger};
use raddle_serialization::wolverine::identity::to_dotnet_guid_bytes;
use raddle_serialization::wolverine::{ReplyUriAllowlist, WolverineLimits, WolverineMetadata};
use raddle_serialization::{BodyCodec, Error as SerializationError, Limits, Protobuf};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::Code;
use tonic::transport::Server;
use uuid::Uuid;

async fn spawn_grpc(
    facade: WolverineTransportFacade,
    telemetry: TelemetryInteropService,
) -> (String, oneshot::Sender<()>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(wolverine_transport_server(facade))
            .add_service(telemetry_interop_server(telemetry))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                let _ = stop_rx.await;
            })
            .await;
    });
    (format!("http://{addr}"), stop_tx, handle)
}

#[test]
fn descriptors_match_pinned_wolverine_and_telemetry_schemas() {
    let wolverine =
        extract_normalized_descriptor(WOLVERINE_GRPC_DESCRIPTOR_SET, "wolverine_grpc").unwrap();
    assert_eq!(wolverine.services.len(), 1);
    assert_eq!(wolverine.services[0].name, "WolverineTransport");
    let methods: Vec<&str> = wolverine.services[0]
        .methods
        .iter()
        .map(|m| m.name.as_str())
        .collect();
    assert_eq!(methods, vec!["Send", "SendBatch", "Ping", "Call"]);

    let telemetry =
        extract_normalized_descriptor(RADDLE_GRPC_DESCRIPTOR_SET, "examples.v1").unwrap();
    assert_eq!(telemetry.services.len(), 1);
    assert_eq!(telemetry.services[0].name, "Telemetry");
    let tel_methods: Vec<(&str, bool, bool)> = telemetry.services[0]
        .methods
        .iter()
        .map(|m| (m.name.as_str(), m.client_streaming, m.server_streaming))
        .collect();
    assert_eq!(
        tel_methods,
        vec![
            ("Lookup", false, false),
            ("Read", false, true),
            ("Upload", true, false),
            ("Exchange", true, true),
        ]
    );

    // Simulate a foreign .NET FileDescriptorProto with a different file path and csharp_namespace.
    let raw = extract_raw_file_descriptor_bytes(RADDLE_GRPC_DESCRIPTOR_SET, "examples.v1").unwrap();
    let mut foreign = FileDescriptorProto::decode(raw.as_slice()).unwrap();
    foreign.name = Some("Protos/telemetry.proto".to_owned());
    foreign.source_code_info = None;
    let compared = compare_normalized_descriptors(
        RADDLE_GRPC_DESCRIPTOR_SET,
        &foreign.encode_to_vec(),
        "examples.v1",
    )
    .unwrap();
    assert_eq!(compared, telemetry);
}

#[tokio::test]
async fn g1_stock_inline_replies_preserve_typed_outcomes() {
    let binding = build_grpc_endpoint_binding(
        GrpcCodecProfile::Protobuf,
        Arc::new(ReplyUriAllowlist::new()),
        WolverineLimits::default(),
        Limits::default(),
    )
    .unwrap();
    let binding = Arc::new(
        Arc::into_inner(binding)
            .unwrap()
            .with_stock_inline_replies(),
    );
    let ledger = GrpcWitnessLedger::new();
    let barrier = GrpcBarrier::new();
    let handler = Arc::new(DefaultGrpcInteropHandler::new(
        ledger.clone(),
        barrier.clone(),
        "g1",
    ));
    let facade = WolverineTransportFacade::new(TENANT_A, Arc::clone(&binding), handler);
    let telemetry = TelemetryInteropService::new(TENANT_A, ledger.clone(), barrier);
    let (endpoint, stop, task) = spawn_grpc(facade, telemetry).await;
    let mut client = WolverineGrpcClient::connect(&endpoint, Arc::clone(&binding), None)
        .await
        .unwrap();
    let request = Envelope::encode(&PutReading::sample()).unwrap();
    let mut meta = WolverineMetadata {
        tenant_id: Some(TENANT_B.into()),
        reply_requested: Some("interop.reading-receipt.V1".into()),
        correlation_id: Some("corr-g1".into()),
        saga_id: Some("saga-g1".into()),
        source: Some("foreign".into()),
        foreign_headers: [("unrelated".into(), "opaque".into())].into(),
        accepted_content_types: vec!["application/problem+json".into(), "application/json".into()],
        ..Default::default()
    };
    assert!(matches!(client.call(&request, &meta, None).await,
        Err(GrpcInteropError::Status(status)) if status.code() == Code::PermissionDenied));
    assert_eq!(ledger.effect_count(), 0);
    meta.tenant_id = Some(TENANT_A.into());
    let (reply, _, bytes) = client
        .call(&request, &meta, Some("application/json"))
        .await
        .unwrap();
    let WolverineGrpcCallReply::Typed(env) = reply else {
        panic!("expected typed reply")
    };
    let receipt = env.envelope.decode::<ReadingReceipt>().unwrap();
    assert!(receipt.accepted);
    assert_eq!(receipt.sensor, SAMPLE_SENSOR);
    assert_eq!(receipt.sequence, SAMPLE_SEQUENCE);
    assert_eq!(
        env.metadata.content_type.as_deref(),
        Some("application/json")
    );
    assert_eq!(
        env.metadata.accepted_content_types,
        meta.accepted_content_types
    );
    assert_eq!(env.metadata.tenant_id, meta.tenant_id);
    assert_eq!(env.metadata.saga_id, meta.saga_id);
    assert!(env.metadata.source.is_none());
    assert!(env.metadata.foreign_headers.is_empty());
    assert_eq!(env.metadata.correlation_id, meta.correlation_id);
    assert_eq!(env.metadata.conversation_id, Some(request.id()));
    assert!(!env.metadata.is_response);
    assert_eq!(ledger.effect_count(), 1);
    assert!(matches!(
        decode_correlated_call_reply(&binding, SAMPLE_SECONDARY_REQUEST_ID, &bytes),
        Err(GrpcInteropError::CorrelationMismatch)
    ));
    // A different reply alias keeps the stock JSON accept default, not the
    // request's list. The handler-selected protobuf body is independent of it.
    meta.tenant_id = None;
    let proto = Envelope::encode(&TestProtobufMessage {
        name: SAMPLE_NOTE.into(),
    })
    .unwrap();
    let (WolverineGrpcCallReply::Typed(reply), _, _) = client
        .call(&proto, &meta, Some("binary/protobuf"))
        .await
        .unwrap()
    else {
        panic!("expected typed protobuf reply");
    };
    assert!(reply.metadata.tenant_id.is_none());
    assert_eq!(reply.metadata.accepted_content_types, ["application/json"]);
    assert_eq!(
        reply.metadata.content_type.as_deref(),
        Some("binary/protobuf")
    );
    assert_eq!(
        reply.envelope.decode::<TestProtobufReply>().unwrap().name,
        SAMPLE_NOTE
    );
    check_g1_ack_and_failure(&mut client, &WolverineMetadata::default()).await;
    let _ = stop.send(());
    task.await.unwrap();
}

#[tokio::test]
async fn g1_ping_send_batch_call_empty_ack_failure_ack_negatives_and_cancel() {
    assert_eq!(
        to_dotnet_guid_bytes(SAMPLE_REQUEST_ID),
        SAMPLE_REQUEST_DOTNET_GUID_BYTES
    );

    let binding = build_grpc_endpoint_binding(
        GrpcCodecProfile::StandardJson,
        Arc::new(ReplyUriAllowlist::new()),
        WolverineLimits::default(),
        Limits::default(),
    )
    .unwrap();
    let ledger = GrpcWitnessLedger::new();
    let barrier = GrpcBarrier::new();
    let handler = Arc::new(DefaultGrpcInteropHandler::new(
        ledger.clone(),
        barrier.clone(),
        "g1",
    ));
    let facade = WolverineTransportFacade::new(TENANT_A, Arc::clone(&binding), handler);
    let telemetry = TelemetryInteropService::new(TENANT_A, ledger.clone(), barrier.clone());
    let (endpoint, stop, task) = spawn_grpc(facade, telemetry).await;

    let mut client =
        WolverineGrpcClient::connect(&endpoint, Arc::clone(&binding), Some(TENANT_A.to_owned()))
            .await
            .unwrap();

    // 1. Ping -> true and zero effects.
    assert!(client.ping().await.unwrap());
    assert_eq!(ledger.effect_count(), 0);

    // 2. Send + SendBatch -> true and one effect per distinct ID.
    let send_env = Envelope::with_identity(
        Uuid::new_v4(),
        fixed_utc_timestamp(),
        &PutReadingAckOnly {
            sensor: SAMPLE_SENSOR.to_owned(),
            sequence: 10,
            note: Some(SAMPLE_NOTE.to_owned()),
        },
    )
    .unwrap();
    let meta = WolverineMetadata {
        tenant_id: Some(TENANT_A.to_owned()),
        ..WolverineMetadata::default()
    };
    assert!(
        client
            .send(&send_env, &meta, Some("application/json"))
            .await
            .unwrap()
    );
    let b1 = Envelope::with_identity(
        Uuid::new_v4(),
        fixed_utc_timestamp(),
        &ReadingV0Control {
            sensor: SAMPLE_SENSOR.to_owned(),
            sequence: 11,
        },
    )
    .unwrap();
    let b2 = Envelope::with_identity(
        Uuid::new_v4(),
        fixed_utc_timestamp(),
        &ReadingV0Control {
            sensor: SAMPLE_SENSOR.to_owned(),
            sequence: 12,
        },
    )
    .unwrap();
    assert!(
        client
            .send_batch(&[(&b1, &meta), (&b2, &meta)], Some("application/json"))
            .await
            .unwrap()
    );
    assert_eq!(ledger.effect_count(), 3);

    // 3. Call -> typed ReadingReceipt correlated on conversation_id.
    let call_env = Envelope::with_identity(
        SAMPLE_REQUEST_ID,
        fixed_utc_timestamp(),
        &PutReading::sample(),
    )
    .unwrap();
    let call_meta = WolverineMetadata {
        tenant_id: Some(TENANT_A.to_owned()),
        correlation_id: Some("corr-g1".to_owned()),
        reply_requested: Some("interop.reading-receipt.V1".to_owned()),
        ..WolverineMetadata::default()
    };
    let (reply, _, raw_reply) = client
        .call(&call_env, &call_meta, Some("application/json"))
        .await
        .unwrap();
    match reply {
        WolverineGrpcCallReply::Typed(env) => {
            let receipt: ReadingReceipt = env.envelope.decode().unwrap();
            assert_eq!(receipt.sensor, SAMPLE_SENSOR);
            assert_eq!(receipt.sequence, SAMPLE_SEQUENCE);
            assert!(receipt.accepted);
            assert_eq!(env.metadata.conversation_id, Some(SAMPLE_REQUEST_ID));
            assert!(env.metadata.is_response);
            assert!(env.metadata.tenant_id.is_none());
            assert!(env.metadata.accepted_content_types.is_empty());
        }
        other => panic!("expected Typed reply, got {other:?}"),
    }

    // Mismatched / late response MUST NOT resolve a different request ID.
    assert!(matches!(
        decode_correlated_call_reply(&binding, SAMPLE_SECONDARY_REQUEST_ID, &raw_reply),
        Err(GrpcInteropError::CorrelationMismatch)
    ));

    check_g1_ack_and_failure(&mut client, &meta).await;

    // 6. Unregistered requested reply -> in-band FailureAcknowledgement (transport OK).
    let bad_reply_meta = WolverineMetadata {
        tenant_id: Some(TENANT_A.to_owned()),
        reply_requested: Some("interop.does-not-exist.V1".to_owned()),
        ..WolverineMetadata::default()
    };
    let (unreg_reply, _, _) = client
        .call(&call_env, &bad_reply_meta, Some("application/json"))
        .await
        .unwrap();
    assert!(matches!(
        unreg_reply,
        WolverineGrpcCallReply::FailureAck { .. }
    ));

    // 7. Truncated Call.data -> gRPC InvalidArgument.
    let trunc_err = client.call_raw(vec![0x01, 0x02, 0x03]).await.unwrap_err();
    assert_eq!(trunc_err.code(), Code::InvalidArgument);

    // 8. Opposite tenant and unallowlisted reply-uri -> PermissionDenied with zero effect.
    let effects_before = ledger.effect_count();
    let opp_meta = WolverineMetadata {
        tenant_id: Some(TENANT_B.to_owned()),
        ..WolverineMetadata::default()
    };
    match client
        .call(&call_env, &opp_meta, Some("application/json"))
        .await
    {
        Err(GrpcInteropError::Status(status)) => assert_eq!(status.code(), Code::PermissionDenied),
        other => panic!("expected PermissionDenied, got {other:?}"),
    }

    let bad_reply_uri = WolverineMetadata {
        tenant_id: Some(TENANT_A.to_owned()),
        reply_uri: Some("tcp://unallowlisted.example:5000".to_owned()),
        ..WolverineMetadata::default()
    };
    match client
        .call(&call_env, &bad_reply_uri, Some("application/json"))
        .await
    {
        Err(GrpcInteropError::Status(status)) => assert_eq!(status.code(), Code::PermissionDenied),
        other => panic!("expected PermissionDenied for unallowlisted reply-uri, got {other:?}"),
    }
    assert_eq!(ledger.effect_count(), effects_before);

    // 9. Barrier-blocked Call cancelled before effect -> server observes cancellation, zero effect.
    barrier.arm("cancel-g1");
    let mut cancel_client = client.clone();
    let cancel_env = Envelope::with_identity(
        Uuid::new_v4(),
        fixed_utc_timestamp(),
        &PutReading {
            sensor: "cancel-g1".to_owned(),
            sequence: 99,
            note: None,
        },
    )
    .unwrap();
    let cancel_meta = meta.clone();
    let inflight = tokio::spawn(async move {
        cancel_client
            .call(&cancel_env, &cancel_meta, Some("application/json"))
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while !barrier.is_entered() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    inflight.abort();
    let _ = inflight.await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while barrier.cancelled_count() == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    barrier.release();
    assert_eq!(ledger.effect_count(), effects_before);

    let _ = stop.send(());
    task.await.unwrap();
}

async fn check_g1_ack_and_failure(client: &mut WolverineGrpcClient, meta: &WolverineMetadata) {
    let ack_env = Envelope::encode(&PutReadingAckOnly {
        sensor: SAMPLE_SENSOR.to_owned(),
        sequence: 43,
        note: None,
    })
    .unwrap();
    let (ack_reply, _, _) = client
        .call(&ack_env, meta, Some("application/json"))
        .await
        .unwrap();
    assert!(
        matches!(ack_reply, WolverineGrpcCallReply::EmptyAck(m) if m.is_response && m.conversation_id == Some(ack_env.id()))
    );

    let fail_env = Envelope::encode(&PutReadingFail {
        sensor: SAMPLE_SENSOR.to_owned(),
        sequence: 44,
        token: FAILURE_ERROR_TOKEN.to_owned(),
    })
    .unwrap();
    let (fail_reply, _, _) = client
        .call(&fail_env, meta, Some("application/json"))
        .await
        .unwrap();
    match fail_reply {
        WolverineGrpcCallReply::FailureAck { metadata, ack } => {
            assert_eq!(ack.request_id, fail_env.id());
            assert_eq!(ack.message, FAILURE_ERROR_TOKEN);
            assert_eq!(metadata.conversation_id, Some(fail_env.id()));
            assert!(metadata.is_response);
        }
        other => panic!("expected FailureAck, got {other:?}"),
    }
}

#[tokio::test]
async fn g2_telemetry_all_cardinalities_not_found_tenant_cancel_and_unknown_field() {
    let binding = build_grpc_endpoint_binding(
        GrpcCodecProfile::StandardJson,
        Arc::new(ReplyUriAllowlist::new()),
        WolverineLimits::default(),
        Limits::default(),
    )
    .unwrap();
    let ledger = GrpcWitnessLedger::new();
    let barrier = GrpcBarrier::new();
    let facade = WolverineTransportFacade::new(
        TENANT_A,
        binding,
        Arc::new(DefaultGrpcInteropHandler::new(
            ledger.clone(),
            barrier.clone(),
            "g1",
        )),
    );
    let telemetry = TelemetryInteropService::new(TENANT_A, ledger.clone(), barrier.clone());
    let (endpoint, stop, task) = spawn_grpc(facade, telemetry).await;

    let mut client = TelemetryInteropClient::connect(&endpoint, TENANT_A)
        .await
        .unwrap();

    // 1. Lookup unary.
    let reading = client
        .lookup(SAMPLE_SENSOR, &SAMPLE_REQUEST_ID.to_string())
        .await
        .unwrap();
    assert_eq!(reading.sensor, SAMPLE_SENSOR);
    assert_eq!(reading.sequence, SAMPLE_SEQUENCE);
    assert_eq!(reading.sample, SAMPLE_BYTES);

    // 2. Read server-streaming (limit=3 -> ordered 1, 2, 3).
    let mut stream = client
        .read_stream(SAMPLE_SENSOR, 3, &Uuid::new_v4().to_string())
        .await
        .unwrap();
    let mut seqs = Vec::new();
    while let Some(item) = stream.message().await.unwrap() {
        assert_eq!(item.sample, SAMPLE_BYTES);
        seqs.push(item.sequence);
    }
    assert_eq!(seqs, vec![1, 2, 3]);

    // 3. Upload client-streaming (3 readings -> received=3).
    let summary = client
        .upload(
            (1..=3)
                .map(|seq| Reading {
                    sensor: SAMPLE_SENSOR.to_owned(),
                    sequence: seq,
                    sample: SAMPLE_BYTES.to_vec(),
                })
                .collect(),
            &Uuid::new_v4().to_string(),
        )
        .await
        .unwrap();
    assert_eq!(summary.received, 3);

    // 4. Exchange bidirectional streaming (interleaved in request order).
    let exchanged = client
        .exchange(
            vec![
                ReadRequest {
                    sensor: SAMPLE_SENSOR.to_owned(),
                    limit: 10,
                },
                ReadRequest {
                    sensor: SAMPLE_SENSOR.to_owned(),
                    limit: 20,
                },
            ],
            &Uuid::new_v4().to_string(),
        )
        .await
        .unwrap();
    let ex_seqs: Vec<u32> = exchanged.into_iter().map(|r| r.sequence).collect();
    assert_eq!(ex_seqs, vec![10, 20]);

    // 5. Typed NotFound with trailer x-interop-error=sensor-not-found.
    let nf = client
        .lookup(MISSING_SENSOR, &Uuid::new_v4().to_string())
        .await
        .unwrap_err();
    assert_eq!(nf.code(), Code::NotFound);
    assert_eq!(
        nf.metadata()
            .get(GRPC_ERROR_TRAILER_KEY)
            .and_then(|v| v.to_str().ok()),
        Some("sensor-not-found")
    );

    // 6. Cross-tenant PermissionDenied before effect.
    let effects_before = ledger.effect_count();
    let denied = client
        .lookup_as_tenant(SAMPLE_SENSOR, TENANT_B, &Uuid::new_v4().to_string())
        .await
        .unwrap_err();
    assert_eq!(denied.code(), Code::PermissionDenied);
    assert_eq!(ledger.effect_count(), effects_before);

    // 7. Mid-stream cancel after item 1 -> zero 2nd effect, server cancellation observed.
    barrier.arm("stream-cancel");
    let mut gated = client
        .read_stream("stream-cancel", 3, &Uuid::new_v4().to_string())
        .await
        .unwrap();
    let first = gated.message().await.unwrap().unwrap();
    assert_eq!(first.sequence, 1);
    let next_fut = tokio::spawn(async move { gated.message().await });
    tokio::time::timeout(Duration::from_secs(2), async {
        while !barrier.is_entered() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    next_fut.abort();
    let _ = next_fut.await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while barrier.cancelled_count() == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    barrier.release();
    assert_eq!(ledger.effect_count(), effects_before + 1);

    // 8. Unknown numbered field on LookupRequest decodes declared sensor cleanly.
    let mut raw_lookup = LookupRequest {
        sensor: SAMPLE_SENSOR.to_owned(),
    }
    .encode_to_vec();
    // Append unknown varint field 99 = 7.
    raw_lookup.extend_from_slice(&[0x98, 0x06, 0x07]);
    let decoded = LookupRequest::decode(raw_lookup.as_slice()).unwrap();
    assert_eq!(decoded.sensor, SAMPLE_SENSOR);

    // 9. Post-negative recovery Lookup succeeds.
    let recovery = client
        .lookup(SAMPLE_SENSOR, &SAMPLE_SECONDARY_REQUEST_ID.to_string())
        .await
        .unwrap();
    assert_eq!(recovery.sequence, SAMPLE_SEQUENCE);

    let _ = stop.send(());
    task.await.unwrap();
}

#[tokio::test]
async fn g1_codecs_c1_through_c5_and_memorypack_fail_closed_gate() {
    // Unapproved MemoryPack table fails closed without guessing header bytes or falling back to JSON.
    let unapproved = build_grpc_endpoint_binding(
        GrpcCodecProfile::MemoryPack(Arc::new(MemoryPackGoldenTable::unapproved())),
        Arc::new(ReplyUriAllowlist::new()),
        WolverineLimits::default(),
        Limits::default(),
    )
    .unwrap();
    let mp_req = Envelope::with_identity(
        Uuid::new_v4(),
        fixed_utc_timestamp(),
        &MemoryPackNameMessage {
            name: Some(SAMPLE_NOTE.to_owned()),
        },
    )
    .unwrap();
    assert!(
        unapproved
            .encode_binary_single(
                &mp_req,
                &WolverineMetadata::default(),
                Some("binary/memorypack")
            )
            .is_err()
    );

    // C5 Protobuf refuses empty reads while encoding all-default to zero bytes.
    assert_eq!(
        BodyCodec::<TestProtobufMessage>::decode(&Protobuf, &[], Limits::default()),
        Err(SerializationError::Malformed)
    );

    // Load and byte-for-byte verify the live .NET 10 MemoryPack 1.21.3 camelCase bundle
    // ({ vectors(4), replies(8) }, SHA 1649a258) against raddle_serialization::wolverine::memorypack.
    const LIVE_MEMORYPACK_VECTORS_JSON: &[u8] = br#"{"vectors":[{"caseName":"non_ascii_emoji","value":"M\u00FCnchen \uD83C\uDF10","byteLength":22,"hex":"01f2ffffff0a0000004dc3bc6e6368656e20f09f8c90"},{"caseName":"empty_string","value":"","byteLength":5,"hex":"0100000000"},{"caseName":"null_value","value":null,"byteLength":5,"hex":"01ffffffff"},{"caseName":"ascii_sensor","value":"sensor-7","byteLength":17,"hex":"01f7ffffff0800000073656e736f722d37"}],"replies":[{"caseName":"non_ascii_emoji_accepted","name":"M\u00FCnchen \uD83C\uDF10","accepted":true,"byteLength":23,"hex":"02f2ffffff0a0000004dc3bc6e6368656e20f09f8c9001"},{"caseName":"non_ascii_emoji_rejected","name":"M\u00FCnchen \uD83C\uDF10","accepted":false,"byteLength":23,"hex":"02f2ffffff0a0000004dc3bc6e6368656e20f09f8c9000"},{"caseName":"empty_string_accepted","name":"","accepted":true,"byteLength":6,"hex":"020000000001"},{"caseName":"empty_string_rejected","name":"","accepted":false,"byteLength":6,"hex":"020000000000"},{"caseName":"null_value_accepted","name":null,"accepted":true,"byteLength":6,"hex":"02ffffffff01"},{"caseName":"null_value_rejected","name":null,"accepted":false,"byteLength":6,"hex":"02ffffffff00"},{"caseName":"ascii_sensor_accepted","name":"sensor-7","accepted":true,"byteLength":18,"hex":"02f7ffffff0800000073656e736f722d3701"},{"caseName":"ascii_sensor_rejected","name":"sensor-7","accepted":false,"byteLength":18,"hex":"02f7ffffff0800000073656e736f722d3700"}]}"#;
    let table = MemoryPackGoldenTable::from_vector_json(LIVE_MEMORYPACK_VECTORS_JSON).unwrap();
    assert!(table.is_approved());
    assert_eq!(table.request_vector_count(), 4);
    assert_eq!(table.reply_vector_count(), 8);

    // Mismatched golden vector bytes MUST fail verification loud & closed.
    let mut tampered = MemoryPackGoldenTable::unapproved();
    assert!(
        tampered
            .insert_request_vector(
                Some(SAMPLE_NOTE.to_owned()),
                vec![0x01, 0x0d, 0x00, 0x00, 0x00],
            )
            .is_err()
    );

    let binding = build_grpc_endpoint_binding(
        GrpcCodecProfile::All {
            newtonsoft: default_newtonsoft_policy().unwrap(),
            memorypack: Arc::new(table),
        },
        Arc::new(ReplyUriAllowlist::new()),
        WolverineLimits::default(),
        Limits::default(),
    )
    .unwrap();
    let ledger = GrpcWitnessLedger::new();
    let barrier = GrpcBarrier::new();
    let facade = WolverineTransportFacade::new(
        TENANT_A,
        Arc::clone(&binding),
        Arc::new(DefaultGrpcInteropHandler::new(
            ledger.clone(),
            barrier.clone(),
            "g1",
        )),
    );
    let telemetry = TelemetryInteropService::new(TENANT_A, ledger, barrier);
    let (endpoint, stop, task) = spawn_grpc(facade, telemetry).await;
    let mut client =
        WolverineGrpcClient::connect(&endpoint, Arc::clone(&binding), Some(TENANT_A.to_owned()))
            .await
            .unwrap();
    let meta = WolverineMetadata {
        tenant_id: Some(TENANT_A.to_owned()),
        ..WolverineMetadata::default()
    };

    // C2 Newtonsoft over G1 Call.
    let c2_env = Envelope::with_identity(
        Uuid::new_v4(),
        fixed_utc_timestamp(),
        &NewtonsoftReadingGraph::sample(),
    )
    .unwrap();
    let (WolverineGrpcCallReply::Typed(c2_resp), _, _) = client
        .call(&c2_env, &meta, Some("application/json"))
        .await
        .unwrap()
    else {
        panic!("expected C2 typed reply");
    };
    let c2_decoded: NewtonsoftReadingReceipt = c2_resp.envelope.decode().unwrap();
    assert!(c2_decoded.accepted && c2_decoded.shared_reference_observed);

    // C3 all three MessagePack shapes over G1 Call.
    let idx_env = Envelope::with_identity(
        Uuid::new_v4(),
        fixed_utc_timestamp(),
        &MessagePackIndexedName {
            name: SAMPLE_NOTE.to_owned(),
        },
    )
    .unwrap();
    let rec_env = Envelope::with_identity(
        Uuid::new_v4(),
        fixed_utc_timestamp(),
        &MessagePackRecordName {
            name: SAMPLE_NOTE.to_owned(),
        },
    )
    .unwrap();
    let map_env = Envelope::with_identity(
        Uuid::new_v4(),
        fixed_utc_timestamp(),
        &MessagePackMappedName {
            name: SAMPLE_NOTE.to_owned(),
        },
    )
    .unwrap();

    let (WolverineGrpcCallReply::Typed(r1), _, _) = client
        .call(&idx_env, &meta, Some("binary/messagepack"))
        .await
        .unwrap()
    else {
        panic!("expected C3 indexed typed reply");
    };
    let (WolverineGrpcCallReply::Typed(r2), _, _) = client
        .call(&rec_env, &meta, Some("binary/messagepack"))
        .await
        .unwrap()
    else {
        panic!("expected C3 record typed reply");
    };
    let (WolverineGrpcCallReply::Typed(r3), _, _) = client
        .call(&map_env, &meta, Some("binary/messagepack"))
        .await
        .unwrap()
    else {
        panic!("expected C3 map typed reply");
    };
    assert_eq!(
        r1.envelope
            .decode::<MessagePackIndexedReply>()
            .unwrap()
            .name,
        SAMPLE_NOTE
    );
    assert_eq!(
        r2.envelope.decode::<MessagePackRecordReply>().unwrap().name,
        SAMPLE_NOTE
    );
    assert_eq!(
        r3.envelope.decode::<MessagePackMappedReply>().unwrap().name,
        SAMPLE_NOTE
    );

    // C4 approved typed MemoryPack 1.21.3 over G1 Call (non-ASCII, empty, null, dynamic UTF-8).
    for candidate in [
        Some(SAMPLE_NOTE.to_owned()),
        Some(String::new()),
        None,
        Some("dynamic-tokio-🚀".to_owned()),
    ] {
        let req = Envelope::with_identity(
            Uuid::new_v4(),
            fixed_utc_timestamp(),
            &MemoryPackNameMessage {
                name: candidate.clone(),
            },
        )
        .unwrap();
        let (WolverineGrpcCallReply::Typed(c4_resp), _, _) = client
            .call(&req, &meta, Some("binary/memorypack"))
            .await
            .unwrap()
        else {
            panic!("expected C4 typed reply for {candidate:?}");
        };
        let decoded = c4_resp.envelope.decode::<MemoryPackNameReply>().unwrap();
        assert_eq!(decoded.name, candidate);
        assert!(decoded.accepted);
    }

    // C5 Google.Protobuf over G1 Call.
    let c5_env = Envelope::with_identity(
        Uuid::new_v4(),
        fixed_utc_timestamp(),
        &TestProtobufMessage {
            name: SAMPLE_NOTE.to_owned(),
        },
    )
    .unwrap();
    let (WolverineGrpcCallReply::Typed(c5_resp), _, _) = client
        .call(&c5_env, &meta, Some("binary/protobuf"))
        .await
        .unwrap()
    else {
        panic!("expected C5 typed reply");
    };
    let c5_decoded: TestProtobufReply = c5_resp.envelope.decode().unwrap();
    assert_eq!(c5_decoded.name, SAMPLE_NOTE);
    assert!(c5_decoded.accepted);

    let _ = stop.send(());
    task.await.unwrap();
}
