//! Offline feature-gated tests for opt-in Wolverine V6.62.0 HTTP (H1/H2/H3/HTTP-DURABLE),
//! SignalR (S1/S2), and body-codec (C1–C5) adapters.
#![cfg(feature = "wolverine-interop")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use raddle::wire::Envelope;
use raddle_axum::wolverine_interop::codecs::{
    InteropCodecProfile, MemoryPackGoldenTable, build_endpoint_binding,
    decode_protobuf_message_with_unknowns, default_newtonsoft_policy, encode_newtonsoft_graph,
};
use raddle_axum::wolverine_interop::contracts::{
    ALLOWED_NEWTONSOFT_NOTE_TYPE, FAILURE_ERROR_TOKEN, MISSING_SENSOR, MemoryPackNameMessage,
    MemoryPackNameReply, MessagePackIndexedName, MessagePackIndexedReply, MessagePackMappedName,
    MessagePackMappedReply, MessagePackRecordName, MessagePackRecordReply, NewtonsoftReadingGraph,
    NewtonsoftReadingReceipt, PutReading, PutReadingAckOnly, PutReadingFail, ReadingReceipt,
    ReadingV0Control, SAMPLE_NOTE, SAMPLE_REQUEST_DOTNET_GUID_BYTES, SAMPLE_REQUEST_ID,
    SAMPLE_SECONDARY_REQUEST_ID, SAMPLE_SENSOR, SAMPLE_SEQUENCE, SIGNALR_DEFAULT_OP,
    SIGNALR_NAMED_OP, SignalREventA, SignalREventB, SignalRNamedNotice, TENANT_A, TENANT_B,
    TestProtobufMessage, TestProtobufReply, fixed_utc_timestamp,
};
use raddle_axum::wolverine_interop::http::{
    H1_OPTIONAL_READINGS_PATH, H1_READINGS_PATH, H1InteropClient, H1InteropConfig,
    H2NewtonsoftClient, H2NewtonsoftConfig, h1_router, h2_newtonsoft_router,
    unselected_native_sibling_router,
};
use raddle_axum::wolverine_interop::signalr::{
    DefaultInteropSignalRHandler, InboundSignalRDelivery, JOIN_GROUP_METHOD, LEAVE_GROUP_METHOD,
    SignalRAudience, WolverineSignalRClientEndpoint, WolverineSignalRHub,
};
use raddle_axum::wolverine_interop::transport::{
    CLOUDEVENTS_BATCH_MEDIA, WOLVERINE_INVOKE_PATH, WolverineHttpClient, WolverineInvokeReply,
    WolverineTransportConfig, wolverine_transport_router,
};
use raddle_axum::wolverine_interop::{InteropBarrier, InteropError, InteropWitnessLedger};
use raddle_serialization::wolverine::binary::{
    self, WOLVERINE_BINARY_BATCH_MEDIA, WOLVERINE_BINARY_SINGLE_MEDIA,
};
use raddle_serialization::wolverine::identity::to_dotnet_guid_bytes;
use raddle_serialization::wolverine::{ReplyUriAllowlist, WolverineLimits, WolverineMetadata};
use raddle_serialization::{BodyCodec, Error as SerializationError, Limits};
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use uuid::Uuid;

async fn spawn_router(app: Router) -> (String, oneshot::Sender<()>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = rx.await;
            })
            .await;
    });
    (format!("http://{addr}"), tx, handle)
}

#[tokio::test]
async fn h1_strict_json_guards_missing_optional_cancel_and_sibling_isolation() {
    let config = H1InteropConfig::new(TENANT_A);
    let ledger = config.ledger.clone();
    let barrier = config.barrier.clone();
    let app = h1_router(config).merge(unselected_native_sibling_router());
    let (base, stop, task) = spawn_router(app).await;

    let client = H1InteropClient::new(&base, TENANT_A).unwrap();

    // Positive round-trip with non-ASCII UTF-8 note.
    let (receipt, _, _) = client
        .post_reading(&PutReading::sample(), &SAMPLE_REQUEST_ID.to_string())
        .await
        .unwrap();
    assert_eq!(
        receipt,
        ReadingReceipt {
            sensor: SAMPLE_SENSOR.to_owned(),
            sequence: SAMPLE_SEQUENCE,
            accepted: true,
        }
    );
    assert_eq!(ledger.effect_count(), 1);

    // Null/missing result -> 404 with zero body.
    let missing = PutReading {
        sensor: MISSING_SENSOR.to_owned(),
        sequence: 1,
        note: None,
    };
    let missing_resp = client
        .send_raw(
            H1_READINGS_PATH,
            serde_json::to_vec(&missing).unwrap(),
            Some("application/json"),
            Some("application/json"),
            Some(TENANT_A),
            Some(&Uuid::new_v4().to_string()),
        )
        .await
        .unwrap();
    assert_eq!(missing_resp.status, 404);
    assert!(missing_resp.body.is_empty());

    // Optional empty body succeeds on separate route; required route rejects empty body (400).
    let opt = client
        .post_optional(None, &Uuid::new_v4().to_string())
        .await
        .unwrap();
    assert_eq!(opt.sensor, "optional-empty");
    assert!(opt.accepted);

    let empty_req = client
        .send_raw(
            H1_READINGS_PATH,
            Vec::new(),
            Some("application/json"),
            Some("application/json"),
            Some(TENANT_A),
            Some(&Uuid::new_v4().to_string()),
        )
        .await
        .unwrap();
    assert_eq!(empty_req.status, 400);

    // Unsupported Content-Type (415), incompatible Accept (406), malformed JSON (400), opposite tenant (403).
    let bad_ct = client
        .send_raw(
            H1_READINGS_PATH,
            b"plain".to_vec(),
            Some("text/plain"),
            Some("application/json"),
            Some(TENANT_A),
            Some(&Uuid::new_v4().to_string()),
        )
        .await
        .unwrap();
    assert_eq!(bad_ct.status, 415);

    let bad_accept = client
        .send_raw(
            H1_READINGS_PATH,
            serde_json::to_vec(&PutReading::sample()).unwrap(),
            Some("application/json"),
            Some("application/xml"),
            Some(TENANT_A),
            Some(&Uuid::new_v4().to_string()),
        )
        .await
        .unwrap();
    assert_eq!(bad_accept.status, 406);

    let malformed = client
        .send_raw(
            H1_READINGS_PATH,
            b"{not-json".to_vec(),
            Some("application/json"),
            Some("application/json"),
            Some(TENANT_A),
            Some(&Uuid::new_v4().to_string()),
        )
        .await
        .unwrap();
    assert_eq!(malformed.status, 400);

    let wrong_tenant = client
        .send_raw(
            H1_READINGS_PATH,
            serde_json::to_vec(&PutReading::sample()).unwrap(),
            Some("application/json"),
            Some("application/json"),
            Some(TENANT_B),
            Some(&Uuid::new_v4().to_string()),
        )
        .await
        .unwrap();
    assert_eq!(wrong_tenant.status, 403);

    // Optional route with non-empty non-JSON body still gets 415.
    let opt_bad_ct = client
        .send_raw(
            H1_OPTIONAL_READINGS_PATH,
            b"hello".to_vec(),
            Some("text/plain"),
            Some("application/json"),
            Some(TENANT_A),
            Some(&Uuid::new_v4().to_string()),
        )
        .await
        .unwrap();
    assert_eq!(opt_bad_ct.status, 415);

    // Native sibling route remains unaffected by H1 media/tenant guards.
    let sibling = client
        .send_raw(
            "/native/sibling",
            b"raw-bytes".to_vec(),
            Some("text/plain"),
            None,
            None,
            None,
        )
        .await
        .unwrap();
    assert_eq!(sibling.status, 200);
    assert_eq!(sibling.body, b"raw-bytes");

    // Pre-effect barrier cancellation records zero effect and increments cancelled count.
    let effects_before_cancel = ledger.effect_count();
    barrier.arm("gated-sensor");
    let cancel_client = client.clone();
    let inflight = tokio::spawn(async move {
        cancel_client
            .post_reading(
                &PutReading {
                    sensor: "gated-sensor".to_owned(),
                    sequence: 99,
                    note: None,
                },
                &Uuid::new_v4().to_string(),
            )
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
    assert_eq!(ledger.effect_count(), effects_before_cancel);

    // Post-negative recovery request succeeds.
    let (recovery, _, _) = client
        .post_reading(
            &PutReading {
                sensor: SAMPLE_SENSOR.to_owned(),
                sequence: SAMPLE_SEQUENCE + 1,
                note: Some(SAMPLE_NOTE.to_owned()),
            },
            &SAMPLE_SECONDARY_REQUEST_ID.to_string(),
        )
        .await
        .unwrap();
    assert_eq!(recovery.sequence, SAMPLE_SEQUENCE + 1);
    assert!(recovery.accepted);

    let _ = stop.send(());
    task.await.unwrap();
}

#[tokio::test]
async fn h2_isolated_newtonsoft_graph_allowlist_and_ref_identity() {
    let config = H2NewtonsoftConfig::new(TENANT_A).unwrap();
    let ledger = config.ledger.clone();
    let (base, stop, task) = spawn_router(h2_newtonsoft_router(config)).await;

    let client = H2NewtonsoftClient::new(&base, TENANT_A).unwrap();
    let (receipt, wire_req, wire_resp) = client
        .post_graph(
            &NewtonsoftReadingGraph::sample(),
            &SAMPLE_REQUEST_ID.to_string(),
        )
        .await
        .unwrap();
    assert!(receipt.accepted);
    assert!(receipt.shared_reference_observed);
    assert_eq!(receipt.primary.text, SAMPLE_NOTE);
    assert_eq!(receipt.primary, receipt.mirror);

    let req_str = std::str::from_utf8(&wire_req).unwrap();
    let resp_str = std::str::from_utf8(&wire_resp).unwrap();
    for text in [req_str, resp_str] {
        assert!(text.contains(ALLOWED_NEWTONSOFT_NOTE_TYPE));
        assert!(text.contains("\"$id\":"));
        assert!(text.contains("\"$ref\":"));
        assert!(
            text.find("\"Primary\":").unwrap() < text.find("\"Mirror\":").unwrap(),
            "Newtonsoft single-pass reader requires Primary ($id) before Mirror ($ref): {text}"
        );
    }
    assert_eq!(ledger.effect_count(), 1);

    // Null / missing sensor -> 404 zero body.
    let mut missing = NewtonsoftReadingGraph::sample();
    missing.sensor = MISSING_SENSOR.to_owned();
    let missing_bytes = encode_newtonsoft_graph(&missing, Limits::default()).unwrap();
    let missing_resp = client
        .send_raw(
            missing_bytes,
            Some("application/json"),
            Some("application/json"),
            Some(TENANT_A),
            Some(&Uuid::new_v4().to_string()),
        )
        .await
        .unwrap();
    assert_eq!(missing_resp.status, 404);
    assert!(missing_resp.body.is_empty());

    // Disallowed $type, dangling $ref, duplicate $id, and unshared Mirror all fail 400 with zero effect.
    let bad_payloads = [
        br#"{"$id":"1","Sensor":"sensor-7","Sequence":42,"Primary":{"$id":"2","$type":"System.Diagnostics.Process, System","Label":"x","Text":"bad"},"Mirror":{"$ref":"2"}}"#.as_slice(),
        br#"{"$id":"1","Sensor":"sensor-7","Sequence":42,"Primary":{"$id":"2","$type":"Interop.Note, Phase2.Contracts","Label":"x","Text":"ok"},"Mirror":{"$ref":"99"}}"#.as_slice(),
        br#"{"$id":"1","Sensor":"sensor-7","Sequence":42,"Primary":{"$id":"1","$type":"Interop.Note, Phase2.Contracts","Label":"x","Text":"dup"},"Mirror":{"$ref":"1"}}"#.as_slice(),
        br#"{"$id":"1","Sensor":"sensor-7","Sequence":42,"Primary":{"$id":"2","$type":"Interop.Note, Phase2.Contracts","Label":"x","Text":"a"},"Mirror":{"$id":"3","$type":"Interop.Note, Phase2.Contracts","Label":"x","Text":"a"}}"#.as_slice(),
    ];
    for payload in bad_payloads {
        let resp = client
            .send_raw(
                payload.to_vec(),
                Some("application/json"),
                Some("application/json"),
                Some(TENANT_A),
                Some(&Uuid::new_v4().to_string()),
            )
            .await
            .unwrap();
        assert_eq!(resp.status, 400);
    }
    assert_eq!(ledger.effect_count(), 1);

    // Opposite tenant -> 403.
    let wrong_tenant = client
        .send_raw(
            wire_req,
            Some("application/json"),
            Some("application/json"),
            Some(TENANT_B),
            Some(&Uuid::new_v4().to_string()),
        )
        .await
        .unwrap();
    assert_eq!(wrong_tenant.status, 403);
    assert_eq!(ledger.effect_count(), 1);

    let _ = stop.send(());
    task.await.unwrap();
}

#[tokio::test]
async fn h3_stock_inline_replies_preserve_typed_outcomes() {
    check_h3_invoke(true).await;
}

#[tokio::test]
async fn h3_and_http_durable_binary_invoke_batch_retry_cloudevents_and_negatives() {
    check_h3_invoke(false).await;
}

async fn check_h3_invoke(stock: bool) {
    assert_eq!(
        to_dotnet_guid_bytes(SAMPLE_REQUEST_ID),
        SAMPLE_REQUEST_DOTNET_GUID_BYTES
    );

    let binding = build_endpoint_binding(
        InteropCodecProfile::StandardJson,
        Arc::new(ReplyUriAllowlist::new()),
        WolverineLimits::default(),
        Limits::default(),
    )
    .unwrap();
    let binding = if stock {
        Arc::new(
            Arc::into_inner(binding)
                .unwrap()
                .with_stock_inline_replies(),
        )
    } else {
        binding
    };
    let ledger = InteropWitnessLedger::new();
    let barrier = InteropBarrier::new();
    let (config, store) = WolverineTransportConfig::with_default_interop(
        TENANT_A,
        "http-durable",
        Arc::clone(&binding),
        ledger.clone(),
        barrier,
    )
    .unwrap();
    let (base, stop, task) = spawn_router(wolverine_transport_router(config)).await;
    let client = WolverineHttpClient::new(&base, Arc::clone(&binding)).unwrap();

    // 1. Inline binary invoke -> typed ReadingReceipt with correlated conversation_id.
    let req_env = Envelope::with_identity(
        SAMPLE_REQUEST_ID,
        fixed_utc_timestamp(),
        &PutReading::sample(),
    )
    .unwrap();
    let req_meta = WolverineMetadata {
        tenant_id: Some(TENANT_A.to_owned()),
        correlation_id: Some("corr-h3-1".to_owned()),
        reply_requested: Some("interop.reading-receipt.V1".to_owned()),
        ..WolverineMetadata::default()
    };
    let foreign = WolverineMetadata {
        tenant_id: Some(TENANT_B.into()),
        ..req_meta.clone()
    };
    assert!(matches!(
        client.invoke_binary(&req_env, &foreign, None).await,
        Err(InteropError::UnexpectedStatus(403))
    ));
    assert_eq!(ledger.effect_count(), 0);
    let (reply, _, raw_reply) = client
        .invoke_binary(&req_env, &req_meta, Some("application/json"))
        .await
        .unwrap();
    match reply {
        WolverineInvokeReply::Typed(env) => {
            let receipt: ReadingReceipt = env.envelope.decode().unwrap();
            assert_eq!(receipt.sensor, SAMPLE_SENSOR);
            assert_eq!(receipt.sequence, SAMPLE_SEQUENCE);
            assert!(receipt.accepted);
            assert_eq!(env.metadata.conversation_id, Some(SAMPLE_REQUEST_ID));
            assert_eq!(env.metadata.correlation_id.as_deref(), Some("corr-h3-1"));
            assert_eq!(env.metadata.tenant_id.as_deref(), stock.then_some(TENANT_A));
            assert_eq!(env.metadata.is_response, !stock);
            let raw = binary::decode_single(&raw_reply, binding.limits().binary).unwrap();
            let header = |name: &str| {
                raw.headers
                    .iter()
                    .find(|(k, _)| k == name)
                    .map(|(_, v)| v.as_str())
            };
            assert_eq!(header("is-response"), (!stock).then_some("True"));
            assert_eq!(
                header("accepted-content-types"),
                stock.then_some("application/json")
            );
        }
        other => panic!("expected typed reply, got {other:?}"),
    }

    assert_eq!(ledger.effect_count(), 1);
    if stock {
        // A zero-length value on the wire is not the same as omitting the field.
        let request = Envelope::encode(&PutReading::sample()).unwrap();
        let limits = binding.limits().binary;
        let bytes = binding
            .encode_binary_single(&request, &req_meta, None)
            .unwrap();
        let mut raw = binary::decode_single(&bytes, limits).unwrap();
        raw.headers
            .push(("accepted-content-types".into(), String::new()));
        let (status, bytes) = client
            .post_raw(
                WOLVERINE_INVOKE_PATH,
                Some(WOLVERINE_BINARY_SINGLE_MEDIA),
                binary::encode_single(&raw, limits).unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(status, 200);
        let reply = binary::decode_single(&bytes, limits).unwrap();
        assert!(
            reply
                .headers
                .iter()
                .any(|(k, v)| k == "accepted-content-types" && v.is_empty())
        );
        assert_eq!(ledger.effect_count(), 2);
    }

    // 2. Declared no-reply ack-only -> HTTP 200 empty body.
    let ack_env = Envelope::with_identity(
        Uuid::new_v4(),
        fixed_utc_timestamp(),
        &PutReadingAckOnly {
            sensor: SAMPLE_SENSOR.to_owned(),
            sequence: 43,
            note: Some(SAMPLE_NOTE.to_owned()),
        },
    )
    .unwrap();
    let ack_meta = WolverineMetadata {
        tenant_id: Some(TENANT_A.to_owned()),
        ..WolverineMetadata::default()
    };
    let (ack_reply, _, raw_ack_resp) = client
        .invoke_binary(&ack_env, &ack_meta, Some("application/json"))
        .await
        .unwrap();
    assert!(matches!(ack_reply, WolverineInvokeReply::EmptyAck));
    assert!(raw_ack_resp.is_empty());

    // 3. Controlled failure -> HTTP 500 with FailureAcknowledgement mixed-endian request_id + token.
    let fail_id = SAMPLE_REQUEST_ID;
    let fail_env = Envelope::with_identity(
        fail_id,
        fixed_utc_timestamp(),
        &PutReadingFail {
            sensor: SAMPLE_SENSOR.to_owned(),
            sequence: 44,
            token: FAILURE_ERROR_TOKEN.to_owned(),
        },
    )
    .unwrap();
    let (fail_reply, _, _) = client
        .invoke_binary(&fail_env, &ack_meta, Some("application/json"))
        .await
        .unwrap();
    match fail_reply {
        WolverineInvokeReply::FailureAck { metadata, ack } => {
            assert_eq!(ack.request_id, fail_id);
            assert_eq!(ack.message, FAILURE_ERROR_TOKEN);
            assert_eq!(metadata.conversation_id, Some(fail_id));
            assert!(metadata.is_response);
            assert!(metadata.tenant_id.is_none());
        }
        other => panic!("expected FailureAck, got {other:?}"),
    }

    if stock {
        let _ = stop.send(());
        task.await.unwrap();
        return;
    }

    // 4. Durable batch partial failure -> 503; reliable sender retries SAME IDs -> 200 & deduplicated once.
    let id1 = Uuid::new_v4();
    let id2 = Uuid::new_v4();
    let b1 = Envelope::with_identity(
        id1,
        fixed_utc_timestamp(),
        &ReadingV0Control {
            sensor: SAMPLE_SENSOR.to_owned(),
            sequence: 100,
        },
    )
    .unwrap();
    let b2 = Envelope::with_identity(
        id2,
        fixed_utc_timestamp(),
        &ReadingV0Control {
            sensor: SAMPLE_SENSOR.to_owned(),
            sequence: 101,
        },
    )
    .unwrap();
    let batch_meta = WolverineMetadata {
        tenant_id: Some(TENANT_A.to_owned()),
        ..WolverineMetadata::default()
    };

    store.arm_partial_failure_after_first(1);
    let err = client
        .send_batch(
            "interop",
            &[(&b1, &batch_meta), (&b2, &batch_meta)],
            Some("application/json"),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, InteropError::RetryableUnavailable));
    assert_eq!(store.stored_ids(), vec![id1]);

    // Retry with identical original IDs succeeds and effects each ID exactly once.
    client
        .send_batch(
            "interop",
            &[(&b1, &batch_meta), (&b2, &batch_meta)],
            Some("application/json"),
        )
        .await
        .unwrap();
    assert_eq!(store.stored_ids(), vec![id1, id2]);

    // 5. Structured CloudEvents single invoke control succeeds (200).
    let ce_env = Envelope::with_identity(
        SAMPLE_SECONDARY_REQUEST_ID,
        fixed_utc_timestamp(),
        &PutReading {
            sensor: SAMPLE_SENSOR.to_owned(),
            sequence: 45,
            note: Some(SAMPLE_NOTE.to_owned()),
        },
    )
    .unwrap();
    let (ce_status, _, _) = client
        .invoke_cloudevent(&ce_env, &batch_meta)
        .await
        .unwrap();
    assert_eq!(ce_status, 200);

    // 6. Negatives: cloudevents-batch+json on batch -> 415, RDSB1 on invoke -> 415, truncated -> 400.
    let (ce_batch_status, _) = client
        .post_raw(
            "/_wolverine/batch/interop",
            Some(CLOUDEVENTS_BATCH_MEDIA),
            b"[]".to_vec(),
        )
        .await
        .unwrap();
    assert_eq!(ce_batch_status, 415);

    let (rdsb1_status, _) = client
        .post_raw(
            WOLVERINE_INVOKE_PATH,
            Some("application/vnd.raddle.envelope+json"),
            b"RDSB\x01".to_vec(),
        )
        .await
        .unwrap();
    assert_eq!(rdsb1_status, 415);

    let (truncated_status, _) = client
        .post_raw(
            WOLVERINE_INVOKE_PATH,
            Some(WOLVERINE_BINARY_SINGLE_MEDIA),
            vec![0x01, 0x02, 0x03],
        )
        .await
        .unwrap();
    assert_eq!(truncated_status, 400);

    let (truncated_batch, _) = client
        .post_raw(
            "/_wolverine/batch/interop",
            Some(WOLVERINE_BINARY_BATCH_MEDIA),
            vec![0x01, 0x00, 0x00, 0x00],
        )
        .await
        .unwrap();
    assert_eq!(truncated_batch, 400);

    let _ = stop.send(());
    task.await.unwrap();
}

#[tokio::test]
async fn codecs_c1_through_c5_over_h3_invoke_and_memorypack_fail_closed_gate() {
    // Unapproved C4 MemoryPack table MUST fail closed without guessing header bytes or JSON fallback.
    let unapproved_binding = build_endpoint_binding(
        InteropCodecProfile::MemoryPack(Arc::new(MemoryPackGoldenTable::unapproved())),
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
        unapproved_binding
            .encode_binary_single(
                &mp_req,
                &WolverineMetadata::default(),
                Some("binary/memorypack")
            )
            .is_err()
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
                vec![0x01, 0x0d, 0x00, 0x00, 0x00]
            )
            .is_err()
    );

    let binding = build_endpoint_binding(
        InteropCodecProfile::All {
            newtonsoft: default_newtonsoft_policy().unwrap(),
            memorypack: Arc::new(table),
        },
        Arc::new(ReplyUriAllowlist::new()),
        WolverineLimits::default(),
        Limits::default(),
    )
    .unwrap();
    let ledger = InteropWitnessLedger::new();
    let barrier = InteropBarrier::new();
    let (config, _store) = WolverineTransportConfig::with_default_interop(
        TENANT_A,
        "codecs",
        Arc::clone(&binding),
        ledger,
        barrier,
    )
    .unwrap();
    let (base, stop, task) = spawn_router(wolverine_transport_router(config)).await;
    let client = WolverineHttpClient::new(&base, Arc::clone(&binding)).unwrap();
    let meta = WolverineMetadata {
        tenant_id: Some(TENANT_A.to_owned()),
        ..WolverineMetadata::default()
    };

    // C2: Messaging Newtonsoft shared-reference graph over H3 invoke.
    let c2_env = Envelope::with_identity(
        Uuid::new_v4(),
        fixed_utc_timestamp(),
        &NewtonsoftReadingGraph::sample(),
    )
    .unwrap();
    let (c2_reply, _, _) = client
        .invoke_binary(&c2_env, &meta, Some("application/json"))
        .await
        .unwrap();
    match c2_reply {
        WolverineInvokeReply::Typed(env) => {
            let receipt: NewtonsoftReadingReceipt = env.envelope.decode().unwrap();
            assert!(receipt.accepted && receipt.shared_reference_observed);
            assert_eq!(receipt.primary.text, SAMPLE_NOTE);
        }
        other => panic!("unexpected C2 reply: {other:?}"),
    }

    // C3: All three distinct MessagePack aliases (indexed, record, map).
    let c3_idx = Envelope::with_identity(
        Uuid::new_v4(),
        fixed_utc_timestamp(),
        &MessagePackIndexedName {
            name: SAMPLE_NOTE.to_owned(),
        },
    )
    .unwrap();
    let (c3_idx_reply, _, _) = client
        .invoke_binary(&c3_idx, &meta, Some("binary/messagepack"))
        .await
        .unwrap();
    match c3_idx_reply {
        WolverineInvokeReply::Typed(env) => {
            let reply: MessagePackIndexedReply = env.envelope.decode().unwrap();
            assert_eq!(reply.name, SAMPLE_NOTE);
            assert!(reply.accepted);
        }
        other => panic!("unexpected C3 indexed reply: {other:?}"),
    }

    let c3_rec = Envelope::with_identity(
        Uuid::new_v4(),
        fixed_utc_timestamp(),
        &MessagePackRecordName {
            name: SAMPLE_NOTE.to_owned(),
        },
    )
    .unwrap();
    let (c3_rec_reply, _, _) = client
        .invoke_binary(&c3_rec, &meta, Some("binary/messagepack"))
        .await
        .unwrap();
    match c3_rec_reply {
        WolverineInvokeReply::Typed(env) => {
            let reply: MessagePackRecordReply = env.envelope.decode().unwrap();
            assert_eq!(reply.name, SAMPLE_NOTE);
            assert!(reply.accepted);
        }
        other => panic!("unexpected C3 record reply: {other:?}"),
    }

    let c3_map = Envelope::with_identity(
        Uuid::new_v4(),
        fixed_utc_timestamp(),
        &MessagePackMappedName {
            name: SAMPLE_NOTE.to_owned(),
        },
    )
    .unwrap();
    let (c3_map_reply, _, _) = client
        .invoke_binary(&c3_map, &meta, Some("binary/messagepack"))
        .await
        .unwrap();
    match c3_map_reply {
        WolverineInvokeReply::Typed(env) => {
            let reply: MessagePackMappedReply = env.envelope.decode().unwrap();
            assert_eq!(reply.name, SAMPLE_NOTE);
            assert!(reply.accepted);
        }
        other => panic!("unexpected C3 map reply: {other:?}"),
    }

    // C4: Approved typed MemoryPack 1.21.3 round-trip across non-ASCII, empty, null, and dynamic UTF-8.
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
        let (c4_reply, _, _) = client
            .invoke_binary(&req, &meta, Some("binary/memorypack"))
            .await
            .unwrap();
        match c4_reply {
            WolverineInvokeReply::Typed(env) => {
                let reply: MemoryPackNameReply = env.envelope.decode().unwrap();
                assert_eq!(reply.name, candidate);
                assert!(reply.accepted);
            }
            other => panic!("unexpected C4 reply for {candidate:?}: {other:?}"),
        }
    }

    // C5: Protobuf body round-trip + empty-read refusal + unknown-field preservation.
    let c5_env = Envelope::with_identity(
        Uuid::new_v4(),
        fixed_utc_timestamp(),
        &TestProtobufMessage {
            name: SAMPLE_NOTE.to_owned(),
        },
    )
    .unwrap();
    let (c5_reply, _, _) = client
        .invoke_binary(&c5_env, &meta, Some("binary/protobuf"))
        .await
        .unwrap();
    match c5_reply {
        WolverineInvokeReply::Typed(env) => {
            let reply: TestProtobufReply = env.envelope.decode().unwrap();
            assert_eq!(reply.name, SAMPLE_NOTE);
            assert!(reply.accepted);
        }
        other => panic!("unexpected C5 reply: {other:?}"),
    }

    // Verify C5 read/write asymmetry: empty read refused, unknown field skipped cleanly.
    let codec = raddle_axum::wolverine_interop::codecs::TestProtobufMessageCodec;
    assert_eq!(
        codec.decode(&[], Limits::default()),
        Err(SerializationError::Malformed)
    );
    let mut with_unknown = codec
        .encode(
            &TestProtobufMessage {
                name: SAMPLE_NOTE.to_owned(),
            },
            Limits::default(),
        )
        .unwrap();
    // Append unknown varint field 99 = 7 -> key (99 << 3) | 0 = 792 = [0x98, 0x06], value 0x07.
    with_unknown.extend_from_slice(&[0x98, 0x06, 0x07]);
    let (decoded, unknown_bytes) =
        decode_protobuf_message_with_unknowns(&with_unknown, Limits::default()).unwrap();
    assert_eq!(decoded.name, SAMPLE_NOTE);
    assert_eq!(unknown_bytes, vec![0x98, 0x06, 0x07]);

    let _ = stop.send(());
    task.await.unwrap();
}

#[tokio::test]
async fn signalr_s1_caller_only_reply_negatives_and_s2_single_named_coalesced_and_reconnect() {
    let binding = build_endpoint_binding(
        InteropCodecProfile::StandardJson,
        Arc::new(ReplyUriAllowlist::new()),
        WolverineLimits::default(),
        Limits::default(),
    )
    .unwrap();
    let ledger = InteropWitnessLedger::new();
    let barrier = InteropBarrier::new();
    let handler = Arc::new(DefaultInteropSignalRHandler::new(ledger.clone(), barrier));
    let hub =
        WolverineSignalRHub::new(TENANT_A, Arc::clone(&binding), "phase2://rust-hub", handler)
            .unwrap();
    let app = Router::new().nest("/messages", hub.router());
    let (base, stop, task) = spawn_router(app).await;
    let hub_url = format!("{base}/messages");

    // Wrong tenant rejected before upgrade.
    let bad_endpoint = WolverineSignalRClientEndpoint::new(
        &hub_url,
        TENANT_B,
        Arc::clone(&binding),
        "phase2://bad-client",
    )
    .unwrap();
    assert!(bad_endpoint.connect().await.is_err());

    let token_calls = Arc::new(AtomicUsize::new(0));
    let token_calls_clone = Arc::clone(&token_calls);
    let caller_endpoint = WolverineSignalRClientEndpoint::new(
        &hub_url,
        TENANT_A,
        Arc::clone(&binding),
        "phase2://caller",
    )
    .unwrap()
    .allow_named_operation(SIGNALR_NAMED_OP)
    .unwrap()
    .with_token_provider(move || {
        let count = token_calls_clone.fetch_add(1, Ordering::SeqCst) + 1;
        async move { Ok(Some(format!("token-{count}"))) }
    });

    let observer_endpoint = WolverineSignalRClientEndpoint::new(
        &hub_url,
        TENANT_A,
        Arc::clone(&binding),
        "phase2://observer",
    )
    .unwrap();

    let mut caller = caller_endpoint.connect().await.unwrap();
    let mut observer = observer_endpoint.connect().await.unwrap();
    assert_eq!(token_calls.load(Ordering::SeqCst), 1);

    // S1 negative: JSON object argument (instead of string) refused with zero business effect.
    assert!(
        caller
            .invoke_raw(SIGNALR_DEFAULT_OP, vec![json!({"specversion": "1.0"})])
            .await
            .is_err()
    );
    assert_eq!(ledger.effect_count(), 0);

    // S1 negative: spoofed tenantid inside CloudEvent refused with zero effect.
    let spoof_env =
        Envelope::with_identity(Uuid::new_v4(), fixed_utc_timestamp(), &PutReading::sample())
            .unwrap();
    let spoof_meta = WolverineMetadata {
        tenant_id: Some(TENANT_B.to_owned()),
        ..WolverineMetadata::default()
    };
    assert!(
        caller
            .invoke_receive_message(&spoof_env, &spoof_meta)
            .await
            .is_err()
    );
    assert_eq!(ledger.effect_count(), 0);

    // S1 positive: valid invocation succeeds on same usable connection and sends caller-only reply.
    let valid_env = Envelope::with_identity(
        SAMPLE_REQUEST_ID,
        fixed_utc_timestamp(),
        &PutReading::sample(),
    )
    .unwrap();
    let valid_meta = WolverineMetadata {
        tenant_id: Some(TENANT_A.to_owned()),
        correlation_id: Some("corr-s1".to_owned()),
        ..WolverineMetadata::default()
    };
    caller
        .invoke_receive_message(&valid_env, &valid_meta)
        .await
        .unwrap();
    assert_eq!(ledger.effect_count(), 1);

    match caller.receive_next(Duration::from_secs(2)).await.unwrap() {
        InboundSignalRDelivery::Single {
            operation,
            envelope,
        } => {
            assert_eq!(operation, SIGNALR_DEFAULT_OP);
            let receipt: ReadingReceipt = envelope.envelope.decode().unwrap();
            assert_eq!(receipt.sensor, SAMPLE_SENSOR);
            assert!(receipt.accepted);
        }
        other => panic!("expected caller-only Single reply, got {other:?}"),
    }
    // Observer MUST NOT see caller-only reply.
    assert!(matches!(
        observer.receive_next(Duration::from_millis(120)).await,
        Err(InteropError::TimedOut)
    ));

    // S2 group enrollment + single-named + coalesced-two + coalescing-enabled-singleton.
    caller
        .invoke_raw(JOIN_GROUP_METHOD, vec![json!("group-alpha")])
        .await
        .unwrap();

    let named_env = Envelope::with_identity(
        Uuid::new_v4(),
        fixed_utc_timestamp(),
        &SignalRNamedNotice {
            sensor: SAMPLE_SENSOR.to_owned(),
            sequence: 77,
            note: Some(SAMPLE_NOTE.to_owned()),
        },
    )
    .unwrap();
    let pub_meta = WolverineMetadata {
        tenant_id: Some(TENANT_A.to_owned()),
        ..WolverineMetadata::default()
    };
    hub.publish_single(
        &SignalRAudience::Group("group-alpha".to_owned()),
        SIGNALR_NAMED_OP,
        &named_env,
        &pub_meta,
    )
    .unwrap();
    match caller.receive_next(Duration::from_secs(2)).await.unwrap() {
        InboundSignalRDelivery::Single {
            operation,
            envelope,
        } => {
            assert_eq!(operation, SIGNALR_NAMED_OP);
            let notice: SignalRNamedNotice = envelope.envelope.decode().unwrap();
            assert_eq!(notice.sequence, 77);
        }
        other => panic!("expected single-named delivery, got {other:?}"),
    }
    // Observer not in group-alpha must not see group publication.
    assert!(matches!(
        observer.receive_next(Duration::from_millis(120)).await,
        Err(InteropError::TimedOut)
    ));

    // Coalesced-two -> single ReceiveCoalescedMessages invocation preserving arrival order.
    let evt_a = Envelope::with_identity(
        Uuid::new_v4(),
        fixed_utc_timestamp(),
        &SignalREventA {
            sensor: SAMPLE_SENSOR.to_owned(),
            sequence: 1,
            note: Some(SAMPLE_NOTE.to_owned()),
        },
    )
    .unwrap();
    let evt_b = Envelope::with_identity(
        Uuid::new_v4(),
        fixed_utc_timestamp(),
        &SignalREventB {
            sensor: SAMPLE_SENSOR.to_owned(),
            sequence: 2,
            note: Some(SAMPLE_NOTE.to_owned()),
        },
    )
    .unwrap();
    hub.publish_coalesced(
        &SignalRAudience::Group("group-alpha".to_owned()),
        SIGNALR_DEFAULT_OP,
        &[(&evt_a, &pub_meta), (&evt_b, &pub_meta)],
    )
    .unwrap();
    match caller.receive_next(Duration::from_secs(2)).await.unwrap() {
        InboundSignalRDelivery::Coalesced { items } => {
            assert_eq!(items.len(), 2);
            let a: SignalREventA = items[0].envelope.decode().unwrap();
            let b: SignalREventB = items[1].envelope.decode().unwrap();
            assert_eq!(a.sequence, 1);
            assert_eq!(b.sequence, 2);
        }
        other => panic!("expected Coalesced delivery, got {other:?}"),
    }

    // Coalescing-enabled singleton uses ordinary ReceiveMessage (NOT ReceiveCoalescedMessages).
    hub.publish_coalesced(
        &SignalRAudience::Group("group-alpha".to_owned()),
        SIGNALR_DEFAULT_OP,
        &[(&evt_a, &pub_meta)],
    )
    .unwrap();
    match caller.receive_next(Duration::from_secs(2)).await.unwrap() {
        InboundSignalRDelivery::Single { operation, .. } => {
            assert_eq!(operation, SIGNALR_DEFAULT_OP);
        }
        other => panic!("expected singleton Single delivery, got {other:?}"),
    }

    // Leave group + reconnect invokes token provider again and opens a fresh socket.
    caller
        .invoke_raw(LEAVE_GROUP_METHOD, vec![json!("group-alpha")])
        .await
        .unwrap();
    caller.reconnect().await.unwrap();
    assert_eq!(token_calls.load(Ordering::SeqCst), 2);

    caller.close().await.unwrap();
    observer.close().await.unwrap();
    let _ = stop.send(());
    task.await.unwrap();
}

#[test]
fn http_durable_postgres_connection_parser_and_schema_guard() {
    use raddle_axum::wolverine_interop::transport::{
        DEFAULT_RADDLE_HTTP_DURABLE_SCHEMA, normalize_postgres_connection_url,
        validate_postgres_schema_name,
    };

    // Exact Npgsql connection string generated by run-tier1-loopback.sh.
    let npgsql = "Host=127.0.0.1;Port=54321;Database=phase2_http_durable;Username=postgres";
    assert_eq!(
        normalize_postgres_connection_url(npgsql).unwrap(),
        "postgresql://postgres@127.0.0.1:54321/phase2_http_durable"
    );

    // Npgsql with password, SSL mode, and harmless extra keywords.
    let npgsql_full = "Server=127.0.0.1;Port=54322;Database=interop_db;User Id=raddle;Password=s@cr#t;Ssl Mode=Disable;Pooling=true";
    assert_eq!(
        normalize_postgres_connection_url(npgsql_full).unwrap(),
        "postgresql://raddle:s%40cr%23t@127.0.0.1:54322/interop_db?sslmode=disable"
    );

    // Standard libpq URI passes through cleanly.
    let libpq = "postgresql://postgres@127.0.0.1:54321/phase2_http_durable";
    assert_eq!(normalize_postgres_connection_url(libpq).unwrap(), libpq);

    // Malformed / incomplete connection strings are refused.
    for bad in [
        "",
        "Host=127.0.0.1;Port=54321",
        "Database=only_db",
        "Host=127.0.0.1;Port=0;Database=db",
        "Host=127.0.0.1;Port=notaport;Database=db",
        "postgresql://127.0.0.1/",
        "not-a-kv-pair",
    ] {
        assert!(matches!(
            normalize_postgres_connection_url(bad),
            Err(InteropError::Configuration)
        ));
    }

    // Schema identifier validation rejects unsafe/oversized SQL identifiers.
    assert!(validate_postgres_schema_name(DEFAULT_RADDLE_HTTP_DURABLE_SCHEMA).is_ok());
    assert!(validate_postgres_schema_name("raddle_store_1").is_ok());
    for bad_schema in [
        "",
        "1starts_with_digit",
        "has-hyphen",
        "raddle\"; DROP TABLE raddle_jobs;--",
        &"a".repeat(64),
    ] {
        assert!(matches!(
            validate_postgres_schema_name(bad_schema),
            Err(InteropError::Configuration)
        ));
    }
}
