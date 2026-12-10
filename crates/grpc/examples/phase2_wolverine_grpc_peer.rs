//! Bidirectional Phase 2 gRPC peer harness speaking directly to `Phase2.HttpGrpcSignalR`
//! for `G1` (`wolverine_grpc.WolverineTransport`), `G2` (`examples.v1.Telemetry`), and
//! `C1`–`C5` over `G1 Call`.
//!
//! Usage:
//! - Host (`W→R`): `--mode host --profile <g1|g2|c1|c2|c3|c4|c5> --port <p> [--tenant tenant-a]`
//! - Client (`R→W`): `--mode client --profile <g1|g2|c1|c2|c3|c4|c5> --peer-endpoint <http://127.0.0.1:p> [--tenant tenant-a] [--memorypack-vectors-file <path>]`
//! - Descriptors: `--mode descriptors`

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;

use raddle::wire::Envelope;
use raddle_grpc::wolverine_interop::contracts::{
    FAILURE_ERROR_TOKEN, GrpcCodecProfile, MISSING_SENSOR, MemoryPackGoldenTable,
    MemoryPackNameMessage, MemoryPackNameReply, MessagePackIndexedName, MessagePackIndexedReply,
    MessagePackMappedName, MessagePackMappedReply, MessagePackRecordName, MessagePackRecordReply,
    NewtonsoftReadingGraph, NewtonsoftReadingReceipt, PutReading, PutReadingAckOnly,
    PutReadingFail, ReadingReceipt, ReadingV0Control, SAMPLE_BYTES, SAMPLE_NOTE, SAMPLE_REQUEST_ID,
    SAMPLE_SECONDARY_REQUEST_ID, SAMPLE_SENSOR, SAMPLE_SEQUENCE, TENANT_A, TENANT_B,
    TestProtobufMessage, TestProtobufReply, build_grpc_endpoint_binding, default_newtonsoft_policy,
    fixed_utc_timestamp,
};
use raddle_grpc::wolverine_interop::protocol::telemetry_v1::{ReadRequest, Reading};
use raddle_grpc::wolverine_interop::protocol::{
    RADDLE_GRPC_DESCRIPTOR_SET, WOLVERINE_GRPC_DESCRIPTOR_SET, encode_base64,
    extract_normalized_descriptor, extract_raw_file_descriptor_bytes,
};
use raddle_grpc::wolverine_interop::telemetry::{
    TelemetryInteropClient, TelemetryInteropService, telemetry_interop_server,
};
use raddle_grpc::wolverine_interop::transport::{
    DefaultGrpcInteropHandler, WolverineGrpcCallReply, WolverineGrpcClient,
    WolverineTransportFacade, wolverine_transport_server,
};
use raddle_grpc::wolverine_interop::{GrpcBarrier, GrpcWitnessLedger};
use raddle_serialization::Limits;
use raddle_serialization::wolverine::{ReplyUriAllowlist, WolverineLimits, WolverineMetadata};
use serde_json::json;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::Code;
use tonic::transport::Server;
use uuid::Uuid;

struct CliOptions {
    mode: String,
    profile: String,
    port: u16,
    peer_endpoint: Option<String>,
    tenant: String,
    memorypack_vectors_file: Option<String>,
}

fn parse_args() -> Result<CliOptions, String> {
    let mut opts = CliOptions {
        mode: "host".to_owned(),
        profile: "g1".to_owned(),
        port: 0,
        peer_endpoint: None,
        tenant: TENANT_A.to_owned(),
        memorypack_vectors_file: None,
    };
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--mode" => opts.mode = args.next().ok_or("missing --mode value")?,
            "--profile" => opts.profile = args.next().ok_or("missing --profile value")?,
            "--port" => {
                opts.port = args
                    .next()
                    .ok_or("missing --port value")?
                    .parse()
                    .map_err(|_| "invalid --port")?;
            }
            "--peer-endpoint" => {
                opts.peer_endpoint = Some(args.next().ok_or("missing --peer-endpoint value")?);
            }
            "--tenant" => opts.tenant = args.next().ok_or("missing --tenant value")?,
            "--memorypack-vectors-file" => {
                opts.memorypack_vectors_file = Some(
                    args.next()
                        .ok_or("missing --memorypack-vectors-file value")?,
                );
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }
    Ok(opts)
}

fn load_memorypack_table(path: Option<&str>) -> Result<Arc<MemoryPackGoldenTable>, String> {
    match path {
        Some(file) => {
            let bytes = std::fs::read(file).map_err(|e| format!("read {file}: {e}"))?;
            MemoryPackGoldenTable::from_vector_json(&bytes)
                .map(Arc::new)
                .map_err(|e| format!("invalid memorypack vector json: {e}"))
        }
        None => Ok(Arc::new(MemoryPackGoldenTable::unapproved())),
    }
}

fn opposite_tenant(tenant: &str) -> &'static str {
    if tenant == TENANT_A {
        TENANT_B
    } else {
        TENANT_A
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let opts = parse_args().map_err(std::io::Error::other)?;
    match opts.mode.as_str() {
        "descriptors" => export_descriptors(),
        "host" => run_host(opts).await,
        "client" => run_client(opts).await,
        other => Err(std::io::Error::other(format!("unsupported --mode '{other}'")).into()),
    }
}

fn export_descriptors() -> Result<(), Box<dyn std::error::Error>> {
    let wolverine_raw =
        extract_raw_file_descriptor_bytes(WOLVERINE_GRPC_DESCRIPTOR_SET, "wolverine_grpc")?;
    let wolverine_norm =
        extract_normalized_descriptor(WOLVERINE_GRPC_DESCRIPTOR_SET, "wolverine_grpc")?;
    let telemetry_raw =
        extract_raw_file_descriptor_bytes(RADDLE_GRPC_DESCRIPTOR_SET, "examples.v1")?;
    let telemetry_norm = extract_normalized_descriptor(RADDLE_GRPC_DESCRIPTOR_SET, "examples.v1")?;
    println!(
        "{}",
        json!({
            "wolverine_grpc": {
                "byteLength": wolverine_raw.len(),
                "base64": encode_base64(&wolverine_raw),
                "normalized": wolverine_norm,
            },
            "examples.v1": {
                "byteLength": telemetry_raw.len(),
                "base64": encode_base64(&telemetry_raw),
                "normalized": telemetry_norm,
            }
        })
    );
    Ok(())
}

async fn run_host(opts: CliOptions) -> Result<(), Box<dyn std::error::Error>> {
    let mp_table = load_memorypack_table(opts.memorypack_vectors_file.as_deref())
        .map_err(std::io::Error::other)?;
    let codec_profile = match opts.profile.as_str() {
        "c2" => GrpcCodecProfile::NewtonsoftGraph(default_newtonsoft_policy()?),
        "c3" => GrpcCodecProfile::MessagePack,
        "c4" => GrpcCodecProfile::MemoryPack(mp_table),
        "c5" => GrpcCodecProfile::Protobuf,
        _ => GrpcCodecProfile::StandardJson,
    };
    let binding = build_grpc_endpoint_binding(
        codec_profile,
        Arc::new(ReplyUriAllowlist::new()),
        WolverineLimits::default(),
        Limits::default(),
    )?;
    let ledger = GrpcWitnessLedger::new();
    let barrier = GrpcBarrier::new();
    let facade = WolverineTransportFacade::new(
        opts.tenant.clone(),
        binding,
        Arc::new(DefaultGrpcInteropHandler::new(
            ledger.clone(),
            barrier.clone(),
            opts.profile.clone(),
        )),
    );
    let telemetry = TelemetryInteropService::new(opts.tenant.clone(), ledger, barrier);

    let listener = TcpListener::bind(("127.0.0.1", opts.port)).await?;
    let addr = listener.local_addr()?;
    println!(
        "{}",
        json!({
            "listening": format!("http://{addr}"),
            "profile": opts.profile,
            "tenant": opts.tenant,
        })
    );
    Server::builder()
        .add_service(wolverine_transport_server(facade))
        .add_service(telemetry_interop_server(telemetry))
        .serve_with_incoming(TcpListenerStream::new(listener))
        .await?;
    Ok(())
}

async fn run_client(opts: CliOptions) -> Result<(), Box<dyn std::error::Error>> {
    let endpoint = opts
        .peer_endpoint
        .as_deref()
        .ok_or_else(|| std::io::Error::other("--peer-endpoint is required in client mode"))?;
    let opp = opposite_tenant(&opts.tenant);
    let mp_table = load_memorypack_table(opts.memorypack_vectors_file.as_deref())
        .map_err(std::io::Error::other)?;

    match opts.profile.as_str() {
        "g2" => {
            let mut client = TelemetryInteropClient::connect(endpoint, opts.tenant.clone()).await?;
            let reading = client
                .lookup(SAMPLE_SENSOR, &SAMPLE_REQUEST_ID.to_string())
                .await?;
            assert_eq!(reading.sequence, SAMPLE_SEQUENCE);
            assert_eq!(reading.sample, SAMPLE_BYTES);

            let mut stream = client
                .read_stream(SAMPLE_SENSOR, 3, &Uuid::new_v4().to_string())
                .await?;
            let mut seqs = Vec::new();
            while let Some(item) = stream.message().await? {
                seqs.push(item.sequence);
            }
            assert_eq!(seqs, vec![1, 2, 3]);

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
                .await?;
            assert_eq!(summary.received, 3);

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
                .await?;
            assert_eq!(exchanged.len(), 2);

            let nf = client
                .lookup(MISSING_SENSOR, &Uuid::new_v4().to_string())
                .await
                .unwrap_err();
            assert_eq!(nf.code(), Code::NotFound);

            let denied = client
                .lookup_as_tenant(SAMPLE_SENSOR, opp, &Uuid::new_v4().to_string())
                .await
                .unwrap_err();
            assert_eq!(denied.code(), Code::PermissionDenied);

            println!(
                "{}",
                json!({ "profile": "g2", "direction": "R->W", "passed": true })
            );
        }
        "g1" | "c1" | "c2" | "c3" | "c4" | "c5" => {
            let binding = build_grpc_endpoint_binding(
                GrpcCodecProfile::All {
                    newtonsoft: default_newtonsoft_policy()?,
                    memorypack: mp_table,
                },
                Arc::new(ReplyUriAllowlist::new()),
                WolverineLimits::default(),
                Limits::default(),
            )?;
            let mut client =
                WolverineGrpcClient::connect(endpoint, binding, Some(opts.tenant.clone())).await?;
            let meta = WolverineMetadata {
                tenant_id: Some(opts.tenant.clone()),
                ..WolverineMetadata::default()
            };
            let reply_meta = |reply_alias: &str| WolverineMetadata {
                tenant_id: Some(opts.tenant.clone()),
                reply_requested: Some(reply_alias.to_owned()),
                ..WolverineMetadata::default()
            };

            match opts.profile.as_str() {
                "g1" => {
                    assert!(client.ping().await?);
                    let call_env = Envelope::with_identity(
                        SAMPLE_REQUEST_ID,
                        fixed_utc_timestamp(),
                        &PutReading::sample(),
                    )?;
                    let call_meta = reply_meta("interop.reading-receipt.V1");
                    let (WolverineGrpcCallReply::Typed(reply), _, _) = client
                        .call(&call_env, &call_meta, Some("application/json"))
                        .await?
                    else {
                        return Err(std::io::Error::other("G1 Call expected typed reply").into());
                    };
                    assert!(reply.envelope.decode::<ReadingReceipt>()?.accepted);

                    let ack_env = Envelope::with_identity(
                        Uuid::new_v4(),
                        fixed_utc_timestamp(),
                        &PutReadingAckOnly {
                            sensor: SAMPLE_SENSOR.to_owned(),
                            sequence: SAMPLE_SEQUENCE + 1,
                            note: Some(SAMPLE_NOTE.to_owned()),
                        },
                    )?;
                    let ack_meta = WolverineMetadata {
                        tenant_id: Some(opts.tenant.clone()),
                        ack_requested: true,
                        ..WolverineMetadata::default()
                    };
                    let (ack_reply, _, _) = client
                        .call(&ack_env, &ack_meta, Some("application/json"))
                        .await?;
                    assert!(matches!(ack_reply, WolverineGrpcCallReply::EmptyAck(_)));

                    let fail_env = Envelope::with_identity(
                        SAMPLE_REQUEST_ID,
                        fixed_utc_timestamp(),
                        &PutReadingFail {
                            sensor: SAMPLE_SENSOR.to_owned(),
                            sequence: SAMPLE_SEQUENCE,
                            token: FAILURE_ERROR_TOKEN.to_owned(),
                        },
                    )?;
                    let (fail_reply, _, _) = client
                        .call(&fail_env, &call_meta, Some("application/json"))
                        .await?;
                    match fail_reply {
                        WolverineGrpcCallReply::FailureAck { ack, .. } => {
                            assert!(ack.message.contains(FAILURE_ERROR_TOKEN));
                        }
                        other => {
                            return Err(std::io::Error::other(format!(
                                "expected FailureAck, got {other:?}"
                            ))
                            .into());
                        }
                    }

                    let b1 = Envelope::with_identity(
                        Uuid::new_v4(),
                        fixed_utc_timestamp(),
                        &ReadingV0Control {
                            sensor: SAMPLE_SENSOR.to_owned(),
                            sequence: 100,
                        },
                    )?;
                    let b2 = Envelope::with_identity(
                        Uuid::new_v4(),
                        fixed_utc_timestamp(),
                        &ReadingV0Control {
                            sensor: SAMPLE_SENSOR.to_owned(),
                            sequence: 101,
                        },
                    )?;
                    assert!(
                        client
                            .send_batch(&[(&b1, &meta), (&b2, &meta)], Some("application/json"))
                            .await?
                    );

                    let trunc = client.call_raw(vec![0x01, 0x02]).await.unwrap_err();
                    assert_eq!(trunc.code(), Code::InvalidArgument);
                }
                "c1" => {
                    let env = Envelope::with_identity(
                        SAMPLE_SECONDARY_REQUEST_ID,
                        fixed_utc_timestamp(),
                        &PutReading::sample(),
                    )?;
                    let (reply, _, _) = client
                        .call(
                            &env,
                            &reply_meta("interop.reading-receipt.V1"),
                            Some("application/json"),
                        )
                        .await?;
                    assert!(matches!(reply, WolverineGrpcCallReply::Typed(_)));
                }
                "c2" => {
                    let env = Envelope::with_identity(
                        Uuid::new_v4(),
                        fixed_utc_timestamp(),
                        &NewtonsoftReadingGraph::sample(),
                    )?;
                    let (WolverineGrpcCallReply::Typed(reply), _, _) = client
                        .call(
                            &env,
                            &reply_meta("interop.newtonsoft-receipt.V1"),
                            Some("application/json"),
                        )
                        .await?
                    else {
                        return Err(std::io::Error::other("C2 G1 expected typed reply").into());
                    };
                    assert!(
                        reply
                            .envelope
                            .decode::<NewtonsoftReadingReceipt>()?
                            .shared_reference_observed
                    );
                }
                "c3" => {
                    let idx = Envelope::with_identity(
                        Uuid::new_v4(),
                        fixed_utc_timestamp(),
                        &MessagePackIndexedName {
                            name: SAMPLE_NOTE.to_owned(),
                        },
                    )?;
                    let rec = Envelope::with_identity(
                        Uuid::new_v4(),
                        fixed_utc_timestamp(),
                        &MessagePackRecordName {
                            name: SAMPLE_NOTE.to_owned(),
                        },
                    )?;
                    let map = Envelope::with_identity(
                        Uuid::new_v4(),
                        fixed_utc_timestamp(),
                        &MessagePackMappedName {
                            name: SAMPLE_NOTE.to_owned(),
                        },
                    )?;
                    let (WolverineGrpcCallReply::Typed(r1), _, _) = client
                        .call(
                            &idx,
                            &reply_meta("interop.msgpack-indexed-reply.V1"),
                            Some("binary/messagepack"),
                        )
                        .await?
                    else {
                        return Err(std::io::Error::other("C3 indexed expected typed reply").into());
                    };
                    let (WolverineGrpcCallReply::Typed(r2), _, _) = client
                        .call(
                            &rec,
                            &reply_meta("interop.msgpack-record-reply.V1"),
                            Some("binary/messagepack"),
                        )
                        .await?
                    else {
                        return Err(std::io::Error::other("C3 record expected typed reply").into());
                    };
                    let (WolverineGrpcCallReply::Typed(r3), _, _) = client
                        .call(
                            &map,
                            &reply_meta("interop.msgpack-map-reply.V1"),
                            Some("binary/messagepack"),
                        )
                        .await?
                    else {
                        return Err(std::io::Error::other("C3 map expected typed reply").into());
                    };
                    assert_eq!(
                        r1.envelope.decode::<MessagePackIndexedReply>()?.name,
                        SAMPLE_NOTE
                    );
                    assert_eq!(
                        r2.envelope.decode::<MessagePackRecordReply>()?.name,
                        SAMPLE_NOTE
                    );
                    assert_eq!(
                        r3.envelope.decode::<MessagePackMappedReply>()?.name,
                        SAMPLE_NOTE
                    );
                }
                "c4" => {
                    let mp_meta = reply_meta("interop.memorypack-reply.V1");
                    for candidate in [
                        Some(SAMPLE_NOTE.to_owned()),
                        Some(String::new()),
                        None,
                        Some("dynamic-interop-✓".to_owned()),
                    ] {
                        let env = Envelope::with_identity(
                            Uuid::new_v4(),
                            fixed_utc_timestamp(),
                            &MemoryPackNameMessage {
                                name: candidate.clone(),
                            },
                        )?;
                        let (WolverineGrpcCallReply::Typed(reply), _, _) = client
                            .call(&env, &mp_meta, Some("binary/memorypack"))
                            .await?
                        else {
                            return Err(std::io::Error::other(format!(
                                "C4 G1 expected typed reply for {candidate:?}"
                            ))
                            .into());
                        };
                        let decoded = reply.envelope.decode::<MemoryPackNameReply>()?;
                        assert!(decoded.accepted);
                        assert_eq!(decoded.name, candidate);
                    }
                }
                "c5" => {
                    let env = Envelope::with_identity(
                        Uuid::new_v4(),
                        fixed_utc_timestamp(),
                        &TestProtobufMessage {
                            name: SAMPLE_NOTE.to_owned(),
                        },
                    )?;
                    let (WolverineGrpcCallReply::Typed(reply), _, _) = client
                        .call(
                            &env,
                            &reply_meta("interop.protobuf-reply.V1"),
                            Some("binary/protobuf"),
                        )
                        .await?
                    else {
                        return Err(std::io::Error::other("C5 G1 expected typed reply").into());
                    };
                    assert_eq!(
                        reply.envelope.decode::<TestProtobufReply>()?.name,
                        SAMPLE_NOTE
                    );
                }
                _ => {}
            }
            println!(
                "{}",
                json!({ "profile": opts.profile, "direction": "R->W", "passed": true })
            );
        }
        other => {
            return Err(std::io::Error::other(format!("unsupported profile '{other}'")).into());
        }
    }
    Ok(())
}
