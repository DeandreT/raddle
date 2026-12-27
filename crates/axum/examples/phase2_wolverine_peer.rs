//! Bidirectional Phase 2 HTTP/SignalR/Codec peer harness speaking directly to
//! `Phase2.HttpGrpcSignalR` and `Phase2.HttpNewtonsoft` (`H1`, `H2`, `H3`, `HTTP-DURABLE`,
//! `S1`, `S2`, `C1`–`C5`).
//!
//! Usage:
//! - Host (`W→R`): `--mode host --profile <h1|h2|h3|http-durable|s1|s2|c1|c2|c3|c4|c5> --port <p> [--tenant tenant-a] [--postgres-connection <npgsql-or-uri>] [--postgres-schema <dotnet-schema>] [--raddle-postgres-schema <rust-schema>]`
//! - Client (`R→W`): `--mode client --profile <...> --peer-url <http://127.0.0.1:p> [--tenant tenant-a] [--memorypack-vectors-file <path>]`

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::routing::{get, post};
use raddle::wire::Envelope;
use raddle_axum::wolverine_interop::codecs::{
    InteropCodecProfile, MemoryPackGoldenTable, build_endpoint_binding, default_newtonsoft_policy,
    encode_newtonsoft_graph,
};
use raddle_axum::wolverine_interop::contracts::{
    FAILURE_ERROR_TOKEN, MISSING_SENSOR, MemoryPackNameMessage, MemoryPackNameReply,
    MessagePackIndexedName, MessagePackIndexedReply, MessagePackMappedName, MessagePackMappedReply,
    MessagePackRecordName, MessagePackRecordReply, NewtonsoftReadingGraph,
    NewtonsoftReadingReceipt, PutReading, PutReadingAckOnly, PutReadingFail, ReadingReceipt,
    ReadingV0Control, SAMPLE_NOTE, SAMPLE_REQUEST_ID, SAMPLE_SECONDARY_REQUEST_ID, SAMPLE_SENSOR,
    SAMPLE_SEQUENCE, SIGNALR_DEFAULT_OP, SIGNALR_NAMED_OP, SignalREventA, SignalREventB,
    SignalRNamedNotice, TENANT_A, TENANT_B, TestProtobufMessage, TestProtobufReply,
    fixed_utc_timestamp,
};
use raddle_axum::wolverine_interop::http::{
    H1_READINGS_PATH, H1InteropClient, H1InteropConfig, H2NewtonsoftClient, H2NewtonsoftConfig,
    h1_router, h2_newtonsoft_router, unselected_native_sibling_router,
};
use raddle_axum::wolverine_interop::signalr::{
    DefaultInteropSignalRHandler, InboundSignalRDelivery, SignalRAudience,
    WolverineSignalRClientEndpoint, WolverineSignalRHub,
};
use raddle_axum::wolverine_interop::transport::{
    CLOUDEVENTS_BATCH_MEDIA, DEFAULT_RADDLE_HTTP_DURABLE_SCHEMA, WolverineHttpClient,
    WolverineInvokeReply, WolverineTransportConfig, normalize_postgres_connection_url,
    validate_postgres_schema_name, wolverine_transport_router,
};
use raddle_axum::wolverine_interop::{InteropBarrier, InteropWitnessLedger};
use raddle_postgres::Store as PostgresStore;
use raddle_serialization::Limits;
use raddle_serialization::wolverine::{ReplyUriAllowlist, WolverineLimits, WolverineMetadata};
use serde_json::json;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use tokio::net::TcpListener;
use uuid::Uuid;

struct CliOptions {
    mode: String,
    profile: String,
    port: u16,
    peer_url: Option<String>,
    tenant: String,
    memorypack_vectors_file: Option<String>,
    postgres_connection: Option<String>,
    dotnet_postgres_schema: Option<String>,
    raddle_postgres_schema: String,
    _coalesce: bool,
    _coalesce_flush_ms: Option<u64>,
}

fn parse_args() -> Result<CliOptions, String> {
    let mut opts = CliOptions {
        mode: "host".to_owned(),
        profile: "h1".to_owned(),
        port: 0,
        peer_url: None,
        tenant: TENANT_A.to_owned(),
        memorypack_vectors_file: None,
        postgres_connection: None,
        dotnet_postgres_schema: None,
        raddle_postgres_schema: DEFAULT_RADDLE_HTTP_DURABLE_SCHEMA.to_owned(),
        _coalesce: false,
        _coalesce_flush_ms: None,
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
            "--peer-url" => opts.peer_url = Some(args.next().ok_or("missing --peer-url value")?),
            "--tenant" => opts.tenant = args.next().ok_or("missing --tenant value")?,
            "--memorypack-vectors-file" => {
                opts.memorypack_vectors_file = Some(
                    args.next()
                        .ok_or("missing --memorypack-vectors-file value")?,
                );
            }
            "--postgres-connection" => {
                opts.postgres_connection =
                    Some(args.next().ok_or("missing --postgres-connection value")?);
            }
            "--postgres-schema" => {
                opts.dotnet_postgres_schema =
                    Some(args.next().ok_or("missing --postgres-schema value")?);
            }
            "--raddle-postgres-schema" => {
                opts.raddle_postgres_schema = args
                    .next()
                    .ok_or("missing --raddle-postgres-schema value")?;
            }
            "--coalesce" => opts._coalesce = true,
            "--coalesce-flush-ms" => {
                opts._coalesce_flush_ms = Some(
                    args.next()
                        .ok_or("missing --coalesce-flush-ms value")?
                        .parse()
                        .map_err(|_| "invalid --coalesce-flush-ms")?,
                );
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }
    Ok(opts)
}

async fn open_isolated_postgres_store(
    raw_connection: &str,
    raddle_schema: &str,
    dotnet_schema: Option<&str>,
) -> Result<PostgresStore, Box<dyn std::error::Error>> {
    validate_postgres_schema_name(raddle_schema)?;
    if dotnet_schema.is_some_and(|foreign| foreign.eq_ignore_ascii_case(raddle_schema)) {
        return Err(std::io::Error::other(format!(
            "refusing to share PostgreSQL schema '{raddle_schema}' with .NET Wolverine custody"
        ))
        .into());
    }
    let normalized_url = normalize_postgres_connection_url(raw_connection)?;
    let base_options = PgConnectOptions::from_str(&normalized_url)?;
    let bootstrap_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(base_options.clone())
        .await?;
    sqlx::raw_sql(&format!("CREATE SCHEMA IF NOT EXISTS \"{raddle_schema}\""))
        .execute(&bootstrap_pool)
        .await?;
    bootstrap_pool.close().await;

    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect_with(base_options.options([("search_path", raddle_schema)]))
        .await?;
    let store = PostgresStore::new(pool);
    store.migrate().await?;
    Ok(store)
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

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let opts = parse_args().map_err(std::io::Error::other)?;
    if opts.mode == "host" {
        run_host(opts).await
    } else if opts.mode == "client" {
        run_client(opts).await
    } else {
        Err(std::io::Error::other(format!("unsupported --mode '{}'", opts.mode)).into())
    }
}

async fn run_host(opts: CliOptions) -> Result<(), Box<dyn std::error::Error>> {
    let mp_table = load_memorypack_table(opts.memorypack_vectors_file.as_deref())
        .map_err(std::io::Error::other)?;
    let mut durable_store = "memory";
    let mut active_postgres_schema: Option<String> = None;
    let app = match opts.profile.as_str() {
        "h1" => h1_router(H1InteropConfig::new(opts.tenant.clone()))
            .merge(unselected_native_sibling_router()),
        "h2" => h2_newtonsoft_router(H2NewtonsoftConfig::new(opts.tenant.clone())?),
        "h3" | "http-durable" | "c1" | "c2" | "c3" | "c4" | "c5" => {
            let codec_profile = match opts.profile.as_str() {
                "c2" => InteropCodecProfile::NewtonsoftGraph(default_newtonsoft_policy()?),
                "c3" => InteropCodecProfile::MessagePack,
                "c4" => InteropCodecProfile::MemoryPack(mp_table),
                "c5" => InteropCodecProfile::Protobuf,
                _ => InteropCodecProfile::StandardJson,
            };
            let binding = build_endpoint_binding(
                codec_profile,
                Arc::new(ReplyUriAllowlist::new()),
                WolverineLimits::default(),
                Limits::default(),
            )?;
            let config = if opts.profile == "http-durable"
                && let Some(raw_conn) = opts.postgres_connection.as_deref()
            {
                let pg_store = open_isolated_postgres_store(
                    raw_conn,
                    &opts.raddle_postgres_schema,
                    opts.dotnet_postgres_schema.as_deref(),
                )
                .await?;
                durable_store = "postgres";
                active_postgres_schema = Some(opts.raddle_postgres_schema.clone());
                let (cfg, _store) = WolverineTransportConfig::with_postgres_durable_interop(
                    opts.tenant.clone(),
                    opts.profile.clone(),
                    binding,
                    pg_store,
                    InteropWitnessLedger::new(),
                    InteropBarrier::new(),
                )?;
                cfg
            } else {
                let (cfg, _store) = WolverineTransportConfig::with_default_interop(
                    opts.tenant.clone(),
                    opts.profile.clone(),
                    binding,
                    InteropWitnessLedger::new(),
                    InteropBarrier::new(),
                )?;
                cfg
            };
            wolverine_transport_router(config)
        }
        "s1" | "s2" => {
            let binding = build_endpoint_binding(
                InteropCodecProfile::StandardJson,
                Arc::new(ReplyUriAllowlist::new()),
                WolverineLimits::default(),
                Limits::default(),
            )?;
            let ledger = InteropWitnessLedger::new();
            let barrier = InteropBarrier::new();
            let handler = Arc::new(DefaultInteropSignalRHandler::new(ledger.clone(), barrier));
            let hub = WolverineSignalRHub::new(
                opts.tenant.clone(),
                binding,
                "phase2://raddle-signalr-hub",
                handler,
            )?;
            let hub_s2_default = hub.clone();
            let hub_s2_named = hub.clone();
            let hub_s2_coalesced = hub.clone();
            let tenant_default = opts.tenant.clone();
            let tenant_named = opts.tenant.clone();
            let tenant_coalesced = opts.tenant.clone();
            let ready_tenant = opts.tenant.clone();
            let ready_profile = opts.profile.clone();
            Router::new()
                .nest("/messages", hub.router())
                .route(
                    "/_interop/ready",
                    get(move || {
                        let profile = ready_profile.clone();
                        let tenant = ready_tenant.clone();
                        async move {
                            json!({
                                "ready": true,
                                "profile": profile,
                                "tenant": tenant,
                            })
                            .to_string()
                        }
                    }),
                )
                .route(
                    "/_interop/effects",
                    get(move || {
                        let ledger = ledger.clone();
                        async move {
                            json!({
                                "effects": ledger.snapshot_effects(),
                                "signalRClientReceipts": ledger.snapshot_signalr_client_receipts(),
                            })
                            .to_string()
                        }
                    }),
                )
                .route(
                    "/_interop/signalr/publish/single-default",
                    post(move || {
                        let hub = hub_s2_default.clone();
                        let tenant = tenant_default.clone();
                        async move {
                            let env = Envelope::with_identity(
                                Uuid::new_v4(),
                                fixed_utc_timestamp(),
                                &SignalREventA {
                                    sensor: SAMPLE_SENSOR.to_owned(),
                                    sequence: SAMPLE_SEQUENCE,
                                    note: Some(SAMPLE_NOTE.to_owned()),
                                },
                            )
                            .unwrap();
                            let meta = WolverineMetadata {
                                tenant_id: Some(tenant),
                                ..WolverineMetadata::default()
                            };
                            let count = hub
                                .publish_single(
                                    &SignalRAudience::All,
                                    SIGNALR_DEFAULT_OP,
                                    &env,
                                    &meta,
                                )
                                .unwrap_or(0);
                            json!({ "subcase": "single-default", "delivered": count }).to_string()
                        }
                    }),
                )
                .route(
                    "/_interop/signalr/publish/single-named",
                    post(move || {
                        let hub = hub_s2_named.clone();
                        let tenant = tenant_named.clone();
                        async move {
                            let env = Envelope::with_identity(
                                Uuid::new_v4(),
                                fixed_utc_timestamp(),
                                &SignalRNamedNotice {
                                    sensor: SAMPLE_SENSOR.to_owned(),
                                    sequence: SAMPLE_SEQUENCE,
                                    note: Some(SAMPLE_NOTE.to_owned()),
                                },
                            )
                            .unwrap();
                            let meta = WolverineMetadata {
                                tenant_id: Some(tenant),
                                ..WolverineMetadata::default()
                            };
                            let count = hub
                                .publish_single(
                                    &SignalRAudience::All,
                                    SIGNALR_NAMED_OP,
                                    &env,
                                    &meta,
                                )
                                .unwrap_or(0);
                            json!({ "subcase": "single-named", "delivered": count }).to_string()
                        }
                    }),
                )
                .route(
                    "/_interop/signalr/publish/coalesced-two",
                    post(move || {
                        let hub = hub_s2_coalesced.clone();
                        let tenant = tenant_coalesced.clone();
                        async move {
                            let first = Envelope::with_identity(
                                Uuid::new_v4(),
                                fixed_utc_timestamp(),
                                &SignalREventA {
                                    sensor: SAMPLE_SENSOR.to_owned(),
                                    sequence: SAMPLE_SEQUENCE,
                                    note: Some(SAMPLE_NOTE.to_owned()),
                                },
                            )
                            .unwrap();
                            let second = Envelope::with_identity(
                                Uuid::new_v4(),
                                fixed_utc_timestamp(),
                                &SignalREventB {
                                    sensor: SAMPLE_SENSOR.to_owned(),
                                    sequence: SAMPLE_SEQUENCE + 1,
                                    note: Some(SAMPLE_NOTE.to_owned()),
                                },
                            )
                            .unwrap();
                            let meta = WolverineMetadata {
                                tenant_id: Some(tenant),
                                ..WolverineMetadata::default()
                            };
                            let count = hub
                                .publish_coalesced(
                                    &SignalRAudience::All,
                                    SIGNALR_DEFAULT_OP,
                                    &[(&first, &meta), (&second, &meta)],
                                )
                                .unwrap_or(0);
                            json!({ "subcase": "coalesced-two", "delivered": count }).to_string()
                        }
                    }),
                )
        }
        other => {
            return Err(std::io::Error::other(format!("unsupported profile '{other}'")).into());
        }
    };

    let listener = TcpListener::bind(("127.0.0.1", opts.port)).await?;
    let addr = listener.local_addr()?;
    println!(
        "{}",
        json!({
            "listening": format!("http://{addr}"),
            "profile": opts.profile,
            "tenant": opts.tenant,
            "durableStore": durable_store,
            "postgresSchema": active_postgres_schema,
        })
    );
    axum::serve(listener, app).await?;
    Ok(())
}

async fn run_client(opts: CliOptions) -> Result<(), Box<dyn std::error::Error>> {
    let peer = opts
        .peer_url
        .as_deref()
        .ok_or_else(|| std::io::Error::other("--peer-url is required in client mode"))?;
    let opp = opposite_tenant(&opts.tenant);
    let mp_table = load_memorypack_table(opts.memorypack_vectors_file.as_deref())
        .map_err(std::io::Error::other)?;

    match opts.profile.as_str() {
        "h1" => {
            let client = H1InteropClient::new(peer, opts.tenant.clone())?;
            let (receipt, _, _) = client
                .post_reading(&PutReading::sample(), &SAMPLE_REQUEST_ID.to_string())
                .await?;
            assert!(receipt.accepted && receipt.sequence == SAMPLE_SEQUENCE);

            let missing_resp = client
                .send_raw(
                    H1_READINGS_PATH,
                    serde_json::to_vec(&PutReading {
                        sensor: MISSING_SENSOR.to_owned(),
                        sequence: 1,
                        note: None,
                    })?,
                    Some("application/json"),
                    Some("application/json"),
                    Some(&opts.tenant),
                    Some(&Uuid::new_v4().to_string()),
                )
                .await?;
            assert_eq!(missing_resp.status, 404);
            assert!(missing_resp.body.is_empty());

            let opt = client
                .post_optional(None, &Uuid::new_v4().to_string())
                .await?;
            assert!(opt.accepted);

            let wrong_tenant = client
                .send_raw(
                    H1_READINGS_PATH,
                    serde_json::to_vec(&PutReading::sample())?,
                    Some("application/json"),
                    Some("application/json"),
                    Some(opp),
                    Some(&Uuid::new_v4().to_string()),
                )
                .await?;
            assert_eq!(wrong_tenant.status, 403);
            println!(
                "{}",
                json!({ "profile": "h1", "direction": "R->W", "passed": true })
            );
        }
        "h2" => {
            let client = H2NewtonsoftClient::new(peer, opts.tenant.clone())?;
            let (receipt, _, _) = client
                .post_graph(
                    &NewtonsoftReadingGraph::sample(),
                    &SAMPLE_REQUEST_ID.to_string(),
                )
                .await?;
            assert!(receipt.accepted && receipt.shared_reference_observed);
            let mut missing = NewtonsoftReadingGraph::sample();
            missing.sensor = MISSING_SENSOR.to_owned();
            let missing_resp = client
                .send_raw(
                    encode_newtonsoft_graph(&missing, Limits::default())?,
                    Some("application/json"),
                    Some("application/json"),
                    Some(&opts.tenant),
                    Some(&Uuid::new_v4().to_string()),
                )
                .await?;
            assert_eq!(missing_resp.status, 404);
            assert!(missing_resp.body.is_empty());
            println!(
                "{}",
                json!({ "profile": "h2", "direction": "R->W", "passed": true })
            );
        }
        "h3" | "http-durable" => {
            let binding = build_endpoint_binding(
                InteropCodecProfile::StandardJson,
                Arc::new(ReplyUriAllowlist::new()),
                WolverineLimits::default(),
                Limits::default(),
            )?;
            let client = WolverineHttpClient::new(peer, binding)?;
            let meta = WolverineMetadata {
                tenant_id: Some(opts.tenant.clone()),
                reply_requested: Some("interop.reading-receipt.V1".to_owned()),
                ..WolverineMetadata::default()
            };
            let env = Envelope::with_identity(
                SAMPLE_REQUEST_ID,
                fixed_utc_timestamp(),
                &PutReading::sample(),
            )?;
            let (WolverineInvokeReply::Typed(reply), _, _) = client
                .invoke_binary(&env, &meta, Some("application/json"))
                .await?
            else {
                return Err(std::io::Error::other("H3 invoke expected typed reply").into());
            };
            assert!(reply.envelope.decode::<ReadingReceipt>()?.accepted);

            let ack = Envelope::with_identity(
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
            let plain_meta = WolverineMetadata {
                tenant_id: Some(opts.tenant.clone()),
                ..WolverineMetadata::default()
            };
            let (ack_reply, _, _) = client
                .invoke_binary(&ack, &ack_meta, Some("application/json"))
                .await?;
            assert!(matches!(ack_reply, WolverineInvokeReply::EmptyAck));

            let fail = Envelope::with_identity(
                SAMPLE_REQUEST_ID,
                fixed_utc_timestamp(),
                &PutReadingFail {
                    sensor: SAMPLE_SENSOR.to_owned(),
                    sequence: SAMPLE_SEQUENCE,
                    token: FAILURE_ERROR_TOKEN.to_owned(),
                },
            )?;
            let (fail_reply, _, _) = client
                .invoke_binary(&fail, &meta, Some("application/json"))
                .await?;
            match fail_reply {
                WolverineInvokeReply::FailureAck { ack, .. } => {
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
            client
                .send_batch(
                    "interop",
                    &[(&b1, &plain_meta), (&b2, &plain_meta)],
                    Some("application/json"),
                )
                .await?;

            let (ce_batch_status, _) = client
                .post_raw(
                    "/_wolverine/batch/interop",
                    Some(CLOUDEVENTS_BATCH_MEDIA),
                    b"[]".to_vec(),
                )
                .await?;
            assert_eq!(ce_batch_status, 415);
            println!(
                "{}",
                json!({ "profile": opts.profile, "direction": "R->W", "passed": true })
            );
        }
        "s1" | "s2" => {
            let binding = build_endpoint_binding(
                InteropCodecProfile::StandardJson,
                Arc::new(ReplyUriAllowlist::new()),
                WolverineLimits::default(),
                Limits::default(),
            )?;
            let endpoint = WolverineSignalRClientEndpoint::new(
                peer,
                opts.tenant.clone(),
                binding,
                "phase2://rust-signalr-client",
            )?
            .allow_named_operation(SIGNALR_NAMED_OP)?;
            let mut client = endpoint.connect().await?;
            let env = Envelope::with_identity(
                SAMPLE_REQUEST_ID,
                fixed_utc_timestamp(),
                &PutReading::sample(),
            )?;
            let meta = WolverineMetadata {
                tenant_id: Some(opts.tenant.clone()),
                ..WolverineMetadata::default()
            };
            client.invoke_receive_message(&env, &meta).await?;
            let delivery = client.receive_next(Duration::from_secs(5)).await?;
            assert!(matches!(delivery, InboundSignalRDelivery::Single { .. }));
            client.close().await?;
            println!(
                "{}",
                json!({ "profile": opts.profile, "direction": "R->W", "passed": true })
            );
        }
        "c1" | "c2" | "c3" | "c4" | "c5" => {
            let binding = build_endpoint_binding(
                InteropCodecProfile::All {
                    newtonsoft: default_newtonsoft_policy()?,
                    memorypack: mp_table,
                },
                Arc::new(ReplyUriAllowlist::new()),
                WolverineLimits::default(),
                Limits::default(),
            )?;
            let client = WolverineHttpClient::new(peer, binding)?;
            let reply_meta = |reply_alias: &str| WolverineMetadata {
                tenant_id: Some(opts.tenant.clone()),
                reply_requested: Some(reply_alias.to_owned()),
                ..WolverineMetadata::default()
            };
            match opts.profile.as_str() {
                "c1" => {
                    let env = Envelope::with_identity(
                        SAMPLE_SECONDARY_REQUEST_ID,
                        fixed_utc_timestamp(),
                        &PutReading::sample(),
                    )?;
                    let (reply, _, _) = client
                        .invoke_binary(
                            &env,
                            &reply_meta("interop.reading-receipt.V1"),
                            Some("application/json"),
                        )
                        .await?;
                    assert!(matches!(reply, WolverineInvokeReply::Typed(_)));
                }
                "c2" => {
                    let env = Envelope::with_identity(
                        Uuid::new_v4(),
                        fixed_utc_timestamp(),
                        &NewtonsoftReadingGraph::sample(),
                    )?;
                    let (WolverineInvokeReply::Typed(reply), _, _) = client
                        .invoke_binary(
                            &env,
                            &reply_meta("interop.newtonsoft-receipt.V1"),
                            Some("application/json"),
                        )
                        .await?
                    else {
                        return Err(std::io::Error::other("C2 expected typed reply").into());
                    };
                    let decoded: NewtonsoftReadingReceipt = reply.envelope.decode()?;
                    assert!(decoded.shared_reference_observed);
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
                    let (WolverineInvokeReply::Typed(r1), _, _) = client
                        .invoke_binary(
                            &idx,
                            &reply_meta("interop.msgpack-indexed-reply.V1"),
                            Some("binary/messagepack"),
                        )
                        .await?
                    else {
                        return Err(std::io::Error::other("C3 indexed expected typed reply").into());
                    };
                    let (WolverineInvokeReply::Typed(r2), _, _) = client
                        .invoke_binary(
                            &rec,
                            &reply_meta("interop.msgpack-record-reply.V1"),
                            Some("binary/messagepack"),
                        )
                        .await?
                    else {
                        return Err(std::io::Error::other("C3 record expected typed reply").into());
                    };
                    let (WolverineInvokeReply::Typed(r3), _, _) = client
                        .invoke_binary(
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
                        let (WolverineInvokeReply::Typed(reply), _, _) = client
                            .invoke_binary(&env, &mp_meta, Some("binary/memorypack"))
                            .await?
                        else {
                            return Err(std::io::Error::other(format!(
                                "C4 expected typed reply for {candidate:?}"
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
                    let (WolverineInvokeReply::Typed(reply), _, _) = client
                        .invoke_binary(
                            &env,
                            &reply_meta("interop.protobuf-reply.V1"),
                            Some("binary/protobuf"),
                        )
                        .await?
                    else {
                        return Err(std::io::Error::other("C5 expected typed reply").into());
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
