//! Two registered hosts and a real authenticated unary gRPC endpoint.
#![cfg(feature = "postgres-agent-grpc")]
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use chrono::Utc;
use raddle::{RuntimeBuilder, wire::WireMessage};
use raddle_grpc::{AuthenticationError, ClientError, GrpcBuilder, GrpcClient, Principal};
use raddle_host::{
    Host, RemotePostgresAgent, RemotePostgresAgentStopError, RestartPolicy, ServiceFailure,
    StopPausedPostgresAgent,
};
use raddle_postgres::{
    Scope,
    cluster::{AgentSpec, Cluster, ClusterError, ClusterOptions},
};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::{
    net::TcpListener,
    sync::{Mutex, Notify, mpsc, oneshot},
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Code,
    transport::{Endpoint, Server},
};

const PERMISSION: &str = "postgres-agent.stop";
const CREDENTIAL: &str = "fixture-caller";

type Outcome = Result<(), RemotePostgresAgentStopError>;

struct Pause {
    deadline: Duration,
    reply: oneshot::Sender<Outcome>,
}

async fn request_stop(control: &mpsc::Sender<Pause>, seconds: u64) -> oneshot::Receiver<Outcome> {
    let (reply, pending) = oneshot::channel();
    control
        .send(Pause {
            deadline: Duration::from_secs(seconds),
            reply,
        })
        .await
        .unwrap();
    pending
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL and loopback gRPC"]
async fn remote_pause_waits_for_the_registered_owner_and_rejects_a_stale_stop(pool: PgPool) {
    tokio::time::timeout(Duration::from_secs(100), qualify(pool))
        .await
        .unwrap();
}

async fn qualify(pool: PgPool) {
    let peer_pool = PgPoolOptions::new()
        .max_connections(4)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let options = ClusterOptions::new(
        "cluster-test",
        &["worker"],
        vec![
            AgentSpec::leader("worker").unwrap(),
            AgentSpec::new("cleanup", "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(
        Duration::from_secs(120),
        Duration::from_secs(90),
        Duration::from_secs(10),
    )
    .unwrap();
    let caller_cluster = Cluster::connect(pool.clone(), options.clone())
        .await
        .unwrap();
    let owner_cluster = Cluster::connect(peer_pool.clone(), options).await.unwrap();
    let caller = caller_cluster
        .register("initiator", &["worker"])
        .await
        .unwrap();
    let owner = owner_cluster.register("owner", &["worker"]).await.unwrap();
    let leader = caller_cluster
        .acquire_leadership(&caller)
        .await
        .unwrap()
        .unwrap();
    let lease = owner_cluster
        .acquire(&owner, "cleanup")
        .await
        .unwrap()
        .unwrap();

    let running = Arc::new(Notify::new());
    let stopping = Arc::new(Notify::new());
    let finish = Arc::new(Notify::new());
    let exited = Arc::new(Notify::new());
    let mut owner_host = Host::new(Duration::from_secs(10)).unwrap();
    let owner_control = owner_host.handle();
    let local_agent = owner_host
        .postgres_agent(owner_cluster.clone(), lease.clone(), {
            let running = running.clone();
            let stopping = stopping.clone();
            let finish = finish.clone();
            let exited = exited.clone();
            let (cluster, pool) = (owner_cluster.clone(), peer_pool.clone());
            move |mut context, lease| {
                let (cluster, pool) = (cluster.clone(), pool.clone());
                let (running, stopping, finish, exited) = (
                    running.clone(),
                    stopping.clone(),
                    finish.clone(),
                    exited.clone(),
                );
                async move {
                    let mut scope = Scope::enroll(pool.begin().await.unwrap());
                    scope.enforce_agent(&cluster, &lease).await.unwrap();
                    let backend: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                        .fetch_one(scope.connection())
                        .await
                        .unwrap();
                    assert!(backend > 0);
                    scope.commit(Utc::now()).await.unwrap();
                    context.set_ready(true);
                    running.notify_one();
                    context.cancelled().await;
                    stopping.notify_one();
                    finish.notified().await;
                    exited.notify_one();
                    Ok(())
                }
            }
        })
        .unwrap();
    let mut runtime = RuntimeBuilder::default();
    local_agent.register_stop_rpc(&mut runtime).unwrap();
    drop(local_agent);

    let authenticated = Arc::new(Notify::new());
    let mut grpc = GrpcBuilder::new(runtime.build(), {
        let authenticated = authenticated.clone();
        move |credential: String| {
            let authenticated = authenticated.clone();
            async move {
                if credential != CREDENTIAL {
                    return Err(AuthenticationError::Rejected);
                }
                authenticated.notify_one();
                Ok(Principal::new("cluster-test", "fixture-initiator", &[PERMISSION]).unwrap())
            }
        }
    });
    grpc.request::<StopPausedPostgresAgent>(PERMISSION).unwrap();
    let service = grpc.build();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let listener = Arc::new(Mutex::new(Some(listener)));
    owner_host
        .service("control", RestartPolicy::NEVER, move |mut context| {
            let (listener, service) = (listener.clone(), service.clone());
            async move {
                let listener = listener
                    .lock()
                    .await
                    .take()
                    .ok_or(ServiceFailure::Permanent)?;
                Server::builder()
                    .add_service(service)
                    .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                        context.cancelled().await;
                    })
                    .await
                    .map_err(|_| ServiceFailure::Permanent)
            }
        })
        .unwrap();
    let owner_run = tokio::spawn(owner_host.run());
    running.notified().await;

    let channel = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(Duration::from_secs(10))
        .connect()
        .await
        .unwrap();
    let assignment = caller_cluster
        .assignments(10)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.agent == "cleanup")
        .unwrap();
    assert_eq!(assignment.owner, Some(owner.instance()));
    assert_ne!(assignment.owner, Some(caller.instance()));
    eprintln!(
        "namespace cluster-test, initiator {}, owner {}, cleanup epoch {}, unary gRPC at {address}",
        caller.instance(),
        owner.instance(),
        assignment.epoch
    );
    let remote = RemotePostgresAgent::new(
        caller_cluster.clone(),
        &assignment,
        GrpcClient::new(channel.clone()),
    )
    .unwrap();
    let (request, requests) = mpsc::channel::<Pause>(1);
    let requests = Arc::new(Mutex::new((remote, requests)));
    let mut caller_host = Host::new(Duration::from_secs(10)).unwrap();
    let caller_control = caller_host.handle();
    caller_host
        .service("operator", RestartPolicy::NEVER, {
            let leader = leader.clone();
            move |mut context| {
                let (requests, leader) = (requests.clone(), leader.clone());
                async move {
                    let mut requests = requests.lock().await;
                    let (agent, commands) = &mut *requests;
                    loop {
                        let command = tokio::select! {
                            _ = context.cancelled() => return Ok(()),
                            command = commands.recv() => command,
                        };
                        let Some(command) = command else {
                            return Ok(());
                        };
                        let result = agent.pause(&leader, CREDENTIAL, command.deadline).await;
                        let _ = command.reply.send(result);
                    }
                }
            }
        })
        .unwrap();
    let caller_run = tokio::spawn(caller_host.run());

    let mut pending = request_stop(&request, 8).await;
    authenticated.notified().await;
    stopping.notified().await;
    assert_eq!(
        caller_cluster.paused_agent_epoch("cleanup").await.unwrap(),
        Some(lease.epoch())
    );
    assert!(
        caller_cluster
            .acquire(&caller, "cleanup")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(150), &mut pending)
            .await
            .is_err()
    );
    eprintln!(
        "owner observed cancellation over gRPC; persisted hold and accepted request did not confirm the gated task"
    );
    let Err(RemotePostgresAgentStopError::Rpc(ClientError::Rpc(status))) = pending.await.unwrap()
    else {
        panic!("an unjoined task must return an RPC timeout");
    };
    assert!(matches!(
        status.code(),
        Code::DeadlineExceeded | Code::Cancelled
    ));
    assert!(caller_cluster.is_agent_paused("cleanup").await.unwrap());

    let mut retry = request_stop(&request, 20).await;
    authenticated.notified().await;
    assert!(
        tokio::time::timeout(Duration::from_millis(150), &mut retry)
            .await
            .is_err()
    );
    finish.notify_one();
    retry.await.unwrap().unwrap();
    tokio::time::timeout(Duration::ZERO, exited.notified())
        .await
        .unwrap();
    assert!(
        caller_cluster
            .acquire(&caller, "cleanup")
            .await
            .unwrap()
            .is_none()
    );
    eprintln!("retry returned success after owner exit; original timeout left the hold in place");

    caller_cluster
        .resume_agent(&leader, "cleanup")
        .await
        .unwrap();
    let fresh = caller_cluster
        .acquire(&caller, "cleanup")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fresh.epoch(), lease.epoch() + 1);
    assert!(matches!(
        request_stop(&request, 5).await.await.unwrap(),
        Err(RemotePostgresAgentStopError::Lease(
            ClusterError::StaleLease
        ))
    ));
    let mut replay = tonic::Request::new(raddle_grpc::protocol::InvokeRequest {
        contract: StopPausedPostgresAgent::NAME.into(),
        version: StopPausedPostgresAgent::VERSION,
        json: serde_json::to_vec(&serde_json::json!({
            "owner": owner.instance(), "agent": "cleanup", "epoch": lease.epoch(),
        }))
        .unwrap(),
    });
    replay.metadata_mut().insert(
        "authorization",
        format!("Bearer {CREDENTIAL}").parse().unwrap(),
    );
    let rejection = raddle_grpc::protocol::dispatch_client::DispatchClient::new(channel)
        .invoke(replay)
        .await
        .unwrap_err();
    assert_eq!(rejection.code(), Code::FailedPrecondition);
    assert!(!caller_cluster.is_agent_paused("cleanup").await.unwrap());
    caller_cluster.renew(&fresh).await.unwrap();
    eprintln!(
        "a stale control request and a replay to the old endpoint both refused to confirm or change the successor"
    );

    caller_control.shutdown();
    owner_control.shutdown();
    caller_run.await.unwrap().unwrap();
    owner_run.await.unwrap().unwrap();
    caller_cluster.leave(&caller).await.unwrap();
    owner_cluster.leave(&owner).await.unwrap();
    peer_pool.close().await;
}
