//! Authenticated START through the ordinary generated Dispatch service.
#![cfg(feature = "postgres-agent")]
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use raddle::RuntimeBuilder;
use raddle_grpc::postgres_agent::{PostgresStartEndpoint, RemotePostgresAgent, StartPostgresAgent};
use raddle_grpc::{AuthenticationError, ClientError, GrpcBuilder, GrpcClient, Principal};
use raddle_host::{Host, HostError, RuntimeMode};
use raddle_postgres::Store;
use raddle_postgres::cluster::{AgentSpec, Assignment, Cluster, ClusterOptions};
use sqlx::PgPool;
use sqlx::types::chrono::Utc;
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::time::timeout;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::Code;
use tonic::transport::{Endpoint, Server};
use uuid::Uuid;

const NAMESPACE: &str = "start-agents";
const AGENT: &str = "start-worker";
const START: &str = "postgres-agent.start";
const WAIT: Duration = Duration::from_secs(10);

async fn assignment(cluster: &Cluster) -> Assignment {
    cluster
        .assignments(10)
        .await
        .unwrap()
        .into_iter()
        .find(|entry| entry.agent == AGENT)
        .unwrap()
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL and loopback gRPC"]
async fn authenticated_remote_start_queues_a_fenced_factory_and_solo_refuses_before_claim(
    pool: PgPool,
) {
    timeout(Duration::from_secs(45), qualify(pool))
        .await
        .unwrap();
}

async fn qualify(pool: PgPool) {
    let options = ClusterOptions::new(
        NAMESPACE,
        &["leader", "worker"],
        vec![
            AgentSpec::leader("leader").unwrap(),
            AgentSpec::new(AGENT, "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(Duration::from_secs(120), Duration::from_secs(90), WAIT)
    .unwrap();
    let cluster = Cluster::connect(pool.clone(), options.clone())
        .await
        .unwrap();
    let observer = Cluster::connect(pool.clone(), options).await.unwrap();
    sqlx::query("CREATE TABLE start_effects (epoch bigint NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let old = cluster.register("old", &["leader"]).await.unwrap();
    let leader = cluster.register("leader", &["leader"]).await.unwrap();
    let destination = cluster.register("destination", &["worker"]).await.unwrap();
    let other = cluster.register("other", &["worker"]).await.unwrap();
    let stale = cluster.acquire_leadership(&old).await.unwrap().unwrap();
    cluster.release(&stale).await.unwrap();
    let leadership = cluster.acquire_leadership(&leader).await.unwrap().unwrap();
    assert_ne!(leader.instance(), destination.instance());
    assert!(leadership.epoch() > stale.epoch());

    let mut solo = Host::with_mode(RuntimeMode::Solo, WAIT).unwrap();
    let solo_stop = solo.handle();
    assert!(matches!(
        solo.postgres_startable_agent(cluster.clone(), destination.clone(), AGENT, |_, _| async {
            panic!("Solo must not run a distributed factory")
        }),
        Err(HostError::ModeDisallows {
            mode: RuntimeMode::Solo,
            service_kind: "cluster"
        })
    ));
    assert!(solo_stop.snapshot().services.is_empty());
    assert_eq!(assignment(&observer).await.owner, None);
    println!("Solo refused registration before any claim or factory");

    let mut host = Host::with_mode(RuntimeMode::Balanced, WAIT).unwrap();
    let stop = host.handle();
    let release = Arc::new(Notify::new());
    let (started, mut entered) = mpsc::channel(1);
    let ready = Arc::new(Notify::new());
    let factory = host
        .postgres_startable_agent(cluster.clone(), destination.clone(), AGENT, {
            let (release, ready, pool, cluster) = (
                release.clone(),
                ready.clone(),
                pool.clone(),
                cluster.clone(),
            );
            move |mut context, lease| {
                let (started, release, ready, pool, cluster) = (
                    started.clone(),
                    release.clone(),
                    ready.clone(),
                    pool.clone(),
                    cluster.clone(),
                );
                async move {
                    started.try_send(lease.clone()).unwrap();
                    release.notified().await;
                    let mut scope = Store::new(pool).begin().await.unwrap();
                    scope.enforce_agent(&cluster, &lease).await.unwrap();
                    sqlx::query("INSERT INTO start_effects(epoch) VALUES ($1)")
                        .bind(lease.epoch())
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    scope.commit(Utc::now()).await.unwrap();
                    context.set_ready(true);
                    ready.notify_one();
                    context.cancelled().await;
                    Ok(())
                }
            }
        })
        .unwrap();
    assert!(PostgresStartEndpoint::new(vec![factory.clone(), factory.clone()]).is_err());
    let [valid, former, wrong_namespace, no_permission] = [(); 4].map(|()| Uuid::new_v4());
    let credentials = [
        (valid, leader.instance(), NAMESPACE, vec![START]),
        (former, old.instance(), NAMESPACE, vec![START]),
        (
            wrong_namespace,
            leader.instance(),
            "another-cluster",
            vec![START],
        ),
        (no_permission, leader.instance(), NAMESPACE, Vec::new()),
    ];
    let mut runtime = RuntimeBuilder::default();
    PostgresStartEndpoint::new(vec![factory])
        .unwrap()
        .register_start(&mut runtime)
        .unwrap();
    let mut grpc = GrpcBuilder::new(runtime.build(), move |bearer: String| {
        let token = bearer.parse::<Uuid>().ok();
        let identity = credentials
            .iter()
            .find(|(credential, _, _, _)| Some(*credential) == token)
            .cloned();
        async move {
            let (_, member, namespace, permissions) =
                identity.ok_or(AuthenticationError::Rejected)?;
            Ok(Principal::new(namespace, &member.to_string(), &permissions).unwrap())
        }
    });
    grpc.request::<StartPostgresAgent>(START).unwrap();
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = socket.local_addr().unwrap();
    let (close, closing) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(grpc.build())
            .serve_with_incoming_shutdown(TcpListenerStream::new(socket), async move {
                let _ = closing.await;
            }),
    );
    let channel = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(WAIT)
        .connect()
        .await
        .unwrap();
    let client = GrpcClient::new(channel);
    let mut remote = RemotePostgresAgent::new(destination.instance(), AGENT, client.clone());
    let mut wrong_owner = RemotePostgresAgent::new(other.instance(), AGENT, client.clone());
    let mut wrong_agent =
        RemotePostgresAgent::new(destination.instance(), "unknown-worker", client);
    for (ticket, token, expected) in [
        (&leadership, Uuid::new_v4(), Code::Unauthenticated),
        (&leadership, no_permission, Code::PermissionDenied),
        (&leadership, wrong_namespace, Code::FailedPrecondition),
        (&stale, former, Code::FailedPrecondition),
        (&leadership, former, Code::FailedPrecondition),
    ] {
        let denied = remote
            .start(NAMESPACE, ticket, &token.to_string(), WAIT)
            .await;
        assert!(matches!(denied, Err(ClientError::Rpc(status)) if status.code() == expected));
    }
    for route in [&mut wrong_owner, &mut wrong_agent] {
        let denied = route
            .start(NAMESPACE, &leadership, &valid.to_string(), WAIT)
            .await;
        assert!(
            matches!(denied, Err(ClientError::Rpc(status)) if status.code() == Code::FailedPrecondition)
        );
    }
    let pending = assignment(&observer).await;
    assert_eq!(
        (pending.owner, pending.epoch, pending.live),
        (None, 0, false)
    );
    assert!(entered.try_recv().is_err());
    assert!(
        remote
            .start(NAMESPACE, &leadership, &valid.to_string(), WAIT)
            .await
            .unwrap()
    );
    let queued = assignment(&observer).await;
    assert_eq!(
        (queued.owner, queued.epoch, queued.live),
        (Some(destination.instance()), 1, true)
    );
    assert!(!stop.snapshot().ready);
    assert!(entered.try_recv().is_err());
    assert!(
        !remote
            .start(NAMESPACE, &leadership, &valid.to_string(), WAIT)
            .await
            .unwrap()
    );

    let worker = tokio::spawn(host.run());
    let lease = entered.recv().await.unwrap();
    assert_eq!(
        (lease.owner(), lease.agent(), lease.epoch()),
        (destination.instance(), AGENT, queued.epoch)
    );
    assert!(!stop.snapshot().ready);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM start_effects")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    release.notify_one();
    ready.notified().await;
    assert!(stop.snapshot().ready);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT epoch FROM start_effects")
            .fetch_all(&pool)
            .await
            .unwrap(),
        [queued.epoch]
    );
    println!(
        "authenticated namespace/issuer/permission/route refusals left no claim; accepted START queued one fenced factory before readiness"
    );

    drop((remote, wrong_owner, wrong_agent));
    close.send(()).unwrap();
    server.await.unwrap().unwrap();
    stop.shutdown();
    worker.await.unwrap().unwrap();
}
