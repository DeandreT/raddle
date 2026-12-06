//! A remote START receiver can die before taking custody of the assignment.
#![cfg(feature = "postgres-agent-grpc")]
#![allow(clippy::unwrap_used)]

use std::{net::SocketAddr, process::Command, sync::Arc, time::Duration};

use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle_grpc::{AuthenticationError, GrpcBuilder, GrpcClient, Principal};
use raddle_host::{
    Host, PostgresAgentPlacement, PostgresAgentStart, PostgresStartEndpoint,
    RemotePostgresAgentStart, RestartPolicy, ServiceFailure, StartPostgresAgent,
};
use raddle_postgres::{
    Scope,
    cluster::{AgentSpec, Assignment, Cluster, ClusterOptions, LEADER_AGENT, Lease},
};
use sqlx::{ConnectOptions, PgPool, postgres::PgPoolOptions};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::{Mutex, oneshot},
    time::timeout,
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Endpoint, Server};
use uuid::Uuid;

const NAMESPACE: &str = "remote-start-loss";
const PERMISSION: &str = "postgres-agent.start";
const AGENT: &str = "cleanup";
const EXIT_BEFORE_CLAIM: i32 = 39;
const WAIT: Duration = Duration::from_secs(20);

fn options() -> ClusterOptions {
    ClusterOptions::new(
        NAMESPACE,
        &["leader", "worker"],
        vec![
            AgentSpec::leader("leader").unwrap(),
            AgentSpec::new(AGENT, "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(Duration::from_secs(120), Duration::from_secs(90), WAIT)
    .unwrap()
}

async fn control_endpoint(
    host: &mut Host,
    route: PostgresAgentStart,
    leader: Uuid,
    bearer: Uuid,
    exit_before_claim: bool,
) -> SocketAddr {
    let mut runtime = RuntimeBuilder::default();
    PostgresStartEndpoint::new(vec![route])
        .unwrap()
        .register(&mut runtime)
        .unwrap();
    let mut grpc = GrpcBuilder::new(runtime.build(), move |credential: String| async move {
        if credential.parse::<Uuid>().ok() != Some(bearer) {
            return Err(AuthenticationError::Rejected);
        }
        let principal = Principal::new(NAMESPACE, &leader.to_string(), &[PERMISSION]).unwrap();
        if exit_before_claim {
            // Real credential-matched RPC, before the authenticated request
            // can reach the START handler or take the assignment.
            std::process::exit(EXIT_BEFORE_CLAIM);
        }
        Ok(principal)
    });
    grpc.request::<StartPostgresAgent>(PERMISSION).unwrap();
    let service = grpc.build();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let listener = Arc::new(Mutex::new(Some(listener)));
    host.service("control", RestartPolicy::NEVER, move |mut context| {
        let (listener, service) = (listener.clone(), service.clone());
        async move {
            Server::builder()
                .add_service(service)
                .serve_with_incoming_shutdown(
                    TcpListenerStream::new(listener.lock().await.take().unwrap()),
                    async move { context.cancelled().await },
                )
                .await
                .map_err(|_| ServiceFailure::Permanent)
        }
    })
    .unwrap();
    address
}

#[tokio::test]
async fn remote_start_receiver_child() {
    let Ok(url) = std::env::var("RADDLE_REMOTE_START_CHILD_DB") else {
        return;
    };
    timeout(WAIT * 2, async move {
        let pool = PgPoolOptions::new()
            .max_connections(3)
            .connect(&url)
            .await
            .unwrap();
        let cluster = Cluster::connect(pool, options()).await.unwrap();
        let member = cluster.register("first-target", &["worker"]).await.unwrap();
        let mut host = Host::new(WAIT).unwrap();
        let route = host
            .postgres_startable_agent(cluster, member.clone(), AGENT, |_, _| async {
                panic!("the dead receiver claimed START before exiting")
            })
            .unwrap();
        let leader = std::env::var("RADDLE_REMOTE_START_CHILD_LEADER")
            .unwrap()
            .parse()
            .unwrap();
        let bearer = std::env::var("RADDLE_REMOTE_START_CHILD_BEARER")
            .unwrap()
            .parse()
            .unwrap();
        let address = control_endpoint(&mut host, route, leader, bearer, true).await;
        let mut ready =
            TcpStream::connect(std::env::var("RADDLE_REMOTE_START_CHILD_READY").unwrap())
                .await
                .unwrap();
        ready
            .write_all(format!("{} {address}\n", member.instance()).as_bytes())
            .await
            .unwrap();
        drop(ready);
        host.run().await.unwrap();
    })
    .await
    .unwrap();
    panic!("remote target never received START");
}

fn remote(instance: Uuid, address: SocketAddr) -> RemotePostgresAgentStart {
    let channel = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_lazy();
    RemotePostgresAgentStart::new(instance, AGENT, GrpcClient::new(channel))
}

async fn assignment(cluster: &Cluster, name: &str) -> Assignment {
    cluster
        .assignments(16)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.agent == name)
        .unwrap()
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL and loopback gRPC"]
async fn remote_preclaim_exit_leaves_vacancy_for_next_placement_pass(pool: PgPool) {
    sqlx::query("CREATE TABLE effects(owner uuid PRIMARY KEY, epoch bigint NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let cluster = Cluster::connect(pool.clone(), options()).await.unwrap();
    let leader = cluster.register("leader", &["leader"]).await.unwrap();
    let bearer = Uuid::new_v4();
    let ready = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "remote_start_receiver_child", "--nocapture"])
        .env(
            "RADDLE_REMOTE_START_CHILD_DB",
            pool.connect_options().to_url_lossy().to_string(),
        )
        .env(
            "RADDLE_REMOTE_START_CHILD_LEADER",
            leader.instance().to_string(),
        )
        .env("RADDLE_REMOTE_START_CHILD_BEARER", bearer.to_string())
        .env(
            "RADDLE_REMOTE_START_CHILD_READY",
            ready.local_addr().unwrap().to_string(),
        )
        .spawn()
        .unwrap();
    let exited = tokio::task::spawn_blocking(move || child.wait().unwrap());
    let (connection, _) = timeout(WAIT, ready.accept()).await.unwrap().unwrap();
    let mut addresses = String::new();
    timeout(WAIT, BufReader::new(connection).read_line(&mut addresses))
        .await
        .unwrap()
        .unwrap();
    let (first_id, first_address) = addresses.trim().split_once(' ').unwrap();
    let first_id: Uuid = first_id.parse().unwrap();

    let independent = PgPoolOptions::new()
        .max_connections(3)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let target = Cluster::connect(independent.clone(), options())
        .await
        .unwrap();
    let member = target.register("next-target", &["worker"]).await.unwrap();
    let mut host = Host::new(WAIT).unwrap();
    let (committed, observed) = oneshot::channel::<Lease>();
    let committed = Arc::new(Mutex::new(Some(committed)));
    let route = host
        .postgres_startable_agent(target.clone(), member.clone(), AGENT, {
            let (target, independent) = (target.clone(), independent.clone());
            move |mut context, lease| {
                let (target, independent, committed) =
                    (target.clone(), independent.clone(), committed.clone());
                async move {
                    let mut scope = Scope::enroll(independent.begin().await.unwrap());
                    scope.enforce_agent(&target, &lease).await.unwrap();
                    sqlx::query("INSERT INTO effects VALUES($1,$2)")
                        .bind(lease.owner())
                        .bind(lease.epoch())
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    scope.commit(Utc::now()).await.unwrap();
                    committed.lock().await.take().unwrap().send(lease).unwrap();
                    context.cancelled().await;
                    Ok(())
                }
            }
        })
        .unwrap();
    let address = control_endpoint(&mut host, route, leader.instance(), bearer, false).await;
    let handle = host.handle();
    let run = tokio::spawn(host.run());
    let mut evaluator = PostgresAgentPlacement::new(
        cluster.clone(),
        leader.clone(),
        vec![
            remote(first_id, first_address.parse().unwrap()),
            remote(member.instance(), address),
        ],
    );
    let bearer = bearer.to_string();
    let lost = evaluator.tick(&bearer, WAIT).await.unwrap();
    assert!(lost.leader);
    assert_eq!(
        lost.queued, 0,
        "do not route after an unconfirmed START in the same pass"
    );
    assert_eq!(lost.unconfirmed.len(), 1);
    assert_eq!(lost.unconfirmed[0].0, AGENT);
    assert_eq!(
        timeout(WAIT, exited).await.unwrap().unwrap().code(),
        Some(EXIT_BEFORE_CLAIM)
    );
    let vacant = assignment(&cluster, AGENT).await;
    assert_eq!((vacant.owner, vacant.epoch, vacant.live), (None, 0, false));
    let old_leadership = assignment(&cluster, LEADER_AGENT).await;

    // Observe physical exit and original persisted membership separately.
    assert!(
        cluster
            .members(16)
            .await
            .unwrap()
            .iter()
            .any(|member| member.instance == first_id)
    );
    sqlx::query(
        "UPDATE raddle_cluster_members SET expires_at=clock_timestamp()-interval '1 second'
                 WHERE namespace=$1 AND instance=$2",
    )
    .bind(NAMESPACE)
    .bind(first_id)
    .execute(&pool)
    .await
    .unwrap();
    let next = evaluator.tick(&bearer, WAIT).await.unwrap();
    assert!(next.leader && next.unconfirmed.is_empty());
    assert_eq!(next.queued, 1);
    let lease = timeout(WAIT, observed).await.unwrap().unwrap();
    assert_eq!((lease.owner(), lease.epoch()), (member.instance(), 1));
    let still_leading = assignment(&cluster, LEADER_AGENT).await;
    assert_eq!(
        (still_leading.owner, still_leading.epoch),
        (old_leadership.owner, old_leadership.epoch)
    );
    assert_eq!(evaluator.tick(&bearer, WAIT).await.unwrap().queued, 0);
    let effects: Vec<(Uuid, i64)> = sqlx::query_as("SELECT owner,epoch FROM effects")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(effects, [(lease.owner(), 1)]);

    handle.shutdown();
    timeout(WAIT, run).await.unwrap().unwrap().unwrap();
    target.leave(&member).await.unwrap();
    cluster.leave(&leader).await.unwrap();
    independent.close().await;
    eprintln!(
        "remote target exited before claim; one new pass committed on a surviving target without changing leadership"
    );
}
