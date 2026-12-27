//! One owner-addressed joined STOP over the public authenticated gRPC service.
#![cfg(feature = "postgres-agent")]
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use raddle::RuntimeBuilder;
use raddle_grpc::postgres_agent::{PausePostgresAgent, PostgresPauseEndpoint, RemotePostgresAgent};
use raddle_grpc::{AuthenticationError, ClientError, GrpcBuilder, GrpcClient, Principal};
use raddle_host::{Host, ServiceState};
use raddle_postgres::cluster::{AgentSpec, Assignment, Cluster, ClusterOptions};
use sqlx::PgPool;
use tokio::{
    net::TcpListener,
    sync::{Notify, oneshot},
    time::timeout,
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Code,
    transport::{Endpoint, Server},
};
use uuid::Uuid;

const NAMESPACE: &str = "agents";
const AGENT: &str = "held-worker";
const PAUSE: &str = "postgres-agent.pause";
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
async fn remote_pause_waits_for_the_registered_owner_and_rejects_a_stale_stop(pool: PgPool) {
    timeout(Duration::from_secs(45), async {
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
        let cluster = Cluster::connect(pool.clone(), options.clone()).await.unwrap();
        let peer = Cluster::connect(pool, options).await.unwrap();
        let former = peer.register("former", &["leader"]).await.unwrap();
        let current = peer.register("current", &["leader"]).await.unwrap();
        let owner = cluster.register("owner", &["worker"]).await.unwrap();
        let successor = peer.register("successor", &["worker"]).await.unwrap();
        let old_leader = peer.acquire_leadership(&former).await.unwrap().unwrap();
        let owner_lease = cluster.acquire(&owner, AGENT).await.unwrap().unwrap();
        let observed = assignment(&cluster).await;
        let observed_epoch = observed.epoch;

        let mut host = Host::new(WAIT).unwrap();
        let (ready, cancelling, exit) = (
            Arc::new(Notify::new()),
            Arc::new(Notify::new()),
            Arc::new(Notify::new()),
        );
        let handle = host
            .postgres_agent(cluster.clone(), owner_lease, {
                let (ready, cancelling, exit) = (ready.clone(), cancelling.clone(), exit.clone());
                move |mut context, _| {
                    let (ready, cancelling, exit) =
                        (ready.clone(), cancelling.clone(), exit.clone());
                    async move {
                        context.set_ready(true);
                        ready.notify_one();
                        context.cancelled().await;
                        cancelling.notify_one();
                        exit.notified().await;
                        Ok(())
                    }
                }
            })
            .unwrap();
        let host_stop = host.handle();
        let host_task = tokio::spawn(host.run());
        timeout(WAIT, ready.notified()).await.unwrap();

        let [former_token, current_token, wrong_tenant_token] = [(); 3].map(|()| Uuid::new_v4());
        let credentials = [
            (former_token, former.instance(), NAMESPACE),
            (current_token, current.instance(), NAMESPACE),
            (wrong_tenant_token, current.instance(), "other"),
        ];
        let mut runtime = RuntimeBuilder::default();
        PostgresPauseEndpoint::new(vec![handle])
            .unwrap()
            .register_pause(&mut runtime)
            .unwrap();
        let mut grpc = GrpcBuilder::new(runtime.build(), move |bearer: String| {
            let token = bearer.parse::<Uuid>().ok();
            let verified = credentials
                .iter()
                .find(|(credential, _, _)| Some(*credential) == token)
                .copied();
            async move {
                let (_, member, namespace) = verified.ok_or(AuthenticationError::Rejected)?;
                Ok(Principal::new(namespace, &member.to_string(), &[PAUSE]).unwrap())
            }
        });
        grpc.request::<PausePostgresAgent>(PAUSE).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (server_stop, shutdown) = oneshot::channel();
        let server = tokio::spawn(
            Server::builder()
                .add_service(grpc.build())
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = shutdown.await;
                }),
        );
        let channel = Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect_timeout(WAIT)
            .connect()
            .await
            .unwrap();
        let client = GrpcClient::new(channel);
        let mut remote = RemotePostgresAgent::new(owner.instance(), AGENT, client.clone());

        peer.release(&old_leader).await.unwrap();
        let leadership = peer.acquire_leadership(&current).await.unwrap().unwrap();
        for (leader, bearer) in [
            (&old_leader, former_token.to_string()),
            (&leadership, wrong_tenant_token.to_string()),
        ] {
            assert!(matches!(
                remote.pause(NAMESPACE, leader, &observed, &bearer, WAIT).await,
                Err(ClientError::Rpc(status)) if status.code() == Code::FailedPrecondition
            ));
        }
        assert!(!cluster.is_agent_paused(AGENT).await.unwrap());

        let stopping = tokio::spawn(async move {
            let result = remote
                .pause(
                    NAMESPACE,
                    &leadership,
                    &observed,
                    &current_token.to_string(),
                    WAIT,
                )
                .await;
            (remote, leadership, observed, result)
        });
        timeout(WAIT, cancelling.notified()).await.unwrap();
        assert_eq!(cluster.paused_agent_epoch(AGENT).await.unwrap(), Some(observed_epoch));
        assert!(!stopping.is_finished());
        assert!(peer.acquire(&successor, AGENT).await.unwrap().is_none());

        exit.notify_one();
        let (mut remote, leadership, observed, result) = stopping.await.unwrap();
        result.unwrap();
        assert_eq!(host_stop.snapshot().services[0].state, ServiceState::Stopped);
        assert_eq!(peer.paused_agent_epoch(AGENT).await.unwrap(), Some(observed.epoch));
        println!("owner-addressed STOP stayed pending until the registered host joined");

        cluster.leave(&owner).await.unwrap();
        peer.release(&leadership).await.unwrap();
        peer.leave(&current).await.unwrap();
        let new_leader = peer.acquire_leadership(&former).await.unwrap().unwrap();
        assert!(new_leader.epoch() > leadership.epoch());
        assert!(peer.acquire(&successor, AGENT).await.unwrap().is_none());
        peer.resume_agent(&new_leader, AGENT).await.unwrap();
        let replacement = peer.acquire(&successor, AGENT).await.unwrap().unwrap();
        assert!(replacement.epoch() > observed.epoch);

        let mut successor_host = Host::new(WAIT).unwrap();
        let successor_ready = Arc::new(Notify::new());
        successor_host
            .postgres_agent(peer.clone(), replacement, {
                let ready = successor_ready.clone();
                move |mut context, _| {
                    let ready = ready.clone();
                    async move {
                        context.set_ready(true);
                        ready.notify_one();
                        context.cancelled().await;
                        Ok(())
                    }
                }
            })
            .unwrap();
        let successor_stop = successor_host.handle();
        let successor_task = tokio::spawn(successor_host.run());
        timeout(WAIT, successor_ready.notified()).await.unwrap();
        let live = assignment(&peer).await;
        assert_eq!(live.owner, Some(successor.instance()));
        assert!(matches!(
            remote.pause(NAMESPACE, &new_leader, &observed, &former_token.to_string(), WAIT).await,
            Err(ClientError::Rpc(status)) if status.code() == Code::FailedPrecondition
        ));
        let mut wrong_endpoint = RemotePostgresAgent::new(successor.instance(), AGENT, client);
        assert!(matches!(
            wrong_endpoint.pause(NAMESPACE, &new_leader, &live, &former_token.to_string(), WAIT).await,
            Err(ClientError::Rpc(status)) if status.code() == Code::FailedPrecondition
        ));
        assert!(!peer.is_agent_paused(AGENT).await.unwrap());
        assert!(successor_stop.snapshot().ready);
        println!("hold survived owner and leader departure; explicit resume admitted a fresh fenced successor; stale and misaddressed STOP refused");

        drop((remote, wrong_endpoint));
        server_stop.send(()).unwrap();
        server.await.unwrap().unwrap();
        successor_stop.shutdown();
        host_stop.shutdown();
        successor_task.await.unwrap().unwrap();
        host_task.await.unwrap().unwrap();
    })
    .await
    .unwrap();
}
