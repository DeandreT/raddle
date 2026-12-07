//! Native node broadcast across authenticated, independently pooled host runtimes.
#![cfg(feature = "postgres-agent")]
#![allow(clippy::unwrap_used)]

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use raddle::{
    RuntimeBuilder,
    wire::{Envelope, WireMessage},
};
use raddle_grpc::{
    AuthenticationError, GrpcBuilder, GrpcClient, Principal,
    postgres_agent::{PostgresNodeBroadcast, PostgresNodeInbox},
};
use raddle_host::{Host, RestartPolicy, ServiceFailure};
use raddle_postgres::cluster::{AgentSpec, Cluster, ClusterOptions, MemberMode};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::{
    net::TcpListener,
    sync::{Mutex, Semaphore, mpsc},
    time::timeout,
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Endpoint, Server};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(15);
const NAMESPACE: &str = "broadcast";
const PERMISSION: &str = "node.broadcast";

#[cfg(feature = "messaging")]
#[path = "postgres_node_broadcast/after_commit.rs"]
mod after_commit;

#[cfg(feature = "messaging")]
#[path = "postgres_node_broadcast/peer_admission.rs"]
mod peer_admission;

#[derive(Serialize, Deserialize)]
struct Ping;
impl WireMessage for Ping {
    const NAME: &'static str = "test.node-broadcast";
    const VERSION: u32 = 1;
}

async fn serve(
    host: &mut Host,
    inbox: &PostgresNodeInbox,
    identities: Vec<(String, Uuid)>,
) -> GrpcClient {
    let mut runtime = RuntimeBuilder::default();
    inbox.register(&mut runtime).unwrap();
    let mut grpc = GrpcBuilder::new(runtime.build(), move |credential: String| {
        let principal = identities
            .iter()
            .find(|(token, _)| *token == credential)
            .map(|(_, id)| Principal::new(NAMESPACE, &id.to_string(), &[PERMISSION]).unwrap());
        async move { principal.ok_or(AuthenticationError::Rejected) }
    });
    grpc.request::<PostgresNodeBroadcast>(PERMISSION).unwrap();
    let service = grpc.build();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let listener = Arc::new(Mutex::new(Some(listener)));
    host.cluster_service("control", RestartPolicy::NEVER, move |mut context| {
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
    GrpcClient::new(
        Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect_lazy(),
    )
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL and loopback gRPC"]
async fn one_broadcast_enqueues_on_self_and_each_live_peer(pool: PgPool) {
    let options = ClusterOptions::new(
        NAMESPACE,
        &["worker"],
        vec![AgentSpec::new("ordinary", "worker").unwrap()],
    )
    .unwrap();
    let mut members = Vec::new();
    for label in ["first", "second", "third"] {
        let independent = PgPoolOptions::new()
            .max_connections(3)
            .connect_with((*pool.connect_options()).clone())
            .await
            .unwrap();
        let coordinator = Cluster::connect(independent.clone(), options.clone())
            .await
            .unwrap();
        let node = coordinator.register(label, &["worker"]).await.unwrap();
        members.push((coordinator, node, independent));
    }
    let coordinator = members[0].0.clone();
    let warming = coordinator
        .register_with_mode("warming", &["worker"], MemberMode::Warmup)
        .await
        .unwrap();
    let mut host = Host::new(WAIT).unwrap();
    assert!(
        PostgresNodeInbox::attach(&mut host, coordinator.clone(), warming.clone(), 4, |_| {
            std::future::ready(Ok(()))
        })
        .is_err()
    );
    let identities = members
        .iter()
        .map(|(_, node, _)| (Uuid::new_v4().to_string(), node.instance()))
        .collect::<Vec<_>>();
    let gate = Arc::new(Semaphore::new(0));
    let (completed, mut received) = mpsc::unbounded_channel();
    let mut peers = BTreeMap::new();
    let mut inboxes = Vec::new();
    let mut hosts = Vec::new();
    for (coordinator, node, _) in &members {
        let mut host = Host::new(WAIT).unwrap();
        let (gate, completed, id) = (gate.clone(), completed.clone(), node.instance());
        let inbox = PostgresNodeInbox::attach(
            &mut host,
            coordinator.clone(),
            node.clone(),
            4,
            move |envelope| {
                let (gate, completed) = (gate.clone(), completed.clone());
                async move {
                    gate.acquire().await.unwrap().forget();
                    envelope.decode::<Ping>().unwrap();
                    completed.send((id, envelope.id())).unwrap();
                    Ok(())
                }
            },
        )
        .unwrap();
        peers.insert(id, serve(&mut host, &inbox, identities.clone()).await);
        inboxes.push(inbox);
        hosts.push((host.handle(), tokio::spawn(host.run())));
    }
    let bearer = &identities[0].0;
    let mut expected = identities.iter().map(|(_, id)| *id).collect::<Vec<_>>();
    expected.sort_unstable();
    let first = Envelope::encode(&Ping).unwrap();
    let mut report = inboxes[0]
        .broadcast(&first, &peers, bearer, WAIT)
        .await
        .unwrap();
    report.queued.sort_unstable();
    assert_eq!(report.queued, expected);
    assert!(report.unrouted.is_empty() && report.unconfirmed.is_empty());
    assert!(received.try_recv().is_err());
    gate.add_permits(3);
    let mut handled = Vec::new();
    for _ in 0..3 {
        let (node, envelope) = timeout(WAIT, received.recv()).await.unwrap().unwrap();
        assert_eq!(envelope, first.id());
        handled.push(node);
    }
    handled.sort_unstable();
    assert_eq!(handled, expected);

    let (handle, task) = hosts.pop().unwrap();
    handle.shutdown();
    timeout(WAIT, task).await.unwrap().unwrap().unwrap();
    let (departed_cluster, departed, third_pool) = members.pop().unwrap();
    departed_cluster.leave(&departed).await.unwrap();
    third_pool.close().await;
    expected.retain(|id| *id != departed.instance());

    // Keep the departed route in the configuration: membership, not the
    // route list, determines recipients. Keeping the self route is harmless.
    let second = Envelope::encode(&Ping).unwrap();
    let mut report = inboxes[0]
        .broadcast(&second, &peers, bearer, WAIT)
        .await
        .unwrap();
    report.queued.sort_unstable();
    assert_eq!(report.queued, expected);
    assert!(report.unrouted.is_empty() && report.unconfirmed.is_empty());
    gate.add_permits(2);
    let mut handled = Vec::new();
    for _ in 0..2 {
        let (node, envelope) = timeout(WAIT, received.recv()).await.unwrap().unwrap();
        assert_eq!(envelope, second.id());
        handled.push(node);
    }
    handled.sort_unstable();
    assert_eq!(handled, expected);

    coordinator.leave(&warming).await.unwrap();
    for ((handle, task), (coordinator, node, connection)) in hosts.into_iter().zip(members) {
        handle.shutdown();
        timeout(WAIT, task).await.unwrap().unwrap().unwrap();
        coordinator.leave(&node).await.unwrap();
        connection.close().await;
    }
    assert!(received.try_recv().is_err());
    eprintln!(
        "queued once on self and each serving peer before handlers completed; excluded warm-up and the departed member"
    );
}
