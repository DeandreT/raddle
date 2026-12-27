use std::{
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use chrono::Utc;
use raddle::{
    Event, EventDelivery, RuntimeBuilder, SubscriptionName,
    transport::{Transport, TransportError},
    wire::Envelope,
};
use raddle_grpc::postgres_agent::{
    NodeBroadcast, PostgresNodeInbox, PostgresNodeRoutes, broadcast_to_nodes,
};
use raddle_host::Host;
use raddle_messaging::{BusBuilder, MessageContext, TrustedOrigin};
use raddle_postgres::cluster::{AgentSpec, Cluster, ClusterOptions, MemberMode};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::{
    sync::{Semaphore, mpsc},
    time::timeout,
};
use uuid::Uuid;

use super::{NAMESPACE, Ping, WAIT, serve};

impl Event for Ping {
    type Error = Infallible;
}

struct OrdinaryPublisher(Arc<AtomicUsize>);

impl Transport for OrdinaryPublisher {
    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL and loopback gRPC"]
async fn serving_peer_admission_distinguishes_no_subscriber_from_unconfirmed_transport(
    pool: PgPool,
) {
    let options = ClusterOptions::new(
        NAMESPACE,
        &["worker"],
        vec![AgentSpec::new("ordinary", "worker").unwrap()],
    )
    .unwrap();
    let mut members = Vec::new();
    for name in ["sender", "healthy", "no-subscriber", "disconnect"] {
        let connection = PgPoolOptions::new()
            .max_connections(3)
            .connect_with((*pool.connect_options()).clone())
            .await
            .unwrap();
        let cluster = Cluster::connect(connection.clone(), options.clone())
            .await
            .unwrap();
        let node = cluster.register(name, &["worker"]).await.unwrap();
        members.push((cluster, node, connection));
    }
    let sender = members[0].1.instance();
    let healthy = members[1].1.instance();
    let no_subscriber = members[2].1.instance();
    let disconnect = members[3].1.instance();
    let bearer = Uuid::new_v4().to_string();
    let gate = Arc::new(Semaphore::new(0));
    let (processed, mut observations) = mpsc::unbounded_channel();
    let mut peers = BTreeMap::new();
    let mut inboxes = Vec::new();
    let mut hosts = Vec::new();
    for (cluster, node, _) in &members {
        let mut host = Host::new(WAIT).unwrap();
        let member = node.instance();
        let effects = Arc::new(AtomicUsize::new(0));
        let mut runtime = RuntimeBuilder::default();
        if member != no_subscriber {
            let effects = effects.clone();
            runtime
                .subscribe(
                    SubscriptionName::try_new("notice").unwrap(),
                    move |_: EventDelivery<Ping>| {
                        effects.fetch_add(1, Ordering::SeqCst);
                        async { Ok(()) }
                    },
                )
                .unwrap();
        }
        let runtime = runtime.build();
        let (gate, processed) = (gate.clone(), processed.clone());
        let inbox = PostgresNodeInbox::attach(
            &mut host,
            cluster.clone(),
            node.clone(),
            4,
            move |envelope| {
                let (gate, processed) = (gate.clone(), processed.clone());
                let (runtime, effects) = (runtime.clone(), effects.clone());
                async move {
                    gate.acquire().await.unwrap().forget();
                    let before = effects.load(Ordering::SeqCst);
                    let report = runtime.publish(envelope.decode::<Ping>().unwrap()).await;
                    let effects = effects.load(Ordering::SeqCst) - before;
                    assert!(report.is_success());
                    assert_eq!(report.outcomes().len(), effects);
                    processed
                        .send((member, envelope.to_vec().unwrap(), effects))
                        .unwrap();
                    Ok(())
                }
            },
        )
        .unwrap();
        if member != sender {
            peers.insert(
                member,
                serve(&mut host, &inbox, vec![(bearer.clone(), sender)]).await,
            );
        }
        inboxes.push(inbox);
        hosts.push((host.handle(), tokio::spawn(host.run())));
    }

    let origin = TrustedOrigin::authenticated("catalog", "fixture", None).unwrap();
    let ordinary_publishes = Arc::new(AtomicUsize::new(0));
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder
        .remote("ordinary", OrdinaryPublisher(ordinary_publishes.clone()))
        .unwrap();
    builder.route::<Ping>("ordinary").unwrap();
    let bus = builder.build();
    let caller = hosts[0].0.clone();

    for unavailable in [None, Some(disconnect)] {
        if let Some(disconnect) = unavailable {
            let (handle, task) = hosts.pop().unwrap();
            handle.shutdown();
            timeout(WAIT, task).await.unwrap().unwrap().unwrap();
            // Close the actual control endpoint without leaving membership or
            // removing its configured authenticated route.
            assert!(peers.contains_key(&disconnect));
            assert!(members[0].0.members(4).await.unwrap().iter().any(|member| {
                member.instance == disconnect && member.mode == MemberMode::Serving
            }));
        }
        let parent =
            MessageContext::new(origin.clone(), Envelope::encode(&Ping).unwrap(), Utc::now());
        let envelope = parent
            .outgoing(Envelope::encode(&Ping).unwrap(), &BTreeSet::new())
            .unwrap();
        let prepared = envelope.to_vec().unwrap();
        let result = broadcast_to_nodes::<Ping>(
            &bus,
            &caller,
            MessageContext::new(origin.clone(), envelope, Utc::now()),
            Some(PostgresNodeRoutes {
                inbox: &inboxes[0],
                peers: &peers,
                bearer: &bearer,
                rpc_timeout: WAIT,
            }),
        )
        .await
        .unwrap();
        let NodeBroadcast::Cluster(mut report) = result else {
            panic!("configured Balanced host must use authenticated node control");
        };
        let mut queued = vec![sender, healthy, no_subscriber];
        if unavailable.is_none() {
            queued.push(disconnect);
        }
        queued.sort_unstable();
        report.queued.sort_unstable();
        assert_eq!(report.queued, queued);
        assert!(report.unrouted.is_empty());
        assert_eq!(
            report.unconfirmed,
            unavailable.into_iter().collect::<Vec<_>>()
        );
        assert_eq!(ordinary_publishes.load(Ordering::SeqCst), 0);
        assert!(observations.try_recv().is_err());

        gate.add_permits(queued.len());
        let mut processed = Vec::new();
        for _ in &queued {
            let (member, envelope, effects) =
                timeout(WAIT, observations.recv()).await.unwrap().unwrap();
            assert_eq!(envelope, prepared);
            assert_eq!(effects, usize::from(member != no_subscriber));
            processed.push(member);
        }
        processed.sort_unstable();
        assert_eq!(processed, queued);
    }

    // Verify that the ordinary publisher is usable, rather than merely absent.
    bus.publish(&Ping, origin).await.unwrap();
    assert_eq!(ordinary_publishes.load(Ordering::SeqCst), 1);
    for (handle, task) in hosts {
        handle.shutdown();
        timeout(WAIT, task).await.unwrap().unwrap().unwrap();
    }
    for (cluster, node, connection) in members {
        cluster.leave(&node).await.unwrap();
        connection.close().await;
    }
    assert!(observations.try_recv().is_err());
    eprintln!(
        "Serving no-subscriber peer acknowledged and processed identical bytes with zero effects; the disconnected serving peer was unconfirmed while healthy peers admitted; ordinary publication was bypassed."
    );
}
