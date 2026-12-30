//! A loopback protocol peer simulates topic fan-out and ACK loss. PostgreSQL
//! assignments, inbox workers, transactions and process death are real.
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use raddle::grouping::{Dispatch, GroupId};
use raddle::transport::Transport;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::cluster::{AgentSpec, Cluster, ClusterOptions, Lease};
use raddle_postgres::{RetryPolicy, Store, Worker};
use raddle_pubsub::{
    AssignedTopic, Channel, Code, Custody, Endpoint, Provision, ShardAssignment, TopicShards,
    Topology, TopologyError,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::net::TcpListener;
use tokio::sync::{Notify, oneshot};
use tokio::time::timeout;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Response, Status, transport::Server};
use uuid::Uuid;

use super::protocol::{
    PublishRequest, PublishResponse, PubsubMessage, PullRequest, PullResponse, ReceivedMessage,
};
use super::{Fixture, PublisherServer, SubscriberServer};

const TENANT: &str = "warehouse";
const WAIT: Duration = Duration::from_secs(15);

#[derive(Default)]
pub(super) struct Deliveries {
    pending: VecDeque<(String, PubsubMessage)>,
    held: std::collections::HashMap<String, (String, PubsubMessage)>,
    serial: u32,
    observer: Option<PgPool>,
    lose_ack: bool,
    pause: Option<Arc<Gate>>,
    confirmed: Vec<Uuid>,
}

impl Fixture {
    #[allow(clippy::result_large_err)]
    pub(super) fn route(
        &self,
        request: PublishRequest,
    ) -> Result<Response<PublishResponse>, Status> {
        let mut state = self.0.lock().unwrap();
        let subscriptions: Vec<_> = state
            .subscriptions
            .values()
            .filter(|s| s.topic == request.topic)
            .map(|s| s.name.clone())
            .collect();
        if subscriptions.is_empty() {
            return Err(Status::not_found("unbound topic"));
        }
        let mut ids = vec![];
        let d = &mut state.deliveries;
        for mut message in request.messages {
            d.serial += 1;
            message.message_id = format!("message-{}", d.serial);
            message.publish_time = Some(prost_types::Timestamp {
                seconds: 1_800_000_000,
                nanos: 0,
            });
            ids.push(message.message_id.clone());
            for subscription in &subscriptions {
                d.pending.push_back((subscription.clone(), message.clone()));
            }
        }
        Ok(Response::new(PublishResponse { message_ids: ids }))
    }

    pub(super) async fn receive(
        &self,
        request: PullRequest,
    ) -> Result<Response<PullResponse>, Status> {
        assert_eq!(request.max_messages, 1);
        let (received_messages, pause) = {
            let d = &mut self.0.lock().unwrap().deliveries;
            let mut messages = vec![];
            if let Some(index) = d
                .pending
                .iter()
                .position(|(sub, _)| sub == &request.subscription)
            {
                let entry = d.pending.remove(index).unwrap();
                d.serial += 1;
                let ack_id = format!("handle-{}", d.serial);
                messages.push(ReceivedMessage {
                    ack_id: ack_id.clone(),
                    message: Some(entry.1.clone()),
                    delivery_attempt: 1,
                });
                d.held.insert(ack_id, entry);
            }
            (messages, d.pause.take())
        };
        if let Some(gate) = pause {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        Ok(Response::new(PullResponse { received_messages }))
    }

    pub(super) async fn settle(
        &self,
        sub: String,
        ids: Vec<String>,
        ack: bool,
    ) -> Result<Response<()>, Status> {
        let [id]: [String; 1] = ids.try_into().unwrap();
        let (entry, pool, lose) = {
            let d = &mut self.0.lock().unwrap().deliveries;
            let entry = d.held.remove(&id).unwrap();
            assert_eq!(entry.0, sub);
            if !ack {
                d.pending.push_front(entry);
                return Ok(Response::new(()));
            }
            (
                entry,
                d.observer.clone().unwrap(),
                std::mem::take(&mut d.lose_ack),
            )
        };
        let id: Uuid = entry.1.attributes["id"].parse().unwrap();
        let destination = format!(
            "global-{}",
            sub.rsplit('/')
                .next()
                .unwrap()
                .strip_prefix("orders-")
                .unwrap()
        );
        let stored: Vec<u8> = sqlx::query_scalar(
            "SELECT envelope FROM raddle_jobs WHERE tenant=$1 AND destination=$2
             AND partition_key=$2 AND message_id=$3 AND kind='exclusive-inbox' AND source=$4",
        )
        .bind(TENANT)
        .bind(destination)
        .bind(id)
        .bind(format!("pubsub.pull.{:x}", Sha256::digest(sub.as_bytes())))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(stored, entry.1.data);
        let d = &mut self.0.lock().unwrap().deliveries;
        if lose {
            d.pending.push_front(entry);
            return Err(Status::unavailable("unconfirmed ACK"));
        }
        d.confirmed.push(id);
        Ok(Response::new(()))
    }
}

#[derive(Serialize, Deserialize)]
struct Letter(u32);
impl WireMessage for Letter {
    const NAME: &'static str = "test.letter";
    const VERSION: u32 = 1;
}
fn letter(number: u32, group: &str, key: &str) -> Envelope {
    Envelope::encode(&Letter(number))
        .unwrap()
        .with_dispatch(Dispatch::resolved(
            Some(GroupId::new(group)),
            Some(key.into()),
        ))
        .unwrap()
}

struct Broker {
    fixture: Fixture,
    addr: String,
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
}
impl Broker {
    async fn start() -> Self {
        let fixture = Fixture::default();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let (stop, done) = oneshot::channel();
        let peer = fixture.clone();
        let task = tokio::spawn(async move {
            Server::builder()
                .add_service(PublisherServer::new(peer.clone()))
                .add_service(SubscriberServer::new(peer))
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = done.await;
                })
                .await
        });
        Self {
            fixture,
            addr,
            stop,
            task,
        }
    }
    async fn close(self) {
        self.stop.send(()).unwrap();
        timeout(WAIT, self.task).await.unwrap().unwrap().unwrap();
    }
}

async fn channel(addr: &str) -> Channel {
    Endpoint::from_shared(addr.to_owned())
        .unwrap()
        .connect()
        .await
        .unwrap()
}
async fn routes(addr: &str, project: &str) -> Arc<TopicShards<Letter>> {
    let manager = Topology::new(
        channel(addr).await,
        project,
        "orders",
        format!("Bearer local-{project}").parse().unwrap(),
    )
    .unwrap();
    Arc::new(
        manager
            .sharded_topics("letters", 2, TENANT, Provision::Owned, 30)
            .await
            .unwrap(),
    )
}

#[tokio::test]
async fn numbered_topics_keep_project_subscription_group_and_explicit_key_distinct() {
    let broker = Broker::start().await;
    let a = routes(&broker.addr, "alpha").await;
    let b = routes(&broker.addr, "beta").await;
    let mut seen = [false; 2];
    for n in 0..32 {
        let group = format!("group-{n}");
        let first = letter(n, &group, "one");
        let next = letter(n + 1, &group, "two");
        let slot = a.slot(&first).unwrap();
        seen[slot] = true;
        assert_eq!(b.slot(&next).unwrap(), slot);
        for (project, topology, msg, key) in
            [("alpha", &a, &first, "one"), ("beta", &b, &next, "two")]
        {
            topology
                .publish_scoped("letters", Some(TENANT), msg)
                .await
                .unwrap();
            let state = broker.fixture.0.lock().unwrap();
            let binding = &topology.bindings()[slot];
            let name = format!("orders-letters{}", slot + 1);
            assert_eq!(binding.topic(), format!("projects/{project}/topics/{name}"));
            assert_eq!(
                binding.subscription(),
                format!("projects/{project}/subscriptions/{name}")
            );
            let (sub, wire) = state.deliveries.pending.back().unwrap();
            assert_eq!(sub, binding.subscription());
            assert_eq!(wire.ordering_key, key);
            assert_eq!(wire.data, msg.to_vec().unwrap());
        }
        if seen == [true, true] {
            break;
        }
    }
    assert_eq!(seen, [true, true]);
    let before = broker.fixture.0.lock().unwrap().requests.len();
    assert!(
        a.publish_scoped("letters", Some("other"), &letter(0, "", "key"))
            .await
            .is_err()
    );
    assert!(
        a.publish_scoped(
            "letters",
            Some(TENANT),
            &Envelope::encode(&Letter(0)).unwrap()
        )
        .await
        .is_err()
    );
    assert_eq!(broker.fixture.0.lock().unwrap().requests.len(), before);
    broker
        .fixture
        .0
        .lock()
        .unwrap()
        .subscriptions
        .get_mut(a.bindings()[0].subscription())
        .unwrap()
        .topic = a.bindings()[1].topic().into();
    let manager = Topology::new(
        channel(&broker.addr).await,
        "alpha",
        "orders",
        "Bearer local-alpha".parse().unwrap(),
    )
    .unwrap();
    assert!(matches!(
        manager
            .sharded_topics::<Letter>("letters", 2, TENANT, Provision::Owned, 30)
            .await,
        Err(TopologyError::Drift)
    ));
    drop((manager, a, b));
    broker.close().await;
}

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}

fn options(routes: &TopicShards<Letter>, ttl: u64) -> ClusterOptions {
    let mut specs: Vec<_> = routes
        .bindings()
        .iter()
        .map(|b| AgentSpec::exclusive_inbox(b.destination(), "receiver").unwrap())
        .collect();
    specs.push(AgentSpec::leader("receiver").unwrap());
    ClusterOptions::new("pubsub-letters", &["receiver"], specs)
        .unwrap()
        .with_timing(
            Duration::from_secs(ttl),
            Duration::from_secs(60),
            Duration::from_secs(10),
        )
        .unwrap()
}

async fn prepare(pool: &PgPool, broker: &Broker) {
    Store::new(pool.clone()).migrate().await.unwrap();
    sqlx::query(
        "CREATE TABLE effects (seq bigserial, id uuid PRIMARY KEY, owner uuid, original bytea)",
    )
    .execute(pool)
    .await
    .unwrap();
    broker.fixture.0.lock().unwrap().deliveries.observer = Some(pool.clone());
}
async fn effects(pool: &PgPool) -> Vec<(Uuid, Vec<u8>)> {
    sqlx::query_as("SELECT owner, original FROM effects ORDER BY seq")
        .fetch_all(pool)
        .await
        .unwrap()
}
async fn state(pool: &PgPool, id: Uuid) -> (String, i32, i64) {
    sqlx::query_as("SELECT status, attempts, generation FROM raddle_jobs WHERE message_id=$1")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
}
#[derive(Clone)]
enum Action {
    Normal,
    Hold(Arc<Gate>),
    #[cfg(unix)]
    Crash,
}

async fn listen(
    routes: &Arc<TopicShards<Letter>>,
    index: usize,
    pool: &PgPool,
    cluster: &Cluster,
    lease: &Lease,
    action: Action,
) -> AssignedTopic<Letter> {
    let store = Store::new(pool.clone());
    let policy = RetryPolicy::try_new(
        Duration::from_millis(50),
        Duration::from_millis(100),
        Duration::from_secs(10),
    )
    .unwrap();
    let mut worker = Worker::new(store.clone(), policy);
    let owner = lease.owner();
    worker
        .handle::<Letter, _>(
            routes.bindings()[index].destination(),
            Codecs::default(),
            move |_, scope| {
                let action = action.clone();
                Box::pin(async move {
                    let original = scope.envelope().unwrap().unwrap();
                    sqlx::query("INSERT INTO effects(id,owner,original) VALUES ($1,$2,$3)")
                        .bind(original.id())
                        .bind(owner)
                        .bind(original.to_vec().unwrap())
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    match action {
                        Action::Normal => {}
                        Action::Hold(gate) => {
                            gate.entered.notify_one();
                            gate.release.notified().await;
                        }
                        #[cfg(unix)]
                        Action::Crash => {
                            println!("uncommitted {}", original.id());
                            std::future::pending::<()>().await;
                        }
                    }
                    Ok(())
                })
            },
        )
        .unwrap();
    routes
        .listen(
            index,
            ShardAssignment {
                store,
                worker,
                cluster: cluster.clone(),
                lease: lease.clone(),
            },
        )
        .await
        .unwrap()
}

fn agent(routes: &TopicShards<Letter>, index: usize) -> String {
    raddle_postgres::ExclusiveInbox::agent_name(routes.bindings()[index].destination()).unwrap()
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn durable_slots_fence_transfer_and_retain_custody_across_ack_loss(pool: PgPool) {
    let broker = Broker::start().await;
    prepare(&pool, &broker).await;
    let a = routes(&broker.addr, "alpha").await;
    let b = routes(&broker.addr, "alpha").await;
    let peer = PgPoolOptions::new()
        .max_connections(6)
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let ca = Cluster::connect(pool.clone(), options(&a, 90))
        .await
        .unwrap();
    let cb = Cluster::connect(peer.clone(), options(&b, 90))
        .await
        .unwrap();
    let owner = ca.register("owner", &["receiver"]).await.unwrap();
    let standby = cb.register("standby", &["receiver"]).await.unwrap();
    let leader = ca.acquire_leadership(&owner).await.unwrap().unwrap();
    let head = letter(1, "same", "custom");
    let follower = letter(2, "same", "distinct");
    let index = a.slot(&head).unwrap();
    let neighbor = (0..64)
        .map(|n| letter(3, &format!("other-{n}"), "custom"))
        .find(|m| a.slot(m).unwrap() != index)
        .unwrap();
    let lease = ca
        .acquire_for_start(&leader, &owner, &agent(&a, index))
        .await
        .unwrap()
        .unwrap();
    let other = cb
        .acquire_for_start(&leader, &standby, &agent(&b, 1 - index))
        .await
        .unwrap()
        .unwrap();
    let gate = Arc::new(Gate::default());
    let mut first = listen(&a, index, &pool, &ca, &lease, Action::Hold(gate.clone())).await;
    let mut second = listen(&b, 1 - index, &peer, &cb, &other, Action::Normal).await;
    second.send(&head).await.unwrap();
    // Simulate a misrouted original, then return it to the correct subscription.
    let wrong = a.bindings()[1 - index].subscription();
    {
        let pending = &mut broker.fixture.0.lock().unwrap().deliveries.pending;
        pending.front_mut().unwrap().0 = wrong.into();
    }
    let refused = second.intake().await.unwrap().unwrap();
    assert_eq!(refused.custody, Custody::Invalid);
    refused.settlement.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    {
        let pending = &mut broker.fixture.0.lock().unwrap().deliveries.pending;
        pending.front_mut().unwrap().0 = a.bindings()[index].subscription().into();
    }
    broker.fixture.0.lock().unwrap().deliveries.lose_ack = true;
    let report = first.intake().await.unwrap().unwrap();
    assert_eq!(report.custody, Custody::Committed);
    assert_eq!(report.settlement, Err(Code::Unavailable));
    assert_eq!(state(&pool, head.id()).await, ("ready".into(), 0, 0));
    first.send(&head).await.unwrap();
    let repeated = first.intake().await.unwrap().unwrap();
    assert_eq!(repeated.message_id, report.message_id);
    assert_eq!(repeated.custody, Custody::Committed);
    repeated.settlement.unwrap();
    first.send(&follower).await.unwrap();
    first.send(&neighbor).await.unwrap();
    assert_eq!(broker.fixture.0.lock().unwrap().deliveries.pending.len(), 1);
    let mut contender = listen(&a, index, &pool, &ca, &lease, Action::Normal).await;
    let running = tokio::spawn(async move {
        assert!(first.dispatch(8).await.unwrap());
        first
    });
    timeout(WAIT, gate.entered.notified()).await.unwrap();
    let before = broker.fixture.0.lock().unwrap().requests.len();
    assert!(contender.intake().await.is_err());
    assert!(contender.send(&follower).await.is_err());
    assert_eq!(broker.fixture.0.lock().unwrap().requests.len(), before);
    drop(contender);
    second.intake().await.unwrap().unwrap().settlement.unwrap();
    assert!(second.dispatch(8).await.unwrap());
    assert_eq!(state(&pool, follower.id()).await, ("ready".into(), 0, 0));
    assert_eq!(
        effects(&pool).await,
        [(standby.instance(), neighbor.to_vec().unwrap())]
    );
    gate.release.notify_one();
    let mut old = timeout(WAIT, running).await.unwrap().unwrap();
    let replacement = ca
        .transfer_joined_agent(&leader, &lease, &standby)
        .await
        .unwrap();
    let before = broker.fixture.0.lock().unwrap().requests.len();
    assert!(old.intake().await.is_err());
    assert!(old.send(&letter(4, "same", "key")).await.is_err());
    assert!(old.dispatch(8).await.is_err());
    assert_eq!(broker.fixture.0.lock().unwrap().requests.len(), before);
    let mut next = listen(&b, index, &peer, &cb, &replacement, Action::Normal).await;
    assert!(next.dispatch(8).await.unwrap());
    // The held handler allocated its sequence before the neighbor committed.
    // The earlier visibility check proves the neighbor made progress first.
    assert_eq!(
        effects(&pool).await,
        [
            (owner.instance(), head.to_vec().unwrap()),
            (standby.instance(), neighbor.to_vec().unwrap()),
            (standby.instance(), follower.to_vec().unwrap())
        ]
    );
    assert_eq!(state(&pool, head.id()).await, ("completed".into(), 1, 1));
    // Force a stale in-flight response separately from cooperative handoff.
    let last = letter(5, "same", "key");
    second.send(&last).await.unwrap();
    let pause = Arc::new(Gate::default());
    broker.fixture.0.lock().unwrap().deliveries.pause = Some(pause.clone());
    let pulling = tokio::spawn(async move { next.intake().await.unwrap().unwrap() });
    timeout(WAIT, pause.entered.notified()).await.unwrap();
    cb.release(&replacement).await.unwrap();
    pause.release.notify_one();
    let stale = timeout(WAIT, pulling).await.unwrap().unwrap();
    assert_eq!(stale.custody, Custody::Unavailable);
    stale.settlement.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs WHERE message_id=$1")
            .bind(last.id())
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    let renewed = ca
        .acquire_for_start(&leader, &owner, &agent(&a, index))
        .await
        .unwrap()
        .unwrap();
    let mut recovery = listen(&a, index, &pool, &ca, &renewed, Action::Normal).await;
    recovery
        .intake()
        .await
        .unwrap()
        .unwrap()
        .settlement
        .unwrap();
    assert!(recovery.dispatch(8).await.unwrap());
    assert_eq!(
        effects(&pool).await.last(),
        Some(&(owner.instance(), last.to_vec().unwrap()))
    );
    {
        let state = broker.fixture.0.lock().unwrap();
        assert!(state.deliveries.pending.is_empty() && state.deliveries.held.is_empty());
        assert_eq!(
            state.deliveries.confirmed,
            [head.id(), neighbor.id(), last.id()]
        );
    }
    ca.leave(&owner).await.unwrap();
    cb.leave(&standby).await.unwrap();
    drop((old, second, recovery, a, b));
    peer.close().await;
    broker.close().await;
}

#[cfg(unix)]
mod loss {
    use super::*;
    use sqlx::ConnectOptions;
    use std::io::{BufRead, BufReader};
    use std::os::unix::process::ExitStatusExt;
    use std::process::{Child, Command, Stdio};

    const DB: &str = "RADDLE_PUBSUB_SHARD_CHILD_DB";
    struct Owner(Child);
    impl Drop for Owner {
        fn drop(&mut self) {
            if self.0.try_wait().ok().flatten().is_none() {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
    }
    #[tokio::test]
    #[ignore = "child of the Pub/Sub process loss test"]
    async fn owner() {
        let Ok(url) = std::env::var(DB) else {
            return;
        };
        let pool = PgPool::connect(&url).await.unwrap();
        let a = routes(&std::env::var("RADDLE_PUBSUB_SHARD_PEER").unwrap(), "alpha").await;
        let index = a.slot(&letter(1, "same", "key")).unwrap();
        let cluster = Cluster::connect(pool.clone(), options(&a, 12))
            .await
            .unwrap();
        let node = cluster.register("first", &["receiver"]).await.unwrap();
        let leader = cluster.acquire_leadership(&node).await.unwrap().unwrap();
        let lease = cluster
            .acquire_for_start(&leader, &node, &agent(&a, index))
            .await
            .unwrap()
            .unwrap();
        let mut receiver = listen(&a, index, &pool, &cluster, &lease, Action::Crash).await;
        for _ in 0..2 {
            let report = receiver.intake().await.unwrap().unwrap();
            assert_eq!(report.custody, Custody::Committed);
            report.settlement.unwrap();
        }
        receiver.dispatch(8).await.unwrap();
        panic!("owner exited before process loss");
    }

    #[sqlx::test(migrations = false)]
    #[ignore = "requires disposable PostgreSQL and a child process"]
    async fn committed_original_survives_owner_death_before_effect(pool: PgPool) {
        let broker = Broker::start().await;
        prepare(&pool, &broker).await;
        let a = routes(&broker.addr, "alpha").await;
        let first = letter(1, "same", "key");
        let follower = letter(2, "same", "key");
        let index = a.slot(&first).unwrap();
        for msg in [&first, &follower] {
            a.publish_scoped("letters", Some(TENANT), msg)
                .await
                .unwrap();
        }
        let mut child = Owner(
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "shards::loss::owner", "--ignored", "--nocapture"])
                .env(DB, pool.connect_options().to_url_lossy().as_str())
                .env("RADDLE_PUBSUB_SHARD_PEER", &broker.addr)
                .stdout(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        let stdout = child.0.stdout.take().unwrap();
        let expected = format!("uncommitted {}", first.id());
        let (tx, rx) = oneshot::channel();
        let reader = std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if line == expected {
                    let _ = tx.send(());
                    break;
                }
            }
        });
        timeout(WAIT, rx).await.unwrap().unwrap();
        reader.join().unwrap();
        assert_eq!(
            broker.fixture.0.lock().unwrap().deliveries.confirmed,
            [first.id(), follower.id()]
        );
        assert!(effects(&pool).await.is_empty());
        assert_eq!(state(&pool, first.id()).await, ("active".into(), 1, 1));
        assert_eq!(state(&pool, follower.id()).await, ("ready".into(), 0, 0));
        child.0.kill().unwrap();
        assert_eq!(child.0.wait().unwrap().signal(), Some(9));
        let cluster = Cluster::connect(pool.clone(), options(&a, 12))
            .await
            .unwrap();
        let node = cluster.register("successor", &["receiver"]).await.unwrap();
        let name = agent(&a, index);
        let former = cluster
            .assignments(8)
            .await
            .unwrap()
            .into_iter()
            .find(|r| r.agent == name)
            .unwrap();
        assert!(former.live && cluster.acquire_leadership(&node).await.unwrap().is_none());
        let seconds: f64 = sqlx::query_scalar(
            "SELECT GREATEST(0, EXTRACT(EPOCH FROM
            GREATEST(m.expires_at,j.lease_until)-clock_timestamp()))::float8
            FROM raddle_cluster_members m CROSS JOIN raddle_jobs j
            WHERE m.namespace=$1 AND m.instance=$2 AND j.tenant=$3 AND j.message_id=$4",
        )
        .bind(node.namespace())
        .bind(former.owner.unwrap())
        .bind(TENANT)
        .bind(first.id())
        .fetch_one(&pool)
        .await
        .unwrap();
        let expiry =
            tokio::time::sleep(Duration::from_secs_f64(seconds) + Duration::from_millis(50));
        tokio::pin!(expiry);
        let mut renew = tokio::time::interval(Duration::from_secs(3));
        loop {
            tokio::select! {
                ()=&mut expiry=>break,
                _=renew.tick()=>cluster.heartbeat(&node).await.unwrap(),
            }
        }
        let leader = cluster.acquire_leadership(&node).await.unwrap().unwrap();
        let lease = cluster
            .acquire_for_start(&leader, &node, &name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(lease.epoch(), former.epoch + 1);
        let mut next = listen(&a, index, &pool, &cluster, &lease, Action::Normal).await;
        assert!(next.dispatch(8).await.unwrap());
        assert_eq!(
            effects(&pool).await,
            [(node.instance(), first.to_vec().unwrap())]
        );
        assert_eq!(state(&pool, follower.id()).await, ("ready".into(), 0, 0));
        assert!(next.dispatch(8).await.unwrap());
        assert_eq!(
            effects(&pool).await,
            [
                (node.instance(), first.to_vec().unwrap()),
                (node.instance(), follower.to_vec().unwrap())
            ]
        );
        assert_eq!(state(&pool, first.id()).await, ("completed".into(), 2, 2));
        cluster.leave(&node).await.unwrap();
        drop((next, a));
        broker.close().await;
    }
}
