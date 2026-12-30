//! Registered callback and exclusion controls. Provider settlement is tested by adapters.
#![allow(clippy::unwrap_used)]

use raddle::{
    RuntimeBuilder,
    grouping::{Dispatch, DispatchOptions, GroupId},
    sequencing::SlotSet,
    wire::{Envelope, WireMessage},
};
use raddle_host::{Host, PostgresAgentListener, ServiceFailure};
use raddle_messaging::{
    AssignedNativeAck, BusBuilder, Cancellation, LocalQueue, MessageBus, NativeAckIngress,
    NativeAckProvider, QueueMode, QueueSettings, TrustedOrigin,
};
use raddle_postgres::{
    Store,
    cluster::{AgentSpec, Cluster, ClusterOptions},
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{Notify, mpsc, watch},
    time::timeout,
};

const WAIT: Duration = Duration::from_secs(25);

#[derive(Serialize, Deserialize)]
struct Work(i32);
impl WireMessage for Work {
    const NAME: &'static str = "assigned.native.work";
    const VERSION: u32 = 1;
}

#[derive(Default)]
struct Gates {
    finish: Notify,
    settled: Notify,
    closing: Notify,
    close: Notify,
}

fn origin() -> TrustedOrigin {
    TrustedOrigin::authenticated("tenant", "configured", None).unwrap()
}

fn bus(gates: Arc<Gates>) -> (MessageBus, mpsc::UnboundedReceiver<i32>) {
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    let (tx, rx) = mpsc::unbounded_channel();
    let (queue, _) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 2,
        parallelism: 2,
    })
    .unwrap();
    builder.local("handler", queue).unwrap();
    builder
        .handle("handler", move |Work(value), context| {
            let (tx, gates) = (tx.clone(), gates.clone());
            async move {
                assert_eq!(context.origin(), &origin());
                assert!(context.envelope().dispatch().unwrap().is_resolved());
                tx.send(value).unwrap();
                if value == 1 {
                    gates.finish.notified().await;
                }
                Ok(())
            }
        })
        .unwrap();
    (builder.build(), rx)
}

fn binding(bus: &MessageBus, slot: usize) -> NativeAckIngress {
    topology(bus, "orders", 2, slot)
}

#[tokio::test]
async fn native_ack_requires_supported_physical_slots_and_inline_handlers_at_binding() {
    use raddle_messaging::BusError;
    use raddle_postgres::cluster::{ClusterError, NativeSlot};

    let slots = SlotSet::new("orders", 2).unwrap();
    assert!(matches!(
        NativeSlot::new("postgres", &slots, 0),
        Err(ClusterError::Invalid(_))
    ));
    let register = |builder: &mut BusBuilder, name: &str, mode, handler: bool| {
        let (queue, _) = LocalQueue::new(QueueSettings {
            mode,
            capacity: 2,
            parallelism: 1,
        })
        .unwrap();
        builder.local(name, queue).unwrap();
        if handler {
            builder
                .handle(name, |_: Work, _| async {
                    panic!("binding must not admit work")
                })
                .unwrap();
        }
    };
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    register(&mut builder, "inline", QueueMode::Inline, true);
    register(&mut builder, "buffered", QueueMode::Buffered, true);
    register(&mut builder, "unregistered", QueueMode::Inline, false);
    let bus = builder.build();
    let mut unmanaged = BusBuilder::serverless(RuntimeBuilder::default().build());
    register(&mut unmanaged, "inline", QueueMode::Inline, true);
    let unmanaged = unmanaged.build();
    for provider in [
        NativeAckProvider::RabbitMq,
        NativeAckProvider::Pulsar,
        NativeAckProvider::StandardSqs,
    ] {
        let bind = |bus: &MessageBus, name: &str, slot| {
            bus.bind_native_ack(name, origin(), provider, slots.clone(), slot, |_| {
                panic!("no delivery at startup")
            })
        };
        assert_ne!(
            bind(&bus, "inline", 0).unwrap().agent(),
            bind(&bus, "inline", 1).unwrap().agent()
        );
        for (target, name, slot) in [
            (&bus, "inline", 2),
            (&bus, "buffered", 0),
            (&bus, "unregistered", 0),
            (&unmanaged, "inline", 0),
        ] {
            assert!(matches!(
                bind(target, name, slot),
                Err(BusError::Invalid(_))
            ));
        }
    }
}

fn topology(bus: &MessageBus, base: &str, count: usize, slot: usize) -> NativeAckIngress {
    bus.bind_native_ack(
        "handler",
        origin(),
        NativeAckProvider::StandardSqs,
        SlotSet::new(base, count).unwrap(),
        slot,
        |e| e.decode::<Work>().is_ok_and(|w| w.0 >= 0),
    )
    .unwrap()
}

fn work(slot: usize, value: i32) -> Envelope {
    let slots = SlotSet::new("orders", 2).unwrap();
    let envelope = Envelope::encode(&Work(value)).unwrap();
    let group = (0..100)
        .map(|i| GroupId::new(format!("group-{i}")))
        .find(|g| slots.slot("tenant", Some(g), envelope.id()) == slot)
        .unwrap();
    envelope
        .with_dispatch(Dispatch::resolved(Some(group), None))
        .unwrap()
}

async fn connect(pool: &PgPool, bus: &MessageBus) -> Cluster {
    let options = ClusterOptions::new(
        "native",
        &["worker"],
        vec![
            AgentSpec::leader("worker").unwrap(),
            AgentSpec::new(binding(bus, 0).agent(), "worker").unwrap(),
            AgentSpec::new(binding(bus, 1).agent(), "worker").unwrap(),
            AgentSpec::new(topology(bus, "orders", 4, 2).agent(), "worker").unwrap(),
            AgentSpec::new(topology(bus, "spare", 1, 0).agent(), "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(WAIT + WAIT, WAIT, Duration::from_secs(4))
    .unwrap();
    Cluster::connect(pool.clone(), options).await.unwrap()
}

struct Input(AssignedNativeAck, Arc<Gates>);
impl PostgresAgentListener for Input {
    async fn run(&mut self, mut stop: watch::Receiver<bool>) -> Result<(), ServiceFailure> {
        self.0.check().await.unwrap();
        self.0
            .dispatch(work(0, 1), &Cancellation::new())
            .await
            .unwrap();
        stop.wait_for(|v| *v).await.unwrap();
        // Even a finished callback cannot admit a successor before settlement.
        assert!(
            self.0
                .dispatch(work(0, 2), &Cancellation::new())
                .await
                .is_err()
        );
        self.1.settled.notified().await;
        self.0.settled();
        Ok(())
    }
    async fn withdraw(self) -> Result<(), ServiceFailure> {
        self.1.closing.notify_one();
        self.1.close.notified().await;
        self.0.into_retirement().unwrap().withdraw().await.unwrap();
        Ok(())
    }
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL"]
async fn slot_outlives_lease_until_joined_close(pool: PgPool) {
    timeout(WAIT, async {
        Store::new(pool.clone()).migrate().await.unwrap();
        let gates = Arc::new(Gates::default());
        let (bus, mut calls) = bus(gates.clone());
        let cluster = connect(&pool, &bus).await;
        let first = cluster.register("first", &["worker"]).await.unwrap();
        let next = cluster.register("next", &["worker"]).await.unwrap();
        let leader = cluster.acquire_leadership(&first).await.unwrap().unwrap();
        let binding0 = binding(&bus, 0);
        let mut host = Host::new(WAIT).unwrap();
        let route = host.postgres_startable_listener(cluster.clone(), first.clone(), binding0.agent(), {
            let (cluster, binding0, gates) = (cluster.clone(), binding0.clone(), gates.clone());
            move |lease, _| {
                let (binding, cluster, gates) = (binding0.clone(), cluster.clone(), gates.clone());
                async move { Ok(Input(binding.activate(cluster, lease).await.unwrap().unwrap(), gates)) }
            }
        }).unwrap();
        let handle = host.handle();
        let task = tokio::spawn(host.run());
        assert!(route.request(&leader).await.unwrap());
        assert_eq!(calls.recv().await, Some(1));
        handle.shutdown();
        sqlx::query("UPDATE raddle_cluster_agents SET lease_until=clock_timestamp() WHERE namespace='native' AND name=$1")
            .bind(binding0.agent()).execute(&pool).await.unwrap();
        let new = cluster.acquire(&next, binding0.agent()).await.unwrap().unwrap();
        assert_eq!(new.epoch(), 2);
        let claim = || binding0.activate(cluster.clone(), new.clone());
        assert!(claim().await.unwrap().is_none());
        let sibling = binding(&bus, 1);
        let other = cluster.acquire(&next, sibling.agent()).await.unwrap().unwrap();
        let mut independent = sibling.activate(cluster.clone(), other).await.unwrap().unwrap();
        independent.dispatch(work(1, 3), &Cancellation::new()).await.unwrap();
        assert_eq!(calls.recv().await, Some(3));
        independent.settled();
        independent.into_retirement().unwrap().withdraw().await.unwrap();
        gates.finish.notify_one();
        gates.settled.notify_one();
        gates.closing.notified().await;
        assert!(claim().await.unwrap().is_none());
        assert!(calls.try_recv().is_err());
        gates.close.notify_one();
        task.await.unwrap().unwrap();
        let mut resumed = claim().await.unwrap().unwrap();
        resumed.dispatch(work(0, 2), &Cancellation::new()).await.unwrap();
        assert_eq!(calls.recv().await, Some(2));
        resumed.settled();
        resumed.into_retirement().unwrap().withdraw().await.unwrap();
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM raddle_jobs").fetch_one(&pool).await.unwrap();
        assert_eq!(count, 0);
    }).await.unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL"]
async fn delayed_and_unsupported_deliveries_never_enter(pool: PgPool) {
    Store::new(pool.clone()).migrate().await.unwrap();
    let (bus, mut calls) = bus(Arc::default());
    let cluster = connect(&pool, &bus).await;
    let node = cluster.register("one", &["worker"]).await.unwrap();
    let input = binding(&bus, 0);
    let lease = cluster
        .acquire(&node, input.agent())
        .await
        .unwrap()
        .unwrap();
    assert!(
        binding(&bus, 1)
            .activate(cluster.clone(), lease.clone())
            .await
            .is_err()
    );
    let mut assigned = input
        .activate(cluster.clone(), lease.clone())
        .await
        .unwrap()
        .unwrap();
    assert!(
        input
            .activate(cluster.clone(), lease.clone())
            .await
            .unwrap()
            .is_none()
    );
    let cancel = Cancellation::new();
    assert!(
        bus.bind_inline_ingress("handler", origin())
            .unwrap()
            .dispatch(work(0, 2), &cancel)
            .await
            .is_err()
    );
    let group = work(0, 2).dispatch().unwrap().group().cloned();
    for invalid in [
        work(1, 2),
        work(0, -1),
        Envelope::encode(&Work(2)).unwrap(),
        work(0, 2)
            .with_dispatch(Dispatch::explicit(DispatchOptions {
                group: group.clone(),
                partition_key: None,
            }))
            .unwrap(),
        work(0, 2)
            .with_dispatch(Dispatch::resolved(group, Some("key".into())))
            .unwrap(),
        work(0, 2)
            .with_dispatch(Dispatch::resolved(None, None))
            .unwrap(),
    ] {
        assert!(assigned.dispatch(invalid, &cancel).await.is_err());
        assigned.settled();
    }
    assigned.check().await.unwrap();
    cluster.release(&lease).await.unwrap();
    let fresh = cluster
        .acquire(&node, input.agent())
        .await
        .unwrap()
        .unwrap();
    assert!(assigned.dispatch(work(0, 2), &cancel).await.is_err());
    assert!(calls.try_recv().is_err());
    assert!(assigned.check().await.is_err());
    drop(assigned);
    assert!(input.activate(cluster, fresh).await.unwrap().is_none());
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL"]
async fn incompatible_counts_cannot_split_custody(pool: PgPool) {
    use raddle_postgres::cluster::ClusterError;
    Store::new(pool.clone()).migrate().await.unwrap();
    let (bus, _calls) = bus(Arc::default());
    let cluster = connect(&pool, &bus).await;
    let one = cluster.register("one", &["worker"]).await.unwrap();
    let two = cluster.register("two", &["worker"]).await.unwrap();
    let small = binding(&bus, 0);
    let large = topology(&bus, "orders", 4, 2);
    let same = topology(&bus, "orders", 4, 0);
    assert_eq!(small.agent(), same.agent());
    let first = cluster.acquire(&one, small.agent()).await.unwrap().unwrap();
    let third = cluster.acquire(&two, large.agent()).await.unwrap().unwrap();
    assert!(matches!(
        large.activate(cluster.clone(), first.clone()).await,
        Err(ClusterError::StaleLease)
    ));
    let held = small
        .activate(cluster.clone(), first.clone())
        .await
        .unwrap()
        .unwrap();
    for (binding, lease) in [(&same, first), (&large, third.clone())] {
        assert!(matches!(
            binding.activate(cluster.clone(), lease).await,
            Err(ClusterError::ConfigurationConflict)
        ));
    }
    let sibling = binding(&bus, 1);
    let second = cluster
        .acquire(&two, sibling.agent())
        .await
        .unwrap()
        .unwrap();
    let parallel = sibling
        .activate(cluster.clone(), second)
        .await
        .unwrap()
        .unwrap();
    held.check().await.unwrap();
    parallel
        .into_retirement()
        .unwrap()
        .withdraw()
        .await
        .unwrap();
    held.into_retirement().unwrap().withdraw().await.unwrap();
    assert!(matches!(
        large.activate(cluster, third).await,
        Err(ClusterError::ConfigurationConflict)
    ));
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL"]
async fn failed_withdrawal_retains_only_exact_release(pool: PgPool) {
    Store::new(pool.clone()).migrate().await.unwrap();
    let (bus, _calls) = bus(Arc::default());
    let cluster = connect(&pool, &bus).await;
    let node = cluster.register("one", &["worker"]).await.unwrap();
    let input = binding(&bus, 0);
    let lease = cluster
        .acquire(&node, input.agent())
        .await
        .unwrap()
        .unwrap();
    let claim = || input.activate(cluster.clone(), lease.clone());
    let retiring = claim().await.unwrap().unwrap().into_retirement().unwrap();
    // Force a database-side failure only in this test's private database.
    sqlx::raw_sql(
        "CREATE FUNCTION refuse_release() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'release refused'; END; $$;
        CREATE TRIGGER refuse BEFORE DELETE ON raddle_native_slot_grants
        FOR EACH ROW EXECUTE FUNCTION refuse_release()",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(retiring.withdraw().await.is_err());
    assert!(claim().await.unwrap().is_none());
    sqlx::query("DROP TRIGGER refuse ON raddle_native_slot_grants")
        .execute(&pool)
        .await
        .unwrap();
    retiring.withdraw().await.unwrap();
    // The first DELETE may have committed without delivering its reply.
    retiring.withdraw().await.unwrap();
    let successor = claim().await.unwrap().unwrap();
    retiring.withdraw().await.unwrap();
    successor.check().await.unwrap();
    successor
        .into_retirement()
        .unwrap()
        .withdraw()
        .await
        .unwrap();
}

#[cfg(target_os = "linux")]
mod loss {
    use super::*;
    use raddle_postgres::cluster::NativeSlotChild;
    use sqlx::ConnectOptions;
    use std::{
        io::{BufRead, BufReader, Read, Write},
        os::unix::process::ExitStatusExt,
        process::{Child, Command, Stdio},
    };

    const DB: &str = "RADDLE_NATIVE_SLOT_CHILD_DB";

    struct Owned(Child);
    impl Drop for Owned {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    #[tokio::test]
    #[ignore = "child of supervised_loss"]
    async fn worker() {
        let Ok(url) = std::env::var(DB) else { return };
        let mut bytes = Vec::new();
        std::io::stdin().read_to_end(&mut bytes).unwrap();
        let original = Envelope::from_slice(&bytes, Default::default()).unwrap();
        let pool = PgPool::connect(&url).await.unwrap();
        let (bus, mut calls) = bus(Arc::default());
        let cluster = connect(&pool, &bus).await;
        let node = cluster.register("child", &["worker"]).await.unwrap();
        let input = binding(&bus, 0);
        let lease = cluster
            .acquire(&node, input.agent())
            .await
            .unwrap()
            .unwrap();
        let mut grant = input
            .activate(cluster.clone(), lease)
            .await
            .unwrap()
            .unwrap();
        let mut additional = Vec::new();
        for extra in [binding(&bus, 1), topology(&bus, "spare", 1, 0)] {
            let extra_lease = cluster
                .acquire(&node, extra.agent())
                .await
                .unwrap()
                .unwrap();
            additional.push(
                extra
                    .activate(cluster.clone(), extra_lease)
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
        let mut task =
            tokio::spawn(async move { grant.dispatch(original, &Cancellation::new()).await });
        assert_eq!(calls.recv().await, Some(1));
        // Losing every SQL connection does not release a running callback.
        pool.close().await;
        println!("callback entered");
        assert!(timeout(WAIT + WAIT, &mut task).await.is_ok());
        panic!("callback returned before termination");
    }

    #[sqlx::test(migrations = false)]
    #[ignore = "requires disposable PostgreSQL and supervised Linux child"]
    async fn supervised_loss(pool: PgPool) {
        Store::new(pool.clone()).migrate().await.unwrap();
        let gates = Arc::new(Gates::default());
        let (bus, mut calls) = bus(gates.clone());
        let cluster = connect(&pool, &bus).await;
        let input = binding(&bus, 0);
        let original = work(0, 1);
        let mut child = Owned(
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "loss::worker", "--ignored", "--nocapture"])
                .env(DB, pool.connect_options().to_url_lossy().as_str())
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        child
            .0
            .stdin
            .take()
            .unwrap()
            .write_all(&original.to_vec().unwrap())
            .unwrap();
        let out = child.0.stdout.take().unwrap();
        timeout(
            WAIT,
            tokio::task::spawn_blocking(move || {
                assert!(
                    BufReader::new(out)
                        .lines()
                        .any(|line| line.unwrap().ends_with("callback entered"))
                );
            }),
        )
        .await
        .unwrap()
        .unwrap();
        let mut observed = NativeSlotChild::observe(&cluster, input.agent(), &mut child.0)
            .await
            .unwrap();
        let sibling = binding(&bus, 1);
        let spare = topology(&bus, "spare", 1, 0);
        observed.observe_slot(sibling.agent()).await.unwrap();
        assert!(observed.release_after_exit().await.is_err());
        let node = cluster.register("next", &["worker"]).await.unwrap();
        let expired = sqlx::query(
            "UPDATE raddle_cluster_agents SET lease_until=clock_timestamp()
            WHERE namespace='native' AND owner IS NOT NULL AND name IN ($1,$2,$3)",
        )
        .bind(input.agent())
        .bind(sibling.agent())
        .bind(spare.agent())
        .execute(&pool)
        .await
        .unwrap();
        assert_eq!(expired.rows_affected(), 3);
        let lease = cluster
            .acquire(&node, input.agent())
            .await
            .unwrap()
            .unwrap();
        assert!(
            input
                .activate(cluster.clone(), lease.clone())
                .await
                .unwrap()
                .is_none()
        );
        observed.kill().unwrap();
        assert_eq!(observed.wait().unwrap().signal(), Some(9));
        assert!(observed.observe_slot(spare.agent()).await.is_err());
        assert!(
            input
                .activate(cluster.clone(), lease.clone())
                .await
                .unwrap()
                .is_none()
        );
        observed.release_after_exit().await.unwrap();
        let sibling_lease = cluster
            .acquire(&node, sibling.agent())
            .await
            .unwrap()
            .unwrap();
        let second = sibling
            .activate(cluster.clone(), sibling_lease)
            .await
            .unwrap()
            .unwrap();
        let spare_lease = cluster
            .acquire(&node, spare.agent())
            .await
            .unwrap()
            .unwrap();
        assert!(
            spare
                .activate(cluster.clone(), spare_lease)
                .await
                .unwrap()
                .is_none()
        );
        let mut recovered = input.activate(cluster, lease).await.unwrap().unwrap();
        observed.release_after_exit().await.unwrap();
        second.check().await.unwrap();
        second.into_retirement().unwrap().withdraw().await.unwrap();
        gates.finish.notify_one();
        recovered
            .dispatch(original, &Cancellation::new())
            .await
            .unwrap();
        assert_eq!(calls.recv().await, Some(1));
        recovered.check().await.unwrap();
        recovered.settled();
        recovered
            .into_retirement()
            .unwrap()
            .withdraw()
            .await
            .unwrap();
    }
}
