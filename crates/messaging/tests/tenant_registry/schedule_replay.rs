use chrono::{DateTime, TimeDelta};
use raddle::wire::Codecs;
use raddle_messaging::effects::Outgoing;
use raddle_postgres::{Delivery, DeliveryKind, HandlerFailure, JobStatus, RetryPolicy, Worker};

use super::{
    Arc, BoxFuture, BusBuilder, Duration, Effect, EffectError, Effects, Envelope, HandlerOutput,
    Host, LocalOnlyFlush, LocalQueue, MessageContext, PgPool, QueueMode, QueueSettings, Registry,
    RuntimeBuilder, Scope, ScopedHandler, Store, TrustedOrigin, Utc, Uuid, Write, database, name,
};

struct Schedule {
    child: Envelope,
    due: DateTime<Utc>,
}

impl ScopedHandler<Write> for Schedule {
    type Resources = ();
    type Error = EffectError;
    type Reply = ();

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), EffectError>> {
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        _: &'a Write,
        _: &'a mut (),
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<HandlerOutput<(), ()>, EffectError>> {
        Box::pin(async {
            Ok(HandlerOutput {
                reply: (),
                effects: Effects::returned(Effect::Outgoing(Outgoing {
                    envelope: self.child.clone(),
                    deliveries: vec![Delivery::new(DeliveryKind::Local, "scheduled", self.due)],
                }))?,
            })
        })
    }
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires a disposable PostgreSQL server with isolated databases"]
async fn routed_local_schedule_and_replay_retain_the_authorized_tenant(master: PgPool) {
    let (north_name, north) = database(&master).await;
    let (south_name, south) = database(&master).await;
    let registry = Registry::new(master.clone());
    let north_store = Store::new(north.clone());
    let south_store = Store::new(south.clone());
    for (tenant, store) in [("north", &north_store), ("south", &south_store)] {
        let key = name(tenant);
        registry.register_store(&key, store.clone()).unwrap();
        registry.bind(tenant, None, &key).await.unwrap();
    }

    let (queue, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 4,
        parallelism: 1,
    })
    .unwrap();
    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    runner.attach(&mut host, "tenant-schedules").unwrap();
    let control = host.handle();
    let task = tokio::spawn(host.run());
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.execution_queue(queue).unwrap();
    let bus = builder.build();

    let write = |value| Write {
        id: "same-message".into(),
        value,
        stream: Uuid::nil(),
    };
    let root = Envelope::encode(&write(0))
        .unwrap()
        .with_header("tenant".into(), "untrusted".into())
        .unwrap();
    let child = Envelope::encode(&write(17))
        .unwrap()
        .with_header("tenant".into(), "south".into())
        .unwrap();
    let due = Utc::now();
    let mut jobs = Vec::new();
    for (tenant, at) in [("north", due), ("south", due + TimeDelta::hours(1))] {
        let context = MessageContext::new(
            TrustedOrigin::authenticated(tenant, "api", None).unwrap(),
            root.clone(),
            due,
        );
        let committed = bus
            .execute_tenant::<Write, _>(
                Arc::new(Schedule {
                    child: child.clone(),
                    due: at,
                }),
                context,
                &registry,
                None,
                Arc::new(LocalOnlyFlush),
            )
            .await
            .unwrap();
        assert_eq!(committed.receipt.tenant, tenant);
        let [job] = committed.receipt.jobs.as_slice() else {
            panic!("exactly one scheduled delivery must be committed");
        };
        jobs.push(*job);
    }
    let [north_job, south_job]: [Uuid; 2] = jobs.try_into().unwrap();
    assert_ne!(north_job, south_job);
    assert_eq!(
        north_store
            .inspect("north", north_job)
            .await
            .unwrap()
            .unwrap()
            .message_id,
        child.id()
    );
    assert_eq!(
        south_store
            .inspect("south", south_job)
            .await
            .unwrap()
            .unwrap()
            .message_id,
        child.id()
    );
    assert!(
        north_store
            .claim_for(
                DeliveryKind::Local,
                "scheduled",
                1,
                Duration::from_secs(10),
                due - TimeDelta::seconds(1),
            )
            .await
            .unwrap()
            .is_empty()
    );

    let worker = |store: Store, reject| {
        let mut worker = Worker::new(store, RetryPolicy::default());
        worker
            .handle::<Write, _>("scheduled", Codecs::default(), move |message, scope| {
                Box::pin(async move {
                    assert_eq!(scope.tenant(), Some("north"));
                    assert_eq!(message.value, 17);
                    if reject {
                        return Err(HandlerFailure::Reject);
                    }
                    Ok(())
                })
            })
            .unwrap();
        worker
    };
    assert_eq!(
        worker(north_store.clone(), true).run_once(1).await.unwrap(),
        1
    );
    assert_eq!(
        worker(south_store.clone(), true).run_once(1).await.unwrap(),
        0
    );
    let dead = north_store
        .inspect("north", north_job)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(dead.status, JobStatus::Dead);
    assert_eq!(dead.last_error.as_deref(), Some("rejected"));
    for (store, tenant) in [(&south_store, "north"), (&north_store, "south")] {
        assert!(
            !store
                .replay(tenant, north_job, "operator", "reviewed", Utc::now())
                .await
                .unwrap()
        );
    }
    assert!(
        registry
            .resolve("north", None)
            .await
            .unwrap()
            .replay("north", north_job, "operator", "reviewed", Utc::now())
            .await
            .unwrap()
    );
    assert_eq!(
        worker(north_store.clone(), false)
            .run_once(1)
            .await
            .unwrap(),
        1
    );
    let completed = north_store
        .inspect("north", north_job)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(completed.status, JobStatus::Completed);
    assert_eq!(completed.message_id, child.id());
    assert_eq!(
        south_store
            .inspect("south", south_job)
            .await
            .unwrap()
            .unwrap()
            .attempts,
        0
    );
    for (pool, expected) in [(&north, 1i64), (&south, 0), (&master, 0)] {
        let audits: i64 = sqlx::query_scalar("SELECT count(*) FROM raddle_replay_audit")
            .fetch_one(pool)
            .await
            .unwrap();
        assert_eq!(audits, expected);
    }

    control.shutdown();
    task.await.unwrap().unwrap();
    north.close().await;
    south.close().await;
    for database in [north_name, south_name] {
        sqlx::query(&format!("DROP DATABASE \"{database}\" WITH (FORCE)"))
            .execute(&master)
            .await
            .unwrap();
    }
}
