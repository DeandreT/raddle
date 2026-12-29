use raddle_host::ServiceState;
use raddle_messaging::RabbitAgentStart;
use raddle_postgres::cluster::{AgentSpec, Cluster, ClusterOptions};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use tokio::sync::mpsc;

use super::{
    BusBuilder, BusError, Connection, Duration, Host, InvokeError, Queue, RabbitReplySettings,
    RuntimeBuilder, Topology, TrustedOrigin, Uuid, WAIT, active, queue_present, route, sleep,
    timeout,
};

async fn wait_queue(uri: &str, queue: &str, present: bool) {
    timeout(WAIT, async {
        while queue_present(uri, queue).await != present {
            sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap();
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable RabbitMQ and PostgreSQL"]
async fn hosted_control_invocation_starts_the_exact_fenced_agent(pool: PgPool) {
    timeout(WAIT * 4, qualify(pool)).await.unwrap();
}

async fn qualify(pool: PgPool) {
    let other = PgPoolOptions::new()
        .max_connections(4)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let options = ClusterOptions::new(
        "rabbit-control",
        &["leader", "worker"],
        vec![
            AgentSpec::leader("leader").unwrap(),
            AgentSpec::new("projection", "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(
        std::time::Duration::from_secs(120),
        std::time::Duration::from_secs(90),
        std::time::Duration::from_secs(10),
    )
    .unwrap();
    let coordinator = Cluster::connect(pool.clone(), options.clone())
        .await
        .unwrap();
    let worker = Cluster::connect(other.clone(), options).await.unwrap();
    let leader = coordinator
        .register("controller", &["leader"])
        .await
        .unwrap();
    let target = worker
        .register("projection-host", &["worker"])
        .await
        .unwrap();
    let previous = coordinator
        .acquire_leadership(&leader)
        .await
        .unwrap()
        .unwrap();
    coordinator.release(&previous).await.unwrap();
    let authority = coordinator
        .acquire_leadership(&leader)
        .await
        .unwrap()
        .unwrap();
    assert!(authority.epoch() > previous.epoch());

    let uri = std::env::var("RADDLE_RABBITMQ_TEST_URI").unwrap();
    let direct = Connection::connect(&uri).await.unwrap();
    let target_connection = Connection::connect(&uri).await.unwrap();
    let prefix = format!("system-{}", Uuid::new_v4().simple());
    let setup = direct.with_identifier_prefix(&prefix).unwrap();
    let control_queue = format!("raddle.control.{}", target.instance());
    let broker_control_queue = format!("{prefix}-{control_queue}");
    let neighbor = format!("{prefix}-neighbor");
    setup
        .declare_topology(
            &Topology::new(
                [],
                [Queue {
                    name: "neighbor".into(),
                    durable: true,
                }],
                [],
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let tenant = coordinator.namespace();
    let caller_origin =
        TrustedOrigin::authenticated(tenant, leader.instance().to_string(), None).unwrap();
    let target_origin =
        TrustedOrigin::authenticated(tenant, target.instance().to_string(), None).unwrap();
    let mut leadership = Host::new(WAIT).unwrap();
    let leadership_stop = leadership.handle();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.timeout(WAIT).unwrap();
    let caller_address = builder
        .rabbitmq(
            &mut leadership,
            "control-replies",
            setup.clone(),
            [
                route("projection-host", &control_queue),
                route("neighbor", "neighbor"),
            ],
            Some(RabbitReplySettings {
                origin: target_origin,
                capacity: 4,
            }),
        )
        .await
        .unwrap();
    builder
        .route::<RabbitAgentStart>("projection-host")
        .unwrap();
    let bus = builder.build();
    let leader_task = tokio::spawn(leadership.run());
    let returned = active(&caller_address).await;

    let (entry, mut entries) = mpsc::channel(1);
    let mut target_host = Host::new(WAIT).unwrap();
    let target_state = target_host.handle();
    let start = target_host
        .postgres_startable_agent(
            worker.clone(),
            target.clone(),
            "projection",
            move |mut ctx, lease| {
                let entry = entry.clone();
                async move {
                    entry.send(lease).await.unwrap();
                    ctx.set_ready(true);
                    ctx.cancelled().await;
                    Ok(())
                }
            },
        )
        .unwrap();
    RabbitAgentStart::attach(
        &mut target_host,
        "rabbit-node-control",
        target_connection.with_identifier_prefix(&prefix).unwrap(),
        [start],
        direct
            .publisher([route(&returned.alias, &returned.queue)])
            .await
            .unwrap(),
        [returned.alias.clone()],
        caller_origin.clone(),
    )
    .unwrap();
    assert!(!queue_present(&uri, &broker_control_queue).await);
    let target_task = tokio::spawn(target_host.run());
    wait_queue(&uri, &broker_control_queue, true).await;

    let delayed = RabbitAgentStart::new(&previous, target.instance(), "projection").unwrap();
    let refused = bus.invoke(delayed, caller_origin.clone()).await;
    assert!(matches!(
        refused,
        Err(InvokeError::Bus(BusError::RemoteFailure))
    ));
    assert!(entries.try_recv().is_err());
    let wrong = RabbitAgentStart::new(&authority, Uuid::new_v4(), "projection").unwrap();
    assert!(matches!(
        bus.invoke(wrong, caller_origin.clone()).await,
        Err(InvokeError::Bus(BusError::RemoteFailure))
    ));
    assert!(entries.try_recv().is_err());
    let start = RabbitAgentStart::new(&authority, target.instance(), "projection").unwrap();
    assert!(
        bus.invoke(start.clone(), caller_origin.clone())
            .await
            .unwrap()
            .queued
    );
    let lease = timeout(WAIT, entries.recv()).await.unwrap().unwrap();
    assert_eq!(
        (lease.agent(), lease.owner(), lease.epoch()),
        ("projection", target.instance(), 1)
    );
    assert!(
        !bus.invoke(start.clone(), caller_origin.clone())
            .await
            .unwrap()
            .queued
    );
    assert!(entries.try_recv().is_err());
    let assignment = coordinator
        .assignments(8)
        .await
        .unwrap()
        .into_iter()
        .find(|state| state.agent == "projection")
        .unwrap();
    assert_eq!(
        (assignment.owner, assignment.epoch, assignment.live),
        (Some(target.instance()), 1, true)
    );
    assert!(
        target_state
            .snapshot()
            .services
            .iter()
            .any(|status| status.name == "rabbit-node-control"
                && status.state == ServiceState::Ready)
    );

    target_connection.close().await.unwrap();
    assert!(target_task.await.unwrap().is_err());
    wait_queue(&uri, &broker_control_queue, false).await;
    assert!(queue_present(&uri, &returned.queue).await);
    assert!(queue_present(&uri, &neighbor).await);
    assert!(!leader_task.is_finished());
    let mut observer = setup.receiver("neighbor", 1).await.unwrap();
    bus.send_to("neighbor", &start, caller_origin)
        .await
        .unwrap();
    let mut delivery = observer.receive(WAIT).await.unwrap().unwrap();
    let envelope = delivery.decode().unwrap();
    assert!(!envelope.headers().contains_key("raddle-reply-to"));
    assert!(!envelope.headers().contains_key("raddle-request-token"));
    envelope.decode::<RabbitAgentStart>().unwrap();
    delivery.complete().await.unwrap();
    observer.close().await.unwrap();
    leadership_stop.shutdown();
    leader_task.await.unwrap().unwrap();
    wait_queue(&uri, &returned.queue, false).await;
    direct.close().await.unwrap();
    worker.release(&lease).await.unwrap();
    coordinator.release(&authority).await.unwrap();
    other.close().await;
    println!(
        "broker control request refused a stale leader epoch and wrong destination, started one real PostgreSQL fenced agent, and reclaimed only the lost node's control queue while its source and application neighbor stayed active"
    );
}
