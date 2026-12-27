use std::{sync::Arc, time::Duration};

use chrono::{NaiveDateTime, TimeDelta};
use raddle::wire::Codecs;
use raddle_host::{Host, RestartPolicy, ServiceFailure, ServiceState};
use raddle_mysql::{
    durable::{NativeDeliveryState, Worker},
    outbox::Error,
};

use super::{Envelope, MySqlPool, Order, Store, Uuid, WAIT, database};

async fn database_utc(pool: &MySqlPool) -> NaiveDateTime {
    sqlx::query_scalar("SELECT UTC_TIMESTAMP(6)")
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn persisted_deadline(pool: &MySqlPool, id: Uuid) -> Option<NaiveDateTime> {
    sqlx::query_scalar(
        "SELECT ready_at FROM raddle_mysql_outbox
         WHERE tenant='tenant-a' AND destination='orders' AND delivery='native' AND envelope_id=?",
    )
    .bind(id)
    .fetch_optional(pool)
    .await
    .unwrap()
}

async fn effect(pool: &MySqlPool, id: Uuid) -> Option<(u32, NaiveDateTime)> {
    sqlx::query_as("SELECT quantity, handled_at FROM scheduled_effects WHERE envelope_id=?")
        .bind(id)
        .fetch_optional(pool)
        .await
        .unwrap()
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn hosted_future_native_delivery_survives_store_reopen_and_respects_database_utc() {
    let pool = database().await;
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let queue = store.native_queue("tenant-a", "orders").unwrap();
    queue.provision().await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE scheduled_effects (
             envelope_id BINARY(16) PRIMARY KEY,
             quantity INT UNSIGNED NOT NULL,
             handled_at DATETIME(6) NOT NULL
         ) ENGINE=InnoDB;
         CREATE TABLE scheduled_business (id INT PRIMARY KEY) ENGINE=InnoDB;",
    )
    .execute(&pool)
    .await
    .unwrap();

    let now = database_utc(&pool).await.and_utc();
    let due = now + TimeDelta::seconds(8);
    let later = now + TimeDelta::hours(1);
    let due_original = Envelope::with_identity(Uuid::new_v4(), now, &Order(31))
        .unwrap()
        .with_header("tenant".into(), "untrusted".into())
        .unwrap();
    let control = Envelope::with_identity(Uuid::new_v4(), now, &Order(19)).unwrap();
    let later_original = Envelope::with_identity(Uuid::new_v4(), now, &Order(43)).unwrap();
    let due_id = due_original.id();
    let control_id = control.id();
    let later_id = later_original.id();
    let future = due_original.clone();
    store
        .outbox_transaction::<_, Error, _>("tenant-a", |mut scope| {
            Box::pin(async move {
                sqlx::query("INSERT INTO scheduled_business VALUES (1)")
                    .execute(scope.connection())
                    .await?;
                scope.stage_native_at("orders", &future, due).await?;
                scope.stage_native("orders", &control).await?;
                scope
                    .stage_native_at("orders", &later_original, later)
                    .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    let committed: i32 = sqlx::query_scalar("SELECT id FROM scheduled_business")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(committed, 1);
    assert_eq!(
        persisted_deadline(&pool, due_id).await,
        Some(due.naive_utc())
    );
    assert_eq!(
        persisted_deadline(&pool, later_id).await,
        Some(later.naive_utc())
    );
    assert_eq!(queue.delivery_state(due_id).await.unwrap(), None);
    assert_eq!(effect(&pool, due_id).await, None);
    let options = pool.connect_options().as_ref().clone();
    pool.close().await;

    let pool = MySqlPool::connect_with(options).await.unwrap();
    let store = Store::new(pool.clone());
    let queue = Arc::new(store.native_queue("tenant-a", "orders").unwrap());
    assert_eq!(
        persisted_deadline(&pool, due_id).await,
        Some(due.naive_utc())
    );
    assert!(database_utc(&pool).await < due.naive_utc());
    assert_eq!(queue.delivery_state(due_id).await.unwrap(), None);

    let original_bytes = due_original.to_vec().unwrap();
    let mut worker = Worker::for_native_queue(&queue, WAIT).unwrap();
    worker
        .handle::<Order, _>(Codecs::default(), move |order, mut scope| {
            let original_bytes = original_bytes.clone();
            Box::pin(async move {
                assert_eq!(scope.tenant(), "tenant-a");
                assert_eq!(scope.native_destination(), Some("orders"));
                let id = scope.envelope().id();
                if id == due_id {
                    assert_eq!(scope.envelope().to_vec().unwrap(), original_bytes);
                } else {
                    assert_eq!(id, control_id, "unexpected delivery became ready");
                }
                sqlx::query("INSERT INTO scheduled_effects VALUES (?, ?, UTC_TIMESTAMP(6))")
                    .bind(id)
                    .bind(order.0)
                    .execute(scope.connection())
                    .await?;
                Ok(())
            })
        })
        .unwrap();

    let worker = Arc::new(worker);
    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    let send_queue = Arc::clone(&queue);
    host.service(
        "mysql-native-handoff",
        RestartPolicy::NEVER,
        move |mut context| {
            let queue = Arc::clone(&send_queue);
            async move {
                while !*context.shutdown().borrow() {
                    tokio::time::timeout(WAIT, queue.handoff_once())
                        .await
                        .map_err(|_| ServiceFailure::Transient)?
                        .map_err(|_| ServiceFailure::Transient)?;
                    queue
                        .admit_once()
                        .await
                        .map_err(|_| ServiceFailure::Transient)?;
                    context.set_ready(true);
                    tokio::select! {
                        biased;
                        () = context.cancelled() => break,
                        () = tokio::time::sleep(Duration::from_millis(25)) => {},
                    }
                }
                Ok(())
            }
        },
    )
    .unwrap();
    host.service(
        "mysql-native-recipient",
        RestartPolicy::NEVER,
        move |mut context| {
            let worker = Arc::clone(&worker);
            async move {
                while !*context.shutdown().borrow() {
                    worker
                        .run_once()
                        .await
                        .map_err(|_| ServiceFailure::Transient)?;
                    context.set_ready(true);
                    tokio::select! {
                        biased;
                        () = context.cancelled() => break,
                        () = tokio::time::sleep(Duration::from_millis(25)) => {},
                    }
                }
                Ok(())
            }
        },
    )
    .unwrap();
    let handle = host.handle();
    let mut run = tokio::spawn(host.run());
    let observed = tokio::select! {
        result = &mut run => panic!("host stopped before scheduled handling: {result:?}"),
        result = tokio::time::timeout(WAIT + Duration::from_secs(8), async {
            let mut observed_held = false;
            loop {
                if let Some(control) = effect(&pool, control_id).await {
                    let state = queue.delivery_state(due_id).await.unwrap();
                    let scheduled = effect(&pool, due_id).await;
                    if database_utc(&pool).await < due.naive_utc() {
                        assert_eq!(state, None);
                        assert_eq!(scheduled, None);
                        observed_held = true;
                    }
                    if handle.snapshot().ready && let Some(scheduled) = scheduled {
                        break (control, scheduled, observed_held);
                    }
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }) => result,
    };
    handle.shutdown();
    run.await.unwrap().unwrap();
    let (control, scheduled, observed_held) = observed.unwrap();
    assert!(observed_held);
    assert_eq!(control.0, 19);
    assert!(control.1 < due.naive_utc());
    assert_eq!(scheduled.0, 31);
    assert!(scheduled.1 >= due.naive_utc());
    for id in [control_id, due_id] {
        assert_eq!(
            queue.delivery_state(id).await.unwrap(),
            Some(NativeDeliveryState::Completed)
        );
        assert_eq!(persisted_deadline(&pool, id).await, None);
    }
    assert!(
        handle
            .snapshot()
            .services
            .iter()
            .all(|s| s.state == ServiceState::Stopped)
    );
    assert_eq!(
        persisted_deadline(&pool, later_id).await,
        Some(later.naive_utc())
    );
    assert_eq!(queue.delivery_state(later_id).await.unwrap(), None);
    assert_eq!(effect(&pool, later_id).await, None);
    eprintln!(
        "database UTC: eligible control handled at {}; scheduled deadline {}; original handled at {}; later control still pending until {}",
        control.1, due, scheduled.1, later
    );
    pool.close().await;
}
