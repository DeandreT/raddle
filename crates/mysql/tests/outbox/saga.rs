use raddle::wire::Codecs;
use raddle_mysql::{
    durable::{HandlerFailure, NativeDeliveryState, Outcome, SagaState, SagaTransition, Worker},
    outbox::NativeQueue,
};
use serde::{Deserialize, Serialize};

use super::{
    Envelope, MySqlPool, Store, Uuid, WAIT, WireMessage, database,
    recipient::{install_predecessor, installed_migrations},
};

#[path = "saga/lifecycle.rs"]
mod lifecycle;
#[path = "saga/outbox.rs"]
mod outbox;

#[derive(Serialize, Deserialize)]
struct Purchase(u32);

impl SagaState for Purchase {
    const NAME: &'static str = "purchase";
}

#[derive(Serialize, Deserialize)]
struct Change {
    purchase_id: Uuid,
    quantity: u32,
    action: Action,
}

#[derive(Serialize, Deserialize)]
enum Action {
    Start,
    Add,
    Reject,
    Finish,
}

impl WireMessage for Change {
    const NAME: &'static str = "fixture.purchase-change";
    const VERSION: u32 = 1;
}

fn register(queue: &NativeQueue) -> Worker {
    let mut worker = Worker::for_native_queue(queue, WAIT).unwrap();
    worker
        .handle_saga::<Change, Purchase, _, _>(
            Codecs::default(),
            |message| message.purchase_id,
            |message, state, mut scope| {
                Box::pin(async move {
                    assert_eq!(scope.tenant(), "tenant-a");
                    assert_eq!(scope.native_destination(), Some("orders"));
                    let total = match (&message.action, state) {
                        (Action::Start, None) => message.quantity,
                        (Action::Add | Action::Reject, Some(Purchase(total))) => {
                            total + message.quantity
                        }
                        (Action::Finish, Some(Purchase(total))) => total,
                        _ => return Err(HandlerFailure::Reject),
                    };
                    let id = scope.envelope().id();
                    sqlx::query("INSERT INTO saga_effects VALUES (?,?,?)")
                        .bind(id)
                        .bind(message.purchase_id)
                        .bind(total)
                        .execute(scope.connection())
                        .await?;
                    match message.action {
                        Action::Reject => Err(HandlerFailure::Reject),
                        Action::Finish => Ok(SagaTransition::Complete),
                        _ => Ok(SagaTransition::Save(Purchase(total))),
                    }
                })
            },
        )
        .unwrap();
    worker
}

async fn send(store: &Store, queue: &NativeQueue, purchase: Uuid, action: Action, n: u32) -> Uuid {
    let envelope = Envelope::encode(&Change {
        purchase_id: purchase,
        quantity: n,
        action,
    })
    .unwrap()
    .with_header("tenant".into(), "untrusted".into())
    .unwrap();
    let id = envelope.id();
    assert_ne!(id, purchase);
    store
        .outbox_transaction("tenant-a", |mut scope| {
            Box::pin(async move { scope.stage_native("orders", &envelope).await })
        })
        .await
        .unwrap();
    assert_eq!(queue.handoff_once().await.unwrap(), Some(id));
    assert_eq!(queue.admit_once().await.unwrap(), Some(id));
    id
}

async fn state(pool: &MySqlPool, id: Uuid) -> Option<u32> {
    sqlx::query_scalar::<_, String>(
        "SELECT CAST(state AS CHAR) FROM raddle_mysql_sagas
         WHERE tenant='tenant-a' AND kind='purchase' AND correlation_id=?",
    )
    .bind(id)
    .fetch_optional(pool)
    .await
    .unwrap()
    .map(|json| serde_json::from_str::<Purchase>(&json).unwrap().0)
}

async fn effect(pool: &MySqlPool, id: Uuid) -> Option<u32> {
    sqlx::query_scalar("SELECT total FROM saga_effects WHERE envelope_id=?")
        .bind(id)
        .fetch_optional(pool)
        .await
        .unwrap()
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn registered_saga_updates_after_reopen_and_completes_only_its_correlation() {
    let pool = database().await;
    const SAGAS: i64 = 202612030009;
    let expected = install_predecessor(&pool, &[SAGAS]).await;
    assert!(
        installed_migrations(&pool)
            .await
            .iter()
            .any(|(version, success, _)| *version == 202612030014 && *success)
    );
    let store = Store::new(pool.clone());
    let queue = store.native_queue("tenant-a", "orders").unwrap();
    queue.provision().await.unwrap();
    let purchase = Uuid::new_v4();
    let neighbor = Uuid::new_v4();
    let start = send(&store, &queue, purchase, Action::Start, 13).await;
    store.migrate().await.unwrap();
    assert_eq!(installed_migrations(&pool).await, expected);
    println!(
        "preserved {} installed SQLx checksums including 202612030014, added only {SAGAS}",
        expected.len() - 1
    );
    sqlx::query(
        "CREATE TABLE saga_effects (
            envelope_id BINARY(16) PRIMARY KEY, correlation_id BINARY(16) NOT NULL,
            total INT UNSIGNED NOT NULL
         ) ENGINE=InnoDB",
    )
    .execute(&pool)
    .await
    .unwrap();
    let handler = register(&queue);
    assert_eq!(handler.run_once().await.unwrap(), Outcome::Completed(start));
    assert_eq!(state(&pool, purchase).await, Some(13));
    assert_eq!(effect(&pool, start).await, Some(13));
    let start_neighbor = send(&store, &queue, neighbor, Action::Start, 47).await;
    assert_eq!(
        handler.run_once().await.unwrap(),
        Outcome::Completed(start_neighbor)
    );
    let options = pool.connect_options().as_ref().clone();
    pool.close().await;

    let pool = MySqlPool::connect_with(options).await.unwrap();
    let store = Store::new(pool.clone());
    let queue = store.native_queue("tenant-a", "orders").unwrap();
    let handler = register(&queue);
    assert_eq!(state(&pool, purchase).await, Some(13));
    let update = send(&store, &queue, purchase, Action::Add, 7).await;
    assert_eq!(
        handler.run_once().await.unwrap(),
        Outcome::Completed(update)
    );
    assert_eq!(state(&pool, purchase).await, Some(20));
    assert_eq!(effect(&pool, update).await, Some(20));

    let reject = send(&store, &queue, purchase, Action::Reject, 100).await;
    assert_eq!(
        handler.run_once().await.unwrap(),
        Outcome::DeadLettered(reject)
    );
    assert_eq!(state(&pool, purchase).await, Some(20));
    assert_eq!(effect(&pool, reject).await, None);

    // Fail settlement after a successful transition has issued its saga write.
    sqlx::query(
        "CREATE TRIGGER refuse_saga_settlement BEFORE UPDATE ON raddle_mysql_native_queue_items
         FOR EACH ROW BEGIN
             IF NEW.work_state='completed' THEN
                 SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture refuses settlement';
             END IF;
         END",
    )
    .execute(&pool)
    .await
    .unwrap();
    let finish = send(&store, &queue, purchase, Action::Finish, 0).await;
    let Err(raddle_mysql::durable::Error::Database(sqlx::Error::Database(error))) =
        handler.run_once().await
    else {
        panic!("fixture must refuse settlement");
    };
    assert_eq!(error.code().as_deref(), Some("45000"));
    assert_eq!(
        queue.delivery_state(finish).await.unwrap(),
        Some(NativeDeliveryState::Ready)
    );
    assert_eq!(state(&pool, purchase).await, Some(20));
    assert_eq!(effect(&pool, finish).await, None);
    sqlx::query("DROP TRIGGER refuse_saga_settlement")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        handler.run_once().await.unwrap(),
        Outcome::Completed(finish)
    );
    assert_eq!(state(&pool, purchase).await, None);
    assert_eq!(state(&pool, neighbor).await, Some(47));
    assert_eq!(effect(&pool, start_neighbor).await, Some(47));
    assert_eq!(effect(&pool, finish).await, Some(20));
    assert_eq!(handler.run_once().await.unwrap(), Outcome::Idle);
    pool.close().await;
}
