use chrono::{DateTime, Utc};
use raddle::wire::{Codecs, Envelope};
use raddle_mysql::{
    Store,
    durable::{NativeDeliveryState, Outcome, Worker},
    outbox::Error,
    wolverine_interop::{
        WolverineMySqlConfig, WolverineMySqlError, WolverineMySqlMalformedPolicy,
        WolverineMySqlPutReading, WolverineMySqlQueue, wolverine_mysql_default_binding,
    },
};
use raddle_serialization::wolverine::{WolverineDecoded, WolverineMetadata};
use sqlx::MySqlPool;
use uuid::Uuid;

use super::{WAIT, database};

const TENANT: &str = "tenant-a";
const DESTINATION: &str = "interop.readings";

async fn fixture() -> (MySqlPool, Store, WolverineMySqlQueue) {
    let pool = database().await;
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    store
        .native_queue(TENANT, DESTINATION)
        .unwrap()
        .provision()
        .await
        .unwrap();
    let config = WolverineMySqlConfig::new("orders", "wolverine-mariadb", TENANT, DESTINATION)
        .with_databases(
            "wolverine_app",
            format!("wolverine_transport_{}", Uuid::new_v4().simple()),
            pool.connect_options().get_database().unwrap(),
        )
        .with_deterministic_ordering(true);
    let binding = wolverine_mysql_default_binding(None).unwrap();
    let queue = WolverineMySqlQueue::new(config, binding).unwrap();
    queue.provision_transport_tables(&pool).await.unwrap();
    (pool, store, queue)
}

fn reading(id: Uuid, now: DateTime<Utc>, sequence: u32) -> Envelope {
    Envelope::with_identity(
        id,
        now,
        &WolverineMySqlPutReading {
            sensor: "sensor-7".into(),
            sequence,
            note: Some("München 🌐".into()),
        },
    )
    .unwrap()
}

async fn send(pool: &MySqlPool, queue: &WolverineMySqlQueue, envelope: &Envelope) {
    let metadata = WolverineMetadata {
        tenant_id: Some("foreign-tenant".into()),
        ..WolverineMetadata::default()
    };
    let sent = queue.send(pool, envelope, &metadata, None).await.unwrap();
    assert!(sent.inserted);
    assert_eq!(sent.id_char36, envelope.id().hyphenated().to_string());
}

fn transport_table(queue: &WolverineMySqlQueue) -> String {
    format!(
        "`{}`.`{}`",
        queue.config().transport_database,
        queue.ready_table()
    )
}

async fn transport_body(
    pool: &MySqlPool,
    queue: &WolverineMySqlQueue,
    id: Uuid,
) -> Option<Vec<u8>> {
    sqlx::query_scalar(&format!(
        "SELECT body FROM {} WHERE id=?",
        transport_table(queue)
    ))
    .bind(id.hyphenated().to_string())
    .fetch_optional(pool)
    .await
    .unwrap()
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn wolverine_intake_commits_before_the_native_worker() {
    let (pool, store, queue) = fixture().await;
    let inbox = store.native_queue(TENANT, DESTINATION).unwrap();
    let now = Utc::now();
    let id = Uuid::new_v4();
    let original = reading(id, now, 42);
    sqlx::query(
        "CREATE TABLE reading_effects (
             envelope_id BINARY(16) PRIMARY KEY, sequence_number INT UNSIGNED NOT NULL
         ) ENGINE=InnoDB",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut worker = Worker::for_native_queue(&inbox, WAIT).unwrap();
    worker
        .handle::<WolverineMySqlPutReading, _>(Codecs::default(), move |message, mut scope| {
            Box::pin(async move {
                assert_eq!(scope.envelope().id(), id);
                assert_eq!(scope.tenant(), TENANT);
                assert_eq!(scope.native_destination(), Some(DESTINATION));
                assert_eq!(message.note.as_deref(), Some("München 🌐"));
                sqlx::query("INSERT INTO reading_effects VALUES (?, ?)")
                    .bind(id)
                    .bind(message.sequence)
                    .execute(scope.connection())
                    .await?;
                Ok(())
            })
        })
        .unwrap();

    send(&pool, &queue, &original).await;
    let binary = transport_body(&pool, &queue, id).await.unwrap();
    let WolverineDecoded::Message(decoded) = queue.binding().decode_binary_single(&binary).unwrap()
    else {
        panic!("expected a Wolverine application frame");
    };
    assert_eq!(
        decoded.metadata.tenant_id.as_deref(),
        Some("foreign-tenant")
    );
    assert_eq!(worker.run_once().await.unwrap(), Outcome::Idle);

    let report = queue
        .poll_into_raddle_inbox(&store, now, 1, WolverineMySqlMalformedPolicy::RollbackBatch)
        .await
        .unwrap();
    assert_eq!(report.oracle_mysql_credit, "none");
    assert_eq!(report.accepted.len(), 1);
    assert_eq!(report.accepted[0].row_id, id);
    assert_eq!(transport_body(&pool, &queue, id).await, None);
    assert_eq!(
        inbox.delivery_state(id).await.unwrap(),
        Some(NativeDeliveryState::Ready)
    );
    assert_eq!(
        inbox.received(id).await.unwrap().unwrap().to_vec().unwrap(),
        decoded.envelope.to_vec().unwrap()
    );
    let before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM reading_effects")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(before, 0);

    assert_eq!(worker.run_once().await.unwrap(), Outcome::Completed(id));
    assert_eq!(
        inbox.delivery_state(id).await.unwrap(),
        Some(NativeDeliveryState::Completed)
    );
    send(&pool, &queue, &original).await;
    let repeated = queue
        .poll_into_raddle_inbox(&store, now, 1, WolverineMySqlMalformedPolicy::RollbackBatch)
        .await
        .unwrap();
    assert_eq!(repeated.accepted.len(), 1);
    assert_eq!(transport_body(&pool, &queue, id).await, None);
    assert_eq!(worker.run_once().await.unwrap(), Outcome::Idle);
    let effects: Vec<(Uuid, u32)> =
        sqlx::query_as("SELECT envelope_id, sequence_number FROM reading_effects")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(effects, [(id, 42)]);

    send(&pool, &queue, &reading(id, now, 43)).await;
    let conflicting_body = transport_body(&pool, &queue, id).await.unwrap();
    assert!(matches!(
        queue
            .poll_into_raddle_inbox(
                &store,
                now,
                1,
                WolverineMySqlMalformedPolicy::DiscardAndRecord
            )
            .await,
        Err(WolverineMySqlError::Outbox(Error::QueueConflict))
    ));
    assert_eq!(
        transport_body(&pool, &queue, id).await,
        Some(conflicting_body)
    );
    assert_eq!(
        inbox.delivery_state(id).await.unwrap(),
        Some(NativeDeliveryState::Completed)
    );
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn failed_wolverine_settlement_rolls_back_the_entire_intake() {
    let (pool, store, queue) = fixture().await;
    let inbox = store.native_queue(TENANT, DESTINATION).unwrap();
    let now = Utc::now();
    let first = Uuid::new_v4();
    let second = Uuid::new_v4();
    send(&pool, &queue, &reading(first, now, 1)).await;
    send(&pool, &queue, &reading(second, now, 2)).await;
    let first_body = transport_body(&pool, &queue, first).await.unwrap();
    let second_body = transport_body(&pool, &queue, second).await.unwrap();

    // Refuse the second delete after both inbox writes and the first delete.
    let trigger = format!(
        "`{}`.`refuse_wolverine_settlement`",
        queue.config().transport_database
    );
    sqlx::query(&format!(
        "CREATE TRIGGER {trigger} BEFORE DELETE ON {} FOR EACH ROW
         BEGIN
             IF OLD.id = '{second}' THEN
                 SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture refuses settlement';
             END IF;
         END",
        transport_table(&queue)
    ))
    .execute(&pool)
    .await
    .unwrap();
    let failure = queue
        .poll_into_raddle_inbox(&store, now, 2, WolverineMySqlMalformedPolicy::RollbackBatch)
        .await;
    let Err(WolverineMySqlError::Database(sqlx::Error::Database(refusal))) = failure else {
        panic!("expected the transport delete refusal: {failure:?}");
    };
    assert_eq!(refusal.code().as_deref(), Some("45000"));
    for (id, body) in [(first, first_body), (second, second_body)] {
        assert_eq!(transport_body(&pool, &queue, id).await, Some(body));
        assert!(inbox.received(id).await.unwrap().is_none());
    }

    sqlx::query(&format!("DROP TRIGGER {trigger}"))
        .execute(&pool)
        .await
        .unwrap();
    let retry = queue
        .poll_into_raddle_inbox(&store, now, 2, WolverineMySqlMalformedPolicy::RollbackBatch)
        .await
        .unwrap();
    assert_eq!(
        retry
            .accepted
            .iter()
            .map(|row| row.row_id)
            .collect::<Vec<_>>(),
        [first, second]
    );
    for id in [first, second] {
        assert_eq!(transport_body(&pool, &queue, id).await, None);
        assert_eq!(
            inbox.delivery_state(id).await.unwrap(),
            Some(NativeDeliveryState::Ready)
        );
    }
    pool.close().await;
}
