#![allow(clippy::unwrap_used)]

#[path = "../../tests/outbox/database.rs"]
mod fixture;

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::{Codecs, Envelope};
use raddle_serialization::wolverine::{WolverineDecoded, WolverineMetadata};
use sqlx::MySqlPool;
use uuid::Uuid;

use super::{WolverineMySqlConfig, WolverineMySqlError, WolverineMySqlQueue};
use crate::{
    Store,
    durable::{HandlerFailure, NativeDeliveryState, Outcome, Worker},
    outbox::{Error, NativeQueue},
    wolverine_interop::{
        WolverineMySqlMalformedPolicy, WolverineMySqlPutReading, wolverine_mysql_default_binding,
    },
};

const TENANT: &str = "tenant-a";
const DESTINATION: &str = "interop.readings";
const WAIT: Duration = Duration::from_secs(30);
const POLICY: WolverineMySqlMalformedPolicy = WolverineMySqlMalformedPolicy::RollbackBatch;

fn reading(id: Uuid, now: DateTime<Utc>, sequence: u32) -> Envelope {
    Envelope::with_identity(
        id,
        now,
        &WolverineMySqlPutReading {
            sensor: "sensor-7".to_owned(),
            sequence,
            note: None,
        },
    )
    .unwrap()
}

async fn transport_rows(pool: &MySqlPool, queue: &WolverineMySqlQueue) -> Vec<(String, Vec<u8>)> {
    let table = queue.qualified_ready().unwrap();
    // After a failed poll, wait for the transport locks to release before
    // checking the original rows. A snapshot could see them during rollback.
    tokio::time::timeout(
        WAIT,
        sqlx::query_as(&format!(
            "SELECT id, body FROM {table} ORDER BY timestamp, queue_order FOR UPDATE"
        ))
        .fetch_all(pool),
    )
    .await
    .unwrap()
    .unwrap()
}

fn native_bytes(queue: &WolverineMySqlQueue, body: &[u8]) -> Vec<u8> {
    let WolverineDecoded::Message(decoded) = queue.binding().decode_binary_single(body).unwrap()
    else {
        panic!("expected a Wolverine application frame");
    };
    decoded.envelope.to_vec().unwrap()
}

async fn check_later_custody(same_payload: bool) {
    let pool = fixture::database().await;
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let inbox = store.native_queue(TENANT, DESTINATION).unwrap();
    inbox.provision().await.unwrap();

    let database = pool.connect_options().get_database().unwrap().to_owned();
    let transport = format!("wolverine_transport_{}", Uuid::new_v4().simple());
    let queue = |name| {
        WolverineMySqlQueue::new(
            WolverineMySqlConfig::new(name, "wolverine-mariadb", TENANT, DESTINATION)
                .with_databases("wolverine_app", &transport, &database)
                .with_deterministic_ordering(true),
            wolverine_mysql_default_binding(None).unwrap(),
        )
        .unwrap()
    };
    let source = queue("source");
    let winner = queue("winner");
    source.provision_transport_tables(&pool).await.unwrap();
    winner.provision_transport_tables(&pool).await.unwrap();

    let now = Utc::now();
    let first_id = Uuid::from_u128(0xa1);
    let shared_id = Uuid::from_u128(0xb2);
    let first = reading(first_id, now, 3);
    let original = reading(shared_id, now, 1);
    let winning = reading(shared_id, now, if same_payload { 1 } else { 2 });
    let metadata = WolverineMetadata::default();
    assert!(
        source
            .send(&pool, &original, &metadata, None)
            .await
            .unwrap()
            .inserted
    );
    source
        .poll_into_raddle_inbox(&store, now, 1, POLICY)
        .await
        .unwrap();
    let mut worker = Worker::for_native_queue(&inbox, WAIT).unwrap();
    worker
        .handle::<WolverineMySqlPutReading, _>(Codecs::default(), |_, _| {
            Box::pin(async { Err(HandlerFailure::Reject) })
        })
        .unwrap();
    assert_eq!(
        worker.run_once().await.unwrap(),
        Outcome::DeadLettered(shared_id)
    );
    let failure = inbox.dead_letter(shared_id).await.unwrap().unwrap();
    assert!(inbox.archive_dead_letter(&failure).await.unwrap());
    // Retention is its own committed transaction. Don't wait for a range
    // delete while the intake transaction holds an unrelated ready insert.
    assert_eq!(
        inbox
            .prune_archived_dead_letters(Utc::now() + TimeDelta::seconds(1), 1)
            .await
            .unwrap(),
        1
    );
    assert!(inbox.received(shared_id).await.unwrap().is_none());

    for (queue, envelope) in [(&source, &first), (&source, &original), (&winner, &winning)] {
        assert!(
            queue
                .send(&pool, envelope, &metadata, None)
                .await
                .unwrap()
                .inserted
        );
    }
    let before = transport_rows(&pool, &source).await;
    let winner_before = transport_rows(&pool, &winner).await;
    assert_eq!(before.len(), 2);
    assert_eq!(before[0].0, first_id.to_string());
    assert_eq!(before[1].0, shared_id.to_string());
    assert_eq!(winner_before.len(), 1);
    assert_eq!(winner_before[0].0, shared_id.to_string());
    let winning_bytes = native_bytes(&winner, &winner_before[0].1);
    assert_eq!(
        native_bytes(&source, &before[1].1) == winning_bytes,
        same_payload
    );

    let winner_poll = winner.clone();
    let winner_store = store.clone();
    let result = tokio::time::timeout(
        WAIT,
        source.poll_batch_with(
            &pool,
            now,
            2,
            POLICY,
            true,
            move |connection, message, config| {
                let contender = (message.envelope.id() == shared_id)
                    .then(|| (winner_poll.clone(), winner_store.clone()));
                Box::pin(async move {
                    if let Some((winner, store)) = contender {
                        // The prior native insert and transport delete have run.
                        // The other intake uses a separate transport table and
                        // only the as-yet untouched shared native key.
                        let report = winner
                            .poll_into_raddle_inbox(&store, now, 1, POLICY)
                            .await
                            .unwrap();
                        assert_eq!(report.accepted.len(), 1);
                        assert_eq!(report.accepted[0].row_id, shared_id);
                    } else {
                        assert_eq!(message.envelope.id(), first_id);
                        let (isolation, snapshot_isolation): (String, i32) =
                            sqlx::query_as("SELECT @@tx_isolation, @@innodb_snapshot_isolation")
                                .fetch_one(&mut *connection)
                                .await?;
                        assert_eq!(isolation, "REPEATABLE-READ");
                        assert_eq!(snapshot_isolation, 1);
                    }
                    NativeQueue::stage_ready(
                        connection,
                        &config.trusted_tenant,
                        &config.trusted_destination,
                        &message.envelope,
                    )
                    .await?;
                    Ok(())
                })
            },
        ),
    )
    .await
    .unwrap();

    let after = transport_rows(&pool, &source).await;
    if same_payload {
        assert_eq!(result.unwrap().accepted.len(), 2);
        assert!(after.is_empty());
        assert_eq!(
            inbox.delivery_state(first_id).await.unwrap(),
            Some(NativeDeliveryState::Ready)
        );
    } else {
        assert!(
            matches!(
                result,
                Err(WolverineMySqlError::Outbox(Error::QueueConflict))
            ),
            "{result:?}"
        );
        assert_eq!(after, before);
        assert!(inbox.received(first_id).await.unwrap().is_none());
    }
    assert!(transport_rows(&pool, &winner).await.is_empty());
    assert_eq!(
        inbox.delivery_state(shared_id).await.unwrap(),
        Some(NativeDeliveryState::Ready)
    );
    assert_eq!(
        inbox
            .received(shared_id)
            .await
            .unwrap()
            .unwrap()
            .to_vec()
            .unwrap(),
        winning_bytes
    );
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn later_equal_custody_settles_both_intakes() {
    check_later_custody(true).await;
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn later_conflicting_custody_preserves_transport_and_owner() {
    check_later_custody(false).await;
}
