//! Real PostgreSQL status-local uniqueness and partition transitions.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{TimeDelta, Utc};
use raddle::wire::{Envelope, WireMessage};
use raddle_postgres::native_queue::Queue;
use raddle_postgres::partitioned_inbox::{Identity, Inbox, Promotion, Settlement};
use raddle_postgres::{Delivery, DeliveryKind, Error, Store};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

#[derive(Deserialize, Serialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "test.partitioned-order";
    const VERSION: u32 = 1;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn id_only_discards_a_parked_retry_for_an_incoming_copy_without_inheriting_attempts(
    pool: PgPool,
) {
    let store = Store::new(pool.clone());
    let retention = Duration::from_secs(60);
    let inbox = Inbox::open(store.clone(), Identity::IdOnly, retention)
        .await
        .unwrap();
    assert!(matches!(
        Inbox::open(store, Identity::IdAndDestination, retention).await,
        Err(Error::Invalid(_))
    ));
    sqlx::query("CREATE TABLE effects (id uuid, attempts integer)")
        .execute(&pool)
        .await
        .unwrap();
    let original = Envelope::encode(&Order(1)).unwrap();
    let other = Envelope::encode(&Order(2)).unwrap();
    let id = original.id();
    let now = Utc::now();
    let due = now + TimeDelta::seconds(10);
    assert!(
        inbox
            .receive("north", "original", &original, now)
            .await
            .unwrap()
    );
    assert!(
        !inbox
            .receive("north", "different", &original, now)
            .await
            .unwrap()
    );
    assert_eq!(
        inbox
            .handle_once("north", "original", now, move |attempt, scope| Box::pin(
                async move {
                    assert_eq!(attempt.envelope.id(), id);
                    sqlx::query("INSERT INTO effects VALUES ($1, 9)")
                        .bind(id)
                        .execute(scope.connection())
                        .await?;
                    Ok(Settlement::RetryAt(due))
                }
            ))
            .await
            .unwrap(),
        Some(id)
    );
    let physical: Vec<(String, i32)> = sqlx::query_as(
        "SELECT tableoid::regclass::text, attempts FROM raddle_partitioned_inbox WHERE message_id=$1"
    ).bind(id).fetch_all(&pool).await.unwrap();
    assert_eq!(physical, [("raddle_partitioned_inbox_scheduled".into(), 1)]);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM effects")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert!(
        inbox
            .receive("north", "replacement", &original, now)
            .await
            .unwrap()
    );
    assert!(
        inbox
            .schedule("north", "original", &other, due, now)
            .await
            .unwrap()
    );
    assert!(
        inbox
            .schedule("south", "original", &original, due, now)
            .await
            .unwrap()
    );
    assert_eq!(
        inbox.promote("north", now, 16).await.unwrap(),
        Promotion::default()
    );
    assert_eq!(
        inbox.promote("north", due, 16).await.unwrap(),
        Promotion {
            promoted: 1,
            superseded: 1
        }
    );
    let second = inbox
        .handle_once("north", "replacement", due, move |attempt, scope| {
            Box::pin(async move {
                assert_eq!(attempt.previous_attempts, 0);
                sqlx::query("INSERT INTO effects VALUES ($1, $2)")
                    .bind(attempt.envelope.id())
                    .bind(attempt.previous_attempts as i32)
                    .execute(scope.connection())
                    .await?;
                Ok(Settlement::Handled)
            })
        })
        .await
        .unwrap();
    assert_eq!(second, Some(id));
    assert!(
        !inbox
            .receive("north", "original", &original, due)
            .await
            .unwrap()
    );
    assert!(
        !inbox
            .schedule("north", "replacement", &original, due, due)
            .await
            .unwrap()
    );
    assert_eq!(
        inbox
            .handle_once("north", "original", due, |_, _| Box::pin(async {
                Ok(Settlement::Handled)
            }))
            .await
            .unwrap(),
        Some(other.id())
    );
    let mut late = due + TimeDelta::seconds(60);
    assert_eq!(inbox.prune_handled("south", late, 16).await.unwrap(), 0);
    assert_eq!(inbox.prune_handled("north", late, 1).await.unwrap(), 1);
    late += TimeDelta::seconds(1);
    assert!(
        inbox
            .receive("north", "original", &original, late)
            .await
            .unwrap()
    );
    assert_eq!(
        inbox.promote("south", late, 16).await.unwrap(),
        Promotion {
            promoted: 1,
            superseded: 0
        }
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn partitioned_queue_ingress_distinguishes_destinations_and_discards_retries_beside_handled(
    pool: PgPool,
) {
    let inbox = Inbox::open(
        Store::new(pool.clone()),
        Identity::IdAndDestination,
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    let queue = Queue::new("transport", "orders").unwrap();
    queue.provision(&pool).await.unwrap();
    let item = Envelope::encode(&Order(9)).unwrap();
    let id = item.id();
    let now = Utc::now();
    let due = now + TimeDelta::seconds(5);
    assert!(
        inbox
            .schedule("north", "orders", &item, due, now)
            .await
            .unwrap()
    );
    assert!(
        inbox
            .schedule("north", "returns", &item, due, now)
            .await
            .unwrap()
    );
    queue.send(&pool, &item).await.unwrap();
    assert_eq!(
        queue
            .poll_into_partitioned(&inbox, "north", "orders", now, 16)
            .await
            .unwrap(),
        1
    );
    let audit = Envelope::encode(&Order(10)).unwrap();
    assert_eq!(
        inbox
            .handle_once("north", "orders", now, move |attempt, scope| Box::pin(
                async move {
                    assert_eq!(attempt.previous_attempts, 0);
                    scope
                        .stage(
                            "recv",
                            "north",
                            &audit,
                            &[Delivery::new(DeliveryKind::Remote, "audit", now)],
                        )
                        .await?;
                    Ok(Settlement::Handled)
                }
            ))
            .await
            .unwrap(),
        Some(id)
    );
    queue.send(&pool, &item).await.unwrap();
    assert_eq!(
        queue
            .poll_into_partitioned(&inbox, "north", "orders", now, 16)
            .await
            .unwrap(),
        1
    );
    assert!(
        inbox
            .handle_once("north", "orders", now, |_, _| Box::pin(async {
                Ok(Settlement::Handled)
            }))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        inbox.promote("north", due, 16).await.unwrap(),
        Promotion {
            promoted: 1,
            superseded: 1
        }
    );
    assert_eq!(
        inbox
            .handle_once("north", "returns", due, |_, _| Box::pin(async {
                Ok(Settlement::Handled)
            }))
            .await
            .unwrap(),
        Some(id)
    );

    // A redelivery that overlaps an uncommitted move to handled can miss the
    // handled filter. Recreate that permitted pair without timer-dependent
    // races, then exercise the actual handling/retirement API.
    sqlx::query(
        "INSERT INTO raddle_partitioned_inbox(tenant,identity_destination,destination,message_id,state,available_at,envelope)
         VALUES('north','orders','orders',$1,'incoming',$2,$3)"
    ).bind(id).bind(due).bind(item.to_vec().unwrap()).execute(&pool).await.unwrap();
    assert_eq!(
        inbox
            .handle_once("north", "orders", due, |_, _| Box::pin(async {
                Ok(Settlement::Handled)
            }))
            .await
            .unwrap(),
        Some(id)
    );
    let states: Vec<(String, String)> = sqlx::query_as(
        "SELECT destination,state FROM raddle_partitioned_inbox WHERE message_id=$1 ORDER BY destination,state"
    ).bind(id).fetch_all(&pool).await.unwrap();
    assert_eq!(
        states,
        [
            ("orders".into(), "handled".into()),
            ("returns".into(), "handled".into())
        ]
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs WHERE kind='remote'")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
}
