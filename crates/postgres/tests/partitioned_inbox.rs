//! Real PostgreSQL status-local uniqueness and partition transitions.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{TimeDelta, Utc};
use raddle::grouping::{Dispatch, GroupId};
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
async fn promotion_rechecks_incoming_after_retry_keeps_the_due_sibling(pool: PgPool) {
    let retention = Duration::from_secs(60);
    let inbox = Inbox::open(Store::new(pool.clone()), Identity::IdOnly, retention)
        .await
        .unwrap();
    let now = Utc::now();
    let item = Envelope::encode(&Order(42)).unwrap();
    assert!(
        inbox
            .schedule("north", "orders", &item, now, now)
            .await
            .unwrap()
    );
    assert!(inbox.receive("north", "orders", &item, now).await.unwrap());
    sqlx::query("CREATE TABLE effects (id uuid PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();

    // Only the promoter sees this updatable view. Its scan waits inside the
    // statement snapshot, before LockRows can lock the scheduled sibling.
    let peer = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let promoter = Inbox::open(Store::new(peer.clone()), Identity::IdOnly, retention)
        .await
        .unwrap();
    sqlx::query(
        "CREATE TEMP VIEW raddle_partitioned_inbox AS
         SELECT * FROM public.raddle_partitioned_inbox
         WHERE (SELECT true FROM pg_advisory_xact_lock(396, 1))",
    )
    .execute(&peer)
    .await
    .unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&peer)
        .await
        .unwrap();
    let mut gate = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(396, 1)")
        .execute(&mut *gate)
        .await
        .unwrap();
    let retry = async {
        while !sqlx::query_scalar::<_, bool>("SELECT pg_backend_pid() = ANY(pg_blocking_pids($1))")
            .bind(pid)
            .fetch_one(&mut *gate)
            .await
            .unwrap()
        {}
        let retried = inbox
            .handle_once("north", "orders", now, move |attempt, scope| {
                Box::pin(async move {
                    sqlx::query("INSERT INTO effects VALUES ($1)")
                        .bind(attempt.envelope.id())
                        .execute(scope.connection())
                        .await?;
                    Ok(Settlement::RetryAt(now + TimeDelta::minutes(1)))
                })
            })
            .await
            .unwrap();
        assert_eq!(retried, Some(item.id()));
        gate.commit().await.unwrap();
    };
    let (promotion, ()) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(promoter.promote("north", now, 1), retry)
    })
    .await
    .unwrap();
    assert_eq!(
        promotion.unwrap(),
        Promotion {
            promoted: 1,
            superseded: 0
        }
    );
    peer.close().await;
    let rows: Vec<(String, i32)> =
        sqlx::query_as("SELECT state, attempts FROM raddle_partitioned_inbox WHERE message_id=$1")
            .bind(item.id())
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(rows, [("incoming".to_owned(), 0)]);
    let handled = inbox
        .handle_once("north", "orders", now, |attempt, scope| {
            Box::pin(async move {
                sqlx::query("INSERT INTO effects VALUES ($1)")
                    .bind(attempt.envelope.id())
                    .execute(scope.connection())
                    .await?;
                Ok(Settlement::Handled)
            })
        })
        .await
        .unwrap();
    assert_eq!(handled, Some(item.id()));
    let effects: Vec<uuid::Uuid> = sqlx::query_scalar("SELECT id FROM effects")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(effects, [item.id()]);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn failed_poll_preserves_ready_and_scheduled_transport_custody(pool: PgPool) {
    let store = Store::new(pool.clone());
    let inbox = Inbox::open(store.clone(), Identity::IdOnly, Duration::from_secs(60))
        .await
        .unwrap();
    let queue = Queue::new("transport", "orders")
        .unwrap()
        .deterministic()
        .notify_on_ready();
    queue.provision(&pool).await.unwrap();
    let now = Utc::now();
    let due = now + TimeDelta::minutes(1);
    let first = Envelope::encode(&Order(1)).unwrap();
    let original = Envelope::encode(&Order(2)).unwrap();
    let changed = Envelope::with_identity(original.id(), original.created_at(), &Order(3)).unwrap();
    assert!(
        inbox
            .schedule("north", "other", &original, due, now)
            .await
            .unwrap()
    );
    queue.send(&pool, &first).await.unwrap();
    queue.schedule(&pool, &changed, due).await.unwrap();
    assert!(matches!(
        queue
            .poll_into_partitioned(&inbox, "north", "orders", due, 2)
            .await,
        Err(Error::IdentityConflict)
    ));
    // An earlier successful admission and the transport promotion both rolled back.
    let pending: i64 =
        sqlx::query_scalar("SELECT count(*) FROM raddle_partitioned_inbox WHERE state='incoming'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(pending, 0);
    let ready = queue.poll_buffered(&store, now, 2).await.unwrap();
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].id(), first.id());
    let scheduled = queue.poll_buffered(&store, due, 2).await.unwrap();
    assert_eq!(scheduled.len(), 1);
    assert_eq!(scheduled[0].to_vec().unwrap(), changed.to_vec().unwrap());

    let dispatched = first
        .with_dispatch(Dispatch::resolved(Some(GroupId::new("g")), None))
        .unwrap();
    queue.send(&pool, &dispatched).await.unwrap();
    assert!(matches!(
        queue
            .poll_into_partitioned(&inbox, "north", "orders", now, 1)
            .await,
        Err(Error::Wire(_))
    ));
    let recovered = queue.poll_buffered(&store, now, 1).await.unwrap();
    assert_eq!(recovered[0].to_vec().unwrap(), dispatched.to_vec().unwrap());
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn rollback_only_and_failed_handlers_preserve_incoming_until_clean_retry(pool: PgPool) {
    let store = Store::new(pool.clone());
    let now = Utc::now();
    let due = now + TimeDelta::seconds(5);
    let item = Envelope::encode(&Order(1)).unwrap();
    let mut ordinary = store.begin().await.unwrap();
    let jobs = ordinary
        .stage(
            "app",
            "north",
            &item,
            &[Delivery::new(DeliveryKind::Local, "orders", now)],
        )
        .await
        .unwrap();
    ordinary.commit(now).await.unwrap();
    let inbox = Inbox::open(store.clone(), Identity::IdOnly, Duration::from_secs(60))
        .await
        .unwrap();
    store.migrate().await.unwrap();
    sqlx::query("CREATE TABLE effects (id uuid)")
        .execute(&pool)
        .await
        .unwrap();
    assert!(inbox.receive("north", "orders", &item, now).await.unwrap());
    let failed = inbox
        .handle_once("north", "orders", now, |a, scope| {
            Box::pin(async move {
                sqlx::query("INSERT INTO effects VALUES ($1)")
                    .bind(a.envelope.id())
                    .execute(scope.connection())
                    .await?;
                Err(Error::Invalid("declined"))
            })
        })
        .await;
    assert!(matches!(failed, Err(Error::Invalid("declined"))));
    for outcome in [Settlement::Handled, Settlement::RetryAt(due)] {
        let result = inbox
            .handle_once("north", "orders", now, move |a, scope| {
                Box::pin(async move {
                    sqlx::query("INSERT INTO effects VALUES ($1)")
                        .bind(a.envelope.id())
                        .execute(scope.connection())
                        .await?;
                    assert!(
                        scope
                            .stage(
                                "",
                                "north",
                                &a.envelope,
                                &[Delivery::new(DeliveryKind::Remote, "audit", now)]
                            )
                            .await
                            .is_err()
                    );
                    Ok(outcome)
                })
            })
            .await;
        assert!(matches!(result, Err(Error::RollbackOnly)));
    }
    inbox
        .handle_once("north", "orders", now, move |a, scope| {
            Box::pin(async move {
                assert_eq!(a.previous_attempts, 0);
                sqlx::query("INSERT INTO effects VALUES ($1)")
                    .bind(a.envelope.id())
                    .execute(scope.connection())
                    .await?;
                scope
                    .stage(
                        "retry",
                        "north",
                        &a.envelope,
                        &[Delivery::new(DeliveryKind::Remote, "audit", now)],
                    )
                    .await?;
                Ok(Settlement::RetryAt(due))
            })
        })
        .await
        .unwrap();
    assert_eq!(inbox.promote("north", now, 1).await.unwrap().promoted, 0);
    assert_eq!(inbox.promote("north", due, 1).await.unwrap().promoted, 1);
    assert_eq!(
        inbox
            .handle_once("north", "orders", due, |a, _| Box::pin(async move {
                assert_eq!(a.previous_attempts, 1);
                Ok(Settlement::Handled)
            }))
            .await
            .unwrap(),
        Some(item.id())
    );
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM effects")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0);
    let remaining: Vec<uuid::Uuid> = sqlx::query_scalar("SELECT id FROM raddle_jobs")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(remaining, jobs);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn concurrent_admissions_cannot_split_different_content_across_statuses(pool: PgPool) {
    let inbox = Inbox::open(
        Store::new(pool.clone()),
        Identity::IdOnly,
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    let now = Utc::now();
    let first = Envelope::encode(&Order(1)).unwrap();
    let second = Envelope::with_identity(first.id(), first.created_at(), &Order(2)).unwrap();
    let results = tokio::join!(
        inbox.receive("north", "orders", &first, now),
        inbox.schedule("north", "returns", &second, now, now),
    );
    let expected = match results {
        (Ok(true), Err(Error::IdentityConflict)) => first,
        (Err(Error::IdentityConflict), Ok(true)) => second,
        other => panic!("expected exactly one accepted identity, got {other:?}"),
    };
    let stored: Vec<Vec<u8>> = sqlx::query_scalar("SELECT envelope FROM raddle_partitioned_inbox")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(stored, [expected.to_vec().unwrap()]);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn retained_content_changes_only_after_expiry_without_pruning(pool: PgPool) {
    let inbox = Inbox::open(
        Store::new(pool),
        Identity::IdAndDestination,
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    let now = Utc::now();
    let later = now + TimeDelta::seconds(60);
    let item = Envelope::encode(&Order(1)).unwrap();
    let other = Envelope::with_identity(item.id(), item.created_at(), &Order(2)).unwrap();
    assert!(inbox.receive("north", "orders", &item, now).await.unwrap());
    assert!(matches!(
        inbox.receive("north", "orders", &other, now).await,
        Err(Error::IdentityConflict)
    ));
    for (at, accepted, conflicting) in [(now, &item, &other), (later, &other, &item)] {
        if at == later {
            assert!(
                inbox
                    .receive("north", "orders", accepted, at)
                    .await
                    .unwrap()
            );
        }
        assert_eq!(
            inbox
                .handle_once("north", "orders", at, |_, _| Box::pin(async {
                    Ok(Settlement::Handled)
                }))
                .await
                .unwrap(),
            Some(item.id())
        );
        assert!(
            !inbox
                .receive("north", "orders", accepted, at)
                .await
                .unwrap()
        );
        assert!(matches!(
            inbox
                .schedule("north", "orders", conflicting, later, at)
                .await,
            Err(Error::IdentityConflict)
        ));
    }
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
