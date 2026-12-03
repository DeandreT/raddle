use std::time::Duration;

use raddle::transport::{Transport, TransportError};
use raddle_mysql::outbox::{Outcome, Worker};
use tokio::sync::{mpsc, oneshot};

use super::{BusinessError, Envelope, MySqlPool, Order, Store, Uuid, WireMessage, database};

const WAIT: Duration = Duration::from_secs(15);
const RETRY_DELAY: Duration = Duration::from_millis(10);

struct Attempt {
    tenant: String,
    destination: String,
    contract: String,
    id: Uuid,
    bytes: Vec<u8>,
    confirm: oneshot::Sender<Result<(), TransportError>>,
}

struct ControlledSender(mpsc::Sender<Attempt>);

impl Transport for ControlledSender {
    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        panic!("the worker must supply the trusted tenant");
    }

    async fn publish_scoped(
        &self,
        destination: &str,
        tenant: Option<&str>,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        let (confirm, result) = oneshot::channel();
        self.0
            .send(Attempt {
                tenant: tenant.unwrap().into(),
                destination: destination.into(),
                contract: envelope.contract().into(),
                id: envelope.id(),
                bytes: envelope.to_vec().unwrap(),
                confirm,
            })
            .await
            .unwrap();
        result.await.unwrap()
    }
}

async fn business_writes(pool: &MySqlPool) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM remote_purchases")
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn staged(
    pool: &MySqlPool,
    tenant: &str,
    destination: &str,
    id: Uuid,
) -> Vec<(String, Vec<u8>)> {
    sqlx::query_as(
        "SELECT CAST(delivery AS CHAR), envelope FROM raddle_mysql_outbox
         WHERE tenant=? AND destination=? AND envelope_id=? ORDER BY delivery",
    )
    .bind(tenant.as_bytes())
    .bind(destination.as_bytes())
    .bind(id)
    .fetch_all(pool)
    .await
    .unwrap()
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn remote_outbox_waits_for_scoped_confirmation_without_settling_neighbors() {
    let pool = database().await;
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::query("CREATE TABLE remote_purchases (id BINARY(16) PRIMARY KEY) ENGINE=InnoDB")
        .execute(&pool)
        .await
        .unwrap();
    let queue = store.native_queue("tenant-a", "orders").unwrap();
    queue.provision().await.unwrap();
    let original = Envelope::encode(&Order(31))
        .unwrap()
        .with_header("tenant".into(), "tenant-b".into())
        .unwrap()
        .with_header("destination".into(), "returns".into())
        .unwrap();
    let id = original.id();
    let original_bytes = original.to_vec().unwrap();
    let (sender, mut attempts) = mpsc::channel(2);
    let publisher = Worker::try_new(
        store.clone(),
        ControlledSender(sender.clone()),
        WAIT,
        RETRY_DELAY,
    )
    .unwrap();

    for decision in [Err(BusinessError::Declined), Ok(())] {
        let commits = decision.is_ok();
        let envelope = original.clone();
        let result = store
            .outbox_transaction("tenant-a", |mut scope| {
                Box::pin(async move {
                    sqlx::query("INSERT INTO remote_purchases VALUES (?)")
                        .bind(id)
                        .execute(scope.connection())
                        .await?;
                    scope.stage("orders", &envelope).await?;
                    decision
                })
            })
            .await;
        assert_eq!(result.is_ok(), commits);
        assert_eq!(business_writes(&pool).await, i64::from(commits));
        if !commits {
            assert!(staged(&pool, "tenant-a", "orders", id).await.is_empty());
            assert_eq!(
                publisher.run_once_for("tenant-a", "orders").await.unwrap(),
                Outcome::Idle
            );
            assert!(matches!(
                attempts.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ));
        }
    }

    let native = Envelope::with_identity(id, original.created_at(), &Order(47)).unwrap();
    let native_bytes = native.to_vec().unwrap();
    let same_id_neighbor = original.clone();
    store
        .outbox_transaction::<_, BusinessError, _>("tenant-a", |mut scope| {
            Box::pin(async move {
                scope.stage_native("orders", &native).await?;
                scope.stage("returns", &same_id_neighbor).await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    let other_tenant = original.clone();
    store
        .outbox_transaction::<_, BusinessError, _>("tenant-b", |mut scope| {
            Box::pin(async move {
                scope.stage("orders", &other_tenant).await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    let options = pool.connect_options().as_ref().clone();
    pool.close().await;

    let pool = MySqlPool::connect_with(options).await.unwrap();
    let store = Store::new(pool.clone());
    let queue = store.native_queue("tenant-a", "orders").unwrap();
    let publisher =
        Worker::try_new(store.clone(), ControlledSender(sender), WAIT, RETRY_DELAY).unwrap();
    let both = [
        ("remote".into(), original_bytes.clone()),
        ("native".into(), native_bytes.clone()),
    ];
    assert_eq!(business_writes(&pool).await, 1);
    for answer in [Err(TransportError::Rejected), Ok(())] {
        // Wait for the retry deadline using database UTC; never edit it in the fixture.
        tokio::time::timeout(WAIT, async {
            loop {
                let eligible: bool = sqlx::query_scalar(
                    "SELECT ready_at<=UTC_TIMESTAMP(6) FROM raddle_mysql_outbox
                     WHERE tenant='tenant-a' AND destination='orders' AND delivery='remote'
                           AND envelope_id=?",
                )
                .bind(id)
                .fetch_one(&pool)
                .await
                .unwrap();
                if eligible {
                    break;
                }
                tokio::time::sleep(RETRY_DELAY).await;
            }
        })
        .await
        .unwrap();
        let mut poll = Box::pin(publisher.run_once_for("tenant-a", "orders"));
        let send = tokio::select! {
            result = &mut poll => panic!("publication returned before confirmation: {result:?}"),
            call = attempts.recv() => call.unwrap(),
        };
        assert_eq!(
            (send.tenant.as_str(), send.destination.as_str()),
            ("tenant-a", "orders")
        );
        assert_eq!((send.contract.as_str(), send.id), (Order::NAME, id));
        assert_eq!(send.bytes, original_bytes);
        assert_eq!(staged(&pool, "tenant-a", "orders", id).await, both);
        assert_eq!(
            publisher.run_once_for("tenant-a", "orders").await.unwrap(),
            Outcome::Idle,
            "another poll must skip the locked remote row and the native row"
        );
        assert!(matches!(
            attempts.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        send.confirm.send(answer).unwrap();
        match answer {
            Err(reason) => {
                assert_eq!(poll.await.unwrap(), Outcome::Retained { id, reason });
                assert_eq!(staged(&pool, "tenant-a", "orders", id).await, both);
            }
            Ok(()) => assert_eq!(poll.await.unwrap(), Outcome::Accepted(id)),
        }
    }

    assert_eq!(
        staged(&pool, "tenant-a", "orders", id).await,
        [both[1].clone()]
    );
    for (tenant, destination) in [("tenant-a", "returns"), ("tenant-b", "orders")] {
        assert_eq!(
            staged(&pool, tenant, destination, id).await,
            [("remote".into(), original_bytes.clone())]
        );
    }
    assert!(queue.received(id).await.unwrap().is_none());
    assert_eq!(queue.handoff_once().await.unwrap(), Some(id));
    assert_eq!(
        queue.received(id).await.unwrap().unwrap().to_vec().unwrap(),
        native_bytes
    );
    assert_eq!(
        publisher.run_once_for("tenant-a", "orders").await.unwrap(),
        Outcome::Idle
    );
    assert!(matches!(
        attempts.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    assert_eq!(business_writes(&pool).await, 1);
    eprintln!(
        "scoped refusal retained the original; confirmation settled only the remote row; native handoff retained its own bytes"
    );
    pool.close().await;
}
