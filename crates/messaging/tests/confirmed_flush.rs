//! A post-commit flush only owns the remote jobs in that commit receipt.
#![allow(clippy::unwrap_used)]

use std::sync::{Arc, Mutex};

use chrono::{TimeDelta, Utc};
use raddle::{
    transport::{Transport, TransportError},
    wire::{Envelope, WireMessage},
};
use raddle_messaging::scoped::{CommitReceipt, ConfirmedFlush, Flush};
use raddle_postgres::{Delivery, DeliveryKind, JobStatus, OutboxWorker, RetryPolicy, Store};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

const ALIAS: &str = "ordinary";
const TENANT: &str = "shop";

#[derive(Serialize, Deserialize)]
struct Order;
impl WireMessage for Order {
    const NAME: &'static str = "test.confirmed-flush";
    const VERSION: u32 = 1;
}

#[derive(Clone, Default)]
struct Sender(Arc<Mutex<Vec<Uuid>>>);
impl Transport for Sender {
    async fn publish(&self, _: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.0.lock().unwrap().push(envelope.id());
        Ok(())
    }
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn confirmed_flush_does_not_claim_other_commits_on_the_same_alias(pool: PgPool) {
    let store = Store::new(pool);
    let now = Utc::now();
    let mut older = store.begin().await.unwrap();
    let mut neighbors = Vec::new();
    let old = Delivery::new(DeliveryKind::Remote, ALIAS, now - TimeDelta::hours(1));
    for number in 0..257 {
        let tenant = if number % 2 == 0 { TENANT } else { "neighbor" };
        let envelope = Envelope::encode(&Order).unwrap();
        let job = older
            .stage("fixture", tenant, &envelope, std::slice::from_ref(&old))
            .await
            .unwrap()[0];
        neighbors.push((tenant, job));
    }
    let mut expired = old;
    expired.expires_at = Some(now - TimeDelta::minutes(1));
    let expired = older
        .stage(
            "fixture",
            TENANT,
            &Envelope::encode(&Order).unwrap(),
            &[expired],
        )
        .await
        .unwrap()[0];
    neighbors.push((TENANT, expired));
    older.commit(now).await.unwrap();

    let mut request = store.begin().await.unwrap();
    let original = Envelope::encode(&Order).unwrap();
    let jobs = request
        .stage(
            "fixture",
            TENANT,
            &original,
            &[Delivery::new(DeliveryKind::Remote, ALIAS, now)],
        )
        .await
        .unwrap();
    request.commit(now).await.unwrap();
    let expected = jobs[0];
    let sender = Sender::default();
    let explicit = OutboxWorker::new(store.clone(), sender.clone(), RetryPolicy::default());
    assert_eq!(
        explicit
            .run_once_for_receipt(TENANT, ALIAS, &[neighbors[1].1])
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        explicit
            .run_once_for_receipt(TENANT, "other-alias", &[expected])
            .await
            .unwrap(),
        0
    );
    let flush = ConfirmedFlush::new(store.clone(), sender.clone(), RetryPolicy::default());
    let result = flush
        .flush(&CommitReceipt {
            tenant: TENANT.into(),
            remote: vec![(expected, ALIAS.into())],
            jobs,
        })
        .await;
    let observed = sender.0.lock().unwrap().clone();
    assert_eq!(
        observed.len(),
        1,
        "unexpected sends before receipt confirmation: {result:?}"
    );
    assert_eq!(observed, [original.id()]);
    result.unwrap();
    let job = store.inspect(TENANT, expected).await.unwrap().unwrap();
    assert_eq!((job.status, job.attempts), (JobStatus::Completed, 1));
    for (tenant, id) in neighbors {
        let neighbor = store.inspect(tenant, id).await.unwrap().unwrap();
        assert_eq!((neighbor.status, neighbor.attempts), (JobStatus::Ready, 0));
    }
    eprintln!(
        "confirmed only the requested job; older work, expiry, and wrong tenant or route stayed untouched"
    );
}
