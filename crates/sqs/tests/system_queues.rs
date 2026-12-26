//! Only for two fresh, exclusively owned, disposable loopback brokers.
#![cfg(feature = "system-queues")]
#![allow(clippy::unwrap_used)]

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use aws_sdk_sqs::Client;
use aws_sdk_sqs::config::interceptors::BeforeTransmitInterceptorContextRef;
use aws_sdk_sqs::config::{ConfigBag, Credentials, Intercept, Region, RuntimeComponents};
use aws_sdk_sqs::types::QueueAttributeName as Attribute;
use chrono::{DateTime, Utc};
use raddle_sqs::system::{Cleanup, Identity, Mode, Node, Owner, Registration, SystemQueues};
use raddle_sqs::{Error, Queue, QueueDefinition, QueueName, Timing, Topology};
use tokio::sync::{Mutex as Gate, Notify, OwnedMutexGuard, oneshot};
use uuid::Uuid;

#[cfg(unix)]
#[path = "system_queues/process_owner.rs"]
mod process_owner;

// One private physical name per slot. State outlives a handle restart in this
// fixture process; it is not a durable production coordinator.
#[derive(Default)]
enum State {
    #[default]
    Fresh,
    Reserved(Identity),
    Retired(Registration),
}

#[derive(Clone, Default)]
struct Slot(Arc<Gate<State>>);

impl Slot {
    fn retire(&self, record: Registration) {
        let mut guard = self.0.try_lock().unwrap();
        assert!(matches!(&*guard,State::Reserved(id) if id==&record.identity));
        *guard = State::Retired(record);
    }
}

impl Owner for Slot {
    type Guard = OwnedMutexGuard<State>;

    fn try_create(&self, id: &Identity) -> Option<Self::Guard> {
        let mut guard = self.0.clone().try_lock_owned().ok()?;
        if !matches!(*guard, State::Fresh) {
            return None;
        }
        *guard = State::Reserved(id.clone());
        Some(guard)
    }

    fn try_retire(&self, record: &Registration) -> Option<Self::Guard> {
        let guard = self.0.clone().try_lock_owned().ok()?;
        matches!(&*guard, State::Retired(saved) if saved==record).then_some(guard)
    }
}

#[derive(Clone, Default)]
struct Observer {
    fail_read: Arc<AtomicBool>,
    retiring: Arc<Mutex<Option<Slot>>>,
    operations: Arc<Mutex<Vec<String>>>,
    refresh: Arc<Notify>,
}

impl std::fmt::Debug for Observer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SystemQueueObserver")
    }
}

impl Intercept for Observer {
    fn name(&self) -> &'static str {
        "SystemQueueObserver"
    }
    fn read_before_transmit(
        &self,
        ctx: &BeforeTransmitInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let target = ctx.request().headers().get("x-amz-target").unwrap();
        let op = target.rsplit('.').next().unwrap();
        assert_ne!(op, "ListQueues");
        if let Some(slot) = self.retiring.lock().unwrap().as_ref() {
            // A second actor must be unable to enter even during DeleteQueue.
            assert!(slot.0.try_lock().is_err());
        }
        self.operations.lock().unwrap().push(op.into());
        if op == "ListQueueTags" && self.fail_read.swap(false, Ordering::SeqCst) {
            return Err(std::io::Error::other("fixture read refused").into());
        }
        if op == "TagQueue" {
            self.refresh.notify_one();
        }
        Ok(())
    }
}

fn client(endpoint: &url::Url, observer: &Observer) -> Client {
    assert_eq!(endpoint.scheme(), "http");
    assert_eq!(endpoint.host_str(), Some("127.0.0.1"));
    assert!(endpoint.port().is_some());
    assert_eq!(endpoint.path(), "/");
    assert!(
        endpoint.username().is_empty()
            && endpoint.password().is_none()
            && endpoint.query().is_none()
            && endpoint.fragment().is_none()
    );
    Client::from_conf(
        aws_sdk_sqs::Config::builder()
            .behavior_version_latest()
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("ignore", "ignore", None, None, "floci"))
            .endpoint_url(endpoint.as_str())
            .interceptor(observer.clone())
            .build(),
    )
}

async fn activity(client: &Client, queue: &Queue) -> DateTime<Utc> {
    let result = client
        .list_queue_tags()
        .queue_url(queue.url())
        .send()
        .await
        .unwrap();
    let value = &result.tags().unwrap()["wolverine:last-active"];
    assert!(value.ends_with('Z'));
    DateTime::parse_from_rfc3339(value)
        .unwrap()
        .with_timezone(&Utc)
}

async fn mark(client: &Client, queue: &Queue, value: &str) {
    client
        .tag_queue()
        .queue_url(queue.url())
        .tags("wolverine:last-active", value)
        .send()
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires two exclusively owned disposable loopback Floci endpoints and a real 120s tick"]
async fn retired_generation_is_exclusive_across_read_and_delete_and_never_crosses_clients() {
    let endpoint = |key| url::Url::parse(&std::env::var(key).unwrap()).unwrap();
    let a = endpoint("RADDLE_FLOCI_ENDPOINT");
    let b = endpoint("RADDLE_FLOCI_SECOND_ENDPOINT");
    assert_ne!(a.port(), b.port());
    #[cfg(unix)]
    if process_owner::child(&a).await {
        return;
    }
    let left = Observer::default();
    let right = Observer::default();
    let ca = client(&a, &left);
    let cb = client(&b, &right);
    let prefix = Uuid::new_v4().simple().to_string();
    #[cfg(unix)]
    process_owner::exercise(&a, &prefix).await;
    let generation = Uuid::new_v4();
    let bind = |c: &Client, key: &str, slot: Slot, generation, service: &str| {
        SystemQueues::new(
            c.clone(),
            key,
            slot,
            Some(&prefix),
            service,
            Node::Assigned(1),
            generation,
            Mode::WithControl,
            Timing::default(),
        )
        .unwrap()
    };
    let plan = |c: &Client, key: &str, slot: Slot| bind(c, key, slot, generation, "app");
    let successor_denied = |slot: Slot, service: &str| {
        let next = bind(&ca, "left", slot, Uuid::new_v4(), service);
        let observer = left.clone();
        async move {
            let before = observer.operations.lock().unwrap().len();
            assert!(matches!(
                next.create(&next.identities()[0]).await,
                Err(Error::Rejected)
            ));
            assert_eq!(observer.operations.lock().unwrap().len(), before);
        }
    };
    // Cancel setup at its first asynchronous boundary. A dropped guard
    // releases the gate, not the recorded physical-name reservation.
    let cancelled = Slot::default();
    let pending = bind(&ca, "left", cancelled.clone(), generation, "cancelled");
    {
        let mut setup = std::pin::pin!(pending.create(&pending.identities()[0]));
        std::future::poll_fn(|cx| {
            assert!(setup.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        assert!(cancelled.0.try_lock().is_err());
    }
    drop(pending);
    assert!(cancelled.0.try_lock().is_ok());
    successor_denied(cancelled, "cancelled").await;
    // Create was accepted but its ownership readback failed. A new generation
    // must not get past the reservation, even after dropping the original plan.
    let uncertain = Slot::default();
    let interrupted = bind(&ca, "left", uncertain.clone(), generation, "uncertain");
    left.fail_read.store(true, Ordering::SeqCst);
    assert!(matches!(
        interrupted.create(&interrupted.identities()[0]).await,
        Err(Error::Uncertain)
    ));
    drop(interrupted);
    successor_denied(uncertain, "uncertain").await;
    let existing = bind(&cb, "right", Slot::default(), generation, "existing");
    let id = &existing.identities()[0];
    let untouched = Topology::new(cb.clone(), Timing::default())
        .declare(QueueDefinition::new(QueueName::new(&id.name).unwrap()))
        .await
        .unwrap();
    let start = right.operations.lock().unwrap().len();
    assert!(matches!(existing.create(id).await, Err(Error::Rejected)));
    assert_eq!(&right.operations.lock().unwrap()[start..], ["GetQueueUrl"]);
    assert!(
        cb.list_queue_tags()
            .queue_url(untouched.url())
            .send()
            .await
            .unwrap()
            .tags()
            .is_none_or(|t| t.is_empty())
    );
    let slot = Slot::default();
    let original = plan(&ca, "left", slot.clone());
    let controls = plan(&ca, "left", Slot::default());
    let neighbor = plan(&cb, "right", Slot::default());
    let mut response = original.create(&original.identities()[0]).await.unwrap();
    let control = controls.create(&controls.identities()[1]).await.unwrap();
    let foreign = neighbor.create(&neighbor.identities()[0]).await.unwrap();
    assert_eq!(response.queue().name(), foreign.queue().name());
    let admin = Topology::new(ca.clone(), Timing::default());
    for q in [response.queue(), control.queue()] {
        let attrs = admin.attributes(q, vec![Attribute::All]).await.unwrap();
        assert_eq!(attrs[&Attribute::MessageRetentionPeriod], "300");
        assert!(!attrs.contains_key(&Attribute::RedrivePolicy));
        assert_eq!(admin.resolve(q.name(), None).await.unwrap(), *q);
        assert!(activity(&ca, q).await <= Utc::now());
    }
    let initial = activity(&ca, response.queue()).await;
    let receipt = serde_json::to_vec(response.registration()).unwrap();
    let queue = response.queue().clone();
    assert_eq!(
        original.cleanup(response.registration()).await.unwrap(),
        Cleanup::Unproven
    );
    let (tx, rx) = oneshot::channel();
    let task = tokio::spawn(async move { response.run(rx).await });
    tokio::time::timeout(Duration::from_secs(150), left.refresh.notified())
        .await
        .unwrap();
    tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(15), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(activity(&ca, &queue).await > initial);
    drop(original);
    let record: Registration = serde_json::from_slice(&receipt).unwrap();
    let restarted = plan(&ca, "left", slot.clone());
    assert_eq!(restarted.cleanup(&record).await.unwrap(), Cleanup::Unproven);
    successor_denied(slot.clone(), "app").await;
    slot.retire(record.clone());
    assert_eq!(
        restarted.cleanup(&record).await.unwrap(),
        Cleanup::Protected
    );
    for tag in ["malformed", "2099-01-01T00:00:00Z"] {
        mark(&ca, &queue, tag).await;
        assert_eq!(
            restarted.cleanup(&record).await.unwrap(),
            Cleanup::Protected
        );
    }
    ca.untag_queue()
        .queue_url(queue.url())
        .tag_keys("wolverine:last-active")
        .send()
        .await
        .unwrap();
    assert_eq!(
        restarted.cleanup(&record).await.unwrap(),
        Cleanup::Protected
    );
    let stale = "2020-01-01T00:00:00Z";
    mark(&ca, &queue, stale).await;
    mark(&cb, foreign.queue(), stale).await;
    assert_eq!(neighbor.cleanup(&record).await.unwrap(), Cleanup::Unproven);
    let mut wrong = record.clone();
    wrong.identity.generation = Uuid::new_v4();
    assert_eq!(restarted.cleanup(&wrong).await.unwrap(), Cleanup::Unproven);
    let mut mismatched = record.clone();
    mismatched.url = control.queue().url().into();
    let before = left.operations.lock().unwrap().len();
    assert_eq!(
        restarted.cleanup(&mismatched).await.unwrap(),
        Cleanup::Unproven
    );
    assert_eq!(left.operations.lock().unwrap().len(), before);
    // Simulate an authoritative but outdated URL in the retired ledger.
    *slot.0.try_lock().unwrap() = State::Retired(mismatched.clone());
    assert_eq!(
        restarted.cleanup(&mismatched).await.unwrap(),
        Cleanup::Unproven
    );
    assert_eq!(&left.operations.lock().unwrap()[before..], ["GetQueueUrl"]);
    *slot.0.try_lock().unwrap() = State::Retired(record.clone());
    *left.retiring.lock().unwrap() = Some(slot.clone());
    left.fail_read.store(true, Ordering::SeqCst);
    assert!(restarted.cleanup(&record).await.is_err());
    assert!(
        !left
            .operations
            .lock()
            .unwrap()
            .iter()
            .any(|op| op == "DeleteQueue")
    );
    assert_eq!(restarted.cleanup(&record).await.unwrap(), Cleanup::Deleted);
    *left.retiring.lock().unwrap() = None;
    successor_denied(slot.clone(), "app").await;
    let absent = ca
        .get_queue_url()
        .queue_name(queue.name().as_str())
        .send()
        .await
        .unwrap_err();
    assert!(absent.as_service_error().unwrap().is_queue_does_not_exist());
    assert_eq!(
        admin.resolve(control.queue().name(), None).await.unwrap(),
        *control.queue()
    );
    assert_eq!(
        activity(&cb, foreign.queue())
            .await
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        stale
    );
    assert_eq!(
        left.operations
            .lock()
            .unwrap()
            .iter()
            .filter(|op| *op == "DeleteQueue")
            .count(),
        1
    );
    assert!(
        !right
            .operations
            .lock()
            .unwrap()
            .iter()
            .any(|op| op == "DeleteQueue")
    );
}
