use std::{sync::Arc, time::Duration};

use oracle::Connection;
use raddle::{
    SubscriptionName,
    transport::{Transport, TransportError},
    wire::Envelope,
};
use raddle_oracle::{
    Admission, DeliveryKey, Error, Handling, Store,
    outbox::{OutboxWorker, Outcome, PollError, Publication},
};
use raddle_testkit::{ScriptedTransport, SendOutcome};
use tokio::{sync::Notify, time::timeout};
use uuid::Uuid;

use super::{Message, key, session_args};

const SEND_TIMEOUT: Duration = Duration::from_secs(10);
pub(super) const RETRY_DELAY: Duration = Duration::from_secs(1);

// Explicitly deterministic: the configured alias and exact persisted wire
// bytes must match before the Raddle testkit can simulate an acceptance.
pub(super) struct RegisteredSender {
    alias: SubscriptionName,
    bytes: Vec<u8>,
    script: ScriptedTransport,
    gate: Option<(Arc<Notify>, Arc<Notify>)>,
}

impl Transport for RegisteredSender {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        if destination != self.alias.as_str() {
            return Err(TransportError::Rejected);
        }
        assert_eq!(envelope.to_vec().unwrap(), self.bytes);
        if let Some((entered, resume)) = &self.gate {
            entered.notify_one();
            resume.notified().await;
        }
        self.script.publish(destination, envelope).await
    }
}

pub(super) fn worker(
    store: &Store,
    key: &DeliveryKey,
    configured_alias: &str,
    envelope: &Envelope,
    script: &ScriptedTransport,
    gate: Option<(Arc<Notify>, Arc<Notify>)>,
) -> OutboxWorker<RegisteredSender> {
    OutboxWorker::new(
        store.clone(),
        key.tenant(),
        key.destination().clone(),
        RegisteredSender {
            alias: SubscriptionName::try_new(configured_alias).unwrap(),
            bytes: envelope.to_vec().unwrap(),
            script: script.clone(),
            gate,
        },
        SEND_TIMEOUT,
        RETRY_DELAY,
    )
    .unwrap()
}

async fn stage(store: &Store, tenant: &str, alias: &str, envelope: Envelope) -> DeliveryKey {
    let incoming = Envelope::encode(&Message("work".into())).unwrap();
    let subject = key(tenant, "inbox", incoming.id());
    assert_eq!(
        store.admit(subject.clone(), incoming).await.unwrap(),
        Admission::Accepted
    );
    let alias = SubscriptionName::try_new(alias).unwrap();
    let Handling::Applied(outgoing) = store
        .handle(subject, move |_, scope| {
            scope.stage_outgoing(alias, &envelope)
        })
        .await
        .unwrap()
    else {
        panic!("handler did not stage outbox delivery");
    };
    outgoing
}

fn observed(key: &DeliveryKey, publication: Publication) -> Outcome {
    Outcome::Attempt {
        key: key.clone(),
        publication,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh authorized Oracle OCI schema; transport is deterministic"]
async fn remote_outbox_recovers_only_the_exact_scoped_delivery() {
    let (user, password, descriptor, pdb) = session_args();
    let observer = Connection::connect(&user, &password, &descriptor)
        .map_err(Error::from)
        .unwrap();
    observer
        .set_call_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let scope: (String, String, String, String) = observer
        .query_row_as(
            "SELECT SYS_CONTEXT('USERENV','SESSION_USER'), SYS_CONTEXT('USERENV','CURRENT_SCHEMA'),
                SYS_CONTEXT('USERENV','CON_NAME'), SYS_CONTEXT('USERENV','ISDBA') FROM dual",
            &[],
        )
        .unwrap();
    assert_eq!(scope, (user.clone(), user.clone(), pdb, "FALSE".into()));
    println!("oracle_outbox_scope_verified transport=deterministic");
    let store = Store::new(user, password, descriptor, 2).unwrap();
    store.initialize().await.unwrap();

    let outgoing = Envelope::encode(&Message("shop receipt".into()))
        .unwrap()
        .with_header("tenant".into(), "neighbor".into())
        .unwrap()
        .with_header("destination".into(), "wrong-route".into())
        .unwrap();
    let neighbor_envelope = Envelope::with_identity(
        outgoing.id(),
        outgoing.created_at(),
        &Message("neighbor receipt".into()),
    )
    .unwrap();
    // Both rows predate the new metadata. Old staged custody must be drainable
    // without rewriting the envelope, UUID or destination.
    let subject = stage(&store, "shop", "receipt", outgoing.clone()).await;
    let neighbor = stage(&store, "neighbor", "receipt", neighbor_envelope.clone()).await;
    let rejected = stage(&store, "shop", "other-receipt", outgoing.clone()).await;
    store.initialize_outbox().await.unwrap();
    println!("oracle_outbox_setup_complete");

    let ambiguous =
        ScriptedTransport::new([SendOutcome::FailAfterAcceptance, SendOutcome::Accept]).unwrap();
    let healthy = ScriptedTransport::new([SendOutcome::Accept]).unwrap();
    let denied = ScriptedTransport::new([SendOutcome::Accept]).unwrap();
    let entered = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let mut publishing = worker(
        &store,
        &subject,
        "receipt",
        &outgoing,
        &ambiguous,
        Some((entered.clone(), resume.clone())),
    );
    let mut contender = worker(&store, &subject, "receipt", &outgoing, &denied, None);
    let mut neighbor_worker = worker(
        &store,
        &neighbor,
        "receipt",
        &neighbor_envelope,
        &healthy,
        None,
    );
    let (result, ()) = tokio::join!(publishing.run_once(), async {
        timeout(Duration::from_secs(5), entered.notified())
            .await
            .unwrap();
        assert_eq!(contender.run_once().await.unwrap(), Outcome::Idle);
        // Take and release the row lock from another session while the original
        // poll is in Transport, proving that its network wait holds no SQL lock.
        let named = subject.message_id();
        let locked: Vec<u8> = observer
            .query_row_as(
                "SELECT outbox_token FROM raddle_custody
             WHERE tenant_key=:1 AND destination_key=:2 AND message_id=:3 AND lane='O'
             FOR UPDATE NOWAIT",
                &[
                    &subject.tenant().as_bytes(),
                    &subject.destination().as_str().as_bytes(),
                    &named.as_bytes().as_slice(),
                ],
            )
            .map_err(Error::from)
            .unwrap();
        assert_eq!(locked.len(), 16);
        observer.rollback().map_err(Error::from).unwrap();
        assert_eq!(
            neighbor_worker.run_once().await.unwrap(),
            observed(&neighbor, Publication::Confirmed)
        );
        resume.notify_one();
    });
    assert_eq!(result.unwrap(), observed(&subject, Publication::Uncertain));
    assert!(store.outgoing(neighbor).await.unwrap().is_none());
    assert_eq!(
        store
            .outgoing(subject.clone())
            .await
            .unwrap()
            .unwrap()
            .to_vec()
            .unwrap(),
        outgoing.to_vec().unwrap()
    );

    // An unregistered alias is refused without an acceptance or a replay loop.
    let mut wrong_route = worker(&store, &rejected, "wrong-route", &outgoing, &denied, None);
    assert_eq!(
        wrong_route.run_once().await.unwrap(),
        observed(&rejected, Publication::Refused)
    );
    assert_eq!(wrong_route.run_once().await.unwrap(), Outcome::Idle);
    assert!(denied.receipts().unwrap().is_empty());
    assert_eq!(
        store.outgoing(rejected).await.unwrap().unwrap().id(),
        outgoing.id()
    );

    tokio::time::sleep(RETRY_DELAY).await;
    let mut retry = worker(&store, &subject, "receipt", &outgoing, &ambiguous, None);
    assert_eq!(
        retry.run_once().await.unwrap(),
        observed(&subject, Publication::Confirmed)
    );
    assert!(store.outgoing(subject).await.unwrap().is_none());
    let receipts = ambiguous.receipts().unwrap();
    assert_eq!(receipts.len(), 2);
    assert!(
        receipts
            .iter()
            .all(|receipt| receipt.message_id == outgoing.id() && receipt.destination == "receipt")
    );
    assert_eq!(healthy.receipts().unwrap().len(), 1);

    expired_owner_cannot_settle_replacement(&store, &observer).await;
    println!("oracle_outbox_assertions_complete");
}

async fn expired_owner_cannot_settle_replacement(store: &Store, observer: &Connection) {
    let outgoing = Envelope::encode(&Message("fenced receipt".into())).unwrap();
    let subject = stage(store, "shop", "fence", outgoing.clone()).await;
    let confirms = ScriptedTransport::new([SendOutcome::Accept, SendOutcome::Accept]).unwrap();
    let first_entered = Arc::new(Notify::new());
    let first_resume = Arc::new(Notify::new());
    let next_entered = Arc::new(Notify::new());
    let next_resume = Arc::new(Notify::new());
    let mut first = worker(
        store,
        &subject,
        "fence",
        &outgoing,
        &confirms,
        Some((first_entered.clone(), first_resume.clone())),
    );
    let mut next = worker(
        store,
        &subject,
        "fence",
        &outgoing,
        &confirms,
        Some((next_entered.clone(), next_resume.clone())),
    );
    let ((), result) = tokio::join!(
        async {
            let result = first.run_once().await;
            assert!(matches!(
                result,
                Err(PollError::Settlement { key, publication: Publication::Confirmed, source: Error::StaleOutgoingClaim })
                    if key == subject
            ));
            assert!(store.outgoing(subject.clone()).await.unwrap().is_some());
            next_resume.notify_one();
        },
        async {
            timeout(Duration::from_secs(5), first_entered.notified())
                .await
                .unwrap();
            // Advance only the task-owned row's database deadline instead of
            // waiting for a full lease under live host load.
            let id: Uuid = subject.message_id();
            let updated = observer
                .execute(
                    "UPDATE raddle_custody SET outbox_after=SYSTIMESTAMP-INTERVAL '1' SECOND
                 WHERE tenant_key=:1 AND destination_key=:2 AND message_id=:3 AND lane='O'",
                    &[
                        &subject.tenant().as_bytes(),
                        &subject.destination().as_str().as_bytes(),
                        &id.as_bytes().as_slice(),
                    ],
                )
                .map_err(Error::from)
                .unwrap();
            assert_eq!(updated.row_count().unwrap(), 1);
            observer.commit().map_err(Error::from).unwrap();
            let (result, ()) = tokio::join!(next.run_once(), async {
                timeout(Duration::from_secs(5), next_entered.notified())
                    .await
                    .unwrap();
                first_resume.notify_one();
            });
            result
        },
    );
    assert_eq!(result.unwrap(), observed(&subject, Publication::Confirmed));
    assert!(store.outgoing(subject).await.unwrap().is_none());
    assert_eq!(confirms.receipts().unwrap().len(), 2);
}
