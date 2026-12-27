use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    time::Duration,
};

use oracle::{Connection, Version};
use raddle::wire::Envelope;
use raddle_oracle::{Admission, Error, InboxState, Store, inbox::InboxWorker};
use tokio::{sync::Notify, time::timeout};

use super::{Message, effect, effects, key, session_args};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh authorized Oracle OCI schema"]
async fn configured_inbox_workers_discover_dispatch_and_settle_only_their_binding() {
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
        .map_err(Error::from)
        .unwrap();
    assert_eq!(scope, (user.clone(), user.clone(), pdb, "FALSE".into()));
    println!(
        "oracle_inbox_poll_scope_verified server={} oci={}",
        observer.server_version().map_err(Error::from).unwrap().0,
        Version::client().map_err(Error::from).unwrap()
    );
    let store = Store::new(user, password, descriptor, 2).unwrap();
    store.initialize().await.unwrap();
    observer
        .execute(
            "CREATE TABLE app_effect (
                tenant VARCHAR2(128 BYTE) NOT NULL,
                destination VARCHAR2(128 BYTE) NOT NULL,
                message_id RAW(16) NOT NULL,
                quantity NUMBER(19) NOT NULL,
                note VARCHAR2(64 BYTE),
                PRIMARY KEY (tenant, destination, message_id)
            )",
            &[],
        )
        .map_err(Error::from)
        .unwrap();
    println!("oracle_inbox_poll_schema_ready");

    let subject_body = Envelope::encode(&Message("order".into()))
        .unwrap()
        .with_header("tenant".into(), "neighbor".into())
        .unwrap()
        .with_header("destination".into(), "review".into())
        .unwrap();
    let id = subject_body.id();
    let subject = key("shop", "orders", id);
    let sibling = key("shop", "review", id);
    let neighbor = key("neighbor", "orders", id);
    let receipt_alias = subject.destination().clone();
    // A matching UUID in the outgoing lane must never be treated as inbox work.
    let remote =
        Envelope::with_identity(id, subject_body.created_at(), &Message("outgoing".into()))
            .unwrap();
    let outgoing = key("shop", receipt_alias.as_str(), id);
    for delivery in [&subject, &sibling, &neighbor] {
        assert_eq!(
            store
                .admit(delivery.clone(), subject_body.clone())
                .await
                .unwrap(),
            Admission::Accepted
        );
    }

    let entered = Arc::new(Notify::new());
    let (release, released) = mpsc::channel();
    let attempts = Arc::new(AtomicUsize::new(0));
    let mut worker = InboxWorker::new(store.clone(), "shop", subject.destination().clone(), {
        let entered = Arc::clone(&entered);
        let attempts = Arc::clone(&attempts);
        let released = Mutex::new(released);
        let expected = subject_body.to_vec().unwrap();
        move |envelope: &Envelope, scope: &mut raddle_oracle::Scope<'_>| {
            assert_eq!(scope.key().tenant(), "shop");
            assert_eq!(scope.key().destination().as_str(), "orders");
            if envelope.id() == id {
                assert_eq!(envelope.to_vec()?, expected);
            }
            effect(scope)?;
            if envelope.id() == id {
                scope.stage_outgoing(receipt_alias.clone(), &remote)?;
                if attempts.fetch_add(1, Ordering::Relaxed) == 0 {
                    entered.notify_one();
                    released
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(10))
                        .unwrap();
                    return Err(Error::Rejected);
                }
            }
            Ok(envelope.id())
        }
    })
    .unwrap();
    let mut competing = InboxWorker::new(
        store.clone(),
        "shop",
        subject.destination().clone(),
        |_: &Envelope, _: &mut raddle_oracle::Scope<'_>| -> Result<(), Error> {
            panic!("a competing poll ran the locked delivery");
        },
    )
    .unwrap();
    let mut review = InboxWorker::new(
        store.clone(),
        "shop",
        sibling.destination().clone(),
        |envelope: &Envelope, scope: &mut raddle_oracle::Scope<'_>| {
            assert_eq!(scope.key().destination().as_str(), "review");
            effect(scope)?;
            Ok(envelope.id())
        },
    )
    .unwrap();
    let (refused, ()) = tokio::join!(worker.run_once(), async {
        timeout(Duration::from_secs(5), entered.notified())
            .await
            .unwrap();
        assert_eq!(attempts.load(Ordering::Relaxed), 1);
        assert_eq!(effects(&observer), 0);
        assert_eq!(
            store.incoming_state(subject.clone()).await.unwrap(),
            Some(InboxState::Pending)
        );
        assert!(store.outgoing(outgoing.clone()).await.unwrap().is_none());
        assert_eq!(competing.run_once().await.unwrap(), None);
        assert_eq!(
            review.run_once().await.unwrap(),
            Some((sibling.clone(), id))
        );
        release.send(()).unwrap();
    });
    assert!(matches!(refused, Err(Error::Rejected)));
    assert_eq!(attempts.load(Ordering::Relaxed), 1);
    assert_eq!(effects(&observer), 1);
    assert_eq!(
        store.incoming_state(subject.clone()).await.unwrap(),
        Some(InboxState::Pending)
    );
    assert!(store.outgoing(outgoing.clone()).await.unwrap().is_none());
    assert_eq!(
        store.incoming_state(neighbor.clone()).await.unwrap(),
        Some(InboxState::Pending)
    );
    println!("oracle_inbox_poll_refusal_and_competing_binding_verified");

    // Drive the retry through discovery again, without supplying a delivery key.
    assert_eq!(
        worker.run_once().await.unwrap(),
        Some((subject.clone(), id))
    );
    assert_eq!(attempts.load(Ordering::Relaxed), 2);
    assert_eq!(effects(&observer), 2);
    assert_eq!(
        store.incoming_state(subject).await.unwrap(),
        Some(InboxState::Handled)
    );
    assert_eq!(store.outgoing(outgoing).await.unwrap().unwrap().id(), id);

    let later = Envelope::encode(&Message("later".into())).unwrap();
    let later_id = later.id();
    let later_key = key("shop", "orders", later_id);
    assert_eq!(
        store.admit(later_key.clone(), later).await.unwrap(),
        Admission::Accepted
    );
    assert_eq!(
        worker.run_once().await.unwrap(),
        Some((later_key, later_id))
    );
    assert_eq!(worker.run_once().await.unwrap(), None);
    assert_eq!(attempts.load(Ordering::Relaxed), 2);
    assert_eq!(
        store.incoming_state(neighbor.clone()).await.unwrap(),
        Some(InboxState::Pending)
    );

    let mut neighbor_worker = InboxWorker::new(
        store.clone(),
        "neighbor",
        neighbor.destination().clone(),
        |envelope: &Envelope, scope: &mut raddle_oracle::Scope<'_>| {
            assert_eq!(scope.key().tenant(), "neighbor");
            effect(scope)?;
            Ok(envelope.id())
        },
    )
    .unwrap();
    assert_eq!(
        neighbor_worker.run_once().await.unwrap(),
        Some((neighbor.clone(), id))
    );
    assert_eq!(neighbor_worker.run_once().await.unwrap(), None);
    assert_eq!(effects(&observer), 4);
    assert_eq!(
        store.incoming_state(neighbor).await.unwrap(),
        Some(InboxState::Handled)
    );
    println!("oracle_inbox_poll_transaction_dispatch_and_scope_verified");
}
