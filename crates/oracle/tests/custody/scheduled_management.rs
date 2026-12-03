use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use oracle::{Connection, Version};
use raddle::wire::Envelope;
use raddle_oracle::{Admission, DeliveryKey, Error, InboxState, Scope, Store, inbox::InboxWorker};

use super::{Message, key, scheduled_incoming::oracle_now, session_args};

async fn refuses_management(store: &Store, key: &DeliveryKey, due_at: DateTime<Utc>) {
    assert_eq!(
        store.scheduled_incoming_at(key.clone()).await.unwrap(),
        None
    );
    assert!(
        !store
            .reschedule_incoming(key.clone(), due_at)
            .await
            .unwrap()
    );
    assert!(!store.cancel_scheduled_incoming(key.clone()).await.unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh authorized Oracle OCI schema"]
async fn exact_scheduled_management_preserves_binding_and_normal_dispatch() {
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
        "oracle_scheduled_management_scope_verified server={} oci={}",
        observer.server_version().map_err(Error::from).unwrap().0,
        Version::client().map_err(Error::from).unwrap()
    );
    let store = Store::new(user, password, descriptor, 2).unwrap();
    store.initialize().await.unwrap();
    println!("oracle_scheduled_management_base_schema_ready");
    store.initialize_scheduled_incoming().await.unwrap();
    println!("oracle_scheduled_management_booking_schema_ready");
    let now = oracle_now(&observer);
    let due = now - TimeDelta::seconds(1);
    let future = now + TimeDelta::hours(1);

    let original = Envelope::encode(&Message("move this booking".into())).unwrap();
    let subject = key("shop", "orders", original.id());
    let other_tenant = key("neighbor", "orders", original.id());
    let other_destination = key("shop", "review", original.id());
    let alias = subject.destination().clone();
    for booking in [&subject, &other_tenant, &other_destination] {
        assert_eq!(
            store
                .schedule_incoming(booking.clone(), original.clone(), future)
                .await
                .unwrap(),
            Admission::Accepted
        );
    }
    let immediate = Envelope::encode(&Message("ordinary pending work".into())).unwrap();
    let immediate_key = key("shop", "orders", immediate.id());
    let immediate_bytes = immediate.to_vec().unwrap();
    assert_eq!(
        store.admit(immediate_key.clone(), immediate).await.unwrap(),
        Admission::Accepted
    );
    refuses_management(&store, &immediate_key, future).await;
    assert_eq!(
        store.incoming_state(immediate_key.clone()).await.unwrap(),
        Some(InboxState::Pending)
    );

    let mut worker = InboxWorker::new(
        store.clone(),
        "shop",
        alias.clone(),
        |envelope: &Envelope, scope: &mut Scope<'_>| {
            assert_eq!(scope.key().tenant(), "shop");
            assert_eq!(scope.key().destination().as_str(), "orders");
            Ok(envelope.to_vec()?)
        },
    )
    .unwrap();
    assert_eq!(
        worker.run_once().await.unwrap(),
        Some((immediate_key.clone(), immediate_bytes))
    );
    refuses_management(&store, &immediate_key, future).await;
    assert_eq!(
        store.incoming_state(immediate_key).await.unwrap(),
        Some(InboxState::Handled)
    );

    assert_eq!(
        store.scheduled_incoming_at(subject.clone()).await.unwrap(),
        Some(future)
    );
    assert!(
        store
            .reschedule_incoming(subject.clone(), due)
            .await
            .unwrap()
    );
    assert_eq!(
        store.scheduled_incoming_at(subject.clone()).await.unwrap(),
        Some(due)
    );
    let postponed = future + TimeDelta::hours(1);
    assert!(
        store
            .reschedule_incoming(subject.clone(), postponed)
            .await
            .unwrap()
    );
    assert_eq!(
        store.scheduled_incoming_at(subject.clone()).await.unwrap(),
        Some(postponed)
    );
    assert_eq!(
        store
            .promote_due_incoming("shop", alias.clone())
            .await
            .unwrap(),
        None
    );
    assert_eq!(worker.run_once().await.unwrap(), None);
    for neighbor in [&other_tenant, &other_destination] {
        assert_eq!(
            store.scheduled_incoming_at(neighbor.clone()).await.unwrap(),
            Some(future)
        );
    }
    println!("oracle_scheduled_management_exact_reschedule_and_state_guards_verified");

    assert!(
        store
            .reschedule_incoming(subject.clone(), due)
            .await
            .unwrap()
    );
    assert_eq!(
        store
            .promote_due_incoming("shop", alias.clone())
            .await
            .unwrap(),
        Some(subject.clone())
    );
    refuses_management(&store, &subject, future).await;
    assert_eq!(
        store.incoming_state(subject.clone()).await.unwrap(),
        Some(InboxState::Pending)
    );
    assert_eq!(
        worker.run_once().await.unwrap(),
        Some((subject.clone(), original.to_vec().unwrap()))
    );
    refuses_management(&store, &subject, future).await;
    assert_eq!(
        store.incoming_state(subject).await.unwrap(),
        Some(InboxState::Handled)
    );
    println!("oracle_scheduled_management_rescheduled_dispatch_verified");

    let canceled_wire = Envelope::encode(&Message("never dispatched".into())).unwrap();
    let neighbor_wire = Envelope::with_identity(
        canceled_wire.id(),
        canceled_wire.created_at(),
        &Message("keep this neighbor".into()),
    )
    .unwrap();
    let canceled = key("shop", "orders", canceled_wire.id());
    let neighbor = key("shop", "review", neighbor_wire.id());
    assert_eq!(
        store
            .schedule_incoming(canceled.clone(), canceled_wire, due)
            .await
            .unwrap(),
        Admission::Accepted
    );
    assert_eq!(
        store
            .schedule_incoming(neighbor.clone(), neighbor_wire.clone(), due)
            .await
            .unwrap(),
        Admission::Accepted
    );
    assert_eq!(
        store.scheduled_incoming_at(canceled.clone()).await.unwrap(),
        Some(due)
    );
    assert!(
        store
            .cancel_scheduled_incoming(canceled.clone())
            .await
            .unwrap()
    );
    refuses_management(&store, &canceled, future).await;
    assert_eq!(store.incoming_state(canceled).await.unwrap(), None);
    assert_eq!(
        store.promote_due_incoming("shop", alias).await.unwrap(),
        None
    );
    assert_eq!(worker.run_once().await.unwrap(), None);

    assert_eq!(
        store.scheduled_incoming_at(neighbor.clone()).await.unwrap(),
        Some(due)
    );
    let review = neighbor.destination().clone();
    assert_eq!(
        store
            .promote_due_incoming("shop", review.clone())
            .await
            .unwrap(),
        Some(neighbor.clone())
    );
    let mut review_worker = InboxWorker::new(
        store.clone(),
        "shop",
        review,
        |envelope: &Envelope, scope: &mut Scope<'_>| {
            assert_eq!(scope.key().destination().as_str(), "review");
            Ok(envelope.to_vec()?)
        },
    )
    .unwrap();
    assert_eq!(
        review_worker.run_once().await.unwrap(),
        Some((neighbor.clone(), neighbor_wire.to_vec().unwrap()))
    );
    assert_eq!(
        store.incoming_state(neighbor).await.unwrap(),
        Some(InboxState::Handled)
    );
    println!("oracle_scheduled_management_canceled_row_absent_due_neighbor_dispatched");
}
