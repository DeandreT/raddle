use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use oracle::{Connection, Version, sql_type::OracleType};
use raddle::wire::{Envelope, WireMessage};
use raddle_oracle::{
    Admission, DeliveryKey, Error, InboxState, ScheduledFilter, Scope, Store, inbox::InboxWorker,
};

use super::{Message, key, scheduled_incoming::oracle_now, session_args};

#[derive(serde::Serialize, serde::Deserialize)]
struct OtherMessage;

impl WireMessage for OtherMessage {
    const NAME: &'static str = "oracle.other-fixture";
    const VERSION: u32 = 1;
}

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
async fn metadata_filters_page_and_cancel_legacy_layout_bookings_with_binding_isolation() {
    let (user, password, descriptor, pdb) = session_args();
    let observer = Connection::connect(&user, &password, &descriptor)
        .map_err(Error::from)
        .unwrap();
    observer
        .set_call_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let scope: (String, String, String) = observer
        .query_row_as(
            "SELECT SYS_CONTEXT('USERENV','SESSION_USER'), SYS_CONTEXT('USERENV','CON_NAME'),
                SYS_CONTEXT('USERENV','ISDBA') FROM dual",
            &[],
        )
        .map_err(Error::from)
        .unwrap();
    assert_eq!(scope, (user.clone(), pdb, "FALSE".into()));
    let store = Store::new(user, password, descriptor, 2).unwrap();
    store.initialize().await.unwrap();
    store.initialize_scheduled_incoming().await.unwrap();
    let future = oracle_now(&observer) + TimeDelta::hours(1);
    let alias = key("shop", "orders", uuid::Uuid::new_v4())
        .destination()
        .clone();
    let matching = Envelope::encode(&Message("first".into()))
        .unwrap()
        .with_header("saga-id".into(), "Case-Saga".into())
        .unwrap();
    let matching_key = key("shop", "orders", matching.id());
    let other_tenant = key("peer", "orders", matching.id());
    let other_destination = key("shop", "review", matching.id());
    for key in [&matching_key, &other_tenant, &other_destination] {
        assert_eq!(
            store
                .schedule_incoming(key.clone(), matching.clone(), future)
                .await
                .unwrap(),
            Admission::Accepted
        );
    }
    let lower = Envelope::encode(&Message("not a match".into()))
        .unwrap()
        .with_header("saga-id".into(), "case-saga".into())
        .unwrap();
    let lower_key = key("shop", "orders", lower.id());
    store
        .schedule_incoming(lower_key.clone(), lower, future + TimeDelta::seconds(1))
        .await
        .unwrap();
    let second = Envelope::encode(&Message("later match".into()))
        .unwrap()
        .with_header("saga-id".into(), "Case-Saga".into())
        .unwrap();
    let second_key = key("shop", "orders", second.id());
    store
        .schedule_incoming(second_key.clone(), second, future + TimeDelta::seconds(2))
        .await
        .unwrap();
    let other_contract = Envelope::encode(&OtherMessage)
        .unwrap()
        .with_header("saga-id".into(), "Case-Saga".into())
        .unwrap();
    let other_contract_key = key("shop", "orders", other_contract.id());
    store
        .schedule_incoming(
            other_contract_key.clone(),
            other_contract,
            future + TimeDelta::seconds(3),
        )
        .await
        .unwrap();
    let long_saga = format!("{}é", "x".repeat(2046));
    let long = Envelope::encode(&Message("long saga name".into()))
        .unwrap()
        .with_header("saga-id".into(), long_saga.clone())
        .unwrap();
    let long_key = key("shop", "orders", long.id());
    store
        .schedule_incoming(long_key.clone(), long, future + TimeDelta::seconds(4))
        .await
        .unwrap();
    let long_neighbor = Envelope::encode(&Message("same prefix, different saga".into()))
        .unwrap()
        .with_header("saga-id".into(), format!("{}ê", "x".repeat(2046)))
        .unwrap();
    let long_neighbor_key = key("shop", "orders", long_neighbor.id());
    store
        .schedule_incoming(
            long_neighbor_key.clone(),
            long_neighbor,
            future + TimeDelta::seconds(5),
        )
        .await
        .unwrap();
    let pending = Envelope::encode(&Message("immediate, with matching metadata".into()))
        .unwrap()
        .with_header("saga-id".into(), "Case-Saga".into())
        .unwrap();
    let pending_key = key("shop", "orders", pending.id());
    assert_eq!(
        store.admit(pending_key.clone(), pending).await.unwrap(),
        Admission::Accepted
    );

    let unfiltered = store
        .scheduled_incoming_page(
            "shop".into(),
            alias.clone(),
            ScheduledFilter::default(),
            0,
            8,
        )
        .await
        .unwrap();
    assert_eq!(unfiltered.matched, 6);
    assert_eq!(unfiltered.bookings[0].contract, Message::NAME);
    assert_eq!(unfiltered.bookings[0].saga.as_deref(), Some("Case-Saga"));
    assert_eq!(unfiltered.bookings[4].key, long_key);
    assert_eq!(
        unfiltered.bookings[4].saga.as_deref(),
        Some(long_saga.as_str())
    );

    // Same BLOB and JSON path as the public query. Report whether the old
    // inferred binding and an explicitly typed binding match the stored bytes.
    let saga = "Case-Saga";
    let comparison: (i32, i32) = observer
        .query_row_as_named(
            r#"SELECT
                CASE WHEN RAWTOHEX(JSON_VALUE(envelope FORMAT JSON, '$.headers."saga-id"'))
                    = RAWTOHEX(:inferred) THEN 1 ELSE 0 END,
                CASE WHEN RAWTOHEX(JSON_VALUE(envelope FORMAT JSON, '$.headers."saga-id"'))
                    = RAWTOHEX(:typed) THEN 1 ELSE 0 END
            FROM raddle_custody WHERE tenant_key=:tenant AND destination_key=:route
                AND message_id=:id AND lane='I' AND state='S'"#,
            &[
                ("inferred", &saga),
                ("typed", &(&saga, &OracleType::Varchar2(2048))),
                ("tenant", &b"shop".as_slice()),
                ("route", &b"orders".as_slice()),
                ("id", &matching_key.message_id().as_bytes().as_slice()),
            ],
        )
        .unwrap();
    println!(
        "oracle_scheduled_metadata_raw_comparison inferred={} varchar2={}",
        comparison.0, comparison.1
    );
    assert_eq!(comparison.1, 1);

    let filter = || ScheduledFilter {
        contract: Some(Message::NAME.into()),
        saga: Some("Case-Saga".into()),
    };
    let first = store
        .scheduled_incoming_page("shop".into(), alias.clone(), filter(), 0, 1)
        .await
        .unwrap();
    assert_eq!(first.matched, 2);
    assert_eq!(first.bookings[0].key, matching_key);
    assert_eq!(first.bookings[0].due_at, future);
    assert_eq!(first.bookings[0].contract, Message::NAME);
    assert_eq!(first.bookings[0].saga.as_deref(), Some("Case-Saga"));
    let next = store
        .scheduled_incoming_page(
            "shop".into(),
            alias.clone(),
            filter(),
            first.next_offset.unwrap(),
            1,
        )
        .await
        .unwrap();
    assert_eq!(next.matched, 2);
    assert_eq!(next.bookings[0].key, second_key);
    assert!(next.next_offset.is_none());
    let beyond = store
        .scheduled_incoming_page("shop".into(), alias.clone(), filter(), 3, 1)
        .await
        .unwrap();
    assert_eq!(beyond.matched, 2);
    assert!(beyond.bookings.is_empty());
    let summary = store
        .summarize_scheduled_incoming("shop".into(), alias.clone())
        .await
        .unwrap();
    assert_eq!(
        summary,
        vec![
            (Message::NAME.to_owned(), 5),
            (OtherMessage::NAME.to_owned(), 1)
        ]
    );
    let long_filter = || ScheduledFilter {
        contract: None,
        saga: Some(long_saga.clone()),
    };
    let long_page = store
        .scheduled_incoming_page("shop".into(), alias.clone(), long_filter(), 0, 1)
        .await
        .unwrap();
    assert_eq!(long_page.matched, 1);
    assert_eq!(long_page.bookings[0].key, long_key);
    assert!(matches!(
        store
            .cancel_scheduled_matching("shop".into(), alias.clone(), ScheduledFilter::default())
            .await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(
        store
            .cancel_scheduled_matching("shop".into(), alias.clone(), filter())
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        store
            .cancel_scheduled_matching("shop".into(), alias.clone(), filter())
            .await
            .unwrap(),
        0
    );
    assert!(
        store
            .scheduled_incoming_at(long_key.clone())
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(
        store
            .cancel_scheduled_matching("shop".into(), alias, long_filter())
            .await
            .unwrap(),
        1
    );
    assert!(
        store
            .scheduled_incoming_at(long_key)
            .await
            .unwrap()
            .is_none()
    );
    for key in [
        lower_key,
        other_tenant,
        other_destination,
        other_contract_key,
        long_neighbor_key,
    ] {
        assert!(store.scheduled_incoming_at(key).await.unwrap().is_some());
    }
    assert_eq!(
        store.incoming_state(pending_key).await.unwrap(),
        Some(InboxState::Pending)
    );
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
