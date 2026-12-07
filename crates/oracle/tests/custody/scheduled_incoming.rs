use std::time::Duration;

use chrono::{DateTime, NaiveDateTime, TimeDelta, Utc};
use oracle::{Connection, Version};
use raddle::wire::Envelope;
use raddle_oracle::{Admission, Error, Handling, InboxState, Scope, Store, inbox::InboxWorker};

use super::{Message, key, session_args};

pub(super) fn oracle_now(observer: &Connection) -> DateTime<Utc> {
    // Oracle converts to UTC before returning a zone-free timestamp to OCI.
    let utc: NaiveDateTime = observer
        .query_row_as(
            "SELECT CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP(9)) FROM dual",
            &[],
        )
        .map_err(Error::from)
        .unwrap();
    utc.and_utc()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh authorized Oracle OCI schema"]
async fn explicit_booking_waits_for_due_promotion_then_dispatches_in_its_binding() {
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
        "oracle_scheduled_scope_verified server={} oci={}",
        observer.server_version().map_err(Error::from).unwrap().0,
        Version::client().map_err(Error::from).unwrap()
    );
    let booking_store = Store::new(user.clone(), password.clone(), descriptor.clone(), 2).unwrap();
    booking_store.initialize().await.unwrap();
    println!("oracle_scheduled_base_schema_ready");
    booking_store.initialize_scheduled_incoming().await.unwrap();
    println!("oracle_scheduled_booking_schema_ready");

    let subject_wire = Envelope::encode(&Message("scheduled".into()))
        .unwrap()
        .with_header("destination".into(), "review".into())
        .unwrap()
        .with_header("tenant".into(), "neighbor".into())
        .unwrap();
    let id = subject_wire.id();
    let subject = key("shop", "orders", id);
    let other_destination = key("shop", "review", id);
    let other_tenant = key("neighbor", "orders", id);
    let due = oracle_now(&observer) + TimeDelta::seconds(12);
    let later = due + TimeDelta::hours(1);
    for (binding, at) in [
        (&subject, due),
        (&other_destination, later),
        (&other_tenant, later),
    ] {
        assert_eq!(
            booking_store
                .schedule_incoming(binding.clone(), subject_wire.clone(), at)
                .await
                .unwrap(),
            Admission::Accepted
        );
    }
    assert_eq!(
        booking_store
            .schedule_incoming(subject.clone(), subject_wire.clone(), due)
            .await
            .unwrap(),
        Admission::Duplicate(InboxState::Scheduled)
    );
    assert!(matches!(
        booking_store
            .schedule_incoming(subject.clone(), subject_wire.clone(), later)
            .await,
        Err(Error::IdentityConflict)
    ));
    let different =
        Envelope::with_identity(id, subject_wire.created_at(), &Message("different".into()))
            .unwrap();
    assert!(matches!(
        booking_store
            .schedule_incoming(subject.clone(), different, due)
            .await,
        Err(Error::IdentityConflict)
    ));
    let immediate = Envelope::encode(&Message("immediate".into())).unwrap();
    let immediate_id = immediate.id();
    let immediate_key = key("shop", "orders", immediate_id);
    assert_eq!(
        booking_store
            .admit(immediate_key.clone(), immediate)
            .await
            .unwrap(),
        Admission::Accepted
    );
    drop(booking_store);

    let store = Store::new(user, password, descriptor, 2).unwrap();
    let alias = subject.destination().clone();
    let expected = subject_wire.to_vec().unwrap();
    let mut worker = InboxWorker::new(
        store.clone(),
        "shop",
        alias.clone(),
        move |envelope: &Envelope, scope: &mut Scope<'_>| {
            assert_eq!(scope.key().tenant(), "shop");
            assert_eq!(scope.key().destination().as_str(), "orders");
            if envelope.id() == id {
                assert_eq!(envelope.to_vec()?, expected);
            } else {
                assert_eq!(envelope.id(), immediate_id);
            }
            Ok(envelope.id())
        },
    )
    .unwrap();
    assert_eq!(
        store.incoming_state(subject.clone()).await.unwrap(),
        Some(InboxState::Scheduled)
    );
    assert_eq!(
        store
            .admit(subject.clone(), subject_wire.clone())
            .await
            .unwrap(),
        Admission::Duplicate(InboxState::Scheduled)
    );
    assert_eq!(
        store
            .handle(subject.clone(), |_, _| -> Result<(), Error> {
                panic!("exact handler ran before promotion")
            })
            .await
            .unwrap(),
        Handling::Scheduled
    );
    assert_eq!(
        store
            .promote_due_incoming("shop", alias.clone())
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        worker.run_once().await.unwrap(),
        Some((immediate_key, immediate_id))
    );
    assert_eq!(worker.run_once().await.unwrap(), None);
    let remaining = (due - oracle_now(&observer)).to_std().unwrap();
    assert!(!remaining.is_zero());
    println!("oracle_scheduled_early_block_and_immediate_dispatch_verified");

    tokio::time::sleep(remaining + Duration::from_millis(100)).await;
    assert!(oracle_now(&observer) >= due);
    assert_eq!(worker.run_once().await.unwrap(), None);
    assert_eq!(
        store
            .promote_due_incoming("shop", alias.clone())
            .await
            .unwrap(),
        Some(subject.clone())
    );
    assert_eq!(
        store.incoming_state(subject.clone()).await.unwrap(),
        Some(InboxState::Pending)
    );
    assert_eq!(
        store.promote_due_incoming("shop", alias).await.unwrap(),
        None
    );
    for sibling in [&other_destination, &other_tenant] {
        assert_eq!(
            store.incoming_state(sibling.clone()).await.unwrap(),
            Some(InboxState::Scheduled)
        );
        assert_eq!(
            store
                .promote_due_incoming(sibling.tenant(), sibling.destination().clone())
                .await
                .unwrap(),
            None
        );
    }
    println!("oracle_scheduled_exact_due_promotion_committed");

    assert_eq!(
        worker.run_once().await.unwrap(),
        Some((subject.clone(), id))
    );
    assert_eq!(
        store.incoming_state(subject.clone()).await.unwrap(),
        Some(InboxState::Handled)
    );
    assert_eq!(
        store
            .schedule_incoming(subject, subject_wire, later)
            .await
            .unwrap(),
        Admission::Duplicate(InboxState::Handled)
    );
    assert_eq!(worker.run_once().await.unwrap(), None);
    println!("oracle_scheduled_registered_dispatch_and_identity_verified");
}
