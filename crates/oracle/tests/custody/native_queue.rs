use std::time::Duration;

use oracle::{Connection, Version};
use raddle::{SubscriptionName, wire::Envelope};
use raddle_oracle::{
    Admission, DeliveryKey, Error, Handling, InboxState, Store,
    native_queue::{NativeQueue, QueueState, ReceiveOutcome},
};
use uuid::Uuid;

use super::{Message, key, session_args};

async fn admit_source(store: &Store, tenant: &str) -> DeliveryKey {
    let request = Envelope::encode(&Message("source".into())).unwrap();
    let source = key(tenant, "source", request.id());
    assert_eq!(
        store.admit(source.clone(), request).await.unwrap(),
        Admission::Accepted
    );
    source
}

async fn stage(store: &Store, tenant: &str, queue: &NativeQueue, body: &Envelope) -> DeliveryKey {
    let source = admit_source(store, tenant).await;
    let queue = queue.clone();
    let body = body.clone();
    let Handling::Applied(delivery) = store
        .handle(source.clone(), move |_, scope| {
            scope.stage_native_outgoing(&queue, &body)
        })
        .await
        .unwrap()
    else {
        panic!("source handler did not commit native staging");
    };
    assert_eq!(
        store.incoming_state(source).await.unwrap(),
        Some(InboxState::Handled)
    );
    delivery
}

fn queue(store: &Store, tenant: &str, alias: &str) -> NativeQueue {
    store
        .native_queue(tenant, SubscriptionName::try_new(alias).unwrap())
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh authorized Oracle OCI schema; no external transport"]
async fn native_queue_moves_sender_and_receiver_custody_in_separate_commits() {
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
        "oracle_native_queue_scope_verified server={} oci={}",
        observer.server_version().map_err(Error::from).unwrap().0,
        Version::client().map_err(Error::from).unwrap()
    );
    let store = Store::new(user.clone(), password.clone(), descriptor.clone(), 2).unwrap();
    store.initialize().await.unwrap();
    println!("oracle_native_queue_inbox_schema_ready");
    store.initialize_native_queue().await.unwrap();
    println!("oracle_native_queue_schema_ready");

    let subject = queue(&store, "shop", "receipt");
    let sibling = queue(&store, "shop", "review");
    let neighbor = queue(&store, "neighbor", "receipt");
    let other_store = Store::new(user, password, descriptor, 2).unwrap();
    let wrong_store = queue(&other_store, "shop", "receipt");
    let id = Uuid::parse_str("01234567-89ab-4def-8123-456789abcdef").unwrap();
    let created = Envelope::encode(&Message(String::new()))
        .unwrap()
        .created_at();
    let body = Envelope::with_identity(id, created, &Message("Ω".repeat(40_000)))
        .unwrap()
        .with_header("destination".into(), "wrong-route".into())
        .unwrap()
        .with_header("tenant".into(), "neighbor".into())
        .unwrap();
    let subject_key = key("shop", "receipt", id);

    // The source handler writes native staging, then refuses. The source
    // remains pending and the native worker cannot see a staged delivery.
    let source = admit_source(&store, "shop").await;
    let (staged_queue, staged_body) = (subject.clone(), body.clone());
    let refused = store
        .handle(source.clone(), move |_, scope| {
            scope.stage_native_outgoing(&staged_queue, &staged_body)?;
            Err::<(), _>(Error::Rejected)
        })
        .await;
    assert!(matches!(refused, Err(Error::Rejected)));
    assert_eq!(
        store.incoming_state(source.clone()).await.unwrap(),
        Some(InboxState::Pending)
    );
    assert_eq!(subject.state(id).await.unwrap(), None);
    let (other_tenant, body_for_mismatch) = (neighbor.clone(), body.clone());
    for wrong_queue in [other_tenant, wrong_store] {
        let body = body_for_mismatch.clone();
        let mismatch = store
            .handle(source.clone(), move |_, scope| {
                assert!(matches!(
                    scope.stage_native_outgoing(&wrong_queue, &body),
                    Err(Error::Invalid(_))
                ));
                Ok(())
            })
            .await;
        assert!(matches!(mismatch, Err(Error::RollbackOnly)));
    }
    assert_eq!(subject.state(id).await.unwrap(), None);
    assert_eq!(neighbor.state(id).await.unwrap(), None);
    assert_eq!(subject.handoff_once().await.unwrap(), None);

    assert_eq!(stage(&store, "shop", &subject, &body).await, subject_key);
    let sibling_key = stage(&store, "shop", &sibling, &body).await;
    let neighbor_key = stage(&store, "neighbor", &neighbor, &body).await;
    assert_eq!(subject.state(id).await.unwrap(), Some(QueueState::Staged));
    assert!(store.outgoing(subject_key.clone()).await.unwrap().is_none());
    assert_eq!(subject.receive_once().await.unwrap(), ReceiveOutcome::Idle);

    // A competing database transaction holds this exact row. The sender skips
    // it without taking custody of a same-ID row in another binding.
    let locked_id: String = observer
        .query_row_as(
            "SELECT RAWTOHEX(message_id) FROM raddle_native_queue
         WHERE tenant_key=:1 AND destination_key=:2 AND message_id=:3 FOR UPDATE NOWAIT",
            &[
                &subject_key.tenant().as_bytes(),
                &subject_key.destination().as_str().as_bytes(),
                &id.as_bytes().as_slice(),
            ],
        )
        .map_err(Error::from)
        .unwrap();
    assert_eq!(locked_id, "0123456789AB4DEF8123456789ABCDEF");
    assert_eq!(subject.handoff_once().await.unwrap(), None);
    assert_eq!(
        neighbor.handoff_once().await.unwrap(),
        Some(neighbor_key.clone())
    );
    observer.rollback().map_err(Error::from).unwrap();

    assert_eq!(
        subject.handoff_once().await.unwrap(),
        Some(subject_key.clone())
    );
    assert_eq!(subject.state(id).await.unwrap(), Some(QueueState::Ready));
    assert_eq!(sibling.state(id).await.unwrap(), Some(QueueState::Staged));
    assert_eq!(
        store.incoming_state(subject_key.clone()).await.unwrap(),
        None
    );
    // Idempotent staging cannot move ready custody back to the sender.
    assert_eq!(stage(&store, "shop", &subject, &body).await, subject_key);
    assert_eq!(subject.handoff_once().await.unwrap(), None);
    println!("oracle_native_queue_sender_move_verified");

    assert_eq!(
        subject.receive_once().await.unwrap(),
        ReceiveOutcome::Admitted(subject_key.clone())
    );
    assert_eq!(subject.state(id).await.unwrap(), None);
    assert_eq!(
        store.incoming_state(subject_key.clone()).await.unwrap(),
        Some(InboxState::Pending)
    );
    assert_eq!(subject.receive_once().await.unwrap(), ReceiveOutcome::Idle);
    let expected = body.to_vec().unwrap();
    assert_eq!(
        store
            .handle(subject_key.clone(), move |delivered, scope| {
                assert_eq!(scope.key().tenant(), "shop");
                assert_eq!(scope.key().destination().as_str(), "receipt");
                assert_eq!(delivered.id(), id);
                assert_eq!(delivered.to_vec()?, expected);
                Ok(())
            })
            .await
            .unwrap(),
        Handling::Applied(())
    );
    // A repeat with the exact bytes may settle against already handled custody
    // without resetting it to Pending.
    assert_eq!(stage(&store, "shop", &subject, &body).await, subject_key);
    assert_eq!(
        subject.handoff_once().await.unwrap(),
        Some(subject_key.clone())
    );
    assert_eq!(
        subject.receive_once().await.unwrap(),
        ReceiveOutcome::Admitted(subject_key.clone())
    );
    assert_eq!(
        store.incoming_state(subject_key).await.unwrap(),
        Some(InboxState::Handled)
    );

    // Both legitimate orderings of a same-key stage and receive succeed. A
    // stage that begins after the transfer may leave a new identical copy;
    // one more pair of polls settles it against the already pending inbox.
    let overlap = Envelope::encode(&Message("overlapping stage and receive".into())).unwrap();
    let overlap_id = overlap.id();
    let overlap_key = stage(&store, "shop", &subject, &overlap).await;
    assert_eq!(
        subject.handoff_once().await.unwrap(),
        Some(overlap_key.clone())
    );
    let (staged_again, received) = tokio::join!(
        stage(&store, "shop", &subject, &overlap),
        subject.receive_once()
    );
    assert_eq!(staged_again, overlap_key);
    let received = match received.unwrap() {
        ReceiveOutcome::Idle => subject.receive_once().await.unwrap(),
        result => result,
    };
    assert_eq!(received, ReceiveOutcome::Admitted(overlap_key.clone()));
    if let Some(repeat) = subject.handoff_once().await.unwrap() {
        assert_eq!(repeat, overlap_key);
        assert_eq!(
            subject.receive_once().await.unwrap(),
            ReceiveOutcome::Admitted(overlap_key.clone())
        );
    }
    assert_eq!(subject.state(overlap_id).await.unwrap(), None);
    assert_eq!(
        store.incoming_state(overlap_key).await.unwrap(),
        Some(InboxState::Pending)
    );

    // Retain a real identity conflict, with another ready row already behind
    // it in the same binding. Use a higher UUID to break any timestamp tie.
    let different = Envelope::with_identity(id, created, &Message("conflict".into())).unwrap();
    assert_eq!(
        store
            .admit(neighbor_key.clone(), different.clone())
            .await
            .unwrap(),
        Admission::Accepted
    );
    let later = Envelope::with_identity(
        Uuid::from_u128(u128::MAX),
        created,
        &Message("healthy same binding".into()),
    )
    .unwrap();
    let later_key = stage(&store, "neighbor", &neighbor, &later).await;
    assert_eq!(
        neighbor.handoff_once().await.unwrap(),
        Some(later_key.clone())
    );
    assert_eq!(
        neighbor.receive_once().await.unwrap(),
        ReceiveOutcome::Conflicted(neighbor_key.clone())
    );
    assert_eq!(
        neighbor.state(id).await.unwrap(),
        Some(QueueState::Conflicted)
    );
    assert_eq!(
        stage(&store, "neighbor", &neighbor, &body).await,
        neighbor_key
    );
    let wrong_source = admit_source(&store, "neighbor").await;
    let (parked_queue, staged_different) = (neighbor.clone(), different.clone());
    assert!(matches!(
        store
            .handle(wrong_source.clone(), move |_, scope| scope
                .stage_native_outgoing(&parked_queue, &staged_different))
            .await,
        Err(Error::IdentityConflict)
    ));
    assert_eq!(
        store.incoming_state(wrong_source).await.unwrap(),
        Some(InboxState::Pending)
    );
    assert_eq!(
        neighbor
            .conflicted(id)
            .await
            .unwrap()
            .unwrap()
            .to_vec()
            .unwrap(),
        body.to_vec().unwrap()
    );
    assert_eq!(
        store.admit(neighbor_key, different).await.unwrap(),
        Admission::Duplicate(InboxState::Pending)
    );
    assert_eq!(
        neighbor.receive_once().await.unwrap(),
        ReceiveOutcome::Admitted(later_key.clone())
    );
    assert_eq!(
        store.incoming_state(later_key).await.unwrap(),
        Some(InboxState::Pending)
    );
    assert_eq!(neighbor.receive_once().await.unwrap(), ReceiveOutcome::Idle);
    assert_eq!(
        neighbor.state(id).await.unwrap(),
        Some(QueueState::Conflicted)
    );
    assert_eq!(
        sibling.handoff_once().await.unwrap(),
        Some(sibling_key.clone())
    );
    assert_eq!(
        sibling.receive_once().await.unwrap(),
        ReceiveOutcome::Admitted(sibling_key.clone())
    );
    assert_eq!(
        store.incoming_state(sibling_key).await.unwrap(),
        Some(InboxState::Pending)
    );
    println!("oracle_native_queue_receiver_move_conflict_and_same_binding_progress_verified");
}
