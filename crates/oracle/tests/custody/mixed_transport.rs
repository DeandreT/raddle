use std::{sync::Arc, time::Duration};

use oracle::{Connection, Version};
use raddle::{SubscriptionName, wire::Envelope};
use raddle_oracle::{
    Admission, Error, Handling, InboxState, Store,
    native_queue::{QueueState, ReceiveOutcome},
    outbox::{Outcome, Publication},
};
use raddle_testkit::{ScriptedTransport, SendOutcome};
use tokio::{sync::Notify, time::timeout};

use super::{
    Message, key,
    outbox::{RETRY_DELAY, worker},
    session_args,
};

fn mode_schema(observer: &Connection) -> (i64, i64) {
    observer
        .query_row_as(
            "SELECT
                (SELECT COUNT(*) FROM user_tab_columns WHERE table_name='RADDLE_CUSTODY'
                  AND column_name IN ('OUTBOX_TOKEN', 'OUTBOX_AFTER', 'OUTBOX_REFUSED')),
                (SELECT COUNT(*) FROM user_tables WHERE table_name='RADDLE_NATIVE_QUEUE')
             FROM dual",
            &[],
        )
        .map_err(Error::from)
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh Oracle OCI schema; remote sender is deterministic"]
async fn native_and_remote_dispatch_keep_same_key_custody_separate() {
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
        "oracle_mixed_scope_verified server={} oci={} remote_transport=deterministic",
        observer.server_version().map_err(Error::from).unwrap().0,
        Version::client().map_err(Error::from).unwrap()
    );

    let store = Store::new(user, password, descriptor, 2).unwrap();
    store.initialize().await.unwrap();
    assert_eq!(mode_schema(&observer), (0, 0));
    println!("oracle_mixed_base_schema_ready");
    store.initialize_outbox().await.unwrap();
    assert_eq!(mode_schema(&observer), (3, 0));
    println!("oracle_mixed_remote_schema_ready");
    store.initialize_native_queue().await.unwrap();
    assert_eq!(mode_schema(&observer), (3, 1));
    println!("oracle_mixed_native_schema_ready");

    let tenant = "shop";
    let alias = SubscriptionName::try_new("receipt").unwrap();
    let queue = store.native_queue(tenant, alias.clone()).unwrap();
    let native = Envelope::encode(&Message("native receipt".into()))
        .unwrap()
        .with_header("destination".into(), "not-the-configured-alias".into())
        .unwrap()
        .with_header("tenant".into(), "not-the-configured-tenant".into())
        .unwrap();
    let id = native.id();
    let remote =
        Envelope::with_identity(id, native.created_at(), &Message("remote receipt".into()))
            .unwrap()
            .with_header("destination".into(), "not-the-configured-alias".into())
            .unwrap()
            .with_header("tenant".into(), "not-the-configured-tenant".into())
            .unwrap();
    let native_bytes = native.to_vec().unwrap();
    let remote_bytes = remote.to_vec().unwrap();
    assert_ne!(native_bytes, remote_bytes);

    let source = Envelope::encode(&Message("source".into())).unwrap();
    let source_key = key(tenant, "source", source.id());
    let delivery = key(tenant, alias.as_str(), id);
    assert_eq!(
        store.admit(source_key.clone(), source).await.unwrap(),
        Admission::Accepted
    );
    let configured_queue = queue.clone();
    let staged_remote = remote.clone();
    let remote_alias = alias.clone();
    assert_eq!(
        store
            .handle(source_key.clone(), move |_, scope| {
                let local = scope.stage_native_outgoing(&configured_queue, &native)?;
                let remote = scope.stage_outgoing(remote_alias, &staged_remote)?;
                Ok((local, remote))
            })
            .await
            .unwrap(),
        Handling::Applied((delivery.clone(), delivery.clone()))
    );
    assert_eq!(
        store.incoming_state(source_key).await.unwrap(),
        Some(InboxState::Handled)
    );
    assert_eq!(queue.state(id).await.unwrap(), Some(QueueState::Staged));
    assert_eq!(store.incoming_state(delivery.clone()).await.unwrap(), None);
    assert_eq!(queue.receive_once().await.unwrap(), ReceiveOutcome::Idle);

    let script =
        ScriptedTransport::new([SendOutcome::FailAfterAcceptance, SendOutcome::Accept]).unwrap();
    let entered = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let mut first = worker(
        &store,
        &delivery,
        alias.as_str(),
        &remote,
        &script,
        Some((entered.clone(), resume.clone())),
    );
    let (uncertain, ()) = tokio::join!(first.run_once(), async {
        timeout(Duration::from_secs(5), entered.notified())
            .await
            .unwrap();
        // The same-key remote claim is live. A normal native handoff still
        // advances its own row, and has not yet created receiver inbox custody.
        assert_eq!(queue.state(id).await.unwrap(), Some(QueueState::Staged));
        assert_eq!(queue.handoff_once().await.unwrap(), Some(delivery.clone()));
        assert_eq!(queue.state(id).await.unwrap(), Some(QueueState::Ready));
        assert_eq!(store.incoming_state(delivery.clone()).await.unwrap(), None);
        resume.notify_one();
    });
    assert_eq!(
        uncertain.unwrap(),
        Outcome::Attempt {
            key: delivery.clone(),
            publication: Publication::Uncertain
        }
    );
    assert_eq!(queue.state(id).await.unwrap(), Some(QueueState::Ready));
    println!("oracle_mixed_native_sender_commit_remote_uncertain");

    assert_eq!(
        queue.receive_once().await.unwrap(),
        ReceiveOutcome::Admitted(delivery.clone())
    );
    assert_eq!(queue.state(id).await.unwrap(), None);
    assert_eq!(
        store.incoming_state(delivery.clone()).await.unwrap(),
        Some(InboxState::Pending)
    );
    assert_eq!(
        store
            .outgoing(delivery.clone())
            .await
            .unwrap()
            .unwrap()
            .to_vec()
            .unwrap(),
        remote_bytes
    );
    println!("oracle_mixed_native_receiver_commit_remote_retained");

    tokio::time::sleep(RETRY_DELAY).await;
    let mut retry = worker(&store, &delivery, alias.as_str(), &remote, &script, None);
    assert_eq!(
        retry.run_once().await.unwrap(),
        Outcome::Attempt {
            key: delivery.clone(),
            publication: Publication::Confirmed
        }
    );
    assert!(store.outgoing(delivery.clone()).await.unwrap().is_none());
    assert_eq!(
        store.incoming_state(delivery.clone()).await.unwrap(),
        Some(InboxState::Pending)
    );
    assert_eq!(
        store
            .handle(delivery.clone(), move |envelope, scope| {
                assert_eq!(scope.key().tenant(), tenant);
                assert_eq!(scope.key().destination().as_str(), "receipt");
                assert_eq!(envelope.id(), id);
                assert_eq!(envelope.to_vec()?, native_bytes);
                Ok(())
            })
            .await
            .unwrap(),
        Handling::Applied(())
    );
    assert_eq!(
        store.incoming_state(delivery).await.unwrap(),
        Some(InboxState::Handled)
    );
    assert_eq!(queue.receive_once().await.unwrap(), ReceiveOutcome::Idle);
    assert_eq!(retry.run_once().await.unwrap(), Outcome::Idle);
    let receipts = script.receipts().unwrap();
    assert_eq!(receipts.len(), 2);
    assert!(
        receipts
            .iter()
            .all(|receipt| receipt.message_id == id && receipt.destination == alias.as_str())
    );
    println!("oracle_mixed_remote_confirmation_native_inbox_verified");
}
