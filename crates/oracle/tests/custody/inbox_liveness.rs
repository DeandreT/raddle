use std::time::Duration;

use oracle::Version;
use raddle::wire::Envelope;
use raddle_oracle::{Admission, Error, InboxState, Scope, Store, inbox::InboxWorker};
use tokio::time::{Instant, sleep_until};

use super::{Message, key, session_args, terminal_inbox::scoped_observer};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh authorized Oracle OCI schema"]
async fn expired_inbox_membership_is_detected_before_ordinary_recovery() {
    let (user, password, descriptor, pdb) = session_args();
    let observer = scoped_observer(&user, &password, &descriptor, &pdb, Duration::from_secs(5));
    println!(
        "oracle_inbox_liveness_scope_verified server={} oci={}",
        observer.server_version().map_err(Error::from).unwrap().0,
        Version::client().map_err(Error::from).unwrap()
    );
    drop(observer);
    let connect = || Store::new(user.as_str(), password.as_str(), descriptor.as_str(), 1).unwrap();
    let recovery_store = connect();
    recovery_store.initialize().await.unwrap();
    recovery_store.initialize_inbox_ownership().await.unwrap();
    recovery_store.initialize_inbox_heartbeats().await.unwrap();
    println!("oracle_inbox_liveness_schema_ready");

    let recovery = recovery_store
        .register_heartbeating_inbox_node(Duration::from_secs(45))
        .await
        .unwrap();
    let peer = connect()
        .register_heartbeating_inbox_node(Duration::from_secs(45))
        .await
        .unwrap();
    let stop_after = Duration::from_secs(8);
    let stopping = connect()
        .register_heartbeating_inbox_node(stop_after)
        .await
        .unwrap();
    let buffered = Envelope::encode(&Message("owner stops heartbeating".into())).unwrap();
    let buffered_bytes = buffered.to_vec().unwrap();
    let target = key("shop", "orders", buffered.id());
    let protected = Envelope::encode(&Message("peer keeps heartbeating".into())).unwrap();
    let peer_key = key("shop", "orders", protected.id());
    assert_eq!(
        stopping.admit(target.clone(), buffered).await.unwrap(),
        Admission::Accepted
    );
    assert_eq!(
        peer.admit(peer_key.clone(), protected).await.unwrap(),
        Admission::Accepted
    );
    let mut worker = InboxWorker::new(
        recovery_store.clone(),
        "shop",
        target.destination().clone(),
        |envelope: &Envelope, _: &mut Scope<'_>| Ok(envelope.to_vec()?),
    )
    .unwrap();
    let poll = || recovery.recover_one("shop", target.destination().clone());

    stopping.heartbeat().await.unwrap();
    let expires_after = Instant::now() + stop_after + Duration::from_millis(250);
    assert_eq!(recovery.reap_expired_peer().await.unwrap(), None);
    assert_eq!(poll().await.unwrap(), None);
    assert_eq!(worker.run_once().await.unwrap(), None);
    println!("oracle_inbox_liveness_before_deadline_no_release stopped_ms=8000 peer_ms=45000");

    // An actual deadline elapses in the fixture. No timestamp or membership
    // row is rewritten by the test.
    sleep_until(expires_after).await;
    peer.heartbeat().await.unwrap();
    recovery.heartbeat().await.unwrap();
    assert!(matches!(
        stopping.heartbeat().await,
        Err(Error::InboxNodeDeparted)
    ));
    assert!(matches!(
        stopping.handoff(target.clone()).await,
        Err(Error::InboxNodeDeparted)
    ));
    assert_eq!(poll().await.unwrap(), None);
    assert_eq!(worker.run_once().await.unwrap(), None);
    println!("oracle_inbox_liveness_expired_owner_fenced_before_scan");

    assert_eq!(
        recovery.reap_expired_peer().await.unwrap(),
        Some(stopping.id())
    );
    assert_eq!(recovery.reap_expired_peer().await.unwrap(), None);
    assert_eq!(
        recovery_store.incoming_owner(target.clone()).await.unwrap(),
        Some(stopping.id())
    );
    assert_eq!(
        recovery_store
            .incoming_owner(peer_key.clone())
            .await
            .unwrap(),
        Some(peer.id())
    );
    assert_eq!(worker.run_once().await.unwrap(), None);
    println!("oracle_inbox_liveness_scan_removed_membership_only_live_peer_retained");

    assert_eq!(poll().await.unwrap(), Some(target.clone()));
    assert_eq!(poll().await.unwrap(), None);
    assert_eq!(
        worker.run_once().await.unwrap(),
        Some((target.clone(), buffered_bytes))
    );
    assert_eq!(
        recovery_store.incoming_state(target.clone()).await.unwrap(),
        Some(InboxState::Handled)
    );
    assert_eq!(worker.run_once().await.unwrap(), None);
    assert_eq!(
        recovery_store.incoming_owner(peer_key).await.unwrap(),
        Some(peer.id())
    );
    println!("oracle_inbox_liveness_normal_worker_handled_original");
}
