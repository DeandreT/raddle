use std::time::Duration;

use oracle::Version;
use raddle::wire::Envelope;
use raddle_oracle::{Admission, Error, InboxState, Scope, Store, inbox::InboxWorker};

use super::{Message, key, session_args, terminal_inbox::scoped_observer};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh authorized Oracle OCI schema"]
async fn ordinary_inbox_recovers_only_a_departed_owners_reservation() {
    let (user, password, descriptor, pdb) = session_args();
    let observer = scoped_observer(&user, &password, &descriptor, &pdb, Duration::from_secs(5));
    println!(
        "oracle_orphan_scope_verified server={} oci={}",
        observer.server_version().map_err(Error::from).unwrap().0,
        Version::client().map_err(Error::from).unwrap()
    );
    drop(observer);
    let connect = || Store::new(user.as_str(), password.as_str(), descriptor.as_str(), 1).unwrap();
    let departing_store = connect();
    departing_store.initialize().await.unwrap();
    departing_store.initialize_inbox_ownership().await.unwrap();
    println!("oracle_orphan_ownership_schema_ready");

    let departing = departing_store.register_inbox_node().await.unwrap();
    let departed_id = departing.id();
    let peer_store = connect();
    let peer = peer_store.register_inbox_node().await.unwrap();
    let recovery_store = connect();
    let recovery = recovery_store.register_inbox_node().await.unwrap();
    assert_ne!(peer.id(), recovery.id());
    assert_ne!(departed_id, recovery.id());

    let orphan = Envelope::encode(&Message("recover this delivery".into())).unwrap();
    let orphan_bytes = orphan.to_vec().unwrap();
    let target = key("shop", "orders", orphan.id());
    let other_binding = key("shop", "review", orphan.id());
    let protected = Envelope::encode(&Message("owned by live peer".into())).unwrap();
    let protected_bytes = protected.to_vec().unwrap();
    let live_key = key("shop", "orders", protected.id());
    assert_eq!(
        departing
            .admit(target.clone(), orphan.clone())
            .await
            .unwrap(),
        Admission::Accepted
    );
    assert_eq!(
        departing
            .admit(other_binding.clone(), orphan.clone())
            .await
            .unwrap(),
        Admission::Accepted
    );
    assert_eq!(
        peer.admit(live_key.clone(), protected).await.unwrap(),
        Admission::Accepted
    );
    drop(departing);
    drop(departing_store);
    let mut worker = InboxWorker::new(
        recovery_store.clone(),
        "shop",
        target.destination().clone(),
        |envelope: &Envelope, _: &mut Scope<'_>| Ok(envelope.to_vec()?),
    )
    .unwrap();
    let poll_orphan = || recovery.recover_one("shop", target.destination().clone());

    assert_eq!(
        recovery_store.admit(target.clone(), orphan).await.unwrap(),
        Admission::Duplicate(InboxState::Pending)
    );
    assert!(!recovery.handoff(target.clone()).await.unwrap());
    assert!(matches!(
        recovery_store.handle(target.clone(), |_, _| Ok(())).await,
        Err(Error::InboxOwned)
    ));
    assert_eq!(poll_orphan().await.unwrap(), None);
    assert_eq!(worker.run_once().await.unwrap(), None);
    assert_eq!(
        recovery_store.incoming_owner(target.clone()).await.unwrap(),
        Some(departed_id)
    );
    assert_eq!(
        recovery_store
            .incoming_owner(live_key.clone())
            .await
            .unwrap(),
        Some(peer.id())
    );
    println!("oracle_orphan_registered_owners_block_ordinary_dispatch");

    assert!(recovery_store.depart_inbox_node(departed_id).await.unwrap());
    assert_eq!(
        recovery_store.incoming_owner(target.clone()).await.unwrap(),
        Some(departed_id)
    );
    assert_eq!(worker.run_once().await.unwrap(), None);
    println!("oracle_orphan_departure_recorded_reservation_not_yet_released");

    assert_eq!(poll_orphan().await.unwrap(), Some(target.clone()));
    assert_eq!(poll_orphan().await.unwrap(), None);
    assert_eq!(
        recovery_store.incoming_owner(target.clone()).await.unwrap(),
        None
    );
    assert_eq!(
        recovery_store.incoming_state(target.clone()).await.unwrap(),
        Some(InboxState::Pending)
    );
    assert_eq!(
        recovery_store
            .incoming_owner(live_key.clone())
            .await
            .unwrap(),
        Some(peer.id())
    );
    assert_eq!(
        recovery_store
            .incoming_owner(other_binding.clone())
            .await
            .unwrap(),
        Some(departed_id)
    );
    println!("oracle_orphan_exact_recovery_committed_live_peer_and_other_binding_untouched");

    assert_eq!(
        worker.run_once().await.unwrap(),
        Some((target.clone(), orphan_bytes))
    );
    assert_eq!(
        recovery_store.incoming_state(target.clone()).await.unwrap(),
        Some(InboxState::Handled)
    );
    assert_eq!(worker.run_once().await.unwrap(), None);
    assert!(peer.handoff(live_key.clone()).await.unwrap());
    assert_eq!(
        worker.run_once().await.unwrap(),
        Some((live_key, protected_bytes))
    );
    assert_eq!(
        recovery_store.incoming_owner(other_binding).await.unwrap(),
        Some(departed_id)
    );
    println!("oracle_orphan_recovered_delivery_handled_original_bytes");
}
