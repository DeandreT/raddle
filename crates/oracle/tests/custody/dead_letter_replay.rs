use std::time::Duration;

use chrono::NaiveDateTime;
use oracle::Version;
use raddle::wire::Envelope;
use raddle_oracle::{
    Admission, Error, InboxState, Scope, Store,
    inbox::{FailurePolicy, InboxWorker, PollOutcome},
};
use uuid::Uuid;

use super::{
    Message, key, session_args,
    terminal_inbox::{database_utc, scoped_observer},
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh isolated Oracle OCI fixture"]
async fn selected_terminal_record_requeues_unchanged_for_the_normal_worker() {
    println!("oracle_replay_phase=setup");
    let (user, password, descriptor, pdb) = session_args();
    let observer = scoped_observer(&user, &password, &descriptor, &pdb, Duration::from_secs(5));
    println!(
        "oracle_replay_scope_verified server={} oci={}",
        observer.server_version().map_err(Error::from).unwrap().0,
        Version::client().map_err(Error::from).unwrap()
    );
    drop(observer);
    let store = Store::new(user.as_str(), password.as_str(), descriptor.as_str(), 1).unwrap();
    store.initialize().await.unwrap();
    store.initialize_dead_letters().await.unwrap();
    store.initialize_dead_letter_replay().await.unwrap();
    println!("oracle_replay_schema_ready");

    let id = Uuid::parse_str("01234567-89ab-4def-8123-456789abcdef").unwrap();
    let created = Envelope::encode(&Message(String::new()))
        .unwrap()
        .created_at();
    // This case proves replay identity and bytes; the accepted custody tests
    // already cover larger BLOB transfers.
    let original = Envelope::with_identity(id, created, &Message("original Ω order".into()))
        .unwrap()
        .with_header("destination".into(), "untrusted-alias".into())
        .unwrap()
        .with_header("tenant".into(), "untrusted-tenant".into())
        .unwrap()
        .correlated(Uuid::new_v4(), Uuid::new_v4())
        .unwrap();
    let other =
        Envelope::with_identity(id, created, &Message("same ID, different delivery".into()))
            .unwrap();
    let original_bytes = original.to_vec().unwrap();
    let other_bytes = other.to_vec().unwrap();
    let target = key("shop", "orders", id);
    let sibling = key("shop", "review", id);
    for (binding, envelope) in [(&target, original), (&sibling, other)] {
        let alias = binding.destination().as_str();
        println!("oracle_replay_admit_begin binding={alias}");
        assert_eq!(
            store
                .admit(binding.clone(), envelope)
                .await
                .unwrap_or_else(|error| panic!(
                    "admission did not confirm for binding {alias}: {error:?}"
                )),
            Admission::Accepted
        );
        println!("oracle_replay_admit_committed binding={alias}");
        let mut worker = InboxWorker::new(
            store.clone(),
            binding.tenant(),
            binding.destination().clone(),
            |_: &Envelope, _: &mut Scope<'_>| -> Result<(), Error> { Err(Error::Rejected) },
        )
        .unwrap();
        println!("oracle_replay_terminal_begin binding={alias}");
        assert_eq!(
            worker
                .run_once_with_policy(FailurePolicy::DeadLetterRejected)
                .await
                .unwrap_or_else(|error| panic!(
                    "terminal move did not confirm for binding {alias}: {error:?}"
                )),
            PollOutcome::DeadLettered(binding.clone())
        );
        println!("oracle_replay_terminal_committed binding={alias}");
        assert_eq!(store.incoming_state(binding.clone()).await.unwrap(), None);
    }
    let selected = store
        .dead_letter_record(target.clone())
        .await
        .unwrap()
        .unwrap();
    let failure = selected.failure();
    assert_eq!(failure.key, target);
    assert_eq!(failure.envelope.to_vec().unwrap(), original_bytes);
    assert_eq!(failure.failure_code, "rejected");
    let unaffected = store.dead_letter(sibling.clone()).await.unwrap().unwrap();
    assert_eq!(unaffected.key, sibling);
    assert_eq!(unaffected.envelope.to_vec().unwrap(), other_bytes);
    println!("oracle_replay_same_id_terminal_records_verified");
    println!("oracle_replay_setup_complete");

    println!("oracle_replay_phase=behavior");
    let observer = scoped_observer(&user, &password, &descriptor, &pdb, Duration::from_secs(5));
    let before = database_utc(&observer);
    println!("oracle_replay_move_begin binding=orders");
    assert!(store.replay_dead_letter(&selected).await.unwrap());
    println!("oracle_replay_move_committed binding=orders");
    let after = database_utc(&observer);
    assert!(!store.replay_dead_letter(&selected).await.unwrap());
    assert!(store.dead_letter(target.clone()).await.unwrap().is_none());
    assert_eq!(
        store.incoming_state(target.clone()).await.unwrap(),
        Some(InboxState::Pending)
    );
    assert_eq!(store.incoming_state(sibling.clone()).await.unwrap(), None);
    let retained = store.dead_letter(sibling.clone()).await.unwrap().unwrap();
    assert_eq!(retained.key, sibling);
    assert_eq!(retained.envelope.to_vec().unwrap(), other_bytes);
    assert_eq!(retained.failed_at, unaffected.failed_at);
    assert_eq!(retained.failure_code, unaffected.failure_code);
    assert_eq!(retained.failure_message, unaffected.failure_message);

    let (count, first, last): (i64, NaiveDateTime, NaiveDateTime) = observer
        .query_row_as(
            "SELECT replay_count, CAST(SYS_EXTRACT_UTC(first_failed_at) AS TIMESTAMP(9)),
                    CAST(SYS_EXTRACT_UTC(last_replayed_at) AS TIMESTAMP(9))
             FROM raddle_dead_letter_history
             WHERE tenant_key=:1 AND destination_key=:2 AND message_id=:3",
            &[
                &target.tenant().as_bytes(),
                &target.destination().as_str().as_bytes(),
                &id.as_bytes().as_slice(),
            ],
        )
        .unwrap();
    assert_eq!(count, 1);
    assert_eq!(first, failure.failed_at.naive_utc());
    assert!((before..=after).contains(&last));
    assert_eq!(
        observer
            .query_row_as::<i64>("SELECT COUNT(*) FROM raddle_dead_letter_history", &[])
            .unwrap(),
        1
    );
    println!("oracle_replay_exact_move_and_history_verified");

    let mut worker = InboxWorker::new(
        store.clone(),
        target.tenant(),
        target.destination().clone(),
        |envelope: &Envelope, _: &mut Scope<'_>| Ok(envelope.to_vec()?),
    )
    .unwrap();
    println!("oracle_replay_worker_begin binding=orders");
    assert_eq!(
        worker.run_once().await.unwrap(),
        Some((target.clone(), original_bytes))
    );
    assert_eq!(worker.run_once().await.unwrap(), None);
    assert_eq!(
        store.incoming_state(target).await.unwrap(),
        Some(InboxState::Handled)
    );
    println!("oracle_replay_normal_worker_received_original");
}
