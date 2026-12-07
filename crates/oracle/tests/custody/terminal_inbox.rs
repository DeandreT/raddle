use std::{io::Read, time::Duration};

use chrono::NaiveDateTime;
use oracle::{Connection, Version, sql_type::Blob};
use raddle::{SubscriptionName, wire::Envelope};
use raddle_oracle::{
    Admission, Error, Handling, InboxState, Scope, Store,
    inbox::{FailurePolicy, InboxWorker, PollOutcome},
    native_queue::QueueState,
};
use uuid::Uuid;

use super::{Message, effect, effects, key, session_args};

pub(super) fn database_utc(observer: &Connection) -> NaiveDateTime {
    observer
        .query_row_as(
            "SELECT CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP(9)) FROM dual",
            &[],
        )
        .unwrap()
}

pub(super) fn scoped_observer(
    user: &str,
    password: &str,
    descriptor: &str,
    pdb: &str,
    call_timeout: Duration,
) -> Connection {
    let observer = Connection::connect(user, password, descriptor)
        .map_err(Error::from)
        .unwrap();
    observer.set_call_timeout(Some(call_timeout)).unwrap();
    let (session_user, schema, container, is_dba): (String, String, String, String) = observer
        .query_row_as(
            "SELECT SYS_CONTEXT('USERENV','SESSION_USER'), SYS_CONTEXT('USERENV','CURRENT_SCHEMA'),
                    SYS_CONTEXT('USERENV','CON_NAME'), SYS_CONTEXT('USERENV','ISDBA') FROM dual",
            &[],
        )
        .map_err(Error::from)
        .unwrap();
    assert_eq!(
        (
            session_user.as_str(),
            schema.as_str(),
            container.as_str(),
            is_dba.as_str()
        ),
        (user, user, pdb, "FALSE")
    );
    observer
}

#[test]
#[ignore = "dedicated setup phase for the fresh Oracle terminal inbox fixture"]
fn create_empty_app_effect_fixture() {
    let (user, password, descriptor, pdb) = session_args();
    let observer = scoped_observer(&user, &password, &descriptor, &pdb, Duration::from_secs(20));
    observer
        .execute(
            "CREATE TABLE app_effect (
                tenant VARCHAR2(128 BYTE) NOT NULL,
                destination VARCHAR2(128 BYTE) NOT NULL,
                message_id RAW(16) NOT NULL PRIMARY KEY,
                quantity NUMBER(19) NOT NULL,
                note VARCHAR2(64 BYTE)
            )",
            &[],
        )
        .map_err(Error::from)
        .unwrap();
    assert_eq!(effects(&observer), 0);
    println!("oracle_terminal_setup_app_effect_created_and_empty");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh isolated Oracle OCI fixture with an empty APP_EFFECT table"]
async fn configured_rejection_moves_original_to_dead_letters_after_rollback() {
    let (user, password, descriptor, pdb) = session_args();
    let observer = scoped_observer(&user, &password, &descriptor, &pdb, Duration::from_secs(5));
    println!(
        "oracle_terminal_scope_verified server={} oci={}",
        observer.server_version().map_err(Error::from).unwrap().0,
        Version::client().map_err(Error::from).unwrap()
    );
    assert_eq!(effects(&observer), 0);

    let store = Store::new(user, password, descriptor, 1).unwrap();
    store.initialize().await.unwrap();
    store.initialize_outbox().await.unwrap();
    store.initialize_native_queue().await.unwrap();
    println!("oracle_terminal_base_and_outgoing_schema_ready");

    let id = Uuid::parse_str("01234567-89ab-4def-8123-456789abcdef").unwrap();
    let created_at = Envelope::encode(&Message(String::new()))
        .unwrap()
        .created_at();
    let poison = Envelope::with_identity(id, created_at, &Message("Ω".repeat(4_000)))
        .unwrap()
        .with_header("tenant".into(), "untrusted-tenant".into())
        .unwrap()
        .with_header("destination".into(), "untrusted-alias".into())
        .unwrap();
    let original = poison.to_vec().unwrap();
    let target = key("shop", "orders", id);
    let sibling = key("shop", "review", id);
    for key in [&target, &sibling] {
        assert_eq!(
            store.admit(key.clone(), poison.clone()).await.unwrap(),
            Admission::Accepted
        );
    }

    let outgoing = Envelope::encode(&Message("receipt".into())).unwrap();
    let receipt = key("shop", "receipt", outgoing.id());
    let alias = SubscriptionName::try_new("receipt").unwrap();
    let queue = store.native_queue("shop", alias.clone()).unwrap();
    let configured_queue = queue.clone();
    let mut worker = InboxWorker::new(
        store.clone(),
        "shop",
        target.destination().clone(),
        move |received: &Envelope, scope: &mut Scope<'_>| {
            effect(scope)?;
            scope.stage_native_outgoing(&configured_queue, &outgoing)?;
            scope.stage_outgoing(alias.clone(), &outgoing)?;
            if received.id() == id {
                assert_eq!(received.to_vec()?, poison.to_vec()?);
                return Err(Error::Rejected);
            }
            Ok(received.id())
        },
    )
    .unwrap();

    assert!(matches!(worker.run_once().await, Err(Error::Rejected)));
    assert_eq!(
        store.incoming_state(target.clone()).await.unwrap(),
        Some(InboxState::Pending)
    );
    assert_eq!(effects(&observer), 0);
    assert!(store.outgoing(receipt.clone()).await.unwrap().is_none());
    assert_eq!(queue.state(receipt.message_id()).await.unwrap(), None);
    println!("oracle_terminal_plain_refusal_remained_pending");

    // An absent opt-in table makes the INSERT fail after the guarded DELETE.
    // That second transaction must roll back independently and leave custody.
    let policy = FailurePolicy::DeadLetterRejected;
    assert!(matches!(
        worker.run_once_with_policy(policy).await,
        Err(Error::DeadLetterMove { key, source })
            if key == target && matches!(*source, Error::Database { oracle_code: Some(942), .. })
    ));
    assert_eq!(
        store.incoming_state(target.clone()).await.unwrap(),
        Some(InboxState::Pending)
    );
    assert_eq!(effects(&observer), 0);
    assert!(store.outgoing(receipt.clone()).await.unwrap().is_none());
    assert_eq!(queue.state(receipt.message_id()).await.unwrap(), None);
    println!("oracle_terminal_move_write_failure_preserved_pending");

    store.initialize_dead_letters().await.unwrap();
    let next = Envelope::encode(&Message("next order".into())).unwrap();
    let neighbor = key("shop", "orders", next.id());
    assert_eq!(
        store.admit(neighbor.clone(), next).await.unwrap(),
        Admission::Accepted
    );
    let before = database_utc(&observer);
    assert_eq!(
        worker.run_once_with_policy(policy).await.unwrap(),
        PollOutcome::DeadLettered(target.clone())
    );
    let after = database_utc(&observer);
    assert_eq!(store.incoming_state(target.clone()).await.unwrap(), None);
    assert_eq!(
        store.handle(target.clone(), |_, _| Ok(())).await.unwrap(),
        Handling::Missing
    );
    assert_eq!(effects(&observer), 0);
    assert!(store.outgoing(receipt.clone()).await.unwrap().is_none());
    assert_eq!(queue.state(receipt.message_id()).await.unwrap(), None);
    assert_eq!(
        store.incoming_state(sibling.clone()).await.unwrap(),
        Some(InboxState::Pending)
    );
    assert!(store.dead_letter(sibling).await.unwrap().is_none());

    let record = store.dead_letter(target.clone()).await.unwrap().unwrap();
    assert_eq!(record.key, target);
    assert_eq!(record.envelope.id(), id);
    assert_eq!(record.envelope.to_vec().unwrap(), original);
    assert_eq!(record.failure_code, "rejected");
    assert_eq!(record.failure_message, Error::Rejected.to_string());
    assert!((before..=after).contains(&record.failed_at.naive_utc()));

    let (tenant, destination, raw_id, mut blob): (Vec<u8>, Vec<u8>, Vec<u8>, Blob) = observer
        .statement("SELECT tenant_key,destination_key,message_id,envelope FROM raddle_dead_letter")
        .lob_locator()
        .build()
        .unwrap()
        .query_row_as(&[])
        .unwrap();
    let mut persisted = Vec::new();
    blob.read_to_end(&mut persisted).unwrap();
    assert_eq!(tenant, b"shop");
    assert_eq!(destination, b"orders");
    assert_eq!(raw_id, id.as_bytes());
    assert_eq!(persisted, original);
    assert_eq!(
        observer
            .query_row_as::<i64>("SELECT COUNT(*) FROM raddle_dead_letter", &[])
            .unwrap(),
        1
    );
    println!("oracle_terminal_exact_dead_letter_and_rolled_back_effects_verified");

    assert_eq!(
        worker.run_once_with_policy(policy).await.unwrap(),
        PollOutcome::Handled(neighbor.clone(), neighbor.message_id())
    );
    assert_eq!(
        worker.run_once_with_policy(policy).await.unwrap(),
        PollOutcome::Idle
    );
    assert_eq!(
        store.incoming_state(neighbor).await.unwrap(),
        Some(InboxState::Handled)
    );
    assert_eq!(effects(&observer), 1);
    assert!(store.outgoing(receipt.clone()).await.unwrap().is_some());
    assert_eq!(
        queue.state(receipt.message_id()).await.unwrap(),
        Some(QueueState::Staged)
    );
    println!("oracle_terminal_same_binding_neighbor_committed");
}
