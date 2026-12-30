use std::time::Duration;

use chrono::TimeDelta;
use oracle::Connection;
use raddle::wire::Envelope;
use raddle_oracle::{Admission, Error, InboxState, Store};

use super::{Message, key, scheduled_incoming::oracle_now, session_args};

const ADD_DUE: &str = include_str!("../../migrations/0004_scheduled_due_at.sql");
const ADD_CHECK: &str = include_str!("../../migrations/0005_scheduled_state.sql");

async fn fresh_custody() -> (Connection, Store) {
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
    let store = Store::new(user, password, descriptor, 2).unwrap();
    store.initialize().await.unwrap();
    (observer, store)
}

fn table_layout(observer: &Connection) -> (i64, i64, i64, i64) {
    observer
        .query_row_as(
            "SELECT object_id,
               (SELECT COUNT(*) FROM user_tab_cols WHERE table_name = 'RADDLE_CUSTODY'
                AND column_name = 'SCHEDULED_AT'),
               (SELECT COUNT(*) FROM user_constraints WHERE table_name = 'RADDLE_CUSTODY'
                AND constraint_name = 'RADDLE_CUSTODY_SCHEDULE_CK'
                AND status = 'ENABLED' AND validated = 'VALIDATED'),
               (SELECT COUNT(*) FROM user_constraints WHERE table_name = 'RADDLE_CUSTODY'
                AND constraint_name = 'RADDLE_CUSTODY_STATE'
                AND status = 'ENABLED' AND validated = 'VALIDATED')
             FROM user_objects WHERE object_name = 'RADDLE_CUSTODY' AND object_type = 'TABLE'",
            &[],
        )
        .map_err(Error::from)
        .unwrap()
}

async fn confirm_resume(replacement_installed: bool) {
    let (observer, store) = fresh_custody().await;
    let (table, 0, 0, 1) = table_layout(&observer) else {
        panic!("expected a fresh base custody table");
    };
    let original = Envelope::encode(&Message("retained inbox".into())).unwrap();
    let existing = key("shop", "orders", original.id());
    assert_eq!(
        store
            .admit(existing.clone(), original.clone())
            .await
            .unwrap(),
        Admission::Accepted
    );

    observer.execute(ADD_DUE, &[]).map_err(Error::from).unwrap();
    if replacement_installed {
        observer
            .execute(ADD_CHECK, &[])
            .map_err(Error::from)
            .unwrap();
    }
    assert_eq!(
        table_layout(&observer),
        (table, 1, i64::from(replacement_installed), 1)
    );
    store.initialize_scheduled_incoming().await.unwrap();
    assert_eq!(table_layout(&observer), (table, 1, 1, 0));
    assert_eq!(
        store.admit(existing, original).await.unwrap(),
        Admission::Duplicate(InboxState::Pending)
    );

    let future = Envelope::encode(&Message("new booking".into())).unwrap();
    let booking = key("shop", "orders", future.id());
    let due = oracle_now(&observer) + TimeDelta::hours(1);
    assert_eq!(
        store
            .schedule_incoming(booking.clone(), future, due)
            .await
            .unwrap(),
        Admission::Accepted
    );
    assert_eq!(
        store.scheduled_incoming_at(booking).await.unwrap(),
        Some(due)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh authorized Oracle OCI schema"]
async fn resumes_after_committed_due_column() {
    confirm_resume(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh authorized Oracle OCI schema"]
async fn resumes_after_committed_replacement_check() {
    confirm_resume(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh authorized Oracle OCI schema"]
async fn refuses_a_different_replacement_without_dropping_the_old_check() {
    let (observer, store) = fresh_custody().await;
    observer.execute(ADD_DUE, &[]).map_err(Error::from).unwrap();
    observer
        .execute(
            "ALTER TABLE raddle_custody ADD CONSTRAINT raddle_custody_schedule_ck
             CHECK (lane IN ('I', 'O'))",
            &[],
        )
        .map_err(Error::from)
        .unwrap();
    let before = table_layout(&observer);
    assert!(matches!(
        store.initialize_scheduled_incoming().await,
        Err(Error::Invalid("incompatible oracle scheduled inbox schema"))
    ));
    assert_eq!(table_layout(&observer), before);
    assert_eq!((before.1, before.2, before.3), (1, 1, 1));
}
