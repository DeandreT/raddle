//! Native Oracle custody and transaction qualification on a disposable schema.
#![allow(clippy::unwrap_used)]

use std::{env, fs, sync::mpsc, time::Duration};

use oracle::{Connection, Version};
use raddle::{
    SubscriptionName,
    wire::{Envelope, WireMessage},
};
use raddle_oracle::{Admission, Bind, DeliveryKey, Error, Handling, InboxState, Scope, Store};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[path = "custody/dead_letter_replay.rs"]
mod dead_letter_replay;
#[path = "custody/external_tables.rs"]
mod external_tables;

#[path = "custody/inbox_liveness.rs"]
mod inbox_liveness;
#[path = "custody/inbox_ownership.rs"]
mod inbox_ownership;
#[path = "custody/inbox_poll.rs"]
mod inbox_poll;
#[path = "custody/mixed_transport.rs"]
mod mixed_transport;
#[path = "custody/native_queue.rs"]
mod native_queue;
#[path = "custody/outbox.rs"]
mod outbox;
#[path = "custody/scheduled_incoming.rs"]
mod scheduled_incoming;
#[path = "custody/scheduled_management.rs"]
mod scheduled_management;
#[path = "custody/scheduled_setup.rs"]
mod scheduled_setup;
#[path = "custody/terminal_inbox.rs"]
mod terminal_inbox;

#[derive(Serialize, Deserialize)]
struct Message(String);

impl WireMessage for Message {
    const NAME: &'static str = "oracle.custody-fixture";
    const VERSION: u32 = 1;
}

fn key(tenant: &str, destination: &str, id: Uuid) -> DeliveryKey {
    DeliveryKey::new(tenant, SubscriptionName::try_new(destination).unwrap(), id).unwrap()
}

fn effect(scope: &mut Scope<'_>) -> Result<(), Error> {
    let tenant = scope.key().tenant().to_owned();
    let destination = scope.key().destination().as_str().to_owned();
    let id = scope.key().message_id();
    let uuid_bytes = id.as_bytes().as_slice();
    let rows = scope.execute(
        "INSERT INTO app_effect (tenant, destination, message_id, quantity, note)
         VALUES (:1, :2, :3, :4, :5)",
        &[
            Bind::Text(Some(&tenant)),
            Bind::Text(Some(&destination)),
            Bind::Raw(Some(uuid_bytes)),
            Bind::Integer(Some(12)),
            Bind::Text(None),
        ],
    )?;
    assert_eq!(rows, 1);
    Ok(())
}

fn effects(observer: &Connection) -> i64 {
    observer
        .query_row_as("SELECT COUNT(*) FROM app_effect", &[])
        .unwrap()
}

fn session_args() -> (String, String, String, String) {
    assert_eq!(
        env::var("RADDLE_ORACLE_TEST_CONFIRM").unwrap(),
        "disposable"
    );
    let port: u16 = env::var("RADDLE_ORACLE_PORT").unwrap().parse().unwrap();
    let pdb = env::var("RADDLE_ORACLE_PDB").unwrap();
    assert!(
        pdb.bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
    );
    let expected_user = env::var("RADDLE_ORACLE_APP_USER").unwrap();
    assert!(expected_user.starts_with("RADDLE_"));
    assert_ne!(expected_user, "RADDLE_APP");
    let login: serde_json::Value = serde_json::from_slice(
        &fs::read(env::var_os("RADDLE_ORACLE_LOGIN_FILE").unwrap()).unwrap(),
    )
    .unwrap();
    assert!(
        login.get("username").and_then(serde_json::Value::as_str) == Some(expected_user.as_str())
    );
    let password = login["password"].as_str().unwrap().to_owned();
    let descriptor = format!(
        "(DESCRIPTION=(CONNECT_TIMEOUT=8)(TRANSPORT_CONNECT_TIMEOUT=4)(RETRY_COUNT=0)\
         (ADDRESS=(PROTOCOL=TCP)(HOST=127.0.0.1)(PORT={port}))(CONNECT_DATA=(SERVICE_NAME={pdb})))"
    );
    (expected_user, password, descriptor, pdb)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh isolated Oracle OCI fixture"]
async fn committed_custody_and_handling_share_the_exact_delivery_boundary() {
    let (user, password, descriptor, pdb) = session_args();
    let observer = Connection::connect(&user, &password, &descriptor)
        .map_err(Error::from)
        .unwrap();
    observer
        .set_call_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let (session, schema, pluggable, is_dba): (String, String, String, String) = observer
        .query_row_as(
            "SELECT SYS_CONTEXT('USERENV','SESSION_USER'), SYS_CONTEXT('USERENV','CURRENT_SCHEMA'),
                SYS_CONTEXT('USERENV','CON_NAME'), SYS_CONTEXT('USERENV','ISDBA') FROM dual",
            &[],
        )
        .unwrap();
    assert_eq!(
        (
            session.as_str(),
            schema.as_str(),
            pluggable.as_str(),
            is_dba.as_str()
        ),
        (user.as_str(), user.as_str(), pdb.as_str(), "FALSE")
    );
    println!(
        "oracle_server={} oci_client={} application_scope=verified",
        observer.server_version().map_err(Error::from).unwrap().0,
        Version::client().map_err(Error::from).unwrap()
    );
    let store = Store::new(user, password, descriptor, 2).unwrap();
    store.initialize().await.unwrap();
    observer
        .execute(
            "CREATE TABLE app_effect (
            tenant VARCHAR2(128 BYTE) NOT NULL,
            destination VARCHAR2(128 BYTE) NOT NULL,
                message_id RAW(16) NOT NULL,
                quantity NUMBER(19) NOT NULL,
                note VARCHAR2(64 BYTE),
            PRIMARY KEY (tenant,destination,message_id)
         )",
            &[],
        )
        .unwrap();

    // The large body exceeds scalar RAW bind size. The distinctive UUID makes
    // native RAW(16) byte order visible independently from the Envelope decoder.
    let id = Uuid::parse_str("01234567-89ab-4def-8123-456789abcdef").unwrap();
    let created = raddle::wire::Envelope::encode(&Message(String::new()))
        .unwrap()
        .created_at();
    let wire = Envelope::with_identity(id, created, &Message("Ω".repeat(40_000)))
        .unwrap()
        .with_header("tenant".into(), "not-the-custody-tenant".into())
        .unwrap()
        .correlated(Uuid::new_v4(), Uuid::new_v4())
        .unwrap();
    let subject = key("shop", "orders", id);
    let sibling = key("shop", "review", id);
    let neighbor = key("neighbor", "orders", id);
    let absent = key("missing", "orders", id);
    assert_eq!(store.incoming_state(absent.clone()).await.unwrap(), None);
    assert_eq!(
        store
            .handle(absent, |_, _| -> Result<(), Error> {
                panic!("missing handler ran")
            })
            .await
            .unwrap(),
        Handling::Missing
    );
    for target in [&subject, &sibling, &neighbor] {
        assert_eq!(
            store.admit(target.clone(), wire.clone()).await.unwrap(),
            Admission::Accepted
        );
    }
    assert_eq!(
        store.admit(subject.clone(), wire.clone()).await.unwrap(),
        Admission::Duplicate(InboxState::Pending)
    );
    let changed = Envelope::with_identity(id, created, &Message("different bytes".into())).unwrap();
    assert!(matches!(
        store.admit(subject.clone(), changed).await,
        Err(Error::IdentityConflict)
    ));
    let rows: (i64, String) = observer
        .query_row_as(
            "SELECT COUNT(*), MIN(RAWTOHEX(message_id)) FROM raddle_custody WHERE lane='I'",
            &[],
        )
        .unwrap();
    assert_eq!(rows, (3, "0123456789AB4DEF8123456789ABCDEF".into()));

    let outgoing = Envelope::encode(&Message("receipt".into())).unwrap();
    let out_key = key("shop", "receipts", outgoing.id());
    let out_destination = out_key.destination().clone();
    let (entered, entered_signal) = tokio::sync::oneshot::channel();
    let (release, released) = mpsc::channel();
    let pending = tokio::spawn({
        let store = store.clone();
        let subject = subject.clone();
        let outgoing = outgoing.clone();
        async move {
            store
                .handle(subject, move |_, scope| {
                    effect(scope)?;
                    scope.stage_outgoing(out_destination, &outgoing)?;
                    entered.send(()).unwrap();
                    released.recv_timeout(Duration::from_secs(10)).unwrap();
                    Err::<(), _>(Error::Rejected)
                })
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(10), entered_signal)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(effects(&observer), 0);
    assert_eq!(
        store.incoming_state(subject.clone()).await.unwrap(),
        Some(InboxState::Pending)
    );
    assert!(store.outgoing(out_key.clone()).await.unwrap().is_none());
    assert!(matches!(
        store
            .handle(subject.clone(), |_, _| -> Result<(), Error> {
                panic!("locked handler ran")
            })
            .await,
        Err(Error::Locked)
    ));
    release.send(()).unwrap();
    assert!(matches!(pending.await.unwrap(), Err(Error::Rejected)));
    assert_eq!(effects(&observer), 0);
    assert_eq!(
        store.incoming_state(subject.clone()).await.unwrap(),
        Some(InboxState::Pending)
    );
    assert!(store.outgoing(out_key.clone()).await.unwrap().is_none());

    // Even a swallowed operation error cannot commit earlier work. Refuse DDL
    // before execute because it would implicitly commit on Oracle.
    assert!(matches!(
        store
            .handle(subject.clone(), |_, scope| {
                effect(scope)?;
                assert!(matches!(
                    scope.execute("CREATE TABLE unexpected_ddl (id NUMBER)", &[]),
                    Err(Error::Invalid(_))
                ));
                Ok(())
            })
            .await,
        Err(Error::RollbackOnly)
    ));
    assert_eq!(effects(&observer), 0);
    assert_eq!(
        observer
            .query_row_as::<i64>(
                "SELECT COUNT(*) FROM user_tables WHERE table_name='UNEXPECTED_DDL'",
                &[]
            )
            .unwrap(),
        0
    );

    let encoded = wire.to_vec().unwrap();
    let staged = outgoing.clone();
    let applied = store
        .handle(subject.clone(), move |received, scope| {
            assert_eq!(received.to_vec()?, encoded);
            assert_eq!(scope.key().tenant(), "shop");
            effect(scope)?;
            let data: (i64, Option<String>, Vec<u8>, f64) = scope.query_row_as(
                "SELECT quantity, note, message_id, CAST(:1 AS BINARY_DOUBLE)
                 FROM app_effect WHERE tenant=:2 AND message_id=:3 AND quantity=:4",
                &[
                    Bind::Float(Some(1.25)),
                    Bind::Text(Some("shop")),
                    Bind::Raw(Some(id.as_bytes())),
                    Bind::Integer(Some(12)),
                ],
            )?;
            assert_eq!(data, (12, None, id.as_bytes().to_vec(), 1.25));
            type NullableBinds = (Option<i64>, Option<Vec<u8>>, Option<f64>);
            let nulls: NullableBinds = scope.query_row_as(
                "SELECT CAST(:1 AS NUMBER(19)), CAST(:2 AS RAW(16)),
                        CAST(:3 AS BINARY_DOUBLE) FROM dual",
                &[Bind::Integer(None), Bind::Raw(None), Bind::Float(None)],
            )?;
            assert_eq!(nulls, (None, None, None));
            let target = SubscriptionName::try_new("receipts").unwrap();
            let first = scope.stage_outgoing(target.clone(), &staged)?;
            assert_eq!(scope.stage_outgoing(target, &staged)?, first);
            Ok(first)
        })
        .await
        .unwrap();
    assert_eq!(applied, Handling::Applied(out_key.clone()));
    assert_eq!(effects(&observer), 1);
    assert_eq!(
        store.incoming_state(subject.clone()).await.unwrap(),
        Some(InboxState::Handled)
    );
    assert_eq!(
        store.admit(subject.clone(), wire).await.unwrap(),
        Admission::Duplicate(InboxState::Handled)
    );
    assert_eq!(
        store
            .handle(subject, |_, _| -> Result<(), Error> {
                panic!("completed handler ran")
            })
            .await
            .unwrap(),
        Handling::AlreadyHandled
    );
    assert_eq!(
        store
            .outgoing(out_key.clone())
            .await
            .unwrap()
            .unwrap()
            .to_vec()
            .unwrap(),
        outgoing.to_vec().unwrap()
    );
    assert_eq!(
        store.incoming_state(sibling).await.unwrap(),
        Some(InboxState::Pending)
    );
    assert_eq!(
        store.incoming_state(neighbor.clone()).await.unwrap(),
        Some(InboxState::Pending)
    );
    assert!(
        store
            .outgoing(key("neighbor", "receipts", outgoing.id()))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store
            .handle(neighbor, |_, scope| effect(scope))
            .await
            .unwrap(),
        Handling::Applied(())
    );
    assert_eq!(effects(&observer), 2);
}
