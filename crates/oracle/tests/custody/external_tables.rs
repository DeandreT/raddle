use std::{io::Write, time::Duration};

use oracle::{Connection, sql_type::Blob};
use raddle::{
    SubscriptionName,
    wire::{Codecs, Envelope, WireMessage},
};
use raddle_oracle::{
    Error, Scope, Store,
    external_tables::{Listener, Table},
    inbox::{FailurePolicy, InboxWorker, PollOutcome},
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{Message, key, session_args, terminal_inbox::scoped_observer};

#[derive(Serialize, Deserialize)]
struct Control(u16);

impl WireMessage for Control {
    const NAME: &'static str = "oracle.intake-control";
    const VERSION: u32 = 1;
}

fn table(name: &str, customize: bool) -> Table {
    Table {
        schema: None,
        name: name.into(),
        id: if customize { "ExternalKey" } else { "ID" }.into(),
        body: if customize { "PayloadBytes" } else { "BODY" }.into(),
        timestamp: if customize { "CreatedAt" } else { "RECORDED" }.into(),
        alias: customize.then(|| "MessageKind".into()),
    }
}

#[test]
fn listener_checks_config_and_aliases_without_opening_oci() {
    let store = Store::new("unused", "unused", "unused", 1).unwrap();
    let destination = SubscriptionName::try_new("orders").unwrap();
    let configured = |table| Listener::new(store.clone(), "shop", destination.clone(), table);
    assert!(matches!(
        configured(table("bad\"name", false)),
        Err(Error::Invalid(_))
    ));
    let mut repeated = table("VALID", true);
    repeated.alias = Some(repeated.id.clone());
    assert!(matches!(configured(repeated), Err(Error::Invalid(_))));
    let mut valid = configured(table("MixedImport", true)).unwrap();
    valid.register::<Message>("Order").unwrap();
    assert!(valid.register::<Control>("Order").is_err());
    valid.register::<Control>("order").unwrap();
}

fn add_source(observer: &Connection, sql: &str, id: Uuid, json: &[u8], alias: Option<&str>) {
    let mut blob = Blob::new(observer).unwrap();
    blob.write_all(json).unwrap();
    let id = id.as_bytes().as_slice();
    if let Some(alias) = alias {
        observer.execute(sql, &[&id, &blob, &alias]).unwrap();
    } else {
        observer.execute(sql, &[&id, &blob]).unwrap();
    }
}

#[tokio::test]
#[ignore = "requires a fresh isolated Oracle OCI fixture"]
async fn external_tables_transfer_types_and_route_handler_failure_into_replay() {
    let (user, password, descriptor, pdb) = session_args();
    let observer = scoped_observer(&user, &password, &descriptor, &pdb, Duration::from_secs(5));
    let store = Store::new(&user, &password, &descriptor, 2).unwrap();
    store.initialize().await.unwrap();
    store.initialize_dead_letters().await.unwrap();
    store.initialize_dead_letter_replay().await.unwrap();
    let destination = SubscriptionName::try_new("orders").unwrap();
    let mut basic = Listener::new(
        store.clone(),
        "shop",
        destination.clone(),
        table("BASIC_IMPORT", false),
    )
    .unwrap();
    let mut custom = Listener::new(
        store.clone(),
        "shop",
        destination.clone(),
        table("MixedImport", true),
    )
    .unwrap();
    basic.set_default::<Message>();
    custom.set_default::<Message>();
    custom.register::<Control>("control").unwrap();
    basic.provision_source().await.unwrap();
    custom.provision_source().await.unwrap();
    let poison = Uuid::from_u128(1);
    let unknown = Uuid::from_u128(2);
    let control = Uuid::from_u128(3);
    let default = Uuid::from_u128(4);
    add_source(
        &observer,
        "INSERT INTO BASIC_IMPORT VALUES (:1,:2,SYSTIMESTAMP)",
        poison,
        br#""valid poison""#,
        None,
    );
    for (id, json, alias) in [
        (unknown, b"5".as_slice(), Some("unregistered")),
        (control, b"12".as_slice(), Some("control")),
        (default, br#""default""#.as_slice(), None),
    ] {
        let sql = if alias.is_some() {
            "INSERT INTO \"MixedImport\" VALUES (:1,:2,SYSTIMESTAMP,:3)"
        } else {
            "INSERT INTO \"MixedImport\" VALUES (:1,:2,SYSTIMESTAMP,NULL)"
        };
        add_source(&observer, sql, id, json, alias);
    }
    observer.commit().unwrap();

    let accepted = basic.poll_once(None, 3).await.unwrap();
    assert_eq!(accepted.transferred, [key("shop", "orders", poison)]);
    let first = custom.poll_once(None, 1).await.unwrap();
    assert!(first.transferred.is_empty());
    assert_eq!(first.retained, 1);
    let later = custom.poll_once(first.next_after, 3).await.unwrap();
    assert_eq!(
        later.transferred,
        [
            key("shop", "orders", control),
            key("shop", "orders", default)
        ]
    );
    assert_eq!(
        observer
            .query_row_as::<i64>("SELECT COUNT(*) FROM \"MixedImport\"", &[])
            .unwrap(),
        1
    );

    let mut worker = InboxWorker::new(
        store.clone(),
        "shop",
        destination.clone(),
        move |env: &Envelope, _: &mut Scope<'_>| {
            if env.id() == poison {
                return Err(Error::Rejected);
            }
            match env.contract() {
                Control::NAME => {
                    assert_eq!(Codecs::default().decode::<Control>(env).unwrap().0, 12)
                }
                Message::NAME => assert_eq!(
                    Codecs::default().decode::<Message>(env).unwrap().0,
                    "default"
                ),
                _ => panic!("unexpected type"),
            }
            Ok(())
        },
    )
    .unwrap();
    let mut dead = Vec::new();
    for _ in 0..3 {
        if let PollOutcome::DeadLettered(delivery) = worker
            .run_once_with_policy(FailurePolicy::DeadLetterRejected)
            .await
            .unwrap()
        {
            dead.push(delivery);
        }
    }
    let poisoned = key("shop", "orders", poison);
    assert_eq!(dead, std::slice::from_ref(&poisoned));
    let record = store
        .dead_letter_record(poisoned.clone())
        .await
        .unwrap()
        .unwrap();
    assert!(store.replay_dead_letter(&record).await.unwrap());
    let (delivery, value) = InboxWorker::new(
        store.clone(),
        "shop",
        destination,
        |env: &Envelope, _: &mut Scope<'_>| Ok(Codecs::default().decode::<Message>(env)?.0),
    )
    .unwrap()
    .run_once()
    .await
    .unwrap()
    .unwrap();
    assert_eq!(delivery, poisoned);
    assert_eq!(value, "valid poison");
}
