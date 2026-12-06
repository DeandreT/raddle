//! Local configuration checks and a separately admitted SQL Server fixture.
#![allow(clippy::unwrap_used)]

use std::{net::SocketAddr, time::Duration};

use chrono::Utc;
use raddle::wire::{Codecs, WireMessage};
use raddle_sqlserver::storage::{
    Disposition, Error, Lane, Layout, Store,
    external_tables::{
        ExternalTable, ExternalTableAliases, ExternalTableListener, ExternalTableOptions,
    },
};
use serde::{Deserialize, Serialize};
use tiberius::{Client, Config};
use tokio::net::TcpStream;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(15);
const DATABASE: &str = "raddle_external_tables_test";

#[derive(Serialize, Deserialize)]
struct Received(u32);

impl WireMessage for Received {
    const NAME: &'static str = "external.received";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct CustomReceived(u32);

impl WireMessage for CustomReceived {
    const NAME: &'static str = "external.custom-received";
    const VERSION: u32 = 1;
}

fn aliases() -> ExternalTableAliases {
    let mut aliases = ExternalTableAliases::default();
    aliases.register::<Received>("regular").unwrap();
    aliases.register::<CustomReceived>("custom").unwrap();
    aliases
}

fn binding(schema: &str) -> ExternalTable {
    let mut binding = ExternalTable::existing("north", "vendor-feed", schema, "incoming", "orders");
    binding.default_alias = Some("regular".into());
    binding.alias_column = Some("kind".into());
    binding
}

#[tokio::test]
async fn listener_checks_bounds_source_shape_and_alias_registration_without_connecting() {
    async fn never_connect() -> Result<Client<Compat<TcpStream>>, Error> {
        panic!("constructing or refusing a listener must not connect")
    }
    let store = Store::new(never_connect, DATABASE, "custody", WAIT).unwrap();
    let options = ExternalTableOptions::default();

    let mut invalid = binding("vendor");
    invalid.table = "incoming]; DROP TABLE [orders".into();
    assert!(matches!(
        ExternalTableListener::new(store.clone(), invalid, aliases(), options),
        Err(Error::Invalid(_))
    ));
    let mut reserved = binding("custody");
    reserved.table = "Raddle_Custody".into();
    assert!(matches!(
        ExternalTableListener::new(store.clone(), reserved, aliases(), options),
        Err(Error::Invalid(_))
    ));
    let mut duplicate = binding("vendor");
    duplicate.timestamp_column = "BODY".into();
    assert!(matches!(
        ExternalTableListener::new(store.clone(), duplicate, aliases(), options),
        Err(Error::Invalid(_))
    ));
    let mut missing = binding("vendor");
    missing.default_alias = Some("unknown".into());
    assert!(matches!(
        ExternalTableListener::new(store.clone(), missing, aliases(), options),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        ExternalTableListener::new(
            store.clone(),
            binding("vendor"),
            aliases(),
            ExternalTableOptions {
                batch_size: 257,
                ..options
            },
        ),
        Err(Error::Invalid(_))
    ));
    let mut registered = aliases();
    assert!(registered.register::<Received>("regular").is_err());
    assert!(registered.register::<Received>("bad\nalias").is_err());
    let listener =
        ExternalTableListener::new(store, binding("vendor"), registered, options).unwrap();
    assert_eq!(listener.interval(), options.interval);

    let offline = Store::new(
        || async { Err::<Client<Compat<TcpStream>>, _>(Error::WrongSession) },
        DATABASE,
        "custody",
        WAIT,
    )
    .unwrap();
    let listener =
        ExternalTableListener::new(offline, binding("vendor"), aliases(), options).unwrap();
    assert!(matches!(
        listener.poll_once(Utc::now()).await,
        Err(Error::WrongSession)
    ));
}

#[tokio::test]
#[ignore = "requires separately approved SQL Server 2025 loopback fixture and fresh disposable database"]
async fn external_feed_transfers_owned_rows_and_rolls_back_on_source_delete_refusal() {
    let config = Config::from_ado_string(
        &std::env::var("RADDLE_NATIVE_SQLSERVER_EXTERNAL_TEST_CONNECTION").unwrap(),
    )
    .unwrap();
    let address: SocketAddr = config.get_addr().parse().unwrap();
    assert!(address.ip().is_loopback());
    let connect = move || {
        let config = config.clone();
        async move {
            let tcp = TcpStream::connect(address)
                .await
                .map_err(|_| Error::WrongSession)?;
            Client::connect(config, tcp.compat_write())
                .await
                .map_err(Error::from)
        }
    };
    let mut fixture = connect().await.unwrap();
    let applied = fixture
        .simple_query("SELECT CAST(SERVERPROPERTY('ProductMajorVersion') AS int), DB_NAME()")
        .await
        .unwrap()
        .into_row()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(applied.get::<i32, _>(0), Some(17));
    assert_eq!(applied.get::<&str, _>(1), Some(DATABASE));
    let custody = format!("storage_{}", Uuid::new_v4().simple());
    let external = format!("vendor_{}", Uuid::new_v4().simple());
    let store = Store::new(connect.clone(), DATABASE, &custody, WAIT).unwrap();
    store.provision(Layout::Compatibility).await.unwrap();
    let first = ExternalTableListener::new(
        store.clone(),
        binding(&external),
        aliases(),
        Default::default(),
    )
    .unwrap();
    let second = ExternalTableListener::new(
        store.clone(),
        binding(&external),
        aliases(),
        Default::default(),
    )
    .unwrap();
    assert!(matches!(
        first.poll_once(Utc::now()).await,
        Err(Error::Invalid(_))
    ));
    fixture
        .simple_query(format!(
            "CREATE SCHEMA [{external}];
         CREATE TABLE [{external}].[incoming] (
           id uniqueidentifier NOT NULL PRIMARY KEY,
           body varbinary(max), [timestamp] datetime2(6), kind nvarchar(512)
         );"
        ))
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
    let default_id = Uuid::new_v4();
    let custom_id = Uuid::new_v4();
    let poison_id = Uuid::new_v4();
    let insert = format!(
        "INSERT INTO [{external}].[incoming](id,body,[timestamp],kind)
           VALUES(@P1,@P2,CONVERT(datetime2(6),'20260101',112),@P3)"
    );
    fixture
        .execute(&insert, &[&default_id, &b"1".as_slice(), &None::<&str>])
        .await
        .unwrap();
    fixture
        .simple_query(format!(
            "CREATE TRIGGER [{external}].[refuse_delete] ON [{external}].[incoming]
         AFTER DELETE AS BEGIN SET NOCOUNT ON; THROW 51001,'fixture refuses delete',1; END"
        ))
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
    assert!(matches!(
        first.poll_once(Utc::now()).await,
        Err(Error::Database(_))
    ));
    let original = fixture
        .query(
            format!("SELECT id FROM [{external}].[incoming] WHERE id=@P1"),
            &[&default_id],
        )
        .await
        .unwrap()
        .into_row()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(original.get::<Uuid, _>(0), Some(default_id));
    assert_eq!(
        fixture
            .simple_query(format!("SELECT COUNT(*) FROM [{custody}].[raddle_custody]"))
            .await
            .unwrap()
            .into_row()
            .await
            .unwrap()
            .unwrap()
            .get::<i32, _>(0),
        Some(0)
    );

    fixture
        .simple_query(format!("DROP TRIGGER [{external}].[refuse_delete]"))
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
    fixture
        .execute(&insert, &[&custom_id, &b"2".as_slice(), &"custom"])
        .await
        .unwrap();
    fixture
        .execute(&insert, &[&poison_id, &b"3".as_slice(), &"unknown"])
        .await
        .unwrap();
    let (first, second) = tokio::join!(first.poll_once(Utc::now()), second.poll_once(Utc::now()));
    assert_eq!(first.unwrap().accepted + second.unwrap().accepted, 2);
    let retained = fixture
        .simple_query(format!("SELECT id FROM [{external}].[incoming]"))
        .await
        .unwrap()
        .into_first_result()
        .await
        .unwrap();
    assert_eq!(retained.len(), 1);
    assert_eq!(retained[0].get::<Uuid, _>(0), Some(poison_id));

    let now = Utc::now();
    let mut completed = Vec::new();
    for _ in 0..2 {
        let processed = store
            .transaction("north", move |mut scope| {
                Box::pin(async move {
                    scope
                        .process_one(
                            Lane::Inbox,
                            "orders",
                            Layout::Compatibility,
                            now,
                            |envelope, _| {
                                Box::pin(async move {
                                    if envelope.id() == default_id {
                                        assert_eq!(
                                            Codecs::default().decode::<Received>(&envelope)?.0,
                                            1
                                        );
                                    } else {
                                        assert_eq!(envelope.id(), custom_id);
                                        assert_eq!(
                                            Codecs::default()
                                                .decode::<CustomReceived>(&envelope)?
                                                .0,
                                            2
                                        );
                                    }
                                    Ok(Disposition::Complete)
                                })
                            },
                        )
                        .await
                })
            })
            .await
            .unwrap()
            .unwrap();
        completed.push(processed);
    }
    assert!(completed.contains(&default_id) && completed.contains(&custom_id));
}
