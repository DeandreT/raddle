use std::borrow::Cow;

use raddle::SubscriptionName;
use raddle_mysql::listener_registry::{ListenerRegistry, ListenerUri};
use sqlx::migrate::Migrator;

use super::{MySqlPool, Store, database};

const LISTENER_REGISTRY: i64 = 202612060041;
const JOURNAL: &str =
    "SELECT version, success, checksum, execution_time FROM _sqlx_migrations ORDER BY version";

type JournalRow = (i64, bool, Vec<u8>, i64);

#[test]
fn listener_uri_validation_is_local() {
    for value in ["relative", "mqtt://topic/a\n", "mqtt://name:secret@topic/a"] {
        assert!(ListenerUri::parse(value).is_err());
    }
    assert!(ListenerUri::parse(&format!("mqtt://topic/{}", "a".repeat(489))).is_err());
}

#[tokio::test]
#[ignore = "requires a disposable local MariaDB fixture"]
async fn native_registration_is_scoped_exact_and_idempotent() {
    let pool = database().await;
    let store = Store::new(pool.clone());
    let migrations = sqlx::migrate!();
    let registry = migrations
        .iter()
        .find(|migration| migration.version == LISTENER_REGISTRY)
        .unwrap();
    assert_eq!(registry.description, "listener registry");
    let predecessor = Migrator {
        migrations: Cow::Owned(
            migrations
                .iter()
                .filter(|migration| migration.version != LISTENER_REGISTRY)
                .cloned()
                .collect(),
        ),
        ..Migrator::DEFAULT
    };
    predecessor.run(&pool).await.unwrap();
    let before: Vec<JournalRow> = sqlx::query_as(JOURNAL).fetch_all(&pool).await.unwrap();
    assert!(before.iter().any(|(version, ..)| *version == 202612030014));
    assert!(
        before
            .iter()
            .map(|(version, success, checksum, _)| {
                assert!(*success);
                (*version, checksum.as_slice())
            })
            .eq(predecessor
                .iter()
                .map(|migration| { (migration.version, migration.checksum.as_ref()) }))
    );
    sqlx::query("CREATE TABLE business_marker (quantity INT) ENGINE=InnoDB")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO business_marker VALUES (17)")
        .execute(&pool)
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let mut after: Vec<JournalRow> = sqlx::query_as(JOURNAL).fetch_all(&pool).await.unwrap();
    assert_eq!(after.len(), before.len() + 1);
    let added = after
        .iter()
        .position(|(version, ..)| *version == LISTENER_REGISTRY)
        .unwrap();
    let (_, success, checksum, _) = after.remove(added);
    assert!(success);
    assert_eq!(checksum, registry.checksum.as_ref());
    assert_eq!(after, before);
    assert_eq!(
        sqlx::query_scalar::<_, i32>("SELECT quantity FROM business_marker")
            .fetch_one(&pool)
            .await
            .unwrap(),
        17
    );

    let peer = MySqlPool::connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let second = Store::new(peer.clone());
    let orders = SubscriptionName::try_new("orders").unwrap();
    let billing = SubscriptionName::try_new("billing").unwrap();
    let first = ListenerRegistry::new(&store, &orders);
    let next = ListenerRegistry::new(&second, &orders);
    let neighbor = ListenerRegistry::new(&second, &billing);
    let upper = ListenerUri::parse("mqtt://topic/A%2Fb").unwrap();
    let lower = ListenerUri::parse("mqtt://topic/a%2Fb").unwrap();
    let long_text = format!("mqtt://topic/{}", "z".repeat(500 - "mqtt://topic/".len()));
    let long = ListenerUri::parse(&long_text).unwrap();
    assert!(first.list(None, 4).await.unwrap().listeners.is_empty());
    assert!(!first.remove(&upper).await.unwrap());
    let (a, b) = tokio::join!(first.register(&upper), next.register(&upper));
    assert_ne!(a.unwrap(), b.unwrap());
    assert!(first.register(&lower).await.unwrap());
    assert!(next.register(&long).await.unwrap());
    assert!(neighbor.register(&upper).await.unwrap());
    assert!(!next.register(&upper).await.unwrap());
    let page = first.list(None, 2).await.unwrap();
    assert_eq!(
        page.listeners
            .iter()
            .map(ListenerUri::as_str)
            .collect::<Vec<_>>(),
        [upper.as_str(), lower.as_str()]
    );
    let rest = next.list(page.next.as_ref(), 2).await.unwrap();
    assert_eq!(rest.listeners[0].as_str(), long_text);
    assert!(rest.next.is_none());
    assert!(next.remove(&upper).await.unwrap());
    assert!(!first.remove(&upper).await.unwrap());
    assert_eq!(
        neighbor.list(None, 2).await.unwrap().listeners[0].as_str(),
        upper.as_str()
    );
    assert!(next.register(&upper).await.unwrap());
    peer.close().await;
    let persisted = first.list(None, 4).await.unwrap();
    assert_eq!(persisted.listeners.len(), 3);
    assert_eq!(persisted.listeners[0].as_str(), upper.as_str());
    pool.close().await;
}
