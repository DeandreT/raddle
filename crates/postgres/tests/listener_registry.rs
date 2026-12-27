//! Native listener registry compliance against an owned PostgreSQL database.
#![allow(clippy::unwrap_used)]

use raddle::SubscriptionName;
use raddle_postgres::{
    Store,
    listener_registry::{ListenerRegistry, ListenerUri},
};
use sqlx::{PgPool, postgres::PgPoolOptions};

#[test]
fn malformed_or_authenticated_addresses_are_refused() {
    for value in [
        "relative",
        "mqtt://topic/a\n",
        "mqtt://user:pass@topic/a",
        "mqtt://topic/has space",
    ] {
        assert!(ListenerUri::parse(value).is_err());
    }
    assert!(ListenerUri::parse(&format!("mqtt://topic/{}", "a".repeat(489))).is_err());
}

#[sqlx::test]
#[ignore = "requires an owned PostgreSQL fixture"]
async fn concurrent_registration_persists_exact_uri_and_scoped_pages(pool: PgPool) {
    let other_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let store = Store::new(pool);
    let other_store = Store::new(other_pool.clone());
    store.migrate().await.unwrap();
    let orders = SubscriptionName::try_new("orders").unwrap();
    let billing = SubscriptionName::try_new("billing").unwrap();
    let first = ListenerRegistry::new(&store, &orders);
    let second = ListenerRegistry::new(&other_store, &orders);
    let neighbor = ListenerRegistry::new(&store, &billing);
    assert!(first.list(None, 2).await.unwrap().listeners.is_empty());
    let upper = ListenerUri::parse("mqtt://topic/A%2Fb").unwrap();
    let lower = ListenerUri::parse("mqtt://topic/a%2Fb").unwrap();
    let longest = format!("mqtt://topic/{}", "z".repeat(500 - "mqtt://topic/".len()));
    let long = ListenerUri::parse(&longest).unwrap();
    assert!(!first.remove(&upper).await.unwrap());
    let (a, b) = tokio::join!(first.register(&upper), second.register(&upper));
    assert_ne!(a.unwrap(), b.unwrap());
    assert!(second.register(&lower).await.unwrap());
    assert!(first.register(&long).await.unwrap());
    assert!(neighbor.register(&upper).await.unwrap());
    assert!(!second.register(&upper).await.unwrap());

    let page = first.list(None, 2).await.unwrap();
    assert_eq!(
        page.listeners
            .iter()
            .map(ListenerUri::as_str)
            .collect::<Vec<_>>(),
        [upper.as_str(), lower.as_str()]
    );
    let rest = second.list(page.next.as_ref(), 2).await.unwrap();
    assert_eq!(rest.listeners[0].as_str(), longest);
    assert!(rest.next.is_none());
    assert!(second.remove(&upper).await.unwrap());
    assert!(!first.remove(&upper).await.unwrap());
    assert_eq!(
        neighbor.list(None, 2).await.unwrap().listeners[0].as_str(),
        upper.as_str()
    );
    assert!(second.register(&upper).await.unwrap());
    other_pool.close().await;
    let restored = first.list(None, 3).await.unwrap();
    assert_eq!(restored.listeners.len(), 3);
    assert_eq!(restored.listeners[0].as_str(), upper.as_str());
}
