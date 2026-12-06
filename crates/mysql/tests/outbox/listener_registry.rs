use raddle::SubscriptionName;
use raddle_mysql::listener_registry::{ListenerRegistry, ListenerUri};

use super::{MySqlPool, Store, database};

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
    let peer = MySqlPool::connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    let second = Store::new(peer.clone());
    store.migrate().await.unwrap();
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
