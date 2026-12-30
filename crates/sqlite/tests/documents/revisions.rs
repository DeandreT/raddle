use super::*;
use raddle_sqlite::Scope;
use uuid::Uuid;

type Snapshot = (Document, i64, Uuid);

fn docs(collection: &str) -> Documents<Document> {
    Documents::new(
        SubscriptionName::try_new(collection).unwrap(),
        |d: &Document| &d.reference,
    )
}

async fn read(store: &Store) -> Snapshot {
    let mut scope = store.begin().await.unwrap();
    let snapshot = docs("orders")
        .load_revisioned(&mut scope, "north", "a")
        .await
        .unwrap()
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    snapshot
}

async fn ordinary(store: &Store, action: StorageAction<Document>) {
    let mut scope = store.begin().await.unwrap();
    docs("orders")
        .apply(&mut scope, "north", &[action])
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
}

async fn conflict(store: &Store, collection: &str, tenant: &str, snapshot: &Snapshot) {
    let mut scope = store.begin().await.unwrap();
    assert!(matches!(
        docs(collection)
            .update_revisioned(&mut scope, tenant, snapshot)
            .await,
        Err(Error::DocumentConflict)
    ));
    assert!(matches!(
        scope.commit(Utc::now()).await,
        Err(Error::RollbackOnly)
    ));
}

#[tokio::test]
async fn populated_upgrade_and_nothing_preserve_bytes_and_revision() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("upgrade.sqlite");
    let pool = SqlitePool::connect_with(
        SqliteConnectOptions::new()
            .filename(&path)
            .create_if_missing(true),
    )
    .await
    .unwrap();
    let mut previous = sqlx::migrate!();
    previous
        .migrations
        .to_mut()
        .retain(|m| m.version != 202612300002);
    previous.run(&pool).await.unwrap();
    let bytes = br#"{ "value": 10, "reference": "a" }"#;
    sqlx::query("INSERT INTO raddle_documents VALUES('north','orders','a',?)")
        .bind(bytes.as_slice())
        .execute(&pool)
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    let before = journal(&store).await;
    store.migrate().await.unwrap();
    assert!(journal(&store).await.starts_with(&before));
    let (_, revision, token) = read(&store).await;
    assert_eq!(revision, 1);
    let mut scope = Scope::enroll(pool.begin().await.unwrap());
    docs("orders")
        .apply_revisioned(&mut scope, "north", &[StorageAction::Nothing])
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    let stored: Vec<u8> = sqlx::query_scalar("SELECT document FROM raddle_documents")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(stored, bytes.as_slice());
    let (item, revision, after) = read(&store).await;
    assert_eq!((item.value, revision, after), (10, 1, token));
    store.close().await;
}

#[tokio::test]
async fn stale_direct_and_returned_updates_preserve_committed_winner() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("updates.sqlite");
    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    let peer = Store::open(&path).await.unwrap();
    ordinary(&store, StorageAction::Insert(document("a", 0))).await;
    let mut stale = read(&store).await;
    let mut winner = read(&peer).await;
    stale.0.value = 99;
    winner.0.value = 1;
    let orders = docs("orders");
    let mut scope = peer.begin().await.unwrap();
    assert_eq!(
        orders
            .update_revisioned(&mut scope, "north", &winner)
            .await
            .unwrap(),
        2
    );
    scope.commit(Utc::now()).await.unwrap();
    conflict(&store, "orders", "north", &stale).await;

    let mut current = read(&store).await;
    let token = current.2;
    current.0.value = 2;
    let mut scope = store.begin().await.unwrap();
    let actions = [StorageAction::Store(current), StorageAction::Update(stale)];
    assert!(matches!(
        orders.apply_revisioned(&mut scope, "north", &actions).await,
        Err(Error::DocumentConflict)
    ));
    assert!(matches!(
        scope.commit(Utc::now()).await,
        Err(Error::RollbackOnly)
    ));
    let mut retained = read(&peer).await;
    assert_eq!((retained.0.value, retained.1, retained.2), (1, 2, token));
    retained.0.value = 2;
    let mut scope = store.begin().await.unwrap();
    orders
        .apply_revisioned(&mut scope, "north", &[StorageAction::Update(retained)])
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    let (item, revision, next) = read(&peer).await;
    assert_eq!((item.value, revision), (2, 3));
    assert_ne!(next, token);
    peer.close().await;
    store.close().await;
}

#[tokio::test]
async fn independent_stores_scope_key_reuse_and_ordinary_writes_fence_snapshots() {
    let dir = tempfile::tempdir().unwrap();
    let left = Store::open(dir.path().join("left.sqlite")).await.unwrap();
    let right = Store::open(dir.path().join("right.sqlite")).await.unwrap();
    for store in [&left, &right] {
        store.migrate().await.unwrap();
        ordinary(store, StorageAction::Insert(document("a", 1))).await;
    }
    let mut scope = left.begin().await.unwrap();
    for (collection, tenant, id) in [
        ("orders", "south", "a"),
        ("other", "north", "a"),
        ("orders", "north", "b"),
    ] {
        docs(collection)
            .apply(
                &mut scope,
                tenant,
                &[StorageAction::Insert(document(id, 1))],
            )
            .await
            .unwrap();
    }
    scope.commit(Utc::now()).await.unwrap();
    let mut stale = read(&left).await;
    stale.1 += 1;
    conflict(&left, "orders", "north", &stale).await;
    stale.1 -= 1;
    conflict(&right, "orders", "north", &stale).await;
    conflict(&left, "other", "north", &stale).await;
    conflict(&left, "orders", "south", &stale).await;
    stale.0.reference = "b".into();
    conflict(&left, "orders", "north", &stale).await;
    stale.0.reference = "a".into();
    ordinary(&left, StorageAction::Delete(document("a", 1))).await;
    conflict(&left, "orders", "north", &stale).await;
    ordinary(&left, StorageAction::Insert(document("a", 1))).await;
    assert_eq!(read(&left).await.1, stale.1);
    conflict(&left, "orders", "north", &stale).await;
    for action in [
        StorageAction::Update(document("a", 1)),
        StorageAction::Store(document("a", 1)),
        StorageAction::Upsert(document("a", 1)),
    ] {
        let prior = read(&left).await;
        ordinary(&left, action).await;
        let next = read(&left).await;
        assert_eq!(next.1, prior.1 + 1);
        assert_ne!(next.2, prior.2);
        conflict(&left, "orders", "north", &prior).await;
    }
    left.close().await;
    right.close().await;
}
