use raddle_mysql::responses::{Error, Outcome, ResponseFuture};
use sqlx::MySqlConnection;

use super::{
    Envelope, MySqlPool, Order, Store, database,
    recipient::{install_predecessor, installed_migrations},
};

fn place_order<'scope>(
    request: &'scope [u8],
    connection: &'scope mut MySqlConnection,
) -> ResponseFuture<'scope> {
    Box::pin(async move {
        let result = sqlx::query("INSERT INTO request_effects (request) VALUES (?)")
            .bind(request)
            .execute(connection)
            .await?;
        match request {
            b"reject" => Err(Error::Rejected),
            b"oversized reply" => Ok(vec![0; 1_048_577]),
            _ => {
                let id = result.last_insert_id();
                Ok(format!("201\n/orders/{id}\n{{\"order\":{id}}}").into_bytes())
            }
        }
    })
}

async fn counts(pool: &MySqlPool) -> (i64, i64) {
    sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM request_effects),
                (SELECT COUNT(*) FROM raddle_mysql_stored_responses)",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn registered_request_replays_its_committed_response_after_store_reopen() {
    let pool = database().await;
    const RESPONSES: i64 = 202612030010;
    let expected = install_predecessor(&pool, &[RESPONSES]).await;
    assert!(
        installed_migrations(&pool)
            .await
            .iter()
            .any(|(version, success, _)| *version == 202612030014 && *success)
    );
    let store = Store::new(pool.clone());
    let queue = store.native_queue("migration-tenant", "orders").unwrap();
    queue.provision().await.unwrap();
    let envelope = Envelope::encode(&Order(17)).unwrap();
    let id = envelope.id();
    let bytes = envelope.to_vec().unwrap();
    store
        .outbox_transaction("migration-tenant", |mut scope| {
            Box::pin(async move { scope.stage_native("orders", &envelope).await })
        })
        .await
        .unwrap();
    assert_eq!(queue.handoff_once().await.unwrap(), Some(id));
    sqlx::query(
        "CREATE TABLE request_effects (
             id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
             request VARBINARY(64) NOT NULL
         ) ENGINE=InnoDB",
    )
    .execute(&pool)
    .await
    .unwrap();
    store.migrate().await.unwrap();
    assert_eq!(installed_migrations(&pool).await, expected);
    assert_eq!(
        queue.received(id).await.unwrap().unwrap().to_vec().unwrap(),
        bytes
    );
    println!(
        "preserved {} installed SQLx checksums including 202612030014, added only {RESPONSES}",
        expected.len() - 1
    );
    let app = store
        .request_handler("tenant-a", "place-order", place_order)
        .unwrap();
    let Ok(Outcome::Executed(first)) = app.execute("key-1", b"order 31").await else {
        panic!("first request must execute and commit");
    };
    assert_eq!(first, b"201\n/orders/1\n{\"order\":1}");
    assert_eq!(counts(&pool).await, (1, 1));
    let persisted: Vec<u8> = sqlx::query_scalar(
        "SELECT response FROM raddle_mysql_stored_responses
         WHERE tenant='tenant-a' AND operation='place-order' AND request_key='key-1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(persisted, first);
    assert!(matches!(
        app.execute("rejected", b"reject").await,
        Err(Error::Rejected)
    ));
    assert!(matches!(
        app.execute("large-response", b"oversized reply").await,
        Err(Error::Invalid("response exceeds 1 MiB"))
    ));
    assert!(matches!(
        app.execute("large-request", &vec![0; 1_048_577]).await,
        Err(Error::Invalid("request exceeds 1 MiB"))
    ));
    assert_eq!(counts(&pool).await, (1, 1));
    let options = pool.connect_options().as_ref().clone();
    pool.close().await;

    let pool = MySqlPool::connect_with(options).await.unwrap();
    let store = Store::new(pool.clone());
    let app = store
        .request_handler("tenant-a", "place-order", place_order)
        .unwrap();
    assert!(matches!(
        app.execute("key-1", b"order 31").await,
        Ok(Outcome::Replayed(bytes)) if bytes == first
    ));
    assert!(matches!(
        app.execute("key-1", b"order 32").await,
        Err(Error::Mismatch)
    ));
    assert_eq!(counts(&pool).await, (1, 1));
    assert!(matches!(
        app.execute("rejected", b"order 33").await,
        Ok(Outcome::Executed(_))
    ));
    let neighbor = store
        .request_handler("tenant-b", "place-order", place_order)
        .unwrap();
    let other_operation = store
        .request_handler("tenant-a", "place-other-order", place_order)
        .unwrap();
    for (independent, key) in [
        (&neighbor, "key-1"),
        (&other_operation, "key-1"),
        (&app, "key-2"),
    ] {
        assert!(matches!(
            independent.execute(key, b"order 31").await,
            Ok(Outcome::Executed(bytes)) if bytes != first
        ));
    }
    assert_eq!(counts(&pool).await, (5, 5));
    assert!(matches!(
        app.execute("key-1", b"order 31").await,
        Ok(Outcome::Replayed(bytes)) if bytes == first
    ));
    assert_eq!(counts(&pool).await, (5, 5));

    let (a, b, c) = tokio::join!(
        app.execute("concurrent", b"order 34"),
        app.execute("concurrent", b"order 34"),
        app.execute("concurrent", b"order 34"),
    );
    let mut replies = [a.unwrap(), b.unwrap(), c.unwrap()];
    replies.sort_by_key(|reply| matches!(reply, Outcome::Replayed(_)));
    let [
        Outcome::Executed(committed),
        Outcome::Replayed(one),
        Outcome::Replayed(two),
    ] = replies
    else {
        panic!("one concurrent request must execute and two must replay");
    };
    assert_eq!(committed, one);
    assert_eq!(committed, two);
    assert_eq!(counts(&pool).await, (6, 6));
    pool.close().await;
}
