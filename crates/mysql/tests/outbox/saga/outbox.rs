use super::{
    Action, Change, Codecs, Envelope, MySqlPool, NativeDeliveryState, Outcome, Purchase,
    SagaTransition, Store, Uuid, WAIT, WireMessage, Worker, database, effect, register, send,
    state,
};

#[derive(serde::Serialize, serde::Deserialize)]
struct PurchaseUpdated {
    purchase_id: Uuid,
    total: u32,
}

impl WireMessage for PurchaseUpdated {
    const NAME: &'static str = "fixture.purchase-updated";
    const VERSION: u32 = 1;
}

type Staged = (Vec<u8>, Vec<u8>, Uuid, Vec<u8>);

async fn staged(pool: &MySqlPool) -> Vec<Staged> {
    sqlx::query_as(
        "SELECT tenant,destination,envelope_id,envelope FROM raddle_mysql_outbox
         WHERE delivery='native'",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn saga_outbox_shares_settlement_then_delivers_the_committed_original() {
    let pool = database().await;
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let input = store.native_queue("tenant-a", "orders").unwrap();
    let output = store.native_queue("tenant-a", "updates").unwrap();
    let neighbor = store.native_queue("tenant-b", "updates").unwrap();
    for queue in [&input, &output, &neighbor] {
        queue.provision().await.unwrap();
    }
    sqlx::raw_sql(
        "CREATE TABLE saga_effects (
             envelope_id BINARY(16) PRIMARY KEY, correlation_id BINARY(16) NOT NULL,
             total INT UNSIGNED NOT NULL
         ) ENGINE=InnoDB;
         CREATE TABLE update_effects (envelope_id BINARY(16) PRIMARY KEY) ENGINE=InnoDB;",
    )
    .execute(&pool)
    .await
    .unwrap();

    let purchase = Uuid::new_v4();
    let start = send(&store, &input, purchase, Action::Start, 13).await;
    assert_eq!(
        register(&input).run_once().await.unwrap(),
        Outcome::Completed(start)
    );
    let update = send(&store, &input, purchase, Action::Add, 7).await;
    let original = Envelope::encode(&PurchaseUpdated {
        purchase_id: purchase,
        total: 20,
    })
    .unwrap()
    .correlated(purchase, update)
    .unwrap()
    .with_header("tenant".into(), "tenant-b".into())
    .unwrap()
    .with_header("destination".into(), "untrusted".into())
    .unwrap();
    let output_id = original.id();
    let original_bytes = original.to_vec().unwrap();
    let mut handler = Worker::for_native_queue(&input, WAIT).unwrap();
    handler
        .handle_saga::<Change, Purchase, _, _>(
            Codecs::default(),
            |message| message.purchase_id,
            move |message, state, mut scope| {
                let original = original.clone();
                Box::pin(async move {
                    let previous = state.unwrap().0;
                    let total = previous + message.quantity;
                    assert_eq!(scope.envelope().id(), update);
                    assert_eq!(total, 20);
                    sqlx::query("INSERT INTO saga_effects VALUES (?,?,?)")
                        .bind(update)
                        .bind(message.purchase_id)
                        .bind(total)
                        .execute(scope.connection())
                        .await?;
                    scope.stage_native("updates", &original).await?;
                    Ok(SagaTransition::Save(Purchase(total)))
                })
            },
        )
        .unwrap();

    // This trigger runs after the handler has issued its state and outbox
    // writes. It can see them in the worker transaction but refuses settlement.
    sqlx::query(
        "CREATE TRIGGER refuse_saga_outbox_settlement BEFORE UPDATE ON raddle_mysql_native_queue_items
         FOR EACH ROW BEGIN
             IF NEW.work_state='completed' THEN
                 IF NOT EXISTS (
                     SELECT 1 FROM raddle_mysql_outbox
                     WHERE tenant='tenant-a' AND destination='updates' AND delivery='native'
                 ) THEN
                     SIGNAL SQLSTATE '45001' SET MESSAGE_TEXT='outgoing row was not enrolled';
                 END IF;
                 SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture refuses settlement';
             END IF;
         END",
    )
    .execute(&pool)
    .await
    .unwrap();
    let Err(raddle_mysql::durable::Error::Database(sqlx::Error::Database(error))) =
        handler.run_once().await
    else {
        panic!("fixture must refuse settlement");
    };
    assert_eq!(error.code().as_deref(), Some("45000"));
    assert_eq!(
        input.delivery_state(update).await.unwrap(),
        Some(NativeDeliveryState::Ready)
    );
    assert_eq!(state(&pool, purchase).await, Some(13));
    assert_eq!(effect(&pool, update).await, None);
    assert!(staged(&pool).await.is_empty());
    assert_eq!(output.handoff_once().await.unwrap(), None);
    assert!(output.received(output_id).await.unwrap().is_none());
    sqlx::query("DROP TRIGGER refuse_saga_outbox_settlement")
        .execute(&pool)
        .await
        .unwrap();

    assert_eq!(
        handler.run_once().await.unwrap(),
        Outcome::Completed(update)
    );
    assert_eq!(
        input.delivery_state(update).await.unwrap(),
        Some(NativeDeliveryState::Completed)
    );
    assert_eq!(state(&pool, purchase).await, Some(20));
    assert_eq!(effect(&pool, update).await, Some(20));
    assert_eq!(
        staged(&pool).await,
        [(
            b"tenant-a".to_vec(),
            b"updates".to_vec(),
            output_id,
            original_bytes.clone()
        )]
    );
    assert!(output.received(output_id).await.unwrap().is_none());
    assert_eq!(neighbor.handoff_once().await.unwrap(), None);
    assert_eq!(handler.run_once().await.unwrap(), Outcome::Idle);

    let mut recipient = Worker::for_native_queue(&output, WAIT).unwrap();
    recipient
        .handle::<PurchaseUpdated, _>(Codecs::default(), move |message, mut scope| {
            let original_bytes = original_bytes.clone();
            Box::pin(async move {
                assert_eq!(scope.tenant(), "tenant-a");
                assert_eq!(scope.native_destination(), Some("updates"));
                assert_eq!(scope.envelope().id(), output_id);
                assert_eq!(scope.envelope().correlation_id(), Some(purchase));
                assert_eq!(scope.envelope().causation_id(), Some(update));
                assert_eq!(scope.envelope().to_vec().unwrap(), original_bytes);
                assert_eq!((message.purchase_id, message.total), (purchase, 20));
                sqlx::query("INSERT INTO update_effects VALUES (?)")
                    .bind(output_id)
                    .execute(scope.connection())
                    .await?;
                Ok(())
            })
        })
        .unwrap();
    assert_eq!(output.handoff_once().await.unwrap(), Some(output_id));
    assert_eq!(output.admit_once().await.unwrap(), Some(output_id));
    assert_eq!(
        recipient.run_once().await.unwrap(),
        Outcome::Completed(output_id)
    );
    assert_eq!(recipient.run_once().await.unwrap(), Outcome::Idle);
    let effects: Vec<Uuid> = sqlx::query_scalar("SELECT envelope_id FROM update_effects")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(effects, [output_id]);
    assert!(staged(&pool).await.is_empty());
    assert!(neighbor.received(output_id).await.unwrap().is_none());
    pool.close().await;
}
