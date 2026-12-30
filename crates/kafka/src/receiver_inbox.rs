//! Controlled records exercise actual PostgreSQL admission and execution.
//! No subscription, broker connection or offset commit occurs here.

use std::sync::Arc;

use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_messaging::effects::HandlerOutput;
use raddle_messaging::scoped::{HandleFuture, LocalOnlyFlush, ScopedHandler};
use raddle_messaging::{
    BoxFuture, BusBuilder, BusError, DurableEndpoint, MessageContext, TrustedOrigin,
};
use raddle_postgres::{Error as StorageError, RetryPolicy, Scope, Store};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
use rdkafka::message::{Header, OwnedHeaders, OwnedMessage, Timestamp};
use sqlx::PgPool;
use uuid::Uuid;

use super::{own, receiver};
use crate::{DurableJsonListener, ForeignScope, ListenerError, RawJson, Topic};

#[derive(serde::Serialize, serde::Deserialize)]
struct Order(Vec<u32>);
impl WireMessage for Order {
    const NAME: &'static str = "test.controlled-order";
    const VERSION: u32 = 1;
}

struct Apply;
impl ScopedHandler<Order> for Apply {
    type Resources = ();
    type Reply = ();
    type Error = sqlx::Error;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        input: &'a Order,
        _: &'a mut (),
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> HandleFuture<'a, (), (), Self::Error> {
        Box::pin(async move {
            assert_eq!(input.0, [3, 1, 3]);
            let record = context.kafka_coordinates().unwrap();
            assert_eq!(
                (record.topic(), record.partition(), record.offset()),
                ("controlled", 2, 7)
            );
            assert_eq!(context.origin().tenant(), "north");
            sqlx::query("INSERT INTO applied VALUES ($1)")
                .bind(context.envelope().id())
                .execute(scope.connection())
                .await?;
            Ok(HandlerOutput::reply(()))
        })
    }
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn retains_json_across_completed_redelivery(pool: PgPool) {
    exercise(pool, false).await;
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn retains_v7_key_across_completed_redelivery(pool: PgPool) {
    exercise(pool, true).await;
}

async fn exercise(pool: PgPool, v7: bool) {
    const KEY: &str = "wolverine-kafka-record-key";
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::query("CREATE TABLE applied (id uuid NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.durable("orders", store.clone()).unwrap();
    let bus = builder.build();
    let mut worker = DurableEndpoint::new(store, "orders", 1, RetryPolicy::default()).unwrap();
    worker
        .handle::<Order, _>(Arc::new(Apply), Arc::new(LocalOnlyFlush))
        .unwrap();
    let mut registry = Registry::default();
    registry.json::<Order>().unwrap();
    let codecs = Arc::new(EndpointCodecs::new(Arc::new(registry), Limits::default()).unwrap());
    let identity = ForeignScope::new("cluster", "north", "controlled-owner").unwrap();
    let mut original = None;
    for attempt in 0..2 {
        let mut rx = receiver();
        own(&rx, 2);
        let headers = OwnedHeaders::new().insert(Header {
            key: "label",
            value: Some("first"),
        });
        let headers = if v7 {
            headers
                .insert(Header {
                    key: "label",
                    value: Some("last"),
                })
                .insert(Header {
                    key: KEY,
                    value: Some("forged"),
                })
        } else {
            headers
        };
        let record = rx
            .observe(OwnedMessage::new(
                Some(b"[3,1,3]".to_vec()),
                Some(b"actual".to_vec()),
                "controlled".into(),
                Timestamp::NotAvailable,
                2,
                7,
                Some(headers),
            ))
            .unwrap();
        let bind = |names: Vec<String>| {
            let origin = TrustedOrigin::authenticated("north", "supplier", None).unwrap();
            let mapper = RawJson::new::<Order>(codecs.clone(), names).unwrap();
            DurableJsonListener::new(
                &rx,
                "cluster",
                Topic::try_new("controlled").unwrap(),
                bus.receiving_endpoint("orders", origin).unwrap(),
                if v7 {
                    mapper.with_wolverine_v7_headers()
                } else {
                    mapper
                },
            )
            .unwrap()
        };
        let listener = bind(vec!["label".into()]);
        listener.dispatch_current(&record).await.unwrap();
        assert!(matches!(
            bind(vec![]).dispatch_current(&record).await,
            Err(ListenerError::Dispatch(BusError::Storage(
                StorageError::IdentityConflict
            )))
        ));
        let rows: Vec<(Uuid, Vec<u8>, String)> = sqlx::query_as(
            "SELECT id,envelope,status FROM raddle_jobs WHERE tenant='north' AND destination='orders'"
        ).fetch_all(&pool).await.unwrap();
        assert_eq!(rows.len(), 1);
        let (job, bytes, status) = &rows[0];
        let envelope = Envelope::from_slice(bytes, Default::default()).unwrap();
        assert_eq!(envelope.id(), identity.id(&record));
        assert_eq!(envelope.headers()["label"], "first");
        assert_eq!(
            envelope.headers().get(KEY).map(String::as_str),
            v7.then_some("actual")
        );
        assert_eq!(
            envelope.plaintext_payload().unwrap(),
            &serde_json::json!([3, 1, 3])
        );
        if attempt == 0 {
            original = Some((*job, bytes.clone()));
            assert_eq!(status, "ready");
            assert_eq!(worker.run_once().await.unwrap(), 1);
        } else {
            assert_eq!(original, Some((*job, bytes.clone())));
            assert_eq!(status, "completed");
            assert_eq!(worker.run_once().await.unwrap(), 0);
        }
        let applied: Vec<Uuid> = sqlx::query_scalar("SELECT id FROM applied")
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(applied, [envelope.id()]);
    }
}
