//! Registration shared by the application command and its direct caller.

use raddle::{
    transport::{Transport, TransportError},
    wire::{Codecs, Envelope, WireMessage},
};
use raddle_postgres::{
    DurabilityExtension, DurabilityPass, DurabilityProgress, DurabilityStepFuture, DurabilityStore,
    HandlerFailure, RetryPolicy, Store,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

#[derive(Serialize, Deserialize)]
pub struct Order(pub i32, pub String);

impl WireMessage for Order {
    const NAME: &'static str = "example.flush-order";
    const VERSION: u32 = 1;
}

// This dedicated store has local orders only. Never acknowledge a remote send.
pub struct LocalOnly;
impl Transport for LocalOnly {
    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        Err(TransportError::Transient)
    }
}

pub struct Orders {
    pass: DurabilityPass<LocalOnly>,
    pool: PgPool,
}

impl Orders {
    pub fn register(pool: &PgPool) -> Result<Self, raddle_postgres::Error> {
        let mut pass =
            DurabilityPass::new(Store::new(pool.clone()), LocalOnly, RetryPolicy::default());
        pass.inbox()
            .handle::<Order, _>("orders", Codecs::default(), |order, scope| {
                Box::pin(async move {
                    sqlx::query("INSERT INTO fulfilled(id, note) VALUES ($1, $2)")
                        .bind(order.0)
                        .bind(order.1)
                        .execute(scope.connection())
                        .await
                        .map_err(|_| HandlerFailure::Retry)?;
                    Ok(())
                })
            })?;
        Ok(Self {
            pass,
            pool: pool.clone(),
        })
    }

    pub fn store<'a>(
        &'a self,
        extensions: &'a [&'a dyn DurabilityExtension],
    ) -> DurabilityStore<'a, LocalOnly> {
        DurabilityStore {
            name: "orders",
            pass: &self.pass,
            retention: None,
            extensions,
        }
    }
}

// Index one page of already committed orders. This can be retried independently
// if indexing fails after the inbox transaction commits.
impl DurabilityExtension for Orders {
    fn name(&self) -> &'static str {
        "index-orders"
    }

    fn run<'a>(&'a self, _: &'a Store, batch_size: u32) -> DurabilityStepFuture<'a> {
        Box::pin(async move {
            let processed = sqlx::query(
                "INSERT INTO order_index(id) SELECT id FROM fulfilled
                 WHERE NOT EXISTS (SELECT 1 FROM order_index WHERE order_index.id = fulfilled.id)
                 ORDER BY id LIMIT $1 ON CONFLICT DO NOTHING",
            )
            .bind(i64::from(batch_size))
            .execute(&self.pool)
            .await?
            .rows_affected();
            Ok(DurabilityProgress {
                processed,
                remaining: processed == u64::from(batch_size),
            })
        })
    }
}
