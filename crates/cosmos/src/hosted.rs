use std::{future::Future, pin::Pin, sync::Arc};

use chrono::{DateTime, Utc};
use raddle::{
    SubscriptionName,
    wire::{Envelope, WireMessage},
};
use raddle_host::{Host, HostError, PollSettings, RestartPolicy, ServiceFailure};
use uuid::Uuid;

use crate::{Batch, Error, Key, Lane, Settlement, Tenant};

/// A handler may stage documents in the same Cosmos partition as custody.
pub type HandlerFuture<'a> = Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;

/// An application-authorized, durable local queue in one Cosmos DB container.
pub struct ScheduledQueue {
    tenant: Tenant,
    route: SubscriptionName,
}

impl ScheduledQueue {
    /// Binds the queue to an authorized tenant and configured local route.
    pub fn new(tenant: Tenant, route: SubscriptionName) -> Self {
        Self { tenant, route }
    }

    /// Runs the local inbox automatically in a Solo or Balanced Host. The
    /// handler receives the original item key and a batch for its partition.
    /// Only the winning ETag can commit settlement and the handler's writes;
    /// side effects outside that batch are not protected. The returned handle
    /// books work on this same tenant and local route.
    pub fn register<F>(
        self,
        host: &mut Host,
        name: &str,
        settings: PollSettings,
        restart: RestartPolicy,
        handler: F,
    ) -> Result<ScheduleHandle, HostError>
    where
        F: for<'a> Fn(Envelope, &'a Key, &'a mut Batch) -> HandlerFuture<'a>
            + Send
            + Sync
            + 'static,
    {
        if settings.limit() > 64 {
            return Err(HostError::Invalid(
                "a Cosmos DB poll allows at most 64 records",
            ));
        }
        let handle = ScheduleHandle(Arc::new(self));
        let queue = Arc::clone(&handle.0);
        let handler = Arc::new(handler);
        host.messaging_service(name, restart, move |mut context| {
            let queue = Arc::clone(&queue);
            let handler = Arc::clone(&handler);
            async move {
                let shutdown = context.shutdown();
                let mut cursor: Option<(DateTime<Utc>, String)> = None;
                while !*shutdown.borrow() {
                    let cutoff = cursor.as_ref().map_or_else(Utc::now, |(cutoff, _)| *cutoff);
                    let page = queue
                        .tenant
                        .due_deliveries(
                            Lane::Incoming,
                            &queue.route,
                            cutoff,
                            None,
                            settings.limit() as usize,
                            cursor.as_ref().map(|(_, token)| token.as_str()),
                        )
                        .await
                        .map_err(failure)?;
                    // Only continue past empty pages. Settling a nonempty page
                    // changes the result set, so start a new scan on the next poll.
                    cursor = if page.items.is_empty() {
                        page.continuation.map(|token| (cutoff, token))
                    } else {
                        None
                    };
                    for item in page.items {
                        if *shutdown.borrow() {
                            return Ok(());
                        }
                        let mut batch = queue.tenant.batch_for(item.key()).map_err(failure)?;
                        let envelope = item.value().envelope().map_err(failure)?;
                        handler(envelope, item.key(), &mut batch)
                            .await
                            .map_err(failure)?;
                        queue
                            .tenant
                            .settle(&mut batch, &item, cutoff, Settlement::Handled)
                            .map_err(failure)?;
                        match batch.commit().await {
                            Ok(()) | Err(Error::Conflict) => {}
                            Err(error) => return Err(failure(error)),
                        }
                    }
                    context.set_ready(true);
                    tokio::select! {
                        biased;
                        () = context.cancelled() => break,
                        () = tokio::time::sleep(settings.interval()) => {}
                    }
                }
                Ok(())
            }
        })?;
        Ok(handle)
    }
}

/// Books local work for a registered Cosmos DB queue.
#[derive(Clone)]
pub struct ScheduleHandle(Arc<ScheduledQueue>);

impl ScheduleHandle {
    /// Commits a local booking in the delivery's partition and returns its original ID.
    pub async fn schedule<M: WireMessage>(
        &self,
        message: &M,
        due: DateTime<Utc>,
    ) -> Result<Uuid, Error> {
        let envelope = Envelope::encode(message).map_err(|_| Error::Content)?;
        let tenant = &self.0.tenant;
        let key = tenant.delivery_key(Lane::Incoming, &self.0.route, envelope.id())?;
        let mut batch = tenant.batch_for(&key)?;
        tenant.admit(&mut batch, Lane::Incoming, &self.0.route, &envelope, due)?;
        batch.commit().await?;
        Ok(envelope.id())
    }
}

fn failure(error: Error) -> ServiceFailure {
    match error {
        Error::Uncertain | Error::Conflict | Error::Throttled => ServiceFailure::Transient,
        _ => ServiceFailure::Permanent,
    }
}
