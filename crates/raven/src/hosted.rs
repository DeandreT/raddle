use std::{future::Future, pin::Pin, sync::Arc};

use chrono::{DateTime, Utc};
use raddle::{
    SubscriptionName,
    wire::{Envelope, WireMessage},
};
use raddle_host::{Host, HostError, PollSettings, RestartPolicy, ServiceFailure};
use uuid::Uuid;

use crate::{Error, Lane, Session, Settlement, Store};

/// A handler may stage RavenDB documents in the same session as custody.
pub type HandlerFuture<'a> = Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;

/// An application-authorized, durable local queue in one RavenDB database.
pub struct ScheduledQueue {
    store: Store,
    tenant: String,
    route: SubscriptionName,
}

impl ScheduledQueue {
    /// Binds the queue to an authorized tenant and a configured local route.
    pub fn new(store: Store, tenant: &str, route: SubscriptionName) -> Result<Self, Error> {
        store.session(tenant)?;
        Ok(Self {
            store,
            tenant: tenant.into(),
            route,
        })
    }

    /// Runs the local inbox automatically in a Solo or Balanced Host. A handler
    /// stages transactional writes; an error leaves custody pending. Competing
    /// handlers may execute, but only the current change vector can commit.
    /// Side effects outside the session are not protected by that condition.
    /// The returned handle books work on this same tenant and local route.
    pub fn register<F>(
        self,
        host: &mut Host,
        name: &str,
        settings: PollSettings,
        restart: RestartPolicy,
        handler: F,
    ) -> Result<ScheduleHandle, HostError>
    where
        F: for<'a> Fn(Envelope, &'a mut Session) -> HandlerFuture<'a> + Send + Sync + 'static,
    {
        let limit = page_limit(settings)?;
        let handle = ScheduleHandle(Arc::new(self));
        let queue = Arc::clone(&handle.0);
        let handler = Arc::new(handler);
        host.messaging_service(name, restart, move |mut context| {
            let queue = Arc::clone(&queue);
            let handler = Arc::clone(&handler);
            async move {
                let shutdown = context.shutdown();
                while !*shutdown.borrow() {
                    let now = Utc::now();
                    let due = queue
                        .store
                        .session(&queue.tenant)
                        .map_err(failure)?
                        .due_deliveries(Lane::Incoming, &queue.route, now, limit)
                        .await
                        .map_err(failure)?;
                    for delivery in due {
                        if *shutdown.borrow() {
                            return Ok(());
                        }
                        let mut session = queue.store.session(&queue.tenant).map_err(failure)?;
                        let envelope = delivery.value().envelope().map_err(failure)?;
                        handler(envelope, &mut session).await.map_err(failure)?;
                        session
                            .settle(&delivery, now, Settlement::Handled)
                            .map_err(failure)?;
                        settled(session.commit().await)?;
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

/// Books local work for a registered RavenDB queue.
#[derive(Clone)]
pub struct ScheduleHandle(Arc<ScheduledQueue>);

impl ScheduleHandle {
    /// Commits a local booking and returns its original message ID.
    pub async fn schedule<M: WireMessage>(
        &self,
        message: &M,
        due: DateTime<Utc>,
    ) -> Result<Uuid, Error> {
        let envelope = Envelope::encode(message).map_err(|_| Error::Content)?;
        let mut session = self.0.store.session(&self.0.tenant)?;
        session.admit(Lane::Incoming, &self.0.route, &envelope, due)?;
        session.commit().await?;
        Ok(envelope.id())
    }
}

pub(crate) fn page_limit(settings: PollSettings) -> Result<usize, HostError> {
    if settings.limit() > 64 {
        return Err(HostError::Invalid(
            "a RavenDB poll allows at most 64 records",
        ));
    }
    Ok(settings.limit() as usize)
}

pub(crate) fn settled(result: Result<(), Error>) -> Result<(), ServiceFailure> {
    match result {
        Ok(()) | Err(Error::Conflict) => Ok(()),
        Err(error) => Err(failure(error)),
    }
}

pub(crate) fn failure(error: Error) -> ServiceFailure {
    match error {
        Error::Uncertain | Error::Conflict => ServiceFailure::Transient,
        _ => ServiceFailure::Permanent,
    }
}
