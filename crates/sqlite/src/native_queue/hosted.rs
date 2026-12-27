use std::{
    collections::{BTreeMap, btree_map::Entry},
    sync::Arc,
    time::Duration,
};

use chrono::Utc;
use raddle_host::{Host, HostError, RestartPolicy, ServiceContext, ServiceFailure};

use super::{Queue, Registry, Tenant};
use crate::{Error, Worker};

/// One independently polled native queue across the registry's tenant files.
#[derive(Clone)]
pub struct HostedReceiver {
    registry: Registry,
    queue: Queue,
    source: String,
    destination: String,
    interval: Duration,
    batch: u32,
}

impl HostedReceiver {
    /// Selects the native queue and the trusted source and handler alias.
    /// Defaults to polling every 250ms with a maximum batch of 16.
    pub fn new(
        registry: Registry,
        queue: Queue,
        source: &str,
        destination: &str,
    ) -> Result<Self, Error> {
        if source.is_empty() || source.len() > 128 || source.chars().any(char::is_control) {
            return Err(Error::Invalid("invalid native queue source"));
        }
        raddle::SubscriptionName::try_new(destination)
            .map_err(|_| Error::Invalid("invalid native queue destination"))?;
        Ok(Self {
            registry,
            queue,
            source: source.into(),
            destination: destination.into(),
            interval: Duration::from_millis(250),
            batch: 16,
        })
    }

    /// Selects a bounded interval and the maximum intake/handler work per file.
    pub fn polling(mut self, interval: Duration, batch: u32) -> Result<Self, Error> {
        if !(Duration::from_millis(1)..=Duration::from_secs(60)).contains(&interval)
            || !(1..=256).contains(&batch)
        {
            return Err(Error::Invalid("invalid native queue polling bounds"));
        }
        self.interval = interval;
        self.batch = batch;
        Ok(self)
    }

    /// Registers this receiver through the normal `Host::service` lifecycle.
    /// The factory binds an ordinary worker to this tenant's file and the
    /// configured destination. Newly enrolled tenants get the same queue and
    /// handler configuration on the next discovery scan, without host restart.
    /// If a tenant database is unavailable, its work is retried on a later
    /// scan. The service reports not ready while other tenant files can proceed.
    pub fn register<F>(
        self,
        host: &mut Host,
        name: &str,
        restart: RestartPolicy,
        worker: F,
    ) -> Result<(), HostError>
    where
        F: Fn(&Tenant, &str) -> Result<Worker, Error> + Send + Sync + 'static,
    {
        let worker = Arc::new(worker);
        host.service(name, restart, move |context| {
            let receiver = self.clone();
            let worker = worker.clone();
            async move { receiver.run(context, worker.as_ref()).await }
        })
    }

    async fn run<F>(&self, mut context: ServiceContext, worker: &F) -> Result<(), ServiceFailure>
    where
        F: Fn(&Tenant, &str) -> Result<Worker, Error> + Send + Sync,
    {
        let shutdown = context.shutdown();
        let mut listeners = BTreeMap::new();
        loop {
            let mut after = None;
            let mut ready = true;
            while !*shutdown.borrow() {
                let keys = self
                    .registry
                    .tenants_after(after.as_deref(), 64)
                    .await
                    .map_err(service_failure)?;
                if keys.is_empty() {
                    break;
                }
                for key in &keys {
                    if *shutdown.borrow() {
                        return Ok(());
                    }
                    match self
                        .poll_tenant(&mut listeners, key, worker, &shutdown)
                        .await
                    {
                        Ok(()) => {}
                        Err(ServiceFailure::Transient) => ready = false,
                        Err(error) => return Err(error),
                    }
                }
                after = keys.into_iter().last();
            }
            context.set_ready(ready);
            tokio::select! {
                () = context.cancelled() => return Ok(()),
                () = tokio::time::sleep(self.interval) => {}
            }
        }
    }

    async fn poll_tenant<F>(
        &self,
        listeners: &mut BTreeMap<String, (Tenant, Worker)>,
        key: &str,
        worker: &F,
        shutdown: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<(), ServiceFailure>
    where
        F: Fn(&Tenant, &str) -> Result<Worker, Error>,
    {
        let (tenant, handler) = match listeners.entry(key.to_owned()) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let tenant = self
                    .registry
                    .resolve(key)
                    .await
                    .map_err(service_failure)?
                    .ok_or(ServiceFailure::Transient)?;
                self.queue
                    .provision(tenant.store())
                    .await
                    .map_err(service_failure)?;
                let handler = worker(&tenant, &self.destination).map_err(service_failure)?;
                entry.insert((tenant, handler))
            }
        };
        self.poll(tenant, handler, shutdown)
            .await
            .map_err(service_failure)
    }

    async fn poll(
        &self,
        tenant: &Tenant,
        handler: &Worker,
        shutdown: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<(), Error> {
        let mut intake = tenant
            .poll_into(
                &self.queue,
                &self.source,
                &self.destination,
                Utc::now(),
                self.batch,
            )
            .await;
        if matches!(intake, Err(Error::Capacity)) && self.batch > 1 {
            intake = tenant
                .poll_into(&self.queue, &self.source, &self.destination, Utc::now(), 1)
                .await;
        }
        // A full inbox needs its workers to run before the next admission.
        if !matches!(intake, Err(Error::Capacity)) {
            intake?;
        }
        for _ in 0..self.batch {
            if *shutdown.borrow() || !handler.run_once().await? {
                break;
            }
        }
        Ok(())
    }
}

fn service_failure(error: Error) -> ServiceFailure {
    match error {
        Error::Database(_) => ServiceFailure::Transient,
        _ => ServiceFailure::Permanent,
    }
}
