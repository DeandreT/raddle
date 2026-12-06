use std::{collections::BTreeMap, future::Future, sync::Arc};

use raddle::SubscriptionName;
use raddle_host::{Host, HostError, RestartPolicy};
use raddle_postgres::events::{EventError, EventRelay};
use tokio::sync::watch;

use super::{Failure, Settings, Status, classify};

/// A discovered tenant/stream binding with an application-owned revision.
pub struct DiscoveredRelay {
    /// Stable discovery key for this tenant and stream, unique in each snapshot.
    pub key: SubscriptionName,
    /// Increase when routing or decoding changes. A higher revision re-enables
    /// a paused binding; use the same durable checkpoint name to resume it.
    pub generation: u64,
    /// The authorized store and checked event mapping.
    pub relay: Arc<EventRelay>,
}

/// Observations from one supervised discovery service.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct DiscoveryStatus {
    /// Did the most recent snapshot fail, time out, or contain invalid bindings?
    pub discovery_failed: bool,
    /// Per-binding state from the latest accepted snapshot.
    pub bindings: BTreeMap<SubscriptionName, Status>,
}

struct Binding {
    registration: DiscoveredRelay,
    status: Status,
    remaining: u8,
}

impl Binding {
    async fn poll(&mut self, settings: &Settings) {
        if matches!(self.status, Status::Paused(_)) {
            return;
        }
        let relay = &self.registration.relay;
        let failure =
            match tokio::time::timeout(settings.page_timeout, relay.run_once(settings.page_size))
                .await
            {
                Ok(Ok(progress)) => {
                    self.status = Status::Running(progress.revision);
                    self.remaining = settings.transient_retries;
                    return;
                }
                Ok(Err(error)) => classify(&error),
                Err(_) => Failure::Transient,
            };
        self.status = if failure == Failure::Transient && self.remaining != 0 {
            self.remaining -= 1;
            Status::Retrying
        } else {
            Status::Paused(failure)
        };
    }
}

/// Refreshes an authorized catalog and polls one bounded page per discovered
/// binding. Failures and pauses stay local to that binding. Unknown types are
/// retried only after a new binding generation supplies a corrected mapping;
/// two Hosts may still safely overlap on the same PostgreSQL checkpoint.
pub fn attach_discovered<F, O>(
    host: &mut Host,
    service_name: &str,
    discover: F,
    maximum_bindings: usize,
    settings: Settings,
) -> Result<watch::Receiver<DiscoveryStatus>, HostError>
where
    F: Fn() -> O + Send + Sync + 'static,
    O: Future<Output = Result<Vec<DiscoveredRelay>, EventError>> + Send + 'static,
{
    settings.validate()?;
    if !(1..=32).contains(&maximum_bindings) {
        return Err(HostError::Invalid("invalid discovered relay capacity"));
    }
    let discover = Arc::new(discover);
    let settings = Arc::new(settings);
    let (status, observe) = watch::channel(DiscoveryStatus::default());
    host.service(service_name, RestartPolicy::NEVER, move |mut context| {
        let discover = discover.clone();
        let settings = settings.clone();
        let status = status.clone();
        async move {
            let mut bindings = BTreeMap::new();
            while !*context.shutdown().borrow() {
                let refresh = tokio::select! {
                    biased;
                    () = context.cancelled() => break,
                    result = tokio::time::timeout(settings.page_timeout, discover()) => result,
                };
                let discovery_failed = match refresh {
                    Ok(Ok(snapshot)) => {
                        !replace_bindings(&mut bindings, snapshot, maximum_bindings, &settings)
                    }
                    _ => true,
                };
                if !discovery_failed {
                    for binding in bindings.values_mut() {
                        tokio::select! {
                            biased;
                            () = context.cancelled() => break,
                            () = binding.poll(&settings) => {}
                        }
                    }
                }
                let states = bindings
                    .iter()
                    .map(|(key, binding)| (key.clone(), binding.status))
                    .collect();
                let next = DiscoveryStatus {
                    discovery_failed,
                    bindings: states,
                };
                context.set_ready(
                    !discovery_failed
                        && !next.bindings.is_empty()
                        && next
                            .bindings
                            .values()
                            .all(|state| matches!(state, Status::Running(_))),
                );
                status.send_if_modified(|current| {
                    if *current == next {
                        return false;
                    }
                    *current = next;
                    true
                });
                tokio::select! {
                    biased;
                    () = context.cancelled() => break,
                    () = tokio::time::sleep(settings.interval) => {}
                }
            }
            status.send_modify(|current| {
                current
                    .bindings
                    .values_mut()
                    .for_each(|value| *value = Status::Stopped)
            });
            Ok(())
        }
    })?;
    Ok(observe)
}

fn replace_bindings(
    bindings: &mut BTreeMap<SubscriptionName, Binding>,
    snapshot: Vec<DiscoveredRelay>,
    maximum_bindings: usize,
    settings: &Settings,
) -> bool {
    if snapshot.len() > maximum_bindings {
        return false;
    }
    let mut registrations = BTreeMap::new();
    for registration in snapshot {
        let key = registration.key.clone();
        if bindings
            .get(&key)
            .is_some_and(|bound| registration.generation < bound.registration.generation)
            || registrations.insert(key, registration).is_some()
        {
            return false;
        }
    }
    bindings.retain(|key, _| registrations.contains_key(key));
    for (key, registration) in registrations {
        if bindings
            .get(&key)
            .is_some_and(|bound| registration.generation == bound.registration.generation)
        {
            continue;
        }
        bindings.insert(
            key,
            Binding {
                registration,
                status: Status::Starting,
                remaining: settings.transient_retries,
            },
        );
    }
    true
}
