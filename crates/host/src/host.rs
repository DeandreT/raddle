use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use raddle_postgres::cluster::{Cluster, ClusterError};
use tokio::sync::watch;
use tokio::task::{Id, JoinSet};

use crate::{
    PanicPolicy, RestartPolicy, RuntimeMode, ServiceContext, ServiceFailure, ServiceState, Status,
};

type ServiceFuture = Pin<Box<dyn Future<Output = Result<(), ServiceFailure>> + Send>>;
type Factory = Arc<dyn Fn(ServiceContext) -> ServiceFuture + Send + Sync>;

/// Configuration, terminal service failure, or expired cooperative shutdown.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum HostError {
    /// Rejected before starting any service.
    #[error("invalid host configuration: {0}")]
    Invalid(&'static str),
    /// A framework-managed service was refused before registration.
    #[error("{service_kind} services are disabled in {mode:?} mode")]
    ModeDisallows {
        /// Configured host mode.
        mode: RuntimeMode,
        /// Kind of service that could not be registered.
        service_kind: &'static str,
    },
    /// The explicitly bound PostgreSQL namespace could not be retired.
    #[error("PostgreSQL namespace retirement prevented Solo startup")]
    SoloRetirement(#[source] ClusterError),
    /// A permanent failure, panic, or exhausted restart budget stopped the host.
    #[error("service {name} failed: {failure:?}")]
    ServiceFailed {
        /// Validated service name.
        name: String,
        /// Sanitized terminal classification.
        failure: ServiceFailure,
    },
    /// Remaining tasks were aborted and joined after the grace period expired.
    #[error("shutdown deadline expired; {aborted} tasks aborted and joined")]
    ShutdownTimeout {
        /// Number of tasks still owned at the deadline.
        aborted: usize,
    },
    /// The foreground runner could not register or observe a shutdown signal.
    #[cfg(feature = "signals")]
    #[error("unable to observe process shutdown signal")]
    ShutdownSignal(#[source] std::io::Error),
}

struct Service {
    factory: Factory,
    policy: RestartPolicy,
    status: watch::Sender<Status>,
    control: Option<ServiceControl>,
    external: bool,
}

pub(crate) struct ServiceControl {
    pub(crate) stop: watch::Sender<bool>,
    pub(crate) joined: watch::Sender<Option<Result<(), ServiceFailure>>>,
}

impl Service {
    fn joined(&self, result: Result<(), ServiceFailure>) {
        if let Some(control) = &self.control {
            control.joined.send_replace(Some(result));
        }
    }
}

/// Readiness is true only while running and every service explicitly reports it.
#[derive(Clone, Debug)]
pub struct Snapshot {
    /// Whether run is active and has not begun shutdown.
    pub running: bool,
    /// All services admitted to startup are ready; false if there are none.
    pub ready: bool,
    /// Independent per-service samples, in registration order.
    pub services: Vec<Status>,
}

/// Control and observation without ownership of service tasks.
#[derive(Clone)]
pub struct HostHandle {
    mode: RuntimeMode,
    timers: watch::Receiver<Vec<watch::Receiver<crate::CronTimerStatus>>>,
    suppress_external: watch::Receiver<bool>,
    shutdown: watch::Sender<bool>,
    running: watch::Receiver<bool>,
    services: watch::Receiver<Vec<watch::Receiver<Status>>>,
}

impl HostHandle {
    /// Samples registered local cron timers in registration order. Handles
    /// obtained during wiring also see timers registered later.
    pub fn cron_timers(&self) -> Vec<crate::CronTimerStatus> {
        self.timers
            .borrow()
            .iter()
            .map(|timer| timer.borrow().clone())
            .collect()
    }

    /// The host's immutable messaging policy.
    pub fn mode(&self) -> RuntimeMode {
        self.mode
    }

    /// Whether explicitly registered external services are excluded from startup.
    ///
    /// A handle obtained during wiring observes later suppression. A lazy
    /// transport binding can check this before opening its own resources.
    pub fn external_startup_suppressed(&self) -> bool {
        *self.suppress_external.borrow()
    }

    /// Requests cooperative shutdown; callers must still await `Host::run`.
    pub fn shutdown(&self) {
        self.shutdown.send_replace(true);
    }

    /// Subscribes to cooperative shutdown for caller-polled operations.
    pub fn subscribe_shutdown(&self) -> watch::Receiver<bool> {
        self.shutdown.subscribe()
    }

    /// Samples service state; this is not a transactional cross-service snapshot.
    pub fn snapshot(&self) -> Snapshot {
        let running = *self.running.borrow() && !*self.shutdown.borrow();
        let services: Vec<_> = self
            .services
            .borrow()
            .iter()
            .map(|s| s.borrow().clone())
            .collect();
        let ready = running
            && !services.is_empty()
            && services.iter().all(|s| s.state == ServiceState::Ready);
        Snapshot {
            running,
            ready,
            services,
        }
    }
}

/// Owns at most 256 service factories. No tasks start during registration.
pub struct Host {
    mode: RuntimeMode,
    pub(crate) timers: watch::Sender<Vec<watch::Receiver<crate::CronTimerStatus>>>,
    #[cfg(test)]
    pub(crate) initial_cron_cursor: Option<chrono::DateTime<chrono::Utc>>,
    solo_retirement: Option<Cluster>,
    services: Vec<Service>,
    suppress_external: watch::Sender<bool>,
    grace: Duration,
    shutdown: watch::Sender<bool>,
    running: watch::Sender<bool>,
    observers: watch::Sender<Vec<watch::Receiver<Status>>>,
}

impl Host {
    /// Creates a balanced host with a cooperative grace period in 1ms..=300s.
    pub fn new(grace: Duration) -> Result<Self, HostError> {
        Self::with_mode(RuntimeMode::Balanced, grace)
    }

    /// Applies the chosen policy before any service is configured or started.
    pub fn with_mode(mode: RuntimeMode, grace: Duration) -> Result<Self, HostError> {
        if !(Duration::from_millis(1)..=Duration::from_secs(300)).contains(&grace) {
            return Err(HostError::Invalid("invalid shutdown grace period"));
        }
        Ok(Self {
            mode,
            timers: watch::channel(Vec::new()).0,
            #[cfg(test)]
            initial_cron_cursor: None,
            solo_retirement: None,
            services: Vec::new(),
            suppress_external: watch::channel(false).0,
            grace,
            shutdown: watch::channel(false).0,
            running: watch::channel(false).0,
            observers: watch::channel(Vec::new()).0,
        })
    }

    /// The host's immutable messaging policy.
    pub fn mode(&self) -> RuntimeMode {
        self.mode
    }

    /// Retires one explicitly bound PostgreSQL cluster namespace on Solo startup.
    ///
    /// Bind the migrated store and the old Balanced namespace via its `Cluster`.
    /// Stop that deployment first. `run` refuses if a member is still live, and
    /// does not start any service until retirement commits. This is a one-time
    /// startup operation, not a reservation against future Balanced registrations.
    /// It leaves message ownership and other namespaces untouched.
    pub fn retire_postgres_namespace_on_solo_startup(
        &mut self,
        cluster: Cluster,
    ) -> Result<(), HostError> {
        if self.mode != RuntimeMode::Solo {
            return Err(HostError::Invalid(
                "namespace retirement requires Solo mode",
            ));
        }
        if self.solo_retirement.is_some() {
            return Err(HostError::Invalid(
                "a Solo retirement namespace is already bound",
            ));
        }
        self.solo_retirement = Some(cluster);
        Ok(())
    }

    /// Registers a local queue, listener or other managed messaging service.
    pub fn messaging_service<F, Fut>(
        &mut self,
        name: &str,
        policy: RestartPolicy,
        factory: F,
    ) -> Result<(), HostError>
    where
        F: Fn(ServiceContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ServiceFailure>> + Send + 'static,
    {
        if !self.mode.starts_messaging_services() {
            return Err(HostError::ModeDisallows {
                mode: self.mode,
                service_kind: "managed messaging",
            });
        }
        self.service(name, policy, factory)
    }

    /// Registers a managed external service in a mode that starts messaging.
    ///
    /// Open transports and bind listeners inside the factory so suppression
    /// can skip them entirely. Allowed services use normal Host supervision.
    pub fn external_service<F, Fut>(
        &mut self,
        name: &str,
        policy: RestartPolicy,
        factory: F,
    ) -> Result<(), HostError>
    where
        F: Fn(ServiceContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ServiceFailure>> + Send + 'static,
    {
        if !self.mode.starts_messaging_services() {
            return Err(HostError::ModeDisallows {
                mode: self.mode,
                service_kind: "external transport",
            });
        }
        self.register_service(name, policy, factory, None, true)
    }

    /// Omits registered external factories from startup and readiness.
    /// Ordinary application and local messaging services still run.
    pub fn suppress_external_startup(&mut self) {
        self.suppress_external.send_replace(true);
        self.observers.send_replace(
            self.services
                .iter()
                .filter(|service| !service.external)
                .map(|service| service.status.subscribe())
                .collect(),
        );
    }

    /// Registers a service that requires distributed node or agent coordination.
    pub fn cluster_service<F, Fut>(
        &mut self,
        name: &str,
        policy: RestartPolicy,
        factory: F,
    ) -> Result<(), HostError>
    where
        F: Fn(ServiceContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ServiceFailure>> + Send + 'static,
    {
        if !self.mode.starts_cluster_services() {
            return Err(HostError::ModeDisallows {
                mode: self.mode,
                service_kind: "cluster",
            });
        }
        self.service(name, policy, factory)
    }

    /// Registers an application service under a unique validated name.
    /// Each call to the factory receives a fresh not-ready context.
    pub fn service<F, Fut>(
        &mut self,
        name: &str,
        policy: RestartPolicy,
        factory: F,
    ) -> Result<(), HostError>
    where
        F: Fn(ServiceContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ServiceFailure>> + Send + 'static,
    {
        self.add_service(name, policy, factory, None)
    }

    pub(crate) fn add_service<F, Fut>(
        &mut self,
        name: &str,
        policy: RestartPolicy,
        factory: F,
        control: Option<ServiceControl>,
    ) -> Result<(), HostError>
    where
        F: Fn(ServiceContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ServiceFailure>> + Send + 'static,
    {
        self.register_service(name, policy, factory, control, false)
    }

    fn register_service<F, Fut>(
        &mut self,
        name: &str,
        policy: RestartPolicy,
        factory: F,
        control: Option<ServiceControl>,
        external: bool,
    ) -> Result<(), HostError>
    where
        F: Fn(ServiceContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ServiceFailure>> + Send + 'static,
    {
        self.validate_service_names(&[name])?;
        let status = Status {
            name: name.to_owned(),
            state: ServiceState::Registered,
            attempt: 0,
        };
        let status = watch::channel(status).0;
        if !external || !*self.suppress_external.borrow() {
            self.observers
                .send_modify(|entries| entries.push(status.subscribe()));
        }
        self.services.push(Service {
            factory: Arc::new(move |context| Box::pin(factory(context))),
            policy,
            status,
            control,
            external,
        });
        Ok(())
    }

    // Family callers supply unique names and validate the full batch before
    // exposing any new service observer.
    pub(crate) fn validate_service_names(&self, names: &[&str]) -> Result<(), HostError> {
        for &name in names {
            raddle::SubscriptionName::try_new(name)
                .map_err(|_| HostError::Invalid("invalid service name"))?;
        }
        if self.services.len() + names.len() > 256 {
            return Err(HostError::Invalid("too many services"));
        }
        if self
            .services
            .iter()
            .any(|service| names.contains(&service.status.borrow().name.as_str()))
        {
            return Err(HostError::Invalid("duplicate service name"));
        }
        Ok(())
    }

    /// Creates a control handle which also observes subsequently added services.
    pub fn handle(&self) -> HostHandle {
        HostHandle {
            mode: self.mode,
            timers: self.timers.subscribe(),
            suppress_external: self.suppress_external.subscribe(),
            shutdown: self.shutdown.clone(),
            running: self.running.subscribe(),
            services: self.observers.subscribe(),
        }
    }

    /// Starts services when polled and returns only after every owned task joins.
    ///
    /// Transient failures consume finite restart budgets; permanent failures and
    /// exhausted budgets stop siblings cooperatively. Success is not restarted.
    /// An empty host returns after any configured Solo retirement. Dropping this
    /// future requests shutdown and aborts owned tasks, but cannot asynchronously
    /// join: await it for joined shutdown. Services must yield; blocking code can
    /// prevent even abort/join.
    pub async fn run(mut self) -> Result<(), HostError> {
        if *self.suppress_external.borrow() {
            self.services.retain(|service| !service.external);
        }
        let mut shutdown = self.shutdown.subscribe();
        let _guard = RunGuard {
            shutdown: self.shutdown.clone(),
            running: self.running.clone(),
            statuses: self.services.iter().map(|s| s.status.clone()).collect(),
        };
        if *shutdown.borrow() {
            return Ok(());
        }
        if let Some(cluster) = self.solo_retirement.take() {
            cluster
                .clear_inactive_node_records()
                .await
                .map_err(HostError::SoloRetirement)?;
            if *shutdown.borrow() {
                return Ok(());
            }
        }
        self.running.send_replace(true);
        let mut tasks = JoinSet::new();
        let mut owners = HashMap::new();
        for (index, service) in self.services.iter().enumerate() {
            let id = spawn(
                &mut tasks,
                service,
                shutdown.clone(),
                self.mode,
                1,
                Duration::ZERO,
            );
            owners.insert(id, index);
        }
        let mut failure = None;
        while !tasks.is_empty() {
            tokio::select! {
                biased;
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() { break; }
                }
                joined = tasks.join_next_with_id() => {
                    let Some(joined) = joined else { break; };
                    let (id, outcome) = match joined {
                        Ok((id, result)) => (id, result),
                        Err(error) => (error.id(), Err(ServiceFailure::Panicked)),
                    };
                    let Some(index) = owners.remove(&id) else { continue; };
                    let service = &self.services[index];
                    let attempt = service.status.borrow().attempt;
                    let Err(reason) = outcome else {
                        service.status.send_modify(|s| s.state = ServiceState::Stopped);
                        service.joined(Ok(()));
                        continue;
                    };
                    let retryable = reason == ServiceFailure::Transient
                        || (reason == ServiceFailure::Panicked && service.policy.panics == PanicPolicy::Restart);
                    if retryable && attempt <= service.policy.maximum {
                        service.status.send_modify(|s| s.state = ServiceState::Backoff);
                        let id = spawn(&mut tasks, service, shutdown.clone(), self.mode, attempt + 1, service.policy.delay(attempt));
                        owners.insert(id, index);
                    } else {
                        service.status.send_modify(|s| s.state = ServiceState::Failed);
                        service.joined(Err(reason));
                        failure = Some(HostError::ServiceFailed { name: service.status.borrow().name.clone(), failure: reason });
                        break;
                    }
                }
            }
        }
        self.running.send_replace(false);
        self.shutdown.send_replace(true);
        for service in &self.services {
            if let Some(control) = &service.control {
                control.stop.send_replace(true);
            }
            service.status.send_modify(|s| {
                if !matches!(s.state, ServiceState::Stopped | ServiceState::Failed) {
                    s.state = ServiceState::Stopping;
                }
            });
        }
        let deadline = tokio::time::sleep(self.grace);
        tokio::pin!(deadline);
        let mut aborted = 0;
        while !tasks.is_empty() {
            tokio::select! {
                biased;
                _ = &mut deadline, if aborted == 0 => {
                    aborted = tasks.len();
                    tasks.abort_all();
                }
                joined = tasks.join_next_with_id() => {
                    let Some(joined) = joined else { break; };
                    let (id, outcome) = match joined {
                        Ok((id, result)) => (id, result),
                        Err(error) if error.is_cancelled() && aborted > 0 => {
                            owners.remove(&error.id());
                            continue;
                        }
                        Err(error) => (error.id(), Err(ServiceFailure::Panicked)),
                    };
                    if let Some(index) = owners.remove(&id) {
                        let service = &self.services[index];
                        if let Err(reason) = outcome {
                            service.status.send_modify(|s| s.state = ServiceState::Failed);
                            if failure.is_none() {
                                failure = Some(HostError::ServiceFailed {
                                    name: service.status.borrow().name.clone(), failure: reason,
                                });
                            }
                        }
                        service.joined(outcome);
                    }
                }
            }
        }
        if let Some(error) = failure {
            Err(error)
        } else if aborted > 0 {
            Err(HostError::ShutdownTimeout { aborted })
        } else {
            Ok(())
        }
    }
}

fn spawn(
    tasks: &mut JoinSet<Result<(), ServiceFailure>>,
    service: &Service,
    shutdown: watch::Receiver<bool>,
    mode: RuntimeMode,
    attempt: u8,
    delay: Duration,
) -> Id {
    service.status.send_modify(|s| {
        s.attempt = attempt;
        s.state = if delay.is_zero() {
            ServiceState::Starting
        } else {
            ServiceState::Backoff
        };
    });
    let context = ServiceContext {
        mode,
        shutdown: service
            .control
            .as_ref()
            .map_or(shutdown, |c| c.stop.subscribe()),
        status: service.status.clone(),
        attempt,
    };
    let factory = Arc::clone(&service.factory);
    tasks
        .spawn(async move {
            let _attempt_guard = AttemptGuard {
                status: context.status.clone(),
                attempt,
            };
            if *context.shutdown.borrow() {
                return Ok(());
            }
            if !delay.is_zero() {
                let mut context = context;
                tokio::select! {
                    biased;
                    _ = context.cancelled() => return Ok(()),
                    _ = tokio::time::sleep(delay) => {}
                }
                context.status.send_modify(|s| {
                    if s.attempt == attempt
                        && s.state == ServiceState::Backoff
                        && !*context.shutdown.borrow()
                    {
                        s.state = ServiceState::Starting;
                    }
                });
                if *context.shutdown.borrow() {
                    return Ok(());
                }
                factory(context).await
            } else {
                factory(context).await
            }
        })
        .id()
}

struct AttemptGuard {
    status: watch::Sender<Status>,
    attempt: u8,
}
impl Drop for AttemptGuard {
    fn drop(&mut self) {
        self.status.send_modify(|status| {
            if status.attempt == self.attempt && status.state != ServiceState::Failed {
                status.state = ServiceState::Stopped;
            }
        });
    }
}

struct RunGuard {
    shutdown: watch::Sender<bool>,
    running: watch::Sender<bool>,
    statuses: Vec<watch::Sender<Status>>,
}
impl Drop for RunGuard {
    fn drop(&mut self) {
        self.shutdown.send_replace(true);
        self.running.send_replace(false);
        for status in &self.statuses {
            status.send_modify(|s| {
                if s.state != ServiceState::Failed {
                    s.state = ServiceState::Stopped;
                }
            });
        }
    }
}
