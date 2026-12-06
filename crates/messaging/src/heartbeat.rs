use std::time::Duration;

use chrono::{DateTime, Utc};
use raddle::wire::WireMessage;
use raddle_host::{Host, HostError, RestartPolicy};
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use crate::{MessageBus, TrustedOrigin};

/// A periodic application liveness message published through normal bus routes.
#[derive(Debug, Serialize, Deserialize)]
pub struct ApplicationHeartbeat {
    /// Application service name configured for this host.
    pub service_name: String,
    /// Logical node number reported by this host.
    pub node_number: u64,
    /// UTC time the host began publishing this heartbeat.
    pub sent_at: DateTime<Utc>,
    /// Elapsed monotonic time since the heartbeat service started.
    pub uptime: Duration,
}

impl WireMessage for ApplicationHeartbeat {
    const NAME: &'static str = "raddle.application-heartbeat";
    const VERSION: u32 = 1;
}

/// Options for a host that explicitly opts in to application heartbeats.
#[derive(Clone, Copy, Debug)]
pub struct HeartbeatPolicy {
    /// Set to false to skip registration for this environment.
    pub enabled: bool,
    /// Delay before the first publish and between successive publishes.
    pub interval: Duration,
}

impl Default for HeartbeatPolicy {
    fn default() -> Self {
        Self {
            enabled: true,
            interval: Duration::from_secs(30),
        }
    }
}

impl MessageBus {
    /// Attaches one heartbeat service to a managed messaging host. Publication
    /// uses the bus's normal routes; an unhandled heartbeat is a no-op.
    /// A failed send is logged and the next heartbeat keeps its usual delay.
    pub fn attach_heartbeats(
        &self,
        host: &mut Host,
        service_name: &str,
        node_number: u64,
        origin: TrustedOrigin,
        policy: HeartbeatPolicy,
    ) -> Result<(), HostError> {
        if !policy.enabled {
            return Ok(());
        }
        if policy.interval.is_zero() {
            return Err(HostError::Invalid(
                "application heartbeat interval must be positive",
            ));
        }
        let service_name = service_name.to_owned();
        let bus = self.clone();
        host.messaging_service(
            "application-heartbeat",
            RestartPolicy::NEVER,
            move |mut context| {
                let (bus, service_name, origin) =
                    (bus.clone(), service_name.clone(), origin.clone());
                async move {
                    let started = Instant::now();
                    context.set_ready(true);
                    loop {
                        tokio::select! {
                            biased;
                            () = context.cancelled() => return Ok(()),
                            () = tokio::time::sleep(policy.interval) => {}
                        }
                        let heartbeat = ApplicationHeartbeat {
                            service_name: service_name.clone(),
                            node_number,
                            sent_at: Utc::now(),
                            uptime: started.elapsed(),
                        };
                        tokio::select! {
                            biased;
                            () = context.cancelled() => return Ok(()),
                            result = bus.publish(&heartbeat, origin.clone()) => {
                                if result.is_err() {
                                    tracing::warn!("failed to publish application heartbeat");
                                }
                            }
                        }
                    }
                }
            },
        )
    }
}
