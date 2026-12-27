use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use raddle_policies::{CircuitAdmission, CircuitBreaker};
use tokio::sync::{Mutex, watch};
use tokio::time::Instant;

use super::{BusError, Publisher};
use crate::BoxFuture;

pub(super) struct HostedPublisher<T> {
    transport: T,
    shutdown: watch::Receiver<bool>,
    circuit: Option<Mutex<CircuitBreaker>>,
    clock: Instant,
}

impl<T> HostedPublisher<T> {
    pub(super) fn new(
        transport: T,
        shutdown: watch::Receiver<bool>,
        circuit: Option<CircuitBreaker>,
    ) -> Self {
        Self {
            transport,
            shutdown,
            circuit: circuit.map(Mutex::new),
            clock: Instant::now(),
        }
    }
}

// The exclusive guard also releases an outstanding probe if the caller drops
// the send future without requesting Host shutdown.
struct SendingProbe<'a>(&'a mut CircuitBreaker);

impl Drop for SendingProbe<'_> {
    fn drop(&mut self) {
        self.0.cancel_probe();
    }
}

impl<T: Transport> Publisher for HostedPublisher<T> {
    fn preflight_publish(&self, destination: &str, tenant: &str) -> Result<(), TransportError> {
        self.transport.preflight_publish(destination, Some(tenant))
    }

    fn publish<'a>(
        &'a self,
        destination: &'a str,
        tenant: Option<&'a str>,
        envelope: &'a Envelope,
    ) -> BoxFuture<'a, Result<(), BusError>> {
        Box::pin(async move {
            let mut shutdown = self.shutdown.clone();
            let mut circuit = if let Some(circuit) = &self.circuit {
                Some(tokio::select! {
                    biased;
                    _ = shutdown.wait_for(|stopping| *stopping) => return Err(BusError::SendInterrupted),
                    guard = circuit.lock() => guard,
                })
            } else {
                None
            };
            let mut probe = match circuit.as_deref_mut() {
                Some(circuit) => match circuit.admission(self.clock.elapsed()) {
                    CircuitAdmission::Paused(_) => return Err(BusError::SendingPaused),
                    CircuitAdmission::Open | CircuitAdmission::Probe => Some(SendingProbe(circuit)),
                },
                None => None,
            };
            let mut sending = false;
            let outcome = tokio::select! {
                biased;
                _ = shutdown.wait_for(|stopping| *stopping) => None,
                result = async {
                    sending = true;
                    self.transport.publish_scoped(destination, tenant, envelope).await
                } => Some(result),
            };
            let result = match outcome {
                Some(Ok(())) => Ok(()),
                Some(Err(error)) if !*shutdown.borrow() && shutdown.has_changed().is_ok() => {
                    Err(error)
                }
                _ => {
                    if sending {
                        tracing::warn!(destination, message_id = %envelope.id(),
                            "host stopped an unconfirmed volatile send; acceptance is unknown");
                    }
                    return Err(BusError::SendInterrupted);
                }
            };
            if let Err(error) = &result {
                tracing::error!(destination, message_id = %envelope.id(), %error,
                    "volatile transport send failed");
            }
            if let Some(probe) = &mut probe {
                probe
                    .0
                    .record(
                        self.clock.elapsed(),
                        result.as_ref().err().map(|error| error as _),
                        false,
                    )
                    .map_err(|_| BusError::Invalid("sending circuit deadline overflow"))?;
            }
            Ok(result?)
        })
    }
}
