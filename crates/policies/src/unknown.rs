use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use raddle::wire::{Envelope, EnvelopeLimits};

use crate::{
    DriverError, FailureDisposition, PolicyErrorCode, PolicyExecutorDriver, Transition,
    UnknownMessageOptions,
};

/// An observer may fail without preventing later missing-handler observers.
pub type MissingHandlerFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(), PolicyErrorCode>> + Send + 'a>>;
type Observer = Box<dyn for<'a> Fn(&'a Envelope) -> MissingHandlerFuture<'a> + Send + Sync>;

/// Bounded original received bytes; Debug reveals only message identity.
pub struct UnknownRecord {
    envelope: Envelope,
    original: Vec<u8>,
}
impl UnknownRecord {
    /// Validated metadata; not an authorization source.
    pub fn envelope(&self) -> &Envelope {
        &self.envelope
    }
    /// Exact original bytes, including whitespace, retained only by opt-in bound.
    pub fn original_bytes(&self) -> &[u8] {
        &self.original
    }
}
impl std::fmt::Debug for UnknownRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnknownRecord")
            .field("message_id", &self.envelope.id())
            .finish_non_exhaustive()
    }
}

/// Payload-free missing-handler outcome, not a typed local invocation error.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct UnknownMessageReport {
    /// Effective terminal outcome.
    pub disposition: FailureDisposition,
    /// Independent observer failures; all observers were attempted.
    pub observer_failures: usize,
}

/// A settled missing-handler delivery. Only explicit raw ingress has original bytes.
#[derive(Clone)]
pub struct NoHandlerOutcome {
    /// Message identity, never an authorization credential.
    pub message_id: uuid::Uuid,
    /// Result after custody settlement succeeded.
    pub report: UnknownMessageReport,
    original: Option<Arc<[u8]>>,
}

impl NoHandlerOutcome {
    /// Exact first-admission JSON, absent for decoded or replayed envelopes.
    pub fn original_bytes(&self) -> Option<&[u8]> {
        self.original.as_deref()
    }
}

impl std::fmt::Debug for NoHandlerOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NoHandlerOutcome")
            .field("message_id", &self.message_id)
            .field("report", &self.report)
            .finish_non_exhaustive()
    }
}

/// Private to one configured handler. Treat this handle as access to message bodies.
#[derive(Clone, Default)]
pub struct NoHandlers(Arc<Mutex<VecDeque<NoHandlerOutcome>>>);

impl NoHandlers {
    /// Oldest first. Snapshots retain their own references after FIFO eviction.
    pub fn snapshot(&self) -> Vec<NoHandlerOutcome> {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .cloned()
            .collect()
    }
}

/// Ordered additive unknown-message observers plus real driver settlement.
pub struct UnknownMessageHandler {
    options: UnknownMessageOptions,
    limits: EnvelopeLimits,
    observers: Vec<Observer>,
    records: VecDeque<UnknownRecord>,
    outcomes: Option<NoHandlers>,
}
impl UnknownMessageHandler {
    /// Retains at most 4096 original envelopes; zero disables tracking. Total
    /// retained bytes are also bounded by capacity times EnvelopeLimits.
    pub fn new(
        options: UnknownMessageOptions,
        limits: EnvelopeLimits,
    ) -> Result<Self, PolicyErrorCode> {
        if options.tracking_capacity > 4096
            || !matches!(
                options.disposition,
                FailureDisposition::Discard | FailureDisposition::DeadLetter
            )
        {
            return Err(PolicyErrorCode);
        }
        Ok(Self {
            options,
            limits,
            observers: Vec::new(),
            records: VecDeque::new(),
            outcomes: None,
        })
    }
    /// Registers at most 64 independent observers. Observers should be
    /// idempotent: a custody I/O error can leave the original safely retryable.
    pub fn observe<F>(&mut self, observer: F) -> Result<(), PolicyErrorCode>
    where
        F: for<'a> Fn(&'a Envelope) -> MissingHandlerFuture<'a> + Send + Sync + 'static,
    {
        if self.observers.len() == 64 {
            return Err(PolicyErrorCode);
        }
        self.observers.push(Box::new(observer));
        Ok(())
    }
    /// Tracks validated unknown envelopes without exposing payload in Debug.
    pub fn records(&self) -> &VecDeque<UnknownRecord> {
        &self.records
    }

    /// Opt in before transferring the handler to a queue. Zero capacity disables
    /// collection. This never publishes payloads to general activity tracking.
    pub fn no_handlers(&mut self) -> NoHandlers {
        self.outcomes
            .get_or_insert_with(NoHandlers::default)
            .clone()
    }

    /// Bounds for explicitly enabled original JSON capture at admission.
    pub fn tracking_limits(&self) -> Option<EnvelopeLimits> {
        (self.outcomes.is_some() && self.options.tracking_capacity != 0).then_some(self.limits)
    }
    /// Runs against the driver's active claim for these exact bytes. Does not
    /// retry a handler, synthesize a typed fault or interpret message headers.
    pub async fn handle<D: PolicyExecutorDriver>(
        &mut self,
        driver: &mut D,
        original: &[u8],
    ) -> Result<UnknownMessageReport, DriverError> {
        let envelope =
            Envelope::from_slice(original, self.limits).map_err(|_| DriverError::Invalid)?;
        let report = self.settle(driver, &envelope, Some(original)).await?;
        if self.options.tracking_capacity > 0 {
            if self.records.len() == self.options.tracking_capacity {
                self.records.pop_front();
            }
            self.records.push_back(UnknownRecord {
                envelope,
                original: original.to_vec(),
            });
        }
        Ok(report)
    }

    /// Settles registered custody. A decoded envelope alone has no raw provenance.
    pub async fn handle_envelope<D: PolicyExecutorDriver>(
        &mut self,
        driver: &mut D,
        envelope: &Envelope,
        original: Option<&[u8]>,
    ) -> Result<UnknownMessageReport, DriverError> {
        self.validate_delivery(envelope, original)?;
        self.settle(driver, envelope, original).await
    }

    pub(crate) fn validate_delivery(
        &self,
        envelope: &Envelope,
        original: Option<&[u8]>,
    ) -> Result<(), DriverError> {
        envelope
            .validate(self.limits)
            .map_err(|_| DriverError::Invalid)?;
        if let Some(bytes) = original {
            let parsed =
                Envelope::from_slice(bytes, self.limits).map_err(|_| DriverError::Invalid)?;
            if parsed.to_vec().map_err(|_| DriverError::Invalid)?
                != envelope.to_vec().map_err(|_| DriverError::Invalid)?
            {
                return Err(DriverError::Invalid);
            }
        }
        Ok(())
    }

    pub(crate) async fn settle<D: PolicyExecutorDriver>(
        &mut self,
        driver: &mut D,
        envelope: &Envelope,
        original: Option<&[u8]>,
    ) -> Result<UnknownMessageReport, DriverError> {
        let mut observer_failures = 0;
        for observer in &self.observers {
            if observer(envelope).await.is_err() {
                observer_failures += 1;
            }
        }
        let transition = match self.options.disposition {
            FailureDisposition::Discard => Transition::Discard,
            FailureDisposition::DeadLetter => Transition::DeadLetter {
                replay_denied: false,
            },
            _ => return Err(DriverError::Invalid),
        };
        driver.transition(transition).await?;
        tracing::warn!(message_id = %envelope.id(), "received wire message has no handler");
        let report = UnknownMessageReport {
            disposition: self.options.disposition,
            observer_failures,
        };
        if let Some(outcomes) = &self.outcomes
            && self.options.tracking_capacity > 0
        {
            let mut records = outcomes.0.lock().unwrap_or_else(|e| e.into_inner());
            if records.len() == self.options.tracking_capacity {
                records.pop_front();
            }
            records.push_back(NoHandlerOutcome {
                message_id: envelope.id(),
                report,
                original: original.map(Arc::from),
            });
        }
        Ok(report)
    }
}
