use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::Utc;
use raddle::wire::{Envelope, WireMessage};
use raddle_policies::{AttemptCounters, Fault, ReplaySafety};
use raddle_postgres::endpoint_policies::PolicyFault;
use raddle_postgres::{AUTO_PUBLISHED, Error, HandlerFault};

use super::{DurableEndpoint, FaultDelivery, NotifyFault, SettledFailure};
use crate::scoped::{Flush, ScopedHandler};
use crate::{FaultLabels, TrustedOrigin};

pub(crate) type PrepareFault =
    Box<dyn Fn(SettledFailure<'_>, &str) -> Result<PolicyFault, Error> + Send + Sync>;

/// Frozen remote outbox aliases for an ordinary typed policy handler.
pub struct DurableFaultRoutes {
    publication: String,
    replies: BTreeMap<(String, String), String>,
}

impl DurableFaultRoutes {
    /// Always stage the fault for this configured publication alias.
    pub fn new(publication: &str) -> Result<Self, Error> {
        raddle::SubscriptionName::try_new(publication)
            .map_err(|_| Error::Invalid("invalid fault publication alias"))?;
        Ok(Self {
            publication: publication.to_owned(),
            replies: BTreeMap::new(),
        })
    }

    /// Authorize one exact `raddle-response-to` alias for this tenant and
    /// authenticated source. An unmatched request receives no directed copy.
    pub fn with_reply(mut self, caller: &TrustedOrigin, alias: &str) -> Result<Self, Error> {
        raddle::SubscriptionName::try_new(alias)
            .map_err(|_| Error::Invalid("invalid fault reply alias"))?;
        let key = (caller.tenant().to_owned(), caller.source().to_owned());
        if self.replies.len() >= 256 || self.replies.contains_key(&key) {
            return Err(Error::Invalid("duplicate fault reply or capacity exceeded"));
        }
        self.replies.insert(key, alias.to_owned());
        Ok(self)
    }
}

impl DurableEndpoint {
    /// Stage one typed `Fault<M>` with committed dead-letter, replay refusal
    /// or decoded inline retry expiry. Discard and untyped failures stay silent.
    /// Only ordinary policy claims are supported. Remote delivery uses the
    /// outbox worker; the handler never publishes after commit.
    pub fn handle_policy_with_durable_faults<M, H>(
        &mut self,
        handler: Arc<H>,
        flush: Arc<dyn Flush>,
        replay: ReplaySafety,
        routes: DurableFaultRoutes,
        labels: FaultLabels<H::Error>,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        H: ScopedHandler<M>,
    {
        if self.grouping.is_some() || matches!(M::NAME, "raddle.fault" | HandlerFault::NAME) {
            return Err(Error::Invalid("expected ordinary non-fault policy handler"));
        }
        let prepare: PrepareFault = Box::new(move |failure, sender| {
            let original = failure.envelope;
            let reply = routes
                .replies
                .get(&(failure.tenant.to_owned(), sender.to_owned()))
                .filter(|alias| original.headers().get("raddle-response-to") == Some(*alias));
            let fault = Fault::<M>::from_envelope(
                original,
                AttemptCounters {
                    handling: failure.handling,
                    sending: 0,
                },
                Utc::now().timestamp_millis(),
                failure.source.to_owned(),
                Some(failure.tenant.to_owned()),
                failure.disposition,
                labels.capture(failure.error),
            )?;
            let outgoing = Envelope::encode(&fault)?
                .correlated(
                    original.correlation_id().unwrap_or(original.id()),
                    original.id(),
                )?
                .with_header(AUTO_PUBLISHED.into(), "true".into())?;
            PolicyFault::new(outgoing, &routes.publication, reply.map(String::as_str))
        });
        let notify = NotifyFault {
            enabled: true,
            is_handler_error: |error| error.is::<H::Error>(),
            delivery: FaultDelivery::Durable(prepare),
        };
        self.register_policy::<M, H>(handler, flush, replay, None, Some(notify))
    }
}
