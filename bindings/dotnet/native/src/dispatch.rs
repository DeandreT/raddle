use std::collections::BTreeSet;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use chrono::Utc;
use futures_util::FutureExt;
use futures_util::stream::{FuturesUnordered, StreamExt};
use raddle::RuntimeBuilder;
use raddle::conversation::ReplyHub;
use raddle::routing::WireMessageType;
use raddle::wire::Envelope;
use raddle_messaging::{
    BusBuilder, BusError, Cancellation, LocalQueue, MessageBus, MessageContext, QueueError,
    QueueMode, QueueSettings, TrustedOrigin,
};
use tokio::sync::mpsc;
use tokio::time::Instant;

use crate::host::{Bytes, Pump};
use crate::wire::{Config, Contract, Delivery};
use crate::{Error, Result};

const ENDPOINT: &str = "managed";
const DEFAULT_DEADLINE: Duration = Duration::from_secs(30);

pub(crate) struct Work {
    pub id: i64,
    pub message: Envelope,
    pub reply: Option<Contract>,
    pub publish: bool,
    pub cancel: Cancellation,
}

struct Call {
    id: i64,
    expires: Instant,
    reply: Option<Contract>,
    failure: OnceLock<Error>,
}

pub(crate) struct Dispatcher {
    bus: MessageBus,
    origin: TrustedOrigin,
    replies: ReplyHub,
    pump: Pump,
    deadline: Duration,
}

impl Dispatcher {
    pub fn new(config: Config, capacity: usize, pump: Pump) -> Result<Self> {
        let deadline = config
            .deadline_ms
            .map(Duration::from_millis)
            .unwrap_or(DEFAULT_DEADLINE);
        let origin = TrustedOrigin::authenticated(config.tenant, config.source, None)
            .map_err(|_| Error::Invalid)?;
        let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
        builder.timeout(deadline).map_err(|_| Error::Invalid)?;
        let (queue, _) = LocalQueue::new(QueueSettings {
            mode: QueueMode::Inline,
            capacity,
            parallelism: capacity,
        })
        .map_err(|_| Error::Invalid)?;
        let replies = ReplyHub::try_new(capacity).map_err(|_| Error::Invalid)?;
        let mut endpoints = BTreeSet::new();
        for item in config.contracts {
            let contract =
                WireMessageType::try_new(item.name, item.version).map_err(|_| Error::Invalid)?;
            let endpoint = item.endpoint.unwrap_or_else(|| ENDPOINT.to_owned());
            if endpoints.insert(endpoint.clone()) {
                builder
                    .local(&endpoint, queue.clone())
                    .map_err(|_| Error::Invalid)?;
            }
            let deliveries = pump.clone();
            let hub = replies.clone();
            builder
                .route_contract(&contract, &endpoint)
                .map_err(|_| Error::Duplicate)?;
            let destination: Arc<str> = Arc::from(endpoint.as_str());
            builder
                .handle_contract(&endpoint, &contract, move |context| {
                    let deliveries = deliveries.clone();
                    let hub = hub.clone();
                    let destination = destination.clone();
                    async move {
                        let call = context
                            .local_data::<Arc<Call>>()
                            .ok_or(QueueError::Handler)?;
                        deliver(&context, call, &deliveries, &hub, &destination)
                            .await
                            .map_err(|error| {
                                let _ = call.failure.set(error);
                                if error == Error::Cancelled {
                                    QueueError::Cancelled
                                } else {
                                    QueueError::Handler
                                }
                            })
                    }
                })
                .map_err(|_| Error::Duplicate)?;
        }
        Ok(Self {
            bus: builder.build(),
            origin,
            replies,
            pump,
            deadline,
        })
    }

    pub async fn run(self, mut commands: mpsc::Receiver<Work>) {
        // Futures are owned here, never detached. Closing admission drains even
        // commands whose caller cancelled before the first poll.
        let mut active = FuturesUnordered::new();
        loop {
            tokio::select! {
                command = commands.recv() => match command {
                    Some(work) => active.push(Box::pin(self.execute(work))),
                    None => break,
                },
                _ = active.next(), if !active.is_empty() => {}
            }
        }
        while active.next().await.is_some() {}
    }

    async fn execute(&self, mut work: Work) {
        let id = work.id;
        let cancel = work.cancel.clone();
        let call = Arc::new(Call {
            id,
            expires: Instant::now() + self.deadline,
            reply: work.reply.take(),
            failure: OnceLock::new(),
        });
        let execution = async {
            // Routed admissions get independent context tokens. Dropping the
            // dispatch closes the delivery receiver, observable by the pump.
            tokio::select! {
                biased;
                () = cancel.cancelled() => Err(Error::Cancelled),
                result = tokio::time::timeout_at(call.expires, self.dispatch(work, call.clone())) => {
                    // timeout_at polls the inner future first. A bus timer may
                    // already have dropped one subscriber and advanced fanout.
                    match result {
                        Ok(outcome) if Instant::now() < call.expires => outcome,
                        _ => Err(call.failure.get().copied().unwrap_or(Error::Timeout)),
                    }
                }
            }
        };
        let outcome = AssertUnwindSafe(execution)
            .catch_unwind()
            .await
            .unwrap_or(Err(Error::Internal));
        self.pump.finish(id, outcome);
    }

    async fn dispatch(&self, work: Work, call: Arc<Call>) -> Result<Bytes> {
        let request = work.message.id();
        let waiter = call
            .reply
            .as_ref()
            .map(|contract| {
                let plan = self
                    .bus
                    .explain_contract(work.message.contract(), work.message.version())
                    .ok_or(Error::NoRoute)?;
                let [route] = plan.routes.as_slice() else {
                    return Err(Error::Reply);
                };
                self.replies
                    .register(request, &route.endpoint, &contract.name)
                    .map_err(|_| Error::Internal)
            })
            .transpose()?;
        let context = MessageContext::new(self.origin.clone(), work.message, Utc::now())
            .with_local_data(call.clone());
        self.bus
            .dispatch(context, !work.publish)
            .await
            .map_err(|error| match error {
                BusError::NoRoute => Error::NoRoute,
                BusError::Queue(QueueError::Cancelled) => Error::Cancelled,
                BusError::Queue(QueueError::Handler) => {
                    call.failure.get().copied().unwrap_or(Error::Handler)
                }
                _ => Error::Internal,
            })?;
        let Some(waiter) = waiter else {
            return Ok(Arc::from([]));
        };
        let response = waiter.wait(self.deadline).await.map_err(|_| Error::Reply)?;
        response
            .to_vec()
            .map(Into::into)
            .map_err(|_| Error::Internal)
    }
}

async fn deliver(
    context: &MessageContext,
    call: &Call,
    pump: &Pump,
    hub: &ReplyHub,
    endpoint: &str,
) -> Result<()> {
    let delivery = Delivery {
        endpoint,
        operation: call.id,
        envelope: context.envelope(),
        reply: call.reply.as_ref(),
    };
    let bytes = serde_json::to_vec(&delivery).map_err(|_| Error::Internal)?;
    let completion = pump
        .offer(call.id, endpoint != ENDPOINT, bytes.into(), call.expires)?
        .await
        .map_err(|_| {
            if Instant::now() >= call.expires {
                Error::Timeout
            } else {
                Error::Cancelled
            }
        })??;
    match (&call.reply, completion) {
        (None, None) => Ok(()),
        (Some(expected), Some(reply))
            if reply.contract() == expected.name && reply.version() == expected.version =>
        {
            let response = context
                .outgoing(reply, &Default::default())
                .map_err(|_| Error::Reply)?;
            if !hub
                .deliver(endpoint, response)
                .map_err(|_| Error::Internal)?
            {
                return Err(Error::Reply);
            }
            Ok(())
        }
        _ => Err(Error::Reply),
    }
}
