use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use raddle::wire::{Envelope, WireMessage};
use raddle::{Request, SubscriptionName};
use raddle_messaging::{BusError, MessageContext, RemoteInvoker};

use crate::{Observation, Receipt, ScriptError};

/// One expected request and its typed response.
pub struct ExpectedReply {
    destination: String,
    contract: &'static str,
    version: u32,
    reply: Envelope,
}

impl ExpectedReply {
    /// Scripts one reply to a request on a specific configured alias.
    pub fn new<M: Request + WireMessage>(
        destination: &str,
        reply: &M::Reply,
    ) -> Result<Self, BusError>
    where
        M::Reply: WireMessage,
    {
        SubscriptionName::try_new(destination)
            .map_err(|_| BusError::Invalid("invalid scripted request alias"))?;
        Ok(Self {
            destination: destination.to_owned(),
            contract: M::NAME,
            version: M::VERSION,
            reply: Envelope::encode(reply)?,
        })
    }
}

struct State {
    replies: VecDeque<ExpectedReply>,
    observations: Vec<Observation>,
}

/// Bounded FIFO responses for a bus's remote request route without network I/O.
/// Clones share the script; independently constructed scripts share no state.
#[derive(Clone)]
pub struct ScriptedRequests {
    state: Arc<Mutex<State>>,
}

impl ScriptedRequests {
    /// Accepts 1 to 4096 entries. Exhaustion never repeats the last reply.
    pub fn new(replies: impl IntoIterator<Item = ExpectedReply>) -> Result<Self, ScriptError> {
        let replies: VecDeque<_> = replies.into_iter().take(4097).collect();
        if replies.is_empty() || replies.len() > 4096 {
            return Err(ScriptError);
        }
        Ok(Self {
            state: Arc::new(Mutex::new(State {
                replies,
                observations: Vec::new(),
            })),
        })
    }

    /// Returns original identities and aliases of fulfilled requests, without
    /// retaining the request bodies or headers.
    pub fn receipts(&self) -> Result<Vec<Receipt>, ScriptError> {
        let state = self.state.lock().map_err(|_| ScriptError)?;
        Ok(state
            .observations
            .iter()
            .map(|item| item.receipt.clone())
            .collect())
    }

    /// Inspects fulfilled request lineage without collecting message bodies or headers.
    pub fn observations(&self) -> Result<Vec<Observation>, ScriptError> {
        Ok(self
            .state
            .lock()
            .map_err(|_| ScriptError)?
            .observations
            .clone())
    }
}

impl RemoteInvoker for ScriptedRequests {
    fn request<'a>(
        &'a self,
        destination: &'a str,
        context: &'a MessageContext,
        reply_contract: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Envelope, BusError>> + Send + 'a>> {
        Box::pin(async move {
            let mut state = self
                .state
                .lock()
                .map_err(|_| BusError::Invalid("scripted request state unavailable"))?;
            let expected = state
                .replies
                .front()
                .ok_or(BusError::Invalid("scripted request has no reply remaining"))?;
            let request = context.envelope();
            if expected.destination != destination
                || expected.contract != request.contract()
                || expected.version != request.version()
                || expected.reply.contract() != reply_contract
            {
                return Err(BusError::Invalid(
                    "request does not match the next scripted reply",
                ));
            }
            let reply = expected
                .reply
                .clone()
                .correlated(context.correlation_id(), request.id())?;
            state.replies.pop_front();
            state
                .observations
                .push(Observation::accepted(destination, request));
            Ok(reply)
        })
    }
}
