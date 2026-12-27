//! Confirmed publishing, durable subscriptions, bounded replay and live tailing on Apache Pulsar.

mod clients;
mod connection;
mod delivery;
#[cfg(feature = "handler-replay")]
mod handler_replay;
mod native;
mod raw_json;
mod replay;
mod retry_letters;
mod tail;
#[cfg(feature = "hosted-tail")]
mod tail_policy;
#[cfg(feature = "wolverine-interop")]
pub mod wolverine;

pub use clients::Clients;
pub use connection::{
    Connection, DeadLetterPolicy, Error, InitialPosition, Publisher, RetrySubscription, Topic,
};
pub use delivery::{HeldMessage, Receiver};
#[cfg(feature = "handler-replay")]
pub use handler_replay::{HandlerReplayError, HandlerReplayReport};
pub use native::NativeDelivery;
pub use pulsar::message::proto::{Schema as NativeSchema, schema::Type as NativeSchemaType};
pub use raw_json::RawJson;
pub use replay::{Replay, ReplayBound, ReplayMessage, ReplayMessageId, ReplayRange};
pub use retry_letters::{Failure, RetryDelivery, RetryHandoff, RetryLetters, RetryReceiver};
#[cfg(feature = "handler-tail")]
pub use tail::TailHandlerError;
pub use tail::{Tail, TailMessage};
#[cfg(feature = "hosted-tail")]
pub use tail_policy::{DurableTailPolicy, TailPolicies, TailPolicyError};
