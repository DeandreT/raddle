//! Confirmed publishing, durable subscriptions, bounded replay and live tailing on Apache Pulsar.

mod connection;
mod delivery;
#[cfg(feature = "handler-replay")]
mod handler_replay;
mod native;
mod raw_json;
mod replay;
mod retry_letters;
mod tail;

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
