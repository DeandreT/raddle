use raddle::wire::{Envelope, WireMessage};
use tracing::field::Value;
use tracing::level_filters::LevelFilter;
use tracing::{Level, event};

type Projection<M> = Box<dyn for<'a> Fn(&'a M) -> &'a (dyn Value + 'a) + Send + Sync>;

/// Explicit, typed business members to log when a local handler starts.
///
/// Each selected member becomes a `message_start_audit` event with the message
/// contract, version and ID, and the member's name and value.
pub struct MessageStartAudit<M> {
    level: LevelFilter,
    members: Vec<(&'static str, Projection<M>)>,
}

impl<M: WireMessage> MessageStartAudit<M> {
    /// Sets the log level for this registration. `LevelFilter::OFF` disables it.
    pub fn new(level: impl Into<LevelFilter>) -> Self {
        Self {
            level: level.into(),
            members: Vec::new(),
        }
    }

    /// Declares one member by name and a typed projection to its value.
    pub fn member<V: Value + 'static>(
        mut self,
        name: &'static str,
        get: impl for<'a> Fn(&'a M) -> &'a V + Send + Sync + 'static,
    ) -> Self {
        self.members
            .push((name, Box::new(move |message| get(message))));
        self
    }

    pub(crate) fn record(&self, message: &M, envelope: &Envelope) {
        macro_rules! record_members {
            ($level:expr) => {
                for (name, get) in &self.members {
                    event!(
                        name: "message_start_audit",
                        $level,
                        message_contract = M::NAME,
                        message_version = M::VERSION,
                        message_id = %envelope.id(),
                        member = *name,
                        value = get(message),
                        "Starting to process message"
                    );
                }
            };
        }

        match self.level.into_level() {
            Some(Level::TRACE) => record_members!(Level::TRACE),
            Some(Level::DEBUG) => record_members!(Level::DEBUG),
            Some(Level::INFO) => record_members!(Level::INFO),
            Some(Level::WARN) => record_members!(Level::WARN),
            Some(Level::ERROR) => record_members!(Level::ERROR),
            None => {}
        }
    }
}
