/// Current state reported by the AMQP client for an existing connection.
/// Sampling does not send traffic, inspect a queue, or test a publication.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum TransportHealth {
    /// The AMQP connection is established and no broker block is reported.
    Connected,
    /// RabbitMQ has reported a connection block, usually a resource alarm.
    Blocked,
    /// The connection is closed, lost, or recovering.
    Disconnected,
}

/// The role of a configured RabbitMQ endpoint.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EndpointDirection {
    /// A publishing route on a confirm channel.
    Sending,
}

/// Last-observed status of this endpoint handle, not a delivery guarantee.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum EndpointStatus {
    /// The necessary AMQP connection and channel are available to this handle.
    Available,
    /// The broker has blocked the publishing connection.
    Blocked,
    /// The connection or channel is unavailable, or the receive stream has ended.
    Unavailable,
}

/// Point-in-time diagnostic for one configured route or receiver.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct EndpointHealth<'a> {
    /// Configured publisher route alias.
    pub name: &'a str,
    /// Which side of the transport the snapshot describes.
    pub direction: EndpointDirection,
    /// State observed by the adapter, with no network I/O.
    pub status: EndpointStatus,
    /// In-flight limit, when reported. Publishing routes always report `None`.
    pub in_flight_limit: Option<u16>,
}

/// Local intake state, separate from publisher availability.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ReceiverState {
    /// Consumer registered on a connected channel.
    Accepting,
    /// The application explicitly paused intake for backpressure.
    TooBusy,
    /// The application explicitly stopped intake.
    Stopped,
    /// The connection, channel or delivery stream was lost.
    Unavailable,
}

/// A local snapshot of one physical queue's consumer, without a broker probe.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct ReceiverHealth<'a> {
    /// Physical queue name, including any configured prefix.
    pub name: &'a str,
    /// Observed consumer state.
    pub state: ReceiverState,
    /// Live channel's prefetch, absent while intake is inactive.
    pub in_flight_limit: Option<u16>,
    /// Deliveries returned to this caller across restarts, including redeliveries.
    /// This is activity, not a count of successful settlements.
    pub deliveries: u64,
    /// Time of the last delivery returned by `receive`, or the initial consumer
    /// registration when `deliveries` is zero. Sampling and restart do not update it.
    pub last_queue_activity_at: std::time::SystemTime,
}

impl TransportHealth {
    pub(crate) fn sample(connection: &lapin::Connection) -> Self {
        let status = connection.status();
        if !status.connected() {
            Self::Disconnected
        } else if status.blocked() {
            Self::Blocked
        } else {
            Self::Connected
        }
    }
}
