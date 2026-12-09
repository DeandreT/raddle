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
