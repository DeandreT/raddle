//! Application-owned MQTT AUTH exchanges. Packet codecs do not log credentials.

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

use bytes::BytesMut;
use mercurio_core::{
    error::Error as CodecError,
    properties::{AuthenticationData, AuthenticationMethod, MaximumPacketSize, ReceiveMaximum},
    protocol::ProtocolVersion,
    qos::QoS as NativeQos,
    reason::ReasonCode,
};
use mercurio_packets::{
    ControlPacket,
    auth::{AuthPacket, AuthProperties},
    connect::{ConnectPacket, ConnectPayload, ConnectProperties},
    disconnect::DisconnectPacket,
    puback::PubAckPacket,
    publish::PublishPacket,
    subscribe::{SubscribePacket, SubscribePayload, SubscriptionOptions},
};
use raddle::wire::Envelope;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{Instant, timeout_at};
use uuid::Uuid;

use crate::{Bounds, Error, QoS, Source, validate_topic};

/// Authority for the configured MQTT 5 method. Do not log challenge or response data.
pub trait Authenticator: Send + 'static {
    /// Starts an initial or continued AUTH exchange.
    fn start(&mut self) -> Result<Option<Vec<u8>>, Error>;
    /// Responds to the broker's authentication data.
    fn respond(&mut self, challenge: Option<&[u8]>) -> Result<Option<Vec<u8>>, Error>;
    /// Verifies the broker's final method-specific data.
    fn finish(&mut self, data: Option<&[u8]>) -> Result<(), Error>;
}

trait Socket: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Socket for T {}

/// An explicitly authenticated subscription socket with caller-owned I/O.
///
/// This opt-in profile receives QoS 0 or manually acknowledged QoS 1. It
/// requests no persistent session or MQTT keepalive; a broker that requires a
/// nonzero keepalive is refused. It never follows redirects or reconnects.
pub struct AuthenticatedSession {
    socket: Box<dyn Socket>,
    authority: Box<dyn Authenticator>,
    method: String,
    owner: Uuid,
    source: Source,
    bounds: Bounds,
    input: BytesMut,
    incoming: VecDeque<PublishPacket>,
    pending: HashSet<u16>,
    next_packet: u16,
    usable: bool,
}

/// The original application envelope, tagged with its socket's receipt ownership.
pub struct AuthenticatedDelivery {
    owner: Uuid,
    packet: Option<u16>,
    envelope: Envelope,
    source: Source,
}

impl AuthenticatedDelivery {
    /// The validated application envelope from the original publication.
    pub fn envelope(&self) -> &Envelope {
        &self.envelope
    }

    /// Trusted listener source from configuration, not packet metadata.
    pub fn source(&self) -> &Source {
        &self.source
    }
}

impl AuthenticatedSession {
    /// Completes CONNECT and any initial AUTH challenges on a trusted endpoint.
    /// Accepts TLS (`mqtts`) or numeric loopback TCP (`mqtt`). The URL never
    /// supplies credentials; the authority supplies them for this exchange.
    pub async fn connect(
        endpoint: &str,
        client_id: &str,
        method: &str,
        source: Source,
        bounds: Bounds,
        authenticator: impl Authenticator,
    ) -> Result<Self, Error> {
        let bounds = bounds.validate()?;
        source.validate()?;
        if client_id.is_empty()
            || client_id.len() > 128
            || client_id.contains('\0')
            || method.is_empty()
            || method.len() > 128
            || !method.bytes().all(|byte| byte.is_ascii_graphic())
        {
            return Err(Error::Invalid("client identity or authentication method"));
        }
        let deadline = Instant::now() + bounds.timeout;
        let socket = timeout_at(deadline, open_socket(endpoint))
            .await
            .map_err(|_| Error::Uncertain)??;
        let mut session = Self {
            socket,
            authority: Box::new(authenticator),
            method: method.into(),
            owner: Uuid::new_v4(),
            source,
            bounds,
            input: BytesMut::new(),
            incoming: VecDeque::new(),
            pending: HashSet::new(),
            next_packet: 0,
            usable: false,
        };
        let data = session.authority.start().map_err(|_| Error::Refused)?;
        session
            .write(
                ControlPacket::Connect(ConnectPacket {
                    protocol_version: ProtocolVersion::V5,
                    clean_start: true,
                    keepalive: 0,
                    properties: Some(ConnectProperties {
                        receive_maximum: Some(ReceiveMaximum::new(bounds.prefetch)),
                        maximum_packet_size: Some(MaximumPacketSize::new(session.packet_limit())),
                        authentication_method: Some(AuthenticationMethod::new(method.into())),
                        authentication_data: auth_data(data)?,
                        ..ConnectProperties::default()
                    }),
                    payload: ConnectPayload {
                        client_id: client_id.into(),
                        ..ConnectPayload::default()
                    },
                }),
                deadline,
            )
            .await?;
        session.authenticate(true, deadline).await?;
        session.usable = true;
        Ok(session)
    }

    /// Changes credentials through MQTT AUTH on this socket, without resubscribing.
    /// Delivery receipts stay owned by this connection on success.
    pub async fn refresh(&mut self) -> Result<(), Error> {
        self.ready()?;
        self.usable = false;
        let deadline = Instant::now() + self.bounds.timeout;
        let data = self.authority.start().map_err(|_| Error::Refused)?;
        self.write_auth(ReasonCode::ReAuthenticate, data, deadline)
            .await?;
        self.authenticate(false, deadline).await?;
        self.usable = true;
        Ok(())
    }

    async fn authenticate(&mut self, initial: bool, deadline: Instant) -> Result<(), Error> {
        loop {
            match self.read(deadline).await? {
                ControlPacket::Auth(auth) => {
                    let properties = auth.properties;
                    self.check_method(properties.auth_method.as_ref())?;
                    let data = properties
                        .auth_data
                        .as_ref()
                        .map(|data| data.value.as_ref());
                    match auth.reason {
                        ReasonCode::ContinueAuthentication => {
                            let reply = self.authority.respond(data).map_err(|_| Error::Refused)?;
                            self.write_auth(ReasonCode::ContinueAuthentication, reply, deadline)
                                .await?;
                        }
                        ReasonCode::Success if !initial => {
                            return self.authority.finish(data).map_err(|_| Error::Refused);
                        }
                        _ => return Err(Error::Refused),
                    }
                }
                ControlPacket::ConnAck(ack) if initial => {
                    if ack.reason_code != ReasonCode::Success {
                        return Err(Error::Refused);
                    }
                    let properties = ack.properties.unwrap_or_default();
                    self.check_method(properties.authentication_method.as_ref())?;
                    if ack.flags.session_present
                        || properties
                            .server_keepalive
                            .is_some_and(|keepalive| keepalive.value != 0)
                    {
                        return Err(Error::Unsupported);
                    }
                    let data = properties
                        .authentication_data
                        .as_ref()
                        .map(|data| data.value.as_ref());
                    return self.authority.finish(data).map_err(|_| Error::Refused);
                }
                ControlPacket::Publish(publish) if !initial => self.queue(publish)?,
                _ => return Err(Error::Uncertain),
            }
        }
    }

    fn check_method(&self, method: Option<&AuthenticationMethod>) -> Result<(), Error> {
        if !method.is_some_and(|method| method.value == self.method) {
            return Err(Error::Refused);
        }
        Ok(())
    }

    async fn write_auth(
        &mut self,
        reason: ReasonCode,
        data: Option<Vec<u8>>,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.write(
            ControlPacket::Auth(AuthPacket {
                reason,
                properties: AuthProperties {
                    auth_method: Some(AuthenticationMethod::new(self.method.clone())),
                    auth_data: auth_data(data)?,
                    ..AuthProperties::default()
                },
            }),
            deadline,
        )
        .await
    }

    /// Registers one application-configured filter and awaits the broker's SUBACK.
    pub async fn subscribe(&mut self, filter: &str, qos: QoS) -> Result<(), Error> {
        self.ready()?;
        validate_topic(filter, true)?;
        let qos = match qos {
            QoS::AtMostOnce => NativeQos::AtMostOnce,
            QoS::AtLeastOnce => NativeQos::AtLeastOnce,
            QoS::ExactlyOnce => return Err(Error::Unsupported),
        };
        self.usable = false;
        self.next_packet = self.next_packet.checked_add(1).unwrap_or(1);
        let id = self.next_packet;
        let deadline = Instant::now() + self.bounds.timeout;
        self.write(
            ControlPacket::Subscribe(SubscribePacket {
                packet_id: id,
                properties: None,
                payload: vec![SubscribePayload {
                    topic_filter: filter.into(),
                    subs_opt: SubscriptionOptions {
                        qos,
                        ..SubscriptionOptions::default()
                    },
                }],
            }),
            deadline,
        )
        .await?;
        loop {
            match self.read(deadline).await? {
                ControlPacket::SubAck(ack) if ack.packet_id == id && ack.payload.len() == 1 => {
                    self.usable = true;
                    return if ack.payload[0].reason_code.is_success() {
                        Ok(())
                    } else {
                        Err(Error::Refused)
                    };
                }
                ControlPacket::Publish(publish) => self.queue(publish)?,
                _ => return Err(Error::Uncertain),
            }
        }
    }

    /// Receives a validated original without settling it.
    pub async fn receive(&mut self) -> Result<AuthenticatedDelivery, Error> {
        self.ready()?;
        let deadline = Instant::now() + self.bounds.timeout;
        while self.incoming.is_empty() {
            match self.read(deadline).await? {
                ControlPacket::Publish(publish) => self.queue(publish)?,
                _ => {
                    self.usable = false;
                    return Err(Error::Uncertain);
                }
            }
        }
        let publish = self.incoming.pop_front().ok_or(Error::Uncertain)?;
        let envelope = Envelope::from_slice(
            publish.payload.as_deref().unwrap_or_default(),
            self.bounds.envelope,
        )
        .map_err(|_| Error::Invalid("envelope"))?;
        Ok(AuthenticatedDelivery {
            owner: self.owner,
            packet: publish.packet_id,
            envelope,
            source: self.source.clone(),
        })
    }

    /// Writes PUBACK for a QoS 1 original owned by this socket.
    /// Success records submission, not a broker confirmation of PUBACK.
    pub async fn complete(&mut self, delivery: AuthenticatedDelivery) -> Result<(), Error> {
        self.ready()?;
        if delivery.owner != self.owner {
            return Err(Error::Lost);
        }
        let Some(packet_id) = delivery.packet else {
            return Ok(());
        };
        if !self.pending.contains(&packet_id) {
            return Err(Error::Lost);
        }
        self.usable = false;
        self.write(
            ControlPacket::PubAck(PubAckPacket {
                packet_id,
                reason: ReasonCode::Success,
                properties: None,
            }),
            Instant::now() + self.bounds.timeout,
        )
        .await?;
        self.pending.remove(&packet_id);
        self.usable = true;
        Ok(())
    }

    /// Writes DISCONNECT before releasing the socket.
    pub async fn close(mut self) -> Result<(), Error> {
        self.ready()?;
        self.write(
            ControlPacket::Disconnect(DisconnectPacket {
                reason: ReasonCode::NormalDisconnection,
                properties: None,
            }),
            Instant::now() + self.bounds.timeout,
        )
        .await
    }

    fn ready(&self) -> Result<(), Error> {
        if self.usable {
            Ok(())
        } else {
            Err(Error::Unresolved)
        }
    }

    fn queue(&mut self, publish: PublishPacket) -> Result<(), Error> {
        if let Some(id) = publish.packet_id
            && publish.dup
            && self.pending.contains(&id)
        {
            return Ok(());
        }
        if publish.qos_level == NativeQos::ExactlyOnce
            || self.incoming.len() >= usize::from(self.bounds.prefetch)
            || publish.packet_id.is_some_and(|id| {
                self.pending.len() >= usize::from(self.bounds.prefetch) || !self.pending.insert(id)
            })
        {
            self.usable = false;
            return Err(Error::Uncertain);
        }
        self.incoming.push_back(publish);
        Ok(())
    }

    fn packet_limit(&self) -> u32 {
        (self.bounds.envelope.max_bytes + 131_072) as u32
    }

    async fn read(&mut self, deadline: Instant) -> Result<ControlPacket, Error> {
        let limit = self.packet_limit() as usize;
        let result = timeout_at(deadline, async {
            loop {
                match ControlPacket::frame_len(&self.input) {
                    Ok(length) if length > limit => return Err(Error::Invalid("packet size")),
                    Ok(length) if self.input.len() >= length => {
                        return ControlPacket::parse(&mut self.input, ProtocolVersion::V5)
                            .map_err(|_| Error::Invalid("MQTT packet"));
                    }
                    Ok(_) | Err(CodecError::PacketIncomplete) => {}
                    Err(_) => return Err(Error::Invalid("MQTT frame")),
                }
                let mut chunk = [0; 4096];
                let received = self
                    .socket
                    .read(&mut chunk)
                    .await
                    .map_err(|_| Error::Uncertain)?;
                if received == 0 {
                    return Err(Error::Uncertain);
                }
                self.input.extend_from_slice(&chunk[..received]);
            }
        })
        .await;
        match result {
            Ok(Ok(ControlPacket::Disconnect(packet))) => {
                self.usable = false;
                Err(
                    if matches!(
                        packet.reason,
                        ReasonCode::NotAuthorized | ReasonCode::BadAuthenticationMethod
                    ) {
                        Error::Refused
                    } else {
                        Error::Uncertain
                    },
                )
            }
            Ok(Ok(packet)) => Ok(packet),
            Ok(Err(error)) => {
                self.usable = false;
                Err(error)
            }
            Err(_) => Err(Error::Uncertain),
        }
    }

    async fn write(&mut self, packet: ControlPacket, deadline: Instant) -> Result<(), Error> {
        let mut frame = BytesMut::new();
        packet
            .encode(&mut frame, ProtocolVersion::V5)
            .map_err(|_| Error::Invalid("MQTT packet"))?;
        timeout_at(deadline, async {
            self.socket.write_all(&frame).await?;
            self.socket.flush().await
        })
        .await
        .map_err(|_| Error::Uncertain)?
        .map_err(|_| Error::Uncertain)
    }
}

fn auth_data(data: Option<Vec<u8>>) -> Result<Option<AuthenticationData>, Error> {
    if data
        .as_ref()
        .is_some_and(|data| data.len() > usize::from(u16::MAX))
    {
        return Err(Error::Invalid("authentication data size"));
    }
    Ok(data.map(|data| AuthenticationData::new(data.into())))
}

async fn open_socket(endpoint: &str) -> Result<Box<dyn Socket>, Error> {
    let url = url::Url::parse(endpoint).map_err(|_| Error::Invalid("endpoint"))?;
    let host = url
        .host_str()
        .ok_or(Error::Invalid("endpoint"))?
        .trim_matches(['[', ']']);
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || !matches!(url.path(), "" | "/")
    {
        return Err(Error::Invalid("endpoint"));
    }
    let port = match url.scheme() {
        "mqtts" => 8883,
        "mqtt"
            if host
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback()) =>
        {
            1883
        }
        _ => return Err(Error::Invalid("TLS required outside numeric loopback")),
    };
    let socket = TcpStream::connect((host, url.port().unwrap_or(port)))
        .await
        .map_err(|_| Error::Uncertain)?;
    if url.scheme() == "mqtt" {
        return Ok(Box::new(socket));
    }
    let mut roots = rustls::RootCertStore::empty();
    let certs = rustls_native_certs::load_native_certs();
    roots.add_parsable_certificates(certs.certs);
    if roots.is_empty() {
        return Err(Error::Uncertain);
    }
    let config = rustls::ClientConfig::builder_with_provider(
        rustls::crypto::ring::default_provider().into(),
    )
    .with_safe_default_protocol_versions()
    .map_err(|_| Error::Uncertain)?
    .with_root_certificates(roots)
    .with_no_client_auth();
    let name = rustls::pki_types::ServerName::try_from(host.to_owned())
        .map_err(|_| Error::Invalid("TLS server name"))?;
    let socket = tokio_rustls::TlsConnector::from(Arc::new(config))
        .connect(name, socket)
        .await
        .map_err(|_| Error::Uncertain)?;
    Ok(Box::new(socket))
}
