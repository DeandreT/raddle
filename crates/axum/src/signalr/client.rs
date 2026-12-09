//! Configured SignalR client sessions for application messaging.

use std::future::Future;
use std::sync::Arc;
#[cfg(feature = "transport-messaging")]
use std::time::Duration;

use futures_util::future::BoxFuture;
use futures_util::{SinkExt, StreamExt};
use raddle::wire::Envelope;
#[cfg(feature = "transport-messaging")]
use raddle::wire::WireMessage;
#[cfg(feature = "transport-messaging")]
use raddle_messaging::{MessageBus, TrustedOrigin};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpStream;
#[cfg(feature = "transport-messaging")]
use tokio::time::sleep;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::{Message, Utf8Bytes, protocol::WebSocketConfig};
use tokio_tungstenite::tungstenite::{
    client::IntoClientRequest,
    http::{HeaderValue, header::AUTHORIZATION},
};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async_with_config};
use url::Url;
use uuid::Uuid;

use super::{
    DEFAULT_PUBLICATION_OPERATION, Error, IO_TIMEOUT, MAX_CLIENT_INVOCATION_BYTES, MAX_FRAME_BYTES,
    SEPARATOR, event_json, validate_source,
};
#[cfg(feature = "transport-messaging")]
use super::{KEEP_ALIVE, RECEIVE_COALESCED_MESSAGES, ingress::Receiver, publication_operation};

const MAX_NEGOTIATE_BYTES: usize = 8192;
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type TokenProvider =
    dyn Fn() -> BoxFuture<'static, Result<Option<String>, AccessTokenError>> + Send + Sync;

/// The application could not supply a usable access token.
/// Carries no credential or provider diagnostic.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("SignalR access token unavailable or invalid")]
pub struct AccessTokenError;

/// Failures at the configured endpoint. Errors after sending an invocation
/// do not tell the application whether the remote side acted on the message.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ClientError {
    /// The endpoint must be an absolute HTTP(S) hub URL without userinfo, query or fragment.
    #[error("invalid SignalR client endpoint URL")]
    InvalidUrl,
    /// Configured bearer tokens require HTTPS or a literal loopback HTTP endpoint.
    #[error("SignalR access token provider requires HTTPS outside loopback")]
    InsecureTokenEndpoint,
    /// The provider failed or returned an invalid bearer token.
    #[error(transparent)]
    AccessToken(#[from] AccessTokenError),
    /// The envelope or event source cannot be represented by this SignalR profile.
    #[error(transparent)]
    Envelope(#[from] Error),
    /// The HTTP client or WebSocket connection failed.
    #[error("SignalR client connection failed")]
    Connection,
    /// The request failed or the response did not offer negotiation v1 and WebSockets/Text.
    #[error("SignalR negotiation failed")]
    Negotiation,
    /// An invalid or unsupported hub handshake or hub record was received.
    #[error("invalid SignalR hub protocol response")]
    Protocol,
    /// No usable connected socket remains.
    #[error("SignalR connection is closed")]
    Closed,
    /// The application did not register a client receiver.
    #[cfg(feature = "transport-messaging")]
    #[error("SignalR client receive is disabled")]
    ReceiveDisabled,
    /// The hub returned a completion error for this invocation.
    #[error("the SignalR hub rejected the invocation")]
    HubRejected,
    /// Startup, publish completion or shutdown exceeded its I/O deadline.
    #[error("SignalR client I/O timed out")]
    TimedOut,
}

/// One remote hub endpoint chosen by application configuration.
#[derive(Clone)]
pub struct ClientEndpoint {
    url: Url,
    source: Arc<str>,
    http: reqwest::Client,
    token_provider: Option<Arc<TokenProvider>>,
    #[cfg(feature = "transport-messaging")]
    receive_operation: Arc<str>,
    #[cfg(feature = "transport-messaging")]
    automatic_reconnect: bool,
}

impl ClientEndpoint {
    /// Configures the exact hub URL and a stable local CloudEvents source.
    /// Redirects and ambient proxies do not change the configured destination.
    /// The client sends no credentials unless an access token provider is set.
    pub fn new(url: &str, source: impl Into<Arc<str>>) -> Result<Self, ClientError> {
        let source = source.into();
        validate_source(&source)?;
        let url = Url::parse(url).map_err(|_| ClientError::InvalidUrl)?;
        if !matches!(url.scheme(), "http" | "https")
            || !url.has_host()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(ClientError::InvalidUrl);
        }
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .build()
            .map_err(|_| ClientError::Connection)?;
        Ok(Self {
            url,
            source,
            http,
            token_provider: None,
            #[cfg(feature = "transport-messaging")]
            receive_operation: DEFAULT_PUBLICATION_OPERATION.into(),
            #[cfg(feature = "transport-messaging")]
            automatic_reconnect: false,
        })
    }

    /// Selects the server-to-client operation for [`Self::connect_with_ingress`].
    /// A custom name matches exactly; the default `ReceiveMessage` retains
    /// case-insensitive matching. Outbound `publish` still uses `ReceiveMessage`.
    /// See [`super::Hub::with_publication_operation`] for supported names.
    #[cfg(feature = "transport-messaging")]
    pub fn with_receive_operation(mut self, operation: &str) -> Result<Self, ClientError> {
        self.receive_operation = publication_operation(operation)?;
        Ok(self)
    }

    /// Supplies an application-owned callback for this endpoint. The client
    /// calls it before each negotiation request and each WebSocket upgrade,
    /// including during reconnect. `Ok(None)` sends no authorization header.
    /// A supplied token goes only in the `Authorization` header of those
    /// requests; the client does not follow redirects or send tokens in URLs.
    /// HTTPS is required except on literal HTTP loopback addresses.
    pub fn with_access_token_provider<F, Fut>(mut self, provider: F) -> Result<Self, ClientError>
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Option<String>, AccessTokenError>> + Send + 'static,
    {
        if self.url.scheme() != "https"
            && !matches!(
                self.url.host(),
                Some(url::Host::Ipv4(address)) if address.is_loopback()
            )
            && !matches!(
                self.url.host(),
                Some(url::Host::Ipv6(address)) if address.is_loopback()
            )
        {
            return Err(ClientError::InsecureTokenEndpoint);
        }
        self.token_provider = Some(Arc::new(move || Box::pin(provider())));
        Ok(self)
    }

    /// Lets a registered client's [`Client::receive`] recover after an
    /// established connection drops. It negotiates a new connection at the
    /// configured URL, with delays of 0, 2, 10 and 30 seconds between attempts.
    /// Initial startup still makes one attempt, and recovery never resends an
    /// invocation. A hub close without `allowReconnect` stops recovery.
    #[cfg(feature = "transport-messaging")]
    #[must_use]
    pub fn with_automatic_reconnect(mut self) -> Self {
        self.automatic_reconnect = true;
        self
    }

    /// Starts the connection with HTTP negotiation v1, WebSocket text and the
    /// JSON Hub Protocol v1 handshake. The caller owns the connected session.
    pub async fn connect(&self) -> Result<Client, ClientError> {
        Ok(Client {
            connection: Some(self.open_with_deadline().await?),
            endpoint: self.clone(),
            #[cfg(feature = "transport-messaging")]
            receiver: None,
            #[cfg(feature = "transport-messaging")]
            reconnect_pending: false,
        })
    }

    /// Connects with the configured receive operation enabled for one contract
    /// routed by `bus`. The operation defaults to `ReceiveMessage`.
    /// Supply the application's trusted origin for this hub. A remote event
    /// cannot choose its receiver, tenant, or origin.
    #[cfg(feature = "transport-messaging")]
    pub async fn connect_with_ingress<M: WireMessage>(
        &self,
        bus: MessageBus,
        origin: TrustedOrigin,
    ) -> Result<Client, ClientError> {
        let mut client = self.connect().await?;
        client.receiver = Some(Receiver::for_contract::<M>(bus, origin));
        Ok(client)
    }

    async fn open_with_deadline(&self) -> Result<Connection, ClientError> {
        timeout(IO_TIMEOUT, self.open())
            .await
            .map_err(|_| ClientError::TimedOut)?
    }

    async fn authorization(&self) -> Result<Option<HeaderValue>, AccessTokenError> {
        let Some(provider) = &self.token_provider else {
            return Ok(None);
        };
        let Some(token) = provider().await? else {
            return Ok(None);
        };
        let value = token.trim_end_matches('=');
        if value.is_empty()
            || !value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-._~+/".contains(&byte))
        {
            return Err(AccessTokenError);
        }
        let mut header =
            HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| AccessTokenError)?;
        header.set_sensitive(true);
        Ok(Some(header))
    }

    async fn open(&self) -> Result<Connection, ClientError> {
        let mut url = self.url.clone();
        url.path_segments_mut()
            .map_err(|_| ClientError::InvalidUrl)?
            .pop_if_empty()
            .push("negotiate");
        url.query_pairs_mut().append_pair("negotiateVersion", "1");
        let mut request = self.http.post(url);
        if let Some(header) = self.authorization().await? {
            request = request.header(AUTHORIZATION, header);
        }
        let mut response = request.send().await.map_err(|_| ClientError::Negotiation)?;
        if response.status() != reqwest::StatusCode::OK {
            return Err(ClientError::Negotiation);
        }
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| ClientError::Negotiation)?
        {
            if chunk.len() > MAX_NEGOTIATE_BYTES - body.len() {
                return Err(ClientError::Negotiation);
            }
            body.extend_from_slice(&chunk);
        }
        let response: Negotiated =
            serde_json::from_slice(&body).map_err(|_| ClientError::Negotiation)?;
        if response.negotiate_version != 1
            || response.connection_token.is_empty()
            || response.connection_id.is_empty()
            || response.error.is_some()
            || response.url.is_some()
            || response.use_stateful_reconnect
            || !response.available_transports.iter().any(|offer| {
                offer.transport == "WebSockets"
                    && offer.transfer_formats.iter().any(|format| format == "Text")
            })
        {
            return Err(ClientError::Negotiation);
        }

        let mut url = self.url.clone();
        let scheme = if url.scheme() == "https" { "wss" } else { "ws" };
        url.set_scheme(scheme)
            .map_err(|_| ClientError::InvalidUrl)?;
        url.query_pairs_mut()
            .append_pair("id", &response.connection_token);
        let mut request = url
            .as_str()
            .into_client_request()
            .map_err(|_| ClientError::Connection)?;
        if let Some(header) = self.authorization().await? {
            request.headers_mut().insert(AUTHORIZATION, header);
        }
        let config = WebSocketConfig::default()
            .max_message_size(Some(MAX_FRAME_BYTES))
            .max_frame_size(Some(MAX_FRAME_BYTES))
            .max_write_buffer_size(MAX_FRAME_BYTES * 2);
        let (socket, _) = connect_async_with_config(request, Some(config), false)
            .await
            .map_err(|_| ClientError::Connection)?;
        let mut connection = Connection::new(socket);
        connection
            .send_text("{\"protocol\":\"json\",\"version\":1}\x1e".into())
            .await?;
        let handshake = connection.next_record().await?;
        if !handshake.is_object()
            || handshake.get("type").is_some()
            || handshake.get("error").is_some()
        {
            return Err(ClientError::Protocol);
        }
        Ok(connection)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Negotiated {
    negotiate_version: u32,
    connection_id: String,
    connection_token: String,
    available_transports: Vec<Offer>,
    error: Option<String>,
    url: Option<String>,
    #[serde(default)]
    use_stateful_reconnect: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Offer {
    transport: String,
    transfer_formats: Vec<String>,
}

/// A caller-driven connection. Drive `receive` for inbound delivery between
/// sends when a receiver is configured. Automatic recovery is opt-in.
pub struct Client {
    endpoint: ClientEndpoint,
    connection: Option<Connection>,
    #[cfg(feature = "transport-messaging")]
    receiver: Option<Receiver>,
    #[cfg(feature = "transport-messaging")]
    reconnect_pending: bool,
}

enum SessionError {
    Client(ClientError),
    HubClose {
        #[cfg(feature = "transport-messaging")]
        allow_reconnect: bool,
    },
}

impl SessionError {
    fn hub_close(message: &Value) -> Self {
        #[cfg(not(feature = "transport-messaging"))]
        let _ = message;
        Self::HubClose {
            #[cfg(feature = "transport-messaging")]
            allow_reconnect: message["allowReconnect"].as_bool() == Some(true),
        }
    }

    fn into_client_error(self) -> ClientError {
        match self {
            Self::Client(error) => error,
            Self::HubClose { .. } => ClientError::Closed,
        }
    }

    #[cfg(feature = "transport-messaging")]
    fn permits_reconnect(&self) -> bool {
        matches!(
            self,
            Self::Client(ClientError::Closed | ClientError::Connection | ClientError::TimedOut)
                | Self::HubClose {
                    allow_reconnect: true
                }
        )
    }
}

impl From<ClientError> for SessionError {
    fn from(error: ClientError) -> Self {
        Self::Client(error)
    }
}

impl Client {
    /// Publishes an ordinary native v1 envelope as `ReceiveMessage(string)`.
    /// The encoded record must fit within [`MAX_CLIENT_INVOCATION_BYTES`].
    /// Success means the peer returned a matching void SignalR completion.
    /// It does not acknowledge remote handler success or durable custody.
    /// A configured receiver dispatches inbound publications while waiting.
    /// An interrupted send discards the connection; it is never retried here.
    /// With a registered receiver and reconnect enabled, `receive` can recover
    /// from a connection loss reported by this call.
    pub async fn publish(&mut self, envelope: &Envelope) -> Result<(), ClientError> {
        let invocation_id = Uuid::new_v4().to_string();
        let mut frame = json!({
            "type": 1,
            "invocationId": invocation_id,
            "target": DEFAULT_PUBLICATION_OPERATION,
            "arguments": [event_json(&self.endpoint.source, envelope)?],
        })
        .to_string();
        frame.push(SEPARATOR);
        if frame.len() > MAX_CLIENT_INVOCATION_BYTES {
            return Err(Error::FrameTooLarge.into());
        }

        // Hold ownership inside this call so cancellation cannot leave a
        // possibly sent invocation on a reusable connection.
        let mut connection = self.connection.take().ok_or(ClientError::Closed)?;
        let result = timeout(IO_TIMEOUT, async {
            connection.send_text(frame.into()).await?;
            self.await_completion(&mut connection, &invocation_id).await
        })
        .await
        .unwrap_or(Err(ClientError::TimedOut.into()));
        if matches!(
            result,
            Ok(()) | Err(SessionError::Client(ClientError::HubRejected))
        ) {
            self.connection = Some(connection);
        }
        #[cfg(feature = "transport-messaging")]
        if let Err(error) = &result {
            self.reconnect_pending = self.can_reconnect(error);
        }
        result.map_err(SessionError::into_client_error)
    }

    /// Waits for a hub publication accepted by the configured bus. A coalesced
    /// invocation dispatches all its individual publications in wire order
    /// before returning. Invalid or unregistered events are ignored. No reply
    /// goes to the hub.
    /// With reconnect enabled, this call also drives recovery after a
    /// connection loss. Cancelling the call closes the socket and stops any
    /// recovery it was driving. No background retry task is spawned.
    #[cfg(feature = "transport-messaging")]
    pub async fn receive(&mut self) -> Result<(), ClientError> {
        if self.receiver.is_none() {
            return Err(ClientError::ReceiveDisabled);
        }
        let mut connection = match self.connection.take() {
            Some(connection) => connection,
            None if std::mem::take(&mut self.reconnect_pending) => self.reconnect().await?,
            None => return Err(ClientError::Closed),
        };
        loop {
            match self.receive_publication(&mut connection).await {
                Ok(()) => {
                    self.connection = Some(connection);
                    return Ok(());
                }
                Err(error) if self.can_reconnect(&error) => {
                    drop(connection);
                    connection = self.reconnect().await?;
                }
                Err(error) => return Err(error.into_client_error()),
            }
        }
    }

    #[cfg(feature = "transport-messaging")]
    fn can_reconnect(&self, error: &SessionError) -> bool {
        self.endpoint.automatic_reconnect && self.receiver.is_some() && error.permits_reconnect()
    }

    #[cfg(feature = "transport-messaging")]
    async fn reconnect(&self) -> Result<Connection, ClientError> {
        let mut failure = ClientError::Closed;
        for seconds in [0, 2, 10, 30] {
            if seconds != 0 {
                sleep(Duration::from_secs(seconds)).await;
            }
            match self.endpoint.open_with_deadline().await {
                Ok(connection) => return Ok(connection),
                Err(error) => failure = error,
            }
        }
        Err(failure)
    }

    #[cfg(feature = "transport-messaging")]
    async fn receive_publication(&self, connection: &mut Connection) -> Result<(), SessionError> {
        loop {
            let keep_alive_at = connection.keep_alive_at;
            let message = tokio::select! {
                record = connection.next_record() => record?,
                () = tokio::time::sleep_until(keep_alive_at) => {
                    timeout(IO_TIMEOUT, connection.send_text("{\"type\":6}\x1e".into()))
                        .await
                        .map_err(|_| ClientError::TimedOut)??;
                    continue;
                }
            };
            match message["type"].as_u64() {
                Some(1) if self.dispatch_publication(&message).await => return Ok(()),
                Some(1 | 3 | 6) => {}
                Some(7) => return Err(SessionError::hub_close(&message)),
                _ => return Err(ClientError::Protocol.into()),
            }
        }
    }

    /// Sends a WebSocket close frame and releases the connection.
    pub async fn close(mut self) -> Result<(), ClientError> {
        if let Some(mut connection) = self.connection.take() {
            timeout(IO_TIMEOUT, connection.socket.close(None))
                .await
                .map_err(|_| ClientError::TimedOut)?
                .map_err(|_| ClientError::Connection)?;
        }
        Ok(())
    }

    async fn await_completion(
        &self,
        connection: &mut Connection,
        id: &str,
    ) -> Result<(), SessionError> {
        loop {
            let message = connection.next_record().await?;
            match message["type"].as_u64() {
                Some(3) if message["invocationId"].as_str() == Some(id) => {
                    if message.get("error").and_then(Value::as_str).is_some() {
                        return Err(ClientError::HubRejected.into());
                    }
                    if message.get("result").is_some() || message.get("error").is_some() {
                        return Err(ClientError::Protocol.into());
                    }
                    return Ok(());
                }
                Some(7) => return Err(SessionError::hub_close(&message)),
                Some(1) => {
                    #[cfg(feature = "transport-messaging")]
                    self.dispatch_publication(&message).await;
                }
                Some(3 | 6) => {}
                _ => return Err(ClientError::Protocol.into()),
            }
        }
    }

    #[cfg(feature = "transport-messaging")]
    async fn dispatch_publication(&self, message: &Value) -> bool {
        let Some(receiver) = &self.receiver else {
            return false;
        };
        // Outbound publications do not ask for a client result.
        if message.get("invocationId").is_some() {
            return false;
        }
        let (Some(target), Some([Value::String(payload)])) = (
            message["target"].as_str(),
            message["arguments"].as_array().map(Vec::as_slice),
        ) else {
            return false;
        };
        let matches = target == self.endpoint.receive_operation.as_ref()
            || (self.endpoint.receive_operation.as_ref() == DEFAULT_PUBLICATION_OPERATION
                && target.eq_ignore_ascii_case(DEFAULT_PUBLICATION_OPERATION));
        if matches {
            return receiver.dispatch(payload, None).await;
        }
        if !target.eq_ignore_ascii_case(RECEIVE_COALESCED_MESSAGES) {
            return false;
        }
        let Ok(batch) = serde_json::from_str::<Coalesced>(payload) else {
            return false;
        };
        let mut accepted = false;
        for item in batch.items {
            accepted |= receiver.dispatch(&item, None).await;
        }
        accepted
    }
}

#[cfg(feature = "transport-messaging")]
#[derive(Deserialize)]
struct Coalesced {
    items: Vec<String>,
}

struct Connection {
    socket: Socket,
    text: Utf8Bytes,
    offset: usize,
    #[cfg(feature = "transport-messaging")]
    keep_alive_at: tokio::time::Instant,
}

impl Connection {
    fn new(socket: Socket) -> Self {
        Self {
            socket,
            text: Utf8Bytes::default(),
            offset: 0,
            #[cfg(feature = "transport-messaging")]
            keep_alive_at: tokio::time::Instant::now() + KEEP_ALIVE,
        }
    }

    async fn next_record(&mut self) -> Result<Value, ClientError> {
        if self.offset == self.text.len() {
            self.text = read_text(&mut self.socket).await?;
            self.offset = 0;
            if !self.text.ends_with(SEPARATOR) {
                return Err(ClientError::Protocol);
            }
        }
        // Later records in the same frame belong to the connection, even if
        // the first is a handshake response or completes a pending invoke.
        let (record, _) = self.text[self.offset..]
            .split_once(SEPARATOR)
            .ok_or(ClientError::Protocol)?;
        self.offset += record.len() + SEPARATOR.len_utf8();
        serde_json::from_str(record).map_err(|_| ClientError::Protocol)
    }

    async fn send_text(&mut self, text: Utf8Bytes) -> Result<(), ClientError> {
        self.socket
            .send(Message::Text(text))
            .await
            .map_err(|_| ClientError::Connection)?;
        #[cfg(feature = "transport-messaging")]
        {
            self.keep_alive_at = tokio::time::Instant::now() + KEEP_ALIVE;
        }
        Ok(())
    }
}

async fn read_text(socket: &mut Socket) -> Result<Utf8Bytes, ClientError> {
    loop {
        match socket.next().await {
            Some(Ok(Message::Text(text))) => return Ok(text),
            Some(Ok(Message::Ping(_))) => {
                socket.flush().await.map_err(|_| ClientError::Connection)?
            }
            Some(Ok(Message::Pong(_))) => {}
            Some(Ok(Message::Close(_))) | None => return Err(ClientError::Closed),
            Some(Err(_)) => return Err(ClientError::Connection),
            _ => return Err(ClientError::Protocol),
        }
    }
}
