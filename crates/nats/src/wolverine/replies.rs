use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_nats::{Message, StatusCode};
use futures_util::StreamExt;
use raddle::wire::Envelope;
use raddle_serialization::wolverine::{WolverineDecoded, WolverineMetadata};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use uuid::Uuid;

use super::WolverineNatsCodec;
use crate::{Core, Error, config, validate_subject};

/// Whether to create a system reply listener on an application-selected Core connection.
#[derive(Default)]
pub enum CoreReplyMode<'a> {
    /// Leave all reply destinations and subscriptions to the caller.
    #[default]
    Disabled,
    /// Use one private reply namespace for this requester, optionally under an ACL prefix.
    Managed {
        /// Application service name, flattened to one subject token.
        service: &'a str,
        /// Literal subject tokens before `wolverine.response`.
        prefix: Option<&'a str>,
    },
}

impl CoreReplyMode<'_> {
    fn subject(self, node: Uuid) -> Result<Option<String>, Error> {
        let Self::Managed { service, prefix } = self else {
            return Ok(None);
        };
        let mut base = String::new();
        if let Some(prefix) = prefix {
            let prefix = prefix.trim().trim_matches('.');
            validate_subject(prefix, false)?;
            if prefix.chars().any(|c| c.is_whitespace() || c.is_control()) {
                return Err(Error::Invalid("reply prefix"));
            }
            base.push_str(prefix);
            base.push('.');
        }
        base.push_str("wolverine.response.");
        let service = if service.is_empty() {
            "wolverine"
        } else {
            service
        };
        base.extend(service.chars().map(|c| {
            if matches!(c, '.' | '*' | '>') || c.is_whitespace() || c.is_control() {
                '_'
            } else {
                c
            }
        }));
        base.push('.');
        base.push_str(&node.simple().to_string());
        validate_subject(&wire_subject(&base, node), false)?;
        Ok(Some(base))
    }

    /// Subscribe once to the base and its per-request descendants. Both must be
    /// allowed by the codec. Disabled returns `None` without touching the socket.
    pub async fn open(
        self,
        core: &Core,
        codec: WolverineNatsCodec,
    ) -> Result<Option<CoreRequester>, Error> {
        let Some(base) = self.subject(Uuid::new_v4())? else {
            return Ok(None);
        };
        authorize(&codec, &base)?;
        authorize(&codec, &wire_subject(&base, Uuid::nil()))?;
        let client = core.client.clone();
        let deadline = core.bounds.operation_timeout;
        let (mut plain, mut tokens) = timeout(deadline, async {
            let plain = client
                .subscribe(base.clone())
                .await
                .map_err(|_| Error::Uncertain)?;
            let tokens = client
                .subscribe(format!("{base}.>"))
                .await
                .map_err(|_| Error::Uncertain)?;
            client.flush().await.map_err(|_| Error::Uncertain)?;
            Ok::<_, Error>((plain, tokens))
        })
        .await
        .map_err(|_| Error::Uncertain)??;

        let pending = Arc::new(Requests::default());
        let (stop, mut stopped) = oneshot::channel();
        let replies = Arc::clone(&pending);
        let decoder = codec.clone();
        let subject = base.clone();
        let limit = core.bounds.envelope.max_bytes;
        let listener = tokio::spawn(async move {
            let result = loop {
                let message = tokio::select! {
                    _ = &mut stopped => break Ok(()),
                    message = plain.next() => message,
                    message = tokens.next() => message,
                };
                let Some(message) = message else {
                    break Err(Error::Uncertain);
                };
                if message.payload.len() <= limit
                    && let Some((id, response)) = correlate(&decoder, &subject, message)
                {
                    let mut entries = replies.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(entry) = entries.get_mut(&id)
                        && entry.accepts(&response)
                        && let Some(sender) = entry.sender.take()
                    {
                        let _ = sender.send(response);
                    }
                }
            };
            drop(stopped);
            replies.lock().unwrap_or_else(|e| e.into_inner()).clear();
            timeout(deadline, async {
                let a = plain.unsubscribe().await;
                let b = tokens.unsubscribe().await;
                client.flush().await.map_err(|_| Error::Uncertain)?;
                a.and(b).map_err(|_| Error::Uncertain)
            })
            .await
            .map_err(|_| Error::Uncertain)??;
            result
        });
        Ok(Some(CoreRequester {
            core: core.clone(),
            codec,
            base,
            pending,
            stop,
            listener,
        }))
    }
}

fn authorize(codec: &WolverineNatsCodec, subject: &str) -> Result<(), Error> {
    match codec.validate_reply_subject(&WolverineMetadata::default(), Some(subject)) {
        Ok(valid) if valid == subject => Ok(()),
        _ => Err(Error::Invalid("unallowlisted reply subject")),
    }
}

fn wire_subject(base: &str, id: Uuid) -> String {
    format!("{base}.{}", id.simple())
}

type Response = Result<WolverineDecoded, Error>;

fn correlate(codec: &WolverineNatsCodec, base: &str, message: Message) -> Option<(Uuid, Response)> {
    let subject = message.subject.as_str();
    if let Some(status) = message.status {
        let token = subject.strip_prefix(base)?.strip_prefix('.')?;
        let id = Uuid::parse_str(token).ok()?;
        return (status == StatusCode::NO_RESPONDERS
            && message.payload.is_empty()
            && subject == wire_subject(base, id))
        .then_some((id, Err(Error::NoResponders)));
    }
    let decoded = codec
        .decode_header_map(None, message.headers.as_ref(), &message.payload, None, None)
        .ok()?;
    let id = conversation(&decoded)?;
    (subject == base || subject == wire_subject(base, id)).then_some((id, Ok(decoded)))
}

fn conversation(decoded: &WolverineDecoded) -> Option<Uuid> {
    match decoded {
        WolverineDecoded::Message(reply) if reply.metadata.is_response => reply
            .metadata
            .conversation_id
            .filter(|id| *id != reply.envelope.id()),
        WolverineDecoded::EmptyAck(meta) if meta.is_response => meta.conversation_id,
        WolverineDecoded::FailureAck { metadata, ack }
            if metadata.conversation_id == Some(ack.request_id) =>
        {
            Some(ack.request_id)
        }
        _ => None,
    }
}

struct Pending {
    expected: Option<String>,
    sender: Option<oneshot::Sender<Response>>,
}

impl Pending {
    fn accepts(&self, response: &Response) -> bool {
        match response {
            Ok(WolverineDecoded::Message(reply)) => {
                self.expected.is_some() && reply.metadata.message_type == self.expected
            }
            Ok(WolverineDecoded::EmptyAck(_)) => self.expected.is_none(),
            Ok(WolverineDecoded::FailureAck { .. }) | Err(_) => true,
            _ => false,
        }
    }
}

type Requests = Mutex<BTreeMap<Uuid, Pending>>;

// Keep the slot until the request future exits, even if a reply beats the publish flush.
struct Registration<'a>(&'a Requests, Uuid);

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.1);
    }
}

/// A bounded, concurrent Wolverine Core requester. Share by reference within one
/// trusted client/tenant binding. Dropping it signals withdrawal; `shutdown` joins it.
pub struct CoreRequester {
    core: Core,
    codec: WolverineNatsCodec,
    base: String,
    pending: Arc<Requests>,
    stop: oneshot::Sender<()>,
    listener: JoinHandle<Result<(), Error>>,
}

impl CoreRequester {
    /// Stable `reply-uri` subject for this requester.
    pub fn subject(&self) -> &str {
        &self.base
    }

    /// Request a named `reply_requested` wire type or an empty acknowledgement.
    /// Use a fresh envelope ID per invocation, including after cancellation or
    /// timeout. Dropping this future removes its waiter but cannot undo publication.
    pub async fn request(
        &self,
        alias: &str,
        envelope: &Envelope,
        metadata: &WolverineMetadata,
        wait: Duration,
    ) -> Response {
        config::wait(wait)?;
        let id = envelope.id();
        if id.is_nil()
            || metadata.is_response
            || metadata
                .reply_requested
                .as_deref()
                .map_or(!metadata.ack_requested, str::is_empty)
        {
            return Err(Error::Invalid("reply contract"));
        }
        if let Some(expected) = metadata.reply_requested.as_deref() {
            self.codec
                .binding()
                .aliases()
                .resolve_incoming(Some(expected))
                .map_err(|_| Error::Invalid("unknown reply alias"))?;
        }
        let wire = wire_subject(&self.base, id);
        authorize(&self.codec, &wire)?;
        let mut outbound = metadata.clone();
        if outbound.correlation_id.is_none() {
            outbound.correlation_id = envelope.correlation_id().map(|id| id.to_string());
        }
        let frame = self
            .codec
            .encode(envelope, &outbound, Some(&self.base))
            .map_err(|_| Error::Invalid("wolverine encode"))?;
        let (sender, receiver) = oneshot::channel();
        {
            let mut entries = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            if self.stop.is_closed() || entries.len() >= usize::from(self.core.bounds.prefetch) {
                return Err(Error::Refused);
            }
            let std::collections::btree_map::Entry::Vacant(slot) = entries.entry(id) else {
                return Err(Error::Invalid("duplicate request id"));
            };
            slot.insert(Pending {
                expected: metadata.reply_requested.clone(),
                sender: Some(sender),
            });
        }
        let _registration = Registration(&self.pending, id);
        timeout(wait, async {
            self.core
                .send_wolverine(alias, Some(&wire), frame.headers, frame.body)
                .await?;
            receiver.await.map_err(|_| Error::Uncertain)?
        })
        .await
        .map_err(|_| Error::Uncertain)?
    }

    /// Withdraw both subscriptions, flush and join without draining the shared Core client.
    pub async fn shutdown(self) -> Result<(), Error> {
        let _ = self.stop.send(());
        self.listener.await.map_err(|_| Error::Uncertain)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn system_reply_subject_is_opt_in_and_preserves_literal_prefix_tokens() -> Result<(), Error> {
        let node = Uuid::new_v4();
        assert!(CoreReplyMode::default().subject(node)?.is_none());
        let subject = |prefix| {
            CoreReplyMode::Managed {
                service: "billing.v2 *>",
                prefix,
            }
            .subject(node)
        };
        let expected = format!("wolverine.response.billing_v2___.{}", node.simple());
        assert_eq!(subject(None)?, Some(expected.clone()));
        assert_eq!(
            subject(Some(" .app.acme. "))?,
            Some(format!("app.acme.{expected}"))
        );
        for prefix in ["", "...", "a..b", "a.*", "x>y", "a b", "a\u{2003}b", "a\0b"] {
            assert!(subject(Some(prefix)).is_err());
        }
        let long = "x".repeat(990);
        assert!(subject(Some(&long)).is_err());
        Ok(())
    }

    #[test]
    fn failure_requires_agreement_between_binary_and_outer_request_ids() {
        let id = Uuid::new_v4();
        let failure = |conversation_id| WolverineDecoded::FailureAck {
            metadata: WolverineMetadata {
                conversation_id,
                ..Default::default()
            },
            ack: raddle_serialization::wolverine::FailureAcknowledgement {
                request_id: id,
                message: "rejected".into(),
            },
        };
        assert_eq!(conversation(&failure(Some(id))), Some(id));
        assert_eq!(conversation(&failure(Some(Uuid::new_v4()))), None);
        assert_eq!(conversation(&failure(None)), None);
    }

    #[test]
    fn cancellation_removes_only_its_own_conversation() {
        let requests = Requests::default();
        let first = Uuid::new_v4();
        let second = Uuid::new_v4();
        for id in [first, second] {
            requests.lock().unwrap_or_else(|e| e.into_inner()).insert(
                id,
                Pending {
                    expected: None,
                    sender: Some(oneshot::channel().0),
                },
            );
        }
        drop(Registration(&requests, first));
        let entries = requests.lock().unwrap_or_else(|e| e.into_inner());
        assert!(!entries.contains_key(&first));
        assert!(entries.contains_key(&second));
    }
}
