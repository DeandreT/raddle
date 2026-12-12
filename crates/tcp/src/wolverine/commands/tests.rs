#![allow(clippy::unwrap_used)]

use std::time::Duration;

use raddle_serialization::wolverine::{ReplyUriAllowlist, WolverineAliasRegistry, WolverineLimits};
use raddle_serialization::{EndpointCodecs, Limits as CodecLimits, Registry};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::time::timeout;

use super::*;
use crate::wolverine::{ACKNOWLEDGED, RECEIVED};

#[derive(Serialize, Deserialize)]
struct Apply(u32);

impl WireMessage for Apply {
    const NAME: &'static str = "test.apply";
    const VERSION: u32 = 1;
}

const ALIAS: &str = "test.apply.v1";

#[tokio::test(start_paused = true)]
async fn timeout_is_uncertain_and_late_failure_cannot_consume_the_next_wait() {
    let session = Arc::new(Mutex::new(Session::default()));
    let begin = |id| {
        let deadline = Instant::now() + Duration::from_secs(5);
        let (sender, receiver) = oneshot::channel();
        let mut state = session.lock().unwrap();
        state.reserve(id, true).unwrap();
        state.waiting.insert(id, Slot { deadline, sender });
        PendingCommand {
            session: session.clone(),
            id,
            deadline,
            receiver,
        }
    };
    let first = Uuid::new_v4();
    assert!(matches!(begin(first).wait().await, Err(Error::Uncertain)));
    assert!(session.lock().unwrap().reserve(first, true).is_err());
    let next = Uuid::new_v4();
    let pending = begin(next);
    let mut ack = Completion {
        id: Uuid::new_v4(),
        request_id: first,
        outcome: Outcome::Failed,
    };
    assert!(session.lock().unwrap().take(&ack).is_err());
    ack.id = Uuid::new_v4();
    ack.request_id = next;
    session
        .lock()
        .unwrap()
        .take(&ack)
        .unwrap()
        .sender
        .send(ack)
        .unwrap();
    assert_eq!(pending.wait().await.unwrap().outcome, Outcome::Failed);
}

async fn pair() -> (TcpListener, Arc<Commands<Apply>>, CommandReceiver<Apply>) {
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut aliases = WolverineAliasRegistry::default();
    aliases.register_exact::<Apply>(ALIAS).unwrap();
    let aliases = aliases.with_default_receive::<Apply>().unwrap();
    assert!(aliases.resolve_incoming(None).is_ok());
    let mut registry = Registry::default();
    registry.json::<Apply>().unwrap();
    let binding = WolverineEndpointBinding::new(
        Arc::new(aliases),
        Arc::new(EndpointCodecs::new(Arc::new(registry), CodecLimits::default()).unwrap()),
        WolverineLimits::default(),
        Arc::new(ReplyUriAllowlist::new()),
    )
    .unwrap();
    let (commands, listener) = Commands::bind(
        "peer",
        "127.0.0.1:0".parse().unwrap(),
        peer.local_addr().unwrap(),
        Arc::new(binding),
        Limits::default(),
    )
    .await
    .unwrap();
    (peer, commands, listener)
}

async fn submit(
    route: &WolverineTcp,
    meta: &WolverineMetadata,
    body: Vec<u8>,
    expected: &[u8],
) -> TcpStream {
    let frame = meta.to_raw_binary_envelope(Utc::now(), body).unwrap();
    let bytes = encode_batch(&[frame], route.0.binary).unwrap();
    let mut socket = TcpStream::connect(&route.0.reply_uri[6..route.0.reply_uri.len() - 1])
        .await
        .unwrap();
    socket.write_i32_le(bytes.len() as i32).await.unwrap();
    socket.write_all(&bytes).await.unwrap();
    let mut status = [0; 16];
    socket.read_exact(&mut status).await.unwrap();
    assert_eq!(status, expected);
    socket
}

#[tokio::test]
async fn last_original_keeps_its_ack_slot_despite_competing_admissions() {
    timeout(Duration::from_secs(10), async {
        let (peer, commands, listener) = pair().await;
        let cancel = CancellationToken::new();
        let worker = tokio::spawn(listener.run(
            |_, _| async { panic!("unexpected dispatch") },
            cancel.clone(),
        ));
        let route = &commands.route;
        commands
            .session
            .lock()
            .unwrap()
            .used
            .extend((1..SESSION_IDS - 1).map(|i| Uuid::from_u128(i as u128)));
        let original = Envelope::encode(&Apply(1)).unwrap();
        let id = original.id();
        let (pending, ()) = tokio::join!(commands.send_command(&original), async {
            let (mut stream, _) = peer.accept().await.unwrap();
            read_frames(&mut stream, route).await.unwrap().unwrap();
            // The waiter exists before the peer even issues its TCP receipt.
            assert!(commands.session.lock().unwrap().waiting.contains_key(&id));
            acknowledge(&mut stream).await.unwrap();
        });
        let pending = pending.unwrap();
        assert!(
            commands
                .session
                .lock()
                .unwrap()
                .reserve(Uuid::new_v4(), false)
                .is_err()
        );
        assert!(matches!(
            commands
                .send_command(&Envelope::encode(&Apply(2)).unwrap())
                .await,
            Err(Error::Rejected)
        ));
        let mut meta = WolverineMetadata {
            id: Some(Uuid::new_v4()),
            conversation_id: Some(id),
            correlation_id: Some(id.to_string()),
            destination: Some(route.0.reply_uri.clone()),
            message_type: Some(SUCCESS.into()),
            content_type: Some(WOLVERINE_INTRINSIC_MEDIA.into()),
            ..Default::default()
        };
        let mut body = id.to_bytes_le().to_vec();
        body.extend_from_slice(b"2026-12-12T15:00:00.1234567+00:00");
        meta.reply_uri = Some("tcp://127.0.0.1:1/".into());
        submit(route, &meta, body.clone(), PROCESSING_FAILURE).await;
        meta.reply_uri = None;
        let mut wrong = body.clone();
        wrong[0] ^= 1;
        submit(route, &meta, wrong, PROCESSING_FAILURE).await;
        let mut stream = submit(route, &meta, body.clone(), RECEIVED).await;
        stream.write_all(ACKNOWLEDGED).await.unwrap();
        let answer = pending.wait().await.unwrap();
        assert_eq!(answer.request_id, id);
        assert_eq!(answer.outcome, Outcome::Completed);
        submit(route, &meta, body, PROCESSING_FAILURE).await;
        assert_eq!(commands.session.lock().unwrap().used.len(), SESSION_IDS);
        cancel.cancel();
        worker.await.unwrap().unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn no_default_or_expired_dispatch_even_across_the_handshake() {
    timeout(Duration::from_secs(12), async {
        let (peer, commands, listener) = pair().await;
        let cancel = CancellationToken::new();
        let (tx, mut seen) = mpsc::unbounded_channel();
        let worker = tokio::spawn(listener.run(
            move |id, Apply(n)| {
                tx.send((id, n)).unwrap();
                async { Ok(Outcome::Completed) }
            },
            cancel.clone(),
        ));
        let route = &commands.route;
        let request = || {
            let id = Uuid::new_v4();
            WolverineMetadata {
                id: Some(id),
                conversation_id: Some(id),
                correlation_id: Some(id.to_string()),
                destination: Some(route.0.reply_uri.clone()),
                reply_uri: Some(route.0.peer_uri.clone()),
                ack_requested: true,
                content_type: Some("application/json".into()),
                message_type: Some(ALIAS.into()),
                ..Default::default()
            }
        };
        let mut absent = request();
        absent.message_type = None;
        submit(route, &absent, b"1".to_vec(), PROCESSING_FAILURE).await;
        let mut expired = request();
        expired.deliver_by = Some(Utc::now() - chrono::Duration::seconds(1));
        submit(route, &expired, b"2".to_vec(), PROCESSING_FAILURE).await;
        let mut delayed = request();
        delayed.deliver_by = Some(Utc::now() + chrono::Duration::seconds(2));
        let mut stream = submit(route, &delayed, b"3".to_vec(), RECEIVED).await;
        tokio::time::sleep(Duration::from_millis(2100)).await;
        stream.write_all(ACKNOWLEDGED).await.unwrap();
        assert_eq!(stream.read(&mut [0; 1]).await.unwrap(), 0);
        let valid = request();
        let mut stream = submit(route, &valid, b"4".to_vec(), RECEIVED).await;
        assert!(seen.try_recv().is_err());
        stream.write_all(ACKNOWLEDGED).await.unwrap();
        assert_eq!(seen.recv().await, Some((valid.id.unwrap(), 4)));
        let (mut ack, _) = peer.accept().await.unwrap();
        let frames = read_frames(&mut ack, route).await.unwrap().unwrap();
        let meta =
            WolverineMetadata::from_binary_envelope(&frames[0], route.0.binding.limits()).unwrap();
        assert_eq!(
            completion(&meta, &frames[0].body, 4096).unwrap().request_id,
            valid.id.unwrap()
        );
        acknowledge(&mut ack).await.unwrap();
        submit(route, &valid, b"4".to_vec(), PROCESSING_FAILURE).await;
        cancel.cancel();
        worker.await.unwrap().unwrap();
        assert!(seen.try_recv().is_err());
    })
    .await
    .unwrap();
}
