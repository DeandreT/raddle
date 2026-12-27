//! Framing regressions for the opt-in Wolverine socket, without a CLR fixture.
#![cfg(feature = "wolverine-interop")]
#![allow(clippy::unwrap_used)]

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use raddle::wire::{Envelope, WireMessage};
use raddle_serialization::wolverine::binary::encode_batch;
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, WolverineAliasRegistry, WolverineEndpointBinding, WolverineEnvelope,
    WolverineLimits, WolverineMetadata,
};
use raddle_serialization::{EndpointCodecs, Limits as CodecLimits, Registry};
use raddle_tcp::wolverine::{Consumer, WolverineTcp};
use raddle_tcp::{Error, Limits};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const ALIAS: &str = "raddle.rawtcp.fixture.v1";
const DEADLINE: Duration = Duration::from_secs(5);

#[derive(Deserialize, Serialize)]
struct Reading(String);

impl WireMessage for Reading {
    const NAME: &'static str = "raddle.rawtcp.fixture";
    const VERSION: u32 = 1;
}

fn binding() -> Arc<WolverineEndpointBinding> {
    let mut codecs = Registry::default();
    codecs.json::<Reading>().unwrap();
    let mut aliases = WolverineAliasRegistry::default();
    aliases.register_exact::<Reading>(ALIAS).unwrap();
    Arc::new(
        WolverineEndpointBinding::new(
            Arc::new(aliases),
            Arc::new(EndpointCodecs::new(Arc::new(codecs), CodecLimits::default()).unwrap()),
            WolverineLimits::default(),
            Arc::new(ReplyUriAllowlist::new()),
        )
        .unwrap(),
    )
}

struct Observed {
    admissions: mpsc::Sender<(Uuid, String)>,
    receipts: mpsc::Sender<Uuid>,
}

impl Consumer for Observed {
    async fn accept(&self, message: &WolverineEnvelope) -> Result<(), Error> {
        let reading = message.envelope.decode::<Reading>().unwrap();
        self.admissions
            .try_send((message.envelope.id(), reading.0))
            .unwrap();
        Ok(())
    }

    fn acknowledged(&self, message: &WolverineEnvelope) {
        self.receipts.try_send(message.envelope.id()).unwrap();
    }
}

fn token(word: &str) -> Vec<u8> {
    word.encode_utf16().flat_map(u16::to_le_bytes).collect()
}

async fn open(addr: SocketAddr, body: &[u8]) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    // Split the frame prefix to guard against accepting a short socket read.
    let length = i32::try_from(body.len()).unwrap().to_le_bytes();
    stream.write_all(&length[..1]).await.unwrap();
    stream.write_all(&length[1..]).await.unwrap();
    stream.write_all(body).await.unwrap();
    stream
}

async fn receipt(stream: &mut TcpStream, expected: &str) {
    let mut read = [0; 16];
    tokio::time::timeout(DEADLINE, stream.read_exact(&mut read))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.as_slice(), token(expected));
}

#[tokio::test]
async fn framed_batch_requires_final_ack_and_never_admits_a_wrong_reply_route() {
    // Hold the fixed remote endpoint so it cannot accidentally point at this listener.
    let peer = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let limits = Limits {
        batch_messages: 2,
        deadline: DEADLINE,
        ..Limits::default()
    };
    let (_, receiver) = WolverineTcp::bind(
        "mixed-fixture",
        SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
        peer.local_addr().unwrap(),
        binding(),
        limits,
    )
    .await
    .unwrap();
    let addr = receiver.local_addr().unwrap();
    let (admissions, mut admitted) = mpsc::channel(4);
    let (receipts, mut confirmed) = mpsc::channel(4);
    let cancel = CancellationToken::new();
    let listener = tokio::spawn(receiver.run(
        Arc::new(Observed {
            admissions,
            receipts,
        }),
        cancel.clone(),
    ));

    let originals = [
        Envelope::encode(&Reading("雪".into())).unwrap(),
        Envelope::encode(&Reading("λ".into())).unwrap(),
    ];
    let frames: Vec<_> = originals
        .iter()
        .map(|envelope| {
            WolverineMetadata {
                id: Some(envelope.id()),
                message_type: Some(ALIAS.into()),
                content_type: Some("application/json".into()),
                ..WolverineMetadata::default()
            }
            .to_raw_binary_envelope(
                envelope.created_at(),
                serde_json::to_vec(envelope.plaintext_payload().unwrap()).unwrap(),
            )
            .unwrap()
        })
        .collect();
    let body = encode_batch(&frames, Default::default()).unwrap();
    assert_eq!(&body[..4], &[2, 0, 0, 0]);
    let mut stream = open(addr, &body).await;
    receipt(&mut stream, "Recieved").await;
    for (original, payload) in originals.iter().zip(["雪", "λ"]) {
        assert_eq!(
            admitted.try_recv().unwrap(),
            (original.id(), payload.into())
        );
    }
    assert!(confirmed.try_recv().is_err());
    stream.write_all(&token("Acknowledged")).await.unwrap();
    for original in &originals {
        assert_eq!(
            tokio::time::timeout(DEADLINE, confirmed.recv())
                .await
                .unwrap(),
            Some(original.id())
        );
    }

    let mut disallowed = frames[0].clone();
    disallowed
        .headers
        .push(("reply-requested".into(), ALIAS.into()));
    disallowed
        .headers
        .push(("reply-uri".into(), format!("tcp://{addr}/")));
    let body = encode_batch(&[frames[1].clone(), disallowed], Default::default()).unwrap();
    receipt(&mut open(addr, &body).await, "FailPrcs").await;
    assert!(admitted.try_recv().is_err());

    let body = encode_batch(
        &[frames[0].clone(), frames[0].clone(), frames[0].clone()],
        Default::default(),
    )
    .unwrap();
    receipt(&mut open(addr, &body).await, "FailDesr").await;
    assert!(admitted.try_recv().is_err());
    assert!(confirmed.try_recv().is_err());
    cancel.cancel();
    listener.await.unwrap().unwrap();
}
