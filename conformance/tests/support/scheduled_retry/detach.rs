//! A one-shot wire fault between a real Switchyard connection and its client.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use fe2o3_amqp_types::definitions::{Error, LinkError, Role};
use fe2o3_amqp_types::messaging::{Accepted, DeliveryState};
use fe2o3_amqp_types::performatives::{Detach, Disposition, Transfer};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use super::TestResult;

pub(super) struct DetachProxy {
    pub address: SocketAddr,
    pub fired: Arc<AtomicBool>,
    worker: JoinHandle<TestResult>,
}

impl DetachProxy {
    pub async fn start(upstream: SocketAddr) -> TestResult<Self> {
        let socket = TcpListener::bind("127.0.0.1:0").await?;
        let address = socket.local_addr()?;
        let fired = Arc::new(AtomicBool::new(false));
        let signal = Arc::clone(&fired);
        let worker = tokio::spawn(async move {
            let (client, _) = socket.accept().await?;
            let broker = TcpStream::connect(upstream).await?;
            let (mut client_read, mut client_write) = client.into_split();
            let (mut broker_read, broker_write) = broker.into_split();
            let broker_write = Mutex::new(broker_write);
            let send = async {
                let mut bytes = [0; 8192];
                loop {
                    let count = client_read.read(&mut bytes).await?;
                    if count == 0 {
                        return Ok::<_, std::io::Error>(());
                    }
                    broker_write.lock().await.write_all(&bytes[..count]).await?;
                }
            };
            tokio::select! {
                result = send => { result?; }
                result = forward(&mut broker_read, &broker_write, &mut client_write, &signal) => {
                    result?;
                }
            }
            Ok(())
        });
        Ok(Self {
            address,
            fired,
            worker,
        })
    }
}

impl Drop for DetachProxy {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

async fn forward(
    broker: &mut (impl AsyncReadExt + Unpin),
    broker_write: &Mutex<impl AsyncWriteExt + Unpin>,
    client: &mut (impl AsyncWriteExt + Unpin),
    fired: &AtomicBool,
) -> TestResult {
    let mut detached = None;
    loop {
        let mut header = [0; 8];
        broker.read_exact(&mut header).await?;
        if &header[..4] == b"AMQP" {
            client.write_all(&header).await?;
            continue;
        }
        let size = u32::from_be_bytes(header[..4].try_into()?) as usize;
        let offset = usize::from(header[4]) * 4;
        assert!((8..=1_048_576).contains(&size) && (8..=size).contains(&offset));
        let mut body = vec![0; size - 8];
        broker.read_exact(&mut body).await?;
        let performative = &body[offset - 8..];
        if header[5] == 0
            && performative.starts_with(&[0, 0x53, 0x14])
            && !fired.load(Ordering::Relaxed)
            && performative
                .windows(b"sequence-numbers".len())
                .any(|bytes| bytes == b"sequence-numbers")
        {
            let transfer: Transfer = serde_amqp::from_slice(performative)?;
            assert!(
                !transfer.more,
                "fixture requires a complete schedule reply frame"
            );
            assert_eq!(header[6..8], [0, 0], "fixture uses its only AMQP session");
            if !transfer.settled.unwrap_or(false) {
                // Settle the reply on the real socket first. This isolates the
                // client-facing detach from losing the whole broker session
                // when its reply sender is interrupted during a transfer.
                let accepted = Disposition {
                    role: Role::Receiver,
                    first: transfer.delivery_id.ok_or("reply has no delivery number")?,
                    last: None,
                    settled: true,
                    state: Some(DeliveryState::Accepted(Accepted {})),
                    batchable: false,
                };
                write_performative(
                    &mut *broker_write.lock().await,
                    header,
                    &serde_amqp::to_vec(&accepted)?,
                )
                .await?;
            }
            // Replace the already-committed reply with a close of its exact reply
            // link, leaving the connection, session and other entities intact.
            let close = Detach {
                handle: transfer.handle,
                closed: true,
                error: Some(Error::new(LinkError::DetachForced, None, None)),
            };
            detached = Some((header[6], header[7], close.handle.clone()));
            fired.store(true, Ordering::Relaxed);
            write_performative(client, header, &serde_amqp::to_vec(&close)?).await?;
            continue;
        }
        if let Some((high, low, ref handle)) = detached
            && header[5] == 0
            && header[6..8] == [high, low]
            && performative.starts_with(&[0, 0x53, 0x16])
            && serde_amqp::from_slice::<Detach>(performative)?.handle == *handle
        {
            // The client already saw this close when it acknowledged ours.
            detached = None;
            continue;
        }
        client.write_all(&header).await?;
        client.write_all(&body).await?;
    }
}

async fn write_performative(
    stream: &mut (impl AsyncWriteExt + Unpin),
    mut header: [u8; 8],
    payload: &[u8],
) -> TestResult {
    let size = u32::try_from(8 + payload.len())?;
    header[..4].copy_from_slice(&size.to_be_bytes());
    header[4] = 2;
    stream.write_all(&header).await?;
    stream.write_all(payload).await?;
    Ok(())
}
