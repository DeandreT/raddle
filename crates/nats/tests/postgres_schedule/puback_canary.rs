//! One loopback-only fixture relay that withholds a selected successful PubAck.

use std::io::{self, ErrorKind};
use std::net::SocketAddr;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

pub(super) struct Canary {
    pub address: SocketAddr,
    pub withheld: oneshot::Receiver<u64>,
    pub joined: JoinHandle<io::Result<()>>,
}

pub(super) async fn start(upstream: SocketAddr, stream: String) -> io::Result<Canary> {
    if !upstream.ip().is_loopback() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "requires a loopback broker",
        ));
    }
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let (withheld, observed) = oneshot::channel();
    let joined = tokio::spawn(async move {
        let (client, _) = listener.accept().await?;
        let upstream = TcpStream::connect(upstream).await?;
        let (mut client_read, client_write) = client.into_split();
        let (upstream_read, mut upstream_write) = upstream.into_split();
        tokio::select! {
            result = tokio::io::copy(&mut client_read, &mut upstream_write) => result.map(|_| ()),
            result = relay_replies(upstream_read, client_write, &stream, withheld) => result,
        }
    });
    Ok(Canary {
        address,
        withheld: observed,
        joined,
    })
}

async fn relay_replies(
    upstream: tokio::net::tcp::OwnedReadHalf,
    mut client: tokio::net::tcp::OwnedWriteHalf,
    stream: &str,
    observed: oneshot::Sender<u64>,
) -> io::Result<()> {
    let mut upstream = BufReader::new(upstream);
    let mut line = Vec::new();
    let mut observed = Some(observed);
    loop {
        line.clear();
        if upstream.read_until(b'\n', &mut line).await? == 0 {
            return Ok(());
        }
        let header_line = std::str::from_utf8(&line).map_err(invalid)?;
        let mut tokens = header_line.split_ascii_whitespace();
        let headers = match tokens.next() {
            Some("MSG") => false,
            Some("HMSG") => true,
            _ => {
                client.write_all(&line).await?;
                continue;
            }
        };
        let length = |token: Option<&str>| {
            token
                .and_then(|value| value.parse::<usize>().ok())
                .ok_or_else(|| invalid("missing frame size"))
        };
        let mut tokens = tokens.rev();
        let total = length(tokens.next())?;
        let header_bytes = if headers { length(tokens.next())? } else { 0 };
        if total > 1024 * 1024 || header_bytes > total {
            return Err(invalid("unexpected fixture message size"));
        }
        let mut frame = vec![0; total + 2];
        upstream.read_exact(&mut frame).await?;
        let ack_sequence = serde_json::from_slice::<serde_json::Value>(&frame[header_bytes..total])
            .ok()
            .filter(|body| body["stream"].as_str() == Some(stream))
            .and_then(|body| body["seq"].as_u64())
            .filter(|seq| *seq != 0);
        if let Some(sequence) = ack_sequence
            && let Some(report) = observed.take()
        {
            let _ = report.send(sequence);
            continue;
        }
        client.write_all(&line).await?;
        client.write_all(&frame).await?;
    }
}

fn invalid(error: impl std::fmt::Display) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, error.to_string())
}
