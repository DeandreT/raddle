use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use raddle::transport::Transport;
use raddle::wire::Envelope;
use raddle_servicebus::{Connection, Source};
use sw_auth::{
    PermissionSet, ResourceScope, SharedAccessKey, SharedAccessPolicy, SharedAccessRule,
};
use sw_domain::{CommandKind, EntityPath, NamespaceName, QueueConfig, StateMachine};
use sw_protocol::AmqpListenerExit;
use sw_server::{Broker, LocalProposer, SystemClock};
use sw_storage::FjallStore;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::TcpListener;
use tokio::process::{Child, ChildStdout, Command};

use super::{CONNECTION, HOST, Order, TestResult};

const QUEUE: &str = "persistent-orders";
const KEY: &str = "raddle-public-fixture-key";
const WAIT: Duration = Duration::from_secs(5);

// This entry point runs only in a child process. The pinned stock CLI has no
// graceful signal handler or queue provisioning; use the pinned library's
// Fjall backend, provisioning command and listener retirement directly.
#[tokio::test]
#[ignore = "standalone child for fjall_restart_preserves_ordinary_queue_delivery"]
async fn fjall_broker_child() -> TestResult {
    let directory =
        std::env::var_os("RADDLE_RESTART_FJALL_DIR").ok_or("missing store directory")?;
    let phase = std::env::var("RADDLE_RESTART_PHASE")?;
    let store = FjallStore::open(directory)?;
    let namespace = NamespaceName::new("raddle")?;
    let broker = Broker::spawn(LocalProposer::new(StateMachine::new(store), SystemClock));
    match phase.as_str() {
        "create" => {
            broker.handle().submit_blocking(
                namespace.clone(),
                EntityPath::new(QUEUE)?,
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
            )?;
        }
        "reopen" => {}
        _ => return Err("invalid broker fixture phase".into()),
    }
    let policy = SharedAccessPolicy::new([SharedAccessRule::new(
        "test",
        ResourceScope::namespace(HOST)?,
        SharedAccessKey::new(KEY)?,
        None,
        PermissionSet::SEND | PermissionSet::LISTEN,
    )?])?;
    let listener = sw_protocol::AmqpListener::new(broker.handle(), namespace)
        .with_shared_access_authentication(sw_protocol::SharedAccessAuthentication::new(
            policy, HOST,
        )?);
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let address = socket.local_addr()?;
    let mut service = listener.into_tcp_service(socket);
    let retirement = service.retirement_handle();
    let stop = tokio::task::spawn_blocking(move || -> io::Result<()> {
        // Closing the child's stdin is the parent fixture's shutdown request.
        let mut input = io::stdin().lock();
        io::copy(&mut input, &mut io::sink())?;
        retirement.request();
        Ok(())
    });
    println!("FJALL_READY {address}");
    service.serve().await;
    service.finish().await;
    match service
        .take_exit()
        .ok_or("missing listener shutdown result")?
    {
        AmqpListenerExit::Complete(result) => result?,
        AmqpListenerExit::ReportOnly(_) => return Err("listener reported a panic".into()),
    }
    stop.await??;
    drop(service);
    drop(broker); // stops and joins the owner thread before exiting
    println!("FJALL_CLOSED");
    Ok(())
}

struct BrokerProcess {
    child: Child,
    output: BufReader<ChildStdout>,
    address: SocketAddr,
}

impl BrokerProcess {
    async fn start(store: &Path, phase: &str) -> TestResult<Self> {
        let mut child = Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "persistent_restart::fjall_broker_child",
                "--ignored",
                "--nocapture",
            ])
            .env("RADDLE_RESTART_FJALL_DIR", store)
            .env("RADDLE_RESTART_PHASE", phase)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let mut output = BufReader::new(child.stdout.take().ok_or("missing child stdout")?);
        let mut line = String::new();
        let address = loop {
            line.clear();
            if output.read_line(&mut line).await? == 0 {
                return Err("Fjall broker exited before binding".into());
            }
            if let Some(address) = line.trim_end().strip_prefix("FJALL_READY ") {
                break address.parse()?;
            }
        };
        let pid = child.id().ok_or("missing broker PID")?;
        eprintln!("Fjall process phase={phase} pid={pid} address={address} store={store:?}");
        Ok(Self {
            child,
            output,
            address,
        })
    }

    async fn stop(mut self) -> TestResult {
        let pid = self.child.id().ok_or("missing broker PID")?;
        drop(self.child.stdin.take().ok_or("missing child stdin")?);
        let mut output = String::new();
        let (status, _) = tokio::try_join!(
            self.child.wait(),
            tokio::io::AsyncReadExt::read_to_string(&mut self.output, &mut output),
        )?;
        assert!(status.success(), "broker process {pid}: {status}\n{output}");
        assert!(
            output.lines().any(|line| line == "FJALL_CLOSED"),
            "{output}"
        );
        eprintln!("Fjall process pid={pid} retired listener, joined broker and exited: {status}");
        Ok(())
    }
}

async fn publish(connection: &Connection, envelope: &Envelope) -> TestResult {
    let sender = connection.publisher([(QUEUE.into(), QUEUE.into())]).await?;
    sender.publish(QUEUE, envelope).await?;
    sender.close().await?;
    eprintln!("Raddle publish accepted: {}", envelope.id());
    Ok(())
}

// The normal Raddle HeldMessage exposes a decoded envelope. A non-consuming
// AMQP peek independently checks the actual bytes and native MessageId.
async fn assert_wire_bytes(address: SocketAddr, envelope: &Envelope) -> TestResult {
    let options = azservicebus::ServiceBusClientOptions {
        custom_endpoint_address: Some(url::Url::parse(&format!("amqp://{address}"))?),
        retry_options: azservicebus::ServiceBusRetryOptions {
            max_retries: 0,
            try_timeout: WAIT,
            ..Default::default()
        },
        ..Default::default()
    };
    let mut client = Box::pin(
        azservicebus::ServiceBusClient::unsecured().new_from_connection_string(CONNECTION, options),
    )
    .await?;
    let mut receiver =
        Box::pin(client.create_receiver_for_queue(QUEUE, Default::default())).await?;
    let peeked = Box::pin(receiver.peek_messages(2, Some(0))).await?;
    let [message] = peeked.as_slice() else {
        return Err(format!("expected one retained message, peeked {}", peeked.len()).into());
    };
    let bytes = envelope.to_vec()?;
    assert_eq!(message.body()?, bytes);
    assert_eq!(
        message.message_id().as_deref(),
        Some(envelope.id().to_string().as_str()),
    );
    eprintln!(
        "AMQP peek: exact {} body bytes and native MessageId",
        bytes.len()
    );
    Box::pin(receiver.dispose()).await?;
    Box::pin(client.dispose()).await?;
    Ok(())
}

async fn exercise_restart(store: &Path) -> TestResult {
    let original = Envelope::encode(&Order { number: 42 })?
        .with_header("fixture".into(), "persistent-restart".into())?;
    let broker = BrokerProcess::start(store, "create").await?;
    let connection = Connection::emulator(CONNECTION, broker.address).await?;
    publish(&connection, &original).await?;
    connection.close().await?;
    broker.stop().await?;
    let mut files = std::fs::read_dir(store)?
        .map(|entry| entry.map(|entry| entry.file_name()))
        .collect::<Result<Vec<_>, _>>()?;
    files.sort_unstable();
    assert!(!files.is_empty());
    eprintln!("provider-owned directory entries after exit: {files:?}");

    let broker = BrokerProcess::start(store, "reopen").await?;
    assert_wire_bytes(broker.address, &original).await?;
    let connection = Connection::emulator(CONNECTION, broker.address).await?;
    let mut receiver = connection
        .receiver(Source::Queue(QUEUE.into()), None, 0)
        .await?;
    let mut received = receiver.receive(1, WAIT).await?;
    let held = received.first_mut().ok_or("missing retained delivery")?;
    let envelope = held.decode()?;
    assert_eq!(envelope.id(), original.id());
    assert_eq!(envelope.to_vec()?, original.to_vec()?);
    assert_eq!(envelope.decode::<Order>()?, Order { number: 42 });
    assert!(!held.is_settled());
    receiver.complete(held).await?;
    assert!(held.is_settled());
    eprintln!(
        "Raddle received and broker confirmed Complete: {}",
        original.id()
    );
    receiver.close().await?;
    connection.close().await?;
    broker.stop().await?;

    let broker = BrokerProcess::start(store, "reopen").await?;
    let connection = Connection::emulator(CONNECTION, broker.address).await?;
    let mut receiver = connection
        .receiver(Source::Queue(QUEUE.into()), None, 0)
        .await?;
    assert!(
        receiver
            .receive(1, Duration::from_millis(350))
            .await?
            .is_empty()
    );
    let marker = Envelope::encode(&Order { number: 43 })?;
    publish(&connection, &marker).await?;
    let mut received = receiver.receive(1, WAIT).await?;
    let held = received.first_mut().ok_or("missing fresh delivery")?;
    assert_eq!(held.decode()?.id(), marker.id());
    receiver.complete(held).await?;
    assert!(
        receiver
            .receive(1, Duration::from_millis(350))
            .await?
            .is_empty()
    );
    eprintln!("second reopen: no original redelivery; the fresh marker was received and completed");
    receiver.close().await?;
    connection.close().await?;
    broker.stop().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fjall_restart_preserves_ordinary_queue_delivery() -> TestResult {
    let state = tempfile::Builder::new()
        .prefix("switchyard-fjall-restart-")
        .tempdir()?;
    tokio::time::timeout(
        Duration::from_secs(45),
        exercise_restart(&state.path().join("fjall")),
    )
    .await?
}
