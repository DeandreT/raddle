use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use raddle_host::{ApplicationBuilder, RestartPolicy};
use raddle_rabbitmq::{EndpointDirection, EndpointStatus, ManagedResource, TransportHealth};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

use super::{
    Answer, BusBuilder, BusError, Connection, Host, Query, Queue, RemoteResponder, RuntimeBuilder,
    Topology, WAIT, active, origin, queue_present, read_publication, route, settings, sleep,
    timeout,
};

const CALLER: &str = "caller";

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct StartupMethods {
    channel_open: usize,
    confirm_select: usize,
    queue_declare: usize,
    basic_consume: usize,
}

struct ObservedConnection {
    connection: Connection,
    methods: Arc<Mutex<StartupMethods>>,
    proxy: JoinHandle<io::Result<()>>,
}

impl ObservedConnection {
    async fn connect(uri: &str) -> Self {
        let mut watched = url::Url::parse(uri).unwrap();
        assert_eq!(watched.scheme(), "amqp");
        let ip: Ipv4Addr = watched.host_str().unwrap().parse().unwrap();
        assert!(ip.is_loopback());
        let broker = SocketAddr::from((ip, watched.port().unwrap_or(5672)));
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        watched.set_host(Some("127.0.0.1")).unwrap();
        watched
            .set_port(Some(listener.local_addr().unwrap().port()))
            .unwrap();

        let methods = Arc::new(Mutex::new(StartupMethods::default()));
        let observed = Arc::clone(&methods);
        let proxy = tokio::spawn(async move {
            let (client, _) = listener.accept().await?;
            let upstream = TcpStream::connect(broker).await?;
            let (client_read, mut client_write) = client.into_split();
            let (mut broker_read, broker_write) = upstream.into_split();
            tokio::try_join!(
                observe_startup_methods(client_read, broker_write, observed),
                async {
                    tokio::io::copy(&mut broker_read, &mut client_write).await?;
                    client_write.shutdown().await
                }
            )?;
            Ok(())
        });
        let connection = Connection::connect(watched.as_str()).await.unwrap();
        Self {
            connection,
            methods,
            proxy,
        }
    }

    fn startup(&self) -> StartupMethods {
        *self.methods.lock().unwrap()
    }

    async fn close(self) -> StartupMethods {
        self.connection.close().await.unwrap();
        self.proxy.await.unwrap().unwrap();
        *self.methods.lock().unwrap()
    }
}

// Observe only AMQP startup method IDs on the already-open application
// connection. Forward all bytes unchanged without storing credentials or bodies.
async fn observe_startup_methods(
    mut from_client: impl AsyncRead + Unpin,
    mut to_broker: impl AsyncWrite + Unpin,
    counts: Arc<Mutex<StartupMethods>>,
) -> io::Result<()> {
    let mut protocol = [0; 8];
    from_client.read_exact(&mut protocol).await?;
    if &protocol != b"AMQP\0\0\x09\x01" {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "expected AMQP 0-9-1",
        ));
    }
    to_broker.write_all(&protocol).await?;

    let mut header = [0; 7];
    while from_client.read(&mut header[..1]).await? != 0 {
        from_client.read_exact(&mut header[1..]).await?;
        let size = u32::from_be_bytes(header[3..7].try_into().unwrap()) as usize;
        if size > 1024 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "fixture frame too large",
            ));
        }
        let mut frame = vec![0; size + 1];
        from_client.read_exact(&mut frame).await?;
        if header[0] == 1 && size >= 4 {
            let class = u16::from_be_bytes([frame[0], frame[1]]);
            let method = u16::from_be_bytes([frame[2], frame[3]]);
            let mut counts = counts.lock().unwrap();
            match (class, method) {
                (20, 10) => counts.channel_open += 1,
                (85, 10) => counts.confirm_select += 1,
                (50, 10) => counts.queue_declare += 1,
                (60, 20) => counts.basic_consume += 1,
                _ => {}
            }
        }
        to_broker.write_all(&header).await?;
        to_broker.write_all(&frame).await?;
    }
    to_broker.shutdown().await
}

fn keep_running(host: &mut Host) {
    host.service("app", RestartPolicy::NEVER, |mut context| async move {
        context.set_ready(true);
        context.cancelled().await;
        Ok(())
    })
    .unwrap();
}

#[tokio::test]
#[ignore = "requires disposable numeric-loopback RabbitMQ via RADDLE_RABBITMQ_TEST_URI"]
async fn typed_rabbitmq_startup_owns_channels_and_consumers_only_when_enabled() {
    exercise_typed_startup(false).await;
}

#[tokio::test]
#[ignore = "requires disposable numeric-loopback RabbitMQ via RADDLE_RABBITMQ_TEST_URI"]
async fn typed_rabbitmq_startup_composes_with_live_publisher_health() {
    exercise_typed_startup(true).await;
}

async fn exercise_typed_startup(check_health: bool) {
    timeout(WAIT * 4, async {
        let uri = std::env::var("RADDLE_RABBITMQ_TEST_URI").unwrap();
        let broker = Connection::connect(&uri).await.unwrap();
        let prefix = format!("typed-start-{}", uuid::Uuid::new_v4().simple());
        let setup = broker.with_identifier_prefix(&prefix).unwrap();
        let topology = Topology::new(
            [],
            ["requests", "observation"].into_iter().map(|name| Queue {
                name: name.into(),
                durable: true,
            }),
            [],
        )
        .unwrap();
        setup.declare_topology(&topology).await.unwrap();
        let mut monitor = setup.receiver("observation", 1).await.unwrap();

        for suppressed in [false, true] {
            let mut app = ApplicationBuilder::new(WAIT)
                .unwrap()
                .build(|config| {
                    keep_running(&mut config.host);
                    Ok(())
                })
                .await
                .unwrap();
            let caller = ObservedConnection::connect(&uri).await;
            let peer = ObservedConnection::connect(&uri).await;
            let app_stop = app.host.handle();
            let mut builder = BusBuilder::new(app.runtime);
            let address = builder
                .rabbitmq(
                    &mut app.host,
                    "rabbit-replies",
                    caller.connection.with_identifier_prefix(&prefix).unwrap(),
                    [route("peer", "requests"), route("observe", "observation")],
                    Some(settings()),
                )
                .await
                .unwrap();
            builder.route::<Query>("peer").unwrap();
            let bus = builder.build();
            assert_eq!(caller.startup(), StartupMethods::default());
            assert!(address.active_route().is_none());
            if suppressed {
                app.host.suppress_external_startup();
            } else {
                bus.send_to("observe", &Query(0), origin(CALLER))
                    .await
                    .unwrap();
                read_publication(&mut monitor, 0).await;
                assert_eq!(
                    caller.startup(),
                    StartupMethods {
                        channel_open: 1,
                        confirm_select: 1,
                        ..StartupMethods::default()
                    }
                );
                assert!(address.active_route().is_none());
            }
            let app_task = tokio::spawn(app.host.run());
            let normal_route = if suppressed {
                None
            } else {
                let returned = active(&address).await;
                assert!(queue_present(&uri, &returned.queue).await);
                Some(returned)
            };

            // The reply transport is supplied by this application on its own
            // fixture connection. The observed peer can only open the inbox.
            let reply = normal_route.as_ref().map_or_else(
                || route("unused-reply", &format!("{prefix}-observation")),
                |returned| route(&returned.alias, &returned.queue),
            );
            let reply_alias = reply.alias.clone();
            let mut runtime = RuntimeBuilder::default();
            runtime
                .handle(|query: Query| async move { Ok(Answer(query.0 * 2)) })
                .unwrap();
            let mut responder = RemoteResponder::new(
                broker.publisher([reply]).await.unwrap(),
                runtime.build(),
                [reply_alias],
            )
            .unwrap();
            responder.handle::<Query>().unwrap();
            let mut peer_host = Host::new(WAIT).unwrap();
            keep_running(&mut peer_host);
            responder
                .attach_rabbitmq(
                    &mut peer_host,
                    "rabbit-requests",
                    peer.connection.with_identifier_prefix(&prefix).unwrap(),
                    "requests".into(),
                    origin(CALLER),
                )
                .unwrap();
            assert_eq!(peer.startup(), StartupMethods::default());
            if suppressed {
                peer_host.suppress_external_startup();
            }
            let peer_stop = peer_host.handle();
            let peer_task = tokio::spawn(peer_host.run());
            while !app_stop.snapshot().ready || !peer_stop.snapshot().ready {
                sleep(Duration::from_millis(10)).await;
            }
            if normal_route.is_some() {
                let before_send = caller.startup();
                assert_eq!(before_send.confirm_select, 1, "{before_send:?}");
                assert_eq!(before_send.basic_consume, 1, "{before_send:?}");
                bus.send_to("observe", &Query(1), origin(CALLER))
                    .await
                    .unwrap();
                read_publication(&mut monitor, 1).await;
                assert_eq!(bus.invoke(Query(21), origin(CALLER)).await.unwrap().0, 42);
            } else {
                assert!(address.active_route().is_none());
                assert_eq!(app_stop.snapshot().services.len(), 1);
                assert_eq!(peer_stop.snapshot().services.len(), 1);
                assert!(matches!(
                    bus.send_to("observe", &Query(1), origin(CALLER)).await,
                    Err(BusError::Transport(TransportError::Rejected))
                ));
            }

            peer_stop.shutdown();
            app_stop.shutdown();
            peer_task.await.unwrap().unwrap();
            app_task.await.unwrap().unwrap();
            assert!(address.active_route().is_none());
            let caller_methods = if check_health && normal_route.is_some() {
                let startup = caller.startup();
                let connection = caller.connection.with_identifier_prefix(&prefix).unwrap();
                let publisher = connection.publisher([route("health", "observation")]).await.unwrap();
                let health = publisher.health("health").unwrap();
                assert_eq!(health.name, "health");
                assert_eq!(health.direction, EndpointDirection::Sending);
                assert_eq!(health.status, EndpointStatus::Available);
                assert_eq!(health.in_flight_limit, None);
                assert!(publisher.health("unknown").is_none());
                publisher.publish("health", &Envelope::encode(&Query(2)).unwrap()).await.unwrap();
                read_publication(&mut monitor, 2).await;
                caller.close().await;
                assert_eq!(connection.health(), TransportHealth::Disconnected);
                assert_eq!(publisher.health("health").unwrap().status, EndpointStatus::Unavailable);
                assert_eq!(broker.health(), TransportHealth::Connected);
                println!("publisher_available_before_disconnect=true publisher_unavailable_after_disconnect=true independent_connection_healthy=true");
                startup
            } else {
                caller.close().await
            };
            let peer_methods = peer.close().await;
            if let Some(returned) = normal_route {
                assert!(caller_methods.channel_open >= 2, "{caller_methods:?}");
                assert_eq!(caller_methods.confirm_select, 1, "{caller_methods:?}");
                assert!(caller_methods.queue_declare > 0, "{caller_methods:?}");
                assert_eq!(caller_methods.basic_consume, 1, "{caller_methods:?}");
                assert!(peer_methods.channel_open > 0, "{peer_methods:?}");
                assert_eq!(peer_methods.basic_consume, 1, "{peer_methods:?}");
                assert!(!queue_present(&uri, &returned.queue).await);
            } else {
                assert_eq!(caller_methods, StartupMethods::default());
                assert_eq!(peer_methods, StartupMethods::default());
            }
            println!("suppressed={suppressed} caller={caller_methods:?} peer={peer_methods:?}");
        }

        monitor.close().await.unwrap();
        for queue in ["requests", "observation"] {
            setup
                .remove_idle(&topology, ManagedResource::Queue(queue))
                .await
                .unwrap();
        }
        broker.close().await.unwrap();
    })
    .await
    .unwrap();
}
