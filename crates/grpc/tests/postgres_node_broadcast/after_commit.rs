//! Scoped handlers defer their node fanout to the public AfterCommit phase.

use std::{
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use chrono::Utc;
use raddle::{
    Event, EventDelivery, RuntimeBuilder, SubscriptionName,
    transport::{Transport, TransportError},
    wire::{Codecs, Envelope, WireError, WireMessage},
};
use raddle_grpc::{
    GrpcClient,
    postgres_agent::{
        NodeBroadcast, NodeBroadcastError, PostgresNodeInbox, PostgresNodeRoutes,
        broadcast_to_nodes,
    },
};
use raddle_host::{Host, HostHandle, RuntimeMode};
use raddle_messaging::{
    BoxFuture, BusBuilder, BusError, LocalBroadcast, LocalQueue, MessageBus, MessageContext,
    QueueMode, QueueSettings, TrustedOrigin,
    effects::HandlerOutput,
    scoped::{CommitReceipt, Failure, HandleFuture, LocalOnlyFlush, ScopedHandler},
};
use raddle_postgres::{
    DurabilityPass, DurabilityStore, JobStatus, RetryPolicy, Scope, Store,
    cluster::{AgentSpec, Cluster, ClusterOptions},
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::{
    sync::{Notify, mpsc},
    time::timeout,
};
use uuid::Uuid;

use super::{NAMESPACE, WAIT, serve};

#[derive(Serialize, Deserialize)]
struct Update(i32);
impl WireMessage for Update {
    const NAME: &'static str = "fixture.catalog-update";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct Invalidate(i32);
impl WireMessage for Invalidate {
    const NAME: &'static str = "fixture.cache-invalidate";
    const VERSION: u32 = 1;
}
impl Event for Invalidate {
    type Error = Infallible;
}

struct OrdinaryRoute;
impl Transport for OrdinaryRoute {
    fn preflight_publish(&self, _: &str, _: Option<&str>) -> Result<(), TransportError> {
        panic!("broadcast must bypass ordinary remote publication preflight")
    }

    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        panic!("broadcast must bypass ordinary remote publication")
    }
}

#[derive(Debug, thiserror::Error)]
enum UpdateError {
    #[error(transparent)]
    Sql(#[from] sqlx::Error),
    #[error(transparent)]
    Wire(#[from] WireError),
    #[error(transparent)]
    Broadcast(#[from] NodeBroadcastError),
    #[error("catalog update refused")]
    Rejected,
    #[error("node fanout was incomplete")]
    Incomplete,
}

struct Catalog {
    bus: MessageBus,
    host: HostHandle,
    local: PostgresNodeInbox,
    peers: BTreeMap<Uuid, GrpcClient>,
    bearer: String,
    broadcasts: AtomicUsize,
    entered: Notify,
    release: Notify,
}

impl Catalog {
    fn routes(&self) -> PostgresNodeRoutes<'_> {
        PostgresNodeRoutes {
            inbox: &self.local,
            peers: &self.peers,
            bearer: &self.bearer,
            rpc_timeout: WAIT,
        }
    }
}

impl ScopedHandler<Update> for Catalog {
    type Resources = Option<Envelope>;
    type Reply = ();
    type Error = UpdateError;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<Self::Resources, Self::Error>> {
        Box::pin(async { Ok(None) })
    }

    fn handle<'a>(
        &'a self,
        update: &'a Update,
        broadcast: &'a mut Self::Resources,
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> HandleFuture<'a, (), Self::Resources, Self::Error> {
        Box::pin(async move {
            sqlx::query("INSERT INTO catalog VALUES($1)")
                .bind(update.0)
                .execute(scope.connection())
                .await?;
            *broadcast =
                Some(context.outgoing(Envelope::encode(&Invalidate(update.0))?, &BTreeSet::new())?);
            if update.0 == -1 {
                return Err(UpdateError::Rejected);
            }
            if update.0 == 1 {
                self.entered.notify_one();
                self.release.notified().await;
            }
            Ok(HandlerOutput {
                reply: (),
                effects: Default::default(),
            })
        })
    }

    fn after_commit<'a>(
        &'a self,
        broadcast: &'a mut Self::Resources,
        _: &'a CommitReceipt,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async move {
            self.broadcasts.fetch_add(1, Ordering::SeqCst);
            let envelope = broadcast.take().ok_or(UpdateError::Incomplete)?;
            let broadcast = broadcast_to_nodes::<Invalidate>(
                &self.bus,
                &self.host,
                MessageContext::new(context.origin().clone(), envelope, context.now()),
                Some(self.routes()),
            )
            .await?;
            let NodeBroadcast::Cluster(report) = broadcast else {
                return Err(UpdateError::Incomplete);
            };
            if report.queued.len() != 2
                || !report.unconfirmed.is_empty()
                || !report.unrouted.is_empty()
            {
                return Err(UpdateError::Incomplete);
            }
            Ok(())
        })
    }
}

fn context(id: i32) -> MessageContext {
    MessageContext::new(
        TrustedOrigin::authenticated("catalog", "fixture", None).unwrap(),
        Envelope::encode(&Update(id)).unwrap(),
        Utc::now(),
    )
}

async fn check_local_modes(catalog: &Catalog, pool: &PgPool) {
    let parent = context(1);
    let prepared = parent
        .outgoing(
            Envelope::encode(&Invalidate(4))
                .unwrap()
                .with_header("tenant".into(), "untrusted".into())
                .unwrap(),
            &BTreeSet::new(),
        )
        .unwrap();
    let prepared_context =
        || MessageContext::new(parent.origin().clone(), prepared.clone(), parent.now());
    let mismatched = BusBuilder::serverless(RuntimeBuilder::default().build()).build();
    assert!(matches!(
        broadcast_to_nodes::<Invalidate>(
            &mismatched,
            &catalog.host,
            prepared_context(),
            Some(catalog.routes()),
        )
        .await,
        Err(NodeBroadcastError::Bus(BusError::Invalid(_)))
    ));

    for mode in [
        RuntimeMode::Balanced,
        RuntimeMode::Solo,
        RuntimeMode::Serverless,
        RuntimeMode::MediatorOnly,
        RuntimeMode::ProjectionWarmup,
        RuntimeMode::ServerlessWithOutbox,
    ] {
        let host = Host::with_mode(mode, WAIT).unwrap();
        let (send, mut received) = mpsc::unbounded_channel();
        let mut runtime = RuntimeBuilder::default();
        runtime
            .subscribe(
                SubscriptionName::try_new("local").unwrap(),
                move |delivery: EventDelivery<Invalidate>| {
                    send.send(delivery.message().0).unwrap();
                    async { Ok(()) }
                },
            )
            .unwrap();
        let mut builder = match mode {
            RuntimeMode::Serverless => BusBuilder::serverless(runtime.build()),
            // Deliberately pair a managed bus with refusing hosts: host mode
            // must prevent delivery even if the bus accepts messaging.
            _ => BusBuilder::new(runtime.build()),
        };
        builder.remote("external", OrdinaryRoute).unwrap();
        builder.route::<Invalidate>("external").unwrap();
        let result = broadcast_to_nodes::<Invalidate>(
            &builder.build(),
            &host.handle(),
            prepared_context(),
            (mode != RuntimeMode::Balanced).then(|| catalog.routes()),
        )
        .await;
        match mode {
            RuntimeMode::MediatorOnly => assert!(matches!(
                result,
                Err(NodeBroadcastError::Bus(BusError::MessagingDisabled))
            )),
            // Warmup is refused; a managed bus cannot substitute for the
            // store-bound ServerlessWithOutbox bus.
            RuntimeMode::ProjectionWarmup | RuntimeMode::ServerlessWithOutbox => {
                assert!(matches!(
                    result,
                    Err(NodeBroadcastError::Bus(BusError::Invalid(_)))
                ));
            }
            _ => {
                let NodeBroadcast::Local(LocalBroadcast::Invoked(report)) = result.unwrap() else {
                    panic!("expected typed local delivery in {mode:?}");
                };
                assert!(report.is_success());
                assert_eq!(report.outcomes().len(), 1);
                assert_eq!(received.try_recv().unwrap(), 4);
            }
        }
        assert!(received.try_recv().is_err());
    }

    let mut solo = Host::with_mode(RuntimeMode::Solo, WAIT).unwrap();
    let (queue, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 4,
        parallelism: 1,
    })
    .unwrap();
    runner.attach(&mut solo, "local").unwrap();
    let (send, mut received) = mpsc::unbounded_channel();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.local("local", queue).unwrap();
    builder
        .handle("local", move |Invalidate(value): Invalidate, context| {
            let send = send.clone();
            async move {
                send.send((
                    value,
                    context.origin().clone(),
                    context.envelope().to_vec().unwrap(),
                ))
                .unwrap();
                Ok(())
            }
        })
        .unwrap();
    builder.route::<Invalidate>("local").unwrap();
    builder.remote("external", OrdinaryRoute).unwrap();
    builder.route::<Invalidate>("external").unwrap();
    let solo_handle = solo.handle();
    let solo_run = tokio::spawn(solo.run());
    assert!(matches!(
        broadcast_to_nodes::<Invalidate>(
            &builder.build(),
            &solo_handle,
            prepared_context(),
            Some(catalog.routes()),
        )
        .await
        .unwrap(),
        NodeBroadcast::Local(LocalBroadcast::Admitted)
    ));
    assert_eq!(
        timeout(WAIT, received.recv()).await.unwrap().unwrap(),
        (4, parent.origin().clone(), prepared.to_vec().unwrap())
    );
    solo_handle.shutdown();
    timeout(WAIT, solo_run).await.unwrap().unwrap().unwrap();
    assert!(received.try_recv().is_err());
    check_serverless_outbox_broadcast(catalog, pool, prepared_context()).await;
}

async fn check_serverless_outbox_broadcast(
    catalog: &Catalog,
    pool: &PgPool,
    context: MessageContext,
) {
    let host = Host::with_mode(RuntimeMode::ServerlessWithOutbox, WAIT).unwrap();
    let handle = host.handle();
    let store = Store::new(pool.clone());
    let policy = RetryPolicy::default();
    let mut builder = BusBuilder::serverless_with_outbox(
        RuntimeBuilder::default().build(),
        &handle,
        store.clone(),
        policy,
    )
    .unwrap();
    builder.serverless_local("outbox-local").unwrap();
    builder.route::<Invalidate>("outbox-local").unwrap();
    builder.remote("external", OrdinaryRoute).unwrap();
    builder.route::<Invalidate>("external").unwrap();
    let bus = builder.build();
    let envelope = context.envelope().clone();
    let tenant = context.origin().tenant().to_owned();
    let (send, mut received) = mpsc::unbounded_channel();
    let mut pass = DurabilityPass::new(store.clone(), bus.outbox_transport(), policy);
    pass.inbox()
        .handle::<Invalidate, _>("outbox-local", Codecs::default(), move |invalidate, _| {
            let send = send.clone();
            Box::pin(async move {
                send.send(invalidate.0).unwrap();
                Ok(())
            })
        })
        .unwrap();
    assert!(matches!(
        broadcast_to_nodes::<Invalidate>(&bus, &handle, context, Some(catalog.routes()))
            .await
            .unwrap(),
        NodeBroadcast::Local(LocalBroadcast::Admitted)
    ));
    assert!(handle.snapshot().services.is_empty());
    assert!(received.try_recv().is_err());
    let rows: Vec<(Uuid, String, String, String, Vec<u8>)> = sqlx::query_as(
        "SELECT id, tenant, destination, kind::text, envelope FROM raddle_jobs WHERE message_id=$1",
    )
    .bind(envelope.id())
    .fetch_all(pool)
    .await
    .unwrap();
    let [(job, stored_tenant, destination, kind, bytes)] = rows.as_slice() else {
        panic!("expected exactly one local custody row");
    };
    assert_eq!(stored_tenant, &tenant);
    assert_eq!(
        (destination.as_str(), kind.as_str()),
        ("outbox-local", "local")
    );
    assert_eq!(bytes, &envelope.to_vec().unwrap());
    handle
        .run_durability_pass(
            &[DurabilityStore {
                name: "broadcast",
                pass: &pass,
                retention: None,
                extensions: &[],
            }],
            4,
            WAIT,
        )
        .await
        .unwrap();
    assert_eq!(received.try_recv().unwrap(), 4);
    assert!(received.try_recv().is_err());
    let completed = store.inspect(&tenant, *job).await.unwrap().unwrap();
    assert_eq!(
        (completed.status, completed.attempts),
        (JobStatus::Completed, 1)
    );
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL and loopback gRPC"]
async fn only_a_committed_scoped_update_broadcasts_to_itself_and_the_live_peer(pool: PgPool) {
    sqlx::raw_sql(
        "CREATE TABLE allowed(id integer PRIMARY KEY);
         INSERT INTO allowed VALUES(-1),(1);
         CREATE TABLE catalog(
             id integer PRIMARY KEY REFERENCES allowed(id) DEFERRABLE INITIALLY DEFERRED
         );",
    )
    .execute(&pool)
    .await
    .unwrap();
    let options = ClusterOptions::new(
        NAMESPACE,
        &["worker"],
        vec![AgentSpec::new("ordinary", "worker").unwrap()],
    )
    .unwrap();
    let independent = PgPoolOptions::new()
        .max_connections(4)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let first = Cluster::connect(pool.clone(), options.clone())
        .await
        .unwrap();
    let second = Cluster::connect(independent.clone(), options)
        .await
        .unwrap();
    let caller = first.register("caller", &["worker"]).await.unwrap();
    let peer = second.register("peer", &["worker"]).await.unwrap();
    let bearer = Uuid::new_v4().to_string();
    let (sent, mut observed) = mpsc::unbounded_channel();
    let mut local = Host::new(WAIT).unwrap();
    let mut remote = Host::new(WAIT).unwrap();
    let inbox = |host: &mut Host, cluster, node: raddle_postgres::cluster::Node, db: PgPool| {
        let id = node.instance();
        let sent = sent.clone();
        PostgresNodeInbox::attach(host, cluster, node, 4, move |envelope| {
            let (db, sent) = (db.clone(), sent.clone());
            async move {
                let Invalidate(id_to_check) = envelope.decode().unwrap();
                let visible: bool =
                    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM catalog WHERE id=$1)")
                        .bind(id_to_check)
                        .fetch_one(&db)
                        .await
                        .unwrap();
                sent.send((
                    id,
                    id_to_check,
                    visible,
                    envelope.id(),
                    envelope.causation_id(),
                ))
                .unwrap();
                Ok(())
            }
        })
        .unwrap()
    };
    let local_inbox = inbox(&mut local, first.clone(), caller.clone(), pool.clone());
    let remote_inbox = inbox(
        &mut remote,
        second.clone(),
        peer.clone(),
        independent.clone(),
    );
    let route = serve(
        &mut remote,
        &remote_inbox,
        vec![(bearer.clone(), caller.instance())],
    )
    .await;
    let (queue, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 4,
        parallelism: 1,
    })
    .unwrap();
    runner.attach(&mut local, "executions").unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.execution_queue(queue).unwrap();
    let bus = builder.build();
    let local_stop = local.handle();
    let remote_stop = remote.handle();
    let catalog = Arc::new(Catalog {
        bus: bus.clone(),
        host: local_stop.clone(),
        local: local_inbox,
        peers: BTreeMap::from([(peer.instance(), route)]),
        bearer,
        broadcasts: AtomicUsize::new(0),
        entered: Notify::new(),
        release: Notify::new(),
    });
    let local_run = tokio::spawn(local.run());
    let remote_run = tokio::spawn(remote.run());
    let store = Store::new(pool.clone());
    let execute = |id| {
        bus.execute::<Update, _>(
            catalog.clone(),
            context(id),
            store.clone(),
            Arc::new(LocalOnlyFlush),
        )
    };
    assert!(matches!(
        execute(-1).await,
        Err(Failure::Handler(UpdateError::Rejected))
    ));
    assert!(matches!(execute(2).await, Err(Failure::Database(_))));
    assert_eq!(catalog.broadcasts.load(Ordering::SeqCst), 0);
    assert!(observed.try_recv().is_err());

    let success = context(1);
    let cause = success.envelope().id();
    let handle = catalog.clone();
    let commit = tokio::spawn(async move {
        bus.execute::<Update, _>(handle, success, store, Arc::new(LocalOnlyFlush))
            .await
    });
    timeout(WAIT, catalog.entered.notified()).await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM catalog")
        .fetch_one(&independent)
        .await
        .unwrap();
    assert_eq!(count, 0);
    assert_eq!(catalog.broadcasts.load(Ordering::SeqCst), 0);
    assert!(observed.try_recv().is_err());
    catalog.release.notify_one();
    timeout(WAIT, commit)
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .post_commit
        .unwrap();
    assert_eq!(catalog.broadcasts.load(Ordering::SeqCst), 1);
    let left = timeout(WAIT, observed.recv()).await.unwrap().unwrap();
    let right = timeout(WAIT, observed.recv()).await.unwrap().unwrap();
    let nodes = BTreeSet::from([left.0, right.0]);
    assert_eq!(nodes, BTreeSet::from([caller.instance(), peer.instance()]));
    assert_eq!(
        (left.1, left.2, left.3, left.4),
        (1, true, right.3, Some(cause))
    );
    assert_eq!((right.1, right.2, right.4), (1, true, Some(cause)));
    check_local_modes(&catalog, &pool).await;
    local_stop.shutdown();
    remote_stop.shutdown();
    timeout(WAIT, local_run).await.unwrap().unwrap().unwrap();
    timeout(WAIT, remote_run).await.unwrap().unwrap().unwrap();
    assert!(observed.try_recv().is_err());
    second.leave(&peer).await.unwrap();
    first.leave(&caller).await.unwrap();
    independent.close().await;
}
