//! Scoped handlers defer their node fanout to the public AfterCommit phase.
#![allow(clippy::unwrap_used)]

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use chrono::Utc;
use raddle::{
    RuntimeBuilder,
    wire::{Envelope, WireError, WireMessage},
};
use raddle_grpc::{AuthenticationError, GrpcBuilder, GrpcClient, Principal};
use raddle_host::{
    Host, PostgresBroadcastError, PostgresNodeBroadcast, PostgresNodeInbox, RestartPolicy,
    ServiceFailure,
};
use raddle_messaging::{
    BoxFuture, BusBuilder, LocalQueue, MessageContext, QueueMode, QueueSettings, TrustedOrigin,
    effects::HandlerOutput,
    scoped::{CommitReceipt, Failure, HandleFuture, LocalOnlyFlush, ScopedHandler},
};
use raddle_postgres::{
    Scope, Store,
    cluster::{AgentSpec, Cluster, ClusterOptions},
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::{
    net::TcpListener,
    sync::{Mutex, Notify, mpsc},
    time::timeout,
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Endpoint, Server};
use uuid::Uuid;

const NAMESPACE: &str = "node-broadcast-commit";
const PERMISSION: &str = "node.broadcast";
const WAIT: Duration = Duration::from_secs(15);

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

#[derive(Debug, thiserror::Error)]
enum UpdateError {
    #[error(transparent)]
    Sql(#[from] sqlx::Error),
    #[error(transparent)]
    Wire(#[from] WireError),
    #[error(transparent)]
    Broadcast(#[from] PostgresBroadcastError),
    #[error("catalog update refused")]
    Rejected,
    #[error("node fanout was incomplete")]
    Incomplete,
}

struct Catalog {
    local: PostgresNodeInbox,
    peers: BTreeMap<Uuid, GrpcClient>,
    bearer: String,
    entered: Notify,
    release: Notify,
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
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async move {
            let envelope = broadcast.take().ok_or(UpdateError::Incomplete)?;
            let report = self
                .local
                .broadcast(&envelope, &self.peers, &self.bearer, WAIT)
                .await?;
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

async fn peer_endpoint(
    host: &mut Host,
    inbox: &PostgresNodeInbox,
    caller: Uuid,
    token: Uuid,
) -> GrpcClient {
    let mut runtime = RuntimeBuilder::default();
    inbox.register(&mut runtime).unwrap();
    let mut grpc = GrpcBuilder::new(runtime.build(), move |credential: String| async move {
        if credential.parse::<Uuid>().ok() != Some(token) {
            return Err(AuthenticationError::Rejected);
        }
        Ok(Principal::new(NAMESPACE, &caller.to_string(), &[PERMISSION]).unwrap())
    });
    grpc.request::<PostgresNodeBroadcast>(PERMISSION).unwrap();
    let service = grpc.build();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let listener = Arc::new(Mutex::new(Some(listener)));
    host.service("control", RestartPolicy::NEVER, move |mut context| {
        let (service, listener) = (service.clone(), listener.clone());
        async move {
            Server::builder()
                .add_service(service)
                .serve_with_incoming_shutdown(
                    TcpListenerStream::new(listener.lock().await.take().unwrap()),
                    async move { context.cancelled().await },
                )
                .await
                .map_err(|_| ServiceFailure::Permanent)
        }
    })
    .unwrap();
    GrpcClient::new(
        Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect_lazy(),
    )
}

fn context(id: i32) -> MessageContext {
    MessageContext::new(
        TrustedOrigin::authenticated("catalog", "fixture", None).unwrap(),
        Envelope::encode(&Update(id)).unwrap(),
        Utc::now(),
    )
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
    let token = Uuid::new_v4();
    let (sent, mut observed) = mpsc::unbounded_channel();
    let mut local = Host::new(WAIT).unwrap();
    let mut remote = Host::new(WAIT).unwrap();
    let inbox = |host: &mut Host, cluster, node: raddle_postgres::cluster::Node, db: PgPool| {
        let id = node.instance();
        let sent = sent.clone();
        host.postgres_node_inbox(cluster, node, 4, move |envelope| {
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
    let route = peer_endpoint(&mut remote, &remote_inbox, caller.instance(), token).await;
    let catalog = Arc::new(Catalog {
        local: local_inbox,
        peers: BTreeMap::from([(peer.instance(), route)]),
        bearer: token.to_string(),
        entered: Notify::new(),
        release: Notify::new(),
    });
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
    assert!(observed.try_recv().is_err());
    catalog.release.notify_one();
    timeout(WAIT, commit)
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .post_commit
        .unwrap();
    let left = timeout(WAIT, observed.recv()).await.unwrap().unwrap();
    let right = timeout(WAIT, observed.recv()).await.unwrap().unwrap();
    let nodes = BTreeSet::from([left.0, right.0]);
    assert_eq!(nodes, BTreeSet::from([caller.instance(), peer.instance()]));
    assert_eq!(
        (left.1, left.2, left.3, left.4),
        (1, true, right.3, Some(cause))
    );
    assert_eq!((right.1, right.2, right.4), (1, true, Some(cause)));
    local_stop.shutdown();
    remote_stop.shutdown();
    timeout(WAIT, local_run).await.unwrap().unwrap().unwrap();
    timeout(WAIT, remote_run).await.unwrap().unwrap().unwrap();
    assert!(observed.try_recv().is_err());
    second.leave(&peer).await.unwrap();
    first.leave(&caller).await.unwrap();
    independent.close().await;
}
