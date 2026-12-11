use std::io;

use raddle::transport::{Transport, TransportError};
use raddle_messaging::BoxFuture;
use raddle_messaging::effects::{Effect, Effects, HandlerOutput};
use raddle_messaging::scoped::{
    CommitReceipt, Completion, ConfirmedFlush, HandleFuture, ScopedHandler,
};
use raddle_postgres::{JobStatus, OutboxWorker, RetryPolicy, Scope, Store};
use sqlx::PgPool;
use tokio::sync::Semaphore;

use super::*;

const DESTINATION: &str = "order-events";
const COMMITTED_ORDER: u32 = 42;
const UNCOMMITTABLE_ORDER: u32 = 43;

struct ScopedOrder {
    store: Store,
    completed: mpsc::Sender<Completion>,
}

impl ScopedHandler<OrderRequest> for ScopedOrder {
    type Resources = ();
    type Reply = ();
    type Error = io::Error;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), io::Error>> {
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        request: &'a OrderRequest,
        _: &'a mut (),
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> HandleFuture<'a, (), (), io::Error> {
        Box::pin(async move {
            // The FK is deferred: 43 stages the same work as 42, but SQL
            // rejects the commit. Neither its effect nor its reply may send.
            sqlx::query("INSERT INTO orders(number) VALUES ($1)")
                .bind(i64::from(request.number))
                .execute(scope.connection())
                .await
                .map_err(io::Error::other)?;
            let outgoing = context
                .returned(
                    &OrderNotice {
                        number: request.number,
                        text: "committed effect".into(),
                    },
                    true,
                )
                .map_err(io::Error::other)?;
            Ok(HandlerOutput {
                reply: (),
                effects: Effects::returned(Effect::Outgoing(outgoing)).map_err(io::Error::other)?,
            })
        })
    }

    fn after_commit<'a>(
        &'a self,
        _: &'a mut (),
        receipt: &'a CommitReceipt,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), io::Error>> {
        Box::pin(async move {
            let [(id, destination)] = receipt.remote.as_slice() else {
                return Err(io::Error::other(
                    "expected exactly one confirmed remote effect",
                ));
            };
            assert_eq!(destination, DESTINATION);
            let job = self
                .store
                .inspect(&receipt.tenant, *id)
                .await
                .map_err(io::Error::other)?
                .unwrap();
            assert_eq!(job.status, JobStatus::Completed);
            let order = context
                .envelope()
                .decode::<OrderRequest>()
                .map_err(io::Error::other)?;
            respond_to_caller(
                context,
                &OrderNotice {
                    number: order.number,
                    text: "reply after confirmed flush".into(),
                },
            )
            .map_err(io::Error::other)
        })
    }

    fn finally<'a>(
        &'a self,
        completion: Completion,
        _: &'a mut (),
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), io::Error>> {
        Box::pin(async move {
            self.completed
                .try_send(completion)
                .map_err(io::Error::other)
        })
    }
}

#[derive(Clone)]
struct ConfirmedBroadcast {
    pool: PgPool,
    hub: Hub,
    observed: mpsc::Sender<uuid::Uuid>,
    confirm: Arc<Semaphore>,
}

impl Transport for ConfirmedBroadcast {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        assert_eq!(destination, DESTINATION);
        let notice = envelope.decode::<OrderNotice>().unwrap();
        let committed: Vec<i64> = sqlx::query_scalar("SELECT number FROM orders ORDER BY number")
            .fetch_all(&self.pool)
            .await
            .unwrap();
        assert_eq!(committed, [i64::from(notice.number)]);
        assert_eq!(notice.number, COMMITTED_ORDER);
        assert_eq!(self.hub.publish(envelope).unwrap(), 2);
        self.observed.try_send(envelope.id()).unwrap();
        // The fixture confirms the send only after both peers actually handle
        // the broadcast. Until then the outbox worker has not settled the job.
        self.confirm.acquire().await.unwrap().forget();
        Ok(())
    }
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn scoped_handler_replies_to_original_socket_after_confirmed_flush(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    timeout(WAIT, async {
        sqlx::raw_sql(
            "CREATE TABLE allowed_orders (number bigint PRIMARY KEY);
             INSERT INTO allowed_orders VALUES (42);
             CREATE TABLE orders (
                 number bigint PRIMARY KEY REFERENCES allowed_orders(number)
                     DEFERRABLE INITIALLY DEFERRED
             );",
        )
        .execute(&pool)
        .await
        .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let hub = Hub::new("order-service").unwrap();
        let (requests, runner) = queue(QueueMode::Buffered);
        let (outgoing, mut effects) = mpsc::channel(2);
        let (completed, mut outcomes) = mpsc::channel(2);
        let transport = ConfirmedBroadcast {
            pool: pool.clone(),
            hub: hub.clone(),
            observed: outgoing,
            confirm: Arc::new(Semaphore::new(0)),
        };
        let policy = RetryPolicy::default();
        let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
        bus.local("orders", requests).unwrap();
        bus.route::<OrderRequest>("orders").unwrap();
        bus.remote(DESTINATION, transport.clone()).unwrap();
        bus.route::<OrderNotice>(DESTINATION).unwrap();
        bus.scoped::<OrderRequest, _>(
            "orders",
            Arc::new(ScopedOrder { store: store.clone(), completed }),
            store.clone(),
            Arc::new(ConfirmedFlush::new(store.clone(), transport.clone(), policy)),
        )
        .unwrap();
        let origin = TrustedOrigin::authenticated("orders", "configured-hub", None).unwrap();
        let router = Router::new().nest(
            "/orders",
            hub.router_with_ingress::<OrderRequest>(bus.build()).layer(Extension(origin)),
        );
        let mut host = Host::new(Duration::from_secs(5)).unwrap();
        runner.attach(&mut host, "orders").unwrap();
        register_hub(&mut host, listener, router);
        let shutdown = host.handle();
        let hosted = tokio::spawn(host.run());
        let endpoint =
            ClientEndpoint::new(&format!("http://{address}/orders"), "orders-app").unwrap();
        let (caller_bus, mut caller_seen) = client_bus();
        let (sibling_bus, mut sibling_seen) = client_bus();
        let caller_origin = TrustedOrigin::authenticated("orders", "caller", None).unwrap();
        let sibling_origin = TrustedOrigin::authenticated("orders", "sibling", None).unwrap();
        let mut caller = endpoint.connect_with_ingress::<OrderNotice>(caller_bus, caller_origin.clone()).await.unwrap();
        let mut sibling = endpoint.connect_with_ingress::<OrderNotice>(sibling_bus, sibling_origin).await.unwrap();

        let failed = Envelope::encode(&OrderRequest { number: UNCOMMITTABLE_ORDER }).unwrap();
        caller.publish(&failed).await.unwrap();
        assert_eq!(outcomes.recv().await, Some(Completion::Failed));
        assert!(effects.try_recv().is_err());
        assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs").fetch_one(&pool).await.unwrap(), 0);
        println!("deferred commit rejection emitted neither a staged job nor an after-commit reply");

        let request = Envelope::encode(&OrderRequest { number: COMMITTED_ORDER }).unwrap();
        caller.publish(&request).await.unwrap();
        let effect_id = effects.recv().await.unwrap();
        for (peer, seen) in [(&mut caller, &mut caller_seen), (&mut sibling, &mut sibling_seen)] {
            peer.receive().await.unwrap();
            let (notice, context) = seen.try_recv().unwrap();
            assert_eq!(notice.number, COMMITTED_ORDER);
            assert_eq!(notice.text, "committed effect");
            assert_eq!(context.envelope().id(), effect_id);
            assert_eq!(context.envelope().correlation_id(), Some(request.id()));
        }
        {
            let receive = caller.receive();
            tokio::pin!(receive);
            tokio::select! {
                result = &mut receive => panic!("caller received a reply before outbox confirmation: {result:?}"),
                () = sleep(Duration::from_millis(50)) => {}
            }
            assert!(outcomes.try_recv().is_err());
            transport.confirm.add_permits(1);
            receive.await.unwrap();
        }
        assert_eq!(outcomes.recv().await, Some(Completion::Committed));
        let (reply, context) = caller_seen.try_recv().unwrap();
        assert_eq!(reply.number, COMMITTED_ORDER);
        assert_eq!(reply.text, "reply after confirmed flush");
        assert_eq!(context.origin(), &caller_origin);
        assert_eq!(context.envelope().correlation_id(), Some(request.id()));
        assert_ne!(context.envelope().id(), effect_id);
        println!("confirmed outbox completion preceded the typed reply to the original caller");

        let worker = OutboxWorker::new(store, transport, policy);
        assert_eq!(worker.run_once_for(DESTINATION, 1).await.unwrap(), 0);
        assert!(effects.try_recv().is_err());
        let control = Envelope::encode(&OrderNotice { number: 0, text: "still live".into() }).unwrap();
        {
            let receive = sibling.receive();
            tokio::pin!(receive);
            tokio::select! {
                result = &mut receive => panic!("sibling received the reply or a duplicate effect: {result:?}"),
                () = sleep(Duration::from_millis(50)) => {}
            }
            assert_eq!(hub.publish(&control).unwrap(), 2);
            receive.await.unwrap();
        }
        assert_eq!(sibling_seen.try_recv().unwrap().1.envelope().id(), control.id());
        caller.receive().await.unwrap();
        assert_eq!(caller_seen.try_recv().unwrap().1.envelope().id(), control.id());
        println!("a second outbox pass sent nothing; the sibling received only the effect and live control");
        shutdown.shutdown();
        caller.close().await.unwrap();
        sibling.close().await.unwrap();
        hosted.await.unwrap().unwrap();
        drop(TcpListener::bind(address).await.unwrap());
        pool.close().await;
    })
    .await
    .unwrap();
}
