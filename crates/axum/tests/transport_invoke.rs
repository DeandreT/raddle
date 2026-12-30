//! Loopback native inline invocation and optional PostgreSQL commit proof.
#![cfg(feature = "transport-client")]
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::http::{HeaderMap, StatusCode, header};
use raddle::RuntimeBuilder;
use raddle::grouping::{Dispatch, GroupId};
use raddle::wire::{Envelope, WireMessage};
use raddle_axum::transport::{
    INVOKE_CONTENT_TYPE, INVOKE_PATH, InvokeClient, InvokeEndpoint, InvokeError, InvokeIngress,
};
use raddle_axum::{ApiError, Authenticated, Permission, Principal};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

const WAIT: Duration = Duration::from_secs(8);

#[derive(Deserialize, Serialize)]
struct Command(String);

#[derive(Debug, Deserialize, Serialize)]
struct Reply(String);

#[derive(Debug, thiserror::Error)]
#[error("private handler diagnostic")]
struct Refusal;

impl raddle::Request for Command {
    type Reply = Reply;
    type Error = Refusal;
}

impl WireMessage for Command {
    const NAME: &'static str = "fixture.http-invoke";
    const VERSION: u32 = 1;
}

impl WireMessage for Reply {
    const NAME: &'static str = "fixture.http-reply";
    const VERSION: u32 = 1;
}

fn authenticate(headers: &HeaderMap) -> Result<Principal, ApiError> {
    assert!(headers.get("raddle-tenant").is_none());
    match headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
    {
        Some("Bearer operations") => {
            Principal::try_new("tenant-one", "operator", [Permission::Invoke])
        }
        Some("Bearer guest") => Principal::try_new("tenant-two", "guest", [Permission::Invoke]),
        _ => Err(ApiError::unauthorized()),
    }
}

async fn serve(router: Router) -> (String, oneshot::Sender<()>, JoinHandle<std::io::Result<()>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let (stop, stopped) = oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
    });
    (origin, stop, server)
}

fn client(origin: &str, bearer: &str, timeout: Duration) -> InvokeClient {
    InvokeClient::new(
        [(
            "orders".into(),
            InvokeEndpoint::new(origin, bearer, "tenant-one").unwrap(),
        )],
        timeout,
    )
    .unwrap()
}

fn envelope(value: &str) -> Envelope {
    Envelope::encode(&Command(value.into()))
        .unwrap()
        .with_header("tenant".into(), "untrusted".into())
        .unwrap()
}

#[tokio::test]
async fn inline_socket_uses_verified_identity_and_reports_refusal_failure_and_deadline() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let mut runtime = RuntimeBuilder::default();
    runtime
        .handle(move |request: Authenticated<Command>| {
            let counted = Arc::clone(&counted);
            async move {
                counted.fetch_add(1, Ordering::SeqCst);
                let (principal, Command(value)) = request.into_parts();
                match value.as_str() {
                    "refused" => Err(Refusal),
                    "park" => std::future::pending().await,
                    _ => Ok(Reply(format!(
                        "{}/{}/{value}",
                        principal.tenant(),
                        principal.subject()
                    ))),
                }
            }
        })
        .unwrap();
    let mut ingress = InvokeIngress::new(authenticate)
        .with_limits(2, Duration::from_millis(500))
        .unwrap();
    ingress
        .request::<Command>(runtime.build(), |principal| {
            principal.subject() == "operator"
        })
        .unwrap();
    let (origin, stop, server) = serve(ingress.build().unwrap()).await;
    let sender = client(&origin, "operations", WAIT);
    let request = envelope("ok");
    let grouped = envelope("must-not-run")
        .with_dispatch(Dispatch::resolved(Some(GroupId::new("orders")), None))
        .unwrap();
    assert_eq!(
        sender
            .invoke::<Reply>("orders", "tenant-one", &grouped)
            .await
            .unwrap_err(),
        InvokeError::Invalid
    );
    let refusal = reqwest::Client::builder()
        .no_proxy()
        .timeout(WAIT)
        .build()
        .unwrap()
        .post(format!("{origin}{INVOKE_PATH}"))
        .bearer_auth("operations")
        .header(header::CONTENT_TYPE, INVOKE_CONTENT_TYPE)
        .header("raddle-reply-contract", Reply::NAME)
        .body(grouped.to_vec().unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(refusal.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        sender
            .invoke::<Reply>("orders", "tenant-two", &request)
            .await
            .unwrap_err(),
        InvokeError::Invalid
    );
    assert_eq!(
        client(&origin, "guest", WAIT)
            .invoke::<Reply>("orders", "tenant-one", &request)
            .await
            .unwrap_err(),
        InvokeError::Refused
    );
    assert_eq!(
        sender
            .invoke::<Command>("orders", "tenant-one", &request)
            .await
            .err(),
        Some(InvokeError::Refused)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        sender
            .invoke::<Reply>("orders", "tenant-one", &request)
            .await
            .unwrap()
            .0,
        "tenant-one/operator/ok"
    );
    assert_eq!(
        sender
            .invoke::<Reply>("orders", "tenant-one", &envelope("refused"))
            .await
            .unwrap_err(),
        InvokeError::Handler
    );
    assert_eq!(
        sender
            .invoke::<Reply>("orders", "tenant-one", &envelope("park"))
            .await
            .unwrap_err(),
        InvokeError::Deadline
    );
    assert_eq!(
        sender
            .invoke::<Reply>("orders", "tenant-one", &request)
            .await
            .unwrap()
            .0,
        "tenant-one/operator/ok"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    stop.send(()).unwrap();
    tokio::time::timeout(WAIT, server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[cfg(feature = "transport-cloudevents")]
#[tokio::test]
async fn structured_http_request_requires_explicit_mapping_and_keeps_the_native_reply() {
    use std::collections::BTreeMap;

    use raddle_axum::transport::CLOUD_EVENT_CONTENT_TYPE;
    use raddle_serialization::cloudevents::{Aliases, EventMetadata, Mapper, NativeIdentity};
    use raddle_serialization::{EndpointCodecs, Error, Limits, Registry};

    let mapping = || {
        let mut codecs = Registry::default();
        codecs.json::<Command>().unwrap();
        let codecs = EndpointCodecs::new(Arc::new(codecs), Limits::default()).unwrap();
        let mut aliases = Aliases::default();
        aliases.register::<Command>("urn:test:submit:v1").unwrap();
        Mapper::new(Arc::new(codecs), aliases, Limits::default(), |event| {
            if event.source != "/fixture/orders" {
                return Err(Error::Projection);
            }
            Ok(NativeIdentity {
                id: event.id.parse().map_err(|_| Error::Projection)?,
                created_at: event.time.ok_or(Error::Projection)?,
            })
        })
        .unwrap()
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let mut runtime = RuntimeBuilder::default();
    runtime
        .handle(move |request: Authenticated<Command>| {
            let counted = counted.clone();
            async move {
                counted.fetch_add(1, Ordering::SeqCst);
                let (principal, Command(value)) = request.into_parts();
                Ok(Reply(format!("{}/{value}", principal.tenant())))
            }
        })
        .unwrap();
    let runtime = runtime.build();
    let mut ingress = InvokeIngress::new(authenticate).with_cloud_events(mapping());
    ingress
        .request::<Command>(runtime.clone(), |principal| {
            principal.subject() == "operator"
        })
        .unwrap();
    let (origin, stop, server) = serve(ingress.build().unwrap()).await;
    let sender = client(&origin, "operations", WAIT);
    let request = Envelope::encode(&Command("through-ce".into())).unwrap();
    let external = EventMetadata {
        id: request.id().to_string(),
        source: "/fixture/orders".into(),
        event_type: "urn:test:submit:v1".into(),
        time: Some(request.created_at()),
        subject: None,
        dataschema: None,
        extensions: BTreeMap::new(),
    };
    let mapper = mapping();
    let response = sender
        .invoke_cloud_event::<Reply>("orders", "tenant-one", &request, &mapper, &external)
        .await
        .unwrap();
    assert_eq!(response.0, "tenant-one/through-ce");
    assert_eq!(
        client(&origin, "guest", WAIT)
            .invoke_cloud_event::<Reply>("orders", "tenant-one", &request, &mapper, &external)
            .await
            .unwrap_err(),
        InvokeError::Refused
    );
    let with_header = request
        .clone()
        .with_header("custom".into(), "keep".into())
        .unwrap();
    assert_eq!(
        sender
            .invoke_cloud_event::<Reply>("orders", "tenant-one", &with_header, &mapper, &external)
            .await
            .unwrap_err(),
        InvokeError::Invalid
    );
    let mut forged: serde_json::Value =
        serde_json::from_slice(&mapper.encode_structured(&request, &external).unwrap()).unwrap();
    forged["tenant"] = serde_json::json!("tenant-two");
    let refused = reqwest::Client::builder()
        .no_proxy()
        .timeout(WAIT)
        .build()
        .unwrap()
        .post(format!("{origin}{INVOKE_PATH}"))
        .bearer_auth("operations")
        .header("content-type", CLOUD_EVENT_CONTENT_TYPE)
        .header("raddle-reply-contract", Reply::NAME)
        .body(serde_json::to_vec(&forged).unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(refused.status(), 400);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        sender
            .invoke::<Reply>("orders", "tenant-one", &request)
            .await
            .unwrap()
            .0,
        "tenant-one/through-ce"
    );
    stop.send(()).unwrap();
    tokio::time::timeout(WAIT, server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    let mut native_only = InvokeIngress::new(authenticate);
    native_only.request::<Command>(runtime, |_| true).unwrap();
    let (origin, stop, server) = serve(native_only.build().unwrap()).await;
    assert_eq!(
        client(&origin, "operations", WAIT)
            .invoke_cloud_event::<Reply>("orders", "tenant-one", &request, &mapper, &external)
            .await
            .unwrap_err(),
        InvokeError::Refused
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    stop.send(()).unwrap();
    tokio::time::timeout(WAIT, server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[cfg(feature = "transport-messaging")]
mod scoped {
    use super::*;
    use raddle_axum::transport::{BatchEndpoint, TransportClient};
    use raddle_host::Host;
    use raddle_messaging::effects::{Effect, HandlerOutput};
    use raddle_messaging::scoped::{LocalOnlyFlush, ScopedHandler};
    use raddle_messaging::{
        BoxFuture, BusBuilder, LocalQueue, MessageContext, QueueMode, QueueSettings, TrustedOrigin,
    };
    use raddle_postgres::{Scope, Store};
    use sqlx::PgPool;
    use tokio::sync::Notify;

    struct Member {
        name: &'static str,
        starts: Arc<AtomicUsize>,
    }

    impl ScopedHandler<Command> for Member {
        type Resources = ();
        type Reply = Reply;
        type Error = Refusal;

        fn create<'a>(
            &'a self,
            _: &'a mut Scope<'static>,
            _: &'a MessageContext,
        ) -> BoxFuture<'a, Result<(), Refusal>> {
            self.starts.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }

        fn handle<'a>(
            &'a self,
            command: &'a Command,
            _: &'a mut (),
            scope: &'a mut Scope<'static>,
            context: &'a MessageContext,
        ) -> BoxFuture<'a, Result<HandlerOutput<Reply, ()>, Refusal>> {
            Box::pin(async move {
                assert_eq!(context.origin().tenant(), "tenant-one");
                assert_eq!(context.origin().source(), "operator");
                let child = context.envelope();
                assert_ne!(child.causation_id(), Some(child.id()));
                sqlx::query("INSERT INTO selected_http VALUES ($1, $2)")
                    .bind(child.causation_id().unwrap())
                    .bind(self.name)
                    .execute(scope.connection())
                    .await
                    .unwrap();
                if command.0 == "reject" {
                    return Err(Refusal);
                }
                Ok(HandlerOutput::reply(Reply(format!(
                    "{}:{}",
                    self.name, command.0
                ))))
            })
        }
    }

    #[sqlx::test(migrations = "../postgres/migrations")]
    #[ignore = "requires loopback and disposable local PostgreSQL via DATABASE_URL"]
    async fn socket_returns_only_the_selected_group_reply(pool: PgPool) {
        use raddle_messaging::composition::{Group, Then};
        use raddle_messaging::handler_routing::HandlerSet;

        sqlx::query(
            "CREATE TABLE selected_http(request_id uuid PRIMARY KEY, member text NOT NULL)",
        )
        .execute(&pool)
        .await
        .unwrap();
        for producers in [0, 2, 1] {
            let starts = [Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))];
            let member = |index: usize, name: &'static str, projects| {
                let group = Group::new(
                    name,
                    Arc::new(Member {
                        name,
                        starts: starts[index].clone(),
                    }),
                );
                if projects {
                    group
                        .project_reply::<Command, Reply>(|answer| answer)
                        .unwrap()
                } else {
                    group
                }
            };
            let chain = Then::new(
                member(0, "audit", producers == 2),
                member(1, "answer", producers != 0),
            );
            let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
            let mut host = Host::new(WAIT).unwrap();
            let (queue, runner) = LocalQueue::new(QueueSettings {
                mode: QueueMode::Buffered,
                capacity: 4,
                parallelism: 1,
            })
            .unwrap();
            builder.execution_queue(queue).unwrap();
            runner.attach(&mut host, "http-execution").unwrap();
            let (dispatch, plan) = HandlerSet::<Command, _>::new(chain)
                .register_ordered(
                    &mut builder,
                    "orders",
                    Store::new(pool.clone()),
                    Arc::new(LocalOnlyFlush),
                )
                .unwrap();
            for (name, _, runner) in dispatch.owners.local {
                runner.attach(&mut host, &name).unwrap();
            }
            let mut ingress = InvokeIngress::new(authenticate);
            ingress
                .scoped_reply::<Command, Reply, _>(builder.build(), plan, |p| {
                    p.subject() == "operator"
                })
                .unwrap();
            let shutdown = host.handle();
            let task = tokio::spawn(host.run());
            let (origin, stop, server) = serve(ingress.build().unwrap()).await;
            let invoker = client(&origin, "operations", WAIT);
            let request = envelope("question");
            assert!(matches!(
                client(&origin, "guest", WAIT)
                    .invoke::<Reply>("orders", "tenant-one", &request)
                    .await,
                Err(InvokeError::Refused)
            ));
            assert!(matches!(
                invoker
                    .invoke::<Command>("orders", "tenant-one", &request)
                    .await,
                Err(InvokeError::Refused)
            ));
            assert_eq!(starts[1].load(Ordering::SeqCst), 0);
            let result = invoker
                .invoke::<Reply>("orders", "tenant-one", &request)
                .await;
            if producers == 1 {
                assert_eq!(result.unwrap().0, "answer:question");
                assert!(matches!(
                    invoker
                        .invoke::<Reply>("orders", "tenant-one", &envelope("reject"))
                        .await,
                    Err(InvokeError::Handler)
                ));
                assert_eq!(starts[1].load(Ordering::SeqCst), 2);
            } else {
                assert!(matches!(result, Err(InvokeError::Handler)));
                assert_eq!(starts[1].load(Ordering::SeqCst), 0);
            }
            assert_eq!(starts[0].load(Ordering::SeqCst), 0);
            let rows = sqlx::query_as::<_, (uuid::Uuid, String)>("SELECT * FROM selected_http")
                .fetch_all(&pool)
                .await
                .unwrap();
            if producers == 1 {
                assert_eq!(rows, [(request.id(), "answer".to_owned())]);
            } else {
                assert!(rows.is_empty());
            }
            stop.send(()).unwrap();
            tokio::time::timeout(WAIT, server)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            shutdown.shutdown();
            tokio::time::timeout(WAIT, task)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        }
        pool.close().await;
    }

    #[derive(Deserialize, Serialize)]
    struct Notice;

    impl WireMessage for Notice {
        const NAME: &'static str = "fixture.http-invoke-notice";
        const VERSION: u32 = 1;
    }

    struct Handler {
        staged: Arc<Notify>,
        proceed: Arc<Notify>,
    }

    impl ScopedHandler<Command> for Handler {
        type Resources = ();
        type Reply = Reply;
        type Error = Refusal;

        fn create<'a>(
            &'a self,
            _: &'a mut Scope<'static>,
            _: &'a MessageContext,
        ) -> BoxFuture<'a, Result<(), Refusal>> {
            Box::pin(async { Ok(()) })
        }

        fn handle<'a>(
            &'a self,
            message: &'a Command,
            _: &'a mut (),
            scope: &'a mut Scope<'static>,
            context: &'a MessageContext,
        ) -> BoxFuture<'a, Result<HandlerOutput<Reply, ()>, Refusal>> {
            Box::pin(async move {
                assert_eq!(
                    (context.origin().tenant(), context.origin().source()),
                    ("tenant-one", "operator")
                );
                let id = context.envelope().id();
                sqlx::query("INSERT INTO fixture_http_invocations VALUES ($1, $2)")
                    .bind(id)
                    .bind(&message.0)
                    .execute(scope.connection())
                    .await
                    .unwrap();
                if message.0 == "settle" {
                    self.staged.notify_one();
                    self.proceed.notified().await;
                }
                let mut output = HandlerOutput::reply(Reply(id.to_string()));
                output
                    .effects
                    .push(Effect::Outgoing(context.returned(&Notice, true).unwrap()))
                    .unwrap();
                Ok(output)
            })
        }
    }

    #[sqlx::test(migrations = false)]
    #[ignore = "requires DATABASE_URL for a disposable local PostgreSQL cluster"]
    async fn bus_inline_reply_follows_postgres_commit_and_cascades(pool: PgPool) {
        let store = Store::new(pool.clone());
        store.migrate().await.unwrap();
        sqlx::raw_sql(
            "CREATE TABLE fixture_http_invocations (id uuid PRIMARY KEY, value text NOT NULL);
             CREATE FUNCTION fixture_http_commit_refusal() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN RAISE EXCEPTION 'private commit diagnostic'; END;
             $$;
             CREATE CONSTRAINT TRIGGER fixture_http_commit_refusal AFTER INSERT ON fixture_http_invocations
             DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.value = 'commit-fails')
             EXECUTE FUNCTION fixture_http_commit_refusal();"
        ).execute(&pool).await.unwrap();
        let staged = Arc::new(Notify::new());
        let proceed = Arc::new(Notify::new());
        let (queue, runner) = LocalQueue::new(QueueSettings {
            mode: QueueMode::Buffered,
            capacity: 4,
            parallelism: 1,
        })
        .unwrap();
        let mut host = Host::new(WAIT).unwrap();
        runner.attach(&mut host, "http-invoke").unwrap();
        let host_handle = host.handle();
        let host_task = tokio::spawn(host.run());
        let mut receiver = BusBuilder::new(RuntimeBuilder::default().build());
        receiver.local("inline", queue.clone()).unwrap();
        receiver.execution_queue(queue).unwrap();
        receiver.durable("notices", store.clone()).unwrap();
        receiver.route::<Notice>("notices").unwrap();
        let registration = receiver
            .scoped(
                "inline",
                Arc::new(Handler {
                    staged: Arc::clone(&staged),
                    proceed: Arc::clone(&proceed),
                }),
                store,
                Arc::new(LocalOnlyFlush),
            )
            .unwrap();
        let mut ingress = InvokeIngress::new(authenticate);
        ingress
            .scoped(receiver.build(), registration, |principal| {
                principal.subject() == "operator"
            })
            .unwrap();
        let (origin, stop, server) = serve(ingress.build().unwrap()).await;
        let invoker = client(&origin, "operations", WAIT);
        let mut sender = BusBuilder::new(RuntimeBuilder::default().build());
        let transport = TransportClient::new(
            [(
                "orders".into(),
                BatchEndpoint::new(&origin, "orders", "operations", "tenant-one").unwrap(),
            )],
            WAIT,
        )
        .unwrap();
        sender.remote("orders", transport).unwrap();
        sender.route::<Command>("orders").unwrap();
        sender.remote_invoker(Arc::new(invoker.clone()), true);
        let sender = sender.build();
        let input = envelope("settle");
        let expected = input.id();
        let context = MessageContext::new(
            TrustedOrigin::authenticated("tenant-one", "different-caller", None).unwrap(),
            input,
            chrono::Utc::now(),
        );
        let mut pending =
            Box::pin(sender.invoke_context(Command("settle".into()), context, Default::default()));
        tokio::select! {
            ready = tokio::time::timeout(WAIT, staged.notified()) => ready.unwrap(),
            result = &mut pending => panic!("replied before commit: {result:?}"),
        }
        let counts = || {
            sqlx::query_as::<_, (i64, i64)>(
            "SELECT (SELECT count(*) FROM fixture_http_invocations),
                    (SELECT count(*) FROM raddle_jobs WHERE destination = 'notices' AND tenant = 'tenant-one')"
        ).fetch_one(&pool)
        };
        assert_eq!(counts().await.unwrap(), (0, 0));
        proceed.notify_one();
        assert_eq!(pending.await.unwrap().0, expected.to_string());
        assert_eq!(counts().await.unwrap(), (1, 1));
        assert_eq!(
            invoker
                .invoke::<Reply>("orders", "tenant-one", &envelope("commit-fails"))
                .await
                .unwrap_err(),
            InvokeError::Uncertain
        );
        assert_eq!(counts().await.unwrap(), (1, 1));
        stop.send(()).unwrap();
        tokio::time::timeout(WAIT, server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        host_handle.shutdown();
        tokio::time::timeout(WAIT, host_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        pool.close().await;
    }
}
