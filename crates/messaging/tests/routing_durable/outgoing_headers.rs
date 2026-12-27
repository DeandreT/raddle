use raddle::wire::WireError;
use raddle_messaging::DeliveryOptions;

use super::*;

fn options() -> DeliveryOptions {
    DeliveryOptions {
        headers: BTreeMap::from([
            ("priority".into(), Some("explicit".into())),
            ("omit".into(), None),
        ]),
        ..Default::default()
    }
}

#[tokio::test]
async fn inline_delivery_applies_rules_without_overriding_expiry_or_response_routing() {
    let (queue, _runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.local("inline", queue).unwrap();
    builder.route::<Event>("inline").unwrap();
    builder
        .subscriber_header_rule("inline", |_| {
            Ok(BTreeMap::from([
                ("priority".into(), Some("subscriber".into())),
                ("omit".into(), Some("inherited".into())),
            ]))
        })
        .unwrap();
    builder
        .message_header_rule::<Event>(|env| {
            if env.headers().get("priority").map(String::as_str) != Some("subscriber") {
                return Err(WireError::Invalid("subscriber header missing"));
            }
            Ok(BTreeMap::from([(
                "priority".into(),
                Some("message".into()),
            )]))
        })
        .unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    builder
        .handle("inline", move |Event(id): Event, ctx| {
            tx.send((id, ctx.envelope().headers().clone())).unwrap();
            async { Ok(()) }
        })
        .unwrap();
    let bus = builder.build();
    bus.send_with_options(&Event(1), origin(), Default::default())
        .await
        .unwrap();
    let (id, headers) = rx.try_recv().unwrap();
    assert_eq!(id, 1);
    assert_eq!(headers["priority"], "message");
    let mut changes = options();
    changes.expiration = Some(DeliveryExpiration::Within(Duration::ZERO));
    bus.send_with_delivery_options(&Event(2), origin(), &changes)
        .await
        .unwrap();
    bus.publish_with_delivery_options(&Event(3), origin(), &options())
        .await
        .unwrap();
    let (id, headers) = rx.try_recv().unwrap();
    assert_eq!(id, 3);
    assert_eq!(headers["priority"], "explicit");
    assert!(!headers.contains_key("omit"));
    for name in ["raddle-required-response", "raddle-response-to"] {
        let mut changes = options();
        changes.headers.insert(name.into(), Some("other".into()));
        assert!(matches!(
            bus.send_with_delivery_options(&Event(4), origin(), &changes)
                .await,
            Err(raddle_messaging::BusError::Invalid(
                "reserved response header"
            ))
        ));
    }
    assert!(rx.try_recv().is_err());
}

struct HeaderRoot;

impl ScopedHandler<Root> for HeaderRoot {
    type Resources = ();
    type Reply = ();
    type Error = Fault;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Fault>> {
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        message: &'a Root,
        _: &'a mut (),
        _: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> HandleFuture<'a, (), (), Fault> {
        Box::pin(async move {
            let intents = context
                .returned_many_with_options(&Event(message.0), true, &options())
                .map_err(|_| Fault)?;
            let effects = Effects::returned(
                intents
                    .into_iter()
                    .map(Effect::Outgoing)
                    .collect::<Vec<_>>(),
            )
            .map_err(|_| Fault)?;
            Ok(HandlerOutput { reply: (), effects })
        })
    }
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn outgoing_rules_keep_subscriber_overrides_and_untrusted_headers_separate(pool: PgPool) {
    sqlx::query(
        "CREATE TABLE routing_facts(endpoint text,number integer,PRIMARY KEY(endpoint,number))",
    )
    .execute(&pool)
    .await
    .unwrap();
    let store = Store::new(pool.clone());
    let mut host = Host::new(Duration::from_secs(8)).unwrap();
    let (execution, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 4,
        parallelism: 1,
    })
    .unwrap();
    runner.attach(&mut host, "execution").unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.execution_queue(execution).unwrap();
    for name in ["north", "south"] {
        builder.durable(name, store.clone()).unwrap();
        builder
            .subscriber_header_rule(name, move |_| {
                Ok(BTreeMap::from([
                    ("recipient".into(), Some(name.into())),
                    ("priority".into(), Some("subscriber-default".into())),
                    ("omit".into(), Some("subscriber-value".into())),
                ]))
            })
            .unwrap();
    }
    for key in ["keep", "omit", "tenant"] {
        builder.propagate_header(key).unwrap();
    }
    builder
        .message_header_rule::<Projected>(|envelope| {
            if envelope.headers().get("priority").map(String::as_str) != Some("subscriber-default")
            {
                return Err(WireError::Invalid(
                    "subscriber rule did not precede message rule",
                ));
            }
            Ok(BTreeMap::from([
                ("message-rule".into(), Some("applied".into())),
                ("priority".into(), Some("message-default".into())),
            ]))
        })
        .unwrap();
    let projection_calls = Arc::new(AtomicUsize::new(0));
    let mapped = projection_calls.clone();
    let mut config = RoutingConfig::default();
    config
        .declare(MessageDeclaration::of::<Event>(MessageRole::Outgoing).unwrap())
        .unwrap();
    config
        .declare(MessageDeclaration::of::<Projected>(MessageRole::PublishOnly).unwrap())
        .unwrap();
    config
        .transform::<Event, Projected>("project", 1, move |event| {
            mapped.fetch_add(1, Ordering::SeqCst);
            Ok(Projected(event.0))
        })
        .unwrap();
    config
        .rule(
            "fanout",
            "Two separately stamped durable destinations",
            MessageSelector::exact::<Projected>().unwrap(),
            vec![
                EndpointAlias::try_new("north").unwrap(),
                EndpointAlias::try_new("south").unwrap(),
            ],
        )
        .unwrap();
    let bus = builder.build_routed(config).unwrap();
    let stop = host.handle();
    let task = tokio::spawn(host.run());

    bus.publish_with_delivery_options(&Event(1), origin(), &options())
        .await
        .unwrap();
    let root = Envelope::encode(&Root(2))
        .unwrap()
        .with_headers(BTreeMap::from([
            ("keep".into(), "allowed".into()),
            ("omit".into(), "inherited".into()),
            ("tenant".into(), "untrusted".into()),
            ("secret".into(), "not-allowlisted".into()),
        ]))
        .unwrap();
    let causal = root.id();
    let context = MessageContext::new(origin(), root, Utc::now());
    let committed = bus
        .execute::<Root, _>(
            Arc::new(HeaderRoot),
            context,
            store.clone(),
            Arc::new(LocalOnlyFlush),
        )
        .await
        .unwrap();
    committed.post_commit.unwrap();
    assert_eq!(committed.receipt.jobs.len(), 2);

    let rows: Vec<(String, String, String, Vec<u8>)> = sqlx::query_as(
        "SELECT destination,tenant,source,envelope FROM raddle_jobs ORDER BY sequence",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(rows.len(), 4);
    for (destination, tenant, source, bytes) in rows {
        let envelope = Envelope::from_slice(&bytes, Default::default()).unwrap();
        let headers = envelope.headers();
        assert_eq!(tenant, "routing-tenant");
        assert_eq!(source, "configured-peer");
        assert_eq!(headers["recipient"], destination);
        assert_eq!(headers["priority"], "explicit");
        assert_eq!(headers["message-rule"], "applied");
        assert!(!headers.contains_key("omit"));
        assert!(!headers.contains_key("secret"));
        if envelope.decode::<Projected>().unwrap().0 == 2 {
            assert_eq!(headers["keep"], "allowed");
            assert_eq!(headers["tenant"], "untrusted");
            assert_eq!(envelope.causation_id(), Some(causal));
        } else {
            assert!(!headers.contains_key("keep"));
            assert!(!headers.contains_key("tenant"));
        }
    }
    assert_eq!(projection_calls.load(Ordering::SeqCst), 2);
    for name in ["north", "south"] {
        let mut endpoint = DurableEndpoint::new(store.clone(), name, 1, retry()).unwrap();
        endpoint
            .handle::<Projected, _>(Arc::new(Business(name)), Arc::new(LocalOnlyFlush))
            .unwrap();
        drain(&endpoint).await;
    }
    let delivered: i64 = sqlx::query_scalar("SELECT count(*) FROM routing_facts")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(delivered, 4);
    stop.shutdown();
    task.await.unwrap().unwrap();
}
