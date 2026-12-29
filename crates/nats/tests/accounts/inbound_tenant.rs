use super::*;
use raddle_host::Host;
use raddle_nats::{NativeAckSettings, NativeDisposition, NativeMessage, StorageType};
use tokio::sync::mpsc;
use tokio::time::timeout;

const BUDGET: Duration = Duration::from_secs(12);

async fn settled(
    context: &async_nats::jetstream::Context,
    stream: &str,
    durable: &str,
    sequence: u64,
) {
    let mut consumer = context
        .get_consumer_from_stream::<ConsumerConfig, _, _>(durable, stream)
        .await
        .unwrap();
    timeout(BUDGET, async {
        loop {
            let state = consumer.info().await.unwrap();
            if state.ack_floor.stream_sequence == sequence
                && state.num_ack_pending == 0
                && state.num_pending == 0
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires disposable authenticated north/south JetStream accounts in domain closure"]
async fn header_mapping_selects_handler_tenant_but_never_moves_custody() {
    let stream = format!("tenant_{}", uuid::Uuid::new_v4().simple());
    let dead_stream = format!("{stream}_dead");
    let subject = format!("{stream}.orders");
    let dead = format!("{subject}.dead");
    let mut host = Host::new(BUDGET).unwrap();
    let handle = host.handle();
    let (tx, mut rx) = mpsc::channel(16);
    let mut endpoints = Vec::new();
    for account in ["north", "south"] {
        let core = core(options(account), &subject, 8).await;
        let jet = JetStream::new(core.clone(), Some(DOMAIN)).unwrap();
        for (name, subject) in [(&stream, &subject), (&dead_stream, &dead)] {
            jet.provision_stream(
                StreamConfig {
                    name: name.clone(),
                    subjects: vec![subject.clone()],
                    storage: StorageType::File,
                    ..Default::default()
                },
                Provision::Create,
            )
            .await
            .unwrap();
        }
        let audit = jet
            .receiver(
                &dead_stream,
                consumer("audit", &dead),
                Provision::Create,
                source(account),
                LEASE_BUDGET,
            )
            .await
            .unwrap();
        let mut work = consumer("workers", &subject);
        work.max_ack_pending = 1;
        let listener = jet
            .native_ack(NativeAckSettings {
                stream: stream.clone(),
                consumer: work,
                provision: Provision::Create,
                source: source(account),
                lanes: 1,
                max_extension: LEASE_BUDGET,
                dead_letter: Some("dead".into()),
            })
            .unwrap();
        let events = tx.clone();
        let handler = move |message: NativeMessage, tenant: String| {
            let events = events.clone();
            async move {
                let order = message.envelope.decode::<Order>().unwrap().0;
                let attempt = message.position.attempt;
                events
                    .send((
                        message.source,
                        tenant,
                        order,
                        message.envelope.id(),
                        message.position.sequence,
                        attempt,
                    ))
                    .await
                    .unwrap();
                match (order, attempt) {
                    (1, 1) => NativeDisposition::Retry(None),
                    (9, _) => NativeDisposition::DeadLetter,
                    _ => NativeDisposition::Complete,
                }
            }
        };
        if account == "north" {
            listener
                .attach_with_tenants(
                    &mut host,
                    account,
                    &[("blue", "north-app")],
                    &dead_stream,
                    handler,
                )
                .unwrap();
        } else {
            listener
                .attach(&mut host, account, move |message| {
                    let tenant = message.source.tenant.clone();
                    handler(message, tenant)
                })
                .unwrap();
        }
        endpoints.push((core, jet, audit));
    }
    let task = tokio::spawn(host.run());
    let identity = uuid::Uuid::new_v4();
    let created = chrono::Utc::now();
    let mut floors = [[0; 2]; 2];
    let mut stored = [[Vec::new(), Vec::new()], [Vec::new(), Vec::new()]];
    type Case = (
        usize,
        u32,
        &'static [(&'static str, &'static str)],
        Option<&'static str>,
    );
    let cases: &[Case] = &[
        (0, 1, &[("Tenant-Id", "blue")], Some("north-app")),
        (0, 2, &[], Some("north")),
        (0, 3, &[("tenant-id", "south")], None),
        (1, 4, &[("tenant-id", "blue")], Some("south")),
        (0, 5, &[("tenant-id", "blue"), ("tenant-id", "blue")], None),
        (0, 6, &[("tenant-id", "blue"), ("TENANT-ID", "south")], None),
        (0, 7, &[("tenant-id", "")], None),
        (0, 8, &[("tenant-id", "blue")], Some("north-app")),
        (1, 9, &[("tenant-id", "north")], Some("south")),
        (1, 10, &[], Some("south")),
    ];
    for &(index, number, claims, expected) in cases {
        let account = ["north", "south"][index];
        let (_, jet, audit) = &mut endpoints[index];
        let id = if matches!(number, 1 | 4) {
            identity
        } else {
            uuid::Uuid::new_v4()
        };
        let original = Envelope::with_identity(id, created, &Order(number))
            .unwrap()
            .with_header("tenant-id".into(), "blue".into())
            .unwrap()
            .with_header("tenant".into(), "foreign".into())
            .unwrap();
        let mut publish = PublishOptions::default();
        for &(name, value) in claims {
            publish.headers.append(name.to_owned(), value.to_owned());
        }
        let sent = jet.send("orders", &original, publish).await.unwrap();
        assert!(!sent.duplicate);
        if stored[index][0].is_empty() {
            assert_eq!(sent.sequence, 1, "fresh stream in each account");
        }
        let bytes = original.to_vec().unwrap();
        stored[index][0].push((sent.sequence, bytes.clone()));
        floors[index][0] = sent.sequence;
        if let Some(tenant) = expected {
            for attempt in 1..=if number == 1 { 2 } else { 1 } {
                assert_eq!(
                    timeout(BUDGET, rx.recv()).await.unwrap(),
                    Some((
                        source(account),
                        tenant.to_owned(),
                        number,
                        id,
                        sent.sequence,
                        attempt
                    ))
                );
            }
        }
        if expected.is_none() || number == 9 {
            let mut copy = audit.receive(1, WAIT).await.unwrap().pop().unwrap();
            assert_eq!(copy.source(), &source(account));
            assert_eq!(copy.body().unwrap(), bytes.as_slice());
            let headers = copy.headers().unwrap();
            assert_eq!(
                headers.get("Raddle-Source-Stream").unwrap().as_str(),
                stream
            );
            assert_eq!(
                headers.get("Raddle-Source-Sequence").unwrap().as_str(),
                sent.sequence.to_string()
            );
            floors[index][1] = copy.position().sequence;
            stored[index][1].push((copy.position().sequence, bytes));
            copy.complete().await.unwrap();
        }
    }
    for (index, account) in ["north", "south"].into_iter().enumerate() {
        let sdk = options(account)
            .connect(std::env::var("RADDLE_NATS_URL").unwrap())
            .await
            .unwrap();
        let context = async_nats::jetstream::with_domain(sdk.clone(), DOMAIN);
        for (kind, (name, filter, durable)) in [
            (&stream, &subject, "workers"),
            (&dead_stream, &dead, "audit"),
        ]
        .into_iter()
        .enumerate()
        {
            settled(&context, name, durable, floors[index][kind]).await;
            let mut observed = context.get_stream(name).await.unwrap();
            let expected = &stored[index][kind];
            assert_eq!(
                observed.info().await.unwrap().state.messages,
                expected.len() as u64
            );
            for (sequence, bytes) in expected {
                let message = observed.get_raw_message(*sequence).await.unwrap();
                assert_eq!(message.subject.as_str(), filter.as_str());
                assert_eq!(message.payload.as_ref(), bytes.as_slice());
            }
        }
        sdk.drain().await.unwrap();
    }
    handle.shutdown();
    timeout(BUDGET, task).await.unwrap().unwrap().unwrap();
    assert!(rx.try_recv().is_err());
    for (core, _, _) in endpoints {
        core.close().await.unwrap();
    }
}

#[tokio::test]
#[ignore = "requires disposable authenticated north JetStream in domain closure"]
async fn tenant_dlq_transform_cannot_return_a_rejected_copy_to_the_worker() {
    let stream = format!("tenant_transform_{}", uuid::Uuid::new_v4().simple());
    let dead_stream = format!("{stream}_dead");
    let subject = format!("{stream}.orders");
    let dead = format!("{subject}.dead");
    let core = core(options("north"), &subject, 8).await;
    let jet = JetStream::new(core.clone(), Some(DOMAIN)).unwrap();
    jet.provision_stream(
        StreamConfig {
            name: stream.clone(),
            subjects: vec![subject.clone(), dead.clone()],
            subject_transform: Some(
                serde_json::from_value(serde_json::json!({
                    "src": dead, "dest": subject
                }))
                .unwrap(),
            ),
            storage: StorageType::File,
            ..Default::default()
        },
        Provision::Create,
    )
    .await
    .unwrap();
    jet.provision_stream(
        StreamConfig {
            name: dead_stream.clone(),
            subjects: vec![format!("{stream}.isolated")],
            storage: StorageType::File,
            ..Default::default()
        },
        Provision::Create,
    )
    .await
    .unwrap();

    let sdk = options("north")
        .connect(std::env::var("RADDLE_NATS_URL").unwrap())
        .await
        .unwrap();
    let context = async_nats::jetstream::with_domain(sdk.clone(), DOMAIN);
    let mut source_stream = context.get_stream(&stream).await.unwrap();
    let mut isolated = context.get_stream(&dead_stream).await.unwrap();

    // The alias is outside the worker filter. Prove that the broker actually
    // stores an unpinned publication there under the worker's subject.
    let control = Envelope::encode(&Order(1)).unwrap();
    let control = jet
        .send("dead", &control, PublishOptions::default())
        .await
        .unwrap();
    assert_eq!(control.stream, stream);
    let stored_control = source_stream
        .get_raw_message(control.sequence)
        .await
        .unwrap();
    assert_eq!(stored_control.subject.as_str(), subject);

    let mut host = Host::new(BUDGET).unwrap();
    let handle = host.handle();
    let (tx, mut rx) = mpsc::channel(4);
    let mut work = consumer("workers", &subject);
    work.max_ack_pending = 1;
    jet.native_ack(NativeAckSettings {
        stream: stream.clone(),
        consumer: work,
        provision: Provision::Create,
        source: source("north"),
        lanes: 1,
        max_extension: LEASE_BUDGET,
        dead_letter: Some("dead".into()),
    })
    .unwrap()
    .attach_with_tenants(
        &mut host,
        "north",
        &[("blue", "north-app")],
        &dead_stream,
        move |message, tenant| {
            let tx = tx.clone();
            async move {
                tx.send((message.position.sequence, tenant)).await.unwrap();
                NativeDisposition::Complete
            }
        },
    )
    .unwrap();
    let task = tokio::spawn(host.run());
    assert_eq!(
        timeout(BUDGET, rx.recv()).await.unwrap(),
        Some((control.sequence, "north".into()))
    );
    settled(&context, &stream, "workers", control.sequence).await;

    let mut publish = PublishOptions::default();
    publish.headers.insert("tenant-id", "unknown");
    let original = Envelope::encode(&Order(2)).unwrap();
    let sent = jet.send("orders", &original, publish).await.unwrap();
    let mut worker = context
        .get_consumer_from_stream::<ConsumerConfig, _, _>("workers", &stream)
        .await
        .unwrap();
    timeout(BUDGET, async {
        loop {
            let state = worker.info().await.unwrap();
            if state.delivered.consumer_sequence >= 3 {
                assert_eq!(state.delivered.stream_sequence, sent.sequence);
                assert_eq!(state.ack_floor.stream_sequence, control.sequence);
                assert_eq!(state.num_ack_pending, 1);
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(source_stream.info().await.unwrap().state.messages, 2);
    assert_eq!(isolated.info().await.unwrap().state.messages, 0);
    let stored_original = source_stream.get_raw_message(sent.sequence).await.unwrap();
    assert_eq!(
        stored_original.payload.as_ref(),
        original.to_vec().unwrap().as_slice()
    );
    handle.shutdown();
    timeout(BUDGET, task).await.unwrap().unwrap().unwrap();
    assert!(rx.try_recv().is_err());
    sdk.drain().await.unwrap();
    core.close().await.unwrap();
}
