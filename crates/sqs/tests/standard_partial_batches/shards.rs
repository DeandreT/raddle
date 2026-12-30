//! Real AWS SDK requests to a scripted local HTTP peer. No AWS service or emulator.
use std::{sync::Arc, time::Duration};

use raddle::grouping::{Dispatch, GroupId};
use raddle::sequencing::SlotSet;
use raddle::transport::Transport;
use raddle::wire::{Codecs, Envelope};
use raddle_postgres::cluster::{AgentSpec, Cluster, ClusterOptions, Lease};
use raddle_postgres::{ExclusiveInbox, RetryPolicy, Store, Worker};
use raddle_sqs::shards::{Assignment, Listener, Provision, ShardError, Shards};
use raddle_sqs::{Error, Timing};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

use super::{Event, Script};

const TENANT: &str = "warehouse";

fn original(group: &str, value: &str) -> Envelope {
    Envelope::encode(&Event(value.into()))
        .unwrap()
        .with_dispatch(Dispatch::resolved(
            Some(GroupId::new(group)),
            Some("wire-key".into()),
        ))
        .unwrap()
}

fn pair() -> [Envelope; 2] {
    let slots = SlotSet::new("letters", 2).unwrap();
    [0, 1].map(|index| {
        (0..64)
            .map(|n| original(&format!("g{n}"), "first"))
            .find(|e| slots.slot(TENANT, e.dispatch().unwrap().group(), e.id()) == index)
            .unwrap()
    })
}

fn queue(addr: std::net::SocketAddr, name: &str) -> Value {
    json!({"QueueUrl":format!("http://{addr}/000000000000/{name}")})
}

async fn bind(script: &Script) -> Arc<Shards<Event>> {
    let topology = Shards::bind(
        script.client.clone(),
        Timing::default(),
        "letters",
        "app",
        2,
        TENANT,
        Provision::Declare,
    )
    .await
    .unwrap();
    for (index, binding) in topology.bindings().iter().enumerate() {
        let (op, body) = script.calls.try_recv().unwrap();
        assert_eq!(op, "AmazonSQS.CreateQueue");
        assert_eq!(body["QueueName"], format!("app-letters{}", index + 1));
        assert_eq!(
            binding.queue().name().as_str(),
            body["QueueName"].as_str().unwrap()
        );
        assert_eq!(
            binding.destination(),
            format!("global-letters{}", index + 1)
        );
    }
    Arc::new(topology)
}

#[tokio::test]
async fn configured_standard_routes_preserve_original_and_refuse_unscoped_sends() {
    let script = Script::respond(|addr, op, body| {
        Some(match op {
            "AmazonSQS.CreateQueue" => queue(addr, body["QueueName"].as_str().unwrap()),
            "AmazonSQS.SendMessage" => json!({"MessageId":"provider-id"}),
            _ => panic!("unexpected operation"),
        })
    });
    let routes = bind(&script).await;
    for (i, msg) in pair().iter().enumerate() {
        assert_eq!(routes.slot(msg).unwrap(), i);
        assert!(
            routes
                .publish_scoped("letters", Some("other"), msg)
                .await
                .is_err()
        );
        assert!(routes.publish("letters", msg).await.is_err());
        routes
            .publish_scoped("letters", Some(TENANT), msg)
            .await
            .unwrap();
        let (op, body) = script.calls.try_recv().unwrap();
        assert_eq!(op, "AmazonSQS.SendMessage");
        assert_eq!(body["QueueUrl"], routes.bindings()[i].queue().url());
        assert_eq!(
            body["MessageBody"].as_str().unwrap().as_bytes(),
            msg.to_vec().unwrap()
        );
        assert!(body.get("MessageGroupId").is_none());
    }
    assert!(
        routes
            .slot(&Envelope::encode(&Event("ungrouped".into())).unwrap())
            .is_err()
    );
    assert!(routes.slot(&original("", "empty group")).is_ok());
    oversize_refuses_fanout(Arc::into_inner(routes).unwrap(), &script).await;
}

async fn oversize_refuses_fanout(routes: Shards<Event>, script: &Script) {
    use raddle::grouping::DispatchOptions;
    use raddle::transport::TransportError;
    use raddle_messaging::{BusBuilder, TrustedOrigin};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Sibling(Arc<AtomicUsize>);
    impl Transport for Sibling {
        fn preflight_dispatch(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
            Ok(())
        }
        async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }
    let large = "x".repeat(300 * 1024);
    let msg = original("same", &large);
    assert!(routes.slot(&msg).is_ok());
    assert!(routes.preflight_dispatch("letters", &msg).is_err());
    assert!(
        routes
            .publish_scoped("letters", Some(TENANT), &msg)
            .await
            .is_err()
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let mut builder = BusBuilder::new(raddle::RuntimeBuilder::default().build());
    builder.remote("capable", Sibling(calls.clone())).unwrap();
    builder.remote("letters", routes).unwrap();
    builder.route::<Event>("capable").unwrap();
    builder.route::<Event>("letters").unwrap();
    let bus = builder.build();
    for (value, expected) in [(large, 0), ("small".into(), 1)] {
        let result = bus
            .publish_with_options(
                &Event(value),
                TrustedOrigin::authenticated(TENANT, "source", None).unwrap(),
                DispatchOptions {
                    group: Some(GroupId::new("same")),
                    partition_key: None,
                },
            )
            .await;
        assert_eq!(result.is_ok(), expected == 1);
        assert_eq!(calls.load(Ordering::Relaxed), expected);
        if expected == 1 {
            assert_eq!(script.calls.try_recv().unwrap().0, "AmazonSQS.SendMessage");
        }
        script.no_calls();
    }
}

#[tokio::test]
async fn reject_invalid_topology_before_sqs_io() {
    let client = aws_sdk_sqs::Client::from_conf(
        aws_sdk_sqs::Config::builder()
            .behavior_version_latest()
            .region(aws_sdk_sqs::config::Region::new("us-east-1"))
            .endpoint_url("http://127.0.0.1:1")
            .build(),
    );
    for (base, count, tenant) in [
        ("letters", 0, TENANT),
        ("letters", 2, ""),
        ("letters.fifo", 2, TENANT),
        ("abcdefghijklmnopqrstuvwxyzabcdefghijkl", 10, TENANT),
    ] {
        assert!(matches!(
            Shards::<Event>::bind(
                client.clone(),
                Timing::default(),
                base,
                "app",
                count,
                tenant,
                Provision::Declare
            )
            .await,
            Err(Error::Configuration)
        ));
    }
}

async fn listener(
    routes: &Arc<Shards<Event>>,
    index: usize,
    pool: &PgPool,
    cluster: &Cluster,
    lease: &Lease,
    allowed: [Vec<u8>; 2],
) -> Listener<Event> {
    let store = Store::new(pool.clone());
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    let owner = lease.owner();
    worker
        .handle::<Event, _>(
            routes.bindings()[index].destination(),
            Codecs::default(),
            move |_, scope| {
                Box::pin(async move {
                    let id = scope.envelope().unwrap().unwrap().id();
                    sqlx::query("INSERT INTO effects VALUES ($1,$2)")
                        .bind(id)
                        .bind(owner)
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    Ok(())
                })
            },
        )
        .unwrap();
    // This private script authenticates only originals created by this fixture.
    routes
        .listen(
            index,
            Assignment {
                store,
                worker,
                cluster: cluster.clone(),
                lease: lease.clone(),
            },
            move |envelope| {
                if allowed.contains(&envelope.to_vec().map_err(|_| Error::Mapping)?) {
                    Ok(())
                } else {
                    Err(Error::Rejected)
                }
            },
        )
        .await
        .unwrap()
}

fn receipt(msg: &Envelope, handle: &str) -> Value {
    json!({"Messages":[{"MessageId":"provider-id","ReceiptHandle":handle,
        "Body":String::from_utf8(msg.to_vec().unwrap()).unwrap()}]})
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn committed_before_delete_with_wrong_slot_redelivery_and_joined_transfer(pool: PgPool) {
    Store::new(pool.clone()).migrate().await.unwrap();
    sqlx::query("CREATE TABLE effects (id uuid PRIMARY KEY, owner uuid)")
        .execute(&pool)
        .await
        .unwrap();
    let [head, other] = pair();
    let id = head.id();
    let bytes = head.to_vec().unwrap();
    let observer = pool.clone();
    let runtime = tokio::runtime::Handle::current();
    let mut pulls = [
        receipt(&other, "wrong"),
        receipt(&head, "lost"),
        receipt(&head, "fresh"),
    ]
    .into_iter();
    let mut first_job = None;
    let script = Script::respond(move |addr, op, body| {
        if op == "AmazonSQS.CreateQueue" {
            return Some(queue(addr, body["QueueName"].as_str().unwrap()));
        }
        let url = queue(addr, "app-letters1");
        assert_eq!(body["QueueUrl"], url["QueueUrl"]);
        match op {
            "AmazonSQS.SendMessage" => {
                assert_eq!(body["MessageBody"].as_str().unwrap().as_bytes(), bytes);
                Some(json!({"MessageId":"provider-id"}))
            }
            "AmazonSQS.ReceiveMessage" => {
                assert_eq!(body["MaxNumberOfMessages"], 1);
                Some(pulls.next().unwrap())
            }
            "AmazonSQS.DeleteMessage" => {
                let source = format!(
                    "sqs.shard.{:x}",
                    Sha256::digest(url["QueueUrl"].as_str().unwrap().as_bytes())
                );
                let row:(Uuid,Vec<u8>,chrono::DateTime<chrono::Utc>)=runtime.block_on(
                    sqlx::query_as("SELECT id,envelope,available_at FROM raddle_jobs WHERE source=$1 AND tenant=$2
                    AND message_id=$3 AND destination='global-letters1' AND partition_key=destination AND kind='exclusive-inbox'")
                    .bind(source).bind(TENANT).bind(id).fetch_one(&observer)).unwrap();
                assert_eq!(row.1, bytes);
                if let Some(first) = &first_job {
                    assert_eq!(&row, first);
                    assert_eq!(body["ReceiptHandle"], "fresh");
                    Some(json!({}))
                } else {
                    assert_eq!(body["ReceiptHandle"], "lost");
                    first_job = Some(row);
                    None // The SDK loses the delete response. The next pull redelivers.
                }
            }
            _ => panic!("unexpected operation"),
        }
    });
    let routes = bind(&script).await;
    let mut agents = vec![AgentSpec::leader("worker").unwrap()];
    for binding in routes.bindings() {
        agents.push(AgentSpec::exclusive_inbox(binding.destination(), "worker").unwrap());
    }
    let options = ClusterOptions::new("standard-sqs", &["worker"], agents)
        .unwrap()
        .with_timing(
            Duration::from_secs(90),
            Duration::from_secs(60),
            Duration::from_secs(8),
        )
        .unwrap();
    let cluster = Cluster::connect(pool.clone(), options).await.unwrap();
    let a = cluster.register("first", &["worker"]).await.unwrap();
    let b = cluster.register("second", &["worker"]).await.unwrap();
    let leader = cluster.acquire_leadership(&a).await.unwrap().unwrap();
    let name = |i: usize| ExclusiveInbox::agent_name(routes.bindings()[i].destination()).unwrap();
    let left = cluster
        .acquire_for_start(&leader, &a, &name(0))
        .await
        .unwrap()
        .unwrap();
    let right = cluster
        .acquire_for_start(&leader, &b, &name(1))
        .await
        .unwrap()
        .unwrap();
    let allowed = [head.to_vec().unwrap(), other.to_vec().unwrap()];
    let mut first = listener(&routes, 0, &pool, &cluster, &left, allowed.clone()).await;
    let mut second = listener(&routes, 1, &pool, &cluster, &right, allowed.clone()).await;
    second.send(&other).await.unwrap();
    script.no_calls();
    second.send(&head).await.unwrap();
    assert!(matches!(
        first.intake().await,
        Err(ShardError::Broker(Error::Rejected))
    ));
    assert!(matches!(
        first.intake().await,
        Err(ShardError::Broker(Error::Uncertain))
    ));
    first.send(&head).await.unwrap();
    let next = cluster
        .transfer_joined_agent(&leader, &left, &b)
        .await
        .unwrap();
    assert!(first.intake().await.is_err());
    assert!(first.send(&head).await.is_err());
    assert!(first.dispatch(8).await.is_err());
    let mut successor = listener(&routes, 0, &pool, &cluster, &next, allowed).await;
    assert!(successor.intake().await.unwrap());
    assert!(successor.dispatch(8).await.unwrap());
    assert!(second.dispatch(8).await.unwrap());
    let effects: Vec<(Uuid, Uuid)> = sqlx::query_as("SELECT id,owner FROM effects")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(effects.len(), 2);
    assert!(
        effects.contains(&(head.id(), b.instance()))
            && effects.contains(&(other.id(), b.instance()))
    );
    let calls: Vec<_> = script.calls.try_iter().map(|(op, _)| op).collect();
    assert_eq!(
        calls,
        [
            "AmazonSQS.SendMessage",
            "AmazonSQS.ReceiveMessage",
            "AmazonSQS.ReceiveMessage",
            "AmazonSQS.DeleteMessage",
            "AmazonSQS.ReceiveMessage",
            "AmazonSQS.DeleteMessage"
        ]
    );
    cluster.leave(&a).await.unwrap();
    cluster.leave(&b).await.unwrap();
}
