//! Real SQS SDK with a scripted HTTP peer and disposable PostgreSQL.
use super::{Envelope, Event, Queue, ReceiveSettings, Script, Timing, json};
use raddle::{
    RuntimeBuilder,
    grouping::{Dispatch, GroupId},
    sequencing::SlotSet,
};
use raddle_host::{Host, HostError, ServiceFailure};
use raddle_messaging::{BusBuilder, LocalQueue, QueueMode, QueueSettings, TrustedOrigin};
use raddle_postgres::{
    Store,
    cluster::{AgentSpec, Cluster, ClusterOptions, NativeSlot},
};
use raddle_sqs::{ListenMode, NativeQueue};
use sqlx::PgPool;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    time::Duration,
};
use tokio::{sync::Notify, time::timeout};

const WAIT: Duration = Duration::from_secs(25);

#[tokio::test]
async fn only_bound_standard_slot_accepts_native_settings() {
    let client = aws_sdk_sqs::Client::from_conf(
        aws_sdk_sqs::Config::builder()
            .behavior_version_latest()
            .region(aws_sdk_sqs::config::Region::new("us-east-1"))
            .endpoint_url("http://127.0.0.1:1")
            .build(),
    );
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    let (inline, _) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    builder.local("handler", inline).unwrap();
    builder
        .handle("handler", |_: Event, _| async { Ok(()) })
        .unwrap();
    let bus = builder.build();
    let bind = |name: &str, mode, batch_size| {
        NativeQueue::bind(
            client.clone(),
            Queue::from_url(format!("http://127.0.0.1:1/000000000000/{name}")).unwrap(),
            ReceiveSettings {
                mode,
                batch_size,
                ..Default::default()
            },
            &bus,
            "handler",
            TrustedOrigin::authenticated("north", "trusted", None).unwrap(),
            SlotSet::new("orders", 2).unwrap(),
            0,
            |_| false,
        )
    };
    assert!(bind("orders1", ListenMode::NativeAck, 1).is_ok());
    assert!(bind("orders2", ListenMode::NativeAck, 1).is_err());
    assert!(bind("orders1.fifo", ListenMode::NativeAck, 1).is_err());
    assert!(bind("orders1", ListenMode::Inline, 1).is_err());
    assert!(bind("orders1", ListenMode::NativeAck, 2).is_err());
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL"]
async fn stop_joins_renewed_native_callback_and_delete_without_companion(pool: PgPool) {
    timeout(WAIT, exercise(pool, Case::Drain)).await.unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL"]
async fn delayed_receipt_after_lease_loss_never_enters_handler(pool: PgPool) {
    timeout(WAIT, exercise(pool, Case::Stale)).await.unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL"]
async fn lost_renewal_stops_callback_without_delete_or_release(pool: PgPool) {
    timeout(WAIT, exercise(pool, Case::LostRenewal))
        .await
        .unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL"]
async fn lost_delete_is_not_success_or_a_second_settlement(pool: PgPool) {
    timeout(WAIT, exercise(pool, Case::LostDelete))
        .await
        .unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL"]
async fn held_delete_excludes_new_owner_until_join(pool: PgPool) {
    timeout(WAIT, exercise(pool, Case::HeldDelete))
        .await
        .unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL"]
async fn failed_withdrawal_retries_only_the_retained_token(pool: PgPool) {
    timeout(WAIT, exercise(pool, Case::Withdrawal))
        .await
        .unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL"]
async fn retry_after_unobserved_release_preserves_successor(pool: PgPool) {
    timeout(WAIT, exercise(pool, Case::UnobservedRelease))
        .await
        .unwrap();
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Case {
    Drain,
    Stale,
    LostRenewal,
    LostDelete,
    HeldDelete,
    Withdrawal,
    UnobservedRelease,
}

async fn exercise(pool: PgPool, case: Case) {
    Store::new(pool.clone()).migrate().await.unwrap();
    let slots = SlotSet::new("orders", 2).unwrap();
    let original = Envelope::encode(&Event("original".into())).unwrap();
    let group = GroupId::new("水");
    let slot = slots.slot("north", Some(&group), original.id());
    let name = format!("orders{}", slot + 1);
    let expected_queue = name.clone();
    let original = original
        .with_dispatch(Dispatch::resolved(Some(group), None))
        .unwrap();
    let bytes = original.to_vec().unwrap();
    let wire = String::from_utf8(bytes.clone()).unwrap();
    let renewed = Arc::new(Notify::new());
    let signal = renewed.clone();
    let receiving = Arc::new(Notify::new());
    let arrived = receiving.clone();
    let (resume, delayed) = mpsc::channel();
    let deleting = Arc::new(Notify::new());
    let delete_started = deleting.clone();
    let mut pulled = false;
    let script = Script::respond(move |addr, op, body| {
        assert_eq!(
            body["QueueUrl"],
            format!("http://{addr}/000000000000/{expected_queue}")
        );
        Some(match op {
            "AmazonSQS.ReceiveMessage" => {
                assert!(!pulled);
                pulled = true;
                assert_eq!(body["MaxNumberOfMessages"], 1);
                if case == Case::Stale {
                    arrived.notify_one();
                    delayed.recv_timeout(Duration::from_secs(4)).unwrap();
                }
                json!({"Messages":[{"MessageId":"provider","ReceiptHandle":"receipt","Body":wire}]})
            }
            "AmazonSQS.ChangeMessageVisibilityBatch" => {
                assert_eq!(body["Entries"][0]["ReceiptHandle"], "receipt");
                assert!(body["Entries"][0]["VisibilityTimeout"].as_u64().unwrap() > 0);
                signal.notify_one();
                if case == Case::LostRenewal {
                    return None;
                }
                json!({"Successful":[{"Id":"0"}]})
            }
            "AmazonSQS.DeleteMessage" => {
                assert_eq!(body["ReceiptHandle"], "receipt");
                if case == Case::HeldDelete {
                    delete_started.notify_one();
                    delayed.recv_timeout(Duration::from_secs(4)).unwrap();
                }
                if case == Case::LostDelete {
                    return None;
                }
                json!({})
            }
            _ => panic!("unexpected SDK call"),
        })
    });
    let started = Arc::new(Notify::new());
    let finish = Arc::new(Notify::new());
    let verified = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(AtomicUsize::new(0));
    let completed = Arc::new(AtomicUsize::new(0));
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    let (inline, _) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    builder.local("handler", inline).unwrap();
    builder
        .handle("handler", {
            let started = started.clone();
            let finish = finish.clone();
            let entered = entered.clone();
            let completed = completed.clone();
            move |Event(value), context| {
                let started = started.clone();
                let finish = finish.clone();
                let entered = entered.clone();
                let completed = completed.clone();
                async move {
                    assert_eq!(value, "original");
                    assert_eq!(context.origin().tenant(), "north");
                    assert_eq!(
                        context
                            .envelope()
                            .dispatch()
                            .unwrap()
                            .group()
                            .unwrap()
                            .as_str(),
                        "水"
                    );
                    entered.fetch_add(1, Ordering::SeqCst);
                    started.notify_one();
                    finish.notified().await;
                    completed.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }
            }
        })
        .unwrap();
    let bus = builder.build();
    let bind = |name: &str| {
        let bytes = bytes.clone();
        let verified = verified.clone();
        NativeQueue::bind(
            script.client.clone(),
            Queue::from_url(format!("http://{}/000000000000/{name}", script.addr)).unwrap(),
            ReceiveSettings {
                mode: ListenMode::NativeAck,
                batch_size: 1,
                wait_seconds: 1,
                visibility_seconds: if case == Case::HeldDelete { 8 } else { 4 },
                timing: Timing::new(Duration::from_secs(if case == Case::HeldDelete {
                    3
                } else {
                    1
                }))
                .unwrap(),
                ..Default::default()
            },
            &bus,
            "handler",
            TrustedOrigin::authenticated("north", "trusted", None).unwrap(),
            slots.clone(),
            slot,
            move |e| {
                verified.fetch_add(1, Ordering::SeqCst);
                e.to_vec().is_ok_and(|b| b == bytes)
            },
        )
    };
    assert!(bind(&format!("orders{}", 2 - slot)).is_err());
    assert!(bind("orders1.fifo").is_err());
    let native = bind(&name).unwrap();
    let agent = native.agent().to_owned();
    let options = ClusterOptions::new(
        "native-sqs",
        &["worker"],
        vec![
            AgentSpec::leader("worker").unwrap(),
            AgentSpec::new(&agent, "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(WAIT + WAIT, WAIT, Duration::from_secs(4))
    .unwrap();
    let cluster = Cluster::connect(pool.clone(), options).await.unwrap();
    let first = cluster.register("first", &["worker"]).await.unwrap();
    let leader = cluster.acquire_leadership(&first).await.unwrap().unwrap();
    let mut host = Host::new(WAIT).unwrap();
    let (start, retirement) = native.register(&mut host, cluster.clone(), first).unwrap();
    let physical = NativeSlot::new("sqs", &slots, slot).unwrap();
    assert_eq!(physical.agent(), agent);
    let mut transfer = None;
    let withdrawal_fault = matches!(case, Case::Withdrawal | Case::UnobservedRelease);
    if withdrawal_fault {
        sqlx::raw_sql(
            "CREATE FUNCTION refuse_release() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN RAISE EXCEPTION 'release refused'; END; $$;
             CREATE TRIGGER refuse BEFORE DELETE ON raddle_native_slot_grants
             FOR EACH ROW EXECUTE FUNCTION refuse_release()",
        )
        .execute(&pool)
        .await
        .unwrap();
    }
    script.no_calls();
    let handle = host.handle();
    let task = tokio::spawn(host.run());
    assert!(start.request(&leader).await.unwrap());
    if case == Case::Stale {
        receiving.notified().await;
        let changed = sqlx::query("UPDATE raddle_cluster_agents SET lease_until=clock_timestamp() WHERE namespace='native-sqs' AND name=$1")
                .bind(&agent).execute(&pool).await.unwrap();
        assert_eq!(changed.rows_affected(), 1);
        resume.send(()).unwrap();
    } else {
        started.notified().await;
        if matches!(case, Case::Drain | Case::HeldDelete) || withdrawal_fault {
            handle.shutdown();
        }
        renewed.notified().await;
        if case != Case::LostRenewal {
            assert!(!task.is_finished());
            finish.notify_one();
        }
        if case == Case::HeldDelete {
            deleting.notified().await;
            let lease = compete(&pool, &cluster, &physical).await;
            assert!(!task.is_finished());
            assert!(!retirement.retry().await.unwrap());
            transfer = Some(lease);
            resume.send(()).unwrap();
        }
    }
    let outcome = task.await.unwrap();
    if matches!(case, Case::Drain | Case::HeldDelete) {
        outcome.unwrap();
    } else {
        assert!(matches!(
            outcome,
            Err(HostError::ServiceFailed {
                failure: ServiceFailure::Transient,
                ..
            })
        ));
    }
    assert_eq!(verified.load(Ordering::SeqCst), 1);
    assert_eq!(
        entered.load(Ordering::SeqCst),
        usize::from(case != Case::Stale)
    );
    assert_eq!(
        completed.load(Ordering::SeqCst),
        usize::from(!matches!(case, Case::Stale | Case::LostRenewal))
    );
    if withdrawal_fault {
        let retained = token(&pool, &agent).await;
        let lease = compete(&pool, &cluster, &physical).await;
        assert!(retirement.retry().await.is_err());
        assert_eq!(token(&pool, &agent).await, retained);
        sqlx::query("DROP TRIGGER refuse ON raddle_native_slot_grants")
            .execute(&pool)
            .await
            .unwrap();
        if case == Case::UnobservedRelease {
            // Model a committed release whose response the provider never saw.
            let deleted = sqlx::query(
                "DELETE FROM raddle_native_slot_grants
                 WHERE namespace='native-sqs' AND agent=$1 AND token=$2",
            )
            .bind(&agent)
            .bind(retained)
            .execute(&pool)
            .await
            .unwrap();
            assert_eq!(deleted.rows_affected(), 1);
        } else {
            assert!(retirement.clone().retry().await.unwrap());
        }
        transfer = Some(lease);
    }
    if let Some(lease) = transfer {
        let successor = cluster
            .claim_native_slot(&lease, &physical)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            retirement.retry().await.unwrap(),
            case == Case::UnobservedRelease
        );
        successor.check().await.unwrap();
        successor.into_retirement().withdraw().await.unwrap();
    }
    assert!(!retirement.retry().await.unwrap());
    let ops: Vec<_> = script.calls.try_iter().map(|(op, _)| op).collect();
    assert_eq!(ops.first().unwrap(), "AmazonSQS.ReceiveMessage");
    let renewal = "AmazonSQS.ChangeMessageVisibilityBatch";
    match case {
        Case::Stale => assert_eq!(ops.len(), 1),
        Case::LostRenewal => assert_eq!(ops, ["AmazonSQS.ReceiveMessage", renewal]),
        Case::Drain
        | Case::LostDelete
        | Case::HeldDelete
        | Case::Withdrawal
        | Case::UnobservedRelease => {
            assert!(ops.len() >= 3);
            assert!(ops[1..ops.len() - 1].iter().all(|op| op == renewal));
            assert_eq!(ops.last().unwrap(), "AmazonSQS.DeleteMessage");
        }
    }
    for table in ["raddle_jobs", "raddle_native_slot_grants"] {
        let count: i64 = sqlx::query_scalar(&format!("SELECT count(*) FROM {table}"))
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 0);
    }
}

async fn token(pool: &PgPool, agent: &str) -> uuid::Uuid {
    sqlx::query_scalar(
        "SELECT token FROM raddle_native_slot_grants WHERE namespace='native-sqs' AND agent=$1",
    )
    .bind(agent)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn compete(
    pool: &PgPool,
    cluster: &Cluster,
    physical: &NativeSlot,
) -> raddle_postgres::cluster::Lease {
    let next = cluster.register("next", &["worker"]).await.unwrap();
    let changed = sqlx::query(
        "UPDATE raddle_cluster_agents SET lease_until=CASE WHEN owner IS NOT NULL THEN clock_timestamp() END
         WHERE namespace='native-sqs' AND name=$1",
    )
    .bind(physical.agent())
    .execute(pool)
    .await
    .unwrap();
    assert_eq!(changed.rows_affected(), 1);
    let lease = cluster
        .acquire(&next, physical.agent())
        .await
        .unwrap()
        .unwrap();
    assert!(lease.epoch() > 1);
    assert!(
        cluster
            .claim_native_slot(&lease, physical)
            .await
            .unwrap()
            .is_none()
    );
    lease
}
