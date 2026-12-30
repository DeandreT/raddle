//! Real SQLite inbox and answer routing with only the model replaced.
#![allow(clippy::unwrap_used)]

use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use chrono::Utc;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_sqlite::callouts::testing::{ScriptStep, ScriptedProvider};
use raddle_sqlite::callouts::{
    CALLOUT_QUEUE, CalloutHandler, ModelCallout, ModelDefaults, ModelOptions, ModelTextResult,
    TokenBudget,
};
use raddle_sqlite::{DeliveryKind, FailureDisposition, Scope, Store, Worker};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const TENANT: &str = "incident-ops";
const TYPED_RESULTS: &str = "incident-triage";
const TEXT_RESULTS: &str = "operator-notes";

#[path = "model_callouts/hosted.rs"]
mod hosted;

#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
struct Triage {
    severity: u32,
}

impl WireMessage for Triage {
    const NAME: &'static str = "fixture.triage";
    const VERSION: u32 = 2;
}

#[derive(Deserialize, JsonSchema, Serialize)]
struct EarlierTriage;

impl WireMessage for EarlierTriage {
    const NAME: &'static str = Triage::NAME;
    const VERSION: u32 = 1;
}

async fn enqueue(scope: &mut Scope<'_>, envelope: &Envelope) -> Uuid {
    let mut delivery = ModelCallout::delivery(Utc::now());
    delivery.max_attempts = 2;
    scope
        .stage("incident-ingress", TENANT, envelope, &[delivery])
        .await
        .unwrap()[0]
}

async fn assert_job(store: &Store, id: Uuid, status: &str, attempts: u32) {
    let job = store.inspect(TENANT, id).await.unwrap().unwrap();
    assert_eq!((job.status.as_str(), job.attempts), (status, attempts));
}

async fn record_result(route: &str, scope: &mut Scope<'_>) -> Result<(), FailureDisposition> {
    let tenant = scope.tenant().unwrap().to_owned();
    let bytes = scope.envelope().unwrap().unwrap().to_vec().unwrap();
    sqlx::query("INSERT INTO results (route, tenant, envelope) VALUES (?, ?, ?)")
        .bind(route)
        .bind(tenant)
        .bind(bytes)
        .execute(scope.connection())
        .await
        .unwrap();
    Ok(())
}

#[tokio::test]
async fn token_window_is_shared_and_expires_reported_usage_even_after_refused_answers() {
    let fixture = tempfile::tempdir().unwrap();
    let store = Store::open(fixture.path().join("token-window.sqlite"))
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let mut scope = store.begin().await.unwrap();
    let mut jobs = Vec::new();
    for callout in [
        ModelCallout::ask::<Triage>("invalid answer").unwrap(),
        ModelCallout::ask_text("over budget"),
        ModelCallout::ask_text("missing usage"),
        ModelCallout::ask_text("reported usage"),
    ] {
        jobs.push(enqueue(&mut scope, &Envelope::encode(&callout).unwrap()).await);
    }
    scope.commit(Utc::now()).await.unwrap();

    let time = Arc::new(AtomicU64::new(0));
    let fake_clock = time.clone();
    let begin = Instant::now();
    let budget = TokenBudget::with_clock(
        NonZeroU64::new(10).unwrap(),
        Duration::from_secs(2),
        move || begin + Duration::from_secs(fake_clock.load(Ordering::Relaxed)),
    )
    .unwrap();
    let first = ScriptedProvider::new([ScriptStep::AnswerWithUsage {
        answer: "not JSON".into(),
        total_tokens: 10,
    }]);
    let second = ScriptedProvider::new([
        ScriptStep::Answer("no usage supplied".into()),
        ScriptStep::AnswerWithUsage {
            answer: "usage supplied".into(),
            total_tokens: 3,
        },
    ]);
    let mut worker_a = Worker::try_new(store.clone(), Duration::from_secs(5)).unwrap();
    let mut handler = CalloutHandler::new(first.clone(), ModelDefaults::default())
        .with_token_budget(budget.clone());
    handler.route::<Triage>(TYPED_RESULTS).unwrap();
    handler.route_text(TEXT_RESULTS).unwrap();
    handler.register(&mut worker_a).unwrap();
    let mut worker_b = Worker::try_new(store.clone(), Duration::from_secs(5)).unwrap();
    let mut handler = CalloutHandler::new(second.clone(), ModelDefaults::default())
        .with_token_budget(budget.clone());
    handler.route::<Triage>(TYPED_RESULTS).unwrap();
    handler.route_text(TEXT_RESULTS).unwrap();
    handler.register(&mut worker_b).unwrap();

    assert!(worker_a.run_once().await.unwrap());
    assert_job(&store, jobs[0], "dead", 1).await;
    assert_eq!(first.take_requests().await.len(), 1);
    time.store(1, Ordering::Relaxed);
    assert_eq!(budget.tokens_in_window(), 10);
    assert!(worker_b.run_once().await.unwrap());
    assert_job(&store, jobs[1], "dead", 1).await;
    assert!(second.take_requests().await.is_empty());

    time.store(2, Ordering::Relaxed);
    assert_eq!(budget.tokens_in_window(), 0);
    assert!(worker_b.run_once().await.unwrap());
    assert_job(&store, jobs[2], "completed", 1).await;
    assert_eq!(budget.tokens_in_window(), 0);
    assert!(worker_b.run_once().await.unwrap());
    assert_job(&store, jobs[3], "completed", 1).await;
    assert_eq!(budget.tokens_in_window(), 3);
    assert_eq!(
        second
            .take_requests()
            .await
            .into_iter()
            .map(|request| request.prompt)
            .collect::<Vec<_>>(),
        ["missing usage", "reported usage"],
    );
    time.store(4, Ordering::Relaxed);
    assert_eq!(budget.tokens_in_window(), 0);
    store.close().await;
    fixture.close().unwrap();
}

#[cfg(feature = "model-callout-metrics")]
#[tokio::test]
async fn sqlite_exports_only_reported_tokens_with_callout_and_response_labels() {
    use opentelemetry::KeyValue;
    use opentelemetry::metrics::MeterProvider;
    use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
    use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};
    use raddle_sqlite::callouts::ModelCompletion;

    let exporter = InMemoryMetricExporter::default();
    let reader = PeriodicReader::builder(exporter.clone())
        .with_interval(Duration::from_secs(3600))
        .build();
    let meters = SdkMeterProvider::builder().with_reader(reader).build();
    let fixture = tempfile::tempdir().unwrap();
    let store = Store::open(fixture.path().join("usage.sqlite"))
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let mut scope = store.begin().await.unwrap();
    let mut rejected = ModelCallout::ask::<Triage>("prompt contents").unwrap();
    rejected.tag = Some("incident-triage".into());
    rejected.options.model_id = Some("requested-model".into());
    let rejected = enqueue(&mut scope, &Envelope::encode(&rejected).unwrap()).await;
    let unreported = ModelCallout::ask_text("prompt with no usage receipt");
    let unreported = enqueue(&mut scope, &Envelope::encode(&unreported).unwrap()).await;
    let mut reported = ModelCallout::ask_text("prompt with total only");
    reported.tag = Some("operator-notes".into());
    let reported = enqueue(&mut scope, &Envelope::encode(&reported).unwrap()).await;
    scope.commit(Utc::now()).await.unwrap();

    let mut completion = ModelCompletion::new("not JSON".into(), Some(9));
    completion.input_tokens = Some(6);
    completion.output_tokens = Some(2);
    completion.model_id = Some("actual-model".into());
    let provider = ScriptedProvider::new([
        ScriptStep::Completion(completion),
        ScriptStep::Answer("unreported".into()),
        ScriptStep::AnswerWithUsage {
            answer: "total only".into(),
            total_tokens: 4,
        },
    ]);
    let mut worker = Worker::try_new(store.clone(), Duration::from_secs(5)).unwrap();
    let mut handler = CalloutHandler::new(provider, ModelDefaults::default())
        .with_usage_metrics(&meters.meter("raddle.ai"));
    handler.route::<Triage>(TYPED_RESULTS).unwrap();
    handler.route_text(TEXT_RESULTS).unwrap();
    handler.register(&mut worker).unwrap();
    for (job, status) in [
        (rejected, "dead"),
        (unreported, "completed"),
        (reported, "completed"),
    ] {
        assert!(worker.run_once().await.unwrap());
        assert_job(&store, job, status, 1).await;
    }

    meters.force_flush().unwrap();
    let snapshots = exporter.get_finished_metrics().unwrap();
    assert_eq!(snapshots.len(), 1);
    let scope = snapshots[0].scope_metrics().next().unwrap();
    assert_eq!(scope.scope().name(), "raddle.ai");
    let metrics = scope.metrics().collect::<Vec<_>>();
    assert_eq!(metrics.len(), 3);
    for (name, expected) in [
        ("input_tokens", 6),
        ("output_tokens", 2),
        ("total_tokens", 9),
    ] {
        let metric = metrics
            .iter()
            .find(|metric| metric.name() == format!("raddle.ai.callout.{name}"))
            .unwrap();
        assert_eq!(metric.unit(), "{token}");
        let AggregatedMetrics::U64(MetricData::Sum(counter)) = metric.data() else {
            panic!("expected a monotonic token counter");
        };
        assert!(counter.is_monotonic());
        let points = counter.data_points().collect::<Vec<_>>();
        let measured = points
            .iter()
            .find(|point| point.value() == expected)
            .unwrap();
        let tags = measured.attributes().cloned().collect::<Vec<_>>();
        assert_eq!(tags.len(), 2);
        assert!(tags.contains(&KeyValue::new("raddle.ai.tag", "incident-triage")));
        assert!(tags.contains(&KeyValue::new("gen_ai.response.model", "actual-model")));
        if name == "total_tokens" {
            assert_eq!(points.len(), 2);
            let reported = points.iter().find(|point| point.value() == 4).unwrap();
            let tags = reported.attributes().cloned().collect::<Vec<_>>();
            assert_eq!(tags.len(), 2);
            assert!(tags.contains(&KeyValue::new("raddle.ai.tag", "operator-notes")));
            assert!(tags.contains(&KeyValue::new("gen_ai.response.model", "unspecified")));
        } else {
            assert_eq!(points.len(), 1);
        }
    }
    meters.shutdown().unwrap();
    store.close().await;
    fixture.close().unwrap();
}

#[tokio::test]
async fn prompt_limit_and_provider_deadline_preserve_durable_failure_disposition() {
    let fixture = tempfile::tempdir().unwrap();
    let store = Store::open(fixture.path().join("guardrails.sqlite"))
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let mut scope = store.begin().await.unwrap();
    let requests = [
        ModelCallout::ask_text("1234567🧪"),
        ModelCallout::ask_text("tag").with_context(&["雪"]).unwrap(),
        ModelCallout::ask_text("slow"),
        ModelCallout::ask_text("123456🧪"),
    ];
    let mut jobs = Vec::new();
    for callout in requests {
        jobs.push(enqueue(&mut scope, &Envelope::encode(&callout).unwrap()).await);
    }
    scope.commit(Utc::now()).await.unwrap();

    let provider = ScriptedProvider::new([
        ScriptStep::Delayed {
            delay: Duration::from_secs(10),
            answer: "too late".into(),
        },
        ScriptStep::Answer("accepted at the limit".into()),
    ]);
    let mut worker = Worker::try_new(store.clone(), Duration::from_secs(5)).unwrap();
    let mut callouts = CalloutHandler::new(provider.clone(), ModelDefaults::default())
        .with_prompt_limit(NonZeroUsize::new(8).unwrap())
        .with_provider_timeout(Duration::from_millis(30))
        .unwrap();
    callouts.route_text(TEXT_RESULTS).unwrap();
    callouts.register(&mut worker).unwrap();
    let mut results = Worker::try_new(store.clone(), Duration::from_secs(5)).unwrap();
    results
        .handle(
            TEXT_RESULTS,
            Codecs::default(),
            |reply: ModelTextResult, _| {
                Box::pin(async move {
                    assert_eq!(reply.text, "accepted at the limit");
                    Ok(())
                })
            },
        )
        .unwrap();

    for id in &jobs[..2] {
        assert!(worker.run_once().await.unwrap());
        assert_job(&store, *id, "dead", 1).await;
    }
    assert!(provider.take_requests().await.is_empty());
    assert!(worker.run_once().await.unwrap());
    assert_job(&store, jobs[2], "ready", 1).await;
    assert!(!results.run_once().await.unwrap());
    assert_eq!(provider.take_requests().await[0].prompt, "slow");
    assert!(worker.run_once().await.unwrap());
    assert_job(&store, jobs[3], "completed", 1).await;
    let requests = provider.take_requests().await;
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].prompt, "123456🧪");
    assert!(results.run_once().await.unwrap());
    assert!(!results.run_once().await.unwrap());
    store.close().await;
    fixture.close().unwrap();
}

#[tokio::test]
async fn provider_cooldown_is_persisted_and_respected_by_ordinary_sqlite_claims() {
    let fixture = tempfile::tempdir().unwrap();
    let path = fixture.path().join("provider-cooldown.sqlite");
    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    let mut scope = store.begin().await.unwrap();
    let callout = ModelCallout::ask_text("retry after provider cooldown");
    let job = enqueue(&mut scope, &Envelope::encode(&callout).unwrap()).await;
    scope.commit(Utc::now()).await.unwrap();

    let provider =
        ScriptedProvider::new([ScriptStep::Fail, ScriptStep::Answer("recovered".into())]);
    let budget = Duration::from_secs(5);
    let delay = NonZeroU32::new(2000).unwrap();
    let new_worker = |store: Store| {
        let mut worker = Worker::try_new(store, budget).unwrap();
        let mut handler = CalloutHandler::new(provider.clone(), ModelDefaults::default())
            .with_provider_retry_cooldown(delay);
        handler.route_text(TEXT_RESULTS).unwrap();
        handler.register(&mut worker).unwrap();
        worker
    };
    let worker = new_worker(store.clone());
    let before = Utc::now().timestamp_millis();
    assert!(worker.run_once().await.unwrap());
    let after = Utc::now().timestamp_millis();
    assert_job(&store, job, "ready", 1).await;
    assert_eq!(provider.take_requests().await.len(), 1);
    drop(worker);
    store.close().await;

    let store = Store::open(&path).await.unwrap();
    let mut inspection = store.begin().await.unwrap();
    let due: i64 = sqlx::query_scalar("SELECT available_at FROM raddle_jobs WHERE id = ?")
        .bind(job.to_string())
        .fetch_one(inspection.connection())
        .await
        .unwrap();
    inspection.rollback().await.unwrap();
    let delay = i64::from(delay.get());
    assert!((before + delay..=after + delay).contains(&due));
    let early = chrono::DateTime::from_timestamp_millis(due - 1000).unwrap();
    assert!(
        store
            .claim_for(DeliveryKind::Local, CALLOUT_QUEUE, 1, budget, early)
            .await
            .unwrap()
            .is_empty()
    );

    let due = chrono::DateTime::from_timestamp_millis(due + 1).unwrap();
    tokio::time::sleep((due - Utc::now()).to_std().unwrap_or_default()).await;
    let worker = new_worker(store.clone());
    assert!(worker.run_once().await.unwrap());
    assert_job(&store, job, "completed", 2).await;
    assert_eq!(provider.take_requests().await.len(), 1);
    let mut results = Worker::try_new(store.clone(), budget).unwrap();
    results
        .handle(
            TEXT_RESULTS,
            Codecs::default(),
            |result: ModelTextResult, _| {
                Box::pin(async move {
                    assert_eq!(result.text, "recovered");
                    Ok(())
                })
            },
        )
        .unwrap();
    assert!(results.run_once().await.unwrap());
    assert!(!results.run_once().await.unwrap());
    drop(results);
    drop(worker);
    store.close().await;
    fixture.close().unwrap();
}

#[tokio::test]
async fn exhausted_script_records_the_attempt_without_reusing_an_answer() {
    use raddle_sqlite::callouts::{ModelProvider, ModelRequest, testing::ScriptError};

    // Observe the provider error before the worker maps it to a retry.
    struct CheckedScript(ScriptedProvider);
    impl ModelProvider for CheckedScript {
        type Error = ScriptError;

        async fn complete(&self, request: ModelRequest) -> Result<String, Self::Error> {
            let second = request.prompt == "second";
            let result = self.0.complete(request).await;
            if second {
                assert!(matches!(&result, Err(ScriptError::Exhausted)));
            }
            result
        }
    }

    let fixture = tempfile::tempdir().unwrap();
    let path = fixture.path().join("exhausted.sqlite");
    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    let script = ScriptedProvider::new([ScriptStep::Answer("only answer".into())]);
    let mut handler = CalloutHandler::new(CheckedScript(script.clone()), ModelDefaults::default());
    handler.route_text(TEXT_RESULTS).unwrap();
    let mut worker = Worker::try_new(store.clone(), Duration::from_secs(5)).unwrap();
    handler.register(&mut worker).unwrap();

    let first = Envelope::encode(&ModelCallout::ask_text("first")).unwrap();
    let second = Envelope::encode(&ModelCallout::ask_text("second")).unwrap();
    let mut jobs = Vec::new();
    for call in [&first, &second] {
        let mut scope = store.begin().await.unwrap();
        jobs.push(enqueue(&mut scope, call).await);
        scope.commit(Utc::now()).await.unwrap();
        assert!(worker.run_once().await.unwrap());
    }
    let requests = script.take_requests().await;
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].prompt, "first");
    assert_eq!(requests[1].prompt, "second");
    drop(worker);
    store.close().await;

    let reopened = Store::open(&path).await.unwrap();
    assert_job(&reopened, jobs[0], "completed", 1).await;
    assert_job(&reopened, jobs[1], "ready", 1).await;
    let mut scope = reopened.begin().await.unwrap();
    let answers: Vec<Vec<u8>> =
        sqlx::query_scalar("SELECT envelope FROM raddle_jobs WHERE destination = ?")
            .bind(TEXT_RESULTS)
            .fetch_all(scope.connection())
            .await
            .unwrap();
    scope.rollback().await.unwrap();
    assert_eq!(answers.len(), 1);
    let answer = Envelope::from_slice(&answers[0], Default::default()).unwrap();
    assert_eq!(answer.causation_id(), Some(first.id()));
    assert_eq!(answer.correlation_id(), Some(first.id()));
    let result = answer.decode::<ModelTextResult>().unwrap();
    assert_eq!(result.callout.prompt, "first");
    assert_eq!(result.text, "only answer");
    reopened.close().await;
    fixture.close().unwrap();
}

#[tokio::test]
async fn registered_callout_reopens_and_routes_only_successful_results() {
    let fixture = tempfile::tempdir().unwrap();
    let path = fixture.path().join("callouts.sqlite");
    let producer = Store::open(&path).await.unwrap();
    producer.migrate().await.unwrap();
    let mut scope = producer.begin().await.unwrap();
    sqlx::query("CREATE TABLE results (route TEXT, tenant TEXT, envelope BLOB)")
        .execute(scope.connection())
        .await
        .unwrap();

    let correlation = Uuid::new_v4();
    let mut context = vec!["before enqueue"];
    let mut request = ModelCallout::ask::<Triage>("Triage the incident")
        .unwrap()
        .with_context(&context)
        .unwrap();
    context[0] = "changed before enqueue";
    request.tag = Some("triage".into());
    request.options = ModelOptions {
        system_prompt: Some("Use severity codes".into()),
        model_id: Some("triage-specialist".into()),
        temperature: Some(0.25),
        max_output_tokens: Some(128),
    };
    let structured = Envelope::encode(&request)
        .unwrap()
        .correlated(correlation, Uuid::new_v4())
        .unwrap()
        .with_header("tenant".into(), "other-team".into())
        .unwrap();
    let retry = Envelope::encode(&ModelCallout::ask::<Triage>("Retry me").unwrap()).unwrap();
    let malformed = Envelope::encode(&ModelCallout::ask::<Triage>("Malformed").unwrap()).unwrap();
    let unregistered =
        Envelope::encode(&ModelCallout::ask::<EarlierTriage>("No registered version").unwrap())
            .unwrap();
    let mut text_callout = ModelCallout::ask_text("Write an operator note");
    text_callout.tag = Some("incident-note".into());
    let text = Envelope::encode(&text_callout).unwrap();

    let structured_job = enqueue(&mut scope, &structured).await;
    let malformed_job = enqueue(&mut scope, &malformed).await;
    let unregistered_job = enqueue(&mut scope, &unregistered).await;
    let text_job = enqueue(&mut scope, &text).await;
    let retry_job = enqueue(&mut scope, &retry).await;
    scope.commit(Utc::now()).await.unwrap();

    let mut rolled_back = producer.begin().await.unwrap();
    let cancelled =
        Envelope::encode(&ModelCallout::ask::<Triage>("Must not execute").unwrap()).unwrap();
    let cancelled_job = enqueue(&mut rolled_back, &cancelled).await;
    rolled_back.rollback().await.unwrap();
    producer.close().await;

    let store = Store::open(&path).await.unwrap();
    assert_job(&store, structured_job, "ready", 0).await;
    assert!(
        store
            .inspect(TENANT, cancelled_job)
            .await
            .unwrap()
            .is_none()
    );
    let provider = ScriptedProvider::new([
        ScriptStep::json(&Triage { severity: 3 }).unwrap(),
        ScriptStep::Answer("not JSON".into()),
        ScriptStep::Answer("Check the log".into()),
        ScriptStep::Fail,
        ScriptStep::json(&Triage { severity: 1 }).unwrap(),
    ]);
    let mut worker = Worker::try_new(store.clone(), Duration::from_secs(5)).unwrap();
    let mut callouts = CalloutHandler::new(
        provider.clone(),
        ModelDefaults {
            system_prompt: Some("Worker default instructions".into()),
            model_id: Some("worker-default-model".into()),
        },
    );
    callouts.route::<Triage>(TYPED_RESULTS).unwrap();
    callouts.route_text(TEXT_RESULTS).unwrap();
    callouts.register(&mut worker).unwrap();

    let mut results = Worker::try_new(store.clone(), Duration::from_secs(5)).unwrap();
    results
        .handle(TYPED_RESULTS, Codecs::default(), |_: Triage, scope| {
            Box::pin(record_result(TYPED_RESULTS, scope))
        })
        .unwrap();
    results
        .handle(
            TEXT_RESULTS,
            Codecs::default(),
            |_: ModelTextResult, scope| Box::pin(record_result(TEXT_RESULTS, scope)),
        )
        .unwrap();
    assert!(!results.run_once().await.unwrap());

    assert!(worker.run_once().await.unwrap());
    assert_job(&store, structured_job, "completed", 1).await;
    assert!(results.run_once().await.unwrap());
    assert!(worker.run_once().await.unwrap());
    assert_job(&store, malformed_job, "dead", 1).await;
    assert!(worker.run_once().await.unwrap());
    assert_job(&store, unregistered_job, "dead", 1).await;
    assert!(!results.run_once().await.unwrap());
    assert!(worker.run_once().await.unwrap());
    assert_job(&store, text_job, "completed", 1).await;
    assert!(results.run_once().await.unwrap());
    assert!(worker.run_once().await.unwrap());
    assert_job(&store, retry_job, "ready", 1).await;
    assert!(!results.run_once().await.unwrap());

    // The ordinary SQLite worker schedules the first retry one second later.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(worker.run_once().await.unwrap());
    assert_job(&store, retry_job, "completed", 2).await;
    assert!(results.run_once().await.unwrap());
    assert!(!results.run_once().await.unwrap());
    assert!(!worker.run_once().await.unwrap());

    let requests = provider.take_requests().await;
    assert_eq!(requests.len(), 5);
    let first = &requests[0];
    assert_eq!(first.prompt, "Triage the incident\n\n[\"before enqueue\"]");
    assert_eq!(first.model_id.as_deref(), Some("triage-specialist"));
    assert_eq!(first.system_prompt.as_deref(), Some("Use severity codes"));
    assert_eq!(first.temperature, Some(0.25));
    assert_eq!(first.max_output_tokens, Some(128));
    assert_eq!(
        first.response_schema.as_ref(),
        Some(&schemars::schema_for!(Triage))
    );
    for request in &requests[1..] {
        assert_eq!(request.model_id.as_deref(), Some("worker-default-model"));
        assert_eq!(
            request.system_prompt.as_deref(),
            Some("Worker default instructions")
        );
    }
    assert_eq!(requests[1].prompt, "Malformed");
    assert_eq!(requests[2].prompt, "Write an operator note");
    assert!(requests[2].response_schema.is_none());
    assert_eq!(requests[3].prompt, "Retry me");
    assert_eq!(requests[4].prompt, requests[3].prompt);

    drop((worker, results));
    store.close().await;
    let reopened = Store::open(&path).await.unwrap();
    let mut scope = reopened.begin().await.unwrap();
    let rows: Vec<(String, String, Vec<u8>)> =
        sqlx::query_as("SELECT route, tenant, envelope FROM results ORDER BY rowid")
            .fetch_all(scope.connection())
            .await
            .unwrap();
    scope.rollback().await.unwrap();
    assert_eq!(rows.len(), 3);
    for ((route, tenant, bytes), (expected_route, parent, expected_correlation)) in
        rows.iter().zip([
            (TYPED_RESULTS, structured.id(), correlation),
            (TEXT_RESULTS, text.id(), text.id()),
            (TYPED_RESULTS, retry.id(), retry.id()),
        ])
    {
        let result = Envelope::from_slice(bytes, Default::default()).unwrap();
        assert_eq!(route, expected_route);
        assert_eq!(tenant, TENANT);
        assert!(!result.headers().contains_key("tenant"));
        assert_ne!(result.id(), parent);
        assert_eq!(result.causation_id(), Some(parent));
        assert_eq!(result.correlation_id(), Some(expected_correlation));
    }
    let typed = |index: usize| {
        Envelope::from_slice(&rows[index].2, Default::default())
            .unwrap()
            .decode::<Triage>()
            .unwrap()
    };
    assert_eq!(typed(0), Triage { severity: 3 });
    assert_eq!(typed(2), Triage { severity: 1 });
    let note = Envelope::from_slice(&rows[1].2, Default::default())
        .unwrap()
        .decode::<ModelTextResult>()
        .unwrap();
    assert_eq!(note.text, "Check the log");
    assert_eq!(note.callout.tag.as_deref(), Some("incident-note"));
    assert_eq!(note.callout.prompt, "Write an operator note");
    assert!(note.callout.options.model_id.is_none());
    assert_job(&reopened, retry_job, "completed", 2).await;
    assert_job(&reopened, malformed_job, "dead", 1).await;
    reopened.close().await;
    fixture.close().unwrap();
}
