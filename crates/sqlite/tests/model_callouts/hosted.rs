use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use raddle::wire::{Codecs, Envelope};
use raddle_host::{Host, HostError, HostHandle, RestartPolicy, ServiceFailure};
use raddle_sqlite::callouts::testing::{ScriptError, ScriptStep, ScriptedProvider};
use raddle_sqlite::callouts::{
    CalloutHandler, CalloutReceiver, ModelCallout, ModelDefaults, ModelProvider, ModelRequest,
    ModelTextResult,
};
use raddle_sqlite::{Delivery, DeliveryKind, Store, Worker};
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinHandle;
use uuid::Uuid;

use super::{TENANT, TEXT_RESULTS, Triage, assert_job, enqueue, record_result};

const WAIT: Duration = Duration::from_secs(10);

struct GatedScript {
    script: ScriptedProvider,
    entered: mpsc::Sender<String>,
    release: Arc<Semaphore>,
}

impl ModelProvider for GatedScript {
    type Error = ScriptError;

    async fn complete(&self, request: ModelRequest) -> Result<String, Self::Error> {
        let prompt = request.prompt.clone();
        let answer = self.script.complete(request).await?;
        self.entered.send(prompt).await.unwrap();
        self.release.acquire().await.unwrap().forget();
        Ok(answer)
    }
}

fn start<P: ModelProvider>(
    receiver: CalloutReceiver<P>,
) -> (HostHandle, JoinHandle<Result<(), HostError>>) {
    let mut host = Host::new(WAIT).unwrap();
    let receiver = Arc::new(receiver);
    host.service(
        "hosted-callouts",
        RestartPolicy::NEVER,
        move |mut context| {
            let receiver = Arc::clone(&receiver);
            async move {
                context.set_ready(true);
                receiver
                    .run(context.cancelled())
                    .await
                    .map_err(|_| ServiceFailure::Permanent)
            }
        },
    )
    .unwrap();
    let handle = host.handle();
    (handle, tokio::spawn(host.run()))
}

async fn stop(handle: HostHandle, task: JoinHandle<Result<(), HostError>>) {
    handle.shutdown();
    tokio::time::timeout(WAIT, task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

async fn entered(signals: &mut mpsc::Receiver<String>) -> String {
    tokio::time::timeout(WAIT, signals.recv())
        .await
        .unwrap()
        .unwrap()
}

async fn database() -> (tempfile::TempDir, Store) {
    let fixture = tempfile::tempdir().unwrap();
    let store = Store::open(fixture.path().join("hosted-callouts.sqlite"))
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let mut scope = store.begin().await.unwrap();
    sqlx::query(
        "CREATE TABLE results (route TEXT NOT NULL, tenant TEXT NOT NULL, envelope BLOB NOT NULL)",
    )
    .execute(scope.connection())
    .await
    .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    (fixture, store)
}

fn text_calls<P: ModelProvider>(provider: P) -> CalloutHandler<P> {
    let mut calls = CalloutHandler::new(provider, ModelDefaults::default());
    calls.route_text(TEXT_RESULTS).unwrap();
    calls
}

fn answers(store: &Store) -> Worker {
    let mut worker = Worker::try_new(store.clone(), WAIT).unwrap();
    worker
        .handle::<ModelTextResult, _>(TEXT_RESULTS, Codecs::default(), |_, scope| {
            Box::pin(record_result(TEXT_RESULTS, scope))
        })
        .unwrap();
    worker
}

async fn consume(worker: &Worker) {
    tokio::time::timeout(WAIT, async {
        while !worker.run_once().await.unwrap() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

async fn recorded_answers(store: &Store) -> Vec<(Uuid, String, String)> {
    let mut scope = store.begin().await.unwrap();
    let bytes: Vec<Vec<u8>> = sqlx::query_scalar(
        "SELECT envelope FROM results WHERE route = ? AND tenant = ? ORDER BY rowid",
    )
    .bind(TEXT_RESULTS)
    .bind(TENANT)
    .fetch_all(scope.connection())
    .await
    .unwrap();
    scope.rollback().await.unwrap();
    bytes
        .into_iter()
        .map(|bytes| {
            let envelope = Envelope::from_slice(&bytes, Default::default()).unwrap();
            let answered = Codecs::default()
                .decode::<ModelTextResult>(&envelope)
                .unwrap();
            (
                envelope.causation_id().unwrap(),
                answered.callout.prompt,
                answered.text,
            )
        })
        .collect()
}

#[tokio::test]
async fn hosted_callouts_overlap_at_two_without_blocking_unrelated_sqlite_work() {
    let (_fixture, store) = database().await;
    let first = Envelope::encode(&ModelCallout::ask_text("first")).unwrap();
    let second = Envelope::encode(&ModelCallout::ask_text("second")).unwrap();
    let third = Envelope::encode(&ModelCallout::ask_text("third")).unwrap();
    let mut scope = store.begin().await.unwrap();
    let first_job = enqueue(&mut scope, &first).await;
    let second_job = enqueue(&mut scope, &second).await;
    let third_job = enqueue(&mut scope, &third).await;
    let unrelated = scope
        .stage(
            "fixture",
            TENANT,
            &Envelope::encode(&Triage { severity: 1 }).unwrap(),
            &[Delivery::new(DeliveryKind::Local, "unrelated", Utc::now())],
        )
        .await
        .unwrap()[0];
    scope.commit(Utc::now()).await.unwrap();

    let (signal, mut signals) = mpsc::channel(4);
    let release = Arc::new(Semaphore::new(0));
    let script = ScriptedProvider::new([
        ScriptStep::Answer("first completion".into()),
        ScriptStep::Answer("second completion".into()),
        ScriptStep::Answer("third completion".into()),
    ]);
    let provider = GatedScript {
        script: script.clone(),
        entered: signal,
        release: Arc::clone(&release),
    };
    let (host, task) = start(
        text_calls(provider)
            .hosted(
                store.clone(),
                NonZeroUsize::new(2).unwrap(),
                Duration::from_millis(5),
            )
            .unwrap(),
    );
    let mut in_flight = [entered(&mut signals).await, entered(&mut signals).await];
    in_flight.sort();
    assert_eq!(in_flight, ["first", "second"]);
    assert_job(&store, first_job, "active", 1).await;
    assert_job(&store, second_job, "active", 1).await;
    assert_job(&store, third_job, "ready", 0).await;
    assert!(recorded_answers(&store).await.is_empty());

    let mut unrelated_worker = Worker::try_new(store.clone(), WAIT).unwrap();
    unrelated_worker
        .handle::<Triage, _>("unrelated", Codecs::default(), |_, scope| {
            Box::pin(record_result("unrelated", scope))
        })
        .unwrap();
    consume(&unrelated_worker).await;
    assert_job(&store, unrelated, "completed", 1).await;
    assert_job(&store, third_job, "ready", 0).await;
    assert!(signals.try_recv().is_err());
    assert_eq!(script.take_requests().await.len(), 2);

    release.add_permits(1);
    assert_eq!(entered(&mut signals).await, "third");
    release.add_permits(2);
    let answer_worker = answers(&store);
    for _ in 0..3 {
        consume(&answer_worker).await;
    }
    stop(host, task).await;
    let final_requests = script.take_requests().await;
    assert_eq!(final_requests.len(), 1);
    assert_eq!(final_requests[0].prompt, "third");
    assert!(!answer_worker.run_once().await.unwrap());
    let mut result_ids = recorded_answers(&store)
        .await
        .into_iter()
        .map(|(id, _, _)| id)
        .collect::<Vec<_>>();
    result_ids.sort();
    let mut expected = [first.id(), second.id(), third.id()];
    expected.sort();
    assert_eq!(result_ids, expected);
    for job in [first_job, second_job, third_job] {
        assert_job(&store, job, "completed", 1).await;
    }
    store.close().await;
}

#[tokio::test]
async fn hosted_callout_takeover_fences_the_losing_provider_answer() {
    let (_fixture, store) = database().await;
    let original = Envelope::encode(&ModelCallout::ask_text("original")).unwrap();
    let mut scope = store.begin().await.unwrap();
    let original_job = enqueue(&mut scope, &original).await;
    scope.commit(Utc::now()).await.unwrap();

    let (signal, mut signals) = mpsc::channel(3);
    let release = Arc::new(Semaphore::new(0));
    let losing = ScriptedProvider::new([
        ScriptStep::Answer("stale answer".into()),
        ScriptStep::Answer("later answer".into()),
    ]);
    let gated = GatedScript {
        script: losing.clone(),
        entered: signal,
        release: Arc::clone(&release),
    };
    let (old_host, old_task) = start(
        text_calls(gated)
            .hosted(store.clone(), NonZeroUsize::MIN, Duration::from_millis(5))
            .unwrap(),
    );
    assert_eq!(entered(&mut signals).await, "original");
    assert_job(&store, original_job, "active", 1).await;
    // Advance the physical lease of this fixture row without changing its
    // generation. The second receiver must still take over through Store::claim_for.
    let mut scope = store.begin().await.unwrap();
    let changed =
        sqlx::query("UPDATE raddle_jobs SET lease_until = 0 WHERE id = ? AND status = 'active'")
            .bind(original_job.to_string())
            .execute(scope.connection())
            .await
            .unwrap();
    assert_eq!(changed.rows_affected(), 1);
    scope.commit(Utc::now()).await.unwrap();

    let winning = ScriptedProvider::new([ScriptStep::Answer("winning answer".into())]);
    let (new_host, new_task) = start(
        text_calls(winning.clone())
            .hosted(store.clone(), NonZeroUsize::MIN, Duration::from_millis(5))
            .unwrap(),
    );
    let answer_worker = answers(&store);
    consume(&answer_worker).await;
    stop(new_host, new_task).await;
    assert_eq!(winning.take_requests().await[0].prompt, "original");
    assert_job(&store, original_job, "completed", 2).await;

    let later = Envelope::encode(&ModelCallout::ask_text("later")).unwrap();
    let mut scope = store.begin().await.unwrap();
    enqueue(&mut scope, &later).await;
    scope.commit(Utc::now()).await.unwrap();
    release.add_permits(1);
    // This lane can only reach the later request after discarding its stale answer.
    assert_eq!(entered(&mut signals).await, "later");
    assert_eq!(
        recorded_answers(&store).await,
        [(original.id(), "original".into(), "winning answer".into())]
    );
    release.add_permits(1);
    consume(&answer_worker).await;
    stop(old_host, old_task).await;
    assert!(!answer_worker.run_once().await.unwrap());
    assert_eq!(
        recorded_answers(&store).await,
        [
            (original.id(), "original".into(), "winning answer".into()),
            (later.id(), "later".into(), "later answer".into()),
        ]
    );
    assert_eq!(losing.take_requests().await.len(), 2);
    store.close().await;
}
