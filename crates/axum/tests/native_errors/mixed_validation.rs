//! Application-selected validation over a query wrapper and its typed body.
use super::*;
use raddle_axum::native::{BodyMode, Parameters};
use std::convert::Infallible;
use uuid::Uuid;

#[derive(serde::Deserialize)]
struct Reading {
    count: u32,
}

struct Submission {
    batch: String,
    reading: Reading,
    rules: Option<ReadingRules>,
}

type Uses = Arc<Mutex<Vec<(Uuid, &'static str)>>>;

// The application owns this dependency for the lifetime of one bound input.
struct ReadingRules {
    id: Uuid,
    minimum: u32,
    uses: Uses,
}

impl ReadingRules {
    fn record(&self, phase: &'static str) {
        self.uses.lock().unwrap().push((self.id, phase));
    }

    fn accepts(&self, submission: &Submission) -> bool {
        self.record("wrapper");
        !submission.batch.is_empty()
    }

    async fn failures(&self, reading: &Reading) -> Vec<String> {
        let (done, wait) = tokio::sync::oneshot::channel();
        let (minimum_error, pack_error) = tokio::join!(
            async {
                wait.await.unwrap();
                self.record("minimum");
                (reading.count < self.minimum).then_some("Below account minimum")
            },
            async {
                self.record("pairs");
                let error = (!reading.count.is_multiple_of(2)).then_some("Expected whole pairs");
                done.send(()).unwrap();
                error
            }
        );
        [minimum_error, pack_error]
            .into_iter()
            .flatten()
            .map(str::to_owned)
            .collect()
    }
}

impl Drop for ReadingRules {
    fn drop(&mut self) {
        self.record("drop");
    }
}

type ProblemFactory = dyn Fn(&ReadingRules, Vec<String>) -> Problem + Send + Sync;

struct Submit {
    uses: Uses,
    problem: Box<ProblemFactory>,
}

impl Endpoint for Submit {
    type Input = Submission;
    type Resource = Value;
    type Error = Infallible;

    async fn bind(&self, input: &mut RequestInput) -> Result<Submission, Problem> {
        Ok(Submission {
            rules: None,
            batch: input.parameters.query("batch", String::new())?,
            reading: input
                .json()
                .await?
                .ok_or_else(|| Problem::invalid("body"))?,
        })
    }

    async fn transform_input(
        &self,
        ctx: &mut EndpointContext,
        _: &Parameters,
        mut input: Submission,
    ) -> Result<Submission, Problem> {
        let rules = ReadingRules {
            id: Uuid::new_v4(),
            minimum: if ctx.principal().unwrap().subject() == "bulk" {
                3
            } else {
                1
            },
            uses: self.uses.clone(),
        };
        rules.record("create");
        input.rules = Some(rules);
        Ok(input)
    }

    async fn validate(&self, _: &mut EndpointContext, input: &Submission) -> Validation {
        let rules = input.rules.as_ref().unwrap();
        if !rules.accepts(input) {
            return Validation::Reject(Problem::invalid("batch"));
        }
        let errors = rules.failures(&input.reading).await;
        if errors.is_empty() {
            return Validation::NoProblems;
        }
        Validation::Reject((self.problem)(rules, errors))
    }

    async fn handle(
        &self,
        _: &mut EndpointContext,
        input: Submission,
    ) -> Result<EndpointOutput<Value>, Infallible> {
        input.rules.as_ref().unwrap().record("handle");
        Ok(EndpointResponse::Json(json!(input.reading.count)).into())
    }
}

#[tokio::test]
async fn wrapper_refusal_precedes_ordered_request_specific_body_failures() {
    let uses = Uses::default();
    let received = Arc::new(Mutex::new(Vec::new()));
    let factory_log = received.clone();
    let mut runtime = RuntimeBuilder::default();
    let mut contract = EndpointContract::new(HttpMethod::Post, "/readings", "submitReadings");
    contract.body = BodyMode::Json {
        optional: false,
        max_bytes: 128,
    };
    let endpoint = EndpointRegistration::prepare(
        &mut runtime,
        contract,
        Submit {
            uses: uses.clone(),
            problem: Box::new(move |rules, failures| {
                rules.record("factory");
                factory_log.lock().unwrap().push(failures.clone());
                let mut problem = Problem::new(StatusCode::UNPROCESSABLE_ENTITY);
                problem.kind = "urn:readings:invalid-count".into();
                problem.errors.insert("count".into(), failures);
                problem
            }),
        },
    )
    .unwrap();
    let mut api = NativeApiBuilder::new(runtime.build(), |headers: &HeaderMap| {
        let subject = match headers.get("authorization").and_then(|v| v.to_str().ok()) {
            Some("Bearer bulk-fixture") => "bulk",
            Some("Bearer retail-fixture") => "retail",
            _ => return Err(ApiError::unauthorized()),
        };
        Principal::try_new("tenant", subject, [Permission::Invoke])
    });
    api.endpoint(endpoint).unwrap();
    let router = api.build().router();
    let mut instances = std::collections::HashSet::new();
    for (path, member, count, status, expected) in [
        (
            "/readings",
            "bulk",
            1,
            400,
            json!({"batch":["Invalid value"]}),
        ),
        (
            "/readings?batch=a",
            "bulk",
            1,
            422,
            json!({"count":["Below account minimum","Expected whole pairs"]}),
        ),
        (
            "/readings?batch=a",
            "bulk",
            2,
            422,
            json!({"count":["Below account minimum"]}),
        ),
        ("/readings?batch=a", "retail", 2, 200, json!(2)),
    ] {
        let request = Request::post(path)
            .header("authorization", format!("Bearer {member}-fixture"))
            .header("content-type", "application/json")
            .body(Body::from(json!({"count":count}).to_string()))
            .unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status().as_u16(), status);
        let phases: &[&str] = match status {
            400 => &["create", "wrapper", "drop"],
            422 => &["create", "wrapper", "pairs", "minimum", "factory", "drop"],
            _ => &["create", "wrapper", "pairs", "minimum", "handle", "drop"],
        };
        let observed = std::mem::take(&mut *uses.lock().unwrap());
        let id = observed[0].0;
        assert!(instances.insert(id));
        assert_eq!(
            observed,
            phases.iter().map(|&phase| (id, phase)).collect::<Vec<_>>()
        );
        let calls = std::mem::take(&mut *received.lock().unwrap());
        if status == 422 {
            assert_eq!(json!(calls), json!([expected["count"]]));
        } else {
            assert!(calls.is_empty());
        }
        let (parts, body) = response.into_parts();
        let value: Value =
            serde_json::from_slice(&body.collect().await.unwrap().to_bytes()).unwrap();
        if status == 200 {
            assert_eq!(value, expected);
        } else {
            assert_eq!(parts.headers["content-type"], "application/problem+json");
            assert_eq!(value["status"], status);
            assert_eq!(value["errors"], expected);
            if status == 422 {
                assert_eq!(value["type"], "urn:readings:invalid-count");
            }
        }
    }
}
