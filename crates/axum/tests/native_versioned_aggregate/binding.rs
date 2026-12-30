use super::*;
use raddle::wire::Codecs;
use raddle_axum::native::{AggregateRoute, DeduplicationPolicy};
use raddle_postgres::{Scope, events::Rehydrated};
use tower::ServiceExt;

fn problem(error: EventError) -> Problem {
    match error {
        EventError::MissingAggregate => Problem::new(StatusCode::NOT_FOUND),
        EventError::RevisionConflict { .. } => Problem::new(StatusCode::CONFLICT),
        _ => internal(error),
    }
}

async fn active(scope: &mut Scope<'_>, stream: &EventStream) -> Result<Rehydrated<Cart>, Problem> {
    let cart = scope
        .rehydrate_required::<Cart>(stream, &Codecs::default(), 32)
        .await
        .map_err(problem)?;
    if cart.state.archived {
        return Err(Problem::new(StatusCode::NOT_FOUND));
    }
    Ok(cart)
}

#[derive(Deserialize, JsonSchema)]
struct Add {
    // Legacy clients include an ID. Only the path selects the cart.
    #[serde(rename = "id")]
    _body_id: Uuid,
    revision: u64,
    units: u32,
}

#[derive(Serialize, JsonSchema)]
struct UpdatedCart {
    id: Uuid,
    revision: u64,
    units: u64,
}

struct Update;

impl Endpoint for Update {
    type Input = (AggregateRoute, Add);
    type Resource = UpdatedCart;
    type Error = Problem;

    async fn bind(&self, input: &mut RequestInput) -> Result<Self::Input, Problem> {
        Ok((
            AggregateRoute::bind(&input.parameters, "target")?,
            input
                .json()
                .await?
                .ok_or_else(|| Problem::invalid("body"))?,
        ))
    }

    async fn handle(
        &self,
        context: &mut EndpointContext,
        (route, command): Self::Input,
    ) -> Result<EndpointOutput<UpdatedCart>, Problem> {
        let stream = route.stream::<Cart>(context)?;
        let scope = context.scope()?;
        let current = active(scope, &stream).await?;
        if command.revision != current.revision {
            return Err(Problem::new(StatusCode::CONFLICT));
        }
        scope
            .append_messages(
                &stream,
                ExpectedRevision::Exact(current.revision),
                &[CartEvent::Add(command.units)],
            )
            .await
            .map_err(problem)?;
        let updated = active(scope, &stream).await?;
        // Reject the resulting state after staging the append.
        if updated.state.units > 100 {
            return Err(Problem::new(StatusCode::UNPROCESSABLE_ENTITY));
        }
        Ok(EndpointResponse::Json(UpdatedCart {
            id: stream.id(),
            revision: updated.revision,
            units: updated.state.units,
        })
        .into())
    }

    fn map_error(&self, error: Problem) -> Problem {
        error
    }

    fn body_schema(&self) -> Value {
        serde_json::to_value(schemars::schema_for!(Add)).unwrap()
    }
}

struct History<const NESTED: bool>(Store);

impl<const NESTED: bool> Endpoint for History<NESTED> {
    type Input = (AggregateRoute, u64);
    type Resource = Vec<Value>;
    type Error = Problem;

    async fn bind(&self, input: &mut RequestInput) -> Result<Self::Input, Problem> {
        Ok((
            AggregateRoute::for_type(&input.parameters, "cart")?,
            input.parameters.query("after", 0)?,
        ))
    }

    async fn handle(
        &self,
        context: &mut EndpointContext,
        (route, after): Self::Input,
    ) -> Result<EndpointOutput<Self::Resource>, Problem> {
        let stream = route.stream::<Cart>(context)?;
        let mut scope = self.0.begin().await.map_err(internal)?;
        let head = active(&mut scope, &stream).await?.revision;
        // Do not include events appended after the visibility decision.
        let limit = head.saturating_sub(after).min(32) as u32;
        let mut page = Vec::new();
        if limit > 0 {
            for event in scope
                .load_events(&stream, after, limit)
                .await
                .map_err(problem)?
            {
                page.push(json!({
                    "revision": event.revision,
                    "position": event.tenant_position,
                    "envelope": event.envelope,
                }));
            }
        }
        scope.rollback().await.map_err(internal)?;
        Ok(EndpointResponse::Json(page).into())
    }

    fn map_error(&self, error: Problem) -> Problem {
        error
    }
}

fn router(store: Store) -> axum::Router {
    let mut runtime = RuntimeBuilder::default();
    let mut put = EndpointContract::new(HttpMethod::Put, "/carts/{target}", "updateCart");
    put.parameters.push(Parameter::typed::<Uuid>(
        "target",
        ParameterSource::Path,
        true,
    ));
    put.body = BodyMode::Json {
        optional: false,
        max_bytes: 512,
    };
    put.deduplication = Some(DeduplicationPolicy::new(store.clone()));
    let update = EndpointRegistration::prepare(&mut runtime, put, Update).unwrap();
    let mut get = EndpointContract::new(HttpMethod::Get, "/history/{id}", "history");
    get.parameters = vec![
        Parameter::typed::<Uuid>("id", ParameterSource::Path, true),
        Parameter::typed::<u64>("after", ParameterSource::Query, false),
    ];
    let mut nested =
        EndpointContract::new(HttpMethod::Get, "/history/{id}/{cartId}", "nestedHistory");
    nested.parameters = get.parameters.clone();
    nested.parameters.push(Parameter::typed::<Uuid>(
        "cartId",
        ParameterSource::Path,
        true,
    ));
    let history =
        EndpointRegistration::prepare(&mut runtime, get, History::<false>(store.clone())).unwrap();
    let preferred =
        EndpointRegistration::prepare(&mut runtime, nested, History::<true>(store)).unwrap();
    let mut api = NativeApiBuilder::new(runtime.build(), authenticate);
    api.endpoint(update)
        .unwrap()
        .endpoint(history)
        .unwrap()
        .endpoint(preferred)
        .unwrap();
    api.build().router()
}

#[tokio::test]
async fn required_route_never_substitutes_query_identity_or_skips_authentication() {
    let pool = PgPool::connect_lazy_with(sqlx::postgres::PgConnectOptions::new());
    pool.close().await;
    let app = router(Store::new(pool));
    let id = Uuid::new_v4();
    for (capture, auth, expected) in [
        (Uuid::nil().to_string(), true, 404),
        ("invalid".into(), true, 404),
        (format!("{id}/invalid"), true, 404),
        (format!("{id}/{}", Uuid::nil()), true, 404),
        (id.to_string(), false, 401),
    ] {
        let mut request = axum::http::Request::get(format!("/history/{capture}?id={id}"));
        if auth {
            request = request.header("authorization", "Bearer fixture-a");
        }
        let response = app
            .clone()
            .oneshot(request.body(axum::body::Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), expected);
    }
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn mounted_cart_returns_committed_state_and_tenant_scoped_raw_history(pool: PgPool) {
    let store = Store::new(pool);
    store.migrate().await.unwrap();
    store.enable_logical_deduplication().await.unwrap();
    let (id, body_id, archived) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
    let mut seed = store.begin().await.unwrap();
    for (tenant, cart, event) in [
        ("account-a", id, CartEvent::Add(2)),
        ("account-b", id, CartEvent::Add(71)),
        ("account-a", body_id, CartEvent::Add(41)),
        ("account-a", archived, CartEvent::Archived),
    ] {
        let stream = EventStream::for_aggregate::<Cart>(tenant, cart).unwrap();
        seed.append_messages(&stream, ExpectedRevision::NoStream, &[event])
            .await
            .unwrap();
    }
    seed.commit(Utc::now()).await.unwrap();
    let app = router(store);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async { stopped.await.unwrap() })
            .await
            .unwrap();
    });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let write = |cart: Uuid, revision: u64, units: u32, key: &str| {
        client
            .put(format!("{base}/carts/{cart}"))
            .bearer_auth("fixture-a")
            .header("idempotency-key", key)
            .json(&json!({"id":body_id,"revision":revision,"units":units}))
            .send()
    };
    let read = |cart: Uuid, tenant: &str, after: u64| {
        client
            .get(format!("{base}/history/{cart}?after={after}"))
            .bearer_auth(tenant)
            .send()
    };
    for absent in [Uuid::new_v4(), archived] {
        assert_eq!(read(absent, "fixture-a", 0).await.unwrap().status(), 404);
        assert_eq!(write(absent, 1, 1, "missing").await.unwrap().status(), 404);
    }
    let (a, b) = tokio::join!(write(id, 1, 3, "a"), write(id, 1, 5, "b"));
    let (a, b) = (a.unwrap(), b.unwrap());
    let (winner, loser, added) = if a.status() == 200 {
        (a, b, 3)
    } else {
        (b, a, 5)
    };
    assert_eq!(loser.status(), 409);
    assert_eq!(winner.status(), 200);
    assert_eq!(
        winner.json::<Value>().await.unwrap(),
        json!({"id":id,"revision":2,"units":2+added})
    );
    let history = read(id, "fixture-a", 0)
        .await
        .unwrap()
        .json::<Vec<Value>>()
        .await
        .unwrap();
    assert_eq!(history.len(), 2);
    for (index, units) in [2, added].into_iter().enumerate() {
        let entry = &history[index];
        assert_eq!(entry["revision"], index + 1);
        assert_eq!(entry["envelope"]["contract"], CartEvent::NAME);
        assert_eq!(entry["envelope"]["version"], 1);
        assert_eq!(entry["envelope"]["payload"], json!({"Add":units}));
    }
    assert_ne!(history[0]["envelope"]["id"], history[1]["envelope"]["id"]);
    assert!(history[0]["position"].as_u64().unwrap() < history[1]["position"].as_u64().unwrap());
    assert_eq!(
        read(id, "fixture-a", 1)
            .await
            .unwrap()
            .json::<Vec<Value>>()
            .await
            .unwrap(),
        history[1..]
    );
    let nested = client
        .get(format!("{base}/history/{body_id}/{id}"))
        .bearer_auth("fixture-a")
        .send()
        .await
        .unwrap()
        .json::<Vec<Value>>()
        .await
        .unwrap();
    assert_eq!(nested, history);
    for (cart, tenant, units) in [(id, "fixture-b", 71), (body_id, "fixture-a", 41)] {
        let events = read(cart, tenant, 0)
            .await
            .unwrap()
            .json::<Vec<Value>>()
            .await
            .unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["envelope"]["payload"], json!({"Add":units}));
    }
    assert_eq!(write(id, 2, 100, "retry").await.unwrap().status(), 422);
    assert_eq!(
        read(id, "fixture-a", 0)
            .await
            .unwrap()
            .json::<Vec<Value>>()
            .await
            .unwrap(),
        history
    );
    assert_eq!(write(id, 2, 1, "retry").await.unwrap().status(), 200);
    stop.send(()).unwrap();
    server.await.unwrap();
}
