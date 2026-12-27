use super::*;
use axum::http::Method;
use raddle_host::{Host, PollSettings, RestartPolicy, RuntimeMode};
use raddle_raven::{ControlNode, Revision, ScheduledQueue, Session};
use tokio::time::{sleep, timeout};
use uuid::Uuid;

pub(super) fn control_routes(router: Router<Fixture>) -> Router<Fixture> {
    router.route(
        "/databases/test/cmpxchg",
        get(read_lease).put(put_lease).delete(delete_lease),
    )
}

pub(super) fn control_page(db: &Fixture, body: &Value) -> Json<Value> {
    let args = &body["QueryParameters"];
    let limit = usize::try_from(args["limit"].as_u64().unwrap()).unwrap();
    let mut db = db.lock().unwrap();
    let node = serde_json::from_value(args["node"].clone()).unwrap();
    *db.control_polls.entry(node).or_default() += 1;
    let rows: Vec<_> = db
        .documents
        .values()
        .filter(|doc| {
            doc["@metadata"]["@collection"] == "RaddleControl"
                && doc["value"]["scope"] == args["scope"]
                && doc["value"]["node"] == args["node"]
        })
        .take(limit)
        .collect();
    Json(json!({ "Results": rows }))
}

async fn read_lease(
    AxumState(db): AxumState<Fixture>,
    Query(query): Query<HashMap<String, String>>,
) -> Json<Value> {
    let db = db.lock().unwrap();
    let rows: Vec<_> = db.leases.get(&query["key"]).into_iter().collect();
    Json(json!({ "Results": rows }))
}

async fn put_lease(
    AxumState(db): AxumState<Fixture>,
    Query(query): Query<HashMap<String, String>>,
    Json(value): Json<Value>,
) -> Json<Value> {
    assert!(value["Object"]["node"].is_string());
    change_lease(&db, &query, Method::PUT, value)
}

async fn delete_lease(
    AxumState(db): AxumState<Fixture>,
    Query(query): Query<HashMap<String, String>>,
) -> Json<Value> {
    change_lease(&db, &query, Method::DELETE, Value::Null)
}

fn change_lease(
    db: &Fixture,
    query: &HashMap<String, String>,
    method: Method,
    value: Value,
) -> Json<Value> {
    let key = &query["key"];
    let index: u64 = query["index"].parse().unwrap();
    let mut db = db.lock().unwrap();
    let actual = db.leases.get(key).and_then(|row| row["Index"].as_u64());
    if index != actual.unwrap_or(0) {
        return Json(json!({ "Successful": false, "Index": actual.unwrap_or(0) }));
    }
    db.revision += 1;
    let next = db.revision;
    if method == Method::DELETE {
        db.leases.remove(key);
    } else {
        db.leases.insert(
            key.clone(),
            json!({ "Key": key, "Index": next, "Value": value }),
        );
    }
    Json(json!({ "Successful": true, "Index": next }))
}

fn store(address: std::net::SocketAddr) -> Store {
    Store::new(
        &format!("http://{address}"),
        "test",
        "orders",
        Identity::IdOnly,
        Duration::from_secs(2),
        None,
    )
    .unwrap()
}

const POLL: Duration = Duration::from_millis(25);
const WAIT: Duration = Duration::from_secs(5);

#[tokio::test]
async fn hosted_raven_books_local_jobs_and_handles_only_the_first_due_id() {
    let (_db, address, stop, server) = start_fixture().await;
    let mut host = Host::with_mode(RuntimeMode::Solo, WAIT).unwrap();
    let reader = store(address);
    let route = SubscriptionName::try_new("due-orders").unwrap();
    let schedule = ScheduledQueue::new(store(address), "north", route.clone())
        .unwrap()
        .register(
            &mut host,
            "raven-due",
            PollSettings::new(2, POLL).unwrap(),
            RestartPolicy::NEVER,
            |envelope, session| {
                Box::pin(async move {
                    let order = envelope.decode::<Order>().map_err(|_| Error::Content)?;
                    session.start_saga(
                        "receipts",
                        &envelope.id().to_string(),
                        &(order.0, Utc::now()),
                    )
                })
            },
        )
        .unwrap();
    let handle = host.handle();
    let running = tokio::spawn(host.run());
    timeout(WAIT, async {
        while !handle.snapshot().ready {
            sleep(POLL).await;
        }
    })
    .await
    .unwrap();

    let due = Utc::now() + TimeDelta::seconds(3);
    let mut booked = Vec::new();
    let read = reader.session("north").unwrap();
    for (value, at) in [
        (12, due),
        (34, due + TimeDelta::hours(1)),
        (56, due + TimeDelta::hours(2)),
    ] {
        let id = schedule.schedule(&Order(value), at).await.unwrap();
        let delivery = read
            .load_delivery(Lane::Incoming, &route, id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(delivery.value().state(), State::Pending);
        assert_eq!(delivery.value().due_at(), at);
        assert_eq!(delivery.value().envelope().unwrap().id(), id);
        booked.push(id);
    }
    for id in &booked {
        assert!(
            read.load_saga::<(u32, chrono::DateTime<Utc>)>("receipts", &id.to_string())
                .await
                .unwrap()
                .is_none()
        );
    }
    assert!(Utc::now() < due);
    let [first, second, third]: [Uuid; 3] = booked.try_into().unwrap();
    let receipt = timeout(WAIT, async {
        loop {
            let receipt: Option<Revision<(u32, chrono::DateTime<Utc>)>> = read
                .load_saga("receipts", &first.to_string())
                .await
                .unwrap();
            if let Some(receipt) = receipt {
                break *receipt.value();
            }
            sleep(POLL).await;
        }
    })
    .await
    .unwrap();
    handle.shutdown();
    timeout(WAIT, running).await.unwrap().unwrap().unwrap();
    assert_eq!(receipt.0, 12);
    assert!(receipt.1 >= due);
    for (id, state) in [
        (first, State::Handled),
        (second, State::Pending),
        (third, State::Pending),
    ] {
        assert_eq!(
            read.load_delivery(Lane::Incoming, &route, id)
                .await
                .unwrap()
                .unwrap()
                .value()
                .state(),
            state
        );
    }
    for id in [second, third] {
        assert!(
            read.load_saga::<(u32, chrono::DateTime<Utc>)>("receipts", &id.to_string())
                .await
                .unwrap()
                .is_none()
        );
    }
    println!("Raven local bookings: {first} handled after {due}; {second} and {third} pending");
    stop.send(()).unwrap();
    timeout(WAIT, server).await.unwrap().unwrap();
}

fn control_handler(envelope: Envelope, session: &mut Session) -> raddle_raven::HandlerFuture<'_> {
    Box::pin(async move {
        let order = envelope.decode::<Order>().map_err(|_| Error::Content)?;
        session.start_saga("control-receipts", &envelope.id().to_string(), &order.0)
    })
}

#[tokio::test]
async fn hosted_raven_routes_control_and_hands_leadership_to_the_other_node() {
    let (db, address, stop, server) = start_fixture().await;
    let first_id = Uuid::new_v4();
    let second_id = Uuid::new_v4();
    let first = ControlNode::new(store(address), first_id).unwrap();
    let second = ControlNode::new(store(address), second_id).unwrap();
    let settings = PollSettings::new(4, POLL).unwrap();
    let mut solo = Host::with_mode(RuntimeMode::Solo, WAIT).unwrap();
    assert!(
        first
            .register_listener(
                &mut solo,
                "control",
                settings,
                RestartPolicy::NEVER,
                control_handler
            )
            .is_err()
    );
    assert!(
        first
            .register_leadership(&mut solo, "leader", POLL, WAIT, RestartPolicy::NEVER)
            .is_err()
    );
    let mut first_host = Host::new(WAIT).unwrap();
    let mut second_host = Host::new(WAIT).unwrap();
    first
        .register_listener(
            &mut first_host,
            "control",
            settings,
            RestartPolicy::NEVER,
            control_handler,
        )
        .unwrap();
    second
        .register_listener(
            &mut second_host,
            "control",
            settings,
            RestartPolicy::NEVER,
            control_handler,
        )
        .unwrap();
    let first_lead = first
        .register_leadership(&mut first_host, "leader", POLL, WAIT, RestartPolicy::NEVER)
        .unwrap();
    let second_lead = second
        .register_leadership(&mut second_host, "leader", POLL, WAIT, RestartPolicy::NEVER)
        .unwrap();
    let first_handle = first_host.handle();
    let second_handle = second_host.handle();
    let first_task = tokio::spawn(first_host.run());
    timeout(WAIT, async {
        while !first_lead.is_leader() {
            sleep(POLL).await;
        }
    })
    .await
    .unwrap();

    let message = Envelope::encode(&Order(77)).unwrap();
    first.send(second_id, &message).await.unwrap();
    // Only the first node is polling. It cannot consume the second node's command.
    let polls = db
        .lock()
        .unwrap()
        .control_polls
        .get(&first_id)
        .copied()
        .unwrap_or_default();
    timeout(WAIT, async {
        while db
            .lock()
            .unwrap()
            .control_polls
            .get(&first_id)
            .copied()
            .unwrap_or_default()
            <= polls
        {
            sleep(POLL).await;
        }
    })
    .await
    .unwrap();
    assert!(db.lock().unwrap().documents.values().any(|doc| {
        doc["@metadata"]["@collection"] == "RaddleControl"
            && doc["value"]["node"] == json!(second_id)
    }));
    let second_task = tokio::spawn(second_host.run());
    timeout(WAIT, async {
        loop {
            let delivered =
                db.lock().unwrap().documents.values().any(|doc| {
                    doc["@metadata"]["@collection"] == "RaddleSagas" && doc["value"] == 77
                });
            if delivered && second_handle.snapshot().ready {
                break;
            }
            sleep(POLL).await;
        }
    })
    .await
    .unwrap();
    assert!(first_lead.is_leader());
    assert!(!second_lead.is_leader());
    first_handle.shutdown();
    timeout(WAIT, first_task).await.unwrap().unwrap().unwrap();
    timeout(WAIT, async {
        while !second_lead.is_leader() {
            sleep(POLL).await;
        }
    })
    .await
    .unwrap();
    assert!(!first_lead.is_leader());
    second_handle.shutdown();
    timeout(WAIT, second_task).await.unwrap().unwrap().unwrap();
    assert!(!second_lead.is_leader());
    assert!(db.lock().unwrap().leases.is_empty());
    stop.send(()).unwrap();
    timeout(WAIT, server).await.unwrap().unwrap();
}
