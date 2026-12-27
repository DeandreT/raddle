use super::*;
use raddle_cosmos::{Item, ScheduledQueue};
use raddle_host::{Host, PollSettings, RestartPolicy, RuntimeMode};
use tokio::time::{sleep, timeout};

const POLL: Duration = Duration::from_millis(25);
const WAIT: Duration = Duration::from_secs(5);

fn store(address: std::net::SocketAddr) -> Store {
    Store::new(
        &format!("http://{address}"),
        "test",
        "Orders",
        Credentials::master_key(&STANDARD.encode(SECRET)).unwrap(),
        Duration::from_secs(2),
    )
    .unwrap()
}

#[tokio::test]
async fn hosted_cosmos_books_local_jobs_and_handles_only_the_first_due_id() {
    let (_, address, stop, server) = start_fixture().await;
    let reader = store(address);
    let tenant = Tenant::new(
        reader.clone(),
        "north",
        Identity::IdOnly,
        SagaPlacement::PerIdentity,
    )
    .unwrap();
    let queue_tenant = Tenant::new(
        store(address),
        "north",
        Identity::IdOnly,
        SagaPlacement::PerIdentity,
    )
    .unwrap();
    let mut host = Host::with_mode(RuntimeMode::Solo, WAIT).unwrap();
    let route = SubscriptionName::try_new("due-orders").unwrap();
    let schedule = ScheduledQueue::new(queue_tenant, route.clone())
        .register(
            &mut host,
            "cosmos-due",
            PollSettings::new(1, POLL).unwrap(),
            RestartPolicy::NEVER,
            |envelope, key, batch| {
                Box::pin(async move {
                    let order = envelope.decode::<Order>().map_err(|_| Error::Content)?;
                    let effect = Key::new("hosted-effect", key.partition().clone())?;
                    batch.create(&effect, &(order.0, Utc::now()))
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
    let effect_key = |id| {
        let key = tenant.delivery_key(Lane::Incoming, &route, id).unwrap();
        Key::new("hosted-effect", key.partition().clone()).unwrap()
    };
    let mut booked = Vec::new();
    for (value, at) in [
        (12, due),
        (34, due + TimeDelta::hours(1)),
        (56, due + TimeDelta::hours(2)),
    ] {
        let id = schedule.schedule(&Order(value), at).await.unwrap();
        let delivery = tenant
            .load_delivery(Lane::Incoming, &route, id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(delivery.value().state(), State::Pending);
        assert_eq!(delivery.value().due_at(), at);
        assert_eq!(delivery.value().envelope().unwrap().id(), id);
        booked.push(id);
    }
    for &id in &booked {
        assert!(
            reader
                .load::<(u32, chrono::DateTime<Utc>)>(&effect_key(id))
                .await
                .unwrap()
                .is_none()
        );
    }
    assert!(Utc::now() < due);
    let [first, second, third] = booked.try_into().unwrap();
    let effect = effect_key(first);
    let receipt = timeout(WAIT, async {
        loop {
            let receipt: Option<Item<(u32, chrono::DateTime<Utc>)>> =
                reader.load(&effect).await.unwrap();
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
            tenant
                .load_delivery(Lane::Incoming, &route, id)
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
            reader
                .load::<(u32, chrono::DateTime<Utc>)>(&effect_key(id))
                .await
                .unwrap()
                .is_none()
        );
    }
    println!("Cosmos local bookings: {first} handled after {due}; {second} and {third} pending");
    stop.send(()).unwrap();
    timeout(WAIT, server).await.unwrap().unwrap();
}
