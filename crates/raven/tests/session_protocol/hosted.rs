use super::*;
use raddle_host::{Host, PollSettings, RestartPolicy, RuntimeMode};
use raddle_raven::{Revision, ScheduledQueue};
use tokio::time::{sleep, timeout};
use uuid::Uuid;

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
    let (address, stop, server) = start_fixture().await;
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
