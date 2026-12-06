use raddle_host::{PostgresExclusiveStoreProvider, postgres_discovered_exclusive_store_sweep};
use raddle_postgres::CoordinatedExclusiveInbox;

use super::*;

struct Catalog {
    database: PgPool,
    primary: CoordinatedExclusiveInbox,
    ancillary: CoordinatedExclusiveInbox,
    ancillary_enabled: bool,
}

impl PostgresExclusiveStoreProvider for Catalog {
    async fn refresh(&mut self) -> Result<(), Error> {
        self.ancillary_enabled = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM recovery_catalog WHERE name='ancillary')",
        )
        .fetch_one(&self.database)
        .await?;
        Ok(())
    }

    fn bindings(&mut self) -> Vec<CoordinatedExclusiveRecoveryStore<'_>> {
        let mut bindings = vec![CoordinatedExclusiveRecoveryStore {
            name: "primary",
            inbox: &mut self.primary,
        }];
        if self.ancillary_enabled {
            bindings.push(CoordinatedExclusiveRecoveryStore {
                name: "ancillary",
                inbox: &mut self.ancillary,
            });
        }
        bindings
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Observation {
    Latched,
    CatalogUnavailable,
    PrimaryOnly,
    Both,
}

async fn observe(expected: Observation, reports: &mut mpsc::UnboundedReceiver<Observation>) {
    tokio::time::timeout(WAIT, async {
        while let Some(state) = reports.recv().await {
            if state == expected {
                return;
            }
        }
        panic!("expected {expected:?} from live sweep");
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires two empty disposable databases via DATABASE_URL and RADDLE_SECOND_DATABASE_URL"]
async fn hosted_listener_discovers_new_database_without_restart() {
    let primary = connect("DATABASE_URL").await;
    let ancillary = connect("RADDLE_SECOND_DATABASE_URL").await;
    let (first, _, first_job) = seed(&primary, 10, 1, 1).await;
    let (next, _, next_job) = seed(&ancillary, 110, 1, 1).await;
    let options = ClusterOptions::new(
        "discover-listener",
        &["worker"],
        vec![AgentSpec::exclusive_inbox("orders", "worker").unwrap()],
    )
    .unwrap()
    .with_timing(Duration::from_secs(120), Duration::from_secs(90), WAIT)
    .unwrap();
    let primary_cluster = Cluster::connect(primary.clone(), options.clone())
        .await
        .unwrap();
    let ancillary_cluster = Cluster::connect(ancillary.clone(), options).await.unwrap();
    let mut nodes = Vec::new();
    for cluster in [&primary_cluster, &ancillary_cluster] {
        nodes.push(cluster.register("listener", &["worker"]).await.unwrap());
    }
    let catalog = Catalog {
        database: primary.clone(),
        primary: worker(&first, "catalog", None)
            .into_exclusive_inbox(TENANT, "orders")
            .unwrap()
            .coordinated(primary_cluster.clone(), nodes[0].clone())
            .unwrap(),
        ancillary: worker(&next, "catalog", None)
            .into_exclusive_inbox(TENANT, "orders")
            .unwrap()
            .coordinated(ancillary_cluster.clone(), nodes[1].clone())
            .unwrap(),
        ancillary_enabled: false,
    };
    let catalog = Arc::new(Mutex::new(Some(catalog)));
    let (enable, accepting) = watch::channel(false);
    let (reports, mut received) = mpsc::unbounded_channel();
    let mut host = Host::new(WAIT).unwrap();
    let settings = PollSettings::new(1, Duration::from_millis(25)).unwrap();
    host.service("catalog", RestartPolicy::NEVER, move |context| {
        let (catalog, accepting, reports) = (catalog.clone(), accepting.clone(), reports.clone());
        async move {
            let mut catalog = catalog.lock().await.take().unwrap();
            postgres_discovered_exclusive_store_sweep(
                &mut catalog,
                settings,
                context,
                accepting,
                |report| {
                    let observed = match report {
                        Ok([("primary", State::Latched)]) => Observation::Latched,
                        Ok([("primary", State::Owned)]) => Observation::PrimaryOnly,
                        Ok([("primary", State::Owned), ("ancillary", State::Owned)]) => {
                            Observation::Both
                        }
                        Err(Error::Database(sqlx::Error::Database(error)))
                            if error.code().as_deref() == Some("42P01") =>
                        {
                            Observation::CatalogUnavailable
                        }
                        other => panic!("unexpected discovery report: {other:?}"),
                    };
                    reports.send(observed).unwrap();
                },
            )
            .await
        }
    })
    .unwrap();
    let stop = host.handle();
    let task = tokio::spawn(host.run());
    // The catalog is intentionally missing. A latched pass must not query it.
    observe(Observation::Latched, &mut received).await;
    assert!(effects(&primary).await.is_empty());
    assert!(effects(&ancillary).await.is_empty());
    enable.send_replace(true);
    observe(Observation::CatalogUnavailable, &mut received).await;
    assert!(!stop.snapshot().ready);
    assert!(effects(&primary).await.is_empty());
    sqlx::query("CREATE TABLE recovery_catalog (name text PRIMARY KEY)")
        .execute(&primary)
        .await
        .unwrap();
    observe(Observation::PrimaryOnly, &mut received).await;
    assert!(stop.snapshot().ready);
    let pending = next.inspect(TENANT, next_job).await.unwrap().unwrap();
    assert_eq!((pending.status, pending.attempts), (JobStatus::Ready, 0));
    let prior_epoch = primary_cluster.assignments(1).await.unwrap()[0].epoch;

    sqlx::query("INSERT INTO recovery_catalog VALUES ('ancillary')")
        .execute(&primary)
        .await
        .unwrap();
    observe(Observation::Both, &mut received).await;
    assert_eq!(
        primary_cluster.assignments(1).await.unwrap()[0].epoch,
        prior_epoch
    );
    stop.shutdown();
    tokio::time::timeout(WAIT, task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    for (cluster, node) in [primary_cluster, ancillary_cluster].into_iter().zip(nodes) {
        assert_eq!(cluster.assignments(1).await.unwrap()[0].owner, None);
        cluster.leave(&node).await.unwrap();
    }
    for (pool, store, job, value) in [
        (&primary, &first, first_job, 30),
        (&ancillary, &next, next_job, 130),
    ] {
        assert_eq!(
            effects(pool).await,
            [(value, "orders".into(), "catalog".into())]
        );
        let row = store.inspect(TENANT, job).await.unwrap().unwrap();
        assert_eq!((row.status, row.attempts), (JobStatus::Completed, 1));
    }
    primary.close().await;
    ancillary.close().await;
}
