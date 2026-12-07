use super::*;

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires a disposable PostgreSQL server with isolated databases"]
async fn unavailable_main_registry_refuses_routes_until_reopened_without_touching_tenant_store(
    admin: PgPool,
) {
    let (master_name, master) = database(&admin).await;
    let (tenant_name, tenant) = database(&admin).await;
    let registry_pool = PgPoolOptions::new()
        .acquire_timeout(Duration::from_secs(2))
        .max_connections(2)
        .connect_with(master.connect_options().as_ref().clone())
        .await
        .unwrap();
    master.close().await;
    let registry = Registry::new(registry_pool.clone());
    let primary = name("primary");
    let module = name("audit");
    registry
        .register_store(&primary, Store::new(tenant.clone()))
        .unwrap();
    registry.bind("north", None, &primary).await.unwrap();
    registry
        .bind("north", Some(&module), &primary)
        .await
        .unwrap();

    let (queue, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 8,
        parallelism: 1,
    })
    .unwrap();
    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    runner.attach(&mut host, "tenant-registry-outage").unwrap();
    let control = host.handle();
    let task = tokio::spawn(host.run());
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.execution_queue(queue).unwrap();
    let bus = builder.build();
    let handler = Arc::new(Handler(Arc::new(PostgresDocuments::new(
        name("records"),
        |row: &Write| &row.id,
    ))));
    let write = |id: &str, value| Write {
        id: id.into(),
        value,
        stream: Uuid::new_v4(),
    };
    invoke(
        &bus,
        &registry,
        handler.clone(),
        "north",
        None,
        write("before", 1),
    )
    .await
    .unwrap();

    sqlx::query(&format!(
        "ALTER DATABASE \"{master_name}\" ALLOW_CONNECTIONS false"
    ))
    .execute(&admin)
    .await
    .unwrap();
    let disconnected: Vec<bool> = sqlx::query_scalar(
        "SELECT pg_terminate_backend(pid, 1000) FROM pg_stat_activity WHERE datname=$1",
    )
    .bind(&master_name)
    .fetch_all(&admin)
    .await
    .unwrap();
    assert!(!disconnected.is_empty() && disconnected.iter().all(|stopped| *stopped));
    for selection in [None, Some(&module)] {
        assert!(matches!(
            invoke(
                &bus,
                &registry,
                handler.clone(),
                "north",
                selection,
                write("blocked", 2)
            )
            .await,
            Err(Failure::Database(Error::Database(_)))
        ));
    }
    for table in ["raddle_documents", "raddle_events", "raddle_sagas"] {
        let count: i64 = sqlx::query_scalar(&format!(
            "SELECT count(*) FROM {table} WHERE tenant='north'"
        ))
        .fetch_one(&tenant)
        .await
        .unwrap();
        assert_eq!(count, 1);
    }

    sqlx::query(&format!(
        "ALTER DATABASE \"{master_name}\" ALLOW_CONNECTIONS true"
    ))
    .execute(&admin)
    .await
    .unwrap();
    invoke(
        &bus,
        &registry,
        handler,
        "north",
        Some(&module),
        write("after", 3),
    )
    .await
    .unwrap();
    for table in ["raddle_documents", "raddle_events", "raddle_sagas"] {
        let count: i64 = sqlx::query_scalar(&format!(
            "SELECT count(*) FROM {table} WHERE tenant='north'"
        ))
        .fetch_one(&tenant)
        .await
        .unwrap();
        assert_eq!(count, 2);
    }
    control.shutdown();
    task.await.unwrap().unwrap();
    registry_pool.close().await;
    tenant.close().await;
    for database in [master_name, tenant_name] {
        sqlx::query(&format!("DROP DATABASE \"{database}\" WITH (FORCE)"))
            .execute(&admin)
            .await
            .unwrap();
    }
}
