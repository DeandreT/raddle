use raddle_messaging::{DurableEndpoint, TenantCase, TenantPolicy};
use raddle_postgres::RetryPolicy;

use super::{
    Arc, BusBuilder, Envelope, Handler, LocalOnlyFlush, PgPool, PostgresDocuments, RuntimeBuilder,
    Store, Utc, Uuid, Write, name,
};

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires an isolated PostgreSQL fixture"]
async fn explicit_publication_selects_the_tenant_for_the_durable_handler(pool: PgPool) {
    let store = Store::new(pool);
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.durable("tenanted-writes", store.clone()).unwrap();
    builder.route::<Write>("tenanted-writes").unwrap();
    let bus = builder.build();
    let documents = Arc::new(PostgresDocuments::new(name("receipts"), |row: &Write| {
        &row.id
    }));
    let mut endpoint =
        DurableEndpoint::new(store.clone(), "tenanted-writes", 1, RetryPolicy::default()).unwrap();
    endpoint
        .handle::<Write, _>(
            Arc::new(Handler(documents.clone())),
            Arc::new(LocalOnlyFlush),
        )
        .unwrap();
    endpoint.message_bus(bus.clone());

    let policy = TenantPolicy::new(TenantCase::Lowercase, Some("One")).unwrap();
    let stream = Uuid::new_v4();
    let id = "shared-id";
    let publish_context = |tenant, value| {
        policy
            .context(
                tenant,
                "authorized-publisher",
                None,
                Envelope::encode(&Write {
                    id: id.into(),
                    value,
                    stream,
                })
                .unwrap()
                .with_header("tenant".into(), "two".into())
                .unwrap(),
                Utc::now(),
            )
            .unwrap()
    };
    let selected = publish_context(Some("THREE"), 11);
    let default = publish_context(None, 22);
    let load = async |context: &raddle_messaging::MessageContext| {
        let mut scope = store.begin().await.unwrap();
        let result = documents.load(&mut scope, context, id).await.unwrap();
        scope.rollback().await.unwrap();
        result.map(|row| row.value)
    };

    bus.dispatch(selected.clone(), false).await.unwrap();
    assert_eq!(endpoint.run_once().await.unwrap(), 1);
    assert_eq!(load(&selected).await, Some(11));
    assert_eq!(load(&default).await, None);
    assert_eq!(load(&publish_context(Some("Two"), 0)).await, None);

    bus.dispatch(default.clone(), false).await.unwrap();
    assert_eq!(endpoint.run_once().await.unwrap(), 1);
    assert_eq!(endpoint.run_once().await.unwrap(), 0);
    assert_eq!(load(&selected).await, Some(11));
    assert_eq!(load(&default).await, Some(22));
}
