use super::*;
use raddle_messaging::effects::{RevisionedDocument, RevisionedDocuments};

fn documents(name: &str) -> PostgresDocuments<Document> {
    PostgresDocuments::new(
        SubscriptionName::try_new(name).unwrap(),
        |doc: &Document| &doc.external_reference,
    )
}

fn context(tenant: &str) -> MessageContext {
    MessageContext::new(
        TrustedOrigin::authenticated(tenant, "documents", None).unwrap(),
        Envelope::encode(&Save).unwrap(),
        Utc::now(),
    )
}

async fn read(store: &Store, tenant: &str) -> RevisionedDocument<Document> {
    let mut scope = store.begin().await.unwrap();
    let snapshot = documents("accounts")
        .revisioned()
        .load(&mut scope, &context(tenant), "shared")
        .await
        .unwrap()
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    snapshot
}

async fn ordinary(store: &Store, tenant: &str, action: StorageAction<Document>) {
    let mut scope = store.begin().await.unwrap();
    documents("accounts")
        .apply(action, &mut (), &mut scope, &context(tenant))
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
}

fn record(amount: i32) -> Document {
    Document {
        external_reference: "shared".into(),
        amount,
    }
}

async fn upgrade(store: &Store, peer: bool) -> uuid::Uuid {
    let mut scope = store.begin().await.unwrap();
    if peer {
        sqlx::raw_sql("CREATE SCHEMA peer; SET LOCAL search_path = peer")
            .execute(scope.connection())
            .await
            .unwrap();
        sqlx::raw_sql(include_str!(
            "../../../postgres/migrations/202612060003_documents.sql"
        ))
        .execute(scope.connection())
        .await
        .unwrap();
    }
    // Deliberately preserve noncanonical JSON bytes across the upgrade.
    let original = br#"{ "amount": 10, "external_reference": "shared" }"#;
    sqlx::query(
        "INSERT INTO raddle_documents (tenant,collection,document_id,document)
         VALUES ('north','accounts','shared',$1)",
    )
    .bind(original.as_slice())
    .execute(scope.connection())
    .await
    .unwrap();
    let before: i64 = sqlx::query_scalar("SELECT pg_relation_filenode('raddle_documents')::bigint")
        .fetch_one(scope.connection())
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    if !peer {
        store.migrate().await.unwrap();
    }
    let mut scope = store.begin().await.unwrap();
    if peer {
        sqlx::query("SET LOCAL search_path = peer")
            .execute(scope.connection())
            .await
            .unwrap();
        sqlx::raw_sql(include_str!(
            "../../../postgres/migrations/20261230074000_document_revisions.sql"
        ))
        .execute(scope.connection())
        .await
        .unwrap();
    }
    let (after, bytes, revision, token) = sqlx::query_as::<_, (i64, Vec<u8>, i64, uuid::Uuid)>(
        "SELECT pg_relation_filenode('raddle_documents')::bigint, document, revision, write_token
         FROM raddle_documents",
    )
    .fetch_one(scope.connection())
    .await
    .unwrap();
    assert_eq!(after, before);
    assert_eq!(bytes.as_slice(), original.as_slice());
    assert_eq!(revision, 1);
    scope.commit(Utc::now()).await.unwrap();
    token
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn upgraded_detached_updates_reject_stale_values_and_preserve_the_winner(pool: PgPool) {
    // Exercise the real journal on the primary schema. The peer applies only
    // the two document migrations so its physical table has independent tokens.
    let catalog = Store::migration_catalog();
    let end = catalog
        .iter()
        .position(|m| m.version == 20261230074000)
        .unwrap();
    sqlx::migrate::Migrator {
        migrations: std::borrow::Cow::Borrowed(&catalog[..end]),
        ..sqlx::migrate::Migrator::DEFAULT
    }
    .run(&pool)
    .await
    .unwrap();
    let store = Store::new(pool.clone());
    let original_token = upgrade(&store, false).await;
    let repo = documents("accounts").revisioned();
    let north = context("north");
    let mut stale = read(&store, "north").await;
    assert_eq!((stale.revision(), stale.value.amount), (1, 10));
    stale.value.amount = 99;
    // A second physical table with the same logical key and revision.
    let peer_token = upgrade(&store, true).await;
    assert_ne!(peer_token, original_token);
    let mut peer = store.begin().await.unwrap();
    sqlx::query("SET LOCAL search_path = peer")
        .execute(peer.connection())
        .await
        .unwrap();
    assert!(matches!(
        repo.update(&mut peer, &north, stale.clone()).await,
        Err(EffectError::DocumentConflict)
    ));
    let peer_snapshot = repo
        .load(&mut peer, &north, "shared")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (peer_snapshot.revision(), peer_snapshot.value.amount),
        (1, 10)
    );
    let docs = documents("accounts");
    for action in [
        StorageAction::Delete(record(10)),
        StorageAction::Insert(record(42)),
    ] {
        docs.apply(action, &mut (), &mut peer, &north)
            .await
            .unwrap();
    }
    assert!(matches!(
        repo.update(&mut peer, &north, peer_snapshot).await,
        Err(EffectError::DocumentConflict)
    ));
    peer.commit(Utc::now()).await.unwrap();
    let (replacement, revision): (uuid::Uuid, i64) =
        sqlx::query_as("SELECT write_token, revision FROM peer.raddle_documents")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_ne!(replacement, peer_token);
    assert_eq!(revision, 1);
    for expected in [2, 3] {
        let mut snapshot = read(&store, "north").await;
        snapshot.value.amount += 1;
        let mut scope = store.begin().await.unwrap();
        assert_eq!(
            repo.update(&mut scope, &north, snapshot).await.unwrap(),
            expected
        );
        scope.commit(Utc::now()).await.unwrap();
    }
    let mut scope = store.begin().await.unwrap();
    assert!(matches!(
        repo.update(&mut scope, &north, stale).await,
        Err(EffectError::DocumentConflict)
    ));
    scope.commit(Utc::now()).await.unwrap();
    let winner = read(&store, "north").await;
    assert_eq!((winner.revision(), winner.value.amount), (3, 12));
    let winner_token: uuid::Uuid = sqlx::query_scalar("SELECT write_token FROM raddle_documents")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_ne!(winner_token, original_token);
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn detached_scope_and_key_reuse_cannot_redirect_a_write(pool: PgPool) {
    let store = Store::new(pool);
    let repo = documents("accounts").revisioned();
    let north = context("north");
    ordinary(&store, "north", StorageAction::Insert(record(1))).await;
    ordinary(&store, "south", StorageAction::Insert(record(2))).await;
    let mut old = read(&store, "north").await;
    old.value.amount = 88;
    let mut scope = store.begin().await.unwrap();
    assert!(matches!(
        repo.update(&mut scope, &context("south"), old.clone())
            .await,
        Err(EffectError::Failed(_))
    ));
    assert!(matches!(
        documents("other")
            .revisioned()
            .update(&mut scope, &north, old.clone())
            .await,
        Err(EffectError::Failed(_))
    ));
    let mut moved = old.clone();
    moved.value.external_reference = "other".into();
    assert!(matches!(
        repo.update(&mut scope, &north, moved).await,
        Err(EffectError::Failed(_))
    ));
    scope.commit(Utc::now()).await.unwrap();
    ordinary(&store, "north", StorageAction::Upsert(record(3))).await;
    let changed = read(&store, "north").await;
    assert_eq!((changed.revision(), changed.value.amount), (2, 3));
    let mut scope = store.begin().await.unwrap();
    assert!(matches!(
        repo.update(&mut scope, &north, old.clone()).await,
        Err(EffectError::DocumentConflict)
    ));
    scope.commit(Utc::now()).await.unwrap();
    ordinary(&store, "north", StorageAction::Delete(record(3))).await;
    ordinary(&store, "north", StorageAction::Insert(record(4))).await;
    let mut scope = store.begin().await.unwrap();
    assert!(matches!(
        repo.update(&mut scope, &north, old).await,
        Err(EffectError::DocumentConflict)
    ));
    scope.commit(Utc::now()).await.unwrap();
    let replacement = read(&store, "north").await;
    assert_eq!((replacement.revision(), replacement.value.amount), (1, 4));
    let peer = read(&store, "south").await;
    assert_eq!((peer.revision(), peer.value.amount), (1, 2));
}

struct Edit {
    repo: Arc<RevisionedDocuments<Document>>,
    actions: Vec<StorageAction<RevisionedDocument<Document>>>,
}

impl ScopedHandler<Save> for Edit {
    type Resources = ();
    type Reply = ();
    type Error = EffectError;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), EffectError>> {
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        _: &'a Save,
        _: &'a mut (),
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<HandlerOutput<(), ()>, EffectError>> {
        Box::pin(async move {
            let mut effects = Effects::default();
            for action in &self.actions {
                effects.push(Effect::storage(action.clone(), self.repo.clone()))?;
            }
            Ok(HandlerOutput { reply: (), effects })
        })
    }
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn returned_update_and_nothing_preserve_revision_and_rollback_on_conflict(pool: PgPool) {
    let store = Store::new(pool);
    ordinary(&store, "north", StorageAction::Insert(record(10))).await;
    let repo = Arc::new(documents("accounts").revisioned());
    let (queue, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 8,
        parallelism: 1,
    })
    .unwrap();
    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    runner.attach(&mut host, "revisioned-documents").unwrap();
    let shutdown = host.handle();
    let task = tokio::spawn(host.run());
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.execution_queue(queue).unwrap();
    let bus = builder.build();
    let execute = |actions| {
        bus.execute::<Save, _>(
            Arc::new(Edit {
                repo: repo.clone(),
                actions,
            }),
            context("north"),
            store.clone(),
            Arc::new(LocalOnlyFlush),
        )
    };
    let mut stale = read(&store, "north").await;
    stale.value.amount = 98;
    let mut edit = read(&store, "north").await;
    edit.value.amount = 20;
    assert!(
        execute(vec![StorageAction::Update(edit)])
            .await
            .unwrap()
            .post_commit
            .is_ok()
    );
    assert!(
        execute(vec![StorageAction::Nothing])
            .await
            .unwrap()
            .post_commit
            .is_ok()
    );
    let mut current = read(&store, "north").await;
    assert_eq!((current.revision(), current.value.amount), (2, 20));
    current.value.amount = 30;
    for actions in [
        vec![StorageAction::Update(stale.clone())],
        vec![StorageAction::Store(current), StorageAction::Update(stale)],
    ] {
        assert!(matches!(
            execute(actions).await,
            Err(Failure::Effect(EffectError::DocumentConflict))
        ));
        let winner = read(&store, "north").await;
        assert_eq!((winner.revision(), winner.value.amount), (2, 20));
    }
    shutdown.shutdown();
    task.await.unwrap().unwrap();
}
