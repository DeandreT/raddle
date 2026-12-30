//! Bounded, opt-in diagnostics on individual PostgreSQL failure episodes.
#![allow(clippy::unwrap_used)]

use std::{borrow::Cow, time::Duration};

use chrono::Utc;
use raddle::{
    SubscriptionName,
    wire::{Envelope, WireMessage},
};
use raddle_postgres::{
    Claim, DeadLetterAction, DeadLetterArchiveFilter, DeadLetterDiagnostic, DeadLetterHistoryQuery,
    DeadLetterSelection, DeadLetterSummaryPage, Delivery, DeliveryKind, DiagnosticFilter,
    DiagnosticText, Error, FailureDisposition, RetryPolicy, Store,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Order(u32);
impl WireMessage for Order {
    const NAME: &'static str = "diagnostic.order";
    const VERSION: u32 = 1;
}

async fn claim(store: &Store) -> Claim {
    store
        .claim(DeliveryKind::Local, 1, Duration::from_secs(30), Utc::now())
        .await
        .unwrap()
        .pop()
        .unwrap()
}

async fn stage(store: &Store, tenant: &str, color: &str) -> Claim {
    let envelope = Envelope::encode(&Order(1))
        .unwrap()
        .with_header("color".into(), color.into())
        .unwrap();
    let mut scope = store.begin().await.unwrap();
    let ids = scope
        .stage(
            "web",
            tenant,
            &envelope,
            &[Delivery::new(DeliveryKind::Local, "orders", Utc::now())],
        )
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    let job = claim(store).await;
    assert_eq!(job.id(), ids[0]);
    job
}

async fn reject(
    store: &Store,
    job: &Claim,
    diagnostic: &DeadLetterDiagnostic<'_>,
) -> Result<(), Error> {
    store
        .fail_with_diagnostic(
            job,
            FailureDisposition::Reject,
            RetryPolicy::default(),
            "rejected",
            diagnostic,
            Utc::now(),
        )
        .await
}

async fn preview(
    store: &Store,
    selection: &DeadLetterSelection<'_>,
    filter: DiagnosticFilter<'_>,
) -> DeadLetterSummaryPage {
    store
        .summarize_dead_letters_with_diagnostics(
            "north",
            selection,
            DeadLetterArchiveFilter::Active,
            filter,
        )
        .await
        .unwrap()
}

async fn history(pool: &PgPool, job: Uuid) -> Vec<Option<String>> {
    sqlx::query_scalar("SELECT diagnostic_message FROM raddle_dead_letter_history WHERE job_id=$1 ORDER BY sequence")
        .bind(job).fetch_all(pool).await.unwrap()
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn diagnostic_groups_and_actions_follow_the_exact_failure_episode(pool: PgPool) {
    const VERSION: i64 = 20261229010000;
    let mut old = sqlx::migrate!();
    old.migrations = Cow::Owned(
        old.iter()
            .filter(|m| m.version != VERSION)
            .cloned()
            .collect(),
    );
    old.run(&pool).await.unwrap();
    let store = Store::new(pool.clone());
    let legacy = stage(&store, "north", "red").await;
    store
        .fail(
            &legacy,
            FailureDisposition::Reject,
            RetryPolicy::default(),
            "rejected",
            Utc::now(),
        )
        .await
        .unwrap();
    let checksums = || {
        sqlx::query_as::<_, (i64, Vec<u8>)>(
            "SELECT version, checksum FROM _sqlx_migrations WHERE version <> $1 ORDER BY version",
        )
        .bind(VERSION)
        .fetch_all(&pool)
    };
    let before = checksums().await.unwrap();
    store.migrate().await.unwrap();
    assert_eq!(checksums().await.unwrap(), before);
    assert_eq!(history(&pool, legacy.id()).await, [None]);

    let category = SubscriptionName::try_new("invalid-operation").unwrap();
    let payment = SubscriptionName::try_new("charge-card").unwrap();
    let returns = SubscriptionName::try_new("accept-return").unwrap();
    let diagnostic = DeadLetterDiagnostic {
        category: &category,
        site: &payment,
        message: Some("card 10%_"),
    };
    let changed = DeadLetterDiagnostic {
        message: Some("card 10%_ retry"),
        ..diagnostic
    };
    let other = DeadLetterDiagnostic {
        site: &returns,
        ..diagnostic
    };
    assert_eq!(diagnostic.fingerprint(), changed.fingerprint());
    assert_ne!(diagnostic.fingerprint(), other.fingerprint());
    let first = stage(&store, "north", "red").await;
    let second = stage(&store, "north", "blue").await;
    let alternate = stage(&store, "north", "red").await;
    let wildcard = stage(&store, "north", "red").await;
    let neighbor = stage(&store, "south", "red").await;
    reject(&store, &first, &diagnostic).await.unwrap();
    reject(&store, &second, &changed).await.unwrap();
    reject(&store, &alternate, &other).await.unwrap();
    reject(
        &store,
        &wildcard,
        &DeadLetterDiagnostic {
            message: Some("card 10XY"),
            ..diagnostic
        },
    )
    .await
    .unwrap();
    reject(&store, &neighbor, &diagnostic).await.unwrap();

    let store = Store::new(pool.clone());
    let defaults = DeadLetterSelection::default();
    let broad = preview(&store, &defaults, DiagnosticFilter::default()).await;
    assert_eq!(broad.matched, 5);
    assert_eq!(broad.groups.len(), 3);
    assert!(
        broad
            .groups
            .iter()
            .any(|g| g.failure_group == "code:rejected" && g.count == 1)
    );
    assert!(
        broad
            .groups
            .iter()
            .any(|g| g.failure_group == diagnostic.fingerprint().to_string() && g.count == 3)
    );
    assert!(
        broad
            .apply(
                "north",
                DeadLetterAction::Discard,
                "ops",
                "too broad",
                Utc::now()
            )
            .await
            .is_err()
    );
    let plain = store
        .summarize_dead_letters("north", &defaults)
        .await
        .unwrap();
    assert_eq!(plain.groups.len(), 1);
    assert_eq!(plain.groups[0].failure_group, "rejected");
    for page in [&plain, &broad] {
        assert!(!serde_json::to_string(page).unwrap().contains("card 10"));
    }

    let exact = DiagnosticFilter {
        fingerprint: Some(diagnostic.fingerprint()),
        message: Some(DiagnosticText::Exact("card 10%_")),
    };
    let contains = DiagnosticFilter {
        message: Some(DiagnosticText::Contains("card 10%_")),
        ..exact
    };
    let matches = preview(&store, &defaults, contains).await;
    assert_eq!(
        matches.job_ids().collect::<Vec<_>>(),
        [first.id(), second.id()]
    );
    let mut subset = DeadLetterSelection {
        header: Some(("color", "blue")),
        failure_group: Some("rejected"),
        limit: 2,
        ..Default::default()
    };
    let empty = preview(&store, &subset, contains).await;
    assert_eq!(empty.matched, 0);
    subset.after = empty.next_after.unwrap();
    assert_eq!(
        preview(&store, &subset, contains)
            .await
            .job_ids()
            .collect::<Vec<_>>(),
        [second.id()]
    );
    subset.failure_group = Some("unclassified");
    assert_eq!(preview(&store, &subset, contains).await.matched, 0);

    let target = preview(&store, &defaults, exact).await;
    assert_eq!(target.job_ids().collect::<Vec<_>>(), [first.id()]);
    assert!(
        target
            .apply(
                "south",
                DeadLetterAction::Replay,
                "ops",
                "retry",
                Utc::now()
            )
            .await
            .is_err()
    );
    assert_eq!(
        target
            .apply(
                "north",
                DeadLetterAction::Replay,
                "ops",
                "retry",
                Utc::now()
            )
            .await
            .unwrap()
            .changed,
        1
    );
    let replayed = claim(&store).await;
    assert_eq!(replayed.id(), first.id());
    reject(&store, &replayed, &other).await.unwrap();
    assert_eq!(preview(&store, &defaults, exact).await.matched, 0);
    let stale = target
        .apply("north", DeadLetterAction::Discard, "ops", "old", Utc::now())
        .await
        .unwrap();
    assert_eq!((stale.changed, stale.unchanged), (0, 1));
    let remaining = preview(&store, &defaults, contains).await;
    assert_eq!(remaining.job_ids().collect::<Vec<_>>(), [second.id()]);
    assert_eq!(
        remaining
            .apply(
                "north",
                DeadLetterAction::Discard,
                "ops",
                "retire",
                Utc::now()
            )
            .await
            .unwrap()
            .changed,
        1
    );
    let episodes = store
        .dead_letter_history(
            "north",
            &DeadLetterHistoryQuery {
                after: 0,
                limit: 10,
                job_id: Some(first.id()),
                failure_group: Some("rejected"),
            },
        )
        .await
        .unwrap();
    assert_eq!(episodes.items.len(), 2);
    assert!(
        !serde_json::to_string(&episodes)
            .unwrap()
            .contains("card 10")
    );
    let sites: Vec<String> = sqlx::query_scalar(
        "SELECT diagnostic_site FROM raddle_dead_letter_history WHERE job_id=$1 ORDER BY sequence",
    )
    .bind(first.id())
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(sites, ["charge-card", "accept-return"]);
    assert_eq!(
        history(&pool, neighbor.id()).await,
        [Some("card 10%_".into())]
    );
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn failed_annotation_rolls_back_and_retries_do_not_capture_diagnostics(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let job = stage(&store, "north", "red").await;
    let name = SubscriptionName::try_new("operation").unwrap();
    let diagnostic = DeadLetterDiagnostic {
        category: &name,
        site: &name,
        message: Some("approved"),
    };
    for invalid in ["", "line\nbreak", &"x".repeat(513)] {
        let invalid_diagnostic = DeadLetterDiagnostic {
            message: Some(invalid),
            ..diagnostic
        };
        assert!(matches!(
            reject(&store, &job, &invalid_diagnostic).await,
            Err(Error::Invalid(_))
        ));
        let filter = DiagnosticFilter {
            message: Some(DiagnosticText::Contains(invalid)),
            ..Default::default()
        };
        assert!(matches!(
            store
                .summarize_dead_letters_with_diagnostics(
                    "north",
                    &DeadLetterSelection::default(),
                    DeadLetterArchiveFilter::Active,
                    filter
                )
                .await,
            Err(Error::Invalid(_))
        ));
    }
    sqlx::query("ALTER TABLE raddle_dead_letter_history ADD CONSTRAINT refuse_annotation CHECK (diagnostic_message IS NULL)")
        .execute(&pool).await.unwrap();
    assert!(reject(&store, &job, &diagnostic).await.is_err());
    assert!(history(&pool, job.id()).await.is_empty());
    store
        .fail_with_diagnostic(
            &job,
            FailureDisposition::Retry,
            RetryPolicy::default(),
            "retry",
            &diagnostic,
            Utc::now(),
        )
        .await
        .unwrap();
    assert!(matches!(
        reject(&store, &job, &diagnostic).await,
        Err(Error::StaleClaim)
    ));
    assert!(history(&pool, job.id()).await.is_empty());
}
