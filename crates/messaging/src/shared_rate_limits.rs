use std::{collections::BTreeMap, num::NonZeroU32, time::Duration};

use chrono::{DateTime, Utc};
use raddle::wire::WireMessage;
use raddle_postgres::rate_limits::{RateLimitBucket, RateLimitError, RateLimitStore};

use crate::BusError;

const SECONDS_FROM_YEAR_ONE_TO_UNIX: i64 = 62_135_596_800;

type BucketSelector =
    Box<dyn Fn(DateTime<Utc>) -> Result<RateLimitBucket, RateLimitError> + Send + Sync>;

struct Rule {
    key: String,
    quantity: NonZeroU32,
    bucket: BucketSelector,
}

/// Explicit PostgreSQL-backed quota policy for durable receiving endpoints.
///
/// Hosts of one application must agree on the namespace, database, schema,
/// rules, and stable endpoint aliases. An endpoint rule wins over a message
/// rule. Each rule shares one quota across all its deliveries and tenants.
pub struct SharedRateLimits {
    store: RateLimitStore,
    namespace: String,
    deadline: Duration,
    endpoints: BTreeMap<String, Rule>,
    messages: BTreeMap<String, BTreeMap<u32, Rule>>,
}

pub(crate) enum SharedAdmission {
    Granted,
    Limited(DateTime<Utc>),
    Unavailable,
}

impl SharedRateLimits {
    /// Binds a provisioned store and one deadline for reading its UTC clock
    /// and acquiring a permit. Construction does not connect or provision.
    pub fn new(
        store: RateLimitStore,
        namespace: &str,
        deadline: Duration,
    ) -> Result<Self, BusError> {
        raddle::SubscriptionName::try_new(namespace)
            .map_err(|_| BusError::Invalid("invalid shared rate-limit namespace"))?;
        if !(Duration::from_millis(1)..=Duration::from_secs(5)).contains(&deadline) {
            return Err(BusError::Invalid("invalid shared rate-limit deadline"));
        }
        Ok(Self {
            store,
            namespace: format!("raddle:v1:{namespace}"),
            deadline,
            endpoints: BTreeMap::new(),
            messages: BTreeMap::new(),
        })
    }

    /// Adds one weighted, UTC-aligned fixed-window rule for an endpoint.
    pub fn endpoint(
        &mut self,
        endpoint: &str,
        width: Duration,
        limit: NonZeroU32,
        quantity: NonZeroU32,
    ) -> Result<(), BusError> {
        raddle::SubscriptionName::try_new(endpoint)
            .map_err(|_| BusError::Invalid("invalid rate-limited endpoint"))?;
        validate_fixed(width, limit, quantity)?;
        self.endpoints.insert(
            endpoint.to_owned(),
            Rule {
                key: format!("{}:endpoint:{endpoint}", self.namespace),
                quantity,
                bucket: Box::new(move |now| RateLimitBucket::aligned(now, width, limit)),
            },
        );
        Ok(())
    }

    /// Adds a weighted, UTC-aligned fixed-window rule for a message type.
    pub fn message<M: WireMessage>(
        &mut self,
        width: Duration,
        limit: NonZeroU32,
        quantity: NonZeroU32,
    ) -> Result<(), BusError> {
        validate_fixed(width, limit, quantity)?;
        self.message_schedule::<M>(quantity, move |now| {
            RateLimitBucket::aligned(now, width, limit)
        })
    }

    /// Selects a message's current quota bucket from the database clock.
    /// Time-of-day rules must agree across hosts and return disjoint UTC
    /// buckets when the limit or width changes.
    pub fn message_schedule<M: WireMessage>(
        &mut self,
        quantity: NonZeroU32,
        bucket: impl Fn(DateTime<Utc>) -> Result<RateLimitBucket, RateLimitError>
        + Send
        + Sync
        + 'static,
    ) -> Result<(), BusError> {
        raddle::routing::WireMessageType::of::<M>()
            .map_err(|_| BusError::Invalid("invalid rate-limited contract"))?;
        self.messages.entry(M::NAME.to_owned()).or_default().insert(
            M::VERSION,
            Rule {
                key: format!("{}:message:{}:{}", self.namespace, M::NAME, M::VERSION),
                quantity,
                bucket: Box::new(bucket),
            },
        );
        Ok(())
    }

    pub(crate) async fn acquire(
        &self,
        endpoint: &str,
        contract: &str,
        version: u32,
    ) -> SharedAdmission {
        let Some(rule) = self
            .endpoints
            .get(endpoint)
            .or_else(|| self.messages.get(contract)?.get(&version))
        else {
            return SharedAdmission::Granted;
        };
        let result = tokio::time::timeout(self.deadline, async {
            let now = self.store.now().await?;
            let bucket = (rule.bucket)(now)?;
            self.store
                .try_acquire(&rule.key, bucket, rule.quantity)
                .await
        })
        .await;
        match result {
            Ok(Ok(decision)) if decision.allowed => SharedAdmission::Granted,
            Ok(Ok(decision)) => decision
                .retry_at
                .and_then(utc_deadline)
                .map_or(SharedAdmission::Unavailable, SharedAdmission::Limited),
            Ok(Err(error)) => {
                tracing::warn!(%endpoint, %contract, %error, "shared quota acquisition unavailable");
                SharedAdmission::Unavailable
            }
            Err(_) => {
                tracing::warn!(%endpoint, %contract, "shared quota acquisition deadline elapsed");
                SharedAdmission::Unavailable
            }
        }
    }
}

fn validate_fixed(
    width: Duration,
    limit: NonZeroU32,
    quantity: NonZeroU32,
) -> Result<(), BusError> {
    if quantity > limit || RateLimitBucket::aligned(DateTime::UNIX_EPOCH, width, limit).is_err() {
        return Err(BusError::Invalid("invalid fixed-window rate limit"));
    }
    Ok(())
}

fn utc_deadline(elapsed: Duration) -> Option<DateTime<Utc>> {
    let seconds = i64::try_from(elapsed.as_secs())
        .ok()?
        .checked_sub(SECONDS_FROM_YEAR_ONE_TO_UNIX)?;
    // PostgreSQL stores microseconds. Round up rather than retrying early.
    DateTime::from_timestamp(seconds, 0)?.checked_add_signed(chrono::TimeDelta::microseconds(
        i64::from(elapsed.subsec_nanos().div_ceil(1_000)),
    ))
}
