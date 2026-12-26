use chrono::Utc;
use raddle::{
    SubscriptionName,
    grouping::Dispatch,
    wire::{Envelope, WireMessage},
};
use uuid::Uuid;

use crate::{Delivery, DeliveryKind, Error, Store, logical_deduplication::ID_HEADER};

type DispatchRule<M> = Box<dyn Fn(&M) -> (Dispatch, bool) + Send + Sync>;
type LogicalIdRule<M> = Box<dyn Fn(&M) -> Option<String> + Send + Sync>;

/// Typed sender registered for one local SQLite subscription and trusted origin.
///
/// Sending creates a new envelope and commits inbox admission. Logical identity
/// is application metadata; only a deduplicating worker enforces it.
pub struct LocalSender<M> {
    store: Store,
    source: String,
    tenant: String,
    subscription: SubscriptionName,
    logical_ids: Vec<LogicalIdRule<M>>,
    grouping: Option<(crate::grouping::Grouping, DispatchRule<M>)>,
}

impl<M: WireMessage> LocalSender<M> {
    /// Binds a typed sender to an application-configured source, tenant, and
    /// subscription. They must not be chosen from untrusted message metadata.
    /// Register a matching worker separately.
    pub fn new(
        store: Store,
        source: &str,
        tenant: &str,
        subscription: &str,
    ) -> Result<Self, Error> {
        if source.is_empty() || source.len() > 128 || tenant.is_empty() || tenant.len() > 128 {
            return Err(Error::Invalid("invalid custody bounds"));
        }
        let subscription = SubscriptionName::try_new(subscription)
            .map_err(|_| Error::Invalid("invalid subscription"))?;
        Ok(Self {
            store,
            source: source.to_owned(),
            tenant: tenant.to_owned(),
            subscription,
            logical_ids: Vec::new(),
            grouping: None,
        })
    }

    /// Adds a typed logical ID rule. The first rule returning a nonempty value
    /// wins; `None` or an empty value lets later rules supply the ID.
    pub fn deduplicate_by(
        mut self,
        rule: impl Fn(&M) -> Option<String> + Send + Sync + 'static,
    ) -> Self {
        self.logical_ids.push(Box::new(rule));
        self
    }

    /// Uses the caller's resolved dispatch and per-message exemption decision.
    /// Unresolved metadata is rejected before custody; `true` exempts only slot ownership.
    pub fn with_grouping(
        mut self,
        grouping: crate::grouping::Grouping,
        dispatch: impl Fn(&M) -> (Dispatch, bool) + Send + Sync + 'static,
    ) -> Self {
        self.grouping = Some((grouping, Box::new(dispatch)));
        self
    }

    /// Admits a delivery and returns its internal job ID, not handler success.
    pub async fn send(&self, message: &M) -> Result<Uuid, Error> {
        self.send_with_deduplication_id(message, "").await
    }

    /// Admits with a per-send logical ID. A nonempty value overrides the
    /// derived ID; an empty value leaves derivation in effect. Whitespace is
    /// preserved, so a handler requiring a nonblank ID can refuse it.
    pub async fn send_with_deduplication_id(&self, message: &M, id: &str) -> Result<Uuid, Error> {
        let envelope = Envelope::encode(message)?;
        let derived = self
            .logical_ids
            .iter()
            .find_map(|rule| rule(message).filter(|id| !id.is_empty()));
        let logical_id = if id.is_empty() {
            derived
        } else {
            Some(id.to_owned())
        };
        let envelope = match logical_id {
            Some(id) => envelope.with_header(ID_HEADER.into(), id)?,
            None => envelope,
        };

        let delivery = Delivery::new(DeliveryKind::Local, self.subscription.as_str(), Utc::now());
        if let Some((grouping, resolve)) = &self.grouping {
            let (dispatch, exempt) = resolve(message);
            let envelope = envelope.with_dispatch(dispatch)?;
            let prepared = grouping.prepare(&self.tenant, &envelope, &delivery, exempt)?;
            let mut scope = self.store.begin().await?;
            let job = scope.stage_grouped(&self.source, &prepared).await?;
            scope.commit(Utc::now()).await?;
            return Ok(job);
        }
        let mut scope = self.store.begin().await?;
        let jobs = scope
            .stage(&self.source, &self.tenant, &envelope, &[delivery])
            .await?;
        let [job] = jobs.as_slice() else {
            return Err(Error::Invalid("expected one local delivery"));
        };
        scope.commit(Utc::now()).await?;
        Ok(*job)
    }
}
