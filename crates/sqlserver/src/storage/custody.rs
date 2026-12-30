use std::future::Future;

use chrono::{DateTime, Utc};
use futures_util::io::{AsyncRead, AsyncWrite};
use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use tiberius::Client;
use uuid::Uuid;

use super::{Error, Scope, Store, Work, destination, validate_key};

/// Native storage layout. Ordering describes visible rows accepted by a single
/// poll, not completion order or global commit ordering.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Layout {
    /// Timestamp-first compatibility layout.
    Compatibility,
    /// Opt in to additive sequential clustering and due-time tie ordering.
    Sequential,
}

/// An application's inbox, its outbox, or a separately addressed native queue.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(i16)]
pub enum Lane {
    /// Incoming application work.
    Inbox = 1,
    /// Outgoing custody pending confirmed transfer.
    Outbox = 2,
    /// Independently addressed SQL Server transport work.
    Queue = 3,
}

/// The bounded addressing and scheduling intent of a native delivery.
#[derive(Clone, Debug)]
pub struct Delivery {
    source: String,
    destination: String,
    lane: Lane,
    at: i64,
}

impl Delivery {
    /// Selects an exact source, lane, destination and UTC availability.
    /// Sub-microsecond delivery deadlines round up.
    pub fn new(source: &str, lane: Lane, target: &str, at: DateTime<Utc>) -> Result<Self, Error> {
        validate_key(source)?;
        destination(target)?;
        Ok(Self {
            source: source.into(),
            destination: target.into(),
            lane,
            at: deadline(at)?,
        })
    }
}

/// How to settle a locked delivery. Retry and failure roll back callback DML.
pub enum Disposition {
    /// Commit the processing transaction and retain the identity.
    Complete,
    /// Leave the original pending until this UTC deadline.
    RetryAt(DateTime<Utc>),
    /// Retain the original envelope with a bounded operational classification.
    Dead(String),
}

/// One native dead letter and its retained wire envelope.
pub struct DeadLetter {
    /// Immutable original envelope.
    pub envelope: Envelope,
    /// Redacted, application-selected category.
    pub failure_code: String,
    /// Monotonic terminal episode used to fence replay.
    pub episode: i64,
    /// UTC failure time.
    pub failed_at: DateTime<Utc>,
}

/// A confirmed publisher bound to one independently configured SQL Server queue.
pub struct QueuePublisher<'a, F> {
    store: &'a Store<F>,
    tenant: String,
    source: String,
    target: String,
}

impl<F, S, O> Store<F>
where
    F: Fn() -> O + Send + Sync,
    O: Future<Output = Result<Client<S>, Error>> + Send,
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    /// Binds publication to an explicitly authorized queue and tenant.
    /// Use `Transport::publish_scoped` with that trusted tenant.
    pub fn queue_publisher(
        &self,
        tenant: &str,
        source: &str,
        target: &str,
    ) -> Result<QueuePublisher<'_, F>, Error> {
        validate_key(tenant)?;
        validate_key(source)?;
        destination(target)?;
        Ok(QueuePublisher {
            store: self,
            tenant: tenant.into(),
            source: source.into(),
            target: target.into(),
        })
    }
}

impl<F, S, O> Transport for QueuePublisher<'_, F>
where
    F: Fn() -> O + Send + Sync,
    O: Future<Output = Result<Client<S>, Error>> + Send,
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    fn preflight_publish(
        &self,
        destination: &str,
        tenant: Option<&str>,
    ) -> Result<(), TransportError> {
        if destination != self.target || tenant != Some(self.tenant.as_str()) {
            return Err(TransportError::Rejected);
        }
        Ok(())
    }

    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        Err(TransportError::Rejected)
    }

    async fn publish_scoped(
        &self,
        destination: &str,
        tenant: Option<&str>,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        self.preflight_publish(destination, tenant)?;
        self.preflight_dispatch(destination, envelope)?;
        let delivery = Delivery::new(&self.source, Lane::Queue, &self.target, Utc::now())
            .map_err(|_| TransportError::Rejected)?;
        self.store
            .publish_queue(&self.tenant, delivery, envelope)
            .await
    }
}

impl<F, S, O> Store<F>
where
    F: Fn() -> O + Send + Sync,
    O: Future<Output = Result<Client<S>, Error>> + Send,
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    pub(super) async fn publish_queue(
        &self,
        tenant: &str,
        delivery: Delivery,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        let envelope = envelope.clone();
        self.transaction(tenant, move |mut scope| {
            Box::pin(async move {
                scope.stage_received(&delivery, &envelope).await?;
                Ok(())
            })
        })
        .await
        .map_err(|error| match error {
            Error::Invalid(_) | Error::Wire(_) | Error::Conflict => TransportError::Rejected,
            _ => TransportError::Transient,
        })
    }
}

impl<'connection, S> Scope<'connection, S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    /// Inserts a ready or scheduled delivery transactionally. Repeated exact
    /// identity/content returns false without modifying existing custody.
    pub async fn stage(&mut self, delivery: &Delivery, envelope: &Envelope) -> Result<bool, Error> {
        self.start_write();
        let result = self.stage_inner(delivery, envelope, false).await;
        self.finish_write(result)
    }

    /// Admits immediate ingress at a caller-selected receive time. Equivalent
    /// redelivery keeps the existing availability instead of moving the row.
    pub async fn stage_received(
        &mut self,
        delivery: &Delivery,
        envelope: &Envelope,
    ) -> Result<bool, Error> {
        self.start_write();
        let result = self.stage_inner(delivery, envelope, true).await;
        self.finish_write(result)
    }

    async fn stage_inner(
        &mut self,
        delivery: &Delivery,
        envelope: &Envelope,
        received: bool,
    ) -> Result<bool, Error> {
        envelope.validate(Default::default())?;
        let body = envelope.to_vec()?;
        let id = envelope.id();
        let table = self.table("raddle_custody");
        let tenant = self.tenant.as_bytes();
        let source = delivery.source.as_bytes();
        let target = delivery.destination.as_bytes();
        let lane = delivery.lane as i16;
        let key = id.as_bytes().as_slice();
        let prior = self
            .one(
                format!(
                    "SELECT envelope,admitted_at FROM {table} WITH (UPDLOCK,HOLDLOCK)
             WHERE tenant=@P1 AND lane=@P2 AND destination=@P3 AND source=@P4 AND message_id=@P5"
                ),
                &[&tenant, &lane, &target, &source, &key],
            )
            .await?;
        if let Some(prior) = prior {
            if prior.try_get::<&[u8], _>(0)? == Some(body.as_slice())
                && (received || prior.try_get::<i64, _>(1)? == Some(delivery.at))
            {
                return Ok(false);
            }
            return Err(Error::Conflict);
        }
        self.client.execute(format!(
            "INSERT INTO {table} (tenant,lane,destination,source,message_id,envelope,admitted_at,available_at)
             VALUES (@P1,@P2,@P3,@P4,@P5,@P6,@P7,@P7);"
        ), &[&tenant, &lane, &target, &source, &key, &body.as_slice(), &delivery.at]).await?;
        Ok(true)
    }

    /// Locks one due delivery for the callback on this transaction. A broken
    /// connection rolls back uncommitted work and releases the server lock.
    /// For a transactional native handoff, the callback can stage into a
    /// different authorized lane and commit the original in the same scope.
    /// Delivery cannot start inside another write callback: a second savepoint
    /// with the same name would hide the outer handler's rollback boundary.
    pub async fn process_one<F>(
        &mut self,
        lane: Lane,
        target: &str,
        layout: Layout,
        now: DateTime<Utc>,
        work: F,
    ) -> Result<Option<Uuid>, Error>
    where
        F: for<'a> FnOnce(Envelope, &'a mut Scope<'connection, S>) -> Work<'a, Disposition> + Send,
    {
        self.unfinished_writes.begin_delivery()?;
        let result = self.deliver(lane, target, layout, now, work).await;
        self.finish_write(result)
    }

    async fn deliver<F>(
        &mut self,
        lane: Lane,
        target: &str,
        layout: Layout,
        now: DateTime<Utc>,
        work: F,
    ) -> Result<Option<Uuid>, Error>
    where
        F: for<'a> FnOnce(Envelope, &'a mut Scope<'connection, S>) -> Work<'a, Disposition> + Send,
    {
        destination(target)?;
        let table = self.table("raddle_custody");
        let tenant = self.tenant.as_bytes();
        let target = target.as_bytes();
        let lane = lane as i16;
        let tie = match layout {
            Layout::Compatibility => "",
            Layout::Sequential => ",sequence_id",
        };
        let row = self.one(format!(
            "SELECT TOP (1) sequence_id,message_id,envelope FROM {table} WITH (UPDLOCK,READPAST,READCOMMITTEDLOCK)
             WHERE tenant=@P1 AND lane=@P2 AND destination=@P3 AND available_at<=@P4 AND state=0
             ORDER BY available_at{tie}"
        ), &[&tenant, &lane, &target, &now.timestamp_micros()]).await?;
        let Some(row) = row else { return Ok(None) };
        let sequence = row.try_get::<i64, _>(0)?.ok_or(Error::Corrupt)?;
        let id = row.try_get::<&[u8], _>(1)?.ok_or(Error::Corrupt)?;
        let bytes = row.try_get::<&[u8], _>(2)?.ok_or(Error::Corrupt)?;
        let envelope = Envelope::from_slice(bytes, Default::default())?;
        let message_id = envelope.id();
        if message_id.as_bytes() != id {
            return Err(Error::Corrupt);
        }
        self.client
            .simple_query("SAVE TRANSACTION raddle_handler;")
            .await?
            .into_results()
            .await?;
        let decision = work(envelope, self).await?;
        if !matches!(decision, Disposition::Complete) {
            self.client
                .simple_query("ROLLBACK TRANSACTION raddle_handler;")
                .await?
                .into_results()
                .await?;
        }
        let (state, next, failure, failed_at) = match &decision {
            Disposition::Complete => (1_i16, None, None, None),
            Disposition::RetryAt(at) => (0, Some(deadline(*at)?), None, None),
            Disposition::Dead(code) => {
                if code.len() > 64 || raddle::SubscriptionName::try_new(code).is_err() {
                    return Err(Error::Invalid("failure code"));
                }
                (2, None, Some(code.as_bytes()), Some(now.timestamp_micros()))
            }
        };
        let changed = self.one(format!(
            "UPDATE {table} SET state=@P3,available_at=COALESCE(@P4,available_at),failure_code=@P5,failed_at=@P6,
                 failure_episode=failure_episode+CASE WHEN @P3=2 THEN 1 ELSE 0 END
             OUTPUT inserted.message_id WHERE tenant=@P1 AND sequence_id=@P2 AND state=0;"
        ), &[&tenant, &sequence, &state, &next, &failure, &failed_at]).await?;
        if changed.is_none() {
            return Err(Error::Conflict);
        }
        Ok(Some(message_id))
    }

    /// Reads a terminal record for the exact configured delivery identity.
    pub async fn dead_letter(
        &mut self,
        delivery: &Delivery,
        id: Uuid,
    ) -> Result<Option<DeadLetter>, Error> {
        if id.is_nil() {
            return Err(Error::Invalid("message identity"));
        }
        let table = self.table("raddle_custody");
        let row = self.one(format!(
            "SELECT envelope,failure_code,failed_at,failure_episode FROM {table}
             WHERE tenant=@P1 AND lane=@P2 AND destination=@P3 AND source=@P4 AND message_id=@P5 AND state=2"
        ), &[&self.tenant.as_bytes(), &(delivery.lane as i16), &delivery.destination.as_bytes(),
            &delivery.source.as_bytes(), &id.as_bytes().as_slice()]).await?;
        row.map(|row| {
            let bytes = row.try_get::<&[u8], _>(0)?.ok_or(Error::Corrupt)?;
            let code = row.try_get::<&[u8], _>(1)?.ok_or(Error::Corrupt)?;
            let failed_at = row
                .try_get::<i64, _>(2)?
                .and_then(DateTime::from_timestamp_micros)
                .ok_or(Error::Corrupt)?;
            let envelope = Envelope::from_slice(bytes, Default::default())?;
            if envelope.id() != id {
                return Err(Error::Corrupt);
            }
            let episode = row.try_get::<i64, _>(3)?.ok_or(Error::Corrupt)?;
            Ok(DeadLetter {
                envelope,
                failure_code: String::from_utf8(code.to_owned()).map_err(|_| Error::Corrupt)?,
                episode,
                failed_at,
            })
        })
        .transpose()
    }

    /// Reopens the selected current dead letter without modifying the original
    /// envelope. The caller authorizes the exact delivery and failure episode;
    /// a newer failure cannot be accidentally replayed.
    pub async fn replay_dead_letter(
        &mut self,
        delivery: &Delivery,
        id: Uuid,
        episode: i64,
        now: DateTime<Utc>,
    ) -> Result<bool, Error> {
        if id.is_nil() || episode <= 0 {
            return Err(Error::Invalid("message identity or failure episode"));
        }
        let available_at = deadline(now)?;
        let table = self.table("raddle_custody");
        self.start_write();
        let result = self
            .one(
                format!(
                    "UPDATE {table} SET state=0,available_at=@P7,failure_code=NULL,failed_at=NULL
             OUTPUT inserted.message_id
             WHERE tenant=@P1 AND lane=@P2 AND destination=@P3 AND source=@P4 AND message_id=@P5
               AND failure_episode=@P6 AND state=2"
                ),
                &[
                    &self.tenant.as_bytes(),
                    &(delivery.lane as i16),
                    &delivery.destination.as_bytes(),
                    &delivery.source.as_bytes(),
                    &id.as_bytes().as_slice(),
                    &episode,
                    &available_at,
                ],
            )
            .await;
        self.finish_write(result).map(|row| row.is_some())
    }
}

fn deadline(value: DateTime<Utc>) -> Result<i64, Error> {
    value
        .timestamp_micros()
        .checked_add(i64::from(
            !value.timestamp_subsec_nanos().is_multiple_of(1_000),
        ))
        .ok_or(Error::Invalid("availability timestamp"))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use crate::storage::UnfinishedWrites;
    use tiberius::{ColumnData, ToSql};

    #[test]
    fn delivery_refuses_reentry_without_disturbing_outer_writes() {
        let mut writes = UnfinishedWrites(0);
        writes.begin_delivery().unwrap();
        writes.start();
        writes.finish(Ok(())).unwrap();
        assert!(matches!(writes.begin_delivery(), Err(Error::Invalid(_))));
        assert!(matches!(writes.require_idle(), Err(Error::RollbackOnly)));
        writes.finish(Ok(())).unwrap();
        writes.begin_delivery().unwrap();
        writes.finish(Ok(())).unwrap();
        writes.require_idle().unwrap();
    }

    #[test]
    fn only_confirmed_writes_clear_the_commit_guard() {
        use futures_util::FutureExt;

        let mut writes = UnfinishedWrites(0);
        writes.start();
        assert!(writes.finish(Ok(None::<Uuid>)).unwrap().is_none());
        writes.require_idle().unwrap();
        writes.start();
        assert!(matches!(
            writes.finish::<()>(Err(Error::Timeout)),
            Err(Error::Timeout)
        ));
        assert!(matches!(writes.require_idle(), Err(Error::RollbackOnly)));

        let mut writes = UnfinishedWrites(0);
        let interrupted = async {
            writes.start();
            let result = std::future::pending::<Result<(), Error>>().await;
            writes.finish(result)
        };
        assert!(interrupted.now_or_never().is_none());
        assert!(matches!(writes.begin_delivery(), Err(Error::Invalid(_))));
        assert!(matches!(writes.require_idle(), Err(Error::RollbackOnly)));
    }

    #[test]
    fn native_deadlines_and_sql_lane_values_use_explicit_precision() {
        let fractional = DateTime::from_timestamp(0, 999).unwrap();
        let delivery = Delivery::new("sender", Lane::Queue, "orders", fractional).unwrap();
        assert_eq!(delivery.at, 1);
        assert!(matches!(
            (delivery.lane as i16).to_sql(),
            ColumnData::I16(Some(3))
        ));
        assert!(matches!(delivery.at.to_sql(), ColumnData::I64(Some(1))));
        match delivery.destination.as_bytes().to_sql() {
            ColumnData::Binary(Some(value)) => assert_eq!(value.as_ref(), b"orders"),
            other => panic!("unexpected TDS queue address mapping: {other:?}"),
        }
        assert_eq!(
            deadline(DateTime::from_timestamp(-1, 999_999_999).unwrap()).unwrap(),
            0
        );
        assert!(Delivery::new("sender", Lane::Inbox, "queue:unsafe", fractional).is_err());
    }
}
