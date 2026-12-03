use oracle::{Connection, StatementType};
use raddle::{SubscriptionName, wire::Envelope};

use crate::{DeliveryKey, Error, Lane, RowValue, ToSql, encode, insert};

/// A synchronous handler's business session, borrowed for one transaction.
pub struct Scope<'connection> {
    connection: &'connection Connection,
    key: &'connection DeliveryKey,
    rollback_only: bool,
}

impl<'connection> Scope<'connection> {
    pub(crate) fn new(connection: &'connection Connection, key: &'connection DeliveryKey) -> Self {
        Self {
            connection,
            key,
            rollback_only: false,
        }
    }

    /// The original durable delivery identity and trusted tenant.
    pub fn key(&self) -> &DeliveryKey {
        self.key
    }

    /// Executes one bound INSERT, UPDATE, DELETE or MERGE on this session.
    ///
    /// Use application-owned tables. DDL, transaction control and procedural
    /// statements are refused. Do not use autonomous database routines.
    pub fn execute(&mut self, sql: &str, parameters: &[&dyn ToSql]) -> Result<u64, Error> {
        self.perform(|connection| {
            let mut statement = connection.statement(sql).build()?;
            if !matches!(
                statement.statement_type(),
                StatementType::Insert
                    | StatementType::Update
                    | StatementType::Delete
                    | StatementType::Merge
            ) {
                return Err(Error::Invalid("handler execute requires DML"));
            }
            statement.execute(parameters)?;
            Ok(statement.row_count()?)
        })
    }

    /// Reads one row from a bound SELECT in the same transaction.
    pub fn query_row_as<T: RowValue>(
        &mut self,
        sql: &str,
        parameters: &[&dyn ToSql],
    ) -> Result<T, Error> {
        self.perform(|connection| {
            let mut statement = connection.statement(sql).build()?;
            if statement.statement_type() != StatementType::Select {
                return Err(Error::Invalid("handler query requires SELECT"));
            }
            Ok(statement.query_row_as(parameters)?)
        })
    }

    /// Stages one outgoing envelope for this inbox delivery's tenant.
    ///
    /// Identical staged custody is idempotent. Conflicting bytes under the same
    /// outgoing key poison the transaction, as does any other staging failure.
    pub fn stage_outgoing(
        &mut self,
        destination: SubscriptionName,
        envelope: &Envelope,
    ) -> Result<DeliveryKey, Error> {
        let incoming = self.key;
        self.perform(|connection| {
            let key = DeliveryKey::new(incoming.tenant(), destination, envelope.id())?;
            insert(connection, &key, Lane::Outgoing, &encode(&key, envelope)?)?;
            Ok(key)
        })
    }

    /// Refuses commit even when a caller handles an application-level error.
    pub fn mark_rollback_only(&mut self) {
        self.rollback_only = true;
    }

    pub(crate) fn is_rollback_only(&self) -> bool {
        self.rollback_only
    }

    fn perform<T>(
        &mut self,
        operation: impl FnOnce(&Connection) -> Result<T, Error>,
    ) -> Result<T, Error> {
        if self.rollback_only {
            return Err(Error::RollbackOnly);
        }
        let result = operation(self.connection);
        if result.is_err() {
            self.mark_rollback_only();
        }
        result
    }
}
