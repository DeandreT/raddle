use oracle::sql_type::ToSql;
use oracle::{Connection, RowValue, StatementType};
use raddle::{SubscriptionName, wire::Envelope};

use crate::{DeliveryKey, Error, Lane, Store, encode, insert, native_queue::NativeQueue};

/// A data-only Oracle bind parameter for a handler transaction.
///
/// The driver receives only its own built-in bind implementations. Application
/// callbacks cannot obtain the handler's connection through a SQL parameter.
#[derive(Clone, Copy)]
#[non_exhaustive]
pub enum Bind<'value> {
    /// Text or a typed text NULL.
    Text(Option<&'value str>),
    /// Raw bytes or a typed RAW NULL.
    Raw(Option<&'value [u8]>),
    /// Signed integer or a typed numeric NULL.
    Integer(Option<i64>),
    /// Floating-point value or a typed binary-double NULL.
    Float(Option<f64>),
}

impl Bind<'_> {
    fn driver_value(&self) -> &dyn ToSql {
        match self {
            Self::Text(value) => value,
            Self::Raw(value) => value,
            Self::Integer(value) => value,
            Self::Float(value) => value,
        }
    }
}

mod sealed {
    pub trait Scalar: oracle::sql_type::FromSql {}
    pub trait Row {}
}

/// A driver-decoded scalar, nullable scalar, or tuple of up to four scalars.
///
/// This trait is sealed. Queries return ordinary owned data and do not expose
/// driver rows, statements, locators, or caller-supplied decoding hooks.
pub trait QueryRow: RowValue + sealed::Row {}

macro_rules! query_scalars {
    ($($ty:ty),+ $(,)?) => {$(
        impl sealed::Scalar for $ty {}
        impl sealed::Scalar for Option<$ty> {}
        impl sealed::Row for $ty {}
        impl sealed::Row for Option<$ty> {}
        impl QueryRow for $ty {}
        impl QueryRow for Option<$ty> {}
    )+};
}

query_scalars!(i32, i64, f64, String, Vec<u8>);

macro_rules! query_tuple {
    ($($ty:ident),+) => {
        impl<$($ty: sealed::Scalar),+> sealed::Row for ($($ty,)+) {}
        impl<$($ty: sealed::Scalar),+> QueryRow for ($($ty,)+) {}
    };
}

query_tuple!(A);
query_tuple!(A, B);
query_tuple!(A, B, C);
query_tuple!(A, B, C, D);

/// A synchronous handler's business session, borrowed for one transaction.
///
/// ```
/// use raddle_oracle::{Bind, Error, Scope};
///
/// fn write_and_read(scope: &mut Scope<'_>, id: &[u8]) -> Result<(i64, Option<String>), Error> {
///     scope.execute(
///         "INSERT INTO app_data (id, quantity, note) VALUES (:1, :2, :3)",
///         &[Bind::Raw(Some(id)), Bind::Integer(Some(12)), Bind::Text(None)],
///     )?;
///     scope.query_row_as(
///         "SELECT quantity, note FROM app_data WHERE id = :1",
///         &[Bind::Raw(Some(id))],
///     )
/// }
/// ```
pub struct Scope<'connection> {
    connection: &'connection Connection,
    key: &'connection DeliveryKey,
    store: &'connection Store,
    rollback_only: bool,
}

impl<'connection> Scope<'connection> {
    pub(crate) fn new(
        connection: &'connection Connection,
        key: &'connection DeliveryKey,
        store: &'connection Store,
    ) -> Self {
        Self {
            connection,
            key,
            store,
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
    ///
    /// ```compile_fail,E0308
    /// use oracle::sql_type::ToSql;
    /// use raddle_oracle::Scope;
    ///
    /// fn execute_with_driver_callback(scope: &mut Scope<'_>, value: &dyn ToSql) {
    ///     let _ = scope.execute("INSERT INTO app_values (id) VALUES (:1)", &[value]);
    /// }
    /// ```
    pub fn execute(&mut self, sql: &str, parameters: &[Bind<'_>]) -> Result<u64, Error> {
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
            let parameters: Vec<_> = parameters.iter().map(Bind::driver_value).collect();
            statement.execute(&parameters)?;
            Ok(statement.row_count()?)
        })
    }

    /// Reads one row from a bound SELECT in the same transaction.
    ///
    /// ```compile_fail,E0308
    /// use oracle::sql_type::ToSql;
    /// use raddle_oracle::Scope;
    ///
    /// fn query_with_driver_callback(scope: &mut Scope<'_>, value: &dyn ToSql) {
    ///     let _ = scope.query_row_as::<i64>("SELECT :1 FROM dual", &[value]);
    /// }
    /// ```
    ///
    /// ```compile_fail,E0277
    /// use raddle_oracle::Scope;
    ///
    /// fn query_driver_row(scope: &mut Scope<'_>) {
    ///     let _ = scope.query_row_as::<oracle::Row>("SELECT 1 FROM dual", &[]);
    /// }
    /// ```
    pub fn query_row_as<T: QueryRow>(
        &mut self,
        sql: &str,
        parameters: &[Bind<'_>],
    ) -> Result<T, Error> {
        self.perform(|connection| {
            let mut statement = connection.statement(sql).build()?;
            if statement.statement_type() != StatementType::Select {
                return Err(Error::Invalid("handler query requires SELECT"));
            }
            let parameters: Vec<_> = parameters.iter().map(Bind::driver_value).collect();
            Ok(statement.query_row_as(&parameters)?)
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

    /// Stages an envelope for a configured native queue in this transaction.
    ///
    /// The queue must be bound to this Store (or a clone) and the same trusted
    /// tenant. Native staging is separate from remote outgoing custody.
    pub fn stage_native_outgoing(
        &mut self,
        queue: &NativeQueue,
        envelope: &Envelope,
    ) -> Result<DeliveryKey, Error> {
        let store = self.store;
        let tenant = self.key.tenant();
        self.perform(|connection| queue.stage(connection, store, tenant, envelope))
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
