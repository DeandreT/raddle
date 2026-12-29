use raddle::wire::WireMessage;
use raddle_postgres::Store;
use raddle_postgres::grouping::{Grouping, Mode};

use super::{BusBuilder, BusError, Endpoint};

impl BusBuilder {
    fn individual_grouping(&self, alias: &str) -> Result<(&Store, &Grouping), BusError> {
        match (self.endpoints.get(alias), self.grouped_durable.get(alias)) {
            (Some(Endpoint::Durable(store)), Some((grouping, _)))
                if matches!(grouping.mode(), Mode::Direct | Mode::Policy) =>
            {
                Ok((store, grouping))
            }
            _ => Err(BusError::Invalid(
                "expected a registered partitioned individual receiver",
            )),
        }
    }

    /// Register a batch subscription alongside an existing partitioned durable
    /// receiver. Both use the same store, domain and slot count. Pass the
    /// returned grouping to the batch worker with `batch_alias`.
    ///
    /// Routes, assembly options and coalescing remain application choices.
    /// Matching present groups in the same tenant share a slot. Different
    /// groups or tenants can also hash to the same slot and run serially.
    /// Missing groups and explicit exemptions retain their unsequenced batch behavior.
    pub fn batch_for<M: WireMessage>(
        &mut self,
        batch_alias: &str,
        individual_alias: &str,
    ) -> Result<Grouping, BusError> {
        let (store, individual) = self.individual_grouping(individual_alias)?;
        let batch = Grouping::new(
            individual.domain(),
            individual.slot_count() as usize,
            Mode::Batch,
        )?;
        self.partitioned_batch::<M>(batch_alias, store.clone(), batch.clone())?;
        Ok(batch)
    }

    /// Check an explicit pair of registrations before starting workers.
    /// Separate pools can use different schemas even with identical URLs.
    /// This assertion therefore requires one shared pool. Applications that
    /// establish schema identity themselves may still use [`Self::partitioned_batch`]
    /// with separate pools without requesting this assertion.
    pub fn assert_batch_execution_is_sequenced(
        &self,
        individual_alias: &str,
        batch_alias: &str,
    ) -> Result<(), BusError> {
        let (store, individual) = self.individual_grouping(individual_alias)?;
        let (Some(Endpoint::Durable(batch_store)), Some((batch, _))) = (
            self.endpoints.get(batch_alias),
            self.grouped_durable.get(batch_alias),
        ) else {
            return Err(BusError::Invalid(
                "expected a partitioned batch subscription",
            ));
        };
        if batch.mode() != Mode::Batch
            || individual.domain() != batch.domain()
            || individual.slot_count() != batch.slot_count()
            || !store.shares_pool(batch_store)
        {
            return Err(BusError::Invalid(
                "batch and individual execution require the same store pool and slot domain",
            ));
        }
        Ok(())
    }
}
