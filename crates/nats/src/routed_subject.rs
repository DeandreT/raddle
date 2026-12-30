use std::marker::PhantomData;

use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};

use crate::{Error, JetStream, PublishOptions, config, jetstream::publication_error};

/// A confirmed JetStream transport for a single typed dynamic subject route.
pub struct SubjectPublisher<M, F> {
    broker: JetStream,
    alias: String,
    prefix: String,
    resolve: F,
    message: PhantomData<fn() -> M>,
}

impl JetStream {
    /// Binds an application alias to a typed per-message subject resolver.
    ///
    /// The returned subject must be a concrete descendant of the configured
    /// prefix. It cannot select another broker or route alias. The application
    /// should derive its subject from stable business fields so a retry of the
    /// same envelope resolves to the same destination.
    pub fn routed_subject<M, F>(
        &self,
        alias: &str,
        prefix: &str,
        resolve: F,
    ) -> Result<SubjectPublisher<M, F>, Error>
    where
        M: WireMessage,
        F: Fn(&M) -> String + Send + Sync,
    {
        config::name(alias)?;
        config::validate_subject(prefix, false)?;
        if prefix.len() > 1022 {
            return Err(Error::Invalid("subject prefix"));
        }
        Ok(SubjectPublisher {
            broker: self.clone(),
            alias: alias.into(),
            prefix: format!("{prefix}."),
            resolve,
            message: PhantomData,
        })
    }
}

impl<M, F> Transport for SubjectPublisher<M, F>
where
    M: WireMessage,
    F: Fn(&M) -> String + Send + Sync,
{
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        if destination != self.alias {
            return Err(TransportError::Rejected);
        }
        let message = envelope
            .decode::<M>()
            .map_err(|_| TransportError::Rejected)?;
        let subject = (self.resolve)(&message);
        if !subject.starts_with(&self.prefix) {
            return Err(TransportError::Rejected);
        }
        self.broker
            .send_subject(&subject, envelope, PublishOptions::default())
            .await
            .map(|_| ())
            .map_err(publication_error)
    }
}
