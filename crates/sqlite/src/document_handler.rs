use std::{ops::ControlFlow, sync::Arc};

use raddle::wire::{Codecs, WireMessage};
use serde::de::DeserializeOwned;

use crate::{Documents, Error, FailureDisposition, HandlerFuture, Scope, Worker};

/// How [`Worker::handle_document`] treats absence in the claimed tenant.
pub enum DocumentLoad<T> {
    /// Complete the delivery without calling either callback if absent.
    Required(Arc<Documents<T>>),
    /// Call both stages with `None` if absent, unless `before` stops processing.
    Optional(Arc<Documents<T>>),
}

impl Worker {
    /// Load one document after typed decoding in the worker's execution transaction.
    ///
    /// `identity` selects only the document ID. The worker supplies the store and
    /// the claim supplies the tenant. `before` can inspect or change the loaded
    /// value, or return `ControlFlow::Break(())` to complete without business work.
    /// The handler receives that same value. Changes require explicit persistence
    /// through [`Documents::apply`]; handler errors roll back the entire scope.
    pub fn handle_document<M, T>(
        &mut self,
        subscription: &str,
        codecs: Codecs,
        load: DocumentLoad<T>,
        identity: impl Fn(&M) -> &str + Send + Sync + 'static,
        before: impl Fn(&M, Option<&mut T>) -> ControlFlow<()> + Send + Sync + 'static,
        handler: impl for<'s> Fn(M, Option<T>, &'s mut Scope<'static>) -> HandlerFuture<'s>
        + Send
        + Sync
        + 'static,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        T: DeserializeOwned + Send + 'static,
    {
        let registration = Arc::new((load, identity, before, handler));
        self.handle::<M, _>(subscription, codecs, move |message, scope| {
            let registration = Arc::clone(&registration);
            Box::pin(async move {
                let (load, identity, before, handler) = &*registration;
                let tenant = scope.tenant().ok_or(FailureDisposition::Reject)?.to_owned();
                let id = identity(&message);
                let result = match load {
                    DocumentLoad::Required(docs) => {
                        docs.require(scope, &tenant, id).await.map(Some)
                    }
                    DocumentLoad::Optional(docs) => docs.load(scope, &tenant, id).await,
                };
                let mut document = match result {
                    Ok(value) => value,
                    Err(Error::MissingDocument) => return Ok(()),
                    Err(Error::Invalid(_)) => return Err(FailureDisposition::Reject),
                    Err(_) => return Err(FailureDisposition::Retry),
                };
                if before(&message, document.as_mut()).is_break() {
                    return Ok(());
                }
                handler(message, document, scope).await
            })
        })
    }
}
