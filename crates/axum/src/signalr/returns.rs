use raddle::wire::WireMessage;
use raddle_messaging::{BusBuilder, BusError, MessageContext, QueueError, TrustedOrigin};

use super::{ConnectionSelector, Hub};

// Only trusted hub ingress can supply this continuation data. A decoded
// application selector or envelope header is not interchangeable with it.
#[derive(Clone, Copy)]
pub(super) struct InheritedConnection(pub(super) ConnectionSelector);

/// Audience selected by the application's registered publication policy.
#[non_exhaustive]
pub enum ReturnAudience {
    /// The live connection inherited from opt-in hub ingress.
    InheritedConnection,
    /// A named group selected by trusted application policy. This overrides
    /// an inherited connection for this publication.
    Group(String),
}

impl Hub {
    /// Registers the terminal handler for an ordinary bus publication route.
    ///
    /// Register the local queue and contract-to-endpoint route on `bus` as
    /// usual. For inherited delivery, mount the initial request with
    /// [`Self::router_with_returning_ingress`] on this hub or one of its clones.
    /// The application policy can explicitly select a group instead. An
    /// absent or closed inherited connection fails the publication rather
    /// than broadcasting. Success means queue submission, not receipt.
    pub fn register_return_publication<M: WireMessage>(
        &self,
        bus: &mut BusBuilder,
        endpoint: &str,
        audience: impl Fn(&M, &TrustedOrigin) -> ReturnAudience + Send + Sync + 'static,
    ) -> Result<(), BusError> {
        let hub = self.clone();
        bus.handle(endpoint, move |message: M, context: MessageContext| {
            let audience = audience(&message, context.origin());
            let hub = hub.clone();
            async move {
                match audience {
                    ReturnAudience::InheritedConnection => {
                        let inherited = context
                            .return_data::<InheritedConnection>()
                            .ok_or(QueueError::Handler)?;
                        hub.resolve_connection(inherited.0)
                            .and_then(|target| target.publish(context.envelope()))
                            .map_err(|_| QueueError::Handler)
                    }
                    ReturnAudience::Group(name) => {
                        let result = hub
                            .publish_to_group(&name, context.envelope())
                            .map_err(|_| QueueError::Handler)?;
                        if result.skipped == 0 {
                            Ok(())
                        } else {
                            Err(QueueError::Handler)
                        }
                    }
                }
            }
        })
    }
}
