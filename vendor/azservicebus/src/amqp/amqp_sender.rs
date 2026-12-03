use fe2o3_amqp::link::DetachError;
use fe2o3_amqp_management::error::Error as ManagementError;
use fe2o3_amqp_types::messaging::Outcome;
use fe2o3_amqp_types::primitives::Array;
use std::sync::Arc;
use std::time::Duration as StdDuration;
use tokio::sync::{mpsc, Mutex};
use url::Url;

use crate::authorization::service_bus_claim;
use crate::core::RecoverableTransport;
use crate::primitives::error::RetryError;
use crate::sealed::Sealed;
use crate::sender::MINIMUM_BATCH_SIZE_LIMIT;
use crate::{
    core::TransportSender,
    primitives::service_bus_retry_policy::{run_operation, ServiceBusRetryPolicy},
    CreateMessageBatchOptions, ServiceBusMessage,
};

use super::amqp_cbs_link;
use super::amqp_connection_scope::AmqpConnectionScope;
use super::amqp_management_link::AmqpManagementLink;
use super::amqp_message_batch::AmqpMessageBatch;
use super::amqp_message_converter::{build_amqp_batch_from_messages, BatchEnvelopeState};
use super::amqp_request_message::cancel_scheduled_message::CancelScheduledMessageRequest;
use super::amqp_request_message::schedule_message::ScheduleMessageRequest;
use super::error::{
    AmqpRequestResponseError, AmqpSendError, RecoverSenderError, RequestedSizeOutOfRange,
};
use super::{
    amqp_message_converter::{
        batch_service_bus_messages_as_amqp_message, BatchEnvelope, SendableEnvelope,
    },
    error::NotAcceptedError,
};

/// An AMQP implementation for Service Bus message sender.
#[derive(Debug)]
pub struct AmqpSender {
    pub(crate) id: u32,
    pub(crate) service_endpoint: Arc<Url>,
    pub(crate) entity_path: String,
    pub(crate) identifier_str: String,
    pub(crate) retry_policy: Box<dyn ServiceBusRetryPolicy>,
    pub(crate) sender: fe2o3_amqp::Sender,
    pub(crate) sender_session: u32,
    pub(crate) management_link: Option<AmqpManagementLink>,
    pub(crate) schedule_recovery_pending: bool,
    pub(crate) cbs_command_sender: mpsc::Sender<amqp_cbs_link::Command>,

    // This is ONLY used for recovery
    pub(crate) connection_scope: Arc<Mutex<AmqpConnectionScope>>,
}

impl RecoverableTransport for AmqpSender {
    type RecoverError = RecoverSenderError;

    async fn recover(&mut self) -> Result<(), Self::RecoverError> {
        self.recover_links(true).await
    }
}

impl AmqpSender {
    async fn recover_links(&mut self, recover_sender: bool) -> Result<(), RecoverSenderError> {
        let mut connection_scope = self.connection_scope.lock().await;
        connection_scope.recover().await?;

        if recover_sender || self.sender_session != connection_scope.session.identifier {
            let endpoint = format!("{}/{}", self.service_endpoint, self.entity_path);
            let resource = endpoint.clone();
            connection_scope
                .request_refreshable_authorization_using_cbs(
                    self.id,
                    endpoint,
                    resource,
                    vec![service_bus_claim::SEND.to_string()],
                )
                .await?;
            self.sender
                .detach_then_resume_on_session(&connection_scope.session.handle)
                .await?;
            self.sender_session = connection_scope.session.identifier;
            self.cbs_command_sender = connection_scope.cbs_link.command_sender().clone();
        }
        if let Some(previous) = self.management_link.take() {
            // Retire the surviving half of a failed management link before
            // allocating new link handles. The failed half may already be closed.
            let _ = previous.close().await;
        }
        self.management_link = Some(
            connection_scope
                .open_management_link(
                    &self.service_endpoint,
                    &self.entity_path,
                    &self.identifier_str,
                )
                .await?,
        );
        self.schedule_recovery_pending = false;
        Ok(())
    }

    async fn prepare_schedule_management(&mut self) -> Result<(), azure_core::Error> {
        if self.schedule_recovery_pending || self.management_link.is_none() {
            self.recover_links(false)
                .await
                .map_err(RetryError::Operation)?;
        }
        Ok(())
    }

    async fn send_batch_envelope(
        &mut self,
        batch: &mut BatchEnvelope,
    ) -> Result<(), AmqpSendError> {
        send_batch_envelope(&mut self.sender, batch).await
    }

    async fn schedule_message_inner(
        &mut self,
        request: &mut ScheduleMessageRequest, // Use a reference to avoid repeated serialization
        try_timeout: StdDuration,
    ) -> Result<Vec<i64>, AmqpRequestResponseError> {
        let server_timeout = try_timeout.as_millis() as u32;
        request.set_server_timeout(Some(server_timeout));

        let link = self.management_link.as_mut().ok_or_else(|| {
            ManagementError::Send(fe2o3_amqp::link::LinkStateError::IllegalSessionState.into())
        })?;
        let response = link.call(request).await?;
        Ok(response.into_sequence_numbers())
    }

    async fn cancel_scheduled_messages_inner(
        &mut self,
        request: &mut CancelScheduledMessageRequest,
        try_timeout: &StdDuration,
    ) -> Result<(), AmqpRequestResponseError> {
        let server_timeout = try_timeout.as_millis() as u32;
        request.set_server_timeout(Some(server_timeout));

        let link = self.management_link.as_mut().ok_or_else(|| {
            ManagementError::Send(fe2o3_amqp::link::LinkStateError::IllegalSessionState.into())
        })?;
        let _response = link.call(request).await?;
        Ok(())
    }
}

impl Sealed for AmqpSender {}

async fn send_batch_envelope(
    sender: &mut fe2o3_amqp::Sender,
    batch: &mut BatchEnvelope,
) -> Result<(), AmqpSendError> {
    let outcome = loop {
        match &mut batch.state {
            BatchEnvelopeState::NotSent => match &mut batch.sendable {
                SendableEnvelope::Single(sendable) => {
                    let fut = sender.send_batchable_ref(sendable).await?;
                    batch.state = BatchEnvelopeState::Sent(fut);
                }
                SendableEnvelope::Batch(sendable) => {
                    let fut = sender.send_batchable_ref(sendable).await?;
                    batch.state = BatchEnvelopeState::Sent(fut);
                }
            },
            BatchEnvelopeState::Sent(fut) => {
                let outcome = fut.await;
                // A completed delivery future must never be polled again. A
                // refusal needs a fresh transfer; a cancelled pending wait
                // never reaches this assignment and retains its original.
                batch.state = BatchEnvelopeState::NotSent;
                break outcome?;
            }
            BatchEnvelopeState::Accepted => return Ok(()),
        }
    };
    match outcome {
        Outcome::Accepted(_) => {
            batch.state = BatchEnvelopeState::Accepted;
            Ok(())
        }
        Outcome::Rejected(rejected) => Err(NotAcceptedError::Rejected(rejected).into()),
        Outcome::Released(released) => Err(NotAcceptedError::Released(released).into()),
        Outcome::Modified(modified) => Err(NotAcceptedError::Modified(modified).into()),
        #[cfg(feature = "transaction")]
        Outcome::Declared(_) => unreachable!("Declared is not expected outside txn-control links"),
    }
}

#[cfg(test)]
mod tests;

impl TransportSender for AmqpSender {
    type SendError = RetryError<AmqpSendError>;
    type ScheduleError = azure_core::Error;
    type CloseError = DetachError;
    type MessageBatch = AmqpMessageBatch;
    type CreateMessageBatchError = RequestedSizeOutOfRange;

    fn entity_path(&self) -> &str {
        &self.entity_path
    }

    fn identifier(&self) -> &str {
        &self.identifier_str
    }

    /// Creates a size-constraint batch to which [`ServiceBusMessage`] may be added using
    /// a try-based pattern.  If a message would exceed the maximum allowable size of the batch, the
    /// batch will not allow adding the message and returns an error.
    ///
    /// Because messages that would violate the size constraint cannot be added, publishing a batch
    /// will not trigger an exception when attempting to send the message to the Queue/Topic.
    fn create_message_batch(
        &self,
        options: CreateMessageBatchOptions,
    ) -> Result<Self::MessageBatch, Self::CreateMessageBatchError> {
        let link_max_message_size = self.sender.max_message_size().unwrap_or(u64::MAX);
        let max_size_in_bytes = match options.max_size_in_bytes {
            Some(max_size_in_bytes) => {
                if max_size_in_bytes < MINIMUM_BATCH_SIZE_LIMIT
                    || max_size_in_bytes > link_max_message_size
                {
                    return Err(RequestedSizeOutOfRange {});
                }

                max_size_in_bytes
            }
            // If this field is zero or unset, there is no maximum size imposed by the link endpoint.
            None => link_max_message_size,
        };
        Ok(AmqpMessageBatch::new(max_size_in_bytes))
    }

    /// Sends a list of messages to the associated Service Bus entity using a batched approach. If
    /// the size of the messages exceed the maximum size of a single batch, an error will be
    /// returned and the send will fail. In order to ensure that the messages being sent will fit
    /// in a batch, use [`send_batch`] instead.
    async fn send(
        &mut self,
        messages: impl ExactSizeIterator<Item = ServiceBusMessage> + Send,
    ) -> Result<(), Self::SendError> {
        let batch = batch_service_bus_messages_as_amqp_message(messages, false);
        let mut try_timeout = self.retry_policy.calculate_try_timeout(0);

        match batch {
            Some(mut envelope) => {
                let result = run_operation! {
                    {&self.retry_policy},
                    AmqpSendError,
                    try_timeout,
                    self.send_batch_envelope(&mut envelope),
                    self.recover()
                };
                // TODO: Somehow directly returning the result will lead to an error in the macro
                #[allow(clippy::let_and_return)]
                result
            }
            None => Ok(()),
        }
    }

    /// Sends [`ServiceBusMessageBatch`] to the associated Queue/Topic.
    async fn send_batch(
        &mut self,
        message_batch: Self::MessageBatch,
    ) -> Result<(), Self::SendError> {
        let batch = build_amqp_batch_from_messages(message_batch.messages.into_iter(), false);
        let mut try_timeout = self.retry_policy.calculate_try_timeout(0);

        match batch {
            Some(mut envelope) => {
                let result = run_operation! {
                    {&self.retry_policy},
                    AmqpSendError,
                    try_timeout,
                    self.send_batch_envelope(&mut envelope),
                    self.recover()
                };
                #[allow(clippy::let_and_return)]
                result
            }
            None => Ok(()),
        }
    }

    async fn schedule_messages(
        &mut self,
        messages: impl Iterator<Item = ServiceBusMessage> + Send,
    ) -> Result<Vec<i64>, Self::ScheduleError> {
        use super::scheduled_message::ScheduledBatchEnvelope;
        use fe2o3_amqp::link::{RecvError, SendError};

        let encoded_messages = messages
            .map(|m| m.amqp_message)
            .map(ScheduledBatchEnvelope::try_from_amqp_message)
            .map(|result| result.map(|opt| opt.map(|m| m.into_ordered_map())))
            .collect::<Result<Option<Vec<_>>, _>>()
            .map_err(|_| ManagementError::Send(SendError::MessageEncodeError))
            .map_err(AmqpRequestResponseError::RequestResponse)
            .map_err(RetryError::Operation)?;

        match encoded_messages {
            Some(messages) => {
                let try_timeout = self.retry_policy.calculate_try_timeout(0);
                crate::util::time::timeout(try_timeout, async {
                    self.prepare_schedule_management().await?;
                    let associated_link_name = self.sender.name().to_string();
                    let mut request =
                        ScheduleMessageRequest::new(messages, Some(associated_link_name));
                    // A cancelled wait can leave a live link with a late reply.
                    // Keep using correlation on that link. Repair a link-state
                    // failure only for the next explicit request.
                    let result = self.schedule_message_inner(&mut request, try_timeout).await;
                    self.schedule_recovery_pending = matches!(
                        result,
                        Err(AmqpRequestResponseError::RequestResponse(
                            ManagementError::Send(SendError::LinkStateError(_))
                                | ManagementError::Recv(RecvError::LinkStateError(_))
                                | ManagementError::Disposition(_)
                        ))
                    );
                    result.map_err(|error| RetryError::Operation(error).into())
                })
                .await
                .map_err(AmqpRequestResponseError::from)
                .map_err(RetryError::Operation)?
            }
            None => Ok(vec![]),
        }
    }

    async fn cancel_scheduled_messages(
        &mut self,
        sequence_numbers: Vec<i64>,
    ) -> Result<(), Self::ScheduleError> {
        if sequence_numbers.is_empty() {
            return Ok(());
        }

        let mut try_timeout = self.retry_policy.calculate_try_timeout(0);
        crate::util::time::timeout(try_timeout, self.prepare_schedule_management())
            .await
            .map_err(AmqpRequestResponseError::from)
            .map_err(RetryError::Operation)??;
        let mut request = CancelScheduledMessageRequest::new(
            Array(sequence_numbers),
            Some(self.sender.name().to_string()),
        );

        async {
            run_operation!(
                { &self.retry_policy },
                AmqpRequestResponseError,
                try_timeout,
                self.cancel_scheduled_messages_inner(&mut request, &try_timeout),
                self.recover()
            )
        }
        .await
        .map_err(Into::into)
    }

    /// Closes the connection to the transport producer instance.
    async fn close(self) -> Result<(), Self::CloseError> {
        // An error would mean that the AmqpCbsLink event loop has stopped
        let _ = self
            .cbs_command_sender
            .send(amqp_cbs_link::Command::RemoveAuthorizationRefresher(
                self.id,
            ))
            .await;
        self.sender.close().await?;
        if let Some(link) = self.management_link {
            link.close().await?;
        }
        Ok(())
    }
}
