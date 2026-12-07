use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};

use raddle::wire::Envelope;
use raddle_messaging::MessageContext;
use tokio::sync::mpsc::{self, error::TrySendError};
use uuid::Uuid;

use super::{Error, Hub, Utf8Bytes, caller::Caller, publication};

const MAX_GROUPS_PER_CONNECTION: usize = 16;

/// A group membership operation or publication was refused.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum GroupError {
    /// Group names must contain 1–128 UTF-8 bytes and no control characters.
    #[error("invalid SignalR group name")]
    InvalidName,
    /// This operation needs an originating server-side SignalR connection.
    #[error("message has no calling SignalR connection")]
    NoCaller,
    /// The originating socket has disconnected.
    #[error("calling SignalR connection is closed")]
    Closed,
    /// A socket can join at most 16 distinct groups.
    #[error("calling SignalR connection has reached its group limit")]
    GroupLimit,
    /// The publication could not be represented on this hub.
    #[error(transparent)]
    Publication(#[from] Error),
}

/// Queue submissions for a group publication. Neither count confirms receipt.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct GroupPublication {
    /// Member sockets whose bounded queue accepted the publication.
    pub queued: usize,
    /// Member sockets skipped because their queue was full or closed.
    pub skipped: usize,
}

impl Hub {
    /// Queues the original envelope for current members of the named group on
    /// this hub and its clones, using this publisher's configured operation.
    /// The application selects the case-sensitive name. An empty or unknown
    /// audience queues to nobody. There is no broadcast fallback, client
    /// acknowledgment, or retry for a skipped member.
    pub fn publish_to_group(
        &self,
        group: &str,
        envelope: &Envelope,
    ) -> Result<GroupPublication, GroupError> {
        validate_name(group)?;
        let frame = publication(&self.source, &self.publication_operation, envelope)?;
        Ok(self.groups.publish(group, &frame))
    }
}

/// Enrolls the originating live socket in a group on its hub.
///
/// The handler must authorize membership and select the group using trusted
/// application policy. No client invocation or envelope enrolls a socket by
/// itself. Joining the same group again is a no-op.
pub fn add_caller_to_group(context: &MessageContext, group: &str) -> Result<(), GroupError> {
    validate_name(group)?;
    let caller = context.local_data::<Caller>().ok_or(GroupError::NoCaller)?;
    caller.membership.change(|groups| {
        if groups.len() == MAX_GROUPS_PER_CONNECTION && !groups.contains(group) {
            return Err(GroupError::GroupLimit);
        }
        groups.insert(group.to_owned());
        Ok(())
    })
}

/// Removes the originating socket from its group, without withdrawing frames
/// already queued. Removal of a group the live socket has not joined is a no-op.
pub fn remove_caller_from_group(context: &MessageContext, group: &str) -> Result<(), GroupError> {
    validate_name(group)?;
    let caller = context.local_data::<Caller>().ok_or(GroupError::NoCaller)?;
    caller.membership.change(|groups| {
        groups.remove(group);
        Ok(())
    })
}

pub(super) fn validate_name(group: &str) -> Result<(), GroupError> {
    if group.is_empty() || group.len() > 128 || group.chars().any(char::is_control) {
        return Err(GroupError::InvalidName);
    }
    Ok(())
}

#[derive(Clone, Default)]
pub(super) struct Groups {
    members: Arc<Mutex<HashMap<Uuid, Member>>>,
}

struct Member {
    frames: mpsc::Sender<Utf8Bytes>,
    operation: Arc<str>,
    groups: HashSet<String>,
}

impl Groups {
    pub(super) fn register(
        &self,
        frames: mpsc::Sender<Utf8Bytes>,
        operation: Arc<str>,
    ) -> Registration {
        let id = Uuid::new_v4();
        self.members
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(
                id,
                Member {
                    frames,
                    operation,
                    groups: HashSet::new(),
                },
            );
        Registration {
            membership: Membership {
                id,
                groups: self.clone(),
            },
        }
    }

    pub(super) fn contains(&self, id: Uuid) -> bool {
        self.members
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(&id)
    }

    pub(super) fn publication_target(
        &self,
        id: Uuid,
    ) -> Option<(mpsc::WeakSender<Utf8Bytes>, Arc<str>)> {
        self.members
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&id)
            .map(|member| (member.frames.downgrade(), member.operation.clone()))
    }

    pub(super) fn publish(&self, group: &str, frame: &Utf8Bytes) -> GroupPublication {
        let members = self.members.lock().unwrap_or_else(PoisonError::into_inner);
        let mut result = GroupPublication::default();
        for member in members
            .values()
            .filter(|entry| entry.groups.contains(group))
        {
            match member.frames.try_send(frame.clone()) {
                Ok(()) => result.queued += 1,
                Err(TrySendError::Full(_) | TrySendError::Closed(_)) => result.skipped += 1,
            }
        }
        result
    }
}

// Only the socket task owns the registration. Handler contexts may retain an
// identity, but cannot keep a disconnected member enrolled.
pub(super) struct Registration {
    membership: Membership,
}

impl Registration {
    pub(super) fn membership(&self) -> Membership {
        self.membership.clone()
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.membership
            .groups
            .members
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.membership.id);
    }
}

#[derive(Clone)]
pub(super) struct Membership {
    id: Uuid,
    groups: Groups,
}

impl Membership {
    pub(super) fn id(&self) -> Uuid {
        self.id
    }

    fn change(
        &self,
        change: impl FnOnce(&mut HashSet<String>) -> Result<(), GroupError>,
    ) -> Result<(), GroupError> {
        let mut members = self
            .groups
            .members
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let member = members.get_mut(&self.id).ok_or(GroupError::Closed)?;
        change(&mut member.groups)
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::mpsc;

    use super::{GroupError, GroupPublication, Groups, Utf8Bytes};

    #[test]
    fn dropping_socket_registration_removes_membership_even_with_a_retained_context() {
        let groups = Groups::default();
        let (frames, mut receiver) = mpsc::channel(1);
        let socket = groups.register(frames, "ReceiveMessage".into());
        let retained = socket.membership();
        assert_eq!(
            retained.change(|names| {
                names.insert("orders".into());
                Ok(())
            }),
            Ok(())
        );
        let frame = Utf8Bytes::from_static("fixture");
        assert_eq!(
            groups.publish("orders", &frame),
            GroupPublication {
                queued: 1,
                skipped: 0
            }
        );
        assert_eq!(receiver.try_recv(), Ok(frame.clone()));

        drop(socket);
        assert_eq!(retained.change(|_| Ok(())), Err(GroupError::Closed));
        assert_eq!(
            groups.publish("orders", &frame),
            GroupPublication::default()
        );
    }
}
