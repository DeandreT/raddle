use std::any::TypeId;
use std::error::Error;
use std::marker::PhantomData;

use raddle_policies::ExceptionNode;
use raddle_postgres::Error as RegistrationError;

type Matches = fn(&(dyn Error + 'static)) -> bool;

/// Startup-only public identifiers for a handler error and its source chain.
/// Choose stable, non-sensitive labels. No error messages, debug output or Rust
/// type paths are inferred. An unmapped cause is reported as `redacted`.
pub struct FaultLabels<E> {
    labels: Vec<(TypeId, Matches, &'static str)>,
    handler: PhantomData<fn(E)>,
}

impl<E: Error + 'static> FaultLabels<E> {
    /// Names the concrete error returned by the registered handler.
    pub fn new(label: &'static str) -> Result<Self, RegistrationError> {
        Self::unlabeled().with_cause::<E>(label)
    }

    /// Names another concrete error in the source chain. Labels must be
    /// distinct ASCII identifiers of up to 128 bytes, allowing `.`, `_` and `-`.
    pub fn with_cause<C: Error + 'static>(
        mut self,
        label: &'static str,
    ) -> Result<Self, RegistrationError> {
        if label.is_empty()
            || label.len() > 128
            || label == "redacted"
            || !label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
            || self
                .labels
                .iter()
                .any(|(id, _, existing)| *id == TypeId::of::<C>() || *existing == label)
        {
            return Err(RegistrationError::Invalid(
                "invalid or duplicate fault label",
            ));
        }
        self.labels
            .push((TypeId::of::<C>(), |error| error.is::<C>(), label));
        Ok(self)
    }

    pub(crate) fn unlabeled() -> Self {
        Self {
            labels: Vec::new(),
            handler: PhantomData,
        }
    }

    pub(crate) fn capture(&self, error: &(dyn Error + 'static)) -> ExceptionNode {
        if self.labels.is_empty() {
            return ExceptionNode {
                summary: "handler failed".into(),
                cause: None,
            };
        }
        ExceptionNode::capture(error, &|node| {
            self.labels
                .iter()
                .find_map(|(_, matches, label)| matches(node).then_some(*label))
                .unwrap_or("redacted")
                .into()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct Cycle;

    impl std::fmt::Display for Cycle {
        fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            unreachable!("fault capture must not format errors")
        }
    }

    impl Error for Cycle {
        fn source(&self) -> Option<&(dyn Error + 'static)> {
            Some(self)
        }
    }

    #[test]
    fn labels_are_unambiguous_and_source_cycles_are_bounded() -> Result<(), RegistrationError> {
        for bad in ["", "token=private", "redacted", "two words"] {
            assert!(FaultLabels::<Cycle>::new(bad).is_err());
        }
        assert!(
            FaultLabels::<Cycle>::new("Cycle")?
                .with_cause::<Cycle>("Again")
                .is_err()
        );
        assert!(
            FaultLabels::<Cycle>::new("Cycle")?
                .with_cause::<std::io::Error>("Cycle")
                .is_err()
        );
        let graph = FaultLabels::<Cycle>::new("Cycle")?.capture(&Cycle);
        let mut next = Some(&graph);
        for _ in 0..10 {
            assert_eq!(next.map(|n| n.summary.as_str()), Some("Cycle"));
            next = next.and_then(|n| n.cause.as_deref());
        }
        assert!(next.is_none());
        Ok(())
    }
}
