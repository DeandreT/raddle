use raddle::SubscriptionName;
use sha2::{Digest, Sha256};

use super::Error;

/// Operator-safe information returned by a failing native inbox handler.
pub struct Diagnostic {
    pub(crate) category: SubscriptionName,
    pub(crate) message: Option<String>,
    fingerprint: [u8; 32],
}

impl Diagnostic {
    /// Derives a stable grouping key from the category and site. Diagnostic
    /// text is stored as supplied; only include text safe to show operators.
    pub fn new(
        category: SubscriptionName,
        site: SubscriptionName,
        message: Option<String>,
    ) -> Result<Self, Error> {
        if message.as_ref().is_some_and(|text| text.len() > 2048) {
            return Err(Error::Invalid("native diagnostic message is too long"));
        }
        let mut digest = Sha256::new();
        digest.update(b"raddle-mysql-failure-v1\0");
        digest.update(category.as_str());
        digest.update([0]);
        digest.update(site.as_str());
        Ok(Self {
            category,
            message,
            fingerprint: digest.finalize().into(),
        })
    }

    /// The persisted digest, independent of the message text.
    pub fn fingerprint(&self) -> [u8; 32] {
        self.fingerprint
    }
}

impl std::fmt::Debug for Diagnostic {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Diagnostic")
            .field("category", &self.category)
            .finish_non_exhaustive()
    }
}

/// A native failure group, with the strongest available persisted identity.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum FailureGroup {
    /// Stable digest of the application error category and site.
    Fingerprint([u8; 32]),
    /// Legacy rows with an application category but no fingerprint.
    Category(String),
    /// Older native rows that stored only the fixed terminal code.
    Code(String),
}

/// Case-sensitive literal diagnostic-message matching.
#[derive(Clone, Debug)]
pub enum DiagnosticText {
    /// Compares the entire stored message.
    Exact(String),
    /// Searches for a literal substring, without wildcard expansion.
    Contains(String),
}
