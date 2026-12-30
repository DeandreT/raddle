//! Offline reconciliation of declared event-model examples with Rust specifications.

use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};

use raddle::SubscriptionName;
use serde::Serialize;

#[cfg(feature = "event-model-monitor")]
pub mod monitor;
pub mod runtime;
pub mod scaffold;

/// A model slice and the exact specification IDs it requires.
#[derive(Debug, Serialize)]
pub struct Slice<'a> {
    /// Stable, fully qualified slice ID.
    pub id: &'a str,
    /// Expected specification IDs; each ID is unique across the model.
    pub specifications: &'a [&'a str],
}

/// One specification's declared event-model identity.
#[derive(Debug, Serialize)]
pub struct Binding<'a> {
    /// Stable specification ID, independent of Rust test functions or file paths.
    pub specification: &'a str,
    /// Exact slice ID the specification covers.
    pub slice: &'a str,
}

/// Machine-readable reconciliation issue.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(tag = "code", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Issue<'a> {
    /// A model declaration uses an invalid slice ID.
    InvalidSlice {
        /// Rejected slice ID.
        slice: &'a str,
    },
    /// A declaration or binding uses an invalid specification ID.
    InvalidSpecification {
        /// Rejected specification ID.
        specification: &'a str,
    },
    /// Multiple model declarations share a slice ID.
    DuplicateSlice {
        /// Ambiguous slice ID.
        slice: &'a str,
    },
    /// The model repeats a specification ID.
    DuplicateModelSpecification {
        /// Ambiguous specification ID.
        specification: &'a str,
    },
    /// The manifest repeats a specification ID.
    DuplicateBinding {
        /// Ambiguous specification ID.
        specification: &'a str,
    },
    /// A binding targets a slice the model does not declare.
    UnknownSlice {
        /// Bound specification ID.
        specification: &'a str,
        /// Unresolved target slice ID.
        slice: &'a str,
    },
    /// The model requires a specification that the manifest omits.
    MissingBinding {
        /// Required specification ID.
        specification: &'a str,
        /// Declaring slice ID.
        slice: &'a str,
    },
    /// The manifest contains a specification the model does not declare.
    UnlistedSpecification {
        /// Unresolved specification ID.
        specification: &'a str,
    },
    /// The two declarations disagree about which slice a specification covers.
    WrongSlice {
        /// Spec ID present in both declarations.
        specification: &'a str,
        /// Model's expected slice ID.
        expected: &'a str,
        /// Manifest's declared slice ID.
        actual: &'a str,
    },
}

/// Compares an application's spec manifest with its model. The IDs use the
/// native subscription-name grammar and are compared exactly. The result is
/// sorted and deduplicated so input order cannot change the report. No tests or
/// providers are started; callers can use an empty report as a build/test gate.
pub fn reconcile<'a>(slices: &[Slice<'a>], bindings: &[Binding<'a>]) -> Vec<Issue<'a>> {
    reconcile_with(slices, bindings, |_, _| {})
}

fn reconcile_with<'a>(
    slices: &[Slice<'a>],
    bindings: &[Binding<'a>],
    mut linked: impl FnMut(&'a str, &'a str),
) -> Vec<Issue<'a>> {
    let mut issues = BTreeSet::new();
    let mut slice_ids = BTreeSet::new();
    let mut expected = BTreeMap::new();
    for slice in slices {
        if SubscriptionName::try_new(slice.id).is_err() {
            issues.insert(Issue::InvalidSlice { slice: slice.id });
            continue;
        }
        if !slice_ids.insert(slice.id) {
            issues.insert(Issue::DuplicateSlice { slice: slice.id });
        }
        for &specification in slice.specifications {
            if SubscriptionName::try_new(specification).is_err() {
                issues.insert(Issue::InvalidSpecification { specification });
                continue;
            }
            match expected.entry(specification) {
                Entry::Vacant(entry) => {
                    entry.insert(Some(slice.id));
                }
                Entry::Occupied(mut entry) => {
                    entry.insert(None);
                    issues.insert(Issue::DuplicateModelSpecification { specification });
                }
            }
        }
    }

    let mut actual = BTreeMap::new();
    for binding in bindings {
        let Binding {
            specification,
            slice,
        } = *binding;
        if SubscriptionName::try_new(specification).is_err() {
            issues.insert(Issue::InvalidSpecification { specification });
            continue;
        }
        match actual.entry(specification) {
            Entry::Vacant(entry) => {
                entry.insert(Some(slice));
            }
            Entry::Occupied(mut entry) => {
                entry.insert(None);
                issues.insert(Issue::DuplicateBinding { specification });
            }
        }
        if !slice_ids.contains(slice) {
            issues.insert(Issue::UnknownSlice {
                specification,
                slice,
            });
        }
    }

    for (specification, slice) in expected {
        match (slice, actual.remove(specification)) {
            (Some(slice), None) => {
                issues.insert(Issue::MissingBinding {
                    specification,
                    slice,
                });
            }
            (Some(expected), Some(Some(actual))) => {
                if expected != actual {
                    issues.insert(Issue::WrongSlice {
                        specification,
                        expected,
                        actual,
                    });
                } else if !issues.contains(&Issue::DuplicateSlice { slice: expected }) {
                    linked(expected, specification);
                }
            }
            _ => {}
        }
    }
    for specification in actual.into_keys() {
        issues.insert(Issue::UnlistedSpecification { specification });
    }
    issues.into_iter().collect()
}
