//! Public reconciliation API and stable structured reports for native specifications.
#![cfg(feature = "event-model")]
#![allow(clippy::unwrap_used)]

use raddle_testkit::event_model::{Binding, Issue, Slice, reconcile};

#[test]
fn explicit_manifest_tracks_exact_model_slice_coverage() {
    let mut slices = [
        Slice {
            id: "shipping.reserve",
            specifications: &["reserve.valid", "reserve.refuse"],
        },
        Slice {
            id: "shipping.ship",
            specifications: &["ship.valid"],
        },
    ];
    let mut bindings = [
        Binding {
            specification: "reserve.valid",
            slice: "shipping.reserve",
        },
        Binding {
            specification: "reserve.refuse",
            slice: "shipping.reserve",
        },
        Binding {
            specification: "ship.valid",
            slice: "shipping.ship",
        },
    ];
    assert!(reconcile(&slices, &bindings).is_empty());

    slices[0].specifications = &["reserve.valid", "reserve.refuse", "reserve.when-empty"];
    bindings[2].slice = "shipping.reserve";
    let issues = reconcile(&slices, &bindings);
    assert_eq!(
        serde_json::to_value(&issues).unwrap(),
        serde_json::json!([
            {"code": "missing_binding", "specification": "reserve.when-empty", "slice": "shipping.reserve"},
            {"code": "wrong_slice", "specification": "ship.valid", "expected": "shipping.ship", "actual": "shipping.reserve"}
        ])
    );
    bindings.reverse();
    slices.reverse();
    assert_eq!(reconcile(&slices, &bindings), issues);
}

#[test]
fn ambiguous_and_unresolved_identities_do_not_resolve_by_order_or_short_name() {
    let slices = [
        Slice {
            id: "sales.create",
            specifications: &["create.valid"],
        },
        Slice {
            id: "sales.amend",
            specifications: &["create.valid", "amend.valid", "bad name"],
        },
        Slice {
            id: "sales.amend",
            specifications: &[],
        },
    ];
    let bindings = [
        Binding {
            specification: "create.valid",
            slice: "sales.create",
        },
        Binding {
            specification: "amend.valid",
            slice: "sales.amend",
        },
        Binding {
            specification: "amend.valid",
            slice: "amend",
        },
        Binding {
            specification: "orphan.specification",
            slice: "sales.create",
        },
    ];
    assert_eq!(
        reconcile(&slices, &bindings),
        vec![
            Issue::InvalidSpecification {
                specification: "bad name"
            },
            Issue::DuplicateSlice {
                slice: "sales.amend"
            },
            Issue::DuplicateModelSpecification {
                specification: "create.valid"
            },
            Issue::DuplicateBinding {
                specification: "amend.valid"
            },
            Issue::UnknownSlice {
                specification: "amend.valid",
                slice: "amend"
            },
            Issue::UnlistedSpecification {
                specification: "orphan.specification"
            },
        ]
    );
}
