//! The generated code compiles, and existing user files are left alone.
#![cfg(feature = "event-model")]
#![allow(clippy::unwrap_used)]

use std::fs;
use std::process::Command;

use raddle_testkit::event_model::Slice;
use raddle_testkit::event_model::scaffold::{Declaration, Shape, Status, Trigger, write_missing};

#[test]
fn declared_slices_write_compilable_placeholders_without_overwriting_source() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let model = [
        ("orders.place", Shape::Command(Some(Trigger::Message))),
        ("orders.find", Shape::Query(Some(Trigger::Http))),
        (
            "orders.complete",
            Shape::Automation(&["orders.paid", "orders.packed"]),
        ),
        ("orders.state", Shape::Aggregate(&["orders.placed"])),
        ("orders.unknown", Shape::Query(None)),
        ("orders.incomplete", Shape::Aggregate(&[])),
        ("orders.registered", Shape::Command(Some(Trigger::Message))),
        ("orders.already-there", Shape::Aggregate(&["orders.placed"])),
        ("orders.duplicate", Shape::Command(Some(Trigger::Message))),
        ("orders.duplicate", Shape::Aggregate(&["orders.placed"])),
        ("../outside", Shape::Query(Some(Trigger::Http))),
    ];
    let slices = model
        .iter()
        .map(|(id, _)| Slice {
            id,
            specifications: &[],
        })
        .collect::<Vec<_>>();
    let declarations = slices
        .iter()
        .zip(model)
        .map(|(slice, (_, shape))| Declaration { slice, shape })
        .collect::<Vec<_>>();
    let touched = root.join("slice-orders.already-there.rs");
    let original = b"// existing implementation\r\nfn author_owned() {}\r\n";
    fs::write(&touched, original).unwrap();
    let report = write_missing(root, &declarations, &["orders.registered"]).unwrap();
    let statuses = serde_json::to_value(&report).unwrap();
    let entries = statuses.as_array().unwrap();
    let code = |id: &str| {
        entries.iter().find(|entry| entry["slice"] == id).unwrap()["code"]
            .as_str()
            .unwrap()
    };
    assert_eq!(code("orders.registered"), "implemented");
    assert_eq!(code("orders.already-there"), "exists");
    assert_eq!(code("orders.unknown"), "unknown_trigger");
    assert_eq!(code("orders.incomplete"), "missing_events");
    assert_eq!(code("orders.duplicate"), "duplicate_slice");
    assert_eq!(code("../outside"), "invalid_identity");
    assert_eq!(fs::read(&touched).unwrap(), original);
    assert_eq!(fs::read_dir(root).unwrap().count(), 5);

    let expected = [
        ("place", "AggregateId"),
        ("find", "DocumentId"),
        ("complete", "pub enum Event"),
        ("state", "pub fn apply"),
    ];
    for (slice, shape) in expected {
        assert_eq!(code(&format!("orders.{slice}")), "written");
        let source = fs::read_to_string(root.join(format!("slice-orders.{slice}.rs"))).unwrap();
        assert!(source.contains(shape));
        assert!(source.contains("Err(Unimplemented)"));
    }
    let automation = root.join("slice-orders.complete.rs");
    let contents = fs::read_to_string(&automation).unwrap();
    assert!(contents.contains("`orders.paid`") && contents.contains("`orders.packed`"));
    assert_eq!(contents.matches("pub fn handle").count(), 1);

    let mut compile = Command::new("rustc");
    let executable = format!("scaffold_fixture{}", std::env::consts::EXE_SUFFIX);
    compile
        .args(["--edition=2024", "--test", "-o"])
        .arg(&executable);
    compile.current_dir(root);
    fs::write(
        root.join("scaffold_fixture.rs"),
        r#"
#![allow(dead_code)]
#[path = "slice-orders.place.rs"]
mod command;
#[path = "slice-orders.find.rs"]
mod query;
#[path = "slice-orders.complete.rs"]
mod automation;
#[path = "slice-orders.state.rs"]
mod aggregate;

#[test]
fn skeletons_never_report_success() {
    assert_eq!(command::SLICE_ID, "orders.place");
    assert!(command::handle(command::Command { id: command::AggregateId([0; 16]) }).is_err());
    assert!(query::query(query::DocumentId([0; 16])).is_err());
    assert!(automation::handle(automation::Event::Event0).is_err());
    assert!(automation::handle(automation::Event::Event1).is_err());
    let mut state = aggregate::Aggregate { id: aggregate::AggregateId([0; 16]) };
    assert!(state.apply(aggregate::Event::Event0).is_err());
}
"#,
    )
    .unwrap();
    let output = compile.arg("scaffold_fixture.rs").output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let run = Command::new(root.join(executable)).output().unwrap();
    assert!(
        run.status.success(),
        "{}",
        String::from_utf8_lossy(&run.stdout)
    );

    let amended = format!("{contents}\n// user edit\n");
    fs::write(&automation, &amended).unwrap();
    let repeated = write_missing(root, &declarations, &["orders.registered"]).unwrap();
    assert_eq!(
        repeated
            .iter()
            .filter(|notice| matches!(notice.status, Status::Exists { .. }))
            .count(),
        5
    );
    assert_eq!(fs::read_to_string(automation).unwrap(), amended);
    assert_eq!(fs::read(touched).unwrap(), original);
}
