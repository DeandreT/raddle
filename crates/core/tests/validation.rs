//! One normal typed invocation exercises Validator and declarative rule enrollment.
#![allow(clippy::unwrap_used)]

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use raddle::{
    ExecutionError, Request, RuntimeBuilder,
    pipeline::Pipeline,
    validation::{FieldRule, ValidationErrors, Validators, Violation},
};

struct Submit {
    name: String,
    code: String,
}

impl Request for Submit {
    type Reply = u32;
    type Error = ValidationErrors;
}

#[tokio::test]
async fn independent_validators_and_field_rules_aggregate_before_terminal_failure_or_override() {
    let dependency = Arc::new(["available", "reserved"]);
    let checks = Arc::new(AtomicUsize::new(0));
    let handled = Arc::new(AtomicUsize::new(0));
    let rules = || {
        vec![
            FieldRule::required("name", |message: &Submit| &message.name),
            FieldRule::max_length("code", |message: &Submit| &message.code, 8),
            FieldRule::custom("code", "prefix", |message: &Submit| {
                message.code.starts_with("order-")
            }),
        ]
    };
    let enrollment = |validators: Validators<Submit, u32, ValidationErrors>| {
        let dependency = Arc::clone(&dependency);
        let first = Arc::clone(&checks);
        let second = Arc::clone(&checks);
        let handler = Arc::clone(&handled);
        Pipeline::new(move |_: Submit, _| {
            handler.fetch_add(1, Ordering::SeqCst);
            async { Ok(42) }
        })
        .layer(
            validators
                .check(move |message, _| {
                    let dependency = Arc::clone(&dependency);
                    let checks = Arc::clone(&first);
                    Box::pin(async move {
                        tokio::task::yield_now().await;
                        checks.fetch_add(1, Ordering::SeqCst);
                        (!dependency.contains(&message.name.as_str()))
                            .then_some(Violation {
                                field: "name",
                                code: "unknown",
                            })
                            .into_iter()
                            .collect()
                    })
                })
                .check(move |message, _| {
                    let checks = Arc::clone(&second);
                    Box::pin(async move {
                        tokio::task::yield_now().await;
                        checks.fetch_add(1, Ordering::SeqCst);
                        message
                            .code
                            .contains('!')
                            .then_some(Violation {
                                field: "code",
                                code: "unsupported",
                            })
                            .into_iter()
                            .collect()
                    })
                })
                .fields(rules()),
        )
    };
    let invalid = || Submit {
        name: " ".into(),
        code: "longer-than!limit".into(),
    };
    let expected = [
        Violation {
            field: "name",
            code: "unknown",
        },
        Violation {
            field: "code",
            code: "unsupported",
        },
        Violation {
            field: "name",
            code: "required",
        },
        Violation {
            field: "code",
            code: "max_length",
        },
        Violation {
            field: "code",
            code: "prefix",
        },
    ];
    let mut builder = RuntimeBuilder::try_new(1).unwrap();
    builder
        .handle_pipeline(enrollment(Validators::new()))
        .unwrap();
    let runtime = builder.build();
    let Err(ExecutionError::Handler(error)) = runtime.invoke(invalid()).await else {
        panic!("expected terminal typed validation failure");
    };
    assert_eq!(error.violations(), expected);
    assert_eq!(checks.load(Ordering::SeqCst), 2);
    assert_eq!(handled.load(Ordering::SeqCst), 0);
    assert_eq!(
        runtime
            .invoke(Submit {
                name: "available".into(),
                code: "order-1".into()
            })
            .await
            .unwrap(),
        42
    );

    let mut builder = RuntimeBuilder::try_new(1).unwrap();
    builder
        .handle_pipeline(enrollment(Validators::with_failure(move |errors, _| {
            assert_eq!(errors.violations(), expected);
            Box::pin(async { Ok(7) })
        })))
        .unwrap();
    assert_eq!(builder.build().invoke(invalid()).await.unwrap(), 7);
    assert_eq!(checks.load(Ordering::SeqCst), 6);
    assert_eq!(handled.load(Ordering::SeqCst), 1);
}
