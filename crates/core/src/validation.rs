//! Explicit asynchronous validators and declarative field rules for typed pipelines.

use futures_util::future::BoxFuture;

use crate::ExecutionContext;
use crate::pipeline::{Middleware, Next};

/// One rule violation. Use stable field names and codes rather than input data.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Violation {
    /// Declared field or application input name.
    pub field: &'static str,
    /// Application-readable rule identifier.
    pub code: &'static str,
}

/// Ordered failures from every validator that inspected the same input.
#[derive(Debug, thiserror::Error)]
#[error("message validation failed")]
pub struct ValidationErrors(Vec<Violation>);

impl ValidationErrors {
    /// Accesses the violations in validator and rule declaration order.
    pub fn violations(&self) -> &[Violation] {
        &self.0
    }
}

type Validator<M> =
    dyn for<'a> Fn(&'a M, ExecutionContext) -> BoxFuture<'a, Vec<Violation>> + Send + Sync;
type FailureAction<R, E> =
    dyn Fn(ValidationErrors, ExecutionContext) -> BoxFuture<'static, Result<R, E>> + Send + Sync;

/// A finite ordered set of independent validators. Add it as one pipeline layer.
///
/// All checks see the same input and can capture their own dependencies.
/// Invalid input never invokes the remainder of the pipeline. By default it
/// returns the typed validation error once; an override may return a different
/// error or a typed terminal reply. Neither decision executes the handler.
pub struct Validators<M, R, E> {
    checks: Vec<Box<Validator<M>>>,
    failure: Box<FailureAction<R, E>>,
}

impl<M, R, E> Validators<M, R, E>
where
    M: Send + Sync + 'static,
    R: Send + 'static,
    E: Send + 'static,
{
    /// Starts a set with terminal typed failure as the default.
    pub fn new() -> Self
    where
        E: From<ValidationErrors>,
    {
        Self::with_failure(|errors, _| Box::pin(async move { Err(errors.into()) }))
    }

    /// Supplies an explicit typed failure action instead of the default.
    pub fn with_failure(
        failure: impl Fn(ValidationErrors, ExecutionContext) -> BoxFuture<'static, Result<R, E>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self {
            checks: Vec::new(),
            failure: Box::new(failure),
        }
    }

    /// Adds an asynchronous borrowed validator.
    pub fn check(
        mut self,
        check: impl for<'a> Fn(&'a M, ExecutionContext) -> BoxFuture<'a, Vec<Violation>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.checks.push(Box::new(check));
        self
    }

    /// Adds one declaration of built-in and application field rules.
    pub fn fields(self, rules: Vec<FieldRule<M>>) -> Self {
        self.check(move |message, _| {
            let violations = rules
                .iter()
                .filter_map(|rule| (rule.check)(message).then_some(rule.violation.clone()))
                .collect();
            Box::pin(async move { violations })
        })
    }
}

impl<M, R, E> Default for Validators<M, R, E>
where
    M: Send + Sync + 'static,
    R: Send + 'static,
    E: From<ValidationErrors> + Send + 'static,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<M, R, E> Middleware<M, R, E> for Validators<M, R, E>
where
    M: Send + Sync + 'static,
    R: Send + 'static,
    E: Send + 'static,
{
    fn call<'a>(
        &'a self,
        message: M,
        context: ExecutionContext,
        next: Next<'a, M, R, E>,
    ) -> BoxFuture<'a, Result<R, E>> {
        Box::pin(async move {
            let mut violations = Vec::new();
            for check in &self.checks {
                violations.extend(check(&message, context).await);
            }
            if violations.is_empty() {
                next.run(message, context).await
            } else {
                (self.failure)(ValidationErrors(violations), context).await
            }
        })
    }
}

/// A typed declaration of a field rule, without reflection or mutation.
pub struct FieldRule<M> {
    violation: Violation,
    check: Box<dyn Fn(&M) -> bool + Send + Sync>,
}

impl<M: 'static> FieldRule<M> {
    /// Requires text that is nonempty after trimming whitespace.
    pub fn required(field: &'static str, read: fn(&M) -> &str) -> Self {
        Self::custom(field, "required", move |message| {
            !read(message).trim().is_empty()
        })
    }

    /// Limits text to the specified number of Unicode scalar values.
    pub fn max_length(field: &'static str, read: fn(&M) -> &str, max: usize) -> Self {
        Self::custom(field, "max_length", move |message| {
            read(message).chars().count() <= max
        })
    }

    /// Declares a custom rule. The predicate returns true for valid input.
    pub fn custom(
        field: &'static str,
        code: &'static str,
        valid: impl Fn(&M) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            violation: Violation { field, code },
            check: Box::new(move |message| !valid(message)),
        }
    }
}
