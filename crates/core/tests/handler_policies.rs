//! Public enrollment, execution order, conflict handling, and system exclusion.
#![allow(clippy::unwrap_used)]

use std::{
    convert::Infallible,
    sync::{Arc, Mutex},
};

use futures_util::future::BoxFuture;
use raddle::{
    Event, EventDelivery, ExecutionContext, RegistrationError, Request, RuntimeBuilder,
    SubscriptionName,
    handler_policy::{HandlerInvocation, HandlerPolicy, PolicyFamily},
    pipeline::Pipeline,
};

struct Application;
struct Other;
struct Control;
struct Changed;

impl Event for Changed {
    type Error = Infallible;
}

impl Request for Application {
    type Reply = u32;
    type Error = Infallible;
}
impl Request for Other {
    type Reply = u32;
    type Error = Infallible;
}
impl Request for Control {
    type Reply = u32;
    type Error = Infallible;
}

struct TracePolicy {
    name: &'static str,
    trace: Arc<Mutex<Vec<String>>>,
}

impl HandlerPolicy for TracePolicy {
    fn enter<'a>(&'a self, _: HandlerInvocation<'a>, _: ExecutionContext) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            tokio::task::yield_now().await;
            self.trace.lock().unwrap().push(format!("{} in", self.name));
        })
    }

    fn exit<'a>(
        &'a self,
        _: HandlerInvocation<'a>,
        _: ExecutionContext,
        ok: bool,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            assert!(ok);
            self.trace
                .lock()
                .unwrap()
                .push(format!("{} out", self.name));
        })
    }
}

#[tokio::test]
async fn normal_invocation_freezes_global_family_and_handler_policies_without_system_enrollment() {
    let trace = Arc::new(Mutex::new(Vec::new()));
    let policy = |name| TracePolicy {
        name,
        trace: trace.clone(),
    };
    let name = |value| SubscriptionName::try_new(value).unwrap();
    let mut builder = RuntimeBuilder::try_new(1).unwrap();
    builder
        .request_policy::<Application>(name("handler"), policy("handler"))
        .unwrap();
    let terminal = trace.clone();
    builder
        .handle_pipeline(Pipeline::new(move |_: Application, _| {
            terminal.lock().unwrap().push("application".into());
            async { Ok(42) }
        }))
        .unwrap();
    builder
        .family_policy(
            name("family"),
            PolicyFamily::default()
                .include::<Application>()
                .include::<Control>()
                .include::<Changed>(),
            policy("family"),
        )
        .unwrap();
    builder
        .global_policy(name("global"), policy("global"))
        .unwrap();
    assert!(matches!(
        builder.global_policy(name("global"), policy("duplicate")),
        Err(RegistrationError::DuplicatePolicy { .. })
    ));
    builder.handle(|_: Other| async { Ok(9) }).unwrap();
    builder
        .request_policy::<Control>(name("control"), policy("control"))
        .unwrap();
    builder.handle_system(|_: Control| async { Ok(7) }).unwrap();
    builder
        .subscriber_policy(name("event-policy"), name("events"), policy("event"))
        .unwrap();
    builder
        .subscribe(name("events"), |_: EventDelivery<Changed>| async { Ok(()) })
        .unwrap();
    builder
        .subscribe_system(name("system-events"), |_: EventDelivery<Changed>| async {
            Ok(())
        })
        .unwrap();
    let runtime = builder.build();
    assert!(trace.lock().unwrap().is_empty());
    assert_eq!(runtime.invoke(Application).await.unwrap(), 42);
    assert_eq!(
        std::mem::take(&mut *trace.lock().unwrap()),
        [
            "global in",
            "family in",
            "handler in",
            "application",
            "handler out",
            "family out",
            "global out"
        ]
    );
    assert_eq!(runtime.invoke(Other).await.unwrap(), 9);
    assert_eq!(
        std::mem::take(&mut *trace.lock().unwrap()),
        ["global in", "global out"]
    );
    assert_eq!(runtime.invoke(Control).await.unwrap(), 7);
    assert!(trace.lock().unwrap().is_empty());
    let events = runtime.publish(Changed).await;
    assert_eq!(events.outcomes().len(), 2);
    assert!(events.is_success());
    assert_eq!(
        *trace.lock().unwrap(),
        [
            "global in",
            "family in",
            "event in",
            "event out",
            "family out",
            "global out"
        ]
    );
}
