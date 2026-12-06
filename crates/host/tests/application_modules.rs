//! Module configuration through the public application and service entry points.
#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use raddle::Request;
use raddle_host::{
    ApplicationBuilder, ApplicationConfig, ApplicationError, ApplicationModule, ExtensionDiscovery,
    ModuleResult, RestartPolicy,
};
use tokio::sync::{Notify, oneshot};

struct ReadModule;
impl Request for ReadModule {
    type Reply = &'static str;
    type Error = Infallible;
}

fn automatic(config: &mut ApplicationConfig) -> ModuleResult {
    config
        .runtime
        .handle(|_: ReadModule| async { Ok("auto") })?;
    Ok(())
}

const MANIFEST: &[ApplicationModule] = &[
    ApplicationModule::new("module", automatic),
    ApplicationModule::new("module", automatic),
];

#[tokio::test]
async fn manifest_main_sync_and_async_configure_before_freeze() {
    let mut builder = ApplicationBuilder::new(Duration::from_secs(2)).unwrap();
    builder.manifest(MANIFEST, ExtensionDiscovery::Automatic);
    let order = Arc::new(Mutex::new(Vec::new()));
    {
        let order = order.clone();
        builder.include("sync", move |_| {
            order.lock().unwrap().push("sync");
            Ok(())
        });
    }
    builder.include("module", |_| panic!("manifest duplicate must not apply"));

    let (entered, applying) = oneshot::channel();
    let resume = Arc::new(Notify::new());
    let (started, service_started) = oneshot::channel();
    {
        let resume = resume.clone();
        let order = order.clone();
        builder.include_async("async", move |config| {
            Box::pin(async move {
                order.lock().unwrap().push("async");
                entered.send(()).unwrap();
                resume.notified().await;
                let started = Arc::new(Mutex::new(Some(started)));
                config
                    .host
                    .service("async-module", RestartPolicy::NEVER, move |_| {
                        let started = started.clone();
                        async move {
                            started.lock().unwrap().take().unwrap().send(()).unwrap();
                            Ok(())
                        }
                    })?;
                Ok(())
            })
        });
    }
    builder.include_async("async", |_| {
        Box::pin(async { panic!("duplicate async module") })
    });

    let configuring = tokio::spawn(builder.build({
        let order = order.clone();
        move |config| {
            order.lock().unwrap().push("main");
            assert!(
                config
                    .runtime
                    .handle(|_: ReadModule| async { Ok("main") })
                    .is_err()
            );
            Ok(())
        }
    }));
    applying.await.unwrap();
    assert!(!configuring.is_finished());
    assert_eq!(*order.lock().unwrap(), ["main", "sync", "async"]);
    resume.notify_one();
    let application = configuring.await.unwrap().unwrap();
    assert_eq!(
        application.runtime.invoke(ReadModule).await.unwrap(),
        "auto"
    );
    assert!(!application.host.handle().snapshot().running);
    application.host.run().await.unwrap();
    service_started.await.unwrap();
}

#[tokio::test]
async fn manual_only_skips_manifest_and_applies_explicit_module() {
    let mut builder = ApplicationBuilder::new(Duration::from_secs(2)).unwrap();
    builder.manifest(MANIFEST, ExtensionDiscovery::ManualOnly);
    builder.include("module", |config| {
        config
            .runtime
            .handle(|_: ReadModule| async { Ok("manual") })?;
        Ok(())
    });
    let application = builder.build(|_| Ok(())).await.unwrap();
    assert_eq!(
        application.runtime.invoke(ReadModule).await.unwrap(),
        "manual"
    );
}

#[tokio::test]
async fn async_configuration_failure_stops_remaining_modules() {
    let mut builder = ApplicationBuilder::new(Duration::from_secs(2)).unwrap();
    builder.include_async("failed", |_| {
        Box::pin(async { Err(std::io::Error::other("configuration unavailable").into()) })
    });
    builder.include_async("later", |_| {
        Box::pin(async { panic!("failed application continued") })
    });
    assert!(matches!(
        builder.build(|_| Ok(())).await,
        Err(ApplicationError::Configuration {
            stage: "failed",
            ..
        })
    ));
}
