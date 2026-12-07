use std::{collections::BTreeSet, error::Error, future::Future, pin::Pin, time::Duration};

use raddle::{Runtime, RuntimeBuilder};

use crate::{Host, HostError};

/// Configuration can fail with a handler, service or application error.
pub type ModuleResult = Result<(), Box<dyn Error + Send + Sync>>;

/// An async configuration step may hold the configuration across awaits.
pub type ModuleFuture<'a> = Pin<Box<dyn Future<Output = ModuleResult> + Send + 'a>>;

type AsyncModule = Box<dyn for<'a> FnOnce(&'a mut ApplicationConfig) -> ModuleFuture<'a> + Send>;
type SyncModule = Box<dyn FnOnce(&mut ApplicationConfig) -> ModuleResult + Send>;

/// An application-owned compile-time module manifest entry.
#[derive(Clone, Copy)]
pub struct ApplicationModule {
    name: &'static str,
    configure: fn(&mut ApplicationConfig) -> ModuleResult,
}

impl ApplicationModule {
    /// Declares a named module without invoking it.
    pub const fn new(
        name: &'static str,
        configure: fn(&mut ApplicationConfig) -> ModuleResult,
    ) -> Self {
        Self { name, configure }
    }
}

/// Controls whether the application supplies implicit module registrations.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum ExtensionDiscovery {
    /// Apply the declared static manifest before the main configuration.
    #[default]
    Automatic,
    /// Ignore the manifest; explicitly included modules still apply.
    ManualOnly,
}

/// The typed registrations available until application configuration freezes.
#[non_exhaustive]
pub struct ApplicationConfig {
    /// Registers request and event handlers.
    pub runtime: RuntimeBuilder,
    /// Registers application services. Configuration does not poll them.
    pub host: Host,
}

/// One configured application. Start the host explicitly when ready.
#[non_exhaustive]
pub struct Application {
    /// Frozen typed handler runtime.
    pub runtime: Runtime,
    /// Configured, unstarted service host.
    pub host: Host,
}

/// A failure before a configured application was produced.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ApplicationError {
    /// The named module or main application configuration failed.
    #[error("application configuration failed at {stage}")]
    Configuration {
        /// Name of the failing module, or `main configuration`.
        stage: &'static str,
        /// Original error from that step.
        #[source]
        source: Box<dyn Error + Send + Sync>,
    },
}

/// Configures a typed runtime and its service host as one application.
pub struct ApplicationBuilder {
    config: ApplicationConfig,
    manifest: &'static [ApplicationModule],
    discovery: ExtensionDiscovery,
    extensions: Vec<(&'static str, SyncModule)>,
    async_extensions: Vec<(&'static str, AsyncModule)>,
}

impl ApplicationBuilder {
    /// Creates an application with an empty compile-time manifest.
    pub fn new(grace: Duration) -> Result<Self, HostError> {
        Ok(Self {
            config: ApplicationConfig {
                runtime: RuntimeBuilder::default(),
                host: Host::new(grace)?,
            },
            manifest: &[],
            discovery: ExtensionDiscovery::default(),
            extensions: Vec::new(),
            async_extensions: Vec::new(),
        })
    }

    /// Sets the explicit static manifest and whether it is used.
    pub fn manifest(
        &mut self,
        manifest: &'static [ApplicationModule],
        discovery: ExtensionDiscovery,
    ) {
        self.manifest = manifest;
        self.discovery = discovery;
    }

    /// Adds a synchronous extension after the main configuration.
    pub fn include(
        &mut self,
        name: &'static str,
        configure: impl FnOnce(&mut ApplicationConfig) -> ModuleResult + Send + 'static,
    ) {
        self.extensions.push((name, Box::new(configure)));
    }

    /// Adds an asynchronous extension after synchronous configuration.
    pub fn include_async(
        &mut self,
        name: &'static str,
        configure: impl for<'a> FnOnce(&'a mut ApplicationConfig) -> ModuleFuture<'a> + Send + 'static,
    ) {
        self.async_extensions.push((name, Box::new(configure)));
    }

    /// Applies the manifest, main configuration, synchronous extensions and
    /// asynchronous extensions in that order. Each phase preserves registration
    /// order, and a module name applies once at its first enabled occurrence.
    /// The runtime only freezes after every callback succeeds.
    pub async fn build(
        mut self,
        configure: impl FnOnce(&mut ApplicationConfig) -> ModuleResult,
    ) -> Result<Application, ApplicationError> {
        let mut applied = BTreeSet::new();
        if self.discovery == ExtensionDiscovery::Automatic {
            for module in self.manifest {
                if applied.insert(module.name) {
                    (module.configure)(&mut self.config).map_err(failure(module.name))?;
                }
            }
        }
        configure(&mut self.config).map_err(failure("main configuration"))?;
        for (name, configure) in self.extensions {
            if applied.insert(name) {
                configure(&mut self.config).map_err(failure(name))?;
            }
        }
        for (name, configure) in self.async_extensions {
            if applied.insert(name) {
                configure(&mut self.config).await.map_err(failure(name))?;
            }
        }
        Ok(Application {
            runtime: self.config.runtime.build(),
            host: self.config.host,
        })
    }
}

fn failure(stage: &'static str) -> impl FnOnce(Box<dyn Error + Send + Sync>) -> ApplicationError {
    move |source| ApplicationError::Configuration { stage, source }
}
