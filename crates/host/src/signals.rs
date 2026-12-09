use crate::{Host, HostError};

impl Host {
    /// Runs the host in the foreground until it completes or receives Ctrl+C
    /// (also SIGTERM on Unix). A signal requests the normal bounded shutdown
    /// and this future waits for the host's tasks to join. Call this from the
    /// process entry point; registering signal handlers changes process-wide
    /// behavior. No application resource setup is performed.
    pub async fn run_until_signal(self) -> Result<(), HostError> {
        let shutdown = self.handle();
        #[cfg(unix)]
        let signal = {
            use tokio::signal::unix::{SignalKind, signal};

            let mut interrupt =
                signal(SignalKind::interrupt()).map_err(HostError::ShutdownSignal)?;
            let mut terminate =
                signal(SignalKind::terminate()).map_err(HostError::ShutdownSignal)?;
            async move {
                tokio::select! {
                    _ = interrupt.recv() => {},
                    _ = terminate.recv() => {},
                }
                Ok(())
            }
        };
        #[cfg(not(unix))]
        let signal = tokio::signal::ctrl_c();

        let run = self.run();
        tokio::pin!(run);
        let reason = tokio::select! {
            biased;
            reason = signal => reason,
            result = &mut run => return result,
        };
        shutdown.shutdown();
        run.await?;
        reason.map_err(HostError::ShutdownSignal)
    }
}
