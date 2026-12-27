//! Foreground shutdown over real operating-system signals sent to a child process.
#![cfg(all(feature = "signals", target_os = "linux"))]
#![allow(clippy::unwrap_used)]

use std::process::Stdio;
use std::time::Duration;

use raddle_host::{Host, RestartPolicy};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;

const BUDGET: Duration = Duration::from_secs(15);

#[tokio::test]
#[ignore = "child fixture, invoked by foreground_signals_join_the_service"]
async fn signal_fixture() {
    let mut host = Host::new(BUDGET).unwrap();
    host.service("fixture", RestartPolicy::NEVER, |mut context| async move {
        context.set_ready(true);
        tokio::spawn(async { println!("fixture executor yielded") })
            .await
            .unwrap();
        context.cancelled().await;
        tokio::task::yield_now().await;
        println!("fixture service drained");
        Ok(())
    })
    .unwrap();
    host.run_until_signal().await.unwrap();
    println!("fixture host joined");
}

#[tokio::test]
async fn foreground_signals_join_the_service() {
    for signal in ["-TERM", "-INT"] {
        tokio::time::timeout(BUDGET, async {
            let mut child = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--ignored",
                    "--exact",
                    "signal_fixture",
                    "--nocapture",
                    "--quiet",
                ])
                .stdout(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            let id = child.id().unwrap();
            let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
            while lines.next_line().await.unwrap().unwrap() != "fixture executor yielded" {}
            assert!(
                Command::new("kill")
                    .args([signal, "--", &id.to_string()])
                    .status()
                    .await
                    .unwrap()
                    .success()
            );
            let mut result = Vec::new();
            while let Some(line) = lines.next_line().await.unwrap() {
                if line.starts_with("fixture ") {
                    result.push(line);
                }
            }
            assert!(child.wait().await.unwrap().success());
            assert_eq!(result, ["fixture service drained", "fixture host joined"]);
        })
        .await
        .unwrap();
    }
}
