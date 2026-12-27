//! A disposable application's one-use ledger. Neither the transport nor SQS
//! supplies this exclusion. No reservation is ever reclaimed in this fixture.
use super::*;
use aws_sdk_sqs::config::interceptors::BeforeTransmitInterceptorContextMut;
use std::fs::{self, File};
use std::io::Write;
use std::net::TcpListener;
use std::os::unix::fs::DirBuilderExt;
use std::path::PathBuf;
use std::process::Command;

const CASE: &str =
    "retired_generation_is_exclusive_across_read_and_delete_and_never_crosses_clients";
const ROLE: &str = "RADDLE_SYSTEM_FIXTURE_CHILD";
const SERVICES: [&str; 4] = ["cancel", "timeout", "ambiguous", "retired"];

// One trusted directory per physical client. Key by complete queue name,
// never by generation. A torn record still blocks create and cannot retire.
struct Ledger(PathBuf);

impl Ledger {
    fn write_once(&self, name: &str, key: &str, value: &impl serde::Serialize) -> Option<File> {
        let mut file = File::create_new(self.0.join(format!("{name}.{key}"))).ok()?;
        file.write_all(&serde_json::to_vec(value).ok()?).ok()?;
        file.sync_all().ok()?;
        File::open(&self.0).ok()?.sync_all().ok()?;
        Some(file)
    }

    fn read<T: serde::de::DeserializeOwned>(&self, name: &str, key: &str) -> Option<T> {
        serde_json::from_slice(&fs::read(self.0.join(format!("{name}.{key}"))).ok()?).ok()
    }
}

impl Owner for Ledger {
    type Guard = File;
    fn try_create(&self, id: &Identity) -> Option<File> {
        assert_eq!(id.client, "left");
        self.write_once(&id.name, "reserved", id)
    }
    fn try_retire(&self, record: &Registration) -> Option<File> {
        let id = &record.identity;
        if id.client != "left"
            || self.read::<Identity>(&id.name, "reserved").as_ref() != Some(id)
            || self.read::<Registration>(&id.name, "retired").as_ref() != Some(record)
        {
            return None;
        }
        // Single retirement attempt, including after an uncertain delete.
        self.write_once(&id.name, "retiring", record)
    }
}

// Only the verification read is stalled. GetQueueUrl and CreateQueue go to
// the actual disposable Floci process; the SDK has accepted its Create result
// before it can reach this hook. No fabricated success or ownership tags.
#[derive(Debug, Clone)]
struct Stall {
    local: String,
    reached: Arc<Notify>,
}
impl Intercept for Stall {
    fn name(&self) -> &'static str {
        "StallSystemReadback"
    }
    fn modify_before_transmit(
        &self,
        ctx: &mut BeforeTransmitInterceptorContextMut<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if ctx.request().headers().get("x-amz-target") == Some("AmazonSQS.ListQueueTags") {
            ctx.request_mut().set_uri(self.local.clone())?;
            self.reached.notify_one();
        }
        Ok(())
    }
}

impl Ledger {
    fn plan(
        &self,
        c: &Client,
        prefix: &str,
        service: &str,
        generation: Uuid,
    ) -> SystemQueues<Self> {
        SystemQueues::new(
            c.clone(),
            "left",
            Self(self.0.clone()),
            Some(prefix),
            service,
            Node::Assigned(1),
            generation,
            Mode::Response,
            Timing::new(Duration::from_secs(3)).unwrap(),
        )
        .unwrap()
    }
}

async fn creator(ledger: &Ledger, c: &Client, prefix: &str, service: &str, generation: Uuid) {
    if matches!(service, "timeout" | "cancel") {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let reached = Arc::new(Notify::new());
        let stall = Stall {
            local: format!("http://{}/", listener.local_addr().unwrap()),
            reached: reached.clone(),
        };
        let stalled = Client::from_conf(c.config().to_builder().interceptor(stall).build());
        let plan = ledger.plan(&stalled, prefix, service, generation);
        let mut setup = std::pin::pin!(plan.create(&plan.identities()[0]));
        tokio::select! {
            _ = &mut setup => panic!("setup ended before readback"),
            _ = reached.notified() => {}
        }
        if service == "timeout" {
            let start = tokio::time::Instant::now();
            let result = tokio::time::timeout(Duration::from_secs(6), setup)
                .await
                .unwrap();
            assert!(matches!(result, Err(Error::Uncertain)));
            assert!(start.elapsed() >= Duration::from_secs(2));
            listener.set_nonblocking(true).unwrap();
            assert!(listener.accept().unwrap().1.ip().is_loopback());
            println!(
                "readback timed out: uncertain after {} ms",
                start.elapsed().as_millis()
            );
        } else {
            println!("readback cancelled after create acceptance");
        }
        // Cancellation drops the pending readback and live guard here.
        return;
    }
    let plan = ledger.plan(c, prefix, service, generation);
    let active = plan.create(&plan.identities()[0]).await.unwrap();
    let record = active.registration().clone();
    mark(c, active.queue(), "2020-01-01T00:00:00Z").await;
    drop(active);
    ledger
        .write_once(&record.identity.name, "registration", &record)
        .unwrap();
    if service == "retired" {
        ledger
            .write_once(&record.identity.name, "retired", &record)
            .unwrap();
    }
}

pub(super) async fn child(endpoint: &url::Url) -> bool {
    let Ok(role) = std::env::var(ROLE) else {
        return false;
    };
    let ledger = Ledger(std::env::var_os("RADDLE_SYSTEM_LEDGER").unwrap().into());
    let prefix = std::env::var("RADDLE_SYSTEM_PREFIX").unwrap();
    let generation = Uuid::parse_str(&prefix).unwrap();
    let observer = Observer::default();
    let c = client(endpoint, &observer);
    for service in SERVICES {
        match role.as_str() {
            "creator" => creator(&ledger, &c, &prefix, service, generation).await,
            "successor" => {
                let next = ledger.plan(&c, &prefix, service, Uuid::new_v4());
                let id = &next.identities()[0];
                let old = ledger.read::<Identity>(&id.name, "reserved").unwrap();
                assert_eq!(old.generation, generation);
                assert_ne!(old.generation, id.generation);
                assert!(matches!(next.create(id).await, Err(Error::Rejected)));
            }
            _ => panic!("unknown fixture role"),
        }
    }
    if role == "successor" {
        assert!(observer.operations.lock().unwrap().is_empty());
    } else {
        let operations = observer.operations.lock().unwrap();
        assert_eq!(
            operations.iter().filter(|op| *op == "CreateQueue").count(),
            SERVICES.len()
        );
        assert_eq!(
            operations
                .iter()
                .filter(|op| *op == "ListQueueTags")
                .count(),
            SERVICES.len()
        );
    }
    println!(
        "owner-proof {role} pid={} calls={:?}",
        std::process::id(),
        observer.operations.lock().unwrap()
    );
    true
}

pub(super) async fn exercise(endpoint: &url::Url, prefix: &str) {
    let root = std::env::temp_dir().join(format!("system-owner-{prefix}"));
    fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
    File::open(root.parent().unwrap())
        .unwrap()
        .sync_all()
        .unwrap();
    let ledger = Ledger(root);
    let generation = Uuid::parse_str(prefix).unwrap();
    for role in ["creator", "successor"] {
        // The second process is started only after joining the first.
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                CASE,
                "--nocapture",
                "--test-threads=1",
            ])
            .env(ROLE, role)
            .env("RADDLE_SYSTEM_LEDGER", &ledger.0)
            .env("RADDLE_SYSTEM_PREFIX", prefix)
            .output()
            .unwrap();
        let log = String::from_utf8(output.stdout).unwrap();
        assert!(
            output.status.success(),
            "{log}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        if role == "creator" {
            assert!(log.contains("readback cancelled after create acceptance"));
            assert!(log.contains("readback timed out: uncertain after "));
            for line in log.lines().filter(|line| line.contains("readback ")) {
                println!("readback {}", line.split_once("readback ").unwrap().1);
            }
        }
        let line = log
            .lines()
            .find_map(|line| line.split_once("owner-proof ").map(|(_, s)| s))
            .unwrap();
        assert!(line.starts_with(role));
        println!("owner-proof {line} exit=0");
    }
    let observer = Observer::default();
    let c = client(endpoint, &observer);
    let topology = Topology::new(c.clone(), Timing::default());
    for service in SERVICES {
        let plan = ledger.plan(&c, prefix, service, generation);
        let id = &plan.identities()[0];
        let queue = topology
            .resolve(&QueueName::new(&id.name).unwrap(), None)
            .await
            .unwrap();
        let tags = c
            .list_queue_tags()
            .queue_url(queue.url())
            .send()
            .await
            .unwrap();
        assert_eq!(
            tags.tags().unwrap()["raddle:generation"],
            generation.to_string()
        );
        let actual = Registration {
            identity: id.clone(),
            url: queue.url().into(),
        };
        let before = observer.operations.lock().unwrap().len();
        if service == "retired" {
            let saved = ledger
                .read::<Registration>(&id.name, "registration")
                .unwrap();
            assert!(saved == actual);
            assert_eq!(plan.cleanup(&saved).await.unwrap(), Cleanup::Deleted);
            assert_eq!(plan.cleanup(&saved).await.unwrap(), Cleanup::Unproven);
        } else {
            // Even an accurate reconstruction from SQS cannot authorize deletion.
            assert_eq!(plan.cleanup(&actual).await.unwrap(), Cleanup::Unproven);
            assert_eq!(observer.operations.lock().unwrap().len(), before);
        }
        println!(
            "owner-proof {service} {} {:?}",
            id.name,
            &observer.operations.lock().unwrap()[before..]
        );
    }
    assert_eq!(
        observer
            .operations
            .lock()
            .unwrap()
            .iter()
            .filter(|s| *s == "DeleteQueue")
            .count(),
        1
    );
}
