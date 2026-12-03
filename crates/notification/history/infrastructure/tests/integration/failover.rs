//! One failed master must leave the owners of the other masters available (the cluster is the scale
//! of the history). Every test here starts a three-master cluster of its own on ports of its own,
//! because it pauses or stops a node for many seconds, which would stall a parallel test that
//! uses the shared cluster of the test stack.

use std::sync::Arc;
use std::time::Duration;

use history_domain::{HistoryError, NotificationRepository as _, OwnerId};
use history_infrastructure::{ValkeyLink, ValkeyNotificationRepository};
use redis::cluster::ClusterClient;
use test_support::clock::SettableClock;
use test_support::history::RecordingHistoryMetrics;

use crate::support::{bounded, fresh, owner, valkey_now};

/// The slot ranges of the three masters.
const RANGES: [(u16, u16); 3] = [(0, 5460), (5461, 10922), (10923, 16383)];

/// How long the healthy owners are polled while a master is down.
const WATCH: Duration = Duration::from_secs(15);

/// The most a call to a healthy owner may take while another master is down.
const HEALTHY_LIMIT: Duration = Duration::from_millis(600);

fn docker(arguments: &[&str]) -> String {
    let output = std::process::Command::new("docker")
        .args(arguments)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "docker {arguments:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

/// Three Valkey masters on `base + 1` to `base + 3` of the host, each in a container of its own that
/// the drop removes.
struct LocalCluster {
    base: u16,
}

impl LocalCluster {
    fn port(&self, index: usize) -> u16 {
        self.base
            .saturating_add(u16::try_from(index).unwrap())
            .saturating_add(1)
    }

    fn container(&self, index: usize) -> String {
        format!("history-it-failover-{}", self.port(index))
    }

    /// Starts the three nodes with `scripts/valkey-cluster-node.sh`, the script of the cluster of the
    /// compose stacks, so that these tests prove the configuration that the stacks ship.
    fn start(base: u16) -> Self {
        let cluster = Self { base };
        let image = docker(&["ps", "--filter", "publish=7001", "--format", "{{.Image}}"]);
        let script = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../../scripts/valkey-cluster-node.sh"
        );
        for index in 0..3 {
            let name = cluster.container(index);
            let _removed = std::process::Command::new("docker")
                .args(["rm", "-fv", &name])
                .output();
            let peers: Vec<String> = (0..3)
                .filter(|peer| *peer != index)
                .map(|peer| format!("localhost:{}", cluster.port(peer)))
                .collect();
            docker(&[
                "create",
                "--network",
                "host",
                "--name",
                &name,
                "--user",
                "999:999",
                "-v",
                "/data",
                "-e",
                &format!("VALKEY_NODE_INDEX={}", index.saturating_add(1)),
                "-e",
                &format!("VALKEY_PORT={}", cluster.port(index)),
                "-e",
                "VALKEY_ANNOUNCE_HOSTNAME=localhost",
                "-e",
                &format!("VALKEY_PEERS={}", peers.join(" ")),
                "--entrypoint",
                "bash",
                &image,
                "/valkey-cluster-node.sh",
            ]);
            docker(&["cp", script, &format!("{name}:/valkey-cluster-node.sh")]);
            docker(&["start", &name]);
        }
        cluster.wait_whole();
        cluster
    }

    fn wait_whole(&self) {
        for _ in 0..300 {
            let whole = (0..3).all(|index| {
                let info = self.cli_quiet(index, &["cluster", "info"]);
                info.contains("cluster_state:ok")
                    && info.contains("cluster_known_nodes:3")
                    && info.contains("cluster_size:3")
            });
            if whole {
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        panic!("the cluster did not form");
    }

    fn cli_quiet(&self, index: usize, arguments: &[&str]) -> String {
        let port = self.port(index).to_string();
        let name = self.container(index);
        let mut full = vec!["exec", "-i", &name, "valkey-cli", "-p", &port];
        full.extend_from_slice(arguments);
        let output = std::process::Command::new("docker")
            .args(&full)
            .output()
            .unwrap();
        String::from_utf8_lossy(&output.stdout).trim().to_owned()
    }

    fn urls(&self) -> Vec<String> {
        (0..3)
            .map(|index| format!("redis://localhost:{}", self.port(index)))
            .collect()
    }

    /// The nodes can answer again after `fault`s, so the cluster must be whole before the next test step.
    fn heal(&self) {
        for index in 0..3 {
            let name = self.container(index);
            let _unpaused = std::process::Command::new("docker")
                .args(["unpause", &name])
                .output();
            let _started = std::process::Command::new("docker")
                .args(["start", &name])
                .output();
        }
    }
}

impl Drop for LocalCluster {
    fn drop(&mut self) {
        for index in 0..3 {
            let _removed = std::process::Command::new("docker")
                .args(["rm", "-fv", &self.container(index)])
                .output();
        }
    }
}

/// How a master fails.
#[derive(Clone, Copy)]
enum Fault {
    /// `docker pause`: the socket stays open and nothing answers.
    Freeze,
    /// `docker stop`: the connections close and new ones are refused.
    Stop,
}

impl Fault {
    fn apply(self, cluster: &LocalCluster, index: usize) {
        let name = cluster.container(index);
        match self {
            Self::Freeze => docker(&["pause", &name]),
            Self::Stop => docker(&["stop", "-t", "1", &name]),
        };
    }

    fn lift(self, cluster: &LocalCluster, index: usize) {
        let name = cluster.container(index);
        match self {
            Self::Freeze => docker(&["unpause", &name]),
            Self::Stop => docker(&["start", &name]),
        };
    }
}

/// An owner of each master, in the order of the masters.
async fn owner_per_master(cluster: &LocalCluster) -> [OwnerId; 3] {
    let mut connection = ClusterClient::new(cluster.urls())
        .unwrap()
        .get_async_connection()
        .await
        .unwrap();
    let prefix = fresh("failover");
    let mut found: [Option<OwnerId>; 3] = [None, None, None];
    for n in 0..10_000 {
        let name = format!("{prefix}-{n}");
        let slot: u16 = redis::cmd("CLUSTER")
            .arg("KEYSLOT")
            .arg(format!("nh:{{{name}}}:z"))
            .query_async(&mut connection)
            .await
            .unwrap();
        let range = RANGES
            .iter()
            .position(|(low, high)| (*low..=*high).contains(&slot))
            .unwrap();
        found[range].get_or_insert_with(|| owner(&name));
        if found.iter().all(Option::is_some) {
            break;
        }
    }
    found.map(Option::unwrap)
}

fn store_over(cluster: &LocalCluster) -> Arc<ValkeyNotificationRepository> {
    let link = ValkeyLink::new(
        &cluster.urls(),
        Duration::from_secs(2),
        Duration::from_secs(1),
    )
    .unwrap();
    Arc::new(ValkeyNotificationRepository::new(
        link,
        Duration::from_hours(24),
        100,
        Arc::new(SettableClock::at(valkey_now())),
        Arc::new(RecordingHistoryMetrics::new()),
    ))
}

/// Waits until every owner is served: the cluster has just formed.
async fn ready(store: &ValkeyNotificationRepository, owners: &[OwnerId]) {
    for owner in owners {
        let mut answer = bounded(store.list(owner, None, 10)).await;
        for _ in 0..40 {
            if answer.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
            answer = bounded(store.list(owner, None, 10)).await;
        }
        answer.unwrap();
    }
}

/// Takes down the masters `down`, then polls the owners of the other masters every 250 ms for
/// [`WATCH`] while the status probe runs every second, and brings the masters back.
async fn healthy_owners_stay_available(base: u16, fault: Fault, down: &[usize]) {
    let cluster = LocalCluster::start(base);
    let owners = owner_per_master(&cluster).await;
    let store = store_over(&cluster);
    ready(&store, &owners).await;
    let probe = {
        let store = Arc::clone(&store);
        tokio::spawn(async move {
            loop {
                let _answer = store.probe().await;
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        })
    };
    for index in down {
        fault.apply(&cluster, *index);
    }

    let began = tokio::time::Instant::now();
    let mut slowest = Duration::ZERO;
    while began.elapsed() < WATCH {
        for (index, owner) in owners.iter().enumerate().filter(|(i, _)| !down.contains(i)) {
            let started = tokio::time::Instant::now();
            let answer = bounded(store.list(owner, None, 10)).await;
            slowest = slowest.max(started.elapsed());
            assert!(
                answer.is_ok(),
                "master {index} at {:?}: {answer:?}",
                began.elapsed()
            );
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let frozen_owner = &owners[down[0]];
    let down_answer = bounded(store.list(frozen_owner, None, 10)).await;
    for index in down {
        fault.lift(&cluster, *index);
    }
    let mut recovered = bounded(store.list(frozen_owner, None, 10)).await;
    for _ in 0..120 {
        if recovered.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        recovered = bounded(store.list(frozen_owner, None, 10)).await;
    }
    probe.abort();
    cluster.heal();

    assert_eq!(down_answer, Err(HistoryError::Unavailable));
    assert!(slowest < HEALTHY_LIMIT, "{slowest:?}");
    assert!(recovered.is_ok(), "{recovered:?}");
}

#[tokio::test]
async fn one_frozen_master_leaves_the_owners_of_the_other_masters_available() {
    healthy_owners_stay_available(17100, Fault::Freeze, &[1]).await;
}

#[tokio::test]
async fn one_stopped_master_leaves_the_owners_of_the_other_masters_available() {
    healthy_owners_stay_available(17200, Fault::Stop, &[1]).await;
}

/// With two of three masters frozen the survivor is in the minority and refuses every call, which is a
/// rule of the cluster that no client can change: the calls must then fail fast, never hang, and the
/// history must work again once the masters answer.
#[tokio::test]
async fn two_frozen_masters_make_every_call_fail_fast_and_the_cluster_recovers() {
    let cluster = LocalCluster::start(17300);
    let owners = owner_per_master(&cluster).await;
    let store = store_over(&cluster);
    ready(&store, &owners).await;
    for index in [0, 1] {
        Fault::Freeze.apply(&cluster, index);
    }

    let began = tokio::time::Instant::now();
    let mut slowest = Duration::ZERO;
    while began.elapsed() < Duration::from_secs(10) {
        for owner in &owners {
            let started = tokio::time::Instant::now();
            let answer = bounded(store.list(owner, None, 10)).await;
            slowest = slowest.max(started.elapsed());
            assert!(answer.is_ok() || answer == Err(HistoryError::Unavailable));
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    for index in [0, 1] {
        Fault::Freeze.lift(&cluster, index);
    }
    let mut recovered = bounded(store.list(&owners[2], None, 10)).await;
    for _ in 0..120 {
        if recovered.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        recovered = bounded(store.list(&owners[2], None, 10)).await;
    }
    cluster.heal();

    assert!(slowest < Duration::from_secs(3), "{slowest:?}");
    assert!(recovered.is_ok(), "{recovered:?}");
}

/// A master that lost its scripts (a restart, `SCRIPT FLUSH`) answers `NOSCRIPT` to the first call of
/// each script. The link then sends the script to that master alone: it must not wait for the other
/// masters, so the very first call for its owners succeeds within the healthy limit while another
/// master is frozen.
#[tokio::test]
async fn the_first_call_after_a_script_flush_does_not_wait_for_a_frozen_master() {
    let cluster = LocalCluster::start(17400);
    let owners = owner_per_master(&cluster).await;
    let store = store_over(&cluster);
    ready(&store, &owners).await;
    assert_eq!(cluster.cli_quiet(0, &["script", "flush"]), "OK");
    Fault::Freeze.apply(&cluster, 2);

    let started = tokio::time::Instant::now();
    let first = bounded(store.list(&owners[0], None, 10)).await;
    let took = started.elapsed();
    let counted = tokio::time::Instant::now();
    let count = bounded(store.unread_count(&owners[0])).await;
    let counting = counted.elapsed();
    Fault::Freeze.lift(&cluster, 2);
    cluster.heal();

    assert!(first.is_ok(), "{first:?}");
    assert!(took < HEALTHY_LIMIT, "{took:?}");
    assert!(count.is_ok(), "{count:?}");
    assert!(counting < HEALTHY_LIMIT, "{counting:?}");
}
