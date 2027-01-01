//! What DRBD, the kernel and the Volume say, and faults to undo.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use k8s_openapi::api::core::v1::Node;
use kube::{Api, Client};
use model::Volume;
use model::condition::types;
use serde_json::Value;
use tokio::process::Command;

use crate::{condition, env, monitor, on, until};

pub(crate) const NODES: [&str; 3] = ["node1", "node2", "node3"];
/// How long the controller may take to withdraw Ready: the 40 s it waits on
/// a silent agent, a new leader, and its passes.
pub(crate) const NOT_READY_LIMIT: Duration = Duration::from_secs(150);
const TABLE: &str = "inet r_drbd_chaos";
const OUT_OF_SERVICE: &str = "node.kubernetes.io/out-of-service";

/// One node's view of one resource.
#[derive(Debug)]
pub(crate) struct Seen {
    pub(crate) primary: bool,
    pub(crate) suspended: bool,
    pub(crate) quorum: bool,
    pub(crate) disk: String,
    peers: BTreeMap<String, Peer>,
}

/// One node's view of the connection to another.
#[derive(Debug)]
struct Peer {
    connection: String,
    disk: String,
    replication: String,
}

impl Seen {
    /// A write through this node would be acknowledged.
    pub(crate) fn writable(&self) -> bool {
        self.primary && self.quorum && !self.suspended
    }

    /// No peer is connected.
    pub(crate) fn cut_off(&self) -> bool {
        self.peers.values().all(|p| p.connection != "Connected")
    }

    /// `peer` is connected, replicating, and its disk is `disk`.
    pub(crate) fn holds(&self, peer: &str, disk: &str) -> bool {
        self.peers.get(peer).is_some_and(|p| {
            p.connection == "Connected" && p.replication == "Established" && p.disk == disk
        })
    }
}

/// `volume` in the output of `drbdsetup status --json`.
pub(crate) fn parse(json: &str, volume: &str) -> Option<Seen> {
    let all: Value = serde_json::from_str(json).expect("drbdsetup JSON");
    let r = all.as_array()?.iter().find(|r| r["name"] == volume)?;
    let device = &r["devices"][0];
    let text = |v: &Value| v.as_str().unwrap_or_default().to_owned();
    let connections = r["connections"].as_array().into_iter().flatten();
    let peer = |c: &Value| {
        let device = &c["peer_devices"][0];
        let peer = Peer {
            connection: text(&c["connection-state"]),
            disk: text(&device["peer-disk-state"]),
            replication: text(&device["replication-state"]),
        };
        (text(&c["name"]), peer)
    };
    Some(Seen {
        primary: r["role"] == "Primary",
        suspended: r["suspended"] == true,
        quorum: device["quorum"] == true,
        disk: text(&device["disk-state"]),
        peers: connections.map(peer).collect(),
    })
}

pub(crate) async fn look(node: &str, volume: &str) -> Option<Seen> {
    parse(&crate::drbdsetup(node, &["status", "--json"]).await, volume)
}

/// Fails if two nodes could acknowledge writes at once.
pub(crate) async fn one_writer(volume: &str) {
    let [a, b, c] = NODES;
    let seen = tokio::join!(look(a, volume), look(b, volume), look(c, volume));
    let views = [seen.0, seen.1, seen.2];
    let writers = views.iter().flatten().filter(|s| s.writable()).count();
    assert!(writers <= 1, "{writers} writable Primaries: {views:?}");
}

/// The Volume's Ready, and a failure if it ever reports a split brain.
pub(crate) async fn is_ready(volumes: &Api<Volume>, name: &str) -> bool {
    let v = volumes.get(name).await.expect("the volume");
    assert!(
        !condition(&v, types::SPLIT_BRAIN),
        "split brain: {:?}",
        v.status
    );
    condition(&v, types::READY)
}

/// Runs `check` over and over for `period`.
pub(crate) async fn hold(period: Duration, mut check: impl AsyncFnMut()) {
    let start = Instant::now();
    while start.elapsed() < period {
        check().await;
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

/// Waits for Ready, and fails if it shows before the other data replica has
/// the one on `returned` back: connected, replicating and up to date. The
/// returned node's own view may be as stale as its status.
pub(crate) async fn until_in_sync(volumes: &Api<Volume>, name: &str, returned: &str) {
    let observer = if returned == "node1" {
        "node2"
    } else {
        "node1"
    };
    // node3 holds no data, as the tiebreaker.
    let disk = if returned == "node3" {
        "Diskless"
    } else {
        "UpToDate"
    };
    let what = format!("Ready again, with {returned} in sync");
    until(&what, Duration::from_mins(15), async || {
        // Read first: DRBD only moves toward UpToDate from here, so a replica
        // behind now was behind when the status said Ready.
        if !is_ready(volumes, name).await {
            return false;
        }
        let seen = look(observer, name).await;
        assert!(
            seen.as_ref().is_some_and(|s| s.holds(returned, disk)),
            "Ready while {observer} does not have {returned} back: {seen:?}"
        );
        true
    })
    .await;
}

/// The node's clock, to read its kernel log from here on.
pub(crate) async fn now(node: &str) -> u64 {
    let out = on(node, &["date", "+%s"]).await;
    out.trim().parse().expect("seconds")
}

pub(crate) async fn kernel_log(node: &str, since: u64) -> String {
    let since = format!("--since=@{since}");
    on(node, &["journalctl", "-k", "-b", "--no-pager", &since]).await
}

/// DRBD's state change lines about `volume` that name one of `fields`.
pub(crate) fn changes<'a>(log: &'a str, volume: &str, fields: &[&str]) -> Vec<&'a str> {
    log.lines()
        .filter(|l| l.contains(volume))
        .filter(|l| fields.iter().any(|f| l.contains(&format!(" {f}( "))))
        .collect()
}

pub(crate) async fn kubectl(args: &[&str]) -> bool {
    let status = Command::new("kubectl").args(args).status().await;
    status.expect("run kubectl").success()
}

pub(crate) async fn taint_out_of_service(node: &str) {
    let taint = format!("{OUT_OF_SERVICE}=nodeshutdown:NoExecute");
    assert!(kubectl(&["taint", "node", node, &taint]).await, "taint");
}

pub(crate) async fn untaint(node: &str) {
    // Fails when there is no such taint, which is fine.
    kubectl(&["taint", "node", node, &format!("{OUT_OF_SERVICE}-")]).await;
}

async fn address(client: &Client, node: &str) -> String {
    let nodes: Api<Node> = Api::all(client.clone());
    let node = nodes.get(node).await.expect("the node");
    let addresses = node.status.and_then(|s| s.addresses).unwrap_or_default();
    let internal = addresses.into_iter().find(|a| a.type_ == "InternalIP");
    internal.expect("an InternalIP").address
}

async fn nft(node: &str, rules: &str) {
    let script = format!("nft -f - <<'EOF'\n{rules}\nEOF");
    on(node, &["sh", "-c", &script]).await;
}

/// A fault the host injects: `vm-exec.sh WHAT N`.
pub(crate) async fn lane(what: &str, node: &str) {
    let n = node.strip_prefix("node").expect("a node of the lane");
    let status = Command::new(env("R_DRBD_CHAOS_VM"))
        .args([what, n])
        .status()
        .await
        .expect("run the VM command");
    assert!(status.success(), "{node}: {what}");
}

/// Cuts `victim` off from the other VMs, on the host's bridge: whatever the
/// guests send, pod traffic included, crosses it. The host still reaches the
/// victim, so the test goes on watching it.
pub(crate) async fn isolate(victim: &str) {
    lane("cut", victim).await;
}

pub(crate) async fn rejoin(victim: &str) {
    lane("rejoin", victim).await;
}

/// Cuts only DRBD, only between `node` and `peer`.
pub(crate) async fn cut_replication(client: &Client, node: &str, peer: &str) {
    let peer = address(client, peer).await;
    nft(
        node,
        &format!(
            "table {TABLE} {{
  chain in {{ type filter hook input priority -300;
    ip saddr {peer} tcp dport 11000-11999 drop; ip saddr {peer} tcp sport 11000-11999 drop; }}
}}"
        ),
    )
    .await;
}

pub(crate) async fn mend(node: &str) {
    let script = format!("nft delete table {TABLE} 2>/dev/null || true");
    on(node, &["sh", "-c", &script]).await;
}

/// Limits what the node's data disk takes, in bytes per second; 0 lifts it.
pub(crate) async fn throttle(node: &str, bytes: u64) {
    monitor(
        node,
        &format!("block_set_io_throttle data 0 0 {bytes} 0 0 0"),
    )
    .await;
}

/// Undoes what a failed test may have left, so the next one starts clean.
pub(crate) async fn heal_all() {
    for node in NODES {
        rejoin(node).await;
        mend(node).await;
    }
    throttle("node2", 0).await;
    untaint("node2").await;
    let filler = "lvremove -qy ci-devices/filler 2>/dev/null || true";
    on("node1", &["sh", "-c", filler]).await;
    until("every node Ready", Duration::from_mins(15), async || {
        kubectl(&[
            "wait",
            "node",
            "--all",
            "--for=condition=Ready",
            "--timeout=1s",
        ])
        .await
    })
    .await;
}
