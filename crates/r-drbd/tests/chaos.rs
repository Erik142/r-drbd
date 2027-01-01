//! Faults against a running cluster of VMs. Ignored by default; the chaos
//! lane runs it: `CHAOS=1 NODES=3 tools/ci/two-node.sh`, which sets
//! `KUBECONFIG`, `WORKDIR`, `R_DRBD_CHAOS_VM` (the command that runs one on
//! VM N), `R_DRBD_CHAOS_NS` and `R_DRBD_CHAOS_IMAGE` (present on the nodes).

#[path = "chaos/ledger.rs"]
mod ledger;
#[path = "chaos/observe.rs"]
mod observe;
#[path = "chaos/partition.rs"]
mod partition;
#[path = "chaos/restart.rs"]
mod restart;
#[path = "chaos/storage.rs"]
mod storage;

use std::time::{Duration, Instant};

use k8s_openapi::api::apps::v1::DaemonSet;
use k8s_openapi::api::coordination::v1::Lease;
use k8s_openapi::api::core::v1::{Node, PersistentVolumeClaim, Pod};
use kube::api::{DeleteParams, ListParams, Patch, PatchParams, PostParams};
use kube::{Api, Client};
use model::condition::{get, is_true, types};
use model::keys::CONTROLLER_LEASE_NAME;
use model::{Role, Volume};
use serde_json::json;
use tokio::process::Command;

const SYSTEM: &str = "r-drbd-system";
/// The VG of each diskful node, as two-node.sh builds them.
const VGS: [(&str, &str); 2] = [("node1", "ci-devices"), ("node2", "ci-vg")];
/// Where the markers go, in MiB: past what XFS has written on a 1 GiB volume.
const MARKER_MIB: u32 = 512;
/// How long a status from before the agents left may outlive their return.
const STALE_GRACE: Duration = Duration::from_secs(15);

fn env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

/// Runs a command as root on a node and returns what it printed.
async fn on(node: &str, argv: &[&str]) -> String {
    let n = node.strip_prefix("node").expect("a node of the lane");
    let out = Command::new(env("R_DRBD_CHAOS_VM"))
        .arg(n)
        .args(argv)
        .output()
        .await
        .expect("run the VM command");
    assert!(
        out.status.success(),
        "{node}: {argv:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

/// A command to the QEMU monitor of a node's VM.
async fn monitor(node: &str, command: &str) {
    let n = node.strip_prefix("node").expect("a node of the lane");
    let out = Command::new(env("R_DRBD_CHAOS_VM"))
        .args(["monitor", n, command])
        .output()
        .await
        .expect("run the monitor command");
    // The monitor answers an unknown or refused command with "Error:".
    let answer = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success() && !answer.contains("Error:"),
        "{node}: monitor {command}: {answer}"
    );
}

/// drbdsetup from the image, so it works with no agent running.
async fn drbdsetup(node: &str, args: &[&str]) -> String {
    let mut command = vec![
        "podman",
        "run",
        "--rm",
        "--privileged",
        "--net=host",
        "-v",
        "/dev:/dev",
        "--tmpfs",
        "/var/run/drbd",
        "--entrypoint",
        "/usr/sbin/drbdsetup",
        "localhost/r-drbd:ci",
    ];
    command.extend(args);
    on(node, &command).await
}

async fn until(what: &str, limit: Duration, mut done: impl AsyncFnMut() -> bool) {
    let start = Instant::now();
    while !done().await {
        assert!(start.elapsed() < limit, "timed out waiting for: {what}");
        tokio::time::sleep(Duration::from_secs(3)).await;
    }
    println!("ok: {what} after {} s", start.elapsed().as_secs());
}

fn condition(v: &Volume, kind: &str) -> bool {
    v.status
        .as_ref()
        .is_some_and(|s| is_true(&s.conditions, kind))
}

/// The checksum of a node's copy, read from its backing LV: short of the
/// end, where each copy keeps its own DRBD metadata.
async fn backing_sum(node: &str, vg: &str, volume: &str) -> String {
    let script = format!(
        "set -o pipefail; dd if=/dev/{vg}/{volume} bs=1M count=1000 iflag=direct status=none | sha256sum"
    );
    // A failed read must fail the test, not sum as empty on both nodes.
    on(node, &["bash", "-c", &script]).await
}

/// The first byte of a node's marker, read from its backing LV.
async fn marker(node: &str, vg: &str, volume: &str) -> String {
    let script = format!(
        "dd if=/dev/{vg}/{volume} bs=1M skip={MARKER_MIB} count=1 iflag=direct status=none | head -c1"
    );
    on(node, &["sh", "-c", &script]).await
}

async fn create_claim(client: &Client, namespace: &str, name: &str) {
    let claims: Api<PersistentVolumeClaim> = Api::namespaced(client.clone(), namespace);
    let claim = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "PersistentVolumeClaim",
        "metadata": {"name": name},
        "spec": {"storageClassName": "r-drbd-replicated", "accessModes": ["ReadWriteOnce"],
                 "resources": {"requests": {"storage": "1Gi"}}},
    }))
    .expect("a claim");
    claims
        .create(&PostParams::default(), &claim)
        .await
        .expect("create the claim");
}

/// A claim and a pod on node1 that mounts it and runs `command`.
async fn start_pod(client: &Client, namespace: &str, name: &str, command: &[&str]) {
    create_claim(client, namespace, name).await;
    let pods: Api<Pod> = Api::namespaced(client.clone(), namespace);
    let pod = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": name},
        "spec": {
            "nodeSelector": {"kubernetes.io/hostname": "node1"},
            "terminationGracePeriodSeconds": 1,
            "containers": [{"name": "c", "image": env("R_DRBD_CHAOS_IMAGE"),
                "command": command,
                "volumeMounts": [{"name": "d", "mountPath": "/data"}]}],
            "volumes": [{"name": "d", "persistentVolumeClaim": {"claimName": name}}],
        },
    }))
    .expect("a pod");
    pods.create(&PostParams::default(), &pod)
        .await
        .expect("create the pod");
}

/// The claim's volume, once Ready.
async fn ready_volume(client: &Client, namespace: &str, claim_name: &str) -> Volume {
    let claims: Api<PersistentVolumeClaim> = Api::namespaced(client.clone(), namespace);
    let volumes: Api<Volume> = Api::all(client.clone());
    let mut found = None;
    until(
        "the volume is Ready",
        Duration::from_secs(300),
        async || {
            let Ok(Some(claim)) = claims.get_opt(claim_name).await else {
                return false;
            };
            let Some(name) = claim.spec.and_then(|s| s.volume_name) else {
                return false;
            };
            found = volumes.get_opt(&name).await.ok().flatten();
            found.as_ref().is_some_and(|v| condition(v, types::READY))
        },
    )
    .await;
    found.expect("a volume")
}

async fn delete_pod(client: &Client, namespace: &str, name: &str) {
    let pods: Api<Pod> = Api::namespaced(client.clone(), namespace);
    pods.delete(name, &DeleteParams::default())
        .await
        .expect("delete the pod");
    until("the pod is gone", Duration::from_secs(300), async || {
        matches!(pods.get_opt(name).await, Ok(None))
    })
    .await;
}

/// A replicated volume with its first data on node1 and no pod using it.
async fn provision(client: &Client, namespace: &str, claim_name: &str) -> Volume {
    start_pod(client, namespace, claim_name, &["sleep", "infinity"]).await;
    let volume = ready_volume(client, namespace, claim_name).await;
    delete_pod(client, namespace, claim_name).await;
    volume
}

/// Takes every agent away, or brings them back. DRBD keeps running.
async fn agents(client: &Client, run: bool) {
    let sets: Api<DaemonSet> = Api::namespaced(client.clone(), SYSTEM);
    let selector = (!run).then_some("yes");
    sets.patch(
        "r-drbd-agent",
        &PatchParams::default(),
        &Patch::Merge(json!({"spec": {"template": {"spec": {
            "nodeSelector": {"r-drbd.io/chaos-stopped": selector}}}}})),
    )
    .await
    .expect("patch the DaemonSet");
    let pods: Api<Pod> = Api::namespaced(client.clone(), SYSTEM);
    let agents = ListParams::default().labels("app=r-drbd-agent");
    let what = if run { "agents back" } else { "agents gone" };
    until(what, Duration::from_secs(300), async || {
        let Ok(list) = pods.list(&agents).await else {
            return false;
        };
        if !run {
            return list.items.is_empty();
        }
        list.items.len() == 3
            && list.items.iter().all(|p| {
                p.status
                    .as_ref()
                    .and_then(|s| s.conditions.as_ref())
                    .is_some_and(|c| c.iter().any(|c| c.type_ == "Ready" && c.status == "True"))
            })
    })
    .await;
}

/// Who is running when DRBD first finds the two copies apart.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Found {
    /// The agents: they reconnect the peers and see DRBD call split-brain.
    ByTheAgents,
    /// Nobody: both sides are StandAlone before any agent is back.
    WithNoAgent,
}

/// Waits for SplitBrain; returns how long the volume still said Ready.
async fn until_split_reported(volumes: &Api<Volume>, name: &str) -> Duration {
    let start = Instant::now();
    let mut ready_for = Duration::ZERO;
    loop {
        let v = volumes.get(name).await.expect("the volume");
        if condition(&v, types::SPLIT_BRAIN) {
            println!(
                "ok: SplitBrain is True after {} s",
                start.elapsed().as_secs()
            );
            return ready_for;
        }
        if condition(&v, types::READY) {
            ready_for = start.elapsed();
        }
        assert!(
            start.elapsed() < Duration::from_secs(300),
            "timed out waiting for: SplitBrain is True"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// Two copies written apart, which quorum forbids, so it is forced by hand.
/// Neither may be overwritten until spec.resolve names a survivor.
async fn split_brain(claim: &str, found: Found) {
    let client = Client::try_default().await.expect("a cluster");
    let volume = provision(&client, &env("R_DRBD_CHAOS_NS"), claim).await;
    let name = volume.metadata.name.clone().expect("a name");
    let assignment = volume.spec.assignment.expect("an assignment");
    assert!(
        assignment.replicas.iter().any(|r| r.role != Role::Diskful),
        "three nodes, so one is the tiebreaker"
    );
    let device = format!("of=/dev/drbd{}", assignment.minor.expect("a minor"));
    let id = |node: &str| {
        let replica = assignment.replicas.iter().find(|r| r.node == node);
        replica.expect("a replica").node_id.to_string()
    };

    agents(&client, false).await;
    for ((node, _), letter) in VGS.into_iter().zip(["A", "B"]) {
        for peer in assignment.replicas.iter().filter(|r| r.node != node) {
            drbdsetup(node, &["disconnect", &name, &peer.node_id.to_string()]).await;
        }
        drbdsetup(node, &["resource-options", &name, "--quorum=off"]).await;
        drbdsetup(node, &["primary", &name]).await;
        let script = format!(
            "head -c 1048576 /dev/zero | tr '\\0' {letter} | \
             dd {device} bs=1M seek={MARKER_MIB} iflag=fullblock oflag=direct status=none"
        );
        on(node, &["sh", "-c", &script]).await;
        drbdsetup(node, &["secondary", &name]).await;
    }
    if found == Found::WithNoAgent {
        drbdsetup("node1", &["connect", &name, &id("node2")]).await;
        drbdsetup("node2", &["connect", &name, &id("node1")]).await;
        until("both StandAlone", Duration::from_secs(120), async || {
            let one = drbdsetup("node1", &["status", &name]).await;
            let two = drbdsetup("node2", &["status", &name]).await;
            one.contains("StandAlone") && two.contains("StandAlone")
        })
        .await;
    }
    let volumes: Api<Volume> = Api::all(client.clone());
    // Nothing updates the status with no agent, so this is only reported.
    let stale = volumes.get(&name).await.expect("the volume");
    println!("Ready with no agent: {}", condition(&stale, types::READY));
    agents(&client, true).await;
    let ready_for = until_split_reported(&volumes, &name).await;
    println!(
        "Ready for {} s after the agents came back",
        ready_for.as_secs()
    );
    assert!(
        ready_for < STALE_GRACE,
        "Ready for {} s with the copies apart",
        ready_for.as_secs()
    );
    // Long enough for several passes to have done harm.
    tokio::time::sleep(Duration::from_secs(60)).await;
    let v = volumes.get(&name).await.expect("the volume");
    assert!(!condition(&v, types::READY), "Ready while split");
    for ((node, vg), letter) in VGS.into_iter().zip(["A", "B"]) {
        assert_eq!(
            marker(node, vg, &name).await,
            letter,
            "{node} was overwritten"
        );
    }

    volumes
        .patch(
            &name,
            &PatchParams::default(),
            &Patch::Merge(json!({"spec": {"resolve": {"survivor": "node1"}}})),
        )
        .await
        .expect("set spec.resolve");
    until("resolved and Ready", Duration::from_secs(300), async || {
        volumes
            .get(&name)
            .await
            .is_ok_and(|v| condition(&v, types::READY) && !condition(&v, types::SPLIT_BRAIN))
    })
    .await;
    for (node, vg) in VGS {
        assert_eq!(
            marker(node, vg, &name).await,
            "A",
            "{node} after the resync"
        );
    }
    ledger::delete_claim(&client, &env("R_DRBD_CHAOS_NS"), claim).await;
}

#[tokio::test]
#[ignore = "needs the chaos lane's VMs"]
async fn split_brain_discards_nothing_until_resolved() {
    split_brain("split", Found::ByTheAgents).await;
}

#[tokio::test]
#[ignore = "needs the chaos lane's VMs"]
async fn split_brain_found_with_no_agent_is_still_reported() {
    split_brain("split-unseen", Found::WithNoAgent).await;
}

/// An agent that stops renewing its Lease can report nothing, so the
/// controller has to take Ready away itself, after the 40 s it waits.
#[tokio::test]
#[ignore = "needs the chaos lane's VMs"]
async fn volume_is_not_ready_once_its_agents_are_silent() {
    let client = Client::try_default().await.expect("a cluster");
    let volume = provision(&client, &env("R_DRBD_CHAOS_NS"), "silent").await;
    let name = volume.metadata.name.expect("a name");
    let volumes: Api<Volume> = Api::all(client.clone());

    agents(&client, false).await;
    until("Ready is False", Duration::from_secs(60), async || {
        volumes.get(&name).await.is_ok_and(|v| {
            v.status.is_some_and(|s| {
                get(&s.conditions, types::READY)
                    .is_some_and(|c| c.status == "False" && c.reason == "NodeUnreachable")
            })
        })
    })
    .await;

    agents(&client, true).await;
    until("Ready again", Duration::from_secs(300), async || {
        volumes
            .get(&name)
            .await
            .is_ok_and(|v| condition(&v, types::READY))
    })
    .await;
    ledger::delete_claim(&client, &env("R_DRBD_CHAOS_NS"), "silent").await;
}

/// The node of the leading controller's pod.
async fn leader(client: &Client) -> Option<(String, String)> {
    let leases: Api<Lease> = Api::namespaced(client.clone(), SYSTEM);
    let holder = leases
        .get_opt(CONTROLLER_LEASE_NAME)
        .await
        .ok()??
        .spec?
        .holder_identity?;
    let (name, _) = holder.rsplit_once('-')?;
    let pods: Api<Pod> = Api::namespaced(client.clone(), SYSTEM);
    let node = pods.get_opt(name).await.ok()??.spec?.node_name?;
    Some((name.to_owned(), node))
}

async fn controllers(client: &Client) -> Vec<Pod> {
    let pods: Api<Pod> = Api::namespaced(client.clone(), SYSTEM);
    let selector = ListParams::default().labels("app=r-drbd-controller");
    pods.list(&selector).await.expect("list controllers").items
}

fn on_node(pod: &Pod, node: &str) -> bool {
    pod.spec.as_ref().and_then(|s| s.node_name.as_deref()) == Some(node)
}

/// Moves the leading controller to `node`, so both die together.
async fn lead_from(client: &Client, node: &str) {
    let pods: Api<Pod> = Api::namespaced(client.clone(), SYSTEM);
    let nodes: Api<Node> = Api::all(client.clone());
    let cordon = async |on: bool| {
        for other in ["node1", "node2", "node3"].iter().filter(|n| **n != node) {
            nodes
                .patch(
                    other,
                    &PatchParams::default(),
                    &Patch::Merge(json!({"spec": {"unschedulable": on}})),
                )
                .await
                .expect("cordon");
        }
    };
    if !controllers(client).await.iter().any(|p| on_node(p, node)) {
        cordon(true).await;
        let leading = leader(client).await.map(|(name, _)| name);
        let all = controllers(client).await;
        let goes = all
            .iter()
            .find(|p| p.metadata.name != leading)
            .or(all.first())
            .and_then(|p| p.metadata.name.clone())
            .expect("a controller");
        pods.delete(&goes, &DeleteParams::default())
            .await
            .expect("delete a controller");
        until(
            "a controller on the victim",
            Duration::from_secs(300),
            async || controllers(client).await.iter().any(|p| on_node(p, node)),
        )
        .await;
        cordon(false).await;
    }
    until(
        "the leader on the victim",
        Duration::from_secs(300),
        async || match leader(client).await {
            Some((_, on)) if on == node => true,
            Some((name, _)) => {
                // Gone already is fine: the Lease outlives the pod.
                let _ = pods.delete(&name, &DeleteParams::default()).await;
                false
            }
            None => false,
        },
    )
    .await;
}

/// Sectors written to a DRBD device on a node, from its block statistics.
async fn sectors_written(node: &str, minor: u32) -> u64 {
    let stat = on(node, &["cat", &format!("/sys/block/drbd{minor}/stat")]).await;
    let field = stat.split_whitespace().nth(6).expect("sectors written");
    field.parse().expect("a number")
}

/// The worst node to lose: a data replica that also runs the leading
/// controller. Writes go on, the volume stops saying Ready, and once the
/// node is back both copies are the same again.
#[tokio::test]
#[ignore = "needs the chaos lane's VMs"]
async fn volume_survives_the_leaders_node_dying() {
    let client = Client::try_default().await.expect("a cluster");
    let namespace = env("R_DRBD_CHAOS_NS");
    let writer = "while true; do date >> /data/log; sync; sleep 1; done";
    start_pod(&client, &namespace, "kill", &["sh", "-c", writer]).await;
    let volume = ready_volume(&client, &namespace, "kill").await;
    let name = volume.metadata.name.expect("a name");
    let assignment = volume.spec.assignment.expect("an assignment");
    let minor = assignment.minor.expect("a minor");
    let volumes: Api<Volume> = Api::all(client.clone());
    lead_from(&client, "node2").await;
    until(
        "Ready before the kill",
        Duration::from_secs(120),
        async || {
            volumes
                .get(&name)
                .await
                .is_ok_and(|v| condition(&v, types::READY))
        },
    )
    .await;

    // An unplanned reboot so far must not hide behind the ordered one.
    observe::lane("same-boot", "node2").await;
    // Frozen, then reset on the way back: node2 loses its memory, as in a
    // power cut, and stays away for as long as we like.
    monitor("node2", "stop").await;
    until("Ready is False", Duration::from_secs(150), async || {
        volumes
            .get(&name)
            .await
            .is_ok_and(|v| !condition(&v, types::READY))
    })
    .await;
    let before = sectors_written("node1", minor).await;
    tokio::time::sleep(Duration::from_secs(20)).await;
    let during = sectors_written("node1", minor).await;
    assert!(during > before, "no write went through with node2 dead");

    monitor("node2", "system_reset").await;
    monitor("node2", "cont").await;
    until("Ready again", Duration::from_mins(15), async || {
        volumes
            .get(&name)
            .await
            .is_ok_and(|v| condition(&v, types::READY))
    })
    .await;
    // The lane fails on a reboot it did not order; this one was ordered.
    let boot = on("node2", &["cat", "/proc/sys/kernel/random/boot_id"]).await;
    std::fs::write(format!("{}/boot2", env("WORKDIR")), boot).expect("record the boot id");

    delete_pod(&client, &namespace, "kill").await;
    let mut sums = Vec::new();
    for (node, vg) in VGS {
        sums.push(backing_sum(node, vg, &name).await);
    }
    assert_eq!(sums[0], sums[1], "the copies differ");
    ledger::delete_claim(&client, &namespace, "kill").await;
}

#[test]
fn ledger_finds_lost_writes_and_stalls() {
    let acks = "1 a 1000000000\n2 a 2000000000\n3 a 7000000000\n";
    // A torn record is not the write it starts like.
    assert_eq!(ledger::lost(acks, "\n1 a\n\n2 \n3 a\n"), ["2 a"]);
    assert_eq!(ledger::max_gap(acks), Duration::from_secs(5));
}

#[test]
fn drbd_status_tells_who_could_write() {
    let json = r#"[{"name": "pvc-1", "role": "Primary", "suspended": false,
        "devices": [{"volume": 0, "disk-state": "UpToDate", "quorum": true}],
        "connections": [{"name": "node2", "connection-state": "Connected"},
                        {"name": "node3", "connection-state": "Connecting"}]}]"#;
    let seen = observe::parse(json, "pvc-1").expect("the resource");
    assert!(seen.writable());
    assert!(!seen.cut_off());
    assert!(observe::parse(json, "pvc-2").is_none());
    for (from, to) in [
        ("Primary", "Secondary"),
        ("\"quorum\": true", "\"quorum\": false"),
        ("\"suspended\": false", "\"suspended\": true"),
    ] {
        let seen = observe::parse(&json.replace(from, to), "pvc-1").expect("the resource");
        assert!(!seen.writable(), "{to}");
    }
}

#[test]
fn a_returned_replica_counts_only_once_its_peer_holds_it() {
    let json = r#"[{"name": "pvc-1", "connections": [
        {"name": "node2", "connection-state": "Connected",
         "peer_devices": [{"replication-state": "Established", "peer-disk-state": "UpToDate"}]},
        {"name": "node3", "connection-state": "Connected",
         "peer_devices": [{"replication-state": "Established", "peer-disk-state": "Diskless"}]}]}]"#;
    let holds = |json: &str, peer, disk| {
        let seen = observe::parse(json, "pvc-1").expect("the resource");
        seen.holds(peer, disk)
    };
    assert!(holds(json, "node2", "UpToDate"));
    assert!(holds(json, "node3", "Diskless"));
    assert!(!holds(json, "node1", "UpToDate"), "no such peer");
    for (from, to) in [
        ("Connected", "Connecting"),
        ("Established", "SyncSource"),
        ("UpToDate", "Outdated"),
    ] {
        assert!(!holds(&json.replace(from, to), "node2", "UpToDate"), "{to}");
    }
}

#[test]
fn kernel_log_changes_are_those_of_the_volume() {
    let log = "drbd pvc-1 node2: conn( Connected -> TearDown )\n\
               drbd pvc-2 node2: conn( Connected -> TearDown )\n\
               drbd pvc-1/0 drbd1000: disk( UpToDate -> Failed )\n\
               drbd pvc-1/0 drbd1000 node2: pdsk( UpToDate -> DUnknown )";
    assert_eq!(observe::changes(log, "pvc-1", &["conn", "disk"]).len(), 2);
}
