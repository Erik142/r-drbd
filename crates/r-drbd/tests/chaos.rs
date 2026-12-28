//! Faults against a running cluster of VMs. Ignored by default; the chaos
//! lane runs it: `CHAOS=1 NODES=3 tools/ci/two-node.sh`, which sets
//! `KUBECONFIG`, `WORKDIR`, `R_DRBD_CHAOS_VM` (the command that runs one on
//! VM N), `R_DRBD_CHAOS_NS` and `R_DRBD_CHAOS_IMAGE` (present on the nodes).

use std::time::{Duration, Instant};

use k8s_openapi::api::apps::v1::DaemonSet;
use k8s_openapi::api::core::v1::{PersistentVolumeClaim, Pod};
use kube::api::{DeleteParams, ListParams, Patch, PatchParams, PostParams};
use kube::{Api, Client};
use model::condition::{get, is_true, types};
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

/// The first byte of a node's marker, read from its backing LV.
async fn marker(node: &str, vg: &str, volume: &str) -> String {
    let script = format!(
        "dd if=/dev/{vg}/{volume} bs=1M skip={MARKER_MIB} count=1 iflag=direct status=none | head -c1"
    );
    on(node, &["sh", "-c", &script]).await
}

/// A replicated volume with its first data on node1 and no pod using it.
async fn provision(client: &Client, namespace: &str, claim_name: &str) -> Volume {
    let claims: Api<PersistentVolumeClaim> = Api::namespaced(client.clone(), namespace);
    let pods: Api<Pod> = Api::namespaced(client.clone(), namespace);
    let claim = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "PersistentVolumeClaim",
        "metadata": {"name": claim_name},
        "spec": {"storageClassName": "r-drbd-replicated", "accessModes": ["ReadWriteOnce"],
                 "resources": {"requests": {"storage": "1Gi"}}},
    }))
    .expect("a claim");
    claims
        .create(&PostParams::default(), &claim)
        .await
        .expect("create the claim");
    let pod = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": claim_name},
        "spec": {
            "nodeSelector": {"kubernetes.io/hostname": "node1"},
            "terminationGracePeriodSeconds": 1,
            "containers": [{"name": "c", "image": env("R_DRBD_CHAOS_IMAGE"),
                "command": ["sleep", "infinity"],
                "volumeMounts": [{"name": "d", "mountPath": "/data"}]}],
            "volumes": [{"name": "d", "persistentVolumeClaim": {"claimName": claim_name}}],
        },
    }))
    .expect("a pod");
    pods.create(&PostParams::default(), &pod)
        .await
        .expect("create the pod");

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

    pods.delete(claim_name, &DeleteParams::default())
        .await
        .expect("delete the pod");
    until("the pod is gone", Duration::from_secs(300), async || {
        matches!(pods.get_opt(claim_name).await, Ok(None))
    })
    .await;
    found.expect("a volume")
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
}
