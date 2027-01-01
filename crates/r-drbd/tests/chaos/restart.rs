//! Restarting every agent must leave DRBD and its writers alone.

use std::collections::BTreeSet;
use std::time::Duration;

use k8s_openapi::api::core::v1::Pod;
use kube::api::{DeleteParams, ListParams};
use kube::{Api, Client};
use model::Volume;

use crate::ledger::{Writer, max_gap};
use crate::observe::{
    NODES, changes, cut_replication, heal_all, hold, is_ready, kernel_log, look, mend, now,
    throttle, until_in_sync,
};
use crate::{SYSTEM, on, until};

/// Deletes every agent pod and waits for new ones, all Ready.
pub(crate) async fn restart_agents(client: &Client) {
    let pods: Api<Pod> = Api::namespaced(client.clone(), SYSTEM);
    let agents = ListParams::default().labels("app=r-drbd-agent");
    let uids = |list: &[Pod]| -> BTreeSet<String> {
        list.iter().filter_map(|p| p.metadata.uid.clone()).collect()
    };
    let old = uids(&pods.list(&agents).await.expect("list agents").items);
    pods.delete_collection(&DeleteParams::default(), &agents)
        .await
        .expect("delete the agents");
    until("new agents Ready", Duration::from_mins(5), async || {
        let Ok(list) = pods.list(&agents).await else {
            return false;
        };
        list.items.len() == NODES.len()
            && uids(&list.items).is_disjoint(&old)
            && list.items.iter().all(|p| {
                p.status
                    .as_ref()
                    .and_then(|s| s.conditions.as_ref())
                    .is_some_and(|c| c.iter().any(|c| c.type_ == "Ready" && c.status == "True"))
            })
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the chaos lane's VMs"]
async fn agent_restart_does_not_disturb_io() {
    heal_all().await;
    let writer = Writer::start("restart", "node1").await;
    let mut since = Vec::new();
    for node in NODES {
        since.push(now(node).await);
    }
    for _ in 0..3 {
        restart_agents(&writer.client).await;
        writer.progress(20).await;
    }
    // The kernel logs every change, so none can fall between two samples.
    let fields = ["role", "conn", "disk", "pdsk", "repl", "quorum", "susp-io"];
    let mut boot = String::new();
    for (node, since) in NODES.into_iter().zip(since) {
        let all = kernel_log(node, 0).await;
        assert!(all.contains(&writer.volume), "{node}: a blind check");
        boot += &all;
        boot.push('\n');
        let log = kernel_log(node, since).await;
        let changed = changes(&log, &writer.volume, &fields);
        assert!(changed.is_empty(), "{node}: DRBD changed: {changed:#?}");
    }
    // Bringing the volume up logged each of these, so the filter would have
    // seen them.
    for field in fields {
        let seen = changes(&boot, &writer.volume, &[field]);
        assert!(!seen.is_empty(), "the filter matches no {field} line");
    }
    let stall = max_gap(&writer.acks().await);
    println!("longest write stall over three restarts: {stall:?}");
    assert!(stall < Duration::from_secs(10), "writes stalled {stall:?}");
    writer.verify().await;
}

#[tokio::test]
#[ignore = "needs the chaos lane's VMs"]
async fn agent_restart_during_resync_keeps_it_going() {
    heal_all().await;
    let writer = Writer::start("resync", "node1").await;
    let volumes: Api<Volume> = Api::all(writer.client.clone());
    let name = writer.volume.clone();
    let before = [now("node1").await, now("node2").await];
    cut_replication(&writer.client, "node1", "node2").await;
    until("Ready is False", Duration::from_secs(90), async || {
        !is_ready(&volumes, &name).await
    })
    .await;
    let bulk = format!(
        "dd if=/dev/urandom of={}/bulk bs=1M count=600 conv=fsync status=none",
        writer.mount()
    );
    on("node1", &["sh", "-c", &bulk]).await;
    // 600 MiB at 4 MiB/s: the resync outlasts the restart.
    throttle("node2", 4 << 20).await;
    mend("node1").await;
    until("node2 is resyncing", Duration::from_mins(3), async || {
        let seen = look("node2", &name).await;
        seen.is_some_and(|s| s.disk == "Inconsistent")
    })
    .await;

    let since = [now("node1").await, now("node2").await];
    restart_agents(&writer.client).await;
    writer.progress(10).await;
    hold(Duration::from_secs(20), async || {
        assert!(!is_ready(&volumes, &name).await, "Ready during the resync");
    })
    .await;
    let seen = look("node2", &name).await.expect("the resource");
    assert_eq!(seen.disk, "Inconsistent", "over too soon to prove anything");
    for (node, since) in ["node1", "node2"].into_iter().zip(since) {
        let log = kernel_log(node, since).await;
        let changed = changes(&log, &name, &["conn", "repl"]);
        assert!(
            changed.is_empty(),
            "{node}: the resync was disturbed: {changed:#?}"
        );
    }

    throttle("node2", 0).await;
    until_in_sync(&volumes, &name, "node2").await;
    // The cut and the resync logged both, so the filter would have seen them.
    for (node, before) in ["node1", "node2"].into_iter().zip(before) {
        let log = kernel_log(node, before).await;
        for field in ["conn", "repl"] {
            let seen = changes(&log, &name, &[field]);
            assert!(
                !seen.is_empty(),
                "{node}: the filter matches no {field} line"
            );
        }
    }
    writer.verify().await;
}
