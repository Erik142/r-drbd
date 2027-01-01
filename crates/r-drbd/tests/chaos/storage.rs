//! A replaced disk, a full thin pool, and a driver object deleted by hand.

use std::time::Duration;

use kube::Api;
use kube::api::DeleteParams;
use model::Volume;

use crate::ledger::Writer;
use crate::observe::{
    changes, heal_all, hold, is_ready, kernel_log, lane, look, now, throttle, until_in_sync,
};
use crate::restart::restart_agents;
use crate::{delete_pod, env, on, until};

/// node2 comes back with an empty disk. The Volume must not say Ready until
/// the copy there is rebuilt in full.
#[tokio::test]
#[ignore = "needs the chaos lane's VMs"]
async fn replaced_disk_is_rebuilt_before_ready() {
    heal_all().await;
    let writer = Writer::start("replace", "node1").await;
    let volumes: Api<Volume> = Api::all(writer.client.clone());
    let name = writer.volume.clone();
    let bulk = format!(
        "dd if=/dev/urandom of={}/bulk bs=1M count=400 conv=fsync status=none",
        writer.mount()
    );
    on("node1", &["sh", "-c", &bulk]).await;

    // Powered off, and booted with a blank data disk.
    lane("replace", "node2").await;
    heal_all().await;
    // No VG yet, so there is no second copy however long it takes.
    hold(Duration::from_secs(90), async || {
        assert!(!is_ready(&volumes, &name).await, "Ready with one copy");
    })
    .await;
    writer.progress(20).await;

    // So that the rebuild takes long enough to be watched.
    throttle("node2", 8 << 20).await;
    let vg = "vgcreate -qy ci-vg /dev/disk/by-id/virtio-data2 && \
              lvcreate -qy --type thin-pool -l 90%FREE -n thin ci-vg";
    on("node2", &["sh", "-c", vg]).await;
    until("node2 is rebuilding", Duration::from_mins(5), async || {
        let seen = look("node2", &name).await;
        seen.is_some_and(|s| s.disk == "Inconsistent")
    })
    .await;
    assert!(!is_ready(&volumes, &name).await, "Ready while rebuilding");
    until_in_sync(&volumes, &name, "node2").await;
    throttle("node2", 0).await;
    writer.verify().await;
}

/// A filler LV takes what is left of node1's thin pool.
async fn fill_pool() {
    let fill = "lvcreate -qy -kn -V 20G --thinpool thin -n filler ci-devices && \
        { timeout 900 dd if=/dev/zero of=/dev/ci-devices/filler bs=1M oflag=direct status=none; true; }";
    on("node1", &["sh", "-c", fill]).await;
    until("the pool is full", Duration::from_secs(60), async || {
        let row = on(
            "node1",
            &[
                "lvs",
                "--noheadings",
                "-o",
                "data_percent,lv_health_status",
                "ci-devices/thin",
            ],
        )
        .await;
        println!("pool: {}", row.trim());
        row.contains("out_of_data") || row.trim_start().starts_with("100.00")
    })
    .await;
}

/// The node's kernel log lines since `since` that show the disk attaching.
async fn attaches(node: &str, volume: &str, since: u64) -> Vec<String> {
    let log = kernel_log(node, since).await;
    changes(&log, volume, &["disk"])
        .into_iter()
        .filter(|l| l.contains("-> Attaching"))
        .map(str::to_owned)
        .collect()
}

/// While the pool is full the disk stays detached, also across an agent
/// restart: attaching it again once stalled the kernel.
async fn stays_detached(writer: &Writer, volumes: &Api<Volume>, detached: u64) {
    let name = writer.volume.clone();
    let check = async || {
        assert!(!is_ready(volumes, &name).await, "Ready with a lost disk");
        let one = look("node1", &name).await.expect("the resource");
        assert_eq!(one.disk, "Diskless", "attached to a full pool");
        let two = look("node2", &name).await.expect("the resource");
        assert_eq!(two.disk, "UpToDate", "the good copy");
    };
    until("Ready is False", Duration::from_secs(90), async || {
        !is_ready(volumes, &name).await
    })
    .await;
    hold(Duration::from_secs(60), check).await;
    restart_agents(&writer.client).await;
    hold(Duration::from_secs(60), check).await;
    let attached = attaches("node1", &name, detached).await;
    assert!(
        attached.is_empty(),
        "attached to a full pool: {attached:#?}"
    );
}

/// A full thin pool may stop writes but must not lose acknowledged ones.
#[tokio::test]
#[ignore = "needs the chaos lane's VMs"]
async fn full_pool_loses_nothing() {
    heal_all().await;
    let writer = Writer::start("full", "node1").await;
    let volumes: Api<Volume> = Api::all(writer.client.clone());
    let name = writer.volume.clone();
    let boot = on("node1", &["cat", "/proc/sys/kernel/random/boot_id"]).await;
    let since = now("node1").await;
    fill_pool().await;
    // New blocks, which the pool cannot give.
    let bulk = format!(
        "timeout 300 dd if=/dev/urandom of={}/bulk bs=1M count=200 conv=fsync 2>&1 || echo failed",
        writer.mount()
    );
    println!(
        "write on a full pool: {}",
        on("node1", &["sh", "-c", &bulk]).await
    );
    until("node1 detached", Duration::from_mins(5), async || {
        let seen = look("node1", &name).await;
        seen.is_some_and(|s| s.disk == "Diskless")
    })
    .await;
    let detached = now("node1").await;
    stays_detached(&writer, &volumes, detached).await;
    println!("writes acknowledged so far: {}", writer.count().await);

    on("node1", &["lvremove", "-qy", "ci-devices/filler"]).await;
    until_in_sync(&volumes, &name, "node1").await;
    let attached = attaches("node1", &name, detached).await;
    assert!(
        !attached.is_empty(),
        "the filter misses the attach after recovery"
    );
    let now_boot = on("node1", &["cat", "/proc/sys/kernel/random/boot_id"]).await;
    assert_eq!(now_boot, boot, "node1 rebooted");
    let log = kernel_log("node1", since).await;
    let stall = log
        .lines()
        .find(|l| l.contains("soft lockup") || l.contains("rcu: INFO") || l.contains("BUG:"));
    assert_eq!(stall, None, "the kernel stalled");
    writer.verify().await;
}

/// Deleting the Volume by hand is refused, and the data is still there after
/// the volume is staged anew, where a pending deletion would show.
#[tokio::test]
#[ignore = "needs the chaos lane's VMs"]
async fn deleting_a_volume_object_keeps_its_data() {
    heal_all().await;
    let mut writer = Writer::start("guard", "node1").await;
    let volumes: Api<Volume> = Api::all(writer.client.clone());
    let refused = volumes
        .delete(&writer.volume, &DeleteParams::default())
        .await
        .map(|_| ())
        .expect_err("the Volume was deleted by hand");
    assert!(
        refused.to_string().contains("destroys its data"),
        "refused for another reason: {refused}"
    );
    let v = volumes.get(&writer.volume).await.expect("the volume");
    assert_eq!(v.metadata.deletion_timestamp, None, "being deleted");
    writer.progress(20).await;

    delete_pod(&writer.client, &env("R_DRBD_CHAOS_NS"), "guard").await;
    until("detached", Duration::from_mins(5), async || {
        let v = volumes.get(&writer.volume).await.expect("the volume");
        v.spec.attachments.is_empty()
    })
    .await;
    writer.spawn("guard-b", "node1").await;
    writer.mounted().await;
    writer.verify().await;
}
