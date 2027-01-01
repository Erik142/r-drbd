//! Each node in turn cut off from the others, the writer on node2.

use std::time::{Duration, Instant};

use kube::Api;
use model::Volume;

use crate::ledger::{Writer, max_gap};
use crate::observe::{
    NOT_READY_LIMIT, Seen, heal_all, hold, is_ready, isolate, look, one_writer, rejoin,
    taint_out_of_service, untaint, until_in_sync,
};
use crate::{lead_from, until};

/// Long enough for a second writer to appear and fork the history.
const CUT: Duration = Duration::from_secs(90);

/// Starts the writer, moves the leading controller and cuts `victim` off.
/// Returns once the Volume stopped saying Ready.
async fn cut(claim: &str, victim: &str, leader: &str) -> (Writer, Api<Volume>) {
    heal_all().await;
    let writer = Writer::start(claim, "node2").await;
    lead_from(&writer.client, leader).await;
    let volumes: Api<Volume> = Api::all(writer.client.clone());
    until("Ready before the cut", NOT_READY_LIMIT, async || {
        is_ready(&volumes, &writer.volume).await
    })
    .await;
    isolate(victim).await;
    let start = Instant::now();
    // node1 serves the API: a leader there stays, whatever is cut.
    if leader == victim && victim != "node1" {
        let what = "the leader has left the victim";
        until(what, NOT_READY_LIMIT, async || {
            let now = crate::leader(&writer.client).await;
            now.is_some_and(|(_, on)| on != victim)
        })
        .await;
    }
    until("Ready is False", NOT_READY_LIMIT, async || {
        !is_ready(&volumes, &writer.volume).await
    })
    .await;
    println!("stale Ready for {} s", start.elapsed().as_secs());
    until(
        "the cut node has no peer",
        Duration::from_secs(60),
        async || {
            let seen = look(victim, &writer.volume).await;
            seen.is_some_and(|s| s.cut_off())
        },
    )
    .await;
    (writer, volumes)
}

/// The cut node is not the writer's: writes go on with the other two, and
/// the Volume never says Ready until the node is back.
async fn follower(claim: &str, victim: &str, leader: &str) {
    let (writer, volumes) = cut(claim, victim, leader).await;
    let before = writer.count().await;
    hold(CUT, async || {
        assert!(!is_ready(&volumes, &writer.volume).await, "Ready while cut");
        one_writer(&writer.volume).await;
        let seen = look(victim, &writer.volume).await.expect("the resource");
        assert!(!seen.writable(), "the cut node can write: {seen:?}");
    })
    .await;
    let after = writer.count().await;
    assert!(
        after > before + 20,
        "writes stalled: {before} then {after} with two of three nodes"
    );
    println!("longest write stall: {:?}", max_gap(&writer.acks().await));
    rejoin(victim).await;
    until_in_sync(&volumes, &writer.volume, victim).await;
    writer.verify().await;
}

#[tokio::test]
#[ignore = "needs the chaos lane's VMs"]
async fn partition_of_the_tiebreaker_keeps_writing() {
    follower("cut-tie", "node3", "node1").await;
}

/// node1 holds the other copy and the control plane, so only a controller
/// there can still report anything.
#[tokio::test]
#[ignore = "needs the chaos lane's VMs"]
async fn partition_of_the_control_plane_node_keeps_writing() {
    follower("cut-cp", "node1", "node1").await;
}

/// The writer's node keeps running with its pod, and the leading controller.
/// Kubernetes is then told, wrongly, that the node is off, so only DRBD is
/// left to stop a second writer.
#[tokio::test]
#[ignore = "needs the chaos lane's VMs"]
async fn partition_of_the_writers_node_allows_one_writer() {
    let (mut writer, volumes) = cut("cut-writer", "node2", "node2").await;
    let frozen = writer.count().await;
    let old = writer.acks().await;
    let stuck = async |writer: &Writer| {
        let seen = look("node2", &writer.volume).await;
        assert!(
            !seen.as_ref().is_some_and(Seen::writable),
            "the cut node can write: {seen:?}"
        );
    };
    hold(CUT, async || {
        assert!(!is_ready(&volumes, &writer.volume).await, "Ready while cut");
        stuck(&writer).await;
    })
    .await;
    assert_eq!(
        writer.count().await,
        frozen,
        "a write without quorum: {old}"
    );

    let began = Instant::now();
    taint_out_of_service("node2").await;
    writer.spawn("cut-writer-b", "node1").await;
    writer.mounted().await;
    println!("writing on node1 after {} s", began.elapsed().as_secs());
    // The old pod's ledger stays on node2, whatever becomes of the pod.
    let old_writer_silent = async |writer: &Writer| {
        let now = writer.acks_of("node2", "cut-writer").await;
        assert_eq!(now.lines().count(), frozen, "the old writer got an ack");
    };
    hold(Duration::from_secs(30), async || {
        assert!(!is_ready(&volumes, &writer.volume).await, "Ready while cut");
        one_writer(&writer.volume).await;
        old_writer_silent(&writer).await;
    })
    .await;

    rejoin("node2").await;
    until_in_sync(&volumes, &writer.volume, "node2").await;
    // A stale Primary that reconnects is where a late write would slip in.
    hold(Duration::from_secs(30), async || {
        one_writer(&writer.volume).await;
        old_writer_silent(&writer).await;
    })
    .await;
    untaint("node2").await;
    writer.verify().await;
}
