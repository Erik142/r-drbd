use super::*;
use std::collections::BTreeMap;

fn rep(node: &str, id: u8, role: Role) -> model::AssignedReplica {
    model::AssignedReplica {
        node: node.into(),
        pool: (role == Role::Diskful).then(|| format!("p-{node}")),
        node_id: id,
        port: Some(11000),
        address: None,
        role,
    }
}

fn assignment() -> Assignment {
    Assignment {
        replicas: vec![
            rep("n1", 0, Role::Diskful),
            rep("n2", 1, Role::Diskful),
            rep("n3", 2, Role::Tiebreaker),
        ],
        minor: Some(50000),
        secret: Some("s".into()),
        initial_up_to_date_node: Some("n1".into()),
    }
}

fn entry(node: &str, state: &str, quorum: bool, peer_of_n1: &str, in_use: bool) -> ReplicaStatus {
    ReplicaStatus {
        node: node.into(),
        present: true,
        disk_state: Some(state.into()),
        quorum: Some(quorum),
        in_use,
        peers: BTreeMap::from([("n1".to_owned(), peer_of_n1.to_owned())]),
        ..ReplicaStatus::default()
    }
}

fn run(entries: &[ReplicaStatus], attach: &[&str], fresh: &[&str]) -> Result<Vec<String>, String> {
    let a = assignment();
    let attachments: Vec<String> = attach.iter().map(|s| (*s).to_owned()).collect();
    let v = VolumeView {
        name: "v",
        attachments: &attachments,
        assignment: &a,
        entries,
    };
    check("n1", &[v], &|n| fresh.contains(&n))
}

#[test]
fn a_quorate_survivor_that_lost_the_node_proves_it() {
    let e = [
        entry("n1", "UpToDate", false, "Connected", true),
        entry("n2", "UpToDate", true, "Connecting", false),
    ];
    assert_eq!(run(&e, &["n1"], &["n2", "n3"]), Ok(vec!["v".into()]));
}

#[test]
fn a_volume_the_node_does_not_hold_is_ignored() {
    let e = [entry("n2", "UpToDate", true, "Connected", false)];
    assert_eq!(run(&e, &["n2"], &["n2"]), Ok(vec![]));
}

#[test]
fn in_use_counts_without_an_attachment() {
    let e = [entry("n1", "UpToDate", false, "Connected", true)];
    assert!(run(&e, &[], &["n2"]).is_err());
}

#[test]
fn a_survivor_still_connected_to_the_node_does_not_prove_it() {
    let e = [entry("n2", "UpToDate", true, "Connected", false)];
    assert!(run(&e, &["n1"], &["n2"]).is_err());
}

#[test]
fn a_survivor_without_quorum_does_not_prove_it() {
    let e = [entry("n2", "UpToDate", false, "Connecting", false)];
    assert!(run(&e, &["n1"], &["n2"]).is_err());
}

#[test]
fn a_survivor_not_up_to_date_does_not_prove_it() {
    let e = [entry("n2", "Inconsistent", true, "Connecting", false)];
    assert!(run(&e, &["n1"], &["n2"]).is_err());
}

#[test]
fn a_survivor_with_a_stale_agent_does_not_prove_it() {
    let e = [entry("n2", "UpToDate", true, "Connecting", false)];
    assert!(run(&e, &["n1"], &["n3"]).is_err());
}

#[test]
fn the_tiebreaker_is_not_a_copy() {
    let e = [entry("n3", "Diskless", true, "Connecting", false)];
    assert!(run(&e, &["n1"], &["n3"]).is_err());
}

#[test]
fn a_single_copy_is_never_fenced_for() {
    let mut a = assignment();
    a.replicas.truncate(1);
    let att = vec!["n1".to_owned()];
    let v = VolumeView {
        name: "v",
        attachments: &att,
        assignment: &a,
        entries: &[],
    };
    assert!(check("n1", &[v], &|_| true).is_err());
}

fn input() -> Input {
    Input {
        ready: false,
        agent_fresh: false,
        down_for: Some(Duration::from_secs(30)),
        grace: Duration::from_secs(20),
        tainted: false,
        ours: false,
    }
}

const SAFE: &dyn Fn() -> Result<Vec<String>, String> = &|| Ok(vec!["v".into()]);

#[test]
fn a_node_down_past_the_grace_is_fenced() {
    assert_eq!(decide(&input(), SAFE), Step::Fence);
}

#[test]
fn the_grace_is_waited_out_without_a_check() {
    let i = Input {
        down_for: Some(Duration::from_secs(5)),
        ..input()
    };
    let never: &dyn Fn() -> Result<Vec<String>, String> = &|| panic!("checked early");
    assert_eq!(decide(&i, never), Step::Wait(Duration::from_secs(15)));
}

#[test]
fn an_unsafe_volume_blocks() {
    let unsafe_: &dyn Fn() -> Result<Vec<String>, String> = &|| Err("why".into());
    assert_eq!(decide(&input(), unsafe_), Step::Blocked("why".into()));
}

#[test]
fn a_node_holding_nothing_is_left_alone() {
    let none: &dyn Fn() -> Result<Vec<String>, String> = &|| Ok(vec![]);
    assert_eq!(decide(&input(), none), Step::Idle);
}

#[test]
fn a_live_agent_or_a_ready_node_is_not_fenced() {
    let live = Input {
        agent_fresh: true,
        down_for: None,
        ..input()
    };
    assert_eq!(decide(&live, SAFE), Step::Idle);
    let ready = Input {
        ready: true,
        down_for: None,
        ..input()
    };
    assert_eq!(decide(&ready, SAFE), Step::Idle);
}

#[test]
fn an_existing_taint_is_left_alone() {
    let i = Input {
        tainted: true,
        ..input()
    };
    assert_eq!(decide(&i, SAFE), Step::Idle);
}

#[test]
fn only_our_taint_is_removed_when_the_node_is_back() {
    let back = Input {
        ready: true,
        agent_fresh: true,
        down_for: None,
        tainted: true,
        ours: true,
        ..input()
    };
    assert_eq!(decide(&back, SAFE), Step::Unfence);
    let theirs = Input {
        ours: false,
        ..back
    };
    assert_eq!(decide(&theirs, SAFE), Step::Idle);
}
