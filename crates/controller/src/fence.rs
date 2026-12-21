//! Automatic fencing of a dead node (opt in): the standard non-graceful
//! shutdown taint, `node.kubernetes.io/out-of-service`, set for the operator
//! so a pod holding a volume there restarts elsewhere without a manual step.
//!
//! The taint evicts every pod on the node, so the rule is strict: the node
//! is NotReady and its agent Lease stale for a grace period, and for each
//! volume attached there a surviving diskful replica is UpToDate, has
//! quorum and sees the node disconnected. DRBD then cannot let the node
//! write (`on-no-quorum suspend-io`), whether it is dead or only cut off.
//! The controller removes its own taint when the node and its agent are
//! back, and never touches a taint it did not set.

use std::time::Duration;

use k8s_openapi::api::core::v1::{Node, Taint};
use kube::api::{Patch, PatchParams};
use kube::{Api, ResourceExt};
use model::{Assignment, ReplicaStatus, Role, Volume};
use serde_json::json;
use tracing::{debug, info, warn};

use crate::{Ctx, Memory};

pub const TAINT_KEY: &str = "node.kubernetes.io/out-of-service";
pub const TAINT_VALUE: &str = "nodeshutdown";
pub const TAINT_EFFECT: &str = "NoExecute";
/// Set on a Node the controller tainted; the value is the leader's identity.
pub const FENCED_BY: &str = "r-drbd.io/fenced-by";
/// Default for Config::fence_grace.
pub const GRACE: Duration = Duration::from_secs(20);

pub mod reason {
    pub const NODE_FENCED: &str = "NodeFenced";
    pub const NODE_UNFENCED: &str = "NodeUnfenced";
    pub const FENCE_BLOCKED: &str = "FenceBlocked";
}

/// One Volume as the check sees it.
#[derive(Debug)]
pub struct VolumeView<'a> {
    pub name: &'a str,
    pub attachments: &'a [String],
    pub assignment: &'a Assignment,
    pub entries: &'a [ReplicaStatus],
}

/// Whether fencing `node` is safe for every volume that is attached or in
/// use there; the first reason it is not otherwise. Ok holds the names of
/// the volumes the node holds, which may be none.
pub fn check(
    node: &str,
    volumes: &[VolumeView<'_>],
    fresh: &dyn Fn(&str) -> bool,
) -> Result<Vec<String>, String> {
    let mut held = Vec::new();
    for v in volumes {
        let in_use = v.entries.iter().any(|e| e.node == node && e.in_use);
        if !v.attachments.iter().any(|a| a == node) && !in_use {
            continue;
        }
        let diskful = |n: &str| {
            v.assignment
                .replicas
                .iter()
                .any(|r| r.node == n && r.role == Role::Diskful)
        };
        if v.assignment
            .replicas
            .iter()
            .filter(|r| r.role == Role::Diskful)
            .count()
            < 2
        {
            return Err(format!("{} has a single copy", v.name));
        }
        let proven = v.entries.iter().any(|e| {
            e.node != node
                && diskful(&e.node)
                && fresh(&e.node)
                && e.disk_state.as_deref() == Some("UpToDate")
                && e.quorum == Some(true)
                && e.peers.get(node).is_some_and(|s| s != "Connected")
        });
        if !proven {
            return Err(format!(
                "{}: no fresh UpToDate replica with quorum reports {node} disconnected",
                v.name
            ));
        }
        held.push(v.name.to_owned());
    }
    Ok(held)
}

/// What the pass knows about one node.
#[derive(Debug)]
pub struct Input {
    pub ready: bool,
    pub agent_fresh: bool,
    /// How long it has been NotReady with a stale agent.
    pub down_for: Option<Duration>,
    pub grace: Duration,
    /// The out-of-service taint is on the node.
    pub tainted: bool,
    /// The taint carries our annotation.
    pub ours: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    Idle,
    /// The condition holds but not for long enough.
    Wait(Duration),
    /// The node is down and fencing it is safe for these volumes.
    Fence,
    /// Fencing would be needed but is not provably safe.
    Blocked(String),
    /// Our taint stays on a node that is back.
    Unfence,
}

/// `check` is lazy: it runs only once the node has been down for the grace.
pub fn decide(i: &Input, check: &dyn Fn() -> Result<Vec<String>, String>) -> Step {
    if i.ready && i.agent_fresh {
        return if i.ours { Step::Unfence } else { Step::Idle };
    }
    let Some(down) = i.down_for else {
        return Step::Idle;
    };
    if i.tainted {
        return Step::Idle;
    }
    if down < i.grace {
        return Step::Wait(i.grace.saturating_sub(down));
    }
    match check() {
        Ok(held) if held.is_empty() => Step::Idle,
        Ok(_) => Step::Fence,
        Err(why) => Step::Blocked(why),
    }
}

fn is_ours(t: &Taint) -> bool {
    t.key == TAINT_KEY && t.effect == TAINT_EFFECT
}

/// One pass over the nodes; returns the earliest timer it needs.
pub(crate) async fn reconcile_all(ctx: &Ctx<'_>, memory: &mut Memory) -> Option<Duration> {
    let nodes = ctx.stores.nodes.state();
    let now = std::time::Instant::now();
    memory
        .down_since
        .retain(|n, _| nodes.iter().any(|x| x.name_any() == *n));
    let volumes = ctx.stores.volumes.state();
    let mut next: Option<Duration> = None;
    for node in &nodes {
        let name = node.name_any();
        let ready = crate::store::node_ready(node);
        let agent_fresh = ctx.stores.agent_fresh(&name);
        if ready || agent_fresh {
            memory.down_since.remove(&name);
        } else {
            memory.down_since.entry(name.clone()).or_insert(now);
        }
        let taints = node.spec.as_ref().and_then(|s| s.taints.as_deref());
        let tainted = taints.is_some_and(|t| t.iter().any(is_ours));
        let ours = tainted
            && node
                .annotations()
                .get(FENCED_BY)
                .is_some_and(|v| !v.is_empty());
        let input = Input {
            ready,
            agent_fresh,
            down_for: memory.down_since.get(&name).map(|t| now - *t),
            grace: ctx.cfg.fence_grace,
            tainted,
            ours,
        };
        let step = decide(&input, &|| check_node(ctx, &volumes, &name));
        if !matches!(step, Step::Blocked(_)) {
            memory.fence_blocked.remove(&name);
        }
        match step {
            Step::Idle => {}
            Step::Wait(d) => next = Some(next.map_or(d, |n| n.min(d))),
            Step::Blocked(why) => blocked(ctx, memory, node, why).await,
            Step::Fence => fence(ctx, node).await,
            Step::Unfence => unfence(ctx, node).await,
        }
    }
    next
}

fn check_node(
    ctx: &Ctx<'_>,
    volumes: &[std::sync::Arc<Volume>],
    node: &str,
) -> Result<Vec<String>, String> {
    let names: Vec<String> = volumes.iter().map(|v| v.name_any()).collect();
    let views: Vec<VolumeView<'_>> = volumes
        .iter()
        .zip(&names)
        .filter_map(|(v, name)| {
            Some(VolumeView {
                name,
                attachments: &v.spec.attachments,
                assignment: v.spec.assignment.as_ref()?,
                entries: v.status.as_ref().map_or_default(|s| s.replicas.as_slice()),
            })
        })
        .collect();
    // An attached volume that is not assigned yet has nothing to lose.
    check(node, &views, &|n| ctx.stores.agent_fresh(n))
}

async fn blocked(ctx: &Ctx<'_>, memory: &mut Memory, node: &Node, why: String) {
    let name = node.name_any();
    if memory.fence_blocked.get(&name) == Some(&why) {
        return;
    }
    warn!(node = name, why, "not fencing the dead node");
    crate::warning_event(
        ctx.client,
        node,
        reason::FENCE_BLOCKED,
        &format!("not setting {TAINT_KEY}: {why}"),
    )
    .await;
    memory.fence_blocked.insert(name, why);
}

async fn patch(ctx: &Ctx<'_>, node: &Node, taints: Vec<Taint>, by: Option<&str>) -> bool {
    let name = node.name_any();
    let body = json!({
        "metadata": {
            "resourceVersion": node.metadata.resource_version,
            "annotations": { FENCED_BY: by },
        },
        "spec": { "taints": (!taints.is_empty()).then_some(taints) },
    });
    let api: Api<Node> = Api::all(ctx.client.clone());
    match api
        .patch(&name, &PatchParams::default(), &Patch::Merge(&body))
        .await
    {
        Ok(_) => true,
        Err(kube::Error::Api(s)) if s.is_conflict() || s.is_not_found() => {
            debug!(node = name, "node changed under the taint patch; retrying");
            false
        }
        Err(e) => {
            warn!(node = name, error = %e, "patching the node taint failed");
            false
        }
    }
}

async fn fence(ctx: &Ctx<'_>, node: &Node) {
    let mut taints = node
        .spec
        .as_ref()
        .and_then(|s| s.taints.clone())
        .unwrap_or_default();
    taints.push(Taint {
        key: TAINT_KEY.into(),
        value: Some(TAINT_VALUE.into()),
        effect: TAINT_EFFECT.into(),
        time_added: None,
    });
    if patch(ctx, node, taints, Some(&ctx.cfg.identity)).await {
        let name = node.name_any();
        info!(node = name, "node is down and its volumes are safe: fenced");
        crate::event(
            ctx.client,
            node,
            reason::NODE_FENCED,
            &format!("set {TAINT_KEY}; pods with volumes here restart elsewhere"),
        )
        .await;
    }
}

async fn unfence(ctx: &Ctx<'_>, node: &Node) {
    let mut taints = node
        .spec
        .as_ref()
        .and_then(|s| s.taints.clone())
        .unwrap_or_default();
    taints.retain(|t| !is_ours(t));
    if patch(ctx, node, taints, None).await {
        let name = node.name_any();
        info!(
            node = name,
            "node is back: removed the out-of-service taint"
        );
        crate::event(
            ctx.client,
            node,
            reason::NODE_UNFENCED,
            &format!("removed {TAINT_KEY}"),
        )
        .await;
    }
}

#[cfg(test)]
mod tests;
