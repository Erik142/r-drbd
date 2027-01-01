//! A workload that keeps a write ledger: it appends a record to the volume,
//! fsyncs it, and only then notes it as acknowledged on the node's own disk,
//! which the test reads over ssh whatever happens to the cluster network.

use std::collections::BTreeSet;
use std::time::Duration;

use k8s_openapi::api::core::v1::{PersistentVolumeClaim, Pod};
use kube::api::{DeleteParams, PostParams};
use kube::{Api, Client};
use model::{Role, Volume};
use serde_json::json;

use crate::{VGS, create_claim, delete_pod, env, on, ready_volume, until};

const ACKS: &str = "/var/tmp/chaos-acks";
/// A record is acknowledged as "seq pod nanoseconds". The leading newline
/// fences off a record torn by a fault.
const SCRIPT: &str = r#"i=0; while true; do
  if [ -e /acks/stop ]; then sleep 1; continue; fi
  i=$((i+1))
  if printf '\n%s %s\n' "$i" "$HOSTNAME" >> /data/log && sync /data/log; then
    echo "$i $HOSTNAME $(date +%s%N)" >> /acks/log
  fi
  sleep 0.2
done"#;

/// The records of `acks` that `data` does not hold.
pub(crate) fn lost<'a>(acks: &'a str, data: &str) -> Vec<&'a str> {
    let held: BTreeSet<&str> = data.lines().collect();
    acks.lines()
        .filter_map(|l| l.rsplit_once(' '))
        .map(|(record, _)| record)
        .filter(|record| !held.contains(record))
        .collect()
}

/// The longest wait between two acknowledgements.
pub(crate) fn max_gap(acks: &str) -> Duration {
    let times: Vec<u64> = acks
        .lines()
        .filter_map(|l| l.rsplit_once(' ')?.1.parse().ok())
        .collect();
    let gaps = times.windows(2).map(|w| w[1].saturating_sub(w[0]));
    Duration::from_nanos(gaps.max().unwrap_or(0))
}

pub(crate) struct Writer {
    pub(crate) client: Client,
    pub(crate) claim: String,
    pub(crate) volume: String,
    pub(crate) minor: u32,
    /// Each pod that has written, with its node; the last one still runs.
    pods: Vec<(String, String)>,
    /// Where the running pod's volume is mounted on its node.
    mount: String,
}

impl Writer {
    /// A replicated volume with data on node1 and node2, node3 its
    /// tiebreaker, written from `node`.
    pub(crate) async fn start(claim: &str, node: &str) -> Self {
        let client = Client::try_default().await.expect("a cluster");
        let namespace = env("R_DRBD_CHAOS_NS");
        create_claim(&client, &namespace, claim).await;
        let mut writer = Self {
            client: client.clone(),
            claim: claim.to_owned(),
            volume: String::new(),
            minor: 0,
            pods: Vec::new(),
            mount: String::new(),
        };
        writer.spawn(claim, node).await;
        let volume = ready_volume(&client, &namespace, claim).await;
        writer.volume = volume.metadata.name.expect("a name");
        let assignment = volume.spec.assignment.expect("an assignment");
        writer.minor = assignment.minor.expect("a minor");
        assert!(
            assignment
                .replicas
                .iter()
                .any(|r| r.node == "node3" && r.role == Role::Tiebreaker),
            "node3 is not the tiebreaker: {:?}",
            assignment.replicas
        );
        writer.mounted().await;
        writer.progress(20).await;
        writer
    }

    /// A pod on `node` that writes the claim; it may not start right away.
    pub(crate) async fn spawn(&mut self, name: &str, node: &str) {
        let pods: Api<Pod> = Api::namespaced(self.client.clone(), &env("R_DRBD_CHAOS_NS"));
        let pod = serde_json::from_value(json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": name},
            "spec": {
                "nodeSelector": {"kubernetes.io/hostname": node},
                "terminationGracePeriodSeconds": 1,
                "containers": [{"name": "c", "image": env("R_DRBD_CHAOS_IMAGE"),
                    "command": ["sh", "-c", SCRIPT],
                    // For the hostPath, which SELinux keeps from others.
                    "securityContext": {"privileged": true},
                    "volumeMounts": [{"name": "d", "mountPath": "/data"},
                                     {"name": "acks", "mountPath": "/acks"}]}],
                "volumes": [
                    {"name": "d", "persistentVolumeClaim": {"claimName": self.claim}},
                    {"name": "acks", "hostPath":
                        {"path": format!("{ACKS}/{name}"), "type": "DirectoryOrCreate"}}],
            },
        }))
        .expect("a pod");
        pods.create(&PostParams::default(), &pod)
            .await
            .expect("create the writer");
        self.pods.push((node.to_owned(), name.to_owned()));
    }

    fn running(&self) -> &(String, String) {
        self.pods.last().expect("a writer")
    }

    /// Waits for the running pod to acknowledge, and notes its mount.
    pub(crate) async fn mounted(&mut self) {
        let (node, name) = self.running().clone();
        let what = format!("{name} writes on {node}");
        until(&what, Duration::from_mins(10), async || {
            !self.acks_of(&node, &name).await.is_empty()
        })
        .await;
        let pods: Api<Pod> = Api::namespaced(self.client.clone(), &env("R_DRBD_CHAOS_NS"));
        let pod = pods.get(&name).await.expect("the writer");
        let uid = pod.metadata.uid.expect("a uid");
        self.mount = format!(
            "/var/lib/kubelet/pods/{uid}/volumes/kubernetes.io~csi/{}/mount",
            self.volume
        );
    }

    pub(crate) fn mount(&self) -> &str {
        &self.mount
    }

    pub(crate) async fn acks_of(&self, node: &str, pod: &str) -> String {
        let script = format!("cat {ACKS}/{pod}/log 2>/dev/null || true");
        on(node, &["sh", "-c", &script]).await
    }

    /// What the running pod has had acknowledged.
    pub(crate) async fn acks(&self) -> String {
        let (node, pod) = self.running();
        self.acks_of(node, pod).await
    }

    pub(crate) async fn count(&self) -> usize {
        self.acks().await.lines().count()
    }

    pub(crate) async fn progress(&self, more: usize) {
        let want = self.count().await + more;
        until("writes go on", Duration::from_mins(5), async || {
            self.count().await >= want
        })
        .await;
    }

    /// Every acknowledged write of every pod must be on the volume, and both
    /// replicas the same bytes. Deletes the pod and the claim.
    pub(crate) async fn verify(self) {
        let (node, pod) = self.running().clone();
        self.progress(10).await;
        on(&node, &["touch", &format!("{ACKS}/{pod}/stop")]).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        let mut acks = String::new();
        for (node, pod) in &self.pods {
            acks += &self.acks_of(node, pod).await;
        }
        let data = on(&node, &["cat", &format!("{}/log", self.mount)]).await;
        let missing = lost(&acks, &data);
        println!("acknowledged writes: {}", acks.lines().count());
        assert!(
            missing.is_empty(),
            "{} acknowledged writes lost, first {:?}",
            missing.len(),
            missing.first()
        );
        let namespace = env("R_DRBD_CHAOS_NS");
        delete_pod(&self.client, &namespace, &pod).await;
        self.copies_equal().await;
        delete_claim(&self.client, &namespace, &self.claim).await;
    }

    async fn copies_equal(&self) {
        let volumes: Api<Volume> = Api::all(self.client.clone());
        until("detached", Duration::from_mins(5), async || {
            let v = volumes.get(&self.volume).await.expect("the volume");
            v.spec.attachments.is_empty()
        })
        .await;
        let mut sums = Vec::new();
        for (node, vg) in VGS {
            // Short of the end, where each copy keeps its own DRBD metadata.
            let script = format!(
                "dd if=/dev/{vg}/{} bs=1M count=1000 iflag=direct status=none | sha256sum",
                self.volume
            );
            sums.push(on(node, &["sh", "-c", &script]).await);
        }
        assert_eq!(sums[0], sums[1], "the copies differ");
    }
}

/// Deletes the claim and waits for its Volume, which frees the pool space.
pub(crate) async fn delete_claim(client: &Client, namespace: &str, name: &str) {
    let claims: Api<PersistentVolumeClaim> = Api::namespaced(client.clone(), namespace);
    let volumes: Api<Volume> = Api::all(client.clone());
    let claim = claims.get(name).await.expect("the claim");
    let volume = claim.spec.and_then(|s| s.volume_name).expect("a volume");
    claims
        .delete(name, &DeleteParams::default())
        .await
        .expect("delete the claim");
    until("the Volume is gone", Duration::from_mins(5), async || {
        matches!(volumes.get_opt(&volume).await, Ok(None))
    })
    .await;
}
