//! What a cluster installed from deploy/ gets: this repository's images, a
//! Talos tag that CI publishes, and replicated data that outlives its claim.

use std::path::Path;

fn read(file: &str) -> String {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    std::fs::read_to_string(root.join(file)).unwrap_or_else(|e| panic!("{file}: {e}"))
}

#[test]
fn no_manifest_pulls_the_upstream_image() {
    for file in [
        "deploy/base/20-controller.yaml",
        "deploy/base/30-agent.yaml",
        "deploy/base/kustomization.yaml",
        "deploy/dev/kustomization.yaml",
        "deploy/talos/kustomization.yaml",
    ] {
        assert!(!read(file).contains("ghcr.io/epheo/r-drbd"), "{file}");
    }
}

#[test]
fn talos_names_a_tag_that_ci_publishes() {
    let overlay = read("deploy/talos/kustomization.yaml");
    assert!(overlay.contains("newTag: talos-latest"), "{overlay}");
    assert!(read("tools/ci/publish.sh").contains("talos-latest"));
}

#[test]
fn replicated_data_is_retained_except_in_ci() {
    let classes = read("deploy/base/40-storageclasses.yaml");
    let replicated = classes
        .split("\n---")
        .find(|d| d.contains("name: r-drbd-replicated\n"))
        .expect("the replicated class");
    assert!(replicated.contains("reclaimPolicy: Retain"), "{replicated}");
    // The lanes delete claims and wait for the volumes to go.
    let ci = read("tools/ci/deploy/kustomization.yaml");
    assert!(
        ci.contains("{op: replace, path: /reclaimPolicy, value: Delete}"),
        "{ci}"
    );
}
