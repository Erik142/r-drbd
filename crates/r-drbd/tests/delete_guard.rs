//! The delete guard names the controller by its `ServiceAccount`. A rename
//! that misses it would refuse every `DeleteVolume`.

use std::path::Path;

fn read(file: &str) -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../deploy/base")
        .join(file);
    std::fs::read_to_string(path).expect(file)
}

fn value<'a>(text: &'a str, key: &str) -> &'a str {
    text.lines()
        .find_map(|l| l.trim().strip_prefix(key))
        .expect(key)
        .trim()
}

#[test]
fn guard_allows_the_controller_service_account() {
    let controller = read("20-controller.yaml");
    let user = format!(
        "'system:serviceaccount:{}:{}'",
        value(&controller, "namespace:"),
        value(&controller, "serviceAccountName:"),
    );
    assert!(read("50-delete-guard.yaml").contains(&user), "{user}");
}
