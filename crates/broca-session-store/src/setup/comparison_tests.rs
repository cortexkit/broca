use super::{aad, compare_payloads, digest, SetupComparison};
use crate::keys::{Cipher, DeploymentKey};

const TOOLS: &[u8] = br#"[{"name":"read"}]"#;
const PLAN: &[u8] = br#"{"tool_items":[]}"#;

cipher_tests!(comparison_rejects_bad_payloads_and_wrong_names);

#[test]
fn encrypted_randomized_payloads_compare_equal() {
    let deployment = DeploymentKey::new(1, &[3; 32]);
    let key = deployment.setup_key();
    let name = key.name(&digest(TOOLS));
    let left = key.cipher.seal_unit(&aad(&name), TOOLS);
    let right = key.cipher.seal_unit(&aad(&name), TOOLS);
    assert_ne!(left, right);
    assert_eq!(
        compare_payloads(&deployment, &name, &left, &right),
        SetupComparison::Equal
    );
}

#[test]
fn encrypted_payloads_do_not_compare_with_wrong_key() {
    let key = DeploymentKey::new(1, &[3; 32]).setup_key();
    let name = key.name(&digest(TOOLS));
    let sealed = key.cipher.seal_unit(&aad(&name), TOOLS);
    let wrong = DeploymentKey::new(1, &[4; 32]);
    assert_eq!(
        compare_payloads(&wrong, &name, &sealed, &sealed),
        SetupComparison::NotEqual
    );
}

fn comparison_rejects_bad_payloads_and_wrong_names(cipher: Cipher) {
    let deployment = DeploymentKey::new(1, &[3; 32]);
    let key = deployment.setup_key_for(cipher).unwrap();
    let tools_name = key.name(&digest(TOOLS));
    let plan_name = key.name(&digest(PLAN));
    let tools = key.cipher.seal_unit(&aad(&tools_name), TOOLS);
    let plan = key.cipher.seal_unit(&aad(&plan_name), PLAN);
    assert_eq!(
        compare_payloads(&deployment, &tools_name, &tools, &plan),
        SetupComparison::NotEqual
    );

    // Both payloads open under the supplied name, but only one derives it.
    let misnamed = key.cipher.seal_unit(&aad(&tools_name), PLAN);
    assert_eq!(
        compare_payloads(&deployment, &tools_name, &tools, &misnamed),
        SetupComparison::NotEqual
    );
    assert_eq!(
        compare_payloads(&deployment, &tools_name, &misnamed, &misnamed),
        SetupComparison::NotEqual
    );
    assert_eq!(
        compare_payloads(&deployment, &tools_name, b"damaged", b"damaged"),
        SetupComparison::NotEqual
    );
}

#[test]
fn encrypted_payloads_compare_after_their_key_loads() {
    let older = DeploymentKey::new(2, &[5; 32]);
    let key = older.setup_key();
    let name = key.name(&digest(TOOLS));
    let left = key.cipher.seal_unit(&aad(&name), TOOLS);
    let right = key.cipher.seal_unit(&aad(&name), TOOLS);

    let deployment = DeploymentKey::new(1, &[3; 32]);
    deployment.set_granted([1, 2, 3].into());
    assert_eq!(
        compare_payloads(&deployment, &name, &left, &right),
        SetupComparison::KeyUnavailable
    );
    assert!(deployment.install(older));
    assert_eq!(
        compare_payloads(&deployment, &name, &left, &right),
        SetupComparison::Equal
    );
}

#[test]
fn one_verified_payload_makes_damage_conclusive_in_either_order() {
    let deployment = DeploymentKey::new(1, &[3; 32]);
    deployment.set_granted([1, 2].into());
    let key = deployment.setup_key();
    let name = key.name(&digest(TOOLS));
    let sealed = key.cipher.seal_unit(&aad(&name), TOOLS);
    let mut damaged = sealed.clone();
    *damaged.last_mut().unwrap() ^= 1;

    for (left, right) in [(&sealed, &damaged), (&damaged, &sealed)] {
        assert_eq!(
            compare_payloads(&deployment, &name, left, right),
            SetupComparison::NotEqual
        );
    }
}

#[test]
fn plain_payloads_compare_without_deployment_keys() {
    let deployment = DeploymentKey::unloaded(1);
    deployment.set_granted([1].into());
    let key = deployment.setup_key_for(Cipher::None).unwrap();
    let name = key.name(&digest(TOOLS));
    let sealed = key.cipher.seal_unit(&aad(&name), TOOLS);
    assert_eq!(
        compare_payloads(&deployment, &name, &sealed, &sealed),
        SetupComparison::Equal
    );
    assert_eq!(
        compare_payloads(&deployment, &name, b"damaged", b"damaged"),
        SetupComparison::NotEqual
    );
}

#[test]
fn invalid_names_do_not_report_an_unavailable_key() {
    let deployment = DeploymentKey::unloaded(1);
    deployment.set_granted([1].into());
    for name in [
        String::new(),
        "../setup".into(),
        "a".repeat(63),
        "a".repeat(65),
        "A".repeat(64),
        "é".repeat(32),
        "plain/".into(),
        format!("plain/plain/{}", "a".repeat(64)),
    ] {
        assert_eq!(
            compare_payloads(&deployment, &name, b"", b""),
            SetupComparison::NotEqual,
            "{name:?}"
        );
    }
}
