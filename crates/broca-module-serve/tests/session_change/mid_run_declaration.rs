use super::*;
use sha2::{Digest, Sha256};
use std::{fs, path::PathBuf};

const BEFORE: &str = "session.baseline.before.reply.json";
const AFTER: &str = "session.baseline.after.reply.json";
const REQUEST: &str = "session.baseline.request.json";

fn set() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/samples/mid-run-declaration-v1")
}

fn checksums() -> String {
    ["README.md", AFTER, BEFORE, REQUEST]
        .iter()
        .map(|name| {
            format!(
                "{:x}  {name}\n",
                Sha256::digest(fs::read(set().join(name)).unwrap())
            )
        })
        .collect()
}

fn assert_declaration_change(before: &[u8], after: &[u8]) {
    let mut before: Value = serde_json::from_slice(before).unwrap();
    let after: Value = serde_json::from_slice(after).unwrap();
    assert!(
        before["result"]["baseline"]["session_capabilities"]
            .get("mid_run_apply")
            .is_none(),
        "{before}"
    );
    before["result"]["baseline"]["session_capabilities"]["mid_run_apply"] = true.into();
    assert_eq!(before, after, "the declaration is the only baseline change");
}

#[test]
fn mid_run_declaration_samples_pin_raw_replies() {
    assert_eq!(
        fs::read_to_string(set().join("SHA256SUMS")).unwrap(),
        checksums()
    );
    let request: Value = serde_json::from_slice(&fs::read(set().join(REQUEST)).unwrap()).unwrap();
    assert_eq!(request, json!({"method":"session.baseline", "params":{}}));
    assert_declaration_change(
        &fs::read(set().join(BEFORE)).unwrap(),
        &fs::read(set().join(AFTER)).unwrap(),
    );
}

#[tokio::test]
async fn existing_session_gains_mid_run_apply_at_its_next_request() {
    let owner = || {
        Some(Principal::Reserved {
            module_id: "owner".into(),
        })
    };
    let mut rig = Rig::start("mid-run-declaration-samples").await;
    let _diagnostics = rig.failure_diagnostics();
    // Admit the session as an older build would, then reopen with the shipping declaration.
    let switch = rig.dir.join("test-no-mid-run-declaration");
    fs::write(&switch, b"enabled\n").unwrap();
    rig.bind_as(7, owner()).await;
    rig.registry()
        .set_plan_admitter(Arc::new(Admitter::default()));
    rig.script.push(&[Step::Text("First answer.")]);
    let first = send(
        &mut rig,
        "first",
        Some(plan(&[], "Review the report.")),
        "fake",
    )
    .await;
    assert_eq!(first.header.ty, FrameType::Response, "{first:?}");
    rig.wait_idle().await;
    assert!(rig.registry().stop_and_seal().await);
    fs::remove_file(switch).unwrap();

    let mut rig = rig.restart().await;
    rig.bind_as(7, owner()).await;
    let request = json!({"method":"session.baseline", "params":{}});
    let before = rig.request(7, request.clone()).await;
    assert_eq!(before.header.ty, FrameType::Response, "{before:?}");

    rig.script.push(&[Step::Text("Second answer.")]);
    rig.script.hold_model(true);
    let second = send(&mut rig, "second", None, "fake").await;
    assert_eq!(second.header.ty, FrameType::Response, "{second:?}");
    rig.wait_entered().await;
    let after = rig.request(7, request.clone()).await;
    assert_eq!(after.header.ty, FrameType::Response, "{after:?}");
    assert_declaration_change(&before.body, &after.body);
    rig.script.hold_model(false);
    rig.wait_idle().await;
    rig.finish().await;

    if std::env::var_os("BROCA_RECORD_MID_RUN_DECLARATION").is_some() {
        fs::write(set().join(REQUEST), serde_json::to_vec(&request).unwrap()).unwrap();
        fs::write(set().join(BEFORE), &before.body).unwrap();
        fs::write(set().join(AFTER), &after.body).unwrap();
        fs::write(set().join("SHA256SUMS"), checksums()).unwrap();
        mid_run_declaration_samples_pin_raw_replies();
    }
}
