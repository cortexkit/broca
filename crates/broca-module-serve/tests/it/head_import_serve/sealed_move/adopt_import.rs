//! The first person to write in an imported chat must not need a dummy turn from its owner.

use super::*;
use broca_session_store::keys::{Cipher, DeploymentKey};

fn app() -> Principal {
    Principal::Reserved {
        module_id: "occipital".into(),
    }
}

fn adoption() -> Value {
    let mut plan = head_plan();
    plan["senders"] = json!([{"module":"occipital","idle_start":true}]);
    plan["model"]["variant"] = json!("synthetic");
    plan["compaction_item"]["preset"] = json!("head");
    json!({"send_id":"open", "plan":plan, "retention_policy":{
        "keep":"forever", "archive_after_days":0, "backup":true, "request_dumps":false
    }})
}

async fn installed(tag: &str) -> Rig {
    install(Rig::start(tag).await).await
}

async fn install(mut rig: Rig) -> Rig {
    rig.bind(1, core(), Some(stamp(core()))).await;
    let params = move_params(&rig, 0);
    rig.result(1, "session.import", params).await;
    rig.result(
        1,
        "session.install_view",
        json!({"view":view(1), "tag_checkpoint":44}),
    )
    .await;
    rig.bind(2, app(), None).await;
    rig
}

async fn close(mut rig: Rig) -> PathBuf {
    let dir = rig.dir.clone();
    rig.writer.shutdown().await.unwrap();
    (&mut rig._serve).await.unwrap().unwrap();
    assert!(rig.registry.stop_and_seal().await);
    rig.remove_on_drop = false;
    drop(rig);
    dir
}

async fn reopen(rig: Rig) -> Rig {
    let dir = close(rig).await;
    let mut rig = Rig::open(dir).await;
    rig.bind(1, core(), Some(stamp(core()))).await;
    rig.bind(2, app(), None).await;
    rig
}

async fn check_app(rig: &mut Rig, allowed: bool) {
    let head = rig.result(2, "session.head", json!({})).await;
    let modes = head["sender"]["modes"].as_array();
    assert_eq!(
        modes.is_some_and(|m| m.contains(&json!("idle_start"))),
        allowed,
        "{head}"
    );
}

async fn check_adopted_store(rig: &Rig, cipher: Cipher) {
    let key = rig
        .registry
        .resolve_session_address(
            &broca_protocol::BindIdentity::new("", "runner", "head"),
            None,
            None,
        )
        .await
        .unwrap();
    let runtime = rig.registry.store_runtime().unwrap();
    let session = runtime.current_view(&key).await.unwrap().unwrap();
    assert_eq!(session.head().cipher(), cipher);
    assert!(session
        .head()
        .features
        .iter()
        .any(|name| name == broca_records::floor::ADOPT_IMPORT_FEATURE));
}

mod the_app_can_start_the_first_turn_after_adoption {
    use super::*;

    #[tokio::test]
    async fn plain() {
        app_starts_first_turn("adopt-import-plain", Cipher::None).await;
    }

    #[tokio::test]
    async fn encrypted() {
        app_starts_first_turn("adopt-import-encrypted", Cipher::XChaCha20Poly1305).await;
    }
}

async fn app_starts_first_turn(tag: &str, cipher: Cipher) {
    let message = json!({"send_id":"from-app", "prompt":"First words from the person."});
    let deployment = DeploymentKey::new(1, &[7; 32]).creating(cipher);
    let mut rig =
        install(Rig::start_with_deployment(tag, Duration::from_millis(100), deployment).await)
            .await;
    check_app(&mut rig, false).await;
    assert_eq!(
        rig.refused(2, "session.send", message.clone()).await,
        "scope_owner_mismatch"
    );
    // A previous installation can already hold this import, but not its opening plan.
    let mut rig = reopen(rig).await;
    let before = rig.result(1, "session.read", json!({})).await;
    let mut request = adoption();
    // The owner applies only the plan. The import already determined the storage policy.
    request.as_object_mut().unwrap().remove("retention_policy");
    let reply = rig.result(1, "session.adopt", request.clone()).await;
    assert_eq!(reply["owner_bound"], true);
    assert_eq!(reply["last_ordinal"], 4);
    check_app(&mut rig, true).await;
    let after = rig.result(1, "session.read", json!({})).await;
    assert_eq!(before["messages"].as_array().unwrap().len(), 4);
    assert_eq!(before["messages"], after["messages"]);
    assert!(rig.runner.calls.lock().unwrap().is_empty());
    assert!(rig.runner.setups.lock().unwrap().is_empty());
    let mut rig = reopen(rig).await;
    assert_eq!(rig.result(1, "session.adopt", request.clone()).await, reply);
    check_adopted_store(&rig, cipher).await;
    check_app(&mut rig, true).await;
    assert_eq!(rig.admitter.0.load(std::sync::atomic::Ordering::SeqCst), 0);
    *rig.runner.reply_text.lock().unwrap() = Some("A complete synthetic reply.");
    let sent = rig.result(2, "session.send", message).await;
    assert_eq!(sent["delivered"]["as"], "turn", "{sent}");
    imported_display::completed(&mut rig, &sent["run_id"]).await;
    {
        let calls = rig.runner.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        let rendered = serde_json::to_string(&calls[0]).unwrap();
        for expected in [
            "Look.",
            "Done.",
            "Destination system.",
            "First words from the person.",
        ] {
            assert!(rendered.contains(expected), "missing {expected}");
        }
    }
    assert_eq!(rig.result(1, "session.adopt", request).await, reply);
}

#[tokio::test]
#[ignore = "writes synthetic chats for a previous release to read"]
async fn write_adopt_import_rollback_chats() {
    let out = PathBuf::from(std::env::var_os("BROCA_ROLLBACK_OUT").unwrap());
    std::fs::create_dir_all(&out).unwrap();
    for (name, cipher) in [
        ("adopt_import_plain", Cipher::None),
        ("adopt_import_encrypted", Cipher::XChaCha20Poly1305),
    ] {
        let dir = out.join(name);
        std::fs::create_dir(&dir).unwrap();
        let deployment = DeploymentKey::new(1, &[7; 32]).creating(cipher);
        let mut rig =
            install(Rig::open_with_deployment(dir, Duration::from_millis(100), deployment).await)
                .await;
        let before = rig.result(1, "session.read", json!({})).await;
        let mut request = adoption();
        request.as_object_mut().unwrap().remove("retention_policy");
        let reply = rig.result(1, "session.adopt", request).await;
        assert_eq!(reply["owner_bound"], true);
        assert_eq!(reply["last_ordinal"], 4);
        check_app(&mut rig, true).await;
        check_adopted_store(&rig, cipher).await;
        assert_eq!(
            rig.result(1, "session.read", json!({})).await["messages"],
            before["messages"]
        );
        assert!(rig.runner.calls.lock().unwrap().is_empty());
        close(rig).await;
    }
}

#[tokio::test]
async fn the_first_plan_must_match_the_import_and_its_owner() {
    let mut rig = installed("adopt-import-checks").await;
    let request = adoption();
    rig.bind(3, stranger(), Some(stamp(core()))).await;
    assert_eq!(
        rig.refused(3, "session.adopt", request.clone()).await,
        "scope_owner_mismatch"
    );
    assert_eq!(rig.admitter.0.load(std::sync::atomic::Ordering::SeqCst), 0);
    let before = rig.result(1, "session.head", json!({})).await;
    // Applying a plan cannot change where the import is stored.
    let mut unbacked = request.clone();
    unbacked["retention_policy"]["backup"] = json!(false);
    assert_eq!(
        rig.refused(1, "session.adopt", unbacked).await,
        "backup_unsupported"
    );
    check_app(&mut rig, false).await;
    for (item, field) in [
        ("model", "model"),
        ("model", "variant"),
        ("compaction_item", "preset"),
    ] {
        let mut changed = request.clone();
        changed["plan"][item][field] = json!("other");
        assert_eq!(
            rig.refused(1, "session.adopt", changed).await,
            "move_model_mismatch"
        );
        assert_eq!(rig.result(1, "session.head", json!({})).await, before);
        check_app(&mut rig, false).await;
    }
    let reply = rig.result(1, "session.adopt", request.clone()).await;
    let mut changed = request.clone();
    changed["plan"]["compaction_item"]["preset"] = json!("other");
    assert_eq!(
        rig.refused(1, "session.adopt", changed.clone()).await,
        "send_id_reuse"
    );
    changed["send_id"] = json!("changed");
    assert_eq!(rig.refused(1, "session.adopt", changed).await, "plan_drift");
    let mut same = request;
    same["send_id"] = json!("another");
    assert_eq!(rig.result(1, "session.adopt", same).await, reply);
    assert!(rig.runner.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn adoption_with_a_matching_policy_keeps_the_imports_storage() {
    let mut rig = installed("adopt-inherit").await;
    let request = adoption();
    let reply = rig.result(1, "session.adopt", request.clone()).await;
    check_app(&mut rig, true).await;
    let mut rig = reopen(rig).await;
    assert_eq!(rig.result(1, "session.adopt", request).await, reply);
    check_app(&mut rig, true).await;
    assert!(rig.runner.calls.lock().unwrap().is_empty());
}

/// Capture the same service replies that a coordinator sees, including one retry after restart.
#[tokio::test]
async fn adoption_replies_and_capability() {
    let mut rig = installed("adopt-samples").await;
    rig.bind(3, stranger(), Some(stamp(core()))).await;
    let mut request = adoption();
    request.as_object_mut().unwrap().remove("retention_policy");
    async fn call(rig: &mut Rig, channel: u16, name: &str, params: Value) -> Frame {
        capture(rig, channel, name, "session.adopt", params).await
    }
    let describe = capture(&mut rig, 1, "00-capabilities", "role.describe", json!({})).await;
    let described = body(describe, FrameType::Response);
    let capabilities = described["result"]["capabilities"].as_array().unwrap();
    for group in ["adopt", "plans", "adopt_import"] {
        assert!(capabilities.contains(&json!(group)), "{group}");
    }
    let denied = call(&mut rig, 3, "01-other-owner", request.clone()).await;
    assert_eq!(
        body(denied, FrameType::Error)["code"],
        "scope_owner_mismatch"
    );
    let mut other = request.clone();
    other["plan"]["model"]["model"] = json!("other");
    let mismatch = call(&mut rig, 1, "02-other-model", other.clone()).await;
    assert_eq!(
        body(mismatch, FrameType::Error)["code"],
        "move_model_mismatch"
    );
    let first = call(&mut rig, 1, "03-accepted", request.clone()).await;
    assert_eq!(
        body(first.clone(), FrameType::Response)["result"]["owner_bound"],
        true
    );
    let mut rig = reopen(rig).await;
    let retry = call(&mut rig, 1, "04-repeated", request).await;
    assert_eq!(retry.header.ty, FrameType::Response);
    assert_eq!(retry.body, first.body);
    other["send_id"] = json!("another");
    let conflict = call(&mut rig, 1, "05-plan-exists", other).await;
    assert_eq!(body(conflict, FrameType::Error)["code"], "plan_drift");
    assert!(rig.runner.calls.lock().unwrap().is_empty());
}

async fn capture(rig: &mut Rig, channel: u16, name: &str, method: &str, params: Value) -> Frame {
    if let Some(dir) = std::env::var_os("BROCA_ADOPT_IMPORT_SAMPLES") {
        rig.sample(Path::new(&dir), channel, method, name, params)
            .await
    } else {
        rig.request(channel, json!({"method":method, "params":params}))
            .await
    }
}
