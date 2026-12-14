use super::*;
use broca_core::LeaseStore as _;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::session::Session;

#[path = "../../common/head_cut.rs"]
mod native_head_cut;

async fn mark(rig: &Rig, first: u64) {
    let leases = broca_core::session_leases(&rig.dir);
    let key = broca_core::lease_key_for(&rig.key);
    let _lease = broca_test_support::wait_until("the fixture's session lease", || async {
        leases.acquire(&key).map_err(|error| error.to_string())
    })
    .await;
    let mut store = Session::load(
        LocalBackend::for_state_root(rig.dir.join(broca_records::SESSION_STORAGE_DIR), &rig.dir),
        SessionAddr(broca_core::session_addr(&rig.key)),
        &SessionTriple {
            project_root: rig.key.project_root.display().to_string(),
            harness: rig.key.harness.clone(),
            session: rig.key.session.clone(),
        },
        &DeploymentKey::new(1, &[7; 32]),
    )
    .await
    .unwrap();
    native_head_cut::mark(&mut store, &rig.key, first)
        .await
        .unwrap();
    store.close().await.unwrap();
}

async fn capture(rig: &mut Rig, name: &str) -> Value {
    let reply = rig
        .request(1, json!({"method":"session.head", "params":{}}))
        .await;
    assert_eq!(
        reply.header.ty,
        FrameType::Response,
        "{}",
        String::from_utf8_lossy(&reply.body)
    );
    if let Some(dir) = std::env::var_os("BROCA_HEAD_CUT_SAMPLES") {
        let dir = PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(name), &reply.body).unwrap();
    }
    serde_json::from_slice::<Value>(&reply.body).unwrap()["result"].clone()
}

#[tokio::test]
async fn head_cut_tracks_the_native_marker_without_cutting_reads() {
    let mut unviewed = Rig::start("head-cut-no-view", vec![text_step("a1", "plain reply")]).await;
    unviewed.send("plain", "plain input", None).await;
    unviewed.bind_session(1, core()).await;
    let plain = capture(&mut unviewed, "no-view.json").await;
    assert_eq!(plain["first_ordinal"], 1);
    assert!(plain.get("cut").is_none());

    let mut rig = Rig::start(
        "head-cut",
        vec![
            text_step("a1", "first reply"),
            text_step("a2", "second reply"),
            text_step("a3", "third reply"),
        ],
    )
    .await;
    rig.send("r1", "first input", Some(compacting_plan())).await;
    for (run, text) in [("r2", "second input"), ("r3", "third input")] {
        rig.send(
            run,
            text,
            Some(SendPlan {
                manifest: None,
                ..compacting_plan()
            }),
        )
        .await;
    }
    rig.bind_session(1, core()).await;
    let bound = rig
        .bind(
            2,
            provider(),
            Some([("compaction-runner".into(), "v1".into())].into()),
        )
        .await;
    assert_eq!(bound.header.ty, FrameType::Response);
    let entries = rig
        .answered(
            2,
            "session.entries",
            json!({"select":{"by":"after"},"detail":"full"}),
        )
        .await;
    let before = capture(&mut rig, "before-cut.json").await;
    assert_eq!(before["first_ordinal"], 1);
    assert!(before.get("cut").is_none());
    let read = json!({"from_ordinal":1, "limit":10});
    let old_page = rig.result(1, "session.read", read.clone()).await;

    for (first, file) in [(3_u64, "after-cut.json"), (5, "advanced-cut.json")] {
        mark(&rig, first).await;
        let head = capture(&mut rig, file).await;
        let last_hidden = &entries["entries"][(first - 2) as usize];
        assert_eq!(last_hidden["ordinal"], first - 1);
        assert_eq!(head["first_ordinal"], first);
        assert_eq!(
            head["cut"],
            json!({
                "mid":last_hidden["mid"], "digest":last_hidden["digest"], "written_at":last_hidden["written_at"],
            })
        );
        for field in ["incarnation", "history_version", "last_ordinal"] {
            assert_eq!(head[field], before[field], "{field}");
        }
        let page = rig.result(1, "session.read", read.clone()).await;
        assert_eq!(page["messages"], old_page["messages"]);
    }
}
