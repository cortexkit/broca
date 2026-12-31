use super::*;

const CLEAN_VERSION: u64 = (1 << 52) + 1;

struct ModelGate {
    entered: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
}

#[async_trait]
impl broca_session_loop::run::ModelCallReady for ModelGate {
    async fn ready(&self) -> Result<(), broca_protocol::ProviderError> {
        self.entered.notify_one();
        // Returning the permit also lets subsequent readiness checks for this call pass.
        drop(self.release.acquire().await.unwrap());
        Ok(())
    }
}

fn tagged_export() -> Value {
    let mut export: Value = serde_json::from_slice(&export()).unwrap();
    export["messages"][2]["content"][0]["text"] = json!("§44§ Done.");
    export
}

pub(super) async fn completed(rig: &mut Rig, run_id: &Value) {
    broca_test_support::event_timeout(
        "the owner run to finish",
        async {
            while rig.result(1, "run.status", json!({})).await["state"] != "idle" {
                tokio::task::yield_now().await;
            }
        },
        || format!("run {run_id} is still active"),
    )
    .await
    .unwrap();
    let status = rig.result(1, "run.status", json!({"run_id":run_id})).await;
    assert_eq!(status["state"], "completed", "{status}");
}

async fn display(rig: &mut Rig, sample: Option<&Path>) -> (Value, Value, Value) {
    let read = json!({"from_ordinal": 4, "limit": 1});
    let (head, page) = if let Some(dir) = sample {
        std::fs::create_dir_all(dir).unwrap();
        let head = rig.sample(dir, 1, "session.head", "moved", json!({})).await;
        let page = rig.sample(dir, 1, "session.read", "moved", read).await;
        (
            body(head, FrameType::Response)["result"].clone(),
            body(page, FrameType::Response)["result"].clone(),
        )
    } else {
        let head = rig.result(1, "session.head", json!({})).await;
        let page = rig.result(1, "session.read", read).await;
        (head, page)
    };
    let message = &page["messages"][0];
    assert_eq!(message["mid"], "msg_a2", "{page}");
    assert!(message.get("run").is_none(), "{message}");
    (
        head["history_version"].clone(),
        page["history_version"].clone(),
        message["message"]["content"][0]["text"].clone(),
    )
}

fn clean_display() -> (Value, Value, Value) {
    (json!(CLEAN_VERSION), json!(CLEAN_VERSION), json!("Done."))
}

#[tokio::test]
async fn moved_import_display_survives_managed_head_runs() {
    let mut rig = Rig::start("moved-import-display").await;
    *rig.runner.reply_text.lock().unwrap() = Some("§888§ Native reply.");
    rig.bind(1, core(), Some(stamp(core()))).await;
    let params = move_params_with_export(&rig, 0, tagged_export());
    let imported = rig.result(1, "session.import", params).await;
    assert!(imported["list"].is_object(), "{imported}");
    let page = rig.result(1, "session.read", json!({})).await;
    assert_imported_ids(&imported, &page, "messages", "session.read");

    rig.result(1, "session.install_view", json!({"view":view(1)}))
        .await;
    let installed = display(&mut rig, None).await;
    let gate = Arc::new(ModelGate {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Semaphore::new(0),
    });
    *rig.runner.next_model_gate.lock().unwrap() = Some(gate.clone());
    let model = json!({"provider":"stub","model":"m","variant":"synthetic"});
    // Managed compaction turns on numbering without an explicit plan render_tags member.
    let first = first_send(model.clone(), "head");
    let sent = rig.result(1, "session.send", first).await;
    broca_test_support::wait_for(
        "the first model call to be held",
        gate.entered.notified(),
        || sent.to_string(),
    )
    .await;
    let active = rig.result(1, "run.status", json!({})).await;
    assert_eq!(active["state"], "active", "{active}");
    assert_eq!(active["run_id"], sent["run_id"]);
    let during_run = display(&mut rig, None).await;
    gate.release.add_permits(1);
    completed(&mut rig, &sent["run_id"]).await;
    let after_end = display(&mut rig, None).await;

    rig.bind_compactor(3).await;
    let request = json!({"method":"session.apply_view","params":{"view":view(2)}});
    let accepted = body(rig.request(3, request).await, FrameType::Response);
    assert_eq!(accepted, json!({"answer":"accepted"}));
    let next = rig
        .result(
            1,
            "session.send",
            json!({"send_id":"next","prompt":"Continue again.","model":model}),
        )
        .await;
    completed(&mut rig, &next["run_id"]).await;
    let request = json!({"method":"session.applied_view","params":{}});
    let applied = body(rig.request(3, request).await, FrameType::Response);
    assert_eq!(applied["view"]["version"], 2, "{applied}");
    rig.bind(4, Principal::Direct, None).await;
    let map = rig.result(4, "session.tag_map", json!({})).await;
    assert_eq!(map["numbered"], true, "{map}");

    let sample = std::env::var_os("BROCA_MOVED_DISPLAY_SAMPLES_DIR").map(PathBuf::from);
    let after_view = display(&mut rig, sample.as_deref()).await;
    assert_eq!(after_view, clean_display(), "after a later view is applied");
    assert_eq!(installed, after_view, "the installed view");
    assert_eq!(during_run, after_view, "the first run is active");
    assert_eq!(after_end, after_view, "the first run ended");
}

#[tokio::test]
async fn plain_import_cleans_replies_and_raises_display_version() {
    let mut rig = Rig::start("plain-import-display").await;
    rig.bind(1, core(), Some(stamp(core()))).await;
    let mut params = rig.import_params("plain");
    let source = PathBuf::from(params["source"]["path"].as_str().unwrap());
    params["source"]["sha256"] = json!(write_json(&source, &tagged_export()));
    let imported = rig.result(1, "session.import", params).await;
    assert!(imported.get("list").is_none(), "{imported}");
    assert_eq!(display(&mut rig, None).await, clean_display());
    assert_eq!(display(&mut rig, None).await, clean_display());
}
