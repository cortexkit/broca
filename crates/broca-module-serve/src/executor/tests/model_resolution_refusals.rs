use super::*;
use broca_module_serve::account_routing::ListingCache;
use broca_subc::vault::ScopedList;
use serde_json::{json, Value};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use tokio::sync::oneshot;

const PROVIDER: &str = "example-gateway";
const KEY: &str = "apikey:example-gateway";
const MODEL: &str = "resume-drift";
const MISSING_MODEL: &str = "example-missing-model";

fn listing(has_key: bool) -> ScopedList {
    serde_json::from_value(json!({
        "credentials": has_key.then(|| json!({
            "id":KEY, "type":"apikey", "categories":["llm-gateway"], "serves":["anthropic"],
            "state":"active", "record_version":1, "operations":["read", "list"],
            "auth_method":"gateway", "provider_ids":[PROVIDER],
        })).into_iter().collect::<Vec<_>>(),
        "grants":1, "grant_tuples":[], "view":"example-view",
    }))
    .unwrap()
}

fn list_from_vault(daemon: &CapturingVaultDaemon, has_key: bool) {
    daemon.record.lock().unwrap().listing = Some(ListingReply::Listed {
        listing: Arc::new(listing(has_key)),
        release: None,
    });
}

async fn send(rig: &mut TierServeRig, id: &str, model: &str) -> Frame {
    rig.call(
        "session.send",
        json!({
            "prompt":format!("Example prompt {id}"), "send_id":id,
            "model":{"provider":PROVIDER,"model":model},
        }),
    )
    .await
}

/// A subscription stays open across runs. Keep just the refused run's frames, not those of
/// the running turn it queued behind.
async fn refused_stream(rig: &mut TierServeRig, run_id: &str) -> Vec<Frame> {
    let corr = rig.corr + 1;
    let request = Frame::build(
        FrameType::Request,
        Flags::new(false, Priority::Interactive, false),
        7,
        1,
        corr,
        serde_json::to_vec(&json!({"method":"session.subscribe","params":{"from":"start"}}))
            .unwrap(),
    )
    .unwrap();
    subc_transport::write_frame(&mut rig.writer, &request)
        .await
        .unwrap();
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let mut frames = Vec::new();
        loop {
            let frame = subc_transport::read_frame(&mut rig.reader)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(frame.header.corr, corr);
            if frame.header.ty == FrameType::Response {
                continue;
            }
            let body = tier_reply(&frame);
            assert_eq!(frame.header.ty, FrameType::StreamData, "{body}");
            let unit = &body["unit"];
            if frames.is_empty() && (unit["type"] != "run_started" || unit["run_id"] != run_id) {
                continue;
            }
            frames.push(frame);
            if unit["type"] == "run_finished" {
                return frames;
            }
        }
    })
    .await
    .expect("the refused run ends on the subscription")
}

fn record(case: &str, replies: &[(&str, &Frame)], frames: &[Frame]) {
    if let Some(dir) = std::env::var_os("BROCA_MODEL_REFUSAL_SAMPLES") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        for (name, reply) in replies {
            std::fs::write(dir.join(format!("{case}.{name}.reply.json")), &reply.body).unwrap();
        }
        let mut lines = Vec::new();
        for frame in frames {
            lines.extend_from_slice(&frame.body);
            lines.push(b'\n');
        }
        std::fs::write(
            dir.join(format!("{case}.session.subscribe.frames.jsonl")),
            lines,
        )
        .unwrap();
    }
}

fn assert_run_error(error: &Value, code: &str, detail: &Value) {
    assert_eq!(error["provider_code"], code, "{error}");
    assert_eq!(error["class"], "permanent", "{error}");
    assert_eq!(error["detail"], *detail, "{error}");
}

#[tokio::test]
async fn model_refusal_samples_follow_the_queued_run_and_the_chat_can_continue() {
    if !run_catalog_drift_child(
        "model_resolution_refusals::model_refusal_samples_follow_the_queued_run_and_the_chat_can_continue",
    ) {
        return;
    }
    let _catalog = install_drift_revision(false, 1024);
    for (code, model) in [
        ("provider_not_signed_in", MODEL),
        ("model_unknown", MISSING_MODEL),
    ] {
        let root = fresh_vault_root(code);
        let (release, gate) = oneshot::channel();
        let http = resume_http_fixture_with_gate(|_| None, Some(gate)).await;
        let vault = CapturingVaultDaemon::start(&root).await;
        vault.record.lock().unwrap().credential_replies.insert(
            KEY.into(),
            [json!({"result": {
                "payload":"example-key".as_bytes(), "record_version":1, "credential_id":KEY,
                "hosts":["127.0.0.1"], "base_url":http.url.trim_end_matches("/v1"),
                "auth":{"header":"authorization", "scheme":"bearer"},
            }})]
            .into(),
        );
        let executor = executor_with_vault_addressing(
            &root,
            &vault,
            Duration::from_secs(2),
            Arc::new(ListingCache::default()),
            supervised_broca_identity(),
        )
        .await;
        let vault_access = executor.vault.clone().unwrap();
        list_from_vault(&vault, true);
        assert_eq!(
            refresh_listing(&vault_access)
                .await
                .unwrap()
                .credentials
                .len(),
            1
        );
        let mut rig = TierServeRig::start_with_executor(&root, executor).await;
        let first = tier_run(&send(&mut rig, "first", MODEL).await);
        let queued = send(&mut rig, "queued", model).await;
        let pending = tier_reply(&queued);
        assert_eq!(pending["result"]["state"], "pending", "{pending}");
        let queued_id = pending["result"]["submission_id"].as_str().unwrap();
        let refused_run = queued_id.strip_prefix("sub-").unwrap();
        if code == "provider_not_signed_in" {
            list_from_vault(&vault, false);
            assert!(refresh_listing(&vault_access)
                .await
                .unwrap()
                .credentials
                .is_empty());
        }
        release.send(()).unwrap();
        let (status, result) = rig.ended(refused_run).await;
        let receipt = rig
            .call("session.send_status", json!({"send_id":"queued"}))
            .await;
        assert_eq!(
            tier_reply(&receipt),
            json!({"result":{
                "state":"finished", "run_id":refused_run, "reason":"error",
            }})
        );
        let detail = json!({"provider":PROVIDER,"model":model,"class":"permanent"});
        for reply in [&status, &result] {
            assert_eq!(reply.header.ty, FrameType::Response);
            let body = tier_reply(reply);
            assert_eq!(body["result"]["state"], "error", "{body}");
            assert_run_error(&body["result"]["error"], code, &detail);
        }
        let refused = send(&mut rig, "refused", model).await;
        let refusal = tier_reply(&refused);
        assert_eq!(refused.header.ty, FrameType::Error, "{refusal}");
        assert_eq!(refusal["code"], code, "{refusal}");
        assert_eq!(refusal["detail"], detail, "{refusal}");
        let head = rig.call("session.head", json!({})).await;
        let head_body = tier_reply(&head);
        assert_eq!(
            head_body["result"]["last_run_state"]["run_id"], first,
            "{head_body}"
        );
        assert_eq!(
            head_body["result"]["last_run_state"]["state"], "completed",
            "{head_body}"
        );
        assert!(
            head_body["result"].get("last_run_error").is_none(),
            "{head_body}"
        );
        let read = tier_reply(&rig.call("session.read", json!({})).await);
        let history = read["result"]["messages"]
            .as_array()
            .expect("the chat's history remains readable");
        assert_eq!(
            history.len(),
            2,
            "queued and refused sends are not delivered: {read}"
        );
        assert_eq!(http.requests.lock().unwrap().len(), 1);

        if code == "provider_not_signed_in" {
            list_from_vault(&vault, true);
            assert_eq!(
                refresh_listing(&vault_access)
                    .await
                    .unwrap()
                    .credentials
                    .len(),
                1
            );
        }
        let next = tier_run(&send(&mut rig, "next", MODEL).await);
        let (_, answered) = rig.ended(&next).await;
        let answered = tier_reply(&answered);
        assert_eq!(answered["result"]["state"], "completed", "{answered}");
        assert_eq!(
            answered["result"]["final_message"]["text"], "done",
            "{answered}"
        );
        {
            let requests = http.requests.lock().unwrap();
            assert_eq!(requests.len(), 2);
            let continued = String::from_utf8_lossy(&requests[1].body);
            assert!(continued.contains("Example prompt first"), "{continued}");
            assert!(continued.contains("Example prompt next"), "{continued}");
        }

        let frames = refused_stream(&mut rig, refused_run).await;
        let units: Vec<_> = frames
            .iter()
            .map(|frame| tier_reply(frame)["unit"].clone())
            .collect();
        let [started, stopped, finished] = units.as_slice() else {
            panic!("{units:?}")
        };
        assert_eq!(started["type"], "run_started");
        assert_eq!(started["submission_id"], queued_id);
        assert_eq!(stopped["type"], "error");
        assert_run_error(&stopped["error"], code, &detail);
        assert_eq!(finished["type"], "run_finished");
        assert_eq!(finished["run_id"], refused_run);
        assert_eq!(finished["reason"], "error");
        record(
            code,
            &[
                ("session.send", &refused),
                ("session.send_status", &receipt),
                ("run.status", &status),
                ("run.result", &result),
                ("session.head", &head),
            ],
            &frames,
        );
        rig.close().await;
        vault.assert_healthy();
        drop(vault);
        std::fs::remove_dir_all(&root).unwrap();
    }
}

#[tokio::test]
async fn unread_vault_and_unloaded_catalog_do_not_prove_a_model_refusal() {
    if !run_catalog_drift_child(
        "model_resolution_refusals::unread_vault_and_unloaded_catalog_do_not_prove_a_model_refusal",
    ) {
        return;
    }
    let _catalog = install_catalog(Arc::new(broca_catalog::CatalogCache::empty()));
    let root = fresh_vault_root("model-refusal-catalog-unloaded");
    let vault = CapturingVaultDaemon::start(&root).await;
    let (executor, access) = executor_with_listing(&root, &vault).await;
    assert!(broca_catalog::catalog().is_err());
    let upload = serde_json::from_value(json!({
        "model": {"provider_module_id": PROVIDER, "model_id": MODEL}, "input": [],
    }))
    .unwrap();
    assert!(matches!(
        executor.media_profile(&upload).await,
        Err(RunError::Transient(_))
    ));
    assert!(
        vault.requests().is_empty(),
        "the catalog did not establish provider absence"
    );

    let _catalog = install_drift_revision(false, 1024);
    vault.record.lock().unwrap().listing = Some(ListingReply::Locked);
    assert!(refresh_listing(&access).await.is_none());
    let mut rig = TierServeRig::start_with_executor(&root, executor).await;
    let response = send(&mut rig, "list-refused", MODEL).await;
    assert_vault_transient(&response);

    rig.close().await;
    vault.assert_healthy();
    drop(vault);
    std::fs::remove_dir_all(&root).unwrap();

    let root = fresh_vault_root("model-refusal-vault-loading");
    let vault = CapturingVaultDaemon::start(&root).await;
    let (executor, access) = executor_with_listing(&root, &vault).await;
    let release = Arc::new(tokio::sync::Notify::new());
    vault.record.lock().unwrap().listing = Some(ListingReply::Listed {
        listing: Arc::new(listing(false)),
        release: Some(release.clone()),
    });
    let mut rig = TierServeRig::start_with_executor(&root, executor).await;
    let response = send(&mut rig, "first-list", MODEL).await;
    assert_vault_transient(&response);
    broca_test_support::wait_until("vault list is in progress", || async {
        methods(&vault.requests())
            .contains(&"credential.list_scoped")
            .then_some(())
            .ok_or_else(|| "the vault has not received the list yet".into())
    })
    .await;
    let response = send(&mut rig, "list-still-loading", MODEL).await;
    assert_vault_transient(&response);
    assert!(access.listing.get().is_none());
    release.notify_one();
    broca_test_support::wait_until("vault list was cached", || async {
        access
            .listing
            .get()
            .map(|_| ())
            .ok_or_else(|| "the vault list is still loading".into())
    })
    .await;
    rig.close().await;
    vault.assert_healthy();
    drop(vault);
    std::fs::remove_dir_all(&root).unwrap();
}

async fn executor_with_listing(
    root: &std::path::Path,
    vault: &CapturingVaultDaemon,
) -> (LiveLoopExecutor, Arc<VaultAuth>) {
    let executor = executor_with_vault_addressing(
        root,
        vault,
        Duration::from_secs(2),
        Arc::new(ListingCache::default()),
        supervised_broca_identity(),
    )
    .await;
    let access = executor.vault.clone().unwrap();
    (executor, access)
}

fn assert_vault_transient(frame: &Frame) {
    let body = tier_reply(frame);
    assert_eq!(frame.header.ty, FrameType::Error, "{body}");
    assert_eq!(body["code"], "transient", "{body}");
    assert_eq!(body["detail"]["class"], "transient", "{body}");
    assert_eq!(body["detail"]["cause"], "credentials_unavailable", "{body}");
}

#[derive(Default)]
struct ChangedPlacement(std::sync::atomic::AtomicUsize);

#[async_trait::async_trait]
impl broca_module_serve::account_routing::RoutingTransport for ChangedPlacement {
    async fn request(&self, body: Vec<u8>) -> broca_module_serve::account_routing::RoutingReply {
        let request: Value = serde_json::from_slice(&body).unwrap();
        match request["method"].as_str() {
            Some("route.account_release") => panic!("a disputed placement cannot be released"),
            Some("route.account_for") => {}
            _ => return Ok(Ok(br#"{"result":{}}"#.to_vec())),
        }
        if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
            return OpenAiPlatformRouting::default().request(body).await;
        }
        Ok(Err(br#"{"code":"account_unservable","detail":{"reason":"spending_placement_changed","retry_after_s":30}}"#.to_vec()))
    }
}

#[tokio::test]
async fn spending_placement_changed_on_immediate_and_queued_sends() {
    if !run_catalog_drift_child(
        "model_resolution_refusals::spending_placement_changed_on_immediate_and_queued_sends",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("placement-changed");
    let (release, gate) = oneshot::channel();
    let http = resume_http_fixture_with_gate(|_| None, Some(gate)).await;
    let (live, vault) = TierServeRig::paid_executor(&root, &http.url).await;
    let router = Arc::new(ChangedPlacement::default());
    let live = live.with_routing(Arc::new(RoutingClient::new(
        router.clone(),
        Default::default(),
    )));
    let mut rig = TierServeRig::start_with_executor(&root, live).await;
    rig.provider = OPENAI_ALIAS;
    tier_run(&rig.send("first", None).await);
    let queued = tier_reply(&rig.send("queued", None).await);
    assert_eq!(queued["result"]["state"], "pending", "{queued}");
    let run = queued["result"]["submission_id"]
        .as_str()
        .unwrap()
        .strip_prefix("sub-")
        .unwrap();
    release.send(()).unwrap();
    let (status, result) = rig.ended(run).await;
    let direct = rig.send("immediate", None).await;
    let body = tier_reply(&direct);
    assert_eq!(direct.header.ty, FrameType::Error, "{body}");
    assert_eq!(body["code"], "account_selection_final");
    assert_eq!(body["detail"]["class"], "permanent");
    assert_eq!(body["detail"]["cause"], "spending_placement_changed");
    assert_eq!(body["detail"]["routing_detail"]["retry_after_s"], 30);
    assert!(body["detail"].get("retry_after_s").is_none());
    let receipt = tier_reply(
        &rig.call("session.send_status", json!({"send_id":"queued"}))
            .await,
    );
    assert_eq!(receipt["result"]["state"], "not_delivered", "{receipt}");
    assert_eq!(receipt["result"]["reason"], "start_refused");
    assert_eq!(
        receipt["result"]["detail"]["cause"],
        "spending_placement_changed"
    );
    let frames = refused_stream(&mut rig, run).await;
    let errors: Vec<_> = frames
        .iter()
        .map(|f| tier_reply(f)["unit"].clone())
        .filter(|v| v["type"] == "error")
        .collect();
    assert_eq!(errors.len(), 1);
    for error in [
        &tier_reply(&status)["result"]["error"],
        &tier_reply(&result)["result"]["error"],
        &errors[0]["error"],
    ] {
        assert_eq!(error["provider_code"], "account_selection_final");
        assert_eq!(error["cause"], "spending_placement_changed");
    }
    assert_eq!(router.0.load(Ordering::SeqCst), 3);
    assert_eq!(http.requests.lock().unwrap().len(), 1);
    rig.close().await;
    vault.assert_healthy();
    drop(vault);
    std::fs::remove_dir_all(&root).unwrap();
}

#[derive(Default)]
struct SignedOutRouting(std::sync::atomic::AtomicBool);

#[async_trait::async_trait]
impl broca_module_serve::account_routing::RoutingTransport for SignedOutRouting {
    async fn request(&self, body: Vec<u8>) -> broca_module_serve::account_routing::RoutingReply {
        let body: Value = serde_json::from_slice(&body).unwrap();
        if body["method"] != "route.account_for" {
            return Ok(Ok(br#"{"result":{}}"#.to_vec()));
        }
        assert_eq!(body["params"]["provider"], "anthropic");
        self.0.store(true, Ordering::SeqCst);
        Ok(Err(
            br#"{"code":"auth_required","message":"Sign in to continue","detail":{}}"#.to_vec(),
        ))
    }
}

#[tokio::test]
async fn catalog_provider_needing_a_login_still_pauses_for_sign_in() {
    if !run_catalog_drift_child(
        "model_resolution_refusals::catalog_provider_needing_a_login_still_pauses_for_sign_in",
    ) {
        return;
    }
    let _catalog = install_drift_revision(false, 1024);
    let root = fresh_vault_root("catalog-provider-auth-required");
    let vault = CapturingVaultDaemon::start(&root).await;
    let (executor, access) = executor_with_listing(&root, &vault).await;
    // The cached row identifies the configured sign-in; routing says it can't currently serve
    // the run. The paused run must record that decision without reading any secret.
    let rows = listed_credentials([("apikey:anthropic", "apikey:anthropic")]);
    vault.record.lock().unwrap().listing = Some(ListingReply::Listed {
        listing: rows.get().unwrap().0,
        release: None,
    });
    assert!(refresh_listing(&access)
        .await
        .unwrap()
        .credentials
        .iter()
        .any(|row| row.id == "apikey:anthropic"));
    let routing = Arc::new(SignedOutRouting::default());
    let executor = executor.with_routing(Arc::new(RoutingClient::new(
        routing.clone(),
        Default::default(),
    )));
    let mut rig = TierServeRig::start_with_executor(&root, executor).await;
    let send = rig
        .call(
            "session.send",
            json!({
                "prompt":"Example prompt", "send_id":"login", "auth":{"method":"apikey"},
                "model":{"provider":"anthropic","model":MODEL},
            }),
        )
        .await;
    let run = tier_run(&send);
    let (status, _) = rig.ended(&run).await;
    let body = tier_reply(&status);
    assert_eq!(body["result"]["state"], "paused", "{body}");
    assert_eq!(body["result"]["reason"], "auth_required", "{body}");
    assert_eq!(
        body["result"]["auth"]["routing_code"], "auth_required",
        "{body}"
    );
    assert!(routing.0.load(Ordering::SeqCst));
    assert!(vault.scoped_reads().is_empty());
    rig.close().await;
    vault.assert_healthy();
    drop(vault);
    std::fs::remove_dir_all(&root).unwrap();
}
