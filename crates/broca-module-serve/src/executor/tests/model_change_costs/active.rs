use super::*;

const STANDARD: &str = "test-standard-only";
const OTHER: &str = "test-ultrafast";

async fn costs(rig: &mut TierServeRig, model: &str) -> Value {
    let target = rig.model(model);
    let answer = rig.call(METHOD, json!({"model": target})).await;
    assert_eq!(
        answer.header.ty,
        subc_protocol::FrameType::Response,
        "{}",
        String::from_utf8_lossy(&answer.body)
    );
    tier_reply(&answer)["result"].clone()
}

async fn follow(rig: &mut TierServeRig, id: &str, with_plan: bool) -> String {
    let mut params = json!({"send_id":id,"prompt":"hello"});
    if with_plan {
        params["plan"] = selection_plan(Some(rig.model(STANDARD)));
    }
    tier_run(&rig.call("session.send", params).await)
}

async fn hold_first_request(http: &ResumeHttpFixture) {
    broca_test_support::wait_until("the first provider request is in flight", || {
        std::future::ready(if http.requests.lock().unwrap().len() == 1 {
            Ok(())
        } else {
            Err("expected one request".into())
        })
    })
    .await;
}

async fn assert_missing_send(rig: &TierServeRig, run: &str) {
    let view = rig
        .runtime
        .current_view(&rig.session)
        .await
        .unwrap()
        .unwrap();
    assert!(view.operations.last_send_run.is_none());
    let active = view.operations.run.as_ref().unwrap();
    assert_eq!(active.run_id, run);
    assert!(active.finished.is_none());
    assert!(active.provider_call_started);
    assert_eq!(active.completed_steps, 0);
}

async fn assert_unknown(rig: &mut TierServeRig, run: &str) -> Value {
    // Asking about the same selection isolates the absent send evidence. A different model
    // could already require asking because its reasoning loss is unknown.
    let result = costs(rig, STANDARD).await;
    assert_basis(&result, run);
    assert_eq!(
        result["ask"], true,
        "unmeasured first-request costs: {result}"
    );
    assert!(codes(&result, "next_step").is_empty(), "{result}");
    assert!(codes(&result, "next_run").is_empty(), "{result}");
    result
}

#[tokio::test]
async fn costs_of_a_running_turn_ignore_another_model_in_its_queue() {
    if !costs_child("active::costs_of_a_running_turn_ignore_another_model_in_its_queue") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("model-costs-queued");
    let (release, gate) = tokio::sync::oneshot::channel();
    let http = resume_http_fixture_with_gate(|_| None, Some(gate)).await;
    let mut rig = TierServeRig::start_paid(&root, &http.url).await;
    rig.registry
        .set_plan_admitter(Arc::new(HeadSelectionAdmitter));
    let running = follow(&mut rig, "first", true).await;
    hold_first_request(&http).await;
    assert_missing_send(&rig, &running).await;
    let before = assert_unknown(&mut rig, &running).await;
    assert_eq!(before["current"]["model"], STANDARD);

    let queued_model = rig.model(OTHER);
    let queued = tier_reply(
        &rig.call(
            "session.send",
            json!({
                "send_id":"waiting", "prompt":"different model", "model":queued_model,
                "delivery":"queue", "service_tier":"fast"
            }),
        )
        .await,
    );
    assert_eq!(queued["result"]["state"], "pending", "{queued}");
    let after = costs(&mut rig, STANDARD).await;
    assert_eq!(
        before, after,
        "the queued selection must not affect any cost"
    );
    assert_eq!(http.requests.lock().unwrap().len(), 1);
    release.send(()).unwrap();
    selection_completed(&mut rig, &running).await;
    let queued = queued["result"]["submission_id"]
        .as_str()
        .unwrap()
        .strip_prefix("sub-")
        .unwrap();
    selection_completed(&mut rig, queued).await;
    rig.close().await;
    broca_test_support::remove_rig_dir(&root);
}

#[tokio::test]
async fn costs_of_an_imported_chat_change_when_its_first_step_is_measured() {
    use broca_module::store_import::{ImportCommand, ImportRoots, StoreCommand, StoreOutcome};
    use sha2::Digest as _;
    use subc_protocol::scope::{ScopeKind, ScopeStamp};

    if !costs_child("active::costs_of_an_imported_chat_change_when_its_first_step_is_measured") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("model-costs-import");
    let (release, gate) = tokio::sync::oneshot::channel();
    let http = resume_http_fixture_with_gate(|_| None, Some(gate)).await;
    let owner = "prefrontal";
    let stamp = ScopeStamp::new(
        subc_protocol::Principal::Reserved {
            module_id: owner.into(),
        },
        "imported-costs",
        1,
        ScopeKind::Head,
    )
    .with_owner_authorized(true);
    let (live, vault) = TierServeRig::paid_executor(&root, &http.url).await;
    let mut rig = TierServeRig::start_bound(&root, None, live, None, None, Some(stamp), None).await;
    rig.provider = OPENAI_ALIAS;
    rig.vault = Some(vault);

    let source = root.join("import-source");
    std::fs::create_dir_all(&source).unwrap();
    let path = source.join("head.json");
    let export = serde_json::to_vec(&json!({"info":{"id":"ses_costs"},"messages":[
        {"id":"msg_u1","type":"user","time":{"created":1000},"text":"An older question."},
        {"id":"msg_a1","type":"assistant","time":{"created":2000},
            "content":[{"type":"text","text":"An older answer."}]}
    ]}))
    .unwrap();
    std::fs::write(&path, &export).unwrap();
    let principal = broca_protocol::BindPrincipal::Reserved {
        module_id: owner.into(),
    };
    let imported = rig
        .registry
        .route_store_command(
            &rig.session,
            StoreCommand::Import(Box::new(ImportCommand {
                params: serde_json::from_value(json!({
                    "import_id":"costs", "source":{"harness":"opencode2", "path":path,
                        "session":"ses_costs", "sha256":format!("{:x}", sha2::Sha256::digest(&export))},
                    "origin":{"kind":"import", "source_ref":"fixture:ses_costs"}
                })).unwrap(),
                principal: principal.clone(),
                scope: Some(broca_protocol::SessionScope {
                    owner: principal, scope_ref: "imported-costs".into(), scope_epoch: 1,
                    agent_id_frozen: false, flow_id: None, sender: None, agent_id: None, run_id: None,
                }),
                roots: Arc::new(ImportRoots::new(vec![source.clone()], Some(source))),
                now_ms: broca_core::clock::epoch_millis().unwrap(),
            })),
        )
        .await
        .unwrap();
    assert!(
        matches!(imported, StoreOutcome::Imported(_)),
        "{imported:?}"
    );

    let before = costs(&mut rig, STANDARD).await;
    assert_eq!(before["ask"], false, "{before}");
    assert!(
        before.get("run_id").is_none() && before.get("basis").is_none(),
        "{before}"
    );
    assert!(codes(&before, "next_run").is_empty(), "{before}");
    assert!(http.requests.lock().unwrap().is_empty());

    rig.registry
        .set_plan_admitter(Arc::new(HeadSelectionAdmitter));
    let run = follow(&mut rig, "first", true).await;
    hold_first_request(&http).await;
    assert_missing_send(&rig, &run).await;
    assert_unknown(&mut rig, &run).await;

    release.send(()).unwrap();
    selection_completed(&mut rig, &run).await;
    let after = costs(&mut rig, OTHER).await;
    assert!(after.get("basis").is_none(), "{after}");
    assert_eq!(after["ask"], false, "{after}");
    assert_eq!(
        after["next_run"],
        json!([{"code":"cache_lost","values":{"tokens_at_most":1}}]),
        "{after}"
    );
    rig.close().await;
    broca_test_support::remove_rig_dir(&root);
}

#[tokio::test]
async fn costs_after_restore_do_not_reuse_the_pre_restore_request() {
    if !costs_child("active::costs_after_restore_do_not_reuse_the_pre_restore_request") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("model-costs-restored");
    let http = resume_http_fixture().await;
    let mut rig = TierServeRig::start_paid(&root, &http.url).await;
    rig.registry
        .set_plan_admitter(Arc::new(HeadSelectionAdmitter));
    let run = follow(&mut rig, "before-restore", true).await;
    selection_completed(&mut rig, &run).await;
    let before = costs(&mut rig, OTHER).await;
    assert!(
        codes(&before, "next_run").contains(&"cache_lost"),
        "{before}"
    );
    let bind = rig.session.clone();
    rig.close().await;
    drop(http);

    // A restore commits this marker to clear the pre-restore send evidence. No backup file
    // machinery is needed to reproduce the resulting state for this reader.
    let mut writer = Session::load(
        local_backend(&root),
        SessionAddr(broca_core::session_addr(&bind)),
        &broca_module::store_open::triple(&bind),
        &DeploymentKey::new(1, &[7; 32]),
    )
    .await
    .unwrap();
    writer
        .append(
            &[record::Record::RestoreBoundary(record::RestoreBoundary {
                at_ms: 1_798_000_000_000,
            })],
            true,
        )
        .await
        .unwrap();
    writer.close().await.unwrap();

    let (release, gate) = tokio::sync::oneshot::channel();
    let http = resume_http_fixture_with_gate(|_| None, Some(gate)).await;
    let mut rig = TierServeRig::start_paid(&root, &http.url).await;
    assert_eq!(rig.session, bind);
    let run = follow(&mut rig, "after-restore", false).await;
    hold_first_request(&http).await;
    assert_missing_send(&rig, &run).await;
    assert_unknown(&mut rig, &run).await;
    let changed = costs(&mut rig, OTHER).await;
    assert!(
        codes(&changed, "next_step").is_empty(),
        "old send costs leaked: {changed}"
    );
    release.send(()).unwrap();
    selection_completed(&mut rig, &run).await;
    rig.close().await;
    broca_test_support::remove_rig_dir(&root);
}
