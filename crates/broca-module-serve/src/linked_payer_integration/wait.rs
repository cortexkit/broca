use super::*;

#[tokio::test]
async fn billing_owner_waits_before_routing_and_times_out_at_sixty_seconds() {
    if !run_catalog_drift_child(
        "linked_payer_integration::wait::billing_owner_waits_before_routing_and_times_out_at_sixty_seconds",
    ) || !broca_module::billing_owner::bills_linked_chats() {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    for expires in [false, true] {
        parent_wait(expires).await;
    }
}

async fn parent_wait(expires: bool) {
    let root = fresh_vault_root(if expires {
        "payer-timeout"
    } else {
        "payer-restored"
    });
    let service = Service::new(usize::MAX);
    let budget = budget_request_samples::AdmissionBudget::start_linked(
        &root,
        if expires { 1 } else { 2 },
        service.describer.clone(),
    )
    .await;
    let mut row = openai_alias_row(OPENAI_ALIAS, &["openai"]);
    row["charge_basis"] = json!("metered_api");
    row["charge_basis_source"] = json!("override");
    list_rows(&budget.listing, vec![row], "linked-payment");
    let vault = CapturingVaultDaemon::start(&root).await;
    let http = resume_http_fixture_with_response(|headers| {
        headers
            .lines()
            .next()
            .unwrap()
            .contains("/responses ")
            .then(|| (200, CHATGPT_TIER_REPLY.to_owned()))
    })
    .await;
    let routing = Arc::new(OpenAiPlatformRouting::default());
    let now = broca_core::clock::epoch_millis().unwrap();
    let clock_path = root.join("test-clock");
    let write_clock = |now| std::fs::write(&clock_path, json!({"now_ms":now}).to_string()).unwrap();
    write_clock(now);
    let retention = Arc::new(
        broca_module::retention::RetentionService::new(
            &root,
            Arc::new(broca_core::FileLeaseStore::new(root.join("leases"))),
        )
        .unwrap(),
    );
    let clock = retention.clock.clone();
    let executor = alias_executor(&root, &vault, budget.listing.clone(), &http.url)
        .await
        .with_routing(Arc::new(
            broca_module_serve::account_routing::RoutingClient::new(
                routing.clone(),
                Default::default(),
            ),
        ))
        .with_spend_budget(budget.client.clone())
        .with_clock(clock.clone());
    let mut serve = TierServeRig::start_bound_with_service(
        &root,
        None,
        executor,
        None,
        None,
        Some(service.stamp()),
        Some(retention),
        Some(service.clone()),
    )
    .await;
    serve
        .registry
        .set_plan_admitter(Arc::new(HeadSelectionAdmitter));
    let first = serve.call("session.send", json!({
        "prompt":"first summary", "send_id":"initial",
        "plan":selection_plan(Some(json!({"provider":OPENAI_ALIAS, "model":"test-ultrafast"}))),
        "generation":{"max_output_tokens":100},
    })).await;
    let result = tier_reply(&ended(&mut serve, &tier_run(&first)).await);
    assert_eq!(result["result"]["state"], "completed", "{result}");
    let before = service.seen.load(Ordering::SeqCst);
    service.stamp.lock().unwrap().parent_state = Some(ParentState::Pending);
    let reply = tier_reply(
        &serve
            .call(
                "session.send",
                json!({"prompt":"next summary", "send_id":"waits"}),
            )
            .await,
    );
    let submission = reply["result"]["submission_id"]
        .as_str()
        .expect("send waits on its own receipt");
    let run = submission.strip_prefix("sub-").unwrap();
    assert_eq!(service.seen.load(Ordering::SeqCst), before + 1);
    let assert_not_paid = || {
        assert_eq!(routing.requests.lock().unwrap().len(), 1);
        assert_eq!(budget.verdicts().len(), 1);
        assert_eq!(http.requests.lock().unwrap().len(), 1);
    };
    assert_not_paid();
    if expires {
        write_clock(now + 59_999);
        clock.refresh().unwrap();
        let status = tier_reply(
            &serve
                .call("session.send_status", json!({"send_id":"waits"}))
                .await,
        );
        assert_ne!(status["result"]["state"], "not_delivered", "{status}");
        assert_not_paid();
        write_clock(now + 60_000);
    } else {
        service.stamp.lock().unwrap().parent_state = Some(ParentState::Linked);
        write_clock(now + 1_000);
    }
    clock.refresh().unwrap();
    let result = tier_reply(&ended(&mut serve, run).await);
    if expires {
        assert_eq!(
            result["result"]["error"]["provider_code"], "scope_parent_pending",
            "{result}"
        );
        assert_eq!(result["result"]["error"]["class"], "transient", "{result}");
        let status = tier_reply(
            &serve
                .call("session.send_status", json!({"send_id":"waits"}))
                .await,
        );
        assert_eq!(status["result"]["state"], "not_delivered", "{status}");
        assert_eq!(
            status["result"]["reason"], "scope_parent_pending",
            "{status}"
        );
        assert_not_paid();
    } else {
        assert_eq!(result["result"]["state"], "completed", "{result}");
        assert_eq!(http.requests.lock().unwrap().len(), 2);
        assert_eq!(budget.verdicts().len(), 2);
    }
    budget.finish().await;
    serve.close().await;
}
