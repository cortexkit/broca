// What routing answers about a send's service level, followed through `session.send` to the first
// request, the level the run records and the spending it reserves.

/// A send of `tier` (none leaves the level out) on the paid key's model that offers every level
/// this route has.
fn leveled_send(id: &str, tier: Option<&str>) -> serde_json::Value {
    let mut params = serde_json::json!({"prompt":"hello", "send_id":id,
        "model":{"provider":OPENAI_ALIAS, "model":"test-every-tier"},
        "generation":{"max_output_tokens":100}});
    if let Some(tier) = tier {
        params["service_tier"] = tier.into();
    }
    params
}

impl AliasTierRig {
    /// Requests sent, runs started and credentials read so far.
    async fn progress(&self) -> (usize, usize, usize) {
        let runs = self.serve.records().await.iter().filter(|record| {
            matches!(record, broca_session_store::record::Record::RunStart(_))
        }).count();
        (self.http.requests.lock().unwrap().len(), runs, self.vault.scoped_reads().len())
    }

    /// Sends `params` and requires a permanent refusal over the service level that sent nothing,
    /// started no run and read no credential.
    async fn refused_over_its_level(&mut self, label: &str, params: serde_json::Value) {
        let before = self.progress().await;
        let reply = self.serve.call("session.send", params).await;
        assert_eq!(reply.header.ty, subc_protocol::FrameType::Error, "{label}: {}",
            String::from_utf8_lossy(&reply.body));
        let reply = tier_reply(&reply);
        assert_eq!(reply["code"], "open_failed", "{label}: {reply}");
        assert_eq!(reply["detail"]["class"], "permanent", "{label}: {reply}");
        assert!(reply["message"].as_str().unwrap().contains("service tier"), "{label}: {reply}");
        assert_eq!(self.progress().await, before, "{label}");
    }

    /// Sends `params`, waits for the run to complete, and returns its recorded render config and
    /// the body of the one request it sent.
    async fn completed_at(&mut self, label: &str, params: serde_json::Value)
        -> (String, broca_core::RunConfig, Vec<u8>) {
        let sends = self.http.requests.lock().unwrap().len();
        let reply = self.serve.call("session.send", params).await;
        let run = tier_run(&reply);
        selection_completed(&mut self.serve, &run).await;
        let config = self.config(&run).await;
        let requests = self.http.requests.lock().unwrap();
        assert_eq!(requests.len(), sends + 1, "{label}");
        (run, config, requests[sends].body.clone())
    }
}

#[tokio::test]
async fn routing_answers_decide_the_level_through_first_dispatch() {
    use serde_json::{json, Value};

    if !run_catalog_drift_child("routing_answers_decide_the_level_through_first_dispatch") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("tier-answers");
    // asked, decided, answered, applied, sent, input and output rate reserved
    let taken = [
        (None, false, Value::Null, "standard", None, (1, 2)),
        (None, false, json!("standard"), "standard", None, (1, 2)),
        (Some("ultrafast"), false, json!("ultrafast"), "ultrafast", Some("ultrafast"), (3, 4)),
        (Some("ultrafast"), false, json!("fast"), "fast", Some("priority"), (2, 3)),
        (Some("ultrafast"), false, json!("standard"), "standard", Some("default"), (1, 2)),
        (Some("fast"), false, json!("standard"), "standard", Some("default"), (1, 2)),
        (Some("ultrafast"), true, json!("ultrafast"), "ultrafast", Some("ultrafast"), (3, 4)),
        // Flex is cheaper, but reserves at the Standard price.
        (Some("flex"), false, json!("flex"), "flex", Some("flex"), (1, 2)),
    ];
    let budget = budget_request_samples::AdmissionBudget::start(&root, taken.len()).await;
    let rows = vec![openai_alias_row(OPENAI_ALIAS, &["openai"])];
    let mut rig = AliasTierRig::start(&root, rows, Some(&budget)).await;
    let send = |id: String, asked: Option<&str>, decided: bool| {
        let mut params = leveled_send(&id, asked);
        if decided {
            params["route_decision_id"] = "example-decision".into();
        }
        params
    };
    for (index, (asked, decided, answered, applied, sent, reserved)) in taken.into_iter().enumerate() {
        let label = format!("asked {asked:?}, decided {decided}, answered {answered}");
        *rig.routing.answered_tier.lock().unwrap() = Some(answered);
        let (run, config, body) = rig.completed_at(&label, send(format!("taken-{index}"), asked, decided)).await;
        let frozen = config.frozen_render_config;
        assert_eq!(broca_protocol::frozen_requested_service_tier(&frozen), asked, "{label}: {frozen}");
        assert_eq!(broca_protocol::frozen_applied_service_tier(&frozen), Some(applied), "{label}: {frozen}");
        let input = body.len() as u64 / 4;
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body.get("service_tier").and_then(Value::as_str), sent, "{label}: {body}");
        assert_eq!(body["model"], "test-every-tier", "{label}");
        let verdicts = budget.verdicts();
        let step = verdicts.last().unwrap();
        assert_eq!(step.request_id, format!("{run}:step-1"), "{label}");
        let (input_rate, output_rate) = reserved;
        assert_eq!(step.est_cost_nanos, (input * input_rate + 100 * output_rate) * 1_000, "{label}");
    }

    // The last run left a usable routed account, which every refusal below could have reused.
    let verdicts = budget.verdicts().len();
    let mut refused = vec![
        (Some("flex"), false, json!("standard")),
        (Some("flex"), false, json!("fast")),
        (Some("flex"), false, Value::Null),
        (Some("ultrafast"), false, json!("flex")),
        (Some("fast"), false, json!("ultrafast")),
        (Some("standard"), false, json!("fast")),
        (Some("standard"), false, Value::Null),
        (Some("ultrafast"), true, json!("fast")),
        (Some("ultrafast"), true, json!("standard")),
        (Some("ultrafast"), true, Value::Null),
    ];
    refused.extend(["fast", "ultrafast", "priority", "flex", "spot"].map(|level| (None, false, json!(level))));
    for (index, (asked, decided, answered)) in refused.into_iter().enumerate() {
        let label = format!("asked {asked:?}, decided {decided}, answered {answered}");
        *rig.routing.answered_tier.lock().unwrap() = Some(answered);
        rig.refused_over_its_level(&label, send(format!("refused-{index}"), asked, decided)).await;
    }
    assert_eq!(budget.verdicts().len(), verdicts, "a refused send reserves nothing");
    budget.finish().await;
    rig.close(&root).await;
}

/// An answer routing never gave is an outage, not a refused level: the same Flex send goes on
/// with the preceding account.
#[tokio::test]
async fn a_routing_outage_still_reuses_the_account_for_a_leveled_send() {
    if !run_catalog_drift_child("a_routing_outage_still_reuses_the_account_for_a_leveled_send") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("tier-answer-outage");
    let mut rig = AliasTierRig::start(&root, vec![openai_alias_row(OPENAI_ALIAS, &["openai"])], None).await;
    rig.completed_at("routed", leveled_send("routed", None)).await;
    *rig.routing.answered_tier.lock().unwrap() = Some("standard".into());
    rig.refused_over_its_level("answered", leveled_send("answered", Some("flex"))).await;

    rig.routing.unavailable.store(true, std::sync::atomic::Ordering::Relaxed);
    let (_, config, body) = rig.completed_at("outage", leveled_send("outage", Some("flex"))).await;
    let decision = config.auth_selection.unwrap().account_decision.unwrap();
    assert_eq!(decision.path, broca_records::record::ACCOUNT_DECISION_UNREACHABLE);
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["service_tier"], "flex");
    rig.close(&root).await;
}

/// Routing that declares no service levels refuses every send that names one, itself or through
/// the saved plan, without being asked for an account and without the preceding account. A send
/// that names none asks as before, and never reads routing's description for it.
#[tokio::test]
async fn routing_without_service_tiers_refuses_named_levels_and_keeps_tierless_sends() {
    use serde_json::json;
    use std::sync::atomic::Ordering::Relaxed;

    if !run_catalog_drift_child("routing_without_service_tiers_refuses_named_levels_and_keeps_tierless_sends") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    for planned in [false, true] {
        let root = fresh_vault_root("tier-unaware-routing");
        let mut rig = AliasTierRig::start(&root, vec![openai_alias_row(OPENAI_ALIAS, &["openai"])], None).await;
        let mut first = leveled_send("first", None);
        if planned {
            let model = json!({"provider":OPENAI_ALIAS, "model":"test-every-tier", "service_tier":"flex"});
            first["plan"] = selection_plan(Some(model));
        } else {
            rig.routing.tierless.store(true, Relaxed);
        }
        let (_, config, _) = rig.completed_at("first", first).await;
        assert_eq!(broca_protocol::frozen_applied_service_tier(&config.frozen_render_config),
            Some(if planned { "flex" } else { "standard" }));
        assert_eq!(rig.routing.tier_probes.load(Relaxed), usize::from(planned));

        rig.routing.tierless.store(true, Relaxed);
        if planned {
            rig.refused_over_its_level("saved plan", leveled_send("later", None)).await;
        } else {
            for tier in ["flex", "standard"] {
                rig.refused_over_its_level(tier, leveled_send(tier, Some(tier))).await;
            }
            let probes = rig.routing.tier_probes.load(Relaxed);
            rig.completed_at("tierless", leveled_send("tierless", None)).await;
            assert_eq!(rig.routing.tier_probes.load(Relaxed), probes);
        }
        let asked = rig.routing.requests.lock().unwrap().clone();
        assert_eq!(asked.len(), if planned { 1 } else { 2 }, "only the completed sends asked routing");
        assert_eq!(asked[0]["params"].get("service_tier"), planned.then(|| json!("flex")).as_ref());
        rig.close(&root).await;
    }
}

/// While routing's description can't be read, a nonstandard level goes on only at the level
/// routing approved for that same account; anything else is refused as an outage.
#[tokio::test]
async fn an_unreadable_routing_description_never_sends_an_unapproved_level() {
    use std::sync::atomic::Ordering::Relaxed;

    if !run_catalog_drift_child("an_unreadable_routing_description_never_sends_an_unapproved_level") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("tier-unreadable-routing");
    let mut rig = AliasTierRig::start(&root, vec![openai_alias_row(OPENAI_ALIAS, &["openai"])], None).await;
    let (_, config, body) = rig.completed_at("approved", leveled_send("approved", Some("flex"))).await;
    let frozen = config.frozen_render_config;
    assert_eq!(broca_protocol::frozen_requested_service_tier(&frozen), Some("flex"));
    assert_eq!(broca_protocol::frozen_applied_service_tier(&frozen), Some("flex"));
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["service_tier"], "flex");
    rig.routing.tiers_unreadable.store(true, Relaxed);

    let before = rig.progress().await;
    let reply = rig.serve.call("session.send", leveled_send("unapproved", Some("ultrafast"))).await;
    let reply = tier_reply(&reply);
    assert_eq!(reply["code"], "account_selection_refused", "{reply}");
    assert_eq!(reply["detail"]["class"], "transient", "{reply}");
    assert_eq!(rig.progress().await, before);

    let (_, _, body) = rig.completed_at("same level", leveled_send("same", Some("flex"))).await;
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["service_tier"], "flex");
    // That run reused the account without asking routing, so it approves nothing further.
    let before = rig.progress().await;
    let reply = rig.serve.call("session.send", leveled_send("again", Some("flex"))).await;
    assert_eq!(tier_reply(&reply)["code"], "account_selection_refused");
    assert_eq!(rig.progress().await, before);
    rig.close(&root).await;
}

/// A provider that borrows OpenAI's catalog rows gets their prices, never their levels, whether
/// its credential is an API key or a gateway's.
#[tokio::test]
async fn borrowed_rows_and_gateways_with_priced_modes_offer_no_level() {
    use serde_json::json;

    if !run_catalog_drift_child("borrowed_rows_and_gateways_with_priced_modes_offer_no_level") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    for method in ["apikey", "gateway"] {
        let root = fresh_vault_root("tier-borrowed-rows");
        let mut row = openai_alias_row("example-gateway", &["openai"]);
        row["auth_method"] = json!(method);
        let mut rig = AliasTierRig::start(&root, vec![row], None).await;
        for tier in ["fast", "ultrafast", "priority", "flex", "spot"] {
            let mut params = leveled_send(tier, Some(tier));
            params["model"]["provider"] = json!("example-gateway");
            let reply = rig.serve.call("session.send", params).await;
            assert_unsupported_tier(&reply);
        }
        rig.assert_unsent(0).await;
        rig.close(&root).await;
    }
}
