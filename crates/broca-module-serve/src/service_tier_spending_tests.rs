// What a paid run's service level does after admission: a catalog that changes under it, and a
// provider that refuses it.

const FIREWORKS: &str = "fireworks-ai";
const SPOT_A: &str = "accounts/fireworks/routers/fixture-spot-a";

/// A Fireworks model whose Spot level is served as the model id `spot`, at a price unless
/// `priced` is false.
fn fireworks_catalog(spot: &str, priced: bool) -> Arc<broca_catalog::CatalogCache> {
    use serde_json::json;
    tier_catalog(false, |models| {
        let mut row = models["openai/test-ultrafast"].clone();
        row.as_object_mut().unwrap().retain(|key, _| !key.contains(".mode."));
        row["wire.api"] = json!({"value":"https://api.fireworks.ai/inference/v1", "from":"model"});
        row["route.mode_wire_ids"] = json!({"spot":spot});
        if priced {
            for role in ["input", "output"] {
                row[format!("rate.{role}.mode.spot")] = row[format!("rate.{role}")].clone();
            }
        }
        models["fireworks-ai/fixture-base"] = row;
    })
}

/// A rig whose one key belongs to `provider`, answered by `reply` for each request in turn, from
/// zero.
async fn answered_rig(
    root: &std::path::Path,
    provider: &str,
    vendor: &str,
    budget: Option<&budget_request_samples::AdmissionBudget>,
    reply: impl Fn(usize) -> Option<(u16, String)> + Send + 'static,
) -> AliasTierRig {
    use broca_module_serve::account_routing::ListingCache;
    let mut row = openai_alias_row(provider, &[vendor]);
    row["fusiform_provider_id"] = vendor.into();
    let listing = budget.map_or_else(|| Arc::new(ListingCache::default()), |budget| budget.listing.clone());
    list_rows(&listing, vec![row], "fixture");
    let vault = CapturingVaultDaemon::start(root).await;
    let asked = std::sync::atomic::AtomicUsize::new(0);
    let http = resume_http_fixture_with_response(move |_| {
        reply(asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst))
    }).await;
    AliasTierRig::start_on(root, listing, vault, http, budget, true).await
}

impl AliasTierRig {
    /// The logical level each attempt of the session recorded as sent, in order.
    async fn attempted_levels(&self) -> Vec<serde_json::Value> {
        let key = broca_records::record::AttemptServiceTiers::TELEMETRY_KEY;
        self.serve.records().await.iter().filter_map(|record| match record {
            broca_session_store::record::Record::Attempt(attempt) => {
                Some(attempt.telemetry.as_ref().map_or(serde_json::Value::Null, |telemetry| {
                    telemetry.parse()[key]["applied"].clone()
                }))
            }
            _ => None,
        }).collect()
    }

    /// Requires `run` to have ended, not paused, on a permanent refusal of its service level.
    async fn failed_over_its_level(&mut self, label: &str, run: &str) {
        let (_, result) = self.serve.ended(run).await;
        let result = tier_reply(&result);
        assert_eq!(result["result"]["state"], "error", "{label}: {result}");
        let error = self.serve.records().await.into_iter().rev().find_map(|record| match record {
            broca_session_store::record::Record::RunEnd(end) if end.run_id == run => end.error,
            broca_session_store::record::Record::Pause(pause) => panic!("{label}: {pause:?}"),
            _ => None,
        }).expect("the failed run records its error");
        let error = error.parse();
        assert_eq!(error["provider_code"], "service_tier_unavailable", "{label}: {error}");
        assert_eq!(error["class"], "permanent", "{label}: {error}");
    }

    /// The vault requests that report a credential as failed.
    fn failure_reports(&self) -> usize {
        let requests = self.vault.requests.lock().unwrap();
        requests.iter().filter(|(method, _)| method.contains("report")).count()
    }
}

/// A run froze Spot as one exact model id. While it waits to retry, the catalog gives Spot
/// another id, or drops its price. The retry is not sent: not to the old id, not to the new one.
#[tokio::test]
async fn a_catalog_change_between_attempts_stops_a_frozen_twin() {
    if !run_catalog_drift_child("a_catalog_change_between_attempts_stops_a_frozen_twin") {
        return;
    }
    for (label, spot, priced) in [("repointed", "fixture-spot-b", true), ("unpriced", SPOT_A, false)] {
        let _catalog = install_catalog(fireworks_catalog(SPOT_A, true));
        let root = fresh_vault_root("tier-spot-retry");
        let budget = budget_request_samples::AdmissionBudget::start(&root, 1).await;
        let changed = fireworks_catalog(spot, priced);
        let mut rig = answered_rig(&root, FIREWORKS, FIREWORKS, Some(&budget), move |_| {
            broca_catalog::install_global_catalog_cache(changed.clone());
            Some((503, r#"{"error":{"message":"busy"}}"#.into()))
        }).await;
        let mut params = leveled_send("spot", Some("spot"));
        params["model"] = serde_json::json!({"provider":FIREWORKS, "model":"fixture-base"});
        let run = tier_run(&rig.serve.call("session.send", params).await);
        rig.failed_over_its_level(label, &run).await;

        let bodies: Vec<serde_json::Value> = rig.http.requests.lock().unwrap().iter()
            .map(|request| serde_json::from_slice(&request.body).unwrap()).collect();
        assert_eq!(bodies.len(), 1, "{label}: only the first attempt was sent");
        assert_eq!(bodies[0]["model"], SPOT_A, "{label}");
        assert_eq!(rig.attempted_levels().await, ["spot"], "{label}");
        let verdicts = budget.verdicts();
        assert_eq!(verdicts.last().unwrap().request_id, format!("{run}:step-1"), "{label}");
        assert_eq!(verdicts.len(), 2, "{label}: one hold and one reservation");
        budget.finish().await;
        rig.close(&root).await;
    }
}

/// The provider refuses the level itself. The sent attempt and its level stay recorded, the run
/// ends for good, and the key is not reported as broken. A busy answer is still retried at the
/// same level, and a rejected key still asks for a new sign-in.
#[tokio::test]
async fn a_provider_refusing_the_level_ends_the_run_and_keeps_the_key() {
    if !run_catalog_drift_child("a_provider_refusing_the_level_ends_the_run_and_keeps_the_key") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("tier-provider-refusal");
    let mut rig = answered_rig(&root, OPENAI_ALIAS, "openai", None, |request| match request {
        0 => Some((400, r#"{"error":{"message":"This account cannot use the requested tier.",
            "type":"invalid_request_error","param":"service_tier","code":"unsupported"}}"#.into())),
        1 => Some((429, r#"{"error":{"message":"Too many requests.","type":"rate_limit_error"}}"#.into())),
        3.. => Some((401, r#"{"error":{"message":"Incorrect API key.","code":"invalid_api_key"}}"#.into())),
        _ => None,
    }).await;
    let run = tier_run(&rig.serve.call("session.send", leveled_send("refused", Some("ultrafast"))).await);
    rig.failed_over_its_level("refused", &run).await;
    assert_eq!(rig.http.requests.lock().unwrap().len(), 1, "a refused level is not retried");
    assert_eq!(rig.attempted_levels().await, ["ultrafast"]);
    assert_eq!(rig.failure_reports(), 0);

    let run = tier_run(&rig.serve.call("session.send", leveled_send("busy", Some("ultrafast"))).await);
    selection_completed(&mut rig.serve, &run).await;
    for request in rig.http.requests.lock().unwrap().iter() {
        let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
        assert_eq!(body["service_tier"], "ultrafast");
    }
    assert_eq!(rig.attempted_levels().await, ["ultrafast"; 3]);

    let run = tier_run(&rig.serve.call("session.send", leveled_send("rejected", Some("ultrafast"))).await);
    let (_, result) = rig.serve.ended(&run).await;
    assert_eq!(tier_reply(&result)["result"]["state"], "paused");
    assert!(rig.failure_reports() > 0, "a rejected key is reported");
    rig.close(&root).await;
}
