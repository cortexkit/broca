// Spending checks that follow the vault's current answer for the sign-in a step uses, through
// the shipping serve adapter, store actor and executor. The vault listing is synthetic, the
// model provider is an HTTP stand-in and the Spending Tracker is a socket stand-in reached by
// the production spending client, so each test sees the requests, amounts and credentials
// that reach the Tracker and the model calls actually sent.

use super::*;
use broca_protocol::spend_budget::VerdictRequest;
use broca_session_store::record::{Record, SpendLimitQuestion};
use serde_json::{json, Value};

/// A second key on the same route. Its coverage is always the opposite of the selected key's,
/// so a check that read the wrong row would give the wrong answer.
const OTHER_KEY: &str = "apikey:openai:fixture-a";
/// The hold the Tracker stand-in grants on every allowed opening.
const HOLD: &str = "example-hold";
const MAX_OUTPUT: u64 = 100;

fn basis(covered: bool) -> &'static str {
    if covered {
        "subscription_included"
    } else {
        "metered_api"
    }
}

/// The listing's two API keys for the route: the one routing selects, covered by a plan when
/// `selected_covered`, and [`OTHER_KEY`] with the opposite answer.
fn keys(selected_covered: bool) -> Vec<Value> {
    let row = |id: &str, covered: bool| {
        let mut row = openai_alias_row(OPENAI_ALIAS, &["openai"]);
        row["id"] = json!(id);
        row["charge_basis"] = json!(basis(covered));
        row["charge_basis_source"] = json!("override");
        row
    };
    vec![
        row(OTHER_KEY, !selected_covered),
        row(OPENAI_ALIAS_KEY, selected_covered),
    ]
}

fn scoped(rows: Vec<Value>, view: &str) -> broca_subc::vault::ScopedList {
    serde_json::from_value(json!({"credentials":rows, "grants":1, "grant_tuples":[], "view":view}))
        .unwrap()
}

/// One send on the paid-key route at the standard tier. Only the session's first send names
/// the model; later sends keep the session's head.
async fn send(serve: &mut TierServeRig, id: &str, first: bool) -> String {
    let mut params = json!({"prompt":format!("turn {id}"), "send_id":id,
        "generation":{"max_output_tokens":MAX_OUTPUT}});
    if first {
        params["plan"] = selection_plan(Some(
            json!({"provider":OPENAI_ALIAS, "model":"test-ultrafast"}),
        ));
    }
    tier_run(&serve.call("session.send", params).await)
}

/// The reservation for one standard step of `test-ultrafast`: the sent bytes over four at the
/// $1 input rate and the requested output at the $2 output rate, in nanodollars.
fn standard_estimate(body: &[u8]) -> u64 {
    (body.len() as u64 / 4) * 1_000 + MAX_OUTPUT * 2_000
}

/// The two Tracker requests of one checked first step: the zero opening under the run id, then
/// the step's extension on the returned hold, both naming the selected key.
fn assert_checked(verdicts: &[VerdictRequest], run: &str, estimate: u64) {
    let [opening, step] = verdicts else {
        panic!("one opening and one extension for {run}: {verdicts:?}");
    };
    assert_eq!(opening.request_id, run);
    assert_eq!(opening.est_cost_nanos, 0);
    assert_eq!(opening.hold_id, None);
    assert_eq!(step.request_id, format!("{run}:step-1"));
    assert_eq!(step.hold_id.as_deref(), Some(HOLD));
    assert_eq!(step.est_cost_nanos, estimate);
    for request in [opening, step] {
        assert_eq!(request.credential_id.as_deref(), Some(OPENAI_ALIAS_KEY));
    }
}

fn sent(rig: &AliasTierRig) -> usize {
    rig.http.requests.lock().unwrap().len()
}

fn sent_estimate(rig: &AliasTierRig, index: usize) -> u64 {
    standard_estimate(&rig.http.requests.lock().unwrap()[index].body)
}

#[tokio::test]
async fn repeat_the_creating_request_with_its_original_model_source() {
    if !run_catalog_drift_child(
        "vault_spending::repeat_the_creating_request_with_its_original_model_source",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    for (name, explicit, plan) in [
        ("both", true, true),
        ("only-plan", false, true),
        ("only-send", true, false),
    ] {
        let root = fresh_vault_root(name);
        let budget = budget_request_samples::AdmissionBudget::start(&root, 2).await;
        let mut rig = AliasTierRig::start(&root, keys(false), Some(&budget)).await;
        let model = json!({"provider":OPENAI_ALIAS, "model":"test-ultrafast"});
        let mut first = json!({"send_id":"direct","prompt":"turn direct",
            "generation":{"max_output_tokens":MAX_OUTPUT},
            "plan":selection_plan(plan.then(||model.clone()))});
        if explicit {
            first["model"] = model.clone();
        }
        let mut second = json!({"send_id":"later","prompt":"turn later", "generation":{"max_output_tokens":MAX_OUTPUT}});
        if !plan {
            second["model"] = model;
        }
        let mut accepted = Vec::new();
        for request in [first, second] {
            let run = tier_run(&rig.serve.call("session.send", request.clone()).await);
            selection_completed(&mut rig.serve, &run).await;
            let n = accepted.len();
            assert_checked(&budget.verdicts()[n * 2..], &run, sent_estimate(&rig, n));
            accepted.push((request, run));
            for (original, run) in &accepted {
                let response = rig.serve.call("session.send", original.clone()).await;
                let reply = tier_reply(&response);
                let status = tier_reply(
                    &rig.serve
                        .call(
                            "session.send_status",
                            json!({"send_id":original["send_id"]}),
                        )
                        .await,
                );
                assert_eq!(sent(&rig), n + 1);
                assert_eq!(rig.routing.requests.lock().unwrap().len(), n + 1);
                assert_eq!(budget.verdicts().len(), (n + 1) * 2);
                assert_eq!(tier_run(&response), *run);
                assert_eq!(reply["result"]["state"], "finished");
                for field in ["run_id", "state", "reason", "delivered"] {
                    assert_eq!(
                        reply["result"][field], status["result"][field],
                        "{name}: {field}"
                    );
                }
            }
        }
        budget.finish().await;
        rig.close(&root).await;
    }
}

#[tokio::test]
async fn first_plan_retry_keeps_the_original_delivery() {
    if !run_catalog_drift_child("vault_spending::first_plan_retry_keeps_the_original_delivery") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let mut failures = Vec::new();
    for delivery in ["queue", "steer", "interrupt"] {
        for explicit in [false, true] {
            let root = fresh_vault_root(&format!("first-{delivery}-{explicit}"));
            let http = resume_http_fixture().await;
            let mut rig = TierServeRig::start_paid(&root, &http.url).await;
            rig.registry
                .set_plan_admitter(Arc::new(HeadSelectionAdmitter));
            let mut first = json!({"send_id":"first", "prompt":"one", "delivery":delivery,
                "plan":selection_plan(Some(rig.fast_selection()))});
            if explicit {
                first["model"] = rig.model("test-other-fast");
            }
            let run = tier_run(&rig.call("session.send", first.clone()).await);
            selection_completed(&mut rig, &run).await;
            let retry = tier_reply(&rig.call("session.send", first.clone()).await);
            if retry["result"]["run_id"] != run || retry["result"]["state"] != "finished" {
                failures.push((delivery, explicit, retry));
            }
            first["delivery"] = if delivery == "queue" {
                "steer"
            } else {
                "queue"
            }
            .into();
            let other = tier_reply(&rig.call("session.send", first).await);
            assert_eq!(other["code"], "send_id_reuse", "{other}");
            assert_eq!(http.requests.lock().unwrap().len(), 1);
            rig.close().await;
            std::fs::remove_dir_all(root).unwrap();
        }
    }
    assert!(failures.is_empty(), "{failures:?}");
}

#[tokio::test]
async fn first_plan_retry_while_active_and_after_a_model_refresh() {
    if !run_catalog_drift_child(
        "vault_spending::first_plan_retry_while_active_and_after_a_model_refresh",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("first-plan-after-refresh");
    let release = Arc::new(tokio::sync::Notify::new());
    let http = tier_http_fixture(vec![None, None], false, Some(release.clone())).await;
    let mut rig = TierServeRig::start_paid(&root, &http.url).await;
    rig.registry
        .set_plan_admitter(Arc::new(HeadSelectionAdmitter));
    let first = json!({"send_id":"first", "prompt":"one", "plan":selection_plan(Some(rig.fast_selection()))});
    let run = tier_run(&rig.call("session.send", first.clone()).await);
    broca_test_support::wait_until("first model request", || {
        std::future::ready(if http.requests.lock().unwrap().is_empty() {
            Err("not requested".to_owned())
        } else {
            Ok(())
        })
    })
    .await;
    let replay = rig.call("session.send", first.clone()).await;
    assert_eq!(tier_run(&replay), run);
    assert_eq!(tier_reply(&replay)["result"]["state"], "active");
    let mut different = first.clone();
    different["prompt"] = "different".into();
    let refused = tier_reply(&rig.call("session.send", different).await);
    assert_eq!(refused["code"], "send_id_reuse", "{refused}");
    let mut different = first.clone();
    different["plan"]["model"] = rig.model("test-other-fast");
    let refused = tier_reply(&rig.call("session.send", different).await);
    assert_eq!(refused["code"], "send_id_reuse", "{refused}");
    assert_eq!(refused["detail"]["field"], "plan.model");
    release.notify_one();
    selection_completed(&mut rig, &run).await;
    let newer = selection_plan(Some(rig.model("test-other-fast")));
    let refresh = rig
        .call(
            "session.refresh",
            json!({"plan":newer,"policy":"immediately","generation":1}),
        )
        .await;
    assert_eq!(
        refresh.header.ty,
        subc_protocol::FrameType::Response,
        "{refresh:?}"
    );
    let later = tier_run(
        &rig.call("session.send", json!({"send_id":"later","prompt":"two"}))
            .await,
    );
    selection_completed(&mut rig, &later).await;
    assert_ne!(later, run);
    rig.close().await;
    let mut reopened = TierServeRig::start_paid(&root, &http.url).await;
    let before = reopened.records().await;
    assert_eq!(
        before
            .iter()
            .filter(|record| matches!(record, Record::RunStart(_)))
            .count(),
        2
    );
    assert_eq!(
        before
            .iter()
            .filter(|record| matches!(record, Record::Input(input) if input.run_id == run))
            .count(),
        1
    );
    let response = reopened.call("session.send", first.clone()).await;
    assert_eq!(tier_run(&response), run);
    assert_eq!(tier_reply(&response)["result"]["state"], "finished");
    // The first send after restart opens the writer. That must be the only new record.
    let opened = reopened.records().await;
    let (marker, previous) = opened.split_last().expect("the reopened log");
    assert!(matches!(marker, Record::WriterOpened(_)));
    assert_eq!(previous, before.as_slice());
    let again = reopened.call("session.send", first.clone()).await;
    assert_eq!(tier_reply(&again), tier_reply(&response));
    assert_eq!(reopened.records().await, opened);
    let mut fresh = first;
    fresh["send_id"] = "third".into();
    let refused = tier_reply(&reopened.call("session.send", fresh).await);
    assert_eq!(refused["code"], "plan_drift", "{refused}");
    assert_eq!(reopened.records().await, opened);
    let head = tier_reply(&reopened.call("session.head", json!({})).await);
    assert_eq!(
        head["result"]["model"]["model"], "test-other-fast",
        "{head}"
    );
    assert_eq!(http.requests.lock().unwrap().len(), 2);
    reopened.close().await;
    std::fs::remove_dir_all(root).unwrap();
}

/// Swapping which of two keys on the same route has plan coverage flips the check on the very
/// next turn, both ways, with no stale answer and no answer borrowed from the other key.
#[tokio::test]
async fn spend_limit_swapped_coverage_flips_the_check_on_each_turn() {
    if !run_catalog_drift_child(
        "vault_spending::spend_limit_swapped_coverage_flips_the_check_on_each_turn",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("vault-swap");
    let budget = budget_request_samples::AdmissionBudget::start(&root, 1).await;
    let mut rig = AliasTierRig::start(&root, keys(true), Some(&budget)).await;
    let covered = send(&mut rig.serve, "covered", true).await;
    selection_completed(&mut rig.serve, &covered).await;
    assert_eq!(sent(&rig), 1);
    assert!(budget.verdicts().is_empty(), "a covered key takes no check");

    list_rows(&rig.listing, keys(false), "swapped");
    let metered = send(&mut rig.serve, "metered", false).await;
    selection_completed(&mut rig.serve, &metered).await;
    assert_eq!(sent(&rig), 2);
    assert_checked(&budget.verdicts(), &metered, sent_estimate(&rig, 1));

    list_rows(&rig.listing, keys(true), "swapped-back");
    let back = send(&mut rig.serve, "covered-again", false).await;
    selection_completed(&mut rig.serve, &back).await;
    assert_eq!(sent(&rig), 3);
    assert_eq!(budget.verdicts().len(), 2, "covered again: no new check");
    budget.finish().await;
    rig.close(&root).await;
}

/// The vault's watch invalidates the listing after a turn read its candidates and before the
/// turn's model call. The step takes the check, even though a listing that was already in
/// flight still says the key is covered. A listing started after the invalidation exempts the
/// next turn again.
#[tokio::test]
async fn spend_limit_listing_invalidated_mid_turn_takes_the_check() {
    if !run_catalog_drift_child(
        "vault_spending::spend_limit_listing_invalidated_mid_turn_takes_the_check",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("vault-invalidated");
    let budget = budget_request_samples::AdmissionBudget::start(&root, 1).await;
    let mut rig = AliasTierRig::start(&root, keys(true), Some(&budget)).await;
    let covered = send(&mut rig.serve, "covered", true).await;
    selection_completed(&mut rig.serve, &covered).await;
    assert!(
        budget.verdicts().is_empty(),
        "the key is covered before the invalidation"
    );

    let listing = rig.listing.clone();
    *rig.routing.during_admission.lock().unwrap() = Some(Box::new(move || {
        let in_flight = listing.list_ticket();
        listing.invalidate_charge_basis();
        listing.store_listed(in_flight, scoped(keys(true), "read-before-the-notice"));
    }));
    let invalidated = send(&mut rig.serve, "invalidated", false).await;
    selection_completed(&mut rig.serve, &invalidated).await;
    assert_eq!(sent(&rig), 2);
    assert_checked(&budget.verdicts(), &invalidated, sent_estimate(&rig, 1));

    list_rows(&rig.listing, keys(true), "read-after-the-notice");
    let relisted = send(&mut rig.serve, "relisted", false).await;
    selection_completed(&mut rig.serve, &relisted).await;
    assert_eq!(sent(&rig), 3);
    assert_eq!(
        budget.verdicts().len(),
        2,
        "a newer listing exempts the key again"
    );
    budget.finish().await;
    rig.close(&root).await;
}

/// A listing past its 60 second lifetime, counted from when its list call started, no longer
/// exempts a key, even though account routing may still use its rows.
#[tokio::test]
async fn spend_limit_listing_older_than_its_lifetime_takes_the_check() {
    if !run_catalog_drift_child(
        "vault_spending::spend_limit_listing_older_than_its_lifetime_takes_the_check",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("vault-stale");
    let budget = budget_request_samples::AdmissionBudget::start(&root, 1).await;
    let mut rig = AliasTierRig::start(&root, keys(true), Some(&budget)).await;
    let fresh = send(&mut rig.serve, "fresh", true).await;
    selection_completed(&mut rig.serve, &fresh).await;
    assert!(
        budget.verdicts().is_empty(),
        "a current listing exempts the key"
    );

    // The key's plan coverage and the account list age on the runtime's clock. Move that clock past
    // the lifetime, between turns, while nothing waits on it. The refresh that the old rows then
    // ask for gets no answer.
    rig.vault.record.lock().unwrap().listing = Some(ListingReply::Silent);
    tokio::time::pause();
    tokio::time::advance(
        broca_module_serve::account_routing::LISTING_MAX_AGE + Duration::from_secs(1),
    )
    .await;
    tokio::time::resume();
    let stale = send(&mut rig.serve, "stale", false).await;
    selection_completed(&mut rig.serve, &stale).await;
    assert_eq!(sent(&rig), 2);
    assert_checked(&budget.verdicts(), &stale, sent_estimate(&rig, 1));
    budget.finish().await;
    rig.close(&root).await;
}

/// The computer slept since the vault said that a plan covers the key. The first turn after the
/// wake takes the spending check, because the answer is older than the time it may be used for.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn spend_limit_listing_from_before_a_sleep_takes_the_check() {
    if !run_catalog_drift_child(
        "vault_spending::spend_limit_listing_from_before_a_sleep_takes_the_check",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("vault-slept");
    let budget = budget_request_samples::AdmissionBudget::start(&root, 1).await;
    let mut rig = AliasTierRig::start(&root, keys(true), Some(&budget)).await;
    let before = send(&mut rig.serve, "before", true).await;
    selection_completed(&mut rig.serve, &before).await;
    assert!(budget.verdicts().is_empty(), "a plan covers the key");

    rig.vault.record.lock().unwrap().listing = Some(ListingReply::Silent);
    broca_core::clock::pretend_sleep(
        broca_module_serve::account_routing::LISTING_MAX_AGE + Duration::from_secs(1),
    );
    let after = send(&mut rig.serve, "after", false).await;
    selection_completed(&mut rig.serve, &after).await;
    assert_eq!(sent(&rig), 2);
    assert_checked(&budget.verdicts(), &after, sent_estimate(&rig, 1));
    budget.finish().await;
    rig.close(&root).await;
}

/// The Tracker already refuses every step: the limit was reached before this turn. A covered key
/// is never asked about and its turn is sent. Once the vault says the same key is metered, the
/// next turn pauses at the step's check and sends nothing.
#[tokio::test]
async fn spend_limit_reached_before_dispatch_pauses_only_a_metered_key() {
    if !run_catalog_drift_child(
        "vault_spending::spend_limit_reached_before_dispatch_pauses_only_a_metered_key",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("vault-limit-reached");
    let budget = budget_request_samples::AdmissionBudget::start(&root, 1).await;
    budget
        .refuse_steps
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let mut rig = AliasTierRig::start(&root, keys(true), Some(&budget)).await;
    let covered = send(&mut rig.serve, "covered", true).await;
    selection_completed(&mut rig.serve, &covered).await;
    assert_eq!(sent(&rig), 1);
    assert!(
        budget.verdicts().is_empty(),
        "a covered key never meets the limit"
    );

    list_rows(&rig.listing, keys(false), "now-metered");
    let metered = send(&mut rig.serve, "metered", false).await;
    let (_, result) = rig.serve.ended(&metered).await;
    let result = tier_reply(&result);
    assert_eq!(result["result"]["state"], "paused", "{result}");
    assert_eq!(sent(&rig), 1, "a refused step is never sent");
    let verdicts = budget.verdicts();
    let [opening, step] = verdicts.as_slice() else {
        panic!("one opening and one refused extension: {verdicts:?}");
    };
    assert_eq!(
        (opening.request_id.as_str(), opening.est_cost_nanos),
        (metered.as_str(), 0)
    );
    assert_eq!(step.request_id, format!("{metered}:step-1"));
    assert_eq!(step.hold_id.as_deref(), Some(HOLD));
    // The first quote prices the rendered bytes, which this turn never sent, so check its shape:
    // some input at $1 per million tokens plus the requested output at $2.
    assert!(step.est_cost_nanos > MAX_OUTPUT * 2_000, "{step:?}");
    assert_eq!(step.est_cost_nanos % 1_000, 0, "{step:?}");
    for request in [opening, step] {
        assert_eq!(request.credential_id.as_deref(), Some(OPENAI_ALIAS_KEY));
    }
    let pause = rig
        .serve
        .records()
        .await
        .into_iter()
        .rev()
        .find_map(|record| match record {
            Record::Pause(pause) if pause.run_id == metered => Some(pause),
            _ => None,
        })
        .expect("the metered turn paused");
    let evidence = pause
        .spend_limit
        .expect("a spending pause keeps the Tracker's answer");
    assert_eq!(evidence.question, SpendLimitQuestion::BudgetOwner);
    assert_eq!(evidence.request_id, format!("{metered}:step-1"));
    drop(budget);
    rig.close(&root).await;
}

/// With no Spending Tracker installed, a covered key never goes looking for one, and a metered
/// key's turn is checked, finds no owner and is sent without waiting: nothing is ever sent to
/// the missing owner.
#[tokio::test]
async fn spend_limit_without_a_tracker_sends_both_covered_and_metered_turns() {
    if !run_catalog_drift_child(
        "vault_spending::spend_limit_without_a_tracker_sends_both_covered_and_metered_turns",
    ) {
        return;
    }
    use std::sync::atomic::Ordering::SeqCst;
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("vault-no-tracker");
    let budget = budget_request_samples::AdmissionBudget::without_owner(&root).await;
    let mut rig = AliasTierRig::start(&root, keys(true), Some(&budget)).await;
    let before = budget.rosters.load(SeqCst);
    let covered = send(&mut rig.serve, "covered", true).await;
    selection_completed(&mut rig.serve, &covered).await;
    assert_eq!(sent(&rig), 1);
    assert_eq!(
        budget.rosters.load(SeqCst),
        before,
        "a covered key looks for no owner"
    );

    list_rows(&rig.listing, keys(false), "now-metered");
    let metered = send(&mut rig.serve, "metered", false).await;
    selection_completed(&mut rig.serve, &metered).await;
    assert_eq!(sent(&rig), 2, "a missing owner holds up no turn");
    assert!(
        budget.rosters.load(SeqCst) > before,
        "the metered step looked for its owner"
    );
    assert!(
        budget.verdicts().is_empty(),
        "nothing is sent to a missing owner"
    );
    drop(budget);
    rig.close(&root).await;
}

const COLD_START_MS: u64 = 1_900_000_000_000;

/// One broca runtime over `root` with its own executor, vault, Tracker connection and store.
/// Only the session log on disk and the provider's host carry over to the next runtime.
struct ColdKeyRuntime {
    clock: broca_core::Clock,
    serve: TierServeRig,
    vault: CapturingVaultDaemon,
    budget: budget_request_samples::AdmissionBudget,
}

impl ColdKeyRuntime {
    async fn open(
        root: &std::path::Path,
        selected_covered: bool,
        refuse_steps: bool,
        provider_url: &str,
    ) -> Self {
        use broca_module_serve::account_routing::RoutingClient;
        let budget = budget_request_samples::AdmissionBudget::start(root, 1).await;
        budget
            .refuse_steps
            .store(refuse_steps, std::sync::atomic::Ordering::SeqCst);
        list_rows(&budget.listing, keys(selected_covered), "fixture");
        let vault = CapturingVaultDaemon::start(root).await;
        let retention = Arc::new(
            broca_module::retention::RetentionService::new(
                root,
                Arc::new(broca_core::FileLeaseStore::new(root.join("leases"))),
            )
            .unwrap(),
        );
        let executor = executor_with_vault_addressing(
            root,
            &vault,
            Duration::from_secs(2),
            budget.listing.clone(),
            supervised_broca_identity(),
        )
        .await
        .with_routing(Arc::new(RoutingClient::new(
            Arc::new(OpenAiPlatformRouting::default()),
            Default::default(),
        )))
        .with_provider_overrides(
            broca_module_serve::provider_overrides::ProviderOverrides::parse(
                &json!({"providers": {"openai": {"base_url": provider_url}}}).to_string(),
            )
            .unwrap(),
        )
        .with_spend_budget(budget.client.clone())
        .with_clock(retention.clock.clone());
        let clock = retention.clock.clone();
        let serve =
            TierServeRig::start_bound(root, None, executor, None, None, None, Some(retention))
                .await;
        serve
            .registry
            .set_plan_admitter(Arc::new(HeadSelectionAdmitter));
        Self {
            clock,
            serve,
            vault,
            budget,
        }
    }

    async fn close(self) -> budget_request_samples::AdmissionBudget {
        self.serve.close().await;
        self.vault.assert_healthy();
        self.budget
    }
}

/// Only the actor's spending timer can retry here. The second runtime gets
/// neither a new send nor an explicit request to resume the paused turn.
#[tokio::test]
async fn spend_limit_timer_waits_for_the_price_after_restart() {
    if !run_catalog_drift_child(
        "vault_spending::spend_limit_timer_waits_for_the_price_after_restart",
    ) {
        return;
    }
    use std::sync::atomic::Ordering::SeqCst;
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("price-returns");
    let set_time =
        |now| std::fs::write(root.join("test-clock"), json!({"now_ms":now}).to_string()).unwrap();
    set_time(COLD_START_MS);
    let http = resume_http_fixture().await;
    let mut first = ColdKeyRuntime::open(&root, false, true, &http.url).await;
    let run = send(&mut first.serve, "paid", true).await;
    let (_, paused) = first.serve.ended(&run).await;
    assert_eq!(tier_reply(&paused)["result"]["state"], "paused");
    let original = first.budget.verdicts();
    assert!(original[1].est_cost_nanos > 0);
    assert_checked(&original, &run, original[1].est_cost_nanos);
    drop(first.close().await);

    broca_catalog::install_global_catalog_cache(tier_catalog(false, |models| {
        models["openai/test-ultrafast"]
            .as_object_mut()
            .unwrap()
            .retain(|key, _| !key.starts_with("rate."));
    }));
    let mut second = ColdKeyRuntime::open(&root, false, false, &http.url).await;
    let before = second.budget.rosters.load(SeqCst);
    let session = second.serve.session.clone();
    let (opened, failed) = second
        .serve
        .registry
        .open_registered_sessions(vec![session], 1)
        .await;
    assert_eq!(opened, 1);
    assert!(failed.is_empty(), "{failed:?}");
    // A missing price still checks whether the person removed the Tracker.
    // Observe the actual check before we let the price come back.
    broca_test_support::wait_until("spending timer checked for an installed Tracker", || {
        std::future::ready(if second.budget.rosters.load(SeqCst) > before {
            Ok(())
        } else {
            Err("no roster request yet".to_owned())
        })
    })
    .await;
    let (_, waiting) = second.serve.ended(&run).await;
    assert_eq!(tier_reply(&waiting)["result"]["state"], "paused");
    assert!(second.budget.verdicts().is_empty());
    assert!(http.requests.lock().unwrap().is_empty());

    broca_catalog::install_global_catalog_cache(tier_catalog(false, |_| {}));
    set_time(COLD_START_MS + 60_000);
    assert!(second.clock.refresh().unwrap());
    broca_test_support::wait_until("the rearmed spending timer sent the approved step", || {
        std::future::ready(match http.requests.lock().unwrap().len() {
            0 => Err(format!("Tracker questions: {:?}", second.budget.verdicts())),
            sent => Ok(sent),
        })
    })
    .await;
    let (_, finished) = second.serve.ended(&run).await;
    assert_eq!(tier_reply(&finished)["result"]["state"], "completed");
    assert_eq!(second.budget.verdicts(), original);
    let budget = second.close().await;
    budget.finish().await;
    assert_eq!(http.requests.lock().unwrap().len(), 1);
    std::fs::remove_dir_all(root).unwrap();
}

/// A metered key's turn pauses because the Tracker refused its step. After a full restart the
/// vault says the key is now covered by a plan, so the step costs nothing extra. The reopened
/// runtime's timer then sends the one model call without another question, and the hold that the
/// paused turn had placed goes back at its end.
#[tokio::test]
async fn spend_limit_cold_wake_asks_nothing_once_the_key_is_covered() {
    if !run_catalog_drift_child(
        "vault_spending::spend_limit_cold_wake_asks_nothing_once_the_key_is_covered",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("vault-cold-wake");
    std::fs::write(
        root.join("test-clock"),
        json!({"now_ms": COLD_START_MS}).to_string(),
    )
    .unwrap();
    let http = resume_http_fixture().await;

    let mut first = ColdKeyRuntime::open(&root, false, true, &http.url).await;
    let run = send(&mut first.serve, "paid", true).await;
    let (_, paused) = first.serve.ended(&run).await;
    let paused = tier_reply(&paused);
    assert_eq!(paused["result"]["state"], "paused", "{paused}");
    let refused = first.budget.verdicts();
    let [opening, step] = refused.as_slice() else {
        panic!("one opening and one refused extension: {refused:?}");
    };
    assert_eq!(
        (opening.request_id.as_str(), opening.est_cost_nanos),
        (run.as_str(), 0)
    );
    assert_eq!(step.request_id, format!("{run}:step-1"));
    let refused_estimate = step.est_cost_nanos;
    drop(first.close().await);
    assert!(
        http.requests.lock().unwrap().is_empty(),
        "nothing is sent before approval"
    );

    let second = ColdKeyRuntime::open(&root, true, false, &http.url).await;
    let (opened, failed) = second
        .serve
        .registry
        .open_registered_sessions(vec![second.serve.session.clone()], 1)
        .await;
    assert!(failed.is_empty(), "{failed:?}");
    assert_eq!(opened, 1);
    broca_test_support::wait_until("the approved run's model call", || {
        std::future::ready(match http.requests.lock().unwrap().len() {
            0 => Err(format!("Tracker asked {:?}", second.budget.verdicts())),
            sent => Ok(sent),
        })
    })
    .await;
    let mut second = second;
    let (_, done) = second.serve.ended(&run).await;
    let done = tier_reply(&done);
    assert_eq!(done["result"]["state"], "completed", "{done}");
    let expected = {
        let requests = http.requests.lock().unwrap();
        assert_eq!(requests.len(), 1, "one model call");
        standard_estimate(&requests[0].body)
    };
    assert_eq!(
        refused_estimate, expected,
        "the refused quote priced the bytes later sent"
    );
    assert_eq!(
        second.budget.verdicts(),
        [],
        "the step costs nothing extra any more, so the limit doesn't hold it up"
    );
    let budget = second.close().await;
    // This Tracker can't look a placement up again, so nothing names the paused turn's hold any
    // more, and its expiry ends it. One that can gets it back (see `spend_check_exact`).
    budget.finish_without_known_hold().await;
    assert_eq!(http.requests.lock().unwrap().len(), 1);
    std::fs::remove_dir_all(root).unwrap();
}
