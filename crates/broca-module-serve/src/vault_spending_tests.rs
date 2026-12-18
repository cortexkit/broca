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

    // The basis ages on the runtime's clock. Move only that clock past the lifetime, between
    // turns, while nothing waits on it.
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
        let serve =
            TierServeRig::start_bound(root, None, executor, None, None, None, Some(retention))
                .await;
        serve
            .registry
            .set_plan_admitter(Arc::new(HeadSelectionAdmitter));
        Self {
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

/// A metered key's turn pauses because the Tracker refused its step. After a full restart the
/// vault says the key is now covered by a plan. That answer does not clear the pause: the
/// reopened runtime's timer asks the Tracker again under the same step id and amount, and only
/// the Tracker's approval sends the one model call.
#[tokio::test]
async fn spend_limit_cold_wake_asks_the_tracker_even_after_the_key_became_covered() {
    if !run_catalog_drift_child(
        "vault_spending::spend_limit_cold_wake_asks_the_tracker_even_after_the_key_became_covered",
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
    assert_checked(&second.budget.verdicts(), &run, expected);
    let budget = second.close().await;
    budget.finish().await;
    assert_eq!(http.requests.lock().unwrap().len(), 1);
    std::fs::remove_dir_all(root).unwrap();
}
