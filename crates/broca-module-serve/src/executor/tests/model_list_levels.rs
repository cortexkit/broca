//! Runs frozen at a service level under one model list while another list, with its own trust id,
//! is loaded. The run keeps every setting of its own list. The loaded list decides only what is a
//! fact about now: whether the provider still sells the level as the run sends it, and the price
//! that is reserved.

use super::recorded_tier_reader::{cut_before_reply, reopen_edited};
use super::*;
use broca_module::executor::StoreRunMode;
use broca_session_loop::spend_limit::RunBudget;
use broca_session_store::record::Record;
use serde_json::{json, Value};

const A: &str = "list-a";
const B: &str = "list-b";
const MODEL: &str = "fixture-base";
const LEVELS: [&str; 3] = ["flex", "spot", "ultrafast"];

/// The model id that a list whose ids end in `ids` gives a level.
fn level_id(level: &str, ids: &str) -> String {
    format!("accounts/fireworks/routers/fixture-{level}-{ids}")
}

/// A list with one Fireworks model whose three levels are models of their own, each priced at
/// twice the base price. `edit` changes the model's row.
fn list(
    trust_id: &str,
    ids: &str,
    edit: impl FnOnce(&mut Value),
) -> Arc<broca_catalog::CatalogCache> {
    tier_catalog_under(false, Some(trust_id), |models| {
        let mut row = models["openai/test-standard-only"].clone();
        row["wire.api"] =
            json!({"value": "https://api.fireworks.ai/inference/v1", "from": "model"});
        row["route.mode_wire_ids"] = LEVELS
            .iter()
            .map(|level| ((*level).to_owned(), json!(level_id(level, ids))))
            .collect::<serde_json::Map<_, _>>()
            .into();
        for role in ["input", "output"] {
            let mut price = row[format!("rate.{role}")].clone();
            price["units"] = json!(price["units"].as_u64().unwrap() * 2);
            for level in LEVELS {
                row[format!("rate.{role}.mode.{level}")] = price.clone();
            }
        }
        edit(&mut row);
        models[format!("{FIREWORKS}/{MODEL}")] = row;
    })
}

/// Multiplies every price of a row by three.
fn tripled(row: &mut Value) {
    for (key, value) in row.as_object_mut().unwrap() {
        if key.starts_with("rate.") {
            value["units"] = json!(value["units"].as_u64().unwrap() * 3);
        }
    }
}

/// Drops the prices of a row's levels and keeps its base prices.
fn without_level_prices(row: &mut Value) {
    row.as_object_mut()
        .unwrap()
        .retain(|key, _| !key.contains(".mode."));
}

fn send_at(level: Option<&str>) -> Value {
    let mut params = leveled_send(level.unwrap_or("standard"), level);
    params["model"] = json!({"provider": FIREWORKS, "model": MODEL});
    params
}

fn sent_model(body: &[u8]) -> Value {
    serde_json::from_slice::<Value>(body).unwrap()["model"].clone()
}

/// What a resumed run did.
struct Resumed {
    bodies: Vec<Vec<u8>>,
    /// The cost each of its steps asked the spending service to reserve.
    reserved: Vec<u64>,
    error: Option<Value>,
    config: broca_core::RunConfig,
}

/// Resume the rig's one run from the log a crash before its first reply would leave, under the
/// list loaded now. Only a `paid` resume asks the spending service.
async fn resume(
    rig: &AliasTierRig,
    budget: &budget_request_samples::AdmissionBudget,
    paid: bool,
) -> Resumed {
    let runtime = &rig.serve.runtime;
    let session = &rig.serve.session;
    let view = runtime.current_view(session).await.unwrap().unwrap();
    let class = runtime.class_of(session).unwrap().unwrap();
    let parts = runtime.parts_for(class, view.head().cipher());
    let cut = cut_before_reply(rig.serve.records().await);
    let (mut session, parts) = reopen_edited(&cut, parts, |_| {}).await;
    let run = session.operations.run.as_ref().unwrap().run_id.clone();

    let root = fresh_vault_root("model-list-levels-resume");
    let executor = alias_executor(&root, &rig.vault, rig.listing.clone(), &rig.http.url).await;
    let mut req = drift_request(&root);
    req.run_id = broca_protocol::RunId(run);
    req.model = broca_protocol::ModelHandle::new(FIREWORKS, MODEL);
    req.generation.max_output_tokens = Some(100);
    let spending =
        paid.then(|| Arc::new(RunBudget::new(budget.client.clone(), req.session.clone())));
    let from = session.next_seq();
    let sent = rig.http.requests.lock().unwrap().len();
    let asked = budget.verdicts().len();
    let end = Box::pin(serve_store_run_spending(
        &executor,
        &mut session,
        &parts,
        req,
        StoreRunMode::Resume,
        Default::default(),
        None,
        spending,
    ))
    .await;
    end.result.expect("the resume was admitted");
    let error = session
        .records_from(from)
        .await
        .unwrap()
        .into_iter()
        .find_map(|(_, record)| match record {
            Record::RunEnd(end) => end.error.map(|error| error.parse()),
            _ => None,
        });
    let run = session.operations.run.as_ref().unwrap();
    let config = broca_session_loop::run::run_config_of_run(run, &parts).unwrap();
    drop(executor);
    std::fs::remove_dir_all(root).unwrap();
    let bodies = rig.http.requests.lock().unwrap()[sent..]
        .iter()
        .map(|request| request.body.clone())
        .collect();
    // A question about the run itself, at no cost, only looks up the hold it already has.
    let reserved = budget.verdicts()[asked..]
        .iter()
        .filter(|verdict| verdict.request_id.contains(":step-"))
        .map(|verdict| verdict.est_cost_nanos)
        .collect();
    Resumed {
        bodies,
        reserved,
        error,
        config,
    }
}

/// After another list replaced the run's own, a list that isn't withdrawn, the run goes on with
/// the bytes it froze and reserves what the request costs now. If the loaded list gives the
/// level another model id, or no price, nothing is sent: not to the old id, not to the new one.
/// A Standard run, whose level can't go away, keeps reserving too.
#[tokio::test]
async fn a_replaced_list_changes_only_the_price_of_a_frozen_run() {
    if !run_catalog_drift_child(
        "model_list_levels::a_replaced_list_changes_only_the_price_of_a_frozen_run",
    ) {
        return;
    }
    for level in [Some("flex"), Some("spot"), Some("ultrafast"), None] {
        let name = level.unwrap_or("standard");
        let _own = install_catalog(list(A, "a", |_| {}));
        let root = fresh_vault_root("model-list-levels");
        // The stand-in owner hangs up after the last release it expects. The resumed runs have no
        // store actor to release their holds, so it must still expect one after the first run's.
        let budget = budget_request_samples::AdmissionBudget::start(&root, 2).await;
        let mut rig = answered_rig(&root, FIREWORKS, FIREWORKS, Some(&budget), |_| None).await;
        let (run, config, first) = rig.completed_at(name, send_at(level)).await;
        assert_eq!(config.trust_id.as_deref(), Some(A), "{name}");
        let id = level.map_or_else(|| MODEL.to_owned(), |level| level_id(level, "a"));
        assert_eq!(sent_model(&first), id, "{name}");
        let step = budget.verdicts().pop().unwrap();
        assert_eq!(step.request_id, format!("{run}:step-1"), "{name}");
        assert!(step.est_cost_nanos > 0, "{name}");

        let _repriced = install_catalog(list(B, "a", tripled));
        for paid in [true, false] {
            let resumed = resume(&rig, &budget, paid).await;
            assert_eq!(resumed.error, None, "{name}, paid {paid}");
            assert_eq!(
                resumed.bodies,
                std::slice::from_ref(&first),
                "{name}, paid {paid}"
            );
            let tripled = paid.then_some(step.est_cost_nanos * 3);
            assert_eq!(resumed.reserved, Vec::from_iter(tripled), "{name}");
            assert_eq!(resumed.config.trust_id.as_deref(), Some(A), "{name}");
            assert_eq!(
                resumed.config.frozen_render_config, config.frozen_render_config,
                "{name}"
            );
        }

        let gone = [
            ("another model id", list(B, "b", |_| {})),
            ("no price", list(B, "a", without_level_prices)),
        ];
        for (case, loaded) in gone {
            let _loaded = install_catalog(loaded);
            for paid in [true, false] {
                let label = format!("{name}, {case}, paid {paid}");
                let resumed = resume(&rig, &budget, paid).await;
                assert_eq!(resumed.config.trust_id.as_deref(), Some(A), "{label}");
                if level.is_none() {
                    assert_eq!(resumed.error, None, "{label}");
                    assert_eq!(resumed.bodies, std::slice::from_ref(&first), "{label}");
                    let same = paid.then_some(step.est_cost_nanos);
                    assert_eq!(resumed.reserved, Vec::from_iter(same), "{label}");
                    continue;
                }
                let error = resumed.error.expect(&label);
                assert_eq!(
                    error["provider_code"], "service_tier_unavailable",
                    "{label}"
                );
                assert_eq!(error["class"], "permanent", "{label}");
                assert!(resumed.bodies.is_empty(), "{label}");
                assert!(resumed.reserved.is_empty(), "{label}");
            }
        }
        drop(budget);
        rig.close(&root).await;
    }
}

/// Another list is loaded while routing chooses the account of a new run. The run freezes its
/// level, its wire, its output limit and its list id together, all from the list its admission
/// began with, although the loaded list serves the model on another wire.
#[tokio::test]
async fn a_list_replaced_during_admission_leaves_the_level_and_its_wire() {
    if !run_catalog_drift_child(
        "model_list_levels::a_list_replaced_during_admission_leaves_the_level_and_its_wire",
    ) {
        return;
    }
    let root = fresh_vault_root("model-list-levels-wire");
    let _own = install_catalog(list(A, "a", |_| {}));
    let mut rig = answered_rig(&root, FIREWORKS, FIREWORKS, None, |_| None).await;
    for level in [None, Some("flex"), Some("spot"), Some("ultrafast")] {
        let name = level.unwrap_or("standard");
        let _own = install_catalog(list(A, "a", |_| {}));
        let next = list(B, "a", |row| {
            row["wire.npm"] = json!({"value": "@ai-sdk/anthropic", "from": "provider"});
            row["limit.output"] = json!(2222);
        });
        *rig.routing.during_admission.lock().unwrap() = Some(Box::new(move || {
            broca_catalog::install_global_catalog_cache(next);
        }));
        let mut params = send_at(level);
        params.as_object_mut().unwrap().remove("generation");
        let (_, config, sent) = rig.completed_at(name, params).await;
        assert_eq!(
            broca_catalog::catalog().unwrap().trust_id(),
            Some(B),
            "{name}: the list was replaced"
        );
        assert_eq!(config.trust_id.as_deref(), Some(A), "{name}");
        let frozen = &config.frozen_render_config;
        assert_eq!(frozen["family_id"], "openai_chat", "{name}: {frozen}");
        assert_eq!(frozen["service_tier_applied"], name, "{name}: {frozen}");
        assert_eq!(frozen["max_output_tokens"], 64_000, "{name}: {frozen}");
        let id = level.map_or_else(|| MODEL.to_owned(), |level| level_id(level, "a"));
        assert_eq!(sent_model(&sent), id, "{name}");
    }
    rig.close(&root).await;
}

/// The list loaded while routing chooses the account gives the level another model id. The run
/// is frozen with the id of its own list and then not sent, because the provider no longer sells
/// that id as the level. It never takes the other list's id.
#[tokio::test]
async fn a_level_renamed_during_admission_is_never_sent_under_the_other_lists_id() {
    if !run_catalog_drift_child(
        "model_list_levels::a_level_renamed_during_admission_is_never_sent_under_the_other_lists_id",
    ) {
        return;
    }
    let root = fresh_vault_root("model-list-levels-renamed");
    let _own = install_catalog(list(A, "a", |_| {}));
    let mut rig = answered_rig(&root, FIREWORKS, FIREWORKS, None, |_| None).await;
    for level in LEVELS {
        let _own = install_catalog(list(A, "a", |_| {}));
        let next = list(B, "b", |_| {});
        *rig.routing.during_admission.lock().unwrap() = Some(Box::new(move || {
            broca_catalog::install_global_catalog_cache(next);
        }));
        let run = tier_run(&rig.serve.call("session.send", send_at(Some(level))).await);
        rig.failed_over_its_level(level, &run).await;
        let config = rig.config(&run).await;
        assert_eq!(config.trust_id.as_deref(), Some(A), "{level}");
        assert_eq!(
            config.frozen_render_config["wire_model_id"],
            level_id(level, "a")
        );
        assert!(rig.http.requests.lock().unwrap().is_empty(), "{level}");
    }
    rig.close(&root).await;
}

/// A long cache lifetime is the one-hour cache only where Moonshot's paid API serves the model.
/// That comes from the list the admission pinned, not from one that a refresh loaded after it.
#[tokio::test]
async fn the_one_hour_kimi_cache_comes_from_the_admissions_list() {
    if !run_catalog_drift_child(
        "model_list_levels::the_one_hour_kimi_cache_comes_from_the_admissions_list",
    ) {
        return;
    }
    use cortexkit_role_llm_runner::cache::{Cache, Ttl};
    let served_at = |trust_id, url: &str| {
        tier_catalog_under(false, Some(trust_id), |models| {
            let mut row = models["openai/test-standard-only"].clone();
            row["wire.api"] = json!({"value": url, "from": "provider"});
            models["moonshotai/k3"] = row;
        })
    };
    let paid = "https://api.moonshot.ai/v1";
    let other = "https://llm.example.test/v1";
    let root = fresh_vault_root("model-list-kimi-hour");
    let daemon = CapturingVaultDaemon::start(&root).await;
    let live = executor_with_capturing_vault(&root, &daemon).await;
    let mut req = drift_request(&root);
    req.model = broca_protocol::ModelHandle::new("moonshotai", "k3");
    let mut cache = Cache::default();
    cache.ttl = Some(Ttl::Long);
    req.cache = Some(cache);
    for (pinned_url, later_url, hour) in [(paid, other, true), (other, paid, false)] {
        let _own = install_catalog(served_at(A, pinned_url));
        let pinned = AdmissionList::default();
        pinned.read().unwrap();
        let _later = install_catalog(served_at(B, later_url));
        let asks_hour = |list: &AdmissionList| {
            live.cache_policy_for_episode(true, None, &req, "moonshotai", None, list)
                .unwrap()
                .is_some()
        };
        assert_eq!(asks_hour(&pinned), hour, "{pinned_url}");
        assert_eq!(asks_hour(&AdmissionList::default()), !hour, "{later_url}");
    }
    drop(live);
    drop(daemon);
    std::fs::remove_dir_all(root).unwrap();
}
