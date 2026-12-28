//! Service levels followed from `session.send` to the provider's request, the spending asked for
//! and the usage facts exported, with synthetic keys at every provider that sells one.

use super::recorded_tier_reader::{cut_before_reply, forget_levels, reopen_edited};
use super::*;
use broca_core::system_one_fact::UsageExportSegment;
use broca_module::executor::StoreRunMode;
use broca_session_store::record::Record;
use serde_json::{json, Value};

const DEEPSEEK: &str = "accounts/fireworks/models/deepseek-v4p1-flash-1214";
const FLEX_ID: &str = "accounts/fireworks/routers/deepseek-v4p1-flash-1214-flex";
const SPOT_ID: &str = "accounts/fireworks/routers/deepseek-v4p1-flash-1214-spot";
const ULTRAFAST_ID: &str = "accounts/fireworks/routers/deepseek-v4p1-flash-1214-ultrafast";
/// The model name of the Google, OpenAI and xAI rows below. Each prices every mode, so only the
/// provider's own list of levels can deny one.
const ALL_PRICED: &str = "test-all-priced";

/// The catalog's published Fireworks rows, a model with its separately priced Spot model, beside
/// a fully priced model at each other provider.
fn catalog(edit: impl FnOnce(&mut Value)) -> Arc<broca_catalog::CatalogCache> {
    tier_catalog(false, |models| {
        let cases: Value = serde_json::from_str(include_str!(
            "../tests/fixtures/service-levels/fireworks-catalog-cases.json"
        ))
        .unwrap();
        for case in cases.as_object().unwrap().values() {
            for (id, row) in case["response"]["models"].as_object().unwrap() {
                models[id] = row.clone();
            }
        }
        let mut priced = models["openai/test-every-tier"].clone();
        for role in ["input", "output"] {
            let mut price = priced[format!("rate.{role}")].clone();
            price["units"] = json!(if role == "input" {
                5_000_000_000_u64
            } else {
                6_000_000_000_u64
            });
            priced[format!("rate.{role}.mode.priority")] = price.clone();
            priced[format!("rate.{role}.mode.spot")] = price;
        }
        models[format!("openai/{ALL_PRICED}")] = priced.clone();
        priced["wire.api"]["value"] = json!("https://api.x.ai/v1");
        models[format!("xai/{ALL_PRICED}")] = priced.clone();
        priced["wire.api"]["value"] = json!("https://gemini.example/v1beta");
        priced["wire.npm"]["value"] = json!("@ai-sdk/google");
        priced["wire.family"] = json!("google.generate_content");
        models[format!("google/{ALL_PRICED}")] = priced;
        edit(models);
    })
}

/// A streamed OpenAI Chat reply that names `model` and reports `tier`, where given.
fn chat_reply(model: Option<&str>, tier: Option<&str>) -> String {
    let mut chunk = json!({"id":"reply", "choices":[{"index":0,
        "delta":{"role":"assistant","content":"done"}, "finish_reason":"stop"}],
        "usage":{"prompt_tokens":3,"completion_tokens":1}});
    if let Some(model) = model {
        chunk["model"] = json!(model);
    }
    if let Some(tier) = tier {
        chunk["service_tier"] = json!(tier);
    }
    format!("data: {chunk}\n\ndata: [DONE]\n\n")
}

/// A streamed Gemini reply that reports `tier`, where given.
fn gemini_reply(tier: Option<&str>) -> String {
    let mut chunk = json!({"candidates":[{"index":0, "finishReason":"STOP",
        "content":{"role":"model","parts":[{"text":"done"}]}}],
        "usageMetadata":{"promptTokenCount":3,"candidatesTokenCount":1,"totalTokenCount":4}});
    if let Some(tier) = tier {
        chunk["service_tier"] = json!(tier);
    }
    format!("data: {chunk}\n\n")
}

/// Keep a copy of a session's state root as it is now, for a check that another build reads it.
fn keep_state(name: &str, root: &std::path::Path) {
    fn copy(from: &std::path::Path, to: &std::path::Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            let to = to.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy(&entry.path(), &to);
            } else if entry.file_type().unwrap().is_file() {
                std::fs::copy(entry.path(), to).unwrap();
            }
        }
    }
    if let Some(dir) = std::env::var_os("BROCA_SERVICE_TIER_SAMPLES_DIR") {
        copy(
            root,
            &std::path::PathBuf::from(dir)
                .join("writer")
                .join(format!("state-{name}")),
        );
    }
}

fn send_at(provider: &str, model: &str, id: &str, tier: Option<&str>) -> Value {
    let mut params = leveled_send(id, tier);
    params["model"] = json!({"provider":provider, "model":model});
    params
}

impl AliasTierRig {
    /// The exported fact of each of `run`'s attempts, in order, once there are `count`.
    async fn attempt_facts(&self, run: &str, count: usize) -> Vec<Value> {
        let export = &self.export;
        broca_test_support::wait_until("the run's attempt facts", || async move {
            let facts: Vec<Value> = export
                .read_export_page(None, 200)
                .unwrap()
                .facts
                .into_iter()
                .filter_map(|fact| match fact.segment {
                    UsageExportSegment::Attempt(fact) if fact.run_id.0 == run => {
                        Some(serde_json::to_value(&fact).unwrap())
                    }
                    _ => None,
                })
                .collect();
            if facts.len() == count {
                Ok(facts)
            } else {
                Err(format!("{} of {count}: {facts:?}", facts.len()))
            }
        })
        .await
    }

    /// Resume the session's one run, cut before its first reply, with its stored render config as
    /// `edit` leaves it. Returns what the resumed run sent and the error it ended on, if any.
    async fn resumed(
        &self,
        label: &str,
        provider: &str,
        model: &str,
        edit: impl Fn(&mut Value),
    ) -> (Vec<Vec<u8>>, Option<Value>) {
        let view = self
            .serve
            .runtime
            .current_view(&self.serve.session)
            .await
            .unwrap()
            .unwrap();
        let class = self
            .serve
            .runtime
            .class_of(&self.serve.session)
            .unwrap()
            .unwrap();
        let parts = self.serve.runtime.parts_for(class, view.head().cipher());
        let cut = cut_before_reply(self.serve.records().await);
        let Some(Record::RunStart(start)) = cut
            .iter()
            .find(|record| matches!(record, Record::RunStart(_)))
        else {
            panic!("{label}: the run started");
        };
        let root = fresh_vault_root(&format!("resumed-{}", label.replace(' ', "-")));
        let executor =
            alias_executor(&root, &self.vault, self.listing.clone(), &self.http.url).await;
        let (mut session, parts) = reopen_edited(&cut, parts, edit).await;
        let mut req = drift_request(&root);
        req.run_id = broca_protocol::RunId(start.run_id.clone());
        req.model = broca_protocol::ModelHandle::new(provider, model);
        let from = session.next_seq();
        let sent = self.http.requests.lock().unwrap().len();
        let end = serve_store_run(&executor, &mut session, &parts, req, StoreRunMode::Resume).await;
        let bodies: Vec<Vec<u8>> = self.http.requests.lock().unwrap()[sent..]
            .iter()
            .map(|request| request.body.clone())
            .collect();
        let error = match end.result {
            Ok(_) => session
                .records_from(from)
                .await
                .unwrap()
                .into_iter()
                .find_map(|(_, record)| match record {
                    Record::RunEnd(end) => end.error.map(|error| error.parse()),
                    _ => None,
                }),
            Err(error) => Some(json!({"admission": format!("{error:?}")})),
        };
        drop(executor);
        let _ = std::fs::remove_dir_all(root);
        (bodies, error)
    }
}

/// The published Fireworks row sells Flex, Spot and Ultrafast, each under its own model id, and
/// not Fast or Priority, although it prices a priority mode. Flex and Spot reserve the Standard
/// price.
#[tokio::test]
async fn the_published_fireworks_row_sells_its_three_levels() {
    if !run_catalog_drift_child(
        "service_levels::the_published_fireworks_row_sells_its_three_levels",
    ) {
        return;
    }
    let _catalog = install_catalog(catalog(|_| {}));
    // level, model id, input and output price per token in nano-dollars
    let levels = [
        ("flex", FLEX_ID, (150, 600)),
        ("spot", SPOT_ID, (150, 600)),
        ("ultrafast", ULTRAFAST_ID, (375, 1_500)),
    ];
    let root = fresh_vault_root("levels-fireworks");
    let budget = budget_request_samples::AdmissionBudget::start(&root, levels.len()).await;
    let mut rig = answered_rig(&root, FIREWORKS, FIREWORKS, Some(&budget), move |request| {
        Some((200, chat_reply(Some(levels[request].1), None)))
    })
    .await;
    for (level, id, (input_rate, output_rate)) in levels {
        let params = send_at(FIREWORKS, DEEPSEEK, level, Some(level));
        let (run, config, sent) = rig.completed_at(level, params).await;
        let frozen = config.frozen_render_config;
        assert_eq!(frozen["service_tier_requested"], level, "{frozen}");
        assert_eq!(frozen["service_tier_applied"], level, "{frozen}");
        assert_eq!(frozen["wire_mode"], level, "{frozen}");
        assert_eq!(frozen["wire_model_id"], id, "{frozen}");
        let body: Value = serde_json::from_slice(&sent).unwrap();
        assert_eq!(body["model"], id);
        assert!(body.get("service_tier").is_none(), "{body}");

        let step = budget.verdicts().pop().unwrap();
        assert_eq!(step.request_id, format!("{run}:step-1"));
        let input = sent.len() as u64 / 4;
        assert_eq!(
            step.est_cost_nanos,
            input * input_rate + 100 * output_rate,
            "{level}"
        );

        let facts = rig.attempt_facts(&run, 1).await;
        assert_eq!(facts[0]["service_tier_requested"], level);
        assert_eq!(facts[0]["service_tier_applied"], level);
        assert_eq!(
            facts[0]["served_speed"], level,
            "the reply names this level's model"
        );
        // The exact model id is the provider's whole report: there is no tier string to keep.
        assert_eq!(facts[0]["service_tier_served"], level);
        assert!(facts[0]["usage_by_model"][0]
            .get("served_service_tier")
            .is_none());
        assert_eq!(
            facts[0]["model"], DEEPSEEK,
            "the fact names the model that was chosen"
        );
        tier_sample(&format!("fireworks-{level}-request.json"), &sent);
        tier_sample(
            &format!("fireworks-{level}-attempt.json"),
            &serde_json::to_vec(&facts[0]).unwrap(),
        );
    }
    let before = rig.progress().await;
    for denied in ["fast", "priority"] {
        let reply = rig
            .serve
            .call(
                "session.send",
                send_at(FIREWORKS, DEEPSEEK, denied, Some(denied)),
            )
            .await;
        assert_unsupported_tier(&reply);
    }
    assert_eq!(rig.progress().await, before);
    budget.finish().await;
    rig.close(&root).await;
}

/// A turn that names no model and no level runs the saved model at Standard. Neither the turn
/// before it, which ran at Spot, nor the Spot model's own catalog row can turn it into a Spot
/// request. The catalog has named the row's link to its base model both `model.mode_of` and
/// `model.variant_of`, so both are tried.
#[tokio::test]
async fn an_automatic_turn_never_goes_to_the_spot_model() {
    if !run_catalog_drift_child("service_levels::an_automatic_turn_never_goes_to_the_spot_model") {
        return;
    }
    for pairing in ["model.mode_of", "model.variant_of"] {
        let _catalog = install_catalog(catalog(|models| {
            let row = models[format!("{FIREWORKS}/{SPOT_ID}")]
                .as_object_mut()
                .unwrap();
            let paired = row
                .remove("model.mode_of")
                .expect("the published row names its model");
            row.insert(pairing.into(), paired);
        }));
        let root = fresh_vault_root("levels-automatic");
        let mut rig = answered_rig(&root, FIREWORKS, FIREWORKS, None, |_| {
            Some((200, chat_reply(None, None)))
        })
        .await;
        let mut first = leveled_send("spot", Some("spot"));
        first.as_object_mut().unwrap().remove("model");
        first["plan"] = selection_plan(Some(json!({"provider":FIREWORKS, "model":DEEPSEEK})));
        let (_, _, sent) = rig.completed_at("spot", first).await;
        assert_eq!(
            serde_json::from_slice::<Value>(&sent).unwrap()["model"],
            SPOT_ID
        );

        let automatic = json!({"send_id":"automatic", "prompt":"again",
            "generation":{"max_output_tokens":100}});
        let (run, config, sent) = rig.completed_at("automatic", automatic).await;
        let body: Value = serde_json::from_slice(&sent).unwrap();
        assert_eq!(body["model"], DEEPSEEK, "{pairing}");
        assert_eq!(config.model.model_id, DEEPSEEK);
        let frozen = config.frozen_render_config;
        assert_eq!(frozen["wire_model_id"], DEEPSEEK, "{frozen}");
        assert!(frozen["wire_mode"].is_null(), "{frozen}");
        assert_eq!(frozen["service_tier_applied"], "standard", "{frozen}");
        {
            let asked = rig.routing.requests.lock().unwrap();
            let params = &asked.last().unwrap()["params"];
            assert_eq!(params["model"], DEEPSEEK);
            assert!(params.get("service_tier").is_none(), "{params}");
        }
        assert!(rig.attempt_facts(&run, 1).await[0]
            .get("service_tier_requested")
            .is_none());
        rig.close(&root).await;
    }
}

/// OpenAI and Google both sell their `priority` bytes. OpenAI's are offered as Fast alone and
/// Google's as Priority alone, although both rows price every mode, and each level's request is
/// the Standard one plus that single field.
#[tokio::test]
async fn openai_sells_priority_bytes_as_fast_and_google_as_priority() {
    if !run_catalog_drift_child(
        "service_levels::openai_sells_priority_bytes_as_fast_and_google_as_priority",
    ) {
        return;
    }
    let _catalog = install_catalog(catalog(|_| {}));
    // provider, catalog vendor, the levels it sells: level, bytes, price; the levels it doesn't
    type Sold = &'static [(&'static str, &'static str, (u64, u64))];
    let providers: [(&str, &str, Sold, &[&str]); 2] = [
        (
            OPENAI_ALIAS,
            "openai",
            &[
                ("fast", "priority", (2, 3)),
                ("flex", "flex", (1, 2)),
                ("ultrafast", "ultrafast", (3, 4)),
            ],
            &["priority", "spot"],
        ),
        (
            "google",
            "google",
            &[("priority", "priority", (5, 6)), ("flex", "flex", (1, 2))],
            &["fast", "ultrafast", "spot"],
        ),
    ];
    for (provider, vendor, sold, denied) in providers {
        let google = provider == "google";
        for (level, bytes, (input_rate, output_rate)) in sold.iter().copied() {
            let label = format!("{provider} {level}");
            // A fresh session for each, so the only difference from Standard is the level.
            let mut bodies = Vec::new();
            for asked in [None, Some("standard"), Some(level)] {
                let root = fresh_vault_root("levels-priority-bytes");
                let budget = budget_request_samples::AdmissionBudget::start(&root, 1).await;
                let mut rig = answered_rig(&root, provider, vendor, Some(&budget), move |_| {
                    let raw = Some(if asked == Some(level) {
                        bytes
                    } else {
                        "default"
                    });
                    Some((
                        200,
                        if google {
                            gemini_reply(raw)
                        } else {
                            chat_reply(None, raw)
                        },
                    ))
                })
                .await;
                let (run, config, sent) = rig
                    .completed_at(&label, send_at(provider, ALL_PRICED, "one", asked))
                    .await;
                let frozen = config.frozen_render_config;
                assert_eq!(
                    broca_protocol::frozen_requested_service_tier(&frozen),
                    asked,
                    "{label}"
                );
                assert_eq!(
                    broca_protocol::frozen_applied_service_tier(&frozen),
                    Some(asked.unwrap_or("standard")),
                    "{label}"
                );
                let step = budget.verdicts().pop().unwrap();
                let (input_rate, output_rate) = if asked == Some(level) {
                    (input_rate, output_rate)
                } else {
                    (1, 2)
                };
                assert_eq!(
                    step.est_cost_nanos,
                    (sent.len() as u64 / 4 * input_rate + 100 * output_rate) * 1_000,
                    "{label} {asked:?}"
                );
                let facts = rig.attempt_facts(&run, 1).await;
                // The spending tracker prices a call by these names. Standard is never named as
                // applied, and a call for which nobody named a level names none as requested.
                let applied = asked.filter(|asked| *asked != "standard");
                for (name, expected) in [
                    ("service_tier_requested", asked),
                    ("service_tier_applied", applied),
                    ("requested_service_tier", None),
                ] {
                    assert_eq!(
                        facts[0].get(name).and_then(Value::as_str),
                        expected,
                        "{label} {name}: {}",
                        facts[0]
                    );
                }
                if asked != Some(level) {
                    tier_sample(
                        &format!("{vendor}-{}-attempt.json", asked.unwrap_or("unnamed")),
                        &serde_json::to_vec(&facts[0]).unwrap(),
                    );
                }
                if asked == Some(level) {
                    assert_eq!(
                        facts[0]["service_tier_served"], level,
                        "{label}: {}",
                        facts[0]
                    );
                    assert_eq!(
                        facts[0]["usage_by_model"][0]["served_service_tier"], bytes,
                        "{label}"
                    );
                    tier_sample(&format!("{vendor}-{level}-request.json"), &sent);
                    tier_sample(
                        &format!("{vendor}-{level}-attempt.json"),
                        &serde_json::to_vec(&facts[0]).unwrap(),
                    );

                    let before = rig.progress().await;
                    for denied in denied {
                        let reply = rig
                            .serve
                            .call(
                                "session.send",
                                send_at(provider, ALL_PRICED, denied, Some(denied)),
                            )
                            .await;
                        assert_unsupported_tier(&reply);
                    }
                    assert_eq!(rig.progress().await, before, "{label}");
                }
                bodies.push(serde_json::from_slice::<Value>(&sent).unwrap());
                budget.finish().await;
                rig.close(&root).await;
            }
            let [omitted, standard, leveled] = bodies.try_into().unwrap();
            assert!(omitted.get("service_tier").is_none(), "{label}: {omitted}");
            assert_eq!(
                standard.get("service_tier"),
                (!google).then(|| json!("default")).as_ref(),
                "{label}"
            );
            assert_eq!(leveled["service_tier"], bytes, "{label}");
            for named in [standard, leveled] {
                let mut plain = named;
                plain.as_object_mut().unwrap().remove("service_tier");
                assert_eq!(plain, omitted, "{label}");
            }
        }
    }
}

/// A run cut before its reply resumes with exactly the bytes it first sent. Without a stored
/// level, as in records from before levels were stored, it does so whatever the catalog sells
/// by then. With one, it sends nothing once the catalog stops selling the level, and nothing
/// when the stored level is one this build doesn't know.
#[tokio::test]
async fn a_resumed_run_sends_the_bytes_it_froze_or_nothing() {
    if !run_catalog_drift_child("service_levels::a_resumed_run_sends_the_bytes_it_froze_or_nothing")
    {
        return;
    }
    for (provider, vendor, model, level) in [
        (FIREWORKS, FIREWORKS, DEEPSEEK, "flex"),
        (FIREWORKS, FIREWORKS, DEEPSEEK, "spot"),
        (FIREWORKS, FIREWORKS, DEEPSEEK, "ultrafast"),
        ("google", "google", ALL_PRICED, "priority"),
        ("google", "google", ALL_PRICED, "flex"),
        (OPENAI_ALIAS, "openai", ALL_PRICED, "fast"),
        (OPENAI_ALIAS, "openai", ALL_PRICED, "flex"),
    ] {
        let label = format!("{provider} {level}");
        let _catalog = install_catalog(catalog(|_| {}));
        let root = fresh_vault_root("levels-resume");
        let google = provider == "google";
        let mut rig = answered_rig(&root, provider, vendor, None, move |_| {
            Some((
                200,
                if google {
                    gemini_reply(None)
                } else {
                    chat_reply(None, None)
                },
            ))
        })
        .await;
        let (_, _, fresh) = rig
            .completed_at(&label, send_at(provider, model, "one", Some(level)))
            .await;

        let (sent, error) = rig.resumed(&label, provider, model, |_| {}).await;
        assert_eq!(sent, std::slice::from_ref(&fresh), "{label}: {error:?}");
        assert_eq!(error, None, "{label}");
        let later = |render: &mut Value| render["service_tier_applied"] = json!("later-level");
        let (sent, error) = rig.resumed(&label, provider, model, later).await;
        assert!(
            sent.is_empty(),
            "{label}: a level this build doesn't know is never sent"
        );
        assert_eq!(
            error.unwrap()["provider_code"],
            "frozen_render_config_unverifiable",
            "{label}"
        );

        // The catalog stops selling the level: a level with a model id of its own moves to
        // another id, and any other level loses its price.
        let _changed = install_catalog(catalog(|models| {
            let row = models[format!("{vendor}/{model}")].as_object_mut().unwrap();
            if let Some(ids) = row.get_mut("route.mode_wire_ids") {
                ids[level] = json!("another-model-id");
            } else {
                row.retain(|key, _| !key.contains(".mode."));
            }
        }));
        let (sent, error) = rig.resumed(&label, provider, model, forget_levels).await;
        assert_eq!(sent, [fresh], "{label}: {error:?}");
        assert_eq!(error, None, "{label}");
        let (sent, error) = rig.resumed(&label, provider, model, |_| {}).await;
        assert!(sent.is_empty(), "{label}: the level is no longer sold");
        let error = error.expect("the run ends on an error").to_string();
        assert!(
            error.contains("service_tier_unavailable"),
            "{label}: {error}"
        );
        rig.close(&root).await;
    }
}

/// xAI sells no level, although its row prices every mode. Code inside Model Runner can still ask
/// it for Priority through the typed `ServiceTier`, which no `session.send` can name. That
/// request stores no level and resumes with the same bytes.
#[tokio::test]
async fn xai_offers_no_level_and_keeps_its_older_priority_bytes() {
    use broca_protocol::request::ServiceTier;

    if !run_catalog_drift_child(
        "service_levels::xai_offers_no_level_and_keeps_its_older_priority_bytes",
    ) {
        return;
    }
    let _catalog = install_catalog(catalog(|_| {}));
    let root = fresh_vault_root("levels-xai");
    let mut rig = answered_rig(&root, "xai", "xai", None, |_| None).await;
    let describe = tier_reply(&rig.serve.call("role.describe", json!({})).await);
    assert!(describe["result"]["service_tiers_by_provider"]
        .as_object()
        .unwrap()
        .get("xai")
        .is_none());
    for level in ["fast", "ultrafast", "priority", "flex", "spot"] {
        let reply = rig
            .serve
            .call(
                "session.send",
                send_at("xai", ALL_PRICED, level, Some(level)),
            )
            .await;
        assert_unsupported_tier(&reply);
    }
    rig.assert_unsent(0).await;

    let own_root = fresh_vault_root("levels-xai-older");
    let executor = alias_executor(&own_root, &rig.vault, rig.listing.clone(), &rig.http.url).await;
    let mut request: broca_protocol::SubmissionRequest = serde_json::from_value(json!({
        "model":{"provider_module_id":"xai", "model_id":ALL_PRICED}, "input":[],
    }))
    .unwrap();
    request.service_tier = Some(ServiceTier::Priority);
    assert!(executor.check_service_tier(&request).is_ok());
    request.service_tier_level = Some("fast".into());
    let mixed = executor.check_service_tier(&request).unwrap_err();
    assert!(mixed.contains("conflicts"), "{mixed}");

    let mut req = drift_request(&own_root);
    req.run_id = broca_protocol::RunId("older-priority".into());
    req.model = broca_protocol::ModelHandle::new("xai", ALL_PRICED);
    req.service_tier = Some(ServiceTier::Priority);
    req.generation.max_output_tokens = Some(100);
    req.input = vec![broca_protocol::Message::new(
        broca_protocol::Role::User,
        vec![broca_protocol::ContentBlock::Text {
            text: "hello".into(),
        }],
    )];
    let mut session = store_session().await;
    let parts = broca_session_loop::parts::SharedParts::new(Box::new(
        broca_session_loop::parts::MemoryParts::default(),
    ));
    let auth = broca_protocol::AuthRequest {
        method: "apikey".into(),
        account: None,
        pool: None,
        credential_id: None,
    };
    let end = serve_store_run_with_control(
        &executor,
        &mut session,
        &parts,
        req.clone(),
        StoreRunMode::Fresh,
        Default::default(),
        Some(auth),
    )
    .await;
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
    let first = rig.http.requests.lock().unwrap()[0].body.clone();
    assert_eq!(
        serde_json::from_slice::<Value>(&first).unwrap()["service_tier"],
        "priority"
    );

    let records = session.open_log_records().await.unwrap();
    let cut = cut_before_reply(records.into_iter().map(|(_, record)| record));
    let (mut session, parts) = reopen_edited(&cut, &parts, |render| {
        assert_eq!(
            render["service_tier_request"],
            json!({"tier":"priority", "provider":"xai"})
        );
        assert!(render.get("service_tier_requested").is_none(), "{render}");
        assert!(render.get("service_tier_applied").is_none(), "{render}");
    })
    .await;
    req.input.clear();
    let end = serve_store_run(&executor, &mut session, &parts, req, StoreRunMode::Resume).await;
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
    {
        let requests = rig.http.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].body, first);
    }
    drop(executor);
    let _ = std::fs::remove_dir_all(own_root);
    rig.close(&root).await;
}

/// While a Spot run waits for its reply, a send that names Standard can't join it, and one that
/// names nothing joins it at Spot. Two messages wait for their own turns while the saved plan's
/// Flex gives way to Standard. The one that leaves its level to the plan goes out at Standard,
/// because it takes the choice that holds when its turn starts. The one that names Flex keeps it,
/// and goes to the model id that Flex has by then.
#[tokio::test]
async fn sends_during_a_spot_run_join_it_or_keep_their_own_level() {
    if !run_catalog_drift_child(
        "service_levels::sends_during_a_spot_run_join_it_or_keep_their_own_level",
    ) {
        return;
    }
    let _catalog = install_catalog(catalog(|_| {}));
    let root = fresh_vault_root("levels-join");
    let listing = Arc::new(broca_module_serve::account_routing::ListingCache::default());
    let mut row = openai_alias_row(FIREWORKS, &[FIREWORKS]);
    row["fusiform_provider_id"] = json!(FIREWORKS);
    list_rows(&listing, vec![row], "fixture");
    let vault = CapturingVaultDaemon::start(&root).await;
    let release = Arc::new(tokio::sync::Notify::new());
    let http = tier_http_fixture(vec![None; 4], false, Some(release.clone())).await;
    let mut rig = AliasTierRig::start_on(&root, listing, vault, http, None, true).await;

    let mut first = send_at(FIREWORKS, DEEPSEEK, "running", Some("spot"));
    let flex = json!({"provider":FIREWORKS, "model":DEEPSEEK, "service_tier":"flex"});
    first["plan"] = selection_plan(Some(flex));
    let running = tier_run(&rig.serve.call("session.send", first).await);
    broca_test_support::wait_until("the Spot request is held", || {
        std::future::ready(if rig.http.requests.lock().unwrap().is_empty() {
            Err("not sent".to_owned())
        } else {
            Ok(())
        })
    })
    .await;
    let before = rig.serve.records().await;
    let refused = rig
        .serve
        .call(
            "session.send",
            json!({"send_id":"standard", "prompt":"join",
        "delivery":"steer", "service_tier":"standard"}),
        )
        .await;
    assert_eq!(
        tier_reply(&refused)["detail"],
        json!({"field":"service_tier", "reason":"run_tier_fixed"})
    );
    assert_eq!(rig.serve.records().await, before);
    let joined = rig
        .serve
        .call(
            "session.send",
            json!({"send_id":"joined", "prompt":"join", "delivery":"steer"}),
        )
        .await;
    assert_eq!(
        joined.header.ty,
        subc_protocol::FrameType::Response,
        "{joined:?}"
    );
    let mut queued = Vec::new();
    for named in [None, Some("flex")] {
        let mut send = json!({"send_id":format!("queued-{}", queued.len()), "prompt":"next",
            "delivery":"queue"});
        if let Some(level) = named {
            send["service_tier"] = json!(level);
        }
        let sent = rig.serve.call("session.send", send).await;
        assert_eq!(tier_reply(&sent)["result"]["state"], "pending", "{sent:?}");
        queued.push(tier_run(&sent));
    }
    let [open, flex] = &queued[..] else {
        unreachable!("two messages were sent");
    };
    // Nothing is being written now: the running send waits for its reply.
    keep_state("spot-running-flex-queued", &root);

    let standard = json!({"provider":FIREWORKS, "model":DEEPSEEK});
    let refreshed = rig
        .serve
        .call(
            "session.refresh",
            json!({"generation":1, "policy":"immediately",
        "plan":selection_plan(Some(standard))}),
        )
        .await;
    assert_eq!(
        refreshed.header.ty,
        subc_protocol::FrameType::Response,
        "{refreshed:?}"
    );
    broca_catalog::install_global_catalog_cache(catalog(|models| {
        models[format!("{FIREWORKS}/{DEEPSEEK}")]["route.mode_wire_ids"]["flex"] =
            json!("flex-moved");
    }));
    release.notify_one();
    selection_completed(&mut rig.serve, &running).await;
    selection_completed(&mut rig.serve, open).await;
    selection_completed(&mut rig.serve, flex).await;

    let models: Vec<Value> = rig
        .http
        .requests
        .lock()
        .unwrap()
        .iter()
        .map(|request| serde_json::from_slice::<Value>(&request.body).unwrap()["model"].clone())
        .collect();
    assert_eq!(models, [SPOT_ID, SPOT_ID, DEEPSEEK, "flex-moved"]);
    assert_eq!(
        rig.attempted_levels().await,
        ["spot", "spot", "standard", "flex"]
    );
    for (run, asked, id) in [(open, None, DEEPSEEK), (flex, Some("flex"), "flex-moved")] {
        let frozen = rig.config(run).await.frozen_render_config;
        let requested = broca_protocol::frozen_requested_service_tier(&frozen);
        assert_eq!(requested, asked, "{frozen}");
        assert_eq!(frozen["wire_model_id"], id, "{frozen}");
    }
    rig.close(&root).await;
}

/// A Fireworks reply proves its speed by naming the level's exact model, and keeps a tier it
/// reports beside that as the provider wrote it. A failed attempt keeps its own report, and the
/// retry that answers without one has none.
#[tokio::test]
async fn a_twin_reply_keeps_its_raw_tier_beside_the_speed_it_proves() {
    if !run_catalog_drift_child(
        "service_levels::a_twin_reply_keeps_its_raw_tier_beside_the_speed_it_proves",
    ) {
        return;
    }
    let _catalog = install_catalog(catalog(|_| {}));
    let root = fresh_vault_root("levels-twin-reports");
    let mut rig = answered_rig(&root, FIREWORKS, FIREWORKS, None, |request| {
        Some(match request {
            0 => (200, chat_reply(Some(SPOT_ID), Some("priority"))),
            1 => (
                503,
                json!({"error":{"message":"busy"}, "model":SPOT_ID, "service_tier":"odd"})
                    .to_string(),
            ),
            _ => (200, chat_reply(Some(&format!("{SPOT_ID}-us")), None)),
        })
    })
    .await;
    let (run, _, _) = rig
        .completed_at("both", send_at(FIREWORKS, DEEPSEEK, "both", Some("spot")))
        .await;
    let facts = rig.attempt_facts(&run, 1).await;
    assert_eq!(facts[0]["served_speed"], "spot");
    assert_eq!(
        facts[0]["service_tier_served"], "priority",
        "Fireworks has no Priority to translate"
    );
    assert_eq!(
        facts[0]["usage_by_model"][0]["served_service_tier"],
        "priority"
    );
    let status = rig.serve.call("run.status", json!({"run_id":run})).await;
    let usage = tier_reply(&status)["result"]["usage"].clone();
    assert_eq!(usage["service_tier_applied"], "spot", "{usage}");
    assert_eq!(usage["service_tier_served"], "priority", "{usage}");
    tier_sample(
        "fireworks-spot-both-reports-attempt.json",
        &serde_json::to_vec(&facts[0]).unwrap(),
    );

    let run = tier_run(
        &rig.serve
            .call(
                "session.send",
                send_at(FIREWORKS, DEEPSEEK, "retried", Some("spot")),
            )
            .await,
    );
    selection_completed(&mut rig.serve, &run).await;
    let facts = rig.attempt_facts(&run, 2).await;
    assert_eq!(facts[0]["outcome"], "http_error");
    assert_eq!(facts[0]["served_speed"], "spot");
    assert_eq!(facts[0]["service_tier_served"], "odd");
    assert_eq!(facts[1]["outcome"], "complete");
    for reported in ["served_speed", "service_tier_served"] {
        assert!(
            facts[1].get(reported).is_none(),
            "another model's reply proves nothing: {}",
            facts[1]
        );
    }
    for fact in &facts {
        assert_eq!(fact["service_tier_applied"], "spot");
    }
    tier_sample(
        "fireworks-spot-retried-attempts.json",
        &serde_json::to_vec(&facts).unwrap(),
    );
    rig.close(&root).await;
}

/// One session moves between providers that all report `priority`. Each report is read by the
/// provider that sent it, and a send without a level takes none from the turn before it.
#[tokio::test]
async fn a_changed_provider_reads_the_same_report_its_own_way() {
    if !run_catalog_drift_child(
        "service_levels::a_changed_provider_reads_the_same_report_its_own_way",
    ) {
        return;
    }
    let _catalog = install_catalog(catalog(|_| {}));
    let root = fresh_vault_root("levels-changed-provider");
    let listing = Arc::new(broca_module_serve::account_routing::ListingCache::default());
    let rows = [
        (OPENAI_ALIAS, "openai"),
        ("google", "google"),
        (FIREWORKS, FIREWORKS),
    ]
    .map(|(provider, vendor)| {
        let mut row = openai_alias_row(provider, &[vendor]);
        row["fusiform_provider_id"] = json!(vendor);
        if provider != OPENAI_ALIAS {
            row["id"] = json!(format!("apikey:{provider}:fixture"));
        }
        row
    });
    list_rows(&listing, rows.to_vec(), "fixture");
    let vault = CapturingVaultDaemon::start(&root).await;
    let http = resume_http_fixture_with_response(|headers| {
        let gemini = headers
            .lines()
            .next()
            .unwrap()
            .contains(":streamGenerateContent");
        Some((
            200,
            if gemini {
                gemini_reply(Some("priority"))
            } else {
                chat_reply(None, Some("priority"))
            },
        ))
    })
    .await;
    let mut rig = AliasTierRig::start_on(&root, listing, vault, http, None, true).await;
    for (index, (provider, vendor, model, asked, served)) in [
        (OPENAI_ALIAS, "openai", ALL_PRICED, Some("fast"), "fast"),
        ("google", "google", ALL_PRICED, Some("priority"), "priority"),
        (FIREWORKS, FIREWORKS, DEEPSEEK, Some("flex"), "priority"),
        (OPENAI_ALIAS, "openai", ALL_PRICED, Some("standard"), "fast"),
        (OPENAI_ALIAS, "openai", ALL_PRICED, None, "fast"),
    ]
    .into_iter()
    .enumerate()
    {
        let (run, _, _) = rig
            .completed_at(
                provider,
                send_at(provider, model, &format!("turn-{index}"), asked),
            )
            .await;
        let facts = rig.attempt_facts(&run, 1).await;
        let fact = &facts[0];
        assert_eq!(fact["provider"], vendor, "{fact}");
        assert_eq!(
            fact.get("service_tier_requested"),
            asked.map(|level| json!(level)).as_ref(),
            "{fact}"
        );
        // Standard is never written as an applied level, even when the send named it.
        let applied = asked.filter(|level| *level != "standard");
        assert_eq!(
            fact.get("service_tier_applied"),
            applied.map(|level| json!(level)).as_ref(),
            "{fact}"
        );
        assert_eq!(fact["service_tier_served"], served, "{fact}");
        assert_eq!(
            fact["usage_by_model"][0]["served_service_tier"], "priority",
            "{fact}"
        );
        assert!(fact.get("served_speed").is_none(), "{fact}");
    }
    rig.close(&root).await;
}

/// Google reports a tier this build doesn't know. The run's answers and its fact carry it as
/// written, and a restart reads the same bytes back from the log.
#[tokio::test]
async fn an_unknown_report_replays_unchanged_after_a_restart() {
    if !run_catalog_drift_child(
        "service_levels::an_unknown_report_replays_unchanged_after_a_restart",
    ) {
        return;
    }
    let _catalog = install_catalog(catalog(|_| {}));
    let root = fresh_vault_root("levels-unknown-report");
    let rig = |root: std::path::PathBuf| async move {
        answered_rig(&root, "google", "google", None, |_| {
            Some((200, gemini_reply(Some("Provider-Special"))))
        })
        .await
    };
    let mut first = rig(root.clone()).await;
    let (run, _, _) = first
        .completed_at(
            "unknown",
            send_at("google", ALL_PRICED, "unknown", Some("priority")),
        )
        .await;
    let facts = first.attempt_facts(&run, 1).await;
    assert_eq!(facts[0]["service_tier_applied"], "priority");
    assert_eq!(facts[0]["service_tier_served"], "Provider-Special");
    assert_eq!(
        facts[0]["usage_by_model"][0]["served_service_tier"],
        "Provider-Special"
    );
    let (status, result) = first.serve.ended(&run).await;
    for reply in [&status, &result] {
        let usage = tier_reply(reply)["result"]["usage"].clone();
        assert_eq!(usage["service_tier_applied"], "priority", "{usage}");
        assert_eq!(usage["service_tier_served"], "Provider-Special", "{usage}");
    }
    tier_sample(
        "google-unknown-report-attempt.json",
        &serde_json::to_vec(&facts[0]).unwrap(),
    );
    tier_sample("google-unknown-report-status.json", &status.body);
    first.serve.close().await;
    drop(first.export);
    first.vault.assert_healthy();
    drop(first.vault);
    keep_state("google-unknown-report", &root);

    let mut reopened = rig(root.clone()).await;
    let (cold_status, cold_result) = reopened.serve.ended(&run).await;
    assert_eq!(cold_status.body, status.body);
    assert_eq!(cold_result.body, result.body);
    assert_eq!(reopened.attempt_facts(&run, 1).await, facts);
    assert!(reopened.http.requests.lock().unwrap().is_empty());
    reopened.close(&root).await;
}

/// What this build has to read but never writes: descriptions without a provider map or with an
/// empty one, facts from before levels were recorded, and facts, usage and renders from a build
/// that knows a level this one doesn't. Every one is read and written back unchanged.
#[tokio::test]
async fn older_and_later_records_are_read_back_unchanged() {
    use broca_core::billing::attempt::AttemptFact;

    if !run_catalog_drift_child("service_levels::older_and_later_records_are_read_back_unchanged") {
        return;
    }
    let keep = |name: &str, value: &Value| {
        tier_sample_in("reader", name, &serde_json::to_vec(value).unwrap());
    };
    let older = serde_json::to_value(broca_wire::broca_role_describe("test")).unwrap();
    let mut empty = older.clone();
    empty["service_tiers_by_provider"] = json!({});
    for (name, describe) in [
        ("describe-without-provider-map.json", older),
        ("describe-empty-provider-map.json", empty),
    ] {
        cortexkit_role_llm_runner::describe::check_describe(&describe).unwrap();
        let read: broca_wire::RoleDescribeResponse =
            serde_json::from_value(describe.clone()).unwrap();
        assert_eq!(serde_json::to_value(read).unwrap(), describe);
        keep(name, &describe);
    }

    let _catalog = install_catalog(catalog(|_| {}));
    let root = fresh_vault_root("levels-reader");
    let mut rig = answered_rig(&root, "google", "google", None, |_| {
        Some((200, gemini_reply(Some("priority"))))
    })
    .await;
    let (run, config, _) = rig
        .completed_at(
            "base",
            send_at("google", ALL_PRICED, "base", Some("priority")),
        )
        .await;
    let written = rig.attempt_facts(&run, 1).await.remove(0);
    let mut later = written.clone();
    for (field, value) in [
        ("service_tier_requested", "later-level"),
        ("service_tier_applied", "later-level"),
        ("service_tier_served", "later-report"),
        ("served_speed", "later-speed"),
    ] {
        later[field] = json!(value);
    }
    let mut before = written;
    for field in [
        "service_tier_requested",
        "service_tier_applied",
        "service_tier_served",
    ] {
        before.as_object_mut().unwrap().remove(field);
    }
    before["requested_service_tier"] = json!("fast");
    for (name, fact) in [
        ("attempt-before-levels.json", before),
        ("attempt-later-level.json", later),
    ] {
        let read: AttemptFact = serde_json::from_value(fact.clone()).unwrap();
        assert_eq!(serde_json::to_value(read).unwrap(), fact, "{name}");
        keep(name, &fact);
    }

    let status = rig.serve.call("run.status", json!({"run_id":run})).await;
    let mut usage = tier_reply(&status)["result"]["usage"].clone();
    usage["service_tier_applied"] = json!("later-level");
    usage["service_tier_served"] = json!("later-report");
    let read: broca_protocol::usage::RunUsage = serde_json::from_value(usage.clone()).unwrap();
    assert_eq!(serde_json::to_value(read).unwrap(), usage);
    keep("run-usage-later-level.json", &usage);

    // The same request bytes mean Fast in a render from before levels were stored.
    let written = config.frozen_render_config;
    let mut before = written.clone();
    forget_levels(&mut before);
    let mut later = written.clone();
    later["service_tier_applied"] = json!("later-level");
    for (name, render, level) in [
        ("render-before-levels.json", before, "fast"),
        ("render-stored-level.json", written, "priority"),
        ("render-later-level.json", later, "later-level"),
    ] {
        assert_eq!(
            broca_protocol::frozen_service_tier(&render),
            level,
            "{name}"
        );
        let typed =
            serde_json::from_value::<broca_provider::wire::FrozenRenderConfig>(render.clone());
        if level == "later-level" {
            assert!(
                typed.is_err(),
                "an unknown level must not reach the renderer"
            );
        } else {
            assert_eq!(
                serde_json::to_value(typed.unwrap()).unwrap(),
                render,
                "{name}"
            );
        }
        keep(name, &render);
    }
    rig.close(&root).await;
}
