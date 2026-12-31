//! Session-change operations through the real serve loop, log writer and episode executor.
#[cfg(feature = "test-clock")]
#[path = "session_change/call_outcomes_samples.rs"]
mod call_outcomes_samples;
#[path = "session_change/changed_by_samples.rs"]
mod changed_by_samples;
mod delivery_rig;
#[path = "session_change/interrupt_cancel.rs"]
mod interrupt_cancel;
#[cfg(feature = "test-clock")]
#[path = "session_change/mid_run_declaration.rs"]
mod mid_run_declaration;
#[cfg(feature = "test-clock")]
#[path = "session_change/mid_run_samples.rs"]
mod mid_run_samples;
#[path = "session_change/on_next_view.rs"]
mod on_next_view;
#[cfg(feature = "test-clock")]
#[path = "session_change/reply_method.rs"]
mod reply_method;
#[cfg(feature = "test-clock")]
#[path = "session_change/run_references.rs"]
mod run_references;
#[cfg(feature = "test-clock")]
#[path = "session_change/running_pinned_call.rs"]
mod running_pinned_call;

use broca_session_store::record::Record;
use delivery_rig::*;
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use subc_protocol::{Frame, FrameType, Principal};

#[derive(Default)]
struct Admitter(AtomicUsize);

#[async_trait::async_trait]
impl broca_fetch_plan::PlanAdmitter for Admitter {
    async fn admit(
        &self,
        plan: &broca_fetch_plan::Plan,
        _: &broca_protocol::BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
    ) -> Result<broca_fetch_plan::Admitted, broca_fetch_plan::Refusal> {
        self.0.fetch_add(1, Ordering::SeqCst);
        let raw: Value = serde_json::from_str(&plan.text).unwrap();
        let tools = raw["composition"]["providers"].as_array().unwrap().iter().flat_map(|provider| provider["tools"].as_array().unwrap()).map(|tool| {
            serde_json::from_value::<broca_protocol::Tool>(json!({"name":tool["name"],"description":"fixture","input_schema":{"type":"object"},"module":"fixture"})).unwrap()
        }).collect();
        let text = raw["system_text_items"][0]["params"]["text"]
            .as_str()
            .unwrap_or("");
        let mut composition = raw["composition"].clone();
        composition["providers"]
            .as_array_mut()
            .unwrap()
            .retain(|provider| {
                !raw["tool_items"].as_array().unwrap().iter().any(|item| {
                    item["provider"] == provider["provider"] && item["optional"] == true
                })
            });
        Ok(broca_fetch_plan::Admitted {
            manifest: broca_records::record::PlanManifest {
                route_providers: Vec::new(),
                rich_ui: None,
                plan: broca_records::record::OpaqueJson::from_json_text(plan.text.clone()).unwrap(),
                plan_identity: plan.identity.clone(),
                composition_digest: cortexkit_role_tool_provider::catalog::composition_digest(
                    &composition,
                )
                .unwrap(),
                fetches: raw["tool_items"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|item| item["optional"] == true)
                    .map(|item| broca_records::record::ProviderFetch {
                        provider: item["provider"].as_str().unwrap().into(),
                        outcome: broca_records::record::FetchOutcome::Absent {
                            reason: "timeout".into(),
                        },
                    })
                    .collect(),
                tools: Arc::new(tools),
                system_text: text.into(),
                system_digest: text.into(),
                join_version: 1,
                role_versions: Default::default(),
                declarations: vec![],
            },
        })
    }
}

fn plan(names: &[&str], text: &str) -> Value {
    let providers = vec![
        json!({"provider":"fixture","tools":names.iter().map(|name| json!({"name":name,"capabilities":[]})).collect::<Vec<_>>()}),
    ];
    let composition = json!({"providers":providers,"step_transform_items":[]});
    json!({"tool_items":if names.is_empty() {vec![]} else {vec![json!({"provider":"fixture","params":{}})]},
        "system_text_items":[{"provider":"fixture","params":{"text":text}}], "step_transform_items":[],
        "composition_digest":cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),"composition":composition})
}

fn plan_with_absent_optional(text: &str) -> Value {
    let mut next = plan(&[], text);
    next["tool_items"] = json!([{"provider":"optional","params":{},"optional":true}]);
    next["composition"]["providers"]
        .as_array_mut()
        .unwrap()
        .push(json!({"provider":"optional","tools":[]}));
    next["composition_digest"] =
        cortexkit_role_tool_provider::catalog::composition_digest(&next["composition"])
            .unwrap()
            .into();
    next
}

async fn assert_effective_manifest(rig: &Rig, baseline: &Value) {
    let manifest = rig
        .admissions()
        .await
        .into_iter()
        .rev()
        .find_map(|admission| admission.manifest)
        .unwrap();
    assert_eq!(
        baseline["effective"]["composition_digest"],
        manifest.composition_digest
    );
    assert_eq!(
        baseline["effective"]["absent_items"],
        json!([
            {"provider":"optional","kind":"tool","reason":"timeout"}
        ])
    );
    assert_eq!(
        baseline["effective"]["absent_items"],
        serde_json::to_value(broca_fetch_plan::baseline_facts(&manifest).absent_items).unwrap()
    );
}

async fn call(rig: &mut Rig, method: &str, params: Value) -> Frame {
    rig.request(7, json!({"method":method,"params":params}))
        .await
}

async fn send(rig: &mut Rig, id: &str, supplied: Option<Value>, model: &str) -> Frame {
    let mut params =
        json!({"send_id":id,"prompt":"hello","model":{"provider":"fake","model":model}});
    if let Some(plan) = supplied {
        params["plan"] = plan;
    }
    call(rig, "session.send", params).await
}

async fn ready(tag: &str) -> (Rig, Arc<Admitter>, Value) {
    let mut rig = Rig::start(tag).await;
    rig.bind_as(
        7,
        Some(Principal::Reserved {
            module_id: "owner".into(),
        }),
    )
    .await;
    let admitter = Arc::new(Admitter::default());
    rig.registry().set_plan_admitter(admitter.clone());
    let initial = plan(&["work"], "original system");
    rig.script.push(&[Step::Text("first")]);
    let sent = send(&mut rig, "first", Some(initial.clone()), "fake").await;
    assert_eq!(sent.header.ty, FrameType::Response, "{sent:?}");
    assert!(result(&sent)["baseline"]["rungs"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .any(|r| r == "on_prefix_rebuild"));
    rig.wait_idle().await;
    (rig, admitter, initial)
}

async fn refresh(rig: &mut Rig, plan: &Value, policy: &str, generation: u64) -> Frame {
    call(
        rig,
        "session.refresh",
        json!({"plan":plan,"policy":policy,"generation":generation}),
    )
    .await
}

async fn baseline(rig: &mut Rig) -> Value {
    result(&call(rig, "session.baseline", json!({})).await)["baseline"].clone()
}

fn capture(name: &str, frame: &Frame) {
    if std::env::var_os("BROCA_CAPTURE_SAMPLES").is_some() {
        println!(
            "BROCA_SAMPLE {name} {}",
            std::str::from_utf8(&frame.body).unwrap()
        );
    }
}

/// Broca declares `turn_end_word`, so a refresh's plan may carry the word, but a malformed word is
/// refused naming the member before the refresh fetches a provider or writes a record.
#[tokio::test]
async fn malformed_turn_end_word_refuses_refresh_before_fetch_or_write() {
    let (mut rig, admitter, _) = ready("turn-end-word-refresh").await;
    let plan = plan(&[], "refreshed system");
    let mut malformed = plan.clone();
    malformed["turn_end_word"] = json!("sent ");
    let records = rig.records().await;
    let admissions = admitter.0.load(Ordering::SeqCst);

    let frame = refresh(&mut rig, &malformed, "immediately", 1).await;
    capture("session.refresh.turn_end_word_invalid.json", &frame);
    let refused = error(&frame);
    assert_eq!(refused["code"], "invalid_params", "{refused}");
    assert_eq!(refused["detail"]["field"], "plan.turn_end_word");
    assert_eq!(
        admitter.0.load(Ordering::SeqCst),
        admissions,
        "did not enter the admitter that fetches providers"
    );
    assert_eq!(
        rig.records().await,
        records,
        "no session record was written"
    );

    let accepted = refresh(&mut rig, &plan, "immediately", 1).await;
    assert_eq!(result(&accepted)["accepted_generation"], 1);
    assert_eq!(admitter.0.load(Ordering::SeqCst), admissions + 1);
    rig.finish().await;
}

async fn plan_view(rig: &mut Rig, sample: &str) -> Value {
    let frame = call(rig, "session.plan_view", json!({})).await;
    capture(sample, &frame);
    let view = result(&frame);
    serde_json::from_value::<cortexkit_role_llm_runner::plan_view::PlanView>(view.clone())
        .expect("the reply decodes as the contract's closed plan view");
    view
}

/// A refresh that changes only the plan's `turn_end_word` applies at the next run start, never
/// at acceptance: until then `session.plan_view` serves the applied plan without the word and
/// names the pending generation, and from that run on it serves the word. The model is offered
/// the same tools and system text throughout.
#[tokio::test]
async fn a_turn_end_word_refresh_is_served_by_plan_view_from_the_next_run() {
    let (mut rig, _, initial) = ready("turn-end-word-next-run").await;
    let before = plan_view(&mut rig, "session.plan_view.before_word.json").await;
    assert_eq!(before["generation"], 0);
    assert!(before.get("turn_end_word").is_none(), "{before}");

    let mut worded = initial.clone();
    worded["turn_end_word"] = json!("sent");
    let accepted = refresh(&mut rig, &worded, "immediately", 1).await;
    assert_eq!(result(&accepted)["accepted_generation"], 1);
    let pending = plan_view(&mut rig, "session.plan_view.word_pending.json").await;
    assert_eq!(pending["generation"], 0);
    assert_eq!(pending["pending"], json!({"generation": 1}));
    assert!(pending.get("turn_end_word").is_none(), "{pending}");
    assert_eq!(pending["system"], before["system"]);
    assert_eq!(pending["tools"], before["tools"]);

    rig.script.push(&[Step::Text("next")]);
    let sent = send(&mut rig, "second", None, "fake").await;
    assert_eq!(sent.header.ty, FrameType::Response, "{sent:?}");
    rig.wait_idle().await;
    let applied = plan_view(&mut rig, "session.plan_view.word_applied.json").await;
    assert_eq!(applied["generation"], 1);
    assert_eq!(applied["turn_end_word"], "sent");
    assert!(applied.get("pending").is_none(), "{applied}");
    assert_eq!(applied["system"], before["system"]);
    assert_eq!(applied["tools"], before["tools"]);
    assert_eq!(
        *rig.script.offered_tools.lock().unwrap(),
        vec![vec!["work".to_string()], vec!["work".to_string()]]
    );
    rig.finish().await;
}

#[tokio::test]
async fn refresh_applies_once_and_keeps_later_episodes_on_the_effective_manifest() {
    let (mut rig, admitter, _) = ready("change-next-run").await;
    let describe = call(&mut rig, "role.describe", json!({})).await;
    capture("role.describe.session_change.json", &describe);
    let initial = call(&mut rig, "session.baseline", json!({})).await;
    capture("session.baseline.initial.json", &initial);
    assert!(result(&initial)["baseline"].get("effective").is_none());
    let next = plan_with_absent_optional("refreshed system");
    let accepted = refresh(&mut rig, &next, "immediately", 1).await;
    assert_eq!(
        result(&accepted),
        json!({"accepted_generation":1,"pending":{"generation":1,"policy":"immediately"},"run_in_progress":false,"applies_from_next_run":true})
    );
    capture("session.refresh.json", &accepted);
    let pending = call(&mut rig, "session.baseline", json!({})).await;
    capture("session.baseline.pending.json", &pending);
    assert_eq!(result(&pending)["baseline"]["applied_generation"], 0);
    for id in ["second", "third"] {
        rig.script.push(&[Step::Text("next")]);
        let sent = send(&mut rig, id, Some(next.clone()), "fake").await;
        assert_eq!(sent.header.ty, FrameType::Response, "{sent:?}");
        rig.wait_idle().await;
    }
    assert_eq!(
        *rig.script.offered_tools.lock().unwrap(),
        vec![vec!["work".to_string()], vec![], vec![]]
    );
    for prompt in rig.script.prompts.lock().unwrap().iter().skip(1) {
        let text = serde_json::to_string(prompt).unwrap();
        assert!(text.contains("refreshed system"));
        assert!(!text.contains("original system"));
    }
    let applied = call(&mut rig, "session.baseline", json!({})).await;
    capture("session.baseline.applied.json", &applied);
    assert_eq!(result(&applied)["baseline"]["applied_generation"], 1);
    assert!(result(&applied)["baseline"].get("pending").is_none());
    assert_eq!(result(&applied)["baseline"]["tool_names"], json!(["work"]));
    let applied_baseline = &result(&applied)["baseline"];
    assert_eq!(applied_baseline["effective"]["applied_by"], "append");
    assert_effective_manifest(&rig, applied_baseline).await;
    assert_eq!(
        applied_baseline["composition_digest"],
        result(&initial)["baseline"]["composition_digest"]
    );
    assert_ne!(
        applied_baseline["composition_digest"],
        applied_baseline["effective"]["composition_digest"]
    );
    assert!(applied_baseline.get("absent_items").is_none());
    let before = rig.records().await;
    assert_eq!(
        refresh(&mut rig, &next, "immediately", 1).await.body,
        accepted.body
    );
    assert_eq!(rig.records().await, before);
    assert_eq!(admitter.0.load(Ordering::SeqCst), 2);
    rig.finish().await;
}

#[tokio::test]
async fn refresh_waits_for_real_rebuild_and_flush_survives_restart() {
    let (mut rig, _, initial) = ready("change-flush-recovery").await;
    let next = plan_with_absent_optional("after flush");
    let accepted = refresh(&mut rig, &next, "on_prefix_rebuild", 3).await;
    assert_eq!(result(&accepted)["applies_from_next_run"], false);
    rig.script.push(&[Step::Text("still old")]);
    assert_eq!(
        send(&mut rig, "before-flush", Some(initial), "fake")
            .await
            .header
            .ty,
        FrameType::Response
    );
    rig.wait_idle().await;
    assert_eq!(rig.script.offered_tools.lock().unwrap()[1], vec!["work"]);
    assert_eq!(baseline(&mut rig).await["pending"]["generation"], 3);
    rig.wait_closed().await;
    rig = rig.restart().await;
    rig.bind_as(
        7,
        Some(Principal::Reserved {
            module_id: "owner".into(),
        }),
    )
    .await;
    let flush = call(&mut rig, "session.flush_prefix", json!({"send_id":"flush"})).await;
    assert_eq!(result(&flush), json!({"pending_generation":3}));
    capture("session.flush_prefix.json", &flush);
    rig.wait_closed().await;
    rig = rig.restart().await;
    rig.bind_as(
        7,
        Some(Principal::Reserved {
            module_id: "owner".into(),
        }),
    )
    .await;
    let before = rig.records().await;
    assert_eq!(
        call(&mut rig, "session.flush_prefix", json!({"send_id":"flush"}))
            .await
            .body,
        flush.body
    );
    assert_eq!(rig.records().await, before);
    rig.script.push(&[Step::Text("new")]);
    assert_eq!(
        send(&mut rig, "after-flush", Some(next), "fake")
            .await
            .header
            .ty,
        FrameType::Response
    );
    rig.wait_idle().await;
    assert!(rig.script.offered_tools.lock().unwrap()[0].is_empty());
    let applied = baseline(&mut rig).await;
    assert_eq!(applied["effective"]["generation"], 3);
    assert_eq!(applied["effective"]["applied_by"], "fold");
    assert_effective_manifest(&rig, &applied).await;
    assert_eq!(
        applied["composition_digest"],
        applied["effective"]["composition_digest"]
    );
    assert_eq!(
        applied["absent_items"],
        applied["effective"]["absent_items"]
    );
    assert_eq!(applied["tool_names"], json!([]));
    rig.finish().await;
}

#[tokio::test]
async fn flush_waiting_before_refresh_and_model_switch_are_rebuild_points() {
    for flush_first in [true, false] {
        let (mut rig, _, _) = ready(if flush_first {
            "change-flush-first"
        } else {
            "change-model-switch"
        })
        .await;
        if flush_first {
            let flush = call(
                &mut rig,
                "session.flush_prefix",
                json!({"send_id":"empty-flush"}),
            )
            .await;
            assert_eq!(result(&flush), json!({}));
        }
        let next = plan(&[], "new");
        let accepted = refresh(&mut rig, &next, "on_prefix_rebuild", 1).await;
        assert_eq!(result(&accepted)["applies_from_next_run"], flush_first);
        rig.script.push(&[Step::Text("new")]);
        let sent = send(
            &mut rig,
            "new-run",
            None,
            if flush_first { "fake" } else { "other" },
        )
        .await;
        assert_eq!(sent.header.ty, FrameType::Response, "{sent:?}");
        rig.wait_idle().await;
        assert_eq!(baseline(&mut rig).await["applied_generation"], 1);
        assert!(rig.script.offered_tools.lock().unwrap()[1].is_empty());
        rig.finish().await;
    }
}

#[tokio::test]
async fn refresh_never_changes_a_running_episode_and_repeats_keep_the_original_reply() {
    let (mut rig, _, _) = ready("change-active").await;
    rig.script.hold_tool(true);
    rig.script
        .push(&[Step::Call("held"), Step::Text("old run ends")]);
    let started = send(&mut rig, "held-run", None, "fake").await;
    assert_eq!(started.header.ty, FrameType::Response);
    rig.wait_entered().await;
    let next = plan(&[], "new");
    let accepted = refresh(&mut rig, &next, "immediately", 1).await;
    assert_eq!(result(&accepted)["run_in_progress"], true);
    rig.script.hold_tool(false);
    rig.wait_idle().await;
    let tools = rig.script.offered_tools.lock().unwrap().clone();
    assert_eq!(tools, vec![vec!["work"], vec!["work"], vec!["work"]]);
    let before = rig.records().await;
    assert_eq!(
        refresh(&mut rig, &next, "immediately", 1).await.body,
        accepted.body
    );
    assert_eq!(rig.records().await, before);
    rig.wait_closed().await;
    rig = rig.restart().await;
    rig.bind_as(
        7,
        Some(Principal::Reserved {
            module_id: "owner".into(),
        }),
    )
    .await;
    let before = rig.records().await;
    assert_eq!(
        refresh(&mut rig, &next, "immediately", 1).await.body,
        accepted.body
    );
    assert_eq!(rig.records().await, before);
    rig.script.push(&[Step::Text("new run")]);
    assert_eq!(
        send(&mut rig, "new-run", Some(next), "fake")
            .await
            .header
            .ty,
        FrameType::Response
    );
    rig.wait_idle().await;
    assert!(rig.script.offered_tools.lock().unwrap()[0].is_empty());
    rig.finish().await;
}

#[tokio::test]
async fn episode_started_before_refresh_resumes_with_its_original_manifest() {
    for refreshed_episode in [false, true] {
        let (mut rig, _, _) = ready(if refreshed_episode {
            "change-resume-refreshed"
        } else {
            "change-resume-old"
        })
        .await;
        if refreshed_episode {
            let accepted = refresh(
                &mut rig,
                &plan(&["work"], "episode system"),
                "immediately",
                1,
            )
            .await;
            assert_eq!(accepted.header.ty, FrameType::Response);
        }
        rig.script.hold_tool(true);
        rig.script.push(&[Step::Call("held"), Step::Text("resume")]);
        let started = call(&mut rig, "session.send", json!({"send_id":"old-episode","prompt":"old","model":{"provider":"fake","model":"fake"},"on_restart":"resume"})).await;
        let old_run = result(&started)["run_id"].as_str().unwrap().to_string();
        rig.wait_entered().await;
        let before = rig
            .records()
            .await
            .into_iter()
            .find(|r| matches!(r, Record::RunStart(start) if start.run_id == old_run))
            .unwrap();
        let generation = if refreshed_episode { 2 } else { 1 };
        let accepted = refresh(
            &mut rig,
            &plan(&[], "pending system"),
            "immediately",
            generation,
        )
        .await;
        assert_eq!(accepted.header.ty, FrameType::Response);
        rig = rig.restart_at_tool_boundary().await;
        rig.bind_as(
            7,
            Some(Principal::Reserved {
                module_id: "owner".into(),
            }),
        )
        .await;
        rig.script.push(&[Step::Text("resumed")]);
        // As the module does once its routes are up: the session's actor opens, finds the run
        // paused for the restart and resumes it.
        rig.registry().enable_restart_resumes();
        rig.wait_idle().await;
        assert_eq!(
            rig.records()
                .await
                .iter()
                .filter(|r| matches!(r, Record::Resumed(_)))
                .count(),
            1,
            "the restart-paused run resumed once"
        );
        let after = rig
            .records()
            .await
            .into_iter()
            .find(|r| matches!(r, Record::RunStart(start) if start.run_id == old_run))
            .unwrap();
        assert_eq!(
            serde_json::to_vec(&after).unwrap(),
            serde_json::to_vec(&before).unwrap()
        );
        assert_eq!(rig.script.offered_tools.lock().unwrap()[0], vec!["work"]);
        let rendered = serde_json::to_string(&rig.script.prompts.lock().unwrap()[0]).unwrap();
        assert!(rendered.contains(if refreshed_episode {
            "episode system"
        } else {
            "original system"
        }));
        assert!(!rendered.contains("pending system"));
        assert_eq!(
            baseline(&mut rig).await["applied_generation"],
            u64::from(refreshed_episode)
        );
        rig.finish().await;
    }
}

fn error(frame: &Frame) -> Value {
    assert_eq!(frame.header.ty, FrameType::Error, "{frame:?}");
    serde_json::from_slice(&frame.body).unwrap()
}

fn vector(code: &str) -> Value {
    let vectors: Value = serde_json::from_str(
        cortexkit_role_llm_runner::vectors::file("session-change.json").unwrap(),
    )
    .unwrap();
    vectors["refusals"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["refusal"]["code"] == code)
        .unwrap()["refusal"]
        .clone()
}

#[tokio::test]
async fn refresh_and_policy_refusals_match_the_pinned_vectors_and_write_nothing() {
    let (mut rig, _, _) = ready("change-vector-refusals").await;
    let next = plan(&[], "new");
    let before = rig.records().await;
    let unsupported = error(&refresh(&mut rig, &next, "on_history_rebuild", 3).await);
    assert_eq!(unsupported, vector("rung_unsupported"));
    assert_eq!(rig.records().await, before);
    assert_eq!(
        refresh(&mut rig, &next, "on_prefix_rebuild", 3)
            .await
            .header
            .ty,
        FrameType::Response
    );
    assert_eq!(
        refresh(
            &mut rig,
            &plan(&["different"], "latest"),
            "on_prefix_rebuild",
            4
        )
        .await
        .header
        .ty,
        FrameType::Response
    );
    let before = rig.records().await;
    let superseded = error(
        &call(
            &mut rig,
            "session.refresh_policy",
            json!({"generation":3,"policy":"immediately","send_id":"superseded"}),
        )
        .await,
    );
    assert_eq!(superseded, vector("pending_superseded"));
    let stale = error(&refresh(&mut rig, &next, "immediately", 4).await);
    assert_eq!(stale["code"], "generation_stale");
    assert_eq!(stale["detail"], vector("generation_stale")["detail"]);
    assert_eq!(rig.records().await, before);
    // Apply generation 3 in a separate session so the vector's exact generation and cause match.
    rig.finish().await;
    let (mut rig, _, _) = ready("change-already-applied").await;
    refresh(&mut rig, &next, "on_prefix_rebuild", 3).await;
    call(&mut rig, "session.flush_prefix", json!({"send_id":"apply"})).await;
    rig.script.push(&[Step::Text("applied")]);
    assert_eq!(
        send(&mut rig, "apply-run", None, "fake").await.header.ty,
        FrameType::Response
    );
    rig.wait_idle().await;
    let before = rig.records().await;
    let applied = error(
        &call(
            &mut rig,
            "session.refresh_policy",
            json!({"generation":3,"policy":"immediately","send_id":"late"}),
        )
        .await,
    );
    assert_eq!(applied["code"], vector("already_applied")["code"]);
    assert_eq!(applied["detail"], vector("already_applied")["detail"]);
    assert_eq!(rig.records().await, before);
    rig.finish().await;
}

#[tokio::test]
async fn policy_repeat_remains_identical_after_application_and_restart() {
    let (mut rig, _, _) = ready("change-policy-repeat").await;
    let next = plan(&[], "new");
    let original = refresh(&mut rig, &next, "on_prefix_rebuild", 1).await;
    let params = json!({"generation":1,"policy":"immediately","send_id":"policy-1"});
    let changed = call(&mut rig, "session.refresh_policy", params.clone()).await;
    assert_eq!(
        result(&changed),
        json!({"pending":{"generation":1,"policy":"immediately"}})
    );
    capture("session.refresh_policy.json", &changed);
    assert_eq!(
        refresh(&mut rig, &next, "on_prefix_rebuild", 1).await.body,
        original.body
    );
    rig.script.push(&[Step::Text("applied")]);
    assert_eq!(
        send(&mut rig, "apply", None, "fake").await.header.ty,
        FrameType::Response
    );
    rig.wait_idle().await;
    rig.wait_closed().await;
    rig = rig.restart().await;
    rig.bind_as(
        7,
        Some(Principal::Reserved {
            module_id: "owner".into(),
        }),
    )
    .await;
    let before = rig.records().await;
    assert_eq!(
        call(&mut rig, "session.refresh_policy", params).await.body,
        changed.body
    );
    let reuse = error(
        &call(
            &mut rig,
            "session.refresh_policy",
            json!({"generation":1,"policy":"on_prefix_rebuild","send_id":"policy-1"}),
        )
        .await,
    );
    assert_eq!(reuse, vector("send_id_reuse"));
    assert_eq!(
        refresh(&mut rig, &next, "on_prefix_rebuild", 1).await.body,
        original.body
    );
    assert_eq!(rig.records().await, before);
    rig.finish().await;
}

#[tokio::test]
async fn all_three_ops_are_owner_only_and_requests_are_strict() {
    let (mut rig, _, _) = ready("change-owner").await;
    rig.bind_as(
        9,
        Some(Principal::Reserved {
            module_id: "other".into(),
        }),
    )
    .await;
    let before = rig.records().await;
    for (method, params) in [
        (
            "session.refresh",
            json!({"plan":plan(&[], "new"),"policy":"immediately","generation":1}),
        ),
        (
            "session.refresh_policy",
            json!({"generation":1,"policy":"immediately","send_id":"p"}),
        ),
        ("session.flush_prefix", json!({"send_id":"f"})),
    ] {
        let frame = rig
            .request(9, json!({"method":method,"params":params}))
            .await;
        assert_eq!(error(&frame)["code"], "scope_owner_mismatch");
    }
    assert_eq!(rig.records().await, before);
    for (method, params) in [
        (
            "session.refresh",
            json!({"plan":plan(&[], "new"),"policy":"unknown","generation":1}),
        ),
        (
            "session.refresh",
            json!({"plan":plan(&[], "new"),"policy":"immediately","generation":1,"extra":true}),
        ),
        (
            "session.refresh_policy",
            json!({"generation":1,"policy":"immediately","send_id":"p","extra":true}),
        ),
        ("session.flush_prefix", json!({"send_id":"f","extra":true})),
    ] {
        assert_eq!(
            error(&call(&mut rig, method, params).await)["code"],
            "invalid_params"
        );
    }
    assert_eq!(rig.records().await, before);
    rig.finish().await;
}

#[tokio::test]
async fn concurrent_identical_refreshes_fetch_and_write_once() {
    use broca_module::serve::ServeHandler;
    let (rig, admitter, _) = ready("change-concurrent").await;
    let next = plan(&[], "new").as_object().unwrap().clone();
    let owner = broca_protocol::BindPrincipal::Reserved {
        module_id: "owner".into(),
    };
    let scope = broca_protocol::SendScope::DaemonWithoutScopes;
    let registry = rig.registry().clone();
    let (one, two) = tokio::join!(
        registry.session_refresh(
            &rig.session,
            Some(&owner),
            &scope,
            next.clone(),
            "immediately".into(),
            1,
            Vec::new(),
            None,
            Default::default(),
        ),
        registry.session_refresh(
            &rig.session,
            Some(&owner),
            &scope,
            next,
            "immediately".into(),
            1,
            Vec::new(),
            None,
            Default::default(),
        ),
    );
    assert_eq!(one, two);
    assert!(one.is_ok());
    assert_eq!(admitter.0.load(Ordering::SeqCst), 2);
    assert_eq!(
        rig.records()
            .await
            .iter()
            .filter(|r| matches!(r, Record::SessionRefresh(_)))
            .count(),
        1
    );
    rig.finish().await;
}

#[tokio::test]
async fn a_follow_up_that_cannot_join_the_reply_takes_the_new_chat_model() {
    for choose_first in [true, false] {
        let mut rig = Rig::start(if choose_first {
            "pick-before"
        } else {
            "pick-after"
        })
        .await;
        rig.bind_as(
            7,
            Some(Principal::Reserved {
                module_id: "owner".into(),
            }),
        )
        .await;
        rig.registry()
            .set_plan_admitter(Arc::new(Admitter::default()));
        rig.script
            .push(&[Step::Text("old reply"), Step::Text("new reply")]);
        rig.script.hold_model(true);
        let first = send(&mut rig, "first", Some(plan(&[], "first system")), "fake").await;
        assert_eq!(first.header.ty, FrameType::Response, "{first:?}");
        rig.wait_entered().await;
        let mut next = plan(&[], "system for the selected model");
        next["model"] = json!({"provider":"fake","model":"tiered"});
        next["system_text_items"][0]["params"]["model"] = json!({"provider":"fake","id":"tiered"});
        let message =
            json!({"send_id":"follow", "prompt":"and this", "delivery":["steer", "idle_start"]});
        for change in [choose_first, !choose_first] {
            if change {
                let accepted = refresh(&mut rig, &next, "immediately", 1).await;
                assert_eq!(result(&accepted)["run_in_progress"], true);
            } else {
                let queued = call(&mut rig, "session.send", message.clone()).await;
                assert_eq!(result(&queued)["state"], "pending");
            }
        }
        let repeated = call(&mut rig, "session.send", message.clone()).await;
        assert_eq!(result(&repeated)["state"], "pending");
        rig.script.hold_model(false);
        rig.wait_idle().await;
        let status = call(&mut rig, "send.status", json!({"send_id":"follow"})).await;
        let state = result(&status);
        assert_eq!(state["state"], "finished", "{state}");
        assert_eq!(state["delivered"]["as"], "turn", "{state}");
        assert_eq!(state["delivered"]["ref"], state["run_id"]);
        let runs = rig.admissions().await;
        assert_eq!(
            runs.iter()
                .map(|run| run.model.model_id.as_str())
                .collect::<Vec<_>>(),
            ["fake", "tiered"]
        );
        let repeated = call(&mut rig, "session.send", message).await;
        assert_eq!(result(&repeated)["state"], "finished");
        assert_eq!(rig.script.prompts.lock().unwrap().len(), 2);
        rig.finish().await;
    }
}

#[tokio::test]
async fn pending_model_mismatch_writes_nothing_keeps_pending_and_allows_both_recoveries() {
    for supersede in [false, true] {
        let (mut rig, _, initial) = ready(if supersede {
            "change-model-supersede"
        } else {
            "change-model-recovery"
        })
        .await;
        let mut next = plan(&[], "model-specific system");
        next["system_text_items"][0]["params"]["model"] = json!({"provider":"fake","id":"other"});
        assert_eq!(
            refresh(&mut rig, &next, "immediately", 1).await.header.ty,
            FrameType::Response
        );
        let before = rig.records().await;
        for supplied in [None, Some(initial)] {
            let frame = send(&mut rig, "mismatched", supplied, "fake").await;
            capture("session.refresh.plan_model_mismatch.json", &frame);
            let refused = error(&frame);
            assert_eq!(refused["code"], "plan_model_mismatch");
            assert_eq!(refused["detail"]["generation"], 1);
            assert_eq!(
                refused["detail"]["send_model"],
                json!({"provider":"fake","id":"fake"})
            );
            assert_eq!(refused["detail"]["class"], "permanent");
            assert_eq!(rig.records().await, before);
        }
        let inherited = error(
            &call(
                &mut rig,
                "session.send",
                json!({"send_id":"inherited","prompt":"hello","delivery":["steer","idle_start"]}),
            )
            .await,
        );
        assert_eq!(inherited["code"], "plan_model_mismatch", "{inherited}");
        assert_eq!(
            inherited["detail"]["send_model"],
            json!({"provider":"fake","id":"fake"})
        );
        assert_eq!(rig.records().await, before);
        assert_eq!(baseline(&mut rig).await["pending"]["generation"], 1);
        rig.script.push(&[Step::Text("recovered")]);
        if supersede {
            let safe = plan(&[], "superseding system");
            assert_eq!(
                refresh(&mut rig, &safe, "immediately", 2).await.header.ty,
                FrameType::Response
            );
            assert_eq!(
                send(&mut rig, "mismatched", None, "fake").await.header.ty,
                FrameType::Response
            );
        } else {
            assert_eq!(
                send(&mut rig, "mismatched", Some(next), "other")
                    .await
                    .header
                    .ty,
                FrameType::Response
            );
        }
        rig.wait_idle().await;
        assert_eq!(
            baseline(&mut rig).await["applied_generation"],
            if supersede { 2 } else { 1 }
        );
        rig.finish().await;
    }
}

fn capture_runner_scope_sample(name: &str, frame: &Frame) {
    if let Some(root) = std::env::var_os("BROCA_LLM_RUNNER_SAMPLE_DIR") {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join(root);
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join(name), &frame.body).unwrap();
    }
}

async fn unwritten_flow_ready(tag: &str) -> (Rig, Arc<Admitter>, Value) {
    let mut rig = Rig::start_with_scopes(tag).await;
    let stamp = serde_json::from_value(json!({
        "owner":{"kind":"reserved","module_id":"owner-module"},
        "ref":"synthetic-flow","scope_epoch":1,"kind":"head","owner_authorized":true,
        "attributes":{"flow_id":"synthetic-flow"}
    }))
    .unwrap();
    rig.bind_with_scope(
        7,
        Some(Principal::Reserved {
            module_id: "flow-carrier".into(),
        }),
        Some(stamp),
    )
    .await;
    let admitter = Arc::new(Admitter::default());
    rig.registry().set_plan_admitter(admitter.clone());
    let initial = plan(&[], "original system");
    (rig, admitter, initial)
}

async fn frozen_flow_ready(tag: &str) -> (Rig, Arc<Admitter>, Value) {
    let (mut rig, admitter, initial) = unwritten_flow_ready(tag).await;
    rig.script.push(&[Step::Text("first")]);
    let sent = send(&mut rig, "first", Some(initial.clone()), "fake").await;
    assert_eq!(sent.header.ty, FrameType::Response, "{sent:?}");
    rig.wait_idle().await;
    (rig, admitter, initial)
}

#[tokio::test]
async fn frozen_flow_send_refuses_other_plan_senders_before_writes() {
    let (mut rig, admitter, mut changed) = frozen_flow_ready("frozen-plan-send").await;
    changed["senders"] = json!([{"module":"owner-module"}]);
    let before = rig.records().await;
    let fetched = admitter.0.load(Ordering::SeqCst);
    let refused = send(&mut rig, "refused", Some(changed), "fake").await;
    capture_runner_scope_sample("plan.senders.send.json", &refused);
    assert_eq!(refused.header.ty, FrameType::Error);
    let error: Value = serde_json::from_slice(&refused.body).unwrap();
    assert_eq!(error["code"], "invalid_params");
    assert_eq!(error["detail"]["field"], "plan.senders");
    assert_eq!(rig.records().await, before);
    assert_eq!(admitter.0.load(Ordering::SeqCst), fetched);
    rig.finish().await;
}

#[tokio::test]
async fn frozen_flow_refresh_refuses_other_plan_senders_before_writes() {
    let (mut rig, admitter, mut changed) = frozen_flow_ready("frozen-plan-refresh").await;
    rig.bind_as(
        7,
        Some(Principal::Reserved {
            module_id: "owner-module".into(),
        }),
    )
    .await;
    changed["senders"] = json!([{"module":"owner-module"}]);
    let before = rig.records().await;
    let fetched = admitter.0.load(Ordering::SeqCst);
    let refused = refresh(&mut rig, &changed, "immediately", 1).await;
    capture_runner_scope_sample("plan.senders.refresh.json", &refused);
    assert_eq!(refused.header.ty, FrameType::Error);
    let error: Value = serde_json::from_slice(&refused.body).unwrap();
    assert_eq!(error["code"], "invalid_params");
    assert_eq!(error["detail"]["field"], "plan.senders");
    assert_eq!(rig.records().await, before);
    assert_eq!(admitter.0.load(Ordering::SeqCst), fetched);
    changed["senders"] = json!([{"module":"flow-carrier"}]);
    assert_eq!(
        refresh(&mut rig, &changed, "immediately", 1)
            .await
            .header
            .ty,
        FrameType::Response
    );
    rig.finish().await;
}

#[tokio::test]
async fn flow_creation_refuses_other_plan_senders_before_actor_open() {
    let (mut rig, admitter, mut changed) = unwritten_flow_ready("frozen-plan-create").await;
    changed["senders"] = json!([{"module":"owner-module"}]);
    let before = rig.records().await;
    let refused = send(&mut rig, "refused", Some(changed), "fake").await;
    assert_eq!(refused.header.ty, FrameType::Error);
    let error: Value = serde_json::from_slice(&refused.body).unwrap();
    assert_eq!(error["code"], "invalid_params");
    assert_eq!(error["detail"]["field"], "plan.senders");
    assert_eq!(rig.records().await, before);
    assert_eq!(admitter.0.load(Ordering::SeqCst), 0);
    rig.finish().await;
}
