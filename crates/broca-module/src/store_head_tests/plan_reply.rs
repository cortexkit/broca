//! What a head says about how replies under the plan in force end.

use super::*;
use broca_records::record::PlanManifest;
use broca_session_loop::{parts::MemoryParts, run::manifest_parts};
use broca_session_store::{
    backend::{MemoryBackend, SessionAddr},
    head::SessionTriple,
    keys::DeploymentKey,
    record::{RefreshApplied, SessionRefresh, StepStart},
    synthetic::{Runs, Shape},
};
use serde_json::Value;

fn manifest(plan: &Value, identity: &str) -> PlanManifest {
    serde_json::from_value(json!({
        "plan": plan.to_string(), "plan_identity": identity, "composition_digest": identity,
        "fetches": [], "tools": [], "system_text": identity, "system_digest": identity,
        "join_version": 1, "role_versions": {},
    }))
    .unwrap()
}

/// A chat whose run is going under `plan`, or without a plan. `keep` changes what stands beside the
/// plan's setup parts.
async fn running(
    plan: Option<&Value>,
    keep: impl Fn(&mut Value),
) -> (Session<MemoryBackend>, MemoryParts) {
    let triple = SessionTriple {
        project_root: "/project".into(),
        harness: "test".into(),
        session: "plan-reply".into(),
    };
    let addr = SessionAddr("0123456789abcdef".into());
    let key = DeploymentKey::new(1, &[7; 32]);
    let mut session = Session::create(MemoryBackend::default(), addr, triple, &key, true)
        .await
        .unwrap();
    let mut parts = MemoryParts::default();
    let mut runs = Runs::new(&Shape::production(0), 0);
    for mut batch in [runs.start("r1"), runs.tool_step("r1", 1, 1)].concat() {
        for record in &mut batch {
            let (Record::RunStart(start), Some(plan)) = (record, plan) else {
                continue;
            };
            let plan = manifest(plan, "first");
            let mut kept = manifest_parts(&plan, &mut parts, &mut start.setup)
                .unwrap()
                .unwrap();
            keep(&mut kept);
            start.run_choices = Some(json!({"manifest": kept, "config": {"mid_run_apply": true}}));
        }
        session.append(&batch, true).await.unwrap();
    }
    (session, parts)
}

async fn head(session: &Session<MemoryBackend>, parts: &MemoryParts) -> broca_wire::HeadResponse {
    build(session, parts, true).await.unwrap().reply
}

/// Every head of the contract's samples says of a plan what this module's head says of it.
#[tokio::test]
async fn heads_say_of_a_plan_what_the_contracts_samples_say() {
    let file = cortexkit_role_llm_runner::vectors::file("turn-end-stamp.json").unwrap();
    let samples: Value = serde_json::from_str(file).unwrap();
    let mut without_a_plan = 0;
    for case in samples["heads"].as_array().unwrap() {
        let expected = case["answer"].get("plan_reply");
        // A plan names only what it has: no member for an unknown method, and none for no word.
        let plan = expected.map(|reply| {
            let mut plan = reply.clone();
            plan.as_object_mut()
                .unwrap()
                .retain(|_, member| !member.is_null());
            plan
        });
        without_a_plan += usize::from(plan.is_none());
        let (session, parts) = running(plan.as_ref(), |_| {}).await;
        let head = json!(head(&session, &parts).await);
        assert_eq!(head.get("plan_reply"), expected, "{}", case["name"]);
    }
    assert_eq!(without_a_plan, 1);
    for case in samples["plans"].as_array().unwrap() {
        let (session, parts) = running(Some(&case["plan"]), |_| {}).await;
        let reply = head(&session, &parts).await.plan_reply;
        assert_eq!(json!(reply), case["plan_reply"], "{}", case["name"]);
    }
}

/// A run that an earlier build started kept no word beside its plan. The head reads that plan
/// anyway, so it knows.
#[tokio::test]
async fn a_plan_stored_by_an_earlier_build_is_known_too() {
    for (plan, word) in [
        (json!({"turn_end_word": "sent"}), json!("sent")),
        (json!({}), Value::Null),
    ] {
        let earlier = |kept: &mut Value| {
            let removed = kept.as_object_mut().unwrap().remove("turn_end_word");
            assert_eq!(removed, Some(word.clone()));
        };
        let (session, parts) = running(Some(&plan), earlier).await;
        let reply = json!(head(&session, &parts).await.plan_reply);
        assert_eq!(reply, json!({"turn_end_word": word}));
    }
}

/// During a run the head says what its next words are written under: the old plan while a newer one
/// waits, and the newer one from its apply on. Neither step makes the history another one.
#[tokio::test]
async fn a_waiting_plan_is_not_in_force_until_it_applies() {
    let plan = json!({"reply_method": "say", "turn_end_word": "sent"});
    let (mut session, mut parts) = running(Some(&plan), |_| {}).await;
    let before = head(&session, &parts).await;
    assert_eq!(json!(before.plan_reply), plan);

    let mut setup = Vec::new();
    let next = manifest(&json!({"reply_method": "text"}), "second");
    let kept = manifest_parts(&next, &mut parts, &mut setup).unwrap();
    let refresh = Record::SessionRefresh(SessionRefresh {
        generation: 1,
        policy: broca_core::plan_notes::NOTES_UNTIL_REBUILD.into(),
        run_in_progress: true,
        applies_from_next_run: false,
        setup,
        manifest: kept,
        selection: None,
        refetch: Vec::new(),
        system_note: None,
        accepted_at_ms: None,
        model_timing: None,
    });
    session.append(&[refresh], true).await.unwrap();
    let waiting = head(&session, &parts).await;
    assert_eq!(waiting.plan_reply, before.plan_reply);

    let step = Record::StepStart(StepStart {
        run_id: "r1".into(),
        step_id: 2,
        mid: Some("second-step".into()),
        started_at_ms: None,
        account_ref: None,
        steers: Vec::new(),
        answer_check: None,
    });
    let apply = Record::RefreshApplied(RefreshApplied {
        generation: 1,
        applied_by: "fold".into(),
        manifest_digest: "second".into(),
        composition_digest: None,
        absent_items: Vec::new(),
        reason: None,
        at_step: Some(2),
        removals: Vec::new(),
    });
    session.append(&[step, apply], true).await.unwrap();
    let applied = head(&session, &parts).await;
    let expected = json!({"reply_method": "text", "turn_end_word": null});
    assert_eq!(json!(applied.plan_reply), expected);
    for head in [&waiting, &applied] {
        assert_eq!(head.history_version, before.history_version);
        assert_eq!(head.updated_at, before.updated_at);
    }
}
