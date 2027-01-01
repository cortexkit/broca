use super::*;
use broca_session_loop::spend_limit::{SpendCheckOwner, SpendCheckReply};
use std::sync::atomic::AtomicUsize;

const TRACKER: &str = "example-tracker";
const PENDING: &str =
    include_str!("../../test-vectors/budget-run-placement-v1/placement-pending.json");
const ALLOWED: &str =
    include_str!("../../test-vectors/budget-run-placement-v1/placement-allowed.json");
const NEXT: &str =
    include_str!("../../test-vectors/budget-run-placement-v1/second-step-allowed.json");

fn exchange(bytes: &str) -> Value {
    serde_json::from_str(bytes).unwrap()
}

pub(super) struct Tracker {
    modern: bool,
    approved_placement: AtomicBool,
    named_placement: AtomicBool,
    cards: AtomicUsize,
    questions: Mutex<Vec<Value>>,
}

impl Tracker {
    fn new(modern: bool) -> Self {
        Self {
            modern,
            approved_placement: AtomicBool::new(false),
            named_placement: AtomicBool::new(false),
            cards: AtomicUsize::new(0),
            questions: Mutex::new(Vec::new()),
        }
    }

    pub(super) fn describe(&self) -> SpendCheckOwner {
        SpendCheckOwner {
            issuer: TRACKER.into(),
            instance: Some("fixture".into()),
            running: true,
            accepts_unpriced: true,
            extends_unpriced: true,
            reports_limits: true,
            approves_runs: self.modern,
            releases_unused: false,
            approves_at_placement: self.modern,
        }
    }

    fn pending(&self) -> RoutingReply {
        self.cards.fetch_add(1, SeqCst);
        let pending = &exchange(PENDING)["reply"]["result"];
        Ok(Err(serde_json::to_vec(
            &json!({"code":"spend_limit_reached", "message":"limit reached",
            "detail": {"card_id": pending["card_id"], "limit": pending["limit"]}}),
        )
        .unwrap()))
    }

    fn approve(&self, params: &Value) -> RoutingReply {
        self.approve_at(params, "ultrafast")
    }

    fn approve_at(&self, params: &Value, level: &str) -> RoutingReply {
        let vector = exchange(ALLOWED);
        let allowed = &vector["reply"]["result"];
        let mut granted = approval(OPENAI_ALIAS_KEY, level, None);
        granted["budget_hold"]["hold_id"] = allowed["hold_id"].clone();
        granted["budget_hold"]["owner"] = TRACKER.into();
        if params["request_input_tokens"].is_u64() {
            granted["budget_hold"]["first_step_nanos"] =
                vector["request"]["params"]["est_cost_nanos"].clone();
        }
        self.approved_placement.store(true, SeqCst);
        self.named_placement
            .store(self.modern && params["run_id"] == RUN, SeqCst);
        reply(granted)
    }

    pub(super) fn verdict(&self, params: Value) -> SpendCheckReply {
        assert!(
            params.get("run").is_none(),
            "only Routing names the runner of a placement"
        );
        self.questions.lock().unwrap().push(params.clone());
        let next = exchange(NEXT);
        let reply = if params["card"] == "never" && params.get("credential_id").is_none() {
            assert!(params.get("run_id").is_none(), "a lookup is not a step");
            next["reply"].clone()
        } else if self.approved_placement.load(SeqCst)
            && self.named_placement.load(SeqCst)
            && params["run_id"] == RUN
        {
            assert_eq!(params["hold_id"], next["request"]["params"]["hold_id"]);
            next["reply"].clone()
        } else {
            self.cards.fetch_add(1, SeqCst);
            exchange(PENDING)["reply"].clone()
        };
        let verdict = broca_protocol::spend_budget::decode_verdict_reply(
            &serde_json::to_vec(&reply).unwrap(),
        )
        .unwrap();
        SpendCheckReply::Answer(Box::new(verdict))
    }
}

async fn rig(label: &str, modern_routing: bool, modern_tracker: bool) -> (Rig, Arc<Tracker>) {
    let attempts = AtomicUsize::new(0);
    let http = resume_http_fixture_with_response(move |_| {
        let index = attempts.fetch_add(1, SeqCst);
        if index >= 9 { return None; }
        let delta = json!({"id":"resume", "choices":[{"index":0,"delta":{"role":"assistant", "tool_calls":[
            {"index":0,"id":format!("call-{index}"),"type":"function","function":{"name":"fixture_tool","arguments":format!("{{\"index\":{index}}}")}}
        ]},"finish_reason":null}]});
        let finish = json!({"id":"resume", "choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}],
            "usage":{"prompt_tokens":1000,"completion_tokens":10}});
        Some((200, format!("data: {delta}\n\ndata: {finish}\n\ndata: [DONE]\n\n")))
    }).await;
    let mut rig = Rig::start_at(
        label,
        Target {
            provider: OPENAI_ALIAS,
            vendor: "openai",
            model: MODEL,
            level: "ultrafast",
        },
        http,
    )
    .await;
    rig.prompt = Some("A longer prompt already in the chat. ".repeat(128));
    let tracker = Arc::new(Tracker::new(modern_tracker));
    *rig.owner.placement_tracker.lock().unwrap() = Some(tracker.clone());
    rig.routing.prices_first_step.store(modern_routing, SeqCst);
    (rig, tracker)
}

async fn open_card(rig: &mut Rig, tracker: &Tracker) -> Value {
    rig.routing.answer(tracker.pending());
    let result = rig
        .run(StoreRunMode::Fresh, None, Stop::Never, false)
        .await
        .result
        .unwrap();
    assert_eq!(result.paused, Some(PauseReason::SpendLimit));
    assert_eq!(tracker.cards.load(SeqCst), 1);
    assert!(tracker.questions.lock().unwrap().is_empty());
    assert!(rig.http.requests.lock().unwrap().is_empty());
    rig.routing.asked()[0].1.clone()
}

#[tokio::test]
async fn first_step_pricing_one_card_for_ten_model_steps() {
    if !run_catalog_drift_child(
        "saved_admission::run_approval::first_step_pricing_one_card_for_ten_model_steps",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    for (label, routing_supported, tracker_supported, restart, steps, cards) in [
        ("ten-steps", true, true, false, 10, 1),
        ("restart-card", true, true, true, 10, 1),
        ("old-routing", false, true, false, 0, 2),
        ("old-tracker", true, false, false, 1, 2),
    ] {
        let (mut rig, tracker) = rig(label, routing_supported, tracker_supported).await;
        let original = open_card(&mut rig, &tracker).await;
        assert_eq!(
            original.get("request_input_tokens").is_some(),
            routing_supported
        );
        assert_eq!(
            original.get("run_id").is_some(),
            routing_supported && tracker_supported
        );
        if restart {
            rig.restart_executor().await;
            rig.budget = Arc::new(
                RunBudget::new(rig.owner.clone(), rig.request(None).session).from_recovery(true),
            );
            rig.routing.prices_first_step.store(false, SeqCst);
        }
        rig.routing.answer(tracker.approve(&original));
        let result = rig.recheck(None).await.result.unwrap();
        assert_eq!(
            result.paused,
            (cards == 2).then_some(PauseReason::SpendLimit),
            "{label}"
        );
        assert_eq!(
            rig.routing.asked()[1].1,
            original,
            "{label}: repeat the saved admission exactly"
        );
        assert_eq!(tracker.cards.load(SeqCst), cards, "{label}");
        assert_eq!(rig.http.requests.lock().unwrap().len(), steps, "{label}");
        if cards == 1 {
            let questions = tracker.questions.lock().unwrap();
            assert_eq!(questions.len(), 9, "{label}: no second first-step quote");
            assert_eq!(questions[0]["request_id"], format!("{RUN}:step-2"));
            assert!(questions.iter().all(|question| question["run_id"] == RUN));
            assert!(!rig.public.join("\n").contains("first_step_grant"));
        }
        rig.close().await;
    }
}

#[tokio::test]
async fn first_step_grant_keeps_the_approved_level_across_the_openai_refreeze() {
    if !run_catalog_drift_child("saved_admission::run_approval::first_step_grant_keeps_the_approved_level_across_the_openai_refreeze") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    for (level, wire) in [("fast", "priority"), ("standard", "default")] {
        let (mut rig, tracker) = rig(level, true, true).await;
        let original = open_card(&mut rig, &tracker).await;
        assert_eq!(original["service_tier"], "ultrafast");
        rig.routing.answer(tracker.approve_at(&original, level));
        let result = rig.recheck(None).await.result.unwrap();
        assert_eq!(result.reason, RunFinishReason::Completed);
        assert_eq!(tracker.cards.load(SeqCst), 1);
        let records = rig.records().await;
        let auth = records
            .iter()
            .find_map(|(_, record)| match record {
                Record::AuthRefrozen(auth) => Some(&auth.auth_selection),
                _ => None,
            })
            .unwrap();
        assert_eq!(auth["first_step_grant"]["service_tier"], level);
        let config = rig.run_config().await;
        assert!(config.service_tier.is_none());
        assert_eq!(config.frozen_render_config["service_tier"], wire);
        assert_eq!(config.frozen_render_config["service_tier_applied"], level);
        assert_eq!(
            body(&rig.http.requests.lock().unwrap()[0])["service_tier"],
            wire
        );
        assert_eq!(
            tracker.questions.lock().unwrap().len(),
            9,
            "the first step forms no question"
        );
        assert_eq!(
            tracker.questions.lock().unwrap()[0]["request_id"],
            format!("{RUN}:step-2")
        );
        assert!(!rig.public.join("\n").contains("first_step_grant"));
        rig.close().await;
    }
}

#[tokio::test]
async fn first_step_pricing_a_declined_placement_does_not_spend() {
    if !run_catalog_drift_child(
        "saved_admission::run_approval::first_step_pricing_a_declined_placement_does_not_spend",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let (mut rig, tracker) = rig("declined-placement", true, true).await;
    let original = open_card(&mut rig, &tracker).await;
    let pending = &exchange(PENDING)["reply"]["result"];
    rig.routing.answer(Ok(Err(serde_json::to_vec(
        &json!({"code":"spend_limit_reached", "message":"declined",
        "detail":{"limit":pending["limit"],"card_id":pending["card_id"]}}),
    )
    .unwrap())));
    let result = rig.recheck(None).await.result.unwrap();
    assert_eq!(result.paused, Some(PauseReason::SpendLimit));
    assert_eq!(rig.routing.asked()[1].1, original);
    assert_eq!(tracker.cards.load(SeqCst), 1);
    assert!(tracker.questions.lock().unwrap().is_empty());
    assert!(rig.http.requests.lock().unwrap().is_empty());
    rig.close().await;
}

#[tokio::test]
async fn first_step_pricing_a_cancelled_turn_can_return_the_unused_hold_after_restart() {
    if !run_catalog_drift_child("saved_admission::run_approval::first_step_pricing_a_cancelled_turn_can_return_the_unused_hold_after_restart") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let (mut rig, tracker) = rig("stop-before-first-step", true, true).await;
    rig.routing
        .answer(tracker.approve(&json!({"request_input_tokens":1000, "run_id":RUN})));
    let end = rig
        .run(StoreRunMode::Fresh, None, Stop::AfterGrant, false)
        .await
        .result
        .unwrap();
    assert!(end.paused.is_none());
    assert!(rig.http.requests.lock().unwrap().is_empty());
    let run = rig.session.operations.run.as_ref().unwrap();
    assert!(run.finished.is_some());
    let hold = exchange(ALLOWED)["reply"]["result"]["hold_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let cold = RunBudget::new(rig.owner.clone(), rig.request(None).session).from_recovery(true);
    cold.recover_unused_first_step_hold(run);
    cold.mark_run_ended();
    cold.release_abandoned_hold(RUN);
    broca_test_support::wait_until("release of the unused placement", || async {
        let releases = rig.owner.released.lock().unwrap();
        if releases.as_slice() == [hold.as_str()] {
            Ok(())
        } else {
            Err(format!("releases: {releases:?}"))
        }
    })
    .await;
    assert!(
        tracker.questions.lock().unwrap().is_empty(),
        "cancellation does not open a new hold"
    );
    rig.close().await;
}

#[tokio::test]
async fn first_step_pricing_a_joined_message_asks_only_for_the_difference() {
    if !run_catalog_drift_child("saved_admission::run_approval::first_step_pricing_a_joined_message_asks_only_for_the_difference") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let (mut rig, tracker) = rig("joined-before-first-step", true, true).await;
    let original = open_card(&mut rig, &tracker).await;
    let extra = "The message joined the turn before its first request. ".repeat(2_500);
    rig.session
        .append(
            &[Record::Steer(broca_session_store::record::Steer {
                input: vec![broca_protocol::Message::new(
                    broca_protocol::Role::User,
                    vec![broca_protocol::ContentBlock::Text { text: extra.into() }],
                )],
                written_at_ms: None,
                tags_v1: None,
                receipt: None,
                media: vec![],
                message_marks: None,
                named_speaker: None,
                kept_notice: None,
            })],
            true,
        )
        .await
        .unwrap();
    rig.routing.answer(tracker.approve(&original));
    let end = rig.recheck(None).await.result.unwrap();
    assert_eq!(end.reason, RunFinishReason::Completed);
    assert_eq!(tracker.cards.load(SeqCst), 1);
    let bytes = rig.http.requests.lock().unwrap()[0].body.len() as u64;
    let covered = exchange(ALLOWED)["request"]["params"]["est_cost_nanos"]
        .as_u64()
        .unwrap();
    let first = tracker.questions.lock().unwrap()[0].clone();
    assert_eq!(first["request_id"], format!("{RUN}:step-1"));
    assert_eq!(
        first["est_cost_nanos"],
        bytes / 4 * 3_000 + 100 * 4_000 - covered
    );
    assert_eq!(
        first["hold_id"],
        exchange(ALLOWED)["reply"]["result"]["hold_id"]
    );
    assert_eq!(
        rig.routing.asked()[1].1,
        original,
        "don't include joined messages in the repeat"
    );
    rig.close().await;
}
