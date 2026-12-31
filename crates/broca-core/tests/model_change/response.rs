use broca_core::model_change::{
    model_change_costs, CostFact, EffortSubstitution, NextStepFacts, RefusalCauses,
    RunningSelection, SelectionContext, TimingFacts, TurnOrigin, UnreadableAttachments,
};
use cortexkit_role_llm_runner::{
    causes::{CauseThing, LlmRunnerCause},
    head_selection::{ModelChangeCosts, PlanModel},
};
use serde_json::{json, Value};

use CostFact::{Absent, Known, Unknown};

fn model(name: &str) -> PlanModel {
    PlanModel::new("synthetic", name)
}

fn run(effective: &PlanModel) -> RunningSelection<'_> {
    RunningSelection {
        lineage_id: "lineage-1",
        run_id: "run-1",
        committed_selection_revision: 10,
        origin: TurnOrigin::FollowsSession,
        effective,
    }
}

fn no_costs() -> TimingFacts<LlmRunnerCause> {
    TimingFacts {
        reasoning_lost: Absent,
        cache_lost: Absent,
        last_sent_input_tokens: None,
        target_context_limit: Absent,
        unreadable_attachments: Absent,
        effort_substitution: Absent,
        unavailable: Absent,
    }
}

fn step(common: TimingFacts<LlmRunnerCause>) -> NextStepFacts<LlmRunnerCause> {
    NextStepFacts {
        common,
        turn_reasoning_lost: Absent,
    }
}

fn round_trip(response: &ModelChangeCosts) -> (Value, ModelChangeCosts) {
    let bytes = serde_json::to_vec(response).unwrap();
    let decoded: ModelChangeCosts = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(&decoded, response);
    assert!(decoded.ask_consistent());
    assert_eq!(serde_json::to_vec(&decoded).unwrap(), bytes);
    (serde_json::from_slice(&bytes).unwrap(), decoded)
}

#[test]
fn only_supported_following_runs_disclose_basis_or_step_costs() {
    let running = model("running").with_variant("low");
    let session = model("picker");
    let target = model("target").with_variant("high");
    for (supported, snapshot, current, eligible) in [
        (true, Some(run(&running)), &running, true),
        (
            true,
            Some(RunningSelection {
                origin: TurnOrigin::Pinned,
                ..run(&running)
            }),
            &running,
            false,
        ),
        (true, None, &session, false),
        (false, Some(run(&running)), &running, false),
    ] {
        let response = model_change_costs(
            supported,
            snapshot,
            &session,
            target.clone(),
            step(TimingFacts {
                reasoning_lost: Known(()),
                ..no_costs()
            }),
            TimingFacts {
                cache_lost: Known(()),
                last_sent_input_tokens: Some(5),
                ..no_costs()
            },
        )
        .unwrap();
        let mut expected = json!({
            "current": current,
            "model": {"provider":"synthetic", "model":"target", "variant":"high"},
            "ask": eligible,
            "next_step": [],
            "next_run": [{"code":"cache_lost", "values":{"tokens_at_most":5}}],
        });
        if eligible {
            let context = SelectionContext::new(true, Some(run(&running)));
            expected["run_id"] = json!("run-1");
            expected["basis"] = json!(context.basis().unwrap().as_str());
            expected["next_step"] = json!([{"code":"reasoning_lost"}]);
        }
        assert_eq!(round_trip(&response).0, expected);
    }
}

#[test]
fn all_effects_round_trip_with_exact_values_and_typed_causes() {
    let running = model("a").with_variant("xhigh");
    let target = model("b").with_variant("high");
    let no_sign_in = LlmRunnerCause::NoSignIn {
        provider: CauseThing::new("synthetic").unwrap(),
    };
    let model_missing = LlmRunnerCause::ModelMissing {
        model: CauseThing::new("b").unwrap(),
        provider: None,
    };
    let response = model_change_costs(
        true,
        Some(run(&running)),
        &running,
        target,
        NextStepFacts {
            common: TimingFacts {
                reasoning_lost: Known(()),
                cache_lost: Known(()),
                last_sent_input_tokens: Some(51),
                target_context_limit: Known(50),
                unreadable_attachments: Known(UnreadableAttachments {
                    pictures: Some(2),
                    documents: Some(3),
                }),
                effort_substitution: Known(EffortSubstitution {
                    from: "xhigh".into(),
                    to: "high".into(),
                }),
                unavailable: Known(RefusalCauses {
                    first: no_sign_in.clone(),
                    rest: vec![model_missing.clone()],
                }),
            },
            turn_reasoning_lost: Known(()),
        },
        TimingFacts {
            unavailable: Known(RefusalCauses {
                first: model_missing.clone(),
                rest: vec![],
            }),
            ..no_costs()
        },
    )
    .unwrap();

    let (wire, decoded) = round_trip(&response);
    assert_eq!(wire["ask"], true);
    assert_eq!(
        wire["next_step"],
        json!([
            {"code":"reasoning_lost"},
            {"code":"turn_reasoning_lost"},
            {"code":"cache_lost", "values":{"tokens_at_most":51}},
            {"code":"too_long", "values":{"tokens":51, "limit_tokens":50}},
            {"code":"attachments_unreadable", "values":{"pictures":2, "documents":3}},
            {"code":"effort_replaced", "values":{"from":"xhigh", "to":"high"}},
            {"code":"unavailable", "values":{"causes":[no_sign_in.cause(), model_missing.cause()]}},
        ])
    );
    assert_eq!(
        wire["next_run"],
        json!([{"code":"unavailable", "values":{"causes":[model_missing.cause()]}}])
    );
    let costs = &decoded.next_step;
    assert_eq!(costs[2].tokens_at_most(), Some(51));
    assert_eq!(
        (costs[3].tokens(), costs[3].limit_tokens()),
        (Some(51), Some(50))
    );
    assert_eq!(
        (costs[4].pictures(), costs[4].documents()),
        (Some(2), Some(3))
    );
    assert_eq!(
        (costs[5].effort_from(), costs[5].effort_to()),
        (Some("xhigh"), Some("high"))
    );
    assert_eq!(costs[6].causes().unwrap().first(), &no_sign_in.cause());
    assert_eq!(
        decoded.next_run[0].causes().unwrap().first(),
        &model_missing.cause()
    );
}

#[test]
fn partial_counts_omit_unknown_and_keep_reported_zero() {
    let running = model("a");
    for (pictures, documents, expected) in [
        (
            Some(2),
            None,
            json!([{"code":"attachments_unreadable", "values":{"pictures":2}}]),
        ),
        (
            None,
            Some(3),
            json!([{"code":"attachments_unreadable", "values":{"documents":3}}]),
        ),
        (
            Some(0),
            Some(3),
            json!([{"code":"attachments_unreadable", "values":{"pictures":0, "documents":3}}]),
        ),
        (Some(0), None, json!([])),
        (None, Some(0), json!([])),
    ] {
        let response = model_change_costs(
            true,
            Some(run(&running)),
            &running,
            model("b"),
            step(TimingFacts {
                unreadable_attachments: Known(UnreadableAttachments {
                    pictures,
                    documents,
                }),
                ..no_costs()
            }),
            TimingFacts {
                cache_lost: Known(()),
                last_sent_input_tokens: Some(0),
                ..no_costs()
            },
        )
        .unwrap();
        let (wire, decoded) = round_trip(&response);
        assert_eq!(wire["ask"], true);
        assert_eq!(wire["next_step"], expected);
        assert_eq!(
            wire["next_run"],
            json!([{"code":"cache_lost", "values":{"tokens_at_most":0}}])
        );
        assert_eq!(decoded.next_run[0].tokens_at_most(), Some(0));
    }
}

#[test]
fn only_next_step_unknown_asks_when_both_cost_lists_are_empty() {
    let running = model("a");
    let unknown_cache_count = || TimingFacts {
        cache_lost: Known(()),
        ..no_costs()
    };
    for (next_step, next_run, ask) in [
        (step(unknown_cache_count()), no_costs(), true),
        (step(no_costs()), unknown_cache_count(), false),
        (
            step(no_costs()),
            TimingFacts {
                unavailable: Unknown,
                ..no_costs()
            },
            false,
        ),
    ] {
        let response = model_change_costs(
            true,
            Some(run(&running)),
            &running,
            model("b"),
            next_step,
            next_run,
        )
        .unwrap();
        let (wire, _) = round_trip(&response);
        assert_eq!(wire["ask"], ask);
        assert_eq!(wire["next_step"], json!([]));
        assert_eq!(wire["next_run"], json!([]));
        assert_eq!(wire.as_object().unwrap().len(), 7);
    }
}

#[test]
fn basis_changes_for_a_to_b_to_a_commits() {
    let a = model("a");
    let b = model("b");
    let reply = |effective: &PlanModel, committed_selection_revision| {
        let response = model_change_costs(
            true,
            Some(RunningSelection {
                committed_selection_revision,
                ..run(effective)
            }),
            &b,
            a.clone(),
            step(no_costs()),
            no_costs(),
        )
        .unwrap();
        let (_, decoded) = round_trip(&response);
        assert_eq!(decoded.current, *effective);
        assert_eq!(decoded.run_id.as_deref(), Some("run-1"));
        decoded.basis.unwrap()
    };
    let original = reply(&a, 10);
    let changed = reply(&b, 20);
    let returned = reply(&a, 30);
    assert_ne!(original, changed);
    assert_ne!(changed, returned);
    assert_ne!(original, returned);
    assert_eq!(returned, reply(&a, 30));
}

#[test]
fn preview_uses_the_priority_of_each_request_even_when_effort_keeps_the_prefix() {
    use broca_core::compaction_v2::{conditions::SendContext, protocol::setup::ModelRef};
    use cortexkit_role_llm_runner::service_tier::ServiceTier;

    let snapshot = |selection: &PlanModel| {
        let mut model = ModelRef::new(&selection.provider, &selection.model);
        model.service_tier = selection.service_tier.map(|tier| tier.as_str().to_owned());
        model.variant = selection.variant.clone();
        SendContext {
            model,
            account: None,
            surface: String::new(),
            thinking: None,
            effort_keeps_cache: true,
        }
    };
    for (from, to, loses) in [
        (None, Some(ServiceTier::Fast), true),
        (Some(ServiceTier::Fast), None, true),
        (Some(ServiceTier::Fast), Some(ServiceTier::Ultrafast), true),
        (Some(ServiceTier::Standard), None, false),
        (None, Some(ServiceTier::Standard), false),
    ] {
        let mut current = model("a").with_variant("high");
        current.service_tier = from;
        let mut target = model("a").with_variant("low");
        target.service_tier = to;
        let before = snapshot(&current);
        let after = snapshot(&target);
        for tokens in [None, Some(127)] {
            let mut now = no_costs();
            now.last_sent_input_tokens = tokens;
            now.compare_selection(Known(&before), &after);
            let response = model_change_costs(
                true,
                Some(run(&current)),
                &current,
                target.clone(),
                step(now),
                no_costs(),
            )
            .unwrap();
            let (wire, _) = round_trip(&response);
            assert_eq!(wire["ask"], loses);
            assert_eq!(wire["next_run"], json!([]));
            let expected = if loses && tokens.is_some() {
                json!([{"code":"cache_lost", "values":{"tokens_at_most":127}}])
            } else {
                json!([])
            };
            assert_eq!(wire["next_step"], expected);
        }
        // A caller's turn-only override keeps the old tier for the next step.
        let mut later = no_costs();
        later.last_sent_input_tokens = Some(127);
        later.compare_selection(Known(&before), &after);
        let mut now = no_costs();
        now.compare_selection(Known(&before), &before);
        let reply = model_change_costs(
            true,
            Some(run(&current)),
            &current,
            target.clone(),
            step(now),
            later,
        )
        .unwrap();
        assert!(!reply.ask);
        assert!(reply.next_step.is_empty());
        assert_eq!(reply.next_run.len(), usize::from(loses));
        let mut uncertain = no_costs();
        uncertain.compare_selection(Unknown, &after);
        let reply = model_change_costs(
            true,
            Some(run(&current)),
            &current,
            target,
            step(uncertain),
            no_costs(),
        )
        .unwrap();
        assert!(reply.ask && reply.next_step.is_empty());
    }
}

#[test]
fn unchanged_free_selection_does_not_ask() {
    let running = model("a").with_variant("high");
    let response = model_change_costs(
        true,
        Some(run(&running)),
        &running,
        running.clone(),
        step(no_costs()),
        no_costs(),
    )
    .unwrap();
    let (wire, _) = round_trip(&response);
    assert_eq!(wire["current"], wire["model"]);
    assert_eq!(wire["ask"], false);
    assert_eq!(wire["next_step"], json!([]));
    assert_eq!(wire["next_run"], json!([]));
}
