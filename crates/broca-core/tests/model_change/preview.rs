use broca_core::model_change::{
    accept_refresh, effective_selection, preview_model_change, AcceptanceDecision,
    AcceptedSelection, CostAssessment, CostFact, EffortSubstitution, ModelChangePreview,
    ModelTiming, NextStepFacts, PreviewEffect, RefreshInput, RefreshSelection, RefusalCauses,
    RunningSelection, SelectionContext, TimingFacts, TurnOrigin, UnreadableAttachments,
};
use cortexkit_role_llm_runner::head_selection::PlanModel;

use CostFact::{Absent, Known, Unknown};
use PreviewEffect::{
    AttachmentsUnreadable, CacheLost, EffortReplaced, ReasoningLost, TooLong, TurnReasoningLost,
    Unavailable,
};

#[derive(Debug, PartialEq, Eq)]
enum Cause {
    NotSignedIn,
    ModelNotOffered,
}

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

fn no_costs() -> TimingFacts<Cause> {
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

fn step(common: TimingFacts<Cause>) -> NextStepFacts<Cause> {
    NextStepFacts {
        common,
        turn_reasoning_lost: Absent,
    }
}

fn assessed_step(facts: TimingFacts<Cause>) -> ModelChangePreview<Cause> {
    let running = model("a");
    preview_model_change(
        &SelectionContext::new(true, Some(run(&running))),
        step(facts),
        no_costs(),
    )
}

fn counts(pictures: Option<u64>, documents: Option<u64>) -> UnreadableAttachments {
    UnreadableAttachments {
        pictures,
        documents,
    }
}

fn substituted_effort() -> EffortSubstitution {
    EffortSubstitution {
        from: "xhigh".into(),
        to: "high".into(),
    }
}

fn assert_step(
    preview: ModelChangePreview<Cause>,
    effects: Vec<PreviewEffect<Cause>>,
    incomplete: bool,
    ask: bool,
) {
    assert!(preview.basis.is_some());
    assert_eq!(preview.ask, ask);
    assert_eq!(
        preview.next_step,
        Some(CostAssessment {
            effects,
            incomplete
        })
    );
}

#[test]
fn all_measured_effects_compose_and_turn_reasoning_is_step_only() {
    fn causes() -> RefusalCauses<Cause> {
        RefusalCauses {
            first: Cause::NotSignedIn,
            rest: vec![Cause::ModelNotOffered],
        }
    }

    let running = model("a");
    let preview = preview_model_change(
        &SelectionContext::new(true, Some(run(&running))),
        NextStepFacts {
            common: TimingFacts {
                reasoning_lost: Known(()),
                cache_lost: Known(()),
                last_sent_input_tokens: Some(51),
                target_context_limit: Known(50),
                unreadable_attachments: Known(counts(Some(2), Some(3))),
                effort_substitution: Known(substituted_effort()),
                unavailable: Known(causes()),
            },
            turn_reasoning_lost: Known(()),
        },
        TimingFacts {
            reasoning_lost: Known(()),
            last_sent_input_tokens: Some(61),
            target_context_limit: Known(60),
            unavailable: Known(RefusalCauses {
                first: Cause::ModelNotOffered,
                rest: vec![],
            }),
            ..no_costs()
        },
    );
    assert_eq!(
        preview.next_run,
        CostAssessment {
            effects: vec![
                ReasoningLost,
                TooLong {
                    tokens: 61,
                    limit_tokens: 60
                },
                Unavailable(RefusalCauses {
                    first: Cause::ModelNotOffered,
                    rest: vec![]
                }),
            ],
            incomplete: false,
        }
    );
    assert_step(
        preview,
        vec![
            ReasoningLost,
            TurnReasoningLost,
            CacheLost { tokens_at_most: 51 },
            TooLong {
                tokens: 51,
                limit_tokens: 50,
            },
            AttachmentsUnreadable(counts(Some(2), Some(3))),
            EffortReplaced(substituted_effort()),
            Unavailable(causes()),
        ],
        false,
        true,
    );
}

#[test]
fn cache_loss_omits_an_unknown_count_but_retains_zero() {
    let missing = assessed_step(TimingFacts {
        cache_lost: Known(()),
        ..no_costs()
    });
    assert_step(missing, vec![], true, true);

    let zero = assessed_step(TimingFacts {
        cache_lost: Known(()),
        last_sent_input_tokens: Some(0),
        ..no_costs()
    });
    assert_step(zero, vec![CacheLost { tokens_at_most: 0 }], false, true);
}

#[test]
fn window_uses_a_strict_limit_and_requires_both_relevant_counts() {
    for (tokens, limit, incomplete) in [
        (Some(49), Known(50), false),
        (Some(50), Known(50), false),
        (None, Known(50), true),
        (Some(51), Unknown, true),
        (None, Unknown, true),
    ] {
        let preview = assessed_step(TimingFacts {
            last_sent_input_tokens: tokens,
            target_context_limit: limit,
            ..no_costs()
        });
        assert_step(preview, vec![], incomplete, incomplete);
    }
}

#[test]
fn attachment_effect_requires_a_positive_count_and_preserves_partial_measurements() {
    for (pictures, documents, effects, incomplete, ask) in [
        (Some(0), Some(0), vec![], false, false),
        (Some(0), None, vec![], true, true),
        (None, Some(0), vec![], true, true),
        (None, None, vec![], true, true),
        (
            Some(1),
            Some(0),
            vec![AttachmentsUnreadable(counts(Some(1), Some(0)))],
            false,
            true,
        ),
        (
            Some(0),
            Some(4),
            vec![AttachmentsUnreadable(counts(Some(0), Some(4)))],
            false,
            true,
        ),
        (
            Some(1),
            None,
            vec![AttachmentsUnreadable(counts(Some(1), None))],
            true,
            true,
        ),
        (
            None,
            Some(4),
            vec![AttachmentsUnreadable(counts(None, Some(4)))],
            true,
            true,
        ),
    ] {
        let preview = assessed_step(TimingFacts {
            unreadable_attachments: Known(counts(pictures, documents)),
            ..no_costs()
        });
        assert_step(preview, effects, incomplete, ask);
    }
}

#[test]
fn each_unknown_step_fact_requires_asking_without_inventing_an_effect() {
    let running = model("a");
    let context = SelectionContext::new(true, Some(run(&running)));
    for next_step in [
        step(TimingFacts {
            reasoning_lost: Unknown,
            ..no_costs()
        }),
        NextStepFacts {
            common: no_costs(),
            turn_reasoning_lost: Unknown,
        },
        step(TimingFacts {
            cache_lost: Unknown,
            ..no_costs()
        }),
        step(TimingFacts {
            unreadable_attachments: Unknown,
            ..no_costs()
        }),
        step(TimingFacts {
            effort_substitution: Unknown,
            ..no_costs()
        }),
        step(TimingFacts {
            unavailable: Unknown,
            ..no_costs()
        }),
    ] {
        assert_step(
            preview_model_change(&context, next_step, no_costs()),
            vec![],
            true,
            true,
        );
    }
}

#[test]
fn next_run_costs_and_unknowns_never_make_an_assessed_free_step_ask() {
    let running = model("a");
    let context = SelectionContext::new(true, Some(run(&running)));
    for (next_run, effects, incomplete) in [
        (
            TimingFacts {
                cache_lost: Known(()),
                last_sent_input_tokens: Some(98),
                ..no_costs()
            },
            vec![CacheLost { tokens_at_most: 98 }],
            false,
        ),
        (
            TimingFacts {
                cache_lost: Known(()),
                ..no_costs()
            },
            vec![],
            true,
        ),
    ] {
        let preview = preview_model_change(&context, step(no_costs()), next_run);
        assert_eq!(
            preview.next_run,
            CostAssessment {
                effects,
                incomplete
            }
        );
        assert_step(preview, vec![], false, false);
    }
}

#[test]
fn ineligible_contexts_suppress_step_costs_but_keep_next_run_costs() {
    let running = model("a");
    let contexts = [
        SelectionContext::new(true, None),
        SelectionContext::new(
            true,
            Some(RunningSelection {
                origin: TurnOrigin::Pinned,
                ..run(&running)
            }),
        ),
        SelectionContext::new(false, Some(run(&running))),
    ];
    for context in contexts {
        let preview = preview_model_change(
            &context,
            step(TimingFacts {
                cache_lost: Known(()),
                last_sent_input_tokens: Some(101),
                reasoning_lost: Unknown,
                ..no_costs()
            }),
            TimingFacts {
                reasoning_lost: Known(()),
                ..no_costs()
            },
        );
        assert_eq!(preview.basis, None);
        assert_eq!(preview.next_step, None);
        assert!(!preview.ask);
        assert_eq!(
            preview.next_run,
            CostAssessment {
                effects: vec![ReasoningLost],
                incomplete: false
            }
        );
    }
}

fn accept_preview(
    context: &SelectionContext<'_>,
    preview: &ModelChangePreview<Cause>,
    requested: &PlanModel,
    effective: &PlanModel,
) -> AcceptedSelection {
    let basis = preview.basis.as_ref().expect("preview of a following turn");
    let decision = accept_refresh(
        context,
        RefreshInput {
            selection: RefreshSelection::Requested {
                requested,
                effective,
                previous: None,
            },
            timing: Some(ModelTiming::NextStep),
            basis: Some(basis.as_str()),
            accepted_at_ms: 123,
        },
    )
    .expect("refresh is valid");
    let AcceptanceDecision::Fresh(selection) = decision else {
        panic!("expected a fresh choice, got {decision:?}");
    };
    selection
}

#[test]
fn substituted_effort_still_asks_when_the_effective_selection_equals_running() {
    let running = model("a").with_variant("high");
    let requested = model("a").with_variant("xhigh");
    let effective = effective_selection(model("a").with_variant("high"), None, None, false);
    let context = SelectionContext::new(true, Some(run(&running)));
    assert_eq!(effective, running);
    let preview = preview_model_change(
        &context,
        step(TimingFacts {
            effort_substitution: Known(substituted_effort()),
            ..no_costs()
        }),
        no_costs(),
    );
    let accepted = accept_preview(&context, &preview, &requested, &effective);
    assert_eq!(accepted.choice.timing, ModelTiming::NextStep);
    assert!(!accepted.is_waiting());
    assert_step(
        preview,
        vec![EffortReplaced(substituted_effort())],
        false,
        true,
    );
}

#[test]
fn a_free_effort_change_can_be_accepted_without_asking() {
    let running = model("a").with_variant("low");
    let target = model("a").with_variant("high");
    let context = SelectionContext::new(true, Some(run(&running)));
    let preview = preview_model_change(&context, step(no_costs()), no_costs());
    let accepted = accept_preview(&context, &preview, &target, &target);
    assert_step(preview, vec![], false, false);
    assert_eq!(accepted.choice.timing, ModelTiming::NextStep);
    assert_eq!(accepted.waiting_since_ms, Some(123));
}

#[test]
fn preview_basis_authorizes_the_running_choice_but_not_after_a_commit() {
    let running = model("a");
    let target = model("b");
    let context = SelectionContext::new(true, Some(run(&running)));
    let preview = preview_model_change(
        &context,
        step(TimingFacts {
            reasoning_lost: Known(()),
            ..no_costs()
        }),
        no_costs(),
    );
    assert!(preview.ask);
    let accepted = accept_preview(&context, &preview, &target, &target);
    assert_eq!(accepted.choice.timing, ModelTiming::NextStep);
    assert_eq!(accepted.choice.bound_basis, preview.basis);

    let moved = SelectionContext::new(
        true,
        Some(RunningSelection {
            committed_selection_revision: 20,
            ..run(&running)
        }),
    );
    let deferred = accept_preview(&moved, &preview, &target, &target);
    assert_eq!(deferred.choice.timing, ModelTiming::NextRun);
    assert_eq!(deferred.choice.bound_basis, None);
    assert_eq!(deferred.waiting_since_ms, Some(123));
}
