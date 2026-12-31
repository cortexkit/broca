use broca_core::model_change::{
    accept_refresh, effective_selection, AcceptanceDecision, AcceptanceRefusal, AcceptedChoice,
    AcceptedSelection, ModelTiming, RefreshInput, RefreshSelection, RunningSelection,
    SelectionContext, SendProvenance, TurnOrigin,
};
use cortexkit_role_llm_runner::{head_selection::PlanModel, service_tier::ServiceTier};

use ModelTiming::{NextRun, NextStep};
use ServiceTier::{Fast, Standard};
use TurnOrigin::{FollowsSession, Pinned};

fn model(name: &str) -> PlanModel {
    PlanModel::new("synthetic", name)
}

fn inherited() -> SendProvenance {
    SendProvenance {
        model_was_omitted: true,
        is_fork: false,
        has_explicit_route: false,
        has_route_decision: false,
    }
}

fn run(effective: &PlanModel) -> RunningSelection<'_> {
    RunningSelection {
        lineage_id: "lineage-1",
        run_id: "run-1",
        committed_selection_revision: 10,
        origin: FollowsSession,
        effective,
    }
}

fn accept(
    context: &SelectionContext<'_>,
    selection: RefreshSelection<'_>,
    timing: Option<ModelTiming>,
    basis: Option<&str>,
    accepted_at_ms: u64,
) -> Result<AcceptanceDecision, AcceptanceRefusal> {
    accept_refresh(
        context,
        RefreshInput {
            selection,
            timing,
            basis,
            accepted_at_ms,
        },
    )
}

fn requested<'a>(
    model: &'a PlanModel,
    previous: Option<&'a AcceptedChoice>,
) -> RefreshSelection<'a> {
    RefreshSelection::Requested {
        requested: model,
        effective: model,
        previous,
    }
}

fn fresh(decision: AcceptanceDecision) -> AcceptedSelection {
    let AcceptanceDecision::Fresh(selection) = decision else {
        panic!("expected a fresh choice, got {decision:?}");
    };
    selection
}

fn carried(decision: AcceptanceDecision) -> AcceptedSelection {
    let AcceptanceDecision::Carried(selection) = decision else {
        panic!("expected a carried choice, got {decision:?}");
    };
    selection
}

#[test]
fn origin_uses_starting_send_provenance_not_resolved_model() {
    assert_eq!(
        TurnOrigin::from_provenance(Some(inherited())),
        FollowsSession
    );
    assert_eq!(TurnOrigin::from_provenance(None), Pinned);
    for provenance in [
        SendProvenance {
            model_was_omitted: false,
            ..inherited()
        },
        SendProvenance {
            is_fork: true,
            ..inherited()
        },
        SendProvenance {
            has_explicit_route: true,
            ..inherited()
        },
        SendProvenance {
            has_route_decision: true,
            ..inherited()
        },
    ] {
        assert_eq!(TurnOrigin::from_provenance(Some(provenance)), Pinned);
    }
}

#[test]
fn effective_tier_distinguishes_omitted_override_from_explicit_standard() {
    let resolved = model("a").with_variant("high").with_service_tier(Fast);
    for (plan_tier, tier_override, supported, expected) in [
        (Some(Fast), None, true, Some(Fast)),
        (Some(Fast), Some(Standard), true, Some(Standard)),
        (Some(Fast), Some(Standard), false, Some(Fast)),
        (None, Some(Fast), false, None),
        (None, Some(Standard), true, Some(Standard)),
        (None, None, true, None),
    ] {
        let selection = effective_selection(resolved.clone(), plan_tier, tier_override, supported);
        assert_eq!(selection.provider, "synthetic");
        assert_eq!(selection.model, "a");
        assert_eq!(selection.variant.as_deref(), Some("high"));
        assert_eq!(selection.service_tier, expected);
    }
}

#[test]
fn locked_plan_model_equality_normalizes_only_standard_tier() {
    let omitted = model("a");
    assert_eq!(omitted, model("a").with_service_tier(Standard));
    assert_ne!(omitted, model("a").with_service_tier(Fast));
    assert_ne!(omitted, model("a").with_variant("high"));
}

#[test]
fn basis_requires_a_supported_following_run() {
    let a = model("a");
    let eligible = SelectionContext::new(true, Some(run(&a)));
    assert!(eligible.eligible());
    let basis = eligible.basis().unwrap();
    assert_eq!(basis.as_str().len(), 64);
    assert!(basis
        .as_str()
        .bytes()
        .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')));
    for context in [
        SelectionContext::new(true, None),
        SelectionContext::new(false, Some(run(&a))),
        SelectionContext::new(
            true,
            Some(RunningSelection {
                origin: Pinned,
                ..run(&a)
            }),
        ),
    ] {
        assert!(!context.eligible());
        assert!(context.basis().is_none());
    }
}

#[test]
fn basis_binds_the_effective_selection_and_the_run_at_its_commit_position() {
    let a = model("a");
    let b = model("b");
    let standard = model("a").with_service_tier(Standard);
    let fast = model("a").with_service_tier(Fast);
    let high = model("a").with_variant("high");
    let empty_variant = model("a").with_variant("");
    let other_provider = PlanModel::new("other", "a");
    let basis = |snapshot| SelectionContext::new(true, Some(snapshot)).basis().unwrap();
    let original = basis(run(&a));
    assert_eq!(original, basis(run(&a)));
    assert_eq!(original, basis(run(&standard)));
    for snapshot in [
        RunningSelection {
            lineage_id: "lineage-2",
            ..run(&a)
        },
        RunningSelection {
            run_id: "run-2",
            ..run(&a)
        },
        run(&fast),
        run(&high),
        run(&empty_variant),
        run(&other_provider),
        run(&b),
    ] {
        assert_ne!(original, basis(snapshot));
    }
    let after_b = basis(RunningSelection {
        committed_selection_revision: 12,
        ..run(&b)
    });
    let back_to_a = basis(RunningSelection {
        committed_selection_revision: 17,
        ..run(&a)
    });
    assert_ne!(original, after_b);
    assert_ne!(original, back_to_a);
    assert_ne!(after_b, back_to_a);
}

#[test]
fn basis_frames_component_boundaries() {
    let a = PlanModel::new("ab", "c");
    let b = PlanModel::new("a", "bc");
    let basis = |snapshot| SelectionContext::new(true, Some(snapshot)).basis().unwrap();
    assert_ne!(basis(run(&a)), basis(run(&b)));
    assert_ne!(
        basis(RunningSelection {
            lineage_id: "lineage",
            run_id: "12",
            ..run(&a)
        }),
        basis(RunningSelection {
            lineage_id: "lineage1",
            run_id: "2",
            ..run(&a)
        }),
    );
}

#[test]
fn refresh_refusals_name_the_first_invalid_field() {
    let a = model("a");
    let b = model("b");
    let context = SelectionContext::new(false, Some(run(&a)));
    let fallback = || RefreshSelection::Omitted {
        resolved_fallback: Some(&b),
    };
    for (selection, timing, basis, expected, field) in [
        (
            fallback(),
            Some(NextRun),
            Some("cannot accompany next_run"),
            AcceptanceRefusal::TimingWithoutRequestedModel,
            "model_from",
        ),
        (
            fallback(),
            Some(NextStep),
            None,
            AcceptanceRefusal::TimingWithoutRequestedModel,
            "model_from",
        ),
        (
            requested(&b, None),
            Some(NextRun),
            Some("cannot accompany next_run"),
            AcceptanceRefusal::BasisWithoutNextStep,
            "model_basis",
        ),
        (
            fallback(),
            None,
            Some("cannot stand alone"),
            AcceptanceRefusal::BasisWithoutNextStep,
            "model_basis",
        ),
        (
            requested(&b, None),
            Some(NextStep),
            None,
            AcceptanceRefusal::UnsupportedNextStep,
            "model_from",
        ),
    ] {
        let refusal = accept(&context, selection, timing, basis, 100).unwrap_err();
        assert_eq!(refusal, expected);
        assert_eq!(refusal.field(), field);
    }
}

#[test]
fn explicit_timing_always_makes_a_fresh_choice() {
    let a = model("a");
    let b = model("b");
    let following = SelectionContext::new(true, Some(run(&a)));
    let pinned = SelectionContext::new(
        true,
        Some(RunningSelection {
            origin: Pinned,
            ..run(&a)
        }),
    );
    let idle = SelectionContext::new(true, None);
    let basis = following.basis().unwrap();
    let previous = AcceptedChoice {
        requested: b.clone(),
        timing: NextStep,
        accepted_at_ms: 100,
        bound_basis: Some(basis.clone()),
    };
    for (context, timing, supplied_basis, expected, waiting_since_ms) in [
        (
            &following,
            NextStep,
            Some(basis.as_str()),
            NextStep,
            Some(200),
        ),
        (&following, NextStep, None, NextRun, Some(200)),
        (&following, NextStep, Some("stale"), NextRun, Some(200)),
        (&pinned, NextStep, Some(basis.as_str()), NextRun, None),
        (&idle, NextStep, Some(basis.as_str()), NextRun, None),
        (&following, NextRun, None, NextRun, Some(200)),
    ] {
        let accepted = fresh(
            accept(
                context,
                requested(&b, Some(&previous)),
                Some(timing),
                supplied_basis,
                200,
            )
            .unwrap(),
        );
        assert_eq!(accepted.choice.timing, expected);
        assert_eq!(accepted.choice.requested, b);
        assert_eq!(accepted.choice.accepted_at_ms, 200);
        assert_eq!(
            accepted.choice.bound_basis,
            (expected == NextStep).then(|| basis.clone())
        );
        assert_eq!(accepted.waiting_since_ms, waiting_since_ms);
        assert_eq!(accepted.is_waiting(), waiting_since_ms.is_some());
    }
    assert_eq!(following.basis(), Some(basis));
}

#[test]
fn explicit_and_untimed_repeats_are_distinct_even_with_equal_values() {
    let a = model("a");
    let b = model("b");
    let context = SelectionContext::new(true, Some(run(&a)));
    let basis = context.basis().unwrap();
    let original = fresh(
        accept(
            &context,
            requested(&b, None),
            Some(NextStep),
            Some(basis.as_str()),
            100,
        )
        .unwrap(),
    );
    let repeat = fresh(
        accept(
            &context,
            requested(&b, Some(&original.choice)),
            Some(NextStep),
            Some(basis.as_str()),
            100,
        )
        .unwrap(),
    );
    let carried = carried(
        accept(
            &context,
            requested(&b, Some(&original.choice)),
            None,
            None,
            100,
        )
        .unwrap(),
    );
    assert_eq!(repeat, original);
    assert_eq!(carried, repeat);
    assert_eq!(carried.choice.timing, NextStep);
    assert_eq!(carried.choice.bound_basis, Some(basis));
    assert_eq!(carried.waiting_since_ms, Some(100));
}

#[test]
fn carry_defers_outside_its_bound_run_and_revision_and_keeps_its_time_and_basis() {
    let a = model("a");
    let b = model("b");
    let original = SelectionContext::new(true, Some(run(&a)));
    let basis = original.basis().unwrap();
    let previous = AcceptedChoice {
        requested: b.clone(),
        timing: NextStep,
        accepted_at_ms: 100,
        bound_basis: Some(basis.clone()),
    };
    for (context, waiting_since_ms) in [
        (
            SelectionContext::new(
                true,
                Some(RunningSelection {
                    run_id: "run-2",
                    ..run(&a)
                }),
            ),
            Some(100),
        ),
        (
            SelectionContext::new(
                true,
                Some(RunningSelection {
                    committed_selection_revision: 20,
                    ..run(&a)
                }),
            ),
            Some(100),
        ),
        (
            SelectionContext::new(
                true,
                Some(RunningSelection {
                    origin: Pinned,
                    ..run(&a)
                }),
            ),
            None,
        ),
        (SelectionContext::new(true, None), None),
        (SelectionContext::new(false, Some(run(&a))), None),
    ] {
        let deferred =
            carried(accept(&context, requested(&b, Some(&previous)), None, None, 200).unwrap());
        assert_eq!(deferred.choice.timing, NextRun);
        assert_eq!(deferred.choice.accepted_at_ms, 100);
        assert_eq!(deferred.choice.bound_basis, Some(basis.clone()));
        assert_eq!(deferred.waiting_since_ms, waiting_since_ms);
    }
    let failed = AcceptedChoice {
        timing: NextRun,
        ..previous
    };
    let still_deferred =
        carried(accept(&original, requested(&b, Some(&failed)), None, None, 200).unwrap());
    assert_eq!(still_deferred.choice, failed);
    assert_eq!(still_deferred.waiting_since_ms, Some(100));
}

#[test]
fn untimed_refresh_compares_requested_models_even_if_effective_models_match() {
    let a = model("a");
    let standard = model("b").with_service_tier(Standard);
    let omitted = model("b");
    let fast = model("b").with_service_tier(Fast);
    let high = model("b").with_variant("high").with_service_tier(Fast);
    let context = SelectionContext::new(true, Some(run(&a)));
    let basis = context.basis().unwrap();
    let original = fresh(
        accept(
            &context,
            RefreshSelection::Requested {
                requested: &standard,
                effective: &effective_selection(model("b"), Some(Standard), Some(Fast), true),
                previous: None,
            },
            Some(NextStep),
            Some(basis.as_str()),
            100,
        )
        .unwrap(),
    );
    assert_eq!(original.choice.timing, NextStep);
    assert_eq!(original.effective, fast);

    let equivalent = carried(
        accept(
            &context,
            RefreshSelection::Requested {
                requested: &omitted,
                effective: &fast,
                previous: Some(&original.choice),
            },
            None,
            None,
            200,
        )
        .unwrap(),
    );
    assert_eq!(equivalent.choice.requested.service_tier, None);
    assert_eq!(equivalent.choice.timing, NextStep);
    assert_eq!(equivalent.waiting_since_ms, Some(100));

    for (new_request, previous) in [
        (&fast, Some(&original.choice)),
        (&high, Some(&original.choice)),
        (&omitted, None),
    ] {
        let accepted = fresh(
            accept(
                &context,
                RefreshSelection::Requested {
                    requested: new_request,
                    effective: &fast,
                    previous,
                },
                None,
                None,
                200,
            )
            .unwrap(),
        );
        assert_eq!(&accepted.choice.requested, new_request);
        assert_eq!(accepted.choice.timing, NextRun);
        assert_eq!(accepted.choice.bound_basis, None);
        assert_eq!(accepted.choice.accepted_at_ms, 200);
        assert_eq!(accepted.effective, fast);
        assert_eq!(accepted.waiting_since_ms, Some(200));
    }
}

#[test]
fn omitted_model_carries_the_waiting_choice_across_multiple_refreshes() {
    let a = model("a");
    let b = model("b");
    let context = SelectionContext::new(true, Some(run(&a)));
    let mut previous = fresh(accept(&context, requested(&b, None), None, None, 100).unwrap());
    for now in [200, 300] {
        previous = carried(
            accept(
                &context,
                RefreshSelection::OmittedWithPrevious {
                    previous: &previous.choice,
                    effective: &b,
                },
                None,
                None,
                now,
            )
            .unwrap(),
        );
        assert_eq!(previous.choice.requested, b);
        assert_eq!(previous.choice.timing, NextRun);
        assert_eq!(previous.choice.accepted_at_ms, 100);
        assert_eq!(previous.waiting_since_ms, Some(100));
    }
}

#[test]
fn omitted_model_without_a_previous_choice_never_takes_the_fallback() {
    let a = model("a");
    let b = model("b");
    let context = SelectionContext::new(true, Some(run(&a)));
    for resolved_fallback in [None, Some(&b)] {
        let decision = accept(
            &context,
            RefreshSelection::Omitted { resolved_fallback },
            None,
            None,
            100,
        )
        .unwrap();
        assert_eq!(decision, AcceptanceDecision::None);
    }
}

#[test]
fn withdrawal_and_no_change_use_the_effective_selection_not_the_request() {
    let b = model("b");
    let high_fast = model("a").with_variant("high").with_service_tier(Fast);
    let xhigh_standard = model("a").with_variant("xhigh").with_service_tier(Standard);
    let high_omitted = model("a").with_variant("high");
    let high_standard = model("a").with_variant("high").with_service_tier(Standard);

    for (running, requested_model, supported_override) in [
        (&high_fast, &high_standard, Some(Fast)),
        (&high_omitted, &xhigh_standard, None),
    ] {
        let context = SelectionContext::new(
            true,
            Some(RunningSelection {
                origin: TurnOrigin::from_provenance(Some(inherited())),
                ..run(running)
            }),
        );
        let previous = fresh(accept(&context, requested(&b, None), None, None, 100).unwrap());
        assert!(previous.is_waiting());
        let basis = context.basis().unwrap();
        let effective = effective_selection(
            model("a").with_variant("high"),
            requested_model.service_tier,
            supported_override,
            true,
        );
        let withdrawn = fresh(
            accept(
                &context,
                RefreshSelection::Requested {
                    requested: requested_model,
                    effective: &effective,
                    previous: Some(&previous.choice),
                },
                Some(NextStep),
                Some(basis.as_str()),
                200,
            )
            .unwrap(),
        );
        assert_eq!(withdrawn.effective, *running);
        assert_eq!(withdrawn.choice.timing, NextStep);
        assert_eq!(&withdrawn.choice.requested, requested_model);
        assert_eq!(withdrawn.choice.accepted_at_ms, 200);
        assert_eq!(withdrawn.waiting_since_ms, None);
        assert!(!withdrawn.is_waiting());
    }
}

#[test]
fn idle_preview_cannot_authorize_a_change_after_a_run_starts() {
    let a = model("a");
    let b = model("b");
    let idle = SelectionContext::new(true, None);
    let preview_basis = idle.basis();
    assert!(preview_basis.is_none());
    let now_running = SelectionContext::new(true, Some(run(&a)));
    let accepted = fresh(
        accept(
            &now_running,
            requested(&b, None),
            Some(NextStep),
            preview_basis.as_ref().map(|basis| basis.as_str()),
            200,
        )
        .unwrap(),
    );
    assert_eq!(accepted.choice.timing, NextRun);
    assert_eq!(accepted.choice.bound_basis, None);
    assert_eq!(accepted.waiting_since_ms, Some(200));
}
