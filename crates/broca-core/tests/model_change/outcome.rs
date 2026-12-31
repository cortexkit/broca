use broca_core::model_change::{
    accept_refresh, decide_outcome, settle_choice, AcceptanceDecision, AcceptedChoice,
    AcceptedSelection, AdmissionOperation, AfterCommit, AfterDrop, AttemptAction,
    AttemptInterruption, AttemptOutcome, AttemptStage, CandidateAdmission, ChoiceAction,
    ChoiceSettlement, ModelTiming, RefreshInput, RefreshSelection, RunningAdmission,
    RunningContinuation, RunningSelection, SelectionContext, TurnOrigin,
};
use cortexkit_role_llm_runner::{head_selection::PlanModel, service_tier::ServiceTier};

use AdmissionOperation::{AccountRelease, None as NoOperation, RunFinished};
use AttemptAction::*;
use AttemptStage::*;
use CandidateAdmission::{Started, Unstarted};
use ChoiceAction::{Evaluate, Hold, NotInThisTurn};
use ModelTiming::{NextRun, NextStep};
use RunningAdmission::{Closed, GrantedUnused, Used, Waiting};
use RunningContinuation::{AskFreshAdmission, KeepWaiting, RetainAdmission};

fn model(name: &str) -> PlanModel {
    PlanModel::new("synthetic", name)
}

fn context(running: &PlanModel, revision: u64) -> SelectionContext<'_> {
    SelectionContext::new(
        true,
        Some(RunningSelection {
            lineage_id: "lineage",
            run_id: "run",
            committed_selection_revision: revision,
            origin: TurnOrigin::FollowsSession,
            effective: running,
        }),
    )
}

fn accept(
    context: &SelectionContext<'_>,
    selection: RefreshSelection<'_>,
    timing: Option<ModelTiming>,
    accepted_at_ms: u64,
) -> AcceptanceDecision {
    let basis = (timing == Some(NextStep)).then(|| context.basis().unwrap());
    accept_refresh(
        context,
        RefreshInput {
            selection,
            timing,
            basis: basis.as_ref().map(|basis| basis.as_str()),
            accepted_at_ms,
        },
    )
    .unwrap()
}

fn request<'a>(
    requested: &'a PlanModel,
    effective: &'a PlanModel,
    previous: Option<&'a AcceptedChoice>,
) -> RefreshSelection<'a> {
    RefreshSelection::Requested {
        requested,
        effective,
        previous,
    }
}

fn fresh(
    context: &SelectionContext<'_>,
    model: &PlanModel,
    timing: ModelTiming,
    accepted_at_ms: u64,
) -> AcceptanceDecision {
    let decision = accept(
        context,
        request(model, model, None),
        Some(timing),
        accepted_at_ms,
    );
    assert!(matches!(decision, AcceptanceDecision::Fresh(_)));
    decision
}

fn selection(decision: &AcceptanceDecision) -> &AcceptedSelection {
    match decision {
        AcceptanceDecision::Fresh(selection) | AcceptanceDecision::Carried(selection) => selection,
        AcceptanceDecision::None => panic!("expected a choice"),
    }
}

fn refresh<'a>(
    decision: &'a AcceptanceDecision,
    attempted_effective: &'a PlanModel,
) -> AttemptInterruption<'a> {
    AttemptInterruption::Refresh {
        decision,
        attempted_effective,
    }
}

fn outcome(
    action: AttemptAction,
    candidate_operation: AdmissionOperation,
    running_operation: AdmissionOperation,
    running_admission: RunningAdmission,
    failed: bool,
) -> AttemptOutcome {
    AttemptOutcome {
        action,
        candidate_operation,
        running_operation,
        running_admission,
        failed,
    }
}

fn drop_for_choice(if_not_evaluated: RunningContinuation) -> AttemptAction {
    DropCandidate(AfterDrop::SettleNewerChoice { if_not_evaluated })
}

#[test]
fn attempt_table_with_no_interruption_stop_withdrawal_and_new_model() {
    let (a, b, c) = (model("a"), model("b"), model("c"));
    let before_commit = context(&a, 10);
    let withdraw = fresh(&before_commit, &a, NextStep, 20);
    let replace = fresh(&before_commit, &c, NextStep, 20);
    let unchanged = |action| outcome(action, NoOperation, NoOperation, Used, false);
    let failed =
        |op, admission, resume| outcome(ReturnToRunning(resume), op, NoOperation, admission, true);
    let drops = |op, admission, resume| {
        [
            outcome(
                DropCandidate(AfterDrop::Stop),
                op,
                NoOperation,
                admission,
                false,
            ),
            outcome(drop_for_choice(resume), op, NoOperation, admission, false),
        ]
    };
    let awaiting_provider = unchanged(AwaitProviderOutcome);
    let committed = |after| {
        outcome(
            CommitCandidate(after),
            NoOperation,
            RunFinished,
            Closed,
            false,
        )
    };

    // Cases in each row share a stage because their admission and continuation decisions agree.
    for (cases, stage, ordinary, [stopped, newer]) in [
        (
            &["no question sent"][..],
            Unasked,
            unchanged(AskForCandidate),
            drops(NoOperation, Used, RetainAdmission),
        ),
        (
            &["no reply yet", "lost routing reply"][..],
            AwaitingRoutingAnswer,
            unchanged(AwaitRoutingAnswer),
            drops(AccountRelease, Used, RetainAdmission),
        ),
        (
            &["non-yes reply", "wait reply"][..],
            RoutingNotGranted,
            failed(AccountRelease, Used, RetainAdmission),
            drops(AccountRelease, Used, RetainAdmission),
        ),
        (
            &["granted but not started"][..],
            GrantedUnstarted,
            unchanged(ProceedWithCandidate),
            drops(AccountRelease, Used, RetainAdmission),
        ),
        (
            &["started before provider send"][..],
            StartedUnsent,
            unchanged(ProceedWithCandidate),
            drops(RunFinished, Closed, AskFreshAdmission),
        ),
        (
            &["possible send with outcome pending"][..],
            ProviderOutcomePending,
            awaiting_provider,
            [awaiting_provider, awaiting_provider],
        ),
        (
            &["refused before admission start"][..],
            ProviderRefused(Unstarted),
            failed(AccountRelease, Used, RetainAdmission),
            drops(AccountRelease, Used, RetainAdmission),
        ),
        (
            &["refused after admission start"][..],
            ProviderRefused(Started),
            failed(RunFinished, Closed, AskFreshAdmission),
            drops(RunFinished, Closed, AskFreshAdmission),
        ),
        (
            &[
                "begun answer",
                "tool-only answer",
                "provider timeout with final unknown outcome",
                "provider work without measured charge",
                "paid failure",
            ][..],
            ProviderIrreversible,
            committed(AfterCommit::Continue),
            [
                committed(AfterCommit::Stop),
                committed(AfterCommit::SettleNewerChoice),
            ],
        ),
    ] {
        for case in cases {
            for (cause, interruption, expected) in [
                ("not overtaken", AttemptInterruption::None, ordinary),
                ("stopped", AttemptInterruption::Stop, stopped),
                ("withdrawn", refresh(&withdraw, &b), newer),
                ("replaced", refresh(&replace, &b), newer),
            ] {
                assert_eq!(
                    decide_outcome(stage, interruption, Used),
                    expected,
                    "{case}, {cause}"
                );
            }
        }
    }
}

#[test]
fn commit_and_return_respect_every_running_admission() {
    let (a, b, c) = (model("a"), model("b"), model("c"));
    let newer = fresh(&context(&a, 10), &c, NextStep, 20);
    for (admission, on_commit, on_return) in [
        (Used, RunFinished, RetainAdmission),
        (GrantedUnused, AccountRelease, RetainAdmission),
        (Waiting, AccountRelease, KeepWaiting),
        (Closed, NoOperation, AskFreshAdmission),
    ] {
        assert_eq!(
            decide_outcome(ProviderIrreversible, AttemptInterruption::None, admission),
            outcome(
                CommitCandidate(AfterCommit::Continue),
                NoOperation,
                on_commit,
                Closed,
                false
            ),
        );
        assert_eq!(
            decide_outcome(
                ProviderRefused(Unstarted),
                AttemptInterruption::None,
                admission
            ),
            outcome(
                ReturnToRunning(on_return),
                AccountRelease,
                NoOperation,
                admission,
                true
            ),
        );
        assert_eq!(
            decide_outcome(
                ProviderRefused(Started),
                AttemptInterruption::None,
                admission
            ),
            outcome(
                ReturnToRunning(AskFreshAdmission),
                RunFinished,
                NoOperation,
                Closed,
                true
            ),
        );
        assert_eq!(
            decide_outcome(GrantedUnstarted, refresh(&newer, &b), admission),
            outcome(
                drop_for_choice(on_return),
                AccountRelease,
                NoOperation,
                admission,
                false
            ),
        );
        assert_eq!(
            decide_outcome(ProviderOutcomePending, AttemptInterruption::Stop, admission),
            outcome(
                AwaitProviderOutcome,
                NoOperation,
                NoOperation,
                admission,
                false
            ),
        );
    }
}

fn assert_settlement(
    context: &SelectionContext<'_>,
    selection: &AcceptedSelection,
    replaced: &[PlanModel],
    expected_action: ChoiceAction,
    expected_timing: ModelTiming,
) -> ChoiceSettlement {
    let settled = settle_choice(
        context,
        selection.choice.clone(),
        &selection.effective,
        replaced,
    );
    assert_eq!(settled.action, expected_action, "{:?}", selection.effective);
    assert_eq!(settled.choice.timing, expected_timing);
    assert_eq!(
        settled.choice.accepted_at_ms,
        selection.choice.accepted_at_ms
    );
    assert_eq!(settled.choice.bound_basis, selection.choice.bound_basis);
    assert_eq!(settled.choice.requested, selection.choice.requested);
    settled
}

#[test]
fn only_fresh_or_changed_effective_choices_overtake_a_grant() {
    let running = model("a").with_variant("high");
    let attempted = model("a").with_variant("xhigh");
    let before_commit = context(&running, 10);
    let accepted = fresh(&before_commit, &attempted, NextStep, 20);
    let previous = &selection(&accepted).choice;
    let standard = attempted.clone().with_service_tier(ServiceTier::Standard);
    let fast = attempted.clone().with_service_tier(ServiceTier::Fast);

    for (refresh_selection, effective, expected, settlement) in [
        (
            request(&attempted, &attempted, Some(previous)),
            &attempted,
            outcome(ProceedWithCandidate, NoOperation, NoOperation, Used, false),
            None,
        ),
        (
            RefreshSelection::OmittedWithPrevious {
                previous,
                effective: &standard,
            },
            &standard,
            outcome(ProceedWithCandidate, NoOperation, NoOperation, Used, false),
            None,
        ),
        (
            request(&attempted, &running, Some(previous)),
            &running,
            outcome(
                drop_for_choice(RetainAdmission),
                AccountRelease,
                NoOperation,
                Used,
                false,
            ),
            Some(NotInThisTurn),
        ),
        (
            RefreshSelection::OmittedWithPrevious {
                previous,
                effective: &fast,
            },
            &fast,
            outcome(
                drop_for_choice(RetainAdmission),
                AccountRelease,
                NoOperation,
                Used,
                false,
            ),
            Some(Evaluate),
        ),
    ] {
        let carried = accept(&before_commit, refresh_selection, None, 30);
        assert!(matches!(carried, AcceptanceDecision::Carried(_)));
        assert_eq!(&selection(&carried).effective, effective);
        assert_eq!(
            decide_outcome(GrantedUnstarted, refresh(&carried, &attempted), Used),
            expected
        );
        if let Some(action) = settlement {
            assert_settlement(&before_commit, selection(&carried), &[], action, NextStep);
        }
    }

    let no_choice = accept(
        &before_commit,
        RefreshSelection::Omitted {
            resolved_fallback: Some(&running),
        },
        None,
        30,
    );
    assert_eq!(no_choice, AcceptanceDecision::None);
    assert_eq!(
        decide_outcome(GrantedUnstarted, refresh(&no_choice, &attempted), Used),
        outcome(ProceedWithCandidate, NoOperation, NoOperation, Used, false),
    );
    let identical_fresh = accept(
        &before_commit,
        request(&attempted, &attempted, Some(previous)),
        Some(NextStep),
        20,
    );
    assert!(matches!(identical_fresh, AcceptanceDecision::Fresh(_)));
    assert_eq!(selection(&identical_fresh), selection(&accepted));
    assert_eq!(
        decide_outcome(
            GrantedUnstarted,
            refresh(&identical_fresh, &attempted),
            Used
        ),
        outcome(
            drop_for_choice(RetainAdmission),
            AccountRelease,
            NoOperation,
            Used,
            false
        ),
    );
}

#[test]
fn choices_bound_to_a_settle_again_after_drop_or_commit() {
    let (a, b, c) = (model("a"), model("b"), model("c"));
    let before_commit = context(&a, 10);
    let after_commit = context(&b, 11);
    let back_to_a = context(&a, 12);
    for (model, timing, after_drop) in [
        (&c, NextStep, Evaluate),
        (&c, NextRun, NotInThisTurn),
        (&b, NextRun, NotInThisTurn),
        (&a, NextStep, NotInThisTurn),
        (&b, NextStep, Evaluate),
    ] {
        let newer = fresh(&before_commit, model, timing, 20);
        let choice = selection(&newer);
        for (stage, op, admission, resume) in [
            (GrantedUnstarted, AccountRelease, Used, RetainAdmission),
            (StartedUnsent, RunFinished, Closed, AskFreshAdmission),
        ] {
            assert_eq!(
                decide_outcome(stage, refresh(&newer, &b), Used),
                outcome(drop_for_choice(resume), op, NoOperation, admission, false),
            );
            assert_settlement(&before_commit, choice, &[], after_drop, timing);
        }

        assert_eq!(
            decide_outcome(ProviderIrreversible, refresh(&newer, &b), Used),
            outcome(
                CommitCandidate(AfterCommit::SettleNewerChoice),
                NoOperation,
                RunFinished,
                Closed,
                false
            ),
        );
        assert_settlement(
            &after_commit,
            choice,
            std::slice::from_ref(&a),
            NotInThisTurn,
            NextRun,
        );
        // Returning to the same selection must not restore permission granted before
        // the intervening commits.
        assert_settlement(&back_to_a, choice, &[], NotInThisTurn, NextRun);
    }

    let unchanged = fresh(&after_commit, &b, NextStep, 30);
    assert_settlement(
        &after_commit,
        selection(&unchanged),
        std::slice::from_ref(&a),
        NotInThisTurn,
        NextStep,
    );
}

#[test]
fn a_choice_bound_after_a_timeout_cannot_repeat_the_step_on_a_replaced_model() {
    let (a, b, c) = (model("a"), model("b"), model("c"));
    assert_eq!(
        decide_outcome(ProviderIrreversible, AttemptInterruption::None, Used),
        outcome(
            CommitCandidate(AfterCommit::Continue),
            NoOperation,
            RunFinished,
            Closed,
            false
        ),
    );
    let after_timeout = context(&b, 11);
    let a_other_effort_and_tier = a
        .clone()
        .with_variant("high")
        .with_service_tier(ServiceTier::Fast);
    let other_provider = PlanModel::new("other-provider", "a");
    let replaced = [model("older"), a];
    let to_a = fresh(&after_timeout, &a_other_effort_and_tier, NextStep, 20);
    let to_a = selection(&to_a);
    let held = assert_settlement(&after_timeout, to_a, &replaced, Hold, NextStep);
    assert_settlement(
        &after_timeout,
        &AcceptedSelection {
            choice: held.choice,
            ..to_a.clone()
        },
        &[],
        Evaluate,
        NextStep,
    );

    for target in [&c, &other_provider] {
        let newer = fresh(&after_timeout, target, NextStep, 20);
        assert_settlement(
            &after_timeout,
            selection(&newer),
            &replaced,
            Evaluate,
            NextStep,
        );
    }
}

#[test]
fn routing_wait_and_safe_provider_refusal_defer_the_original_choice_across_refresh() {
    let (a, b) = (model("a"), model("b"));
    let before_commit = context(&a, 10);
    let accepted = fresh(&before_commit, &b, NextStep, 20);
    let accepted = selection(&accepted);
    for stage in [
        RoutingNotGranted,
        ProviderRefused(Unstarted),
        ProviderRefused(Started),
    ] {
        let failure = decide_outcome(stage, AttemptInterruption::None, Used);
        assert!(failure.failed, "{stage:?}");

        // The caller records the failed choice as deferred without replacing its acceptance.
        let deferred = AcceptedChoice {
            timing: NextRun,
            ..accepted.choice.clone()
        };
        let carried = accept(&before_commit, request(&b, &b, Some(&deferred)), None, 30);
        let AcceptanceDecision::Carried(carried) = carried else {
            panic!("expected the failed choice to carry: {stage:?}");
        };
        assert_eq!(carried.choice, deferred);
        assert_eq!(carried.choice.accepted_at_ms, 20);
        assert_settlement(&before_commit, &carried, &[], NotInThisTurn, NextRun);
    }
}
