use broca_core::{run::CatalogWithdrawn, RoutingUnavailable, RunError};
use broca_protocol::ErrorClass;

use super::*;

mod failed_appends;
mod vault;

const FIRST: &str = "sub-first";
const FIRST_RETRY: u64 = 2_000;
const FIVE_MIN: u64 = 300_000;

fn selection(
    code: &str,
    class: ErrorClass,
    detail: Value,
    reset: Option<u64>,
    retry: Option<u64>,
) -> RunError {
    RunError::AccountSelectionRefused(broca_core::AccountSelectionRefusal {
        routing_code: code.into(),
        routing_detail: Some(Box::new(detail)),
        resets_at_ms: reset,
        retry_after_s: retry,
        decision_id: None,
        class,
    })
}

fn transient(code: &str, reset: Option<u64>, retry: Option<u64>) -> RunError {
    selection(code, ErrorClass::Transient, json!({}), reset, retry)
}

async fn waits(actor: &Actor) -> Vec<AccountWait> {
    actor
        .session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::AccountWait(wait) => Some(wait),
            _ => None,
        })
        .collect()
}

async fn attempt_at(actor: &mut Actor, fixture: &Fixture, at: u64) {
    assert_eq!(actor.queued_send_deadline(), Some(at));
    fixture.time(at);
    actor.wake_queued_send().await;
    assert!(
        actor.run.is_some(),
        "the scheduled check must reach admission"
    );
    actor.run_to_end().await;
}

#[tokio::test]
async fn account_refusal_records_each_typed_wait_reason_on_first_attempt() {
    use AccountWaitReason::*;
    let mut cases: Vec<_> = [
        ("account_pool_exhausted", AccountFree),
        ("account_pool_reserve_limited", AccountFree),
        ("account_hold", RoutingHold),
        ("no_eligible_account", AccountLimit),
        ("account_quota_unknown", AccountLimit),
        ("account_selection_unavailable", RoutingHold),
        ("pin_generation_conflict", RoutingHold),
        ("store_error", RoutingHold),
        ("internal_error", RoutingHold),
    ]
    .into_iter()
    .map(|(code, reason)| (transient(code, None, None), reason))
    .collect();
    cases.extend([
        (
            selection(
                "no_route",
                ErrorClass::Transient,
                json!({"reason": "concurrency_full", "waiting_for": "saved_reset"}),
                None,
                None,
            ),
            ConcurrencyFull,
        ),
        (
            RunError::RoutingUnavailable(RoutingUnavailable::unreachable()),
            RoutingHold,
        ),
        (
            RunError::RoutingUnavailable(RoutingUnavailable::no_decision_within_budget(1)),
            RoutingHold,
        ),
    ]);
    for (error, reason) in cases {
        let fixture = Fixture::new("account-refusal-typed");
        let (inner, mut actor) = fixture.actor(vec![Some(error)], &[], None, false).await;
        let replay = enable_replay(&mut actor, inner);
        enqueue(&mut actor, FIRST, true, None, false).await;
        actor.drain().await;
        actor.run_to_end().await;
        assert_eq!(
            waits(&actor).await,
            [AccountWait {
                submission_id: FIRST.into(),
                since_ms: START,
                cause_since_ms: START,
                reason,
                next_ms: None,
                pool_reset: None,
            }]
        );
        assert_eq!(actor.queued_send_deadline(), Some(START + FIRST_RETRY));
        assert_eq!(
            *replay.submissions.lock().unwrap(),
            [SubmissionId(FIRST.into())]
        );
        let (starts, ends) = started_and_ended(&actor.session).await;
        assert!(starts.is_empty() && ends.is_empty());
    }
}

#[tokio::test]
async fn account_refusal_only_records_changes_and_keeps_original_clocks_after_reopen() {
    let past = START - 123;
    let refused = transient("account_pool_exhausted", Some(past), Some(90));
    let fixture = Fixture::new("account-refusal-clocks");
    let (inner, mut actor) = fixture
        .actor(
            vec![
                Some(refused.clone()),
                Some(refused),
                Some(transient("account_pool_exhausted", None, Some(1))),
                Some(transient("account_pool_exhausted", None, None)),
                Some(transient("account_hold", None, None)),
            ],
            &[],
            None,
            false,
        )
        .await;
    enable_replay(&mut actor, inner);
    enqueue(&mut actor, FIRST, true, None, false).await;
    actor.drain().await;
    actor.run_to_end().await;
    assert_eq!(waits(&actor).await[0].next_ms, Some(past));
    attempt_at(&mut actor, &fixture, START + 2_000).await;
    assert_eq!(waits(&actor).await.len(), 1);
    attempt_at(&mut actor, &fixture, START + 6_000).await;
    attempt_at(&mut actor, &fixture, START + 14_000).await;
    attempt_at(&mut actor, &fixture, START + 30_000).await;
    let records = waits(&actor).await;
    assert_eq!(
        records
            .iter()
            .map(|w| (w.since_ms, w.cause_since_ms, w.reason, w.next_ms))
            .collect::<Vec<_>>(),
        [
            (START, START, AccountWaitReason::AccountFree, Some(past)),
            (
                START,
                START,
                AccountWaitReason::AccountFree,
                Some(START + 7_000)
            ),
            (START, START, AccountWaitReason::AccountFree, None),
            (START, START + 30_000, AccountWaitReason::RoutingHold, None),
        ]
    );
    actor.session.close().await.unwrap();
    let (inner, mut actor) = fixture.actor(vec![], &[], None, true).await;
    enable_replay(&mut actor, inner);
    let state = actor
        .queued_opted_in(FIRST)
        .unwrap()
        .account_wait
        .as_ref()
        .unwrap();
    assert_eq!(
        (
            state.since_ms,
            state.cause_since_ms,
            state.reason,
            state.next_ms
        ),
        (START, START + 30_000, AccountWaitReason::RoutingHold, None)
    );
    actor.drain().await;
    assert_eq!(actor.queued_send_deadline(), Some(START + 32_000));
    assert_eq!(waits(&actor).await, records);
}

#[tokio::test]
async fn account_refusal_renews_short_hints_at_bounded_attempt_and_record_rates() {
    for (offset, retry) in [(Some(1), None), (Some(3_000), None), (None, Some(1))] {
        let initial_delay = if offset == Some(3_000) { 3_000 } else { 2_000 };
        let delays = [
            initial_delay,
            4_000,
            8_000,
            16_000,
            30_000,
            30_000,
            30_000,
            30_000,
            30_000,
        ];
        let fixture = Fixture::new("account-refusal-renewed");
        let (inner, mut actor) = fixture.actor(vec![], &[], None, false).await;
        let replay = enable_replay(&mut actor, inner.clone());
        enqueue(&mut actor, FIRST, true, None, false).await;
        let refuse_at = |now| {
            Some(transient(
                "account_hold",
                offset.map(|offset| now + offset),
                retry,
            ))
        };
        let mut now = START;
        inner.refuse(vec![refuse_at(now)]);
        actor.drain().await;
        actor.run_to_end().await;
        for delay in delays {
            let at = now + delay;
            fixture.time(at - 1);
            actor.drain().await;
            assert!(actor.run.is_none());
            inner.refuse(vec![refuse_at(at)]);
            attempt_at(&mut actor, &fixture, at).await;
            now = at;
        }
        assert_eq!(replay.submissions.lock().unwrap().len(), 10);
        let records = waits(&actor).await;
        assert_eq!(records.len(), 10);
        assert_eq!(records[9].next_ms, Some(now + offset.unwrap_or(1_000)));
        assert_eq!(actor.queued_send_deadline(), Some(now + 30_000));
    }
}

#[tokio::test]
async fn account_refusal_grows_step_on_no_answer_then_honors_real_resets() {
    let no_answer = Some(RunError::RoutingUnavailable(
        RoutingUnavailable::unreachable(),
    ));
    let fixture = Fixture::new("account-refusal-no-answer");
    let (inner, mut actor) = fixture
        .actor(vec![no_answer.clone(); 9], &[], None, false)
        .await;
    enable_replay(&mut actor, inner.clone());
    enqueue(&mut actor, FIRST, true, None, false).await;
    actor.drain().await;
    actor.run_to_end().await;
    let mut now = START;
    for delay in [2_000, 4_000, 8_000, 16_000, 30_000, 30_000, 30_000, 30_000] {
        now += delay;
        attempt_at(&mut actor, &fixture, now).await;
    }
    assert_eq!(waits(&actor).await.len(), 1);
    for (arrives_after, next_hint) in [
        (30_000, 40_000),
        (40_000, 1_000),
        (30_000, 0),
        (FIVE_MIN, FIVE_MIN + 1),
    ] {
        now += arrives_after;
        inner.refuse(vec![Some(transient(
            "account_hold",
            Some(now + next_hint),
            None,
        ))]);
        attempt_at(&mut actor, &fixture, now).await;
        assert_eq!(
            waits(&actor).await.last().unwrap().next_ms,
            Some(now + next_hint)
        );
    }
    now += FIVE_MIN;
    inner.refuse(vec![no_answer]);
    attempt_at(&mut actor, &fixture, now).await;
    assert_eq!(actor.queued_send_deadline(), Some(now + FIRST_RETRY));
}

#[tokio::test]
async fn account_refusal_final_typed_answers_retract_once_after_reopen() {
    for (error, class, provider_code) in [
        (
            selection(
                "account_unservable",
                ErrorClass::Permanent,
                json!({"reason":"spending_placement_changed"}),
                None,
                None,
            ),
            "permanent",
            "account_selection_final",
        ),
        (
            selection(
                "no_route",
                ErrorClass::Permanent,
                json!({"reason": "concurrency_full", "waiting_for": "saved_reset"}),
                Some(START),
                None,
            ),
            "permanent",
            "account_selection_final",
        ),
        (
            transient("routing_code_from_the_future", Some(START), None),
            "transient",
            "account_selection_refused",
        ),
        (
            selection(
                "no_route",
                ErrorClass::Transient,
                json!({"reason": "other"}),
                Some(START),
                None,
            ),
            "transient",
            "account_selection_refused",
        ),
        (
            RunError::RoutingUnavailable(RoutingUnavailable::invalid_pick()),
            "transient",
            "account_selection_refused",
        ),
    ] {
        let mismatch = matches!(&error, RunError::AccountSelectionRefused(error) if error.spending_placement_changed());
        let fixture = Fixture::new("account-refusal-final");
        let (_, mut actor) = fixture.actor(vec![], &[], None, false).await;
        enqueue(&mut actor, FIRST, true, None, false).await;
        actor.append_own(account_wait(FIRST)).await.unwrap();
        enqueue(&mut actor, "sub-follower", false, None, false).await;
        actor.session.close().await.unwrap();

        let (inner, mut actor) = fixture
            .actor(vec![Some(error)], &["follower"], None, true)
            .await;
        let replay = enable_replay(&mut actor, inner);
        let before = actor.session.open_log_records().await.unwrap().len();
        actor.drain().await;
        actor.wake_queued_send().await;
        actor.run_current_to_end().await;

        let records = actor.session.open_log_records().await.unwrap();
        let [(_, Record::Retraction(end))] = &records[before..] else {
            panic!(
                "a pre-start refusal must write only its retraction: {:?}",
                &records[before..]
            );
        };
        assert_eq!(end.submission_id, FIRST);
        assert_eq!(end.ended.is_some(), mismatch);
        let failure = end.failure.as_ref().unwrap();
        if mismatch {
            assert_eq!(end.ended.as_ref().unwrap().reason["kind"], "start_refused");
            assert_eq!(failure["error"]["cause"], "spending_placement_changed");
            assert_eq!(
                failure["error"]["detail"]["cause"],
                "spending_placement_changed"
            );
        }
        assert_eq!(failure["run_id"], "first");
        assert_eq!(failure["error"]["class"], class);
        assert_eq!(failure["error"]["provider_code"], provider_code);
        actor.run_to_end().await;
        assert_eq!(
            *replay.submissions.lock().unwrap(),
            [
                SubmissionId(FIRST.into()),
                SubmissionId("sub-follower".into())
            ]
        );
        assert_eq!(started_and_ended(&actor.session).await.0, ["follower"]);
        assert_no_wait(&mut actor);
    }
}

#[tokio::test]
async fn routing_spending_refusals_wait_only_when_enabled_and_never_ask_after_the_deadline() {
    for code in ["spend_check_unavailable", "spending_unsettled"] {
        let error = transient(code, None, None);
        // Once every build waits, there is no other way to test.
        if !crate::spend_card::WAITS_FOR_SPENDING_CHECKS {
            let off = Fixture::new("no-spending-clock");
            let (inner, mut actor) = off.actor(vec![Some(error.clone())], &[], None, false).await;
            enable_replay(&mut actor, inner);
            enqueue(&mut actor, FIRST, true, None, false).await;
            actor.drain().await;
            actor.run_to_end().await;
            assert_no_wait(&mut actor);
            let (started, ends) = started_and_ended(&actor.session).await;
            assert!(started.is_empty());
            assert_eq!(ends.len(), 1);
            assert!(ends[0].ended.is_none());
            assert_eq!(
                ends[0].failure.as_ref().unwrap()["error"]["provider_code"],
                "account_selection_refused"
            );
        }

        let fixture = Fixture::new("spending-clock");
        let (inner, mut actor) = fixture.actor(vec![Some(error)], &[], None, false).await;
        actor.test_waits_for_spending_checks = true;
        let replay = enable_replay(&mut actor, inner);
        enqueue(&mut actor, FIRST, true, None, false).await;
        let sub = SubmissionId(FIRST.into());
        actor.drain().await;
        actor.run_to_end().await;
        assert_eq!(actor.queued_send_deadline(), Some(START + FIRST_RETRY));
        assert_eq!(actor.spending_start_limit(&sub), Some(START + 60_000));
        actor.session.close().await.unwrap();
        let (inner, mut actor) = fixture.actor(vec![], &[], None, true).await;
        let after_restart = enable_replay(&mut actor, inner);
        fixture.time(START + 60_000);
        actor.drain().await;
        assert_eq!(*replay.submissions.lock().unwrap(), [sub]);
        assert!(after_restart.submissions.lock().unwrap().is_empty());
        let (started, ends) = started_and_ended(&actor.session).await;
        assert!(started.is_empty());
        let [end] = ends.as_slice() else {
            panic!("expected one ending: {ends:?}")
        };
        assert_eq!(end.ended.as_ref().unwrap().reason["kind"], "start_refused");
        assert_eq!(
            end.failure.as_ref().unwrap()["error"]["provider_code"],
            "spend_check_unavailable"
        );
    }
}

#[tokio::test]
async fn routing_spending_retry_can_start_before_but_not_at_the_deadline() {
    let deadline = START + 60_000;
    for (name, answer_at) in [("last-ms", deadline - 1), ("deadline", deadline)] {
        let fixture = Fixture::new(name);
        let refusal = transient("spend_check_unavailable", None, None);
        let (inner, mut actor) = fixture
            .actor(vec![Some(refusal)], &["answer"], None, false)
            .await;
        actor.test_waits_for_spending_checks = true;
        let replay = enable_replay(&mut actor, inner.clone());
        enqueue(&mut actor, FIRST, false, None, false).await;
        actor.drain().await;
        actor.run_to_end().await;
        assert_eq!(actor.queued_send_deadline(), Some(START + FIRST_RETRY));

        let answer = Arc::new(tokio::sync::Notify::new());
        *inner.hold.lock().unwrap() = Some(answer.clone());
        fixture.time(START + FIRST_RETRY);
        actor.wake_queued_send().await;
        assert!(actor.run.is_some(), "the retry must already be in flight");
        assert!(started_and_ended(&actor.session).await.0.is_empty());
        fixture.time(answer_at);
        answer.notify_one();
        // Serve the in-flight answer and its write before running any expiry timer.
        broca_test_support::wait_for(
            "the spending retry's answer",
            actor.run_to_end(),
            String::new,
        )
        .await;
        let (starts, ends) = started_and_ended(&actor.session).await;
        let submission = SubmissionId(FIRST.into());
        assert_eq!(
            *replay.submissions.lock().unwrap(),
            [submission.clone(), submission]
        );
        if answer_at < deadline {
            assert_eq!(starts, ["first"]);
            assert!(ends.is_empty());
        } else {
            assert!(
                starts.is_empty(),
                "the writer started an expired spending wait: {starts:?}"
            );
            let [end] = ends.as_slice() else {
                panic!("expected one ending: {ends:?}")
            };
            assert_eq!(end.ended.as_ref().unwrap().at_ms, deadline);
            assert_eq!(
                end.failure.as_ref().unwrap()["error"]["provider_code"],
                "spend_check_unavailable"
            );
        }
    }
}

#[tokio::test]
async fn routing_spending_refusals_end_at_once_when_the_ledger_is_damaged() {
    let fixture = Fixture::new("damaged-spending-ledger");
    let refused = selection(
        "spend_check_unavailable",
        ErrorClass::Transient,
        json!({"causes":[{"code":"database_damaged"}]}),
        None,
        None,
    );
    let (inner, mut actor) = fixture.actor(vec![Some(refused)], &[], None, false).await;
    actor.test_waits_for_spending_checks = true;
    let replay = enable_replay(&mut actor, inner);
    enqueue(&mut actor, FIRST, true, None, false).await;
    actor.drain().await;
    actor.run_to_end().await;
    assert_no_wait(&mut actor);
    assert_eq!(
        *replay.submissions.lock().unwrap(),
        [SubmissionId(FIRST.into())]
    );
    let (started, ends) = started_and_ended(&actor.session).await;
    assert!(started.is_empty());
    assert_eq!(ends.len(), 1);
    let error = &ends[0].failure.as_ref().unwrap()["error"];
    assert_eq!(error["class"], "transient");
    assert_eq!(error["provider_code"], "spend_check_unavailable");
    assert_eq!(error["cause"], "database_damaged");
}

#[tokio::test]
async fn account_refusal_does_not_settle_a_removed_replaced_or_ambiguous_entry() {
    for change in ["removed", "replaced", "ambiguous"] {
        let fixture = Fixture::new("account-refusal-stale");
        let refusal = transient("account_hold", None, None);
        let (inner, mut actor) = fixture.actor(vec![Some(refusal)], &[], None, false).await;
        enable_replay(&mut actor, inner);
        enqueue(&mut actor, FIRST, true, None, false).await;
        actor.append_own(account_wait(FIRST)).await.unwrap();
        actor.drain().await;
        actor.wake_queued_send().await;
        assert!(actor.run.is_some());
        if change != "ambiguous" {
            assert!(matches!(
                actor.retract(SubmissionId(FIRST.into())).await,
                RetractOutcome::Retracted
            ));
        }
        if change != "removed" {
            enqueue(&mut actor, FIRST, true, None, false).await;
        }
        let before = actor.session.open_log_records().await.unwrap().len();
        actor.stopping = true;
        actor.run_current_to_end().await;
        assert_eq!(
            actor.session.open_log_records().await.unwrap().len(),
            before
        );
        assert_no_wait(&mut actor);
    }
}

#[tokio::test]
async fn account_refusal_uses_attempt_gate_note_even_after_the_gate_has_lifted() {
    for saved in [false, true] {
        let fixture = Fixture::new("account-refusal-gate-note");
        let refused_start = RunError::Transient("start arrived while the gate was closed".into());
        let second = transient("account_hold", None, None);
        let (inner, mut actor) = fixture
            .actor(vec![Some(refused_start), Some(second)], &[], None, false)
            .await;
        enable_replay(&mut actor, inner);
        enqueue(&mut actor, FIRST, true, None, false).await;
        if saved {
            actor.append_own(account_wait(FIRST)).await.unwrap();
        }
        let before = actor.session.open_log_records().await.unwrap().len();
        actor.drain().await;
        if saved {
            actor.wake_queued_send().await;
        }
        let attempt = actor
            .run
            .as_mut()
            .unwrap()
            .account_attempt
            .as_mut()
            .unwrap();
        attempt.gate_refused_start = true;
        assert!(!actor.account_queue_blocked());
        actor.run_current_to_end().await;
        assert_eq!(
            actor.session.open_log_records().await.unwrap().len(),
            before
        );
        if saved {
            attempt_at(&mut actor, &fixture, START).await;
        } else {
            assert!(
                actor.run.is_some(),
                "a lifted gate must let the first attempt retry"
            );
            actor.run_to_end().await;
        }
        assert_eq!(
            waits(&actor).await.last().unwrap().reason,
            AccountWaitReason::RoutingHold
        );
        assert_eq!(actor.queued_send_deadline(), Some(START + FIRST_RETRY));
    }
}

#[tokio::test]
async fn account_refusal_saved_wait_outlives_the_helper_cutoff() {
    let delays = [
        2_000, 4_000, 8_000, 16_000, 32_000, 64_000, 128_000, 256_000, FIVE_MIN,
    ];
    for error in [
        RunError::CredentialsUnavailable,
        RunError::Transient("synthetic helper unavailable".into()),
        transient("routing_not_ready", None, None),
        RunError::CatalogWithdrawn(CatalogWithdrawn {
            cause: Some("model_list_refresh_failed".into()),
        }),
    ] {
        let fixture = Fixture::new("account-refusal-helper-saved");
        let (inner, mut actor) = fixture
            .actor(vec![Some(error); delays.len() + 1], &[], None, false)
            .await;
        enable_replay(&mut actor, inner);
        enqueue(&mut actor, FIRST, true, None, false).await;
        actor.append_own(account_wait(FIRST)).await.unwrap();
        actor.drain().await;
        attempt_at(&mut actor, &fixture, START).await;
        let mut now = START;
        for delay in delays {
            now += delay;
            attempt_at(&mut actor, &fixture, now).await;
        }
        assert!(now > START + 600_000);
        assert_eq!(actor.queued_send_deadline(), Some(now + FIVE_MIN));
        let Record::AccountWait(saved) = account_wait(FIRST) else {
            unreachable!()
        };
        assert_eq!(waits(&actor).await, [saved]);
        assert_eq!(actor.session.operations().queue.len(), 1);
    }
}

#[tokio::test]
async fn account_refusal_without_saved_wait_keeps_the_ordinary_helper_cutoff() {
    for error in [
        RunError::CredentialsUnavailable,
        RunError::Transient("synthetic helper unavailable".into()),
        transient("routing_not_ready", None, None),
    ] {
        let fixture = Fixture::new("account-refusal-helper-unsaved");
        let (inner, mut actor) = fixture.actor(vec![Some(error); 30], &[], None, false).await;
        let replay = enable_replay(&mut actor, inner);
        enqueue(&mut actor, FIRST, true, None, false).await;
        actor.drain().await;
        actor.run_to_end().await;
        let delays = [2_000, 4_000, 8_000, 16_000, 32_000];
        let mut now = START;
        for delay in delays.into_iter().chain([60_000; 9]) {
            assert!(actor.is_queued(FIRST));
            now += delay;
            attempt_at(&mut actor, &fixture, now).await;
        }
        assert_eq!(replay.submissions.lock().unwrap().len(), 15);
        assert!(actor.session.operations().queue.is_empty());
        assert_no_wait(&mut actor);
        assert!(waits(&actor).await.is_empty());
        let (starts, ends) = started_and_ended(&actor.session).await;
        assert!(starts.is_empty());
        assert_eq!(ends.len(), 1);
        assert_eq!(ends[0].submission_id, FIRST);
    }
}

#[tokio::test]
async fn account_refusal_terminal_helpers_never_leave_the_send_waiting() {
    for (saved, error) in [
        (
            false,
            RunError::CatalogWithdrawn(CatalogWithdrawn {
                cause: Some("model_list_refresh_failed".into()),
            }),
        ),
        (
            false,
            RunError::CatalogWithdrawn(CatalogWithdrawn { cause: None }),
        ),
        (
            true,
            RunError::CatalogWithdrawn(CatalogWithdrawn { cause: None }),
        ),
        (
            false,
            RunError::WaitingCantHelp("synthetic scope ended".into()),
        ),
        (
            true,
            RunError::WaitingCantHelp("synthetic scope ended".into()),
        ),
    ] {
        let fixture = Fixture::new("account-refusal-terminal-helper");
        let withdrawn = matches!(error, RunError::CatalogWithdrawn(_));
        let (inner, mut actor) = fixture
            .actor(vec![Some(error)], &["follower"], None, false)
            .await;
        enable_replay(&mut actor, inner);
        enqueue(&mut actor, FIRST, true, None, false).await;
        if saved {
            actor.append_own(account_wait(FIRST)).await.unwrap();
        }
        enqueue(&mut actor, "sub-follower", false, None, false).await;
        actor.drain().await;
        if saved {
            attempt_at(&mut actor, &fixture, START).await;
        } else {
            actor.run_to_end().await;
        }
        assert_no_wait(&mut actor);
        assert!(actor.session.operations().queue.is_empty());
        assert_eq!(waits(&actor).await.len(), usize::from(saved));
        let (starts, ends) = started_and_ended(&actor.session).await;
        assert_eq!(starts, ["follower"]);
        assert_eq!(ends.len(), 1);
        assert_eq!(ends[0].submission_id, FIRST);
        let failure = ends[0].failure.as_ref().unwrap();
        assert_eq!(failure["run_id"], "first");
        if withdrawn {
            assert_eq!(failure["error"]["provider_code"], "catalog_withdrawn");
            assert_eq!(
                ends[0].ended.as_ref().unwrap().reason,
                json!({"kind": "catalog_withdrawn"})
            );
        } else {
            assert!(ends[0].ended.is_none());
        }
    }
}

#[tokio::test]
async fn account_refusal_leaves_vault_before_even_an_identical_saved_wait() {
    let fixture = Fixture::new("account-refusal-leave-vault");
    let same = selection(
        "no_route",
        ErrorClass::Transient,
        json!({"reason": "concurrency_full"}),
        Some(START),
        None,
    );
    let (inner, mut actor) = fixture.actor(vec![Some(same)], &[], None, false).await;
    enable_replay(&mut actor, inner);
    enqueue(&mut actor, FIRST, true, None, false).await;
    actor.append_own(account_wait(FIRST)).await.unwrap();
    actor
        .append_own(vault_wait(FIRST, START - 1))
        .await
        .unwrap();
    actor.drain().await;
    assert!(
        actor.run.is_some(),
        "the current vault wait takes precedence"
    );
    actor.run_to_end().await;
    let records = actor.session.open_log_records().await.unwrap();
    assert!(matches!(records.last(), Some((_, Record::SendWaiting(wait))) if !wait.waiting));
    assert_eq!(actor.vault_wait_deadline(), None);
    let saved = waits(&actor).await;
    assert_eq!(saved.len(), 1);
    actor.session.close().await.unwrap();

    let now = START + FIVE_MIN + 1;
    fixture.time(now);
    let (inner, mut actor) = fixture
        .actor(
            vec![Some(RunError::VaultReloadRefused(
                "synthetic vault reload".into(),
            ))],
            &[],
            None,
            true,
        )
        .await;
    enable_replay(&mut actor, inner);
    let before = actor.session.open_log_records().await.unwrap().len();
    actor.drain().await;
    attempt_at(&mut actor, &fixture, now).await;
    assert_eq!(
        actor.session.open_log_records().await.unwrap().len(),
        before
    );
    assert_eq!(waits(&actor).await, saved);
    assert_eq!(actor.vault_wait_deadline(), None);
    assert_eq!(actor.queued_send_deadline(), Some(now + FIRST_RETRY));
}

#[tokio::test]
async fn account_refusal_does_not_replace_a_spending_wait() {
    for saved in [false, true] {
        let fixture = Fixture::new("account-refusal-spending");
        let (inner, mut actor) = fixture
            .actor(
                vec![
                    Some(RunError::VaultReloadRefused(
                        "synthetic vault reload".into(),
                    )),
                    Some(transient("account_hold", None, None)),
                ],
                &[],
                None,
                false,
            )
            .await;
        enable_replay(&mut actor, inner);
        enqueue(&mut actor, FIRST, true, None, false).await;
        actor
            .append_own(Record::SendWaiting(SendWaiting {
                submission_id: FIRST.into(),
                reason: SendWaitReason::SpendCheck,
                first_refused_ms: START - 1,
                waiting: true,
                at_ms: START - 1,
            }))
            .await
            .unwrap();
        if saved {
            actor.append_own(account_wait(FIRST)).await.unwrap();
        }
        let before = actor.session.open_log_records().await.unwrap().len();
        actor.drain().await;
        if saved {
            attempt_at(&mut actor, &fixture, START).await;
        } else {
            actor.run_to_end().await;
        }
        assert_eq!(
            actor.session.open_log_records().await.unwrap().len(),
            before
        );
        assert_eq!(actor.vault_wait_deadline(), None);
        attempt_at(&mut actor, &fixture, START + FIRST_RETRY).await;
        actor.session.close().await.unwrap();

        let (_, actor) = fixture.actor(vec![], &[], None, true).await;
        let pending = actor.queued_opted_in(FIRST).unwrap();
        assert_eq!(pending.spend_check_wait(), Some(START - 1));
        assert_eq!(
            pending.account_wait.as_ref().unwrap().reason,
            AccountWaitReason::RoutingHold
        );
        assert_eq!(actor.vault_wait_deadline(), None);
    }
}

#[tokio::test]
async fn account_refusal_wait_append_failure_retries_only_from_a_healthy_fold() {
    for (error, vault) in [
        (transient("account_hold", None, None), false),
        (
            RunError::VaultReloadRefused("synthetic vault reload".into()),
            true,
        ),
    ] {
        for fail in [false, true] {
            let fixture = Fixture::new("account-refusal-write");
            let (inner, mut actor) = fixture
                .actor(vec![Some(error.clone())], &[], None, false)
                .await;
            let replay = enable_replay(&mut actor, inner.clone());
            enqueue(&mut actor, FIRST, true, None, false).await;
            actor.append_own(account_wait(FIRST)).await.unwrap();
            actor.drain().await;
            assert_eq!(actor.queued_send_deadline(), Some(START));
            actor.wake_queued_send().await;
            assert!(actor.run.is_some());
            let before = actor.session.open_log_records().await.unwrap().len();
            if fail {
                fixture.backend.crash_after(Some(0));
            }
            actor.run_to_end().await;
            // The account feature was already published. A first vault wait must publish its
            // feature before touching the log, so the same failure does not poison the session.
            let poisoned = fail && !vault;
            assert_eq!(
                actor.session.poisoned(),
                poisoned,
                "vault={vault}, fail={fail}"
            );
            assert_eq!(
                actor.queued_send_deadline(),
                (!poisoned).then_some(START + FIRST_RETRY)
            );
            assert_eq!(
                actor.vault_wait_deadline(),
                (vault && !fail).then_some(START + FIVE_MIN)
            );
            fixture.backend.crash_after(None);
            let mut stored_vault_at = (vault && !fail).then_some(START);
            if poisoned {
                fixture.time(START + FIVE_MIN);
                actor.drain().await;
                assert!(actor.run.is_none());
                assert_eq!(replay.submissions.lock().unwrap().len(), 1);
                drop(actor);
            } else {
                if fail {
                    assert_eq!(
                        actor.session.open_log_records().await.unwrap().len(),
                        before
                    );
                    assert_eq!(replay.submissions.lock().unwrap().len(), 1);
                    inner.refuse(vec![Some(error.clone())]);
                    attempt_at(&mut actor, &fixture, START + FIRST_RETRY).await;
                    assert_eq!(replay.submissions.lock().unwrap().len(), 2);
                    stored_vault_at = Some(START + FIRST_RETRY);
                }
                actor.session.close().await.unwrap();
            }
            let (_, reopened) = fixture.actor(vec![], &[], None, true).await;
            let current = reopened.queued_opted_in(FIRST).unwrap();
            assert_eq!(current.vault_wait(), stored_vault_at);
            assert_eq!(
                current.account_wait.as_ref().unwrap().reason,
                if vault || fail {
                    AccountWaitReason::ConcurrencyFull
                } else {
                    AccountWaitReason::RoutingHold
                }
            );
            assert!(started_and_ended(&reopened.session).await.1.is_empty());
        }
    }
}
