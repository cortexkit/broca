use super::*;

fn held() -> BudgetReply {
    BudgetReply::answer(Verdict::allow_with_hold("example-hold", RESET + 600_000))
}
fn unlimited() -> BudgetReply {
    BudgetReply::answer(Verdict::allow())
}
fn refused() -> BudgetReply {
    BudgetReply::answer(Verdict::Refuse { limit: limit(20) })
}

pub(super) async fn cut_at(
    fixture: &mut Fixture,
    before: impl Fn(&Record) -> bool,
    tail: Vec<Record>,
) {
    let records: Vec<_> = fixture
        .actor
        .session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        .take_while(|record| !before(record))
        .filter(|record| !matches!(record, Record::WriterOpened(_)))
        .chain(tail)
        .collect();
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let mut session = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    session.append(&records, true).await.unwrap();
    fixture.actor = StoreActor::new(
        bind(),
        session,
        fixture.executor.clone(),
        Box::new(fixture.parts.clone()),
    )
    .with_retention_clock(fixture.clock.clone());
    fixture.backend = backend;
}

fn assert_released(fixture: &Fixture) {
    let owner = &fixture.executor.budget;
    assert_eq!(
        *owner.released.lock().unwrap(),
        [(RUN.into(), "example-hold".into())]
    );
    let requests = owner.requests.lock().unwrap();
    let opened = requests.last().expect("terminal recovered the hold first");
    assert_eq!(opened.request_id, RUN);
    assert_eq!(opened.est_cost_nanos, 0);
}

#[tokio::test]
async fn spend_limit_cold_move_checks_first_paid_dispatch_after_covered_wall() {
    check_covered_move("cold-covered-wall", true, false).await;
    check_covered_move("legacy-covered-wall", true, true).await;
    check_covered_move("warm-covered-wall", false, false).await;
}

async fn check_covered_move(name: &str, cold: bool, legacy: bool) {
    let mut fixture = Fixture::new(name, Lane::Continuation, vec![held(), refused()]).await;
    let owner = fixture.executor.budget.clone();
    owner.plan_covered.store(true, Ordering::SeqCst);
    fixture.start().await;
    assert_eq!(fixture.count_sends(), 1);
    assert!(owner.requests.lock().unwrap().is_empty());

    let mut pause = fixture
        .actor
        .session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .find_map(|(_, record)| match record {
            Record::Pause(pause) => Some(pause),
            _ => None,
        })
        .unwrap();
    let mut error = pause.error.take().unwrap().parse();
    assert_eq!(error["continuation_wall"]["step_checked"], false);
    if legacy {
        error["continuation_wall"]
            .as_object_mut()
            .unwrap()
            .remove("step_checked");
        pause.error = Some(error.into());
        cut_at(
            &mut fixture,
            |record| matches!(record, Record::Pause(_)),
            vec![Record::Pause(pause)],
        )
        .await;
    }

    // Neither account is covered now. Looking up the old account again cannot tell
    // whether the runner actually checked the step before the quota wall.
    owner.plan_covered.store(false, Ordering::SeqCst);
    if cold {
        fixture = fixture.reopen().await;
        fixture.tick(START).await;
    } else {
        fixture.tick(START + 60_000).await;
    }
    assert_eq!(fixture.executor.walls.lock().unwrap().len(), 2);
    assert_eq!(
        fixture.count_sends(),
        1,
        "the first paid dispatch must wait for approval"
    );
    let requests = owner.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].request_id, RUN);
    assert_eq!(requests[1].request_id, format!("{RUN}:step-1"));
    assert_eq!(
        requests[1].credential_id.as_deref(),
        Some("credential-next-sign-in")
    );
    assert!(requests[1].est_cost_nanos > 0);
}

#[tokio::test]
async fn spend_limit_cold_stop_after_plan_change_only_returns_a_known_hold() {
    for rechecked in [false, true] {
        let name = if rechecked {
            "covered-rechecked"
        } else {
            "covered-after-restart"
        };
        let mut fixture = Fixture::new(name, Lane::Api, vec![held(), refused()]).await;
        fixture.start().await;
        let owner = fixture.executor.budget.clone();
        assert_eq!(fixture.count_sends(), 0);
        assert_eq!(owner.requests.lock().unwrap().len(), 2);
        owner.plan_covered.store(!rechecked, Ordering::SeqCst);
        owner.release_lookups.lock().unwrap().push_back(held());
        let mut fixture = fixture.reopen().await;
        // A recheck while the turn is still open can recover the hold. Once the
        // turn ends even a zero estimate can create a new reservation, so a missing
        // ID in an older pause must be left to the original reservation's expiry.
        if rechecked {
            owner.replies.lock().unwrap().extend([held(), refused()]);
            fixture.tick(START).await;
            assert!(fixture.actor.spend_deadline().is_some());
            owner.plan_covered.store(true, Ordering::SeqCst);
        }
        let before = owner.requests.lock().unwrap().len();
        assert_eq!(before, if rechecked { 4 } else { 2 });
        fixture.actor.end_paused().await;
        fixture.actor.run_current_to_end().await;
        let withdrawn = withdrawal::withdrawn(&fixture).await;
        assert_eq!(withdrawn.request_id, format!("{RUN}:step-1"));
        if rechecked {
            broca_test_support::wait_for(
                "the hold recovered before Stop to be returned",
                owner.release_answered.notified(),
                || format!("released holds: {:?}", owner.released.lock().unwrap()),
            )
            .await;
            assert_eq!(
                *owner.released.lock().unwrap(),
                [(RUN.into(), "example-hold".into())]
            );
            assert_eq!(
                *owner.release_dispatch.lock().unwrap(),
                [broca_session_loop::spend_limit::ModelDispatch::NothingSent],
            );
        } else {
            assert!(owner.released.lock().unwrap().is_empty());
        }
        assert_eq!(fixture.count_sends(), 0);
        assert_eq!(owner.requests.lock().unwrap().len(), before);
        assert_eq!(owner.release_lookups.lock().unwrap().len(), 1);
    }
}

/// A turn that started in this process on a covered sign-in took no hold and no check, so its
/// end looks up no hold. The same turn ended by a restarted process can't know what happened
/// before the restart, so it looks up the run's hold under its recorded sign-in.
#[tokio::test]
async fn spend_limit_covered_turn_looks_up_a_hold_only_after_a_restart() {
    let mut fixture = Fixture::new("covered-warm-end", Lane::Api, vec![]).await;
    let owner = fixture.executor.budget.clone();
    owner.plan_covered.store(true, Ordering::SeqCst);
    fixture.start().await;
    assert_eq!(fixture.count_sends(), 1);
    assert!(fixture
        .actor
        .session
        .operations()
        .run
        .as_ref()
        .unwrap()
        .finished
        .is_some());
    assert!(
        owner.requests.lock().unwrap().is_empty(),
        "no lookup at a warm covered end"
    );
    assert!(owner.released.lock().unwrap().is_empty());

    let mut fixture = Fixture::new("covered-cold-end", Lane::Api, vec![]).await;
    let owner = fixture.executor.budget.clone();
    owner.plan_covered.store(true, Ordering::SeqCst);
    fixture.start().await;
    cut_at(
        &mut fixture,
        |record| matches!(record, Record::RunEnd(_)),
        vec![],
    )
    .await;
    let mut fixture = fixture.reopen().await;
    fixture.actor.run_current_to_end().await;
    assert!(fixture
        .actor
        .session
        .operations()
        .run
        .as_ref()
        .unwrap()
        .finished
        .is_some());
    let requests = owner.requests.lock().unwrap();
    let [lookup] = requests.as_slice() else {
        panic!("one hold lookup at a cold covered end: {requests:?}");
    };
    assert_eq!(
        (lookup.request_id.as_str(), lookup.est_cost_nanos),
        (RUN, 0)
    );
    assert_eq!(lookup.hold_id, None);
}

#[tokio::test]
async fn spend_limit_audit_release_after_cold_natural_end() {
    let mut fixture = Fixture::new("cold-natural-end", Lane::Api, vec![unlimited()]).await;
    fixture.start().await;
    fixture
        .executor
        .budget
        .release_lookups
        .lock()
        .unwrap()
        .push_back(held());
    cut_at(
        &mut fixture,
        |record| matches!(record, Record::RunEnd(_)),
        vec![],
    )
    .await;
    let mut fixture = fixture.reopen().await;
    fixture.actor.run_current_to_end().await;
    assert!(fixture
        .actor
        .session
        .operations()
        .run
        .as_ref()
        .unwrap()
        .finished
        .is_some());
    assert_eq!(fixture.count_sends(), 1);
    assert_released(&fixture);
}

#[tokio::test]
async fn spend_limit_audit_release_when_restart_pause_expires_outside_run_task() {
    for (name, before_step) in [("before-step", true), ("before-attempt", false)] {
        check_expired_restart_cut(name, before_step).await;
    }
}

async fn check_expired_restart_cut(name: &str, before_step: bool) {
    let mut fixture = Fixture::new(name, Lane::Api, vec![unlimited()]).await;
    fixture.start().await;
    fixture
        .executor
        .budget
        .release_lookups
        .lock()
        .unwrap()
        .push_back(held());
    cut_at(
        &mut fixture,
        |record| {
            if before_step {
                matches!(record, Record::StepStart(_))
            } else {
                matches!(record, Record::Attempt(_))
            }
        },
        vec![Record::Pause(Pause {
            run_id: RUN.into(),
            reason: broca_protocol::PauseReason::Restart,
            ts_ms: Some(START - 15 * 24 * 60 * 60 * 1000),
            error: None,
            account_limit: None,
            spend_limit: None,
            unsettled: None,
            routing_admission: None,
        })],
    )
    .await;
    let fixture = fixture.reopen().await;
    assert!(fixture.actor.run.is_none());
    let run = fixture.actor.session.operations().run.as_ref().unwrap();
    assert_eq!(
        run.finished,
        Some(broca_protocol::RunFinishReason::Interrupted)
    );
    assert_released(&fixture);
    assert_eq!(
        *fixture.executor.budget.release_dispatch.lock().unwrap(),
        [broca_session_loop::spend_limit::ModelDispatch::Unknown],
    );
}

#[tokio::test]
async fn spend_limit_audit_release_after_open_seals_an_orphan() {
    let mut fixture = Fixture::new("seal-orphan", Lane::Tool, vec![unlimited(), unlimited()]).await;
    fixture.start().await;
    fixture
        .executor
        .budget
        .release_lookups
        .lock()
        .unwrap()
        .push_back(held());
    cut_at(
        &mut fixture,
        |record| matches!(record, Record::ToolOutcome(_)),
        vec![],
    )
    .await;
    let fixture = fixture.reopen().await;
    let run = fixture.actor.session.operations().run.as_ref().unwrap();
    assert_eq!(
        run.finished,
        Some(broca_protocol::RunFinishReason::Interrupted)
    );
    assert_eq!(fixture.count_sends(), 2);
    assert_released(&fixture);
}

#[tokio::test]
async fn stopping_at_the_sign_in_wait_releases_the_unsent_hold() {
    use broca_session_loop::spend_limit::ModelDispatch;
    for (name, reopen) in [("live-sign-in", false), ("saved-sign-in", true)] {
        let mut fixture = Fixture::new(name, Lane::AuthRequired, vec![]).await;
        fixture.start().await;
        assert_eq!(
            fixture.actor.unfinished_run().unwrap().paused,
            Some(PauseReason::AuthRequired)
        );
        assert_eq!(fixture.count_sends(), 0);
        if reopen {
            fixture = fixture.reopen().await;
        }
        let run = RunId(RUN.into());
        fixture
            .actor
            .budget_for(&run, StoreRunMode::Resume)
            .await
            .unwrap()
            .learn_hold("sign-in-hold".into());
        let (reply, answer) = oneshot::channel();
        fixture
            .actor
            .handle(LineageCmd::Cancel {
                run_id: run,
                at: broca_records::record::RunCancelAt::Now,
                reply,
            })
            .await;
        assert_eq!(answer.await.unwrap(), CancelOutcome::Ack);
        fixture.actor.run_current_to_end().await;
        assert_eq!(fixture.count_sends(), 0);
        let owner = &fixture.executor.budget;
        broca_test_support::wait_for(
            "the sign-in wait's hold to be released",
            owner.release_answered.notified(),
            || format!("released holds: {:?}", owner.released.lock().unwrap()),
        )
        .await;
        assert_eq!(
            *owner.released.lock().unwrap(),
            [(RUN.into(), "sign-in-hold".into())]
        );
        assert_eq!(
            *owner.release_dispatch.lock().unwrap(),
            [ModelDispatch::NothingSent]
        );
    }
}

#[tokio::test]
async fn spend_limit_audit_no_lookup_when_cancelled_before_first_wake() {
    let mut fixture = Fixture::new("cold-cancel", Lane::Api, vec![held(), refused()]).await;
    fixture.start().await;
    fixture
        .executor
        .budget
        .release_lookups
        .lock()
        .unwrap()
        .push_back(held());
    let mut fixture = fixture.reopen().await;
    let owner = fixture.executor.budget.clone();
    let before = owner.requests.lock().unwrap().len();
    fixture.actor.end_paused().await;
    fixture.actor.run_current_to_end().await;
    assert_eq!(fixture.count_sends(), 0);
    assert_eq!(fixture.executor.rechecks.load(Ordering::SeqCst), 0);
    assert_eq!(owner.requests.lock().unwrap().len(), before);
    assert_eq!(owner.release_lookups.lock().unwrap().len(), 1);
    assert!(owner.released.lock().unwrap().is_empty());
}

/// The credential vault fails after routing reserved money for a run, so the run is refused before its
/// start and its hold is given back. The same message is sent again and runs, under the same run
/// id and with a hold of its own. That one is given back at the run's end, too.
#[tokio::test]
async fn spend_limit_audit_a_repeated_message_gives_back_the_hold_of_each_try() {
    let mut fixture = Fixture::new("repeated", Lane::Api, vec![held(), held()]).await;
    *fixture.executor.refused_with_hold.lock().unwrap() = Some("first-hold".into());
    let refused = fixture.begin(RUN, broca_protocol::Delivery::Queue).await;
    fixture.actor.run_current_to_end().await;
    let refused = refused.await.unwrap();
    assert!(
        !matches!(refused, SendOutcome::Active { .. }),
        "{refused:?}"
    );
    let released = |fixture: &Fixture| fixture.executor.budget.released.lock().unwrap().clone();
    let holds = ["first-hold", "example-hold"].map(|hold| (RUN.to_owned(), hold.to_owned()));
    assert_eq!(released(&fixture), holds[..1]);

    fixture.start().await;
    assert_eq!(fixture.count_sends(), 1);
    assert_eq!(released(&fixture), holds);
    use broca_session_loop::spend_limit::ModelDispatch::{NothingSent, Sent};
    assert_eq!(
        *fixture.executor.budget.release_dispatch.lock().unwrap(),
        [NothingSent, Sent]
    );
}

#[tokio::test(start_paused = true)]
async fn spend_limit_audit_release_retry_keeps_the_hold_after_a_failure() {
    let mut fixture = Fixture::new("release-retry", Lane::Api, vec![held(), refused()]).await;
    fixture.start().await;
    fixture
        .executor
        .budget
        .release_failures
        .store(1, Ordering::SeqCst);
    fixture.actor.end_paused().await;
    fixture.actor.run_current_to_end().await;
    // The turn no longer waits for cleanup. Observe the failed release itself before
    // advancing the retry clock, not the earlier completion of the turn.
    let owner = &fixture.executor.budget;
    broca_test_support::wait_for(
        "the first hold release to fail",
        owner.release_refused.notified(),
        || format!("released holds: {:?}", owner.released.lock().unwrap()),
    )
    .await;
    assert_eq!(
        fixture
            .executor
            .budget
            .release_failures
            .load(Ordering::SeqCst),
        0
    );
    assert!(fixture.executor.budget.released.lock().unwrap().is_empty());
    pass_release_retry(owner).await;
    assert_eq!(
        *owner.release_dispatch.lock().unwrap(),
        [broca_session_loop::spend_limit::ModelDispatch::NothingSent; 2],
    );
    assert_eq!(
        *fixture.executor.budget.released.lock().unwrap(),
        [(RUN.into(), "example-hold".into())]
    );
}

#[tokio::test]
async fn spend_limit_audit_first_arm_error_still_schedules_a_wake() {
    let mut fixture = Fixture::new("arm-fault", Lane::Api, vec![refused(), unlimited()]).await;
    fixture.start().await;
    fixture.actor.spend_limit_timer = None;
    fixture
        .actor
        .spend_boundary_fault
        .store(true, Ordering::SeqCst);
    fixture.actor.arm_spend_limit(false).await;
    let retry = fixture
        .actor
        .spend_deadline()
        .expect("retry a transient failure to arm the timer");
    fixture.tick(retry).await;
    assert_eq!(fixture.count_sends(), 1);
}

#[tokio::test]
async fn spend_limit_audit_due_timer_is_not_starved_by_ready_commands() {
    let mut fixture = Fixture::new(
        "busy-mailbox",
        Lane::Api,
        vec![refused(), BudgetReply::Unavailable],
    )
    .await;
    fixture.start().await;
    let gate = Arc::new(tokio::sync::Notify::new());
    *fixture.executor.budget.verdict_gate.lock().unwrap() = Some(gate.clone());
    let (commands, receiver) = mpsc::unbounded_channel();
    let mut answers = Vec::new();
    for _ in 0..8 {
        let (reply, answer) = oneshot::channel();
        commands.send(LineageCmd::Status { reply }).unwrap();
        answers.push(answer);
    }
    let task = tokio::spawn(fixture.actor.serve(receiver));
    let first = answers.remove(0).await.unwrap();
    gate.notify_one();
    drop(commands);
    task.await.unwrap();
    assert!(
        matches!(first, LineageStatus::Active { .. }),
        "the due wake must be started before an already full mailbox is drained"
    );
}

async fn pass_release_retry(owner: &Budget) {
    tokio::task::yield_now().await;
    tokio::time::advance(std::time::Duration::from_secs(30)).await;
    broca_test_support::wait_for(
        "the retry releasing the recovered hold",
        owner.release_answered.notified(),
        || format!("{} budget questions", owner.requests.lock().unwrap().len()),
    )
    .await;
}

async fn cold_restart_pause(name: &str) -> Fixture {
    let mut fixture = Fixture::new(name, Lane::Api, vec![held(), refused()]).await;
    fixture.start().await;
    cut_at(
        &mut fixture,
        |record| matches!(record, Record::Pause(_)),
        vec![Record::Pause(Pause {
            run_id: RUN.into(),
            reason: PauseReason::Restart,
            ts_ms: Some(START),
            error: None,
            account_limit: None,
            spend_limit: None,
            unsettled: None,
            routing_admission: None,
        })],
    )
    .await;
    fixture
}

#[tokio::test(start_paused = true)]
async fn spend_limit_recheck_audit_cold_cancel_retries_a_timed_out_hold_lookup() {
    let mut fixture = cold_restart_pause("cold-cancel-timeout").await;
    let owner = fixture.executor.budget.clone();
    let prior = owner.requests.lock().unwrap().len();
    owner.hang_release_lookup.store(true, Ordering::SeqCst);
    owner.release_lookups.lock().unwrap().push_back(held());
    fixture.actor.end_paused().await;
    fixture.actor.run_current_to_end().await;
    assert_eq!(owner.requests.lock().unwrap().len(), prior + 1);
    assert!(owner.released.lock().unwrap().is_empty());
    pass_release_retry(&owner).await;
    assert_released(&fixture);
    let requests = owner.requests.lock().unwrap();
    assert_eq!(requests.len(), prior + 2);
    assert_eq!(requests[prior], requests[prior + 1]);
    assert_eq!(fixture.count_sends(), 0);
}

#[tokio::test(start_paused = true)]
async fn spend_limit_recheck_audit_cold_release_retries_reading_the_config() {
    let mut fixture = cold_restart_pause("cold-config-failure").await;
    fixture
        .actor
        .spend_release_config_fault
        .store(true, Ordering::SeqCst);
    fixture
        .executor
        .budget
        .release_lookups
        .lock()
        .unwrap()
        .push_back(held());
    fixture.actor.end_paused().await;
    fixture.actor.run_current_to_end().await;
    assert!(!fixture
        .actor
        .spend_release_config_fault
        .load(Ordering::SeqCst));
    assert!(fixture.executor.budget.released.lock().unwrap().is_empty());
    pass_release_retry(&fixture.executor.budget).await;
    assert_released(&fixture);
}

#[tokio::test]
async fn spend_limit_recheck_audit_cleanup_finds_a_metered_selection_between_subscription_selections(
) {
    use broca_session_store::record::AuthRefrozen;

    let mut fixture = Fixture::new("cold-mid-metered", Lane::Subscription, vec![]).await;
    fixture.start().await;
    let selection_record = |lane, account| {
        Record::AuthRefrozen(AuthRefrozen {
            replaces: None,
            run_id: RUN.into(),
            ts_ms: Some(START),
            auth_selection: serde_json::to_value(selection(lane, account, RUN)).unwrap(),
        })
    };
    cut_at(
        &mut fixture,
        |record| matches!(record, Record::RunEnd(_)),
        vec![
            selection_record(Lane::Api, "metered-sign-in"),
            selection_record(Lane::Subscription, "first-sign-in"),
        ],
    )
    .await;
    fixture
        .executor
        .budget
        .release_lookups
        .lock()
        .unwrap()
        .push_back(held());
    let mut fixture = fixture.reopen().await;
    fixture.actor.run_current_to_end().await;
    assert_released(&fixture);
    let requests = fixture.executor.budget.requests.lock().unwrap();
    assert_eq!(
        requests[0].credential_id.as_deref(),
        Some("credential-metered-sign-in")
    );
}

#[tokio::test]
async fn spend_limit_recheck_audit_unusable_continuation_evidence_waits_instead_of_failing() {
    for (name, invalid) in [
        ("unparseable", 0),
        ("missing", 1),
        ("different-seq", 2),
        ("missing-attempt", 3),
        ("bad-step-check", 4),
    ] {
        let mut fixture = Fixture::new(name, Lane::Continuation, vec![held(), held()]).await;
        fixture.start().await;
        let records = fixture.actor.session.open_log_records().await.unwrap();
        let mut pause = records
            .iter()
            .find_map(|(_, record)| match record {
                Record::Pause(pause) => Some(pause.clone()),
                _ => None,
            })
            .expect("routing held the run at its quota wall");
        let mut error = pause.error.take().unwrap().parse();
        pause.error = match invalid {
            0 => {
                error["continuation_wall"] = json!("not wall evidence");
                Some(error.into())
            }
            1 => None,
            2 => {
                error["continuation_wall"]["attempt_seq"] = json!(1_u64);
                Some(error.into())
            }
            4 => {
                error["continuation_wall"]["step_checked"] = json!("true");
                Some(error.into())
            }
            _ => {
                error["continuation_wall"]["attempt_seq"] = json!(1_u64);
                pause.spend_limit.as_mut().unwrap().question =
                    SpendLimitQuestion::RoutingContinuation {
                        wall_attempt_seq: 1,
                    };
                Some(error.into())
            }
        };
        cut_at(
            &mut fixture,
            |record| matches!(record, Record::Pause(_)),
            vec![Record::Pause(pause)],
        )
        .await;
        let mut fixture = fixture.reopen().await;
        let log = broca_test_support::LogCapture::observe(|event| {
            event.target == "budget"
                && event.level == tracing::Level::ERROR
                && event.fields.get("run_id").is_some_and(|id| id == RUN)
        });
        fixture.tick(START).await;
        assert_eq!(
            *fixture.executor.recheck_waited.lock().unwrap(),
            Some(true),
            "{name}: recheck returns Waiting, not LoopError"
        );
        let run = fixture.actor.session.operations().run.as_ref().unwrap();
        assert_eq!(run.paused, Some(PauseReason::SpendLimit), "{name}");
        assert!(run.finished.is_none());
        assert_eq!(
            fixture.executor.walls.lock().unwrap().len(),
            1,
            "{name}: do not call routing again without evidence"
        );
        assert_eq!(fixture.count_sends(), 1);
        assert!(
            !log.events().is_empty(),
            "{name}: log the inability to recheck the run"
        );
    }
}
