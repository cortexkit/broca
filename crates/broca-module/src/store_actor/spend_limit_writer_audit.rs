use super::*;

fn held() -> BudgetReply {
    answer(Verdict::allow_with_hold("example-hold", RESET + 600_000))
}
fn unlimited() -> BudgetReply {
    answer(Verdict::allow())
}
fn refused() -> BudgetReply {
    answer(Verdict::Refuse { limit: limit(20) })
}

async fn cut_at(fixture: &mut Fixture, before: impl Fn(&Record) -> bool, tail: Vec<Record>) {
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
    let mut fixture = Fixture::new("old-restart", Lane::Api, vec![unlimited()]).await;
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
        |record| matches!(record, Record::StepStart(_)),
        vec![Record::Pause(Pause {
            run_id: RUN.into(),
            reason: broca_protocol::PauseReason::Restart,
            ts_ms: Some(START - 3_600_001),
            error: None,
            account_limit: None,
            spend_limit: None,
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
async fn spend_limit_audit_release_when_cancelled_before_first_wake() {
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
    fixture.actor.end_paused().await;
    fixture.actor.run_current_to_end().await;
    assert_eq!(fixture.count_sends(), 0);
    assert_eq!(fixture.executor.rechecks.load(Ordering::SeqCst), 0);
    assert_released(&fixture);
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
    assert_eq!(
        fixture
            .executor
            .budget
            .release_failures
            .load(Ordering::SeqCst),
        0
    );
    assert!(fixture.executor.budget.released.lock().unwrap().is_empty());
    tokio::task::yield_now().await;
    tokio::time::advance(std::time::Duration::from_secs(30)).await;
    tokio::task::yield_now().await;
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

#[tokio::test(start_paused = true)]
async fn spend_limit_recheck_audit_cold_cancel_retries_a_timed_out_hold_lookup() {
    let mut fixture = Fixture::new("cold-cancel-timeout", Lane::Api, vec![held(), refused()]).await;
    fixture.start().await;
    let mut fixture = fixture.reopen().await;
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
    let mut fixture = Fixture::new("cold-config-failure", Lane::Api, vec![held(), refused()]).await;
    fixture.start().await;
    let mut fixture = fixture.reopen().await;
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
            run_id: RUN.into(),
            ts_ms: Some(START),
            auth_selection: serde_json::to_value(selection(lane, account)).unwrap(),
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
