use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::Notify;

tokio::task_local! {
    static APPEND_RACE: RefCell<AppendRace>;
    static HELD_EVIDENCE: (CancellationToken, Arc<AtomicBool>);
    static MODEL_WAIT: Arc<ModelWait>;
}

enum Change {
    Queue(Vec<Record>),
    CancelBeforeReminder,
    CancelBeforeClose,
}

struct AppendRace {
    change: Option<Change>,
    read: bool,
    sent: bool,
}

impl AppendRace {
    fn new(change: Change) -> Self {
        Self {
            change: Some(change),
            read: false,
            sent: false,
        }
    }
}

async fn with_fixture<F: std::future::Future>(actor: bool, test: F) -> F::Output {
    CIPHER
        .scope(
            Cipher::None,
            RECORDED_MARKS.scope((None, false), ACTOR.scope(actor, test)),
        )
        .await
}

pub(crate) async fn hold_evidence(query: &Query) {
    if !matches!(query, Query::Page { .. }) {
        return;
    }
    let _ = APPEND_RACE.try_with(|race| race.borrow_mut().read = true);
    if let Ok((cancel, entered)) = HELD_EVIDENCE.try_with(Clone::clone) {
        entered.store(true, Ordering::SeqCst);
        cancel.cancel();
        // The reader never releases this page. Cancelling must drop the pending read.
        std::future::pending::<()>().await;
    }
}

pub(super) fn at_send(step: StepId) {
    if step == StepId(2) {
        let _ = APPEND_RACE.try_with(|race| race.borrow_mut().sent = true);
    }
}

pub(crate) fn before_held_append(operations: &Operations, injected: &Mutex<Vec<Record>>) {
    let _ = APPEND_RACE.try_with(|race| {
        let Some(run) = &operations.run else { return };
        let mut race = race.borrow_mut();
        let ready = match &race.change {
            Some(Change::CancelBeforeClose) => race.sent && run.answer_check_step == Some(2),
            Some(_) => race.read && run.natural_end.is_some() && run.answer_check_step.is_none(),
            None => false,
        };
        if ready {
            match race.change.take().unwrap() {
                Change::Queue(records) => injected.lock().unwrap().extend(records),
                Change::CancelBeforeReminder | Change::CancelBeforeClose => {
                    TEST_CANCEL.with(CancellationToken::cancel)
                }
            }
        }
    });
}

fn cancelled(source: &Source, marks: usize, calls: usize) {
    assert!(
        matches!(source.records.last(), Some(Record::RunEnd(end)) if end.reason == RunFinishReason::Cancelled)
    );
    assert_eq!(reminders(&source.records).count(), marks);
    assert_eq!(source.outcome.requests.len(), calls);
}

fn pending(id: &str, text: &str) -> Vec<Record> {
    let Action::Ordered { records, .. } = ordered(id, &["steer"], text, None) else {
        unreachable!()
    };
    records
}

#[tokio::test]
async fn answer_check_redecides_when_an_ordered_steer_is_queued_at_the_append() {
    with_fixture(true, async {
        let scenario = scenario(true, true);
        let records = pending("joining", "joined at the append");
        let source = APPEND_RACE
            .scope(
                RefCell::new(AppendRace::new(Change::Queue(records))),
                new_source(
                    &scenario,
                    None,
                    vec![
                        scenario.steps[0].clone(),
                        text_step("m2", "ordinary response"),
                        text_step("m3", "answer"),
                    ],
                ),
            )
            .await;
        let [_, second, third] = source.outcome.requests.as_slice() else {
            panic!("expected a steer step and then a reminder")
        };
        assert_eq!(
            second.prompt.iter().map(text_of).collect::<Vec<_>>(),
            ["question", "work note", "joined at the append"]
        );
        assert!(third
            .prompt
            .iter()
            .any(|message| text_of(message) == REMINDER));
        let (at, _) = reminders(&source.records).next().unwrap();
        assert!(matches!(&source.records[at + 1], Record::StepStart(start) if start.step_id == 3));
    })
    .await;
}

#[tokio::test]
async fn answer_check_cancel_at_the_append_leaves_no_reminder() {
    with_fixture(true, async {
        let scenario = scenario(true, true);
        let source = TEST_CANCEL
            .scope(
                CancellationToken::new(),
                APPEND_RACE.scope(
                    RefCell::new(AppendRace::new(Change::CancelBeforeReminder)),
                    new_source(&scenario, None, scenario.steps.clone()),
                ),
            )
            .await;
        cancelled(&source, 0, 1);
    })
    .await;
}

#[tokio::test]
async fn answer_check_cancel_does_not_wait_for_a_held_evidence_page() {
    with_fixture(false, async {
        let scenario = scenario(true, true);
        let token = CancellationToken::new();
        let entered = Arc::new(AtomicBool::new(false));
        let source = broca_test_support::event_timeout(
            "run cancellation while its evidence page is held",
            TEST_CANCEL.scope(
                token.clone(),
                HELD_EVIDENCE.scope(
                    (token, entered.clone()),
                    new_source(&scenario, None, scenario.steps.clone()),
                ),
            ),
            || format!("reader entered: {}", entered.load(Ordering::SeqCst)),
        )
        .await
        .unwrap();
        assert!(entered.load(Ordering::SeqCst));
        cancelled(&source, 0, 1);
    })
    .await;
}

#[tokio::test]
async fn answer_check_inspection_does_not_retract_an_unreadable_ordered_send() {
    with_fixture(true, async {
        let scenario = scenario(true, true);
        for ordinary in [false, true] {
            let mut queue = pending("unreadable", "unreadable send");
            let Some(Record::QueuedSend(send)) = queue.last_mut() else {
                unreachable!()
            };
            send.receipt = Some(json!({"hooks":{"ops":[],"final":"not an input"}}).into());
            if ordinary {
                queue.extend(pending("valid", "deliver at an ordinary boundary"));
            }
            let mut replies = scenario.steps.clone();
            replies.push(text_step("m3", "answer after the steer"));
            let run = STEER_DURING_REMINDER.scope(
                Default::default(),
                AT_FIRST_SEND.scope(RefCell::new(queue), new_source(&scenario, None, replies)),
            );
            let source = if ordinary {
                run.await
            } else {
                TEST_CANCEL
                    .scope(
                        CancellationToken::new(),
                        APPEND_RACE.scope(
                            RefCell::new(AppendRace::new(Change::CancelBeforeReminder)),
                            run,
                        ),
                    )
                    .await
            };
            // An ordinary boundary durably retracts unreadable queued input and records its
            // admission failure. Looking for a send that could precede a reminder must not.
            let retraction = source.records.iter().find_map(|record| match record {
                Record::Retraction(retraction) if retraction.submission_id == "unreadable" => {
                    Some(retraction)
                }
                _ => None,
            });
            assert_eq!(retraction.is_some(), ordinary);
            if let Some(retraction) = retraction {
                assert!(retraction.failure.is_some());
            }
            if ordinary {
                assert_eq!(reminders(&source.records).count(), 1);
            } else {
                assert!(source.records.iter().any(|record| matches!(record,
                    Record::QueuedSend(send) if send.submission_id == "unreadable"
                )));
                cancelled(&source, 0, 1);
            }
        }
    })
    .await;
}

#[tokio::test]
async fn answer_check_cancel_wins_at_the_failed_reminder_close() {
    with_fixture(true, async {
        let scenario = scenario(true, true);
        let source = TEST_CANCEL
            .scope(
                CancellationToken::new(),
                APPEND_RACE.scope(
                    RefCell::new(AppendRace::new(Change::CancelBeforeClose)),
                    new_source(
                        &scenario,
                        None,
                        vec![scenario.steps[0].clone(), vec![failure("transient")]],
                    ),
                ),
            )
            .await;
        cancelled(&source, 1, 2);
        assert!(!source
            .records
            .iter()
            .any(|record| matches!(record, Record::StepEnd(end) if end.step_id == 2)));
    })
    .await;
}

#[derive(Clone, Copy)]
enum WaitFor {
    Network,
    RetryAfter,
}

struct ModelWait {
    kind: WaitFor,
    after_output: bool,
    entered: Notify,
    release: Notify,
}

pub(crate) fn transport_wait(
    step: StepId,
    runtime: broca_core::provider::StepRuntime,
    mut reply: mpsc::Receiver<NormalizedEvent>,
) -> mpsc::Receiver<NormalizedEvent> {
    if step != StepId(2) {
        return reply;
    }
    let Ok(probe) = MODEL_WAIT.try_with(Arc::clone) else {
        return reply;
    };
    let (tx, rx) = mpsc::channel(16);
    tokio::spawn(async move {
        let may_wait = || {
            runtime
                .before_attempt
                .as_ref()
                .is_none_or(|gate| match probe.kind {
                    WaitFor::Network => gate.allows_network_wait(),
                    WaitFor::RetryAfter => gate.allows_long_retry_wait(),
                })
        };
        if probe.after_output {
            if tx
                .send(text_delta("m2", "started answering"))
                .await
                .is_err()
            {
                return;
            }
            broca_test_support::wait_until(
                "a displayed reply opening the transport wait",
                || async {
                    may_wait()
                        .then_some(())
                        .ok_or_else(|| "the transport gate is still closed".into())
                },
            )
            .await;
        }
        if !may_wait() {
            let _ = tx.send(failure("transient")).await;
            return;
        }
        probe.entered.notify_one();
        probe.release.notified().await;
        while let Some(event) = reply.recv().await {
            if tx.send(event).await.is_err() {
                break;
            }
        }
    });
    rx
}

async fn assert_transport_wait(kind: WaitFor) {
    with_fixture(true, async {
        for after_output in [false, true] {
            let scenario = scenario(true, true);
            let probe = Arc::new(ModelWait { kind, after_output, entered: Notify::new(), release: Notify::new() });
            let run = MODEL_WAIT.scope(probe.clone(), new_source(&scenario, None, scenario.steps.clone()));
            tokio::pin!(run);
            let source = broca_test_support::event_timeout("the reminder's transport wait", async {
                if after_output {
                    tokio::select! {
                        _ = probe.entered.notified() => probe.release.notify_one(),
                        _ = &mut run => panic!("the step ended instead of waiting after output"),
                    }
                    run.await
                } else {
                    tokio::select! {
                        biased;
                        _ = probe.entered.notified() => panic!("the optional reminder waited before any output"),
                        result = &mut run => result,
                    }
                }
            }, || format!("after output: {after_output}")).await.unwrap();
            if after_output { assert_completed(&source) } else { assert_quiet_end(&source) }
            assert_eq!(source.outcome.requests.len(), 2);
        }
    }).await;
}

#[tokio::test]
async fn answer_check_network_wait_opens_only_after_the_reminder_emits_output() {
    assert_transport_wait(WaitFor::Network).await;
}

#[tokio::test]
async fn answer_check_long_retry_wait_opens_only_after_the_reminder_emits_output() {
    assert_transport_wait(WaitFor::RetryAfter).await;
}

#[tokio::test]
async fn answer_check_restarts_as_an_ordinary_step_after_stored_output() {
    with_fixture(true, async {
        let scenario = scenario(true, true);
        let source = ACCOUNT.scope(account_for_reminder(routed("account-a")), new_source(&scenario, None, vec![
            scenario.steps[0].clone(),
            vec![text_delta("m2", "started answering"), attempt(0, 503, "http_error"), failure("transient")],
        ])).await;
        let cut = source.records.iter().position(|record| matches!(record,
            Record::Attempt(attempt) if attempt.step_id == 2 && attempt.first_content_at_ms.is_some()
        )).expect("the first output is durable before the failure is closed") + 1;
        let replay = ACCOUNT.scope(account_for_reminder(routed("account-b")), new_source(
            &scenario, Some(source.cut(cut)), scenario.steps[1..].to_vec(),
        )).await;
        let [retry] = replay.outcome.requests.as_slice() else { panic!("stored output must take the ordinary retry path") };
        assert_eq!(retry.step_context.as_ref().unwrap().account_ref.as_deref(), Some("account-b"));
        assert_completed(&replay);
    }).await;
}
