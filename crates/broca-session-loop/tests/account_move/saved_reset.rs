//! A step at a usage wall waits while routing has a saved reset used, asks again, and goes on,
//! often on the account that refused it. Tokio's clock is paused, so no test waits for real.

use super::*;
use std::time::Duration;

use broca_session_loop::account_move::{refused_in_step, SignInOutcome};

fn ask_again(in_ms: i64) -> Scripted {
    Scripted::AskAgain {
        in_ms,
        refusal: false,
    }
}

/// A run on A whose second step hits A's weekly wall.
fn walled(rest: Vec<(&'static str, Vec<Reply>)>, answers: Vec<Scripted>) -> Case {
    let mut accounts = vec![("A", vec![Reply::Tool, wall()])];
    accounts.extend(rest);
    let mut case = Case::new(accounts, answers);
    case.time_passes = true;
    case
}

/// When each question was asked, counted from the first one.
fn asked_after(ran: &Ran) -> Vec<Duration> {
    let first = ran.asked[0].after;
    ran.asked.iter().map(|asked| asked.after - first).collect()
}

fn seconds(secs: &[u64]) -> Vec<Duration> {
    secs.iter().copied().map(Duration::from_secs).collect()
}

#[tokio::test(start_paused = true)]
async fn the_step_waits_asks_again_and_goes_on_with_its_own_account() {
    let ran = run_case(walled(
        vec![("A", vec![Reply::Answer])],
        vec![ask_again(5_000), ask_again(5_000), offer("A")],
    ))
    .await;
    assert_eq!(ran.reason(), RunFinishReason::Completed);
    assert_eq!(asked_after(&ran), seconds(&[0, 5, 10]));
    let waited: Vec<_> = ran.asked.iter().map(|asked| asked.waited).collect();
    assert_eq!(waited, [0, 1, 2], "each wait makes a new question");
    assert!(ran.asked.iter().all(|asked| !asked.reask));
    // From the first answer on, the step reads as one between two tries.
    let phases: Vec<_> = ran
        .asked
        .iter()
        .map(|asked| asked.phase.as_deref())
        .collect();
    assert_eq!(phases, [None, Some("retrying"), Some("retrying")]);
    // The same step was sent once more, as its next attempt, under routing's new decision.
    assert_eq!(
        ran.attempts(),
        vec![(1, 0, "A".into()), (2, 0, "A".into()), (2, 1, "A".into())]
    );
    assert_eq!(ran.auth_refreezes(), vec![routed("A", "decision-A")]);
    assert!(
        !ran.records
            .iter()
            .any(|(_, record)| matches!(record, Record::Pause(_) | Record::Resumed(_))),
        "the wait writes no record"
    );
}

/// `run.status` reads the run's live progress: during the wait it holds the time of the next
/// question and the reason, and nothing of it once the wait is over, however it ended. (The
/// scripted executor checks the same when the step goes on.)
#[tokio::test(start_paused = true)]
async fn the_live_progress_shows_the_wait_and_only_while_it_lasts() {
    #[derive(Debug, PartialEq)]
    enum End {
        Offer,
        Cancel,
        Stop,
        Bound,
    }
    for end in [End::Offer, End::Cancel, End::Stop, End::Bound] {
        let (rest, answers) = match end {
            End::Offer => (
                vec![("A", vec![Reply::Answer])],
                vec![ask_again(5_000), offer("A")],
            ),
            End::Bound => (vec![], (0..19).map(|_| ask_again(5_000)).collect()),
            End::Cancel | End::Stop => (vec![], vec![ask_again(5_000)]),
        };
        let case = walled(rest, answers);
        let progress = Arc::clone(&case.progress);
        let ends = match end {
            End::Cancel => Some(case.cancel.clone()),
            End::Stop => Some(case.stop.clone()),
            End::Offer | End::Bound => None,
        };
        let during = tokio::spawn({
            let progress = Arc::clone(&progress);
            async move {
                tokio::time::sleep(Duration::from_secs(2)).await;
                let step = progress.lock().unwrap().clone();
                if let Some(ends) = ends {
                    ends.cancel();
                }
                step
            }
        });
        run_case(case).await.finished.unwrap();
        let step = during.await.unwrap().expect("the step is alive");
        assert_eq!((step.step_id, step.attempt), (StepId(2), 1), "{end:?}");
        let awaits = step.retry_awaits.expect("the wait shows");
        assert_eq!(
            (awaits.since_ms, awaits.next_ms),
            (NOW, Some(NOW + 5_000)),
            "{end:?}"
        );
        assert_eq!(
            awaits.reason.map(String::from).as_deref(),
            Some("rate_limited"),
            "{end:?}"
        );
        assert_eq!(*progress.lock().unwrap(), None, "{end:?}");
    }
}

/// A subscriber hears of each wait with the time of the next question, as it hears of a retry,
/// and then that the wait is over.
#[tokio::test(start_paused = true)]
async fn subscribers_hear_when_the_step_asks_again() {
    let (out, mut events) = mpsc::channel(256);
    let mut case = walled(
        vec![("A", vec![Reply::Answer])],
        vec![ask_again(5_000), ask_again(5_000), offer("A")],
    );
    case.out = Some(out);
    assert_eq!(run_case(case).await.reason(), RunFinishReason::Completed);
    let mut waits = Vec::new();
    while let Ok(event) = events.try_recv() {
        if let broca_core::OutputEvent::Display(broca_protocol::DisplayEvent::RunStatus {
            run_id,
            state,
            awaits,
            ..
        }) = event
        {
            assert_eq!((run_id.0.as_str(), state.as_str()), (RUN, "active"));
            waits.push(awaits.map(|awaits| awaits.next_ms.unwrap() - awaits.since_ms));
        }
    }
    assert_eq!(waits, [Some(5_000), Some(10_000), None]);
}

#[tokio::test(start_paused = true)]
async fn the_wait_can_end_with_another_account() {
    let ran = run_case(walled(
        vec![("B", vec![Reply::Answer])],
        vec![ask_again(5_000), offer("B")],
    ))
    .await;
    assert_eq!(ran.reason(), RunFinishReason::Completed);
    assert_eq!(ran.sent_on("B").len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_time_in_the_past_waits_a_second_and_one_far_ahead_fifteen() {
    let ran = run_case(walled(
        vec![("A", vec![Reply::Answer])],
        vec![ask_again(-60_000), ask_again(3_600_000), offer("A")],
    ))
    .await;
    assert_eq!(ran.reason(), RunFinishReason::Completed);
    assert_eq!(asked_after(&ran), seconds(&[0, 1, 16]));
}

/// An answer 90 seconds after the first one means what it means without the wait: a hold ends
/// the run with routing's answer.
#[tokio::test(start_paused = true)]
async fn after_ninety_seconds_the_last_hold_ends_the_run() {
    let ran = run_case(walled(vec![], (0..19).map(|_| ask_again(5_000)).collect())).await;
    assert_eq!(ran.reason(), RunFinishReason::Error);
    let expected: Vec<u64> = (0..19).map(|step| step * 5).collect();
    assert_eq!(asked_after(&ran), seconds(&expected));
    let error = ran.end_error();
    assert_eq!(error["provider_code"], "account_limit_exhausted");
    assert_eq!(
        error["account_continue"]["routing_code"],
        "account_pool_exhausted"
    );
}

/// The refusal for a full place pauses the run once, as it does without the wait.
#[tokio::test(start_paused = true)]
async fn after_ninety_seconds_the_last_refusal_pauses_for_a_full_place() {
    let refusal = || Scripted::AskAgain {
        in_ms: 5_000,
        refusal: true,
    };
    let ran = run_case(walled(vec![], (0..19).map(|_| refusal()).collect())).await;
    assert_eq!(ran.asked.len(), 19);
    assert_eq!(
        ran.finished.as_ref().unwrap().paused,
        Some(broca_protocol::PauseReason::AccountLimit)
    );
}

/// A lost sign-in doesn't wait in the step: its own pause asks again. There the two forms of
/// the answer differ. A hold names the time at which the pause asks again; a refusal names none.
#[tokio::test(start_paused = true)]
async fn at_a_lost_sign_in_the_answer_keeps_its_form() {
    for (refusal, expected) in [
        (
            false,
            SignInOutcome::Hold {
                until_ms: Some(NOW + 5_000),
                answered_at_ms: NOW,
            },
        ),
        (true, SignInOutcome::Refuse),
    ] {
        let mut case = Case::new(
            vec![("A", vec![Reply::Auth])],
            vec![Scripted::AskAgain {
                in_ms: 5_000,
                refusal,
            }],
        );
        case.time_passes = true;
        let ran = run_case(case).await;
        assert_eq!(ran.asked.len(), 1);
        let finished = ran.finished.unwrap();
        assert_eq!(
            finished.paused,
            Some(broca_protocol::PauseReason::AuthRequired)
        );
        assert_eq!(finished.sign_in, Some(expected));
    }
}

/// Every question after a wait may be repeated once when its offer lapsed, also when a question
/// before the wait was.
#[tokio::test(start_paused = true)]
async fn a_lapsed_offer_may_be_asked_about_once_before_and_once_after_a_wait() {
    let lapsed = |account| Scripted::Offer {
        account,
        valid_until_ms: NOW,
        persona: false,
    };
    let ran = run_case(walled(
        vec![("B", vec![]), ("C", vec![]), ("A", vec![Reply::Answer])],
        vec![lapsed("B"), ask_again(5_000), lapsed("C"), offer("A")],
    ))
    .await;
    assert_eq!(ran.reason(), RunFinishReason::Completed);
    let questions: Vec<_> = ran
        .asked
        .iter()
        .map(|asked| (asked.waited, asked.reask))
        .collect();
    assert_eq!(questions, [(0, false), (0, true), (1, false), (1, true)]);
}

/// An offer that lapsed before the move was written is asked about once more after a wait, too.
#[tokio::test(start_paused = true)]
async fn a_lapsed_offer_after_a_wait_is_asked_about_once_more() {
    let lapsed = Scripted::Offer {
        account: "B",
        valid_until_ms: NOW,
        persona: false,
    };
    let ran = run_case(walled(
        vec![("B", vec![]), ("A", vec![Reply::Answer])],
        vec![ask_again(5_000), lapsed, offer("A")],
    ))
    .await;
    assert_eq!(ran.reason(), RunFinishReason::Completed);
    let questions: Vec<_> = ran
        .asked
        .iter()
        .map(|asked| (asked.waited, asked.reask))
        .collect();
    assert_eq!(questions, [(0, false), (1, false), (1, true)]);
}

/// A cancel and a shutdown end the wait at once, not at the time routing named.
#[tokio::test(start_paused = true)]
async fn a_cancel_or_a_stop_ends_the_wait_at_once() {
    for stopped in [false, true] {
        let case = walled(vec![], vec![ask_again(15_000)]);
        let token = if stopped { &case.stop } else { &case.cancel }.clone();
        let began = tokio::time::Instant::now();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(2)).await;
            token.cancel();
        });
        let ran = run_case(case).await;
        assert!(began.elapsed() < Duration::from_secs(3));
        assert_eq!(ran.asked.len(), 1);
        let finished = ran.finished.as_ref().unwrap();
        if stopped {
            assert_eq!(
                finished.paused,
                Some(broca_protocol::PauseReason::Restart),
                "the resume asks for the step again"
            );
        } else {
            assert_eq!(finished.reason, RunFinishReason::Cancelled);
            assert_eq!(finished.paused, None);
        }
        assert!(ran.auth_refreezes().is_empty());
    }
}

/// A run whose step A refused stops for a restart while routing is asked. It resumes on
/// `resume_on`, which refuses the step, too, and routing offers A. How the run ended, and the
/// refusals that its question named.
async fn offered_a_after_a_restart(
    resume_on: &'static str,
) -> (broca_session_loop::Finished, Vec<String>) {
    let backend = MemoryBackend::default();
    let mut session = session(&backend).await;
    let mut parts = MemoryParts::default();
    let sent = Arc::new(Mutex::new(Vec::new()));
    let log: Log = Arc::default();
    let account = |name: &str, replies| {
        Box::new(Account::new(name, replies, &sent, &log)) as Box<dyn Provider>
    };
    let routing = |answers: Vec<Scripted>, providers| Routing {
        answers: Mutex::new(answers.into()),
        providers: Mutex::new(providers),
        asked: Default::default(),
        adopted: Default::default(),
        live: None,
    };
    let stop = tokio_util::sync::CancellationToken::new();
    let provider = account("A", vec![Reply::Tool, wall()]);
    let first_routing = routing(vec![Scripted::StopWhileAsked(stop.clone())], HashMap::new());
    let a = routed("A", "decision-A");
    let mut request = request();
    request.on_restart = Some(broca_protocol::request::OnRestart::Resume);
    let control = broca_core::RunControl {
        cancel: Some(Default::default()),
        auth_selection: Some(a.clone()),
        ..Default::default()
    };
    let now = || NOW;
    let admission = broca_session_loop::admit::admission(
        &mut request,
        &control,
        &provider,
        Writer::operations(&session),
        Some(now()),
    )
    .unwrap();
    let tools = StubToolPlane::new().with_canned_text("read", "fn main() {}");
    let first = seams(
        &provider,
        &tools,
        &now,
        Some(&first_routing),
        &log,
        a,
        Default::default(),
        stop,
    );
    let mut writer = Logging {
        paid_fixture: None,
        session: &mut session,
        log: Arc::clone(&log),
        refuse_moves: false,
        stop_after_batches: None,
    };
    let paused = broca_session_loop::run::run(&mut writer, &mut parts, admission, &first)
        .await
        .unwrap();
    drop(first);
    assert_eq!(paused.paused, Some(broca_protocol::PauseReason::Restart));
    // The attempt's own record says that A refused, though no move followed it.
    assert_eq!(
        refused_in_step(&writer.session.open_log_records().await.unwrap(), RUN, 2),
        [Refusal::usage_limit("A")]
    );

    let resumed = account(resume_on, vec![wall()]);
    let second_routing = routing(
        vec![Scripted::Offer {
            account: "A",
            valid_until_ms: NOW + OFFER_VALID_MS,
            persona: true,
        }],
        HashMap::from([("A".to_owned(), account("A", vec![Reply::Answer]))]),
    );
    let second = seams(
        &resumed,
        &tools,
        &now,
        Some(&second_routing),
        &log,
        routed(resume_on, &format!("decision-{resume_on}")),
        Default::default(),
        Default::default(),
    );
    let finished = broca_session_loop::resume(&mut writer, &parts, &second)
        .await
        .unwrap();
    drop(second);
    let asked = second_routing.asked.lock().unwrap();
    assert_eq!(asked.len(), 1);
    (finished, asked[0].refused.clone())
}

/// The refusals of a step are read from its records after a restart: the one before it counts,
/// so the account doesn't get the step a third time.
#[tokio::test]
async fn a_refusal_before_a_restart_counts_against_the_account() {
    let (finished, refused) = offered_a_after_a_restart("A").await;
    assert_eq!(refused, ["A", "A"]);
    assert_eq!(finished.reason, RunFinishReason::Error);

    // With another account's refusal in between, A has refused only once and is taken.
    let (finished, refused) = offered_a_after_a_restart("B").await;
    assert_eq!(refused, ["A", "B"]);
    assert_eq!(finished.reason, RunFinishReason::Completed);
}

/// What the records say about a step's refusals. A 429 that the transport retried at once is an
/// overload, not a refusal; an account the run left without a usage limit needed sign-in.
#[tokio::test]
async fn the_records_tell_usage_limits_from_retries_and_lost_sign_ins() {
    let ran = run_case(Case::new(
        vec![("A", vec![Reply::Tool, wall()]), ("B", vec![Reply::Answer])],
        vec![offer("B")],
    ))
    .await;
    assert_eq!(
        refused_in_step(&ran.records, RUN, 2),
        [Refusal::usage_limit("A")]
    );
    assert_eq!(refused_in_step(&ran.records, RUN, 1), []);
    assert_eq!(refused_in_step(&ran.records, "another-run", 2), []);

    let moved = ran
        .records
        .iter()
        .position(|(_, record)| matches!(record, Record::AuthRefrozen(_)))
        .unwrap();
    // The same failure followed by the step's next attempt.
    let mut retried = ran.records.clone();
    retried.remove(moved);
    assert_eq!(refused_in_step(&retried, RUN, 2), []);
    // The same move without a failed attempt before it.
    let mut signed_out = ran.records.clone();
    assert!(matches!(signed_out.remove(moved - 1).1, Record::Attempt(_)));
    assert_eq!(
        refused_in_step(&signed_out, RUN, 2),
        [Refusal::signed_out("A")]
    );
}

/// Changes the attempt that A refused in step 2.
fn with_refused_attempt(
    records: &[(u64, Record)],
    change: impl Fn(&mut broca_session_store::record::Attempt),
) -> Vec<(u64, Record)> {
    let mut records = records.to_vec();
    let refused = records
        .iter_mut()
        .find_map(|(_, record)| match record {
            Record::Attempt(attempt) if attempt.step_id == 2 => Some(attempt),
            _ => None,
        })
        .unwrap();
    assert_eq!(refused.http_status, Some(429));
    change(refused);
    records
}

/// Of the failures a step stopped at, only a 429 and one without a status (a refusal sent over
/// a WebSocket has none) are read as a usage limit. After any other, a run that paused has no
/// refusal, and one that changed its account left it for another reason.
#[tokio::test]
async fn only_a_429_or_a_failure_without_a_status_reads_as_a_usage_limit() {
    let mut case = Case::new(vec![("A", vec![Reply::Tool, wall()])], vec![]);
    case.answers = vec![Scripted::StopWhileAsked(case.stop.clone())];
    let paused = run_case(case).await.records;
    assert!(paused
        .iter()
        .any(|(_, record)| matches!(record, Record::Pause(_))));
    let moved = run_case(Case::new(
        vec![("A", vec![Reply::Tool, wall()]), ("B", vec![Reply::Answer])],
        vec![offer("B")],
    ))
    .await
    .records;
    for (status, limit) in [
        (Some(429), true),
        (None, true),
        (Some(500), false),
        (Some(529), false),
        (Some(401), false),
    ] {
        let read = |records| {
            refused_in_step(
                &with_refused_attempt(records, |attempt| attempt.http_status = status),
                RUN,
                2,
            )
        };
        let (after_pause, after_move) = if limit {
            (vec![Refusal::usage_limit("A")], Refusal::usage_limit("A"))
        } else {
            (vec![], Refusal::signed_out("A"))
        };
        assert_eq!(read(&paused), after_pause, "{status:?}");
        assert_eq!(read(&moved), [after_move], "{status:?}");
    }
}

/// An attempt whose own record names the account's limit is a refusal, also when the step's
/// next attempt followed it and whatever its status.
#[tokio::test]
async fn an_attempt_that_names_the_limit_counts_though_the_step_went_on() {
    let ran = run_case(walled(vec![("A", vec![Reply::Answer])], vec![offer("A")])).await;
    // As if the transport had sent the step again on its own.
    let mut went_on = ran.records.clone();
    went_on.retain(|(_, record)| !matches!(record, Record::AuthRefrozen(_)));
    assert_eq!(refused_in_step(&went_on, RUN, 2), []);
    for status in [Some(429), Some(403)] {
        let named = with_refused_attempt(&went_on, |attempt| {
            attempt.http_status = status;
            attempt.billing = Some(json!({"account_limit_disposition": "account"}).into());
        });
        assert_eq!(
            refused_in_step(&named, RUN, 2),
            [Refusal::usage_limit("A")],
            "{status:?}"
        );
    }
}

/// An account that needed sign-in in this step isn't taken at a later usage limit, not even
/// once.
#[tokio::test]
async fn an_account_that_lost_its_sign_in_is_never_taken_again() {
    let refusals = [Refusal::signed_out("A"), Refusal::usage_limit("B")];
    let selection = routed("B", "decision-B");
    let config: broca_records::record::RunConfig = serde_json::from_value(json!({
        "model": {"provider_module_id": "stub", "model_id": "m"},
        "tools": [],
        "tool_choice": broca_protocol::request::ToolChoice::default(),
        "generation": {},
        "response_format": broca_protocol::request::ResponseFormat::default(),
        "context_epoch": 0,
        "renderer_version": 1,
        "frozen_render_config": {},
    }))
    .unwrap();
    let excludes = |window: &str, account: &str| {
        Wall {
            run_id: RUN,
            step_id: 2,
            selection: &selection,
            predecessor: "decision-B",
            credential_id: "cred-B",
            account: "B",
            limit_window: window,
            resets_at_ms: None,
            retry_after_s: None,
            observed_at_ms: NOW,
            attempt_seq: 7,
            refusals: &refusals,
            renderer_version: 1,
            render_config: &Value::Null,
            run_config: &config,
            routed_limits: false,
            head_turn: false,
            reask: false,
            waited: 0,
        }
        .excludes(|refused| refused == account)
    };
    assert!(excludes("seven_day", "A"));
    assert!(!excludes("seven_day", "B"));
    assert!(!excludes("seven_day", "C"));
    // At a lost sign-in one refusal of any kind is enough, as before.
    assert!(excludes("signed_out", "A"));
    assert!(excludes("signed_out", "B"));
    assert!(!excludes("signed_out", "C"));
}
