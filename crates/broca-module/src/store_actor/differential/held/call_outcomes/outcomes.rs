//! Every way a call can end, its literal outcome, size and reason for having no answer, on the
//! live event and both reads.

use super::*;
use broca_protocol::provider::ToolArgsTrailingGarbage;
use broca_session_store::record::{CallOutcome, Record};

/// A step whose reply hit its output limit while it wrote the arguments of the call `cut`.
fn cut_short(mut step: Vec<NormalizedEvent>, cut: &str) -> Vec<NormalizedEvent> {
    let Some(NormalizedEvent::Control(ProviderControl::Finished { finish_reason, .. })) =
        step.last_mut()
    else {
        panic!("a step ends with its finish");
    };
    *finish_reason = FinishReason::Length;
    step.insert(
        0,
        NormalizedEvent::Control(ProviderControl::ToolArgsTrailingGarbage {
            cut: ToolArgsTrailingGarbage {
                tool_call_id: ToolCallId(cut.into()),
                tool_name: "read".into(),
                json_bytes: 0,
                whitespace_bytes: 0,
                omitted_tool_calls: 0,
            },
        }),
    );
    step
}

/// The results `prompt` shows the model for the calls `ids`.
fn model_results(side: &Side, ids: &[&str]) -> Vec<Value> {
    let requests = side.executor.provider.inner.calls();
    let results: Vec<_> = requests
        .last()
        .unwrap()
        .prompt
        .iter()
        .flat_map(|message| &message.content)
        .filter_map(|block| match block {
            ContentBlock::ToolResult(result) => Some(result),
            _ => None,
        })
        .collect();
    ids.iter()
        .map(|id| {
            let result = results
                .iter()
                .find(|result| result.tool_call_id.0 == *id)
                .expect("the model is shown the call's result");
            serde_json::to_value(result).unwrap()
        })
        .collect()
}

/// One step makes a call for each way a call can end while its run goes on. Each end is told, by
/// the live event and by both reads, while one more call of the step still runs, and reads the
/// same once the step's batch has closed, the session is opened again, and it is sealed.
#[tokio::test]
async fn each_way_a_call_ends_is_told_alike_live_and_saved() {
    let mut kept = "x".repeat(60_000);
    let cut = cortexkit_role_llm_runner::tool_result_limit::cut_refusal(&mut kept).unwrap();
    let failed = "bad input";
    let side = Side::scripted(
        Cipher::XChaCha20Poly1305,
        Script::new(
            &[
                ("slow", Answer::Text("done slowly")),
                ("answered", Answer::Text("Aé中")),
                ("clipped", Answer::Cut(kept, cut)),
                ("images", Answer::Images),
                (
                    "detailed",
                    Answer::Error(ToolOutput::Error {
                        message: failed.into(),
                        module: Some("tools".into()),
                        code: Some("invalid_request".into()),
                        detail: Some("a second line with details".into()),
                        nothing_sent: None,
                        retry: None,
                    }),
                ),
                ("failed", Answer::Error(ToolOutput::error(failed))),
                (
                    "unsent",
                    Answer::Error(ToolOutput::Error {
                        message: failed.into(),
                        module: None,
                        code: None,
                        detail: None,
                        nothing_sent: Some(true),
                        retry: None,
                    }),
                ),
                ("denied", Answer::Denied("not today")),
                ("lost", Answer::Lost),
            ],
            &["slow"],
        ),
        vec![
            cut_short(
                calls_step(&[
                    ("slow", "read"),
                    ("answered", "read"),
                    ("clipped", "read"),
                    ("images", "read"),
                    ("detailed", "read"),
                    ("failed", "read"),
                    ("unsent", "read"),
                    ("denied", "read"),
                    ("lost", "read"),
                    ("forbidden", "forbidden"),
                    ("vetoed", "vetoed"),
                    ("hook_down", "hook_down"),
                    ("missing", "not_offered"),
                    ("partial", "read"),
                ]),
                "partial",
            ),
            super::super::super::super::tests::text_step("last", "done"),
        ],
    )
    .await;
    let mut live = Live::of(&side).await;
    side.send_planned(false).await;
    live.ends(13).await;
    let ends = [
        ended("answered", 0, "ok", 6, None),
        // 51,200 bytes kept, a line break, and the 70 bytes of the note on what was left out.
        ended("clipped", 0, "ok", 51_271, None),
        ended("images", 0, "ok", 7_184, None),
        ended("detailed", 0, "error", 9, None),
        ended("failed", 0, "error", 9, None),
        ended("unsent", 0, "error", 9, Some("not_executed")),
        ended("denied", 0, "denied", 9, Some("denied")),
        ended("lost", 0, "interrupted", 135, Some("interrupted")),
        ended("forbidden", 0, "denied", 11, Some("denied")),
        ended("vetoed", 0, "denied", 12, Some("denied")),
        ended("hook_down", 0, "error", 54, Some("not_executed")),
        ended("missing", 0, "error", 59, Some("not_executed")),
        ended("partial", 0, "error", 178, None),
    ];
    let mut calls = vec![running("slow")];
    calls.extend(ends.iter().cloned());
    let shown = side.shows("one call still runs", &calls, false).await;
    // The step's ends are told in the order they were stored, which isn't the step's order.
    let mut told = live.ends.clone();
    told.sort_by_key(|end| ends.iter().position(|seen| seen.id == end.tool_call_id));
    live.ends = told;
    live.told(&ends, &shown);

    side.script().at(30);
    side.script().let_answer("slow");
    live.run_end().await;
    let slow = ended("slow", 30, "ok", 11, None);
    calls[0] = slow.clone();
    assert_eq!(
        side.shows("the run ended", &calls, true).await.keys,
        shown.keys
    );
    let mut told = ends.to_vec();
    told.push(slow);
    live.told(&told, &shown);

    // Display limits clip what a row shows of a result, never the size it had.
    let limited = side
        .display(json!({"arguments_bytes": 8, "result_bytes": 8, "error_result_bytes": 8}))
        .await;
    let part = |page: &Value, kind: &str| {
        let parts = page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|message| message["row"]["parts"].as_array().unwrap())
            .filter(|part| part["type"] == kind && part["tool_call_id"] == "clipped")
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(parts.len(), 1, "{kind}");
        parts.into_iter().next().unwrap()
    };
    assert_eq!(part(&limited, "tool_result")["content"], "xxxxxxxx");
    assert_eq!(part(&limited, "tool_call")["output_bytes"], 51_271);

    // A hook that refuses a call, or can't be asked, tells the model what it always did.
    assert_eq!(
        model_results(&side, &["vetoed", "hook_down"]),
        [
            json!({
                "tool_call_id": "vetoed", "is_error": true,
                "output": {"kind": "error", "message": "hook refuses"},
            }),
            json!({
                "tool_call_id": "hook_down", "is_error": true,
                "output": {
                    "kind": "error",
                    "message": "pre_tool_unavailable: hooks; the tool was not executed",
                },
            }),
        ]
    );
    side.keeps_after_reopen_and_seal(Some(live), &calls).await;
    older_hook_records_are_told_as_before(&side).await;
    assert!(side.registry.stop_and_seal().await);
}

/// Makes `records`, a session with one tool step, what an older build would have stored of it:
/// no call's end tells its outcome or size or marks the session as changed, and the closed step's
/// facts are worked out from what is left. Returns the message that made the calls.
pub(super) fn without_ends(records: &mut [(u64, Record)]) -> Arc<broca_protocol::Message> {
    use broca_session_loop::entries::{turn_facts, CallEvent, Terminal};
    let mut assistant = None;
    let mut reply = None;
    let mut events = Vec::new();
    for (seq, record) in records {
        match record {
            Record::Assistant(answer) if assistant.is_none() => {
                assistant = Some(answer.message.clone());
            }
            Record::ToolIntent(intent) => {
                events.push(CallEvent::Intent(Box::new(intent.clone()), Some(*seq)));
            }
            Record::ToolReply(answer) => reply = Some(answer.clone()),
            Record::ToolOutcome(outcome) => {
                outcome.display_fact = None;
                outcome.activity_watermark_ms = None;
                let reply = reply.take().expect("a reply comes before its outcome");
                events.push(CallEvent::Terminal(Terminal::of(&reply, outcome, *seq)));
            }
            Record::TurnFacts(facts) => {
                *facts = turn_facts(facts.ordinal, assistant.as_ref().unwrap(), &events).into();
            }
            _ => {}
        }
    }
    assistant.expect("a step made the calls")
}

/// The records an older build stored for `side`'s run, which are these without the ends they
/// tell of, still replay and read as that build told them: a hook's refusal was an error like
/// any other, with nothing on a read about why.
async fn older_hook_records_are_told_as_before(side: &Side) {
    let stored = side.stored().await;
    let mut records = stored.records_from(0).await.unwrap();
    let assistant = without_ends(&mut records);
    let mut control = crate::store_control::StoreControl::default();
    let mut told = HashMap::new();
    for (at, (seq, record)) in records.iter().enumerate() {
        let next = records.get(at + 1).map(|(_, record)| record);
        for unit in control.project(*seq, record, next).unwrap() {
            if let Some(LiveEvent::ToolFinished(end)) = unit.event {
                told.insert(
                    end.tool_call_id.clone(),
                    (end.outcome.clone(), end.output_bytes, end.finished_at),
                );
            }
        }
    }
    let turn = records
        .iter()
        .rev()
        .find_map(|(_, record)| match record {
            Record::TurnFacts(facts) => Some(facts),
            _ => None,
        })
        .unwrap();
    let times = serde_json::to_value(crate::store_read::turn_times(&assistant, turn)).unwrap();
    for (id, bytes) in [("vetoed", 12), ("hook_down", 54)] {
        assert_eq!(told[id], ("error".to_owned(), bytes, Some(T)));
        let time = times
            .as_array()
            .unwrap()
            .iter()
            .find(|time| time["tool_call_id"] == id)
            .unwrap();
        assert_eq!(time["finished_at"], T, "{time}");
        for absent in ["outcome", "output_bytes", "unanswered"] {
            assert!(time.get(absent).is_none(), "{absent}: {time}");
        }
    }
}

/// The run loop records no policy block of its own today, so this one is stored through the loop's
/// writer in a copy of a session whose call is still open. It is `denied`, as a refused approval
/// is.
#[tokio::test]
async fn a_policy_block_is_denied() {
    use broca_records::record::NoDispatchReason;
    use broca_session_loop::writer::Writer as _;
    use broca_session_store::codec::Digest;
    use broca_session_store::record::{BatchEnd, ToolOutcome, ToolReply};

    let side = Side::scripted(
        Cipher::None,
        Script::new(&[("blocked", Answer::Text("never seen"))], &["blocked"]),
        vec![calls_step(&[("blocked", "read")])],
    )
    .await;
    side.send_planned(false).await;
    side.script().all_sent(&["blocked"]).await;
    let next = side.restarted_with_steps(Vec::new()).await;
    let runtime = next.registry.store_runtime().unwrap();
    let class = runtime.class_of(&next.key).unwrap().unwrap();
    let parts = runtime.parts_for(class, next.cipher).clone();
    let mut session = next.stored().await;
    let facts = broca_session_loop::run::open_run_facts(&session, &parts)
        .await
        .unwrap();
    let id = ToolCallId("blocked".into());
    let reason = NoDispatchReason::PolicyBlocked {
        detail: "blocked by policy".into(),
    };
    let result = broca_core::tool_results::no_dispatch_result(&id, &reason);
    let batch_id = session
        .operations
        .run
        .as_ref()
        .and_then(|run| run.open_batch.as_ref())
        .expect("the batch is open")
        .batch_id
        .clone();
    facts
        .placed(&mut session)
        .append(
            &[
                Record::ToolReply(ToolReply {
                    run_id: "r1".into(),
                    batch_id: Some(batch_id.clone()),
                    result,
                    finished_at_ms: Some(T + 40),
                    tags_v1: None,
                    media: Vec::new(),
                }),
                Record::ToolOutcome(ToolOutcome {
                    run_id: "r1".into(),
                    batch_id: batch_id.clone(),
                    tool_call_id: id,
                    outcome: CallOutcome::NotDispatched,
                    result_digest: Digest([0; 32]),
                    is_error: true,
                    reason: None,
                    finished_at_ms: Some(T + 40),
                    detail: Some(serde_json::to_value(&reason).unwrap().into()),
                    hooks: None,
                    call_key: None,
                    yielded_by: None,
                    unsent_intent_key: None,
                    display_fact: None,
                    activity_watermark_ms: None,
                }),
                Record::BatchEnd(BatchEnd {
                    run_id: "r1".into(),
                    batch_id,
                }),
            ],
            true,
        )
        .await
        .unwrap();
    session.close().await.unwrap();

    let calls = [ended("blocked", 40, "denied", 17, Some("denied"))];
    let mut live = Live::of(&next).await;
    live.ends(1).await;
    let shown = next.shows("the block is stored", &calls, true).await;
    live.told(&calls, &shown);
    next.idle().await;
    next.keeps_after_reopen_and_seal(Some(live), &calls).await;
    assert!(next.registry.stop_and_seal().await);
}

/// A cancel asked for while calls run makes `cancelled` of the call it cuts off, which no answer
/// can still come for. A call that answers after it was asked for is `ok`, and one whose answer
/// was lost is still `interrupted`. When the run then ends, cancelled, the calls it abandoned say
/// so as why they have no answer, and nothing else about them changes.
#[tokio::test]
async fn a_cancel_names_only_the_calls_it_cut_off() {
    let side = Side::scripted(
        Cipher::None,
        Script::new(
            &[
                ("held", Answer::Held),
                ("answers", Answer::Text("in time")),
                ("lost", Answer::Lost),
            ],
            &["answers", "lost"],
        ),
        vec![calls_step(&[
            ("held", "read"),
            ("answers", "read"),
            ("lost", "read"),
        ])],
    )
    .await;
    let mut live = Live::of(&side).await;
    side.send_planned(false).await;
    let script = side.script();
    script.all_sent(&["held", "answers", "lost"]).await;
    broca_test_support::wait_until("the provider holds a call", || async {
        match side.status().await["held_calls"].as_array() {
            Some(held) if held.len() == 1 => Ok(()),
            held => Err(format!("{held:?}")),
        }
    })
    .await;
    script.at(10);
    side.cancel().await;
    live.ends(1).await;
    let mut held = ended("held", 10, "cancelled", 79, Some("interrupted"));
    side.shows(
        "the cancel closed the held call",
        &[held.clone(), running("answers"), running("lost")],
        false,
    )
    .await;

    script.at(20);
    script.let_answer("answers");
    live.ends(2).await;
    let answers = ended("answers", 20, "ok", 7, None);
    side.shows(
        "one answer came after the cancel",
        &[held.clone(), answers.clone(), running("lost")],
        false,
    )
    .await;

    script.at(30);
    script.let_answer("lost");
    live.run_end().await;
    let mut lost = ended("lost", 30, "interrupted", 135, Some("interrupted"));
    held.unanswered = Some("cancelled".into());
    lost.unanswered = Some("cancelled".into());
    let calls = [held, answers, lost];
    let shown = side.shows("the run ended cancelled", &calls, true).await;
    live.told(&calls, &shown);
    side.keeps_after_reopen_and_seal(Some(live), &calls).await;
    assert!(side.registry.stop_and_seal().await);
}

/// A call never sent because its run stopped waiting for a sign-in is `interrupted`, and stays
/// so when the run is cancelled afterwards, though both happen in the same millisecond: the
/// order they were stored in decides. The cancelled run then restates only why the call has no
/// answer.
#[tokio::test]
async fn a_cancel_after_an_interruption_in_the_same_millisecond_leaves_its_outcome() {
    let side = Side::scripted(
        Cipher::None,
        Script::new(
            &[("held", Answer::Held), ("queued", Answer::Text("unused"))],
            &[],
        ),
        vec![calls_step(&[("held", "read"), ("queued", "read")])],
    )
    .await;
    let mut live = Live::of(&side).await;
    side.send_planned(true).await;
    side.idle().await;
    side.shows(
        "the provider holds the first call",
        &[running("held"), running("queued")],
        false,
    )
    .await;

    side.script().at(50);
    side.executor.sign_in_fixture.store(true, Ordering::SeqCst);
    side.executor.signed_out.store(true, Ordering::SeqCst);
    let status = side.status().await;
    let key = status["held_calls"][0]["call_key"].as_str().unwrap();
    let synced = side.executor.slots.deposit(
        &side.key,
        &ToolCallId("held".into()),
        key,
        ToolResult {
            tool_call_id: ToolCallId("held".into()),
            output: ToolOutput::Text {
                text: "late".into(),
            },
            cut: None,
            provider_error_code: None,
            refused: false,
            is_error: false,
        },
    );
    side.registry
        .resume_for_late_result(&side.key)
        .await
        .unwrap();
    broca_test_support::wait_for("the late result is stored", synced, String::new)
        .await
        .unwrap();
    side.idle().await;
    assert_eq!(side.status().await["state"], "paused");
    let held = ended("held", 50, "ok", 4, None);
    let mut queued = ended("queued", 50, "interrupted", 69, Some("interrupted"));
    side.shows(
        "the run waits for a sign-in",
        &[held.clone(), queued.clone()],
        true,
    )
    .await;

    side.cancel().await;
    live.run_end().await;
    queued.unanswered = Some("cancelled".into());
    let calls = [held, queued];
    let shown = side.shows("the run was cancelled", &calls, true).await;
    live.told(&calls, &shown);
    side.keeps_after_reopen_and_seal(Some(live), &calls).await;
    assert!(side.registry.stop_and_seal().await);
}

/// A runner that stops while a hook is still asked about a call sends none of the step's calls.
/// They are `interrupted`: nobody cancelled the run.
#[tokio::test]
async fn calls_a_stopping_runner_never_sent_are_interrupted() {
    let side = Side::scripted(
        Cipher::None,
        Script::new(&[], &[]),
        vec![calls_step(&[("first", "cut_in_hook"), ("second", "read")])],
    )
    .await;
    let mut live = Live::of(&side).await;
    side.send_planned(false).await;
    broca_test_support::wait_for(
        "the hook is asked",
        side.script().in_hook.notified(),
        String::new,
    )
    .await;
    side.script().at(70);
    side.registry.begin_stop();
    live.run_end().await;
    let calls = [
        ended("first", 70, "interrupted", 69, Some("interrupted")),
        ended("second", 70, "interrupted", 69, Some("interrupted")),
    ];
    assert!(side.script().sent.lock().unwrap().is_empty());
    assert!(side.registry.stop_and_seal().await);
    let cold = side.restarted_with_steps(Vec::new()).await;
    let shown = cold.shows("the runner stopped", &calls, true).await;
    live.told(&calls, &shown);
    cold.keeps_after_reopen_and_seal(None, &calls).await;
    assert!(cold.registry.stop_and_seal().await);
}

/// A process that dies while a step's batch is open leaves one call answered and one running.
/// The next one closes only the running call, at the time it closes it. The answered call keeps
/// its end, though its batch had not closed.
#[tokio::test]
async fn a_restart_before_the_batch_closes_ends_only_the_open_call() {
    let side = Side::scripted(
        Cipher::XChaCha20Poly1305,
        Script::new(
            &[
                ("slow", Answer::Text("never seen")),
                ("fast", Answer::Text("quick")),
            ],
            &["slow"],
        ),
        vec![calls_step(&[("slow", "read"), ("fast", "read")])],
    )
    .await;
    let mut live = Live::of(&side).await;
    side.script().at(10);
    side.send_planned(false).await;
    side.script().all_sent(&["slow", "fast"]).await;
    live.ends(1).await;
    let fast = ended("fast", 10, "ok", 5, None);
    side.shows("before the crash", &[running("slow"), fast.clone()], false)
        .await;

    // The copy is what the crash leaves; the slow call never answers it.
    let next = side.restarted_with_steps(Vec::new()).await;
    next.script().at(90);
    let mut replayed = Live::of(&next).await;
    next.idle().await;
    let slow = ended("slow", 90, "interrupted", 150, Some("interrupted"));
    replayed.ends(2).await;
    let shown = next
        .shows("reopened", &[slow.clone(), fast.clone()], true)
        .await;
    replayed.told(&[fast.clone(), slow.clone()], &shown);
    let outcomes: Vec<_> = next
        .registry
        .store_runtime()
        .unwrap()
        .current_view(&next.key)
        .await
        .unwrap()
        .unwrap()
        .records_from(0)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::ToolOutcome(outcome) => Some((outcome.tool_call_id.0, outcome.outcome)),
            _ => None,
        })
        .collect();
    assert_eq!(
        outcomes,
        [
            ("fast".to_owned(), CallOutcome::Completed),
            ("slow".to_owned(), CallOutcome::Unknown),
        ]
    );
    next.keeps_after_reopen_and_seal(Some(replayed), &[slow, fast])
        .await;
    assert!(next.registry.stop_and_seal().await);
}
