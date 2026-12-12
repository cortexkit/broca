use super::*;

tokio::task_local! {
    pub(super) static CURRENT_REPETITION_RULES: ();
    pub(super) static CYCLE_REPETITION_RULES: ();
    pub(super) static CONSECUTIVE_REPETITION_RULES: ();
}

fn tool_step(n: usize, name: &str, reason: FinishReason) -> Vec<NormalizedEvent> {
    // The property is canonical input, not correlation ID or incoming object key order.
    let args = if n.is_multiple_of(2) {
        r#"{"a":1,"z":2}"#
    } else {
        r#"{"z":2,"a":1}"#
    };
    answer(
        &format!("a{n}"),
        vec![call(
            &format!("c{n}"),
            name,
            serde_json::from_str(args).unwrap(),
        )],
        reason,
    )
}

fn scenario(name: &str, steps: Vec<Vec<NormalizedEvent>>) -> Scenario {
    Scenario {
        input: vec![user("Run the scripted tool")],
        manifest: None,
        tools: vec![tool(name, ExecutionMode::Parallel)],
        stop_when: Vec::new(),
        steps,
    }
}

fn repeat(name: &str, count: usize) -> Scenario {
    let mut steps: Vec<_> = (1..=count)
        .map(|n| tool_step(n, name, FinishReason::ToolCalls))
        .collect();
    steps.push(text_step("last", "done"));
    scenario(name, steps)
}

fn assert_error(outcome: &Outcome, code: &str) {
    assert_eq!(run_end_reason(outcome), "error");
    let end = named(outcome, "RunEnd")[0];
    assert_eq!(end["error"]["provider_code"], code);
    assert_eq!(end["error"]["class"], "permanent");
}

#[tokio::test]
async fn three_length_cuts_end_the_run_and_only_the_first_two_get_cut_results() {
    let cut = |n| {
        cut_call(
            tool_step(n, "json", FinishReason::Length),
            &format!("c{n}"),
            "json",
        )
    };
    let scenario = scenario(
        "json",
        vec![
            cut(1),
            cut(2),
            cut(3),
            text_step("last", "must not be requested"),
        ],
    );
    let source = new_source(&scenario, None, scenario.steps.clone()).await;
    let outcome = &source.outcome;
    assert_error(outcome, "output_limit");
    assert_eq!(outcome.requests.len(), 3);
    assert_eq!(
        call_outcomes(outcome),
        [
            "c1:NotDispatched:arguments_incomplete",
            "c2:NotDispatched:arguments_incomplete",
            "c3:Interrupted:",
        ]
    );
    assert!(named(outcome, "ToolIntent").is_empty());
    assert!(serde_json::to_string(&outcome.requests[1]).unwrap().contains(
        "Tool call `json` was not run: the reply hit the output limit before its arguments were complete. Re-issue it with complete arguments, and split large payloads into smaller calls."
    ));
    let kept = source
        .records
        .iter()
        .position(|record| matches!(record, Record::StepEnd(end) if end.step_id == 3))
        .unwrap()
        + 1;
    let resumed = new_from(
        &scenario,
        Some(source.cut(kept)),
        scenario.steps[3..].to_vec(),
    )
    .await;
    assert_error(&resumed, "output_limit");
    assert!(resumed.requests.is_empty());
    assert_eq!(call_outcomes(&resumed), ["c3:Interrupted:"]);
}

#[tokio::test]
async fn a_length_cut_settles_only_the_incomplete_call_and_then_continues() {
    let step = cut_call(
        answer(
            "a1",
            vec![
                call("bad", "json", json!({})),
                call("good", "json", json!({"a": 1})),
            ],
            FinishReason::Length,
        ),
        "bad",
        "json",
    );
    let stem = scenario("json", vec![step, text_step("last", "done")]);
    let outcome = new_loop(&stem).await;
    assert_eq!(run_end_reason(&outcome), "completed");
    assert_eq!(
        call_outcomes(&outcome),
        ["bad:NotDispatched:arguments_incomplete", "good:Completed:"]
    );
    let intents = named(&outcome, "ToolIntent");
    assert_eq!(intents.len(), 1);
    assert_eq!(intents[0]["tool_call_id"], "good");
}

#[tokio::test]
async fn the_third_identical_call_adds_one_model_facing_note() {
    let outcome = CURRENT_REPETITION_RULES
        .scope((), new_loop(&repeat("json", 3)))
        .await;
    let note = "You called `json` with the same arguments 3 times in a row. Repeating it is unlikely to help. Change your approach: use different arguments or another tool, or answer with what you have.";
    assert!(!serde_json::to_string(&outcome.requests[2])
        .unwrap()
        .contains(note));
    assert_eq!(
        serde_json::to_string(&outcome.requests[3])
            .unwrap()
            .matches(note)
            .count(),
        1
    );
    assert!(!serde_json::to_string(&outcome.records)
        .unwrap()
        .contains(note));
    assert_eq!(
        outcome.requests[3].render_episodes[0].frozen_config["repetition_rules"],
        json!(3)
    );
}

#[tokio::test]
async fn a_new_run_keeps_old_repetition_guidance_in_its_prefix() {
    let mut scenario = repeat("read", 3);
    scenario.steps.extend(repeat("read", 3).steps);
    for layout in LAYOUTS {
        let outcome = LAYOUT
            .scope(
                layout,
                CURRENT_REPETITION_RULES.scope(
                    (),
                    Box::pin(drive_runs(
                        scenario.clone(),
                        &[("old", vec![user("first")]), ("new", vec![user("second")])],
                        |run_id, admission| {
                            let config = Arc::make_mut(&mut admission.render_config)
                                .as_object_mut()
                                .unwrap();
                            config.insert("repetition_after_input".into(), json!(true));
                            if run_id == "old" {
                                config.remove("repetition_rules");
                            }
                        },
                    )),
                ),
            )
            .await;
        assert_eq!(outcome.requests.len(), 8);

        const OLD: &str = "read returned exactly the same result 3 times. The information is already available above; use it or change the query rather than asking again.";
        const NEW: &str = "You called `read` with the same arguments 3 times in a row.";
        let old_request = &outcome.requests[3];
        let first_new_request = &outcome.requests[4];
        let last_new_request = &outcome.requests[7];
        for request in [old_request, first_new_request, last_new_request] {
            let prefix = &request.prompt[..old_request.prompt.len()];
            assert_eq!(prefix, old_request.prompt.as_slice());
            let text = serde_json::to_string(prefix).unwrap();
            assert!(text.contains(OLD), "legacy guidance missing: {text}");
            assert!(!text.contains(NEW));
        }
        assert!(
            serde_json::to_string(&last_new_request.prompt[old_request.prompt.len()..])
                .unwrap()
                .contains(NEW)
        );
    }
}

#[tokio::test]
async fn the_twentieth_identical_call_and_result_is_not_dispatched() {
    let outcome = new_loop(&repeat("json", 20)).await;
    assert_error(&outcome, "tool_loop");
    assert_eq!(outcome.requests.len(), 20);
    assert_eq!(named(&outcome, "ToolIntent").len(), 19);
    assert_eq!(call_outcomes(&outcome).last().unwrap(), "c20:Interrupted:");
}

#[tokio::test]
async fn a_poll_with_changing_results_can_pass_twenty_identical_calls() {
    let outcome = CURRENT_REPETITION_RULES
        .scope((), new_loop(&repeat("loop_test_poll", 22)))
        .await;
    assert_eq!(run_end_reason(&outcome), "completed");
    assert_eq!(named(&outcome, "ToolIntent").len(), 22);
    assert_eq!(outcome.requests.len(), 23);
    assert!(serde_json::to_string(&outcome.requests[3])
        .unwrap()
        .contains("the same arguments 3 times in a row"));
}

#[tokio::test]
async fn resume_mid_loop_preserves_requests_and_stops_at_the_same_call() {
    let scenario = repeat("json", 20);
    let source = CURRENT_REPETITION_RULES
        .scope((), new_source(&scenario, None, scenario.steps.clone()))
        .await;
    let kept = source
        .records
        .iter()
        .position(
            |record| matches!(record, Record::BatchEnd(end) if end.batch_id.ends_with("-b10")),
        )
        .unwrap()
        + 1;
    let resumed = new_from(
        &scenario,
        Some(source.cut(kept)),
        scenario.steps[10..].to_vec(),
    )
    .await;
    assert_error(&resumed, "tool_loop");
    assert_eq!(named(&resumed, "ToolIntent").len(), 9);
    assert_eq!(
        serde_json::to_vec(&resumed.requests).unwrap(),
        serde_json::to_vec(&source.outcome.requests[10..]).unwrap()
    );
}

fn cycle(name: &str, period: usize, batches: &[usize]) -> Scenario {
    let mut next = 0;
    let mut steps = Vec::new();
    for (batch, size) in batches.iter().enumerate() {
        let calls = (0..*size)
            .map(|_| {
                let n = next;
                next += 1;
                call(&format!("c{}", n + 1), name, json!({"slot": n % period}))
            })
            .collect();
        steps.push(answer(&format!("a{batch}"), calls, FinishReason::ToolCalls));
    }
    steps.push(text_step("last", "done"));
    scenario(name, steps)
}

const FIVE_CALL_NOTE: &str = "\n\nTool repetition guidance: You made the same 5 tool calls with the same arguments in the same order 3 times in a row, and got the same results. Repeating them is unlikely to help. Change your approach: use different arguments or another tool, or answer with what you have.";

fn tool_output(request: &CallOptions, id: &str) -> ToolOutput {
    request
        .prompt
        .iter()
        .find_map(|message| {
            message.content.iter().find_map(|block| match block {
                ContentBlock::ToolResult(result) if result.tool_call_id.0 == id => {
                    Some(result.output.clone())
                }
                _ => None,
            })
        })
        .unwrap()
}

fn assert_cycle_stop(outcome: &Outcome, period: usize, blocked: usize) {
    assert_error(outcome, "tool_loop");
    assert_eq!(
        named(outcome, "RunEnd")[0]["error"]["message"],
        format!("The same {period} tool calls returned the same results 19 times in a row, in the same order; the next call was not run.")
    );
    assert_eq!(
        call_outcomes(outcome).last().unwrap(),
        &format!("c{blocked}:Interrupted:")
    );
}

#[tokio::test]
async fn a_five_call_cycle_warns_at_fifteen_and_stops_before_ninety_six() {
    let scenario = cycle("json", 5, &[1; 96]);
    let outcome = CYCLE_REPETITION_RULES.scope((), new_loop(&scenario)).await;
    let raw = ToolOutput::Json {
        value: json!({"rows": 2}).into(),
    };
    assert_eq!(tool_output(&outcome.requests[14], "c14"), raw);
    for n in [15, 16, 95] {
        assert_eq!(
            tool_output(&outcome.requests[n], &format!("c{n}")),
            ToolOutput::Text {
                text: format!("{{\"rows\":2}}{FIVE_CALL_NOTE}").into()
            }
        );
    }
    assert!(!serde_json::to_string(&outcome.records)
        .unwrap()
        .contains("Tool repetition guidance"));
    assert_cycle_stop(&outcome, 5, 96);
    assert_eq!(outcome.requests.len(), 96);
    assert_eq!(named(&outcome, "ToolIntent").len(), 95);
}

#[tokio::test]
async fn a_cycle_on_rules_two_keeps_the_original_model_facing_results() {
    let scenario = cycle("json", 5, &[1; 96]);
    let outcome = CONSECUTIVE_REPETITION_RULES
        .scope((), new_loop(&scenario))
        .await;
    assert_cycle_stop(&outcome, 5, 96);
    assert_eq!(
        tool_output(&outcome.requests[95], "c15"),
        ToolOutput::Json {
            value: json!({"rows": 2}).into()
        }
    );
    assert!(!serde_json::to_string(&outcome.requests)
        .unwrap()
        .contains("Tool repetition guidance"));
}

#[tokio::test]
async fn fresh_cycle_guidance_is_fenced_before_the_run_start_is_durable() {
    with_each_writer(|| async {
        let scenario = cycle("json", 5, &[1; 15]);
        let source = CURRENT_REPETITION_RULES
            .scope((), new_source(&scenario, None, scenario.steps.clone()))
            .await;
        let requests = &source.outcome.requests;
        assert_eq!(
            requests[0].render_episodes[0].frozen_config["repetition_rules"],
            json!(3)
        );
        assert_eq!(
            tool_output(&requests[15], "c15"),
            ToolOutput::Text {
                text: format!("{{\"rows\":2}}{FIVE_CALL_NOTE}").into()
            }
        );
        let start = source
            .records
            .iter()
            .position(|record| matches!(record, Record::RunStart(_)))
            .unwrap();
        let kept = source
            .batch_ends
            .iter()
            .copied()
            .find(|end| *end > start)
            .unwrap();
        let backend = source.cut(kept).snapshot.unwrap();
        let session = Session::load(
            &backend,
            SessionAddr("0123456789abcdef".into()),
            &SessionTriple {
                project_root: "/project".into(),
                harness: "differential".into(),
                session: "s1".into(),
            },
            &DeploymentKey::new(1, &[7; 32]),
        )
        .await
        .unwrap();
        assert!(session
            .head()
            .features
            .iter()
            .any(|name| name == "record-fields/v7"));
    })
    .await;
}

#[tokio::test]
async fn a_cycle_counts_parallel_siblings_in_call_order_at_batch_boundaries() {
    let mut batches = vec![4; 24];
    batches.push(1);
    let scenario = cycle("json", 5, &batches);
    let outcome = CYCLE_REPETITION_RULES.scope((), new_loop(&scenario)).await;
    assert_cycle_stop(&outcome, 5, 97);
    assert_eq!(named(&outcome, "ToolIntent").len(), 96);
    assert_eq!(outcome.requests.len(), 25);
    assert!(matches!(
        tool_output(&outcome.requests[4], "c14"),
        ToolOutput::Json { .. }
    ));
    assert_eq!(
        tool_output(&outcome.requests[4], "c15"),
        ToolOutput::Text {
            text: format!("{{\"rows\":2}}{FIVE_CALL_NOTE}").into()
        }
    );
}

#[tokio::test]
async fn a_cycle_with_changing_results_never_stops_or_gets_cycle_guidance() {
    let scenario = cycle("loop_test_poll", 5, &[1; 100]);
    let outcome = CYCLE_REPETITION_RULES.scope((), new_loop(&scenario)).await;
    assert_eq!(run_end_reason(&outcome), "completed");
    assert_eq!(named(&outcome, "ToolIntent").len(), 100);
    assert!(!serde_json::to_string(&outcome.requests)
        .unwrap()
        .contains("Tool repetition guidance"));
}

#[tokio::test]
async fn a_break_restarts_the_cycle_note_and_stop_counts() {
    let mut scenario = cycle("json", 5, &[1; 146]);
    scenario.steps[49] = answer(
        "break",
        vec![call("c50", "json", json!({"slot": "break"}))],
        FinishReason::ToolCalls,
    );
    let outcome = CYCLE_REPETITION_RULES.scope((), new_loop(&scenario)).await;
    assert_cycle_stop(&outcome, 5, 146);
    assert_eq!(named(&outcome, "ToolIntent").len(), 145);
    for n in [50, 64] {
        assert!(matches!(
            tool_output(&outcome.requests[n], &format!("c{n}")),
            ToolOutput::Json { .. }
        ));
    }
    assert_eq!(
        tool_output(&outcome.requests[65], "c65"),
        ToolOutput::Text {
            text: format!("{{\"rows\":2}}{FIVE_CALL_NOTE}").into()
        }
    );
}

#[tokio::test]
async fn a_cycle_stops_after_reopening_the_run_or_its_pending_stop_step() {
    let scenario = cycle("json", 5, &[1; 96]);
    let source = CYCLE_REPETITION_RULES
        .scope((), new_source(&scenario, None, scenario.steps.clone()))
        .await;
    let mid = source
        .records
        .iter()
        .position(
            |record| matches!(record, Record::BatchEnd(end) if end.batch_id.ends_with("-b42")),
        )
        .unwrap()
        + 1;
    let boundary = source
        .records
        .iter()
        .position(|record| matches!(record, Record::StepEnd(end) if end.step_id == 96))
        .unwrap()
        + 1;
    for (kept, steps, dispatched) in [(mid, 42, 53), (boundary, 96, 0)] {
        let resumed = new_from(
            &scenario,
            Some(source.cut(kept)),
            scenario.steps[steps..].to_vec(),
        )
        .await;
        assert_cycle_stop(&resumed, 5, 96);
        assert_eq!(named(&resumed, "ToolIntent").len(), dispatched);
        assert_eq!(
            serde_json::to_vec(&resumed.requests).unwrap(),
            serde_json::to_vec(&source.outcome.requests[steps..]).unwrap()
        );
    }
}
