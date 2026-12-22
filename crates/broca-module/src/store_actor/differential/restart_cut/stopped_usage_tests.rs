use super::*;
use broca_protocol::Usage;
use cortexkit_role_llm_runner::step_events::StepFinished;
use serde_json::json;

struct Capture(mpsc::UnboundedSender<Vec<u8>>);

#[async_trait]
impl crate::step_events::StepEventPublisher for Capture {
    async fn publish(&self, _: &str, body: Vec<u8>) -> Result<(), String> {
        self.0.send(body).map_err(|error| error.to_string())
    }
}

fn sample(name: &str, payload: impl serde::Serialize) {
    let Some(dir) = std::env::var_os("BROCA_STOPPED_USAGE_SAMPLE_DIR") else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut bytes = serde_json::to_vec_pretty(&payload).unwrap();
    bytes.push(b'\n');
    std::fs::write(dir.join(name), bytes).unwrap();
}

/// The fact names the run's frozen credential and records no charge basis: the spending
/// tracker values new usage.
fn assert_frozen_credential(fact: &AttemptFact) {
    assert_eq!(
        fact.auth_selection.as_deref(),
        Some("oauth:anthropic:acct-1")
    );
    assert_eq!(fact.charge_basis, None);
    assert_eq!(fact.charge_basis_mapping_version, None);
    assert_eq!(fact.charge_basis_overrides, None);
}

fn begin(usage: Option<Value>) -> Value {
    let mut event = start("synthetic-stopped", SOURCE);
    if let Some(usage) = usage {
        event["message"]["usage"] = usage;
    } else {
        event["message"].as_object_mut().unwrap().remove("usage");
    }
    event
}

fn text() -> Vec<Value> {
    vec![
        begin(None),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hello world"}}),
    ]
}

fn arguments() -> Vec<Value> {
    vec![
        begin(None),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_synthetic","name":"read","input":{}}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"path\":\"exam"}}),
    ]
}

async fn rig(url: &str, dir: std::path::PathBuf) -> Rig {
    Rig::at_with_provider(
        dir,
        BindIdentity::new(
            "/synthetic/stopped",
            "synthetic-harness",
            "synthetic-session",
        ),
        Cutting::new(0, Vec::new(), Vec::new()),
        Some(frozen_selection()),
        Some(provider(url)),
    )
    .await
}

async fn rig_with_events(
    url: &str,
    dir: std::path::PathBuf,
) -> (Rig, mpsc::UnboundedReceiver<Vec<u8>>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let events =
        crate::step_events::StepEvents::start("synthetic-account", "broca", Arc::new(Capture(tx)))
            .unwrap();
    let rig = Rig::at_with_provider_and_events(
        dir,
        BindIdentity::new(
            "/synthetic/stopped",
            "synthetic-harness",
            "synthetic-session",
        ),
        Cutting::new(0, Vec::new(), Vec::new()),
        Some(frozen_selection()),
        Some(provider(url)),
        Some(Arc::new(events)),
    )
    .await;
    (rig, rx)
}

async fn event(rx: &mut mpsc::UnboundedReceiver<Vec<u8>>) -> StepFinished {
    let bytes =
        broca_test_support::wait_for("the live step event", rx.recv(), || "no step event".into())
            .await
            .unwrap();
    let event: StepFinished = serde_json::from_slice(&bytes).unwrap();
    event.check().unwrap();
    event
}

async fn send(rig: &Rig) {
    let mut run = request("synthetic request");
    run.model = ModelHandle::new("anthropic", SOURCE);
    assert!(matches!(rig.send(run).await, SendOutcome::Active { .. }));
}

#[tokio::test]
async fn live_step_events_match_the_usage_of_each_refusal_fallback_attempt() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (rig, mut hints) = rig_with_events(&url, scratch_dir()).await;
    let server = tokio::spawn(async move {
        for (model, tokens, reason) in [(SOURCE, 123, "refusal"), (FALLBACK, 777, "end_turn")] {
            let mut first = start("synthetic-message", model);
            first["message"]["usage"]["input_tokens"] = json!(tokens);
            let mut events = vec![
                first,
                json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":"synthetic response"}}),
                json!({"type":"content_block_stop","index":0}),
            ];
            events.extend(done(reason));
            respond(&listener, &sse(&events)).await;
        }
    });
    send(&rig).await;
    rig.ended().await;
    broca_test_support::wait_for("the fallback request", server, || "no fallback".into())
        .await
        .unwrap();
    let events = [event(&mut hints).await, event(&mut hints).await];
    let facts = attempt_facts(&rig);
    assert_eq!(facts.len(), 2);
    let mut usage = Vec::new();
    let mut published = Vec::new();
    for (model, hint) in [SOURCE, FALLBACK].into_iter().zip(&events) {
        let fact = facts
            .iter()
            .find(|fact| fact.attempt_id == hint.attempt_id)
            .expect("the event names a durable attempt");
        let [share] = fact.usage_by_model.as_deref().unwrap() else {
            panic!("expected one serving model per attempt");
        };
        assert_eq!(share.model, model);
        usage.push((
            share.model.as_str(),
            share.usage.input_tokens,
            share.usage.output_tokens,
        ));
        published.push((hint.model.as_str(), hint.input_tokens, hint.output_tokens));
    }
    assert_eq!(
        usage,
        [(SOURCE, Some(123), Some(3)), (FALLBACK, Some(777), Some(3))]
    );
    assert_eq!(
        published, usage,
        "each hint reports its durable attempt's usage"
    );
    rig.stop().await;
    assert!(hints.try_recv().is_err());
}

async fn stream(listener: &TcpListener, events: &[Value]) -> TcpStream {
    let mut socket = request_socket(listener).await;
    socket
        .write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n{}",
                sse(events)
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    socket
}

async fn observed(rig: &Rig, field: &str) {
    broca_test_support::wait_until("the transport to observe the provider event", || async {
        let status = rig.status().await;
        status["step"][field]
            .as_u64()
            .map(|_| ())
            .ok_or_else(|| status.to_string())
    })
    .await;
}

async fn cancel_after(case: &str, events: Vec<Value>) -> (Rig, Usage) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (rig, mut hints) = rig_with_events(&url, scratch_dir()).await;
    send(&rig).await;
    let _socket = stream(&listener, &events).await;
    observed(&rig, "last_content_at_ms").await;
    rig.registry
        .route_cancel(&rig.key, RunId("r1".into()))
        .await
        .unwrap();
    rig.ended().await;
    assert!(rig.replies().await.is_empty());
    let rows = attempts(&rig).await;
    let [(_, attempt)] = rows.as_slice() else {
        panic!("expected one attempt: {rows:?}");
    };
    assert_eq!(attempt.outcome, "cancelled");
    let usage = attempt
        .stopped_usage
        .expect("streaming cancel records usage");
    assert_eq!(attempt.estimated, ["output_tokens", "input_tokens"]);
    assert!(usage.input_tokens.is_some_and(|tokens| tokens > 0));
    assert!(usage.output_tokens.is_some_and(|tokens| tokens > 0));
    assert_eq!(usage.reasoning_tokens, None);
    let rows = rig.view().await.records_from(0).await.unwrap();
    let end = rows
        .iter()
        .find_map(|(_, record)| match record {
            Record::StepEnd(end) => Some(end),
            _ => None,
        })
        .expect("terminal stop closes its durable step");
    assert_eq!(end.stopped, Some(true));
    assert_eq!(end.usage, Some(usage));
    assert_eq!(end.estimated, attempt.estimated);
    let facts = attempt_facts(&rig);
    assert_eq!(facts.len(), 1);
    assert_frozen_credential(&facts[0]);
    assert_eq!(facts[0].estimated.as_ref(), Some(&attempt.estimated));
    assert_eq!(facts[0].usage_by_model.as_ref().unwrap()[0].usage, usage);
    let event = event(&mut hints).await;
    assert_eq!(event.terminal_status, "cancelled");
    assert_eq!(event.attempt_id, attempt.attempt_id);
    assert!(event.message_id.is_none());
    assert_eq!(event.input_tokens, usage.input_tokens);
    assert_eq!(event.output_tokens, usage.output_tokens);
    assert_eq!(event.estimated.as_ref(), Some(&attempt.estimated));
    assert!(
        broca_records::floor::read_floor(&rig.dir.join("feature-floor"))
            .unwrap()
            .contains("record-fields/v9")
    );
    sample(&format!("{case}.step.finished.v1.json"), event);
    sample(&format!("{case}.model_attempt.json"), &facts[0]);
    sample(
        &format!("{case}.StepEnd.json"),
        Record::StepEnd(end.clone()),
    );
    sample(&format!("{case}.run.result.json"), rig.result().await);
    (rig, usage)
}

#[tokio::test]
async fn stopped_usage_cancel_mid_text_records_cost_without_a_message() {
    let (rig, usage) = cancel_after("cancel-text", text()).await;
    let result = rig.result().await;
    let projected: broca_protocol::usage::RunUsage =
        serde_json::from_value(result["usage"].clone()).unwrap();
    assert!(projected.consistent());
    assert_eq!((projected.steps, projected.stopped_steps), (0, Some(1)));
    assert_eq!(projected.output_tokens, usage.output_tokens);
    rig.stop().await;
}

/// Anthropic's `message_start` always carries an output count, a placeholder of a few tokens sent
/// before any output exists; the real count comes with the final `message_delta`. A stream
/// stopped in between streamed far more than the placeholder says, so what it streamed is
/// counted and marked as an estimate.
#[tokio::test]
async fn stopped_usage_counts_a_claude_reply_beyond_the_message_start_placeholder() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let rig = rig(&url, scratch_dir()).await;
    send(&rig).await;
    let mut events = text();
    events[0] = begin(Some(json!({"input_tokens":31,"output_tokens":2})));
    events[2]["delta"]["text"] = json!("hello world ".repeat(500));
    let _socket = stream(&listener, &events).await;
    observed(&rig, "last_content_at_ms").await;
    rig.registry
        .route_cancel(&rig.key, RunId("r1".into()))
        .await
        .unwrap();
    rig.ended().await;
    let rows = attempts(&rig).await;
    let [(_, attempt)] = rows.as_slice() else {
        panic!("expected one attempt: {rows:?}");
    };
    let usage = attempt.stopped_usage.expect("the stream began");
    assert_eq!(usage.input_tokens, Some(31), "message_start measures input");
    assert!(
        usage.output_tokens.is_some_and(|tokens| tokens >= 500),
        "1000 words were streamed, but the stop records {:?} output tokens, estimated: {:?}",
        usage.output_tokens,
        attempt.estimated
    );
    assert!(attempt.estimated.contains(&"output_tokens".to_owned()));
    assert_eq!(
        attempt_facts(&rig)[0].usage_by_model.as_ref().unwrap()[0].usage,
        usage
    );
    rig.stop().await;
}

#[tokio::test]
async fn stopped_usage_cancel_mid_tool_arguments_records_output_cost() {
    let (rig, _) = cancel_after("cancel-arguments", arguments()).await;
    assert!(rig
        .view()
        .await
        .operations
        .run
        .as_ref()
        .unwrap()
        .open_batch
        .is_none());
    rig.stop().await;
}

#[tokio::test]
async fn stopped_usage_interrupt_preserves_anthropic_message_start_input() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (original, mut hints) = rig_with_events(&url, scratch_dir()).await;
    send(&original).await;
    let _socket = stream(
        &listener,
        &[begin(Some(
            json!({"input_tokens":31,"cache_read_input_tokens":9}),
        ))],
    )
    .await;
    observed(&original, "last_event_at_ms").await;
    original.stop().await;
    let rows = attempts(&original).await;
    let [(_, attempt)] = rows.as_slice() else {
        panic!("expected one attempt: {rows:?}");
    };
    assert_eq!(attempt.outcome, "sealed_in_flight");
    assert_eq!(attempt.stopped_after_start, Some(true));
    let usage = attempt.stopped_usage.expect("message_start reports input");
    assert_eq!(usage.input_tokens, Some(31));
    assert_eq!(usage.cached_input_tokens, Some(9));
    assert_eq!(usage.output_tokens, None);
    assert!(attempt.estimated.is_empty());
    let event = event(&mut hints).await;
    assert_eq!(event.terminal_status, "interrupted");
    assert_eq!(event.input_tokens, Some(31));
    assert_eq!(event.output_tokens, None);
    assert!(event.estimated.is_none());
    assert!(!original
        .view()
        .await
        .records_from(0)
        .await
        .unwrap()
        .iter()
        .any(|(_, record)| matches!(record, Record::StepEnd(_))));
    sample("interrupt.step.finished.v1.json", event);

    // Let the resend close the run so the usage export can attribute the cut and resend separately.
    let restarted = rig(&url, original.snapshot_dir(true)).await;
    let serving = tokio::spawn(async move { respond(&listener, &sse(&completed_reply())).await });
    restarted.recover().await;
    restarted.ended().await;
    serving.await.unwrap();
    let facts = attempt_facts(&restarted);
    let [cut, resent] = facts.as_slice() else {
        panic!("expected a cut and its resend: {facts:?}")
    };
    assert_eq!(cut.attempt_id, attempt.attempt_id);
    assert_eq!(cut.usage_by_model.as_ref().unwrap()[0].usage, usage);
    assert_eq!(cut.estimated, None);
    assert_frozen_credential(cut);
    assert_frozen_credential(resent);
    sample("interrupt.model_attempt.json", cut);
    restarted.stop().await;
}

#[tokio::test]
async fn stopped_usage_failure_before_first_event_never_invents_counters() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rig = rig(
        &format!("http://{}", listener.local_addr().unwrap()),
        scratch_dir(),
    )
    .await;
    send(&rig).await;
    let mut socket = request_socket(&listener).await;
    socket
        .write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    drop(socket);
    rig.ended().await;
    let rows = attempts(&rig).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1.stopped_usage, None);
    assert_ne!(rows[0].1.stopped_after_start, Some(true));
    assert!(rows[0].1.estimated.is_empty());
    assert_eq!(attempt_facts(&rig)[0].estimated, None);
    rig.stop().await;
}

fn completed_reply() -> Vec<Value> {
    let mut reply = text();
    reply[0] = start("synthetic-completed", SOURCE);
    reply.push(json!({"type":"content_block_stop","index":0}));
    reply.extend(done("end_turn"));
    reply
}

async fn tool_arguments_usage(
    reported: Option<Value>,
    runner_cut: bool,
    counted_midway: Option<Value>,
) -> (Rig, AttemptFact, StepFinished, u64) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (rig, mut hints) = rig_with_events(
        &format!("http://{}", listener.local_addr().unwrap()),
        scratch_dir(),
    )
    .await;
    let serving = tokio::spawn(async move {
        let mut reply = arguments();
        reply[0] = begin(reported);
        if runner_cut {
            let half = json!({"type":"content_block_delta","index":0,"delta":{
                "type":"input_json_delta","partial_json":"a".repeat(130_000)
            }});
            reply.push(half.clone());
            reply.extend(
                counted_midway
                    .map(|usage| json!({"type":"message_delta","delta":{},"usage":usage})),
            );
            reply.push(half);
        } else {
            reply.extend(done("max_tokens"));
        }
        // Without a provider terminal frame, only the argument limit allows a next request.
        let _cut = stream(&listener, &reply).await;
        respond(&listener, &sse(&completed_reply())).await;
    });
    send(&rig).await;
    rig.ended().await;
    serving.await.unwrap();
    assert_eq!(rig.replies().await, ["hello world"]);
    let rows = attempts(&rig).await;
    let [(_, cut), (_, completed)] = rows.as_slice() else {
        panic!("expected a cut and the next request: {rows:?}");
    };
    assert_eq!(cut.outcome, "tool_args_trailing_garbage");
    assert_eq!(completed.outcome, "complete");
    let [fact, next]: [AttemptFact; 2] = attempt_facts(&rig).try_into().unwrap();
    assert_eq!(fact.attempt_id, cut.attempt_id);
    assert_eq!(fact.usage_by_model.as_ref().unwrap().len(), 1);
    assert_eq!(next.usage_by_model.unwrap()[0].usage.output_tokens, Some(3));
    let hint = event(&mut hints).await;
    assert_eq!(hint.attempt_id, cut.attempt_id);
    let next_hint = event(&mut hints).await;
    assert_eq!(next_hint.attempt_id, completed.attempt_id);
    assert_eq!(next_hint.output_tokens, Some(3));
    assert!(matches!(
        hints.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    (rig, fact, hint, cut.request_body_len)
}

async fn assert_tool_arguments_totals(rig: &Rig, usage: Usage, stopped: bool, estimated: &[&str]) {
    let expected = usage
        + Usage {
            input_tokens: Some(20),
            output_tokens: Some(3),
            ..Usage::default()
        };
    let result = rig.result().await;
    let total: broca_protocol::usage::RunUsage =
        serde_json::from_value(result["usage"].clone()).unwrap();
    assert!(total.consistent());
    assert_eq!(total.steps, if stopped { 1 } else { 2 });
    assert_eq!(total.stopped_steps, stopped.then_some(1));
    assert_eq!(total.input_tokens, expected.input_tokens);
    assert_eq!(total.output_tokens, expected.output_tokens);
    assert_eq!(total.estimated.as_deref().unwrap_or_default(), estimated);
    assert_eq!(
        rig.view().await.operations.run.as_ref().unwrap().usage,
        expected
    );
    let page = rig.export.read_export_page(None, 1_000).unwrap();
    let [segment]: [_; 1] = page
        .facts
        .iter()
        .filter_map(|fact| fact.segment.as_session())
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    assert_eq!(segment.usage, expected);
}

#[tokio::test]
async fn oversized_tool_arguments_record_estimated_usage() {
    let (rig, fact, hint, request_bytes) = tool_arguments_usage(None, true, None).await;
    let usage = fact.usage_by_model.unwrap()[0].usage;
    assert_eq!(usage.input_tokens, Some(request_bytes.div_ceil(4)));
    assert!(usage.output_tokens.is_some_and(|tokens| tokens > 30_000));
    let estimated = ["output_tokens", "input_tokens"];
    assert_eq!(fact.estimated.as_deref().unwrap(), estimated);
    assert_eq!(hint.input_tokens, usage.input_tokens);
    assert_eq!(hint.output_tokens, usage.output_tokens);
    assert_eq!(hint.estimated.as_deref().unwrap(), estimated);
    assert_tool_arguments_totals(&rig, usage, true, &estimated).await;
    rig.stop().await;
}

#[tokio::test]
async fn oversized_tool_arguments_keep_reported_input_and_count_their_output() {
    let (rig, fact, hint, _) = tool_arguments_usage(
        Some(json!({"input_tokens":31,"cache_read_input_tokens":9,"output_tokens":17})),
        true,
        None,
    )
    .await;
    let usage = fact.usage_by_model.unwrap()[0].usage;
    assert_eq!(usage.input_tokens, Some(31));
    assert_eq!(usage.cached_input_tokens, Some(9));
    // `message_start` was sent before the arguments, so its output count can't include them.
    assert!(usage.output_tokens.is_some_and(|tokens| tokens > 30_000));
    let estimated = ["output_tokens"];
    assert_eq!(fact.estimated.as_deref().unwrap(), estimated);
    assert_eq!(hint.input_tokens, Some(31));
    assert_eq!(hint.output_tokens, usage.output_tokens);
    assert_eq!(hint.estimated.as_deref().unwrap(), estimated);
    assert_tool_arguments_totals(&rig, usage, true, &estimated).await;
    rig.stop().await;
}

#[tokio::test]
async fn oversized_tool_arguments_keep_total_reported_iteration_usage() {
    let reported = json!({
        "input_tokens": 11, "output_tokens": 5,
        "iterations": [
            {"model": SOURCE, "input_tokens": 23, "output_tokens": 13},
            {"model": FALLBACK, "input_tokens": 11, "output_tokens": 5}
        ]
    });
    // Anthropic reports iterations in `message_delta`, never in `message_start`.
    let (rig, fact, hint, _) = tool_arguments_usage(None, true, Some(reported)).await;
    let usage = fact.usage_by_model.unwrap()[0].usage;
    assert_eq!(usage.input_tokens, Some(34));
    // The 18 tokens both iterations report, and the half of the arguments that followed them.
    // Both halves together would be estimated at over 80,000.
    let uncounted = usage.output_tokens.unwrap() - 18;
    assert!((30_000..50_000).contains(&uncounted), "{uncounted}");
    let estimated = ["output_tokens"];
    assert_eq!(fact.estimated.as_deref().unwrap(), estimated);
    assert_eq!(hint.input_tokens, Some(34));
    assert_eq!(hint.output_tokens, usage.output_tokens);
    assert_eq!(hint.estimated.as_deref().unwrap(), estimated);
    assert_tool_arguments_totals(&rig, usage, true, &estimated).await;
    rig.stop().await;
}

#[tokio::test]
async fn provider_tool_arguments_ceiling_keeps_completed_step_usage() {
    let (rig, fact, _, _) =
        tool_arguments_usage(Some(json!({"input_tokens":31})), false, None).await;
    let usage = fact.usage_by_model.unwrap()[0].usage;
    assert_eq!(usage.input_tokens, Some(31));
    assert_eq!(usage.output_tokens, Some(3));
    assert_eq!(fact.estimated, None);
    assert_tool_arguments_totals(&rig, usage, false, &[]).await;
    rig.stop().await;
}

#[tokio::test]
async fn stopped_usage_crash_cut_is_billed_once_beside_the_identical_resend() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let original = rig(&url, scratch_dir()).await;
    send(&original).await;
    let _socket = stream(&listener, &text()).await;
    observed(&original, "last_content_at_ms").await;
    let (restarted, mut hints) = rig_with_events(&url, original.snapshot_dir(true)).await;
    original.stop().await;
    let serving = tokio::spawn(async move { respond(&listener, &sse(&completed_reply())).await });
    restarted.recover().await;
    restarted.ended().await;
    serving.await.unwrap();
    let rows = attempts(&restarted).await;
    let [(_, cut), (_, completed)] = rows.as_slice() else {
        panic!("expected a cut and its resend: {rows:?}");
    };
    assert_eq!(cut.outcome, "unknown");
    assert_eq!(cut.estimated, ["input_tokens"]);
    assert_eq!(cut.sent_at_ms, None);
    assert_eq!(cut.request_body_len, completed.request_body_len);
    assert_eq!(cut.request_body_sha256, completed.request_body_sha256);
    let input = cut.request_body_len.div_ceil(4);
    assert_eq!(
        cut.stopped_usage,
        Some(Usage {
            input_tokens: Some(input),
            ..Usage::default()
        })
    );
    assert_eq!(completed.outcome, "complete");
    assert!(completed.estimated.is_empty());
    assert_ne!(cut.attempt_id, completed.attempt_id);
    let facts = attempt_facts(&restarted);
    assert_eq!(facts.len(), 2);
    facts.iter().for_each(assert_frozen_credential);
    assert_eq!(facts[0].sent_at_ms, None);
    assert_eq!(
        facts[0].usage_by_model.as_ref().unwrap()[0].usage,
        cut.stopped_usage.unwrap()
    );
    let completed_hint = event(&mut hints).await;
    assert_eq!(completed_hint.terminal_status, "completed");
    assert_eq!(completed_hint.attempt_id, completed.attempt_id);
    assert!(matches!(
        hints.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    let priced = facts
        .iter()
        .flat_map(|fact| fact.usage_by_model.iter().flatten())
        .map(|share| share.usage.input_tokens.unwrap())
        .sum::<u64>();
    assert_eq!(priced, input + 20);
    let result = restarted.result().await;
    let usage: broca_protocol::usage::RunUsage =
        serde_json::from_value(result["usage"].clone()).unwrap();
    assert!(usage.consistent());
    assert_eq!((usage.steps, usage.stopped_steps), (1, Some(1)));
    assert_eq!(usage.input_tokens, Some(priced));
    assert_eq!(usage.output_tokens, Some(3));
    assert_eq!(usage.estimated.as_deref().unwrap(), ["input_tokens"]);
    assert_eq!(restarted.replies().await, ["hello world"]);
    sample("hard-crash.model_attempt.json", &facts[0]);
    sample("hard-crash.run.result.json", result);
    restarted.stop().await;
}

#[tokio::test]
async fn live_step_events_match_durable_usage_after_a_dropped_stream_retries() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (rig, mut hints) = rig_with_events(&url, scratch_dir()).await;
    let server = tokio::spawn(async move {
        let mut cut = text();
        cut[0] = begin(Some(json!({"input_tokens":31,"cache_read_input_tokens":9})));
        respond(&listener, &sse(&cut)).await;
        respond(&listener, &sse(&completed_reply())).await;
    });
    send(&rig).await;
    rig.ended().await;
    broca_test_support::wait_for("the dropped request to retry", server, || "no retry".into())
        .await
        .unwrap();

    let facts = attempt_facts(&rig);
    let [cut, answered] = facts.as_slice() else {
        panic!("the step must have one cut attempt and one retry");
    };
    assert_eq!(cut.outcome, "eof_before_completion");
    assert_eq!(answered.outcome, "complete");
    assert_eq!(cut.step_id, answered.step_id);
    assert_eq!(cut.estimated.as_deref().unwrap(), ["output_tokens"]);
    assert!(answered.estimated.is_none());
    let cut_usage = cut.usage_by_model.as_ref().unwrap()[0].usage;
    assert_eq!(cut_usage.input_tokens, Some(31));
    assert_eq!(cut_usage.cached_input_tokens, Some(9));
    assert!(cut_usage.output_tokens.is_some_and(|tokens| tokens > 0));
    let answered_usage = answered.usage_by_model.as_ref().unwrap()[0].usage;
    assert_eq!(answered_usage.input_tokens, Some(20));
    assert_eq!(answered_usage.output_tokens, Some(3));

    for (fact, status, usage) in [
        (cut, "failed", cut_usage),
        (answered, "completed", answered_usage),
    ] {
        let hint = event(&mut hints).await;
        assert_eq!(hint.attempt_id, fact.attempt_id);
        assert_eq!(hint.step_id, fact.step_id.to_string());
        assert_eq!(hint.terminal_status, status);
        assert_eq!(
            Usage {
                input_tokens: hint.input_tokens,
                cached_input_tokens: hint.cached_input_tokens,
                cache_write_tokens: hint.cache_write_tokens,
                cache_write_5m_tokens: hint.cache_write_5m_tokens,
                cache_write_1h_tokens: hint.cache_write_1h_tokens,
                output_tokens: hint.output_tokens,
                reasoning_tokens: hint.reasoning_tokens,
            },
            usage,
            "the {status} hint must carry its own durable usage"
        );
        assert_eq!(hint.estimated, fact.estimated);
    }
    rig.stop().await;
    assert!(hints.try_recv().is_err());
}

#[tokio::test]
async fn stopped_usage_completed_step_stays_provider_measured() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (rig, mut hints) = rig_with_events(
        &format!("http://{}", listener.local_addr().unwrap()),
        scratch_dir(),
    )
    .await;
    send(&rig).await;
    respond(&listener, &sse(&completed_reply())).await;
    rig.ended().await;
    let rows = attempts(&rig).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1.stopped_usage, None);
    assert!(rows[0].1.estimated.is_empty());
    assert_ne!(rows[0].1.stopped_after_start, Some(true));
    for (field, value) in [("input_tokens", 20), ("output_tokens", 3)] {
        assert_eq!(rig.result().await["usage"][field], value);
    }
    assert!(rig.result().await["usage"].get("estimated").is_none());
    let mut fact = attempt_facts(&rig).remove(0);
    assert_frozen_credential(&fact);
    assert!(fact.estimated.is_none());
    assert_eq!(
        fact.usage_by_model.as_ref().unwrap()[0].usage.output_tokens,
        Some(3)
    );
    let mut hint = event(&mut hints).await;
    assert_eq!(hint.terminal_status, "completed");
    assert!(hint.estimated.is_none());

    // Keep presence and ordering intact while replacing per-run identities and wall times.
    let attempt_id = "00000000000000000000000000000001".to_owned();
    let mut attempt = rows[0].1.clone();
    attempt.attempt_id = attempt.attempt_id.map(|_| attempt_id.clone());
    attempt.ts_ms = 200;
    attempt.sent_at_ms = attempt.sent_at_ms.map(|_| 100);
    attempt.first_content_at_ms = attempt.first_content_at_ms.map(|_| 120);
    attempt.last_content_at_ms = attempt.last_content_at_ms.map(|_| 130);
    fact.attempt_id = fact.attempt_id.map(|_| attempt_id.clone());
    fact.fact_id = "synthetic-completed-fact".into();
    for share in fact.usage_by_model.iter_mut().flatten() {
        share.segment_fact_id = "synthetic-completed-segment".into();
    }
    fact.sent_at_ms = fact.sent_at_ms.map(|_| 100);
    fact.recorded_at_ms = 200;
    hint.log_incarnation = "00000000000000000000000000000002".into();
    hint.message_id = hint.message_id.map(|_| "synthetic-assistant".into());
    hint.attempt_id = hint.attempt_id.map(|_| attempt_id);
    hint.started_at_ms = 100;
    hint.finished_at_ms = 200;
    hint.sent_to_last_content_ms = hint.sent_to_last_content_ms.map(|_| 30);
    hint.first_to_last_content_ms = hint.first_to_last_content_ms.map(|_| 10);
    let records = rig.view().await.records_from(0).await.unwrap();
    let end = records
        .iter()
        .find_map(|(_, record)| matches!(record, Record::StepEnd(_)).then_some(record))
        .unwrap();
    let hex = |body: Vec<u8>| {
        body.into_iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    };
    let bytes = json!({
        "Attempt": hex(Record::Attempt(Box::new(attempt)).encode_body()),
        "StepEnd": hex(end.encode_body()),
        "model_attempt": serde_json::to_string(&fact).unwrap(),
        "step.finished.v1": serde_json::to_string(&hint).unwrap()
    });
    sample("completed-bytes.json", bytes);
    rig.stop().await;
}
