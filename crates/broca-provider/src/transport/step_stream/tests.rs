use super::*;
use crate::families::{openai_chat_frozen_config, OpenAiChat};
use crate::spec::WireFamilyId;
use broca_protocol::provider::{InFlightStep, RunStatusStepPhase};

fn sse(payload: &str) -> Vec<u8> {
    format!("data: {payload}\n\n").into_bytes()
}

async fn assert_bookkeeping_stalls(family: WireFamilyId, frame: Vec<u8>, websocket: bool) {
    let normalizer = crate::registry::wire_family(family).normalizer(
        &crate::families::frozen_config_for_family(family, "m"),
        StepId(1),
    );
    let mut trace = AttemptTrace {
        transport: websocket.then(|| "websocket".into()),
        ..AttemptTrace::default()
    };
    let stream = futures::stream::unfold(frame, |frame| async {
        tokio::time::sleep(Duration::from_secs(150)).await;
        Some((Ok::<_, std::io::Error>(frame.clone()), frame))
    });
    let (tx, _rx) = mpsc::channel(64);
    let started = tokio::time::Instant::now();
    let failure = tokio::time::timeout(
        Duration::from_secs(1801),
        drive_body_stream_traced(stream, normalizer, &tx, MAX_STREAM_BYTES, &mut trace),
    )
    .await
    .expect("bookkeeping alone must not extend the content deadline")
    .unwrap_err();
    assert_eq!(failure.outcome, AttemptOutcome::ContentTimeout);
    assert_eq!(started.elapsed(), Duration::from_secs(1800));
}

macro_rules! bookkeeping_stall_case {
    ($name:ident, $family:ident, $payload:expr) => {
        #[tokio::test(start_paused = true)]
        async fn $name() {
            assert_bookkeeping_stalls(WireFamilyId::$family, sse($payload), false).await;
        }
    };
}

bookkeeping_stall_case!(
    step_liveness_anthropic_ping_is_not_content,
    AnthropicMessages,
    r#"{"type":"ping"}"#
);
bookkeeping_stall_case!(
    step_liveness_chat_empty_delta_is_not_content,
    OpenAiChat,
    r#"{"id":"m","choices":[{"index":0,"delta":{"content":""}}]}"#
);
bookkeeping_stall_case!(
    step_liveness_responses_in_progress_is_not_content,
    OpenAiResponses,
    r#"{"type":"response.in_progress","response":{"id":"m"}}"#
);
bookkeeping_stall_case!(
    step_liveness_gemini_usage_is_not_content,
    Gemini,
    r#"{"usageMetadata":{"promptTokenCount":1}}"#
);
bookkeeping_stall_case!(
    step_liveness_codeassist_usage_is_not_content,
    GoogleCodeAssist,
    r#"{"response":{"usageMetadata":{"promptTokenCount":1}}}"#
);

#[tokio::test(start_paused = true)]
async fn step_liveness_chatgpt_socket_frames_are_not_all_content() {
    assert_bookkeeping_stalls(
        WireFamilyId::OpenAiResponsesChatgpt,
        br#"{"type":"response.in_progress","response":{"id":"m"}}"#.to_vec(),
        true,
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn step_liveness_bedrock_metadata_is_liveness_but_not_content() {
    assert_bookkeeping_stalls(
        WireFamilyId::BedrockConverse,
        crate::families::bedrock_converse::test_event_stream_message("metadata", b"{}"),
        false,
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn step_liveness_reasoning_keeps_a_stream_alive_past_the_first_content_deadline() {
    let normalizer = OpenAiChat.normalizer(&openai_chat_frozen_config("m"), StepId(1));
    let frames = futures::stream::iter(0..15).then(|_| async {
        tokio::time::sleep(Duration::from_secs(150)).await;
        Ok::<_, std::io::Error>(sse(r#"{"id":"m","choices":[{"index":0,"delta":{"reasoning_content":"more reasoning"}}]}"#))
    }).chain(futures::stream::iter([
        Ok(sse(r#"{"id":"m","choices":[{"index":0,"delta":{"content":"answer"},"finish_reason":"stop"}]}"#)),
        Ok(sse("[DONE]")),
    ]));
    let (tx, _rx) = mpsc::channel(64);
    let started = tokio::time::Instant::now();
    let completion = drive_body_stream_traced(
        frames,
        normalizer,
        &tx,
        MAX_STREAM_BYTES,
        &mut AttemptTrace::default(),
    )
    .await
    .unwrap();
    assert!(started.elapsed() > Duration::from_secs(1800));
    assert!(completion.iter().any(|event| matches!(
        event,
        NormalizedEvent::Control(ProviderControl::Finished { .. })
    )));
}

#[tokio::test(start_paused = true)]
async fn step_liveness_reported_idle_deadline_fails_the_attempt() {
    let progress = Arc::new(std::sync::Mutex::new(Some(InFlightStep {
        retry_awaits: None,
        report_awaits: true,
        step_id: StepId(1),
        started_at_ms: 1,
        attempt: 0,
        attempt_started_at_ms: 1,
        liveness: Default::default(),
        last_content_at_ms: None,
        max_content_gap_ms: None,
        max_content_gap_ended_at_ms: None,
        request: Default::default(),
    })));
    let (tx, _rx) = mpsc::channel(64);
    let mut trace = AttemptTrace {
        live_progress: Some(progress.clone()),
        ..AttemptTrace::default()
    };
    let normalizer = OpenAiChat.normalizer(&openai_chat_frozen_config("m"), StepId(1));
    let stream = futures::stream::pending::<Result<Vec<u8>, std::io::Error>>();
    let mut attempt = Box::pin(drive_body_stream_traced(
        stream,
        normalizer,
        &tx,
        MAX_STREAM_BYTES,
        &mut trace,
    ));
    assert!(futures::poll!(&mut attempt).is_pending());
    let until_idle = {
        let snapshot = progress.lock().unwrap();
        let step = snapshot.as_ref().unwrap();
        assert_eq!(
            step.liveness.phase,
            Some(RunStatusStepPhase::AwaitingResponse)
        );
        assert!(step.liveness.last_event_at_ms.is_none());
        let until_idle = step.liveness.idle_deadline_ms.unwrap() - step.attempt_started_at_ms;
        assert_eq!(until_idle, 300_000);
        assert_eq!(
            step.liveness.content_deadline_ms.unwrap() - step.attempt_started_at_ms,
            1_800_000
        );
        Duration::from_millis(until_idle)
    };
    tokio::time::advance(until_idle - Duration::from_millis(1)).await;
    assert!(futures::poll!(&mut attempt).is_pending());
    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(
        attempt.await.unwrap_err().outcome,
        AttemptOutcome::IdleTimeout
    );
    let snapshot = progress.lock().unwrap();
    assert!(snapshot
        .as_ref()
        .unwrap()
        .liveness
        .idle_deadline_ms
        .is_none());
}

/// The computer sleeps while an answer is on its way. The times in the status are those of the
/// morning: first the deadlines, at the wake, and then the time of the next record, too. The
/// provider still gets the whole of its remaining time, which the sleep doesn't use up.
#[tokio::test(start_paused = true)]
async fn step_liveness_tells_the_time_of_day_after_a_sleep() {
    let now_ms = || broca_core::clock::epoch_millis().unwrap();
    let progress = Arc::new(std::sync::Mutex::new(Some(InFlightStep {
        retry_awaits: None,
        report_awaits: true,
        step_id: StepId(1),
        started_at_ms: 1,
        attempt: 0,
        attempt_started_at_ms: 1,
        liveness: Default::default(),
        last_content_at_ms: None,
        max_content_gap_ms: None,
        max_content_gap_ended_at_ms: None,
        request: Default::default(),
    })));
    let liveness = || progress.lock().unwrap().as_ref().unwrap().liveness.clone();
    let mut deadlines = StepDeadlines::start(Some(progress.clone()), STREAM_IDLE_TIMEOUT, None);
    let started = tokio::time::Instant::now();
    let watcher = tokio::spawn(broca_core::clock::watch_for_wakes());
    tokio::task::yield_now().await;
    broca_core::clock::pretend_sleep(Duration::from_secs(8 * 60 * 60));
    let waited = tokio::time::timeout(Duration::from_secs(6), deadlines.timer()).await;
    assert!(waited.is_err(), "a sleep doesn't end the attempt");
    let after_wake = liveness();
    assert!(after_wake.idle_deadline_ms.unwrap() > now_ms());
    assert!(after_wake.content_deadline_ms.unwrap() > now_ms());

    let before = now_ms();
    deadlines.record(true, None);
    let streaming = liveness();
    assert!(streaming.last_event_at_ms.unwrap() >= before);
    assert!(streaming.idle_deadline_ms.unwrap() > before);
    deadlines.timer().await;
    assert_eq!(
        started.elapsed().as_secs(),
        6 + STREAM_IDLE_TIMEOUT.as_secs()
    );
    watcher.abort();
}

/// What a stream cut after `records` costs. It must not matter how the network split them.
async fn stopped_usage(
    family: WireFamilyId,
    records: &[serde_json::Value],
) -> broca_protocol::provider::StoppedAttemptUsage {
    let frames: Vec<_> = records.iter().map(|r| sse(&r.to_string())).collect();
    let mut stopped = Vec::new();
    for reads in [frames.clone(), vec![frames.concat()]] {
        let normalizer = crate::registry::wire_family(family).normalizer(
            &crate::families::frozen_config_for_family(family, "m"),
            StepId(1),
        );
        let mut trace = AttemptTrace {
            stopped_model: Some("m".into()),
            ..AttemptTrace::default()
        };
        let stream = futures::stream::iter(reads.into_iter().map(Ok::<_, std::io::Error>));
        let (tx, _rx) = mpsc::channel(64);
        let failure =
            drive_body_stream_traced(stream, normalizer, &tx, MAX_STREAM_BYTES, &mut trace)
                .await
                .unwrap_err();
        stopped.push(
            *trace
                .stopped_usage(&failure.outcome)
                .expect("the stream began"),
        );
    }
    assert_eq!(
        stopped[0], stopped[1],
        "one record per read, all in one read"
    );
    stopped.remove(0)
}

fn output(stopped: &broca_protocol::provider::StoppedAttemptUsage) -> (Option<u64>, Vec<&str>) {
    (
        stopped.usage.output_tokens,
        stopped.estimated.iter().map(String::as_str).collect(),
    )
}

/// The synthetic model has no tokenizer, so its estimates are one token per four bytes.
#[tokio::test]
async fn a_stopped_anthropic_stream_estimates_what_no_message_delta_counted() {
    let text = |text: &str| {
        serde_json::json!({"type":"content_block_delta","index":0,
            "delta":{"type":"text_delta","text":text}})
    };
    let mut records = vec![
        serde_json::json!({"type":"message_start","message":{"id":"m","model":"m",
            "usage":{"input_tokens":31,"cache_read_input_tokens":9,"output_tokens":2}}}),
        serde_json::json!({"type":"content_block_start","index":0,
            "content_block":{"type":"text","text":""}}),
    ];
    let began = stopped_usage(WireFamilyId::AnthropicMessages, &records).await;
    assert_eq!(output(&began), (None, vec![]));

    records.push(text(&"word ".repeat(80)));
    let stopped = stopped_usage(WireFamilyId::AnthropicMessages, &records).await;
    assert_eq!(output(&stopped), (Some(100), vec!["output_tokens"]));
    assert_eq!(stopped.usage.input_tokens, Some(31));
    assert_eq!(stopped.usage.cached_input_tokens, Some(9));

    records.push(serde_json::json!({"type":"message_delta","delta":{},
        "usage":{"output_tokens":120}}));
    let counted = stopped_usage(WireFamilyId::AnthropicMessages, &records).await;
    assert_eq!(output(&counted), (Some(120), vec![]));

    records.push(text("12345678"));
    let beyond = stopped_usage(WireFamilyId::AnthropicMessages, &records).await;
    assert_eq!(output(&beyond), (Some(122), vec!["output_tokens"]));
}

#[tokio::test]
async fn a_stopped_chat_stream_adds_what_its_running_count_has_not_reached() {
    let chunk = |delta: serde_json::Value, usage: serde_json::Value| serde_json::json!({"id":"m","choices":[{"index":0,"delta":delta}],"usage":usage});
    let usage = |output: u64| serde_json::json!({"prompt_tokens":31,"completion_tokens":output});
    let null = serde_json::Value::Null;
    let mut records = vec![chunk(serde_json::json!({"role":"assistant"}), usage(0))];
    let began = stopped_usage(WireFamilyId::OpenAiChat, &records).await;
    assert_eq!(output(&began), (None, vec![]));
    assert_eq!(began.usage.input_tokens, Some(31));

    records.push(chunk(
        serde_json::json!({"content":"12345678"}),
        null.clone(),
    ));
    let early = stopped_usage(WireFamilyId::OpenAiChat, &records).await;
    assert_eq!(output(&early), (Some(2), vec!["output_tokens"]));

    // A count includes the text of its own chunk.
    records.push(chunk(serde_json::json!({"content":"counted"}), usage(7)));
    let counted = stopped_usage(WireFamilyId::OpenAiChat, &records).await;
    assert_eq!(output(&counted), (Some(7), vec![]));

    records.push(chunk(serde_json::json!({"content":"12345678"}), null));
    let beyond = stopped_usage(WireFamilyId::OpenAiChat, &records).await;
    assert_eq!(output(&beyond), (Some(9), vec!["output_tokens"]));
}

#[tokio::test]
async fn a_stopped_google_stream_estimates_the_thinking_its_count_leaves_out() {
    let chunk = |thought: bool, usage: serde_json::Value| {
        serde_json::json!({"usageMetadata":usage,"candidates":[{"content":{"role":"model",
            "parts":[{"text":"12345678","thought":thought}]}}]})
    };
    let mut records = vec![
        chunk(true, serde_json::json!({"promptTokenCount":31})),
        chunk(
            false,
            serde_json::json!({"promptTokenCount":31,"candidatesTokenCount":3}),
        ),
    ];
    for (reported, estimated, reasoning) in [
        (
            (Some(5), Some(2)),
            vec!["output_tokens", "reasoning_tokens"],
            false,
        ),
        ((Some(9), Some(6)), vec![], true),
    ] {
        if reasoning {
            records.push(chunk(
                true,
                serde_json::json!({"promptTokenCount":31,"candidatesTokenCount":3,
                    "thoughtsTokenCount":6}),
            ));
        }
        let stopped = stopped_usage(WireFamilyId::Gemini, &records).await;
        let enveloped: Vec<_> = records
            .iter()
            .map(|record| serde_json::json!({"response":record}))
            .collect();
        let codeassist = stopped_usage(WireFamilyId::GoogleCodeAssist, &enveloped).await;
        assert_eq!(stopped, codeassist);
        assert_eq!(
            (stopped.usage.output_tokens, stopped.usage.reasoning_tokens),
            reported
        );
        assert_eq!(stopped.estimated, estimated);
    }
}
