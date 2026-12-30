//! Request bytes of persistent runs on both routes, built from frozen configs and recorded
//! content as a resume reads them, and the pieces they are built from. The timing items are
//! OpenAI's samples from its persistent-reasoning guide ("Read timing items"), since no live
//! reply has been captured yet.

use super::*;
use crate::families::{openai_responses_chatgpt_frozen_config, openai_responses_frozen_config};
use crate::wire::WireFamily;
use broca_protocol::content::{
    ContentBlock, EncryptedReasoningFormat, Message, Role, ToolCall, ToolOutput, ToolResult,
};
use broca_protocol::ids::ToolCallId;
use broca_protocol::request::CallOptions;

/// OpenAI's sample timing items (persistent-reasoning guide, "Read timing items").
const GUIDE_DEADLINE: &str = r#"{"type":"reasoning_deadline","id":"rd_1","deadline":"2026-12-08T14:00:00Z","reason":"activated"}"#;
const GUIDE_REMINDER: &str =
    r#"{"type":"current_time_reminder","id":"ctr_1","current_time":"2026-12-07T14:00:00Z"}"#;
const GUIDE_CLOCK_CALL: &str = r#"{"type":"clock_call","id":"cc_1","call_id":"call_1"}"#;
const GUIDE_CLOCK_OUTPUT: &str = r#"{"type":"clock_call_output","id":"cco_1","call_id":"call_1","output":"2026-12-07T14:20:00Z"}"#;

fn text(text: &str) -> ContentBlock {
    ContentBlock::Text { text: text.into() }
}

fn item(data: &str, format: EncryptedReasoningFormat) -> ContentBlock {
    ContentBlock::ProviderItem {
        data: data.into(),
        provider_format: format,
    }
}

fn call(id: &str, name: &str, input: &str) -> ContentBlock {
    ContentBlock::ToolCall(ToolCall {
        tool_call_id: ToolCallId(id.into()),
        tool_name: name.into(),
        input: broca_protocol::json::Json::from_text(input).unwrap(),
        thought_signature: None,
        provider_state: None,
    })
}

fn result(id: &str, output: &str) -> ContentBlock {
    ContentBlock::ToolResult(ToolResult {
        tool_call_id: ToolCallId(id.into()),
        output: ToolOutput::Text {
            text: output.into(),
        },
        cut: None,
        provider_error_code: None,
        refused: false,
        is_error: false,
    })
}

/// A prompt as the run loop hands it over: each message carries its conversation position.
fn prompt(messages: Vec<Message>) -> CallOptions {
    let mut opts = CallOptions::new(messages);
    for (position, message) in opts.prompt.iter_mut().enumerate() {
        message.ordinal = Some(position as u64);
    }
    opts
}

fn api_frozen() -> FrozenRenderConfig {
    let mut frozen = openai_responses_frozen_config("gpt-6.3-astra");
    assert!(freeze(
        &mut frozen,
        PersistentReasoning::Api {
            deadline: API_DEADLINE.into()
        }
    ));
    frozen
}

fn chatgpt_mode() -> ChatgptPersistent {
    ChatgptPersistent {
        instructions: "Track the requested duration.".into(),
        turn_budget: TurnBudget {
            instructions: "Check the clock before reporting completion.".into(),
            deadline_template: "Finish by {{ deadline }}.".into(),
            budget_seconds: 86_400,
            refresh_interval_seconds: Some(43_200),
        },
        reminder_interval_seconds: 1,
        // 2026-06-17 17:34:15 UTC, the start of Codex's own persistent scenario.
        budget_start_ms: 1_781_717_655_000,
    }
}

fn chatgpt_frozen() -> FrozenRenderConfig {
    let mut frozen = openai_responses_chatgpt_frozen_config("gpt-6.3-astra");
    assert!(freeze(
        &mut frozen,
        PersistentReasoning::Chatgpt(chatgpt_mode())
    ));
    frozen
}

fn body(family: &dyn WireFamily, frozen: &FrozenRenderConfig, opts: &CallOptions) -> Value {
    serde_json::from_slice(&family.render(frozen, opts)).unwrap()
}

#[test]
fn times_print_as_codex_prints_them_and_rfc3339_reads_back() {
    let start = chatgpt_mode().budget_start_ms;
    assert_eq!(format_utc(start), "2026-06-17 17:34:15 UTC");
    assert_eq!(format_utc(start + 999), "2026-06-17 17:34:15 UTC");
    assert_eq!(format_utc(0), "1970-01-01 00:00:00 UTC");
    assert_eq!(format_utc(951_782_400_000), "2000-02-29 00:00:00 UTC");
    assert_eq!(parse_rfc3339_ms("2026-06-17T17:34:15Z"), Some(start));
    assert_eq!(
        parse_rfc3339_ms("2026-06-17T17:34:15.250Z"),
        Some(start + 250)
    );
    assert_eq!(parse_rfc3339_ms("2026-06-17T19:34:15+02:00"), Some(start));
    for bad in [
        "",
        "2026-06-17",
        "2026-13-17T17:34:15Z",
        "2026-06-17T17:34:15",
        "soon",
    ] {
        assert_eq!(parse_rfc3339_ms(bad), None, "{bad}");
    }
    assert_eq!(
        reasoning_deadline_ms(GUIDE_DEADLINE),
        Ok(Some(1_796_738_400_000))
    );
    assert_eq!(reasoning_deadline_ms(GUIDE_REMINDER), Ok(None));
    assert_eq!(
        reasoning_deadline_ms(r#"{"type":"reasoning_deadline","id":"rd_9","deadline":"tomorrow"}"#),
        Err("rd_9".into())
    );
}

#[test]
fn codex_texts_are_byte_exact() {
    let mode = chatgpt_mode();
    assert_eq!(
        mode_instructions_text(&mode.instructions, false),
        "<persistent_mode>\nTrack the requested duration.\n</persistent_mode>"
    );
    assert_eq!(
        mode_instructions_text("New.", true),
        "<persistent_mode>\nThese persistent-mode instructions replace all previously provided persistent-mode instructions.\n\nNew.\n</persistent_mode>"
    );
    assert_eq!(
        turn_budget_text(&mode.turn_budget, mode.budget_start_ms),
        "<developer_instructions>Check the clock before reporting completion.</developer_instructions>\n\nFinish by 2026-06-18 17:34:15 UTC."
    );
    assert_eq!(
        renewal_text(&mode.turn_budget, mode.budget_start_ms + 43_200_000),
        "<developer_instructions>Finish by 2026-06-19 05:34:15 UTC. This replaces the previous task deadline.</developer_instructions>"
    );
    assert_eq!(
        time_reminder_text(mode.budget_start_ms),
        "<current_time_reminder>It is 2026-06-17 17:34:15 UTC.</current_time_reminder>"
    );
    assert_eq!(
        sleep_output(43_199_000, false),
        "Wall time: 43199.0000 seconds\nSleep completed."
    );
    assert_eq!(
        sleep_output(1_500, true),
        "Wall time: 1.5000 seconds\nSleep interrupted by new input."
    );
    assert_eq!(
        sleep_range_error(),
        "duration_ms must be between 1 and 43200000"
    );
    assert_eq!(
        resolve_instructions(
            "  Say it{{ approval_request_channel }} with {{ async_message_tool }}.\n",
            ASYNC_MESSAGE_TOOL
        ),
        "Say it with functions.send_user_message_async."
    );
    assert_eq!(
        serde_json::to_string(&chatgpt_clock_tools()).unwrap(),
        r#"{"description":"Tools for reading and waiting on time.","name":"clock","tools":[{"description":"Return the current time in UTC.","name":"curr_time","parameters":{"additionalProperties":false,"properties":{},"type":"object"},"strict":false,"type":"function"},{"description":"Pause execution for a specified duration. The sleep ends early when new input arrives for the active turn. Returns the elapsed wall-clock time.","name":"sleep","parameters":{"additionalProperties":false,"properties":{"duration_ms":{"description":"How long to sleep in milliseconds. Must be between 1 and 43200000.","type":"number"}},"required":["duration_ms"],"type":"object"},"strict":false,"type":"function"}],"type":"namespace"}"#
    );
}

#[test]
fn sleep_input_is_read_as_codex_reads_it() {
    for (input, expected) in [
        (json!({"duration_ms": 1000}), Some(1000)),
        (json!({"duration_ms": 1000.0}), Some(1000)),
        (
            json!({"duration_ms": MAX_SLEEP_DURATION_MS}),
            Some(MAX_SLEEP_DURATION_MS),
        ),
        (json!({"duration_ms": 0}), None),
        (json!({"duration_ms": MAX_SLEEP_DURATION_MS + 1}), None),
        (json!({"duration_ms": 1.5}), None),
        (json!({"duration_ms": 10, "extra": 1}), None),
        (json!({}), None),
    ] {
        assert_eq!(sleep_duration_ms(&input), expected, "{input}");
    }
}

#[test]
fn reminders_and_renewals_fall_due_as_in_codex() {
    let mode = chatgpt_mode();
    let start = mode.budget_start_ms;
    // The first request gets a reminder; one a second later gets another.
    assert_eq!(
        chatgpt_due(&mode, start, None, start),
        [DueMessage::TimeReminder(time_reminder_text(start))]
    );
    assert!(chatgpt_due(&mode, start, Some(start), start + 999).is_empty());
    assert_eq!(
        chatgpt_due(&mode, start, Some(start), start + 1_000).len(),
        1
    );
    // Twelve hours in, the reminder comes first, then one fresh budget from now.
    let later = start + 43_200_000;
    assert_eq!(
        chatgpt_due(&mode, start, Some(later - 5_000), later),
        [
            DueMessage::TimeReminder(time_reminder_text(later)),
            DueMessage::DeadlineRenewal(renewal_text(&mode.turn_budget, later)),
        ]
    );
    let fixed = ChatgptPersistent {
        turn_budget: TurnBudget {
            refresh_interval_seconds: Some(0),
            ..mode.turn_budget.clone()
        },
        ..mode.clone()
    };
    assert_eq!(
        chatgpt_due(&fixed, start, Some(later), later + 2_000).len(),
        1
    );
}

#[test]
fn only_a_responses_family_freezes_the_mode_at_its_persistent_renderer() {
    let mut chat = crate::families::openai_chat_frozen_config("gpt-test");
    let before = chat.clone();
    assert!(!freeze(
        &mut chat,
        PersistentReasoning::Api {
            deadline: API_DEADLINE.into()
        }
    ));
    assert_eq!(chat, before);
    let mut api = openai_responses_frozen_config("gpt-test");
    assert!(!freeze(
        &mut api,
        PersistentReasoning::Chatgpt(chatgpt_mode())
    ));
    let api = api_frozen();
    assert_eq!(api.renderer_version, RESPONSES_PERSISTENT_RENDERER_VERSION);
    assert!(crate::families::reproduces_renderer_version(
        WireFamilyId::OpenAiResponses,
        RESPONSES_PERSISTENT_RENDERER_VERSION
    ));
    let chatgpt = chatgpt_frozen();
    assert_eq!(
        chatgpt.renderer_version,
        CHATGPT_PERSISTENT_RENDERER_VERSION
    );
    assert_eq!(chatgpt.reasoning_effort.as_deref(), Some("disabled"));
    assert!(crate::families::reproduces_renderer_version(
        WireFamilyId::OpenAiResponsesChatgpt,
        CHATGPT_PERSISTENT_RENDERER_VERSION
    ));
    // A config carrying the member at another version renders as a non-persistent run.
    let mut stray = openai_responses_frozen_config("gpt-test");
    stray.persistent_reasoning = api.persistent_reasoning.clone();
    assert!(mode(&stray).is_none());
}

#[test]
fn the_frozen_member_round_trips_and_is_absent_on_every_other_config() {
    for frozen in [api_frozen(), chatgpt_frozen()] {
        let blob = serde_json::to_value(&frozen).unwrap();
        assert!(blob
            .get(FrozenRenderConfig::PERSISTENT_REASONING_MEMBER)
            .is_some());
        let decoded: FrozenRenderConfig = serde_json::from_value(blob.clone()).unwrap();
        assert_eq!(decoded, frozen);
        assert_eq!(serde_json::to_value(&decoded).unwrap(), blob);
    }
    for family in [
        WireFamilyId::AnthropicMessages,
        WireFamilyId::OpenAiChat,
        WireFamilyId::OpenAiResponses,
        WireFamilyId::Gemini,
        WireFamilyId::BedrockConverse,
        WireFamilyId::GoogleCodeAssist,
        WireFamilyId::OpenAiResponsesChatgpt,
    ] {
        let frozen = crate::families::frozen_config_for_family(family, "model");
        let blob = serde_json::to_value(&frozen).unwrap();
        assert!(
            blob.get(FrozenRenderConfig::PERSISTENT_REASONING_MEMBER)
                .is_none(),
            "{family:?}"
        );
        assert_ne!(
            Some(frozen.renderer_version),
            renderer_version(family),
            "{family:?} keeps its own renderer version"
        );
    }
    assert_eq!(
        serde_json::to_value(api_frozen()).unwrap()["persistent_reasoning"],
        json!({"route": "api", "deadline": "24h"})
    );
}

/// A persistent API-key run's request: the deadline instead of an effort, OpenAI's clock after
/// the run's tools, the stored timing items in reply order, and the renewal recorded after the
/// tool results.
#[test]
fn api_key_request_golden() {
    let frozen = api_frozen();
    let format = EncryptedReasoningFormat::OpenAiResponses;
    let mut assistant = Message::new(
        Role::Assistant,
        vec![
            item(GUIDE_DEADLINE, format),
            item(GUIDE_REMINDER, format),
            item(GUIDE_CLOCK_CALL, format),
            item(GUIDE_CLOCK_OUTPUT, format),
            call("call_2", "read", r#"{"path":"a.txt"}"#),
        ],
    );
    assistant.origin = None;
    let mut opts = prompt(vec![
        Message::new(Role::System, vec![text("rules")]),
        Message::new(Role::User, vec![text("Wait for the build.")]),
        assistant,
        Message::new(Role::Tool, vec![result("call_2", "done")]),
    ]);
    opts.tools = std::sync::Arc::new(vec![broca_protocol::request::Tool {
        name: "read".into(),
        description: "Read a file.".into(),
        input_schema: broca_protocol::json::Json::from_text(r#"{"type":"object"}"#).unwrap(),
        module: None,
        execution_mode: Default::default(),
        reply: None,
    }]);
    let renewed = notes_view(
        &opts,
        [(4, api_renewal_item(API_DEADLINE))],
        frozen.family_id,
    )
    .expect("a note in the prompt");
    let family = crate::families::openai_responses::OpenAiResponses;
    let got = body(&family, &frozen, &renewed);
    let expected = json!({
        "model": "gpt-6.3-astra",
        "stream": true,
        "max_output_tokens": frozen.max_output_tokens,
        "instructions": "rules",
        "reasoning": {"experimental": {"persistent": {"deadline": "24h"}}},
        "include": ["reasoning.encrypted_content"],
        "tool_choice": "auto",
        "input": [
            {"type": "message", "role": "user", "content": "Wait for the build."},
            serde_json::from_str::<Value>(GUIDE_DEADLINE).unwrap(),
            serde_json::from_str::<Value>(GUIDE_REMINDER).unwrap(),
            serde_json::from_str::<Value>(GUIDE_CLOCK_CALL).unwrap(),
            serde_json::from_str::<Value>(GUIDE_CLOCK_OUTPUT).unwrap(),
            {"type": "function_call", "call_id": "call_2", "name": "read", "arguments": "{\"path\":\"a.txt\"}"},
            {"type": "function_call_output", "call_id": "call_2", "output": "done"},
            {"type": "configuration_update", "reasoning": {"experimental": {"persistent": {"deadline": "24h"}}}},
        ],
        "tools": [
            {"type": "function", "name": "read", "description": "Read a file.", "parameters": {"type": "object"}},
            {"type": "clock"},
        ],
    });
    assert_eq!(
        got,
        expected,
        "{}",
        serde_json::to_string_pretty(&got).unwrap()
    );
    // The same records render the same bytes again, as a resume renders them.
    assert_eq!(
        family.render(&frozen, &renewed),
        family.render(&api_frozen(), &renewed)
    );
}

/// A persistent ChatGPT run's request: `effort: "disabled"`, the recorded developer messages in
/// place, the clock namespace after the run's tools, a namespaced clock call and Codex's
/// content-list answer for `curr_time`.
#[test]
fn chatgpt_request_golden() {
    let frozen = chatgpt_frozen();
    let mode = chatgpt_mode();
    let start = mode.budget_start_ms;
    let opts = prompt(vec![
        Message::new(Role::System, vec![text("rules")]),
        Message::new(Role::User, vec![text("Wait a full day.")]),
        Message::new(
            Role::Assistant,
            vec![
                call("call_1", CURR_TIME_TOOL, "{}"),
                call("call_2", SLEEP_TOOL, r#"{"duration_ms":1000}"#),
            ],
        ),
        Message::new(
            Role::Tool,
            vec![
                result("call_1", &current_time_sentence(start + 60_000)),
                result("call_2", &sleep_output(1_000, false)),
            ],
        ),
    ]);
    let notes = [
        (
            1,
            developer_message(&mode_instructions_text(&mode.instructions, false)),
        ),
        (
            1,
            developer_message(&turn_budget_text(&mode.turn_budget, start)),
        ),
        (2, developer_message(&time_reminder_text(start))),
        (4, developer_message(&time_reminder_text(start + 61_000))),
    ];
    let view = notes_view(&opts, notes, frozen.family_id).expect("notes in the prompt");
    let family = crate::families::openai_responses_chatgpt::OpenAiResponsesChatgpt;
    let got = body(&family, &frozen, &view);
    let input = got["input"].as_array().unwrap();
    let texts: Vec<String> = input
        .iter()
        .map(|item| match item["type"].as_str() {
            Some("message") => format!(
                "{}:{}",
                item["role"].as_str().unwrap(),
                item["content"][0]["text"]
                    .as_str()
                    .or(item["content"].as_str())
                    .unwrap()
            ),
            _ => serde_json::to_string(item).unwrap(),
        })
        .collect();
    assert_eq!(
        texts,
        [
            "developer:<persistent_mode>\nTrack the requested duration.\n</persistent_mode>".to_owned(),
            "developer:<developer_instructions>Check the clock before reporting completion.</developer_instructions>\n\nFinish by 2026-06-18 17:34:15 UTC.".into(),
            "user:Wait a full day.".into(),
            "developer:<current_time_reminder>It is 2026-06-17 17:34:15 UTC.</current_time_reminder>".into(),
            r#"{"arguments":"{}","call_id":"call_1","name":"curr_time","namespace":"clock","type":"function_call"}"#.into(),
            r#"{"arguments":"{\"duration_ms\":1000}","call_id":"call_2","name":"sleep","namespace":"clock","type":"function_call"}"#.into(),
            r#"{"call_id":"call_1","output":[{"text":"It is 2026-06-17 17:35:15 UTC.","type":"input_text"}],"type":"function_call_output"}"#.into(),
            "{\"call_id\":\"call_2\",\"output\":\"Wall time: 1.0000 seconds\\nSleep completed.\",\"type\":\"function_call_output\"}".into(),
            "developer:<current_time_reminder>It is 2026-06-17 17:35:16 UTC.</current_time_reminder>".into(),
        ],
        "{}",
        serde_json::to_string_pretty(&got).unwrap()
    );
    assert_eq!(got["reasoning"]["effort"], "disabled");
    let tools = got["tools"].as_array().unwrap();
    assert_eq!(tools.last().unwrap(), &chatgpt_clock_tools());
    // The whole body is pinned too, so any later change to it is seen here.
    let golden = include_str!("tests_chatgpt_golden.json").trim_end();
    assert_eq!(
        String::from_utf8(family.render(&frozen, &view)).unwrap(),
        golden,
        "regenerate tests_chatgpt_golden.json only for a change this test names"
    );
}

#[test]
fn a_persistent_request_never_goes_out_without_its_clock() {
    // No tools of the run's own, and a static tool list replacing the rendered ones.
    let opts = prompt(vec![Message::new(Role::User, vec![text("hi")])]);
    let api = body(
        &crate::families::openai_responses::OpenAiResponses,
        &api_frozen(),
        &opts,
    );
    assert_eq!(api["tools"], json!([{"type": "clock"}]));
    let mut replaced = api_frozen();
    replaced.static_options = json!({"tools": [{"type": "web_search"}]});
    let api = body(
        &crate::families::openai_responses::OpenAiResponses,
        &replaced,
        &opts,
    );
    assert_eq!(
        api["tools"],
        json!([{"type": "web_search"}, {"type": "clock"}])
    );
    let chatgpt = body(
        &crate::families::openai_responses_chatgpt::OpenAiResponsesChatgpt,
        &chatgpt_frozen(),
        &opts,
    );
    assert_eq!(
        chatgpt["tools"].as_array().unwrap().last(),
        Some(&chatgpt_clock_tools())
    );
}

#[test]
fn notes_land_after_their_message_in_record_order_and_skip_missing_messages() {
    let opts = prompt(vec![
        Message::new(Role::User, vec![text("a")]),
        Message::new(Role::Assistant, vec![text("b")]),
    ]);
    let view = notes_view(
        &opts,
        [
            (1, json!({"n": 1})),
            (0, json!({"n": 0})),
            (1, json!({"n": 2})),
            (9, json!({"n": 9})),
        ],
        WireFamilyId::OpenAiResponses,
    )
    .unwrap();
    let order: Vec<String> = view
        .prompt
        .iter()
        .map(|message| match &message.content[0] {
            ContentBlock::Text { text } => text.to_string(),
            ContentBlock::ProviderItem { data, .. } => data.to_string(),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(order, [r#"{"n":0}"#, "a", r#"{"n":1}"#, r#"{"n":2}"#, "b"]);
    assert!(notes_view(&opts, [(1, json!({}))], WireFamilyId::OpenAiChat).is_none());
}

#[test]
fn models_endpoint_texts_are_read_as_codex_reads_them() {
    let models = json!({"models": [
        {"slug": "gpt-6.3-astra", "model_messages": {
            "persistent_instructions": "Follow up{{ approval_request_channel }}.",
            "persistent_turn_budget": {
                "instructions": "Check the clock.",
                "deadline_template": "Finish by {{ deadline }}.",
                "budget_seconds": 86400,
                "refresh_interval_seconds": 43200
            }
        }},
        {"slug": "gpt-6.3-astra-default-text", "model_messages": {
            "persistent_turn_budget": {
                "instructions": "x", "deadline_template": "y", "budget_seconds": 60
            }
        }},
        {"slug": "gpt-other", "model_messages": {}}
    ]});
    let texts = served_persistent_texts(&models, "gpt-6.3-astra").unwrap();
    assert!(!texts.vendored_instructions);
    let frozen = texts.freeze(5_000);
    assert_eq!(frozen.instructions, "Follow up.");
    assert_eq!(frozen.turn_budget.refresh_interval_seconds(), Some(43_200));
    assert_eq!(frozen.budget_start_ms, 5_000);
    assert_eq!(frozen.reminder_interval_seconds, 1);
    let built_in = served_persistent_texts(&models, "gpt-6.3-astra-default-text").unwrap();
    assert_eq!(
        built_in.instructions_template,
        CODEX_PERSISTENT_INSTRUCTIONS
    );
    assert!(built_in.vendored_instructions);
    assert!(built_in
        .freeze(0)
        .instructions
        .starts_with("## Proactivity"));
    assert!(!built_in.freeze(0).instructions.contains("{{"));
    assert!(served_persistent_texts(&models, "gpt-other")
        .unwrap_err()
        .contains("persistent_turn_budget"));
    assert!(served_persistent_texts(&models, "gpt-missing").is_err());
    assert_eq!(
        chatgpt_models_url("https://chatgpt.com/backend-api/codex/"),
        "https://chatgpt.com/backend-api/codex/models?client_version=0.179.0"
    );
}

#[test]
fn the_models_cache_keeps_an_answer_per_sign_in_for_five_minutes() {
    let cache = ChatgptModelsCache::default();
    let now = SleepAwareInstant::now();
    cache.put("cred-1", now, json!({"models": []}));
    assert!(cache
        .get("cred-1", now + std::time::Duration::from_secs(299))
        .is_some());
    assert!(cache.get("cred-2", now).is_none());
    assert!(cache
        .get("cred-1", now + CHATGPT_MODELS_CACHE_TTL)
        .is_none());
    // An expired answer still stands in for up to a day, never longer.
    assert_eq!(
        cache.last("cred-1", now + CHATGPT_MODELS_CACHE_TTL),
        Some(json!({"models": []}))
    );
    assert_eq!(cache.last("cred-1", now + CHATGPT_MODELS_STALE_AFTER), None);
    assert_ne!(
        chatgpt_models_cache_key("cred-1", "https://a.invalid/models"),
        chatgpt_models_cache_key("cred-1", "https://b.invalid/models")
    );
    // Two sign-ins never share an answer, even on one account.
    assert_ne!(
        chatgpt_models_cache_key("chatgpt:openai/one", "https://a.invalid/models"),
        chatgpt_models_cache_key("chatgpt:openai/two", "https://a.invalid/models")
    );
}

/// The cache holds at most its bound, dropping the least recently used answer, and drops
/// answers older than a day when it keeps a new one.
#[test]
fn the_models_cache_is_bounded() {
    let cache = ChatgptModelsCache::default();
    let start = SleepAwareInstant::now();
    let at = |seconds: u64| start + std::time::Duration::from_secs(seconds);
    for n in 0..CHATGPT_MODELS_CACHE_ENTRIES as u64 {
        cache.put(&format!("cred-{n}"), at(n), json!(n));
    }
    // The oldest entry was used last, so the second oldest goes when one more is kept.
    assert!(cache.get("cred-0", at(100)).is_some());
    cache.put("cred-new", at(101), json!("new"));
    assert_eq!(cache.len(), CHATGPT_MODELS_CACHE_ENTRIES);
    assert!(cache.last("cred-0", at(102)).is_some());
    assert!(cache.last("cred-1", at(102)).is_none());
    // A day later, keeping one answer drops every older one.
    cache.put(
        "cred-late",
        at(101) + CHATGPT_MODELS_STALE_AFTER,
        json!("late"),
    );
    assert_eq!(cache.len(), 1);
}

/// A turn budget that doesn't read is refused without quoting what the endpoint sent.
#[test]
fn a_malformed_budget_is_refused_without_echoing_it() {
    let models = json!({"models": [{"slug": "gpt-6.3-astra", "model_messages": {
        "persistent_turn_budget": {"instructions": "x", "deadline_template": "y",
                                   "budget_seconds": "SENTINEL-7f3a"}
    }}]});
    let refusal = served_persistent_texts(&models, "gpt-6.3-astra").unwrap_err();
    assert!(!refusal.contains("SENTINEL"), "{refusal}");
    assert!(refusal.contains("persistent_turn_budget"), "{refusal}");
}

/// Serves one HTTP answer per connection, each `(status line, extra headers, body)` in turn.
#[cfg(feature = "live")]
async fn answering(answers: Vec<(&'static str, &'static str, &'static str)>) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        for (status, headers, body) in answers {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = vec![0; 4096];
            let _ = socket.read(&mut request).await;
            let reply = format!(
                "HTTP/1.1 {status}\r\ncontent-type: application/json\r\n{headers}content-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(reply.as_bytes()).await.unwrap();
        }
    });
    format!("http://{address}/models")
}

/// A read that fails falls back to the last answer kept for the same sign-in and URL, up to a
/// day old; with none, the failure says how long a 429 asked callers to wait. A sign-in the
/// endpoint rejects never falls back.
#[cfg(feature = "live")]
#[tokio::test]
async fn an_unreadable_endpoint_falls_back_to_the_last_answer_kept() {
    let client = crate::build_provider_http_client();
    let cache = ChatgptModelsCache::default();
    let url = answering(vec![
        ("503 Service Unavailable", "", "{}"),
        ("429 Too Many Requests", "retry-after: 7\r\n", "{}"),
        ("401 Unauthorized", "", "{}"),
        ("403 Forbidden", "", "{}"),
        ("503 Service Unavailable", "", "{}"),
    ])
    .await;
    let kept = json!({"models": [{"slug": "kept"}]});
    cache.put(
        &chatgpt_models_cache_key("cred", &url),
        SleepAwareInstant::now(),
        kept.clone(),
    );
    broca_core::clock::pretend_sleep(CHATGPT_MODELS_CACHE_TTL * 2);
    let answer = read_chatgpt_models(&client, &url, &[], "cred", &cache).await;
    assert_eq!(answer, Ok(kept));
    let failure = read_chatgpt_models(&client, &url, &[], "other", &cache)
        .await
        .unwrap_err();
    assert_eq!(failure.retry_after_secs, Some(7));
    assert!(failure.message.contains("429"), "{}", failure.message);
    assert!(!failure.auth_rejected);
    for status in ["401", "403"] {
        let failure = read_chatgpt_models(&client, &url, &[], "cred", &cache)
            .await
            .unwrap_err();
        assert!(failure.auth_rejected, "{status}: {}", failure.message);
        assert!(failure.message.contains(status), "{}", failure.message);
    }
    // The rejection dropped the kept answer: a later failure finds nothing to stand in.
    let failure = read_chatgpt_models(&client, &url, &[], "cred", &cache)
        .await
        .unwrap_err();
    assert!(failure.message.contains("503"), "{}", failure.message);
}

/// ChatGPT changed its answer while the computer slept. The first read after the wake asks for it,
/// and an answer that is more than a day old by then doesn't stand in for one that fails.
#[cfg(feature = "live")]
#[tokio::test]
async fn a_sleep_ages_the_answer_kept() {
    let client = crate::build_provider_http_client();
    let cache = ChatgptModelsCache::default();
    let url = answering(vec![
        ("200 OK", "", r#"{"models":["evening"]}"#),
        ("200 OK", "", r#"{"models":["morning"]}"#),
        ("503 Service Unavailable", "", "{}"),
    ])
    .await;
    for _ in 0..2 {
        let read = read_chatgpt_models(&client, &url, &[], "cred", &cache).await;
        assert_eq!(read, Ok(json!({"models": ["evening"]})));
    }
    broca_core::clock::pretend_sleep(std::time::Duration::from_secs(8 * 60 * 60));
    let read = read_chatgpt_models(&client, &url, &[], "cred", &cache).await;
    assert_eq!(read, Ok(json!({"models": ["morning"]})));
    broca_core::clock::pretend_sleep(CHATGPT_MODELS_STALE_AFTER);
    let failure = read_chatgpt_models(&client, &url, &[], "cred", &cache).await;
    assert!(failure.unwrap_err().message.contains("503"));
}

#[cfg(feature = "live")]
struct HeldBack(broca_protocol::ProviderError);

#[cfg(feature = "live")]
#[async_trait::async_trait]
impl broca_core::provider::BeforeAttempt for HeldBack {
    async fn check(&self) -> Result<(), broca_protocol::ProviderError> {
        Err(self.0.clone())
    }
}

/// A read that the client's check holds back sends nothing. As with an endpoint that can't be
/// read, the last answer kept stands in and stays kept. With none, the failure carries the
/// check's error. A fresh answer needs no request, so the check isn't asked.
#[cfg(feature = "live")]
#[tokio::test]
async fn a_read_held_back_by_the_check_falls_back_like_an_unreadable_endpoint() {
    let held: broca_protocol::ProviderError = serde_json::from_value(json!({
        "class": "transient", "message": "Held back.", "provider_code": "catalog_withdrawn",
    }))
    .unwrap();
    let check = std::sync::Arc::new(HeldBack(held.clone()));
    let client = crate::build_provider_http_client().with_send_check(check);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/models", listener.local_addr().unwrap());
    let cache = ChatgptModelsCache::default();
    let key = |credential: &str| chatgpt_models_cache_key(credential, &url);
    let kept = json!({"models": [{"slug": "kept"}]});
    cache.put(&key("stale"), SleepAwareInstant::now(), kept.clone());
    broca_core::clock::pretend_sleep(CHATGPT_MODELS_CACHE_TTL * 2);
    cache.put(&key("fresh"), SleepAwareInstant::now(), kept.clone());
    for credential in ["stale", "stale", "fresh"] {
        let answer = read_chatgpt_models(&client, &url, &[], credential, &cache).await;
        assert_eq!(answer, Ok(kept.clone()), "{credential}");
    }
    let failure = read_chatgpt_models(&client, &url, &[], "none", &cache).await;
    let expected = broca_core::provider::ModelsReadFailure {
        message: "Held back.".into(),
        retry_after_secs: None,
        auth_rejected: false,
        withheld: Some(Box::new(held)),
    };
    assert_eq!(failure, Err(expected));
    let connected = tokio::time::timeout(std::time::Duration::ZERO, listener.accept()).await;
    assert!(connected.is_err(), "no connection was made");
}

/// A run holding no credential never asks the endpoint.
#[cfg(feature = "live")]
#[tokio::test]
async fn a_run_without_a_credential_reads_nothing() {
    let client = crate::build_provider_http_client();
    let frozen = crate::families::openai_responses_chatgpt_frozen_config("gpt-6.3-astra");
    let signed_in =
        crate::wire::AuthHandle::Headers(vec![("authorization".into(), "Bearer t".into())]);
    for (auth, credential) in [
        (crate::wire::AuthHandle::Headers(Vec::new()), "cred"),
        (signed_in, ""),
    ] {
        let failure = read_for_run(&frozen, &auth, &Default::default(), &client, credential)
            .await
            .unwrap()
            .unwrap_err();
        assert!(failure.auth_rejected, "{}", failure.message);
    }
}

fn stream(
    normalizer: &mut dyn crate::wire::StreamNormalizer,
    events: &[String],
) -> Vec<broca_protocol::provider::NormalizedEvent> {
    let mut out = Vec::new();
    for event in events {
        out.extend(
            normalizer
                .push(format!("data: {event}\n\n").as_bytes())
                .unwrap(),
        );
    }
    out.extend(normalizer.finish().unwrap());
    out
}

fn assistant(
    events: &[broca_protocol::provider::NormalizedEvent],
) -> &broca_protocol::AssistantMessage {
    events
        .iter()
        .find_map(|event| match event {
            broca_protocol::provider::NormalizedEvent::Control(
                broca_protocol::provider::ProviderControl::AssistantMessage { message },
            ) => Some(message),
            _ => None,
        })
        .expect("an assistant message")
}

fn done(index: u64, item: &str) -> String {
    format!(r#"{{"type":"response.output_item.done","output_index":{index},"item":{item}}}"#)
}

/// A persistent API-key reply keeps its timing items whole, in reply order, as provider items
/// (never as tool calls), and they render back byte for byte; a non-persistent run's reader
/// drops them as before.
#[test]
fn api_timing_items_are_stored_in_reply_order_and_replayed_unchanged() {
    let call = r#"{"type":"function_call","id":"fc_1","call_id":"call_2","name":"read","arguments":"{}","status":"completed"}"#;
    let events = [
        done(0, GUIDE_DEADLINE),
        done(1, GUIDE_REMINDER),
        done(2, GUIDE_CLOCK_CALL),
        done(3, GUIDE_CLOCK_OUTPUT),
        done(4, call),
        r#"{"type":"response.completed","response":{"id":"resp_1","status":"completed"}}"#.into(),
    ];
    let frozen = api_frozen();
    let family = crate::families::openai_responses::OpenAiResponses;
    let mut normalizer = family.normalizer(&frozen, broca_protocol::StepId(1));
    let out = stream(normalizer.as_mut(), &events);
    let message = assistant(&out);
    let format = EncryptedReasoningFormat::OpenAiResponses;
    assert_eq!(
        message.content[..4],
        [
            item(GUIDE_DEADLINE, format),
            item(GUIDE_REMINDER, format),
            item(GUIDE_CLOCK_CALL, format),
            item(GUIDE_CLOCK_OUTPUT, format),
        ]
    );
    assert_eq!(
        message.tool_calls().count(),
        1,
        "the clock call is not a tool call"
    );
    // Replayed in the next request exactly as they arrived.
    let mut replay = Message::new(Role::Assistant, message.content.clone());
    replay.origin = None;
    let opts = prompt(vec![Message::new(Role::User, vec![text("go")]), replay]);
    let input = body(&family, &frozen, &opts)["input"].clone();
    for (at, raw) in [
        GUIDE_DEADLINE,
        GUIDE_REMINDER,
        GUIDE_CLOCK_CALL,
        GUIDE_CLOCK_OUTPUT,
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(input[at + 1], serde_json::from_str::<Value>(raw).unwrap());
    }

    let plain = openai_responses_frozen_config("gpt-6.3-astra");
    let mut normalizer = family.normalizer(&plain, broca_protocol::StepId(1));
    let out = stream(normalizer.as_mut(), &events);
    assert!(!assistant(&out)
        .content
        .iter()
        .any(|block| matches!(block, ContentBlock::ProviderItem { .. })));
}

/// A timing item takes its place among the reply's live display parts, as opaque reasoning
/// does, so a part streamed after it carries the index it has in the stored content. A timing
/// item that arrives only at its end, after a later part streamed, resets the live parts and
/// streams them again at their stored indices.
#[test]
fn timing_items_hold_their_live_display_slot() {
    use broca_protocol::provider::NormalizedEvent;
    use broca_protocol::DisplayEvent;
    let added = |index: u64, item: &str| {
        format!(r#"{{"type":"response.output_item.added","output_index":{index},"item":{item}}}"#)
    };
    let message = r#"{"type":"message","id":"msg_1","role":"assistant","content":[]}"#;
    let text_delta = r#"{"type":"response.output_text.delta","item_id":"msg_1","output_index":1,"content_index":0,"delta":"done"}"#;
    let message_done = r#"{"type":"message","id":"msg_1","role":"assistant","status":"completed","content":[{"type":"output_text","text":"done","annotations":[]}]}"#;
    let completed =
        r#"{"type":"response.completed","response":{"id":"resp_1","status":"completed"}}"#;
    let family = crate::families::openai_responses::OpenAiResponses;
    let run = |events: &[String]| {
        let mut normalizer = family.normalizer(&api_frozen(), broca_protocol::StepId(1));
        let out = stream(normalizer.as_mut(), events);
        let stored = assistant(&out)
            .content
            .iter()
            .position(|block| matches!(block, ContentBlock::Text { .. }))
            .expect("the reply's text") as u64;
        // The text's live part as a reader ends up with it: the last one sent for it, after
        // any reset.
        let live: Vec<Option<u64>> = out
            .iter()
            .filter_map(|event| match event {
                NormalizedEvent::Display(DisplayEvent::TextDelta { part, .. }) => Some(*part),
                _ => None,
            })
            .collect();
        let resets = out
            .iter()
            .filter(|event| matches!(event, NormalizedEvent::Display(DisplayEvent::DisplayReset)))
            .count();
        (stored, live, resets)
    };
    // Announced before the text: the text streams at its stored index, with no reset.
    let (stored, live, resets) = run(&[
        added(0, GUIDE_DEADLINE),
        done(0, GUIDE_DEADLINE),
        added(1, message),
        text_delta.into(),
        done(1, message_done),
        completed.into(),
    ]);
    assert_eq!(stored, 1);
    assert_eq!(live, [Some(1)]);
    assert_eq!(resets, 0);
    // Seen only at its end, after the text streamed: the text streams again at its index.
    let (stored, live, resets) = run(&[
        added(1, message),
        text_delta.into(),
        done(0, GUIDE_DEADLINE),
        done(1, message_done),
        completed.into(),
    ]);
    assert_eq!(stored, 1);
    assert_eq!(live.last(), Some(&Some(1)), "{live:?}");
    assert_eq!(resets, 1);
}

/// A ChatGPT persistent reply's call in the `clock` namespace is stored under its namespaced
/// name, which the runner serves and the request sends back with its namespace.
#[test]
fn chatgpt_clock_calls_are_named_by_namespace() {
    let events = [
        done(
            0,
            r#"{"type":"function_call","id":"fc_1","call_id":"call_1","name":"sleep","namespace":"clock","arguments":"{\"duration_ms\":5}"}"#,
        ),
        r#"{"type":"response.completed","response":{"id":"resp_1","status":"completed"}}"#.into(),
    ];
    let family = crate::families::openai_responses_chatgpt::OpenAiResponsesChatgpt;
    let mut normalizer = family.normalizer(&chatgpt_frozen(), broca_protocol::StepId(1));
    let out = stream(normalizer.as_mut(), &events);
    let names: Vec<_> = assistant(&out)
        .tool_calls()
        .map(|call| call.tool_name.clone())
        .collect();
    assert_eq!(names, [SLEEP_TOOL]);
    let plain = openai_responses_chatgpt_frozen_config("gpt-6.3-astra");
    let mut normalizer = family.normalizer(&plain, broca_protocol::StepId(1));
    let out = stream(normalizer.as_mut(), &events);
    let names: Vec<_> = assistant(&out)
        .tool_calls()
        .map(|call| call.tool_name.clone())
        .collect();
    assert_eq!(names, ["sleep"]);
}

/// A stored timing item goes back exactly as the provider spelled it: its key order, spacing
/// and escapes, not a re-serialization.
#[test]
fn timing_items_are_echoed_with_the_providers_own_spelling() {
    let spelled = r#"{ "type" : "reasoning_deadline", "id":"rd_\u0031", "reason":"activated","deadline":"2026-12-08T14:00:00Z" }"#;
    let frozen = api_frozen();
    let mut replay = Message::new(
        Role::Assistant,
        vec![item(spelled, EncryptedReasoningFormat::OpenAiResponses)],
    );
    replay.origin = None;
    let opts = prompt(vec![Message::new(Role::User, vec![text("go")]), replay]);
    let family = crate::families::openai_responses::OpenAiResponses;
    let bytes = String::from_utf8(family.render(&frozen, &opts)).unwrap();
    assert!(bytes.contains(spelled), "{bytes}");
    // A note's item is sent as stored too.
    let view = notes_view(
        &opts,
        [(2, serde_json::from_str(spelled).unwrap())],
        frozen.family_id,
    );
    assert!(view.is_some());
    // An item that isn't one JSON object, or is over the bound, is not sent.
    assert_eq!(raw_item("[1]"), None);
    assert_eq!(raw_item("{"), None);
    let large = format!(
        r#"{{"type":"clock_call","pad":"{}"}}"#,
        "x".repeat(MAX_PROVIDER_ITEM_BYTES)
    );
    assert_eq!(raw_item(&large), None);
    assert_eq!(raw_item(spelled), Some(spelled));
}

/// Both of the normalizer's terminal paths, the typed fast path and the plain JSON one taken
/// for an unusually ordered event, name a deadline cut the way the run loop reads it.
#[test]
fn a_deadline_cut_is_recognized_from_both_terminal_paths() {
    let family = crate::families::openai_responses::OpenAiResponses;
    let raw = |event: &str| {
        let mut normalizer = family.normalizer(&api_frozen(), broca_protocol::StepId(1));
        let out = stream(normalizer.as_mut(), &[event.to_owned()]);
        out.iter()
            .find_map(|event| match event {
                broca_protocol::provider::NormalizedEvent::Control(
                    broca_protocol::provider::ProviderControl::StepFinished {
                        raw_finish_reason,
                        ..
                    },
                ) => Some(raw_finish_reason.clone()),
                _ => None,
            })
            .expect("a step end")
    };
    let typed = r#"{"type":"response.incomplete","response":{"id":"r","status":"incomplete","incomplete_details":{"reason":"reasoning_deadline_exceeded"},"output":[]}}"#;
    let reordered = r#"{"response":{"status":"incomplete","incomplete_details":{"reason":"reasoning_deadline_exceeded"},"id":"r","output":[]},"type":"response.incomplete"}"#;
    for event in [typed, reordered] {
        let raw = raw(event);
        assert!(deadline_exceeded(raw.as_deref()), "{event}: {raw:?}");
    }
    assert!(!deadline_exceeded(Some("incomplete:max_output_tokens")));
    assert!(!deadline_exceeded(Some("reasoning_deadline_exceeded")));
}

/// A timing item over the bound ends the step with a permanent error instead of being stored.
#[test]
fn an_oversized_timing_item_ends_the_step_permanently() {
    let big = format!(
        r#"{{"type":"current_time_reminder","id":"ctr_1","pad":"{}"}}"#,
        "x".repeat(MAX_PROVIDER_ITEM_BYTES)
    );
    let family = crate::families::openai_responses::OpenAiResponses;
    let mut normalizer = family.normalizer(&api_frozen(), broca_protocol::StepId(1));
    let mut out = Vec::new();
    out.extend(
        normalizer
            .push(format!("data: {}\n\n", done(0, &big)).as_bytes())
            .unwrap(),
    );
    let error = out
        .iter()
        .find_map(|event| match event {
            broca_protocol::provider::NormalizedEvent::Control(
                broca_protocol::provider::ProviderControl::Error { error, .. },
            ) => Some(error.clone()),
            _ => None,
        })
        .expect("a permanent error");
    assert_eq!(error.class, broca_protocol::error::ErrorClass::Permanent);
    assert_eq!(
        error.provider_code.as_deref(),
        Some("provider_item_too_large")
    );
}

#[test]
fn impossible_dates_and_offsets_do_not_parse() {
    for bad in [
        "2026-02-30T00:00:00Z",
        "2025-02-29T00:00:00Z",
        "2026-04-31T00:00:00Z",
        "2026-06-17T17:34:15+24:00",
        "2026-06-17T17:34:15+02:60",
        "2026-06-17T24:00:00Z",
    ] {
        assert_eq!(parse_rfc3339_ms(bad), None, "{bad}");
    }
    assert!(parse_rfc3339_ms("2024-02-29T00:00:00Z").is_some());
    assert!(parse_rfc3339_ms("2026-06-17T17:34:15-23:59").is_some());
}
