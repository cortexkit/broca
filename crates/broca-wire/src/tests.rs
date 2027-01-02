use std::sync::Arc;

use super::*;
use broca_protocol::caller::ControlUnit;
use broca_protocol::content::{AssistantMessage, ContentBlock, ToolCall};
use broca_protocol::{ErrorClass, MessageId, ProviderError, RunId, ToolCallId};
use serde::de::DeserializeOwned;

include!("native_finish_goldens.rs");

fn assert_json_round_trip<T>(json: serde_json::Value)
where
    T: Serialize + DeserializeOwned,
{
    let decoded: T = serde_json::from_value(json.clone()).expect("fixture deserializes");
    assert_eq!(
        serde_json::to_value(decoded).expect("fixture serializes"),
        json
    );
}

fn assert_run_status_round_trip(json: serde_json::Value) {
    let decoded: RunStatusResponse =
        serde_json::from_value(json.clone()).expect("fixture deserializes");
    let actual = serde_json::to_vec(&decoded).expect("fixture serializes");
    let golden = serde_json::to_vec(&json).unwrap();
    let actual: serde_json::Value =
        serde_json::from_slice(&crate::usage_compat::legacy_bytes(&actual, &golden)).unwrap();
    assert_eq!(actual, json);
}

#[test]
fn moved_request_types_round_trip_without_shape_drift() {
    assert_json_round_trip::<RouteRequest>(serde_json::json!({
        "method": "session.read",
        "params": {"from_ordinal": 4, "limit": 2}
    }));
    assert_json_round_trip::<ModelParams>(serde_json::json!({
        "provider": "stub", "model": "m"
    }));
    assert_json_round_trip::<SendParams>(serde_json::json!({
        "prompt": "hello",
        "system": "be concise",
        "send_id": "send-1",
        "model": {"provider": "stub", "model": "m"},
        "tools": [],
        "tool_choice": {"type": "auto"},
        "generation": {},
        "stop_when": [],
        "cache": {"key": "alfonso-classify-v1", "ttl": "short"},
        "budget": {
            "nudges": [],
            "finalize_at_tool_calls": 30,
            "finalize_text": "answer now"
        },
        "auth": {"method": "apikey", "account": "acct1"},
        "one_shot": true,
        "append_episode": false
    }));
    assert_json_round_trip::<RetractParams>(serde_json::json!({"submission_id": "sub-1"}));
    assert_json_round_trip::<CancelParams>(serde_json::json!({"run_id": "run-1"}));
    assert_json_round_trip::<StatusParams>(serde_json::json!({"run_id": "run-1"}));
    assert_json_round_trip::<SubscribeParams>(serde_json::json!({
        "from": {"wal_seq": 8, "sub_index": 2}
    }));
    assert_json_round_trip::<ReadParams>(serde_json::json!({
        "from_ordinal": 4, "limit": 2
    }));
    assert_json_round_trip::<ReadParams>(serde_json::json!({
        "from_ordinal": 4, "limit": 2, "include_tools": true
    }));
    assert_json_round_trip::<FromWire>(serde_json::json!({"wal_seq": 8, "sub_index": 2}));
    assert_json_round_trip::<CursorWire>(serde_json::json!({"wal_seq": 8, "sub_index": 2}));
}

#[test]
fn subscribe_lanes_accept_only_the_supported_lane_sets() {
    use serde_json::json;

    assert_json_round_trip::<SubscribeParams>(json!({}));
    assert_json_round_trip::<SubscribeParams>(json!({"lanes": ["control"]}));
    assert_json_round_trip::<SubscribeParams>(json!({"lanes": ["control", "display"]}));
    let reversed: SubscribeParams =
        serde_json::from_value(json!({"lanes": ["display", "control"]})).unwrap();
    assert_eq!(reversed.lanes, Some(SubscribeLanes::Both));

    for bad in [
        json!([]),
        json!(["display"]),
        json!(["control", "control"]),
        json!(["control", "display", "display"]),
        json!(["control", "other"]),
        json!(["control", 42]),
        json!("control"),
        json!({"control": true}),
        json!(true),
        json!(null),
    ] {
        let params = json!({"from": "start", "lanes": bad});
        let error = serde_json::from_value::<SubscribeParams>(params.clone()).unwrap_err();
        assert_eq!(
            failing_field::<SubscribeParams>(&params, &error).as_deref(),
            Some("lanes")
        );
    }
}

#[test]
fn conversation_key_values_are_strict() {
    for key in [
        serde_json::json!(""),
        serde_json::json!("x".repeat(257)),
        serde_json::json!("a b"),
        serde_json::json!("a\n"),
        serde_json::json!("é"),
        serde_json::json!(42),
        serde_json::Value::Null,
    ] {
        let error =
            serde_json::from_value::<SendParams>(serde_json::json!({"conversation_key": key}))
                .unwrap_err();
        assert!(error.to_string().contains("conversation_key"), "{error}");
    }
    for key in ["consult:123:subject:phase".to_owned(), "!".repeat(256)] {
        let parsed: SendParams =
            serde_json::from_value(serde_json::json!({"conversation_key": key})).unwrap();
        assert_eq!(parsed.conversation_key, Some(key));
    }
    let parsed: SendParams = serde_json::from_value(serde_json::json!({})).unwrap();
    assert_eq!(parsed.conversation_key, None);
    assert!(serde_json::to_value(parsed)
        .unwrap()
        .get("conversation_key")
        .is_none());
}

#[test]
fn send_key_lists_come_from_the_structs_themselves() {
    assert_eq!(
        send_params_keys(),
        &[
            "route_decision_id",
            "account_route",
            "content",
            "directives",
            "session_class",
            "on_restart",
            "on_spend_limit",
            "retention",
            "retention_policy",
            "prompt",
            "prompt_blocks",
            "system",
            "send_id",
            "conversation_key",
            "title",
            "client_message_id",
            "model",
            "tools",
            "tool_choice",
            "generation",
            "stop_when",
            "cache",
            "budget",
            "structured_output",
            "auth",
            "context_limit",
            "work_class",
            "context_management",
            "service_tier",
            "reasoning_mode",
            "one_shot",
            "delivery",
            "yield",
            "dedupe_key",
            "expires_at_ms",
            "template",
            "append_episode",
        ]
    );
    assert_eq!(model_params_keys(), &["provider", "model", "variant"]);
}

#[test]
fn a_model_variant_is_read_and_an_absent_one_keeps_legacy_send_bytes() {
    let with: SendParams = serde_json::from_value(serde_json::json!({
        "prompt": "hello",
        "model": {"provider": "openai", "model": "gpt-5", "variant": "high"}
    }))
    .unwrap();
    assert_eq!(with.model.unwrap().variant.as_deref(), Some("high"));
    let without: SendParams = serde_json::from_value(serde_json::json!({
        "prompt": "hello",
        "model": {"provider": "openai", "model": "gpt-5"}
    }))
    .unwrap();
    assert_eq!(without.model.as_ref().unwrap().variant, None);
    assert!(!String::from_utf8(serde_json::to_vec(&without).unwrap())
        .unwrap()
        .contains("variant"));
}

#[test]
fn auth_method_remains_an_unparsed_wire_string() {
    let decoded: SendParams = serde_json::from_value(serde_json::json!({
        "prompt": "hello",
        "model": {"provider": "openai", "model": "gpt-5"},
        "auth": {"method": "api-key"}
    }))
    .expect("wire decoding must not reject an unknown method spelling");
    assert_eq!(decoded.auth.unwrap().method, "api-key");
}

#[test]
fn absent_prompt_blocks_preserves_frozen_legacy_send_bytes() {
    let legacy: SendParams = serde_json::from_value(serde_json::json!({
        "prompt": "hello",
        "model": {"provider": "openai", "model": "gpt-5"}
    }))
    .unwrap();
    assert_eq!(legacy.prompt_blocks, None);
    assert_eq!(legacy.retention, None);
    assert_eq!(
        serde_json::to_vec(&legacy).unwrap(),
        br#"{"prompt":"hello","system":null,"send_id":null,"model":{"provider":"openai","model":"gpt-5"},"tool_choice":{"type":"auto"},"generation":{},"stop_when":[],"append_episode":false}"#
    );
}

#[test]
fn retention_is_parsed_without_making_other_send_fields_strict() {
    for retention in [0, 3600, u64::MAX] {
        let parsed: SendParams = serde_json::from_value(serde_json::json!({
            "prompt": "hello",
            "model": {"provider": "p", "model": "m"},
            "retention": retention,
            "a_field_a_future_broca_adds": true
        }))
        .unwrap();
        assert_eq!(parsed.retention, Some(retention));
        assert_eq!(
            serde_json::to_value(parsed).unwrap()["retention"],
            retention
        );
    }
}

#[test]
fn send_auth_defaults_to_none_and_preserves_legacy_bytes() {
    let legacy: SendParams = serde_json::from_value(serde_json::json!({
        "prompt": "hello",
        "model": {"provider": "openai", "model": "gpt-5"}
    }))
    .unwrap();
    assert_eq!(legacy.auth, None);

    let legacy_bytes = serde_json::to_vec(&legacy).unwrap();
    let legacy_value: serde_json::Value = serde_json::from_slice(&legacy_bytes).unwrap();
    assert!(
        legacy_value.get("auth").is_none(),
        "a None auth pin must retain the pre-field session.send shape"
    );

    let decoded: SendParams = serde_json::from_slice(&legacy_bytes).unwrap();
    assert_eq!(decoded.auth, None);
    assert_eq!(
        serde_json::to_vec(&decoded).unwrap(),
        legacy_bytes,
        "decoding and re-encoding legacy session.send params must preserve their bytes"
    );
}

fn unavailable_error() -> ProviderError {
    serde_json::from_value(serde_json::json!({
        "class": ErrorClass::ProviderUnavailable,
        "message": "provider stream disconnected"
    }))
    .unwrap()
}

#[test]
fn session_read_serializes_provider_unavailable_as_shared_transient() {
    let state = SessionReadLineageState {
        last_run_id: Some("run-1".into()),
        state: "error".into(),
        reason: Some("error".into()),
        error: Some(unavailable_error().into()),
        usage: None,
    };

    assert_eq!(
        serde_json::to_string(&state).unwrap(),
        r#"{"last_run_id":"run-1","state":"error","reason":"error","error":{"class":"transient","message":"provider stream disconnected","provider_code":"transient"}}"#
    );
}

#[test]
fn moved_response_types_round_trip_without_shape_drift() {
    assert_json_round_trip::<SendResult>(serde_json::json!({
        "state": "active", "run_id": "run-1"
    }));
    assert_json_round_trip::<SessionReadMessage>(serde_json::json!({
        "ordinal": 4,
        "mid": "m4",
        "role": "user",
        "message": {"role": "user", "content": [{"type": "text", "text": "hello"}]}
    }));
    assert_json_round_trip::<SessionReadLineageState>(serde_json::json!({
        "last_run_id": "run-1",
        "state": "completed",
        "reason": "completed",
        "usage": {
            "input_tokens": 1,
            "cached_input_tokens": 0,
            "cache_write_tokens": 0,
            "output_tokens": 2,
            "reasoning_tokens": 0
        }
    }));
    assert_json_round_trip::<SessionReadResponse>(serde_json::json!({
        "messages": [],
        "next_from_ordinal": 4,
        "head": {"wal_seq": 8, "sub_index": 2},
        "history_version": 3,
        "incarnation": "00112233445566778899aabbccddeeff",
        "lineage_state": {"state": "active"}
    }));
    let legacy_read: SessionReadResponse = serde_json::from_value(serde_json::json!({
        "messages": [],
        "history_version": 1,
        "incarnation": "00112233445566778899aabbccddeeff",
        "lineage_state": {"state": "idle"}
    }))
    .unwrap();
    assert_eq!(legacy_read.lineage_id, None);
    assert_run_status_round_trip(serde_json::json!({
        "state": "completed",
        "final_step_finish_reason": "stop",
        "retries_used": 0,
        "usage": {
            "input_tokens": 1,
            "cached_input_tokens": 0,
            "cache_write_tokens": 0,
            "output_tokens": 2,
            "reasoning_tokens": 0
        }
    }));
}

#[test]
fn anthropic_context_overflow_status_matches_real_daemon_golden() {
    use sha2::{Digest, Sha256};

    // This fixture is generated by the account-selection rig from the real run.status reply.
    let bytes = include_bytes!("../tests/golden/run_status.context_overflow_anthropic.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        "dfe4248d27cbc09736639c53b9e6d0a158338e553d20f11b47801964c9ee9cc2"
    );
    let status: RunStatusResponse = serde_json::from_slice(bytes).unwrap();
    assert_eq!(
        crate::usage_compat::legacy_bytes(&serde_json::to_vec(&status).unwrap(), bytes),
        bytes
    );
    let value = serde_json::to_value(status).unwrap();
    assert_eq!(value["state"], "error");
    assert_eq!(value["error"]["class"], "context_overflow");
    assert_eq!(value["error"]["provider_code"], "context_length_exceeded");
    assert_eq!(value["error"]["status"], 400);
    assert_eq!(value["retries_used"], 0);
}

#[test]
fn xai_billing_exhausted_status_matches_real_daemon_golden() {
    use sha2::{Digest, Sha256};

    // This fixture is generated by the account-selection rig from the real run.status reply.
    let bytes = include_bytes!("../tests/golden/run_status.billing_exhausted_xai.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        "2c7dde5dd91989a2d95170669ff367ce69d4eccbd86c5ecaf3a0aa6938de7e55"
    );
    let status: RunStatusResponse = serde_json::from_slice(bytes).unwrap();
    assert_eq!(
        crate::usage_compat::legacy_bytes(&serde_json::to_vec(&status).unwrap(), bytes),
        bytes
    );
    let value = serde_json::to_value(status).unwrap();
    assert_eq!(value["state"], "error");
    assert_eq!(value["error"]["class"], "permanent");
    assert_eq!(value["error"]["provider_code"], "billing_exhausted");
    assert_eq!(value["error"]["status"], 403);
    assert_eq!(value["error"]["account_ref"], "acct-x");
    assert_eq!(value["error"]["credential_id"], "apikey:xai");
    assert_eq!(value["retries_used"], 0);

    // The subscription fixture is synthetic and is also checked against the real run loop's
    // terminal error. Its spending limit is an untimed account wall, not API-key billing.
    let bytes =
        include_bytes!("../tests/golden/run_status.account_limit_exhausted_xai_subscription.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        "f1b8dec3553a345d56d4c4b31ca1fbe3b97927ee16a9d3e0407c29585503c368"
    );
    let status: RunStatusResponse = serde_json::from_slice(bytes).unwrap();
    assert_eq!(
        crate::usage_compat::legacy_bytes(&serde_json::to_vec(&status).unwrap(), bytes),
        bytes
    );
    let value = serde_json::to_value(status).unwrap();
    assert_eq!(value["state"], "error");
    assert_eq!(value["error"]["class"], "transient");
    assert_eq!(value["error"]["provider_code"], "account_limit_exhausted");
    assert_eq!(value["error"]["status"], 403);
    assert_eq!(value["error"]["account_ref"], "acct-x");
    assert_eq!(value["error"]["credential_id"], "oauth:xai");
    assert_eq!(value["error"]["limit_window"], "credit");
    assert!(value["error"].get("resets_at_ms").is_none());
    assert_eq!(value["retries_used"], 0);
}

/// Generated by the account-selection rig from the real run.status reply, against a fake
/// OpenRouter upstream answering a 402 RECONSTRUCTED from a production refusal (verbatim
/// message, `metadata` cut down to `limit_source`).
#[test]
fn openrouter_credit_insufficient_status_matches_real_daemon_golden() {
    use sha2::{Digest, Sha256};

    let bytes = include_bytes!("../tests/golden/run_status.credit_insufficient_openrouter.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        "3325d0cda9acab9acf2e97cfee451ee2dbaf081527f69ee8bad0463508693be9"
    );
    let status: RunStatusResponse = serde_json::from_slice(bytes).unwrap();
    assert_eq!(
        crate::usage_compat::legacy_bytes(&serde_json::to_vec(&status).unwrap(), bytes),
        bytes
    );
    let value = serde_json::to_value(status).unwrap();
    assert_eq!(value["state"], "error");
    assert_eq!(value["error"]["class"], "permanent");
    assert_eq!(value["error"]["provider_code"], "credit_insufficient");
    assert_eq!(value["error"]["status"], 402);
    assert_eq!(value["error"]["credential_id"], "apikey:openrouter");
    assert_eq!(value["error"]["affordable_max_tokens"], 41250);
    assert_eq!(value["retries_used"], 0);
}

/// Generated by the account-selection rig from the real run.status reply, against a fake
/// Anthropic upstream answering Anthropic's PUBLIC out-of-credit shape, not a captured
/// refusal: HTTP 400 `{"type":"error","error":{"type":"invalid_request_error","message":"Your
/// credit balance is too low to access the Anthropic API. Please go to Plans & Billing to
/// upgrade or purchase credits."}}`. Regenerate it from the first real refusal.
#[test]
fn anthropic_apikey_billing_exhausted_status_matches_real_daemon_golden() {
    use sha2::{Digest, Sha256};

    let bytes =
        include_bytes!("../tests/golden/run_status.billing_exhausted_anthropic_apikey.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        "c003efaaf2dc4fc88d742c3fbe38da331f8d6912dab22d0ce243f7f478323b97"
    );
    let status: RunStatusResponse = serde_json::from_slice(bytes).unwrap();
    assert_eq!(
        crate::usage_compat::legacy_bytes(&serde_json::to_vec(&status).unwrap(), bytes),
        bytes
    );
    let value = serde_json::to_value(status).unwrap();
    assert_eq!(value["state"], "error");
    assert_eq!(value["error"]["class"], "permanent");
    assert_eq!(value["error"]["provider_code"], "billing_exhausted");
    assert_eq!(value["error"]["status"], 400);
    assert_eq!(value["error"]["credential_id"], "apikey:anthropic:work");
    assert!(value["error"].get("account_ref").is_none());
    assert_eq!(value["retries_used"], 0);
}

/// Generated by the account-selection rig from the real run.status reply, against a fake
/// OpenAI upstream answering a RECONSTRUCTED body, not a captured one: production recorded an
/// HTTP 400 with `error.type` `invalid_request_error`, `error.code` `invalid_json_schema` and
/// `error.param` `text.format.schema`, and the message text is written for the test.
/// Once a real body is captured, put it in the rig's `OPENAI_INVALID_SCHEMA_BODY` and
/// regenerate this file through the rig.
#[test]
fn openai_request_invalid_status_matches_real_daemon_golden() {
    use sha2::{Digest, Sha256};

    let bytes = include_bytes!("../tests/golden/run_status.request_invalid_openai.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        "cb03a7ce9d9fa35ff201b6efc4ce3824ab1bdd18da3594bd5c130c8878a86f25"
    );
    let status: RunStatusResponse = serde_json::from_slice(bytes).unwrap();
    assert_eq!(
        crate::usage_compat::legacy_bytes(&serde_json::to_vec(&status).unwrap(), bytes),
        bytes
    );
    let value = serde_json::to_value(status).unwrap();
    assert_eq!(value["state"], "error");
    assert_eq!(value["error"]["class"], "permanent");
    assert_eq!(value["error"]["provider_code"], "request_invalid");
    assert_eq!(value["error"]["provider_subcode"], "invalid_json_schema");
    assert_eq!(value["error"]["status"], 400);
    assert!(value["error"].get("credential_id").is_none());
    assert_eq!(value["retries_used"], 0);
}

/// Generated through the real daemon against a scripted Anthropic compiler refusal:
/// this golden records a completed run's best-effort `grammar_too_large` status.
#[test]
fn grammar_too_large_status_matches_real_daemon_golden() {
    use sha2::{Digest, Sha256};
    let bytes = include_bytes!("../tests/golden/run_status.grammar_too_large.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        "caee68af3c00e2bf684eae747698072031b0359150c3ab72f7df1c47e40a61ee"
    );
    let status: RunStatusResponse = serde_json::from_slice(bytes).unwrap();
    assert_eq!(
        crate::usage_compat::legacy_bytes(&serde_json::to_vec(&status).unwrap(), bytes),
        bytes
    );
    let value = serde_json::to_value(status).unwrap();
    assert_eq!(value["state"], "completed");
    assert_eq!(value["structured_output"]["enforcement"], "best_effort");
    assert_eq!(value["structured_output"]["reason"], "grammar_too_large");
    assert_eq!(value["finish"], "stop");
    assert_eq!(value["structured_output"]["validation"], "passed");
    assert_eq!(value["retries_used"], 0);
}

/// Generated by the account-selection rig from the real run.status reply: an Anthropic 429
/// that outlasted the transport's in-step attempts on a pinned, labelled API key.
#[test]
fn rate_limited_credential_status_matches_real_daemon_golden() {
    use sha2::{Digest, Sha256};

    let bytes = include_bytes!("../tests/golden/run_status.transient_rate_limited_credential.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        "e31d5d8e7c850ff68c335ea2f7148b5590abaa6e827319549d209be83b87fbe2"
    );
    let status: RunStatusResponse = serde_json::from_slice(bytes).unwrap();
    assert_eq!(
        crate::usage_compat::legacy_bytes(&serde_json::to_vec(&status).unwrap(), bytes),
        bytes
    );
    let value = serde_json::to_value(status).unwrap();
    assert_eq!(value["state"], "error");
    assert_eq!(value["error"]["class"], "transient");
    assert_eq!(value["error"]["provider_code"], "rate_limited");
    assert_eq!(value["error"]["status"], 429);
    assert_eq!(value["error"]["credential_id"], "apikey:anthropic:work");
    assert_eq!(value["retries_used"], 5);
}

#[test]
fn google_code_assist_account_limit_status_matches_real_daemon_golden() {
    use sha2::{Digest, Sha256};

    // This fixture is generated by the account-selection rig from the real run.status reply.
    let bytes =
        include_bytes!("../tests/golden/run_status.account_limit_exhausted_code_assist.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        "c470d60c4e6662f3324b5548ef5f59ba997f1880687d03e7c0fca48157529e33"
    );
    let status: RunStatusResponse = serde_json::from_slice(bytes).unwrap();
    assert_eq!(
        crate::usage_compat::legacy_bytes(&serde_json::to_vec(&status).unwrap(), bytes),
        bytes
    );
    let value = serde_json::to_value(status).unwrap();
    assert_eq!(value["state"], "error");
    assert_eq!(value["error"]["class"], "transient");
    assert_eq!(value["error"]["provider_code"], "account_limit_exhausted");
    assert_eq!(value["error"]["status"], 429);
    assert_eq!(value["error"]["account_ref"], "acct-g");
    assert_eq!(value["error"]["credential_id"], "antigravity:google");
    assert_eq!(value["error"]["resets_at_ms"], 1_800_169_950_500_u64);
    // Google's structured RPC details ride along as an optional, additive field.
    assert_eq!(
        value["error"]["provider_details"]["errorInfo"]["reason"],
        "QUOTA_EXHAUSTED"
    );
    assert_eq!(value["retries_used"], 0);
}

#[test]
fn terminal_status_undelivered_steers_are_additive() {
    use sha2::{Digest, Sha256};

    for (bytes, digest) in [
        (
            include_str!("../tests/golden/run_status.undelivered_steer.json"),
            "8ad44e6215d1f661037e4d6eddd362320eebd70f150ca8af7ff6d84d051a5405",
        ),
        (
            include_str!("../tests/golden/run_status.completed_no_undelivered_steers.json"),
            "05f69229bb04c2ac18895c1f0ae56fc009bde1e958ce4670f81b3074762bb31a",
        ),
    ] {
        assert_eq!(format!("{:x}", Sha256::digest(bytes.as_bytes())), digest);
        let pinned: serde_json::Value = serde_json::from_str(bytes).unwrap();
        assert_run_status_round_trip(pinned["result"].clone());
    }
    for state in [
        "interrupted",
        "completed",
        "max_steps",
        "cancelled",
        "error",
        "transform_unavailable",
    ] {
        let legacy = serde_json::json!({"state": state, "retries_used": 0});
        assert_run_status_round_trip(legacy.clone());
        let mut empty = legacy.clone();
        empty["undelivered_steers"] = serde_json::json!([]);
        assert_run_status_round_trip(empty);
    }
}

#[test]
fn nonterminal_status_omits_undelivered_steers() {
    for value in [
        serde_json::json!({"state": "active"}),
        serde_json::json!({"state": "paused", "retries_used": 0}),
        serde_json::json!({"state": "unknown"}),
    ] {
        let decoded: RunStatusResponse = serde_json::from_value(value.clone()).unwrap();
        let encoded = serde_json::to_value(decoded).unwrap();
        assert!(encoded.get("undelivered_steers").is_none());
        assert_eq!(encoded, value);
    }
}

#[test]
fn interrupted_status_tool_call_ids_are_additive() {
    let legacy: RunStatusResponse = serde_json::from_value(serde_json::json!({
        "state": "interrupted",
        "retries_used": 0
    }))
    .unwrap();
    assert!(matches!(
        legacy,
        RunStatusResponse::Interrupted {
            indeterminate_tool_calls: None,
            ..
        }
    ));

    assert_run_status_round_trip(serde_json::json!({
        "state": "interrupted",
        "indeterminate_tool_calls": ["call-1"],
        "retries_used": 0
    }));
}

#[test]
fn crash_orphan_status_golden_keeps_interrupted_state_and_typed_cause() {
    let bytes = include_bytes!("../tests/golden/run_status.crash_orphan.json");
    let decoded: RunStatusResponse = serde_json::from_slice(bytes).unwrap();
    let RunStatusResponse::Interrupted { ref error, .. } = decoded else {
        panic!("the cause must not reclassify an interrupted run as an error");
    };
    let error = serde_json::to_value(error).unwrap();
    assert_eq!(error["class"], "transient");
    assert_eq!(error["provider_code"], "previous_process_ended_unsealed");
    assert_eq!(
        serde_json::to_value(&decoded).unwrap()["finish"],
        "tool_calls"
    );
    assert_eq!(
        crate::usage_compat::legacy_bytes(&serde_json::to_vec(&decoded).unwrap(), bytes),
        bytes
    );

    let legacy = br#"{"state":"interrupted","retries_used":0}"#;
    let legacy_status: RunStatusResponse = serde_json::from_slice(legacy).unwrap();
    assert_eq!(serde_json::to_vec(&legacy_status).unwrap(), legacy);
}

/// A status serialized before the cause fields existed must still decode, and the decoded
/// value must re-serialize to the same bytes: the new keys stay absent rather than
/// appearing as `null`.
#[test]
fn status_cause_fields_are_additive() {
    let legacy_error = serde_json::json!({"state": "error", "retries_used": 2});
    let decoded: RunStatusResponse = serde_json::from_value(legacy_error.clone()).unwrap();
    assert_eq!(
        decoded,
        RunStatusResponse::Error {
            awaits: None,
            finish: None,
            auth_selection: None,
            title: None,
            final_step_finish_reason: None,
            undelivered_steers: None,
            usage: None,
            retries_used: 2,
            error: None,
            structured_output: None,
        }
    );
    assert_eq!(serde_json::to_value(&decoded).unwrap(), legacy_error);

    let legacy_paused = serde_json::json!({"state": "paused", "retries_used": 0});
    let decoded: RunStatusResponse = serde_json::from_value(legacy_paused.clone()).unwrap();
    assert_eq!(
        decoded,
        RunStatusResponse::Paused {
            awaits: None,
            model_change: None,
            resume_not_before_ms: None,
            held_calls: Vec::new(),
            auth_selection: None,
            title: None,
            pause_reason: None,
            spend_limit: None,
            usage: None,
            retries_used: 0,
            reason: None,
            error: None,
            auth: None,
        }
    );
    assert_eq!(serde_json::to_value(&decoded).unwrap(), legacy_paused);

    let with_cause = serde_json::json!({
        "state": "paused",
        "retries_used": 0,
        "reason": "auth_required",
        "error": {"class": "auth_required", "message": "reauth", "provider_code": "auth_required"}
    });
    assert_run_status_round_trip(with_cause.clone());

    // A consumer compiled against the shape without the cause fields still decodes a
    // response that carries them; it simply does not see them.
    #[derive(Debug, PartialEq, Deserialize)]
    #[serde(tag = "state", rename_all = "snake_case")]
    enum PreviousRunStatus {
        Paused {
            #[serde(default)]
            usage: Option<Usage>,
            #[serde(default)]
            retries_used: u32,
        },
        Error {
            #[serde(default)]
            final_step_finish_reason: Option<FinishReason>,

            #[serde(default)]
            usage: Option<Usage>,
            #[serde(default)]
            retries_used: u32,
        },
    }
    assert_eq!(
        serde_json::from_value::<PreviousRunStatus>(with_cause).unwrap(),
        PreviousRunStatus::Paused {
            usage: None,
            retries_used: 0,
        }
    );
    assert_eq!(
        serde_json::from_value::<PreviousRunStatus>(serde_json::json!({
            "state": "error",
            "retries_used": 1,
            "error": {"class": "permanent", "message": "boom"}
        }))
        .unwrap(),
        PreviousRunStatus::Error {
            final_step_finish_reason: None,
            usage: None,
            retries_used: 1,
        }
    );
}

#[test]
fn subscribe_events_round_trip_in_the_stream_shape() {
    let control = SubscribeEvent::Control {
        cursor: CursorWire::new(8, 2),
        unit: ControlUnit::RunStarted {
            run_id: RunId("run-1".into()),
            submission_id: None,
        },
    };
    let json = serde_json::to_value(&control).expect("control serializes");
    assert_eq!(
        json,
        serde_json::json!({
            "kind": "control",
            "cursor": {"wal_seq": 8, "sub_index": 2},
            "unit": {"type": "run_started", "run_id": "run-1"}
        })
    );
    assert_eq!(
        decode_subscribe_event(&serde_json::to_vec(&json).unwrap()).unwrap(),
        control
    );

    let display = SubscribeEvent::Display(DisplayEvent::DisplayGap { dropped: 3 });
    let json = serde_json::to_value(&display).expect("display serializes");
    assert_eq!(
        serde_json::from_value::<SubscribeEvent>(json).unwrap(),
        display
    );
}

fn payload_control() -> ControlUnit {
    ControlUnit::AssistantMessage {
        message: Arc::new(AssistantMessage {
            message_id: MessageId("message-1".into()),
            content: vec![
                ContentBlock::Text {
                    text: "calling a tool".into(),
                },
                ContentBlock::ToolCall(ToolCall {
                    tool_call_id: ToolCallId("call-1".into()),
                    tool_name: "search".into(),
                    input: serde_json::json!({"query": "borrowed serialization"}).into(),
                    thought_signature: None,
                    provider_state: None,
                }),
            ],
        }),
    }
}

fn display_delta() -> DisplayEvent {
    DisplayEvent::TextDelta {
        mid: None,
        part: None,
        message_id: MessageId("message-1".into()),
        tool_call_id: None,
        delta: "streamed text".into(),
    }
}

#[test]
fn borrowed_subscribe_encoders_round_trip_payloads() {
    let unit = payload_control();
    let control = encode_subscribe_control(8, 2, &unit).expect("control event encodes");
    assert_eq!(
        decode_subscribe_event(&control).expect("control event decodes"),
        SubscribeEvent::Control {
            cursor: CursorWire::new(8, 2),
            unit,
        }
    );

    let event = display_delta();
    let display = encode_subscribe_display(&event).expect("display event encodes");
    assert_eq!(
        decode_subscribe_event(&display).expect("display event decodes"),
        SubscribeEvent::Display(event)
    );
}

#[test]
fn borrowed_subscribe_encoders_match_legacy_json_shapes() {
    let unit = payload_control();
    let encoded = encode_subscribe_control(8, 2, &unit).expect("control event encodes");
    let actual: serde_json::Value =
        serde_json::from_slice(&encoded).expect("encoded control is JSON");
    let legacy = serde_json::json!({
        "kind": "control",
        "cursor": {"wal_seq": 8, "sub_index": 2},
        "unit": unit,
    });
    assert_eq!(actual, legacy);

    let event = display_delta();
    let encoded = encode_subscribe_display(&event).expect("display event encodes");
    let actual: serde_json::Value =
        serde_json::from_slice(&encoded).expect("encoded display is JSON");
    let legacy = serde_json::json!({
        "kind": "display",
        "event": event,
    });
    assert_eq!(actual, legacy);
}

/// Replaces `legacy_read_direction_is_ignored`, which pinned the leniency while prefrontal
/// still sent `direction`. A misspelled or retired key now refuses by name instead of
/// silently changing which page comes back.
#[test]
fn read_params_refuse_an_unknown_field_rather_than_change_the_page() {
    for body in [
        serde_json::json!({"from_ordinal": 2, "limit": 5, "direction": "newest_last"}),
        serde_json::json!({"fromOrdinal": 2, "limit": 5}),
        // The tools opt-in is a known field only in its exact spelling.
        serde_json::json!({"includeTools": true}),
        serde_json::json!({"include_tool": true}),
    ] {
        let err = serde_json::from_value::<ReadParams>(body.clone())
            .expect_err(&format!("must refuse {body}"));
        assert!(err.to_string().contains("unknown field"), "{err}");
    }
    // The legitimate shapes still decode: both fields, one of them, or neither (the newest
    // page). Without these arms, strictness could be satisfied by breaking real callers.
    let full: ReadParams =
        serde_json::from_value(serde_json::json!({"from_ordinal": 2, "limit": 5})).unwrap();
    assert_eq!((full.from_ordinal, full.limit), (Some(2), Some(5)));
    let limit_only: ReadParams = serde_json::from_value(serde_json::json!({"limit": 500})).unwrap();
    assert_eq!(
        (limit_only.from_ordinal, limit_only.limit),
        (None, Some(500))
    );
    let empty: ReadParams = serde_json::from_value(serde_json::json!({})).unwrap();
    assert_eq!(empty, ReadParams::default());
    assert!(!empty.include_tools, "tools are opt-in");
    let with_tools: ReadParams =
        serde_json::from_value(serde_json::json!({"limit": 5, "include_tools": true})).unwrap();
    assert!(with_tools.include_tools);
    // A caller that does not opt in sends exactly the bytes it sent before the field existed.
    assert_eq!(
        serde_json::to_string(&ReadParams {
            from_ordinal: Some(2),
            limit: Some(5),
            ..ReadParams::default()
        })
        .unwrap(),
        r#"{"from_ordinal":2,"limit":5}"#
    );
}
