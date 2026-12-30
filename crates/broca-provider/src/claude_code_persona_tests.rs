//! Unit checks for the persona primitives against standard hash test values.
//! Shared wire vectors pin the same functions in `tests/it/claude_oauth_wire_vectors.rs`.

use super::*;

#[test]
fn hash_dependencies_match_their_standard_test_values() {
    assert_eq!(
        xxhash_rust::xxh64::xxh64(b"", 0),
        0xef46_db37_51d8_e999,
        "xxHash64 of the empty input, seed 0"
    );
    assert_eq!(
        xxhash_rust::xxh64::xxh64(b"abc", 0),
        0x44bc_2cf5_ad77_0999,
        "xxHash64 of \"abc\", seed 0"
    );
    assert_eq!(
        hex(&Sha256::digest(b"abc")),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
        "SHA-256 of \"abc\" (FIPS 180-2)"
    );
}

#[test]
fn suffix_samples_utf16_positions_and_pads_with_zero() {
    // "short" has no index 7 or 20, so both are sampled as '0'.
    assert_eq!(cc_version_suffix("short", "2.1.258"), "587");
    // A character outside the BMP takes two UTF-16 units, which moves every later position.
    let astral = "ab\u{1F600}cdefghijklmnopqrstuvwxyz";
    let bmp = "ab\u{00E9}cdefghijklmnopqrstuvwxyz";
    assert_ne!(
        cc_version_suffix(astral, CLAUDE_CODE_VERSION),
        cc_version_suffix(bmp, CLAUDE_CODE_VERSION)
    );
}

#[test]
fn first_user_text_prefers_a_command_then_the_last_nonempty_text() {
    let messages = serde_json::json!([
        {"role": "assistant", "content": "ignored"},
        {"role": "user", "content": [
            {"type": "text", "text": "first"},
            {"type": "text", "text": "last"},
            {"type": "text", "text": ""}
        ]},
        {"role": "user", "content": "later user message"}
    ]);
    let messages = messages.as_array().unwrap();
    assert_eq!(first_user_message_text(messages), "last");
    let command = serde_json::json!([{"role": "user", "content": [
        {"type": "text", "text": "plain"},
        {"type": "text", "text": "x <command-name>/review</command-name>"}
    ]}]);
    assert_eq!(
        first_user_message_text(command.as_array().unwrap()),
        "<command-name>/review</command-name>"
    );
    assert_eq!(first_user_message_text(&[]), "");
}

#[test]
fn billing_text_writes_only_well_formed_lineage() {
    let prompt = "33333333-3333-4333-8333-333333333333";
    assert_eq!(
        billing_header_text("2.1.280", "d7c", "00000", None, Some(prompt), None),
        "x-anthropic-billing-header: cc_version=2.1.280.d7c; cc_entrypoint=cli; cch=00000; \
         cc_prompt_id=33333333-3333-4333-8333-333333333333;"
    );
    assert_eq!(
        billing_header_text(
            "2.1.280",
            "d7c",
            "00000",
            Some("req_short"),
            Some("not-a-uuid"),
            None
        ),
        "x-anthropic-billing-header: cc_version=2.1.280.d7c; cc_entrypoint=cli; cch=00000;"
    );
    assert_eq!(
        billing_header_text(
            "2.1.280",
            "d7c",
            "00000",
            Some("req_PLACEHOLDER0000000000000001"),
            Some(prompt),
            None
        ),
        "x-anthropic-billing-header: cc_version=2.1.280.d7c; cc_entrypoint=cli; cch=00000; \
         cc_prev_req=req_PLACEHOLDER0000000000000001; \
         cc_prompt_id=33333333-3333-4333-8333-333333333333;"
    );
}

#[test]
fn interactive_lineage_follows_prompt_id_and_reuses_the_human_ordinal() {
    assert_eq!(billing_header_text("2.1.302", "433", "00000", None,
        Some("33333333-3333-4333-8333-333333333333"), Some(7)),
        "x-anthropic-billing-header: cc_version=2.1.302.433; cc_entrypoint=cli; cch=00000; cc_prompt_id=33333333-3333-4333-8333-333333333333; cc_turn_origin=human; cc_prompt_index=7; cc_turn_index=7;");
    assert!(
        !billing_header_text("2.1.302", "433", "00000", None, None, Some(7))
            .contains("cc_turn_origin")
    );
}

/// The whole main list of each format, spelled out, so a change to one format can't move a beta
/// of the other: a run admitted under 2.1.302 keeps its list.
#[test]
fn main_betas_of_each_format_match_its_captured_order() {
    let old = "claude-code-20250219,oauth-2025-04-20,interleaved-thinking-2025-05-14,thinking-token-count-2026-05-13,context-management-2025-06-27,prompt-caching-scope-2026-01-05,per-turn-control-2026-07-01,mid-conversation-tool-changes-2026-07-01,advanced-tool-use-2025-11-20,mid-conversation-system-clear-at-2026-08-21,effort-2025-11-24,thinking-binding-controls-2026-08-01,thinking-display-updates-2026-08-18,extended-cache-ttl-2025-04-11,cache-diagnosis-2026-04-07";
    let current = "claude-code-20250219,oauth-2025-04-20,interleaved-thinking-2025-05-14,context-management-2025-06-27,prompt-caching-scope-2026-01-05,per-turn-control-2026-07-01,mid-conversation-tool-changes-2026-07-01,tool-provenance-2026-10-26,thinking-token-count-2026-05-13,advanced-tool-use-2025-11-20,mid-conversation-system-clear-at-2026-08-21,effort-2025-11-24,thinking-binding-controls-2026-08-01,thinking-display-updates-2026-08-18,extended-cache-ttl-2025-04-11,cache-diagnosis-2026-04-07";
    for (version, expected) in [("2.1.302", old), ("2.1.358", current)] {
        let format = PersonaFormat::of(version);
        let betas = |model| {
            select_betas(
                format,
                &serde_json::json!({}),
                model,
                sends_per_turn_control(model),
                &[],
            )
        };
        for model in ["claude-sonnet-5-5", "claude-opus-5-5", "claude-fable-5-1"] {
            assert_eq!(betas(model), expected, "{version} {model}");
        }
        assert_eq!(
            betas("claude-opus-4-8"),
            expected.replace("per-turn-control-2026-07-01,", ""),
            "{version}"
        );
        let haiku = expected.replacen("claude-code-20250219,", "", 1).replace(
            "prompt-caching-scope-2026-01-05,",
            "prompt-caching-scope-2026-01-05,claude-code-20250219,",
        );
        assert_eq!(betas("claude-haiku-5-5"), haiku, "{version}");
    }
}

/// Where each format puts the betas a request adds to its main list. 2.1.302 sends the fallback
/// beta last, after the caller's betas; 2.1.358 sends it right after effort, whether the request
/// asks for a server-side fallback or is a credited retry.
#[test]
fn optional_betas_keep_each_formats_place() {
    let model = "claude-opus-4-8";
    for ask in [
        serde_json::json!({"fallbacks": "default"}),
        serde_json::json!({"fallback_credit_token": "fct_1"}),
    ] {
        let mut body = ask.clone();
        body["speed"] = "fast".into();
        body["output_config"] = serde_json::json!({"format": {"type": "json_schema"}});
        for (version, after_effort, last) in [
            ("2.1.302", "", ",server-side-fallback-2026-07-01"),
            ("2.1.358", "server-side-fallback-2026-07-01,", ""),
        ] {
            let betas = select_betas(
                PersonaFormat::of(version),
                &body,
                model,
                sends_per_turn_control(model),
                &["host-beta"],
            );
            let tail = &betas[betas.find("effort-2025-11-24,").unwrap()..];
            assert_eq!(
                tail,
                format!(
                    "effort-2025-11-24,{after_effort}thinking-binding-controls-2026-08-01,\
                     thinking-display-updates-2026-08-18,extended-cache-ttl-2025-04-11,\
                     structured-outputs-2025-12-15,cache-diagnosis-2026-04-07,\
                     fast-mode-2026-02-01,host-beta{last}"
                ),
                "{version} {ask}"
            );
        }
    }
}

#[test]
fn placeholder_is_found_only_in_the_first_system_block_with_type_before_text() {
    let signed_shape = r#"{"model":"m","system":[{"type":"text","text":"x-anthropic-billing-header: cc_version=2.1.280.abc; cc_entrypoint=cli; cch=00000;"}]}"#;
    let offset = cch_placeholder_offset(signed_shape).expect("billing block found");
    assert_eq!(&signed_shape[offset..offset + 5], "00000");
    let sorted_keys = r#"{"model":"m","system":[{"text":"x-anthropic-billing-header: cc_version=2.1.280.abc; cc_entrypoint=cli; cch=00000;","type":"text"}]}"#;
    assert_eq!(cch_placeholder_offset(sorted_keys), None);
    assert_eq!(
        sign_body(sorted_keys),
        sorted_keys,
        "unsigned when not located"
    );
}

#[test]
fn canonical_body_blanks_model_and_drops_max_tokens_in_place() {
    let body = r#"{"model":"claude-x","messages":[{"role":"user","content":"a,b}"}],"max_tokens":32000,"stream":true}"#;
    assert_eq!(
        cch_canonical_body(body).unwrap(),
        r#"{"model":"","messages":[{"role":"user","content":"a,b}"}],"stream":true}"#
    );
    assert_eq!(cch_canonical_body("[1]"), None);
}

#[test]
fn persona_json_orders_top_level_and_nested_keys() {
    let body = serde_json::json!({
        "stream": true,
        "zeta": 1,
        "system": [{"text": "s", "type": "text", "cache_control": {"ttl": "1h", "type": "ephemeral"}}],
        "model": "m",
        "temperature": 1.0,
        "messages": [{"content": [{"text": "t", "type": "text"}], "role": "user"}],
        "max_tokens": 10
    });
    assert_eq!(
        to_persona_json(&body),
        r#"{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"t"}]}],"system":[{"type":"text","text":"s","cache_control":{"type":"ephemeral","ttl":"1h"}}],"max_tokens":10,"temperature":1,"stream":true,"zeta":1}"#
    );
}

#[test]
fn user_id_omits_an_unknown_account() {
    assert_eq!(
        metadata_user_id("d", None, "s"),
        r#"{"device_id":"d","session_id":"s"}"#
    );
    assert_eq!(
        metadata_user_id("d", Some("a"), "s"),
        r#"{"device_id":"d","account_uuid":"a","session_id":"s"}"#
    );
}
