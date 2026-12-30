//! How a caller's late results are cut into pages: each fits the transport frame, and none is lost.

use std::sync::Arc;

use broca_store::grants::{
    Card, CardAnswer, CardState, Decision, GrantsStore, HoldAdmission, HoldRequest, ScopeIdentity,
};
use broca_store::system_one::BatchScope;
use cortexkit_role_tool_provider::late_results::LateResultsReply;
use serde_json::{json, Value};

use super::super::held_images_tests::principal;
use super::HeldCalls;

const NOW: i64 = 1000;

/// Settled completions of one caller, one for each text length in `texts`. Their call keys count
/// up from `k0`.
fn settled(texts: &[usize]) -> HeldCalls {
    settled_results("llm.complete:", texts.len(), |index| {
        json!({
            "text": "x".repeat(texts[index]),
            "model": {"provider": "anthropic", "model": "claude-sonnet"},
            "usage": {"input_tokens": 1000, "output_tokens": 500},
            "cost_usd": 0.0105,
        })
        .to_string()
    })
}

fn settled_results(prefix: &str, count: usize, body: impl Fn(usize) -> String) -> HeldCalls {
    let store = Arc::new(GrantsStore::open_in_memory().unwrap());
    let scope = ScopeIdentity {
        owner: "reserved:owner".into(),
        scope_ref: "run".into(),
        scope_epoch: 1,
    };
    let batch_id = |index: usize| format!("{prefix}{index}");
    for index in 0..count {
        let admission = store
            .hold(HoldRequest {
                batch_id: batch_id(index),
                project_id: None,
                scope: scope.clone(),
                batch_scope: BatchScope::Run {
                    agent_id: "agent".into(),
                    run_id: "run".into(),
                },
                principal: principal().as_owner_string(),
                call_key: format!("k{index}"),
                agent_id: "agent".into(),
                provider: "anthropic".into(),
                model: "anthropic/claude-sonnet".into(),
                request: "{}".into(),
                args_digest: "digest".into(),
                frozen_row: "{}".into(),
                trust_id: None,
                dedup_key: "key".into(),
                admitted_at_ms: NOW,
            })
            .unwrap();
        assert!(matches!(admission, HoldAdmission::Inserted(_)));
    }
    store
        .put_card(&Card {
            project_id: None,
            dedup_key: "key".into(),
            scope: scope.clone(),
            agent_id: "agent".into(),
            provider: "anthropic".into(),
            content: "{}".into(),
            card_id: Some("card".into()),
            state: CardState::Pending,
        })
        .unwrap();
    store
        .apply_answer(
            &scope,
            CardAnswer {
                dedup_key: "key".into(),
                card_id: "card".into(),
                decision: Decision::Allow24h,
                run_live: true,
                answered_at_ms: None,
            },
            NOW,
        )
        .unwrap();
    let generation = store.generation("agent", "anthropic").unwrap();
    for index in 0..count {
        // The grant carries the id of the card that gave it.
        assert!(store
            .authorize(&batch_id(index), "card", generation, NOW)
            .unwrap());
        assert!(store
            .complete_authorized(&batch_id(index), &body(index), NOW)
            .unwrap());
    }
    HeldCalls::new(store, "process".into())
}

/// Reads every page as a caller does that names no limit, taking each before it asks for the next,
/// and answers the call keys of each page.
fn read_all(held: &HeldCalls) -> Vec<Vec<String>> {
    let principal = principal();
    let mut pages = Vec::new();
    let mut since = Value::Null;
    loop {
        let body = held
            .read(&json!({"since": since}), Some(&principal), NOW)
            .unwrap();
        let frame = body.get().len() + subc_protocol::HEADER_LEN;
        assert!(
            frame as u64 <= broca_wire::SUBC_MAX_FRAME_BYTES,
            "page {} takes a frame of {frame} bytes",
            pages.len()
        );
        let page: LateResultsReply = serde_json::from_str(body.get()).unwrap();
        held.acknowledge(&json!({"through": page.cursor}), Some(&principal))
            .unwrap();
        since = json!(page.cursor);
        assert!(!page.more || !page.entries.is_empty(), "the cursor moves");
        pages.push(page.entries.into_iter().map(|e| e.call_key).collect());
        if !page.more {
            return pages;
        }
    }
}

/// A hundred answers that are legal one by one are more than one frame holds. The caller that names
/// no limit gets them in several pages, each of them once and in order.
#[test]
fn late_results_over_a_frame_are_split_into_pages() {
    let held = settled(&[24 * 1024; 100]);
    let pages = read_all(&held);
    assert!(pages.len() > 1);
    let expected: Vec<String> = (0..100).map(|index| format!("k{index}")).collect();
    assert_eq!(pages.concat(), expected);
    assert_eq!(read_all(&held), [Vec::<String>::new()], "all were taken");
}

/// An entry that is larger than a page may grow to is not held back: it comes alone.
#[test]
fn an_entry_larger_than_a_page_comes_alone() {
    let held = settled(&[10, 1_700_000, 10]);
    assert_eq!(read_all(&held), [["k0"], ["k1"], ["k2"]]);
}

#[test]
fn a_large_held_extraction_keeps_the_exact_answer_and_does_not_block_the_feed() {
    let answer = json!({"type":"number", "value":123, "extra":"\"".repeat(4_070)});
    let mut answers = json!({});
    for index in 0..64 {
        answers[format!("field{index}")] = answer.clone();
    }
    let body = json!({
        "state_text": "\"".repeat(510_000), "answers":answers,
        "usage":{"input_tokens":10}, "cost_usd":0.000011
    })
    .to_string()
    .replace("\"value\":123", "\"value\":1.2300e+2");
    assert!(body.contains("1.2300e+2"));
    let held = settled_results("extract-", 2, |_| body.clone());
    let reply = held.read(&json!({}), Some(&principal()), NOW).unwrap();
    assert!(reply.get().len() < broca_wire::SUBC_MAX_FRAME_BYTES as usize);
    assert!(reply.get().contains(&body));
    assert_eq!(read_all(&held).concat(), ["k0", "k1"]);
}
