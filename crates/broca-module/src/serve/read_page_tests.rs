use super::*;
use broca_protocol::{ContentBlock, Message, Role};
use broca_wire::{LateApprovalView, SessionReadToolCall};

const THREE_MIB: usize = 3 * 1024 * 1024;

fn message(ordinal: u64, len: usize) -> SessionReadMessage {
    SessionReadMessage {
        send_id: None,
        speaks_for: None,
        notice: false,
        keep: false,
        sender: None,
        notices: Vec::new(),
        created_at: None,
        completed_at: None,
        reasoning_summaries: Vec::new(),
        client_message_id: None,
        tool_times: Vec::new(),
        rich_ui: None,
        reply_method: None,
        turn_end_word: None,
        model_fallback: None,
        reply_model: None,
        written_at: None,
        delivered_as: None,
        part_keys: None,
        part_orders: Vec::new(),
        host_parts: Vec::new(),
        host_frames: None,
        joined_sends: Vec::new(),
        runner_entry: None,
        file_names: Vec::new(),
        changed_by: Vec::new(),
        ordinal,
        mid: format!("m{ordinal}"),
        message: Message::new(
            Role::User,
            vec![ContentBlock::Text {
                text: "x".repeat(len).into(),
            }],
        ),
        run: Some(broca_core::RunAttribution {
            elsewhere: false,
            delivery: None,
            run_id: "producing-run".into(),
            episode: "producing-run".into(),
            is_final: false,
        }),
        tool_calls: vec![SessionReadToolCall::new("call")
            .with_call_key("lineage:42")
            .with_dispatched_to("tool-provider")],
        described: None,
        digest: None,
        part_digests: None,
    }
}

fn page(messages: Vec<SessionReadMessage>) -> SessionReadResponse {
    let mut page: SessionReadResponse = serde_json::from_value(serde_json::json!({
        "messages": [],
        "head": {"wal_seq": 42, "sub_index": 0},
        "incarnation": "lineage",
        "history_version": 1,
        "lineage_state": {"last_run_id": "latest-run", "state": "completed", "reason": "end_turn"},
        "tools": [{"name": "lookup", "description": "d".repeat(4096), "input_schema": {"type": "object"}}],
        "tools_run_id": "latest-run"
    }))
    .unwrap();
    page.messages = messages;
    page
}

fn late(key: &str, len: usize) -> LateApprovalView {
    LateApprovalView {
        call_key: key.into(),
        elicitation_id: "e".repeat(len),
        decision: "approved".into(),
        outcome: None,
        result: None,
    }
}

#[test]
fn reply_body_cap_includes_envelope_for_tail_and_range() {
    let original = page(vec![
        message(9, THREE_MIB / 2 - 64),
        message(10, THREE_MIB / 2 - 64),
    ]);
    let raw: usize = original
        .messages
        .iter()
        .map(|m| serde_json::to_vec(&m.message).unwrap().len())
        .sum();
    assert!(raw < THREE_MIB, "the old message-only measure fits");
    assert!(serde_json::to_vec(&original).unwrap().len() > THREE_MIB);
    for tail in [false, true] {
        let mut capped = original.clone();
        cap_page_bytes(
            &mut capped,
            broca_wire::READ_DEFAULT_MAX_BYTES,
            tail,
            "test-session",
        )
        .unwrap();
        assert!(serde_json::to_vec(&capped).unwrap().len() < THREE_MIB);
        let kept = usize::from(tail);
        assert_eq!(capped.messages, original.messages[kept..kept + 1]);
        assert_eq!(capped.next_from_ordinal, if tail { None } else { Some(10) });
    }
}

#[test]
fn exact_reply_boundary_includes_changed_range_cursor() {
    let original = page(vec![message(9, 32), message(10, 32), message(11, 32)]);
    let mut expected = original.clone();
    expected.messages.truncate(2);
    expected.next_from_ordinal = Some(11);
    let bytes = serde_json::to_vec(&expected).unwrap().len() as u64;
    let mut fits = original.clone();
    cap_page_bytes(&mut fits, bytes + 1, false, "test-session").unwrap();
    assert_eq!(fits, expected);
    let mut boundary = original;
    cap_page_bytes(&mut boundary, bytes, false, "test-session").unwrap();
    assert_eq!(boundary.messages.len(), 1);
    assert_eq!(boundary.next_from_ordinal, Some(10));
    assert!(serde_json::to_vec(&boundary).unwrap().len() < bytes as usize);
}

#[test]
fn late_only_reply_counts_envelope_and_continuation_cursor() {
    let mut original = page(Vec::new());
    original.late_approvals = Some(vec![late("l:\"9", 128), late("l:\"10", 128)]);
    let mut expected = original.clone();
    expected.late_approvals.as_mut().unwrap().truncate(1);
    expected.next_late_after = Some("l:\"9".into());
    let bytes = serde_json::to_vec(&expected).unwrap().len() as u64;
    let mut capped = original;
    cap_page_bytes(&mut capped, bytes + 1, false, "test-session").unwrap();
    assert_eq!(capped, expected);
    assert!(serde_json::to_vec(&capped).unwrap().len() < (bytes + 1) as usize);
}

#[test]
fn messages_and_late_entries_share_one_reply_budget() {
    let mut original = page(vec![message(0, 128), message(1, 128)]);
    original.late_approvals = Some(vec![late("l:1", 128), late("l:2", 128)]);
    let mut expected = original.clone();
    expected.messages.truncate(1);
    expected.next_from_ordinal = Some(1);
    expected.late_approvals.as_mut().unwrap().truncate(1);
    expected.next_late_after = Some("l:1".into());
    let cap = serde_json::to_vec(&expected).unwrap().len() as u64 + 1;
    let mut capped = original;
    cap_page_bytes(&mut capped, cap, false, "test-session").unwrap();
    assert_eq!(capped, expected);
    assert!(serde_json::to_vec(&capped).unwrap().len() < cap as usize);
}

#[test]
fn oversized_atomic_items_and_fixed_metadata_are_not_truncated() {
    let original = page(vec![message(0, THREE_MIB + 1)]);
    let mut capped = original.clone();
    cap_page_bytes(&mut capped, THREE_MIB as u64, false, "test-session").unwrap();
    assert_eq!(capped, original);
    assert!(serde_json::to_vec(&capped).unwrap().len() > THREE_MIB);

    let mut original = page(Vec::new());
    original.late_approvals = Some(vec![late("l:1", THREE_MIB + 1)]);
    let mut capped = original.clone();
    cap_page_bytes(&mut capped, THREE_MIB as u64, false, "test-session").unwrap();
    assert_eq!(capped, original);

    let original = page(Vec::new());
    let mut capped = original.clone();
    cap_page_bytes(&mut capped, 1, false, "test-session").unwrap();
    assert_eq!(capped, original, "unpaged tools and metadata stay whole");
}

fn reply_bytes(page: &SessionReadResponse) -> Vec<u8> {
    #[derive(Serialize)]
    struct Reply<'a> {
        result: &'a SessionReadResponse,
    }
    serde_json::to_vec(&Reply { result: page }).unwrap()
}

fn assert_frame_parity(
    case: &str,
    mut page: SessionReadResponse,
    cap: u64,
    tail: bool,
    expected: &SessionReadResponse,
) -> Result<(), ServeError> {
    let mut counted = page.clone();
    let body_bytes = trim_and_count_page_body_bytes(&mut counted, cap, tail).unwrap();
    assert_eq!(
        broca_wire::result_frame_bytes_from_body_bytes(body_bytes),
        broca_wire::serialized_result_frame_bytes(&counted),
        "tracked frame size for {case}"
    );

    let result = cap_page_bytes(&mut page, cap, tail, "test-session");
    assert!(
        reply_bytes(&page) == reply_bytes(expected),
        "reply bytes for {case}"
    );
    result
}

#[test]
fn tracked_page_frame_matches_serialized_reply_bytes() {
    let mut original = page(vec![message(9, 128), message(10, 128)]);
    original.next_from_ordinal = Some(100);
    original.late_approvals = Some(vec![late("l:\"é", 128), late("l:10", 128)]);
    original.next_late_after = Some("l:100".into());
    let default = broca_wire::READ_DEFAULT_MAX_BYTES;
    assert_frame_parity("untrimmed", original.clone(), default, false, &original).unwrap();

    for (case, tail) in [("range", false), ("tail", true)] {
        let mut expected = original.clone();
        if tail {
            expected.messages.remove(0);
        } else {
            expected.messages.truncate(1);
            expected.next_from_ordinal = Some(10);
        }
        expected.late_approvals.as_mut().unwrap().truncate(1);
        expected.next_late_after = Some("l:\"é".into());
        let cap = serde_json::to_vec(&expected).unwrap().len() as u64 + 1;
        assert_frame_parity(case, original.clone(), cap, tail, &expected).unwrap();
    }

    let empty = page(Vec::new());
    assert_frame_parity("empty", empty.clone(), 1, true, &empty).unwrap();

    let limit = broca_wire::SUBC_MAX_FRAME_BYTES;
    let shell = page(vec![message(9, 0)]);
    let room = (limit - broca_wire::serialized_result_frame_bytes(&shell)) as usize;
    let exact = page(vec![message(9, room)]);
    assert_eq!(broca_wire::serialized_result_frame_bytes(&exact), limit);
    assert_frame_parity("frame equality", exact.clone(), default, false, &exact).unwrap();

    let overflow = page(vec![message(9, room + 1)]);
    assert_eq!(
        broca_wire::serialized_result_frame_bytes(&overflow),
        limit + 1
    );
    let error = assert_frame_parity(
        "frame overflow",
        overflow.clone(),
        default,
        false,
        &overflow,
    )
    .unwrap_err();
    let ServeError::ReplyTooLarge(detail) = error else {
        panic!("expected a typed reply-too-large refusal, got {error:?}");
    };
    assert_eq!(
        serde_json::to_value(detail).unwrap(),
        serde_json::json!({
            "bytes": limit + 1,
            "limit": limit,
            "subject": {"kind": "message", "session": "test-session", "ordinal": 9}
        })
    );

    let mut metadata = empty;
    metadata.incarnation = "x".repeat(limit as usize);
    assert!(broca_wire::serialized_result_frame_bytes(&metadata) > limit);
    assert_frame_parity(
        "metadata overflow",
        metadata.clone(),
        default,
        false,
        &metadata,
    )
    .unwrap();
}
