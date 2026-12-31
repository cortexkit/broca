use super::{hex, DecodeErrorKind, Id128, Message as _};
use crate::directory::PageRef;
use crate::head::{
    Head, LastChange, OpenLog, PendingDeletion, Residence, SessionStart, SessionTriple, WrappedKey,
};
use crate::interned::{Interned, SharedJson};
use crate::keys::Cipher;
use crate::record::{
    CallFacts, EntryFacts, Notice, ReasoningSummary, RichUi, RideNotice, StepUsage, TurnFacts,
    Unanswered, ViewRef,
};
use broca_protocol::ids::ToolCallId;
use broca_protocol::json::Json;

// Freeze the field tables from before archive imports so the old decoder cannot learn new fields.
crate::message! {
    @fixture
    #[derive(Debug)]
    struct LegacyHead {
        1 req format: u32,
        2 req session_id: Id128,
        3 req triple: SessionTriple,
        4 req incarnation: Id128,
        5 req history_version: u64,
        6 req residence: Residence,
        7 rep features: String,
        8 rep keys: WrappedKey,
        9 req generation: Id128,
        10 req next_seq: u64,
        11 opt open_log: OpenLog,
        12 opt last_change: LastChange,
        13 opt transcript_dir: PageRef,
        14 opt ledger_dir: PageRef,
        15 rep pending: PendingDeletion,
        16 opt id_index: String,
        17 opt cold_since_ms: u64,
        18 opt appends_in_conversation: bool,
        19 opt [must] cipher: Cipher,
    }
}

crate::message! {
    @fixture
    #[derive(Debug)]
    struct LegacyEntryFacts {
        1 req ordinal: u64,
        2 opt written_at_ms: u64,
        3 req tag_base: u64,
        4 opt notice: Interned<Notice>,
        5 opt usage: StepUsage,
        6 opt generated_under: Interned<ViewRef>,
        7 req native: bool,
        8 req render_tags: bool,
        9 req clean_reply: bool,
        10 req mid: String,
        11 opt run_id: Interned<str>,
        12 opt created_at_ms: u64,
        13 opt delivery_mode: Interned<str>,
        14 opt delivery_tool_call_id: String,
        15 opt client_message_id: String,
        16 opt sender: Interned<str>,
        17 opt marks: SharedJson,
        18 opt no_display_facts: bool,
        19 rep reasoning_summaries: ReasoningSummary,
        20 opt rich_ui: Interned<RichUi>,
        21 opt runner_tag_base: u64,
        22 opt legacy_view_seq: u64,
        23 rep notices: RideNotice,
        24 opt [must] named_speaker: bool,
        25 opt send_id: String,
        26 opt [must] kept_notice: bool,
        27 opt reply_method: Interned<str>,
    }
}

fn legacy_head() -> Head {
    Head {
        format: 1,
        session_id: Id128([1; 16]),
        triple: SessionTriple {
            project_root: "/synthetic".into(),
            harness: "broca".into(),
            session: "sample".into(),
        },
        incarnation: Id128([2; 16]),
        history_version: 3,
        residence: Residence::Local(()),
        features: vec!["session-storage/v1".into()],
        keys: Vec::new(),
        generation: Id128([4; 16]),
        next_seq: 5,
        open_log: Some(OpenLog {
            change: Id128([6; 16]),
            synced_len: 150,
        }),
        last_change: None,
        transcript_dir: None,
        ledger_dir: None,
        pending: Vec::new(),
        id_index: None,
        cold_since_ms: None,
        appends_in_conversation: Some(false),
        cipher: Some(Cipher::None),
        start: None,
        earlier: None,
        billing_uncertain: None,
        history_identity: None,
    }
}

fn legacy_entry_facts() -> EntryFacts {
    EntryFacts {
        ordinal: 7,
        written_at_ms: Some(301),
        tag_base: 40,
        notice: None,
        usage: None,
        generated_under: None,
        native: true,
        render_tags: true,
        clean_reply: false,
        mid: "sample-mid".into(),
        run_id: Some("sample-run".into()),
        created_at_ms: Some(300),
        delivery_mode: None,
        delivery_tool_call_id: None,
        client_message_id: None,
        sender: None,
        marks: None,
        no_display_facts: None,
        reasoning_summaries: Vec::new(),
        rich_ui: None,
        runner_tag_base: Some(22),
        legacy_view_seq: None,
        notices: Vec::new(),
        named_speaker: None,
        send_id: Some("sample-send".into()),
        kept_notice: None,
        reply_method: Some("say".into()),
        turn_end_word: None,
        imported_display: None,
        changed_by: Vec::new(),
        reply_cleaning: None,
    }
}

fn legacy_turn_facts() -> TurnFacts {
    TurnFacts {
        ordinal: 7,
        calls: vec![CallFacts {
            tool_call_id: ToolCallId("sample-call".into()),
            call_key: "sample-key".into(),
            schema_pin: None,
            carrier: Some("sample-runner".into()),
            dispatched_to: None,
            dispatched_at_ms: Some(303),
            finished_at_ms: None,
            unanswered: Some(Unanswered::Interrupted),
            tool_route: None,
            display_fact: None,
        }],
    }
}

#[test]
fn sealed_import_legacy_bytes() {
    let head = legacy_head();
    let entry = legacy_entry_facts();
    let turn = legacy_turn_facts();
    let head_bytes = head.encode();
    let entry_bytes = entry.encode();
    let turn_bytes = turn.encode();
    assert_eq!(hex(&head_bytes), concat!(
        "1001221001010101010101010101010101010101321b120a2f73796e746865746963220562726f6361320673616d706c65",
        "421002020202020202020202020202020202500362021200721273657373696f6e2d73746f726167652f7631",
        "92011004040404040404040404040404040404a00105b20115121006060606060606060606060606060606209601a00200b80202",
    ));
    assert_eq!(
        hex(&entry_bytes),
        concat!(
            "100720ad0230287001800101a2010a73616d706c652d6d6964b2010a73616d706c652d72756e",
            "c001ac02d0021692030b73616d706c652d73656e64b20303736179",
        )
    );
    assert_eq!(
        hex(&turn_bytes),
        concat!(
        "1007222e120b73616d706c652d63616c6c220a73616d706c652d6b6579420d73616d706c652d72756e6e6572",
        "60af02800103",
    )
    );
    assert_eq!(Head::decode(&head_bytes).unwrap(), head);
    assert_eq!(
        LegacyHead::decode(&head_bytes).unwrap().encode(),
        head_bytes
    );
    assert_eq!(EntryFacts::decode(&entry_bytes).unwrap(), entry);
    assert_eq!(
        LegacyEntryFacts::decode(&entry_bytes).unwrap().encode(),
        entry_bytes
    );
    assert_eq!(TurnFacts::decode(&turn_bytes).unwrap(), turn);
    assert!(serde_json::to_value(&entry)
        .unwrap()
        .get("imported_display")
        .is_none());
}

#[test]
fn sealed_import_legacy_bytes_with_delivery_tool_call_id() {
    let mut entry = legacy_entry_facts();
    entry.delivery_mode = Some("tool_result".into());
    entry.delivery_tool_call_id = Some("sample-ride".into());
    let bytes = entry.encode();
    assert_eq!(hex(&bytes), concat!(
        "100720ad0230287001800101a2010a73616d706c652d6d6964b2010a73616d706c652d72756e",
        "c001ac02d2010b746f6f6c5f726573756c74e2010b73616d706c652d72696465d0021692030b73616d706c652d73656e64b20303736179",
    ));
    assert_eq!(EntryFacts::decode(&bytes).unwrap(), entry);
    assert_eq!(LegacyEntryFacts::decode(&bytes).unwrap().encode(), bytes);
    assert_eq!(
        serde_json::to_value(&entry).unwrap()["delivery_tool_call_id"],
        "sample-ride"
    );
}

#[test]
fn sealed_import_start_requires_a_decoder_that_knows_field_20() {
    let mut head = legacy_head();
    head.start = Some(SessionStart {
        first_ordinal: 901,
        tag_before: 40,
    });
    let bytes = head.encode();
    assert_eq!(Head::decode(&bytes).unwrap(), head);
    assert_eq!(
        LegacyHead::decode(&bytes).unwrap_err().kind,
        DecodeErrorKind::MustUnderstand { field: 20 }
    );
}

#[test]
fn sealed_import_display_requires_a_decoder_that_knows_field_28() {
    let mut facts = legacy_entry_facts();
    let display = serde_json::json!({"completed_at": 304});
    facts.imported_display = Some(Box::new(Json::from_value(&display)));
    let bytes = facts.encode();
    assert_eq!(EntryFacts::decode(&bytes).unwrap(), facts);
    assert_eq!(
        serde_json::to_value(&facts).unwrap()["imported_display"],
        display
    );
    assert_eq!(
        LegacyEntryFacts::decode(&bytes).unwrap_err().kind,
        DecodeErrorKind::MustUnderstand { field: 28 }
    );
}
