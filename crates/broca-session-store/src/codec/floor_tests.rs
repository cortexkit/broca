//! Floor coverage for session data that an older decoder cannot read. Keep these assignments
//! separate from the codec declarations so adding a field or kind requires a floor decision.

use super::{FieldDescriptor, Message, Raw, Value};
use crate::fold::operations::{Operations, Owner, Pending, PendingInput, Plan};
use crate::head::Head;
use crate::record::{self, PartKind, Record};
use broca_records::floor::{
    ACCOUNT_WAIT_FEATURE as V25, ADOPT_IMPORT_FEATURE as V23, ANSWER_CHECK_FEATURE as V35,
    BILLING_BINDING_FEATURE as V31, CATALOG_TRUST_FEATURE as V16,
    CHAT_ARRIVAL_ORDER_FEATURE as V10, HARNESS_EXPORT_FEATURE as V18,
    HARNESS_FREEZE_FEATURE as V17, HOOKED_HELD_RESULT_FEATURE as V19, KNOWN_FEATURES,
    LOGICAL_SERVICE_TIER_FEATURE as V15, MODEL_CHOICE_FEATURE, OPENING_AGENT_ID_FEATURE as V34,
    PERSISTENT_REASONING_FEATURE as V8, QUEUED_ADMISSION_FEATURE as V26,
    RECORD_FIELDS_FEATURE_V1 as V1, RECORD_FIELDS_FEATURE_V2 as V2, RECORD_FIELDS_FEATURE_V3 as V3,
    RECORD_FIELDS_FEATURE_V4 as V4, RECORD_FIELDS_FEATURE_V5 as V5, RECORD_FIELDS_FEATURE_V6 as V6,
    RECORD_FIELDS_FEATURE_V7 as V7, REPLACED_HISTORY_FEATURE, REPLY_CLEANING_FEATURE as V38,
    RESTORE_BOUNDARY_FEATURE as V22, ROUTED_CONTEXT_WINDOW_FEATURE as V11,
    ROUTING_ADMISSION_FEATURE as V13, SEALED_IMPORT_FEATURE, SELECTED_TURN_FEATURE as V32,
    SEND_PROMOTED_FEATURE as V20, SEND_WAITING_FEATURE as V21, SESSION_ADOPTED_FEATURE as V14,
    SESSION_HOLD_FEATURE as V24, SPEND_CHECK_WAIT_FEATURE as V27, SPEND_RESUME_FEATURE as V37,
    STOPPED_STEP_USAGE_FEATURE as V9, TOOL_REMOVALS_FEATURE as V12, TOOL_ROUTES_FEATURE,
    WRITTEN_RECORD_FIELDS_FEATURES,
};
use std::any::TypeId;
use std::collections::BTreeSet;

const V39: &str = broca_records::floor::MODEL_CHANGE_FEATURE;
const V40: &str = broca_records::floor::KEY_SEARCH_FEATURE;
const V41: &str = broca_records::floor::SPENDING_UNSETTLED_FEATURE;

mod selected_turn;

use broca_records::floor::PREPAID_REFUSAL_FEATURE as V30;
mod spend_check;
mod spend_resume;

type FloorRow = (u32, &'static str, &'static str);

struct MessageCoverage {
    type_id: TypeId,
    name: &'static str,
    declared: &'static [FieldDescriptor],
    fields: &'static [FloorRow],
}

const fn message<T: Message + 'static>(fields: &'static [FloorRow]) -> MessageCoverage {
    MessageCoverage {
        type_id: TypeId::of::<T>(),
        name: T::NAME,
        declared: T::FIELDS,
        fields,
    }
}

const MESSAGES: &[MessageCoverage] = &[
    message::<record::Notice>(&[(3, "answer_check", V35)]),
    message::<record::Input>(&[(9, "pruned", V1), (10, "media", V1)]),
    message::<record::Assistant>(&[(10, "pruned", V1), (11, "fallback_reasoning", V3)]),
    message::<record::ToolReply>(&[(6, "media", V1)]),
    message::<record::ResultAppend>(&[(6, "send_id", V1), (7, "ride", V1)]),
    message::<record::RideEnvelope>(&[(5, "speaks_for", V1), (6, "named_speaker", V1)]),
    message::<record::RideNotice>(&[(6, "speaks_for", V1), (7, "named_speaker", V1)]),
    message::<record::EntryFacts>(&[
        (24, "named_speaker", V1),
        (26, "kept_notice", V1),
        (28, "imported_display", SEALED_IMPORT_FEATURE),
        (31, "reply_cleaning", V38),
    ]),
    message::<record::RunStart>(&[
        (28, "imported_ids", V1),
        (29, "message_marks", V1),
        (30, "named_speaker", V1),
        (31, "kept_notice", V1),
        (32, "render_identity", V1),
        (33, "model_follow", MODEL_CHOICE_FEATURE),
        (34, "refuse_spend_limit", V30),
    ]),
    message::<record::StepStart>(&[(7, "answer_check", V35)]),
    message::<record::StepEnd>(&[
        (15, "by_model", V1),
        (16, "estimated", V9),
        (17, "stopped", V9),
    ]),
    message::<record::Attempt>(&[
        (25, "stopped_usage", V9),
        (26, "estimated", V9),
        (27, "stopped_after_start", V9),
        (28, "prepaid_refusal", V30),
    ]),
    message::<record::ToolIntent>(&[(15, "wake_at_ms", V8)]),
    message::<record::Pause>(&[
        (6, "spend_limit", V6),
        (7, "routing_admission", V13),
        (8, "unsettled", V41),
    ]),
    message::<record::Resumed>(&[(8, "terminal_batch", V37)]),
    message::<record::ConfigRefrozen>(&[(5, "context_limit", V11)]),
    message::<record::HarnessHeldResult>(&[(8, "hooked", V19), (9, "media", V24)]),
    message::<record::HarnessExported>(&[(2, "receipt", V18)]),
    message::<crate::fold::operations::HarnessFreeze>(&[(3, "exports", V18)]),
    message::<record::View>(&[
        (4, "built_through", V1),
        (5, "new_signed", V1),
        (6, "applied_by", V1),
    ]),
    message::<record::QueuedSend>(&[
        (10, "media", V1),
        (11, "message_marks", V1),
        (12, "named_speaker", V1),
        (13, "kept_notice", V1),
        (14, "wait_for_account", V25),
        (15, "replaces_send_id", V32),
        (16, "refuse_spend_limit", V30),
    ]),
    message::<record::SessionOpening>(&[(5, "import_generation", V23)]),
    message::<record::SessionRefresh>(&[
        (9, "system_note", V1),
        (11, "model_timing", MODEL_CHOICE_FEATURE),
    ]),
    message::<record::RefreshApplied>(&[
        (6, "reason", V1),
        (7, "at_step", V5),
        (8, "removals", V12),
    ]),
    message::<record::PlanNote>(&[(4, "tool", V1), (5, "tool_dispatch", V1)]),
    message::<record::PlanNotes>(&[(6, "blocks", V1), (7, "moved_tools", V12)]),
    message::<record::Moved>(&[(3, "source_lineage", V1)]),
    message::<record::Steer>(&[
        (5, "media", V1),
        (6, "message_marks", V1),
        (7, "named_speaker", V1),
        (8, "kept_notice", V1),
    ]),
    message::<record::Retraction>(&[(3, "ended", V16)]),
    message::<record::WriterOpened>(&[(2, "opening_agent_id", V34)]),
    message::<record::StepRefused>(&[(9, "by_model", V1), (11, "credited", V3)]),
    message::<record::TranscriptReverted>(&[(6, "tag_high", V1)]),
    message::<Head>(&[
        (19, "cipher", V1),
        (20, "start", SEALED_IMPORT_FEATURE),
        (21, "earlier", SEALED_IMPORT_FEATURE),
        (22, "billing_uncertain", V31),
        (23, "history_identity", REPLACED_HISTORY_FEATURE),
    ]),
    message::<PendingInput>(&[
        (9, "media", V1),
        (10, "message_marks", V1),
        (11, "named_speaker", V1),
        (13, "kept_notice", V1),
    ]),
    message::<Pending>(&[
        (6, "message_marks", V1),
        (7, "named_speaker", V1),
        (11, "kept_notice", V1),
        (12, "promoted_into", V20),
        (13, "first_refused_ms", V21),
        (14, "waits_for_vault", V21),
        (16, "wait_for_account", V25),
        (17, "account_wait", V25),
        (18, "account_question", V26),
        (19, "first_spend_check_ms", V27),
        (20, "waits_for_spend_check", V27),
        (21, "spend_retry", crate::session::SPEND_RETRY_FEATURE),
        (22, "selected_turn", V32),
        (23, "refuse_spend_limit", V30),
    ]),
    message::<Operations>(&[
        (27, "source_lineage", V1),
        (33, "retention_policy", V1),
        (34, "released_at_ms", V1),
        (38, "harness_freeze", V17),
        (39, "native_run", SEALED_IMPORT_FEATURE),
        (40, "hold", V24),
        (41, "last_send_settings_seq", V39),
    ]),
    message::<Plan>(&[(13, "notes", V1)]),
    message::<Owner>(&[(9, "billing_binding", V31), (10, "opening_agent_id", V34)]),
    message::<crate::fold::operations::Run>(&[
        (36, "removals", V12),
        (37, "pending_prepaid_refusal", V30),
        (41, "answer_check_step", V35),
        (
            42,
            "step_spend_question",
            broca_records::floor::STEP_SPEND_QUESTION_FEATURE,
        ),
        (45, "model_transition", V39),
        (46, "model_placement", V39),
        (47, "key_search", V40),
    ]),
    message::<crate::fold::operations::Call>(&[
        (9, "wake_at_ms", V8),
        (10, "slept_from_ms", V8),
        (15, "saved_held_result", V17),
    ]),
    message::<crate::fold::conversation::Conversation>(&[
        (17, "persistent_notes", V8),
        (18, "latest_deadline", V8),
        (19, "high_marks", SEALED_IMPORT_FEATURE),
        (20, "episode_switch", V39),
        (21, "copied_model_boundaries", V39),
    ]),
];

/// Must-understand fields of messages that never stand in a session's files, only in the stream
/// that carries a session to another computer. The floor protects a state root from an older
/// build; such a stream is refused by the reader that gets it, so these take no floor name.
const STREAM_MESSAGES: &[(TypeId, &[(u32, &str)])] = &[(
    TypeId::of::<crate::session::moves::Header>(),
    &[(5, "left")],
)];

const KINDS: &[FloorRow] = &[
    // Transcript
    (1, "Input", V1),
    (2, "Assistant", V1),
    (3, "ToolReply", V1),
    (4, "ResultAppend", V1),
    (5, "SetupStub", V1),
    (6, "Compaction", V1),
    (7, "Marker", V1),
    (8, "EntryFacts", V1),
    (9, "TurnFacts", V1),
    (10, "PersistentNote", V8),
    // Ledger
    (64, "RunStart", V1),
    (65, "RunEnd", V1),
    (66, "StepStart", V1),
    (67, "StepEnd", V1),
    (68, "Attempt", V1),
    (69, "BatchStart", V1),
    (70, "BatchEnd", V1),
    (71, "ToolIntent", V1),
    (72, "ToolOutcome", V1),
    (73, "QueuedSend", V1),
    (74, "SessionRefresh", V1),
    (75, "StructuredResult", V1),
    (76, "Event", V1),
    (77, "Pause", V1),
    (78, "ToolHeld", V1),
    (79, "BudgetFire", V1),
    (80, "Steer", V1),
    (81, "Delivery", V1),
    (82, "CancelRequest", V1),
    (83, "Retraction", V1),
    (84, "SendEnded", V1),
    (85, "DeliveryOrdered", V1),
    (86, "View", V1),
    (87, "ViewApplied", V1),
    (88, "WriterOpened", V1),
    (89, "ChangeIntent", V1),
    (90, "ChangeAborted", V1),
    (91, "TranscriptReverted", V1),
    (92, "RecoveryCut", V1),
    (93, "Resumed", V1),
    (94, "CeilingDecided", V1),
    (95, "OutputCapLowered", V1),
    (96, "StructuredDowngraded", V1),
    (97, "Warmed", V1),
    (98, "ConfigRefrozen", V1),
    (99, "AuthRefrozen", V1),
    (100, "StepRefused", V1),
    (101, "Billed", V1),
    (102, "RefreshPolicy", V1),
    (103, "PrefixFlush", V1),
    (104, "RefreshApplied", V1),
    (105, "CompactionEnrolled", V1),
    (106, "Moved", V1),
    (107, "Fork", V1),
    (108, "Retention", V1),
    (109, "PlanNotes", V1),
    (110, "SessionAdopted", V14),
    (111, "HarnessFrozen", V17),
    (112, "HarnessThawed", V17),
    (113, "HarnessHeldResult", V17),
    (114, "HarnessExported", V18),
    (115, "SendPromoted", V20),
    (116, "SendWaiting", V21),
    (117, "RestoreBoundary", V22),
    (118, "SessionHold", V24),
    (119, "AccountWait", V25),
    (120, "QueuedAdmission", V26),
    (121, "QueuedSpendRetry", crate::session::SPEND_RETRY_FEATURE),
    (122, "BillingBinding", V31),
    (
        123,
        "StepSpendQuestion",
        broca_records::floor::STEP_SPEND_QUESTION_FEATURE,
    ),
    (124, "ModelChange", V39),
    (125, "KeySearch", V40),
];

// The existing tool-routes floor covers the routed plan variant, not the record kinds or setup
// fields that can also carry ordinary plans. Publication checks it in `session/store_features.rs`.
const ROUTED_SETUP_KIND: (u64, PartKind, &str) = (9, PartKind::RoutedPlan, TOOL_ROUTES_FEATURE);

// Members of the frozen render config (a `PartKind::RenderConfig` part, stored as JSON rather
// than as a codec message) that an older build can't resume faithfully. Each takes a floor name
// like a must-understand field.
// broca-provider checks that each name is a member `FrozenRenderConfig` serializes.
const RENDER_CONFIG_MEMBERS: &[(&str, &str)] = &[
    ("preserved_reasoning", V2),
    ("refusal_fallback_mode", V3),
    ("refusal_fallback_plan", V3),
    ("persistent_reasoning", V8),
    ("arrival_order", V10),
    ("service_tier_requested", V15),
    ("service_tier_applied", V15),
];

// The repetition marker belongs to the runner, not the provider's FrozenRenderConfig. Earlier
// values of the same member are still safe to read without this floor.
const RUN_RENDER_CONFIG_VALUES: &[(&str, u64, &str)] = &[("repetition_rules", 3, V7)];

// New values in the JSON stored in RunStart.keep_warm can make a later run refuse admission,
// even though an older codec can still read the field itself.
const KEEP_WARM_VALUES: &[(&str, &str)] = &[("tool_waits", V4)];

// Members of the Claude refusal-fallback schedule (`RefusalFallbackSchedule`, stored as JSON in
// a run start's `refusal_schedule`, a step end's `fallback` and a refusal's `schedule`) that
// change where a resumed session sends its next step or what that request holds. JSON members
// carry no must-understand bit, so each takes a floor name like a must-understand field.
const REFUSAL_SCHEDULE_MEMBERS: &[(&str, &str)] = &[
    ("category", V3),
    ("deferred", V3),
    ("idle_ttl_ms", V3),
    ("idle_since_ms", V3),
    ("kept_prefix_messages", V3),
];

// Schedule members a reader may drop without changing a resumed session's next request beyond
// what it did before they existed: each only ends a round early, so a reader without it keeps
// the round going, as it always did. They take no floor name.
const SKIPPABLE_SCHEDULE_MEMBERS: &[&str] = &["round_account", "round_view", "kept_prefix_digest"];

fn numbered_names(rows: &[FloorRow]) -> impl Iterator<Item = (u32, &'static str)> + '_ {
    rows.iter().map(|&(number, name, _)| (number, name))
}

fn must_fields(fields: &[FieldDescriptor]) -> impl Iterator<Item = (u32, &'static str)> + '_ {
    fields
        .iter()
        .filter_map(|&(number, name, must)| must.then_some((number, name)))
}

pub(crate) fn check_message<T: Message + 'static>() {
    let rows = MESSAGES
        .iter()
        .find(|message| message.type_id == TypeId::of::<T>())
        .map_or(&[][..], |message| message.fields);
    let in_a_stream = STREAM_MESSAGES
        .iter()
        .find(|(message, _)| *message == TypeId::of::<T>())
        .map_or(&[][..], |(_, fields)| fields);
    assert_eq!(
        must_fields(T::FIELDS).collect::<Vec<_>>(),
        numbered_names(rows)
            .chain(in_a_stream.iter().copied())
            .collect::<Vec<_>>(),
        "{}: update the must-understand feature-floor coverage table",
        T::NAME,
    );
}

fn check_floor(floor: &str) {
    assert!(
        KNOWN_FEATURES.contains(&floor),
        "codec coverage names an unknown floor: {floor}",
    );
}

#[test]
fn mid_run_refresh_floor_is_reader_only() {
    check_floor(V5);
    assert!(!WRITTEN_RECORD_FIELDS_FEATURES.contains(&V5));
}

#[test]
fn opening_agent_id_floor_is_reader_only() {
    assert_eq!(V34, "record-fields/v34");
    check_floor(V34);
    assert!(!WRITTEN_RECORD_FIELDS_FEATURES.contains(&V34));
}

#[test]
fn session_adopted_floor_is_not_raised_on_open() {
    assert_eq!(V23, "record-fields/v23");
    check_floor(V23);
    assert!(!WRITTEN_RECORD_FIELDS_FEATURES.contains(&V23));
    assert_eq!(V14, "record-fields/v14");
    check_floor(V14);
    assert!(!WRITTEN_RECORD_FIELDS_FEATURES.contains(&V14));
}

#[test]
fn session_hold_floor_is_not_raised_on_open() {
    assert_eq!(V24, "record-fields/v24");
    check_floor(V24);
    assert!(!WRITTEN_RECORD_FIELDS_FEATURES.contains(&V24));
}

#[test]
fn account_wait_floor_is_not_raised_on_open() {
    assert_eq!(V25, "record-fields/v25");
    check_floor(V25);
    assert!(!WRITTEN_RECORD_FIELDS_FEATURES.contains(&V25));
}

#[test]
fn queued_admission_floor_is_not_raised_on_open() {
    assert_eq!(V26, "record-fields/v26");
    check_floor(V26);
    assert!(!WRITTEN_RECORD_FIELDS_FEATURES.contains(&V26));
}

/// The fold keeps an undelivered run's end in a plain optional field: every build that knows
/// this floor knows the field, so nothing has to refuse it. It is checked here because the
/// coverage tables list only must-understand fields.
#[test]
fn catalog_trust_floor_is_not_raised_on_open() {
    assert_eq!(V16, "record-fields/v16");
    check_floor(V16);
    assert!(!WRITTEN_RECORD_FIELDS_FEATURES.contains(&V16));
    assert!(Operations::FIELDS.contains(&(37, "undelivered", false)));
}

/// A retraction that says how its send ended is refused by a build that only knows retracted
/// and refused sends. One that doesn't say keeps its bytes.
#[test]
fn an_undelivered_sends_end_round_trips_as_must_understand() {
    crate::message! {
        @fixture
        #[derive(Debug)]
        struct PreviousRetraction {
            1 req submission_id: String,
            2 opt failure: serde_json::Value,
        }
    }
    let failure = serde_json::json!({"run_id": "r", "error": {"class": "transient"}});
    for failure in [None, Some(failure)] {
        let mut plain = Vec::new();
        super::put_one(&mut plain, 1, false, &"sub-r".to_owned());
        if let Some(failure) = &failure {
            super::put_one(&mut plain, 2, false, failure);
        }
        let mut retraction = record::Retraction {
            submission_id: "sub-r".into(),
            failure,
            ended: None,
        };
        let record = Record::Retraction(retraction.clone());
        assert_eq!(record.encode_body(), plain);
        assert_eq!(Record::decode(83, &plain).unwrap(), record);
        assert!(PreviousRetraction::decode(&plain).is_ok());

        retraction.ended = Some(record::QueueEnd {
            reason: serde_json::json!({"kind": "catalog_withdrawn"}),
            at_ms: 7,
        });
        let record = Record::Retraction(retraction);
        let body = record.encode_body();
        assert_eq!(Record::decode(83, &body).unwrap(), record);
        assert_eq!(
            PreviousRetraction::decode(&body).unwrap_err().kind,
            super::DecodeErrorKind::MustUnderstand { field: 3 }
        );
    }
}

#[test]
fn logical_service_tier_floor_is_reader_only() {
    assert_eq!(V15, "record-fields/v15");
    check_floor(V15);
    assert!(!WRITTEN_RECORD_FIELDS_FEATURES.contains(&V15));
}

#[test]
fn sealed_import_floor_is_not_raised_on_open() {
    assert_eq!(SEALED_IMPORT_FEATURE, "sealed-import/v1");
    check_floor(SEALED_IMPORT_FEATURE);
    assert!(!WRITTEN_RECORD_FIELDS_FEATURES.contains(&SEALED_IMPORT_FEATURE));
}

#[test]
fn harness_freeze_floor_is_reader_only() {
    assert_eq!(V17, "record-fields/v17");
    check_floor(V17);
    assert!(!WRITTEN_RECORD_FIELDS_FEATURES.contains(&V17));
}

#[test]
fn harness_export_floor_is_not_raised_on_open() {
    assert_eq!(V18, "record-fields/v18");
    check_floor(V18);
    assert!(!WRITTEN_RECORD_FIELDS_FEATURES.contains(&V18));
}

#[test]
fn hooked_held_result_floor_is_not_raised_on_open() {
    assert_eq!(V19, "record-fields/v19");
    check_floor(V19);
    assert!(!WRITTEN_RECORD_FIELDS_FEATURES.contains(&V19));
}

#[test]
fn send_promoted_floor_is_not_raised_on_open() {
    assert_eq!(V20, "record-fields/v20");
    check_floor(V20);
    assert!(!WRITTEN_RECORD_FIELDS_FEATURES.contains(&V20));
}

#[test]
fn send_waiting_floor_is_not_raised_on_open() {
    assert_eq!(V21, "record-fields/v21");
    check_floor(V21);
    assert!(!WRITTEN_RECORD_FIELDS_FEATURES.contains(&V21));
}

#[test]
fn restore_boundary_floor_is_not_raised_on_open() {
    assert_eq!(V22, "record-fields/v22");
    check_floor(V22);
    assert!(!WRITTEN_RECORD_FIELDS_FEATURES.contains(&V22));
}

#[test]
fn reply_cleaning_floor_is_only_required_by_stamped_replies() {
    assert_eq!(V38, "record-fields/v38");
    check_floor(V38);
    assert!(!WRITTEN_RECORD_FIELDS_FEATURES.contains(&V38));

    crate::message! {
        @fixture
        #[derive(Debug, PartialEq)]
        struct PreviousFacts {
            1 req ordinal: u64,
            3 req tag_base: u64,
            7 req native: bool,
            8 req render_tags: bool,
            9 req clean_reply: bool,
            10 req mid: String,
        }
    }
    let before = PreviousFacts {
        ordinal: 2,
        tag_base: 1,
        native: true,
        render_tags: true,
        clean_reply: true,
        mid: "reply".into(),
    };
    let old_bytes = before.encode();
    let mut current = record::EntryFacts::decode(&old_bytes).unwrap();
    assert_eq!(current.encode(), old_bytes);
    assert_eq!(current.reply_cleaning(false).unwrap().plan_version(), 3);

    current.reply_cleaning = Some(broca_protocol::tags::ReplyCleaning::SECTION_SIGNS);
    let new_bytes = current.encode();
    assert_eq!(record::EntryFacts::decode(&new_bytes).unwrap(), current);
    assert_eq!(
        PreviousFacts::decode(&new_bytes).unwrap_err().kind,
        super::DecodeErrorKind::MustUnderstand { field: 31 }
    );

    let mut unreadable = old_bytes;
    super::put_one(&mut unreadable, 31, true, &7_u32);
    let error = record::EntryFacts::decode(&unreadable).unwrap_err();
    assert!(error.to_string().contains("reply_cleaning"), "{error}");
    assert_eq!(error.kind, super::DecodeErrorKind::UnknownVariant(7));
}

#[test]
fn answer_check_placement_has_a_reader_only_floor() {
    assert_eq!(
        record::Placement::read(Raw::Varint(8)).unwrap(),
        record::Placement::AnswerCheck
    );
    check_floor(V35);
    assert!(!WRITTEN_RECORD_FIELDS_FEATURES.contains(&V35));
}

#[test]
fn stopped_step_usage_floor_is_not_raised_on_open() {
    assert_eq!(V9, "record-fields/v9");
    check_floor(V9);
    assert!(!WRITTEN_RECORD_FIELDS_FEATURES.contains(&V9));
}

#[test]
fn chat_arrival_order_floor_is_not_raised_on_open() {
    assert_eq!(V10, "record-fields/v10");
    check_floor(V10);
    assert!(!WRITTEN_RECORD_FIELDS_FEATURES.contains(&V10));
}

#[test]
fn routed_context_window_floor_is_not_raised_on_open() {
    assert_eq!(V11, "record-fields/v11");
    check_floor(V11);
    assert!(!WRITTEN_RECORD_FIELDS_FEATURES.contains(&V11));
}

#[test]
fn a_refrozen_context_window_round_trips_as_must_understand() {
    crate::message! {
        @fixture
        #[derive(Debug)]
        struct PreviousRefreeze {
            1 req run_id: String,
            2 opt ts_ms: u64,
            3 req renderer_version: u32,
            4 req render_config: serde_json::Value,
        }
    }
    let unchanged = Record::ConfigRefrozen(record::ConfigRefrozen {
        run_id: "run".into(),
        ts_ms: None,
        renderer_version: 1,
        render_config: serde_json::json!({"max_output_tokens": 9_000}),
        context_limit: None,
    });
    let old = PreviousRefreeze::decode(&unchanged.encode_body()).unwrap();
    assert_eq!(old.render_config["max_output_tokens"], 9_000);

    let Record::ConfigRefrozen(mut lowered) = unchanged else {
        unreachable!()
    };
    lowered.context_limit = Some(120_000);
    let expected = Record::ConfigRefrozen(lowered);
    let body = expected.encode_body();
    assert_eq!(Record::decode(98, &body).unwrap(), expected);
    assert_eq!(
        PreviousRefreeze::decode(&body).unwrap_err().kind,
        super::DecodeErrorKind::MustUnderstand { field: 5 }
    );
}

#[test]
fn cycle_warning_floor_is_written() {
    assert_eq!(V7, "record-fields/v7");
    check_floor(V7);
    assert!(WRITTEN_RECORD_FIELDS_FEATURES.contains(&V7));
}

#[test]
fn spend_limit_pause_record_round_trips() {
    use super::put_one;

    let evidence = serde_json::json!({
        "detail": {
            "limit": {"scope": "project", "id": "test-project", "period": "day",
                "limit_nanos": 20, "spent_nanos": 19, "resets_at_ms": 30},
            "card_id": "test-card"
        },
        "request_id": "test-continuation",
        "question": {"kind": "routing_continuation", "wall_attempt_seq": 12}
    });
    let mut bytes = Vec::new();
    put_one(&mut bytes, 1, false, &"test-run".to_owned());
    put_one(&mut bytes, 2, false, &5_u64);
    put_one(&mut bytes, 6, true, &evidence);

    let record = Record::decode(77, &bytes).unwrap();
    let Record::Pause(pause) = &record else {
        panic!("expected a Pause, got {record:?}");
    };
    assert_eq!(pause.reason.as_str(), "spend_limit");
    assert_eq!(
        serde_json::to_value(pause).unwrap()["spend_limit"],
        evidence
    );
    assert_eq!(record.encode_body(), bytes);

    // Let the old shape read the reason as an integer to check the independent guard on the
    // evidence field. The real old decoder rejects the reason as well.
    crate::message! {
        @fixture
        #[derive(Debug)]
        struct PreviousPause {
            1 req run_id: String,
            2 req reason: u64,
            3 opt ts_ms: u64,
            4 opt error: broca_protocol::json::Json,
            5 opt account_limit: broca_protocol::json::Json,
        }
    }
    assert_eq!(
        PreviousPause::decode(&bytes).unwrap_err().kind,
        super::DecodeErrorKind::MustUnderstand { field: 6 }
    );
}

#[test]
fn spend_limit_pause_floor_is_raised_only_on_write() {
    assert_eq!(V6, "record-fields/v6");
    check_floor(V6);
    assert!(!WRITTEN_RECORD_FIELDS_FEATURES.contains(&V6));
    assert!(
        MESSAGES
            .iter()
            .any(|message| message.name == "Pause"
                && message.fields.contains(&(6, "spend_limit", V6)))
    );
}

#[test]
fn codec_floor_coverage() {
    assert_eq!(
        Record::KINDS,
        numbered_names(KINDS).collect::<Vec<_>>(),
        "update the record kind feature-floor coverage table",
    );
    for &(_, _, floor) in KINDS {
        check_floor(floor);
    }

    // Per-message tests catch missing rows. Check the reverse here as well: removing a
    // declaration's last [must] field would remove its generated test.
    let mut types = BTreeSet::new();
    for message in MESSAGES {
        assert!(types.insert(message.type_id), "duplicate {}", message.name);
        let declared = must_fields(message.declared).collect::<Vec<_>>();
        for &(number, name, floor) in message.fields {
            assert!(
                declared.contains(&(number, name)),
                "{}: stale feature-floor row for {number} {name}",
                message.name,
            );
            check_floor(floor);
        }
    }

    let (number, variant, floor) = ROUTED_SETUP_KIND;
    assert_eq!(PartKind::read(Raw::Varint(number)).unwrap(), variant);
    check_floor(floor);

    let mut members = BTreeSet::new();
    for &(member, floor) in RENDER_CONFIG_MEMBERS {
        assert!(
            members.insert(member),
            "duplicate render config member {member}"
        );
        check_floor(floor);
    }

    let mut values = BTreeSet::new();
    for &(member, value, floor) in RUN_RENDER_CONFIG_VALUES {
        assert!(
            values.insert((member, value)),
            "duplicate render config value"
        );
        check_floor(floor);
    }

    for &(value, floor) in KEEP_WARM_VALUES {
        check_floor(floor);
        let mode = serde_json::from_value::<broca_protocol::request::KeepWarm>(value.into())
            .expect("the reader understands the keep_warm value");
        assert_eq!(serde_json::to_value(mode).unwrap(), value);
    }

    // Every listed schedule member is one the schedule writes when it is set, so a member
    // renamed or added without a floor decision fails here.
    let schedule = broca_records::record::RefusalFallbackSchedule {
        source: broca_protocol::request::ModelHandle::new("anthropic", "claude-fable-5"),
        fallback: broca_protocol::request::ModelHandle::new("anthropic", "claude-opus-5"),
        phase: broca_records::record::RefusalFallbackPhase::Fallback { remaining: 10 },
        re_refusals: 0,
        updated_at_ms: Some(1),
        category: Some("bio".into()),
        deferred: true,
        idle_ttl_ms: Some(300_000),
        idle_since_ms: Some(1),
        kept_prefix_messages: Some(3),
        round_account: Some("account".into()),
        round_view: Some(2),
        kept_prefix_digest: Some("d".into()),
    };
    let written = serde_json::to_value(&schedule).unwrap();
    let written: BTreeSet<&str> = written
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    let original: BTreeSet<&str> = [
        "source",
        "fallback",
        "phase",
        "re_refusals",
        "updated_at_ms",
    ]
    .into();
    let listed: BTreeSet<&str> = REFUSAL_SCHEDULE_MEMBERS
        .iter()
        .map(|&(member, floor)| {
            check_floor(floor);
            member
        })
        .collect();
    let skippable: BTreeSet<&str> = SKIPPABLE_SCHEDULE_MEMBERS.iter().copied().collect();
    assert!(listed.is_disjoint(&skippable));
    assert_eq!(
        written
            .difference(&original)
            .copied()
            .collect::<BTreeSet<_>>(),
        listed.union(&skippable).copied().collect::<BTreeSet<_>>(),
        "update the refusal schedule member feature-floor coverage table",
    );
}

/// Persistent-reasoning runs are written now, one release after the reader that first knew
/// them: the floor is written, and raised before the first record that needs it.
#[test]
fn persistent_reasoning_floor_is_written() {
    check_floor(V8);
    assert!(WRITTEN_RECORD_FIELDS_FEATURES.contains(&V8));
    assert!(KINDS.contains(&(10, "PersistentNote", V8)));
    assert!(RENDER_CONFIG_MEMBERS.contains(&("persistent_reasoning", V8)));
}

/// A build from before persistent reasoning refuses a sleeping call's intent and the fold state
/// holding it, rather than settle the sleep as a call that may have run.
#[test]
fn an_older_reader_refuses_a_sleep_intent_and_its_fold_state() {
    use super::put_one;

    let intent = record::ToolIntent {
        run_id: "run".into(),
        batch_id: "run-b1".into(),
        tool_call_id: broca_protocol::ids::ToolCallId("call_1".into()),
        tool_name: Some("clock.sleep".into()),
        module_id: None,
        args_digest: super::Digest([7; 32]),
        args: None,
        call_key: Some("s:4".into()),
        approval_digest: None,
        dispatched_at_ms: Some(1_000),
        schema_pin: None,
        hooks: None,
        key_derived: None,
        tool_route: None,
        wake_at_ms: Some(6_000),
    };
    let record = Record::ToolIntent(intent.clone());
    let bytes = record.encode_body();
    assert_eq!(Record::decode(71, &bytes).unwrap(), record);
    crate::message! {
        @fixture
        #[derive(Debug)]
        struct PreviousToolIntent {
            1 req run_id: String,
            2 req batch_id: String,
            3 req tool_call_id: broca_protocol::ids::ToolCallId,
            4 opt tool_name: String,
            5 opt module_id: String,
            6 req args_digest: super::Digest,
            7 opt args: broca_protocol::json::Json,
            8 opt call_key: String,
            9 opt approval_digest: String,
            10 opt dispatched_at_ms: u64,
            11 opt schema_pin: broca_protocol::json::Json,
            12 opt hooks: broca_protocol::json::Json,
            13 opt key_derived: bool,
            14 opt tool_route: broca_protocol::json::Json,
        }
    }
    assert_eq!(
        PreviousToolIntent::decode(&bytes).unwrap_err().kind,
        super::DecodeErrorKind::MustUnderstand { field: 15 }
    );
    // An ordinary intent keeps the bytes an older reader takes.
    let plain = Record::ToolIntent(record::ToolIntent {
        wake_at_ms: None,
        ..intent
    });
    assert!(PreviousToolIntent::decode(&plain.encode_body()).is_ok());

    let mut call = Vec::new();
    put_one(
        &mut call,
        1,
        false,
        &broca_protocol::ids::ToolCallId("call_1".into()),
    );
    put_one(&mut call, 2, false, &true);
    put_one(&mut call, 9, true, &6_000_u64);
    put_one(&mut call, 10, true, &1_000_u64);
    crate::message! {
        @fixture
        #[derive(Debug)]
        struct PreviousCall {
            1 req id: broca_protocol::ids::ToolCallId,
            2 req intent: bool,
            3 opt held: bool,
            4 opt terminal: record::CallOutcome,
            5 opt key: String,
            6 opt held_reply: record::ToolHeld,
            7 opt args: broca_protocol::json::Json,
            8 req routed: bool,
        }
    }
    assert_eq!(
        PreviousCall::decode(&call).unwrap_err().kind,
        super::DecodeErrorKind::MustUnderstand { field: 9 }
    );
}

/// The stored provider item is a content block an older build can't read, so it refuses the
/// whole message rather than drop the item and send different bytes.
#[test]
fn provider_items_round_trip_and_an_unknown_block_is_refused() {
    use broca_protocol::content::{ContentBlock, EncryptedReasoningFormat};
    let block = ContentBlock::ProviderItem {
        data: r#"{"type":"reasoning_deadline","id":"rd_1","deadline":"2026-12-08T14:00:00Z","reason":"activated"}"#.into(),
        provider_format: EncryptedReasoningFormat::OpenAiResponses,
    };
    let mut bytes = Vec::new();
    block.write(&mut bytes);
    assert_eq!(ContentBlock::read(Raw::Len(&bytes)).unwrap(), block);
    // The same block under a variant number this build doesn't know, as an older build sees
    // variant 9.
    let mut unknown = bytes.clone();
    // The variant's key comes first: field 9, length-delimited, as a two-byte varint.
    assert_eq!(unknown[..2], [0x92, 0x01]);
    unknown[0] = 0xf2;
    assert_eq!(
        ContentBlock::read(Raw::Len(&unknown)).unwrap_err().kind,
        super::DecodeErrorKind::UnknownVariant(15)
    );
}
