use broca_protocol::caller::RunFinishReason;
use broca_protocol::content::{ContentBlock, FinishReason, Message, Role, ToolOutput, ToolResult};
use broca_protocol::ids::{MessageId, ToolCallId};
use broca_protocol::request::ModelHandle;
use broca_protocol::usage::Usage;

use super::*;
use crate::codec::{DecodeErrorKind, Digest};

fn model() -> ModelHandle {
    ModelHandle {
        provider_module_id: "anthropic".into(),
        model_id: "claude-opus-5".into(),
    }
}

#[test]
fn cache_write_lifetimes_roundtrip_in_step_end_record() {
    let mut record = one_of_each()
        .into_iter()
        .find(|record| matches!(record, Record::StepEnd(_)))
        .unwrap();
    let Record::StepEnd(end) = &mut record else {
        unreachable!()
    };
    end.usage = Some(Usage {
        cache_write_tokens: Some(30),
        cache_write_5m_tokens: Some(10),
        cache_write_1h_tokens: Some(20),
        ..Usage::default()
    });
    end.total_usage = end.usage;
    let bytes = record.encode_body();
    assert_eq!(Record::decode(record.kind(), &bytes).unwrap(), record);
}

#[test]
fn stored_attempt_and_warm_billing_read_only_valid_credit_members() {
    use broca_records::{PaidCreditDetails, PaidCredits};
    use serde_json::json;

    let usage = Usage {
        input_tokens: Some(12),
        output_tokens: Some(2),
        ..Usage::default()
    };
    let mut checked = 0;
    for mut record in client_mode_records() {
        let billing = match &mut record {
            Record::Attempt(attempt) => {
                attempt.stopped_usage = Some(usage);
                &mut attempt.billing
            }
            Record::Warmed(warm) => {
                warm.usage = usage;
                &mut warm.billing
            }
            _ => continue,
        };
        *billing = Some(json!({"admission_id": "synthetic-admission"}).into());
        let legacy_bytes = record.encode_body();
        let legacy = Record::decode(record.kind(), &legacy_bytes).unwrap();
        assert_eq!(legacy.encode_body(), legacy_bytes);

        for (estimate, provider, expected) in [
            (json!(false), json!(false), (None, Some(false))),
            (json!("true"), json!(true), (None, Some(true))),
            (
                json!(true),
                json!({"invalid": true}),
                (Some(PaidCredits), None),
            ),
            (json!(true), json!(null), (Some(PaidCredits), None)),
        ] {
            let mut record = record.clone();
            let billing = match &mut record {
                Record::Attempt(attempt) => &mut attempt.billing,
                Record::Warmed(warm) => &mut warm.billing,
                _ => unreachable!(),
            };
            *billing = Some(
                json!({
                    "admission_id": "synthetic-admission",
                    "paid_credits": estimate,
                    "provider_paid_credits": provider,
                })
                .into(),
            );

            let replayed = Record::decode(record.kind(), &record.encode_body()).unwrap();
            let (billing, replayed_usage) = match &replayed {
                Record::Attempt(attempt) => (&attempt.billing, attempt.stopped_usage),
                Record::Warmed(warm) => (&warm.billing, Some(warm.usage)),
                _ => unreachable!(),
            };
            assert_eq!(replayed_usage, Some(usage));
            let read = PaidCreditDetails::from_billing(billing.as_ref());
            assert_eq!((read.paid_credits, read.provider_paid_credits), expected);
            assert_eq!(
                billing.as_ref().unwrap().parse()["admission_id"],
                "synthetic-admission"
            );
        }
        checked += 1;
    }
    assert_eq!(checked, 2);
}

#[test]
fn stopped_step_usage_round_trips_and_an_older_decoder_refuses_it() {
    crate::message! {
        @fixture
        #[derive(Debug)]
        struct PreviousStepEnd {
            1 req run_id: String,
            2 req step_id: u64,
            5 req retries_used: u32,
            8 req call_count: u32,
        }
    }
    crate::message! {
        @fixture
        #[derive(Debug)]
        struct PreviousAttempt {
            1 req run_id: String,
            2 req step_id: u64,
            3 req attempt: u32,
            5 req outcome: String,
            7 req request_body_len: u64,
            8 req request_body_sha256: Digest,
            9 req response_body_len: u64,
            10 req response_body_sha256: Digest,
            11 req ts_ms: u64,
        }
    }
    let usage = Usage {
        input_tokens: Some(80),
        output_tokens: Some(9),
        ..Usage::default()
    };
    let estimated = vec!["output_tokens".to_owned()];
    for mut record in one_of_each() {
        let expected = match &mut record {
            Record::StepEnd(end) => {
                end.by_model.clear();
                end.usage = Some(usage);
                assert!(
                    PreviousStepEnd::decode(&Record::StepEnd(end.clone()).encode_body()).is_ok()
                );
                end.stopped = Some(true);
                end.estimated.clone_from(&estimated);
                16
            }
            Record::Attempt(attempt) => {
                assert!(
                    PreviousAttempt::decode(&Record::Attempt(attempt.clone()).encode_body())
                        .is_ok()
                );
                attempt.outcome = "interrupted".into();
                attempt.stopped_usage = Some(usage);
                attempt.estimated.clone_from(&estimated);
                attempt.stopped_after_start = Some(true);
                25
            }
            _ => continue,
        };
        let bytes = record.encode_body();
        assert_eq!(Record::decode(record.kind(), &bytes).unwrap(), record);
        let error = if expected == 16 {
            PreviousStepEnd::decode(&bytes).unwrap_err()
        } else {
            PreviousAttempt::decode(&bytes).unwrap_err()
        };
        assert_eq!(
            error.kind,
            DecodeErrorKind::MustUnderstand { field: expected }
        );
    }
}

#[test]
fn tool_routes_unsent_terminal_intent_correlation_is_optional_and_skippable() {
    for outcome in [CallOutcome::NotDispatched, CallOutcome::Interrupted] {
        pin_unsent_marker(outcome);
    }
}

fn pin_unsent_marker(end: CallOutcome) {
    let mut record = one_of_each()
        .into_iter()
        .find(|r| matches!(r, Record::ToolOutcome(_)))
        .unwrap();
    let Record::ToolOutcome(outcome) = &mut record else {
        unreachable!()
    };
    outcome.outcome = end;
    let before = record.encode_body();
    let Record::ToolOutcome(outcome) = &mut record else {
        unreachable!()
    };
    outcome.unsent_intent_key = Some("lineage:5".into());
    let after = record.encode_body();
    assert!(after.starts_with(&before));
    let field = crate::codec::Fields::new(&after[before.len()..], "ToolOutcome")
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(field.number, 13);
    assert!(!field.must);
    assert_eq!(Record::decode(record.kind(), &after).unwrap(), record);
}

/// One record of every kind, with optional members set, so a kind that fails to round-trip or
/// is missing from this list shows up here.
pub(super) fn one_of_each() -> Vec<Record> {
    let usage = Usage {
        input_tokens: Some(2),
        output_tokens: Some(0),
        ..Usage::default()
    };
    let result = ToolResult {
        tool_call_id: ToolCallId("c1".into()),
        output: ToolOutput::Text { text: "ok".into() },
        cut: None,
        provider_error_code: None,
        refused: false,
        is_error: false,
    };
    let part = PartRef {
        kind: PartKind::Tools,
        digest: Digest([7; 32]),
    };
    vec![
        Record::Input(Input {
            media: Vec::new(),
            run_id: "run-1".into(),
            placement: Placement::RunInput,
            message: std::sync::Arc::new(Message::new(
                Role::User,
                vec![ContentBlock::Text { text: "hi".into() }],
            )),
            written_at_ms: Some(1),
            submission_id: Some("sub".into()),
            notice: Some(Notice {
                sender: "magic-context".into(),
                template: None,
                answer_check: None,
            }),
            tags_v1: Some(serde_json::json!({"parts": [3]})),
            receipt_seq: Some(4),
            pruned: Vec::new(),
        }),
        Record::Assistant(Assistant {
            run_id: "run-1".into(),
            step_id: 1,
            provider_message_id: MessageId("msg_1".into()),
            message: std::sync::Arc::new(Message::assistant_from(
                vec![ContentBlock::Text { text: "OK".into() }],
                model(),
            )),
            usage: Some(usage),
            written_at_ms: Some(2),
            last_content_at_ms: None,
            budget_finalize: None,
            tags_v1: None,
            pruned: Vec::new(),
            fallback_reasoning: Vec::new(),
        }),
        Record::ToolReply(ToolReply {
            run_id: "run-1".into(),
            batch_id: Some("b1".into()),
            result: result.clone(),
            finished_at_ms: Some(3),
            tags_v1: None,
            media: Vec::new(),
        }),
        Record::ResultAppend(ResultAppend {
            send_id: None,
            run_id: "run-1".into(),
            tool_call_id: ToolCallId("c1".into()),
            text: "reminder".into(),
            notice: None,
            written_at_ms: None,
            ride: Some(RideEnvelope {
                named_speaker: None,
                call_key: "lineage:4".into(),
                sender: "reminders".into(),
                forms: vec!["tool_result".into(), "turn_system".into()],
                form: RideForm::Append,
                speaks_for: None,
            }),
        }),
        Record::SetupStub(SetupStub {
            parts: vec![part.clone()],
            model: model(),
            tool_names: vec!["read".into(), "bash".into()],
            render_key: Some(Digest([4; 32])),
        }),
        Record::Compaction(Compaction {
            version: 2,
            body: serde_json::json!({"first_kept_ordinal": 12}).into(),
        }),
        Record::RunStart(Box::new(RunStart {
            named_speaker: None,
            kept_notice: None,
            imported_ids: None,
            render_identity: None,
            model_follow: None,
            refuse_spend_limit: None,
            message_marks: None,
            run_id: "run-1".into(),
            model: model(),
            setup: vec![part],
            renderer_version: 3,
            submission_id: None,
            send_id: Some("s".into()),
            request_identity_digest: None,
            ts_ms: Some(0),
            written_at_ms: None,
            session_class: Some("mason".into()),
            retention_secs: None,
            title: None,
            context_limit: Some(1_000_000),
            service_tier: None,
            route_decision_id: None,
            compaction_plan_version: Some(2),
            auth_selection: None,
            run_choices: Some(serde_json::json!({"generation": {"max_output_tokens": 2048}})),
            origin: Some(serde_json::json!({"kind": "fresh"})),
            principal: None,
            scope: None,
            hooks: None,
            keep_warm: None,
            on_restart: None,
            seeded: None,
            refusal_schedule: None,
        })),
        Record::RunEnd(RunEnd {
            run_id: "run-1".into(),
            reason: RunFinishReason::Interrupted,
            usage: Some(usage),
            ts_ms: Some(9),
            retries_used: 0,
            interrupt_reason: Some("shutdown".into()),
            error: None,
        }),
        Record::StepStart(StepStart {
            run_id: "run-1".into(),
            answer_check: None,
            step_id: 1,
            mid: Some("gabc.4".into()),
            started_at_ms: None,
            account_ref: None,
            steers: Vec::new(),
        }),
        Record::StepEnd(StepEnd {
            run_id: "run-1".into(),
            step_id: 1,
            usage: Some(usage),
            finish_reason: Some(FinishReason::ToolCalls),
            retries_used: 1,
            service_tier_used: Some("default".into()),
            speed_used: None,
            call_count: 1,
            fallback: None,
            hooks: None,
            budget_finalize: None,
            total_usage: None,
            stop_met: None,
            limiting_stop_met: None,
            estimated: Vec::new(),
            stopped: None,
            by_model: vec![ModelStepUsage {
                provider: "anthropic".into(),
                model: "claude".into(),
                variant: Some("high".into()),
                usage,
            }],
        }),
        Record::Attempt(Box::new(Attempt {
            run_id: "run-1".into(),
            step_id: 1,
            attempt: 0,
            attempt_id: None,
            outcome: "complete".into(),
            http_status: Some(200),
            request_body_len: 16_657,
            request_body_sha256: Digest([1; 32]),
            response_body_len: 1_727,
            response_body_sha256: Digest([2; 32]),
            ts_ms: 5,
            sent_at_ms: Some(4),
            first_content_at_ms: Some(4),
            last_content_at_ms: Some(5),
            transport: Some("https".into()),
            served_account_ref: None,
            billing: None,
            telemetry: Some(serde_json::json!({"max_content_gap_ms": 613}).into()),
            reached_cache: Some(true),
            requested_cache_ttl_ms: Some(300_000),
            tools_digest: None,
            system_digest: None,
            signed_floor: None,
            removed_reasoning: Vec::new(),
            stopped_usage: None,
            estimated: Vec::new(),
            stopped_after_start: None,
            prepaid_refusal: None,
        })),
        Record::BatchStart(BatchStart {
            run_id: "run-1".into(),
            batch_id: "b1".into(),
            step_id: 1,
            planned: vec![ToolCallId("c1".into())],
            mid: Some("gabc.9".into()),
            shown_tags: Vec::new(),
        }),
        Record::BatchEnd(BatchEnd {
            run_id: "run-1".into(),
            batch_id: "b1".into(),
        }),
        Record::ToolIntent(ToolIntent {
            run_id: "run-1".into(),
            batch_id: "b1".into(),
            tool_call_id: ToolCallId("c1".into()),
            tool_name: Some("read".into()),
            module_id: Some("aft".into()),
            args_digest: Digest([3; 32]),
            args: None,
            call_key: Some("lineage:12".into()),
            approval_digest: None,
            dispatched_at_ms: Some(6),
            schema_pin: None,
            hooks: None,
            key_derived: None,
            tool_route: None,
            wake_at_ms: None,
        }),
        Record::ToolOutcome(ToolOutcome {
            display_fact: None,
            activity_watermark_ms: None,
            yielded_by: None,
            unsent_intent_key: None,
            run_id: "run-1".into(),
            batch_id: "b1".into(),
            tool_call_id: ToolCallId("c1".into()),
            outcome: CallOutcome::Completed,
            result_digest: Digest([4; 32]),
            is_error: false,
            reason: None,
            finished_at_ms: Some(7),
            detail: None,
            hooks: None,
            call_key: None,
        }),
        Record::QueuedSend(QueuedSend {
            wait_for_account: None,
            replaces_send_id: None,
            refuse_spend_limit: None,
            named_speaker: None,
            kept_notice: None,
            media: Vec::new(),
            submission_id: "sub".into(),
            send_id: Some("s2".into()),
            input: vec![Message::new(
                Role::User,
                vec![ContentBlock::Text {
                    text: "next".into(),
                }],
            )],
            setup: vec![],
            written_at_ms: Some(8),
            ts_ms: None,
            request: Some(serde_json::json!({"model": {}}).into()),
            receipt: None,
            delivery: Some("interrupt".into()),
            message_marks: None,
        }),
        Record::SessionRefresh(SessionRefresh {
            generation: 2,
            policy: "immediately".into(),
            run_in_progress: false,
            applies_from_next_run: true,
            setup: vec![],
            manifest: None,
            selection: Some(serde_json::json!({"provider": "p", "model": "m"})),
            refetch: Vec::new(),
            system_note: Some("Answer in French.".into()),
            accepted_at_ms: Some(9),
            model_timing: None,
        }),
        Record::RefreshPolicy(RefreshPolicy {
            generation: 2,
            policy: "on_prefix_rebuild".into(),
            send_id: "policy-1".into(),
        }),
        Record::PrefixFlush(PrefixFlush {
            send_id: "flush-1".into(),
            pending_generation: Some(2),
        }),
        Record::RefreshApplied(RefreshApplied {
            generation: 2,
            applied_by: "fold".into(),
            manifest_digest: "m".into(),
            composition_digest: Some("c".into()),
            absent_items: vec![serde_json::json!({"provider": "p", "kind": "tool"})],
            reason: Some("no_note_form".into()),
            at_step: None,
            removals: Vec::new(),
        }),
        Record::StructuredResult(StructuredResult {
            run_id: "run-1".into(),
            result: serde_json::json!({"ok": true}),
        }),
        Record::Event(Event {
            name: "run_paused".into(),
            run_id: Some("run-1".into()),
            body: Some(serde_json::json!({"reason": "restart"})),
        }),
        Record::RestoreBoundary(RestoreBoundary {
            at_ms: 1_800_000_000_000,
        }),
        Record::SessionHold(SessionHold {
            on: true,
            rev: 1,
            reason: Some("owner_hold".into()),
            at_ms: 1_800_000_000_000,
        }),
        Record::AccountWait(AccountWait {
            submission_id: "sub".into(),
            since_ms: 1_800_000_000_000,
            cause_since_ms: 1_800_000_000_000,
            reason: AccountWaitReason::AccountLimit,
            next_ms: Some(1_800_000_001_000),
            pool_reset: None,
        }),
        Record::QueuedAdmission(QueuedAdmission {
            submission_id: "sub-fixture-run".into(),
            previous_id: Some("fixture-run".into()),
            question: Box::new(
                AccountQuestion::read(Raw::Len(
                    include_str!("account_question/account_question.golden.json")
                        .trim_end()
                        .as_bytes(),
                ))
                .unwrap(),
            ),
        }),
        Record::QueuedSpendRetry(
            QueuedSpendRetry::new(
                "sub-fixture-run".into(),
                AccountQuestion::read(Raw::Len(
                    include_str!("account_question/account_question.golden.json")
                        .trim_end()
                        .as_bytes(),
                ))
                .unwrap(),
                "fixture choice".into(),
                40,
                50,
                45,
            )
            .unwrap(),
        ),
        Record::StepSpendQuestion(
            StepSpendQuestion::new(
                StepSpendQuestionInput {
                    run_id: "fixture-run".into(),
                    step_id: 1,
                    placement_id: "fixture-placement".into(),
                    issuer: "fixture-issuer".into(),
                    started_at_ms: 40,
                    credential_id: "fixture-credential".into(),
                    phase: StepSpendPhase::Lookup,
                },
                r#"{"est_cost_nanos":42,"kind":"model"}"#,
            )
            .unwrap()
            .into(),
        ),
    ]
}

#[test]
fn source_lineage_round_trips_with_a_must_understand_bit() {
    let moved = Moved {
        move_id: "move".into(),
        source_activity_ms: 9,
        source_lineage: Some("0190a6b2-0000-7000-8000-000000000001".into()),
    };
    let record = Record::Moved(moved);
    let body = record.encode_body();
    assert_eq!(Record::decode(record.kind(), &body).unwrap(), record);
    let field = crate::codec::Fields::new(&body, "old reader")
        .map(Result::unwrap)
        .find(|field| field.number == 3)
        .unwrap();
    assert!(field.must);
    assert!(matches!(
        crate::codec::skip_unknown(field, "old reader")
            .unwrap_err()
            .kind,
        crate::codec::DecodeErrorKind::MustUnderstand { field: 3 }
    ));
    let old_move = Record::Moved(Moved {
        move_id: "move".into(),
        source_activity_ms: 9,
        source_lineage: None,
    });
    let body = old_move.encode_body();
    assert_eq!(Record::decode(old_move.kind(), &body).unwrap(), old_move);
    assert!(!crate::codec::Fields::new(&body, "old move")
        .map(Result::unwrap)
        .any(|field| field.number == 3));
}

#[test]
fn a_fork_fact_keeps_its_kind_number_and_bytes() {
    // A fork's facts are read back by later builds, so their kind number and encoding are
    // pinned: field numbers in order, the event as its declared number, usage as compact JSON.
    let record = Record::Fork(Fork {
        fork_id: "f".into(),
        event: ForkEvent::AskFinished,
        at_ms: 300,
        ask_id: Some("a".into()),
        attempt: Some(2),
        question: None,
        answer: Some("x".into()),
        finish: Some("end_turn".into()),
        usage: Some(serde_json::json!({"input_tokens": 1})),
        principal: None,
        base: None,
        admission_id: None,
        idle_ms: None,
        retain_ms: None,
        detail: None,
        effort: None,
        effort_applied: None,
    });
    assert_eq!(record.kind(), 107);
    assert_eq!(record.stream(), Stream::Ledger);
    let body = record.encode_body();
    assert_eq!(
        crate::codec::hex(&body),
        concat!(
            "120166",
            "2004",
            "30ac02",
            "420161",
            "5002",
            "720178",
            "820108656e645f7475726e",
            "9201127b22696e7075745f746f6b656e73223a317d",
        )
    );
    assert_eq!(Record::decode(107, &body).unwrap(), record);
}

#[test]
fn a_retention_fact_keeps_its_kind_number_and_bytes() {
    // A session's frozen policy and its release decide when it is deleted, and later builds read
    // them back, so the kind number and encoding are pinned: the event as its declared number,
    // the policy as compact JSON.
    let record = Record::Retention(Retention {
        event: RetentionEvent::Set,
        at_ms: 300,
        policy: Some(serde_json::json!({"keep": "none"})),
    });
    assert_eq!(record.kind(), 108);
    assert_eq!(record.stream(), Stream::Ledger);
    assert_eq!(record.activity_ms(), None);
    let body = record.encode_body();
    assert_eq!(
        crate::codec::hex(&body),
        concat!("1001", "20ac02", "320f7b226b656570223a226e6f6e65227d")
    );
    assert_eq!(Record::decode(108, &body).unwrap(), record);
    let released = Record::Retention(Retention {
        event: RetentionEvent::Released,
        at_ms: 300,
        policy: None,
    });
    let body = released.encode_body();
    assert_eq!(crate::codec::hex(&body), "100220ac02");
    assert_eq!(Record::decode(108, &body).unwrap(), released);
}

#[test]
fn plan_notes_keep_their_kind_number_and_bytes() {
    // A session's delivered plan notes render byte for byte in every later request until their
    // change applies, including after a restart, so the kind number and encoding are pinned:
    // field numbers in order, each note a nested message with its kind as its declared number.
    let record = Record::PlanNotes(PlanNotes {
        blocks: None,
        moved_tools: Vec::new(),
        generation: 2,
        anchor: 7,
        notes: vec![PlanNote {
            kind: PlanNoteKind::System,
            text: "n".into(),
            form: "turn_system".into(),
            tool: None,
            tool_dispatch: None,
        }],
        refused_tools: vec!["t".into()],
        model_key: "p:m".into(),
    });
    assert_eq!(record.kind(), 109);
    assert_eq!(record.stream(), Stream::Ledger);
    assert_eq!(record.activity_ms(), None);
    let body = record.encode_body();
    assert_eq!(
        crate::codec::hex(&body),
        concat!(
            "1002",
            "2007",
            "3212",
            "1001",
            "22016e",
            "320b7475726e5f73797374656d",
            "420174",
            "5203703a6d",
        )
    );
    assert_eq!(Record::decode(109, &body).unwrap(), record);
}

#[test]
fn plan_note_restoration_decodes_only_the_pinned_wording() {
    let restoration = |text: &str| PlanNote {
        kind: PlanNoteKind::ToolRestored,
        text: text.into(),
        form: "turn_system".into(),
        tool: None,
        tool_dispatch: None,
    };
    let note = restoration("Tool \"a\"b\" is now available.");
    let bytes = CodecMessage::encode(&note);
    assert_eq!(bytes[..2], [0x10, 4]);
    assert_eq!(
        PlanNote::decode(&bytes).unwrap().restored_tool(),
        Some("a\"b")
    );
    for text in ["Tool \"\" is now available.", "Tool \"read\" is available."] {
        let error = PlanNote::decode(&CodecMessage::encode(&restoration(text))).unwrap_err();
        assert_eq!(error.at, "PlanNote.text");
        assert!(matches!(error.kind, DecodeErrorKind::BadValue(_)));
    }
}

#[test]
fn tool_addition_is_a_must_understand_note_with_canonical_schema_text() {
    use crate::codec::Message as _;
    let note = PlanNote {
        kind: PlanNoteKind::ToolAddition,
        text: String::new(),
        form: "responses_additional_tools".into(),
        tool: Some(PlanNoteTool {
            name: "read".into(),
            description: "Read a file".into(),
            input_schema: r#"{"type":"object"}"#.into(),
        }),
        tool_dispatch: Some(r#"{"module":"files"}"#.into()),
    };
    let bytes = note.encode();
    let required: Vec<_> = crate::codec::Fields::new(&bytes, "plan note")
        .map(Result::unwrap)
        .filter(|field| field.must)
        .map(|field| field.number)
        .collect();
    assert_eq!(required, [4, 5]);
    assert_eq!(PlanNote::decode(&bytes).unwrap(), note);
}

#[test]
fn a_system_note_and_an_apply_reason_are_must_understand() {
    // A reader that skipped the note would render a session's runs without it, and one that
    // skipped the reason would report a forced apply as an ordinary one.
    for (record, number) in [
        (
            Record::SessionRefresh(SessionRefresh {
                generation: 1,
                policy: "notes_until_rebuild".into(),
                run_in_progress: false,
                applies_from_next_run: false,
                setup: vec![],
                manifest: None,
                selection: None,
                refetch: Vec::new(),
                system_note: Some("note".into()),
                accepted_at_ms: None,
                model_timing: None,
            }),
            9,
        ),
        (
            Record::RefreshApplied(RefreshApplied {
                generation: 1,
                applied_by: "fold".into(),
                manifest_digest: "m".into(),
                composition_digest: None,
                absent_items: vec![],
                reason: Some("no_note_form".into()),
                at_step: None,
                removals: Vec::new(),
            }),
            6,
        ),
        (
            Record::RefreshApplied(RefreshApplied {
                generation: 2,
                applied_by: "fold".into(),
                manifest_digest: "m".into(),
                composition_digest: None,
                absent_items: vec![],
                reason: None,
                at_step: Some(2),
                removals: Vec::new(),
            }),
            7,
        ),
    ] {
        let body = record.encode_body();
        assert_eq!(Record::decode(record.kind(), &body).unwrap(), record);
        let field = crate::codec::Fields::new(&body, "old reader")
            .map(Result::unwrap)
            .find(|field| field.number == number)
            .unwrap();
        assert!(field.must, "{} field {number}", record.name());
    }
}

/// The refusal-fallback facts round-trip. The fallback model's reasoning marks and a pending
/// credited retry carry the must-understand bit, because a reader that skipped them would render
/// or route a resumed run differently; the refusal's category and the attempt's removed blocks
/// are evidence an older reader may skip. A record without them keeps its old bytes.
#[test]
fn refusal_fallback_facts_round_trip_with_their_must_understand_bits() {
    let records = one_of_each();
    let pick = |kind: &str| {
        records
            .iter()
            .find(|record| record.name() == kind)
            .cloned()
            .unwrap()
    };
    let (assistant, attempt) = (pick("Assistant"), pick("Attempt"));
    let refused = Record::StepRefused(StepRefused {
        run_id: "r".into(),
        step_id: 1,
        usage: Usage::default(),
        served_model: None,
        usage_iterations: None,
        discarded_blocks: 2,
        schedule: serde_json::json!({}),
        ts_ms: None,
        by_model: Vec::new(),
        category: None,
        credited: None,
    });
    let numbers = |record: &Record| {
        crate::codec::Fields::new(&record.encode_body(), "old reader")
            .map(Result::unwrap)
            .map(|field| field.number)
            .collect::<Vec<_>>()
    };
    assert!(!numbers(&assistant).contains(&11));
    assert!(!numbers(&refused).iter().any(|number| *number >= 10));
    assert!(!numbers(&attempt).contains(&24));
    let mut marked = assistant;
    let Record::Assistant(record) = &mut marked else {
        unreachable!()
    };
    record.fallback_reasoning = vec![0, 2];
    let mut credited = refused;
    let Record::StepRefused(record) = &mut credited else {
        unreachable!()
    };
    record.category = Some("cyber".into());
    record.credited = Some(true);
    let mut removed = attempt;
    let Record::Attempt(record) = &mut removed else {
        unreachable!()
    };
    record.removed_reasoning = vec![RemovedReasoning {
        mid: "m7".into(),
        part: 1,
    }];
    for (record, number, must) in [
        (&marked, 11, true),
        (&credited, 10, false),
        (&credited, 11, true),
        (&removed, 24, false),
    ] {
        let body = record.encode_body();
        assert_eq!(&Record::decode(record.kind(), &body).unwrap(), record);
        let field = crate::codec::Fields::new(&body, "old reader")
            .map(Result::unwrap)
            .find(|field| field.number == number)
            .unwrap();
        assert_eq!(field.must, must, "{} field {number}", record.name());
    }
}

#[test]
fn every_kind_round_trips_under_its_own_number_and_stream() {
    let records = one_of_each();
    let mut kinds: Vec<u32> = records.iter().map(Record::kind).collect();
    kinds.dedup();
    assert_eq!(kinds.len(), records.len(), "one record per kind");
    for record in records {
        let body = record.encode_body();
        let back = Record::decode(record.kind(), &body).unwrap();
        assert_eq!(back, record, "{}", record.name());
        assert_eq!(back.encode_body(), body);
        assert_eq!(kind_stream(record.kind()), Some(record.stream()));
        let expected = if record.kind() < 64 {
            Stream::Transcript
        } else {
            Stream::Ledger
        };
        assert_eq!(record.stream(), expected);
    }
}

#[test]
fn an_unknown_kind_refuses() {
    let error = Record::decode(63, &[]).unwrap_err();
    assert_eq!(error.kind, DecodeErrorKind::UnknownVariant(63));
    assert_eq!(kind_stream(63), None);
}

#[test]
fn a_body_decoded_as_another_kind_refuses_or_differs() {
    // Kind numbers live in the frame header, not the body, so a reader must never take a body
    // under the wrong kind. A RunEnd body read as StepStart lacks nothing StepStart requires, so
    // this documents why the header's kind is authenticated rather than relying on the body.
    let end = Record::RunEnd(RunEnd {
        run_id: "r".into(),
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: None,
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    });
    let as_start = Record::decode(66, &end.encode_body());
    assert!(as_start.is_err() || as_start.unwrap() != end);
}

/// Part numbers fold into the fewest ranges, and a range set holds exactly the numbers it was
/// made from, gaps included.
#[test]
fn tag_ranges_hold_exactly_their_numbers() {
    let tags = [1, 2, 3, 5, 7, 8, 9, u64::MAX];
    let ranges = TagRange::of_sorted(&tags);
    assert_eq!(
        ranges,
        [
            TagRange { first: 1, last: 3 },
            TagRange { first: 5, last: 5 },
            TagRange { first: 7, last: 9 },
            TagRange {
                first: u64::MAX,
                last: u64::MAX
            },
        ]
    );
    for tag in 0..=12 {
        assert_eq!(TagRange::holds(&ranges, tag), tags.contains(&tag), "{tag}");
    }
    assert!(TagRange::holds(&ranges, u64::MAX));
    assert!(TagRange::of_sorted(&[]).is_empty());
    assert!(!TagRange::holds(&[], 1));
}

/// What a client-mode episode writes that an older broca can meet after a rollback, one record
/// per shape: a step start with the client-mode stamp, an attempt naming its routed model and
/// the fallback reasoning its request left out, a refusal recorded before its retry (credited,
/// with its category and no schedule), an answer with the fallback model's reasoning marked, a
/// step end whose round carries every schedule member this build writes, and a source warm.
fn client_mode_records() -> Vec<Record> {
    let records = one_of_each();
    let pick = |kind: &str| {
        records
            .iter()
            .find(|record| record.name() == kind)
            .cloned()
            .unwrap()
    };
    let model = |id: &str| serde_json::json!({"provider_module_id": "anthropic", "model_id": id});
    let schedule = serde_json::json!({
        "source": model("claude-opus-5-5"),
        "fallback": model("claude-opus-4-8"),
        "phase": {"kind": "fallback", "remaining": 9},
        "re_refusals": 0,
        "updated_at_ms": 1_800_000_000_000_u64,
        "category": "cyber",
        "idle_ttl_ms": 300_000,
        "idle_since_ms": 1_800_000_000_000_u64,
        "kept_prefix_messages": 1,
        "kept_prefix_digest": "5f".repeat(32),
        "round_account": "acct-a",
        "round_view": 0,
    });
    serde_json::from_value::<broca_records::record::RefusalFallbackSchedule>(schedule.clone())
        .expect("this build's schedule");
    let mut start = pick("StepStart");
    if let Record::StepStart(record) = &mut start {
        record.started_at_ms = Some(1_800_000_000_000);
        record.account_ref = Some("acct-a".into());
    }
    let mut attempt = pick("Attempt");
    if let Record::Attempt(record) = &mut attempt {
        record.telemetry =
            Some(serde_json::json!({"routed_model": model("claude-opus-4-8")}).into());
        record.removed_reasoning = vec![RemovedReasoning {
            mid: "m7".into(),
            part: 1,
        }];
    }
    let refused = Record::StepRefused(StepRefused {
        run_id: "run-1".into(),
        step_id: 1,
        usage: Usage {
            input_tokens: Some(100),
            ..Usage::default()
        },
        served_model: None,
        usage_iterations: None,
        discarded_blocks: 0,
        schedule: serde_json::Value::Null,
        ts_ms: Some(1_800_000_000_000),
        by_model: Vec::new(),
        category: Some("cyber".into()),
        credited: Some(true),
    });
    let mut assistant = pick("Assistant");
    if let Record::Assistant(record) = &mut assistant {
        record.fallback_reasoning = vec![0, 2];
    }
    let mut end = pick("StepEnd");
    if let Record::StepEnd(record) = &mut end {
        record.fallback = Some(
            serde_json::json!({
                "route": {"model": model("claude-opus-4-8"), "reason": "refusal"},
                "refusal_fallback": schedule,
            })
            .into(),
        );
    }
    let warmed = Record::Warmed(Warmed {
        run_id: "run-1".into(),
        step_id: 1,
        trigger: Some("source_keep_warm".into()),
        request_body_sha256: Digest([1; 32]),
        warm_body_sha256: Digest([2; 32]),
        usage: Usage::default(),
        served_account_ref: None,
        sent_at_ms: 1_800_000_000_000,
        ttl_ms: Some(300_000),
        expires_at_ms: Some(1_800_000_300_000),
        attempt_id: None,
        billing: None,
        ratelimit_headers: None,
        reached_cache: Some(true),
        requested_cache_ttl_ms: None,
    });
    vec![
        pick("RunStart"),
        start,
        attempt,
        refused,
        assistant,
        end,
        warmed,
    ]
}

/// The checkpoint a client-mode session's next log starts with, folded from
/// [`client_mode_records`]: its conversation holds the answer with the fallback model's reasoning
/// marked (the window entry's `fallback_reasoning`, field 4), and its run state was stamped by a
/// client-mode step (`client_step`, field 35). The operational state also keeps the round's
/// original refusal time (`refusal_round_started_at_ms`, field 35).
fn client_mode_checkpoint() -> crate::checkpoint::Checkpoint {
    let records = client_mode_records();
    let mut conversation = crate::fold::conversation::Conversation::new(false);
    let input = one_of_each()
        .into_iter()
        .find(|record| record.name() == "Input")
        .unwrap();
    conversation.apply(&input).expect("the input folds");
    let mut operational = crate::fold::operations::Operations::default();
    for record in &records {
        match record.stream() {
            Stream::Transcript => conversation.apply(record).expect("the answer folds"),
            Stream::Ledger => operational.apply(record).expect("the ledger folds"),
        }
    }
    let run = operational.run.as_ref().expect("a run");
    assert_eq!(run.client_step, Some(true), "the step's stamp folded");
    assert_eq!(
        operational.refusal_round_started_at_ms,
        Some(1_800_000_000_000)
    );
    assert!(
        conversation
            .entries
            .iter()
            .chain(conversation.open_entry.iter())
            .any(|entry| !entry.fallback_reasoning.is_empty()),
        "the answer's marks folded"
    );
    crate::checkpoint::Checkpoint {
        covers_through: records.len() as u64 + 1,
        next_seq: records.len() as u64 + 2,
        conversation,
        operational,
        transcript_base: None,
        ledger_base: None,
        activity_ms: None,
        media: None,
    }
}

/// The bytes of [`client_mode_records`], one `kind hex-body` line each, and of
/// [`client_mode_checkpoint`] on a last `checkpoint hex-body` line. The fixture is what an older
/// build is checked against: 0.4.183 decodes every line, folds the records and loads the
/// checkpoint, with that release's own codec. The round-start extension is also checked with
/// the 0.4.236 release reader opening a sealed session. Set `BROCA_WRITE_ROLLBACK_FIXTURE` to
/// write the pinned fixture from this test when its record or checkpoint bytes change.
#[test]
fn client_mode_records_keep_the_bytes_an_older_reader_was_checked_on() {
    use crate::codec::Message as _;
    let mut text: String = client_mode_records()
        .iter()
        .map(|record| {
            format!(
                "{} {}\n",
                record.kind(),
                crate::codec::hex(&record.encode_body())
            )
        })
        .collect();
    text.push_str(&format!(
        "checkpoint {}\n",
        crate::codec::hex(&client_mode_checkpoint().encode())
    ));
    if let Ok(path) = std::env::var("BROCA_WRITE_ROLLBACK_FIXTURE") {
        std::fs::write(path, &text).unwrap();
    }
    assert_eq!(text, include_str!("rollback_fixture.txt"));
}

#[test]
fn persistent_notes_keep_their_kind_number_and_bytes() {
    // A persistent run's notes render byte for byte in every later request, including after a
    // restart, so the kind number and encoding are pinned. A transcript record: the model sees
    // what it adds.
    let record = Record::PersistentNote(PersistentNote {
        run_id: "r".into(),
        anchor: 7,
        kind: PersistentNoteKind::TimeReminder,
        text: Some("t".into()),
        at_ms: 300,
    });
    assert_eq!(record.kind(), 10);
    assert_eq!(record.stream(), Stream::Transcript);
    let body = record.encode_body();
    assert_eq!(
        crate::codec::hex(&body),
        concat!("120172", "2007", "3003", "420174", "50ac02")
    );
    assert_eq!(Record::decode(10, &body).unwrap(), record);
    let renewal = Record::PersistentNote(PersistentNote {
        run_id: "r".into(),
        anchor: 7,
        kind: PersistentNoteKind::ApiRenewal,
        text: None,
        at_ms: 300,
    });
    assert_eq!(Record::decode(10, &renewal.encode_body()).unwrap(), renewal);
}
