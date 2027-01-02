use std::sync::Arc;

use broca_records::floor::{self, FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME};

use super::{addr, deployment, input, state, triple};
use crate::backend::{LocalBackend, MemoryBackend, SessionBackend};
use crate::codec::{DecodeErrorKind, Digest, Id128, Message as _};
use crate::fold::conversation::{Conversation, EntryState, FoldError};
use crate::interned::Interned;
use crate::keys::Cipher;
use crate::placement::{entry_facts, native, runner_notice};
use crate::prune::{OpaqueField, PrunedOpaque};
use crate::record::{
    EnrolledEntries, EnrolledEntry, EntryFacts, HarnessFrozen, Input, InputMedia, Notice,
    Placement, Record, ResultAppend, StepStart,
};
use crate::session::{AppendSource, Session, SessionError};
use broca_protocol::content::{ContentBlock, Role};
use broca_protocol::ids::ToolCallId;
use futures::executor::block_on;

mod preflight;

fn reminder(text: &str) -> Input {
    let Record::Input(mut input) = input(text) else {
        unreachable!();
    };
    input.placement = Placement::AnswerCheck;
    input
}

fn marked_notice() -> Notice {
    Notice {
        answer_check: Some(true),
        ..runner_notice()
    }
}

fn facts(ordinal: u64, row: &Record, marked: bool) -> EntryFacts {
    let mut facts = entry_facts(row, ordinal, format!("m{ordinal}"), Some(5), ordinal, true);
    facts.run_id = Some("r".into());
    facts.notice = Some(
        if marked {
            marked_notice()
        } else {
            runner_notice()
        }
        .into(),
    );
    facts
}

fn delivered_notice(notice: Notice) -> Record {
    Record::ResultAppend(ResultAppend {
        run_id: "r".into(),
        tool_call_id: ToolCallId("call".into()),
        text: "check".into(),
        notice: Some(notice),
        written_at_ms: None,
        send_id: None,
        ride: None,
    })
}

#[test]
fn answer_check_notice_keeps_legacy_bytes_and_requires_true() {
    crate::message! {
        @fixture
        #[derive(Debug)]
        struct PreviousNotice {
            1 req sender: String,
            2 opt template: String,
        }
    }
    for template in [None, Some("answer_check".into())] {
        let notice = Notice {
            template: template.clone(),
            ..runner_notice()
        };
        let previous = PreviousNotice {
            sender: "broca".into(),
            template: template.clone(),
        };
        let bytes = previous.encode();
        assert_eq!(notice.encode(), bytes);
        assert_eq!(Notice::decode(&bytes).unwrap(), notice);
        assert_eq!(
            serde_json::to_value(notice).unwrap(),
            serde_json::json!({"sender": "broca", "template": template})
        );
    }
    let marked = marked_notice();
    let bytes = marked.encode();
    assert_eq!(Notice::decode(&bytes).unwrap(), marked);
    assert_eq!(serde_json::to_value(&marked).unwrap()["answer_check"], true);
    assert_eq!(
        PreviousNotice::decode(&bytes).unwrap_err().kind,
        DecodeErrorKind::MustUnderstand { field: 3 }
    );
    let explicit_false = Notice {
        answer_check: Some(false),
        ..marked
    };
    assert!(matches!(
        Notice::decode(&explicit_false.encode()).unwrap_err().kind,
        DecodeErrorKind::BadValue(_)
    ));
}

#[test]
fn answer_check_notice_cannot_be_in_an_input_or_result_append() {
    let Record::Input(input) = input("a normal input") else {
        unreachable!()
    };
    for record in [
        Record::Input(Input {
            notice: Some(marked_notice()),
            ..input
        }),
        delivered_notice(marked_notice()),
    ] {
        let error = Record::decode(record.kind(), &record.encode_body()).unwrap_err();
        assert!(
            matches!(error.kind, DecodeErrorKind::BadValue(reason) if reason.contains("belongs only on entry facts"))
        );
        let mut conversation = Conversation::new(false);
        assert!(matches!(
            conversation.apply_at(Some(1), &record),
            Err(FoldError::InvalidAnswerCheckNotice(_))
        ));
        assert_eq!(conversation.placed, 0);
    }
}

#[test]
fn replay_requires_answer_check_notice_attribution_and_clean_facts() {
    fn refuse(name: &str, change: impl FnOnce(&mut EntryFacts)) {
        let row = Record::Input(reminder("check"));
        let mut invalid = facts(1, &row, true);
        change(&mut invalid);
        let record = Record::EntryFacts(invalid.clone().into());
        assert!(
            matches!(
                Record::decode(record.kind(), &record.encode_body())
                    .unwrap_err()
                    .kind,
                DecodeErrorKind::BadValue(_)
            ),
            "{name}"
        );
        let checkpoint_entry = EntryState {
            facts: Some(invalid.into()),
            ..EntryState::default()
        };
        assert!(
            EntryState::decode(&checkpoint_entry.encode()).is_err(),
            "{name}"
        );
        let mut conversation = Conversation::new(false);
        conversation.apply_at(Some(1), &row).unwrap();
        assert!(
            matches!(
                conversation.apply_at(Some(2), &record),
                Err(FoldError::InvalidAnswerCheckNotice(_))
            ),
            "{name}"
        );
        assert!(conversation.entries[0].facts.is_none(), "{name}");
    }

    refuse("wrong notice sender", |facts| {
        facts.notice = Some(
            Notice {
                sender: "caller".into(),
                ..marked_notice()
            }
            .into(),
        );
    });
    refuse("templated notice", |facts| {
        facts.notice = Some(
            Notice {
                template: Some("answer_check".into()),
                ..marked_notice()
            }
            .into(),
        );
    });
    refuse("not native", |facts| facts.native = false);
    refuse("no run", |facts| facts.run_id = None);
    refuse("empty run", |facts| facts.run_id = Some("".into()));
    refuse("sender", |facts| facts.sender = Some("caller".into()));
    refuse("marks", |facts| {
        facts.marks = Some(serde_json::json!({"notice": true}).into())
    });
    refuse("client id", |facts| {
        facts.client_message_id = Some("client".into())
    });
    refuse("send id", |facts| facts.send_id = Some("send".into()));
    refuse("delivery mode", |facts| {
        facts.delivery_mode = Some("steer".into())
    });
    refuse("delivery call", |facts| {
        facts.delivery_tool_call_id = Some("call".into())
    });
}

#[test]
fn replay_allows_only_identical_answer_check_notice_replacements_in_the_window() {
    let marked_row = Record::Input(reminder("check"));
    let ordinary_row = Record::Input(Input {
        placement: Placement::BudgetNudge,
        ..reminder("check")
    });
    let marked = facts(1, &marked_row, true);
    let ordinary = facts(2, &ordinary_row, false);

    let mut conversation = Conversation::new(false);
    for (row, facts) in [(marked_row, &marked), (ordinary_row, &ordinary)] {
        conversation.apply(&row).unwrap();
        conversation
            .apply(&Record::EntryFacts(facts.clone().into()))
            .unwrap();
    }
    let mut unmarked = marked.clone();
    unmarked.notice = None;
    let mut added = ordinary.clone();
    added.notice = marked.notice.clone();
    let mut renumbered = marked.clone();
    renumbered.tag_base += 1;
    let mut runner_renumbered = marked.clone();
    runner_renumbered.runner_tag_base = Some(8);
    let mut other_run = marked.clone();
    other_run.run_id = Some("other".into());
    let mut other_id = marked.clone();
    other_id.mid.push('2');

    for replacement in [
        unmarked.clone(),
        added.clone(),
        renumbered,
        runner_renumbered,
        other_run,
        other_id,
    ] {
        let record = Record::EntryFacts(replacement.into());
        assert!(matches!(
            conversation.apply(&record),
            Err(FoldError::InvalidAnswerCheckNotice(_))
        ));
        assert_eq!(conversation.entries[0].facts.as_deref(), Some(&marked));
        assert_eq!(conversation.entries[1].facts.as_deref(), Some(&ordinary));
    }
    conversation
        .apply(&Record::EntryFacts(marked.into()))
        .unwrap();
    let renumbered_ordinary = EntryFacts {
        tag_base: 99,
        ..ordinary
    };
    conversation
        .apply(&Record::EntryFacts(renumbered_ordinary.into()))
        .unwrap();

    let mut without_window = conversation.without_window();
    assert_eq!(without_window.window_start(), 3);
    for earlier in [unmarked, added] {
        without_window
            .apply(&Record::EntryFacts(earlier.into()))
            .unwrap();
        assert!(without_window.entries.is_empty());
    }
}

cipher_tests!(answer_check_notices_remain_distinct_after_cold_open);

fn answer_check_notices_remain_distinct_after_cold_open(cipher: Cipher) {
    block_on(async {
        for marked_first in [true, false] {
            let backend = MemoryBackend::default();
            let key = deployment(cipher);
            let session = Session::create(&backend, addr(), triple(), &key, false)
                .await
                .unwrap();
            let marks = [marked_first, !marked_first, false];
            let mut records = Vec::new();
            for (at, marked) in marks.into_iter().enumerate() {
                let placement = if marked {
                    Placement::AnswerCheck
                } else {
                    Placement::BudgetNudge
                };
                let row = Record::Input(Input {
                    placement,
                    ..reminder("check")
                });
                let facts = facts(at as u64 + 1, &row, marked);
                records.extend([row, Record::EntryFacts(facts.into())]);
            }
            // Write transcript-only records as a fixture, like a copy without its ledger.
            let (log, len) = session.open_log();
            let batch = session.encoder.batch(&records).unwrap();
            backend
                .append_log(&addr(), &log, &batch.bytes, len, session.version, true)
                .await
                .unwrap();
            drop(session);

            let loaded = Session::load(&backend, addr(), &triple(), &key)
                .await
                .unwrap();
            let entries = loaded.entries(1, 3).await.unwrap();
            assert_eq!(entries.len(), marks.len());
            let notices: Vec<_> = entries
                .iter()
                .zip(marks)
                .map(|(entry, marked)| {
                    let facts = entry.state.facts.as_ref().unwrap();
                    let notice = facts.notice.as_ref().unwrap();
                    assert_eq!(notice.answer_check, marked.then_some(true));
                    assert_eq!(notice.sender, "broca");
                    assert!(notice.template.is_none());
                    notice
                })
                .collect();
            assert_ne!(notices[0], notices[1]);
            assert!(!Interned::same(notices[0], notices[1]));
            assert!(Interned::same(
                notices[usize::from(marked_first)],
                notices[2]
            ));

            let overlay = crate::session::enrollment::EnrollmentOverlay::new(
                Arc::new(EnrolledEntries {
                    entries: (1..=3)
                        .map(|ordinal| EnrolledEntry {
                            ordinal,
                            tag_base: ordinal + 10,
                            written_at_ms: 100,
                            suppressed: false,
                            notice: Some(runner_notice()),
                        })
                        .collect(),
                }),
                1,
            )
            .unwrap();
            for (entry, marked) in entries.into_iter().zip(marks) {
                let served = overlay.apply(entry);
                let facts = served.state.facts.unwrap();
                assert_eq!(facts.tag_base, served.ordinal + 10);
                assert_eq!(facts.written_at_ms, Some(100));
                assert_eq!(
                    facts.notice.as_ref().unwrap().answer_check,
                    marked.then_some(true)
                );
            }
        }
    });
}
#[test]
fn input_placements_keep_their_bytes() {
    for (placement, code) in [
        (Placement::RunInput, 1),
        (Placement::BudgetNudge, 4),
        (Placement::AnswerCheck, 8),
    ] {
        let record = Record::Input(Input {
            placement,
            ..reminder("x")
        });
        let bytes = [
            0x12, 1, b'r', // run id
            0x20, code, // placement
            0x32, 9, 0x10, 2, 0x22, 5, 0x22, 3, 0x12, 1, b'x', // user message
        ];
        assert_eq!(record.kind(), 1);
        assert_eq!(record.encode_body(), bytes, "{placement:?}");
        assert_eq!(Record::decode(1, &bytes).unwrap(), record);
    }
}

#[test]
fn answer_check_transcript_can_replay_without_its_ledger() {
    let input = reminder(&"é".repeat(1024));
    let record = Record::Input(Input {
        written_at_ms: Some(5),
        ..input.clone()
    });
    assert!(native(&record));
    let record = Record::decode(record.kind(), &record.encode_body()).unwrap();
    let mut conversation = Conversation::new(false);
    conversation.apply_at(Some(1), &record).unwrap();
    assert_eq!(conversation.placed, 1);
    assert_eq!(conversation.newest(), Some(&input.message));
    assert!(conversation.episodes.is_empty(), "not a new run's input");
}

#[test]
fn malformed_answer_check_input_does_not_change_the_transcript() {
    fn refuse(name: &str, change: impl FnOnce(&mut Input)) {
        let mut input = reminder("check");
        change(&mut input);
        let record = Record::Input(input);
        let decoded = Record::decode(record.kind(), &record.encode_body()).unwrap();
        let mut conversation = Conversation::new(false);
        assert!(
            matches!(
                conversation.apply_at(Some(1), &decoded),
                Err(FoldError::InvalidAnswerCheckInput(_))
            ),
            "accepted {name}"
        );
        assert_eq!(conversation.placed, 0, "{name}");
        assert!(conversation.newest().is_none(), "{name}");
    }

    refuse("no run id", |input| input.run_id.clear());
    refuse("assistant role", |input| {
        Arc::make_mut(&mut input.message).role = Role::Assistant
    });
    refuse("no blocks", |input| {
        Arc::make_mut(&mut input.message).content.clear()
    });
    refuse("two blocks", |input| {
        Arc::make_mut(&mut input.message)
            .content
            .push(ContentBlock::Text {
                text: "another".into(),
            });
    });
    refuse("a non-text block", |input| {
        Arc::make_mut(&mut input.message).content[0] = ContentBlock::Reasoning {
            text: "not a reminder".into(),
            signature: None,
        };
    });
    refuse("blank text", |input| {
        input.message = reminder(" \t\n\u{2003}").message
    });
    refuse("over 2048 bytes", |input| {
        input.message = reminder(&"é".repeat(1025)).message
    });
    refuse("a notice", |input| input.notice = Some(runner_notice()));
    refuse("a submission id", |input| {
        input.submission_id = Some("send".into())
    });
    refuse("runner tags", |input| {
        input.tags_v1 = Some(serde_json::json!({}))
    });
    refuse("a receipt", |input| input.receipt_seq = Some(2));
    refuse("a pruned field", |input| {
        input.pruned.push(PrunedOpaque {
            block: 0,
            field: OpaqueField::ReasoningSignature,
            size: 10,
            digest: Digest([1; 32]),
        })
    });
    refuse("stored media", |input| {
        input.media.push(InputMedia {
            block: 0,
            part: None,
            log: Id128([1; 16]),
            generation: Id128([2; 16]),
            seq: 2,
        })
    });
}

#[test]
fn answer_check_append_is_refused_before_any_feature_or_write() {
    block_on(async {
        let root = broca_test_support::scratch_root().join("answer-check-append");
        let backend = LocalBackend::new(&root);
        let key = deployment(Cipher::None);
        let mut session = Session::create(&backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        session.append(&[input("first")], true).await.unwrap();

        let feature_floor = root.join(FEATURE_FLOOR_FILENAME);
        let format_floor = root.join(FORMAT_FLOOR_FILENAME);
        floor::raise_floor(&feature_floor, &[floor::SESSION_STORAGE_FEATURE]).unwrap();
        let before_floors = [
            std::fs::read(&feature_floor).unwrap(),
            std::fs::read(&format_floor).unwrap(),
        ];
        let before_head = backend.read_head(&addr()).await.unwrap();
        let before_state = state(&session);
        let next = session.next_seq();
        let reminder = Record::Input(reminder("check"));
        let Record::Input(ordinary) = input("check") else {
            unreachable!()
        };
        let facts = facts(1, &reminder, true);
        let mut refused = vec![reminder];
        for marker in [true, false] {
            let notice = Notice {
                answer_check: Some(marker),
                ..runner_notice()
            };
            refused.extend([
                Record::Input(Input {
                    notice: Some(notice.clone()),
                    ..ordinary.clone()
                }),
                delivered_notice(notice.clone()),
                Record::StepStart(StepStart {
                    run_id: "r".into(),
                    step_id: 2,
                    mid: None,
                    started_at_ms: None,
                    account_ref: None,
                    steers: Vec::new(),
                    answer_check: Some(marker),
                }),
                Record::EntryFacts(
                    EntryFacts {
                        notice: Some(notice.into()),
                        ..facts.clone()
                    }
                    .into(),
                ),
            ]);
        }
        // A feature-bearing record earlier in the batch must not publish its floor either.
        let freeze = Record::HarnessFrozen(HarnessFrozen {
            move_id: "move".into(),
            request_key: "freeze".into(),
        });
        for source in [AppendSource::Caller, AppendSource::Import] {
            for record in &refused {
                for batch in [
                    std::slice::from_ref(record),
                    &[freeze.clone(), record.clone()],
                ] {
                    assert!(
                        matches!(
                            session.append_folding(source, batch, true).await,
                            Err(SessionError::InvalidAnswerCheckAppend(_))
                        ),
                        "{batch:?}"
                    );
                    assert_eq!(session.next_seq(), next);
                    assert_eq!(state(&session), before_state);
                    assert!(!session.poisoned());
                    assert!(session.head().features.is_empty());
                    assert_eq!(backend.read_head(&addr()).await.unwrap(), before_head);
                    assert_eq!(std::fs::read(&feature_floor).unwrap(), before_floors[0]);
                    assert_eq!(std::fs::read(&format_floor).unwrap(), before_floors[1]);
                }
            }
        }

        assert_eq!(session.append(&[input("next")], true).await.unwrap(), next);
        session.close().await.unwrap();
        broca_test_support::remove_rig_dir(&root);
    });
}

cipher_tests!(answer_check_step_survives_hot_replay_seal_and_retry);

fn answer_check_step_survives_hot_replay_seal_and_retry(cipher: Cipher) {
    use broca_protocol::caller::{PauseReason, RunFinishReason};
    use broca_protocol::content::FinishReason;

    use crate::fold::media::tests::{end, start, step_end, step_start};
    use crate::fold::operations::{FoldError, Resolution};
    use crate::record::Pause;

    let finished_step = |step_id| {
        let Record::StepEnd(mut step) = step_end("r", step_id, 0) else {
            unreachable!()
        };
        step.finish_reason = Some(FinishReason::Stop);
        Record::StepEnd(step)
    };
    let start_record = |step_id, mid: &str, answer_check| {
        Record::StepStart(StepStart {
            run_id: "r".into(),
            step_id,
            mid: Some(mid.into()),
            started_at_ms: None,
            account_ref: None,
            steers: Vec::new(),
            answer_check,
        })
    };

    block_on(async {
        let backend = MemoryBackend::default();
        let key = deployment(cipher);
        let mut session = Session::create(&backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        session
            .append(&[start("r", vec![], false), input("first")], true)
            .await
            .unwrap();
        session
            .append(&[step_start("r", 1), finished_step(1)], true)
            .await
            .unwrap();
        let run = session.operations.run.as_ref().unwrap();
        assert_eq!(
            run.resolution(),
            Resolution::Idle(RunFinishReason::Completed)
        );
        assert_eq!(run.answer_check_step, None);

        let marked = start_record(2, "reply", Some(true));
        assert!(matches!(
            session.append(std::slice::from_ref(&marked), true).await,
            Err(SessionError::InvalidAnswerCheckAppend(_))
        ));
        // Write the ledger record directly so reopening tests replay without using the append path.
        let (log, len) = session.open_log();
        let batch = session.encoder.batch(&[marked]).unwrap();
        backend
            .append_log(&addr(), &log, &batch.bytes, len, session.version, true)
            .await
            .unwrap();
        drop(session);

        let mut session = Session::load(&backend, addr(), &triple(), &key)
            .await
            .unwrap();
        let run = session.operations.run.as_ref().unwrap();
        assert_eq!(run.answer_check_step, Some(2));
        assert_eq!(run.completed_steps, 1);
        assert_eq!(run.natural_end, None);
        assert_eq!(run.resolution(), Resolution::Resume);
        // The seal must name the feature based on the checkpoint, not a feature already in the head.
        assert!(session.head().features.is_empty());
        session.seal(None, 1_000).await.unwrap();
        assert_eq!(session.head().features, [floor::ANSWER_CHECK_FEATURE]);
        session.close().await.unwrap();

        let mut session = Session::load(&backend, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(session.head().features, [floor::ANSWER_CHECK_FEATURE]);
        assert_eq!(
            session.operations.run.as_ref().unwrap().answer_check_step,
            Some(2)
        );
        for mid in ["reply", "new-reply"] {
            session
                .append(&[start_record(2, mid, None)], true)
                .await
                .unwrap();
            let run = session.operations.run.as_ref().unwrap();
            assert_eq!(run.step_mid.as_deref(), Some(mid));
            assert_eq!(run.answer_check_step, Some(2));
        }
        session.append(&[finished_step(2)], true).await.unwrap();
        assert_eq!(
            session.operations.run.as_ref().unwrap().answer_check_step,
            Some(2)
        );
        let mut operations = session.operations.clone();
        assert_eq!(
            operations.apply(&start_record(3, "too-many", Some(true))),
            Err(FoldError::InvalidAnswerCheckStart(
                "the run already has an answer-check step"
            ))
        );

        session
            .append(&[start_record(3, "ordinary", None)], true)
            .await
            .unwrap();
        session
            .append(
                &[Record::Pause(Pause {
                    run_id: "r".into(),
                    reason: PauseReason::Restart,
                    ts_ms: None,
                    error: None,
                    account_limit: None,
                    spend_limit: None,
                    unsettled: None,
                    routing_admission: None,
                })],
                true,
            )
            .await
            .unwrap();
        assert_eq!(
            session.operations.run.as_ref().unwrap().answer_check_step,
            Some(2)
        );
        session.append(&[end("r")], true).await.unwrap();
        assert_eq!(
            session.operations.run.as_ref().unwrap().answer_check_step,
            Some(2)
        );
        session
            .append(&[start("new-run", vec![], false)], true)
            .await
            .unwrap();
        assert_eq!(
            session.operations.run.as_ref().unwrap().answer_check_step,
            None
        );
    });
}
