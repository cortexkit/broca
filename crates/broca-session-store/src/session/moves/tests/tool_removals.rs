use super::*;
use crate::checkpoint::Checkpoint;
use crate::codec::{self, DecodeError, DecodeErrorKind, Fields, Raw};
use crate::fold::conversation::Conversation;
use crate::fold::operations::Operations;
use crate::record::{PlanNote, PlanNoteKind, PlanNotes, RefreshApplied, SessionRefresh};
use broca_protocol::session_change::{tool_removal_text, ToolRemoval};
use broca_records::floor::{FEATURE_FLOOR_FILENAME, KNOWN_FEATURES, TOOL_REMOVALS_FEATURE};

fn notes() -> PlanNotes {
    let name = "look\"up from codemode, not directly.é";
    PlanNotes {
        generation: 1,
        anchor: 1,
        notes: vec![PlanNote {
            kind: PlanNoteKind::ToolRemoval,
            text: tool_removal_text(name, true),
            form: "turn_system".into(),
            tool: None,
            tool_dispatch: None,
        }],
        refused_tools: vec![name.into(), "look".into()],
        model_key: "p:m".into(),
        blocks: None,
        moved_tools: vec![name.into()],
    }
}

fn refresh() -> Record {
    Record::SessionRefresh(SessionRefresh {
        generation: 1,
        policy: "notes_until_rebuild".into(),
        run_in_progress: false,
        applies_from_next_run: false,
        setup: vec![],
        manifest: None,
        selection: None,
        refetch: vec![],
        system_note: None,
        accepted_at_ms: None,
        model_timing: None,
    })
}

fn removal(name: &str, provider: Option<&str>, preset: Option<&str>, moved: bool) -> ToolRemoval {
    ToolRemoval {
        name: name.into(),
        provider: provider.map(str::to_owned),
        preset: preset.map(str::to_owned),
        moved,
    }
}

fn applied(removals: Vec<ToolRemoval>) -> Record {
    Record::RefreshApplied(RefreshApplied {
        generation: 1,
        applied_by: "append".into(),
        manifest_digest: "manifest".into(),
        composition_digest: None,
        absent_items: vec![],
        reason: None,
        at_step: None,
        removals,
    })
}

fn checkpoint(ops: &Operations) -> Checkpoint {
    Checkpoint {
        covers_through: 1,
        next_seq: 2,
        conversation: Conversation::new(false),
        operational: ops.clone(),
        ledger_base: None,
        transcript_base: None,
        activity_ms: None,
        media: None,
    }
}

fn old_reader(bytes: &[u8], last_known: u32) -> Result<(), DecodeError> {
    for field in Fields::new(bytes, "pre-v12") {
        let field = field?;
        if field.number > last_known {
            codec::skip_unknown(field, "pre-v12")?;
        }
    }
    Ok(())
}

fn member(bytes: &[u8], number: u32) -> &[u8] {
    let field = Fields::new(bytes, "fixture")
        .map(Result::unwrap)
        .find(|field| field.number == number)
        .unwrap();
    let Raw::Len(bytes) = field.raw else {
        panic!("expected a nested message")
    };
    bytes
}

fn assert_bad_value(error: DecodeError, at: &'static str) {
    assert_eq!(error.at, at);
    assert_eq!(error.kind, DecodeErrorKind::BadValue(at));
}

fn assert_bad_write(error: SessionError, at: &'static str) {
    let SessionError::InvalidToolRemovalFacts(error) = error else {
        panic!("unexpected write error: {error:?}");
    };
    assert_bad_value(error, at);
}

#[test]
fn v12_invalid_removals_fail_before_write_and_on_record_and_checkpoint_decode() {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let deployment = DeploymentKey::new(7, &[4; 32]).creating(Cipher::None);
        let mut session = history(&store, &deployment).await;
        let head = store.read_head(&addr()).await.unwrap();
        let next = session.next_seq();
        let plain = removal("read", None, None, false);
        for invalid in [
            vec![plain.clone(), plain.clone()],
            vec![removal("read", None, None, true)],
            vec![removal("read", None, Some("preset"), false)],
            vec![removal("", None, None, false)],
            vec![removal("read", Some(""), None, false)],
            vec![removal("read", Some("p"), Some(""), false)],
        ] {
            let record = applied(invalid.clone());
            assert_bad_value(
                Record::decode(record.kind(), &record.encode_body()).unwrap_err(),
                "RefreshApplied.removals",
            );
            let mut check = checkpoint(&session.operations);
            check.operational.run.as_mut().unwrap().removals = invalid;
            assert_bad_value(
                Checkpoint::decode(&check.encode()).unwrap_err(),
                "Run.removals",
            );
            let error = session
                .append(&[Record::PlanNotes(notes()), record], true)
                .await
                .unwrap_err();
            assert_bad_write(error, "RefreshApplied.removals");
            assert_eq!(session.next_seq(), next);
            assert_eq!(store.read_head(&addr()).await.unwrap(), head);
            assert!(!root.0.join(FEATURE_FLOOR_FILENAME).exists());
        }
        assert!(!session.poisoned());
        session
            .append(&[applied(vec![plain.clone()])], true)
            .await
            .unwrap();
        assert_eq!(session.head().features, [TOOL_REMOVALS_FEATURE]);
        assert_eq!(session.operations.run.as_ref().unwrap().removals, [plain]);
    });
}

#[test]
fn v12_invalid_moved_notes_fail_before_write_and_on_record_and_checkpoint_decode() {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let deployment = DeploymentKey::new(7, &[4; 32]).creating(Cipher::None);
        let mut session = history(&store, &deployment).await;
        let head = store.read_head(&addr()).await.unwrap();
        let next = session.next_seq();
        let valid = notes();
        let name = &valid.moved_tools[0];
        let mut plain = valid.clone();
        plain.notes[0].text = tool_removal_text(name, false);
        let mut altered = valid.clone();
        altered.notes[0].text.push(' ');
        let mut mismatched = valid.clone();
        mismatched.notes[0].text = tool_removal_text("look", true);
        let mut empty = valid.clone();
        empty.refused_tools.push(String::new());
        empty.moved_tools.push(String::new());
        let mut empty_subject = valid.clone();
        empty_subject.moved_tools.clear();
        empty_subject.notes[0].text = tool_removal_text("", true);
        for invalid in [
            PlanNotes {
                moved_tools: vec![],
                ..valid.clone()
            },
            PlanNotes {
                moved_tools: vec!["other".into()],
                ..valid.clone()
            },
            PlanNotes {
                moved_tools: vec![name.clone(), name.clone()],
                ..valid.clone()
            },
            plain,
            altered,
            mismatched,
            empty,
            empty_subject,
        ] {
            let record = Record::PlanNotes(invalid.clone());
            assert_bad_value(
                Record::decode(record.kind(), &record.encode_body()).unwrap_err(),
                "PlanNotes.moved_tools",
            );
            let mut check = checkpoint(&session.operations);
            check.operational.plan.as_mut().unwrap().notes.push(invalid);
            assert_bad_value(
                Checkpoint::decode(&check.encode()).unwrap_err(),
                "PlanNotes.moved_tools",
            );
            assert_bad_write(
                session.append(&[record], true).await.unwrap_err(),
                "PlanNotes.moved_tools",
            );
            assert_eq!(session.next_seq(), next);
            assert_eq!(store.read_head(&addr()).await.unwrap(), head);
            assert!(!root.0.join(FEATURE_FLOOR_FILENAME).exists());
        }
    });
}

#[test]
fn v12_records_and_checkpoint_round_trip_and_old_readers_refuse_them() {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let deployment = DeploymentKey::new(7, &[4; 32]).creating(Cipher::None);
        let mut session = history(&store, &deployment).await;
        let start = session
            .operations
            .run
            .as_ref()
            .unwrap()
            .start
            .clone()
            .unwrap();
        let mut note = notes();
        note.notes.clear();
        let mut unmarked = note.clone();
        unmarked.moved_tools.clear();
        let unmarked = Record::PlanNotes(unmarked);
        // Empty fields add no bytes and require no feature floor, even for a refusal or full apply.
        old_reader(&unmarked.encode_body(), 6).unwrap();
        let legacy_apply = applied(vec![]);
        let legacy_bytes = b"\x10\x01\x22\x06append\x32\x08manifest";
        assert_eq!(legacy_apply.encode_body(), legacy_bytes);
        assert_eq!(
            Record::decode(legacy_apply.kind(), legacy_bytes).unwrap(),
            legacy_apply
        );
        old_reader(legacy_bytes, 7).unwrap();
        session
            .append(&[unmarked, applied(vec![])], true)
            .await
            .unwrap();
        assert!(!root.0.join(FEATURE_FLOOR_FILENAME).exists());
        assert!(session.head().features.is_empty());

        let note = Record::PlanNotes(note);
        let removals = vec![
            removal("read", Some("provider"), Some("preset"), true),
            removal("open", Some("provider"), None, false),
            removal("lookup", None, None, false),
        ];
        let apply = applied(removals.clone());
        for (record, field) in [(&note, 7), (&apply, 8)] {
            let bytes = record.encode_body();
            assert_eq!(Record::decode(record.kind(), &bytes).unwrap(), *record);
            assert_eq!(
                old_reader(&bytes, field - 1).unwrap_err().kind,
                DecodeErrorKind::MustUnderstand { field }
            );
        }
        session
            .append(&[refresh(), note.clone()], true)
            .await
            .unwrap();
        let pending = checkpoint(&session.operations).encode();
        let Record::PlanNotes(note) = note else {
            unreachable!()
        };
        let decoded = Checkpoint::decode(&pending).unwrap();
        assert_eq!(decoded.operational.plan.unwrap().notes.last(), Some(&note));
        let delivery = member(member(&pending, 4), 24);
        let marked = Fields::new(delivery, "Plan")
            .filter_map(|field| {
                let field = field.unwrap();
                match field.raw {
                    Raw::Len(bytes) if field.number == 13 => Some(bytes),
                    _ => None,
                }
            })
            .last()
            .unwrap();
        assert_eq!(
            old_reader(marked, 6).unwrap_err().kind,
            DecodeErrorKind::MustUnderstand { field: 7 }
        );

        session.append(&[apply], true).await.unwrap();
        let full = checkpoint(&session.operations).encode();
        let decoded = Checkpoint::decode(&full).unwrap();
        assert_eq!(decoded.operational.run.unwrap().removals, removals);
        assert!(decoded.operational.plan.unwrap().notes.is_empty());
        assert_eq!(
            old_reader(member(member(&full, 4), 1), 35)
                .unwrap_err()
                .kind,
            DecodeErrorKind::MustUnderstand { field: 36 }
        );

        let replacement = vec![removal("other", None, None, false)];
        session
            .append(&[applied(replacement.clone())], true)
            .await
            .unwrap();
        assert_eq!(
            session.operations.run.as_ref().unwrap().removals,
            replacement
        );
        session.append(&[applied(vec![])], true).await.unwrap();
        assert!(session.operations.run.as_ref().unwrap().removals.is_empty());
        session
            .append(
                &[
                    applied(removals),
                    Record::RunStart(Box::new(RunStart {
                        run_id: "next".into(),
                        ..start
                    })),
                ],
                true,
            )
            .await
            .unwrap();
        assert!(session.operations.run.as_ref().unwrap().removals.is_empty());
    });
}

#[test]
fn v12_feature_is_fenced_before_append_and_survives_checkpoint_and_native_move() {
    block_on(async {
        let source = Root::new();
        let staged = Root::new();
        let destination = Root::new();
        let checkpoint_floor = Root::new();
        let deployment = DeploymentKey::new(7, &[4; 32]).creating(Cipher::XChaCha20Poly1305);
        let store = LocalBackend::new(&source.0);
        let mut session = history(&store, &deployment).await;
        let records = [
            refresh(),
            Record::PlanNotes(notes()),
            applied(vec![removal("read", Some("p"), None, true)]),
        ];
        let floor = source.0.join(FEATURE_FLOOR_FILENAME);
        std::fs::create_dir(&floor).unwrap();
        let head = store.read_head(&addr()).await.unwrap();
        let first = session.next_seq();
        assert!(matches!(
            session.append(&records, true).await,
            Err(SessionError::Backend(_))
        ));
        assert_eq!(session.next_seq(), first);
        assert_eq!(store.read_head(&addr()).await.unwrap(), head);
        std::fs::remove_dir(&floor).unwrap();
        assert_eq!(session.append(&records, true).await.unwrap(), first);
        assert_eq!(
            std::fs::read_to_string(&floor).unwrap().trim(),
            TOOL_REMOVALS_FEATURE
        );
        assert_eq!(session.head().features, [TOOL_REMOVALS_FEATURE]);
        drop(session);

        std::fs::create_dir_all(&checkpoint_floor.0).unwrap();
        let replacement = LocalBackend::for_state_root(&source.0, &checkpoint_floor.0);
        let mut session = Session::load(&replacement, addr(), &triple(), &deployment)
            .await
            .unwrap();
        session.seal(None, 200).await.unwrap();
        assert_eq!(
            std::fs::read_to_string(checkpoint_floor.0.join(FEATURE_FLOOR_FILENAME))
                .unwrap()
                .trim(),
            TOOL_REMOVALS_FEATURE
        );
        drop(session);

        let (_, version) = store.read_head(&addr()).await.unwrap().unwrap();
        let export = Export::pinned(&store, &addr(), version, "durable", &deployment)
            .await
            .unwrap();
        export.stage(&staged.0, &addr(), &deployment).await.unwrap();
        let old_features: Vec<_> = KNOWN_FEATURES
            .iter()
            .copied()
            .filter(|feature| *feature != TOOL_REMOVALS_FEATURE)
            .collect();
        let class_root = destination.0.join("session-store-durable");
        assert!(
            matches!(export.activate_with_features(&staged.0, &class_root, &addr(), &deployment, &destination.0, &old_features), Err(Error::Invalid(reason)) if reason.contains(TOOL_REMOVALS_FEATURE))
        );
        assert!(!class_root.exists());
        assert!(!destination.0.join(FEATURE_FLOOR_FILENAME).exists());

        export
            .activate(&staged.0, &class_root, &addr(), &deployment, &destination.0)
            .unwrap();
        let receiver = LocalBackend::new(&class_root);
        let restored = Session::load(&receiver, addr(), &triple(), &deployment)
            .await
            .unwrap();
        assert_eq!(restored.head().features, [TOOL_REMOVALS_FEATURE]);
        assert_eq!(
            restored.operations.run.as_ref().unwrap().removals,
            [removal("read", Some("p"), None, true)]
        );
        assert!(
            std::fs::read_to_string(destination.0.join(FEATURE_FLOOR_FILENAME))
                .unwrap()
                .lines()
                .any(|f| f == TOOL_REMOVALS_FEATURE)
        );
        for (i, record) in records.iter().enumerate() {
            assert_eq!(
                restored
                    .ledger_record(first + i as u64)
                    .await
                    .unwrap()
                    .as_ref(),
                Some(record)
            );
        }
    });
}
