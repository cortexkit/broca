use super::{addr, deployment, end, input, start, triple};
use crate::backend::{MemoryBackend, SessionBackend};
use crate::checkpoint::Checkpoint;
use crate::codec::{hex, put_one, put_req, ByteBuf, DecodeError, DecodeErrorKind, Message as _};
use crate::fold::conversation::Conversation;
use crate::fold::media::MediaIndexRef;
use crate::fold::operations::{
    AppliedView, CacheSend, Enrollment, Estimate, FoldError, Operations, OutputMeasure, Owner,
    Pending, Plan, Run, SessionUsage, SetupInForce, Undelivered, ViewSlot,
};
use crate::keys::Cipher;
use crate::log::{ChainBase, LogEnd, LogError, LogReader};
use crate::record::{
    HarnessExported, HarnessFrozen, HarnessPackage, HarnessThawed, ImportedIds, Pause, Record,
    Stream,
};
use crate::segment::Segment;
use crate::session::{log_bind, Session, SessionError};
use broca_protocol::caller::PauseReason;
use futures::executor::block_on;

crate::message! {
    @fixture
    #[derive(Debug)]
    struct PreviousOperations {
        1 opt run: Run,
        2 opt refusal_schedule: serde_json::Value,
        3 rep queue: Pending,
        4 opt view_accepted: ViewSlot,
        5 opt view_applied: AppliedView,
        6 opt open_change: crate::codec::Id128,
        7 opt transcript_changed: u64,
        8 req history_version: u64,
        9 req unattributed_risk: bool,
        10 opt setup: SetupInForce,
        11 opt ordered_next: String,
        12 opt estimate: Estimate,
        13 opt last_send_run: String,
        14 opt last_cache_send: CacheSend,
        15 req first_protocol_compaction: bool,
        16 opt output_measure: OutputMeasure,
        17 opt output_attempt_bytes: u64,
        18 opt last_cache_attempt_digest: crate::codec::Digest,
        19 req owner: Owner,
        20 opt session_usage: SessionUsage,
        21 rep billing_owed: String,
        22 opt imported_ids: ImportedIds,
        23 opt title: String,
        24 opt plan: Plan,
        25 opt enrolled: Enrollment,
        26 req tag_high_water: u64,
        27 opt [must] source_lineage: String,
        28 req run_going: bool,
        29 opt ordered_next_starts_run: bool,
        30 opt ordered_next_waits_for_run: bool,
        31 opt ordered_next_expires_at_ms: u64,
        32 opt move_cut: String,
        33 opt [must] retention_policy: serde_json::Value,
        34 opt [must] released_at_ms: u64,
        35 opt refusal_round_started_at_ms: u64,
        36 opt activity_watermark_ms: u64,
        37 opt undelivered: Undelivered,
        39 opt [must] native_run: bool,
    }
}

crate::message! {
    #[derive(Debug)]
    struct PreviousCheckpoint {
        1 req covers_through: u64,
        2 req next_seq: u64,
        3 req conversation: Conversation,
        4 req operational: PreviousOperations,
        5 opt transcript_base: u64,
        6 opt ledger_base: u64,
        7 opt activity_ms: u64,
        8 opt media: MediaIndexRef,
    }
}

fn previous_base(body: &[u8]) -> Result<ChainBase, String> {
    let checkpoint = PreviousCheckpoint::decode(body).map_err(|error| error.to_string())?;
    Ok(ChainBase {
        transcript: checkpoint.transcript_base,
        ledger: checkpoint.ledger_base,
    })
}

fn previous_record(kind: u32, body: &[u8]) -> Result<Record, DecodeError> {
    match kind {
        1..=10 | 64..=110 => Record::decode(kind, body),
        _ => Err(DecodeError::new(
            "Record",
            DecodeErrorKind::UnknownVariant(kind.into()),
        )),
    }
}

pub(super) fn frozen(move_id: &str, request_key: &str) -> Record {
    Record::HarnessFrozen(HarnessFrozen {
        move_id: move_id.into(),
        request_key: request_key.into(),
    })
}

pub(super) fn thawed(move_id: &str, request_key: &str) -> Record {
    Record::HarnessThawed(HarnessThawed {
        move_id: move_id.into(),
        request_key: request_key.into(),
    })
}

fn assert_frozen(operations: &Operations) {
    let freeze = operations.harness_freeze.as_ref().unwrap();
    assert_eq!(freeze.move_id(), "move-1");
    assert_eq!(freeze.request_key(), "freeze-1");
}

fn previous_replay(
    session: &Session<&MemoryBackend>,
    bytes: &[u8],
) -> Result<Vec<Record>, LogError> {
    let key = session.key.frame_key();
    let bind = log_bind(&session.head().session_id, &session.open_log().0);
    let mut reader = LogReader::new(bytes, &key, &bind, 0, previous_base);
    let mut records = Vec::new();
    while let Some(batch) = reader.next_batch_decoding(previous_record)? {
        records.extend(batch.records.into_iter().map(|(_, record)| record));
    }
    assert_eq!(reader.finish().end, LogEnd::Clean);
    Ok(records)
}

#[test]
fn harness_freeze_reopens_from_hot_and_sealed_history() {
    block_on(async {
        let backend = MemoryBackend::default();
        let key = deployment(Cipher::None);
        let mut session = Session::create(&backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        session
            .append(&[start("r"), input("r", "hello")], true)
            .await
            .unwrap();
        let (log, freeze_at) = session.open_log();
        let conversation = session.conversation.encode();
        assert!(session.head().features.is_empty());
        let freeze = frozen("move-1", "freeze-1");
        let freeze_seq = session
            .append(std::slice::from_ref(&freeze), true)
            .await
            .unwrap();
        assert_eq!(session.conversation.encode(), conversation);
        // A build that can't honor the freeze is kept out before the record is there to read.
        assert_eq!(
            session.head().features,
            [broca_records::floor::HARNESS_FREEZE_FEATURE]
        );
        assert_eq!(session.next_seq(), freeze_seq + 1);
        let bytes = backend
            .read_log(&addr(), &log, 0..session.open_log().1)
            .await
            .unwrap();
        let previous_prefix = previous_replay(&session, &bytes[..freeze_at as usize]).unwrap();
        assert!(matches!(previous_prefix.last(), Some(Record::Input(_))));
        assert!(matches!(
            previous_replay(&session, &bytes),
            Err(LogError::Undecodable { offset, error: DecodeError { kind: DecodeErrorKind::UnknownVariant(111), .. } })
                if offset == freeze_at
        ));

        session
            .append(
                &[Record::Pause(Pause {
                    run_id: "r".into(),
                    reason: PauseReason::Restart,
                    ts_ms: Some(10),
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
        session.close().await.unwrap();
        let view = Session::view(&backend, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_frozen(&view.operations);
        assert_eq!(
            view.operations.run.as_ref().unwrap().paused,
            Some(PauseReason::Restart)
        );
        let mut session = Session::load(&backend, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_frozen(&session.operations);
        session.append(&[end("r")], true).await.unwrap();
        assert_frozen(&session.operations);

        let change = session.seal(None, 1_000).await.unwrap().change;
        let open = session.open_log_records().await.unwrap();
        assert!(open
            .iter()
            .all(|(_, record)| !matches!(record, Record::HarnessFrozen(_) | Record::Event(_))));
        let name = format!("{}/l", hex(&change.0));
        let bytes = backend.get_object(&addr(), &name).await.unwrap().unwrap();
        let frame_key = session.key.frame_key();
        let ledger = Segment::open(&bytes, &frame_key, name.as_bytes()).unwrap();
        assert!((0..ledger.index.blocks.len())
            .flat_map(|i| ledger.block(i).unwrap())
            .any(|(seq, record)| (seq, record) == (freeze_seq, freeze.clone())));

        let (log, len) = session.open_log();
        let bytes = backend.read_log(&addr(), &log, 0..len).await.unwrap();
        assert!(
            matches!(previous_replay(&session, &bytes), Err(LogError::Checkpoint(error))
            if error == "PreviousOperations: unknown field 38 marked must-understand: written by a newer build")
        );
        session.close().await.unwrap();
        let mut session = Session::load(&backend, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_frozen(&session.operations);
        assert!(session.operations.run.as_ref().unwrap().finished.is_some());
        session
            .append(&[thawed("move-1", "abort-1")], true)
            .await
            .unwrap();
        session.close().await.unwrap();
        let view = Session::view(&backend, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(view.operations.harness_freeze.is_none());
    });
}

#[test]
fn previous_operations_refuses_only_the_checkpoint_with_a_harness_freeze() {
    let mut operational = Operations::default();
    operational.apply(&start("r")).unwrap();
    let mut checkpoint = Checkpoint {
        covers_through: 2,
        next_seq: 3,
        conversation: Conversation::new(false),
        operational,
        transcript_base: None,
        ledger_base: Some(2),
        activity_ms: None,
        media: None,
    };
    let without_freeze = checkpoint.encode();
    let previous = PreviousCheckpoint::decode(&without_freeze).unwrap();
    assert_eq!(previous.operational.run.as_ref().unwrap().run_id, "r");
    assert_eq!(previous.encode(), without_freeze);
    assert!(Checkpoint::decode(&without_freeze)
        .unwrap()
        .operational
        .harness_freeze
        .is_none());

    checkpoint
        .operational
        .apply(&frozen("move-1", "freeze-1"))
        .unwrap();
    let with_freeze = checkpoint.encode();
    assert_eq!(
        PreviousCheckpoint::decode(&with_freeze).unwrap_err(),
        DecodeError::new(
            "PreviousOperations",
            DecodeErrorKind::MustUnderstand { field: 38 }
        ),
    );
    let mut read = Checkpoint::decode(&with_freeze).unwrap();
    assert_frozen(&read.operational);
    read.operational.harness_freeze = None;
    assert_eq!(read.encode(), without_freeze);
}

#[test]
fn harness_freeze_records_and_checkpoints_share_scalar_bounds() {
    let max_move = "😀".repeat(128);
    let max_key = "e\u{301}".repeat(128);
    for (move_id, request_key) in [("m", "k"), (&max_move, &max_key)] {
        let mut operations = Operations::default();
        for (kind, record) in [
            (111, frozen(move_id, request_key)),
            (112, thawed(move_id, request_key)),
        ] {
            assert_eq!(record.kind(), kind);
            assert_eq!(record.stream(), Stream::Ledger);
            assert_eq!(Record::decode(kind, &record.encode_body()).unwrap(), record);
        }
        operations.apply(&frozen(move_id, request_key)).unwrap();
        let operations = Operations::decode(&operations.encode()).unwrap();
        let freeze = operations.harness_freeze.unwrap();
        assert_eq!(
            (freeze.move_id(), freeze.request_key()),
            (move_id, request_key)
        );
    }

    let long_move = format!("{max_move}😀");
    let long_key = format!("{max_key}\u{301}");
    for (field, move_id, request_key) in [
        ("move_id", "", "k"),
        ("move_id", &long_move, "k"),
        ("request_key", "m", ""),
        ("request_key", "m", &long_key),
    ] {
        // Use the canonical encoding, which omits an empty required string.
        let mut payload = Vec::new();
        put_req(&mut payload, 1, false, &move_id.to_owned());
        put_req(&mut payload, 2, false, &request_key.to_owned());
        let error = Record::decode(111, &payload).unwrap_err();
        assert_eq!(error.at, field);
        assert!(matches!(error.kind, DecodeErrorKind::BadValue(_)));
        assert_eq!(Record::decode(112, &payload).unwrap_err(), error);

        let mut operations = Operations::default();
        assert_eq!(
            operations.apply(&frozen(move_id, request_key)),
            Err(FoldError::InvalidHarnessMove(error.clone())),
        );
        assert!(operations.harness_freeze.is_none());
        let mut bytes = operations.encode();
        put_one(&mut bytes, 38, true, &ByteBuf(payload));
        assert_eq!(Operations::decode(&bytes).unwrap_err(), error);
    }
}

#[test]
fn invalid_harness_freeze_transitions_refuse_to_open() {
    block_on(async {
        for (prefix, invalid, expected) in [
            (
                None,
                thawed("move-1", "abort-1"),
                FoldError::HarnessNotFrozen,
            ),
            (
                Some(frozen("move-1", "freeze-1")),
                thawed("move-2", "abort-1"),
                FoldError::HarnessThawMoveMismatch,
            ),
            (
                Some(frozen("move-1", "freeze-1")),
                thawed("move-1", "freeze-1"),
                FoldError::HarnessThawReusedFreezeKey,
            ),
            (
                Some(frozen("move-1", "freeze-1")),
                frozen("move-1", "freeze-1"),
                FoldError::HarnessAlreadyFrozen,
            ),
            (
                Some(frozen("move-1", "freeze-1")),
                frozen("move-2", "freeze-2"),
                FoldError::HarnessAlreadyFrozen,
            ),
        ] {
            let backend = MemoryBackend::default();
            let key = deployment(Cipher::None);
            let mut session = Session::create(&backend, addr(), triple(), &key, false)
                .await
                .unwrap();
            if let Some(prefix) = prefix {
                session.append(&[prefix], true).await.unwrap();
            }
            let mut operations = session.operations.clone();
            assert_eq!(operations.apply(&invalid), Err(expected.clone()));
            assert_eq!(operations.harness_freeze, session.operations.harness_freeze);

            // Write a real batch below the fold so open, not append, sees the contradiction.
            let (log, len) = session.open_log();
            let bytes = session.encoder.batch(&[invalid]).unwrap().bytes;
            backend
                .append_log(&addr(), &log, &bytes, len, session.version, true)
                .await
                .unwrap();
            drop(session);
            let before = Session::stored_position(&backend, &addr(), &key)
                .await
                .unwrap();
            let expected = format!("operations: {expected:?}");
            assert!(
                matches!(Session::view(&backend, addr(), &triple(), &key).await,
                Err(SessionError::Fold(error)) if error == expected)
            );
            assert!(
                matches!(Session::load(&backend, addr(), &triple(), &key).await,
                Err(SessionError::Fold(error)) if error == expected)
            );
            assert_eq!(
                Session::stored_position(&backend, &addr(), &key)
                    .await
                    .unwrap(),
                before
            );
        }
    });
}

fn exported(package_id: &str, request_key: &str) -> Record {
    Record::HarnessExported(HarnessExported {
        package_id: package_id.into(),
        receipt: Some(HarnessPackage {
            request_key: request_key.into(),
            reader: "other-runner".into(),
            through_mid: "m1".into(),
            after: 0,
            bytes: 10,
            sha256: "0a".repeat(32),
            entries: 1,
            media: 0,
            media_bytes: 0,
            created_at_ms: 5,
            sealed: None,
        }),
    })
}

fn released(package_id: &str) -> Record {
    Record::HarnessExported(HarnessExported {
        package_id: package_id.into(),
        receipt: None,
    })
}

/// The receipts live as long as the freeze: a seal carries them, a thaw drops them.
#[test]
fn receipts_of_exports_go_with_the_freeze_through_a_seal() {
    let mut session = Operations::default();
    assert_eq!(
        session.apply(&exported("p1", "e1")),
        Err(FoldError::HarnessNotFrozen)
    );
    session.apply(&frozen("move-1", "freeze-1")).unwrap();
    session.apply(&exported("p1", "e1")).unwrap();
    session.apply(&exported("p2", "e2")).unwrap();
    for repeated in [exported("p3", "e1"), exported("p1", "e3")] {
        assert_eq!(
            session.apply(&repeated),
            Err(FoldError::HarnessExportRepeated)
        );
    }
    session.apply(&released("p1")).unwrap();
    session.apply(&released("unknown")).unwrap();
    let freeze = session.harness_freeze.as_ref().unwrap();
    assert_eq!(freeze.export("p1").unwrap().released, Some(true));
    assert_eq!(freeze.export_by_key("e2").unwrap().package_id, "p2");
    assert_eq!(freeze.export("p2").unwrap().released, None);
    let sealed = Operations::decode(&session.encode()).unwrap();
    assert_eq!(sealed.harness_freeze, session.harness_freeze);

    // Only the newest are kept.
    for number in 3..=34 {
        let export = exported(&format!("p{number}"), &format!("e{number}"));
        session.apply(&export).unwrap();
    }
    let freeze = session.harness_freeze.as_ref().unwrap();
    assert!(freeze.export("p2").is_none() && freeze.export("p3").is_some());
    session.apply(&thawed("move-1", "abort-1")).unwrap();
    session.apply(&frozen("move-2", "freeze-2")).unwrap();
    let freeze = session.harness_freeze.as_ref().unwrap();
    assert!(freeze.export("p3").is_none());

    let mut long = exported("p", "e");
    if let Record::HarnessExported(HarnessExported {
        receipt: Some(receipt),
        ..
    }) = &mut long
    {
        receipt.sha256.pop();
    }
    assert!(matches!(
        session.apply(&long),
        Err(FoldError::InvalidHarnessMove(_))
    ));
}

/// A process that ends at any write of the record leaves a session that is frozen and either has
/// the whole receipt or none, and in which the export can be recorded again.
#[test]
fn a_crash_at_any_write_of_an_export_leaves_the_receipt_whole_or_absent() {
    block_on(async {
        let key = deployment(Cipher::None);
        let feature = broca_records::floor::HARNESS_EXPORT_FEATURE;
        let mut found = [0; 2];
        for crash in 0.. {
            let backend = MemoryBackend::default();
            let mut session = Session::create(&backend, addr(), triple(), &key, false)
                .await
                .unwrap();
            let freeze = frozen("move-1", "freeze-1");
            session
                .append(&[start("r"), end("r"), freeze], true)
                .await
                .unwrap();
            backend.crash_after(Some(crash));
            let written = session.append(&[exported("p1", "e1")], true).await;
            backend.crash_after(None);
            let left = backend.power_loss();
            let mut session = Session::load(&left, addr(), &triple(), &key).await.unwrap();
            let freeze = session.operations.harness_freeze.clone().unwrap();
            assert_eq!(freeze.move_id(), "move-1");
            let kept = freeze.export("p1").is_some();
            let named = session.head().features.iter().any(|name| name == feature);
            assert!(named || !kept, "the name is there before the record");
            found[usize::from(kept)] += 1;
            if !kept {
                assert!(written.is_err());
                let again = exported("p2", "e1");
                session.append(&[again], true).await.unwrap();
            }
            if written.is_ok() {
                break;
            }
        }
        assert!(found[0] > 1 && found[1] > 0, "{found:?}");
    });
}

/// Adds a plan note that says a tool moved. No run knows of the tool's removal.
fn note_a_moved_tool(operations: &mut Operations) {
    let note = crate::record::PlanNotes {
        generation: 1,
        anchor: 0,
        notes: Vec::new(),
        refused_tools: vec!["read".into()],
        model_key: "p/m".into(),
        blocks: None,
        moved_tools: vec!["read".into()],
    };
    let plan = operations.plan.get_or_insert_with(Default::default);
    plan.notes.push(note);
}

/// A seal carries the plan's notes in its checkpoint, so it names the format of a removed tool in
/// the head also when only a note says that the tool moved.
#[test]
fn a_seal_names_a_removed_tool_that_only_a_plan_note_holds() {
    use broca_records::floor::TOOL_REMOVALS_FEATURE;
    block_on(async {
        let backend = MemoryBackend::default();
        let key = deployment(Cipher::None);
        let mut session = Session::create(&backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        let records = [start("r"), input("r", "hello"), end("r")];
        session.append(&records, true).await.unwrap();
        note_a_moved_tool(&mut session.operations);
        assert!(session.operations.run.as_ref().unwrap().removals.is_empty());
        assert!(session.head().features.is_empty());
        session.seal(None, 1_000).await.unwrap();
        assert_eq!(session.head().features, [TOOL_REMOVALS_FEATURE]);
    });
}

/// What a freeze, a seal and an export write into the head is what the session named before any
/// of them, also where its state needs a format that only the seal names, and where the freeze
/// ends a send that waited too long.
#[test]
fn a_session_names_the_formats_of_its_move_before_it() {
    use broca_records::floor::{
        CATALOG_TRUST_FEATURE, HARNESS_EXPORT_FEATURE, HARNESS_FREEZE_FEATURE,
        ROUTED_CONTEXT_WINDOW_FEATURE, SEND_WAITING_FEATURE, TOOL_REMOVALS_FEATURE,
    };
    let undelivered = Undelivered {
        run_id: "late".into(),
        error: serde_json::json!({}),
        at_ms: 5,
    };
    let waiting = Pending {
        submission_id: "late".into(),
        interrupt: false,
        ordered: true,
        sender: None,
        request_identity_digest: None,
        message_marks: None,
        named_speaker: None,
        send_id: None,
        waits_for_run: Some(true),
        promoted_into: None,
        first_refused_ms: None,
        waits_for_vault: None,
        first_spend_check_ms: None,
        waits_for_spend_check: None,
        spend_retry: None,
        selected_turn: None,
        refuse_spend_limit: None,
        wait_for_account: None,
        account_wait: None,
        account_question: None,
        changed_by: None,
        expires_at_ms: Some(4),
        kept_notice: None,
    };
    // One the vault refused once needs its name whether or not it waits for the vault now.
    let refused_by_the_vault = Pending {
        ordered: false,
        waits_for_run: None,
        expires_at_ms: None,
        first_refused_ms: Some(4),
        ..waiting.clone()
    };
    let ended = Record::Retraction(crate::record::Retraction {
        submission_id: "late".into(),
        failure: None,
        ended: Some(crate::record::QueueEnd {
            reason: "expired".into(),
            at_ms: 5,
        }),
    });
    let moved = [HARNESS_FREEZE_FEATURE, HARNESS_EXPORT_FEATURE];
    for (case, more) in [
        ("plain", None),
        ("another format", Some(ROUTED_CONTEXT_WINDOW_FEATURE)),
        ("undelivered", Some(CATALOG_TRUST_FEATURE)),
        ("waiting", Some(CATALOG_TRUST_FEATURE)),
        ("refused by the vault", Some(CATALOG_TRUST_FEATURE)),
        ("a note of a moved tool", Some(TOOL_REMOVALS_FEATURE)),
    ] {
        block_on(async {
            let backend = MemoryBackend::default();
            let key = deployment(Cipher::None);
            let mut session = Session::create(&backend, addr(), triple(), &key, false)
                .await
                .unwrap();
            let records = [start("r"), input("r", "hello"), end("r")];
            session.append(&records, true).await.unwrap();
            match case {
                "another format" => session
                    .require_record_feature(ROUTED_CONTEXT_WINDOW_FEATURE)
                    .await
                    .unwrap(),
                "undelivered" => session.operations.undelivered = Some(undelivered.clone().into()),
                "waiting" => session.operations.queue.push(waiting.clone()),
                "refused by the vault" => {
                    session.operations.queue.push(refused_by_the_vault.clone())
                }
                "a note of a moved tool" => note_a_moved_tool(&mut session.operations),
                _ => {}
            }
            let mut expected: Vec<&str> = moved.into_iter().chain(more).collect();
            let refused = case == "refused by the vault";
            expected.extend(refused.then_some(SEND_WAITING_FEATURE));
            expected.sort_unstable();
            let said = session.features_after_move();
            assert_eq!(said, expected, "{case}");

            session
                .append(&[frozen("move-1", "freeze-1")], true)
                .await
                .unwrap();
            if refused {
                // The record of the refusal named its format; this test only set the state.
                let named = session.require_record_feature(SEND_WAITING_FEATURE);
                named.await.unwrap();
            }
            if case == "waiting" || refused {
                session
                    .append(std::slice::from_ref(&ended), true)
                    .await
                    .unwrap();
            }
            assert_eq!(session.features_after_move(), said, "{case}, frozen");
            session.seal(None, 1_000).await.unwrap();
            session.append(&[exported("p1", "e1")], true).await.unwrap();
            assert_eq!(session.head().features, said, "{case}");
        });
    }
}
