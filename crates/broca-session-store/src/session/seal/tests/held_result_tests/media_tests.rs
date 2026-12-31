use super::*;
use crate::backend::LocalBackend;
use crate::codec::Id128;
use crate::record::{HookedHeldResult, MediaObject, SessionHold};
use crate::session::{Carry, StoredLedger};
use broca_records::floor::{
    read_floor, FEATURE_FLOOR_FILENAME, HARNESS_FREEZE_FEATURE, HOOKED_HELD_RESULT_FEATURE,
    SESSION_HOLD_FEATURE,
};

const HELD_FEATURES: &[&str] = &[HARNESS_FREEZE_FEATURE, HOOKED_HELD_RESULT_FEATURE];

cipher_tests!(
    held_media_legacy_bytes_and_saved_pointers_survive_seal_and_wake,
    held_media_fences_the_head_before_appending,
    held_media_checkpoint_fences_without_any_hold_state,
);

crate::message! {
    @fixture
    #[derive(Debug)]
    struct PreviousHeldResult {
        1 req run_id: String,
        2 req batch_id: String,
        3 req tool_call_id: ToolCallId,
        4 req module: String,
        5 req call_key: String,
        6 req event_id: String,
        7 req result: ToolResult,
        8 opt [must] hooked: HookedHeldResult,
    }
}

fn hold(on: bool, rev: u64) -> Record {
    Record::SessionHold(SessionHold {
        on,
        rev,
        reason: None,
        at_ms: 20 + rev,
    })
}

fn with_media() -> HarnessHeldResult {
    let mut answer = saved("first", "call", "key", "media-event");
    let ToolOutput::Parts { parts } = &mut answer.result.output else {
        unreachable!();
    };
    let ToolOutputPart::Media { mut media } = parts[1].clone() else {
        unreachable!();
    };
    media.sha256 = "cd".repeat(32);
    parts.push(ToolOutputPart::Media { media });
    answer.hooked = Some(HookedHeldResult::default());
    answer.media = vec![
        MediaObject {
            part: 1,
            log: Id128([0x12; 16]),
            generation: Id128([0x34; 16]),
            seq: 90_001,
        },
        MediaObject {
            part: 2,
            log: Id128([0x56; 16]),
            generation: Id128([0x78; 16]),
            seq: 90_002,
        },
    ];
    answer
}

fn assert_legacy_body(answer: &HarnessHeldResult) {
    let previous = PreviousHeldResult {
        run_id: answer.run_id.clone(),
        batch_id: answer.batch_id.clone(),
        tool_call_id: answer.tool_call_id.clone(),
        module: answer.module.clone(),
        call_key: answer.call_key.clone(),
        event_id: answer.event_id.clone(),
        result: answer.result.clone(),
        hooked: answer.hooked.clone(),
    };
    let bytes = previous.encode();
    assert_eq!(answer.encode(), bytes);
    assert_eq!(&HarnessHeldResult::decode(&bytes).unwrap(), answer);
}

fn held_media_legacy_bytes_and_saved_pointers_survive_seal_and_wake(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let key = deployment(cipher);
        let mut session = Session::create(&backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        let picture = with_media();
        let mut plain = saved("first", "plain", "key-plain", "plain-event");
        plain.result.output = ToolOutput::Text {
            text: "legacy".into(),
        };
        let mut hooked = saved("first", "hooked", "key-hooked", "hooked-event");
        hooked.result.output = ToolOutput::Text {
            text: "processed".into(),
        };
        hooked.hooked = Some(HookedHeldResult::default());
        let mut records = vec![
            start("r"),
            batch_start("first", &["call", "plain", "hooked"]),
        ];
        records.extend(held_call("first", "call", "key"));
        records.extend(held_call("first", "plain", "key-plain"));
        records.extend(held_call("first", "hooked", "key-hooked"));
        session.append(&records, true).await.unwrap();
        assert!(session.head().features.is_empty());
        session
            .append(
                &[
                    frozen("move", "freeze"),
                    Record::HarnessHeldResult(plain.clone().into()),
                    Record::HarnessHeldResult(hooked.clone().into()),
                ],
                true,
            )
            .await
            .unwrap();
        assert_eq!(session.head().features, HELD_FEATURES);
        let read = StoredLedger::open_replayed(&backend, addr(), &triple(), &key)
            .await
            .unwrap()
            .unwrap();
        assert!(read.harness_frozen());
        assert!(!read.session_hold_on());

        let media_record = Record::HarnessHeldResult(picture.clone().into());
        session
            .seal_carrying(
                None,
                &Carry {
                    records: &[thawed("move", "abort"), hold(true, 1), media_record.clone()],
                    ..Carry::default()
                },
                100,
            )
            .await
            .unwrap();
        let read = StoredLedger::open_replayed(&backend, addr(), &triple(), &key)
            .await
            .unwrap()
            .unwrap();
        assert!(!read.harness_frozen());
        assert!(read.session_hold_on());
        assert_eq!(
            open_batch(&session.operations).saved_held_result(0),
            Some(&picture)
        );

        session.seal(None, 101).await.unwrap();
        let read = StoredLedger::open_replayed(&backend, addr(), &triple(), &key)
            .await
            .unwrap()
            .unwrap();
        assert!(
            read.session_hold_on(),
            "the active hold comes from the checkpoint"
        );
        session.append(&[hold(false, 2)], true).await.unwrap();
        session.seal(None, 102).await.unwrap();
        session.close().await.unwrap();

        let mut read = StoredLedger::open_replayed(&backend, addr(), &triple(), &key)
            .await
            .unwrap()
            .unwrap();
        assert!(!read.session_hold_on());
        assert!(!read.harness_frozen());
        let run = read.take_run().unwrap();
        let batch = run.open_batch.unwrap();
        for (position, expected) in [(0, &picture), (1, &plain), (2, &hooked)] {
            let actual = batch.saved_held_result(position).unwrap();
            assert_eq!(actual, expected);
            assert_eq!(actual.encode(), expected.encode());
            if position != 0 {
                assert_legacy_body(actual);
            }
        }
    });
}

fn held_media_fences_the_head_before_appending(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let key = deployment(cipher);
        let mut session = Session::create(&backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        session.append(&single_hold(), true).await.unwrap();
        session
            .require_record_feature(HOOKED_HELD_RESULT_FEATURE)
            .await
            .unwrap();

        // Model a replayed hold with an older head that did not name the hold format.
        session.operations.apply(&hold(true, 1)).unwrap();
        assert_eq!(session.head().features, HELD_FEATURES);
        let answer = [Record::HarnessHeldResult(with_media().into())];
        let (log, len) = session.open_log();
        for successful_writes in [0, 1] {
            backend.fail_once(successful_writes);
            assert!(session.append(&answer, true).await.is_err());
            assert_eq!(backend.log_end(&addr(), &log).await.unwrap(), len);
            let (bytes, _) = backend.read_head(&addr()).await.unwrap().unwrap();
            let (stored, _) = crate::head::open(&bytes, &key).unwrap();
            assert_eq!(stored.names(SESSION_HOLD_FEATURE), successful_writes == 1);
        }
    });
}

fn held_media_checkpoint_fences_without_any_hold_state(cipher: Cipher) {
    block_on(async {
        let checkpoint = media_checkpoint();
        let folder = broca_test_support::scratch_root()
            .join(format!("held-media-{}", hex(&crate::keys::random_id().0)));
        let backend = LocalBackend::new(&folder);
        let key = deployment(cipher);
        let mut session = Session::create(&backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        let before = session.open_log();
        assert!(checkpoint.operational.session_hold().is_none());
        assert!(session.head().features.is_empty());
        session
            .fence_checkpoint(&checkpoint.operational, Default::default())
            .await
            .unwrap();
        let (bytes, _) = backend.read_head(&addr()).await.unwrap().unwrap();
        let (stored, _) = crate::head::open(&bytes, &key).unwrap();
        assert!(stored.names(SESSION_HOLD_FEATURE));
        for name in HELD_FEATURES.iter().copied().chain([SESSION_HOLD_FEATURE]) {
            assert!(
                session.head().names(name),
                "missing {name} in the seal's head"
            );
            assert!(read_floor(&folder.join(FEATURE_FLOOR_FILENAME))
                .unwrap()
                .contains(name));
        }
        assert_eq!(session.open_log(), before);
        assert_eq!(backend.log_end(&addr(), &before.0).await.unwrap(), before.1);
        session.close().await.unwrap();
        drop(backend);
        broca_test_support::remove_rig_dir(&folder);
    });
}

fn media_checkpoint() -> Checkpoint {
    let mut records = single_hold();
    records.pop();
    records.extend([
        hold(true, 1),
        Record::HarnessHeldResult(with_media().into()),
        hold(false, 2),
    ]);
    let mut operational = fold(&records);
    // Leave the media pointers as the only reason this checkpoint needs record-fields/v24.
    operational.hold = None;
    Checkpoint {
        covers_through: 7,
        next_seq: 8,
        conversation: Conversation::new(false),
        operational,
        transcript_base: None,
        ledger_base: Some(7),
        activity_ms: None,
        media: None,
    }
}

#[test]
fn held_media_record_and_checkpoint_refuse_invalid_pointers() {
    let good = with_media();
    let record = Record::HarnessHeldResult(good.clone().into());
    assert_eq!(Record::decode(113, &record.encode_body()).unwrap(), record);
    assert_eq!(
        PreviousHeldResult::decode(&record.encode_body()).unwrap_err(),
        DecodeError::new(
            "PreviousHeldResult",
            DecodeErrorKind::MustUnderstand { field: 9 }
        )
    );
    let checkpoint = media_checkpoint();
    assert_eq!(
        Checkpoint::decode(&checkpoint.encode()).unwrap().encode(),
        checkpoint.encode()
    );

    type Corruption = (fn(&mut HarnessHeldResult), &'static str);
    let corruptions: [Corruption; 4] = [
        (
            |saved| saved.media[0].part = 3,
            "the pointer does not name a media part",
        ),
        (
            |saved| saved.media[0].part = 0,
            "the pointer does not name a media part",
        ),
        (
            |saved| saved.media[0].part = 2,
            "more than one pointer names the same part",
        ),
        (
            |saved| saved.hooked = None,
            "media requires a settled result",
        ),
    ];
    for (corrupt, why) in corruptions {
        let mut bad = good.clone();
        corrupt(&mut bad);
        let error = DecodeError::new("HarnessHeldResult.media", DecodeErrorKind::BadValue(why));
        assert_eq!(Record::decode(113, &bad.encode()).unwrap_err(), error);
        let mut bad_checkpoint = checkpoint.clone();
        let batch = bad_checkpoint
            .operational
            .run
            .as_mut()
            .unwrap()
            .open_batch
            .as_mut()
            .unwrap();
        batch.calls[0].saved_held_result = Some(bad.into());
        assert_eq!(
            Checkpoint::decode(&bad_checkpoint.encode()).unwrap_err(),
            error
        );
    }
    let diagnostic = serde_json::to_value(&good).unwrap();
    assert!(diagnostic.get("result").is_none());
    assert!(diagnostic.get("media").is_none());
    let debug = format!("{record:?}");
    assert!(!debug.contains("private payload"));
    assert!(!debug.contains("90001"));
    assert!(!debug.contains("generation"));
}

#[test]
fn held_media_new_result_requires_a_sleeping_chat() {
    let records = single_hold();
    let plain = Record::HarnessHeldResult(saved("first", "call", "key", "plain").into());
    let media = Record::HarnessHeldResult(with_media().into());
    let mut off = fold(&records[..4]);
    off.apply(&hold(false, 1)).unwrap();
    assert!(matches!(
        off.apply(&plain),
        Err(FoldError::HarnessHeldResult(_))
    ));
    assert!(matches!(
        off.apply(&media),
        Err(FoldError::HarnessHeldResult(_))
    ));

    let mut only_frozen = fold(&records);
    assert!(matches!(
        only_frozen.apply(&media),
        Err(FoldError::HarnessHeldResult(_))
    ));
    only_frozen.apply(&plain).unwrap();

    let mut sleeping = fold(&records[..4]);
    sleeping.apply(&hold(true, 1)).unwrap();
    sleeping.apply(&plain).unwrap();
    assert!(matches!(
        sleeping.apply(&media),
        Err(FoldError::HarnessHeldResult(_))
    ));
    assert_eq!(
        open_batch(&sleeping).saved_held_result(0).unwrap().event_id,
        "plain"
    );
}
