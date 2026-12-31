use std::collections::BTreeSet;
use std::path::PathBuf;

use broca_records::floor::{
    read_floor, FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME, OPENING_AGENT_ID_FEATURE,
};
use futures::executor::block_on;

use super::{addr, deployment, event, triple};
use crate::backend::{LocalBackend, MemoryBackend, SessionBackend};
use crate::checkpoint::Checkpoint;
use crate::codec::{self, ByteBuf, DecodeError, DecodeErrorKind, Id128, Message as _};
use crate::fold::operations::{FoldError, Operations};
use crate::head::{self, Residence};
use crate::keys::Cipher;
use crate::log::{self, ChainBase, LogEncoder};
use crate::record::{Record, WriterOpened};
use crate::session::{chain_base, log_bind, stored, Recovery, Session, SessionError};
use crate::OpeningAgentId;

cipher_tests!(
    opening_bytes_survive_writer_reopen_and_seal,
    opening_ids_preserve_exact_stamp_bytes,
    duplicate_opening_append_writes_nothing,
    late_opening_append_writes_nothing_after_a_nameless_opening,
    late_opening_in_an_authenticated_log_is_refused,
    named_checkpoint_without_coverage_is_refused,
    opening_is_not_written_when_the_floor_cannot_be_raised,
    interrupted_named_creation_discards_the_draft_name,
    repair_keeps_the_intact_opening,
    repair_refuses_a_damaged_committed_named_opening_without_writes,
);

const SENTINEL: &str = "fixture-not-for-diagnostics\0\n\u{7f}";
const EMPTY_CHECKPOINT: &[u8] = b"\x20\x01\x32\x00\x42\x03\xb2\x02\x00";

fn name(value: &str) -> OpeningAgentId {
    OpeningAgentId::new(value).unwrap()
}

fn opening(id: Option<OpeningAgentId>) -> Record {
    Record::WriterOpened(WriterOpened {
        generation: Id128([7; 16]),
        opening_agent_id: id,
    })
}

fn assert_redacted(rendered: &str) {
    assert!(!rendered.contains("fixture-not-for-diagnostics"));
    assert!(!rendered.contains('\0'));
    assert!(!rendered.contains("\\u{0}"));
    assert!(!rendered.contains("\\u0000"));
}

struct Root(PathBuf);

impl Root {
    fn new() -> Self {
        Self(broca_test_support::scratch_root().join(format!(
            "opening-agent-{}",
            codec::hex(&crate::keys::random_id().0),
        )))
    }

    fn floor(&self) -> BTreeSet<String> {
        read_floor(&self.0.join(FEATURE_FLOOR_FILENAME)).unwrap()
    }

    fn floor_bytes(&self) -> [Option<Vec<u8>>; 2] {
        [FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME]
            .map(|file| std::fs::read(self.0.join(file)).ok())
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        broca_test_support::remove_rig_dir(&self.0);
    }
}

async fn create<B: SessionBackend>(
    backend: B,
    cipher: Cipher,
    id: Option<OpeningAgentId>,
) -> Session<B> {
    Session::create_with_opening_agent_id(backend, addr(), triple(), &deployment(cipher), false, id)
        .await
        .unwrap()
}

async fn read_bytes(backend: &impl SessionBackend, log: &Id128) -> Vec<u8> {
    let end = backend.log_end(&addr(), log).await.unwrap();
    backend.read_log(&addr(), log, 0..end).await.unwrap()
}

/// Pins the authenticated bodies, not the random generations or encrypted frame nonces.
fn opening_bytes_survive_writer_reopen_and_seal(cipher: Cipher) {
    block_on(async {
        for id in [None, Some(name("a"))] {
            let root = Root::new();
            let store = LocalBackend::for_state_root(root.0.join("store"), &root.0);
            let session = create(&store, cipher, id.clone()).await;
            let (log, bound) = session.open_log();
            let key = session.key.frame_key();
            let binding = log_bind(&session.head().session_id, &log);
            let bytes = read_bytes(&store, &log).await;
            let read = log::read(&bytes, &key, &binding, bound, chain_base).unwrap();
            assert_eq!(read.checkpoint, EMPTY_CHECKPOINT);
            let [(1, Record::WriterOpened(first))] = read.records.as_slice() else {
                panic!("the first log must hold only its opening");
            };
            assert_eq!(first.opening_agent_id, id);
            assert_eq!(session.head().generation, first.generation);
            let mut record_body = vec![0x12, 0x10];
            record_body.extend_from_slice(&first.generation.0);
            if id.is_some() {
                record_body.extend_from_slice(b"\x2a\x01a");
            }
            let offset = log::first_frame_len(&bytes).unwrap() as usize;
            let Ok(crate::frame::FrameRead::Frame { body, .. }) =
                crate::frame::open(&bytes[offset..], |_| Some(&key), &binding)
            else {
                panic!("opening frame must authenticate");
            };
            assert_eq!(body, record_body);
            assert_eq!(
                root.floor().contains(OPENING_AGENT_ID_FEATURE),
                id.is_some()
            );
            assert_eq!(session.head().names(OPENING_AGENT_ID_FEATURE), id.is_some());
            drop(session);

            let mut reopened = Session::load(&store, addr(), &triple(), &deployment(cipher))
                .await
                .unwrap();
            assert_eq!(reopened.operations.owner.opening_agent_id, id);
            let records = reopened.open_log_records().await.unwrap();
            assert!(
                matches!(records.as_slice(), [_, (2, Record::WriterOpened(later))] if later.opening_agent_id.is_none())
            );
            reopened.seal(None, 1000).await.unwrap();
            let (log, bound) = reopened.open_log();
            let bytes = read_bytes(&store, &log).await;
            let read = log::read(
                &bytes,
                &key,
                &log_bind(&reopened.head().session_id, &log),
                bound,
                chain_base,
            )
            .unwrap();
            // Both seals cover the same records and keep the empty media fold through seq 3.
            let expected: &[u8] = if id.is_some() {
                b"\x10\x03\x20\x04\x32\x00\x42\x07\xb2\x02\x04\xaa\x01\x01a\x60\x03\x82\x01\x04\x10\x03\x32\x00"
            } else {
                b"\x10\x03\x20\x04\x32\x00\x42\x03\xb2\x02\x00\x60\x03\x82\x01\x04\x10\x03\x32\x00"
            };
            assert_eq!(read.checkpoint, expected);
            drop(reopened);

            let loaded = Session::load(&store, addr(), &triple(), &deployment(cipher))
                .await
                .unwrap();
            assert_eq!(loaded.operations.owner.opening_agent_id, id);
            assert_eq!(loaded.head().names(OPENING_AGENT_ID_FEATURE), id.is_some());
            assert!(!loaded
                .open_log_records()
                .await
                .unwrap()
                .iter()
                .any(|(seq, _)| *seq == 1));
        }
    });
}

fn opening_ids_preserve_exact_stamp_bytes(cipher: Cipher) {
    let longest = "x".repeat(4096);
    let ends_in_multibyte = "x".repeat(4094) + "é";
    let variants = [
        "x",
        &longest,
        &ends_in_multibyte,
        SENTINEL,
        "Agent",
        "agent",
        " agent",
        "agent ",
        "agent_0123abcd",
        "agent_0123456789abcdef",
    ];
    let distinct: BTreeSet<_> = variants.iter().map(|value| name(value)).collect();
    assert_eq!(distinct.len(), variants.len());
    assert_eq!(longest.len(), 4096);
    assert_eq!(ends_in_multibyte.len(), 4096);
    block_on(async {
        for value in variants {
            let backend = MemoryBackend::default();
            drop(create(&backend, cipher, Some(name(value))).await);
            let loaded = Session::view(&backend, addr(), &triple(), &deployment(cipher))
                .await
                .unwrap();
            let stored = loaded.operations.owner.opening_agent_id.as_ref().unwrap();
            assert!(stored.as_str().as_bytes() == value.as_bytes());
        }
    });
}

/// A pre-v34 reader knew field 1 only. Its unchanged codec must still read the old body and
/// refuse the new one instead of silently turning it into an unnamed opening.
#[test]
fn previous_writer_opened_decoder_refuses_the_name() {
    crate::message! {
        @fixture
        #[derive(Debug)]
        struct PreviousWriterOpened {
            1 req generation: Id128,
        }
    }
    let legacy = opening(None);
    let named = opening(Some(name("a")));
    let generation = PreviousWriterOpened::decode(&legacy.encode_body())
        .unwrap()
        .generation;
    assert_eq!(generation, Id128([7; 16]));
    assert_eq!(
        PreviousWriterOpened::decode(&named.encode_body())
            .unwrap_err()
            .kind,
        DecodeErrorKind::MustUnderstand { field: 2 },
    );
}

fn refuse_invalid_id(value: &str, reason: &'static str) {
    let error = OpeningAgentId::new(value).unwrap_err();
    assert_eq!(
        error.to_string(),
        format!("{reason} ({} bytes)", value.len())
    );
    assert_redacted(&format!("{error:?} {error}"));
    for error in refused_payloads(value.as_bytes()) {
        assert_eq!(error.kind, DecodeErrorKind::BadValue(reason));
        assert_redacted(&format!("{error:?} {error}"));
    }
}

fn refused_payloads(payload: &[u8]) -> [DecodeError; 2] {
    // A corrupt store can supply raw payloads the checked type won't construct.
    let payload = ByteBuf(payload.to_vec());
    let mut record = opening(None).encode_body();
    codec::put_one(&mut record, 2, true, &payload);
    let mut owner = Vec::new();
    codec::put_one(&mut owner, 10, true, &payload);
    let mut operations = Vec::new();
    codec::put_one(&mut operations, 19, false, &ByteBuf(owner));
    // The checkpoint covers the opening, sets the next sequence to 2, and has no conversation yet.
    let mut checkpoint = b"\x10\x01\x20\x02\x32\x00".to_vec();
    codec::put_one(&mut checkpoint, 4, false, &ByteBuf(operations));
    [
        Record::decode(88, &record).unwrap_err(),
        Checkpoint::decode(&checkpoint).unwrap_err(),
    ]
}

#[test]
fn empty_opening_agent_id_is_refused() {
    refuse_invalid_id("", "opening agent ID is empty");
}

#[test]
fn opening_agent_id_over_4096_bytes_is_refused() {
    let value = SENTINEL.to_owned() + &"x".repeat(4097 - SENTINEL.len());
    refuse_invalid_id(&value, "opening agent ID exceeds 4096 bytes");
}

#[test]
fn non_utf8_opening_agent_id_is_refused() {
    let invalid = [SENTINEL.as_bytes(), &[0xff]].concat();
    for error in refused_payloads(&invalid) {
        assert_eq!(error.kind, DecodeErrorKind::BadUtf8);
        assert_redacted(&format!("{error:?} {error}"));
    }
}

#[test]
fn opening_agent_id_never_appears_in_debug_or_record_json() {
    let id = name(SENTINEL);
    assert_eq!(format!("{id:?}"), "<redacted opening agent ID>");
    let mut fold = Operations::default();
    let record = opening(Some(id));
    fold.apply_at(Some(1), &record).unwrap();
    assert_redacted(&format!("{record:?} {:?}", fold.owner));
    assert_eq!(
        serde_json::to_value(record).unwrap(),
        serde_json::to_value(opening(None)).unwrap()
    );
}

#[test]
fn opening_claim_without_a_ledger_sequence_is_refused() {
    let mut fold = Operations::default();
    let error = fold.apply(&opening(Some(name(SENTINEL)))).unwrap_err();
    assert_eq!(error, FoldError::OpeningAgentId("no ledger sequence"));
    assert_redacted(&format!("{error:?}"));
    assert!(fold.owner.opening_agent_id.is_none());
}

#[test]
fn a_repeated_position_does_not_replace_a_nameless_opening() {
    let mut fold = Operations::default();
    fold.apply_at(Some(1), &opening(None)).unwrap();
    let error = fold
        .apply_at(Some(1), &opening(Some(name(SENTINEL))))
        .unwrap_err();
    assert_eq!(error, FoldError::OpeningAgentId("not the first opening"));
    assert_redacted(&format!("{error:?}"));
    assert!(fold.owner.opening_agent_id.is_none());
}

fn duplicate_opening_append_writes_nothing(cipher: Cipher) {
    refused_append(
        cipher,
        Some(name(SENTINEL)),
        "the opening already has a name",
    );
}

fn late_opening_append_writes_nothing_after_a_nameless_opening(cipher: Cipher) {
    refused_append(cipher, None, "not the first opening");
}

fn refused_append(cipher: Cipher, id: Option<OpeningAgentId>, reason: &str) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::for_state_root(root.0.join("store"), &root.0);
        let mut session = create(&store, cipher, id.clone()).await;
        let (log, _) = session.open_log();
        let head = store.read_head(&addr()).await.unwrap();
        let bytes = read_bytes(&store, &log).await;
        let floors = root.floor_bytes();
        let error = session
            .append(&[opening(Some(name(SENTINEL)))], true)
            .await
            .unwrap_err();
        assert!(matches!(&error, SessionError::Fold(message) if message.contains(reason)));
        assert_redacted(&format!("{error:?}"));
        assert_eq!(store.read_head(&addr()).await.unwrap(), head);
        assert_eq!(read_bytes(&store, &log).await, bytes);
        assert_eq!(root.floor_bytes(), floors);
        assert_eq!(session.next_seq(), 2);
        assert!(!session.poisoned());
        assert_eq!(session.operations.owner.opening_agent_id, id);
    });
}

/// Writes authenticated fixture bytes at the session's own address, bypassing normal append
/// validation so the load path must detect the invalid history independently.
async fn replace_log(session: &Session<&MemoryBackend>, checkpoint: &[u8], records: &[Record]) {
    let (log, _) = session.open_log();
    let mut encoder = LogEncoder::new(
        session.key.frame_key(),
        log_bind(&session.head().session_id, &log),
        1,
        ChainBase::default(),
    );
    let mut bytes = encoder
        .checkpoint(checkpoint)
        .unwrap()
        .into_written(&mut encoder);
    bytes.extend(encoder.batch(records).unwrap().bytes);
    let mut head = session.head().clone();
    head.open_log.as_mut().unwrap().synced_len = bytes.len() as u64;
    let backend = session.backend();
    backend.set_log(&addr(), &log, bytes);
    backend
        .write_head(
            &addr(),
            &head::seal(&head, &session.key),
            Some(session.version),
            session.version + 1,
        )
        .await
        .unwrap();
}

fn late_opening_in_an_authenticated_log_is_refused(cipher: Cipher) {
    block_on(async {
        for first in [None, Some(name(SENTINEL))] {
            let backend = MemoryBackend::default();
            let session = create(&backend, cipher, first.clone()).await;
            replace_log(
                &session,
                EMPTY_CHECKPOINT,
                &[opening(first), opening(Some(name(SENTINEL)))],
            )
            .await;
            drop(session);
            match Session::load(&backend, addr(), &triple(), &deployment(cipher)).await {
                Err(error @ SessionError::Fold(_)) => assert_redacted(&format!("{error:?}")),
                Err(other) => panic!("expected a fold refusal, got {other:?}"),
                Ok(_) => panic!("a later opening claim must not load"),
            }
        }
    });
}

fn named_checkpoint_without_coverage_is_refused(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let session = create(&backend, cipher, Some(name(SENTINEL))).await;
        let mut checkpoint = stored::first_log_checkpoint(session.head());
        assert_eq!(checkpoint.covers_through, 0);
        checkpoint.operational.owner.opening_agent_id = Some(name(SENTINEL));
        replace_log(&session, &checkpoint.encode(), &[opening(None)]).await;
        drop(session);
        match Session::load(&backend, addr(), &triple(), &deployment(cipher)).await {
            Err(SessionError::Checkpoint(error)) => {
                assert_eq!(
                    error.kind,
                    DecodeErrorKind::BadValue("opening agent ID without checkpoint coverage")
                );
                assert_redacted(&format!("{error:?} {error}"));
            }
            Err(other) => panic!("expected a checkpoint refusal, got {other:?}"),
            Ok(_) => panic!("an initial checkpoint cannot name an opening yet"),
        }
    });
}

fn interrupted_named_creation_discards_the_draft_name(cipher: Cipher) {
    block_on(async {
        for completed_mutations in [4, 5] {
            let backend = MemoryBackend::default();
            // These cuts land after the named Creating head, just before or after WriterOpened.
            backend.crash_after(Some(completed_mutations));
            assert!(matches!(
                Session::create_with_opening_agent_id(
                    &backend,
                    addr(),
                    triple(),
                    &deployment(cipher),
                    false,
                    Some(name(SENTINEL)),
                )
                .await,
                Err(SessionError::Backend(_))
            ));
            let (bytes, version) = backend.read_head(&addr()).await.unwrap().unwrap();
            let (head, key) = head::open(&bytes, &deployment(cipher)).unwrap();
            assert!(head.names(OPENING_AGENT_ID_FEATURE));
            assert_eq!(version, 2);
            let Residence::Creating(log) = head.residence else {
                panic!("the draft must still be creating");
            };
            let bytes = read_bytes(&backend, &log).await;
            let read = log::read(
                &bytes,
                &key.frame_key(),
                &log_bind(&head.session_id, &log),
                0,
                chain_base,
            )
            .unwrap();
            if completed_mutations == 4 {
                assert!(read.records.is_empty());
            } else {
                assert!(
                    matches!(read.records.as_slice(), [(1, Record::WriterOpened(opened))] if opened.opening_agent_id == Some(name(SENTINEL)))
                );
            }

            backend.crash_after(None);
            let session = Session::load(&backend, addr(), &triple(), &deployment(cipher))
                .await
                .unwrap();
            assert!(matches!(session.head().residence, Residence::Local(())));
            assert!(!session.head().names(OPENING_AGENT_ID_FEATURE));
            assert_eq!(session.open_log().0, log);
            assert!(session.operations.owner.opening_agent_id.is_none());
            assert!(
                matches!(session.open_log_records().await.unwrap().as_slice(), [(1, Record::WriterOpened(opened))] if opened.opening_agent_id.is_none())
            );
        }
    });
}

fn opening_is_not_written_when_the_floor_cannot_be_raised(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        // A directory in place of the floor file cannot be read as a feature list.
        let floor = root.0.join(FEATURE_FLOOR_FILENAME);
        std::fs::create_dir_all(&floor).unwrap();
        let store = LocalBackend::for_state_root(root.0.join("store"), &root.0);
        assert!(matches!(
            Session::create_with_opening_agent_id(
                &store,
                addr(),
                triple(),
                &deployment(cipher),
                false,
                Some(name(SENTINEL)),
            )
            .await,
            Err(SessionError::Backend(_))
        ));
        let (bytes, version) = store.read_head(&addr()).await.unwrap().unwrap();
        let (head, key) = head::open(&bytes, &deployment(cipher)).unwrap();
        assert_eq!(version, 1);
        assert!(!head.names(OPENING_AGENT_ID_FEATURE));
        let Residence::Creating(log) = head.residence else {
            panic!("a refused floor leaves the draft head uncommitted");
        };
        let bytes = read_bytes(&store, &log).await;
        let read = log::read(
            &bytes,
            &key.frame_key(),
            &log_bind(&head.session_id, &log),
            0,
            chain_base,
        )
        .unwrap();
        assert_eq!(read.checkpoint, EMPTY_CHECKPOINT);
        assert!(read.records.is_empty());
    });
}

fn repair_keeps_the_intact_opening(cipher: Cipher) {
    block_on(async {
        for id in [None, Some(name(SENTINEL))] {
            let backend = MemoryBackend::default();
            let mut session = create(&backend, cipher, id.clone()).await;
            let (log, durable_end) = session.open_log();
            session.append(&[event("tear here")], false).await.unwrap();
            session
                .append(&[event("kept after damage")], false)
                .await
                .unwrap();
            let mut bytes = read_bytes(&backend, &log).await;
            bytes[durable_end as usize + 8] ^= 0x40;
            backend.set_log(&addr(), &log, bytes);
            drop(session);

            let repaired = Session::recover(&backend, addr(), &triple(), &deployment(cipher), 1000)
                .await
                .unwrap();
            assert!(matches!(repaired, Recovery::Recovered(_)));
            let loaded = Session::load(&backend, addr(), &triple(), &deployment(cipher))
                .await
                .unwrap();
            assert_eq!(loaded.operations.owner.opening_agent_id, id);
            assert_eq!(loaded.head().names(OPENING_AGENT_ID_FEATURE), id.is_some());
        }
    });
}

fn repair_refuses_a_damaged_committed_named_opening_without_writes(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let session = create(&backend, cipher, Some(name(SENTINEL))).await;
        let (log, bound) = session.open_log();
        let mut damaged = read_bytes(&backend, &log).await;
        let opening_offset = log::first_frame_len(&damaged).unwrap() as usize;
        assert!(opening_offset < bound as usize);
        damaged[opening_offset + 8] ^= 0x40;
        backend.set_log(&addr(), &log, damaged.clone());
        drop(session);
        let head = backend.read_head(&addr()).await.unwrap();
        let logs = backend.log_names(&addr());
        let objects = backend.object_names(&addr());

        let repaired =
            Session::recover(&backend, addr(), &triple(), &deployment(cipher), 1000).await;
        assert!(
            matches!(repaired, Err(SessionError::Corrupt { at, durable_bound })
            if at == opening_offset as u64 && durable_bound == bound)
        );
        assert_redacted(&format!("{repaired:?}"));
        assert_eq!(backend.read_head(&addr()).await.unwrap(), head);
        assert_eq!(backend.log_names(&addr()), logs);
        assert_eq!(backend.object_names(&addr()), objects);
        assert_eq!(read_bytes(&backend, &log).await, damaged);
    });
}
