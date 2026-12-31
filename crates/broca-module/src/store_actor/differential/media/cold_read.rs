use std::time::Instant;

use broca_protocol::caller::RunFinishReason;
use broca_protocol::content::{ContentBlock, MediaKind, MediaRef, Message, Role};
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{LocalBackend, SessionAddr, SessionBackend};
use broca_session_store::record::{Input, Placement, Record, RunEnd, RunStart, Steer};
use broca_session_store::session::{Carry, NewInputMedia, Recovery, Session};

use super::*;
use crate::store_reads::media_timing::{self, Phase};

const CIPHER: Cipher = Cipher::XChaCha20Poly1305;
const PIECE: usize = 1024 * 1024;

pub(super) fn start() -> Record {
    Record::RunStart(Box::new(RunStart {
        imported_ids: None,
        render_identity: None,
        model_follow: None,
        refuse_spend_limit: None,
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
        run_id: "seed".into(),
        model: broca_session_store::synthetic::model(),
        setup: Vec::new(),
        renderer_version: 1,
        submission_id: None,
        send_id: None,
        request_identity_digest: None,
        ts_ms: None,
        written_at_ms: None,
        session_class: None,
        retention_secs: None,
        title: None,
        context_limit: None,
        service_tier: None,
        route_decision_id: None,
        compaction_plan_version: None,
        auth_selection: None,
        run_choices: None,
        origin: None,
        principal: None,
        scope: None,
        hooks: None,
        keep_warm: None,
        on_restart: None,
        seeded: Some(true),
        refusal_schedule: None,
    }))
}

pub(in super::super) fn input(ordinal: u64, content: Vec<ContentBlock>) -> [Record; 2] {
    let input = Record::Input(Input {
        media: Vec::new(),
        run_id: "seed".into(),
        placement: Placement::Imported,
        message: Message::new(
            if ordinal.is_multiple_of(2) {
                Role::Assistant
            } else {
                Role::User
            },
            content,
        )
        .into(),
        written_at_ms: None,
        submission_id: None,
        notice: None,
        tags_v1: None,
        receipt_seq: None,
        pruned: Vec::new(),
    });
    let facts = broca_session_store::placement::entry_facts(
        &input,
        ordinal,
        format!("msg-{ordinal}"),
        None,
        ordinal * 2,
        false,
    );
    [input, Record::EntryFacts(facts.into())]
}

fn request_params(digest: &str, offset: usize, length: usize) -> Value {
    json!({"sha256": digest, "offset": offset, "length": length})
}

fn media_part(sha256: String, size: usize, mime: &str) -> ContentBlock {
    ContentBlock::Media(MediaRef {
        kind: MediaKind::Document,
        mime: mime.into(),
        byte_size: size as u64,
        sha256,
        width: None,
        height: None,
    })
}

async fn fixture(messages: u64) -> (Side, Session<LocalBackend>, [String; 2], u64) {
    let store = side(Vec::new(), CIPHER).await;
    let runtime = store.registry.store_runtime().unwrap();
    let mut session = Session::create(
        runtime.backend(StorageClass::Ordinary),
        SessionAddr(broca_core::session_addr(&store.key)),
        crate::store_open::triple(&store.key),
        runtime.deployment(),
        false,
    )
    .await
    .unwrap();
    let payloads = [vec![0x31; 3 * PIECE], vec![0x72; 3 * PIECE]];
    let digests = payloads.each_ref().map(|bytes| digest(bytes));
    session.append(&[start()], false).await.unwrap();
    let mut state = 1u64;
    let mut batch = Vec::new();
    for ordinal in 1..=messages {
        let text: String = (0..420)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                char::from(b'A' + (state % 26) as u8)
            })
            .collect();
        let mut content = vec![ContentBlock::Text { text: text.into() }];
        if ordinal == 1 || ordinal == messages - 1 {
            if !batch.is_empty() {
                session.append(&batch, false).await.unwrap();
                batch.clear();
            }
            let i = usize::from(ordinal != 1);
            let bytes = payloads[i].clone();
            content.push(media_part(
                digests[i].clone(),
                bytes.len(),
                "application/pdf",
            ));
            session
                .append_input_media(
                    &input(ordinal, content),
                    vec![NewInputMedia {
                        record: 0,
                        message: 0,
                        block: 1,
                        part: None,
                        bytes,
                    }],
                    false,
                )
                .await
                .unwrap();
        } else {
            batch.extend(input(ordinal, content));
            if batch.len() >= 2048 {
                session.append(&batch, false).await.unwrap();
                batch.clear();
            }
        }
    }
    batch.push(Record::RunEnd(RunEnd {
        run_id: "seed".into(),
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: None,
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    }));
    session.append(&batch, true).await.unwrap();
    let sealed = session
        .seal_at_entry(messages, &Carry::default(), 10_000)
        .await
        .unwrap()
        .unwrap();
    (store, session, digests, sealed.transcript_bytes)
}

async fn probe(registry: &LineageRegistry, key: &BindIdentity, name: &str, params: Value) -> Value {
    media_timing::with_media_timing(true, async {
        let started = Instant::now();
        {
            let _timing = Phase::Authorize.start();
            let reader = BindPrincipal::Reserved { module_id: "occipital".into() };
            registry.authorize_session(key, Some(&reader)).await.unwrap();
        }
        {
            let _timing = Phase::Migration.start();
            registry.check_migration(key, false).await.unwrap();
        }
        let reply = registry.media_read(key, params).await.unwrap();
        let t = media_timing::current().unwrap();
        let total = started.elapsed().as_micros();
        eprintln!(
            "{name}: {total} us (auth {} move {} expiry {} view {} actor {} lookup {} object_io {} verify {} reply {})",
            t.authorize_us, t.migration_us, t.expiry_us, t.view_us, t.actor_us, t.lookup_us,
            t.object_io_us, t.object_verify_us, t.reply_us,
        );
        reply
    }).await
}

/// Runs the production handler over encrypted disk state with a cold process cache, not a
/// simulated lookup. The deterministic attachment payloads contain no image content.
#[ignore = "writes a 529,000-message chat for manual cold-read timing"]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn measure_cold_session_media_read() {
    let messages = std::env::var("BROCA_MEDIA_READ_MEASUREMENT_MESSAGES")
        .map_or(529_000, |value| value.parse::<u64>().unwrap());
    let (store, mut writer, [a, b], sealed_bytes) = fixture(messages).await;
    eprintln!("messages={messages} sealed_transcript_bytes={sealed_bytes}");
    let read = registry_at(&store.dir, Vec::new(), CIPHER).await;
    for (name, offset, length) in [
        ("first zero-length probe", 0, 0),
        ("repeat probe", 0, 0),
        ("first piece", 0, PIECE),
        ("repeat piece", 0, PIECE),
        ("fresh range", PIECE, PIECE),
    ] {
        let reply = probe(&read, &store.key, name, request_params(&a, offset, length)).await;
        assert_eq!(reply["size"], 3 * PIECE);
        if length == 0 {
            assert!(reply.get("data").is_none());
        } else {
            assert_eq!(reply["data"], base64(&vec![0x31; length]));
        }
    }
    assert!(read.open_handle(&store.key).is_none());
    let memory = read.memory_report().await.media_indices.unwrap();
    eprintln!(
        "cold index cache: {} entries, {} bytes, {:?} builds",
        memory.entries, memory.estimated_bytes, memory.loads
    );
    let concurrent = Arc::new(registry_at(&store.dir, Vec::new(), CIPHER).await);
    let start = Arc::new(tokio::sync::Barrier::new(2));
    let launch = |name: &'static str, digest: String| {
        let concurrent = Arc::clone(&concurrent);
        let start = Arc::clone(&start);
        let key = store.key.clone();
        tokio::spawn(async move {
            start.wait().await;
            probe(&concurrent, &key, name, request_params(&digest, 0, 0)).await
        })
    };
    let first = launch("concurrent zero probe 1", a);
    let second = launch("concurrent zero probe 2", b.clone());
    let (first, second) = tokio::join!(first, second);
    assert_eq!(first.unwrap()["size"], 3 * PIECE);
    assert_eq!(second.unwrap()["size"], 3 * PIECE);
    assert!(concurrent.open_handle(&store.key).is_none());
    let memory = concurrent.memory_report().await.media_indices.unwrap();
    eprintln!(
        "concurrent index cache: {} entries, {} bytes, {:?} builds",
        memory.entries, memory.estimated_bytes, memory.loads
    );

    let mut batch = Vec::new();
    for ordinal in messages + 1..=messages + 1_000 {
        batch.extend(input(
            ordinal,
            vec![ContentBlock::Text {
                text: "appended text".into(),
            }],
        ));
    }
    writer.append(&batch, true).await.unwrap();
    let reply = probe(
        &read,
        &store.key,
        "first zero probe after 1,000 appended messages",
        request_params(&b, 0, 0),
    )
    .await;
    assert_eq!(reply["size"], 3 * PIECE);
    let memory = read.memory_report().await.media_indices.unwrap();
    let runtime = read.store_runtime().unwrap();
    eprintln!(
        "grown index cache: {} entries, {} bytes, {} full builds",
        memory.entries,
        memory.estimated_bytes,
        runtime.settled_runs().media_indices.full_builds()
    );
    writer.close().await.unwrap();
}

#[tokio::test]
async fn media_read_extends_a_session_index_after_appends() {
    let (store, mut writer, [a, b], _) = fixture(12).await;
    let read = registry_at(&store.dir, Vec::new(), CIPHER).await;
    let reply = probe(
        &read,
        &store.key,
        "initial zero probe",
        request_params(&a, 0, 0),
    )
    .await;
    assert!(reply.get("data").is_none());
    let runtime = read.store_runtime().unwrap();
    let cache = &runtime.settled_runs().media_indices;
    assert_eq!(cache.full_builds(), 1);

    let payload = b"captured only by the appended record";
    let c = digest(payload);
    let refused = read
        .media_read(&store.key, request_params(&c, 0, 0))
        .await
        .unwrap_err();
    assert!(matches!(refused, crate::serve::ServeError::Upload(error)
        if error == broca_core::media_uploads::UploadError::new("unknown_media", &c)));
    let old_position = writer.position();
    writer
        .append_input_media(
            &input(
                13,
                vec![media_part(c.clone(), payload.len(), "application/pdf")],
            ),
            vec![NewInputMedia {
                record: 0,
                message: 0,
                block: 0,
                part: None,
                bytes: payload.to_vec(),
            }],
            true,
        )
        .await
        .unwrap();
    let repeated = vec![0x72; 3 * PIECE];
    writer
        .append_input_media(
            &input(
                14,
                vec![media_part(b.clone(), repeated.len(), "application/other")],
            ),
            vec![NewInputMedia {
                record: 0,
                message: 0,
                block: 0,
                part: None,
                bytes: repeated,
            }],
            true,
        )
        .await
        .unwrap();
    let (old, new) = tokio::join!(
        read.media_read(&store.key, request_params(&b, 0, PIECE)),
        read.media_read(&store.key, request_params(&c, 0, payload.len())),
    );
    // Both are found in the open log without the index. The type in the reply may be the newer
    // record's: only a scan of the sealed history could tell that an older record names the same
    // bytes with another type. Either reference names exactly these bytes, and a reader shows an
    // attachment by the reference in its message, not by the one in this reply.
    let old = old.unwrap();
    assert_eq!(old["size"], 3 * PIECE);
    assert_eq!(old["data"], base64(&vec![0x72; PIECE]));
    assert_eq!(new.unwrap()["data"], base64(payload));
    assert_eq!(cache.memory().loads, Some(1));
    // Only the index can answer for a digest no record names.
    let unknown = [digest(b"never stored"), digest(b"never stored either")];
    let (first, second) = tokio::join!(
        read.media_read(&store.key, request_params(&unknown[0], 0, 0)),
        read.media_read(&store.key, request_params(&unknown[1], 0, 0)),
    );
    for (refused, digest) in [(first, &unknown[0]), (second, &unknown[1])] {
        assert!(
            matches!(refused.unwrap_err(), crate::serve::ServeError::Upload(error)
            if error == broca_core::media_uploads::UploadError::new("unknown_media", digest))
        );
    }
    assert_eq!(
        cache.memory().loads,
        Some(2),
        "two probes of the same growth share one extension"
    );
    assert_eq!(
        cache.full_builds(),
        1,
        "growing the log must not scan sealed history again"
    );
    assert_eq!(
        cache.memory().entries,
        1,
        "keep only the newest completed index for a session"
    );
    let cached = (
        broca_core::session_addr(&store.key),
        writer.head().incarnation.0,
        writer.head().history_version,
        c.clone(),
    );
    assert!(runtime
        .settled_runs()
        .medium(&cached, writer.position())
        .is_some());
    assert!(
        runtime
            .settled_runs()
            .medium(&cached, old_position)
            .is_none(),
        "a snapshot cannot use a later capture's verified bytes"
    );
    writer.discard().await.unwrap();
    let refused = read
        .media_read(&store.key, request_params(&c, 0, 0))
        .await
        .unwrap_err();
    assert!(matches!(refused, crate::serve::ServeError::Upload(error)
        if error == broca_core::media_uploads::UploadError::new("unknown_media", &c)));
}

#[tokio::test]
async fn media_read_keeps_the_index_after_a_seal_and_close() {
    let (store, mut writer, [old_digest, _], _) = fixture(12).await;
    let read = registry_at(&store.dir, Vec::new(), CIPHER).await;
    let runtime = read.store_runtime().unwrap();
    let cache = &runtime.settled_runs().media_indices;
    let params = request_params(&old_digest, 0, 0);
    let before = read.media_read(&store.key, params.clone()).await.unwrap();
    assert_eq!(cache.full_builds(), 1);
    let bytes_before = cache.memory().estimated_bytes;
    let addr = broca_core::session_addr(&store.key);
    let old_position = writer.position();
    assert!(runtime.views().kept(&addr, old_position, "test").is_some());

    let payload = b"first captured in the sealed suffix";
    let new_digest = digest(payload);
    writer
        .append_input_media(
            &input(
                13,
                vec![media_part(
                    new_digest.clone(),
                    payload.len(),
                    "application/pdf",
                )],
            ),
            vec![NewInputMedia {
                record: 0,
                message: 0,
                block: 0,
                part: None,
                bytes: payload.to_vec(),
            }],
            false,
        )
        .await
        .unwrap();
    let steered = b"first captured in the sealed ledger";
    let steered_digest = digest(steered);
    writer
        .append_input_media(
            &[Record::Steer(Steer {
                input: vec![Message::new(
                    Role::User,
                    vec![media_part(
                        steered_digest.clone(),
                        steered.len(),
                        "application/pdf",
                    )],
                )],
                written_at_ms: None,
                tags_v1: None,
                receipt: None,
                media: Vec::new(),
                message_marks: None,
                named_speaker: None,
                kept_notice: None,
            })],
            vec![NewInputMedia {
                record: 0,
                message: 0,
                block: 0,
                part: None,
                bytes: steered.to_vec(),
            }],
            false,
        )
        .await
        .unwrap();
    writer.append(&input(14, Vec::new()), true).await.unwrap();
    writer
        .seal_at_entry(14, &Carry::default(), 11_000)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(writer.position().log, old_position.log);
    writer.close().await.unwrap();

    assert_eq!(read.media_read(&store.key, params).await.unwrap(), before);
    assert!(runtime.views().kept(&addr, old_position, "test").is_none());
    for (digest, bytes) in [
        (&new_digest, payload.as_slice()),
        (&steered_digest, steered.as_slice()),
    ] {
        let new = read
            .media_read(&store.key, request_params(digest, 0, bytes.len()))
            .await
            .unwrap();
        assert_eq!(new["data"], base64(bytes));
    }
    assert_eq!(cache.full_builds(), 1, "a seal must not rebuild the index");
    assert_eq!(cache.memory().entries, 1);
    eprintln!(
        "media index estimated bytes: {bytes_before} with two digests, {} with four",
        cache.memory().estimated_bytes
    );
}

#[tokio::test]
async fn media_read_keeps_the_index_after_the_writer_reopens() {
    let (store, writer, [old_digest, _], _) = fixture(12).await;
    let read = registry_at(&store.dir, Vec::new(), CIPHER).await;
    let runtime = read.store_runtime().unwrap();
    let cache = &runtime.settled_runs().media_indices;
    let params = request_params(&old_digest, 0, 0);
    let before = read.media_read(&store.key, params.clone()).await.unwrap();
    assert_eq!(cache.full_builds(), 1);

    let previous = writer.position();
    writer.close().await.unwrap();
    // The actor opens its writer this way and writes a new generation to the head.
    let reopened = Session::load(
        runtime.backend(StorageClass::Ordinary),
        SessionAddr(broca_core::session_addr(&store.key)),
        &crate::store_open::triple(&store.key),
        runtime.deployment(),
    )
    .await
    .unwrap();
    assert_eq!(reopened.position().log, previous.log);
    assert!(reopened.position().version > previous.version);
    reopened.close().await.unwrap();

    assert_eq!(read.media_read(&store.key, params).await.unwrap(), before);
    assert_eq!(
        cache.full_builds(),
        1,
        "reopening a writer is not a rewrite"
    );
}

#[tokio::test]
async fn media_read_rebuilds_after_recovery_without_a_history_version_change() {
    let (store, writer, [old_digest, _], _) = fixture(12).await;
    let read = registry_at(&store.dir, Vec::new(), CIPHER).await;
    let runtime = read.store_runtime().unwrap();
    let cache = &runtime.settled_runs().media_indices;
    let params = request_params(&old_digest, 0, 0);
    let before = read.media_read(&store.key, params.clone()).await.unwrap();
    assert_eq!(cache.full_builds(), 1);

    let addr = SessionAddr(broca_core::session_addr(&store.key));
    let log = writer.position().log;
    let history_version = writer.head().history_version;
    drop(writer);
    // The seal kept a copy of the checkpoint. Recovery can replace the damaged log without
    // losing transcript records, so the history version alone cannot detect this change.
    let path = StorageClass::Ordinary
        .store_root(&store.dir)
        .join("logs")
        .join(&addr.0)
        .join(broca_session_store::codec::hex(&log.0));
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[60] ^= 0x40;
    std::fs::write(path, bytes).unwrap();
    let recovered = Session::recover(
        runtime.backend(StorageClass::Ordinary),
        addr,
        &crate::store_open::triple(&store.key),
        runtime.deployment(),
        11_000,
    )
    .await
    .unwrap();
    assert!(matches!(recovered, Recovery::Recovered(cut) if cut.history_version.is_none()));
    assert_eq!(read.media_read(&store.key, params).await.unwrap(), before);
    let view = runtime.current_view(&store.key).await.unwrap().unwrap();
    assert_eq!(view.head().history_version, history_version);
    assert_eq!(cache.full_builds(), 2);
}

#[tokio::test]
async fn media_read_rebuilds_after_the_backup_restore_fence() {
    let (store, writer, [old_digest, _], _) = fixture(12).await;
    writer.close().await.unwrap();
    let read = registry_at(&store.dir, Vec::new(), CIPHER).await;
    let runtime = read.store_runtime().unwrap();
    let cache = &runtime.settled_runs().media_indices;
    let params = request_params(&old_digest, 0, 0);
    let before = read.media_read(&store.key, params.clone()).await.unwrap();
    assert_eq!(cache.full_builds(), 1);

    let leases = FileLeaseStore::new(store.dir.join("leases"));
    let fence = read.fence_for_restore(&store.key, &leases).await.unwrap();
    drop(fence);

    // Neither the exact-position index nor the verified bytes should answer for a snapshot
    // that a restore may have replaced in place.
    assert_eq!(cache.memory().entries, 0);
    assert_eq!(read.media_read(&store.key, params).await.unwrap(), before);
    assert_eq!(cache.full_builds(), 2);
}

#[tokio::test]
async fn media_read_started_before_restore_cannot_publish_an_old_index() {
    restored_media_after_paused_read(crate::store_reads::media_read_pause::Phase::BeforeLookup)
        .await;
}

#[tokio::test]
async fn media_read_verified_before_restore_cannot_publish_old_bytes() {
    restored_media_after_paused_read(crate::store_reads::media_read_pause::Phase::BeforeKeep).await;
}

async fn restored_media_after_paused_read(phase: crate::store_reads::media_read_pause::Phase) {
    use crate::store_reads::media_read_pause::PAUSE;
    use tokio::sync::Notify;

    let (store, mut writer, [old_digest, _], _) = fixture(12).await;
    let runtime = store.registry.store_runtime().unwrap();
    let cache = &runtime.settled_runs().media_indices;
    let backend = runtime.backend(StorageClass::Ordinary);
    let addr = writer.address().clone();
    let (earlier_head, _) = backend.read_stored_head(&addr).unwrap().unwrap();
    let earlier_log_bytes = writer.position().len;
    let earlier_log = writer.position().log;
    let incarnation = writer.head().incarnation.0;
    let history_version = writer.head().history_version;

    let payload = b"attachment captured in the history the restore rolls back";
    let late_digest = digest(payload);
    writer
        .append_input_media(
            &input(
                13,
                vec![media_part(
                    late_digest.clone(),
                    payload.len(),
                    "application/pdf",
                )],
            ),
            vec![NewInputMedia {
                record: 0,
                message: 0,
                block: 0,
                part: None,
                bytes: payload.to_vec(),
            }],
            true,
        )
        .await
        .unwrap();
    writer.seal(None, 11_000).await.unwrap();
    writer.close().await.unwrap();
    let later_position = Session::stored_position(&backend, &addr, runtime.deployment())
        .await
        .unwrap()
        .unwrap();

    let live = &store.registry;
    let reached = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let late_params = request_params(&late_digest, 0, payload.len());
    let mut pending = std::pin::pin!(PAUSE.scope(
        (phase, Arc::clone(&reached), Arc::clone(&resume)),
        live.media_read(&store.key, late_params.clone()),
    ));
    tokio::select! {
        _ = reached.notified() => {},
        result = pending.as_mut() => panic!("the media read did not pause: {result:?}"),
    }

    let leases = FileLeaseStore::new(store.dir.join("leases"));
    let fence = live.fence_for_restore(&store.key, &leases).await.unwrap();
    // Restore the earlier head and cut its log to the prefix it is restoring. The later
    // snapshot still holds the record and can finish reading the verified object.
    let version = backend
        .write_head(
            &addr,
            &earlier_head,
            Some(later_position.version),
            later_position.version + 1,
        )
        .await
        .unwrap();
    let end = backend.log_end(&addr, &earlier_log).await.unwrap();
    backend
        .truncate_log(&addr, &earlier_log, earlier_log_bytes, end, version)
        .await
        .unwrap();
    drop(fence);
    resume.notify_one();
    assert_eq!(pending.await.unwrap()["data"], base64(payload));

    let kept = (addr.0, incarnation, history_version, late_digest);
    assert_eq!(
        cache.memory().entries,
        0,
        "a pre-restore read published its index"
    );
    assert!(
        runtime
            .settled_runs()
            .medium(&kept, later_position)
            .is_none(),
        "a pre-restore read published verified bytes"
    );

    let cold = registry_at(&store.dir, Vec::new(), CIPHER).await;
    let restored = runtime.current_view(&store.key).await.unwrap().unwrap();
    assert_eq!(restored.head().incarnation.0, incarnation);
    assert_eq!(restored.head().history_version, history_version);
    let params = request_params(&old_digest, 0, 0);
    assert_eq!(
        live.media_read(&store.key, params.clone()).await.unwrap(),
        cold.media_read(&store.key, params).await.unwrap()
    );
    for read in [live, &cold] {
        let refused = read
            .media_read(&store.key, late_params.clone())
            .await
            .unwrap_err();
        assert!(matches!(refused, crate::serve::ServeError::Upload(error)
            if error == broca_core::media_uploads::UploadError::new("unknown_media", &kept.3)));
    }
}

/// What changes a session while a scan of its records is under way.
#[derive(Clone, Copy, Debug, PartialEq)]
enum During {
    Seal,
    /// The files are gone and the read's generation not yet ended, as between a deletion's steps.
    Delete,
    DeleteAndForget,
}

/// Later requests of a session don't wait for a picture read that scans its history, so a seal or
/// a deletion can overtake it. A sealed session still serves the picture; a deleted one answers
/// as it does to a read that starts after the deletion.
#[tokio::test]
async fn a_scan_overtaken_by_a_seal_or_a_deletion_ends_in_a_clean_answer() {
    for during in [During::Seal, During::Delete, During::DeleteAndForget] {
        let (store, mut writer, [sealed, _], _) = fixture(12).await;
        let read = registry_at(&store.dir, Vec::new(), CIPHER).await;
        let runtime = read.store_runtime().unwrap();
        let cache = &runtime.settled_runs().media_indices;
        let params = request_params(&sealed, 0, PIECE);
        let mut pending = std::pin::pin!(read.media_read(&store.key, params.clone()));
        // The scan waits once before each block it reads.
        while cache.full_builds() == 0 {
            assert!(futures::poll!(pending.as_mut()).is_pending(), "{during:?}");
            tokio::task::yield_now().await;
        }
        let addr = writer.address().clone();
        if during == During::Seal {
            writer.append(&input(13, Vec::new()), true).await.unwrap();
            writer
                .seal_at_entry(13, &Carry::default(), 11_000)
                .await
                .unwrap()
                .unwrap();
            writer.close().await.unwrap();
            let reply = pending.await.unwrap();
            assert_eq!(reply["data"], base64(&vec![0x31; PIECE]));
            continue;
        }
        let version = writer.position().version;
        drop(writer);
        runtime
            .backend(StorageClass::Ordinary)
            .delete_session(&addr, version)
            .await
            .unwrap();
        if during == During::DeleteAndForget {
            runtime
                .settled_runs()
                .forget_media(&addr.0, crate::store_status::ForgetMediaReason::Retention);
        }
        let overtaken = pending.await.unwrap_err();
        let afterwards = read.media_read(&store.key, params).await.unwrap_err();
        assert_eq!(format!("{overtaken:?}"), format!("{afterwards:?}"));
        assert!(matches!(overtaken, crate::serve::ServeError::Upload(_)));
    }
}
