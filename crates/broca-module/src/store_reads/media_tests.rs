//! Where `session.media_read` finds a stored picture: in the open log's records in memory, then
//! in the media index saved with the session, and only then by a scan of every record. Reads are
//! counted at the backend, never timed.

use std::sync::Arc;

use broca_protocol::ids::{MessageId, ToolCallId};
use broca_session_store::backend::MemoryBackend;
use broca_session_store::codec::Digest;
use broca_session_store::record::{
    Assistant, BatchEnd, BatchStart, CallOutcome, Placement, QueuedSend, Record, RecoveryCut,
    ToolOutcome, ToolReply,
};
use broca_session_store::session::{NewInputMedia, NewMedia, Session, SessionView};
use serde_json::json;
use tokio::sync::Notify;

use super::media_read_pause::{Phase, PAUSE};
use super::media_timing::{self, MediaIndexOutcome};
use super::*;
use crate::store_media::tests::{
    addr, attempt, bytes, damage, deployment, end, facts, input, photo, reference, resend, said,
    start, steer, step_end, step_start, triple, Store,
};
use crate::store_status::ForgetMediaReason;

type View = SessionView<&'static MemoryBackend>;

async fn view(backend: &'static MemoryBackend) -> View {
    Session::view(backend, addr(), &triple(), &deployment())
        .await
        .unwrap()
}

/// Reads picture `n` of `session` as a read delegated to storage does.
async fn read(
    session: &Session<&'static MemoryBackend>,
    settled: &SettledRuns,
    n: u32,
) -> Option<StoredMedia> {
    let generation = settled.media_generation(&addr().0);
    let kept = Some((settled, &*addr().0));
    stored_media(session, None, &reference(n).sha256, kept, true, &generation)
        .await
        .unwrap()
}

fn assert_picture(found: Option<StoredMedia>, n: u32) {
    let found = found.unwrap_or_else(|| panic!("picture {n} is not found"));
    assert_eq!(found.reference, reference(n));
    assert_eq!(*found.bytes.unwrap().unwrap(), bytes(n), "picture {n}");
}

/// The objects fetched since the trace began, as how many saved indexes, how many pictures and
/// the names of all others (segments and their directories).
fn fetched(backend: &MemoryBackend) -> (usize, usize, Vec<String>) {
    let mut names: Vec<_> = backend
        .take_object_read_trace()
        .into_iter()
        .map(|read| read.name)
        .collect();
    let mut taken = |matching: fn(&str) -> bool| {
        let before = names.len();
        names.retain(|name| !matching(name));
        before - names.len()
    };
    let saved = taken(|name| name.ends_with("/mi"));
    let pictures = taken(|name| name.contains("-media-"));
    (saved, pictures, names)
}

/// Appends a run in text and seals every message before it. A seal alone keeps the messages of
/// the window in the new open log, and with them their pictures.
async fn seal_behind(store: &mut Store, run: &str) {
    // The run's input message follows its start.
    let input = store.session.next_seq() + 1;
    store.run(run, said("no picture"), None).await;
    store.session.seal(Some(input), 1_000).await.unwrap();
    store.index.absorb(&mut store.session, &store.parts);
}

/// A session with pictures `0..sealed`, each in a segment of its own.
async fn sealed_pictures(sealed: u32) -> Store {
    let mut store = Store::new().await;
    for n in 0..sealed {
        store.run(&format!("r{n}"), photo("look", n), Some(n)).await;
        seal_behind(&mut store, &format!("after-{n}")).await;
    }
    assert_eq!(store.index_objects().len(), sealed as usize);
    store
}

fn blocks(n: u32) -> Vec<NewInputMedia> {
    vec![NewInputMedia {
        record: 0,
        message: 0,
        block: 1,
        part: None,
        bytes: bytes(n),
    }]
}

fn queued(n: u32) -> Record {
    Record::QueuedSend(QueuedSend {
        wait_for_account: None,
        replaces_send_id: None,
        refuse_spend_limit: None,
        named_speaker: None,
        kept_notice: None,
        media: Vec::new(),
        submission_id: format!("queued-{n}"),
        send_id: None,
        input: vec![photo("later", n)],
        setup: Vec::new(),
        written_at_ms: None,
        ts_ms: None,
        request: None,
        receipt: None,
        delivery: None,
        message_marks: None,
    })
}

/// Appends `record`, whose first message holds picture `n`, and gives the index what it handed
/// over.
async fn append_picture(store: &mut Store, record: Record, n: u32) {
    store
        .session
        .append_input_media(&[record], blocks(n), true)
        .await
        .unwrap();
    store.index.absorb(&mut store.session, &store.parts);
}

/// Starts run `run` with an input in text only.
async fn begin(store: &mut Store, run: &str) {
    let ordinal = store.session.conversation.placed + 1;
    let mid = store.session.message_id(2);
    let records = vec![
        start(run, vec![store.config.clone()]),
        input(run, Placement::RunInput, None, said("go")),
        facts(ordinal, mid),
    ];
    store.append(records, true).await;
}

/// A run whose one tool call returns picture `n`.
pub(crate) async fn tool_run(store: &mut Store, run: &str, n: u32) {
    begin(store, run).await;
    tool_step(store, run, n).await;
    store.step(run, 2).await;
    store.append(vec![end(run)], true).await;
}

/// The first step of `run`, whose one tool call returns picture `n`.
async fn tool_step(store: &mut Store, run: &str, n: u32) {
    store.append(vec![step_start(run, 1)], true).await;
    store.append(vec![attempt(run, 1)], true).await;
    let ordinal = store.session.conversation.placed + 1;
    let mid = store.session.message_id(2);
    let call = format!("call-{run}");
    let message = json!({
        "role": "assistant",
        "content": [{"type": "tool_call", "tool_call_id": call, "tool_name": "photo", "input": {}}],
    });
    let called = Record::Assistant(Assistant {
        run_id: run.into(),
        step_id: 1,
        provider_message_id: MessageId(format!("m-{run}")),
        message: Arc::new(serde_json::from_value(message).unwrap()),
        usage: None,
        written_at_ms: None,
        last_content_at_ms: None,
        budget_finalize: None,
        tags_v1: None,
        pruned: Vec::new(),
        fallback_reasoning: Vec::new(),
    });
    let records = vec![called, step_end(run, 1, 1), facts(ordinal, mid)];
    store.append(records, true).await;
    let batch = Record::BatchStart(BatchStart {
        run_id: run.into(),
        batch_id: "b1".into(),
        step_id: 1,
        planned: vec![ToolCallId(call.clone())],
        mid: None,
        shown_tags: Vec::new(),
    });
    store.append(vec![batch], true).await;
    let result = json!({
        "tool_call_id": call,
        "output": {"kind": "parts", "parts": [
            {"kind": "text", "text": "here"}, {"kind": "media", "media": reference(n)},
        ]},
        "is_error": false,
    });
    let mid = store.session.message_id(2);
    let records = [
        Record::ToolReply(ToolReply {
            run_id: run.into(),
            batch_id: Some("b1".into()),
            result: serde_json::from_value(result).unwrap(),
            finished_at_ms: None,
            tags_v1: None,
            media: Vec::new(),
        }),
        Record::ToolOutcome(ToolOutcome {
            display_fact: None,
            activity_watermark_ms: None,
            yielded_by: None,
            unsent_intent_key: None,
            run_id: run.into(),
            batch_id: "b1".into(),
            tool_call_id: ToolCallId(call),
            outcome: CallOutcome::Completed,
            result_digest: Digest([0; 32]),
            is_error: false,
            reason: None,
            finished_at_ms: None,
            detail: None,
            hooks: None,
            call_key: None,
        }),
        facts(ordinal + 1, mid),
        Record::BatchEnd(BatchEnd {
            run_id: run.into(),
            batch_id: "b1".into(),
        }),
    ];
    let media = vec![NewMedia {
        record: 0,
        part: 1,
        bytes: bytes(n),
    }];
    store
        .session
        .append_media(&records, media, true)
        .await
        .unwrap();
    store.index.absorb(&mut store.session, &store.parts);
}

/// The newest message's picture is found in the open log's records, so neither the open chat,
/// which hands the read to a view at its position, nor the closed one reads anything sealed.
#[tokio::test]
async fn a_picture_in_the_open_log_reads_only_its_own_object() {
    crate::chat_start::at_each_start(a_picture_in_the_open_log_reads_only_its_own_object_at).await;
}

async fn a_picture_in_the_open_log_reads_only_its_own_object_at() {
    let mut store = sealed_pictures(3).await;
    store.run("newest", photo("look", 9), Some(9)).await;
    let backend = store.backend;

    let settled = SettledRuns::default();
    let address = addr().0;
    let context = ReadContext {
        deletion_generation: 0,
        labels: Default::default(),
        token_counts: None,
        parts: &store.parts,
        held: true,
        open: true,
        settled: Some((&settled, &address)),
        heads: None,
        session_name: "s1",
        live_step: None,
        stream_head: None,
        entry_speaks_for: crate::store_entries::EntryAttribution::Known(false),
        class: None,
        store: None,
        cache: None,
    };
    let request = StoreReadRequest::Media {
        sha256: reference(9).sha256,
        generation: settled.media_generation(&address),
    };
    backend.trace_object_reads();
    let outcome = answer_in_memory(&mut store.session, &context, &request, None).await;
    let StoreReadOutcome::Stored { position, .. } = outcome else {
        panic!("a picture's bytes are read from storage");
    };
    let at = Session::view_at(backend, addr(), &triple(), &deployment(), &position)
        .await
        .unwrap();
    media_timing::with_media_timing(true, async {
        assert_picture(read(&at, &settled, 9).await, 9);
        let index = media_timing::current().unwrap().index;
        assert_eq!(index, Some(MediaIndexOutcome::Recent));
    })
    .await;
    assert_eq!(fetched(backend), (0, 1, Vec::new()), "the open chat");

    store.session.close().await.unwrap();
    backend.trace_object_reads();
    let closed = view(backend).await;
    assert_picture(read(&closed, &SettledRuns::default(), 9).await, 9);
    assert_eq!(fetched(backend), (0, 1, Vec::new()), "the closed chat");
}

/// Every record that stores a picture is recognised in the open log: a message, a queued send, a
/// steer and a tool result.
#[tokio::test]
async fn each_way_to_store_a_picture_is_found_in_the_open_log() {
    crate::chat_start::at_each_start(each_way_to_store_a_picture_is_found_in_the_open_log_at).await;
}

async fn each_way_to_store_a_picture_is_found_in_the_open_log_at() {
    let mut store = Store::new().await;
    let mid = store.session.message_id(2);
    let mut sent = blocks(1);
    sent[0].record = 1;
    let records = [
        start("r1", vec![store.config.clone()]),
        input("r1", Placement::RunInput, None, photo("look", 1)),
        facts(1, mid),
    ];
    store
        .session
        .append_input_media(&records, sent, true)
        .await
        .unwrap();
    append_picture(&mut store, queued(2), 2).await;
    append_picture(&mut store, steer(vec![photo("and this", 3)]), 3).await;
    tool_step(&mut store, "r1", 4).await;

    let closed = view(store.backend).await;
    let settled = SettledRuns::default();
    for n in 1..=4 {
        let digest = reference(n).sha256;
        let scanned = closed.named_media(&digest).await.unwrap();
        assert!(scanned.is_some());
        let memory = closed.in_memory();
        assert_eq!(closed.open_log_medium(&digest), scanned, "picture {n}");
        assert!(!memory.refused(), "the lookup touches no storage");
        drop(memory);
        assert_picture(read(&closed, &settled, n).await, n);
    }
    assert_eq!(settled.media_indices.full_builds(), 0);
    // Named, but no record stored its bytes: only a scan may answer with that.
    store
        .append(
            vec![input("r1", Placement::RunInput, None, photo("lost", 5))],
            true,
        )
        .await;
    let closed = view(store.backend).await;
    let digest = reference(5).sha256;
    assert!(closed.named_media(&digest).await.unwrap().is_some());
    assert_eq!(closed.open_log_medium(&digest), None);
}

/// A sealed picture is found in the saved index, which is read once for the session.
#[tokio::test]
async fn a_sealed_picture_reads_the_saved_index_once_and_no_segment() {
    crate::chat_start::at_each_start(a_sealed_picture_reads_the_saved_index_once_and_no_segment_at)
        .await;
}

async fn a_sealed_picture_reads_the_saved_index_once_and_no_segment_at() {
    let mut store = sealed_pictures(3).await;
    tool_run(&mut store, "tool", 7).await;
    seal_behind(&mut store, "after-tool").await;
    let backend = store.backend;
    store.session.close().await.unwrap();

    let settled = SettledRuns::default();
    backend.trace_object_reads();
    let closed = view(backend).await;
    media_timing::with_media_timing(true, async {
        assert_picture(read(&closed, &settled, 0).await, 0);
        let index = media_timing::current().unwrap().index;
        assert_eq!(index, Some(MediaIndexOutcome::Saved));
    })
    .await;
    assert_eq!(fetched(backend), (1, 1, Vec::new()));
    for n in [1, 7] {
        backend.trace_object_reads();
        assert_picture(read(&closed, &settled, n).await, n);
        assert_eq!(fetched(backend), (0, 1, Vec::new()), "picture {n}");
    }

    // Appends don't change what the checkpoint names, so the index stays in use.
    let session = Session::load(backend, addr(), &triple(), &deployment())
        .await
        .unwrap();
    let mut store = Store::over(backend, session).await;
    store.run("later", said("no picture"), None).await;
    let grown = view(backend).await;
    backend.trace_object_reads();
    assert_picture(read(&grown, &settled, 2).await, 2);
    assert_eq!(fetched(backend), (0, 1, Vec::new()));
    assert_eq!(settled.media_indices.memory().entries, 1);
}

#[tokio::test]
async fn twenty_concurrent_first_reads_load_the_saved_index_once() {
    let mut store = Store::new().await;
    for n in 0..20 {
        store.run(&format!("r{n}"), photo("look", n), Some(n)).await;
    }
    seal_behind(&mut store, "after").await;
    let backend = store.backend;
    let closed = view(backend).await;
    let settled = SettledRuns::default();
    let (reached, resume) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    backend.trace_object_reads();
    let reads = futures::future::join_all((0..20).map(|n| read(&closed, &settled, n)));
    let pause = (
        Phase::LoadingSaved,
        Arc::clone(&reached),
        Arc::clone(&resume),
    );
    let mut reads = std::pin::pin!(PAUSE.scope(pause, reads));
    // One poll starts every read: the first holds the load and the others wait for it.
    assert!(futures::poll!(reads.as_mut()).is_pending());
    reached.notified().await;
    assert_eq!(settled.media_indices.memory().hits, Some(19));
    resume.notify_one();
    for (n, found) in reads.await.into_iter().enumerate() {
        assert_picture(found, n as u32);
    }
    assert_eq!(settled.media_indices.saved_loads(), 1);
    assert_eq!(fetched(backend), (1, 20, Vec::new()));
}

/// Without a whole saved index the scan answers as before: the checkpoint names none, or the one
/// it names is damaged or gone.
#[tokio::test]
async fn a_session_without_a_whole_saved_index_is_scanned() {
    let mut store = Store::new().await;
    store.run("r1", photo("look", 1), Some(1)).await;
    store.session.set_media_index_source(Box::new(|| None));
    seal_behind(&mut store, "after").await;
    assert!(store.index_objects().is_empty());
    let settled = SettledRuns::default();
    let closed = view(store.backend).await;
    assert_picture(read(&closed, &settled, 1).await, 1);
    assert_eq!(settled.media_indices.full_builds(), 1);
    assert_eq!(settled.media_indices.saved_loads(), 0);

    let store = sealed_pictures(1).await;
    let backend = store.backend;
    let name = store.index_objects().remove(0);
    let mut object = backend.get_object(&addr(), &name).await.unwrap().unwrap();
    object[0] ^= 1;
    backend.set_object(&addr(), &name, object);
    let closed = view(backend).await;
    let settled = SettledRuns::default();
    assert_picture(read(&closed, &settled, 0).await, 0);
    assert!(read(&closed, &settled, 5).await.is_none());
    assert_eq!(settled.media_indices.full_builds(), 1);
    assert_eq!(settled.media_indices.saved_loads(), 1);

    let version = backend.read_head(&addr()).await.unwrap().unwrap().1;
    backend
        .delete_object(&addr(), &name, version)
        .await
        .unwrap();
    let settled = SettledRuns::default();
    assert_picture(read(&closed, &settled, 0).await, 0);
    assert!(read(&closed, &settled, 5).await.is_none());
    assert_eq!(settled.media_indices.full_builds(), 1);
}

/// Only a scan of every record answers that the session names no such picture.
#[tokio::test]
async fn an_unknown_digest_is_answered_by_a_scan() {
    let mut store = sealed_pictures(2).await;
    store.run("newest", photo("look", 9), Some(9)).await;
    let closed = view(store.backend).await;
    let settled = SettledRuns::default();
    assert!(read(&closed, &settled, 5).await.is_none());
    assert_eq!(settled.media_indices.full_builds(), 1);
}

/// An undone picture isn't served from an index saved before the undo, neither from storage nor
/// from memory, and what the undo kept still is.
#[tokio::test]
async fn an_undone_picture_is_not_served_from_an_older_index() {
    crate::chat_start::at_each_start(an_undone_picture_is_not_served_from_an_older_index_at).await;
}

async fn an_undone_picture_is_not_served_from_an_older_index_at() {
    let mut store = Store::new().await;
    store.run("r1", photo("look", 1), Some(1)).await;
    let undone = store.run("r2", photo("and this", 2), Some(2)).await;
    seal_behind(&mut store, "after").await;
    let backend = store.backend;
    let settled = SettledRuns::default();
    let before = view(backend).await;
    assert_picture(read(&before, &settled, 1).await, 1);
    assert_picture(read(&before, &settled, 2).await, 2);
    assert_eq!(settled.media_indices.saved_loads(), 1);

    let records = vec![
        resend("r3", vec![store.config.clone()]),
        input("r3", Placement::RunInput, None, said("instead")),
        facts(3, "resent".into()),
    ];
    store
        .session
        .revert(&undone, records, None, 2_000)
        .await
        .unwrap();
    store.index.absorb(&mut store.session, &store.parts);
    for sealed_again in [false, true] {
        if sealed_again {
            store.step("r3", 1).await;
            store.append(vec![end("r3")], true).await;
            seal_behind(&mut store, "after-undo").await;
        }
        let after = view(backend).await;
        for settled in [&settled, &SettledRuns::default()] {
            assert_picture(read(&after, settled, 1).await, 1);
            assert!(read(&after, settled, 2).await.is_none());
        }
        let digest = reference(2).sha256;
        assert_eq!(after.named_media(&digest).await.unwrap(), None);
    }
}

/// After a recovery cut, a picture in the records it lost reads as unknown, and the others as a
/// scan finds them. The index saved before the cut, still in memory, is not used again.
#[tokio::test]
async fn after_a_recovery_cut_every_read_agrees_with_the_scan() {
    crate::chat_start::at_each_start(after_a_recovery_cut_every_read_agrees_with_the_scan_at).await;
}

async fn after_a_recovery_cut_every_read_agrees_with_the_scan_at() {
    let mut store = sealed_pictures(1).await;
    store.run("r8", photo("kept", 8), Some(8)).await;
    begin(&mut store, "r9").await;
    // The last append isn't acknowledged as durable, so a recovery may lose it.
    let from = store.session.open_log().1;
    store
        .session
        .append_input_media(&[steer(vec![photo("lost", 9)])], blocks(9), false)
        .await
        .unwrap();
    let backend = store.backend;
    let settled = SettledRuns::default();
    let before = view(backend).await;
    for n in [0, 8, 9] {
        assert_picture(read(&before, &settled, n).await, n);
    }
    assert_eq!(settled.media_indices.full_builds(), 0);
    drop(store.session);
    damage(backend, from + 60).await;
    let recovered = Session::recover(backend, addr(), &triple(), &deployment(), 3_000)
        .await
        .unwrap();
    assert!(matches!(
        recovered,
        broca_session_store::session::Recovery::Recovered(_)
    ));

    let after = view(backend).await;
    for n in [0, 8, 9] {
        let digest = reference(n).sha256;
        let scanned = after.named_media(&digest).await.unwrap();
        assert_eq!(scanned.is_some(), n != 9, "picture {n}");
        if let Some(medium) = after.open_log_medium(&digest) {
            assert_eq!(Some(medium), scanned, "picture {n}");
        }
        match read(&after, &settled, n).await {
            Some(found) => assert_picture(Some(found), n),
            None => assert_eq!(n, 9),
        }
    }
    assert!(!after.has_saved_named_media());
    assert_eq!(settled.media_indices.full_builds(), 1);
}

/// Behind a cut in the open log, neither its records nor the saved index answers, even when that
/// index is already in memory: what they name may no longer be part of the session.
#[tokio::test]
async fn a_cut_in_the_open_log_leaves_the_answer_to_the_scan() {
    let mut store = sealed_pictures(2).await;
    store.run("r8", photo("look", 8), Some(8)).await;
    let settled = SettledRuns::default();
    let before = view(store.backend).await;
    assert_picture(read(&before, &settled, 0).await, 0);
    assert_eq!(settled.media_indices.saved_loads(), 1);
    let cut = Record::RecoveryCut(RecoveryCut {
        change: store.session.open_log().0,
        at: 0,
        durable_bound: 0,
        removed_from: 0,
        removed_through: 0,
        loss_aware: false,
        transcript_from: None,
        ordinal: None,
        history_version: None,
        unattributed_risk: false,
        saved: String::new(),
    });
    store.session.append(&[cut], true).await.unwrap();
    let after = view(store.backend).await;
    assert_eq!(after.open_log_medium(&reference(8).sha256), None);
    assert!(after.saved_named_media().await.unwrap().is_none());
    media_timing::with_media_timing(true, async {
        assert_picture(read(&after, &settled, 1).await, 1);
        let index = media_timing::current().unwrap().index;
        assert_eq!(index, Some(MediaIndexOutcome::Built));
    })
    .await;
    assert_picture(read(&after, &settled, 8).await, 8);
    assert_eq!(settled.media_indices.full_builds(), 1);
    assert_eq!(settled.media_indices.saved_loads(), 1);
}

/// When the bytes the newest record names are gone, the scan finds the record that stored them
/// before.
#[tokio::test]
async fn a_picture_whose_newest_copy_is_gone_is_served_from_another_record() {
    let mut store = sealed_pictures(1).await;
    let backend = store.backend;
    let copies = |backend: &MemoryBackend| -> Vec<String> {
        let mut names = backend.object_names(&addr());
        names.retain(|name| name.contains("-media-"));
        names
    };
    let older = copies(backend);
    // The seal moved the first copy out of the open log, so the same bytes are stored again.
    store.run("again", photo("again", 0), Some(0)).await;
    let mut newer = copies(backend);
    newer.retain(|name| !older.contains(name));
    assert_eq!((older.len(), newer.len()), (1, 1));
    let version = backend.read_head(&addr()).await.unwrap().unwrap().1;
    backend
        .delete_object(&addr(), &newer[0], version)
        .await
        .unwrap();
    let closed = view(backend).await;
    let settled = SettledRuns::default();
    assert_picture(read(&closed, &settled, 0).await, 0);
    assert_eq!(settled.media_indices.full_builds(), 1);

    backend
        .delete_object(&addr(), &older[0], version)
        .await
        .unwrap();
    let lost = read(&closed, &SettledRuns::default(), 0).await.unwrap();
    let error = lost.bytes.unwrap().unwrap_err();
    assert!(error.contains("Missing"), "{error}");
}

/// A session deleted or moved away while its saved index loads: the index is not kept, so no
/// later read is answered from it.
#[tokio::test]
async fn a_session_forgotten_while_its_index_loads_keeps_none_of_it() {
    let store = sealed_pictures(2).await;
    let closed = view(store.backend).await;
    for reason in [ForgetMediaReason::Retention, ForgetMediaReason::MoveRelease] {
        let settled = SettledRuns::default();
        let (reached, resume) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let pause = (
            Phase::LoadingSaved,
            Arc::clone(&reached),
            Arc::clone(&resume),
        );
        let mut pending = std::pin::pin!(PAUSE.scope(pause, read(&closed, &settled, 0)));
        assert!(futures::poll!(pending.as_mut()).is_pending());
        reached.notified().await;
        settled.forget_media(&addr().0, reason);
        resume.notify_one();
        // The read that began before finishes by a scan of its own snapshot, which keeps nothing.
        assert_picture(pending.await, 0);
        assert_eq!(settled.media_indices.memory().entries, 0);
        assert_eq!(settled.media_indices.full_builds(), 0);
        assert_eq!(settled.media_indices.saved_loads(), 1);
        assert_picture(read(&closed, &settled, 1).await, 1);
        assert_eq!(settled.media_indices.saved_loads(), 2);
    }
}

/// Over made-up sessions of runs, queued sends, steers, tool results, seals and undos, every read
/// agrees with a scan of the session as it stands, with one cache kept throughout.
#[tokio::test]
async fn every_read_agrees_with_a_scan_over_generated_sessions() {
    crate::chat_start::at_each_start(every_read_agrees_with_a_scan_over_generated_sessions_at)
        .await;
}

async fn every_read_agrees_with_a_scan_over_generated_sessions_at() {
    const PICTURES: u32 = 6;
    let (mut unscanned, mut undone) = (0, 0);
    for seed in 1..=12u64 {
        let mut state = seed;
        let mut next = |below: u64| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) % below
        };
        let mut store = Store::new().await;
        let settled = SettledRuns::default();
        let mut inputs: Vec<(u64, String)> = Vec::new();
        for step in 0..24 {
            let run = format!("r{seed}-{step}");
            let n = next(u64::from(PICTURES)) as u32;
            let ordinal = store.session.conversation.placed + 1;
            match next(8) {
                0..=2 => {
                    let mid = store.run(&run, photo("look", n), Some(n)).await;
                    inputs.push((ordinal, mid));
                }
                3 => {
                    let mut send = queued(n);
                    if let Record::QueuedSend(send) = &mut send {
                        send.submission_id = run.clone();
                    }
                    append_picture(&mut store, send, n).await;
                    if next(2) == 0 {
                        store.seal().await;
                    }
                    // The run that places the send takes it off the queue.
                    let mut placing = start(&run, vec![store.config.clone()]);
                    if let Record::RunStart(start) = &mut placing {
                        start.submission_id = Some(run.clone());
                    }
                    let mid = store.session.message_id(2);
                    let records = [
                        placing,
                        input(&run, Placement::RunInput, None, photo("later", n)),
                        facts(ordinal, mid.clone()),
                    ];
                    let mut sent = blocks(n);
                    sent[0].record = 1;
                    store
                        .session
                        .append_input_media(&records, sent, true)
                        .await
                        .unwrap();
                    store.index.absorb(&mut store.session, &store.parts);
                    store.step(&run, 1).await;
                    store.append(vec![end(&run)], true).await;
                    inputs.push((ordinal, mid));
                }
                4 => {
                    begin(&mut store, &run).await;
                    append_picture(&mut store, steer(vec![photo("and this", n)]), n).await;
                    store.step(&run, 1).await;
                    store.append(vec![end(&run)], true).await;
                }
                5 => tool_run(&mut store, &run, n).await,
                6 if !inputs.is_empty() => {
                    let at = next(inputs.len() as u64) as usize;
                    let (ordinal, mid) = inputs[at].clone();
                    let records = vec![
                        resend(&run, vec![store.config.clone()]),
                        input(&run, Placement::RunInput, None, said("instead")),
                        facts(ordinal, "resent".into()),
                    ];
                    store
                        .session
                        .revert(&mid, records, None, 2_000)
                        .await
                        .unwrap();
                    store.index.absorb(&mut store.session, &store.parts);
                    store.step(&run, 1).await;
                    store.append(vec![end(&run)], true).await;
                    inputs.truncate(at);
                    undone += 1;
                }
                _ => seal_behind(&mut store, &run).await,
            }
            assert!(store.index.broken().is_none(), "{:?}", store.index.broken());
            let now = view(store.backend).await;
            for n in 0..PICTURES {
                let place = format!("seed {seed}, step {step}, picture {n}");
                let digest = reference(n).sha256;
                let scanned = now.named_media(&digest).await.unwrap();
                let quick = match now.open_log_medium(&digest) {
                    Some(medium) => Some(medium),
                    None => now
                        .saved_named_media()
                        .await
                        .unwrap()
                        .and_then(|index| index.get(&digest).cloned()),
                };
                if let Some(quick) = &quick {
                    unscanned += 1;
                    let scanned = scanned.as_ref().unwrap_or_else(|| panic!("{place}"));
                    assert_eq!(quick.reference, scanned.reference, "{place}");
                    let quick = now.named_media_bytes(quick).await.unwrap();
                    assert_eq!(quick, now.named_media_bytes(scanned).await.unwrap());
                }
                match read(&now, &settled, n).await {
                    Some(found) => {
                        assert!(scanned.is_some(), "{place}");
                        assert_picture(Some(found), n);
                    }
                    None => assert!(scanned.is_none(), "{place}"),
                }
            }
        }
    }
    assert!(unscanned > 500 && undone > 10, "{unscanned} {undone}");
}
