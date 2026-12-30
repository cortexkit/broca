use super::*;
use crate::actor::LineageCmd;
use crate::store_import::{ApplyViewCommand, StoreCommand, StoreOutcome};
use crate::store_reads::{StoreReadOutcome, StoreReadReply, StoreReadRequest};
use broca_core::compaction_v2::protocol::read::Role as ViewRole;
use broca_core::compaction_v2::protocol::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
use broca_session_loop::parts::{MemoryParts, SharedParts};
use broca_session_store::backend::{MemoryBackend, SessionAddr, SessionBackend};
use broca_session_store::record::{EntryFacts, Input, Marker, Placement, Record, ViewApplied};
use broca_session_store::session::{Carry, Session};
use serde_json::value::to_raw_value;
use tokio::sync::oneshot;

use super::super::tests::{bind, deployment, send_planned, triple, Commands, Hold, ADDR};
use super::super::StoreActor;

#[path = "apply_view_reads/beside.rs"]
mod beside;
#[path = "apply_view_reads/between_runs.rs"]
mod between_runs;
#[path = "apply_view_reads/broad.rs"]
mod broad;
#[path = "apply_view_reads/first_uses.rs"]
mod first_uses;
#[path = "apply_view_reads/handed_over.rs"]
mod handed_over;
#[path = "apply_view_reads/long_chat.rs"]
mod long_chat;
#[path = "apply_view_reads/on_disk.rs"]
mod on_disk;
#[path = "apply_view_reads/prepared.rs"]
mod prepared;
#[path = "apply_view_reads/rebuilt.rs"]
mod rebuilt;
#[path = "apply_view_reads/restarted.rs"]
mod restarted;

const SEALED: u64 = 24_576;
const NAMED: usize = 256;

#[derive(Clone, Copy, Debug)]
enum ViewCut {
    Window,
    Sealed,
    None,
}

/// A long sealed transcript with native message IDs and a small open window. Write directly so
/// this test measures view acceptance, not thousands of model calls to seed the history.
async fn history(
    session: &mut Session<&MemoryBackend>,
    sealed: u64,
    named: usize,
    shape: ViewCut,
) -> Vec<Edit> {
    use broca_protocol::content::{Message, Role};

    let placed = session.conversation.placed;
    let mut mids = vec![String::new(); placed as usize];
    let mut cut = 0;
    let text = if sealed == SEALED {
        "an older conversation message with some content to compact ".repeat(12)
    } else {
        "Earlier context.".to_owned()
    };
    let batches = (placed + 1..=sealed)
        .step_by(256)
        .map(|first| (first, (first + 255).min(sealed)))
        .chain([(
            sealed + 1,
            sealed + if sealed == SEALED { 8 } else { 6_380 },
        )]);
    for (first, last) in batches {
        let mut records = Vec::new();
        for ordinal in first..=last {
            let mid = session.message_id(records.len() as u64 + 1);
            mids.push(mid.clone());
            records.push(Record::Input(Input {
                media: Vec::new(),
                run_id: "seed".into(),
                placement: Placement::RunInput,
                message: Arc::new(Message::new(
                    Role::User,
                    vec![ContentBlock::Text {
                        text: text.clone().into(),
                    }],
                )),
                written_at_ms: Some(ordinal),
                submission_id: None,
                notice: None,
                tags_v1: None,
                receipt_seq: None,
                pruned: Vec::new(),
            }));
            records.push(Record::EntryFacts(Arc::new(EntryFacts {
                ordinal,
                written_at_ms: Some(ordinal),
                tag_base: ordinal,
                notice: None,
                usage: None,
                generated_under: None,
                native: false,
                render_tags: false,
                clean_reply: false,
                mid,
                run_id: None,
                created_at_ms: None,
                delivery_mode: None,
                delivery_tool_call_id: None,
                client_message_id: None,
                sender: None,
                marks: None,
                no_display_facts: None,
                reasoning_summaries: Vec::new(),
                rich_ui: None,
                reply_method: None,
                imported_display: None,
                changed_by: Vec::new(),
                reply_cleaning: None,
                turn_end_word: None,
                runner_tag_base: None,
                legacy_view_seq: None,
                notices: Vec::new(),
                named_speaker: None,
                send_id: None,
                kept_notice: None,
            })));
        }
        let seq = session.append(&records, false).await.unwrap();
        if first == sealed + 1 {
            cut = seq;
        }
    }
    let first_view = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Cut {
                through: mids[sealed as usize - 1].clone(),
            },
        )],
    );
    let carried = [
        broca_session_loop::compaction::view_record(
            None,
            &first_view.clone().into(),
            Some("ck-mc"),
        )
        .unwrap(),
        Record::ViewApplied(ViewApplied {
            step_id: 1,
            version: first_view.version,
            checksum: first_view.checksum.to_string(),
            head_kept: Some(true),
        }),
    ];
    let key = bind();
    // A real cut carries its view into the new log and leaves the numbering checkpoint that
    // later runs need when their window no longer starts at the beginning of the transcript.
    session.append(&carried, false).await.unwrap();
    session
        .append(
            &[Record::Marker(Marker {
                view_version: first_view.version,
                first_kept_mid: mids[sealed as usize].clone(),
                first_kept_ordinal: sealed + 1,
                checkpoint: 0,
                harness: Some(key.harness),
                session: Some(key.session),
            })],
            true,
        )
        .await
        .unwrap();
    let first = sealed / 2;
    let replaced =
        broca_session_loop::entries::project(&session.entries(sealed + 3, 1).await.unwrap()[0])
            .unwrap();
    let mut edits = vec![
        Edit::new(
            2,
            EditOp::Cut {
                through: mids[if matches!(shape, ViewCut::Sealed) {
                    sealed as usize - 1
                } else {
                    sealed as usize + 1
                }]
                .clone(),
            },
        ),
        Edit::new(
            2,
            EditOp::Replace {
                mid: replaced.mid,
                part: replaced.parts[0].id.clone(),
                field: "text".into(),
                value: json!("shortened"),
                expect: replaced.parts[0].digest.clone(),
            },
        ),
        Edit::new(
            2,
            EditOp::Insert {
                at: InsertAt::Before(mids[sealed as usize + 3].clone()),
                message: InsertedMessage::new("summary", ViewRole::User, vec!["Summary.".into()]),
            },
        ),
    ];
    edits.extend(
        mids[first as usize - 1..][..named]
            .iter()
            .cloned()
            .map(|mid| Edit::new(2, EditOp::Drop { mid, part: None })),
    );
    session
        .seal_carrying(
            Some(cut),
            &Carry {
                records: &carried,
                window_repetition: None,
            },
            0,
        )
        .await
        .unwrap();
    assert_eq!(session.conversation.window_start(), sealed + 1);
    if matches!(shape, ViewCut::None) {
        edits.remove(0);
    }
    if sealed > SEALED {
        edits.extend((0..165).map(|i| {
            Edit::new(
                2,
                EditOp::Insert {
                    at: InsertAt::Before(mids[sealed as usize + 3 + i].clone()),
                    message: InsertedMessage::new(
                        format!("summary-{i}"),
                        ViewRole::User,
                        vec!["Summary.".into()],
                    ),
                },
            )
        }));
    }
    edits
}

async fn head(commands: &Commands) -> Box<crate::store_head::StoreHead> {
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::StoreRead {
            request: Box::new(StoreReadRequest::Head),
            reply,
        })
        .unwrap();
    let StoreReadOutcome::Served(reply) = answer.await.unwrap() else {
        panic!("head not served")
    };
    let StoreReadReply::Head(head) = *reply else {
        panic!("wrong head reply")
    };
    head.unwrap()
}

async fn completed(commands: &Commands, id: &str) {
    broca_test_support::wait_until("the actor run to finish", || async {
        let last = head(commands).await.reply.last_run_state;
        if last
            .as_ref()
            .is_some_and(|last| last.run_id == id && last.state == "completed")
        {
            Ok(())
        } else {
            Err(format!("expected {id} completed, got {last:?}"))
        }
    })
    .await;
}

fn spawn(
    session: Session<&'static MemoryBackend>,
    parts: SharedParts,
    gate: Option<Arc<Notify>>,
    hold: Option<Arc<Hold>>,
) -> (
    Commands,
    tokio::task::JoinHandle<Session<&'static MemoryBackend>>,
) {
    let backend = *session.backend();
    serve(actor(session, parts, gate, hold), backend)
}

fn actor(
    session: Session<&'static MemoryBackend>,
    parts: SharedParts,
    gate: Option<Arc<Notify>>,
    hold: Option<Arc<Hold>>,
) -> StoreActor<&'static MemoryBackend> {
    let backend = *session.backend();
    let executor: Arc<dyn RunExecutor> = Arc::new(Loops {
        store: Gated {
            inner: broca_core::provider::StubProvider::new(vec![text_step("a1", "Done.")]),
            gate,
            render_config: None,
            notes_sends: false,
            hold,
            attempt_digest: None,
            draft_shape: None,
        },
        compaction: Some(Arc::new(ReadyProvider)),
        hooks: None,
    });
    StoreActor::new(bind(), session, executor, Box::new(parts))
        .with_readers(Arc::new(move || backend))
}

fn serve(
    actor: StoreActor<&'static MemoryBackend>,
    backend: &'static MemoryBackend,
) -> (
    Commands,
    tokio::task::JoinHandle<Session<&'static MemoryBackend>>,
) {
    let (commands, receiver) = mpsc::unbounded_channel();
    (
        Commands::over(commands, backend),
        tokio::spawn(actor.serve(receiver)),
    )
}

fn serve_until_idle(
    actor: StoreActor<&'static MemoryBackend>,
    backend: &'static MemoryBackend,
) -> (
    Commands,
    tokio::task::JoinHandle<Session<&'static MemoryBackend>>,
) {
    let (commands, receiver) = mpsc::unbounded_channel();
    (
        Commands::over(commands, backend),
        tokio::spawn(actor.serve_idle(receiver, std::time::Duration::from_secs(1))),
    )
}

async fn apply(commands: &Commands, view: View) -> StoreOutcome {
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::Store {
            command: StoreCommand::ApplyView(Box::new(ApplyViewCommand {
                view: to_raw_value(&view).unwrap(),
                caller: Some("ck-mc".into()),
            })),
            reply,
        })
        .unwrap();
    answer.await.unwrap()
}

#[tokio::test]
async fn apply_view_batches_named_sealed_reads_while_active_and_idle() {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let addr = SessionAddr(ADDR.into());
    let session = Session::create(backend, addr.clone(), triple(), &deployment(), false)
        .await
        .unwrap();
    let parts = SharedParts::new(Box::<MemoryParts>::default());
    let (commands, seeded) = spawn(session, parts.clone(), None, None);
    let sent = send_planned(
        &commands,
        "seed",
        untooled("start"),
        "plan-1",
        Some(compacting_manifest(false)),
    )
    .await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    completed(&commands, "seed").await;
    drop(commands);
    let mut session = seeded.await.unwrap();
    let edits = history(&mut session, SEALED, NAMED, ViewCut::Window).await;
    let names = backend.object_names(&addr);
    let transcript = names.iter().find(|name| name.ends_with("/t")).unwrap();
    let segment = backend
        .get_object(&addr, transcript)
        .await
        .unwrap()
        .unwrap();
    let size = segment.len() as u64;
    use broca_session_store::segment::{SegmentLayout, FOOTER};
    let (index, _) = SegmentLayout::index_span(&segment[(size - FOOTER) as usize..], size).unwrap();
    drop(segment);
    let gate = Arc::new(Notify::new());
    let hold = Arc::new(Hold::default());
    let actor = actor(
        session,
        parts,
        Some(Arc::clone(&gate)),
        Some(Arc::clone(&hold)),
    );
    // Measure both active and idle reads with the summary already built; acquiring it does
    // not accept a view or alter what the live run sees.
    actor
        .entries_to_check(&View::seal(2, edits.clone()))
        .await
        .unwrap();
    let (commands, served) = serve(actor, backend);
    let sent = send_planned(&commands, "live", untooled("continue"), "plan-1", None).await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    tokio::time::timeout(
        broca_test_support::EVENT_HANG_GUARD,
        hold.reached.notified(),
    )
    .await
    .unwrap();

    let mut counts = Vec::new();
    for (version, phase) in [(2, "active"), (3, "idle")] {
        backend.trace_object_reads();
        let started = std::time::Instant::now();
        let outcome = apply(&commands, View::seal(version, edits.clone())).await;
        let elapsed = started.elapsed();
        let trace = backend.take_object_read_trace();
        // The layout reads the prefix at zero and the index and footer after the blocks. Each
        // other transcript range fetch is followed by one block decode.
        let blocks: Vec<_> = trace
            .iter()
            .filter_map(|read| {
                let range = read.range.as_ref()?;
                (read.name == *transcript && range.start > 0 && range.end <= index)
                    .then_some(range.start)
            })
            .collect();
        let distinct = blocks
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len();
        let pages = trace
            .iter()
            .filter(|read| read.range.is_none() && read.name.contains("/dt"))
            .count();
        eprintln!("{phase}: apply_view naming {NAMED} sealed IDs: {} block decodes ({distinct} distinct blocks), {pages} directory page reads in {elapsed:?}", blocks.len());
        assert!(
            matches!(&outcome, StoreOutcome::ViewApplied(answer) if answer == r#"{"answer":"accepted"}"#),
            "{outcome:?}"
        );
        counts.push((phase, blocks.len(), distinct, pages));
        if version == 2 {
            gate.notify_one();
            completed(&commands, "live").await;
        }
    }
    drop(commands);
    served.await.unwrap();
    for (phase, decodes, distinct, pages) in counts {
        assert!(
            distinct > 0 && distinct < NAMED / 2,
            "{phase}: read {distinct} distinct blocks for {NAMED} IDs"
        );
        assert!(decodes <= 2 * distinct && pages <= 1,
            "{phase}: {decodes} decodes for {distinct} blocks, {pages} reads of the transcript directory page");
    }
}

#[tokio::test]
#[ignore = "seeds 400,000 encrypted messages to measure apply latency and peak memory"]
async fn apply_view_measure_large_encrypted_history() {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let session = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment().creating(broca_session_store::keys::Cipher::XChaCha20Poly1305),
        false,
    )
    .await
    .unwrap();
    let parts = SharedParts::new(Box::<MemoryParts>::default());
    let (commands, seeded) = spawn(session, parts.clone(), None, None);
    let sent = send_planned(
        &commands,
        "seed",
        untooled("start"),
        "plan-1",
        Some(compacting_manifest(false)),
    )
    .await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    completed(&commands, "seed").await;
    drop(commands);
    let mut session = seeded.await.unwrap();
    let shape = match std::env::var("BROCA_MEASURE_SHAPE").as_deref() {
        Ok("none") => ViewCut::None,
        Ok("window") => ViewCut::Window,
        Ok("sealed") | Err(_) => ViewCut::Sealed,
        Ok(other) => panic!("unknown cut shape {other}"),
    };
    let edits = history(&mut session, 393_620, 403, shape).await;
    session.close().await.unwrap();
    let reopen = || async {
        Session::load(
            backend,
            SessionAddr(ADDR.into()),
            &triple(),
            &deployment().creating(broca_session_store::keys::Cipher::XChaCha20Poly1305),
        )
        .await
        .unwrap()
    };
    let summaries = Arc::new(crate::store_actor::SealedSummaryCache::default());
    let mut next_session = Some(reopen().await);
    for (versions, reopened) in [(&[2, 3][..], false), (&[4][..], true)] {
        let session = next_session.take().unwrap();
        let actor = actor(session, parts.clone(), None, None)
            .with_sealed_view_summaries(Arc::clone(&summaries));
        let (commands, served) = serve_until_idle(actor, backend);
        for &version in versions {
            let phase = if reopened {
                "reopened"
            } else if version == 2 {
                "first"
            } else {
                "second"
            };
            backend.trace_object_reads();
            // Reset the Linux resident-set-size peak so seeding doesn't count toward apply.
            let reset_peak = std::fs::write("/proc/self/clear_refs", "5").is_ok();
            let before = broca_memory_relief::process_memory();
            let started = std::time::Instant::now();
            let outcome = apply(&commands, View::seal(version, edits.clone())).await;
            let elapsed = started.elapsed();
            let after = broca_memory_relief::process_memory();
            let trace = backend.take_object_read_trace();
            let ranges = trace
                .iter()
                .filter(|read| read.range.is_some() && read.name.ends_with("/t"))
                .count();
            assert!(
                matches!(&outcome, StoreOutcome::ViewApplied(answer) if answer == r#"{"answer":"accepted"}"#),
                "{outcome:?}"
            );
            eprintln!(
                "{shape:?} {phase}: {outcome:?}, {ranges} sealed transcript range reads in {elapsed:?}"
            );
            if let (true, Some(before), Some(after)) = (reset_peak, before, after) {
                eprintln!(
                    "{phase} apply RSS: {} KiB before, {} KiB peak",
                    before.footprint_bytes / 1024,
                    after.peak_bytes / 1024
                );
            }
        }
        let session = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, served)
            .await
            .unwrap()
            .unwrap();
        drop(commands);
        session.close().await.unwrap();
        if !reopened {
            next_session = Some(reopen().await);
        }
    }
}
