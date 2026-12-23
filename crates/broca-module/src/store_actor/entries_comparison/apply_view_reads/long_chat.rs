//! What applying a compaction view costs the actor on a chat of a thousand to half a million
//! messages, whose history was sealed as it grew and whose earlier views its provider handed
//! over: right after broca started, and once more in the same process.

use super::*;
use broca_core::compaction_v2::received::ReceivedView;
use broca_session_loop::compaction::view_record;
use broca_session_store::keys::Cipher;
use broca_session_store::synthetic::{write_long, Long};

type Chat = Session<&'static MemoryBackend>;

/// A chat of `long`'s shape whose runs froze a compaction plan, with one view applied: it cuts
/// through the last sealed message. `applied_by` names who handed that view over.
pub(super) async fn chat(
    long: &Long,
    applied_by: Option<&str>,
) -> (&'static MemoryBackend, SharedParts, Chat) {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let deployment = deployment().creating(Cipher::XChaCha20Poly1305);
    let session = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment,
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
    grow(&mut session, long, applied_by).await;
    (backend, parts, session)
}

/// Grows `session`, whose one run froze a compaction plan, to `long`'s shape, with one view
/// applied that cuts through the last sealed message.
pub(super) async fn grow<B: SessionBackend>(
    session: &mut Session<B>,
    long: &Long,
    applied_by: Option<&str>,
) {
    write_history(session, long).await;
    apply_cut(session, applied_by).await;
}

/// Writes `long`'s runs to `session`. Each run's start is a copy of the start of the run `session`
/// ran last, under its own id.
pub(super) async fn write_history<B: SessionBackend>(session: &mut Session<B>, long: &Long) {
    let frozen = session
        .operations
        .run
        .as_ref()
        .and_then(|run| run.start.clone())
        .expect("the seed run's start");
    write_long(session, long, |batch| {
        for record in batch {
            if let Record::RunStart(start) = record {
                let run_id = std::mem::take(&mut start.run_id);
                **start = frozen.clone();
                start.run_id = run_id;
            }
        }
    })
    .await
    .unwrap();
}

/// Has `session` apply its first view, which cuts through its last sealed message.
pub(super) async fn apply_cut<B: SessionBackend>(
    session: &mut Session<B>,
    applied_by: Option<&str>,
) {
    let start = session.conversation.window_start();
    let view = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Cut {
                through: mid(session, start - 1).await,
            },
        )],
    );
    let key = bind();
    let records = [
        view_record(None, &ReceivedView::from(view.clone()), applied_by).unwrap(),
        Record::ViewApplied(ViewApplied {
            step_id: 1,
            version: view.version,
            checksum: view.checksum.to_string(),
            head_kept: Some(true),
        }),
        Record::Marker(Marker {
            view_version: view.version,
            first_kept_mid: mid(session, start).await,
            first_kept_ordinal: start,
            checkpoint: 0,
            harness: Some(key.harness),
            session: Some(key.session),
        }),
    ];
    session.append(&records, true).await.unwrap();
}

pub(super) async fn mid<B: SessionBackend>(session: &Session<B>, ordinal: u64) -> String {
    let entry = session.entries(ordinal, 1).await.unwrap().remove(0);
    entry.state.facts.as_ref().unwrap().mid.clone()
}

/// The provider's next view: the cut moved two hundred messages into the window, and a hundred
/// messages after it dropped.
pub(super) async fn next_edits(session: &Chat) -> Vec<Edit> {
    let start = session.conversation.window_start();
    let mut edits = vec![Edit::new(
        2,
        EditOp::Cut {
            through: mid(session, start + 199).await,
        },
    )];
    for ordinal in (start + 200..).step_by(2).take(100) {
        edits.push(Edit::new(
            2,
            EditOp::Drop {
                mid: mid(session, ordinal).await,
                part: None,
            },
        ));
    }
    edits
}

pub(super) async fn reopen(backend: &'static MemoryBackend) -> Chat {
    Session::load(
        backend,
        SessionAddr(ADDR.into()),
        &triple(),
        &deployment().creating(Cipher::XChaCha20Poly1305),
    )
    .await
    .unwrap()
}

#[tokio::test]
#[ignore = "writes chats of up to half a million messages to time applying a view"]
async fn what_applying_a_view_costs_on_a_long_chat() {
    let sizes =
        std::env::var("BROCA_HOLD_SIZES").unwrap_or_else(|_| "1000,10000,100000,500000".into());
    for messages in sizes.split(',').map(|size| size.trim().parse().unwrap()) {
        let (backend, parts, session) = chat(&Long::new(messages), Some("ck-mc")).await;
        let edits = next_edits(&session).await;
        let window = session.conversation.placed + 1 - session.conversation.window_start();
        session.close().await.unwrap();
        eprintln!("\n{messages} messages (window {window})");
        for (phase, versions) in [("after a start", 2..4), ("after another start", 4..5)] {
            let actor = actor(reopen(backend).await, parts.clone(), None, None);
            let (commands, served) = serve(actor, backend);
            for version in versions {
                let (objects, bytes) = (backend.object_reads(), backend.object_bytes_read());
                let started = std::time::Instant::now();
                let (reply, next) = oneshot::channel();
                let (outcome, held) = tokio::join!(
                    apply(&commands, View::seal(version, edits.clone())),
                    async {
                        // The command after the view: what a send to the chat waits for.
                        commands.send(LineageCmd::Status { reply }).unwrap();
                        next.await.unwrap();
                        started.elapsed()
                    }
                );
                let took = started.elapsed();
                assert!(
                    matches!(&outcome, StoreOutcome::ViewApplied(answer) if answer == r#"{"answer":"accepted"}"#),
                    "{outcome:?}"
                );
                eprintln!(
                    "  view {version} {phase}: {:>9.2} ms, the next command after {:>9.2} ms, \
                     {:>6} sealed reads of {:>10} bytes",
                    took.as_secs_f64() * 1e3,
                    held.as_secs_f64() * 1e3,
                    backend.object_reads() - objects,
                    backend.object_bytes_read() - bytes,
                );
            }
            drop(commands);
            served.await.unwrap().close().await.unwrap();
        }
    }
}
