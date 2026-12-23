//! What an export costs follows from the messages it takes, not from those before them.

use broca_session_loop::parts::MemoryParts;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::synthetic::{write_long, Long};

use super::*;

/// The objects and bytes read by two exports of about 30 messages each from a chat of `messages`:
/// one of messages just before the newest seal, and one of messages just after it.
async fn reads(messages: usize) -> [(usize, usize); 2] {
    let long = Long {
        run_messages: 8,
        window: 200,
        ..Long::new(messages)
    };
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let triple = SessionTriple {
        project_root: "/project".into(),
        harness: "test".into(),
        session: "export-costs".into(),
    };
    let addr = SessionAddr("0123456789abcdef".into());
    let deployment = DeploymentKey::new(1, &[7; 32]);
    let mut session = Session::create(backend, addr.clone(), triple.clone(), &deployment, false)
        .await
        .unwrap();
    write_long(&mut session, &long, |_| {}).await.unwrap();
    let sealed = session.conversation.window_start() - 1;
    // Runs start with a person's message, so a range goes from one to another.
    let near = session.entries(sealed - 60, 121).await.unwrap();
    let starts: Vec<_> = near
        .iter()
        .filter(|entry| entry.message.role == Role::User)
        .map(|entry| entry.ordinal - 1)
        .collect();
    session.close().await.unwrap();

    let mut costs = Vec::new();
    for (from, to) in [(sealed - 60, sealed), (sealed, sealed + 60)] {
        let mut within = starts.iter().filter(|at| (from..=to).contains(at));
        let after = *within.next().unwrap();
        let through = *within.take_while(|at| **at - after <= 32).last().unwrap();
        let view = Session::view(backend, addr.clone(), &triple, &deployment)
            .await
            .unwrap();
        let before = (backend.object_reads(), backend.object_bytes_read());
        let parts = MemoryParts::default();
        let exported = neutral_messages(&view, &parts, after, through, &unread())
            .await
            .unwrap();
        assert!((16..=32).contains(&exported.len()), "{}", exported.len());
        costs.push((
            backend.object_reads() - before.0,
            backend.object_bytes_read() - before.1,
        ));
    }
    costs.try_into().unwrap()
}

/// The chat before the range is eight times as long, and so would be the reads of an exporter that
/// looked at it. A place in sealed history is found with a tree and a list of its sealed pieces.
/// Those grow by a few steps and by a few bytes for each message, as for every other read.
#[tokio::test]
async fn an_export_reads_no_more_of_a_longer_session() {
    let short = reads(4_000).await;
    let long = reads(32_000).await;
    println!("sealed and open: {short:?} and {long:?}");
    for (short, long) in short.into_iter().zip(long) {
        assert!(long.0 <= 2 * short.0, "{short:?} and {long:?}");
        assert!(long.1 <= 4 * short.1, "{short:?} and {long:?}");
    }
    assert!(short[0].0 > 0, "a sealed message is read from an object");
}
