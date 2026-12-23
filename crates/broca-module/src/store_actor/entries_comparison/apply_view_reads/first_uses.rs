//! What the first uses of a chat cost after broca started, by the length of its sealed history. The
//! window has the same length at every size, so whatever grows reads history again.

use super::long_chat::{chat, reopen};
use super::*;
use broca_session_store::codec::Message as _;
use broca_session_store::record::{EnrolledEntries, EnrolledEntry};
use broca_session_store::synthetic::Long;

/// What a use read: objects and their bytes, then the open log and its bytes.
type Read = [usize; 4];

fn read_so_far(backend: &MemoryBackend) -> Read {
    [
        backend.object_reads(),
        backend.object_bytes_read(),
        backend.log_reads(),
        backend.log_bytes_read(),
    ]
}

/// The first uses of a chat of `long`'s shape after a start: what each read, and how long it
/// took.
async fn first_uses(long: &Long) -> Vec<(&'static str, Read, std::time::Duration)> {
    let (backend, parts, mut session) = chat(long, Some("ck-mc")).await;
    // A chat deletes what its seals replaced as it goes; this one was written in one go.
    while session.collect(u64::MAX / 2).await.unwrap() > 0 {}
    session.close().await.unwrap();
    let mut uses = Vec::new();
    let mut before = read_so_far(backend);
    let mut started = std::time::Instant::now();
    let mut used = |name, before: &mut Read, started: &mut std::time::Instant| {
        let took = started.elapsed();
        let now = read_so_far(backend);
        let read = std::array::from_fn(|at| now[at] - before[at]);
        uses.push((name, read, took));
        *before = now;
        *started = std::time::Instant::now();
    };
    let session = reopen(backend).await;
    used("load", &mut before, &mut started);
    let actor = actor(session, parts.clone(), None, None);
    let (commands, served) = serve(actor, backend);
    head(&commands).await;
    used("open", &mut before, &mut started);
    let sent = send_planned(&commands, "first", untooled("continue"), "plan-1", None).await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    completed(&commands, "first").await;
    used("run", &mut before, &mut started);
    drop(commands);
    served.await.unwrap().close().await.unwrap();
    uses
}

/// Opening a chat and its first run read no more objects of a longer history, nor for a window of
/// more runs.
#[tokio::test]
async fn a_chats_first_uses_after_a_start_read_no_more_of_a_longer_history() {
    let short = first_uses(&Long::new(4_000)).await;
    let long = first_uses(&Long::new(16_000)).await;
    let wide = first_uses(&Long {
        window: 4_000,
        ..Long::new(16_000)
    })
    .await;
    for ((name, short, _), ((_, long, _), (_, wide, _))) in short.iter().zip(long.iter().zip(&wide))
    {
        // Each lookup of an id reads a few index pages more in a longer history, and the start of
        // each of the hundred runs in the longer window lies in a block of its own.
        assert!(
            long[0] <= short[0] + 40 && wide[0] <= short[0] + 140,
            "{name}: {short:?} of 4,000 messages, {long:?} of 16,000, {wide:?} with a longer window"
        );
    }
}

#[tokio::test]
#[ignore = "writes chats of up to half a million messages to time their first uses"]
async fn what_a_chats_first_uses_after_a_start_cost() {
    let sizes =
        std::env::var("BROCA_HOLD_SIZES").unwrap_or_else(|_| "1000,10000,100000,500000".into());
    for messages in sizes.split(',').map(|size| size.trim().parse().unwrap()) {
        eprintln!("\n{messages} messages");
        for (name, [objects, bytes, logs, log_bytes], took) in
            first_uses(&Long::new(messages)).await
        {
            eprintln!(
                "  {name:<5} {:>9.2} ms, {objects:>6} objects of {bytes:>10} bytes, \
                 {logs:>3} log reads of {log_bytes:>9} bytes",
                took.as_secs_f64() * 1e3,
            );
        }
        // A chat that enrolled in the compaction contract at this length also reads what that
        // decided about each earlier message.
        let entries = (1..=messages as u64)
            .map(|ordinal| EnrolledEntry {
                ordinal,
                tag_base: ordinal * 2,
                written_at_ms: 1_700_000_000_000 + ordinal * 1_000,
                suppressed: false,
                notice: None,
            })
            .collect();
        let bytes = EnrolledEntries { entries }.encode();
        let started = std::time::Instant::now();
        let decoded = EnrolledEntries::decode(&bytes).unwrap();
        eprintln!(
            "  enrollment {:>9.2} ms to decode {} bytes into {} bytes",
            started.elapsed().as_secs_f64() * 1e3,
            bytes.len(),
            decoded.entries.capacity() * std::mem::size_of::<EnrolledEntry>(),
        );
    }
}
