//! What finding the pictures of a request sent earlier costs, by the length of the chat's history.
//! A chat not open yet has no index at hand: its last request is prepared this way at a start.

use super::*;

use broca_session_loop::parts::SharedParts;
use broca_session_store::synthetic::{write_long, Long, Shape};
use broca_test_support::alloc::{measure, Counts};

use crate::store_media::tests::{photo, Store};

/// A chat with a picture at its start, `messages` messages with tool outputs of `output` bytes,
/// and pictures at its end, the last one after a seal that saved the index, when `saved` says so.
/// With the record its last request was rendered after.
async fn chat(messages: usize, output: usize, saved: bool) -> (Store, u64) {
    let mut store = Store::new().await;
    store.run("first", photo("the first", 0), Some(0)).await;
    let long = Long {
        shape: Shape {
            tool_result_bytes: output,
            ..Long::new(messages).shape
        },
        ..Long::new(messages)
    };
    let config = store.config.clone();
    write_long(&mut store.session, &long, |batch| {
        for record in batch {
            if let Record::RunStart(start) = record {
                start.setup = vec![config.clone()];
            }
        }
    })
    .await
    .unwrap();
    store.index.absorb(&mut store.session, &store.parts);
    for n in 1..8 {
        let run = format!("picture{n}");
        store.run(&run, photo("one more", n), Some(n)).await;
    }
    if !saved {
        store.session.set_media_index_source(Box::new(|| None));
    }
    store.seal().await;
    let first = store.session.next_seq();
    store.run("last", photo("the last", 8), Some(8)).await;
    let records = store.session.records_from(first).await.unwrap();
    let attempt = records
        .iter()
        .find(|(_, record)| matches!(record, Record::Attempt(_)))
        .unwrap();
    let through = attempt.0 - 1;
    (store, through)
}

/// What finding the pictures of `store`'s request sent after record `through` reads and holds.
fn found(store: Store, through: u64) -> (u64, Counts, std::time::Duration) {
    let Store {
        backend,
        session,
        index,
        parts,
        ..
    } = store;
    let parts = SharedParts::new(Box::new(parts));
    let readers: Arc<
        dyn Fn() -> &'static broca_session_store::backend::MemoryBackend + Send + Sync,
    > = Arc::new(move || backend);
    let shapes = Default::default();
    let key = crate::store_actor::tests::bind();
    let preview = HistoryPreview {
        session: &session,
        key: &key,
        parts: &parts,
        readers: Some(&readers),
        media: index.for_run(),
        media_snapshot: None,
        request_shapes: &shapes,
        restart_shapes: None,
    };
    let read = || (backend.object_bytes_read() + backend.log_bytes_read()) as u64;
    let before = read();
    let started = std::time::Instant::now();
    let (media, counts) = measure(|| {
        futures::executor::block_on(preview.shape_media(true, through, &mut Default::default()))
    });
    let took = started.elapsed();
    drop(media.unwrap());
    (read() - before, counts, took)
}

/// The pictures of a request are found in the index its log started from: neither what is read
/// nor what is held grows with the history. Without a saved index every record is read, but never
/// held together.
#[tokio::test]
async fn a_requests_pictures_cost_no_more_behind_a_longer_history() {
    let mut costs = Vec::new();
    for (messages, saved) in [
        (4_000, true),
        (16_000, true),
        (4_000, false),
        (16_000, false),
    ] {
        let (store, through) = chat(messages, 1_200, saved).await;
        let (read, counts, _) = found(store, through);
        costs.push((read, counts.peak));
    }
    let [short, long, short_unsaved, long_unsaved] = costs[..] else {
        unreachable!()
    };
    assert!(
        long.0 < short.0 * 3 / 2 && long.1 < short.1 * 3 / 2,
        "read and held {short:?} behind 4,000 messages, {long:?} behind 16,000"
    );
    assert!(
        long_unsaved.0 > short_unsaved.0 * 2 && long_unsaved.1 < short_unsaved.1 * 3 / 2,
        "without a saved index, read and held {short_unsaved:?} behind 4,000 messages, \
         {long_unsaved:?} behind 16,000"
    );
}

#[tokio::test]
#[ignore = "writes chats of hundreds of megabytes to time finding a request's pictures"]
async fn what_finding_a_requests_pictures_costs() {
    let sizes =
        std::env::var("BROCA_HOLD_SIZES").unwrap_or_else(|_| "1000,10000,100000,300000".into());
    for messages in sizes.split(',').map(|size| size.trim().parse().unwrap()) {
        for saved in [true, false] {
            let (store, through) = chat(messages, 6_000, saved).await;
            let (read, counts, took) = found(store, through);
            eprintln!(
                "{messages:>7} messages, index saved {saved:<5}: {:>8.1} ms, \
                 {:>7.1} MB read, {:>7.1} MB held at most",
                took.as_secs_f64() * 1e3,
                read as f64 / 1e6,
                counts.peak as f64 / 1e6,
            );
        }
    }
}
