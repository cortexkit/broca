//! What a start of broca costs that prepares a closed chat's last request, over the chat's files:
//! it opens the chat as of that request, rebuilds the request from the records, finds the pictures
//! it names and renders it. None of this may grow with the history sealed before the request.

use super::long_chat::{apply_cut, write_history};
use super::on_disk::OnDisk;
use super::rebuilt::sent_step;
use super::*;
use crate::store_actor::preview_warm::{prepare_measured, rank, Candidate};
use crate::store_actor::tests::AttemptDigest;
use crate::store_media::tests as media;
use crate::store_media::{RunMedia, SessionIndex};
use broca_session_store::backend::LocalBackend;
use broca_session_store::keys::Cipher;
use broca_session_store::session::NewInputMedia;
use broca_session_store::synthetic::{Long, Shape};
use broca_test_support::alloc::Group;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// A provider that takes images and reports one attempt. With `sees`, the attempt carries the
/// digest of the request rendered with those pictures, whose length goes to `sent`.
fn provider(sees: Option<RunMedia>, sent: &Arc<AtomicUsize>) -> Gated {
    let sent = Arc::clone(sent);
    Gated {
        inner: broca_core::provider::StubProvider::new(vec![sent_step()]),
        gate: None,
        render_config: Some(media::image_render_config()),
        notes_sends: false,
        hold: None,
        attempt_digest: sees.map(|sees| {
            Arc::new(move |opts: &broca_protocol::CallOptions| {
                let body = sees
                    .render(&media::image_render_config(), opts, false, None)
                    .unwrap();
                sent.store(body.len(), Ordering::Relaxed);
                broca_core::render::request_digest_hex(&body)
            }) as AttemptDigest
        }),
        draft_shape: None,
    }
}

/// A run whose input is a person's message with picture `n`, and its answer.
async fn picture(session: &mut Session<LocalBackend>, n: u32) {
    let run = format!("picture{n}");
    let mut start = session
        .operations
        .run
        .as_ref()
        .and_then(|run| run.start.clone())
        .unwrap();
    start.run_id.clone_from(&run);
    let mut started = media::start(&run, Vec::new());
    if let Record::RunStart(record) = &mut started {
        **record = start;
    }
    let records = [
        started,
        media::input(&run, Placement::RunInput, None, media::photo("look", n)),
        media::facts(session.conversation.placed + 1, session.message_id(2)),
    ];
    let bytes = NewInputMedia {
        record: 1,
        message: 0,
        block: 1,
        part: None,
        bytes: media::bytes(n),
    };
    session
        .append_input_media(&records, vec![bytes], true)
        .await
        .unwrap();
    let facts = |session: &Session<LocalBackend>| {
        media::facts(session.conversation.placed + 1, session.message_id(2))
    };
    for records in [
        vec![media::step_start(&run, 1)],
        vec![media::attempt(&run, 1)],
        vec![
            media::assistant(&run, 1),
            media::step_end(&run, 1, 0),
            facts(session),
        ],
        vec![media::end(&run)],
    ] {
        session.append(&records, true).await.unwrap();
    }
}

/// A closed chat of `long`'s shape with a picture before its history and more in its window, its
/// last request sent after a seal that saved the picture index, when `saved` says so. Broca is
/// started again over its files and kept nothing of that request. With the request's length.
async fn chat(name: &str, long: &Long, saved: bool) -> (OnDisk, usize) {
    let sent = Arc::new(AtomicUsize::new(0));
    let chat = OnDisk::seeded_with(name, None, provider(None, &sent)).await;
    let class = chat.runtime.class_of(&chat.key).unwrap().unwrap();
    let parts = chat.runtime.parts_for(class, Cipher::XChaCha20Poly1305);
    let mut session = chat.load().await;
    let mut index = SessionIndex::new(&session, Some(chat.store()));
    index.open(&mut session, parts).await;
    picture(&mut session, 0).await;
    write_history(&mut session, long).await;
    for n in 1..4 {
        picture(&mut session, n).await;
    }
    index.absorb(&mut session, parts);
    if !saved {
        session.set_media_index_source(Box::new(|| None));
    }
    session.seal(None, 1_000).await.unwrap();
    apply_cut(&mut session, None).await;
    let last = session.next_seq() - 1;
    let records = session.stored_records(chat.store());
    let history = records.media_history(last).await.unwrap();
    let sees = SessionIndex::from_history(&session, chat.store(), history, last, parts).for_run();
    session.close().await.unwrap();

    let sending = chat.restarted_with(provider(Some(sees), &sent)).await;
    sending.run("last", None).await;
    // Broca may have saved what a later start needs of the request, which would spare it the
    // rebuild this measures.
    let _ = std::fs::remove_dir_all(chat.dir.join("restart-cache"));
    (chat.restarted().await, sent.load(Ordering::Relaxed))
}

/// Prepares `chat`'s last request as a start does. The most memory it held at once, and its time.
async fn prepared(chat: &OnDisk, group: &'static Group) -> (isize, Duration) {
    let runtime = &chat.runtime;
    let candidate = Candidate {
        class: runtime.class_of(&chat.key).unwrap().unwrap(),
        addr: chat.addr.clone(),
        key: chat.key.clone(),
        triple: triple(),
    };
    let stopping = Default::default();
    let deadline = tokio::time::Instant::now() + broca_test_support::EVENT_HANG_GUARD;
    let ranked = rank(Arc::clone(runtime), candidate, 0, deadline, &stopping)
        .await
        .expect("the last request is ranked");
    let counting = group.start();
    let started = Instant::now();
    let (ready, phases) = prepare_measured(Arc::clone(runtime), ranked, deadline, &stopping)
        .await
        .unwrap();
    let took = started.elapsed();
    let peak = counting.read().peak;
    assert!(ready, "the rebuilt request is the one sent");
    assert_eq!((phases.request_replays, phases.media_renders), (1, 1));
    (peak, took)
}

/// Runs `test` on a runtime whose threads all count what they allocate in one group.
fn counted<F: std::future::Future<Output = ()>>(test: impl FnOnce(&'static Group) -> F) {
    let group = Group::new();
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .on_thread_start(group.joiner())
        .build()
        .unwrap()
        .block_on(Box::pin(test(group)));
}

fn long(messages: usize, output: usize, window: usize) -> Long {
    let long = Long::new(messages);
    Long {
        window,
        shape: Shape {
            tool_result_bytes: output,
            ..long.shape
        },
        ..long
    }
}

#[test]
fn preparing_a_closed_chats_last_request_holds_no_more_behind_a_longer_history() {
    counted(|group| async move {
        let mut held = Vec::new();
        for messages in [2_000, 8_000] {
            let name = format!("prepared-{messages}");
            let (chat, sent) = chat(&name, &long(messages, 1_200, 200), true).await;
            assert!(sent > 50_000, "a request of {sent} bytes");
            held.push(prepared(&chat, group).await.0);
            let _ = std::fs::remove_dir_all(&chat.dir);
        }
        assert!(
            held[1] < held[0] * 3 / 2,
            "held {held:?} bytes behind 2,000 and 8,000 messages"
        );
    });
}

#[test]
#[ignore = "writes chats of hundreds of megabytes to disk to time a start's preparation"]
fn what_preparing_a_closed_chats_last_request_costs() {
    let sizes =
        std::env::var("BROCA_HOLD_SIZES").unwrap_or_else(|_| "1000,10000,50000,150000".into());
    counted(|group| async move {
        for messages in sizes.split(',').map(|size| size.trim().parse().unwrap()) {
            for saved in [true, false] {
                let name = format!("preparing-{messages}-{saved}");
                let (chat, sent) = chat(&name, &long(messages, 6_000, 800), saved).await;
                let (peak, took) = prepared(&chat, group).await;
                eprintln!(
                    "{messages:>7} messages, index saved {saved:<5}: {:>8.1} ms, {:>7.1} MB held \
                     at most, for a request of {:.1} MB",
                    took.as_secs_f64() * 1e3,
                    peak as f64 / 1e6,
                    sent as f64 / 1e6,
                );
                let _ = std::fs::remove_dir_all(&chat.dir);
            }
        }
    });
}
