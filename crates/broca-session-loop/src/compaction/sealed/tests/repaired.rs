//! A chat whose damaged log was repaired goes on where it was: under the views it had, with every
//! message it still holds.

use broca_session_store::backend::SessionBackend;
use broca_session_store::codec::Id128;
use broca_session_store::record::SendEnded;
use broca_session_store::session::{Recovered, Recovery};

use super::*;

fn answer(run: &str) -> Vec<ContentBlock> {
    vec![text(format!("done {run}"))]
}

/// A chat whose first six messages are sealed, under the view that cuts through them.
async fn compacted() -> Chat {
    let mut chat = Chat::new(true, &anthropic(false), false).await;
    cut_twice(std::slice::from_mut(&mut chat), answer).await;
    chat
}

/// What `backend` holds once one byte at `at` of the log `log` was damaged and the log repaired.
async fn repaired(
    backend: &MemoryBackend,
    log: Id128,
    at: u64,
) -> (&'static MemoryBackend, Recovered) {
    let backend: &'static MemoryBackend = Box::leak(Box::new(backend.snapshot()));
    let end = backend.log_end(&addr(), &log).await.unwrap();
    let mut bytes = backend.read_log(&addr(), &log, 0..end).await.unwrap();
    bytes[at as usize] ^= 0x40;
    backend.set_log(&addr(), &log, bytes);
    let recovery = Session::recover(backend, addr(), &triple(), &key(), 2_000).await;
    let Ok(Recovery::Recovered(recovered)) = recovery else {
        panic!("nothing repaired: {recovery:?}");
    };
    (backend, recovered)
}

/// The next request of a repaired chat is the one an undamaged chat sends, but for the notice that
/// records may be lost. It is sent under the newest view, also when no step had used that yet.
#[tokio::test]
async fn a_repaired_chat_goes_on_under_its_views() {
    for newer in [false, true] {
        for lost in [false, true] {
            let context = format!("newer {newer}, lost {lost}");
            let mut chat = compacted().await;
            if newer {
                let view = chat.view(3, &[Does::Cut(8)], &[]).await;
                chat.accept(view).await;
            }
            let version = if newer { 3 } else { 2 };
            let whole = Box::leak(Box::new(chat.backend.snapshot()));
            let steps = || vec![Step(answer("last"))];
            let want = chat
                .opened(whole)
                .await
                .run("last", vec![person("on")], steps())
                .await;

            let (log, end) = chat.session.open_log();
            if lost {
                let unrelated = Record::SendEnded(SendEnded {
                    submission_id: "never queued".into(),
                    reason: None,
                });
                chat.session.append(&[unrelated], false).await.unwrap();
            }
            let at = if lost { end + 60 } else { 60 };
            let (backend, recovered) = repaired(chat.backend, log, at).await;
            assert_eq!(recovered.loss_aware, lost, "{context}");
            let mut chat = chat.opened(backend).await;
            let got = chat.run("last", vec![person("on")], steps()).await;
            assert_eq!(chat.applied().await, Some(version), "{context}");
            assert_eq!((want.len(), got.len()), (1, 1), "{context}");
            assert_eq!(got[0].applied_view_version, version, "{context}");
            assert_eq!(want[0].applied_view_version, version, "{context}");
            let history = want[0].prompt.len() - 1;
            assert_eq!(
                got[0].prompt.len(),
                want[0].prompt.len() + usize::from(lost),
                "{context}"
            );
            same_messages(
                &context,
                &got[0].prompt[..history],
                &want[0].prompt[..history],
            );
        }
    }
}

/// A power cut took the facts of the first of two messages sent together, or of both, and left
/// the messages. The repaired chat serves both, numbers the next ones after them, and answers.
#[tokio::test]
async fn a_repaired_chat_serves_messages_that_lost_their_facts() {
    for both in [false, true] {
        let context = format!("both {both}");
        let mut chat = compacted().await;
        let before = chat.session.conversation.placed;
        // What a run of two messages writes first, taken from a copy of the chat that ran it.
        let copy = Box::leak(Box::new(chat.backend.snapshot()));
        let mut copy = chat.opened(copy).await;
        let input = vec![person("one"), person("two")];
        copy.run("last", input, vec![Step(answer("last"))]).await;
        let mut started: Vec<Record> = copy
            .session
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .map(|(_, record)| record)
            .skip_while(
                |record| !matches!(record, Record::RunStart(start) if start.run_id == "last"),
            )
            .filter(|record| {
                matches!(
                    record,
                    Record::RunStart(_) | Record::Input(_) | Record::EntryFacts(_)
                )
            })
            .take(5)
            .collect();
        let names: Vec<_> = started.iter().map(Record::name).collect();
        assert_eq!(
            names[1..],
            ["Input", "Input", "EntryFacts", "EntryFacts"],
            "{context}"
        );
        let Record::EntryFacts(second) = started[4].clone() else {
            unreachable!("just checked");
        };
        chat.parts = MemoryParts {
            parts: copy.parts.parts.clone(),
        };
        if both {
            // The last frame is damaged below, so nothing of either message's facts is left.
            started.pop();
        }
        // Where the first facts begin: a copy of the chat with only the records before them.
        let measured = Box::leak(Box::new(chat.backend.snapshot()));
        let mut measured = chat.opened(measured).await;
        let opened = measured.session.open_log().1;
        let head = &started[..3];
        measured.session.append(head, false).await.unwrap();
        let length = measured.session.open_log().1 - opened;

        let (log, end) = chat.session.open_log();
        chat.session.append(&started, false).await.unwrap();
        let (backend, recovered) = repaired(chat.backend, log, end + length + 60).await;
        assert!(recovered.loss_aware, "{context}");
        // Twice, as the next process opens it.
        for _ in 0..2 {
            let chat = chat.opened(backend).await;
            let entries = chat.entries().await;
            let said: Vec<_> = entries
                .iter()
                .filter(|entry| entry.ordinal > before)
                .map(|entry| entry.ordinal)
                .collect();
            assert_eq!(said, [before + 1, before + 2, before + 3], "{context}");
            let mids: std::collections::BTreeSet<_> =
                entries.iter().map(|entry| entry.mid.clone()).collect();
            assert_eq!(mids.len(), entries.len(), "{context}: each has its own id");
            let kept = &entries[before as usize + 1];
            assert_eq!(kept.mid == second.mid, !both, "{context}");
        }
        let mut chat = chat.opened(backend).await;
        let sent = chat
            .run("next", vec![person("on")], vec![Step(answer("next"))])
            .await;
        // Every text the model was sent, without the part number in front of it.
        let said: Vec<_> = sent[0]
            .prompt
            .iter()
            .flat_map(|message| &message.content)
            .filter_map(|block| match block {
                ContentBlock::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .map(|text| {
                let numbered = text.strip_prefix('§');
                let numbered = numbered.and_then(|text| text.split_once("§ "));
                numbered.map_or(text, |(_, text)| text)
            })
            .collect();
        for asked in ["one", "two", "Storage damage removed records"] {
            let times = said.iter().filter(|text| text.starts_with(asked)).count();
            assert_eq!(times, 1, "{context}, {asked}: {said:?}");
        }
        let mut high = 0;
        for stored in chat
            .session
            .compaction_entries(before, usize::MAX)
            .await
            .unwrap()
        {
            let facts = stored.state.facts.expect("every message has its facts");
            assert!(facts.tag_base >= high, "{context}: numbers never go back");
            high = facts.tag_base;
        }
    }
}
