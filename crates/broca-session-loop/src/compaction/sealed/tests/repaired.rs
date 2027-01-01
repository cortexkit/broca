//! A chat whose damaged log was repaired goes on where it was: under the views it had, with every
//! message it still holds.

use broca_session_store::backend::SessionBackend;
use broca_session_store::codec::Id128;
use broca_session_store::record::{AuthRefrozen, PrepaidRefusal, SendEnded};
use broca_session_store::session::{Recovered, Recovery};

use super::*;

fn answer(run: &str) -> Vec<ContentBlock> {
    vec![text(format!("done {run}"))]
}

fn routed_key(key: &str) -> Value {
    serde_json::json!({
        "credential_id": key, "resolved_credential_id": key, "auth_method": "apikey",
        "account_decision": {
            "path": "routed", "admission_id": "admission", "decision_id": key,
            "conversation_key": "conversation", "routed_ref": key,
        },
    })
}

#[tokio::test]
async fn recorded_request_rebuild_checks_prepaid_refusals_in_sealed_history() {
    let config = anthropic(false);
    let run = "refusal";
    let mut chat = Chat::new(false, &config, false).await;
    let sent = chat
        .run(run, vec![person("hello")], vec![Step(answer(run))])
        .await;
    let mut prefix = Vec::new();
    let mut original = None;
    for (_, record) in chat.session.records_from(1).await.unwrap() {
        match record {
            Record::RunStart(mut start) => {
                start.auth_selection = Some(routed_key("first"));
                prefix.push(Record::RunStart(start));
            }
            Record::Attempt(attempt) => {
                original = Some(attempt);
                break;
            }
            Record::WriterOpened(_) => {}
            other => prefix.push(other),
        }
    }
    let original = original.unwrap();
    let refused = |key: &str| {
        let mut attempt = original.clone();
        attempt.outcome = "http_error".into();
        attempt.http_status = Some(402);
        attempt.served_account_ref = None;
        attempt.reached_cache = None;
        attempt.requested_cache_ttl_ms = None;
        attempt.first_content_at_ms = None;
        attempt.last_content_at_ms = None;
        attempt.estimated.clear();
        attempt.prepaid_refusal = Some(Box::new(PrepaidRefusal {
            credential_id: key.into(),
            routed_account: key.into(),
            observed_at_ms: 100,
            error: serde_json::json!({
                "class": "permanent", "status": 402, "provider_code": "billing_exhausted",
                "message": "synthetic balance exhausted",
            })
            .into(),
        }));
        Record::Attempt(attempt)
    };

    let store = MemoryBackend::default();
    let mut intact = Session::create(&store, addr(), triple(), &key(), false)
        .await
        .unwrap();
    intact.append(&prefix, true).await.unwrap();
    intact.append(&[refused("first")], true).await.unwrap();
    let (log, lost) = intact.open_log();
    intact
        .append(
            &[Record::AuthRefrozen(AuthRefrozen {
                replaces: None,
                run_id: run.into(),
                ts_ms: None,
                auth_selection: routed_key("second"),
            })],
            false,
        )
        .await
        .unwrap();
    let second = intact.append(&[refused("second")], false).await.unwrap();
    let (repaired_store, recovery) = repaired(&store, log, lost + 60).await;
    assert_eq!(recovery.interrupted_runs, [run]);

    intact.seal(None, 3_000).await.unwrap();
    let records = intact.records_from(1).await.unwrap();
    let rebuilt = crate::recorded_request::rebuild(
        &intact,
        &records,
        &chat.parts,
        &bind(),
        run,
        Some(1),
        Through::Request,
    )
    .await
    .unwrap();
    assert_eq!(body(&config, &rebuilt.opts), body(&config, &sent[0]));

    let repaired = Session::load(repaired_store, addr(), &triple(), &key())
        .await
        .unwrap();
    let records = repaired.records_from(1).await.unwrap();
    assert!(records.contains(&(second, refused("second"))));
    let (_, end) = repaired.open_log();
    let head = repaired_store.read_head(&addr()).await.unwrap();
    let Err(error) = crate::recorded_request::rebuild(
        &repaired,
        &records,
        &chat.parts,
        &bind(),
        run,
        Some(1),
        Through::Request,
    )
    .await
    else {
        panic!("strict historical fold accepted the second Attempt");
    };
    assert!(
        error.contains("already has pending prepaid refusal evidence"),
        "{error}"
    );
    assert_eq!(repaired.open_log().1, end);
    assert_eq!(repaired_store.read_head(&addr()).await.unwrap(), head);
    assert_eq!(repaired.records_from(1).await.unwrap(), records);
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
