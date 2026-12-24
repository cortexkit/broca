//! The mark on a call refused before its tool ran: stored with its result, and shown to no reader.

use super::*;
use broca_protocol::Message;
use broca_session_store::session::StoredEntry;

/// The stored results of `side`'s calls that carry the mark, by call id.
async fn marked(side: &Side) -> Vec<String> {
    let records = side.records().await;
    let marked = records.iter().filter_map(|record| match record {
        Record::ToolReply(reply) if reply.result.refused => {
            Some(reply.result.tool_call_id.0.clone())
        }
        _ => None,
    });
    marked.collect()
}

/// `message` as a build that doesn't know the mark reads it.
fn unmarked(message: &Arc<Message>) -> Arc<Message> {
    let mut message = Message::clone(message);
    for block in &mut message.content {
        if let ContentBlock::ToolResult(result) = block {
            result.refused = false;
        }
    }
    Arc::new(message)
}

/// Calls refused by a hook, by a hook that can't be reached and by the policy are marked. A call
/// the model got wrong, one its provider failed and one its provider answered with a denial are
/// not. No page, entry, digest or move package tells them apart.
#[tokio::test]
async fn the_mark_is_stored_and_no_reader_is_served_it() {
    let side = Side::scripted(
        Cipher::XChaCha20Poly1305,
        Script::new(
            &[
                ("failed", Answer::Error(ToolOutput::error("bad input"))),
                ("denied", Answer::Denied("not today")),
            ],
            &[],
        ),
        vec![
            calls_step(&[
                ("vetoed", "vetoed"),
                ("hook_down", "hook_down"),
                ("forbidden", "forbidden"),
                ("missing", "not_offered"),
                ("failed", "read"),
                ("denied", "read"),
            ]),
            super::super::super::super::tests::text_step("last", "done"),
        ],
    )
    .await;
    let mut live = Live::of(&side).await;
    side.send_planned(false).await;
    live.run_end().await;
    let mut stored = marked(&side).await;
    stored.sort();
    assert_eq!(stored, ["forbidden", "hook_down", "vetoed"]);

    let read = side
        .registry
        .read(opted_request(&side.key, (None, None), (true, false, false)))
        .await
        .unwrap();
    let read = serde_json::to_string(&read).unwrap();
    let display = side.display(Value::Null).await.to_string();
    let told = format!("{:?}{:?}", live.told_at(), live.units);

    drop(live);
    side.closed().await;
    let session = side.stored().await;
    let runtime = side.registry.store_runtime().unwrap();
    let class = runtime.class_of(&side.key).unwrap().unwrap();
    let parts = runtime.parts_for(class, side.cipher);
    let entries = session.compaction_entries(1, usize::MAX).await.unwrap();
    let project = |entry: &StoredEntry| {
        serde_json::to_string(&broca_session_loop::entries::project(entry).unwrap()).unwrap()
    };
    let served: Vec<_> = entries.iter().map(project).collect();
    let without: Vec<_> = entries
        .iter()
        .map(|entry| {
            let mut entry = entry.clone();
            entry.message = unmarked(&entry.message);
            entry.next = entry.next.as_ref().map(unmarked);
            project(&entry)
        })
        .collect();
    assert_eq!(
        served, without,
        "an entry and its digests don't cover the mark"
    );
    let messages = crate::store_export::neutral_messages(
        &session,
        parts,
        0,
        session.conversation.placed,
        &crate::store_export::tests::unread(),
    )
    .await
    .unwrap();
    let package = json!(broca_neutral::package::to_package(&messages).unwrap()).to_string();
    for (surface, text) in [
        ("session.read", read),
        ("the display page", display),
        ("live events", told),
        ("session.entries", served.concat()),
        ("the move package", package),
    ] {
        assert!(text.contains("vetoed"), "{surface} tells of the call");
        assert!(!text.contains("\"refused\""), "{surface}: {text}");
        assert!(!text.contains("refused:"), "{surface}: {text}");
    }
    session.close().await.unwrap();
    assert!(side.registry.stop_and_seal().await);
}

/// Three held calls, one after the other, that their provider settles as never started. The run
/// stores the mark their late results came with, and tells the model only what was settled.
#[tokio::test]
async fn held_calls_that_never_started_are_marked_and_get_no_guidance() {
    let ids = ["one", "two", "three"];
    let mut steps: Vec<_> = ids.iter().map(|id| calls_step(&[(id, "read")])).collect();
    steps.push(super::super::super::super::tests::text_step("last", "done"));
    let answers = ids.map(|id| (id, Answer::Held));
    let side = Side::scripted(Cipher::None, Script::new(&answers, &[]), steps).await;
    let mut live = Live::of(&side).await;
    side.send_planned(false).await;
    let text = |id: &str| format!("This call never ran: its provider settled it as {id}.");
    let mut last = String::new();
    for id in ids {
        // The status names a held call by its key only, and each call has its own.
        let key = broca_test_support::wait_until("the provider holds the call", || async {
            let status = side.status().await;
            match status["held_calls"][0]["call_key"].as_str() {
                Some(key) if key != last => Ok(key.to_owned()),
                _ => Err(status.to_string()),
            }
        })
        .await;
        last.clone_from(&key);
        side.idle().await;
        let synced = side.executor.slots.deposit(
            &side.key,
            &ToolCallId(id.into()),
            &key,
            ToolResult {
                tool_call_id: ToolCallId(id.into()),
                output: ToolOutput::error(text(id)),
                cut: None,
                provider_error_code: None,
                refused: true,
                is_error: true,
            },
        );
        side.registry
            .resume_for_late_result(&side.key)
            .await
            .unwrap();
        broca_test_support::wait_for("the late result is stored", synced, String::new)
            .await
            .unwrap();
    }
    live.run_end().await;
    assert_eq!(marked(&side).await, ids);
    let requests = side.executor.provider.inner.calls();
    let told: Vec<_> = requests
        .last()
        .unwrap()
        .prompt
        .iter()
        .flat_map(|message| &message.content)
        .filter_map(|block| match block {
            ContentBlock::ToolResult(result) => Some(result.output.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(told, ids.map(|id| ToolOutput::error(text(id))));
    drop(live);
    assert!(side.registry.stop_and_seal().await);
}
