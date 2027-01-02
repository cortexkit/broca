//! Pages of window messages whose content was released from memory.

use broca_protocol::content::{ContentBlock, Message, ToolCall, ToolOutput, ToolResult};
use broca_protocol::ids::{MessageId, ToolCallId};
use broca_protocol::request::ModelHandle;
use futures::executor::block_on;
use std::sync::Arc;

use super::{addr, deployment, input, triple};
use crate::backend::{LocalBackend, MemoryBackend, SessionBackend};
use crate::idindex::open_record_reads;
use crate::keys::Cipher;
use crate::record::{Assistant, Record, ToolReply};
use crate::session::Session;

cipher_tests!(
    a_page_of_released_messages_is_read_at_once_and_each_record_once,
    a_page_can_begin_at_a_turns_results,
    records_far_apart_are_read_apart,
    one_read_holds_at_most_four_mebibytes,
);

/// A tool turn: an assistant message with a signed thought and `calls` calls, and their replies.
fn turn(nth: usize, calls: usize, result: &str) -> Vec<Record> {
    let model: ModelHandle =
        serde_json::from_value(serde_json::json!({"provider_module_id": "p", "model_id": "m"}))
            .unwrap();
    let id = |call: usize| ToolCallId(format!("call-{nth}-{call}"));
    let mut content = vec![ContentBlock::Reasoning {
        text: format!("Turn {nth} looks at the next files.").into(),
        signature: Some("QmFzZTY0/".repeat(180).into()),
    }];
    content.extend((0..calls).map(|call| {
        ContentBlock::ToolCall(ToolCall {
            tool_call_id: id(call),
            tool_name: "read".into(),
            input: serde_json::json!({"path": format!("src/part-{nth}-{call}.rs")}).into(),
            thought_signature: None,
            provider_state: None,
        })
    }));
    let mut records = vec![Record::Assistant(Assistant {
        run_id: "r".into(),
        step_id: 1,
        provider_message_id: MessageId(format!("m-{nth}")),
        message: Arc::new(Message::assistant_from(content, model)),
        usage: None,
        written_at_ms: None,
        last_content_at_ms: None,
        budget_finalize: None,
        tags_v1: None,
        pruned: Vec::new(),
        fallback_reasoning: Vec::new(),
    })];
    records.extend((0..calls).map(|call| {
        Record::ToolReply(ToolReply {
            run_id: "r".into(),
            batch_id: Some("b".into()),
            result: ToolResult {
                tool_call_id: id(call),
                output: ToolOutput::Text {
                    text: format!("{nth}.{call} {result}").into(),
                },
                cut: None,
                provider_error_code: None,
                refused: false,
                is_error: false,
            },
            finished_at_ms: None,
            tags_v1: None,
            media: Vec::new(),
        })
    }));
    records
}

/// A session of `turns` tool turns, each after an input, whose window messages are all released
/// but the newest, and those messages as they were.
async fn released<B: SessionBackend>(
    backend: B,
    cipher: Cipher,
    turns: usize,
    result: &str,
) -> (Session<B>, Vec<Arc<Message>>) {
    let mut session = Session::create(backend, addr(), triple(), &deployment(cipher), false)
        .await
        .unwrap();
    for nth in 0..turns {
        let mut records = vec![input(&format!("question {nth}"))];
        records.extend(turn(nth, 1 + nth % 3, result));
        session.append(&records, true).await.unwrap();
    }
    session.append(&[input("the newest")], true).await.unwrap();
    let whole = session.conversation.held_messages().unwrap();
    let start = session.conversation.window_start();
    let blocks: Vec<_> = (start..)
        .zip(&whole)
        .map(|(ordinal, message)| (ordinal, (0..message.content.len()).collect()))
        .collect();
    session.release(&blocks);
    assert_eq!(
        session.conversation.released_ordinals().len(),
        whole.len() - 1
    );
    (session, whole)
}

/// The records of neighbouring messages lie next to each other in the log, so one read gets them
/// all, and the two messages of a tool turn share their records.
fn a_page_of_released_messages_is_read_at_once_and_each_record_once(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let (session, whole) = released(&backend, cipher, 9, "a line of the file").await;
        let before = (open_record_reads(), backend.log_reads());
        let entries = session.window_entries_whole(1, whole.len()).await.unwrap();
        let read: Vec<_> = entries.into_iter().map(|entry| entry.message).collect();
        assert_eq!(read, whole);
        // Nine inputs, nine assistant messages, and three times one, two and three replies.
        assert_eq!(open_record_reads() - before.0, 9 + 9 + 18);
        assert_eq!(backend.log_reads() - before.1, 1);
    });
}

/// The results are folded from the same records as the calls before them, which this page doesn't
/// have.
fn a_page_can_begin_at_a_turns_results(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let (session, whole) = released(&backend, cipher, 3, "a line of the file").await;
        let entries = session.window_entries_whole(6, 3).await.unwrap();
        let read: Vec<_> = entries.into_iter().map(|entry| entry.message).collect();
        assert_eq!(read, whole[5..8]);
        let one = session.window_message_whole(6).await.unwrap();
        assert_eq!(one, whole[5]);
    });
}

/// Reading over a long stretch that nobody asked for costs more than a second read.
fn records_far_apart_are_read_apart(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let (session, whole) = released(&backend, cipher, 3, &"x".repeat(100 << 10)).await;
        // The first and the second turn's questions, with the first turn's long reply between them.
        let before = backend.log_reads();
        let read = session.window_messages_whole(&[1, 4]).await.unwrap();
        assert_eq!((&read[&1], &read[&4]), (&whole[0], &whole[3]));
        assert_eq!(backend.log_reads() - before, 2);
    });
}

/// A page of long results doesn't bring all of them into memory a second time at once.
fn one_read_holds_at_most_four_mebibytes(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        // Replies of 1, 2, 3 and 1 times 1.5 MiB: two fit into one read.
        let (session, whole) = released(&backend, cipher, 4, &"x".repeat(3 << 19)).await;
        let before = backend.log_reads();
        let entries = session.window_entries_whole(1, whole.len()).await.unwrap();
        let read: Vec<_> = entries.into_iter().map(|entry| entry.message).collect();
        assert_eq!(read, whole);
        assert_eq!(backend.log_reads() - before, 4);
    });
}

/// How long pages of a chat on disk take, for a look at a change of this path:
/// `cargo test --release -p broca-session-store --lib window_reads -- --ignored --nocapture`.
#[test]
#[ignore = "it measures and checks nothing"]
fn how_long_pages_of_released_messages_take() {
    let root = std::env::temp_dir().join(format!("broca-window-reads-{}", std::process::id()));
    let backend = LocalBackend::new(&root);
    let line = "    let value = read(path).map_err(|error| refused(error))?;\n";
    let sizes = [100, 400];
    block_on(async {
        let cipher = Cipher::XChaCha20Poly1305;
        let (session, _) = released(&backend, cipher, 160, &line.repeat(50)).await;
        for limit in sizes {
            let mut took = Vec::new();
            for _ in 0..30 {
                let start = std::time::Instant::now();
                let page = session.window_entries_whole(20, limit).await.unwrap();
                took.push(start.elapsed());
                assert_eq!(page.len(), limit);
            }
            took.sort();
            println!(
                "{limit} messages: median {:?}, best {:?}",
                took[15], took[0]
            );
        }
    });
    std::fs::remove_dir_all(&root).unwrap();
}
