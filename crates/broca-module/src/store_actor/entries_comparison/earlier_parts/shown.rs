//! Messages that another runner reads from a part with the library, and shows with the shared code.

use broca_protocol::caller_message::{served, ServedMedia};
use broca_protocol::content::Message;
use broca_session_store::backend::LocalBackend;
use broca_session_store::head::EarlierPart;
use broca_session_store::session::{PageDirection, SealedPart, StoredEntry};
use cortexkit_role_llm_runner::read::MediaMode;

use super::super::tag_map_tests::{later_run, note_a_tool, seal_before, writer};
use super::*;

/// Every message of `part`, as the library reads it from the store in `root`.
async fn library(root: std::path::PathBuf, part: &EarlierPart) -> Vec<StoredEntry> {
    let backend = LocalBackend::new(root);
    let opened = SealedPart::open(backend, &chat::deployment(), &part.part).await;
    let entries = opened.unwrap();
    let entries = entries.entries(1, PageDirection::Forward, usize::MAX).await;
    entries.unwrap()
}

/// Compares what `session.read` answers for each of `entries` with what the shared code serves of
/// it as the library gives it, however media are asked for.
async fn compare(side: &Side, key: &BindIdentity, entries: &[StoredEntry]) {
    for entry in entries {
        for (media, tool_media, asked) in [
            (MediaMode::Inline, false, ServedMedia::Inline),
            (MediaMode::Blocks, false, ServedMedia::BlocksWithIdentity),
            (
                MediaMode::MediaRefs,
                true,
                ServedMedia::Refs { tool_media: true },
            ),
        ] {
            let mut request = SessionReadRequest::new(key.clone(), Some(entry.ordinal), Some(1));
            request.include_sealed = true;
            request.media = media;
            request.tool_media = tool_media;
            let page = side.registry.read(request).await.unwrap();
            // A message that was never listed has no row in `session.read`.
            let Some(message) = page
                .messages
                .first()
                .filter(|at| at.ordinal == entry.ordinal)
            else {
                continue;
            };
            let read = serde_json::to_value(message).unwrap();
            let shown = served(&entry.message, entry.ordinal, asked).unwrap();
            assert_eq!(shown.message, read["message"], "message {}", entry.ordinal);
        }
    }
}

fn text(message: &Value) -> &str {
    message["message"]["content"][0]["text"].as_str().unwrap()
}

/// A model's reply repeats part numbers, at its start and further on. The library's row of it,
/// shown by the shared code, is what `session.read` answers, and so are the parts of a chat that
/// holds rows of both modules.
#[test]
fn a_row_of_a_part_shows_as_session_read_serves_it() {
    on_a_large_stack(
        "a_row_of_a_part_shows_as_session_read_serves_it",
        || async {
            let echo = "§1§ First, §2§ then the rest.";
            let steps = vec![
                text_step("a1", echo),
                tool_step("a2"),
                text_step("a3", "§5§ It says §412§ file contents."),
                text_step("a4", "Third."),
            ];
            let side = side(steps, false, true).await;
            note_a_tool(&side, ["r1", "q1", "r2"]).await;
            later_run(&side, "r3", "third").await;
            seal_before(&side, "r3", "third").await;
            let session = writer(&side).await;
            let part = EarlierPart {
                store: crate::chat_parts::OWN_STORE.into(),
                part: session.sealed_part().await.unwrap().unwrap(),
            };
            session.close().await.unwrap();
            let entries = library(side.dir.join(broca_records::SESSION_STORAGE_DIR), &part).await;
            assert_eq!(entries.len(), 6);
            compare(&side, &side.key, &entries).await;

            // The stored reply has the numbers, and neither reader shows them.
            let stored = serde_json::to_value(&entries[1].message).unwrap();
            assert_eq!(stored["content"][0]["text"], echo);
            for ordinal in [2, 6] {
                let read = read_one(&side, &side.key, ordinal).await;
                assert!(!text(&read).contains('§'), "{read}");
            }
            // The numbers the parts were shown with are those of the session.
            let whole = SessionReadRequest::new(side.key.clone(), Some(1), Some(6));
            let page = side.registry.read(whole).await.unwrap();
            for (entry, read) in entries.iter().zip(&page.messages) {
                let parts = |message: &Message| message.part_tags().map(|tags| tags.parts.clone());
                assert_eq!(
                    parts(&entry.message),
                    parts(&read.message),
                    "{}",
                    entry.ordinal
                );
            }

            // Read through a session that goes on, and beside a part of the other module, whose reply
            // repeats a number too.
            let mut rows = chat::plain(7, part.part.through.tag_checkpoint, 2, 2);
            let reply = vec![ContentBlock::Text {
                text: "§9§ From §3§ elsewhere.".into(),
            }];
            rows[0].rows[1].message = Message::new(broca_protocol::content::Role::Assistant, reply);
            let archives = side.dir.join("closed-history");
            let other = chat::archive(&archives, "other", &part.part, rows).await;
            let parts = [part, other];
            let key = chat::continuing(&side, &parts, "s2").await;
            compare(&side, &key, &entries).await;
            let other = library(archives, &parts[1]).await;
            compare(&side, &key, &other).await;
            assert!(!text(&read_one(&side, &key, 8).await).contains('§'));
        },
    );
}
