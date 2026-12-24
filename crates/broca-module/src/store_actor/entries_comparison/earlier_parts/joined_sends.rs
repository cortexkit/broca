//! A message into which another runner's host wrote several sends. Readers draw each send as a message
//! of its own, so every read says which bytes are whose words.

use broca_protocol::content::Message;
use broca_session_store::head::EarlierPart;

use super::super::tag_map_tests::{note_a_tool, writer};
use super::sample::source;
use super::*;

/// The words that the list `sends` names in the texts of `message`, as `session.read` serves them,
/// each with its sender.
fn words(sends: &Value, message: &Value) -> Vec<(String, String)> {
    let message: Message = serde_json::from_value(message.clone()).unwrap();
    let sends = sends.as_array().into_iter().flatten().map(|send| {
        let at = |name: &str| send[name].as_u64().unwrap() as usize;
        let broca_protocol::ContentBlock::Text { text } = &message.content[at("part")] else {
            panic!("{send} names no text");
        };
        let words = text.as_str()[at("start")..at("end")].to_owned();
        (send["sender"].as_str().unwrap().to_owned(), words)
    });
    sends.collect()
}

/// The contract's own check takes the entry, and a reader that draws the display row as the contract
/// says finds the same words on it.
fn as_the_contract_reads(entry: &Value, shown: &Value, sent: &[(String, String)]) {
    use cortexkit_role_llm_runner::{display::DisplayEntry, read::ReadMessage};
    let message: Message = serde_json::from_value(entry["message"].clone()).unwrap();
    let texts = message.content.iter().map(|block| match block {
        broca_protocol::ContentBlock::Text { text } => Some(text.as_str()),
        _ => None,
    });
    let texts: Vec<_> = texts.collect();
    let entry: ReadMessage = serde_json::from_value(entry.clone()).unwrap();
    entry.check_joined_sends("user", &texts).unwrap();
    let shown: DisplayEntry = serde_json::from_value(shown.clone()).unwrap();
    let words = shown.row.joined_send_words(shown.part_keys.as_deref());
    let sent: Vec<_> = sent.iter().map(|(_, words)| words.as_str()).collect();
    assert_eq!(words, Some(sent));
}

fn expected(sends: &[(&str, &str)]) -> Vec<(String, String)> {
    let sends = sends.iter();
    sends
        .map(|(sender, words)| ((*sender).to_owned(), (*words).to_owned()))
        .collect()
}

/// The session has the message among its own: it came with the chat and is in use. Or it is in a
/// part that the other module wrote.
#[test]
fn every_read_says_whose_words_a_message_holds() {
    on_a_large_stack("every_read_says_whose_words_a_message_holds", || async {
        for in_use in [false, true] {
            let steps = vec![
                text_step("a1", "Done."),
                tool_step("a2"),
                text_step("a3", "It says file contents."),
            ];
            let mut side = side(steps, false, true).await;
            let archives = side.dir.join("closed-history");
            let deployment = chat::deployment();
            let plain = chat::plain(1, 0, 2, 2);
            let start = chat::archive_locked(&archives, "start", (1, 0), plain, &deployment).await;
            let sample = source::archives().unwrap().remove(3);
            assert_eq!(sample.store, "joined-sends");
            let mut sample = chat::shifted(sample, &start.part);
            let mut parts: Vec<EarlierPart> = vec![start];
            if in_use {
                side.key = chat::continuing(&side, &parts, "in-use").await;
                // The message that answers an earlier call can't stand like this in a chat that
                // goes on, so only the first one is taken.
                sample[0].rows.truncate(1);
                let row = &sample[0].rows[0].facts;
                let ids = vec![(row.mid.clone(), row.ordinal)];
                let (mut records, media) = sample[0].records();
                if let broca_session_store::record::Record::RunStart(start) = &mut records[0] {
                    start.principal = Some(serde_json::to_value(chat::owner()).unwrap());
                }
                let mut session = writer(&side).await;
                let receipt = sample[0].receipt();
                let imported = session.append_import(&records, media, ids, &receipt);
                imported.await.unwrap();
                session.close().await.unwrap();
            } else {
                parts.push(chat::archive(&archives, "joined", &parts[0].part, sample).await);
                side.key = chat::continuing(&side, &parts, "closed").await;
            }
            note_a_tool(&side, ["r1", "q1", "r2"]).await;

            let mut alone = Alone::default();
            for ordinal in 1..=5 {
                alone.ask(&side, &side.key, ordinal).await;
            }
            let of = |kept: &BTreeMap<u64, Value>, ordinal: u64, member: &str| {
                kept[&ordinal].pointer(member).cloned().unwrap_or_default()
            };
            let mut sent = vec![(
                3,
                expected(&[
                    ("sample-sender", "Größer, bitte."),
                    ("sample-sender", "And the lamp?"),
                    ("another-sender", "It's late."),
                ]),
            )];
            if !in_use {
                sent.push((
                    5,
                    expected(&[
                        ("sample-sender", "Is it on?"),
                        ("sample-sender", "Never mind."),
                    ]),
                ));
            }
            for (ordinal, sent) in &sent {
                let list = of(&alone.read, *ordinal, "/joined_sends");
                assert_eq!(words(&list, &alone.read[ordinal]["message"]), *sent);
                assert_eq!(of(&alone.display, *ordinal, "/row/joined_sends"), list);
                assert_eq!(of(&alone.raw, *ordinal, "/joined_sends"), Value::Null);
                as_the_contract_reads(&alone.read[ordinal], &alone.display[ordinal], sent);
            }
            let first = of(&alone.read, 3, "/joined_sends");
            assert_eq!(first[1]["send_id"], "send-2");
            assert_eq!(first[1]["client_message_id"], "client-901b");
            assert_eq!(first[2]["notice"], true);
            assert_eq!(
                first[2]["speaks_for"],
                json!({"agent_id": "sample-agent", "name": "Clock"})
            );
            let told = alone
                .read
                .values()
                .filter(|row| row.get("joined_sends").is_some());
            assert_eq!(told.count(), sent.len(), "no other message has a list");

            // Only a reader that asks for display facts gets it.
            let mut request = SessionReadRequest::new(side.key.clone(), Some(3), Some(1));
            request.include_sealed = true;
            let page = side.registry.read(request).await.unwrap();
            let page = serde_json::to_value(page).unwrap();
            assert!(!page.to_string().contains("joined_sends"), "{page}");
        }
    });
}
