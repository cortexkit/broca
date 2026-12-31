//! Questions that name what they ask for: a message id, a part number, a call, a picture, an
//! output that a reply cites. Each is asked for something in every place of the chat.

use cortexkit_role_llm_runner::errors::{UNKNOWN_CALL, UNKNOWN_TAG};
use cortexkit_role_llm_runner::tag_read::TagReadRequest;
use sha2::{Digest as _, Sha256};

use super::super::tag_map_tests::later_run;
use super::*;

/// The sample's pictures: one in a message, and one in a tool result.
const LAMP: &[u8] = b"sample picture of a lamp";
const DRAWING: &[u8] = b"sample drawing of a kitchen";

/// The bytes that the session `key` serves for the picture `bytes`, asked for as an app does.
pub async fn picture(side: &Side, key: &BindIdentity, bytes: &[u8]) -> Result<Vec<u8>, ServeError> {
    use base64::Engine as _;
    let sha256 = sample::manifest::to_hex(&Sha256::digest(bytes));
    let mut read = Vec::new();
    while read.len() < bytes.len() {
        let params = json!({"sha256": sha256, "offset": read.len(), "length": 10});
        let reply = side.registry.media_read(key, params).await?;
        assert_eq!(reply["size"], bytes.len());
        let data = reply["data"].as_str().unwrap();
        let data = base64::engine::general_purpose::STANDARD.decode(data);
        read.extend(data.unwrap());
    }
    Ok(read)
}

/// The answer to a tag read by the chat's owner, or the code of its refusal.
pub async fn tag_read(
    side: &Side,
    key: &BindIdentity,
    tag: u64,
    call_key: &str,
    history: bool,
) -> Result<Value, ServeError> {
    let mut request = json!({"tag": tag, "call_key": call_key});
    if history {
        request["window"] = json!("history");
    }
    let request: TagReadRequest = serde_json::from_value(request).unwrap();
    let scope = broca_protocol::SendScope::Unstamped;
    let owner = chat::owner();
    let answer = side
        .registry
        .tag_read(key, &request, Some(&owner), &scope)
        .await?;
    Ok(serde_json::to_value(answer.unwrap()).unwrap())
}

/// What the reply at message `ordinal` cites: the record of each reference, and the text of the
/// output it opens.
pub async fn cited(side: &Side, key: &BindIdentity, ordinal: u64) -> Vec<(Value, Option<String>)> {
    let request = json!({
        "form": "display", "from_ordinal": ordinal, "limit": 1, "include_sealed": true,
    });
    let page = history(side, key, request).await;
    let set = &page["messages"][0]["row"]["output_refs"]["set_id"];
    let request = serde_json::from_value(json!({"set_id": set})).unwrap();
    let listed = side.registry.output_refs(key, &request).await;
    let listed = serde_json::to_value(listed.unwrap().unwrap()).unwrap();
    let mut found = Vec::new();
    for record in listed["records"].as_array().unwrap() {
        let request = json!({"ref_id": record["ref_id"], "offset": 0, "length": 1000});
        let request = serde_json::from_value(request).unwrap();
        let output = side.registry.output_ref_read(key, &request).await;
        let output = output.unwrap().ok().map(|output| {
            use base64::Engine as _;
            let output = serde_json::to_value(output).unwrap();
            let data = output["data"].as_str().unwrap();
            let data = base64::engine::general_purpose::STANDARD.decode(data);
            String::from_utf8(data.unwrap()).unwrap()
        });
        found.push((record.clone(), output));
    }
    found
}

pub fn code(refused: &ServeError) -> &str {
    match refused {
        ServeError::TagReadRefused { code, .. } => code,
        other => panic!("{other:?}"),
    }
}

/// The keys of the calls of the chat's messages, with the number of the message that made each.
async fn call_keys(chat: &Chat) -> Vec<(u64, String)> {
    let mut keys = Vec::new();
    for ordinal in 1..=chat.first() + 5 {
        // The sample's message that was never listed.
        if ordinal == chat.parts[2].part.first + 7 {
            continue;
        }
        let read = read_one(&chat.side, &chat.side.key, ordinal).await;
        for time in read["tool_times"].as_array().into_iter().flatten() {
            keys.push((ordinal, time["call_key"].as_str().unwrap().to_owned()));
        }
    }
    keys
}

/// Every message is found by its id: by a page after it, by a cursor around it, and as an entry.
#[test]
fn a_message_id_is_found_in_every_part() {
    on_a_large_stack("a_message_id_is_found_in_every_part", || async {
        let chat = chat(vec![]).await;
        let (side, key) = (&chat.side, &chat.side.key);
        let newest = chat.first() + 5;
        let mut alone = Alone::default();
        for ordinal in 1..=newest {
            alone.ask(side, key, ordinal).await;
        }
        let mids: Vec<(u64, String)> = alone
            .entries
            .iter()
            .map(|(ordinal, entry)| (*ordinal, entry["mid"].as_str().unwrap().to_owned()))
            .collect();
        for (ordinal, mid) in &mids {
            let mut request = SessionReadRequest::new(key.clone(), None, Some(1));
            request.after_mid = Some(mid.clone());
            request.include_sealed = true;
            let page = side.registry.read(request).await.unwrap();
            let unlisted = chat.parts[2].part.first + 7;
            let next = page.messages.first().map(|message| message.ordinal);
            let expected = (*ordinal < newest && ordinal + 1 != unlisted).then_some(ordinal + 1);
            assert_eq!(next, expected, "after {mid}");

            let request = json!({"from_mid": mid, "limit": 1, "include_sealed": true});
            let page = history(side, key, request).await;
            if *ordinal != unlisted {
                let found = by_number(&page, "messages")[0].0;
                assert_eq!(found, *ordinal, "from {mid}");
            }
        }
        // All at once, the newest first, and one that nobody has.
        let mut asked: Vec<&str> = mids.iter().rev().map(|(_, mid)| mid.as_str()).collect();
        asked.push("nobody has this");
        let page = entries(side, key, json!({"by": "mids", "mids": asked})).await;
        let page = page.unwrap();
        let found: BTreeMap<u64, Value> = by_number(&page, "entries").into_iter().collect();
        same("session.entries by id", &alone.entries, &found);
        assert!(page.get("unanswered").is_none(), "{page}");

        let mut request = SessionReadRequest::new(key.clone(), None, Some(1));
        request.after_mid = Some("nobody has this".into());
        let refused = side.registry.read(request).await.unwrap_err();
        assert!(matches!(refused, ServeError::UnknownMid(_)), "{refused:?}");
    });
}

/// Every part number names the same part for each operation that takes one, wherever the call is
/// that asks, and the messages of the first part answer as they do in their own session.
#[test]
fn a_part_number_and_a_call_key_are_found_in_every_part() {
    on_a_large_stack(
        "a_part_number_and_a_call_key_are_found_in_every_part",
        || async {
            let chat = chat(vec![]).await;
            let (side, key) = (&chat.side, &chat.side.key);
            let mut alone = Alone::default();
            for ordinal in 1..=chat.first() + 5 {
                alone.ask(side, key, ordinal).await;
            }
            let rows: Vec<&Value> = alone.map.values().flatten().collect();
            let tag = |row: &Value| row["tag"].as_u64().unwrap();
            let mut tags: Vec<u64> = rows.iter().map(|row| tag(row)).collect();
            let highest = *tags.last().unwrap();
            // Numbers in the gaps that the sample leaves, and one that is still free.
            tags = (1..=highest + 1).collect();
            let page = entries(side, key, json!({"by": "tags", "tags": tags})).await;
            let page = page.unwrap();
            let found: BTreeMap<u64, Value> = by_number(&page, "entries").into_iter().collect();
            let mut numbered = alone.entries.clone();
            numbered.retain(|ordinal, _| found.contains_key(ordinal));
            same("session.entries by number", &numbered, &found);
            for row in &rows {
                let ordinal = row["ordinal"].as_u64().unwrap();
                assert!(found.contains_key(&ordinal), "{row}");
            }

            let keys = call_keys(&chat).await;
            let place = |ordinal: u64| chat.borders().partition_point(|border| *border < ordinal);
            let callers: Vec<usize> = keys.iter().map(|(ordinal, _)| place(*ordinal)).collect();
            for part in 0..4 {
                assert!(callers.contains(&part), "a call in place {part}: {keys:?}");
            }
            for (caller, call_key) in &keys {
                for asked in &tags {
                    let row = rows.iter().find(|row| tag(row) == *asked);
                    let row = row.filter(|row| row["ordinal"].as_u64().unwrap() < *caller);
                    let answer = tag_read(side, key, *asked, call_key, true).await;
                    let Some(row) = row else {
                        let refused = answer.unwrap_err();
                        assert_eq!(code(&refused), UNKNOWN_TAG, "{asked} for {call_key}");
                        continue;
                    };
                    let answer = answer.unwrap_or_else(|error| {
                        panic!("{asked} for {call_key} of message {caller}: {error:?}")
                    });
                    assert_eq!(answer["entry"]["ordinal"], row["ordinal"], "{asked}");
                    assert_eq!(answer["part"], row["part"], "{asked}");
                    let closed = matches!(place(row["ordinal"].as_u64().unwrap()), 1 | 2);
                    let shape = answer.get("row_shape").and_then(Value::as_str);
                    assert_eq!(shape, closed.then_some("broca"), "{asked}");
                }
            }
            // Without the history window only what the call's own request showed counts. The session
            // that made the call and the one that goes on have to agree on that.
            let (_, first) = &keys[0];
            for asked in 1..=highest {
                for history in [true, false] {
                    let before = tag_read(side, &chat.old, asked, first, history).await;
                    let now = tag_read(side, key, asked, first, history).await;
                    match (before, now) {
                        (Ok(before), Ok(now)) => assert_eq!(before, now, "{asked}"),
                        (Err(before), Err(now)) => assert_eq!(code(&before), code(&now), "{asked}"),
                        (before, now) => panic!("{asked}: {before:?}, now {now:?}"),
                    }
                }
            }
            let unknown = tag_read(side, key, 1, "nobody made this", true).await;
            assert_eq!(code(&unknown.unwrap_err()), UNKNOWN_CALL);
        },
    );
}

/// A picture is served from the part that holds it, whether or not a page showed it before.
#[test]
fn a_picture_is_found_in_every_part() {
    on_a_large_stack("a_picture_is_found_in_every_part", || async {
        let chat = chat(vec![]).await;
        let (side, key) = (&chat.side, &chat.side.key);
        for bytes in [chat::PHOTO, LAMP, DRAWING] {
            assert_eq!(picture(side, key, bytes).await.unwrap(), bytes);
        }
        // The message of a picture that is gone reads as usual, but asking for the picture again
        // can't help.
        for bytes in [b"nobody sent this".as_slice(), chat::GONE] {
            let unknown = picture(side, key, bytes).await.unwrap_err();
            assert!(
                matches!(&unknown, ServeError::Upload(error) if error.code == "unknown_media"),
                "{unknown:?}"
            );
        }
        // Each part was read through once, not once for each question.
        let store = chat.store();
        let before = store
            .chat_parts
            .reads
            .load(std::sync::atomic::Ordering::Relaxed);
        picture(side, key, b"nobody sent this").await.unwrap_err();
        let after = store
            .chat_parts
            .reads
            .load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(after, before, "a second question for an unknown picture");
    });
}

/// A new reply can cite a tool output of any part, and the output's text is served.
#[test]
fn an_output_that_a_reply_cites_is_found_in_every_part() {
    on_a_large_stack(
        "an_output_that_a_reply_cites_is_found_in_every_part",
        || async {
            let cites = "Compare $$tc(5), $$tc(12) and $$tc(22).";
            let chat = chat(vec![text_step("b4", cites)]).await;
            let (side, key) = (&chat.side, &chat.side.key);
            later_run(side, "s3", "compare them").await;
            let mut read = Vec::new();
            for (record, output) in cited(side, key, chat.first() + 7).await {
                assert_eq!(record["state"], "resolved", "{record}");
                read.push(output.unwrap());
            }
            assert_eq!(read, ["file contents", "file contents", "the second file"]);
        },
    );
}
