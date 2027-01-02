//! Sealed sessions that the other module wrote, and what its own reader answers from them.
//!
//! `scripts/pack-sealed-pairs.py` packs a recording of that module into the fixtures here. The
//! key in each is a published test key.

use std::collections::BTreeSet;

use broca_session_store::head::EarlierPart;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::session::{PartRef, PartThrough};

use super::super::tag_map_tests::note_a_tool;
use super::*;

const HARNESSES: [(&str, &str); 4] = [
    (
        "antigravity",
        include_str!("../../../../tests/fixtures/sealed-pairs/antigravity.json"),
    ),
    (
        "claude-code",
        include_str!("../../../../tests/fixtures/sealed-pairs/claude-code.json"),
    ),
    (
        "opencode2",
        include_str!("../../../../tests/fixtures/sealed-pairs/opencode2.json"),
    ),
    (
        "pi",
        include_str!("../../../../tests/fixtures/sealed-pairs/pi.json"),
    ),
];

fn part(recorded: &Value) -> EarlierPart {
    let text = |name: &str| recorded[name].as_str().unwrap().to_owned();
    let number = |value: &Value| value.as_u64().unwrap();
    let through = &recorded["through"];
    EarlierPart {
        store: text("store"),
        part: PartRef {
            locator: text("locator"),
            incarnation: text("incarnation"),
            position: text("position"),
            first: number(&recorded["first"]),
            tag_before: number(&recorded["tag_before"]),
            through: PartThrough {
                ordinal: number(&through["ordinal"]),
                mid: through["mid"].as_str().unwrap().into(),
                tag_checkpoint: number(&through["tag_checkpoint"]),
            },
        },
    }
}

fn bytes_of_hex(digits: &str) -> Vec<u8> {
    sample::manifest::from_hex(digits).unwrap()
}

/// Collects every place where `ours` and `theirs` differ, by its path.
fn collect(ours: &Value, theirs: &Value, at: &str, found: &mut BTreeSet<String>) {
    match (ours, theirs) {
        (Value::Object(a), Value::Object(b)) => {
            let names: BTreeSet<_> = a.keys().chain(b.keys()).collect();
            for name in names {
                let at = format!("{at}.{name}");
                match (a.get(name), b.get(name)) {
                    (Some(a), Some(b)) => collect(a, b, &at, found),
                    (Some(a), None) => {
                        found.insert(format!("{at}: only ours: {a}"));
                    }
                    (None, b) => {
                        found.insert(format!("{at}: only theirs: {}", b.unwrap()));
                    }
                }
            }
        }
        (Value::Array(a), Value::Array(b)) if a.len() == b.len() => {
            for (a, b) in a.iter().zip(b) {
                collect(a, b, &format!("{at}[]"), found);
            }
        }
        _ if ours != theirs => {
            found.insert(format!("{at}: ours {ours}, theirs {theirs}"));
        }
        _ => {}
    }
}

/// Takes off what each runner decides for itself, so that only the messages are compared.
///
/// - Token counts belong to the model that a chat goes on with, and are estimates.
/// - The list of a message's part names beside it, and an empty list of calls, are members that one
///   module writes and the other leaves out. Every member that names a single part is compared.
fn own_affairs(value: &mut Value) {
    without(value, &["tokens", "reasoning_tokens"]);
    if let Some(members) = value.as_object_mut() {
        members.remove("part_keys");
        if members.get("tool_calls") == Some(&json!([])) {
            members.remove("tool_calls");
        }
    }
}

/// Compares every message of two pages, and adds where they differ to `found`.
fn compare(what: &str, ours: &Value, theirs: &Value, member: &str, found: &mut BTreeSet<String>) {
    let messages = |page: &Value| {
        let mut rows: BTreeMap<_, _> = by_number(page, member).into_iter().collect();
        rows.values_mut().for_each(own_affairs);
        rows
    };
    let (ours, theirs) = (messages(ours), messages(theirs));
    let numbers = |rows: &BTreeMap<u64, Value>| rows.keys().copied().collect::<Vec<_>>();
    assert_eq!(numbers(&ours), numbers(&theirs), "{what}");
    for (ordinal, ours) in &ours {
        let mut differs = BTreeSet::new();
        collect(ours, &theirs[ordinal], "", &mut differs);
        let place = |difference| format!("{what} {ordinal}{difference}");
        found.extend(differs.into_iter().map(place));
    }
}

/// A read of up to `limit` messages from the first one, asked for media as `asked` says.
fn read_of(key: &BindIdentity, limit: u64, asked: &Value) -> SessionReadRequest {
    let mut request = SessionReadRequest::new(key.clone(), Some(1), Some(limit));
    request.include_sealed = true;
    if let Some(media) = asked.get("media") {
        request.media = serde_json::from_value(media.clone()).unwrap();
    }
    request.tool_media = asked.get("tool_media").is_some();
    request
}

/// What this module answers from a sealed session of the other module is what that module answers
/// from it.
#[test]
fn a_recorded_part_reads_as_its_own_module_reads_it() {
    on_a_large_stack(
        "a_recorded_part_reads_as_its_own_module_reads_it",
        || async {
            let mut found = BTreeSet::new();
            for (harness, packed) in HARNESSES {
                let packed: Value = serde_json::from_str(packed).unwrap();
                let answers = &packed["answers"];
                let secret = bytes_of_hex(packed["key"]["key"].as_str().unwrap());
                let id = packed["key"]["id"].as_u64().unwrap() as u16;
                let deployment = || DeploymentKey::new(id, secret.as_slice().try_into().unwrap());
                let steps = vec![
                    text_step("a1", "Done."),
                    tool_step("a2"),
                    text_step("a3", "It says file contents."),
                ];
                let mut side = side_in(steps, false, true, IDLE, deployment()).await;
                for (path, bytes) in packed["files"].as_object().unwrap() {
                    use base64::Engine as _;
                    let bytes = bytes.as_str().unwrap();
                    let bytes = base64::engine::general_purpose::STANDARD.decode(bytes);
                    let path = side.dir.join("closed-history").join(path);
                    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                    std::fs::write(path, bytes.unwrap()).unwrap();
                }
                let parts = [part(&packed["part"])];
                side.key = chat::continuing_locked(&side, &parts, harness, &deployment()).await;
                note_a_tool(&side, ["r1", "q1", "r2"]).await;
                let last = parts[0].part.through.ordinal;

                // One harness's runner has no media references, and was read inline.
                let asked = match harness {
                    "antigravity" => json!({}),
                    _ => json!({"media": "media_refs", "tool_media": "refs"}),
                };
                let mut request = read_of(&side.key, 500, &asked);
                request.include_display_facts = true;
                request.include_rich_ui = true;
                request.include_reply_method = true;
                let read = side.registry.read(request).await.unwrap();
                assert_eq!(read.next_from_ordinal, Some(last + 1));
                let read = serde_json::to_value(read).unwrap();
                assert_eq!(read["row_shape"], answers["read"]["row_shape"]);
                let what = format!("{harness} read");
                compare(&what, &read, &answers["read"], "messages", &mut found);

                let request = json!({
                    "form": "display", "before_ordinal": last + 1, "limit": 500, "include_sealed": true,
                });
                let display = history(&side, &side.key, request).await;
                let what = format!("{harness} display");
                compare(&what, &display, &answers["display"], "messages", &mut found);

                let select = json!({"by": "after", "after_ordinal": 0});
                let page = entries(&side, &side.key, select).await.unwrap();
                let what = format!("{harness} entries");
                compare(&what, &page, &answers["entries"], "entries", &mut found);

                for mode in answers["media_modes"].as_array().into_iter().flatten() {
                    let (asked, theirs) = (&mode["request"], &mode["answer"]);
                    let limit = asked["limit"].as_u64().unwrap();
                    let read = side.registry.read(read_of(&side.key, limit, asked)).await;
                    let read = serde_json::to_value(read.unwrap()).unwrap();
                    let what = format!("{harness} {asked}");
                    compare(&what, &read, theirs, "messages", &mut found);
                }
            }
            let found: Vec<String> = found.into_iter().collect();
            let count = found.len();
            assert!(
                found.is_empty(),
                "{count} differences:\n{}",
                found.join("\n")
            );
        },
    );
}

/// A part that Third-Party Harnesses 0.1.11 wrote around a picture that nobody has any more. The
/// import takes it, the message keeps naming the picture, and only its bytes are missing.
#[test]
fn a_recorded_part_with_a_lost_picture_keeps_its_message() {
    on_a_large_stack(
        "a_recorded_part_with_a_lost_picture_keeps_its_message",
        || async {
            use crate::move_in::PartStores;

            let packed = include_str!("../../../../tests/fixtures/sealed-lost-picture.json");
            let packed: Value = serde_json::from_str(packed).unwrap();
            let secret = bytes_of_hex(packed["key"]["key"].as_str().unwrap());
            let id = packed["key"]["id"].as_u64().unwrap() as u16;
            let deployment = || DeploymentKey::new(id, secret.as_slice().try_into().unwrap());
            let mut side = side_in(vec![], false, true, IDLE, deployment()).await;
            for (path, bytes) in packed["files"].as_object().unwrap() {
                use base64::Engine as _;
                let bytes = bytes.as_str().unwrap();
                let bytes = base64::engine::general_purpose::STANDARD.decode(bytes);
                let path = side.dir.join("closed-history").join(path);
                std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                std::fs::write(path, bytes.unwrap()).unwrap();
            }
            let parts = [part(&packed["gone"])];
            let stores = side.registry.store_runtime().unwrap();
            let open = PartStores::open(&*stores, &parts[0]).await.unwrap();
            assert_eq!(open.newest().await.unwrap().ordinal, 1);
            assert!(open.holds("letter-1").await.unwrap());

            side.key = chat::continuing_locked(&side, &parts, "lost", &deployment()).await;
            let sha256 = "ab".repeat(32);
            let asked = json!({"media": "media_refs", "tool_media": "refs"});
            let read = side.registry.read(read_of(&side.key, 500, &asked)).await;
            let read = serde_json::to_value(read.unwrap()).unwrap();
            let picture = &read["messages"][0]["message"]["content"][0];
            assert_eq!(picture["type"], "media_ref", "{read}");
            assert_eq!(picture["sha256"], *sha256, "{read}");
            assert_eq!(picture["byte_size"], 43, "{read}");
            assert_eq!(picture["mime"], "image/gif", "{read}");

            let request = json!({"form": "display", "limit": 500, "include_sealed": true});
            let display = history(&side, &side.key, request).await;
            let row = display["messages"][0]["row"].to_string();
            assert!(row.contains(&sha256), "{display}");

            let params = json!({"sha256": sha256, "offset": 0, "length": 43});
            let bytes = side.registry.media_read(&side.key, params).await;
            let refused = bytes.expect_err("there are no bytes");
            assert!(
                matches!(&refused, ServeError::Upload(error) if error.code == "unknown_media"),
                "{refused:?}"
            );
        },
    );
}
