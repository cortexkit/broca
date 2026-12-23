//! Parts that can't be read, and what reading costs and leaves behind.

use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;

use broca_session_store::head::EarlierPart;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::session::PartError;

use super::super::tag_map_tests::note_a_tool;
use super::named::{picture, tag_read};
use super::references::first_run;
use super::*;

/// Every file under `root`, with its bytes.
fn files(root: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut found = Vec::new();
    let mut folders = vec![root.to_owned()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(&folder).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                folders.push(path);
            } else {
                let bytes = std::fs::read(&path).unwrap();
                found.push((path, bytes));
            }
        }
    }
    found.sort();
    found
}

fn change_a_byte(path: &Path, at: usize) {
    let mut bytes = std::fs::read(path).unwrap();
    bytes[at] ^= 0x55;
    std::fs::write(path, bytes).unwrap();
}

/// A part that can't be read, for `reason`. `name` is what is wrong with it.
pub(super) struct Broken {
    pub name: &'static str,
    pub part: EarlierPart,
    pub reason: PartError,
}

/// The parts of a chat after `before`, each unreadable in its own way.
pub(super) async fn broken(chat: &Chat) -> Vec<Broken> {
    let before = &chat.parts[0].part;
    let sample = || chat::shifted_sample(before);
    let mut parts = Vec::new();
    let root = |name: &str| chat.archives().join(name);
    // Each in a folder of its own first, to know its files.
    for (name, reason) in [
        ("missing", PartError::Missing),
        ("damaged-head", PartError::Damaged),
        ("damaged-block", PartError::Damaged),
        ("other-key", PartError::KeyUnavailable),
        ("other-state", PartError::Mismatch),
    ] {
        let deployment = match name {
            "other-key" => DeploymentKey::new(9, &[9; 32]),
            _ => chat::deployment(),
        };
        let start = (before.through.ordinal + 1, before.through.tag_checkpoint);
        let mut part = chat::archive_locked(&root(name), name, start, sample(), &deployment).await;
        let written = files(&root(name));
        match name {
            "missing" => std::fs::remove_dir_all(root(name)).unwrap(),
            "damaged-head" => {
                let is_head = |(path, _): &&(PathBuf, Vec<u8>)| path.ends_with("head");
                let (head, bytes) = written.iter().find(is_head).unwrap();
                change_a_byte(head, bytes.len() / 2);
            }
            "damaged-block" => {
                for (path, bytes) in &written {
                    if path.starts_with(root(name).join("objects")) {
                        change_a_byte(path, bytes.len() / 2);
                    }
                }
            }
            "other-state" => part.part.through.mid = "another message".into(),
            _ => {}
        }
        if root(name).exists() {
            move_into(&root(name), &chat.archives());
        }
        parts.push(Broken { name, part, reason });
    }
    parts
}

/// Moves the files of the store `from` into the store `to`.
fn move_into(from: &Path, to: &Path) {
    for (path, _) in files(from) {
        let target = to.join(path.strip_prefix(from).unwrap());
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::rename(&path, target).unwrap();
    }
    std::fs::remove_dir_all(from).unwrap();
}

/// Refuses an answer that isn't the refusal of the part that ends at `through`.
fn refused<T: std::fmt::Debug>(what: &str, answer: Result<T, ServeError>, broken: &Broken) {
    let through = &broken.part.part.through;
    match answer {
        Err(ServeError::SealedPartUnreadable {
            through: at,
            reason,
        }) => {
            assert_eq!(
                (at.ordinal, &at.mid),
                (through.ordinal, &through.mid),
                "{what}"
            );
            assert_eq!(reason, broken.reason, "{what}, {}", broken.name);
        }
        other => panic!("{what}, {}: {other:?}", broken.name),
    }
}

/// While a part can't be read, the chat goes on: its newest messages are served, a turn runs, and
/// what older parts hold is found. Every question that needs the part says so, and why, and none
/// is answered as if nobody knew the thing.
#[test]
fn a_part_that_cannot_be_read_says_so() {
    on_a_large_stack("a_part_that_cannot_be_read_says_so", || async {
        let steps = |n: usize| {
            [
                text_step(&format!("c{n}"), "Done."),
                tool_step(&format!("d{n}")),
                text_step(&format!("e{n}"), "It says file contents."),
            ]
        };
        let mut chat = chat((0..5).flat_map(steps).collect()).await;
        for broken in broken(&chat).await {
            let name = broken.name;
            let parts = [chat.parts[0].clone(), broken.part.clone()];
            chat.side.key = chat::continuing(&chat.side, &parts, name).await;
            let ids = ["1", "note", "2"].map(|n| format!("{name}-{n}"));
            note_a_tool(&chat.side, ids.each_ref().map(String::as_str)).await;
            let (side, key) = (&chat.side, &chat.side.key);

            let last = broken.part.part.through.ordinal;
            let page = |from: Option<u64>| {
                let mut request = SessionReadRequest::new(key.clone(), from, Some(3));
                request.include_sealed = true;
                side.registry.read(request)
            };
            for (from, expected) in [(None, last + 4), (Some(last + 1), last + 1), (Some(1), 1)] {
                let page = page(from).await.unwrap();
                assert_eq!(page.messages[0].ordinal, expected, "{name}");
            }
            refused("a page", page(Some(last)).await, &broken);
            refused("a page", page(Some(last - 2)).await, &broken);

            let newest = history(side, key, json!({"limit": 50, "include_sealed": true})).await;
            assert_eq!(by_number(&newest, "messages").len(), 6);
            let asked = [
                json!({"cursor": newest["older"], "include_sealed": true}),
                json!({"from_mid": "sample/903", "include_sealed": true}),
                json!({"from_mid": "nobody has this", "include_sealed": true}),
            ];
            for request in asked {
                let request = serde_json::from_value(request).unwrap();
                match crate::history::read(&side.registry, key, &request).await {
                    Err(crate::history::HistoryError::Serve(error)) => {
                        refused::<()>("history", Err(error), &broken)
                    }
                    other => panic!("{other:?}"),
                }
            }

            let tag = broken.part.part.tag_before + 2;
            let params = TagMapParams {
                after_ordinal: Some(last - 1),
                limit: None,
            };
            refused("a map", side.registry.tag_map(key, &params).await, &broken);
            let answer = tag_read(side, key, 1, "look/1", true).await;
            refused("an old call", answer, &broken);
            let own = read_one(side, key, last + 4).await;
            let own = own["tool_times"][0]["call_key"].as_str().unwrap();
            refused(
                "an old number",
                tag_read(side, key, tag, own, true).await,
                &broken,
            );
            let answer = tag_read(side, key, 1, own, true).await.unwrap();
            assert_eq!(answer["entry"]["ordinal"], 1, "{name}");

            refused(
                "a picture",
                picture(side, key, b"nobody sent this").await,
                &broken,
            );
            assert_eq!(picture(side, key, chat::PHOTO).await.unwrap(), chat::PHOTO);

            // The compaction provider's own reads: a page is refused, and names that can't be
            // looked up are listed for a provider that reads the list.
            let after = json!({"by": "after", "after_ordinal": last - 1});
            let refusal = entries(side, key, after).await.unwrap_err();
            let detail = &refusal["detail"];
            assert_eq!(refusal["code"], "sealed_part_unreadable");
            assert_eq!(detail["reason"], broken.reason.reason(), "{refusal}");
            assert_eq!(detail["through"]["ordinal"], last, "{refusal}");
            let first = read_one(side, key, 1).await["mid"].clone();
            for (select, unanswered) in [
                (json!({"by": "tags", "tags": [1, tag]}), json!([tag])),
                (
                    json!({"by": "mids", "mids": [first, "sample/903"]}),
                    json!(["sample/903"]),
                ),
            ] {
                let refusal = entries(side, key, select.clone()).await.unwrap_err();
                assert_eq!(refusal["code"], "sealed_part_unreadable");
                PROVIDES.set(&[broca_core::compaction_v2::protocol::COMPACTION_LIMITS_PROVIDES]);
                let page = entries(side, key, select).await;
                PROVIDES.set(&[]);
                let page = page.unwrap();
                let found: Vec<u64> = by_number(&page, "entries").iter().map(|at| at.0).collect();
                assert_eq!(found, [1], "{name}");
                assert_eq!(page["unanswered"], unanswered, "{name}");
            }
        }
        chat.side.key = chat.old.clone();
    });
}

/// Asks for the message with id `mid` in every way that names one. The refusals that are a
/// part's, each with the number the part ends at. Any other answer has to say that nobody has the
/// message.
async fn refused_by_id(side: &Side, key: &BindIdentity, mid: &str) -> Vec<(u64, PartError)> {
    let mut request = SessionReadRequest::new(key.clone(), None, Some(1));
    request.after_mid = Some(mid.into());
    request.include_sealed = true;
    let mut told = Vec::new();
    match side.registry.read(request).await {
        Err(ServeError::UnknownMid(_)) => {}
        Err(ServeError::SealedPartUnreadable { through, reason }) => {
            told.push((through.ordinal, reason));
        }
        other => panic!("after {mid}: {other:?}"),
    }
    let request = json!({"from_mid": mid, "include_sealed": true});
    let request = serde_json::from_value(request).unwrap();
    use crate::history::HistoryError;
    match crate::history::read(&side.registry, key, &request).await {
        Err(HistoryError::Refused { code, .. }) => assert_eq!(code, "unknown_mid"),
        Err(HistoryError::Serve(ServeError::SealedPartUnreadable { through, reason })) => {
            told.push((through.ordinal, reason));
        }
        other => panic!("from {mid}: {other:?}"),
    }
    match entries(side, key, json!({"by": "mids", "mids": [mid]})).await {
        Ok(page) => assert_eq!(page["entries"], json!([])),
        Err(refusal) => {
            assert_eq!(refusal["code"], "sealed_part_unreadable");
            let ends = refusal["detail"]["through"]["ordinal"].as_u64().unwrap();
            let same = |(at, reason): &&(u64, PartError)| {
                *at == ends && refusal["detail"]["reason"] == reason.reason()
            };
            told.push(
                *told
                    .iter()
                    .find(same)
                    .unwrap_or_else(|| panic!("{refusal}")),
            );
        }
    }
    told
}

/// Nobody is told that a message is unknown while one part can't be read, wherever in the chat
/// that part is. What the others hold is found.
#[test]
fn one_unreadable_part_leaves_no_id_unknown() {
    on_a_large_stack("one_unreadable_part_leaves_no_id_unknown", || async {
        let steps = ["c1", "c2", "c3"].map(|id| text_step(id, "Done."));
        let mut chat = chat(steps.into()).await;
        for lost in 0..chat.parts.len() {
            let mut parts = chat.parts.clone();
            parts[lost].store = "a-later-store".into();
            let name = format!("lost-{lost}");
            chat.side.key = chat::continuing(&chat.side, &parts, &name).await;
            let (side, key) = (&chat.side, chat.side.key.clone());
            first_run(side, &name, "go on", compacting_manifest(true)).await;
            let ends = parts[lost].part.through.ordinal;
            let asked = refused_by_id(side, &key, "nobody has this").await;
            assert_eq!(asked, [(ends, PartError::Unsupported); 3], "{lost}");
            for (at, part) in chat.parts.iter().enumerate() {
                let mid = part.part.through.mid.as_str();
                if at == lost {
                    let asked = refused_by_id(side, &key, mid).await;
                    assert_eq!(asked, [(ends, PartError::Unsupported); 3], "{lost}");
                    continue;
                }
                let page = entries(side, &key, json!({"by": "mids", "mids": [mid]})).await;
                let found = by_number(&page.unwrap(), "entries")[0].0;
                assert_eq!(found, part.part.through.ordinal);
            }
        }
        chat.side.key = chat.old.clone();
    });
}

/// A session is in one root of the store, and its part has to be found there. When it is damaged,
/// the refusal says that, and not what the other roots say, which don't have it.
#[test]
fn a_damaged_part_is_damaged_in_any_root() {
    use broca_records::session_storage::StorageClass;
    on_a_large_stack("a_damaged_part_is_damaged_in_any_root", || async {
        let chat = chat(vec![]).await;
        let side = &chat.side;
        let part = chat.parts[0].clone();
        let key = chat::continuing(side, std::slice::from_ref(&part), "s3").await;
        let addr = broca_core::session_addr(&chat.old);
        let mut root = StorageClass::Ordinary.store_root(&side.dir);
        let written: Vec<_> = files(&root)
            .into_iter()
            .map(|(path, _)| path)
            .filter(|path| path.components().any(|name| name.as_os_str() == &*addr))
            .collect();
        let head = written.iter().find(|path| path.ends_with("head")).unwrap();
        let length = std::fs::metadata(head).unwrap().len() as usize;
        change_a_byte(head, length / 2);
        let names = written.iter().map(|path| path.strip_prefix(&root).unwrap());
        let names: Vec<PathBuf> = names.map(Path::to_owned).collect();
        let reason = async || {
            let request = SessionReadRequest::new(key.clone(), Some(1), Some(1));
            match side.registry.read(request).await {
                Err(ServeError::SealedPartUnreadable { reason, .. }) => reason,
                other => panic!("{other:?}"),
            }
        };
        for class in StorageClass::ALL {
            let to = class.store_root(&side.dir);
            for name in names.iter().filter(|_| to != root) {
                std::fs::create_dir_all(to.join(name).parent().unwrap()).unwrap();
                std::fs::rename(root.join(name), to.join(name)).unwrap();
            }
            root = to;
            assert_eq!(reason().await, PartError::Damaged, "{class}");
        }
        for name in &names {
            std::fs::remove_file(root.join(name)).unwrap();
        }
        assert_eq!(reason().await, PartError::Missing);
    });
}

/// One damaged block takes only its own messages, and a part that was repaired is read at the
/// next question.
#[test]
fn a_damaged_block_takes_only_its_own_messages() {
    on_a_large_stack("a_damaged_block_takes_only_its_own_messages", || async {
        let mut chat = chat(vec![]).await;
        let imports = chat::plain(1, 0, 2_000, 500);
        let key = chat::deployment();
        let part = chat::archive_locked(&chat.archives(), "long", (1, 0), imports, &key).await;
        let written = files(&chat.archives());
        let parts = [part.clone()];
        chat.side.key = chat::started(&mut chat, &parts, "long").await;
        let (side, key) = (&chat.side, &chat.side.key);
        let page = |from: u64| {
            let mut request = SessionReadRequest::new(key.clone(), Some(from), Some(1));
            request.include_sealed = true;
            side.registry.read(request)
        };
        // Each import was sealed into a file of its own. The oldest one holds the first messages.
        let addr = part.part.locator.split('.').nth(1).unwrap().to_owned();
        let objects = chat.archives().join("objects").join(addr);
        let (path, whole) = written
            .iter()
            .filter(|(path, _)| path.starts_with(&objects) && path.ends_with("t"))
            .min_by_key(|(path, _)| std::fs::metadata(path).unwrap().modified().unwrap())
            .unwrap();
        change_a_byte(path, 200);
        let mut lost = Vec::new();
        for ordinal in (1..=2_000).step_by(50) {
            match page(ordinal).await {
                Ok(page) => assert_eq!(page.messages[0].ordinal, ordinal),
                Err(error) => {
                    let broken = Broken {
                        name: "one block",
                        part: part.clone(),
                        reason: PartError::Damaged,
                    };
                    refused::<()>("a page", Err(error), &broken);
                    lost.push(ordinal);
                }
            }
        }
        // The first block's messages, and no others.
        let first: Vec<u64> = (1..=500).step_by(50).take(lost.len()).collect();
        assert_eq!(lost, first);
        assert!(!lost.is_empty() && lost.len() < 10, "{lost:?}");
        // The part is open, and its index says where the message is. Only the message can't be read.
        let asked = refused_by_id(side, key, "plain/1").await;
        assert_eq!(asked, [(2_000, PartError::Damaged); 3]);
        assert!(refused_by_id(side, key, "nobody has this").await.is_empty());
        std::fs::write(path, whole).unwrap();
        for ordinal in lost {
            page(ordinal).await.unwrap();
        }
        chat.side.key = chat.old.clone();
    });
}

/// A page near a part's end costs as many reads of files in a long part as in a short one.
#[test]
fn a_page_costs_the_same_at_any_length() {
    on_a_large_stack("a_page_costs_the_same_at_any_length", || async {
        let mut chat = chat(vec![]).await;
        let mut costs = Vec::new();
        for rows in [400, 8_000] {
            let name = format!("rows-{rows}");
            let imports = chat::plain(1, 0, rows, 400);
            let key = chat::deployment();
            let part = chat::archive_locked(&chat.archives(), &name, (1, 0), imports, &key).await;
            let key = chat::continuing(&chat.side, &[part], &name).await;
            let reads = Arc::clone(&chat.store().chat_parts.reads);
            let mut cost = Vec::new();
            for from in [rows - 60, rows - 40, rows - 20] {
                reads.store(0, Ordering::Relaxed);
                let mut request = SessionReadRequest::new(key.clone(), Some(from), Some(20));
                request.include_sealed = true;
                let page = chat.side.registry.read(request).await.unwrap();
                assert_eq!(page.messages.len(), 20);
                cost.push(reads.load(Ordering::Relaxed));
            }
            costs.push(cost);
        }
        let [short, long] = &costs[..] else {
            unreachable!()
        };
        let no_more = short.iter().zip(long).all(|(short, long)| long <= short);
        assert!(no_more, "at 400 and at 8,000 messages: {costs:?}");
        // Opening the part and its first page, and then a block for each page.
        assert!(short[0] <= 16 && short[2] <= 3, "{costs:?}");
        chat.side.key = chat.old.clone();
    });
}

/// A chat that is busy with a run answers for its parts at once.
#[test]
fn a_part_is_read_while_the_session_is_busy() {
    on_a_large_stack("a_part_is_read_while_the_session_is_busy", || async {
        let gated = true;
        let mut chat =
            chat::chat_with(vec![tool_step("b4"), text_step("b5", "Slowly.")], gated).await;
        let gate = Arc::clone(chat.side.gate.as_ref().unwrap());
        // What the last waiting step left behind.
        let _ = tokio::time::timeout(Duration::from_millis(1), gate.notified()).await;
        let (side, key) = (&mut chat.side, chat.old.clone());
        let key = std::mem::replace(&mut side.key, key);
        chat.side.key = key.clone();
        let sent = chat
            .side
            .send_request(
                "s3",
                super::super::tag_map_tests::owned("take your time"),
                Some(planned("plan-1", None)),
            )
            .await;
        assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
        let answers = async {
            let mut alone = Alone::default();
            for ordinal in 1..=chat.first() {
                alone.ask(&chat.side, &key, ordinal).await;
            }
            for bytes in [chat::PHOTO, b"sample picture of a lamp"] {
                picture(&chat.side, &key, bytes).await.unwrap();
            }
            alone.read.len() as u64
        };
        let answered = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, answers).await;
        assert_eq!(
            answered.expect("the reads don't wait for the run"),
            chat.first() - 1
        );
        let read = SessionReadRequest::new(key.clone(), None, Some(1));
        let state = chat.side.registry.read(read).await.unwrap().lineage_state;
        assert_eq!(state.last_run_id.as_deref(), Some("s3"));
        assert_eq!(state.state, "active", "the run waited all the time");
        chat.side.settled("s3").await;
        chat.side.assert_completed("s3").await;
    });
}

/// Opens the folders of the archives for the clean-up after a test.
struct Unlocked(PathBuf);

impl Drop for Unlocked {
    fn drop(&mut self) {
        set_writable(&self.0, true);
    }
}

#[cfg(unix)]
fn set_writable(root: &Path, writable: bool) {
    use std::os::unix::fs::PermissionsExt as _;
    let (folder, file) = if writable {
        (0o700, 0o600)
    } else {
        (0o500, 0o400)
    };
    let set = |path: &Path, mode| {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    // A folder has to be open while its entries change.
    set(root, 0o700);
    for entry in std::fs::read_dir(root).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            set_writable(&path, writable);
        } else {
            set(&path, file);
        }
    }
    set(root, folder);
}

/// The other systems have no mode that stops this user from writing.
#[cfg(not(unix))]
fn set_writable(_: &Path, _: bool) {}

/// Reading changes no byte of any part, and needs no right to write to another module's folder.
#[test]
fn reading_changes_nothing() {
    on_a_large_stack("reading_changes_nothing", || async {
        let chat = chat(vec![]).await;
        let (side, key) = (&chat.side, &chat.side.key);
        closed(side).await;
        let addr = broca_core::session_addr(&chat.old);
        let own = side.dir.join(broca_records::SESSION_STORAGE_DIR);
        let state = || {
            let of_old = |(path, _): &(PathBuf, Vec<u8>)| {
                path.components()
                    .any(|name| name.as_os_str() == addr.as_str())
            };
            let mut state = files(&chat.archives());
            state.extend(files(&own).into_iter().filter(of_old));
            state
        };
        let before = state();
        assert!(before.len() > 10, "{}", before.len());
        let _unlocked = Unlocked(chat.archives());
        set_writable(&chat.archives(), false);
        let mut alone = Alone::default();
        for ordinal in 1..=chat.first() {
            alone.ask(side, key, ordinal).await;
        }
        for bytes in [chat::PHOTO, b"sample picture of a lamp".as_slice()] {
            picture(side, key, bytes).await.unwrap();
        }
        tag_read(side, key, 1, "look/1", true).await.unwrap();
        let after = state();
        let names = |state: &[(PathBuf, Vec<u8>)]| -> Vec<PathBuf> {
            state.iter().map(|(path, _)| path.clone()).collect()
        };
        assert_eq!(names(&before), names(&after));
        for ((path, before), (_, after)) in before.iter().zip(&after) {
            assert!(before == after, "{} changed", path.display());
        }
    });
}
