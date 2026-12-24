//! One chat's life across four sessions of the module, opened after every step the way an app
//! opens it, and the recording of it that other modules read
//! (`tests/samples/moved-chat-v1.1`).

use super::*;
use std::collections::BTreeMap;

/// Where the recorder puts the recording: an absolute path of a folder that doesn't exist yet.
const RECORD: &str = "BROCA_RECORD_MOVED_CHAT";

/// The project of the recorded chat. Nothing is there; the rig's own folder has another name in
/// every run.
const PROJECT: &str = "/example/project";

/// The time in the recorded module, which stands still there.
const NOW_MS: u64 = 1_767_225_600_000;

const SAMPLES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/samples/moved-chat-v1.1");

/// The steps in order, as the folders of the recording are called.
const STEPS: [&str; 8] = [
    "01-taken-in-from-another-runner",
    "02-after-its-first-turn",
    "03-moved-to-another-session",
    "04-the-session-it-left",
    "05-after-a-turn-there",
    "06-the-session-left-for-another-runner",
    "07-back-from-the-other-runner",
    "08-after-a-turn-back-here",
];

/// The files of every step: a request as it was sent, or the reply's bytes.
type Files = BTreeMap<String, Vec<u8>>;

/// What an app asks to open a chat.
fn opening() -> [(&'static str, Value); 3] {
    [
        ("session.head", json!({})),
        (
            "session.read",
            json!({"limit": 60, "include_sealed": true, "include_display_facts": true}),
        ),
        (
            "session.history",
            json!({"form": "display", "include_sealed": true}),
        ),
    ]
}

/// Checks the replies to [`opening`] as an app does, and gives the head: `None` when the session
/// was left, which every one of them then says.
fn opened(step: &str, replies: [&[u8]; 3]) -> Option<HeadMeta> {
    let replies = replies.map(|reply| serde_json::from_slice::<Value>(reply).unwrap());
    if replies[0].get("result").is_none() {
        for reply in &replies {
            assert_eq!(reply["code"], errors::SESSION_LEFT, "{step}: {reply}");
        }
        return None;
    }
    let [head, read, history] = replies.map(|mut reply| reply["result"].take());
    let said = head.to_string();
    let head: HeadMeta = serde_json::from_value(head).unwrap();
    assert!(head.snapshot_consistent(), "{step}: {said}");
    let read: ReadPage = serde_json::from_value(read).unwrap();
    assert!(read.snapshot_consistent(), "{step}: {read:?}");
    let history: DisplayPage = serde_json::from_value(history).unwrap();
    // The three speak of one chat, and all of them know its newest message.
    assert_eq!(head.incarnation, read.incarnation, "{step}");
    assert_eq!(head.incarnation, history.incarnation, "{step}");
    let newest = head.last_ordinal.expect("the chat has messages");
    assert_eq!(read.messages.last().unwrap().ordinal, newest, "{step}");
    let shown = serde_json::to_value(history.messages.last().unwrap()).unwrap();
    assert_eq!(shown["ordinal"], newest, "{step}: {shown}");
    Some(head)
}

/// Checks that every message which an app had before a step is the same after it, on a page and as
/// a display row. `files` has what was answered at both steps. `moved` says that the chat got
/// another session in between.
fn same_messages(files: &Files, [before, after]: [&str; 2], moved: bool) {
    let messages = |step: &str, method: &str| -> BTreeMap<String, Value> {
        let reply = &files[&format!("{step}/{method}.reply.json")];
        let mut reply: Value = serde_json::from_slice(reply).unwrap();
        let Value::Array(messages) = reply["result"]["messages"].take() else {
            panic!("{step}: {method} has no messages");
        };
        let by_mid = messages.into_iter().map(|mut message| {
            if moved {
                // Which model wrote a reply travels only when reads say it
                // (`broca_protocol::REPLY_MODEL_SERVED`). What a reply refers to is known in the
                // session that ran it.
                for (within, name) in [
                    ("/message", "origin"),
                    ("/row", "model"),
                    ("/row", "output_refs"),
                ] {
                    let within = message.pointer_mut(within).and_then(Value::as_object_mut);
                    within.map(|within| within.remove(name));
                }
            }
            (message["mid"].as_str().unwrap().to_owned(), message)
        });
        by_mid.collect()
    };
    for method in ["session.read", "session.history"] {
        let [had, has] = [before, after].map(|step| messages(step, method));
        let mut kept = 0;
        for (mid, had) in &had {
            if let Some(has) = has.get(mid) {
                kept += 1;
                assert_eq!(
                    has, had,
                    "{method}: message {mid}, from {before} to {after}"
                );
            }
        }
        assert!(
            kept > 0,
            "{method}: no message is in both, from {before} to {after}"
        );
    }
}

/// [`same_messages`] over the whole life of the chat.
fn every_message_stays(files: &Files) {
    for (before, after, moved) in [
        (0, 1, false),
        (1, 2, true),
        (2, 4, false),
        (4, 6, true),
        (6, 7, false),
    ] {
        same_messages(files, [STEPS[before], STEPS[after]], moved);
    }
}

impl Switch {
    /// Opens `session` as an app does and adds what was asked and answered to `files`.
    async fn open(&self, step: &str, session: &str, files: &mut Files) -> Option<HeadMeta> {
        let mut replies = Vec::new();
        for (method, params) in opening() {
            let request = json!({"method": method, "params": params});
            let asked = serde_json::to_vec(&request).unwrap();
            let reply = self.raw_on(&self.owner, session, true, method, params);
            let (Ok(reply) | Err(reply)) = reply.await;
            files.insert(format!("{step}/{method}.request.json"), asked);
            files.insert(format!("{step}/{method}.reply.json"), reply.clone());
            replies.push(reply);
        }
        let [head, read, history] = replies.as_slice() else {
            unreachable!("three requests open a chat");
        };
        opened(step, [head, read, history])
    }

    /// Installs a first view that keeps every closed message from the model, as a compaction
    /// provider does for a chat that has just moved.
    async fn view_from_the_border(&self, session: &str, frozen: &Value) {
        let parts = frozen["sealed"]["parts"].as_array().unwrap();
        let through = parts.last().unwrap()["through"]["mid"].as_str().unwrap();
        self.install_view(session, through).await;
    }

    /// The chat's whole life: it comes from another runner, moves inside the module, goes to
    /// another runner and comes back, with a turn everywhere.
    async fn live(&self) -> Files {
        let mut files = Files::new();
        let mut steps = STEPS.into_iter();
        let mut next = || steps.next().unwrap();

        self.arrive("chat-1").await;
        let head = self.open(next(), "chat-1", &mut files).await.unwrap();
        assert!(head.cut.is_some());
        self.turn("chat-1", "the first turn here").await;
        self.open(next(), "chat-1", &mut files).await.unwrap();

        let frozen = self.freeze("chat-1").await;
        let exported = self.export("chat-1", &frozen, "broca").await;
        let import = Self::import_request(&frozen, &exported, "chat-2");
        self.answer("chat-2", ops::HARNESS_MOVE_IMPORT, import)
            .await;
        self.view_from_the_border("chat-2", &frozen).await;
        self.leave("chat-1").await;
        let head = self.open(next(), "chat-2", &mut files).await.unwrap();
        // The cut goes through a message that an earlier part of the chat holds.
        assert!(head.cut.is_some());
        let left = self.open(next(), "chat-1", &mut files).await;
        assert!(left.is_none(), "a session that was left opens for nobody");
        self.turn("chat-2", "a turn after the move").await;
        self.open(next(), "chat-2", &mut files).await.unwrap();

        let frozen = self.freeze("chat-2").await;
        let back = self.taken_by_the_other_runner("chat-2", &frozen).await;
        self.leave("chat-2").await;
        let left = self.open(next(), "chat-2", &mut files).await;
        assert!(left.is_none(), "a session that was left opens for nobody");

        self.answer("chat-3", ops::HARNESS_MOVE_IMPORT, back).await;
        self.view_from_the_border("chat-3", &frozen).await;
        self.open(next(), "chat-3", &mut files).await.unwrap();
        self.turn("chat-3", "a turn after coming back").await;
        let head = self.open(next(), "chat-3", &mut files).await.unwrap();

        // Nothing of the chat was lost or doubled on its way.
        let messages = self.messages("chat-3").await;
        let ordinals: Vec<_> = messages.iter().map(|m| m["ordinal"].as_u64()).collect();
        let newest = head.last_ordinal.unwrap();
        assert_eq!(ordinals, (1..=newest).map(Some).collect::<Vec<_>>());
        assert!(next_is_none(steps));
        every_message_stays(&files);
        files
    }

    async fn leave(&self, session: &str) {
        let leave = json!({"move_id": MOVE_ON, "request_key": "leave"});
        self.answer(session, ops::SEALED_HISTORY_LEAVE, leave).await;
    }

    /// Hands the frozen `session` to the stand-in runner, which has one turn with the chat and
    /// hands it on. Gives the request that takes it back into `chat-3`.
    async fn taken_by_the_other_runner(&self, session: &str, frozen: &Value) -> Value {
        let exported = self.export(session, frozen, READER).await;
        let reader = self.connect_as(READER).await;
        let id = &exported["package_id"];
        let names = json!({"package_id": id});
        let method = ops::HARNESS_MOVE_PACKAGE_PAGE;
        let package = self.pages(&reader, method, names).await;
        assert_eq!(exported["sha256"], sha256(&package));
        let lines: Vec<Value> = package
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).unwrap())
            .collect();
        let mut files = std::collections::HashMap::new();
        for (media_ref, digest) in stand_ins::files_in(&lines[1..]) {
            let names = json!({"package_id": id, "media_ref": media_ref});
            let method = ops::HARNESS_MOVE_MEDIA_PAGE;
            let bytes = self.pages(&reader, method, names).await;
            assert_eq!(sha256(&bytes), digest);
            files.insert(media_ref, bytes);
        }
        self.source.go_on_with(lines, files, "chat-3")
    }
}

fn next_is_none(mut steps: impl Iterator<Item = &'static str>) -> bool {
    steps.next().is_none()
}

/// Lives the chat's life once in a module whose clock and ids are the same in every run.
async fn one_life() -> Option<Files> {
    let mut switch = Switch::start_repeatable(NOW_MS).await?;
    switch.rig.project_root = PROJECT.into();
    let files = switch.live().await;
    switch.finish();
    Some(files)
}

/// An app can open the chat after every step of its life. With [`RECORD`] set, that life is
/// written down, once a second one has shown that it gives the same bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_app_opens_the_chat_after_every_step() {
    let Some(files) = one_life().await else {
        return;
    };
    let Some(folder) = std::env::var_os(RECORD).map(PathBuf::from) else {
        return;
    };
    let again = one_life().await.unwrap();
    let mut differ = Vec::new();
    for (name, bytes) in &files {
        if again[name] != *bytes {
            let [one, two] = [bytes, &again[name]].map(|bytes| String::from_utf8_lossy(bytes));
            differ.push(format!("{name}\n{one}\n{two}"));
        }
    }
    assert!(differ.is_empty(), "{}", differ.join("\n\n"));
    for (name, bytes) in &files {
        let path = folder.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }
}

/// The recording holds what its README and its digests say, and opens as a live chat does.
#[test]
fn the_recorded_chat_opens_after_every_step() {
    let samples = Path::new(SAMPLES);
    let read = |name: &str| {
        std::fs::read(samples.join(name)).unwrap_or_else(|error| panic!("{name}: {error}"))
    };
    let readme = String::from_utf8(read("README.md")).unwrap();
    let mut named = std::collections::BTreeSet::from(["README.md".to_owned()]);
    let mut heads = Vec::new();
    let mut files = Files::new();
    for step in STEPS {
        assert!(readme.contains(step), "{step}");
        let replies = opening().map(|(method, params)| {
            let request = format!("{step}/{method}.request.json");
            let asked: Value = serde_json::from_slice(&read(&request)).unwrap();
            assert_eq!(asked, json!({"method": method, "params": params}));
            let reply = format!("{step}/{method}.reply.json");
            let bytes = read(&reply);
            files.insert(reply.clone(), bytes.clone());
            named.extend([request, reply]);
            bytes
        });
        heads.push(opened(step, replies.each_ref().map(Vec::as_slice)));
    }
    let left: Vec<_> = (1..)
        .zip(&heads)
        .filter(|(_, head)| head.is_none())
        .collect();
    assert_eq!(left.iter().map(|(n, _)| *n).collect::<Vec<_>>(), [4, 6]);
    let newest: Vec<_> = heads
        .iter()
        .flatten()
        .map(|head| head.last_ordinal)
        .collect();
    assert!(newest.is_sorted(), "the chat only grows: {newest:?}");
    every_message_stays(&files);

    let sums = String::from_utf8(read("SHA256SUMS")).unwrap();
    let mut summed = std::collections::BTreeSet::new();
    for line in sums.lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        assert_eq!(sha256(&read(name)), digest, "{name}");
        summed.insert(name.to_owned());
    }
    assert_eq!(summed, named);
}
