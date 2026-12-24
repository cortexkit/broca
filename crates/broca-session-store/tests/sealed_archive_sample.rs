//! The `sealed-archive` example's two modes against each other: what `write` stores, `check`
//! finds, and it notices every kind of difference. Everything here goes through the crate's
//! public functions, as another program would.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use broca_records::floor::FEATURE_FLOOR_FILENAME;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::imported_display::Member;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::session::Session;
use futures::executor::block_on;
use serde_json::{json, Value};

#[path = "../examples/sealed-archive/sample/mod.rs"]
mod sample;

/// A folder of the test's own, removed when dropped.
struct Folder(PathBuf);

impl Folder {
    fn new(name: &str) -> Self {
        let name = format!("sealed-archive-{name}-{}", std::process::id());
        let folder = broca_test_support::scratch_root().join(name);
        let _ = std::fs::remove_dir_all(&folder);
        Self(folder)
    }

    fn manifest(&self) -> Value {
        let text = std::fs::read_to_string(self.0.join("manifest.json")).unwrap();
        serde_json::from_str(&text).unwrap()
    }

    fn set_manifest(&self, manifest: &Value) {
        std::fs::write(self.0.join("manifest.json"), manifest.to_string()).unwrap();
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn files(folder: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    let mut folders = vec![folder.to_owned()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                folders.push(path);
            } else {
                let bytes = std::fs::read(&path).unwrap();
                found.insert(path, bytes);
            }
        }
    }
    found
}

#[test]
fn a_written_sample_checks_out_and_checking_writes_nothing() {
    let folder = Folder::new("round");
    sample::write(&folder.0, None).unwrap();
    let before = files(&folder.0);
    let said = sample::check(&folder.0).unwrap();
    assert_eq!(said, "4 archives with 28 messages are as the manifest says");
    assert_eq!(files(&folder.0), before);
    // A second sample would mix with the first.
    assert!(sample::write(&folder.0, None).is_err());
    assert_eq!(files(&folder.0), before);
}

/// The sample is only worth reading while it holds the forms that readers get wrong.
#[test]
fn the_sample_holds_every_form_an_archive_can_have() {
    let folder = Folder::new("forms");
    sample::write(&folder.0, None).unwrap();
    let manifest = folder.manifest();
    let archives = manifest["archives"].as_array().unwrap();
    let encrypted: Vec<_> = archives.iter().map(|a| a["encrypted"].as_bool()).collect();
    assert_eq!(
        encrypted,
        [Some(false), Some(true), Some(false), Some(false)]
    );
    for (archive, highest) in archives.iter().zip([70, 62]) {
        let part = &archive["part"];
        assert_eq!(
            (&part["first"], &part["tag_before"]),
            (&json!(901), &json!(40))
        );
        assert_eq!(part["through"]["tag_checkpoint"], highest);

        let rows = archive["rows"].as_array().unwrap();
        let used: BTreeSet<&str> = rows.iter().flat_map(members).collect();
        // Those that need a later version of the format, and so archives of their own.
        let later = [Member::LeftOut, Member::JoinedSends, Member::LiveId];
        let all = Member::ALL.iter().filter(|member| !later.contains(member));
        let all: BTreeSet<&str> = all.map(|member| member.as_str()).collect();
        assert_eq!(used, all);
        let has = |wanted: &dyn Fn(&Value) -> bool| rows.iter().any(wanted);
        let blocks = |row: &Value, kind: &str| {
            let blocks = row["blocks"].as_array().unwrap();
            blocks.iter().filter(|block| block["type"] == kind).count()
        };
        assert!(has(&|row| row["role"] == "tool"));
        assert!(has(
            &|row| row["role"] == "user" && blocks(row, "tool_result") > 0
        ));
        assert!(has(
            &|row| row["role"] == "assistant" && blocks(row, "tool_result") > 1
        ));
        let reasons: BTreeSet<String> = rows
            .iter()
            .flat_map(|row| row["turn_facts"]["calls"].as_array().into_iter().flatten())
            .filter(|call| !call["unanswered"].is_null())
            .map(|call| call["unanswered"].to_string())
            .collect();
        assert!(reasons.len() >= 3, "{reasons:?}");
    }
    let rows = archives[2]["rows"].as_array().unwrap().iter();
    let left_out: Vec<_> = rows
        .map(|row| row["entry_facts"]["imported_display"]["left_out"].clone())
        .collect();
    assert_eq!(left_out, [Value::Null, json!([0, 4]), json!([2])]);
    let rows = archives[3]["rows"].as_array().unwrap();
    let live_id = &rows[1]["entry_facts"]["imported_display"]["live_id"];
    assert_eq!(live_id, "live-902");
    let rows = rows.iter();
    let sends = rows.map(|row| {
        let sends = &row["entry_facts"]["imported_display"]["joined_sends"];
        let sends = sends.as_array().into_iter().flatten();
        let words = sends.map(|send| {
            let at = |name: &str| send[name].as_u64().unwrap() as usize;
            let text = row["blocks"][at("part")]["text"].as_str().unwrap();
            text[at("start")..at("end")].to_owned()
        });
        words.collect::<Vec<_>>()
    });
    let sends: Vec<_> = sends.collect();
    assert_eq!(sends[0], ["Größer, bitte.", "And the lamp?", "It's late."]);
    assert!(sends[1].is_empty());
    assert_eq!(sends[2], ["Is it on?", "Never mind."]);
}

/// The names of the members that a row's display facts have.
fn members(row: &Value) -> impl Iterator<Item = &str> {
    let display = row["entry_facts"]["imported_display"].as_object();
    let members = display.into_iter().flatten();
    members.map(|(name, _)| name.as_str())
}

/// Only the archives that need the later version of the format name it, so an older build goes on
/// reading the others.
#[test]
fn only_the_archives_with_later_members_need_the_second_version() {
    let folder = Folder::new("features");
    sample::write(&folder.0, None).unwrap();
    let named = |store: &str| {
        let list = folder.0.join(store).join(FEATURE_FLOOR_FILENAME);
        std::fs::read_to_string(list).unwrap()
    };
    assert_eq!(named("plain"), "sealed-import/v1\n");
    assert_eq!(named("encrypted"), "sealed-import/v1\n");
    assert_eq!(named("left-out"), "sealed-import/v1\nsealed-import/v2\n");
    assert_eq!(
        named("joined-sends"),
        "sealed-import/v1\nsealed-import/v2\n"
    );
}

/// The process that reads an archive has nothing of it but the files.
#[test]
fn another_process_finds_what_was_written() {
    const FOLDER: &str = "SEALED_ARCHIVE_SAMPLE_FOLDER";
    if let Some(folder) = std::env::var_os(FOLDER) {
        println!("{}", sample::check(Path::new(&folder)).unwrap());
        return;
    }
    let folder = Folder::new("process");
    sample::write(&folder.0, None).unwrap();
    let mut reader = std::process::Command::new(std::env::current_exe().unwrap());
    reader.args(["another_process_finds_what_was_written", "--exact"]);
    let read = reader.arg("--nocapture").env(FOLDER, &folder.0).output();
    let read = read.unwrap();
    let said = String::from_utf8_lossy(&read.stdout);
    assert!(read.status.success(), "{read:?}");
    assert!(said.contains("4 archives with 28 messages are as the manifest says"));
}

/// The recorded archives are what an earlier build wrote and other programs test their readers with.
/// Each holds the same messages as the one of its name that this build writes.
#[test]
fn the_recorded_archives_are_still_read() {
    for (recorded, archive) in [
        ("left-out-blocks", "left-out"),
        ("joined-sends", "joined-sends"),
    ] {
        let samples = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/samples");
        let recorded = samples.join(recorded);
        let before = files(&recorded);
        let said = sample::check(&recorded).unwrap();
        assert_eq!(said, "1 archives with 3 messages are as the manifest says");
        assert_eq!(files(&recorded), before);

        let folder = Folder::new(&format!("recorded-{archive}"));
        sample::write(&folder.0, Some(archive)).unwrap();
        let manifest = std::fs::read_to_string(recorded.join("manifest.json")).unwrap();
        let manifest: Value = serde_json::from_str(&manifest).unwrap();
        assert_eq!(
            manifest["archives"][0]["rows"],
            folder.manifest()["archives"][0]["rows"]
        );
    }
}

/// Nothing is left in the open log, and the owner's own view reads the same rows.
#[test]
fn a_view_of_each_archive_finds_every_row_sealed() {
    let folder = Folder::new("view");
    sample::write(&folder.0, None).unwrap();
    for archive in folder.manifest()["archives"].as_array().unwrap() {
        let of = |name: &str| archive["triple"][name].as_str().unwrap().to_owned();
        let triple = SessionTriple {
            project_root: of("project_root"),
            harness: of("harness"),
            session: of("session"),
        };
        let key = &archive["deployment_key"];
        let secret = sample::manifest::from_hex(key["secret"].as_str().unwrap()).unwrap();
        let key = DeploymentKey::new(
            key["id"].as_u64().unwrap() as u16,
            &secret.try_into().unwrap(),
        );
        let store = LocalBackend::new(folder.0.join(archive["store"].as_str().unwrap()));
        let address = SessionAddr(archive["address"].as_str().unwrap().into());
        let view = block_on(Session::view(store, address, &triple, &key)).unwrap();
        let rows = archive["rows"].as_array().unwrap();
        assert!(view.conversation.messages.is_empty());
        assert_eq!(view.conversation.placed, 900 + rows.len() as u64);
        let entries = block_on(view.entries(0, usize::MAX)).unwrap();
        assert_eq!(entries.len(), rows.len());
        for (entry, row) in entries.iter().zip(rows) {
            assert_eq!(row["ordinal"], entry.ordinal);
            assert_eq!(
                row["blocks"],
                serde_json::to_value(&entry.message.content).unwrap()
            );
        }
    }
}

/// Each change to the manifest of one archive, and what the check then says.
#[test]
fn the_check_names_the_first_difference() {
    type Change = fn(&mut Value);
    let changes: [(Change, &str); 14] = [
        (
            |archive| archive["rows"][0]["blocks"][0]["text"] = "another".into(),
            "message 901: blocks[0].text is \"<w>What is on this picture?</w>\" in the archive \
             and \"another\" in the manifest",
        ),
        (
            |archive| archive["rows"][2]["role"] = "user".into(),
            "message 903: role is \"assistant\"",
        ),
        (
            |archive| archive["rows"][1]["origin"] = Value::Null,
            "message 902: origin is",
        ),
        (
            |archive| archive["rows"][3]["mid"] = "sample/other".into(),
            "message 904: mid is \"sample/904\"",
        ),
        (
            |archive| archive["rows"][5]["entry_facts"]["tag_base"] = 51.into(),
            "message 906: entry_facts.tag_base is 52 in the archive and 51",
        ),
        (
            |archive| {
                let display = &mut archive["rows"][5]["entry_facts"]["imported_display"];
                display["file_names"][0]["name"] = "plan.svg".into();
            },
            "message 906: entry_facts.imported_display.file_names[0].name is",
        ),
        (
            |archive| archive["rows"][2]["turn_facts"]["calls"][2]["unanswered"] = Value::Null,
            "message 903: turn_facts.calls[2].unanswered is",
        ),
        (
            |archive| archive["rows"][0]["media"][0]["bytes"] = "00".into(),
            "message 901: the medium at block 1, part null, differs",
        ),
        (
            |archive| drop(archive["rows"].as_array_mut().unwrap().remove(4)),
            "message 905: ordinal is 905 in the archive and 906",
        ),
        (
            |archive| drop(archive["rows"].as_array_mut().unwrap().pop()),
            "the manifest's reference and its rows don't start and end alike",
        ),
        (
            |archive| archive["part"]["through"]["tag_checkpoint"] = 41.into(),
            "the part doesn't open: mismatch",
        ),
        (
            |archive| archive["part"]["position"] = "s1.7".into(),
            "the part doesn't open: mismatch",
        ),
        (
            |archive| archive["part"]["position"] = "s2.7".into(),
            "the part doesn't open: unsupported",
        ),
        (
            |archive| archive["store"] = "elsewhere".into(),
            "the archive's folder isn't there",
        ),
    ];
    let folder = Folder::new("differences");
    sample::write(&folder.0, None).unwrap();
    let manifest = folder.manifest();
    for (change, said) in changes {
        for at in 0..2 {
            let mut changed = manifest.clone();
            change(&mut changed["archives"][at]);
            folder.set_manifest(&changed);
            let difference = sample::check(&folder.0).unwrap_err();
            assert!(
                difference.contains(said),
                "{difference:?} instead of {said:?}"
            );
        }
    }
    // A fact that is null in one version of the library and unknown to another is no difference.
    let mut same = manifest.clone();
    for archive in same["archives"].as_array_mut().unwrap() {
        for row in archive["rows"].as_array_mut().unwrap() {
            let facts = row["entry_facts"].as_object_mut().unwrap();
            facts.retain(|_, value| !value.is_null());
            facts.insert("a_later_fact".into(), Value::Null);
        }
    }
    folder.set_manifest(&same);
    sample::check(&folder.0).unwrap();
    // One wrong key opens nothing. The plain archive has none that could be wrong.
    let mut wrong = manifest;
    wrong["archives"][1]["deployment_key"]["secret"] = "00".repeat(32).into();
    folder.set_manifest(&wrong);
    assert!(sample::check(&folder.0)
        .unwrap_err()
        .starts_with("encrypted: "));
}
