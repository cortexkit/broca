//! The `sealed-archive` example's two modes against each other: what `write` stores, `check`
//! finds, and it notices every kind of difference. Everything here goes through the crate's
//! public functions, as another program would.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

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
    sample::write(&folder.0).unwrap();
    let before = files(&folder.0);
    let said = sample::check(&folder.0).unwrap();
    assert_eq!(said, "2 archives with 22 messages are as the manifest says");
    assert_eq!(files(&folder.0), before);
    // A second sample would mix with the first.
    assert!(sample::write(&folder.0).is_err());
    assert_eq!(files(&folder.0), before);
}

/// The sample is only worth reading while it holds the forms that readers get wrong.
#[test]
fn the_sample_holds_every_form_an_archive_can_have() {
    let folder = Folder::new("forms");
    sample::write(&folder.0).unwrap();
    let manifest = folder.manifest();
    let archives = manifest["archives"].as_array().unwrap();
    let encrypted: Vec<_> = archives.iter().map(|a| a["encrypted"].as_bool()).collect();
    assert_eq!(encrypted, [Some(false), Some(true)]);
    for (archive, highest) in archives.iter().zip([70, 62]) {
        let part = &archive["part"];
        assert_eq!(
            (&part["first"], &part["tag_before"]),
            (&json!(901), &json!(40))
        );
        assert_eq!(part["through"]["tag_checkpoint"], highest);

        let rows = archive["rows"].as_array().unwrap();
        let mut used = BTreeSet::new();
        for row in rows {
            let display = &row["entry_facts"]["imported_display"];
            used.extend(
                display
                    .as_object()
                    .into_iter()
                    .flatten()
                    .map(|(name, _)| name.as_str()),
            );
        }
        let all: BTreeSet<&str> = Member::ALL.iter().map(|member| member.as_str()).collect();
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
}

/// Nothing is left in the open log, and the owner's own view reads the same rows.
#[test]
fn a_view_of_each_archive_finds_every_row_sealed() {
    let folder = Folder::new("view");
    sample::write(&folder.0).unwrap();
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
    sample::write(&folder.0).unwrap();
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
