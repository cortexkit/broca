use std::{collections::BTreeMap, fs, path::Path};

use broca_records::{move_fence, session_storage::StorageClass};
use rusqlite::{Connection, OpenFlags};
use serde_json::{json, Value};

use super::{fixture::NAMES, snapshot, Rig, Sample};

pub(super) fn address(chat: &str) -> String {
    broca_core::session_addr(&bind(chat))
}

fn bind(chat: &str) -> broca_protocol::BindIdentity {
    broca_protocol::BindIdentity::new(
        broca_protocol::session::UNSCOPED_SESSION_ROOT,
        "broca",
        chat,
    )
}

fn list(root: &Path, path: &Path, entries: &mut Vec<String>) {
    let relative = path.strip_prefix(root).unwrap().to_string_lossy();
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() => {
            entries.push(format!("{relative}/"));
            for entry in fs::read_dir(path).unwrap() {
                list(root, &entry.unwrap().path(), entries);
            }
        }
        Ok(_) => entries.push(relative.into_owned()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => panic!("could not inspect {relative}: {error}"),
    }
}

pub(super) fn footprint(root: &Path, chat: &str) -> Value {
    let addr = address(chat);
    let classes: BTreeMap<_, _> = StorageClass::ALL
        .into_iter()
        .map(|class| {
            let mut files = Vec::new();
            for parent in ["heads", "logs", "objects"] {
                list(
                    root,
                    &class.store_root(root).join(parent).join(&addr),
                    &mut files,
                );
            }
            files.sort();
            (class.to_string(), files)
        })
        .collect();
    let mark = move_fence::left::left_path(root, &addr);
    let mut files = Vec::new();
    for extension in ["left", "moving", "moved"] {
        list(root, &mark.with_extension(extension), &mut files);
    }
    let names = broca_module::store_open::names_in_moves(&bind(chat));
    let cuts: Vec<_> = names
        .iter()
        .filter(|name| move_fence::cut_fence(root, name).unwrap().is_some())
        .collect();
    let importing = !move_fence::waiting_imports(root, &names.each_ref().map(String::as_str))
        .unwrap()
        .is_empty();
    let hold = move_fence::hold::read_hold(root, &addr).unwrap().is_some();
    json!({"address":addr, "classes":classes, "move_files":files, "cut_fences":cuts, "waiting_imports":importing, "part_hold":hold})
}

pub(super) fn before_after(
    root: &Path,
    chat: &str,
    before: Value,
    reply: &Sample,
) -> Option<Value> {
    let after = footprint(root, chat);
    (before != after || reply.case == "list_only").then(|| {
        json!({
            "chat":chat,"request_and_reply":reply,"before":before,"after":after,
        })
    })
}

pub(super) fn before_place(rig: &Rig) -> Value {
    // Let SQLite read a private copy so even its shared-memory recovery cannot touch the state root.
    let copy = rig.base.join("index-diagnostic");
    fs::create_dir(&copy).unwrap();
    for name in ["run-index.db", "run-index.db-wal", "run-index.db-shm"] {
        let from = rig.state.join(name);
        if from.exists() {
            fs::copy(from, copy.join(name)).unwrap();
        }
    }
    let conn =
        Connection::open_with_flags(copy.join("run-index.db"), OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let rows = |table: &str, addr: &str, reference: &str| {
        let mut query = conn.prepare(&format!("SELECT address, session_ref FROM {table} WHERE address=?1 OR session_ref=?2 ORDER BY address, session_ref")).unwrap();
        query
            .query_map([addr, reference], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    let state: BTreeMap<_, _> = NAMES.into_iter().filter(|&chat| chat != "carried").map(|chat| {
        let addr = address(chat);
        let reference = broca_core::agent_session_ref(&bind(chat));
        (chat, json!({
            "footprint":footprint(&rig.state, chat), "primary_rows":rows("agent_data_session_ref", &addr, &reference),
            "alias_rows":rows("agent_data_session_ref_v2", &addr, &reference),
        }))
    }).collect();
    json!(state)
}

pub(super) async fn assert_second_place(rig: &mut Rig) {
    assert_eq!(
        super::heads(&rig.entry()),
        [
            "heads/334737c3ada85f91/head",
            "heads/4caa58479a113ebd/head",
            "heads/96198d992951063e/head",
            "heads/aa1f08e3c53ac431/head",
            "heads/d35962c979cdb074/head",
            "heads/dea0b71d9763c27a/head",
            "heads/eb1d5c81c482d9ca/head"
        ]
    );
    assert_eq!(
        super::heads(&rig.live()),
        ["heads/3c956ffc82b6babf/head", "heads/640478fc080b0799/head"]
    );
    rig.run = "transaction-fixture-again";
    rig.undo = rig.base.join("undo-again");
    fs::create_dir(&rig.undo).unwrap();
    rig.seal();
    let before = snapshot(&rig.state);
    // A refused Place cannot publish anything into the destination, including for names
    // previously installed by a successful Place and then taken back by Undo.
    assert_eq!(
        rig.place().await,
        Err(crate::store_replacement::CheckError::Refused(
            "chat_address_in_use"
        ))
    );
    let after = snapshot(&rig.state);
    let changed: Vec<_> = before
        .keys()
        .chain(after.keys())
        .filter(|name| before.get(*name) != after.get(*name))
        .collect();
    assert!(changed.is_empty(), "refused Place changed: {changed:?}");
}
