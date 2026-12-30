use std::path::{Path, PathBuf};

use broca_protocol::content::{ContentBlock, Message, Role};
use broca_protocol::{BindPrincipal, SessionScope};
use broca_session_store::record::{Placement, Record};
use broca_wire::head_import::{FileImportParams, ImportHarness, ImportOrigin, ImportSource};
use ck_session_import::head::{
    CallIdentity, HeadHistory, HeadMessage, HeadUsage, SendFacts, SourceRow,
};

use super::*;

fn scratch(name: &str) -> PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let dir = broca_test_support::scratch_root().join(format!(
        "store-import-{name}-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn write(path: &Path, bytes: &[u8]) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, bytes).unwrap();
}

#[cfg(unix)]
#[test]
fn the_path_guard_admits_only_files_under_a_root_after_symlinks() {
    let dir = scratch("guard");
    let root = dir.join("root");
    let outside = dir.join("outside");
    write(&root.join("head.json"), b"{}");
    write(&outside.join("secret.json"), b"{}");
    std::os::unix::fs::symlink(outside.join("secret.json"), root.join("escape.json")).unwrap();
    std::os::unix::fs::symlink(root.join("head.json"), outside.join("inward.json")).unwrap();
    std::fs::create_dir_all(root.join("sub")).unwrap();
    let roots = ImportRoots::new(vec![root.clone()], Some(root.clone()));
    assert_eq!(
        roots.admit(&root.join("head.json")).unwrap(),
        std::fs::canonicalize(root.join("head.json")).unwrap()
    );
    // A link from outside to a file inside reads the file inside.
    assert!(roots.admit(&outside.join("inward.json")).is_ok());
    for refused in [
        outside.join("secret.json"),
        root.join("escape.json"),
        root.join("sub"),
        root.clone(),
        root.join("missing.json"),
        root.join("../outside/secret.json"),
        PathBuf::from("root/head.json"),
    ] {
        let refusal = roots.admit(&refused).unwrap_err();
        assert_eq!(refusal.code, "import_path_refused", "{}", refused.display());
    }
    // No configured root admits nothing.
    assert!(ImportRoots::new(Vec::new(), None)
        .admit(&root.join("head.json"))
        .is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn only_files_inside_the_import_folder_are_ever_deleted() {
    let dir = scratch("delete");
    let folder = dir.join("import-sources");
    let other = dir.join("other-root");
    write(&folder.join("head.json"), b"{}");
    write(&folder.join("head.sends.json"), b"[]");
    write(&folder.join("head.calls.json"), b"{\"calls\":[]}");
    write(&other.join("elsewhere.json"), b"{}");
    write(&other.join("elsewhere.sends.json"), b"[]");
    write(&other.join("elsewhere.calls.json"), b"{\"calls\":[]}");
    std::os::unix::fs::symlink(other.join("elsewhere.json"), folder.join("link.json")).unwrap();
    let roots = ImportRoots::new(vec![folder.clone(), other.clone()], Some(folder.clone()));
    assert!(roots.deletable(&folder.join("head.json")));
    assert!(!roots.deletable(&other.join("elsewhere.json")));
    assert!(
        !roots.deletable(&folder.join("link.json")),
        "a link out of the folder"
    );
    assert!(!roots.deletable(&folder));
    // An OpenCode 2 export and its side file go; a file outside the folder stays.
    delete_sources(
        &roots,
        ImportHarness::OpenCode2,
        &read_now(&folder.join("head.json")),
    );
    assert!(!folder.join("head.json").exists());
    assert!(!folder.join("head.sends.json").exists());
    assert!(!folder.join("head.calls.json").exists());
    delete_sources(
        &roots,
        ImportHarness::OpenCode2,
        &read_now(&other.join("elsewhere.json")),
    );
    assert!(other.join("elsewhere.json").exists());
    assert!(other.join("elsewhere.sends.json").exists());
    assert!(other.join("elsewhere.calls.json").exists());
    // A Pi journal is never deleted, even inside the folder; its side file is.
    write(&folder.join("pi.jsonl"), b"{}\n");
    write(&folder.join("pi.sends.json"), b"[]");
    write(&folder.join("pi.calls.json"), b"{\"calls\":[]}");
    delete_sources(
        &roots,
        ImportHarness::Pi,
        &read_now(&folder.join("pi.jsonl")),
    );
    assert!(folder.join("pi.jsonl").exists());
    assert!(!folder.join("pi.sends.json").exists());
    assert!(!folder.join("pi.calls.json").exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// The files an import of `source` read, as they stand now: the source and each side file
/// beside it.
#[cfg(unix)]
fn read_now(source: &Path) -> ImportSources {
    let side_files = [
        ck_session_import::head::sends_path(source),
        ck_session_import::head::calls_path(source),
    ]
    .into_iter()
    .filter(|path| path.exists())
    .map(|path| ReadFile::now(&path).unwrap())
    .collect();
    ImportSources {
        move_source: None,
        source: ReadFile::now(source).unwrap(),
        side_files,
    }
}

/// An OpenCode 1 extract is read from a private copy of the bytes its digest covers, which is
/// gone once the read ends; with no private folder to copy into, it isn't read at all.
#[test]
fn an_sqlite_source_is_read_from_a_private_copy_that_is_then_removed() {
    let dir = scratch("sqlite");
    let folder = dir.join("import-sources");
    std::fs::create_dir_all(&folder).unwrap();
    let host = dir.join("host.db");
    let db = rusqlite::Connection::open(&host).unwrap();
    db.execute_batch(include_str!(
        "../../../ck-session-import/tests/fixtures/head/opencode1.sql"
    ))
    .unwrap();
    drop(db);
    let source =
        ck_session_import::opencode_extract::extract(&host, "ses_synthetic", &folder).unwrap();
    let mut params = params(
        ImportHarness::OpenCode1,
        Path::new(&source.path),
        source.sha256.clone(),
    );
    params.source.session = "ses_synthetic".into();
    let copies = dir.join("copies");
    let roots = ImportRoots::new(vec![folder.clone()], Some(folder.clone()));
    assert_eq!(
        read_source(&params, &roots).unwrap_err().code,
        "import_source_unreadable"
    );
    let roots = roots.with_scratch(copies.clone());
    let (read, history) = read_source(&params, &roots).unwrap();
    assert!(!history.messages.is_empty());
    assert_eq!(
        read.source.path,
        std::fs::canonicalize(&source.path).unwrap()
    );
    assert_eq!(
        std::fs::read_dir(&copies).unwrap().count(),
        0,
        "the private copy is removed once read"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

mod replaced_tests;

#[test]
fn a_source_whose_digest_differs_is_refused_before_it_is_read() {
    let dir = scratch("digest");
    let path = dir.join("head.json");
    write(&path, b"not json at all");
    let roots = ImportRoots::new(vec![dir.clone()], None);
    let mut params = params(ImportHarness::OpenCode2, &path, "0".repeat(64));
    assert_eq!(
        read_source(&params, &roots).unwrap_err().code,
        "import_digest_mismatch"
    );
    params.source.sha256 = format!("{:x}", sha2::Sha256::digest(b"not json at all"));
    assert_eq!(
        read_source(&params, &roots).unwrap_err().code,
        "import_source_unreadable"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

fn params(harness: ImportHarness, path: &Path, sha256: String) -> FileImportParams {
    FileImportParams {
        import_id: "imp-1".into(),
        source: ImportSource {
            harness,
            path: path.display().to_string(),
            session: "ses_head".into(),
            sha256,
        },
        origin: ImportOrigin {
            kind: "import".into(),
            source_ref: "thalamus:ses_head".into(),
        },
        tag_floor: Some(100),
        retention: None,
        moves_from: None,
        move_list: None,
    }
}

fn core() -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: "prefrontal-core".into(),
    }
}

fn text(role: Role, text: &str) -> Message {
    Message::new(role, vec![ContentBlock::Text { text: text.into() }])
}

fn message(mid: Option<&str>, message: Message) -> HeadMessage {
    HeadMessage {
        mid: mid.map(str::to_owned),
        message,
        written_at_ms: mid.map(|_| 1_000),
        created_at_ms: mid.map(|_| 1_000),
        usage: None,
        media: Vec::new(),
        calls: Vec::new(),
        send: None,
        rides: Vec::new(),
    }
}

fn send(sender: &str, template: Option<&str>) -> SendFacts {
    SendFacts {
        client_message_id: Some(format!("cm-{sender}")),
        sender: sender.into(),
        template: template.map(str::to_owned),
        marks: Some(serde_json::json!({"notice": true})),
        delivery_mode: None,
        delivery_tool_call_id: None,
        text: None,
        send_id: "s".into(),
    }
}

/// A history of: the owner's plain prompt, the owner's templated prompt, a module's send, and
/// an assistant reply whose call's results came as a message broca makes, with a ride.
fn history() -> HeadHistory {
    let call: ContentBlock = serde_json::from_value(serde_json::json!({
        "type": "tool_call", "tool_call_id": "c1", "tool_name": "read", "input": {}
    }))
    .unwrap();
    let result: ContentBlock = serde_json::from_value(serde_json::json!({
        "type": "tool_result", "tool_call_id": "c1",
        "output": {"kind": "text", "text": "ok"}, "is_error": false
    }))
    .unwrap();
    let mut plain = message(Some("u1"), text(Role::User, "plain prompt"));
    plain.send = Some(send("prefrontal-core", None));
    let mut templated = message(Some("u2"), text(Role::User, "templated prompt"));
    templated.send = Some(send("prefrontal-core", Some("core-nudge")));
    let mut module = message(Some("u3"), text(Role::User, "from a module"));
    module.send = Some(send("magic-context", None));
    let mut assistant = message(
        Some("a1"),
        Message::new(
            Role::Assistant,
            vec![
                ContentBlock::Text {
                    text: "reading".into(),
                },
                call,
            ],
        ),
    );
    assistant.usage = Some(HeadUsage {
        prompt_tokens: Some(10),
        output_tokens: Some(2),
        ..HeadUsage::default()
    });
    assistant.calls = vec![CallIdentity {
        tool_call_id: "c1".into(),
        source_tool_call_id: "c1".into(),
        call_key: "a1/c1".into(),
        carrier: "thalamus-harness".into(),
        schema_pin: None,
        started_at: None,
        finished_at: None,
        unanswered: None,
    }];
    let mut results = message(None, Message::new(Role::Tool, vec![result]));
    let mut ride = send("occi", Some("occi-ride"));
    ride.delivery_mode = Some("tool_result".into());
    ride.delivery_tool_call_id = Some("c1".into());
    ride.text = Some("\n\nride".into());
    ride.send_id = "ride-1".into();
    results.rides = vec![ride];
    HeadHistory {
        messages: vec![plain, templated, module, assistant, results],
        rows: vec![
            SourceRow {
                mid: "u1".into(),
                message: Some(0),
                finished_summary: false,
            },
            SourceRow {
                mid: "sys".into(),
                message: None,
                finished_summary: false,
            },
            SourceRow {
                mid: "u2".into(),
                message: Some(1),
                finished_summary: false,
            },
            SourceRow {
                mid: "u3".into(),
                message: Some(2),
                finished_summary: false,
            },
            SourceRow {
                mid: "a1".into(),
                message: Some(3),
                finished_summary: false,
            },
        ],
        dropped_system_messages: 1,
    }
}

fn seeded(history: HeadHistory, floor: Option<u64>) -> Result<Seed, ImportRefusal> {
    seeded_with_map(history, floor, None)
}

fn seeded_with_map(
    history: HeadHistory,
    floor: Option<u64>,
    source: Option<&move_list::SourceMap>,
) -> Result<Seed, ImportRefusal> {
    let mut params = params(ImportHarness::OpenCode2, Path::new("/x"), "ab".into());
    params.tag_floor = floor;
    let scope = SessionScope {
        owner: core(),
        scope_ref: "agent:head".into(),
        scope_epoch: 1,
        flow_id: None,
        sender: None,
        agent_id: None,
        run_id: None,
        agent_id_frozen: false,
    };
    seed_with_source_map(
        history,
        &SeedFacts {
            params: &params,
            principal: &core(),
            scope: Some(&scope),
            now_ms: 5,
            prefix: "gfeed",
            first_seq: 10,
            first_ordinal: 1,
            tag_before: 0,
        },
        source,
    )
}

#[test]
fn only_the_matching_assistant_keeps_its_source_word() {
    use broca_protocol::turn_end_stamp::TurnEndStamp;
    use serde_json::json;

    let mut map = json!({
        "source": {"harness":"opencode2", "session":"old-chat"},
        "rows":[
            {"id":"u1", "source_mid":"user", "source_entry":1, "turn_end_word":"ignore"},
            {"id":"a1", "source_mid":"assistant", "source_entry":2},
            {"id":null, "source_mid":"folded", "source_entry":3, "merged_into":"a1", "turn_end_word":"ignore"}
        ]
    });
    for (word, expected) in [
        (None, None),
        (Some(json!(null)), Some(TurnEndStamp::NoWord)),
        (Some(json!("sent")), Some(TurnEndStamp::Word("sent".into()))),
        (Some(json!(" sent")), None),
        (Some(json!("")), None),
    ] {
        if let Some(word) = word {
            map["rows"][1]["turn_end_word"] = word;
        }
        let source = serde_json::from_value(map.clone()).unwrap();
        let seed = seeded_with_map(history(), None, Some(&source)).unwrap();
        let replies = facts(&seed);
        assert_eq!(replies.len(), 5);
        assert_eq!(replies[3].mid, "a1");
        assert_eq!(replies[3].reply().turn_end_word, expected);
        assert!(replies
            .iter()
            .enumerate()
            .all(|(index, facts)| index == 3 || facts.turn_end_word.is_none()));
    }
    for bad in [json!(false), json!(1), json!([]), json!({})] {
        map["rows"][1]["turn_end_word"] = bad;
        assert!(serde_json::from_value::<move_list::SourceMap>(map.clone()).is_err());
    }
    map["rows"][1]["turn_end_word"] = json!("sent");
    map["rows"][1]["unrecognized"] = json!(true);
    assert!(serde_json::from_value::<move_list::SourceMap>(map).is_err());
}

#[test]
fn v12_foreign_transcript_import_does_not_infer_tool_removal_records() {
    let mut source = history();
    let wording = broca_protocol::session_change::tool_removal_text("read", true);
    source.messages[0].message = text(Role::User, &wording);
    let seed = seeded(source, None).unwrap();
    assert!(seed.records.iter().any(|record| matches!(record,
        Record::Input(input) if input.message.content.iter().any(|block| matches!(block,
            ContentBlock::Text { text } if text.as_str() == wording)))));
    assert!(seed
        .records
        .iter()
        .all(|record| !matches!(record, Record::PlanNotes(_) | Record::RefreshApplied(_))));
}

fn facts(seed: &Seed) -> Vec<&broca_session_store::record::EntryFacts> {
    seed.records
        .iter()
        .filter_map(|record| match record {
            Record::EntryFacts(facts) => Some(&**facts),
            _ => None,
        })
        .collect()
}

/// An import asking for retention records it on the completed run that holds the imported
/// history, so the retention sweep gives the imported session a deadline counted from the
/// import; without it the session has none.
#[test]
fn an_imports_retention_gives_the_session_a_deadline() {
    let deadline = |retention: Option<u64>| {
        let mut params = params(ImportHarness::OpenCode2, Path::new("/x"), "ab".into());
        params.retention = retention;
        let seed = seed(
            history(),
            &SeedFacts {
                params: &params,
                principal: &core(),
                scope: None,
                now_ms: 5_000,
                prefix: "gfeed",
                first_seq: 10,
                first_ordinal: 1,
                tag_before: 0,
            },
        )
        .unwrap();
        let records: Vec<(u64, Record)> = (10..).zip(seed.records).collect();
        crate::retention::store::store_policy(&records)
    };
    assert_eq!(
        deadline(Some(3_600)),
        Some((3_600, 5_000, Some(5_000 + 3_600_000)))
    );
    assert_eq!(deadline(None), None);
}

/// A reply whose move list holds `rows` rows, each about 60 bytes on the wire.
fn reply_with_rows(rows: u64) -> broca_wire::head_import::FileImportReply {
    broca_wire::head_import::FileImportReply {
        list: None,
        moves: broca_wire::head_import::MoveList {
            shape: broca_wire::head_import::MoveListShape::Plugin,
            rows: (1..=rows)
                .map(|n| broca_wire::head_import::MoveRow {
                    mid: format!("msg_{n:026}"),
                    entry: Some(n),
                    finished_summary: None,
                    added: false,
                })
                .collect(),
            total: None,
            next_from: None,
        },
        newest: broca_wire::head_import::ImportNewest {
            ordinal: rows,
            mid: format!("msg_{rows:026}"),
            digest: "synthetic-digest".into(),
        },
        history_version: 1,
        incarnation: "abcd".into(),
        imported_messages: rows,
        dropped_system_messages: 0,
    }
}

/// Walking a list too large for one page from row 0 by `next_from` serves every row once, in
/// order, each page within the page budget and each with the list's total; the last page names
/// no next one. A page past the end is refused.
#[test]
fn paging_a_large_move_list_serves_every_row_once_within_the_budget() {
    let rows = 100_000;
    let whole = reply_with_rows(rows);
    let mut walked = Vec::new();
    let mut pages = 0;
    let mut from = Some(0);
    while let Some(at) = from {
        let page = page_moves(whole.clone(), at).unwrap();
        pages += 1;
        assert_eq!(page.moves.total, Some(rows));
        assert!(serde_json::to_vec(&page.moves.rows).unwrap().len() <= MOVES_PAGE_BYTES + 1);
        assert!(!page.moves.rows.is_empty());
        assert_eq!(
            (page.newest.clone(), page.imported_messages),
            (whole.newest.clone(), rows)
        );
        walked.extend(page.moves.rows);
        from = page.moves.next_from;
        if let Some(next) = from {
            assert_eq!(
                next,
                walked.len() as u64,
                "the next page starts after this one"
            );
        }
    }
    assert!(pages > 1, "a list this size takes several pages");
    assert_eq!(walked, whole.moves.rows);
    let end = page_moves(whole.clone(), rows).unwrap();
    assert!(end.moves.rows.is_empty());
    assert_eq!((end.moves.total, end.moves.next_from), (Some(rows), None));
    assert_eq!(
        page_moves(whole, rows + 1).unwrap_err().code,
        "invalid_params"
    );
}

/// The page a call asks for is not part of the import's payload, so its digest is the same
/// whatever page is asked for.
#[test]
fn the_payload_digest_leaves_out_the_page_asked_for() {
    let dir = scratch("digest");
    let mut params = params(
        ImportHarness::OpenCode2,
        &dir.join("head.json"),
        "ab".into(),
    );
    let unpaged = payload_digest(&params);
    params.moves_from = Some(17);
    assert_eq!(payload_digest(&params), unpaged);
    params.tag_floor = Some(1);
    assert_ne!(payload_digest(&params), unpaged);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn old_plugin_receipt_retries_omit_absent_finished_summary() {
    use broca_session_store::codec::Message as _;
    let seed = seeded(history(), None).unwrap();
    let newest = newest_of_records(&seed.records).unwrap();
    let mut receipt = seed.receipt;
    receipt.shape = "plugin".into();
    for row in &mut receipt.moves {
        row.finished_summary = None;
    }
    let receipt = broca_session_store::record::ImportReceipt::decode(&receipt.encode()).unwrap();
    let reply =
        serde_json::to_value(reply_of(&receipt, 0, "abcd".into(), newest).unwrap()).unwrap();
    assert!(reply["moves"]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row.get("finished_summary").is_none()));
}

#[test]
fn offline_moves_keep_the_wire_shape_and_mark_only_store_minted_identity() {
    let history = history();
    let preview = offline_moves(history.clone(), Some(40)).unwrap();
    let encoded = serde_json::to_value(&preview.moves).unwrap();
    let decoded: broca_wire::head_import::MoveList =
        serde_json::from_value(encoded.clone()).unwrap();
    assert_eq!(decoded, preview.moves);
    assert_eq!(preview.unminted, 1);
    assert_eq!(preview.newest.ordinal, 5);
    assert_eq!(preview.newest.mid, "unminted:1");
    assert_eq!(preview.newest.digest, "unminted:1");
    assert!(preview
        .moves
        .rows
        .iter()
        .all(|row| row.finished_summary == Some(false)));
    assert!(encoded["rows"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row.get("source_entry").is_none()));
    let added = preview.moves.rows.iter().find(|row| row.added).unwrap();
    assert_eq!(
        (&added.mid, added.entry),
        (&"unminted:1".to_string(), Some(5))
    );
    for source in &history.rows {
        let row = preview
            .moves
            .rows
            .iter()
            .find(|row| !row.added && row.mid == source.mid)
            .unwrap();
        assert_eq!(row.entry, source.message.map(|index| index as u64 + 1));
    }
    let mut with_last_source = history.clone();
    let mut last = with_last_source.messages[0].clone();
    last.mid = Some("last-user".into());
    last.send = None;
    with_last_source.rows.push(SourceRow {
        mid: "last-user".into(),
        message: Some(with_last_source.messages.len()),
        finished_summary: false,
    });
    with_last_source.messages.push(last);
    let preview = offline_moves(with_last_source.clone(), Some(40)).unwrap();
    let actual = seeded(with_last_source, Some(40)).unwrap();
    assert_eq!(preview.newest, newest_of_records(&actual.records).unwrap());
    assert_eq!(preview.newest.mid, "last-user");
    let refused = offline_moves(history.clone(), Some(MAX_PART_NUMBER + 1)).unwrap_err();
    assert_eq!(refused.code, "import_tag_floor_refused");
    assert_eq!(refused.message_ordinal, None);
    let mut reserved = history;
    reserved.messages[0].mid = Some("gfeed.1".into());
    reserved.rows[0].mid = "gfeed.1".into();
    let refused = offline_moves(reserved, None).unwrap_err();
    assert_eq!(refused.code, "import_id_refused");
    assert_eq!(refused.message_ordinal, Some(1));
}

/// The source runner's notice rule: the owner's plain prompt has none, the owner's templated
/// prompt and a module's send have one, naming the sender and template.
#[test]
fn notices_follow_the_source_runners_rule() {
    let seed = seeded(history(), Some(100)).unwrap();
    let notices: Vec<_> = facts(&seed)
        .iter()
        .map(|facts| {
            facts
                .notice
                .as_ref()
                .map(|notice| (notice.sender.clone(), notice.template.clone()))
        })
        .collect();
    assert_eq!(
        notices,
        [
            None,
            Some(("prefrontal-core".into(), Some("core-nudge".into()))),
            Some(("magic-context".into(), None)),
            None,
            None,
        ]
    );
}

/// Part numbers count on from `tag_floor`; a floor beyond the protocol's integers is refused.
#[test]
fn part_numbers_start_above_the_tag_floor() {
    let seed = seeded(history(), Some(100)).unwrap();
    let bases: Vec<u64> = facts(&seed).iter().map(|facts| facts.tag_base).collect();
    assert_eq!(bases[0], 100);
    assert!(bases.windows(2).all(|pair| pair[0] <= pair[1]));
    assert!(bases[1] > 100, "the first message's text takes a number");
    assert_eq!(
        seeded(history(), Some(9_007_199_254_740_992))
            .err()
            .unwrap()
            .code,
        "import_tag_floor_refused"
    );
    assert_eq!(facts(&seeded(history(), None).unwrap())[0].tag_base, 0);
}

/// Each message keeps its source id; the results message broca makes takes an id it mints from
/// its facts record's seq; the batch is one seeded run with every message placed `Imported`.
#[test]
fn the_seed_keeps_source_ids_and_mints_only_for_messages_broca_makes() {
    let seed = seeded(history(), Some(0)).unwrap();
    assert!(matches!(&seed.records[0], Record::RunStart(start)
        if start.seeded == Some(true)
            && start.send_id.as_deref() == Some("imp-1")
            && start.compaction_plan_version.is_some()));
    assert!(matches!(seed.records.last(), Some(Record::RunEnd(_))));
    assert!(seed.records.iter().all(|record| match record {
        Record::Input(input) => input.placement == Placement::Imported,
        _ => true,
    }));
    let mids: Vec<_> = facts(&seed).iter().map(|facts| facts.mid.clone()).collect();
    let results_at = seed
        .records
        .iter()
        .rposition(|record| matches!(record, Record::EntryFacts(_)))
        .unwrap();
    assert_eq!(
        mids,
        [
            "u1",
            "u2",
            "u3",
            "a1",
            &format!("gfeed.{}", 10 + results_at)
        ]
    );
    assert_eq!(
        seed.ids,
        [
            ("u1".to_owned(), 1),
            ("u2".to_owned(), 2),
            ("u3".to_owned(), 3),
            ("a1".to_owned(), 4)
        ]
    );
    let moves: Vec<_> = seed
        .receipt
        .moves
        .iter()
        .map(|row| (row.mid.as_str(), row.ordinal))
        .collect();
    // The results broca split off `a1` are listed right after it, under the id minted for them.
    let minted = format!("gfeed.{}", 10 + results_at);
    assert_eq!(
        moves,
        [
            ("u1", Some(1)),
            ("sys", None),
            ("u2", Some(2)),
            ("u3", Some(3)),
            ("a1", Some(4)),
            (minted.as_str(), Some(5))
        ]
    );
    assert_eq!(seed.receipt.dropped_system_messages, 1);
}

/// The calls keep their source keys with their carrier; a ride becomes delivered text beside
/// the result with its sender, template and send id; a send's facts land on its message.
#[test]
fn call_keys_rides_and_send_facts_are_recorded() {
    let seed = seeded(history(), Some(0)).unwrap();
    let turn = seed
        .records
        .iter()
        .find_map(|record| match record {
            Record::TurnFacts(turn) => Some(turn),
            _ => None,
        })
        .unwrap();
    assert_eq!(turn.ordinal, 4);
    assert_eq!(turn.calls[0].call_key, "a1/c1");
    assert_eq!(turn.calls[0].carrier.as_deref(), Some("thalamus-harness"));
    let ride = seed
        .records
        .iter()
        .find_map(|record| match record {
            Record::ResultAppend(append) => Some(append),
            _ => None,
        })
        .unwrap();
    assert_eq!(ride.text, "\n\nride");
    assert_eq!(ride.send_id.as_deref(), Some("ride-1"));
    assert_eq!(ride.notice.as_ref().unwrap().sender, "occi");
    assert_eq!(
        ride.notice.as_ref().unwrap().template.as_deref(),
        Some("occi-ride")
    );
    let all = facts(&seed);
    assert_eq!(
        all[2].client_message_id.as_deref(),
        Some("cm-magic-context")
    );
    assert_eq!(all[2].sender.as_deref(), Some("magic-context"));
    assert_eq!(
        all[2].marks.as_deref(),
        Some(&serde_json::json!({"notice": true}))
    );
    assert_eq!(all[3].usage.unwrap().prompt_tokens, Some(10));
    assert_eq!(all[4].delivery_mode.as_deref(), Some("tool_result"));
    assert_eq!(all[4].delivery_tool_call_id.as_deref(), Some("c1"));
    // The results message has no time of its own and takes the one before it.
    assert_eq!(all[4].written_at_ms, Some(1_000));
    assert_eq!(all[4].created_at_ms, None);
    assert!(all
        .iter()
        .all(|facts| facts.run_id.is_none() && !facts.native));
}

#[test]
fn call_side_file_facts_are_stored_without_import_time_defaults() {
    for (host, harness, journal, session) in [
        (
            "opencode2",
            ImportHarness::OpenCode2,
            "export.json",
            "unused",
        ),
        (
            "pi",
            ImportHarness::Pi,
            "export.jsonl",
            "01a1c3a2-83cc-718b-bcb8-06f631d16cd7",
        ),
    ] {
        let dir = scratch(host);
        let fixtures = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../ck-session-import/tests/fixtures/thalamus-export-calls-v1")
            .join(host);
        let bytes = std::fs::read(fixtures.join(journal)).unwrap();
        let path = dir.join(journal);
        write(&path, &bytes);
        let roots = ImportRoots::new(vec![dir.clone()], None);
        let mut params = params(harness, &path, format!("{:x}", Sha256::digest(&bytes)));
        params.source.session = session.into();
        let (_, before) = read_source(&params, &roots).unwrap();
        assert!(before
            .messages
            .iter()
            .flat_map(|message| &message.calls)
            .all(|call| {
                call.carrier
                    == if host == "pi" {
                        "thalamus-pi"
                    } else {
                        "thalamus-harness"
                    }
                    && call.schema_pin.is_none()
                    && call.started_at.is_none()
                    && call.finished_at.is_none()
                    && call.unanswered.is_none()
            }));
        let side = std::fs::read(fixtures.join("export.calls.json")).unwrap();
        write(&ck_session_import::head::calls_path(&path), &side);
        let (_, history) = read_source(&params, &roots).unwrap();
        let seed = seeded(history, Some(0)).unwrap();
        let calls: Vec<_> = seed
            .records
            .iter()
            .filter_map(|record| match record {
                Record::TurnFacts(turn) => Some(&turn.calls),
                _ => None,
            })
            .flatten()
            .collect();
        let expected: serde_json::Value = serde_json::from_slice(&side).unwrap();
        assert_eq!(calls.len(), 2);
        for (index, call) in calls.iter().enumerate() {
            let row = &expected["calls"][index];
            assert_eq!(call.call_key, row["call_key"].as_str().unwrap());
            assert_eq!(call.carrier.as_deref(), Some("thalamus-harness"));
            assert_eq!(call.schema_pin.as_deref(), row.get("schema_pin"));
            assert_eq!(call.dispatched_at_ms, row["started_at"].as_u64());
            assert_eq!(call.finished_at_ms, row["finished_at"].as_u64());
            assert_eq!(call.unanswered, None);
        }
        let ride = serde_json::json!([{
            "call_key": expected["calls"][0]["call_key"], "send_id": "ride",
            "sender": "occi", "delivered_as": "tool_result", "text": "a ride",
        }]);
        write(
            &ck_session_import::head::sends_path(&path),
            &serde_json::to_vec(&ride).unwrap(),
        );
        let (_, history) = read_source(&params, &roots).unwrap();
        let rides: Vec<_> = history
            .messages
            .iter()
            .flat_map(|message| &message.rides)
            .collect();
        assert_eq!(rides.len(), 1);
        assert_eq!(rides[0].send_id, "ride");
        assert_eq!(
            rides[0].delivery_tool_call_id.as_deref(),
            Some(expected["calls"][0]["tool_call_id"].as_str().unwrap())
        );
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn call_side_file_recorded_closures_reach_turn_facts() {
    for reason in ["denied", "not_executed", "interrupted", "cancelled"] {
        let mut history = history();
        let call = &mut history.messages[3].calls[0];
        call.unanswered = Some(reason.into());
        let seed = seeded(history, Some(0)).unwrap();
        let call = seed
            .records
            .iter()
            .find_map(|record| match record {
                Record::TurnFacts(turn) => turn.calls.first(),
                _ => None,
            })
            .unwrap();
        assert_eq!(call.unanswered.map(|why| why.as_str()), Some(reason));
        assert_eq!(call.schema_pin, None);
        assert_eq!(call.dispatched_at_ms, None);
        assert_eq!(call.finished_at_ms, None);
    }
}

/// An imported call keeps every fact its source supplied, an outcome this build doesn't know and
/// a size of zero included, with nothing filled in, beside a call of broca's own that has the
/// same id and the same key text and ended otherwise. Both reads tell the two apart by who
/// minted the key, while the session is open and once it is sealed and opened again. An imported
/// finish time beside a reason for having no answer is served as it was.
///
/// What an import reads of a call holds no outcome and no size: the full pattern below stops
/// compiling when it does, and they should then come through it. Until then they are put into
/// the turn facts the import made.
#[tokio::test]
async fn an_imported_call_keeps_its_facts_beside_a_local_one_with_its_key() {
    use broca_protocol::{MessageId, ToolCallId, ToolOutput, ToolResult};
    use broca_session_loop::parts::MemoryParts;
    use broca_session_loop::writer::Writer as _;
    use broca_session_store::backend::{MemoryBackend, SessionAddr};
    use broca_session_store::codec::Digest;
    use broca_session_store::head::SessionTriple;
    use broca_session_store::keys::DeploymentKey;
    use broca_session_store::record::{
        Assistant, BatchEnd, BatchStart, CallDisplayFact, CallOutcome, ToolIntent, ToolOutcome,
        ToolReply,
    };
    use broca_session_store::session::Session;

    let mut history = history();
    let CallIdentity {
        tool_call_id: _,
        source_tool_call_id: _,
        call_key: key,
        carrier: _,
        schema_pin: _,
        started_at: _,
        finished_at: _,
        unanswered: _,
    } = history.messages[3].calls[0].clone();
    let mut refused = history.messages[3].calls[0].clone();
    refused.tool_call_id = "c2".into();
    refused.source_tool_call_id = "c2".into();
    refused.call_key = "a1/c2".into();
    refused.finished_at = Some(900);
    refused.unanswered = Some("denied".into());
    history.messages[3].calls.push(refused);
    let call = |id: &str| -> ContentBlock {
        serde_json::from_value(serde_json::json!({
            "type": "tool_call", "tool_call_id": id, "tool_name": "read", "input": {}
        }))
        .unwrap()
    };
    history.messages[3].message.content.push(call("c2"));
    let mut seed = seeded(history, Some(0)).unwrap();
    for record in &mut seed.records {
        if let Record::TurnFacts(turn) = record {
            std::sync::Arc::make_mut(turn).calls[0].display_fact =
                Some(Box::new(CallDisplayFact {
                    finished_at_ms: None,
                    outcome: Some("timed_out_upstream".into()),
                    output_bytes: Some(0),
                }));
        }
    }

    let backend = MemoryBackend::default();
    let addr = SessionAddr("0123456789abcdef".into());
    let triple = SessionTriple {
        project_root: "/synthetic".into(),
        harness: "broca".into(),
        session: "imported".into(),
    };
    let deployment = DeploymentKey::new(1, &[7; 32]);
    let mut session = Session::create(&backend, addr.clone(), triple.clone(), &deployment, false)
        .await
        .unwrap();
    let Some(Record::RunStart(imported)) = seed.records.first() else {
        panic!("an import starts with its run");
    };
    let mut start = imported.clone();
    start.run_id = "local".into();
    start.seeded = None;
    session.append(&seed.records, true).await.unwrap();
    session
        .append(&[Record::RunStart(start)], true)
        .await
        .unwrap();
    let parts = MemoryParts::default();
    let facts = broca_session_loop::run::open_run_facts(&session, &parts)
        .await
        .unwrap();
    let id = ToolCallId("c1".into());
    let batch_id = "local-batch".to_owned();
    let mut writer = facts.placed(&mut session);
    writer
        .append(
            &[Record::Assistant(Assistant {
                run_id: "local".into(),
                step_id: 1,
                provider_message_id: MessageId("local".into()),
                message: Message::new(Role::Assistant, vec![call("c1")]).into(),
                usage: None,
                written_at_ms: Some(2_000),
                last_content_at_ms: None,
                budget_finalize: None,
                tags_v1: None,
                pruned: Vec::new(),
                fallback_reasoning: Vec::new(),
            })],
            true,
        )
        .await
        .unwrap();
    writer
        .append(
            &[
                Record::BatchStart(BatchStart {
                    run_id: "local".into(),
                    batch_id: batch_id.clone(),
                    step_id: 1,
                    planned: vec![id.clone()],
                    mid: None,
                    shown_tags: Vec::new(),
                }),
                Record::ToolIntent(ToolIntent {
                    run_id: "local".into(),
                    batch_id: batch_id.clone(),
                    tool_call_id: id.clone(),
                    tool_name: Some("read".into()),
                    module_id: Some("tools".into()),
                    args_digest: Digest([0; 32]),
                    args: None,
                    call_key: Some(key.clone()),
                    approval_digest: None,
                    dispatched_at_ms: Some(2_000),
                    schema_pin: None,
                    hooks: None,
                    key_derived: None,
                    tool_route: None,
                    wake_at_ms: None,
                }),
            ],
            true,
        )
        .await
        .unwrap();
    writer
        .append(
            &[
                Record::ToolReply(ToolReply {
                    run_id: "local".into(),
                    batch_id: Some(batch_id.clone()),
                    result: ToolResult {
                        tool_call_id: id.clone(),
                        output: ToolOutput::Text {
                            text: "local".into(),
                        },
                        cut: None,
                        provider_error_code: None,
                        refused: false,
                        is_error: false,
                    },
                    finished_at_ms: Some(2_100),
                    tags_v1: None,
                    media: Vec::new(),
                }),
                Record::ToolOutcome(ToolOutcome {
                    run_id: "local".into(),
                    batch_id: batch_id.clone(),
                    tool_call_id: id,
                    outcome: CallOutcome::Completed,
                    result_digest: Digest([0; 32]),
                    is_error: false,
                    reason: None,
                    finished_at_ms: Some(2_100),
                    detail: None,
                    hooks: None,
                    call_key: None,
                    yielded_by: None,
                    unsent_intent_key: None,
                    display_fact: None,
                    activity_watermark_ms: None,
                }),
                Record::BatchEnd(BatchEnd {
                    run_id: "local".into(),
                    batch_id,
                }),
            ],
            true,
        )
        .await
        .unwrap();

    let expected = [
        serde_json::json!([
            {"tool_call_id": "c1", "call_key": key, "call_carrier": "thalamus-harness",
             "outcome": "timed_out_upstream", "output_bytes": 0},
            {"tool_call_id": "c2", "call_key": "a1/c2", "call_carrier": "thalamus-harness",
             "finished_at": 900, "unanswered": "denied"},
        ]),
        serde_json::json!([
            {"tool_call_id": "c1", "call_key": key, "started_at": 2_000, "finished_at": 2_100,
             "outcome": "ok", "output_bytes": 5},
        ]),
    ];
    assert_eq!(told(&session, &parts).await, expected, "open");
    session.seal(None, 1).await.unwrap();
    session.close().await.unwrap();
    let session = Session::load(&backend, addr, &triple, &deployment)
        .await
        .unwrap();
    assert_eq!(told(&session, &parts).await, expected, "sealed and opened");
}

/// What a `session.read` with display facts tells of each message's calls, which the history
/// display must tell too.
async fn told<B: broca_session_store::backend::SessionBackend>(
    session: &broca_session_store::session::Session<B>,
    parts: &broca_session_loop::parts::MemoryParts,
) -> Vec<serde_json::Value> {
    let key = broca_protocol::BindIdentity::new("/synthetic", "broca", "imported");
    let mut request = crate::serve::SessionReadRequest::new(key, Some(1), None);
    request.include_display_facts = true;
    crate::store_export::tests::check(session, parts).await;
    let page = crate::store_read::serve_view(session, parts, &request)
        .await
        .unwrap();
    page.messages
        .iter()
        .filter(|message| !message.tool_times.is_empty())
        .map(|message| {
            let read = serde_json::to_value(&message.tool_times).unwrap();
            let row = serde_json::to_value(crate::history::project(message, None)).unwrap();
            let calls: Vec<_> = row["parts"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|part| part["type"] == "tool_call")
                .collect();
            for (part, time) in calls.iter().zip(read.as_array().unwrap()) {
                for (member, value) in time.as_object().unwrap() {
                    assert_eq!(&part[member], value, "{member}");
                }
                for member in ["started_at", "finished_at", "outcome", "output_bytes"] {
                    assert_eq!(part.get(member), time.get(member), "{member}");
                }
            }
            assert_eq!(calls.len(), message.tool_times.len());
            read
        })
        .collect()
}

#[test]
fn an_empty_history_or_a_broca_shaped_id_is_refused() {
    let mut empty = history();
    empty.messages.clear();
    assert_eq!(seeded(empty, None).err().unwrap().code, "import_empty");
    let mut shaped = history();
    shaped.messages[0].mid = Some("g0123456789abcdef.4".into());
    assert_eq!(
        seeded(shaped, None).err().unwrap().code,
        "import_id_refused"
    );
}
