//! A chat whose messages lie in four places, and the same messages in a session that never moved.
//!
//! | Messages | Where | Written by |
//! |---|---|---|
//! | the first run's, a tool turn with a note, a picture | sealed in [`Chat::old`]'s own session | this module's run loop |
//! | two more runs, one with a tool turn | an archive in the other module's folder | the converter, from what `old` serves |
//! | the sample's eleven | another archive there | the store's example |
//! | two runs, one with a tool turn and a note | [`Side::key`]'s session, which goes on | this module's run loop |
//!
//! `old` goes on holding the messages that the first archive took over, so each of them can be
//! read from the session they never left and compared.

use std::path::Path;
use std::sync::Arc;

use broca_core::compaction_v2::protocol::part;
use broca_neutral::{NeutralMessage, Options, ResultPlace, Results, Signatures, Unstored};
use broca_protocol::content::{Message, Role};
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::head::{EarlierPart, SessionBeginning, SessionStart, SessionTriple};
use broca_session_store::idindex::IdKind;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::placement::entry_facts;
use broca_session_store::record::{Input, Placement, Record, RunEnd};
use broca_session_store::session::{NewInputMedia, PartRef, SealedPart, Session};
use sha2::{Digest as _, Sha256};

use super::super::tag_map_tests::{closed, later_run, note_a_tool, seal_before, writer, OWNER};
use super::super::*;
use super::sample::source::{self, Import, Row};

/// The picture in the first part.
pub const PHOTO: &[u8] = b"a picture nobody can open";
/// A picture that was already gone when its message was stored: the message holds only the reference.
pub const GONE: &[u8] = b"a picture that somebody deleted";

pub struct Chat {
    pub side: Side,
    /// The session that holds the first part, and the messages the second part took over.
    pub old: BindIdentity,
    pub parts: Vec<EarlierPart>,
}

impl Chat {
    /// The last number of each part.
    pub fn borders(&self) -> Vec<u64> {
        let through = |part: &EarlierPart| part.part.through.ordinal;
        self.parts.iter().map(through).collect()
    }

    /// The numbers of the messages in part `at`.
    pub fn held(&self, at: usize) -> std::ops::RangeInclusive<u64> {
        let part = &self.parts[at].part;
        part.first..=part.through.ordinal
    }

    pub fn first(&self) -> u64 {
        self.borders().last().unwrap() + 1
    }

    pub fn store(&self) -> Arc<crate::store_open::StoreRuntime> {
        self.side.registry.store_runtime().unwrap()
    }

    /// The folder of the other module's archives.
    pub fn archives(&self) -> std::path::PathBuf {
        self.side.dir.join("closed-history")
    }
}

pub fn deployment() -> DeploymentKey {
    DeploymentKey::new(1, &[7; 32])
}

pub fn triple(key: &BindIdentity) -> SessionTriple {
    SessionTriple {
        project_root: key.project_root.display().to_string(),
        harness: key.harness.clone(),
        session: key.session.clone(),
    }
}

/// The chat, its last session holding two finished runs. `more` steps are scripted after those.
pub async fn chat(more: Vec<Vec<NormalizedEvent>>) -> Chat {
    chat_with(more, false).await
}

/// [`chat`], whose steps each wait for the side's gate when `gated`.
pub async fn chat_with(more: Vec<Vec<NormalizedEvent>>, gated: bool) -> Chat {
    let mut steps = vec![
        text_step("a1", "Done."),
        tool_step("a2"),
        text_step("a3", "It says file contents."),
        text_step("a4", "Third."),
        tool_step("a5"),
        text_step("a6", "It still says file contents."),
        text_step("b1", "Done."),
        tool_step("b2"),
        text_step("b3", "It says $$tc(5)."),
    ];
    steps.extend(more);
    let mut side = side(steps, gated, true).await;
    note_a_tool(&side, ["r1", "q1", "r2"]).await;
    add_a_picture(&side).await;
    later_run(&side, "r3", "third").await;
    later_run(&side, "r4", "read a again").await;

    let kept = seal_before(&side, "r3", "third").await;
    let session = writer(&side).await;
    let own = EarlierPart {
        store: crate::chat_parts::OWN_STORE.into(),
        part: session.sealed_part().await.unwrap().expect("a sealed part"),
    };
    assert_eq!(own.part.through.ordinal + 1, kept);
    session.close().await.unwrap();

    let archives = side.dir.join("closed-history");
    let moved = moved_rows(&side, kept).await;
    let moved = archive(&archives, "moved", &own.part, vec![moved]).await;
    let sample = shifted_sample(&moved.part);
    let sample = archive(&archives, "sample", &moved.part, sample).await;

    let old = side.key.clone();
    let parts = vec![own, moved, sample];
    side.key = continuing(&side, &parts, "s2").await;
    note_a_tool(&side, ["s1", "sq", "s2"]).await;
    closed(&side).await;
    Chat { side, old, parts }
}

/// Creates an empty session `name` that goes on after `parts`.
pub async fn continuing(side: &Side, parts: &[EarlierPart], name: &str) -> BindIdentity {
    continuing_locked(side, parts, name, &deployment()).await
}

/// [`continuing`] in a store whose sessions `deployment`'s key locks.
pub async fn continuing_locked(
    side: &Side,
    parts: &[EarlierPart],
    name: &str,
    deployment: &DeploymentKey,
) -> BindIdentity {
    let key = BindIdentity::new(&side.key.project_root, &side.key.harness, name);
    let address = SessionAddr(broca_core::session_addr(&key));
    let staging = LocalBackend::new(side.dir.join("staging"));
    let empty = Session::create(staging, address, triple(&key), deployment, false);
    let through = &parts.last().unwrap().part.through;
    let beginning = SessionBeginning {
        start: SessionStart {
            first_ordinal: through.ordinal + 1,
            tag_before: through.tag_checkpoint,
        },
        earlier: parts.to_vec(),
    };
    broca_records::floor::raise_floor(
        &side.dir.join(broca_records::floor::FEATURE_FLOOR_FILENAME),
        &[broca_records::floor::SEALED_IMPORT_FEATURE],
    )
    .unwrap();
    let root = side.dir.join(broca_records::SESSION_STORAGE_DIR);
    let backend = LocalBackend::for_state_root(root, &side.dir);
    let session = empty.await.unwrap();
    let session = session.stage_replacement(backend, 7, Some(beginning)).await;
    session.unwrap().close().await.unwrap();
    key
}

/// [`continuing`], with a run of the chat's owner that was stopped before it had a message. The
/// session has a plan and a compaction provider then, as one that a move created has, and still
/// no message.
pub async fn started(chat: &mut Chat, parts: &[EarlierPart], name: &str) -> BindIdentity {
    let start = first_start(chat).await;
    started_as(chat, parts, name, start).await
}

/// [`started`], with a run that began as `start`.
pub async fn started_as(
    chat: &mut Chat,
    parts: &[EarlierPart],
    name: &str,
    mut start: Box<broca_session_store::record::RunStart>,
) -> BindIdentity {
    start.run_id = format!("{name}-run");
    start.submission_id = None;
    start.send_id = None;
    start.request_identity_digest = None;
    let end = Record::RunEnd(RunEnd {
        run_id: start.run_id.clone(),
        reason: broca_protocol::RunFinishReason::Cancelled,
        usage: None,
        ts_ms: None,
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    });
    let key = continuing(&chat.side, parts, name).await;
    let before = std::mem::replace(&mut chat.side.key, key);
    let mut session = writer(&chat.side).await;
    let records = [Record::RunStart(start), end];
    session.append(&records, true).await.unwrap();
    session.close().await.unwrap();
    std::mem::replace(&mut chat.side.key, before)
}

/// Adds a message with a picture to the session of `side`'s key, as a run of its own that was
/// stopped before its first step.
async fn add_a_picture(side: &Side) {
    closed(side).await;
    let mut session = writer(side).await;
    let last = session.conversation.placed;
    let entries = session.compaction_entries(last, 1).await.unwrap();
    let facts = entries[0].state.facts.clone().unwrap();
    let texts = entries[0].message.content.len() as u64;
    let mut start = start_of_first_run(&session).await;
    start.run_id = "photo".into();
    start.submission_id = None;
    start.send_id = None;
    start.request_identity_digest = None;
    let picture = |bytes: &[u8]| {
        let reference = json!({
            "kind": "image", "mime": "image/png", "byte_size": bytes.len(), "width": 8, "height": 8,
            "sha256": super::sample::manifest::to_hex(&Sha256::digest(bytes)),
        });
        ContentBlock::Media(serde_json::from_value(reference).unwrap())
    };
    let content = vec![
        ContentBlock::Text {
            text: "Look at this.".into(),
        },
        picture(PHOTO),
        picture(GONE),
    ];
    let input = Record::Input(Input {
        run_id: "photo".into(),
        placement: Placement::RunInput,
        message: Arc::new(Message::new(Role::User, content)),
        written_at_ms: facts.written_at_ms,
        submission_id: None,
        notice: None,
        tags_v1: None,
        receipt_seq: None,
        pruned: Vec::new(),
        media: Vec::new(),
    });
    // The id a message's own facts give it names the seq of those facts.
    let seq = session.next_seq() + 2;
    let mid = facts.mid.rsplit_once('.').unwrap().0;
    let mut placed = entry_facts(
        &input,
        last + 1,
        format!("{mid}.{seq}"),
        facts.written_at_ms,
        facts.tag_base + texts,
        true,
    );
    placed.run_id = Some("photo".into());
    placed.runner_tag_base = facts.runner_tag_base.map(|base| base + texts);
    let medium = NewInputMedia {
        record: 1,
        message: 0,
        block: 1,
        part: None,
        bytes: PHOTO.to_vec(),
    };
    let end = Record::RunEnd(RunEnd {
        run_id: "photo".into(),
        reason: broca_protocol::RunFinishReason::Cancelled,
        usage: None,
        ts_ms: None,
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    });
    let records = [
        Record::RunStart(start),
        input,
        Record::EntryFacts(Arc::new(placed)),
        end,
    ];
    let appended = session.append_input_media(&records, vec![medium], true);
    appended.await.unwrap();
    session.close().await.unwrap();
}

/// The start of a session's run `r1`.
pub async fn start_of_first_run(
    session: &Session<LocalBackend>,
) -> Box<broca_session_store::record::RunStart> {
    let start = session.find_id(IdKind::RunId, "r1").await.unwrap();
    let start = start.into_iter().find_map(|(_, record)| match record {
        Record::RunStart(start) => Some(start),
        _ => None,
    });
    start.unwrap()
}

/// The start of the first run of [`Chat::old`], which its owner sent.
pub async fn first_start(chat: &Chat) -> Box<broca_session_store::record::RunStart> {
    let root = chat.side.dir.join(broca_records::SESSION_STORAGE_DIR);
    let backend = LocalBackend::for_state_root(root, &chat.side.dir);
    let address = SessionAddr(broca_core::session_addr(&chat.old));
    let view = Session::view(backend, address, &triple(&chat.old), &deployment()).await;
    start_of_first_run(&view.unwrap()).await
}

/// One message as `session.read` serves it from the session `key`, with everything it can serve
/// beside it.
pub async fn read_one(side: &Side, key: &BindIdentity, ordinal: u64) -> Value {
    let mut request = crate::serve::SessionReadRequest::new(key.clone(), Some(ordinal), Some(1));
    request.include_display_facts = true;
    request.include_rich_ui = true;
    request.include_reply_method = true;
    request.include_sealed = true;
    let page = crate::serve::ServeHandler::read(&side.registry, request).await;
    let page = serde_json::to_value(page.unwrap()).unwrap();
    assert_eq!(page["messages"].as_array().unwrap().len(), 1, "{ordinal}");
    page["messages"][0].clone()
}

/// The part of the session `key` that ends at message `ordinal`, before all it sealed.
pub async fn part_through(side: &Side, whole: &PartRef, ordinal: u64) -> PartRef {
    let root = side.dir.join(broca_records::SESSION_STORAGE_DIR);
    let backend = || LocalBackend::for_state_root(&root, &side.dir);
    let opened = SealedPart::open(backend(), &deployment(), whole).await;
    let opened = opened.unwrap();
    let facts = |entry: Option<broca_session_store::session::StoredEntry>| {
        entry.unwrap().state.facts.unwrap()
    };
    let last = facts(opened.entry(ordinal).await.unwrap());
    let next = facts(opened.entry(ordinal + 1).await.unwrap());
    let mut part = whole.clone();
    part.through.ordinal = ordinal;
    part.through.mid = last.mid.clone();
    part.through.tag_checkpoint = next.tag_base;
    // Which record stands for the message's state is the store's to say.
    for seq in 1..1_000 {
        part.position = format!("s1.{seq}");
        if SealedPart::open(backend(), &deployment(), &part)
            .await
            .is_ok()
        {
            return part;
        }
    }
    panic!("no state of the part ends at message {ordinal}");
}

/// The messages of `side`'s session from `first` on, as the other module's archive holds them
/// after the chat moved there: what this module serves of each, through the converter.
async fn moved_rows(side: &Side, first: u64) -> Import {
    moved_rows_of(side, first, 1_000).await
}

/// [`moved_rows`] of `count` messages.
pub async fn moved_rows_of(side: &Side, first: u64, count: usize) -> Import {
    let select = json!({"by": "after", "after_ordinal": first - 1, "limit": count});
    let params = json!({"select": select, "detail": "full"});
    let page = side
        .compaction(Some("ck-mc"), "session.entries", params)
        .await;
    let page: ReadPage = serde_json::from_value(page.unwrap()).unwrap();
    let session = writer(side).await;
    let stored = session.compaction_entries(first, count).await.unwrap();
    let mut messages = Vec::new();
    for (mut entry, stored) in page.entries.into_iter().zip(&stored) {
        assert_eq!(entry.ordinal, stored.ordinal);
        let mut facts = read_one(side, &side.key, entry.ordinal).await;
        let facts = facts.as_object_mut().unwrap();
        for own in ["ordinal", "mid", "message", "role", "part_keys"] {
            facts.remove(own);
        }
        name_carrier(facts);
        entry.mid = moved_mid(entry.ordinal);
        // An archive keeps when a reply was finished beside the message, not in its entry.
        entry.completed_at = None;
        // A message that went out with a tool result keeps only its sender and text in an archive.
        for held in &mut entry.parts {
            if let part::PartBody::Tool(tool) = &mut held.body {
                let kept = |ride: &part::Delivered| {
                    part::Delivered::new(&ride.sender, ride.text.clone().unwrap())
                };
                let rides = tool.delivered().into_iter().flatten().map(kept).collect();
                *tool = tool.clone().with_delivered(rides);
            }
        }
        let results = stored.message.content.iter().enumerate();
        let results: Vec<ResultPlace> = results
            .filter_map(|(index, block)| match block {
                ContentBlock::ToolResult(result) => Some(ResultPlace {
                    call: entry.ordinal - 1,
                    call_id: result.tool_call_id.0.clone(),
                    index,
                }),
                _ => None,
            })
            .collect();
        if !results.is_empty() {
            // The converter takes a message that only holds tool results as a user message.
            entry.role = broca_core::compaction_v2::protocol::read::Role::User;
        }
        messages.push(NeutralMessage {
            tag_base: stored.state.facts.as_ref().map(|facts| facts.tag_base),
            facts: facts.clone(),
            results,
            results_inline: false,
            result_forms: Vec::new(),
            left_out: Default::default(),
            media: Vec::new(),
            signatures: Vec::new(),
            listed: true,
            entry,
        });
    }
    let first_base = messages[0].tag_base.unwrap();
    let options = Options {
        first,
        tag_before: first_base,
        results: Results::Inline,
        signatures: Signatures::Drop,
        unstored: Unstored::Refuse,
    };
    let converted = broca_neutral::convert(messages, options).unwrap();
    let rows = converted.rows.into_iter().map(|row| Row {
        message: Message::clone(&row.message),
        media: Vec::new(),
        facts: broca_session_store::record::EntryFacts::clone(&row.facts),
        turn: row.turn.as_deref().cloned(),
    });
    Import {
        name: "moved",
        rows: rows.collect(),
    }
}

/// The id of message `ordinal` in the second part. An archive takes no id of the form that this
/// module gives.
pub fn moved_mid(ordinal: u64) -> String {
    format!("moved/{ordinal}")
}

/// Names this module as the runner that made the calls of a message's facts. Its own rows don't
/// say it; in another module's they have to.
pub fn name_carrier(facts: &mut serde_json::Map<String, Value>) {
    for member in ["tool_calls", "tool_times", "notices"] {
        for item in facts
            .get_mut(member)
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            if item.get("call_key").is_some() && item.get("call_carrier").is_none() {
                item["call_carrier"] = json!("broca");
            }
        }
    }
}

/// Imports of `rows` one-line messages from message `first` on, `size` in each.
pub fn plain(first: u64, tag_before: u64, rows: u64, size: u64) -> Vec<Import> {
    let row = |at: u64| {
        let content = vec![ContentBlock::Text {
            text: format!("line {at}").into(),
        }];
        let message = Message::new(Role::User, content);
        // The record only says that the message isn't the store's own.
        let imported = Record::Input(Input {
            run_id: String::new(),
            placement: Placement::Imported,
            message: Arc::new(message.clone()),
            written_at_ms: None,
            submission_id: None,
            notice: None,
            tags_v1: None,
            receipt_seq: None,
            pruned: Vec::new(),
            media: Vec::new(),
        });
        let (ordinal, tag_base) = (first + at, tag_before + at);
        let mid = format!("plain/{ordinal}");
        Row {
            message,
            media: Vec::new(),
            facts: entry_facts(&imported, ordinal, mid, Some(1_000 + at), tag_base, false),
            turn: None,
        }
    };
    let import = |from: u64| Import {
        name: Box::leak(format!("plain-{from}").into_boxed_str()),
        rows: (from..rows.min(from + size)).map(row).collect(),
    };
    (0..rows).step_by(size as usize).map(import).collect()
}

/// The sample's rows, numbered on after `before`.
pub fn shifted_sample(before: &PartRef) -> Vec<Import> {
    shifted(source::archives().unwrap().remove(0), before)
}

/// The rows of `sample`, numbered on after `before`.
pub fn shifted(sample: source::Archive, before: &PartRef) -> Vec<Import> {
    let ordinals = before.through.ordinal + 1;
    let tags = before.through.tag_checkpoint;
    let tag = |number: u64| number - source::TAG_BEFORE + tags;
    let mut imports = sample.imports;
    for row in imports.iter_mut().flat_map(|import| &mut import.rows) {
        let ordinal = row.facts.ordinal - source::FIRST + ordinals;
        row.facts.ordinal = ordinal;
        row.facts.tag_base = tag(row.facts.tag_base);
        row.facts.runner_tag_base = row.facts.runner_tag_base.map(tag);
        if let Some(turn) = &mut row.turn {
            turn.ordinal = ordinal;
        }
        let Some(stored) = &row.facts.imported_display else {
            continue;
        };
        let mut display = stored.parse();
        let numbers = display
            .get_mut("part_numbers")
            .and_then(Value::as_array_mut);
        for number in numbers.into_iter().flatten() {
            if let Some(at) = number.as_u64() {
                *number = json!(tag(at));
            }
        }
        row.facts.imported_display =
            Some(Box::new(broca_protocol::json::Json::from_value(&display)));
    }
    imports
}

/// Writes `imports` as a sealed archive `name` under `root`, which goes on after `before`.
pub async fn archive(
    root: &Path,
    name: &str,
    before: &PartRef,
    imports: Vec<Import>,
) -> EarlierPart {
    let start = (before.through.ordinal + 1, before.through.tag_checkpoint);
    archive_locked(root, name, start, imports, &deployment()).await
}

/// [`archive`] of a chat's messages from `first` on, under `deployment`'s key.
pub async fn archive_locked(
    root: &Path,
    name: &str,
    (first, tag_before): (u64, u64),
    imports: Vec<Import>,
    deployment: &DeploymentKey,
) -> EarlierPart {
    let triple = SessionTriple {
        project_root: "/another/runner".into(),
        harness: "pi".into(),
        session: name.into(),
    };
    let key = BindIdentity::new(&triple.project_root, &triple.harness, name);
    let mut session = Session::create_at_ordinal(
        LocalBackend::new(root),
        SessionAddr(broca_core::session_addr(&key)),
        triple,
        deployment,
        false,
        first,
        tag_before,
    )
    .await
    .unwrap();
    let mut ids = Vec::new();
    for (at, import) in imports.iter().enumerate() {
        let named = |row: &Row| (row.facts.mid.clone(), row.facts.ordinal);
        ids.extend(import.rows.iter().map(named));
        let (records, media) = import.records();
        let receipt = import.receipt();
        let imported = session.append_import(&records, media, ids.clone(), &receipt);
        imported.await.unwrap();
        session.seal_import_end(1 + at as u64).await.unwrap();
    }
    let part = session.sealed_part().await.unwrap().unwrap();
    session.close().await.unwrap();
    EarlierPart {
        store: "thalamus-harness".into(),
        part,
    }
}

pub fn owner() -> broca_protocol::BindPrincipal {
    broca_protocol::BindPrincipal::Reserved {
        module_id: OWNER.into(),
    }
}
