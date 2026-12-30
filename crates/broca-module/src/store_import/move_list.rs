//! Seals the destination's entry numbers against the old runner's source map, in the JSON
//! that Magic Context reads. The ordinary import reply keeps its own legacy shape.

use std::{
    collections::{HashMap, HashSet},
    path::Path,
};

use broca_core::compaction_v2::{
    metadata::{numbered_parts_of, NumberingKind},
    protocol::{part::Seal, rules::ProviderRules},
};
use broca_protocol::{content::ContentBlock, BindIdentity};
use broca_session_store::{
    fold::conversation::Conversation,
    record::SealedMove,
    session::{is_broca_id_form, StoredEntry},
};
use broca_wire::head_import::{ImportNewest, MoveSourceMapFile, SealMoveList};
use ck_session_import::head::omp;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{read_whole, ImportRefusal, ImportRoots, ReadFile, Seed};

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SourceMap {
    source: SourceSession,
    rows: Vec<SourceRow>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceSession {
    harness: String,
    session: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceRow {
    id: Option<String>,
    source_mid: String,
    source_entry: u64,
    merged_into: Option<String>,
    #[serde(
        default,
        deserialize_with = "broca_protocol::reply_method::deserialize_optional"
    )]
    reply_method: Option<broca_protocol::reply_method::ReplyMethod>,
    #[serde(
        default,
        deserialize_with = "broca_protocol::turn_end_stamp::deserialize_optional"
    )]
    turn_end_word: Option<broca_protocol::turn_end_stamp::TurnEndStamp>,
    // Only the Oh My Pi reader can supply these journal facts, never a caller's source map.
    #[serde(skip_deserializing)]
    source_parts: Option<Vec<u32>>,
    #[serde(skip_deserializing)]
    source_text_ordinals: Option<Vec<Option<u32>>>,
    #[serde(skip_deserializing)]
    pi: Option<PiEntry>,
}

fn bad_source_map(message: impl Into<String>) -> ImportRefusal {
    ImportRefusal::new("import_source_map_invalid", message)
}

pub(super) fn read_source_map(
    file: &MoveSourceMapFile,
    roots: &ImportRoots,
    export: &[serde_json::Value],
) -> Result<(ReadFile, SourceMap), ImportRefusal> {
    let path = roots.admit(Path::new(&file.path))?;
    let (bytes, read) = read_whole(&path)
        .map_err(|error| bad_source_map(format!("the source map could not be read: {error}")))?;
    if !format!("{:x}", Sha256::digest(&bytes)).eq_ignore_ascii_case(&file.sha256) {
        return Err(ImportRefusal::new(
            "import_digest_mismatch",
            "the source map's SHA-256 is not the one the import names",
        ));
    }
    let map: SourceMap = serde_json::from_slice(&bytes)
        .map_err(|error| bad_source_map(format!("the source map is not valid JSON: {error}")))?;
    if map.source.harness.is_empty() || map.source.session.is_empty() {
        return Err(bad_source_map(
            "the source map must name the old harness and session",
        ));
    }
    let mut previous = 0;
    let mut source_ids = HashSet::with_capacity(map.rows.len());
    let mut exported = export.iter();
    let mut seen = HashSet::new();
    for (index, row) in map.rows.iter().enumerate() {
        match (&row.id, &row.merged_into) {
            (Some(id), None)
                if exported.next().and_then(|row| row["id"].as_str()) == Some(id.as_str())
                    && seen.insert(id.as_str()) => {}
            (None, Some(id)) if seen.contains(id.as_str()) => {}
            _ => return Err(bad_source_map(format!("source map row {} must match the next export id or merge into an earlier export id", index + 1))),
        }
        if row.source_entry <= previous || row.source_entry > i64::MAX as u64 {
            return Err(bad_source_map(
                "source map entry numbers must be positive and rise in export order",
            ));
        }
        if row.source_mid.is_empty() || !source_ids.insert(&row.source_mid) {
            return Err(bad_source_map(
                "source map message ids must be nonempty and unique",
            ));
        }
        previous = row.source_entry;
    }
    if exported.next().is_some() {
        return Err(bad_source_map(
            "the source map does not name every exported message",
        ));
    }
    Ok((read, map))
}

#[derive(Clone, Copy, Default)]
pub(super) struct ReplyStamp<'a> {
    pub method: Option<&'static str>,
    pub word: Option<&'a str>,
}

impl SourceMap {
    pub(super) fn reply_stamps(&self) -> HashMap<&str, ReplyStamp<'_>> {
        self.rows
            .iter()
            .filter_map(|row| {
                // A folded row has no export id. Its stamp cannot describe the reply
                // it merged into or the tool-result entry the importer creates.
                let id = row.id.as_deref()?;
                let method = row
                    .reply_method
                    .and_then(broca_protocol::reply_method::name);
                let word = row
                    .turn_end_word
                    .as_ref()
                    .map(broca_protocol::turn_end_stamp::stored);
                (method.is_some() || word.is_some()).then_some((id, ReplyStamp { method, word }))
            })
            .collect()
    }

    pub(super) fn with_omp_source_facts(
        mut self,
        mut parts: HashMap<String, Vec<u32>>,
        mut text_ordinals: HashMap<String, Vec<Option<u32>>>,
        mut pi: HashMap<String, omp::EntryFacts>,
    ) -> Self {
        for row in &mut self.rows {
            row.source_parts = parts.remove(&row.source_mid);
            row.source_text_ordinals = text_ordinals.remove(&row.source_mid);
            row.pi = pi.remove(&row.source_mid).map(PiEntry::from);
        }
        self
    }

    pub(super) fn check_merge_targets(
        &self,
        history: &ck_session_import::head::HeadHistory,
    ) -> Result<(), ImportRefusal> {
        let placed: HashSet<_> = history
            .rows
            .iter()
            .filter(|row| row.message.is_some())
            .map(|row| row.mid.as_str())
            .collect();
        if self
            .rows
            .iter()
            .filter_map(|row| row.merged_into.as_deref())
            .any(|target| !placed.contains(target))
        {
            return Err(bad_source_map(
                "a merged source row names an exported message with no destination entry",
            ));
        }
        Ok(())
    }
}

/// The part of Setup decided by the first send's model resolution.
pub struct MoveSetup {
    pub runner: String,
    pub context_window: u64,
    pub output_reserve: u64,
    pub rules: ProviderRules,
}

#[derive(Serialize, Deserialize)]
struct MoveRequest {
    session: Destination,
    preset: String,
    model: Model,
    context_window: u64,
    output_reserve: u64,
    rules: ProviderRules,
    newest: ImportNewest,
    now: u64,
    messages: Vec<Row>,
    source_harness: String,
    source_session: String,
    source_runner_entries: bool,
    tag_floor: u64,
}

#[derive(Serialize, Deserialize)]
struct Destination {
    runner: String,
    harness: String,
    session: String,
}

#[derive(Serialize, Deserialize)]
struct Model {
    provider: String,
    model: String,
}

#[derive(Serialize, Deserialize)]
struct Row {
    mid: String,
    entry: Option<u64>,
    source_entry: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    source_mid: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    merged_into: Option<u64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    added: bool,
    /// Oh My Pi source indexes for top-level destination blocks, omitted when those indexes
    /// are already 0, 1, 2, and so on in destination order.
    /// Tool results have nested parts; rendered and summary rows have no direct block mapping.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source_parts: Option<Vec<u32>>,
    /// Original journal type and role for Pi numbering, independent of the destination message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pi: Option<PiEntry>,
    /// The number each numbered part of the destination message took, omitted when it has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    numbers: Option<Vec<PartNumber>>,
    /// Every top-level part of the destination message, in order; absent when the row has no
    /// destination message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    parts: Option<Vec<DestinationPart>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PiEntry {
    #[serde(rename = "type")]
    entry_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    role: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    has_tool_call_id: Option<bool>,
}

impl From<omp::EntryFacts> for PiEntry {
    fn from(entry: omp::EntryFacts) -> Self {
        Self {
            entry_type: entry.entry_type,
            role: entry.role,
            has_tool_call_id: entry.has_tool_call_id,
        }
    }
}

/// A numbered part: its position in the destination message's content and its number.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct PartNumber {
    part: u64,
    number: u64,
}

/// One top-level part of a destination message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct DestinationPart {
    /// The id `session.entries` serves for the part, which a view's `Drop` or `Replace` names.
    /// Parts `session.entries` never serves (empty text and tool results) carry their position
    /// in the content instead; no view can name them.
    part: String,
    /// `text`, `tool_call`, `reasoning`, `file`, `tool_result`, or the block's own type name.
    kind: String,
    /// A tool call's stored call id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    call_id: Option<String>,
    /// Reasoning that keeps a provider signature.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    signed: bool,
    /// Text with no characters, which takes no number.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    empty: bool,
    /// The part id a view can edit. Absent where `part` is only a position.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    edit_id: Option<String>,
    /// The digest `session.entries` reports for the editable part.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    digest: Option<String>,
    /// The source text block's ordinal in an Oh My Pi user or assistant message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    text_ordinal: Option<u32>,
}

/// Builds the request once, using the entry ids, ordinals and digest of the staged import. The
/// stored metadata identifies the bytes without having to reconstruct them when a caller retries.
/// `appends_in_conversation` and `first_ordinal` are the destination's, as it folds its rows.
pub(crate) fn seal(
    destination: &BindIdentity,
    requested: &SealMoveList,
    (source, setup): (&SourceMap, MoveSetup),
    seed: &Seed,
    now: u64,
    tag_floor: u64,
    (appends_in_conversation, first_ordinal): (bool, u64),
) -> Result<(SealedMove, Vec<u8>), ImportRefusal> {
    let (newest, messages) = {
        // Match the destination's fold: delivered text can be kept separately or joined into
        // the tool result, which changes the tool part's digest.
        let conversation = super::fold_seed(&seed.records, appends_in_conversation, first_ordinal)?;
        let newest = super::newest_of_seed(&conversation)?;
        let messages = rows(source, seed, &conversation, &newest)?;
        (newest, messages)
    };
    let messages_count = messages.len() as u64;
    let request = MoveRequest {
        session: Destination {
            runner: setup.runner,
            harness: destination.harness.clone(),
            session: destination.session.clone(),
        },
        preset: requested.preset.clone(),
        model: Model {
            provider: requested.model.provider.clone(),
            model: requested.model.model.clone(),
        },
        context_window: setup.context_window,
        output_reserve: setup.output_reserve,
        rules: setup.rules,
        newest,
        now,
        messages,
        source_harness: source.source.harness.clone(),
        source_session: source.source.session.clone(),
        source_runner_entries: true,
        tag_floor,
    };
    let bytes = serde_json::to_vec(&request).map_err(|error| {
        ImportRefusal::new(
            "import_write_failed",
            format!("could not encode the sealed move list: {error}"),
        )
    })?;
    let meta = SealedMove {
        reader: requested.reader.clone(),
        preset: requested.preset.clone(),
        provider: requested.model.provider.clone(),
        model: requested.model.model.clone(),
        variant: requested.model.variant.clone(),
        id: broca_session_store::codec::hex(&broca_session_store::keys::random_id().0),
        messages: messages_count,
        bytes: bytes.len() as u64,
        sha256: format!("{:x}", Sha256::digest(&bytes)),
    };
    Ok((meta, bytes))
}

fn rows(
    source: &SourceMap,
    seed: &Seed,
    conversation: &Conversation,
    newest: &ImportNewest,
) -> Result<Vec<Row>, ImportRefusal> {
    let placed: HashMap<_, _> = seed
        .receipt
        .moves
        .iter()
        .filter_map(|row| {
            row.ordinal
                .filter(|_| !is_broca_id_form(&row.mid))
                .map(|entry| (row.mid.as_str(), entry))
        })
        .collect();
    let mut moves = seed.receipt.moves.iter().peekable();
    let mut rows = Vec::with_capacity(source.rows.len());
    let mut text_ordinals = HashMap::new();
    for row in &source.rows {
        let carry = moves.next_if(|next| row.id.as_deref() == Some(next.mid.as_str()));
        let entry = carry.and_then(|row| row.ordinal);
        let source_parts = if let Some(entry) = entry.filter(|_| source.source.harness == "omp") {
            if let Some(ordinals) = row.source_text_ordinals.as_deref() {
                text_ordinals.insert(entry, ordinals);
            }
            row.source_parts.clone()
        } else {
            None
        };
        rows.push(Row {
            mid: carry
                .filter(|row| row.ordinal.is_some())
                .map_or_else(|| row.source_mid.clone(), |row| row.mid.clone()),
            entry,
            source_entry: Some(row.source_entry),
            source_mid: Some(row.source_mid.clone()),
            merged_into: row
                .merged_into
                .as_deref()
                .map(|target| {
                    placed.get(target).copied().ok_or_else(|| {
                        bad_source_map("a merged source row has no numbered destination")
                    })
                })
                .transpose()?,
            added: false,
            source_parts,
            pi: row.pi.clone(),
            numbers: None,
            parts: None,
        });
        if carry.is_some() {
            while let Some(added) = moves.next_if(|next| is_broca_id_form(&next.mid)) {
                rows.push(Row {
                    mid: added.mid.clone(),
                    entry: added.ordinal,
                    source_entry: None,
                    source_mid: None,
                    merged_into: None,
                    added: true,
                    source_parts: None,
                    pi: None,
                    numbers: None,
                    parts: None,
                });
            }
        }
    }
    let entries = rows
        .iter()
        .filter_map(|row| row.entry.map(|entry| (entry, &row.mid)));
    let mut last = None;
    for (index, (entry, mid)) in entries.enumerate() {
        if entry != conversation.first_ordinal() + index as u64 {
            return Err(bad_source_map(
                "the source map does not follow the destination entries in order",
            ));
        }
        last = Some((entry, mid));
    }
    if moves.next().is_some() || last != Some((newest.ordinal, &newest.mid)) {
        return Err(bad_source_map(
            "the source map does not account for every imported entry",
        ));
    }
    for row in &mut rows {
        let Some(entry) = row.entry else { continue };
        let stored = super::seed_entry(conversation, entry)?.ok_or_else(|| {
            ImportRefusal::new(
                "import_source_unmapped",
                format!("the import seed holds no message for entry {entry}"),
            )
        })?;
        let (numbers, parts) = destination(
            &stored,
            text_ordinals.get(&entry).copied().unwrap_or_default(),
        )?;
        row.numbers = (!numbers.is_empty()).then_some(numbers);
        row.parts = Some(parts);
    }
    Ok(rows)
}

/// A destination message's numbered parts and its whole top-level content, as a sealed row
/// carries them.
///
/// A part is numbered by the rule `session.entries` numbers it by (`NumberingKind` and
/// `numbered_parts_of`): the entry's `tag_base` plus the part's rank among the message's
/// numbered parts. Project the stored entry so tool calls include their results and delivered
/// text, just as on `session.entries`. Parts the projection omits still carry their position.
fn destination(
    stored: &StoredEntry,
    source_text_ordinals: &[Option<u32>],
) -> Result<(Vec<PartNumber>, Vec<DestinationPart>), ImportRefusal> {
    let mut number = stored
        .state
        .facts
        .as_ref()
        .ok_or_else(|| {
            ImportRefusal::new(
                "import_source_unmapped",
                format!("the import seed's entry {} has no facts", stored.ordinal),
            )
        })?
        .tag_base;
    let projected = broca_session_loop::entries::project(stored).map_err(|error| {
        ImportRefusal::new(
            "import_source_unmapped",
            format!("the import seed's entry could not be projected: {error}"),
        )
    })?;
    // The projection names each part by its block's position, so the position finds it again.
    let served: HashMap<usize, _> = projected
        .parts
        .iter()
        .filter_map(|part| Some((part.id.parse::<usize>().ok()?, part)))
        .collect();
    let message = &stored.message;
    let mut numbers = Vec::new();
    let mut parts = Vec::with_capacity(message.content.len());
    for (index, block) in message.content.iter().enumerate() {
        if numbered_parts_of(message.role, [NumberingKind::of(block)]) == 1 {
            number += 1;
            numbers.push(PartNumber {
                part: index as u64,
                number,
            });
        }
        let served = served.get(&index);
        let (kind, call_id, empty) = match block {
            ContentBlock::Text { text } | ContentBlock::TextWithState { text, .. } => {
                ("text", None, text.is_empty())
            }
            ContentBlock::ToolCall(call) => ("tool_call", Some(call.tool_call_id.0.clone()), false),
            ContentBlock::Reasoning { .. } | ContentBlock::RedactedReasoning { .. } => {
                ("reasoning", None, false)
            }
            ContentBlock::Media(_) => ("file", None, false),
            ContentBlock::ToolResult(_) => ("tool_result", None, false),
            ContentBlock::ProviderFallback { .. } => ("provider_fallback", None, false),
            ContentBlock::ProviderItem { .. } => ("provider_item", None, false),
        };
        parts.push(DestinationPart {
            part: served.map_or_else(|| index.to_string(), |part| part.id.clone()),
            kind: kind.into(),
            call_id,
            signed: kind == "reasoning"
                && served.is_some_and(|part| matches!(part.seal, Seal::Signed)),
            empty,
            edit_id: served.map(|part| part.id.clone()),
            digest: served.map(|part| part.digest.to_string()),
            text_ordinal: source_text_ordinals
                .get(index)
                .copied()
                .flatten()
                .filter(|_| kind == "text"),
        });
    }
    Ok((numbers, parts))
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_protocol::content::Message;

    #[test]
    fn move_request_decodes_thalamus_recording() {
        let bytes = include_bytes!("move_list/thalamus-move-list-1203.json");
        let recording: serde_json::Value = serde_json::from_slice(bytes).unwrap();
        let request: MoveRequest = serde_json::from_slice(bytes).unwrap();
        assert_eq!(
            format!(
                "{:x}",
                Sha256::digest(serde_json::to_vec(&request).unwrap())
            ),
            "3df9afb6b60d3dedd49598f484c7b0c03f81ae457f187d2f8176b2a2d123f828"
        );
        assert_eq!(request.session.runner, "thalamus-harness");
        assert!(request.source_runner_entries);
        assert_eq!(request.messages.len(), 22);
        assert_eq!(request.messages.iter().filter(|row| row.added).count(), 2);
        assert_eq!(
            request
                .messages
                .iter()
                .filter(|row| row.merged_into.is_some())
                .count(),
            2
        );
        assert!(recording["messages"]
            .as_array()
            .unwrap()
            .iter()
            .all(|row| row.get("source_entry").is_some()));
        let through = request.messages.last().unwrap();
        assert_eq!(through.entry, Some(request.newest.ordinal));
        assert_eq!(through.mid, request.newest.mid);
    }

    fn head_message(
        mid: Option<&str>,
        role: broca_protocol::content::Role,
        content: Vec<ContentBlock>,
    ) -> ck_session_import::head::HeadMessage {
        ck_session_import::head::HeadMessage {
            mid: mid.map(str::to_owned),
            message: Message::new(role, content),
            written_at_ms: mid.map(|_| 1_000),
            created_at_ms: mid.map(|_| 1_000),
            usage: None,
            media: Vec::new(),
            calls: Vec::new(),
            send: None,
            rides: Vec::new(),
        }
    }

    fn text(text: &str) -> ContentBlock {
        ContentBlock::Text { text: text.into() }
    }

    /// Seeds a history whose messages hold every kind of top-level block, and seals its rows
    /// against a source map naming each source message.
    fn sealed_rows() -> (Seed, Vec<Row>) {
        use broca_protocol::content::{EncryptedReasoningFormat, Role};
        use ck_session_import::head::{CallIdentity, HeadHistory, SourceRow as HeadRow};
        let call: ContentBlock = serde_json::from_value(serde_json::json!({
            "type": "tool_call", "tool_call_id": "call-1", "tool_name": "read", "input": {}
        }))
        .unwrap();
        let result: ContentBlock = serde_json::from_value(serde_json::json!({
            "type": "tool_result", "tool_call_id": "call-1",
            "output": {"kind": "text", "text": "ok"}, "is_error": false
        }))
        .unwrap();
        let user = head_message(Some("u1"), Role::User, vec![text(""), text("Look.")]);
        let mut assistant = head_message(
            Some("a1"),
            Role::Assistant,
            vec![
                ContentBlock::Reasoning {
                    text: "Check it.".into(),
                    signature: Some("provider-signature".into()),
                },
                text(""),
                text("Reading."),
                call,
                ContentBlock::ProviderFallback {
                    from_model: "source-model".into(),
                    to_model: "target-model".into(),
                    raw: None,
                },
            ],
        );
        assistant.calls = vec![CallIdentity {
            tool_call_id: "call-1".into(),
            source_tool_call_id: "call-1".into(),
            call_key: "a1/call-1".into(),
            carrier: "thalamus-harness".into(),
            schema_pin: None,
            started_at: None,
            finished_at: None,
            unanswered: None,
        }];
        // The tool results are a message broca adds after the assistant row.
        let results = head_message(None, Role::Tool, vec![result]);
        let last = head_message(
            Some("a2"),
            Role::Assistant,
            vec![
                ContentBlock::RedactedReasoning {
                    data: "{}".into(),
                    provider_format: Some(EncryptedReasoningFormat::OpenAiResponses),
                },
                text("Done."),
            ],
        );
        let source_rows = [("u1", 0), ("a1", 1), ("a2", 3)].map(|(mid, message)| HeadRow {
            mid: mid.into(),
            message: Some(message),
            finished_summary: false,
        });
        let history = HeadHistory {
            messages: vec![user, assistant, results, last],
            rows: source_rows.into(),
            dropped_system_messages: 0,
        };
        let params: broca_wire::head_import::FileImportParams =
            serde_json::from_value(serde_json::json!({
                "import_id": "numbers",
                "source": {"harness":"opencode2", "path":"", "session":"s", "sha256":""},
                "origin": {"kind":"import", "source_ref":"numbers"},
                "tag_floor": 40,
            }))
            .unwrap();
        let seed = super::super::seed(
            history,
            &super::super::SeedFacts {
                params: &params,
                principal: &broca_protocol::BindPrincipal::Reserved {
                    module_id: "prefrontal-core".into(),
                },
                scope: None,
                now_ms: 0,
                prefix: "gfeed",
                first_seq: 0,
                first_ordinal: 1,
                tag_before: 0,
            },
        )
        .unwrap();
        let source: SourceMap = serde_json::from_value(serde_json::json!({
            "source": {"harness":"opencode2", "session":"s"},
            "rows": [
                {"id":"u1", "source_mid":"old-u1", "source_entry":1},
                {"id":"a1", "source_mid":"old-a1", "source_entry":2},
                {"id":"a2", "source_mid":"old-a2", "source_entry":3},
            ],
        }))
        .unwrap();
        let conversation = super::super::fold_seed(&seed.records, false, 1).unwrap();
        let newest = super::super::newest_of_seed(&conversation).unwrap();
        let rows = rows(&source, &seed, &conversation, &newest).unwrap();
        (seed, rows)
    }

    #[test]
    fn sealed_rows_name_every_destination_part_and_number_the_numbered_ones() {
        let (_, mut rows) = sealed_rows();
        for part in rows
            .iter_mut()
            .filter_map(|row| row.parts.as_mut())
            .flatten()
        {
            part.edit_id = None;
            part.digest = None;
        }
        let rows: Vec<_> = rows
            .iter()
            .map(|row| serde_json::to_value(row).unwrap())
            .collect();
        let described: Vec<_> = rows
            .iter()
            .map(|row| {
                (
                    row["entry"].clone(),
                    row.get("numbers").cloned(),
                    row["parts"].clone(),
                )
            })
            .collect();
        assert_eq!(
            described,
            [
                (
                    serde_json::json!(1),
                    Some(serde_json::json!([{"part":1, "number":41}])),
                    serde_json::json!([
                        {"part":"0", "kind":"text", "empty":true},
                        {"part":"1", "kind":"text"},
                    ]),
                ),
                (
                    serde_json::json!(2),
                    Some(serde_json::json!([{"part":2, "number":42}, {"part":3, "number":43}])),
                    serde_json::json!([
                        {"part":"0", "kind":"reasoning", "signed":true},
                        {"part":"1", "kind":"text", "empty":true},
                        {"part":"2", "kind":"text"},
                        {"part":"3", "kind":"tool_call", "call_id":"call-1"},
                        {"part":"4", "kind":"provider_fallback"},
                    ]),
                ),
                // The results broca split off carry no numbers.
                (
                    serde_json::json!(3),
                    None,
                    serde_json::json!([{"part":"0", "kind":"tool_result"}]),
                ),
                // Encrypted reasoning isn't signed.
                (
                    serde_json::json!(4),
                    Some(serde_json::json!([{"part":1, "number":44}])),
                    serde_json::json!([
                        {"part":"0", "kind":"reasoning"},
                        {"part":"1", "kind":"text"},
                    ]),
                ),
            ]
        );
        assert_eq!(rows[2]["added"], true);
    }

    /// Folds the seed the way the store folds an import and projects each entry with the
    /// projector `session.entries` serves, so every part id, digest, seal and number on the
    /// sealed rows is the one a compaction provider reads after the import.
    #[test]
    fn sealed_parts_and_numbers_match_what_session_entries_serves() {
        let (seed, rows) = sealed_rows();
        let mut conversation = broca_session_store::fold::conversation::Conversation::new(false);
        for record in seed
            .records
            .iter()
            .filter(|record| record.stream() == broca_session_store::record::Stream::Transcript)
        {
            conversation.apply(record).unwrap();
        }
        let stored =
            broca_session_store::session::window_entries(&conversation, 1, usize::MAX).unwrap();
        assert_eq!(stored.len(), 4);
        let mut checked = 0;
        for entry in &stored {
            let served = broca_session_loop::entries::project(entry).unwrap();
            let row = rows
                .iter()
                .find(|row| row.entry == Some(entry.ordinal))
                .unwrap();
            let parts = row.parts.as_ref().unwrap();
            let numbers = row.numbers.clone().unwrap_or_default();
            for sealed in parts {
                if sealed.empty || sealed.kind == "tool_result" {
                    assert!(sealed.edit_id.is_none() && sealed.digest.is_none());
                }
            }
            for part in &served.parts {
                let sealed = parts
                    .iter()
                    .find(|sealed| sealed.part == part.id)
                    .unwrap_or_else(|| {
                        panic!("entry {} part {} is not on the row", entry.ordinal, part.id)
                    });
                assert_eq!(sealed.edit_id.as_deref(), Some(part.id.as_str()));
                assert_eq!(sealed.digest, Some(part.digest.to_string()));
                assert_eq!(
                    sealed.signed,
                    sealed.kind == "reasoning" && matches!(part.seal, Seal::Signed),
                    "entry {} part {}",
                    entry.ordinal,
                    part.id
                );
                let number = numbers
                    .iter()
                    .find(|number| parts[number.part as usize].part == part.id)
                    .map(|number| number.number);
                assert_eq!(number, part.tag, "entry {} part {}", entry.ordinal, part.id);
                checked += 1;
            }
            assert_eq!(
                numbers.len(),
                served
                    .parts
                    .iter()
                    .filter(|part| part.tag.is_some())
                    .count()
            );
        }
        // Two texts, a reasoning, a call and a fallback, and a last reasoning and text.
        assert_eq!(checked, 7);
    }

    #[test]
    fn a_supplied_source_map_cannot_attest_source_parts() {
        let row = serde_json::json!({"id":"m", "source_mid":"m", "source_entry":1});
        assert!(serde_json::from_value::<SourceRow>(row.clone()).is_ok());
        for supplied in [serde_json::json!([1]), serde_json::Value::Null] {
            let mut row = row.clone();
            row["source_parts"] = supplied;
            let error = serde_json::from_value::<SourceRow>(row).unwrap_err();
            assert!(
                error.to_string().contains("unknown field `source_parts`"),
                "{error}"
            );
        }
    }

    #[test]
    fn a_supplied_source_map_cannot_attest_pi() {
        let map = serde_json::json!({
            "source": {"harness":"omp", "session":"s"},
            "rows": [{"id":"m", "source_mid":"m", "source_entry":1}]
        });
        assert!(serde_json::from_value::<SourceMap>(map.clone()).is_ok());
        for supplied in [
            serde_json::json!({"type":"message", "role":"user"}),
            serde_json::Value::Null,
        ] {
            let mut map = map.clone();
            map["rows"][0]["pi"] = supplied;
            let error = serde_json::from_value::<SourceMap>(map).unwrap_err();
            assert!(error.to_string().contains("unknown field `pi`"), "{error}");
        }
    }
}
