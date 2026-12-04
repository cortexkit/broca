//! Seals the destination's entry numbers against the old runner's source map, in the JSON
//! that Magic Context reads. The ordinary import reply keeps its own legacy shape.

use std::{
    collections::{HashMap, HashSet},
    path::Path,
};

use broca_core::compaction_v2::protocol::rules::ProviderRules;
use broca_protocol::BindIdentity;
use broca_session_store::{record::SealedMove, session::is_broca_id_form};
use broca_wire::head_import::{ImportNewest, MoveSourceMapFile, SealMoveList};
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

impl SourceMap {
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
}

/// Builds the request once, using the entry ids, ordinals and digest of the staged import. The
/// stored metadata identifies the bytes without having to reconstruct them when a caller retries.
pub(crate) fn seal(
    destination: &BindIdentity,
    requested: &SealMoveList,
    source: &SourceMap,
    setup: MoveSetup,
    seed: &Seed,
    now: u64,
    tag_floor: u64,
) -> Result<(SealedMove, Vec<u8>), ImportRefusal> {
    let newest = super::newest_of_records(&seed.records)?;
    let messages = rows(source, seed, &newest)?;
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

fn rows(source: &SourceMap, seed: &Seed, newest: &ImportNewest) -> Result<Vec<Row>, ImportRefusal> {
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
    for row in &source.rows {
        let carry = moves.next_if(|next| row.id.as_deref() == Some(next.mid.as_str()));
        rows.push(Row {
            mid: carry
                .filter(|row| row.ordinal.is_some())
                .map_or_else(|| row.source_mid.clone(), |row| row.mid.clone()),
            entry: carry.and_then(|row| row.ordinal),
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
                });
            }
        }
    }
    let entries = rows
        .iter()
        .filter_map(|row| row.entry.map(|entry| (entry, &row.mid)));
    let mut last = None;
    for (index, (entry, mid)) in entries.enumerate() {
        if entry != index as u64 + 1 {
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
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn move_request_decodes_thalamus_recording() {
        let bytes = include_bytes!("move_list/thalamus-move-list-1203.json");
        let recording: serde_json::Value = serde_json::from_slice(bytes).unwrap();
        let request: MoveRequest = serde_json::from_slice(bytes).unwrap();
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
}
