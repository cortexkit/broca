//! The records of an import that takes a package's messages in.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;
use std::sync::Arc;

use broca_neutral::{
    convert, package::from_package, ConvertError, Converted, LeftOutKind, MediumBytes, Options,
    Results, Ride, SignatureForm, Signatures, Unstored,
};
use broca_protocol::content::{ContentBlock, Role};
use broca_protocol::{BindPrincipal, ModelHandle, SessionScope, ToolCallId};
use broca_session_store::head::SessionStart;
use broca_session_store::record::{
    Notice, Record, ResultAppend, RideEnvelope, RideForm, RunEnd, TurnFacts,
};
use broca_session_store::session::ImportMedia;
use cortexkit_role_llm_runner::harness_move::Part;
use cortexkit_role_llm_runner::sealed::ImportRequest;
use serde_json::Value;

use super::package::{Media, Package};
use super::{id_repeated, invalid_package, request_digest, MoveInError};
use crate::store_import::{seed_run_id, seed_start, SeedRun};

/// Turns the package's messages into rows that start at `start`. `media` holds the outcome for each
/// digest, and `form` says how the requests that the chat goes on with send
/// signatures back.
pub(crate) fn rows(
    package: &Package,
    request: &ImportRequest,
    start: SessionStart,
    media: Media,
    form: Option<SignatureForm>,
) -> Result<Converted, MoveInError> {
    let mut taken = HashSet::new();
    for decoded in &package.entries {
        if !taken.insert(decoded.entry.source_mid.as_str()) {
            return Err(id_repeated(&decoded.entry.source_mid).into());
        }
    }
    let media = Arc::new(media);
    let read = |_: &str| -> broca_neutral::Fetch {
        let media = Arc::clone(&media);
        Arc::new(move |sha256: &str| {
            let bytes = media.get(sha256).and_then(|bytes| bytes.clone());
            bytes.ok_or_else(|| io::ErrorKind::NotFound.into())
        })
    };
    let entries = package.entries.iter().map(|decoded| decoded.entry.clone());
    let mut messages = from_package(entries.collect(), &read).map_err(not_converted)?;
    for medium in messages.iter_mut().flat_map(|message| &mut message.media) {
        let sha256 = medium.bytes.sha256();
        if matches!(media.get(&sha256), Some(None)) {
            medium.bytes = MediumBytes::gone(sha256, medium.bytes.size());
        }
    }

    // A row's number belongs to no other message of the chat, so an id made of it is new, unless
    // an earlier move of the same name gave it to a message that comes along now.
    let step = package.entries.len() as u64 * 2 + 1;
    let named: String = request.move_id.chars().take(8).collect();
    let mut id = |row: u64, _: &str| {
        let numbers = (0..).map(|again| row.saturating_add(step * again));
        let mut ids = numbers.map(|number| format!("x{named}.{number}"));
        let id = ids.find(|id| !taken.contains(id.as_str()));
        id.expect("the numbers don't end")
    };
    let signatures = match form {
        Some(form) => Signatures::Keep {
            model: ModelHandle::new(&request.model.provider, &request.model.model),
            form,
        },
        None => Signatures::Drop,
    };
    let options = Options {
        first: start.first_ordinal,
        tag_before: start.tag_before,
        results: Results::OwnRow { id: &mut id },
        signatures,
        unstored: Unstored::LeaveOut,
    };
    let mut converted = convert(messages, options).map_err(not_converted)?;
    if broca_session_loop::compaction::writes_reply_cleaning_6() {
        converted.preserve_cleaned_replies();
    }
    show_reasoning_only(package, &mut converted);
    Ok(converted)
}

/// Marks each reply of which no signature was kept, if it has reasoning or its model is known. No
/// request may send its reasoning, or take it for a reply of the session's own model, and people
/// still see who wrote it. A reply of which a signature was kept has the origin that its requests
/// need, and the provider's own requests leave out what isn't signed there.
fn show_reasoning_only(package: &Package, converted: &mut Converted) {
    let Converted { rows, places, .. } = converted;
    let first = rows.first().map_or(0, |row| row.facts.ordinal);
    for (decoded, place) in package.entries.iter().zip(&places.messages) {
        let Some(row) = place.row.map(|row| &mut rows[(row - first) as usize]) else {
            continue;
        };
        let kept = place.parts.iter().any(|part| part.signed);
        if kept || row.message.role != Role::Assistant {
            continue;
        }
        // The converter put the recorded model there. What signed a part is the second best word.
        let made_by = row.message.origin.clone().or_else(|| {
            let signature = decoded.entry.parts.iter().find_map(|part| match part {
                Part::Text(part) => part.signature.as_ref(),
                Part::Reasoning(part) => part.signature.as_ref(),
                Part::Tool(part) => part.signature.as_ref(),
                _ => None,
            })?;
            Some(ModelHandle::new(&signature.provider, &signature.model))
        });
        let unsigned = |block: &ContentBlock| {
            matches!(
                block,
                ContentBlock::Reasoning {
                    signature: None,
                    ..
                }
            )
        };
        if made_by.is_some() || row.message.content.iter().any(unsigned) {
            Arc::make_mut(&mut row.message).show_reasoning_only(made_by);
        }
    }
}

/// A message that has no rows even with everything left out that may be: the package contradicts
/// itself.
fn not_converted(error: ConvertError) -> MoveInError {
    tracing::warn!(target: "store_import", %error, "a chat's package can't be stored");
    let (source, reason) = match error {
        ConvertError::Unsupported { ordinal, .. } => (ordinal, "message_not_storable"),
        ConvertError::Media { ordinal, .. } => (ordinal, "media_not_readable"),
    };
    let mut refusal = invalid_package(reason);
    if let Some(detail) = &mut refusal.detail {
        detail["source_entry"] = source.into();
    }
    refusal.into()
}

/// Whose import it is.
pub(crate) struct Importer<'a> {
    pub principal: &'a BindPrincipal,
    pub scope: Option<&'a SessionScope>,
    pub now_ms: u64,
}

/// What the import writes.
pub(crate) struct Records {
    pub records: Vec<Record>,
    pub media: ImportMedia,
    pub ids: Vec<(String, u64)>,
}

/// The import's one group: a seeded run's start, the rows with their facts, and the run's end.
pub(crate) fn records(
    converted: &Converted,
    package: &Package,
    request: &ImportRequest,
    importer: &Importer<'_>,
) -> Result<Records, MoveInError> {
    let run_id = seed_run_id(&request.request_key);
    let run = SeedRun {
        import_id: &request.request_key,
        source_ref: &package.header.source.session_ref,
        retention: None,
        principal: importer.principal,
        scope: importer.scope,
        now_ms: importer.now_ms,
    };
    let start = seed_start(&run_id, &request_digest(request), package.tag_floor, &run)?;
    let mut records = vec![Record::RunStart(Box::new(start))];
    let mut media = ImportMedia::default();
    let mut ids = Vec::with_capacity(converted.rows.len());
    let mut rides = HashMap::<u64, Vec<&Ride>>::new();
    for ride in &converted.rides {
        rides.entry(ride.result.row).or_default().push(ride);
    }
    for row in &converted.rows {
        let ordinal = row.facts.ordinal;
        ids.push((row.facts.mid.clone(), ordinal));
        row.clone()
            .into_records(&run_id, &mut records, &mut media)
            .map_err(not_converted)?;
        // The rides of a turn follow its results, before anything else can be placed.
        for ride in rides.remove(&ordinal).unwrap_or_default() {
            let first = converted.rows[0].facts.ordinal;
            let calls = converted.rows[(ride.call.row - first) as usize]
                .turn
                .as_deref();
            records.push(Record::ResultAppend(append(ride, calls, &run_id)));
        }
    }
    records.push(Record::RunEnd(RunEnd {
        run_id,
        reason: broca_protocol::RunFinishReason::Completed,
        usage: None,
        ts_ms: Some(importer.now_ms),
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    }));
    Ok(Records {
        records,
        media,
        ids,
    })
}

/// The record that sends `ride`'s text to the model again with its result. `calls` are the facts
/// of the message that made the call.
fn append(ride: &Ride, calls: Option<&TurnFacts>, run_id: &str) -> ResultAppend {
    let sent = &ride.sent;
    let mut calls = calls.iter().flat_map(|turn| &turn.calls);
    let call = calls.find(|call| call.tool_call_id.0 == ride.call_id);
    // The envelope names the call by its key, which not every runner has given.
    let ride_of = |key: &str| RideEnvelope {
        call_key: key.to_owned(),
        sender: sent.sender.clone(),
        // A text without a list was allowed to go out after a result only.
        forms: sent.forms.as_ref().map_or_else(
            || vec!["tool_result".to_owned()],
            |forms| {
                let names = forms.iter().map(|form| serde_json::to_value(form).ok());
                let names = names.filter_map(|name| Some(name?.as_str()?.to_owned()));
                names.collect()
            },
        ),
        form: RideForm::Append,
        speaks_for: ride
            .notice
            .as_ref()
            .and_then(|told| told.get("speaks_for"))
            .cloned(),
        named_speaker: ride
            .notice
            .as_ref()
            .and_then(|told| told.pointer("/speaks_for/name"))
            .map(|_| true),
    };
    let text: &str = &sent
        .text
        .as_ref()
        .map(|text| text.to_string())
        .unwrap_or_default();
    ResultAppend {
        run_id: run_id.to_owned(),
        tool_call_id: ToolCallId(ride.call_id.clone()),
        text: text.to_owned(),
        notice: Some(Notice {
            sender: sent.sender.clone(),
            template: sent.template.clone(),
            answer_check: None,
        }),
        written_at_ms: None,
        send_id: sent.send_id.clone(),
        ride: sent
            .send_id
            .as_ref()
            .and(call)
            .map(|call| ride_of(&call.call_key)),
    }
}

/// Logs how much of each kind the rows don't have.
pub(crate) fn log_left_out(converted: &Converted, session: &str) {
    let counts = left_out(converted);
    if counts.is_empty() {
        return;
    }
    let counts = serde_json::to_value(&counts).unwrap_or(Value::Null);
    tracing::info!(target: "store_import", session, %counts,
        "a chat was taken in without the parts that this store has no place for");
}

/// How many parts of each kind the rows don't have.
pub(crate) fn left_out(converted: &Converted) -> BTreeMap<&'static str, u64> {
    let mut counts = BTreeMap::new();
    for left in &converted.left_out {
        *counts.entry(kind(&left.kind)).or_default() += 1;
    }
    counts
}

/// The kind's name. An opaque part's own kind is text from the source, so it isn't in the log.
fn kind(kind: &LeftOutKind) -> &'static str {
    match kind {
        LeftOutKind::Opaque(_) => "opaque",
        LeftOutKind::Reasoning => "reasoning",
        LeftOutKind::Approval => "approval",
        LeftOutKind::Denied => "denied",
        LeftOutKind::FileName => "file_name",
        LeftOutKind::FileDuration => "file_duration",
        LeftOutKind::FileSize => "file_size",
        LeftOutKind::FileReasoning => "file_reasoning",
        LeftOutKind::Attribution => "attribution",
        LeftOutKind::Ride => "ride",
        LeftOutKind::Notice => "notice",
        LeftOutKind::CarryingCall => "carrying_call",
    }
}
