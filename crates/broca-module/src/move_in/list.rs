//! The list of where every message of a moved chat went, for the chat's compaction provider. It
//! says what the new session answers about its messages, and which part of the source became which
//! part here, so that the provider can carry its view over.

use std::collections::HashMap;

use broca_neutral::{Converted, MessagePlace};
use broca_protocol::BindIdentity;
use broca_session_store::record::SealedMove;
use broca_session_store::session::StoredEntry;
use cortexkit_role_compaction::move_list::{
    check, CheckError, EntryRef, MoveContext, MoveList, MoveProject, MoveRow, SourceAttachment,
    SourceEntry, SourcePart,
};
use cortexkit_role_compaction::part::PartBody;
use cortexkit_role_compaction::read::{Cursor, Entry, SessionRef};
use cortexkit_role_compaction::setup::ModelRef;
use cortexkit_role_compaction::SealedThrough;
use cortexkit_role_llm_runner::harness_move::{Attachment, Compaction, DecodedEntry, Part};
use cortexkit_role_llm_runner::sealed::{self, ImportRequest};
use sha2::{Digest, Sha256};

use super::package::Package;
use super::{id_repeated, invalid_package, Project};
use crate::store_import::{ImportRefusal, MoveSetup};

/// What a list is made from besides the messages.
pub(crate) struct Context<'a> {
    pub destination: &'a BindIdentity,
    pub project: Option<&'a Project>,
    pub request: &'a ImportRequest,
    pub package: &'a Package,
    pub compaction: &'a Compaction,
    pub setup: MoveSetup,
    /// The chat's last sealed message, and the same as readers of entries know it. `None` for a
    /// chat that has none.
    pub border: Option<(&'a sealed::SealedThrough, Cursor)>,
    pub now_ms: u64,
}

/// The list's bytes and what the import's receipt keeps about them. `stored` is every message the
/// session holds, each with all results of its calls.
pub(crate) fn seal(
    context: Context<'_>,
    converted: &Converted,
    stored: &[StoredEntry],
) -> Result<(SealedMove, Vec<u8>), ImportRefusal> {
    let unmade = |why: String| {
        tracing::warn!(target: "store_import", session = %context.destination.session, %why,
            "the list of a moved chat's messages can't be made");
        invalid_package("invalid_compaction")
    };
    let entries = stored.iter().map(crate::store_entries::project);
    let entries: Vec<Entry> = entries.collect::<Result<_, _>>().map_err(unmade)?;
    let tag_floor = context.package.tag_floor.max(converted.tag_through);
    let places = &converted.places.messages;
    let model = &context.request.model;
    let (border, sealed_newest) = context.border.unzip();
    let newest = entries.last();
    let newest = newest.map(|last| Cursor::new(last.ordinal, &last.mid, &last.digest));
    let newest = newest
        .or(sealed_newest)
        .ok_or_else(|| unmade("the chat has no message".into()))?;
    let source = &context.package.header.source;
    let source_session = context.package.header.source_session();
    let source_session = source_session.map_err(|error| unmade(error.to_string()))?;
    let facts = MoveContext {
        session: SessionRef::new(
            &context.setup.runner,
            &context.destination.harness,
            &context.destination.session,
        ),
        source_harness: source.harness.clone(),
        source_session: source_session.to_owned(),
        preset: context.compaction.preset.clone(),
        project: context
            .project
            .map(|project| MoveProject::new(&project.id, &project.root)),
        model: ModelRef::new(&model.provider, &model.model),
        context_window: context.setup.context_window,
        output_reserve: context.setup.output_reserve,
        rules: context.setup.rules.clone(),
        now: context.now_ms,
        tag_floor: Some(tag_floor),
    };
    let through = &context.package.header.through;
    let through = EntryRef::new(through.source_entry, &through.mid);
    let rows = rows(&context.package.entries, places, &entries);
    let mut list = match border {
        Some(border) => {
            let border = SealedThrough::new(border.ordinal, &border.mid, border.tag_checkpoint);
            MoveList::new(facts, border, through, newest, rows)
        }
        // Nothing of the chat is sealed, so the list names all its messages.
        None => MoveList::without_border(facts, through, newest, rows),
    };
    list.view.clone_from(&context.package.view);
    check(&list).map_err(|error| match error {
        CheckError::MessageIdRepeated { row } => id_repeated(&list.messages[row].entry.mid),
        other => unmade(other.to_string()),
    })?;
    let bytes = serde_json::to_vec(&list).map_err(|error| unmade(error.to_string()))?;
    let sealed = SealedMove {
        reader: context.compaction.provider.clone(),
        preset: context.compaction.preset.clone(),
        provider: model.provider.clone(),
        model: model.model.clone(),
        variant: None,
        id: broca_session_store::codec::hex(&broca_session_store::keys::random_id().0),
        messages: list.messages.len() as u64,
        bytes: bytes.len() as u64,
        sha256: format!("{:x}", Sha256::digest(&bytes)),
    };
    Ok((sealed, bytes))
}

/// One row for each message of the session. A message of the source is named by the row that
/// `listed_with` says, and a row that was added for results names none.
fn rows(entries: &[DecodedEntry], places: &[MessagePlace], stored: &[Entry]) -> Vec<MoveRow> {
    let mut sources = HashMap::<u64, Vec<SourceEntry>>::new();
    for (decoded, place) in entries.iter().zip(places) {
        let row = stored.binary_search_by_key(&place.listed_with, |entry| entry.ordinal);
        let row = row.ok().map(|at| &stored[at]);
        let sources = sources.entry(place.listed_with).or_default();
        sources.push(source(decoded, place, row));
    }
    stored
        .iter()
        .map(|entry| {
            let compact = broca_core::compaction_v2::entries::compact(entry);
            MoveRow::new(compact, sources.remove(&entry.ordinal))
        })
        .collect()
}

fn source(decoded: &DecodedEntry, place: &MessagePlace, row: Option<&Entry>) -> SourceEntry {
    let parts = decoded.entry.parts.iter().zip(&place.parts);
    let parts = parts.map(|(part, to)| {
        // A message whose parts became blocks is listed with the row that has them. One that is
        // listed with another row has no part here, only results.
        let id = to.block.map(|block| block.block.to_string());
        // An empty text is a block that no reader of entries is served.
        let stored = row
            .zip(id.as_ref())
            .and_then(|(row, id)| row.parts.iter().find(|part| part.id == *id));
        let mut source = SourcePart::new(
            &to.part,
            stored.map(|part| part.id.clone()).into_iter().collect(),
        );
        if let (Part::Tool(tool), Some(PartBody::Tool(stored))) =
            (part, stored.map(|stored| &stored.body))
        {
            let stored = stored.attachments().iter().map(|file| file.id.as_str());
            source.attachments = attachments(tool.attachments.as_deref(), stored);
        }
        source
    });
    let entry = EntryRef::new(place.source, &place.mid);
    SourceEntry::new(entry, parts.collect())
}

/// Where the attachments of a result went: the files keep their order, and nothing else is
/// stored. `None` when every one kept its id. Files in an ordered result are named by their
/// position there and here.
fn attachments<'a>(
    source: Option<&[Attachment]>,
    mut stored: impl Iterator<Item = &'a str>,
) -> Option<Vec<SourceAttachment>> {
    let moved: Vec<_> = source?
        .iter()
        .map(|attachment| match attachment {
            Attachment::File(file) => (&file.id, stored.next()),
            Attachment::Opaque(opaque) => (&opaque.id, None),
            _ => (&NO_ID, None),
        })
        .collect();
    if moved.iter().all(|(id, to)| *to == Some(id.as_str())) {
        return None;
    }
    let moved = moved
        .into_iter()
        .map(|(id, to)| SourceAttachment::new(id, to.map(str::to_owned).into_iter().collect()));
    Some(moved.collect())
}

static NO_ID: String = String::new();
