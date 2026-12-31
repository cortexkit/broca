//! Write attachment links only on the batch that accepts the send.

use std::collections::HashMap;

use broca_core::media_uploads::UPLOAD_MAX;
use broca_protocol::content::{ContentBlock, Message, Role};
use broca_protocol::json::Json;
use broca_protocol::request::StagedUpload;
use broca_session_store::backend::BackendError;
use broca_session_store::record::{MediaObject, Placement, Record};
use broca_session_store::session::{sent_messages, NewInputMedia, SessionError};
use serde_json::{json, Map, Value};

use super::Prepared;

#[derive(Debug)] // StagedUpload's Debug does not expose its evidence or payload.
pub(super) struct PendingUpload {
    pub(super) upload: StagedUpload,
    /// A prefilled pointer must match the object verified for this attachment, not merely
    /// an object another attachment verified for the same digest.
    pub(super) verified: Option<MediaObject>,
}

fn corrupt() -> SessionError {
    SessionError::Backend(BackendError::Corrupt(
        "upload evidence does not match the accepting batch",
    ))
}

fn is_acceptance(record: &Record) -> bool {
    match record {
        Record::RunStart(start) => start.seeded != Some(true) && start.submission_id.is_none(),
        Record::QueuedSend(_) | Record::Steer(_) => true,
        _ => false,
    }
}

/// The last user message of this send, not a historical input or a later delivery row.
fn last_user(records: &[Record], owner: usize) -> Option<(usize, u32, &Message)> {
    if let Record::RunStart(start) = &records[owner] {
        if records.iter().enumerate().any(|(index, record)| {
            index != owner
                && matches!(record, Record::RunStart(other) if other.run_id == start.run_id)
        }) {
            return None;
        }
        records
            .iter()
            .enumerate()
            .rev()
            .find_map(|(index, record)| {
                let Record::Input(input) = record else {
                    return None;
                };
                (input.run_id == start.run_id
                    && input.placement == Placement::RunInput
                    && input.message.role == Role::User)
                    .then_some((index, 0, input.message.as_ref()))
            })
    } else {
        let (messages, _) = sent_messages(&records[owner])?;
        let message = messages.iter().rposition(|msg| msg.role == Role::User)?;
        Some((owner, u32::try_from(message).ok()?, &messages[message]))
    }
}

fn lower_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Prepare the exact attachment positions and receipt together, before the writer can store
/// anything. `None` means the batch does not accept a send and cannot use its held state.
pub(super) fn prepare(
    records: &[Record],
    pending: &[PendingUpload],
    verified: &HashMap<String, MediaObject>,
) -> Result<Option<Prepared>, SessionError> {
    let mut owners = records
        .iter()
        .enumerate()
        .filter(|(_, row)| is_acceptance(row));
    let Some((owner, _)) = owners.next() else {
        return Ok(None);
    };
    if owners.next().is_some() {
        return Err(corrupt());
    }
    let (record, message, user) = last_user(records, owner).ok_or_else(corrupt)?;
    let mut pointers = prefilled(&records[record], message, user).ok_or_else(corrupt)?;
    let mut attachments = user
        .content
        .iter()
        .enumerate()
        .filter_map(|(block, content)| match content {
            ContentBlock::Media(reference) => Some((block, reference)),
            _ => None,
        });
    let mut entries = Vec::with_capacity(pending.len());
    let mut media = Vec::new();
    let mut named = Vec::with_capacity(pending.len());
    let mut tags = HashMap::new();
    for item in pending {
        let (block, reference) = attachments.next().ok_or_else(corrupt)?;
        let block = u32::try_from(block).map_err(|_| corrupt())?;
        let proof = item.upload.proof();
        let (sha256, bytes) = (&reference.sha256, reference.byte_size);
        let (tag, mime) = (proof.tag(), proof.declared_mime());
        if reference != item.upload.reference()
            || bytes != item.upload.bytes().len() as u64
            || !lower_hex(sha256)
            || !lower_hex(tag)
            || !(1..=UPLOAD_MAX).contains(&bytes)
            || mime.is_empty()
            || tags
                .insert(tag, (sha256, bytes, mime))
                .is_some_and(|prior| prior != (sha256, bytes, mime))
        {
            return Err(corrupt());
        }
        if let Some(pointer) = pointers.remove(&block) {
            if item.verified.as_ref() != Some(&pointer) || verified.get(sha256) != Some(&pointer) {
                return Err(corrupt());
            }
        } else {
            media.push(NewInputMedia {
                record,
                message,
                block,
                part: None,
                bytes: item.upload.bytes().as_ref().clone(),
            });
        }
        entries.push(json!({ "tag": tag, "sha256": sha256, "bytes": bytes, "mime": mime }));
        named.push(sha256.clone());
    }
    if attachments.next().is_some() {
        return Err(corrupt());
    }
    let mut records = records.to_vec();
    insert(&mut records[owner], entries).ok_or_else(corrupt)?;
    Ok(Some(Prepared {
        records,
        media,
        named,
    }))
}

fn prefilled(record: &Record, message: u32, user: &Message) -> Option<HashMap<u32, MediaObject>> {
    let mut pointers = HashMap::new();
    let mut add = |block, part: Option<u32>, log, generation, seq| {
        match user.content.get(block as usize)? {
            ContentBlock::Media(_) if part.is_none() => {
                let pointer = MediaObject {
                    part: 0,
                    log,
                    generation,
                    seq,
                };
                pointers.insert(block, pointer).is_none().then_some(())
            }
            // Media nested in a tool result is not an upload attachment.
            ContentBlock::ToolResult(_) if part.is_some() => Some(()),
            _ => None,
        }
    };
    match record {
        Record::Input(input) => {
            for pointer in &input.media {
                add(
                    pointer.block,
                    pointer.part,
                    pointer.log,
                    pointer.generation,
                    pointer.seq,
                )?;
            }
        }
        other => {
            let (_, media) = sent_messages(other)?;
            for pointer in media.iter().filter(|pointer| pointer.message == message) {
                add(
                    pointer.block,
                    pointer.part,
                    pointer.log,
                    pointer.generation,
                    pointer.seq,
                )?;
            }
        }
    }
    Some(pointers)
}

fn insert(record: &mut Record, entries: Vec<Value>) -> Option<()> {
    let entries = Value::Array(entries);
    let receipt = match record {
        Record::RunStart(start) => {
            let receipt = start.run_choices.as_mut()?.get_mut("record")?;
            return insert_entries(receipt, entries);
        }
        Record::QueuedSend(send) => &mut send.receipt,
        Record::Steer(steer) => &mut steer.receipt,
        _ => return None,
    };
    let mut body = receipt
        .as_ref()
        .map_or_else(|| Value::Object(Map::new()), Json::parse);
    insert_entries(&mut body, entries)?;
    *receipt = Some(Json::from_value(&body));
    Some(())
}

fn insert_entries(receipt: &mut Value, entries: Value) -> Option<()> {
    let receipt = receipt.as_object_mut()?;
    if receipt.contains_key("uploads") {
        return None;
    }
    receipt.insert("uploads".into(), entries);
    Some(())
}

#[cfg(test)]
mod tests;
