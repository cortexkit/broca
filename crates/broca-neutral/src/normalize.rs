//! The one form in which a message is written, read back and compared.
//!
//! A harness's copy and the stored copy of a message can say the same thing in two ways. Here each
//! such pair gets one spelling, so that comparing the two copies finds real differences only. What
//! is taken away is named beside the line that takes it, with the reason why no reader misses it.

mod facts;

use std::collections::HashMap;

use broca_session_store::imported_display::MAX_FILE_NAME_BYTES;
use cortexkit_role_compaction::part::{
    body_digest, AttachmentItem, Delivered, FileMedia, Part, PartBody, Seal, ToolPart, ToolStatus,
    Transport,
};
use cortexkit_role_compaction::read::{entry_digest, Role};

use crate::result_form::is_plain;
use crate::{
    ConvertError, Medium, NeutralMessage, PartSignature, ResultItem, Signatures, Unstored,
};

pub(crate) use facts::{frames, host_parts, is_edge, with_edges};

pub(crate) fn unsupported(ordinal: u64, reason: impl Into<String>) -> ConvertError {
    ConvertError::Unsupported {
        ordinal,
        reason: reason.into(),
    }
}

/// Express a message with the store's positional part IDs and referenced media, with the
/// signatures that `signatures` keeps. Content and the facts that address it are normalized
/// together, before computing the digests. Normalizing twice changes nothing.
///
/// A message whose results stand right after its calls counts those results among its positions,
/// wherever they are stored later.
pub fn normalize(
    message: NeutralMessage,
    signatures: &Signatures,
) -> Result<NeutralMessage, ConvertError> {
    normalize_for(message, signatures, Unstored::Refuse)
}

/// [`normalize`] for a page whose message with a part that no row can hold is treated as `unstored`
/// says.
pub(crate) fn normalize_for(
    mut message: NeutralMessage,
    signatures: &Signatures,
    unstored: Unstored,
) -> Result<NeutralMessage, ConvertError> {
    let ordinal = message.entry.ordinal;
    let refuse = |why: &str| unsupported(ordinal, why);
    check_left_out(&message)?;
    let mut media = HashMap::new();
    for medium in std::mem::take(&mut message.media) {
        let key = (medium.part.clone(), medium.attachment.clone());
        if media.insert(key, medium).is_some() {
            return Err(refuse("media repeats a part or attachment"));
        }
    }
    let mut forms = std::mem::take(&mut message.result_forms);
    let mut places = message.results.iter().peekable();
    let mut block = 0;
    let mut answered_inline = false;
    let mut ids = Ids::default();
    for part in &mut message.entry.parts {
        while places.peek().is_some_and(|place| place.index == block) {
            places.next();
            block += 1;
        }
        let old = std::mem::replace(&mut part.id, block.to_string());
        block += 1;
        match &mut part.body {
            PartBody::Text { text } if text.is_empty() => {
                // A reply that was nothing but a part number is empty once the number is cleaned
                // out of it. The number names no words, so it is taken off and the numbering
                // skips it.
                part.tag = None;
            }
            PartBody::Reasoning {
                text: text @ Some(_),
                text_bytes: bytes @ (None | Some(0)),
            } if text.as_ref().is_some_and(|text| text.is_empty()) => {
                // A row holds no words and empty words in the same way.
                (*text, *bytes) = (None, Some(0));
            }
            PartBody::File(file) => {
                let mut medium = media
                    .remove(&(old.clone(), None))
                    .ok_or_else(|| refuse("file part has no bytes"))?;
                normalize_file(ordinal, file, &medium)?;
                medium.part.clone_from(&part.id);
                message.media.push(medium);
            }
            PartBody::Tool(tool) => {
                let mut attachments = tool.attachments().to_vec();
                let has_text = tool
                    .output
                    .as_ref()
                    .is_some_and(|output| !output.is_empty());
                let form = forms.iter().position(|form| form.part == old);
                let mut form = form.map(|at| forms.remove(at));
                if let Some(form) = &mut form {
                    form.part.clone_from(&part.id);
                    check_order(ordinal, tool, &form.order)?;
                    if is_plain(&form.order) {
                        form.order.clear();
                    }
                }
                let order = form.as_ref().map_or(&[][..], |form| &form.order);
                let positions: Vec<_> = if order.is_empty() {
                    (usize::from(has_text)..).take(attachments.len()).collect()
                } else {
                    let items = order.iter().enumerate();
                    items
                        .filter(|(_, item)| matches!(item, ResultItem::File(_)))
                        .map(|(at, _)| at)
                        .collect()
                };
                for (offset, attachment) in attachments.iter_mut().enumerate() {
                    let AttachmentItem::File(file) = &mut attachment.item else {
                        return Err(refuse("tool result attachment is not a file"));
                    };
                    let mut medium = media
                        .remove(&(old.clone(), Some(attachment.id.clone())))
                        .ok_or_else(|| refuse("tool result attachment has no bytes"))?;
                    normalize_file(ordinal, file, &medium)?;
                    attachment.id = positions[offset].to_string();
                    medium.part.clone_from(&part.id);
                    medium.attachment = Some(attachment.id.clone());
                    message.media.push(medium);
                }
                tool.set_attachments(attachments);
                if let Some(mut form) = form.filter(|form| !form.is_empty()) {
                    for (at, item) in form.order.iter_mut().enumerate() {
                        if let ResultItem::File(id) = item {
                            *id = at.to_string();
                        }
                    }
                    message.result_forms.push(form);
                }
                normalize_delivered(ordinal, tool)?;
                if tool.output.is_none() && tool.status == ToolStatus::Running {
                    // The turn is over, so a call without a result will never get one. A
                    // compaction provider would hold back a cut for a call that still runs. The
                    // reason stands in the facts beside the message.
                    tool.status = ToolStatus::Error;
                }
                if message.results_inline && tool.output.is_some() {
                    answered_inline = true;
                    ids.inline_results.push(block);
                    block += 1;
                }
            }
            _ => {}
        }
        if ids.add(old, &part.id) {
            return Err(refuse("part id repeats"));
        }
        if !matches!(part.seal, Seal::None | Seal::Signed | Seal::Encrypted) {
            return Err(refuse("part has an unknown provider seal"));
        }
        // The seal follows from the signature that is stored, which is seen to below.
        part.seal = Seal::None;
        // A count is made with the tokenizer of the model that the chat uses now, no digest covers
        // it, and `session.entries` counts every page it serves again.
        part.tokens = None;
        part.digest = body_digest(Seal::None, &part.body);
    }
    for place in places {
        if place.index != block {
            return Err(refuse(
                "result block positions are not unique and in stored order",
            ));
        }
        block += 1;
    }
    if !forms.is_empty() {
        return Err(refuse("a cut or an order of a result names no call"));
    }
    if !media.is_empty() {
        return Err(refuse("media bytes name no part or attachment"));
    }
    if message
        .results
        .iter()
        .any(|place| place.call >= ordinal || place.call == 0)
    {
        return Err(refuse("a result does not name an earlier message"));
    }
    let left_out = std::mem::take(&mut message.left_out);
    message.left_out = left_out.iter().map(|id| ids.new[id].clone()).collect();
    message.entry.reasoning_tokens = None;
    completed_at(&mut message)?;
    // Says nothing about a message without an answered call.
    message.results_inline = answered_inline;

    facts::name_summaries(&mut message, &ids)?;
    // The parts have their final form without a seal. A kept signature gives them one.
    keep_signatures(&mut message, signatures, &ids)?;

    ids.results = message.results.iter().map(|place| place.index).collect();
    ids.blocks = block;
    facts::normalize(&mut message, &ids, unstored)?;
    normalize_host_facts(&mut message, &ids)?;
    message.entry.digest = entry_digest(
        message.entry.role.clone(),
        message.entry.notice.as_ref(),
        &message.entry.parts,
    );
    Ok(message)
}

/// Check that each part that is said to be no part of the message is one that a runner can show
/// beside a reply: plain words of its thinking. A signature is the provider's word that the model
/// wrote the part into its reply.
fn check_left_out(message: &NeutralMessage) -> Result<(), ConvertError> {
    let parts = &message.entry.parts;
    for id in &message.left_out {
        let part = parts.iter().find(|part| part.id == *id);
        let signed = message.signatures.iter().any(|signed| signed.part == *id);
        let why = match part.map(|part| (&part.body, &part.seal)) {
            None => "isn't there",
            Some((_, seal)) if signed || *seal != Seal::None => "has a signature",
            Some((
                PartBody::Reasoning {
                    text: None,
                    text_bytes: None,
                },
                _,
            )) => "is reasoning that the provider withheld",
            Some((PartBody::Reasoning { .. }, _)) => continue,
            Some(_) => "isn't reasoning",
        };
        let id: String = id.chars().take(80).collect();
        return Err(unsupported(
            message.entry.ordinal,
            format!("part {id:?} is named as never part of the message, but it {why}"),
        ));
    }
    Ok(())
}

/// Check that `order` has the texts and files of `tool`'s result, once each and in its order.
fn check_order(ordinal: u64, tool: &ToolPart, order: &[ResultItem]) -> Result<(), ConvertError> {
    let Some(output) = &tool.output else {
        return Err(unsupported(
            ordinal,
            "a call without a result has a cut or an order",
        ));
    };
    if order.is_empty() {
        return Ok(());
    }
    let mut texts = Vec::new();
    let mut files = Vec::new();
    for item in order {
        match item {
            ResultItem::Text(text) => texts.push(text.as_str()),
            ResultItem::File(id) => files.push(id.as_str()),
        }
    }
    let attached = tool.attachments().iter().map(|item| item.id.as_str());
    if texts.join("\n") != output.as_str() || !attached.eq(files) {
        return Err(unsupported(
            ordinal,
            "the order of a result names other texts or files than the result",
        ));
    }
    Ok(())
}

/// One place for the time at which the host finished the message: the facts, which `session.read`
/// serves. `session.entries` says the same of a runner's own messages.
fn completed_at(message: &mut NeutralMessage) -> Result<(), ConvertError> {
    let Some(at) = message.entry.completed_at.filter(|_| message.listed) else {
        return Ok(());
    };
    let facts = &mut message.facts;
    if facts.get("completed_at").is_some_and(|fact| *fact != at) {
        return Err(unsupported(
            message.entry.ordinal,
            "entry.completed_at differs from the read facts",
        ));
    }
    facts.insert("completed_at".into(), at.into());
    message.entry.completed_at = None;
    Ok(())
}

/// Drop the signatures that aren't stored and name the others by their parts' new ids, in part
/// order.
fn keep_signatures(
    message: &mut NeutralMessage,
    signatures: &Signatures,
    ids: &Ids,
) -> Result<(), ConvertError> {
    let ordinal = message.entry.ordinal;
    // Only a model's reply has anything of its provider's.
    let is_reply = message.entry.role == Role::Assistant;
    let mut given = HashMap::new();
    for PartSignature { part, signature } in std::mem::take(&mut message.signatures) {
        let new = ids.new.get(&part).ok_or_else(|| {
            unsupported(ordinal, "a signature names a part that the message lacks")
        })?;
        if given.insert(new.clone(), signature).is_some() {
            return Err(unsupported(ordinal, "a part has two signatures"));
        }
    }
    for part in &mut message.entry.parts {
        let Some(signature) = given.remove(&part.id) else {
            continue;
        };
        let kept = signatures.keep(part, &signature);
        let Some(stored) = kept.filter(|_| is_reply) else {
            continue;
        };
        if stored.hides_words() {
            words_of(ordinal, part, &mut message.facts)?;
        }
        part.seal = stored.seal();
        part.digest = body_digest(part.seal.clone(), &part.body);
        message.signatures.push(PartSignature {
            part: part.id.clone(),
            signature,
        });
    }
    Ok(())
}

/// The words of a reasoning part whose stored block has no place for them. A runner that stores
/// reasoning that way itself serves them as a fact beside the message. They are the part's.
fn words_of(
    ordinal: u64,
    part: &mut Part,
    facts: &mut serde_json::Map<String, serde_json::Value>,
) -> Result<(), ConvertError> {
    let PartBody::Reasoning { text, text_bytes } = &mut part.body else {
        return Ok(());
    };
    text.take_if(|text| text.is_empty());
    if let Some(served) = facts.get_mut("reasoning_summaries") {
        let served = served
            .as_array_mut()
            .ok_or_else(|| unsupported(ordinal, "reasoning_summaries is not an array"))?;
        let own = |item: &serde_json::Value| {
            let named = item.get("part").and_then(serde_json::Value::as_u64);
            named.is_some_and(|named| named.to_string() == part.id)
        };
        if let Some(at) = served.iter().position(own) {
            let item = served.remove(at);
            let words = item.get("text").and_then(serde_json::Value::as_str);
            let words = words.ok_or_else(|| unsupported(ordinal, "invalid text fact"))?;
            if text.as_ref().is_some_and(|text| text.as_str() != words) {
                return Err(unsupported(
                    ordinal,
                    "a reasoning summary differs from the part's own words",
                ));
            }
            *text = Some(words.into());
        }
        if served.is_empty() {
            facts.remove("reasoning_summaries");
        }
    }
    *text_bytes = text.as_ref().map(|text| text.len() as u64);
    Ok(())
}

/// Where the parts and results of a message went.
#[derive(Default)]
struct Ids {
    /// Each part's new id by its old one.
    new: HashMap<String, String>,
    /// The old ids in part order.
    old: Vec<String>,
    /// The positions of results that stand right after their call.
    inline_results: Vec<usize>,
    /// The positions of results of earlier calls.
    results: Vec<usize>,
    /// How many blocks the message has.
    blocks: usize,
}

impl Ids {
    /// Answers whether another part had the same old id.
    fn add(&mut self, old: String, new: &str) -> bool {
        self.old.push(old.clone());
        self.new.insert(old, new.to_owned()).is_some()
    }

    fn get(&self, ordinal: u64, old: &str) -> Result<String, ConvertError> {
        // OpenCode's display rows key the one text of a message that OpenCode wrote itself `0`.
        let only = (self.old.len() == 1 && old == "0").then(|| self.new.values().next());
        self.new
            .get(old)
            .or(only.flatten())
            .cloned()
            .ok_or_else(|| unsupported(ordinal, "display fact names a missing part"))
    }
}

/// The host facts on the entry are those of `facts` as the compaction provider reads them. The
/// harness's copy has them only where the provider had declared that it reads them when the copy
/// was made, and a read of the stored copy leaves them out again for a provider that doesn't. So
/// the stored copy always has them, and one form of the frames.
fn normalize_host_facts(message: &mut NeutralMessage, ids: &Ids) -> Result<(), ConvertError> {
    let ordinal = message.entry.ordinal;
    let entry = &mut message.entry;
    let mut frames = entry.host_frames.take().unwrap_or_default();
    frames.extend(entry.host_frame.take());
    for frame in &mut frames {
        frame.part = ids.get(ordinal, &frame.part)?;
    }
    for mark in &mut entry.host_parts {
        mark.part = ids.get(ordinal, &mark.part)?;
    }
    // A message that was never listed has no facts beside its entry.
    if message.listed {
        let recorded = facts::frames(ordinal, &message.facts)?;
        frames = same_or_absent(ordinal, "entry.host_frames", frames, recorded)?;
        let recorded = facts::host_parts(ordinal, &message.facts)?;
        let marks = std::mem::take(&mut entry.host_parts);
        entry.host_parts = same_or_absent(ordinal, "entry.host_parts", marks, recorded)?;
        let recorded = message
            .facts
            .get("speaks_for")
            .map(|mark| serde_json::from_value(mark.clone()))
            .transpose()
            .map_err(|_| unsupported(ordinal, "invalid speaks_for fact"))?;
        let mark = Vec::from_iter(entry.speaks_for.take());
        let recorded = Vec::from_iter(recorded);
        entry.speaks_for = same_or_absent(ordinal, "entry.speaks_for", mark, recorded)?.pop();
    }
    let is_text = |id: &str| {
        let mut parts = entry.parts.iter();
        parts.any(|part| part.id == id && matches!(part.body, PartBody::Text { .. }))
    };
    if frames.iter().any(|frame| !is_text(&frame.part)) {
        return Err(unsupported(ordinal, "a host frame names no text part"));
    }
    if entry.role == Role::System && !frames.is_empty() {
        // Up to version 2.1.332 Claude Code stored what a person sent in the middle of a turn as a
        // system message, with its own words around it. Every reader shows it as the person's, so
        // it is stored as theirs. This is the only place where a role changes. The message had no
        // part number before and gets none.
        entry.role = Role::User;
    }
    entry.host_frames = (!frames.is_empty()).then_some(frames);
    Ok(())
}

/// The facts, unless the entry contradicts them. A fact that only the entry has stays on it: the
/// comparison with the stored form then refuses it by name.
fn same_or_absent<T: PartialEq>(
    ordinal: u64,
    name: &str,
    entry: Vec<T>,
    facts: Vec<T>,
) -> Result<Vec<T>, ConvertError> {
    if entry.is_empty() {
        Ok(facts)
    } else if facts.is_empty() || entry == facts {
        Ok(entry)
    } else {
        Err(unsupported(
            ordinal,
            format!("{name} differs from the read facts"),
        ))
    }
}

/// A send that rode on a call's result, as the entry names it. Its template and forms say how its
/// own runner's requests rendered it, and no stored row has a place for them. Its send id and its
/// count are left out too: the notice beside the result names the send, and a count is made again
/// on each read.
fn normalize_delivered(ordinal: u64, tool: &mut ToolPart) -> Result<(), ConvertError> {
    let delivered = tool
        .delivered()
        .unwrap_or_default()
        .iter()
        .map(|ride| {
            let text = ride
                .text
                .clone()
                .ok_or_else(|| unsupported(ordinal, "a delivered text is missing"))?;
            Ok(Delivered::new(&ride.sender, text))
        })
        .collect::<Result<_, ConvertError>>()?;
    tool.set_delivered(delivered);
    Ok(())
}

fn normalize_file(ordinal: u64, file: &mut FileMedia, medium: &Medium) -> Result<(), ConvertError> {
    let size = medium.bytes.size();
    if file.mime != medium.mime || file.size.is_some_and(|old| old != size) {
        return Err(unsupported(
            ordinal,
            "media bytes disagree with the part's type or size",
        ));
    }
    // How the harness holds the bytes says nothing about the file: the store has them.
    file.transport = Transport::Reference;
    file.size = Some(size);
    // Of a picture that is gone nobody can say how large it was, unless the harness did.
    let unmeasured = file.is_image() && (file.width.is_none() || file.height.is_none());
    if unmeasured && !medium.bytes.is_gone() {
        let read = medium.bytes.read();
        let bytes = read.map_err(|error| ConvertError::Media { ordinal, error })?;
        if let Ok(size) = imagesize::blob_size(&bytes) {
            if file.width.is_some_and(|width| width != size.width as u64)
                || file
                    .height
                    .is_some_and(|height| height != size.height as u64)
            {
                return Err(unsupported(
                    ordinal,
                    "image bytes disagree with recorded dimensions",
                ));
            }
            file.width = Some(size.width as u64);
            file.height = Some(size.height as u64);
        }
    }
    if let Some(name) = &mut file.name {
        let mut end = name.len().min(MAX_FILE_NAME_BYTES);
        while !name.is_char_boundary(end) {
            end -= 1;
        }
        name.truncate(end);
    }
    file.name.take_if(|name| name.is_empty());
    Ok(())
}
