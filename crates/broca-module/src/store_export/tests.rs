//! What is exported is what `session.read` and `session.entries` serve, and it comes back after a
//! move. [`check`] says so of any session, and the scenarios of other test modules call it on the
//! sessions they make. The tests here make what no other scenario has.

use std::collections::{BTreeMap, BTreeSet};

use broca_neutral::package::{from_package, to_package};
use broca_neutral::{
    convert, restore_source, Converted, Options, Results, SignatureForm, Signatures, Unstored,
};
use broca_protocol::content::{EncryptedReasoningFormat, TextProviderFormat};
use broca_protocol::request::ModelHandle;
use cortexkit_role_compaction::part::{Delivered, Seal};
use cortexkit_role_compaction::read::NoticeOrigin;
use cortexkit_role_llm_runner::harness_move::{
    self, Attachment, Decoder, Encoder, Header, MediaTotals, Part as PackagePart, ResultPart,
};

use super::*;
use crate::store_read::reply_model::tests::Served as ServedModel;

mod costs;
mod facts;
mod imported;

/// No file is read while messages are exported or converted, except a picture of unknown size.
pub(crate) fn unread() -> Fetch {
    Arc::new(|sha256| panic!("{sha256} isn't read before it is stored"))
}

/// Exports the whole of `session` and compares the messages with what reads serve of it. Then the
/// messages travel in a package and are converted for another session, and come back. `None` for a
/// session that can't be exported because something in it still runs.
pub(crate) async fn check<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
) -> Option<Vec<NeutralMessage>> {
    let served = Served::of(session);
    let newest = served.newest;
    let exported = match neutral_messages(session, parts, 0, newest, &unread()).await {
        Ok(exported) => exported,
        Err(ExportError::InsideToolTurn { ordinal }) => {
            let last = session.entries(ordinal, 1).await.unwrap().remove(0);
            assert!(
                last.open || crate::store_read::results_await_close(session),
                "message {ordinal} ends its turn"
            );
            return None;
        }
        Err(ExportError::Running { run_id }) => {
            let run = session.operations.run.as_ref().unwrap();
            assert_eq!(run.run_id, run_id);
            assert!(run.finished.is_none());
            return None;
        }
        Err(error) => panic!("the session isn't exported: {error:?}"),
    };
    assert_eq!(exported.len() as u64, served.count());
    let again = neutral_messages(session, parts, 0, newest, &unread()).await;
    assert_eq!(again.unwrap(), exported, "exporting twice");
    if !exported.is_empty() {
        same_as_read(session, parts, &exported).await;
        same_as_entries(session, &exported).await;
        there_and_back(session, &exported).await;
        crate::move_package::tests::check(session, parts, &exported).await;
        crate::store_actor::move_in_tests::out_and_back(session, parts, &exported).await;
        who_wrote_each_reply(session, parts, &exported).await;
    }
    Some(exported)
}

/// Exports `session` once more with the switch for `reply_model` the other way round than in this
/// build. Nothing else differs from `exported`, and where the fact is served, it is there for each
/// reply whose row names a model, and travels like the others.
async fn who_wrote_each_reply<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    exported: &[NeutralMessage],
) {
    let _other = ServedModel::set(!broca_protocol::REPLY_MODEL_SERVED);
    let newest = Served::of(session).newest;
    let other = neutral_messages(session, parts, 0, newest, &unread()).await;
    let other = other.unwrap();
    same_as_read(session, parts, &other).await;
    there_and_back(session, &other).await;
    let without = |messages: &[NeutralMessage]| {
        let mut messages = messages.to_vec();
        for message in &mut messages {
            message.facts.remove("reply_model");
        }
        messages
    };
    assert_eq!(without(&other), without(exported));
    let served = match broca_protocol::REPLY_MODEL_SERVED {
        true => exported,
        false => &other,
    };
    for message in served {
        let row = session.entries(message.entry.ordinal, 1).await.unwrap();
        let facts = row[0].state.facts.as_ref().unwrap();
        let model = broca_neutral::reply_model(&row[0].message, facts);
        let model = model.filter(|_| message.listed && facts.no_display_facts != Some(true));
        assert_eq!(
            message.facts.get("reply_model").cloned(),
            model.map(|model| json!(model)),
            "message {}",
            message.entry.ordinal
        );
    }
}

/// The facts are the members of `session.read`, under the names of the entry's parts.
async fn same_as_read<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    exported: &[NeutralMessage],
) {
    let key = broca_protocol::BindIdentity::new("/project", "store", "s1");
    let Served { first, newest } = Served::of(session);
    let mut from = first;
    while from <= newest {
        let mut request = crate::serve::SessionReadRequest::new(key.clone(), Some(from), None);
        request.include_display_facts = true;
        request.include_rich_ui = true;
        request.include_reply_method = true;
        let page = crate::store_read::serve_view(session, parts, &request);
        let page = page.await.unwrap();
        for read in &page.messages {
            let message = &exported[(read.ordinal - first) as usize];
            let entry = &message.entry;
            assert_eq!(
                (entry.ordinal, &entry.mid),
                (read.ordinal, &read.mid),
                "the message itself"
            );
            if !message.listed {
                assert!(message.facts.is_empty());
                continue;
            }
            let mut read = json!(read);
            let ordinal = entry.ordinal;
            for own in [
                "message",
                "ordinal",
                "mid",
                "role",
                "digest",
                "part_digests",
            ] {
                read.as_object_mut().unwrap().remove(own);
            }
            let read = read.to_string();
            let mut read: Value =
                serde_json::from_str(&read.replace(&format!("\"m{}#", ordinal - 1), "\"")).unwrap();
            // A block without a part has no key.
            if let Some(Value::Array(keys)) = read.get_mut("part_keys") {
                let blocks = &message.results;
                keys.retain(|key| {
                    let part = |part: &cortexkit_role_compaction::part::Part| key == &part.id;
                    entry.parts.iter().any(part) || !blocks.is_empty()
                });
            }
            let stored = &session.entries(ordinal, 1).await.unwrap()[0].state.facts;
            let came_in = stored.as_ref().unwrap().imported_display.is_some();
            for (name, value) in read.as_object().unwrap() {
                // A read says of a call or notice that came in only what every row can say.
                let says_less = ["tool_calls", "tool_times", "notices"].contains(&name.as_str());
                if name == "part_orders" || came_in && says_less {
                    continue;
                }
                assert_eq!(
                    message.facts.get(name),
                    Some(value),
                    "{name} of message {ordinal}"
                );
            }
            let orders = read["part_orders"].as_array().map_or(0, Vec::len);
            let own = message
                .facts
                .get("part_orders")
                .map_or(0, |orders| orders.as_array().unwrap().len());
            // Only the converter knows the orders of a row that came in.
            assert!(
                came_in || own == orders.min(entry.parts.len()),
                "orders of {ordinal}"
            );
        }
        from = page.messages.last().unwrap().ordinal + 1;
    }
}

/// The messages are the entries, but for what a move has to know better.
async fn same_as_entries<B: SessionBackend>(session: &Session<B>, exported: &[NeutralMessage]) {
    let entries = match crate::store_entries::all_entries(session).await {
        Ok(entries) => entries,
        // Only a session on the current compaction contract serves its entries to anyone.
        Err(error) => {
            assert!(!crate::store_entries::on_contract(session), "{error}");
            return;
        }
    };
    for (entry, message) in entries.iter().zip(exported) {
        let row = session.entries(entry.ordinal, 1).await.unwrap().remove(0);
        if row
            .state
            .facts
            .is_some_and(|facts| facts.imported_display.is_some())
        {
            // `session.entries` says less of a row that came in than the converter does.
            continue;
        }
        let stored = row.message;
        let mut expected = entry.clone();
        if stored.role == Role::Tool {
            expected.role = NeutralRole::User;
        }
        let mut entry = message.entry.clone();
        for (expected, part) in expected.parts.iter_mut().zip(&mut entry.parts) {
            if let (PartBody::Tool(expected), PartBody::Tool(tool)) =
                (&mut expected.body, &mut part.body)
            {
                // `session.entries` calls some failed results completed, and an ended call
                // without a result running.
                if tool.status == ToolStatus::Error {
                    expected.status = ToolStatus::Error;
                }
            }
            expected.digest = part.digest.clone();
        }
        expected.digest = entry.digest.clone();
        assert_eq!(entry, expected);
    }
}

/// The signatures' model, and the kind of request that takes them back.
pub(crate) async fn signed_by<B: SessionBackend>(
    session: &Session<B>,
    exported: &[NeutralMessage],
) -> Signatures {
    let newest = exported.iter().rev().find(|m| !m.signatures.is_empty());
    let Some(newest) = newest else {
        return Signatures::Drop;
    };
    let made_by = &newest.signatures[0].signature;
    let model = ModelHandle::new(made_by.provider.as_str(), made_by.model.as_str());
    let mut form = SignatureForm::Anthropic;
    for block in &session
        .message(newest.entry.ordinal)
        .await
        .unwrap()
        .unwrap()
        .content
    {
        form = match block {
            ContentBlock::RedactedReasoning {
                provider_format: Some(format),
                ..
            } => match format {
                EncryptedReasoningFormat::OpenAiResponses => SignatureForm::OpenAiResponses,
                EncryptedReasoningFormat::OpenAiResponsesChatgpt => {
                    SignatureForm::OpenAiResponsesChatgpt
                }
                EncryptedReasoningFormat::OpenRouter => SignatureForm::OpenRouter,
            },
            ContentBlock::ToolCall(call) if call.thought_signature.is_some() => {
                SignatureForm::Gemini
            }
            ContentBlock::TextWithState { provider_state, .. }
                if provider_state.format == TextProviderFormat::Gemini =>
            {
                SignatureForm::Gemini
            }
            _ => continue,
        };
    }
    Signatures::Keep { model, form }
}

/// Encode the entries with the contract's own encoder, which checks them, and read them back.
pub(crate) fn encoded(entries: Vec<harness_move::Entry>) -> Vec<harness_move::Entry> {
    let mut media = BTreeMap::new();
    for part in entries.iter().flat_map(|entry| &entry.parts) {
        match part {
            PackagePart::File(file) => {
                media.insert(file.media_ref.clone(), file.bytes);
            }
            PackagePart::Tool(tool) => {
                for file in tool.attachments.iter().flatten() {
                    if let Attachment::File(file) = file {
                        media.insert(file.media_ref.clone(), file.bytes);
                    }
                }
                for file in tool.output_parts.iter().flatten() {
                    if let ResultPart::File(file) = file {
                        media.insert(file.media_ref.clone(), file.bytes);
                    }
                }
            }
            _ => {}
        }
    }
    let last = entries.last().unwrap();
    let model = harness_move::Model::new("provider".into(), "model".into());
    let source = harness_move::Source::new("runner".into(), "broca".into(), "s".into(), model);
    let through = harness_move::Through::new(last.source_mid.clone(), last.source_entry);
    let totals = MediaTotals::new(media.len() as u64, media.values().sum());
    let count = entries.len() as u64;
    let header = Header::new("package".into(), source, through, count, totals, 1);
    let mut encoder = Encoder::new(Vec::new(), header).unwrap();
    for entry in &entries {
        encoder.write_entry(entry).unwrap();
    }
    let bytes = encoder.finish().unwrap();
    let mut decoder = Decoder::new(bytes.as_slice()).unwrap();
    let read = entries.into_iter().map(|sent| {
        let entry = decoder.next_entry().unwrap().unwrap().entry;
        assert_eq!(entry, sent);
        entry
    });
    let read = read.collect();
    decoder.finish().unwrap();
    read
}

pub(crate) fn take_in(messages: Vec<NeutralMessage>, signatures: Signatures) -> Converted {
    let options = Options {
        first: 41,
        tag_before: 7,
        results: Results::OwnRow {
            id: &mut |row, _| format!("xmove.{row}"),
        },
        signatures,
        unstored: Unstored::LeaveOut,
    };
    convert(messages, options).unwrap_or_else(|error| panic!("{error}"))
}

async fn there_and_back<B: SessionBackend>(session: &Session<B>, exported: &[NeutralMessage]) {
    let signatures = signed_by(session, exported).await;
    let entries = encoded(to_package(exported).unwrap());
    let arrived = from_package(entries, &|_| unread()).unwrap();
    let page = take_in(arrived, signatures.clone());
    let back = restore_source(&page.rows, &page.places).unwrap();
    assert_eq!(back.len(), exported.len());
    for ((back, exported), place) in back.iter().zip(exported).zip(&page.places.messages) {
        let left_out: BTreeSet<_> = place
            .parts
            .iter()
            .filter(|part| part.block.is_none())
            .map(|part| part.part.as_str())
            .collect();
        for left in page
            .left_out
            .iter()
            .filter(|left| left.source == place.source)
        {
            assert!(left.attachment.is_none(), "{left:?}");
            assert!(left_out.contains(left.part.as_str()), "{left:?}");
        }
        let signed: BTreeSet<_> = place
            .parts
            .iter()
            .filter(|part| part.signed)
            .map(|part| part.part.as_str())
            .collect();
        if let Signatures::Keep { model, .. } = &signatures {
            for given in &exported.signatures {
                let signature = &given.signature;
                let own = signature.provider == model.provider_module_id
                    && signature.model == model.model_id;
                assert_eq!(signed.contains(given.part.as_str()), own, "{given:?}");
            }
        }
        assert_eq!(
            *back,
            arrives(exported, &left_out, &signed),
            "{}",
            place.mid
        );
    }
}

/// What an exported message is after it moved. Every line here is something that a move changes.
fn arrives(
    exported: &NeutralMessage,
    left_out: &BTreeSet<&str>,
    signed: &BTreeSet<&str>,
) -> NeutralMessage {
    let mut message = exported.clone();
    let facts = &mut message.facts;
    let entry = &mut message.entry;
    // The other session counts its own numbers.
    message.tag_base = None;
    entry.numbers_unknown = false;
    // These are about requests that this session sent.
    (entry.usage, entry.generated_under) = (None, None);
    // The entry's finish time is the fact's.
    entry.completed_at = None;
    if let Some(notice) = &mut entry.notice {
        notice.template = None;
    }
    // A module sent the message for the person. Sessions from before the current compaction contract
    // don't record that as a notice's origin, and the other session does.
    let sender = facts.get("sender").and_then(Value::as_str);
    let is_notice = facts.get("notice") == Some(&json!(true));
    let is_user = entry.role == NeutralRole::User;
    if let Some(sender) = sender.filter(|_| is_user && (is_notice || entry.speaks_for.is_none())) {
        let origin = entry
            .notice
            .get_or_insert_with(|| NoticeOrigin::new(sender));
        origin.keep = facts.get("keep") == Some(&json!(true));
    }
    let own_note = entry.notice.is_some() && !facts.contains_key("sender");
    if own_note {
        // A note that this runner wrote has no sender that anyone else knows.
        entry.notice = None;
    }

    // Positions without gaps.
    entry
        .parts
        .retain(|part| !left_out.contains(part.id.as_str()));
    message
        .signatures
        .retain(|s| signed.contains(s.part.as_str()));
    let slots = entry.parts.len() + message.results.len();
    let taken: Vec<_> = message.results.iter().map(|place| place.index).collect();
    let mut free = (0..slots).filter(|at| !taken.contains(at));
    let mut new = BTreeMap::new();
    for part in &entry.parts {
        new.insert(part.id.clone(), free.next().unwrap().to_string());
    }
    let number = |item: &Value| item["part"].as_u64().map(|part| part.to_string());
    let mut hosts = Vec::new();
    let mut calls = 0;
    for part in &mut entry.parts {
        let id = new[&part.id].clone();
        let old = std::mem::replace(&mut part.id, id);
        part.tag = None;
        match &mut part.body {
            PartBody::Text { .. } if own_note => hosts.push(json!({"part": part.id})),
            PartBody::Reasoning { text, text_bytes } => {
                if text.as_ref().is_some_and(|text| text.is_empty()) {
                    *text = None;
                }
                // The summary of an item that keeps its payload is the part's own words.
                let summaries = facts.get_mut("reasoning_summaries");
                let summaries = summaries.and_then(Value::as_array_mut);
                if let Some(summaries) = summaries.filter(|_| part.seal == Seal::Encrypted) {
                    let own = |item: &Value| number(item).as_ref() == Some(&old);
                    if let Some(at) = summaries.iter().position(own) {
                        if signed.contains(old.as_str()) {
                            let words = summaries.remove(at)["text"].as_str().unwrap().to_owned();
                            *text_bytes = Some(words.len() as u64);
                            *text = Some(words.into());
                        }
                    }
                }
            }
            PartBody::Tool(tool) => {
                // How a ride was rendered is told beside the converted rows.
                let rides = tool.delivered().unwrap_or_default().iter();
                let rides = rides.map(|ride| {
                    Delivered::new(&ride.sender, ride.text.clone().expect("a full text"))
                });
                tool.set_delivered(rides.collect());
                calls += 1;
                if tool.output.is_none() {
                    let times = facts.get_mut("tool_times").and_then(Value::as_array_mut);
                    let time = times.unwrap()[calls - 1].as_object_mut().unwrap();
                    if time.get("unanswered") == Some(&json!("interrupted")) {
                        time.remove("unanswered");
                    }
                }
            }
            _ => {}
        }
        if !signed.contains(old.as_str()) {
            part.seal = Seal::None;
        } else if matches!(part.body, PartBody::Text { .. }) {
            // `session.entries` says nothing of a signed text, and a row that came in does.
            part.seal = Seal::Signed;
        }
        part.digest = body_digest(part.seal.clone(), &part.body);
    }
    for medium in &mut message.media {
        medium.part = new[&medium.part].clone();
    }
    for form in &mut message.result_forms {
        form.part = new[&form.part].clone();
    }
    for signature in &mut message.signatures {
        signature.part = new[&signature.part].clone();
    }
    entry.digest = entry_digest(entry.role.clone(), entry.notice.as_ref(), &entry.parts);

    if !message.listed {
        return message;
    }
    if !hosts.is_empty() {
        facts.insert("host_parts".into(), hosts.into());
    }
    if let Some(Value::Array(orders)) = facts.get_mut("part_orders") {
        orders.retain(|order| new.contains_key(order["part"].as_str().unwrap()));
        for order in orders.iter_mut() {
            order["part"] = json!(new[order["part"].as_str().unwrap()]);
        }
        if orders.is_empty() {
            facts.remove("part_orders");
        }
    }
    if let Some(Value::Array(summaries)) = facts.get_mut("reasoning_summaries") {
        for summary in summaries.iter_mut() {
            let part: u64 = new[&number(summary).unwrap()].parse().unwrap();
            summary["part"] = json!(part);
        }
        if summaries.is_empty() {
            facts.remove("reasoning_summaries");
        }
    }
    let keys = (0..slots).map(|at| at.to_string());
    facts.insert("part_keys".into(), keys.collect());
    if entry.written_at == 0 {
        facts.insert("written_at".into(), json!(0));
    }
    // The call's part can say these.
    if let Some(Value::Array(times)) = facts.get_mut("tool_times") {
        let calls = entry.parts.iter().filter_map(|part| match &part.body {
            PartBody::Tool(tool) => Some(tool),
            _ => None,
        });
        for (time, tool) in times.iter_mut().zip(calls) {
            let time = time.as_object_mut().unwrap();
            let status = match tool.status {
                ToolStatus::Completed => "ok",
                ToolStatus::Denied => "denied",
                _ => "error",
            };
            let end = tool.output.as_ref().map(|_| json!(status));
            let end = time.get("unanswered").cloned().or(end);
            if time.get("outcome") == end.as_ref() {
                time.remove("outcome");
            }
            let bytes = tool.output.as_ref().map(|output| json!(output.len()));
            if time.get("output_bytes") == bytes.as_ref() {
                time.remove("output_bytes");
            }
        }
    }
    facts.entry("tool_calls").or_insert_with(|| json!([]));
    // A kept signature names the model that made it.
    if let Some(signed) = message.signatures.first() {
        let made_by = &signed.signature;
        let model = json!({"provider": made_by.provider, "model": made_by.model});
        facts.insert("reply_model".into(), model);
    }
    message
}
