//! A chat that goes on with the model that signed its messages keeps the signatures byte for byte.
//! With any other model they are dropped. The readable text stays in both cases.

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use broca_protocol::content::{EncryptedReasoningFormat, TextProviderFormat};
use broca_protocol::request::ModelHandle;

use super::generated::{chat, Dice};
use super::*;
use crate::{restore_source, Converted, Signature, SignatureForm};

fn signed(part: &str, model: &str, text: &str) -> PartSignature {
    PartSignature {
        part: part.into(),
        signature: Signature::new("provider".into(), model.into(), STANDARD.encode(text)),
    }
}

fn keep(form: SignatureForm) -> Signatures {
    Signatures::Keep {
        model: ModelHandle::new("provider", "model"),
        form,
    }
}

fn page(messages: Vec<NeutralMessage>, signatures: Signatures) -> Converted {
    try_page(messages, signatures).unwrap_or_else(|error| panic!("{error}"))
}

fn try_page(
    messages: Vec<NeutralMessage>,
    signatures: Signatures,
) -> Result<Converted, ConvertError> {
    let options = Options {
        first: messages[0].entry.ordinal,
        tag_before: 0,
        results: Results::OwnRow {
            id: &mut |row, mid| format!("results-{row}-{mid}"),
        },
        signatures,
        unstored: Unstored::Refuse,
    };
    convert(messages, options)
}

fn thought(id: &str, words: Option<&str>, text_bytes: Option<u64>) -> Part {
    let text = words.map(Into::into);
    Part::new(id, PartBody::Reasoning { text, text_bytes })
}

fn words_of(message: &NeutralMessage) -> Vec<Option<String>> {
    let parts = message.entry.parts.iter();
    parts
        .filter_map(|part| match &part.body {
            PartBody::Reasoning { text, .. } => Some(text.as_ref().map(ToString::to_string)),
            _ => None,
        })
        .collect()
}

/// The provider's texts in the stored blocks.
fn stored(row: &Row) -> Vec<String> {
    let blocks = row.message.content.iter();
    blocks
        .filter_map(|block| match block {
            ContentBlock::Reasoning { signature, .. } => signature.as_ref().map(|s| s.to_string()),
            ContentBlock::RedactedReasoning { data, .. } if !data.is_empty() => {
                Some(data.to_string())
            }
            ContentBlock::ToolCall(call) => call.thought_signature.clone(),
            ContentBlock::TextWithState { provider_state, .. } => Some(provider_state.data.clone()),
            _ => None,
        })
        .collect()
}

/// The signatures that come back, decoded.
fn back(page: &Converted) -> Vec<(String, String)> {
    let messages = restore_source(&page.rows, &page.places).unwrap();
    let signatures = messages.into_iter().flat_map(|message| message.signatures);
    signatures
        .map(|signed| {
            let text = STANDARD.decode(signed.signature.data).unwrap();
            (signed.part, String::from_utf8(text).unwrap())
        })
        .collect()
}

#[test]
fn a_thought_keeps_its_signature_for_the_same_model_only() {
    // The signature is base64 already, and is never decoded.
    let signature = "EqQBCkYIBxgCKkB+/w==";
    let mut reply = row(
        1,
        0,
        Role::Assistant,
        vec![
            call("0", done("a", "x")).with_tag(1),
            thought("1", Some("look it up"), Some(10)).with_seal(Seal::Signed),
            thought("2", None, Some(0)),
            thought("3", None, None),
        ],
    );
    reply.results_inline = true;
    reply.signatures = vec![
        signed("3", "model", "withheld"),
        signed("1", "model", signature),
        signed("2", "model", "no words"),
    ];
    let kept = page(vec![reply.clone()], keep(SignatureForm::Anthropic));
    assert_eq!(stored(&kept.rows[0]), [signature, "no words", "withheld"]);
    assert_eq!(
        kinds(&kept.rows[0]),
        ["call", "reasoning", "reasoning", "redacted"]
    );
    assert_eq!(
        kept.rows[0].message.origin,
        Some(ModelHandle::new("provider", "model"))
    );
    let positions = [("2", signature), ("3", "no words"), ("4", "withheld")];
    let expected = positions.map(|(part, text)| (part.to_owned(), text.to_owned()));
    assert_eq!(back(&kept), expected);
    let signed_parts: Vec<_> = kept.places.messages[0]
        .parts
        .iter()
        .map(|p| p.signed)
        .collect();
    assert_eq!(signed_parts, [false, true, true, true]);
    let read = crate::restore(&kept.rows).unwrap();
    assert_eq!(read[0].entry.parts[1].seal, Seal::Signed);

    // Another model of the same provider, and another provider with a model of that name.
    let mut others = reply.clone();
    for signed in &mut others.signatures {
        signed.signature.model = "model-2".into();
    }
    let mut elsewhere = reply.clone();
    for signed in &mut elsewhere.signatures {
        signed.signature.provider = "provider-2".into();
    }
    let plain = page(vec![reply], Signatures::Drop);
    for other in [others, elsewhere] {
        let dropped = page(vec![other], keep(SignatureForm::Anthropic));
        assert_eq!(stored(&dropped.rows[0]), Vec::<String>::new());
        assert_eq!(dropped.rows[0].message, plain.rows[0].message);
        assert_eq!(dropped.rows[0].message.origin, None);
        assert_eq!(dropped.places, plain.places);
        let source = restore_source(&dropped.rows, &dropped.places).unwrap();
        assert_eq!(
            words_of(&source[0]),
            [Some("look it up".to_owned()), None, None]
        );
    }
}

/// The next request needs the model that made the signature, so what else names a model gives way.
/// Without a signature, the reply's recorded model counts, and not the maker of a dropped one.
#[test]
fn a_kept_signature_decides_which_model_a_reply_names() {
    let mut reply = row(
        1,
        0,
        Role::Assistant,
        vec![thought("0", Some("look it up"), Some(10))],
    );
    reply.signatures = vec![signed("0", "model", "x")];
    let recorded = json!({"provider": "example-provider", "model": "another"});
    let maker = json!({"provider": "provider", "model": "model"});
    for told in [None, Some(&recorded)] {
        let mut reply = reply.clone();
        if let Some(told) = told {
            set(&mut reply, json!({ "reply_model": told }));
        }
        let kept = page(vec![reply.clone()], keep(SignatureForm::Anthropic));
        assert_eq!(
            kept.rows[0].message.origin,
            Some(ModelHandle::new("provider", "model"))
        );
        let read = crate::restore(&kept.rows).unwrap();
        assert_eq!(read[0].facts["reply_model"], maker);

        let dropped = page(vec![reply], Signatures::Drop);
        let read = crate::restore(&dropped.rows).unwrap();
        assert_eq!(read[0].facts.get("reply_model"), told);
    }
}

/// Normalizing gives a signed reply the fact that its signature says. A row takes the signature's
/// model all the same if the fact names another one: a request sends the thinking back only to the
/// model in the origin, and any other model's provider refuses it.
#[test]
fn a_row_names_the_signatures_model_beside_another_fact() {
    let mut reply = row(
        1,
        0,
        Role::Assistant,
        vec![thought("0", Some("look it up"), Some(10))],
    );
    reply.signatures = vec![signed("0", "model", "x")];
    let form = keep(SignatureForm::Anthropic);
    let mut reply = crate::normalize(reply, &form).unwrap();
    set(
        &mut reply,
        json!({"reply_model": {"provider": "example-provider", "model": "another"}}),
    );
    let page = [reply];
    let mut answers = Answers::of(&page).unwrap();
    let stored = encode_row(&page, 0, &mut answers, &form, true).unwrap();
    let origin = Some(ModelHandle::new("provider", "model"));
    assert_eq!(stored.message.origin, origin);
}

#[test]
fn gemini_signs_thoughts_calls_and_texts() {
    let mut reply = row(
        1,
        0,
        Role::Assistant,
        vec![
            thought("0", None, None),
            text("1", "Here.").with_tag(1),
            call("a", running("a")).with_tag(2),
        ],
    );
    reply.signatures = vec![
        signed("0", "model", "one"),
        signed("1", "model", "two \"quoted\""),
        signed("a", "model", "three"),
    ];
    for (form, format) in [
        (SignatureForm::Gemini, TextProviderFormat::Gemini),
        (
            SignatureForm::GoogleCodeAssist,
            TextProviderFormat::GoogleCodeAssist,
        ),
    ] {
        let kept = page(vec![reply.clone()], keep(form));
        assert_eq!(
            stored(&kept.rows[0]),
            ["one", r#"{"thoughtSignature":"two \"quoted\""}"#, "three"]
        );
        let ContentBlock::TextWithState { provider_state, .. } = &kept.rows[0].message.content[1]
        else {
            panic!("the text keeps its signature");
        };
        assert_eq!(provider_state.format, format);
        let texts: Vec<_> = back(&kept).into_iter().map(|(_, text)| text).collect();
        assert_eq!(texts, ["one", "two \"quoted\"", "three"]);
        // A signed text still counts as one part.
        assert!(marks(&kept.rows[0]).get("part_numbers").is_none());
    }
    // Anthropic signs neither texts nor calls.
    let kept = page(vec![reply], keep(SignatureForm::Anthropic));
    assert_eq!(stored(&kept.rows[0]), ["one"]);
}

/// OpenCode stores one part for each summary of an OpenAI item. The first one has the item.
#[test]
fn an_openai_item_stays_whole_and_each_summary_readable() {
    let item = r#"{"type":"reasoning", "id":"rs_1", "summary":[{"type":"summary_text","text":"first"},{"type":"summary_text","text":"second"}], "encrypted_content":"gAAAA=", "status":null}"#;
    let mut reply = row(
        1,
        0,
        Role::Assistant,
        vec![
            thought("0", Some("first"), Some(5)).with_seal(Seal::Encrypted),
            thought("1", Some("second"), Some(6)).with_seal(Seal::Encrypted),
            text("2", "Done.").with_tag(1),
        ],
    );
    reply.signatures = vec![signed("0", "model", item)];
    let readable = [Some("first".to_owned()), Some("second".to_owned())];
    for (form, format) in [
        (
            SignatureForm::OpenAiResponses,
            EncryptedReasoningFormat::OpenAiResponses,
        ),
        (
            SignatureForm::OpenAiResponsesChatgpt,
            EncryptedReasoningFormat::OpenAiResponsesChatgpt,
        ),
    ] {
        let kept = page(vec![reply.clone()], keep(form));
        assert_eq!(kinds(&kept.rows[0]), ["redacted", "reasoning", "text"]);
        assert_eq!(stored(&kept.rows[0]), [item]);
        let ContentBlock::RedactedReasoning {
            provider_format, ..
        } = &kept.rows[0].message.content[0]
        else {
            panic!("the item stands alone");
        };
        assert_eq!(*provider_format, Some(format));
        assert_eq!(back(&kept), [("0".to_owned(), item.to_owned())]);
        let source = restore_source(&kept.rows, &kept.places).unwrap();
        assert_eq!(words_of(&source[0]), readable);
        assert!(source[0].facts.get("reasoning_summaries").is_none());
        // A reader gets the words as the block's summary, since the block has no place for them.
        let summaries = &kept.rows[0].facts.reasoning_summaries;
        assert_eq!(
            (summaries[0].part, summaries[0].text.as_str()),
            (0, "first")
        );
        assert_eq!(summaries.len(), 1);
    }

    // A runner that stores items whole serves the words as such a summary. They are the same.
    let mut served = reply.clone();
    served.entry.parts[0] = thought("0", None, None);
    set(
        &mut served,
        json!({"reasoning_summaries": [{"part": 0, "text": "first"}]}),
    );
    let form = keep(SignatureForm::OpenAiResponses);
    let one = page(vec![served], form.clone());
    let other = page(vec![reply.clone()], form.clone());
    assert_eq!(one.rows[0].facts, other.rows[0].facts);
    assert_eq!(one.rows[0].message, other.rows[0].message);

    let mut others = reply.clone();
    others.signatures[0].signature.model = "model-2".into();
    let dropped = page(vec![others], form.clone());
    assert_eq!(kinds(&dropped.rows[0]), ["reasoning", "reasoning", "text"]);
    assert_eq!(stored(&dropped.rows[0]), Vec::<String>::new());
    let source = restore_source(&dropped.rows, &dropped.places).unwrap();
    assert_eq!(words_of(&source[0]), readable);

    // OpenAI refuses the content of an item without its id, so such a text isn't kept.
    for broken in [
        "{",
        r#"{"type":"reasoning","summary":[],"encrypted_content":"x"}"#,
    ] {
        reply.signatures = vec![signed("0", "model", broken)];
        let dropped = page(vec![reply.clone()], form.clone());
        assert_eq!(stored(&dropped.rows[0]), Vec::<String>::new());
    }
    reply.signatures[0].signature.data = "not base64!".into();
    let dropped = page(vec![reply], form);
    assert_eq!(stored(&dropped.rows[0]), Vec::<String>::new());
}

#[test]
fn openrouter_details_come_back_as_they_were_written() {
    let details =
        r#"[ {"type":"reasoning.text", "text":"look", "n":1.0, "n2":10000000000000000000001} ]"#;
    let mut reply = row(
        1,
        0,
        Role::Assistant,
        vec![thought("0", Some("look \"up\""), Some(9))],
    );
    reply.signatures = vec![signed("0", "model", details)];
    let kept = page(vec![reply.clone()], keep(SignatureForm::OpenRouter));
    let envelope = &stored(&kept.rows[0])[0];
    let read: Value = serde_json::from_str(envelope).unwrap();
    assert_eq!(read["reasoning"], "look \"up\"");
    assert_eq!(read["reasoning_details"][0]["type"], "reasoning.text");
    assert_eq!(back(&kept), [("0".to_owned(), details.to_owned())]);
    // Reading back takes the array out of its envelope, so spaces around it would be lost.
    for unusable in [
        "[]".to_owned(),
        format!(" {details}"),
        format!("{details}\n"),
    ] {
        reply.signatures = vec![signed("0", "model", &unusable)];
        let dropped = page(vec![reply.clone()], keep(SignatureForm::OpenRouter));
        assert_eq!(stored(&dropped.rows[0]), Vec::<String>::new());
    }
}

#[test]
fn a_signature_must_name_one_part_and_only_a_reply_keeps_one() {
    let mut message = row(1, 0, Role::User, vec![text("0", "words").with_tag(1)]);
    message.signatures = vec![signed("0", "model", "x")];
    let kept = page(vec![message.clone()], keep(SignatureForm::Gemini));
    assert_eq!(stored(&kept.rows[0]), Vec::<String>::new());
    message.signatures = vec![signed("1", "model", "x")];
    let signatures = keep(SignatureForm::Gemini);
    let refused = crate::normalize(message.clone(), &signatures).unwrap_err();
    assert!(refused.to_string().contains("signature"));
    message.signatures = vec![signed("0", "model", "x"), signed("0", "model", "y")];
    let refused = crate::normalize(message, &signatures).unwrap_err();
    assert!(refused.to_string().contains("two signatures"));
}

/// Signed parts among calls, results and texts of any kind: normalizing again changes nothing,
/// and the page comes back.
#[test]
fn a_generated_chat_keeps_its_signatures() {
    let mut dice = Dice(0x1312_2026);
    let (mut kept, mut pages) = (0, 0);
    for _ in 0..600 {
        let mut messages = chat(&mut dice, false);
        for message in &mut messages {
            let parts = message.entry.parts.iter();
            let reasoning = parts.filter(|part| matches!(part.body, PartBody::Reasoning { .. }));
            let ids: Vec<_> = reasoning.map(|part| part.id.clone()).collect();
            for id in ids {
                let model = if dice.one_in(3) { "model-2" } else { "model" };
                let item = format!(
                    r#"{{"type":"reasoning","id":"rs_{id}","summary":[],"encrypted_content":"x"}}"#
                );
                message.signatures.push(signed(&id, model, &item));
            }
        }
        let forms = [SignatureForm::Anthropic, SignatureForm::OpenAiResponses];
        for signatures in forms.map(keep) {
            for message in &messages {
                let one = crate::normalize(message.clone(), &signatures).unwrap();
                assert_eq!(crate::normalize(one.clone(), &signatures).unwrap(), one);
                kept += one.signatures.len();
            }
            let given = messages.iter().flat_map(|message| &message.signatures);
            let given = given.filter(|signed| signed.signature.model == "model");
            // Some of the generated chats hold content that a row can't represent.
            if let Ok(page) = try_page(messages.clone(), signatures) {
                assert_eq!(back(&page).len(), given.count());
                pages += 1;
            }
        }
    }
    assert!(kept > 500 && pages > 500, "{kept} in {pages}");
}
