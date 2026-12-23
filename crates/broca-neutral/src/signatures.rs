//! What a provider signed or encrypted, and where a stored block keeps it.
//!
//! A provider refuses a signature that another model made, even another one of its own. So a
//! message in use keeps a signature only while its chat goes on with exactly the provider and
//! model that made it. The words a person can read stay in every case.
//!
//! A neutral signature carries the provider's own text in base64. What that text is depends on the
//! provider, and each kind has its own place in a stored block. The provider's name doesn't tell
//! the kinds apart, since OpenAI has two for one name, so the caller says which one its requests
//! use ([`SignatureForm`]).

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use broca_protocol::content::{
    ContentBlock, EncryptedReasoningFormat, Message, TextProviderFormat, TextProviderState,
    ToolCall,
};
use broca_protocol::request::ModelHandle;
use cortexkit_role_compaction::part::{Part, PartBody, Seal};
use cortexkit_role_llm_runner::harness_move::Signature;
use serde_json::value::RawValue;
use serde_json::{json, Value};

/// A signature and the part it belongs to.
#[derive(Clone, Debug, PartialEq)]
pub struct PartSignature {
    pub part: String,
    /// The provider and exact model that made it, and the provider's text in standard base64.
    pub signature: Signature,
}

/// What becomes of the signatures.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Signatures {
    /// None is stored, for messages that no model is sent again.
    Drop,
    /// A signature is stored if `model` made it and the requests in `form` can send it back.
    /// Every other one is dropped, and so is one whose text isn't what its provider sends.
    Keep {
        /// The provider and exact model that the chat goes on with.
        model: ModelHandle,
        form: SignatureForm,
    },
}

/// The kind of requests that a chat goes on with. It says what a signature's text is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SignatureForm {
    /// The `signature` of a thinking block, or the `data` of a redacted one, on every service
    /// that serves Anthropic's models.
    Anthropic,
    /// The `thoughtSignature` of a thought, a function call or a text.
    Gemini,
    /// The same through Google's Code Assist.
    GoogleCodeAssist,
    /// OpenAI's whole reasoning item as a JSON object.
    OpenAiResponses,
    /// The same with a ChatGPT sign-in.
    OpenAiResponsesChatgpt,
    /// OpenRouter's `reasoning_details` as a JSON array.
    OpenRouter,
}

impl SignatureForm {
    fn text_format(self) -> Option<TextProviderFormat> {
        match self {
            Self::Gemini => Some(TextProviderFormat::Gemini),
            Self::GoogleCodeAssist => Some(TextProviderFormat::GoogleCodeAssist),
            _ => None,
        }
    }
}

/// A signature's text in the stored block of its part.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Stored {
    /// Beside the words of a reasoning block.
    Beside(String),
    /// Instead of the words, in a block that has no place for them.
    Alone(String, Option<EncryptedReasoningFormat>),
    Call(String),
    Text(TextProviderState),
}

impl Stored {
    pub fn seal(&self) -> Seal {
        match self {
            Self::Alone(_, Some(_)) => Seal::Encrypted,
            _ => Seal::Signed,
        }
    }

    /// Whether the block has no place for the words that were shown with it.
    pub fn hides_words(&self) -> bool {
        matches!(self, Self::Alone(_, Some(_)))
    }
}

impl Signatures {
    /// How the stored block of `part` keeps `signature`, or `None` when it is dropped.
    pub(crate) fn keep(&self, part: &Part, signature: &Signature) -> Option<Stored> {
        let Self::Keep { model, form } = self else {
            return None;
        };
        if signature.provider != model.provider_module_id || signature.model != model.model_id {
            return None;
        }
        let text = String::from_utf8(STANDARD.decode(&signature.data).ok()?).ok()?;
        stored(*form, &part.body, text)
    }
}

fn stored(form: SignatureForm, body: &PartBody, text: String) -> Option<Stored> {
    if text.is_empty() {
        return None;
    }
    let signs_calls = form.text_format();
    match body {
        PartBody::Reasoning {
            text: words,
            text_bytes,
        } => Some(match form {
            SignatureForm::Anthropic | SignatureForm::Gemini | SignatureForm::GoogleCodeAssist => {
                // Without words and without their length, the provider withheld them.
                if words.is_none() && text_bytes.is_none() {
                    Stored::Alone(text, None)
                } else {
                    Stored::Beside(text)
                }
            }
            SignatureForm::OpenAiResponses if is_reasoning_item(&text) => {
                Stored::Alone(text, Some(EncryptedReasoningFormat::OpenAiResponses))
            }
            SignatureForm::OpenAiResponsesChatgpt if is_reasoning_item(&text) => {
                Stored::Alone(text, Some(EncryptedReasoningFormat::OpenAiResponsesChatgpt))
            }
            SignatureForm::OpenRouter => {
                let details = serde_json::from_str::<Vec<&RawValue>>(&text).ok()?;
                // Spaces around the array would be lost when it is read back.
                if details.is_empty() || text.trim() != text {
                    return None;
                }
                let words = words.as_ref().map_or("", |words| words.as_str());
                // The details stay as they were written: the array is put in as text.
                let envelope = format!(
                    r#"{{"reasoning":{},"reasoning_details":{text}}}"#,
                    json!(words)
                );
                Stored::Alone(envelope, Some(EncryptedReasoningFormat::OpenRouter))
            }
            _ => return None,
        }),
        PartBody::Tool(_) => signs_calls.map(|_| Stored::Call(text)),
        PartBody::Text { .. } => signs_calls.map(|format| {
            Stored::Text(TextProviderState {
                format,
                data: json!({ "thoughtSignature": text }).to_string(),
            })
        }),
        _ => None,
    }
}

/// Whether OpenAI takes `text` back. It wants the encrypted content together with its item's id.
fn is_reasoning_item(text: &str) -> bool {
    let given = |value: &Value| value.as_str().is_some_and(|text| !text.is_empty());
    serde_json::from_str::<Value>(text).is_ok_and(|item| {
        item["type"] == "reasoning"
            && given(&item["id"])
            && item["summary"].is_array()
            && given(&item["encrypted_content"])
    })
}

/// The stored form of `block` with its signature. Its words have been stored elsewhere if the
/// block has no place for them.
pub(crate) fn seal_block(block: ContentBlock, stored: Stored) -> ContentBlock {
    match (block, stored) {
        (ContentBlock::Reasoning { text, .. }, Stored::Beside(signature)) => {
            ContentBlock::Reasoning {
                text,
                signature: Some(signature.into()),
            }
        }
        (
            ContentBlock::Reasoning { .. } | ContentBlock::RedactedReasoning { .. },
            Stored::Alone(data, provider_format),
        ) => ContentBlock::RedactedReasoning {
            data: data.into(),
            provider_format,
        },
        (ContentBlock::ToolCall(call), Stored::Call(signature)) => {
            ContentBlock::ToolCall(ToolCall {
                thought_signature: Some(signature),
                ..call
            })
        }
        (ContentBlock::Text { text }, Stored::Text(provider_state)) => {
            ContentBlock::TextWithState {
                text,
                provider_state,
            }
        }
        // `stored` picks the form by the part that made the block.
        (block, _) => block,
    }
}

/// Whether the words of `block` stand in the facts of its message, because a provider's text
/// takes their place.
pub(crate) fn hides_words(block: &ContentBlock) -> bool {
    matches!(
        block,
        ContentBlock::RedactedReasoning { data, provider_format: Some(_) } if !data.is_empty()
    )
}

/// The signature that `block` of `message` keeps. `Err` when the stored message doesn't say
/// which model made it, or the stored text isn't one that this crate wrote.
pub(crate) fn of_block(
    message: &Message,
    block: &ContentBlock,
) -> Result<Option<Signature>, &'static str> {
    let text = match block {
        ContentBlock::Reasoning {
            signature: Some(signature),
            ..
        } => signature.as_str().to_owned(),
        ContentBlock::RedactedReasoning {
            data,
            provider_format: Some(EncryptedReasoningFormat::OpenRouter),
        } => {
            #[derive(serde::Deserialize)]
            struct Envelope<'a> {
                #[serde(borrow)]
                reasoning_details: &'a RawValue,
            }
            serde_json::from_str::<Envelope<'_>>(data)
                .map_err(|_| "stored reasoning details can't be read")?
                .reasoning_details
                .get()
                .to_owned()
        }
        ContentBlock::RedactedReasoning { data, .. } if !data.is_empty() => {
            data.as_str().to_owned()
        }
        ContentBlock::ToolCall(ToolCall {
            thought_signature: Some(signature),
            ..
        }) => signature.clone(),
        ContentBlock::TextWithState { provider_state, .. } => {
            serde_json::from_str::<Value>(&provider_state.data)
                .ok()
                .and_then(|state| Some(state.get("thoughtSignature")?.as_str()?.to_owned()))
                .ok_or("a text's stored provider state isn't a signature")?
        }
        _ => return Ok(None),
    };
    let model = message
        .origin
        .as_ref()
        .ok_or("a stored signature doesn't name the model that made it")?;
    Ok(Some(Signature::new(
        model.provider_module_id.clone(),
        model.model_id.clone(),
        STANDARD.encode(text),
    )))
}

/// The signature of `block` as another program can use it: the provider's own text, under the
/// model that made it. `None` when the stored message doesn't name that model, and for an OpenAI
/// reasoning item without its id, because OpenAI takes neither back. What OpenAI keeps beside a
/// text or a call isn't a signature.
pub fn provider_signature(message: &Message, block: &ContentBlock) -> Option<Signature> {
    use EncryptedReasoningFormat::{OpenAiResponses, OpenAiResponsesChatgpt};
    if let ContentBlock::RedactedReasoning {
        data,
        provider_format: Some(OpenAiResponses | OpenAiResponsesChatgpt),
    } = block
    {
        if !is_reasoning_item(data) {
            return None;
        }
    }
    of_block(message, block).ok().flatten()
}

/// How `block` is sealed, as a compaction provider reads it.
pub(crate) fn seal_of(block: &ContentBlock) -> Seal {
    match block {
        ContentBlock::RedactedReasoning {
            data,
            provider_format,
        } if !data.is_empty() => match provider_format {
            Some(_) => Seal::Encrypted,
            None => Seal::Signed,
        },
        ContentBlock::Reasoning {
            signature: Some(_), ..
        }
        | ContentBlock::TextWithState { .. } => Seal::Signed,
        ContentBlock::ToolCall(call) if call.thought_signature.is_some() => Seal::Signed,
        _ => Seal::None,
    }
}
