//! Canonical message + content-block types. The request `Prompt` and the
//! assembled assistant message share these blocks. Mirrors the Vercel
//! `LanguageModelV4` Prompt shape, adapted to subc-routed (client-executed)
//! tools. Serialized internally-tagged (`{"type": ...}`) so the wire is
//! self-describing and easy to read.

use cortexkit_role_llm_runner::serializer_profile::error_output;
use serde::{Deserialize, Serialize};

use crate::ids::{MessageId, ToolCallId};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    System,
    User,
    Assistant,
    Tool,
}

/// One message in a `Prompt` (`Vec<Message>`).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Message {
    pub role: Role,
    pub content: Vec<ContentBlock>,
    /// Template text delivered at its conversation position, never global instructions.
    /// Unsupported routes render it at user authority without changing the stored entry.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub turn_system: bool,
    /// A tool made callable by a mid-session plan change without rewriting the prefix tool list.
    /// Only the request view carries the provider-native declaration.
    #[serde(skip)]
    pub tool_addition: Option<crate::tool_addition::ToolAddition>,
    /// Number of leading content blocks that form a caller-declared cacheable prefix.
    ///
    /// This render metadata stays beside the content it describes so queueing and replay retain
    /// the same marker boundary. Providers without intra-message cache markers ignore it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_prefix_blocks: Option<u32>,
    /// The model that PRODUCED this message — the producing `(provider, model)`, set on
    /// assistant messages, `None` for user/tool/system (and for any message whose origin
    /// is unknown). It is a per-message render INPUT, NOT request content: a renderer that
    /// echoes provider-signed state (Anthropic signed thinking) compares each assistant
    /// message's origin against the run's CURRENT model and strips signatures produced by a
    /// DIFFERENT model — echoing a cross-model signature is a hard provider error. Derived
    /// deterministically at replay from each episode's frozen run config (so it reproduces
    /// byte-identically on resume), so it never enters a request's rendered bytes and is
    /// skipped when absent (a message with no origin renders exactly as before).
    ///
    /// A reply that came with a chat from another harness can have a mark here instead
    /// ([`Message::show_reasoning_only`]). Whoever shows the model asks [`Message::made_by`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<crate::request::ModelHandle>,
    /// This message's durable position in the full, UNTRIMMED lineage-ordered prompt (0 for
    /// the first message, incrementing by one per message across all episodes). A stable
    /// per-message coordinate used by an external reduction transform to key its durable
    /// per-message state — NOT request content and NOT part of the rendered bytes.
    ///
    /// It is `#[serde(skip)]`: pure in-memory position metadata, RE-DERIVED by position every
    /// time a prompt is finalized (via [`stamp_ordinals`]), never persisted and never
    /// serialized into a request. So it can never drift and never affects cache/resume
    /// byte-identity (no renderer reads it; it is absent from the canonical bytes).
    ///
    /// DURABLE ONLY UNDER AN APPEND-ONLY PROMPT: the position is stable because the lineage
    /// prompt only ever grows at the end (the log is append-only; an incomplete turn is held
    /// out only at the tail; a fork copies the prefix verbatim). A FUTURE feature that edits
    /// or removes a mid-lineage message (a doctor-edit of an indeterminate turn, redaction,
    /// history surgery) would shift every later position and silently mis-key the transform's
    /// durable state — so such a feature MUST tombstone-in-place (preserve positions) or fork
    /// a new lineage, NEVER splice a message out.
    #[serde(skip)]
    pub ordinal: Option<u64>,
    /// The runner tags of this message's parts (see [`crate::tags`]). In-memory
    /// only, like `ordinal`: never serialized, so it never enters a rendered request or the
    /// bytes of a stored message, and ignored by equality. Replay attaches it from the log
    /// records that carry the tags, and reads from the store attach it from the row beside the
    /// message.
    #[serde(skip)]
    pub tags: crate::tags::TagSlot,
}

impl std::fmt::Debug for Message {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut message = f.debug_struct("Message");
        message
            .field("role", &self.role)
            .field("content", &self.content)
            .field("turn_system", &self.turn_system);
        // Requests without a tool addition retain the diagnostic shape used by replay comparisons.
        if self.tool_addition.is_some() {
            message.field("tool_addition", &self.tool_addition);
        }
        message
            .field("cache_prefix_blocks", &self.cache_prefix_blocks)
            .field("origin", &self.origin)
            .field("ordinal", &self.ordinal)
            .field("tags", &self.tags)
            .finish()
    }
}

/// Stands before the provider's name in the origin of a reply whose reasoning is only for people.
/// No provider's id has a colon.
const REASONING_ONLY_SHOWN: &str = "moved:";

impl Message {
    /// Says that no request may send this reply's reasoning. A reply that came with a chat from
    /// another harness can hold reasoning whose signature isn't usable here, or that never had
    /// one. People still read it, but a model must not get it as plain text, which is how
    /// DeepSeek and Kimi get the reasoning of a session's own replies.
    ///
    /// The mark also keeps such a reply apart from those of the session's own model, whose name it
    /// can have. So a reply without reasoning gets it too when its model is known.
    ///
    /// `made_by` is the model that wrote the reply, when that is known.
    pub fn show_reasoning_only(&mut self, made_by: Option<crate::request::ModelHandle>) {
        let (provider, model) = made_by
            .map(|made_by| (made_by.provider_module_id, made_by.model_id))
            .unwrap_or_default();
        let provider = format!("{REASONING_ONLY_SHOWN}{provider}");
        self.origin = Some(crate::request::ModelHandle::new(provider, model));
    }

    /// Whether no request may send this reply's reasoning ([`Self::show_reasoning_only`]).
    pub fn reasoning_is_only_shown(&self) -> bool {
        self.origin
            .as_ref()
            .is_some_and(|origin| origin.provider_module_id.starts_with(REASONING_ONLY_SHOWN))
    }

    /// The model that wrote the message, as readers are told it.
    pub fn made_by(&self) -> Option<std::borrow::Cow<'_, crate::request::ModelHandle>> {
        use std::borrow::Cow;
        let origin = self.origin.as_ref()?;
        match origin.provider_module_id.strip_prefix(REASONING_ONLY_SHOWN) {
            None => Some(Cow::Borrowed(origin)),
            Some("") => None,
            Some(provider) => Some(Cow::Owned(crate::request::ModelHandle::new(
                provider,
                origin.model_id.clone(),
            ))),
        }
    }

    /// A message with no producing-model origin (user/tool/system input, or any message
    /// whose origin is not tracked). The common constructor for input + test messages.
    pub fn new(role: Role, content: Vec<ContentBlock>) -> Self {
        Self {
            role,
            content,
            turn_system: false,
            tool_addition: None,
            cache_prefix_blocks: None,
            origin: None,
            ordinal: None,
            tags: Default::default(),
        }
    }

    /// An assistant message stamped with the model that produced it (the producing
    /// `(provider, model)`), so a cross-model signed-reasoning echo can be detected at
    /// render.
    pub fn assistant_from(content: Vec<ContentBlock>, origin: crate::request::ModelHandle) -> Self {
        Self {
            role: Role::Assistant,
            content,
            turn_system: false,
            tool_addition: None,
            cache_prefix_blocks: None,
            origin: Some(origin),
            ordinal: None,
            tags: Default::default(),
        }
    }

    /// Attach (or clear) this message's runner tags. Rendering state starts over. Ride texts
    /// held beside the message ([`crate::tags::TagSlot::rides_after_results`]) aren't tags and
    /// stay.
    pub fn set_tags(&mut self, tags: Option<std::sync::Arc<crate::tags::PartTags>>) {
        let rides = self.tags.rides_after_results.take();
        let plan_note = self.tags.plan_note;
        let legacy_plan_note = self.tags.legacy_plan_note;
        self.tags = crate::tags::TagSlot::new(tags);
        self.tags.rides_after_results = rides;
        self.tags.plan_note = plan_note;
        self.tags.legacy_plan_note = legacy_plan_note;
    }

    /// This message's runner tags, when its session has them.
    pub fn part_tags(&self) -> Option<&crate::tags::PartTags> {
        self.tags.get()
    }

    /// The opaque per-message identity token (`m<ordinal>`) an external reduction transform
    /// keys on — a formatting of [`Self::ordinal`], so the two share one durable coordinate.
    /// `None` until the message's ordinal is stamped. The `#`-free format is deliberate: a
    /// consumer composes block ids as `<mid>#<block_index>`, so a `#` in the mid would break
    /// that separator.
    ///
    /// THIS IDENTITY IS POSITIONAL, AND ITS VALIDITY DEPENDS ON THE TRANSCRIPT BEING
    /// APPEND-ONLY. External consumers now key delta reads on it: a client asks for messages
    /// after a given mid and skips re-fetching the rest, which is only sound because the
    /// message at a given ordinal can never become a DIFFERENT message. Positional identity
    /// was rejected for other transcript sources in that contract for exactly this reason and
    /// accepted here only on the append-only property.
    ///
    /// THE CONSUMER IS NAMED, because a general warning gets read as a general warning. The
    /// fleet's prefix-claim contract (2026-09-20) sends `{heldFloorMessageId, sinceMessageId,
    /// heldVersion}` and expects one of three positive replies: matched-with-turns,
    /// matched-empty, or diverged. Broca can answer `matched` without inspecting content
    /// SOLELY because mutation is inexpressible at its durability surface -- a session's log
    /// only appends, with no update, remove or replace verb at any layer -- so the classifier
    /// reduces to "did the lineage change". Every other harness
    /// on that contract must classify seven kinds of mutation event; broca classifies none,
    /// and that difference IS this property.
    ///
    /// So a feature that rewrites history does not merely break a local assumption. It makes
    /// broca's `matched` arm a lie on a wire another repository decodes, with no error
    /// anywhere: the phone renders a stale turn and neither side can tell.
    ///
    /// So `stamp_ordinals`' guarantee — live and replay assign identical ordinals by
    /// construction, pinned by the prefix-merge == full-replay gate — is load-bearing for an
    /// EXTERNAL contract, not only for the reduction transform it was built for.
    ///
    /// A future feature that rewrites lineage history (fork, revert, edit-in-place, compaction
    /// that rewrites the DURABLE transcript rather than only the render prompt) breaks this
    /// claim silently: mids would stay stable while the messages beneath them changed, and
    /// every delta-reading client would serve stale content with no error anywhere. Such a
    /// feature must either preserve positional immutability or replace this identity with a
    /// content-derived one — and it must say which, at that point, rather than inheriting this
    /// comment's assumption.
    ///
    /// A SECOND CONSUMER PROPERTY RESTS ON THE SAME FOUNDATION, recorded here so one future
    /// feature trips one comment and finds BOTH consequences rather than fixing the visible
    /// half. `session.read`'s `head` cursor composes across polls under an append-only
    /// transcript: an equal head means two pages compose exactly, a GREATER head means the
    /// later read saw strictly more with everything the earlier read saw still present and
    /// unchanged, and a backward or newly-absent head means the lineage was recreated. That
    /// middle rule — compose-and-larger — is only sound because an append cannot alter what
    /// preceded it.
    ///
    /// Under lineage rewriting a greater head would no longer imply the earlier page is still
    /// valid, so a consumer composing pages would silently merge two incompatible views. Same
    /// root cause as the mid break above, different symptom, and the two must be fixed
    /// together.
    pub fn mid(&self) -> Option<String> {
        self.ordinal.map(|o| format!("m{o}"))
    }
}

/// Stamp each message with its position in the prompt (0-based), the durable ordinal an
/// external reduction transform keys on. Called at every point a prompt is FINALIZED (both
/// live-loop and replay), so live and resume assign identical ordinals by construction (the
/// prompt is the same append-only list either way — proven by the prefix-merge == full-replay
/// gate). Idempotent: re-stamping a prompt yields the same ordinals.
///
/// INVARIANT — APPEND-ONLY: this is durable only because the prompt grows solely at the end.
/// Any future feature that removes/reorders a mid-lineage message must tombstone-in-place or
/// fork a new lineage, never splice (see [`Message::ordinal`]).
pub fn stamp_ordinals(prompt: &mut [Message]) {
    for (i, m) in prompt.iter_mut().enumerate() {
        // A stamped ordinal must never CHANGE (append-only): re-stamping assigns the same
        // position, so an already-stamped message keeps its value.
        debug_assert!(
            m.ordinal.is_none_or(|o| o == i as u64),
            "ordinal must be append-only stable: message at position {i} already carries \
             ordinal {:?} (a mid-lineage splice/reorder is forbidden)",
            m.ordinal,
        );
        m.ordinal = Some(i as u64);
    }
}

/// Stamp only the append-only suffix beginning at `start`, using absolute prompt positions.
///
/// The skipped prefix must already carry its final ordinals. Debug builds validate that complete
/// prefix so an invalid high-water fails before it can mis-key transform state; release builds pay
/// only for newly appended messages. Returns the number of messages stamped.
pub fn stamp_ordinals_from(prompt: &mut [Message], start: usize) -> usize {
    assert!(
        start <= prompt.len(),
        "ordinal high-water exceeds prompt length"
    );
    #[cfg(debug_assertions)]
    for (i, message) in prompt[..start].iter().enumerate() {
        debug_assert_eq!(
            message.ordinal,
            Some(i as u64),
            "ordinal prefix must be append-only stable: message at position {i} carries \
             ordinal {:?}",
            message.ordinal,
        );
    }

    let stamped = prompt.len() - start;
    for (local_index, message) in prompt[start..].iter_mut().enumerate() {
        let index = start + local_index;
        debug_assert!(
            message
                .ordinal
                .is_none_or(|ordinal| ordinal == index as u64),
            "ordinal must be append-only stable: message at position {index} already carries \
             ordinal {:?} (a mid-lineage splice/reorder is forbidden)",
            message.ordinal,
        );
        message.ordinal = Some(index as u64);
    }
    stamped
}

/// The provider request format that owns an encrypted reasoning payload.
///
/// The `provider_format` field was added after Anthropic and Gemini reasoning was already
/// persisted. An absent value therefore means the legacy Anthropic/Gemini representation.
/// Newly supported request formats set an explicit value so another format cannot emit the data.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EncryptedReasoningFormat {
    OpenAiResponses,
    OpenAiResponsesChatgpt,
    /// OpenRouter's complete reasoning/reasoning_details continuation envelope.
    OpenRouter,
}

/// The wire format that owns opaque state attached to an assistant text block.
/// Similar APIs remain distinct: a signature or phase from one endpoint must not leak to another.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TextProviderFormat {
    OpenAiResponses,
    OpenAiResponsesChatgpt,
    Gemini,
    GoogleCodeAssist,
}

/// Opaque, format-owned metadata. Core and the session's log retain these bytes without
/// interpreting them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TextProviderState {
    pub format: TextProviderFormat,
    pub data: String,
}

/// The modality of a captured, byte-backed object. The bytes live in the media store, not here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaKind {
    Image,
    Document,
    Audio,
    Video,
}

impl MediaKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Image => "image",
            Self::Document => "document",
            Self::Audio => "audio",
            Self::Video => "video",
        }
    }
}

/// Metadata over the decoded bytes of a captured object; never bytes or base64.
/// Only images have dimensions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "MediaRefFields")]
pub struct MediaRef {
    pub kind: MediaKind,
    pub mime: String,
    pub byte_size: u64,
    pub sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub width: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub height: Option<u32>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MediaRefFields {
    kind: MediaKind,
    mime: String,
    byte_size: u64,
    sha256: String,
    width: Option<u32>,
    height: Option<u32>,
}

impl TryFrom<MediaRefFields> for MediaRef {
    type Error = &'static str;

    fn try_from(fields: MediaRefFields) -> Result<Self, Self::Error> {
        if fields.kind == MediaKind::Image {
            if fields.width.is_none() || fields.height.is_none() {
                return Err("image media requires width and height");
            }
        } else if fields.width.is_some() || fields.height.is_some() {
            return Err("only image media has width and height");
        }
        Ok(Self {
            kind: fields.kind,
            mime: fields.mime,
            byte_size: fields.byte_size,
            sha256: fields.sha256,
            width: fields.width,
            height: fields.height,
        })
    }
}

/// Why a captured item is represented by text instead of provider-native media.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaMarkerReason {
    Modality,
    Carrier,
    Mime,
    Undecodable,
    TooLarge,
    RequestCap,
    Aged,
    Provenance,
    StoreFailed,
    /// Read-only fallback for a reader that did not opt into media references.
    NotRequested,
}

impl MediaMarkerReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Modality => "modality",
            Self::Carrier => "carrier",
            Self::Mime => "mime",
            Self::Undecodable => "undecodable",
            Self::TooLarge => "too_large",
            Self::RequestCap => "request_cap",
            Self::Aged => "aged",
            Self::Provenance => "provenance",
            Self::StoreFailed => "store_failed",
            Self::NotRequested => "not_requested",
        }
    }
}

pub fn media_not_shown_marker(media: &MediaRef, reason: MediaMarkerReason) -> String {
    use cortexkit_role_compaction::{
        media::{render_media_note, MediaNoteReason},
        Digest,
    };

    let kind = match media.mime.split_once('/').map(|(top, _)| top) {
        Some(top) if top.eq_ignore_ascii_case("image") => MediaKind::Image,
        Some(top) if top.eq_ignore_ascii_case("audio") => MediaKind::Audio,
        Some(top) if top.eq_ignore_ascii_case("video") => MediaKind::Video,
        _ => MediaKind::Document,
    };
    if kind == media.kind {
        if let Some(sha256) = Digest::from(&media.sha256).as_bytes() {
            let reason = match reason {
                MediaMarkerReason::Modality => MediaNoteReason::Modality,
                MediaMarkerReason::Carrier => MediaNoteReason::Carrier,
                MediaMarkerReason::Mime => MediaNoteReason::Mime,
                MediaMarkerReason::Undecodable => MediaNoteReason::Undecodable,
                MediaMarkerReason::TooLarge => MediaNoteReason::TooLarge,
                MediaMarkerReason::RequestCap => MediaNoteReason::RequestCap,
                MediaMarkerReason::Aged => MediaNoteReason::Aged,
                MediaMarkerReason::Provenance => MediaNoteReason::Provenance,
                MediaMarkerReason::StoreFailed => MediaNoteReason::StoreFailed,
                MediaMarkerReason::NotRequested => MediaNoteReason::NotRequested,
            };
            return render_media_note(&media.mime, media.byte_size, sha256, reason);
        }
    }
    // Older references can have a noncanonical digest or a kind that differs from their MIME.
    // Keep their existing note bytes rather than rewriting the model's cached prefix.
    let digest: String = media.sha256.chars().take(12).collect();
    format!(
        "[media not shown: kind={} mime={} bytes={} sha256={} reason={}]",
        media.kind.as_str(),
        media.mime,
        media.byte_size,
        digest,
        reason.as_str()
    )
}

mod released;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ContentBlock {
    Media(MediaRef),
    Text {
        text: crate::text::Text,
    },
    /// Assistant text whose provider state belongs to this exact item/part, even if text is empty.
    /// Kept separate from plain Text so existing text constructors and serialized bytes stay stable.
    TextWithState {
        text: crate::text::Text,
        provider_state: TextProviderState,
    },
    Reasoning {
        text: crate::text::Text,
        /// Provider-signed reasoning signature (e.g. Anthropic signed thinking),
        /// preserved verbatim for cache + replay fidelity.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        signature: Option<crate::text::Text>,
    },
    /// Opaque provider continuation state, which may include encrypted reasoning. `data` is:
    /// the legacy Anthropic/Gemini form stores the provider blob, while OpenAI Responses stores
    /// the complete raw reasoning-item JSON so its id, summary, ciphertext, and field order
    /// survive persistence and replay. OpenRouter stores its reasoning/reasoning_details JSON
    /// envelope, including unknown fields and encrypted entries, under its own format tag.
    ///
    /// `provider_format` prevents different request formats from mixing encrypted state. Old
    /// persisted messages omit it and retain legacy behavior. New messages set it explicitly,
    /// and request rendering accepts only its matching format and producing model.
    RedactedReasoning {
        data: crate::text::Text,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        provider_format: Option<EncryptedReasoningFormat>,
    },
    ToolCall(ToolCall),
    ToolResult(ToolResult),
    /// Anthropic's server-side fallback handoff: the server switched the response from
    /// `from_model` to `to_model` part-way through, at this position in the message. Neither
    /// signed nor reasoning. Only an Anthropic request whose frozen config opted into
    /// server-side fallback may echo it back; every other renderer drops it. A log record
    /// carrying it requires the `provider-fallback-block/v1` feature, because an older build's
    /// closed content decoder cannot read it.
    ProviderFallback {
        from_model: String,
        to_model: String,
        /// The complete provider block as JSON text, including key order and whitespace.
        /// Stored as a string so typed message decoding cannot reserialize the opaque block.
        /// Older parts omit it; readers predating this member ignore the extra field.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        raw: Option<String>,
    },
    /// An output item a provider requires back unchanged on every later request, kept in reply
    /// order beside the message's other blocks: OpenAI's persistent-reasoning timing items
    /// (`reasoning_deadline`, `current_time_reminder`, `clock_call`, `clock_call_output`).
    /// `data` is the complete item JSON exactly as received, including its `id` and `call_id`.
    /// It is neither reasoning nor a tool call: no tool dispatch, ledger or tool view reads it.
    /// Only a request of `provider_format` sends it back; every other renderer drops it. A log
    /// record holding one needs the record-fields floor name that introduced it, because an
    /// older build's closed content decoder cannot read it.
    ProviderItem {
        data: crate::text::Text,
        provider_format: EncryptedReasoningFormat,
    },
}

#[cfg(test)]
mod fallback_compatibility_tests {
    use super::*;

    #[test]
    fn fallback_raw_is_optional_and_the_previous_variant_ignores_it() {
        let legacy = r#"{"type":"provider_fallback","from_model":"claude-source","to_model":"claude-target"}"#;
        let decoded: ContentBlock = serde_json::from_str(legacy).unwrap();
        assert!(matches!(
            &decoded,
            ContentBlock::ProviderFallback { raw: None, .. }
        ));
        assert_eq!(serde_json::to_string(&decoded).unwrap(), legacy);
        let raw = r#"{ "type":"fallback", "from":{"model":"claude-source"}, "to":{"model":"claude-target"}, "future":1.00 }"#;
        let current = ContentBlock::ProviderFallback {
            from_model: "claude-source".into(),
            to_model: "claude-target".into(),
            raw: Some(raw.into()),
        };
        let bytes = serde_json::to_vec(&current).unwrap();
        assert_eq!(
            serde_json::from_slice::<ContentBlock>(&bytes).unwrap(),
            current
        );
        // This is the pre-raw variant's serde declaration: its unknown-field policy
        // lets the previous build read the new member without retaining it.
        #[derive(Deserialize)]
        #[serde(tag = "type", rename_all = "snake_case")]
        enum Previous {
            ProviderFallback {
                from_model: String,
                to_model: String,
            },
        }
        let Previous::ProviderFallback {
            from_model,
            to_model,
        } = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(from_model, "claude-source");
        assert_eq!(to_model, "claude-target");
    }
}

/// An assembled, complete tool call (input is the full JSON args, not deltas).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolCall {
    pub tool_call_id: ToolCallId,
    pub tool_name: String,
    /// The call's arguments as canonical JSON text (see [`crate::json::Json`]).
    pub input: crate::json::Json,
    /// Provider-minted signature that must accompany this function call when replayed to
    /// the same model. It is omitted for providers and model versions that do not sign calls.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thought_signature: Option<String>,
    /// The provider's own fields of this call that the canonical form above doesn't carry, for
    /// a provider that checks a replayed call against its own copy. OpenAI's Responses API
    /// drops every later reasoning item when a call comes back without its `status`, or with
    /// an `arguments` string other than the one the model wrote. Only the format that wrote it
    /// replays it. Stored by the session store's own codec and kept out of every reply: it is
    /// the provider's state, not part of the conversation.
    #[serde(skip)]
    pub provider_state: Option<TextProviderState>,
}

/// Leaves an absent provider state out, so a call without one prints as it did before the
/// field existed: test pins record these prints, and most calls have none.
impl std::fmt::Debug for ToolCall {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut call = f.debug_struct("ToolCall");
        call.field("tool_call_id", &self.tool_call_id)
            .field("tool_name", &self.tool_name)
            .field("input", &self.input)
            .field("thought_signature", &self.thought_signature);
        if let Some(state) = &self.provider_state {
            call.field("provider_state", state);
        }
        call.finish()
    }
}

pub use cortexkit_role_llm_runner::tool_result_limit::ResultCut;

/// A tool result fed back to the model. Produced by the runner (via subc→AFT),
/// or a denied/error placeholder so every assistant tool-call has a matching
/// result before the next provider send (a tool_use with no matching result is a
/// provider-invalid conversation).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolResult {
    pub tool_call_id: ToolCallId,
    pub output: ToolOutput,
    #[serde(default)]
    pub is_error: bool,
    /// What intake omitted from this output, absent for uncut or older results.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cut: Option<ResultCut>,
    /// A failed tool result's own `errorCode`, separate from model text and runner errors. Kept
    /// whether the result was cut or not when it fits [`PROVIDER_ERROR_CODE_MAX_BYTES`] of printable
    /// ASCII without spaces; left out otherwise. Runner error codes stay in [`ToolOutput::Error`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_error_code: Option<String>,
    /// Whether the call ended before its tool ran because it was refused (by a pre-tool hook, the
    /// approval policy or a person), or because its provider settled the held call as never
    /// started. Such a result is an error to the model, but it says nothing about how well the
    /// tool works, so repetition guidance neither counts it as a failure nor adds advice to it.
    ///
    /// False for a call the model got wrong (an unknown tool, invalid arguments), for one whose
    /// tool couldn't be reached, for one its provider refused after receiving it, and for every
    /// result stored before the member existed: those keep the guidance they were sent with.
    /// Stored by the session store's own codec and kept out of the JSON form, so no reader is
    /// served it and no digest covers it.
    #[serde(skip)]
    pub refused: bool,
}

// Request pins hash the debug representation. Keep the existing representation for results
// without cut metadata, just as their serialized form leaves both optional fields out. `refused`
// is never printed: a refused call's request has the bytes it had before the member existed.
impl std::fmt::Debug for ToolResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut result = f.debug_struct("ToolResult");
        result
            .field("tool_call_id", &self.tool_call_id)
            .field("output", &self.output)
            .field("is_error", &self.is_error);
        if let Some(cut) = &self.cut {
            result.field("cut", cut);
        }
        if let Some(code) = &self.provider_error_code {
            result.field("provider_error_code", code);
        }
        result.finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ToolOutput {
    Text {
        text: crate::text::Text,
    },
    Json {
        value: crate::json::Json,
    },
    Parts {
        parts: Vec<ToolOutputPart>,
    },
    /// Approval denied by policy — still fed back as `tool_result{is_error}` so
    /// the assistant's tool_use has a matching result and the model can adapt.
    Denied {
        reason: String,
    },
    /// Tool execution error, fed back as conversation data so the model can adapt.
    ///
    /// `message` is the stable, matchable account of the failure: exact-equality checks on it
    /// (for example the tool-plane-unavailable match) keep working. A failure the plane can
    /// attribute to a module outage additionally carries `module`/`code`/`detail`, with
    /// `nothing_sent` set, so the model (and any log reader) sees WHAT was down and that a
    /// retry is safe — without changing `message`. The extra fields are skipped on the wire
    /// when absent, so results that never had them serialize exactly as before.
    Error {
        message: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        module: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        nothing_sent: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry: Option<String>,
    },
}

/// The nested reference keeps a part's discriminator separate from the media modality.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ToolOutputPart {
    Text { text: crate::text::Text },
    Media { media: MediaRef },
}

/// The error text for a tool result the plane never sent: the string a caller matches on
/// with exact equality to detect an unavailable tool plane.
///
/// Kept as a single constant (rather than a literal at each construction site) so the
/// plane-built result and the run-built no-dispatch result cannot drift apart.
pub const TOOL_PLANE_UNAVAILABLE_MESSAGE: &str = "tool plane unavailable";

/// Guidance appended (in renderings, not in `message`) to a result the plane never sent
/// because its module was restarting or unavailable. The runner contract limits `retry` to
/// one line of at most [`MODULE_UNAVAILABLE_RETRY_MAX_BYTES`].
pub const TOOL_PLANE_UNAVAILABLE_RETRY: &str =
    "the module is restarting or unavailable; retry the call in a minute";

/// The guidance instead of [`TOOL_PLANE_UNAVAILABLE_RETRY`] when the refusal says that the module
/// won't be back by itself. To the model a minute's wait would look like the way to go.
pub const TOOL_PLANE_NOT_EXPECTED_BACK_RETRY: &str =
    "the module won't be back by itself; go on without this tool and say what you couldn't do";

/// Whether a refusal's `detail`, JSON where the module gave one, says that waiting won't help.
fn not_expected_back(detail: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(detail)
        .is_ok_and(|detail| detail["expected_back"] == false)
}

/// The most bytes the runner contract allows in a module-outage error's `detail`.
pub const MODULE_UNAVAILABLE_DETAIL_MAX_BYTES: usize = error_output::DETAIL_MAX;

/// The most bytes the runner contract allows in a module-outage error's `retry`.
pub const MODULE_UNAVAILABLE_RETRY_MAX_BYTES: usize = error_output::RETRY_MAX;

/// Bound a daemon refusal detail to what the runner contract allows in a module-outage
/// error's `detail`: one line of at most [`MODULE_UNAVAILABLE_DETAIL_MAX_BYTES`] bytes.
/// Every line break (CR, LF or CRLF) becomes one space, and an over-long detail is cut at
/// the last char boundary that fits, so the result is always valid UTF-8.
pub fn bound_module_unavailable_detail(detail: &str) -> String {
    let mut line = detail.replace("\r\n", " ").replace(['\r', '\n'], " ");
    if line.len() > MODULE_UNAVAILABLE_DETAIL_MAX_BYTES {
        let mut end = MODULE_UNAVAILABLE_DETAIL_MAX_BYTES;
        while !line.is_char_boundary(end) {
            end -= 1;
        }
        line.truncate(end);
    }
    line
}

/// The most bytes of a tool's `errorCode` that [`ToolResult::provider_error_code`] keeps. A tool
/// chooses this string, and a result that stores a code carries it on every read of that message.
pub const PROVIDER_ERROR_CODE_MAX_BYTES: usize = 128;

/// `code` when it is fit to store in [`ToolResult::provider_error_code`]: at most
/// [`PROVIDER_ERROR_CODE_MAX_BYTES`] bytes, all printable ASCII with no spaces (bytes `0x21..=0x7E`).
/// A code outside that is dropped rather than shortened, and an absent or empty code stays absent.
pub fn bounded_provider_error_code(code: Option<&str>) -> Option<String> {
    code.filter(|code| {
        !code.is_empty()
            && code.len() <= PROVIDER_ERROR_CODE_MAX_BYTES
            && code.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
    })
    .map(str::to_owned)
}

impl ToolOutput {
    /// Output size for live and saved tool cards, after intake limits but before display
    /// clipping. Count media by stored size and errors by message alone, without metadata.
    pub fn display_bytes(&self) -> u64 {
        match self {
            Self::Text { text } => text.len() as u64,
            Self::Json { value } => serde_json::to_vec(value)
                .expect("JSON values serialize")
                .len() as u64,
            Self::Parts { parts } => parts
                .iter()
                .map(|part| match part {
                    ToolOutputPart::Text { text } => text.len() as u64,
                    ToolOutputPart::Media { media } => media.byte_size,
                })
                .sum(),
            Self::Denied { reason } => reason.len() as u64,
            Self::Error { message, .. } => message.len() as u64,
        }
    }

    /// A plain error result with no module attribution, as every existing site built it.
    pub fn error(message: impl Into<String>) -> Self {
        ToolOutput::Error {
            message: message.into(),
            module: None,
            code: None,
            detail: None,
            nothing_sent: None,
            retry: None,
        }
    }

    /// An error result for a call refused because its module was restarting or
    /// unavailable, proven undelivered: `message` stays exactly
    /// [`TOOL_PLANE_UNAVAILABLE_MESSAGE`] (callers match on it), while the module, the
    /// daemon's refusal code and detail, and the retry guidance ride in sibling fields so
    /// the model — and any reader of the serialized result — sees what was down and that
    /// nothing was sent. The detail is bounded to one line of at most 1 KiB (see
    /// [`bound_module_unavailable_detail`]).
    ///
    /// Strict readers of the runner contract refuse a whole history page that holds one
    /// invalid member, and the module id and code come from the daemon, so each is checked
    /// here, where every such result is built, with the contract's own validators
    /// (`error_output::is_valid_module` and `is_valid_code`), and left out when it does not
    /// fit. No member is ever present but empty. The result stays a valid attributed error
    /// with fewer fields, and `message` never changes.
    pub fn module_unavailable(
        module: impl Into<String>,
        code: impl Into<String>,
        detail: impl Into<String>,
    ) -> Self {
        let module = Some(module.into()).filter(|module| error_output::is_valid_module(module));
        let code = Some(code.into()).filter(|code| error_output::is_valid_code(code));
        let detail = detail.into();
        let retry = if not_expected_back(&detail) {
            TOOL_PLANE_NOT_EXPECTED_BACK_RETRY
        } else {
            TOOL_PLANE_UNAVAILABLE_RETRY
        };
        let detail = bound_module_unavailable_detail(&detail);
        let output = ToolOutput::Error {
            message: TOOL_PLANE_UNAVAILABLE_MESSAGE.to_owned(),
            module,
            code,
            detail: (!detail.is_empty()).then_some(detail),
            nothing_sent: Some(true),
            retry: Some(retry.to_owned()),
        };
        debug_assert!(
            output
                .contract_error_output()
                .is_some_and(|out| out.check().is_ok()),
            "a module-outage result must satisfy the runner contract: {output:?}"
        );
        output
    }

    /// This error result as the runner contract's `owned-broca` error output, or `None` for
    /// any other kind of result. A `nothing_sent` of `Some(false)` maps to absent, the only
    /// way the contract can say it.
    pub fn contract_error_output(&self) -> Option<error_output::ErrorOutput> {
        let ToolOutput::Error {
            message,
            module,
            code,
            detail,
            nothing_sent,
            retry,
        } = self
        else {
            return None;
        };
        Some(Self::error_output_of(
            message,
            module.as_deref(),
            code.as_deref(),
            detail.as_deref(),
            *nothing_sent,
            retry.as_deref(),
        ))
    }

    fn error_output_of(
        message: &str,
        module: Option<&str>,
        code: Option<&str>,
        detail: Option<&str>,
        nothing_sent: Option<bool>,
        retry: Option<&str>,
    ) -> error_output::ErrorOutput {
        let mut output = error_output::ErrorOutput::new(message);
        if let Some(module) = module {
            output = output.with_module(module);
        }
        if let Some(code) = code {
            output = output.with_code(code);
        }
        if let Some(detail) = detail {
            output = output.with_detail(detail);
        }
        if nothing_sent == Some(true) {
            output = output.with_nothing_sent();
        }
        if let Some(retry) = retry {
            output = output.with_retry(retry);
        }
        output
    }

    /// The text the model reads for an error result's fields: the runner contract's rendered
    /// block (`error_output::render`), the message and then one line per present member. A
    /// plain error renders as its message alone; only an attributed outage result grows the
    /// extra lines. Kept as one associated function (rather than a method matching `self`)
    /// so every provider family's encoder renders these fields byte-identically.
    pub fn error_model_text(
        message: &str,
        module: Option<&str>,
        code: Option<&str>,
        detail: Option<&str>,
        nothing_sent: Option<bool>,
        retry: Option<&str>,
    ) -> String {
        error_output::render(&Self::error_output_of(
            message,
            module,
            code,
            detail,
            nothing_sent,
            retry,
        ))
    }
}

impl ToolOutput {
    /// The text a model reads for this output where its family carries no media: the runner
    /// contract's `owned-broca` conversion (`serializer_profile::owned_broca::tool_output`),
    /// with each media part, which that conversion lists apart, standing in its place as a
    /// marker. Every family renders an output's text from here, so they all agree with the
    /// text a reader works out from the stored output.
    pub fn model_text(&self) -> String {
        match self {
            ToolOutput::Text { text } => text.to_string(),
            ToolOutput::Json { value } => value.to_string(),
            ToolOutput::Parts { parts } => media_parts_text(parts, MediaMarkerReason::Carrier),
            ToolOutput::Denied { reason } => format!("denied: {reason}"),
            ToolOutput::Error {
                message,
                module,
                code,
                detail,
                nothing_sent,
                retry,
            } => ToolOutput::error_model_text(
                message,
                module.as_deref(),
                code.as_deref(),
                detail.as_deref(),
                *nothing_sent,
                retry.as_deref(),
            ),
        }
    }
}

/// Text-only rendering in source order, also used by readers that did not request media.
pub fn media_parts_text(parts: &[ToolOutputPart], reason: MediaMarkerReason) -> String {
    parts
        .iter()
        .map(|part| match part {
            ToolOutputPart::Text { text } => text.to_string(),
            ToolOutputPart::Media { media } => media_not_shown_marker(media, reason),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// The assembled assistant message — text + reasoning + tool-call blocks in
/// source order. The provider module assembles this from its stream deltas; the
/// runner validates/persists it and never re-assembles deltas itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AssistantMessage {
    pub message_id: MessageId,
    pub content: Vec<ContentBlock>,
}

impl AssistantMessage {
    /// The tool calls (the loop's per-step dispatch batch) in assistant source
    /// order — results must be emitted back in this same order (universal rule).
    pub fn tool_calls(&self) -> impl Iterator<Item = &ToolCall> {
        self.content.iter().filter_map(|b| match b {
            ContentBlock::ToolCall(c) => Some(c),
            _ => None,
        })
    }
}

/// Unified finish reason, normalized from the provider's raw reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FinishReason {
    Stop,
    Length,
    ToolCalls,
    ContentFilter,
    Error,
    Other,
}

impl FinishReason {
    /// Whether a reply with no calls ended on its own rather than hitting a limit or failing.
    pub fn is_natural_end(self, raw: Option<&str>) -> bool {
        match self {
            Self::Stop => true,
            // Some Responses and Gemini image refusals fall in the otherwise open bucket.
            Self::Other => !matches!(
                raw,
                Some(
                    "failed"
                        | "cancelled"
                        | "IMAGE_SAFETY"
                        | "IMAGE_PROHIBITED_CONTENT"
                        | "IMAGE_RECITATION"
                )
            ),
            Self::Length | Self::ToolCalls | Self::ContentFilter | Self::Error => false,
        }
    }
}

/// Decode a step finish reason on a caller-facing surface, where a newer runner may send a
/// reason this build does not know.
///
/// An unfamiliar reason reads as [`FinishReason::Other`], the bucket this vocabulary already
/// keeps for a provider reason that matches none of the named ones, so no named reason is
/// claimed for it. Durable log records and provider events keep the derived, closed decoding.
pub fn deserialize_caller_finish_reason<'de, D>(deserializer: D) -> Result<FinishReason, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let raw = crate::caller::OpenState::<FinishReason>::deserialize(deserializer)?;
    Ok(match raw {
        crate::caller::OpenState::Known(reason) => reason,
        crate::caller::OpenState::Unknown(_) => FinishReason::Other,
    })
}

/// The optional form of [`deserialize_caller_finish_reason`].
pub fn deserialize_optional_caller_finish_reason<'de, D>(
    deserializer: D,
) -> Result<Option<FinishReason>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let raw = Option::<crate::caller::OpenState<FinishReason>>::deserialize(deserializer)?;
    Ok(raw.map(|raw| match raw {
        crate::caller::OpenState::Known(reason) => reason,
        crate::caller::OpenState::Unknown(_) => FinishReason::Other,
    }))
}

/// The start of the text a tool result shows in place of a content block broca does not carry
/// (an image, audio, a resource), so the model still learns that the tool answered with it.
const NON_TEXT_PLACEHOLDER_OPEN: &str = "[non-text tool content omitted: type=";

/// The text a tool result shows in place of a non-text content block of `content_type`, naming
/// its MIME type and the length of its encoded data when the block had them. Tool providers'
/// replies are mapped through this one spelling, which [`is_image_only_placeholder`] recognises.
pub fn non_text_tool_content_placeholder(
    content_type: &str,
    mime_type: Option<&str>,
    data_len: Option<usize>,
) -> String {
    let mime_type = mime_type
        .map(|value| format!(" mimeType={value}"))
        .unwrap_or_default();
    let data_size = data_len
        .map(|len| format!(" data≈{len} bytes"))
        .unwrap_or_default();
    format!("{NON_TEXT_PLACEHOLDER_OPEN}{content_type}{mime_type}{data_size}]")
}

/// Whether a tool result's text is nothing but placeholders for images: a tool result that
/// held only images, which the tag rules number and render as an image label.
pub fn is_image_only_placeholder(text: &str) -> bool {
    let image = format!("{NON_TEXT_PLACEHOLDER_OPEN}image");
    let mut rest = text;
    if rest.is_empty() {
        return false;
    }
    while !rest.is_empty() {
        let Some(after) = rest.strip_prefix(&image) else {
            return false;
        };
        // The type is exactly `image`, then the optional members, then the closing bracket.
        if !(after.starts_with(' ') || after.starts_with(']')) {
            return false;
        }
        let Some(close) = after.find(']') else {
            return false;
        };
        rest = &after[close + 1..];
    }
    true
}

/// The end of the line a tool result records in place of a media part it did not pass to the
/// model. Its start is `[` and the part's MIME type.
const DROPPED_MEDIA_NOTICE_CLOSE: &str =
    " not shown to the model: this runner does not pass tool images to models yet]";

/// The line a tool result records in place of a media part that was not passed to the model,
/// naming the part's MIME type so the model learns it did not see it. Each dropped part gets
/// its own line; [`is_image_only_notice`] recognises a result made only of image lines.
pub fn dropped_media_notice(mime: &str) -> String {
    format!("[{mime}{DROPPED_MEDIA_NOTICE_CLOSE}")
}

/// Whether a tool result's text is nothing but dropped-media notices for images, one per line:
/// a tool result that held only images, which the tag rules number and render as an image
/// label. Unlike [`is_image_only_placeholder`], the renderer keeps these lines after the label,
/// so the model still learns the images were not shown.
pub fn is_image_only_notice(text: &str) -> bool {
    !text.is_empty()
        && text.split('\n').all(|line| {
            line.strip_prefix("[image/")
                .and_then(|rest| rest.strip_suffix(DROPPED_MEDIA_NOTICE_CLOSE))
                .is_some_and(|subtype| !subtype.is_empty() && !subtype.contains(['[', ']']))
        })
}

pub(crate) fn is_generated_image_notice(line: &str) -> bool {
    let Some(fields) = line
        .strip_prefix("[media not shown: kind=image mime=")
        .and_then(|fields| fields.strip_suffix(']'))
    else {
        return false;
    };
    let Some((fields, reason)) = fields.rsplit_once(" reason=") else {
        return false;
    };
    let Some((fields, digest)) = fields.rsplit_once(" sha256=") else {
        return false;
    };
    let Some((mime, bytes)) = fields.rsplit_once(" bytes=") else {
        return false;
    };
    !mime.is_empty()
        && !mime.contains(['[', ']', '\n'])
        && bytes.parse::<u64>().is_ok()
        && digest.len() == 12
        && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
        && MediaMarkerReason::deserialize(serde::de::value::StrDeserializer::<
            serde::de::value::Error,
        >::new(reason))
        .is_ok()
}

#[cfg(test)]
mod provider_error_code_bound_tests {
    use super::*;

    #[test]
    fn bounded_provider_error_code_keeps_128_printable_bytes_and_drops_the_rest() {
        let exact = "a".repeat(PROVIDER_ERROR_CODE_MAX_BYTES);
        assert_eq!(
            bounded_provider_error_code(Some(&exact)).as_deref(),
            Some(exact.as_str())
        );
        let too_long = "a".repeat(PROVIDER_ERROR_CODE_MAX_BYTES + 1);
        for dropped in [
            too_long.as_str(),
            "",
            "code with space",
            "tab\tin",
            "line\nend",
            "snow☃",
        ] {
            assert_eq!(
                bounded_provider_error_code(Some(dropped)),
                None,
                "{dropped:?}"
            );
        }
        assert_eq!(bounded_provider_error_code(None), None);
        assert_eq!(
            bounded_provider_error_code(Some("err-1:part")).as_deref(),
            Some("err-1:part")
        );
    }
}

#[cfg(test)]
mod reasoning_only_shown_tests {
    use super::*;
    use crate::request::ModelHandle;

    /// Readers get the model that wrote the reply, or none when nobody knows it, and never the
    /// mark. A reply without the mark is shown as it is.
    #[test]
    fn a_marked_reply_shows_the_model_that_wrote_it() {
        let claude = ModelHandle::new("anthropic", "claude-opus-5");
        let reasoning = ContentBlock::Reasoning {
            text: "hm".into(),
            signature: None,
        };
        let plain = Message::assistant_from(vec![reasoning], claude.clone());
        assert!(!plain.reasoning_is_only_shown());
        for made_by in [Some(claude), None] {
            let mut marked = plain.clone();
            marked.show_reasoning_only(made_by.clone());
            assert!(marked.reasoning_is_only_shown());
            assert_eq!(marked.made_by().map(|it| it.into_owned()), made_by);
            let shown = crate::tags::exposed_message(&marked);
            assert_eq!((&shown.origin, &shown.content), (&made_by, &plain.content));
            let row = crate::caller_message::message_content_identity(&marked).inline;
            assert!(!row.to_string().contains(REASONING_ONLY_SHOWN), "{row}");
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn contract_media_notes_keep_the_existing_marker_for_every_reason() {
        use super::*;

        for (reason, word) in [
            (MediaMarkerReason::Modality, "modality"),
            (MediaMarkerReason::Carrier, "carrier"),
            (MediaMarkerReason::Mime, "mime"),
            (MediaMarkerReason::Undecodable, "undecodable"),
            (MediaMarkerReason::TooLarge, "too_large"),
            (MediaMarkerReason::RequestCap, "request_cap"),
            (MediaMarkerReason::Aged, "aged"),
            (MediaMarkerReason::Provenance, "provenance"),
            (MediaMarkerReason::StoreFailed, "store_failed"),
            (MediaMarkerReason::NotRequested, "not_requested"),
        ] {
            for (kind, mime) in [
                (MediaKind::Image, "image/png"),
                (MediaKind::Document, "application/pdf"),
                (MediaKind::Audio, "audio/wav"),
                (MediaKind::Video, "video/mp4"),
            ] {
                let media = MediaRef {
                    kind,
                    mime: mime.into(),
                    byte_size: 13452,
                    sha256: "0123456789abcdef".repeat(4),
                    width: None,
                    height: None,
                };
                assert_eq!(
                    media_not_shown_marker(&media, reason),
                    format!(
                        "[media not shown: kind={} mime={mime} bytes=13452 sha256=0123456789ab reason={word}]",
                        kind.as_str()
                    )
                );
            }
        }
    }

    #[test]
    fn markers_match_the_compaction_media_note_samples() {
        use super::*;
        let samples: Vec<serde_json::Value> =
            serde_json::from_str(include_str!("../tests/fixtures/media-notes.json")).unwrap();
        for sample in samples {
            let mime = sample["mime"].as_str().unwrap();
            let kind = match mime {
                "image/png" | "image/jpeg" => MediaKind::Image,
                "application/pdf" => MediaKind::Document,
                "audio/wav" => MediaKind::Audio,
                "video/mp4" => MediaKind::Video,
                _ => panic!("unexpected sample MIME: {mime}"),
            };
            let reason: MediaMarkerReason =
                serde_json::from_value(sample["reason"].clone()).unwrap();
            let media = MediaRef {
                kind,
                mime: mime.into(),
                byte_size: sample["size"].as_u64().unwrap(),
                sha256: sample["sha256"].as_str().unwrap().into(),
                width: None,
                height: None,
            };
            assert_eq!(
                media_not_shown_marker(&media, reason),
                sample["note"].as_str().unwrap()
            );
        }
    }

    #[test]
    fn generated_image_notices_are_image_only_but_real_text_and_other_kinds_are_not() {
        use super::*;
        let image = MediaRef {
            kind: MediaKind::Image,
            mime: "image/png; name=locator".into(),
            byte_size: 2,
            sha256: "a".repeat(64),
            width: Some(1),
            height: Some(1),
        };
        for reason in [
            MediaMarkerReason::Mime,
            MediaMarkerReason::Undecodable,
            MediaMarkerReason::StoreFailed,
        ] {
            let line = media_not_shown_marker(&image, reason);
            assert!(is_generated_image_notice(&line), "{line}");
            assert!(!is_image_only_notice(&line));
            assert!(!is_generated_image_notice(&format!(
                "{line}\nactual tool text"
            )));
            assert!(!is_generated_image_notice(&format!("{line}\n")));
        }
        let document = MediaRef {
            kind: MediaKind::Document,
            mime: "application/pdf".into(),
            width: None,
            height: None,
            ..image
        };
        assert!(!is_generated_image_notice(&media_not_shown_marker(
            &document,
            MediaMarkerReason::StoreFailed
        )));
        for malformed in [
            "[media not shown: kind=image mime=image/png bytes=two sha256=aaaaaaaaaaaa reason=mime]",
            "[media not shown: kind=image mime=image/png bytes=2 sha256=bad reason=mime]",
            "[media not shown: kind=image mime=image/png bytes=2 sha256=aaaaaaaaaaaa reason=unknown]",
        ] {
            assert!(!is_generated_image_notice(malformed), "{malformed}");
        }
    }

    #[test]
    fn image_only_notices_are_recognised_and_mixed_content_is_not() {
        use super::{dropped_media_notice, is_image_only_notice};
        let png = dropped_media_notice("image/png");
        assert_eq!(
            png,
            "[image/png not shown to the model: this runner does not pass tool images to models yet]"
        );
        let gif = dropped_media_notice("image/gif; name=marker");
        assert!(is_image_only_notice(&png));
        assert!(is_image_only_notice(&format!("{png}\n{gif}")));
        assert!(!is_image_only_notice(&format!(
            "Read image attachment.\n{png}"
        )));
        assert!(!is_image_only_notice(&format!("{png}\n")));
        assert!(!is_image_only_notice(&format!(
            "{png}\n{}",
            dropped_media_notice("application/pdf")
        )));
        assert!(!is_image_only_notice(&dropped_media_notice("audio/wav")));
        assert!(!is_image_only_notice(""));
    }

    /// The model-facing text for a module outage names the module, the code and the
    /// guidance lines after the stable message; a plain error renders as its message
    /// alone, exactly as before.
    #[test]
    fn module_outage_error_model_text_shows_attribution() {
        use super::{ToolOutput, TOOL_PLANE_UNAVAILABLE_MESSAGE};
        let text = ToolOutput::error_model_text(
            TOOL_PLANE_UNAVAILABLE_MESSAGE,
            Some("aft"),
            Some("target_unavailable"),
            Some("supervised_not_registered"),
            Some(true),
            Some(super::TOOL_PLANE_UNAVAILABLE_RETRY),
        );
        assert!(text.starts_with("tool plane unavailable\n"), "{text}");
        for line in [
            "module: aft",
            "code: target_unavailable",
            "detail: supervised_not_registered",
            "nothing was sent",
            super::TOOL_PLANE_UNAVAILABLE_RETRY,
        ] {
            assert!(text.contains(line), "{text}");
        }
        assert_eq!(
            ToolOutput::error_model_text("boom", None, None, None, None, None),
            "boom"
        );
        // The constructor and the renderer agree field for field.
        let built = ToolOutput::module_unavailable("aft", "target_unavailable", "d");
        let ToolOutput::Error {
            message,
            module,
            code,
            detail,
            nothing_sent,
            retry,
        } = &built
        else {
            unreachable!()
        };
        assert_eq!(
            ToolOutput::error_model_text(
                message,
                module.as_deref(),
                code.as_deref(),
                detail.as_deref(),
                *nothing_sent,
                retry.as_deref(),
            ),
            text.replace("supervised_not_registered", "d")
        );
    }

    /// A module that won't be back by itself isn't called again in a minute.
    #[test]
    fn a_module_not_expected_back_is_not_worth_a_retry() {
        let retry = |detail: serde_json::Value| {
            let output = super::ToolOutput::module_unavailable(
                "plexus",
                "store_damaged",
                detail.to_string(),
            );
            let super::ToolOutput::Error { retry, .. } = output else {
                unreachable!()
            };
            retry.unwrap()
        };
        let back = serde_json::json!({"expected_back": true, "reason": "updating"});
        let gone = serde_json::json!({"expected_back": false, "retryable": false});
        assert_eq!(retry(back), super::TOOL_PLANE_UNAVAILABLE_RETRY);
        assert_eq!(retry(gone), super::TOOL_PLANE_NOT_EXPECTED_BACK_RETRY);
    }

    /// The runner contract caps `retry` at one line of 256 bytes; the constants the plane
    /// sends must stay inside it.
    #[test]
    fn module_unavailable_retry_is_one_short_line() {
        use super::{
            MODULE_UNAVAILABLE_RETRY_MAX_BYTES, TOOL_PLANE_NOT_EXPECTED_BACK_RETRY,
            TOOL_PLANE_UNAVAILABLE_RETRY,
        };
        for line in [
            TOOL_PLANE_UNAVAILABLE_RETRY,
            TOOL_PLANE_NOT_EXPECTED_BACK_RETRY,
        ] {
            assert!(line.len() <= MODULE_UNAVAILABLE_RETRY_MAX_BYTES);
            assert!(!line.contains(['\n', '\r']));
        }
        let super::ToolOutput::Error {
            retry,
            nothing_sent,
            ..
        } = super::ToolOutput::module_unavailable("aft", "target_unavailable", "d")
        else {
            unreachable!()
        };
        assert_eq!(retry.as_deref(), Some(TOOL_PLANE_UNAVAILABLE_RETRY));
        assert_eq!(nothing_sent, Some(true));
    }

    /// A daemon detail that spans lines and runs past 1 KiB is stored as one line cut to
    /// 1024 bytes on a char boundary: every line break becomes a space, and a multi-byte
    /// char straddling the limit is dropped whole rather than split.
    #[test]
    fn module_unavailable_detail_is_one_line_of_at_most_1_kib() {
        use super::{bound_module_unavailable_detail, MODULE_UNAVAILABLE_DETAIL_MAX_BYTES};
        // 1021 ASCII bytes once the CRLF collapses to one space, then a 4-byte char that
        // would end at byte 1025.
        let mut raw = String::from("first line\nsecond\r\nthird\rfourth ");
        while raw.len() < 1022 {
            raw.push('x');
        }
        raw.push('🦀');
        raw.push_str("\ntail that must be cut");
        let bounded = bound_module_unavailable_detail(&raw);
        assert!(
            bounded.len() <= MODULE_UNAVAILABLE_DETAIL_MAX_BYTES,
            "{}",
            bounded.len()
        );
        assert_eq!(bounded.len(), 1021, "the straddling char is dropped whole");
        assert!(!bounded.contains(['\n', '\r']), "{bounded}");
        assert!(
            bounded.starts_with("first line second third fourth "),
            "{bounded}"
        );
        assert!(!bounded.contains('🦀'));
        // The constructor applies the same bound to what it stores.
        let super::ToolOutput::Error { detail, .. } =
            super::ToolOutput::module_unavailable("aft", "target_unavailable", raw)
        else {
            unreachable!()
        };
        assert_eq!(detail.as_deref(), Some(bounded.as_str()));
        // A short single-line detail is kept exactly as given.
        assert_eq!(
            bound_module_unavailable_detail("supervised_not_registered"),
            "supervised_not_registered"
        );
    }

    /// The members of an attributed outage error, for the contract-shape tests below.
    fn outage_members(
        module: &str,
        code: &str,
        detail: &str,
    ) -> (String, Option<String>, Option<String>, Option<String>) {
        let super::ToolOutput::Error {
            message,
            module,
            code,
            detail,
            nothing_sent,
            retry,
        } = super::ToolOutput::module_unavailable(module, code, detail)
        else {
            unreachable!()
        };
        // Whatever is left out, the result stays an attributed outage.
        assert_eq!(nothing_sent, Some(true));
        assert_eq!(retry.as_deref(), Some(super::TOOL_PLANE_UNAVAILABLE_RETRY));
        (message, module, code, detail)
    }

    /// A code outside `^[a-z][a-z0-9_]{0,63}$` is left out rather than emitted; the message
    /// and the other members are unchanged.
    #[test]
    fn an_out_of_grammar_code_is_omitted() {
        for bad in [
            "Target_unavailable",
            "9lives",
            "target-unavailable",
            "",
            "a b",
        ] {
            let (message, module, code, detail) = outage_members("aft", bad, "d");
            assert_eq!(message, super::TOOL_PLANE_UNAVAILABLE_MESSAGE);
            assert_eq!(code, None, "{bad:?} must be omitted");
            assert_eq!(module.as_deref(), Some("aft"));
            assert_eq!(detail.as_deref(), Some("d"));
        }
        let too_long = format!("a{}", "b".repeat(64));
        assert_eq!(outage_members("aft", &too_long, "d").2, None);
        let longest = format!("a{}", "b".repeat(63));
        assert_eq!(outage_members("aft", &longest, "d").2, Some(longest));
        assert_eq!(
            outage_members("aft", "module_timeout2", "d").2.as_deref(),
            Some("module_timeout2")
        );
    }

    /// An empty detail is never emitted as an empty member, and nor is one that bounds to
    /// nothing.
    #[test]
    fn an_empty_detail_is_omitted() {
        let (message, module, code, detail) = outage_members("aft", "target_unavailable", "");
        assert_eq!(message, super::TOOL_PLANE_UNAVAILABLE_MESSAGE);
        assert_eq!(detail, None);
        assert_eq!(module.as_deref(), Some("aft"));
        assert_eq!(code.as_deref(), Some("target_unavailable"));
    }

    /// A module id over 255 bytes, one with a control character, and an empty one are left
    /// out; the rest of the result is unchanged.
    #[test]
    fn an_out_of_contract_module_is_omitted() {
        let long = "m".repeat(300);
        for bad in [long.as_str(), "aft\u{7}", "af\nt", ""] {
            let (message, module, code, detail) = outage_members(bad, "target_unavailable", "d");
            assert_eq!(message, super::TOOL_PLANE_UNAVAILABLE_MESSAGE);
            assert_eq!(module, None, "{bad:?} must be omitted");
            assert_eq!(code.as_deref(), Some("target_unavailable"));
            assert_eq!(detail.as_deref(), Some("d"));
        }
        let longest = "m".repeat(255);
        assert_eq!(outage_members(&longest, "x", "d").1, Some(longest));
    }

    /// A module id with a space and non-ASCII characters fits the contract and is kept.
    #[test]
    fn a_non_ascii_module_with_a_space_is_kept() {
        let id = "mödule äft";
        assert_eq!(
            outage_members(id, "target_unavailable", "d").1.as_deref(),
            Some(id)
        );
    }
    #[test]
    fn image_only_placeholders_are_recognised_and_mixed_content_is_not() {
        use super::{is_image_only_placeholder, non_text_tool_content_placeholder};
        let image = non_text_tool_content_placeholder("image", Some("image/png"), Some(8));
        assert_eq!(
            image,
            "[non-text tool content omitted: type=image mimeType=image/png data≈8 bytes]"
        );
        assert!(is_image_only_placeholder(&image));
        assert!(is_image_only_placeholder(&format!("{image}{image}")));
        assert!(is_image_only_placeholder(
            &non_text_tool_content_placeholder("image", None, None)
        ));
        assert!(!is_image_only_placeholder(&format!("before{image}")));
        assert!(!is_image_only_placeholder(&format!("{image} after")));
        assert!(!is_image_only_placeholder(
            &non_text_tool_content_placeholder("audio", Some("audio/wav"), Some(4))
        ));
        assert!(!is_image_only_placeholder(
            &non_text_tool_content_placeholder("images", None, None)
        ));
        assert!(!is_image_only_placeholder(""));
    }

    use super::*;

    #[test]
    fn unknown_provider_finish_reason_uses_the_other_fallback_only_for_callers() {
        #[derive(Deserialize)]
        struct CallerRead {
            #[serde(deserialize_with = "deserialize_caller_finish_reason")]
            finish_reason: FinishReason,
            #[serde(
                default,
                deserialize_with = "deserialize_optional_caller_finish_reason"
            )]
            final_step_finish_reason: Option<FinishReason>,
        }
        let read: CallerRead = serde_json::from_str(
            r#"{"finish_reason":"future_reason","final_step_finish_reason":"future_reason"}"#,
        )
        .unwrap();
        assert_eq!(read.finish_reason, FinishReason::Other);
        assert_eq!(read.final_step_finish_reason, Some(FinishReason::Other));
        let known: CallerRead = serde_json::from_str(r#"{"finish_reason":"tool_calls"}"#).unwrap();
        assert_eq!(known.finish_reason, FinishReason::ToolCalls);
        assert_eq!(known.final_step_finish_reason, None);
        assert_eq!(
            serde_json::to_string(&FinishReason::Other).unwrap(),
            "\"other\""
        );

        // The closed enum, which durable records use, still refuses a value it does not know.
        assert!(serde_json::from_str::<FinishReason>("\"future_reason\"").is_err());
    }

    fn text_message(role: Role, text: &str) -> Message {
        Message::new(
            role,
            vec![ContentBlock::Text {
                text: text.to_string().into(),
            }],
        )
    }

    fn assert_incremental_matches_full(mut prompt: Vec<Message>, start: usize, expected: usize) {
        let mut reference = prompt.clone();
        stamp_ordinals(&mut reference);
        assert_eq!(stamp_ordinals_from(&mut prompt, start), expected);
        assert_eq!(prompt, reference);
    }

    #[test]
    fn incremental_stamping_matches_full_stamping_for_every_run_entry_mode() {
        assert_incremental_matches_full(
            vec![
                text_message(Role::System, "system"),
                text_message(Role::User, "fresh input"),
            ],
            0,
            2,
        );

        let mut resumed = vec![text_message(Role::User, "prior input")];
        stamp_ordinals(&mut resumed);
        let resumed_prefix_len = resumed.len();
        resumed.push(text_message(Role::Assistant, "prior call"));
        resumed.push(text_message(Role::Tool, "resumed result"));
        assert_incremental_matches_full(resumed, resumed_prefix_len, 2);

        let mut appended = vec![
            text_message(Role::User, "prior input"),
            text_message(Role::Assistant, "prior answer"),
        ];
        stamp_ordinals(&mut appended);
        let appended_prefix_len = appended.len();
        appended.push(text_message(Role::User, "appended input"));
        assert_incremental_matches_full(appended, appended_prefix_len, 1);
    }

    #[test]
    #[should_panic(expected = "ordinal prefix must be append-only stable")]
    fn incremental_stamping_rejects_an_unstable_prefix() {
        let mut prompt = vec![
            text_message(Role::User, "prefix"),
            text_message(Role::Assistant, "tail"),
        ];
        stamp_ordinals(&mut prompt);
        prompt[0].ordinal = Some(9);
        stamp_ordinals_from(&mut prompt, 1);
    }

    #[test]
    fn incremental_tool_loop_stamps_each_new_message_once() {
        const PREFIX_LEN: usize = 128;
        const STEPS: usize = 32;

        let mut prompt: Vec<_> = (0..PREFIX_LEN)
            .map(|index| text_message(Role::User, &format!("prefix-{index}")))
            .collect();
        stamp_ordinals(&mut prompt);
        let mut stamped_len = prompt.len();
        let mut assignments = 0;

        for step in 0..STEPS {
            prompt.push(text_message(Role::Assistant, &format!("call-{step}")));
            prompt.push(text_message(Role::Tool, &format!("result-{step}")));
            assignments += stamp_ordinals_from(&mut prompt, stamped_len);
            stamped_len = prompt.len();
        }

        assert_eq!(assignments, 2 * STEPS);
        let mut reference = prompt.clone();
        stamp_ordinals(&mut reference);
        assert_eq!(prompt, reference);
    }

    #[test]
    fn legacy_message_without_cache_prefix_round_trips_identical_bytes() {
        let bytes = br#"{"role":"user","content":[{"type":"text","text":"hello"}]}"#;
        let message: Message = serde_json::from_slice(bytes).unwrap();
        assert_eq!(message.cache_prefix_blocks, None);
        assert_eq!(serde_json::to_vec(&message).unwrap(), bytes);
    }

    #[test]
    fn legacy_redacted_reasoning_defaults_to_unscoped_format() {
        let encoded = r#"{"type":"redacted_reasoning","data":"legacy-blob"}"#;
        let block: ContentBlock = serde_json::from_str(encoded).expect("legacy block decodes");
        assert_eq!(
            block,
            ContentBlock::RedactedReasoning {
                data: "legacy-blob".into(),
                provider_format: None,
            }
        );
        assert_eq!(serde_json::to_string(&block).unwrap(), encoded);
    }
}
