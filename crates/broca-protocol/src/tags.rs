//! Runner-owned tags: the `§N§` numbers a session's parts show the model ([`tag_mark`] is the
//! llm-runner contract's spelling).
//!
//! Under the stored-ledger rules (`runner-tags/v1`) a number was assigned to every part when
//! broca wrote the record carrying it, and stored in that record. Under the computed rules
//! (`runner-tags/v2`) no log record stores a number: a part shows a number only when it
//! counts and its run renders tags, numbered in the order a request renders the transcript
//! ([`number_message`]), and the model's own tag notation is cleaned wherever its text is exposed
//! ([`exposed_message`]).
//!
//! Tags are metadata, never message content: a message's stored bytes, its serialized form and
//! its equality ignore them. Only a run frozen with `render_tags` shows them to the model, in
//! the rendered request (see [`render_tags_into`]).

use std::sync::Arc;

// Recorded v1 requests keep the exact tag-rendering bytes of their original contract.

use serde::{Deserialize, Serialize};

pub mod compaction;

pub mod v1 {
    pub use cortexkit_role_llm_runner_v1::tags::{
        anchor, parse_tag, truncate_part, Anchor, Marker, MarkerCheckpoint, PartContainer,
        PartKind, SetupCheckpoint, TruncateMode,
    };
}
pub use cortexkit_role_llm_runner_v1::tags::NumberingOverflow;
use cortexkit_role_llm_runner_v1::tags::{PartKind, RenderedPart};

use crate::content::{ContentBlock, Message, Role, ToolOutput};

#[cfg(test)]
#[path = "tags/clean_comparison_tests.rs"]
mod clean_comparison_tests;

/// The contract spelling of tag `tag`: `§N§`.
pub fn tag_mark(tag: u64) -> String {
    cortexkit_role_llm_runner_v1::tags::format_tag(tag).expect("stored tag numbers are positive")
}

/// The tags of one message: one tag per content block, in block order. Serialized as a bare
/// array of numbers. A record written before its session's tags were on has no tags at all,
/// never a partial list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct MessageTags {
    pub parts: Vec<u64>,
}

impl MessageTags {
    pub fn new(parts: Vec<u64>) -> Self {
        Self { parts }
    }

    /// The highest tag this message holds.
    pub fn max_tag(&self) -> Option<u64> {
        self.parts.iter().copied().max()
    }
}

/// The tags of one transcript message's parts, as the transcript holds them: one entry per
/// content block, in block order. Each part carries its own tag, so a message assembled from
/// several records (a tool turn's results, one record per call) has each result's tag in its
/// position. An entry is `None` for a part that shows no number: under the stored-ledger rules
/// only a part written before its session's tags were on, under the computed rules every part
/// that does not count or whose run renders no tags.
///
/// A message written under the stored-ledger rules (`runner-tags/v1`) carries only its parts'
/// stored numbers and serializes as a bare array of numbers and `null`s, the form the store has
/// always kept beside each message row. A message written under the computed rules
/// (`runner-tags/v2`) also carries [`ComputedTags`], and serializes as
/// `{"parts": [...], "computed": {...}}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartTags {
    pub parts: Vec<Option<u64>>,
    /// The computed rules this message was written and numbered under; `None` for a message
    /// whose numbers the stored ledger assigned.
    pub computed: Option<ComputedTags>,
}

/// How a message written under the computed tag rules is numbered and exposed.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComputedTags {
    /// Whether the run that wrote the message rendered tags. Only then do its counted parts
    /// carry numbers.
    pub render: bool,
    /// Whether the model's own text in the message is cleaned of tag notation on every
    /// exposure: the writing run rendered tags and was not a structured-output run whose final
    /// text is its output. Applies to assistant text only.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub clean: bool,
    /// The rule projected from the transcript facts, not part of the serialized tag map.
    #[serde(skip)]
    pub reply_cleaning: ReplyCleaning,
    /// The highest number shown before this message's first part, so its counted parts are
    /// numbered `base + 1`, `base + 2`, ... in block order. Derived from the transcript, never
    /// recorded in the session's log; it lets a reader that holds only the last stored message
    /// continue numbering after it.
    pub base: u64,
}

/// Names the cleaning rule only when it isn't the original one, as a stored row does. The run
/// loop's recorded requests are compared by this form (`broca_test_support::pins`), so a request
/// without another rule still equals its recording from before there was one.
impl std::fmt::Debug for ComputedTags {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            render,
            clean,
            reply_cleaning,
            base,
        } = self;
        let mut tags = f.debug_struct("ComputedTags");
        tags.field("render", render).field("clean", clean);
        if *reply_cleaning != ReplyCleaning::LEGACY {
            tags.field("reply_cleaning", reply_cleaning);
        }
        tags.field("base", base).finish()
    }
}

impl Serialize for PartTags {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match &self.computed {
            None => self.parts.serialize(serializer),
            Some(computed) => {
                #[derive(Serialize)]
                struct Computed<'a> {
                    parts: &'a [Option<u64>],
                    computed: &'a ComputedTags,
                }
                Computed {
                    parts: &self.parts,
                    computed,
                }
                .serialize(serializer)
            }
        }
    }
}

impl<'de> Deserialize<'de> for PartTags {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Stored {
            Ledger(Vec<Option<u64>>),
            Computed {
                parts: Vec<Option<u64>>,
                computed: ComputedTags,
            },
        }
        Ok(match Stored::deserialize(deserializer)? {
            Stored::Ledger(parts) => PartTags {
                parts,
                computed: None,
            },
            Stored::Computed { parts, computed } => PartTags {
                parts,
                computed: Some(computed),
            },
        })
    }
}

impl PartTags {
    pub fn new(parts: Vec<Option<u64>>) -> Self {
        Self {
            parts,
            computed: None,
        }
    }

    /// Every part tagged, in order.
    pub fn all(parts: impl IntoIterator<Item = u64>) -> Self {
        Self::new(parts.into_iter().map(Some).collect())
    }

    /// `(block index, tag)` for every tagged part.
    pub fn tagged(&self) -> impl Iterator<Item = (usize, u64)> + '_ {
        self.parts
            .iter()
            .enumerate()
            .filter_map(|(index, tag)| tag.map(|tag| (index, tag)))
    }

    /// The highest number shown once this message is numbered: its highest part number, or
    /// for a computed message whose parts show none, the number before it.
    pub fn high(&self) -> u64 {
        let parts = self.parts.iter().flatten().copied().max().unwrap_or(0);
        self.computed
            .map_or(parts, |computed| computed.base.max(parts))
    }

    /// Whether the model's text in this message is cleaned on every exposure.
    pub fn cleans_model_text(&self) -> bool {
        self.computed.is_some_and(|computed| computed.clean)
    }

    fn reply_cleaning(&self) -> Option<ReplyCleaning> {
        self.computed
            .filter(|tags| tags.clean)
            .map(|tags| tags.reply_cleaning)
    }
}

impl From<&MessageTags> for PartTags {
    fn from(tags: &MessageTags) -> Self {
        Self::all(tags.parts.iter().copied())
    }
}

/// A message's tags as it is held in memory. Never serialized: the session's log keeps tags on
/// the records that carry the parts, and the store keeps them beside each message row.
///
/// Equality always holds, so two messages with the same content compare equal whether or not
/// their tags were attached. Tags are not content, and every equality check on messages in
/// this workspace is a check of content.
#[derive(Clone, Default)]
pub struct TagSlot {
    tags: Option<Arc<PartTags>>,
    /// Whether [`render_tags_into`] already prefixed this message's text, so that rendering
    /// the same prompt again leaves it unchanged.
    rendered: bool,
    delivery: Option<DeliveryAttribution>,
    /// Ride texts held out of this tool message's results, in the order the request shows them.
    /// Set when a run's frozen render config asks for rides as their own text blocks
    /// after the turn's tool results (see `broca_provider::wire::RidePlacement`), and written
    /// by the Anthropic Messages renderer. Only runs admitted while the 12 November trial switch
    /// was on carry `after_results`; new runs never get it. Keep this until those stored runs no
    /// longer need rendering.
    /// Being outside the content, the texts take no part number and are never stored.
    pub(crate) rides_after_results: Option<Arc<Vec<String>>>,
    /// Marks plan text that must stay a system message, never a user message.
    pub plan_note: bool,
    /// The note uses the original string template and placement rules.
    pub legacy_plan_note: bool,
}

impl std::fmt::Debug for TagSlot {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut slot = formatter.debug_struct("TagSlot");
        slot.field("tags", &self.tags)
            .field("rendered", &self.rendered)
            .field("delivery", &self.delivery)
            .field("rides_after_results", &self.rides_after_results);
        if self.plan_note {
            slot.field("plan_note", &true);
        }
        slot.finish()
    }
}

/// Delivery metadata projected beside a message, never into its stored content. The
/// carrying tool id is resolved to its durable dispatch key by the read adapter.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeliveryAttribution {
    pub mode: crate::DeliveryMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
}

impl PartialEq for TagSlot {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for TagSlot {}

impl TagSlot {
    pub fn new(tags: Option<Arc<PartTags>>) -> Self {
        Self {
            tags,
            rendered: false,
            delivery: None,
            rides_after_results: None,
            plan_note: false,
            legacy_plan_note: false,
        }
    }

    /// The ride texts a request shows as their own text blocks after this tool message's
    /// results; empty for every message of a run that doesn't place rides that way.
    pub fn rides_after_results(&self) -> &[String] {
        self.rides_after_results
            .as_deref()
            .map_or(&[], Vec::as_slice)
    }

    /// Hold `rides` beside this tool message, replacing any held before. An empty list holds
    /// none.
    pub fn set_rides_after_results(&mut self, rides: Vec<String>) {
        self.rides_after_results = (!rides.is_empty()).then(|| Arc::new(rides));
    }

    pub fn delivery(&self) -> Option<&DeliveryAttribution> {
        self.delivery.as_ref()
    }

    pub fn set_delivery(&mut self, delivery: DeliveryAttribution) {
        self.delivery = Some(delivery);
    }

    pub fn get(&self) -> Option<&PartTags> {
        self.tags.as_deref()
    }

    pub fn shared(&self) -> Option<Arc<PartTags>> {
        self.tags.clone()
    }

    pub fn is_rendered(&self) -> bool {
        self.rendered
    }
}

/// The wire family whose assistant text blocks may show their tags (see [`TagRendering`]).
pub const ANTHROPIC_MESSAGES_FAMILY: &str = "anthropic_messages";

/// Which parts a run frozen with `render_tags` shows tags in, for the wire family it renders
/// to. Tagged user text blocks and tagged tool-result text outputs always show them. Assistant
/// text shows them only on Anthropic Messages, where a live check confirmed that a tagged text
/// block beside unchanged signed thinking is accepted and keeps the cache. Every other family's
/// assistant parts keep their tags as metadata only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TagRendering {
    /// Plain assistant `text` blocks show their tag. Never thinking, encrypted reasoning,
    /// tool calls or a text block carrying provider state.
    pub assistant_text: bool,
    /// Frozen admission opt-in for image labels on multipart notice text. Older runs
    /// treated those text parts literally, including transcripts supplied by import.
    pub image_notice_labels: bool,
}

impl TagRendering {
    /// The rendering for the wire family `family_id` names (the frozen render config's
    /// `family_id`); an unknown or absent family shows no assistant tags.
    pub fn for_family(family_id: Option<&str>) -> Self {
        Self {
            assistant_text: family_id == Some(ANTHROPIC_MESSAGES_FAMILY),
            image_notice_labels: false,
        }
    }

    /// The rendering for a run whose provider froze `frozen_render_config`.
    pub fn for_render_config(frozen_render_config: &serde_json::Value) -> Self {
        let mut rendering = Self::for_family(
            frozen_render_config
                .get("family_id")
                .and_then(serde_json::Value::as_str),
        );
        rendering.image_notice_labels = frozen_render_config
            .get("image_notice_labels")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);
        rendering
    }
}

/// Show the tags of `messages`' tagged parts in place, as `rendering` allows: `§N§ ` before
/// each user text block and each tool-result text output, and, where the family allows it,
/// in each plain assistant text block. Used only to build the model's view of a run frozen with
/// `render_tags`; stored records are never changed.
///
/// An assistant text that already begins with a tag mark (the model wrote one, possibly the
/// wrong number) is shown with the part's own tag in that mark's place; any other text gets the
/// mark and a space prepended.
///
/// Untouched: system messages, thinking and encrypted reasoning, tool-call arguments, blocks
/// with provider state, tool-result JSON, denial and error outputs, assistant parts where the
/// family shows none, and any message without tags. A message is rendered at most once, so
/// calling this again over a prompt that already holds rendered messages changes nothing. Its
/// output depends only on the stored text and its tag, so every later render of the part, on a
/// resume or a cache warm too, is byte-identical.
pub fn render_tags_into(messages: &mut [Message], rendering: TagRendering) {
    for message in messages {
        render_message_tags(message, rendering);
    }
}

fn render_message_tags(message: &mut Message, rendering: TagRendering) {
    if message.tags.rendered {
        return;
    }
    let Some(tags) = message.tags.tags.clone() else {
        return;
    };
    message.tags.rendered = true;
    // A message written under the computed rules renders by them: its own numbers, the
    // model's text cleaned, an image-only result as its label. The stored-ledger rules below
    // stay exactly as they were for every message written under them.
    if let Some(computed) = tags.computed {
        render_computed(
            message,
            &tags,
            computed,
            true,
            rendering.image_notice_labels,
        );
        return;
    }
    let role = message.role;
    for (block, tag) in message.content.iter_mut().zip(tags.parts.iter()) {
        let Some(tag) = tag else {
            continue;
        };
        match (role, block) {
            (Role::User, ContentBlock::Text { text }) => prefix(text, *tag),
            (Role::Assistant, ContentBlock::Text { text }) if rendering.assistant_text => {
                retag(text, *tag)
            }
            (Role::User | Role::Tool, ContentBlock::ToolResult(result)) => {
                if let ToolOutput::Text { text } = &mut result.output {
                    prefix(text, *tag);
                }
            }
            _ => {}
        }
    }
}

fn prefix(text: &mut crate::text::Text, tag: u64) {
    let mark = tag_mark(tag);
    let mut rendered = String::with_capacity(mark.len() + 1 + text.len());
    rendered.push_str(&mark);
    rendered.push(' ');
    rendered.push_str(text);
    *text = rendered.into();
}

/// The length in bytes of the `§N§` mark `text` begins with, if it begins with one.
fn leading_mark_len(text: &str) -> Option<usize> {
    let rest = text.strip_prefix('§')?;
    let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
    if digits == 0 {
        return None;
    }
    rest[digits..]
        .strip_prefix('§')
        .map(|_| 2 * '§'.len_utf8() + digits)
}

/// Show `tag` at the start of an assistant text: in place of a mark the text already begins
/// with, or else prepended with a space.
fn retag(text: &mut crate::text::Text, tag: u64) {
    match leading_mark_len(text) {
        Some(len) => *text = format!("{}{}", tag_mark(tag), &text[len..]).into(),
        None => prefix(text, tag),
    }
}

/// The rules a run frozen under the computed tag rules (`runner-tags/v2`) writes its messages
/// by: whether it renders tags, and whether the model's text it writes is cleaned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ComputedRules {
    pub render: bool,
    pub clean: bool,
}

/// A supported plan version's assistant reply cleaning rule. Older replies predate the field
/// that selects the rule; their bytes always come from version 3.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct ReplyCleaning(u32);

impl ReplyCleaning {
    pub const LEGACY: Self = Self(3);
    pub const SECTION_SIGNS: Self = Self(6);

    pub fn from_plan_version(version: u32) -> Option<Self> {
        (2..=Self::SECTION_SIGNS.0)
            .contains(&version)
            .then_some(Self(version))
    }

    /// The rule a run uses for a new reply, before there are any stored reply facts.
    pub fn for_run(plan: Option<u32>) -> Self {
        if plan.is_some_and(|plan| plan >= 6) {
            Self::SECTION_SIGNS
        } else {
            Self::LEGACY
        }
    }

    pub fn plan_version(self) -> u32 {
        self.0
    }

    pub fn clean(self, text: &str) -> cortexkit_compaction_view::clean::CleanedReply {
        cortexkit_compaction_view::clean::clean_reply_for_plan(self.0, text)
            .expect("a reply cleaning rule is a supported plan version")
    }

    /// Omit the stored rule when exposing this reply with the legacy rule gives the same text.
    pub fn when_text_differs_from_legacy(self, message: &Message) -> Option<Self> {
        (self != Self::LEGACY
            && message.role == Role::Assistant
            && message.content.iter().any(|block| match block {
                ContentBlock::Text { text } | ContentBlock::TextWithState { text, .. } => {
                    text.contains('§') && self.clean(text).text != Self::LEGACY.clean(text).text
                }
                _ => false,
            }))
        .then_some(self)
    }
}

impl Default for ReplyCleaning {
    fn default() -> Self {
        Self::LEGACY
    }
}

/// What a part of a `role` message is, as tag numbering sees it (llm-runner §9.6), with
/// `clean` saying whether the model's text in it is cleaned on exposure. `None` for a part no
/// rule names and that never shows a number: a tool result whose output is structured JSON,
/// which a provider receives as a value a number cannot prefix.
pub fn part_kind(
    role: Role,
    block: &ContentBlock,
    clean: Option<ReplyCleaning>,
) -> Option<PartKind> {
    let text_kind = |text: &str, kind: PartKind| {
        if text.is_empty() {
            PartKind::EmptyText
        } else {
            kind
        }
    };
    Some(match block {
        // Runner tags currently assign no number to a standalone media block.
        ContentBlock::Media(_) => return None,
        // A server-side fallback handoff is provider bookkeeping, not text the model wrote, so
        // it never shows a number.
        ContentBlock::ProviderFallback { .. } => return None,
        // Persistent-reasoning timing items are provider bookkeeping too: never numbered.
        ContentBlock::ProviderItem { .. } => return None,
        ContentBlock::Text { text } | ContentBlock::TextWithState { text, .. } => match role {
            Role::System => PartKind::TurnSystem,
            Role::Assistant => text_kind(&exposed_model_text(clean, text), PartKind::AssistantText),
            Role::Tool => text_kind(text, PartKind::ToolResultText),
            Role::User => text_kind(text, PartKind::UserText),
        },
        ContentBlock::Reasoning { .. } | ContentBlock::RedactedReasoning { .. } => {
            PartKind::Reasoning
        }
        ContentBlock::ToolCall(_) => PartKind::ToolCall,
        ContentBlock::ToolResult(result) => match &result.output {
            ToolOutput::Text { text }
                if crate::content::is_image_only_placeholder(text)
                    || crate::content::is_image_only_notice(text) =>
            {
                PartKind::ToolResultImageOnly
            }
            ToolOutput::Text { text } => text_kind(text, PartKind::ToolResultText),
            ToolOutput::Error { message, .. } | ToolOutput::Denied { reason: message } => {
                text_kind(message, PartKind::ToolResultText)
            }
            ToolOutput::Json { .. } => return None,
            ToolOutput::Parts { parts } => parts_numbering(parts, false).0,
        },
    })
}

// Map storage once for the shared contract's classification and placement rules. Numbering
// and rendering must see the same blocks, including empty text and every media reference.
fn parts_numbering(
    parts: &[crate::ToolOutputPart],
    notice_labels: bool,
) -> (PartKind, Option<usize>) {
    use cortexkit_role_llm_runner_v1::tags::{
        numbered_block_index, tool_result_kind, ToolResultBlock,
    };
    // A capture failure is text in storage. Use the shared image-only rule only when
    // the entire result has image notices or images; mixed original text keeps its old bytes.
    let image_only = notice_labels
        && parts.iter().all(|part| match part {
            crate::ToolOutputPart::Media { media } => media.kind == crate::MediaKind::Image,
            crate::ToolOutputPart::Text { text } => {
                text.is_empty()
                    || crate::content::is_image_only_notice(text)
                    || text
                        .split('\n')
                        .all(crate::content::is_generated_image_notice)
            }
        });
    let blocks: Vec<_> = parts
        .iter()
        .map(|part| match part {
            crate::ToolOutputPart::Text { text } if image_only && !text.is_empty() => {
                ToolResultBlock::Image
            }
            crate::ToolOutputPart::Text { text } => ToolResultBlock::Text(text),
            crate::ToolOutputPart::Media { media } => match media.kind {
                crate::MediaKind::Image => ToolResultBlock::Image,
                _ => ToolResultBlock::Media,
            },
        })
        .collect();
    (tool_result_kind(&blocks), numbered_block_index(&blocks))
}

/// The model's text as every exposure shows it: cleaned by the selected rule, else as
/// stored. The view library owns the reply-cleaning contract.
pub fn exposed_model_text(clean: Option<ReplyCleaning>, text: &str) -> std::borrow::Cow<'_, str> {
    if let Some(clean) = clean {
        std::borrow::Cow::Owned(clean.clean(text).text)
    } else {
        std::borrow::Cow::Borrowed(text)
    }
}

/// Whether [`part_kind`] cleans a message of `role` written under `rules`: only a model's replies
/// are cleaned.
pub fn cleans(rules: ComputedRules, role: Role) -> bool {
    rules.clean && role == Role::Assistant
}

/// The number each block takes, numbered after `base` from its [`part_kind`] (`None` for a block
/// that has none): a part counts when a run renders tags and llm-runner counts its kind, and
/// counted parts take numbers in block order.
pub fn number_kinds(
    kinds: impl IntoIterator<Item = Option<PartKind>>,
    render: bool,
    base: u64,
) -> Result<Vec<Option<u64>>, NumberingOverflow> {
    let mut blocks = 0;
    // The parts that count, with their block positions as their rendered order.
    let counted: Vec<(usize, RenderedPart)> = kinds
        .into_iter()
        .enumerate()
        .inspect(|_| blocks += 1)
        .filter_map(|(index, kind)| {
            let kind = kind?;
            (render && cortexkit_role_llm_runner_v1::tags::counts(kind))
                .then(|| (index, RenderedPart::new(kind, index as u64)))
        })
        .collect();
    let rendered: Vec<RenderedPart> = counted.iter().map(|(_, part)| *part).collect();
    let numbers = cortexkit_role_llm_runner_v1::tags::try_number_parts(base, &rendered)?;
    let mut parts = vec![None; blocks];
    for ((index, _), number) in counted.iter().zip(numbers) {
        parts[*index] = number;
    }
    Ok(parts)
}

/// Number `message`, written under `rules`, after `high`, the highest number shown before it,
/// and raise `high` past its counted parts. A part counts exactly when [`part_kind`] says it
/// does; only a run that renders tags numbers anything. The parts are numbered in block order,
/// the order a request renders them, by llm-runner's `tags::try_number_parts`. Numbering that
/// would pass `u64::MAX` is refused with its `NumberingOverflow`, and the message is left as
/// it was: no two parts ever show one number.
pub fn number_message(
    message: &mut Message,
    rules: ComputedRules,
    high: &mut u64,
) -> Result<(), NumberingOverflow> {
    number_message_with_rule(message, rules, ReplyCleaning::LEGACY, high)
}

/// Number a message using the same cleaning rule its readers will use.
pub fn number_message_with_rule(
    message: &mut Message,
    rules: ComputedRules,
    reply_cleaning: ReplyCleaning,
    high: &mut u64,
) -> Result<(), NumberingOverflow> {
    let clean = cleans(rules, message.role).then_some(reply_cleaning);
    let base = *high;
    let kinds = message
        .content
        .iter()
        .map(|block| part_kind(message.role, block, clean));
    let parts = number_kinds(kinds, rules.render, base)?;
    *high = parts.iter().flatten().copied().max().unwrap_or(base);
    message.set_tags(Some(Arc::new(PartTags {
        parts,
        computed: Some(ComputedTags {
            render: rules.render,
            clean: rules.clean,
            reply_cleaning,
            base,
        }),
    })));
    Ok(())
}

/// The highest number `messages` show, numbered as they are: where numbering continues after
/// them.
pub fn high_after(messages: &[Message]) -> u64 {
    messages
        .iter()
        .filter_map(Message::part_tags)
        .map(PartTags::high)
        .max()
        .unwrap_or(0)
}

/// Whether `message`'s model text is cleaned on exposure: an assistant message a
/// tag-rendering run wrote under the computed rules.
pub fn cleans_model_text(message: &Message) -> bool {
    message_cleaning(message).is_some()
}

fn message_cleaning(message: &Message) -> Option<ReplyCleaning> {
    if message.role == Role::Assistant {
        message.part_tags().and_then(PartTags::reply_cleaning)
    } else {
        None
    }
}

/// `message` as every exposure shows it: the model's text cleaned where the run that wrote it
/// cleans ([`cleans_model_text`]), and otherwise unchanged. Never touches reasoning, tool-call
/// arguments or tool results.
pub fn exposed_message(message: &Message) -> std::borrow::Cow<'_, Message> {
    exposed_reply(message, message_cleaning(message))
}

/// `message` with the model's text cleaned by `clean`, if set, when the message
/// is the model's own (an assistant message), and otherwise unchanged. Only text parts change:
/// reasoning, tool-call arguments and tool results never do. Pass the original stored text:
/// cleaning can expose a section reference that resembles an incomplete leading part number.
///
/// A reply whose reasoning no request may send names the model that wrote it here
/// ([`Message::made_by`]), never the mark that it is stored with.
pub fn exposed_reply(
    message: &Message,
    clean: Option<ReplyCleaning>,
) -> std::borrow::Cow<'_, Message> {
    if message.reasoning_is_only_shown() {
        let mut exposed = message.clone();
        exposed.origin = message.made_by().map(std::borrow::Cow::into_owned);
        let exposed = exposed_reply(&exposed, clean).into_owned();
        return std::borrow::Cow::Owned(exposed);
    }
    if clean.is_none() || message.role != Role::Assistant {
        return std::borrow::Cow::Borrowed(message);
    }
    let mut exposed = message.clone();
    for block in &mut exposed.content {
        if let ContentBlock::Text { text } | ContentBlock::TextWithState { text, .. } = block {
            if let std::borrow::Cow::Owned(cleaned) = exposed_model_text(clean, text) {
                *text = cleaned.into();
            }
        }
    }
    std::borrow::Cow::Owned(exposed)
}

/// The exposed content of part `index` of `message`, as `session.resolve` answers it: a text
/// part's exposed text, or any other part's complete stored encoding.
pub fn exposed_part_text(message: &Message, index: usize) -> Option<String> {
    let block = message.content.get(index)?;
    Some(match block {
        ContentBlock::Text { text } | ContentBlock::TextWithState { text, .. } => {
            exposed_model_text(message_cleaning(message), text).into_owned()
        }
        other => part_text(other),
    })
}

/// Show a computed message's numbers, cleaned text and image labels in place, the way a run
/// that renders tags sends it (`render` true), or only its cleaned text (`render` false, a run
/// that renders no tags but resends replies an earlier tag-rendering run wrote).
fn render_computed(
    message: &mut Message,
    tags: &PartTags,
    computed: ComputedTags,
    render: bool,
    notice_labels: bool,
) {
    let role = message.role;
    for (block, number) in message.content.iter_mut().zip(tags.parts.iter()) {
        let number = number.filter(|_| render);
        match (role, block) {
            (Role::Assistant, ContentBlock::Text { text })
            | (Role::Assistant, ContentBlock::TextWithState { text, .. }) => {
                let exposed =
                    exposed_model_text(computed.clean.then_some(computed.reply_cleaning), text);
                let rendered = match number {
                    Some(number) => {
                        cortexkit_role_llm_runner_v1::tags::render_counted_text(number, &exposed)
                            .into()
                    }
                    None => match exposed {
                        std::borrow::Cow::Owned(cleaned) => cleaned.into(),
                        // Unchanged: the text keeps its one shared allocation.
                        std::borrow::Cow::Borrowed(_) => text.clone(),
                    },
                };
                *text = rendered;
            }
            (Role::User, ContentBlock::Text { text }) => {
                if let Some(number) = number {
                    *text = cortexkit_role_llm_runner_v1::tags::render_counted_text(number, text)
                        .into();
                }
            }
            (Role::User | Role::Tool, ContentBlock::ToolResult(result)) => {
                let Some(number) = number else { continue };
                match &mut result.output {
                    ToolOutput::Text { text }
                        if crate::content::is_image_only_placeholder(text) =>
                    {
                        *text = cortexkit_role_llm_runner_v1::tags::image_label(number).into();
                    }
                    // The label carries the number; the notice lines after it keep telling the
                    // model that the images were not shown.
                    ToolOutput::Text { text } if crate::content::is_image_only_notice(text) => {
                        *text = format!(
                            "{}\n{text}",
                            cortexkit_role_llm_runner_v1::tags::image_label(number)
                        )
                        .into();
                    }
                    ToolOutput::Text { text } => {
                        *text =
                            cortexkit_role_llm_runner_v1::tags::render_counted_text(number, text)
                                .into();
                    }
                    ToolOutput::Error { message, .. } | ToolOutput::Denied { reason: message } => {
                        *message = cortexkit_role_llm_runner_v1::tags::render_counted_text(
                            number, message,
                        );
                    }
                    ToolOutput::Json { .. } => {}
                    ToolOutput::Parts { parts } => {
                        let (kind, index) = parts_numbering(parts, notice_labels);
                        if let Some(index) = index {
                            if let crate::ToolOutputPart::Text { text } = &mut parts[index] {
                                *text = cortexkit_role_llm_runner_v1::tags::render_counted_text(
                                    number, text,
                                )
                                .into();
                            }
                        } else {
                            let label = match kind {
                                PartKind::ToolResultImageOnly => {
                                    Some(cortexkit_role_llm_runner_v1::tags::image_label(number))
                                }
                                PartKind::ToolResultMediaOnly => {
                                    Some(cortexkit_role_llm_runner_v1::tags::media_label(number))
                                }
                                _ => None,
                            };
                            if let Some(text) = label {
                                parts.insert(0, crate::ToolOutputPart::Text { text: text.into() });
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }
}

/// Clean, in place, the model's text that earlier tag-rendering runs wrote under the computed
/// rules, for a request of a run that renders no tags. Messages written under the stored-ledger
/// rules, or by runs that render no tags, are untouched. A message is handled at most once.
pub fn clean_computed_into(messages: &mut [Message]) {
    for message in messages {
        if message.tags.rendered {
            continue;
        }
        let Some(tags) = message.tags.tags.clone() else {
            continue;
        };
        let Some(computed) = tags.computed else {
            continue;
        };
        message.tags.rendered = true;
        if computed.clean {
            render_computed(message, &tags, computed, false, false);
        }
    }
}

/// A text part's text, or any other part's complete stored encoding. Resolving a non-text
/// part must preserve its metadata as well as its payload.
pub fn part_text(block: &ContentBlock) -> String {
    match block {
        ContentBlock::Text { text } | ContentBlock::TextWithState { text, .. } => text.to_string(),
        _ => serde_json::to_string(block).expect("a stored content block serializes"),
    }
}

/// The runner's opaque key for part `index` of the message at transcript ordinal `ordinal`:
/// `m<ordinal>#<index>`, the same `<mid>#<block index>` form a consumer already composes.
pub fn part_key(ordinal: u64, index: usize) -> String {
    format!("m{ordinal}#{index}")
}

#[cfg(test)]
mod tests {
    #[test]
    fn legacy_frozen_imported_notice_parts_keep_their_text_bytes() {
        let notices = [
            "[image/png not shown to the model: this runner does not pass tool images to models yet]",
            "[media not shown: kind=image mime=image/png bytes=69 sha256=b1ff9c8ea3a7 reason=store_failed]",
        ];
        let mut message: Message = serde_json::from_value(serde_json::json!({
            "role":"tool", "content":[{"type":"tool_result", "tool_call_id":"photo",
                "output":{"kind":"parts", "parts":notices.map(|text| serde_json::json!({"kind":"text", "text":text}))}}]
        })).unwrap();
        number_message(
            &mut message,
            ComputedRules {
                render: true,
                clean: false,
            },
            &mut 6,
        )
        .unwrap();
        let recorded = serde_json::json!({"family_id":"anthropic_messages", "renderer_version":2});
        let restored: serde_json::Value =
            serde_json::from_slice(&serde_json::to_vec(&recorded).unwrap()).unwrap();
        render_tags_into(
            std::slice::from_mut(&mut message),
            TagRendering::for_render_config(&restored),
        );
        let ContentBlock::ToolResult(result) = &message.content[0] else {
            panic!("imported tool result")
        };
        assert_eq!(
            result.output,
            ToolOutput::Parts {
                parts: vec![
                    crate::ToolOutputPart::Text {
                        text: format!("§7§ {}", notices[0]).into()
                    },
                    crate::ToolOutputPart::Text {
                        text: notices[1].into()
                    },
                ]
            }
        );
    }

    #[test]
    fn resolve_non_text_content_preserves_the_stored_encoding() {
        let block = super::ContentBlock::Reasoning {
            text: "thought".into(),
            signature: Some("signed".into()),
        };
        assert_eq!(
            super::part_text(&block),
            r#"{"type":"reasoning","text":"thought","signature":"signed"}"#
        );
        assert_eq!(
            super::part_text(&super::ContentBlock::Text {
                text: "héllo".into()
            }),
            "héllo"
        );
    }
    use super::*;
    use crate::content::{ToolCall, ToolResult};
    use crate::ids::ToolCallId;

    fn tagged(mut message: Message, parts: Vec<u64>) -> Message {
        message.set_tags(Some(Arc::new(PartTags::all(parts))));
        message
    }

    #[test]
    fn rendering_prefixes_user_and_tool_text_once_and_no_assistant_part_by_default() {
        let user = tagged(
            Message::new(
                Role::User,
                vec![
                    ContentBlock::Text { text: "hi".into() },
                    ContentBlock::Text {
                        text: "there".into(),
                    },
                ],
            ),
            vec![1, 2],
        );
        let assistant = tagged(
            Message::new(
                Role::Assistant,
                vec![
                    ContentBlock::Text {
                        text: "answer".into(),
                    },
                    ContentBlock::Reasoning {
                        text: "think".into(),
                        signature: Some("sig".into()),
                    },
                    ContentBlock::ToolCall(ToolCall {
                        tool_call_id: ToolCallId("c".into()),
                        tool_name: "t".into(),
                        input: serde_json::json!({"a": 1}).into(),
                        thought_signature: Some("ts".into()),
                        provider_state: None,
                    }),
                ],
            ),
            vec![3, 4, 5],
        );
        let tool = tagged(
            Message::new(
                Role::Tool,
                vec![
                    ContentBlock::ToolResult(ToolResult {
                        tool_call_id: ToolCallId("c".into()),
                        output: ToolOutput::Text { text: "out".into() },
                        cut: None,
                        provider_error_code: None,
                        refused: false,
                        is_error: false,
                    }),
                    ContentBlock::ToolResult(ToolResult {
                        tool_call_id: ToolCallId("d".into()),
                        output: ToolOutput::Json {
                            value: serde_json::json!({"k": "v"}).into(),
                        },
                        cut: None,
                        provider_error_code: None,
                        refused: false,
                        is_error: false,
                    }),
                ],
            ),
            vec![6, 7],
        );
        let untagged = Message::new(Role::User, vec![ContentBlock::Text { text: "x".into() }]);
        let original_assistant = assistant.clone();
        let mut prompt = vec![user, assistant, tool, untagged.clone()];
        render_tags_into(&mut prompt, TagRendering::default());
        let once = format!("{prompt:?}");
        render_tags_into(&mut prompt, TagRendering::default());
        assert_eq!(
            format!("{prompt:?}"),
            once,
            "rendering twice changes nothing"
        );

        assert_eq!(
            prompt[0].content,
            vec![
                ContentBlock::Text {
                    text: "§1§ hi".into()
                },
                ContentBlock::Text {
                    text: "§2§ there".into()
                },
            ]
        );
        assert_eq!(prompt[1].content, original_assistant.content);
        let ContentBlock::ToolResult(first) = &prompt[2].content[0] else {
            panic!("tool result")
        };
        assert_eq!(
            first.output,
            ToolOutput::Text {
                text: "§6§ out".into()
            }
        );
        let ContentBlock::ToolResult(second) = &prompt[2].content[1] else {
            panic!("tool result")
        };
        assert_eq!(
            second.output,
            ToolOutput::Json {
                value: serde_json::json!({"k": "v"}).into()
            }
        );
        assert_eq!(prompt[3].content, untagged.content);
    }

    fn assistant(blocks: Vec<ContentBlock>, parts: Vec<u64>) -> Message {
        tagged(Message::new(Role::Assistant, blocks), parts)
    }

    fn text(text: &str) -> ContentBlock {
        ContentBlock::Text { text: text.into() }
    }

    /// Assistant text shows its tag on Anthropic Messages and on no other family.
    #[test]
    fn only_anthropic_shows_assistant_text_tags() {
        for family in [
            None,
            Some("openai_chat"),
            Some("openai_responses"),
            Some("openai_responses_chatgpt"),
            Some("gemini"),
            Some("google_codeassist"),
            Some("bedrock_converse"),
        ] {
            let mut prompt = vec![assistant(vec![text("answer")], vec![3])];
            render_tags_into(&mut prompt, TagRendering::for_family(family));
            assert_eq!(prompt[0].content, vec![text("answer")], "{family:?}");
        }
        let mut prompt = vec![assistant(vec![text("answer")], vec![3])];
        render_tags_into(
            &mut prompt,
            TagRendering::for_render_config(
                &serde_json::json!({"family_id": "anthropic_messages"}),
            ),
        );
        assert_eq!(prompt[0].content, vec![text("§3§ answer")]);
    }

    /// On Anthropic, only plain assistant text shows a tag. A mark the model wrote at the
    /// start is replaced by the part's own tag; thinking, encrypted reasoning, tool calls and
    /// text with provider state keep their bytes, and rendering twice changes nothing.
    #[test]
    fn anthropic_rendering_never_touches_thinking_tool_calls_or_provider_state() {
        use crate::content::{TextProviderFormat, TextProviderState};
        let untouched = vec![
            ContentBlock::Reasoning {
                text: "think".into(),
                signature: Some("sig".into()),
            },
            ContentBlock::RedactedReasoning {
                data: "opaque".into(),
                provider_format: None,
            },
            ContentBlock::ToolCall(ToolCall {
                tool_call_id: ToolCallId("c".into()),
                tool_name: "t".into(),
                input: serde_json::json!({"a": "§1§ arg"}).into(),
                thought_signature: Some("ts".into()),
                provider_state: None,
            }),
            ContentBlock::TextWithState {
                text: "stateful".into(),
                provider_state: TextProviderState {
                    format: TextProviderFormat::OpenAiResponses,
                    data: "{}".into(),
                },
            },
        ];
        let mut blocks = untouched.clone();
        blocks.extend([
            text("§99§ wrong mark"),
            text("§x§ not a mark"),
            text("§12§"),
            text(""),
        ]);
        let mut prompt = vec![assistant(blocks, vec![1, 2, 3, 4, 5, 6, 7, 8])];
        let anthropic = TagRendering::for_family(Some(ANTHROPIC_MESSAGES_FAMILY));
        render_tags_into(&mut prompt, anthropic);
        let once = prompt[0].content.clone();
        render_tags_into(&mut prompt, anthropic);
        assert_eq!(prompt[0].content, once, "rendering twice changes nothing");
        assert_eq!(&prompt[0].content[..4], untouched.as_slice());
        assert_eq!(
            &prompt[0].content[4..],
            [
                text("§5§ wrong mark"),
                text("§6§ §x§ not a mark"),
                text("§7§"),
                text("§8§ "),
            ]
        );
    }

    const RENDERING: ComputedRules = ComputedRules {
        render: true,
        clean: true,
    };

    fn image_result(id: &str) -> ContentBlock {
        ContentBlock::ToolResult(ToolResult {
            tool_call_id: ToolCallId(id.into()),
            output: ToolOutput::Text {
                text: crate::content::non_text_tool_content_placeholder(
                    "image",
                    Some("image/png"),
                    Some(8),
                )
                .into(),
            },
            cut: None,
            provider_error_code: None,
            refused: false,
            is_error: false,
        })
    }

    /// Under the computed rules only the parts a request renders with a number count: the
    /// model's text and an image-only tool result do; reasoning, a tool call, empty text and a
    /// JSON tool output never do. Numbers run on from the number before the message.
    #[test]
    fn computed_numbering_counts_only_parts_rendered_with_a_number() {
        let mut high = 7;
        let mut assistant = Message::new(
            Role::Assistant,
            vec![
                ContentBlock::Reasoning {
                    text: "think".into(),
                    signature: Some("sig".into()),
                },
                text("answer"),
                text("§4§"),
                ContentBlock::ToolCall(ToolCall {
                    tool_call_id: ToolCallId("c".into()),
                    tool_name: "t".into(),
                    input: serde_json::json!({"a": 1}).into(),
                    thought_signature: None,
                    provider_state: None,
                }),
            ],
        );
        number_message(&mut assistant, RENDERING, &mut high).unwrap();
        let tags = assistant.part_tags().unwrap();
        // "§4§" cleans to nothing, so it is empty text and shows no number.
        assert_eq!(tags.parts, vec![None, Some(8), None, None]);
        assert_eq!(tags.computed.unwrap().base, 7);
        let mut tool = Message::new(
            Role::Tool,
            vec![
                image_result("c"),
                ContentBlock::ToolResult(ToolResult {
                    tool_call_id: ToolCallId("d".into()),
                    output: ToolOutput::Json {
                        value: serde_json::json!({"k": "v"}).into(),
                    },
                    cut: None,
                    provider_error_code: None,
                    refused: false,
                    is_error: false,
                }),
                ContentBlock::ToolResult(ToolResult {
                    tool_call_id: ToolCallId("e".into()),
                    output: ToolOutput::error("failed"),
                    cut: None,
                    provider_error_code: None,
                    refused: false,
                    is_error: true,
                }),
            ],
        );
        number_message(&mut tool, RENDERING, &mut high).unwrap();
        assert_eq!(
            tool.part_tags().unwrap().parts,
            vec![Some(9), None, Some(10)]
        );
        assert_eq!(high, 10);
        // A run that renders no tags numbers nothing, but every part keeps its row.
        let mut quiet = Message::new(Role::User, vec![text("hi")]);
        number_message(
            &mut quiet,
            ComputedRules {
                render: false,
                clean: false,
            },
            &mut high,
        )
        .unwrap();
        assert_eq!(quiet.part_tags().unwrap().parts, vec![None]);
        assert_eq!(high, 10);
    }

    /// Numbering that would pass `u64::MAX` is refused with llm-runner's `NumberingOverflow`
    /// and leaves the message as it was; numbering that ends exactly at `u64::MAX` is accepted.
    /// No two parts ever show one number.
    #[test]
    fn numbering_past_u64_max_is_refused_never_repeated() {
        let two = || Message::new(Role::User, vec![text("a"), text("b")]);
        let mut message = two();
        let mut high = u64::MAX - 1;
        let overflow = number_message(&mut message, RENDERING, &mut high).unwrap_err();
        assert_eq!((overflow.checkpoint, overflow.counted), (u64::MAX - 1, 2));
        assert_eq!(high, u64::MAX - 1);
        assert!(message.part_tags().is_none(), "nothing numbered");
        let mut message = two();
        let mut high = u64::MAX - 2;
        number_message(&mut message, RENDERING, &mut high).unwrap();
        assert_eq!(
            message.part_tags().unwrap().parts,
            vec![Some(u64::MAX - 1), Some(u64::MAX)]
        );
    }

    /// A computed message renders by the computed rules: its own number before the text with
    /// leading tag notation stripped, the model's text cleaned, an image-only result as its
    /// label; a run that renders no tags still sends the model's text cleaned.
    #[test]
    fn computed_rendering_numbers_cleans_and_labels() {
        let mut high = 0;
        let mut user = Message::new(Role::User, vec![text("§9§ hello")]);
        number_message(&mut user, RENDERING, &mut high).unwrap();
        let mut assistant = Message::new(Role::Assistant, vec![text("§3§ hi as §1§ says")]);
        number_message(&mut assistant, RENDERING, &mut high).unwrap();
        let mut tool = Message::new(Role::Tool, vec![image_result("c")]);
        number_message(&mut tool, RENDERING, &mut high).unwrap();
        let mut prompt = vec![user, assistant.clone(), tool];
        render_tags_into(&mut prompt, TagRendering::default());
        assert_eq!(prompt[0].content, vec![text("§1§ hello")]);
        assert_eq!(prompt[1].content, vec![text("§2§ hi as  says")]);
        let ContentBlock::ToolResult(result) = &prompt[2].content[0] else {
            panic!("tool result")
        };
        assert_eq!(
            result.output,
            ToolOutput::Text {
                text: "§3§ [image]".into()
            }
        );
        let once = prompt.clone();
        render_tags_into(&mut prompt, TagRendering::default());
        assert_eq!(format!("{prompt:?}"), format!("{once:?}"));

        // A tool result made only of dropped-image notices is numbered and labelled the same
        // way, and keeps its notice lines after the label so the model learns it saw nothing.
        let notices = format!(
            "{}\n{}",
            crate::content::dropped_media_notice("image/png"),
            crate::content::dropped_media_notice("image/gif")
        );
        let mut tool = Message::new(
            Role::Tool,
            vec![ContentBlock::ToolResult(ToolResult {
                tool_call_id: ToolCallId("n".into()),
                output: ToolOutput::Text {
                    text: notices.clone().into(),
                },
                cut: None,
                provider_error_code: None,
                refused: false,
                is_error: false,
            })],
        );
        number_message(&mut tool, RENDERING, &mut high).unwrap();
        assert_eq!(tool.part_tags().unwrap().parts, vec![Some(4)]);
        let mut prompt = vec![tool];
        render_tags_into(&mut prompt, TagRendering::default());
        let ContentBlock::ToolResult(result) = &prompt[0].content[0] else {
            panic!("tool result")
        };
        assert_eq!(
            result.output,
            ToolOutput::Text {
                text: format!("§4§ [image]\n{notices}").into()
            }
        );
        let once = prompt.clone();
        render_tags_into(&mut prompt, TagRendering::default());
        assert_eq!(format!("{prompt:?}"), format!("{once:?}"));

        let mut later = vec![assistant];
        clean_computed_into(&mut later);
        assert_eq!(later[0].content, vec![text("hi as  says")]);
    }

    /// The model's text is exposed cleaned only when the run that wrote it cleans; the stored
    /// message keeps its raw text, and a reasoning part is never cleaned.
    #[test]
    fn exposed_text_is_cleaned_only_where_the_writing_run_cleans() {
        let raw = Message::new(
            Role::Assistant,
            vec![
                text("§3§ hi as §1§ says"),
                ContentBlock::Reasoning {
                    text: "§2§ thought".into(),
                    signature: None,
                },
            ],
        );
        for (clean, expected) in [(true, "hi as  says"), (false, "§3§ hi as §1§ says")] {
            let mut message = raw.clone();
            let mut high = 0;
            number_message(
                &mut message,
                ComputedRules {
                    render: true,
                    clean,
                },
                &mut high,
            )
            .unwrap();
            let exposed = exposed_message(&message);
            assert_eq!(exposed.content[0], text(expected), "clean={clean}");
            assert_eq!(exposed.content[1], raw.content[1]);
            assert_eq!(
                exposed_part_text(&message, 0).as_deref(),
                Some(expected),
                "clean={clean}"
            );
            assert_eq!(message.content, raw.content, "stored text stays raw");
        }
        // A message written under the stored ledger is never cleaned.
        let ledger = tagged(raw.clone(), vec![1, 2]);
        assert_eq!(exposed_message(&ledger).content, raw.content);
    }

    /// A message's tags keep the bare-array form under the stored ledger, so stored rows keep
    /// their bytes, and carry their computed rules beside the parts otherwise.
    #[test]
    fn reply_cleaning_decides_which_parts_take_a_runner_number() {
        let texts = ["§ 433 BGB", "See §12§ there", "§"];
        let original = Message::new(
            Role::Assistant,
            texts
                .into_iter()
                .map(|text| ContentBlock::Text { text: text.into() })
                .collect(),
        );
        for (rule, tags, shown) in [
            (
                ReplyCleaning::LEGACY,
                [Some(1), Some(2), None],
                ["433 BGB", "See  there", ""],
            ),
            (
                ReplyCleaning::SECTION_SIGNS,
                [Some(1), Some(2), Some(3)],
                ["§ 433 BGB", "See there", "§"],
            ),
        ] {
            let mut message = original.clone();
            let mut high = 0;
            number_message_with_rule(&mut message, RENDERING, rule, &mut high).unwrap();
            assert_eq!(message.part_tags().unwrap().parts, tags);
            assert_eq!(high, tags.into_iter().flatten().max().unwrap());
            assert_eq!(message, original);
            for (index, expected) in shown.into_iter().enumerate() {
                assert_eq!(
                    exposed_part_text(&message, index).as_deref(),
                    Some(expected)
                );
            }
        }
    }

    /// A rule is stored only for a reply that the two rules show differently. Any other chat stays
    /// readable for a program that knows the older rule alone.
    #[test]
    fn a_reply_names_its_rule_only_where_the_rules_differ() {
        let message =
            |role, text: &str| Message::new(role, vec![ContentBlock::Text { text: text.into() }]);
        let rule = ReplyCleaning::SECTION_SIGNS;
        for (role, text, expected) in [
            (Role::Assistant, "see § 433 BGB", Some(rule)),
            (Role::Assistant, "no sign at all", None),
            // Only a number: both rules leave nothing.
            (Role::Assistant, "§12§", None),
            (Role::User, "see § 433 BGB", None),
        ] {
            let message = message(role, text);
            assert_eq!(
                rule.when_text_differs_from_legacy(&message),
                expected,
                "{text}"
            );
            assert_eq!(
                ReplyCleaning::LEGACY.when_text_differs_from_legacy(&message),
                None
            );
        }
    }

    #[test]
    fn part_tags_keep_the_ledger_form_and_carry_computed_rules() {
        let ledger = PartTags::new(vec![Some(1), None]);
        assert_eq!(serde_json::to_string(&ledger).unwrap(), "[1,null]");
        assert_eq!(
            serde_json::from_str::<PartTags>("[1,null]").unwrap(),
            ledger
        );
        let computed = PartTags {
            parts: vec![Some(5), None],
            computed: Some(ComputedTags {
                render: true,
                clean: true,
                reply_cleaning: ReplyCleaning::LEGACY,
                base: 4,
            }),
        };
        let encoded = serde_json::to_string(&computed).unwrap();
        assert_eq!(
            encoded,
            r#"{"parts":[5,null],"computed":{"render":true,"clean":true,"base":4}}"#
        );
        assert_eq!(
            serde_json::from_str::<PartTags>(&encoded).unwrap(),
            computed
        );
        assert_eq!(computed.high(), 5);
    }

    #[test]
    fn tags_are_neither_serialized_nor_compared() {
        let plain = Message::new(Role::User, vec![ContentBlock::Text { text: "hi".into() }]);
        let with_tags = tagged(plain.clone(), vec![9]);
        assert_eq!(plain, with_tags);
        assert_eq!(
            serde_json::to_string(&plain).unwrap(),
            serde_json::to_string(&with_tags).unwrap()
        );
    }
}
