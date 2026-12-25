//! Block announcements for a provider whose messages are ordered (llm-runner's `block_order`).
//!
//! A reader of an ordered message places each block once, when it is announced, and never moves
//! it. So every block of the message the step stores is announced before its deltas, in the
//! order the stored message holds them: 0, 1, 2 and so on, each once. A provider announces a
//! block when its stream starts one (a `block_started` whose `order` is the block's stored
//! position), including blocks that never stream a delta, such as encrypted reasoning or a call
//! whose arguments arrive whole. A block's deltas carry that same position as their `part`.
//!
//! The step's display events go out on two lanes. The plain lane is what a subscriber that didn't
//! opt in reads: the provider's events exactly as they streamed before announcements existed
//! (after [`super::live_reply`] cleaned copied part numbers out of a reply's text), with no
//! announcement, no held delta and no reset of the ordered lane's own. The ordered lane is what
//! a subscriber that opted in reads: the announcements in order, and each block's words only
//! once its block is announced. An announcement that arrives ahead of an earlier block's waits,
//! and so do the deltas of a block not announced yet. A delta of the next block in order
//! announces its block itself when the provider sent no announcement for it. When the provider
//! hands over the assembled message, every block not announced yet is announced from it. If what
//! was announced doesn't match the assembled message exactly (a block the provider dropped,
//! moved, renamed or started out of order), the ordered lane alone is reset and the message is
//! streamed on it again as reads will serve it.

use std::collections::BTreeMap;

use broca_protocol::content::{AssistantMessage, ContentBlock};
use broca_protocol::display::block_kinds;
use broca_protocol::display::{block_kind, block_started};
use broca_protocol::{DisplayEvent, ToolCallId};

/// The display lanes an event goes out on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Lane {
    /// Both lanes: an event the plain lane carries and the ordered lane carries at the same place.
    Both,
    /// The plain lane only: a delta the ordered lane holds for later, or never carries.
    Plain,
    /// The ordered lane only: an announcement, a held delta released, or the ordered lane's own
    /// reset and the message streamed on it again.
    Ordered,
}

/// What was announced for one block: its kind and, for a call, the call's id and tool name when
/// known.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Announced {
    kind: String,
    tool_call_id: Option<ToolCallId>,
    name: Option<String>,
}

/// The announcements of the message a step streams.
pub(super) struct BlockOrder {
    on: bool,
    announced: Vec<Announced>,
    /// Announcements that arrived ahead of an earlier block's, by order. They are sent only
    /// once every earlier block is announced, or replaced by the assembled message's own.
    early: BTreeMap<u32, DisplayEvent>,
    /// Deltas of blocks not announced yet, in arrival order. The plain lane carried them
    /// already; the ordered lane carries them once their block is announced.
    held: Vec<DisplayEvent>,
    /// A delta came that names no block, so what was announced can't be trusted to match the
    /// stored message.
    unplaced: bool,
    /// The ordered lane can't follow the provider's stream for this message (an announcement
    /// conflicted with one already made): it carries nothing more of the message until the
    /// assembled message is streamed on it again.
    frozen: bool,
    /// The blocks of an earlier attempt's answer that this step continues, which the ordered lane
    /// shows and announced already as orders 0, 1 and so on. The step stores them ahead of its
    /// own, so its own blocks are announced after them: the provider's positions are shifted by
    /// their count on the ordered lane.
    prefix: Vec<ContentBlock>,
}

impl BlockOrder {
    /// The announcements of a step whose provider orders its messages when `on`; otherwise both
    /// lanes carry every event the provider sends, except announcements.
    pub(super) fn new(on: bool) -> Self {
        Self {
            on,
            announced: Vec::new(),
            early: BTreeMap::new(),
            held: Vec::new(),
            unplaced: false,
            frozen: false,
            prefix: Vec::new(),
        }
    }

    pub(super) fn on(&self) -> bool {
        self.on
    }

    /// The step continues `prefix`, the answer an earlier attempt showed, whose blocks the
    /// ordered lane announced already: the step's own blocks are announced after them, at the
    /// places the stored message, `prefix` and then the step's blocks, gives them.
    pub(super) fn continuing(&mut self, prefix: Vec<ContentBlock>) {
        if self.on {
            self.announced = prefix.iter().map(Announced::of).collect();
            self.prefix = prefix;
        }
    }

    /// Takes one display event from the provider and returns the events to send now, in order,
    /// each with the lanes it goes out on.
    pub(super) fn take(&mut self, event: DisplayEvent) -> Vec<(Lane, DisplayEvent)> {
        if !self.on || self.prefix.is_empty() {
            return self.take_placed(event);
        }
        // A continuation: the ordered lane places the step's blocks after the earlier answer's,
        // and the plain lane carries the provider's event as it came.
        if matches!(event, DisplayEvent::DisplayReset) {
            // The provider withdrew the step's words, and with them the earlier answer's on both
            // lanes: the ordered lane gets the whole answer once assembled.
            self.clear();
            self.frozen = true;
            return vec![(Lane::Both, event)];
        }
        let offset = self.prefix.len() as u64;
        let mut shifted = event.clone();
        match &mut shifted {
            DisplayEvent::BlockStarted { order, .. } => {
                *order = order.saturating_add(u32::try_from(offset).unwrap_or(u32::MAX));
            }
            delta if delta.delta().is_some() => {
                if let Some(part) = delta.part() {
                    delta.set_part(part + offset);
                }
            }
            _ => {}
        }
        let mut out = Vec::new();
        for (lane, sent) in self.take_placed(shifted.clone()) {
            match lane {
                Lane::Both if sent == shifted && sent != event => {
                    out.push((Lane::Plain, event.clone()));
                    out.push((Lane::Ordered, sent));
                }
                Lane::Plain if sent == shifted => out.push((Lane::Plain, event.clone())),
                lane => out.push((lane, sent)),
            }
        }
        out
    }

    /// [`Self::take`] for an event whose positions are the ordered lane's.
    fn take_placed(&mut self, event: DisplayEvent) -> Vec<(Lane, DisplayEvent)> {
        if !self.on {
            // An unordered message is never announced, whatever the provider says of its blocks.
            if matches!(event, DisplayEvent::BlockStarted { .. }) {
                return Vec::new();
            }
            return vec![(Lane::Both, event)];
        }
        let mut out = Vec::new();
        match event {
            DisplayEvent::DisplayReset => {
                // The provider withdrew the words on both lanes: the message is announced again
                // from 0.
                self.clear();
                self.frozen = false;
                out.push((Lane::Both, DisplayEvent::DisplayReset));
            }
            DisplayEvent::BlockStarted { ref kind, .. } if kind == broca_provider::BLOCKS_MOVED => {
                // The provider moved blocks it announced: whatever was announced is withdrawn
                // on the ordered lane, which waits for the assembled message.
                if !self.frozen {
                    self.conflict(&mut out);
                }
            }
            DisplayEvent::BlockStarted { .. } if self.frozen => {}
            DisplayEvent::BlockStarted { order, .. } => {
                let next = self.next();
                if order == next {
                    self.announce(event, &mut out);
                    self.release(&mut out, true);
                } else if order > next {
                    match self.early.entry(order) {
                        // Two blocks started at the same place: one of them isn't stored there.
                        std::collections::btree_map::Entry::Occupied(_) => {
                            self.conflict(&mut out);
                        }
                        std::collections::btree_map::Entry::Vacant(slot) => {
                            slot.insert(event);
                        }
                    }
                } else {
                    // A provider starts each block once, so a block started at a place already
                    // announced is another block (a lower block that started late): the
                    // announcements no longer say where blocks are stored, whatever its kind.
                    self.conflict(&mut out);
                }
            }
            event if event.delta().is_some() => {
                if self.frozen {
                    out.push((Lane::Plain, event));
                    return out;
                }
                match event.part() {
                    None => {
                        self.unplaced = true;
                        out.push((Lane::Plain, event));
                    }
                    Some(part) if part < u64::from(self.next()) => {
                        if self.announced[part as usize].takes(&event) {
                            out.push((Lane::Both, event));
                        } else {
                            self.conflict(&mut out);
                            out.push((Lane::Plain, event));
                        }
                    }
                    Some(part)
                        if part == u64::from(self.next())
                            && !self.early.contains_key(&self.next()) =>
                    {
                        let announcement = announcement_of(&event, self.next());
                        self.announce(announcement, &mut out);
                        out.push((Lane::Both, event));
                        self.release(&mut out, true);
                    }
                    Some(_) => {
                        self.held.push(event.clone());
                        out.push((Lane::Plain, event));
                    }
                }
            }
            other => out.push((Lane::Both, other)),
        }
        out
    }

    /// The ordered lane's events that complete the announcements once the provider assembled
    /// `message`, as it stands before the run loop's own edits: the blocks not announced yet,
    /// each announced from the message and followed by the deltas it held. When the
    /// announcements don't match `message` exactly, a reset of the ordered lane and the whole
    /// message streamed on it again instead.
    pub(super) fn assembled(&mut self, message: &AssistantMessage) -> Vec<DisplayEvent> {
        if !self.on {
            return Vec::new();
        }
        // A continuation is stored after the answer it continues.
        let joined;
        let message = if self.prefix.is_empty() {
            message
        } else {
            let mut content = std::mem::take(&mut self.prefix);
            content.extend(message.content.iter().cloned());
            joined = AssistantMessage {
                message_id: message.message_id.clone(),
                content,
            };
            &joined
        };
        let content = &message.content;
        let exact = !self.unplaced
            && !self.frozen
            && self.announced.len() <= content.len()
            && self
                .announced
                .iter()
                .zip(content)
                .all(|(announced, block)| announced.matches(block))
            // A held delta must belong to the stored block at its place.
            && self.held.iter().all(|delta| {
                delta
                    .part()
                    .and_then(|part| content.get(usize::try_from(part).ok()?))
                    .is_some_and(|block| Announced::of(block).takes(delta))
            });
        if !exact {
            let events = restream_events(message, true);
            self.clear();
            self.frozen = false;
            self.announced = content.iter().map(Announced::of).collect();
            return events;
        }
        let mut out = Vec::new();
        // Each block left is announced from the message itself, never from an early start or a
        // held delta, whose identity the message may not keep.
        self.early.clear();
        while let Some(block) = content.get(self.announced.len()) {
            let order = self.next();
            self.announce(block_started(block, order), &mut out);
            self.release(&mut out, false);
        }
        self.held.clear();
        out.into_iter().map(|(_, event)| event).collect()
    }

    fn next(&self) -> u32 {
        u32::try_from(self.announced.len()).unwrap_or(u32::MAX)
    }

    fn clear(&mut self) {
        self.announced.clear();
        self.early.clear();
        self.held.clear();
        self.unplaced = false;
    }

    /// Withdraws the ordered lane's announcements: it is reset and carries nothing more of the
    /// message until the assembled message is streamed on it again.
    fn conflict(&mut self, out: &mut Vec<(Lane, DisplayEvent)>) {
        self.clear();
        self.frozen = true;
        out.push((Lane::Ordered, DisplayEvent::DisplayReset));
    }

    fn announce(&mut self, announcement: DisplayEvent, out: &mut Vec<(Lane, DisplayEvent)>) {
        self.announced.push(Announced::of_event(&announcement));
        out.push((Lane::Ordered, announcement));
    }

    /// Sends the announcements that waited for an earlier block and the held deltas of every
    /// block announced by now, keeping the rest held. With `implicit`, a held delta of the next
    /// block announces its block as an unannounced delta would.
    fn release(&mut self, out: &mut Vec<(Lane, DisplayEvent)>, implicit: bool) {
        if implicit {
            while let Some(announcement) = self.early.remove(&self.next()) {
                self.announce(announcement, out);
            }
        }
        let next = u64::from(self.next());
        let (ready, held): (Vec<_>, Vec<_>) = std::mem::take(&mut self.held)
            .into_iter()
            .partition(|event| event.part().is_some_and(|part| part < next));
        self.held = held;
        // A held delta goes out under its block's announcement only when its words belong
        // there; otherwise the announcements no longer say where blocks are stored.
        if ready.iter().any(|event| {
            event
                .part()
                .and_then(|part| self.announced.get(usize::try_from(part).ok()?))
                .is_none_or(|announced| !announced.takes(event))
        }) {
            self.conflict(out);
            return;
        }
        out.extend(ready.into_iter().map(|event| (Lane::Ordered, event)));
        if !implicit {
            return;
        }
        if let Some(index) = self
            .held
            .iter()
            .position(|event| event.part() == Some(next))
        {
            if !self.early.contains_key(&self.next()) {
                let announcement = announcement_of(&self.held[index], self.next());
                self.announce(announcement, out);
                self.release(out, true);
            }
        }
    }
}

impl Announced {
    pub(super) fn of(block: &ContentBlock) -> Self {
        let (tool_call_id, name) = match block {
            ContentBlock::ToolCall(call) => (
                Some(call.tool_call_id.clone()),
                Some(call.tool_name.clone()),
            ),
            _ => (None, None),
        };
        Self {
            kind: block_kind(block).to_owned(),
            tool_call_id,
            name,
        }
    }

    pub(super) fn of_event(event: &DisplayEvent) -> Self {
        match event {
            DisplayEvent::BlockStarted {
                kind,
                tool_call_id,
                name,
                ..
            } => Self {
                kind: kind.clone(),
                tool_call_id: tool_call_id.clone(),
                name: name.clone(),
            },
            _ => Self {
                kind: block_kinds::OTHER.to_owned(),
                tool_call_id: None,
                name: None,
            },
        }
    }

    /// Whether this announcement says exactly what the stored `block` is: the same kind, call
    /// id and tool name. An announcement that left out a call's id or name says less than the
    /// stored block does, and so doesn't match it.
    fn matches(&self, block: &ContentBlock) -> bool {
        *self == Self::of(block)
    }

    /// Whether `delta`'s words belong in the block announced: text in a text block, reasoning in
    /// a reasoning block, a call's input in that call's block.
    fn takes(&self, delta: &DisplayEvent) -> bool {
        match delta {
            DisplayEvent::TextDelta { .. } => self.kind == block_kinds::TEXT,
            DisplayEvent::ReasoningDelta { .. } => self.kind == block_kinds::REASONING,
            DisplayEvent::ToolInputDelta { tool_call_id, .. } => {
                self.kind == block_kinds::TOOL_CALL
                    && (tool_call_id.0.is_empty()
                        || self
                            .tool_call_id
                            .as_ref()
                            .is_none_or(|id| id == tool_call_id))
            }
            _ => false,
        }
    }
}

/// The announcement a delta makes for its own block when the provider sent none.
fn announcement_of(delta: &DisplayEvent, order: u32) -> DisplayEvent {
    let (kind, tool_call_id, name) = match delta {
        DisplayEvent::TextDelta { .. } => (block_kinds::TEXT, None, None),
        DisplayEvent::ReasoningDelta { .. } => (block_kinds::REASONING, None, None),
        DisplayEvent::ToolInputDelta {
            tool_call_id,
            tool_name,
            ..
        } => (
            block_kinds::TOOL_CALL,
            Some(tool_call_id.clone()).filter(|id| !id.0.is_empty()),
            tool_name.clone().filter(|name| !name.is_empty()),
        ),
        _ => (block_kinds::OTHER, None, None),
    };
    DisplayEvent::BlockStarted {
        mid: None,
        order,
        kind: kind.to_owned(),
        tool_call_id,
        name,
    }
}

/// A display reset, then `message` streamed again at its stored positions: each text, reasoning
/// and call input block's delta. With `announce`, for the ordered lane, every block is announced
/// first, in stored order, and a Responses reasoning item with a readable summary streams that
/// summary, the words the stored part shows. Without it the events are the plain lane's, which
/// streams no opaque part.
pub(super) fn restream_events(message: &AssistantMessage, announce: bool) -> Vec<DisplayEvent> {
    let content = &message.content;
    let mut events = vec![DisplayEvent::DisplayReset];
    if announce {
        for (order, block) in content.iter().enumerate() {
            events.push(block_started(
                block,
                u32::try_from(order).unwrap_or(u32::MAX),
            ));
        }
    }
    for (index, block) in content.iter().enumerate() {
        let mut event = match block {
            ContentBlock::Text { text } | ContentBlock::TextWithState { text, .. } => {
                DisplayEvent::TextDelta {
                    mid: None,
                    part: None,
                    message_id: message.message_id.clone(),
                    tool_call_id: None,
                    delta: text.to_string(),
                }
            }
            ContentBlock::Reasoning { text, .. } => DisplayEvent::ReasoningDelta {
                mid: None,
                part: None,
                message_id: message.message_id.clone(),
                delta: text.to_string(),
            },
            ContentBlock::ToolCall(call) => DisplayEvent::ToolInputDelta {
                mid: None,
                part: None,
                tool_call_id: call.tool_call_id.clone(),
                tool_name: Some(call.tool_name.clone()),
                delta: call.input.to_string(),
            },
            ContentBlock::RedactedReasoning { .. } if announce => {
                match broca_protocol::display::reasoning_summary(block) {
                    Some(summary) => DisplayEvent::ReasoningDelta {
                        mid: None,
                        part: None,
                        message_id: message.message_id.clone(),
                        delta: summary,
                    },
                    None => continue,
                }
            }
            _ => continue,
        };
        event.set_part(index as u64);
        events.push(event);
    }
    events
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_protocol::content::ToolCall;
    use broca_protocol::ids::MessageId;

    fn block(order: u32, kind: &str) -> DisplayEvent {
        DisplayEvent::BlockStarted {
            mid: None,
            order,
            kind: kind.into(),
            tool_call_id: None,
            name: None,
        }
    }

    fn call_block(order: u32, id: &str, name: &str) -> DisplayEvent {
        DisplayEvent::BlockStarted {
            mid: None,
            order,
            kind: block_kinds::TOOL_CALL.into(),
            tool_call_id: Some(ToolCallId(id.into())),
            name: Some(name.into()),
        }
    }

    fn text(part: u64, delta: &str) -> DisplayEvent {
        DisplayEvent::TextDelta {
            mid: None,
            part: Some(part),
            message_id: MessageId("m".into()),
            tool_call_id: None,
            delta: delta.into(),
        }
    }

    fn reasoning(part: u64, delta: &str) -> DisplayEvent {
        DisplayEvent::ReasoningDelta {
            mid: None,
            part: Some(part),
            message_id: MessageId("m".into()),
            delta: delta.into(),
        }
    }

    fn input(part: u64, id: &str, delta: &str) -> DisplayEvent {
        DisplayEvent::ToolInputDelta {
            mid: None,
            part: Some(part),
            tool_call_id: ToolCallId(id.into()),
            tool_name: Some("echo".into()),
            delta: delta.into(),
        }
    }

    fn call(id: &str) -> ContentBlock {
        ContentBlock::ToolCall(ToolCall {
            tool_call_id: ToolCallId(id.into()),
            tool_name: "echo".into(),
            input: serde_json::json!({}).into(),
            thought_signature: None,
            provider_state: None,
        })
    }

    fn message(content: Vec<ContentBlock>) -> AssistantMessage {
        AssistantMessage {
            message_id: MessageId("m".into()),
            content,
        }
    }

    /// The events `events` puts on each lane: the plain lane's, then the ordered lane's.
    fn lanes(
        order: &mut BlockOrder,
        events: Vec<DisplayEvent>,
    ) -> (Vec<DisplayEvent>, Vec<DisplayEvent>) {
        let mut plain = Vec::new();
        let mut ordered = Vec::new();
        for (lane, event) in events.into_iter().flat_map(|event| order.take(event)) {
            if lane != Lane::Ordered {
                plain.push(event.clone());
            }
            if lane != Lane::Plain {
                ordered.push(event);
            }
        }
        (plain, ordered)
    }

    fn feed(order: &mut BlockOrder, events: Vec<DisplayEvent>) -> Vec<DisplayEvent> {
        lanes(order, events).1
    }

    /// The plain lane carries the provider's events as they came, announcements left out, and
    /// whatever the ordered lane does with them.
    fn plain_of(events: &[DisplayEvent]) -> Vec<DisplayEvent> {
        events
            .iter()
            .filter(|event| !matches!(event, DisplayEvent::BlockStarted { .. }))
            .cloned()
            .collect()
    }

    /// Blocks a provider announces in order go out as they come, each before its words.
    #[test]
    fn announcements_in_order_pass_through_before_their_deltas() {
        let mut order = BlockOrder::new(true);
        let events = vec![
            block(0, "reasoning"),
            reasoning(0, "think"),
            block(1, "text"),
            text(1, "answer"),
        ];
        assert_eq!(
            lanes(&mut order, events.clone()),
            (plain_of(&events), events)
        );
    }

    /// A block announced ahead of an earlier one waits on the ordered lane, with its words, until
    /// the earlier block is announced; the plain lane carries the words as they came.
    #[test]
    fn a_later_block_and_its_deltas_wait_for_the_earlier_block() {
        let mut order = BlockOrder::new(true);
        let first = vec![call_block(1, "c1", "echo"), input(1, "c1", "{}")];
        assert_eq!(lanes(&mut order, first.clone()), (plain_of(&first), vec![]));
        let second = vec![block(0, "text"), text(0, "hi")];
        assert_eq!(
            lanes(&mut order, second.clone()),
            (
                plain_of(&second),
                vec![
                    block(0, "text"),
                    call_block(1, "c1", "echo"),
                    input(1, "c1", "{}"),
                    text(0, "hi"),
                ]
            )
        );
    }

    /// A delta of the next block in order announces its block when the provider sent no
    /// announcement, with the kind its delta shows.
    #[test]
    fn an_unannounced_next_delta_announces_its_own_block() {
        let mut order = BlockOrder::new(true);
        assert_eq!(
            feed(&mut order, vec![text(0, "a"), input(1, "c1", "{")]),
            vec![
                block(0, "text"),
                text(0, "a"),
                call_block(1, "c1", "echo"),
                input(1, "c1", "{"),
            ]
        );
    }

    /// Blocks that never streamed are announced from the assembled message, in stored order,
    /// and a delta held for one of them goes out after its announcement.
    #[test]
    fn the_assembled_message_announces_blocks_that_never_streamed() {
        let mut order = BlockOrder::new(true);
        assert_eq!(
            lanes(&mut order, vec![text(1, "late")]),
            (vec![text(1, "late")], vec![])
        );
        let assembled = message(vec![
            ContentBlock::RedactedReasoning {
                data: "opaque".into(),
                provider_format: None,
            },
            ContentBlock::Text {
                text: "late".into(),
            },
            call("c1"),
        ]);
        assert_eq!(
            order.assembled(&assembled),
            vec![
                block(0, "other"),
                block(1, "text"),
                text(1, "late"),
                call_block(2, "c1", "echo"),
            ]
        );
    }

    /// When what was announced doesn't match the assembled message, the ordered lane is reset
    /// and the message streamed on it again as it will be stored, every block announced first.
    #[test]
    fn a_mismatch_with_the_assembled_message_restreams_it() {
        let mut order = BlockOrder::new(true);
        feed(&mut order, vec![block(0, "reasoning"), reasoning(0, "x")]);
        let assembled = message(vec![ContentBlock::Text { text: "y".into() }]);
        assert_eq!(
            order.assembled(&assembled),
            vec![DisplayEvent::DisplayReset, block(0, "text"), text(0, "y")]
        );
    }

    /// A reset from the provider withdraws the announcements on both lanes: the message is
    /// announced again from order 0.
    #[test]
    fn a_provider_reset_announces_the_message_again_from_zero() {
        let mut order = BlockOrder::new(true);
        feed(&mut order, vec![block(0, "text"), text(0, "first try")]);
        assert_eq!(
            lanes(
                &mut order,
                vec![DisplayEvent::DisplayReset, block(0, "reasoning")]
            ),
            (
                vec![DisplayEvent::DisplayReset],
                vec![DisplayEvent::DisplayReset, block(0, "reasoning")]
            )
        );
    }

    /// A trailing block announced and then dropped from the stored message would leave an
    /// announcement no stored part has: the ordered lane is reset and streamed again as stored.
    #[test]
    fn a_dropped_trailing_block_is_streamed_again() {
        let mut order = BlockOrder::new(true);
        feed(
            &mut order,
            vec![block(0, "text"), text(0, "a"), call_block(1, "c1", "echo")],
        );
        let assembled = message(vec![ContentBlock::Text { text: "a".into() }]);
        assert_eq!(
            order.assembled(&assembled),
            vec![DisplayEvent::DisplayReset, block(0, "text"), text(0, "a")]
        );
    }

    /// A call announced under one tool name and stored under another is announced again.
    #[test]
    fn a_renamed_call_is_streamed_again() {
        let mut order = BlockOrder::new(true);
        feed(&mut order, vec![call_block(0, "c1", "alarm")]);
        let assembled = message(vec![call("c1")]);
        assert_eq!(
            order.assembled(&assembled)[..2],
            [DisplayEvent::DisplayReset, call_block(0, "c1", "echo")]
        );
    }

    /// An announcement that arrived early is never sent on the strength of the assembled
    /// message: each block left is announced from the message itself, and a held delta that
    /// doesn't belong to its stored block sends the message again instead.
    #[test]
    fn early_starts_are_replaced_by_the_assembled_blocks() {
        let mut order = BlockOrder::new(true);
        feed(
            &mut order,
            vec![call_block(1, "c1", "echo"), input(1, "c1", "{}")],
        );
        let assembled = message(vec![
            ContentBlock::Text { text: "a".into() },
            ContentBlock::Text { text: "b".into() },
        ]);
        assert_eq!(
            order.assembled(&assembled),
            vec![
                DisplayEvent::DisplayReset,
                block(0, "text"),
                block(1, "text"),
                text(0, "a"),
                text(1, "b"),
            ]
        );
    }

    /// A block started at a place another block was announced for withdraws the ordered lane's
    /// announcements: the ordered lane is reset, carries nothing more of the message and gets it
    /// whole once assembled. The plain lane carries the provider's words throughout.
    #[test]
    fn a_conflicting_start_resets_only_the_ordered_lane() {
        let mut order = BlockOrder::new(true);
        let events = vec![
            block(0, "text"),
            text(0, "a"),
            block(0, "reasoning"),
            reasoning(0, "r"),
            text(1, "a"),
        ];
        assert_eq!(
            lanes(&mut order, events.clone()),
            (
                plain_of(&events),
                vec![block(0, "text"), text(0, "a"), DisplayEvent::DisplayReset]
            )
        );
        let assembled = message(vec![
            ContentBlock::Reasoning {
                text: "r".into(),
                signature: None,
            },
            ContentBlock::Text { text: "a".into() },
        ]);
        assert_eq!(
            order.assembled(&assembled),
            vec![
                DisplayEvent::DisplayReset,
                block(0, "reasoning"),
                block(1, "text"),
                reasoning(0, "r"),
                text(1, "a"),
            ]
        );
    }

    /// An announcement that left out a call's tool name says less than the stored call does: the
    /// ordered lane announces the message again with the name (an OpenAI Responses call whose
    /// full tool name only arrives when the call completes).
    #[test]
    fn a_call_announced_without_its_name_is_announced_again() {
        let mut order = BlockOrder::new(true);
        let unnamed = DisplayEvent::BlockStarted {
            mid: None,
            order: 0,
            kind: block_kinds::TOOL_CALL.into(),
            tool_call_id: Some(ToolCallId("c1".into())),
            name: None,
        };
        feed(&mut order, vec![unnamed]);
        assert_eq!(
            order.assembled(&message(vec![call("c1")]))[..2],
            [DisplayEvent::DisplayReset, call_block(0, "c1", "echo")]
        );
    }

    /// A held delta whose words don't belong to the block announced at its place (another call's
    /// input) never goes out under that announcement: the ordered lane is reset instead.
    #[test]
    fn a_held_delta_of_another_block_resets_the_ordered_lane() {
        let mut order = BlockOrder::new(true);
        let (_, ordered) = lanes(
            &mut order,
            vec![
                call_block(1, "c1", "echo"),
                input(1, "c2", "{}"),
                block(0, "text"),
            ],
        );
        assert_eq!(
            ordered,
            vec![
                block(0, "text"),
                call_block(1, "c1", "echo"),
                DisplayEvent::DisplayReset
            ]
        );
    }

    /// A provider that moved blocks it announced (an OpenAI Responses item added below them late)
    /// gets no block of its own on the ordered lane: the lane is reset, and waits for the
    /// assembled message.
    #[test]
    fn moved_blocks_reset_the_ordered_lane_without_a_block_of_their_own() {
        let mut order = BlockOrder::new(true);
        let moved = DisplayEvent::BlockStarted {
            mid: None,
            order: 0,
            kind: broca_provider::BLOCKS_MOVED.into(),
            tool_call_id: None,
            name: None,
        };
        let (plain, ordered) = lanes(&mut order, vec![call_block(1, "c1", "echo"), moved]);
        assert!(plain.is_empty());
        assert_eq!(ordered, vec![DisplayEvent::DisplayReset]);
    }

    /// Two blocks started at the same place can't both be stored there: the ordered lane is reset
    /// rather than keep the first and drop the second unannounced.
    #[test]
    fn two_early_starts_at_one_place_reset_the_ordered_lane() {
        let mut order = BlockOrder::new(true);
        let (_, ordered) = lanes(
            &mut order,
            vec![call_block(1, "c1", "echo"), call_block(1, "c2", "echo")],
        );
        assert_eq!(ordered, vec![DisplayEvent::DisplayReset]);
    }

    /// A block that starts below one already announced, even of the same kind (a Bedrock content
    /// block whose lower index starts later), moves the blocks after it: the ordered lane is
    /// reset rather than announce one order for two blocks.
    #[test]
    fn a_lower_block_starting_late_resets_the_ordered_lane() {
        let mut order = BlockOrder::new(true);
        let events = vec![
            block(0, "text"),
            text(0, "b"),
            block(0, "text"),
            text(0, "a"),
        ];
        assert_eq!(
            lanes(&mut order, events.clone()),
            (
                plain_of(&events),
                vec![block(0, "text"), text(0, "b"), DisplayEvent::DisplayReset]
            )
        );
        let assembled = message(vec![
            ContentBlock::Text { text: "a".into() },
            ContentBlock::Text { text: "b".into() },
        ]);
        assert_eq!(
            order.assembled(&assembled),
            vec![
                DisplayEvent::DisplayReset,
                block(0, "text"),
                block(1, "text"),
                text(0, "a"),
                text(1, "b"),
            ]
        );
    }

    /// A step that continues an answer an earlier attempt showed announces its own blocks after
    /// that answer's on the ordered lane, where the stored message holds them; the plain lane
    /// carries the provider's events as they came.
    #[test]
    fn a_continuation_is_announced_after_the_answer_it_continues() {
        let mut order = BlockOrder::new(true);
        order.continuing(vec![ContentBlock::Text {
            text: "shown".into(),
        }]);
        let events = vec![block(0, "text"), text(0, " more")];
        assert_eq!(
            lanes(&mut order, events.clone()),
            (plain_of(&events), vec![block(1, "text"), text(1, " more")])
        );
        let assembled = message(vec![ContentBlock::Text {
            text: " more".into(),
        }]);
        assert!(order.assembled(&assembled).is_empty());
    }

    /// The ordered lane's restream shows a Responses reasoning item's readable summary, as its
    /// stored part does; the plain lane's streams no opaque part, as before.
    #[test]
    fn the_ordered_restream_shows_reasoning_summaries() {
        let item = serde_json::json!({"type":"reasoning","id":"rs",
            "summary":[{"type":"summary_text","text":"Weighing."}]})
        .to_string();
        let assembled = message(vec![ContentBlock::RedactedReasoning {
            data: item.into(),
            provider_format: Some(
                broca_protocol::content::EncryptedReasoningFormat::OpenAiResponses,
            ),
        }]);
        assert_eq!(
            restream_events(&assembled, true),
            vec![
                DisplayEvent::DisplayReset,
                block(0, "reasoning"),
                reasoning(0, "Weighing."),
            ]
        );
        assert_eq!(
            restream_events(&assembled, false),
            vec![DisplayEvent::DisplayReset]
        );
    }

    /// A provider whose messages aren't ordered streams as before on both lanes: no
    /// announcement goes out and its deltas pass through unchanged.
    #[test]
    fn an_unordered_provider_sends_no_announcements() {
        let mut order = BlockOrder::new(false);
        assert_eq!(
            lanes(&mut order, vec![block(0, "text"), text(0, "a")]),
            (vec![text(0, "a")], vec![text(0, "a")])
        );
        assert!(order
            .assembled(&message(vec![ContentBlock::Text { text: "a".into() }]))
            .is_empty());
    }
}
