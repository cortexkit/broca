//! Correct live array positions when a provider introduces an earlier stored block late.
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};

use broca_protocol::{DisplayEvent, NormalizedEvent, StepId};

/// The kind of the start a stream emits when blocks it announced moved to later places, so its
/// announcements no longer say where blocks are stored. It is never a block's kind, and the run
/// loop never forwards it: it resets the ordered display lane instead.
pub const BLOCKS_MOVED: &str = "";

static INDEX_RESETS: AtomicU64 = AtomicU64::new(0);

pub fn index_resets() -> u64 {
    INDEX_RESETS.load(Ordering::Relaxed)
}

type Key = (u64, u64);
const MAX_BYTES: usize = 1024 * 1024;
const MAX_PARTS: usize = 1024;

#[derive(Default)]
struct Part {
    event: Option<DisplayEvent>,
    /// The block's announcement, its `order` set when it goes out.
    announcement: Option<DisplayEvent>,
    /// Words of the block went out on the display lane.
    emitted: bool,
    dropped: bool,
}

/// What a block's announcement says of it before its stored position is known: its display
/// kind, and for a call the call's id and tool name when the stream named them.
pub(crate) struct Announcement {
    pub(crate) kind: &'static str,
    pub(crate) tool_call_id: Option<broca_protocol::ToolCallId>,
    pub(crate) name: Option<String>,
}

impl Announcement {
    pub(crate) fn of(kind: &'static str) -> Self {
        Self {
            kind,
            tool_call_id: None,
            name: None,
        }
    }

    fn at(&self, order: u64) -> DisplayEvent {
        DisplayEvent::BlockStarted {
            mid: None,
            order: u32::try_from(order).unwrap_or(u32::MAX),
            kind: self.kind.to_owned(),
            tool_call_id: self.tool_call_id.clone(),
            name: self.name.clone(),
        }
    }
}

#[derive(Default)]
pub(crate) struct DisplayParts {
    parts: BTreeMap<Key, Part>,
    bytes: usize,
    overflowed: bool,
}

impl DisplayParts {
    /// Reserves `key`'s slot, like [`Self::reserve`], and announces its block at its position
    /// among the slots known now, unless the slot was announced already or streamed words. A block announced
    /// before an earlier one is known moves when that one arrives: the slots are then streamed
    /// again, announcements first.
    pub(crate) fn reserve_announced(
        &mut self,
        key: Key,
        announcement: Announcement,
        family: &str,
        step: StepId,
        out: &mut Vec<NormalizedEvent>,
    ) {
        self.reserve(key, family, step, out);
        if self.overflowed {
            return;
        }
        let index = self.parts.range(..key).count() as u64;
        let Some(slot) = self.parts.get_mut(&key) else {
            return;
        };
        // A slot whose words already went out was announced by its first delta.
        if slot.announcement.is_some() || slot.emitted {
            return;
        }
        // An announcement puts no words on the display lane: `emitted`, which decides when a
        // later or dropped slot resets and streams the words again, stays as the words left it,
        // so the stream without announcements is what it was before they existed.
        let event = announcement.at(index);
        slot.announcement = Some(event.clone());
        out.push(NormalizedEvent::Display(event));
    }

    pub(crate) fn reserve(
        &mut self,
        key: Key,
        family: &str,
        step: StepId,
        out: &mut Vec<NormalizedEvent>,
    ) {
        if self.parts.contains_key(&key) {
            return;
        }
        if self.overflowed {
            return;
        }
        if self.parts.len() == MAX_PARTS {
            self.overflowed = true;
            self.parts.clear();
            self.bytes = 0;
            out.push(NormalizedEvent::Display(DisplayEvent::DisplayGap {
                dropped: 1,
            }));
            return;
        }
        let shifts_emitted = self.parts.range(key..).any(|(_, value)| value.emitted);
        let shifts_announced = self
            .parts
            .range(key..)
            .any(|(_, value)| value.announcement.is_some());
        self.parts.insert(key, Part::default());
        if shifts_emitted {
            self.restream(family, step, out);
        } else if shifts_announced {
            // A block announced without words moves to a later place, which needs no reset of
            // the words. The ordered lane's announcements no longer say where blocks are stored:
            // a start of kind [`BLOCKS_MOVED`] tells the run loop so, and it resets the ordered
            // lane alone. No reader is given this start.
            let index = self.parts.range(..key).count() as u64;
            out.push(NormalizedEvent::Display(
                Announcement::of(BLOCKS_MOVED).at(index),
            ));
        }
    }

    pub(crate) fn delta(
        &mut self,
        key: Key,
        mut event: DisplayEvent,
        family: &str,
        step: StepId,
        out: &mut Vec<NormalizedEvent>,
    ) {
        self.reserve(key, family, step, out);
        if self.overflowed {
            return;
        }
        let index = self.parts.range(..key).count() as u64;
        event.set_part(index);
        let slot = self.parts.get_mut(&key).expect("reserved display part");
        slot.emitted = true;
        let text = event.delta().unwrap_or_default();
        if !slot.dropped {
            let added = if slot.event.is_some() {
                text.len()
            } else {
                event.retained_bytes()
            };
            if self.bytes.saturating_add(added) > MAX_BYTES {
                self.bytes -= slot.event.take().map(|e| e.retained_bytes()).unwrap_or(0);
                slot.dropped = true;
            } else {
                self.bytes += added;
                if let Some(previous) = &mut slot.event {
                    previous.append_delta(text);
                } else {
                    slot.event = Some(event.clone());
                }
            }
        }
        out.push(NormalizedEvent::Display(event));
    }

    /// Incomplete trailing blocks may be discarded at assembly. Correct the positions of
    /// surviving emitted blocks if a discarded block was before them.
    pub(crate) fn retain(
        &mut self,
        keys: &[(u64, u64)],
        family: &str,
        step: StepId,
        out: &mut Vec<NormalizedEvent>,
    ) {
        let mut next = 0;
        let mut shifted = false;
        let mut discarded = false;
        for (old, (key, value)) in self.parts.iter().enumerate() {
            if keys.contains(key) {
                shifted |= value.emitted && old != next;
                next += 1;
            } else {
                discarded |= value.emitted;
            }
        }
        self.parts.retain(|key, _| keys.contains(key));
        self.bytes = self
            .parts
            .values()
            .filter_map(|p| p.event.as_ref())
            .map(|e| e.retained_bytes())
            .sum();
        if shifted {
            self.restream(family, step, out);
        } else if discarded {
            // A dropped trailing block moves no surviving index, but its live row must not
            // survive assembly. This is not an index-shift or retry reset.
            tracing::debug!(
                target: "provider.display.indices",
                family,
                step = step.0,
                "discarded display block at assembly; resetting"
            );
            self.replay(out);
        }
    }

    fn restream(&self, family: &str, step: StepId, out: &mut Vec<NormalizedEvent>) {
        INDEX_RESETS.fetch_add(1, Ordering::Relaxed);
        tracing::debug!(
            target: "provider.display.indices",
            family,
            step = step.0,
            "display block indices shifted; resetting and re-streaming"
        );
        self.replay(out);
    }

    fn replay(&self, out: &mut Vec<NormalizedEvent>) {
        out.push(NormalizedEvent::Display(DisplayEvent::DisplayReset));
        // Announcements first, at their new positions, so a block's words follow its own.
        for (index, value) in self.parts.values().enumerate() {
            if let Some(DisplayEvent::BlockStarted {
                kind,
                tool_call_id,
                name,
                ..
            }) = &value.announcement
            {
                out.push(NormalizedEvent::Display(DisplayEvent::BlockStarted {
                    mid: None,
                    order: u32::try_from(index).unwrap_or(u32::MAX),
                    kind: kind.clone(),
                    tool_call_id: tool_call_id.clone(),
                    name: name.clone(),
                }));
            }
        }
        for (index, value) in self.parts.values().enumerate() {
            if value.dropped {
                out.push(NormalizedEvent::Display(DisplayEvent::DisplayGap {
                    dropped: 1,
                }));
            } else if let Some(event) = &value.event {
                let mut event = event.clone();
                event.set_part(index as u64);
                out.push(NormalizedEvent::Display(event));
            }
        }
    }
}
