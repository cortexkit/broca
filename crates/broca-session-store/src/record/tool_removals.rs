use std::collections::BTreeSet;

use broca_protocol::session_change::{tool_removal_text, ToolRemoval};

use super::{PlanNoteKind, PlanNotes, RefreshApplied};
use crate::codec::{
    finish_req, put_opt, put_req, read_fields, skip_unknown, take_one, take_req, DecodeError,
    DecodeErrorKind, Raw, Value, Wire,
};
use crate::held::HeldBytes;

impl Value for ToolRemoval {
    const WIRE: Wire = Wire::Len;
    const NAME: &'static str = "ToolRemoval";

    fn write(&self, out: &mut Vec<u8>) {
        put_req(out, 1, false, &self.name);
        put_opt(out, 2, false, &self.provider);
        put_opt(out, 3, false, &self.preset);
        put_req(out, 4, false, &self.moved);
    }

    fn read(raw: Raw<'_>) -> Result<Self, DecodeError> {
        let at = Self::NAME;
        let (mut name, mut provider, mut preset, mut moved) = (None, None, None, None);
        read_fields(raw, at, |field| match field.number {
            // Both a missing name and an explicitly empty name are rejected by the enclosing
            // snapshot's validator, which names the field holding the invalid entry.
            1 => take_one(&mut name, field, at),
            2 => take_one(&mut provider, field, at),
            3 => take_one(&mut preset, field, at),
            4 => take_req(&mut moved, field, at),
            _ => skip_unknown(field, at),
        })?;
        Ok(Self {
            name: finish_req(name, at)?,
            provider,
            preset,
            moved: finish_req(moved, at)?,
        })
    }
}

impl HeldBytes for ToolRemoval {
    fn heap_bytes(&self) -> usize {
        self.name.heap_bytes() + self.provider.heap_bytes() + self.preset.heap_bytes()
    }
}

pub(crate) fn validate_removals(
    removals: &[ToolRemoval],
    at: &'static str,
) -> Result<(), DecodeError> {
    let mut names = BTreeSet::new();
    for removal in removals {
        if removal.name.is_empty()
            || !names.insert(removal.name.as_str())
            || removal.provider.as_ref().is_some_and(String::is_empty)
            || removal.preset.as_ref().is_some_and(String::is_empty)
            || (removal.provider.is_none() && (removal.preset.is_some() || removal.moved))
        {
            return Err(DecodeError::new(at, DecodeErrorKind::BadValue(at)));
        }
    }
    Ok(())
}

pub(super) fn validate_refresh_applied(applied: &RefreshApplied) -> Result<(), DecodeError> {
    validate_removals(&applied.removals, "RefreshApplied.removals")
}

/// A moved note uses the same name twice. Its length locates the first name without treating
/// any characters in it as separators. Reconstruct the entire note to confirm the match.
pub(super) fn moved_subject(text: &str) -> Option<&str> {
    const PREFIX: &str = "Tool \"";
    const TAIL: &str = " from codemode, not directly.";
    if !text.starts_with(PREFIX) || !text.ends_with(TAIL) {
        return None;
    }
    let fixed = tool_removal_text("", true).len();
    let names = text.len().checked_sub(fixed)?;
    if !names.is_multiple_of(2) {
        return None;
    }
    let name = text.get(PREFIX.len()..PREFIX.len() + names / 2)?;
    (text == tool_removal_text(name, true)).then_some(name)
}

pub(crate) fn validate_plan_notes(delivery: &PlanNotes) -> Result<(), DecodeError> {
    const AT: &str = "PlanNotes.moved_tools";
    let bad_value = || DecodeError::new(AT, DecodeErrorKind::BadValue(AT));
    let mut moved = BTreeSet::new();
    if !delivery.moved_tools.is_empty() {
        let refused: BTreeSet<_> = delivery.refused_tools.iter().map(String::as_str).collect();
        for name in &delivery.moved_tools {
            if name.is_empty() || !refused.contains(name.as_str()) || !moved.insert(name.as_str()) {
                return Err(bad_value());
            }
        }
    }
    for note in &delivery.notes {
        if note.kind != PlanNoteKind::ToolRemoval {
            continue;
        }
        if let Some(name) = moved_subject(&note.text) {
            if !moved.contains(name) {
                return Err(bad_value());
            }
        } else if !moved.is_empty()
            && note
                .plain_removal_subject()
                .is_none_or(|name| moved.contains(name))
        {
            // A delivery with moved tools cannot render contradictory or unrecognizable removal text.
            return Err(bad_value());
        }
    }
    Ok(())
}
