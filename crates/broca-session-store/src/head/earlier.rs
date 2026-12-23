//! Where a session's older messages are, when it continues a chat that another session began.
//!
//! A chat can move from one runner to another without its closed messages being copied: they stay
//! sealed in the store of the runner that wrote them, and the next session starts at the number
//! after them. Its head then names those parts, oldest first, so nobody who reads the session
//! mistakes its first message for the chat's.

use super::{Head, SessionStart};
use crate::codec::{DecodeError, DecodeErrorKind};
use crate::session::PartRef;

crate::message! {
    /// One earlier part of the chat, and whose store holds it.
    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    pub struct EarlierPart {
        /// The name of the store the part is in, which the runner that opens the part turns into
        /// a place. This library gives it no meaning.
        1 req store: String,
        2 req part: PartRef,
    }
}

crate::message! {
    /// The chat's earlier parts, oldest first. Together they hold every message before the
    /// session's first.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct EarlierParts {
        1 rep parts: EarlierPart,
    }
}

/// Where a session begins in its chat, and what holds the messages before it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionBeginning {
    pub start: SessionStart,
    /// Oldest first, or empty when nobody says where the messages before the start are.
    pub earlier: Vec<EarlierPart>,
}

impl SessionBeginning {
    /// Why no session can begin here, by the rules its head is held to when it is written and read.
    pub fn check(&self) -> Result<(), DecodeError> {
        self.start.check()?;
        if self.earlier.is_empty() {
            return Ok(());
        }
        let parts = EarlierParts {
            parts: self.earlier.clone(),
        };
        parts
            .check(&self.start)
            .map_err(|refused| DecodeError::new("Head", DecodeErrorKind::BadValue(refused)))
    }
}

/// The longest texts a part may be named with. The library's own are far shorter; these are the
/// limits the runners agreed on for passing a reference along.
const MAX_LOCATOR: usize = 1_024;
const MAX_INCARNATION: usize = 128;
const MAX_POSITION: usize = 256;
const MAX_STORE: usize = 32;

impl EarlierParts {
    /// The most parts a chat may have. A chat gets one each time it changes its runner, and a
    /// head is read and written whole.
    pub const MAX_PARTS: usize = 256;

    /// Refuses a list that doesn't hold exactly the messages before `start`: every part has to
    /// begin where the one before it ended, in message numbers and in part numbers.
    ///
    /// Only the lengths of the texts that name a part are checked. What they mean is checked when
    /// the part is opened, so a reference this build doesn't understand makes that part
    /// unreadable, not the whole session.
    fn check(&self, start: &SessionStart) -> Result<(), &'static str> {
        if self.parts.is_empty() {
            return Err("the list of earlier parts is empty");
        }
        if self.parts.len() > Self::MAX_PARTS {
            return Err("too many earlier parts");
        }
        let (mut first, mut tag_before) = (1, 0);
        for EarlierPart { store, part } in &self.parts {
            if !is_store_name(store) {
                return Err("an earlier part's store name is malformed");
            }
            if !(1..=MAX_LOCATOR).contains(&part.locator.len())
                || !(1..=MAX_INCARNATION).contains(&part.incarnation.len())
                || !(1..=MAX_POSITION).contains(&part.position.len())
            {
                return Err("an earlier part's reference has a text that is empty or too long");
            }
            if part.first != first || part.through.ordinal < first {
                return Err("the earlier parts' messages don't follow each other");
            }
            if part.tag_before != tag_before || part.through.tag_checkpoint < tag_before {
                return Err("the earlier parts' part numbers don't follow each other");
            }
            first = part
                .through
                .ordinal
                .checked_add(1)
                .ok_or("an earlier part ends at a number no message can follow")?;
            tag_before = part.through.tag_checkpoint;
        }
        if (first, tag_before) != (start.first_ordinal, start.tag_before) {
            return Err("the earlier parts don't end where the session starts");
        }
        Ok(())
    }
}

/// `^[a-z][a-z0-9-]{0,31}$`
fn is_store_name(name: &str) -> bool {
    name.len() <= MAX_STORE
        && name.starts_with(|first: char| first.is_ascii_lowercase())
        && name
            .bytes()
            .all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'-'))
}

impl Head {
    /// The chat's parts before the session's first message, oldest first.
    pub fn earlier(&self) -> &[EarlierPart] {
        self.earlier
            .as_ref()
            .map_or(&[], |earlier| earlier.parts.as_slice())
    }

    pub(super) fn check_earlier(&self) -> Result<(), DecodeError> {
        let checked = match (&self.earlier, &self.start) {
            (None, _) => return Ok(()),
            (Some(earlier), Some(start)) => earlier.check(start),
            (Some(_), None) => Err("earlier parts without a start"),
        };
        checked.map_err(|refused| DecodeError::new("Head", DecodeErrorKind::BadValue(refused)))
    }
}

#[cfg(test)]
mod tests;
