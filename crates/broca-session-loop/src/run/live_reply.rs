//! A reply's words on their way to the display lanes, cleaned of copied part numbers.
//!
//! In a run whose requests number their parts (`§12§ `), the model sometimes copies the notation
//! into its reply. Every read serves such a reply cleaned
//! (`broca_protocol::tags::exposed_model_text`), so its live words are cleaned the same way:
//! per text part, what the display lanes were given is always a prefix of the text a read will
//! serve, and once the message is complete it equals that text. Only live text changes:
//! reasoning, tool calls, the stored message and the control lane keep the model's own bytes.

use std::borrow::Cow;

use broca_protocol::content::{AssistantMessage, ContentBlock};
use broca_protocol::tags::{exposed_model_text, ReplyCleaning};
use broca_protocol::DisplayEvent;
use cortexkit_compaction_view::clean::is_js_space;

const SECTION: char = '§';

/// A letter put next to a piece of a text to clean it apart from the rest: the cleaning takes
/// text at an edge for the start or the end of the reply, and no notation contains a letter.
const NEIGHBOUR: &str = "x";

/// The characters besides `§` that a part number's notation is made of, broken forms included:
/// the digits, the end of `§5">`, the point of `§5.1`, and what a model has put where the closing
/// `§` belongs (the view library's list of closers). Taking one notation out can join what stood
/// around it to another one (`§§5$1§`), so none of them settles the text before it.
fn is_notation(c: char) -> bool {
    c.is_ascii_digit()
        || matches!(
            c,
            '"' | '.'
                | '>'
                | '<'
                | '$'
                | '\u{04A9}'
                | '^'
                | '~'
                | '='
                | '{'
                | '}'
                | '#'
                | '@'
                | '\\'
        )
}

/// One text part's words as they arrive, given out as soon as nothing that can still follow
/// changes how they are cleaned.
///
/// Two things wait. Trailing whitespace does, because cleaning trims the end of the text. And
/// everything from a `§` on does, until a character that isn't whitespace and that notation is
/// never made of: notation always starts with a `§` and reaches at most over that one character,
/// so the text up to and including it can be cleaned apart from what follows.
#[derive(Debug, Default)]
struct SettledText {
    /// The rule that reads clean the reply by.
    rule: ReplyCleaning,
    /// The words held back, as the model wrote them.
    held: String,
    /// `held` ends in a run of characters that part-number notation is made of, begun by a `§`.
    in_notation: bool,
    /// Words before `held` were cleaned already, so `held` isn't the start of the text.
    begun: bool,
    /// Whitespace that ended the last cleaned words, given out before the next ones, if any.
    space: String,
    /// Something was given out, so whitespace is no longer leading.
    shown: bool,
}

impl SettledText {
    fn new(rule: ReplyCleaning) -> Self {
        Self {
            rule,
            ..Self::default()
        }
    }

    /// Takes the part's next words and returns the cleaned ones to give out now, maybe none.
    fn push(&mut self, words: &str) -> String {
        let mut settled = None;
        for (at, c) in words.char_indices() {
            match c {
                SECTION => self.in_notation = true,
                c if is_js_space(c) => self.in_notation = false,
                c if self.in_notation && is_notation(c) => {}
                c => {
                    self.in_notation = false;
                    settled = Some(self.held.len() + at + c.len_utf8());
                }
            }
        }
        self.held.push_str(words);
        let Some(settled) = settled else {
            return String::new();
        };
        let rest = self.held.split_off(settled);
        let ready = std::mem::replace(&mut self.held, rest);
        self.clean(&ready, NEIGHBOUR)
    }

    /// The part ended: returns the cleaned rest of what was held back, maybe nothing.
    fn finish(&mut self) -> String {
        let rest = std::mem::take(&mut self.held);
        self.in_notation = false;
        self.clean(&rest, "")
    }

    /// Cleans `piece`, the text's next words, which `after` follows, and returns what to give
    /// out: the whitespace at its end waits for the next words.
    fn clean(&mut self, piece: &str, after: &str) -> String {
        let mut words = std::mem::take(&mut self.space);
        if piece.contains(SECTION) {
            let before = if self.begun { NEIGHBOUR } else { "" };
            let piece = format!("{before}{piece}{after}");
            let cleaned = exposed_model_text(Some(self.rule), &piece);
            let cleaned = cleaned.strip_prefix(before).unwrap_or(&cleaned);
            words.push_str(cleaned.strip_suffix(after).unwrap_or(cleaned));
        } else {
            words.push_str(piece);
        }
        self.begun |= !piece.is_empty();
        if !self.shown {
            words = words.trim_start_matches(is_js_space).to_owned();
        }
        let end = words.trim_end_matches(is_js_space).len();
        self.space = words.split_off(end);
        self.shown |= !words.is_empty();
        words
    }
}

/// A text part of the message a step streams, and the event its next words go out as.
struct TextPart {
    /// The part's own delta, without words.
    event: DisplayEvent,
    text: SettledText,
}

/// The provider's display events of one message, with the text parts' words cleaned when the
/// run cleans its replies. Otherwise every event passes as it came.
pub(super) struct LiveReply {
    clean: Option<ReplyCleaning>,
    parts: Vec<TextPart>,
}

impl LiveReply {
    /// `clean` is the rule that the message's stored row will be read by
    /// ([`crate::writer::Writer::reply_cleaning`]).
    pub(super) fn new(clean: Option<ReplyCleaning>) -> Self {
        Self {
            clean,
            parts: Vec::new(),
        }
    }

    /// Takes one display event and returns the events to pass on, in order.
    ///
    /// A text delta whose words all wait is passed on without words: it still starts its block,
    /// and [`Self::shows`] keeps it off the lanes. A numbered part's words wait until the
    /// message ends, since a provider may return to a part after starting another one. A text
    /// without a part number ends at the next delta of anything else, because the same key then
    /// names another text.
    pub(super) fn take(&mut self, mut event: DisplayEvent) -> Vec<DisplayEvent> {
        let Some(rule) = self.clean else {
            return vec![event];
        };
        if matches!(event, DisplayEvent::DisplayReset) {
            self.parts.clear();
        }
        if event.delta().is_none() {
            return vec![event];
        }
        let mut out = Vec::new();
        let part = event.part();
        let is_text = matches!(
            event,
            DisplayEvent::TextDelta {
                tool_call_id: None,
                ..
            }
        );
        if !is_text || part.is_some() {
            if let Some(at) = self.parts.iter().position(|p| p.event.part().is_none()) {
                out.extend(self.parts.remove(at).end());
            }
        }
        if let DisplayEvent::TextDelta { delta, .. } = &mut event {
            if is_text {
                let words = std::mem::take(delta);
                let at = self
                    .parts
                    .iter()
                    .position(|known| known.event.part() == part)
                    .unwrap_or_else(|| {
                        self.parts.push(TextPart {
                            event: event.clone(),
                            text: SettledText::new(rule),
                        });
                        self.parts.len() - 1
                    });
                event.append_delta(&self.parts[at].text.push(&words));
            }
        }
        out.push(event);
        out
    }

    /// The message is complete: returns the words held back that are ordinary text after all.
    pub(super) fn finish(&mut self) -> Vec<DisplayEvent> {
        self.parts.drain(..).filter_map(TextPart::end).collect()
    }

    /// Whether `event` goes out on a lane (see [`goes_out`]).
    pub(super) fn shows(&self, event: &DisplayEvent) -> bool {
        goes_out(event, self.clean.is_some())
    }
}

/// Whether `event`, a display event of a message whose text is cleaned when `clean`, goes out
/// on a lane: a cleaned text delta without words doesn't.
pub(super) fn goes_out(event: &DisplayEvent, clean: bool) -> bool {
    !(clean && is_empty_text(event))
}

impl TextPart {
    /// The part's last words, or `None` when none are left.
    fn end(mut self) -> Option<DisplayEvent> {
        let words = self.text.finish();
        self.event.append_delta(&words);
        Some(self.event).filter(|event| !is_empty_text(event))
    }
}

fn is_empty_text(event: &DisplayEvent) -> bool {
    matches!(event, DisplayEvent::TextDelta { delta, .. } if delta.is_empty())
}

/// `message` as reads will serve it: with `clean`, its text parts cleaned.
pub(super) fn served(
    message: &AssistantMessage,
    clean: Option<ReplyCleaning>,
) -> Cow<'_, AssistantMessage> {
    if clean.is_none() {
        return Cow::Borrowed(message);
    }
    let mut served = message.clone();
    for block in &mut served.content {
        if let ContentBlock::Text { text } | ContentBlock::TextWithState { text, .. } = block {
            *text = exposed_model_text(clean, text).into_owned().into();
        }
    }
    Cow::Owned(served)
}

#[cfg(test)]
mod tests;
