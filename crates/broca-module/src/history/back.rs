//! A history page read back from its newest end.
//!
//! A page that goes back keeps its newest messages, and only their sizes say how many it has room
//! for. So it is read in steps, newest first, and each message of a step is read once. The page
//! never looks at the messages before the ones that fill it.

use super::{ServeError, ServeHandler, SessionReadMessage, SessionReadRequest};

#[cfg(test)]
pub(crate) mod shrinking_ranges;

/// How many messages the first step reads. The sizes of the messages read so far say how far the
/// next one goes, so two steps read an ordinary page. One in tests, so that a page of any chat
/// takes steps, and one starts at every message.
const FIRST_STEP: u64 = if cfg!(test) { 1 } else { 16 };

/// The messages a page that covers `start..stop` keeps, oldest first, and the shape of their rows.
/// `step` asks for a number of messages from one on, with everything else that the page asks for.
///
/// These are as many of the newest messages as have room in the largest reply, and one when even
/// that is too large. A message that no reply can carry refuses the page when the page isn't full
/// before it.
pub(super) async fn newest<H: ServeHandler + ?Sized>(
    handler: &H,
    start: u64,
    stop: u64,
    step: impl Fn(u64, u64) -> SessionReadRequest,
) -> Result<(Vec<SessionReadMessage>, Option<String>), ServeError> {
    #[cfg(test)]
    if shrinking_ranges::USED.get() {
        return shrinking_ranges::newest(handler, start, stop, step).await;
    }
    const ROOM: u64 = broca_wire::READ_MAXIMUM_MAX_BYTES;
    let mut newest_first: Vec<SessionReadMessage> = Vec::new();
    let mut bytes = 0;
    let mut row_shape: Option<String> = None;
    // Where a read goes on after the page's last message.
    let mut after_page = None;
    let mut end = stop;
    let mut count = FIRST_STEP;
    while start < end && bytes < ROOM {
        let from = end.saturating_sub(count).max(start);
        let mut request = step(from, end - from);
        request.page_from = Some(start);
        let session = request.session.session.clone();
        let mut page = handler.read(request).await?;
        row_shape.clone_from(&page.row_shape);
        if end == stop {
            after_page = page.next_from_ordinal;
        }
        end = from;
        let messages = std::mem::take(&mut page.messages);
        let around = broca_protocol::serialized_json_bytes(&page);
        for mut message in messages.into_iter().rev() {
            let size = broca_protocol::serialized_json_bytes(&message);
            if size.saturating_add(around) > ROOM {
                // Refused as a read that starts at the message is.
                page.next_from_ordinal = match newest_first.is_empty() {
                    true => after_page,
                    false => Some(message.ordinal + 1),
                };
                page.messages = vec![message];
                crate::serve::cap_page_bytes(&mut page, ROOM, false, &session)?;
                message = page.messages.pop().expect("a page keeps its only message");
            }
            if !newest_first.is_empty() && bytes + size > ROOM {
                bytes = ROOM;
                break;
            }
            bytes += size;
            newest_first.push(message);
            if bytes >= ROOM {
                break;
            }
        }
        // As many as the room left takes when they are as long as those read, and the one more
        // that shows the page is full.
        let average = (bytes / (stop - end)).max(1);
        count = ROOM.saturating_sub(bytes) / average + 1;
    }
    newest_first.reverse();
    Ok((newest_first, row_shape))
}
