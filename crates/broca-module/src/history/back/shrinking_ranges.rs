//! The plain way to read a page back, which tests compare [`super::newest`] with: read the whole
//! range from its oldest message, and again from where each reply was full, and keep the newest
//! end of it all.

use super::{ServeError, ServeHandler, SessionReadMessage, SessionReadRequest};

thread_local! {
    /// Whether history pages are read this way on this thread.
    pub(crate) static USED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(super) async fn newest<H: ServeHandler + ?Sized>(
    handler: &H,
    start: u64,
    stop: u64,
    step: impl Fn(u64, u64) -> SessionReadRequest,
) -> Result<(Vec<SessionReadMessage>, Option<String>), ServeError> {
    let mut entries: Vec<SessionReadMessage> = Vec::new();
    let mut entry_bytes = 0;
    let mut row_shape = None;
    let mut from = start;
    while from < stop {
        let page = handler.read(step(from, stop - from)).await?;
        row_shape = page.row_shape;
        match (page.messages.last(), page.next_from_ordinal) {
            (Some(last), _) => from = last.ordinal + 1,
            (None, Some(next)) if next > from => from = next,
            (None, _) => break,
        }
        for entry in page.messages {
            entry_bytes += broca_protocol::serialized_json_bytes(&entry);
            entries.push(entry);
        }
        let mut dropped = 0;
        while entries.len() - dropped > 1 && entry_bytes > broca_wire::READ_MAXIMUM_MAX_BYTES {
            entry_bytes -= broca_protocol::serialized_json_bytes(&entries[dropped]);
            dropped += 1;
        }
        entries.drain(..dropped);
    }
    Ok((entries, row_shape))
}
