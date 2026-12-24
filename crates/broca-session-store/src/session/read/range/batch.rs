use super::*;
use crate::frame::FrameKey;
use crate::segment::SegmentError;

/// A broad scan fetches adjacent blocks together, but still opens each authenticated unit
/// separately. Bound both the read-ahead and the buffer, except for a single oversized block.
pub(super) struct BlockBatch {
    offset: u64,
    bytes: Vec<u8>,
    pub(super) end: usize,
}

impl BlockBatch {
    const MAX_BYTES: u64 = 256 * 1024;
    const MAX_BLOCKS: usize = 64;

    pub(super) async fn read<B: SessionBackend>(
        place: &Place<'_, B>,
        object: &str,
        layout: &SegmentLayout,
        first: usize,
        before: u64,
    ) -> Result<Self, SessionError> {
        let (offset, len) = layout.block_span(first).map_err(SessionError::Segment)?;
        let mut end_byte = offset.checked_add(len).ok_or_else(bad_span)?;
        let mut end = first + 1;
        for block in layout.index.blocks[end..].iter().take(Self::MAX_BLOCKS - 1) {
            if block.offset != end_byte
                || block.first_ordinal.is_some_and(|ordinal| ordinal >= before)
            {
                break;
            }
            let Some(next) = end_byte.checked_add(block.len) else {
                break;
            };
            if next - offset > Self::MAX_BYTES {
                break;
            }
            end_byte = next;
            end += 1;
        }
        let bytes = place
            .backend
            .get_object_range(place.addr, object, offset..end_byte)
            .await?
            .ok_or_else(|| SessionError::Fold(format!("sealed segment {object} is missing")))?;
        Ok(Self { offset, bytes, end })
    }

    pub(super) fn block(
        &self,
        layout: &SegmentLayout,
        position: usize,
        key: &FrameKey,
        object: &str,
    ) -> Result<Vec<(u64, Record)>, SessionError> {
        self.selected(layout, position, key, object, |_| true)
    }

    /// [`Self::block`], decoding only the records whose kind `select` accepts.
    pub(super) fn selected(
        &self,
        layout: &SegmentLayout,
        position: usize,
        key: &FrameKey,
        object: &str,
        select: fn(u32) -> bool,
    ) -> Result<Vec<(u64, Record)>, SessionError> {
        let (offset, len) = layout.block_span(position).map_err(SessionError::Segment)?;
        let from = usize::try_from(offset.checked_sub(self.offset).ok_or_else(bad_span)?)
            .map_err(|_| bad_span())?;
        let len = usize::try_from(len).map_err(|_| bad_span())?;
        let end = from.checked_add(len).ok_or_else(bad_span)?;
        let sealed = self.bytes.get(from..end).ok_or_else(bad_span)?;
        layout
            .selected_block(position, sealed, key, object.as_bytes(), select)
            .map_err(SessionError::Segment)
    }
}

fn bad_span() -> SessionError {
    SessionError::Segment(SegmentError::Malformed("block span past the end"))
}
