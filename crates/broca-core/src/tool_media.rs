//! Capture tool bytes independently of the model's current media profile.

use broca_protocol::{
    content::media_not_shown_marker, BatchId, MediaMarkerReason, MediaRef, ToolCallId, ToolOutput,
    ToolOutputPart, ToolResult,
};

use crate::{tool_plane::BatchCtx, Mapped};

#[derive(Debug)]
pub struct CaptureFailure {
    pub reason: MediaMarkerReason,
    /// Detected metadata is available after validation, even if storage failed.
    pub media: Option<MediaRef>,
}

/// Where a tool's media goes when a result arrives, and which references were captured for each
/// call. The tool plane captures through it, and captures media at all only when a batch carries
/// one. The run loop checks a completed result against `captured_for` before hooks or the log see
/// it ([`enforce_provenance`]). The run loop's `PendingMedia` implements it.
#[async_trait::async_trait]
pub trait MediaCapture: Send + Sync + std::fmt::Debug {
    /// Validates `bytes` and keeps them for the call until its result is stored with them. A
    /// failure describes a tool that ran, so the caller shows it as a marker part, never as an
    /// unsent call.
    async fn capture(
        &self,
        batch_id: &BatchId,
        call_id: &ToolCallId,
        bytes: Vec<u8>,
        declared_mime: String,
    ) -> Result<MediaRef, CaptureFailure>;
    /// The exact references captured for this call, in capture order.
    fn captured_for(&self, batch_id: &BatchId, call_id: &ToolCallId) -> Vec<MediaRef>;
}

/// A picture or another file of a tool's answer, decoded, before the chat has it.
#[derive(Clone)]
pub struct ArrivedFile {
    /// Which part of the answer it is.
    pub index: usize,
    pub bytes: Vec<u8>,
    /// What its provider says it is. A file that can't be kept is named by this.
    pub metadata: MediaRef,
}

/// The files of one answer that the chat doesn't have yet. An answer over the model's limits has two
/// versions, all of it and what fits. A cut leaves out text only, so both hold the same files in the
/// same order, and their bytes are kept once.
#[derive(Clone, Default)]
pub struct ArrivedFiles {
    files: Vec<ArrivedFile>,
    /// For each version of the answer, which of its parts the files are.
    places: Vec<Vec<usize>>,
}

impl ArrivedFiles {
    /// `versions` are the files of each version of the answer.
    pub fn of_versions(versions: Vec<Vec<ArrivedFile>>) -> Self {
        let places = versions
            .iter()
            .map(|files| files.iter().map(|file| file.index).collect())
            .collect();
        Self {
            files: versions.into_iter().next().unwrap_or_default(),
            places,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.files.is_empty()
    }

    /// Hands each file to the chat of `ctx`, as one of the call `id`.
    pub async fn capture(self, ctx: &BatchCtx, id: &ToolCallId) -> CapturedFiles {
        let mut parts = Vec::with_capacity(self.files.len());
        for file in self.files {
            parts.push(capture_one(ctx, id, file).await);
        }
        CapturedFiles {
            parts,
            places: self.places,
        }
    }
}

/// What became of an answer's files: for each a reference to it, or the marker that says why it isn't
/// shown.
pub struct CapturedFiles {
    parts: Vec<ToolOutputPart>,
    places: Vec<Vec<usize>>,
}

impl CapturedFiles {
    /// Names the files in every version of the answer, given in the order they came from.
    pub fn name_in<'v>(&self, versions: impl IntoIterator<Item = &'v mut Mapped>) {
        for (version, places) in versions.into_iter().zip(&self.places) {
            let ToolOutput::Parts { parts } = &mut version.result.output else {
                continue;
            };
            debug_assert_eq!(places.len(), self.parts.len(), "a cut drops no file");
            for (index, part) in places.iter().zip(&self.parts) {
                parts[*index] = part.clone();
                if matches!(part, ToolOutputPart::Media { .. }) {
                    version.notices.retain(|notice| notice != index);
                }
            }
        }
    }
}

async fn capture_one(ctx: &BatchCtx, id: &ToolCallId, file: ArrivedFile) -> ToolOutputPart {
    let captured = match &ctx.media_capture {
        Some(handle) => {
            handle
                .capture(&ctx.batch_id, id, file.bytes, file.metadata.mime.clone())
                .await
        }
        None => Err(
            match crate::media_validation::validate_media(&file.bytes, &file.metadata.mime) {
                Ok(media) => CaptureFailure {
                    reason: MediaMarkerReason::StoreFailed,
                    media: Some(media),
                },
                Err(reason) => CaptureFailure {
                    reason,
                    media: None,
                },
            },
        ),
    };
    match captured {
        Ok(media) => ToolOutputPart::Media { media },
        Err(failure) => ToolOutputPart::Text {
            text: media_not_shown_marker(
                failure.media.as_ref().unwrap_or(&file.metadata),
                failure.reason,
            )
            .into(),
        },
    }
}

/// Only exact references produced for this call may survive into hook metadata
/// and the session log. Store existence, or a matching digest with altered metadata, is
/// not evidence that a tool captured those bytes.
pub fn enforce_provenance(result: &mut ToolResult, captured: &[MediaRef]) {
    if let ToolOutput::Parts { parts } = &mut result.output {
        for part in parts {
            if let ToolOutputPart::Media { media } = part {
                if !captured.contains(media) {
                    *part = ToolOutputPart::Text {
                        text: media_not_shown_marker(media, MediaMarkerReason::Provenance).into(),
                    };
                }
            }
        }
    }
}
