use std::collections::{BTreeMap, HashSet};
use std::io;
use std::path::Path;

use broca_session_store::backend::{LocalBackend, SessionAddr, Version};
use broca_session_store::head::{Head, Residence};
use broca_session_store::keys::DeploymentKey;
use broca_session_store::session::{PageDirection, PartError, PartSession, SealedPart};

use super::{PrepareError, Progress, PART_STORE};

const PAGE_MESSAGES: usize = 16;

pub(super) async fn check<E>(
    class_root: &Path,
    heads: &BTreeMap<SessionAddr, (Head, Version)>,
    deployment: &DeploymentKey,
    progress: &mut impl FnMut(Progress) -> Result<(), E>,
) -> Result<HashSet<SessionAddr>, PrepareError> {
    open_each(class_root, heads, deployment, async |part| {
        read_pages(&part, progress).await
    })
    .await
}

/// Open each exact reference against the durable inventory. A caller rechecking after repair
/// can skip the page walk: opening alone rejects a replaced incarnation.
pub(super) async fn open_each(
    class_root: &Path,
    heads: &BTreeMap<SessionAddr, (Head, Version)>,
    deployment: &DeploymentKey,
    mut visit: impl AsyncFnMut(SealedPart<LocalBackend>) -> Result<(), PrepareError>,
) -> Result<HashSet<SessionAddr>, PrepareError> {
    let mut seen = HashSet::new();
    let mut sources = HashSet::new();
    for (head, _) in heads.values() {
        for earlier in head.earlier() {
            if earlier.store != PART_STORE || !seen.insert(&earlier.part) {
                continue;
            }
            let part = &earlier.part;
            let source = PartSession::of(&part.locator, &part.incarnation).map_err(classify)?;
            if !heads.get(source.addr()).is_some_and(|(head, _)| {
                matches!(head.residence, Residence::Local(()) | Residence::Moving(_))
            }) {
                return Err(PrepareError::UnrestorableChat);
            }
            let opened = SealedPart::open(LocalBackend::new(class_root), deployment, part)
                .await
                .map_err(classify)?;
            visit(opened).await?;
            sources.insert(source.addr().clone());
        }
    }
    Ok(sources)
}

async fn read_pages<E>(
    opened: &SealedPart<LocalBackend>,
    progress: &mut impl FnMut(Progress) -> Result<(), E>,
) -> Result<(), PrepareError> {
    let part = opened.reference();
    let mut first = part.first;
    while first <= part.through.ordinal {
        let page = opened
            .entries(first, PageDirection::Forward, PAGE_MESSAGES)
            .await
            .map_err(classify)?;
        // A successful page must advance through consecutive messages, without skipping any.
        let mut next = first;
        for entry in &page {
            if entry.ordinal != next || next > part.through.ordinal {
                return Err(PrepareError::UnrestorableChat);
            }
            next = next.checked_add(1).ok_or(PrepareError::UnrestorableChat)?;
        }
        if next == first {
            return Err(PrepareError::UnrestorableChat);
        }
        drop(page);
        progress(Progress::PartPageRead {
            part: part.clone(),
            first,
            last: next - 1,
        })
        .map_err(|_| PrepareError::InterruptedProgress)?;
        first = next;
    }
    Ok(())
}

fn classify(error: PartError) -> PrepareError {
    match error {
        PartError::KeyUnavailable => PrepareError::MissingKey,
        PartError::Unsupported => PrepareError::UnsupportedFormat,
        // The sealed reader keeps the I/O category, but not the underlying error kind.
        PartError::Io => PrepareError::Io(io::ErrorKind::Other),
        PartError::Missing | PartError::Damaged | PartError::Mismatch => {
            PrepareError::UnrestorableChat
        }
    }
}
