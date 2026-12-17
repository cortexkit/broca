//! Checks the bytes the session door already holds for a session's move stream against the
//! copy cached here (`session-store-moves/streams/<addr>`), before a move relies on them.
//!
//! An export sends only the bytes past the door's durable end, and a cut seals what the door
//! holds. So a prepare that plans from the door's durable end, and reports the digest of its
//! own copy up to there, is right only while the door's bytes below that end are the copy's.
//! Export frames are ciphertext with fresh randomness: two exports of the same snapshot have
//! the same length and different bytes. A copy rewritten while the door kept an earlier
//! encoding therefore looks complete by length, and every later seal of it would fail. The
//! door's bytes are what a seal compares against, so where the two differ the door's win:
//! prepare rewrites the copy from them, and an export refuses until a prepare has.

use super::{store::stream_lost, *};
use broca_session_store::session::moves;
use sha2::Digest as _;
use std::{
    collections::HashMap,
    io::{Read as _, Seek as _, Write as _},
    path::Path,
    sync::Weak,
};

/// One async lock per cached stream file, held while a move reads, rewrites or admits it.
#[derive(Default)]
pub(super) struct StreamLocks(std::sync::Mutex<HashMap<PathBuf, Weak<tokio::sync::Mutex<()>>>>);

impl StreamLocks {
    pub(super) async fn lock(&self, path: &Path) -> tokio::sync::OwnedMutexGuard<()> {
        let gate = {
            let mut gates = self.0.lock().unwrap();
            gates.retain(|_, gate| gate.strong_count() > 0);
            let gate = gates
                .get(path)
                .and_then(Weak::upgrade)
                .unwrap_or_else(|| Arc::new(tokio::sync::Mutex::new(())));
            gates.insert(path.to_owned(), Arc::downgrade(&gate));
            gate
        };
        gate.lock_owned().await
    }
}

/// The permanent refusal of a door stream this computer can't repair: its bytes fail their own
/// frame hashes or digest, end inside a frame the copy here can't finish, or can no longer be
/// read back. Sealing over it would fail, and guessing would seal the wrong bytes. The
/// mover's refusal detail admits only a reason, so the ref and offset travel in the message.
fn door_stream_invalid(reference: &str, offset: u64, why: &str) -> ErrorBody {
    tracing::error!(session_ref = %reference, offset, why,
        "the session door holds a move stream this computer can't repair");
    ErrorBody::with_participant_failed_detail(
        contract::errors::ParticipantFailedDetail::new("door_stream_invalid"),
        format!("door_stream_invalid: the session door's stream for {reference} fails at offset {offset}: {why}"),
    )
}

/// A door call that failed while checking or repairing a prefix. Only a planning prepare may
/// refuse for good, and only when the door can no longer serve bytes below its floor; any other
/// failure is a retry.
fn door_refusal(
    reference: &str,
    offset: u64,
    error: SessionDoorError,
    planning: bool,
) -> ErrorBody {
    if planning && error.door_code.as_deref() == Some("below_floor") {
        return door_stream_invalid(
            reference,
            offset,
            "the door no longer serves its bytes below its floor",
        );
    }
    unavailable(error)
}

impl Driver {
    /// The door's durable end for `reference`, once the door's bytes below it are the cached
    /// copy's, repaired from the door if they differ. A copy that is missing, short or damaged
    /// below that end is still refused as lost: only an intact copy is compared or repaired.
    pub(super) async fn planned_door_end(
        &self,
        reference: &str,
        cached: &Path,
        cut: &str,
    ) -> Result<u64, ErrorBody> {
        let end = self
            .door
            .durable_offset(reference)
            .await
            .map_err(unavailable)?;
        if end == 0 {
            return Ok(0);
        }
        let prefix = moves::stream_prefix(cached, end).map_err(stream_lost)?;
        let door = self
            .door
            .digest(reference, end)
            .await
            .map_err(|error| door_refusal(reference, end, error, true))?;
        let local = moves::prefix_digest(cached, end).map_err(stream_lost)?;
        if door.digest != local {
            self.repair_stream(reference, cached, cut, (end, prefix), &door, &local)
                .await?;
        }
        Ok(end)
    }

    /// Refuse, as a retry, when the door's bytes below `end`, a durable end it just answered,
    /// differ from the cached copy at `path`. Run before anything is appended at `end` or
    /// admitted from it: the bytes may have changed since the move planned, and a door whose
    /// end moved on is fine only when what it gained is the copy's.
    pub(super) async fn check_door_prefix(
        &self,
        reference: &str,
        path: &Path,
        end: u64,
        op: Op,
    ) -> Result<(), ErrorBody> {
        if end == 0 {
            return Ok(());
        }
        let door = self
            .door
            .digest(reference, end)
            .await
            .map_err(|error| door_refusal(reference, end, error, false))?;
        let local = moves::prefix_digest(path, end).map_err(stream_lost)?;
        if door.digest == local {
            return Ok(());
        }
        tracing::warn!(session_ref = %reference, ?op, door_end = end, door_digest = %door.digest,
            local_digest = %local, "the session door's move stream differs from the cached copy");
        Err(refusal(
            "unavailable",
            "door_prefix_changed: the session door's stream below its durable end differs from \
             the cached copy; a new prepare repairs the copy from the door",
            json!({"reason": "door_prefix_changed"}),
        ))
    }

    /// Replace the cached copy's first `end` bytes with the door's. The copy keeps its own bytes
    /// from `end` to `prefix`, the end of the frame `end` falls in, which it checked: they
    /// finish a frame the door holds only part of. Every frame up to `prefix` must then pass its
    /// own hash, and the door's bytes must match its digest, or nothing changes.
    async fn repair_stream(
        &self,
        reference: &str,
        cached: &Path,
        cut: &str,
        (end, prefix): (u64, u64),
        door: &DoorDigest,
        local: &str,
    ) -> Result<(), ErrorBody> {
        if door.floor > 0 {
            return Err(door_stream_invalid(
                reference,
                door.floor,
                "the door can't serve its bytes below its floor",
            ));
        }
        let parent = cached
            .parent()
            .ok_or_else(|| unavailable("cached stream has no folder"))?;
        // Abort removes a file of this name, so a repair cut short leaves nothing behind.
        let temp = cached.with_extension(cut);
        let written = self
            .write_repair(reference, cached, &temp, (end, prefix), door)
            .await;
        if let Err(error) = written {
            let _ = std::fs::remove_file(&temp);
            return Err(error);
        }
        std::fs::rename(&temp, cached).map_err(unavailable)?;
        broca_records::move_fence::sync_dir(parent).map_err(unavailable)?;
        tracing::warn!(session_ref = %reference, door_end = end, door_digest = %door.digest,
            local_digest = %local,
            "repaired the cached move stream from the session door: its bytes below the door's durable end differed");
        Ok(())
    }

    async fn write_repair(
        &self,
        reference: &str,
        cached: &Path,
        temp: &Path,
        (end, prefix): (u64, u64),
        door: &DoorDigest,
    ) -> Result<(), ErrorBody> {
        let mut file = broca_owner_only::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(temp)
            .map_err(unavailable)?;
        let mut hash = sha2::Sha256::new();
        let mut offset = 0;
        while offset < end {
            let page = self
                .door
                .read_stream(reference, offset)
                .await
                .map_err(|error| door_refusal(reference, offset, error, true))?;
            if page.from_offset != offset || page.end_offset <= offset || page.stream_end < end {
                return Err(unavailable(
                    "the session door's stream changed while it was read back",
                ));
            }
            let take = (page.end_offset.min(end) - offset) as usize;
            file.write_all(&page.bytes[..take]).map_err(unavailable)?;
            hash.update(&page.bytes[..take]);
            offset += take as u64;
        }
        if broca_session_store::codec::hex(&hash.finalize()) != door.digest {
            return Err(door_stream_invalid(
                reference,
                end,
                "the bytes the door served differ from its own digest",
            ));
        }
        let mut copy = std::fs::File::open(cached).map_err(stream_lost)?;
        copy.seek(std::io::SeekFrom::Start(end))
            .map_err(stream_lost)?;
        let copied = std::io::copy(&mut copy.take(prefix - end), &mut file).map_err(stream_lost)?;
        if copied != prefix - end {
            return Err(stream_lost("cached frame tail is short"));
        }
        file.sync_all().map_err(unavailable)?;
        drop(file);
        match moves::frame_fault(temp, prefix).map_err(stream_lost)? {
            None => Ok(()),
            Some(at) => Err(door_stream_invalid(
                reference,
                at,
                "a frame the door holds fails its own hash, or the door's last frame is \
                 unfinished and differs from the cached copy's, so this computer can't finish it",
            )),
        }
    }
}
