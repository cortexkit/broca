//! The session-door stream of a part of a chat.
//!
//! It is filled for one move and discarded after it, unlike the stream of a session, which only
//! grows. Offsets never start again, though: after a discard the stream goes on at its end, and
//! the digest still covers what was there. A discard can also come too late, so that earlier
//! copies, whole or cut short, still stand in front of the newest one. So every copy is a stream
//! by itself, with its own first line, and a reader takes the one that ends where the cut ends.
use super::{running_digest::RunningDigest, store::stream_lost, *};
use broca_module::move_files::store::format_label;
use broca_records::move_fence::hold::{self, Hold, Midstate};
use broca_session_store::session::{moves, PartSession};
use broca_subc::session_door::DoorMidstate;
use std::sync::atomic::AtomicBool;

/// How long a stream waits that the door doesn't let go yet, at first and at most.
const FIRST_PAUSE: Duration = Duration::from_secs(5);
const LONGEST_PAUSE: Duration = Duration::from_secs(600);

fn resumed(state: Option<&DoorMidstate>, floor: u64) -> Result<RunningDigest, ErrorBody> {
    let state = match state {
        Some(state) => Midstate {
            chaining: state.chaining.clone(),
            tail: state.tail.clone(),
        },
        None if floor == 0 => return Ok(RunningDigest::new()),
        None => {
            return Err(unavailable(
                "the session door discarded the start of a stream and doesn't say its digest",
            ))
        }
    };
    RunningDigest::resume(&state, floor)
        .ok_or_else(|| unavailable("the session door sent a digest state that doesn't fit"))
}

/// Finds the copy that ends where a sealed stream ends, in the pages as they come.
struct NewestCopy {
    /// Where the sealed stream ends.
    end: u64,
    budget: u64,
    /// The bytes in front of the next page that a first line and a frame header could start in.
    carry: Vec<u8>,
    found: Option<Vec<u8>>,
    /// The label of a copy in a format that this build doesn't read.
    other_format: Option<String>,
}

/// A frame's length and digest.
const FRAME_HEADER: usize = 40;
const LABEL: &[u8] = b"broca-store-export/";

impl NewestCopy {
    fn new(end: u64, budget: u64) -> Self {
        Self {
            end,
            budget,
            carry: Vec::new(),
            found: None,
            other_format: None,
        }
    }

    /// Takes the page that ends at `at` in the stream.
    fn page(&mut self, page: &[u8], at: u64) -> Result<(), ErrorBody> {
        let begin = moves::STREAM.len() + FRAME_HEADER;
        let mut bytes = std::mem::take(&mut self.carry);
        if let Some(found) = &mut self.found {
            found.extend_from_slice(page);
        }
        bytes.extend_from_slice(page);
        let from = at - bytes.len() as u64;
        // Where the bytes begin that wait for the next page.
        let mut waits = bytes.len();
        let mut next = 0;
        while let Some(found) = bytes[next..].iter().position(|byte| *byte == LABEL[0]) {
            let start = next + found;
            if bytes.len() - start < begin && at < self.end {
                waits = start;
                break;
            }
            next = start + 1;
            let rest = &bytes[start..];
            if !rest.starts_with(LABEL) {
                continue;
            }
            let Some(frame) = rest.strip_prefix(moves::STREAM) else {
                let label = format_label(rest, b'\n');
                if label != "unknown" {
                    self.other_format = Some(label.to_owned());
                }
                continue;
            };
            let Some(length) = frame.first_chunk::<8>().map(|len| u64::from_le_bytes(*len)) else {
                continue;
            };
            let ends = (from + (start + begin) as u64).checked_add(length);
            if ends != Some(self.end) || length == 0 {
                continue;
            }
            if length > self.budget {
                return Err(super::stream::over_budget(length, self.budget));
            }
            self.found = Some(rest.to_vec());
        }
        self.carry = bytes.split_off(waits);
        Ok(())
    }

    fn finish(self) -> Result<Vec<u8>, ErrorBody> {
        match (self.found, self.other_format) {
            (Some(found), _) => Ok(found),
            (None, Some(label)) => Err(incompatible_version(
                label,
                moves::FORMAT,
                "unsupported store export stream format",
            )),
            (None, None) => Err(unavailable("the sealed stream of a part has no whole copy")),
        }
    }
}

impl Driver {
    /// The copy of a part that `cut` brings here in `stream`. Only what the last export wrote is
    /// kept, and what the door still holds in front of it is hashed and passed over.
    pub(super) async fn incoming_part(
        &self,
        stream: &str,
        cut: &str,
        op: Op,
    ) -> Result<Incoming, CutReadFailure> {
        let page = self
            .door
            .read_retained(stream, cut)
            .await
            .map_err(|error| door_failure(op, error))?;
        self.incoming_part_from(stream, cut, page, op).await
    }

    /// [`Self::incoming_part`], with the first page that the door still holds.
    pub(super) async fn incoming_part_from(
        &self,
        stream: &str,
        cut: &str,
        mut page: DoorRead,
        op: Op,
    ) -> Result<Incoming, CutReadFailure> {
        let (end, digest) = (page.stream_end, page.digest.clone());
        if digest.is_empty() {
            return Err(unavailable("the door sent no sealed digest for the cut").into());
        }
        let mut running = if page.from_offset == 0 {
            RunningDigest::new()
        } else {
            resumed(page.midstate.as_ref(), page.floor)?
        };
        let mut newest = NewestCopy::new(end, super::stream::MOVE_IMPORT_BUDGET);
        loop {
            if (page.stream_end, &page.digest) != (end, &digest)
                || page.from_offset != running.len()
                || page.end_offset <= page.from_offset
            {
                return Err(unavailable("sealed store metadata or page range changed").into());
            }
            running.update(&page.bytes);
            if running.len() != page.end_offset {
                return Err(unavailable("a page of the sealed stream has another length").into());
            }
            newest.page(&page.bytes, page.end_offset)?;
            if page.end_offset == end {
                break;
            }
            page = self
                .door
                .read(stream, page.end_offset, cut)
                .await
                .map_err(|error| door_failure(op, error))?;
        }
        if running.digest() != digest {
            return Err(CutReadFailure {
                refusal: refusal(
                    "digest_mismatch",
                    "store stream differs from sealed digest",
                    Value::Null,
                ),
                unknown_cause: Some("sealed SHA mismatch"),
            });
        }
        let bytes = newest.finish()?;
        moves::last_export(&bytes).map_err(broca_module::move_files::store::failure)?;
        Ok(Incoming {
            bytes,
            end,
            digest,
            frame_ends: Vec::new(),
        })
    }

    /// The hold that `cut` would take on the part in the session at `address`, to send `copy`
    /// after everything that the door has of `stream`. What an earlier move left there is
    /// discarded first when the door allows it, so that no reader gets it again.
    pub(super) async fn planned_hold(
        &self,
        stream: &str,
        address: &str,
        cut: &str,
        copy: &[u8],
        (format, lineage_id): (String, String),
    ) -> Result<Hold, ErrorBody> {
        let _stream = self.streams.lock(&self.part_stream(address)).await;
        // Another cut that took the part since then sends its copy to the same stream.
        let held = hold::read_hold(&self.root, address).map_err(unavailable)?;
        let discards = held.is_none_or(|hold| hold.cut_id == cut);
        let mut running = self.door_end(stream, discards).await?;
        let (from_offset, midstate) = (running.len(), running.state());
        running.update(copy);
        Ok(Hold {
            cut_id: cut.into(),
            from_offset,
            midstate,
            end_offset: running.len(),
            digest: running.digest(),
            format,
            lineage_id,
        })
    }

    /// The lock name of the stream of the part in the session at `address`.
    fn part_stream(&self, address: &str) -> PathBuf {
        self.root
            .join("session-store-moves/part-copies")
            .join(address)
    }

    /// The digest state at the end of what the door has of `stream`.
    async fn door_end(&self, stream: &str, discards: bool) -> Result<RunningDigest, ErrorBody> {
        let end = self
            .door
            .durable_offset(stream)
            .await
            .map_err(unavailable)?;
        if end == 0 {
            return Ok(RunningDigest::new());
        }
        let mut door = self.door.digest(stream, end).await.map_err(unavailable)?;
        if door.floor < end && discards {
            match self.door.discard(stream).await {
                Ok(_) => door = self.door.digest(stream, end).await.map_err(unavailable)?,
                Err(error) => tracing::info!(stream, %error,
                    "an earlier copy of a part stays in its session-door stream"),
            }
        }
        // Only the state at the floor is known, so what the door still holds is hashed again.
        let mut running = resumed(door.midstate.as_ref(), door.floor)?;
        while running.len() < end {
            let page = self
                .door
                .read_stream(stream, running.len())
                .await
                .map_err(unavailable)?;
            let wanted = usize::try_from(end - running.len()).unwrap_or(usize::MAX);
            let bytes = &page.bytes[..page.bytes.len().min(wanted)];
            if page.from_offset != running.len() || bytes.is_empty() {
                return Err(unavailable(
                    "the session door's stream changed while it was read back",
                ));
            }
            running.update(bytes);
        }
        if running.digest() != door.digest {
            return Err(unavailable(
                "the bytes the session door served differ from its own digest",
            ));
        }
        Ok(running)
    }

    /// Keeps the copy of the part of `plan` that `cut` sends, so that its bytes are the same after
    /// a restart. It goes with the cut's hold.
    pub(super) fn keep_part_copy(&self, cut: &str, plan: &PlannedSession) -> Result<(), ErrorBody> {
        use std::io::Write as _;
        let address = broca_core::session_addr(&plan.session);
        let path = hold::part_copy_path(&self.root, &address, cut);
        let parent = path.parent().expect("a copy is in a folder");
        broca_records::move_fence::durable_dir(&self.root, parent).map_err(unavailable)?;
        let mut file = broca_owner_only::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .map_err(unavailable)?;
        file.write_all(&plan.bytes)
            .and_then(|()| file.sync_all())
            .map_err(unavailable)?;
        broca_records::move_fence::sync_dir(parent).map_err(unavailable)
    }

    /// The plan to send the copy of the part `locator` that `cut` prepared, or its refusal when
    /// the copy isn't the one that was announced.
    pub(super) fn prepared_part(
        &self,
        locator: &str,
        session: &BindIdentity,
        cut: &str,
    ) -> Result<PlannedSession, ErrorBody> {
        let address = broca_core::session_addr(session);
        let hold = hold::read_hold(&self.root, &address)
            .map_err(unavailable)?
            .filter(|hold| hold.cut_id == cut)
            .ok_or_else(|| unavailable("the cut has no hold on the part"))?;
        let bytes =
            std::fs::read(hold::part_copy_path(&self.root, &address, cut)).map_err(stream_lost)?;
        let mut running = RunningDigest::resume(&hold.midstate, hold.from_offset)
            .ok_or_else(|| stream_lost("the hold's digest state"))?;
        running.update(&bytes);
        if running.digest() != hold.digest || running.len() != hold.end_offset {
            return Err(stream_lost("the copy of a part isn't the one prepared"));
        }
        Ok(PlannedSession {
            bytes,
            end_offset: hold.end_offset,
            digest: hold.digest.clone(),
            format: hold.format.clone(),
            lineage_id: hold.lineage_id.clone(),
            hold: Some(hold),
            ..store::named_only(RefKind::SealedPart, locator, session)
        })
    }

    /// Admits what the door doesn't have yet of the copy that `cut` prepared.
    pub(super) async fn admit_part(
        &self,
        cut: &str,
        plan: &PlannedSession,
    ) -> Result<(), ErrorBody> {
        let hold = plan
            .hold
            .as_ref()
            .ok_or_else(|| unavailable("the cut has no hold on the part"))?;
        let address = broca_core::session_addr(&plan.session);
        let _lock = self.streams.lock(&self.part_stream(&address)).await;
        let stream = plan.stream_ref();
        let verified = self
            .door
            .durable_offset(&stream)
            .await
            .map_err(unavailable)?;
        let changed = || {
            refusal(
                "unavailable",
                "door_prefix_changed: the session door's stream of a part isn't the one that the \
                 cut prepared",
                json!({"reason": "door_prefix_changed"}),
            )
        };
        if !(hold.from_offset..=hold.end_offset).contains(&verified) {
            return Err(changed());
        }
        let mut running =
            RunningDigest::resume(&hold.midstate, hold.from_offset).ok_or_else(changed)?;
        running.update(&plan.bytes[..(verified - hold.from_offset) as usize]);
        if verified > 0 {
            let door = self.door.digest(&stream, verified).await;
            if door.map_err(unavailable)?.digest != running.digest() {
                return Err(changed());
            }
        }
        let path = hold::part_copy_path(&self.root, &address, cut);
        self.door
            .admit_copy(&stream, &path, hold.from_offset, verified)
            .await
            .map_err(unavailable)
    }

    /// Discards the streams that no move needs any more, and answers how many still have to wait:
    /// the door keeps a stream while a cut that names it isn't released.
    async fn discard_used_streams(&self) -> usize {
        let waiting = match hold::used_part_streams(&self.root) {
            Ok(waiting) => waiting,
            Err(error) => {
                tracing::warn!(%error, "list the session-door streams of parts to discard");
                return 1;
            }
        };
        let mut left = 0;
        for locator in waiting {
            if let Err(error) = self.discard_used_stream(&locator).await {
                left += 1;
                tracing::debug!(part = locator, error = %error.message,
                    "the session-door stream of a part is discarded later");
            }
        }
        left
    }

    async fn discard_used_stream(&self, locator: &str) -> Result<(), ErrorBody> {
        // A name that is no locator is no note either.
        if let Ok(addr) = PartSession::addr_in(locator) {
            let _stream = self.streams.lock(&self.part_stream(&addr.0)).await;
            // A new move may be filling the stream again.
            let hold = hold::read_hold(&self.root, &addr.0).map_err(unavailable)?;
            if hold.is_some() {
                return Err(unavailable("a move sends the part"));
            }
            let stream = contract::stream_ref(contract::SEALED_PART_REF_KIND, locator);
            self.door.discard(&stream).await.map_err(unavailable)?;
        }
        hold::forget_used_stream(&self.root, locator).map_err(unavailable)
    }
}

/// Discards the streams of parts that a move is done with, in the background and across restarts.
#[derive(Default)]
pub(super) struct UsedStreams {
    running: AtomicBool,
    wake: tokio::sync::Notify,
}

impl UsedStreams {
    /// Looks for streams to discard, now and until none is left. The task ends with `driver`.
    pub(super) fn discard(self: &Arc<Self>, driver: &Arc<Driver>) {
        if hold::used_part_streams(&driver.root).is_ok_and(|waiting| waiting.is_empty()) {
            return;
        }
        if self.running.swap(true, Ordering::SeqCst) {
            self.wake.notify_one();
            return;
        }
        let (used, driver) = (Arc::clone(self), Arc::downgrade(driver));
        tokio::spawn(async move {
            let mut pause = FIRST_PAUSE;
            loop {
                let Some(driver) = driver.upgrade() else {
                    return;
                };
                if driver.discard_used_streams().await == 0 {
                    used.running.store(false, Ordering::SeqCst);
                    // One noted between the look and the line above started no task of its own.
                    let waits = hold::used_part_streams(&driver.root);
                    if waits.is_ok_and(|waiting| waiting.is_empty())
                        || used.running.swap(true, Ordering::SeqCst)
                    {
                        return;
                    }
                }
                drop(driver);
                tokio::select! {
                    () = tokio::time::sleep(pause) => pause = (pause * 2).min(LONGEST_PAUSE),
                    () = used.wake.notified() => pause = FIRST_PAUSE,
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest as _, Sha256};

    fn copy(payload: &[u8]) -> Vec<u8> {
        let mut copy = moves::STREAM.to_vec();
        copy.extend_from_slice(&(payload.len() as u64).to_le_bytes());
        copy.extend_from_slice(&Sha256::digest(payload));
        copy.extend_from_slice(payload);
        copy
    }

    fn newest(stream: &[u8], page: usize, budget: u64) -> Result<Vec<u8>, ErrorBody> {
        let mut newest = NewestCopy::new(stream.len() as u64, budget);
        let mut at = 0;
        for page in stream.chunks(page) {
            at += page.len() as u64;
            newest.page(page, at)?;
        }
        newest.finish()
    }

    /// Whatever an earlier move left in front, and wherever the pages end.
    #[test]
    fn the_copy_that_ends_with_the_stream_is_the_one_taken() {
        let old = copy(&vec![b'b'; 500]);
        let new = copy(b"the newest copy, which broca-store-export/1\ncan be named in");
        for before in [
            &[][..],
            &old,
            &old[..30],
            &old[..300],
            &[&old[..], &old[..90]].concat(),
        ] {
            let stream = [before, &new].concat();
            for page in [1, 7, 60, 61, 62, 100, 4096] {
                assert_eq!(newest(&stream, page, 1 << 20).unwrap(), new);
            }
        }
    }

    #[test]
    fn a_stream_without_a_whole_copy_at_its_end_is_refused() {
        let new = copy(b"a copy");
        for stream in [
            &new[..new.len() - 1],
            &[&new[..], b"more"].concat(),
            b"nothing",
        ] {
            assert_eq!(
                newest(stream, 16, 1 << 20).unwrap_err().code.as_str(),
                "unavailable"
            );
        }
        let later = b"broca-store-export/2\nin a form nobody here knows, whatever it says there";
        let refusal = newest(later, 16, 1 << 20).unwrap_err();
        assert_eq!(refusal.code.as_str(), "incompatible_version");
        let refusal = newest(&new, 16, 5).unwrap_err();
        assert_eq!(
            refusal.detail.unwrap()["reason"],
            "move_import_budget_exceeded"
        );
    }
}
