use std::collections::{BTreeMap, BTreeSet};

use super::{held::content, invalid, DeploymentKey, Error, Export, Head, SessionAddr, Sha256};
use crate::{
    backend::MemoryBackend,
    codec::{Id128, Message as _},
    fold::conversation::Conversation,
    prune::session_key,
    record::{EntryFacts, Record, Stream, TranscriptReverted},
    session::{stored::starting_conversation, Session, SessionView},
};
use sha2::Digest as _;

mod queue;
#[cfg(test)]
mod tests;

type Digest = [u8; 32];

impl Export {
    /// Checks whether this export holds the restored export's current-branch transcript and
    /// preserves its settled input. The caller supplies complete exports of the same session
    /// address, including a pinned export of the restored copy. An unreadable export is an
    /// error, not a difference. A chat with a missing or partial placement of a restored
    /// steer or delivery is refused even when both copies share that history.
    /// An uncertain outcome recorded for a restored submission only counts as shared history:
    /// the incoming copy must carry the same send, order and end record.
    /// An incoming send with no recorded outcome only qualifies if the incoming header's
    /// `left` mark identifies the export as a part that cannot run again.
    ///
    /// This does not prove that the restored export is the current published local head, that
    /// no work happened after Restore, or what the earlier parts actually contain. It checks
    /// neither ownership and permissions nor safe activation. It compares the stored incarnation,
    /// not the identity served to readers ([`Head::history_identity`]). The caller must vouch
    /// for the header's storage `class` and the origin of its `left` mark, which says that the
    /// chat went on in another session. The session's own files authenticate neither value.
    /// Optional fields a newer build wrote that this build may skip are not compared. Unknown
    /// record kinds and must-understand fields are errors.
    pub async fn preserves_restored_history(
        &self,
        restored: &Self,
        addr: &SessionAddr,
        deployment: &DeploymentKey,
    ) -> Result<bool, Error> {
        let theirs = restored.checked_history(addr, deployment).await?;
        let restored_key = session_key(&theirs.key);

        let mut history = Transcript::default();
        let mut queue = queue::Queue::default();
        let mut fold = Ordinals::new(theirs.head());
        let mut bad_fold = false;
        visit_with_copies(&theirs, |seq, record, copied| {
            if record.stream() == Stream::Transcript {
                if !copied {
                    bad_fold |= !fold.apply(record);
                    history.keep(record, &restored_key, fold.placed());
                }
            } else {
                if let (false, Record::TranscriptReverted(revert)) = (copied, record) {
                    history
                        .reverts
                        .insert(revert_key(revert, record, &restored_key));
                }
                queue.accept_restored(seq, record, &restored_key, copied);
            }
        })
        .await?;
        let last = fold.placed();
        drop(fold);
        let placed = queue.settled()
            && queue
                .prove_placements(&theirs, &restored_key, &history.entries)
                .await?;
        let restored_head = theirs.head().clone();
        drop(theirs);

        let ours = self.checked_history(addr, deployment).await?;
        let incoming_key = session_key(&ours.key);
        let mut incoming = Ordinals::new(ours.head());
        let mut index = 0;
        let mut incoming_queue = queue.incoming();
        let mut equal = same_history_domain(ours.head(), &restored_head)
            && self.header.class == restored.header.class;
        visit_with_copies(&ours, |seq, record, copied| {
            if record.stream() == Stream::Transcript {
                if !copied {
                    bad_fold |= !incoming.apply(record);
                    equal &= if let Some(expected) = history.prefix.get(index) {
                        *expected == (content(record, &incoming_key), incoming.placed())
                    } else {
                        history.allows_extension(record, &incoming_key, last)
                    };
                    index += 1;
                }
            } else {
                if let (false, Record::TranscriptReverted(revert)) = (copied, record) {
                    equal &= revert.ordinal > last
                        || history
                            .reverts
                            .contains(&revert_key(revert, record, &incoming_key));
                }
                incoming_queue.accept_incoming(seq, record, &incoming_key, copied);
            }
        })
        .await?;
        if bad_fold {
            return Err(invalid("export transcript does not fold"));
        }
        Ok(equal
            && index >= history.prefix.len()
            && placed
            && incoming_queue
                .prove_incoming(
                    &queue,
                    self.header.left.as_ref().is_some_and(|mark| mark.own_part),
                    &ours,
                    &incoming_key,
                )
                .await?)
    }

    async fn checked_history(
        &self,
        addr: &SessionAddr,
        deployment: &DeploymentKey,
    ) -> Result<SessionView<MemoryBackend>, Error> {
        // Validation checks the complete reachable graph. Opening the memory backend checks
        // the header again and gives the visitors the same view as an ordinary session reader.
        self.validate(addr, deployment).await?;
        let memory = self.memory(addr, deployment).await?;
        let view = Session::view(memory, addr.clone(), &self.header.triple, deployment)
            .await
            .map_err(invalid)?;
        view.visit_intact_ledger(|_| {}).await.map_err(invalid)?;
        Ok(view)
    }
}

fn same_history_domain(ours: &Head, theirs: &Head) -> bool {
    ours.triple == theirs.triple
        && ours.session_id == theirs.session_id
        && ours.incarnation == theirs.incarnation
        && ours.start == theirs.start
        && ours.earlier == theirs.earlier
}

async fn visit_once(
    view: &SessionView<MemoryBackend>,
    mut visit: impl FnMut(u64, &Record),
) -> Result<(), Error> {
    visit_with_copies(view, |seq, record, copied| {
        if !copied {
            visit(seq, record);
        }
    })
    .await
}

async fn visit_with_copies(
    view: &SessionView<MemoryBackend>,
    mut visit: impl FnMut(u64, &Record, bool),
) -> Result<(), Error> {
    let (mut transcript, mut ledger) = (0, 0);
    view.visit_records(|seq, record| {
        // Each stream is ordered on its own. A seal can leave a copy in the open log of
        // an already visited sealed record; it is not a second use of its submission ID.
        let last = match record.stream() {
            Stream::Transcript => &mut transcript,
            Stream::Ledger => &mut ledger,
        };
        visit(seq, record, seq <= *last);
        *last = (*last).max(seq);
    })
    .await
    .map_err(invalid)
}

fn revert_key(revert: &TranscriptReverted, record: &Record, key: &Digest) -> (Id128, Digest) {
    (revert.change, content(record, key))
}

struct Ordinals(Conversation);

impl Ordinals {
    fn new(head: &Head) -> Self {
        Self(starting_conversation(head))
    }

    fn placed(&self) -> u64 {
        self.0.placed
    }

    fn apply(&mut self, record: &Record) -> bool {
        let ok = self.0.apply(record).is_ok();
        self.0.discard_placed();
        // Only the count and an unfinished tool turn are needed. Do not retain notes or
        // other transcript bodies carried in the window for rendering.
        self.0.persistent_notes.clear();
        self.0.marker = None;
        self.0.latest_deadline = None;
        self.0.render_config = None;
        ok
    }
}

#[derive(Default)]
struct Transcript {
    prefix: Vec<(Digest, u64)>,
    entries: BTreeMap<u64, EntryEvidence>,
    turns: BTreeMap<u64, Digest>,
    reverts: BTreeSet<(Id128, Digest)>,
}

impl Transcript {
    fn keep(&mut self, record: &Record, key: &Digest, ordinal: u64) {
        let digest = content(record, key);
        self.prefix.push((digest, ordinal));
        match record {
            Record::EntryFacts(facts) => {
                self.entries
                    .insert(facts.ordinal, EntryEvidence::new(facts));
            }
            Record::TurnFacts(facts) => {
                self.turns.insert(facts.ordinal, digest);
            }
            _ => {}
        }
    }

    fn allows_extension(&mut self, record: &Record, key: &Digest, last: u64) -> bool {
        match record {
            Record::EntryFacts(facts) if facts.ordinal <= last => self
                .entries
                .get_mut(&facts.ordinal)
                .is_some_and(|previous| {
                    if facts.notices.len() < previous.notices
                        || notices_digest(facts, previous.notices) != previous.notice_digest
                    {
                        return false;
                    }
                    let next = EntryEvidence::new(facts);
                    if next.body != previous.body {
                        return false;
                    }
                    *previous = next;
                    true
                }),
            Record::TurnFacts(facts) if facts.ordinal <= last => {
                self.turns.get(&facts.ordinal) == Some(&content(record, key))
            }
            _ => true,
        }
    }
}

struct EntryEvidence {
    body: Digest,
    mid: Digest,
    notices: usize,
    notice_digest: Digest,
}

impl EntryEvidence {
    fn new(facts: &EntryFacts) -> Self {
        let mut body = facts.clone();
        body.notices.clear();
        Self {
            body: digest(body.encode()),
            mid: digest(&facts.mid),
            notices: facts.notices.len(),
            notice_digest: notices_digest(facts, facts.notices.len()),
        }
    }
}

fn notices_digest(facts: &EntryFacts, count: usize) -> Digest {
    let mut hash = Sha256::new();
    for notice in &facts.notices[..count] {
        hash.update(digest(notice.encode()));
    }
    hash.finalize().into()
}

fn digest(bytes: impl AsRef<[u8]>) -> Digest {
    Sha256::digest(bytes).into()
}
