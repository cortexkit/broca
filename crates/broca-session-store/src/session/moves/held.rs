//! What a store holds already of a session that arrives as a part of a chat.
//!
//! A chat can come back to a computer on which one of its parts lived before: the session moved
//! away from here, went on elsewhere, and was left there. The copy that stayed behind is replaced
//! only by one that holds everything it holds.

use super::*;
use crate::{
    prune::{prune_record, session_key},
    record::{Record, Stream},
    session::{restore::RestoreError, Session, SessionError, SessionView},
};
use broca_records::move_fence::left::{Left, LeftSession};

/// What a stored record is, for comparing two copies of a session: its bytes as a compaction cut
/// leaves them. A cut on either computer takes the provider's signatures out of old replies and
/// leaves a keyed digest of each (see [`crate::prune`]), so two copies of one reply compare equal
/// whether both, one or neither of them went through a cut. Two replies whose text or signature
/// differs stay different.
pub(super) fn content(record: &Record, prune_key: &[u8; 32]) -> [u8; 32] {
    let body = if matches!(record, Record::Assistant(_) | Record::Input(_)) {
        let mut cut = record.clone();
        prune_record(&mut cut, prune_key);
        cut.encode_body()
    } else {
        record.encode_body()
    };
    let mut hash = Sha256::new();
    hash.update(record.kind().to_le_bytes());
    hash.update(body);
    hash.finalize().into()
}

impl LeftMark {
    /// What an export carries of `mark`. The session's names travel in the export's header.
    pub fn of(mark: &Left) -> Result<Self, Error> {
        Ok(Self {
            move_id: mark.move_id.clone(),
            request_key: mark.request_key.clone(),
            left_at_ms: mark.left_at_ms,
            incarnation: files::parse_id(&mark.incarnation)?,
            own_part: mark.own_part,
        })
    }

    /// The mark to write beside the arriving head. The stream need not repeat the head's history
    /// identity in the leave metadata.
    pub fn mark(&self, head: &head::Head) -> Left {
        let triple = &head.triple;
        Left::new(
            LeftSession {
                project_root: triple.project_root.clone(),
                harness: triple.harness.clone(),
                session: triple.session.clone(),
            },
            &self.move_id,
            &self.request_key,
            self.left_at_ms,
            hex(&self.incarnation.0),
            self.own_part,
        )
        .with_history(head.history_identity.map(|id| hex(&id.0)).as_deref())
    }
}

impl<B: SessionBackend> Session<B> {
    /// [`Session::view`], also of a session that moved to another computer or into an archive,
    /// whose copy here is still whole. It reads as the session it was before it went. Only for
    /// deciding whether that copy may be deleted, and deleting it: nothing else may be answered
    /// from it.
    pub async fn view_also_moved(
        backend: B,
        addr: SessionAddr,
        triple: &SessionTriple,
        deployment: &DeploymentKey,
    ) -> Result<SessionView<B>, SessionError> {
        let (stored, version) = backend
            .read_head(&addr)
            .await?
            .ok_or(SessionError::Missing)?;
        let (mut head, key) = head::open(&stored, deployment).map_err(SessionError::Head)?;
        if !matches!(head.residence, Residence::Moved(_) | Residence::Archived(_)) {
            return Self::view(backend, addr, triple, deployment).await;
        }
        if &head.triple != triple {
            return Err(SessionError::TripleMismatch);
        }
        head.residence = Residence::Local(());
        let read = Self::read_under(backend, addr, (head, key, version), None, false);
        Self::loaded_view(read.await?)
    }
}

impl Export {
    /// This export as one of a session that was left with `mark`: the same files, and a header
    /// that says so.
    pub fn left(
        mut self,
        mark: &Left,
        addr: &SessionAddr,
        deployment: &DeploymentKey,
    ) -> Result<Self, Error> {
        self.header.left = Some(LeftMark::of(mark)?);
        self.check(addr, deployment)?;
        Ok(self)
    }

    /// The session that `store` holds at `addr`, whether it is still here or has moved away and
    /// left its copy behind. `None` when there is no head.
    pub async fn held(
        store: &LocalBackend,
        addr: &SessionAddr,
        class: &str,
        deployment: &DeploymentKey,
    ) -> Result<Option<Self>, Error> {
        if store.restore_key_absent(addr).map_err(BackendError::from)? {
            return Err(Error::SetupKeyUnavailable);
        }
        let Some((stored, version)) = store.read_stored_head(addr)? else {
            return Ok(None);
        };
        let opened = head::open_with_deployment_id(&stored, deployment);
        let (mut head, key, deployment_key) = opened.map_err(|error| match error {
            head::HeadError::NotLoaded | head::HeadError::NoKey => Error::SetupKeyUnavailable,
            error => invalid(error),
        })?;
        match head.residence {
            Residence::Local(()) | Residence::Moved(_) | Residence::Archived(_) => {}
            Residence::Creating(_) | Residence::Recovering(_) | Residence::Moving(_) => {
                return Err(Error::Unsettled)
            }
        }
        // The copy is read as the session it was before it left.
        head.residence = Residence::Local(());
        let bytes = head::seal(&head, &key);
        let read =
            super::super::restore::reachable(store, addr, deployment, &bytes, version, None).await;
        let (mut files, finding) = read.map_err(|error| match error {
            RestoreError::Backend(error) => Error::Backend(error),
            error => restore_failure(error),
        })?;
        if let Some(finding) = finding {
            return Err(invalid(finding));
        }
        let mut stored = version.to_le_bytes().to_vec();
        stored.extend_from_slice(&bytes);
        files.insert(format!("heads/{}/head", addr.0), stored.clone());
        files.insert(format!("heads/{}/v/{version}", addr.0), stored);
        let held = Self {
            header: Header {
                cipher: head.cipher(),
                triple: head.triple,
                class: class.into(),
                deployment_key,
                left: None,
            },
            checks: BTreeMap::new(),
            files,
        };
        held.check(addr, deployment)?;
        Ok(Some(held))
    }

    /// Whether this session is `held` itself or a later state of it: every record of `held` is
    /// here, unchanged, except messages that a later undo took back and the signatures and encrypted
    /// data that a cut takes out of old replies. Which files hold the records doesn't matter, since
    /// sealing moves them from one to another.
    pub async fn continues(
        &self,
        held: &Self,
        addr: &SessionAddr,
        deployment: &DeploymentKey,
    ) -> Result<bool, Error> {
        let (ours, key, _) = self.open_head(addr, deployment)?;
        let (theirs, _) = held.head(addr, deployment)?;
        if ours.triple != theirs.triple
            || ours.session_id != theirs.session_id
            || ours.incarnation != theirs.incarnation
        {
            return Ok(false);
        }
        // Both copies are the same session, so they have the same data key.
        let prune_key = session_key(&key);
        let mut wanted = BTreeMap::new();
        held.visit(addr, deployment, |seq, record| {
            wanted.insert(seq, (content(record, &prune_key), record.stream(), false));
        })
        .await?;
        let (mut changed, mut undone) = (false, Vec::new());
        self.visit(addr, deployment, |seq, record| {
            if let Some((expected, _, found)) = wanted.get_mut(&seq) {
                *found = true;
                changed |= content(record, &prune_key) != *expected;
            } else if let Record::TranscriptReverted(revert) = record {
                undone.push(revert.from_seq..=revert.through_seq);
            }
        })
        .await?;
        let kept = wanted.iter().all(|(seq, (_, stream, found))| {
            *found
                || *stream == Stream::Transcript && undone.iter().any(|range| range.contains(seq))
        });
        Ok(kept && !changed)
    }

    async fn visit(
        &self,
        addr: &SessionAddr,
        deployment: &DeploymentKey,
        visit: impl FnMut(u64, &Record),
    ) -> Result<(), Error> {
        let memory = self.memory(addr, deployment).await?;
        let session = Session::view(&memory, addr.clone(), &self.header.triple, deployment)
            .await
            .map_err(invalid)?;
        session.visit_records(visit).await.map_err(invalid)
    }
}

#[cfg(test)]
mod tests {
    use broca_protocol::content::{ContentBlock, Message, Role};

    use super::*;
    use crate::record::{Input, Placement};

    fn said(text: &str, signature: &str) -> Record {
        let reasoning = ContentBlock::Reasoning {
            text: text.into(),
            signature: Some(signature.into()),
        };
        Record::Input(Input {
            run_id: "run".into(),
            placement: Placement::Imported,
            message: std::sync::Arc::new(Message::new(Role::Assistant, vec![reasoning])),
            written_at_ms: None,
            submission_id: None,
            notice: None,
            tags_v1: None,
            receipt_seq: None,
            pruned: Vec::new(),
            media: Vec::new(),
        })
    }

    /// It doesn't matter which of the two copies went through a cut. Any other difference counts,
    /// also in a signature that only one of them still has.
    #[test]
    fn a_cut_is_the_only_difference_two_copies_of_a_message_may_have() {
        let key = [3; 32];
        let content = |record: &Record| content(record, &key);
        let cut = |mut record: Record| {
            prune_record(&mut record, &key);
            record
        };
        let whole = said("thought", "signature");
        let pruned = cut(whole.clone());
        assert_ne!(whole, pruned);
        assert_eq!(content(&whole), content(&pruned));
        for other in [said("thought", "another"), said("other", "signature")] {
            assert_ne!(content(&whole), content(&other));
            assert_ne!(content(&pruned), content(&other));
            assert_ne!(content(&whole), content(&cut(other)));
        }
    }
}
