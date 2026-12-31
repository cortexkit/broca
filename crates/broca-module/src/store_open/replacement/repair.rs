use broca_session_store::backend::{LocalBackend, SessionAddr, SessionBackend};
use broca_session_store::codec::Id128;
use broca_session_store::directory::DirectoryError;
use broca_session_store::fold::operations::{HarnessFreeze, Operations};
use broca_session_store::head::{self, Head};
use broca_session_store::idindex::IndexError;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::log::LogError;
use broca_session_store::record::HarnessHeldResult;
use broca_session_store::session::restore::{
    restore_for_replacement, ReplacementEvidence, RestoreError, Restored, RECORDED_FORMATS,
};
use broca_session_store::session::{Session, SessionError};

use super::{
    check_features, classify_head_error, HistoryPosition, Outcome, PrepareError, RepairCut,
    RepairReport,
};

struct Original {
    head: Head,
    position: HistoryPosition,
    state: PreservedState,
}

struct PreservedState {
    retention: Option<serde_json::Value>,
    released_at_ms: Option<u64>,
    freeze: Option<Box<HarnessFreeze>>,
    answers: Vec<HarnessHeldResult>,
}

impl PreservedState {
    fn capture(ops: &Operations) -> Self {
        Self {
            retention: ops.retention_policy.clone(),
            released_at_ms: ops.released_at_ms,
            freeze: ops.harness_freeze.clone(),
            answers: held_answers(ops).cloned().collect(),
        }
    }

    fn check(&self, ops: &Operations) -> Result<(), PrepareError> {
        if self.retention != ops.retention_policy
            || self.released_at_ms != ops.released_at_ms
            || self.freeze != ops.harness_freeze
            || self
                .answers
                .iter()
                .any(|answer| !held_answers(ops).any(|saved| saved == answer))
        {
            return Err(PrepareError::UnrestorableChat);
        }
        Ok(())
    }
}

fn held_answers(ops: &Operations) -> impl Iterator<Item = &HarnessHeldResult> {
    ops.run
        .as_ref()
        .and_then(|run| run.open_batch.as_ref())
        .into_iter()
        .flat_map(|batch| (0..batch.calls.len()).filter_map(|i| batch.saved_held_result(i)))
}

pub(super) async fn check_local(
    backend: &LocalBackend,
    addr: &SessionAddr,
    checked: &Head,
    deployment: &DeploymentKey,
    at_ms: u64,
) -> Result<Outcome, PrepareError> {
    // Without a view of the current log, even a complete older version can't prove that
    // the chat was never released. A rollback could also hide an unfinished import.
    let view = Session::view(backend, addr.clone(), &checked.triple, deployment)
        .await
        .map_err(classify_session_error)?;
    let ops = &view.operations;
    if ops.released_at_ms.is_some() || has_unfinished_seed(view.head(), ops) {
        return Err(PrepareError::UnrestorableChat);
    }

    // Keep only the original facts needed to check the history a repair leaves behind.
    let log = open_log_id(view.head())?;
    let original = Original {
        head: view.head().clone(),
        position: HistoryPosition {
            log,
            last_ordinal: view.conversation.placed,
            history_version: view.head().history_version,
            open_log_len: backend.log_end(addr, &log).await?,
        },
        state: PreservedState::capture(ops),
    };
    drop(view);

    let (outcome, evidence) = restore_for_replacement(backend, addr, deployment, at_ms)
        .await
        .map_err(classify_restore_error)?;
    check_restored(backend, addr, deployment, original, outcome, evidence).await
}

pub(super) fn has_unfinished_seed(head: &Head, ops: &Operations) -> bool {
    head.start.is_some()
        && ops
            .run
            .as_ref()
            .is_some_and(|run| run.seeded && run.finished.is_none())
}

async fn check_restored(
    backend: &LocalBackend,
    addr: &SessionAddr,
    deployment: &DeploymentKey,
    original: Original,
    outcome: Restored,
    evidence: Option<ReplacementEvidence>,
) -> Result<Outcome, PrepareError> {
    let (from, to, written, cut) = match outcome {
        Restored::Kept { .. } => return Ok(Outcome::Kept { repair: None }),
        Restored::Repaired {
            from,
            to,
            written,
            cut,
        } => (from, to, written, cut),
        Restored::Unrecoverable { .. } | Restored::Refused { .. } => {
            return Err(PrepareError::UnrestorableChat);
        }
    };

    let (bytes, version) = backend
        .read_stored_head(addr)?
        .ok_or(PrepareError::UnrestorableChat)?;
    let (head, _) = head::open(&bytes, deployment).map_err(classify_head_error)?;
    // The selected head may be older than any head checked during inventory.
    check_features(&head)?;

    let evidence = evidence.ok_or(PrepareError::UnrestorableChat)?;
    let replaces_history = to < from || cut.is_some();
    if to > from
        || version != written.unwrap_or(from)
        || written.is_some_and(|version| version <= from)
        || (replaces_history && written.is_none())
    {
        return Err(PrepareError::UnrestorableChat);
    }
    check_surviving_head(
        &original.head,
        &head,
        evidence.head,
        written.is_some(),
        replaces_history,
    )?;

    let log = open_log_id(&head)?;
    let open_log_len = backend.log_end(addr, &log).await?;
    let cut = cut.map(|cut| RepairCut {
        log: cut.log,
        record: cut.record,
        first_cut: cut.first_cut,
        at: cut.at,
        was: cut.was,
    });
    if open_log_len != cut.map_or(evidence.open_log_len, |cut| cut.at)
        || cut.is_some_and(|cut| cut.log != log || cut.was != evidence.open_log_len)
    {
        return Err(PrepareError::UnrestorableChat);
    }

    let view = Session::view(backend, addr.clone(), &original.head.triple, deployment)
        .await
        .map_err(classify_session_error)?;
    original.state.check(&view.operations)?;
    let report = RepairReport {
        from,
        to,
        written,
        cut,
        before: original.position,
        after: HistoryPosition {
            history_version: head.history_version,
            last_ordinal: view.conversation.placed,
            log,
            open_log_len,
        },
    };
    Ok(if replaces_history {
        Outcome::Repaired(report)
    } else {
        Outcome::Kept {
            repair: Some(report),
        }
    })
}

fn open_log_id(head: &Head) -> Result<Id128, PrepareError> {
    head.open_log
        .as_ref()
        .map(|open| open.change)
        .ok_or(PrepareError::UnrestorableChat)
}

fn check_surviving_head(
    original: &Head,
    reopened: &Head,
    mut selected: Head,
    published: bool,
    replaces_history: bool,
) -> Result<(), PrepareError> {
    if original.session_id != reopened.session_id
        || original.triple != reopened.triple
        || original.residence != reopened.residence
        || original.earlier != reopened.earlier
    {
        return Err(PrepareError::UnrestorableChat);
    }
    if replaces_history {
        let served_incarnation = reopened.served_incarnation();
        if reopened.incarnation == original.incarnation
            || reopened.incarnation == selected.incarnation
            || served_incarnation == original.served_incarnation()
            || served_incarnation == selected.served_incarnation()
            || reopened.history_version <= original.history_version
            || reopened.next_seq < original.next_seq.max(selected.next_seq)
        {
            return Err(PrepareError::UnrestorableChat);
        }
        selected.incarnation = reopened.incarnation;
        selected.history_identity = None;
        selected.history_version = reopened.history_version;
        selected.next_seq = reopened.next_seq;
    }
    // Start with the entire selected head so even fields unrelated to the history must match.
    // Only the formats that a repair adds from the kept records may differ.
    if published {
        for name in RECORDED_FORMATS {
            if reopened.names(name) && !selected.names(name) {
                selected.features.push(name.to_owned());
            }
        }
        selected.features.sort_unstable();
    }
    if reopened != &selected {
        return Err(PrepareError::UnrestorableChat);
    }
    Ok(())
}

pub(super) fn classify_session_error(error: SessionError) -> PrepareError {
    match error {
        SessionError::Backend(error)
        | SessionError::Directory(DirectoryError::Backend(error))
        | SessionError::Index(IndexError::Backend(error)) => error.into(),
        SessionError::Log(LogError::Io(error)) => error.into(),
        SessionError::Head(error) => classify_head_error(error),
        _ => PrepareError::UnrestorableChat,
    }
}

fn classify_restore_error(error: RestoreError) -> PrepareError {
    match error {
        RestoreError::Backend(error) => error.into(),
        RestoreError::KeyUnavailable => PrepareError::MissingKey,
        RestoreError::UnsupportedFormat => PrepareError::UnsupportedFormat,
        RestoreError::StillLacking(_) => PrepareError::UnrestorableChat,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store_open::{
        replacement::tests::{bind, plain, Rig},
        triple,
    };
    use broca_records::floor::REPLACED_HISTORY_FEATURE;
    use broca_session_store::backend::BackendError;
    use std::io;

    #[tokio::test]
    async fn surviving_head_only_allows_the_fields_written_by_repair() {
        let rig = Rig::new();
        let key = DeploymentKey::new(1, &[7; 32]);
        let addr = rig.create(&bind(&rig, "compare-heads"), &key).await;
        let (bytes, _) = LocalBackend::new(&rig.class)
            .read_stored_head(&addr)
            .unwrap()
            .unwrap();
        let (original, _) = head::open(&bytes, &key).unwrap();
        let compare = |head: &Head, published, replaces_history| {
            check_surviving_head(
                &original,
                head,
                original.clone(),
                published,
                replaces_history,
            )
        };
        let refused = Err(PrepareError::UnrestorableChat);
        assert_eq!(compare(&original, false, false), Ok(()));

        let mut republished = original.clone();
        for name in RECORDED_FORMATS {
            republished.features.push(name.into());
            republished.features.sort_unstable();
            assert_eq!(compare(&republished, false, false), refused);
            assert_eq!(compare(&republished, true, false), Ok(()));
        }
        let mut changed_key = republished.clone();
        changed_key.keys[0].deployment += 1;
        assert_eq!(compare(&changed_key, true, false), refused);
        let mut changed_seq = republished.clone();
        changed_seq.next_seq += 1;
        assert_eq!(compare(&changed_seq, true, false), refused);

        let mut replaced = changed_seq;
        replaced.incarnation.0[0] ^= 1;
        replaced.history_version += 1;
        assert_eq!(compare(&replaced, true, true), Ok(()));
        assert_eq!(compare(&republished, true, true), refused);
        let mut changed_key = replaced.clone();
        changed_key.keys[0].deployment += 1;
        assert_eq!(compare(&changed_key, true, true), refused);
        let mut changed_feature = replaced.clone();
        changed_feature
            .features
            .push(broca_records::floor::HARNESS_FREEZE_FEATURE.into());
        assert_eq!(compare(&changed_feature, true, true), refused);

        let mut selected = original.clone();
        selected.next_seq = replaced.next_seq + 1;
        assert_eq!(
            check_surviving_head(&original, &replaced, selected, true, true),
            refused
        );
        let mut invalid = replaced.clone();
        invalid.incarnation = original.incarnation;
        assert_eq!(compare(&invalid, true, true), refused);
        invalid = replaced.clone();
        invalid.history_version = original.history_version;
        assert_eq!(compare(&invalid, true, true), refused);
        invalid = replaced;
        invalid.next_seq = original.next_seq - 1;
        assert_eq!(compare(&invalid, true, true), refused);

        let mut original = original;
        original.incarnation = Id128([1; 16]);
        original.history_identity = Some(Id128([2; 16]));
        original.features.push(REPLACED_HISTORY_FEATURE.into());
        original.features.sort_unstable();
        let mut selected = original.clone();
        selected.incarnation = Id128([3; 16]);
        selected.history_identity = Some(Id128([4; 16]));
        let mut replaced = selected.clone();
        replaced.incarnation = Id128([5; 16]);
        replaced.history_version += 1;
        replaced.history_identity = None;

        let compare_replaced =
            |head: &Head| check_surviving_head(&original, head, selected.clone(), true, true);
        assert_eq!(compare_replaced(&replaced), Ok(()));
        for marker in [
            original.history_identity,
            selected.history_identity,
            Some(Id128([6; 16])),
        ] {
            let mut retained = replaced.clone();
            retained.history_identity = marker;
            assert_eq!(compare_replaced(&retained), refused);
        }
        for incarnation in [
            original.incarnation,
            selected.incarnation,
            original.served_incarnation(),
            selected.served_incarnation(),
        ] {
            let mut reused = replaced.clone();
            reused.incarnation = incarnation;
            assert_eq!(
                compare_replaced(&reused),
                refused,
                "reused incarnation {incarnation:?}"
            );
        }

        let compare_kept =
            |head: &Head| check_surviving_head(&original, head, original.clone(), true, false);
        assert_eq!(compare_kept(&original), Ok(()));
        for marker in [None, selected.history_identity] {
            let mut changed = original.clone();
            changed.history_identity = marker;
            assert_eq!(compare_kept(&changed), refused);
        }
    }

    #[test]
    fn changing_release_evidence_refuses_even_when_everything_else_matches() {
        let mut ops = Operations::default();
        let original = PreservedState::capture(&ops);
        assert_eq!(original.check(&ops), Ok(()));
        ops.released_at_ms = Some(6);
        assert_eq!(original.check(&ops), Err(PrepareError::UnrestorableChat));
        let original = PreservedState::capture(&ops);
        ops.released_at_ms = None;
        assert_eq!(original.check(&ops), Err(PrepareError::UnrestorableChat));
    }

    #[tokio::test]
    async fn rollback_must_keep_the_original_identity_even_if_it_matches_the_selection() {
        let rig = Rig::new();
        let key = plain();
        let addr = rig.create(&bind(&rig, "compare-identity"), &key).await;
        let (bytes, _) = LocalBackend::new(&rig.class)
            .read_stored_head(&addr)
            .unwrap()
            .unwrap();
        let (original, _) = head::open(&bytes, &key).unwrap();
        let changes: [fn(&mut Head); 4] = [
            |h| h.session_id.0[0] ^= 1,
            |h| h.triple.session.push_str("-other"),
            |h| h.residence = head::Residence::Moving("another-cut".into()),
            |h| h.earlier = Some(head::EarlierParts { parts: vec![] }),
        ];
        for change in changes {
            let mut selected = original.clone();
            change(&mut selected);
            let mut reopened = selected.clone();
            reopened.incarnation.0[0] ^= 1;
            reopened.history_version += 1;
            assert_eq!(
                check_surviving_head(&original, &reopened, selected, true, true),
                Err(PrepareError::UnrestorableChat),
            );
        }
    }

    #[tokio::test]
    async fn restored_requires_matching_physical_length_and_evidence_and_keeps_errors_private() {
        let rig = Rig::new();
        let key = plain();
        let bind = bind(&rig, "compare-length");
        let addr = rig.create(&bind, &key).await;
        let backend = LocalBackend::for_state_root(&rig.class, &rig.root);
        let view = Session::view(&backend, addr.clone(), &triple(&bind), &key)
            .await
            .unwrap();
        let (log, _) = view.open_log();
        let len = backend.log_end(&addr, &log).await.unwrap();
        let version = backend.read_stored_head(&addr).unwrap().unwrap().1;
        let original = || Original {
            head: view.head().clone(),
            position: HistoryPosition {
                history_version: view.head().history_version,
                last_ordinal: view.conversation.placed,
                log,
                open_log_len: len,
            },
            state: PreservedState::capture(&view.operations),
        };
        let repaired = Restored::Repaired {
            from: version,
            to: version,
            written: None,
            cut: None,
        };
        let mismatched = ReplacementEvidence {
            head: view.head().clone(),
            open_log_len: len + 1,
        };
        for (outcome, evidence) in [
            (repaired.clone(), None),
            (repaired, Some(mismatched)),
            (
                Restored::Refused {
                    reason: "its open log cut back to 512 bytes doesn't load: Permission denied opening /private-copy".into(),
                },
                None,
            ),
            (Restored::Unrecoverable { lacking: vec![] }, None),
        ] {
            let error = check_restored(&backend, &addr, &key, original(), outcome, evidence)
                .await
                .unwrap_err();
            assert_eq!(error, PrepareError::UnrestorableChat);
            assert!(!format!("{error:?} {error}").contains("private-copy"));
        }
        assert_eq!(
            check_restored(
                &backend,
                &addr,
                &key,
                original(),
                Restored::Kept { version },
                None
            )
            .await,
            Ok(Outcome::Kept { repair: None }),
        );
    }

    #[test]
    fn only_typed_restore_key_and_io_errors_keep_their_own_categories() {
        for (error, expected) in [
            (RestoreError::KeyUnavailable, PrepareError::MissingKey),
            (
                RestoreError::Backend(io::Error::from(io::ErrorKind::PermissionDenied).into()),
                PrepareError::Io(io::ErrorKind::PermissionDenied),
            ),
            (
                RestoreError::Backend(BackendError::Corrupt("required setup part is unavailable")),
                PrepareError::UnrestorableChat,
            ),
            (
                RestoreError::StillLacking("Permission denied".into()),
                PrepareError::UnrestorableChat,
            ),
        ] {
            assert_eq!(classify_restore_error(error), expected);
        }
    }
}
