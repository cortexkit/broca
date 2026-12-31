//! Store-level behaviour of `RestoreBoundary`: floors, refusals, round-trips and reopen.

use std::path::PathBuf;

use futures::executor::block_on;

use super::{addr, deployment, state, triple};
use crate::backend::{LocalBackend, MemoryBackend, SessionBackend};
use crate::codec::{Digest, Message as _};
use crate::fold::operations::Operations;
use crate::keys::Cipher;
use crate::record::{
    Attempt, Billed, ModelStepUsage, QueuedSend, Record, RestoreBoundary, Retraction, RunEnd,
    RunStart, SendWaitReason, SendWaiting, StepEnd,
};
use crate::session::{Session, SessionError};
use broca_protocol::caller::RunFinishReason;
use broca_protocol::request::ModelHandle;
use broca_protocol::Usage;
use broca_records::floor::{
    read_floor, FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME, RESTORE_BOUNDARY_FEATURE,
    SEND_WAITING_FEATURE,
};

struct ScratchRoot(PathBuf);

impl ScratchRoot {
    fn new() -> Self {
        let dir = broca_test_support::scratch_root().join(format!(
            "restore-boundary-{}-{}",
            std::process::id(),
            crate::codec::hex(&crate::keys::random_id().0)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn class_dir(&self) -> PathBuf {
        self.0.join("session-store-ordinary")
    }

    fn floor_path(&self) -> PathBuf {
        self.0.join(FEATURE_FLOOR_FILENAME)
    }

    fn format_floor_path(&self) -> PathBuf {
        self.0.join(FORMAT_FLOOR_FILENAME)
    }

    fn floor_bytes(&self) -> Option<Vec<u8>> {
        std::fs::read(self.floor_path()).ok()
    }

    fn format_floor_bytes(&self) -> Option<Vec<u8>> {
        std::fs::read(self.format_floor_path()).ok()
    }

    fn root_names(&self, feature: &str) -> bool {
        read_floor(&self.floor_path()).unwrap().contains(feature)
    }
}

impl Drop for ScratchRoot {
    fn drop(&mut self) {
        broca_test_support::remove_rig_dir(&self.0);
    }
}

fn boundary(at_ms: u64) -> Record {
    Record::RestoreBoundary(RestoreBoundary { at_ms })
}

pub(super) fn run_start(run_id: &str) -> Record {
    Record::RunStart(Box::new(RunStart {
        named_speaker: None,
        kept_notice: None,
        imported_ids: None,
        render_identity: None,
        model_follow: None,
        refuse_spend_limit: None,
        message_marks: None,
        run_id: run_id.into(),
        model: ModelHandle::new("anthropic", "claude-opus-5"),
        setup: Vec::new(),
        renderer_version: 1,
        submission_id: None,
        send_id: None,
        request_identity_digest: None,
        ts_ms: Some(1_000),
        written_at_ms: Some(1_000),
        session_class: None,
        retention_secs: None,
        title: None,
        context_limit: None,
        service_tier: None,
        route_decision_id: None,
        compaction_plan_version: None,
        auth_selection: None,
        run_choices: None,
        origin: None,
        principal: None,
        scope: None,
        hooks: None,
        keep_warm: None,
        on_restart: None,
        seeded: None,
        refusal_schedule: None,
    }))
}

pub(super) fn step_end(run_id: &str) -> Record {
    Record::StepEnd(StepEnd {
        run_id: run_id.into(),
        step_id: 1,
        usage: Some(Usage {
            input_tokens: Some(10),
            output_tokens: Some(3),
            ..Usage::default()
        }),
        finish_reason: None,
        retries_used: 0,
        service_tier_used: None,
        speed_used: None,
        call_count: 0,
        fallback: None,
        hooks: None,
        budget_finalize: None,
        total_usage: None,
        stop_met: Some(true),
        limiting_stop_met: None,
        by_model: vec![ModelStepUsage {
            provider: "anthropic".into(),
            model: "claude-opus-5".into(),
            variant: None,
            usage: Usage {
                input_tokens: Some(10),
                output_tokens: Some(3),
                ..Usage::default()
            },
        }],
        estimated: Vec::new(),
        stopped: None,
    })
}

pub(super) fn attempt(run_id: &str, digest: u8, sent_at_ms: u64) -> Record {
    Record::Attempt(Box::new(Attempt {
        run_id: run_id.into(),
        step_id: 1,
        attempt: 1,
        attempt_id: None,
        outcome: "complete".into(),
        http_status: Some(200),
        request_body_len: 800,
        request_body_sha256: Digest([digest; 32]),
        response_body_len: 100,
        response_body_sha256: Digest([digest.wrapping_add(1); 32]),
        ts_ms: sent_at_ms,
        sent_at_ms: Some(sent_at_ms),
        first_content_at_ms: None,
        last_content_at_ms: None,
        transport: None,
        served_account_ref: None,
        billing: None,
        telemetry: None,
        reached_cache: Some(true),
        requested_cache_ttl_ms: None,
        tools_digest: None,
        system_digest: None,
        signed_floor: None,
        removed_reasoning: Vec::new(),
        stopped_usage: None,
        estimated: Vec::new(),
        stopped_after_start: None,
        prepaid_refusal: None,
    }))
}

pub(super) fn run_end(run_id: &str) -> Record {
    Record::RunEnd(RunEnd {
        run_id: run_id.into(),
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: Some(2_500),
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    })
}

fn billed(run_id: &str) -> Record {
    Record::Billed(Billed {
        run_id: run_id.into(),
    })
}

pub(super) fn queued(id: &str) -> Record {
    Record::QueuedSend(QueuedSend {
        wait_for_account: None,
        replaces_send_id: None,
        refuse_spend_limit: None,
        media: Vec::new(),
        named_speaker: None,
        kept_notice: None,
        message_marks: None,
        submission_id: id.into(),
        send_id: None,
        input: Vec::new(),
        setup: Vec::new(),
        written_at_ms: None,
        ts_ms: None,
        request: None,
        receipt: None,
        delivery: None,
    })
}

fn retract(id: &str) -> Record {
    Record::Retraction(Retraction {
        submission_id: id.into(),
        failure: None,
        ended: None,
    })
}

/// A session with one billed run and one ended, unbilled run whose request reached the cache.
async fn write_pre_restore<B: SessionBackend>(session: &mut Session<B>) {
    session
        .append(
            &[
                run_start("r0"),
                attempt("r0", 1, 1_100),
                step_end("r0"),
                run_end("r0"),
                billed("r0"),
                run_start("r1"),
                attempt("r1", 2, 2_100),
                step_end("r1"),
                run_end("r1"),
            ],
            true,
        )
        .await
        .unwrap();
}

fn assert_ops_eq(actual: &Operations, expected: &Operations) {
    assert_eq!(actual.encode(), expected.encode(), "stored fields differ");
    assert_eq!(
        actual.pending_refusal_time, expected.pending_refusal_time,
        "runtime fields differ"
    );
}

fn assert_retired(operations: &Operations) {
    assert!(operations.billing_owed.is_empty(), "owed billing retired");
    assert!(operations.last_cache_send.is_none(), "cache send retired");
    assert!(
        operations.last_cache_attempt_digest.is_none(),
        "attempt digest retired"
    );
    assert!(operations.last_send_run.is_none(), "last send run retired");
}

fn assert_unretired(operations: &Operations) {
    assert_eq!(operations.billing_owed, ["r1"]);
    assert!(operations.last_cache_send.is_some());
    assert!(operations.last_cache_attempt_digest.is_some());
    assert_eq!(operations.last_send_run.as_deref(), Some("r1"));
}

fn head_names(session: &Session<impl SessionBackend>, name: &str) -> bool {
    session.head().features.iter().any(|f| f == name)
}

pub(super) async fn log_bytes<B: SessionBackend>(session: &Session<B>) -> Vec<u8> {
    let (log, _) = session.open_log();
    let end = session.backend.log_end(&session.addr, &log).await.unwrap();
    session
        .backend
        .read_log(&session.addr, &log, 0..end)
        .await
        .unwrap()
}

/// Appends encoded boundary bytes straight to the backend log, bypassing `Session::append`, so a
/// test can store a log that a writer would never write and then open it again.
async fn raw_append_boundary<B: SessionBackend>(session: &Session<B>, record: &Record) {
    let encoded = session.encoder.batch(std::slice::from_ref(record)).unwrap();
    let (log, offset) = session.open_log();
    session
        .backend
        .append_log(
            &session.addr,
            &log,
            &encoded.bytes,
            offset,
            session.head_version(),
            true,
        )
        .await
        .unwrap();
}

#[test]
fn a_boundary_round_trips_plain_and_encrypted_and_its_floor_is_only_required_on_write() {
    block_on(async {
        for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
            let root = ScratchRoot::new();
            let store = LocalBackend::for_state_root(root.class_dir(), &root.0);
            let mut session = Session::create(&store, addr(), triple(), &deployment(cipher), false)
                .await
                .unwrap();
            write_pre_restore(&mut session).await;
            assert_unretired(&session.operations);
            let activity_before = session.open_log_activity_ms();
            assert_eq!(activity_before, Some(2_500));
            assert!(!root.root_names(RESTORE_BOUNDARY_FEATURE));
            assert!(!head_names(&session, RESTORE_BOUNDARY_FEATURE));

            let records_before = session.open_log_records().await.unwrap();
            let conversation_before = session.conversation.encode();
            let mut expected = session.operations.as_ref().clone();
            let first_seq = session.next_seq();
            session.append(&[boundary(9_999_999)], true).await.unwrap();

            assert_eq!(session.next_seq(), first_seq + 1, "one record appended");
            assert_eq!(
                session.open_log_activity_ms(),
                activity_before,
                "at_ms of a restore is not chat activity"
            );
            let records_after = session.open_log_records().await.unwrap();
            assert_eq!(records_after.len(), records_before.len() + 1);
            assert_eq!(records_after[..records_before.len()], records_before[..]);
            assert_eq!(records_after.last().unwrap().1, boundary(9_999_999));
            assert_eq!(session.conversation.encode(), conversation_before);
            assert!(head_names(&session, RESTORE_BOUNDARY_FEATURE));
            assert!(root.root_names(RESTORE_BOUNDARY_FEATURE));

            expected.billing_owed.clear();
            expected.last_cache_send = None;
            expected.last_cache_attempt_digest = None;
            expected.last_send_run = None;
            assert_ops_eq(&session.operations, &expected);

            let format_floor: serde_json::Value =
                serde_json::from_slice(&std::fs::read(root.format_floor_path()).unwrap()).unwrap();
            assert_eq!(format_floor["floors"]["sessions"], 27);
            assert_eq!(
                session.head().features,
                vec![RESTORE_BOUNDARY_FEATURE.to_owned()]
            );

            // Plain reopen from the open log keeps the boundary record and its effect.
            session.close().await.unwrap();
            let session = Session::load(&store, addr(), &triple(), &deployment(cipher))
                .await
                .unwrap();
            assert_retired(&session.operations);
            assert!(session
                .open_log_records()
                .await
                .unwrap()
                .iter()
                .any(|(_, r)| *r == boundary(9_999_999)));
            assert!(head_names(&session, RESTORE_BOUNDARY_FEATURE));
            session.close().await.unwrap();

            // Seal, checkpoint and reopen.
            let mut session = Session::load(&store, addr(), &triple(), &deployment(cipher))
                .await
                .unwrap();
            session.seal(None, 10_000).await.unwrap();
            session.close().await.unwrap();
            let mut session = Session::load(&store, addr(), &triple(), &deployment(cipher))
                .await
                .unwrap();
            assert_retired(&session.operations);
            assert!(head_names(&session, RESTORE_BOUNDARY_FEATURE));
            assert_eq!(session.open_log_activity_ms(), activity_before);

            // Normal new attempts and billing after the boundary, including after a later seal.
            session
                .append(
                    &[
                        run_start("r2"),
                        attempt("r2", 7, 20_000),
                        step_end("r2"),
                        run_end("r2"),
                    ],
                    true,
                )
                .await
                .unwrap();
            assert_eq!(session.operations.billing_owed, ["r2"]);
            assert_eq!(
                session.operations.last_cache_attempt_digest,
                Some(Digest([7; 32]))
            );
            assert_eq!(session.operations.last_send_run.as_deref(), Some("r2"));
            session.append(&[billed("r2")], true).await.unwrap();
            assert!(session.operations.billing_owed.is_empty());
            session.seal(None, 30_000).await.unwrap();
            session.close().await.unwrap();

            let reopened = Session::load(&store, addr(), &triple(), &deployment(cipher))
                .await
                .unwrap();
            assert!(reopened.operations.billing_owed.is_empty());
            assert_eq!(
                reopened.operations.last_send_run.as_deref(),
                Some("r2"),
                "post-restore sends survive a seal and reopen"
            );
            reopened.close().await.unwrap();

            // Another state root over the same files need not name v22 to READ or OPEN it; only a
            // write (here a seal) publishes it there.
            let fresh = ScratchRoot::new();
            let elsewhere = LocalBackend::for_state_root(root.class_dir(), &fresh.0);
            let loaded = Session::load(&elsewhere, addr(), &triple(), &deployment(cipher))
                .await
                .unwrap();
            assert!(head_names(&loaded, RESTORE_BOUNDARY_FEATURE));
            assert!(loaded.operations.billing_owed.is_empty());
            assert!(fresh.floor_bytes().is_none(), "load raises no root floor");
            loaded.close().await.unwrap();
            let view = Session::view(&elsewhere, addr(), &triple(), &deployment(cipher))
                .await
                .unwrap();
            assert!(view.operations.billing_owed.is_empty());
            assert!(fresh.floor_bytes().is_none(), "view raises no root floor");
            drop(view);

            let mut writer = Session::load(&elsewhere, addr(), &triple(), &deployment(cipher))
                .await
                .unwrap();
            assert!(
                fresh.floor_bytes().is_none(),
                "writer open raises no v22 floor"
            );
            writer.seal(None, 40_000).await.unwrap();
            assert!(fresh.root_names(RESTORE_BOUNDARY_FEATURE));
            writer.close().await.unwrap();
        }
    });
}

#[test]
fn a_session_without_a_boundary_append_gains_no_floor_and_changes_no_encoding() {
    block_on(async {
        let root = ScratchRoot::new();
        let store = LocalBackend::for_state_root(root.class_dir(), &root.0);
        let mut session =
            Session::create(&store, addr(), triple(), &deployment(Cipher::None), false)
                .await
                .unwrap();
        write_pre_restore(&mut session).await;
        let before_state = state(&session);
        assert!(session
            .head()
            .features
            .iter()
            .all(|f| f != RESTORE_BOUNDARY_FEATURE));
        assert!(!root.root_names(RESTORE_BOUNDARY_FEATURE));

        session.seal(None, 5_000).await.unwrap();
        session.close().await.unwrap();
        let reopened = Session::load(&store, addr(), &triple(), &deployment(Cipher::None))
            .await
            .unwrap();
        assert_eq!(state(&reopened), before_state);
        assert!(reopened
            .head()
            .features
            .iter()
            .all(|f| f != RESTORE_BOUNDARY_FEATURE));
        assert!(!root.root_names(RESTORE_BOUNDARY_FEATURE));
        assert_eq!(
            reopened.operations.billing_owed,
            ["r1"],
            "nothing retired without a boundary"
        );
        if let Some(bytes) = root.format_floor_bytes() {
            let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_ne!(value["floors"]["sessions"], 27);
        }
    });
}

macro_rules! snapshot {
    ($store:expr, $root:expr, $session:expr) => {{
        (
            log_bytes(&$session).await,
            $store.read_head(&addr()).await.unwrap(),
            $session.head_version(),
            $root.floor_bytes(),
            $root.format_floor_bytes(),
            state(&$session),
        )
    }};
}

#[test]
fn refused_boundaries_leave_bytes_versions_and_floors_unchanged_and_writer_usable() {
    block_on(async {
        let root = ScratchRoot::new();
        let store = LocalBackend::for_state_root(root.class_dir(), &root.0);
        let mut session =
            Session::create(&store, addr(), triple(), &deployment(Cipher::None), false)
                .await
                .unwrap();
        // Raise an earlier, unrelated floor (v20) so the root floor files already exist with
        // format number 25, proving a refusal doesn't move them to 27 or add v22.
        session
            .append(
                &[Record::SendPromoted(crate::record::SendPromoted {
                    request_id: "req-1".into(),
                    caller: "reserved:test".into(),
                    send_id: "send-x".into(),
                    submission_id: None,
                    outcome: crate::record::PromoteOutcome::NotPromoted,
                    reason: None,
                    run_id: None,
                    at_ms: 10,
                })],
                true,
            )
            .await
            .unwrap();
        session
            .append(&[run_start("r1"), attempt("r1", 2, 1_100)], true)
            .await
            .unwrap();

        // 1. Unfinished run.
        let before = snapshot!(store, root, session);
        let refused = session.append(&[boundary(50)], true).await;
        assert!(matches!(
            refused,
            Err(SessionError::RestoreBoundaryRefused(_))
        ));
        assert!(!session.poisoned());
        assert_eq!(
            snapshot!(store, root, session),
            before,
            "unfinished-run refusal changed state"
        );
        assert!(!root.root_names(RESTORE_BOUNDARY_FEATURE));

        // 2. Non-empty queue (after the run ended).
        session
            .append(&[run_end("r1"), queued("sub-1")], true)
            .await
            .unwrap();
        assert_eq!(session.operations.last_send_run.as_deref(), Some("r1"));
        let before = snapshot!(store, root, session);
        let refused = session.append(&[boundary(51)], true).await;
        assert!(matches!(
            refused,
            Err(SessionError::RestoreBoundaryRefused(_))
        ));
        assert!(!session.poisoned());
        assert_eq!(
            snapshot!(store, root, session),
            before,
            "queued-work refusal changed state"
        );

        // A batch that adds to the queue before the boundary is refused at the boundary.
        let refused = session
            .append(&[retract("sub-1"), queued("sub-2"), boundary(52)], true)
            .await;
        assert!(matches!(
            refused,
            Err(SessionError::RestoreBoundaryRefused(_))
        ));
        assert_eq!(snapshot!(store, root, session), before);

        // A refused batch appends nothing, so `sub-1` is still the only queued send.
        assert_eq!(session.operations.queue.len(), 1);
        assert_eq!(session.operations.queue[0].submission_id, "sub-1");

        // Writer is still usable: draining the queue lets the boundary append succeed.
        session.append(&[retract("sub-1")], true).await.unwrap();
        assert!(session.operations.queue.is_empty());
        // A valid first boundary must not hide an invalid second one in the same batch.
        let before = snapshot!(store, root, session);
        let refused = session
            .append(&[boundary(52), queued("between"), boundary(53)], true)
            .await;
        assert!(matches!(
            refused,
            Err(SessionError::RestoreBoundaryRefused(_))
        ));
        assert_eq!(snapshot!(store, root, session), before);
        let before_boundary = session.open_log_records().await.unwrap();
        session.append(&[boundary(53)], true).await.unwrap();
        assert!(session.operations.last_cache_send.is_none());
        assert!(session.operations.last_send_run.is_none());
        assert!(session.operations.billing_owed.is_empty());
        let after_boundary = session.open_log_records().await.unwrap();
        assert_eq!(after_boundary.len(), before_boundary.len() + 1);

        // After the boundary a new run and a queued send work, and the new run must finish before
        // another boundary.
        session
            .append(&[queued("sub-3"), run_start("r2")], true)
            .await
            .unwrap();
        let before = snapshot!(store, root, session);
        assert!(matches!(
            session.append(&[boundary(54)], true).await,
            Err(SessionError::RestoreBoundaryRefused(_))
        ));
        assert_eq!(snapshot!(store, root, session), before);
        session.close().await.unwrap();

        // Same-batch settlement: records that retract the send and end the run just before the
        // boundary in one batch make it acceptable, and records after it still fold.
        let root2 = ScratchRoot::new();
        let store2 = LocalBackend::for_state_root(root2.class_dir(), &root2.0);
        let mut s2 = Session::create(&store2, addr(), triple(), &deployment(Cipher::None), false)
            .await
            .unwrap();
        s2.append(&[run_start("r1"), queued("sub-a")], true)
            .await
            .unwrap();
        assert!(s2.operations.run.as_ref().unwrap().finished.is_none());
        assert_eq!(s2.operations.queue.len(), 1);
        s2.append(
            &[
                retract("sub-a"),
                run_end("r1"),
                boundary(60),
                queued("sub-after"),
            ],
            true,
        )
        .await
        .unwrap();
        assert!(s2.operations.run.as_ref().unwrap().finished.is_some());
        assert_eq!(s2.operations.queue.len(), 1);
        assert_eq!(s2.operations.queue[0].submission_id, "sub-after");
        assert!(s2.operations.last_send_run.is_none());
        s2.close().await.unwrap();
    });
}

#[test]
fn early_boundary_check_precedes_every_require_record_feature_call() {
    block_on(async {
        // On LocalBackend, a batch that first raises v21 (SendWaiting) and then holds a misplaced
        // boundary must fail without raising v21 OR v22 in the root floor or the head.
        let root = ScratchRoot::new();
        let store = LocalBackend::for_state_root(root.class_dir(), &root.0);
        let mut session =
            Session::create(&store, addr(), triple(), &deployment(Cipher::None), false)
                .await
                .unwrap();
        session.append(&[run_start("r1")], true).await.unwrap();
        let log_before = log_bytes(&session).await;
        let head_before = store.read_head(&addr()).await.unwrap();
        let floor_before = root.floor_bytes();
        let format_before = root.format_floor_bytes();

        let raises_v21 = Record::SendWaiting(SendWaiting {
            submission_id: "sub-none".into(),
            reason: SendWaitReason::CredentialVaultUnavailable,
            first_refused_ms: 1,
            waiting: true,
            at_ms: 1,
        });
        let refused = session
            .append(&[raises_v21.clone(), boundary(99)], true)
            .await;
        assert!(matches!(
            refused,
            Err(SessionError::RestoreBoundaryRefused(_))
        ));
        assert!(!session.poisoned());
        assert_eq!(log_bytes(&session).await, log_before);
        assert_eq!(store.read_head(&addr()).await.unwrap(), head_before);
        assert_eq!(root.floor_bytes(), floor_before);
        assert_eq!(root.format_floor_bytes(), format_before);
        assert!(!root.root_names(SEND_WAITING_FEATURE));
        assert!(!root.root_names(RESTORE_BOUNDARY_FEATURE));
        assert!(!head_names(&session, SEND_WAITING_FEATURE));
        session.close().await.unwrap();

        // On MemoryBackend with feature raises refused, the boundary rule still answers first.
        let mem = MemoryBackend::default();
        let mut ms = Session::create(&mem, addr(), triple(), &deployment(Cipher::None), false)
            .await
            .unwrap();
        ms.append(&[run_start("r1")], true).await.unwrap();
        mem.refuse_features(true);
        let refused = ms.append(&[raises_v21, boundary(99)], true).await;
        assert!(
            matches!(refused, Err(SessionError::RestoreBoundaryRefused(_))),
            "expected boundary refusal before feature raise, got {refused:?}"
        );
        assert!(!ms.poisoned());
    });
}

#[test]
fn floor_published_without_boundary_retires_nothing_and_a_retry_succeeds() {
    block_on(async {
        // 1. A stop after the root floor was published, before the record was appended.
        let root = ScratchRoot::new();
        let store = LocalBackend::for_state_root(root.class_dir(), &root.0);
        let mut session =
            Session::create(&store, addr(), triple(), &deployment(Cipher::None), false)
                .await
                .unwrap();
        write_pre_restore(&mut session).await;
        session.close().await.unwrap();

        store.require_features(&[RESTORE_BOUNDARY_FEATURE]).unwrap();
        assert!(root.root_names(RESTORE_BOUNDARY_FEATURE));

        let mut reopened = Session::load(&store, addr(), &triple(), &deployment(Cipher::None))
            .await
            .unwrap();
        assert_unretired(&reopened.operations);
        assert!(!head_names(&reopened, RESTORE_BOUNDARY_FEATURE));
        reopened.append(&[boundary(77)], true).await.unwrap();
        assert_retired(&reopened.operations);
        assert!(head_names(&reopened, RESTORE_BOUNDARY_FEATURE));
        reopened.close().await.unwrap();

        // 2. A write error on the log after the floor and head feature were published.
        let mem = MemoryBackend::default();
        let mut ms = Session::create(&mem, addr(), triple(), &deployment(Cipher::None), false)
            .await
            .unwrap();
        write_pre_restore(&mut ms).await;
        // Mutation 0: head write in require_record_feature. Mutation 1: log append, which fails.
        mem.fail_once(1);
        let failed = ms.append(&[boundary(78)], true).await;
        assert!(failed.is_err(), "the log append fails");
        assert!(
            ms.poisoned(),
            "a failed append after fold poisons this writer"
        );
        drop(ms);

        let reopened = Session::load(&mem, addr(), &triple(), &deployment(Cipher::None))
            .await
            .unwrap();
        assert!(
            head_names(&reopened, RESTORE_BOUNDARY_FEATURE),
            "the floor was published before the failed append"
        );
        assert!(
            !reopened
                .open_log_records()
                .await
                .unwrap()
                .iter()
                .any(|(_, r)| matches!(r, Record::RestoreBoundary(_))),
            "no boundary reached the log"
        );
        assert_unretired(&reopened.operations);
        reopened.close().await.unwrap();

        let view = Session::view(&mem, addr(), &triple(), &deployment(Cipher::None))
            .await
            .unwrap();
        assert_unretired(&view.operations);
        drop(view);

        let mut retry = Session::load(&mem, addr(), &triple(), &deployment(Cipher::None))
            .await
            .unwrap();
        retry.append(&[boundary(79)], true).await.unwrap();
        assert_retired(&retry.operations);
        retry.close().await.unwrap();
    });
}

#[test]
fn a_stored_log_holding_a_misplaced_boundary_is_refused_on_reopen() {
    block_on(async {
        for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
            // (a) Unfinished run in the open log, never sealed.
            let mem = MemoryBackend::default();
            let mut session = Session::create(&mem, addr(), triple(), &deployment(cipher), false)
                .await
                .unwrap();
            session.append(&[run_start("r1")], true).await.unwrap();
            raw_append_boundary(&session, &boundary(123)).await;
            drop(session);
            assert!(matches!(
                Session::load(&mem, addr(), &triple(), &deployment(cipher)).await,
                Err(SessionError::Fold(_))
            ));
            assert!(matches!(
                Session::view(&mem, addr(), &triple(), &deployment(cipher)).await,
                Err(SessionError::Fold(_))
            ));

            // (b) Queued send in the checkpoint and the boundary in the open-log tail after a seal.
            let mem = MemoryBackend::default();
            let mut session = Session::create(&mem, addr(), triple(), &deployment(cipher), false)
                .await
                .unwrap();
            session
                .append(&[run_start("r1"), run_end("r1"), queued("sub-1")], true)
                .await
                .unwrap();
            session.seal(None, 500).await.unwrap();
            assert_eq!(session.operations.queue.len(), 1, "checkpoint holds queue");
            raw_append_boundary(&session, &boundary(124)).await;
            drop(session);
            assert!(matches!(
                Session::load(&mem, addr(), &triple(), &deployment(cipher)).await,
                Err(SessionError::Fold(_))
            ));
            assert!(matches!(
                Session::view(&mem, addr(), &triple(), &deployment(cipher)).await,
                Err(SessionError::Fold(_))
            ));

            // (c) Unfinished run in the checkpoint and the boundary in the tail after a seal.
            let mem = MemoryBackend::default();
            let mut session = Session::create(&mem, addr(), triple(), &deployment(cipher), false)
                .await
                .unwrap();
            session.append(&[run_start("r1")], true).await.unwrap();
            session.seal(None, 500).await.unwrap();
            assert!(session.operations.run.as_ref().unwrap().finished.is_none());
            raw_append_boundary(&session, &boundary(125)).await;
            drop(session);
            assert!(matches!(
                Session::load(&mem, addr(), &triple(), &deployment(cipher)).await,
                Err(SessionError::Fold(_))
            ));

            // (d) Positive control written the same raw way on a quiet session: reopens cleanly.
            let mem = MemoryBackend::default();
            let mut session = Session::create(&mem, addr(), triple(), &deployment(cipher), false)
                .await
                .unwrap();
            write_pre_restore(&mut session).await;
            raw_append_boundary(&session, &boundary(126)).await;
            drop(session);
            let loaded = Session::load(&mem, addr(), &triple(), &deployment(cipher))
                .await
                .unwrap();
            assert_retired(&loaded.operations);
            assert_eq!(
                loaded.operations.run.as_ref().map(|r| r.run_id.as_str()),
                Some("r1")
            );
            loaded.close().await.unwrap();
        }
    });
}
