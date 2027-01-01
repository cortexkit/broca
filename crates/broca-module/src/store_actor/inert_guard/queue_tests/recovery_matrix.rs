use super::endings::{refusal, step_end, step_start, tool_turn, RUN};
use super::*;
use crate::executor::{WarmError, WarmJob, WarmResult};
use crate::store_actor::{sign_in_probe_tests::registry_over, tests::request};
use broca_records::floor::PREPAID_REFUSAL_FEATURE;
use broca_session_store::record::{AuthRefrozen, Billed, Record, Retraction};
use broca_test_support::EVENT_HANG_GUARD;

const OLD_KEY: &str = "key";
const NEW_KEY: &str = "replacement-key";

fn names_v30(actor: &Actor) -> bool {
    actor
        .session
        .head()
        .features
        .iter()
        .any(|name| name == PREPAID_REFUSAL_FEATURE)
}

struct Probe {
    runner: LoopExecutor,
    jobs: AtomicUsize,
    warms: AtomicUsize,
}

impl Probe {
    fn new() -> Arc<Self> {
        let mut runner = executor(vec![text_step("after-restart", "recovered answer")], None);
        runner.tool_dispatches = Some(Arc::default());
        runner.tool_batches = Some(Arc::default());
        runner.approvals = Some(Arc::default());
        Arc::new(Self {
            runner,
            jobs: AtomicUsize::new(0),
            warms: AtomicUsize::new(0),
        })
    }

    fn assert_quiet(&self, at: &str) {
        assert_eq!(
            self.runner.provider.inner.calls().len(),
            0,
            "{at}: model sends"
        );
        assert_eq!(self.warms.load(Ordering::SeqCst), 0, "{at}: warms");
        assert_eq!(
            self.runner
                .tool_dispatches
                .as_ref()
                .unwrap()
                .lock()
                .unwrap()
                .len(),
            0,
            "{at}: tool dispatches"
        );
        assert_eq!(
            self.runner
                .tool_batches
                .as_ref()
                .unwrap()
                .load(Ordering::SeqCst),
            0,
            "{at}: tool batches"
        );
        assert_eq!(
            self.runner
                .approvals
                .as_ref()
                .unwrap()
                .load(Ordering::SeqCst),
            0,
            "{at}: approvals"
        );
        assert_eq!(self.jobs.load(Ordering::SeqCst), 0, "{at}: executor jobs");
    }
}

#[async_trait::async_trait]
impl RunExecutor for Probe {
    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: mpsc::Sender<broca_core::OutputEvent>,
    ) -> StoreRunEnd {
        self.jobs.fetch_add(1, Ordering::SeqCst);
        self.runner.execute_on_store(job, out).await
    }

    async fn warm(&self, _: WarmJob) -> WarmResult {
        self.warms.fetch_add(1, Ordering::SeqCst);
        Err(WarmError::Unavailable("unexpected synthetic warm".into()))
    }
}

fn selection(key: &str, decision: &str) -> Value {
    json!({
        "credential_id": key, "resolved_credential_id": key, "auth_method": "apikey",
        "account_decision": {"path": "routed", "admission_id": "admission", "decision_id": decision,
            "conversation_key": "conversation", "routed_ref": "route"}
    })
}

fn terminal() -> Record {
    Record::RunEnd(RunEnd {
        run_id: RUN.into(),
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: Some(1),
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    })
}

async fn cut_and_open(actor: Actor, rig: &Rig, probe: &Arc<Probe>, checkpoint: bool) -> Actor {
    let mut session = actor.session;
    if checkpoint {
        session.seal(None, 42).await.unwrap();
    }
    // Close only the store: a graceful actor stop would write its own pause before reopening.
    session.close().await.unwrap();
    let session = Session::load(
        rig.backend,
        SessionAddr(ADDR.into()),
        &triple(),
        &deployment(),
    )
    .await
    .unwrap();
    if checkpoint {
        let tail = session.open_log_records().await.unwrap();
        assert!(
            tail.iter().all(|(_, record)| !matches!(
                record,
                Record::RunStart(_)
                    | Record::StepStart(_)
                    | Record::Attempt(_)
                    | Record::AuthRefrozen(_)
                    | Record::RunEnd(_)
                    | Record::QueuedSend(_)
                    | Record::Retraction(_)
                    | Record::BatchStart(_)
                    | Record::ToolHeld(_)
            )),
            "the checkpoint must supply the recovered operational state: {tail:?}"
        );
    }
    let registry = registry_over("record-boundary-matrix", probe.clone());
    registry.enable_restart_resumes();
    let mut reopened = Actor::new(bind(), session, probe.clone(), Box::new(rig.parts.clone()));
    reopened.registry = Some(registry.handle());
    reopened
}

async fn assert_no_side_effects(actor: &Actor, after: u64, probe: &Probe, at: &str) {
    assert!(actor.run.is_none(), "{at}: run task");
    assert!(actor.warm.is_none(), "{at}: warm task");
    let records = actor.session.open_log_records().await.unwrap();
    let added: Vec<_> = records.iter().filter(|(seq, _)| *seq >= after).collect();
    for (count, name) in [
        (
            added
                .iter()
                .filter(|(_, r)| matches!(r, Record::SendPromoted(_)))
                .count(),
            "promotions",
        ),
        (
            added
                .iter()
                .filter(|(_, r)| matches!(r, Record::Delivery(_)))
                .count(),
            "deliveries",
        ),
        (
            added
                .iter()
                .filter(|(_, r)| matches!(r, Record::BatchStart(_)))
                .count(),
            "replayed batches",
        ),
    ] {
        assert_eq!(count, 0, "{at}: {name}");
    }
    probe.assert_quiet(at);
    assert!(added.is_empty(), "{at}: append log changed: {added:?}");
    assert_eq!(actor.session.next_seq(), after, "{at}: next sequence");
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum EvidenceCut {
    BeforeRefusal,
    Refusal,
    MatchingMove,
    Terminal,
}

#[derive(Debug, PartialEq, Eq)]
struct Recovery {
    reason: Option<RunFinishReason>,
    sent_on: Vec<String>,
}

async fn recover_evidence(
    cipher: Cipher,
    checkpoint: bool,
    cut: EvidenceCut,
    evidence: bool,
) -> Recovery {
    let (parts, mut start, input) = recorded_start(cipher, untooled(RUN)).await;
    let (rig, mut actor) = Rig::with_parts(cipher, parts).await;
    start.auth_selection = Some(selection(OLD_KEY, "first-decision"));
    let mut records = vec![Record::RunStart(start)];
    records.extend(input);
    records.push(step_start());
    append(&mut actor, &records).await;
    if cut != EvidenceCut::BeforeRefusal {
        let Record::Attempt(mut attempt) = refusal() else {
            unreachable!()
        };
        if !evidence {
            attempt.prepaid_refusal = None;
        }
        append(&mut actor, &[Record::Attempt(attempt)]).await;
    }
    if matches!(cut, EvidenceCut::MatchingMove | EvidenceCut::Terminal) {
        append(
            &mut actor,
            &[Record::AuthRefrozen(AuthRefrozen {
                replaces: None,
                run_id: RUN.into(),
                ts_ms: None,
                auth_selection: selection(NEW_KEY, "second-decision"),
            })],
        )
        .await;
    }
    if cut == EvidenceCut::Terminal {
        append(&mut actor, &[terminal()]).await;
    }

    let probe = Probe::new();
    let mut actor = cut_and_open(actor, &rig, &probe, checkpoint).await;
    let before = actor.session.next_seq();
    let pending = evidence && cut == EvidenceCut::Refusal;
    assert_eq!(
        names_v30(&actor),
        evidence && cut != EvidenceCut::BeforeRefusal
    );
    assert_eq!(
        actor
            .session
            .operations()
            .run
            .as_ref()
            .unwrap()
            .pending_prepaid_admission_id(),
        pending.then_some("admission")
    );
    actor.recover().await;
    actor.run_to_end().await;
    if pending || cut == EvidenceCut::Terminal {
        assert_no_side_effects(&actor, before, &probe, "automatic open").await;
    }
    let sent_on = probe
        .runner
        .provider
        .inner
        .calls()
        .into_iter()
        .map(|options| {
            options
                .step_context
                .unwrap()
                .credential_id
                .expect("selected API key")
        })
        .collect();
    let reason = actor.session.operations().run.as_ref().unwrap().finished;
    actor.session.close().await.unwrap();
    Recovery { reason, sent_on }
}

#[tokio::test]
async fn recovery_driver_matrix_cuts_before_and_after_refusal_move_and_terminal() {
    tokio::time::timeout(EVENT_HANG_GUARD, async {
        for cipher in CIPHERS {
            for checkpoint in [false, true] {
                for (cut, key) in [
                    (EvidenceCut::BeforeRefusal, Some(OLD_KEY)),
                    (EvidenceCut::MatchingMove, Some(NEW_KEY)),
                    (EvidenceCut::Terminal, None),
                ] {
                    let control = recover_evidence(cipher, checkpoint, cut, false).await;
                    assert_eq!(
                        control,
                        Recovery {
                            reason: Some(RunFinishReason::Completed),
                            sent_on: key.map(str::to_owned).into_iter().collect()
                        },
                        "{cipher:?}/{checkpoint}/{cut:?}"
                    );
                    assert_eq!(
                        recover_evidence(cipher, checkpoint, cut, true).await,
                        control,
                        "{cipher:?}/{checkpoint}/{cut:?}"
                    );
                }
                let cut = EvidenceCut::Refusal;
                assert_eq!(
                    recover_evidence(cipher, checkpoint, cut, true).await,
                    Recovery {
                        reason: None,
                        sent_on: vec![]
                    }
                );
                assert_eq!(
                    recover_evidence(cipher, checkpoint, cut, false).await,
                    Recovery {
                        reason: Some(RunFinishReason::Completed),
                        sent_on: vec![OLD_KEY.into()]
                    }
                );
            }
        }
    })
    .await
    .expect("record boundary recovery finishes");
}

async fn recover_tools(cipher: Cipher, checkpoint: bool, marked: bool) {
    let (parts, mut start, input) = recorded_start(cipher, request("read it")).await;
    let (rig, mut actor) = Rig::with_parts(cipher, parts).await;
    start.refuse_spend_limit = marked.then_some(true);
    let mut records = vec![Record::RunStart(start)];
    records.extend(input);
    records.extend([step_start(), tool_turn("read"), step_end(1)]);
    append(&mut actor, &records).await;

    let probe = Probe::new();
    let mut actor = cut_and_open(actor, &rig, &probe, checkpoint).await;
    assert_eq!(names_v30(&actor), marked);
    let before = actor.session.next_seq();
    actor.recover().await;
    actor.run_to_end().await;
    assert_eq!(
        probe.runner.provider.inner.calls().len(),
        1,
        "model continued after replay"
    );
    assert_eq!(
        *probe
            .runner
            .tool_dispatches
            .as_ref()
            .unwrap()
            .lock()
            .unwrap(),
        ["call-1"]
    );
    assert_eq!(
        probe
            .runner
            .tool_batches
            .as_ref()
            .unwrap()
            .load(Ordering::SeqCst),
        1
    );
    let replayed = actor.session.open_log_records().await.unwrap();
    assert_eq!(
        replayed
            .iter()
            .filter(|(seq, record)| *seq >= before && matches!(record, Record::ToolReply(_)))
            .count(),
        1
    );
    assert_eq!(
        actor.session.operations().run.as_ref().unwrap().finished,
        Some(RunFinishReason::Completed)
    );
    assert_eq!(names_v30(&actor), marked);
    actor.session.close().await.unwrap();
}

#[tokio::test]
async fn recovery_driver_matrix_tool_replay_and_late_result() {
    tokio::time::timeout(EVENT_HANG_GUARD, async {
        for cipher in CIPHERS {
            for checkpoint in [false, true] {
                for marked in [false, true] {
                    recover_tools(cipher, checkpoint, marked).await;
                }
            }
        }
    })
    .await
    .expect("tool boundary recovery finishes");
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum QueueCut {
    BeforeMarkedSend,
    MarkedSend,
    OrdinaryFollower,
    Retracted,
}

async fn recover_queue(cipher: Cipher, checkpoint: bool, previous_mode: bool, cut: QueueCut) {
    let (rig, mut actor, mut start) = ordinary_start(cipher).await;
    start.refuse_spend_limit = previous_mode.then_some(true);
    append(
        &mut actor,
        &[
            Record::RunStart(start),
            terminal(),
            Record::Billed(Billed { run_id: RUN.into() }),
        ],
    )
    .await;
    if cut != QueueCut::BeforeMarkedSend {
        let entry = queued(
            &mut actor,
            MARKED,
            true,
            Some(json!({"modes":["idle_start"], "expires_at_ms":1})),
        );
        append(&mut actor, &entry).await;
    }
    if matches!(cut, QueueCut::OrdinaryFollower | QueueCut::Retracted) {
        let entry = queued(&mut actor, "sub-next", false, None);
        append(&mut actor, &entry).await;
    }
    if cut == QueueCut::Retracted {
        append(
            &mut actor,
            &[Record::Retraction(Retraction {
                submission_id: MARKED.into(),
                failure: None,
                ended: None,
            })],
        )
        .await;
    }

    let probe = Probe::new();
    let mut actor = cut_and_open(actor, &rig, &probe, checkpoint).await;
    let has_marker = previous_mode || cut != QueueCut::BeforeMarkedSend;
    assert_eq!(names_v30(&actor), has_marker);
    assert!(actor.session.operations().billing_owed.is_empty());
    actor.recover().await;
    actor.run_to_end().await;
    let starts_follower = matches!(cut, QueueCut::OrdinaryFollower | QueueCut::Retracted);
    assert_eq!(
        probe.runner.provider.inner.calls().len(),
        usize::from(starts_follower)
    );
    assert!(queue_ids(&actor).is_empty());
    let records = actor.session.open_log_records().await.unwrap();
    assert_eq!(
        records
            .iter()
            .filter(|(_, record)| matches!(record,
                Record::RunStart(start) if start.submission_id.as_deref() == Some("sub-next")
            ))
            .count(),
        usize::from(starts_follower)
    );
    assert_eq!(records.iter().filter(|(_, record)| matches!(record,
        Record::SendEnded(end) if end.submission_id == MARKED && end.reason == Some(json!({"kind":"expired"}))
    )).count(), usize::from(matches!(cut, QueueCut::MarkedSend | QueueCut::OrdinaryFollower)));
    let mut actor = cut_and_open(actor, &rig, &probe, false).await;
    let before = actor.session.next_seq();
    actor.recover().await;
    actor.drain().await;
    actor.wake_queued_send().await;
    actor.run_to_end().await;
    assert_eq!(actor.session.next_seq(), before);
    assert_eq!(
        probe.runner.provider.inner.calls().len(),
        usize::from(starts_follower)
    );
    assert!(queue_ids(&actor).is_empty());
    actor.session.close().await.unwrap();
}

#[tokio::test]
async fn recovery_driver_matrix_queue_cuts_and_wake_behind_terminal() {
    tokio::time::timeout(EVENT_HANG_GUARD, async {
        for cipher in CIPHERS {
            for checkpoint in [false, true] {
                for previous_mode in [false, true] {
                    for cut in [
                        QueueCut::BeforeMarkedSend,
                        QueueCut::MarkedSend,
                        QueueCut::OrdinaryFollower,
                        QueueCut::Retracted,
                    ] {
                        recover_queue(cipher, checkpoint, previous_mode, cut).await;
                    }
                }
            }
        }
    })
    .await
    .expect("queue boundary recovery finishes");
}
