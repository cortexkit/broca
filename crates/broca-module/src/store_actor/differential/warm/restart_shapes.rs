use super::*;
use serde_json::Value;

use broca_core::request_shape::HeldRequestShape;
use broca_provider::transport::cache_evidence_files::{self as files, Kind};
use broca_session_store::{
    backend::{LocalBackend, SessionAddr, SessionBackend},
    record::{Attempt, Record},
    session::{Session, SessionError, StoredLedger},
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::{
    store_actor::{
        preview_warm::{self, Candidate, Ranked},
        send_preview::SendPhases,
        tests::executor,
        StoreActor,
    },
    store_open::{triple, StoreRuntime},
};

use broca_test_support::{alloc::Group, EVENT_HANG_GUARD};

struct Seeded {
    side: Side,
    expected: HeldRequestShape,
    candidate: Candidate,
    seq: u64,
    incarnation: [u8; 16],
    digest: String,
}

impl Seeded {
    async fn new() -> Self {
        Self::with_history(0, None).await
    }

    async fn with_history(rows: usize, counting: Option<&'static Group>) -> Self {
        let dir = scratch();
        let config = warmable();
        let sent = Arc::default();
        let key = BindIdentity::new(dir.join("project"), "store-actor", "restart-shape");
        let now = crate::actor::epoch_ms();
        let registry = registry_at(
            &dir,
            false,
            Some(&config),
            vec![attempted_step("answer", "done", now)],
            &sent,
            Cipher::None,
        )
        .await;
        let mut req = request("hello");
        req.model = broca_protocol::ModelHandle::new("anthropic", "claude-opus-4-8");
        if rows > 0 {
            req.input = (0..rows)
                .map(|row| {
                    use broca_protocol::{ContentBlock, Message, Role};
                    let role = if row % 2 == 0 {
                        Role::User
                    } else {
                        Role::Assistant
                    };
                    Message::new(
                        role,
                        vec![ContentBlock::Text {
                            text: format!("Synthetic history row {row}.").into(),
                        }],
                    )
                })
                .collect();
        }
        let outcome = registry
            .route_submission(
                &key,
                crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: Some("head".into()),
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(RunId("seed".into())),
                    request: Box::new(req),
                    kind: RunKind::FreshOrResume,
                    key: SendKey::Minted,
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: None,
                    order: None,
                },
            )
            .await
            .unwrap();
        assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
        broca_test_support::wait_until("the seed run ends", || async {
            match registry.route_status(&key).await {
                Ok(LineageStatus::Idle) => Ok(()),
                other => Err(format!("{other:?}")),
            }
        })
        .await;

        let runtime = registry.store_runtime().unwrap();
        let candidate = Candidate {
            class: runtime.class_of(&key).unwrap().unwrap(),
            addr: SessionAddr(broca_core::session_addr(&key)),
            triple: triple(&key),
            key: key.clone(),
        };
        let view = runtime.current_view(&key).await.unwrap().unwrap();
        let (seq, attempt) = view
            .records_from(0)
            .await
            .unwrap()
            .into_iter()
            .find_map(|(seq, record)| match record {
                broca_session_store::record::Record::Attempt(attempt) => Some((seq, attempt)),
                _ => None,
            })
            .unwrap();
        let digest = broca_session_store::codec::hex(&attempt.request_body_sha256.0);
        let incarnation = view.head().incarnation.0;
        drop(view);
        let ranked = rank(&runtime, &candidate).await;
        let cold = counting.map(Group::start);
        let started = Instant::now();
        let (ready, phases) = preview_warm::prepare_measured(
            runtime.clone(),
            ranked,
            Instant::now() + EVENT_HANG_GUARD,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
        if let Some(cold) = cold {
            eprintln!(
                "cold_prepare_peak={} cold_prepare_us={}",
                cold.read().peak,
                started.elapsed().as_micros(),
            );
        }
        assert!(ready);
        assert_eq!(
            phases.request_replays, 1,
            "seed the same shape as an ordinary replay"
        );
        let expected = runtime
            .restart_shapes
            .for_session(incarnation)
            .get_with_history(&digest, Some(seq))
            .unwrap();
        assert!(registry.stop_and_seal().await);
        Self {
            side: Side {
                dir,
                registry,
                key,
                sent,
            },
            expected,
            candidate,
            seq,
            incarnation,
            digest,
        }
    }

    fn path(&self) -> std::path::PathBuf {
        Kind::Shapes.path(&self.side.dir, &self.candidate.addr.0)
    }

    async fn reopen(&self) -> Arc<StoreRuntime> {
        assert!(self.path().is_file(), "the planned stop saves the shape");
        let registry = registry_at(
            &self.side.dir,
            false,
            Some(&warmable()),
            Vec::new(),
            &self.side.sent,
            Cipher::None,
        )
        .await;
        let runtime = registry.store_runtime().unwrap();
        assert!(runtime
            .restart_shapes
            .for_session(self.incarnation)
            .get(&self.digest)
            .is_none());
        runtime
    }

    fn assert_restored(&self, runtime: &StoreRuntime) {
        assert!(!self.path().exists());
        self.assert_warmed(runtime);
    }

    fn assert_warmed(&self, runtime: &StoreRuntime) {
        let actual = runtime
            .restart_shapes
            .for_session(self.incarnation)
            .get_with_history(&self.digest, Some(self.seq))
            .unwrap();
        assert_eq!(actual.shape, self.expected.shape);
        assert_eq!(
            actual.history.unwrap().render_config.get(),
            self.expected.history.as_ref().unwrap().render_config.get()
        );
    }

    async fn warm(&self, runtime: Arc<StoreRuntime>) -> usize {
        let ranked = rank(&runtime, &self.candidate).await;
        let (ready, phases) = preview_warm::prepare_measured(
            runtime,
            ranked,
            Instant::now() + EVENT_HANG_GUARD,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
        assert!(ready);
        phases.request_replays
    }

    async fn writer(&self, runtime: &StoreRuntime) -> Session<LocalBackend> {
        let candidate = &self.candidate;
        Session::load(
            runtime.backend(candidate.class),
            candidate.addr.clone(),
            &candidate.triple,
            runtime.deployment(),
        )
        .await
        .unwrap()
    }

    async fn attempt(&self, writer: &Session<LocalBackend>) -> Box<Attempt> {
        let Some(Record::Attempt(attempt)) = writer.ledger_record(self.seq).await.unwrap() else {
            panic!("the sent attempt is in the fixture log");
        };
        attempt
    }
}

pub(super) async fn rank(runtime: &Arc<StoreRuntime>, candidate: &Candidate) -> Ranked {
    rank_since(runtime, candidate, 0).await.unwrap()
}

async fn rank_since(
    runtime: &Arc<StoreRuntime>,
    candidate: &Candidate,
    cutoff: u64,
) -> Option<Ranked> {
    preview_warm::rank(
        runtime.clone(),
        Candidate {
            class: candidate.class,
            addr: candidate.addr.clone(),
            key: candidate.key.clone(),
            triple: candidate.triple.clone(),
        },
        cutoff,
        Instant::now() + EVENT_HANG_GUARD,
        &CancellationToken::new(),
    )
    .await
}

#[tokio::test]
async fn planned_restart_warms_shape_without_recorded_request_replay() {
    let seeded = Seeded::new().await;
    let runtime = seeded.reopen().await;
    assert_eq!(seeded.warm(runtime.clone()).await, 0);
    seeded.assert_restored(&runtime);
}

#[test]
fn startup_rank_uses_less_heap_than_a_full_view() {
    assert!(broca_test_support::alloc::installed());
    let group = Group::new();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .on_thread_start(group.joiner())
        .build()
        .unwrap();
    rt.block_on(Box::pin(measure_rank_and_saved_prepare(group)));
}

async fn measure_rank_and_saved_prepare(group: &'static Group) {
    // Measure the larger chat on demand; the default run uses the same workload scaled down.
    let rows = if std::env::var_os("BROCA_MEASURE_RESTART_HEAP").is_some() {
        12_000
    } else {
        400
    };
    let seeded = Seeded::with_history(rows, Some(group)).await;
    let runtime = seeded.reopen().await;
    let candidate = &seeded.candidate;
    let full_peak = {
        let counting = group.start();
        let view = Box::pin(Session::view(
            runtime.backend(candidate.class),
            candidate.addr.clone(),
            &candidate.triple,
            runtime.deployment(),
        ))
        .await
        .unwrap();
        let peak = counting.read().peak;
        drop(view);
        peak
    };
    let counting = group.start();
    let started = Instant::now();
    let ranked = rank(&runtime, candidate).await;
    let rank_us = started.elapsed().as_micros();
    let rank_peak = counting.read().peak;
    drop(counting);
    let counting = group.start();
    let started = Instant::now();
    let (ready, phases) = preview_warm::prepare_measured(
        runtime.clone(),
        ranked,
        Instant::now() + EVENT_HANG_GUARD,
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    let saved_us = started.elapsed().as_micros();
    let saved_peak = counting.read().peak;
    drop(counting);
    eprintln!(
        "rows={rows} full_view_peak={full_peak} rank_peak={rank_peak} rank_us={rank_us} \
         saved_prepare_peak={saved_peak} saved_prepare_us={saved_us}",
    );
    assert!(ready);
    assert_eq!(phases.request_replays, 0, "measure only saved-hit prepare");
    seeded.assert_restored(&runtime);
    assert!(
        rank_peak < full_peak * 9 / 10,
        "ranking peaked at {rank_peak} bytes, a full view at {full_peak}"
    );
}

#[tokio::test]
async fn foreground_send_preview_uses_saved_shape_before_startup_warm() {
    let seeded = Seeded::new().await;
    let runtime = seeded.reopen().await;
    let class = seeded.candidate.class;
    let session = Session::load(
        runtime.backend(class),
        seeded.candidate.addr.clone(),
        &seeded.candidate.triple,
        runtime.deployment(),
    )
    .await
    .unwrap();
    let cipher = session.head().cipher();
    let readers = runtime.clone();
    let mut actor = StoreActor::new(
        seeded.side.key.clone(),
        session,
        Arc::new(executor(vec![], None)),
        Box::new(runtime.parts_for(class, cipher).clone()),
    )
    .with_restart_cache(runtime.state_root(), runtime.restart_shapes.clone())
    .with_deployment_storage(runtime.backend(class), runtime.deployment_shared(), cipher)
    .with_readers(Arc::new(move || readers.backend(class)));
    let last = actor.last_send().await.unwrap().unwrap();
    let mut phases = SendPhases::default();
    actor
        .compare_send_history(&last, 1, &[], None, &mut phases)
        .await;
    assert_eq!(phases.preview.history.comparisons, 1);
    assert_eq!(phases.preview.history.request_replays, 0);
    seeded.assert_restored(&runtime);
}

#[tokio::test]
async fn startup_replays_when_the_saved_shape_has_the_wrong_lineage_position_or_cut() {
    for mismatch in ["lineage", "position", "run", "step", "seq", "digest"] {
        let seeded = Seeded::new().await;
        let runtime = seeded.reopen().await;
        let path = seeded.path();
        let (mut header, mut payload): (_, Value) = files::take_file(&path).unwrap();
        match mismatch {
            "lineage" => header.lineage.push('0'),
            "position" => header.stop_next_seq += 1,
            "run" => payload["run"] = json!("other-run"),
            "step" => payload["step"] = json!(42),
            "seq" => {
                header.seq -= 1;
                header.locator = format!("{}:{}", header.lineage, header.seq);
            }
            "digest" => header.request_body_sha256[0] ^= 0xff,
            _ => unreachable!(),
        }
        files::save(
            &path,
            &header,
            &payload,
            Instant::now() + EVENT_HANG_GUARD,
            |pending| std::fs::rename(pending, &path),
        )
        .unwrap();
        assert_eq!(seeded.warm(runtime.clone()).await, 1, "{mismatch}");
        seeded.assert_restored(&runtime);
    }
}

#[tokio::test]
async fn startup_replays_when_a_seal_puts_the_writable_tail_past_the_saved_stop() {
    let seeded = Seeded::new().await;
    let runtime = seeded.reopen().await;
    let candidate = &seeded.candidate;
    assert_view_witness(&runtime, candidate).await;
    let mut session = seeded.writer(&runtime).await;
    let stop = session.next_seq();
    session.seal(None, crate::actor::epoch_ms()).await.unwrap();
    assert!(session.attempt_position().tail_start > stop);
    drop(session);
    assert_view_witness(&runtime, candidate).await;
    assert_eq!(seeded.warm(runtime.clone()).await, 1);
    seeded.assert_restored(&runtime);
}

async fn assert_view_witness(runtime: &StoreRuntime, candidate: &Candidate) {
    use crate::store_actor::restart_shapes::snapshot;

    // The projection must report the same attempt position even when it retains no records.
    let ledger = Box::pin(StoredLedger::project_at(
        runtime.backend(candidate.class),
        candidate.addr.clone(),
        &candidate.triple,
        runtime.deployment(),
        None,
        |_| None,
        &[],
    ))
    .await
    .unwrap()
    .unwrap();
    let view = Box::pin(Session::view(
        runtime.backend(candidate.class),
        candidate.addr.clone(),
        &candidate.triple,
        runtime.deployment(),
    ))
    .await
    .unwrap();
    assert_eq!(ledger.position(), view.position());
    assert!(snapshot(ledger.attempt_position()) == snapshot(view.attempt_position()));
}

#[tokio::test]
async fn startup_replays_when_the_saved_shape_is_missing() {
    let seeded = Seeded::new().await;
    let runtime = seeded.reopen().await;
    std::fs::remove_file(seeded.path()).unwrap();
    assert_eq!(seeded.warm(runtime.clone()).await, 1);
    seeded.assert_restored(&runtime);
}

#[tokio::test]
async fn startup_rank_uses_the_real_send_and_rejects_a_later_unsent_try_of_its_step() {
    let seeded = Seeded::new().await;
    let runtime = seeded.reopen().await;
    let mut writer = seeded.writer(&runtime).await;
    let attempt = seeded.attempt(&writer).await;
    let sent = attempt.sent_at_ms.unwrap();
    let mut reservation = attempt.clone();
    reservation.sent_at_ms = Some(sent + 1);
    reservation.billing = Some(broca_protocol::json::Json::from_value(
        &json!({"reservation": {"warm": true}}),
    ));
    let mut next = writer
        .find_run_start(&attempt.run_id)
        .await
        .unwrap()
        .unwrap();
    next.run_id = "unsent".into();
    next.ts_ms = Some(sent + 2);
    writer
        .append(
            &[
                Record::Attempt(reservation),
                Record::RunStart(Box::new(next)),
            ],
            true,
        )
        .await
        .unwrap();
    assert!(rank_since(&runtime, &seeded.candidate, sent + 1)
        .await
        .is_none());
    assert_eq!(rank(&runtime, &seeded.candidate).await.sent_at_ms, sent);

    let mut unsent = attempt;
    unsent.sent_at_ms = None;
    unsent.outcome = "error".into();
    writer
        .append(&[Record::Attempt(unsent)], false)
        .await
        .unwrap();
    assert_view_witness(&runtime, &seeded.candidate).await;
    assert!(rank_since(&runtime, &seeded.candidate, 0).await.is_none());
    assert!(
        seeded.path().is_file(),
        "ranking never takes the saved shape"
    );
}

#[tokio::test]
async fn startup_rank_falls_back_to_the_view_for_a_torn_tail() {
    let seeded = Seeded::new().await;
    let runtime = seeded.reopen().await;
    let candidate = &seeded.candidate;
    let mut writer = seeded.writer(&runtime).await;
    let clean = writer.position();
    let mut unsent = seeded.attempt(&writer).await;
    unsent.sent_at_ms = None;
    writer
        .append(&[Record::Attempt(unsent)], false)
        .await
        .unwrap();
    let appended = writer.position();
    drop(writer);
    let backend = runtime.backend(candidate.class);
    let torn_end = clean.len + 40;
    assert!(appended.len > torn_end);
    backend
        .truncate_log(
            &candidate.addr,
            &clean.log,
            torn_end,
            appended.len,
            appended.version,
        )
        .await
        .unwrap();
    let projected = Box::pin(StoredLedger::project_at(
        runtime.backend(candidate.class),
        candidate.addr.clone(),
        &candidate.triple,
        runtime.deployment(),
        None,
        |_| None,
        &[],
    ))
    .await;
    assert!(matches!(projected, Err(SessionError::NeedsRecovery)));
    assert_eq!(
        seeded.warm(runtime.clone()).await,
        1,
        "the torn tail cannot attest to the saved stop"
    );
    assert!(
        seeded.path().is_file(),
        "replay did not take the saved file"
    );
    seeded.assert_warmed(&runtime);
    assert_eq!(
        backend.log_end(&candidate.addr, &clean.log).await.unwrap(),
        torn_end
    );
}
