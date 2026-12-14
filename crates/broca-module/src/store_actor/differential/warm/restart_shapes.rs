use super::*;
use serde_json::Value;

use broca_core::request_shape::HeldRequestShape;
use broca_provider::transport::cache_evidence_files::{self as files, Kind};
use broca_session_store::{backend::SessionAddr, session::Session};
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

use broca_test_support::EVENT_HANG_GUARD;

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
        let outcome = registry
            .route_submission_with_order(
                &key,
                RunId("seed".into()),
                req,
                RunKind::FreshOrResume,
                SendKey::Minted,
                false,
                broca_protocol::Delivery::Queue,
                None,
                None,
                None,
                None,
                Some("head".into()),
                false,
                None,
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
        let ranked = rank(&runtime, &candidate).await;
        let (ready, phases) = preview_warm::prepare_measured(
            runtime.clone(),
            ranked,
            Instant::now() + EVENT_HANG_GUARD,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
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
}

async fn rank(runtime: &Arc<StoreRuntime>, candidate: &Candidate) -> Ranked {
    preview_warm::rank(
        runtime.clone(),
        Candidate {
            class: candidate.class,
            addr: candidate.addr.clone(),
            key: candidate.key.clone(),
            triple: candidate.triple.clone(),
        },
        0,
        Instant::now() + EVENT_HANG_GUARD,
        &CancellationToken::new(),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn planned_restart_warms_shape_without_recorded_request_replay() {
    let seeded = Seeded::new().await;
    let runtime = seeded.reopen().await;
    assert_eq!(seeded.warm(runtime.clone()).await, 0);
    seeded.assert_restored(&runtime);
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
    let mut session = Session::load(
        runtime.backend(candidate.class),
        candidate.addr.clone(),
        &candidate.triple,
        runtime.deployment(),
    )
    .await
    .unwrap();
    let stop = session.next_seq();
    session.seal(None, crate::actor::epoch_ms()).await.unwrap();
    assert!(session.attempt_position().tail_start > stop);
    drop(session);
    assert_eq!(seeded.warm(runtime.clone()).await, 1);
    seeded.assert_restored(&runtime);
}
