use super::*;
use broca_core::provider::CacheEvidencePosition;
use tokio::time::{Duration, Instant};

const BEFORE: u64 = 42;
const STOP: u64 = 47;

struct Fixture {
    source: CacheEvidenceSource,
    digest: String,
    request: PreparedHttpRequest,
    frozen: Arc<FrozenRenderConfig>,
}

impl Fixture {
    fn new(name: &str, media: bool) -> Self {
        let body = if media {
            br#"{"model":"cold-model","input":[{"role":"user","content":[{"type":"input_text","text":"stable"},{"type":"input_image","image_url":"data:image/png;base64,AA=="}]}]}"#.to_vec()
        } else {
            br#"{"model":"cold-model","input":[{"role":"user","content":[{"type":"input_text","text":"stable"}]}]}"#.to_vec()
        };
        let sha256: [u8; 32] = Sha256::digest(&body).into();
        let source = CacheEvidenceSource {
            file: files::Kind::Evidence
                .path(&broca_test_support::scratch_root().join(name), "address"),
            lineage: "lineage".into(),
            incarnation: "incarnation".into(),
            position: Arc::new(Mutex::new(CacheEvidencePosition {
                tail_start: 10,
                next_seq: STOP,
                history_version: 1,
                last_cut: Some((BEFORE, sha256)),
                synced: true,
            })),
        };
        Self {
            source,
            digest: lower_hex(&sha256),
            request: PreparedHttpRequest::from(HttpRequest {
                method: crate::wire::HttpMethod::Post,
                url: "http://synthetic.invalid".into(),
                headers: vec![],
                body,
            }),
            frozen: Arc::new(crate::families::openai_responses_frozen_config(
                "cold-model",
            )),
        }
    }

    fn bind(&mut self, session: &Arc<Session>) {
        session.set_source(self.source.clone());
        self.request.cache_session = Some((Arc::clone(session), Arc::clone(&self.frozen)));
    }

    async fn attempt(&self, ms: u64) -> Option<Box<Value>> {
        Pending::default()
            .finish(
                &self.request,
                &self.digest,
                Some(ms),
                Some("account".into()),
            )
            .await
    }

    async fn save(&mut self) {
        let sessions = Sessions::default();
        let session = sessions.bind(&broca_protocol::BindIdentity::new(
            "/project", "runner", "session",
        ));
        self.bind(&session);
        session.set_view(Some(17));
        assert!(self.attempt(100).await.is_none());
        session.recorded(Some(format!("lineage:{BEFORE}")));
        sessions
            .save(Instant::now() + broca_test_support::EVENT_HANG_GUARD)
            .await;
        assert!(self.source.file.is_file());
    }

    async fn restart(&mut self) -> Option<Box<Value>> {
        let session = Arc::new(Session::default());
        self.bind(&session);
        session.seed_accepted_send(
            "account",
            broca_core::provider::AcceptedSendEvidence::At(100),
        );
        let result = self.attempt(200).await;
        assert_eq!(session.last_accepted_at_ms("account"), Some(100));
        if result.is_some() {
            assert_eq!(
                session.0.lock().unwrap().locator.as_deref(),
                Some("lineage:42")
            );
        }
        assert!(
            !self.source.file.exists(),
            "even an unusable file is consumed"
        );
        assert_eq!(self.attempt(300).await.unwrap()["extends_previous"], true);
        result
    }
}

#[tokio::test]
async fn planned_restart_compares_on_the_first_text_attempt() {
    let mut fixture = Fixture::new("text", false);
    fixture.save().await;
    let evidence = fixture.restart().await.unwrap();
    assert_eq!(evidence["extends_previous"], true);
    assert_eq!(evidence["idle_gap_ms"], 100);
    assert_eq!(evidence["view"]["previous"], 17);
}

#[tokio::test]
async fn planned_restart_compares_even_with_historical_media() {
    let mut fixture = Fixture::new("media", true);
    fixture.save().await;
    let evidence = fixture
        .restart()
        .await
        .expect("historical media must have evidence");
    assert_eq!(evidence["extends_previous"], true);
}

#[tokio::test]
async fn a_crash_without_a_file_gaps_once() {
    let mut fixture = Fixture::new("crash", false);
    // The restart input contains only the position and cache path, not a way to read a log.
    assert!(fixture.restart().await.is_none());
}

#[tokio::test]
async fn restart_rejects_a_mismatched_cut_digest_or_lineage() {
    for (name, change) in ["cut", "digest", "lineage"].into_iter().enumerate() {
        let mut fixture = Fixture::new(change, false);
        fixture.save().await;
        match name {
            0 => {
                fixture
                    .source
                    .position
                    .lock()
                    .unwrap()
                    .last_cut
                    .as_mut()
                    .unwrap()
                    .0 += 1
            }
            1 => {
                fixture
                    .source
                    .position
                    .lock()
                    .unwrap()
                    .last_cut
                    .as_mut()
                    .unwrap()
                    .1[0] ^= 0xff
            }
            2 => fixture.source.lineage = "other".into(),
            _ => unreachable!(),
        }
        assert!(fixture.restart().await.is_none(), "{change}");
    }
}

#[tokio::test]
async fn restart_accepts_an_older_sealed_cut_but_not_a_tail_sealed_since_stop() {
    for tail_start in [STOP, STOP + 1] {
        let mut fixture = Fixture::new(&format!("sealed-{tail_start}"), false);
        fixture.save().await;
        {
            let mut pos = fixture.source.position.lock().unwrap();
            pos.next_seq = STOP + 2;
            pos.tail_start = tail_start;
            pos.last_cut = None;
        }
        assert_eq!(fixture.restart().await.is_some(), tail_start == STOP);
    }
}

#[tokio::test]
async fn an_expired_stop_budget_skips_the_save() {
    let mut fixture = Fixture::new("expired-stop", false);
    let sessions = Sessions::default();
    let session = sessions.bind(&broca_protocol::BindIdentity::new(
        "/project", "runner", "session",
    ));
    fixture.bind(&session);
    assert!(fixture.attempt(100).await.is_none());
    session.recorded(Some(format!("lineage:{BEFORE}")));
    sessions
        .save(Instant::now() - Duration::from_millis(1))
        .await;
    assert!(!fixture.source.file.exists());
    sessions
        .save(Instant::now() + broca_test_support::EVENT_HANG_GUARD)
        .await;
    assert!(
        fixture.source.file.exists(),
        "the same evidence fits a nonzero budget"
    );
}
