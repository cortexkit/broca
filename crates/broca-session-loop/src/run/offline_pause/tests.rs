//! A restart takes a waiting step back in the very moment in which its wait begins. The provider
//! runs in a task of its own, so its last attempts can arrive just after the run looked for
//! events and just before it looks whether the step waits.

use super::*;
use broca_core::stub_plane::StubToolPlane;
use broca_core::ShutdownSeal;
use broca_protocol::content::ContentBlock;
use broca_protocol::SubmissionRequest;
use broca_session_store::{
    backend::{MemoryBackend, SessionAddr},
    head::SessionTriple,
    keys::{Cipher, DeploymentKey},
    session::Session,
};
use std::future::Future;
use std::sync::Mutex;
use std::task::{Context, Poll, Wake, Waker};

const NOW: u64 = 1_800_000_000_000;

/// An attempt that found no connection.
fn unconnected(ordinal: u32) -> ModelAttempt {
    serde_json::from_value(serde_json::json!({
        "attempt": ordinal, "request_body_len": 5, "request_body_sha256": "aa".repeat(32),
        "response_body_len": 0, "response_body_sha256": "bb".repeat(32),
        "outcome": "connect_failed", "ts_ms": NOW,
    }))
    .unwrap()
}

/// What the provider's side of an open step works with.
type Open = (tokio::sync::mpsc::Sender<NormalizedEvent>, ShutdownSeal);

/// Leaves its steps open for the test to go on with, or answers them.
#[derive(Default)]
struct Provides {
    answers: bool,
    open: Mutex<Option<Open>>,
}

#[async_trait::async_trait]
impl Provider for Provides {
    fn reports_attempt_evidence(&self) -> bool {
        true
    }

    async fn step_with_runtime(
        &self,
        _: StepId,
        _: Arc<CallOptions>,
        runtime: StepRuntime,
    ) -> tokio::sync::mpsc::Receiver<NormalizedEvent> {
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        if self.answers {
            let message = AssistantMessage {
                message_id: broca_protocol::MessageId("m1".into()),
                content: vec![ContentBlock::Text {
                    text: "done".into(),
                }],
            };
            for event in [
                ProviderControl::AssistantMessage { message },
                ProviderControl::Finished {
                    usage: Usage::default(),
                    finish_reason: FinishReason::Stop,
                    retries_used: 0,
                },
            ] {
                tx.try_send(NormalizedEvent::Control(event)).unwrap();
            }
        } else {
            let seal = runtime.seal.expect("the run gives its step a seal");
            *self.open.lock().unwrap() = Some((tx, seal));
        }
        rx
    }

    async fn step(
        &self,
        _: StepId,
        _: &CallOptions,
    ) -> tokio::sync::mpsc::Receiver<NormalizedEvent> {
        unreachable!("the run calls step_with_runtime")
    }
}

/// A waker that does something once nobody holds it any more.
#[derive(Default)]
struct OnRelease(Mutex<Option<Box<dyn FnOnce() + std::marker::Send>>>);

// `Waker::noop()` can't stand in for it: what the test needs is the drop below.
#[allow(clippy::manual_noop_waker)]
impl Wake for OnRelease {
    // The test polls the run again by itself.
    fn wake(self: Arc<Self>) {}
}

impl Drop for OnRelease {
    fn drop(&mut self) {
        if let Some(act) = self.0.get_mut().unwrap().take() {
            act();
        }
    }
}

fn seams<'a>(
    provider: &'a Provides,
    tools: &'a StubToolPlane,
    bind: &BindIdentity,
    stop: CancellationToken,
) -> Seams<'a, Provides, StubToolPlane> {
    Seams {
        ordered: None,
        steer_yields: None,
        provider,
        tools,
        bind: bind.clone(),
        out: None,
        cancel: Default::default(),
        stop,
        held: None,
        approval: &broca_core::capability::AllowAll,
        hook_plane: None,
        now_ms: &|| NOW,
        session_address: None,
        compaction_plane: None,
        compaction_session: None,
        compaction_changes: false,
        keep_warm: None,
        account_reports: None,
        max_same_account_wait: Default::default(),
        auth_selection: None,
        step_progress: None,
        accepting_drain: Some(Default::default()),
        model_call_ready: None,
        shutdown_seal: Some(ShutdownSeal::default().waiting_out_outages()),
        pause_for_auth_at_start: None,
        account_continue: None,
    }
}

#[tokio::test]
async fn attempts_handed_over_as_the_restart_takes_the_step_back_are_stored_once() {
    let backend = MemoryBackend::default();
    let address = || SessionAddr("5e55105e55105e55".into());
    let triple = SessionTriple {
        project_root: "/synthetic".into(),
        harness: "offline".into(),
        session: "s1".into(),
    };
    let bind = BindIdentity::new("/synthetic", "offline", "s1");
    let key = DeploymentKey::new(1, &[7; 32]).creating(Cipher::None);
    let mut session = Session::create(&backend, address(), triple.clone(), &key, false)
        .await
        .unwrap();
    let mut parts = crate::parts::MemoryParts::default();
    let tools = StubToolPlane::new();
    let offline = Provides::default();
    let request: SubmissionRequest = serde_json::from_value(serde_json::json!({
        "model": {"provider_module_id": "stub", "model_id": "m"},
        "input": [{"role": "user", "content": [{"type": "text", "text": "hello"}]}],
    }))
    .unwrap();
    let mut request = broca_core::RunRequest::from_submission(
        request,
        broca_protocol::RunId("r1".into()),
        bind.clone(),
        broca_protocol::SubmissionId(String::new()),
    );
    let control = broca_core::RunControl {
        cancel: Some(Default::default()),
        ..Default::default()
    };
    let admission = crate::admit::admission(
        &mut request,
        &control,
        &offline,
        Writer::operations(&session),
        Some(NOW),
    )
    .unwrap();
    let stop = CancellationToken::new();
    let first = seams(&offline, &tools, &bind, stop.clone());
    let paused = {
        let run = crate::run::run(&mut session, &mut parts, admission, &first);
        tokio::pin!(run);
        // Each poll has a waker of its own, so everything the run waits on lets go of the last
        // one while it is polled with the next: the cancel first, then the step's events, and
        // last the two tokens that announce a restart. When the last one lets go, the run has
        // looked for events in this poll and hasn't looked yet whether the step waits.
        let mut acts = Arc::new(OnRelease::default());
        let mut handed_over = false;
        let mut polls = 0;
        loop {
            let waker = Waker::from(Arc::clone(&acts));
            let polled = run.as_mut().poll(&mut Context::from_waker(&waker));
            drop(waker);
            if let Poll::Ready(ended) = polled {
                break ended.unwrap();
            }
            polls += 1;
            assert!(polls < 1_000, "the restart doesn't take the step back");
            let next = Arc::new(OnRelease::default());
            if let Some((events, seal)) = offline.open.lock().unwrap().clone() {
                if !handed_over {
                    handed_over = true;
                    *acts.0.lock().unwrap() = Some(Box::new(move || {
                        for ordinal in 0..2 {
                            let attempt = unconnected(ordinal);
                            let _ = events.try_send(NormalizedEvent::Control(
                                ProviderControl::AttemptFinished { attempt },
                            ));
                        }
                        seal.set_waits_unsent(true);
                    }));
                    stop.cancel();
                }
            }
            acts = next;
            tokio::task::yield_now().await;
        }
    };
    assert_eq!(paused.paused, Some(PauseReason::Restart));
    drop(session);

    let mut session = Session::load(&backend, address(), &triple, &key)
        .await
        .unwrap();
    let online = Provides {
        answers: true,
        ..Default::default()
    };
    let second = seams(&online, &tools, &bind, Default::default());
    let ended = resume(&mut session, &parts, &second).await.unwrap();
    assert_eq!(ended.reason, RunFinishReason::Completed);
    let records = session.open_log_records().await.unwrap();
    let stored: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::Attempt(attempt) => Some((attempt.attempt, attempt.outcome.as_str())),
            _ => None,
        })
        .collect();
    assert_eq!(
        stored,
        [(0, "connect_failed"), (1, "connect_failed")],
        "attempts that arrived just before the step was taken back are lost or doubled"
    );
}
