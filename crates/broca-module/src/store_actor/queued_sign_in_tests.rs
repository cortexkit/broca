//! A queued persistent send whose ChatGPT sign-in isn't usable yet keeps its place in the queue,
//! as a run paused for a sign-in holds it, and is tried again at the next drain.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use tokio::sync::{mpsc, Notify};

use super::tests::{self, executor, idle, request, send, send_with, text_step, texts};
use crate::actor::SendKey;
use crate::session_cmd::SendOutcome;
use broca_session_loop::writer::Writer as _;

/// Runs every job on the loop executor, except that it refuses the first `refusals` runs whose
/// send names a reasoning mode as awaiting a sign-in, before their start, as admission does.
struct SignedOut {
    inner: tests::LoopExecutor,
    refusals: usize,
    tried: AtomicUsize,
}

#[async_trait::async_trait]
impl crate::executor::RunExecutor for SignedOut {
    async fn execute_on_store(
        &self,
        job: crate::executor::StoreRunJob,
        out: mpsc::Sender<broca_core::OutputEvent>,
    ) -> crate::executor::StoreRunEnd {
        if job.req.reasoning_mode.is_some()
            && self.tried.fetch_add(1, Ordering::SeqCst) < self.refusals
        {
            return crate::executor::StoreRunEnd {
                parts: job.parts,
                result: Err(crate::executor::StoreRunError::Admission(
                    broca_core::RunError::ReasoningModeRefused(
                        broca_core::run::ReasoningModeRefusal {
                            model: "openai/gpt-6.3-astra".into(),
                            reason: "no usable ChatGPT sign-in yet".into(),
                            kind: broca_core::run::ReasoningModeRefusalKind::AwaitingSignIn,
                        },
                    ),
                )),
            };
        }
        self.inner.execute_on_store(job, out).await
    }
}

#[tokio::test]
async fn a_queued_persistent_send_keeps_its_place_until_the_sign_in_works() {
    let gate = Arc::new(Notify::new());
    let executor = Arc::new(SignedOut {
        inner: executor(
            vec![
                text_step("a1", "first done"),
                text_step("a2", "persistent done"),
                text_step("a3", "third done"),
                text_step("a4", "fourth done"),
            ],
            Some(Arc::clone(&gate)),
        ),
        refusals: 1,
        tried: AtomicUsize::new(0),
    });
    let backend: &'static broca_session_store::backend::MemoryBackend = Box::leak(Box::default());
    let session = broca_session_store::session::Session::create(
        backend,
        broca_session_store::backend::SessionAddr(tests::ADDR.into()),
        tests::triple(),
        &tests::deployment(),
        false,
    )
    .await
    .unwrap();
    let actor = super::StoreActor::new(
        tests::bind(),
        session,
        executor.clone(),
        Box::new(broca_session_loop::parts::MemoryParts::default()),
    )
    .with_readers(Arc::new(move || backend));
    let (sender, receive) = mpsc::unbounded_channel();
    let served = tokio::spawn(actor.serve(receive));
    let commands = tests::Commands::over(sender, backend);
    assert!(matches!(
        send(&commands, "r1", "first").await,
        SendOutcome::Active { .. }
    ));
    let mut persistent = request("persistent");
    persistent.reasoning_mode = Some(broca_protocol::reasoning_mode::ReasoningMode::Persistent);
    assert!(matches!(
        send_with(&commands, "r2", persistent, SendKey::Minted).await,
        SendOutcome::Pending { .. }
    ));
    assert!(matches!(
        send(&commands, "r3", "third").await,
        SendOutcome::Pending { .. }
    ));
    // Every model step waits on the gate; open it for the rest of the test.
    let opener = tokio::spawn({
        let gate = Arc::clone(&gate);
        async move {
            loop {
                gate.notify_one();
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        }
    });
    idle(&commands).await;
    // The first run ended; the persistent send was refused once and nothing drained past it.
    assert_eq!(executor.tried.load(Ordering::SeqCst), 1);
    // A new send is the next drain: the persistent send runs first, then the rest in order.
    assert!(matches!(
        send(&commands, "r4", "fourth").await,
        SendOutcome::Pending { .. }
    ));
    idle(&commands).await;
    opener.abort();
    drop(commands);
    let session = served.await.unwrap();
    assert_eq!(
        texts(&session).await,
        [
            "first",
            "first done",
            "persistent",
            "persistent done",
            "third",
            "third done",
            "fourth",
            "fourth done"
        ]
    );
    assert!(session.operations().queue.is_empty());
}
