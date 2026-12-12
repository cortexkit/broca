//! Whether a send leaves its run no tools by asking for none (`RunControl::send_disabled_tools`),
//! which a persistent-reasoning send is refused for. A plan that offers no tools, or a session's
//! first run that named none, doesn't count.

use std::sync::{Arc, Mutex};

use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::session::Session;
use tokio::sync::mpsc;

use super::tests;
use crate::actor::SendKey;

/// Runs every job on the loop executor and keeps each run's `send_disabled_tools`.
struct Recording {
    inner: tests::LoopExecutor,
    seen: Mutex<Vec<bool>>,
}

#[async_trait::async_trait]
impl crate::executor::RunExecutor for Recording {
    async fn execute_on_store(
        &self,
        job: crate::executor::StoreRunJob,
        out: mpsc::Sender<broca_core::OutputEvent>,
    ) -> crate::executor::StoreRunEnd {
        self.seen
            .lock()
            .unwrap()
            .push(job.control.send_disabled_tools);
        self.inner.execute_on_store(job, out).await
    }
}

/// How the session's first send names its tools.
#[derive(Debug, Clone, Copy)]
enum First {
    /// `tools: []`.
    None,
    /// One tool.
    One,
    /// No `tools` member.
    Omitted,
    /// No `tools` member, under a plan whose manifest offers no tools.
    PlanWithoutTools,
}

/// The `send_disabled_tools` of a session's first run, sent as `first` says, and of a second
/// run whose send leaves its tools out.
async fn disabled(first: First) -> Vec<bool> {
    let executor = Arc::new(Recording {
        inner: tests::executor(
            vec![
                tests::text_step("m1", "done"),
                tests::text_step("m2", "done"),
            ],
            None,
        ),
        seen: Mutex::default(),
    });
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let session = Session::create(
        backend,
        SessionAddr(tests::ADDR.into()),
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
    let (commands, receive) = mpsc::unbounded_channel();
    let served = tokio::spawn(actor.serve(receive));
    let commands = tests::Commands::over(commands, backend);
    let mut request = tests::request("hello");
    match first {
        First::One => {}
        First::None => {
            request.tools = Some(Vec::new());
            request.policy_allowed = Default::default();
        }
        First::Omitted | First::PlanWithoutTools => request = tests::untooled("hello"),
    }
    if let First::PlanWithoutTools = first {
        let mut manifest = tests::plan_manifest("plan-1", serde_json::json!({}));
        manifest.tools = Arc::new(Vec::new());
        tests::send_planned(&commands, "r0", request, "plan-1", Some(manifest)).await;
        tests::idle(&commands).await;
        tests::send_planned(&commands, "r1", tests::untooled("again"), "plan-1", None).await;
    } else {
        tests::send_with(&commands, "r0", request, SendKey::Minted).await;
        tests::idle(&commands).await;
        tests::send_with(&commands, "r1", tests::untooled("again"), SendKey::Minted).await;
    }
    tests::idle(&commands).await;
    drop(commands);
    served.abort();
    let seen = executor.seen.lock().unwrap().clone();
    seen
}

/// `tools: []` disables the run's tools, and a later send that leaves its tools out keeps
/// the session's `[]`.
#[tokio::test]
async fn tools_sent_as_none_disable_the_run_and_the_next() {
    assert_eq!(disabled(First::None).await, [true, true]);
}

/// A session sent tools, or a first send that named none, doesn't ask for none.
#[tokio::test]
async fn named_or_omitted_tools_disable_nothing() {
    assert_eq!(disabled(First::One).await, [false, false]);
    assert_eq!(disabled(First::Omitted).await, [false, false]);
}

/// A plan that offers no tools is not a send asking for none.
#[tokio::test]
async fn a_plan_offering_no_tools_disables_nothing() {
    assert_eq!(disabled(First::PlanWithoutTools).await, [false, false]);
}
