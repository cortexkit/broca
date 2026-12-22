//! What a run asks of the actor that owns its session, on chats of a thousand to half a million
//! messages. The actor serves nothing else meanwhile, so none of it may grow with the chat: a
//! run's requests may cost what its window costs, never what the sealed history costs.
//!
//! The times are measured on a release build:
//!
//! ```text
//! cargo test --release -p broca-module --lib store_actor::hold_cost -- --ignored --nocapture
//! ```
//!
//! `BROCA_HOLD_SIZES` (default `1000,10000,100000,500000`) lists the chat lengths.

use std::time::{Duration, Instant};

use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::Record;
use broca_session_store::session::Session;
use broca_session_store::synthetic::{with_reasoning, write_long, Long};

use broca_session_loop::writer::Writer;

/// A long chat in memory, written by the store's own writer and sealed as it grew.
pub(crate) struct Chat {
    pub(crate) backend: &'static MemoryBackend,
    pub(crate) session: Session<&'static MemoryBackend>,
}

impl Chat {
    pub(crate) async fn of(long: &Long) -> Self {
        let backend: &'static MemoryBackend = Box::leak(Box::default());
        let mut session = Session::create(
            backend,
            SessionAddr("5e55105e55105e55".into()),
            triple(),
            &deployment(),
            false,
        )
        .await
        .unwrap();
        write_long(&mut session, long, with_reasoning)
            .await
            .unwrap();
        Self { backend, session }
    }

    /// Starts a new run on the chat, so that the writer keeps that run's records in memory and
    /// no longer the ones before it: what the session holds when a run asks for its history.
    pub(crate) async fn start_run(&mut self, run_id: &str) {
        let mut start = self
            .session
            .operations
            .run
            .as_ref()
            .and_then(|run| run.start.clone())
            .expect("the chat's latest run");
        start.run_id = run_id.into();
        self.session
            .append(&[Record::RunStart(Box::new(start))], true)
            .await
            .unwrap();
    }

    /// Closes the chat and loads it again, as broca does after a restart.
    pub(crate) async fn reload(&mut self) {
        self.session = Session::load(
            self.backend,
            self.session.address().clone(),
            &triple(),
            &deployment(),
        )
        .await
        .unwrap();
    }

    /// What `read` costs: its time, and the bytes it fetches from storage.
    pub(crate) async fn cost<T>(
        &self,
        read: impl AsyncFnOnce(&Session<&'static MemoryBackend>) -> T,
    ) -> (T, Cost) {
        let (objects, bytes, log) = (
            self.backend.object_reads(),
            self.backend.object_bytes_read(),
            self.backend.log_bytes_read(),
        );
        let started = Instant::now();
        let value = read(&self.session).await;
        let took = started.elapsed();
        (
            value,
            Cost {
                took,
                objects: self.backend.object_reads() - objects,
                sealed_bytes: self.backend.object_bytes_read() - bytes,
                log_bytes: self.backend.log_bytes_read() - log,
            },
        )
    }
}

/// What one read of a chat cost.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Cost {
    pub(crate) took: Duration,
    pub(crate) objects: usize,
    pub(crate) sealed_bytes: usize,
    pub(crate) log_bytes: usize,
}

impl std::fmt::Display for Cost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{:>9.2} ms, {:>6} sealed reads of {:>10} bytes, {:>9} log bytes",
            self.took.as_secs_f64() * 1e3,
            self.objects,
            self.sealed_bytes,
            self.log_bytes
        )
    }
}

fn triple() -> SessionTriple {
    SessionTriple {
        project_root: "/synthetic".into(),
        harness: "hold-cost".into(),
        session: "s1".into(),
    }
}

fn deployment() -> DeploymentKey {
    DeploymentKey::new(1, &[7; 32])
}

fn sizes() -> Vec<usize> {
    std::env::var("BROCA_HOLD_SIZES")
        .unwrap_or_else(|_| "1000,10000,100000,500000".into())
        .split(',')
        .map(|size| size.trim().parse().expect("a chat length"))
        .collect()
}

/// What each request a run makes at its start, or once per step, costs the actor.
#[tokio::test]
#[ignore = "writes chats of up to half a million messages to time what a run's start reads"]
async fn what_a_runs_start_reads_of_a_long_chat() {
    for messages in sizes() {
        let written = Instant::now();
        let mut chat = Chat::of(&Long::new(messages)).await;
        chat.start_run("measured").await;
        eprintln!(
            "\n{messages} messages (window {}), written in {:.1} s",
            chat.session.conversation.placed + 1 - chat.session.conversation.window_start(),
            written.elapsed().as_secs_f64()
        );
        let (walked, cost) = chat
            .cost(async |session| session.ledger_tail_until(|_| false).await.unwrap().len())
            .await;
        eprintln!("  a walk of all {walked} ledger records {cost}");
        for phase in ["open since it was written", "just loaded"] {
            if phase == "just loaded" {
                chat.reload().await;
            }
            let (_, cost) = chat
                .cost(async |session| {
                    let window = session.conversation.window_start();
                    Writer::responses_reasoning_removals(session, "measured", window, None)
                        .await
                        .unwrap()
                })
                .await;
            eprintln!("  responses_reasoning_removals {cost} ({phase})");
        }
        let (_, cost) = chat
            .cost(async |session| Writer::cut_records(session).await.unwrap().len())
            .await;
        eprintln!("  cut_records                  {cost}");
        let (_, cost) = chat
            .cost(async |session| {
                Writer::accepted_send(session, "an-account", 0)
                    .await
                    .unwrap()
            })
            .await;
        eprintln!("  accepted_send (none found)   {cost}");
        let (_, cost) = chat
            .cost(async |session| Writer::open_log_records(session).await.unwrap().len())
            .await;
        eprintln!("  open_log_records             {cost}");
    }
}
