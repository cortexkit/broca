//! Which end a run gets when, at one step boundary, its model list is gone and it is also
//! cancelled or its runner restarts: the cancel and the restart win.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use broca_core::provider::StubProvider;
use broca_core::stub_plane::{StubReply, StubToolPlane};
use broca_protocol::content::{AssistantMessage, ContentBlock, FinishReason};
use broca_protocol::{BindIdentity, MessageId, RunId, SubmissionRequest};
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::session::Session;
use tokio::sync::Notify;

use super::*;
use crate::parts::MemoryParts;

fn gone() -> ProviderError {
    serde_json::from_value(json!({
        "class": "transient",
        "message": "The model list was withdrawn. The next request was not sent.",
        "provider_code": "catalog_withdrawn",
    }))
    .unwrap()
}

/// A model list that may be used for the run's first step and is gone after it.
#[derive(Default)]
struct List {
    boundaries: AtomicUsize,
    /// Notified once the run waits for the refusal.
    asked: Notify,
    /// The refusal comes when this is notified, or at once without it.
    answer: Option<Notify>,
    answered: AtomicBool,
}

#[async_trait::async_trait]
impl ModelCallReady for List {
    async fn ready(&self) -> Result<(), ProviderError> {
        Ok(())
    }

    async fn may_start_step(&self) -> Result<(), ProviderError> {
        if self.boundaries.fetch_add(1, Ordering::SeqCst) == 0 {
            return Ok(());
        }
        self.asked.notify_one();
        if let Some(answer) = &self.answer {
            answer.notified().await;
        }
        self.answered.store(true, Ordering::SeqCst);
        Err(gone())
    }
}

/// What the run is told from outside.
#[derive(Clone, Default)]
struct Signals {
    cancel: CancellationToken,
    stop: CancellationToken,
    drain: CancellationToken,
}

/// A session whose model calls one tool in its first step and has nothing to say after it.
struct Rig {
    session: Session<MemoryBackend>,
    parts: MemoryParts,
    provider: StubProvider,
}

impl Rig {
    async fn new() -> Self {
        let triple = SessionTriple {
            project_root: "/project".into(),
            harness: "test".into(),
            session: "s".into(),
        };
        let key = DeploymentKey::new(1, &[7; 32]);
        let session = Session::create(
            MemoryBackend::default(),
            SessionAddr("0123456789abcdef".into()),
            triple,
            &key,
            false,
        );
        let call = ToolCall {
            thought_signature: None,
            provider_state: None,
            tool_call_id: ToolCallId("call".into()),
            tool_name: "read".into(),
            input: json!({}).into(),
        };
        let step = vec![
            NormalizedEvent::Control(ProviderControl::AssistantMessage {
                message: AssistantMessage {
                    message_id: MessageId("m".into()),
                    content: vec![ContentBlock::ToolCall(call)],
                },
            }),
            NormalizedEvent::Control(ProviderControl::Finished {
                usage: Usage::default(),
                finish_reason: FinishReason::ToolCalls,
                retries_used: 0,
            }),
        ];
        let config = broca_provider::families::openai_chat_frozen_config("m");
        Self {
            session: session.await.unwrap(),
            parts: MemoryParts::default(),
            provider: StubProvider::new(vec![step])
                .with_render_config(serde_json::to_value(config).unwrap()),
        }
    }

    /// Starts the run, or resumes it when it was started before. `in_tool` is signalled while
    /// its tool runs.
    async fn go(
        &mut self,
        list: &Arc<List>,
        signals: Signals,
        in_tool: Option<CancellationToken>,
    ) -> Finished {
        let bind = BindIdentity::new("/project", "test", "s");
        let tools = StubToolPlane::new().with_tool("read", move |_| {
            if let Some(signal) = &in_tool {
                signal.cancel();
            }
            StubReply::ExecError("no such file".into())
        });
        let now = || 1_800_000_000_000;
        let seams = Seams {
            ordered: None,
            steer_yields: None,
            provider: &self.provider,
            tools: &tools,
            bind: bind.clone(),
            out: None,
            cancel: signals.cancel,
            stop: signals.stop,
            held: None,
            approval: &broca_core::capability::AllowAll,
            hook_plane: None,
            now_ms: &now,
            session_address: None,
            compaction_plane: None,
            compaction_session: None,
            compaction_changes: false,
            keep_warm: None,
            account_reports: None,
            max_same_account_wait: Default::default(),
            auth_selection: None,
            step_progress: None,
            accepting_drain: Some(signals.drain),
            model_call_ready: Some(list.clone()),
            shutdown_seal: None,
            pause_for_auth_at_start: None,
            account_continue: None,
        };
        if self.session.operations().run.is_some() {
            return resume(&mut self.session, &self.parts, &seams)
                .await
                .unwrap();
        }
        let request: SubmissionRequest = serde_json::from_value(json!({
            "model": {"provider_module_id": "stub", "model_id": "m"},
            "input": [{"role": "user", "content": [{"type": "text", "text": "hello"}]}],
            "tools": [{"name": "read", "description": "", "input_schema": {"type": "object"}}],
            "policy_allowed": ["read"],
            "stop_when": [{"type": "step_count", "n": 50}],
        }))
        .unwrap();
        let mut request = broca_core::RunRequest::from_submission(
            request,
            RunId("r1".into()),
            bind,
            broca_protocol::SubmissionId(String::new()),
        );
        let control = broca_core::RunControl {
            cancel: Some(Default::default()),
            ..Default::default()
        };
        let operations = Writer::operations(&self.session);
        let admission =
            crate::admit::admission(&mut request, &control, &self.provider, operations, Some(1));
        let admission = admission.unwrap();
        run(&mut self.session, &mut self.parts, admission, &seams)
            .await
            .unwrap()
    }

    /// The run's end, if it has one, after checking that no second step was started or sent.
    async fn end(&self) -> Option<RunEnd> {
        assert_eq!(self.provider.calls().len(), 1);
        let (mut steps, mut end) = (0, None);
        for (_, record) in self.session.open_log_records().await.unwrap() {
            match record {
                Record::StepStart(_) => steps += 1,
                Record::RunEnd(ended) => end = Some(ended),
                _ => {}
            }
        }
        assert_eq!(steps, 1);
        end
    }
}

fn assert_paused_for_the_restart(finished: &Finished, end: Option<RunEnd>) {
    assert_eq!(finished.paused, Some(PauseReason::Restart));
    assert!(end.is_none(), "{end:?}");
}

/// A cancel or a stop that comes while the run waits to hear about its list drops the question.
/// The run ends cancelled, or pauses for the restart, before any answer.
#[tokio::test]
async fn a_cancel_or_a_stop_drops_a_list_check_that_is_still_waiting() {
    for stops in [false, true] {
        let mut rig = Rig::new().await;
        let list = Arc::new(List {
            answer: Some(Notify::new()),
            ..Default::default()
        });
        let signals = Signals::default();
        let signal = match stops {
            true => signals.stop.clone(),
            false => signals.cancel.clone(),
        };
        let told = async {
            list.asked.notified().await;
            signal.cancel();
            // The run hears the signal here. A run that ignores it gets the refusal next.
            tokio::task::yield_now().await;
            list.answer.as_ref().unwrap().notify_one();
        };
        let (finished, ()) = tokio::join!(rig.go(&list, signals, None), told);
        let answered = list.answered.load(Ordering::SeqCst);
        assert!(!answered, "stops {stops}: the check was waited for");
        let end = rig.end().await;
        if stops {
            assert_paused_for_the_restart(&finished, end);
        } else {
            let end = end.unwrap();
            assert_eq!(end.reason, RunFinishReason::Cancelled);
            assert!(end.error.is_none(), "{end:?}");
        }
    }
}

/// A run whose runner drains for a restart pauses at the boundary without asking about its list.
/// It is asked about after the restart, and the run then ends for it.
#[tokio::test]
async fn a_draining_runner_pauses_a_run_whose_list_is_gone_and_the_restart_ends_it() {
    let mut rig = Rig::new().await;
    let list = Arc::new(List::default());
    let signals = Signals::default();
    let drain = signals.drain.clone();
    let finished = rig.go(&list, signals, Some(drain)).await;
    assert_paused_for_the_restart(&finished, rig.end().await);
    assert_eq!(list.boundaries.load(Ordering::SeqCst), 1);

    rig.go(&list, Signals::default(), None).await;
    let end = rig.end().await.unwrap();
    assert_eq!(end.reason, RunFinishReason::Error);
    let error = end.error.unwrap().parse();
    assert_eq!(error["provider_code"], "catalog_withdrawn", "{error}");
}
