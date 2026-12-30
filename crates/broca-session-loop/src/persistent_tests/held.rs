//! A `clock.sleep` in the same reply as a call whose provider holds it and answers later.

use super::*;
use broca_core::tool_plane::{
    BatchCtx, DispatchKey, DispatchResult, ProviderHeldLifecycle, ProviderHeldReply, ToolPlane,
    ToolPlaneError,
};
use broca_core::ToolManifest;
use broca_protocol::content::{ToolOutput, ToolResult};
use broca_protocol::PauseReason;

/// The provider of `read`: it confirms every call as held, and never answers on the call itself.
struct Holding;

#[async_trait]
impl ToolPlane for Holding {
    async fn batch_started(
        &self,
        _: &BatchCtx,
        _: &[ToolCall],
        _: &ToolManifest,
    ) -> Result<(), ToolPlaneError> {
        Ok(())
    }

    async fn dispatch(&self, _: &BatchCtx, call: &ToolCall) -> DispatchResult {
        panic!("{} was sent without its key", call.tool_call_id.0)
    }

    async fn dispatch_keyed(
        &self,
        _: &BatchCtx,
        call: &ToolCall,
        key: DispatchKey<'_>,
    ) -> DispatchResult {
        let held = ProviderHeldReply {
            tool_call_id: call.tool_call_id.clone(),
            call_key: key.call_key.into(),
            module: "provider".into(),
            reason: "running".into(),
            detail_digest: None,
        };
        let recorder = key.held_recorder.expect("the batch records holds");
        recorder.sync_held(&held).await.unwrap();
        std::future::pending().await
    }

    async fn batch_finished(&self, _: &BatchCtx) -> Result<(), ToolPlaneError> {
        Ok(())
    }
}

/// Hands over the held call's late result, and moves the clock to `T0` + 60 s when it hears that
/// the result is stored: every time recorded later is at least that.
struct Late(TestClock);

#[async_trait]
impl ProviderHeldLifecycle for Late {
    async fn wait(&self, _: &BatchCtx, call: &ToolCall, _: &ProviderHeldReply) -> DispatchResult {
        DispatchResult::Completed(
            ToolResult {
                tool_call_id: call.tool_call_id.clone(),
                output: ToolOutput::Text {
                    text: "late".into(),
                },
                cut: None,
                provider_error_code: None,
                refused: false,
                is_error: false,
            }
            .into(),
        )
    }

    async fn terminal_synced(&self, _: &BatchCtx, _: &ToolCallId) {
        self.0.set(T0 + 60_000);
    }
}

/// While a provider holds a call, a sleep beside it doesn't start: the run pauses for the result.
/// The result is stored and acknowledged when it comes, and the sleep then runs its full length.
#[tokio::test(start_paused = true)]
async fn a_sleep_waits_for_the_late_result_of_a_held_call() {
    for mode in ["parallel", "sequential"] {
        let clock = TestClock::at(T0);
        let now = {
            let clock = clock.clone();
            move || clock.now()
        };
        let mut frozen = broca_provider::families::openai_responses_chatgpt_frozen_config("m");
        assert!(persistent::freeze(
            &mut frozen,
            persistent::PersistentReasoning::Chatgpt(chatgpt_mode(T0))
        ));
        let render_config = serde_json::to_value(&frozen).unwrap();
        let backend: &'static MemoryBackend = Box::leak(Box::default());
        let mut parts = MemoryParts::default();
        let calls = vec![
            read_call("c1"),
            sleep_call("s2", 3_600_000),
            clock_call("c3", persistent::CURR_TIME_TOOL, serde_json::json!({})),
        ];
        let asks = Asks {
            frozen,
            steps: vec![finished(calls, FinishReason::ToolCalls)],
            before: Vec::new(),
            offered: vec![serde_json::json!({
                "name": "read", "description": "", "execution_mode": mode,
                "input_schema": {"type": "object"},
            })],
        };
        let run = run_on(
            backend,
            &mut parts,
            asks,
            &now,
            Default::default(),
            None,
            (&Holding, None),
        );
        // The clock stands still, so a sleep that started here would never end.
        let (mut session, _, ended, _) =
            broca_test_support::wait_for("the run pauses for the held call", run, || mode.into())
                .await;
        assert_eq!(ended.paused, Some(PauseReason::ToolHeld), "{mode}");
        let records = session.open_log_records().await.unwrap();
        assert!(
            sleep_times(&records, "s2").is_empty(),
            "{mode}: the sleep started"
        );

        let late = Late(clock.clone());
        let ticker = tokio::spawn({
            let clock = clock.clone();
            async move {
                loop {
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    if clock.now() > T0 {
                        clock.set(clock.now() + 600_000);
                    }
                }
            }
        });
        let model = done_model(render_config);
        let seams = seams(&model, &now, (&Holding, Some(&late)));
        let resumed = crate::run::resume(&mut session, &parts, &seams)
            .await
            .unwrap();
        ticker.abort();
        assert_eq!(resumed.reason, RunFinishReason::Completed, "{mode}");
        let records = session.open_log_records().await.unwrap();
        assert_eq!(answers(&records, "c1"), ["late"], "{mode}");
        let [(started, wakes)] = sleep_times(&records, "s2")[..] else {
            panic!("{mode}: one intent for the sleep")
        };
        assert!(
            started >= T0 + 60_000,
            "{mode}: the sleep started before the held call's result was acknowledged"
        );
        assert_eq!(wakes - started, 3_600_000, "{mode}");
        let order: Vec<String> = records
            .iter()
            .filter_map(|(_, record)| match record {
                Record::ToolReply(reply) => Some(reply.result.tool_call_id.0.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(order, ["c1", "s2", "c3"], "{mode}");
    }
}
