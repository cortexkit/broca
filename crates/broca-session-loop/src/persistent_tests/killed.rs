//! A process that is killed while a run sleeps in `clock.sleep`: nothing outside the runner is
//! outstanding, so the next process goes on with the run.

use super::*;
use broca_core::seal::SealCause;
use broca_protocol::PauseReason;

/// The next process keeps the sleep's original wake time, waits only for what is left of it, and
/// then answers the clock call behind it and asks the model. A wake time that has passed by then
/// isn't waited for again.
#[tokio::test(start_paused = true)]
async fn a_killed_process_leaves_the_rest_of_the_sleep_to_the_next_one() {
    const WAKES: u64 = T0 + 10_000;
    for restarts in [T0 + 5_000, T0 + 60_000] {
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
        let model = done_model(serde_json::to_value(&frozen).unwrap());
        let backend: &'static MemoryBackend = Box::leak(Box::default());
        let mut parts = MemoryParts::default();
        let tools = StubToolPlane::new();
        let calls = vec![
            sleep_call("s1", 10_000),
            clock_call("c2", persistent::CURR_TIME_TOOL, serde_json::json!({})),
        ];
        let asks = Asks {
            frozen,
            steps: vec![finished(calls, FinishReason::ToolCalls)],
            before: Vec::new(),
            offered: Vec::new(),
        };
        let run = run_on(
            backend,
            &mut parts,
            asks,
            &now,
            Default::default(),
            None,
            (&tools, None),
        );
        let killed = tokio::time::timeout(std::time::Duration::from_millis(100), run).await;
        assert!(killed.is_err(), "the run didn't sleep");

        clock.set(restarts);
        let (address, triple, deployment) = chat();
        let mut session = Session::load(backend, address, &triple, &deployment)
            .await
            .unwrap();
        let seams = seams(&model, &now, (&tools, None));
        let opened = crate::run::seal(&mut session, &parts, &seams, SealCause::CrashOrphan)
            .await
            .unwrap();
        assert_eq!(opened.paused, Some(PauseReason::Restart), "{restarts}");
        let records = session.open_log_records().await.unwrap();
        assert_eq!(sleep_times(&records, "s1"), [(T0, WAKES)]);
        assert!(
            answers(&records, "s1").is_empty(),
            "opening the chat answered the sleep"
        );

        let wakes = restarts.max(WAKES);
        tokio::spawn({
            let clock = clock.clone();
            async move {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                clock.set(wakes);
            }
        });
        let resumed = crate::run::resume(&mut session, &parts, &seams)
            .await
            .unwrap();
        assert_eq!(resumed.reason, RunFinishReason::Completed, "{restarts}");
        let records = session.open_log_records().await.unwrap();
        assert_eq!(sleep_times(&records, "s1"), [(T0, WAKES)]);
        assert_eq!(
            answers(&records, "s1"),
            [persistent::sleep_output(wakes - T0, false)]
        );
        assert_eq!(
            answers(&records, "c2"),
            [persistent::current_time_sentence(wakes)]
        );
        assert_eq!(model.asked.lock().unwrap().len(), 1, "{restarts}");
    }
}
