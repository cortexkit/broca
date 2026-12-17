use super::*;
use crate::run::Admission;
use broca_core::keep_warm::WarmCosts;
use broca_core::keep_warm_wait::{KeepWarmDriver, WarmTick, WarmTiming};
use broca_protocol::request::KeepWarm;

pub(super) type SleepWarming = (KeepWarm, Arc<SleepWarmer>);

#[derive(Default)]
pub(super) struct SleepWarmer {
    seal: broca_core::ShutdownSeal,
    warmed: Mutex<Vec<Vec<u8>>>,
    stopped: Mutex<Vec<String>>,
}

#[async_trait]
impl KeepWarmDriver<Admission> for SleepWarmer {
    fn timing(&self, _: &Admission) -> Result<WarmTiming, String> {
        Ok(WarmTiming::for_ttl(1_000, Some(10)))
    }

    fn last_sent_at_ms(&self) -> Option<u64> {
        self.seal.last_sent().map(|request| request.sent_at_ms)
    }

    fn step_seal(&self) -> Option<broca_core::ShutdownSeal> {
        Some(self.seal.clone())
    }

    fn costs(&self, _: &Admission) -> Result<WarmCosts, String> {
        Ok(WarmCosts {
            warm: 0.5,
            bust: 1.0,
        })
    }

    async fn warm(&self, _: &Admission, _: &RunId) -> WarmTick {
        let request = self.seal.last_sent().expect("a model request to warm");
        self.warmed.lock().unwrap().push(request.bytes().to_vec());
        WarmTick::Sent
    }

    fn note_stop(&self, _: &RunId, reason: &str) {
        self.stopped.lock().unwrap().push(reason.into());
    }
}

#[tokio::test(start_paused = true)]
async fn clock_sleep_warms_the_sleeping_request_until_the_policy_cap() {
    use broca_core::keep_warm::{STOP_BUDGET, STOP_COUNT_CAP};
    use std::time::Duration;

    for (policy, expected, stop) in [
        (KeepWarm::Auto, 2, Some(STOP_BUDGET)),
        (KeepWarm::ToolWaits, 2, Some(STOP_BUDGET)),
        (KeepWarm::Always, 24, Some(STOP_COUNT_CAP)),
        (KeepWarm::Off, 0, None),
    ] {
        let driver = Arc::new(SleepWarmer::default());
        let clock = TestClock::at(T0);
        let now = || clock.now();
        let mut frozen = broca_provider::families::openai_responses_chatgpt_frozen_config("m");
        assert!(persistent::freeze(
            &mut frozen,
            persistent::PersistentReasoning::Chatgpt(chatgpt_mode(T0))
        ));
        let run = run_inner(
            frozen,
            vec![
                finished(vec![sleep_call("s1", 60_000)], FinishReason::ToolCalls),
                finished(
                    vec![ContentBlock::Text {
                        text: "done".into(),
                    }],
                    FinishReason::Stop,
                ),
            ],
            Vec::new(),
            &now,
            Default::default(),
            Some((policy, driver.clone())),
        );
        let (ran, warmed_while_asleep) = tokio::join!(run, async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let count = driver.warmed.lock().unwrap().len();
            clock.set(T0 + 60_000);
            count
        });
        assert_eq!(ran.reason, RunFinishReason::Completed);
        assert_eq!(ran.asked.len(), 2);
        assert_eq!(
            warmed_while_asleep, expected,
            "warms sent before clock.sleep woke"
        );
        assert_eq!(
            *driver.warmed.lock().unwrap(),
            vec![broca_core::render::canonical_request_bytes(&ran.asked[0]); expected],
        );
        assert_eq!(
            *driver.stopped.lock().unwrap(),
            stop.into_iter().collect::<Vec<_>>()
        );
    }
}
