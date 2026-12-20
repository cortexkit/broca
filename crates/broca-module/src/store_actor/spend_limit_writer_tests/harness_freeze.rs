use super::*;
use broca_session_store::record::{HarnessFrozen, HarnessThawed};

#[tokio::test]
async fn harness_freeze_parks_a_spend_limit_even_when_a_verdict_would_release_it() {
    for frozen in [false, true] {
        let allowance = || answer(Verdict::allow_with_hold("example-hold", RESET + 600_000));
        let mut fixture = Fixture::new(
            &format!("spend-thaw-{frozen}"),
            Lane::Continuation,
            vec![allowance(), allowance()],
        )
        .await;
        fixture.start().await;
        assert_eq!(fixture.count_sends(), 1);
        fixture
            .executor
            .budget
            .release_lookups
            .lock()
            .unwrap()
            .push_back(allowance());
        let before = fixture.executor.budget.requests.lock().unwrap().len();
        let mut fixture = fixture
            .reopen_with(frozen.then(|| {
                Record::HarnessFrozen(HarnessFrozen {
                    move_id: "move-one".into(),
                    request_key: "freeze-one".into(),
                })
            }))
            .await;
        if frozen {
            assert_eq!(fixture.actor.spend_deadline(), None);
            let position = fixture.actor.session.next_seq();
            fixture.tick(START).await;
            assert_eq!(fixture.actor.spend_deadline(), None);
            assert_eq!(fixture.actor.session.next_seq(), position);
            let run = fixture.actor.session.operations().run.as_ref().unwrap();
            assert_eq!(run.paused, Some(broca_protocol::PauseReason::SpendLimit));
            assert!(run.finished.is_none());
            assert_eq!(fixture.count_sends(), 1);
            assert_eq!(
                fixture.executor.budget.requests.lock().unwrap().len(),
                before
            );
            fixture = fixture
                .reopen_with(Some(Record::HarnessThawed(HarnessThawed {
                    move_id: "move-one".into(),
                    request_key: "abort-one".into(),
                })))
                .await;
        }
        assert_eq!(fixture.actor.spend_deadline(), Some(START));
        fixture.tick(START).await;
        assert_eq!(fixture.count_sends(), 2);
        assert_eq!(
            fixture.executor.budget.requests.lock().unwrap().len(),
            before + 1
        );
        let run = fixture.actor.session.operations().run.as_ref().unwrap();
        assert_eq!(run.run_id, RUN);
        assert_eq!(
            run.finished,
            Some(broca_protocol::RunFinishReason::Completed)
        );
        fixture.tick(START).await;
        assert_eq!(fixture.count_sends(), 2);
    }
}
