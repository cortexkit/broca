use super::*;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::record::{HarnessFrozen, HarnessThawed};

async fn seed(rig: &Rig, records: &[Record]) {
    assert!(rig.registry.slot_state(&rig.key).is_none());
    let runtime = rig.registry.store_runtime().unwrap();
    let class = runtime.class_of(&rig.key).unwrap().unwrap();
    let mut writer = Session::load(
        LocalBackend::for_state_root(class.store_root(&rig.dir), &rig.dir),
        SessionAddr(broca_core::session_addr(&rig.key)),
        &crate::store_open::triple(&rig.key),
        runtime.deployment(),
    )
    .await
    .unwrap();
    writer.append(records, true).await.unwrap();
    writer.close().await.unwrap();
}

fn freeze() -> Record {
    Record::HarnessFrozen(HarnessFrozen {
        move_id: "move-one".into(),
        request_key: "freeze-one".into(),
    })
}

/// Asks for the freeze's answer again, as the coordinator does: nothing is left to wait for.
async fn assert_idle(rig: &Rig) {
    use crate::harness_move::{MoveAnswer, MoveCaller, MoveRequest};
    let principal = rig.view().await.operations.owner.first_principal.clone();
    let caller = MoveCaller {
        principal: principal.map(|principal| serde_json::from_value(principal).unwrap()),
        scope: broca_protocol::SendScope::Unstamped,
    };
    let request = cortexkit_role_llm_runner::sealed::FreezeRequest::new("move-one", "freeze-one");
    let answer = rig
        .registry
        .route_harness_move(&rig.key, caller, MoveRequest::Freeze(request))
        .await
        .unwrap();
    let MoveAnswer::Freeze(answer) = answer else {
        panic!("a freeze is answered as one")
    };
    assert!(answer.idle, "{answer:?}");
    assert_eq!((answer.queued, answer.paused), (0, None));
}

/// A run that a crash cut while the model answered is sealed at the open and paused for the restart.
/// The freeze doesn't keep it there.
#[tokio::test]
async fn harness_freeze_seals_a_crash_orphan_and_continues_it() {
    let original = Rig::new(Cutting::new(1, partial_reply(), Vec::new())).await;
    original.send_and_hang(request("hello")).await;
    let boot = || Cutting::new(0, Vec::new(), whole_answer());
    let frozen = original.restarted_unready(boot()).await;
    assert!(frozen
        .view()
        .await
        .operations
        .run
        .as_ref()
        .unwrap()
        .paused
        .is_none());
    seed(&frozen, &[freeze()]).await;

    frozen.recover().await;
    frozen.ended().await;
    let ended = frozen.story().await;
    let at = ended.iter().position(|item| item == "pause Restart");
    let at = at.expect("the open sealed the cut run");
    assert_eq!(
        ended[at + 1..][..2],
        ["resumed", "step start 1"],
        "{ended:?}"
    );
    assert_eq!(frozen.status().await["state"], "completed");
    assert_eq!(frozen.provider.sent().len(), 1);
    assert_idle(&frozen).await;

    // The idle answer is the end of it: a process killed now finds nothing to go on with.
    let last = frozen.restarted(boot()).await;
    assert_idle(&last).await;
    assert_eq!(last.story().await, ended);
    assert!(last.provider.sent().is_empty());
    last.stop().await;
    frozen.stop().await;
    original.stop().await;
}

#[tokio::test]
async fn harness_freeze_terminal_crash_seal_accounts_for_a_pending_steer_like_the_control() {
    let first = Rig::new(Cutting::new(1, Vec::new(), Vec::new())).await;
    first.send_and_hang(request("hello")).await;
    first.stop().await;
    let waiting = || Cutting::new(1, Vec::new(), Vec::new());
    let second = first.restarted(waiting()).await;
    second.provider.hung().await;
    second.stop().await;
    let third = second.restarted(waiting()).await;
    third.provider.hung().await;

    let steer = Record::Steer(
        broca_session_loop::queue::steer(
            request("accepted steer before the crash").input,
            Some(1),
            &Default::default(),
            None,
        )
        .unwrap(),
    );
    let boot = || Cutting::new(0, Vec::new(), Vec::new());
    for frozen in [false, true] {
        // The last step was still running. A durable pause at this boundary would park,
        // not enter crash Seal; the earlier cuts make this Seal end rather than pause.
        let rig = third.restarted_unready(boot()).await;
        let mut records = vec![steer.clone()];
        if frozen {
            records.push(freeze());
        }
        seed(&rig, &records).await;
        let view = rig.view().await;
        assert_eq!(
            view.operations.run.as_ref().unwrap().pending_steers.len(),
            1
        );
        assert_eq!(placements(&rig).await, 0);
        let steps = rig
            .story()
            .await
            .iter()
            .filter(|item| item.starts_with("step start "))
            .count();
        rig.recover().await;
        rig.ended().await;
        assert_eq!(placements(&rig).await, 1);
        let after = rig.story().await;
        assert_eq!(
            after
                .iter()
                .filter(|item| item.starts_with("step start "))
                .count(),
            steps
        );
        assert_eq!(after.last().unwrap(), "end Interrupted restart_loop");
        assert!(rig
            .view()
            .await
            .operations
            .run
            .as_ref()
            .unwrap()
            .pending_steers
            .is_empty());
        assert!(rig.provider.sent().is_empty());
        rig.stop().await;

        let reopened = rig.restarted(boot()).await;
        assert_eq!(reopened.story().await, after);
        assert_eq!(placements(&reopened).await, 1);
        assert!(reopened.provider.sent().is_empty());
        reopened.stop().await;
        if frozen {
            let thawed = reopened.restarted_unready(boot()).await;
            seed(
                &thawed,
                &[Record::HarnessThawed(HarnessThawed {
                    move_id: "move-one".into(),
                    request_key: "abort-one".into(),
                })],
            )
            .await;
            thawed.recover().await;
            assert_eq!(thawed.story().await, after);
            assert_eq!(placements(&thawed).await, 1);
            assert!(thawed.provider.sent().is_empty());
            thawed.stop().await;
        }
    }
    third.stop().await;
}

async fn placements(rig: &Rig) -> usize {
    rig.view().await.records_from(0).await.unwrap().iter().filter(|(_, record)| {
        matches!(record, Record::Input(input) if input.run_id == "r1" && serde_json::to_string(&input.message).unwrap().contains("accepted steer before the crash"))
    }).count()
}
