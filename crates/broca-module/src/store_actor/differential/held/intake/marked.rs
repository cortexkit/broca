use super::*;
use crate::held_slots::{HeldIntake, HeldIntakeDecision, HELD_UNTIL_RESTART};
use crate::late_results_store::Disposition;
use broca_session_store::{
    backend::SessionAddr,
    record::{HarnessHeldResult, Record},
    session::Session,
};

fn result() -> ToolResult {
    ToolResult {
        tool_call_id: ToolCallId("c1".into()),
        output: ToolOutput::Text {
            text: "late answer".into(),
        },
        cut: None,
        provider_error_code: None,
        refused: false,
        is_error: false,
    }
}

async fn history(side: &Side, key: &BindIdentity) -> Vec<(u64, Record)> {
    side.registry
        .store_runtime()
        .unwrap()
        .current_view(key)
        .await
        .unwrap()
        .unwrap()
        .ledger_tail_until(|record| matches!(record, Record::RunStart(_)))
        .await
        .unwrap()
        .into_iter()
        .filter(|(_, record)| !matches!(record, Record::WriterOpened(_)))
        .collect()
}

async fn seed_marked(side: &Side, saved: bool) -> LateResultRegistration {
    let runtime = side.registry.store_runtime().unwrap();
    let class = runtime.class_of(&side.key).unwrap().unwrap();
    let key = BindIdentity::new(&side.key.project_root, &side.key.harness, "marked-hold");
    let addr = SessionAddr(broca_core::session_addr(&key));
    let call_key = format!("{}:11", addr.0);
    let mut stored = Session::create(
        runtime.backend(class),
        addr,
        crate::store_open::triple(&key),
        runtime.deployment(),
        false,
    )
    .await
    .unwrap();
    let mut ledger = history(side, &side.key).await;
    ledger.reverse();
    let mut hold = None;
    for (_, mut record) in ledger {
        match &mut record {
            Record::RunStart(start) => start.refuse_spend_limit = Some(true),
            Record::ToolIntent(intent) => intent.call_key = Some(call_key.clone()),
            Record::ToolHeld(held) => {
                held.call_key = call_key.clone();
                hold = Some(held.clone());
            }
            _ => {}
        }
        stored.append(&[record], true).await.unwrap();
    }
    let held = hold.unwrap();
    if saved {
        use super::super::harness_freeze::{freeze, thaw};
        stored.append(&[freeze()], true).await.unwrap();
        stored.require_saved_held_result().await.unwrap();
        stored
            .append(
                &[Record::HarnessHeldResult(Arc::new(HarnessHeldResult {
                    run_id: "r1".into(),
                    batch_id: held.batch_id,
                    tool_call_id: held.tool_call_id,
                    module: held.module.clone(),
                    call_key: call_key.clone(),
                    event_id: "event-1".into(),
                    result: result(),
                    hooked: None,
                    media: Vec::new(),
                }))],
                true,
            )
            .await
            .unwrap();
        stored.append(&[thaw()], true).await.unwrap();
    }
    stored.close().await.unwrap();
    LateResultRegistration {
        lineage: call_key.rsplit_once(':').unwrap().0.into(),
        call_key,
        module: held.module,
        bind: key,
        scope: None,
        routed: false,
    }
}

async fn deliver(
    side: &Side,
    registration: &LateResultRegistration,
) -> Result<HeldIntakeDecision, String> {
    side.registry
        .route_held_result(HeldIntake {
            registration: registration.clone(),
            slots: side.executor.slots.clone(),
            tool_call_id: ToolCallId("c1".into()),
            event_id: "event-1".into(),
            result: Some(result().into()),
        })
        .await
}

#[tokio::test]
async fn marked_late_results_pin_only_the_marked_call_on_the_provider_feed() {
    use crate::store_actor::tests::{read_step, text_step};
    let side = Side::new(
        true,
        Cipher::None,
        vec![read_step("m1"), text_step("m2", "done")],
    )
    .await;
    side.send().await;
    side.idle().await;
    let marked = seed_marked(&side, false).await;
    let before = history(&side, &marked.bind).await.len();
    assert!(matches!(deliver(&side, &marked).await, Err(reason) if reason == HELD_UNTIL_RESTART));

    let rig = Intake::new(&side).await;
    rig.store
        .register_group(std::slice::from_ref(&marked))
        .await
        .unwrap();
    let (held, ordinary) = {
        let mut entries = rig.feed.entries.lock().unwrap();
        entries[0].call_key.clone_from(&marked.call_key);
        (
            entries[0].intake_key("tools"),
            entries[1].intake_key("tools"),
        )
    };
    for _ in 0..2 {
        tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, rig.tick())
            .await
            .unwrap();
        assert_eq!(rig.acks(), 0, "the provider cannot drop the pinned entry");
        assert_eq!(rig.store.receipt(&held).unwrap(), None);
        assert_eq!(
            rig.store.receipt(&ordinary).unwrap(),
            Some(Disposition::Delivered)
        );
        assert_eq!(rig.stuck(), 0, "the held entry is not a failed delivery");
    }
    let still_offered = rig.feed.pull("tools", None, None).await.unwrap();
    assert!(still_offered
        .entries
        .iter()
        .any(|entry| entry.intake_key("tools") == held));
    side.idle().await;
    assert_eq!(side.result().await["state"], "completed");
    assert_eq!(side.executor.provider.inner.calls().len(), 2);
    assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 1);
    assert_eq!(history(&side, &marked.bind).await.len(), before);
    assert!(side.registry.stop_and_seal().await);
}

#[tokio::test]
async fn marked_late_results_confirm_saved_result_without_waking_run() {
    let side = Side::new(
        true,
        Cipher::XChaCha20Poly1305,
        vec![crate::store_actor::tests::read_step("m1")],
    )
    .await;
    side.send().await;
    side.idle().await;
    let marked = seed_marked(&side, true).await;
    let before = history(&side, &marked.bind).await.len();
    assert!(matches!(
        deliver(&side, &marked).await,
        Ok(HeldIntakeDecision::Saved)
    ));
    let status = side
        .registry
        .run_status(&marked.bind, RunId("r1".into()))
        .await
        .unwrap();
    assert_eq!(serde_json::to_value(status).unwrap()["state"], "active");
    assert_eq!(history(&side, &marked.bind).await.len(), before);
    assert_eq!(
        side.executor.saved_resume_attempts.load(Ordering::SeqCst),
        0
    );
    assert_eq!(side.executor.provider.inner.calls().len(), 1);
    assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 1);
    assert!(side.registry.stop_and_seal().await);
}
