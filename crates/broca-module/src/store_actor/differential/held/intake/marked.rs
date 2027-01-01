use super::*;
use crate::held_slots::{HeldIntake, HeldIntakeDecision};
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
async fn marked_late_results_resume_the_marked_run_without_pinning_the_provider_feed() {
    use crate::store_actor::tests::{read_step, text_step};
    let side = Side::new(
        true,
        Cipher::None,
        vec![
            read_step("m1"),
            text_step("m2", "done"),
            text_step("m3", "done"),
        ],
    )
    .await;
    side.send().await;
    side.idle().await;
    let marked = seed_marked(&side, false).await;
    let rig = Intake::new(&side).await;
    rig.store
        .register_group(std::slice::from_ref(&marked))
        .await
        .unwrap();
    rig.feed.entries.lock().unwrap()[0]
        .call_key
        .clone_from(&marked.call_key);
    for _ in 0..2 {
        tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, rig.tick())
            .await
            .unwrap();
        assert_eq!(rig.stuck(), 0);
    }
    assert!(rig.acks() > 0, "the provider can retire both feed entries");
    side.idle().await;
    assert_eq!(side.result().await["state"], "completed");
    broca_test_support::wait_until("the marked run ends after its held result", || async {
        let status = side
            .registry
            .run_status(&marked.bind, RunId("r1".into()))
            .await
            .unwrap();
        (serde_json::to_value(status).unwrap()["state"] == "completed")
            .then_some(())
            .ok_or_else(|| "the run is not complete".to_owned())
    })
    .await;
    assert_eq!(side.executor.provider.inner.calls().len(), 3);
    assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 1);
    assert_eq!(
        history(&side, &marked.bind)
            .await
            .iter()
            .filter(|(_, record)| matches!(record, Record::RunEnd(_)))
            .count(),
        1
    );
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
