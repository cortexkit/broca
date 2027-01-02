use super::*;
use broca_protocol::{content::ContentBlock, NormalizedEvent, ProviderControl, ToolCallId};
use broca_session_loop::parts::{MemoryParts, SharedParts};

#[tokio::test]
async fn mid_run_model_waits_without_asking_until_routing_can_serve_the_choice() {
    if !crate::model_change::changes_model_in_a_run() {
        return;
    }
    let b = executor(vec![text_step("m3", "accepted answer")], None).provider;
    let routes = Arc::new(Routes {
        grants: true,
        provider: b.clone(),
        asked: Mutex::default(),
        released: Mutex::default(),
        proposed: AtomicU64::default(),
        unavailable_at_step: Some(2),
        wait: Mutex::default(),
    });
    let reached = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mut second = tests::read_step("m2");
    let NormalizedEvent::Control(ProviderControl::AssistantMessage { message }) = &mut second[0]
    else {
        panic!("a read step starts with a tool call");
    };
    let ContentBlock::ToolCall(call) = &mut message.content[0] else {
        panic!("the read step calls a tool");
    };
    call.tool_call_id = ToolCallId("c2".into());
    let mut script = executor(vec![tests::read_step("m1"), second], None);
    script.batch_close_gate = Some((reached.clone(), release.clone()));
    script.model_trial = Some(routes.clone());
    let a = script.provider.clone();
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let (commands, served, backend) = tests::actor_with(script, parts.clone()).await;
    start_following(&commands).await;
    wait_for(&reached).await;
    select_at_step(&commands, backend, &parts, Cipher::None, 1, "other").await;
    release.notify_one();
    wait_for(&reached).await;
    assert_eq!(routes.proposed.load(Ordering::Relaxed), 0);
    assert!(routes.asked.lock().unwrap().is_empty());
    assert_eq!(a.inner.calls().len(), 2);
    assert!(b.inner.calls().is_empty());
    let mut events = subscribe(&commands, true).await;
    release.notify_one();
    outcome(&mut events, true).await;
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, idle(&commands))
        .await
        .unwrap();
    assert_eq!(routes.proposed.load(Ordering::Relaxed), 1);
    assert_eq!(routes.asked.lock().unwrap().len(), 1);
    assert_eq!(a.inner.calls().len(), 2);
    assert_eq!(b.inner.calls().len(), 1);
    drop(commands);
    assert_eq!(
        phases(&served.await.unwrap()).await,
        [
            ModelChangePhase::Asked,
            ModelChangePhase::Sending,
            ModelChangePhase::Done
        ]
    );
}
