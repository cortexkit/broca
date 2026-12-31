use super::super::{
    original::copy,
    repairs::settled::{hold_answer, store_run_setup},
    sealed::{local_part, referring_with_key, source},
};
use super::*;
use broca_session_store::backend::SessionBackend;
use broca_session_store::record::{Record, RestoreBoundary};
use broca_session_store::session::restore::trial_for_replacement;
use broca_session_store::session::{PageDirection, SealedPart};

async fn moving_chat_keeps_moving_part(deployment: impl Fn() -> DeploymentKey) {
    let rig = Rig::new();
    let key = deployment();
    let part = source(&rig, StorageClass::Durable, &key).await;
    let reference = local_part(&part.part);
    let chat = referring_with_key(
        &rig,
        "referrer",
        reference.clone(),
        Residence::Local(()),
        &key,
    )
    .await;
    // A normal move keeps the earlier part in place. Model separate cuts for the two heads.
    freeze(&rig, &part.addr, &key, "part-cut").await;
    freeze(&rig, &chat, &key, CUT).await;
    let read = async |part: &PartRef| {
        SealedPart::open(backend(&rig), &key, part)
            .await
            .unwrap()
            .entries(part.first, PageDirection::Forward, 48)
            .await
            .unwrap()
    };
    let original = read(&part.part).await;
    assert_eq!(original.last().unwrap().ordinal, part.part.through.ordinal);
    let before = files(&rig, &part.addr);
    let mut addresses = [part.addr.clone(), chat.clone()];
    addresses.sort();
    let (result, events) = rig.run(&addresses, deployment()).await;
    let prepared = result.unwrap();
    assert!(matches!(
        prepared.chats[&chat].outcome,
        Outcome::Kept { .. }
    ));
    assert_eq!(prepared.chats[&chat].residence, Residence::Local(()));
    assert_eq!(prepared.chats[&part.addr].outcome, Outcome::Fenced);
    assert_eq!(
        prepared.chats[&part.addr].residence,
        Residence::Moving("part-cut".into())
    );
    assert_eq!(files(&rig, &part.addr), before);
    let reopened = view(&rig, &chat, &key).await;
    assert_eq!(reopened.head().earlier(), [reference]);
    assert_eq!(read(&reopened.head().earlier()[0].part).await, original);
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, Progress::Completed { .. }))
            .collect::<Vec<_>>(),
        [&Progress::Completed { addr: chat }]
    );
}

#[tokio::test]
async fn plain_moving_chat_keeps_moving_earlier_part() {
    moving_chat_keeps_moving_part(plain).await;
}

#[tokio::test]
async fn encrypted_moving_chat_keeps_moving_earlier_part() {
    moving_chat_keeps_moving_part(|| DeploymentKey::new(1, &[7; 32])).await;
}

pub(super) async fn held_fixture(
    rig: &Rig,
    key: &DeploymentKey,
    setup_key: &DeploymentKey,
    hook_needed: bool,
) -> SessionAddr {
    let bind = bind(rig, "held");
    let addr = rig.create(&bind, key).await;
    let backend = backend(rig);
    let setup = store_run_setup(&backend, setup_key).await;
    let mut writer = Session::load(&backend, addr.clone(), &triple(&bind), key)
        .await
        .unwrap();
    hold_answer(&mut writer, setup, hook_needed).await;
    writer.close().await.unwrap();
    addr
}

async fn restored_result<B: SessionBackend>(
    view: &Session<B>,
    start: u64,
) -> (Vec<Record>, Vec<Record>) {
    let prefix = view.open_log_records().await.unwrap();
    let hold = prefix
        .iter()
        .filter(|(_, record)| matches!(record, Record::HarnessHeldResult(_)))
        .map(|(_, record)| record.clone())
        .collect::<Vec<_>>();
    assert_eq!(hold.len(), 1);
    let mut settled = Vec::new();
    for (seq, record) in prefix {
        if seq < start {
            continue;
        }
        assert!(!matches!(
            record,
            Record::StepStart(_) | Record::ToolIntent(_)
        ));
        if matches!(
            record,
            Record::ToolReply(_) | Record::RunEnd(_) | Record::RestoreBoundary(_)
        ) {
            settled.push(record);
        }
    }
    assert!(settled
        .iter()
        .any(|record| matches!(record, Record::ToolReply(_))));
    assert_eq!(
        settled.last(),
        Some(&Record::RestoreBoundary(RestoreBoundary { at_ms: AT }))
    );
    assert!(view.operations.run.as_ref().unwrap().finished.is_some());
    assert!(view.operations.queue.is_empty());
    (hold, settled)
}

async fn held_answer_matches_ordinary_local_settlement(key: impl Fn() -> DeploymentKey) {
    let rig = Rig::new();
    let deployment = Arc::new(key());
    let addr = held_fixture(&rig, &deployment, &deployment, false).await;
    let original = view(&rig, &addr, &deployment).await;
    let first = original.next_seq();
    let harness_freeze = original.operations.harness_freeze.clone();
    assert!(harness_freeze.is_some());
    drop(original);
    let local = copy(&rig);
    freeze(&rig, &addr, &deployment, CUT).await;
    let (moving, at) = current(&rig, &addr, &deployment);
    let before = snapshot(&rig.root);
    assert!(trial(&rig, &addr, Arc::clone(&deployment)).await.is_some());
    assert_eq!(snapshot(&rig.root), before);
    let simulated = {
        let backend = backend(&rig);
        let (trial, evidence) = trial_for_replacement(&backend, &addr, &moving, at, &deployment)
            .await
            .unwrap()
            .unwrap();
        let parts = RootParts::new(&rig.class, &rig.root, Arc::clone(&deployment));
        settlement::settle(&trial, &addr, &moving, &deployment, &parts, AT)
            .await
            .unwrap();
        let after = Session::view(&trial, addr.clone(), &moving.triple, &deployment)
            .await
            .unwrap();
        assert!(trial.read_head(&addr).await.unwrap().unwrap().1 > evidence.effective_version);
        assert_eq!(after.operations.harness_freeze, harness_freeze);
        restored_result(&after, first).await
    };
    assert_eq!(snapshot(&rig.root), before);
    let (prepared, _) = local.run(std::slice::from_ref(&addr), key()).await;
    assert!(matches!(
        prepared.unwrap().chats[&addr].outcome,
        Outcome::Kept { .. }
    ));
    let ordinary = view(&local, &addr, &deployment).await;
    assert_eq!(ordinary.operations.harness_freeze, harness_freeze);
    assert_eq!(restored_result(&ordinary, first).await, simulated);
    let (prepared, events) = rig.run(std::slice::from_ref(&addr), key()).await;
    assert!(matches!(
        prepared.unwrap().chats[&addr].outcome,
        Outcome::Kept { .. }
    ));
    assert_eq!(
        events,
        [
            Progress::HeadChecked { addr: addr.clone() },
            Progress::Completed { addr: addr.clone() }
        ]
    );
    let after = view(&rig, &addr, &deployment).await;
    assert_eq!(after.head().residence, Residence::Local(()));
    assert_eq!(after.operations.harness_freeze, harness_freeze);
    assert_eq!(restored_result(&after, first).await, simulated);
    drop(after);
    assert_send_still_frozen(&rig, &addr, &deployment).await;
}

async fn assert_send_still_frozen(rig: &Rig, addr: &SessionAddr, deployment: &DeploymentKey) {
    use crate::actor::{LineageCmd, SendKey, SendOutcome};
    use crate::executor::{RunExecutor, RunKind};
    use crate::store_actor::StoreActor;
    use broca_protocol::Delivery;
    use broca_session_loop::parts::MemoryParts;
    use tokio::sync::{mpsc, oneshot};

    struct NoRuns;
    #[async_trait::async_trait]
    impl RunExecutor for NoRuns {}

    let (head, _) = current(rig, addr, deployment);
    let session = Session::load(backend(rig), addr.clone(), &head.triple, deployment)
        .await
        .unwrap();
    let next = session.next_seq();
    let bind = BindIdentity::new(
        &head.triple.project_root,
        &head.triple.harness,
        &head.triple.session,
    );
    let actor = StoreActor::new(
        bind,
        session,
        Arc::new(NoRuns),
        Box::new(MemoryParts::default()),
    );
    let (commands, receiver) = mpsc::unbounded_channel();
    let (reply, answer) = oneshot::channel();
    commands.send(LineageCmd::Send {
        send: crate::session_cmd::ActorSend {
        opening_agent_id: None,
        list_wait: Default::default(),
        session_class: None,
        retention: None,
        stop_sequences_named: false,
        conversation_key: None,
        title: None,
        run_id: None,
        request: Box::new(serde_json::from_value(serde_json::json!({
            "model": {"provider_module_id": "stub", "model_id": "m"},
            "input": [{"role": "user", "content": [{"type": "text", "text": "still frozen"}]}],
        })).unwrap()),
        kind: RunKind::FreshOrResume,
        key: SendKey::Minted,
        skip_materialization: false,
        delivery: Delivery::Queue,
        plan: None,
        order: None,
        },
        reply,
    }).unwrap();
    drop(commands);
    let session = actor.serve(receiver).await;
    let outcome = answer.await.unwrap();
    assert_eq!(outcome, SendOutcome::HarnessFrozen);
    assert_eq!(
        crate::serve::admission_refusal::queued_outcome_error(outcome)
            .provider_code
            .as_deref(),
        Some("session_moving")
    );
    assert_eq!(session.next_seq(), next);
    session.close().await.unwrap();
}

#[tokio::test]
async fn plain_held_answer_and_freeze_match_ordinary_local_settlement() {
    held_answer_matches_ordinary_local_settlement(plain).await;
}

#[tokio::test]
async fn encrypted_held_answer_and_freeze_match_ordinary_local_settlement() {
    held_answer_matches_ordinary_local_settlement(|| DeploymentKey::new(1, &[7; 32])).await;
}
