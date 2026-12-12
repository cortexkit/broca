use std::sync::{
    atomic::{AtomicBool, Ordering},
    Mutex,
};

use broca_core::request_shape::DraftedShape;
use broca_provider::{
    cache_evidence::request_shape, families::AnthropicMessages, wire::FrozenRenderConfig,
    wire::WireFamily,
};
use broca_records::session_storage::StorageClass;
use broca_session_store::{
    backend::{LocalBackend, SessionAddr},
    head::SessionTriple,
    record::{Input, Placement},
    session::Session,
};
use tokio::sync::{mpsc, oneshot, Notify};

use super::*;
use crate::actor::{LineageCmd, SendKey, SessionFlushPrefixOutcome, SessionRefreshOutcome};
use crate::store_actor::{tests::Hold, StoreActor};
use crate::store_reads::{StoreReadOutcome, StoreReadReply, StoreReadRequest};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn riding_refresh_serves_reads_but_keeps_later_mutations_behind_the_preview() {
    let inline = run_with_pending_preview(6_001, false).await;
    let off_actor = run_with_pending_preview(6_001, true).await;
    assert_eq!(off_actor.0, inline.0, "the step apply record changed");
    assert!(
        off_actor.1 == inline.1,
        "the provider request bytes changed"
    );
}

async fn run_with_pending_preview(entries: u64, off_actor: bool) -> (Vec<u8>, Vec<u8>) {
    let first = manifest(&plan("before", &["read"], None, None), "plan-1");
    let pending = manifest(&plan("after", &[], None, None), "plan-2");
    let (module, _) =
        module_with_executor(claude(vec![text_step("a1", "seeded")]), true, true).await;
    send_claude(&module, "seed", Some(&first)).await;
    let storage = StorageClass::Ordinary;
    let runtime = module.registry.store_runtime().unwrap();
    let mut session = Session::load(
        runtime.backend(storage),
        SessionAddr(broca_core::session_addr(&module.key)),
        &SessionTriple {
            project_root: module.key.project_root.display().to_string(),
            harness: module.key.harness.clone(),
            session: module.key.session.clone(),
        },
        &runtime.deployment_shared(),
    )
    .await
    .unwrap();
    seed_history(&mut session, entries).await;

    let mut exec = claude(vec![
        confirmed(read_step("a2")),
        confirmed(text_step("a3", "done")),
    ]);
    let frozen: FrozenRenderConfig =
        serde_json::from_value(exec.provider.render_config.clone().unwrap()).unwrap();
    let family = frozen.family_id;
    let render = move |opts: &broca_protocol::CallOptions| {
        AnthropicMessages.render(&frozen.for_step(opts), opts)
    };
    let armed = Arc::new(AtomicBool::new(false));
    let sent = render.clone();
    exec.provider.attempt_digest = Some(Arc::new(move |opts| {
        broca_core::render::request_digest_hex(&sent(opts))
    }));
    let arm_reader = Arc::clone(&armed);
    let draft = render.clone();
    exec.provider.draft_shape = Some(Arc::new(move |opts| {
        let shape = request_shape::from_body(family, &draft(opts)).unwrap();
        arm_reader.store(true, Ordering::Release);
        DraftedShape {
            shape: Arc::new(shape),
            routed_model: None,
        }
    }));
    let provider_gate = Arc::new(Notify::new());
    let hold = Arc::new(Hold::default());
    exec.provider.gate = Some(Arc::clone(&provider_gate));
    exec.provider.hold = Some(Arc::clone(&hold));
    let executor = Arc::new(exec);

    let cipher = session.head().cipher();
    let root = storage.store_root(&module.dir);
    let mut actor = StoreActor::new(
        module.key.clone(),
        session,
        executor.clone(),
        Box::new(runtime.parts_for(storage, cipher).clone()),
    )
    .with_deployment_storage(
        runtime.backend(storage),
        runtime.deployment_shared(),
        cipher,
    );
    actor.registry = Some(module.registry.handle());
    let gate = off_actor.then(|| {
        let (entered, waiting) = oneshot::channel();
        let (release, held) = std::sync::mpsc::channel::<()>();
        let gate = Mutex::new(Some((entered, held)));
        actor.readers = Some(Arc::new(move || {
            if armed.swap(false, Ordering::AcqRel) {
                let gate = gate.lock().unwrap().take();
                if let Some((entered, held)) = gate {
                    let _ = entered.send(());
                    // Dropping the release sender also frees the worker on assertion failure.
                    let _ = held.recv();
                }
            }
            LocalBackend::new(&root)
        }));
        (waiting, release)
    });

    let (commands, receiver) = mpsc::channel(1);
    let serving = tokio::spawn(actor.serve_with_idle(receiver, None));
    start_run(&commands).await;
    guarded(hold.reached.notified(), "step one reaches the provider").await;

    let (reply, accepted) = oneshot::channel();
    assert!(commands
        .try_send(LineageCmd::SessionRefresh {
            generation: 1,
            policy: broca_core::plan_notes::NOTES_UNTIL_REBUILD.into(),
            manifest: Box::new(pending),
            refetch: Vec::new(),
            system_note: Some(NOTE.into()),
            reply,
        })
        .is_ok());
    assert!(matches!(
        guarded(accepted, "the run accepts the pending change")
            .await
            .unwrap(),
        SessionRefreshOutcome::Accepted { .. }
    ));
    provider_gate.notify_one();

    if let Some((waiting, release)) = gate {
        guarded(waiting, "the refresh reaches the history reader")
            .await
            .unwrap();
        read_during_preview(&commands, release).await;
    }
    guarded(hold.reached.notified(), "step two reaches the provider").await;
    assert_eq!(executor.provider.inner.calls().len(), 1);
    provider_gate.notify_one();
    broca_test_support::wait_until("the run finishes", || async {
        let (reply, status) = oneshot::channel();
        assert!(commands.send(LineageCmd::Status { reply }).await.is_ok());
        matches!(status.await.unwrap(), crate::actor::LineageStatus::Idle)
            .then_some(())
            .ok_or_else(|| "the run is still active".into())
    })
    .await;

    let requests = executor.provider.inner.calls();
    assert_eq!(names(&requests[0]), ["read"]);
    assert!(names(&requests[1]).is_empty());
    let prior = broca_core::render::request_digest_hex(&render(&requests[0]));
    let body = render(&requests[1]);
    drop(commands);
    let session = guarded(serving, "the actor returns its session")
        .await
        .unwrap();
    let records = session.open_log_records().await.unwrap();
    assert!(records.iter().any(|(_, record)| matches!(record,
        Record::Attempt(attempt) if attempt.run_id == "run" && attempt.step_id == 1
            && attempt.sent_at_ms.is_some()
            && broca_session_store::codec::hex(&attempt.request_body_sha256.0) == prior
    )));
    let (applied_at, applied) = records
        .iter()
        .find_map(|(seq, record)| match record {
            Record::RefreshApplied(apply) => Some((*seq, apply)),
            _ => None,
        })
        .expect("the unmarked prior request allows the pending change to ride");
    assert_eq!(applied.at_step, Some(2));
    assert_eq!(applied.generation, 1);
    assert_eq!(applied.applied_by, "fold");
    let sent_at = records
        .iter()
        .find_map(|(seq, record)| match record {
            Record::Attempt(attempt)
                if attempt.run_id == "run"
                    && attempt.step_id == 2
                    && attempt.sent_at_ms.is_some() =>
            {
                Some(*seq)
            }
            _ => None,
        })
        .unwrap();
    assert!(
        applied_at < sent_at,
        "the refresh is durable before the request it changes"
    );
    (serde_json::to_vec(applied).unwrap(), body)
}

async fn start_run(commands: &mpsc::Sender<LineageCmd>) {
    let mut next = request("run");
    next.model = ModelHandle::new("anthropic", "claude-opus-5-5");
    next.principal = Some(core());
    next.tools = None;
    next.policy_allowed = Default::default();
    let (reply, send) = oneshot::channel();
    assert!(commands
        .try_send(LineageCmd::Send {
            session_class: None,
            retention: None,
            stop_sequences_named: false,
            conversation_key: None,
            title: None,
            run_id: broca_protocol::RunId("run".into()),
            request: Box::new(next),
            kind: crate::RunKind::FreshOrResume,
            key: SendKey::Minted,
            skip_materialization: false,
            delivery: broca_protocol::Delivery::Queue,
            plan: None,
            order: None,
            reply,
        })
        .is_ok());
    let outcome = guarded(send, "the run starts durably").await.unwrap();
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
}

async fn read_during_preview(
    commands: &mpsc::Sender<LineageCmd>,
    release: std::sync::mpsc::Sender<()>,
) {
    let (reply, head) = oneshot::channel();
    assert!(commands
        .try_send(LineageCmd::StoreRead {
            request: Box::new(StoreReadRequest::Head),
            reply,
        })
        .is_ok());
    let head = guarded(
        head,
        "the head read answers while the refresh preview is held",
    )
    .await
    .unwrap();
    let StoreReadOutcome::Served(head) = head else {
        panic!("expected a head");
    };
    let StoreReadReply::Head(Ok(head)) = *head else {
        panic!("expected the durable head");
    };
    assert_eq!(head.reply.last_run_state.unwrap().run_id, "run");

    let (reply, mut flush) = oneshot::channel();
    assert!(commands
        .try_send(LineageCmd::SessionFlushPrefix {
            send_id: "after-preview".into(),
            reply,
        })
        .is_ok());
    let (reply, mut after_flush) = oneshot::channel();
    // The mailbox has one slot; admitting the status proves the actor took the flush.
    assert!(guarded(
        commands.send(LineageCmd::Status { reply }),
        "the actor takes the later mutation"
    )
    .await
    .is_ok());
    assert!(matches!(
        flush.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    assert!(matches!(
        after_flush.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    release.send(()).unwrap();
    let outcome = guarded(flush, "the actor drains the deferred mutation")
        .await
        .unwrap();
    assert!(
        matches!(outcome, SessionFlushPrefixOutcome::Flushed { .. }),
        "{outcome:?}"
    );
    guarded(after_flush, "the actor answers the status behind the flush")
        .await
        .unwrap();
}

async fn seed_history(session: &mut Session<LocalBackend>, entries: u64) {
    let first = session.conversation.placed + 1;
    for batch in (first..entries).step_by(256) {
        let mut records = Vec::new();
        for ordinal in batch..(batch + 256).min(entries) {
            let mid = session.message_id(records.len() as u64 + 1);
            let role = if ordinal % 2 == 0 {
                Role::Assistant
            } else {
                Role::User
            };
            records.push(Record::Input(Input {
                media: Vec::new(),
                run_id: "seed".into(),
                placement: Placement::RunInput,
                message: Arc::new(broca_protocol::Message::new(
                    role,
                    vec![broca_protocol::ContentBlock::Text {
                        text: format!("Synthetic history entry {ordinal}").into(),
                    }],
                )),
                written_at_ms: None,
                submission_id: None,
                notice: None,
                tags_v1: None,
                receipt_seq: None,
                pruned: Vec::new(),
            }));
            records.push(crate::store_media::tests::facts(ordinal, mid));
        }
        session.append(&records, false).await.unwrap();
    }
    session.sync().await.unwrap();
}

async fn guarded<F: std::future::Future>(future: F, message: &str) -> F::Output {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, future)
        .await
        .expect(message)
}
