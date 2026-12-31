use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Mutex,
};

use broca_core::request_shape::DraftedShape;
use broca_provider::{
    cache_evidence::request_shape,
    families::AnthropicMessages,
    wire::{CacheClass, CachePolicy, CacheTtl, FrozenRenderConfig, MarkerSyntax, WireFamily},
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
    let inline = run_with_pending_preview(6_001, Preview::Inline, false).await;
    let off_actor = run_with_pending_preview(6_001, Preview::WithReads, false).await;
    assert_eq!(off_actor.0, inline.0, "the step apply record changed");
    assert!(
        off_actor.1 == inline.1,
        "the provider request bytes changed"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn riding_refresh_reuses_the_sent_request_shape() {
    for markers in [false, true] {
        let uncached =
            run_with_pending_preview(601, Preview::CountReaders { capture: false }, markers).await;
        let cached =
            run_with_pending_preview(601, Preview::CountReaders { capture: true }, markers).await;
        assert_eq!(
            uncached.2, 2,
            "the pinned view and the old request replay each open a reader"
        );
        assert_eq!(
            cached.2, 1,
            "the previous request was sent by this run and should not be replayed"
        );
        assert_eq!(cached.0, uncached.0, "caching changed the refresh decision");
        assert!(
            cached.1 == uncached.1,
            "caching changed the provider request bytes"
        );
    }
}

enum Preview {
    Inline,
    WithReads,
    CountReaders { capture: bool },
}

async fn run_with_pending_preview(
    entries: u64,
    preview: Preview,
    markers: bool,
) -> (Option<Vec<u8>>, Vec<u8>, usize) {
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
    let mut frozen: FrozenRenderConfig =
        serde_json::from_value(exec.provider.render_config.clone().unwrap()).unwrap();
    if markers {
        frozen.cache = Some(CachePolicy {
            version: 1,
            class: CacheClass::Markers {
                syntax: MarkerSyntax::AnthropicCacheControl,
                ttl: CacheTtl::FiveMinutes,
                max_breakpoints: 4,
                lookback_blocks: 20,
                tail: None,
                omit_ttl: true,
            },
        });
        exec.provider.render_config = Some(serde_json::to_value(&frozen).unwrap());
    }
    let family = frozen.family_id;
    let render = move |opts: &broca_protocol::CallOptions| {
        AnthropicMessages.render(&frozen.for_step(opts), opts)
    };
    let armed = Arc::new(AtomicBool::new(false));
    let hold = Arc::new(Hold::default());
    let sent_cache = Arc::clone(&hold);
    let capture = matches!(preview, Preview::CountReaders { capture: true });
    let sent = render.clone();
    exec.provider.attempt_digest = Some(Arc::new(move |opts| {
        let body = sent(opts);
        let digest = broca_core::render::request_digest_hex(&body);
        if let Some(cache) = sent_cache
            .request_shapes
            .lock()
            .unwrap()
            .as_ref()
            .filter(|_| capture)
        {
            cache.remember(
                digest.clone(),
                Arc::new(request_shape::from_body(family, &body).unwrap()),
            );
        }
        digest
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
    let readers = Arc::new(AtomicUsize::new(0));
    let gate = if matches!(preview, Preview::Inline) {
        None
    } else {
        let (entered, waiting) = oneshot::channel();
        let (release, held) = std::sync::mpsc::channel::<()>();
        let with_reads = matches!(preview, Preview::WithReads);
        let gate = Mutex::new(with_reads.then_some((entered, held)));
        let readers = Arc::clone(&readers);
        actor.readers = Some(Arc::new(move || {
            if armed.load(Ordering::Acquire) {
                readers.fetch_add(1, Ordering::Relaxed);
                let gate = gate.lock().unwrap().take();
                if let Some((entered, held)) = gate {
                    let _ = entered.send(());
                    // Dropping the release sender also frees the worker on assertion failure.
                    let _ = held.recv();
                }
            }
            LocalBackend::new(&root)
        }));
        with_reads.then_some((waiting, release))
    };

    let (commands, receiver) = mpsc::channel(1);
    let serving = tokio::spawn(actor.serve_with_idle(receiver, None));
    start_run(&commands, None).await;
    guarded(hold.reached.notified(), "step one reaches the provider").await;

    let (reply, accepted) = oneshot::channel();
    assert!(commands
        .try_send(LineageCmd::SessionRefresh {
            generation: 1,
            policy: broca_core::plan_notes::NOTES_UNTIL_REBUILD.into(),
            manifest: Box::new(pending),
            refetch: Vec::new(),
            system_note: Some(NOTE.into()),
            model_change: Default::default(),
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
    let preview_readers = readers.load(Ordering::Relaxed);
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
    assert_eq!(names(&requests[1]).is_empty(), !markers);
    let prior_body = render(&requests[0]);
    let previous = request_shape::from_body(family, &prior_body).unwrap();
    assert_eq!(!previous.markers.is_empty(), markers);
    let prior = broca_core::render::request_digest_hex(&prior_body);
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
    let applied = records.iter().find_map(|(seq, record)| match record {
        Record::RefreshApplied(apply) => Some((*seq, apply)),
        _ => None,
    });
    assert_eq!(applied.is_some(), !markers);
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
    let applied = applied.map(|(applied_at, applied)| {
        assert_eq!(applied.at_step, Some(2));
        assert_eq!(applied.generation, 1);
        assert_eq!(applied.applied_by, "fold");
        assert!(
            applied_at < sent_at,
            "the refresh is durable before the request it changes"
        );
        serde_json::to_vec(applied).unwrap()
    });
    if capture {
        let reopened = StoreActor::new(
            module.key.clone(),
            session,
            executor,
            Box::new(runtime.parts_for(storage, cipher).clone()),
        );
        assert_eq!(
            reopened.request_shapes.get(&prior).as_deref(),
            Some(&previous)
        );
        let last = reopened.last_send().await.unwrap().unwrap();
        assert_eq!(last.attempt.step_id, 2);
        let warm = reopened.history_preview();
        let mut cached = Default::default();
        let actual = warm
            .history_rides(&last.attempt, last.replay_seq, &[], &mut cached)
            .await;
        assert_eq!(
            cached.request_replays, 0,
            "the live send recorded the replay settings"
        );
        let empty = Default::default();
        let cold = crate::store_actor::plan_prefix::HistoryPreview {
            request_shapes: &empty,
            ..warm
        };
        let mut replayed = Default::default();
        let expected = cold
            .history_rides(&last.attempt, last.replay_seq, &[], &mut replayed)
            .await;
        assert_eq!(replayed.request_replays, 1);
        assert_eq!(actual, expected);
    }
    (applied, body, preview_readers)
}

pub(super) async fn start_run(commands: &mpsc::Sender<LineageCmd>, context_limit: Option<u64>) {
    start_run_with_steps(commands, context_limit, 3).await;
}

pub(in crate::store_actor::differential::plan_notes) async fn start_run_with_steps(
    commands: &mpsc::Sender<LineageCmd>,
    context_limit: Option<u64>,
    steps: u64,
) {
    start_run_keyed(commands, context_limit, steps, SendKey::Minted).await;
}
pub(super) async fn start_run_keyed(
    commands: &mpsc::Sender<LineageCmd>,
    context_limit: Option<u64>,
    steps: u64,
    key: SendKey,
) {
    let mut next = request("run");
    next.model = ModelHandle::new("anthropic", "claude-opus-5-5");
    next.context_limit = context_limit;
    next.principal = Some(core());
    next.tools = None;
    next.policy_allowed = Default::default();
    next.stop_when = vec![broca_protocol::StopCondition::StepCount { n: steps }];
    let (reply, send) = oneshot::channel();
    assert!(commands
        .try_send(LineageCmd::Send {
            send: crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(broca_protocol::RunId("run".into())),
                request: Box::new(next),
                kind: crate::RunKind::FreshOrResume,
                key,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: None,
                order: None,
            },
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
