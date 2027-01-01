use super::super::tests::{self, LoopExecutor};
use super::*;
use broca_core::hooks::{HookAnswer, HookCall};
use broca_core::{HookPlane, HookUnavailable};
use broca_protocol::{BindPrincipal, Delivery, SessionScope};
use std::sync::atomic::{AtomicUsize, Ordering};

const KEY: &str = "key-sub-front";
const INPUT: &str = "same message";

#[derive(Default)]
struct CountTransforms(AtomicUsize);

#[async_trait::async_trait]
impl HookPlane for CountTransforms {
    async fn hook(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        _: HookCall,
    ) -> Result<HookAnswer, HookUnavailable> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(serde_json::from_value(json!({
            "answer": "ops",
            "ops": [{"op": "prepend", "block": 0, "text": "[noted] "}],
        }))
        .unwrap())
    }
}

struct Fixture {
    session: Stored,
    backend: &'static MemoryBackend,
    parts: SharedParts,
    runner: Arc<LoopExecutor>,
    hooks: Arc<CountTransforms>,
}

impl Fixture {
    async fn with_plan(run_id: &str, owner: Option<BindPrincipal>) -> Self {
        use broca_records::record::{FrozenDeclaration, OpaqueJson};
        let (session, backend, parts) = fresh().await;
        session.close().await.unwrap();
        let hooks = Arc::new(CountTransforms::default());
        let mut runner = executor(vec![text_step("a1", "answer")], None);
        runner.planes.hooks = Some(hooks.clone());
        let runner = Arc::new(runner);
        let subscription = json!({
            "hook": "pre_user", "ops": ["prepend"], "on_unavailable": "refuse", "budget_ms": 30000,
        });
        let mut plan = tests::plan_manifest(
            "repeat-plan",
            json!({
                "step_transform_items": [{
                    "provider": "noter", "preset": "frozen", "params": {},
                    "subscriptions": [subscription],
                }],
                "senders": [
                    {"module": "magic-context", "idle_start": true, "person": true},
                    {"module": "second-sender", "idle_start": true, "person": true},
                ],
            }),
        );
        plan.declarations.push(FrozenDeclaration {
            provider: "noter".into(),
            answer: OpaqueJson::from_json_text(
                json!({"subscriptions": [subscription]}).to_string(),
            )
            .unwrap(),
        });
        let mut request = untooled(INPUT);
        request.principal = owner;
        let (commands, actor) = reopen(backend, runner.clone(), &parts).await;
        let outcome =
            tests::send_planned(&commands, run_id, request, "repeat-plan", Some(plan)).await;
        assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
        idle(&commands).await;
        drop(commands);
        let session = actor.await.unwrap();
        assert_eq!(hooks.0.load(Ordering::SeqCst), 1, "live transform control");
        Self {
            session,
            backend,
            parts,
            runner,
            hooks,
        }
    }
}

fn original(
    parts: &mut SharedParts,
    guarded: bool,
    digest: bool,
    sender: Option<BindPrincipal>,
) -> Record {
    let Record::QueuedSend(mut queued) = send_record(parts, FRONT, INPUT, guarded) else {
        unreachable!("the fixture is a queued send");
    };
    assert_eq!(queued.send_id.as_deref(), Some(KEY));
    let mut receipt = json!({});
    if digest {
        receipt["request_identity_digest"] =
            broca_core::send_identity_digest_with_conversation_key(
                &untooled(INPUT),
                Delivery::Queue,
                None,
            )
            .into();
    }
    if let Some(sender) = sender {
        receipt["sent_by"] = json!(sender);
    }
    queued.receipt = Some(receipt.into());
    Record::QueuedSend(queued)
}

async fn attempt(
    actor: &mut StoreActor<&'static MemoryBackend>,
    assigned: Option<&str>,
    request: SubmissionRequest,
) -> SendOutcome {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let (reply, answer) = oneshot::channel();
        assert!(
            !actor
                .handle(LineageCmd::Send {
                    send: crate::session_cmd::ActorSend {
                        opening_agent_id: None,
                        list_wait: Default::default(),
                        session_class: None,
                        retention: None,
                        stop_sequences_named: false,
                        conversation_key: None,
                        title: None,
                        run_id: assigned.map(|id| RunId(id.into())),
                        request: Box::new(request),
                        kind: RunKind::FreshOrResume,
                        key: crate::actor::SendKey::SendId(KEY.into()),
                        skip_materialization: false,
                        delivery: Delivery::Queue,
                        plan: None,
                        order: None,
                    },
                    reply,
                })
                .await
        );
        answer.await.unwrap()
    })
    .await
    .unwrap()
}

fn assert_reuse(outcome: SendOutcome, case: &str) {
    assert!(
        matches!(
            outcome,
            SendOutcome::SendIdReuse {
                differing: "delivery"
            }
        ),
        "{case}: {outcome:?}"
    );
}

#[tokio::test]
async fn refuses_a_waiting_guard_before_any_earlier_keyed_answer() {
    for (case, digest, history, marked, guarded, absent) in [
        ("matching receipt", true, None, true, true, false),
        ("no digest", false, None, true, true, false),
        ("earlier start", true, Some("start"), true, true, false),
        (
            "earlier retraction",
            true,
            Some("retract"),
            false,
            true,
            false,
        ),
        ("marked ordinary", true, None, true, false, false),
        ("marked absent", true, Some("retract"), true, false, true),
    ] {
        let Fixture {
            mut session,
            backend,
            mut parts,
            runner,
            hooks,
        } = Fixture::with_plan(
            if history == Some("start") {
                "front"
            } else {
                "creating"
            },
            None,
        )
        .await;
        select_reader(&mut session, &mut parts).await;
        if history == Some("retract") {
            session
                .append(
                    &[
                        original(&mut parts, false, true, None),
                        retract_record(FRONT),
                    ],
                    true,
                )
                .await
                .unwrap();
        }
        let record = if absent {
            send_record(&mut parts, NEXT, "placeholder", false)
        } else {
            original(&mut parts, guarded, digest, None)
        };
        session.append(&[record], true).await.unwrap();
        let pending = &mut session.operations.queue[0];
        pending.submission_id = FRONT.into();
        pending.send_id = Some(KEY.into());
        pending.selected_turn = marked.then_some(true);
        session.seal(None, 1).await.unwrap();
        for restart in [false, true] {
            if restart {
                session.close().await.unwrap();
                session = Session::load(backend, addr(), &triple(), &deployment())
                    .await
                    .unwrap();
            }
            let mut actor =
                StoreActor::new(bind(), session, runner.clone(), Box::new(parts.clone()));
            let before = SendState::of(&actor, &runner, &hooks);
            assert_reuse(attempt(&mut actor, None, untooled(INPUT)).await, case);
            assert_eq!(
                SendState::of(&actor, &runner, &hooks),
                before,
                "{case}, restart={restart}"
            );
            session = actor.into_session();
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct SendState {
    head: broca_session_store::head::Head,
    seq: u64,
    queue: Vec<Pending>,
    starts: usize,
    provider_calls: usize,
    transforms: usize,
}

impl SendState {
    fn of(
        actor: &StoreActor<&'static MemoryBackend>,
        runner: &LoopExecutor,
        hooks: &CountTransforms,
    ) -> Self {
        Self {
            head: actor.session.head().clone(),
            seq: actor.session.next_seq(),
            queue: actor.session.operations().queue.clone(),
            starts: runner.rebuild_points.lock().unwrap().len(),
            provider_calls: runner.provider.inner.calls().len(),
            transforms: hooks.0.load(Ordering::SeqCst),
        }
    }
}

#[tokio::test]
async fn absent_current_original_is_a_read_error_and_still_held() {
    for with_suffix in [false, true] {
        let Fixture {
            mut session,
            backend,
            mut parts,
            runner,
            hooks,
        } = Fixture::with_plan("creating", None).await;
        select_reader(&mut session, &mut parts).await;
        let mut records = vec![
            original(&mut parts, false, true, None),
            retract_record(FRONT),
        ];
        if with_suffix {
            records.push(refusal(FRONT));
        }
        records.push(send_record(&mut parts, NEXT, "placeholder", false));
        session.append(&records, true).await.unwrap();
        session.operations.queue[0].submission_id = FRONT.into();
        session.operations.queue[0].send_id = Some(KEY.into());
        session.seal(None, 1).await.unwrap();
        for restart in [false, true] {
            if restart {
                session.close().await.unwrap();
                session = Session::load(backend, addr(), &triple(), &deployment())
                    .await
                    .unwrap();
            }
            let mut actor =
                StoreActor::new(bind(), session, runner.clone(), Box::new(parts.clone()));
            let before = SendState::of(&actor, &runner, &hooks);
            let current = actor.current_queued_records(FRONT).await.unwrap();
            assert_eq!(current.len(), usize::from(with_suffix));
            let outcome = attempt(&mut actor, None, untooled(INPUT)).await;
            assert!(
                matches!(outcome, SendOutcome::Error(ref message) if message == READ_SEND_FAILED),
                "{outcome:?}"
            );
            assert!(
                matches!(actor.first_to_drain().await, Ok(FirstToDrain::Held(id)) if id == FRONT)
            );
            assert_eq!(SendState::of(&actor, &runner, &hooks), before);
            session = actor.into_session();
        }
    }
}

#[tokio::test]
async fn damaged_index_never_overrides_the_checkpoint_marker() {
    for marked in [false, true] {
        let Fixture {
            mut session,
            backend,
            mut parts,
            runner,
            hooks,
        } = Fixture::with_plan("creating", None).await;
        session
            .append(&[original(&mut parts, true, true, None)], true)
            .await
            .unwrap();
        session.operations.queue[0].selected_turn = marked.then_some(true);
        session.seal(None, 1).await.unwrap();
        session.close().await.unwrap();
        let session = Session::load(backend, addr(), &triple(), &deployment())
            .await
            .unwrap();
        let index = session.head().id_index.as_ref().unwrap();
        backend.set_object(&addr(), index, b"damaged index".to_vec());

        let mut actor = StoreActor::new(bind(), session, runner.clone(), Box::new(parts));
        let before = SendState::of(&actor, &runner, &hooks);
        // The resolved run ID reaches admission without consulting the damaged send-ID index.
        let outcome = attempt(&mut actor, Some("front"), untooled(INPUT)).await;
        if marked {
            assert_reuse(outcome, "unreadable original with marker");
        } else {
            assert!(
                matches!(outcome, SendOutcome::Error(ref message) if message == READ_SEND_FAILED),
                "{outcome:?}"
            );
        }
        assert!(matches!(actor.first_to_drain().await, Ok(FirstToDrain::Held(id)) if id == FRONT));
        assert_eq!(SendState::of(&actor, &runner, &hooks), before);
    }
}

#[tokio::test]
async fn repeat_respects_sender_ids_and_keeps_an_ordinary_follower_idempotent() {
    let Fixture {
        mut session,
        backend,
        mut parts,
        runner,
        hooks,
    } = Fixture::with_plan("creating", Some(BindPrincipal::Direct)).await;
    let module = |module_id: &str| BindPrincipal::Reserved {
        module_id: module_id.into(),
    };
    let sender = module("magic-context");
    let second = module("second-sender");
    session
        .append(
            &[original(&mut parts, true, true, Some(sender.clone()))],
            true,
        )
        .await
        .unwrap();
    // The selected original still prevents reuse of the send ID, but the actor cannot start a send
    // on a checkpoint whose queue does not identify it as a selected turn.
    session.operations.queue[0].selected_turn = None;
    session.seal(None, 1).await.unwrap();
    let mut actor = StoreActor::new(bind(), session, runner.clone(), Box::new(parts.clone()));
    let before = SendState::of(&actor, &runner, &hooks);
    for principal in [sender, BindPrincipal::Direct] {
        let mut request = untooled(INPUT);
        request.principal = Some(principal);
        assert_reuse(attempt(&mut actor, None, request).await, "guard's ID");
        assert_eq!(SendState::of(&actor, &runner, &hooks), before);
    }

    let mut request = untooled(INPUT);
    request.principal = Some(second);
    let outcome = attempt(&mut actor, None, request.clone()).await;
    let SendOutcome::Pending { submission_id, .. } = outcome else {
        panic!("a different module should queue behind the guard, got {outcome:?}");
    };
    assert_ne!(submission_id.0, FRONT);
    let after = SendState::of(&actor, &runner, &hooks);
    assert_eq!(after.queue.len(), 2);
    assert_eq!(after.queue[0], before.queue[0]);
    assert_eq!(after.queue[1].submission_id, submission_id.0);
    assert_eq!(after.queue[1].sender.as_deref(), Some("second-sender"));
    assert_eq!(after.queue[1].selected_turn, None);
    assert_eq!(after.transforms, before.transforms + 1);
    assert_eq!(after.starts, before.starts);
    assert_eq!(after.provider_calls, before.provider_calls);

    for restart in [false, true] {
        if restart {
            actor.into_session().close().await.unwrap();
            let session = Session::load(backend, addr(), &triple(), &deployment())
                .await
                .unwrap();
            actor = StoreActor::new(bind(), session, runner.clone(), Box::new(parts.clone()));
        }
        let before = SendState::of(&actor, &runner, &hooks);
        let outcome = attempt(&mut actor, None, request.clone()).await;
        assert!(
            matches!(outcome, SendOutcome::Pending { submission_id: ref repeated, .. } if repeated == &submission_id),
            "{outcome:?}"
        );
        assert_eq!(SendState::of(&actor, &runner, &hooks), before);
        assert_reuse(
            attempt(&mut actor, None, {
                let mut request = untooled(INPUT);
                request.principal = Some(BindPrincipal::Direct);
                request
            })
            .await,
            "direct caller still resolves to the guard",
        );
        assert_eq!(SendState::of(&actor, &runner, &hooks), before);
    }
}
