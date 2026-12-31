//! Compare the evidence query with requests observed by the scripted model.

use super::*;
use async_trait::async_trait;
use broca_core::capability::AllowAll;
use broca_core::output_events::OutputEvent;
use broca_core::provider::{Provider, StubProvider};
use broca_core::tool_plane::{
    BatchCtx, DispatchKey, DispatchResult, LateResultRegistration, ProviderHeldLifecycle,
    ProviderHeldReply, ToolPlane, ToolPlaneError,
};
use broca_core::UncutResult;
use broca_protocol::content::Role;
use broca_protocol::{CallOptions, Message, StepId, ToolCall, ToolCallId, ToolOutput, ToolResult};
use broca_session_loop::answer_evidence::{candidates, Candidate, Outcome, RideSource, Source};
use broca_session_loop::run::Seams;
use broca_session_loop::Writer;
use broca_session_store::backend::SessionBackend;
use broca_session_store::session::SessionView;
use broca_test_support::wait_for;
use cortexkit_role_llm_runner::delivery_order::PlanSender;

use crate::executor::{RunExecutor, StoreRunEnd, StoreRunError, StoreRunJob, StoreRunMode};
use crate::held_slots::{HeldIntake, HeldIntakeDecision, HeldSlots};

const RUN: &str = "r1";
const PERSON: &str = "gateway";
const FRESH: &str = "fresh words";
const TOOL: &str = "read";

fn senders(manifest: &PlanManifest) -> Vec<PlanSender> {
    let plan: Value = serde_json::from_str(manifest.plan.as_json_text()).unwrap();
    serde_json::from_value(plan["senders"].clone()).unwrap()
}

fn text_in<'a>(request: &'a CallOptions, words: &str) -> Option<&'a Message> {
    request.prompt.iter().find(|row| {
        row.content
            .iter()
            .any(|block| matches!(block, ContentBlock::Text { text } if text == words))
    })
}

fn result_count(request: &CallOptions, words: &str) -> usize {
    request
        .prompt
        .iter()
        .filter(|row| row.role == Role::Tool)
        .flat_map(|row| &row.content)
        .map(|block| serde_json::to_string(block).unwrap().matches(words).count())
        .sum()
}

fn request_ordinal(row: &Message) -> u64 {
    row.ordinal.expect("durable prompt position") + 1
}

fn read_reply_ordinal(request: &CallOptions) -> u64 {
    let row = request
        .prompt
        .iter()
        .rfind(|row| {
            row.role == Role::Assistant
                && row.content.iter().any(
                    |block| matches!(block, ContentBlock::ToolCall(call) if call.tool_name == TOOL),
                )
        })
        .expect("the request shows the preceding tool call");
    request_ordinal(row)
}

async fn entry_source<B: SessionBackend>(session: &Session<B>, ordinal: u64) -> Source {
    let entry = session.entries(ordinal, 1).await.unwrap().pop().unwrap();
    assert_eq!(entry.ordinal, ordinal);
    Source::Entry {
        mid: entry.state.facts.as_ref().unwrap().mid.clone(),
        ordinal,
    }
}

// The script fixes the producing step, and the next request shows its reply's position.
// Read the stored coordinates, not the call's eligibility, which is what the query must prove.
async fn candidate_at<B: SessionBackend>(
    session: &Session<B>,
    next_request: &CallOptions,
    step_id: u64,
) -> Candidate {
    let ordinal = read_reply_ordinal(next_request);
    let entry = session.entries(ordinal, 1).await.unwrap().pop().unwrap();
    let facts = entry.state.facts.as_ref().unwrap();
    let (step_start_seq, _) = session
        .ledger_records_from(1)
        .await
        .unwrap()
        .into_iter()
        .find(|(_, record)| {
            matches!(record, Record::StepStart(start) if start.run_id == RUN && start.step_id == step_id)
        })
        .expect("scripted producing step");
    Candidate {
        mid: facts.mid.clone(),
        ordinal,
        step_id,
        step_start_seq,
        attempt_seq: None,
        generated_under: facts.generated_under.clone(),
    }
}

#[tokio::test]
async fn joined_person_excludes_the_earlier_request_but_not_a_later_answer() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for later_answer in [false, true] {
            let (planes, reached, release) = tool_gated();
            let mut steps = reading();
            if later_answer {
                // Both replies reuse c1. They are distinguished by the requests, not the id.
                steps.insert(1, store::read_step("another"));
            }
            let pair = Pair::with_planes(steps, false, planes, cipher).await;
            let plan = person_plan();
            let first = pair
                .send(RUN, from(core(), "open"), None, Some(plan.clone()), None)
                .await;
            assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
            wait_for("earlier call", reached.notified(), String::new).await;
            let pending = pair
                .send(
                    "joined",
                    from(module(PERSON), FRESH),
                    Some(json!({"modes":["steer"]})),
                    None,
                    Some("joined"),
                )
                .await;
            assert!(
                matches!(pending, SendOutcome::Pending { .. }),
                "{pending:?}"
            );
            release.notify_one();
            if later_answer {
                wait_for("later call", reached.notified(), String::new).await;
                release.notify_one();
            }
            pair.idle().await;

            let requests = pair.store.provider.inner.calls();
            assert_eq!(requests.len(), 2 + usize::from(later_answer));
            assert!(text_in(&requests[0], FRESH).is_none());
            let person = text_in(&requests[1], FRESH).unwrap();
            assert_eq!(person.role, Role::User);
            let ordinal = request_ordinal(person);
            assert_eq!(result_count(&requests[1], "file contents"), 1);
            if later_answer {
                assert_eq!(
                    request_ordinal(text_in(&requests[2], FRESH).unwrap()),
                    ordinal
                );
                assert_eq!(result_count(&requests[2], "file contents"), 2);
            }

            drop(pair.commands);
            let session = pair.served.await.unwrap();
            let source = entry_source(&session, ordinal).await;
            let Source::Entry { mid, .. } = &source else {
                unreachable!()
            };
            let deliveries = session.ledger_records_from(1).await.unwrap();
            assert!(deliveries.iter().any(|(_, record)| {
                matches!(record, Record::Delivery(delivery) if delivery.submission_id == "sub-joined"
                    && delivery.mode == "steer"
                    && delivery.message.as_ref().unwrap().mid.as_ref() == Some(mid))
            }), "the receipt names the first placed message");
            let expected = if later_answer {
                vec![candidate_at(&session, &requests[2], 2).await]
            } else {
                vec![]
            };
            assert_eq!(
                candidates(&session, RUN, TOOL, &senders(&plan))
                    .await
                    .unwrap(),
                Outcome::Proven {
                    source,
                    candidates: expected
                },
            );
        }
    }
}

#[tokio::test]
async fn identical_rides_keep_the_persons_delivered_index_after_seal() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for notice_first in [true, false] {
            let (planes, reached, release) = tool_gated();
            let pair = Pair::with_planes(reading(), false, planes, cipher).await;
            let plan = person_plan();
            let first = pair
                .send(RUN, from(core(), "open"), None, Some(plan.clone()), None)
                .await;
            assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
            wait_for("carrying call", reached.notified(), String::new).await;
            for (id, notice) in [("q1", notice_first), ("q2", !notice_first)] {
                let mut input = from(module(PERSON), "same words");
                if notice {
                    input = marked(input, json!({"notice":true}));
                }
                let reply = pair
                    .send(
                        id,
                        input,
                        Some(json!({"modes":["tool_result"]})),
                        None,
                        Some(id),
                    )
                    .await;
                assert!(matches!(reply, SendOutcome::Pending { .. }), "{reply:?}");
            }
            release.notify_one();
            pair.idle().await;
            let requests = pair.store.provider.inner.calls();
            assert_eq!(requests.len(), 2);
            assert_eq!(result_count(&requests[0], "same words"), 0);
            assert_eq!(result_count(&requests[1], "same words"), 2);
            let ordinal = read_reply_ordinal(&requests[1]);

            drop(pair.commands);
            let mut session = pair.served.await.unwrap();
            let entry = session.entries(ordinal, 1).await.unwrap().pop().unwrap();
            let rows = &entry.state.delivered;
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0].send_id.as_deref(), Some("q1"));
            assert_eq!(rows[1].send_id.as_deref(), Some("q2"));
            assert!(rows
                .iter()
                .all(|row| row.part == 0 && row.text.trim() == "same words"));
            let ride = rows[0].ride.as_ref().unwrap();
            assert_eq!(ride.sender, PERSON);
            assert_eq!(rows[1].ride.as_ref().unwrap().sender, PERSON);
            assert_eq!(rows[1].ride.as_ref().unwrap().call_key, ride.call_key);
            let expected = Outcome::Proven {
                source: Source::Ride(RideSource {
                    mid: entry.state.facts.as_ref().unwrap().mid.clone(),
                    ordinal,
                    part: 0,
                    index: u64::from(notice_first),
                    call_key: ride.call_key.clone(),
                    submission_id: if notice_first { "sub-q2" } else { "sub-q1" }.into(),
                }),
                candidates: vec![],
            };
            let plan = senders(&plan);
            assert_eq!(
                candidates(&session, RUN, TOOL, &plan).await.unwrap(),
                expected
            );
            let last = session.conversation.placed;
            assert!(session
                .seal_at_entry(last, &Default::default(), 1_000)
                .await
                .unwrap()
                .is_some());
            drop(session);
            let view = Session::view(
                pair.backend,
                SessionAddr(store::ADDR.into()),
                &store::triple(),
                &store::deployment(),
            )
            .await
            .unwrap();
            assert_eq!(
                candidates(&*view, RUN, TOOL, &plan).await.unwrap(),
                expected
            );
        }
    }
}

// The shared executor neither offers turn-scoped system delivery nor installs held slots.
struct BoundaryProvider {
    inner: StubProvider,
    turn_system: bool,
}

#[async_trait]
impl Provider for BoundaryProvider {
    fn turn_system_possible(&self, preceding: Option<&Message>, followed_by_user: bool) -> bool {
        self.turn_system && !followed_by_user && preceding.is_some_and(|row| row.role == Role::Tool)
    }

    async fn step(&self, step_id: StepId, opts: &CallOptions) -> mpsc::Receiver<NormalizedEvent> {
        self.inner.step(step_id, opts).await
    }
}

struct BoundaryExecutor<T> {
    provider: BoundaryProvider,
    tools: T,
    slots: Option<Arc<HeldSlots>>,
}

#[async_trait]
impl<T: ToolPlane + 'static> RunExecutor for BoundaryExecutor<T> {
    fn provider_held_lifecycle(&self) -> Option<Arc<dyn ProviderHeldLifecycle>> {
        self.slots
            .clone()
            .map(|slots| slots as Arc<dyn ProviderHeldLifecycle>)
    }

    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        let StoreRunJob {
            mut req,
            control,
            mut writer,
            mut parts,
            mode,
            ..
        } = job;
        let result = async {
            let seams = Seams {
                provider: &self.provider,
                tools: &self.tools,
                bind: req.session.clone(),
                out: Some(&out),
                ordered: None,
                cancel: control.cancel.clone().unwrap_or_default(),
                stop: control.stop_requested.clone().unwrap_or_default(),
                accepting_drain: control.accepting_drain.clone(),
                held: self
                    .slots
                    .as_deref()
                    .map(|slots| slots as &dyn ProviderHeldLifecycle),
                approval: &AllowAll,
                hook_plane: None,
                now_ms: &|| 1,
                session_address: None,
                compaction_plane: None,
                compaction_session: control.compaction_session.clone(),
                compaction_changes: true,
                keep_warm: None,
                shutdown_seal: control.shutdown_seal.clone(),
                account_reports: None,
                max_same_account_wait: Default::default(),
                auth_selection: None,
                step_progress: control.step_progress.clone(),
                model_call_ready: None,
                pause_for_auth_at_start: None,
                account_continue: None,
                steer_yields: control.steer_yields.clone(),
            };
            match mode {
                StoreRunMode::Fresh => {
                    let admission = broca_session_loop::admit::admission(
                        &mut req,
                        &control,
                        &self.provider,
                        writer.operations(),
                        Some(1),
                    )
                    .map_err(StoreRunError::Admission)?;
                    broca_session_loop::run::run(&mut writer, parts.as_mut(), admission, &seams)
                        .await
                }
                StoreRunMode::Resume => {
                    broca_session_loop::run::resume(&mut writer, parts.as_ref(), &seams).await
                }
                other => panic!("unexpected run mode: {other:?}"),
            }
            .map_err(StoreRunError::Loop)
        }
        .await;
        StoreRunEnd { parts, result }
    }
}

struct BoundaryRig {
    backend: &'static MemoryBackend,
    commands: mpsc::UnboundedSender<LineageCmd>,
    served: tokio::task::JoinHandle<Session<&'static MemoryBackend>>,
}

impl BoundaryRig {
    async fn start(executor: Arc<impl RunExecutor>, cipher: Cipher) -> Self {
        let backend: &'static MemoryBackend = Box::leak(Box::default());
        let session = Session::create(
            backend,
            SessionAddr(store::ADDR.into()),
            store::triple(),
            &store::deployment().creating(cipher),
            false,
        )
        .await
        .unwrap();
        let actor = super::super::super::StoreActor::new(
            store::bind(),
            session,
            executor,
            Box::<MemoryParts>::default(),
        )
        .with_readers(Arc::new(move || backend));
        let (commands, receiver) = mpsc::unbounded_channel();
        let served = tokio::spawn(actor.serve(receiver));
        Self {
            backend,
            commands,
            served,
        }
    }

    async fn send(
        &self,
        id: &str,
        request: SubmissionRequest,
        plan: Option<Arc<PlanManifest>>,
        order: Option<Value>,
        key: SendKey,
    ) -> SendOutcome {
        let (reply, answer) = oneshot::channel();
        self.commands
            .send(LineageCmd::Send {
                send: crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(RunId(id.into())),
                    request: Box::new(request),
                    kind: RunKind::FreshOrResume,
                    key,
                    skip_materialization: false,
                    delivery: Delivery::Queue,
                    plan: plan.map(|manifest| {
                        Box::new(SendPlan {
                            identity: manifest.plan_identity.clone(),
                            manifest: Some(manifest),
                            model_check: None,
                        })
                    }),
                    order: order.map(|value| Box::new(serde_json::from_value(value).unwrap())),
                },
                reply,
            })
            .unwrap();
        answer.await.unwrap()
    }

    async fn view(&self) -> SessionView<&'static MemoryBackend> {
        Session::view(
            self.backend,
            SessionAddr(store::ADDR.into()),
            &store::triple(),
            &store::deployment(),
        )
        .await
        .unwrap()
    }

    async fn finish(self) -> Session<&'static MemoryBackend> {
        store::idle(&self.commands).await;
        drop(self.commands);
        self.served.await.unwrap()
    }
}

#[tokio::test]
async fn turn_system_delivery_is_seen_before_the_later_read() {
    let template = reminder();
    let mut plan = (*person_plan()).clone();
    plan.plan = OpaqueJson::from_json_text(
        json!({"senders":[
            {"module":PERSON,"person":true,"templates":[template]},
        ]})
        .to_string(),
    )
    .unwrap();
    let plan = Arc::new(plan);
    let reached = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let executor = Arc::new(BoundaryExecutor {
        provider: BoundaryProvider {
            inner: StubProvider::new(vec![
                store::read_step("a1"),
                store::read_step("a2"),
                store::text_step("a3", "done"),
            ]),
            turn_system: true,
        },
        tools: store::GatedTools::new("file contents", Some((reached.clone(), release.clone()))),
        slots: None,
    });
    let rig = BoundaryRig::start(executor.clone(), Cipher::None).await;
    let first = rig
        .send(
            RUN,
            from(core(), "open"),
            Some(plan.clone()),
            None,
            SendKey::Minted,
        )
        .await;
    assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
    wait_for("carrying call", reached.notified(), String::new).await;
    let (request, template) = templated(module(PERSON), &template, None, json!({"n":3}));
    let reply = rig
        .send(
            "system",
            request,
            None,
            Some(json!({"modes":["turn_system"],"template":template})),
            SendKey::SendId("system".into()),
        )
        .await;
    assert!(matches!(reply, SendOutcome::Pending { .. }), "{reply:?}");
    release.notify_one();
    wait_for("later call", reached.notified(), String::new).await;
    release.notify_one();
    let session = rig.finish().await;

    let requests = executor.provider.inner.calls();
    assert_eq!(requests.len(), 3);
    let words = "3 files changed";
    assert!(text_in(&requests[0], words).is_none());
    let row = text_in(&requests[1], words).unwrap();
    assert!(row.turn_system);
    assert_eq!(row.role, Role::System);
    let ordinal = request_ordinal(row);
    assert_eq!(
        request_ordinal(text_in(&requests[2], words).unwrap()),
        ordinal
    );
    assert_eq!(result_count(&requests[2], "file contents"), 2);
    assert!(session
        .ledger_records_from(1)
        .await
        .unwrap()
        .iter()
        .any(|(_, record)| {
            matches!(record, Record::Delivery(delivery) if delivery.submission_id == "sub-system"
            && delivery.mode == "turn_system")
        }));
    assert_eq!(
        candidates(&session, RUN, TOOL, &senders(&plan))
            .await
            .unwrap(),
        Outcome::Proven {
            source: entry_source(&session, ordinal).await,
            candidates: vec![candidate_at(&session, &requests[2], 2).await],
        },
    );
}

struct BoundaryTools {
    slots: Arc<HeldSlots>,
    yielded: bool,
    release: Notify,
}

const LATE: &str = "finished later";
const INTERIM: &str = "work continues";

fn tool_result(id: ToolCallId, text: &str) -> UncutResult {
    ToolResult {
        tool_call_id: id,
        output: ToolOutput::Text { text: text.into() },
        cut: None,
        provider_error_code: None,
        refused: false,
        is_error: false,
    }
    .into()
}

#[async_trait]
impl ToolPlane for BoundaryTools {
    async fn batch_started(
        &self,
        _: &BatchCtx,
        _: &[ToolCall],
        _: &broca_core::ToolManifest,
    ) -> Result<(), ToolPlaneError> {
        Ok(())
    }

    fn dispatch_target(&self, _: &BatchCtx, _: &ToolCallId) -> Option<String> {
        Some(PERSON.into())
    }

    async fn dispatch(&self, _: &BatchCtx, _: &ToolCall) -> DispatchResult {
        panic!("a held call needs its durable key")
    }

    async fn dispatch_keyed(
        &self,
        ctx: &BatchCtx,
        call: &ToolCall,
        key: DispatchKey<'_>,
    ) -> DispatchResult {
        if self.yielded {
            return DispatchResult::Yielded {
                result: tool_result(call.tool_call_id.clone(), INTERIM),
                carrier: PERSON.into(),
            };
        }
        let held = ProviderHeldReply {
            tool_call_id: call.tool_call_id.clone(),
            call_key: key.call_key.into(),
            module: PERSON.into(),
            reason: "running".into(),
            detail_digest: None,
        };
        key.held_recorder.unwrap().sync_held(&held).await.unwrap();
        self.slots.wait(ctx, call, &held).await
    }

    async fn batch_finished(&self, _: &BatchCtx) -> Result<(), ToolPlaneError> {
        if self.yielded {
            // Keep the run open until the notice can be queued for its next request.
            self.release.notified().await;
        }
        Ok(())
    }
}

async fn answer_held(rig: &BoundaryRig, slots: Arc<HeldSlots>, id: ToolCallId, call_key: String) {
    let (reply, answer) = oneshot::channel();
    rig.commands
        .send(LineageCmd::AcceptHeldResult {
            entry: Box::new(HeldIntake {
                slots,
                registration: LateResultRegistration {
                    lineage: call_key.rsplit_once(':').unwrap().0.into(),
                    call_key,
                    module: PERSON.into(),
                    bind: store::bind(),
                    scope: None,
                    routed: false,
                },
                result: Some(tool_result(id.clone(), LATE)),
                tool_call_id: id,
                event_id: "late-success".into(),
            }),
            reply,
        })
        .unwrap();
    let HeldIntakeDecision::WaitForTerminal { synced, .. } = answer.await.unwrap().unwrap() else {
        panic!("the live batch must take the late result")
    };
    wait_for("the late terminal to sync", synced, String::new)
        .await
        .unwrap();
}

async fn send_late_notice(rig: &BoundaryRig, id: ToolCallId, call_key: String) {
    let key = crate::late_results_puller::notice_send_id(&call_key);
    let (reply, answer) = oneshot::channel();
    rig.commands
        .send(LineageCmd::SettleLateResult {
            call_key,
            result: tool_result(id, LATE),
            reply,
        })
        .unwrap();
    let settled = answer.await.unwrap().unwrap();
    let ToolOutput::Text { text } = settled.output else {
        panic!("expected text result")
    };
    assert_eq!(text, LATE);
    let mut request = marked(
        from(module(PERSON), &format!("late notice: {text}")),
        json!({"notice":true}),
    );
    request.scope = broca_protocol::SendScope::Internal;
    let reply = rig
        .send(
            "notice",
            request,
            None,
            Some(json!({"modes":["steer"]})),
            SendKey::SendId(key),
        )
        .await;
    assert!(matches!(reply, SendOutcome::Pending { .. }), "{reply:?}");
}

#[tokio::test]
async fn held_answer_qualifies_but_a_yielded_call_and_its_late_notice_do_not() {
    for yielded in [false, true] {
        let mut plan = (*person_plan()).clone();
        plan.plan = OpaqueJson::from_json_text(
            json!({"senders":[
                {"module":"prefrontal-core","person":true}, {"module":PERSON,"person":true},
            ]})
            .to_string(),
        )
        .unwrap();
        let plan = Arc::new(plan);
        let slots = HeldSlots::new();
        let reached = Arc::new(Notify::new());
        slots.on_hold({
            let reached = reached.clone();
            move |_| reached.notify_one()
        });
        let executor = Arc::new(BoundaryExecutor {
            provider: BoundaryProvider {
                inner: StubProvider::new(reading()),
                turn_system: false,
            },
            tools: BoundaryTools {
                slots: slots.clone(),
                yielded,
                release: Notify::new(),
            },
            slots: Some(slots.clone()),
        });
        let rig = BoundaryRig::start(executor.clone(), Cipher::None).await;
        let first = rig
            .send(
                RUN,
                from(core(), FRESH),
                Some(plan.clone()),
                None,
                SendKey::Minted,
            )
            .await;
        assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
        wait_for("durable hold or hand-back", reached.notified(), String::new).await;
        let requests = executor.provider.inner.calls();
        assert_eq!(requests.len(), 1);
        let ordinal = request_ordinal(text_in(&requests[0], FRESH).unwrap());

        let before = rig.view().await;
        let source = entry_source(&before, ordinal).await;
        let plan = senders(&plan);
        let no_answer = Outcome::Proven {
            source: source.clone(),
            candidates: vec![],
        };
        assert_eq!(
            candidates(&*before, RUN, TOOL, &plan).await.unwrap(),
            no_answer
        );
        let ledger = before.ledger_records_from(1).await.unwrap();
        let intent = ledger
            .iter()
            .find_map(|(_, record)| match record {
                Record::ToolIntent(intent) => Some(intent),
                _ => None,
            })
            .expect("the scripted read was sent");
        let id = intent.tool_call_id.clone();
        let key = intent.call_key.clone().unwrap();
        if yielded {
            assert!(ledger.iter().any(|(_, record)| {
                matches!(record, Record::ToolOutcome(outcome) if outcome.tool_call_id == id
                    && outcome.yielded_by.as_deref() == Some(PERSON) && !outcome.is_error)
            }));
            send_late_notice(&rig, id, key).await;
            executor.tools.release.notify_one();
        } else {
            assert!(ledger.iter().any(|(_, record)| {
                matches!(record, Record::ToolHeld(held) if held.call_key == key)
            }));
            answer_held(&rig, slots, id, key).await;
        }
        let session = rig.finish().await;
        let requests = executor.provider.inner.calls();
        assert_eq!(requests.len(), 2);
        assert_eq!(
            request_ordinal(text_in(&requests[1], FRESH).unwrap()),
            ordinal
        );
        let observed = candidates(&session, RUN, TOOL, &plan).await.unwrap();
        if yielded {
            assert_eq!(result_count(&requests[1], INTERIM), 1);
            assert_eq!(result_count(&requests[1], LATE), 0);
            assert!(text_in(&requests[1], "late notice: finished later").is_some());
            assert_eq!(observed, no_answer);
        } else {
            assert_eq!(result_count(&requests[1], LATE), 1);
            assert_eq!(
                observed,
                Outcome::Proven {
                    source,
                    candidates: vec![candidate_at(&session, &requests[1], 1).await],
                }
            );
        }
    }
}
