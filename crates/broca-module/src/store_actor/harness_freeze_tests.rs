//! Which places can start a run, a model step or a tool call, and that each is closed while the
//! chat is frozen for a move to another harness.
//!
//! Input accepted before the freeze is the person's and still runs: the running turn goes on to
//! its end, and the sends queued before the freeze run after it. Everything else waits, is
//! refused or is dropped. Test names are below `store_actor` unless another crate is named.
//!
//! | Place | While frozen | Shown by |
//! | --- | --- | --- |
//! | A new send: idle, queued, steering, interrupting, ordered, from a module the plan names | refused before anything is looked up, staged or written | `differential::ordered::harness_freeze::*refuses*`, `*preserves*` |
//! | The caller's retry of a paused run's own send | refused; the pause stands | `differential::held::sign_in::harness_freeze` |
//! | A late result's notice | waits for a turn that runs anyway; its list that starts one is refused | `*admits_genuine_late_notice*`, `held_runtime::notice_commit_tests` (broca-module-serve) |
//! | A late result's deposit | saved without a step | `differential::held::intake::harness_freeze` |
//! | `resume_held`: a wake for a held call, or one owed when a run's task parks | refused | `*refuses_a_wake_for_a_held_call*`, `*freeze_wins_the_held_handoff*` |
//! | A result saved while frozen | resumes its run only after the thaw | `differential::held::harness_freeze::saved` |
//! | The run loop, given such a run to resume | refuses, or ends it for a cancel | `saved_held_results` (broca-session-loop) |
//! | The timer of an account limit | doesn't start; one already armed resumes nothing | `*skips_a_due_account_wake*`, `*clears_a_due_sign_in_timer*` |
//! | The timer of a spending limit | the same, and asks the owner nothing | `spend_limit_writer_tests::harness_freeze` |
//! | The timed recheck of a sign-in and the probe at open | the same, and routing is not asked | `sign_in_schedule_tests::harness_freeze` |
//! | The end of a sign-in pause after 14 days | the pause stands, however old | `*keeps_a_sign_in_pause_past_its_limit*` |
//! | A restart pause, at open and by the start-up sweep | stands, also one older than an hour | `differential::held::restart` |
//! | A crash orphan | sealed without a model; the pause that leaves stands | `differential::restart_cut::harness_freeze` |
//! | An interrupt queued behind a pause | waits; only a cancel ends the pause | `*waiting_interrupt_runs_only_after_thaw*`, `*keeps_a_new_pause_from_an_interrupt*`, `*interrupt_cannot_end_restart_pause*` |
//! | The queue, at open and after a run's end | sends accepted before the freeze run; expired ones end | `*drains_startable_orders*` |
//! | The idle cache warm: its timer, its command, and the start-up sweep | ends; nothing is armed | `differential::keep_warm::resumed::idle::harness_freeze`, `*sweep_arms_no_warm*` |
//! | `session.warm` | refused; nothing sent or written | `differential::keep_warm::resumed::idle::harness_freeze` |
//! | A compaction view, a changed plan, `on_next_view` | written, for the next run to apply | `*takes_a_view_and_a_flush*` |
//! | `session.adopt` | written; starts nothing | [`an_adoption_is_recorded_and_starts_nothing`] |
//!
//! Not in the table, because they only serve a turn that was accepted before the freeze: its
//! waits for the network and for an account, the warms of its tool waits, and the request to a
//! provider to hand a call back at a restart.

use std::sync::Arc;

use broca_protocol::{BindPrincipal, BindScope, ScopeKind, SendScope, SessionScope};
use broca_session_loop::parts::{MemoryParts, SharedParts};
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::record::{HarnessFrozen, Record};
use broca_session_store::session::Session;
use serde_json::json;
use tokio::sync::{mpsc, oneshot};

use super::tests::{
    bind, deployment, executor, idle, plan_manifest, request, send_with, text_step, triple,
    Commands, LoopExecutor, ADDR,
};
use super::StoreActor;
use crate::actor::{LineageCmd, SendKey, SendOutcome};

type TestSession = Session<&'static MemoryBackend>;

fn freeze() -> Record {
    Record::HarnessFrozen(HarnessFrozen {
        move_id: "move-one".into(),
        request_key: "freeze-one".into(),
    })
}

fn serve(
    session: TestSession,
    executor: &Arc<LoopExecutor>,
    parts: &SharedParts,
) -> (Commands, tokio::task::JoinHandle<TestSession>) {
    let backend = *session.backend();
    let actor = StoreActor::new(bind(), session, executor.clone(), Box::new(parts.clone()));
    let (commands, receiver) = mpsc::unbounded_channel();
    (
        Commands::over(commands, backend),
        tokio::spawn(actor.serve(receiver)),
    )
}

async fn create() -> (TestSession, SharedParts) {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let session = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    (session, SharedParts::new(Box::new(MemoryParts::default())))
}

fn starts(session: &TestSession) -> bool {
    futures::executor::block_on(session.open_log_records())
        .unwrap()
        .iter()
        .any(|(_, record)| matches!(record, Record::RunStart(_) | Record::StepStart(_)))
}

/// The coordinator may record a chat's owner and plan again while it is frozen: a freeze refuses
/// messages, not bookkeeping. The receipt is written, no run starts, and a send is still refused.
#[tokio::test]
async fn an_adoption_is_recorded_and_starts_nothing() {
    let owner = BindPrincipal::Reserved {
        module_id: "prefrontal-core".into(),
    };
    let scope = SendScope::Stamped(BindScope {
        scope: SessionScope {
            owner: owner.clone(),
            agent_id_frozen: false,
            scope_ref: "head-scope".into(),
            scope_epoch: 1,
            flow_id: None,
            sender: None,
            agent_id: None,
            run_id: None,
        },
        owner_authorized: true,
        kind: ScopeKind::Head,
        parent: None,
        parent_state: None,
    });
    let composition = json!({"providers": [], "step_transform_items": []});
    let body = json!({
        "model": {"provider": "stub", "model": "m"},
        "tool_items": [], "system_text_items": [], "step_transform_items": [],
        "composition_digest":
            cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),
        "composition": composition,
    });
    let plan: serde_json::Value =
        serde_json::from_str(plan_manifest("", body.clone()).plan.as_json_text()).unwrap();
    let adoption = |send_id: &str| -> cortexkit_role_llm_runner::adopt::AdoptRequest {
        serde_json::from_value(json!({"send_id": send_id, "plan": plan})).unwrap()
    };
    let identity = crate::adopt::plan_identity(&adoption("first")).unwrap();
    let opening = Arc::new(plan_manifest(&identity, body));
    let adopt = |commands: &Commands, send_id: &str| {
        let (reply, answer) = oneshot::channel();
        commands
            .send(LineageCmd::SessionAdopt {
                request: Box::new(adoption(send_id)),
                principal: Some(owner.clone()),
                scope: Box::new(scope.clone()),
                opening: Some(opening.clone()),
                output_refs: true,
                reply,
            })
            .unwrap();
        answer
    };

    let executor = Arc::new(executor(vec![text_step("a1", "never sent")], None));
    let (session, parts) = create().await;
    let (commands, actor) = serve(session, &executor, &parts);
    let adopted = adopt(&commands, "first").await.unwrap();
    assert!(adopted.is_ok(), "{adopted:?}");
    drop(commands);
    let mut session = actor.await.unwrap();
    session.append(&[freeze()], true).await.unwrap();
    let before = session.next_seq();

    let (commands, actor) = serve(session, &executor, &parts);
    let again = adopt(&commands, "again").await.unwrap();
    assert!(again.is_ok(), "{again:?}");
    let mut message = request("while frozen");
    message.principal = Some(owner.clone());
    message.scope = scope.clone();
    let refused = send_with(&commands, "r1", message, SendKey::Minted).await;
    assert_eq!(refused, SendOutcome::HarnessFrozen);
    idle(&commands).await;
    drop(commands);
    let session = actor.await.unwrap();
    let written = session.records_from(before).await.unwrap();
    assert!(
        written
            .iter()
            .any(|(_, record)| matches!(record, Record::SessionAdopted(receipt) if receipt.send_id == "again")),
        "{written:?}"
    );
    assert!(!starts(&session));
    assert!(executor.provider.inner.calls().is_empty());
}

/// Until its owner's first send, an imported chat answers everybody else by who owns it. The
/// freeze doesn't change that answer, whichever kind of send asks.
#[tokio::test]
async fn harness_freeze_answers_strangers_to_an_imported_chat_as_before() {
    let owner = BindPrincipal::Reserved {
        module_id: "prefrontal-core".into(),
    };
    let executor = Arc::new(executor(vec![text_step("a1", "never sent")], None));
    let (session, parts) = create().await;
    let (commands, actor) = serve(session, &executor, &parts);
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::Import {
            request: Box::new(broca_core::ImportRequest {
                project_id: None,
                principal: Some(owner),
                run_id: broca_protocol::RunId("import".into()),
                session: bind(),
                messages: vec![broca_protocol::Message::new(
                    broca_protocol::Role::User,
                    vec![broca_protocol::ContentBlock::Text {
                        text: "from another runner".into(),
                    }],
                )],
                origin: broca_core::import::ImportOrigin {
                    source_ref: "fixture:transcript".into(),
                },
            }),
            reply,
        })
        .unwrap();
    let imported = answer.await.unwrap();
    assert!(
        matches!(imported, crate::actor::ImportOutcome::Imported(_)),
        "{imported:?}"
    );
    drop(commands);
    let mut records: Vec<Record> = (actor.await.unwrap().records_from(0).await.unwrap())
        .into_iter()
        .map(|(_, record)| record)
        .filter(|record| !matches!(record, Record::WriterOpened(_)))
        .collect();
    for record in &mut records {
        if let Record::RunStart(start) = record {
            // An import from a file also names its messages' ids, and only such an import waits
            // for its owner.
            start.imported_ids = Some(broca_session_store::record::ImportedIds {
                log: broca_session_store::codec::Id128([1; 16]),
                generation: broca_session_store::codec::Id128([2; 16]),
                seq: 1,
            });
        }
    }

    let mut answers = Vec::new();
    for frozen in [false, true] {
        let (mut session, _) = create().await;
        session.append(&records, true).await.unwrap();
        if frozen {
            session.append(&[freeze()], true).await.unwrap();
        }
        assert!(session.operations.owner.awaiting_import_admission());
        let before = session.next_seq();
        let (commands, actor) = serve(session, &executor, &parts);
        for order in [None, Some(json!({"modes": ["steer", "idle_start"]}))] {
            let mut message = request("let me in");
            message.principal = Some(BindPrincipal::Reserved {
                module_id: "stranger".into(),
            });
            message.scope = SendScope::Unstamped;
            let (reply, answer) = oneshot::channel();
            commands
                .send(LineageCmd::Send {
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(broca_protocol::RunId("stranger".into())),
                    request: Box::new(message),
                    kind: crate::RunKind::FreshOrResume,
                    key: SendKey::Minted,
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: None,
                    order: order.map(|order| Box::new(serde_json::from_value(order).unwrap())),
                    reply,
                })
                .unwrap();
            let answer = answer.await.unwrap();
            assert!(matches!(answer, SendOutcome::ScopeRefused(_)), "{answer:?}");
            answers.push(answer);
        }
        drop(commands);
        assert_eq!(actor.await.unwrap().next_seq(), before);
    }
    assert_eq!(answers[..2], answers[2..]);
}
