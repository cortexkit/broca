use broca_session_loop::parts::MemoryParts;
use broca_session_store::backend::MemoryBackend;
use broca_session_store::record::Record;
use cortexkit_role_llm_runner::sealed::FreezeRequest;
use tokio::sync::oneshot;

use super::super::{bind, create, deployment, move_edits, Source, StoreActor};
use super::*;
use crate::actor::{LineageCmd, SendKey, SendOutcome};
use crate::executor::RunExecutor;
use crate::harness_move::{MoveAnswer, MoveCaller, MoveRequest};
use crate::session_cmd::{ActorSend, SendPlan};
use crate::store_actor::tests::{executor, request};

type Actor = StoreActor<&'static MemoryBackend>;

async fn seed(sealed: bool) -> (Actor, Id128) {
    let (source, params, executor): (_, _, Arc<dyn RunExecutor>) = if sealed {
        let (source, params) = move_edits::opencode2();
        (source, params, Arc::new(move_edits::MoveExecutor))
    } else {
        let source = Source::new("adoption-actor");
        let params = source.params("actor-import");
        (source, params, Arc::new(executor(Vec::new(), None)))
    };
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let mut actor = StoreActor::new(
        bind(),
        create(backend).await.unwrap(),
        executor,
        Box::<MemoryParts>::default(),
    )
    .with_import_staging(Arc::new(
        crate::store_import_stage::MemoryImportStaging::new(backend, deployment()),
    ));
    let (reply, result) = oneshot::channel();
    actor
        .handle(LineageCmd::Store {
            command: source.import(params),
            reply,
        })
        .await;
    let imported = super::super::imported(result.await.unwrap());
    assert_eq!(imported.list.is_some(), sealed);
    let generation = actor
        .session
        .operations
        .pending_import_generation()
        .unwrap();
    (actor, generation)
}

async fn ask_adopt(
    actor: &mut Actor,
    principal: BindPrincipal,
    request: AdoptRequest,
    generation: Id128,
) -> Result<AdoptReply, AdoptError> {
    let opening = opening(&request, generation);
    let (reply, result) = oneshot::channel();
    assert!(
        !actor
            .handle(LineageCmd::SessionAdopt {
                request: Box::new(request),
                scope: Box::new(stamped(principal.clone())),
                principal: Some(principal),
                opening: Some(opening),
                output_refs: false,
                reply,
            })
            .await
    );
    result.await.unwrap()
}

type Ledger = Vec<(u64, Record)>;

async fn ledger(actor: &Actor) -> Ledger {
    actor.session.open_log_records().await.unwrap()
}

#[tokio::test]
async fn import_adoption_refuses_a_stranger_under_their_own_stamped_scope() {
    let (mut actor, generation) = seed(false).await;
    let before = ledger(&actor).await;
    let stranger = BindPrincipal::Reserved {
        module_id: "not-the-import-owner".into(),
    };
    let answer = ask_adopt(
        &mut actor,
        stranger.clone(),
        adoption("opening", "m"),
        generation,
    )
    .await;
    let Err(AdoptError::Serve(ServeError::ScopeRefused(broca_core::ScopeRefusal::OwnerMismatch(
        detail,
    )))) = answer
    else {
        panic!("expected scope_owner_mismatch, got {answer:?}");
    };
    assert!(
        matches!(*detail, broca_core::scope_admission::OwnerMismatch::Scoped {
        ref frozen, presented_principal: Some(ref caller), ..
    } if frozen.owner == core() && caller == &stranger),
        "{detail:?}"
    );
    assert_eq!(ledger(&actor).await, before);
}

#[tokio::test]
async fn import_adoption_refuses_to_open_a_frozen_import() {
    let (mut actor, generation) = seed(false).await;
    let (reply, result) = oneshot::channel();
    assert!(
        !actor
            .handle(LineageCmd::HarnessMove {
                caller: MoveCaller {
                    principal: Some(core()),
                    scope: stamped(core())
                },
                request: Box::new(MoveRequest::Freeze(FreezeRequest::new("move", "freeze"))),
                reply,
            })
            .await
    );
    assert!(matches!(
        result.await.unwrap().unwrap().unwrap(),
        MoveAnswer::Freeze(_)
    ));
    let before = ledger(&actor).await;
    let answer = ask_adopt(&mut actor, core(), adoption("opening", "m"), generation).await;
    assert!(
        matches!(answer, Err(AdoptError::Serve(ServeError::HarnessFrozen))),
        "expected session_moving, got {answer:?}"
    );
    assert_eq!(ledger(&actor).await, before);
}

/// Submit as the owner without processing the run task's writes. A direct first send has a
/// live task but no committed run start yet; a steer-only send stays in the queue.
async fn first_send(actor: &mut Actor, steer_only: bool) -> oneshot::Receiver<SendOutcome> {
    let mut request = request("first message from the owner");
    request.principal = Some(core());
    request.scope = stamped(core());
    request.tools = None;
    let mut send_plan = adoption("send-plan", "m");
    send_plan.plan.remove("compaction_item");
    let applied = manifest(&send_plan);
    let (reply, result) = oneshot::channel();
    assert!(
        !actor
            .handle(LineageCmd::Send {
                send: ActorSend {
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(broca_protocol::RunId("first-send".into())),
                    request: Box::new(request),
                    opening_agent_id: None,
                    kind: crate::RunKind::FreshOrResume,
                    key: SendKey::Minted,
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: Some(Box::new(SendPlan {
                        identity: applied.plan_identity.clone(),
                        manifest: Some(applied),
                        model_check: None,
                    })),
                    order: steer_only
                        .then(|| serde_json::from_value(json!({"modes":["steer"]})).unwrap()),
                },
                reply,
            })
            .await
    );
    result
}

#[tokio::test]
async fn import_adoption_refuses_while_the_first_send_is_queued() {
    let (mut actor, generation) = seed(false).await;
    let send = first_send(&mut actor, true).await.await.unwrap();
    assert!(matches!(send, SendOutcome::Pending { .. }), "{send:?}");
    let ops = &actor.session.operations;
    assert_eq!(ops.pending_import_generation(), Some(generation));
    assert_eq!(ops.queue.len(), 1);
    assert!(actor.run.is_none());

    let before = ledger(&actor).await;
    let answer = ask_adopt(&mut actor, core(), adoption("opening", "m"), generation).await;
    // The store also rejects a recorded opening with a queued send, but the caller should
    // hear why the request was refused, not that a commit failed.
    transient(answer, "the import's first send is pending");
    assert_eq!(ledger(&actor).await, before);
}

#[tokio::test]
async fn import_adoption_refuses_while_the_first_run_is_starting() {
    let (mut actor, generation) = seed(false).await;
    let mut send = first_send(&mut actor, false).await;
    assert!(matches!(
        send.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    let ops = &actor.session.operations;
    assert_eq!(ops.pending_import_generation(), Some(generation));
    assert!(ops.queue.is_empty());
    assert!(actor.run.as_ref().is_some_and(|run| !run.started));

    let before = ledger(&actor).await;
    let answer = ask_adopt(&mut actor, core(), adoption("opening", "m"), generation).await;
    let active = actor.run.take().unwrap();
    active.done.abort();
    assert!(matches!(active.done.await, Err(error) if error.is_cancelled()));
    transient(answer, "the import's first send is pending");
    assert_eq!(ledger(&actor).await, before);
}

#[tokio::test]
async fn import_adoption_refuses_a_different_model_on_the_sealed_provider() {
    let (mut actor, generation) = seed(true).await;
    let before = ledger(&actor).await;
    let answer = ask_adopt(
        &mut actor,
        core(),
        adoption("opening", "other-model"),
        generation,
    )
    .await;
    let Err(AdoptError::Serve(ServeError::MoveModelMismatch(detail))) = answer else {
        panic!("expected move_model_mismatch, got {answer:?}");
    };
    assert_eq!(
        detail,
        json!({
            "sealed": {"preset":"head", "model":{"provider":"stub", "model":"m", "variant":null}},
            "sent": {"preset":"head", "model":{"provider":"stub", "model":"other-model", "variant":null}},
        })
    );
    assert_eq!(ledger(&actor).await, before);
    // The same request id and settings with the sealed model can still adopt the import.
    let request = adoption("opening", "m");
    let identity = adopt::plan_identity(&request).unwrap();
    assert_eq!(
        ask_adopt(&mut actor, core(), request, generation)
            .await
            .unwrap()
            .applied_plan_digest,
        identity
    );
}
