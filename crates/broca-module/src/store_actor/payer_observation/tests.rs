use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use broca_core::payer_observation::{
    ObservedPayer, OrdinaryPayer, PayerObservation, PayerObservationKind,
};
use broca_protocol::{BindScope, ModelHandle, RunFinishReason, ScopeKind};
use broca_session_loop::durable::SetupParts;
use broca_session_loop::parts::{DeploymentParts, MemoryParts, Parts};
use broca_session_store::backend::{LocalBackend, MemoryBackend, SessionAddr};
use broca_session_store::codec::{hex, Digest, Id128};
use broca_session_store::keys::{random_id, Cipher, DeploymentKey};
use broca_session_store::record::{
    BillingBinding, HarnessFrozen, ImportReceipt, PartKind, PartRef, Record, RunEnd, RunStart,
    SessionAdopted, SessionOpening,
};
use broca_session_store::session::Session;
use broca_test_support::EVENT_HANG_GUARD;
use cortexkit_role_llm_runner::BillingOwner;
use serde_json::json;
use tokio::time::Instant;

use super::*;
use crate::store_actor::commands;
use crate::store_actor::tests as fixtures;

mod closed_recovery;
mod lifecycle;
mod registry_target;
mod running;

const RUN: &str = "fixture-owner-payer";
const WINDOW: Duration = Duration::from_secs(30);

#[derive(Clone, Copy)]
enum Seed {
    Plan,
    Used,
    Bound,
    Locked,
}

fn scope() -> SessionScope {
    SessionScope {
        owner: BindPrincipal::Reserved {
            module_id: "prefrontal-core".into(),
        },
        scope_ref: "fixture-scope".into(),
        scope_epoch: 5,
        flow_id: None,
        sender: None,
        agent_id: Some("fixture-agent".into()),
        run_id: None,
        agent_id_frozen: true,
    }
}

fn live(epoch: u64, payer: &str, linked: bool) -> PayerObservationKind {
    let owner = BillingOwner::from_stamp(Some(payer), None, Some("fixture-project"), linked);
    PayerObservationKind::Live {
        epoch,
        payer: if linked {
            ObservedPayer::Linked(owner)
        } else {
            ObservedPayer::Ordinary(OrdinaryPayer::Comparable(owner))
        },
    }
}

fn presented(scope: SessionScope) -> BindScope {
    BindScope {
        scope,
        kind: ScopeKind::Worker,
        parent: None,
        parent_state: None,
        owner_authorized: false,
    }
}

fn request<B: SessionBackend + Send + Sync + 'static>(
    actor: &StoreActor<B>,
    payer: &str,
    linked: bool,
) -> OwnerPayerObservation {
    let scope = scope();
    OwnerPayerObservation {
        principal: scope.owner.clone(),
        observation: PayerObservation::from_service(
            scope.clone(),
            Instant::now() + WINDOW,
            live(scope.scope_epoch, payer, linked),
        ),
        presented: presented(scope),
        session_id: actor.session.head().session_id,
        identity: actor.key.clone(),
    }
}

fn run_start(seeded: bool) -> Record {
    Record::RunStart(Box::new(RunStart {
        run_id: RUN.into(),
        model: ModelHandle::new("fixture", "model"),
        setup: vec![],
        renderer_version: 1,
        submission_id: None,
        send_id: None,
        request_identity_digest: None,
        ts_ms: Some(1),
        written_at_ms: None,
        session_class: None,
        retention_secs: None,
        title: None,
        context_limit: None,
        service_tier: None,
        route_decision_id: None,
        compaction_plan_version: None,
        auth_selection: None,
        run_choices: None,
        origin: None,
        principal: Some(json!(scope().owner)),
        scope: Some(json!(scope())),
        hooks: None,
        keep_warm: None,
        on_restart: None,
        seeded: seeded.then_some(true),
        refusal_schedule: None,
        imported_ids: None,
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
        render_identity: None,
        model_follow: None,
        refuse_spend_limit: None,
    }))
}

fn run_end() -> Record {
    Record::RunEnd(RunEnd {
        run_id: RUN.into(),
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: Some(2),
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    })
}

fn incumbent() -> BillingBinding {
    BillingBinding::initial(true, Some("a".into()), Some("fixture-project".into()), 0).unwrap()
}

async fn seed<B: SessionBackend>(session: &mut Session<B>, seed: Seed) {
    let records = match seed {
        Seed::Plan => vec![Record::SessionAdopted(Box::new(SessionAdopted {
            send_id: "open".into(),
            plan_identity: "fixture-plan".into(),
            last_ordinal: None,
            opening: Some(SessionOpening {
                import_generation: session.operations.pending_import_generation(),
                principal: json!(scope().owner),
                scope: json!(scope()),
                setup: vec![PartRef {
                    kind: PartKind::Plan,
                    digest: Digest([1; 32]),
                }],
                manifest: json!({"plan_identity": "fixture-plan"}),
            }),
            at_ms: Some(1),
            request_plan_digest: None,
            retention_policy: None,
        }))],
        Seed::Used => vec![run_start(false), run_end()],
        Seed::Bound | Seed::Locked => vec![
            Record::BillingBinding(incumbent()),
            run_start(false),
            run_end(),
        ],
    };
    session.append(&records, true).await.unwrap();
}

async fn create<B: SessionBackend>(store: B, key: &DeploymentKey) -> Session<B> {
    Session::create(
        store,
        SessionAddr(fixtures::ADDR.into()),
        fixtures::triple(),
        key,
        false,
    )
    .await
    .unwrap()
}

fn actor<B: SessionBackend + Send + Sync + 'static>(session: Session<B>) -> StoreActor<B> {
    StoreActor::new(
        fixtures::bind(),
        session,
        Arc::new(fixtures::executor(Vec::new(), None)),
        Box::new(MemoryParts::default()),
    )
}

fn mailbox(capacity: usize) -> (ActorHandle, Commands) {
    let (tx, rx) = mpsc::channel(capacity);
    (
        ActorHandle {
            tx,
            gen: 1,
            session_id: None,
            run_in_flight: Arc::default(),
            first_episode: Arc::default(),
        },
        rx.into(),
    )
}

async fn guarded<T>(work: impl Future<Output = T>) -> T {
    tokio::time::timeout(EVENT_HANG_GUARD, work)
        .await
        .expect("owner payer mailbox did not make progress")
}

async fn memory_actor(seed_kind: Seed) -> StoreActor<&'static MemoryBackend> {
    let store: &'static MemoryBackend = Box::leak(Box::default());
    let mut session = create(store, &fixtures::deployment()).await;
    seed(&mut session, seed_kind).await;
    if matches!(seed_kind, Seed::Locked) {
        session
            .append(
                &[Record::BillingBinding(incumbent().locked_copy().unwrap())],
                true,
            )
            .await
            .unwrap();
    }
    actor(session)
}

#[tokio::test]
async fn submission_does_not_wait_for_capacity_or_retry() {
    let actor = memory_actor(Seed::Bound).await;
    let (handle, mut commands) = mailbox(1);
    let (reply, _) = oneshot::channel();
    assert!(handle.tx.try_send(LineageCmd::Status { reply }).is_ok());
    assert_eq!(
        guarded(handle.observe_owner_payer(request(&actor, "b", true))).await,
        OwnerPayerReply::NotAccepted
    );
    assert!(matches!(
        commands.try_recv(),
        Some(LineageCmd::Status { .. })
    ));
    assert!(commands.try_recv().is_none());

    let mut expired = request(&actor, "b", true);
    expired.observation =
        PayerObservation::from_service(scope(), Instant::now(), live(5, "b", true));
    assert_eq!(
        handle.observe_owner_payer(expired).await,
        OwnerPayerReply::NotAccepted
    );
    assert!(commands.try_recv().is_none());
    drop(commands);
    assert_eq!(
        handle.observe_owner_payer(request(&actor, "b", true)).await,
        OwnerPayerReply::Closed
    );
    assert_eq!(
        actor.session.operations.owner.billing_binding(),
        Some(&incumbent())
    );
}

#[tokio::test(start_paused = true)]
async fn timely_observations_keep_their_decision_after_queue_expiry() {
    use OwnerPayerReply::{Locked, Matched};
    for (seed, payer, linked, status, records) in [
        (Seed::Bound, "b", true, Locked, 1),
        (Seed::Plan, "a", true, Matched, 1),
        (Seed::Used, "a", false, Matched, 1),
        (Seed::Used, "a", true, Locked, 1),
        (Seed::Bound, "a", true, Matched, 0),
    ] {
        let actor = memory_actor(seed).await;
        if matches!(seed, Seed::Plan) {
            assert_eq!(actor.session.operations.owner.episodes, 0);
        }
        let before = actor.session.next_seq();
        let (handle, commands) = mailbox(1);
        let answer = try_submit(&handle.tx, request(&actor, payer, linked)).unwrap();
        assert_eq!(commands.len(), 1);
        tokio::time::advance(WINDOW).await;
        drop(handle);
        let session = guarded(actor.serve_with_idle(commands, None)).await;
        assert_eq!(answer.await.unwrap(), status);
        assert_eq!(session.next_seq(), before + records);
        assert_eq!(
            session
                .operations
                .owner
                .billing_binding()
                .unwrap()
                .changed(),
            status == Locked
        );
    }
}

#[tokio::test]
async fn an_idle_first_command_that_poisons_the_writer_retires_it() {
    let actor = memory_actor(Seed::Bound).await;
    let store = *actor.session.backend();
    let (handle, commands) = mailbox(2);
    let failed = try_submit(&handle.tx, request(&actor, "b", true)).unwrap();
    let pending = try_submit(&handle.tx, request(&actor, "b", true)).unwrap();
    store.fail_once(0);
    let session = guarded(actor.serve_with_idle(commands, None)).await;
    assert!(session.poisoned());
    assert_eq!(failed.await.unwrap(), OwnerPayerReply::LocalFailure);
    assert!(pending.await.is_err());
    assert!(handle.tx.is_closed());
}

async fn dispatch<B: SessionBackend + Send + Sync + 'static>(
    actor: &mut StoreActor<B>,
    request: OwnerPayerObservation,
) -> OwnerPayerReply {
    let (handle, mut commands) = mailbox(1);
    let answer = try_submit(&handle.tx, request).unwrap();
    let command = commands.try_recv().unwrap();
    assert!(commands::may_write(&command));
    assert!(commands::is_use(&command));
    assert!(!actor.handle(command).await);
    answer.await.unwrap()
}

#[tokio::test]
async fn eligibility_failures_do_not_reveal_locks_or_store_pending_setup() {
    for seed in [Seed::Bound, Seed::Locked] {
        let mut actor = memory_actor(seed).await;
        let backend = *actor.session.backend();
        let key = fixtures::deployment().setup_key();
        actor.parts =
            broca_session_loop::parts::SharedParts::new(Box::new(DeploymentParts::default()));
        actor
            .parts
            .put(PartKind::Plan, &json!({"pending": "fixture"}))
            .unwrap();
        actor = actor.with_storage(SetupParts {
            backend,
            key: key.clone(),
        });
        let before = actor.session.next_seq();
        let refusals: [fn(&mut OwnerPayerObservation); 12] = [
            |r| r.identity.project_root = "/foreign".into(),
            |r| r.identity.harness = "foreign".into(),
            |r| r.identity.session = "foreign".into(),
            |r| r.session_id = Id128([42; 16]),
            |r| r.presented.scope.flow_id = Some("sender-flow".into()),
            |r| r.presented.scope.run_id = Some("sender-run".into()),
            |r| r.presented.scope.scope_ref = "foreign".into(),
            |r| r.principal = BindPrincipal::Direct,
            |r| {
                r.principal = BindPrincipal::Reserved {
                    module_id: "foreign-owner".into(),
                }
            },
            |r| r.presented.scope.agent_id = Some("other-agent".into()),
            |r| r.presented.scope.scope_epoch = 4,
            |r| {
                let mut queried = scope();
                queried.scope_ref = "foreign".into();
                r.observation = PayerObservation::from_service(
                    queried,
                    Instant::now() + WINDOW,
                    live(5, "b", true),
                );
            },
        ];
        for refuse in refusals {
            let mut input = request(&actor, "b", true);
            input.presented.owner_authorized = true;
            refuse(&mut input);
            assert_eq!(dispatch(&mut actor, input).await, OwnerPayerReply::Refused);
        }
        assert_eq!(actor.session.next_seq(), before);
        assert_eq!(actor.parts.unstored().len(), 1);
        let stored = broca_session_store::setup::SetupStore::new(&backend, &key);
        assert!(stored.load_all().await.unwrap().is_empty());

        let mut valid = request(&actor, "a", true);
        valid.principal = BindPrincipal::Reserved {
            module_id: "prefrontal".into(),
        };
        let status = if matches!(seed, Seed::Locked) {
            OwnerPayerReply::Locked
        } else {
            OwnerPayerReply::Matched
        };
        assert_eq!(dispatch(&mut actor, valid).await, status);
        assert_eq!(actor.session.next_seq(), before);
        assert!(
            actor.parts.unstored().is_empty(),
            "the control reached the setup store"
        );
    }
}

#[tokio::test]
async fn a_chat_that_is_frozen_or_before_its_first_admission_has_nothing_to_compare() {
    for seed in [Seed::Bound, Seed::Locked] {
        let mut actor = memory_actor(seed).await;
        actor
            .session
            .append(
                &[Record::HarnessFrozen(HarnessFrozen {
                    move_id: "fixture-move".into(),
                    request_key: "fixture-freeze".into(),
                })],
                true,
            )
            .await
            .unwrap();
        let before = actor.session.next_seq();
        let input = request(&actor, "b", true);
        assert_eq!(
            dispatch(&mut actor, input).await,
            OwnerPayerReply::NothingToCompare
        );
        assert_eq!(actor.session.next_seq(), before);
    }

    let store: &'static MemoryBackend = Box::leak(Box::default());
    let mut actor = actor(create(store, &fixtures::deployment()).await);
    let path = broca_test_support::scratch_root()
        .join(format!("payer-reservation-{}", hex(&random_id().0)));
    std::fs::create_dir_all(&path).unwrap();
    let reservations = fixtures::Inventory::open(&path, &path);
    reservations.reserve(
        &actor.key,
        Some(&broca_store::session_address::ScopeReservation {
            owner: scope().owner,
            scope_ref: scope().scope_ref,
        }),
    );
    let before = actor.session.next_seq();
    let input = request(&actor, "b", true);
    assert_eq!(
        dispatch(&mut actor, input).await,
        OwnerPayerReply::NothingToCompare
    );
    assert_eq!(actor.session.next_seq(), before);
    drop(reservations);
    broca_test_support::remove_rig_dir(&path);

    actor
        .session
        .append_import(
            &[run_start(true), run_end()],
            vec![],
            vec![],
            &ImportReceipt {
                import_id: "fixture-import".into(),
                digest: "fixture-digest".into(),
                shape: "runner".into(),
                moves: vec![],
                imported_messages: 0,
                dropped_system_messages: 0,
                sealed_move: None,
                move_id: None,
            },
        )
        .await
        .unwrap();
    assert!(actor.session.operations.owner.scope.is_some());
    assert!(actor.session.operations.owner.awaiting_import_admission());
    let before = actor.session.next_seq();
    let input = request(&actor, "b", true);
    assert_eq!(
        dispatch(&mut actor, input).await,
        OwnerPayerReply::NothingToCompare
    );
    assert_eq!(actor.session.next_seq(), before);

    // Keep an in-memory scope to distinguish an uncertain owner from a missing scope.
    let mut lost = memory_actor(Seed::Used).await;
    lost.session.operations.unattributed_risk = true;
    lost.session.operations.owner.episodes = 0;
    lost.session.conversation.placed = 1;
    assert!(crate::store_authorization::owner_lost(&lost.session));
    let before = lost.session.next_seq();
    let input = request(&lost, "b", true);
    assert_eq!(dispatch(&mut lost, input).await, OwnerPayerReply::Refused);
    assert_eq!(lost.session.next_seq(), before);
}

#[tokio::test]
async fn a_cancelled_waiter_still_records_one_lock_in_plain_and_encrypted_stores() {
    for cipher in Cipher::ALL {
        let path = broca_test_support::scratch_root()
            .join(format!("payer-mailbox-{}", hex(&random_id().0)));
        let key = fixtures::deployment().creating(cipher);
        let store = || LocalBackend::new(path.clone());
        let mut session = create(store(), &key).await;
        seed(&mut session, Seed::Bound).await;
        let actor = actor(session);
        let before = actor.session.next_seq();
        let (handle, commands) = mailbox(1);
        let mut wait = Box::pin(handle.observe_owner_payer(request(&actor, "b", true)));
        assert!(futures::poll!(&mut wait).is_pending());
        drop(wait);
        drop(handle);
        let session = guarded(actor.serve_with_idle(commands, None)).await;
        assert_eq!(session.next_seq(), before + 1);
        session.close().await.unwrap();
        let reopened = Session::load(
            store(),
            SessionAddr(fixtures::ADDR.into()),
            &fixtures::triple(),
            &key,
        )
        .await
        .unwrap();
        assert!(reopened
            .operations
            .owner
            .billing_binding()
            .unwrap()
            .changed());
        assert_eq!(
            reopened
                .open_log_records()
                .await
                .unwrap()
                .iter()
                .filter_map(|(seq, record)| {
                    matches!(record, Record::BillingBinding(binding) if binding.changed())
                        .then_some(*seq)
                })
                .collect::<Vec<_>>(),
            [before]
        );
        reopened.close().await.unwrap();
        broca_test_support::remove_rig_dir(&path);
    }
}
