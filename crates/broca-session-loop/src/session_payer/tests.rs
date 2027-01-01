use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

use broca_protocol::{caller::RunFinishReason, BindPrincipal, ModelHandle};
use broca_session_store::backend::{BackendError, MemoryBackend, SessionAddr, SessionBackend};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::record::{RunEnd, RunStart};
use broca_session_store::session::{Recovery, Session};
use serde_json::{json, Value};

use super::*;
use crate::payer_confirmation::ConfirmationRefusal;
use crate::shared::{ActorWriter, Request, RunLink};

const WINDOW: Duration = Duration::from_secs(60);

fn addr() -> SessionAddr {
    SessionAddr("payer-decision".into())
}

pub(crate) fn triple() -> SessionTriple {
    SessionTriple {
        project_root: "/synthetic".into(),
        harness: "broca".into(),
        session: "payer-decision".into(),
    }
}

fn key(cipher: Cipher) -> DeploymentKey {
    DeploymentKey::new(1, &[6; 32]).creating(cipher)
}

pub(crate) async fn create(store: &MemoryBackend, cipher: Cipher) -> Session<&MemoryBackend> {
    Session::create(store, addr(), triple(), &key(cipher), false)
        .await
        .unwrap()
}

pub(crate) async fn reopen(store: &MemoryBackend, cipher: Cipher) -> Session<&MemoryBackend> {
    Session::load(store, addr(), &triple(), &key(cipher))
        .await
        .unwrap()
}

fn module(module_id: &str) -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: module_id.into(),
    }
}

pub(crate) fn scope(epoch: u64) -> SessionScope {
    SessionScope {
        owner: module("prefrontal-core"),
        scope_ref: "fixture-scope".into(),
        scope_epoch: epoch,
        flow_id: None,
        sender: None,
        agent_id: None,
        run_id: None,
        agent_id_frozen: false,
    }
}

pub(crate) fn raw(scope: &SessionScope) -> Value {
    serde_json::to_value(scope).unwrap()
}

pub(crate) fn start(run_id: &str, scope: Option<Value>, seeded: bool) -> Record {
    Record::RunStart(Box::new(RunStart {
        run_id: run_id.into(),
        model: ModelHandle::new("fixture", "model"),
        setup: vec![],
        renderer_version: 1,
        submission_id: None,
        send_id: None,
        request_identity_digest: None,
        ts_ms: None,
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
        principal: None,
        scope,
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

pub(crate) fn end(run_id: &str) -> Record {
    Record::RunEnd(RunEnd {
        run_id: run_id.into(),
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: Some(1_000),
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    })
}

pub(crate) fn payer(linked: bool, agent: Option<&str>, project: Option<&str>) -> BillingOwner {
    BillingOwner::from_stamp(agent, None, project, linked)
}

pub(crate) fn a() -> BillingOwner {
    payer(true, Some("a"), Some("p"))
}

pub(crate) fn b() -> BillingOwner {
    payer(true, Some("b"), Some("p"))
}

pub(crate) fn as_observed(payer: BillingOwner) -> ObservedPayer {
    if payer.billed_to_parent {
        ObservedPayer::Linked(payer)
    } else {
        ObservedPayer::Ordinary(OrdinaryPayer::Comparable(payer))
    }
}

fn live(scope: &SessionScope, epoch: u64, payer: BillingOwner) -> PayerObservation {
    observation(
        scope,
        PayerObservationKind::Live {
            epoch,
            payer: as_observed(payer),
        },
    )
}

fn observation(scope: &SessionScope, kind: PayerObservationKind) -> PayerObservation {
    PayerObservation::from_service(scope.clone(), Instant::now() + WINDOW, kind)
}

async fn decide<W: Writer>(
    writer: &mut W,
    scope: &SessionScope,
    payer: BillingOwner,
) -> PayerDecision {
    let observed = live(scope, scope.scope_epoch, payer);
    decide_payer(writer, scope, Some(observed)).await.unwrap()
}

fn linked(decision: PayerDecision) -> PayerPermit {
    match decision {
        PayerDecision::Linked(permit) => permit,
        _ => panic!("a verified linked payer must receive a permit"),
    }
}

fn binding(session: &Session<&MemoryBackend>) -> BillingBinding {
    session.operations.owner.billing_binding().unwrap().clone()
}

fn position(session: &Session<&MemoryBackend>) -> (u64, (broca_session_store::codec::Id128, u64)) {
    (session.next_seq(), session.open_log())
}

#[tokio::test]
async fn first_binding_precedes_run_and_survives_seal_and_restart() {
    for cipher in Cipher::ALL {
        let store = MemoryBackend::default();
        let mut session = create(&store, cipher).await;
        let scope = scope(1);
        let first = session.next_seq();
        let permit = linked(decide(&mut session, &scope, a()).await);
        assert_eq!(permit.payer(), &a());
        assert_eq!(permit.triple(), &triple());
        assert_eq!(permit.session_id, session.head().session_id);
        assert_eq!(permit.recorded_scope, None);
        assert_eq!(session.next_seq(), first + 1);
        assert_eq!(session.operations.owner.episodes, 0);
        let original = binding(&session);
        let saved = store.power_loss();
        assert_eq!(binding(&reopen(&saved, cipher).await), original);

        session
            .append(&[start("first", Some(raw(&scope)), false)], true)
            .await
            .unwrap();
        let before = position(&session);
        linked(decide(&mut session, &scope, a()).await);
        assert_eq!(position(&session), before);
        assert_eq!(binding(&session), original);
        session.append(&[end("first")], true).await.unwrap();
        session.seal(None, 1_100).await.unwrap();
        session.close().await.unwrap();

        let mut session = reopen(&store, cipher).await;
        assert_eq!(binding(&session), original);
        let before = position(&session);
        let renewed = live(&scope, 5, a());
        linked(
            decide_payer(&mut session, &scope, Some(renewed))
                .await
                .unwrap(),
        );
        assert_eq!(position(&session), before);
        assert!(matches!(
            decide(&mut session, &scope, b()).await,
            PayerDecision::Changed
        ));
        assert_eq!(session.next_seq(), before.0 + 1);
        let locked = original.locked_copy().unwrap();
        let saved = store.power_loss();
        assert_eq!(binding(&reopen(&saved, cipher).await), locked);
        session.close().await.unwrap();

        let mut session = reopen(&store, cipher).await;
        let before = position(&session);
        assert!(matches!(
            decide(&mut session, &scope, a()).await,
            PayerDecision::Changed
        ));
        assert_eq!(position(&session), before);
        assert_eq!(binding(&session), locked);
    }
}

#[tokio::test]
async fn an_agent_project_or_flag_change_locks_exactly_the_original_payer() {
    let changes = [
        (a(), b()),
        (a(), payer(true, Some("a"), Some("other-project"))),
        (a(), payer(false, Some("a"), Some("p"))),
        (payer(false, Some("a"), Some("p")), a()),
        (payer(true, None, None), payer(false, None, None)),
        (payer(false, None, None), payer(true, None, None)),
    ];
    for cipher in Cipher::ALL {
        for (original, incoming) in &changes {
            let store = MemoryBackend::default();
            let mut session = create(&store, cipher).await;
            let scope = scope(1);
            let first = decide(&mut session, &scope, original.clone()).await;
            if original.billed_to_parent {
                assert_eq!(linked(first).payer(), original);
            } else {
                assert!(matches!(first, PayerDecision::Ordinary));
            }
            let before = session.next_seq();
            assert!(matches!(
                decide(&mut session, &scope, incoming.clone()).await,
                PayerDecision::Changed
            ));
            let lock = binding(&session);
            assert!(lock.changed());
            assert_eq!(lock.billed_to_parent(), original.billed_to_parent);
            assert_eq!(lock.agent_id(), original.agent_id.as_deref());
            assert_eq!(lock.project_id(), original.project_id.as_deref());
            assert_eq!(session.next_seq(), before + 1);
            let before = position(&session);
            assert!(matches!(
                decide(&mut session, &scope, original.clone()).await,
                PayerDecision::Changed
            ));
            assert_eq!(position(&session), before);
        }
    }
}

#[tokio::test]
async fn nonpayment_answers_do_not_bind_or_lock_an_existing_payer() {
    use ObservedPayer::{Ordinary, ParentEnded, ParentPending};
    use PayerObservationKind::{Live, ScopeEnded, Uncertain, Unverified};

    for cipher in Cipher::ALL {
        let store = MemoryBackend::default();
        let mut session = create(&store, cipher).await;
        let scope = scope(1);
        linked(decide(&mut session, &scope, a()).await);
        let original = binding(&session);
        let before = position(&session);
        for (observation_kind, expected) in [
            (
                Live {
                    epoch: 1,
                    payer: ParentPending,
                },
                PayerDecision::ParentPending,
            ),
            (
                Live {
                    epoch: 2,
                    payer: ParentEnded,
                },
                PayerDecision::ParentEnded,
            ),
            (
                Live {
                    epoch: 1,
                    payer: Ordinary(OrdinaryPayer::ParentPending),
                },
                PayerDecision::ParentPending,
            ),
            (
                Live {
                    epoch: 2,
                    payer: Ordinary(OrdinaryPayer::ParentEnded),
                },
                PayerDecision::ParentEnded,
            ),
            (
                Live {
                    epoch: 1,
                    payer: Ordinary(OrdinaryPayer::BlankId),
                },
                PayerDecision::Unverified,
            ),
            // The converter also classifies a billed blank ID as unverified, never comparable.
            (Unverified, PayerDecision::Unverified),
            (Uncertain, PayerDecision::Uncertain),
            (ScopeEnded, PayerDecision::ScopeEnded),
        ] {
            let result = decide_payer(
                &mut session,
                &scope,
                Some(observation(&scope, observation_kind)),
            )
            .await
            .unwrap();
            assert_eq!(
                std::mem::discriminant(&result),
                std::mem::discriminant(&expected)
            );
            assert_eq!(position(&session), before);
            assert_eq!(binding(&session), original);
        }
        linked(decide(&mut session, &scope, a()).await);
        assert_eq!(position(&session), before);
    }
}

#[tokio::test]
async fn prior_use_includes_seeded_starts_and_preserves_ordinary_admission() {
    for cipher in Cipher::ALL {
        for seeded in [false, true] {
            for linked in [false, true] {
                let store = MemoryBackend::default();
                let mut session = create(&store, cipher).await;
                let scope = scope(1);
                session
                    .append(&[start("legacy", None, seeded)], true)
                    .await
                    .unwrap();
                assert_eq!(session.operations.owner.episodes, 1);
                let before = session.next_seq();
                let incoming = payer(linked, Some("a"), Some("p"));
                let result = decide(&mut session, &scope, incoming).await;
                assert_eq!(session.next_seq(), before + 1);
                let saved = store.power_loss();
                let reopened = reopen(&saved, cipher).await;
                let binding = binding(&reopened);
                assert!(!binding.billed_to_parent());
                if linked {
                    assert!(matches!(result, PayerDecision::Changed));
                    assert!(binding.changed());
                    assert_eq!(binding.agent_id(), None);
                    assert_eq!(binding.project_id(), None);
                } else {
                    assert!(matches!(result, PayerDecision::Ordinary));
                    assert!(!binding.changed());
                    assert_eq!(binding.agent_id(), Some("a"));
                    assert_eq!(binding.project_id(), Some("p"));
                }
            }
        }
    }
}

#[tokio::test]
async fn unreadable_scope_is_a_storage_error_but_a_recorded_or_recovered_lock_blocks() {
    for cipher in Cipher::ALL {
        for recover in [false, true] {
            let store = MemoryBackend::default();
            let mut session = create(&store, cipher).await;
            let scope = scope(1);
            session
                .append(
                    &[start("legacy", Some(json!(["not a scope"])), false)],
                    true,
                )
                .await
                .unwrap();
            let before = position(&session);
            for observation in [None, Some(live(&scope, 1, a()))] {
                assert!(matches!(
                    decide_payer(&mut session, &scope, observation).await,
                    Err(SessionError::BillingBindingRefused(
                        "the recorded session scope is unreadable"
                    ))
                ));
                assert_eq!(position(&session), before);
            }
            let legacy_lock = BillingBinding::legacy_lock(1).unwrap();
            // Use an unacknowledged, unreadable lock frame to exercise recovery from real log
            // bytes. Bypass Writer here only so it does not force the fixture's lock to sync.
            session
                .append(&[Record::BillingBinding(legacy_lock.clone())], !recover)
                .await
                .unwrap();
            let (log, len) = session.open_log();
            if recover {
                drop(session);
                let mut bytes = store.read_log(&addr(), &log, 0..len).await.unwrap();
                *bytes.last_mut().unwrap() ^= 0x40;
                store.set_log(&addr(), &log, bytes);
                assert!(matches!(
                    Session::load(&store, addr(), &triple(), &key(cipher)).await,
                    Err(SessionError::NeedsRecovery)
                ));
                let Recovery::Recovered(repair) =
                    Session::recover(&store, addr(), &triple(), &key(cipher), 2_000)
                        .await
                        .unwrap()
                else {
                    panic!("expected a repaired session");
                };
                assert!(repair.loss_aware);
            } else {
                session.close().await.unwrap();
            }
            let mut session = reopen(&store, cipher).await;
            assert_eq!(binding(&session), legacy_lock);
            assert_eq!(session.operations.owner.scope, Some(json!(["not a scope"])));
            let before = position(&session);
            for observation in [None, Some(live(&scope, 1, a())), Some(expired(&scope, a()))] {
                assert!(matches!(
                    decide_payer(&mut session, &scope, observation)
                        .await
                        .unwrap(),
                    PayerDecision::Changed
                ));
                assert_eq!(position(&session), before);
            }
        }
    }
}

#[tokio::test]
async fn different_frozen_scopes_never_prove_a_changed_payer() {
    for cipher in Cipher::ALL {
        for frozen in [true, false] {
            let store = MemoryBackend::default();
            let mut session = create(&store, cipher).await;
            let recorded = SessionScope {
                flow_id: Some("fixture-flow".into()),
                sender: Some(module("carrier")),
                agent_id_frozen: frozen,
                ..scope(3)
            };
            linked(decide(&mut session, &recorded, a()).await);
            session
                .append(&[start("flow", Some(raw(&recorded)), false)], true)
                .await
                .unwrap();
            let before = position(&session);

            let foreign_owner = SessionScope {
                owner: module("foreign"),
                ..recorded.clone()
            };
            let foreign_ref = SessionScope {
                scope_ref: "foreign-ref".into(),
                ..recorded.clone()
            };
            let other_sender = SessionScope {
                sender: Some(module("other-carrier")),
                ..recorded.clone()
            };
            let other_flow = SessionScope {
                flow_id: Some("other-flow".into()),
                ..recorded.clone()
            };
            let other_run = SessionScope {
                run_id: Some("other-run".into()),
                ..recorded.clone()
            };
            let other_policy = SessionScope {
                agent_id_frozen: !frozen,
                ..recorded.clone()
            };
            let old = SessionScope {
                scope_epoch: 2,
                ..recorded.clone()
            };
            for (authorized, queried, live_epoch) in [
                (&foreign_owner, &foreign_owner, 4),
                (&recorded, &foreign_ref, 4),
                (&other_sender, &other_sender, 3),
                (&recorded, &other_sender, 4),
                (&recorded, &other_flow, 4),
                (&recorded, &other_run, 4),
                (&recorded, &other_policy, 4),
                (&old, &old, 2),
            ] {
                let result = decide_payer(
                    &mut session,
                    authorized,
                    Some(live(queried, live_epoch, b())),
                )
                .await
                .unwrap();
                assert!(matches!(result, PayerDecision::ScopeMismatch));
                assert_eq!(position(&session), before);
            }
            let with_agent = SessionScope {
                agent_id: Some("now-present".into()),
                ..recorded.clone()
            };
            let result = decide_payer(&mut session, &recorded, Some(live(&with_agent, 4, a())))
                .await
                .unwrap();
            if frozen {
                assert!(matches!(result, PayerDecision::ScopeMismatch));
            } else {
                linked(result);
            }
            assert_eq!(position(&session), before);
        }
    }
}

#[tokio::test]
async fn failures_to_publish_or_read_are_storage_errors_even_when_the_fold_has_the_binding() {
    for cipher in Cipher::ALL {
        for already_bound in [false, true] {
            let store = MemoryBackend::default();
            let mut session = create(&store, cipher).await;
            let scope = scope(1);
            let prior = if already_bound {
                linked(decide(&mut session, &scope, a()).await);
                Some(binding(&session))
            } else {
                None
            };
            let incoming = if already_bound { b() } else { a() };
            // The first binding marks the session head as requiring a billing-binding reader.
            // A later lock needs no new mark. Refuse the log write itself in either case.
            store.fail_once(usize::from(!already_bound));
            let result = decide_payer(&mut session, &scope, Some(live(&scope, 1, incoming))).await;
            assert!(matches!(
                result,
                Err(SessionError::Backend(BackendError::Io(_)))
            ));
            assert!(session.poisoned());
            assert_eq!(binding(&session).changed(), already_bound);
            let saved = store.power_loss();
            assert_eq!(
                reopen(&saved, cipher)
                    .await
                    .operations
                    .owner
                    .billing_binding(),
                prior.as_ref()
            );
        }

        let store = MemoryBackend::default();
        let mut session = create(&store, cipher).await;
        let scope = scope(1);
        linked(decide(&mut session, &scope, a()).await);
        store.fail_once(0);
        assert!(session
            .append(&[start("fails", None, false)], true)
            .await
            .is_err());
        assert!(session.poisoned());
        let before = position(&session);
        assert!(matches!(
            decide_payer(&mut session, &scope, Some(live(&scope, 1, a()))).await,
            Err(SessionError::Poisoned)
        ));
        assert_eq!(position(&session), before);

        let (mut writer, link) = ActorWriter::new(&session, None);
        drop(link);
        assert!(matches!(
            decide_payer(&mut writer, &scope, Some(live(&scope, 1, a()))).await,
            Err(SessionError::OwnerGone)
        ));
    }
}

fn expired(scope: &SessionScope, payer: BillingOwner) -> PayerObservation {
    PayerObservation::from_service(
        scope.clone(),
        Instant::now() - Duration::from_secs(1),
        PayerObservationKind::Live {
            epoch: scope.scope_epoch,
            payer: as_observed(payer),
        },
    )
}

async fn poll_once<F: Future + ?Sized>(mut future: Pin<&mut F>) -> Poll<F::Output> {
    poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
}

async fn serve_hold(session: &mut Session<&MemoryBackend>, link: &mut RunLink, request: Request) {
    assert!(matches!(request, Request::Hold { .. }));
    link.serve(session, request).await;
}

async fn serve_snapshot(session: &mut Session<&MemoryBackend>, link: &mut RunLink) {
    let request = link.next().await.unwrap();
    assert!(matches!(request, Request::WriterSnapshot { .. }));
    link.serve(session, request).await;
}

async fn actor_decide(
    writer: &mut ActorWriter,
    link: &mut RunLink,
    session: &mut Session<&MemoryBackend>,
    authorized: &SessionScope,
    observation: PayerObservation,
) -> PayerDecision {
    let (result, ()) = tokio::join!(decide_payer(writer, authorized, Some(observation)), async {
        let request = link.next().await.unwrap();
        serve_hold(session, link, request).await;
        serve_snapshot(session, link).await;
    });
    result.unwrap()
}

#[tokio::test(start_paused = true)]
async fn expiry_before_entry_writes_nothing_but_expiry_during_hold_keeps_the_decision() {
    for cipher in Cipher::ALL {
        for already_bound in [false, true] {
            let store = MemoryBackend::default();
            let mut session = create(&store, cipher).await;
            let scope = scope(1);
            if already_bound {
                linked(decide(&mut session, &scope, a()).await);
            }
            let incoming = if already_bound { b() } else { a() };
            let before = position(&session);
            assert!(matches!(
                decide_payer(
                    &mut session,
                    &scope,
                    Some(expired(&scope, incoming.clone()))
                )
                .await
                .unwrap(),
                PayerDecision::Expired
            ));
            assert_eq!(position(&session), before);
            if already_bound {
                linked(decide(&mut session, &scope, a()).await);
                assert_eq!(position(&session), before);
            }

            let (mut writer, mut link) = ActorWriter::new(&session, None);
            let observed = live(&scope, 1, incoming);
            let mut decision = Box::pin(decide_payer(&mut writer, &scope, Some(observed)));
            assert!(poll_once(decision.as_mut()).await.is_pending());
            let request = link.next().await.unwrap();
            assert!(matches!(request, Request::Hold { .. }));
            assert_eq!(position(&session), before);
            tokio::time::advance(WINDOW).await;
            let (result, ()) = tokio::join!(decision, async {
                serve_hold(&mut session, &mut link, request).await;
                serve_snapshot(&mut session, &mut link).await;
            });
            let result = result.unwrap();
            assert_eq!(session.next_seq(), before.0 + 1);
            let saved = store.power_loss();
            let durable = binding(&reopen(&saved, cipher).await);
            assert_eq!(billing_owner(&durable), a());
            assert_eq!(durable.changed(), already_bound);
            if already_bound {
                assert!(matches!(result, PayerDecision::Changed));
                assert!(matches!(
                    decide(&mut session, &scope, a()).await,
                    PayerDecision::Changed
                ));
            } else {
                assert!(matches!(result, PayerDecision::Expired));
                linked(decide(&mut session, &scope, a()).await);
            }
            assert_eq!(session.next_seq(), before.0 + 1);
        }
    }
}

#[tokio::test]
async fn actor_lock_before_the_hold_or_before_submission_blocks_without_another_write() {
    for cipher in Cipher::ALL {
        for lock_before_hold in [false, true] {
            let store = MemoryBackend::default();
            let mut session = create(&store, cipher).await;
            let scope = scope(1);
            linked(decide(&mut session, &scope, a()).await);
            let (mut writer, mut link) = ActorWriter::new(&session, None);
            let original = binding(&session);
            let lock = Record::BillingBinding(original.locked_copy().unwrap());
            let before = session.next_seq();
            if lock_before_hold {
                let (result, ()) = tokio::join!(
                    decide_payer(&mut writer, &scope, Some(live(&scope, 1, a()))),
                    async {
                        let request = link.next().await.unwrap();
                        let records = std::slice::from_ref(&lock);
                        let first = Writer::append(&mut session, records, false).await.unwrap();
                        link.note_own(first, records);
                        serve_hold(&mut session, &mut link, request).await;
                        serve_snapshot(&mut session, &mut link).await;
                    }
                );
                assert!(matches!(result.unwrap(), PayerDecision::Changed));
            } else {
                let permit = linked(
                    actor_decide(
                        &mut writer,
                        &mut link,
                        &mut session,
                        &scope,
                        live(&scope, 1, a()),
                    )
                    .await,
                );
                assert_eq!(session.next_seq(), before);
                let records = std::slice::from_ref(&lock);
                let first = Writer::append(&mut session, records, false).await.unwrap();
                link.note_own(first, records);
                assert_eq!(
                    confirm(&writer, &mut link, &mut session, &permit).await,
                    Err(ConfirmationRefusal::Changed)
                );
            }
            assert!(matches!(
                actor_decide(
                    &mut writer,
                    &mut link,
                    &mut session,
                    &scope,
                    live(&scope, 1, a())
                )
                .await,
                PayerDecision::Changed
            ));
            assert_eq!(session.next_seq(), before + 1);
            assert_eq!(binding(&session), original.locked_copy().unwrap());
        }
    }
}

async fn confirm(
    writer: &ActorWriter,
    link: &mut RunLink,
    session: &mut Session<&MemoryBackend>,
    permit: &PayerPermit,
) -> Result<(), ConfirmationRefusal> {
    let confirmation = writer.payer_confirmation().unwrap();
    let (result, ()) = tokio::join!(
        async { confirmation.confirm_payer(permit).await.map(drop) },
        serve_snapshot(session, link)
    );
    result
}

#[tokio::test]
async fn live_epoch_must_cover_the_scope_current_when_the_hold_is_served() {
    for cipher in Cipher::ALL {
        for recorded_epoch in [2, 3] {
            let store = MemoryBackend::default();
            let mut session = create(&store, cipher).await;
            let old = scope(1);
            linked(decide(&mut session, &old, a()).await);
            session
                .append(&[start("old", Some(raw(&old)), false), end("old")], true)
                .await
                .unwrap();
            let new = scope(recorded_epoch);
            let (mut writer, mut link) = ActorWriter::new(&session, None);
            let before = session.next_seq();
            let incoming = if recorded_epoch == 2 { a() } else { b() };
            let observer = decide_payer(&mut writer, &old, Some(live(&old, 2, incoming)));
            let (result, ()) = tokio::join!(observer, async {
                let request = link.next().await.unwrap();
                let records = [start("new", Some(raw(&new)), false)];
                let first = Writer::append(&mut session, &records, true).await.unwrap();
                link.note_own(first, &records);
                serve_hold(&mut session, &mut link, request).await;
                serve_snapshot(&mut session, &mut link).await;
            });
            let result = result.unwrap();
            assert_eq!(session.next_seq(), before + 1);
            if recorded_epoch == 2 {
                let permit = linked(result);
                assert_eq!(permit.recorded_scope, Some(raw(&new)));
                assert_eq!(
                    confirm(&writer, &mut link, &mut session, &permit).await,
                    Ok(())
                );
            } else {
                assert!(matches!(result, PayerDecision::ScopeMismatch));
            }
            assert_eq!(session.next_seq(), before + 1);
            assert!(!binding(&session).changed());
        }
    }
}

#[tokio::test]
async fn confirmation_uses_the_exact_recorded_scope_not_the_observed_epoch_or_owner_spelling() {
    for cipher in Cipher::ALL {
        for recorded in [false, true] {
            let store = MemoryBackend::default();
            let mut session = create(&store, cipher).await;
            let old = scope(1);
            linked(decide(&mut session, &old, a()).await);
            let mut recorded_value = raw(&old);
            recorded_value["retained_extension"] = json!("kept verbatim");
            if recorded {
                session
                    .append(
                        &[
                            start("old", Some(recorded_value.clone()), false),
                            end("old"),
                        ],
                        true,
                    )
                    .await
                    .unwrap();
            }
            let (mut writer, mut link) = ActorWriter::new(&session, None);
            let twin = SessionScope {
                owner: module("prefrontal"),
                ..old.clone()
            };
            let before = position(&session);
            let permit = linked(
                actor_decide(
                    &mut writer,
                    &mut link,
                    &mut session,
                    &old,
                    live(&twin, 2, a()),
                )
                .await,
            );
            assert_eq!(permit.recorded_scope, recorded.then_some(recorded_value));
            assert_eq!(
                confirm(&writer, &mut link, &mut session, &permit).await,
                Ok(())
            );
            assert_eq!(position(&session), before);

            let records = [start("new", Some(raw(&scope(2))), false)];
            let first = Writer::append(&mut session, &records, true).await.unwrap();
            link.note_own(first, &records);
            let before = position(&session);
            assert_eq!(
                confirm(&writer, &mut link, &mut session, &permit).await,
                Err(ConfirmationRefusal::Mismatch)
            );
            assert_eq!(position(&session), before);
            let fresh = linked(
                actor_decide(
                    &mut writer,
                    &mut link,
                    &mut session,
                    &old,
                    live(&twin, 2, a()),
                )
                .await,
            );
            assert_eq!(
                confirm(&writer, &mut link, &mut session, &fresh).await,
                Ok(())
            );
            assert_eq!(position(&session), before);
        }
    }
}

#[tokio::test]
async fn ordinary_attribution_and_incomparable_parents_leave_the_ordinary_run_unchanged() {
    use broca_protocol::spend_budget::{Verdict, VerdictRequest};
    use broca_protocol::BindIdentity;
    use broca_provider::spec::CostSchedule;
    use broca_records::record::AuthSelection;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use crate::spend_limit::{BudgetOwner, BudgetReply, Question, RunBudget, StepCost};

    #[derive(Default)]
    struct AllowOrdinary(AtomicUsize);

    #[async_trait::async_trait]
    impl BudgetOwner for AllowOrdinary {
        fn needs_check(&self, _: &AuthSelection) -> bool {
            true
        }
        fn rates(&self, _: &str, _: &str) -> Option<CostSchedule> {
            None
        }
        async fn verdict(
            &self,
            _: &BindIdentity,
            _: Option<&SessionScope>,
            request: VerdictRequest,
            question: Question,
            _: Instant,
        ) -> BudgetReply {
            assert!(question == Question::Dispatch);
            assert_eq!(request.request_id, "ordinary");
            assert_eq!(request.est_cost_nanos, 0);
            self.0.fetch_add(1, Ordering::Relaxed);
            BudgetReply::answer(Verdict::allow())
        }
        async fn release(&self, _: crate::spend_limit::HoldRelease<'_>) -> bool {
            true
        }
    }

    fn ordinary(scope: &SessionScope, payer: OrdinaryPayer) -> PayerObservation {
        observation(
            scope,
            PayerObservationKind::Live {
                epoch: 2,
                payer: ObservedPayer::Ordinary(payer),
            },
        )
    }

    for cipher in Cipher::ALL {
        let store = MemoryBackend::default();
        let mut session = create(&store, cipher).await;
        let scope = scope(1);
        let before = position(&session);
        for incomparability in [
            OrdinaryPayer::ParentPending,
            OrdinaryPayer::ParentEnded,
            OrdinaryPayer::BlankId,
        ] {
            assert!(matches!(
                decide_payer(
                    &mut session,
                    &scope,
                    Some(ordinary(&scope, incomparability))
                )
                .await
                .unwrap(),
                PayerDecision::Ordinary
            ));
            assert_eq!(position(&session), before);
            assert!(session.operations.owner.billing_binding().is_none());
        }
        assert!(matches!(
            decide(&mut session, &scope, payer(false, Some("a"), Some("p"))).await,
            PayerDecision::Ordinary
        ));
        let original = binding(&session);
        session
            .append(&[start("ordinary", Some(raw(&scope)), false)], true)
            .await
            .unwrap();
        let before = position(&session);
        let owner = Arc::new(AllowOrdinary::default());
        let budget = RunBudget::new(
            owner.clone(),
            BindIdentity::new("/synthetic", "broca", "payer-decision"),
        );
        let selection =
            serde_json::from_value(json!({"credential_id": "fixture", "auth_method": "apikey"}))
                .unwrap();
        for (step, attribution) in [
            OrdinaryPayer::Comparable(payer(false, Some("another-agent"), Some("another-project"))),
            OrdinaryPayer::ParentPending,
            OrdinaryPayer::ParentEnded,
            OrdinaryPayer::BlankId,
        ]
        .into_iter()
        .enumerate()
        {
            assert!(matches!(
                decide_payer(&mut session, &scope, Some(ordinary(&scope, attribution)))
                    .await
                    .unwrap(),
                PayerDecision::Ordinary
            ));
            assert!(budget
                .check(
                    Some(&scope),
                    "ordinary",
                    &selection,
                    step as u64 + 1,
                    StepCost {
                        nanos: 1,
                        unpriced: false
                    },
                    None
                )
                .await
                .unwrap()
                .is_none());
        }
        assert_eq!(owner.0.load(Ordering::Relaxed), 4);
        assert_eq!(position(&session), before);
        assert_eq!(binding(&session), original);
        session.append(&[end("ordinary")], true).await.unwrap();
    }
}
