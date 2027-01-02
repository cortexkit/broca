use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use broca_protocol::{BindPrincipal, ScopeKind, SessionScope};
use broca_session_store::backend::{LocalBackend, MemoryBackend, SessionAddr, SessionBackend};
use broca_session_store::codec::{hex, Digest};
use broca_session_store::keys::{random_id, Cipher, DeploymentKey};
use broca_session_store::record::{
    BillingBinding, Event, ImportReceipt, PartKind, PartRef, SessionAdopted, SessionOpening,
};
use broca_session_store::session::{Session, SessionError};
use serde_json::{json, Value};

use super::super::tests::{a, as_observed, b, end, payer, raw, scope, start, triple};
use super::*;
use crate::durable::{Durable, PartStore};
use crate::parts::{DeploymentParts, Parts, SharedParts};
use broca_core::payer_observation::{ObservedPayer, OrdinaryPayer, PayerObservationKind};
use cortexkit_role_llm_runner::BillingOwner;
use PayerObservationStatus::*;

#[path = "observation_writer.rs"]
mod writer;
use writer::{Call, Counted};

#[path = "observation/policy_tests.rs"]
mod policy_tests;

const WINDOW: Duration = Duration::from_secs(60);

struct Root(PathBuf);

impl Root {
    fn new() -> Self {
        let path = broca_test_support::scratch_root()
            .join(format!("payer-observation-{}", hex(&random_id().0)));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn store(&self) -> LocalBackend {
        LocalBackend::new(self.0.join("store"))
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        broca_test_support::remove_rig_dir(&self.0);
    }
}

fn addr() -> SessionAddr {
    SessionAddr("payer-observation".into())
}

fn key(cipher: Cipher) -> DeploymentKey {
    DeploymentKey::new(1, &[6; 32]).creating(cipher)
}

async fn create<B: SessionBackend>(store: B, cipher: Cipher) -> Session<B> {
    Session::create(store, addr(), triple(), &key(cipher), false)
        .await
        .unwrap()
}

async fn assert_reopened<B: SessionBackend>(
    store: B,
    cipher: Cipher,
    expected: Option<&BillingBinding>,
    records: usize,
) {
    let session = Session::load(store, addr(), &triple(), &key(cipher))
        .await
        .unwrap();
    assert_eq!(session.operations.owner.billing_binding(), expected);
    assert_eq!(
        Writer::open_log_records(&session)
            .await
            .unwrap()
            .iter()
            .filter(|(_, record)| matches!(record, Record::BillingBinding(_)))
            .count(),
        records
    );
    session.close().await.unwrap();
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

fn live(epoch: u64, payer: BillingOwner) -> PayerObservationKind {
    PayerObservationKind::Live {
        epoch,
        payer: as_observed(payer),
    }
}

fn accept(queried: SessionScope, kind: PayerObservationKind) -> AcceptedPayerObservation {
    AcceptedPayerObservation::before_submission(PayerObservation::from_service(
        queried,
        Instant::now() + WINDOW,
        kind,
    ))
    .expect("a timely fixture observation")
}

async fn open_with_plan<B: SessionBackend>(session: &mut Session<B>, scope: &SessionScope) {
    let generation = session.operations.pending_import_generation();
    session
        .append(
            &[Record::SessionAdopted(Box::new(SessionAdopted {
                send_id: "open".into(),
                plan_identity: "fixture-plan".into(),
                last_ordinal: None,
                opening: Some(SessionOpening {
                    import_generation: generation,
                    principal: json!(scope.owner),
                    scope: raw(scope),
                    setup: vec![PartRef {
                        kind: PartKind::Plan,
                        digest: Digest([1; 32]),
                    }],
                    manifest: json!({"plan_identity": "fixture-plan"}),
                }),
                at_ms: Some(10),
                request_plan_digest: None,
                retention_policy: None,
            }))],
            true,
        )
        .await
        .unwrap();
}

async fn use_session<B: SessionBackend>(session: &mut Session<B>, scope: Option<Value>) {
    session
        .append(&[start("prior-run", scope, false), end("prior-run")], true)
        .await
        .unwrap();
}

async fn adopt_import<B: SessionBackend>(session: &mut Session<B>, scope: &SessionScope) {
    let mut seed = start("seed", Some(raw(scope)), true);
    let Record::RunStart(frozen) = &mut seed else {
        unreachable!("seed fixture is a run start");
    };
    frozen.principal = Some(json!(scope.owner));
    session
        .append_import(
            &[seed, end("seed")],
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
    assert!(session.operations.owner.awaiting_import_admission());
    open_with_plan(session, scope).await;
    assert!(!session.operations.owner.awaiting_import_admission());
}

fn binding(payer: &BillingOwner, episodes: u64) -> BillingBinding {
    BillingBinding::initial(
        payer.billed_to_parent,
        payer.agent_id.clone(),
        payer.project_id.clone(),
        episodes,
    )
    .unwrap()
}

async fn put_binding<B: SessionBackend>(session: &mut Session<B>, binding: &BillingBinding) {
    session
        .append(&[Record::BillingBinding(binding.clone())], true)
        .await
        .unwrap();
}

#[derive(Default)]
struct CountParts(AtomicUsize);

impl PartStore for CountParts {
    async fn store(&self, _: &PartRef, _: &[u8]) -> Result<(), SessionError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

async fn observe<B: SessionBackend>(
    session: &mut Session<B>,
    presented: &BindScope,
    accepted: AcceptedPayerObservation,
    fail_snapshot: bool,
) -> (PayerObservationStatus, Vec<Call>) {
    let calls = Mutex::new(Vec::new());
    let mut parts = SharedParts::new(Box::new(DeploymentParts::default()));
    parts
        .put(PartKind::Plan, &json!({"pending": "fixture"}))
        .unwrap();
    assert_eq!(parts.unstored().len(), 1);
    let store = CountParts::default();
    let mut counted = Counted {
        session,
        calls: &calls,
        fail_snapshot,
    };
    let mut durable = Durable {
        writer: &mut counted,
        parts: &mut parts,
        store: Some(&store),
        media: None,
    };
    let status = decide_accepted_observation(&mut durable, presented, accepted, |seq, records| {
        assert!(matches!(records, [Record::BillingBinding(_)]));
        calls.lock().unwrap().push(Call::Note(seq));
    })
    .await;
    let calls = calls.into_inner().unwrap();
    let append_count = calls
        .iter()
        .filter(|call| matches!(call, Call::Append(_)))
        .count();
    assert_eq!(store.0.load(Ordering::Relaxed), append_count);
    assert_eq!(parts.unstored().len(), usize::from(append_count == 0));
    (status, calls)
}

async fn check<B: SessionBackend>(
    session: &mut Session<B>,
    presented: &BindScope,
    accepted: AcceptedPayerObservation,
    expected_status: PayerObservationStatus,
    expected_binding: Option<&BillingBinding>,
    added: u64,
) {
    let before = (session.next_seq(), session.open_log());
    let (status, mut calls) = observe(session, presented, accepted, false).await;
    assert_eq!(status, expected_status);
    assert_eq!(session.next_seq(), before.0 + added);
    if added == 0 {
        assert_eq!(session.open_log(), before.1);
    } else {
        assert_eq!(added, 1);
        assert_eq!(calls.remove(1), Call::Note(before.0));
    }
    let expected_calls = if matches!(expected_status, Matched | Locked) {
        &[Call::Append(true), Call::Snapshot][..]
    } else {
        &[]
    };
    assert_eq!(calls, expected_calls);
    assert_eq!(session.operations.owner.billing_binding(), expected_binding);
}

#[tokio::test(start_paused = true)]
async fn first_observation_uses_durable_use_even_after_queue_expiry() {
    for cipher in Cipher::ALL {
        for (used, imported, owner, status) in [
            (false, false, a(), Matched),
            (false, false, payer(false, Some("a"), Some("p")), Matched),
            (true, false, payer(false, Some("a"), Some("p")), Matched),
            (true, false, payer(false, None, None), Matched),
            (true, false, a(), Locked),
            (true, true, a(), Locked),
        ] {
            let root = Root::new();
            let mut session = create(root.store(), cipher).await;
            let frozen = scope(5);
            if imported {
                adopt_import(&mut session, &frozen).await;
            } else if used {
                use_session(&mut session, Some(raw(&frozen))).await;
            } else {
                open_with_plan(&mut session, &frozen).await;
            }
            assert_eq!(session.operations.owner.episodes, u64::from(used));
            assert!(session.operations.owner.billing_binding().is_none());
            let expected = if status == Locked {
                BillingBinding::legacy_lock(1).unwrap()
            } else {
                binding(&owner, u64::from(used))
            };
            let accepted = accept(frozen.clone(), live(5, owner));
            tokio::time::advance(WINDOW).await;
            check(
                &mut session,
                &presented(frozen),
                accepted,
                status,
                Some(&expected),
                1,
            )
            .await;
            drop(session);
            assert_reopened(root.store(), cipher, Some(&expected), 1).await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn compares_bound_payers_and_never_replaces_the_original_owner() {
    for cipher in Cipher::ALL {
        for (prior, incoming, epoch, status) in [
            (a(), a(), 5, Matched),
            (a(), a(), 6, Matched),
            (a(), b(), 5, Locked),
            (a(), payer(true, Some("a"), Some("other")), 5, Locked),
            (a(), payer(false, Some("a"), Some("p")), 5, Locked),
            (payer(false, Some("a"), Some("p")), a(), 5, Locked),
            (payer(false, None, None), payer(true, None, None), 5, Locked),
            (
                payer(false, Some("a"), Some("p")),
                payer(false, Some("b"), Some("p")),
                5,
                Matched,
            ),
            (
                payer(false, Some("a"), Some("p")),
                payer(false, Some("a"), Some("other")),
                5,
                Matched,
            ),
        ] {
            let root = Root::new();
            let mut session = create(root.store(), cipher).await;
            let frozen = scope(5);
            open_with_plan(&mut session, &frozen).await;
            let initial = binding(&prior, 0);
            put_binding(&mut session, &initial).await;
            let locked = status == Locked;
            let expected = if locked {
                initial.locked_copy().unwrap()
            } else {
                initial
            };
            let accepted = accept(frozen.clone(), live(epoch, incoming));
            tokio::time::advance(WINDOW).await;
            check(
                &mut session,
                &presented(scope(epoch)),
                accepted,
                status,
                Some(&expected),
                u64::from(locked),
            )
            .await;
            if locked {
                for kind in [live(5, prior), PayerObservationKind::Uncertain] {
                    check(
                        &mut session,
                        &presented(frozen.clone()),
                        accept(frozen.clone(), kind),
                        Locked,
                        Some(&expected),
                        0,
                    )
                    .await;
                }
            }
            drop(session);
            assert_reopened(
                root.store(),
                cipher,
                Some(&expected),
                1 + usize::from(locked),
            )
            .await;
        }
    }
}

fn incomparable(epoch: u64) -> [(PayerObservationKind, PayerObservationStatus); 8] {
    let live = |payer| PayerObservationKind::Live { epoch, payer };
    [
        (live(ObservedPayer::ParentPending), ParentPending),
        (live(ObservedPayer::ParentEnded), ParentEnded),
        (
            live(ObservedPayer::Ordinary(OrdinaryPayer::ParentPending)),
            ParentPending,
        ),
        (
            live(ObservedPayer::Ordinary(OrdinaryPayer::ParentEnded)),
            ParentEnded,
        ),
        (
            live(ObservedPayer::Ordinary(OrdinaryPayer::BlankId)),
            Unverified,
        ),
        (PayerObservationKind::ScopeEnded, ScopeEnded),
        (PayerObservationKind::Uncertain, Uncertain),
        (PayerObservationKind::Unverified, Unverified),
    ]
}

#[tokio::test]
async fn no_comparable_payer_leaves_unlocked_sessions_and_setup_untouched() {
    for cipher in Cipher::ALL {
        for initial in [
            None,
            Some(binding(&payer(false, None, None), 0)),
            Some(binding(&a(), 0)),
        ] {
            let root = Root::new();
            let mut session = create(root.store(), cipher).await;
            let frozen = scope(5);
            open_with_plan(&mut session, &frozen).await;
            if let Some(binding) = initial.as_ref() {
                put_binding(&mut session, binding).await;
            }
            // A chat that no parent ever paid for has nothing to lose by an ordinary stamp.
            let no_parent = initial.as_ref().is_none_or(|b| !b.billed_to_parent());
            for (kind, status) in incomparable(5) {
                let status = match &kind {
                    PayerObservationKind::Live {
                        payer: ObservedPayer::Ordinary(_),
                        ..
                    } if no_parent => NothingToCompare,
                    _ => status,
                };
                check(
                    &mut session,
                    &presented(frozen.clone()),
                    accept(frozen.clone(), kind),
                    status,
                    initial.as_ref(),
                    0,
                )
                .await;
            }
            drop(session);
            assert_reopened(
                root.store(),
                cipher,
                initial.as_ref(),
                usize::from(initial.is_some()),
            )
            .await;
        }
    }
}

#[tokio::test]
async fn refuses_epoch_conflicts_even_on_already_locked_sessions() {
    for cipher in Cipher::ALL {
        for locked in [false, true] {
            let root = Root::new();
            let mut session = create(root.store(), cipher).await;
            open_with_plan(&mut session, &scope(5)).await;
            let initial = binding(&a(), 0);
            put_binding(&mut session, &initial).await;
            let expected = if locked {
                let lock = initial.locked_copy().unwrap();
                put_binding(&mut session, &lock).await;
                lock
            } else {
                initial
            };
            for (presented_epoch, queried_epoch, live_epoch) in
                [(5, 5, 6), (6, 5, 5), (4, 5, 5), (6, 7, 6)]
            {
                check(
                    &mut session,
                    &presented(scope(presented_epoch)),
                    accept(scope(queried_epoch), live(live_epoch, a())),
                    Refused,
                    Some(&expected),
                    0,
                )
                .await;
            }
            check(
                &mut session,
                &presented(scope(4)),
                accept(scope(5), PayerObservationKind::ScopeEnded),
                Refused,
                Some(&expected),
                0,
            )
            .await;
            check(
                &mut session,
                &presented(scope(6)),
                accept(scope(5), live(6, a())),
                if locked { Locked } else { Matched },
                Some(&expected),
                0,
            )
            .await;
            drop(session);
            assert_reopened(
                root.store(),
                cipher,
                Some(&expected),
                1 + usize::from(locked),
            )
            .await;
        }
    }
}

fn principal(module_id: &str) -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: module_id.into(),
    }
}

#[tokio::test]
async fn refuses_foreign_or_unreadable_scopes_before_append_or_lock_disclosure() {
    for cipher in Cipher::ALL {
        for locked in [false, true] {
            let frozen = scope(5);
            let lock = locked.then(|| BillingBinding::legacy_lock(1).unwrap());
            for recorded in [None, Some(json!(["unreadable"])), Some(raw(&frozen))] {
                let root = Root::new();
                let mut session = create(root.store(), cipher).await;
                use_session(&mut session, recorded.clone()).await;
                if let Some(lock) = lock.as_ref() {
                    put_binding(&mut session, lock).await;
                }
                if recorded.as_ref() != Some(&raw(&frozen)) {
                    check(
                        &mut session,
                        &presented(frozen.clone()),
                        accept(frozen.clone(), live(5, a())),
                        Refused,
                        lock.as_ref(),
                        0,
                    )
                    .await;
                } else {
                    for foreign in [
                        SessionScope {
                            owner: principal("foreign"),
                            ..frozen.clone()
                        },
                        SessionScope {
                            scope_ref: "foreign-ref".into(),
                            ..frozen.clone()
                        },
                        SessionScope {
                            sender: Some(principal("another-sender")),
                            ..frozen.clone()
                        },
                        SessionScope {
                            agent_id: Some("other-agent".into()),
                            ..frozen.clone()
                        },
                        SessionScope {
                            agent_id_frozen: true,
                            ..frozen.clone()
                        },
                        SessionScope {
                            flow_id: Some("flow".into()),
                            ..frozen.clone()
                        },
                        SessionScope {
                            run_id: Some("agent-run".into()),
                            ..frozen.clone()
                        },
                    ] {
                        for (shown, queried) in [
                            (&frozen, &foreign),
                            (&foreign, &frozen),
                            (&foreign, &foreign),
                        ] {
                            check(
                                &mut session,
                                &presented(shown.clone()),
                                accept(queried.clone(), live(5, a())),
                                Refused,
                                lock.as_ref(),
                                0,
                            )
                            .await;
                        }
                    }
                    let other = BindScope {
                        kind: ScopeKind::Other,
                        ..presented(frozen.clone())
                    };
                    check(
                        &mut session,
                        &other,
                        accept(frozen.clone(), live(5, a())),
                        Refused,
                        lock.as_ref(),
                        0,
                    )
                    .await;
                }
                drop(session);
                assert_reopened(root.store(), cipher, lock.as_ref(), usize::from(locked)).await;
            }
        }
    }
}

#[tokio::test]
async fn refuses_even_identical_automation_scopes() {
    for cipher in Cipher::ALL {
        let flow = SessionScope {
            flow_id: Some("flow".into()),
            ..scope(5)
        };
        let run = SessionScope {
            run_id: Some("agent-run".into()),
            ..scope(5)
        };
        for frozen in [flow, run] {
            let root = Root::new();
            let mut session = create(root.store(), cipher).await;
            use_session(&mut session, Some(raw(&frozen))).await;
            check(
                &mut session,
                &presented(frozen.clone()),
                accept(frozen.clone(), live(5, a())),
                Refused,
                None,
                0,
            )
            .await;
            drop(session);
            assert_reopened(root.store(), cipher, None, 0).await;
        }
    }
}

#[tokio::test]
async fn compares_owner_rename_by_identity_not_full_scope_equality() {
    for cipher in Cipher::ALL {
        let root = Root::new();
        let mut session = create(root.store(), cipher).await;
        let original = scope(5);
        open_with_plan(&mut session, &original).await;
        let renamed = SessionScope {
            owner: principal("prefrontal"),
            ..scope(6)
        };
        let expected = binding(&a(), 0);
        check(
            &mut session,
            &presented(renamed.clone()),
            accept(original.clone(), live(6, a())),
            Matched,
            Some(&expected),
            1,
        )
        .await;
        check(
            &mut session,
            &presented(original),
            accept(
                SessionScope {
                    scope_epoch: 5,
                    ..renamed
                },
                live(5, a()),
            ),
            Matched,
            Some(&expected),
            0,
        )
        .await;
        drop(session);
        assert_reopened(root.store(), cipher, Some(&expected), 1).await;
    }
}

#[tokio::test(start_paused = true)]
async fn the_deadline_itself_is_too_late_for_submission() {
    let deadline = Instant::now() + WINDOW;
    let observation = PayerObservation::from_service(scope(5), deadline, live(5, a()));
    tokio::time::advance(WINDOW).await;
    assert_eq!(Instant::now(), deadline);
    assert!(AcceptedPayerObservation::before_submission(observation).is_none());
}

#[tokio::test]
async fn refused_log_write_never_calls_note_append_or_confirms_the_poisoned_fold() {
    for cipher in Cipher::ALL {
        let store = MemoryBackend::default();
        let mut session = create(&store, cipher).await;
        let frozen = scope(5);
        open_with_plan(&mut session, &frozen).await;
        let initial = binding(&a(), 0);
        put_binding(&mut session, &initial).await;
        let shown = presented(frozen.clone());
        let before = session.open_log();
        // The initial binding already marked the head as requiring a billing-binding reader.
        // The lock does not rewrite the head, so refuse the next mutation: the log write.
        store.fail_once(0);
        let first = observe(
            &mut session,
            &shown,
            accept(frozen.clone(), live(5, b())),
            false,
        )
        .await;
        assert_eq!(first, (LocalFailure, vec![Call::Append(true)]));
        assert!(session.poisoned());
        assert!(session
            .operations
            .owner
            .billing_binding()
            .unwrap()
            .changed());
        let following = observe(&mut session, &shown, accept(frozen, live(5, a())), false).await;
        assert_eq!(
            following,
            (LocalFailure, vec![Call::Append(true), Call::Snapshot])
        );
        assert_eq!(session.open_log(), before);
        drop(session);
        let saved = store.power_loss();
        assert_reopened(&saved, cipher, Some(&initial), 1).await;
    }
}

#[tokio::test]
async fn snapshot_failure_follows_one_note_append_and_the_lock_survives_reopen() {
    for cipher in Cipher::ALL {
        let root = Root::new();
        let mut session = create(root.store(), cipher).await;
        let frozen = scope(5);
        open_with_plan(&mut session, &frozen).await;
        let initial = binding(&a(), 0);
        put_binding(&mut session, &initial).await;
        let first = session.next_seq();
        let result = observe(
            &mut session,
            &presented(frozen.clone()),
            accept(frozen, live(5, b())),
            true,
        )
        .await;
        assert_eq!(
            result,
            (
                LocalFailure,
                vec![Call::Append(true), Call::Note(first), Call::Snapshot]
            )
        );
        assert_eq!(session.next_seq(), first + 1);
        assert!(!session.poisoned());
        drop(session);
        let lock = initial.locked_copy().unwrap();
        assert_reopened(root.store(), cipher, Some(&lock), 2).await;
    }
}

#[tokio::test]
async fn confirming_an_existing_binding_or_lock_does_not_sync_an_unrelated_record() {
    for cipher in Cipher::ALL {
        for locked in [false, true] {
            let store = MemoryBackend::default();
            let mut session = create(&store, cipher).await;
            let frozen = scope(5);
            open_with_plan(&mut session, &frozen).await;
            let initial = binding(&a(), 0);
            put_binding(&mut session, &initial).await;
            let expected = if locked {
                let lock = initial.locked_copy().unwrap();
                put_binding(&mut session, &lock).await;
                lock
            } else {
                initial
            };
            let event = Record::Event(Event {
                name: "unrelated".into(),
                run_id: None,
                body: None,
            });
            let event_seq = session.append(&[event], false).await.unwrap();
            assert!(Writer::open_log_records(&session)
                .await
                .unwrap()
                .iter()
                .any(|(seq, record)| *seq == event_seq && matches!(record, Record::Event(_))));
            check(
                &mut session,
                &presented(frozen.clone()),
                accept(frozen, live(5, a())),
                if locked { Locked } else { Matched },
                Some(&expected),
                0,
            )
            .await;

            let saved = store.power_loss();
            let reopened = Session::load(&saved, addr(), &triple(), &key(cipher))
                .await
                .unwrap();
            assert_eq!(reopened.operations.owner.billing_binding(), Some(&expected));
            let records = Writer::open_log_records(&reopened).await.unwrap();
            assert!(!records
                .iter()
                .any(|(seq, record)| *seq == event_seq && matches!(record, Record::Event(_))));
        }
    }
}
