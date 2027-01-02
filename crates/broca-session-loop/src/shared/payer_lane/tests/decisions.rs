use broca_core::payer_observation::ObservedPayer;
use broca_protocol::PauseReason;
use broca_session_store::codec::Id128;
use broca_session_store::record::{
    CancelPoint, CancelRequest, ChangeIntent, ChangeKind, HarnessFrozen, Pause, Retention,
    RetentionEvent, SessionHold,
};
use broca_session_store::session::Carry;

use super::*;
use PayerRefusal::{
    LocalFailure, NoUsableAnswer, OwnerChanged, ParentEnded, ParentPending, ScopeEnded,
};

#[tokio::test]
async fn arm_requires_a_healthy_bound_writer_but_accepts_a_lock() {
    let store = MemoryBackend::default();
    let mut session = create(&store, Cipher::None).await;
    let (mut client, mut link) = ActorWriter::new(&session, None);
    let before = session.next_seq();
    assert!(matches!(
        arm(&mut client, &mut link, &mut session).await,
        Err(SessionError::BillingBindingRefused(_))
    ));
    assert!(client.payer.is_none() && link.payer.is_none());
    assert_eq!(session.next_seq(), before);

    bound(&mut session, a()).await;
    let lock = session
        .operations
        .owner
        .billing_binding()
        .unwrap()
        .locked_copy()
        .unwrap();
    session
        .append(&[Record::BillingBinding(lock)], true)
        .await
        .unwrap();
    arm(&mut client, &mut link, &mut session).await.unwrap();
    let before = session.next_seq();
    let changed = prepare(&handle(&client), live(1, a()), &mut link, &mut session).await;
    assert_eq!(
        changed.unwrap_err(),
        OwnerChanged,
        "the lock wins without a run or scope"
    );
    assert_eq!(session.next_seq(), before);

    let (mut fresh, mut fresh_link) = ActorWriter::new(&session, None);
    store.fail_once(0);
    assert!(session.append(&[event()], true).await.is_err());
    let before = session.next_seq();
    assert!(matches!(
        arm(&mut fresh, &mut fresh_link, &mut session).await,
        Err(SessionError::Poisoned)
    ));
    assert!(fresh.payer.is_none() && fresh_link.payer.is_none());
    assert_eq!(
        prepare(&handle(&client), live(1, b()), &mut link, &mut session)
            .await
            .unwrap_err(),
        LocalFailure
    );
    assert_eq!(session.next_seq(), before);
}

#[tokio::test]
async fn refuses_the_wrong_identity_scope_or_binding_before_writing() {
    let store = MemoryBackend::default();
    let mut actual = create(&store, Cipher::None).await;
    let old_disk = store.power_loss();
    let mut unbound = reopen(&old_disk, Cipher::None).await;
    unbound
        .append(&[start(RUN, Some(raw(&scope(2))), false)], true)
        .await
        .unwrap();
    bound(&mut actual, a()).await;
    actual
        .append(&[start(RUN, Some(raw(&scope(2))), false)], true)
        .await
        .unwrap();
    let (mut client, mut link) = ActorWriter::new(&actual, None);
    arm(&mut client, &mut link, &mut actual).await.unwrap();
    let before = actual.next_seq();
    let mut wrong_triple = triple();
    wrong_triple.harness = "foreign-harness".into();
    let mut wrong_scope = scope(2);
    wrong_scope.scope_ref = "foreign-scope".into();
    let identity_cases = [
        (wrong_triple, scope(2), 2),
        (triple(), wrong_scope, 2),
        (triple(), scope(1), 1),
    ];
    for (triple, scope, epoch) in identity_cases {
        let wrong = client.payer_handle(triple, scope, RUN.into()).unwrap();
        assert_eq!(
            prepare(&wrong, live(epoch, b()), &mut link, &mut actual)
                .await
                .unwrap_err(),
            LocalFailure
        );
        assert_eq!(actual.next_seq(), before);
    }

    let handle = client.payer_handle(triple(), scope(2), RUN.into()).unwrap();
    let other_store = MemoryBackend::default();
    let mut other = session(&other_store).await;
    assert_eq!(other.head().triple, actual.head().triple);
    assert_ne!(other.head().session_id, actual.head().session_id);
    let before = other.next_seq();
    assert_eq!(
        prepare(&handle, live(2, b()), &mut link, &mut other)
            .await
            .unwrap_err(),
        LocalFailure
    );
    assert_eq!(other.next_seq(), before);
    assert!(!other.operations.owner.billing_binding().unwrap().changed());

    // The reopened copy from before the binding has the same internal session id.
    assert_eq!(unbound.head().session_id, actual.head().session_id);
    let before = unbound.next_seq();
    assert_eq!(
        prepare(&handle, live(2, b()), &mut link, &mut unbound)
            .await
            .unwrap_err(),
        LocalFailure
    );
    assert!(unbound.operations.owner.billing_binding().is_none());
    assert_eq!(unbound.next_seq(), before);

    for recorded in [None, Some(serde_json::json!({"invalid": true}))] {
        let store = MemoryBackend::default();
        let mut session = create(&store, Cipher::None).await;
        bound(&mut session, a()).await;
        session
            .append(&[start(RUN, recorded.clone(), false)], true)
            .await
            .unwrap();
        assert_eq!(session.operations.owner.scope, recorded);
        let (mut client, mut link) = ActorWriter::new(&session, None);
        arm(&mut client, &mut link, &mut session).await.unwrap();
        let before = session.next_seq();
        assert_eq!(
            prepare(
                &super::handle(&client),
                live(1, b()),
                &mut link,
                &mut session
            )
            .await
            .unwrap_err(),
            LocalFailure
        );
        assert_eq!(session.next_seq(), before);
        assert!(!session
            .operations
            .owner
            .billing_binding()
            .unwrap()
            .changed());
    }
}

#[tokio::test]
async fn handoff_uses_the_existing_payer_comparison_and_its_durable_lock() {
    use broca_core::payer_observation::PayerObservationKind::{Live, Uncertain, Unverified};

    let ordinary = payer(false, Some("a"), Some("p"));
    let nameless = payer(true, None, None);
    let cases = [
        (a(), live(2, a()), Ok(()), false),
        (a(), live(1, b()), Err(OwnerChanged), true),
        (
            a(),
            live(1, payer(true, Some("a"), Some("other-project"))),
            Err(OwnerChanged),
            true,
        ),
        (a(), live(1, ordinary.clone()), Err(OwnerChanged), true),
        (
            ordinary.clone(),
            live(1, ordinary.clone()),
            Err(LocalFailure),
            false,
        ),
        (ordinary, live(1, a()), Err(OwnerChanged), true),
        (nameless.clone(), live(1, nameless), Ok(()), false),
        (
            a(),
            Live {
                epoch: 1,
                payer: ObservedPayer::ParentPending,
            },
            Err(ParentPending),
            false,
        ),
        (
            a(),
            Live {
                epoch: 1,
                payer: ObservedPayer::ParentEnded,
            },
            Err(ParentEnded),
            false,
        ),
        (
            a(),
            PayerObservationKind::ScopeEnded,
            Err(ScopeEnded),
            false,
        ),
        (a(), Uncertain, Err(NoUsableAnswer), false),
        (a(), Unverified, Err(NoUsableAnswer), false),
    ];
    for (prior, observed, expected, locked) in cases {
        let store = MemoryBackend::default();
        let mut session = create(&store, Cipher::None).await;
        bound(&mut session, prior.clone()).await;
        session
            .append(&[start(RUN, Some(raw(&scope(1))), false)], true)
            .await
            .unwrap();
        let before = session.next_seq();
        let (mut client, mut link) = ActorWriter::new(&session, None);
        arm(&mut client, &mut link, &mut session).await.unwrap();
        let result = prepare(&handle(&client), observed, &mut link, &mut session)
            .await
            .and_then(PayerClaim::claim);
        assert_eq!(result, expected);
        assert_eq!(session.next_seq(), before + u64::from(locked));
        let saved = store.power_loss();
        let disk = reopen(&saved, Cipher::None).await;
        let binding = disk.operations.owner.billing_binding().unwrap();
        assert_eq!(binding.changed(), locked);
        assert_eq!(binding.billed_to_parent(), prior.billed_to_parent);
        assert_eq!(binding.agent_id(), prior.agent_id.as_deref());
        assert_eq!(binding.project_id(), prior.project_id.as_deref());
    }
}

fn ineligible_records() -> [Record; 6] {
    [
        Record::CancelRequest(CancelRequest {
            run_id: RUN.into(),
            at: CancelPoint::Now,
            reason: None,
        }),
        Record::Pause(Pause {
            run_id: RUN.into(),
            reason: PauseReason::ToolHeld,
            ts_ms: Some(2),
            error: None,
            account_limit: None,
            spend_limit: None,
            unsettled: None,
            routing_admission: None,
        }),
        end(RUN),
        Record::SessionHold(SessionHold {
            on: true,
            rev: 1,
            reason: None,
            at_ms: 2,
        }),
        Record::HarnessFrozen(HarnessFrozen {
            move_id: "move".into(),
            request_key: "freeze".into(),
        }),
        Record::Retention(Retention {
            event: RetentionEvent::Released,
            at_ms: 3,
            policy: None,
        }),
    ]
}

#[tokio::test]
async fn loss_of_eligibility_revokes_claims_but_does_not_skip_comparison() {
    for (index, record) in ineligible_records().into_iter().enumerate() {
        let store = MemoryBackend::default();
        let mut session = session(&store).await;
        let (mut client, mut link) = ActorWriter::new(&session, None);
        arm(&mut client, &mut link, &mut session).await.unwrap();
        let handle = handle(&client);
        let claim_first = prepare(&handle, live(1, a()), &mut link, &mut session)
            .await
            .unwrap();
        let revoke_first = prepare(&handle, live(1, a()), &mut link, &mut session)
            .await
            .unwrap();
        assert_eq!(claim_first.claim(), Ok(()));
        session.append(&[record], true).await.unwrap();
        assert_eq!(revoke_first.claim(), Err(LocalFailure));
        let before = session.next_seq();
        let unchanged = prepare(&handle, live(1, a()), &mut link, &mut session).await;
        assert_eq!(unchanged.unwrap_err(), LocalFailure);
        assert_eq!(session.next_seq(), before);
        if index != 5 {
            assert_eq!(
                prepare(&handle, live(1, b()), &mut link, &mut session)
                    .await
                    .unwrap_err(),
                OwnerChanged
            );
            assert_eq!(session.next_seq(), before + 1);
            let saved = store.power_loss();
            assert!(reopen(&saved, Cipher::None)
                .await
                .operations
                .owner
                .billing_binding()
                .unwrap()
                .changed());
        }
    }
}

#[tokio::test]
async fn wrong_run_cannot_claim_but_can_lock_and_an_open_change_cannot_lock() {
    for change_open in [false, true] {
        let store = MemoryBackend::default();
        let mut session = session(&store).await;
        let (mut client, mut link) = ActorWriter::new(&session, None);
        arm(&mut client, &mut link, &mut session).await.unwrap();
        let handle = client
            .payer_handle(triple(), scope(1), "earlier-run".into())
            .unwrap();
        if change_open {
            session
                .append(
                    &[Record::ChangeIntent(ChangeIntent {
                        change: Id128([3; 16]),
                        kind: ChangeKind::LedgerSeal,
                        cut: None,
                    })],
                    true,
                )
                .await
                .unwrap();
        }
        let before = session.next_seq();
        assert_eq!(
            prepare(&handle, live(1, a()), &mut link, &mut session)
                .await
                .unwrap_err(),
            LocalFailure
        );
        assert_eq!(session.next_seq(), before);
        let expected = if change_open {
            LocalFailure
        } else {
            OwnerChanged
        };
        assert_eq!(
            prepare(&handle, live(1, b()), &mut link, &mut session)
                .await
                .unwrap_err(),
            expected
        );
        assert_eq!(session.next_seq(), before + u64::from(!change_open));
        assert_eq!(
            session
                .operations
                .owner
                .billing_binding()
                .unwrap()
                .changed(),
            !change_open
        );
        assert_eq!(handle.lifetimes.live(), !change_open);
    }
}

#[tokio::test]
async fn owner_change_blocks_the_original_payer_after_seal_and_reopen() {
    let store = MemoryBackend::default();
    let mut session = session(&store).await;
    let (mut client, mut link) = ActorWriter::new(&session, None);
    arm(&mut client, &mut link, &mut session).await.unwrap();
    let old = handle(&client);
    let claim = prepare(&old, live(1, a()), &mut link, &mut session)
        .await
        .unwrap();
    assert_eq!(
        prepare(&old, live(1, b()), &mut link, &mut session)
            .await
            .unwrap_err(),
        OwnerChanged
    );
    session.seal_ledger(&Carry::default(), 2000).await.unwrap();
    drop(session);
    let mut reopened = reopen(&store, Cipher::None).await;
    let before = reopened.next_seq();
    assert_eq!(claim.claim(), Err(LocalFailure));
    assert_eq!(
        prepare(&old, live(1, a()), &mut link, &mut reopened)
            .await
            .unwrap_err(),
        OwnerChanged
    );
    assert_eq!(reopened.next_seq(), before);
}
