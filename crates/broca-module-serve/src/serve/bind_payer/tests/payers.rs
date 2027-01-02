use std::sync::atomic::Ordering;

use broca_session_store::record::{
    HarnessFrozen, ImportReceipt, PartKind, SessionAdopted, SessionOpening,
};
use broca_session_store::setup::SetupStore;

use super::*;

fn linked_without_attribution(project: &str) -> ScopeStamp {
    let mut stamp = stamp(project);
    stamp.project_id = None;
    stamp.attributes.on_behalf_of_agent = None;
    stamp
}

fn append_lock(original: &BillingBinding) -> Vec<BillingBinding> {
    vec![original.clone(), original.locked_copy().unwrap()]
}

#[tokio::test]
async fn payer_comparisons_acknowledge_and_append_only_the_required_binding() {
    let linked = incumbent(true);
    let ordinary_payer = incumbent(false);
    let mut changed_agent = stamp("incumbent");
    changed_agent.attributes.on_behalf_of_agent = Some("fixture-other-agent".into());
    let anonymous = BillingBinding::initial(true, None, None, 0).unwrap();
    for (name, initial, observed, expected) in [
        (
            "linked-same",
            vec![linked.clone()],
            stamp("incumbent"),
            vec![linked.clone()],
        ),
        (
            "linked-no-agent-or-project",
            vec![anonymous.clone()],
            linked_without_attribution("unused"),
            vec![anonymous],
        ),
        (
            "linked-project-changed",
            vec![linked.clone()],
            stamp("different"),
            append_lock(&linked),
        ),
        (
            "linked-flag-lost",
            vec![linked.clone()],
            ordinary("incumbent"),
            append_lock(&linked),
        ),
        (
            "linked-agent-changed",
            vec![linked.clone()],
            changed_agent,
            append_lock(&linked),
        ),
        (
            "ordinary-same",
            vec![ordinary_payer.clone()],
            ordinary("incumbent"),
            vec![ordinary_payer.clone()],
        ),
        (
            "ordinary-changed",
            vec![ordinary_payer.clone()],
            ordinary("different"),
            vec![ordinary_payer.clone()],
        ),
        (
            "ordinary-to-linked",
            vec![ordinary_payer.clone()],
            stamp("incumbent"),
            append_lock(&ordinary_payer),
        ),
        (
            "no-payer-episode-ordinary",
            vec![],
            ordinary("incumbent"),
            vec![BillingBinding::initial(
                false,
                Some("fixture-agent".into()),
                Some("incumbent".into()),
                1,
            )
            .unwrap()],
        ),
        (
            "no-payer-episode-linked",
            vec![],
            stamp("incumbent"),
            vec![BillingBinding::legacy_lock(1).unwrap()],
        ),
    ] {
        let rig = Rig::new(name).await;
        rig.seed(Some(&stored_scope()), &initial, &[]).await;
        rig.open().await;
        let mut ingress = Ingress::new(&rig);
        ingress.declare(TestTiming::default());
        ingress.bind(1, Input::owner(&rig, observed)).await;
        ingress.check(1, true, 1, Reply::Ack).await;
        rig.records(&expected).await;
    }
}

pub(super) async fn adopt(rig: &Rig, stored: &Session<LocalBackend>) -> Record {
    let scope = stored_scope();
    let setup_key = Rig::deployment()
        .setup_key_for(stored.head().cipher())
        .unwrap();
    let backend = rig.backend();
    let (plan, _) = SetupStore::new(&backend, &setup_key)
        .put(PartKind::Plan, br#""{}""#)
        .await
        .unwrap();
    Record::SessionAdopted(Box::new(SessionAdopted {
        send_id: "fixture-open".into(),
        plan_identity: "fixture-plan".into(),
        last_ordinal: None,
        opening: Some(SessionOpening {
            import_generation: stored.operations.pending_import_generation(),
            principal: json!(scope.owner),
            scope: json!(scope),
            setup: vec![plan],
            manifest: json!({
                "plan_identity": "fixture-plan",
                "composition_digest": "fixture-composition",
                "system_digest": "fixture-system",
                "join_version": 1,
                "role_versions": {},
                "tools": [],
                "system_text": "",
            }),
        }),
        at_ms: Some(1),
        request_plan_digest: None,
        retention_policy: None,
    }))
}

#[tokio::test]
async fn a_scoped_session_without_an_episode_gets_one_initial_payer() {
    for (name, observed, expected) in [
        ("no-episode-linked", stamp("incumbent"), incumbent(true)),
        (
            "no-episode-ordinary",
            ordinary("incumbent"),
            incumbent(false),
        ),
    ] {
        let rig = Rig::new(name).await;
        let mut stored = rig.create().await;
        let adoption = adopt(&rig, &stored).await;
        stored.append(&[adoption], true).await.unwrap();
        assert_eq!(stored.operations.owner.episodes, 0);
        drop(stored);
        rig.open().await;
        let mut ingress = Ingress::new(&rig);
        ingress.declare(TestTiming::default());
        ingress.bind(1, Input::owner(&rig, observed)).await;
        ingress.check(1, true, 1, Reply::Ack).await;
        rig.records(&[expected]).await;
    }
}

#[tokio::test]
async fn lock_bypasses_payer_evidence_but_not_expiry_epoch_or_scope() {
    let original = incumbent(true);
    for (name, locked) in [("unlocked-precedence", false), ("locked-precedence", true)] {
        let rig = Rig::new(name).await;
        rig.seed(Some(&stored_scope()), std::slice::from_ref(&original), &[])
            .await;
        rig.open().await;
        let mut ingress = Ingress::new(&rig);
        ingress.declare(TestTiming::default());
        if locked {
            ingress.bind(1, Input::owner(&rig, stamp("changed"))).await;
            ingress.check(1, true, 1, Reply::Ack).await;
            rig.retire().await;
            rig.open().await;
        }
        let mut expired = stamp("changed");
        expired.expires_at_ms = Some(1);
        let mut older = stamp("incumbent");
        older.scope_epoch -= 1;
        let mut other = stamp("incumbent");
        other.scope_ref = "fixture-other-scope".into();
        for (corr, stamp, submissions) in [(2, expired, 0), (3, older, 1), (4, other, 1)] {
            ingress.bind(corr, Input::owner(&rig, stamp)).await;
            ingress
                .check(corr, true, submissions, Reply::Transient)
                .await;
        }
        for (corr, state) in [(5, ParentState::Pending), (6, ParentState::Ended)] {
            let mut observed = stamp("changed");
            observed.parent_state = Some(state);
            ingress.bind(corr, Input::owner(&rig, observed)).await;
            ingress
                .check(
                    corr,
                    true,
                    1,
                    if locked { Reply::Ack } else { Reply::Transient },
                )
                .await;
        }
        let mut unverified = stamp("changed");
        unverified.project_id = Some(" ".into());
        ingress.bind(7, Input::owner(&rig, unverified)).await;
        ingress
            .check(
                7,
                true,
                1,
                if locked { Reply::Ack } else { Reply::Transient },
            )
            .await;
        let expected = if locked {
            append_lock(&original)
        } else {
            vec![original.clone()]
        };
        rig.records(&expected).await;
    }
}

#[tokio::test]
async fn an_open_chat_binds_before_its_first_admission_and_while_it_is_frozen() {
    for case in ["no-scope", "frozen", "awaiting-import"] {
        let rig = Rig::new(case).await;
        let scope = stored_scope();
        let mut stored = rig.create().await;
        let mut records = episode(Some(&scope)).to_vec();
        match case {
            "no-scope" => {
                let Record::RunStart(start) = &mut records[0] else {
                    unreachable!()
                };
                start.scope = None;
            }
            "frozen" => records.push(Record::HarnessFrozen(HarnessFrozen {
                move_id: "fixture-move".into(),
                request_key: "fixture-freeze".into(),
            })),
            "awaiting-import" => {
                let Record::RunStart(start) = &mut records[0] else {
                    unreachable!()
                };
                start.seeded = Some(true);
                stored
                    .append_import(
                        &records,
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
                assert!(stored.operations.owner.awaiting_import_admission());
                records.clear();
            }
            _ => unreachable!(),
        }
        if !records.is_empty() {
            stored.append(&records, true).await.unwrap();
        }
        drop(stored);
        rig.open().await;
        let mut ingress = Ingress::new(&rig);
        ingress.declare(TestTiming::default());
        ingress.bind(1, Input::owner(&rig, stamp("changed"))).await;
        // Like the closed chats in `closed_no_scope_and_waiting_import_admit_the_first_scoped_send`
        // and `a_closed_frozen_chat_binds_unchanged_and_compares_once_the_move_is_called_off`.
        ingress.check(1, true, 1, Reply::Ack).await;
        assert!(guarded(rig.registry.stop_and_seal()).await);
        rig.records(&[]).await;
    }
}

#[tokio::test]
async fn reservation_and_adoption_refusals_precede_payer_eligibility() {
    let rig = Rig::new("reservation-refusal").await;
    drop(rig.create().await);
    rig.open().await;
    let mut ingress = Ingress::new(&rig);
    ingress.declare(TestTiming {
        window: Some(Duration::ZERO),
        ..TestTiming::default()
    });
    rig.resolver
        .refuse_reservation
        .store(true, Ordering::Relaxed);
    ingress.bind(1, Input::owner(&rig, stamp("changed"))).await;
    let completion = ingress.joined().await;
    assert!(matches!(
        completion.refusal,
        Err(ServeError::ScopeRefused(_))
    ));
    assert_eq!(completion.payer.submissions, 0);
    ingress.finish(completion).await;
    ingress.check_reply(1, Reply::OrdinaryError).await;
    rig.records(&[]).await;

    let rig = Rig::new("adoption-refusal").await;
    rig.seed(None, &[], &[]).await;
    rig.open().await;
    let mut ingress = Ingress::new(&rig);
    ingress.declare(TestTiming {
        window: Some(Duration::ZERO),
        ..TestTiming::default()
    });
    ingress.bind(1, Input::owner(&rig, stamp("changed"))).await;
    let completion = ingress.joined().await;
    assert!(matches!(
        completion.refusal,
        Ok(Some(broca_core::AdoptionRefusal::NoRecordedPrincipal))
    ));
    assert_eq!(completion.payer.submissions, 0);
    ingress.finish(completion).await;
    ingress.check_reply(1, Reply::OrdinaryError).await;
    rig.records(&[]).await;
}
