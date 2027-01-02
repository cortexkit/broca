use broca_records::move_fence::left::{left_path, write_left, Left, LeftSession};
use broca_session_store::codec::{hex, Id128};
use broca_session_store::expired::{self, Marker};
use broca_session_store::keys::Cipher;
use broca_session_store::record::{HarnessFrozen, ImportReceipt};

use super::*;

#[tokio::test]
async fn expired_closed_stamps_never_submit_or_publish() {
    for case in ["absent", "different", "owner", "locked"] {
        let rig = Rig::new(&format!("expired-closed-{case}")).await;
        if case != "absent" {
            let initial = incumbent(true);
            let lock = initial.locked_copy().unwrap();
            let extra = (case == "locked").then_some(Record::BillingBinding(lock));
            rig.seed(Some(&stored_scope()), &[initial], extra.as_slice())
                .await;
        }
        let before = rig.position().await;
        #[cfg(feature = "test-clock")]
        let syncs = {
            let syncs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let count = syncs.clone();
            broca_session_store::backend::before_next_log_sync_for_test(
                StorageClass::Ordinary.store_root(&rig.root),
                move || {
                    count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Ok(())
                },
            );
            syncs
        };
        let mut ingress = Ingress::new(&rig);
        ingress.declare(TestTiming::default());
        let mut expired = stamp("expired-project");
        expired.expires_at_ms = Some(1);
        let input = if case == "different" {
            Input::other(&rig, different_owner(expired))
        } else {
            Input::owner(&rig, expired)
        };
        ingress.bind(1, input).await;
        ingress.check(1, true, 0, Reply::Transient).await;
        assert!(ingress.routes.by_channel.is_empty(), "{case}");
        assert_eq!(rig.registry.slot_state(&rig.key), None, "{case}");
        assert_eq!(rig.position().await, before, "{case}");
        #[cfg(feature = "test-clock")]
        assert_eq!(syncs.load(std::sync::atomic::Ordering::SeqCst), 0, "{case}");
    }
}

pub(super) fn mark_left(rig: &Rig, incarnation: &[u8; 16]) {
    let triple = triple(&rig.key);
    write_left(
        &rig.root,
        &session_addr(&rig.key),
        &Left::new(
            LeftSession {
                project_root: triple.project_root,
                harness: triple.harness,
                session: triple.session,
            },
            "fixture-move",
            "fixture-leave",
            2,
            hex(incarnation),
            true,
        ),
    )
    .unwrap();
}

#[tokio::test]
async fn different_closed_owner_keeps_ordinary_result_even_when_same_owner_would_refuse() {
    for case in ["reference-and-epoch", "frozen", "unadmitted", "left"] {
        let rig = Rig::new(&format!("different-closed-{case}")).await;
        let mut stored = rig.create().await;
        let mut records = episode(Some(&stored_scope())).to_vec();
        if case == "frozen" {
            records.push(Record::HarnessFrozen(HarnessFrozen {
                move_id: "fixture-move".into(),
                request_key: "fixture-freeze".into(),
            }));
        }
        if case == "unadmitted" {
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
        } else {
            records.insert(0, Record::BillingBinding(incumbent(true)));
            stored.append(&records, true).await.unwrap();
        }
        if case == "left" {
            mark_left(&rig, &stored.head().incarnation.0);
        }
        drop(stored);

        let before = rig.position().await.unwrap();
        let mut ingress = Ingress::new(&rig);
        ingress.declare(TestTiming::default());
        ingress
            .bind(1, Input::other(&rig, different_owner(stamp("changed"))))
            .await;
        ingress.check(1, true, 0, Reply::Ack).await;
        assert_eq!(rig.position().await, Some(before), "{case}");
        assert_eq!(rig.registry.slot_state(&rig.key), None, "{case}");
    }
}

#[tokio::test]
async fn closed_no_scope_is_not_authority_even_with_the_owners_reservation() {
    let rig = Rig::new("closed-no-scope-reserved").await;
    let mut stored = rig.create().await;
    let mut records = episode(Some(&stored_scope()));
    let Record::RunStart(start) = &mut records[0] else {
        unreachable!()
    };
    start.scope = None;
    stored.append(&records, true).await.unwrap();
    drop(stored);
    let scope = stored_scope();
    *rig.resolver.named_reservation.lock().unwrap() = Some(ScopeReservation {
        owner: scope.owner,
        scope_ref: scope.scope_ref,
    });
    let before = rig.position().await.unwrap();
    let mut ingress = Ingress::new(&rig);
    install_for_test(
        &mut ingress.routes,
        Declarations::default(),
        TestTiming::default(),
    );
    ingress.bind(1, Input::owner(&rig, stamp("changed"))).await;
    ingress.check(1, false, 0, Reply::Ack).await;
    ingress.declare(TestTiming::default());
    ingress.bind(2, Input::owner(&rig, stamp("changed"))).await;
    ingress.check(2, true, 0, Reply::Ack).await;
    // Drop the reservation before taking an unstamped route: it is supposed to restrict it.
    *rig.resolver.named_reservation.lock().unwrap() = None;
    let mut unstamped = Input::owner(&rig, stamp("changed"));
    unstamped.stamp = None;
    ingress.bind(3, unstamped).await;
    ingress.check(3, false, 0, Reply::Ack).await;
    assert_eq!(rig.registry.slot_state(&rig.key), None);
    assert_eq!(rig.position().await, Some(before));
    rig.records(&[]).await;
}

#[tokio::test]
async fn closed_adoption_and_reservation_errors_take_precedence_over_stamp_expiry() {
    for reservation in [false, true] {
        let rig = Rig::new(&format!("closed-specific-refusal-{reservation}")).await;
        if reservation {
            rig.resolver
                .refuse_reservation
                .store(true, std::sync::atomic::Ordering::Relaxed);
        } else {
            rig.seed(None, &[], &[]).await;
        }
        let before = rig.position().await;
        let mut ingress = Ingress::new(&rig);
        ingress.declare(TestTiming::default());
        let mut expired = stamp("changed");
        expired.expires_at_ms = Some(1);
        ingress.bind(1, Input::owner(&rig, expired)).await;
        let completion = ingress.joined().await;
        if reservation {
            assert!(matches!(
                completion.refusal,
                Err(ServeError::ScopeRefused(_))
            ));
        } else {
            assert!(matches!(
                completion.refusal,
                Ok(Some(AdoptionRefusal::NoRecordedPrincipal))
            ));
        }
        assert_eq!(completion.payer.submissions, 0);
        ingress.finish(completion).await;
        ingress.check_reply(1, Reply::OrdinaryError).await;
        assert!(ingress.routes.by_channel.is_empty());
        assert_eq!(rig.position().await, before);
    }
}

#[tokio::test]
async fn a_deleted_address_can_bind_without_a_payer_observation() {
    for policy_deleted in [None, Some(true)] {
        let rig = Rig::new(&format!("closed-deletion-{policy_deleted:?}")).await;
        expired::write(
            &StorageClass::Ephemeral.store_root(&rig.root),
            &SessionAddr(session_addr(&rig.key)),
            &Id128([5; 16]),
            Marker {
                format: 1,
                triple: triple(&rig.key),
                expired_at_ms: 1,
                deleted_at_ms: None,
                seq: 1,
                next_tag: 1,
                next_notice_seq: 1,
                runs: vec![],
                history_version: None,
                policy_deleted,
            },
            Cipher::None,
            &Rig::deployment(),
        )
        .unwrap();
        let mut ingress = Ingress::new(&rig);
        ingress.declare(TestTiming::default());
        ingress.bind(1, Input::owner(&rig, stamp("changed"))).await;
        ingress.check(1, true, 0, Reply::Ack).await;
        assert_eq!(rig.position().await, None);
    }
}

#[tokio::test]
async fn a_closed_bind_that_needs_repair_opens_and_observes_the_repaired_actor() {
    let rig = Rig::new("closed-repair-dependent").await;
    let original = incumbent(true);
    let mut records = vec![Record::BillingBinding(original.clone())];
    records.extend(episode(Some(&stored_scope())));
    reopened::store_damaged(&rig, &records).await;
    let damaged = rig.position().await.unwrap();
    let backend = rig.backend();
    let read = Session::view(
        &backend,
        SessionAddr(session_addr(&rig.key)),
        &triple(&rig.key),
        &Rig::deployment(),
    )
    .await;
    assert!(matches!(
        read,
        Err(broca_session_store::session::SessionError::NeedsRecovery)
    ));

    let mut ingress = Ingress::new(&rig);
    ingress.declare(TestTiming {
        window: Some(LONG_WINDOW),
        ..TestTiming::default()
    });
    ingress.bind(1, Input::owner(&rig, stamp("changed"))).await;
    ingress.check(1, true, 1, Reply::Ack).await;
    let repaired = rig.position().await.unwrap();
    assert_ne!(damaged, repaired);
    assert_eq!(rig.registry.slot_state(&rig.key), Some("open"));
    let view = Session::view(
        &backend,
        SessionAddr(session_addr(&rig.key)),
        &triple(&rig.key),
        &Rig::deployment(),
    )
    .await
    .unwrap();
    // The ordinary repair conservatively locks spending through the head; it does not append
    // an observation record. Distinguish the effective binding from the actual payer rows.
    assert_eq!(view.head().billing_uncertain, Some(true));
    assert_eq!(
        view.operations.owner.billing_binding(),
        Some(&original.locked_copy().unwrap())
    );
    let mut payer_rows = vec![];
    view.visit_records(|_, record| {
        if let Record::BillingBinding(binding) = record {
            payer_rows.push(binding.clone());
        }
    })
    .await
    .unwrap();
    assert_eq!(payer_rows, vec![original]);
    assert_eq!(view.open_log(), (repaired.log, repaired.len));

    ingress
        .bind(2, Input::owner(&rig, stamp("incumbent")))
        .await;
    ingress.check(2, true, 1, Reply::Ack).await;
    assert_eq!(rig.position().await, Some(repaired));
}

#[tokio::test]
async fn closed_read_and_lease_refusals_do_not_echo_the_bind_identity() {
    use broca_core::{lease_key_for, LeaseStore};

    let rig = Rig::new("closed-privacy-session-sentinel").await;
    rig.seed(Some(&stored_scope()), &[incumbent(true)], &[])
        .await;
    let before = rig.position().await;
    let marker_folder = StorageClass::Ephemeral
        .store_root(&rig.root)
        .join("expired");
    std::fs::create_dir_all(&marker_folder).unwrap();
    let broken_marker = marker_folder.join(session_addr(&rig.key));
    std::fs::write(&broken_marker, b"caller/payer/project sentinel").unwrap();
    let left_mark = left_path(&rig.root, &session_addr(&rig.key));
    let mut ingress = Ingress::new(&rig);
    ingress.declare(TestTiming::default());
    for (corr, submissions) in [(1, 0), (2, 1), (3, 1)] {
        if corr == 2 {
            std::fs::create_dir_all(left_mark.parent().unwrap()).unwrap();
            std::fs::write(&left_mark, b"caller/payer/project sentinel").unwrap();
        }
        let held = (corr == 3).then(|| {
            FileLeaseStore::new(rig.root.join("leases"))
                .acquire(&lease_key_for(&rig.key))
                .unwrap()
        });
        ingress
            .bind(
                corr,
                Input::owner(&rig, stamp("project-and-payer-sentinel")),
            )
            .await;
        let completed = ingress.joined().await;
        assert_eq!(completed.payer.submissions, submissions);
        if corr == 1 {
            // The bind already returned this history-read error before closed confirmations
            // existed. Keep that error; it is not the refusal of a closed observation.
            let debug = format!("{:?}", completed.refusal);
            assert!(debug.contains("session history unreadable"));
            for sentinel in [
                "closed-privacy-session-sentinel",
                "project-and-payer-sentinel",
                "caller/payer/project sentinel",
            ] {
                assert!(!debug.contains(sentinel));
            }
            ingress.finish(completed).await;
            ingress.check_reply(corr, Reply::OrdinaryError).await;
            std::fs::remove_file(&broken_marker).unwrap();
        } else {
            assert_eq!(
                format!("{:?}", completed.refusal),
                "Err(Transient(\"session payer could not be confirmed\"))"
            );
            ingress.finish(completed).await;
            ingress.check_reply(corr, Reply::Transient).await;
            if corr == 2 {
                std::fs::remove_file(&left_mark).unwrap();
            }
        }
        drop(held);
    }
    assert_eq!(rig.position().await, before);
    assert!(ingress.routes.by_channel.is_empty());
}
