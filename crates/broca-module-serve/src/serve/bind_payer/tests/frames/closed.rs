use broca_core::{lease_key_for, LeaseStore};
use broca_session_loop::session_payer::{decide_payer, PayerDecision};

use super::*;

fn head_request(epoch: u64, corr: u64) -> Frame {
    frame(
        FrameType::Request,
        ROUTE,
        epoch.try_into().unwrap(),
        corr,
        serde_json::to_vec(&json!({"method": "session.head", "params": {}})).unwrap(),
    )
}

#[tokio::test]
async fn a_closed_lock_is_synced_before_ack_and_preserves_read_access_not_spending() {
    for cipher in Cipher::ALL {
        let rig = Rig::new(&format!("frame-closed-locked-{}", cipher.label())).await;
        let original = incumbent(true);
        rig.seed_with(
            &Rig::deployment().creating(cipher),
            Some(&stored_scope()),
            std::slice::from_ref(&original),
            &[],
        )
        .await;
        let mut peer = Peer::connect(&rig, long_window()).await;
        for (corr, payer) in [
            (BIND, "incumbent"),
            (BIND + 1, "changed"),
            (BIND + 2, "incumbent"),
        ] {
            peer.bind(&rig, corr, stamp(payer)).await;
            acknowledged(&peer.recv().await, corr);
            peer.send(head_request(corr, corr + 900)).await;
            expect_header(
                &peer.recv().await,
                FrameType::Response,
                ROUTE,
                corr as u32,
                corr + 900,
            );
        }
        peer.finish().await;
        let lock = original.locked_copy().unwrap();
        let mut reopened = rig.check_records(&[original, lock]).await;
        let payer_a = broca_subc::subc_plane::observe_owner_bind_payer(
            &stored_scope(),
            Some(&stamp("incumbent")),
            true,
            Instant::now() + LONG_WINDOW,
        );
        assert!(matches!(
            decide_payer(&mut reopened, &stored_scope(), Some(payer_a)).await,
            Ok(PayerDecision::Changed)
        ));
    }
}

#[tokio::test]
async fn returning_payer_reads_a_locked_chat_after_a_fresh_registry_opens() {
    use broca_module::retention::RetentionService;
    use broca_session_store::record::{Retention, RetentionEvent};
    use cortexkit_role_llm_runner::session_retention::{Keep, RetentionPolicy};

    let name = "frame-returning-payer-fresh-registry";
    let rig = Rig::new(name).await;
    let original = incumbent(true);
    let policy = RetentionPolicy::new(Keep::forever(), 0, false, false);
    rig.seed(
        Some(&stored_scope()),
        std::slice::from_ref(&original),
        &[Record::Retention(Retention {
            event: RetentionEvent::Set,
            at_ms: 3,
            policy: Some(serde_json::to_value(policy).unwrap()),
        })],
    )
    .await;
    rig.open().await;
    let mut previous = Peer::connect(&rig, long_window()).await;
    let mut changed = stamp("changed");
    changed.kind = ScopeKind::Ephemeral;
    changed.scope_epoch += 1;
    previous.bind(&rig, BIND, changed).await;
    acknowledged(&previous.recv().await, BIND);
    previous.finish().await;
    rig.retire().await;
    drop(rig);

    let restarted = Rig::new(name).await;
    restarted.registry.set_retention_service(Arc::new(
        RetentionService::new(
            &restarted.root,
            Arc::new(FileLeaseStore::new(restarted.root.join("leases"))),
        )
        .unwrap(),
    ));
    assert_eq!(restarted.registry.slot_state(&restarted.key), None);
    let mut restored = stamp("incumbent");
    restored.kind = ScopeKind::Ephemeral;
    restored.scope_epoch += 2;
    let mut current = Peer::connect(&restarted, long_window()).await;
    let mut stale = restored.clone();
    stale.scope_epoch = stored_scope().scope_epoch - 1;
    let mut other_scope = restored.clone();
    other_scope.scope_ref = "fixture-different-scope".into();
    for (offset, was_closed) in [(0, true), (3, false)] {
        for (corr, invalid) in [(BIND + offset, &stale), (BIND + offset + 1, &other_scope)] {
            current.bind(&restarted, corr, invalid.clone()).await;
            refused(&current.recv().await, corr);
        }
        if was_closed {
            assert_eq!(restarted.registry.slot_state(&restarted.key), None);
        }
        let corr = BIND + offset + 2;
        current.bind(&restarted, corr, restored.clone()).await;
        acknowledged(&current.recv().await, corr);
        current.send(head_request(corr, corr + 900)).await;
        expect_header(
            &current.recv().await,
            FrameType::Response,
            ROUTE,
            corr as u32,
            corr + 900,
        );
    }
    current.finish().await;
    let lock = original.locked_copy().unwrap();
    let mut stored = restarted.check_records(&[original, lock]).await;
    let restored_scope = super::super::super::super::to_bind_scope(&restored, Some(&owner())).scope;
    let payer = broca_subc::subc_plane::observe_owner_bind_payer(
        &restored_scope,
        Some(&restored),
        true,
        Instant::now() + LONG_WINDOW,
    );
    assert!(matches!(
        decide_payer(&mut stored, &restored_scope, Some(payer)).await,
        Ok(PayerDecision::Changed)
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_closed_lock_progresses_after_cancel_timeout_replace_or_disconnect() {
    for end in ["cancel", "timeout", "replace", "disconnect"] {
        let rig = Rig::new(&format!("frame-closed-detach-{end}")).await;
        let original = incumbent(true);
        rig.seed(Some(&stored_scope()), std::slice::from_ref(&original), &[])
            .await;
        let old_corr = BIND - 1;
        let mut other = Input::owner(&rig, stamp("incumbent"));
        other.session.push_str("-other");
        let timing = if end == "timeout" {
            TestTiming::default()
        } else {
            long_window()
        };
        let mut peer = Peer::connect(&rig, timing).await;
        peer.send(other.clone().frame(old_corr)).await;
        acknowledged(&peer.recv().await, old_corr);
        let mut cut = WalCut::arm_lock(&rig);
        peer.bind(&rig, BIND, stamp("changed")).await;
        cut.held().await;
        peer.route_probe(BIND, false).await;
        peer.route_probe(old_corr, true).await;
        peer.health(50).await;

        match end {
            "cancel" => {
                peer.goodbye(ROUTE, BIND as u32).await;
                peer.health(51).await;
            }
            "timeout" => refused(&peer.recv().await, BIND),
            "replace" => {
                peer.send(other.frame(BIND + 1)).await;
                acknowledged(&peer.recv().await, BIND + 1);
            }
            "disconnect" => {
                peer.finish().await;
                cut.release(Ok(()));
                rig.open().await;
                rig.records(&[original.clone(), original.locked_copy().unwrap()])
                    .await;
                continue;
            }
            _ => unreachable!(),
        }
        cut.release(Ok(()));
        // Opening waits until the accepted write closes. Health and route probes would see a
        // stray acknowledgement before their own replies, even if the stale route was removed.
        rig.open().await;
        peer.route_probe(BIND, false).await;
        peer.route_probe(if end == "replace" { BIND + 1 } else { old_corr }, true)
            .await;
        peer.finish().await;
        rig.records(&[original.clone(), original.locked_copy().unwrap()])
            .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_closed_sync_failure_is_sanitized_and_the_retry_reads_the_single_lock() {
    let rig = Rig::new("closed-sync-session-sentinel").await;
    let original = incumbent(true);
    rig.seed(Some(&stored_scope()), std::slice::from_ref(&original), &[])
        .await;
    let mut peer = Peer::connect(&rig, long_window()).await;
    let mut cut = WalCut::arm_lock(&rig);
    peer.bind(&rig, BIND, stamp("project-and-payer-sentinel"))
        .await;
    cut.held().await;
    cut.release(Err(io::Error::other(
        "session/payer/caller/project sentinel",
    )));
    refused(&peer.recv().await, BIND);
    peer.route_probe(BIND, false).await;
    peer.bind(&rig, BIND + 1, stamp("incumbent")).await;
    acknowledged(&peer.recv().await, BIND + 1);
    peer.finish().await;
    rig.records(&[original.clone(), original.locked_copy().unwrap()])
        .await;
}

#[tokio::test]
async fn a_prior_frames_stalled_output_cannot_keep_a_confirmed_closed_proof_alive() {
    let rig = Rig::new("closed-egress-stall").await;
    rig.seed(Some(&stored_scope()), &[incumbent(true)], &[])
        .await;
    let ready = Arc::new(TestPause::default());
    let timing = TestTiming {
        before_result: Some(ready.clone()),
        window: Some(LONG_WINDOW),
        ..Default::default()
    };
    let mut state = crate::stall::State::new();
    state.gate = Some(crate::stall::Gate {
        phase: crate::stall::Phase::EgressSend,
        entered: Default::default(),
        release: Default::default(),
    });
    let state = Arc::new(state);
    let gate = state.gate.as_ref().unwrap();
    let mut stalled = Peer::connect_with_reader(&rig, timing, Some(state.clone())).await;
    let mut other = Peer::connect(&rig, long_window()).await;
    stalled.bind(&rig, BIND, stamp("incumbent")).await;
    guarded(ready.reached.notified()).await;

    stalled
        .send(frame(FrameType::Ping, 0, 0, 500, vec![]))
        .await;
    guarded(gate.entered.notified()).await;
    ready.release.notify_one();
    tokio::time::pause();
    tokio::time::advance(LONG_WINDOW).await;
    tokio::time::resume();

    rig.open().await;
    other.bind(&rig, BIND, stamp("incumbent")).await;
    acknowledged(&other.recv().await, BIND);
    gate.release.notify_one();
    expect_header(&stalled.recv().await, FrameType::Pong, 0, 0, 500);
    guarded(gate.entered.notified()).await;
    gate.release.notify_one();
    refused(&stalled.recv().await, BIND);
    // Both the malformed probe's error and the Ping would pass the output gate if the route
    // existed. Only the Pong can be sent for an unpublished route.
    stalled.send(head_request(BIND, 501)).await;
    stalled
        .send(frame(FrameType::Ping, 0, 0, 502, vec![]))
        .await;
    guarded(gate.entered.notified()).await;
    gate.release.notify_one();
    expect_header(&stalled.recv().await, FrameType::Pong, 0, 0, 502);
    stalled.finish().await;
    other.finish().await;
}

#[tokio::test]
async fn no_observation_routes_do_not_pin_the_storage_used_to_authorize_the_bind() {
    // Both binds are paused before their routes are published. Storage changes without an
    // actor transition, and the first request on each route must see the new stored state.
    for different in [false, true] {
        let rig = Rig::new(&format!("closed-route-current-store-{different}")).await;
        if different {
            let mut stored = rig.create().await;
            stored
                .append(&episode(Some(&stored_scope())), true)
                .await
                .unwrap();
            closed_admission::mark_left(&rig, &stored.head().incarnation.0);
        }
        let ready = Arc::new(TestPause::default());
        let mut peer = Peer::connect(
            &rig,
            TestTiming {
                before_result: Some(ready.clone()),
                ..long_window()
            },
        )
        .await;
        let input = if different {
            Input::other(&rig, different_owner(stamp("changed")))
        } else {
            Input::owner(&rig, stamp("changed"))
        };
        peer.send(input.frame(BIND)).await;
        guarded(ready.reached.notified()).await;
        let lease = FileLeaseStore::new(rig.root.join("leases"))
            .acquire(&lease_key_for(&rig.key))
            .unwrap();
        let incarnation = if different {
            let at = rig.position().await.unwrap();
            Session::delete(
                rig.backend(),
                &SessionAddr(session_addr(&rig.key)),
                at.version,
            )
            .await
            .unwrap();
            assert_eq!(rig.position().await, None);
            None
        } else {
            let input = different_owner(stamp("changed"));
            let new_scope =
                super::super::super::super::to_bind_scope(&input, Some(&input.owner)).scope;
            let mut stored = rig.create().await;
            stored
                .append(&episode(Some(&new_scope)), true)
                .await
                .unwrap();
            Some(broca_session_store::codec::hex(
                &stored.head().incarnation.0,
            ))
        };
        drop(lease);
        assert_eq!(rig.registry.slot_state(&rig.key), None);
        ready.release.notify_one();
        acknowledged(&peer.recv().await, BIND);
        peer.send(head_request(BIND, 150)).await;
        let reply = peer.recv().await;
        expect_header(&reply, FrameType::Response, ROUTE, BIND as u32, 150);
        let response = body(&reply);
        let head = &response["result"];
        if let Some(incarnation) = incarnation {
            // The ordinary head read is permitted here, but it must see the just-created head,
            // not the empty head implied by the earlier authorization read.
            assert_eq!(head["incarnation"], incarnation);
        } else {
            assert_eq!(
                head,
                &serde_json::to_value(broca_wire::HeadResponse::default()).unwrap()
            );
        }
        peer.finish().await;
    }
}
