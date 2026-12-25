use broca_protocol::{PauseReason, RunFinishReason};
use broca_subc::vault::ScopedList;

fn missing_sign_in_refusal() -> broca_module_serve::account_routing::RoutingReply {
    answer(json!({"kind":"refuse","routing_code":"unknown_decision","detail":{}}))
}

async fn parked_sign_in(label: &str, queue: bool) -> (SignedOutRig, &'static MemoryBackend) {
    let rig = SignedOutRig::new(
        label,
        queue,
        (!queue).then_some("account_continue_signed_out"),
        queue.then(missing_sign_in_refusal).into_iter().collect(),
    )
    .await;
    let gate = Arc::new(tokio::sync::Notify::new());
    if queue {
        *rig.routing.continue_gate.lock().unwrap() = Some(Arc::clone(&gate));
    }
    let (backend, session) = rig.session().await;
    let (commands, task) = rig.actor(session);
    send_signed_out(&commands).await;
    if queue {
        broca_test_support::wait_until("first run is waiting on routing", || async {
            if rig.routing.questions().is_empty() {
                Err("continuation hasn't been requested".into())
            } else {
                Ok(())
            }
        })
        .await;
        let outcome = send_signed_out_named(&commands, false, "queued-after-sign-in").await;
        assert!(
            matches!(outcome, broca_module::actor::SendOutcome::Pending { .. }),
            "{outcome:?}"
        );
        gate.notify_one();
    }
    actor_idle(&commands).await;
    drop(commands);
    let session = task.await.unwrap();
    assert_eq!(
        session.operations().run.as_ref().unwrap().paused,
        Some(PauseReason::AuthRequired)
    );
    assert_signed_out_question(&rig.routing, usize::from(queue));
    rig.routing.requests.lock().unwrap().clear();
    rig.script_a(vec![needs_reauth()]);
    *rig.routing.missing.lock().unwrap() = None;
    (rig, backend)
}

fn sign_in_listing(rig: &SignedOutRig, original: Option<&str>) -> ScopedList {
    let mut listing = (*rig
        .executor
        .vault
        .as_ref()
        .unwrap()
        .listing
        .get()
        .unwrap()
        .0)
        .clone();
    if let Some(state) = original {
        listing
            .credentials
            .iter_mut()
            .find(|row| row.id == CRED_A)
            .unwrap()
            .state = state.into();
    } else {
        listing.credentials.retain(|row| row.id != CRED_A);
    }
    listing
}

fn serve_sign_in_listing(rig: &SignedOutRig, listing: ScopedList) {
    rig.daemon.record.lock().unwrap().listing = Some(ListingReply::Listed {
        listing: Arc::new(listing),
        release: None,
    });
}

async fn recover_sign_in(
    rig: &SignedOutRig,
    backend: &'static MemoryBackend,
    reply: broca_module_serve::account_routing::RoutingReply,
) -> StoreSession {
    rig.routing.replies.lock().unwrap().push_back(reply);
    let session = look_for_sign_in(rig, backend).await;
    assert_signed_out_question(&rig.routing, 1);
    session
}

/// Opens the session, which looks for the sign-in by itself, until that has settled.
async fn look_for_sign_in(rig: &SignedOutRig, backend: &'static MemoryBackend) -> StoreSession {
    let (commands, task) = rig.actor(rig.reopen(backend).await);
    actor_idle(&commands).await;
    drop(commands);
    task.await.unwrap()
}

fn assert_keeps_sign_in_pause(session: &StoreSession) {
    let run = session.operations().run.as_ref().unwrap();
    assert_eq!(run.finished, None);
    assert_eq!(run.paused, Some(PauseReason::AuthRequired));
}

#[tokio::test]
async fn missing_sign_in_ends_interrupted_and_drains_the_queue() {
    let (rig, backend) = parked_sign_in("missing-login-end", true).await;
    // A retired credential can answer not_found. The independent listing is what proves it.
    rig.script_a(vec![json!({"result":{"error":{"code":"not_found"}}})]);
    serve_sign_in_listing(&rig, sign_in_listing(&rig, None));
    rig.routing.replay_b.store(true, Ordering::SeqCst);
    let session = recover_sign_in(&rig, backend, missing_sign_in_refusal()).await;
    let records = records(&session).await;
    let (position, end) = records
        .iter()
        .enumerate()
        .find_map(|(index, (_, record))| match record {
            Record::RunEnd(end) if end.run_id == "signed-out-run" => Some((index, end)),
            _ => None,
        })
        .expect("the missing login ends the paused run");
    assert_eq!(end.reason, RunFinishReason::Interrupted);
    assert_eq!(
        end.error.as_ref().unwrap().parse()["message"],
        format!("the sign-in this run was paused for ({CRED_A}) is no longer in the vault")
    );
    assert!(records[position + 1..].iter().any(|(_, record)| {
        matches!(record, Record::RunStart(start) if start.run_id == "queued-after-sign-in")
    }));
    assert_eq!(*rig.sent.lock().unwrap(), [B]);
}

#[tokio::test]
async fn missing_sign_in_keeps_a_listed_active_login() {
    let (rig, backend) = parked_sign_in("missing-login-active", false).await;
    serve_sign_in_listing(&rig, sign_in_listing(&rig, Some("active")));
    assert_keeps_sign_in_pause(&recover_sign_in(&rig, backend, missing_sign_in_refusal()).await);
}

#[tokio::test]
async fn missing_sign_in_keeps_a_listed_needs_reauth_login() {
    let (rig, backend) = parked_sign_in("missing-login-reauth", false).await;
    serve_sign_in_listing(&rig, sign_in_listing(&rig, Some("needs_reauth")));
    assert_keeps_sign_in_pause(&recover_sign_in(&rig, backend, missing_sign_in_refusal()).await);
}

#[tokio::test]
async fn missing_sign_in_keeps_a_pause_while_the_listing_is_cold() {
    let (mut rig, backend) = parked_sign_in("missing-login-cold", false).await;
    serve_sign_in_listing(&rig, sign_in_listing(&rig, None));
    let executor = Arc::get_mut(&mut rig.executor).unwrap();
    Arc::get_mut(executor.vault.as_mut().unwrap())
        .unwrap()
        .listing = Arc::default();
    assert_keeps_sign_in_pause(&recover_sign_in(&rig, backend, missing_sign_in_refusal()).await);
}

#[tokio::test]
async fn missing_sign_in_keeps_a_pause_when_the_refresh_fails() {
    let (rig, backend) = parked_sign_in("missing-login-refresh-failed", false).await;
    rig.executor
        .vault
        .as_ref()
        .unwrap()
        .listing
        .store(sign_in_listing(&rig, None));
    rig.daemon.record.lock().unwrap().listing = Some(ListingReply::Locked);
    assert_keeps_sign_in_pause(&recover_sign_in(&rig, backend, missing_sign_in_refusal()).await);
    assert!(methods(&rig.daemon.requests()).contains(&"credential.list_scoped"));
}

#[tokio::test]
async fn missing_sign_in_keeps_a_pause_when_the_listing_is_empty() {
    let (rig, backend) = parked_sign_in("missing-login-empty", false).await;
    let mut listing = sign_in_listing(&rig, None);
    listing.credentials.clear();
    serve_sign_in_listing(&rig, listing);
    assert_keeps_sign_in_pause(&recover_sign_in(&rig, backend, missing_sign_in_refusal()).await);
}

#[tokio::test]
async fn missing_sign_in_does_not_end_a_due_account_limit_pause() {
    let rig = SignedOutRig::new(
        "missing-login-account-limit",
        false,
        None,
        vec![missing_sign_in_refusal()],
    )
    .await;
    rig.status_a.store(200, Ordering::SeqCst);
    let (backend, session) = rig.session().await;
    let (commands, task) = rig.actor(session);
    send_signed_out_named(&commands, false, "cache-seed").await;
    actor_idle(&commands).await;
    rig.status_a.store(429, Ordering::SeqCst);
    rig.reset_after_s.store(3, Ordering::SeqCst);
    send_signed_out(&commands).await;
    actor_idle(&commands).await;
    drop(commands);
    let session = task.await.unwrap();
    assert_eq!(
        session.operations().run.as_ref().unwrap().paused,
        Some(PauseReason::AccountLimit)
    );
    drop(session);

    serve_sign_in_listing(&rig, sign_in_listing(&rig, None));
    rig.script_a(vec![needs_reauth()]);
    let (commands, task) = rig.actor(rig.reopen(backend).await);
    broca_test_support::wait_until(
        "due account-limit pause asks for a sign-in continuation",
        || async {
            if rig.routing.questions().is_empty() {
                Err("waiting for the quota reset".into())
            } else {
                Ok(())
            }
        },
    )
    .await;
    actor_idle(&commands).await;
    drop(commands);
    // The due pause still follows its existing recovery: after refusal it waits for sign-in.
    assert_keeps_sign_in_pause(&task.await.unwrap());
    assert_signed_out_question(&rig.routing, 1);
}

#[tokio::test]
async fn missing_sign_in_takes_a_usable_offer_before_ending() {
    let (rig, backend) = parked_sign_in("missing-login-offer", false).await;
    serve_sign_in_listing(&rig, sign_in_listing(&rig, None));
    let session = recover_sign_in(&rig, backend, offer()).await;
    let run = session.operations().run.as_ref().unwrap();
    assert_eq!(run.finished, Some(RunFinishReason::Completed));
    assert!(run.refrozen_auth.is_some());
    assert_eq!(*rig.sent.lock().unwrap(), [A, B]);
}

#[tokio::test]
async fn missing_sign_in_keeps_an_explicit_routing_hold() {
    let (rig, backend) = parked_sign_in("missing-login-hold", false).await;
    serve_sign_in_listing(&rig, sign_in_listing(&rig, None));
    let hold = answer(
        json!({"kind":"hold","routing_code":"no_compatible_account","detail":{},"until_ms":now_ms() + 60_000}),
    );
    assert_keeps_sign_in_pause(&recover_sign_in(&rig, backend, hold).await);
}

#[tokio::test]
async fn missing_sign_in_ends_when_listing_reports_retired_or_removed() {
    for state in ["retired", "removed"] {
        let (rig, backend) = parked_sign_in(state, false).await;
        serve_sign_in_listing(&rig, sign_in_listing(&rig, Some(state)));
        let session = recover_sign_in(&rig, backend, missing_sign_in_refusal()).await;
        assert_eq!(
            session.operations().run.as_ref().unwrap().finished,
            Some(RunFinishReason::Interrupted)
        );
    }
}
