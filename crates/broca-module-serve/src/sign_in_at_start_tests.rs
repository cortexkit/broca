fn sign_in_needed() -> broca_module_serve::account_routing::RoutingReply {
    Ok(Err(
        br#"{"code":"auth_required","message":"Sign in to continue","detail":{}}"#.to_vec(),
    ))
}

/// The person's logins, for this process and for the vault's next answer.
fn use_logins(rig: &SignedOutRig, listing: ScopedList) {
    let vault = rig.executor.vault.as_ref().unwrap();
    vault.listing.store(listing.clone());
    serve_sign_in_listing(rig, listing);
}

/// Somebody has one login for a provider, and it runs out while no answer is being written. The
/// next message starts a run that waits for this login, and the run goes on with it once the
/// person has signed in again.
#[tokio::test]
async fn a_message_waits_for_the_login_that_ran_out_and_goes_on_with_it() {
    let rig = SignedOutRig::new("start-without-login", false, None, vec![]).await;
    rig.status_a.store(200, Ordering::SeqCst);
    let only_login = |state: &str| {
        let mut listing = sign_in_listing(&rig, Some(state));
        listing.credentials.retain(|row| row.id != CRED_B);
        listing
    };
    let ran_out = only_login("needs_reauth");
    let usable = only_login("active");
    use_logins(&rig, ran_out);
    rig.routing
        .admissions
        .lock()
        .unwrap()
        .push_back(sign_in_needed());

    let (backend, session) = rig.session().await;
    let class = broca_records::session_storage::StorageClass::Durable;
    let (commands, task) = rig.actor_in(session, class);
    let outcome = send_signed_out(&commands).await;
    assert!(
        matches!(outcome, broca_module::actor::SendOutcome::Active { .. }),
        "{outcome:?}"
    );
    actor_idle(&commands).await;
    drop(commands);
    let session = task.await.unwrap();
    assert_keeps_sign_in_pause(&session);
    let start = records(&session)
        .await
        .into_iter()
        .find_map(|(_, record)| match record {
            Record::RunStart(start) => Some(start),
            _ => None,
        })
        .unwrap();
    let waits_for = start.auth_selection.unwrap();
    assert_eq!(waits_for["resolved_credential_id"], CRED_A);
    assert_eq!(waits_for["auth_method"], "chatgpt");
    assert!(rig.sent.lock().unwrap().is_empty());
    assert!(rig.daemon.scoped_reads().is_empty());
    drop(session);

    use_logins(&rig, usable);
    let (commands, task) = rig.actor_in(rig.reopen(backend).await, class);
    actor_idle(&commands).await;
    drop(commands);
    let session = task.await.unwrap();
    let run = session.operations().run.as_ref().unwrap();
    assert_eq!(run.finished, Some(RunFinishReason::Completed));
    assert_eq!(*rig.sent.lock().unwrap(), [A]);
}

/// Without any login for the provider there is nothing that a run could wait for. The refusal says
/// so, and leaves no run behind.
#[tokio::test]
async fn without_a_login_a_message_is_refused_as_not_signed_in() {
    let rig = SignedOutRig::new("start-signed-out", false, None, vec![]).await;
    let mut other_provider = sign_in_listing(&rig, None);
    for row in &mut other_provider.credentials {
        row.provider_ids = vec!["anthropic".into()];
        row.state = "needs_reauth".into();
    }
    use_logins(&rig, other_provider);
    rig.routing
        .admissions
        .lock()
        .unwrap()
        .push_back(sign_in_needed());

    let (_, session) = rig.session().await;
    let (commands, task) = rig.actor(session);
    let outcome = send_signed_out(&commands).await;
    let broca_module::actor::SendOutcome::ProviderNotSignedIn(refusal) = outcome else {
        panic!("{outcome:?}")
    };
    assert_eq!(refusal.provider, "openai");
    assert_eq!(refusal.model.as_deref(), Some("gpt-5"));
    actor_idle(&commands).await;
    drop(commands);
    let session = task.await.unwrap();
    assert!(session.operations().run.is_none());
    assert!(rig.sent.lock().unwrap().is_empty());
}
