// A send that names its own sign-in (`auth`) and pauses for it. Its sender repeats the same send
// once the person has signed in, `auth` included, because a send that differs in anything isn't
// the same one.

use broca_module::actor::SendOutcome;

/// Sends "hello" under one `send_id`, with `auth` as the send's own sign-in.
async fn send_naming(commands: &Commands, auth: Option<&Value>) -> SendOutcome {
    let (reply, answer) = tokio::sync::oneshot::channel();
    let mut request = json!({
        "model":{"provider_module_id":"openai","model_id":"gpt-5"},
        "input":[{"role":"user","content":[{"type":"text","text":"hello"}]}],
        "tools":[], "stop_when":[{"type":"step_count","n":1}]
    });
    if let Some(auth) = auth {
        request["auth"] = auth.clone();
    }
    commands
        .send(LineageCmd::Send {
            send: broca_module::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: Some("broca-session:signed-out".into()),
                title: None,
                run_id: Some(broca_protocol::RunId("signed-out-run".into())),
                request: Box::new(serde_json::from_value(request).unwrap()),
                kind: broca_module::executor::RunKind::FreshOrResume,
                key: SendKey::SendId("signed-out-send".into()),
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: None,
                order: None,
            },
            reply,
        })
        .unwrap();
    answer.await.unwrap()
}

/// A rig whose routing chooses account `A` while the vault has no sign-in for it, and whose run
/// waits for that sign-in rather than moving to another account.
async fn signed_out_rig(label: &str) -> SignedOutRig {
    let rig = SignedOutRig::new(label, false, Some("account_continue_signed_out"), vec![]).await;
    rig.status_a.store(200, Ordering::SeqCst);
    rig.script_a(vec![needs_reauth()]);
    rig
}

/// The run ran once, to its end, on the account it was started on.
async fn assert_ran_once_on_a(rig: &SignedOutRig, session: &StoreSession, what: &str) {
    let run = session.operations().run.as_ref().unwrap();
    assert_eq!(run.run_id, "signed-out-run", "{what}");
    assert_eq!(
        run.finished,
        Some(broca_protocol::RunFinishReason::Completed),
        "{what}: {:?}",
        run.end_error
    );
    let records = records(session).await;
    let count =
        |wanted: fn(&Record) -> bool| records.iter().filter(|(_, record)| wanted(record)).count();
    assert_eq!(
        count(|record| matches!(record, Record::RunStart(_))),
        1,
        "{what}"
    );
    assert_eq!(
        count(|record| matches!(record, Record::Pause(_))),
        1,
        "{what}"
    );
    assert_eq!(
        count(|record| matches!(record, Record::RunEnd(_))),
        1,
        "{what}"
    );
    assert_eq!(
        count(|record| matches!(record, Record::AuthRefrozen(_))),
        0,
        "{what}"
    );
    let config = broca_session_loop::run::run_config_of_run(run, &rig.parts).unwrap();
    assert_eq!(
        config.auth_selection.unwrap().credential_id,
        CRED_A,
        "{what}"
    );
    assert_eq!(*rig.sent.lock().unwrap(), [A], "{what}");
    let chosen = rig
        .routing
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, request)| request["method"] == "route.account_for")
        .count();
    assert_eq!(
        chosen, 1,
        "{what}: the account is chosen when the run starts, never again"
    );
    rig.daemon.assert_healthy();
}

#[tokio::test]
async fn a_repeated_send_resumes_its_run_with_or_without_its_own_auth() {
    let auths = [
        None,
        Some(json!({"method":"chatgpt"})),
        Some(json!({"method":"chatgpt", "credential_id":CRED_A})),
    ];
    for auth in &auths {
        for restarted in [false, true] {
            let what = format!("auth {auth:?}, restarted {restarted}");
            let rig = signed_out_rig("own-auth-repeated").await;
            let (backend, session) = rig.session().await;
            let (mut commands, mut task) = rig.actor(session);
            send_naming(&commands, auth.as_ref()).await;
            actor_idle(&commands).await;
            assert!(rig.sent.lock().unwrap().is_empty(), "{what}");
            // Were an account chosen again now, it would be the other one.
            rig.routing.replay_b.store(true, Ordering::SeqCst);
            if restarted {
                drop(commands);
                let session = task.await.unwrap();
                assert_keeps_sign_in_pause(&session);
                drop(session);
                // Opening the session looks whether its sign-in still exists. It does, and waits.
                serve_sign_in_listing(&rig, sign_in_listing(&rig, Some("needs_reauth")));
                (commands, task) = rig.actor(rig.reopen(backend).await);
                actor_idle(&commands).await;
            }

            rig.script_a(vec![token(A, false)]);
            let outcome = send_naming(&commands, auth.as_ref()).await;
            assert!(
                matches!(&outcome, SendOutcome::Active { run_id, .. } if run_id.0 == "signed-out-run"),
                "{what}: {outcome:?}"
            );
            actor_idle(&commands).await;
            let outcome = send_naming(&commands, auth.as_ref()).await;
            assert!(
                matches!(&outcome, SendOutcome::Finished { run_id, reason, .. }
                    if run_id.0 == "signed-out-run"
                        && *reason == broca_protocol::RunFinishReason::Completed),
                "{what}: {outcome:?}"
            );
            drop(commands);
            assert_ran_once_on_a(&rig, &task.await.unwrap(), &what).await;
        }
    }
}

#[tokio::test]
async fn a_repeated_send_with_another_auth_is_refused_and_the_run_stays_paused() {
    let own = json!({"method":"chatgpt"});
    for (started_with, repeated_with) in [
        (Some(own.clone()), Some(json!({"method":"oauth"}))),
        (
            Some(own.clone()),
            Some(json!({"method":"chatgpt", "credential_id":CRED_B})),
        ),
        (Some(own.clone()), None),
        (None, Some(own)),
    ] {
        let what = format!("started with {started_with:?}, repeated with {repeated_with:?}");
        let rig = signed_out_rig("own-auth-other").await;
        let (backend, session) = rig.session().await;
        let (commands, task) = rig.actor(session);
        send_naming(&commands, started_with.as_ref()).await;
        actor_idle(&commands).await;
        // The sign-in is back, so a refused send that resumed the run all the same would show.
        rig.script_a(vec![token(A, false)]);
        let outcome = send_naming(&commands, repeated_with.as_ref()).await;
        assert!(
            matches!(outcome, SendOutcome::SendIdReuse { differing: "auth" }),
            "{what}: {outcome:?}"
        );
        actor_idle(&commands).await;
        drop(commands);
        let session = task.await.unwrap();
        assert_keeps_sign_in_pause(&session);
        drop(session);
        assert!(rig.sent.lock().unwrap().is_empty(), "{what}");

        let (commands, task) = rig.actor(rig.reopen(backend).await);
        send_naming(&commands, started_with.as_ref()).await;
        actor_idle(&commands).await;
        drop(commands);
        assert_ran_once_on_a(&rig, &task.await.unwrap(), &what).await;
    }
}
