use super::*;

#[path = "../../../delivery_rig/mod.rs"]
mod delivery_rig;

const CHANNEL: u16 = 9;

async fn open_actor(rig: &mut delivery_rig::Rig, session: &BindIdentity) {
    rig.registry().enable_restart_resumes();
    assert_eq!(
        rig.bind_unscoped_session(CHANNEL, &session.session).await,
        *session
    );
    rig.registry().actor_for(session).await.unwrap();
    assert_idle(rig).await;
}

async fn assert_idle(rig: &mut delivery_rig::Rig) {
    let response = rig
        .request(CHANNEL, json!({"method": "run.status", "params": {}}))
        .await;
    assert_eq!(delivery_rig::result(&response)["state"], "idle");
}

async fn assert_quiet(rig: &delivery_rig::Rig, session: &BindIdentity, cipher: Cipher) {
    assert_settled(&rig.dir, session, &replacement_key(cipher)).await;
    // Count calls at the model and tool stand-ins. The move endpoint only transfers bytes
    // captured at the cut.
    assert!(rig.script.provider_output.lock().unwrap().is_empty());
    assert!(rig.script.dispatched.lock().unwrap().is_empty());
}

pub(super) async fn restart(
    path: PathBuf,
    session: &BindIdentity,
    cipher: Cipher,
) -> delivery_rig::Rig {
    std::fs::create_dir_all(path.join("proj")).unwrap();
    let mut initial = delivery_rig::Rig::open_existing_as(
        path,
        broca_module::actor::IDLE_TTL,
        false,
        &session.harness,
    )
    .await;
    open_actor(&mut initial, session).await;
    assert_quiet(&initial, session, cipher).await;
    assert!(initial.registry().stop_and_seal().await);

    let mut restarted = initial.restart().await;
    open_actor(&mut restarted, session).await;
    assert_quiet(&restarted, session, cipher).await;
    restarted
}

pub(super) async fn send_after_restart(
    rig: &mut delivery_rig::Rig,
    session: &BindIdentity,
    prompt: &str,
) {
    // The test authorizes one new send, assuming the chat belongs on this computer and no
    // local move is blocking writes. The fixture does not obtain authority from a coordinator.
    rig.registry().check_move(session, true).unwrap();
    let answer = "authorized reply after restore";
    rig.script.push(&[delivery_rig::Step::Text(answer)]);
    let response = rig
        .request(
            CHANNEL,
            json!({"method": "session.send", "params": {
                "prompt": prompt,
                "send_id": "new-restore-test-send",
                "model": {"provider": "stub", "model": "m"},
            }}),
        )
        .await;
    delivery_rig::result(&response);
    let registry = rig.registry();
    broca_test_support::wait_until("authorized new run finishes", || async {
        let status = registry.route_status(session).await.unwrap();
        let calls = rig.script.prompts.lock().unwrap().len();
        if matches!(status, broca_module::actor::LineageStatus::Idle) && calls != 0 {
            Ok(())
        } else {
            Err(format!("run status: {status:?}; model calls: {calls}"))
        }
    })
    .await;
    assert_eq!(rig.script.prompts.lock().unwrap().len(), 1);
    let response = rig
        .request(CHANNEL, json!({"method": "session.read", "params": {}}))
        .await;
    let page = delivery_rig::result(&response);
    for (role, text) in [("user", prompt), ("assistant", answer)] {
        assert!(
            page["messages"].as_array().unwrap().iter().any(|entry| {
                let message = &entry["message"];
                message["role"] == role && message["content"][0]["text"] == text
            }),
            "the transcript is missing the new {role} message: {page}"
        );
    }
}
