use super::*;
use crate::store_replacement::command::confirmed;
use crate::store_replacement::transaction_tests::receive_reply;
use cortexkit_restore::answer::AnswerResult;

fn unexpected() -> std::future::Ready<CheckResult<RestoreRunReply>> {
    panic!("a read or a failed space check cannot ask to install")
}

#[tokio::test]
async fn here_can_run_with_a_held_lock_without_claiming_unreadable_data_is_absent() {
    let rig = Rig::new();
    let mut reply = rig.reply.clone();
    reply["step"] = json!({"phase":"here","module":MODULE,"storage":rig.reply["step"]["storage"]});
    let call = Call::parse(["--here", "--run", RUN, "--json"]).unwrap();
    // Include broca.lock in both snapshots. Windows won't let the snapshot
    // read it through a second handle while the runner holds the lock.
    drop(acquire_transaction_lock(&rig.state).unwrap());
    let state = snapshot(&rig.state);
    let lock = acquire_transaction_lock(&rig.state).unwrap();
    let answer = confirmed(
        &call,
        &decode(&reply),
        None,
        100,
        &mut |_| panic!(),
        unexpected,
        |_| panic!(),
    )
    .await
    .unwrap();
    assert_eq!(answer.result, AnswerResult::Nothing);
    assert!(answer.here_now.is_empty());
    drop(lock);
    assert_eq!(snapshot(&rig.state), state);
    let lock = acquire_transaction_lock(&rig.state).unwrap();
    assert_eq!(
        confirmed(
            &call,
            &decode(&rig.reply),
            None,
            100,
            &mut |_| panic!(),
            unexpected,
            |_| panic!()
        )
        .await,
        Err(UNKNOWN)
    );
    let class = StorageClass::Durable.store_root(&rig.state);
    fs::create_dir(&class).unwrap();
    fs::write(class.join("heads"), b"broken").unwrap();
    assert!(confirmed(
        &call,
        &decode(&reply),
        None,
        100,
        &mut |_| panic!(),
        unexpected,
        |_| panic!()
    )
    .await
    .is_err());
    assert_eq!(fs::read(class.join("heads")).unwrap(), b"broken");
    drop(lock);
}

#[tokio::test]
async fn measured_space_is_checked_on_the_destination_before_the_first_write() {
    let mut rig = Rig::new();
    let bind = BindIdentity::new("/old-home", "broca", "sample");
    let addr = SessionAddr(broca_core::session_addr(&bind));
    Session::create(
        LocalBackend::new(rig.entry()),
        addr,
        broca_module::store_open::triple(&bind),
        &DeploymentKey::unloaded(None),
        false,
    )
    .await
    .unwrap()
    .close()
    .await
    .unwrap();
    rig.seal();
    let mut reply = rig.reply.clone();
    reply["step"]["phase"] = json!("check");
    let call = Call::parse([
        rig.folder.to_str().unwrap(),
        "--check",
        "--run",
        RUN,
        "--json",
    ])
    .unwrap();
    let answer = confirmed(
        &call,
        &decode(&reply),
        None,
        100,
        &mut |_| Ok(()),
        unexpected,
        |_| panic!(),
    )
    .await
    .unwrap();
    assert_eq!(answer.result, AnswerResult::WouldPlace);
    let bytes = answer.needs_bytes.unwrap();
    assert!(bytes > 0);
    assert_eq!(answer.comes_back.len(), 1);
    assert_eq!(answer.comes_back[0].count, 1);
    rig.assert_not_staged();
    let room = confirmed(
        &rig.call(),
        &decode(&rig.reply),
        None,
        100,
        &mut |_| Ok(()),
        unexpected,
        |root| {
            assert_eq!(root, rig.state);
            Ok(bytes - 1)
        },
    )
    .await
    .unwrap();
    assert_eq!(room.result, AnswerResult::Refused);
    assert_eq!(room.code, codes::NO_ROOM);
    assert_eq!(room.extra["values"]["needs_bytes"], bytes);
    assert_eq!(room.extra["values"]["free_bytes"], bytes - 1);
    rig.assert_not_staged();
    let reply = decode(&rig.reply);
    let answer = confirmed(
        &rig.call(),
        &reply,
        None,
        101,
        &mut |_| Ok(()),
        || ready(Ok(decode(&rig.reply))),
        |_| Ok(bytes),
    )
    .await
    .unwrap();
    assert_eq!(answer.result, AnswerResult::Placed);
    assert_eq!(answer.comes_back[0].count, 1);
    assert_eq!(answer.undo.as_ref(), Some(&rig.undo));
    assert!(rig.state.join(SENTINEL_NAME).exists());
    let repeated = confirmed(
        &rig.call(),
        &reply,
        None,
        102,
        &mut |_| Ok(()),
        unexpected,
        |_| panic!(),
    )
    .await
    .unwrap();
    assert_eq!(answer, repeated);
}

#[tokio::test]
async fn only_the_services_undo_step_can_withdraw_a_staged_restore() {
    let mut rig = Rig::new();
    let bind = BindIdentity::new("/old-home", "broca", "withdrawn");
    Session::create(
        LocalBackend::new(rig.entry()),
        SessionAddr(broca_core::session_addr(&bind)),
        broca_module::store_open::triple(&bind),
        &DeploymentKey::unloaded(None),
        false,
    )
    .await
    .unwrap()
    .close()
    .await
    .unwrap();
    rig.seal();
    let placed = receive_reply(&rig.call(), 400, &mut |_| Ok(()), || {
        ready(Ok(decode(&rig.reply)))
    })
    .await
    .unwrap();
    assert_eq!(placed.result, AnswerResult::Placed);
    let undo = Call::parse(["--undo", rig.undo.to_str().unwrap(), "--run", RUN, "--json"]).unwrap();
    let before = snapshot(&rig.root);
    let refused = receive_reply(&undo, 401, &mut |_| Ok(()), || {
        ready(Ok(decode(&rig.reply)))
    })
    .await
    .unwrap();
    assert_eq!(refused.result, AnswerResult::Refused);
    assert_eq!(refused.code, "run_unknown");
    assert_eq!(snapshot(&rig.root), before);
    let mut reply = rig.reply.clone();
    reply["step"] = json!({"phase":"undo", "module":MODULE, "undo":rig.undo, "storage":rig.reply["step"]["storage"]});
    for now in [402, 403] {
        let count = Cell::new(0);
        let answer = receive_reply(&undo, now, &mut |_| Ok(()), || {
            count.set(count.get() + 1);
            ready(Ok(decode(&reply)))
        })
        .await
        .unwrap();
        assert_eq!(count.get(), 1);
        assert_eq!(answer.result, AnswerResult::Undone);
        assert_eq!(answer.write_to(&mut Vec::new()).unwrap(), 0);
        assert!(!rig.state.join(SENTINEL_NAME).exists());
        assert!(!rig.state.join(RESTORED_NAME).exists());
        assert!(!rig.undo.join("taken-back").exists());
    }
}
