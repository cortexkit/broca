use super::*;
use crate::store_replacement::{
    check_restore_run,
    handoff::{pending_typed, pending_with, preflight_typed, write_pending_refusal},
    CheckError,
};
use cortexkit_restore::folder::FolderError;

#[test]
fn invalid_restore_runs_are_refused_before_taking_the_lock() {
    let rig = Rig::new();
    let (mut call, reply, _) = setup(&rig);
    let folder = rig.entry.parent().unwrap().to_str().unwrap();
    let mut place = Call::parse([folder, "--run", RUN, "--json"]).unwrap();
    let mut place_reply = reply.clone();
    place_reply["step"]["phase"] = json!("place");
    for invalid in [
        "".to_owned(),
        "bad/run".to_owned(),
        "é".to_owned(),
        "a".repeat(65),
    ] {
        call.run = Some(invalid.clone());
        place.run = Some(invalid);
        assert_eq!(
            preflight_typed(&call, &answer(&reply)).unwrap_err(),
            CheckError::Refused(codes::RUN_UNKNOWN)
        );
        assert_eq!(
            preflight_typed(&place, &answer(&place_reply)).unwrap_err(),
            CheckError::Refused(codes::RUN_UNKNOWN)
        );
        assert!(!rig.state.exists());
    }
    assert!(check_restore_run("_").is_ok());
    assert!(check_restore_run(&"aB9-_".repeat(12)).is_ok());
    assert!(check_restore_run(&"Z".repeat(64)).is_ok());
}

#[test]
fn a_missing_or_wrong_type_entry_is_a_folder_refusal() {
    let rig = Rig::new();
    let (call, reply, _) = setup(&rig);
    fs::remove_dir_all(&rig.entry).unwrap();
    let check = || preflight_typed(&call, &answer(&reply)).unwrap_err();
    assert_eq!(check(), CheckError::Refused(codes::FOLDER_UNREADABLE));
    fs::write(&rig.entry, b"not a directory").unwrap();
    assert_eq!(check(), CheckError::Refused(codes::FOLDER_UNREADABLE));
    assert!(!rig.state.exists());
}

#[test]
fn marker_read_failure_does_not_decide_start_or_write_a_refusal() {
    let rig = Rig::new();
    let (_, mut reply, handoff) = setup(&rig);
    let folder = rig.entry.parent().unwrap();
    let call = Call::parse([folder.to_str().unwrap(), "--run", RUN]).unwrap();
    reply["step"]["phase"] = json!("place");
    let placement = preflight_typed(&call, &answer(&reply))
        .unwrap()
        .placement
        .unwrap();
    let original = fs::read(folder.join("restore.json")).unwrap();
    let lock = crate::state_root_lock::acquire(&rig.state).unwrap();
    Restored::write(&rig.state, &handoff, 300).unwrap();
    let storage = reply["step"]["storage"].take();
    reply["step"] = json!({"module":"broca", "phase":"start", "storage":storage});

    let failed_read = |lock: &crate::state_root_lock::StateRootLock| {
        pending_with(lock, |root| {
            Err(FolderError::Io {
                path: root.join(RESTORED_NAME),
                message: "injected read failure".into(),
            })
        })
    };
    assert_eq!(
        placement
            .confirm_start_with(&lock, &original, &answer(&reply), failed_read)
            .unwrap_err(),
        CheckError::NotFinished,
    );
    assert_eq!(
        write_pending_refusal(&lock, failed_read(&lock)).unwrap_err(),
        StartBlocked::Unreadable,
    );
    assert!(!rig.state.join(REFUSED_NAME).exists());
    assert!(placement
        .confirm_start_typed(&lock, &original, &answer(&reply))
        .is_ok());

    fs::write(rig.state.join(RESTORED_NAME), b"not JSON").unwrap();
    assert_eq!(
        pending_typed(&lock).unwrap_err(),
        StartBlocked::Refused(codes::FOLDER_UNREADABLE)
    );
    assert_eq!(
        placement
            .confirm_start_typed(&lock, &original, &answer(&reply))
            .unwrap_err(),
        CheckError::Refused(codes::FOLDER_UNREADABLE),
    );
    assert!(!rig.state.join(REFUSED_NAME).exists());
}

#[cfg(unix)]
#[test]
fn preflight_refuses_a_linked_lock_without_creating_its_target() {
    let rig = Rig::new();
    let (call, reply, _) = setup(&rig);
    fs::create_dir_all(&rig.state).unwrap();
    let target = rig.base.join("undo/lock-target");
    std::os::unix::fs::symlink(&target, rig.state.join(crate::state_root_lock::LOCK_FILE)).unwrap();
    assert_eq!(
        preflight_typed(&call, &answer(&reply)).unwrap_err(),
        CheckError::Refused(codes::NO_DESTINATION),
    );
    assert!(!target.exists());
}
