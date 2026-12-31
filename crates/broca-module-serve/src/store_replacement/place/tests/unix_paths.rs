use std::os::unix::fs::{symlink, MetadataExt};

use super::super::super::tree::{copy_tree, tree_bytes};
use super::*;

#[test]
fn linked_ancestors_are_allowed_but_overlap_is_refused_before_scaffolding() {
    for inside in ["backup", "undo"] {
        let rig = Rig::new();
        let alias = rig.root.join("alias");
        symlink(rig.root.join(inside), &alias).unwrap();
        let mut reply = rig.reply.clone();
        reply["step"]["storage"]["backend"]["path"] = json!(alias.join("nested/index.db"));
        assert_eq!(
            preflight(&rig.call(), &decode(&reply), &mut |_| Ok(())).unwrap_err(),
            UNSAFE_PATH
        );
        assert!(!rig.root.join(inside).join("nested").exists());
    }
    let rig = Rig::new();
    let actual = rig.root.join("real-parent");
    let alias = rig.root.join("alias");
    fs::create_dir(&actual).unwrap();
    symlink(&actual, &alias).unwrap();
    let mut reply = rig.reply.clone();
    reply["step"]["storage"]["backend"]["path"] = json!(alias.join("nested/state/index.db"));
    assert!(preflight(&rig.call(), &decode(&reply), &mut |_| Ok(())).is_ok());
    assert!(actual.join("nested/state/broca.lock").exists());
}

#[test]
fn a_linked_lock_is_never_opened_by_place_or_by_the_shared_undo_check() {
    for in_folder in ["backup", "undo"] {
        let rig = Rig::new();
        fs::create_dir_all(&rig.state).unwrap();
        let target = rig.root.join(in_folder).join("lock-target");
        symlink(&target, rig.state.join("broca.lock")).unwrap();
        assert_eq!(rig.preflight().unwrap_err(), UNSAFE_PATH);
        assert_eq!(check_paths(&rig.state, &rig.undo, None), Err(UNSAFE_PATH));
        assert!(!target.exists());
        rig.assert_not_staged();
    }
}

#[test]
fn only_the_state_root_itself_may_be_a_link() {
    let rig = Rig::new();
    fs::create_dir_all(rig.state.parent().unwrap()).unwrap();
    let target = rig.root.join("real-state");
    symlink(&target, &rig.state).unwrap();
    assert_eq!(rig.preflight().unwrap_err(), UNSAFE_PATH);
    assert!(!target.exists());
    fs::create_dir(&target).unwrap();
    assert!(rig.preflight().is_ok());
    assert!(target.join("broca.lock").exists());

    let class = StorageClass::Durable.store_root(&rig.state);
    symlink(&rig.undo, &class).unwrap();
    assert_eq!(rig.preflight().unwrap_err(), UNSAFE_PATH);
    fs::remove_file(class).unwrap();
    symlink(&rig.undo, rig.private()).unwrap();
    assert_eq!(rig.preflight().unwrap_err(), UNSAFE_PATH);
    fs::remove_file(rig.private()).unwrap();

    let linked_undo = rig.root.join("linked-undo");
    symlink(&rig.undo, &linked_undo).unwrap();
    let mut reply = rig.reply.clone();
    reply["step"]["undo"] = json!(linked_undo);
    assert_eq!(
        preflight(&rig.call(), &decode(&reply), &mut |_| Ok(())).unwrap_err(),
        UNSAFE_PATH
    );
    let linked_handoff = rig.root.join("linked-handoff");
    symlink(&rig.folder, &linked_handoff).unwrap();
    let call = Call::parse([linked_handoff.to_str().unwrap(), "--run", RUN]).unwrap();
    reply = rig.reply.clone();
    reply["step"]["folder"] = json!(linked_handoff);
    assert_eq!(
        preflight(&call, &decode(&reply), &mut |_| Ok(())).unwrap_err(),
        UNSAFE_PATH
    );
}

#[test]
fn the_copier_rejects_case_aliases_portable_name_errors_missing_files_and_links() {
    let rig = Rig::new();
    let entry = rig.entry();
    let target = rig.root.join("copy");
    let bad_name = CheckError::Refused(codes::FOLDER_UNREADABLE);
    for name in ["SAMPLE", "not:portable"] {
        if entry.join(name).exists() {
            continue; // A case-insensitive volume cannot hold these two names at once.
        }
        fs::create_dir(entry.join(name)).unwrap();
        assert_eq!(
            copy_tree(&entry, &target, TreeKind::Entry, |_| Ok(())),
            Err(bad_name)
        );
        assert!(!target.exists());
        fs::remove_dir(entry.join(name)).unwrap();
    }
    assert_eq!(
        tree_bytes(&entry.join("missing"), TreeKind::Entry),
        Err(bad_name)
    );
    let link = entry.join("link");
    symlink(entry.join("sample"), &link).unwrap();
    assert_eq!(
        copy_tree(&entry, &target, TreeKind::Entry, |_| Ok(())),
        Err(UNSAFE_PATH)
    );
    assert!(!target.join("link").exists());
    fs::remove_file(link).unwrap();
    fs::remove_dir_all(&target).unwrap();
    #[cfg(target_os = "linux")]
    {
        let fifo = entry.join("special");
        rustix::fs::mknodat(
            rustix::fs::CWD,
            &fifo,
            rustix::fs::FileType::Fifo,
            rustix::fs::Mode::RUSR,
            0,
        )
        .unwrap();
        assert_eq!(
            copy_tree(&entry, &target, TreeKind::Entry, |_| Ok(())),
            Err(UNSAFE_PATH)
        );
    }
}

#[test]
fn copy_streams_a_large_file_and_creates_private_independent_files() {
    let rig = Rig::new();
    let entry = rig.entry();
    let target = rig.root.join("copy");
    let bytes = vec![0x51; 200_000];
    fs::write(entry.join("sample"), &bytes).unwrap();
    let mut chunks = Vec::new();
    let hashes = copy_tree(&entry, &target, TreeKind::Entry, |n| {
        chunks.push(n);
        Ok(())
    })
    .unwrap();
    assert_eq!(
        chunks.iter().filter(|n| **n > 1).sum::<u64>(),
        bytes.len() as u64
    );
    assert!(chunks.iter().filter(|n| **n > 1).count() > 2);
    assert_eq!(hashes.get("sample"), Some(&sha(&bytes)));
    let original = fs::metadata(entry.join("sample")).unwrap();
    let copied = fs::metadata(target.join("sample")).unwrap();
    assert_ne!(original.ino(), copied.ino());
    assert_eq!(copied.mode() & 0o777, 0o600);
    assert_eq!(fs::metadata(target).unwrap().mode() & 0o777, 0o700);
}
