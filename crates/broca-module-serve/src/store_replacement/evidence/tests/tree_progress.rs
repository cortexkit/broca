use std::cell::Cell;

use cortexkit_restore::folder::{Restored, PROGRESS_NAME, REFUSED_NAME};
use serde_json::Value;

use super::*;

#[test]
fn streaming_entry_digest_matches_the_published_verifier() {
    let rig = Rig::new();
    let entry = rig.handoff.join("entry");
    fs::create_dir_all(entry.join("nested")).unwrap();
    let big = vec![b'x'; 200_000];
    fs::write(entry.join("nested/big"), &big).unwrap();
    fs::write(entry.join(".DS_Store"), b"finder").unwrap();
    fs::write(entry.join("z"), b"last").unwrap();

    let mut chunks = Vec::new();
    let digest = digest_tree(&entry, TreeKind::Entry, |bytes| {
        chunks.push(bytes);
        Ok(())
    })
    .unwrap();
    assert_eq!(chunks.into_iter().sum::<u64>(), 200_010);
    let mut handoff = rig.handoff();
    handoff.entries[0].digest = Some(digest.sha256.clone());
    handoff.write(&rig.handoff).unwrap();
    Handoff::open(&rig.handoff, "broca")
        .unwrap()
        .verify()
        .unwrap();

    let class = digest_tree(&entry, TreeKind::Class, |_| Ok(())).unwrap();
    assert!(digest.files.contains_key(".DS_Store"));
    assert!(!class.files.contains_key(".DS_Store"));
    assert_ne!(class.sha256, digest.sha256);
    fs::remove_file(entry.join(".DS_Store")).unwrap();
    let no_finder = digest_tree(&entry, TreeKind::Entry, |_| Ok(())).unwrap();
    assert_eq!(class.sha256, no_finder.sha256);
    assert_eq!(class.files, no_finder.files);
    fs::create_dir(entry.join(".DS_Store")).unwrap();
    fs::write(entry.join(".DS_Store/meaningful"), b"ordinary data").unwrap();
    let class = digest_tree(&entry, TreeKind::Class, |_| Ok(())).unwrap();
    assert!(class.files.contains_key(".DS_Store/meaningful"));
}

#[test]
fn hashing_reports_completed_bytes_multiple_times_inside_one_file() {
    let rig = Rig::new();
    let data = vec![123; 220_000];
    let path = rig.base.join("bytes");
    fs::write(&path, &data).unwrap();
    let clock = Cell::new(0);
    let mut reported = Vec::new();
    {
        let mut hook = |progress: &cortexkit_restore::answer::ProgressStatus| {
            reported.push(progress.done);
            Ok(())
        };
        let mut progress = WorkProgress::with_clock("checking", &mut hook, || clock.get());
        progress.advance(0).unwrap();
        let digest = digest_file(&path, |bytes| {
            clock.set(clock.get() + 5_000);
            progress.advance(bytes)
        })
        .unwrap();
        assert_eq!(digest, format!("{:x}", Sha256::digest(data)));
        clock.set(80_000);
        progress.advance(0).unwrap();
    }
    assert_eq!(reported, [65_536, 196_608]);
    assert!(!rig.state.join(PROGRESS_NAME).exists());
    assert!(!rig.state.join(REFUSED_NAME).exists());
}

#[test]
fn first_start_progress_writes_only_after_work_and_throttles_both_outputs() {
    let rig = Rig::new();
    let (_, receipt) = rig.records(false);
    let lock = rig.lock();
    let state = Evidence::new(&lock, RUN).unwrap();
    let undo = state.undo(&rig.undo).unwrap();
    undo.write_receipt(&receipt).unwrap();
    Restored::write(state.root(), &rig.handoff(), 9).unwrap();
    let path = rig.state.join(PROGRESS_NAME);
    let read = || -> Value { serde_json::from_slice(&fs::read(&path).unwrap()).unwrap() };
    let clock = Cell::new(0);
    let mut reported = Vec::new();
    {
        let mut hook = |progress: &cortexkit_restore::answer::ProgressStatus| {
            assert_eq!(read()["progress"]["done"], progress.done);
            reported.push(progress.done);
            Ok(())
        };
        let mut work =
            WorkProgress::first_start(&undo, "preparing", &mut hook, || clock.get()).unwrap();
        work.advance(0).unwrap();
        assert!(!path.exists());
        work.advance(3).unwrap();
        clock.set(9_999);
        work.advance(9).unwrap();
        assert_eq!(read()["progress"]["done"], 3);
        clock.set(10_000);
        work.advance(0).unwrap();
        assert_eq!(read()["progress"]["done"], 3);
        work.advance(1).unwrap();
        assert_eq!(read()["progress"]["done"], 13);
        fs::remove_file(&path).unwrap();
        fs::create_dir(&path).unwrap();
        clock.set(20_000);
        assert_eq!(work.advance(1), Err(CheckError::NotFinished));
    }
    assert_eq!(reported, [3, 13]);
    assert!(!rig.state.join(REFUSED_NAME).exists());
}

#[test]
fn a_stopped_hook_ends_hashing_as_not_finished() {
    let rig = Rig::new();
    let path = rig.base.join("bytes");
    fs::write(&path, vec![b'x'; 200_000]).unwrap();
    let mut hook = |_: &cortexkit_restore::answer::ProgressStatus| Err(io::Error::other("stopped"));
    let mut work = WorkProgress::with_clock("checking", &mut hook, || 0);
    assert_eq!(
        digest_file(&path, |bytes| work.advance(bytes)),
        Err(CheckError::NotFinished)
    );
    assert!(!rig.state.join(REFUSED_NAME).exists());
}

#[cfg(unix)]
#[test]
fn finder_links_are_refused_in_both_kinds_of_tree() {
    use std::os::unix::fs::symlink;

    let rig = Rig::new();
    symlink("missing", rig.handoff.join(".DS_Store")).unwrap();
    for kind in [TreeKind::Entry, TreeKind::Class] {
        assert!(matches!(
            digest_tree(&rig.handoff, kind, |_| Ok(())),
            Err(UNSAFE_PATH)
        ));
    }
}
