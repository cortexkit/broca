use broca_records::floor::FEATURE_FLOOR_FILENAME;
use broca_session_store::codec::hex;

use super::super::super::Files;
use super::super::{
    assert_refused, identity, prepare_return, read_staged_return, stage, EditedStore, AT, STOPPED,
};
use super::*;
use crate::store_replacement::evidence::{digest_tree, TreeKind};
use crate::store_replacement::paths::UNSAFE_PATH;
use crate::store_replacement::tree::copy_tree;

#[tokio::test]
async fn prepare_return_rejects_an_equal_byte_hard_link_before_writing() {
    let store = EditedStore::new(Cipher::None, true).await;
    let rig = &store.rig;
    stage_rig(rig).await;
    let lock = acquire(&rig.state).unwrap();
    let staged = read_staged_return(&lock).unwrap().unwrap();
    let (source, digest) = staged.original().unwrap();
    let open = store.local.head(source, &store.key).open_log.unwrap();
    let rel = Path::new("logs")
        .join(&store.local.addr.0)
        .join(hex(&open.change.0));
    let unchanged = snapshot(&rig.state);
    let mut reports = 0;
    let result = prepare_return(
        &lock,
        AT,
        |_| ready(Ok(settled(&store.key))),
        |_| {
            reports += 1;
            if reports == 2 {
                let work = one_attempt(rig);
                let copy = class(&work);
                fs::remove_file(copy.join(&rel)).unwrap();
                fs::hard_link(source.join(&rel), copy.join(&rel)).unwrap();
                assert_eq!(
                    digest_tree(&copy, TreeKind::Class, |_| Ok(()))
                        .unwrap()
                        .sha256,
                    digest
                );
            }
            Ok(())
        },
    )
    .await;
    assert_refused(result, UNSAFE_PATH);
    assert_eq!(reports, 2);
    assert!(attempts(rig).is_empty());
    assert_eq!(snapshot(&rig.state), unchanged);
    let prepared = prepare_return(&lock, AT, |_| ready(Ok(settled(&store.key))), |_| Ok(()))
        .await
        .unwrap()
        .unwrap();
    prepared.recheck().unwrap();
    drop(prepared);
    assert!(attempts(rig).is_empty());
    assert_eq!(snapshot(&rig.state), unchanged);
}

#[derive(Clone, Copy)]
enum Change {
    Bytes,
    Class,
    Attempt,
}

#[tokio::test]
async fn prepare_return_refuses_output_replaced_at_the_final_report() {
    for change in [Change::Bytes, Change::Class, Change::Attempt] {
        let store = EditedStore::new(Cipher::None, true).await;
        let rig = &store.rig;
        stage_rig(rig).await;
        let lock = acquire(&rig.state).unwrap();
        let staged = read_staged_return(&lock).unwrap().unwrap();
        let (source, original_digest) = staged.original().unwrap();
        let previous = snapshot(source);
        let live = snapshot(&rig.live());
        let mut reports = 0;
        let aside = rig.base.join("saved-work");
        let result = prepare_return(
            &lock,
            AT,
            |_| ready(Ok(settled(&store.key))),
            |units| {
                reports += 1;
                match reports {
                    1 => {
                        assert_eq!(units, 3);
                        assert!(attempts(rig).is_empty());
                    }
                    2 => {
                        assert!(units > 0);
                        let work = one_attempt(rig);
                        assert_eq!(fs::read_dir(&work).unwrap().count(), 1);
                        assert_eq!(
                            digest_tree(&class(&work), TreeKind::Class, |_| Ok(()))
                                .unwrap()
                                .sha256,
                            original_digest,
                        );
                    }
                    3 => {
                        assert!(units > 0);
                        let work = one_attempt(rig);
                        assert_eq!(
                            fs::read(work.join(USED)).unwrap(),
                            b"broca-replacement/v1\n"
                        );
                        assert!(work.join(FEATURE_FLOOR_FILENAME).is_file());
                        match change {
                            Change::Bytes => {
                                fs::write(class(&work).join("local"), b"replacement").unwrap()
                            }
                            Change::Class => substitute(&class(&work), &aside),
                            Change::Attempt => substitute(&work, &aside),
                        }
                    }
                    _ => panic!("a report ran inside a phase"),
                }
                Ok(())
            },
        )
        .await;
        assert_refused(result, STOPPED);
        assert_eq!(reports, 3);
        match change {
            Change::Bytes => assert!(attempts(rig).is_empty()),
            Change::Class => assert_eq!(snapshot(&class(&one_attempt(rig))), snapshot(&aside)),
            Change::Attempt => assert_eq!(snapshot(&one_attempt(rig)), snapshot(&aside)),
        }
        assert_eq!(snapshot(source), previous);
        assert_eq!(snapshot(&rig.live()), live);
    }
}

fn one_attempt(rig: &Rig) -> std::path::PathBuf {
    let paths = attempts(rig);
    assert_eq!(paths.len(), 1);
    let path = paths.into_iter().next().unwrap();
    let name = path.file_name().unwrap().to_str().unwrap();
    let suffix = name.strip_prefix("return-work-").unwrap();
    assert_eq!(suffix.len(), 32);
    assert!(suffix
        .bytes()
        .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
    path
}

fn substitute(path: &Path, aside: &Path) {
    let bytes = snapshot(path);
    let id = identity(path).unwrap();
    fs::rename(path, aside).unwrap();
    copy_tree(aside, path, TreeKind::Class, |_| Ok(())).unwrap();
    assert_eq!(snapshot(path), bytes);
    assert_ne!(identity(path).unwrap(), id);
}

#[tokio::test]
async fn prepare_return_recheck_refuses_class_marker_floor_and_identity_changes() {
    let store = EditedStore::new(Cipher::None, true).await;
    let rig = &store.rig;
    stage(&store).await;
    let lock = acquire(&rig.state).unwrap();
    let before = snapshot(&rig.state);
    let prepared = prepare_return(&lock, AT, |_| ready(Ok(settled(&store.key))), |_| Ok(()))
        .await
        .unwrap()
        .unwrap();
    let path = prepared.working_path().unwrap();
    let work = path.parent().unwrap();
    let class_before = snapshot(path);
    prepared.recheck().unwrap();

    for (file, in_class) in [
        (path.join("local"), true),
        (work.join(USED), false),
        (work.join(FEATURE_FLOOR_FILENAME), false),
    ] {
        let contents = fs::read(&file).unwrap();
        let mut changed = contents.clone();
        changed.extend_from_slice(b"changed after preparation");
        fs::write(&file, changed).unwrap();
        assert_eq!(snapshot(path) != class_before, in_class);
        assert_eq!(prepared.recheck(), Err(STOPPED), "{}", file.display());
        fs::write(file, contents).unwrap();
        prepared.recheck().unwrap();
    }

    let aside = rig.base.join("saved-class");
    substitute(path, &aside);
    assert_eq!(snapshot(path), class_before);
    assert_eq!(prepared.recheck(), Err(STOPPED));
    fs::remove_dir_all(path).unwrap();
    fs::rename(aside, path).unwrap();
    prepared.recheck().unwrap();
    drop(prepared);
    assert!(attempts(rig).is_empty());
    assert_eq!(snapshot(&rig.state), before);
}

#[derive(Clone, Copy, Debug)]
enum Substitution {
    Directory,
    #[cfg(unix)]
    Link,
}

const SUBSTITUTIONS: &[Substitution] = &[
    Substitution::Directory,
    #[cfg(unix)]
    Substitution::Link,
];

impl Substitution {
    fn install(self, rig: &Rig, work: &Path) {
        let aside = rig.base.join("moved-attempt");
        let before = snapshot(work);
        let owned_id = identity(work).unwrap();
        match self {
            Self::Directory => substitute(work, &aside),
            #[cfg(unix)]
            Self::Link => {
                let target = rig.base.join("link-target");
                fs::rename(work, &aside).unwrap();
                copy_tree(&aside, &target, TreeKind::Class, |_| Ok(())).unwrap();
                std::os::unix::fs::symlink(target, work).unwrap();
            }
        }
        assert_eq!(identity(&aside).unwrap(), owned_id);
        assert_eq!(snapshot(work), before);
    }

    fn assert_survived(self, rig: &Rig, work: &Path, before: &Files) {
        let metadata = fs::symlink_metadata(work).unwrap();
        match self {
            Self::Directory => assert!(metadata.is_dir()),
            #[cfg(unix)]
            Self::Link => {
                assert!(metadata.is_symlink());
                let target = rig.base.join("link-target");
                assert_eq!(fs::read_link(work).unwrap(), target);
                assert_eq!(&snapshot(&target), before);
            }
        }
        assert_eq!(&snapshot(work), before);
        assert_eq!(&snapshot(&rig.base.join("moved-attempt")), before);
    }
}

#[tokio::test]
async fn prepare_return_refuses_copy_substitution_before_settlement_writes() {
    for &substitution in SUBSTITUTIONS {
        let store = EditedStore::new(Cipher::None, true).await;
        let rig = &store.rig;
        stage(&store).await;
        let lock = acquire(&rig.state).unwrap();
        let staged = read_staged_return(&lock).unwrap().unwrap();
        let (original, _) = staged.original().unwrap();
        let live = snapshot(&rig.live());
        let previous = snapshot(original);
        let mut reports = 0;
        let mut changed = None;
        let result = prepare_return(
            &lock,
            AT,
            |_| ready(Ok(settled(&store.key))),
            |units| {
                reports += 1;
                match reports {
                    1 => {
                        assert_eq!(units, 3);
                        assert!(attempts(rig).is_empty());
                    }
                    2 => {
                        let work = one_attempt(rig);
                        let before = snapshot(&work);
                        assert_eq!(snapshot(&class(&work)), previous);
                        assert_eq!(fs::read_dir(&work).unwrap().count(), 1);
                        substitution.install(rig, &work);
                        changed = Some((work, before));
                    }
                    _ => panic!("settlement ran after a {substitution:?} substitution"),
                }
                Ok(())
            },
        )
        .await;
        assert_refused(result, STOPPED);
        assert_eq!(reports, 2);
        let (work, before) = changed.unwrap();
        substitution.assert_survived(rig, &work, &before);
        assert_eq!(snapshot(original), previous);
        assert_eq!(snapshot(&rig.live()), live);
    }
}

#[tokio::test]
async fn prepare_return_drop_preserves_both_a_substitute_and_the_moved_attempt() {
    for &substitution in SUBSTITUTIONS {
        let store = EditedStore::new(Cipher::None, true).await;
        let rig = &store.rig;
        stage(&store).await;
        let lock = acquire(&rig.state).unwrap();
        let staged = read_staged_return(&lock).unwrap().unwrap();
        let (original, _) = staged.original().unwrap();
        let live = snapshot(&rig.live());
        let previous = snapshot(original);
        let prepared = prepare_return(&lock, AT, |_| ready(Ok(settled(&store.key))), |_| Ok(()))
            .await
            .unwrap()
            .unwrap();
        prepared.recheck().unwrap();
        let work = one_attempt(rig);
        assert_eq!(prepared.working_path().unwrap(), class(&work));
        let before = snapshot(&work);
        substitution.install(rig, &work);
        drop(prepared);
        substitution.assert_survived(rig, &work, &before);
        assert_eq!(snapshot(original), previous);
        assert_eq!(snapshot(&rig.live()), live);
    }
}
