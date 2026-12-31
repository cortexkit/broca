use super::super::fence_folder as folder;
use super::*;
use std::{cell::RefCell, rc::Rc};

const ADDRESS: &str = "0123456789abcdef";

fn root(tag: &str) -> PathBuf {
    let root =
        broca_test_support::scratch_root().join(format!("left-marks-{}-{tag}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

fn mark(move_id: &str) -> Left {
    Left::new(
        LeftSession {
            project_root: "/project".into(),
            harness: "runner".into(),
            session: "chat".into(),
        },
        move_id,
        "leave-one",
        17,
        "ab".repeat(16),
        true,
    )
}

#[test]
fn a_mark_reads_back_whole_and_goes_when_it_is_removed() {
    let root = root("round-trip");
    assert_eq!(read_left(&root, ADDRESS).unwrap(), None);
    assert!(left_addresses(&root).unwrap().is_empty());
    write_left(&root, ADDRESS, &mark("move-one")).unwrap();
    assert_eq!(read_left(&root, ADDRESS).unwrap(), Some(mark("move-one")));
    // A move's fences lie in the same folder and are no marks.
    std::fs::write(folder(&root).join("fedcba9876543210.moved"), b"{}").unwrap();
    assert_eq!(left_addresses(&root).unwrap(), [ADDRESS]);
    let stored: Value = read_json(&left_path(&root, ADDRESS)).unwrap().unwrap();
    assert_eq!(
        std::fs::read(left_path(&root, ADDRESS)).unwrap(),
        br#"{"version":1,"triple":{"project_root":"/project","harness":"runner","session":"chat"},"move_id":"move-one","request_key":"leave-one","left_at_ms":17,"incarnation":"abababababababababababababababab","own_part":true}"#,
    );
    assert_eq!(
        stored,
        serde_json::json!({
            "version": 1,
            "triple": {"project_root": "/project", "harness": "runner", "session": "chat"},
            "move_id": "move-one",
            "request_key": "leave-one",
            "left_at_ms": 17,
            "incarnation": "ab".repeat(16),
            "own_part": true,
        })
    );
    remove_left(&root, ADDRESS).unwrap();
    remove_left(&root, ADDRESS).unwrap();
    assert_eq!(read_left(&root, ADDRESS).unwrap(), None);
}

#[test]
fn a_mark_counts_only_in_the_history_named_by_its_file() {
    let root = root("history-names");
    let this = "12".repeat(16);
    let older = "34".repeat(16);
    let mark = mark("moved-in-this-history").with_history(Some(&this));
    write_left(&root, ADDRESS, &mark).unwrap();
    let this_path = folder(&root).join(format!("{ADDRESS}.{this}.left"));
    let older_path = folder(&root).join(format!("{ADDRESS}.{older}.left"));
    let stored: Value = read_json(&this_path).unwrap().unwrap();
    assert_eq!(stored["version"], 2);
    assert_eq!(stored["history"], this);
    std::fs::write(&older_path, b"unreadable older version").unwrap();
    std::fs::write(left_path(&root, ADDRESS), b"unreadable legacy version").unwrap();
    assert_eq!(left_addresses(&root).unwrap(), [ADDRESS]);
    assert_eq!(
        matching(&root, ADDRESS, &mark.incarnation, Some(&this)).unwrap(),
        Some(mark)
    );
    assert!(matching(&root, ADDRESS, &"ba".repeat(16), Some(&this))
        .unwrap()
        .is_none());
    std::fs::write(&this_path, b"unreadable current version").unwrap();
    assert!(read_history(&root, ADDRESS, Some(&this)).is_err());
    remove_history(&root, ADDRESS, Some(&this)).unwrap();
    assert_eq!(read_history(&root, ADDRESS, Some(&this)).unwrap(), None);
    assert!(older_path.exists());
    assert!(left_path(&root, ADDRESS).exists());
}

#[test]
fn undo_carries_leave_facts_or_the_exact_damage() {
    let root = root("carry-history");
    let old = "12".repeat(16);
    let new = "34".repeat(16);
    let mark = mark("move-one").with_history(Some(&old));
    write_left(&root, ADDRESS, &mark).unwrap();
    // The mark of an earlier session at the address says nothing about this one.
    carry_history(&root, ADDRESS, &"cd".repeat(16), Some(&old), &new).unwrap();
    assert!(!history_path(&root, ADDRESS, Some(&new)).exists());
    carry_history(&root, ADDRESS, &mark.incarnation, Some(&old), &new).unwrap();
    assert_eq!(
        read_history(&root, ADDRESS, Some(&new)).unwrap(),
        Some(mark.with_history(Some(&new)))
    );
    let bytes = b"{\"version\":2,\"broken\":\xff";
    std::fs::write(history_path(&root, ADDRESS, Some(&old)), bytes).unwrap();
    carry_history(&root, ADDRESS, &"ab".repeat(16), Some(&old), &new).unwrap();
    assert_eq!(
        std::fs::read(history_path(&root, ADDRESS, Some(&new))).unwrap(),
        bytes
    );
    assert!(read_history(&root, ADDRESS, Some(&new)).is_err());
}

#[test]
fn a_folder_in_place_of_a_mark_keeps_the_carried_history_closed() {
    let root = root("carry-folder");
    let new = "34".repeat(16);
    std::fs::create_dir_all(left_path(&root, ADDRESS)).unwrap();
    carry_history(&root, ADDRESS, &"ab".repeat(16), None, &new).unwrap();
    assert!(read_history(&root, ADDRESS, Some(&new)).is_err());
}

/// A mark that can't be read right now may be readable at the next start. Carrying an empty one
/// would close the session for good.
#[test]
#[cfg(unix)]
fn a_mark_that_cannot_be_read_right_now_stops_the_carry() {
    let root = root("carry-read-error");
    let new = "34".repeat(16);
    std::fs::create_dir_all(folder(&root)).unwrap();
    let path = left_path(&root, ADDRESS);
    std::os::unix::fs::symlink(&path, &path).unwrap();
    carry_history(&root, ADDRESS, &"ab".repeat(16), None, &new).unwrap_err();
    assert_eq!(read_history(&root, ADDRESS, Some(&new)).unwrap(), None);
}

#[test]
#[cfg(any(unix, windows))]
fn a_cut_before_a_carried_mark_is_published_leaves_one_retry_temporary() {
    let root = root("carry-cut");
    write_left(&root, ADDRESS, &mark("move-one")).unwrap();
    for history in ["12".repeat(16), "34".repeat(16)] {
        let trace = io_trace::install(|event| {
            if matches!(event, io_trace::Event::BeforePublish(_)) {
                return Err(io::Error::other("cut before rename"));
            }
            Ok(())
        });
        let result = carry_history(&root, ADDRESS, &"ab".repeat(16), None, &history);
        drop(trace);
        assert!(result.is_err());
        assert!(read_history(&root, ADDRESS, Some(&history))
            .unwrap()
            .is_none());
        assert_eq!(fs::read_dir(folder(&root)).unwrap().count(), 2);
    }
    let history = "56".repeat(16);
    carry_history(&root, ADDRESS, &"ab".repeat(16), None, &history).unwrap();
    assert_eq!(fs::read_dir(folder(&root)).unwrap().count(), 2);
    assert!(read_history(&root, ADDRESS, Some(&history))
        .unwrap()
        .is_some());
}

#[test]
fn a_mark_this_build_cannot_read_is_an_error_and_not_an_absent_mark() {
    let root = root("unreadable");
    write_left(&root, ADDRESS, &mark("move-one")).unwrap();
    let path = left_path(&root, ADDRESS);
    let written: Value = read_json(&path).unwrap().unwrap();
    let changed = |change: &dyn Fn(&mut Value)| {
        let mut value = written.clone();
        change(&mut value);
        serde_json::to_vec(&value).unwrap()
    };
    for bytes in [
        changed(&|mark| mark["version"] = 2.into()),
        changed(&|mark| {
            mark.as_object_mut().unwrap().remove("version");
        }),
        changed(&|mark| mark["later"] = true.into()),
        changed(&|mark| {
            mark.as_object_mut().unwrap().remove("own_part");
        }),
        b"{\"version\": 1".to_vec(),
        Vec::new(),
    ] {
        std::fs::write(&path, &bytes).unwrap();
        let error = read_left(&root, ADDRESS).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{bytes:?}");
    }
}

/// A mark that is read back may not have reached the disk, so its folder is synced again.
#[test]
#[cfg(any(unix, windows))]
fn settling_a_mark_syncs_its_folder() {
    let root = root("settled").canonicalize().unwrap();
    write_left(&root, ADDRESS, &mark("move-one")).unwrap();
    let synced = Rc::new(RefCell::new(Vec::new()));
    let seen = Rc::clone(&synced);
    let trace = io_trace::install(move |event| {
        if let io_trace::Event::DirectorySync(path) = event {
            seen.borrow_mut().push(path);
        }
        Ok(())
    });
    settle_left(&root).unwrap();
    drop(trace);
    assert_eq!(synced.borrow().first(), Some(&folder(&root)));
}

/// Stops the write at every step it takes. What is there afterwards is no mark or the whole
/// mark, and writing it again succeeds.
#[test]
#[cfg(any(unix, windows))]
fn a_write_stopped_at_any_step_leaves_no_mark_or_a_whole_one() {
    let mut outcomes = [false; 2];
    for stop in 0.. {
        let root = root(&format!("stopped-{stop}"));
        let seen = Rc::new(RefCell::new(0));
        let count = Rc::clone(&seen);
        let trace = io_trace::install(move |_| {
            let mut seen = count.borrow_mut();
            *seen += 1;
            if *seen > stop {
                return Err(io::Error::other("stopped"));
            }
            Ok(())
        });
        let written = write_left(&root, ADDRESS, &mark("move-one"));
        drop(trace);
        let found = read_left(&root, ADDRESS).unwrap();
        assert!(found.is_none() || found == Some(mark("move-one")));
        outcomes[usize::from(found.is_some())] = true;
        if written.is_ok() {
            assert!(found.is_some());
            break;
        }
        write_left(&root, ADDRESS, &mark("move-one")).unwrap();
        settle_left(&root).unwrap();
        assert_eq!(read_left(&root, ADDRESS).unwrap(), Some(mark("move-one")));
    }
    assert_eq!(outcomes, [true, true], "both outcomes were stopped at");
}
