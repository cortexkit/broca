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
