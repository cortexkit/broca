use super::*;

const PART: &str = "0123456789abcdef";
const ONE: &str = "1111111111111111";
const TWO: &str = "2222222222222222";

fn root(tag: &str) -> PathBuf {
    let root =
        broca_test_support::scratch_root().join(format!("part-names-{}-{tag}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

#[test]
fn names_are_listed_until_they_are_removed() {
    let root = root("listed");
    finish(&root).unwrap();
    assert!(list(&root, PART).unwrap().unwrap().is_empty());
    for naming in [TWO, ONE, ONE] {
        add(&root, PART, naming).unwrap();
    }
    std::fs::write(folder(&root, PART).join(".DS_Store"), b"").unwrap();
    assert_eq!(list(&root, PART).unwrap().unwrap(), [ONE, TWO]);
    assert_eq!(
        std::fs::metadata(folder(&root, PART).join(ONE))
            .unwrap()
            .len(),
        0
    );
    remove(&root, PART, ONE).unwrap();
    remove(&root, PART, ONE).unwrap();
    assert_eq!(list(&root, PART).unwrap().unwrap(), [TWO]);
}

#[test]
fn only_addresses_become_file_names() {
    let root = root("addresses");
    for wrong in ["", "..", "0123456789ABCDEF", "0123456789abcde", "a/b"] {
        assert!(add(&root, wrong, ONE).is_err(), "{wrong}");
        assert!(add(&root, PART, wrong).is_err(), "{wrong}");
        assert!(remove(&root, PART, wrong).is_err(), "{wrong}");
    }
    assert_eq!(
        std::fs::read_dir(&root).unwrap().count(),
        0,
        "a refusal wrote"
    );
    finish(&root).unwrap();
    assert!(list(&root, "..").unwrap().unwrap().is_empty());
}

/// Names written before the sessions were read don't look like all of them, and are kept.
#[test]
fn names_answer_only_once_they_are_complete() {
    let root = root("complete");
    add(&root, PART, ONE).unwrap();
    assert!(!complete(&root).unwrap());
    assert_eq!(list(&root, PART).unwrap(), None);
    finish(&root).unwrap();
    assert!(complete(&root).unwrap());
    add(&root, PART, TWO).unwrap();
    assert_eq!(list(&root, PART).unwrap().unwrap(), [ONE, TWO]);
    assert_eq!(std::fs::read_dir(&root).unwrap().count(), 1);
}

#[test]
fn exchange_makes_missing_part_names_inconclusive_until_the_rebuild() {
    let root = root("exchange");
    finish(&root).unwrap();
    add(&root, PART, ONE).unwrap();
    assert_eq!(list(&root, PART).unwrap(), Some(vec![ONE.into()]));
    invalidate(&root).unwrap();
    invalidate(&root).unwrap();
    assert_eq!(list(&root, PART).unwrap(), None);
    add(&root, PART, TWO).unwrap();
    finish(&root).unwrap();
    assert_eq!(
        list(&root, PART).unwrap(),
        Some(vec![ONE.into(), TWO.into()])
    );
}

#[test]
#[cfg(any(unix, windows))]
fn a_cut_after_invalidating_the_names_leaves_them_incomplete_and_repeats_the_sync() {
    use crate::move_fence::io_trace::{self, Event};
    let root = root("exchange-cut");
    finish(&root).unwrap();
    let trace = io_trace::install(|event| {
        if matches!(event, Event::DirectorySync(_)) {
            return Err(io::Error::other("cut before the directory sync"));
        }
        Ok(())
    });
    assert!(invalidate(&root).is_err());
    assert_eq!(list(&root, PART).unwrap(), None);
    assert!(
        invalidate(&root).is_err(),
        "the retry must still sync the root"
    );
    drop(trace);
    invalidate(&root).unwrap();
    assert_eq!(list(&root, PART).unwrap(), None);
}

/// The name has reached the disk when `add` answers: its own entry, and every folder above it.
#[test]
#[cfg(any(unix, windows))]
fn a_name_is_durable_with_the_folders_that_lead_to_it() {
    use crate::move_fence::io_trace::{self, Event};
    use std::{cell::RefCell, rc::Rc};
    let root = root("durable").canonicalize().unwrap();
    let synced = Rc::new(RefCell::new(Vec::new()));
    let seen = Rc::clone(&synced);
    let trace = io_trace::install(move |event| {
        if let Event::DirectorySync(path) = event {
            seen.borrow_mut().push(path);
        }
        Ok(())
    });
    finish(&root).unwrap();
    assert_eq!(
        synced.borrow_mut().split_off(0),
        [root.join("part-names.partial"), root.clone(), root.clone()],
        "the folder itself, its entry, and its new name"
    );
    add(&root, PART, ONE).unwrap();
    drop(trace);
    let synced = synced.borrow();
    let part = root.join("part-names").join(PART);
    assert_eq!(
        *synced,
        [part.clone(), root.join("part-names"), root.clone(), part]
    );
}
