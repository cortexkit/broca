use super::*;
use broca_protocol::spend_budget::{Period, Scope, SpendLimit};
use std::fs;

fn root(name: &str) -> PathBuf {
    let path = broca_test_support::scratch_root()
        .join(format!("model-limits-{name}-{}", std::process::id()));
    fs::create_dir_all(&path).unwrap();
    path
}

fn unlimited(root: &Path) -> Learned {
    let service = Learned::open_locked(root).unwrap();
    assert!(service.must_wait());
    service.begin().unwrap().roster(true, Some(true));
    assert!(service.must_wait());
    service
        .begin()
        .unwrap()
        .answered(&Verdict::allow(), Some(Limits::None));
    assert!(!service.must_wait());
    service
}

#[test]
fn an_incomplete_catalog_cannot_erase_the_last_definite_answer() {
    let root = root("catalog");
    let service = Learned::open_locked(&root).unwrap();
    service.begin().unwrap().roster(false, Some(false));
    assert!(service.must_wait());
    service.begin().unwrap().roster(false, None);
    assert!(!service.must_wait(), "older service");
    let old = service.begin().unwrap();
    service.begin().unwrap().roster(true, Some(false));
    old.roster(false, Some(true));
    assert!(
        service.must_wait(),
        "installed but stopped beats an older empty roster"
    );
    service.begin().unwrap().roster(false, Some(true));
    service.begin().unwrap().roster(false, Some(false));
    service.close().unwrap();
    let reopened = Learned::open_locked(&root).unwrap();
    assert!(!reopened.must_wait(), "complete, no enabled provider");
    reopened.begin().unwrap().roster(true, Some(true));
    assert!(reopened.must_wait());
}

#[test]
fn a_newer_incomplete_listing_fences_an_older_empty_listing() {
    let root = root("incomplete-fence");
    let service = Learned::open_locked(&root).unwrap();
    service.begin().unwrap().roster(true, Some(true));
    let older = service.begin().unwrap();
    service.begin().unwrap().roster(false, Some(false));
    older.roster(false, Some(true));
    service.close().unwrap();
    assert!(Learned::open_locked(&root).unwrap().must_wait());
}

#[test]
fn a_newer_failed_listing_fences_an_older_empty_listing() {
    let root = root("failed-fence");
    let service = Learned::open_locked(&root).unwrap();
    service.begin().unwrap().roster(true, Some(true));
    let older = service.begin().unwrap();
    service.begin().unwrap().roster_failed();
    older.roster(false, Some(true));
    assert!(service.must_wait());
}

#[test]
fn even_a_second_set_fences_an_older_none_and_survives_restart() {
    let root = root("fence");
    let service = unlimited(&root);
    for word in [
        None,
        Some(Limits::Set),
        Some(serde_json::from_str("\"future\"").unwrap()),
    ] {
        let late = service.begin().unwrap();
        service.begin().unwrap().answered(&Verdict::allow(), word);
        late.answered(&Verdict::allow(), Some(Limits::None));
        assert!(service.must_wait());
    }
    service.close().unwrap();
    assert!(service.begin().is_none());
    let reopened = Learned::open_locked(&root).unwrap();
    assert!(reopened.must_wait());
    reopened
        .begin()
        .unwrap()
        .answered(&Verdict::allow(), Some(Limits::None));
    assert!(!reopened.must_wait(), "new question after the saved set");
    reopened.close().unwrap();
    assert!(!Learned::open_locked(&root).unwrap().must_wait());
}

#[test]
fn an_open_card_changes_the_word_without_saving_its_details() {
    let root = root("pending");
    let service = unlimited(&root);
    let card = Verdict::Pending {
        limit: SpendLimit::new(Scope::Overall, Period::Day, 73, 72, 90),
        card_id: "private-card".into(),
    };
    service.begin().unwrap().answered(&card, None);
    assert!(service.must_wait());
    service.close().unwrap();
    let encoded = fs::read_to_string(root.join(FILE)).unwrap();
    for field in [
        "private-card",
        "limit_nanos",
        "spent_nanos",
        "request_id",
        "credential_id",
    ] {
        assert!(!encoded.contains(field));
    }
    assert!(Learned::open_locked(&root).unwrap().must_wait());
}

#[test]
fn an_unfinished_shutdown_cannot_restore_an_old_permission() {
    let root = root("cut");
    unlimited(&root).close().unwrap();
    let service = Learned::open_locked(&root).unwrap();
    assert!(!service.must_wait());
    service
        .begin()
        .unwrap()
        .answered(&Verdict::allow(), Some(Limits::Set));
    drop(service);
    assert!(Learned::open_locked(&root).unwrap().must_wait());
    let active = unlimited(&root);
    let ticket = active.begin().unwrap();
    active.close().unwrap();
    ticket.answered(&Verdict::allow(), Some(Limits::None));
    assert!(active.must_wait());
    assert!(Learned::open_locked(&root).unwrap().must_wait());
}

#[test]
fn a_broken_save_or_a_staged_file_can_never_count_as_an_answer() {
    let root = root("failed");
    unlimited(&root).close().unwrap();
    let permission = fs::read(root.join(FILE)).unwrap();
    let service = Learned::open_locked(&root).unwrap();
    fs::create_dir(root.join(STAGING)).unwrap();
    assert!(service.close().is_err());
    fs::remove_dir(root.join(STAGING)).unwrap();
    fs::write(root.join(STAGING), permission).unwrap();
    fs::write(root.join(FILE), b"{").unwrap();
    let service = Learned::open_locked(&root).unwrap();
    assert!(service.must_wait());
    drop(service.begin().unwrap());
    service.close().unwrap();
    assert!(root.join(FILE).is_file());
    assert!(Learned::open_locked(&root).unwrap().must_wait());
}
