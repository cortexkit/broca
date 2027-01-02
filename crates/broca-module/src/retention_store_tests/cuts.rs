use super::*;
use crate::cut_state::{CutState, CutStore, Intent};
use broca_records::move_fence::{self, hold, Freeze, Moved, Tombstone};
use broca_session_store::session::PartSession;
use broca_wire::agent_data::{
    refs::{Ref, Refs},
    session_reference,
    step::Step,
    SEALED_PART_REF_KIND,
};
use serde_json::json;
use std::{fs, path::Path, time::UNIX_EPOCH};
use tokio_util::sync::CancellationToken;

const DAY: u64 = 86_400_000;
const NOW: u64 = 1_800_000_000_000;
const CUT: &str = "0123456789abcdef0123456789abcdef";
const OLDER: &str = "00000000000000000000000000000000";

fn age(path: &Path, days: u64) {
    fs::OpenOptions::new()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(UNIX_EPOCH + Duration::from_millis(NOW - days * DAY))
        .unwrap();
}

fn file(path: &Path, bytes: &[u8]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, bytes).unwrap();
}

struct Finished {
    rig: Rig,
    key: BindIdentity,
    store: CutStore,
}

impl Finished {
    async fn new(name: &str) -> Self {
        let rig = Rig::new(name, Duration::from_secs(30)).await;
        let key = rig.key("synthetic chat");
        let store = CutStore::new(&rig.root);
        fs::write(
            rig.root.join("test-clock"),
            format!(r#"{{"now_ms":{NOW}}}"#),
        )
        .unwrap();
        rig.service.clock.refresh().unwrap();
        Self { rig, key, store }
    }

    fn state(&self, step: Step) -> CutState {
        let reference = session_reference(&self.key.harness, "", &self.key.session);
        CutState {
            step,
            sessions: [(reference.r#ref.clone(), self.key.clone())].into(),
            refs: Some(Refs::new(vec![reference]).unwrap()),
            ..CutState::default()
        }
    }

    fn save(&self, cut: &str, state: &CutState, days: u64) -> PathBuf {
        let path = self.store.path(cut);
        move_fence::atomic_json(&self.rig.root, &path, state).unwrap();
        age(&path, days);
        path
    }

    fn old(&self) -> PathBuf {
        self.save(CUT, &self.state(Step::Released), 31)
    }

    fn pass(&self) {
        self.rig
            .service
            .forget_finished_cuts(&self.rig.runtime, NOW, &CancellationToken::new());
    }

    fn assert_kept_until_artifact_goes(&self, artifact: &Path, cut: &Path) {
        self.pass();
        assert!(cut.exists());
        fs::remove_file(artifact).unwrap();
        self.pass();
        assert!(!cut.exists());
    }
}

#[tokio::test]
async fn cut_forgetting_keeps_an_open_intent() {
    let f = Finished::new("cut-forget-intent").await;
    let mut state = f.state(Step::Released);
    state.intent = Some(Intent {
        op: "abort".into(),
        request: json!({"cutId": CUT, "refs": state.refs}),
    });
    let path = f.save(CUT, &state, 31);
    f.pass();
    assert!(path.exists());
}

#[tokio::test]
async fn cut_forgetting_keeps_a_step_that_can_go_on() {
    let f = Finished::new("cut-forget-ongoing").await;
    let path = f.save(CUT, &f.state(Step::Prepared), 31);
    f.pass();
    assert!(path.exists());
}

#[tokio::test]
async fn cut_forgetting_starts_at_day_30_from_the_last_write() {
    let f = Finished::new("cut-forget-age").await;
    let path = f.save(CUT, &f.state(Step::Released), 29);
    f.pass();
    assert!(path.exists());
    age(&path, 30);
    f.pass();
    assert!(!path.exists());
}

#[tokio::test]
async fn cut_forgetting_keeps_a_head_without_other_artifacts() {
    let f = Finished::new("cut-forget-head").await;
    let cut = f.old();
    let head = f
        .rig
        .ephemeral()
        .join("heads")
        .join(addr(&f.key).0)
        .join("head");
    file(&head, b"a head is enough");
    f.assert_kept_until_artifact_goes(&head, &cut);
}

#[tokio::test]
async fn cut_forgetting_keeps_a_move_fence() {
    let f = Finished::new("cut-forget-fence").await;
    let cut = f.old();
    let path = move_fence::moving_path(&f.rig.root, &addr(&f.key).0);
    move_fence::atomic_json(
        &f.rig.root,
        &path,
        &Freeze {
            store_head_version: None,
            cut_id: OLDER.into(),
            end_offset: 0,
            lineage_id: "synthetic".into(),
        },
    )
    .unwrap();
    f.assert_kept_until_artifact_goes(&path, &cut);
}

#[tokio::test]
async fn cut_forgetting_keeps_a_tombstone() {
    let f = Finished::new("cut-forget-tombstone").await;
    let cut = f.old();
    let path = move_fence::moved_path(&f.rig.root, &addr(&f.key).0, None);
    move_fence::atomic_json(
        &f.rig.root,
        &path,
        &Tombstone::Moved(Moved {
            cut_id: CUT.into(),
            holder: "synthetic target".into(),
            holder_box: None,
            lineage_id: "synthetic".into(),
        }),
    )
    .unwrap();
    f.assert_kept_until_artifact_goes(&path, &cut);
}

#[tokio::test]
async fn cut_forgetting_keeps_a_cached_stream() {
    let f = Finished::new("cut-forget-stream").await;
    let cut = f.old();
    let stream = f
        .rig
        .root
        .join("session-store-moves/streams")
        .join(addr(&f.key).0)
        .with_extension(CUT);
    file(&stream, b"synthetic cached stream");
    f.assert_kept_until_artifact_goes(&stream, &cut);
}

#[tokio::test]
async fn cut_forgetting_keeps_a_part_copied_for_the_move() {
    let f = Finished::new("cut-forget-part-copy").await;
    let cut = f.old();
    let copy = f
        .rig
        .root
        .join("session-store-moves/part-copies")
        .join(addr(&f.key).0);
    file(&copy, b"synthetic copied part");
    f.assert_kept_until_artifact_goes(&copy, &cut);
}

#[tokio::test]
async fn cut_forgetting_keeps_a_staged_part() {
    let f = Finished::new("cut-forget-staged-part").await;
    let locator = PartSession::locator(&addr(&f.key), &triple(&f.key));
    let part = Ref::new(SEALED_PART_REF_KIND, locator);
    let state = CutState {
        step: Step::Aborted,
        refs: Some(Refs::new(vec![part]).unwrap()),
        ..CutState::default()
    };
    let cut = f.save(CUT, &state, 31);
    let staged = f
        .rig
        .root
        .join("session-store-moves/staging")
        .join(CUT)
        .join(addr(&f.key).0);
    file(&staged.join("package"), b"synthetic staged part");
    f.pass();
    assert!(cut.exists());
    fs::remove_dir_all(staged).unwrap();
    f.pass();
    assert!(!cut.exists());
}

/// What lies in the move's own staging folder needs the record even if its name is no chat's: a later
/// start reads the record to know whether to install it or to throw it away.
#[tokio::test]
async fn cut_forgetting_keeps_the_moves_other_staged_files() {
    let f = Finished::new("cut-forget-staged-file").await;
    let cut = f.old();
    let staged = f
        .rig
        .root
        .join("session-store-moves/staging")
        .join(CUT)
        .join("incoming");
    file(&staged, b"synthetic staged file");
    f.assert_kept_until_artifact_goes(&staged, &cut);
}

#[tokio::test]
async fn cut_forgetting_keeps_a_part_hold_even_when_the_finished_cut_masks_it() {
    let f = Finished::new("cut-forget-held-part").await;
    let address = addr(&f.key);
    let locator = PartSession::locator(&address, &triple(&f.key));
    let state = CutState {
        step: Step::Released,
        refs: Some(Refs::new(vec![]).unwrap()),
        others: Some(Refs::new(vec![Ref::new(SEALED_PART_REF_KIND, locator)]).unwrap()),
        ..CutState::default()
    };
    let root = &f.rig.root;
    hold::take_hold(
        root,
        &address.0,
        &hold::Hold {
            cut_id: CUT.into(),
            from_offset: 0,
            end_offset: 1,
            midstate: hold::Midstate {
                chaining: "0".repeat(64),
                tail: String::new(),
            },
            digest: "0".repeat(64),
        },
    )
    .unwrap()
    .unwrap();
    let cut = f.save(CUT, &state, 31);
    assert!(hold::read_hold(root, &address.0).unwrap().is_none());
    f.pass();
    assert!(cut.exists());
    assert!(hold::read_hold(root, &address.0).unwrap().is_none());
    hold::end_hold(root, &address.0, CUT).unwrap();
    f.pass();
    assert!(!cut.exists());
}

#[tokio::test]
async fn cut_forgetting_keeps_an_unreadable_authority() {
    let f = Finished::new("cut-forget-unreadable").await;
    let cut = f.store.path(CUT);
    file(&cut, b"not cut JSON");
    age(&cut, 31);
    f.pass();
    assert_eq!(fs::read(cut).unwrap(), b"not cut JSON");
}

#[tokio::test]
async fn cut_forgetting_keeps_a_cut_with_unreadable_session_evidence() {
    let f = Finished::new("cut-forget-unreadable-evidence").await;
    let cut = f.old();
    let evidence = f.rig.root.join("late-results.db");
    file(&evidence, b"not the held call inventory");
    f.assert_kept_until_artifact_goes(&evidence, &cut);
}

#[tokio::test]
async fn cut_forgetting_does_not_follow_a_clock_that_jumped_ahead() {
    let rig = Rig::new("cut-forget-clock", Duration::from_secs(30)).await;
    let path = CutStore::new(&rig.root).path(CUT);
    move_fence::atomic_json(
        &rig.root,
        &path,
        &CutState {
            step: Step::Released,
            ..CutState::default()
        },
    )
    .unwrap();
    age(&path, 31);
    let before_jump = NOW - 29 * DAY;
    file(
        &rig.ephemeral().join("retention-clock.json"),
        json!({"believed_ms": before_jump, "later_ms": before_jump})
            .to_string()
            .as_bytes(),
    );
    // The usual expiry clock accepts a jump of this size. Forgetting has to use the older reading.
    assert!(rig.service.clock_believed(NOW));
    rig.service
        .forget_finished_cuts(&rig.runtime, NOW, &CancellationToken::new());
    assert!(path.exists());
}

#[tokio::test]
async fn cut_forgetting_removes_released_and_aborted_records_and_can_repeat_the_pass() {
    let f = Finished::new("cut-forget-terminal").await;
    let released = f.old();
    let aborted = f.save(OLDER, &f.state(Step::Aborted), 31);
    for _ in 0..2 {
        f.pass();
        assert!(!released.exists());
        assert!(!aborted.exists());
    }
}

#[tokio::test]
async fn cut_forgetting_gives_later_names_a_turn_after_a_full_window() {
    let f = Finished::new("cut-forget-window").await;
    let state = serde_json::to_vec(&CutState {
        step: Step::Prepared,
        ..CutState::default()
    })
    .unwrap();
    for n in 0..500 {
        let cut = f.store.path(&format!("{n:032x}"));
        file(&cut, &state);
        age(&cut, 31);
    }
    let last = f.old();
    f.pass();
    assert!(last.exists());
    f.pass();
    assert!(!last.exists());
}

#[tokio::test]
async fn cut_forgetting_removes_an_activated_record_after_its_chat_is_deleted() {
    let f = Finished::new("cut-forget-activated").await;
    f.rig
        .seed(
            &f.key,
            &[
                store_start("r1", Some(SECONDS), STARTED_MS),
                store_end("r1", ENDED_MS),
                store_billed("r1"),
            ],
            false,
        )
        .await;
    let cut = f.save(CUT, &f.state(Step::Activated), 31);
    f.pass();
    assert!(cut.exists());
    {
        let _lease = f.rig.service.lease(&f.key).unwrap();
        assert_eq!(
            f.rig
                .service
                .delete_store_under_lease(&f.rig.runtime, &f.key, NOW)
                .await,
            Ok(true)
        );
    }
    f.pass();
    assert!(!cut.exists());
}

#[tokio::test]
async fn cut_forgetting_does_not_take_a_cut_whose_move_holds_the_lock() {
    let f = Finished::new("cut-forget-locked").await;
    let cut = f.old();
    let guard = f.store.try_lock(CUT).unwrap().unwrap();
    let before = fs::read(&cut).unwrap();
    f.pass();
    assert_eq!(fs::read(&cut).unwrap(), before);
    drop(guard);
    f.pass();
    assert!(!cut.exists());
}

#[tokio::test]
async fn cut_forgetting_does_not_revive_an_overtaken_import_now_or_after_boot() {
    let f = Finished::new("cut-forget-overtaken").await;
    let waiting = f.save(OLDER, &f.state(Step::Imported), 33);
    let activated = f.save(CUT, &f.state(Step::Activated), 32);
    let root = &f.rig.root;
    move_fence::rebuild_fence_index(root).unwrap();
    assert!(f.rig.runtime.check_waits(&f.key).is_ok());
    f.pass();
    assert!(waiting.exists());
    assert!(activated.exists());
    assert!(f.rig.runtime.check_waits(&f.key).is_ok());
    move_fence::rebuild_fence_index(root).unwrap();
    f.rig.open_for_retained_send(&f.key).await;
    assert!(f.rig.registry.stop_and_seal().await);
}

#[cfg(unix)]
#[tokio::test]
async fn cut_forgetting_retries_directory_sync_after_an_interrupted_unlink() {
    use move_fence::io_trace::{self, Event};
    use std::{cell::Cell, rc::Rc};
    let f = Finished::new("cut-forget-crash").await;
    let cut = f.old();
    let directory = f.store.directory();
    let barriers = Rc::new(Cell::new(0));
    let observed = barriers.clone();
    let path = cut.clone();
    let _trace = io_trace::install(move |event| {
        if matches!(event, Event::BeforeDirectorySync(dir) if dir == directory) && !path.exists() {
            observed.set(observed.get() + 1);
            if observed.get() == 1 {
                return Err(std::io::Error::other("interrupted cut removal"));
            }
        }
        Ok(())
    });
    f.pass();
    assert!(!cut.exists());
    assert_eq!(barriers.get(), 1);
    f.pass();
    assert_eq!(barriers.get(), 2);
}
