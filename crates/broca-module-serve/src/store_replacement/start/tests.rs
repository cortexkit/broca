use std::{cell::RefCell, fs};

use super::*;

mod failures;
mod finish;
mod journal_temp;
mod rig;

use rig::{Answer, Rig, Run, STOPPED};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Cut {
    ReceiptComplete,
    JournalComplete,
    SentinelRemoved,
    Acknowledged,
    ProgressRemoved,
    RootSynced,
    PrivateCleaned,
    JournalRemoved,
}

type Observe = Box<dyn FnMut(Cut) -> CheckResult<()>>;
thread_local! {
    static OBSERVER: RefCell<Option<Observe>> = const { RefCell::new(None) };
}

struct Clear;
impl Drop for Clear {
    fn drop(&mut self) {
        OBSERVER.take();
    }
}

fn observe(observer: impl FnMut(Cut) -> CheckResult<()> + 'static) -> Clear {
    assert!(OBSERVER.replace(Some(Box::new(observer))).is_none());
    Clear
}

pub(super) fn at(cut: Cut) -> CheckResult<()> {
    super::super::transaction_tests::at(match cut {
        Cut::ReceiptComplete => "before complete journal",
        Cut::JournalComplete => "after complete journal",
        Cut::SentinelRemoved => "after sentinel removal",
        Cut::Acknowledged => "after acknowledgement",
        Cut::ProgressRemoved => "after progress removal",
        Cut::RootSynced => "after root sync",
        Cut::PrivateCleaned => "after private cleanup",
        Cut::JournalRemoved => "after journal removal",
    })?;
    OBSERVER.with_borrow_mut(|observer| observer.as_mut().map_or(Ok(()), |call| call(cut)))
}

#[tokio::test]
async fn fresh_start_confirms_twice_and_installs_only_the_checked_class() {
    let rig = Rig::placed().await;
    let run = Run::default();
    rig.start(&run).await.unwrap();
    assert_eq!(run.counts(), (2, 1, 1));
    rig.finished();
}

#[test]
fn exchange_id_draw_retries_zero_and_both_ids_named_by_the_pointer() {
    let mut seal = serde_json::to_value(SendCheckpointSeal::fixture()).unwrap();
    seal["previous"] = serde_json::json!({
        "exchange": "00000000000000000000000000000002",
        "commitment": "e".repeat(64),
    });
    let seal: SendCheckpointSeal = serde_json::from_value(seal).unwrap();
    let mut draws = [0, 1, 2, 3].into_iter();
    assert_eq!(
        choose_exchange_id(Some((seal.exchange(), seal.previous_id())), || Ok(draws
            .next()
            .unwrap()))
        .unwrap()
        .get(),
        3
    );
    assert_eq!(draws.next(), None);
}

#[tokio::test]
async fn ordinary_start_and_place_before_sentinel_have_no_service_answer() {
    use super::super::evidence::send_pointer::NAME as SEND_POINTER;
    use super::super::transaction_tests::{self, Boundary};

    let rig = Rig::placing().await;
    let pointer = rig.state.join(SEND_POINTER);
    let orphan = rig
        .state
        .join("restore-sends/00000000000000000000000000000001.tmp");
    fs::create_dir(orphan.parent().unwrap()).unwrap();
    fs::write(&pointer, b"unreadable pointer").unwrap();
    fs::write(&orphan, b"leftover").unwrap();
    let _probe = transaction_tests::observe(|event, _| {
        assert!(!matches!(
            event,
            Boundary::Step("read send checkpoint pointer" | "scan send checkpoint files")
        ));
        Ok(())
    });
    let run = Run::default();
    let bytes = fs::read(rig.journal()).unwrap();
    rig.start(&run).await.unwrap();
    assert_eq!(run.counts(), (0, 0, 0));
    assert_eq!(fs::read(rig.journal()).unwrap(), bytes);
    fs::remove_dir_all(rig.private()).unwrap();
    rig.start(&run).await.unwrap();
    assert_eq!(run.counts(), (0, 0, 0));
    assert_eq!(fs::read(pointer).unwrap(), b"unreadable pointer");
    assert_eq!(fs::read(orphan).unwrap(), b"leftover");
}

#[tokio::test]
async fn ordinary_start_leaves_the_existing_state_root_untouched() {
    let rig = Rig::placing().await;
    fs::remove_dir_all(rig.private()).unwrap();
    fs::remove_dir_all(rig.live()).unwrap();
    let root = &rig.state;
    let floor = root.join("feature-floor");
    fs::write(&floor, b"record-fields/v1\n").unwrap();
    let names = || {
        fs::read_dir(root)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect::<std::collections::BTreeSet<_>>()
    };
    let expected = names();
    let run = Run::default();
    rig.start(&run).await.unwrap();
    assert_eq!(run.counts(), (0, 0, 0));
    assert!(super::super::evidence::load_send_checkpoint(&rig.lock())
        .unwrap()
        .is_none());
    assert_eq!(names(), expected);
    assert_eq!(fs::read(floor).unwrap(), b"record-fields/v1\n");
}

#[tokio::test]
async fn ordinary_format_markers_are_left_to_the_format_check_not_restore() {
    let rig = Rig::placing().await;
    fs::remove_dir_all(rig.private()).unwrap();
    let run = Run::default();
    // Both use state-format. Only the restore marker should block this phase;
    // startup refuses an obsolete format in the separate check that follows.
    for (marker, expect) in [
        ("broca-restore-pending/v1:rr_synthetic", Err(DAMAGED)),
        ("broca-state/2\n", Ok(())),
        ("future-format", Ok(())),
    ] {
        fs::write(rig.sentinel(), marker).unwrap();
        assert_eq!(rig.start(&run).await, expect, "{marker}");
        assert_eq!(run.counts(), (0, 0, 0));
        assert_eq!(fs::read_to_string(rig.sentinel()).unwrap(), marker);
        assert!(!rig.refused().exists());
        assert!(!rig.private().exists());
    }
}

#[tokio::test]
async fn exchanging_resume_confirms_at_last_gate_only_if_nothing_moved() {
    for saved_original in [false, true] {
        let rig = Rig::placed().await;
        rig.record_intent(false).await;
        if saved_original {
            std::fs::rename(rig.live(), rig.previous()).unwrap();
        }
        let run = Run::default();
        rig.start(&run).await.unwrap();
        assert_eq!(run.counts(), (if saved_original { 1 } else { 2 }, 0, 1));
        rig.finished();
    }
}

#[tokio::test]
async fn placed_journal_cancels_receipt_only_intent_before_preparation() {
    use super::super::evidence::ExchangeState;
    let rig = Rig::placed().await;
    rig.record_intent(true).await;
    let ExchangeState::Exchanging(intent) = rig.receipt().exchange else {
        panic!("expected a receipt-only intent");
    };
    let run = Run {
        key_error: true,
        ..Run::default()
    };
    assert_eq!(rig.start(&run).await, Err(STOPPED));
    assert_eq!(run.counts(), (1, 1, 0));
    let ExchangeState::NotStarted { floors: Some(kept) } = rig.receipt().exchange else {
        panic!("expected cancelled intent with retained floors");
    };
    assert!(kept == intent.floors);
    assert!(!rig.private().join(&intent.candidate).exists());
    assert!(!rig.previous().exists());
    let run = Run::default();
    rig.start(&run).await.unwrap();
    assert_eq!(run.counts(), (2, 1, 1));
    rig.finished();
}
