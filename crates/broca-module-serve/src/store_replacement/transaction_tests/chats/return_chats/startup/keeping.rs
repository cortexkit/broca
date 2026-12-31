use std::cell::Cell;
use std::rc::Rc;

use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use super::*;
use crate::store_replacement::keeping::KEEP_MS;
use crate::store_replacement::transaction_tests::test_time;
use crate::store_replacement::{doctor_kept_returns, sweep_exchanges};

const DAY: u64 = KEEP_MS / 30;
const RETURNED: u64 = AT + DAY;

async fn returned(cipher: Cipher) -> (EditedStore, PathBuf) {
    let store = EditedStore::new(cipher, true).await;
    let rig = &store.rig;
    assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
    let staged = record(rig).unwrap();
    let run = Attempt {
        keys: Some(&|| Ok(keys(&store.key))),
        ..Attempt::default()
    };
    rig.start_return(&run, RETURNED).await.unwrap();
    let kept = assert_completed(rig, &staged, RETURNED);
    assert_eq!(snapshot(&kept.join(DISPLACED)), store.edited);
    (store, kept)
}

#[tokio::test]
async fn expired_kept_returns_resume_after_each_unsynced_and_synced_removal() {
    for (index, cut) in [
        "kept original removed",
        "kept original removal synced",
        "kept displaced removed",
        "kept displaced removal synced",
        "kept record removed",
        "kept record removal synced",
        "kept folder removed",
        "kept folder removal synced",
    ]
    .into_iter()
    .enumerate()
    {
        let (store, kept) = returned(CIPHERS[index % CIPHERS.len()]).await;
        let rig = &store.rig;
        let lock = acquire(&rig.state).unwrap();
        let stop = CancellationToken::new();
        let before = test_time(&rig.state, RETURNED + 29 * DAY);
        sweep_exchanges(&lock, &store.key, before, &stop);
        assert!(kept.join(ORIGINAL).is_dir());
        assert!(kept.join(DISPLACED).is_dir());
        assert!(kept.join(kept_return::NAME).is_file());
        let found = doctor_kept_returns(&rig.state);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].path, kept);
        assert_eq!(found[0].kept_until_ms, Some(RETURNED + KEEP_MS));
        assert!(found[0].bytes.unwrap() > 0);

        let live = snapshot(&rig.live());
        let after = test_time(&rig.state, RETURNED + 31 * DAY);
        let cuts = Rc::new(Cell::new(0));
        {
            let cuts = cuts.clone();
            let _guard = observe(move |at, _| {
                if at == Boundary::Step(cut) {
                    cuts.set(cuts.get() + 1);
                    return Err(STOP);
                }
                Ok(())
            });
            sweep_exchanges(&lock, &store.key, after, &stop);
        }
        assert_eq!(cuts.get(), 1, "{cut}");
        assert!(!kept.join(ORIGINAL).exists(), "{cut}");
        assert_eq!(kept.join(DISPLACED).exists(), index < 2, "{cut}");
        assert_eq!(kept.join(kept_return::NAME).exists(), index < 4, "{cut}");
        assert_eq!(kept.exists(), index < 6, "{cut}");
        sweep_exchanges(&lock, &store.key, after, &stop);
        assert!(!kept.exists(), "{cut}");
        assert_eq!(snapshot(&rig.live()), live, "{cut}");
        assert!(doctor_kept_returns(&rig.state).is_empty());
    }
}

#[tokio::test]
async fn an_expired_kept_return_goes_though_a_person_looked_at_it_in_finder() {
    let (store, kept) = returned(Cipher::None).await;
    let rig = &store.rig;
    for folder in [
        kept.clone(),
        kept.join(ORIGINAL),
        kept.join(DISPLACED).join("heads"),
    ] {
        fs::write(folder.join(".DS_Store"), b"how the window looked").unwrap();
    }
    let lock = acquire(&rig.state).unwrap();
    let after = test_time(&rig.state, RETURNED + 31 * DAY);
    sweep_exchanges(&lock, &store.key, after, &CancellationToken::new());
    assert!(!kept.exists());
}

#[tokio::test]
async fn expired_kept_return_stops_between_displaced_chats() {
    for cipher in CIPHERS {
        let (store, kept) = returned(cipher).await;
        let lock = acquire(&store.rig.state).unwrap();
        let now = test_time(&store.rig.state, RETURNED + 31 * DAY);
        let stop = CancellationToken::new();
        let displaced = kept.join(DISPLACED);
        let heads = displaced.join("heads");
        let before = fs::read_dir(&heads).unwrap().count();
        assert!(before > 1);
        {
            let cancel = stop.clone();
            // The original has one chat. Stop after the first displaced chat is reclaimed.
            let original = kept.join(ORIGINAL);
            let _guard = observe(move |at, _| {
                if at == Boundary::Step("kept chat removed") && !original.exists() {
                    cancel.cancel();
                }
                Ok(())
            });
            sweep_exchanges(&lock, &store.key, now, &stop);
        }
        assert!(stop.is_cancelled());
        assert!(kept.join(kept_return::NAME).is_file());
        assert_eq!(fs::read_dir(heads).unwrap().count(), before - 1);
        sweep_exchanges(&lock, &store.key, now, &CancellationToken::new());
        assert!(!kept.exists());
    }
}

#[tokio::test]
async fn expired_kept_folders_without_a_matching_record_are_retained_and_reported() {
    for damage in ["unreadable", "foreign", "missing"] {
        let (store, kept) = returned(Cipher::None).await;
        let rig = &store.rig;
        let path = kept.join(kept_return::NAME);
        match damage {
            "unreadable" => fs::write(&path, b"unreadable").unwrap(),
            "foreign" => {
                let mut record = read_json(&path);
                record["data"]["exchange"] = json!("af".repeat(16));
                fs::write(&path, serde_json::to_vec(&record).unwrap()).unwrap();
            }
            "missing" => fs::remove_file(&path).unwrap(),
            _ => unreachable!(),
        }
        let lock = acquire(&rig.state).unwrap();
        let empty = kept_return::folder(&rig.state, std::num::NonZeroU128::MIN);
        fs::create_dir(&empty).unwrap();
        let before = snapshot(&kept);
        let now = test_time(&rig.state, RETURNED + 31 * DAY);
        sweep_exchanges(&lock, &store.key, now, &CancellationToken::new());
        assert_eq!(snapshot(&kept), before, "{damage}");
        assert!(!empty.exists());
        let found = doctor_kept_returns(&rig.state);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].path, kept);
        assert_eq!(found[0].kept_until_ms, None);
        assert_eq!(
            found[0].bytes,
            Some(before.values().map(|bytes| bytes.len() as u64).sum())
        );
    }
}

#[tokio::test]
async fn an_expired_kept_return_with_a_file_of_somebody_else_stays_whole() {
    let (store, kept) = returned(Cipher::None).await;
    let rig = &store.rig;
    let lock = acquire(&rig.state).unwrap();
    fs::write(kept.join("notes.txt"), b"mine").unwrap();
    let before = snapshot(&kept);
    let now = test_time(&rig.state, RETURNED + 31 * DAY);
    sweep_exchanges(&lock, &store.key, now, &CancellationToken::new());
    assert_eq!(snapshot(&kept), before);
}

/// The clock can be set back after an exchange. An age that can't be told isn't an old one.
#[tokio::test]
async fn a_kept_return_from_the_future_stays() {
    let (store, kept) = returned(Cipher::None).await;
    let rig = &store.rig;
    let lock = acquire(&rig.state).unwrap();
    let before = snapshot(&kept);
    let now = test_time(&rig.state, RETURNED - 1);
    sweep_exchanges(&lock, &store.key, now, &CancellationToken::new());
    assert_eq!(snapshot(&kept), before);
}

#[tokio::test]
async fn undo_after_send_checkpoint_expiry_reopens_no_forward_list_and_binds_the_short_file() {
    for cipher in CIPHERS {
        let store = EditedStore::new(cipher, true).await;
        let rig = &store.rig;
        let forward = pointer(rig);
        let path = rig.state.join(POINTER);
        let now = test_time(&rig.state, AT + 31 * DAY);
        let full = fs::read(&path).unwrap();
        let old_list = rig
            .state
            .join(format!("restore-sends/{:032x}.bin", forward.exchange()));
        {
            let lock = acquire(&rig.state).unwrap();
            let _cut = (cipher == Cipher::None).then(|| {
                observe(|at, _| {
                    if at == Boundary::Record("record synced", POINTER) {
                        Err(STOP)
                    } else {
                        Ok(())
                    }
                })
            });
            sweep_exchanges(&lock, &store.key, now, &CancellationToken::new());
        }
        assert_eq!(old_list.exists(), cipher == Cipher::None);
        let mut short = fs::read(&path).unwrap();
        short.push(b'\n');
        fs::write(&path, &short).unwrap();
        assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
        let staged = record(rig).unwrap();
        {
            let _cut = cut_at("return kept folder synced");
            let run = Attempt {
                keys: Some(&|| Ok(keys(&store.key))),
                ..Attempt::default()
            };
            assert_eq!(rig.start_return(&run, now).await, Err(STOP));
        }
        let exchanging = record(rig).unwrap();
        let ReturnPhase::Exchanging(ref pending) = exchanging.phase else {
            panic!("expected a committed Undo")
        };
        let expected = json!({
            "exchange": format!("{:032x}", forward.exchange()),
            "commitment": format!("{:x}", Sha256::digest(&short)),
            "expired": true,
        });
        assert_eq!(
            serde_json::to_value(&pending.seal).unwrap()["previous"],
            expected
        );

        // A full pointer with the same ID is not the committed predecessor of this Undo.
        fs::write(&path, &full).unwrap();
        assert_eq!(
            rig.start_return(&Attempt::default(), now).await,
            Err(DAMAGED)
        );
        fs::write(&path, &short).unwrap();
        rig.start_return(&Attempt::default(), now).await.unwrap();
        assert_completed(rig, &staged, now);
        assert_eq!(read_json(&path)["seal"]["previous"], expected);
        let published = fs::read(path).unwrap();
        let lock = acquire(&rig.state).unwrap();
        sweep_exchanges(
            &lock,
            &store.key,
            test_time(&rig.state, now + DAY),
            &CancellationToken::new(),
        );
        assert!(!old_list.exists());
        assert_eq!(fs::read(rig.state.join(POINTER)).unwrap(), published);
        assert!(
            crate::store_replacement::evidence::load_send_checkpoint(&lock)
                .unwrap()
                .is_some()
        );
    }
}
