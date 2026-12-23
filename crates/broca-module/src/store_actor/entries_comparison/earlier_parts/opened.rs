//! The parts that stay open.

use broca_session_store::backend::LocalBackend;
use broca_session_store::head::EarlierPart;
use broca_session_store::session::{PartError, SealedPart};

use super::*;
use crate::chat_parts::opened::{OpenPart, Opened, KEPT_OPEN, MAX_OPEN};

/// `count` archives of one message each, under `root`.
async fn archives(root: &std::path::Path, count: usize) -> Vec<EarlierPart> {
    let mut parts = Vec::new();
    for n in 0..count {
        let imports = chat::plain(1, 0, 1, 1);
        let name = format!("part-{n}");
        let key = chat::deployment();
        parts.push(chat::archive_locked(root, &name, (1, 0), imports, &key).await);
    }
    parts
}

/// Opens `named` under `root`, and lets others run first.
async fn open(root: &std::path::Path, named: &EarlierPart) -> Result<OpenPart, PartError> {
    tokio::task::yield_now().await;
    let part = SealedPart::open(LocalBackend::new(root), &chat::deployment(), &named.part).await?;
    Ok(OpenPart::new(part, None))
}

/// Two hundred questions at once open a part once, eight parts stay open, the ninth closes the
/// one that was asked for longest ago, and all close when nobody asks for five minutes.
#[tokio::test]
async fn a_few_parts_stay_open_for_a_while() {
    assert_eq!((MAX_OPEN, KEPT_OPEN.as_secs()), (8, 5 * 60));
    let root = broca_test_support::scratch_root().join(format!("opened-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let parts = archives(&root, MAX_OPEN + 1).await;
    let opened = Arc::new(Opened::default());
    let questions = (0..200).map(|_| opened.get(&parts[0], open(&root, &parts[0])));
    let answers = futures::future::join_all(questions).await;
    assert!(answers.iter().all(Result::is_ok));
    assert_eq!(opened.opens(), 1, "for two hundred questions");

    for part in &parts[1..MAX_OPEN] {
        opened.get(part, open(&root, part)).await.unwrap();
    }
    assert_eq!(opened.opens(), MAX_OPEN);
    assert_eq!(opened.open_now(), parts[..MAX_OPEN]);
    // The first is asked for again, so the second is the oldest.
    opened.get(&parts[0], open(&root, &parts[0])).await.unwrap();
    assert_eq!(opened.opens(), MAX_OPEN, "it was open");
    let last = &parts[MAX_OPEN];
    opened.get(last, open(&root, last)).await.unwrap();
    let open_now = opened.open_now();
    assert_eq!(open_now.len(), MAX_OPEN);
    assert!(open_now.contains(&parts[0]) && open_now.contains(last));
    assert!(!open_now.contains(&parts[1]));

    // A part that didn't open isn't kept, and the next question tries again.
    let failed = opened.get(&parts[1], async { Err(PartError::Io) }).await;
    assert_eq!(failed.err(), Some(PartError::Io));
    assert!(!opened.open_now().contains(&parts[1]));
    opened.get(&parts[1], open(&root, &parts[1])).await.unwrap();

    tokio::time::pause();
    let turns = || async {
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
    };
    turns().await;
    tokio::time::advance(KEPT_OPEN - Duration::from_secs(60)).await;
    opened.get(last, open(&root, last)).await.unwrap();
    tokio::time::advance(Duration::from_secs(61)).await;
    turns().await;
    assert_eq!(
        opened.open_now(),
        parts[MAX_OPEN..],
        "the others were unused"
    );
    tokio::time::advance(KEPT_OPEN).await;
    turns().await;
    assert_eq!(opened.open_now(), []);
    let _ = std::fs::remove_dir_all(&root);
}

/// Reads of one part through the chat open it once, and a run opens none.
#[test]
fn a_chat_opens_a_part_once() {
    on_a_large_stack("a_chat_opens_a_part_once", || async {
        let chat = chat(vec![text_step("b4", "Fourth.")]).await;
        let store = chat.store();
        let opens = || store.chat_parts.opened.opens();
        let before = opens();
        super::super::tag_map_tests::later_run(&chat.side, "s3", "go on").await;
        assert_eq!(opens(), before, "a run asks for no part");
        let page = |n: u64| {
            let from = chat.parts[1].part.first + n % 3;
            let key = chat.side.key.clone();
            let mut request = SessionReadRequest::new(key, Some(from), Some(1));
            request.include_sealed = true;
            chat.side.registry.read(request)
        };
        let pages = futures::future::join_all((0..200).map(page)).await;
        assert!(pages.iter().all(Result::is_ok));
        assert_eq!(opens(), before + 1);
    });
}
