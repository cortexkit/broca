//! What a part costs to read. The counts hold for a chat of any length: they are the same at 100
//! and at 5,000 sealed messages.

use futures::executor::block_on;

use super::*;

cipher_tests!(opening_and_paging_cost_the_same_at_any_length);

fn opening_and_paging_cost_the_same_at_any_length(cipher: Cipher) {
    let mut costs = Vec::new();
    for sealed in [25, 1_250] {
        let backend = MemoryBackend::default();
        block_on(async {
            let mut session = create(&backend, cipher).await;
            session.append(&[setup()], true).await.unwrap();
            // A seal every 100 messages, as a chat grows.
            rounds(&mut session, 0..1, "").await;
            for n in 1..=sealed {
                round(&mut session, n, "").await;
                if n % 25 == 0 {
                    seal_before(&mut session, n).await;
                }
            }
            let part = session.sealed_part().await.unwrap().unwrap();
            assert_eq!(part.through.ordinal, sealed * ROUND);
            let watched = Watched::new(&backend);
            let opened = open(&watched, cipher, &part).await.unwrap();
            let opening = watched.take_reads();

            // The part's last page: the segment and the directory page are known by now.
            let page = opened
                .entries(u64::MAX, PageDirection::Backward, 10)
                .await
                .unwrap();
            assert_eq!(page.len(), 10);
            let last_page = watched.take_reads();
            // A page in the part's first segment, and the page after it.
            let page = opened.entries(30, PageDirection::Forward, 10).await;
            assert_eq!(page.unwrap().len(), 10);
            let first_page = watched.take_reads();
            let page = opened.entries(40, PageDirection::Forward, 10).await;
            assert_eq!(page.unwrap().len(), 10);
            let next_page = watched.take_reads();
            opened.entry_by_mid("m41").await.unwrap().unwrap();
            let by_mid = watched.take_reads();
            watched.only_read();
            costs.push([opening, last_page, first_page, next_page, by_mid]);
        });
    }
    // Heads, and objects. Opening reads the head; the transcript's and the ledger's directory
    // page; the newest segment of each (its size, header, footer and index); and one block.
    let opening = (1, 11);
    // Each page reads the one or two blocks holding its messages, and what leads to a segment
    // the first time a page is in it: here the long chat's first one.
    let [short, long] = [
        [opening, (0, 2), (0, 1), (0, 1), (0, 1)],
        [opening, (0, 1), (0, 5), (0, 1), (0, 1)],
    ];
    assert_eq!(costs, [short, long], "at 100 and at 5,000 messages");
}

/// How long pages of a part on disk take, for a look at a change of this path:
/// `cargo test --release -p broca-session-store --lib costs::how -- --ignored --nocapture`.
#[test]
#[ignore = "it measures and checks nothing"]
fn how_long_pages_of_a_part_take() {
    let root = std::env::temp_dir().join(format!("broca-part-reads-{}", std::process::id()));
    let backend = crate::backend::LocalBackend::new(&root);
    let line = "    let value = read(path).map_err(|error| refused(error))?;\n";
    let cipher = Cipher::XChaCha20Poly1305;
    const ROUNDS: u64 = 1_500;
    const BATCH: u64 = 25;
    block_on(async {
        let mut session = create(&backend, cipher).await;
        session.append(&[setup()], false).await.unwrap();
        for batch in 0..ROUNDS / BATCH {
            rounds(
                &mut session,
                batch * BATCH..(batch + 1) * BATCH,
                &line.repeat(70),
            )
            .await;
            if batch > 0 {
                seal_before(&mut session, batch * BATCH).await;
            }
        }
        let named = session.sealed_part().await.unwrap().unwrap();
        let median = |mut took: Vec<std::time::Duration>| {
            took.sort();
            (took[took.len() / 2], took[0])
        };
        macro_rules! time {
            ($name:expr, $read:expr) => {{
                let mut took = Vec::new();
                for _ in 0..40 {
                    let started = std::time::Instant::now();
                    std::hint::black_box($read);
                    took.push(started.elapsed());
                }
                let (median, best) = median(took);
                println!("{}: median {median:?}, best {best:?}", $name);
            }};
        }
        time!(
            "messages: open the part",
            SealedPart::open(&backend, &deployment(cipher), &named)
                .await
                .unwrap()
        );
        let part = SealedPart::open(&backend, &deployment(cipher), &named)
            .await
            .unwrap();
        for count in [1, 100, 400] {
            time!(
                format!("messages: {count} of the part"),
                part.entries(2_001, PageDirection::Forward, count)
                    .await
                    .unwrap()
            );
            time!(
                format!("messages: facts of {count}"),
                part.facts_back(2_001, count).await.unwrap()
            );
        }
        let (at, window) = (session.position(), session.conversation.window_start()..);
        let window = window
            .take_while(|ordinal| session.conversation.window_message(*ordinal).is_some())
            .count();
        time!(
            format!(
                "messages: load the open window of {window}, {} KB",
                at.len >> 10
            ),
            Session::view_at(&backend, addr(), &triple(), &deployment(cipher), &at)
                .await
                .unwrap()
        );
        time!(
            format!("messages: copy the open window of {window}"),
            session.copy_for_reading(&backend).unwrap()
        );
    });
    let _ = std::fs::remove_dir_all(root);
}
