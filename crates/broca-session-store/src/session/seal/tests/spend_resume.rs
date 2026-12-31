use super::*;
use crate::record::Event;
use crate::session::tests::spend_resume::{pause, resume};
use broca_protocol::PauseReason;
use broca_records::floor::SPEND_RESUME_FEATURE;

cipher_tests!(
    spending_resume_marked_pairs_survive_seals_and_a_later_run,
    spending_resume_cut_and_open_tail_reopen_for_append,
);

fn intervening() -> Record {
    Record::Event(Event {
        name: "cleanup".into(),
        run_id: Some("a".into()),
        body: None,
    })
}

fn question() -> Record {
    pause("a", PauseReason::SpendLimit)
}

struct Observation {
    rows: Vec<(u64, Record)>,
    sealed: (Vec<u8>, Vec<u8>),
    after_later_run: (Vec<u8>, Vec<u8>),
}

async fn observe(
    backend: MemoryBackend,
    cipher: Cipher,
    terminal: bool,
    non_adjacent: bool,
) -> Observation {
    let key = deployment(cipher);
    let mut session = Session::load(&backend, addr(), &triple(), &key)
        .await
        .unwrap();
    let pause = session.append(&[question()], true).await.unwrap();
    let restored = resume("a", pause, Some(terminal));
    let Record::RunEnd(mut ended) = end("a") else {
        unreachable!()
    };
    ended.reason = RunFinishReason::Interrupted;
    ended.interrupt_reason = Some("runner_crash".into());
    let ended = Record::RunEnd(ended);
    let mut batch = vec![restored.clone()];
    if non_adjacent {
        batch.push(intervening());
    }
    if terminal {
        batch.push(ended.clone());
    }
    assert_eq!(session.append(&batch, true).await.unwrap(), pause + 1);
    let last = pause + 2 + u64::from(non_adjacent);
    if !terminal {
        assert_eq!(
            session
                .append(std::slice::from_ref(&ended), true)
                .await
                .unwrap(),
            last
        );
    }
    let open = session.place().open_log().await.unwrap();
    let terminal_batch = open
        .batches
        .iter()
        .find(|b| open.records[b.end - 1].0 == last)
        .unwrap();
    assert_eq!(
        terminal_batch.len(),
        if terminal {
            2 + usize::from(non_adjacent)
        } else {
            1
        }
    );
    let mut expected = vec![(pause, question()), (pause + 1, restored)];
    if non_adjacent {
        expected.push((pause + 2, intervening()));
    }
    expected.push((last, ended));
    assert_eq!(
        session.records_between(pause, last).await.unwrap(),
        expected
    );

    session.seal(None, 1_000).await.unwrap();
    let open = session.place().open_log().await.unwrap();
    assert!(open
        .records
        .iter()
        .all(|(seq, _)| *seq < pause || *seq > last));
    drop(session);

    let sealed = backend.power_loss();
    let mut session = Session::load(&sealed, addr(), &triple(), &key)
        .await
        .unwrap();
    assert!(session.head().names(SPEND_RESUME_FEATURE));
    assert_eq!(
        session.records_between(pause, last).await.unwrap(),
        expected
    );
    let sealed_state = state(&session);
    session
        .append(
            &[start("later"), input("later", "later input"), end("later")],
            true,
        )
        .await
        .unwrap();
    session.seal(None, 2_000).await.unwrap();
    drop(session);

    let reopened = Session::view(sealed.power_loss(), addr(), &triple(), &key)
        .await
        .unwrap();
    assert!(reopened.head().names(SPEND_RESUME_FEATURE));
    let after_later = reopened.records_between(pause, last).await.unwrap();
    assert_eq!(after_later, expected);
    Observation {
        rows: after_later,
        sealed: sealed_state,
        after_later_run: state(&reopened),
    }
}

fn spending_resume_marked_pairs_survive_seals_and_a_later_run(cipher: Cipher) {
    block_on(async {
        for non_adjacent in [false, true] {
            let backend = MemoryBackend::default();
            let mut session =
                Session::create(&backend, addr(), triple(), &deployment(cipher), false)
                    .await
                    .unwrap();
            session.append(&[start("a")], true).await.unwrap();
            drop(session);
            let mut closing = observe(backend.power_loss(), cipher, true, non_adjacent).await;
            let mut live = observe(backend.power_loss(), cipher, false, non_adjacent).await;
            assert_ne!(closing.rows, live.rows);
            assert_eq!(closing.sealed, live.sealed);
            assert_eq!(closing.after_later_run, live.after_later_run);
            for (hist, expected) in [(&mut closing.rows, true), (&mut live.rows, false)] {
                let Record::Resumed(resumed) = &mut hist[1].1 else {
                    panic!("missing resume")
                };
                assert_eq!(resumed.terminal_batch.take(), Some(expected));
            }
            assert_eq!(closing.rows, live.rows);
        }
    });
}

fn spending_resume_cut_and_open_tail_reopen_for_append(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let key = deployment(cipher);
        let mut session = Session::create(&backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        session
            .append(
                &[
                    start("first"),
                    input("first", "sealed"),
                    end("first"),
                    start("a"),
                ],
                true,
            )
            .await
            .unwrap();
        let cut = session
            .append(&[input("a", "retained")], true)
            .await
            .unwrap();
        let pause = session.append(&[question()], true).await.unwrap();
        let marked = resume("a", pause, Some(false));
        let seq = session
            .append(std::slice::from_ref(&marked), true)
            .await
            .unwrap();
        assert!(seq > cut);
        session.seal(Some(cut), 1_000).await.unwrap();
        let open = session.place().open_log().await.unwrap();
        assert!(open
            .records
            .iter()
            .any(|(seq, record)| *seq == cut && matches!(record, Record::Input(_))));
        // A cut keeps a transcript tail but moves all its ledger rows into the segment.
        assert!(!open
            .records
            .iter()
            .any(|(_, record)| matches!(record, Record::Resumed(_))));
        drop(session);

        let cut_image = backend.power_loss();
        let mut session = Session::load(&cut_image, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(session.ledger_record(seq).await.unwrap(), Some(marked));
        let pause = session.append(&[question()], true).await.unwrap();
        let tail = resume("a", pause, Some(true));
        let seq = session
            .append(&[tail.clone(), end("a")], true)
            .await
            .unwrap();
        let open = session.place().open_log().await.unwrap();
        assert!(open.records.contains(&(seq, tail.clone())));
        drop(session);

        let reopened = cut_image.power_loss();
        let mut session = Session::load(&reopened, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(session.head().names(SPEND_RESUME_FEATURE));
        assert_eq!(session.ledger_record(seq).await.unwrap(), Some(tail));
        session
            .append(
                &[start("next"), input("next", "next input"), end("next")],
                true,
            )
            .await
            .unwrap();
    });
}
