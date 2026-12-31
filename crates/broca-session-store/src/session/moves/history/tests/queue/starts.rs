use super::{
    reverts::{exchange, revert},
    *,
};
use crate::session::Recovery;

cipher_tests!(
    incoming_queue_proves_a_complete_run_start,
    incoming_queue_checks_recovery_cut_boundaries
);

fn queued_start(id: Option<&str>, send_id: Option<&str>) -> Record {
    let mut start = start("placed", Vec::new());
    start.submission_id = id.map(str::to_owned);
    start.send_id = send_id.map(str::to_owned);
    Record::RunStart(Box::new(start))
}

fn two_inputs() -> Vec<Record> {
    let first = input("placed", "first transformed input");
    let second = input("placed", "second transformed input");
    let first_facts = entry(facts(&first, 1, "m0"));
    let second_facts = entry(facts(&second, 2, "m1"));
    vec![first, first_facts, second, second_facts]
}

fn incoming_queue_proves_a_complete_run_start(cipher: Cipher) {
    block_on(async {
        let fixture = Fixture::new(cipher);
        let seed = fixture.empty().await;
        let pending = fixture.extend(&seed, &[queued()]).await;
        let restored = fixture.extend(&pending, &[retract(false, None)]).await;
        for (label, start, placed, terminal, expected) in [
            (
                "placed",
                queued_start(Some("submission"), Some("send")),
                true,
                None,
                Preserved,
            ),
            (
                "legacy start without send ID",
                queued_start(Some("submission"), None),
                true,
                None,
                Preserved,
            ),
            (
                "wrong submission",
                queued_start(Some("other"), Some("send")),
                true,
                None,
                Different,
            ),
            (
                "wrong send ID",
                queued_start(Some("submission"), Some("other")),
                true,
                None,
                Different,
            ),
            (
                "start without input",
                queued_start(Some("submission"), Some("send")),
                false,
                None,
                Different,
            ),
            (
                "end and start",
                queued_start(Some("submission"), Some("send")),
                true,
                Some(retract(false, None)),
                Different,
            ),
            (
                "two starts",
                queued_start(Some("submission"), Some("send")),
                true,
                Some(queued_start(Some("submission"), Some("send"))),
                Different,
            ),
        ] {
            let mut records = vec![start];
            if placed {
                records.extend(two_inputs());
            }
            records.push(ended("placed"));
            if let Some(record) = terminal {
                if matches!(record, Record::RunStart(_)) {
                    records.extend([record, ended("placed")]);
                } else {
                    records.push(record);
                }
            }
            let arriving = fixture.extend(&pending, &records).await;
            fixture.check(label, &arriving, &restored, expected).await;
        }

        for (target, expected) in [("m2", Preserved), ("m1", Different)] {
            let root = Root::new();
            let store = fixture.install(&pending, &root).await;
            let mut session = fixture.open(&store).await;
            let mut records = vec![queued_start(Some("submission"), Some("send"))];
            records.extend(two_inputs());
            records.push(ended("placed"));
            session.append(&records, true).await.unwrap();
            session
                .append(&exchange("later", "later input", 3, "m2"), true)
                .await
                .unwrap();
            revert(&mut session, target, "redo").await;
            session.close().await.unwrap();
            let arriving = fixture.export(&store).await;
            let view = arriving
                .checked_history(&fixture.addr, &fixture.deployment)
                .await
                .unwrap();
            let mut kept = 0;
            visit_once(&view, |_, record| {
                if matches!(record, Record::Input(input) if input.run_id == "placed") {
                    kept += 1;
                }
            })
            .await
            .unwrap();
            assert_eq!(kept, if expected == Preserved { 2 } else { 1 });
            fixture.check(target, &arriving, &restored, expected).await;
        }
    });
}

fn incoming_queue_checks_recovery_cut_boundaries(cipher: Cipher) {
    block_on(async {
        let fixture = Fixture::new(cipher);
        let seed = fixture.empty().await;
        let pending = fixture.extend(&seed, &[queued()]).await;
        let restored = fixture.extend(&pending, &[retract(false, None)]).await;
        for (label, later, checkpoint, expected) in [
            ("cut in the placed run", false, false, Different),
            ("cut after the next start", true, false, Preserved),
            ("recovery without a transcript cut", true, true, Preserved),
        ] {
            let root = Root::new();
            let store = fixture.install(&pending, &root).await;
            let mut session = fixture.open(&store).await;
            let placed = session
                .append(
                    &[
                        queued_start(Some("submission"), Some("send")),
                        input("placed", "first input kept"),
                    ],
                    true,
                )
                .await
                .unwrap();
            let next = if later {
                session
                    .append(
                        &[input("placed", "second input kept"), ended("placed")],
                        true,
                    )
                    .await
                    .unwrap();
                if checkpoint {
                    session.seal(None, 100).await.unwrap();
                }
                Some(
                    session
                        .append(&[started("next"), input("next", "later input kept")], true)
                        .await
                        .unwrap(),
                )
            } else {
                None
            };
            let (log, start) = session.open_log();
            let run = if later { "next" } else { "placed" };
            session
                .append(&[input(run, "part of the damaged log")], false)
                .await
                .unwrap();
            drop(session);

            let path = root
                .0
                .join("logs")
                .join(&fixture.addr.0)
                .join(crate::codec::hex(&log.0));
            let mut bytes = std::fs::read(&path).unwrap();
            bytes[if checkpoint { 60 } else { start as usize + 60 }] ^= 0x40;
            std::fs::write(path, bytes).unwrap();
            let repaired = Session::recover(
                &store,
                fixture.addr.clone(),
                &fixture.triple,
                &fixture.deployment,
                1_000,
            )
            .await
            .unwrap();
            assert!(matches!(repaired, Recovery::Recovered(_)));
            let arriving = fixture.export(&store).await;
            let view = arriving
                .checked_history(&fixture.addr, &fixture.deployment)
                .await
                .unwrap();
            let mut cuts = Vec::new();
            let mut first_kept = false;
            visit_once(&view, |seq, record| match record {
                Record::RecoveryCut(cut) => cuts.push(cut.transcript_from),
                Record::Input(input) if seq == placed + 1 && input.run_id == "placed" => {
                    first_kept = true
                }
                Record::TranscriptReverted(_) => {
                    panic!("the recovery fixture must not have a revert")
                }
                _ => {}
            })
            .await
            .unwrap();
            assert!(first_kept);
            assert_eq!(cuts.len(), 1);
            if checkpoint {
                assert!(cuts[0].is_none());
            } else {
                assert!(cuts[0].is_some_and(|from| from > next.unwrap_or(placed)));
            }
            fixture.check(label, &arriving, &restored, expected).await;
        }
    });
}
