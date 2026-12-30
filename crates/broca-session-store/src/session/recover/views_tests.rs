use super::*;
use crate::record::{SendEnded, View, ViewApplied};
use crate::session::seal::views_carried;

cipher_tests!(
    a_repair_keeps_the_views_a_session_names,
    a_repair_names_no_view_its_log_may_not_rebuild,
);

fn view(version: u64) -> Record {
    Record::View(View {
        version,
        checksum: format!("sum {version}"),
        edits: serde_json::json!([]).into(),
        built_through: None,
        new_signed: None,
        applied_by: Some("compactor".into()),
    })
}

fn applied(step_id: u64, version: u64) -> Record {
    Record::ViewApplied(ViewApplied {
        step_id,
        version,
        checksum: format!("sum {version}"),
        head_kept: None,
    })
}

/// A ledger record that changes nothing.
fn unrelated() -> Record {
    Record::SendEnded(SendEnded {
        submission_id: "never queued".into(),
        reason: None,
    })
}

/// A session of one finished run under view 1, with `newer` a view 2 that no step used yet.
async fn compacted(
    backend: &MemoryBackend,
    newer: bool,
    cipher: Cipher,
) -> Session<&MemoryBackend> {
    let mut session = Session::create(backend, addr(), triple(), &deployment(cipher), false)
        .await
        .unwrap();
    let run = [
        start("a"),
        input("a", "ask a"),
        view(1),
        applied(1, 1),
        assistant("a", 1, vec![text("answer a")]),
        end("a"),
    ];
    session.append(&run, true).await.unwrap();
    if newer {
        session.append(&[view(2)], true).await.unwrap();
    }
    session
}

/// The view records of the open log, by name and version.
fn stored(session: &Session<&MemoryBackend>) -> Vec<(&'static str, u64)> {
    block_on(session.open_log_records())
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::View(view) => Some(("view", view.version)),
            Record::ViewApplied(applied) => {
                assert_eq!(applied.head_kept, Some(true), "a copy rebuilds no prefix");
                Some(("applied", applied.version))
            }
            _ => None,
        })
        .collect()
}

/// Every compaction view a session names is in the log a repair writes, whether the damage lost
/// nothing or a later record, and also when that log is damaged again.
fn a_repair_keeps_the_views_a_session_names(cipher: Cipher) {
    for newer in [false, true] {
        for lost in [false, true] {
            let backend = MemoryBackend::default();
            let (named, tail) = block_on(async {
                let mut session = compacted(&backend, newer, cipher).await;
                let operations = &session.operations;
                let named = (
                    operations.view_accepted.clone(),
                    operations.view_applied.clone(),
                );
                let tail = session.open_log().1;
                if lost {
                    session.append(&[unrelated()], false).await.unwrap();
                }
                (named, tail)
            });
            damage(&backend, if lost { tail + 60 } else { 60 }, cipher);
            for again in [false, true] {
                let context = format!("newer {newer}, lost {lost}, again {again}");
                if again {
                    damage(&backend, 60, cipher);
                }
                let Recovery::Recovered(recovered) = recover(&backend, 1_000, cipher).unwrap()
                else {
                    panic!("{context}: nothing recovered");
                };
                assert_eq!(recovered.loss_aware, lost && !again, "{context}");
                let session = load(&backend, cipher).unwrap();
                let operations = &session.operations;
                assert_eq!(
                    (&operations.view_accepted, &operations.view_applied),
                    (&named.0, &named.1),
                    "{context}"
                );
                let mut expected = vec![("view", 1), ("applied", 1)];
                expected.extend(newer.then_some(("view", 2)));
                assert_eq!(stored(&session), expected, "{context}");
            }
        }
    }
}

/// A view after a record that may be missing can be a change against a view that is gone. The
/// session then goes on with the last view its log surely rebuilds.
fn a_repair_names_no_view_its_log_may_not_rebuild(cipher: Cipher) {
    let backend = MemoryBackend::default();
    let gap = block_on(async {
        let mut session = compacted(&backend, false, cipher).await;
        let gap = session.open_log().1;
        session.append(&[view(2)], false).await.unwrap();
        for later in [view(3), applied(2, 3)] {
            session.append(&[later], false).await.unwrap();
        }
        gap
    });
    damage(&backend, gap + 60, cipher);
    recover(&backend, 1_000, cipher).unwrap();
    let session = load(&backend, cipher).unwrap();
    assert_eq!(stored(&session), [("view", 1), ("applied", 1)]);
    let accepted = session.operations.view_accepted.as_ref().unwrap();
    assert_eq!(accepted.version, 1);
    let used = session.operations.view_applied.as_ref().unwrap();
    assert_eq!(used.view.version, 1);
    let records: Vec<Record> = block_on(session.open_log_records())
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        .collect();
    views_carried(&session.operations, &records).unwrap();
}
