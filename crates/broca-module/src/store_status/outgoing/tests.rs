use super::*;
use crate::store_media::tests::{end, start, steer};
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::{DeliveryOrdered, QueuedSend, Retraction};
use broca_session_store::session::Session;
use serde_json::json;

mod checkpoint;
mod collection;

pub(super) fn chat() -> SessionTriple {
    SessionTriple {
        project_root: "/project".into(),
        harness: "broca".into(),
        session: "outgoing".into(),
    }
}

pub(super) fn sender(module: &str) -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: module.into(),
    }
}

fn sent(run: &str, id: &str, who: &str) -> Record {
    sent_by(run, id, &sender(who))
}

fn sent_by(run: &str, id: &str, who: &BindPrincipal) -> Record {
    let Record::RunStart(mut start) = start(run, vec![]) else {
        unreachable!()
    };
    start.send_id = Some(id.into());
    start.principal = Some(json!(sender("owner")));
    start.run_choices = Some(json!({"record": {"sent_by": who}}));
    Record::RunStart(start)
}

pub(crate) async fn verified_batch(triple: &SessionTriple, sends: &[(&str, &str)]) -> Fingerprints {
    let store = MemoryBackend::default();
    let addr = SessionAddr("0123456789abcdef".into());
    let key = DeploymentKey::unloaded(None);
    let mut session = Session::create(&store, addr.clone(), triple.clone(), &key, false)
        .await
        .unwrap();
    for (i, (id, module)) in sends.iter().enumerate() {
        let run = format!("run-{i}");
        session
            .append(&[sent(&run, id, module), end(&run)], true)
            .await
            .unwrap();
    }
    session.close().await.unwrap();
    let view = Session::view(&store, addr, triple, &key).await.unwrap();
    Fingerprints::collect(&view).await.unwrap()
}

#[cfg(feature = "test-clock")]
pub(crate) async fn verified_named_batch(
    triple: &SessionTriple,
    opening_name: &OpeningAgentId,
    sends: &[(&str, BindPrincipal)],
) -> Fingerprints {
    let store = MemoryBackend::default();
    let addr = SessionAddr("0123456789abcdef".into());
    let key = DeploymentKey::unloaded(None);
    let mut session = Session::create_with_opening_agent_id(
        &store,
        addr.clone(),
        triple.clone(),
        &key,
        false,
        Some(opening_name.clone()),
    )
    .await
    .unwrap();
    for (i, (id, sender)) in sends.iter().enumerate() {
        let run = format!("run-{i}");
        session
            .append(&[sent_by(&run, id, sender), end(&run)], true)
            .await
            .unwrap();
    }
    session.seal(None, 42).await.unwrap();
    session.close().await.unwrap();
    let view = Session::view(&store, addr, triple, &key).await.unwrap();
    Fingerprints::collect(&view).await.unwrap()
}

fn queued(id: &str) -> Record {
    Record::QueuedSend(QueuedSend {
        wait_for_account: None,
        replaces_send_id: None,
        refuse_spend_limit: None,
        named_speaker: None,
        kept_notice: None,
        media: vec![],
        submission_id: "sub-later".into(),
        send_id: Some(id.into()),
        input: vec![],
        setup: vec![],
        written_at_ms: None,
        ts_ms: None,
        request: None,
        receipt: Some(json!({"principal":sender("owner")}).into()),
        delivery: None,
        message_marks: None,
    })
}

#[tokio::test]
async fn outgoing_receipts_come_from_both_logs_in_both_storage_modes() {
    for key in [
        DeploymentKey::unloaded(None),
        DeploymentKey::new(1, &[7; 32]),
    ] {
        let store = MemoryBackend::default();
        let addr = SessionAddr("0123456789abcdef".into());
        let mut session = Session::create(&store, addr.clone(), chat(), &key, false)
            .await
            .unwrap();
        session
            .append(
                &[sent("first", "same-id", "prefrontal-core"), end("first")],
                true,
            )
            .await
            .unwrap();
        session.seal(None, 42).await.unwrap();
        assert!(session.head().ledger_dir.is_some());
        session
            .append(&[sent("second", "same-id", "another"), end("second")], true)
            .await
            .unwrap();
        session.close().await.unwrap();
        let saved = Session::stored_position(&store, &addr, &key)
            .await
            .unwrap()
            .unwrap();
        let view = Session::view(&store, addr.clone(), &chat(), &key)
            .await
            .unwrap();
        let batch = Fingerprints::collect(&view).await.unwrap();
        assert_eq!(batch.entries().len(), 2);
        let snapshot = Snapshot::new([batch]);
        let batch = snapshot.select(&chat()).unwrap();
        assert!(batch.name == Name::SessionRef(SessionReference::of(&chat())));
        for module in ["prefrontal", "prefrontal-core", "another"] {
            assert!(batch.contains(&sender(module), "same-id").unwrap());
        }
        assert!(!batch.contains(&sender("owner"), "same-id").unwrap());
        assert!(!batch.contains(&sender("another"), "fresh").unwrap());
        let other = SessionTriple {
            session: "another-chat".into(),
            ..chat()
        };
        assert!(snapshot.select(&other).is_none());
        assert_eq!(
            Session::stored_position(&store, &addr, &key).await.unwrap(),
            Some(saved)
        );
        let log = saved.log;
        let mut bytes = store.read_log(&addr, &log, 0..saved.len).await.unwrap();
        bytes.push(1);
        store.set_log(&addr, &log, bytes);
        assert!(
            Fingerprints::collect(&view).await.is_err(),
            "a torn suffix must not return a partial batch"
        );
    }
}

#[test]
fn outgoing_receipts_use_the_original_sender_even_after_delivery() {
    let mut batch = Collector::new(&chat(), None);
    let order = Record::DeliveryOrdered(DeliveryOrdered {
        submission_id: "sub-later".into(),
        order: json!({"modes":["idle_start"]}),
        sent_by: Some(json!(sender("notices"))),
    });
    let Record::RunStart(mut run) = sent("later", "queued", "owner") else {
        unreachable!()
    };
    run.submission_id = Some("sub-later".into());
    let Record::Steer(mut joined) = steer(vec![]) else {
        unreachable!()
    };
    joined.receipt = Some(json!({"sent_by":sender("owner"),"send_id":"joined"}).into());
    let Record::RunStart(mut seed) = sent("seed", "seed", "owner") else {
        unreachable!()
    };
    seed.seeded = Some(true);
    for record in [
        Record::RunStart(seed),
        order,
        queued("queued"),
        Record::RunStart(run),
        Record::Steer(joined),
        queued("withdrawn"),
        Record::Retraction(Retraction {
            submission_id: "sub-later".into(),
            failure: None,
            ended: None,
        }),
        queued("another"),
    ] {
        batch.note(&record).unwrap();
    }
    let saved = batch.finish().unwrap();
    assert_eq!(saved.entries().len(), 4);
    assert!(saved.contains(&sender("notices"), "queued").unwrap());
    for id in ["joined", "withdrawn", "another"] {
        assert!(saved.contains(&sender("owner"), id).unwrap());
    }
    for id in ["queued", "seed"] {
        assert!(!saved.contains(&sender("owner"), id).unwrap());
    }
}

#[test]
fn outgoing_receipts_reject_missing_and_unknown_senders() {
    for principal in [None, Some(json!({"kind":"future"}))] {
        let Record::RunStart(mut run) = start("r1", vec![]) else {
            unreachable!()
        };
        run.send_id = Some("id".into());
        run.principal = principal;
        assert!(Collector::new(&chat(), None)
            .note(&Record::RunStart(run))
            .is_err());
    }
}

#[tokio::test]
async fn outgoing_snapshot_unions_batches_by_reference_across_folders() {
    let subject = chat();
    let old = verified_batch(
        &subject,
        &[("old", "prefrontal-core"), ("same", "prefrontal-core")],
    )
    .await;
    let moved = SessionTriple {
        project_root: "/elsewhere".into(),
        ..subject.clone()
    };
    let new = verified_batch(&moved, &[("new", "prefrontal"), ("same", "prefrontal")]).await;
    let other = SessionTriple {
        session: "other".into(),
        ..subject.clone()
    };
    let independent = verified_batch(&other, &[("same", "another")]).await;
    let empty = verified_batch(&subject, &[]).await;
    let snapshot = Snapshot::new([old, independent, new, empty]);
    assert_eq!(snapshot.counts(), (0, 0));

    let batch = snapshot.select(&subject).unwrap();
    assert_eq!(snapshot.counts(), (1, 0));
    assert_eq!(batch.entries().len(), 3);
    assert!(batch.entries().windows(2).all(|pair| pair[0] < pair[1]));
    for id in ["old", "new", "same"] {
        assert!(batch.contains(&sender("prefrontal"), id).unwrap());
    }
    assert!(!batch.contains(&sender("another"), "same").unwrap());
    assert_eq!(snapshot.counts(), (1, 4));

    let shared = snapshot.select(&moved).unwrap();
    assert!(std::sync::Arc::ptr_eq(&batch, &shared));
    assert!(shared.name == Name::SessionRef(SessionReference::of(&moved)));
    assert!(shared.name == Name::SessionRef(SessionReference::of(&subject)));
    assert!(shared.name != Name::SessionRef(SessionReference::of(&other)));
    let independent = snapshot.select(&other).unwrap();
    assert!(independent.contains(&sender("another"), "same").unwrap());
    assert!(!independent.contains(&sender("prefrontal"), "same").unwrap());
    assert_eq!(snapshot.counts(), (3, 6));

    for unrelated in [
        SessionTriple {
            harness: "other".into(),
            ..subject.clone()
        },
        SessionTriple {
            session: "missing".into(),
            ..subject
        },
    ] {
        assert!(snapshot.select(&unrelated).is_none());
    }
    assert_eq!(snapshot.counts(), (5, 6));
}

#[tokio::test]
async fn outgoing_snapshot_ignores_verified_empty_batches() {
    let triple = chat();
    let empty = verified_batch(&triple, &[]).await;
    assert!(empty.entries().is_empty());
    for snapshot in [Snapshot::new([]), Snapshot::new([empty])] {
        assert!(snapshot.select(&triple).is_none());
        assert_eq!(snapshot.counts(), (0, 0));
    }
}

#[test]
fn outgoing_digest_domains_pin_equal_name_payloads() {
    let payload = "same-é\0name";
    let reference = SessionReference(payload.into());
    let agent = OpeningAgentId::new(payload).unwrap();
    let sender = sender("prefrontal");
    // Independent SHA-256 vectors for 12 name bytes, 24 bytes of `reserved:prefrontal-core`, and
    // 9 send ID bytes, each prefixed by a little-endian u64 length after the terminated domain tag.
    for (name, expected) in [
        (
            NameRef::SessionRef(&reference),
            "ac2bd7216fab511b391088e1ec4903b85e2199b9da24cf944ed503202a979c81",
        ),
        (
            NameRef::AgentId(&agent),
            "27e86baadf45ca07d06606a35d54deb429baf0d8ad6135c5e0cea2c38859e7f0",
        ),
    ] {
        let digest = fingerprint(name, &sender, "send-\n猫").unwrap();
        assert_eq!(broca_session_store::codec::hex(&digest), expected);
    }
}
