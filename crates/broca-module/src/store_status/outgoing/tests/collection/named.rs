use super::*;
use crate::session_cmd::SendKey;
use broca_session_store::head::Residence;
use broca_session_store::session::{Recovery, SessionError};

async fn named_batch(
    subject: &SessionTriple,
    agent: &OpeningAgentId,
    ids: &[&str],
) -> Fingerprints {
    let backend = MemoryBackend::default();
    let key = DeploymentKey::unloaded(None);
    let mut session = Session::create_with_opening_agent_id(
        &backend,
        addr(),
        subject.clone(),
        &key,
        false,
        Some(agent.clone()),
    )
    .await
    .unwrap();
    for (i, id) in ids.iter().enumerate() {
        let run = format!("run-{i}");
        session
            .append(&[sent(&run, id, "sender"), end(&run)], true)
            .await
            .unwrap();
    }
    session.seal(None, 42).await.unwrap();
    session.close().await.unwrap();
    let view = Session::view(&backend, addr(), subject, &key)
        .await
        .unwrap();
    let batch = Fingerprints::collect(&view).await.unwrap();
    assert_eq!(batch.entries().len(), ids.len() * 2);
    batch
}

#[tokio::test]
async fn outgoing_collection_groups_names_without_crossing_domains() {
    let subject = chat();
    let reference = SessionReference::of(&subject);
    let incoming = OpeningAgentId::new(&reference.0).unwrap();
    let stored = OpeningAgentId::new("agent_0123abcd").unwrap();
    let other = |session: &str| SessionTriple {
        session: session.into(),
        ..subject.clone()
    };
    let snapshot = Snapshot::new([
        verified_batch(&subject, &[("reference-only", "sender")]).await,
        named_batch(&other("first"), &incoming, &["incoming-only"]).await,
        named_batch(&other("second"), &incoming, &["incoming-only", "second"]).await,
        named_batch(&other("third"), &stored, &["stored-only"]).await,
    ]);
    let selected = snapshot.select_names(&subject, Some(&stored), Some(&incoming));
    assert_eq!(
        selected
            .groups()
            .map(|g| g.entries().len())
            .collect::<Vec<_>>(),
        [1, 1, 2]
    );
    let sender = sender("sender");
    for id in ["reference-only", "stored-only", "incoming-only", "second"] {
        assert_eq!(
            selected.matches_send(
                &SendKey::SendId(id.into()),
                Some(&sender),
                SenderList::Unavailable
            ),
            Ok(true),
            "each own hit wins even without a sender declaration: {id}"
        );
    }
    assert_eq!(
        selected.matches_send(
            &SendKey::SendId("unknown".into()),
            Some(&sender),
            SenderList::Unavailable
        ),
        Err(UndeterminedSender)
    );

    let reference_group = snapshot.select(&subject).unwrap();
    assert!(!reference_group.contains(&sender, "incoming-only").unwrap());
    let only_agent = snapshot.select_names(&other("no-reference-group"), None, Some(&incoming));
    assert_eq!(only_agent.groups().count(), 1);
    assert!(!only_agent
        .groups()
        .next()
        .unwrap()
        .contains(&sender, "reference-only")
        .unwrap());
    let same_name_twice = snapshot.select_names(&subject, Some(&incoming), Some(&incoming));
    assert_eq!(same_name_twice.groups().count(), 2);
    assert!(std::ptr::eq(
        same_name_twice.groups().nth(1).unwrap(),
        only_agent.groups().next().unwrap()
    ));
}

#[tokio::test]
async fn outgoing_collection_after_interrupted_named_creation_is_reference_only() {
    let backend = MemoryBackend::default();
    let key = DeploymentKey::unloaded(None);
    let agent = OpeningAgentId::new("agent_0123abcd").unwrap();
    // The creation has written the named draft opening but not committed its Local head.
    backend.crash_after(Some(5));
    assert!(matches!(
        Session::create_with_opening_agent_id(
            &backend,
            addr(),
            chat(),
            &key,
            false,
            Some(agent.clone())
        )
        .await,
        Err(SessionError::Backend(_))
    ));
    let (bytes, _) = backend.read_head(&addr()).await.unwrap().unwrap();
    let (draft, _) = head::open(&bytes, &key).unwrap();
    assert!(matches!(draft.residence, Residence::Creating(_)));
    assert!(requires_opening_name(&draft));
    backend.crash_after(None);

    let mut session = Session::load(&backend, addr(), &chat(), &key)
        .await
        .unwrap();
    record_send(&mut session, "send").await;
    session.close().await.unwrap();
    assert_reference_only(&backend, &key, &agent).await;
}

#[tokio::test]
async fn outgoing_collection_refuses_an_unattributed_cut_even_with_a_proved_name() {
    let backend = MemoryBackend::default();
    let key = DeploymentKey::unloaded(None);
    let agent = OpeningAgentId::new("agent_0123abcd").unwrap();
    let mut session = Session::create_with_opening_agent_id(
        &backend,
        addr(),
        chat(),
        &key,
        false,
        Some(agent.clone()),
    )
    .await
    .unwrap();
    record_send(&mut session, "send").await;
    let (log, bound) = session.open_log();
    for run in ["damaged", "later"] {
        session
            .append(&[sent(run, run, "sender"), end(run)], false)
            .await
            .unwrap();
    }
    let end = backend.log_end(&addr(), &log).await.unwrap();
    let mut bytes = backend.read_log(&addr(), &log, 0..end).await.unwrap();
    bytes[bound as usize + 8] ^= 0x40;
    backend.set_log(&addr(), &log, bytes);
    drop(session);

    assert!(matches!(
        Session::recover(&backend, addr(), &chat(), &key, 1000)
            .await
            .unwrap(),
        Recovery::Recovered(_)
    ));
    let view = Session::view(&backend, addr(), &chat(), &key)
        .await
        .unwrap();
    assert_eq!(
        view.operations.owner.opening_agent_id.as_ref(),
        Some(&agent)
    );
    let mut cut = false;
    view.visit_complete_ledger(|record| {
        cut |= matches!(record, Record::RecoveryCut(cut) if cut.unattributed_risk);
    })
    .await
    .unwrap();
    assert!(cut, "the real recovery left unattributed ledger risk");
    assert_incomplete(&view).await;
}
