use super::*;
use broca_records::floor::{read_floor, FEATURE_FLOOR_FILENAME};
use broca_session_store::backend::LocalBackend;
use broca_session_store::head;

fn addr() -> SessionAddr {
    SessionAddr("0123456789abcdef".into())
}

async fn record_send<B: SessionBackend>(session: &mut Session<B>, id: &str) {
    session
        .append(&[sent("run", id, "sender"), end("run")], true)
        .await
        .unwrap();
}

async fn assert_reference_only<B: SessionBackend>(
    backend: &B,
    key: &DeploymentKey,
    absent: &OpeningAgentId,
) {
    let subject = chat();
    let view = Session::view(backend, addr(), &subject, key).await.unwrap();
    assert!(!requires_opening_name(view.head()));
    assert!(view.operations.owner.opening_agent_id.is_none());
    let batch = Fingerprints::collect(&view).await.unwrap();
    assert_eq!(batch.entries().len(), 1);
    let snapshot = Snapshot::new([batch]);
    let selected = snapshot.select_names(&subject, None, Some(absent));
    assert_eq!(selected.groups().count(), 1);
    assert!(snapshot
        .select(&subject)
        .unwrap()
        .contains(&sender("sender"), "send")
        .unwrap());
}

#[tokio::test]
async fn outgoing_collection_legacy_ignores_the_root_floor() {
    let root = broca_test_support::scratch_root().join(format!(
        "outgoing-collection-{}",
        broca_session_store::codec::hex(&broca_session_store::keys::random_id().0),
    ));
    let backend = LocalBackend::for_state_root(root.join("store"), &root);
    let key = DeploymentKey::unloaded(None);
    let mut session = Session::create(&backend, addr(), chat(), &key, false)
        .await
        .unwrap();
    record_send(&mut session, "send").await;
    session.close().await.unwrap();
    backend
        .require_features(&[OPENING_AGENT_ID_FEATURE])
        .unwrap();
    assert!(read_floor(&root.join(FEATURE_FLOOR_FILENAME))
        .unwrap()
        .contains(OPENING_AGENT_ID_FEATURE));

    let absent = OpeningAgentId::new("agent_0123abcd").unwrap();
    assert_reference_only(&backend, &key, &absent).await;
    drop(backend);
    broca_test_support::remove_rig_dir(&root);
}

#[tokio::test]
async fn outgoing_collection_refuses_a_required_but_missing_name() {
    let backend = MemoryBackend::default();
    let key = DeploymentKey::unloaded(None);
    let mut session = Session::create(&backend, addr(), chat(), &key, false)
        .await
        .unwrap();
    record_send(&mut session, "send").await;
    session.close().await.unwrap();

    // The log really is legacy, but the verified head claims it should contain a name.
    let (bytes, version) = backend.read_head(&addr()).await.unwrap().unwrap();
    let (mut head, session_key) = head::open(&bytes, &key).unwrap();
    head.features.push(OPENING_AGENT_ID_FEATURE.into());
    backend
        .write_head(
            &addr(),
            &head::seal(&head, &session_key),
            Some(version),
            version + 1,
        )
        .await
        .unwrap();
    let view = Session::view(&backend, addr(), &chat(), &key)
        .await
        .unwrap();
    assert!(requires_opening_name(view.head()));
    assert!(view.operations.owner.opening_agent_id.is_none());
    assert_incomplete(&view).await;
}

async fn assert_incomplete<B: SessionBackend>(view: &SessionView<B>) {
    assert!(matches!(
        Fingerprints::collect(view).await,
        Err(StatusError::Damaged(message)) if message == "the outgoing chat cannot account for all its message IDs"
    ));
}

#[cfg(feature = "test-clock")]
mod named;
