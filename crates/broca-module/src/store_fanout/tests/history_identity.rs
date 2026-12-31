use super::*;

use broca_records::floor::REPLACED_HISTORY_FEATURE;
use broca_session_store::{codec::Id128, head};

use crate::fanout::ResumeCursorProof;

fn resume(cursor: Cursor) -> AttachFrom {
    let wire = broca_wire::CursorWire::from(cursor);
    AttachFrom::Cursor(FromCursor::Resume {
        cursor: Cursor::new(wire.wal_seq, wire.sub_index),
        proof: ResumeCursorProof::new(
            wire.incarnation.as_deref().unwrap(),
            wire.digest.as_deref().unwrap(),
        )
        .unwrap(),
    })
}

async fn next_control(deliveries: &mut mpsc::Receiver<Delivery>) -> Arc<ControlEvent> {
    broca_test_support::wait_for(
        "live control unit",
        async {
            loop {
                match deliveries.recv().await {
                    Some(Delivery::Control(event)) => return event,
                    Some(Delivery::Display(_)) => {}
                    other => panic!("expected a live control unit, got {other:?}"),
                }
            }
        },
        String::new,
    )
    .await
}

#[tokio::test]
async fn marked_live_cursors_match_replay_and_resume_after_restart() {
    let mut original = session().await;
    original.append(&[step_start(1)], true).await.unwrap();
    let addr = SessionAddr("0123456789abcdef".into());
    let backend = *original.backend();
    original.close().await.unwrap();

    let deployment = DeploymentKey::new(1, &[7; 32]);
    let (bytes, version) = backend.read_head(&addr).await.unwrap().unwrap();
    let (mut head, key) = head::open(&bytes, &deployment).unwrap();
    let served = Id128([71; 16]);
    assert_ne!(served, head.incarnation);
    head.history_identity = Some(served);
    head.features.push(REPLACED_HISTORY_FEATURE.into());
    head.features.sort_unstable();
    backend
        .require_features(&[REPLACED_HISTORY_FEATURE])
        .unwrap();
    backend
        .write_head(&addr, &head::seal(&head, &key), Some(version), version + 1)
        .await
        .unwrap();

    let mut session = Session::load(backend, addr.clone(), &head.triple, &deployment)
        .await
        .unwrap();
    let saved = last_cursor(&session).await.unwrap().unwrap();
    let mut streams = fanout(&mut session);
    let (sink, mut live) = mpsc::channel(16);
    streams.attach(&session, resume(saved), sink);
    assert!(before_reset(&mut live).await.is_empty());

    let seq = session.append(&[step_start(2)], true).await.unwrap();
    let delivered = next_control(&mut live).await;
    assert_eq!(delivered.0.wal_seq, seq);
    assert_eq!(delivered.0.store_identity().unwrap().0, served.0);
    assert_eq!(
        delivered.1,
        Some(ControlUnit::StepStarted {
            step_id: broca_protocol::StepId(2)
        })
    );

    let (sink, mut replay) = mpsc::channel(16);
    streams.attach(&session, resume(saved), sink);
    let replayed = before_reset(&mut replay).await;
    assert_eq!(replayed.len(), 1);
    // Cursor equality only compares position; the wire cursor includes the identity and digest.
    let proof = broca_wire::CursorWire::from(delivered.0);
    assert_eq!(broca_wire::CursorWire::from(replayed[0].0), proof);
    drop(streams);
    session.close().await.unwrap();

    let mut reopened = Session::load(backend, addr, &head.triple, &deployment)
        .await
        .unwrap();
    let mut restarted = fanout(&mut reopened);
    let (sink, mut resumed) = mpsc::channel(16);
    restarted.attach(&reopened, resume(delivered.0), sink);
    assert!(before_reset(&mut resumed).await.is_empty());
    let next = reopened.append(&[step_start(3)], true).await.unwrap();
    assert_eq!(next_control(&mut resumed).await.0.wal_seq, next);
}
