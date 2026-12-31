use super::restore_boundary::queued;
use super::session_hold::raw_append;
use super::{
    addr, block_on, deployment, triple, Cipher, MemoryBackend, Record, Session, SessionBackend,
    SessionError,
};
use crate::codec::{DecodeError, DecodeErrorKind, Message as _};
use crate::log::{ChainBase, LogEncoder, LogError};
use crate::session::log_bind;
use broca_records::floor::SELECTED_TURN_FEATURE;
use serde_json::json;

cipher_tests!(
    selected_turn_malformed_live_record_refuses_open_without_truncating,
    selected_turn_malformed_checkpoint_refuses_open_without_truncating,
);

async fn assert_refused_unchanged(
    session: Session<&MemoryBackend>,
    store: &MemoryBackend,
    key: &crate::keys::DeploymentKey,
    check: impl Fn(SessionError),
) {
    let (log, _) = session.open_log();
    let head = store.read_head(&addr()).await.unwrap();
    let end = store.log_end(&addr(), &log).await.unwrap();
    let bytes = store.read_log(&addr(), &log, 0..end).await.unwrap();
    drop(session);

    check(
        Session::load(store, addr(), &triple(), key)
            .await
            .err()
            .expect("load must refuse"),
    );
    assert_eq!(store.read_head(&addr()).await.unwrap(), head);
    assert_eq!(store.log_end(&addr(), &log).await.unwrap(), end);
    assert_eq!(store.read_log(&addr(), &log, 0..end).await.unwrap(), bytes);

    check(
        Session::recover(store, addr(), &triple(), key, 20)
            .await
            .unwrap_err(),
    );
    assert_eq!(store.read_head(&addr()).await.unwrap(), head);
    assert_eq!(store.log_end(&addr(), &log).await.unwrap(), end);
    assert_eq!(store.read_log(&addr(), &log, 0..end).await.unwrap(), bytes);
}

fn selected_turn_malformed_live_record_refuses_open_without_truncating(cipher: Cipher) {
    block_on(async {
        let store = MemoryBackend::default();
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session.append(&[queued("earlier")], true).await.unwrap();
        session
            .require_record_feature(SELECTED_TURN_FEATURE)
            .await
            .unwrap();
        let Record::QueuedSend(mut send) = queued("sub") else {
            unreachable!()
        };
        send.send_id = Some("send".into());
        send.delivery = Some("selected_turn".into());
        send.replaces_send_id = Some("old".into());
        send.request = Some(
            json!({
                "model": {"provider_module_id": "p", "model_id": "m"},
                "service_tier_level": "opaque-synthetic-tier",
            })
            .into(),
        );
        let (_, offset) = session.open_log();
        raw_append(&session, &[Record::QueuedSend(send)]).await;
        assert_refused_unchanged(session, &store, &key, |error| {
            let SessionError::Log(LogError::Undecodable { offset: at, error }) = error else {
                panic!("expected a record decode error, got {error:?}");
            };
            assert_eq!(at, offset);
            assert_eq!(
                error,
                DecodeError::new(
                    "QueuedSend.request.service_tier_level",
                    DecodeErrorKind::BadValue("expected a frozen service tier or null"),
                )
            );
        })
        .await;
    });
}

fn selected_turn_malformed_checkpoint_refuses_open_without_truncating(cipher: Cipher) {
    block_on(async {
        let store = MemoryBackend::default();
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let Record::QueuedSend(mut send) = queued("sub") else {
            unreachable!()
        };
        send.send_id = Some("send".into());
        session
            .append(&[Record::QueuedSend(send)], true)
            .await
            .unwrap();
        session.seal(None, 12).await.unwrap();
        session
            .require_record_feature(SELECTED_TURN_FEATURE)
            .await
            .unwrap();

        let (records, _, mut checkpoint) = session.read_open_log().await.unwrap();
        assert!(records.is_empty());
        checkpoint.operational.queue[0].selected_turn = Some(false);
        let (log, _) = session.open_log();
        let encoder = LogEncoder::new(
            session.key.frame_key(),
            log_bind(&session.head.session_id, &log),
            checkpoint.next_seq,
            ChainBase {
                transcript: checkpoint.transcript_base,
                ledger: checkpoint.ledger_base,
            },
        );
        let bad = encoder.checkpoint(&checkpoint.encode()).unwrap().bytes;
        store.set_log(&addr(), &log, bad);
        assert_refused_unchanged(session, &store, &key, |error| {
            let SessionError::Log(LogError::Checkpoint(detail)) = error else {
                panic!("expected a checkpoint decode error, got {error:?}");
            };
            assert_eq!(
                detail,
                "Pending.selected_turn: invalid value: must be true or absent"
            );
        })
        .await;
    });
}
