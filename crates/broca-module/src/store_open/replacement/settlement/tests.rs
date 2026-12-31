use super::*;
use crate::store_media::tests::{end, input, start};
use crate::store_open::{
    replacement::tests::{bind, plain, Rig},
    triple,
};
use broca_protocol::content::{ContentBlock, Message, Role};
use broca_session_store::backend::LocalBackend;
use broca_session_store::record::{Placement, RestoreBoundary};

const AT: u64 = 7;

#[tokio::test]
async fn boundary_proof_requires_a_new_contiguous_tail_at_this_restore_time() {
    let rig = Rig::new();
    let key = plain();
    let bind = bind(&rig, "prove-boundary");
    let addr = rig.create(&bind, &key).await;
    let backend = LocalBackend::for_state_root(&rig.class, &rig.root);
    let triple = triple(&bind);
    let mut writer = Session::load(&backend, addr.clone(), &triple, &key)
        .await
        .unwrap();
    let first = writer.next_seq();
    writer
        .append(
            &[Record::RestoreBoundary(RestoreBoundary { at_ms: AT })],
            true,
        )
        .await
        .unwrap();
    writer.close().await.unwrap();

    // A successive writer open does not invalidate the boundary, but it does not make it newer.
    let writer = Session::load(&backend, addr.clone(), &triple, &key)
        .await
        .unwrap();
    let view = Session::view(&backend, addr.clone(), &triple, &key)
        .await
        .unwrap();
    assert_eq!(prove(&view, first, AT).await, Ok(()));
    assert_eq!(
        prove(&view, first + 1, AT).await,
        Err(PrepareError::UnrestorableChat)
    );
    assert_eq!(
        prove(&view, first, AT + 1).await,
        Err(PrepareError::UnrestorableChat)
    );
    drop(view);

    let mut writer = writer;
    writer
        .append(
            &[
                start("completed", vec![]),
                input(
                    "completed",
                    Placement::RunInput,
                    None,
                    Message::new(
                        Role::User,
                        vec![ContentBlock::Text {
                            text: "first".into(),
                        }],
                    ),
                ),
                end("completed"),
                Record::RestoreBoundary(RestoreBoundary { at_ms: AT }),
            ],
            true,
        )
        .await
        .unwrap();
    let placed = writer.conversation.placed;
    writer
        .append(
            &[input(
                "completed",
                Placement::Steer,
                None,
                Message::new(
                    Role::User,
                    vec![ContentBlock::Text {
                        text: "later".into(),
                    }],
                ),
            )],
            true,
        )
        .await
        .unwrap();
    writer.close().await.unwrap();
    let view = Session::view(&backend, addr, &triple, &key).await.unwrap();
    assert_eq!(view.conversation.placed, placed + 1);
    let tail = view.ledger_tail_until(|_| true).await.unwrap();
    assert!(matches!(&tail[0].1, Record::RestoreBoundary(boundary) if boundary.at_ms == AT));
    assert_eq!(
        prove(&view, first, AT).await,
        Err(PrepareError::UnrestorableChat)
    );
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_close_io_error_refuses_even_though_the_boundary_reads() {
    use broca_session_store::backend::fill_disk_for_next_append_for_test;

    let rig = Rig::new();
    let key = plain();
    let bind = bind(&rig, "close-error");
    let addr = rig.create(&bind, &key).await;
    let backend = LocalBackend::for_state_root(&rig.class, &rig.root);
    let triple = triple(&bind);
    let mut writer = Session::load(&backend, addr.clone(), &triple, &key)
        .await
        .unwrap();
    let first = writer.next_seq();
    let parts = RootParts::new(&rig.class, &rig.root, std::sync::Arc::new(plain()));
    settle_restored(
        &mut writer,
        parts.for_cipher(broca_session_store::keys::Cipher::None),
        AT,
    )
    .await
    .unwrap();
    fill_disk_for_next_append_for_test();
    assert!(matches!(
        close_and_prove(writer, &key, first, AT).await,
        Err(PrepareError::Io(std::io::ErrorKind::StorageFull))
    ));
    let view = Session::view(&backend, addr, &triple, &key).await.unwrap();
    assert_eq!(prove(&view, first, AT).await, Ok(()));
}

#[test]
fn settlement_keeps_typed_io_but_not_error_text() {
    use broca_session_store::{idindex::IndexError, session::SessionError};
    use std::io::{Error, ErrorKind};

    let io = || Error::new(ErrorKind::PermissionDenied, "/private-copy-sentinel");
    let session = classify_loop_error(LoopError::Session(SessionError::Index(
        IndexError::Backend(io().into()),
    )));
    let parts = classify_loop_error(LoopError::Parts(io().to_string()));
    assert_eq!(session, PrepareError::Io(ErrorKind::PermissionDenied));
    assert_eq!(parts, PrepareError::UnrestorableChat);
    assert!(!format!("{session} {session:?} {parts} {parts:?}").contains("private-copy-sentinel"));
}
