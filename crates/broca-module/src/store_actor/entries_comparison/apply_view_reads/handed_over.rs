//! A chat handed to a move or an archive takes a view with it that was still waiting for sealed
//! history. Both begin with the same step, `prepare`, which locks the chat through
//! `LineageRegistry::lock_move_sessions_with_mode`: its actor finishes what waits, closes and
//! hands over the chat's lease. What follows reads the chat's files (`moves::Export`).

use super::beside::BuildGate;
use super::long_chat::{grow, mid};
use super::on_disk::{deployment, OnDisk};
use super::*;
use crate::registry::CutLockMode;
use broca_core::compaction_v2::received::ReceivedView;
use broca_session_loop::compaction::{restore_live, view_record};
use broca_session_store::session::moves::Export;
use broca_session_store::synthetic::Long;

#[tokio::test]
async fn a_chat_handed_to_a_move_or_an_archive_takes_a_waiting_view_with_it() {
    let gate = BuildGate::default();
    let chat = OnDisk::seeded("view-handed-over", Some(&gate)).await;
    let mut session = chat.load().await;
    let long = Long {
        window: 100,
        ..Long::new(1_500)
    };
    grow(&mut session, &long, Some("ck-mc")).await;
    let start = session.conversation.window_start();
    let through = mid(&session, start + 19).await;
    let view = View::seal(2, vec![Edit::new(2, EditOp::Cut { through })]);
    let previous = restore_live(&session, &chat.key)
        .await
        .unwrap()
        .latest_received()
        .cloned();
    session.close().await.unwrap();

    let handle = chat.registry.actor_for(&chat.key).await.unwrap();
    let holders = gate.holders();
    let mut answer = chat.send_view(&view).await;
    broca_test_support::wait_until("the summary's build to start", || async {
        match gate.holders() - holders {
            0 => Err("no build holds the gate".into()),
            _ => Ok(()),
        }
    })
    .await;

    let chats = [chat.key.clone()];
    let mut lock = std::pin::pin!(chat.registry.lock_move_sessions_with_mode(
        &chats,
        false,
        CutLockMode::Mutate
    ));
    let queued = || handle.tx.max_capacity() - handle.tx.capacity();
    assert!(futures::poll!(lock.as_mut()).is_pending());
    assert_eq!(queued(), 1, "the lock was asked for, behind the view");
    broca_test_support::wait_until("the actor to take the lock's command", || async {
        match queued() {
            0 => Ok(()),
            waiting => Err(format!("{waiting} commands wait")),
        }
    })
    .await;
    assert!(
        futures::poll!(lock.as_mut()).is_pending() && answer.try_recv().is_err(),
        "the chat isn't handed over while its view waits"
    );
    gate.open();
    let guard = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, lock)
        .await
        .unwrap()
        .unwrap();
    assert!(guard.busy.iter().all(|(_, busy)| busy.is_none()));
    assert!(
        guard.holds_tenure(&chat.key),
        "the actor closed for the move"
    );
    let outcome = answer.try_recv().expect("the view was answered first");
    assert!(
        matches!(&outcome, StoreOutcome::ViewApplied(answer) if answer == r#"{"answer":"accepted"}"#),
        "{outcome:?}"
    );

    let (store, addr, deployment) = (chat.store(), &chat.addr, deployment());
    let (_, version) = store.read_head(addr).await.unwrap().unwrap();
    let export = Export::pinned(&store, addr, version, "ordinary", &deployment)
        .await
        .unwrap();
    let export = Export::decode(&export.encode(), addr, &deployment).unwrap();
    let memory = export.memory(addr, &deployment).await.unwrap();
    let exported = Session::view(&memory, addr.clone(), &export.header.triple, &deployment)
        .await
        .unwrap();
    let expected =
        view_record(previous.as_ref(), &ReceivedView::from(view), Some("ck-mc")).unwrap();
    let newest = exported
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .rev()
        .find(|(_, record)| matches!(record, Record::View(_)))
        .unwrap()
        .1;
    assert!(newest == expected, "the export holds the view: {newest:?}");
    drop(guard);
    let _ = std::fs::remove_dir_all(&chat.dir);
}
