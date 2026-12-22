//! A chat handed to a move or an archive takes a view with it that was still waiting for sealed
//! history. Both begin with the same step, `prepare`, which locks the chat through
//! `LineageRegistry::lock_move_sessions_with_mode`: its actor finishes what waits, closes and
//! hands over the chat's lease. What follows reads the chat's files (`moves::Export`).

use super::beside::BuildGate;
use super::long_chat::{grow, mid};
use super::*;
use crate::actor::SendPlan;
use crate::opener::DefaultOpener;
use crate::registry::{CutLockMode, LineageRegistry};
use crate::store_actor::tests::Caller;
use crate::store_open::{StoreRuntime, StoreSlot};
use broca_core::compaction_v2::received::ReceivedView;
use broca_session_loop::compaction::{restore_live, view_record};
use broca_session_store::backend::LocalBackend;
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::session::moves::Export;
use broca_session_store::synthetic::Long;

#[tokio::test]
async fn a_chat_handed_to_a_move_or_an_archive_takes_a_waiting_view_with_it() {
    let dir =
        broca_test_support::scratch_root().join(format!("view-handed-over-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let deployment = || DeploymentKey::new(1, &[7; 32]).creating(Cipher::XChaCha20Poly1305);
    let executor: Arc<dyn RunExecutor> = Arc::new(Loops {
        store: Gated {
            inner: broca_core::provider::StubProvider::new(vec![text_step("a1", "Done.")]),
            gate: None,
            render_config: None,
            notes_sends: false,
            hold: None,
            attempt_digest: None,
            draft_shape: None,
        },
        compaction: Some(Arc::new(ReadyProvider)),
        hooks: None,
    });
    let gate = BuildGate::default();
    let idle_ttl = std::time::Duration::from_millis(100);
    let runtime = StoreRuntime::open(&dir, deployment(), Arc::clone(&executor), idle_ttl)
        .await
        .unwrap()
        .with_summary_build_gate(gate.held());
    let opener = DefaultOpener::new(
        Arc::new(broca_core::FileLeaseStore::new(dir.join("leases"))),
        executor,
        Arc::new(StoreSlot::loaded(Arc::new(runtime))),
    )
    .with_idle_ttl(idle_ttl);
    let registry = LineageRegistry::new(Arc::new(opener));
    let key = bind();
    let addr = SessionAddr(broca_core::session_addr(&key));
    let sent = registry
        .route_submission_with_order(
            &key,
            RunId("seed".into()),
            Caller::default().shape("seed", &SendKey::Minted, untooled("start")),
            RunKind::FreshOrResume,
            SendKey::Minted,
            false,
            broca_protocol::Delivery::Queue,
            Some(SendPlan {
                identity: "plan-1".into(),
                manifest: Some(Arc::new(compacting_manifest(false))),
                model_check: None,
            }),
            None,
            None,
            None,
            None,
            false,
            None,
        )
        .await
        .unwrap();
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    broca_test_support::wait_until("the seeded chat to close", || async {
        match registry.slot_state(&key) {
            None => Ok(()),
            Some(state) => Err(format!("{state:?}")),
        }
    })
    .await;

    let store = || LocalBackend::for_state_root(dir.join(broca_records::SESSION_STORAGE_DIR), &dir);
    let mut session = Session::load(store(), addr.clone(), &triple(), &deployment())
        .await
        .unwrap();
    let long = Long {
        window: 100,
        ..Long::new(1_500)
    };
    grow(&mut session, &long, Some("ck-mc")).await;
    let start = session.conversation.window_start();
    let through = mid(&session, start + 19).await;
    let view = View::seal(2, vec![Edit::new(2, EditOp::Cut { through })]);
    let previous = restore_live(&session, &key)
        .await
        .unwrap()
        .latest_received()
        .cloned();
    session.close().await.unwrap();

    let handle = registry.actor_for(&key).await.unwrap();
    let holders = gate.holders();
    let (reply, mut answer) = oneshot::channel();
    handle
        .tx
        .send(LineageCmd::Store {
            command: StoreCommand::ApplyView(Box::new(ApplyViewCommand {
                view: to_raw_value(&view).unwrap(),
                caller: Some("ck-mc".into()),
            })),
            reply,
        })
        .await
        .unwrap();
    broca_test_support::wait_until("the summary's build to start", || async {
        match gate.holders() - holders {
            0 => Err("no build holds the gate".into()),
            _ => Ok(()),
        }
    })
    .await;

    let chats = [key.clone()];
    let mut lock =
        std::pin::pin!(registry.lock_move_sessions_with_mode(&chats, false, CutLockMode::Mutate));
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
    assert!(guard.holds_tenure(&key), "the actor closed for the move");
    let outcome = answer.try_recv().expect("the view was answered first");
    assert!(
        matches!(&outcome, StoreOutcome::ViewApplied(answer) if answer == r#"{"answer":"accepted"}"#),
        "{outcome:?}"
    );

    let (_, version) = store().read_head(&addr).await.unwrap().unwrap();
    let export = Export::pinned(&store(), &addr, version, "ordinary", &deployment())
        .await
        .unwrap();
    let export = Export::decode(&export.encode(), &addr, &deployment()).unwrap();
    let memory = export.memory(&addr, &deployment()).await.unwrap();
    let exported = Session::view(&memory, addr, &export.header.triple, &deployment())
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
    let _ = std::fs::remove_dir_all(&dir);
}
