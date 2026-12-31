//! What the tests of the paused runs share: a stop under way that isn't about the paused run.

use std::sync::Arc;

use broca_protocol::{BindIdentity, RunId};
use tokio::sync::oneshot;

use crate::actor::LineageCmd;
use crate::registry::LineageRegistry;
use crate::stop_all::{Ask, Ended};

/// Stops everything `session` runs, for its run `ended` that ended before. No run of the session
/// starts or goes on from a pause until the returned sender is dropped.
pub(super) async fn hold(
    registry: &LineageRegistry,
    session: &BindIdentity,
    ended: &str,
) -> oneshot::Sender<()> {
    let (ask, held, answer) = ask("stop", ended);
    let actor = registry.actor_for(session).await.unwrap();
    assert!(actor.send(LineageCmd::StopAll(Box::new(ask))).await.is_ok());
    assert!(matches!(answer.await.unwrap(), Ended::Stopped(_)));
    held
}

/// Keeps the actor's hold alive until the test releases it, as a module still answering would.
pub(super) fn ask(
    request_id: &str,
    run_id: &str,
) -> (Ask, oneshot::Sender<()>, oneshot::Receiver<Ended>) {
    let (held, hold) = oneshot::channel();
    let (reply, answer) = oneshot::channel();
    let ask = Ask {
        request_id: request_id.into(),
        requests: Arc::new(broca_store::SqliteStore::open_in_memory().unwrap()),
        recorded: Arc::default(),
        run_id: Some(RunId(run_id.into())),
        sender: None,
        hold,
        reply,
    };
    (ask, held, answer)
}

/// Observe the writer channel waking up without taking its request. The actor can then serve a
/// read with the recheck request already waiting in that channel.
#[cfg(feature = "test-clock")]
pub(super) async fn release_recheck(
    link: &mut broca_session_loop::shared::RunLink,
    gate: &tokio::sync::Notify,
) {
    use std::{
        future::Future,
        task::{Context, Wake, Waker},
    };

    #[derive(Default)]
    struct WriterReady(tokio::sync::Notify);
    impl Wake for WriterReady {
        fn wake(self: Arc<Self>) {
            self.0.notify_one();
        }
    }

    let ready = Arc::new(WriterReady::default());
    let waker = Waker::from(ready.clone());
    let mut next = std::pin::pin!(link.next());
    assert!(next
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_pending());
    gate.notify_one();
    broca_test_support::wait_for(
        "the recheck wakes the writer channel",
        ready.0.notified(),
        || "no writer request after releasing the recheck".into(),
    )
    .await;
}

/// A write that isn't the stop's fails while the modules are being asked. The next actor would start
/// the messages that wait, so the current one stays until the stop is over. Its memory may hold what was
/// never stored, so it takes no other stop.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_chat_whose_write_failed_stays_open_until_the_stop_is_over() {
    use super::tests;
    use broca_session_store::backend::{self, LocalBackend, SessionAddr};
    use broca_session_store::record::{HarnessFrozen, Record};
    let dir = broca_test_support::scratch_root()
        .join(format!("stop-all-failed-write-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let session = broca_session_store::session::Session::create(
        LocalBackend::new(&dir),
        SessionAddr(tests::ADDR.into()),
        tests::triple(),
        &tests::deployment(),
        false,
    )
    .await
    .unwrap();
    let parts = broca_session_loop::parts::MemoryParts::default();
    let mut actor = super::StoreActor::new(
        tests::bind(),
        session,
        Arc::new(tests::executor(Vec::new(), None)),
        Box::new(broca_session_loop::parts::SharedParts::new(Box::new(parts))),
    );
    let held = actor.stop_alls.hold_for_test();
    backend::fill_disk_for_next_append_for_test();
    let record = Record::HarnessFrozen(HarnessFrozen {
        move_id: "move".into(),
        request_key: "freeze".into(),
    });
    assert!(actor.append_own(record).await.is_err());
    assert!(actor.session.poisoned());
    let idle_for = std::time::Duration::ZERO;
    assert!(actor.at_idle_deadline(idle_for).await.is_none());

    let requests = Arc::new(broca_store::SqliteStore::open_in_memory().unwrap());
    let (_other, hold) = oneshot::channel();
    let (reply, answer) = oneshot::channel();
    actor
        .stop_all(Ask {
            request_id: "stop".into(),
            requests: requests.clone(),
            recorded: Arc::default(),
            run_id: None,
            sender: None,
            hold,
            reply,
        })
        .await;
    let answer = answer.await.unwrap();
    assert!(!matches!(answer, Ended::Stopped(_)), "{answer:?}");
    let address = broca_core::session_addr(&tests::bind());
    assert_eq!(requests.stop_all_request(&address, "stop").unwrap(), None);

    actor.release_for_test(held).await;
    assert!(matches!(
        actor.at_idle_deadline(idle_for).await,
        Some(super::Exit::WriteFailed(_))
    ));
    drop(actor);
    std::fs::remove_dir_all(&dir).unwrap();
}
