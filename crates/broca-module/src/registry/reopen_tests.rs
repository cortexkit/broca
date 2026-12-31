use std::sync::{Arc, Mutex};

use super::*;
use crate::registry::{ActorHandle, LineageOpener};

/// Refuses the first opens with `refusals`, as while a disk is full. It notes when each open came,
/// in seconds after the test began.
struct FullDisk {
    refusals: Vec<OpenError>,
    began: tokio::time::Instant,
    opens: Arc<Mutex<Vec<u64>>>,
}

#[async_trait::async_trait]
impl LineageOpener for FullDisk {
    /// A session store whose runtime never opens: this opener keeps no sessions.
    fn store_slot(&self) -> &Arc<crate::store_open::StoreSlot> {
        static SLOT: std::sync::OnceLock<Arc<crate::store_open::StoreSlot>> =
            std::sync::OnceLock::new();
        SLOT.get_or_init(|| {
            Arc::new(crate::store_open::StoreSlot::awaiting_key(
                std::path::Path::new("/nonexistent-broca-test-store"),
                1,
            ))
        })
    }

    async fn open(
        &self,
        _: &LineageKey,
        gen: u64,
        _: RegistryHandle,
    ) -> Result<ActorHandle, OpenError> {
        let mut opens = self.opens.lock().unwrap();
        opens.push(self.began.elapsed().as_secs());
        if let Some(refusal) = self.refusals.get(opens.len() - 1) {
            return Err(refusal.clone());
        }
        let (tx, mut commands) = tokio::sync::mpsc::channel(1);
        tokio::spawn(async move { while commands.recv().await.is_some() {} });
        Ok(ActorHandle {
            tx,
            gen,
            session_id: None,
            run_in_flight: Arc::default(),
            first_episode: Arc::default(),
        })
    }
}

fn full_disk(refusals: Vec<OpenError>) -> (LineageRegistry, Arc<Mutex<Vec<u64>>>) {
    let opens = Arc::new(Mutex::new(Vec::new()));
    let registry = LineageRegistry::new(Arc::new(FullDisk {
        refusals,
        began: tokio::time::Instant::now(),
        opens: opens.clone(),
    }));
    (registry, opens)
}

/// A disk that stays full for a while refuses the first tries too, and then the session's log may
/// have to be repaired first, or the key it is encrypted with hasn't loaded yet. Each next try waits
/// twice as long, up to ten minutes, and once the session is open there are no more.
#[tokio::test(start_paused = true)]
async fn a_session_is_tried_again_until_it_opens() {
    let (registry, opens) = full_disk(vec![
        OpenError::Open("no space left on device".into()),
        crate::registry::repair::still_repairing(),
        crate::store_open::key_unavailable(1u16),
        OpenError::NeedsRecovery,
        OpenError::LeaseHeld("head".into()),
    ]);
    let key = LineageKey::new("/project", "test", "head");
    registry.handle().reopen_after_failed_write(&key);
    tokio::time::sleep(Duration::from_secs(24 * 60 * 60)).await;
    assert_eq!(*opens.lock().unwrap(), [60, 180, 420, 900, 1500, 2100]);
    assert_eq!(registry.slot_state(&key), Some("open"));
}

/// Nothing brings back a session that is gone or damaged for good, and one that a move holds
/// belongs to that move.
#[tokio::test(start_paused = true)]
async fn a_session_that_never_opens_again_is_tried_once() {
    for refusal in [
        OpenError::UnknownSession,
        OpenError::SessionLeft,
        OpenError::SessionMoving { cut_id: "m".into() },
        OpenError::Classified {
            reason: "conflicting copies".into(),
            class: broca_protocol::ErrorClass::Permanent,
        },
    ] {
        let (registry, opens) = full_disk(vec![refusal.clone()]);
        let key = LineageKey::new("/project", "test", "head");
        registry.handle().reopen_after_failed_write(&key);
        tokio::time::sleep(Duration::from_secs(24 * 60 * 60)).await;
        assert_eq!(*opens.lock().unwrap(), [60], "{refusal:?}");
    }
}

/// The disk got its room back while the computer slept. The session is opened at the wake, once,
/// and doesn't wait for the rest of its two minutes.
#[cfg(feature = "test-clock")]
#[tokio::test(start_paused = true)]
async fn a_wait_that_a_sleep_overtook_ends_at_the_wake() {
    let (registry, opens) = full_disk(vec![OpenError::Open("no space left on device".into())]);
    let key = LineageKey::new("/project", "test", "head");
    let watcher = tokio::spawn(broca_core::clock::watch_for_wakes());
    registry.handle().reopen_after_failed_write(&key);
    tokio::time::sleep(Duration::from_secs(62)).await;
    broca_core::clock::pretend_sleep(Duration::from_secs(8 * 60 * 60));
    tokio::time::sleep(Duration::from_secs(60 * 60)).await;
    let opens = opens.lock().unwrap().clone();
    assert_eq!(opens.len(), 2, "{opens:?}");
    assert_eq!(opens[0], 60);
    assert!(opens[1] < 80, "{opens:?}");
    watcher.abort();
}

/// The module's stop ends the wait at once: no task is left behind to open a session, or to sleep
/// until its time comes.
#[tokio::test(start_paused = true)]
async fn the_modules_stop_ends_the_wait() {
    let (registry, opens) = full_disk(Vec::new());
    let tasks = || {
        tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks()
    };
    let before = tasks();
    registry
        .handle()
        .reopen_after_failed_write(&LineageKey::new("/project", "test", "head"));
    let settle = || async {
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
    };
    settle().await;
    assert_eq!(tasks(), before + 1, "the session waits to be opened");
    registry.inner.stopping.cancel();
    settle().await;
    assert_eq!(tasks(), before);
    assert!(opens.lock().unwrap().is_empty());
}
