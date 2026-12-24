use std::sync::{Arc, Mutex};

use super::*;
use crate::registry::{ActorHandle, LineageOpener};

/// Stands in for a disk that is full for the first `fails` opens. It notes when each open came,
/// in seconds after the test began.
struct FullDisk {
    fails: usize,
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
        if opens.len() <= self.fails {
            return Err(OpenError::Open("no space left on device".into()));
        }
        let (tx, mut commands) = tokio::sync::mpsc::channel(1);
        tokio::spawn(async move { while commands.recv().await.is_some() {} });
        Ok(ActorHandle {
            tx,
            gen,
            run_in_flight: Arc::default(),
            first_episode: Arc::default(),
        })
    }
}

fn full_disk(fails: usize) -> (LineageRegistry, Arc<Mutex<Vec<u64>>>) {
    let opens = Arc::new(Mutex::new(Vec::new()));
    let registry = LineageRegistry::new(Arc::new(FullDisk {
        fails,
        began: tokio::time::Instant::now(),
        opens: opens.clone(),
    }));
    (registry, opens)
}

/// A disk that stays full for a while refuses the first tries too. Each next one waits twice as
/// long, up to ten minutes, and once the session is open there are no more.
#[tokio::test(start_paused = true)]
async fn a_session_is_tried_again_until_it_opens() {
    let (registry, opens) = full_disk(5);
    let key = LineageKey::new("/project", "test", "head");
    registry.handle().reopen_after_failed_write(&key);
    tokio::time::sleep(Duration::from_secs(24 * 60 * 60)).await;
    assert_eq!(*opens.lock().unwrap(), [60, 180, 420, 900, 1500, 2100]);
    assert_eq!(registry.slot_state(&key), Some("open"));
}

/// The module's stop ends the wait at once: no task is left behind to open a session, or to sleep
/// until its time comes.
#[tokio::test(start_paused = true)]
async fn the_modules_stop_ends_the_wait() {
    let (registry, opens) = full_disk(0);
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
