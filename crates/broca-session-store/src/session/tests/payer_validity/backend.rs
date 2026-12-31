use std::ops::Range;
use std::sync::Mutex;

use futures::channel::oneshot;

use crate::backend::{BackendError, MemoryBackend, SessionAddr, SessionBackend, Version};
use crate::codec::Id128;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Boundary {
    Head,
    Append,
    Discard,
}

type FloorObserver = Box<dyn FnOnce(&[&str]) + Send>;

#[derive(Default)]
pub(super) struct Backend {
    pub(super) memory: MemoryBackend,
    hold: Mutex<Option<(Boundary, oneshot::Receiver<()>)>>,
    floor: Mutex<Option<FloorObserver>>,
}

impl Backend {
    pub(super) fn with_memory(memory: MemoryBackend) -> Self {
        Self {
            memory,
            ..Self::default()
        }
    }

    pub(super) fn hold(&self, boundary: Boundary) -> oneshot::Sender<()> {
        let (resume, wait) = oneshot::channel();
        assert!(self
            .hold
            .lock()
            .unwrap()
            .replace((boundary, wait))
            .is_none());
        resume
    }

    async fn arrive(&self, boundary: Boundary) {
        let wait = {
            let mut hold = self.hold.lock().unwrap();
            if hold.as_ref().is_some_and(|(held, _)| *held == boundary) {
                hold.take().map(|(_, wait)| wait)
            } else {
                None
            }
        };
        if let Some(wait) = wait {
            wait.await.unwrap();
        }
    }

    pub(super) fn observe_floor(&self, call: impl FnOnce(&[&str]) + Send + 'static) {
        assert!(self.floor.lock().unwrap().replace(Box::new(call)).is_none());
    }
}

macro_rules! forward {
    ($($name:ident($($arg:ident: $ty:ty),*) -> $out:ty;)*) => { $(
        async fn $name(&self, $($arg: $ty),*) -> Result<$out, BackendError> {
            self.memory.$name($($arg),*).await
        }
    )* };
}

impl SessionBackend for Backend {
    fn require_features(&self, features: &[&str]) -> Result<(), BackendError> {
        let observe = self.floor.lock().unwrap().take();
        if let Some(observe) = observe {
            observe(features);
        }
        self.memory.require_features(features)
    }

    async fn write_head(
        &self,
        s: &SessionAddr,
        bytes: &[u8],
        expected: Option<Version>,
        next: Version,
    ) -> Result<Version, BackendError> {
        self.arrive(Boundary::Head).await;
        self.memory.write_head(s, bytes, expected, next).await
    }

    async fn append_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        bytes: &[u8],
        end: u64,
        at: Version,
        barrier: bool,
    ) -> Result<u64, BackendError> {
        self.arrive(Boundary::Append).await;
        self.memory
            .append_log(s, log, bytes, end, at, barrier)
            .await
    }

    async fn delete_session(&self, s: &SessionAddr, at: Version) -> Result<(), BackendError> {
        self.arrive(Boundary::Discard).await;
        self.memory.delete_session(s, at).await
    }

    forward! {
        read_head(s: &SessionAddr) -> Option<(Vec<u8>, Version)>;
        create_log(s: &SessionAddr, log: &Id128, at: Version) -> ();
        read_log(s: &SessionAddr, log: &Id128, range: Range<u64>) -> Vec<u8>;
        log_end(s: &SessionAddr, log: &Id128) -> u64;
        truncate_log(s: &SessionAddr, log: &Id128, to: u64, end: u64, at: Version) -> ();
        delete_log(s: &SessionAddr, log: &Id128, at: Version) -> ();
        put_object(s: &SessionAddr, name: &str, bytes: &[u8], at: Version) -> ();
        sync_objects(s: &SessionAddr, change: &Id128, at: Version) -> ();
        get_object(s: &SessionAddr, name: &str) -> Option<Vec<u8>>;
        object_size(s: &SessionAddr, name: &str) -> Option<u64>;
        get_object_range(s: &SessionAddr, name: &str, range: Range<u64>) -> Option<Vec<u8>>;
        delete_object(s: &SessionAddr, name: &str, at: Version) -> ();
        delete_change(s: &SessionAddr, change: &Id128, at: Version) -> ();
        put_setup(name: &str, bytes: &[u8]) -> ();
        get_setup(name: &str) -> Option<Vec<u8>>;
        list_setup() -> Vec<String>;
    }
}
