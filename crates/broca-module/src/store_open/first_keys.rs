//! The first look for deployment keys after the module's start.
//!
//! The module serves from its first moment, and the vault gives it its keys a fraction of a
//! second later. A request for an encrypted session that comes in between waits for them: a
//! caller that is refused then would show a person an error for a message that only came early.

use std::sync::OnceLock;
use std::time::Duration;

use broca_protocol::BindIdentity;
use broca_session_store::keys::Cipher;
use tokio::sync::watch;
use tokio::time::Instant;

use super::{head_class, stored_cipher, StoreSlot};

/// How long after the start a request waits at most. When no vault has answered by then, the
/// caller learns it instead of waiting on.
pub const FIRST_KEYS_WAIT: Duration = Duration::from_secs(10);

#[derive(Default)]
pub(super) struct FirstKeys {
    /// Until when requests wait. Unset where nothing loads keys.
    until: OnceLock<Instant>,
    settled: watch::Sender<bool>,
}

impl StoreSlot {
    /// Says that a loader looks for the keys from now on, so requests wait for its first result.
    pub fn expect_keys(&self) {
        let _ = self.first_keys.until.set(Instant::now() + FIRST_KEYS_WAIT);
    }

    /// Says that the first look has a result: a key has loaded, or the vault said why none does.
    pub fn first_keys_settled(&self) {
        self.first_keys.settled.send_replace(true);
    }

    /// Waits for the first look's result if the session `key` needs a key: one that is stored
    /// encrypted, or a new one that would be. Whether the session can be served then is for the
    /// open to say.
    pub async fn first_keys_for(&self, key: &BindIdentity) {
        let Some(until) = self.first_keys.until.get().copied() else {
            return;
        };
        let mut settled = self.first_keys.settled.subscribe();
        if *settled.borrow() || until <= Instant::now() || !self.needs_key(key) {
            return;
        }
        let _ = tokio::time::timeout_at(until, settled.wait_for(|settled| *settled)).await;
    }

    fn needs_key(&self, key: &BindIdentity) -> bool {
        let cipher = match head_class(&self.state_root, key) {
            Ok(Some(class)) => stored_cipher(&self.state_root, class, key),
            Ok(None) => Ok(self.new_sessions),
            Err(error) => Err(error),
        };
        // A head that can't be read is the open's to refuse.
        cipher.is_ok_and(|cipher| cipher != Cipher::None)
    }
}
