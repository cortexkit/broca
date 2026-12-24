//! A clock that stands still and ids that repeat, for recordings of the real module's answers.
//!
//! With the environment variable [`TIME`] set to milliseconds since the Unix epoch, every reader
//! of the wall clock that asks here gets that time, and every id is made from the place in the
//! source that asks for it and how often that place asked before. So a module that is asked the
//! same requests, one after the other, gives the same bytes in every run, although its background
//! work asks for ids in between.
//!
//! The ids start again with every process, so a module that runs like this must not be restarted
//! on the same state. Only in builds with the non-shipping `fs-override` feature.

use std::collections::HashMap;
use std::panic::Location;
use std::sync::{Mutex, OnceLock};

use sha2::{Digest, Sha256};

/// The environment variable that turns it on.
pub const TIME: &str = "BROCA_TEST_REPEATABLE_MS";

/// The time that stands still, or `None` when the real clock counts.
pub fn now_ms() -> Option<u64> {
    static NOW: OnceLock<Option<u64>> = OnceLock::new();
    *NOW.get_or_init(|| {
        let text = std::env::var(TIME).ok()?;
        Some(text.parse().expect("a time in milliseconds"))
    })
}

/// The file, line and column of the code that asks for an id.
type Place = (&'static str, u32, u32);

/// Fills `bytes` for the caller at `asker`, or answers `false` when ids are random.
pub fn fill(bytes: &mut [u8], asker: &'static Location<'static>) -> bool {
    if now_ms().is_none() {
        return false;
    }
    static ASKED: Mutex<Option<HashMap<Place, u64>>> = Mutex::new(None);
    let mut asked = ASKED.lock().unwrap_or_else(|lock| lock.into_inner());
    let place: Place = (asker.file(), asker.line(), asker.column());
    let count = asked.get_or_insert_default().entry(place).or_default();
    for chunk in bytes.chunks_mut(32) {
        *count += 1;
        let digest = Sha256::digest(format!("{place:?} {count}"));
        chunk.copy_from_slice(&digest[..chunk.len()]);
    }
    true
}
