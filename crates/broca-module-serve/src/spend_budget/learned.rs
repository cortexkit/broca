//! Evidence for model spending when the Tracker does not answer. This is not a
//! verdict. A refused request or a pending spending approval still needs its own answer.

use std::io::{self, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use broca_protocol::spend_budget::{
    spend_check_action, CatalogAnswer, LastLimits, Limits, OwnerCatalog, SpendCheck,
    SpendCheckAction, Verdict,
};
use broca_records::fs_ops;
use broca_session_store::durable;
use serde::{Deserialize, Serialize};

const FILE: &str = "model-spending-v1.json";
const STAGING: &str = ".model-spending-v1.tmp";

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Saved {
    position: u64,
    installed: Option<CatalogAnswer>,
    model: LastLimits,
}

#[derive(Default)]
struct State {
    saved: Saved,
    last_roster: u64,
    in_flight: usize,
}

impl State {
    fn advance(&mut self) -> u64 {
        // Saturation cannot put a question after an observation at the maximum.
        self.saved.position = self.saved.position.saturating_add(1);
        self.saved.position
    }
}

/// One instance under the state-root lock. The saved position orders starts and replies,
/// including two replies in the same millisecond. No lock spans a route call.
pub(super) struct Learned {
    root: PathBuf,
    live: Mutex<Option<State>>,
}

pub(super) struct Ticket<'a> {
    source: &'a Learned,
    asked_at: u64,
}

impl Learned {
    /// Consume the previous clean shutdown's snapshot before processing any
    /// calls. A process killed after seeing a new limit must not leave the old
    /// permission for its successor. A failed removal stops startup.
    pub(super) fn open_locked(root: &Path) -> io::Result<Self> {
        let path = root.join(FILE);
        let loaded = broca_owner_only::OpenOptions::new().read(true).open(&path);
        let saved = match loaded {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Saved::default(),
            result => {
                let saved = result
                    .ok()
                    .and_then(|file| serde_json::from_reader(BufReader::new(file)).ok());
                fs_ops::remove_file(path)?;
                durable::sync_dir(root)?;
                saved.unwrap_or_default()
            }
        };
        Ok(Self {
            root: root.into(),
            live: Mutex::new(Some(State {
                saved,
                ..State::default()
            })),
        })
    }

    /// Take a separate ticket just before each roster read or verdict request.
    pub(super) fn begin(&self) -> Option<Ticket<'_>> {
        let mut live = self.live.lock().unwrap();
        let state = live.as_mut()?;
        state.in_flight += 1;
        let asked_at = state.advance();
        Some(Ticket {
            source: self,
            asked_at,
        })
    }

    pub(super) fn must_wait(&self) -> bool {
        let live = self.live.lock().unwrap();
        let Some(state) = live.as_ref() else {
            return true;
        };
        let catalog = OwnerCatalog::IncompleteOrUnreachable {
            last: state.saved.installed,
        };
        !matches!(
            spend_check_action(
                SpendCheck::NoReadableVerdict,
                catalog,
                state.saved.model.word()
            ),
            SpendCheckAction::GoOn
        )
    }

    /// Run off the executor, once all callers have drained. A late reply cannot
    /// reopen the state or write over a later process's observations.
    pub(super) fn close(&self) -> io::Result<()> {
        let Some(state) = self.live.lock().unwrap().take() else {
            return Ok(());
        };
        // Even a single answer not yet processed could revoke the last permission.
        if state.in_flight != 0 {
            return Ok(());
        }
        let temp = self.root.join(STAGING);
        match fs_ops::remove_file(&temp) {
            Ok(()) => (),
            Err(error) if error.kind() == io::ErrorKind::NotFound => (),
            Err(error) => return Err(error),
        }
        let mut file = broca_owner_only::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp)?;
        file.write_all(&serde_json::to_vec(&state.saved).map_err(io::Error::other)?)?;
        durable::sync(&file)?;
        drop(file);
        fs_ops::rename(temp, self.root.join(FILE))?;
        durable::sync_dir(&self.root)
    }
}

impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        if let Some(state) = self.source.live.lock().unwrap().as_mut() {
            state.in_flight -= 1;
        }
    }
}

impl Ticket<'_> {
    pub(super) fn roster_failed(self) {
        if let Some(state) = self.source.live.lock().unwrap().as_mut() {
            state.last_roster = state.last_roster.max(self.asked_at);
        }
    }

    pub(super) fn roster(self, enabled_provider: bool, complete: Option<bool>) {
        let mut live = self.source.live.lock().unwrap();
        let Some(state) = live.as_mut() else { return };
        if self.asked_at <= state.last_roster {
            return;
        }
        state.last_roster = self.asked_at;
        if let OwnerCatalog::Definite(answer) =
            OwnerCatalog::from_response(enabled_provider, complete, state.saved.installed)
        {
            state.saved.installed = Some(answer);
        }
    }

    /// Only call this for a Tracker that declares `budget-limits-known/v1`.
    /// Its `limits` field says whether any spending rule could apply to a model call.
    pub(super) fn answered(self, verdict: &Verdict, limits: Option<Limits>) {
        let mut live = self.source.live.lock().unwrap();
        let Some(state) = live.as_mut() else { return };
        let answered_at = state.advance();
        state
            .saved
            .model
            .observe(self.asked_at, answered_at, verdict, limits);
    }
}

#[cfg(test)]
mod tests;
