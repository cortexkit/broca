//! What an open session keeps from one run to the next, so that a run's start derives only what
//! changed since the last run ended.
//!
//! **Facts of a run.** What a run's start record froze about part numbers and tools. Every run
//! that starts asks this of each run in the window, and a window can hold a thousand. A start
//! record never changes, so a fact read once is true for as long as the session is open. Facts
//! are a few hundred bytes a run, and always stay.
//!
//! **The window.** The run loop's projection of the window's messages (its own type, opaque
//! here). A run in progress holds it; the session keeps it only between runs, and the next run
//! takes it. All open sessions together keep at most [`WINDOWS_MAX_BYTES`] of them: past that,
//! the largest and oldest go first. Whoever takes a window checks it against the session's own
//! messages before using it, so one that no longer fits costs work, never a wrong answer.
//!
//! Both belong to the session's compaction state, which goes when the session is closed.

use std::any::Any;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, MutexGuard};

/// What run starts read of an earlier run's start record.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RunFact {
    /// Whether the run renders part numbers.
    pub render_tags: bool,
    /// The run's computed part numbering, as its start's config holds it.
    pub computed_tags: Option<serde_json::Value>,
    /// The digest of the run's tool set; the outer `None` when nothing asked for it yet.
    pub tool_set: Option<Option<String>>,
}

/// The facts of a session's runs, by run id (see the module's notes).
#[derive(Default)]
pub struct RunFacts(Mutex<HashMap<String, RunFact>>);

impl RunFacts {
    fn lock(&self) -> MutexGuard<'_, HashMap<String, RunFact>> {
        self.0.lock().unwrap_or_else(|error| error.into_inner())
    }

    pub fn get(&self, run_id: &str) -> Option<RunFact> {
        self.lock().get(run_id).cloned()
    }

    pub fn put(&self, run_id: &str, fact: RunFact) {
        self.lock().insert(run_id.to_owned(), fact);
    }

    /// Drops the facts of every run but `runs`: those no later run asks for.
    pub fn retain<'a>(&self, runs: impl Iterator<Item = &'a str>) {
        let runs: std::collections::HashSet<&str> = runs.collect();
        self.lock()
            .retain(|run_id, _| runs.contains(run_id.as_str()));
    }

    pub fn len(&self) -> usize {
        self.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }
}

/// How many bytes of windows all open sessions keep between their runs.
pub const WINDOWS_MAX_BYTES: usize = 128 * 1024 * 1024;

static WINDOWS: LazyLock<Arc<WindowBudget>> =
    LazyLock::new(|| Arc::new(WindowBudget::new(WINDOWS_MAX_BYTES)));

/// The windows kept between runs under one byte limit.
pub struct WindowBudget {
    limit: usize,
    kept: Mutex<Kept>,
}

#[derive(Default)]
struct Kept {
    /// How many windows were ever kept: what a window's age is counted in.
    count: u64,
    windows: Vec<Window>,
}

struct Window {
    /// The value of [`Kept::count`] when it was kept, which also names it.
    at: u64,
    bytes: usize,
    value: Arc<dyn Any + Send + Sync>,
}

impl WindowBudget {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            kept: Mutex::default(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Kept> {
        self.kept.lock().unwrap_or_else(|error| error.into_inner())
    }

    /// The bytes of the windows kept now.
    pub fn bytes(&self) -> usize {
        self.lock().windows.iter().map(|window| window.bytes).sum()
    }

    /// Keeps `value`, then drops windows until the rest fit the limit. The next to go is the one
    /// with the largest product of its bytes and its age, counted in windows kept since.
    fn keep(&self, value: Arc<dyn Any + Send + Sync>, bytes: usize) -> u64 {
        // Dropped after the lock is released: a large window takes a while to free.
        let mut dropped = Vec::new();
        let mut kept = self.lock();
        kept.count += 1;
        let now = kept.count;
        kept.windows.push(Window {
            at: now,
            bytes,
            value,
        });
        let mut total: usize = kept.windows.iter().map(|window| window.bytes).sum();
        while total > self.limit {
            let weight = |window: &Window| window.bytes as u128 * u128::from(now - window.at + 1);
            let Some(next) =
                (0..kept.windows.len()).max_by_key(|index| weight(&kept.windows[*index]))
            else {
                break;
            };
            let window = kept.windows.swap_remove(next);
            total -= window.bytes;
            dropped.push(window);
        }
        now
    }

    fn take(&self, at: u64) -> Option<Window> {
        let mut kept = self.lock();
        let index = kept.windows.iter().position(|window| window.at == at)?;
        Some(kept.windows.swap_remove(index))
    }
}

/// One session's window between its runs, under the budget it shares with every other open
/// session. Dropping it drops the window.
pub struct KeptWindow {
    budget: Arc<WindowBudget>,
    at: Mutex<Option<u64>>,
}

impl Default for KeptWindow {
    fn default() -> Self {
        Self::under(Arc::clone(&WINDOWS))
    }
}

impl KeptWindow {
    /// A slot whose window counts against `budget`.
    pub fn under(budget: Arc<WindowBudget>) -> Self {
        Self {
            budget,
            at: Mutex::default(),
        }
    }

    fn at(&self) -> MutexGuard<'_, Option<u64>> {
        self.at.lock().unwrap_or_else(|error| error.into_inner())
    }

    /// Keeps `window`, which holds `bytes`, in place of any kept before.
    pub fn keep(&self, window: Arc<dyn Any + Send + Sync>, bytes: usize) {
        let before = self.take();
        *self.at() = Some(self.budget.keep(window, bytes));
        drop(before);
    }

    /// The kept window, if the budget still holds it; the session keeps none from here on.
    pub fn take(&self) -> Option<Arc<dyn Any + Send + Sync>> {
        let at = self.at().take()?;
        self.budget.take(at).map(|window| window.value)
    }

    /// The bytes the session's window holds now, 0 when none is kept.
    pub fn bytes(&self) -> usize {
        let Some(at) = *self.at() else {
            return 0;
        };
        let kept = self.budget.lock();
        let window = kept.windows.iter().find(|window| window.at == at);
        window.map_or(0, |window| window.bytes)
    }
}

impl Drop for KeptWindow {
    fn drop(&mut self) {
        self.take();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keep(slot: &KeptWindow, name: &'static str, bytes: usize) {
        slot.keep(Arc::new(name), bytes);
    }

    fn name(slot: &KeptWindow) -> Option<&'static str> {
        slot.take().map(|kept| *kept.downcast().unwrap())
    }

    #[test]
    fn past_the_budget_the_largest_and_oldest_window_goes_first() {
        let budget = Arc::new(WindowBudget::new(100));
        let slots: Vec<_> = (0..4)
            .map(|_| KeptWindow::under(Arc::clone(&budget)))
            .collect();
        keep(&slots[0], "old and small", 10);
        keep(&slots[1], "old and large", 60);
        keep(&slots[2], "new and large", 25);
        assert_eq!(budget.bytes(), 95);
        // 10 bytes kept 4 windows ago, 60 kept 3 ago, 25 kept 2 ago and 20 now.
        keep(&slots[3], "newest", 20);
        assert_eq!(budget.bytes(), 55);
        assert_eq!(slots[1].bytes(), 0);
        assert_eq!(name(&slots[1]), None);
        assert_eq!(name(&slots[0]), Some("old and small"));
        assert_eq!(name(&slots[2]), Some("new and large"));
        assert_eq!(slots[3].bytes(), 20);
    }

    #[test]
    fn a_window_over_the_whole_budget_is_not_kept_and_a_closed_session_keeps_none() {
        let budget = Arc::new(WindowBudget::new(100));
        let slot = KeptWindow::under(Arc::clone(&budget));
        keep(&slot, "small", 40);
        keep(&slot, "replaced", 50);
        assert_eq!(budget.bytes(), 50);
        let large = KeptWindow::under(Arc::clone(&budget));
        keep(&large, "large", 101);
        assert_eq!((name(&large), budget.bytes()), (None, 50));
        drop(slot);
        assert_eq!(budget.bytes(), 0);
    }

    #[test]
    fn facts_stay_for_the_runs_named() {
        let facts = RunFacts::default();
        for run in ["a", "b", "c"] {
            facts.put(run, RunFact::default());
        }
        facts.retain(["b", "d"].into_iter());
        assert_eq!(facts.len(), 1);
        assert_eq!(facts.get("b"), Some(RunFact::default()));
        assert_eq!(facts.get("a"), None);
    }
}
