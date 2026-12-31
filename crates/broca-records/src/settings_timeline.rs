//! A settings history indexed by the ledger sequence at which each entry took effect.

#[derive(Debug, Clone)]
pub struct SettingsTimeline<T> {
    entries: Vec<(u64, T)>,
}

impl<T> Default for SettingsTimeline<T> {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
        }
    }
}

impl<T> SettingsTimeline<T> {
    pub fn push(&mut self, seq: u64, settings: T) {
        debug_assert!(self.entries.last().is_none_or(|(last, _)| *last <= seq));
        self.entries.push((seq, settings));
    }

    pub fn at(&self, seq: u64) -> Option<&T> {
        let end = self.entries.partition_point(|(start, _)| *start <= seq);
        end.checked_sub(1).map(|pos| &self.entries[pos].1)
    }

    pub fn latest(&self) -> Option<&T> {
        self.entries.last().map(|(_, settings)| settings)
    }
}
