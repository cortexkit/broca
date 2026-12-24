//! Whether a retention pass may delete by the wall clock.
//!
//! A computer can start with a date years ahead, from firmware or a dead battery, and get the
//! right one minutes later. Every session with a retention policy looks expired in between, and a
//! deleted one doesn't come back. So a pass compares the clock with the time of the last pass that
//! believed it, kept in the state root, and deletes nothing when the clock is more than
//! [`MAX_GAP_MS`] ahead.
//!
//! A computer that was simply off for that long looks the same. Its clock goes on from there, so
//! the passes believe it again once it has done so for [`STEADY_MS`].

use std::path::Path;

use broca_session_store::durable;

const FILE: &str = "retention-clock.json";
/// How far ahead of the last believed time the clock may be.
const MAX_GAP_MS: u64 = 30 * 24 * 60 * 60 * 1000;
/// How long a clock that went too far ahead has to run on from there to be believed.
const STEADY_MS: u64 = 24 * 60 * 60 * 1000;
/// How much time passes before a new reading is saved.
const SAVE_EVERY_MS: u64 = 60 * 60 * 1000;

#[derive(Clone, Copy, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub(super) struct BelievedClock {
    /// The time of the last pass that believed the clock.
    believed_ms: u64,
    /// The first and the latest reading of a clock that went too far ahead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ahead: Option<(u64, u64)>,
}

/// What one pass makes of the clock.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Verdict {
    Believed,
    /// Too far ahead. `new` when no earlier pass found it so.
    Ahead {
        new: bool,
    },
}

impl BelievedClock {
    fn judge(&mut self, now_ms: u64) -> Verdict {
        if now_ms.saturating_sub(self.believed_ms) <= MAX_GAP_MS {
            // Also a clock that was set back: that only makes sessions live longer.
            *self = Self {
                believed_ms: now_ms,
                ahead: None,
            };
            return Verdict::Believed;
        }
        // Readings that don't follow each other are another jump, not a clock that runs on.
        let continued = self
            .ahead
            .filter(|(_, latest)| (*latest..=latest.saturating_add(MAX_GAP_MS)).contains(&now_ms));
        let Some((first, _)) = continued else {
            self.ahead = Some((now_ms, now_ms));
            return Verdict::Ahead { new: true };
        };
        if now_ms - first >= STEADY_MS {
            *self = Self {
                believed_ms: now_ms,
                ahead: None,
            };
            return Verdict::Believed;
        }
        self.ahead = Some((first, now_ms));
        Verdict::Ahead { new: false }
    }

    /// Whether `next` says enough more than what is saved to be written.
    fn worth_saving(&self, next: &Self) -> bool {
        self.ahead.map(|(first, _)| first) != next.ahead.map(|(first, _)| first)
            || self.latest().abs_diff(next.latest()) >= SAVE_EVERY_MS
    }

    fn latest(&self) -> u64 {
        self.ahead.map_or(self.believed_ms, |(_, latest)| latest)
    }
}

/// Judges the clock reading `now_ms` for the ephemeral root `root`, and keeps what later passes
/// need, also after a restart. `fallback` is the newest time an earlier version left in that root;
/// without one too, this is a new computer, and its first reading is believed.
pub(super) fn judge(root: &Path, now_ms: u64, fallback: impl FnOnce() -> Option<u64>) -> Verdict {
    let path = root.join(FILE);
    let saved = std::fs::read(&path)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<BelievedClock>(&bytes).ok());
    let mut clock = saved.unwrap_or_else(|| BelievedClock {
        believed_ms: fallback().unwrap_or(now_ms),
        ahead: None,
    });
    let before = clock;
    let verdict = clock.judge(now_ms);
    if saved.is_none() || before.worth_saving(&clock) {
        if let Err(error) = save(root, &path, &clock) {
            // The next pass then judges by the older reading, which at worst waits a day longer.
            tracing::warn!(target: "retention", %error, "the time of a retention pass couldn't be saved");
        }
    }
    verdict
}

fn save(root: &Path, path: &Path, clock: &BelievedClock) -> std::io::Result<()> {
    use std::io::Write as _;
    let bytes = serde_json::to_vec(clock).map_err(std::io::Error::other)?;
    let temporary = root.join(format!("{FILE}.tmp"));
    let mut file = broca_owner_only::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&temporary)?;
    file.write_all(&bytes)?;
    durable::sync(&file)?;
    drop(file);
    broca_owner_only::rename(&temporary, path)
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY: u64 = 24 * 60 * 60 * 1000;
    const NOW: u64 = 1_800_000_000_000;

    fn believed(at: u64) -> BelievedClock {
        BelievedClock {
            believed_ms: at,
            ahead: None,
        }
    }

    #[test]
    fn a_clock_years_ahead_is_not_believed_and_the_right_one_is_at_once() {
        let mut clock = believed(NOW);
        let ahead = NOW + 3 * 365 * DAY;
        assert_eq!(clock.judge(ahead), Verdict::Ahead { new: true });
        assert_eq!(clock.judge(ahead + 300_000), Verdict::Ahead { new: false });
        assert_eq!(clock.judge(NOW + 600_000), Verdict::Believed);
        assert_eq!(clock, believed(NOW + 600_000));
        // Up to thirty days ahead is a computer that was off.
        assert_eq!(clock.judge(NOW + 600_000 + 30 * DAY), Verdict::Believed);
        // A clock set back is believed too: nothing expires earlier by it.
        assert_eq!(clock.judge(NOW - 400 * DAY), Verdict::Believed);
    }

    /// After five weeks off, the clock runs on from there, through restarts, and is believed a
    /// day later.
    #[test]
    fn a_computer_that_was_off_for_weeks_is_believed_after_a_day() {
        let mut clock = believed(NOW);
        let back = NOW + 35 * DAY;
        assert_eq!(clock.judge(back), Verdict::Ahead { new: true });
        assert_eq!(clock.judge(back + DAY - 1), Verdict::Ahead { new: false });
        assert_eq!(clock.judge(back + DAY), Verdict::Believed);
    }

    /// Two different wrong dates aren't one clock that ran on.
    #[test]
    fn a_second_jump_starts_the_day_over() {
        let mut clock = believed(NOW);
        assert_eq!(clock.judge(NOW + 365 * DAY), Verdict::Ahead { new: true });
        assert_eq!(clock.judge(NOW + 900 * DAY), Verdict::Ahead { new: true });
        assert_eq!(clock.judge(NOW + 800 * DAY), Verdict::Ahead { new: true });
        assert_eq!(clock.judge(NOW + 801 * DAY), Verdict::Believed);
    }

    #[test]
    fn the_judgement_survives_a_restart_and_starts_from_what_an_older_version_left() {
        let root = broca_test_support::scratch_root()
            .join(format!("retention-clock-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        // Nothing is known of a new computer.
        assert_eq!(judge(&root, NOW, || None), Verdict::Believed);
        let ahead = NOW + 365 * DAY;
        let never = || panic!("the saved time is there");
        assert_eq!(judge(&root, ahead, never), Verdict::Ahead { new: true });
        let half = ahead + DAY / 2;
        assert_eq!(judge(&root, half, never), Verdict::Ahead { new: false });
        assert_eq!(judge(&root, ahead + DAY, never), Verdict::Believed);

        std::fs::remove_file(root.join(FILE)).unwrap();
        assert_eq!(
            judge(&root, ahead, || Some(NOW)),
            Verdict::Ahead { new: true },
            "the first pass after an update has the older version's last write"
        );
        std::fs::remove_dir_all(root).unwrap();
    }
}
