//! Whether a session may be deleted by the wall clock.
//!
//! A computer can start with a date years ahead, from firmware or a dead battery, and get the
//! right one minutes later. Every session with a retention policy looks expired in between, and a
//! deleted one doesn't come back. So whatever is about to delete by the clock, a pass, an open
//! session or an open of a closed one, asks here first. The clock is compared with the last time
//! it was believed, kept in the state root, and nothing is deleted while it is more than
//! [`MAX_GAP_MS`] ahead.
//!
//! A computer that was simply off for that long looks the same. Its clock goes on from there, so
//! it is believed again once it has done so for [`STEADY_MS`].
//!
//! A clock that is behind is believed, since nothing expires earlier by it. But the right time
//! then looks far ahead of it, and nothing is deleted until that has run on for [`STEADY_MS`]. A
//! computer without a battery for its clock starts at the same old date each time and may never
//! run that long. So the time that the later clock ran by itself is added up over such starts.

use std::path::Path;

use broca_session_store::durable;

const FILE: &str = "retention-clock.json";
/// How far ahead of the last believed time the clock may be.
const MAX_GAP_MS: u64 = 30 * 24 * 60 * 60 * 1000;
/// How long a clock that went too far ahead has to run on from there to be believed.
const STEADY_MS: u64 = 24 * 60 * 60 * 1000;
/// How much time passes before a new reading is saved.
const SAVE_EVERY_MS: u64 = 60 * 60 * 1000;
/// The same for a clock that is too far ahead: what isn't saved when the computer is turned off
/// doesn't count towards [`STEADY_MS`].
const SAVE_AHEAD_EVERY_MS: u64 = 60 * 1000;

#[derive(Clone, Copy, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub(super) struct BelievedClock {
    /// The last time the clock was believed.
    believed_ms: u64,
    /// The first and the latest reading of a clock that went too far ahead. The first one is moved
    /// on by each stretch in which the clock read an earlier time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ahead: Option<(u64, u64)>,
    /// Whether the clock read an earlier time since the latest reading of `ahead`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    interrupted: bool,
    /// The two latest readings that [`Self::a_day_before`] took, each at least a day after the one
    /// before it: the one that it answers with, and the one that will follow.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    earlier_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    later_ms: Option<u64>,
}

/// What one look makes of the clock.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Verdict {
    Believed,
    /// Too far ahead. `new` when the look before didn't find it so.
    Ahead {
        new: bool,
    },
}

impl BelievedClock {
    fn judge(&mut self, now_ms: u64) -> Verdict {
        if now_ms.saturating_sub(self.believed_ms) <= MAX_GAP_MS {
            // Also a clock that was set back: that only makes sessions live longer.
            let ahead = self.ahead.filter(|(first, _)| *first > now_ms);
            *self = Self {
                believed_ms: now_ms,
                ahead,
                interrupted: ahead.is_some(),
                ..*self
            };
            return Verdict::Believed;
        }
        let interrupted = std::mem::take(&mut self.interrupted);
        // Readings that don't follow each other are another jump, not a clock that runs on.
        let continued = self.ahead.filter(|(first, latest)| {
            first <= latest && (*latest..=latest.saturating_add(MAX_GAP_MS)).contains(&now_ms)
        });
        let Some((first, latest)) = continued else {
            self.ahead = Some((now_ms, now_ms));
            return Verdict::Ahead { new: true };
        };
        // In between this clock didn't run.
        let first = first + if interrupted { now_ms - latest } else { 0 };
        if now_ms - first >= STEADY_MS {
            *self = Self {
                believed_ms: now_ms,
                ahead: None,
                interrupted: false,
                ..*self
            };
            return Verdict::Believed;
        }
        self.ahead = Some((first, now_ms));
        Verdict::Ahead { new: interrupted }
    }

    /// A reading taken at least a day before `now_ms`, once there is one. A jump of less than
    /// [`MAX_GAP_MS`] can't be told from a computer that was off. What counts days from such a
    /// reading instead of from `now_ms` doesn't follow the jump until it has lasted for a day.
    fn a_day_before(&mut self, now_ms: u64) -> Option<u64> {
        // Set back since: what the clock read after `now_ms` was wrong.
        self.earlier_ms = self.earlier_ms.filter(|at| *at <= now_ms);
        match self.later_ms.filter(|at| *at <= now_ms) {
            Some(at) if now_ms - at >= STEADY_MS => {
                self.earlier_ms = Some(at);
                self.later_ms = Some(now_ms);
            }
            Some(_) => {}
            None => self.later_ms = Some(now_ms),
        }
        self.earlier_ms
    }

    /// Whether `next` says enough more than what is saved to be written.
    fn worth_saving(&self, next: &Self) -> bool {
        let first = |clock: &Self| clock.ahead.map(|(first, _)| first);
        let every = match next.running_ahead() {
            Some(_) => SAVE_AHEAD_EVERY_MS,
            None => SAVE_EVERY_MS,
        };
        first(self) != first(next)
            || self.interrupted != next.interrupted
            || self.latest().abs_diff(next.latest()) >= every
    }

    fn latest(&self) -> u64 {
        self.running_ahead().unwrap_or(self.believed_ms)
    }

    /// The latest reading, when that was one of a clock too far ahead.
    fn running_ahead(&self) -> Option<u64> {
        let (_, latest) = self.ahead.filter(|_| !self.interrupted)?;
        Some(latest)
    }
}

/// Judges the clock reading `now_ms` for the ephemeral root `root`, and keeps what later looks
/// need, also after a restart. `fallback` is the newest time an earlier version left in that root;
/// without one too, this is a new computer, and its first reading is believed. One at a time: the
/// file is read, changed and written again.
pub(super) fn judge(root: &Path, now_ms: u64, fallback: impl FnOnce() -> Option<u64>) -> Verdict {
    let path = root.join(FILE);
    let saved = saved(&path);
    let mut clock = saved.unwrap_or_else(|| BelievedClock {
        believed_ms: fallback().unwrap_or(now_ms),
        ..Default::default()
    });
    let before = clock;
    let verdict = clock.judge(now_ms);
    if saved.is_none() || before.worth_saving(&clock) {
        if let Err(error) = save(root, &path, &clock) {
            // The next look then judges by the older reading, which at worst waits a day longer.
            tracing::warn!(target: "retention", %error, "the time of a retention pass couldn't be saved");
        }
    }
    verdict
}

/// [`BelievedClock::a_day_before`] for the ephemeral root `root`, kept there across restarts: many
/// computers are switched off every night. `None` too when it can't be saved, since a reading that
/// is lost each time would never get a day old. `now_ms` is a reading that [`judge`] believed.
pub(super) fn a_day_before(root: &Path, now_ms: u64) -> Option<u64> {
    let path = root.join(FILE);
    let before = saved(&path)?;
    let mut clock = before;
    let earlier = clock.a_day_before(now_ms);
    if clock != before {
        if let Err(error) = save(root, &path, &clock) {
            tracing::warn!(target: "retention", %error, "the time of a retention pass couldn't be saved");
            return None;
        }
    }
    earlier
}

fn saved(path: &Path) -> Option<BelievedClock> {
    std::fs::read(path)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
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
            ..Default::default()
        }
    }

    #[test]
    fn a_clock_years_ahead_is_not_believed_and_the_right_one_is_at_once() {
        let mut clock = believed(NOW);
        let ahead = NOW + 3 * 365 * DAY;
        assert_eq!(clock.judge(ahead), Verdict::Ahead { new: true });
        assert_eq!(clock.judge(ahead + 300_000), Verdict::Ahead { new: false });
        assert_eq!(clock.judge(NOW + 600_000), Verdict::Believed);
        assert_eq!(clock.believed_ms, NOW + 600_000);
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

    /// A damaged interval on disk cannot establish that the clock ran for a day.
    #[test]
    fn an_inverted_interval_starts_the_day_over() {
        let mut clock = believed(NOW);
        let wrong = NOW + 365 * DAY;
        clock.ahead = Some((wrong + DAY, wrong));
        clock.interrupted = true;
        assert_eq!(clock.judge(wrong), Verdict::Ahead { new: true });
        assert_eq!(clock.judge(wrong + DAY - 1), Verdict::Ahead { new: false });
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

    /// A clock that started at an old date and is right again: the right time looks far ahead,
    /// and is believed once it has run on for a day.
    #[test]
    fn a_clock_that_was_behind_holds_deletion_up_for_a_day() {
        let mut clock = believed(NOW);
        assert_eq!(clock.judge(NOW - 9_000 * DAY), Verdict::Believed);
        assert_eq!(clock.judge(NOW + 1), Verdict::Ahead { new: true });
        assert_eq!(clock.judge(NOW + DAY), Verdict::Ahead { new: false });
        assert_eq!(clock.judge(NOW + 1 + DAY), Verdict::Believed);
    }

    /// A computer that is on for five hours a day and starts at the same old date each morning
    /// never runs on for a day at a stretch. The five days' hours together are enough.
    #[test]
    fn a_computer_that_starts_at_an_old_date_each_day_is_believed_in_the_end() {
        const MINUTE: u64 = 60 * 1000;
        let old = NOW - 9_000 * DAY;
        let mut clock = believed(NOW);
        let mut believed_on = None;
        for day in 0..10 {
            assert_eq!(clock.judge(old), Verdict::Believed);
            for minute in (5..=300).step_by(5) {
                let now = NOW + day * DAY + minute * MINUTE;
                let believed = clock.judge(now) == Verdict::Believed;
                believed_on = believed_on.or(believed.then_some(day));
            }
        }
        assert_eq!(believed_on, Some(4));
    }

    /// Names of deleted chats go 30 days after `a_day_before`, so a clock that jumps by less than
    /// 30 days, which is believed, doesn't take them early while it is wrong for less than a day.
    #[test]
    fn a_jump_is_followed_only_after_it_has_lasted_for_a_day() {
        const HOUR: u64 = 60 * 60 * 1000;
        let mut clock = believed(NOW);
        assert_eq!(clock.a_day_before(NOW), None);
        assert_eq!(clock.a_day_before(NOW + DAY - 1), None);
        assert_eq!(clock.a_day_before(NOW + DAY), Some(NOW));
        assert_eq!(clock.a_day_before(NOW + DAY + HOUR), Some(NOW));

        let wrong = NOW + 29 * DAY;
        assert_eq!(clock.judge(wrong), Verdict::Believed);
        assert_eq!(clock.a_day_before(wrong), Some(NOW + DAY));
        assert_eq!(clock.a_day_before(wrong + DAY - 1), Some(NOW + DAY));
        // Right again before a day was over: the wrong reading is gone.
        let right = NOW + 2 * DAY;
        assert_eq!(clock.judge(right), Verdict::Believed);
        assert_eq!(clock.a_day_before(right), Some(NOW + DAY));
        assert_eq!(clock.a_day_before(right + DAY), Some(right));

        // After a day it can't be told from the right time any more, until it is set back.
        assert_eq!(clock.a_day_before(wrong), Some(right + DAY));
        assert_eq!(clock.a_day_before(wrong + DAY), Some(wrong));
        assert_eq!(clock.a_day_before(right + 2 * DAY), None);
    }

    #[test]
    fn an_earlier_reading_survives_a_restart_and_a_judgement() {
        let root = broca_test_support::scratch_root()
            .join(format!("retention-readings-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        assert_eq!(a_day_before(&root, NOW), None);
        assert!(!root.join(FILE).exists(), "nothing was believed yet");
        for day in [0, 2, 40, 41] {
            let _ = judge(&root, NOW + day * DAY, || None);
            let expected = [(2, 0), (40, 2), (41, 40)]
                .into_iter()
                .find_map(|(at, earlier)| (at == day).then_some(NOW + earlier * DAY));
            assert_eq!(a_day_before(&root, NOW + day * DAY), expected, "day {day}");
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A wrong date that comes back for a moment each day doesn't become the right one by that.
    #[test]
    fn a_wrong_date_that_comes_back_counts_only_while_it_lasts() {
        let mut clock = believed(NOW);
        for day in 0..20 {
            let now = NOW + day * DAY;
            assert_eq!(clock.judge(now), Verdict::Believed);
            let wrong = now + 365 * DAY;
            assert_eq!(clock.judge(wrong), Verdict::Ahead { new: true });
            assert_eq!(clock.judge(wrong + 60_000), Verdict::Ahead { new: false });
        }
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
