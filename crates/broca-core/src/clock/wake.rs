//! Time that goes on while the computer sleeps.
//!
//! `Instant` and tokio's timers stand still while a macOS or Linux computer sleeps, and the world
//! outside doesn't: a list read a second before the lid closed is eight hours old in the morning,
//! and a server that asked for two minutes got them. [`SleepAwareInstant`] is for the age of such
//! facts, and [`sleep`] and [`sleep_until`] are for waits that others set. How long this program
//! itself may work on something stays with `Instant`: a sleeping computer does no work.
//!
//! A wait notices a wake because the program runs [`watch_for_wakes`] once. Without it, a wait
//! goes on for as long as it had left when the computer fell asleep.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::LazyLock;
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

/// How often [`watch_for_wakes`] compares the clocks.
const LOOK_EVERY: Duration = Duration::from_secs(5);
/// How far apart the waits that a wake ends go on, so that a hundred chats don't all send at once.
const WAKE_GAP: Duration = Duration::from_millis(50);
/// The longest that a wait goes on for the sake of [`WAKE_GAP`].
const LONGEST_WAKE_SPREAD: Duration = Duration::from_secs(10);
/// A wait that ends this long after its time was held up by a sleep.
const LATE: Duration = Duration::from_secs(2);
/// The shortest sleep that counts as one for those who wait. The time server corrects the macOS
/// clock that goes on during a sleep, by a few seconds a day, and the other clock not, so a second
/// between them can come about without a sleep.
const SHORTEST_SLEEP: Duration = Duration::from_secs(2);

/// The last wake that [`watch_for_wakes`] noticed. Until the first one, it stands
/// for the moment at which the program first waited.
static LAST_WAKE: LazyLock<watch::Sender<Wake>> =
    LazyLock::new(|| watch::channel(Wake::noticed_now()).0);

/// One wake of the computer.
#[derive(Debug)]
pub struct Wake {
    noticed: Instant,
    /// How many waits that it ended have taken their turn.
    ended: AtomicU64,
}

impl Wake {
    fn noticed_now() -> Self {
        Self {
            noticed: Instant::now(),
            ended: AtomicU64::new(0),
        }
    }

    /// How long one more wait that this wake ended still waits for its turn. The turns follow the
    /// wake, so a wait that is given up and begun again doesn't have to queue for ever.
    fn turn(&self) -> Duration {
        let before = self.ended.fetch_add(1, Ordering::Relaxed);
        let turn = WAKE_GAP
            .saturating_mul(before.try_into().unwrap_or(u32::MAX))
            .min(LONGEST_WAKE_SPREAD);
        turn.saturating_sub(self.noticed.elapsed())
    }
}

/// A moment whose age counts the time that the computer slept since.
///
/// It is a type of its own so that it can't be compared with an `Instant` by accident. Windows'
/// `Instant` counts a sleep by itself, and there this is the same clock.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SleepAwareInstant {
    /// `Instant::now()` plus `slept`.
    at: Instant,
    /// How long the computer had slept by then.
    slept: Duration,
}

impl SleepAwareInstant {
    pub fn now() -> Self {
        let slept = slept_so_far();
        Self {
            at: Instant::now() + slept,
            slept,
        }
    }

    pub fn elapsed(&self) -> Duration {
        Self::now().saturating_duration_since(*self)
    }

    /// The time from `earlier` to this moment, or zero when `earlier` is the later one.
    pub fn saturating_duration_since(&self, earlier: Self) -> Duration {
        self.at.saturating_duration_since(earlier.at)
    }

    /// How long the computer has slept since this moment, in whole seconds. Always zero on
    /// Windows.
    pub fn slept(&self) -> Duration {
        slept_so_far().saturating_sub(self.slept)
    }
}

impl std::ops::Add<Duration> for SleepAwareInstant {
    type Output = Self;

    fn add(self, time: Duration) -> Self {
        Self {
            at: self.at + time,
            slept: self.slept,
        }
    }
}

/// The time since the computer started, its sleep included.
#[cfg(unix)]
fn since_boot() -> Duration {
    use rustix::time::{clock_gettime, ClockId};
    #[cfg(any(target_os = "linux", target_os = "android"))]
    const COUNTS_SLEEP: ClockId = ClockId::Boottime;
    // macOS' `CLOCK_MONOTONIC` goes on during a sleep, unlike the clock behind its `Instant`.
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    const COUNTS_SLEEP: ClockId = ClockId::Monotonic;
    let time = clock_gettime(COUNTS_SLEEP);
    Duration::new(
        u64::try_from(time.tv_sec).unwrap_or(0),
        u32::try_from(time.tv_nsec).unwrap_or(0),
    )
}

/// How long the computer has slept since this was first asked, in whole seconds: the two clocks
/// can't be read at the same moment, and a smaller difference would only be the time between.
fn slept_so_far() -> Duration {
    static SLEPT: AtomicU64 = AtomicU64::new(0);
    #[cfg(unix)]
    {
        static START: std::sync::OnceLock<(std::time::Instant, Duration)> =
            std::sync::OnceLock::new();
        // The order of the reads here and below matters: a thread that is held up between two of
        // them makes the sleep look shorter, never longer.
        let (awake, boot) = START.get_or_init(|| {
            let awake = std::time::Instant::now();
            (awake, since_boot())
        });
        let boot = since_boot().saturating_sub(*boot);
        let slept = boot.saturating_sub(awake.elapsed());
        SLEPT.fetch_max(slept.as_secs(), Ordering::Relaxed);
    }
    let slept = Duration::from_secs(SLEPT.load(Ordering::Relaxed));
    #[cfg(any(test, feature = "test-clock"))]
    let slept = slept + pretended_sleep();
    slept
}

/// Makes the code on this thread believe that the computer has just slept for `time`: the time of
/// day and every [`SleepAwareInstant`] move on, and `Instant` doesn't. Whole seconds only. A test
/// and everything it spawns on its own runtime share the thread, and other tests don't notice.
#[cfg(any(test, feature = "test-clock"))]
pub fn pretend_sleep(time: Duration) {
    PRETENDED.set(PRETENDED.get() + Duration::from_secs(time.as_secs()));
}

#[cfg(any(test, feature = "test-clock"))]
thread_local! {
    static PRETENDED: std::cell::Cell<Duration> = const { std::cell::Cell::new(Duration::ZERO) };
}

#[cfg(any(test, feature = "test-clock"))]
pub(super) fn pretended_sleep() -> Duration {
    PRETENDED.get()
}

/// Tells of each wake that [`watch_for_wakes`] notices from now on.
pub fn wakes() -> watch::Receiver<Wake> {
    LAST_WAKE.subscribe()
}

/// Notices when the computer has slept and tells everyone who waits. The program runs this once,
/// for as long as it lives. It reads two clocks every few seconds, and a timer of a sleeping
/// computer wakes nothing.
pub async fn watch_for_wakes() {
    let mut seen = slept_so_far();
    loop {
        let looked = Instant::now();
        tokio::time::sleep(LOOK_EVERY).await;
        let slept = slept_so_far();
        let mut asleep = slept.saturating_sub(seen);
        if cfg!(windows) {
            // Its `Instant` went on, so a look that comes much too late is the only sign of a real
            // sleep. One that a test pretends shows in `slept` here, too.
            asleep = asleep.max(looked.elapsed().saturating_sub(LOOK_EVERY * 2));
        }
        seen = slept;
        if asleep >= SHORTEST_SLEEP {
            tracing::info!(
                target: "lifecycle",
                slept_s = asleep.as_secs(),
                "the computer woke from a sleep"
            );
            LAST_WAKE.send_replace(Wake::noticed_now());
        }
    }
}

/// [`sleep_until`] the time that is `delay` from now.
pub async fn sleep(delay: Duration) {
    sleep_until(SleepAwareInstant::now() + delay).await;
}

/// Waits until `deadline`, the computer's sleep counted: a wait whose time passed meanwhile ends
/// soon after the wake. Waits that end so go on one after the other, a little apart.
pub async fn sleep_until(deadline: SleepAwareInstant) {
    let mut wakes = wakes();
    loop {
        let left = deadline.saturating_duration_since(SleepAwareInstant::now());
        tokio::select! {
            () = tokio::time::sleep(left) => break,
            _ = wakes.changed() => {}
        }
    }
    if deadline.elapsed() >= LATE {
        let turn = wakes.borrow().turn();
        if !turn.is_zero() {
            tokio::time::sleep(turn).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NIGHT: Duration = Duration::from_secs(8 * 60 * 60);

    /// The age counts the night, and what is measured with `Instant` doesn't. Without a sleep the
    /// two are the same, to the nanosecond.
    #[tokio::test(start_paused = true)]
    async fn an_age_counts_the_time_the_computer_slept() {
        let (moment, awake) = (SleepAwareInstant::now(), Instant::now());
        let day = crate::clock::epoch_millis().unwrap();
        tokio::time::advance(Duration::from_secs(3)).await;
        assert_eq!(moment.elapsed(), Duration::from_secs(3));
        assert_eq!(moment.slept(), Duration::ZERO);

        pretend_sleep(NIGHT);
        assert_eq!(moment.elapsed(), NIGHT + Duration::from_secs(3));
        assert_eq!(moment.slept(), NIGHT);
        assert_eq!(awake.elapsed(), Duration::from_secs(3));
        assert!(crate::clock::epoch_millis().unwrap() - day >= NIGHT.as_millis() as u64);
        assert!(moment + NIGHT < SleepAwareInstant::now());
        assert_eq!(SleepAwareInstant::now().slept(), Duration::ZERO);
    }

    /// A hundred waits that the night overtook end at the next look, one after the other, and one
    /// that the night didn't overtake waits only for what is left of its time.
    #[tokio::test(start_paused = true)]
    async fn a_wake_ends_the_waits_whose_time_has_come_one_after_the_other() {
        tokio::spawn(watch_for_wakes());
        let started = Instant::now();
        let waits: Vec<_> = (0..100)
            .map(|_| {
                tokio::spawn(async move {
                    sleep(Duration::from_secs(120)).await;
                    started.elapsed()
                })
            })
            .collect();
        let long = tokio::spawn(async move {
            sleep(NIGHT + Duration::from_secs(60)).await;
            started.elapsed()
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        pretend_sleep(NIGHT);

        let mut ends = Vec::new();
        for wait in waits {
            ends.push(wait.await.unwrap());
        }
        ends.sort();
        assert!(ends[0] < LOOK_EVERY + Duration::from_secs(1), "{ends:?}");
        assert!(ends[99] < LOOK_EVERY + LONGEST_WAKE_SPREAD, "{ends:?}");
        assert!(
            ends.windows(2)
                .all(|pair| pair[1] - pair[0] >= WAKE_GAP - Duration::from_millis(1)),
            "{ends:?}"
        );
        assert_eq!(long.await.unwrap().as_secs(), 60);
    }

    /// Nothing changes for a wait while the computer stays awake.
    #[tokio::test(start_paused = true)]
    async fn a_wait_without_a_sleep_takes_its_time() {
        tokio::spawn(watch_for_wakes());
        let started = Instant::now();
        sleep(Duration::from_secs(120)).await;
        assert!(started.elapsed() - Duration::from_secs(120) < Duration::from_millis(5));
    }
}
