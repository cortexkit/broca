//! Where a phase's time goes: each thread adds up the time it spends in named steps, and a phase
//! over its budget logs what was added while it ran.
//!
//! A step inside another counts for itself only, so the steps of a phase never add up to more
//! than its time. A phase that waits for other tasks shares its threads with them, so a task
//! whose phases do that runs as [`accounted`], which gives it sums of its own that follow it
//! from thread to thread.

use std::cell::Cell;
use std::fmt::Write as _;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use broca_memory_relief::{thread_usage, ThreadUsage};

macro_rules! steps {
    ($($(#[$note:meta])* $step:ident = $name:literal,)*) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum Step {
            $($(#[$note])* $step,)*
        }

        const NAMES: &[&str] = &[$($name,)*];
    };
}

steps! {
    /// Waiting for the lock over the backend's head versions.
    FenceLock = "fence_lock",
    /// Waiting for the lock over the backend's open logs.
    LogLock = "log_lock",
    /// Waiting for the lock over the folders known to be durable.
    FolderLock = "folder_lock",
    /// Waiting for one of the few places for loading a stored session.
    ReadSlot = "read_slot",
    /// Asking for a file's metadata, or whether it exists.
    Lookup = "lookup",
    /// Listing a folder.
    List = "list",
    /// Opening or creating a file.
    Open = "file_open",
    Read = "read",
    Write = "write",
    FileSync = "file_sync",
    FolderSync = "folder_sync",
    Mkdir = "mkdir",
    Rename = "rename",
    Remove = "remove",
    /// Recording, in the state root's feature floor file, the storage formats about to be written,
    /// so a build that can't read them is never installed over them.
    FeatureFloor = "feature_floor",
    /// Reading the markers of expired sessions that were deleted at the session's address.
    ExpiryMarkers = "expiry_markers",
    /// Decoding a log and folding its records.
    Decode = "decode",
    /// Rebuilding a damaged log.
    Recovery = "recovery",
}

const STEPS: usize = NAMES.len();

#[derive(Clone, Copy)]
struct Sums {
    /// Whose sums these are: a thread's own, or an accounted task's.
    owner: u64,
    /// Which poll of the task is running, so usage read in one poll is never compared with
    /// another thread's.
    poll: u64,
    spent: [Duration; STEPS],
    all: Duration,
    /// How much of `all` the task spent suspended, in a wait that has a name.
    waited: Duration,
    /// The time between the task's polls.
    suspended: Duration,
}

impl Sums {
    fn new() -> Self {
        static OWNERS: AtomicU64 = AtomicU64::new(0);
        Self {
            owner: OWNERS.fetch_add(1, Relaxed),
            poll: 0,
            spent: [Duration::ZERO; STEPS],
            all: Duration::ZERO,
            waited: Duration::ZERO,
            suspended: Duration::ZERO,
        }
    }
}

thread_local! {
    static SUMS: Cell<Sums> = Cell::new(Sums::new());
}

fn change(edit: impl FnOnce(&mut Sums)) {
    // A thread that is ending has nothing left to report.
    let _ = SUMS.try_with(|cell| {
        let mut sums = cell.get();
        edit(&mut sums);
        cell.set(sums);
    });
}

fn all() -> Duration {
    SUMS.try_with(|cell| cell.get().all).unwrap_or_default()
}

/// Runs `work` as `step`: its time counts for the phases running on this thread.
pub fn step<T>(step: Step, work: impl FnOnce() -> T) -> T {
    struct Running {
        step: Step,
        started: Instant,
        before: Duration,
    }
    impl Drop for Running {
        fn drop(&mut self) {
            let elapsed = self.started.elapsed();
            change(|sums| {
                let inner = sums.all.saturating_sub(self.before);
                let own = elapsed.saturating_sub(inner);
                sums.spent[self.step as usize] += own;
                sums.all += own;
            });
        }
    }
    let _running = Running {
        step,
        before: all(),
        started: Instant::now(),
    };
    work()
}

/// Counts `elapsed`, for which the task was suspended, as `step`.
pub fn waited(step: Step, elapsed: Duration) {
    change(|sums| {
        sums.spent[step as usize] += elapsed;
        sums.all += elapsed;
        sums.waited += elapsed;
    });
}

/// `work` with sums of its own, for a task whose phases wait for other tasks.
pub fn accounted<F: Future>(work: F) -> Accounted<F> {
    Accounted {
        work: Box::pin(work),
        sums: Sums::new(),
        left: None,
    }
}

pub struct Accounted<F> {
    work: Pin<Box<F>>,
    sums: Sums,
    left: Option<Instant>,
}

impl<F: Future> Future for Accounted<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        /// Puts the thread's own sums back, also when the poll panics.
        struct Polling<'a> {
            task: &'a mut Sums,
            thread: Sums,
        }
        impl Drop for Polling<'_> {
            fn drop(&mut self) {
                *self.task = SUMS.replace(self.thread);
            }
        }
        let this = &mut *self;
        if let Some(left) = this.left.take() {
            this.sums.suspended += left.elapsed();
        }
        this.sums.poll += 1;
        let polling = Polling {
            thread: SUMS.replace(this.sums),
            task: &mut this.sums,
        };
        let polled = this.work.as_mut().poll(cx);
        drop(polling);
        this.left = Some(Instant::now());
        polled
    }
}

/// The sums and the thread's usage when a phase started or went on.
pub(super) struct Mark {
    sums: Sums,
    usage: Option<ThreadUsage>,
}

impl Mark {
    pub(super) fn now() -> Option<Self> {
        Some(Self {
            sums: SUMS.try_with(Cell::get).ok()?,
            usage: thread_usage(),
        })
    }
}

/// What a phase spent between its marks.
#[derive(Default)]
pub(super) struct Spent {
    steps: [Duration; STEPS],
    named: Duration,
    suspended: Duration,
    /// A phase that ended among another task's sums has none to compare with its own.
    unknown: bool,
    usage: Usage,
}

#[derive(Default)]
enum Usage {
    #[default]
    None,
    Known {
        cpu: Duration,
        major_faults: Option<u64>,
    },
    /// Suspended in between, so other tasks used the thread too.
    Unknown,
}

impl Spent {
    pub(super) fn add(&mut self, from: &Mark) {
        let Ok(to) = SUMS.try_with(Cell::get) else {
            self.unknown = true;
            return;
        };
        if to.owner != from.sums.owner {
            self.unknown = true;
            return;
        }
        for (total, (to, from)) in self
            .steps
            .iter_mut()
            .zip(to.spent.iter().zip(&from.sums.spent))
        {
            *total += *to - *from;
        }
        self.named += to.all - from.sums.all;
        self.suspended +=
            (to.suspended - from.sums.suspended).saturating_sub(to.waited - from.sums.waited);
        let used = (to.poll == from.sums.poll)
            .then(|| from.usage.zip(thread_usage()))
            .flatten();
        self.usage = match (std::mem::take(&mut self.usage), used) {
            (Usage::Unknown, _) | (_, None) => Usage::Unknown,
            (before, Some((from, to))) => {
                let (cpu, faults) = match before {
                    Usage::Known { cpu, major_faults } => (cpu, major_faults),
                    _ => (Duration::ZERO, Some(0)),
                };
                Usage::Known {
                    cpu: cpu + Duration::from_nanos(to.cpu_ns.saturating_sub(from.cpu_ns)),
                    major_faults: faults
                        .zip(to.major_faults.zip(from.major_faults))
                        .map(|(sum, (to, from))| sum + to.saturating_sub(from)),
                }
            }
        };
    }

    /// The steps that took a millisecond or more, longest first, as `name=ms`. `suspended` is
    /// the time the task waited for another one or for its turn, and `other` is what no step
    /// covers.
    pub(super) fn places(&self, elapsed: Duration) -> Option<String> {
        if self.unknown {
            return None;
        }
        let other = elapsed.saturating_sub(self.named + self.suspended);
        let mut places: Vec<_> = NAMES
            .iter()
            .copied()
            .zip(self.steps)
            .chain([("suspended", self.suspended), ("other", other)])
            .filter(|(_, time)| time.as_millis() > 0)
            .collect();
        places.sort_by_key(|(_, time)| std::cmp::Reverse(*time));
        let mut text = String::new();
        for (name, time) in places {
            let gap = if text.is_empty() { "" } else { " " };
            let _ = write!(text, "{gap}{name}={}", time.as_millis());
        }
        Some(text)
    }

    pub(super) fn cpu_ms(&self) -> Option<u64> {
        match &self.usage {
            Usage::Known { cpu, .. } => Some(cpu.as_millis() as u64),
            _ => None,
        }
    }

    pub(super) fn major_faults(&self) -> Option<u64> {
        match &self.usage {
            Usage::Known { major_faults, .. } => *major_faults,
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::task::Waker;

    use super::*;
    use crate::metrics::Phase;

    const LONG: Duration = Duration::from_millis(700);

    fn warnings(work: impl FnOnce()) -> Vec<broca_test_support::LogEvent> {
        let capture = broca_test_support::LogCapture::new();
        capture.in_scope(work);
        capture.events()
    }

    /// A phase that began [`LONG`] ago, among which `inside` spends its time.
    fn slow_open(inside: impl FnOnce()) {
        let mut timer = Phase::Open.start();
        inside();
        timer.started = Some(Instant::now() - LONG);
        timer.finish(Some("f65431d12b98e076"));
    }

    #[test]
    fn a_slow_phase_names_its_steps_longest_first_and_what_none_covers() {
        let events = warnings(|| {
            slow_open(|| {
                waited(Step::Mkdir, Duration::from_millis(20));
                waited(Step::FolderSync, Duration::from_millis(600));
            });
        });
        assert_eq!(events.len(), 1, "{events:?}");
        let spent = &events[0].fields["spent_ms"];
        let other = spent
            .strip_prefix("folder_sync=600 other=")
            .and_then(|rest| rest.strip_suffix(" mkdir=20"))
            .unwrap_or_else(|| panic!("{spent}"));
        assert!(
            (80..600).contains(&other.parse::<u64>().unwrap()),
            "{spent}"
        );
        if cfg!(any(windows, target_os = "macos", target_os = "linux")) {
            assert!(events[0].fields.contains_key("cpu_ms"), "{events:?}");
        }
    }

    #[test]
    fn a_step_counts_without_the_steps_inside_it() {
        let mark = Mark::now().unwrap();
        step(Step::Recovery, || {
            step(Step::Read, || std::thread::sleep(Duration::from_millis(20)));
        });
        let mut spent = Spent::default();
        spent.add(&mark);
        assert!(spent.steps[Step::Read as usize] >= Duration::from_millis(20));
        assert!(spent.steps[Step::Recovery as usize] < spent.steps[Step::Read as usize]);
        assert_eq!(spent.named, spent.steps.iter().sum::<Duration>());
    }

    /// Two tasks take turns on one thread, one inside a slow phase and one folder sync each.
    #[test]
    fn a_suspended_phase_reports_its_own_steps_and_the_time_it_was_suspended() {
        let mut cx = Context::from_waker(Waker::noop());
        let turn = || {
            let mut turns = 0;
            std::future::poll_fn(move |_| {
                turns += 1;
                if turns == 1 {
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            })
        };
        let events = warnings(|| {
            let mut slow = Box::pin(accounted(async {
                let mut timer = Phase::Open.start();
                timer.started = Some(Instant::now() - LONG);
                waited(Step::Rename, Duration::from_millis(30));
                turn().await;
                timer.finish(None);
            }));
            assert!(slow.as_mut().poll(&mut cx).is_pending());
            let mut other = Box::pin(accounted(async {
                waited(Step::FolderSync, Duration::from_millis(500));
                std::thread::sleep(Duration::from_millis(50));
            }));
            assert!(other.as_mut().poll(&mut cx).is_ready());
            assert!(slow.as_mut().poll(&mut cx).is_ready());
        });
        assert_eq!(events.len(), 1, "{events:?}");
        let fields = &events[0].fields;
        let spent = &fields["spent_ms"];
        assert!(spent.contains("rename=30"), "{spent}");
        assert!(spent.contains("suspended="), "{spent}");
        assert!(!spent.contains("folder_sync"), "{spent}");
        assert!(!fields.contains_key("cpu_ms"), "{fields:?}");
    }

    #[test]
    fn a_phase_that_ends_among_other_sums_names_no_step() {
        let events = warnings(|| {
            let started = std::thread::spawn(|| Phase::Open.start());
            let mut timer = started.join().unwrap();
            timer.started = Some(Instant::now() - LONG);
            timer.finish(None);
        });
        assert_eq!(events.len(), 1, "{events:?}");
        assert!(!events[0].fields.contains_key("spent_ms"), "{events:?}");
    }

    /// Every kind of system call that creating a session makes on disk is counted.
    #[test]
    fn creating_a_session_counts_each_kind_of_file_operation() {
        use crate::backend::{LocalBackend, SessionAddr};
        use crate::head::SessionTriple;
        use crate::keys::DeploymentKey;
        use crate::session::Session;

        let root = std::env::temp_dir().join(format!(
            "broca-steps-{}",
            crate::codec::hex(&crate::keys::random_id().0)
        ));
        let mark = Mark::now().unwrap();
        futures::executor::block_on(Session::create(
            LocalBackend::new(&root),
            SessionAddr("0123456789abcdef".into()),
            SessionTriple {
                project_root: "/project".into(),
                harness: "runner".into(),
                session: "chat".into(),
            },
            &DeploymentKey::new(1, &[7; 32]),
            false,
        ))
        .map(drop)
        .unwrap();
        let mut spent = Spent::default();
        spent.add(&mark);
        for step in [
            Step::Lookup,
            Step::Open,
            Step::Write,
            Step::FileSync,
            Step::FolderSync,
            Step::Mkdir,
            Step::Rename,
        ] {
            assert!(!spent.steps[step as usize].is_zero(), "{step:?}");
        }
        std::fs::remove_dir_all(root).unwrap();
    }
}
