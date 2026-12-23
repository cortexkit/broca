/// What the calling thread has used so far. The difference between two readings on one thread
/// tells computing apart from waiting, and waiting for memory apart from waiting for a file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ThreadUsage {
    /// Processor time of this thread, in user and system mode.
    pub cpu_ns: u64,
    /// Page faults that had to read from disk. Linux counts this thread's; macOS counts the
    /// whole process's, as it keeps no count per thread. `None` where the system reports none.
    pub major_faults: Option<u64>,
}

/// Reads the calling thread's usage, or returns `None` where the system doesn't report it.
pub fn thread_usage() -> Option<ThreadUsage> {
    platform::sample()
}

#[cfg(all(
    any(target_os = "macos", target_os = "linux"),
    target_pointer_width = "64"
))]
#[allow(unsafe_code)]
mod platform {
    use super::ThreadUsage;
    use std::ffi::{c_int, c_long};

    /// `struct rusage` of <sys/resource.h>. Each `timeval` takes 16 bytes on both systems:
    /// seconds in 8, then microseconds in 8 on Linux, and in 4 and padding on macOS.
    #[repr(C)]
    #[derive(Default)]
    struct Rusage {
        times: [i64; 4],
        maxrss: c_long,
        ixrss: c_long,
        idrss: c_long,
        isrss: c_long,
        minflt: c_long,
        majflt: c_long,
        rest: [c_long; 8],
    }

    #[repr(C)]
    #[derive(Default)]
    struct Timespec {
        seconds: i64,
        nanoseconds: c_long,
    }

    #[cfg(target_os = "macos")]
    const RUSAGE_WHO: c_int = 0; // RUSAGE_SELF
    #[cfg(target_os = "macos")]
    const CLOCK_THREAD_CPUTIME_ID: c_int = 16;
    #[cfg(target_os = "linux")]
    const RUSAGE_WHO: c_int = 1; // RUSAGE_THREAD
    #[cfg(target_os = "linux")]
    const CLOCK_THREAD_CPUTIME_ID: c_int = 3;

    extern "C" {
        fn getrusage(who: c_int, usage: *mut Rusage) -> c_int;
        fn clock_gettime(clock: c_int, time: *mut Timespec) -> c_int;
    }

    pub(super) fn sample() -> Option<ThreadUsage> {
        let mut time = Timespec::default();
        let mut usage = Rusage::default();
        // SAFETY: both structures have the C layout and are writable for the whole call.
        let read = unsafe {
            clock_gettime(CLOCK_THREAD_CPUTIME_ID, &mut time) == 0
                && getrusage(RUSAGE_WHO, &mut usage) == 0
        };
        read.then(|| ThreadUsage {
            cpu_ns: (time.seconds as u64) * 1_000_000_000 + time.nanoseconds as u64,
            major_faults: u64::try_from(usage.majflt).ok(),
        })
    }
}

#[cfg(windows)]
#[allow(unsafe_code)]
mod platform {
    use super::ThreadUsage;
    use std::ffi::c_void;

    /// A count of 100 ns units, as `FILETIME` holds it.
    #[repr(C)]
    #[derive(Default)]
    struct FileTime {
        low: u32,
        high: u32,
    }

    impl FileTime {
        fn nanoseconds(&self) -> u64 {
            ((u64::from(self.high) << 32) | u64::from(self.low)) * 100
        }
    }

    #[link(name = "kernel32")]
    extern "system" {
        fn GetCurrentThread() -> *mut c_void;
        fn GetThreadTimes(
            thread: *mut c_void,
            created: *mut FileTime,
            exited: *mut FileTime,
            kernel: *mut FileTime,
            user: *mut FileTime,
        ) -> i32;
    }

    pub(super) fn sample() -> Option<ThreadUsage> {
        let [mut created, mut exited, mut kernel, mut user] =
            std::array::from_fn(|_| FileTime::default());
        // SAFETY: the pseudo handle always names the calling thread, and each structure is
        // writable for the whole call.
        let read = unsafe {
            GetThreadTimes(
                GetCurrentThread(),
                &mut created,
                &mut exited,
                &mut kernel,
                &mut user,
            )
        } != 0;
        read.then(|| ThreadUsage {
            cpu_ns: kernel.nanoseconds() + user.nanoseconds(),
            major_faults: None,
        })
    }
}

#[cfg(not(any(
    windows,
    all(
        any(target_os = "macos", target_os = "linux"),
        target_pointer_width = "64"
    )
)))]
mod platform {
    pub(super) fn sample() -> Option<super::ThreadUsage> {
        None
    }
}

#[cfg(all(test, any(target_os = "macos", target_os = "linux", windows)))]
mod tests {
    use super::thread_usage;

    #[test]
    fn computing_counts_and_blocking_does_not() {
        let cpu = || thread_usage().unwrap().cpu_ns;
        let before = cpu();
        let mut value = 1u64;
        // Bounded by the clock it reads: a clock that stood still would never end this loop.
        while cpu() - before < 40_000_000 {
            for _ in 0..100_000 {
                value = std::hint::black_box(value.wrapping_mul(31).wrapping_add(7));
            }
        }
        let computed = cpu();
        let blocked = std::time::Duration::from_millis(200);
        std::thread::sleep(blocked);
        assert!(u128::from(cpu() - computed) < blocked.as_nanos() / 2);
    }
}
