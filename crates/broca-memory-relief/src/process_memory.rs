/// The current process memory and its lifetime high-water mark, both in bytes.
/// macOS reports physical footprint; Linux reports resident set size.
#[derive(Clone, Copy, Debug)]
pub struct ProcessMemory {
    pub footprint_bytes: u64,
    pub peak_bytes: u64,
}

/// Read process memory accounting, or return `None` if it isn't available.
pub fn process_memory() -> Option<ProcessMemory> {
    platform::sample()
}

#[cfg(target_os = "macos")]
#[allow(unsafe_code)]
mod platform {
    use super::ProcessMemory;

    const TASK_VM_INFO: u32 = 22;
    const KERN_SUCCESS: i32 = 0;

    // The rev3 prefix of task_vm_info_data_t in <mach/task_info.h>. Rev3 is the
    // first revision with the footprint peak; Mach negotiates the revision by word count.
    #[repr(C, packed(4))]
    #[derive(Default)]
    struct TaskVmInfoRev3 {
        before_footprint: [u64; 18],
        phys_footprint: u64,
        min_and_max_address: [u64; 2],
        ledger_phys_footprint_peak: i64,
        remaining_ledgers: [i64; 20],
    }

    extern "C" {
        static mach_task_self_: u32;
        fn task_info(task: u32, flavor: u32, info: *mut i32, count: *mut u32) -> i32;
    }

    pub(super) fn sample() -> Option<ProcessMemory> {
        const REV3_WORDS: u32 = (std::mem::size_of::<TaskVmInfoRev3>() / 4) as u32;
        let mut info = TaskVmInfoRev3::default();
        let mut count = REV3_WORDS;
        // SAFETY: mach_task_self_ is the process's own task port. The buffer is aligned
        // for Mach's 32-bit words and writable for the supplied count.
        let result = unsafe {
            task_info(
                mach_task_self_,
                TASK_VM_INFO,
                std::ptr::from_mut(&mut info).cast(),
                &mut count,
            )
        };
        if result != KERN_SUCCESS || count < REV3_WORDS {
            return None;
        }
        Some(ProcessMemory {
            footprint_bytes: info.phys_footprint,
            peak_bytes: u64::try_from(info.ledger_phys_footprint_peak).ok()?,
        })
    }
}

#[cfg(target_os = "linux")]
mod platform {
    use std::{fs::File, io::Read};

    use super::ProcessMemory;

    pub(super) fn sample() -> Option<ProcessMemory> {
        let mut status = File::open("/proc/self/status").ok()?;
        let mut chunk = [0; 2048];
        let mut line = [0; 64];
        let mut len = 0;
        let mut peak = None;
        loop {
            let n = status.read(&mut chunk).ok()?;
            if n == 0 {
                return None;
            }
            for &byte in &chunk[..n] {
                if byte == b'\n' {
                    // Skip oversized fields (e.g. supplementary groups); memory lines are short.
                    if let Some(line) = line.get(..len) {
                        if let Some(value) = line.strip_prefix(b"VmHWM:") {
                            peak = kilobytes(value);
                        } else if let Some(value) = line.strip_prefix(b"VmRSS:") {
                            // The kernel emits VmHWM immediately before VmRSS.
                            return Some(ProcessMemory {
                                footprint_bytes: kilobytes(value)?,
                                peak_bytes: peak?,
                            });
                        }
                    }
                    len = 0;
                } else if len <= line.len() {
                    if let Some(slot) = line.get_mut(len) {
                        *slot = byte;
                    }
                    len += 1;
                }
            }
        }
    }

    fn kilobytes(value: &[u8]) -> Option<u64> {
        let mut words = std::str::from_utf8(value).ok()?.split_ascii_whitespace();
        let kib = words.next()?.parse::<u64>().ok()?;
        (words.next()? == "kB").then_some(())?;
        kib.checked_mul(1024)
    }
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
mod platform {
    pub(super) fn sample() -> Option<super::ProcessMemory> {
        None
    }
}
