//! Threads and Tokio runtimes whose threads are protected from other programs on Windows.
//!
//! On Windows, a thread created with the default security descriptor can be opened by any
//! program running as the same user, which can then suspend it, read or rewrite its registers,
//! or change who may open it. `subc_os::protect_current_thread` replaces that descriptor so that
//! only SYSTEM keeps those rights, and it has to run on the thread itself, before the thread
//! does any work. On macOS and Linux it does nothing.
//!
//! Every thread broca's production code starts goes through this module, so none is missed: a
//! unit test scans the production crates and fails on any thread spawn or runtime builder
//! outside this file. Threads that libraries or Windows start inside the process never pass
//! through here and stay unprotected.

use std::{io, thread};

/// Protects the calling thread, returning the operating system's error if Windows refuses.
pub fn protect_current_thread() -> io::Result<()> {
    subc_os::protect_current_thread()
}

/// Protects the calling thread, or ends the process when that fails.
///
/// A thread that could not be protected must not run any work, and the threads this runs on
/// have no caller left to tell, so it fails the way `ck-broca` fails on a fatal startup error:
/// the error goes to stderr and the process exits with status 1.
pub fn protect_current_thread_or_exit() {
    if let Err(error) = protect_current_thread() {
        let current = thread::current();
        let name = current.name().unwrap_or("unnamed");
        eprintln!("broca: cannot protect thread {name} from other programs: {error}");
        std::process::exit(1);
    }
}

/// Starts a thread like `std::thread::spawn`, protecting it before `work` runs.
pub fn spawn<F, T>(work: F) -> thread::JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    thread::spawn(move || {
        protect_current_thread_or_exit();
        work()
    })
}

/// Starts a named thread, protecting it before `work` runs. Fails only when the operating
/// system cannot create the thread.
pub fn spawn_named<F, T>(name: impl Into<String>, work: F) -> io::Result<thread::JoinHandle<T>>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    thread::Builder::new().name(name.into()).spawn(move || {
        protect_current_thread_or_exit();
        work()
    })
}

/// A Tokio multi-thread runtime builder that protects every worker and blocking-pool thread as
/// it starts. Don't set another `on_thread_start` on it: Tokio keeps only the last one, which
/// would drop the protection.
pub fn multi_thread_runtime() -> tokio::runtime::Builder {
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.on_thread_start(protect_current_thread_or_exit);
    builder
}

#[cfg(test)]
mod tests {
    #[test]
    fn helper_threads_run_their_work_under_the_given_name() {
        assert_eq!(super::spawn(|| 7).join().unwrap(), 7);
        let named = super::spawn_named("protected-probe", || {
            std::thread::current().name().map(str::to_owned)
        })
        .unwrap();
        assert_eq!(named.join().unwrap().as_deref(), Some("protected-probe"));
    }

    #[test]
    fn helper_runtime_runs_async_and_blocking_work() {
        let runtime = super::multi_thread_runtime()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let answer = runtime.block_on(async {
            tokio::task::spawn_blocking(|| super::protect_current_thread().map(|()| 42))
                .await
                .unwrap()
        });
        assert_eq!(answer.unwrap(), 42);
    }
}
