//! The sessions of `llm_complete` calls. Each call runs its one send in a session of its own, which
//! only that call reads, and somebody waits for its answer. So such a session starts its run also
//! while the module finishes its work before a restart, as a model call without a session does,
//! where every other session leaves a new run to the next process.

use broca_protocol::{session::UNSCOPED_SESSION_ROOT, BindIdentity};

const HARNESS: &str = "broca";
const NAME: &str = "llm-complete:";

/// The session of the call `key`, first admitted at `admitted_at` (milliseconds). `turn` counts the
/// sessions of the call before this one.
pub fn completion_session(key: &str, admitted_at: i64, turn: u64) -> BindIdentity {
    BindIdentity::new(
        UNSCOPED_SESSION_ROOT,
        HARNESS,
        format!("{NAME}{key}:{admitted_at}:{turn}"),
    )
}

/// A tool completion has a caller waiting for the result, but cannot wait for a spending card.
/// A one-shot worker in an ordinary session can, so its lifetime is not enough to decide this.
pub fn is_completion_session(session: &BindIdentity) -> bool {
    session.project_root.as_os_str() == std::ffi::OsStr::new(UNSCOPED_SESSION_ROOT)
        && session.harness == HARNESS
        && session.session.starts_with(NAME)
}
