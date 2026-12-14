use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use broca_core::context::StoredRunEvent;
use broca_protocol::BindPrincipal;
use cortexkit_bus_naming::may_fetch_event_body;

use super::LineageKey;

pub(super) struct Caller<'a> {
    module: Option<&'a str>,
    kind: &'static str,
}

impl<'a> From<Option<&'a BindPrincipal>> for Caller<'a> {
    fn from(principal: Option<&'a BindPrincipal>) -> Self {
        let kind = match principal {
            Some(BindPrincipal::Reserved { module_id }) => {
                return Self {
                    module: Some(module_id),
                    kind: "reserved",
                };
            }
            Some(BindPrincipal::Direct) => "direct",
            Some(BindPrincipal::Unverified) => "unverified",
            Some(BindPrincipal::Unknown(_)) => "unknown",
            None => "none",
        };
        Self { module: None, kind }
    }
}

pub(super) enum Absence {
    NotStored,
    NonReservedCaller,
    ModuleNotListed(String),
    SubjectMissingAccountPrefix,
}

pub(super) fn authorize(
    event: Option<StoredRunEvent>,
    session: &LineageKey,
    caller: &Caller<'_>,
) -> Result<StoredRunEvent, Absence> {
    let event = event.ok_or(Absence::NotStored)?;
    if &event.owner == session {
        return Ok(event);
    }
    let module = caller.module.ok_or(Absence::NonReservedCaller)?;
    match event.account_relative_subject {
        Some(ref subject) if may_fetch_event_body(module, subject) => Ok(event),
        Some(subject) => Err(Absence::ModuleNotListed(subject)),
        None => Err(Absence::SubjectMissingAccountPrefix),
    }
}

const SUMMARY_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Eq, Hash, PartialEq)]
struct Bucket {
    module: Option<String>,
    principal_kind: &'static str,
    reason: &'static str,
}

struct Window {
    last_log: Instant,
    suppressed: u64,
}

#[derive(Default)]
pub(super) struct AbsenceLog(Mutex<HashMap<Bucket, Window>>);

impl AbsenceLog {
    pub(super) fn record(&self, caller: &Caller<'_>, absence: Absence, event_key: &str) {
        let (reason, subject) = match &absence {
            Absence::NotStored => ("not_stored", None),
            Absence::NonReservedCaller => ("non_reserved_caller", None),
            Absence::ModuleNotListed(subject) => ("module_not_listed", Some(subject.as_str())),
            Absence::SubjectMissingAccountPrefix => ("subject_missing_account_prefix", None),
        };
        if let Some(count) = self.admit(caller, reason, Instant::now()) {
            // Wire keys are 64 ASCII hex digits. Omit the prefix if a direct caller supplied
            // a key too short to show a prefix without exposing the entire key.
            let event_key_prefix = event_key.get(..12).filter(|_| event_key.len() > 12);
            tracing::info!(
                target: "run_event_fetch",
                reason,
                principal_kind = caller.kind,
                caller_module = caller.module,
                account_relative_subject = subject,
                event_key_prefix,
                count,
                "run.event.get returned absent"
            );
        }
    }

    // The next request after the interval reports the requests since the previous line,
    // including itself. No timer or idle summary is needed.
    fn admit(&self, caller: &Caller<'_>, reason: &'static str, now: Instant) -> Option<u64> {
        let bucket = Bucket {
            module: caller.module.map(str::to_owned),
            principal_kind: caller.kind,
            reason,
        };
        let mut windows = self.0.lock().unwrap_or_else(|error| error.into_inner());
        match windows.entry(bucket) {
            Entry::Vacant(slot) => {
                slot.insert(Window {
                    last_log: now,
                    suppressed: 0,
                });
                Some(1)
            }
            Entry::Occupied(mut slot) => {
                let window = slot.get_mut();
                window.suppressed = window.suppressed.saturating_add(1);
                if now.saturating_duration_since(window.last_log) < SUMMARY_INTERVAL {
                    return None;
                }
                window.last_log = now;
                Some(std::mem::take(&mut window.suppressed))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_event_absence_log_counts_repeats_once_per_minute_per_caller_and_reason() {
        let log = AbsenceLog::default();
        let astrocyte = BindPrincipal::Reserved {
            module_id: "astrocyte".into(),
        };
        let magic_context = BindPrincipal::Reserved {
            module_id: "magic-context".into(),
        };
        let caller = Caller::from(Some(&astrocyte));
        let start = Instant::now();
        let record =
            |seconds| log.admit(&caller, "not_stored", start + Duration::from_secs(seconds));
        assert_eq!(record(0), Some(1));
        assert_eq!(record(1), None);
        assert_eq!(record(59), None);
        assert_eq!(log.admit(&caller, "module_not_listed", start), Some(1));
        for other in [Some(&magic_context), Some(&BindPrincipal::Direct), None] {
            assert_eq!(
                log.admit(&Caller::from(other), "not_stored", start),
                Some(1)
            );
        }
        assert_eq!(record(60), Some(3));
        assert_eq!(record(119), None);
        assert_eq!(record(120), Some(2));
    }
}
