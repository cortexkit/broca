//! The accounts that refused a step, and which of them a run may move to again.

use broca_records::account_identity::same_account;
use broca_session_store::record::{Attempt, Record};
use serde_json::Value;

/// One refusal of a step by an account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    pub account: String,
    pub cause: RefusalCause,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefusalCause {
    /// The account had spent its usage window. It can open again within the step, when a saved
    /// reset is used for it.
    UsageLimit,
    /// The account needs sign-in, or the run left it before it refused anything (a resume that
    /// routing gave another account).
    SignedOut,
}

impl Refusal {
    pub fn usage_limit(account: impl Into<String>) -> Self {
        Self {
            account: account.into(),
            cause: RefusalCause::UsageLimit,
        }
    }

    pub fn signed_out(account: impl Into<String>) -> Self {
        Self {
            account: account.into(),
            cause: RefusalCause::SignedOut,
        }
    }
}

/// Whether the step can't move to an account, of which `is_it` recognises every spelling.
///
/// At a usage limit an account that refused the step once may be taken once more: routing offers
/// it only when it has seen the account open again. One that refused twice is not taken, so a
/// step ends even if routing keeps offering an account that has no room. An account that needed
/// sign-in is never taken again. For a run that lost its sign-in (`at_usage_limit` is false),
/// one refusal of any kind is enough.
pub(super) fn exclude(
    refusals: &[Refusal],
    at_usage_limit: bool,
    is_it: impl Fn(&str) -> bool,
) -> bool {
    let mut times = 0;
    refusals
        .iter()
        .filter(|refusal| is_it(&refusal.account))
        .any(|refusal| {
            times += 1;
            !at_usage_limit || refusal.cause == RefusalCause::SignedOut || times >= 2
        })
}

/// The refusals of step `step_id` that `records` hold, oldest first: every usage limit the step
/// met, one entry each, and every account it left for another reason. A resume doesn't erase
/// them.
///
/// An attempt's record doesn't always say that its failure was a usage limit. A provider's 429
/// also covers a short overload, which the transport retries at once. So such a failure counts
/// only when the step stopped there: when a move, a pause or a resume follows it before another
/// attempt. The caller adds the refusal it is just handling, whose attempt nothing follows yet.
pub fn refused_in_step(records: &[(u64, Record)], run_id: &str, step_id: u64) -> Vec<Refusal> {
    use broca_session_store::fold::operations::RecordedSettings;
    let mut read = Reading::default();
    let mut settings: Option<RecordedSettings> = None;
    for (seq, record) in records {
        let changed = settings
            .as_mut()
            .is_some_and(|settings| settings.observe(*seq, record));
        match record {
            Record::RunStart(start) if start.run_id == run_id => {
                settings = Some(RecordedSettings::new(*seq, start));
                read = Reading {
                    account: start.auth_selection.as_ref().and_then(account_of),
                    step: 1,
                    ..Reading::default()
                };
            }
            Record::ModelChange(_) if changed => {
                read.stopped(step_id);
                read.limit_was_last = false;
                if let Some(entry) = settings.as_ref().and_then(|settings| settings.at(*seq)) {
                    read.account = entry
                        .refrozen_auth
                        .as_ref()
                        .or(entry.start.auth_selection.as_ref())
                        .and_then(account_of);
                }
            }
            Record::StepStart(start) if start.run_id == run_id => read.enter(start.step_id),
            Record::StepEnd(end) if end.run_id == run_id => {
                read.enter(end.step_id.saturating_add(1))
            }
            Record::Attempt(attempt) if attempt.run_id == run_id && attempt.is_cut() => {
                read.enter(attempt.step_id);
                if let Some(account) = &attempt.served_account_ref {
                    read.account = Some(account.clone());
                }
                if names_a_usage_limit(attempt) {
                    read.refused(step_id, RefusalCause::UsageLimit);
                } else {
                    read.open_failure = may_be_a_usage_limit(attempt);
                }
            }
            Record::Pause(pause) if pause.run_id == run_id => {
                read.stopped(step_id);
                if pause.reason == broca_protocol::PauseReason::AuthRequired {
                    read.limit_was_last = false;
                }
            }
            Record::Resumed(resumed) if resumed.run_id == run_id => {
                read.stopped(step_id);
                read.limit_was_last = false;
            }
            Record::AuthRefrozen(refrozen) if refrozen.run_id == run_id => {
                let next = account_of(&refrozen.auth_selection);
                read.stopped(step_id);
                let left = match (&read.account, &next) {
                    (Some(left), Some(next)) => !same_account(left, next),
                    (Some(_), None) => true,
                    (None, _) => false,
                };
                // A move away at a usage limit was counted with its attempt.
                if left && !read.limit_was_last {
                    read.refused(step_id, RefusalCause::SignedOut);
                }
                read.account = next;
                read.limit_was_last = false;
            }
            _ => {}
        }
    }
    read.refusals
}

/// Where the reading of a run's records stands.
#[derive(Default)]
struct Reading {
    refusals: Vec<Refusal>,
    /// The account the run sends on.
    account: Option<String>,
    step: u64,
    /// The newest attempt failed in a way that is a usage limit if the step stopped there.
    open_failure: bool,
    /// The newest attempt was refused for the account's usage limit, and the run hasn't gone on
    /// or asked for a sign-in since.
    limit_was_last: bool,
}

impl Reading {
    fn enter(&mut self, step: u64) {
        self.step = step;
        self.open_failure = false;
        self.limit_was_last = false;
    }

    /// The step went no further than its newest attempt.
    fn stopped(&mut self, step_id: u64) {
        if std::mem::take(&mut self.open_failure) {
            self.refused(step_id, RefusalCause::UsageLimit);
        }
    }

    fn refused(&mut self, step_id: u64, cause: RefusalCause) {
        self.limit_was_last = cause == RefusalCause::UsageLimit;
        if self.step != step_id {
            return;
        }
        if let Some(account) = self.account.clone() {
            let refusal = Refusal { account, cause };
            // Each usage limit counts; a lost sign-in counts once.
            if cause == RefusalCause::UsageLimit || !self.refusals.contains(&refusal) {
                self.refusals.push(refusal);
            }
        }
    }
}

fn account_of(selection: &Value) -> Option<String> {
    selection
        .get("account_ref")
        .and_then(Value::as_str)
        .map(str::to_owned)
}

/// Whether the attempt's record says itself that the provider refused it for the account's
/// limit, as it does for a run that agreed to a timed pause.
fn names_a_usage_limit(attempt: &Attempt) -> bool {
    attempt.billing.as_ref().is_some_and(|billing| {
        billing
            .parse()
            .get("account_limit_disposition")
            .is_some_and(|disposition| !disposition.is_null())
    })
}

fn may_be_a_usage_limit(attempt: &Attempt) -> bool {
    matches!(attempt.outcome.as_str(), "http_error" | "provider_error")
        && attempt.http_status.is_none_or(|status| status == 429)
}
