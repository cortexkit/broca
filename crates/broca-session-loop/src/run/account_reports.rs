use super::ModelAttempt;
use broca_records::record::AuthSelection;

/// The run loop's account reports. Each names the record it reports by `event_id`, the
/// account history and the record's seq. The hooks must not block: a reporter queues the event
/// and returns. An attempt's record is appended without a sync unless the attempt failed,
/// so a reporter that needs durable records waits for the session to sync through `seq`.
pub trait AccountReports: Send + Sync {
    /// Future observations for this run name the admission stored by this refreeze.
    fn admission_replaced(&self, _selection: &AuthSelection) {}
    /// A fresh run's start, at `seq`, is durable. Not called on a resume, which writes no start.
    fn run_started(&self, event_id: &str, seq: u64);
    /// A provider attempt's record was appended at `seq`.
    fn attempt_recorded(&self, event_id: &str, seq: u64, attempt: &ModelAttempt);
    /// The same, with the selection the attempt was sent under: the run's account now, which
    /// after a move at a quota wall is the account it moved to. A reporter that names the
    /// attempt's credential and account to routing takes them from here, so every attempt names
    /// the account that served it however the reports before it fared. The default forwards to
    /// [`Self::attempt_recorded`].
    fn attempt_recorded_on(
        &self,
        event_id: &str,
        seq: u64,
        attempt: &ModelAttempt,
        _selection: Option<&AuthSelection>,
    ) {
        self.attempt_recorded(event_id, seq, attempt);
    }
    /// The attempt will be reported as a durable prepaid refusal before its continuation.
    fn prepaid_attempt_recorded(
        &self,
        event_id: &str,
        seq: u64,
        attempt: &ModelAttempt,
        selection: Option<&AuthSelection>,
    ) {
        self.attempt_recorded_on(event_id, seq, attempt, selection);
    }
    /// The run moved to the account `selection` names at a quota wall, and the record that
    /// says so, at `seq`, is durable. Reported once per move, before any attempt on that
    /// account. The default reports nothing.
    fn account_moved(&self, _event_id: &str, _seq: u64, _selection: &AuthSelection) {}

    /// Close a placement behind its attempt reports. False leaves an unused placement for the
    /// executor to release without a run finish.
    fn finish_admission(&self, _seq: u64, _selection: &AuthSelection) -> bool {
        false
    }

    /// Begin a separate placement for the same run, not another turn.
    fn model_admitted(&self, _seq: u64, _selection: &AuthSelection) {}
}
