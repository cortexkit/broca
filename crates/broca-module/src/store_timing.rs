//! Timings for work that blocks a store actor, and for replies that keep its callers waiting.

use std::time::Duration;
use tokio::time::Instant;

use crate::actor::LineageCmd;
use crate::store_import::StoreCommand;
use crate::store_reads::StoreReadRequest;

pub(crate) const SLOW_HOLD: Duration = Duration::from_secs(1);
const SLOW_REPLY: Duration = Duration::from_secs(5);

pub(crate) fn millis(elapsed: Duration) -> u64 {
    elapsed.as_millis() as u64
}

pub(crate) fn actor_hold(
    address: &str,
    kind: &'static str,
    started: Instant,
    queued: impl FnOnce() -> usize,
) {
    let elapsed = started.elapsed();
    if elapsed > SLOW_HOLD {
        tracing::warn!(target: "broca.store_actor", session_address = address, kind,
            hold_ms = millis(elapsed), queued_commands = queued(), "slow store actor hold");
    }
}

/// Time from handing the command to the actor through its reply, including time waiting for
/// mailbox space or a delayed reply (such as an apply_view parked for the compaction state).
/// Any read of stored history after the actor's reply is outside this timing.
pub(crate) fn reply_wait(
    key: &broca_protocol::BindIdentity,
    operation: &'static str,
    sent: Instant,
) {
    let elapsed = sent.elapsed();
    if elapsed > SLOW_REPLY {
        tracing::warn!(target: "broca.store_actor", session_address = %broca_core::session_addr(key),
            operation, wait_ms = millis(elapsed), "slow store actor reply");
    }
}

pub(crate) fn store_operation(command: &StoreCommand) -> &'static str {
    match command {
        StoreCommand::Import(_) => "session.import",
        StoreCommand::MoveIn(_) => "harness_move.import",
        StoreCommand::InstallView(_) => "session.install_view",
        StoreCommand::ApplyView(_) => "session.apply_view",
        StoreCommand::RecordExport(_) => "harness_move.export",
        StoreCommand::ReleasePackage(_) => "harness_move.release_package",
    }
}

/// Names only caller-facing reads. Internal reads and actor housekeeping don't have a public
/// caller waiting for their reply. The method inside a compaction request is never logged raw.
pub(crate) fn read_operation(request: &StoreReadRequest) -> Option<&'static str> {
    use StoreReadRequest::*;
    match request {
        AuthorizationOwnership
        | AuthorizationChecks
        | AuthorizationRead(_)
        | LinkedScope
        | AuthorizationSubmissionSender(_)
        | PlanChange { .. }
        | PlanIdentities
        | TagLocation(_)
        | WritingView { .. }
        | RequestShowed { .. }
        | OutputRefNamespace
        | RunManifest(_)
        | HeldCalls { .. }
        | UploadLink(_)
        | DurableView(_) => None,
        Compaction { method, .. } => match method.as_str() {
            "session.entries" => Some("session.entries"),
            "session.applied_view" => Some("session.applied_view"),
            "session.history" => Some("session.history"),
            _ => Some("compaction"),
        },
        RunAdmission(_)
        | RunStatus(_)
        | RunStatusReply(_)
        | RunResult(_)
        | RunToolCalls(_)
        | SendStatus { .. }
        | Head
        | ModelChangeCosts(..)
        | Page(_)
        | Entries { .. }
        | HistoryHead { .. }
        | Media { .. }
        | Baseline
        | PlanView => Some(request.name()),
    }
}

/// Static variant names rather than Debug output, which would expose command payloads.
pub(crate) fn command_kind(command: &LineageCmd) -> &'static str {
    use LineageCmd::*;
    match command {
        ObserveOwnerPayer { .. } => "ObserveOwnerPayer",
        CutLock { .. } => "CutLock",
        RepairRetention { .. } => "RepairRetention",
        ResumeRestart { .. } => "ResumeRestart",
        ResumeHeld { .. } => "ResumeHeld",
        AcceptHeldResult { .. } => "AcceptHeldResult",
        SettleLateResult { .. } => "SettleLateResult",
        HarnessMove { .. } => "HarnessMove",
        Send { .. } | SendWithFirstPayer { .. } => "Send",
        Import { .. } => "Import",
        Store { command, .. } => match command {
            StoreCommand::Import(_) => "Store::Import",
            StoreCommand::MoveIn(_) => "Store::MoveIn",
            StoreCommand::InstallView(_) => "Store::InstallView",
            StoreCommand::ApplyView(_) => "Store::ApplyView",
            StoreCommand::RecordExport(_) => "Store::RecordExport",
            StoreCommand::ReleasePackage(_) => "Store::ReleasePackage",
        },
        StoreRead { request, .. } => read_kind(request),
        HeadAfterStart { .. } => "HeadAfterStart",
        Cancel { .. } => "Cancel",
        CancelFrom { .. } => "CancelFrom",
        StopAll(_) => "StopAll",
        Retract { .. } => "Retract",
        Promote { .. } => "Promote",
        SessionAdopt { .. } => "SessionAdopt",
        SessionRefresh { .. } => "SessionRefresh",
        SessionRefreshPolicy { .. } => "SessionRefreshPolicy",
        SessionFlushPrefix { .. } => "SessionFlushPrefix",
        Release { .. } => "Release",
        Status { .. } => "Status",
        MemoryReport { .. } => "MemoryReport",
        RunState { .. } => "RunState",
        Subscribe { .. } => "Subscribe",
        Warm { .. } => "Warm",
        CompactionChanged { .. } => "CompactionChanged",
        ApplyCompaction { .. } => "ApplyCompaction",
        CompactionV2 { .. } => "CompactionV2",
        #[cfg(test)]
        PanicInActor => "PanicInActor",
    }
}

fn read_kind(request: &StoreReadRequest) -> &'static str {
    use StoreReadRequest::*;
    match request {
        RunAdmission(_) => "StoreRead::RunAdmission",
        RunStatus(_) => "StoreRead::RunStatus",
        RunStatusReply(_) => "StoreRead::RunStatusReply",
        RunResult(_) => "StoreRead::RunResult",
        RunToolCalls(_) => "StoreRead::RunToolCalls",
        SendStatus { .. } => "StoreRead::SendStatus",
        Head => "StoreRead::Head",
        ModelChangeCosts(..) => "StoreRead::ModelChangeCosts",
        Page(_) => "StoreRead::Page",
        Entries { .. } => "StoreRead::Entries",
        AuthorizationOwnership => "StoreRead::AuthorizationOwnership",
        AuthorizationChecks => "StoreRead::AuthorizationChecks",
        LinkedScope => "StoreRead::LinkedScope",
        AuthorizationRead(_) => "StoreRead::AuthorizationRead",
        AuthorizationSubmissionSender(_) => "StoreRead::AuthorizationSubmissionSender",
        Compaction { .. } => "StoreRead::Compaction",
        HistoryHead { .. } => "StoreRead::HistoryHead",
        Media { .. } => "StoreRead::Media",
        UploadLink(_) => "StoreRead::UploadLink",
        TagLocation(_) => "StoreRead::TagLocation",
        WritingView { .. } => "StoreRead::WritingView",
        RequestShowed { .. } => "StoreRead::RequestShowed",
        OutputRefNamespace => "StoreRead::OutputRefNamespace",
        RunManifest(_) => "StoreRead::RunManifest",
        PlanChange { .. } => "StoreRead::PlanChange",
        PlanIdentities => "StoreRead::PlanIdentities",
        Baseline => "StoreRead::Baseline",
        PlanView => "StoreRead::PlanView",
        HeldCalls { .. } => "StoreRead::HeldCalls",
        DurableView(_) => "StoreRead::DurableView",
    }
}

pub(crate) fn run_request_kind(request: &broca_session_loop::shared::Request) -> &'static str {
    use broca_session_loop::shared::Request::*;
    match request {
        Append { .. } => "RunRequest::Append",
        Hold { .. } => "RunRequest::Hold",
        WriterSnapshot { .. } => "RunRequest::WriterSnapshot",
        ArmPayer { .. } => "RunRequest::ArmPayer",
        PayerDecision(_) => "RunRequest::PayerDecision",
        RequireCycleGuidance { .. } => "RunRequest::RequireCycleGuidance",
        RequirePersistentReasoning { .. } => "RunRequest::RequirePersistentReasoning",
        RequireChatArrivalOrder { .. } => "RunRequest::RequireChatArrivalOrder",
        CaughtUp { .. } => "RunRequest::CaughtUp",
        SendRecords { .. } => "RunRequest::SendRecords",
        AnswerEvidence { .. } => "RunRequest::AnswerEvidence",
        OpenLogRecords { .. } => "RunRequest::OpenLogRecords",
        ResponsesReasoningRemovals { .. } => "RunRequest::ResponsesReasoningRemovals",
        CutRecords { .. } => "RunRequest::CutRecords",
        NewestAnsweredStep { .. } => "RunRequest::NewestAnsweredStep",
        KeySearchRows { .. } => "RunRequest::KeySearchRows",
        ApplyMayEraseNotes { .. } => "RunRequest::ApplyMayEraseNotes",
        RunHasAttempt { .. } => "RunRequest::RunHasAttempt",
        SigningConfig { .. } => "RunRequest::SigningConfig",
        OpenRunTail { .. } => "RunRequest::OpenRunTail",
        NewestPause { .. } => "RunRequest::NewestPause",
        LogBefore { .. } => "RunRequest::LogBefore",
        AcceptedSend { .. } => "RunRequest::AcceptedSend",
        RidingRefresh { .. } => "RunRequest::RidingRefresh",
        CommitRidingRefresh { .. } => "RunRequest::CommitRidingRefresh",
        RunStart { .. } => "RunRequest::RunStart",
        RunStarts { .. } => "RunRequest::RunStarts",
        MidRunApplies { .. } => "RunRequest::MidRunApplies",
        ToolIntent { .. } => "RunRequest::ToolIntent",
        EntryByMid { .. } => "RunRequest::EntryByMid",
        EntryAt { .. } => "RunRequest::EntryAt",
        MovedThrough { .. } => "RunRequest::MovedThrough",
        InEarlierPart { .. } => "RunRequest::InEarlierPart",
        EntriesByMid { .. } => "RunRequest::EntriesByMid",
        EntriesBetween { .. } => "RunRequest::EntriesBetween",
        SealedDerived { .. } => "RunRequest::SealedDerived",
        KeepSealedDerived { .. } => "RunRequest::KeepSealedDerived",
        Enrollment { .. } => "RunRequest::Enrollment",
        PutEnrollment { .. } => "RunRequest::PutEnrollment",
        WindowMessageWhole { .. } => "RunRequest::WindowMessageWhole",
        WindowMessagesWhole { .. } => "RunRequest::WindowMessagesWhole",
        Release { .. } => "RunRequest::Release",
        Seal { .. } => "RunRequest::Seal",
        ModelSending { .. } => "RunRequest::ModelSending",
        ModelBudget { .. } => "RunRequest::ModelBudget",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn reply_wait_timing_logs_once_over_five_seconds() {
        let key = broca_protocol::BindIdentity::new(
            "/private-project",
            "private-harness",
            "private-session",
        );
        let operation = read_operation(&StoreReadRequest::Head).unwrap();
        let (_, events) = broca_test_support::capture_logs(async {
            for ms in [5_000, 5_001] {
                let sent = Instant::now();
                tokio::time::advance(Duration::from_millis(ms)).await;
                reply_wait(&key, operation, sent);
            }
        })
        .await;
        assert_eq!(events.len(), 1, "{events:?}");
        let reply = &events[0];
        assert_eq!(reply.level, tracing::Level::WARN);
        assert_eq!(reply.message(), "slow store actor reply");
        assert_eq!(
            reply.fields["session_address"],
            broca_core::session_addr(&key)
        );
        assert_eq!(reply.fields["operation"], "session.head");
        assert_eq!(reply.fields["wait_ms"], "5001");
        assert!(reply
            .fields
            .values()
            .all(|value| !value.contains("private-")));
    }
}
