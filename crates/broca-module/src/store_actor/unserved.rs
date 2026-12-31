//! The answers to commands that an actor doesn't serve: because its session is closing, or because
//! this storage has nothing for them.

use super::*;

/// Answers a command that raced the session's close: the caller re-routes through the registry
/// and reaches the reopened session.
pub(super) fn reopen(command: LineageCmd) {
    const CLOSING: &str = "session actor is closing";
    match command {
        LineageCmd::ObserveOwnerPayer { reply, .. } => {
            let _ = reply.send(crate::session_cmd::OwnerPayerReply::Closed);
        }
        LineageCmd::RepairRetention { reply } => {
            let _ = reply.send(Err(CLOSING.into()));
        }
        LineageCmd::ResumeRestart { reply } => {
            let _ = reply.send(Err(CLOSING.into()));
        }
        // The registry can route another resume to a fresh actor.
        LineageCmd::ResumeHeld { reply } => drop(reply),
        LineageCmd::AcceptHeldResult { reply, .. } => drop(reply),
        LineageCmd::SettleLateResult { reply, .. } => drop(reply),
        LineageCmd::HarnessMove { reply, .. } => {
            let _ = reply.send(None);
        }
        LineageCmd::Send { reply, .. } | LineageCmd::SendWithFirstPayer { reply, .. } => {
            let _ = reply.send(SendOutcome::Reopen);
        }
        LineageCmd::Import { reply, .. } => {
            let _ = reply.send(crate::actor::ImportOutcome::Reopen);
        }
        LineageCmd::Store { reply, .. } => {
            let _ = reply.send(crate::store_import::StoreOutcome::Reopen);
        }
        LineageCmd::StoreRead { reply, .. } | LineageCmd::HeadAfterStart { reply } => {
            let _ = reply.send(crate::store_reads::StoreReadOutcome::Reopen);
        }
        LineageCmd::Cancel { reply, .. } | LineageCmd::CancelFrom { reply, .. } => {
            let _ = reply.send(CancelOutcome::Reopen);
        }
        LineageCmd::Retract { reply, .. } => {
            let _ = reply.send(RetractOutcome::Reopen);
        }
        LineageCmd::StopAll(ask) => drop(ask),
        LineageCmd::SessionAdopt { reply, .. } => drop(reply),
        LineageCmd::Promote { reply, .. } => drop(reply),
        LineageCmd::SessionRefresh { reply, .. } => {
            let _ = reply.send(crate::actor::SessionRefreshOutcome::Reopen);
        }
        LineageCmd::SessionRefreshPolicy { reply, .. } => {
            let _ = reply.send(crate::actor::SessionRefreshPolicyOutcome::Reopen);
        }
        LineageCmd::SessionFlushPrefix { reply, .. } => {
            let _ = reply.send(crate::actor::SessionFlushPrefixOutcome::Reopen);
        }
        LineageCmd::Release { reply, .. } => {
            let _ = reply.send(crate::actor::ReleaseOutcome::Reopen);
        }
        LineageCmd::Status { reply } => {
            let _ = reply.send(LineageStatus::Closing);
        }
        LineageCmd::RunState { reply, .. } => {
            let _ = reply.send(Err(CLOSING.into()));
        }
        // A closing actor's session is about to go; the report counts it as unanswered.
        LineageCmd::MemoryReport { reply } => {
            let _ = reply.send(crate::memory_report::MemoryAnswer::Closing);
        }
        LineageCmd::Subscribe { reply, .. } => {
            let _ = reply.send(crate::actor::SubscribeOutcome::Reopen);
        }
        LineageCmd::Warm { reply, .. } => {
            let _ = reply.send(crate::actor::WarmOutcome::Reopen);
        }
        LineageCmd::CutLock { reply, .. } => drop(reply),
        LineageCmd::CompactionChanged { .. }
        | LineageCmd::ApplyCompaction { .. }
        | LineageCmd::CompactionV2 { .. } => {}
        #[cfg(test)]
        LineageCmd::PanicInActor => {}
    }
}

/// Answers a command this actor doesn't serve yet with its refusal, writing nothing.
pub(super) fn refuse(command: LineageCmd) {
    match command {
        LineageCmd::ObserveOwnerPayer { reply, .. } => {
            let _ = reply.send(crate::session_cmd::OwnerPayerReply::Refused);
        }
        LineageCmd::CutLock { reply, .. } => {
            let (release, _) = oneshot::channel();
            let _ = reply.send(crate::actor::CutLockReply {
                busy: Some(unserved("moving or folding a session")),
                busy_run_id: None,
                release,
                retired: None,
            });
        }
        LineageCmd::RepairRetention { reply } => {
            let _ = reply.send(Err(unserved("retention repair")));
        }
        LineageCmd::Store { reply, .. } => {
            let _ = reply.send(crate::store_import::StoreOutcome::Reopen);
        }
        LineageCmd::StoreRead { reply, .. } | LineageCmd::HeadAfterStart { reply } => {
            let _ = reply.send(crate::store_reads::StoreReadOutcome::Reopen);
        }
        LineageCmd::ResumeRestart { reply } => {
            let _ = reply.send(Err("restart recovery is unavailable on this actor".into()));
        }
        LineageCmd::ResumeHeld { reply } => {
            let _ = reply.send(Err(unserved("a late tool result")));
        }
        LineageCmd::AcceptHeldResult { reply, .. } => {
            let _ = reply.send(Err(unserved("a late tool result")));
        }
        LineageCmd::SettleLateResult { reply, .. } => {
            let _ = reply.send(Err(unserved("a late tool result")));
        }
        LineageCmd::Import { reply, .. } => {
            let _ = reply.send(crate::actor::ImportOutcome::Error(
                broca_core::ImportError::Log(unserved("an import")),
            ));
        }
        LineageCmd::RunState { reply, .. } => {
            let _ = reply.send(Err(unserved("run.status")));
        }
        // Served by `handle`; never refused here.
        LineageCmd::MemoryReport { reply } => {
            let _ = reply.send(crate::memory_report::MemoryAnswer::Closing);
        }
        LineageCmd::Subscribe { reply, .. } => {
            let _ = reply.send(crate::actor::SubscribeOutcome::Error(unserved("subscribe")));
        }
        LineageCmd::Warm { reply, .. } => {
            let _ = reply.send(crate::actor::WarmOutcome::Error(unserved("session.warm")));
        }
        LineageCmd::CompactionChanged { reply } => {
            let _ = reply.send(Err(unserved("a compaction change")));
        }
        LineageCmd::ApplyCompaction { reply, .. } => {
            let _ = reply.send(Err(unserved("applying a compaction view")));
        }
        LineageCmd::CompactionV2 { method, reply, .. } => {
            let _ = reply.send(Err(
                broca_core::compaction_v2::protocol::wire::Refusal::new(
                    "unsupported",
                    unserved(&method),
                    None,
                ),
            ));
        }
        #[cfg(test)]
        LineageCmd::PanicInActor => {}
        LineageCmd::Send { .. }
        | LineageCmd::SendWithFirstPayer { .. }
        | LineageCmd::Status { .. }
        | LineageCmd::Cancel { .. }
        | LineageCmd::CancelFrom { .. }
        | LineageCmd::StopAll(_)
        | LineageCmd::Retract { .. }
        | LineageCmd::Promote { .. }
        | LineageCmd::SessionAdopt { .. }
        | LineageCmd::SessionRefresh { .. }
        | LineageCmd::SessionRefreshPolicy { .. }
        | LineageCmd::SessionFlushPrefix { .. }
        | LineageCmd::HarnessMove { .. }
        | LineageCmd::Release { .. } => unreachable!("served by the actor"),
    }
}
