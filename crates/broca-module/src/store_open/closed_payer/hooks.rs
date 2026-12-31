use std::io;
use std::sync::Mutex;

/// Logical probes that are not in the backend's head and log-data read counters.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Probe {
    ProjectionSlot,
    ExpirySlot,
    AuthorizationLogEnd,
    ExpiryLogEnd,
    AuthorizationFallback,
    ExpiryFallback,
    LeftMark,
    MovementHead,
    Decision,
    OwnedTask,
    OwnedTaskFinished,
    WriteSlot,
    BeforeRegister,
    OpeningClaimed,
    Gate,
    Lease,
    BeforeHeadRead,
    LogEnd,
    EmptyAppend,
    DirectorySync,
    TailView,
    LoadWriter,
    SnapshotConfirmed,
    CloseWriter,
    ReleaseLease,
    BeforeProofClaim,
    BeforeProofRelease,
    DroppingProofGuards,
    ProofGuardsReleased,
}

type Cut = (Probe, Box<dyn FnOnce() + Send>);

#[derive(Default)]
pub(crate) struct TestHooks {
    probes: Mutex<Vec<Probe>>,
    cuts: Mutex<Vec<Cut>>,
    directory: Mutex<Option<io::Result<bool>>>,
}

impl TestHooks {
    pub(crate) fn probe(&self, event: Probe) {
        self.probes.lock().unwrap().push(event);
        self.reach_cut(event);
    }

    pub(crate) fn reach_cut(&self, event: Probe) {
        let cut = {
            let mut cuts = self.cuts.lock().unwrap();
            cuts.iter()
                .position(|(at, _)| *at == event)
                .map(|index| cuts.swap_remove(index))
        };
        if let Some((_, cut)) = cut {
            cut();
        }
    }

    pub(crate) fn take_probes(&self) -> Vec<Probe> {
        std::mem::take(&mut *self.probes.lock().unwrap())
    }

    pub(crate) fn cut(&self, at: Probe, cut: impl FnOnce() + Send + 'static) {
        let mut cuts = self.cuts.lock().unwrap();
        assert!(cuts.iter().all(|(event, _)| *event != at));
        cuts.push((at, Box::new(cut)));
    }

    pub(crate) fn set_directory_result(&self, result: io::Result<bool>) {
        assert!(self.directory.lock().unwrap().replace(result).is_none());
    }

    pub(super) fn directory_result(&self) -> Option<io::Result<bool>> {
        self.directory.lock().unwrap().take()
    }
}
