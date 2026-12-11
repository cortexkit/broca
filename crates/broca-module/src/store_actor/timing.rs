use broca_session_store::backend::SessionBackend;
use tokio::time::Instant;

use super::{Commands, Event, StoreActor};
use crate::store_timing::{actor_hold, command_kind, run_request_kind};

impl Commands {
    fn len(&self) -> usize {
        match self {
            Self::Bounded(commands) => commands.len(),
            Self::Unbounded(commands) => commands.len(),
        }
    }
}

impl Event {
    pub(super) fn hold_kind(&self) -> Option<&'static str> {
        match self {
            Self::Command(Some(command)) => Some(command_kind(command)),
            Self::Request(Some(request)) => Some(run_request_kind(request)),
            Self::Done(_) => Some("Run::Done"),
            Self::KeptWarm(_) => Some("Run::KeptWarm"),
            Self::Command(None)
            | Self::Request(None)
            | Self::MediaBuilt(_)
            | Self::Warmed(_)
            | Self::IdleDeadline
            | Self::Collect
            | Self::AccountLimit(_)
            | Self::SpendLimit => None,
        }
    }
}

impl<B: SessionBackend> StoreActor<B> {
    /// Sample the mailbox only for slow handlers. Time spent selecting a new command, or
    /// waiting to retry a deferred one, does not occupy this handler.
    pub(super) fn report_hold(&self, hold: Option<(&'static str, Instant)>, commands: &Commands) {
        if let Some((kind, started)) = hold {
            actor_hold(&self.session.address().0, kind, started, || commands.len());
        }
    }
}
