use tokio::sync::mpsc;

use super::LineageCmd;

/// Where the actor's commands arrive: the registry's bounded channel in a module, an unbounded
/// one in tests.
pub struct Commands {
    receiver: CommandReceiver,
    pub(super) deferred: Option<LineageCmd>,
}

enum CommandReceiver {
    Bounded(mpsc::Receiver<LineageCmd>),
    Unbounded(mpsc::UnboundedReceiver<LineageCmd>),
}

impl Commands {
    pub(super) async fn recv(&mut self) -> Option<LineageCmd> {
        if self.deferred.is_some() {
            return self.deferred.take();
        }
        match &mut self.receiver {
            CommandReceiver::Bounded(commands) => commands.recv().await,
            CommandReceiver::Unbounded(commands) => commands.recv().await,
        }
    }

    /// [`Self::recv`]. While the active run has not `started`, the end of the channel is left for
    /// later: the actor closes only after the run's start was decided.
    pub(super) async fn recv_beside(&mut self, started: bool) -> Option<LineageCmd> {
        match self.recv().await {
            None if !started => std::future::pending().await,
            command => command,
        }
    }

    pub(super) fn try_recv(&mut self) -> Option<LineageCmd> {
        self.deferred.take().or_else(|| match &mut self.receiver {
            CommandReceiver::Bounded(commands) => commands.try_recv().ok(),
            CommandReceiver::Unbounded(commands) => commands.try_recv().ok(),
        })
    }

    pub(super) fn len(&self) -> usize {
        let received = match &self.receiver {
            CommandReceiver::Bounded(commands) => commands.len(),
            CommandReceiver::Unbounded(commands) => commands.len(),
        };
        received + usize::from(self.deferred.is_some())
    }
}

impl From<mpsc::Receiver<LineageCmd>> for Commands {
    fn from(commands: mpsc::Receiver<LineageCmd>) -> Self {
        Self {
            receiver: CommandReceiver::Bounded(commands),
            deferred: None,
        }
    }
}

impl From<mpsc::UnboundedReceiver<LineageCmd>> for Commands {
    fn from(commands: mpsc::UnboundedReceiver<LineageCmd>) -> Self {
        Self {
            receiver: CommandReceiver::Unbounded(commands),
            deferred: None,
        }
    }
}

/// Whether serving `command` can append to the session: everything but the reads and a
/// subscription, which a session whose write failed still serves.
pub(super) fn may_write(command: &LineageCmd) -> bool {
    !matches!(
        command,
        LineageCmd::Status { .. }
            | LineageCmd::RunState { .. }
            | LineageCmd::StoreRead { .. }
            | LineageCmd::MemoryReport { .. }
            | LineageCmd::Subscribe { .. }
    )
}
