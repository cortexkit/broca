use std::collections::VecDeque;

use tokio::sync::mpsc;

use super::LineageCmd;

/// Where the actor's commands arrive: the registry's bounded channel in a module, an unbounded
/// one in tests.
pub struct Commands {
    receiver: CommandReceiver,
    /// Commands taken from the channel that wait for their turn, in the order they came. They go
    /// before anything still in the channel.
    pub(super) deferred: VecDeque<LineageCmd>,
}

enum CommandReceiver {
    Bounded(mpsc::Receiver<LineageCmd>),
    Unbounded(mpsc::UnboundedReceiver<LineageCmd>),
}

impl Commands {
    pub(super) async fn recv(&mut self) -> Option<LineageCmd> {
        match self.deferred.pop_front() {
            Some(command) => Some(command),
            None => self.receiver.recv().await,
        }
    }

    /// The first command that `passes`, whatever came before it. Those stay in their order for
    /// [`Self::recv`]. The end of the channel is left for it, too.
    pub(super) async fn recv_past(&mut self, passes: impl Fn(&LineageCmd) -> bool) -> LineageCmd {
        let waiting = self.deferred.iter().position(&passes);
        if let Some(command) = waiting.and_then(|at| self.deferred.remove(at)) {
            return command;
        }
        while let Some(command) = self.receiver.recv().await {
            if passes(&command) {
                return command;
            }
            self.deferred.push_back(command);
        }
        std::future::pending().await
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
        self.deferred
            .pop_front()
            .or_else(|| match &mut self.receiver {
                CommandReceiver::Bounded(commands) => commands.try_recv().ok(),
                CommandReceiver::Unbounded(commands) => commands.try_recv().ok(),
            })
    }

    pub(super) fn close(&mut self) {
        match &mut self.receiver {
            CommandReceiver::Bounded(commands) => commands.close(),
            CommandReceiver::Unbounded(commands) => commands.close(),
        }
    }

    pub(super) fn len(&self) -> usize {
        let received = match &self.receiver {
            CommandReceiver::Bounded(commands) => commands.len(),
            CommandReceiver::Unbounded(commands) => commands.len(),
        };
        received + self.deferred.len()
    }
}

impl CommandReceiver {
    async fn recv(&mut self) -> Option<LineageCmd> {
        match self {
            Self::Bounded(commands) => commands.recv().await,
            Self::Unbounded(commands) => commands.recv().await,
        }
    }
}

impl From<mpsc::Receiver<LineageCmd>> for Commands {
    fn from(commands: mpsc::Receiver<LineageCmd>) -> Self {
        Self {
            receiver: CommandReceiver::Bounded(commands),
            deferred: VecDeque::new(),
        }
    }
}

impl From<mpsc::UnboundedReceiver<LineageCmd>> for Commands {
    fn from(commands: mpsc::UnboundedReceiver<LineageCmd>) -> Self {
        Self {
            receiver: CommandReceiver::Unbounded(commands),
            deferred: VecDeque::new(),
        }
    }
}

/// Whether `command` says that the session is in use, which puts off its idle close and its
/// subscribers' parking. The intake asks every few seconds whether a call that a provider holds
/// still waits, for as long as it does, and asks the session as stored once it is closed.
pub(super) fn is_use(command: &LineageCmd) -> bool {
    !matches!(command, LineageCmd::StoreRead { request, .. } if request.is_internal())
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
