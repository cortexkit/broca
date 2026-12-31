//! Which of a route request's tasks may send its one terminal frame, and how a CANCEL from the
//! daemon is answered.

use std::sync::Arc;

use broca_session_loop::spend_limit::CallSpendContext;
use tokio_util::sync::CancellationToken;

/// Where one route request stands with its terminal frame (`RESPONSE`, `ERROR` or
/// `STREAM_END`). The daemon holds a request's credit until that frame arrives, and a CANCEL
/// does not release it, so every request is answered exactly once, a cancelled one included.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TerminalPhase {
    /// Nothing answered yet and nothing durable changed: a CANCEL stops the request and the
    /// frame loop answers it `cancelled`.
    Open,
    /// Nothing answered yet, but the request may already be changing durable state. A CANCEL
    /// leaves it running, so it is never half applied, and it answers normally.
    Committed,
    /// A subscribe's forward task owns the terminal. A CANCEL stops the stream and the forward
    /// task itself answers `cancelled`, so no stream frame can follow that answer.
    Streaming,
    /// The terminal is claimed: written, being written, or owed by the forward task as its
    /// `cancelled` answer.
    Answered,
}

struct TerminalState {
    phase: TerminalPhase,
    /// A CANCEL arrived while the forward task owned the terminal; it still has to send the
    /// `cancelled` answer.
    cancel_owed: bool,
    /// The forward task's stop token, recorded when the stream starts.
    stream: Option<CancellationToken>,
    spending: Option<CallSpendContext>,
}

/// The terminal bookkeeping one route request shares between its task, its subscribe forward
/// task and the frame loop, which looks it up by `(channel, epoch, corr)` when a CANCEL
/// arrives. Every claim goes through one lock, so the request's own answer and a CANCEL can
/// never both send a terminal for the same corr.
pub(super) struct RequestTerminal {
    state: std::sync::Mutex<TerminalState>,
    /// Cancelled when a CANCEL answered the request while it was still [`TerminalPhase::Open`]:
    /// `reply_on_panic` then drops the request's work.
    pub(super) stopped: CancellationToken,
}

/// What the frame loop does about a CANCEL, decided by [`RequestTerminal::cancel_by_peer`].
#[derive(Debug, PartialEq, Eq)]
pub(super) enum PeerCancel {
    /// Send the `cancelled` answer now.
    AnswerNow,
    /// The forward task stops its stream and sends the `cancelled` answer itself.
    ForwardTaskAnswers,
    /// The request already answered, or it is a write left to finish and answer normally.
    Ignored,
}

impl RequestTerminal {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            state: std::sync::Mutex::new(TerminalState {
                phase: TerminalPhase::Open,
                cancel_owed: false,
                stream: None,
                spending: None,
            }),
            stopped: CancellationToken::new(),
        })
    }

    fn state(&self) -> std::sync::MutexGuard<'_, TerminalState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(super) fn watch_spending_cancel(&self, parent: &CancellationToken) {
        if broca_module::spend_card::waits_for_spending_checks() {
            self.state().spending = Some(CallSpendContext {
                deadline: None,
                cancel: parent.child_token(),
            });
        }
    }

    pub(super) fn spending(&self) -> Option<CallSpendContext> {
        self.state().spending.clone()
    }

    /// Claim the right to send the terminal. False once anyone has claimed it.
    pub(super) fn claim(&self) -> bool {
        let mut state = self.state();
        if state.phase == TerminalPhase::Answered {
            return false;
        }
        state.phase = TerminalPhase::Answered;
        true
    }

    /// Whether the terminal is claimed or handed to a forward task, so the request task itself
    /// must send nothing more.
    pub(super) fn handed_off(&self) -> bool {
        matches!(
            self.state().phase,
            TerminalPhase::Streaming | TerminalPhase::Answered
        )
    }

    /// Mark the request as one that may change durable state from here on, so a CANCEL no
    /// longer stops it. False when a CANCEL already answered it: the caller must stop without
    /// applying anything or answering.
    pub(super) fn commit(&self) -> bool {
        let mut state = self.state();
        match state.phase {
            TerminalPhase::Open => {
                state.phase = TerminalPhase::Committed;
                true
            }
            TerminalPhase::Committed | TerminalPhase::Streaming => true,
            TerminalPhase::Answered => false,
        }
    }

    /// Hand the terminal to a subscribe's forward task, stopped through `stream`. False when a
    /// CANCEL already answered the request: the stream must not start.
    pub(super) fn begin_streaming(&self, stream: CancellationToken) -> bool {
        let mut state = self.state();
        if state.phase == TerminalPhase::Answered {
            return false;
        }
        state.phase = TerminalPhase::Streaming;
        state.stream = Some(stream);
        true
    }

    /// Record the daemon's CANCEL and stop whatever the request is still doing, as far as it
    /// may be stopped.
    pub(super) fn cancel_by_peer(&self) -> PeerCancel {
        let mut state = self.state();
        match state.phase {
            TerminalPhase::Open => {
                state.phase = TerminalPhase::Answered;
                drop(state);
                self.stopped.cancel();
                PeerCancel::AnswerNow
            }
            TerminalPhase::Streaming => {
                state.phase = TerminalPhase::Answered;
                state.cancel_owed = true;
                let stream = state.stream.clone();
                drop(state);
                if let Some(stream) = stream {
                    stream.cancel();
                }
                PeerCancel::ForwardTaskAnswers
            }
            TerminalPhase::Committed => {
                let spending = state.spending.clone();
                drop(state);
                if let Some(spending) = spending {
                    spending.cancel.cancel();
                }
                PeerCancel::Ignored
            }
            TerminalPhase::Answered => PeerCancel::Ignored,
        }
    }

    /// Take the forward task's owed `cancelled` answer, at most once.
    pub(super) fn take_owed_cancel(&self) -> bool {
        std::mem::take(&mut self.state().cancel_owed)
    }
}

tokio::task_local! {
    /// The terminal bookkeeping of the route request running in this task (its request task,
    /// or its subscribe forward task). Set by `reply_on_panic` and the forward task.
    pub(super) static REQUEST_TERMINAL: Arc<RequestTerminal>;
}

/// Claim the current route request's terminal. Outside a request task (frame-loop control
/// replies, health, binds) there is nothing to claim, and the frame always goes out.
pub(super) fn claim_terminal() -> bool {
    REQUEST_TERMINAL
        .try_with(|terminal| terminal.claim())
        .unwrap_or(true)
}

/// [`RequestTerminal::commit`] for the current route request; true outside a request task.
pub(super) fn commit_request() -> bool {
    REQUEST_TERMINAL
        .try_with(|terminal| terminal.commit())
        .unwrap_or(true)
}

pub(super) fn spending_context() -> CallSpendContext {
    REQUEST_TERMINAL
        .try_with(|terminal| terminal.spending())
        .ok()
        .flatten()
        .unwrap_or_default()
}

/// Whether the current route request's terminal is claimed or handed to a forward task.
pub(super) fn terminal_handed_off() -> bool {
    REQUEST_TERMINAL
        .try_with(|terminal| terminal.handed_off())
        .unwrap_or(false)
}
