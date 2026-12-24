//! Who sees the account that a run waits for (`awaits.person.on`).
//!
//! It often is the person's email address, and more callers may read an answer than need to know
//! it. The session's owner, the readers its plan lists and local operator tools see it, and
//! everybody else gets the wait without it. Each answer and event with a wait passes here.

use broca_module::fanout::Delivery;
use broca_protocol::caller::ControlUnit;
use broca_protocol::BindPrincipal;
use cortexkit_role_llm_runner::awaits::RunAwaits;

use super::*;

/// An answer that can say what a run waits for.
pub(super) trait CarriesWait {
    fn wait(&mut self) -> Option<&mut RunAwaits>;
}

impl CarriesWait for broca_wire::RunStatusReply {
    fn wait(&mut self) -> Option<&mut RunAwaits> {
        use broca_wire::RunStatusResponse::{Active, Error, Paused};
        let Self::Run { status, .. } = self else {
            return None;
        };
        match &mut **status {
            Active { awaits, .. } | Paused { awaits, .. } | Error { awaits, .. } => awaits.as_mut(),
            _ => None,
        }
    }
}

impl CarriesWait for broca_wire::RunResultResponse {
    fn wait(&mut self) -> Option<&mut RunAwaits> {
        self.awaits.as_mut()
    }
}

impl CarriesWait for broca_wire::HeadResponse {
    fn wait(&mut self) -> Option<&mut RunAwaits> {
        self.last_run_state.as_mut()?.awaits.as_mut()
    }
}

/// Leaves the account in `answer` only if `principal` may see it.
pub(super) async fn hide<H: ServeHandler>(
    handler: &H,
    session: &BrocaBindIdentity,
    principal: Option<&BindPrincipal>,
    answer: &mut impl CarriesWait,
) {
    let Some(wait) = answer.wait() else {
        return;
    };
    if names_account(wait) && !handler.sees_awaited_account(session, principal).await {
        forget_account(wait);
    }
}

/// [`hide`] for what a subscriber gets.
pub(super) async fn hide_in_delivery<H: ServeHandler>(
    handler: &H,
    session: &BrocaBindIdentity,
    principal: Option<&BindPrincipal>,
    delivery: &mut Delivery,
) {
    let Delivery::Control(event) = delivery else {
        return;
    };
    let named = match &event.1 {
        Some(
            ControlUnit::Error { awaits, .. }
            | ControlUnit::Paused { awaits, .. }
            | ControlUnit::RunFinished { awaits, .. },
        ) => awaits.as_deref(),
        Some(ControlUnit::Status { status, .. }) => status.awaits.as_ref(),
        _ => None,
    };
    if !named.is_some_and(names_account) || handler.sees_awaited_account(session, principal).await {
        return;
    }
    // Subscribers share the event, so only this one's copy changes.
    let wait = match &mut Arc::make_mut(event).1 {
        Some(
            ControlUnit::Error { awaits, .. }
            | ControlUnit::Paused { awaits, .. }
            | ControlUnit::RunFinished { awaits, .. },
        ) => awaits.as_deref_mut(),
        Some(ControlUnit::Status { status, .. }) => status.awaits.as_mut(),
        _ => None,
    };
    if let Some(wait) = wait {
        forget_account(wait);
    }
}

fn names_account(wait: &RunAwaits) -> bool {
    wait.person
        .as_ref()
        .is_some_and(|person| person.on.is_some())
}

fn forget_account(wait: &mut RunAwaits) {
    *wait = wait.clone().without_account();
}
