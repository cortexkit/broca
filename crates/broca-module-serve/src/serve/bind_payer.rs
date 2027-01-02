//! Payer evidence from an authenticated owner's session bind.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use broca_core::AdoptionRefusal;
use broca_module::registry::{
    ClosedBindAuthorization, ClosedBindPublication, ClosedOwnerPayerSlot, OwnerPayerTarget,
    StoredScopeOwner,
};
use broca_module::session_cmd::OwnerPayerReply;
use broca_protocol::{BindPrincipal, BindScope, SendScope};
use broca_session_loop::note_owner_bind;
use subc_protocol::{scope::ScopeStamp, RouteTarget};
use tokio::time::{timeout_at, Instant};

use super::{
    BindCompletion, BindObservation, BrocaBindIdentity, LineageRegistry, RouteRole, Routes,
    ServeError, ServeHandler,
};

mod closed;

const WINDOW: Duration = Duration::from_secs(1);
const REFUSAL: &str = "session payer could not be confirmed";

/// What the receiving registration declares, never the opening client's capabilities.
#[derive(Clone, Copy, Default)]
pub(super) struct Declarations {
    /// `scope-billed-to-parent/v1`
    pub(super) billed_to_parent: bool,
    /// `scope-on-behalf-of/v1`
    pub(super) on_behalf_of: bool,
    /// `scope-workdir/v1`
    pub(super) workdir: bool,
}

impl Declarations {
    fn complete(self) -> bool {
        self.billed_to_parent && self.on_behalf_of && self.workdir
    }
}

#[derive(Default)]
pub(super) struct Registration {
    declarations: Declarations,
    #[cfg(test)]
    timing: TestTiming,
}

impl Registration {
    pub(super) fn for_process() -> Self {
        let enabled = broca_module::billing_owner::bills_linked_chats();
        Self {
            declarations: Declarations {
                billed_to_parent: enabled,
                on_behalf_of: enabled,
                workdir: true,
            },
            #[cfg(test)]
            timing: TestTiming::default(),
        }
    }

    pub(super) fn declares_billing(&self) -> bool {
        self.declarations.complete()
    }

    pub(super) fn candidate(
        &self,
        target: &RouteTarget,
        role: RouteRole,
        identity: &BrocaBindIdentity,
        bind: &BindObservation,
        stamp: Option<ScopeStamp>,
    ) -> Option<Candidate> {
        // The wire uses ManagementSurface for the runner; legacy session routes can omit
        // the role declaration. A module-level bind does not name a session to observe.
        if !self.declarations.complete()
            || !matches!(target, RouteTarget::ManagementSurface { .. })
            || role != RouteRole::LlmRunner
            || identity.session.is_empty()
        {
            return None;
        }
        let stamp = stamp?;
        let (Some(principal @ BindPrincipal::Reserved { .. }), SendScope::Stamped(presented)) =
            (&bind.principal, &bind.scope)
        else {
            return None;
        };
        if presented.scope.run_id.is_some()
            || presented.scope.flow_id.is_some()
            || *principal != presented.scope.owner
        {
            return None;
        }
        Some(Candidate {
            stamp,
            declarations: self.declarations,
            #[cfg(test)]
            timing: self.timing.clone(),
        })
    }
}

pub(super) struct Candidate {
    stamp: ScopeStamp,
    declarations: Declarations,
    #[cfg(test)]
    timing: TestTiming,
}

pub(super) enum Checked {
    Present(Option<OwnerPayerTarget>, StoredScopeOwner),
    Closed(Box<ClosedBindAuthorization>),
}

pub(super) async fn check_adoption(
    registry: &LineageRegistry,
    identity: &BrocaBindIdentity,
    principal: Option<&BindPrincipal>,
    stamp: &BindScope,
    captured: Option<ClosedOwnerPayerSlot>,
) -> Result<(Option<AdoptionRefusal>, Option<Checked>), ServeError> {
    match captured {
        Some(ClosedOwnerPayerSlot::Closed(target)) => {
            let checked = registry
                .bind_adoption_refusal_closed(identity, principal, stamp, target)
                .await?;
            let refusal = checked.refusal().cloned();
            Ok((refusal, Some(Checked::Closed(Box::new(checked)))))
        }
        Some(ClosedOwnerPayerSlot::Present(slot)) => registry
            .bind_adoption_refusal_with_owner(identity, principal, stamp)
            .await
            .map(|(refusal, owner)| (refusal, Some(Checked::Present(slot, owner)))),
        None => registry
            .bind_adoption_refusal(identity, principal, stamp)
            .await
            .map(|refusal| (refusal, None)),
    }
}

impl Candidate {
    pub(super) fn start_window(&self) -> Instant {
        let window = WINDOW;
        #[cfg(test)]
        let window = self.timing.window.unwrap_or(window);
        Instant::now() + window
    }

    pub(super) async fn capture(
        &self,
        registry: &LineageRegistry,
        identity: &BrocaBindIdentity,
    ) -> ClosedOwnerPayerSlot {
        let slot = registry.capture_closed_owner_payer_target(identity);
        #[cfg(test)]
        if let Some(pause) = &self.timing.after_capture {
            pause.wait().await;
        }
        slot
    }

    pub(super) async fn observe(
        self,
        registry: &LineageRegistry,
        completed: &mut BindCompletion,
        checked: Checked,
        deadline: Instant,
    ) -> Result<Option<AdoptionRefusal>, ServeError> {
        match checked {
            Checked::Present(slot, owner) => self
                .observe_open(registry, completed, slot, owner, deadline)
                .await
                .map(|()| None),
            Checked::Closed(checked) => {
                self.observe_closed(registry, completed, *checked, deadline)
                    .await
            }
        }
    }

    async fn observe_open(
        self,
        registry: &LineageRegistry,
        completed: &mut BindCompletion,
        target: Option<OwnerPayerTarget>,
        owner: StoredScopeOwner,
        deadline: Instant,
    ) -> Result<(), ServeError> {
        if completed.cancel.is_cancelled() || owner == StoredScopeOwner::Different {
            return Ok(());
        }
        let Some(target) = target else {
            return self.undecided();
        };
        let (Some(principal), SendScope::Stamped(presented)) =
            (&completed.bind.principal, &completed.bind.scope)
        else {
            return Err(unconfirmed());
        };

        #[cfg(test)]
        if let Some(pause) = &self.timing.before_dispatch {
            pause.wait().await;
        }
        let observation = broca_subc::subc_plane::observe_owner_bind_payer(
            &presented.scope,
            Some(&self.stamp),
            self.declarations.complete(),
            deadline,
        );
        let deadline = observation.deadline();
        // An expired stamp can produce Unverified with the original window. A locked
        // session accepts some unverified evidence, but must never accept an expired stamp.
        if self.stamp_expired() || Instant::now() >= deadline {
            return self.undecided();
        }
        if completed.cancel.is_cancelled() {
            return Ok(());
        }
        // The target checks the slot just before a non-blocking submission to that mailbox.
        let submitted = target.try_observe_owner_payer(
            registry,
            principal.clone(),
            presented.clone(),
            observation,
        );
        let reply = match submitted {
            Ok(reply) => reply,
            Err(OwnerPayerReply::NotAccepted) => return self.undecided(),
            Err(_) => return Err(unconfirmed()),
        };
        #[cfg(test)]
        {
            completed.payer.submissions += 1;
        }
        // Losing either race drops only the reply receiver, not the accepted actor work.
        let result = tokio::select! {
            biased;
            _ = completed.cancel.cancelled() => return Ok(()),
            reply = timeout_at(deadline, reply) => reply,
        };
        if result.is_err() {
            return self.undecided();
        }
        match result {
            Ok(Ok(
                OwnerPayerReply::Matched
                | OwnerPayerReply::Locked
                | OwnerPayerReply::NothingToCompare,
            )) => {
                completed.payer.acknowledge = Some(Acknowledge { target, deadline });
                Ok(())
            }
            refusal => {
                note_owner_bind!("open reply", refusal);
                Err(unconfirmed())
            }
        }
    }

    /// The answer to a bind whose payer the chat can't compare right now: it is busy preparing a
    /// turn, or still being opened.
    ///
    /// A bind under a scope that pays for itself opens its route all the same. Otherwise a Fonso
    /// couldn't be reached while its own long chat gets ready. Nothing is lost: an observation that
    /// was accepted is still decided, before anything that later comes over the route, and each
    /// turn compares the payer again. A scope that spends on its parent's account has to wait for the
    /// answer and try again.
    fn undecided(&self) -> Result<(), ServeError> {
        if self.stamp.billed_to_parent || self.stamp_expired() {
            return Err(unconfirmed());
        }
        note_owner_bind!("undecided", "the chat is busy or opening");
        Ok(())
    }

    fn stamp_expired(&self) -> bool {
        self.stamp.expires_at_ms.is_some_and(|expiry| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(true, |now| now >= Duration::from_millis(expiry))
        })
    }
}

struct Acknowledge {
    target: OwnerPayerTarget,
    deadline: Instant,
}

#[derive(Default)]
pub(super) struct Completion {
    candidate: bool,
    acknowledge: Option<Acknowledge>,
    closed: Option<ClosedBindPublication>,
    #[cfg(test)]
    submissions: usize,
    #[cfg(test)]
    recovery_starts: usize,
    #[cfg(test)]
    fail_closed_release: bool,
    #[cfg(test)]
    pub(super) result_pause: Option<std::sync::Arc<TestPause>>,
}

impl Completion {
    pub(super) fn new(candidate: bool) -> Self {
        Self {
            candidate,
            ..Self::default()
        }
    }

    pub(super) fn is_candidate(&self) -> bool {
        self.candidate
    }

    pub(super) async fn publish(
        self,
        registry: &LineageRegistry,
        routes: &mut Routes,
        channel: u16,
        route: (u32, BrocaBindIdentity, BindObservation),
    ) -> Result<(), ServeError> {
        if let Some(ack) = self.acknowledge {
            if !ack.target.is_current(registry) || Instant::now() >= ack.deadline {
                note_owner_bind!("open publication", "target or window no longer current",);
                return Err(unconfirmed());
            }
        }
        if let Some(publication) = self.closed {
            let (replaced, release) = registry
                .publish_closed_bind(publication, || routes.by_channel.insert(channel, route))
                .map_err(|status| {
                    note_owner_bind!("closed publication", status);
                    unconfirmed()
                })?;
            // The frame loop cannot dispatch another request until the task has released its
            // guards. Keep the old streams until that succeeds, so a failed handoff can undo
            // only the route insertion, not retire the generation it replaced.
            let released = release.wait().await;
            // Exercise a failed release receipt without leaving the test's real lease held.
            #[cfg(test)]
            let released = if self.fail_closed_release {
                released.and(Err(OwnerPayerReply::LocalFailure))
            } else {
                released
            };
            if released.is_err() {
                note_owner_bind!("closed release", released);
                if let Some(replaced) = replaced {
                    routes.by_channel.insert(channel, replaced);
                } else {
                    routes.by_channel.remove(&channel);
                }
                return Err(unconfirmed());
            }
            let (epoch, identity, _) = &routes.by_channel[&channel];
            log_bound(channel, *epoch, identity);
            retire_streams(routes, channel);
        } else {
            log_bound(channel, route.0, &route.1);
            retire_streams(routes, channel);
            routes.by_channel.insert(channel, route);
        }
        Ok(())
    }
}

fn log_bound(channel: u16, epoch: u32, identity: &BrocaBindIdentity) {
    // The whole bind triple, not only the session: a caller that reads back under the wrong
    // harness or root addresses a different (often empty) log, and only this line shows it.
    tracing::debug!(target: "wire.ingress", stage = "bound", channel, epoch,
        session = %identity.session, harness = %identity.harness,
        project_root = %identity.project_root.display(), "module route bound");
}

fn retire_streams(routes: &mut Routes, channel: u16) {
    if let Some(cancel) = routes.agent_data_cancel.remove(&channel) {
        cancel.cancel();
    }
    // A GOODBYE for the old epoch cannot end a stream after the replacement is published.
    if let Some(slot) = routes.subscribe_cancel.remove(&channel) {
        slot.route.cancel();
    }
}

fn unconfirmed() -> ServeError {
    ServeError::Transient(REFUSAL.into())
}

#[cfg(test)]
#[derive(Clone, Default)]
pub(super) struct TestTiming {
    pub(super) window: Option<Duration>,
    pub(super) after_capture: Option<std::sync::Arc<TestPause>>,
    pub(super) before_dispatch: Option<std::sync::Arc<TestPause>>,
    pub(super) before_result: Option<std::sync::Arc<TestPause>>,
}

#[cfg(test)]
#[derive(Default)]
pub(super) struct TestPause {
    used: std::sync::atomic::AtomicBool,
    pub(super) reached: tokio::sync::Notify,
    pub(super) release: tokio::sync::Notify,
    pub(super) handled: tokio::sync::Notify,
}

#[cfg(test)]
impl TestPause {
    pub(super) async fn wait(&self) -> bool {
        // Each pause holds one bind, so a replacement can finish while that bind is held.
        if self.used.swap(true, std::sync::atomic::Ordering::Relaxed) {
            return false;
        }
        self.reached.notify_one();
        self.release.notified().await;
        true
    }
}

#[cfg(test)]
impl Candidate {
    pub(super) fn before_result(&self) -> Option<std::sync::Arc<TestPause>> {
        self.timing.before_result.clone()
    }
}

#[cfg(test)]
pub(super) fn install_for_test(
    routes: &mut super::Routes,
    declarations: Declarations,
    timing: TestTiming,
) {
    routes.bind_payer = Registration {
        declarations,
        timing,
    };
}

#[cfg(test)]
mod tests;
