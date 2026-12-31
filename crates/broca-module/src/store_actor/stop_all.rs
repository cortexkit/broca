//! The actor's part of `session.stop_all` (see [`crate::stop_all`]): it ends the turn, says which
//! tool modules the session's work can be running in, and starts no run until the request is over.
//!
//! The request holds the sending half of a channel for that long and the actor waits for the other
//! half, so a request that is dropped can't leave the queue standing. A message that comes meanwhile
//! is queued, as while the module drains for a restart.
//!
//! A paused run doesn't go on meanwhile either: one that a request didn't name stays paused, and can
//! still be cancelled. What would let it go on waits. A time that comes, a change of the sign-ins and
//! a late result saved in the session stay due by themselves. What asks only once is kept in
//! [`Deferred`]. A run that is going isn't touched.

use std::future::Future;
use std::pin::Pin;
use std::task::Poll;

use broca_records::record::{PlanManifest, RunCancelAt};
use broca_session_store::fold::operations::ManifestRef;
use broca_session_store::idindex::IdKind;
use broca_session_store::record::RunStart;
use cortexkit_role_llm_runner::tool_routes::{ToolRoute, ToolRoutes};

use super::*;
use crate::stop_all::{Ask, Ended, Modules, StopTarget};

const NOT_STORED: &str = "the chat's last change could not be stored. Send the same request again.";
const NOT_LOOKED_UP: &str = "broca could not look up the run. Send the same request again.";
const NOT_READ: &str =
    "the turn ended, but broca could not read which modules to stop. Send the same request again.";

/// The requests that stop everything this session runs, while they go on.
#[derive(Default)]
pub(super) struct StopAlls {
    /// One for each request. It ends when the request is over or dropped.
    holds: Vec<oneshot::Receiver<()>>,
    /// The requests whose run hasn't ended yet.
    waiting: Vec<Waiting>,
    deferred: Deferred,
    /// Called once the next request's run was looked up.
    #[cfg(test)]
    pub(super) looked_up: Option<Box<dyn FnOnce() + Send + Sync>>,
}

struct Waiting {
    run_id: RunId,
    reply: oneshot::Sender<Ended>,
}

/// What asked for the paused run to go on while none may. It is asked for once more when the last
/// request is over, against the session as it is then.
#[derive(Default)]
struct Deferred {
    /// The send of a run that waits for a sign-in was repeated.
    send: Option<Box<Start>>,
    /// A late result was handed over for a held call.
    held: bool,
    /// The run paused for a restart was asked to go on.
    restart: bool,
    /// Anything else tried to let the run go on.
    other: bool,
}

impl StopAlls {
    pub(super) fn hold_runs(&self) -> bool {
        !self.holds.is_empty()
    }

    pub(super) fn waiting_for_run_end(&self, run_id: &RunId) -> bool {
        self.waiting
            .iter()
            .any(|stop| stop.run_id == *run_id && !stop.reply.is_closed())
    }

    pub(super) fn waits_for_an_end(&self) -> bool {
        !self.waiting.is_empty()
    }

    pub(super) fn defer_send(&mut self, start: Start) {
        self.deferred.send = Some(Box::new(start));
    }

    pub(super) fn defer_held(&mut self) {
        self.deferred.held = true;
    }

    pub(super) fn defer_restart(&mut self) {
        self.deferred.restart = true;
    }

    pub(super) fn defer_other(&mut self) {
        self.deferred.other = true;
    }

    #[cfg(all(test, feature = "test-clock"))]
    pub(super) fn hold_for_test(&mut self) -> oneshot::Sender<()> {
        let (held, hold) = oneshot::channel();
        self.holds.push(hold);
        held
    }
}

/// Returns once a request is over, and never without one.
pub(super) async fn over(stops: &mut StopAlls) {
    let holds = &mut stops.holds;
    std::future::poll_fn(|context| {
        let before = holds.len();
        holds.retain_mut(|hold| Pin::new(hold).poll(context).is_pending());
        if holds.len() < before {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Ends the run that `ask` names, or whichever is active or paused, as an immediate
    /// `run.cancel` does. Without one the request is answered at once.
    ///
    /// A request can wait in the mailbox, or for a read or a write here, while its caller goes away.
    /// Nobody asks for it any more then, and the run that is active by now can be another one, so
    /// nothing is done for it.
    pub(super) async fn stop_all(&mut self, ask: Ask) {
        let Ask {
            request_id,
            requests,
            recorded,
            run_id,
            sender,
            hold,
            reply,
        } = ask;
        if reply.is_closed() {
            return;
        }
        // After a failed write the session in memory can hold what its log doesn't, such as a run or its
        // end.
        if self.session.poisoned() {
            let _ = reply.send(Ended::Transient(NOT_STORED));
            return;
        }
        let run_id = match self.run_to_stop(run_id, sender.as_ref()).await {
            Ok(run_id) => run_id,
            Err(refused) => {
                let _ = reply.send(*refused);
                return;
            }
        };
        #[cfg(test)]
        if let Some(looked_up) = self.stop_alls.looked_up.take() {
            looked_up();
        }
        if reply.is_closed() {
            return;
        }
        let latest = self.latest_turn();
        let recording =
            crate::stop_all::record_turn(requests, &self.key, &request_id, latest, &recorded);
        if let Err(refused) = recording.await {
            let _ = reply.send(*refused);
            return;
        }
        if reply.is_closed() {
            return;
        }
        // From here on no run starts. The end of the one that is stopped would start the next one.
        self.stop_alls.holds.push(hold);
        let answer = match run_id {
            None => self.stopped(None).await,
            Some(run_id) => match self
                .cancel_with_reason(
                    &run_id,
                    RunCancelAt::Now,
                    Some(cortexkit_role_llm_runner::run::cancel_reason::PERSON_STOPPED.into()),
                )
                .await
            {
                CancelOutcome::Ack => {
                    self.stop_alls.waiting.push(Waiting { run_id, reply });
                    return self.answer_stop_alls().await;
                }
                CancelOutcome::Error(error) => Ended::Failed(error),
                _ if self
                    .unfinished_run()
                    .is_some_and(|run| run.run_id == run_id.0) =>
                {
                    Ended::NotEnded
                }
                _ => self.stopped(Some(&run_id.0)).await,
            },
        };
        let _ = reply.send(answer);
    }

    fn latest_turn(&self) -> String {
        let incarnation = broca_session_store::codec::hex(&self.session.head().incarnation.0);
        let run = self.session.operations().run.as_ref();
        crate::stop_all::turn_name(Some(&incarnation), run.map(|run| run.run_id.as_str()))
    }

    /// The run to end for a request: the one it names, else the active or paused one.
    async fn run_to_stop(
        &self,
        named: Option<RunId>,
        sender: Option<&(
            Option<broca_protocol::BindPrincipal>,
            broca_protocol::SendScope,
        )>,
    ) -> Result<Option<RunId>, Box<Ended>> {
        if let Some((principal, scope)) = sender {
            match self.admits_cancel(RunCancelAt::Now, principal.as_ref(), scope) {
                Ok(_) => {}
                Err(CancelOutcome::ScopeRefused(refusal)) => {
                    return Err(Box::new(Ended::Refused(refusal)))
                }
                Err(CancelOutcome::Error(error)) => return Err(Box::new(Ended::Failed(error))),
                Err(_) => return Err(Box::new(Ended::Transient(NOT_LOOKED_UP))),
            }
        }
        let Some(run_id) = named else {
            return Ok(self.unfinished_run().map(|run| RunId(run.run_id.clone())));
        };
        match self.start_of(&run_id.0).await {
            Ok(Some(_)) => Ok(Some(run_id)),
            Ok(None) => Err(Box::new(Ended::UnknownRun)),
            Err(error) => {
                self.log_unread(&error);
                Err(Box::new(Ended::Transient(NOT_LOOKED_UP)))
            }
        }
    }

    /// Answers the requests whose run has ended by now. A run that didn't end although its task is
    /// gone can't be waited for: its request is refused and may come again.
    pub(super) async fn answer_stop_alls(&mut self) {
        for stop in std::mem::take(&mut self.stop_alls.waiting) {
            // A failed write can leave the run's end in memory only.
            let ended = !self.session.poisoned() && self.ended(&stop.run_id);
            let answer = if ended {
                self.stopped(Some(&stop.run_id.0)).await
            } else if self.run.is_none() {
                Ended::NotEnded
            } else {
                if !stop.reply.is_closed() {
                    self.stop_alls.waiting.push(stop);
                }
                continue;
            };
            let _ = stop.reply.send(answer);
        }
    }

    /// A request is over. The last one lets a paused run and the queue go on. Each step looks at the
    /// session again: the run can have been cancelled meanwhile, and one step can start it before
    /// the next.
    pub(super) async fn stop_all_over(&mut self) {
        // After a failed write the next actor goes on with the session.
        if self.stop_alls.hold_runs() || self.session.poisoned() {
            return;
        }
        if self.sign_in_open_owed {
            // The look at the sign-in has its time only from now on.
            self.sign_in_open_deadline =
                Some(tokio::time::Instant::now() + std::time::Duration::from_secs(120));
        }
        let deferred = std::mem::take(&mut self.stop_alls.deferred);
        if let Some(start) = deferred.send {
            Box::pin(self.resume_repeated_send(*start)).await;
        }
        if deferred.held {
            if let Err(error) = Box::pin(self.resume_held()).await {
                tracing::warn!(target: "broca.store_actor", %error, "a held run could not go on after a stop");
            }
        }
        if deferred.restart && self.run.is_none() {
            self.retry_restart_resume().await;
        }
        if deferred.other && self.run.is_none() {
            Box::pin(self.recover()).await;
        }
        self.drain().await;
    }

    /// Lets the run that waits for a sign-in go on for a repeat of its send that came while no run
    /// might go on. Whoever sent it was told that the run is still paused.
    async fn resume_repeated_send(&mut self, start: Start) {
        let waits = self.unfinished_run().is_some_and(|run| {
            run.run_id == start.run_id.0
                && run.cancel.is_none()
                && run.paused == Some(broca_protocol::PauseReason::AuthRequired)
        });
        if self.inert_run()
            || !waits
            || self.run.is_some()
            || self.harness_frozen()
            || self.is_accepting_drain()
            || self.restart_stopping()
        {
            return;
        }
        let mode = self.sign_in_recheck_mode().await;
        // Nobody listens any more. The reply says all the same that somebody asked for this: such a
        // resume reports a sign-in that still fails, unlike one that the runner tries by itself.
        let (reply, _) = oneshot::channel();
        self.start_run(start, None, Some(reply), mode).await;
    }

    /// Ends the hold `held` as the command loop does.
    #[cfg(all(test, feature = "test-clock"))]
    pub(super) async fn release_for_test(&mut self, held: oneshot::Sender<()>) {
        drop(held);
        over(&mut self.stop_alls).await;
        self.stop_all_over().await;
    }

    async fn stopped(&self, run_id: Option<&str>) -> Ended {
        if self.session.poisoned() {
            return Ended::NotEnded;
        }
        let scope = match self.ownership() {
            Ok(ownership) => ownership.scope,
            Err(error) => {
                self.log_unread(&error);
                return Ended::Transient(NOT_READ);
            }
        };
        match self.modules_to_stop(run_id).await {
            Ok(targets) => Ended::Stopped(Modules { targets, scope }),
            Err(error) => {
                self.log_unread(&error);
                Ended::Transient(NOT_READ)
            }
        }
    }

    fn log_unread(&self, error: &str) {
        tracing::warn!(
            target: "broca.store_actor",
            session = %self.key.session,
            %error,
            "what a session was running could not be read to stop it",
        );
    }

    /// The start of the session's run `run_id`.
    async fn start_of(&self, run_id: &str) -> Result<Option<RunStart>, String> {
        let latest = self.session.operations().run.as_ref();
        if let Some(start) = latest
            .filter(|run| run.run_id == run_id)
            .and_then(|run| run.start.as_ref())
        {
            return Ok(Some(RunStart::clone(start)));
        }
        let named = self
            .session
            .find_id(IdKind::RunId, run_id)
            .await
            .map_err(|error| format!("{error:?}"))?;
        Ok(named.into_iter().find_map(|(_, record)| match record {
            Record::RunStart(start) => Some(RunStart::clone(&start)),
            _ => None,
        }))
    }

    /// The tool modules that can be running work of this session: those of the run `run_id`, or of
    /// the latest run, and those of the plan in force, which is another one once a refresh was
    /// applied. Each is named once for this computer and once for each other computer that a tool
    /// route of the plan in force, or a call of the run, reaches it on. A call's provider is read
    /// from the plan in force at the call's own sequence, which mid-run refreshes can change.
    async fn modules_to_stop(&self, run_id: Option<&str>) -> Result<Vec<StopTarget>, String> {
        let operations = self.session.operations();
        let latest = operations.run.as_ref().map(|run| run.run_id.as_str());
        let run_id = run_id.or(latest);
        let mut targets = Targets::default();
        if let Some(run_id) = run_id {
            let start = self.start_of(run_id).await?;
            let manifest = start
                .as_ref()
                .map(|start| broca_session_loop::run::frozen_manifest(start, &self.parts))
                .transpose()
                .map_err(|error| format!("{error:?}"))?
                .flatten();
            let start_identity = manifest
                .as_ref()
                .map(|manifest| targets.add_tools(manifest))
                .transpose()?;
            let mut routed = manifest
                .as_ref()
                .is_some_and(|manifest| manifest.has_tool_routes());

            // A mid-run refresh can have routed calls of the run through a plan that neither the
            // run's start nor the plan in force carries any more. Only a run that declared mid-run
            // applies can have such refreshes, and kept records from its start on rule them out
            // when they hold none (as in `store_head.rs`).
            let may_apply_mid_run = start
                .as_ref()
                .is_some_and(broca_session_store::record::RunStart::declares_mid_run_apply)
                && self
                    .session
                    .kept_run_any(run_id, crate::store_status::applied_at_a_step)
                    != Some(false);
            let mut applied = Vec::new();
            if may_apply_mid_run {
                let applies =
                    broca_session_loop::Writer::mid_run_applies(&self.session, run_id, u64::MAX)
                        .await
                        .map_err(|error| format!("{error:?}"))?;
                for apply in applies {
                    let manifest =
                        broca_session_loop::run::stored_manifest(apply.manifest(), &self.parts)
                            .map_err(|error| format!("{error:?}"))?;
                    routed |= manifest.has_tool_routes();
                    let identity = Targets::identity(&manifest)?;
                    applied.push((apply.apply_seq(), identity));
                }
                applied.sort_by_key(|(apply_seq, _)| *apply_seq);
            }

            // Only a plan with tool routes sends calls anywhere else, and a long run has many
            // records. When no manifest of this run had routes, no call of it carries a route.
            if routed {
                let mut records = crate::store_tool_calls::run_records(&self.session, run_id)
                    .await
                    .map_err(|error| format!("{error:?}"))?
                    .unwrap_or_default();
                records.sort_unstable_by_key(|(seq, _)| *seq);
                let mut applied_before = 0usize;
                for (seq, record) in records {
                    let Record::ToolIntent(intent) = record else {
                        continue;
                    };
                    let Some(value) = intent.tool_route.as_ref() else {
                        // Calls without a route ran locally. Local modules come only from the
                        // run's start and the plan in force, never from an intermediate plan.
                        continue;
                    };
                    let route: ToolRoute = serde_json::from_value(value.parse())
                        .map_err(|error| format!("a tool call's route can't be read: {error}"))?;
                    while applied_before < applied.len() && applied[applied_before].0 <= seq {
                        applied_before += 1;
                    }
                    let identity = applied_before
                        .checked_sub(1)
                        .map(|at| &applied[at].1)
                        .or(start_identity.as_ref())
                        .ok_or_else(|| {
                            "a routed tool call has no plan in effect at its record".to_owned()
                        })?;
                    let module = intent
                        .module_id
                        .as_deref()
                        .ok_or_else(|| "a routed tool call names no module".to_owned())?;
                    let provider = intent
                        .tool_name
                        .as_deref()
                        .and_then(|tool| identity.get(tool))
                        .and_then(|tool| tool.module.as_deref())
                        .ok_or_else(|| {
                            "a routed tool call's tool is missing from its plan".to_owned()
                        })?;
                    targets.add(provider, Some(&route.value), module, identity);
                }
            }
        }
        let current: Option<&ManifestRef> = operations
            .plan
            .as_ref()
            .and_then(|plan| plan.current.as_ref());
        if let Some(current) = current {
            let manifest = broca_session_loop::run::stored_manifest(current, &self.parts)
                .map_err(|error| format!("{error:?}"))?;
            let identity = targets.add_tools(&manifest)?;
            targets.add_routes(&manifest, &identity)?;
        }
        Ok(targets.0)
    }
}

#[cfg(test)]
mod tests;

/// The modules found so far, each once, in the order they were found.
#[derive(Default)]
struct Targets(Vec<StopTarget>);

impl Targets {
    fn add(
        &mut self,
        provider: &str,
        peer: Option<&str>,
        module: &str,
        identity: &broca_core::capability::ToolManifest,
    ) {
        // An entry's key is (`provider`, `peer`). A module that got another id since the run
        // started is still the same provider.
        let known = |target: &StopTarget| {
            broca_protocol::same_module(&target.provider, provider)
                && target.peer.as_deref() == peer
        };
        if !self.0.iter().any(known) {
            self.0.push(StopTarget {
                provider: provider.to_owned(),
                peer: peer.map(str::to_owned),
                module: module.to_owned(),
                session_identity: identity.uses_session_identity(module),
            });
        }
    }

    /// What `manifest` says about tools and the identity that calls to a module carry, without
    /// adding `manifest`'s own tools: an intermediate plan routes calls without putting its local
    /// modules on the two lists.
    fn identity(manifest: &PlanManifest) -> Result<broca_core::capability::ToolManifest, String> {
        broca_core::capability::ToolManifest::from_shared_tools(Arc::clone(&manifest.tools))
            .with_plan_manifest(manifest)
            .map_err(|error| format!("the plan can't be read: {error}"))
    }

    /// Adds the modules of the tools in `manifest` and returns what it says about the identity that
    /// calls to a module carry.
    fn add_tools(
        &mut self,
        manifest: &PlanManifest,
    ) -> Result<broca_core::capability::ToolManifest, String> {
        let identity = Self::identity(manifest)?;
        for tool in manifest.tools.iter() {
            if let Some(module) = &tool.module {
                self.add(module, None, module, &identity);
            }
        }
        Ok(identity)
    }

    /// Adds the modules that the tool routes of `manifest` can send a call to instead of the tool's
    /// own, on other computers.
    fn add_routes(
        &mut self,
        manifest: &PlanManifest,
        identity: &broca_core::capability::ToolManifest,
    ) -> Result<(), String> {
        #[derive(serde::Deserialize)]
        struct Plan {
            #[serde(default)]
            tool_items: Vec<Item>,
        }
        #[derive(serde::Deserialize)]
        struct Item {
            provider: String,
            routes: Option<ToolRoutes>,
        }
        if !manifest.has_tool_routes() {
            return Ok(());
        }
        let plan: Plan = serde_json::from_str(manifest.plan.as_json_text())
            .map_err(|error| format!("the plan's tool routes can't be read: {error}"))?;
        for item in plan.tool_items {
            for value in item.routes.iter().flat_map(|routes| &routes.values) {
                // One of the names stands for this computer: calls go to the item's own module.
                if !broca_protocol::same_module(&value.provider, &item.provider) {
                    let peer = Some(value.value.as_str());
                    self.add(&item.provider, peer, &value.provider, identity);
                }
            }
        }
        Ok(())
    }
}
