//! Freezing the chat so that it can move to another harness, and lifting the freeze.
//!
//! The first freeze writes one record. From then on the chat takes no new message
//! (see `harness_freeze`), and what it accepted before runs to its end, except for a run that needs
//! a person (`broca_session_loop::freeze`). The coordinator repeats the request until the answer
//! says `idle`. Every answer is worked out from the session as it stands, so a repeated request, a
//! restart in between and a second coordinator task all get the same truth. That includes `idle`
//! itself: it says that no unfinished run and no queued message that starts one is left. Both are
//! in the session's records, and a frozen session takes neither, so nothing starts afterwards.
//!
//! An idle answer to a request for sealed history also names the chat's closed parts. For that the
//! actor first does what the next step's boundary would do: it applies the view the compaction
//! provider handed over last, and seals the history before that view's cut. The closed parts end
//! where that ordinary seal ends; a freeze never picks another place.
//!
//! The parts it named stay the answer to the request key that froze the chat, whatever view
//! arrives later. A coordinator that had the chat summarized under the freeze asks for the same
//! move with another key, and that request is a step's boundary of its own.

use broca_session_loop::{compaction, Writer as _};
use broca_session_store::backend::SessionBackend;
use broca_session_store::record::{HarnessFrozen, HarnessThawed, Record};
use broca_session_store::session::{NoPartRef, PartError};
use cortexkit_role_llm_runner::sealed::{
    check_parts, Formats, FreezeAnswer, FreezeRequest, FreezeSealedAnswer, FreezeThrough,
    SealedPart,
};

use super::StoreActor;
use crate::chat_parts::formats::ChatFormats;
use crate::harness_move::{
    check_caller, check_names, AbortRequest, MoveAnswer, MoveCaller, MoveOutcome, MoveRefusal,
    MoveRequest,
};
use crate::move_package::{part_ref, view_cuts};
use crate::store_open::{left, PART_STORE};

mod arrived;
mod fits;

fn unavailable(what: &str, error: impl std::fmt::Debug) -> MoveRefusal {
    tracing::warn!(target: "broca.store_actor", ?error, what, "a chat's move to another harness could not go on");
    MoveRefusal::Unavailable(format!("{what}; try again"))
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Serves one request and answers `reply`.
    pub(super) async fn harness_move(
        &mut self,
        caller: MoveCaller,
        request: MoveRequest,
        reply: tokio::sync::oneshot::Sender<MoveOutcome>,
    ) {
        let mut thawed = false;
        let allowed = self
            .ownership()
            .map_err(|error| unavailable("the session's owner could not be read", error))
            .and_then(|ownership| check_caller(&ownership, &caller));
        let answer = match (allowed, request) {
            (Err(MoveRefusal::NotPermitted), MoveRequest::Abort(request))
                if self.empty()
                    && self.session.operations().imported_ids.is_none()
                    && self.session.operations().harness_freeze.is_none() =>
            {
                self.abort_empty_destination(&caller, &request).await
            }
            (Err(refusal), _) => Err(refusal),
            (Ok(()), MoveRequest::Freeze(request)) => {
                self.freeze_for_move(request).await.map(MoveAnswer::Freeze)
            }
            (Ok(()), MoveRequest::Abort(request)) => {
                let move_id = request.move_id.clone();
                match self.thaw(request).await {
                    Ok(true) => {
                        thawed = true;
                        Ok(MoveAnswer::Aborted)
                    }
                    Ok(false) => self.drop_arrived(&move_id, &caller).await,
                    Err(refusal) => Err(refusal),
                }
            }
        };
        if let (true, Some(registry)) = (thawed, &self.registry) {
            // The packages made under the freeze can't be read any more.
            registry.drop_packages(&self.key);
        }
        let _ = reply.send(Some(answer));
        if thawed {
            self.go_on_after_thaw().await;
        }
    }

    /// A refused import can leave the destination open but without a first sender.
    /// The coordinator cancels on its own route, possibly after the staged scope
    /// has gone. The address reservation identifies it for this no-op only.
    async fn abort_empty_destination(
        &self,
        caller: &MoveCaller,
        request: &AbortRequest,
    ) -> Result<MoveAnswer, MoveRefusal> {
        use broca_protocol::SendScope;

        let reservation = self
            .scope_reservation()
            .await
            .map_err(|error| unavailable("the destination reservation could not be read", error))?
            .ok_or(MoveRefusal::NotPermitted)?;
        if caller.principal.as_ref() != Some(&reservation.owner) {
            return Err(MoveRefusal::NotPermitted);
        }
        match &caller.scope {
            SendScope::Unstamped => {}
            SendScope::Stamped(bind)
                if bind.scope.owner == reservation.owner
                    && bind.scope.scope_ref == reservation.scope_ref
                    && bind.scope.run_id.is_none()
                    && bind.scope.flow_id.is_none() => {}
            _ => return Err(MoveRefusal::NotPermitted),
        }
        check_names(&request.move_id, &request.request_key)?;
        if self.session.poisoned() {
            return Err(MoveRefusal::Unavailable(
                "the session is closing after a failed write; try again".into(),
            ));
        }
        Ok(MoveAnswer::Aborted)
    }

    pub(super) async fn freeze_for_move(
        &mut self,
        request: FreezeRequest,
    ) -> Result<FreezeAnswer, MoveRefusal> {
        check_names(&request.move_id, &request.request_key)?;
        if request.sealed.is_none() && !self.session.earlier().is_empty() {
            return Err(MoveRefusal::SealedHistoryRequired);
        }
        if self.session.poisoned() {
            return Err(MoveRefusal::Unavailable(
                "the session is closing after a failed write; try again".into(),
            ));
        }
        match &self.session.operations().harness_freeze {
            Some(freeze) if freeze.move_id() == request.move_id => {}
            Some(freeze) if freeze.request_key() == request.request_key => {
                return Err(MoveRefusal::KeyReused)
            }
            Some(_) => return Err(MoveRefusal::Conflict),
            None => {
                if self.ended_move_used(&request.request_key).await? {
                    return Err(MoveRefusal::KeyReused);
                }
                let record = Record::HarnessFrozen(HarnessFrozen {
                    move_id: request.move_id.clone(),
                    request_key: request.request_key.clone(),
                });
                self.append_own(record)
                    .await
                    .map_err(|error| unavailable("the freeze could not be saved", error))?;
                // Each clears its timer if the freeze stops what it was armed for: a sign-in's
                // recheck, a spending limit's, the idle cache's warm-up.
                self.arm_account_limit().await;
                self.arm_spend_limit(false).await;
                self.arm_idle_warm().await;
            }
        }
        self.frozen_answer(&request).await
    }

    /// Whether the newest move this session was frozen for and released from used `key`. A freeze
    /// request can arrive again after its move was aborted. Taken for a new one, it would freeze a
    /// chat nobody is moving any more, with nobody to lift it.
    ///
    /// A session that was never frozen reads nothing: its head names no freeze. Another one reads
    /// its ledger back to its last freeze, once for each first freeze.
    async fn ended_move_used(&self, key: &str) -> Result<bool, MoveRefusal> {
        let frozen_before = self
            .session
            .head()
            .features
            .iter()
            .any(|feature| feature == broca_records::floor::HARNESS_FREEZE_FEATURE);
        if !frozen_before {
            return Ok(false);
        }
        let tail = self
            .session
            .ledger_tail_until(|record| matches!(record, Record::HarnessFrozen(_)))
            .await
            .map_err(|error| unavailable("the session's last move could not be read", error))?;
        Ok(tail.iter().any(|(_, record)| match record {
            Record::HarnessFrozen(frozen) => frozen.request_key == key,
            Record::HarnessThawed(thawed) => thawed.request_key == key,
            _ => false,
        }))
    }

    async fn frozen_answer(
        &mut self,
        request: &FreezeRequest,
    ) -> Result<FreezeAnswer, MoveRefusal> {
        if self.run.is_none() && self.unfinished_run().is_none() {
            // Starts what the queue still holds, and ends the messages whose time has passed.
            self.drain().await;
        }
        let mut answer = FreezeAnswer::new(false, self.waiting_messages()?);
        if self.run.is_some() {
            return Ok(answer);
        }
        if let Some(run) = self.unfinished_run() {
            let reported = self.pause_to_report(run);
            answer.paused = reported.map(|reason| reason.as_str().to_owned());
            return Ok(answer);
        }
        // An idle chat can be left at once, so both ask the same: does this process still do
        // something for the chat, and can a waiting message still start a run?
        let unfinished = self
            .work_in_progress()
            .or_else(|| left::unfinished(self.session.operations()));
        // A view that was handed over isn't answered yet.
        if unfinished.is_some() || !self.pending_views.is_empty() || self.summary_build.is_some() {
            return Ok(answer);
        }
        if let Some(sealed) = &request.sealed {
            self.settle_history(&request.request_key).await?;
            if let Some(parts) = self.closed_parts().await? {
                let fits = self.last_request_fits(sealed.input_limit).await?;
                let formats = self.formats().await?;
                answer.sealed = Some(FreezeSealedAnswer::new(parts, fits).with_formats(formats));
            }
        }
        answer.idle = true;
        answer.through = self.newest_message().await?;
        Ok(answer)
    }

    /// What this process still does for the session beside what its records say.
    pub(super) fn work_in_progress(&self) -> Option<&'static str> {
        if self.run.is_some() {
            Some(broca_wire::agent_data::busy::reason_codes::RUN_ACTIVE)
        } else if self.warm.is_some() {
            // Its record isn't written yet.
            Some("cache_warm")
        } else if self.media_build.is_some() || self.media_waiting.is_some() {
            Some("send_queued")
        } else if self.stop_alls.hold_runs() {
            // The session's modules are being asked to stop its work.
            Some("stop_all")
        } else {
            None
        }
    }

    /// How many accepted messages no run has taken yet. One that only rides along with a run that
    /// something else starts counts too: under a freeze no such run comes, and the coordinator
    /// has to see what would stay behind. The compaction provider's own notes don't count: the
    /// provider sends them again wherever the chat goes on.
    fn waiting_messages(&self) -> Result<u64, MoveRefusal> {
        let provider = crate::store_entries::frozen_provider(&self.parts, &self.session)
            .map_err(|error| unavailable("the session's plan could not be read", error))?;
        let counts = |sender: &Option<String>| match (&provider, sender) {
            (Some(provider), Some(sender)) => !broca_protocol::same_module(provider, sender),
            _ => true,
        };
        let queue = &self.session.operations().queue;
        let queued = queue.iter().filter(|pending| counts(&pending.sender));
        let steers = self.unfinished_run().map_or(0, |run| {
            let steers = run.pending_steers.iter();
            steers.filter(|steer| counts(&steer.sender)).count()
        });
        Ok((queued.count() + steers) as u64)
    }

    /// Applies the view the provider handed over last, and seals the history before its cut, if the
    /// request with `request_key` may.
    async fn settle_history(&mut self, request_key: &str) -> Result<(), MoveRefusal> {
        let state = std::sync::Arc::clone(&self.compaction_session);
        let key = self.key.clone();
        let parts = self.parts.clone();
        let fits = Box::pin(compaction::apply_between_runs(
            &mut self.session,
            &parts,
            &key,
            &state,
        ))
        .await
        .map_err(|error| unavailable("the newest compaction view could not be applied", error))?;
        if !fits {
            tracing::info!(
                target: "broca.store_actor",
                session = %self.key.session,
                "the newest compaction view no longer fits; the chat moves under the applied one"
            );
        }
        if !compaction::cut_waits(&self.session, &state) || !self.may_seal(request_key).await? {
            return Ok(());
        }
        let now = (self.now_ms)();
        let sealed = Box::pin(compaction::seal_between_runs(
            &mut self.session,
            &parts,
            &state,
            now,
        ))
        .await;
        self.absorb_media();
        self.collect_due = true;
        sealed.map_err(|error| unavailable("the chat's closed messages could not be sealed", error))
    }

    /// Whether the freeze request with `request_key` may still seal.
    ///
    /// The key that froze the chat seals only once after the later of the freeze and the last
    /// turn's end: whoever repeats it asks for the parts it was told, which mustn't change when a
    /// view arrives afterwards. A seal moves every ledger record out of the open log, so either
    /// record there means that none ran since. A chat that had nothing to seal then still seals its
    /// first cut under that key: an applied cut without a border couldn't be named at all.
    ///
    /// Any other key always may. Its coordinator let the chat be summarized under the freeze and
    /// wants the parts to end at the new view's cut. Such a key isn't recorded, so repeated after
    /// yet another view it names a later end again.
    async fn may_seal(&self, request_key: &str) -> Result<bool, MoveRefusal> {
        let freeze = self.session.operations().harness_freeze.as_ref();
        if freeze.is_some_and(|freeze| freeze.request_key() != request_key) {
            return Ok(true);
        }
        let last_run = self
            .session
            .operations()
            .run
            .as_ref()
            .map(|run| &run.run_id);
        let records = self
            .session
            .open_log_records()
            .await
            .map_err(|error| unavailable("the session's log could not be read", error))?;
        Ok(records.iter().any(|(_, record)| match record {
            Record::HarnessFrozen(_) => true,
            Record::RunEnd(end) => Some(&end.run_id) == last_run,
            _ => false,
        }))
    }

    /// The chat's closed parts in order: the earlier ones the session was started with, then its
    /// own sealed history. Empty when it has neither, because nothing was cut away yet.
    ///
    /// `None` when there are closed messages that can't be named, or a cut that nothing could be
    /// sealed before. A session without earlier parts holds the whole chat, so the coordinator can
    /// still move every message. With earlier parts that would lose the older messages, so it is
    /// refused.
    async fn closed_parts(&self) -> Result<Option<Vec<SealedPart>>, MoveRefusal> {
        let earlier = self.session.earlier();
        let mut parts: Vec<SealedPart> = earlier
            .iter()
            .map(|earlier| part_ref(&earlier.store, &earlier.part))
            .collect();
        let unnamed = match self.session.sealed_part().await {
            Ok(own) => {
                parts.extend(own.map(|own| part_ref(PART_STORE, &own)));
                if parts.is_empty() {
                    match view_cuts(&self.session).await {
                        Ok(false) => return Ok(Some(parts)),
                        Ok(true) => "cut_not_sealed",
                        Err(error) => {
                            return Err(unavailable("the applied view could not be read", error))
                        }
                    }
                } else {
                    match check_parts(&parts) {
                        Ok(()) => return Ok(Some(parts)),
                        Err(_) => "incomplete",
                    }
                }
            }
            Err(NoPartRef::Session(error)) => {
                return Err(unavailable(
                    "the chat's closed messages could not be read",
                    error,
                ))
            }
            Err(NoPartRef::NoFacts { .. }) => "no_message_ids",
            Err(NoPartRef::CallsUnanswered { .. }) => "calls_unanswered",
            Err(NoPartRef::EnrollmentNotSealed) => "enrollment_not_sealed",
        };
        tracing::info!(
            target: "broca.store_actor",
            session = %self.key.session,
            reason = unnamed,
            "the chat's own closed messages can't be named for a move"
        );
        if earlier.is_empty() {
            Ok(None)
        } else {
            Err(MoveRefusal::SealedHistoryUnavailable { reason: unnamed })
        }
    }

    /// The formats that a reader of the frozen chat has to know. Whoever moves the chat compares
    /// them with what the new runner reads, so without them there is no answer yet.
    async fn formats(&self) -> Result<Formats, MoveRefusal> {
        let chat = ChatFormats::of(&self.session);
        let of_parts = match &self.earlier_messages {
            _ if chat.parts.is_empty() => Ok(Formats::new()),
            Some(earlier) => earlier.formats(&chat.parts).await,
            None => Err(PartError::Io),
        };
        let of_parts = of_parts
            .map_err(|error| unavailable("the chat's earlier parts could not be read", error))?;
        Ok(chat.with(&of_parts))
    }

    /// The chat's newest message. With none in this session yet, the last one of its earlier parts.
    async fn newest_message(&self) -> Result<Option<FreezeThrough>, MoveRefusal> {
        let newest = self.session.conversation().placed;
        if newest < self.session.first_ordinal() {
            return Ok(self.session.earlier().last().map(|earlier| {
                let through = &earlier.part.through;
                FreezeThrough::new(through.mid.clone(), through.ordinal)
            }));
        }
        let mid = self
            .session
            .entry_mid_at(newest)
            .await
            .map_err(|error| unavailable("the newest message could not be read", error))?;
        Ok(mid.map(|mid| FreezeThrough::new(mid, newest)))
    }

    /// Whether the view that applies has shaped no request yet, because a freeze applied it with
    /// no run going. The next run then rewrites the prompt from it, as it does when the view still
    /// waits at the run's start.
    pub(super) fn applied_view_unsent(&self) -> bool {
        let applied = self.session.operations().view_applied.as_ref();
        let Some(applied) = applied.filter(|applied| applied.step_id == compaction::NO_STEP) else {
            return false;
        };
        let answered = self
            .session
            .conversation()
            .entries
            .iter()
            .rev()
            .filter_map(|entry| entry.facts.as_ref())
            .find(|facts| facts.native);
        answered.is_some_and(|facts| {
            facts
                .generated_under
                .as_ref()
                .map_or(0, |view| view.version)
                != applied.view.version
        })
    }

    /// Lifts the freeze of `request`'s move. `Ok(false)` when this session isn't frozen for that
    /// move, which leaves nothing to do: it never was, or it was released before.
    pub(super) async fn thaw(&mut self, request: AbortRequest) -> Result<bool, MoveRefusal> {
        check_names(&request.move_id, &request.request_key)?;
        let Some(freeze) = &self.session.operations().harness_freeze else {
            return Ok(false);
        };
        if freeze.request_key() == request.request_key {
            return Err(MoveRefusal::KeyReused);
        }
        if freeze.move_id() != request.move_id {
            return Ok(false);
        }
        self.append_own(Record::HarnessThawed(HarnessThawed {
            move_id: request.move_id,
            request_key: request.request_key,
        }))
        .await
        .map_err(|error| unavailable("the end of the freeze could not be saved", error))?;
        Ok(true)
    }

    /// Goes on with what the freeze held back. A run that is going does so by itself. A parked
    /// chat is in the state an open finds after a restart, and goes on by the same rules: pauses
    /// get their timers back, a stopped run resumes, waiting messages run. A saved late result is
    /// taken by the command loop, which looks for one after every command.
    pub(super) async fn go_on_after_thaw(&mut self) {
        if self.run.is_some() {
            return;
        }
        self.recover().await;
        // Recovery arms a sign-in pause only for its first check after an open. A check that
        // already answered keeps its own time.
        self.arm_account_limit().await;
        self.arm_idle_warm().await;
    }
}
