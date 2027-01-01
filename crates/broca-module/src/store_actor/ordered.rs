//! Sends whose `delivery` is an ordered list of modes, on a session kept in the session store.
//!
//! Admission checks owner access with `broca_core::scope_admission::decide_owner_access`, uses
//! the plan's current senders from `broca_session_loop::plan::senders`, and applies
//! llm-runner's `admit_delivery`, `legacy_equivalent` and `render`, plus broca-core's
//! `OrderedSend::replaced_by` and `DeliveryOrder::expired_at`.
//!
//! An admitted send is written as `DeliveryOrdered` then `QueuedSend`, durable before the
//! reply, in one batch with the `SendEnded` of the send it supersedes (first) and its own
//! `SendEnded` when it arrives expired (last). It waits in the session's queue, built by
//! `Operations::queue`: the running run reads it at each boundary and delivers it in the
//! first mode in its list that is possible there, using the same protocol as steers. An order
//! naming `idle_start` starts a run on an idle session as the queue drains. An order without
//! one never starts a run and stays queued across runs until a boundary delivers it or a drain
//! finds it expired.

use broca_core::tool_plane::SteerYield;
use broca_protocol::{
    BindPrincipal, DeliveryMode, DeliveryOrder, RunId, SubmissionId, SubmissionRequest,
};
use broca_records::record::SendEndReason;
use broca_session_loop::parts::PartReadError;
use broca_session_loop::queue;
use broca_session_loop::writer::Writer;
use broca_session_store::backend::SessionBackend;
use broca_session_store::idindex::IdKind;
use broca_session_store::record::{DeliveryOrdered, Record, SendEnded};
use broca_session_store::session::SessionError;
use cortexkit_role_llm_runner::delivery_order as role;
use cortexkit_role_llm_runner::errors;
use tokio::sync::oneshot;

use super::{
    queue_identity::opted_in,
    queued::{unprepared, unsaved, Repeat},
    read_failed,
    selected_turn::PendingOriginal,
    send_media, service_tier, session_model, warn_refusal, Start, StoreActor, READ_PLAN_RETRY,
    RUN_SETTINGS, SAVE_SEND_FAILED, SEND_RECORD,
};
use crate::actor::pre_user::SentWords;
use crate::actor::{SendOutcome, StringSender};
pub(super) use crate::store_send_waits::joins_a_run;

pub(super) type OrderedStarts = std::sync::Mutex<std::collections::HashMap<String, (u64, bool)>>;

/// One ordered send waiting in the queue, read back from its records.
pub(super) struct QueuedOrder {
    pub submission_id: String,
    pub order: DeliveryOrder,
    pub service_tier_level: Option<String>,
    /// Whose dedupe key it carries: the plan-named sender its order names, else the principal
    /// it was queued under.
    pub principal: Option<BindPrincipal>,
    pub message_marks: Option<serde_json::Value>,
}

/// Which queued sends reserve a turn on the idle session. A held send reserves its place without
/// starting. A send's own submission cannot make its retry busy during scope admission.
pub(super) enum QueueRunStarts {
    None,
    OnlyThisSend,
    AnotherSend,
}

#[derive(Default)]
pub(super) struct OrderedOrigin {
    pub(super) ordered_by: Option<BindPrincipal>,
    /// True only when the send arrived as Broca's notice, before any plan-sender translation.
    pub(super) late_notice: bool,
}

pub(super) fn internal_late_notice(
    scope: &broca_protocol::SendScope,
    key: &crate::session_cmd::SendKey,
) -> bool {
    *scope == broca_protocol::SendScope::Internal
        && key
            .send_id()
            .is_some_and(crate::late_results_puller::is_notice_send_id)
}

/// The wall clock an ordered send's expiry is compared against.
pub(super) fn now_ms() -> u64 {
    broca_core::clock::epoch_millis().unwrap_or(0)
}

#[cfg(test)]
thread_local! {
    /// How many queued orders this thread read back from their records, for tests pinning how
    /// many a send reads.
    pub(super) static ORDER_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Simulates failure to read one submission's order without changing the folded queue.
    #[cfg(feature = "test-clock")]
    pub(super) static ORDER_READ_ERROR: std::cell::RefCell<Option<(String, PartReadError)>> = const { std::cell::RefCell::new(None) };
}

/// The `SendEnded` record ending `submission_id` undelivered for `reason`.
pub(super) fn ended(submission_id: &str, reason: &SendEndReason) -> Result<Record, String> {
    Ok(Record::SendEnded(SendEnded {
        submission_id: submission_id.to_owned(),
        reason: Some(serde_json::to_value(reason).map_err(|error| error.to_string())?),
    }))
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// The session's owner summary for the owner check, with the sender policy its latest
    /// accepted refresh set.
    fn sender_ownership(&self) -> Result<broca_core::SessionOwnershipV1, SendOutcome> {
        broca_session_loop::owner::ownership_with_plan(self.session.operations(), &self.parts)
            .map_err(|error| {
                warn_refusal(
                    &self.key,
                    self.session
                        .operations()
                        .run
                        .as_ref()
                        .map(|run| run.run_id.as_str()),
                    "read the session's history for the sender check",
                    error,
                );
                SendOutcome::Transient(
                    "broca could not check who can send to this session. Try again.".into(),
                )
            })
    }

    /// The modules other than the owner whose sends the session admits, from its current plan
    /// (the latest accepted refresh's, else the first run's), and whether a refresh set them.
    /// Every sender read goes through here.
    fn plan_senders(&self) -> Result<PlanSenders, SendOutcome> {
        let operations = self.session.operations();
        Ok(PlanSenders {
            senders: broca_session_loop::plan::senders(operations, &self.parts).map_err(
                |error| {
                    warn_refusal(
                        &self.key,
                        operations.run.as_ref().map(|run| run.run_id.as_str()),
                        "read the session's plan senders",
                        error,
                    );
                    SendOutcome::Transient(READ_PLAN_RETRY.into())
                },
            )?,
            refreshed: broca_session_loop::plan::refreshed(operations),
        })
    }

    pub(super) fn check_notice_yield(
        &self,
        request: &SubmissionRequest,
        delivery: broca_protocol::Delivery,
        order: Option<&DeliveryOrder>,
        proposed: Option<&broca_records::record::PlanManifest>,
    ) -> Result<(), SendOutcome> {
        let ownership = self.ownership().map_err(SendOutcome::Transient)?;
        // A repeat can carry a manifest fetched before the first run froze its plan. Once
        // admitted, only the stored policy (including a pending refresh) can grant a yield.
        let proposed = proposed.filter(|_| self.session.operations().owner.needs_admission());
        let senders = if request.urgent_yield && proposed.is_none() {
            self.plan_senders()?.senders
        } else {
            Vec::new()
        };
        let scope_owner =
            crate::notice_yield::scope_owner(ownership.scope.as_ref(), &request.scope);
        crate::notice_yield::check(
            proposed,
            scope_owner.as_deref(),
            request.urgent_yield,
            request.principal.as_ref(),
            delivery,
            order,
            &senders,
        )
    }

    /// Whether a steer from `sender` carrying `marks` is the person's own message (llm-runner
    /// `call_yield`): `sender` is a module the session's plan marks `person`, and the message is
    /// neither a notice nor words spoken for an agent. A plan that can't be read names no one.
    pub(super) fn is_person_steer(
        &self,
        sender: Option<&BindPrincipal>,
        marks: Option<&broca_protocol::MessageMarks>,
    ) -> bool {
        let Some(BindPrincipal::Reserved { module_id }) = sender else {
            return false;
        };
        if marks.is_some_and(|marks| marks.notice || marks.speaks_for.is_some()) {
            return false;
        }
        self.plan_senders().is_ok_and(|plan| {
            plan.senders.iter().any(|listed| {
                broca_protocol::same_module(&listed.module, module_id) && listed.person
            })
        })
    }

    /// Use the queued receipt's display sender, not the run's principal, which may be the owner
    /// acting for a named sender. Classify the marks the queued send would actually retain. Only an
    /// interrupt stops anything, so the caller asks this of nothing else.
    pub(super) fn is_person_interrupt(
        &self,
        send: &broca_session_store::record::QueuedSend,
    ) -> bool {
        let sender = send.receipt.as_ref().and_then(|receipt| {
            serde_json::from_value::<BindPrincipal>(receipt.parse().get("sent_by")?.clone()).ok()
        });
        self.is_person_queued_sender(sender.as_ref(), send.message_marks.as_ref())
    }

    pub(super) fn is_person_queued_sender(
        &self,
        sender: Option<&BindPrincipal>,
        marks: Option<&serde_json::Value>,
    ) -> bool {
        let marks = match marks
            .map(|marks| serde_json::from_value(marks.clone()))
            .transpose()
        {
            Ok(marks) => marks,
            Err(_) => return false,
        };
        self.is_person_steer(sender, marks.as_ref())
    }

    /// Called for steer-first deliveries, after the sender has been checked. Urgent hand-back
    /// does not depend on who spoke the message or whether it was marked as a notice.
    pub(super) fn steer_yield(
        &self,
        urgent: bool,
        sender: Option<&BindPrincipal>,
        marks: Option<&broca_protocol::MessageMarks>,
    ) -> Option<SteerYield> {
        if urgent {
            Some(SteerYield::UrgentNotice)
        } else {
            self.is_person_steer(sender, marks)
                .then_some(SteerYield::PersonMessage)
        }
    }

    /// How a send with a string `delivery` is admitted: the owner, or a caller allowed by the
    /// owner check, keeps its delivery unchanged. For a plan-named module, `queue` and `steer`
    /// map to the lists they represent (`[idle_start]` and `[steer, idle_start]`);
    /// `interrupt` continues under the session's frozen principal. Each is allowed only by its
    /// grant (`admit_delivery`). Once a refresh has set the session's senders, a module it
    /// doesn't name is refused.
    pub(super) fn string_sender(
        &self,
        principal: Option<&BindPrincipal>,
        scope: &broca_protocol::SendScope,
        delivery: broca_protocol::Delivery,
    ) -> Result<StringSender, SendOutcome> {
        let Some(BindPrincipal::Reserved { module_id }) = principal else {
            return Ok(StringSender::Owner);
        };
        let ownership = self.sender_ownership()?;
        if broca_core::scope_admission::decide_owner_access(&ownership, principal, scope).is_ok() {
            return Ok(StringSender::Owner);
        }
        let PlanSenders { senders, refreshed } = self.plan_senders()?;
        // Without a sender policy from a refresh, a module the plan doesn't name is left to the
        // owner check further on.
        if !senders
            .iter()
            .any(|sender| broca_protocol::same_module(&sender.module, module_id))
        {
            if refreshed {
                return Err(SendOutcome::DeliveryRefused {
                    code: errors::SCOPE_OWNER_MISMATCH,
                    field: "delivery",
                    message: format!(
                        "the session's plan does not name module {module_id} as a sender"
                    ),
                });
            }
            return Ok(StringSender::Owner);
        }
        let frozen = frozen_principal(&ownership)?;
        let role_delivery = match delivery {
            broca_protocol::Delivery::Queue => cortexkit_role_llm_runner::send::Delivery::Queue,
            broca_protocol::Delivery::Steer => cortexkit_role_llm_runner::send::Delivery::Steer,
            broca_protocol::Delivery::Interrupt => {
                cortexkit_role_llm_runner::send::Delivery::Interrupt
            }
        };
        // The contract compares ids exactly; a renamed module's two ids compare as one.
        role::admit_delivery(
            broca_protocol::canonical_module(module_id),
            Some(&frozen.canonical_owner_string()),
            &broca_core::delivery_order::canonical_senders(&senders),
            role_delivery,
        )
        .map_err(|(code, field)| SendOutcome::DeliveryRefused {
            code,
            field: field.unwrap_or("delivery"),
            message: format!(
                "the session's plan does not let module {module_id} send delivery {}",
                delivery.as_str()
            ),
        })?;
        Ok(match role::legacy_equivalent(role_delivery) {
            Some(modes) => StringSender::AsOrder(DeliveryOrder {
                modes,
                dedupe_key: None,
                expires_at_ms: None,
                template: None,
            }),
            None => StringSender::Interrupt(frozen),
        })
    }

    /// Whether an ordered send comes from the session's owner (`Ok(None)`), from a plan-named
    /// sender (`Ok(Some(the session's frozen principal))`, which the send continues under), or
    /// is refused: the sender is the route's attested principal, and only a sender the plan
    /// grants `idle_start` may send a list naming it.
    pub(super) fn ordered_sender(
        &self,
        request: &SubmissionRequest,
        order: &DeliveryOrder,
        key: &crate::session_cmd::SendKey,
    ) -> Result<Option<BindPrincipal>, SendOutcome> {
        self.delivery_sender(request, order.starts_runs(), Some(key))
    }

    /// Authorize an `idle_start` without turning the request into an ordered delivery.
    pub(super) fn selected_turn_sender(
        &self,
        request: &SubmissionRequest,
    ) -> Result<Option<BindPrincipal>, SendOutcome> {
        self.delivery_sender(request, true, None)
    }

    fn delivery_sender(
        &self,
        request: &SubmissionRequest,
        starts_runs: bool,
        ordered_key: Option<&crate::session_cmd::SendKey>,
    ) -> Result<Option<BindPrincipal>, SendOutcome> {
        let ownership = self.sender_ownership()?;
        if broca_core::scope_admission::decide_owner_access(
            &ownership,
            request.principal.as_ref(),
            &request.scope,
        )
        .is_ok()
        {
            return Ok(None);
        }
        let refused = |code: &'static str, message: String| SendOutcome::DeliveryRefused {
            code,
            field: "delivery",
            message,
        };
        let Some(BindPrincipal::Reserved { module_id }) = &request.principal else {
            return Err(refused(
                errors::SCOPE_OWNER_MISMATCH,
                if ordered_key.is_some() {
                    "only the session's owner or a module its plan names may send with an ordered delivery list"
                } else {
                    "only the session's owner or a module its plan names may send with selected_turn"
                }.into(),
            ));
        };
        let senders = self.plan_senders()?.senders;
        let Some(sender) = senders
            .iter()
            .find(|sender| broca_protocol::same_module(&sender.module, module_id))
        else {
            // Broca's own delivery of a handed-back call's late result (llm-runner `call_yield`):
            // the contract sends it as the call's provider whether or not the plan names that
            // module. A caller never sends with the internal scope: serve sets every caller's
            // scope from its route, so only broca's own code makes one; this one also carries
            // the notice's send id. It never starts a run for a module the plan doesn't name; it
            // waits for the session's next run.
            if ordered_key.is_some_and(|key| internal_late_notice(&request.scope, key)) {
                if starts_runs {
                    return Err(refused(
                        errors::INVALID_PARAMS,
                        format!("the session's plan does not let module {module_id} start runs"),
                    ));
                }
                return frozen_principal(&ownership).map(Some);
            }
            return Err(refused(
                errors::SCOPE_OWNER_MISMATCH,
                format!("the session's plan does not name module {module_id} as a sender"),
            ));
        };
        if starts_runs && !sender.idle_start {
            return Err(refused(
                errors::INVALID_PARAMS,
                format!("the session's plan does not let module {module_id} start runs"),
            ));
        }
        frozen_principal(&ownership).map(Some)
    }

    /// Places the text of the send's template in its input. A keyed send whose key already
    /// names a recorded send takes the text that send rendered at its admission, which its
    /// queued record keeps: the retry is compared with, and answered from, that send. Rendered
    /// again against today's view, a part a compaction has cut since would refuse the retry as
    /// gone, and a part shown under another number would change the text, though the send was
    /// already made.
    pub(super) async fn ordered_template_input(
        &self,
        request: &mut SubmissionRequest,
        template: &role::TemplateUse,
        (assigned, run_id): (Option<&broca_protocol::RunId>, &broca_protocol::RunId),
        key: &crate::actor::SendKey,
        phases: &mut super::send_preview::SendPhases,
    ) -> Result<(), SendOutcome> {
        if key.is_keyed() {
            let (run_id, _) = send_phase!(
                phases,
                SenderLookup,
                self.sender_run_id(assigned, run_id, key, request.principal.as_ref())
                    .await
            )
            .map_err(|error| {
                warn_refusal(
                    &self.key,
                    Some(&run_id.0),
                    "look up a keyed ordered send's run id",
                    &error,
                );
                read_failed(&error, SEND_RECORD)
            })?;
            let submission_id = format!("sub-{}", run_id.0);
            let records = send_phase!(
                phases,
                QueueLookup,
                self.session
                    .find_id(IdKind::SubmissionId, &submission_id)
                    .await
            )
            .map_err(|error| {
                let error = PartReadError::session(&error);
                warn_refusal(
                    &self.key,
                    Some(&run_id.0),
                    "find the queued record for an ordered send",
                    &error,
                );
                read_failed(&error, SEND_RECORD)
            })?;
            let current = self.session.operations().pending_queued_records(
                &records,
                &submission_id,
                self.reads_selected_turns(),
            );
            let records = current.unwrap_or(&records);
            if let Some(send) = records.iter().find_map(|(_, record)| match record {
                Record::QueuedSend(send) => Some(send),
                _ => None,
            }) {
                request.input = queue::request_of(send, &self.parts)
                    .map_err(|error| {
                        warn_refusal(
                            &self.key,
                            Some(&run_id.0),
                            "read an ordered send's queued request",
                            &error,
                        );
                        read_failed(&error, SEND_RECORD)
                    })?
                    .input;
                return Ok(());
            }
            if current.is_some() {
                return Err(read_failed(
                    &super::queued::missing_queued_record(&submission_id),
                    SEND_RECORD,
                ));
            }
        }
        self.render_ordered_template(request, template, phases)
            .await
    }

    /// Renders the send's template once, at admission, from the attested sender's plan entry.
    /// The queued request carries the text, so a later boundary places those bytes without
    /// rendering the slots again. A `part_tag` slot renders the number the session's next
    /// request shows for the part it names ([`Self::shown_numbers`]); a part that request
    /// doesn't show ends the send `template_part_gone`, naming the slot.
    async fn render_ordered_template(
        &self,
        request: &mut SubmissionRequest,
        template: &role::TemplateUse,
        phases: &mut super::send_preview::SendPhases,
    ) -> Result<(), SendOutcome> {
        let refused = |problem: String| SendOutcome::DeliveryRefused {
            code: errors::INVALID_PARAMS,
            field: "template",
            message: format!("cannot render the sender's template: {problem}"),
        };
        let Some(BindPrincipal::Reserved { module_id }) = &request.principal else {
            return Err(refused("no template is declared for this caller".into()));
        };
        let senders = self.plan_senders()?.senders;
        let templates = senders
            .iter()
            .find(|sender| broca_protocol::same_module(&sender.module, module_id))
            .map(|sender| sender.templates.as_slice())
            .unwrap_or_default();
        let numbers = if templates
            .iter()
            .filter(|declared| declared.id == template.id)
            .flat_map(|declared| declared.slots.values())
            .any(|slot| matches!(slot, role::Slot::PartTag))
        {
            #[cfg(test)]
            super::harness_freeze::TEMPLATE_PROJECTIONS.with(|count| count.set(count.get() + 1));
            send_phase!(phases, OrderedProjection, self.shown_numbers().await)
                .map_err(SendOutcome::Error)?
        } else {
            Default::default()
        };
        let text = match role::render(templates, template, |part| {
            broca_core::compaction_v2::shown::lookup(&numbers, &part.mid, &part.part)
        }) {
            Ok(text) => text,
            Err(role::TemplateProblem::PartGone(slot)) => {
                return Err(SendOutcome::TemplatePartGone { slot })
            }
            Err(problem) => return Err(refused(format!("{problem:?}"))),
        };
        request.input = vec![broca_protocol::Message::new(
            broca_protocol::Role::User,
            vec![broca_protocol::ContentBlock::Text { text: text.into() }],
        )];
        Ok(())
    }

    /// The number the session's next request shows for each part, by its message id and part
    /// id, for a template's `part_tag` slots: that request renders the newest accepted compaction
    /// view when
    /// it still passes the boundary check under the latest run's frozen rules, else the applied
    /// one (`compaction_v2::shown::next_request`). The views come from the compaction state this
    /// actor keeps for the session, read from the open log the first time, as
    /// `session.apply_view` reads it; the entries are the session's own. A session with no
    /// compaction provider has no views, and its next request shows every part's number.
    ///
    /// A session sealed behind a cut shows only its window, the earlier messages its views name
    /// and those a view that cuts earlier than the window's start brings back, so only those are
    /// read: the sealed history can hold hundreds of thousands of
    /// entries, and this runs on the actor, which serves nothing else meanwhile.
    ///
    /// Only a session on the current compaction contract numbers its parts: off it, its
    /// requests render no part numbers, so none is shown and every `part_tag` slot's part is
    /// gone.
    async fn shown_numbers(
        &self,
    ) -> Result<std::collections::HashMap<(String, String), u64>, String> {
        use broca_core::compaction_v2 as v2;
        if !crate::store_entries::on_contract(&self.session) {
            return Ok(Default::default());
        }
        let Some(start) = self
            .session
            .operations
            .run
            .as_ref()
            .and_then(|run| run.start.as_ref())
        else {
            return Ok(Default::default());
        };
        let config = broca_session_loop::run::run_config_of_start(start, &self.parts)
            .map_err(|error| format!("{error:?}"))?;
        let state = if crate::store_entries::frozen_provider(&self.parts, &self.session)?.is_none()
        {
            v2::state::State::default()
        } else {
            self.view_state().await?
        };
        let entries = if self.session.conversation.window_start() > self.session.first_ordinal() {
            self.window_and_shown(&state).await?
        } else {
            crate::store_entries::all_entries(&self.session).await?
        };
        let entries = crate::chat_border::with_border(&self.session, entries);
        let floor = broca_session_loop::run::signed_floor(
            &self.session,
            &self.parts,
            &mut Default::default(),
        )
        .await
        .map_err(|error| format!("{error:?}"))?;
        let floor = broca_session_loop::compaction::floor_through(&self.session, &entries, floor)
            .await
            .map_err(|error| format!("{error:?}"))?;
        let conditions = v2::host::conditions(&config, &entries, false, None, floor.as_deref())?;
        v2::shown::next_request(
            &state,
            &entries,
            &conditions,
            v2::conditions::ViewPlanVersion::of_run(start.compaction_plan_version),
        )
    }

    /// The session's compaction views as they stand.
    pub(super) async fn view_state(
        &self,
    ) -> Result<broca_core::compaction_v2::state::State, String> {
        // Restored as a run would, since a state installed here is the one the session's later
        // views are accepted and applied against.
        let restored = || async {
            broca_session_loop::compaction::restore_live(&self.session, &self.key)
                .await
                .map_err(|error| format!("{error:?}"))
        };
        let compaction = std::sync::Arc::clone(&self.compaction_session);
        if !compaction.is_initialized() {
            compaction.restore(restored().await?).await;
        }
        let held = compaction
            .state
            .try_lock()
            .ok()
            .map(|state| broca_core::compaction_v2::state::State::clone(&state));
        match held {
            Some(state) => Ok(state),
            // A run holds the state while it writes a view of its own through this actor, and
            // the run waits for this actor to serve that write: until it does, the session's
            // records hold the same views as the state.
            None => restored().await,
        }
    }

    /// The ordered send `submission_id` while it waits in the queue, read from its records, with
    /// the order it was sent with. A send promoted since is delivered by another one
    /// (`broca_core::delivery_order::promoted_order`), but a retry must still name the order it was
    /// sent with, and its dedupe key still counts.
    pub(super) async fn queued_order(
        &self,
        submission_id: &str,
    ) -> Result<Option<QueuedOrder>, PartReadError> {
        #[cfg(test)]
        ORDER_READS.with(|reads| reads.set(reads.get() + 1));
        #[cfg(all(test, feature = "test-clock"))]
        if let Some(error) = ORDER_READ_ERROR.with(|fault| {
            fault
                .borrow()
                .as_ref()
                .filter(|(id, _)| id == submission_id)
                .map(|(_, error)| error.clone())
        }) {
            return Err(error);
        }
        let records = self
            .session
            .find_id(IdKind::SubmissionId, submission_id)
            .await
            .map_err(|error| PartReadError::session(&error))?;
        let records = if self.reads_selected_turns() {
            Record::current_queued_records(&records, submission_id)
        } else {
            self.session
                .operations()
                .exact_queued_records(&records, submission_id)
                .unwrap_or(&records)
        };
        Self::queued_order_from(submission_id, records)
    }

    pub(super) fn queued_order_from(
        submission_id: &str,
        records: &[(u64, Record)],
    ) -> Result<Option<QueuedOrder>, PartReadError> {
        let Some(ordered) = records.iter().find_map(|(_, record)| match record {
            Record::DeliveryOrdered(ordered) => Some(ordered),
            _ => None,
        }) else {
            return Ok(None);
        };
        let damaged = |what: &str, error: serde_json::Error| {
            PartReadError::Damaged(format!("the queued send {submission_id}'s {what}: {error}"))
        };
        let order: DeliveryOrder = serde_json::from_value(ordered.order.clone())
            .map_err(|error| damaged("order", error))?;
        let principal = |value: &serde_json::Value| {
            serde_json::from_value::<BindPrincipal>(value.clone())
                .map_err(|error| damaged("sender", error))
        };
        let queued = records.iter().find_map(|(_, record)| match record {
            Record::QueuedSend(send) => Some(send),
            _ => None,
        });
        let queued_as = queued.and_then(|send| queue::receipt_field(send, "principal"));
        let principal = match (&ordered.sent_by, queued_as) {
            (Some(sender), _) => Some(principal(sender)?),
            (None, Some(queued_as)) => Some(principal(&queued_as)?),
            (None, None) => None,
        };
        Ok(Some(QueuedOrder {
            submission_id: submission_id.to_owned(),
            order,
            service_tier_level: queued
                .map(queue::service_tier_level)
                .transpose()
                .map_err(PartReadError::Damaged)?
                .flatten(),
            principal,
            message_marks: queued.and_then(|send| send.message_marks.clone()),
        }))
    }

    /// Ordered sends that dedupe can supersede, in queue order.
    async fn dedupe_orders(&self) -> Result<Vec<(QueuedOrder, bool)>, String> {
        let ambiguous = self.ambiguous_queued_ids();
        let mut orders = Vec::new();
        for pending in self.session.operations().queue.iter().filter(|p| p.ordered) {
            let id = &pending.submission_id;
            if ambiguous.contains(id.as_str()) {
                continue;
            }
            let original = self.supersedable_original(pending).await;
            let releases_drain = pending.spend_retry.is_some()
                || self.inert_send(id)
                || matches!(&original, PendingOriginal::Ordinary(records) if Record::queued_records_have_mode(records.iter().map(|(_, record)| record), id));
            let order = match original {
                PendingOriginal::Legacy => self.queued_order(id).await?,
                PendingOriginal::Ordinary(records) => Self::queued_order_from(id, &records)?,
                PendingOriginal::Held
                | PendingOriginal::Marked
                | PendingOriginal::Retry
                | PendingOriginal::Unreadable(_) => continue,
            };
            orders.push((
                order.ok_or_else(|| format!("the queued send {id} has no order"))?,
                releases_drain,
            ));
        }
        Ok(orders)
    }

    /// Whether a send should join the queue instead of starting directly. If a submission ID is
    /// ambiguous or the executor cannot resume an account wait, later sends must queue behind
    /// that message. Neither condition keeps an idle actor open.
    pub(super) async fn queued_run_starts(
        &self,
        run_id: Option<&RunId>,
    ) -> Result<QueueRunStarts, String> {
        let mut starts = QueueRunStarts::None;
        let operations = self.session.operations();
        let ambiguous = self.ambiguous_queued_ids();
        for pending in &operations.queue {
            let id_is_ambiguous = ambiguous.contains(pending.submission_id.as_str());
            if operations.released_at_ms.is_some() && (id_is_ambiguous || opted_in(pending)) {
                continue;
            }
            let own = run_id.is_some_and(|run| {
                pending.submission_id.strip_prefix("sub-") == Some(run.0.as_str())
            });
            let original = if id_is_ambiguous {
                PendingOriginal::Legacy
            } else {
                self.pending_original(pending).await
            };
            let records = match &original {
                PendingOriginal::Marked if !broca_session_loop::inert::starts_a_run(pending) => {
                    continue
                }
                PendingOriginal::Held
                | PendingOriginal::Marked
                | PendingOriginal::Retry
                | PendingOriginal::Unreadable(_) => {
                    return Ok(if own {
                        QueueRunStarts::OnlyThisSend
                    } else {
                        QueueRunStarts::AnotherSend
                    });
                }
                PendingOriginal::Ordinary(records) => Some(records.as_slice()),
                PendingOriginal::Legacy => None,
            };
            // An ambiguous ID holds the queue even when its first order would not start a run.
            let starts_here = if id_is_ambiguous {
                true
            } else {
                match self.pending_starts_runs(pending, records).await {
                    Err(_) if self.denies_queued_replay(pending) => true,
                    result => result?,
                }
            };
            if starts_here {
                if id_is_ambiguous || self.denies_queued_replay(pending) {
                    return Ok(match run_id {
                        None => starts,
                        Some(_) if own && !id_is_ambiguous => QueueRunStarts::OnlyThisSend,
                        Some(_) => QueueRunStarts::AnotherSend,
                    });
                }
                if own {
                    starts = QueueRunStarts::OnlyThisSend;
                } else {
                    return Ok(QueueRunStarts::AnotherSend);
                }
            }
        }
        Ok(starts)
    }

    pub(super) async fn pending_starts_runs(
        &self,
        pending: &broca_session_store::fold::operations::Pending,
        current: Option<&[(u64, Record)]>,
    ) -> Result<bool, PartReadError> {
        if !pending.ordered || pending.was_promoted() {
            return Ok(true);
        }
        if pending.spend_retry.is_some() {
            if pending.waits_for_run == Some(true) {
                return Ok(false);
            }
            // A recycled id may have a cached answer for an earlier entry. A failed read of
            // this entry holds the queue, but never becomes a cached answer.
            let order = match current {
                Some(records) => Self::queued_order_from(&pending.submission_id, records),
                None => self.queued_order(&pending.submission_id).await,
            };
            return Ok(order
                .ok()
                .flatten()
                .is_none_or(|queued| queued.order.starts_runs()));
        }
        if let Some(records) = current {
            return Ok(Self::queued_order_from(&pending.submission_id, records)?
                .is_some_and(|queued| queued.order.starts_runs()));
        }
        self.order_starts_runs(&pending.submission_id).await
    }

    /// Whether the queued ordered send `submission_id` names `idle_start`, read from its records
    /// the first time it is asked and kept: an order never changes, and every send on an idle
    /// session asks it of each ordered send queued before it, which would read each of a long
    /// backlog again on every send.
    pub(super) async fn order_starts_runs(
        &self,
        submission_id: &str,
    ) -> Result<bool, PartReadError> {
        // A replacement can keep the same submission id and queue fields but change the order.
        let queue_occurrences = self.session.operations().queue_occurrences;
        let can_have_marked_sends = self
            .session
            .head()
            .features
            .iter()
            .any(|name| name == broca_records::floor::PREPAID_REFUSAL_FEATURE);
        let known = self
            .ordered_starts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(submission_id)
            .filter(|(seen, _)| !can_have_marked_sends || *seen == queue_occurrences)
            .map(|(_, starts)| *starts);
        if let Some(starts) = known {
            return Ok(starts);
        }
        let starts = self
            .queued_order(submission_id)
            .await?
            .is_some_and(|queued| queued.order.starts_runs());
        let mut kept = self
            .ordered_starts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Sends that left the queue are dropped once they outnumber those still in it.
        let queue = &self.session.operations().queue;
        if kept.len() >= 2 * queue.len() + 16 {
            let queued: std::collections::HashSet<&str> = queue
                .iter()
                .map(|pending| pending.submission_id.as_str())
                .collect();
            kept.retain(|id, _| queued.contains(id.as_str()));
        }
        kept.insert(submission_id.to_owned(), (queue_occurrences, starts));
        Ok(starts)
    }

    /// The refusal of a send whose `order` starts no run, or that came too late to start one, when
    /// it would adopt `scope` for the session or reopen it: `None` when it would do neither. Only
    /// the start of a run records a scope. The send would wait for a run that another send starts,
    /// which can be under another scope or none, while its hooks were asked under this one. The
    /// sender is told to come again, as behind a paused run (`adoption_waits_for_pause`). No run is
    /// active and the send would only join the queue, so that is the reason it hears.
    pub(super) fn adoption_needs_a_run(
        &self,
        order: Option<&DeliveryOrder>,
        scope: Option<&broca_protocol::SessionScope>,
    ) -> Option<SendOutcome> {
        order.filter(|order| !order.starts_runs() || order.expired_at(now_ms()))?;
        match self.scope_to_record(scope.cloned()) {
            Ok(None) => None,
            Ok(Some(_)) => Some(SendOutcome::ScopeFreezeBusy {
                reason: crate::actor::ScopeFreezeBusyReason::QueueNonempty,
                run_id: None,
            }),
            Err(error) => Some(SendOutcome::Transient(error)),
        }
    }

    /// Ends every queued ordered send whose expiry has passed, durably, before the queue drains. A
    /// promoted send no longer expires.
    /// A send whose order can't be read back is left for the drain, which ends it naming why.
    pub(super) async fn expire_ordered(&mut self) -> Result<(), String> {
        let now = now_ms();
        let account_now = self.ordered_account_now();
        let mut records = Vec::new();
        let mut original_reads = Vec::new();
        let ambiguous = self.ambiguous_queued_ids();
        for pending in self.session.operations().queue.iter().filter(|pending| {
            pending.ordered
                && !pending.was_promoted()
                && !ambiguous.contains(pending.submission_id.as_str())
        }) {
            let now = if opted_in(pending) { account_now } else { now };
            if self.waits_to_end_original(&pending.submission_id) {
                continue;
            }
            let original = self.pending_original(pending).await;
            if pending.expired_at(now) {
                original_reads.push((pending.submission_id.clone(), original.transient()));
            }
            if !original.allows_action() {
                continue;
            }
            let expired = if pending.spend_retry.is_some() && pending.expires_at_ms.is_some() {
                pending.expired_at(now)
            } else {
                let order = match original {
                    PendingOriginal::Ordinary(records) => {
                        Self::queued_order_from(&pending.submission_id, &records)
                    }
                    _ => self.queued_order(&pending.submission_id).await,
                };
                order
                    .ok()
                    .flatten()
                    .is_some_and(|queued| queued.order.expired_at(now))
            };
            if expired {
                records.push(ended(&pending.submission_id, &SendEndReason::Expired)?);
            }
        }
        for (id, transient) in original_reads {
            self.note_end_original(id, transient);
        }
        if records.is_empty() {
            return Ok(());
        }
        let seq = match Writer::append(&mut self.durable(), &records, true).await {
            Ok(seq) => seq,
            Err(error) => {
                self.defer_due_queued_expiry();
                return Err(format!("{error:?}"));
            }
        };
        if let Some(active) = self.run.as_mut() {
            active.link.note_own(seq, &records);
        }
        Ok(())
    }

    /// Queues `start`, an ordered send. A retry of a send still queued is answered from its
    /// record; otherwise, its input goes through the session's `pre_user` transforms, and its
    /// records are written durably, superseding the undelivered send from the same sender under
    /// the same dedupe key. A send expired on arrival is answered as ended. On an idle session,
    /// a list naming `idle_start` starts its run now, and the sender hears `active` once the
    /// run's start is durable.
    pub(super) async fn queue_ordered(
        &mut self,
        start: Start,
        order: DeliveryOrder,
        origin: OrderedOrigin,
        mut reply: oneshot::Sender<SendOutcome>,
        mut mailbox: Option<&mut super::Commands>,
        phases: &mut super::send_preview::SendPhases,
    ) {
        match self
            .admit_ordered(
                start,
                order,
                origin,
                &mut reply,
                mailbox.as_deref_mut(),
                phases,
            )
            .await
        {
            Ok(Some(submission_id)) => {
                phases.details.branch = Some("ordered_idle_start");
                self.drain_for(Some((submission_id, reply)), mailbox, phases)
                    .await;
            }
            Ok(None) => {}
            Err(outcome) => {
                let _ = reply.send(outcome);
            }
        }
    }

    /// [`Self::queue_ordered`] up to the reply: `Ok(Some(id))` when the queued send `id` may
    /// start its run now, `Err` with every other answer.
    pub(super) async fn admit_ordered(
        &mut self,
        start: Start,
        mut order: DeliveryOrder,
        origin: OrderedOrigin,
        reply: &mut oneshot::Sender<SendOutcome>,
        mut mailbox: Option<&mut super::Commands>,
        phases: &mut super::send_preview::SendPhases,
    ) -> Result<Option<SubmissionId>, SendOutcome> {
        let OrderedOrigin {
            ordered_by,
            late_notice,
        } = origin;
        let Start {
            conversation_key,
            run_id,
            one_shot,
            mut request,
            mut title,
            send_id,
            identity,
            manifest,
            session_class,
            message_marks,
            prepared: run_prepared,
            scope,
            ..
        } = start;
        let submission_id = SubmissionId(format!("sub-{}", run_id.0));
        // A retry of a send still queued is answered from its record.
        let repeat = Repeat {
            run_id: &run_id,
            request: &request,
            message_marks: message_marks.as_ref(),
            identity: identity.as_deref(),
            conversation_key: conversation_key.as_deref(),
            delivery: broca_protocol::Delivery::Queue,
            order: Some(&order),
        };
        if let Some(retry) =
            send_phase!(phases, QueueLookup, self.retry_of_queued_send(repeat).await)
        {
            return Err(retry);
        }
        let _ = service_tier::requested_level(&request)?;
        let joins = joins_a_run(&order);
        if joins {
            send_phase!(
                phases,
                FrozenSettings,
                self.check_join_service_tier(&request)
            )?;
        }
        // A list that starts its run now meets that run's plan check here, writing nothing when
        // it fails, as a plain send that starts a run does (`Self::freeze_plan`): a pending
        // refresh that applies at the run must accept the model the send runs on.
        if order.starts_runs()
            && self.unfinished_run().is_none()
            && !self.session.operations().owner.needs_admission()
        {
            phases.ordered_history = super::send_preview::OrderedHistory::Capture;
            let started = std::time::Instant::now();
            let result = self
                .run_plan(
                    &request.model,
                    request.variant.as_deref(),
                    scope.is_some(),
                    &request.input,
                    mailbox.as_deref_mut(),
                    phases,
                )
                .await;
            phases.plan += started.elapsed();
            result?;
        }
        let expired = order.expired_at(now_ms());
        let idle_tier = if !expired && order.starts_runs() && request.service_tier.is_none() {
            let level = send_phase!(
                phases,
                FrozenSettings,
                self.fresh_service_tier(&request, manifest.as_deref())
            )?;
            // The default tier belongs to the model the session chooses at the start of the run.
            (!session_model::leaves_model(&request)).then_some(level)
        } else {
            None
        };
        let staged = send_phase!(
            phases,
            Media,
            self.stage_ordered_media(&mut request, &order).await
        )?;
        let prepared = self
            .transform_send(
                run_prepared.list_wait.as_ref(),
                SentWords::of(&mut request.input, &mut title).made_from(order.template.as_mut()),
                broca_protocol::Delivery::Queue,
                // Only the session's first send brings the plan in force.
                (manifest.as_deref()).filter(|_| self.session.operations().owner.needs_admission()),
                scope.as_ref(),
                broca_core::clock::epoch_millis(),
                (reply, mailbox.as_deref_mut(), phases),
            )
            .await?;
        if let Some(provider) = prepared.refused.clone() {
            return Err(SendOutcome::PreUserUnavailable { provider });
        }
        if !super::send_preview::same_preview_input(&request.input, &prepared.input) {
            phases.ordered_history = super::send_preview::OrderedHistory::Off;
        }
        request.staged_uploads = None;
        // What the send was admitted with that the session doesn't hold yet: a scope it froze or
        // reopened, and, on a session no run has frozen a plan for, the plan's manifest. Its
        // record keeps them, so the run it starts records them even when the process stops
        // between that record and the run's start.
        let scope = self
            .scope_to_record(scope)
            .map_err(SendOutcome::Transient)?;
        let receipt_plan = manifest
            .as_deref()
            .filter(|_| self.session.operations().owner.needs_admission());
        let manifest_kept = match receipt_plan {
            Some(manifest) => Some(
                queue::receipt_manifest(manifest, &mut self.parts).map_err(SendOutcome::Error)?,
            ),
            None => None,
        };
        // Whose dedupe key this is: the plan-named sender, or the owner sending as itself.
        let sender = ordered_by.clone().or_else(|| request.principal.clone());
        // Only a send with a dedupe key supersedes one, so only its admission reads the queue's
        // orders back.
        let superseded = match order.dedupe_key.as_deref() {
            None => None,
            Some(dedupe_key) => send_phase!(phases, QueueDedupe, self.dedupe_orders().await)
                .map_err(SendOutcome::Error)?
                .into_iter()
                .find(|(queued, _)| {
                    broca_core::delivery_order::OrderedSend {
                        admitted_at_ms: None,
                        submission_id: SubmissionId(queued.submission_id.clone()),
                        order: queued.order.clone(),
                        principal: queued.principal.clone(),
                        input: Vec::new(),
                    }
                    .replaced_by(sender.as_ref(), Some(dedupe_key))
                })
                .map(|(queued, releases)| (queued.submission_id, releases)),
        };
        let releases_drain = superseded.as_ref().is_some_and(|(_, releases)| *releases);
        let superseded = superseded.map(|(id, _)| id);
        let send_awaits = if !expired && order.starts_runs() {
            self.restart_send_wait(false, superseded.as_deref())
        } else {
            None
        };
        let receipt = queue::Receipt {
            session_class: session_class.filter(|_| self.frozen_session_class().is_none()),
            conversation_key,
            // The input's sender as the session shows it: the plan-named sender, else the
            // principal the send came under.
            sent_by: sender.clone(),
            principal: request.principal.clone(),
            request_identity_digest: identity,
            title,
            hooks: prepared.queued_hooks(),
            retention: run_prepared.retention,
            scope,
            manifest: manifest_kept,
            answered_pending: (send_id.is_none()
                && order.starts_runs()
                && (send_awaits.is_some() || self.run.is_some() || self.holds_queue()))
            .then_some(true),
            send_awaits: send_awaits.clone(),
            ..queue::Receipt::default()
        };
        let at = queue::Queued {
            written_at_ms: prepared.at_ms,
            ts_ms: run_prepared.retention.map(|_| (self.now_ms)()),
            // Even an immediate idle_start rebuilds the run from the queued record.
            keep_creating_cache: !expired
                && order.starts_runs()
                && manifest.is_none()
                && self.session.operations().owner.needs_admission(),
            ..queue::Queued::default()
        };
        let mut queued = queue::queued_send(
            &submission_id.0,
            send_id.as_deref(),
            &request,
            &receipt,
            at,
            message_marks.as_ref(),
            &mut self.parts,
        )
        .map_err(|error| {
            warn_refusal(
                &self.key,
                Some(&run_id.0),
                "create an ordered queued send",
                error,
            );
            SendOutcome::Error(SAVE_SEND_FAILED.into())
        })?;
        let save_error = |error: &dyn std::fmt::Debug| {
            warn_refusal(
                &self.key,
                Some(&run_id.0),
                "encode an ordered send record",
                error,
            );
            SendOutcome::Error(SAVE_SEND_FAILED.into())
        };
        if let Some(tier) = &idle_tier {
            if joins {
                queue::freeze_idle_tier(&mut queued, tier.as_deref())
            } else {
                queue::freeze_queued_tier(&mut queued, tier.as_deref())
            }
            .map_err(|error| save_error(&error))?;
        }
        let mut records = Vec::with_capacity(4);
        if let Some(old) = &superseded {
            records.push(
                ended(
                    old,
                    &SendEndReason::Superseded {
                        by: submission_id.clone(),
                    },
                )
                .map_err(|error| save_error(&error))?,
            );
        }
        records.push(Record::DeliveryOrdered(DeliveryOrdered {
            submission_id: submission_id.0.clone(),
            order: serde_json::to_value(&order).map_err(|error| save_error(&error))?,
            sent_by: ordered_by
                .as_ref()
                .map(serde_json::to_value)
                .transpose()
                .map_err(|error| save_error(&error))?,
        }));
        records.push(Record::QueuedSend(queued));
        if expired {
            records.push(
                ended(&submission_id.0, &SendEndReason::Expired)
                    .map_err(|error| save_error(&error))?,
            );
        } else {
            // A send refused as expired freezes nothing; one queued freezes its policy with it.
            records.extend(self.retention_set(run_prepared.retention_policy.clone()));
        }
        if idle_tier.is_some()
            || request.service_tier_level.is_some()
            || receipt_plan.is_some_and(service_tier::manifest_has_tier)
        {
            self.require_tier_floor()
                .await
                .map_err(|error| unprepared(&error))?;
        }
        // The queued record keeps the send's media, stored as the session's own objects before
        // the batch, as a queued send's are.
        if self.leaves_runs_for_later() && !expired && order.starts_runs() {
            self.track_recovery().map_err(|error| {
                warn_refusal(
                    &self.key,
                    Some(&run_id.0),
                    "register an ordered send for recovery",
                    &error,
                );
                unsaved(&SessionError::Backend(error.into()))
            })?;
        }
        self.recheck_send_list(run_prepared.list_wait.as_ref().filter(|_| !expired))
            .await?;
        let before_write = self.session.position();
        let appended = send_phase!(
            phases,
            OrderedWrite,
            self.append_own_batch_with_media(&records, &staged).await
        )
        .map_err(|error| {
            warn_refusal(
                &self.key,
                Some(&run_id.0),
                "write the ordered send records",
                &error,
            );
            match unsaved(&error) {
                // Intake must keep the original result pinned when no durable notice was committed.
                SendOutcome::Transient(_) if late_notice => SendOutcome::Transient(
                    "broca could not save the late result. Try again.".into(),
                ),
                outcome => outcome,
            }
        })?;
        phases.ordered_history.queue_written(
            before_write,
            self.session.position(),
            &appended,
            !staged.is_empty(),
        );
        if !expired
            && order.modes.first() == Some(&DeliveryMode::Steer)
            && self.takes_queued_steer(&submission_id.0).await
        {
            let reason = self.steer_yield(
                request.urgent_yield,
                sender.as_ref(),
                message_marks.as_ref(),
            );
            self.admitted_steer_for_yield(reason);
        }
        if expired {
            if releases_drain && self.run.is_none() {
                self.drain_for(None, mailbox, phases).await;
            }
            return Err(SendOutcome::SendEnded {
                submission_id,
                reason: SendEndReason::Expired,
            });
        }
        self.bring_account_check_forward();
        if one_shot {
            self.one_shot_submissions.insert(submission_id.clone());
        }
        // On an idle session `idle_start` is the first possible mode of any list naming it:
        // nothing else is possible without a running run.
        if send_awaits.is_none() && order.starts_runs() && self.run.is_none() {
            return Ok(Some(submission_id));
        }
        let pending = self
            .pending_reply(submission_id, send_awaits.as_ref(), None)
            .await;
        if releases_drain && self.run.is_none() {
            self.drain_for(None, mailbox, phases).await;
        }
        Err(pending)
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Stages the attachments an ordered send's `content` names into its input and checks them
    /// against the running run's media, as its start froze them, when the list may steer into
    /// that run; otherwise, it checks them against the profile the executor quotes for the
    /// send's model. A send holding media whose list names neither `steer` nor `idle_start` is
    /// refused as media its carrier can't take: a tool result carries text only, and
    /// turn-scoped system text is a template's text.
    async fn stage_ordered_media(
        &self,
        request: &mut SubmissionRequest,
        order: &DeliveryOrder,
    ) -> Result<Vec<send_media::SendMedia>, SendOutcome> {
        let running = match order.modes.contains(&DeliveryMode::Steer) {
            true => self.unfinished_run().and_then(|run| run.start.as_ref()),
            false => None,
        };
        let frozen = running
            .map(|start| {
                super::admission_checked(start, &self.parts)
                    .map(|admission| super::frozen_media(&admission))
                    .map_err(|error| {
                        warn_refusal(
                            &self.key,
                            Some(&start.run_id),
                            "read the active run's media settings",
                            &error,
                        );
                        read_failed(&error, RUN_SETTINGS)
                    })
            })
            .transpose()?;
        let staged = self.stage_media(request, frozen).await?;
        // Only a list naming no steer is refused, and such a list was checked against the send's
        // own model, so the refusal names that model.
        let model = format!(
            "{}/{}",
            request.model.provider_module_id, request.model.model_id
        );
        crate::person_media::ordered_carrier(order, &request.input, &model)
            .map_err(crate::person_media::outcome)?;
        Ok(staged)
    }
}

/// The senders a session's plan names besides its owner, and whether a plan refresh set them.
pub(super) struct PlanSenders {
    pub senders: Vec<role::PlanSender>,
    /// A refresh gave the session a sender policy: a module it doesn't name is refused, even
    /// with a string `delivery`.
    pub refreshed: bool,
}

/// The principal a plan-named sender's send continues under: the session's scope owner when
/// it is scoped, else its first run's principal.
fn frozen_principal(
    ownership: &broca_core::SessionOwnershipV1,
) -> Result<BindPrincipal, SendOutcome> {
    ownership
        .scope
        .as_ref()
        .map(|scope| scope.owner.clone())
        .or_else(|| ownership.first_principal.clone())
        .ok_or_else(|| {
            SendOutcome::Transient("the session has no frozen principal to send under".into())
        })
}
