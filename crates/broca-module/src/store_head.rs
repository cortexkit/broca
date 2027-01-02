//! `session.head` for a session kept in the session store.
//!
//! The head is read from the session's head, its folds and the setup parts its run starts
//! name, through a read-only load (`StoreRuntime::view`): no lease and no actor. The reply
//! uses the store's incarnation and history version; it has no subscribe cursor until
//! subscriptions are served from the store.
//!
//! Where each member comes from:
//! - the model: the latest run start's model and variant, unless the session's plan chooses
//!   one (`broca_session_loop::plan::selection`): the latest refresh that chooses one, else
//!   the first run's plan;
//! - the sender: the rule [`broca_core::head::head_sender`] applies over the owner summary
//!   the run starts folded and the senders the session admits
//!   (`broca_session_loop::plan::senders`): the latest accepted refresh's, else the first
//!   run's plan's;
//! - the usage: the session's usage by model, which the operational fold sums step by step;
//! - the title: the newest title any send carried, which the operational fold keeps;
//! - the latest run's state: as `session.read` reports it, except that a run still running
//!   when no live actor holds the session reads as interrupted. The store actor owns a
//!   session for as long as a run runs, so such a run was left by a process that stopped
//!   without ending it, and opening the session ends it interrupted;
//! - the input profile: from the latest run's frozen render config or the catalog;
//! - `updated_at`: the newest time a record of the open log carries;
//! - `sealed_formats`: from the session's own head and the heads of the chat's earlier parts
//!   (see `store_head/sealed_formats.rs`).

use broca_core::{SessionReadLineageState, SessionReadReason, SessionReadStateKind};
use broca_protocol::{BindIdentity, BindPrincipal, RunFinishReason, SendScope};
use broca_session_loop::parts::Parts;
use broca_session_store::backend::SessionBackend;
use broca_session_store::idindex::IdKind;
use broca_session_store::record::{PartKind, Record, RunStart};
use broca_session_store::session::{Session, SessionError};
use cortexkit_role_llm_runner::delivery_order::PlanSender;
use cortexkit_role_llm_runner::head_selection::PlanModel;
use cortexkit_role_llm_runner::read::{HeadCut, HeadInput, HeadModel, HeadSender, LastRunError};
use cortexkit_role_llm_runner::sealed::Formats;
use cortexkit_role_llm_runner::usage::SessionUsage;
use std::sync::Arc;
use tokio::sync::OnceCell;

mod cut_in_part;
mod fallback;
pub(crate) mod folder_claim;
pub(crate) mod folder_observation;
pub(crate) mod owner_folder;
mod sealed_formats;
pub(crate) mod terminal_error;
mod waiting_send;

/// Where a head's `input` comes from. Only the serving module can quote the catalog, so the
/// head built from the session names the source and the module resolves it.
#[derive(Debug, Clone, PartialEq)]
pub enum InputSource {
    /// The session has no run yet, so nothing says what a send could carry.
    Unknown,
    /// The latest run has ended, so the selected model's media profile in the catalog applies.
    Catalog,
    /// The latest run's frozen render config's `media` member, absent when the run froze none.
    Frozen(Option<serde_json::Value>),
}

/// The input source of a session whose latest run is in `last_run_state` (`None` without a
/// run), by this rule: an ended run quotes the catalog, any other reads what the run froze.
/// `frozen_media` is read only when the rule needs it.
pub fn input_source<E>(
    last_run_state: Option<&str>,
    frozen_media: impl FnOnce() -> Result<Option<serde_json::Value>, E>,
) -> Result<InputSource, E> {
    Ok(match last_run_state {
        None => InputSource::Unknown,
        Some(state) if crate::registry::media_head::quotes_catalog(state) => InputSource::Catalog,
        Some(_) => InputSource::Frozen(frozen_media()?),
    })
}

/// The retry facts `session.head` serves beside a run that ended in an error, from the error its
/// end recorded.
pub fn last_run_error(error: &broca_protocol::ProviderError) -> LastRunError {
    let shared = broca_protocol::caller::SharedProviderError::from(error.clone());
    let mut summary = LastRunError::new(shared.class_wire());
    summary.retry_after_secs = error
        .retry_after_secs
        .and_then(cortexkit_role_llm_runner::read::RetryAfterSecs::new);
    summary.resets_at_ms = error.resets_at_ms;
    summary.provider_code = shared.provider_code.clone();
    summary.limit_window = shared.limit_window.as_deref().map(str::to_owned);
    summary.pool_reset = shared.pool_reset.as_deref().cloned();
    summary.cause.clone_from(&shared.cause);
    summary
}

/// Why a store session's head couldn't be built.
#[derive(Debug)]
pub enum StoreHeadError {
    /// The session's newest message couldn't be read.
    Read(crate::store_read::StoreReadError),
    /// A lookup in the session failed.
    Session(SessionError),
    /// A run start's setup parts couldn't be read back.
    Setup(String),
    /// The stored owner summary couldn't be converted to the `SessionOwnershipV1` the head serves.
    Owner(String),
    /// The session has a latest run whose start the fold doesn't hold.
    NoRunStart,
    /// No record of the session's open log, nor its latest run's start, carries a time, so its
    /// last update is unknown. Refused `session_time_unknown`: only a session converted from a
    /// log that recorded no time can be one.
    NoTime,
}

/// A session's head as the session alone decides it.
#[derive(Clone)]
pub struct StoreHead {
    /// The reply, without what only the serving module knows: `input` (see [`Self::input`]),
    /// `cache`, and `sender`, which depends on the caller (see [`Self::sender`]).
    pub reply: broca_wire::HeadResponse,
    pub input: InputSource,
    ownership: broca_core::SessionOwnershipV1,
    senders: Vec<PlanSender>,
    clock: crate::store_awaits::HeadClock,
    round: Option<Arc<fallback::Round>>,
    /// Set while the reply leaves out the model's cut, because it goes through a message in an
    /// earlier part of the chat that wasn't read yet.
    cut_in_part: Option<cut_in_part::CutInPart>,
    formats: sealed_formats::HeadFormats,
}

/// The delivery modes a head's sender grants are drawn from: every mode the serve layer offers.
pub const DELIVERY_MODES: &[cortexkit_role_llm_runner::delivery_order::Mode] =
    broca_wire::DELIVERY_MODES;

impl StoreHead {
    /// What the head tells `principal`, bound with `scope`, it may send.
    pub fn sender(
        &self,
        principal: Option<&BindPrincipal>,
        scope: &SendScope,
    ) -> Option<HeadSender> {
        broca_core::head::head_sender(
            &self.ownership,
            &self.senders,
            principal,
            scope,
            DELIVERY_MODES,
        )
    }
}

/// What a head says about a session, as either storage decides it. [`head_reply`] turns it into
/// the reply, the same way for both.
pub struct HeadFacts {
    /// The latest run's state, as `session.read` reports it beside a page.
    pub lineage_state: SessionReadLineageState,
    /// The numbers of the messages the session holds.
    pub served: crate::chat_border::Served,
    /// The first ordinal kept for the model and the entry just before it.
    pub model_cut: Option<(u64, HeadCut)>,
    /// For a run that ended interrupted, the reason its end recorded.
    pub interrupt_reason: Option<String>,
    /// The model the session's plan chose for its runs, which takes the place of the run's.
    pub selection: Option<PlanModel>,
    /// The latest run's model, with the variant its send named, or else the effort it sends by
    /// default.
    pub run_model: Option<HeadModel>,
    /// The Rich UI stamp of the latest run's plan.
    pub rich_ui: Option<broca_protocol::RichUiStamp>,
    pub usage: Option<SessionUsage>,
    /// The newest title a send carried.
    pub title: Option<String>,
    /// Whether the session is on the current compaction contract: whether its latest run froze
    /// a compaction plan version (`Operations::on_contract`).
    pub mode3: bool,
    /// When the session last changed.
    pub updated_at: Option<u64>,
    /// The resume time the latest account-limit pause recorded. The reply shows it only while
    /// the latest run is still paused for an account limit.
    pub resume_not_before_ms: Option<u64>,
}

/// The `session.head` reply `facts` supply the head data assembled here; the store and serving
/// module add the incarnation and history version, the subscribe cursor, the input profile,
/// the cache clock and the caller's sender grants.
pub fn head_reply(facts: HeadFacts) -> broca_wire::HeadResponse {
    let HeadFacts {
        lineage_state: state,
        served,
        model_cut,
        interrupt_reason,
        selection,
        run_model,
        rich_ui,
        usage,
        title,
        mode3,
        updated_at,
        resume_not_before_ms,
    } = facts;
    let paused_for_account = state.state == SessionReadStateKind::Paused
        && state.reason
            == Some(SessionReadReason::Pause(
                broca_protocol::PauseReason::AccountLimit,
            ));
    let service_tier = selection.as_ref().and_then(|selection| {
        selection
            .service_tier
            .filter(|tier| !tier.is_standard())
            .map(|tier| tier.as_str().into())
    });
    let model = match selection {
        Some(selection) => {
            let mut model = HeadModel::new(&selection.provider, &selection.model);
            model.variant = selection.variant;
            // The effort the latest run sent with no variant is what the next send of that same
            // model sends. Another model's default isn't known until a run uses it.
            if model.variant.is_none() {
                model.default_variant = run_model
                    .filter(|run| run.provider == model.provider && run.model == model.model)
                    .and_then(|run| run.default_variant);
            }
            Some(model)
        }
        None => run_model,
    };
    let last_run_error = (state.state == SessionReadStateKind::Error)
        .then(|| state.error.as_ref().map(last_run_error))
        .flatten();
    let (first_ordinal, cut) = match model_cut {
        Some((first, cut)) => (Some(first), Some(cut)),
        // Without a cut the chat starts at 1, also where earlier parts hold its first messages. A
        // recorded session has this origin even before its first message.
        None => {
            let recorded = updated_at.is_some() || served.newest_in_chat().is_some();
            (recorded.then_some(1), None)
        }
    };
    broca_wire::HeadResponse {
        mode3,
        last_run_rich_ui: rich_ui,
        last_run_reply_method: None,
        plan_reply: None,
        last_run_error,
        model,
        model_change: None,
        service_tier,
        usage: usage.filter(|usage| usage.consistent()),
        last_ordinal: served.newest_in_chat(),
        first_ordinal,
        cut,
        last_run_state: state.last_run_id.map(|run_id| broca_wire::LastRunState {
            awaits: None,
            run_id: run_id.0,
            state: state.state.as_str().to_owned(),
            reason: interrupt_reason.or_else(|| {
                state
                    .reason
                    .filter(|reason| reason.as_str() != "interrupted")
                    .map(|reason| reason.as_str().to_owned())
            }),
            resume_not_before_ms: resume_not_before_ms.filter(|_| paused_for_account),
        }),
        updated_at,
        title,
        ..Default::default()
    }
}

/// The revision of the transcript as served, not its storage generation or stored version.
pub(crate) fn revision<B: SessionBackend>(
    session: &Session<B>,
) -> cortexkit_role_llm_runner::session_retention::ReleaseExpect {
    let head = session.head();
    let version = crate::store_exposure::display_history_version(
        head.history_version,
        crate::store_exposure::clean_imports(&session.operations),
    );
    let expect = cortexkit_role_llm_runner::session_retention::ReleaseExpect::new(
        broca_session_store::codec::hex(&head.served_incarnation().0),
        version,
    );
    match crate::chat_border::Served::of(session).newest_in_chat() {
        Some(ordinal) => expect.with_last_ordinal(ordinal),
        None => expect,
    }
}

/// Builds the head of `session`, reading its run starts' setup parts from `parts`. `live` says
/// whether a live actor holds the session: without one, a run the fold still calls running
/// reads as interrupted.
pub async fn build<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    live: bool,
) -> Result<StoreHead, StoreHeadError> {
    build_with_retry(
        session,
        parts,
        live,
        Default::default(),
        None,
        Kept::default(),
    )
    .await
}

/// What a head is built with beside its session, where the caller has it.
#[derive(Default)]
pub(crate) struct Kept<'a> {
    pub heads: Option<&'a KeptHeads>,
    pub walks: Option<(&'a crate::store_status::KeptWalks, &'a str)>,
}

/// A finished run is immutable at this history version, so the open actor can prepare this once
/// rather than making each head poll read the run again.
pub(crate) async fn keep_terminal_dispatch<B: SessionBackend>(
    session: &Session<B>,
    run_id: &str,
    heads: &KeptHeads,
) {
    let _ = terminal_for_head(session, run_id, Some(heads), true).await;
}

async fn terminal_for_head<B: SessionBackend>(
    session: &Session<B>,
    run_id: &str,
    heads: Option<&KeptHeads>,
    allow_ledger_read: bool,
) -> terminal_error::TerminalError {
    if let Some(run) = crate::store_read::latest_undelivered(&session.operations)
        .filter(|run| run.run_id == run_id)
    {
        return terminal_error::project(&run.error, Default::default(), true);
    }
    let Some(error) = session
        .operations
        .run
        .as_ref()
        .filter(|run| run.run_id == run_id && run.finished == Some(RunFinishReason::Error))
        .and_then(|run| run.end_error.as_ref())
    else {
        return Default::default();
    };
    let dispatch = if let Some(heads) = heads {
        let cell = heads.terminal_cell(
            &session.address().0,
            TerminalKey {
                incarnation: session.head().incarnation.0,
                history_version: session.operations.history_version,
                run_id: run_id.to_owned(),
            },
        );
        if allow_ledger_read || session.kept_run_start(run_id).is_some() {
            cell.get_or_try_init(|| {
                terminal_error::dispatch_for_head(session, run_id, allow_ledger_read)
            })
            .await
            .copied()
            .unwrap_or_default()
        } else {
            // A live head poll can use a previously prepared summary, but never reads a prefix
            // that the writer has sealed just to determine whether anything ran.
            cell.get().copied().unwrap_or_default()
        }
    } else {
        terminal_error::dispatch_for_head(session, run_id, allow_ledger_read)
            .await
            .unwrap_or_default()
    };
    terminal_error::project(error, dispatch, false)
}

pub(crate) async fn build_with_retry<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    live: bool,
    labels: crate::store_awaits::Labels,
    retry: Option<&cortexkit_role_llm_runner::awaits::RunAwaits>,
    kept: Kept<'_>,
) -> Result<StoreHead, StoreHeadError> {
    let operations = &session.operations;
    let page = Box::pin(crate::store_read::read_page(session, None, Some(1)))
        .await
        .map_err(StoreHeadError::Read)?
        .page;
    let mut state = page.lineage_state;
    if state.state == SessionReadStateKind::Active && !live {
        state.state = SessionReadStateKind::Interrupted;
        state.reason = Some(SessionReadReason::Terminal(RunFinishReason::Interrupted));
    }
    let latest = operations.run.as_ref();
    let latest_start = latest
        .map(|run| run.start.as_ref().ok_or(StoreHeadError::NoRunStart))
        .transpose()?;
    let latest_manifest = latest_start
        .map(|latest| frozen_manifest(latest, parts))
        .transpose()?
        .flatten();
    // An unfinished run's facts are worked out first: they say whether the run took a plan change
    // at a step, which is otherwise found by reading the run's ledger back to its start. A
    // failure is reported where the facts are used.
    let mut unfinished = match latest.filter(|run| run.finished.is_none()) {
        Some(run) => Some(
            Box::pin(crate::store_status::unfinished_run_facts(
                session,
                parts,
                &run.run_id,
                live,
                kept.walks,
            ))
            .await,
        ),
        None => None,
    };
    let applied_none = match (&unfinished, latest) {
        (Some(Ok(Some(facts))), _) => !facts.applied_mid_run,
        (None, Some(run)) => {
            session.kept_run_any(&run.run_id, crate::store_status::applied_at_a_step) == Some(false)
        }
        _ => false,
    };
    let applied_in_run = if let Some(start) =
        latest_start.filter(|start| start.declares_mid_run_apply() && !applied_none)
    {
        use broca_session_loop::Writer as _;
        let applies = session
            .mid_run_applies(&start.run_id, u64::MAX)
            .await
            .map_err(|error| {
                StoreHeadError::Setup(format!("read the latest plan apply: {error:?}"))
            })?;
        if let Some(applied) = applies.last() {
            Some(
                broca_session_loop::run::stored_manifest(applied.manifest(), parts).map_err(
                    |error| {
                        StoreHeadError::Setup(format!("read the latest applied plan: {error:?}"))
                    },
                )?,
            )
        } else {
            None
        }
    } else {
        None
    };
    let newest_stamp = applied_in_run
        .as_deref()
        .or(latest_manifest.as_deref())
        .and_then(|manifest| manifest.rich_ui.clone());
    let senders = broca_session_loop::plan::sender_manifest(operations, parts)
        .map_err(StoreHeadError::Setup)?
        .as_deref()
        .map(broca_core::head::head_senders)
        .unwrap_or_default();
    let selection =
        broca_session_loop::plan::selection(operations, parts).map_err(StoreHeadError::Setup)?;
    let ownership =
        broca_session_loop::owner::ownership(&operations.owner).map_err(StoreHeadError::Owner)?;
    let interrupt_reason = match (latest, state.state) {
        (Some(run), SessionReadStateKind::Interrupted)
            if run.finished == Some(RunFinishReason::Interrupted) =>
        {
            recorded_interrupt_reason(session, &run.run_id).await?
        }
        _ => None,
    };
    let input = input_source(
        state.last_run_id.as_ref().map(|_| state.state.as_str()),
        || match (latest, latest_start) {
            (Some(run), Some(start)) => frozen_media(run, start, parts),
            _ => Ok(None),
        },
    )?;
    // A known open-log time includes the authoritative frozen time of a move. The latest
    // run may belong to the converted prefix, so use its time only when the log has none;
    // taking their maximum would let a pre-move clock override the head the move preserved.
    let updated_at = session
        .open_log_activity_ms()
        .or_else(|| latest_start.and_then(|start| start.written_at_ms.or(start.ts_ms)))
        .max(operations.activity_watermark_ms)
        .ok_or(StoreHeadError::NoTime)?;
    let mut latest_model = latest_start.map(run_model);
    if let (Some(model), Some(run), Some(start)) = (&mut latest_model, latest, latest_start) {
        if model.variant.is_none() {
            model.default_variant =
                read_render_config(run, start, parts, default_effort)?.flatten();
        }
    }
    let served = crate::chat_border::Served::of(session);
    let cut = Box::pin(model_cut(session, served, kept.heads)).await?;
    let (model_cut, cut_in_part) = match cut {
        Some(ModelCut::Own(first, cut)) => (Some((first, cut)), None),
        Some(ModelCut::InPart(at)) => (None, Some(at)),
        None => (None, None),
    };
    let admission_wake = match latest.filter(|run| {
        run.paused == Some(broca_protocol::PauseReason::AccountLimit)
            && run.account_limit_pause.is_none()
            && run.pending_model_readmission().is_some()
    }) {
        Some(run) => session
            .newest_pause(&run.run_id)
            .await
            .map_err(StoreHeadError::Session)?
            .and_then(|(_, pause)| {
                let error = pause.error.as_ref()?.parse();
                broca_session_store::record::ModelReturnWait::from_pause(&pause, &error)
                    .filter(|wait| {
                        run.model_placement()
                            .and_then(|placement| placement.admission_id())
                            == Some(wait.admission_id)
                    })
                    .map(|wait| wait.wake_ms)
            }),
        None => None,
    };
    let mut reply = head_reply(HeadFacts {
        lineage_state: state,
        served,
        model_cut,
        interrupt_reason,
        selection,
        run_model: latest_model,
        rich_ui: newest_stamp,
        usage: crate::store_read::session_usage(operations.session_usage.as_ref()),
        title: operations.title.clone(),
        // The session is on the current compaction contract when its latest run froze a
        // compaction plan version, read as every reader in the session store reads it
        // (`Operations::on_contract`): a session that moved onto the contract serves
        // under it from that run on.
        mode3: operations.on_contract(),
        updated_at: Some(updated_at),
        resume_not_before_ms: latest
            .and_then(|run| run.account_limit_pause.as_ref())
            .and_then(|pause| pause.get("resume_not_before_ms"))
            .and_then(serde_json::Value::as_u64)
            .or(admission_wake),
    });
    if let Some((error, last)) = reply
        .last_run_error
        .as_mut()
        .zip(reply.last_run_state.as_ref())
    {
        let terminal = terminal_for_head(session, &last.run_id, kept.heads, !live).await;
        error.spend_limit = terminal.spend_limit;
        error.nothing_ran = terminal.nothing_ran;
    }
    reply.last_run_reply_method = last_run_reply_method(
        &reply,
        latest,
        latest_manifest.as_deref(),
        applied_in_run.as_deref(),
    );
    reply.plan_reply = plan_reply(
        operations,
        applied_in_run.as_deref().or(latest_manifest.as_deref()),
    );
    reply.waiting_send = Box::pin(waiting_send::project(session)).await?;
    reply.model_change = latest.and_then(|run| {
        crate::model_change::visible_wait(
            run,
            operations
                .plan
                .as_ref()
                .map_or(0, |plan| plan.accepted_generation),
        )
    });
    let mut clock = crate::store_awaits::HeadClock::default();
    if let Some(last) = &mut reply.last_run_state {
        let finished = latest
            .filter(|run| run.run_id == last.run_id)
            .is_some_and(|run| run.finished.is_some());
        if let Some(run) = crate::store_read::latest_undelivered(operations) {
            // That run has no records of its own: the fold keeps when it ended and why.
            let wait =
                crate::store_awaits::RunWait::undelivered(run).map_err(StoreHeadError::Setup)?;
            let (snapshot, kept) = wait.for_head(&labels, retry, None, live);
            last.awaits = snapshot.awaits;
            clock = kept;
        } else if finished {
            // A finished run waits on nothing but what its end says, so only its end is read,
            // through the id index: walking a long run's records, such as an import's seeded run
            // that spans the whole imported history, took seconds.
            let mut wait = crate::store_awaits::RunWait::default();
            for (_, record) in session
                .find_id(IdKind::RunId, &last.run_id)
                .await
                .map_err(StoreHeadError::Session)?
            {
                if matches!(record, Record::RunEnd(_)) {
                    wait.record(&record).map_err(StoreHeadError::Setup)?;
                }
            }
            let (snapshot, kept) = wait.for_head(&labels, retry, None, live);
            last.awaits = snapshot.awaits;
            clock = kept;
        } else if let Some(facts) = unfinished
            .take()
            .transpose()
            .map_err(|error| StoreHeadError::Setup(format!("the latest run's wait: {error:?}")))?
            .flatten()
        {
            let (wait, kept) = facts.wait.for_head(
                &labels,
                retry,
                facts
                    .state
                    .ceiling_deadline_ms
                    .or(facts.state.ride_wait_deadline_ms),
                live,
            );
            last.awaits = wait.awaits;
            clock = kept;
            if matches!(
                facts.state.state,
                broca_core::RunIndexState::Active | broca_core::RunIndexState::Paused
            ) {
                last.state = wait.state.into();
                last.reason = wait.reason;
            }
            if last.state == "paused" && last.reason.as_deref() == Some("spend_limit") {
                reply.last_run_spend_limit = facts.state.spend_limit.map(|detail| *detail);
            }
        }
    }
    let revision = revision(session);
    reply.history_version = revision.history_version;
    reply.incarnation = revision.incarnation;
    let round = fallback::Round::from_fold(operations, reply.model.as_ref(), live).map(Arc::new);
    Ok(StoreHead {
        reply,
        input,
        ownership,
        senders,
        clock,
        round,
        cut_in_part,
        formats: sealed_formats::HeadFormats::of(session),
    })
}

fn last_run_reply_method(
    reply: &broca_wire::HeadResponse,
    latest: Option<&broca_session_store::fold::operations::Run>,
    start: Option<&broca_records::record::PlanManifest>,
    latest_step_apply: Option<&broca_records::record::PlanManifest>,
) -> Option<broca_protocol::reply_method::ReplyMethod> {
    let state = reply.last_run_state.as_ref()?;
    let run = latest?;
    if run.run_id != state.run_id || (run.step_mid.is_none() && run.completed_steps == 0) {
        return None;
    }
    // A pending refresh or one applied for another run cannot change this run's method.
    // Select the manifest before reading the method: a later apply can clear it.
    latest_step_apply
        .or(start)
        .and_then(|plan| plan.reply().reply_method)
}

/// What the plan in force says about replies, or `None` without a plan. The fold keeps it with the
/// plan's reference. Only a plan stored before the end-of-turn word was kept there needs `read`,
/// the manifest that the head has read for the latest run, and no part is read for it.
fn plan_reply(
    operations: &broca_session_store::fold::operations::Operations,
    read: Option<&broca_records::record::PlanManifest>,
) -> Option<broca_protocol::turn_end_stamp::PlanReply> {
    let current = operations.plan.as_ref()?.current.as_ref()?;
    let kept = current.reply();
    if kept.turn_end_word.is_some() {
        return Some(kept);
    }
    let read = read.filter(|read| current.plan_identity() == Some(read.plan_identity.as_str()));
    Some(read.map_or(kept, |read| read.reply()))
}

/// The model's cut.
enum ModelCut {
    /// The first number kept for the model and the session's own message before it.
    Own(u64, HeadCut),
    /// The model keeps every message of the session, so the cut goes through the last message of
    /// the chat's earlier parts.
    InPart(cut_in_part::CutInPart),
}

/// Where the applied view cuts the chat, or `None` when it doesn't.
async fn model_cut<B: SessionBackend>(
    session: &Session<B>,
    served: crate::chat_border::Served,
    heads: Option<&KeptHeads>,
) -> Result<Option<ModelCut>, StoreHeadError> {
    let Some((marker, applied)) = session
        .conversation
        .marker
        .as_ref()
        .zip(session.operations.view_applied.as_ref())
    else {
        return Ok(None);
    };
    // Applying a view and writing its marker are separate writes. An older marker does not
    // describe the new view, which may have no cut at all.
    let first = marker.first_kept_ordinal;
    let after_a_message = served.first.max(2)..=served.newest.saturating_add(1);
    if marker.view_version != applied.view.version || !after_a_message.contains(&first) {
        return Ok(None);
    }
    let key = CutKey {
        incarnation: session.head().incarnation.0,
        history_version: session.operations.history_version,
        view_version: marker.view_version,
        first,
    };
    if first == served.first {
        let part = session.earlier().last().cloned().map(Box::new);
        return Ok(part.map(|part| ModelCut::InPart(cut_in_part::CutInPart { key, part })));
    }
    let read = || async {
        let ordinal = first - 1;
        let damaged = |reason: String| {
            StoreHeadError::Session(SessionError::Fold(format!("model cut: {reason}")))
        };
        let entry = crate::store_read::served_compaction_entries(session, ordinal, 1)
            .await
            .map_err(StoreHeadError::Session)?
            .pop()
            .filter(|entry| entry.ordinal == ordinal)
            .ok_or_else(|| damaged(format!("no entry at ordinal {ordinal}")))?;
        let entry = broca_session_loop::entries::project(&entry).map_err(damaged)?;
        Ok(HeadCut::new(entry.mid, entry.digest, entry.written_at))
    };
    let cut = match heads {
        Some(heads) => heads
            .cut_cell(&session.address().0, key)
            .get_or_try_init(read)
            .await?
            .clone(),
        None => read().await?,
    };
    Ok(Some(ModelCut::Own(first, cut)))
}

/// Read from the same actor that admitted the turn. If that actor closes, a cached
/// head from before the start cannot confirm whether the turn got its folder.
async fn after_start(
    handle: crate::registry::ActorHandle,
) -> Result<StoreHead, crate::serve::ServeError> {
    use crate::store_reads::{StoreReadOutcome, StoreReadReply};
    let retry = || {
        crate::serve::ServeError::Open(
            "The chat closed during the folder check. Read its status again.".into(),
            Some(broca_protocol::ErrorClass::Transient),
        )
    };
    let (reply, answer) = tokio::sync::oneshot::channel();
    handle
        .send(crate::session_cmd::LineageCmd::HeadAfterStart { reply })
        .await
        .map_err(|_| retry())?;
    crate::store_reads::turn::place_taken().await;
    match answer.await.map_err(|_| retry())? {
        StoreReadOutcome::Served(reply) => match *reply {
            StoreReadReply::Head(head) => head.map(|head| *head),
            _ => Err(crate::store_reads::mismatched()),
        },
        StoreReadOutcome::Refused(error) => Err(error),
        StoreReadOutcome::Reopen | StoreReadOutcome::Stored { .. } => Err(retry()),
    }
}

/// Serves `session.head` for the session `key`, kept in the session store: the head built from a
/// read-only load of the session, the input profile it names, the session's prompt-cache clock,
/// and what the caller (`principal`, bound with `scope`) may send.
pub(crate) async fn serve_head(
    registry: &crate::registry::LineageRegistry,
    store: &crate::store_open::StoreRuntime,
    key: &BindIdentity,
    principal: Option<&BindPrincipal>,
    scope: &SendScope,
) -> Result<broca_wire::HeadResponse, crate::serve::ServeError> {
    let owner = matches!(scope, SendScope::Stamped(bind)
        if bind.kind == broca_protocol::ScopeKind::Head && bind.scope.run_id.is_none()
            && bind.scope.flow_id.is_none() && principal == Some(&bind.scope.owner));
    let built = match owner.then(|| registry.open_handle(key)).flatten() {
        Some(handle) => Some(Box::pin(after_start(handle)).await?),
        None => ordinary_head(registry, store, key).await?,
    };
    Ok(render_head(registry, store, key, principal, scope, built).await)
}

async fn render_head(
    registry: &crate::registry::LineageRegistry,
    store: &crate::store_open::StoreRuntime,
    key: &BindIdentity,
    principal: Option<&BindPrincipal>,
    scope: &SendScope,
    built: Option<StoreHead>,
) -> broca_wire::HeadResponse {
    let Some(mut built) = built else {
        return broca_wire::HeadResponse::default();
    };
    let addr = broca_core::session_addr(key);
    built.read_cut(store, &addr).await;
    // Finding the first message still in the model's view can open an earlier part.
    // Read formats second so that part's head need not be opened twice.
    built.read_formats(store, &addr).await;
    finish_head(registry, store, key, built, principal, scope).await
}

async fn ordinary_head(
    registry: &crate::registry::LineageRegistry,
    store: &crate::store_open::StoreRuntime,
    key: &BindIdentity,
) -> Result<Option<StoreHead>, crate::serve::ServeError> {
    use crate::store_reads::query;
    let addr = broca_core::session_addr(key);
    let saw_actor = matches!(registry.slot_state(key), Some("open" | "closing"));
    let closed = store.closed_position(registry, key).await;
    let built = match closed.and_then(|(_, position)| kept_head(store, &addr, position)) {
        Some(built) => built,
        None => {
            // An open actor answers the read itself, which loads nothing.
            if registry.open_handle(key).is_none() {
                store.heads().count_miss(if closed.is_some() {
                    "not_kept"
                } else if matches!(
                    store.class_of(key),
                    Ok(Some(
                        broca_records::session_storage::StorageClass::Ephemeral
                    ))
                ) {
                    "ephemeral"
                } else {
                    "no_position"
                });
            }
            // The read starts from this probe rather than probing the session again.
            let (built, served_at) = match store
                .read_probed(registry, key, query::Head, closed, (saw_actor, None))
                .await?
            {
                Some((built, served_at)) => (*built?, served_at),
                // The session's creation never committed, so it holds nothing: this is the
                // answer for a session never written.
                None => return Ok(None),
            };
            // Kept only when it was built from the session as stored at the position probed,
            // with no actor holding it, so the head is the one that position holds.
            if let (Some((_, position)), Some(served_at)) = (closed, served_at) {
                if served_at == position {
                    store.heads().keep(addr, position, &built, "read");
                }
            }
            built
        }
    };
    Ok(Some(built))
}

/// Adds the same caller and runtime fields to an ordinary head or a release refusal's head. An
/// actor calls it too, so nothing here reads another session's files.
pub(crate) async fn finish_head(
    registry: &crate::registry::LineageRegistry,
    store: &crate::store_open::StoreRuntime,
    key: &BindIdentity,
    mut built: StoreHead,
    principal: Option<&BindPrincipal>,
    scope: &SendScope,
) -> broca_wire::HeadResponse {
    let addr = broca_core::session_addr(key);
    built.known_cut(store.heads(), &addr);
    let sealed_formats = built.known_formats(store.heads(), &addr);
    let sender = built.sender(principal, scope);
    let fallback = built.round.as_ref().and_then(|round| {
        let now_ms = registry
            .handle()
            .retention_service()
            .map_or_else(crate::store_awaits::now_ms, |retention| {
                retention.clock.now_ms()
            });
        round.at(now_ms, store.executor().as_ref())
    });
    let mut reply = built.reply;
    if !broca_protocol::TURN_END_STAMP_SERVED {
        reply.plan_reply = None;
    }
    reply.sender = sender;
    reply.sealed_formats = sealed_formats;
    reply.fallback = fallback;
    reply.input = Some(match built.input {
        InputSource::Unknown => HeadInput::new("unknown"),
        InputSource::Catalog => registry.quoted_media_head(reply.model.as_ref()).await,
        InputSource::Frozen(media) => crate::registry::media_head::frozen_input(media),
    });
    reply.cache = registry
        .cache_clock_reading(key)
        .map(|reading| broca_wire::HeadCacheWire {
            last_sent_at_ms: reading.last_sent_at_ms,
            ttl_ms: reading.ttl_ms,
            expires_at_ms: reading.expires_at_ms(),
            prefix_tokens: reading.prefix_tokens,
            expiry_basis: broca_wire::EXPIRY_BASIS_ESTIMATED.into(),
        });
    waiting_send::refresh(&mut reply, crate::store_awaits::now_ms());
    reply
}

pub(crate) fn kept_head(
    store: &crate::store_open::StoreRuntime,
    addr: &str,
    position: broca_session_store::session::Position,
) -> Option<StoreHead> {
    kept_head_at(store, addr, position, crate::store_awaits::now_ms())
}

fn kept_head_at(
    store: &crate::store_open::StoreRuntime,
    addr: &str,
    position: broca_session_store::session::Position,
    now_ms: u64,
) -> Option<StoreHead> {
    let mut built = store.heads().get(addr, position)?;
    store.heads().count_hit();
    if let Some(awaits) = built
        .reply
        .last_run_state
        .as_mut()
        .and_then(|last| last.awaits.as_mut())
    {
        built.clock.refresh(
            awaits,
            &crate::store_awaits::Labels(Some(store.executor().clone()), None),
            now_ms,
        );
    }
    waiting_send::refresh(&mut built.reply, now_ms);
    Some(built)
}

/// The heads of sessions no actor holds, by session address, each with the position it was built
/// at. A session left at a position keeps the same head, and apps ask for the heads of the same
/// closed sessions again and again, while building one loads the session's whole view, a full
/// read of its log: after one restart, every closed-session view broca loaded was for a head, 142
/// MB of them kept. So the head is kept instead. For a waiting run the cached reply holds the
/// recorded wait, and the next time and cached sign-in label are resolved again on each read.
/// Authorization facts are kept independently of the head reply. At
/// most [`HEADS_KEPT`] sessions, the least recently kept or read forgotten first, so a head
/// polled all along stays however many others are kept after it.
#[derive(Default)]
pub(crate) struct KeptHeads(std::sync::Mutex<KeptHeadsInner>);

/// How many sessions' heads are kept. Bounded by count, not bytes, because a head's size hardly
/// varies with its session: it holds no transcript, only the latest run's state, the model, usage
/// and admission metadata, not the full plans. The count is far above the closed
/// chats an app lists and polls at once, so polling never pushes a polled head out; the memory
/// report's `kept_heads.held` shows what the kept heads hold.
const HEADS_KEPT: usize = 4096;
/// The wait adds two words inline. Bound the optional sign-in lookup, which can contain
/// variable-length credential data, separately from the count of heads.
const HEAD_CLOCK_HEAP_BYTES: usize = 1024;

#[derive(Default)]
struct KeptHeadsInner {
    heads: std::collections::HashMap<String, KeptHead>,
    /// The kept addresses by when each was last kept or read, oldest first.
    order: std::collections::BTreeMap<u64, String>,
    clock: u64,
    /// What the memory report shows of how heads were kept and served.
    counts: broca_wire::KeptHeadCounts,
}

struct KeptHead {
    closed: Option<(broca_session_store::session::Position, Box<StoreHead>)>,
    cut: Option<(CutKey, Arc<OnceCell<HeadCut>>)>,
    terminal: Option<Box<KeptTerminal>>,
    /// The formats of the chat's earlier parts, for the session of that incarnation.
    formats: Option<([u8; 16], Arc<OnceCell<Formats>>)>,
    /// When it was last kept or read, its key in `order`.
    used: u64,
}

#[derive(PartialEq, Eq)]
struct TerminalKey {
    incarnation: [u8; 16],
    history_version: u64,
    run_id: String,
}

struct KeptTerminal {
    key: TerminalKey,
    dispatch: Arc<OnceCell<terminal_error::Dispatch>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct CutKey {
    incarnation: [u8; 16],
    history_version: u64,
    view_version: u64,
    first: u64,
}

impl KeptHeadsInner {
    fn touch(&mut self, addr: &str) -> &mut KeptHead {
        self.clock += 1;
        let used = self.clock;
        self.order.insert(used, addr.to_owned());
        if let Some(entry) = self.heads.get_mut(addr) {
            self.order.remove(&std::mem::replace(&mut entry.used, used));
        } else {
            if self.heads.len() == HEADS_KEPT {
                let (_, oldest) = self.order.pop_first().expect("kept heads are ordered");
                self.heads.remove(&oldest);
            }
            self.heads.insert(
                addr.to_owned(),
                KeptHead {
                    closed: None,
                    cut: None,
                    formats: None,
                    terminal: None,
                    used,
                },
            );
        }
        self.heads.get_mut(addr).expect("touched head exists")
    }
}

impl KeptHeads {
    fn lock(&self) -> std::sync::MutexGuard<'_, KeptHeadsInner> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    // The projected metadata survives appends and actor closes without keeping the entry body.
    // Concurrent reads of the same marker share the first load.
    fn cut_cell(&self, addr: &str, key: CutKey) -> Arc<OnceCell<HeadCut>> {
        let mut kept = self.lock();
        let slot = &mut kept.touch(addr).cut;
        if let Some((_, cell)) = slot.as_ref().filter(|(cached_key, _)| *cached_key == key) {
            return Arc::clone(cell);
        }
        let cell = Arc::new(OnceCell::new());
        *slot = Some((key, Arc::clone(&cell)));
        cell
    }

    fn terminal_cell(
        &self,
        addr: &str,
        key: TerminalKey,
    ) -> Arc<OnceCell<terminal_error::Dispatch>> {
        let mut kept = self.lock();
        let slot = &mut kept.touch(addr).terminal;
        if let Some(cached) = slot.as_deref().filter(|cached| cached.key == key) {
            return Arc::clone(&cached.dispatch);
        }
        let cell = Arc::new(OnceCell::new());
        *slot = Some(Box::new(KeptTerminal {
            key,
            dispatch: Arc::clone(&cell),
        }));
        cell
    }

    /// Where the formats of the earlier parts are kept that the session at `addr` names in its head,
    /// which never change for one `incarnation`. Reads at the same time share the first one.
    fn formats_cell(&self, addr: &str, incarnation: [u8; 16]) -> Arc<OnceCell<Formats>> {
        let mut kept = self.lock();
        let slot = &mut kept.touch(addr).formats;
        if let Some((_, cell)) = slot.as_ref().filter(|(kept, _)| *kept == incarnation) {
            return Arc::clone(cell);
        }
        let cell = Arc::new(OnceCell::new());
        *slot = Some((incarnation, Arc::clone(&cell)));
        cell
    }

    /// The head kept for the session at `addr` and `position`, before refreshing its wait.
    pub(crate) fn get(
        &self,
        addr: &str,
        position: broca_session_store::session::Position,
    ) -> Option<StoreHead> {
        let mut kept = self.lock();
        let (at, head) = kept.heads.get(addr)?.closed.as_ref()?;
        if *at != position {
            return None;
        }
        let head = head.as_ref().clone();
        kept.touch(addr);
        Some(head)
    }

    /// Keeps `head`, built at `position` for the closed session at `addr`.
    /// `source` names what built it, for the memory report: `read` or `close`.
    pub(crate) fn keep(
        &self,
        addr: String,
        position: broca_session_store::session::Position,
        head: &StoreHead,
        source: &'static str,
    ) {
        if head.clock.heap_bytes() > HEAD_CLOCK_HEAP_BYTES {
            self.count_not_kept("wait_too_large");
            return;
        }
        let mut head = head.clone();
        if let Some(awaits) = head
            .reply
            .last_run_state
            .as_mut()
            .and_then(|last| last.awaits.as_mut())
        {
            head.clock.clear(awaits);
        }
        let mut kept = self.lock();
        *kept.counts.kept.entry(source.to_owned()).or_default() += 1;
        kept.touch(&addr).closed = Some((position, Box::new(head)));
    }

    /// What the kept heads hold, walked now (see `broca_session_store::held`), with their cap.
    pub(crate) fn memory(&self) -> broca_wire::MemoryCache {
        use broca_session_store::held::{serde_heap_bytes, HeldBytes};
        let kept = self.lock();
        let mut parts = std::collections::BTreeMap::<String, u64>::new();
        let mut add = |part: &str, bytes: usize| {
            *parts.entry(part.to_owned()).or_default() += bytes as u64;
        };
        for (addr, entry) in &kept.heads {
            add(
                "keys",
                std::mem::size_of::<(String, KeptHead)>()
                    + std::mem::size_of::<(u64, String)>()
                    + 2 * addr.heap_bytes(),
            );
            if let Some((_, head)) = &entry.closed {
                add("head", std::mem::size_of_val(head.as_ref()));
                add("reply", serde_heap_bytes(&head.reply));
                // The reply's serde walk counts the owned strings but not the box around them.
                if let Some(waiting) = head.reply.waiting_send.as_deref() {
                    add("reply", std::mem::size_of_val(waiting));
                }
                if let Some(at) = &head.cut_in_part {
                    add("cut", at.part.heap_bytes());
                }
                add("ownership", serde_heap_bytes(&head.ownership));
                add("senders", serde_heap_bytes(&head.senders));
                add("wait_clock", head.clock.heap_bytes());
                add("formats", head.formats.heap_bytes());
                if let Some(round) = &head.round {
                    add(
                        "fallback_round",
                        std::mem::size_of_val(round.as_ref()) + round.as_ref().heap_bytes(),
                    );
                }
            }
            if let Some((_, cell)) = &entry.cut {
                add(
                    "cut",
                    std::mem::size_of_val(cell.as_ref()) + cell.get().map_or(0, serde_heap_bytes),
                );
            }
            if let Some((_, cell)) = &entry.formats {
                add(
                    "formats",
                    std::mem::size_of_val(cell.as_ref()) + cell.get().map_or(0, serde_heap_bytes),
                );
            }
            if let Some(terminal) = &entry.terminal {
                add(
                    "terminal_dispatch",
                    std::mem::size_of_val(terminal.as_ref())
                        + terminal.key.run_id.heap_bytes()
                        + std::mem::size_of_val(terminal.dispatch.as_ref()),
                );
            }
        }
        let estimated: u64 = parts.values().sum();
        broca_wire::MemoryCache {
            entries: kept.heads.len() as u64,
            max_entries: HEADS_KEPT as u64,
            estimated_bytes: estimated,
            estimated_by_part: Some(parts),
            ..Default::default()
        }
    }

    /// Counts a closed session's `session.head` a kept head answered.
    pub(crate) fn count_hit(&self) {
        self.lock().counts.hits += 1;
    }

    /// Counts why the first lookup did not find a kept head. A closing actor can still publish
    /// the head before the read needs to load a view.
    pub(crate) fn count_miss(&self, why: &'static str) {
        *self.lock().counts.misses.entry(why.to_owned()).or_default() += 1;
    }

    /// Counts a head built and not kept, with why (see `broca_wire::KeptHeadCounts::not_kept`).
    pub(crate) fn count_not_kept(&self, why: &'static str) {
        *self
            .lock()
            .counts
            .not_kept
            .entry(why.to_owned())
            .or_default() += 1;
    }
    /// What the memory report shows of kept heads: how they were kept and served, and what they
    /// hold now.
    pub(crate) fn counts(&self) -> broca_wire::KeptHeadCounts {
        let mut counts = self.lock().counts.clone();
        counts.held = self.memory();
        counts
    }
}

/// A head that couldn't be built. Only a backend failure is worth a retry: anything else is the
/// session's stored bytes or state being wrong, which reading again won't change.
pub(crate) fn head_failed(
    session: &broca_session_store::head::SessionTriple,
    run_id: Option<&str>,
    error: StoreHeadError,
) -> crate::serve::ServeError {
    use broca_protocol::ErrorClass;
    tracing::warn!(?session, ?run_id, ?error, "build the session's head");
    if matches!(&error, StoreHeadError::Session(error) | StoreHeadError::Read(crate::store_read::StoreReadError::Session(error))
        if crate::store_open::needs_deployment_key(error))
        || matches!(&error, StoreHeadError::Setup(error) if error == crate::store_open::SETUP_KEY_UNAVAILABLE)
    {
        return crate::store_open::stored_key_unavailable().into();
    }
    let class =
        match &error {
            StoreHeadError::Session(SessionError::Backend(_))
            | StoreHeadError::Read(crate::store_read::StoreReadError::Session(
                SessionError::Backend(_),
            )) => ErrorClass::Transient,
            StoreHeadError::NoTime => return crate::serve::ServeError::Open(
                "session_time_unknown: no record of the session carries a time, so session.head \
                 can't say when it last changed"
                    .into(),
                Some(ErrorClass::Permanent),
            ),
            _ => ErrorClass::Permanent,
        };
    let message = if class == ErrorClass::Transient {
        "broca could not read this session's summary. Try again."
    } else {
        "broca could not read this session's saved summary. Retrying won't help."
    };
    crate::serve::ServeError::Open(message.into(), Some(class))
}

/// The plan manifest `start` froze, from the setup parts it names; `None` without a plan.
fn frozen_manifest(
    start: &RunStart,
    parts: &dyn Parts,
) -> Result<Option<std::sync::Arc<broca_records::record::PlanManifest>>, StoreHeadError> {
    broca_session_loop::run::frozen_manifest(start, parts).map_err(|error| match error {
        broca_session_loop::LoopError::Parts(reason)
            if reason == crate::store_open::SETUP_KEY_UNAVAILABLE =>
        {
            StoreHeadError::Setup(reason)
        }
        error => StoreHeadError::Setup(format!("run {}: {error:?}", start.run_id)),
    })
}

/// The model a run start ran, with the variant its send named, read from the run's config: an
/// empty variant is none.
fn run_model(start: &RunStart) -> HeadModel {
    let mut model = HeadModel::new(&start.model.provider_module_id, &start.model.model_id);
    model.variant = start
        .run_choices
        .as_ref()
        .and_then(|choices| choices.get("config"))
        .and_then(|config| config.get("variant"))
        .and_then(|variant| variant.as_str())
        .filter(|variant| !variant.is_empty())
        .map(str::to_owned);
    model
}

/// The `media` member of the render config the latest run renders with.
fn frozen_media(
    run: &broca_session_store::fold::operations::Run,
    start: &RunStart,
    parts: &dyn Parts,
) -> Result<Option<serde_json::Value>, StoreHeadError> {
    Ok(read_render_config(run, start, parts, |config| config.get("media").cloned())?.flatten())
}

/// `read` of the render config the latest run renders with: the one a resume refroze, else the
/// one its start froze. `None` when the run froze none.
fn read_render_config<T>(
    run: &broca_session_store::fold::operations::Run,
    start: &RunStart,
    parts: &dyn Parts,
    read: impl FnOnce(&serde_json::Value) -> T,
) -> Result<Option<T>, StoreHeadError> {
    if let Some(refrozen) = &run.refrozen_render {
        return Ok(refrozen.get("render_config").map(read));
    }
    let Some(part) = start
        .setup
        .iter()
        .find(|part| part.kind == PartKind::RenderConfig)
    else {
        return Ok(None);
    };
    let config = broca_session_loop::parts::shared_value(parts, part).map_err(|error| {
        if error == crate::store_open::SETUP_KEY_UNAVAILABLE {
            StoreHeadError::Setup(error)
        } else {
            StoreHeadError::Setup(format!("run {}: {error}", start.run_id))
        }
    })?;
    let config = start
        .render_config(config)
        .map_err(|error| StoreHeadError::Setup(error.to_string()))?;
    Ok(Some(read(&config)))
}

/// The effort a run sends when its send named no variant, read from its frozen render config:
/// the model's documented default, recorded there as a variant (only on the OpenAI families, see
/// `broca_catalog`'s `apply_default_effort`), else an effort the model itself froze, such as a
/// ChatGPT pro model's. `None` when the run sends no effort, as a Claude or Gemini run that named
/// none: the vendor then applies its own default, which broca can't vouch for.
fn default_effort(config: &serde_json::Value) -> Option<String> {
    config
        .pointer("/variant/name")
        .or_else(|| config.get("reasoning_effort"))
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
}

/// The reason the end of the run `run_id` recorded for interrupting it, read through the id
/// index, so a run whose records were sealed is found too.
async fn recorded_interrupt_reason<B: SessionBackend>(
    session: &Session<B>,
    run_id: &str,
) -> Result<Option<String>, StoreHeadError> {
    let records = session
        .find_id(IdKind::RunId, run_id)
        .await
        .map_err(StoreHeadError::Session)?;
    // The head takes the reason of the run's last interrupted end, even when that end recorded
    // none.
    Ok(records
        .into_iter()
        .rev()
        .find_map(|(_, record)| match record {
            Record::RunEnd(end) if end.reason == RunFinishReason::Interrupted => {
                Some(end.interrupt_reason)
            }
            _ => None,
        })
        .flatten())
}

#[cfg(test)]
#[path = "store_head_tests.rs"]
mod tests;
