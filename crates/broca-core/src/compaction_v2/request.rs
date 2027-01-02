//! Request-boundary orchestration. Applying views, flushing notices, and the
//! usable-window check all finish before the caller can make a model request.

use broca_protocol::{media_limits::MediaOver, MediaRef, Message};
use cortexkit_role_compaction::{
    notice::{Conditions, Event},
    read::Entry,
    ride::{RideCause, RideRequest},
    view::{AppliedView, InsertedImage, View},
};
use tokio_util::sync::CancellationToken;

use super::{
    conditions::{self, SendContext},
    received::ReceivedView,
    render,
    runtime::{Plane, RideReply, Runtime, SetupStatus, COLD_RIDE_DEADLINE, RIDE_DEADLINE},
    state::{Boundary, Journal, State},
    views,
};

/// What a step that a restart cut may still ask its compaction provider for.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum AfterApply {
    #[default]
    None,
    /// There is no applied view after the refresh, so the surface-change ride is still owed.
    SurfaceChange,
    /// The post-refresh view is applied. An unsent request can get an over-limit opportunity
    /// if rendering that view shows it is still too large.
    OverLimit,
    /// The trial model began answering after the loop gave the compaction provider a
    /// chance to supply another view. Retrying the step does not repeat that request.
    RideSettled,
    /// The log proves that the step sent nothing before the restart: it asks for everything a new
    /// step asks for, also when a view is applied.
    Unsent,
}

#[derive(Clone, Copy)]
pub struct At<'a> {
    pub after_apply: AfterApply,
    pub step: u64,
    pub preset: &'a str,
    pub entries: &'a [Entry],
    pub rides: &'a super::entries::RideEnvelopes,
    pub stored: &'a [Message],
    pub conditions: &'a Conditions,
    /// The version the run's views plan at.
    pub plan_version: conditions::ViewPlanVersion,
    pub previous: Option<&'a SendContext>,
    pub current: &'a SendContext,
    /// The prompt cache has provably expired (see `conditions::cache_proven_expired`).
    pub cache_expired: bool,
    /// The session's current requests ask for a cache lifetime that can prove expiry, so Setup
    /// lists `cache_expired` as a cause broca detects.
    pub detects_cache_expired: bool,
    /// How many entries the runner can read cheaply for an `after` page, including look-ahead.
    pub after_page_entry_budget: usize,
    pub chain_reset: bool,
    pub now: u64,
    pub next_mid: &'a str,
    /// What the run's earlier renders kept of the entries they rendered, for this request's
    /// renders to reuse and bring up to date (see `render::RenderCache`); `None` renders every
    /// entry.
    pub render: Option<&'a render::RenderCache>,
    /// The model provider refused this step's request as too long, so it is prepared again
    /// after an `over_limit` ride.
    pub overflow: Option<Overflow>,
    /// Media-limit violations from the exact render or a model-provider refusal.
    pub media_over: Option<&'a [MediaOver]>,
    /// Image count and side checks available without reading or encoding objects.
    pub media_shape: Option<&'a MediaShape<'a>>,
    /// The normal causes were already checked before the exact renderer asked for a media ride.
    pub media_reentry: bool,
    /// The run loop is replaying a durable step, not reentering a live step for a media ride.
    pub media_replay: bool,
    /// What ends the wait for the provider's answer to a ride or to Setup before that answer or
    /// its deadline; `None` waits for those.
    pub stops: Option<Stops<'a>>,
}

/// The signals that end a run's wait for its compaction provider at once.
#[derive(Clone, Copy)]
pub struct Stops<'a> {
    /// The run is cancelled: a person stopped it, or a message interrupts it.
    pub cancel: &'a CancellationToken,
    /// The process stops.
    pub stop: &'a CancellationToken,
}

impl<'a> At<'a> {
    /// Resolves once the run no longer waits for its compaction provider.
    async fn stopped(&self) {
        let Some(stops) = self.stops else {
            return std::future::pending().await;
        };
        tokio::select! {
            () = stops.cancel.cancelled() => {}
            () = stops.stop.cancelled() => {}
        }
    }

    /// This step with the longer transcript of `reached` in place of its own. The conditions stay
    /// the step's: those of `reached` hold only once the view it was read for is applied.
    fn over(&self, reached: &'a Reached) -> Self {
        Self {
            entries: &reached.entries,
            rides: &reached.rides,
            stored: &reached.stored,
            ..*self
        }
    }
}

/// The step's transcript read again for a view a ride answered with (see [`ReadBack::reach`]).
pub struct Reached {
    /// The version of the view it was read for.
    pub view: u64,
    pub entries: std::sync::Arc<Vec<Entry>>,
    pub rides: std::sync::Arc<super::entries::RideEnvelopes>,
    pub stored: Vec<Message>,
    /// The step's conditions once the view is applied.
    pub applied: Conditions,
}

pub type MediaShape<'a> = dyn Fn(&[Message]) -> Vec<MediaOver> + Sync + 'a;

/// A model provider's refusal of a step's request as too long.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Overflow {
    /// The refused request's size in tokens, when the refusal states it.
    pub request_tokens: Option<u64>,
}

#[derive(Debug)]
pub enum Prepared {
    Ready {
        prompt: Vec<Message>,
        applied: Option<AppliedView>,
        request_tokens: u64,
        /// Stored messages the render read back whole, by position: content released from
        /// memory that the applied view sends again. The caller holds them from now on.
        restored: Vec<(usize, Message)>,
        /// The blocks of the stored prompt, by position and block index, whose content the
        /// request's render didn't read (`render::releasable`), for the caller to release.
        releasable: Vec<(usize, Vec<usize>)>,
        /// The bytes of the images the applied view inserted, which `prompt` names by reference
        /// only (`host::inserted_media`).
        media: broca_protocol::request::ViewMedia,
        media_managed: bool,
        media_frozen: bool,
        media_ride: Option<MediaRide>,
        /// The version of the view whose [`Reached`] transcript the positions above count in;
        /// `None` when they count in the stored prompt the step was given.
        reached: Option<u64>,
    },
    CompactionUnavailable,
    OverflowRideUnanswered,
    /// The run was cancelled, or the process stops, while it waited for the provider's answer to
    /// a ride or to Setup ([`At::stops`]). There is no request to send.
    Stopped,
    ContextCeiling {
        request_tokens: u64,
        usable_window: u64,
    },
}

#[derive(Debug)]
pub struct MediaRide {
    pub checked: Vec<MediaOver>,
    pub applied: bool,
}

/// Called before StepStarted. A resumed, already frozen step cannot adopt a
/// view accepted after that step began; a ride remains the explicit exception.
pub async fn apply_boundary(
    state: &tokio::sync::Mutex<State>,
    runtime: &Runtime,
    journal: &impl Journal,
    boundary: Boundary<'_>,
) -> Result<(), String> {
    let mut state = state.lock().await;
    if !state.step_is_frozen(boundary.step) {
        for event in state.apply(journal, boundary).await? {
            runtime.event(event);
        }
    } else {
        for event in state.recover_marker(journal, boundary).await? {
            runtime.event(event);
        }
    }
    Ok(())
}

/// Reads back whole the stored prompt's messages whose released content a render needs (see
/// `render::released_but_read`).
#[allow(async_fn_in_trait)]
pub trait ReadBack {
    /// The messages at `positions` of `stored`, each with its released blocks read back.
    async fn read_back(
        &self,
        stored: &[Message],
        positions: &[usize],
    ) -> Result<Vec<Message>, String>;

    /// The transcript to check and render `view` over, when the one the step was given doesn't
    /// hold every message after `view`'s cut: a provider may answer a ride with a view that cuts
    /// earlier than the view before it, or not at all. `None` when it holds them.
    async fn reach(&self, _view: &View) -> Result<Option<Reached>, String> {
        Ok(None)
    }
}

/// Renders `at.stored` under `view`, first reading back through `read_back` any stored message
/// whose released content the view sends. `restored` collects what was read back, and a later
/// render of the same step reuses it. Returns the prompt and the blocks it didn't read.
async fn render_reading_back(
    at: &At<'_>,
    view: Option<&View>,
    restored: &mut Vec<(usize, Message)>,
    image: &mut impl FnMut(&InsertedImage) -> Result<MediaRef, String>,
    read_back: &impl ReadBack,
) -> Result<(Vec<Message>, Vec<(usize, Vec<usize>)>), String> {
    let (edits, plan) = render::plan_for_render(
        at.entries,
        view,
        &at.conditions.rules,
        super::host::view_floor(at.conditions),
        at.plan_version,
    )?;
    let mut stored = std::borrow::Cow::Borrowed(at.stored);
    patch(&mut stored, restored);
    let missing = render::released_but_read(&stored, at.entries, &plan);
    if !missing.is_empty() {
        let whole = read_back.read_back(&stored, &missing).await?;
        if whole.len() != missing.len() {
            return Err("a read back returned another number of messages than asked".into());
        }
        for (position, message) in missing.into_iter().zip(whole) {
            restored.retain(|(at, _)| *at != position);
            restored.push((position, message));
        }
        patch(&mut stored, restored);
    }
    let releasable = render::releasable(&stored, at.entries, &plan);
    let prompt = render::prompt_planned(
        &stored, at.entries, at.rides, &edits, plan, image, at.render,
    )?;
    Ok((prompt, releasable))
}

/// `stored` with each message `restored` names in its place.
fn patch(stored: &mut std::borrow::Cow<'_, [Message]>, restored: &[(usize, Message)]) {
    if restored.is_empty() {
        return;
    }
    let stored = stored.to_mut();
    for (position, message) in restored {
        if let Some(slot) = stored.get_mut(*position) {
            *slot = message.clone();
        }
    }
}

/// Prepares the step's request (see the module's notes), reading back through `read_back` the
/// stored messages whose released content the applied view sends.
#[allow(clippy::too_many_arguments)]
pub async fn prepare_reading_back(
    state: &tokio::sync::Mutex<State>,
    runtime: &Runtime,
    journal: &impl Journal,
    plane: &dyn Plane,
    at: At<'_>,
    read_back: &impl ReadBack,
    mut image: impl FnMut(&InsertedImage) -> Result<MediaRef, String>,
    mut estimate: impl FnMut(&[Message]) -> Result<u64, String>,
) -> Result<Prepared, String> {
    let mut restored = Vec::new();
    let (mut view, frozen, own) = {
        let mut state = state.lock().await;
        // A step that was started before, and may have sent its request, keeps the view it had.
        let frozen = state.step_is_frozen(at.step) && at.after_apply != AfterApply::Unsent;
        state.start_step(at.step);
        let own = state.own_entries(at.entries);
        (state.shared_view_for_step(at.step), frozen, own)
    };
    let mut setup = conditions::setup_request(
        at.preset,
        at.conditions,
        at.now,
        at.detects_cache_expired,
        at.after_page_entry_budget,
    );
    setup.applied_view = view.as_deref().map(View::applied);
    setup.newest = views::newest(own);
    // Promise a first view only while the request is still open to one. In
    // particular, a replay can have frozen the absence of a view.
    if view.is_none() && !frozen && !at.media_replay && !at.media_reentry && at.overflow.is_none() {
        setup.view_in_setup = Some(true);
    }
    runtime.observe(own);
    // With no view to fall back on, an unanswered Setup is waited out for a bounded time before
    // the run ends; a refused one ends it at once.
    let Some(status) = set_up(runtime, plane, &setup, &at).await else {
        return Ok(Prepared::Stopped);
    };
    if status == SetupStatus::NotReady && view.is_none() {
        let ready = tokio::select! {
            biased;
            () = at.stopped() => return Ok(Prepared::Stopped),
            ready = runtime.wait_out_unanswered_setup(plane, &setup) => ready,
        };
        if !ready {
            return Ok(Prepared::CompactionUnavailable);
        }
    }
    let mut at = at;
    // Take the newest accepted view after ready, including one that arrived between the
    // step boundary and Setup. A later Setup during a ride or notice cannot promise this.
    let given = if setup.view_in_setup.take() == Some(true) && status != SetupStatus::AlreadyReady {
        let waiting = waiting_view(state, runtime, journal, &mut setup, &at, read_back).await?;
        view = state.lock().await.shared_view_for_step(at.step);
        waiting.reached
    } else {
        None
    };
    if let Some(reached) = &given {
        at = at.over(reached);
        at.conditions = &reached.applied;
    }
    // Ordinarily, a resumed step with an applied view keeps exactly the bytes it may have sent.
    // A durable surface change can authorize another opportunity when the step has not sent.
    let frozen = (frozen && view.is_some()) || at.after_apply == AfterApply::RideSettled;
    // Claimed only where the accepted Setup listed it.
    let cache_expired = at.cache_expired && runtime.detects_cache_expired().await;
    let (mut prompt, mut releasable) =
        render_reading_back(&at, view.as_deref(), &mut restored, &mut image, read_back).await?;
    let mut tokens = estimate(&prompt)?;
    let mut causes = if frozen || at.media_reentry {
        Vec::new()
    } else {
        conditions::ride_causes(
            at.previous,
            at.current,
            cache_expired,
            at.chain_reset,
            tokens,
            at.conditions,
        )
    };
    if at.after_apply == AfterApply::SurfaceChange && !causes.contains(&RideCause::SurfaceChange) {
        causes.push(RideCause::SurfaceChange);
    }
    // A request the model provider refused as too long rides for a smaller view even on a step
    // that already applied one: the refused bytes were never processed, so no cache they could
    // have written is lost by changing them. The ride names the provider's own count.
    let mut ride_tokens = Some(tokens);
    if let Some(overflow) = at.overflow {
        if !causes.contains(&RideCause::OverLimit) {
            causes.push(RideCause::OverLimit);
        }
        ride_tokens = overflow.request_tokens;
    }
    // Count and dimensions can join an already known opportunity. The provider renderer
    // measures the complete encoded body later, with its final system, notes and output cap.
    // Both live and recovered steps hold a view snapshot. Only a durable replay must fit
    // the same view without another media ride; live reentry still gets its opportunity.
    let media_frozen = at.media_replay;
    let media_over = if !media_frozen && runtime.provides_media_limits().await {
        at.media_over.map(<[MediaOver]>::to_vec).or_else(|| {
            (!causes.is_empty())
                .then_some(at.media_shape)
                .flatten()
                .map(|check| check(&prompt))
                .filter(|over| !over.is_empty())
        })
    } else {
        None
    };
    if media_over.is_some() {
        causes.push(RideCause::MediaOverLimit);
    }
    let mut media_ride = None;
    // The transcript a ride's view brought, once it applied. Every later part of the step reads
    // that one, and what was read back so far names positions in the one before it.
    let (mut first, mut second) = (None, None);
    let usable = conditions::usable_window(at.conditions);
    let mut rode_over_limit = causes.contains(&RideCause::OverLimit);
    if !causes.is_empty() {
        let (outcome, reached) = ride(
            state,
            runtime,
            journal,
            plane,
            &mut setup,
            &at,
            (causes, ride_tokens, media_over.as_deref()),
            read_back,
        )
        .await?;
        if outcome == RideOutcome::Stopped {
            return Ok(Prepared::Stopped);
        }
        first = reached;
        if let Some(reached) = &first {
            at = at.over(reached);
            at.conditions = &reached.applied;
            restored.clear();
        }
        // A request already refused for length must not be sent again on silence.
        if at.overflow.is_some() && outcome == RideOutcome::Unanswered {
            return Ok(Prepared::OverflowRideUnanswered);
        }
        let applied = outcome == RideOutcome::Applied;
        media_ride = media_over.map(|checked| MediaRide { checked, applied });
        view = state.lock().await.shared_view_for_step(at.step);
        (prompt, releasable) =
            render_reading_back(&at, view.as_deref(), &mut restored, &mut image, read_back).await?;
        tokens = estimate(&prompt)?;
    }
    // A cache-rewrite ride can return a larger view. It still owes an over-limit
    // opportunity before refusal, just as a request initially over the limit does.
    if over_limit_ride_needed(tokens, usable, rode_over_limit, frozen, at.after_apply) {
        let (outcome, reached) = ride(
            state,
            runtime,
            journal,
            plane,
            &mut setup,
            &at,
            (vec![RideCause::OverLimit], Some(tokens), None),
            read_back,
        )
        .await?;
        if outcome == RideOutcome::Stopped {
            return Ok(Prepared::Stopped);
        }
        second = reached;
        if let Some(reached) = &second {
            at = at.over(reached);
            at.conditions = &reached.applied;
            restored.clear();
        }
        rode_over_limit = true;
        view = state.lock().await.shared_view_for_step(at.step);
        (prompt, releasable) =
            render_reading_back(&at, view.as_deref(), &mut restored, &mut image, read_back).await?;
        tokens = estimate(&prompt)?;
    }
    // A ride can find that the provider lost the session, which sends Setup again.
    if set_up(runtime, plane, &setup, &at).await.is_none() {
        return Ok(Prepared::Stopped);
    }
    runtime
        .flush(
            plane,
            &setup,
            at.conditions,
            view.as_deref().map(View::applied).as_ref(),
        )
        .await;
    if tokens > usable {
        debug_assert!(rode_over_limit || frozen);
        return Ok(Prepared::ContextCeiling {
            request_tokens: tokens,
            usable_window: usable,
        });
    }
    Ok(Prepared::Ready {
        prompt,
        applied: view.as_deref().map(View::applied),
        request_tokens: tokens,
        restored,
        releasable,
        media: view
            .as_deref()
            .map(super::host::inserted_media)
            .unwrap_or_default(),
        media_managed: runtime.provides_media_limits().await,
        media_frozen,
        media_ride,
        reached: second
            .as_ref()
            .or(first.as_ref())
            .or(given.as_ref())
            .map(|reached| reached.view),
    })
}

/// Whether Setup was needed and answered. `None` once the run
/// stopped waiting for the answer ([`At::stops`]): the provider still counts as needing Setup, so
/// the session's next request sends it again.
async fn set_up(
    runtime: &Runtime,
    plane: &dyn Plane,
    setup: &cortexkit_role_compaction::setup::SetupRequest,
    at: &At<'_>,
) -> Option<SetupStatus> {
    tokio::select! {
        // A provider that is ready already is never waited for, so a stop doesn't change what
        // follows.
        biased;
        status = runtime.ensure_setup(plane, setup) => Some(status),
        () = at.stopped() => None,
    }
}

fn over_limit_ride_needed(
    tokens: u64,
    usable: u64,
    rode_over_limit: bool,
    frozen: bool,
    after_apply: AfterApply,
) -> bool {
    // An unsent request can get an over-limit opportunity after a durable plan refresh,
    // even if the step already has a frozen view.
    tokens > usable
        && !rode_over_limit
        && (!frozen
            || matches!(
                after_apply,
                AfterApply::SurfaceChange | AfterApply::OverLimit | AfterApply::Unsent
            ))
}

#[derive(PartialEq, Eq)]
enum RideOutcome {
    Applied,
    NoView,
    Unanswered,
    /// The run stopped waiting for the answer ([`At::stops`]).
    Stopped,
}

/// What came of the newest accepted view that no step had applied yet.
#[derive(Default)]
struct Waiting {
    applied: bool,
    /// The longer transcript the view needed, kept only when the step adopted the view.
    reached: Option<Reached>,
}

/// Applies the newest accepted view, when no step has applied it yet, under the same boundary
/// rules as a ride's answer.
async fn waiting_view(
    state: &tokio::sync::Mutex<State>,
    runtime: &Runtime,
    journal: &impl Journal,
    setup: &mut cortexkit_role_compaction::setup::SetupRequest,
    at: &At<'_>,
    read_back: &impl ReadBack,
) -> Result<Waiting, String> {
    let accepted = {
        let state = state.lock().await;
        let applied = state.applied_identity();
        state
            .latest_received()
            .map(ReceivedView::shared_view)
            .filter(|latest| applied.as_ref() != Some(&latest.applied()))
    };
    let Some(accepted) = accepted else {
        return Ok(Waiting::default());
    };
    let identity = accepted.applied();
    let reached = read_back.reach(&accepted).await?;
    let over = reached.as_ref().map_or(*at, |reached| at.over(reached));
    let mut state = state.lock().await;
    apply_ride_answer(&mut state, runtime, journal, setup, &over).await?;
    // A view that the boundary refused leaves the step on its own transcript.
    let applied = state.applied_identity().as_ref() == Some(&identity);
    Ok(Waiting {
        applied,
        reached: reached.filter(|_| applied),
    })
}

/// Rides for a view. When the answer brings none that the step can use, the newest view the
/// provider has published goes into this request instead of the next one. Most causes say that the
/// prompt is written to the cache anew now, so taking the view later would write it a second time;
/// for the others it's the same one write, a step earlier.
#[allow(clippy::too_many_arguments)]
async fn ride(
    state: &tokio::sync::Mutex<State>,
    runtime: &Runtime,
    journal: &impl Journal,
    plane: &dyn Plane,
    setup: &mut cortexkit_role_compaction::setup::SetupRequest,
    at: &At<'_>,
    opportunity: (Vec<RideCause>, Option<u64>, Option<&[MediaOver]>),
    read_back: &impl ReadBack,
) -> Result<(RideOutcome, Option<Reached>), String> {
    let (outcome, reached) = ask_ride(
        state,
        runtime,
        journal,
        plane,
        setup,
        at,
        opportunity,
        read_back,
    )
    .await?;
    if matches!(outcome, RideOutcome::NoView | RideOutcome::Unanswered) {
        let waiting = waiting_view(state, runtime, journal, setup, at, read_back).await?;
        if waiting.applied {
            return Ok((RideOutcome::Applied, waiting.reached));
        }
    }
    Ok((outcome, reached))
}

/// The ride's outcome, with the transcript its view brought when it applied one that needs more
/// messages than the step's own transcript holds.
#[allow(clippy::too_many_arguments)]
async fn ask_ride(
    state: &tokio::sync::Mutex<State>,
    runtime: &Runtime,
    journal: &impl Journal,
    plane: &dyn Plane,
    setup: &mut cortexkit_role_compaction::setup::SetupRequest,
    at: &At<'_>,
    opportunity: (Vec<RideCause>, Option<u64>, Option<&[MediaOver]>),
    read_back: &impl ReadBack,
) -> Result<(RideOutcome, Option<Reached>), String> {
    let (causes, tokens, media_over) = opportunity;
    let deadline = if causes.contains(&RideCause::CacheExpired) {
        COLD_RIDE_DEADLINE
    } else {
        RIDE_DEADLINE
    };
    let mut request = RideRequest::new(causes, deadline.as_millis() as u64, at.conditions.clone());
    request.applied_view = state.lock().await.view_for_step(at.step).map(View::applied);
    if request.causes.contains(&RideCause::OverLimit) {
        request.request_tokens = tokens;
    }
    request.media_over = media_over
        .filter(|over| !over.is_empty())
        .map(<[MediaOver]>::to_vec);
    // Nothing from the ride is kept until its answer arrives, so dropping the wait leaves the views
    // as they were. It also lets the session's next call to the provider go out.
    let reply = tokio::select! {
        biased;
        () = at.stopped() => return Ok((RideOutcome::Stopped, None)),
        reply = runtime.ride(plane, setup, &request) => reply,
    };
    let received = match reply {
        RideReply::View(received) => received,
        RideReply::NoView => return Ok((RideOutcome::NoView, None)),
        RideReply::Unanswered => return Ok((RideOutcome::Unanswered, None)),
    };
    // A view a moved-in session refuses for cutting before its move reads nothing first.
    let moved = state
        .lock()
        .await
        .check_moved(journal, at.entries, received.view())
        .await?;
    let reached = match moved {
        Ok(()) => read_back.reach(received.view()).await?,
        Err(_) => None,
    };
    let over = reached.as_ref().map_or(*at, |reached| at.over(reached));
    let at = &over;
    let version = received.view().version;
    let identity = received.view().applied();
    let publication = super::diagnostics::Publication::from_view(received.view());
    let mut state = state.lock().await;
    let answer = state
        .accept(
            journal,
            at.entries,
            received,
            &at.conditions.rules,
            super::host::view_floor(at.conditions),
            at.plan_version,
        )
        .await
        .inspect_err(|_| journal.view_refused(&publication, "internal_error"))?;
    // A crash can leave a ride's view accepted but not applied. Resumed, the step rides again,
    // and the provider re-offers that same view: it is still this step's answer, so it applies
    // now instead of being refused as not newer.
    let reoffered = answer.is_err()
        && state
            .latest()
            .is_some_and(|latest| latest.applied() == identity);
    match answer {
        Ok(()) => apply_ride_answer(&mut state, runtime, journal, setup, at).await?,
        Err(_) if reoffered => apply_ride_answer(&mut state, runtime, journal, setup, at).await?,
        Err(refusal) => {
            journal.view_refused(&publication, &super::diagnostics::refusal_code(&refusal));
            runtime.event(Event::ViewRefused { version, refusal });
            return Ok((RideOutcome::NoView, None));
        }
    }
    Ok((RideOutcome::Applied, reached))
}

/// Applies at this step's boundary the view a ride answered with, or one that was waiting.
async fn apply_ride_answer(
    state: &mut State,
    runtime: &Runtime,
    journal: &impl Journal,
    setup: &mut cortexkit_role_compaction::setup::SetupRequest,
    at: &At<'_>,
) -> Result<(), String> {
    let boundary = Boundary {
        step: at.step,
        entries: at.entries,
        rules: &at.conditions.rules,
        floor: super::host::view_floor(at.conditions),
        plan_version: at.plan_version,
        next_mid: at.next_mid,
    };
    for event in state.apply(journal, boundary).await? {
        runtime.event(event);
    }
    setup.applied_view = state.applied_identity();
    Ok(())
}

#[cfg(test)]
mod surface_change_tests {
    use super::*;

    #[test]
    fn a_recovered_surface_change_with_only_a_pre_refresh_view_can_ride_over_limit() {
        assert!(over_limit_ride_needed(
            101,
            100,
            false,
            false,
            AfterApply::SurfaceChange
        ));
        assert!(over_limit_ride_needed(
            101,
            100,
            false,
            true,
            AfterApply::SurfaceChange
        ));
        assert!(!over_limit_ride_needed(
            101,
            100,
            false,
            true,
            AfterApply::None
        ));
        assert!(!over_limit_ride_needed(
            101,
            100,
            true,
            true,
            AfterApply::SurfaceChange
        ));
    }

    #[test]
    fn a_recovered_post_refresh_view_gets_one_opportunity_if_its_request_is_too_large() {
        assert!(!over_limit_ride_needed(
            100,
            100,
            false,
            true,
            AfterApply::OverLimit
        ));
        assert!(over_limit_ride_needed(
            101,
            100,
            false,
            true,
            AfterApply::OverLimit
        ));
        assert!(!over_limit_ride_needed(
            101,
            100,
            true,
            true,
            AfterApply::OverLimit
        ));
    }
}
