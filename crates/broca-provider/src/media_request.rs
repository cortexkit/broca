//! Preparation shared by the native media renderers. This module does not change any family's
//! wire grammar. Call it with the post-compaction-view prompt, before tag rendering, then use
//! `PreparedMedia::base64` at the corresponding location in the family's request shape.
//!
//! `prepare` enforces the encoded media payload budget. A renderer MUST subsequently call
//! `fit_request` with the length of its actual serialized request (including markers, text,
//! tools, wrappers and base64). Admission must use that same measurement before publishing
//! new input. Payload-only preparation is not proof that a complete request fits.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use broca_core::media_request::{MediaBinding, MediaChange, MediaId, MediaLocation, SessionMedia};
use broca_protocol::media_limits::{Fit, MediaLimit, MediaLimits, MediaOver, MediaRefusal, Usage};
use broca_protocol::{
    content::media_not_shown_marker, media_event::MediaEvent, request::ViewMedia, ContentBlock,
    MediaKind, MediaMarkerReason, MediaRef, Message, ToolOutput, ToolOutputPart,
};

use crate::media_profile::{
    responses_audio_url_bytes, MediaCarrier, MediaProfile, RESPONSES_AUDIO_DECODED_REQUEST_MAX,
};
use crate::spec::WireFamilyId;

mod index;
pub(crate) use index::prepare_refusal;
pub use index::{media_profile, render_without_index, MediaIndex};

/// An occurrence in the assembled prompt. Replacement messages can repeat a captured reference;
/// each repetition counts against the budget even though the object is read from one digest.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Occurrence {
    pub capture: MediaId,
    pub repetition: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MediaCost {
    pub bytes: u64,
    pub tokens: u64,
}

/// Deltas derived from durable captures and the selected compaction view. These are replay
/// inputs, not new log records. Replay them in order, with a Boundary after selecting each
/// durable step's view. Reapplying an unchanged Boundary on retry is idempotent.
#[derive(Debug, Clone, Copy)]
pub enum AgingEvent {
    Show {
        id: Occurrence,
        cost: MediaCost,
        protected: bool,
    },
    Hide {
        id: Occurrence,
    },
    Release {
        id: Occurrence,
    },
    Boundary,
}

/// [`MediaAging`]'s state as data, for saving it with a session and restoring it later
/// ([`MediaAging::state`], [`MediaAging::from_state`]). Each list is in occurrence order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AgingState {
    /// Every occurrence shown, with its cost and whether it is protected.
    pub shown: Vec<(Occurrence, MediaCost, bool)>,
    /// Shown occurrences that count against the limits: unprotected and not aged out. Aging
    /// takes them oldest first.
    pub unprotected: Vec<Occurrence>,
    /// Occurrences aged out, which stay aged.
    pub aged: Vec<Occurrence>,
    /// The costs of the unprotected occurrences, summed.
    pub bytes: u64,
    pub tokens: u64,
}

/// Running totals and an oldest-first queue. Rebuilding from reference deltas is O(media);
/// advancing an unchanged view touches only newly shown or newly unprotected media. Bytes
/// and message text are never retained here. An aged occurrence never becomes young again
/// merely because a compaction view temporarily hides it.
#[derive(Debug, Default, Clone)]
pub struct MediaAging {
    shown: BTreeMap<Occurrence, (MediaCost, bool)>,
    unprotected: BTreeSet<Occurrence>,
    aged: BTreeSet<Occurrence>,
    bytes: u64,
    tokens: u64,
}

impl MediaAging {
    /// The heap the aging state holds, by part, estimated as the engine's own state is (see
    /// `broca_core::media_request::held`): the occurrences shown with their costs, the
    /// unprotected and aged ones.
    pub fn held_parts(&self) -> Vec<(&'static str, usize)> {
        use broca_core::media_request::held::btree_bytes;
        use std::mem::size_of;
        let set = |len: usize| btree_bytes(len, size_of::<Occurrence>());
        vec![
            (
                "aging: shown",
                btree_bytes(
                    self.shown.len(),
                    size_of::<Occurrence>() + size_of::<(MediaCost, bool)>(),
                ),
            ),
            ("aging: unprotected", set(self.unprotected.len())),
            ("aging: aged", set(self.aged.len())),
        ]
    }

    /// Reconcile a newly selected post-compaction view. At a step with no view change,
    /// `SessionMedia::take_changes` supplies only new captures and protection releases;
    /// feed those to `fold_changes` instead. Return deltas for an independent replay fold.
    pub fn select_view(
        &mut self,
        profile: &MediaProfile,
        bindings: &[MediaBinding],
    ) -> Vec<AgingEvent> {
        let mut events = self.reconcile_view(profile, bindings);
        self.apply(profile, AgingEvent::Boundary);
        events.push(AgingEvent::Boundary);
        events
    }

    fn reconcile_view(
        &mut self,
        profile: &MediaProfile,
        bindings: &[MediaBinding],
    ) -> Vec<AgingEvent> {
        let entries = aging_inputs(profile, bindings);
        let selected: BTreeSet<_> = entries
            .iter()
            .filter_map(|entry| match entry {
                AgingEvent::Show { id, .. } => Some(*id),
                _ => None,
            })
            .collect();
        let mut events: Vec<_> = self
            .shown
            .keys()
            .filter(|id| !selected.contains(id))
            .map(|id| AgingEvent::Hide { id: *id })
            .collect();
        for entry in entries {
            if let AgingEvent::Show {
                id,
                cost,
                protected,
            } = entry
            {
                match self.shown.get(&id) {
                    Some((previous, was_protected))
                        if previous == &cost && *was_protected == protected => {}
                    Some((previous, true)) if previous == &cost && !protected => {
                        events.push(AgingEvent::Release { id })
                    }
                    _ => events.push(entry),
                }
            }
        }
        for event in &events {
            self.apply(profile, *event);
        }
        events
    }

    /// Fold the core's reference-only log projection. No transcript walk or byte read is
    /// needed on an unchanged view. Apply Boundary after the step's selected view is final.
    pub fn fold_changes(
        &mut self,
        profile: &MediaProfile,
        changes: impl IntoIterator<Item = MediaChange>,
    ) {
        for change in changes {
            match change {
                MediaChange::Show(binding) => {
                    for event in aging_inputs(profile, &[binding]) {
                        self.apply(profile, event);
                    }
                }
                MediaChange::Release(capture) => {
                    // A replacement can repeat a capture; all occurrences share its protection
                    // boundary but each keeps its own cost in the running totals.
                    let ids: Vec<Occurrence> = self.occurrences(capture).collect();
                    for id in ids {
                        self.apply(profile, AgingEvent::Release { id });
                    }
                }
                MediaChange::View(bindings) => {
                    self.reconcile_view(profile, &bindings);
                }
            }
        }
    }

    /// [`Self::fold_wal_record`] for a content-free event instead of an old record: the
    /// session applies the event, new media limits restart aging under the new costs, the
    /// session's changes are folded, and the end of an attempt or a step is an aging boundary.
    /// Feeding a record's events here one by one leaves the state that record leaves there.
    /// After a transcript cut, the media it removed leave the aging state.
    pub fn fold_media_event(
        &mut self,
        active: &mut MediaProfile,
        session: &mut SessionMedia,
        event: &MediaEvent,
    ) -> Result<(), String> {
        session.apply(event)?;
        let limits = match event {
            MediaEvent::RunStart {
                limits: Some(limits),
                ..
            }
            | MediaEvent::LimitsChanged { limits } => Some(limits),
            _ => None,
        };
        let next: Option<MediaProfile> = limits
            .map(|limits| {
                serde_json::from_value(limits.0.clone())
                    .map_err(|error| format!("invalid frozen media profile: {error}"))
            })
            .transpose()?;
        if let Some(next) = next.filter(|next| next != active) {
            *active = next;
            *self = Self::default();
            self.reconcile_view(active, &session.selected_bindings());
            session.take_changes();
        } else {
            self.fold_changes(active, session.take_changes());
        }
        if matches!(event, MediaEvent::AttemptEnd | MediaEvent::StepEnd) {
            self.apply(active, AgingEvent::Boundary);
        }
        if matches!(event, MediaEvent::Truncated { .. }) {
            self.forget(|capture| !session.holds(capture));
        }
        Ok(())
    }

    /// Forget every occurrence of the captures `gone` names, as when a transcript cut removed
    /// them: their costs leave the totals and the oldest-first queue, and they are no longer
    /// counted as aged.
    fn forget(&mut self, gone: impl Fn(MediaId) -> bool) {
        let occurrences: Vec<_> = self
            .shown
            .keys()
            .filter(|id| gone(id.capture))
            .copied()
            .collect();
        for id in occurrences {
            self.remove(id);
        }
        self.aged.retain(|id| !gone(id.capture));
    }

    pub fn apply(&mut self, profile: &MediaProfile, event: AgingEvent) {
        match event {
            AgingEvent::Show {
                id,
                cost,
                protected,
            } => {
                self.remove(id);
                self.shown.insert(id, (cost, protected));
                if !protected && !self.aged.contains(&id) {
                    self.add(id, cost);
                }
            }
            AgingEvent::Hide { id } => self.remove(id),
            AgingEvent::Release { id } => {
                if let Some((cost, protected)) = self.shown.get_mut(&id) {
                    if *protected {
                        *protected = false;
                        let cost = *cost;
                        if !self.aged.contains(&id) {
                            self.add(id, cost);
                        }
                    }
                }
            }
            AgingEvent::Boundary => {
                let thresholds = profile.aging;
                if self.bytes > thresholds.byte_trigger || self.tokens > thresholds.token_trigger {
                    while self.bytes > thresholds.byte_target
                        || self.tokens > thresholds.token_target
                    {
                        let Some(id) = self.unprotected.pop_first() else {
                            break;
                        };
                        let cost = self.shown[&id].0;
                        self.bytes -= cost.bytes;
                        self.tokens -= cost.tokens;
                        self.aged.insert(id);
                    }
                }
            }
        }
    }

    fn add(&mut self, id: Occurrence, cost: MediaCost) {
        self.unprotected.insert(id);
        self.bytes = self.bytes.saturating_add(cost.bytes);
        self.tokens = self.tokens.saturating_add(cost.tokens);
    }

    fn remove(&mut self, id: Occurrence) {
        if self.unprotected.remove(&id) {
            let cost = self.shown[&id].0;
            self.bytes -= cost.bytes;
            self.tokens -= cost.tokens;
        }
        self.shown.remove(&id);
    }

    /// The shown occurrences of `capture`, in repetition order. Occurrences order by capture
    /// first, so they are one range of the shown ones.
    fn occurrences(&self, capture: MediaId) -> impl Iterator<Item = Occurrence> + '_ {
        let first = Occurrence {
            capture,
            repetition: 0,
        };
        let last = Occurrence {
            capture,
            repetition: u32::MAX,
        };
        self.shown.range(first..=last).map(|(id, _)| *id)
    }

    pub fn totals(&self) -> MediaCost {
        MediaCost {
            bytes: self.bytes,
            tokens: self.tokens,
        }
    }

    pub fn is_aged(&self, id: Occurrence) -> bool {
        self.aged.contains(&id)
    }

    /// The aging state as data, to save with the session (see [`AgingState`]).
    pub fn state(&self) -> AgingState {
        AgingState {
            shown: self
                .shown
                .iter()
                .map(|(id, (cost, protected))| (*id, *cost, *protected))
                .collect(),
            unprotected: self.unprotected.iter().copied().collect(),
            aged: self.aged.iter().copied().collect(),
            bytes: self.bytes,
            tokens: self.tokens,
        }
    }

    /// The aging state saved as `state`. Refused when its parts don't agree: an unprotected
    /// occurrence that isn't shown, is protected or has aged out, or totals that aren't the
    /// costs of the unprotected occurrences. Aging such a state would remove costs it never
    /// counted.
    pub fn from_state(state: AgingState) -> Result<Self, String> {
        let mut aging = Self::default();
        for (id, cost, protected) in state.shown {
            if aging.shown.insert(id, (cost, protected)).is_some() {
                return Err(format!("the occurrence {id:?} is shown twice"));
            }
        }
        aging.aged = state.aged.into_iter().collect();
        let (mut bytes, mut tokens) = (0u64, 0u64);
        for id in state.unprotected {
            let Some((cost, false)) = aging.shown.get(&id) else {
                return Err(format!(
                    "the unprotected occurrence {id:?} isn't shown unprotected"
                ));
            };
            if aging.aged.contains(&id) {
                return Err(format!("the unprotected occurrence {id:?} has aged out"));
            }
            bytes = bytes.saturating_add(cost.bytes);
            tokens = tokens.saturating_add(cost.tokens);
            aging.unprotected.insert(id);
        }
        if (bytes, tokens) != (state.bytes, state.tokens) {
            return Err(format!(
                "the totals {} bytes and {} tokens aren't the unprotected occurrences' {bytes} \
                 and {tokens}",
                state.bytes, state.tokens
            ));
        }
        aging.bytes = bytes;
        aging.tokens = tokens;
        Ok(aging)
    }
}

/// Only shown media have bytes. Debug output deliberately does not print payloads.
#[derive(Clone, PartialEq, Eq)]
pub struct PreparedMedia {
    pub id: Occurrence,
    pub location: MediaLocation,
    pub reference: MediaRef,
    pub carrier: MediaCarrier,
    pub protected: bool,
    pub tool: bool,
    pub base64: String,
}

impl std::fmt::Debug for PreparedMedia {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedMedia")
            .field("id", &self.id)
            .field("location", &self.location)
            .field("encoded_bytes", &self.encoded_bytes())
            .finish_non_exhaustive()
    }
}

impl PreparedMedia {
    pub fn encoded_bytes(&self) -> u64 {
        self.base64.len() as u64
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedBundle {
    /// References stay at their locations; markers replace media that are not shown. Stored
    /// messages and tag identities are unchanged. Render tags only after this preparation.
    pub prompt: Vec<Message>,
    pub media: Vec<PreparedMedia>,
}

impl PreparedBundle {
    pub fn encoded_media_bytes(&self) -> u64 {
        self.media.iter().map(PreparedMedia::encoded_bytes).sum()
    }

    fn responses_audio<'a>(
        &'a self,
        profile: &'a MediaProfile,
    ) -> impl Iterator<Item = &'a PreparedMedia> {
        self.media
            .iter()
            .filter(|media| profile.is_responses_audio(&media.reference, media.tool))
    }

    fn responses_audio_bytes(&self, profile: &MediaProfile) -> u64 {
        self.responses_audio(profile)
            .map(|media| responses_audio_url_bytes(&media.reference.mime, media.encoded_bytes()))
            .sum()
    }

    fn check_responses_audio_limit(&self, profile: &MediaProfile) -> Result<(), PrepareError> {
        let decoded = self.responses_audio(profile).fold(0u64, |total, media| {
            total.saturating_add(media.reference.byte_size)
        });
        if decoded > RESPONSES_AUDIO_DECODED_REQUEST_MAX {
            return Err(PrepareError::AudioRequestTooLarge);
        }
        Ok(())
    }

    fn mark(&mut self, index: usize, reason: MediaMarkerReason) {
        let item = self.media.remove(index);
        mark(&mut self.prompt, item.location, &item.reference, reason);
    }
}

#[derive(Debug)]
pub enum PrepareError {
    Object(broca_core::media_store::MediaReadError),
    RequestTooLarge,
    AudioRequestTooLarge,
    ProtectedMedia(MediaMarkerReason),
    Over(Vec<MediaOver>),
    RetryBlocked,
}

impl PrepareError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Object(error) => error.code().unwrap_or("media_object_corrupt"),
            Self::RequestTooLarge | Self::AudioRequestTooLarge => "request_too_large",
            Self::ProtectedMedia(MediaMarkerReason::TooLarge) => "media_too_large",
            Self::ProtectedMedia(_) => "media_unsupported",
            Self::Over(_) => "request_too_large",
            Self::RetryBlocked => "media_limit_exceeded",
        }
    }
}

impl std::fmt::Display for PrepareError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Object(error) => error.fmt(f),
            Self::RequestTooLarge => f.write_str("request_too_large: protected media or non-media request content still exceeds the frozen profile's limits"),
            Self::AudioRequestTooLarge => f.write_str("request_too_large: audio exceeds the 64 MiB decoded request limit"),
            Self::ProtectedMedia(reason) => write!(f, "cannot send unanswered user media: {}", reason.as_str()),
            Self::Over(_) => f.write_str("request breaks a stated media limit"),
            Self::RetryBlocked => f.write_str("cannot render a fitting retry of the refused request"),
        }
    }
}

impl std::error::Error for PrepareError {}

/// Hydrate an already-selected view. `aging` must have received the view's metadata deltas and
/// durable Boundary first. Preparation is pure with respect to that state, so attempts and
/// retries cannot themselves advance aging. A resumed caller rebuilds it with `MediaAging::replay`.
///
/// A reference the session never captured is a compaction view's inserted image when
/// `view_media` holds its bytes: it is shown under the same per-item checks and request limits
/// as the session's own media, and is not aged (the view decides how long it stays). Any other
/// uncaptured reference renders as its provenance marker.
pub fn prepare(
    session: &SessionMedia,
    profile: Option<&MediaProfile>,
    prompt: &[Message],
    aging: &MediaAging,
    view_media: &ViewMedia,
) -> Result<PreparedBundle, PrepareError> {
    prepare_with_fit(
        session,
        profile,
        prompt,
        aging,
        view_media,
        &Fit::Legacy,
        None,
    )
}

fn prepare_with_fit(
    session: &SessionMedia,
    profile: Option<&MediaProfile>,
    prompt: &[Message],
    aging: &MediaAging,
    view_media: &ViewMedia,
    fit: &Fit,
    source: Option<&dyn broca_core::media_store::MediaBytes>,
) -> Result<PreparedBundle, PrepareError> {
    let bindings = session.bindings_with_source(prompt, source);
    let mut by_location: HashMap<_, _> = bindings
        .iter()
        .map(|binding| {
            (
                (
                    binding.location.message,
                    binding.location.block,
                    binding.location.part,
                ),
                binding,
            )
        })
        .collect();
    let mut bundle = PreparedBundle {
        prompt: prompt.to_vec(),
        media: Vec::new(),
    };
    let mut repeats = BTreeMap::<MediaId, u32>::new();
    for (location, reference, tool) in references(prompt) {
        let binding = by_location.remove(&(location.message, location.block, location.part));
        if binding.is_none() {
            if let Some(bytes) = view_media.get(&reference.sha256) {
                match profile.map_or(Err(MediaMarkerReason::Modality), |profile| {
                    eligibility_for(fit.managed(), profile, reference, tool).map(|()| profile)
                }) {
                    Ok(profile) => bundle.media.push(PreparedMedia {
                        // Legacy fitting sorts this reference before captures. Negotiated
                        // fitting uses the item's position in the rendered prompt instead.
                        id: Occurrence {
                            capture: MediaId {
                                record: 0,
                                message: location.message,
                                block: location.block,
                                part: location.part,
                            },
                            repetition: 0,
                        },
                        location,
                        reference: reference.clone(),
                        carrier: if tool {
                            profile.kind(reference.kind).tool_result
                        } else {
                            profile.kind(reference.kind).user_message
                        },
                        protected: false,
                        tool,
                        base64: STANDARD.encode(bytes),
                    }),
                    Err(reason) => mark(&mut bundle.prompt, location, reference, reason),
                }
                continue;
            }
        }
        let id = binding.map(|binding| {
            let repetition = repeats.entry(binding.id).or_default();
            let id = Occurrence {
                capture: binding.id,
                repetition: *repetition,
            };
            *repetition += 1;
            id
        });
        let reason = if binding.is_none() {
            Some(MediaMarkerReason::Provenance)
        } else if let Some(profile) = profile {
            eligibility_for(fit.managed(), profile, reference, tool)
                .err()
                .or_else(|| {
                    (!fit.managed()
                        && binding.is_some_and(|binding| !binding.protected)
                        && aging.is_aged(id.unwrap()))
                    .then_some(MediaMarkerReason::Aged)
                })
        } else {
            Some(MediaMarkerReason::Modality)
        };
        if let Some(reason) = reason {
            if fit.managed() && binding.is_some_and(|binding| binding.protected) {
                return Err(PrepareError::ProtectedMedia(reason));
            }
            mark(&mut bundle.prompt, location, reference, reason);
            continue;
        }
        let profile = profile.expect("eligible profile");
        let bytes = session
            .read_with_source(reference, source)
            .map_err(PrepareError::Object)?;
        let binding = binding.expect("eligible capture");
        bundle.media.push(PreparedMedia {
            id: id.expect("eligible occurrence"),
            location,
            reference: reference.clone(),
            carrier: if tool {
                profile.kind(reference.kind).tool_result
            } else {
                profile.kind(reference.kind).user_message
            },
            protected: binding.protected,
            tool,
            base64: STANDARD.encode(bytes),
        });
    }
    if matches!(fit, Fit::Legacy) {
        if let Some(profile) = profile {
            fit_request(profile, &mut bundle, |bundle| {
                bundle.encoded_media_bytes()
                    + bundle
                        .responses_audio(profile)
                        .map(|media| responses_audio_url_bytes(&media.reference.mime, 0))
                        .sum::<u64>()
            })?;
        }
    }
    Ok(bundle)
}

fn eligibility_for(
    managed: bool,
    profile: &MediaProfile,
    media: &MediaRef,
    tool: bool,
) -> Result<(), MediaMarkerReason> {
    eligibility(profile, media, tool)?;
    if managed
        && media.kind == MediaKind::Image
        && profile.dimension_limits.iter().any(|side| {
            side.above_count == 0
                && media.width.unwrap_or(0).max(media.height.unwrap_or(0)) > side.max_side_px
        })
    {
        return Err(MediaMarkerReason::TooLarge);
    }
    Ok(())
}

/// A pre-render check when another cause already warrants a ride. The real send measures the
/// media that survived provenance and per-item checks, and adds the exact body size there.
pub fn shape_over(config: &serde_json::Value, prompt: &[Message]) -> Vec<MediaOver> {
    let Some(profile) = config
        .get("media")
        .and_then(|media| serde_json::from_value::<MediaProfile>(media.clone()).ok())
    else {
        return Vec::new();
    };
    let eligible = references(prompt)
        .into_iter()
        .filter_map(|(_, media, tool)| {
            eligibility_for(true, &profile, media, tool)
                .is_ok()
                .then_some(media)
        });
    Usage::of(eligible, None).exceeded(&profile.stated_limits())
}

fn eligibility(
    profile: &MediaProfile,
    media: &MediaRef,
    tool: bool,
) -> Result<(), MediaMarkerReason> {
    if !profile.accepts_modality(media.kind) {
        return Err(MediaMarkerReason::Modality);
    }
    let kind = profile.kind(media.kind);
    let carrier = if tool {
        kind.tool_result
    } else {
        kind.user_message
    };
    if carrier == MediaCarrier::Marker {
        return Err(MediaMarkerReason::Carrier);
    }
    if !crate::person_media::accepts_mime(profile, media) {
        return Err(MediaMarkerReason::Mime);
    }
    if !profile.admits_item_bytes(media) {
        return Err(MediaMarkerReason::TooLarge);
    }
    Ok(())
}

/// Turn the assembled view into replayable metadata. No bytes are read for accounting: the
/// store verifies byte_size before hydration and padded base64 has exactly this length.
/// Diff these entries against the previous selected view to emit Show/Hide/Release events.
/// Boundary is idempotent when retrying the same durable step and selected view.
pub fn aging_inputs(profile: &MediaProfile, bindings: &[MediaBinding]) -> Vec<AgingEvent> {
    let mut repeats = BTreeMap::<MediaId, u32>::new();
    bindings
        .iter()
        .filter_map(|binding| {
            eligibility(profile, &binding.reference, binding.tool).ok()?;
            let repetition = repeats.entry(binding.id).or_default();
            let id = Occurrence {
                capture: binding.id,
                repetition: *repetition,
            };
            *repetition += 1;
            Some(AgingEvent::Show {
                id,
                cost: MediaCost {
                    // Audio has its own byte budget; it must not age out earlier images just
                    // because the document proxy is smaller than the audio limit.
                    bytes: if profile.is_responses_audio(&binding.reference, binding.tool) {
                        0
                    } else {
                        crate::media_profile::base64_encoded_len(binding.reference.byte_size)
                    },
                    tokens: profile.media_tokens(&binding.reference),
                },
                protected: binding.protected,
            })
        })
        .collect()
}

/// Which send-time limit a request broke first. The fit loop checks the byte cap before the
/// count and pixel-side rules, and the count rules before the pixel-side one, so the first
/// stored rule is the one the request broke before anything was marked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FitRule {
    Bytes,
    Count,
    PixelSide,
}

impl FitRule {
    const fn name(self) -> &'static str {
        match self {
            Self::Bytes => "bytes",
            Self::Count => "count",
            Self::PixelSide => "pixel_side",
        }
    }
}

/// What one fit that marked at least one item reports: the rule broken first with the
/// count-side number behind it, how many items were marked, and the media and byte counts
/// around the fit. The byte counts reuse the loop's own measurements, so logging adds no
/// extra render.
struct FitReport {
    rule: FitRule,
    count_limit: Option<u32>,
    marked: u32,
    media_before: u64,
    media_after: u64,
    bytes_before: u64,
    bytes_after: u64,
}

/// Re-render after each removal: marker and envelope overhead is not a constant, and limits
/// may stop applying as soon as the image count crosses a dimension threshold. A renderer's
/// closure must return the actual serialized byte count, not a raw-byte or token estimate.
///
/// Emits one INFO line when the fit marks at least one item (see [`emit_fit_log`]). The
/// marked bytes are identical with or without the line.
pub fn fit_request(
    profile: &MediaProfile,
    bundle: &mut PreparedBundle,
    encoded_request_bytes: impl Fn(&PreparedBundle) -> u64,
) -> Result<(), PrepareError> {
    fit_request_with_context(profile, bundle, encoded_request_bytes, None)
}

/// [`fit_request`] with the wire family the request renders for, when the caller knows it.
/// The line names the family; the marked bytes are identical with or without it.
pub(crate) fn fit_request_with_context(
    profile: &MediaProfile,
    bundle: &mut PreparedBundle,
    encoded_request_bytes: impl Fn(&PreparedBundle) -> u64,
    family: Option<WireFamilyId>,
) -> Result<(), PrepareError> {
    bundle.check_responses_audio_limit(profile)?;
    let media_before = bundle.media.len() as u64;
    let mut bytes = encoded_request_bytes(bundle);
    let bytes_before = bytes;
    let mut first: Option<(FitRule, Option<u32>)> = None;
    let mut marked = 0u32;
    loop {
        let broken = if bytes.saturating_sub(bundle.responses_audio_bytes(profile))
            > profile.request_cap_bytes
        {
            Some((FitRule::Bytes, profile.image.max_count))
        } else {
            broken_count_rule(profile, bundle)
        };
        let Some((rule, count_limit)) = broken else {
            break;
        };
        first.get_or_insert((rule, count_limit));
        let oldest = bundle
            .media
            .iter()
            .enumerate()
            .filter(|(_, media)| !media.protected)
            .min_by_key(|(_, media)| (!media.tool, media.id))
            .map(|(index, _)| index);
        let Some(index) = oldest else {
            if marked > 0 {
                let (rule, count_limit) =
                    first.expect("a fit that marked items broke a rule first");
                emit_fit_log(
                    profile,
                    family,
                    FitReport {
                        rule,
                        count_limit,
                        marked,
                        media_before,
                        media_after: bundle.media.len() as u64,
                        bytes_before,
                        bytes_after: bytes,
                    },
                );
            }
            return Err(PrepareError::RequestTooLarge);
        };
        bundle.mark(index, MediaMarkerReason::RequestCap);
        marked += 1;
        bytes = encoded_request_bytes(bundle);
    }
    if marked > 0 {
        let (rule, count_limit) = first.expect("a fit that marked items broke a rule first");
        emit_fit_log(
            profile,
            family,
            FitReport {
                rule,
                count_limit,
                marked,
                media_before,
                media_after: bundle.media.len() as u64,
                bytes_before,
                bytes_after: bytes,
            },
        );
    }
    Ok(())
}

/// One INFO line for a fit that marked at least one item: which rule the request broke
/// first, how many items the fit marked, the media and encoded-byte counts around the fit,
/// the request cap, the count-side limit behind the broken rule, and the wire family when
/// the caller knew it. Never logs content, digests of content, file names or session text:
/// only counts, byte sizes and the limits that bound them.
fn emit_fit_log(profile: &MediaProfile, family: Option<WireFamilyId>, report: FitReport) {
    let FitReport {
        rule,
        count_limit,
        marked,
        media_before,
        media_after,
        bytes_before,
        bytes_after,
    } = report;
    let rule = rule.name();
    let cap = profile.request_cap_bytes;
    match (count_limit, family) {
        (Some(count_limit), Some(family)) => tracing::info!(
            target: "provider.media.fit",
            rule,
            marked,
            media_before,
            media_after,
            bytes_before,
            bytes_after,
            cap,
            count_limit,
            family = family.wire_name(),
            "send-time media fit marked request media over its limits",
        ),
        (Some(count_limit), None) => tracing::info!(
            target: "provider.media.fit",
            rule,
            marked,
            media_before,
            media_after,
            bytes_before,
            bytes_after,
            cap,
            count_limit,
            "send-time media fit marked request media over its limits",
        ),
        (None, Some(family)) => tracing::info!(
            target: "provider.media.fit",
            rule,
            marked,
            media_before,
            media_after,
            bytes_before,
            bytes_after,
            cap,
            family = family.wire_name(),
            "send-time media fit marked request media over its limits",
        ),
        (None, None) => tracing::info!(
            target: "provider.media.fit",
            rule,
            marked,
            media_before,
            media_after,
            bytes_before,
            bytes_after,
            cap,
            "send-time media fit marked request media over its limits",
        ),
    }
}

/// Render an explicit prepared bundle and enforce limits on the complete bytes the family
/// would send, including envelopes, tags and signatures. The tag projection must be pure and
/// preserve ordered media references: it is reapplied whenever request fitting replaces another
/// media occurrence with a generated not-shown notice. `opts.prompt` supplies the original selected
/// media layout; generated notices must not choose tag placement.
/// With no bundle, use the original renderer verbatim (including legacy carrier markers).
pub fn render_prepared(
    family: &dyn crate::wire::WireFamily,
    frozen: &crate::wire::FrozenRenderConfig,
    opts: &broca_protocol::CallOptions,
    bundle: Option<&mut PreparedBundle>,
    render_tags: &dyn Fn(&[Message]) -> Vec<Message>,
) -> Result<Vec<u8>, PrepareError> {
    render_prepared_with_provenance(family, frozen, opts, bundle, render_tags, None)
}

pub fn render_prepared_with_provenance(
    family: &dyn crate::wire::WireFamily,
    frozen: &crate::wire::FrozenRenderConfig,
    opts: &broca_protocol::CallOptions,
    bundle: Option<&mut PreparedBundle>,
    render_tags: &dyn Fn(&[Message]) -> Vec<Message>,
    provenance: Option<&mut broca_protocol::render_provenance::RenderProvenance>,
) -> Result<Vec<u8>, PrepareError> {
    let Some(bundle) = bundle else {
        let body = family.render_with_provenance(frozen, opts, provenance);
        return check_body_without_media(frozen, &opts.media_fit, body);
    };
    let render =
        |candidate: &PreparedBundle,
         provenance: Option<&mut broca_protocol::render_provenance::RenderProvenance>| {
            let prompt = tagged_prepared_prompt(&opts.prompt, &candidate.prompt, render_tags);
            let options = opts.with_prompt(prompt);
            let payloads: Vec<_> = candidate
                .media
                .iter()
                .map(|media| crate::media_render::InlineMedia {
                    reference: &media.reference,
                    base64: &media.base64,
                    tool: media.tool,
                })
                .collect();
            family.render_with_media_and_provenance(frozen, &options, &payloads, provenance)
        };
    if let Some(profile) = &frozen.media {
        if matches!(opts.media_fit, Fit::Legacy) {
            fit_request_with_context(
                profile,
                bundle,
                |candidate| render(candidate, None).len() as u64,
                Some(frozen.family_id),
            )?;
        } else {
            fit_to_statement(profile, &opts.media_fit, bundle, |candidate| {
                render(candidate, None)
            })?;
        }
        Ok(render(bundle, provenance))
    } else {
        check_body_without_media(frozen, &opts.media_fit, render(bundle, provenance))
    }
}

/// Some providers take large images only up to a number of items in a request. The images over such
/// a side length, when leaving out just those is enough; empty otherwise.
///
/// The first of the two steps in "The order of RD7's last resort", section A9 of the contract in the
/// `cortexkit-role-compaction` crate; [`oldest_in_steps`] is the second.
///
/// One large screenshot then doesn't push out old images, and the choice stays the same from step
/// to step, so the provider keeps its cached prompt. When the large ones are more than a quarter of
/// the number, as in a chat full of screenshots, the oldest go after all ([`oldest_in_steps`]):
/// the model would see too few images.
fn few_over_the_long_edge(limits: &MediaLimits, bundle: &PreparedBundle) -> Vec<usize> {
    let usage = Usage::of(bundle.media.iter().map(|item| &item.reference), None);
    let items = usage.images + usage.documents;
    let mut chosen = BTreeSet::new();
    let broken = limits.long_edge_above.iter().flatten();
    for rule in broken.filter(|rule| items > rule.above) {
        let large = (bundle.media.iter().enumerate())
            .filter(|(_, item)| Usage::of([&item.reference], None).long_edge > rule.px)
            .map(|(index, _)| index);
        let large: Vec<usize> = large.collect();
        let protected = large.iter().any(|&index| bundle.media[index].protected);
        if protected || large.len() as u64 > rule.above / 4 {
            return Vec::new();
        }
        chosen.extend(large);
    }
    chosen.into_iter().collect()
}

/// The oldest items that may go, as many as the request is over its limits, rounded up to a multiple
/// of a quarter of each limit.
///
/// Every request chooses anew from the whole chat. Without the steps, each image that is added would
/// push out one more, and the provider would lose its cached prompt from there on each time.
fn oldest_in_steps(
    over: &[MediaOver],
    limits: &MediaLimits,
    usage: &Usage,
    bundle: &PreparedBundle,
) -> Vec<usize> {
    let in_steps = |over: u64, limit: u64| over.next_multiple_of((limit / 4).max(1));
    let kinds = limits
        .count
        .as_ref()
        .and_then(|count| count.kinds.as_deref());
    let sided = |usage: &Usage| usage.images + usage.documents;
    // What still has to go for each kind of limit.
    let (mut counted, mut items, mut bytes) = (0, 0, 0);
    for broken in over {
        let excess = broken.actual.zip(broken.value);
        match (broken.limit, excess) {
            (MediaLimit::Count, Some((actual, max))) => counted = in_steps(actual - max, max),
            (MediaLimit::RequestBytes, Some((actual, cap))) => {
                bytes = in_steps(actual - cap, cap);
            }
            (MediaLimit::LongEdgeAbove, _) => {
                let rules = limits.long_edge_above.iter().flatten();
                items = rules
                    .filter(|rule| sided(usage) > rule.above && usage.long_edge > rule.px)
                    .map(|rule| in_steps(sided(usage) - rule.above, rule.above))
                    .max()
                    .unwrap_or(0);
            }
            _ => {}
        }
    }
    let mut chosen = Vec::new();
    for (index, item) in bundle.media.iter().enumerate() {
        if counted == 0 && items == 0 && bytes == 0 {
            break;
        }
        if item.protected {
            continue;
        }
        let one = Usage::of([&item.reference], None);
        counted = counted.saturating_sub(one.count(kinds));
        items = items.saturating_sub(sided(&one));
        bytes = bytes.saturating_sub(item.encoded_bytes());
        chosen.push(index);
    }
    chosen
}

fn fit_to_statement(
    profile: &MediaProfile,
    fit: &Fit,
    bundle: &mut PreparedBundle,
    render: impl Fn(&PreparedBundle) -> Vec<u8>,
) -> Result<(), PrepareError> {
    bundle.check_responses_audio_limit(profile)?;
    let stated = profile.stated_limits();
    let mut marked = 0u32;
    loop {
        let body = render(bundle);
        let usage = Usage::of(
            bundle.media.iter().map(|item| &item.reference),
            Some(body.len() as u64),
        );
        let mut limits = stated.clone();
        // Keep a catalog ceiling on the full body. Only the local fallback budget, which
        // predates audio, needs a separate allowance for the inline data URLs.
        if profile
            .compaction_limits
            .as_ref()
            .and_then(|limits| limits.request_bytes)
            .is_none()
        {
            limits.request_bytes = limits
                .request_bytes
                .map(|cap| cap.saturating_add(bundle.responses_audio_bytes(profile)));
        }
        let over = usage.exceeded(&limits);
        if matches!(fit, Fit::Check) && !over.is_empty() {
            return Err(PrepareError::Over(over));
        }
        let retry = match fit {
            Fit::Retry { refusal, .. } => Some(refusal.as_ref()),
            _ => None,
        };
        let retry_bound = retry.is_some_and(|refusal| {
            refusal.limits.iter().any(|over| {
                let actual = match (over.limit, refusal.counted_kinds.as_deref()) {
                    (MediaLimit::Count, Some(kinds)) => Some(usage.count(Some(kinds))),
                    (limit, _) => usage.actual(limit, &limits),
                };
                retry_cap(over)
                    .zip(actual)
                    .is_some_and(|(value, actual)| actual > value)
            })
        });
        let body_blocked = retry_body_blocked(fit, &body);
        let local_cap = [MediaKind::Document, MediaKind::Audio, MediaKind::Video]
            .into_iter()
            .any(|kind| {
                profile.kind(kind).max_count.is_some_and(|max| {
                    bundle
                        .media
                        .iter()
                        .filter(|item| item.reference.kind == kind)
                        .count()
                        > max as usize
                })
            });
        // Negotiated long-edge rules count documents as well as images. The legacy branch
        // uses the original profile thresholds and tool-first order to preserve cached bytes.
        if over.is_empty() && !local_cap && !retry_bound && !body_blocked {
            if let Some(refusal) = retry {
                tracing::info!(target: "provider.media.fit", marked, view_applied = refusal.view_applied, reported_bound = refusal.limits.iter().any(|over| over.value.is_some() || over.actual.is_some()), "fitted the single resend after a media refusal");
            } else if marked > 0 {
                tracing::info!(target: "provider.media.fit", marked, "used the last-resort media fit after compaction");
            }
            return Ok(());
        }
        if marked == 0 {
            let only_long_edge =
                matches!(&over[..], [one] if one.limit == MediaLimit::LongEdgeAbove);
            let mut chosen = Vec::new();
            if only_long_edge && !local_cap && !retry_bound && !body_blocked {
                chosen = few_over_the_long_edge(&limits, bundle);
            }
            if chosen.is_empty() {
                chosen = oldest_in_steps(&over, &limits, &usage, bundle);
            }
            // From the last, because marking one takes it out of `media`.
            for index in chosen.into_iter().rev() {
                bundle.mark(index, MediaMarkerReason::RequestCap);
                marked += 1;
            }
            if marked > 0 {
                continue;
            }
        }
        // What the steps don't cover: the limits of a refusal, of other kinds of media, and the
        // bytes of the notes themselves.
        let Some(oldest) = bundle.media.iter().position(|item| !item.protected) else {
            // These are request-wide limits. The per-item checks ran before fitting, and an
            // aggregate excess with nothing left to mark belongs to the provider to judge.
            return if retry.is_some() {
                Err(PrepareError::RetryBlocked)
            } else {
                Ok(())
            };
        };
        bundle.mark(oldest, MediaMarkerReason::RequestCap);
        marked += 1;
    }
}

fn retry_cap(over: &MediaOver) -> Option<u64> {
    over.value
        .or_else(|| over.actual.map(|actual| actual.saturating_sub(1)))
}

fn retry_exceeds_body_cap(refusal: &MediaRefusal, body_len: u64) -> bool {
    if refusal.limits.iter().any(|over| retry_cap(over).is_some()) {
        refusal.limits.iter().any(|over| {
            over.limit == MediaLimit::RequestBytes
                && retry_cap(over).is_some_and(|cap| body_len > cap)
        })
    } else {
        // A different view is not proof of progress. Without a stated bound, only send a
        // smaller body than the one the provider refused, using the physical byte count.
        refusal
            .request_body_len
            .is_none_or(|previous| body_len >= previous)
    }
}

/// A retry needs evidence of a different body and, for an unbounded refusal, fewer bytes.
pub(crate) fn retry_body_blocked(fit: &Fit, body: &[u8]) -> bool {
    use sha2::Digest as _;
    match fit {
        Fit::Retry { refusal } => {
            retry_exceeds_body_cap(refusal, body.len() as u64)
                || refusal
                    .request_sha256
                    .as_ref()
                    .is_none_or(|previous| format!("{:x}", sha2::Sha256::digest(body)) == *previous)
        }
        _ => false,
    }
}

pub(crate) fn check_body_without_media(
    frozen: &crate::wire::FrozenRenderConfig,
    fit: &Fit,
    body: Vec<u8>,
) -> Result<Vec<u8>, PrepareError> {
    if fit.managed() {
        let limits = frozen
            .media
            .as_ref()
            .map_or_else(Default::default, MediaProfile::stated_limits);
        check_empty_body(&limits, fit, &body)?;
    }
    Ok(body)
}

/// A complete body with no native media still counts against a stated request byte cap.
pub(crate) fn check_empty_body(
    limits: &MediaLimits,
    fit: &Fit,
    body: &[u8],
) -> Result<(), PrepareError> {
    if retry_body_blocked(fit, body) {
        return Err(PrepareError::RetryBlocked);
    }
    let Some(cap) = limits.request_bytes else {
        return Ok(());
    };
    if matches!(fit, Fit::Check) && body.len() as u64 > cap {
        return Err(PrepareError::Over(vec![MediaOver::new(
            MediaLimit::RequestBytes,
            Some(cap),
            Some(body.len() as u64),
        )]));
    }
    Ok(())
}

fn tagged_prepared_prompt(
    original: &[Message],
    prepared: &[Message],
    render_tags: &dyn Fn(&[Message]) -> Vec<Message>,
) -> Vec<Message> {
    let originals = references(original);
    let replacements: HashMap<_, _> = originals
        .iter()
        .filter_map(|(location, _, _)| {
            prepared_text(prepared, *location).map(|text| {
                (
                    (location.message, location.block, location.part),
                    text.to_owned(),
                )
            })
        })
        .collect();
    if replacements.is_empty() {
        return render_tags(prepared);
    }
    // A generated notice is not original tool text. Restore only original media slots while
    // choosing tags, then overlay notices after an image-only label can shift the part indices.
    let mut basis = prepared.to_vec();
    for (location, reference, _) in originals {
        if replacements.contains_key(&(location.message, location.block, location.part)) {
            restore_reference(&mut basis, location, reference);
        }
    }
    let before = references(&basis);
    let mut tagged = render_tags(&basis);
    let after = references(&tagged);
    assert_eq!(
        before.len(),
        after.len(),
        "tag projection must retain media references"
    );
    let overlays: Vec<_> = before
        .iter()
        .zip(after.iter())
        .filter_map(
            |((location, reference, tool), (projected, projected_reference, projected_tool))| {
                assert_eq!(
                    (reference, tool),
                    (projected_reference, projected_tool),
                    "tag projection must preserve media order"
                );
                replacements
                    .get(&(location.message, location.block, location.part))
                    .map(|text| (*projected, text.clone()))
            },
        )
        .collect();
    for (location, text) in overlays {
        replace_with_text(&mut tagged, location, text);
    }
    tagged
}

fn prepared_text(prompt: &[Message], location: MediaLocation) -> Option<&str> {
    let block = prompt.get(location.message)?.content.get(location.block)?;
    if let Some(part) = location.part {
        if let ContentBlock::ToolResult(result) = block {
            if let ToolOutput::Parts { parts } = &result.output {
                if let ToolOutputPart::Text { text } = parts.get(part)? {
                    return Some(text);
                }
            }
        }
    } else if let ContentBlock::Text { text } = block {
        return Some(text);
    }
    None
}

fn restore_reference(prompt: &mut [Message], location: MediaLocation, reference: &MediaRef) {
    let block = &mut prompt[location.message].content[location.block];
    if let Some(part) = location.part {
        if let ContentBlock::ToolResult(result) = block {
            if let ToolOutput::Parts { parts } = &mut result.output {
                parts[part] = ToolOutputPart::Media {
                    media: reference.clone(),
                };
            }
        }
    } else {
        *block = ContentBlock::Media(reference.clone());
    }
}

/// The first count-side rule the bundle breaks: a per-kind count, then the pixel-side limit.
/// Returns the rule with the count-side number behind it: the exceeded maximum count, or the
/// dimension limit's item threshold. `None` when the bundle breaks neither.
fn broken_count_rule(
    profile: &MediaProfile,
    bundle: &PreparedBundle,
) -> Option<(FitRule, Option<u32>)> {
    let mut counts = [0u32; 4];
    for media in &bundle.media {
        let index = match media.reference.kind {
            MediaKind::Image => 0,
            MediaKind::Document => 1,
            MediaKind::Audio => 2,
            MediaKind::Video => 3,
        };
        counts[index] += 1;
        if let Some(max) = profile.kind(media.reference.kind).max_count {
            if counts[index] > max {
                return Some((FitRule::Count, Some(max)));
            }
        }
    }
    let binding = profile
        .dimension_limits
        .iter()
        .filter(|limit| {
            let counted = if limit.counts_documents {
                counts[0].saturating_add(counts[1])
            } else {
                counts[0]
            };
            counted > limit.above_count
        })
        .min_by_key(|limit| limit.max_side_px);
    let limit = binding?;
    bundle
        .media
        .iter()
        .any(|media| {
            media.reference.kind == MediaKind::Image
                && (media.reference.width.unwrap_or(0) > limit.max_side_px
                    || media.reference.height.unwrap_or(0) > limit.max_side_px)
        })
        .then_some((FitRule::PixelSide, Some(limit.above_count)))
}

fn references(prompt: &[Message]) -> Vec<(MediaLocation, &MediaRef, bool)> {
    let mut out = Vec::new();
    for (message, value) in prompt.iter().enumerate() {
        for (block, value) in value.content.iter().enumerate() {
            match value {
                ContentBlock::Media(media) => out.push((
                    MediaLocation {
                        message,
                        block,
                        part: None,
                    },
                    media,
                    false,
                )),
                ContentBlock::ToolResult(result) => {
                    if let ToolOutput::Parts { parts } = &result.output {
                        for (part, value) in parts.iter().enumerate() {
                            if let ToolOutputPart::Media { media } = value {
                                out.push((
                                    MediaLocation {
                                        message,
                                        block,
                                        part: Some(part),
                                    },
                                    media,
                                    true,
                                ));
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }
    out
}

fn mark(
    prompt: &mut [Message],
    location: MediaLocation,
    media: &MediaRef,
    reason: MediaMarkerReason,
) {
    replace_with_text(prompt, location, media_not_shown_marker(media, reason));
}

fn replace_with_text(prompt: &mut [Message], location: MediaLocation, text: String) {
    let block = &mut prompt[location.message].content[location.block];
    if let Some(part) = location.part {
        if let ContentBlock::ToolResult(result) = block {
            if let ToolOutput::Parts { parts } = &mut result.output {
                parts[part] = ToolOutputPart::Text { text: text.into() };
            }
        }
    } else {
        *block = ContentBlock::Text { text: text.into() };
    }
}

#[cfg(test)]
mod tests;
