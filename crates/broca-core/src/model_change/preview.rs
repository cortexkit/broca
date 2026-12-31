use super::selection::{SelectionBasis, SelectionContext};
use crate::compaction_v2::conditions::{selection_changes, SendContext};

/// A fact about a possible consequence, as assessed by the caller.
pub enum CostFact<T> {
    /// There is no consequence, or the measurement does not apply (such as an unchanged window).
    Absent,
    /// The fact could affect the assessment but is not known.
    Unknown,
    /// The fact is known; any associated counts may be zero.
    Known(T),
}

#[derive(Debug, PartialEq, Eq)]
pub struct EffortSubstitution {
    pub from: String,
    pub to: String,
}

/// A known refusal has at least one cause. The caller supplies its cause type.
#[derive(Debug, PartialEq, Eq)]
pub struct RefusalCauses<C> {
    pub first: C,
    pub rest: Vec<C>,
}

/// Counts for a relevant attachment check. `None` means unknown, not zero.
#[derive(Debug, PartialEq, Eq)]
pub struct UnreadableAttachments {
    pub pictures: Option<u64>,
    pub documents: Option<u64>,
}

/// Facts about the effective selection at one timing, measured from the caller's snapshot.
pub struct TimingFacts<C> {
    /// Loss of reasoning the next request could otherwise still render.
    pub reasoning_lost: CostFact<()>,
    pub cache_lost: CostFact<()>,
    /// Used for known cache loss or a relevant window comparison; `None` means unknown.
    pub last_sent_input_tokens: Option<u64>,
    /// Absent if there is no relevant window change; unknown if its limit could not be measured.
    pub target_context_limit: CostFact<u64>,
    /// Absent if there are no attachments to check.
    pub unreadable_attachments: CostFact<UnreadableAttachments>,
    pub effort_substitution: CostFact<EffortSubstitution>,
    pub unavailable: CostFact<RefusalCauses<C>>,
}

impl<C> TimingFacts<C> {
    /// Add the selection's cache cost to any loss already known for this timing.
    /// Use the last accepted request, and the level that this step or turn would
    /// actually send. A missing measurement cannot cancel a known loss.
    pub fn compare_selection(&mut self, previous: CostFact<&SendContext>, next: &SendContext) {
        match previous {
            CostFact::Known(last) if selection_changes(last, next).next().is_some() => {
                self.cache_lost = CostFact::Known(());
            }
            CostFact::Unknown if matches!(self.cache_lost, CostFact::Absent) => {
                self.cache_lost = CostFact::Unknown;
            }
            _ => {}
        }
    }
}

pub struct NextStepFacts<C> {
    pub common: TimingFacts<C>,
    /// Loss of reasoning from the running turn's open tool loop.
    pub turn_reasoning_lost: CostFact<()>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum PreviewEffect<C> {
    ReasoningLost,
    TurnReasoningLost,
    CacheLost { tokens_at_most: u64 },
    TooLong { tokens: u64, limit_tokens: u64 },
    AttachmentsUnreadable(UnreadableAttachments),
    EffortReplaced(EffortSubstitution),
    Unavailable(RefusalCauses<C>),
}

#[derive(Debug, PartialEq, Eq)]
pub struct CostAssessment<C> {
    pub effects: Vec<PreviewEffect<C>>,
    /// Some relevant fact was unknown, even if there are also measured effects.
    pub incomplete: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ModelChangePreview<C> {
    pub basis: Option<SelectionBasis>,
    pub ask: bool,
    /// Only assessed while the running turn is eligible for a change.
    pub next_step: Option<CostAssessment<C>>,
    pub next_run: CostAssessment<C>,
}

/// Decide whether to ask based only on the next step's assessment. An unknown relevant cost
/// requires asking, even if the effective selection matches the running one.
pub fn preview_model_change<C>(
    context: &SelectionContext<'_>,
    next_step: NextStepFacts<C>,
    next_run: TimingFacts<C>,
) -> ModelChangePreview<C> {
    let basis = context.basis();
    let next_step = basis
        .as_ref()
        .map(|_| assess(next_step.common, next_step.turn_reasoning_lost));
    let ask = next_step
        .as_ref()
        .is_some_and(|step| step.incomplete || !step.effects.is_empty());
    ModelChangePreview {
        basis,
        ask,
        next_step,
        next_run: assess(next_run, CostFact::Absent),
    }
}

fn assess<C>(facts: TimingFacts<C>, turn_reasoning_lost: CostFact<()>) -> CostAssessment<C> {
    let mut assessment = CostAssessment {
        effects: Vec::new(),
        incomplete: false,
    };
    if assessment.known(facts.reasoning_lost).is_some() {
        assessment.effects.push(PreviewEffect::ReasoningLost);
    }
    if assessment.known(turn_reasoning_lost).is_some() {
        assessment.effects.push(PreviewEffect::TurnReasoningLost);
    }
    if assessment.known(facts.cache_lost).is_some() {
        if let Some(tokens_at_most) = facts.last_sent_input_tokens {
            assessment
                .effects
                .push(PreviewEffect::CacheLost { tokens_at_most });
        } else {
            assessment.incomplete = true;
        }
    }
    if let Some(limit_tokens) = assessment.known(facts.target_context_limit) {
        match facts.last_sent_input_tokens {
            Some(tokens) if tokens > limit_tokens => {
                assessment.effects.push(PreviewEffect::TooLong {
                    tokens,
                    limit_tokens,
                })
            }
            None => assessment.incomplete = true,
            _ => {}
        }
    }
    if let Some(counts) = assessment.known(facts.unreadable_attachments) {
        assessment.incomplete |= counts.pictures.is_none() || counts.documents.is_none();
        if counts.pictures.is_some_and(|count| count > 0)
            || counts.documents.is_some_and(|count| count > 0)
        {
            assessment
                .effects
                .push(PreviewEffect::AttachmentsUnreadable(counts));
        }
    }
    if let Some(substitution) = assessment.known(facts.effort_substitution) {
        assessment
            .effects
            .push(PreviewEffect::EffortReplaced(substitution));
    }
    if let Some(causes) = assessment.known(facts.unavailable) {
        assessment.effects.push(PreviewEffect::Unavailable(causes));
    }
    assessment
}

impl<C> CostAssessment<C> {
    fn known<T>(&mut self, fact: CostFact<T>) -> Option<T> {
        match fact {
            CostFact::Known(value) => Some(value),
            CostFact::Absent => None,
            CostFact::Unknown => {
                self.incomplete = true;
                None
            }
        }
    }
}
