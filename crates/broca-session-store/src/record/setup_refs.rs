//! Which setup parts a record names. A chat needs those parts wherever it goes: a move takes them
//! along, a restored backup is whole only with them (except those that only a queued message
//! names), and a program that can't read one of them must not open the chat. All of these ask here.

use std::borrow::Cow;

use serde::Deserialize as _;

use super::{PartKind, PartRef, QueuedSend, Record, RunStart};
use crate::codec::Digest;
use crate::fold::operations::ManifestRef;

/// The member of a run start's choices that names the plan its hooks come from, when that isn't the
/// run's own. A program that doesn't know it takes the hooks of the plan in force.
pub const HOOKS_MANIFEST: &str = "hooks_manifest";

/// The setup parts that one record names. Each of them was stored before the record was written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SetupParts<'a> {
    /// The session needs them for as long as it has the record.
    Kept(Cow<'a, [PartRef]>),
    /// Only the queued send `submission_id` needs them, and only while it waits: the run it starts
    /// names its own parts, and a send that ended without a run needs none. Without them the send
    /// can't be delivered, and the rest of the session is still whole.
    WhileQueued {
        submission_id: &'a str,
        parts: Vec<PartRef>,
    },
}

impl SetupParts<'_> {
    pub fn refs(&self) -> &[PartRef] {
        match self {
            Self::Kept(parts) => parts,
            Self::WhileQueued { parts, .. } => parts,
        }
    }
}

impl Record {
    /// The setup parts this record names, also those that stand in a member of another component's
    /// JSON. There is no wildcard here, so a new kind of record doesn't compile before somebody
    /// says what it names. A new field that can name a part fails the test below instead.
    pub fn setup_parts(&self) -> SetupParts<'_> {
        fn kept(parts: &[PartRef]) -> SetupParts<'_> {
            SetupParts::Kept(Cow::Borrowed(parts))
        }
        match self {
            Record::RunStart(start) => SetupParts::Kept(start_parts(start)),
            Record::ModelChange(change) => {
                kept(change.settings.as_ref().map_or(&[], |s| s.setup.as_slice()))
            }
            Record::SetupStub(stub) => kept(&stub.parts),
            Record::SessionRefresh(refresh) => kept(&refresh.setup),
            Record::SessionAdopted(adopted) => {
                let opening = adopted.opening.as_ref();
                kept(opening.map_or(&[], |opening| opening.setup.as_slice()))
            }
            Record::QueuedSend(send) => {
                let mut parts = send.setup.clone();
                // A manifest that can't be read names nothing that could be looked for. The send
                // that has it ends as damaged when its turn comes.
                parts.extend(
                    send.manifest()
                        .ok()
                        .flatten()
                        .into_iter()
                        .flat_map(|m| m.parts),
                );
                SetupParts::WhileQueued {
                    submission_id: &send.submission_id,
                    parts,
                }
            }
            Record::Input(_)
            | Record::Assistant(_)
            | Record::ToolReply(_)
            | Record::ResultAppend(_)
            | Record::Compaction(_)
            | Record::Marker(_)
            | Record::EntryFacts(_)
            | Record::TurnFacts(_)
            | Record::PersistentNote(_)
            | Record::RunEnd(_)
            | Record::StepStart(_)
            | Record::StepEnd(_)
            | Record::Attempt(_)
            | Record::BatchStart(_)
            | Record::BatchEnd(_)
            | Record::ToolIntent(_)
            | Record::ToolOutcome(_)
            | Record::StructuredResult(_)
            | Record::Event(_)
            | Record::Pause(_)
            | Record::ToolHeld(_)
            | Record::BudgetFire(_)
            | Record::Steer(_)
            | Record::Delivery(_)
            | Record::CancelRequest(_)
            | Record::Retraction(_)
            | Record::SendEnded(_)
            | Record::DeliveryOrdered(_)
            | Record::View(_)
            | Record::ViewApplied(_)
            | Record::WriterOpened(_)
            | Record::ChangeIntent(_)
            | Record::ChangeAborted(_)
            | Record::TranscriptReverted(_)
            | Record::RecoveryCut(_)
            | Record::Resumed(_)
            | Record::CeilingDecided(_)
            | Record::OutputCapLowered(_)
            | Record::StructuredDowngraded(_)
            | Record::Warmed(_)
            | Record::ConfigRefrozen(_)
            | Record::AuthRefrozen(_)
            | Record::StepRefused(_)
            | Record::Billed(_)
            | Record::RefreshPolicy(_)
            | Record::PrefixFlush(_)
            | Record::RefreshApplied(_)
            | Record::CompactionEnrolled(_)
            | Record::Moved(_)
            | Record::Fork(_)
            | Record::Retention(_)
            | Record::PlanNotes(_)
            | Record::HarnessFrozen(_)
            | Record::HarnessThawed(_)
            | Record::HarnessHeldResult(_)
            | Record::HarnessExported(_)
            | Record::SendPromoted(_)
            | Record::SendWaiting(_)
            | Record::RestoreBoundary(_)
            | Record::SessionHold(_)
            | Record::AccountWait(_)
            | Record::QueuedAdmission(_)
            | Record::QueuedSpendRetry(_)
            | Record::BillingBinding(_)
            | Record::StepSpendQuestion(_)
            | Record::KeySearch(_) => kept(&[]),
        }
    }
}

/// The parts the run froze, and those of the plan its hooks come from when that is another one.
fn start_parts(start: &RunStart) -> Cow<'_, [PartRef]> {
    let choices = start.run_choices.as_ref();
    let hooks = choices
        .and_then(|choices| choices.get(HOOKS_MANIFEST))
        .and_then(|kept| ManifestRef::of_kept(kept).ok());
    match hooks {
        Some(hooks) => Cow::Owned([&start.setup[..], &hooks.parts].concat()),
        None => Cow::Borrowed(&start.setup),
    }
}

impl PartRef {
    /// The part that `value` names: the JSON a reference serializes as, its kind by name and its
    /// digest in hex.
    pub(crate) fn from_json(value: &serde_json::Value) -> Result<Self, String> {
        let unnamed = || format!("a kept plan manifest names the part {value}");
        let kind = value.get("kind").ok_or_else(unnamed)?;
        let kind = PartKind::deserialize(kind).map_err(|_| unnamed())?;
        let hex = value
            .get("digest")
            .and_then(serde_json::Value::as_str)
            .filter(|hex| hex.len() == 64 && hex.bytes().all(|byte| byte.is_ascii_hexdigit()))
            .ok_or_else(unnamed)?;
        let mut digest = [0; 32];
        for (at, byte) in digest.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&hex[2 * at..2 * at + 2], 16).map_err(|_| unnamed())?;
        }
        Ok(Self {
            kind,
            digest: Digest(digest),
        })
    }
}

impl QueuedSend {
    /// The plan manifest the send was admitted with, when its receipt keeps one: a send queued
    /// before any run froze the session's plan does.
    pub fn manifest(&self) -> Result<Option<ManifestRef>, String> {
        // Few receipts have one, so the others aren't parsed. An escape can spell the same name.
        let kept = self.receipt.as_ref().filter(|receipt| {
            receipt.text().contains("\"manifest\"") || receipt.text().contains("\\u")
        });
        kept.and_then(|receipt| receipt.parse().get("manifest").map(ManifestRef::of_kept))
            .transpose()
    }
}

#[cfg(test)]
mod tests;
