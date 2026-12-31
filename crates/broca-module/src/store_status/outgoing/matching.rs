use broca_protocol::BindPrincipal;
use broca_records::record::PlanManifest;
use cortexkit_role_llm_runner::{delivery_order::PlanSender, sender_succession};

use super::{Fingerprints, Selected};
use crate::session_cmd::{SendKey, SendPlan};

/// The sender declaration applicable to the caller's send or status read.
pub enum SenderList<'a> {
    /// The caller already read and accepted this list. An empty list declares no predecessor.
    Accepted(&'a [PlanSender]),
    /// No first run has been admitted. Only the plan this send would freeze can name a
    /// predecessor; a send with no plan has none.
    FirstSend(Option<&'a SendPlan>),
    /// No list could be established. A caller that already has a read error keeps it instead.
    Unavailable,
}

/// The authenticated sender or its permitted predecessor could not be established.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct UndeterminedSender;

/// A malformed declaration is not evidence that the sender has no predecessor.
pub(crate) fn declared_senders(
    manifest: &PlanManifest,
) -> Result<Vec<PlanSender>, UndeterminedSender> {
    let json: serde_json::Value =
        serde_json::from_str(manifest.plan.as_json_text()).map_err(|_| UndeterminedSender)?;
    cortexkit_role_llm_runner::delivery_order::plan_senders(
        json.as_object().ok_or(UndeterminedSender)?,
    )
    .map_err(|_| UndeterminedSender)
}

impl SenderList<'_> {
    fn predecessor(self, module: &str) -> Result<Option<BindPrincipal>, UndeterminedSender> {
        let fetched;
        let senders = match self {
            Self::Accepted(senders) => senders,
            Self::FirstSend(None) => return Ok(None),
            Self::FirstSend(Some(plan)) => {
                let manifest = plan.manifest.as_deref().ok_or(UndeterminedSender)?;
                fetched = declared_senders(manifest)?;
                &fetched
            }
            Self::Unavailable => return Err(UndeterminedSender),
        };
        Ok(
            sender_succession::predecessor(senders, module).map(|module| BindPrincipal::Reserved {
                module_id: module.into(),
            }),
        )
    }
}

impl Fingerprints {
    /// Check a caller-supplied key using the authenticated sender, not the principal that runs
    /// the work. On a fresh send, uncertainty must refuse the send; on status it is not a match.
    /// A match is not proof of delivery and cannot be used to authorize the caller.
    pub fn matches_send(
        &self,
        key: &SendKey,
        sender: Option<&BindPrincipal>,
        senders: SenderList<'_>,
    ) -> Result<bool, UndeterminedSender> {
        matches_groups(std::iter::once(self), key, sender, senders)
    }
}

impl Selected {
    /// Apply the authenticated sender check across all selected names before trying succession.
    pub fn matches_send(
        &self,
        key: &SendKey,
        sender: Option<&BindPrincipal>,
        senders: SenderList<'_>,
    ) -> Result<bool, UndeterminedSender> {
        matches_groups(self.groups(), key, sender, senders)
    }
}

fn matches_groups<'a>(
    groups: impl Iterator<Item = &'a Fingerprints> + Clone,
    key: &SendKey,
    sender: Option<&BindPrincipal>,
    senders: SenderList<'_>,
) -> Result<bool, UndeterminedSender> {
    let groups = groups.filter(|group| !group.entries.is_empty());
    let Some(id) = key.send_id().filter(|_| groups.clone().next().is_some()) else {
        return Ok(false);
    };
    let sender = sender
        .filter(|sender| !matches!(sender, BindPrincipal::Unknown(_)))
        .ok_or(UndeterminedSender)?;

    if contains(groups.clone(), sender, id)? {
        return Ok(true);
    }
    if let BindPrincipal::Reserved { module_id } = sender {
        if let Some(predecessor) = senders.predecessor(module_id)? {
            return contains(groups, &predecessor, id);
        }
    }
    Ok(false)
}

fn contains<'a>(
    groups: impl Iterator<Item = &'a Fingerprints>,
    sender: &BindPrincipal,
    id: &str,
) -> Result<bool, UndeterminedSender> {
    for group in groups {
        if group.contains(sender, id).map_err(|_| UndeterminedSender)? {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests;
