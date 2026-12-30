use broca_core::run::RunError;
use broca_module::{executor::SendListCheck, SEND_LIST_LIMIT};
use cortexkit_role_classifier::errors::{self, ErrorClass, Refusal, RefusalDetail};
use serde::{Deserialize, Serialize};

use crate::catalog_trust::SendList;

pub(crate) const UNAVAILABLE: &str = "the model list is unavailable right now";

pub(super) fn unavailable_refusal() -> Refusal {
    Refusal::new(errors::PROVIDER_ERROR, UNAVAILABLE)
        .with_detail(RefusalDetail::new(ErrorClass::Transient))
}

/// A list that new work may resolve from, including a legacy list without an id.
pub(crate) async fn current(list: &SendList) -> Result<Option<String>, RunError> {
    Wait::new().current(list).await
}

/// Charges only time waiting to verify or refresh the model list, not the admission work
/// between checks.
pub(crate) struct Wait(std::time::Duration);

impl Wait {
    pub(crate) fn new() -> Self {
        Self(SEND_LIST_LIMIT)
    }

    pub(crate) async fn current(&mut self, list: &SendList) -> Result<Option<String>, RunError> {
        let started = tokio::time::Instant::now();
        let result = current_within(list, self.0).await;
        self.0 = self.0.saturating_sub(started.elapsed());
        result
    }
}

async fn current_within(
    list: &SendList,
    left: std::time::Duration,
) -> Result<Option<String>, RunError> {
    let started = tokio::time::Instant::now();
    let admitted = async {
        loop {
            list.may_admit(left.saturating_sub(started.elapsed()))
                .await?;
            let id = list.list_id();
            if still_current(list, id.as_deref()) {
                return Ok(id);
            }
            // An answer about the list is good for a second, and that second may have ended since
            // it let the work in, or the list was replaced meanwhile. Neither says that the list
            // can't be used, so ask again; `may_admit` ends this when it really can't.
            tokio::task::yield_now().await;
        }
    };
    tokio::time::timeout(left, admitted)
        .await
        .unwrap_or_else(|_| Err(RunError::Transient(UNAVAILABLE.into())))
}

pub(crate) fn still_current(list: &SendList, id: Option<&str>) -> bool {
    list.list_id().as_deref() == id && list.permits_now(id) == Some(true)
}

/// The rates at which previously answered items contribute to the reply. The budget has its
/// own durable total, which also includes debits for failed and possibly billed requests.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(transparent)]
pub(super) struct Earlier<T>(Vec<(u64, T)>);

impl<T: Copy + PartialEq> Earlier<T> {
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(super) fn replace(&mut self, old: T, new: T, answered: impl Iterator<Item = u64>) {
        if old != new {
            for index in answered {
                if !self.0.iter().any(|(recorded, _)| *recorded == index) {
                    self.0.push((index, old));
                }
            }
            self.0.retain(|(_, rate)| *rate != new);
        }
    }

    pub(super) fn groups<U>(
        &self,
        current: T,
        usage: impl IntoIterator<Item = (u64, U)>,
    ) -> Vec<(T, Vec<U>)> {
        let mut groups = vec![(current, Vec::new())];
        for (index, usage) in usage {
            let rate = self
                .0
                .iter()
                .find(|(recorded, _)| *recorded == index)
                .map_or(current, |(_, rate)| *rate);
            if let Some((_, group)) = groups.iter_mut().find(|(existing, _)| *existing == rate) {
                group.push(usage);
            } else {
                groups.push((rate, vec![usage]));
            }
        }
        if groups.len() > 1 && groups[0].1.is_empty() {
            groups.swap_remove(0);
        }
        groups
    }
}

impl super::SystemOne {
    pub(super) async fn relist(
        &self,
        batch_id: &str,
        model: &str,
        frozen_row: String,
        trust_id: Option<String>,
    ) -> Result<(), cortexkit_role_classifier::errors::Refusal> {
        let (store, role, owner, batch_id, model) = (
            self.store().clone(),
            self.role.clone(),
            self.owner.clone(),
            batch_id.to_owned(),
            model.to_owned(),
        );
        if !super::classify::blocking(move || {
            let row = broca_store::system_one::FrozenChoice {
                model: &model,
                frozen_row: &frozen_row,
                trust_id: trust_id.as_deref(),
            };
            store.relist(&role, &batch_id, &owner, row)
        })
        .await?
        {
            return Err(super::internal_refusal(
                "the batch is no longer held for admission",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
