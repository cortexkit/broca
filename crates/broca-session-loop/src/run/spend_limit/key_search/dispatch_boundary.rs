use super::*;
use broca_session_store::record::{KeySearchStage, StepStart};

pub(in crate::run) enum DispatchBoundary {
    Ordinary,
    Searching(u64),
    Replacement(StepStart),
}

impl DispatchBoundary {
    pub(in crate::run) fn owns(&self, step_id: u64) -> bool {
        match self {
            Self::Ordinary => false,
            Self::Searching(step) => *step == step_id,
            Self::Replacement(start) => start.step_id == step_id,
        }
    }

    pub(in crate::run) fn take_start(&mut self, step_id: u64) -> Option<StepStart> {
        if !matches!(self, Self::Replacement(start) if start.step_id == step_id) {
            return None;
        }
        match std::mem::replace(self, Self::Ordinary) {
            Self::Replacement(start) => Some(start),
            _ => unreachable!("checked the replacement step"),
        }
    }
}

pub(in crate::run) async fn dispatch_boundary<W: Writer>(
    writer: &W,
    run_id: &str,
    step_id: u64,
) -> Result<DispatchBoundary, LoopError> {
    let run = run_state(writer);
    if !key_search::searches_another_key_at_a_limit() || run.run_id != run_id {
        return Ok(DispatchBoundary::Ordinary);
    }
    if run
        .key_search()
        .is_some_and(|search| search.step_id == step_id)
    {
        return Ok(DispatchBoundary::Searching(step_id));
    }
    if run.refrozen_auth.is_none() {
        return Ok(DispatchBoundary::Ordinary);
    }
    let rows = writer.key_search_rows(run_id).await?;
    Ok(replacement_before_dispatch(&rows, run_id, step_id))
}

pub(super) fn replacement_before_dispatch(
    rows: &[(u64, Record)],
    run_id: &str,
    step_id: u64,
) -> DispatchBoundary {
    let is_start = |row: &Record| matches!(row, Record::StepStart(start) if start.run_id == run_id && start.step_id == step_id);
    let Some((at, id)) = rows
        .iter()
        .enumerate()
        .rev()
        .find_map(|(at, (_, row))| match row {
            Record::AuthRefrozen(row) if row.run_id == run_id && row.replaces.is_some() => row
                .auth_selection["account_decision"]["admission_id"]
                .as_str()
                .map(|id| (at, id)),
            _ => None,
        })
    else {
        return DispatchBoundary::Ordinary;
    };
    if rows[at + 1..].iter().any(|(_, row)| is_start(row)) {
        return DispatchBoundary::Ordinary;
    }
    let mut placing = false;
    for (_, row) in rows[..at].iter().rev() {
        match row {
            Record::KeySearch(row)
                if row.run_id == run_id
                    && row.step_id == step_id
                    && row.stage == KeySearchStage::Placing
                    && row
                        .grant
                        .as_ref()
                        .is_some_and(|grant| grant.admission_id == id) =>
            {
                placing = true;
            }
            Record::StepStart(start) if is_start(row) && placing => {
                // This boundary repeats the already-announced step, not the placement of its
                // inputs. The entry writer will list any newer steers as still waiting.
                let mut start = start.clone();
                start.steers.clear();
                return DispatchBoundary::Replacement(start);
            }
            Record::AuthRefrozen(_) | Record::RunStart(_) => break,
            _ => {}
        }
    }
    DispatchBoundary::Ordinary
}
