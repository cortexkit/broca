//! Writes the store's compaction view and marker for an idle fixture without starting a turn.

use broca_core::compaction_v2::protocol::view::{Edit, EditOp, View};
use broca_protocol::BindIdentity;
use broca_session_store::backend::SessionBackend;
use broca_session_store::record::{Marker, Record, ViewApplied};
use broca_session_store::session::Session;

pub async fn mark<B: SessionBackend>(
    session: &mut Session<B>,
    identity: &BindIdentity,
    first: u64,
) -> Result<(), String> {
    let entries = session
        .compaction_entries(1, first as usize)
        .await
        .map_err(|error| format!("read fixture entries: {error:?}"))?;
    let entries = entries
        .iter()
        .map(broca_session_loop::entries::project)
        .collect::<Result<Vec<_>, _>>()?;
    let (kept, hidden) = entries
        .split_last()
        .filter(|(kept, hidden)| kept.ordinal == first && !hidden.is_empty())
        .ok_or("the fixture cut must leave a stored entry on both sides")?;
    let version = session
        .operations
        .view_accepted
        .as_ref()
        .map_or(1, |v| v.version + 1);
    let view = View::seal(
        version,
        vec![Edit::new(
            version,
            EditOp::Cut {
                through: hidden.last().unwrap().mid.clone(),
            },
        )],
    );
    let carry = [
        broca_session_loop::compaction::view_record(None, &view.clone().into(), None)?,
        Record::ViewApplied(ViewApplied {
            step_id: 0,
            version,
            checksum: view.checksum.to_string(),
            head_kept: None,
        }),
    ];
    let checkpoint = hidden
        .iter()
        .flat_map(|entry| entry.parts.iter().filter_map(|part| part.tag))
        .max()
        .unwrap_or(0);
    session
        .append(
            &[
                carry[0].clone(),
                carry[1].clone(),
                Record::Marker(Marker {
                    view_version: version,
                    first_kept_mid: kept.mid.clone(),
                    first_kept_ordinal: first,
                    checkpoint,
                    harness: Some(identity.harness.clone()),
                    session: Some(identity.session.clone()),
                }),
            ],
            true,
        )
        .await
        .map_err(|error| format!("write fixture marker: {error:?}"))?;
    broca_session_loop::compaction::seal_installed_cut(session, first, &carry, 0)
        .await
        .map_err(|error| format!("seal fixture cut: {error:?}"))
}
