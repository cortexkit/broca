use broca_protocol::BindIdentity;
use rusqlite::{params, Connection};
use std::collections::HashSet;

use crate::StoreError;

/// A pending publication still needs its session identity. Published events have their own
/// lifetime and aren't removed when the address goes. Usage facts in the export index are
/// already durable; it has no per-session queue of facts still to be written.
pub(super) fn outbox_names(
    tx: &Connection,
    address: &str,
    key: &BindIdentity,
    runs: Option<&HashSet<String>>,
) -> Result<bool, StoreError> {
    let ref_v2 = broca_core::agent_session_ref(key);
    let ref_v1 = broca_core::session_refs::legacy_session_ref(
        &key.harness,
        &key.project_root.to_string_lossy(),
        &key.session,
    );
    let named: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM send_state_outbox WHERE published_ms IS NULL AND (
           session_ref IN (?2, ?3) OR EXISTS(SELECT 1 FROM agent_data_session_ref_v2
             WHERE address=?1 AND agent_data_session_ref_v2.session_ref=send_state_outbox.session_ref)))",
        params![address, ref_v1, ref_v2],
        |row| row.get(0),
    )?;
    if named {
        return Ok(true);
    }
    let mut statement =
        tx.prepare_cached("SELECT session FROM bus_event_outbox WHERE published_ms IS NULL")?;
    let mut events = statement.query([])?;
    while let Some(row) = events.next()? {
        let encoded: String = row.get(0)?;
        let session: BindIdentity = serde_json::from_str(&encoded)?;
        if &session == key {
            return Ok(true);
        }
    }
    let mut statement =
        tx.prepare_cached("SELECT body FROM route_fact_outbox WHERE published_ms IS NULL")?;
    let mut facts = statement.query([])?;
    while let Some(row) = facts.next()? {
        let bytes: Vec<u8> = row.get(0)?;
        let body: serde_json::Value = serde_json::from_slice(&bytes)?;
        if let Some(run) = body
            .pointer("/params/run_id")
            .and_then(serde_json::Value::as_str)
        {
            if runs.is_none_or(|runs| runs.contains(run)) {
                return Ok(true);
            }
        }
    }
    Ok(false)
}
