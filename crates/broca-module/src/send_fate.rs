//! Two rules a send's status is read by: the run id a retrying sender's send names, and where a
//! delivered send's call key comes from.

use broca_protocol::{BindPrincipal, RunId};
use broca_session_store::head::Head;

/// The lineage encoding recognized when looking up a previously recorded receipt.
pub(crate) fn lineage_keyed_run_id(head: &Head, send_id: &str) -> RunId {
    let triple = &head.triple;
    let (root, harness, session) = (&triple.project_root, &triple.harness, &triple.session);
    let lineage = u128::from_be_bytes(head.session_id.0);
    keyed_id(&format!(
        "keyed-send/v1:{}:{root}{}:{harness}{}:{session}{lineage:032x}{send_id}",
        root.len(),
        harness.len(),
        session.len()
    ))
}

/// Allocate an ID for a key with no recorded receipt. An untouched head may be discarded, but
/// only a durable deletion advances the address's generation.
pub(crate) fn fresh_keyed_run_id(
    head: &Head,
    send_id: &str,
    generation: u64,
    forgotten: Option<u64>,
) -> RunId {
    match (send_id.is_empty(), generation, forgotten) {
        (true, 0, Some(_)) => lineage_keyed_run_id(head, send_id),
        (true, _, _) => generation_keyed_run_id(head, send_id, generation),
        (false, _, _) => {
            generation_keyed_run_id(head, send_id, generation.max(forgotten.unwrap_or(0)))
        }
    }
}

/// A deletion marker separates reused addresses without depending on a provisional head's ID.
/// If the first attempt was refused before its receipt was written, retiring more markers between
/// attempts can give the retry a different run ID.
pub(crate) fn generation_keyed_run_id(head: &Head, send_id: &str, generation: u64) -> RunId {
    if generation == 0 {
        return legacy_keyed_run_id(head, send_id);
    }
    let triple = &head.triple;
    let (root, harness, session) = (&triple.project_root, &triple.harness, &triple.session);
    keyed_id(&format!(
        "keyed-send/v2:{generation}:{}:{root}{}:{harness}{}:{session}{}:{send_id}",
        root.len(),
        harness.len(),
        session.len(),
        send_id.len(),
    ))
}

/// The address-scoped encoding used before run IDs included the session's permanent identity.
pub(crate) fn legacy_keyed_run_id(head: &Head, send_id: &str) -> RunId {
    let triple = &head.triple;
    keyed_id(&format!(
        "{}\u{1f}{}\u{1f}{}\u{1f}{send_id}",
        triple.project_root, triple.harness, triple.session
    ))
}

fn keyed_id(seed: &str) -> RunId {
    use broca_protocol::render_hash::{base62, fnv1a128};
    RunId(format!("run-sid-{}", base62(fnv1a128(seed))))
}

pub(crate) fn sender_base(run: &RunId) -> Option<RunId> {
    let (base, suffix) = run.0.rsplit_once("-sender-")?;
    (suffix.len() == 64 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .then(|| RunId(base.to_owned()))
}

pub(crate) fn qualified_sender_run_id(
    base: &RunId,
    sender: &BindPrincipal,
) -> Result<RunId, String> {
    use sha2::Digest;
    let module_id = match sender {
        BindPrincipal::Reserved { module_id } => module_id,
        BindPrincipal::Direct | BindPrincipal::Unverified | BindPrincipal::Unknown(_) => {
            return Err("a sender-qualified ID requires a reserved module principal".into());
        }
    };
    // Retries recompute this ID across upgrades. Hash only the fixed version/kind tags
    // and the module_id's UTF-8 bytes, never serde's evolving principal representation.
    let mut digest = sha2::Sha256::new();
    digest.update(b"v1\0reserved\0");
    digest.update(module_id.as_bytes());
    Ok(RunId(format!("{}-sender-{:x}", base.0, digest.finalize())))
}

/// Where the call key a delivered send's `delivered` names comes from.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum DeliveredCallKey {
    /// The key the delivery's ride envelope recorded.
    Ride(String),
    /// A send delivered with a tool result before envelopes existed: the key of the call whose
    /// result carried it.
    Carrier,
    /// The send names no call.
    Nothing,
}

/// The rule a delivered send's call key is read by: the ride envelope's key when
/// the delivery has one (`ride_key`), else, only for a send delivered with a tool result, the
/// carrier call's key.
pub(crate) fn delivered_call_key(
    ride_key: Option<&str>,
    mode: broca_protocol::DeliveryMode,
) -> DeliveredCallKey {
    match ride_key {
        Some(key) => DeliveredCallKey::Ride(key.to_owned()),
        None if mode == broca_protocol::DeliveryMode::ToolResult => DeliveredCallKey::Carrier,
        None => DeliveredCallKey::Nothing,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn keyed_run_ids_distinguish_lineage_and_bind_but_not_incarnation() {
        use broca_session_store::{
            backend::{MemoryBackend, SessionAddr},
            head::SessionTriple,
            keys::DeploymentKey,
            session::Session,
        };
        let session = Session::create(
            MemoryBackend::default(),
            SessionAddr("keyed-id".into()),
            SessionTriple {
                project_root: "/project".into(),
                harness: "runner".into(),
                session: "chat".into(),
            },
            &DeploymentKey::new(1, &[7; 32]),
            false,
        )
        .await
        .unwrap();
        let head = session.head();
        let run = lineage_keyed_run_id(head, "same-key");
        let mut restored = head.clone();
        restored.incarnation.0[0] ^= 1;
        assert_eq!(lineage_keyed_run_id(&restored, "same-key"), run);
        let mut recreated = head.clone();
        recreated.session_id.0[0] ^= 1;
        assert_ne!(lineage_keyed_run_id(&recreated, "same-key"), run);
        let mut other_bind = head.clone();
        other_bind.triple.project_root.push_str("-other");
        assert_ne!(lineage_keyed_run_id(&other_bind, "same-key"), run);
        assert_ne!(lineage_keyed_run_id(head, "other-key"), run);
    }

    #[test]
    fn qualified_sender_run_id_encoding_is_pinned() {
        assert_eq!(
            qualified_sender_run_id(
                &RunId("run-sid-shared".into()),
                &BindPrincipal::Reserved { module_id: "ck-mc".into() },
            ).unwrap(),
            RunId("run-sid-shared-sender-efbcae06a66482a915f9cd18ad50e0e8d67996b2710ef552318a00b1d9906dff".into()),
        );
    }

    #[test]
    fn qualified_sender_run_id_refuses_unattested_principals() {
        for principal in [
            BindPrincipal::Direct,
            BindPrincipal::Unverified,
            BindPrincipal::Unknown(serde_json::json!({"kind":"future","module_id":"ck-mc"})),
        ] {
            assert!(qualified_sender_run_id(&RunId("run-sid-shared".into()), &principal).is_err());
        }
    }
}
