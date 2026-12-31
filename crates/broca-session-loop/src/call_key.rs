//! A new call belongs to the writer that recorded its intent. A restored chat has the same
//! session id and can reach the same sequence again, but its writer has a fresh generation.
//! Late results and withdrawals read the session id to the left of the only colon.

use crate::Writer;

// Ordinary chats must keep the existing call-key bytes until generation-qualified keys ship
// for all writers. A replaced history already needs a fresh namespace for re-used sequences.
const WRITE_GENERATION_CALL_KEYS_FOR_ORDINARY_CHATS: bool = false;

pub(crate) struct CallKeys {
    session: String,
    generation: Option<String>,
}

impl CallKeys {
    pub(crate) fn for_writer(writer: &impl Writer) -> Self {
        let session = writer.session_id();
        let generation = (WRITE_GENERATION_CALL_KEYS_FOR_ORDINARY_CHATS
            || writer.account_report_prefix() != session)
            .then(|| writer.message_id_prefix());
        Self {
            session,
            generation,
        }
    }

    pub(crate) fn at(&self, seq: u64) -> String {
        match &self.generation {
            Some(generation) => format!("{}:{generation}.{seq}", self.session),
            None => format!("{}:{seq}", self.session),
        }
    }
}

/// A reopened batch can hold keys from earlier writers, including the original `session:seq`
/// form. The exact stored key identifies the call; its sequence only orders the facts.
pub(crate) fn intent_seq(key: &str, session: &str) -> Option<u64> {
    let tail = key.strip_prefix(session)?.strip_prefix(':')?;
    let seq = if let Some(after_g) = tail.strip_prefix('g') {
        let (generation, seq) = after_g.split_once('.')?;
        if generation.len() != 16 || !generation.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        seq
    } else {
        tail
    };
    seq.parse().ok()
}

#[test]
fn sequence_lookup_keeps_old_keys_and_checks_the_session() {
    assert_eq!(intent_seq("s:41", "s"), Some(41));
    assert_eq!(intent_seq("s:g0123456789abcdef.41", "s"), Some(41));
    for key in [
        "other:41",
        "s2:g0123456789abcdef.41",
        "s:gabc.41",
        "s:g0123456789abcdef:41",
        "s:g0123456789abcdef.41.2",
    ] {
        assert_eq!(intent_seq(key, "s"), None, "{key}");
    }
}

#[tokio::test]
async fn only_a_replaced_chat_qualifies_new_call_keys() {
    use broca_session_store::{
        backend::{MemoryBackend, SessionAddr},
        codec::Id128,
        head::SessionTriple,
        keys::DeploymentKey,
        session::Session,
    };

    let triple = SessionTriple {
        project_root: "/project".into(),
        harness: "calls".into(),
        session: "s1".into(),
    };
    let key = DeploymentKey::unloaded(None);
    let addr = SessionAddr("0123456789abcdef".into());
    let ordinary = Session::create(
        MemoryBackend::default(),
        addr.clone(),
        triple.clone(),
        &key,
        false,
    )
    .await
    .unwrap();
    assert_eq!(
        CallKeys::for_writer(&ordinary).at(41),
        format!("{}:41", ordinary.session_id())
    );
    let replaced = Session::create_after_replacement(
        MemoryBackend::default(),
        addr,
        triple,
        &key,
        0,
        Id128([42; 16]),
    )
    .await
    .unwrap();
    assert_eq!(
        CallKeys::for_writer(&replaced).at(41),
        format!(
            "{}:{}.41",
            replaced.session_id(),
            replaced.message_id_prefix()
        ),
    );
}
