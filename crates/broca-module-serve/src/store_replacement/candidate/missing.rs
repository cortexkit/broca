use std::collections::BTreeSet;

use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::head;
use broca_session_store::keys::Cipher;

use crate::store_key::restore::ConfirmedAbsent;
use crate::store_replacement::checks::{head_refusal, read_current_head};

use super::{CheckResult, BAD_INPUT};

/// A checked head can be copied without opening it only if every possible unlocking key is
/// confirmed absent or the chat already carries the permanent fence from an earlier restore.
pub(super) fn addresses(
    backend: &LocalBackend,
    installed: &[SessionAddr],
    absent: &ConfirmedAbsent,
) -> CheckResult<BTreeSet<SessionAddr>> {
    let mut marked = BTreeSet::new();
    for addr in installed {
        let bytes = read_current_head(backend, addr, BAD_INPUT)?;
        let preview =
            head::preview_stopped(&bytes).map_err(|error| head_refusal(error, BAD_INPUT))?;
        let already_marked = backend.restore_key_absent(addr)?;
        if already_marked && preview.cipher != Cipher::XChaCha20Poly1305 {
            return Err(BAD_INPUT);
        }
        if already_marked || absent.covers(&preview.deployment_ids) {
            marked.insert(addr.clone());
        }
    }
    Ok(marked)
}
