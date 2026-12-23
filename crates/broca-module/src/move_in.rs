//! Taking a chat in that ran in another session until now, under this module or another one.
//!
//! The messages the chat still works with come as a *package*, which the runner that holds them
//! serves in pages ([`package`]). Every older message stays in the sealed files it was written to,
//! this chat's *parts* ([`parts`]). The session here starts at the number after the last of them,
//! the *border*, and its head names them.
//!
//! The messages become rows through the converter that every runner uses (`broca_neutral`), and
//! the rows become one import ([`seed`]). It is written into a private replacement of the empty
//! session and read back. What the session then says about its messages has to lead to every
//! message, part and result of the package at its own place ([`compare`]), and the list of where
//! each one went, from which the compaction provider makes its first view, is built from the same
//! answers ([`list`]). Only then does the replacement take the empty session's place. The actor's
//! side of it is `store_actor::move_in`.

use std::sync::Arc;

use async_trait::async_trait;
use broca_protocol::{BindIdentity, BindPrincipal, SessionScope};
use cortexkit_role_llm_runner::errors;
use cortexkit_role_llm_runner::sealed::ImportRequest;
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::store_import::ImportRefusal;

pub(crate) mod compare;
pub(crate) mod list;
pub mod package;
pub mod parts;
pub(crate) mod seed;

pub use broca_neutral::SignatureForm;
pub use package::{PackageSource, Page, PageError, PageRead};
pub use parts::PartStores;

/// The harness whose chats this module runs, and the module's own id, as moves name them.
pub const HARNESS: &str = "broca";
pub const RUNNER_MODULE: &str = "broca";

/// The shape that an import's receipt names when a package brought the messages.
pub(crate) const RECEIPT_SHAPE: &str = "package";

/// The longest ids a request may carry, in characters.
const MAX_MOVE_ID: usize = 128;
const MAX_REQUEST_KEY: usize = 256;

/// Where the pages of other modules' packages come from.
#[async_trait]
pub trait PackageSources: Send + Sync {
    /// The packages of the module `runner_module`, read for the session `bind`.
    async fn open(
        &self,
        runner_module: &str,
        bind: &BindIdentity,
    ) -> Result<Arc<dyn PackageSource>, PageError>;
}

/// The project a chat belongs to, as the route of its new session names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Project {
    pub id: String,
    pub root: String,
}

/// The import of a package, with what the store actor needs to carry it out.
#[derive(Clone)]
pub struct MoveInCommand {
    pub request: ImportRequest,
    /// The attested principal of the route the request arrived on, and the route's scope.
    pub principal: BindPrincipal,
    pub scope: Option<SessionScope>,
    pub project: Option<Project>,
    pub now_ms: u64,
    pub packages: Arc<dyn PackageSource>,
    pub parts: Arc<dyn PartStores>,
}

/// Why a chat wasn't taken in. Nothing of it is in the session then.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum MoveInError {
    Refused(ImportRefusal),
    /// The same request may succeed later.
    Transient(String),
}

impl From<ImportRefusal> for MoveInError {
    fn from(refusal: ImportRefusal) -> Self {
        Self::Refused(refusal)
    }
}

/// Refuses a package that contradicts itself or the request. `reason` never has text of the chat.
pub(crate) fn invalid_package(reason: &str) -> ImportRefusal {
    ImportRefusal::new(
        errors::HARNESS_MOVE_PACKAGE_INVALID,
        "the chat's package can't be taken in",
    )
    .with_detail(json!({ "reason": reason }))
}

/// Refuses a message whose place here isn't the one the source gave it.
pub(crate) fn numbering_differs(source_entry: u64) -> ImportRefusal {
    ImportRefusal::new(
        errors::HARNESS_MOVE_NUMBERING_DIFFERS,
        "a message of the chat doesn't stand here as its source says",
    )
    .with_detail(json!({ "source_entry": source_entry }))
}

pub(crate) fn id_repeated(mid: &str) -> ImportRefusal {
    ImportRefusal::new(
        errors::MESSAGE_ID_REPEATED,
        "two messages of the chat would have the same id",
    )
    .with_detail(json!({ "mid": mid }))
}

fn invalid_params(field: &str, message: impl Into<String>) -> ImportRefusal {
    ImportRefusal::new(errors::INVALID_PARAMS, message).with_detail(json!({ "field": field }))
}

/// Refuses a request that can't be carried out for the session `bind`, whatever the package holds.
pub(crate) fn check_request(
    request: &ImportRequest,
    bind: &BindIdentity,
) -> Result<(), ImportRefusal> {
    let texts = [
        ("move_id", request.move_id.as_str(), MAX_MOVE_ID),
        ("request_key", &request.request_key, MAX_REQUEST_KEY),
        ("model.provider", &request.model.provider, usize::MAX),
        ("model.model", &request.model.model, usize::MAX),
        (
            "package.package_id",
            &request.package.package_id,
            usize::MAX,
        ),
    ];
    for (field, text, max) in texts {
        if text.is_empty() || text.chars().nth(max).is_some() {
            return Err(invalid_params(
                field,
                format!("{field} is empty or too long"),
            ));
        }
    }
    if request.to != HARNESS {
        return Err(ImportRefusal::new(
            errors::HARNESS_MOVE_UNSUPPORTED,
            "this module doesn't run chats of that harness",
        )
        .with_detail(json!({ "harness": request.to })));
    }
    let named = request.session_name.as_deref();
    if named.map_or(request.sealed.is_some(), |name| name != bind.session) {
        return Err(invalid_params(
            "session_name",
            "session_name must be the session of the route",
        ));
    }
    if request.package.bytes > package::MAX_BYTES {
        return Err(invalid_package("too_large"));
    }
    Ok(())
}

/// What tells a repeated request from another one under the same key.
pub(crate) fn request_digest(request: &ImportRequest) -> String {
    let bytes = serde_json::to_vec(request).expect("a request of strings and numbers is JSON");
    format!("{:x}", Sha256::digest(&bytes))
}
