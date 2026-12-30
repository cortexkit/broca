//! Asking cerebellum whether a scope has read the person's private content
//! (`private_content.query`).
//!
//! Cerebellum marks a run that read the person's Chrome, a desktop app or a site where they are
//! signed in, and marks the head that started a program. A module that is about to send that
//! content to a third-party provider asks this question first and gets `{private_content,
//! sources}` back, where the sources name which kinds of private content the scope touched.
//!
//! The question goes over broca's own module connection: the daemon answers it only for a
//! caller it knows as a module, and cerebellum admits `reserved:broca` on its management
//! surface. [`PrivateContentClient`] opens that route, asks once and closes it, so a caller can
//! run the ask on the call's own task without keeping a route open between calls.
//!
//! An unanswered question never counts as "not marked". When Cerebellum cannot verify the
//! session, the caller must stop and let its caller retry rather than ask for consent.

use std::sync::Arc;
use std::time::Duration;

use broca_protocol::{BindIdentity, BindPrincipal, BindScope, ParentState};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_protocol::scope::ScopeParent;
use subc_protocol::Principal;

use crate::connection::{ConnError, RouteOpenRetry, SubcConnection};
use crate::route_close::OwnRoute;

/// The module whose management surface answers `private_content.query`.
pub const CEREBELLUM_MODULE: &str = "cerebellum";

/// The private-content operation on cerebellum's `reserved:broca` management surface.
pub const PRIVATE_CONTENT_QUERY: &str = "private_content.query";

/// How long one query waits for its reply. The daemon and cerebellum answer from their own
/// memory, so a slower reply means that side is in trouble and the caller should hear "no
/// answer" rather than block a model call on it.
const QUERY_TIMEOUT: Duration = Duration::from_secs(10);

/// One kind of private content a scope read. A kind cerebellum adds later decodes as
/// [`SourceKind::Other`] and is kept here, so a caller can tell an answer it does not
/// understand from one that names no source at all.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SourceKind {
    PersonBrowser,
    DesktopApp,
    SignedInSite,
    Other(String),
}

impl SourceKind {
    fn from_wire(token: &str) -> Self {
        match token {
            "person_browser" => Self::PersonBrowser,
            "desktop_app" => Self::DesktopApp,
            "signed_in_site" => Self::SignedInSite,
            other => Self::Other(other.to_owned()),
        }
    }
}

/// What cerebellum said about one scope.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PrivateContent {
    /// Whether the scope read any of the person's private content.
    pub marked: bool,
    /// The kinds of private content it read. A marked scope with no recognized kind is a scope
    /// broca must not draw a consent card for: there is no source it could show.
    pub sources: Vec<SourceKind>,
}

impl PrivateContent {
    /// What an unmarked scope answers.
    pub fn unmarked() -> Self {
        Self::default()
    }
}

/// Why the question could not be answered. None of these errors authorizes dispatch or caching.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PrivateContentError {
    /// The route to cerebellum could not be opened (the daemon refused, there is no module
    /// connection, or the connection is down).
    Route(String),
    /// Cerebellum (or the daemon) refused the question, or answered with `unknown_method`.
    Refused {
        code: String,
        message: String,
        detail: Option<Value>,
    },
    /// Cerebellum could not verify the exact session. Retry the model call instead of treating
    /// the question as marked for consent purposes.
    SessionUnverified { detail: Option<Value> },
    /// No reply within [`QUERY_TIMEOUT`], or the connection failed mid-question.
    Unanswered(String),
    /// A reply arrived but was not the published answer shape.
    Protocol(String),
    /// The scope or parent named no session cerebellum can name (its owner is not a reserved
    /// module), so nothing was asked and no route was opened.
    Unnameable(UnverifiableScope),
}

impl PrivateContentError {
    /// The refusal's code, when cerebellum refused the question.
    pub fn code(&self) -> Option<&str> {
        match self {
            Self::Refused { code, .. } => Some(code),
            Self::SessionUnverified { .. } => Some("session_unverified"),
            _ => None,
        }
    }
}

impl std::fmt::Display for PrivateContentError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Route(message) => write!(f, "private_content.query route: {message}"),
            Self::Refused {
                code,
                message,
                detail,
            } => match detail {
                Some(detail) => {
                    write!(
                        f,
                        "private_content.query refused {code}: {message} ({detail})"
                    )
                }
                None => write!(f, "private_content.query refused {code}: {message}"),
            },
            Self::SessionUnverified { detail } => {
                write!(f, "private_content.query refused session_unverified")?;
                if let Some(detail) = detail {
                    write!(f, " ({detail})")?;
                }
                Ok(())
            }
            Self::Unanswered(message) => write!(f, "private_content.query unanswered: {message}"),
            Self::Protocol(message) => write!(f, "decode private_content.query: {message}"),
            Self::Unnameable(reason) => write!(f, "private_content.query not asked: {reason}"),
        }
    }
}

impl std::error::Error for PrivateContentError {}

impl From<ConnError> for PrivateContentError {
    fn from(error: ConnError) -> Self {
        match error {
            ConnError::Rejected(message) => Self::Unanswered(message.to_string()),
            other => Self::Route(other.to_string()),
        }
    }
}

/// The scope identities a privacy question or a screenshot resolution names, taken only from
/// the daemon's stamp on the bind the call arrived over.
///
/// `scope` is the stamped scope exactly as the daemon stamped it: its owner as presented (never
/// re-spelled or canonicalized), its `ref` and its `scope_epoch`. `parent` is the stamped parent,
/// held as its own owner, ref and epoch, and is present only for a scope that is not a flow and
/// whose parent link the daemon reports `Linked`; a program run (an ephemeral scope) under a
/// head is the usual case. A flow, and a scope whose parent link is pending, ended or not
/// reported, carries no parent, even when the stamp names one.
///
/// Build one only with [`StampedScope::of`], so both `private_content.query` and
/// `image.resolve` select and convert the identities the same way.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StampedScope {
    scope: ScopeParent,
    parent: Option<ScopeParent>,
}

/// Why a stamp cannot be named to cerebellum. A caller treats each the way it treats an
/// unanswered question: the scope counts as marked and no image is resolved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnverifiableScope {
    /// The scope owner is not a reserved module with a nonempty id: a direct or unverified
    /// principal, or a principal kind this build does not know. Only a reserved module owns a
    /// session cerebellum can name.
    UnnameableOwner,
    /// The stamped scope ref is empty.
    EmptyRef,
    /// The daemon reports the parent link `Linked` but the stamp names no parent.
    LinkedWithoutParent,
    /// The linked parent's owner is not a reserved module with a nonempty id, by the same rule
    /// as [`Self::UnnameableOwner`].
    UnnameableParentOwner,
    /// The linked parent's ref is empty.
    EmptyParentRef,
    /// The linked parent names the scope itself (same owner, ref and epoch).
    ParentIsSelf,
}

impl UnverifiableScope {
    /// A short token naming the reason, for logs. It carries no identity or content.
    pub fn reason_code(self) -> &'static str {
        match self {
            Self::UnnameableOwner => "owner_not_reserved_module",
            Self::EmptyRef => "empty_ref",
            Self::LinkedWithoutParent => "linked_without_parent",
            Self::UnnameableParentOwner => "parent_owner_not_reserved_module",
            Self::EmptyParentRef => "empty_parent_ref",
            Self::ParentIsSelf => "parent_is_self",
        }
    }
}

impl std::fmt::Display for UnverifiableScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.reason_code())
    }
}

impl std::error::Error for UnverifiableScope {}

/// The stamped parent a privacy question or resolution may name: the stamp's parent, only when
/// the scope is not a flow and the daemon reports the link `Linked`. Callers that key answers
/// by scope use this too, so the key and the question always agree on the parent.
pub fn linked_parent(bind: &BindScope) -> Option<&broca_protocol::ScopeParent> {
    if bind.scope.flow_id.is_some() || bind.parent_state != Some(ParentState::Linked) {
        return None;
    }
    bind.parent.as_deref()
}

/// The daemon's principal for a stamped session owner, carried over field for field. Only a
/// reserved module with a nonempty id owns a session cerebellum can name. A direct or
/// unverified principal is a valid caller but never a session owner, and a kind this build does
/// not know has no wire spelling; each is refused rather than guessed from display text.
fn wire_principal(owner: &BindPrincipal) -> Option<Principal> {
    match owner {
        BindPrincipal::Reserved { module_id } if !module_id.is_empty() => {
            Some(Principal::Reserved {
                module_id: module_id.clone(),
            })
        }
        BindPrincipal::Reserved { .. }
        | BindPrincipal::Direct
        | BindPrincipal::Unverified
        | BindPrincipal::Unknown(_) => None,
    }
}

impl StampedScope {
    /// The identities to name for a call that arrived under `bind`.
    pub fn of(bind: &BindScope) -> Result<Self, UnverifiableScope> {
        let owner = wire_principal(&bind.scope.owner).ok_or(UnverifiableScope::UnnameableOwner)?;
        if bind.scope.scope_ref.is_empty() {
            return Err(UnverifiableScope::EmptyRef);
        }
        let scope = ScopeParent::new(owner, bind.scope.scope_ref.clone(), bind.scope.scope_epoch);
        let parent = match linked_parent(bind) {
            Some(parent) => {
                let owner = wire_principal(&parent.owner)
                    .ok_or(UnverifiableScope::UnnameableParentOwner)?;
                if parent.scope_ref.is_empty() {
                    return Err(UnverifiableScope::EmptyParentRef);
                }
                let parent = ScopeParent::new(owner, parent.scope_ref.clone(), parent.scope_epoch);
                if parent == scope {
                    return Err(UnverifiableScope::ParentIsSelf);
                }
                Some(parent)
            }
            // A link the daemon calls `Linked` with no parent named is not a stamp this build
            // can verify; a flow's parent is never named, so a flow is exempt.
            None if bind.scope.flow_id.is_none()
                && bind.parent_state == Some(ParentState::Linked) =>
            {
                return Err(UnverifiableScope::LinkedWithoutParent);
            }
            None => None,
        };
        Ok(Self { scope, parent })
    }

    /// The stamped scope: its owner, ref and epoch.
    pub fn scope(&self) -> &ScopeParent {
        &self.scope
    }

    /// The linked parent, when there is one to name.
    pub fn parent(&self) -> Option<&ScopeParent> {
        self.parent.as_ref()
    }
}

/// The bare answer on cerebellum's management surface.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Answer {
    private_content: bool,
    sources: Vec<String>,
}

/// Cerebellum management client for privacy marks and screenshot resolution.
pub struct PrivateContentClient {
    conn: Arc<SubcConnection>,
    identity: BindIdentity,
}

/// A resolved screenshot: the content type the capture declared, and the image's own encoded
/// bytes, exactly as the capture reply carried them.
///
/// The bytes are checked against the reply's head (length and SHA-256) before this is built,
/// so a caller receives only bytes Cerebellum sent intact. Image bytes stay in memory until
/// the provider request completes; never persist or log them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedImage {
    pub content_type: String,
    pub bytes: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ImageResolveError {
    Unavailable,
    SourceUnavailable,
    InvalidReply,
    /// The daemon refused to deliver Cerebellum's reply because it was larger than a
    /// module-to-client frame may be (`MAX_DELIVERED_FRAME_LEN`, 4 MiB with the header). The
    /// reply carries the image bytes raw, so the image itself is nearly 4 MiB: this is
    /// a property of the image, not a missing or expired handle.
    TooLarge,
}

impl PrivateContentClient {
    pub fn new(conn: Arc<SubcConnection>, identity: BindIdentity) -> Self {
        Self { conn, identity }
    }

    /// Resolve `handle` under the scope identities from the daemon stamp ([`StampedScope::of`]),
    /// never under scope names supplied by tool arguments. One attempt: a refusal, including an
    /// older Cerebellum refusing the request shape, is never retried in another shape.
    pub async fn resolve_image(
        &self,
        handle: &str,
        scope: &ScopeParent,
        parent_scope: Option<&ScopeParent>,
    ) -> Result<ResolvedImage, ImageResolveError> {
        // No route is opened for an identity cerebellum cannot name, so no image bytes can come
        // back for it.
        if nameable(scope, parent_scope).is_err() {
            return Err(ImageResolveError::Unavailable);
        }
        let route = self
            .conn
            .route_open_management_within(
                CEREBELLUM_MODULE,
                &self.identity,
                RouteOpenRetry::within(Duration::ZERO, Duration::ZERO),
            )
            .await
            .map_err(|_| ImageResolveError::SourceUnavailable)?;
        let route = OwnRoute::new(route, self.conn.route_closer());
        let body = image_request_body(handle, scope, parent_scope)
            .expect("image resolution request encodes");
        let reply = tokio::time::timeout(
            QUERY_TIMEOUT,
            self.conn
                .route_unary_reply(&route.handle, body, QUERY_TIMEOUT),
        )
        .await;
        match reply {
            Ok(Ok(Ok(bytes))) => decode_image(&bytes),
            Ok(Ok(Err(error))) if error.code == subc_protocol::error_codes::FRAME_TOO_LARGE => {
                Err(ImageResolveError::TooLarge)
            }
            Ok(Ok(Err(_))) => Err(ImageResolveError::Unavailable),
            _ => Err(ImageResolveError::SourceUnavailable),
        }
    }

    /// Ask whether `scope` read the person's private content.
    ///
    /// Both identities come from the daemon stamp ([`StampedScope::of`]). `parent_scope` is sent
    /// only when the caller has a linked parent: a program run whose head read the person's
    /// Chrome pastes that content into itself, so cerebellum unions the head's marks into the
    /// run's answer. A flow names only itself, even when it has a linked parent.
    pub async fn query(
        &self,
        scope: &ScopeParent,
        parent_scope: Option<&ScopeParent>,
    ) -> Result<PrivateContent, PrivateContentError> {
        // No route is opened for an identity cerebellum cannot name; the caller counts the
        // scope as unanswered.
        nameable(scope, parent_scope).map_err(PrivateContentError::Unnameable)?;
        // One attempt: broca waits up to ten seconds for the reply and does not retry a failed
        // question: the model call can stop without sending private content.
        let route = self
            .conn
            .route_open_management_within(
                CEREBELLUM_MODULE,
                &self.identity,
                RouteOpenRetry::within(Duration::ZERO, Duration::ZERO),
            )
            .await
            .map_err(|error| PrivateContentError::Route(error.to_string()))?;
        let route = OwnRoute::new(route, self.conn.route_closer());
        let body = request_body(scope, parent_scope)
            .map_err(|error| PrivateContentError::Protocol(error.to_string()));
        match body {
            Ok(body) => match tokio::time::timeout(
                QUERY_TIMEOUT,
                self.conn
                    .route_unary_reply(&route.handle, body, QUERY_TIMEOUT),
            )
            .await
            {
                Ok(result) => decode(result),
                Err(_) => Err(PrivateContentError::Unanswered(format!(
                    "no reply within {QUERY_TIMEOUT:?}"
                ))),
            },
            Err(error) => Err(error),
        }
    }
}

/// Longest head a successful `image.resolve` reply may carry. The head is three small members
/// (`content_type`, `sha256`, `length`); anything larger is not the published shape.
const MAX_RESOLVE_HEAD_LEN: usize = 4 * 1024;

/// The closed head of a successful binary `image.resolve` reply: the content type, the lowercase
/// hex SHA-256 of the bytes after the head, and their count in bytes.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResolveHead {
    content_type: String,
    sha256: String,
    length: u64,
}

/// Decode a binary `image.resolve` reply body: a `u32` big-endian head length, the head as
/// JSON, then the image's own encoded bytes. Length and digest are checked first: only bytes
/// that match the head reach the inline image checks. A JSON refusal body is Cerebellum's
/// refusal, and anything else that is not a well-formed success frame is malformed; both
/// refuse the same way, so no reply tells a caller which handle state it hit.
fn decode_image(bytes: &[u8]) -> Result<ResolvedImage, ImageResolveError> {
    let unavailable = ImageResolveError::Unavailable;
    let head_len = bytes
        .get(..4)
        .and_then(|prefix| <[u8; 4]>::try_from(prefix).ok())
        .map(u32::from_be_bytes)
        .filter(|len| (*len as usize) <= MAX_RESOLVE_HEAD_LEN)
        .ok_or(unavailable)? as usize;
    let rest = bytes.get(4..).ok_or(unavailable)?;
    let (head, image) = rest.split_at_checked(head_len).ok_or(unavailable)?;
    let head: ResolveHead = serde_json::from_slice(head).map_err(|_| unavailable)?;
    if head.length != image.len() as u64 || format!("{:x}", Sha256::digest(image)) != head.sha256 {
        return Err(unavailable);
    }
    Ok(ResolvedImage {
        content_type: head.content_type,
        bytes: image.to_vec(),
    })
}

/// Whether both identities name a session owned by a reserved module with a nonempty id, the
/// only owner cerebellum can name. [`StampedScope::of`] already refuses any other; this keeps
/// a caller that builds the identities itself to the same rule.
fn nameable(
    scope: &ScopeParent,
    parent_scope: Option<&ScopeParent>,
) -> Result<(), UnverifiableScope> {
    let reserved = |owner: &Principal| matches!(owner, Principal::Reserved { module_id } if !module_id.is_empty());
    if !reserved(&scope.owner) {
        return Err(UnverifiableScope::UnnameableOwner);
    }
    if parent_scope.is_some_and(|parent| !reserved(&parent.owner)) {
        return Err(UnverifiableScope::UnnameableParentOwner);
    }
    Ok(())
}

/// The method name `image.resolve` requests carry.
const IMAGE_RESOLVE: &str = "image.resolve";

/// One management request: the method, then its params. Struct serialization keeps that order
/// and the order of each params struct's fields; a JSON map would sort them instead.
#[derive(Serialize)]
struct Request<P> {
    method: &'static str,
    params: P,
}

/// The `private_content.query` body. `scope` and `parent_scope` are each the daemon's own
/// `{owner, ref, scope_epoch}` scope-parent shape; an absent parent is omitted, never sent as
/// `null` or as a bare ref.
fn request_body(
    scope: &ScopeParent,
    parent_scope: Option<&ScopeParent>,
) -> Result<Vec<u8>, serde_json::Error> {
    #[derive(Serialize)]
    struct Params<'a> {
        scope: &'a ScopeParent,
        #[serde(skip_serializing_if = "Option::is_none")]
        parent_scope: Option<&'a ScopeParent>,
    }
    serde_json::to_vec(&Request {
        method: PRIVATE_CONTENT_QUERY,
        params: Params {
            scope,
            parent_scope,
        },
    })
}

/// The `image.resolve` body: the handle, then the same scope identities as
/// [`request_body`].
fn image_request_body(
    handle: &str,
    scope: &ScopeParent,
    parent_scope: Option<&ScopeParent>,
) -> Result<Vec<u8>, serde_json::Error> {
    #[derive(Serialize)]
    struct Params<'a> {
        handle: &'a str,
        scope: &'a ScopeParent,
        #[serde(skip_serializing_if = "Option::is_none")]
        parent_scope: Option<&'a ScopeParent>,
    }
    serde_json::to_vec(&Request {
        method: IMAGE_RESOLVE,
        params: Params {
            handle,
            scope,
            parent_scope,
        },
    })
}

/// The diagnostic tokens of a refusal's detail (`reason_code` and `field`, when they are
/// strings), and nothing else: a refusal is logged, and the rest of its detail can carry context
/// and session data.
fn diagnostic_tokens(detail: &Value) -> Value {
    let mut safe = serde_json::Map::new();
    for key in ["reason_code", "field"] {
        if let Some(token) = detail.get(key).and_then(Value::as_str) {
            safe.insert(key.into(), json!(token));
        }
    }
    Value::Object(safe)
}

fn decode(
    reply: Result<Result<Vec<u8>, subc_protocol::ErrorBody>, ConnError>,
) -> Result<PrivateContent, PrivateContentError> {
    let bytes = match reply {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(error)) => {
            // A refusal frame's message and detail can carry context and session data, as a
            // refusal body can: keep only its code and the same diagnostic tokens.
            return Err(PrivateContentError::Refused {
                code: error.code,
                message: "request refused".into(),
                detail: error.detail.as_ref().map(diagnostic_tokens),
            });
        }
        Err(error) => return Err(PrivateContentError::from(error)),
    };
    let value: Value = serde_json::from_slice(&bytes).map_err(|_| {
        PrivateContentError::Protocol("invalid JSON; top-level keys unavailable".into())
    })?;
    if let Some(outcome) = value.get("outcome") {
        // Refusal bodies can carry context and session data. Keep only diagnostic tokens,
        // since this error is printed in a warning rather than returned as private content.
        let detail = value.get("detail").map(diagnostic_tokens);
        let code = outcome.as_str().unwrap_or("unknown_outcome");
        if code == "session_unverified" {
            return Err(PrivateContentError::SessionUnverified { detail });
        }
        return Err(PrivateContentError::Refused {
            code: code.into(),
            message: "request refused".into(),
            detail,
        });
    }
    let keys = value
        .as_object()
        .map(|object| object.keys().cloned().collect::<Vec<_>>());
    let result: Answer = serde_json::from_value(value).map_err(|_| {
        PrivateContentError::Protocol(format!("unexpected reply shape; top-level keys: {keys:?}"))
    })?;
    Ok(PrivateContent {
        marked: result.private_content,
        // Preserve Cerebellum's source order, rather than sorting token names alphabetically.
        sources: result
            .sources
            .iter()
            .map(|token| SourceKind::from_wire(token))
            .collect(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One binary `image.resolve` success body: the head JSON, then the image bytes.
    fn success_body(content_type: &str, image: &[u8]) -> Vec<u8> {
        let head = serde_json::to_vec(&serde_json::json!({
            "content_type": content_type,
            "length": image.len(),
            "sha256": format!("{:x}", Sha256::digest(image)),
        }))
        .unwrap();
        let mut body = (head.len() as u32).to_be_bytes().to_vec();
        body.extend_from_slice(&head);
        body.extend_from_slice(image);
        body
    }

    // Synthetic stamps for the wire cases: a prefrontal head, a program run linked under it
    // with its own ref and epoch, and a Basal flow sharing the head's ref and epoch.
    const HEAD_REF: &str = "0123456789abcdef0123456789abcdef";
    const CHILD_REF: &str = "fedcba9876543210fedcba9876543210";
    const HANDLE: &str = "ih0123456789abcdef0123456789abcdef";

    fn reserved(module_id: &str) -> BindPrincipal {
        BindPrincipal::Reserved {
            module_id: module_id.into(),
        }
    }

    fn stamp(owner: BindPrincipal, scope_ref: &str, scope_epoch: u64) -> BindScope {
        BindScope {
            scope: broca_protocol::SessionScope {
                owner,
                scope_ref: scope_ref.into(),
                scope_epoch,
                flow_id: None,
                sender: None,
                agent_id: None,
                run_id: None,
                agent_id_frozen: false,
            },
            kind: broca_protocol::ScopeKind::Head,
            parent: None,
            parent_state: None,
            owner_authorized: true,
        }
    }

    fn head_stamp() -> BindScope {
        stamp(reserved("prefrontal"), HEAD_REF, 1)
    }

    fn with_parent(
        mut bind: BindScope,
        parent: (BindPrincipal, &str, u64),
        state: Option<ParentState>,
    ) -> BindScope {
        bind.parent = Some(Box::new(broca_protocol::ScopeParent {
            owner: parent.0,
            scope_ref: parent.1.into(),
            scope_epoch: parent.2,
        }));
        bind.parent_state = state;
        bind
    }

    fn child_stamp() -> BindScope {
        let mut bind = with_parent(
            stamp(reserved("prefrontal"), CHILD_REF, 7),
            (reserved("prefrontal"), HEAD_REF, 1),
            Some(ParentState::Linked),
        );
        bind.kind = broca_protocol::ScopeKind::Ephemeral;
        bind.scope.run_id = Some("program-run".into());
        bind
    }

    fn flow_stamp() -> BindScope {
        // The stamp names a linked parent and an agent; a flow still names no parent.
        let mut bind = with_parent(
            stamp(reserved("basal"), HEAD_REF, 1),
            (reserved("prefrontal"), HEAD_REF, 1),
            Some(ParentState::Linked),
        );
        bind.scope.flow_id = Some("flow-1".into());
        bind.scope.agent_id = Some("agent-1".into());
        bind
    }

    fn wire_scope(module_id: &str, scope_ref: &str, scope_epoch: u64) -> ScopeParent {
        ScopeParent::new(
            Principal::Reserved {
                module_id: module_id.into(),
            },
            scope_ref,
            scope_epoch,
        )
    }

    /// The six request bodies for the synthetic cases, from the real serializers.
    fn wire_cases() -> Vec<(&'static str, Vec<u8>)> {
        let mut cases = Vec::new();
        for (name, bind) in [
            ("head", head_stamp()),
            ("linked-child", child_stamp()),
            ("flow", flow_stamp()),
        ] {
            let stamped = StampedScope::of(&bind).unwrap();
            cases.push((
                name,
                request_body(stamped.scope(), stamped.parent()).unwrap(),
            ));
            cases.push((
                name,
                image_request_body(HANDLE, stamped.scope(), stamped.parent()).unwrap(),
            ));
        }
        cases
    }

    /// Exact bytes of both management requests for a prefrontal head, a linked program run
    /// under it and a Basal flow sharing its ref and epoch. Each scope is the daemon's own
    /// `{owner, ref, scope_epoch}` shape; no bare `scope_ref` or `parent_scope_ref` is sent.
    #[test]
    fn both_requests_name_the_stamped_scope_and_linked_parent_byte_for_byte() {
        const HEAD: &str = r#"{"owner":{"kind":"reserved","module_id":"prefrontal"},"ref":"0123456789abcdef0123456789abcdef","scope_epoch":1}"#;
        const CHILD: &str = r#"{"owner":{"kind":"reserved","module_id":"prefrontal"},"ref":"fedcba9876543210fedcba9876543210","scope_epoch":7}"#;
        const FLOW: &str = r#"{"owner":{"kind":"reserved","module_id":"basal"},"ref":"0123456789abcdef0123456789abcdef","scope_epoch":1}"#;
        let query =
            |params: String| format!(r#"{{"method":"private_content.query","params":{params}}}"#);
        let resolve = |params: String| format!(r#"{{"method":"image.resolve","params":{params}}}"#);
        let expected = [
            query(format!(r#"{{"scope":{HEAD}}}"#)),
            resolve(format!(r#"{{"handle":"{HANDLE}","scope":{HEAD}}}"#)),
            query(format!(r#"{{"scope":{CHILD},"parent_scope":{HEAD}}}"#)),
            resolve(format!(
                r#"{{"handle":"{HANDLE}","scope":{CHILD},"parent_scope":{HEAD}}}"#
            )),
            query(format!(r#"{{"scope":{FLOW}}}"#)),
            resolve(format!(r#"{{"handle":"{HANDLE}","scope":{FLOW}}}"#)),
        ];
        let cases = wire_cases();
        assert_eq!(cases.len(), expected.len());
        for ((name, body), expected) in cases.iter().zip(expected) {
            assert_eq!(String::from_utf8_lossy(body), expected, "{name}");
            // Each scope object decodes as the daemon's own strict scope-parent shape.
            let value: Value = serde_json::from_slice(body).unwrap();
            for key in ["scope", "parent_scope"] {
                if let Some(scope) = value["params"].get(key) {
                    serde_json::from_value::<ScopeParent>(scope.clone()).unwrap();
                }
            }
            for key in ["scope_ref", "parent_scope_ref", "owner", "scope_epoch"] {
                assert!(value["params"].get(key).is_none(), "{name} sends {key}");
            }
        }
        // Peer verification copies of the same bytes, written only when asked for.
        if let Some(dir) = std::env::var_os("BROCA_PRIVATE_SCOPE_WIRE_DIR") {
            let dir = std::path::PathBuf::from(dir);
            std::fs::create_dir_all(&dir).unwrap();
            for (name, body) in &cases {
                let method = serde_json::from_slice::<Value>(body).unwrap()["method"]
                    .as_str()
                    .unwrap()
                    .to_owned();
                std::fs::write(dir.join(format!("{name}.{method}.json")), body).unwrap();
            }
        }
    }

    #[test]
    fn stamped_scope_keeps_each_identity_exactly_as_stamped() {
        let head = StampedScope::of(&head_stamp()).unwrap();
        assert_eq!(head.scope(), &wire_scope("prefrontal", HEAD_REF, 1));
        assert_eq!(head.parent(), None);

        let child = StampedScope::of(&child_stamp()).unwrap();
        assert_eq!(child.scope(), &wire_scope("prefrontal", CHILD_REF, 7));
        assert_eq!(child.parent(), Some(&wire_scope("prefrontal", HEAD_REF, 1)));

        // A flow and a head may share a ref and epoch; the owner tells them apart, and a flow
        // never names a parent, linked or not.
        let flow = StampedScope::of(&flow_stamp()).unwrap();
        assert_eq!(flow.scope(), &wire_scope("basal", HEAD_REF, 1));
        assert_eq!(flow.parent(), None);
        assert_ne!(flow.scope(), head.scope());

        // A parent link that is not `Linked` is not named.
        for state in [None, Some(ParentState::Pending), Some(ParentState::Ended)] {
            let mut bind = child_stamp();
            bind.parent_state = state;
            let stamped = StampedScope::of(&bind).unwrap();
            assert_eq!(stamped.parent(), None, "{state:?}");
            assert_eq!(stamped.scope(), child.scope());
        }

        // The owner is sent as presented: a renamed module's older id is not re-spelled.
        let renamed = StampedScope::of(&stamp(reserved("prefrontal-core"), HEAD_REF, 1)).unwrap();
        assert_eq!(renamed.scope(), &wire_scope("prefrontal-core", HEAD_REF, 1));

        // Owner, ref and epoch of both the scope and the parent each reach the request.
        for (bind, scope, parent) in [
            (
                with_parent(
                    stamp(reserved("other"), CHILD_REF, 7),
                    (reserved("prefrontal"), HEAD_REF, 1),
                    Some(ParentState::Linked),
                ),
                wire_scope("other", CHILD_REF, 7),
                wire_scope("prefrontal", HEAD_REF, 1),
            ),
            (
                with_parent(
                    stamp(reserved("prefrontal"), CHILD_REF, 8),
                    (reserved("basal"), HEAD_REF, 2),
                    Some(ParentState::Linked),
                ),
                wire_scope("prefrontal", CHILD_REF, 8),
                wire_scope("basal", HEAD_REF, 2),
            ),
        ] {
            let stamped = StampedScope::of(&bind).unwrap();
            assert_eq!(stamped.scope(), &scope);
            assert_eq!(stamped.parent(), Some(&parent));
        }
    }

    /// Epoch 0 is a valid epoch: it is named, never dropped or refused, for the scope and for a
    /// linked non-flow parent alike.
    #[test]
    fn epoch_zero_is_sent_as_a_present_epoch() {
        let bind = with_parent(
            stamp(reserved("prefrontal"), CHILD_REF, 0),
            (reserved("prefrontal"), HEAD_REF, 0),
            Some(ParentState::Linked),
        );
        let stamped = StampedScope::of(&bind).unwrap();
        assert_eq!(stamped.scope(), &wire_scope("prefrontal", CHILD_REF, 0));
        assert_eq!(
            stamped.parent(),
            Some(&wire_scope("prefrontal", HEAD_REF, 0))
        );
        const CHILD: &str = r#"{"owner":{"kind":"reserved","module_id":"prefrontal"},"ref":"fedcba9876543210fedcba9876543210","scope_epoch":0}"#;
        const HEAD: &str = r#"{"owner":{"kind":"reserved","module_id":"prefrontal"},"ref":"0123456789abcdef0123456789abcdef","scope_epoch":0}"#;
        assert_eq!(
            String::from_utf8(request_body(stamped.scope(), stamped.parent()).unwrap()).unwrap(),
            format!(
                r#"{{"method":"private_content.query","params":{{"scope":{CHILD},"parent_scope":{HEAD}}}}}"#
            )
        );
        assert_eq!(
            String::from_utf8(
                image_request_body(HANDLE, stamped.scope(), stamped.parent()).unwrap()
            )
            .unwrap(),
            format!(
                r#"{{"method":"image.resolve","params":{{"handle":"{HANDLE}","scope":{CHILD},"parent_scope":{HEAD}}}}}"#
            )
        );
        // A head at epoch 0 with no parent names its epoch too.
        let head = StampedScope::of(&stamp(reserved("prefrontal"), HEAD_REF, 0)).unwrap();
        assert_eq!(
            String::from_utf8(request_body(head.scope(), head.parent()).unwrap()).unwrap(),
            format!(r#"{{"method":"private_content.query","params":{{"scope":{HEAD}}}}}"#)
        );
    }

    #[test]
    fn unverifiable_stamps_are_refused_by_reason() {
        let unknown = || BindPrincipal::Unknown(json!({"kind": "operator", "id": "x"}));
        let linked_to = |owner: BindPrincipal, scope_ref: &str, epoch: u64| {
            with_parent(
                stamp(reserved("prefrontal"), CHILD_REF, 7),
                (owner, scope_ref, epoch),
                Some(ParentState::Linked),
            )
        };
        let mut linked_without_parent = child_stamp();
        linked_without_parent.parent = None;
        for (bind, reason) in [
            (
                stamp(unknown(), HEAD_REF, 1),
                UnverifiableScope::UnnameableOwner,
            ),
            (
                stamp(reserved(""), HEAD_REF, 1),
                UnverifiableScope::UnnameableOwner,
            ),
            // Valid principals, but never a session owner.
            (
                stamp(BindPrincipal::Direct, HEAD_REF, 1),
                UnverifiableScope::UnnameableOwner,
            ),
            (
                stamp(BindPrincipal::Unverified, HEAD_REF, 1),
                UnverifiableScope::UnnameableOwner,
            ),
            (
                stamp(reserved("prefrontal"), "", 1),
                UnverifiableScope::EmptyRef,
            ),
            (
                linked_without_parent,
                UnverifiableScope::LinkedWithoutParent,
            ),
            (
                linked_to(unknown(), HEAD_REF, 1),
                UnverifiableScope::UnnameableParentOwner,
            ),
            (
                linked_to(reserved(""), HEAD_REF, 1),
                UnverifiableScope::UnnameableParentOwner,
            ),
            (
                linked_to(BindPrincipal::Direct, HEAD_REF, 1),
                UnverifiableScope::UnnameableParentOwner,
            ),
            (
                linked_to(BindPrincipal::Unverified, HEAD_REF, 1),
                UnverifiableScope::UnnameableParentOwner,
            ),
            (
                linked_to(reserved("prefrontal"), "", 1),
                UnverifiableScope::EmptyParentRef,
            ),
            (
                linked_to(reserved("prefrontal"), CHILD_REF, 7),
                UnverifiableScope::ParentIsSelf,
            ),
        ] {
            assert_eq!(StampedScope::of(&bind), Err(reason));
        }
        // An unnameable parent owner on a link that is not `Linked`, or on a flow, is never
        // named, so it does not make the scope unverifiable.
        for owner in [unknown(), BindPrincipal::Direct, BindPrincipal::Unverified] {
            let mut pending = linked_to(owner.clone(), HEAD_REF, 1);
            pending.parent_state = Some(ParentState::Pending);
            assert!(StampedScope::of(&pending).unwrap().parent().is_none());
            let mut flow = linked_to(owner, HEAD_REF, 1);
            flow.scope.flow_id = Some("flow-1".into());
            assert!(StampedScope::of(&flow).unwrap().parent().is_none());
        }
    }

    /// Accept the route open the client sends to cerebellum's management surface.
    async fn accept_route_open(
        module: &mut crate::connection::InProcessModuleEnd,
        route: &crate::connection::RouteHandle,
    ) {
        let open = module.next_request().await;
        let control: subc_control::ClientControlRequest =
            serde_json::from_slice(&open.body).unwrap();
        let subc_control::ClientControlRequest::RouteOpen { target, .. } = control else {
            panic!("not a route open")
        };
        assert_eq!(
            target,
            subc_protocol::RouteTarget::ManagementSurface {
                module_id: "cerebellum".into()
            }
        );
        assert!(module.reply(
            &open,
            serde_json::to_vec(&subc_control::ClientControlResponse::RouteOpen {
                route_channel: route.channel,
                route_epoch: route.epoch,
                request_window: None,
                watch_window: None,
            })
            .unwrap()
        ));
    }

    /// The caller stops waiting while Cerebellum still works on its answer. The connection is
    /// Model Runner's own and lives on, so the route has to be closed without it.
    #[tokio::test]
    async fn a_question_given_up_closes_its_route() {
        let head = wire_scope("prefrontal", HEAD_REF, 1);
        for image in [false, true] {
            let (conn, route, mut module) = SubcConnection::in_process_for_test(5, 3);
            let client = PrivateContentClient::new(
                Arc::new(conn),
                BindIdentity::new("project", "test", "given-up"),
            );
            {
                let asking = async {
                    if image {
                        drop(client.resolve_image(HANDLE, &head, None).await);
                    } else {
                        drop(client.query(&head, None).await);
                    }
                };
                tokio::select! {
                    () = asking => panic!("no answer was given yet"),
                    () = async {
                        accept_route_open(&mut module, &route).await;
                        module.next_request().await;
                    } => {}
                }
            }
            let closed = tokio::time::timeout(
                broca_test_support::EVENT_HANG_GUARD,
                module.next_closed_route(),
            )
            .await
            .unwrap_or_else(|_| panic!("the route stays open (image: {image})"));
            assert_eq!(closed, route.channel);
        }
    }

    /// Whether the client sent another request after the one answered.
    fn sent_another_request(module: &mut crate::connection::InProcessModuleEnd) -> bool {
        module
            .take_written_for_test()
            .iter()
            .any(|frame| frame.header.ty == subc_protocol::FrameType::Request)
    }

    #[tokio::test(start_paused = true)]
    async fn image_resolve_sends_the_stamped_scopes_once() {
        for bind in [head_stamp(), child_stamp(), flow_stamp()] {
            let stamped = StampedScope::of(&bind).unwrap();
            let expected = image_request_body(HANDLE, stamped.scope(), stamped.parent()).unwrap();
            for answer in ["success", "refused"] {
                let (conn, route, mut module) = SubcConnection::in_process_for_test(5, 3);
                let client = PrivateContentClient::new(
                    Arc::new(conn),
                    BindIdentity::new("project", "test", "images"),
                );
                let (reply, ()) = tokio::join!(
                    client.resolve_image(HANDLE, stamped.scope(), stamped.parent()),
                    async {
                        accept_route_open(&mut module, &route).await;
                        let request = module.next_request().await;
                        assert_eq!(request.body, expected);
                        if answer == "success" {
                            assert!(module.reply(&request, success_body("image/png", b"abc")));
                        } else {
                            // What an older Cerebellum answers a request shape it does not know.
                            assert!(module.reply(&request, CEREBELLUM_REFUSAL.to_vec()));
                        }
                    }
                );
                if answer == "success" {
                    let reply = reply.unwrap();
                    assert_eq!(reply.content_type, "image/png");
                    assert_eq!(reply.bytes, b"abc");
                } else {
                    assert_eq!(reply, Err(ImageResolveError::Unavailable));
                }
                assert!(!sent_another_request(&mut module), "no retry");
            }
        }
    }

    /// A direct or unverified owner, of the scope or of its parent, is never named: neither
    /// client call opens a route, a question is not answered and no image bytes come back.
    #[tokio::test(start_paused = true)]
    async fn unnameable_owners_open_no_route() {
        let head = wire_scope("prefrontal", HEAD_REF, 1);
        for owner in [Principal::Direct, Principal::Unverified] {
            let other = ScopeParent::new(owner, CHILD_REF, 7);
            for (scope, parent, reason) in [
                (&other, None, UnverifiableScope::UnnameableOwner),
                (
                    &head,
                    Some(&other),
                    UnverifiableScope::UnnameableParentOwner,
                ),
            ] {
                let (conn, _route, mut module) = SubcConnection::in_process_for_test(5, 3);
                let client = PrivateContentClient::new(
                    Arc::new(conn),
                    BindIdentity::new("project", "test", "privacy"),
                );
                assert_eq!(
                    client.query(scope, parent).await,
                    Err(PrivateContentError::Unnameable(reason))
                );
                assert_eq!(
                    client.resolve_image(HANDLE, scope, parent).await,
                    Err(ImageResolveError::Unavailable)
                );
                assert!(module.take_written_for_test().is_empty(), "no frame sent");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn query_sends_the_stamped_scopes_once_and_an_old_cerebellums_refusal_is_no_answer() {
        for bind in [head_stamp(), child_stamp(), flow_stamp()] {
            let stamped = StampedScope::of(&bind).unwrap();
            let expected = request_body(stamped.scope(), stamped.parent()).unwrap();
            for answer in [CEREBELLUM_UNMARKED, CEREBELLUM_REFUSAL] {
                let (conn, route, mut module) = SubcConnection::in_process_for_test(5, 3);
                let client = PrivateContentClient::new(
                    Arc::new(conn),
                    BindIdentity::new("project", "test", "privacy"),
                );
                let (reply, ()) =
                    tokio::join!(client.query(stamped.scope(), stamped.parent()), async {
                        accept_route_open(&mut module, &route).await;
                        let request = module.next_request().await;
                        assert_eq!(request.body, expected);
                        assert!(module.reply(&request, answer.to_vec()));
                    });
                if answer == CEREBELLUM_UNMARKED {
                    assert_eq!(reply.unwrap(), PrivateContent::unmarked());
                } else {
                    assert_eq!(reply.unwrap_err().code(), Some("invalid_request"));
                }
                assert!(!sent_another_request(&mut module), "no retry");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn image_resolve_refusal_timeout_and_malformed_shape_are_distinct() {
        for case in [
            "refused",
            "outcome",
            "invalid",
            "too_large",
            "timeout",
            "route",
        ] {
            let (conn, route, mut module) = SubcConnection::in_process_for_test(5, 3);
            let client = PrivateContentClient::new(
                Arc::new(conn),
                BindIdentity::new("project", "test", "images"),
            );
            let scope = wire_scope("prefrontal", HEAD_REF, 1);
            let (reply, ()) = tokio::join!(client.resolve_image("handle", &scope, None), async {
                let open = module.next_request().await;
                if case == "route" {
                    assert!(module.refuse(&open, "module_unavailable"));
                    return;
                }
                assert!(module.reply(
                    &open,
                    serde_json::to_vec(&subc_control::ClientControlResponse::RouteOpen {
                        route_channel: route.channel,
                        route_epoch: route.epoch,
                        request_window: None,
                        watch_window: None,
                    })
                    .unwrap()
                ));
                let request = module.next_request().await;
                match case {
                    "refused" => {
                        assert!(module.refuse(&request, "image_unavailable"));
                    }
                    "outcome" => {
                        assert!(module.reply(&request, br#"{"outcome":"unavailable"}"#.to_vec()));
                    }
                    // A truncated frame, a wrong length or digest, an oversized head and an
                    // unknown head field are all malformed success frames, refused as an
                    // unavailable handle rather than retried as the same image.
                    "invalid" => {
                        assert!(
                            module.reply(&request, success_body("image/png", b"abc")[..8].to_vec())
                        );
                    }
                    // What the daemon sends in place of a reply too large to deliver.
                    "too_large" => {
                        assert!(module.refuse(&request, "frame_too_large"));
                    }
                    "timeout" => tokio::time::advance(QUERY_TIMEOUT + Duration::from_secs(1)).await,
                    _ => unreachable!(),
                }
            });
            let expected = match case {
                "refused" | "outcome" | "invalid" => ImageResolveError::Unavailable,
                "too_large" => ImageResolveError::TooLarge,
                _ => ImageResolveError::SourceUnavailable,
            };
            assert!(matches!(reply, Err(error) if error == expected), "{case}");
        }
    }

    // Cerebellum's image-resolve-v2 and private-content-query-v2 vectors (commit 400f1f4e3),
    // copied byte for byte as fixtures beside this crate, plus the superseded image-resolve-v1
    // cases kept as request shapes broca must never send. The pins test below checks every file
    // against its directory's SHA256SUMS before anything is decoded.
    fn vector(dir: &str, name: &str) -> Vec<u8> {
        std::fs::read(format!(
            "{}/tests/fixtures/{dir}/{name}",
            env!("CARGO_MANIFEST_DIR")
        ))
        .unwrap()
    }

    fn image_vector(name: &str) -> Vec<u8> {
        vector("image-resolve-v2", name)
    }

    fn vector_case(dir: &str, name: &str) -> Value {
        serde_json::from_slice(&vector(dir, name)).unwrap()
    }

    /// One side of a pinned exchange (`request` or `reply`): its exact body bytes, checked
    /// against the pinned body length.
    fn vector_body(case: &Value, side: &str) -> Vec<u8> {
        let body = case[side]["body_utf8"]
            .as_str()
            .unwrap()
            .as_bytes()
            .to_vec();
        assert_eq!(
            body.len() as u64,
            case[side]["body_length"].as_u64().unwrap()
        );
        body
    }

    fn image_vector_body(name: &str) -> Vec<u8> {
        // Each JSON case pins the reply body as `body_utf8`; `success.bin` is the body itself.
        if name.ends_with(".bin") {
            return image_vector(name);
        }
        vector_body(&vector_case("image-resolve-v2", name), "reply")
    }

    #[test]
    fn image_resolve_fixtures_match_their_shasums() {
        for (dir, files) in [
            ("image-resolve-v2", 4),
            ("private-content-query-v2", 4),
            ("image-resolve-v1", 3),
        ] {
            let pins = String::from_utf8(vector(dir, "SHA256SUMS")).unwrap();
            let mut checked = 0;
            for line in pins.lines() {
                let (digest, name) = line.split_once("  ").unwrap();
                assert_eq!(
                    format!("{:x}", Sha256::digest(vector(dir, name))),
                    digest,
                    "{dir}/{name}"
                );
                checked += 1;
            }
            assert_eq!(checked, files, "{dir}");
        }
    }

    /// The scope each v2 vector's request names, as a daemon stamp broca would hold.
    fn vector_stamp(owner: &str, scope_ref: &str) -> BindScope {
        stamp(reserved(owner), scope_ref, 1)
    }

    /// A Basal flow stamp that also names a linked parent and an agent, neither of which a
    /// request may carry.
    fn vector_flow_stamp(scope_ref: &str) -> BindScope {
        let mut bind = with_parent(
            vector_stamp("basal", scope_ref),
            (reserved("prefrontal"), "test-session", 1),
            Some(ParentState::Linked),
        );
        bind.scope.flow_id = Some("flow-1".into());
        bind.scope.agent_id = Some("agent-1".into());
        bind
    }

    /// The request body broca serializes for `bind`: an `image.resolve` for the vectors'
    /// handle when `image`, else a `private_content.query`.
    fn sent(bind: &BindScope, image: bool) -> Vec<u8> {
        let stamped = StampedScope::of(bind).unwrap();
        if image {
            image_request_body(HANDLE, stamped.scope(), stamped.parent()).unwrap()
        } else {
            request_body(stamped.scope(), stamped.parent()).unwrap()
        }
    }

    /// Every v2 request broca can produce is byte for byte the request Cerebellum pinned. The
    /// `unknown-field` requests carry an extra `owner` broca never sends; without it they are
    /// broca's own request for the same scope.
    #[test]
    fn v2_request_vectors_are_the_bytes_broca_sends() {
        for (dir, name, bind, image) in [
            (
                "image-resolve-v2",
                "success.json",
                vector_stamp("prefrontal", "vector-head"),
                true,
            ),
            (
                "image-resolve-v2",
                "image-unavailable.json",
                vector_stamp("prefrontal", "another-conversation"),
                true,
            ),
            (
                "private-content-query-v2",
                "success-marked.json",
                vector_stamp("prefrontal", "test-session"),
                false,
            ),
            (
                "private-content-query-v2",
                "success-unmarked.json",
                vector_flow_stamp("flow/installation/first"),
                false,
            ),
            (
                "private-content-query-v2",
                "unknown-owner.json",
                vector_stamp("basal", "test-session"),
                false,
            ),
        ] {
            let case = vector_case(dir, name);
            assert_eq!(
                String::from_utf8(sent(&bind, image)).unwrap(),
                String::from_utf8(vector_body(&case, "request")).unwrap(),
                "{dir}/{name}"
            );
        }
        for (dir, image) in [
            ("image-resolve-v2", true),
            ("private-content-query-v2", false),
        ] {
            let case = vector_case(dir, "unknown-field.json");
            let mut pinned: Value = serde_json::from_slice(&vector_body(&case, "request")).unwrap();
            assert_eq!(
                pinned["params"].as_object_mut().unwrap().remove("owner"),
                Some(json!("reserved:broca"))
            );
            let scope_ref = if image { "vector-head" } else { "test-session" };
            let ours: Value =
                serde_json::from_slice(&sent(&vector_stamp("prefrontal", scope_ref), image))
                    .unwrap();
            assert_eq!(ours, pinned, "{dir}");
        }
    }

    /// The superseded v1 request shapes name a bare `scope_ref`; broca's request for the same
    /// scope is never one of them.
    #[test]
    fn v1_request_shapes_are_never_sent() {
        for name in [
            "success.json",
            "image-unavailable.json",
            "unknown-field.json",
        ] {
            let case = vector_case("image-resolve-v1", name);
            let v1 = vector_body(&case, "request");
            let v1_params = serde_json::from_slice::<Value>(&v1).unwrap()["params"].clone();
            let scope_ref = v1_params["scope_ref"].as_str().unwrap();
            assert!(v1_params.get("scope").is_none(), "{name}");
            let ours = sent(&vector_stamp("prefrontal", scope_ref), true);
            assert_ne!(ours, v1, "{name}");
            let ours: Value = serde_json::from_slice(&ours).unwrap();
            assert!(ours["params"].get("scope_ref").is_none(), "{name}");
            assert_eq!(ours["params"]["scope"]["ref"], scope_ref, "{name}");
        }
    }

    /// Each v2 exchange through the real client: the request frame's body is the pinned
    /// request, and the pinned reply decodes to the answer the vector names. Another owner at
    /// a marked head's ref and epoch is answered with all three sources.
    #[tokio::test(start_paused = true)]
    async fn v2_query_exchanges_round_trip_through_the_client() {
        let marked_by = |sources: Vec<SourceKind>| PrivateContent {
            marked: true,
            sources,
        };
        for (name, bind, request_from, expected) in [
            (
                "success-marked.json",
                vector_stamp("prefrontal", "test-session"),
                "success-marked.json",
                Ok(marked_by(vec![SourceKind::SignedInSite])),
            ),
            (
                "success-unmarked.json",
                vector_flow_stamp("flow/installation/first"),
                "success-unmarked.json",
                Ok(PrivateContent::unmarked()),
            ),
            (
                "unknown-owner.json",
                vector_stamp("basal", "test-session"),
                "unknown-owner.json",
                Ok(marked_by(vec![
                    SourceKind::PersonBrowser,
                    SourceKind::DesktopApp,
                    SourceKind::SignedInSite,
                ])),
            ),
            // The refusal of a request broca cannot send, answered to one it does.
            (
                "unknown-field.json",
                vector_stamp("prefrontal", "test-session"),
                "success-marked.json",
                Err("invalid_request"),
            ),
        ] {
            let case = vector_case("private-content-query-v2", name);
            let pinned_request = vector_body(
                &vector_case("private-content-query-v2", request_from),
                "request",
            );
            let stamped = StampedScope::of(&bind).unwrap();
            let (conn, route, mut module) = SubcConnection::in_process_for_test(5, 3);
            let client = PrivateContentClient::new(
                Arc::new(conn),
                BindIdentity::new("project", "test", "privacy"),
            );
            let (reply, ()) =
                tokio::join!(client.query(stamped.scope(), stamped.parent()), async {
                    accept_route_open(&mut module, &route).await;
                    let request = module.next_request().await;
                    assert_eq!(request.body, pinned_request, "{name}");
                    assert!(module.reply(&request, vector_body(&case, "reply")));
                });
            match expected {
                Ok(answer) => assert_eq!(reply.unwrap(), answer, "{name}"),
                Err(code) => assert_eq!(reply.unwrap_err().code(), Some(code), "{name}"),
            }
            assert!(!sent_another_request(&mut module), "no retry");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn v2_image_exchanges_round_trip_through_the_client() {
        for (name, scope_ref, request_from) in [
            ("success.json", "vector-head", "success.json"),
            (
                "image-unavailable.json",
                "another-conversation",
                "image-unavailable.json",
            ),
            ("unknown-field.json", "vector-head", "success.json"),
        ] {
            let case = vector_case("image-resolve-v2", name);
            let pinned_request =
                vector_body(&vector_case("image-resolve-v2", request_from), "request");
            let reply_body = if name == "success.json" {
                image_vector("success.bin")
            } else {
                vector_body(&case, "reply")
            };
            let stamped = StampedScope::of(&vector_stamp("prefrontal", scope_ref)).unwrap();
            let (conn, route, mut module) = SubcConnection::in_process_for_test(5, 3);
            let client = PrivateContentClient::new(
                Arc::new(conn),
                BindIdentity::new("project", "test", "images"),
            );
            let (reply, ()) = tokio::join!(
                client.resolve_image(HANDLE, stamped.scope(), stamped.parent()),
                async {
                    accept_route_open(&mut module, &route).await;
                    let request = module.next_request().await;
                    assert_eq!(request.body, pinned_request, "{name}");
                    assert!(module.reply(&request, reply_body));
                }
            );
            if name == "success.json" {
                let image = reply.unwrap();
                assert_eq!(image.content_type, "image/png");
                assert_eq!(image.bytes.len(), 16);
            } else {
                // A refusal releases no image bytes.
                assert_eq!(reply, Err(ImageResolveError::Unavailable), "{name}");
            }
            assert!(!sent_another_request(&mut module), "no retry");
        }
    }

    #[test]
    fn image_resolve_success_vector_decodes_with_matching_digest() {
        // The issuer hands out a handle only for an image of at most this many bytes, so the
        // resolve reply fits in one daemon frame; pin the published value here.
        assert_eq!(
            cortexkit_model_batch::image::MAX_REFERENCE_IMAGE_BYTES,
            4_128_768
        );
        let case: Value = serde_json::from_slice(&image_vector("success.json")).unwrap();
        let body = image_vector("success.bin");
        assert_eq!(
            body.len(),
            case["reply"]["body_length"].as_u64().unwrap() as usize
        );
        assert_eq!(
            format!("{:x}", Sha256::digest(&body)),
            case["reply"]["body_sha256"].as_str().unwrap()
        );
        let image = decode_image(&body).unwrap();
        assert_eq!(image.content_type, "image/png");
        assert!(
            (image.bytes.len() as u64)
                <= cortexkit_model_batch::image::MAX_REFERENCE_IMAGE_BYTES as u64
        );
        let head: Value = serde_json::from_slice(
            &body[4..4 + u32::from_be_bytes(body[..4].try_into().unwrap()) as usize],
        )
        .unwrap();
        assert_eq!(head["content_type"].as_str().unwrap(), image.content_type);
        assert_eq!(head["length"].as_u64().unwrap(), image.bytes.len() as u64);
        assert_eq!(
            head["sha256"].as_str().unwrap(),
            format!("{:x}", Sha256::digest(&image.bytes))
        );
    }

    #[test]
    fn image_resolve_corruptions_are_unavailable() {
        let body = image_vector("success.bin");
        let head_len = u32::from_be_bytes(body[..4].try_into().unwrap()) as usize;
        let head: Value = serde_json::from_slice(&body[4..4 + head_len]).unwrap();
        let image = &body[4 + head_len..];
        let head_with = |head: Value| {
            let head = serde_json::to_vec(&head).unwrap();
            let mut framed = (head.len() as u32).to_be_bytes().to_vec();
            framed.extend_from_slice(&head);
            framed.extend_from_slice(image);
            framed
        };
        let mut wrong_length = head.clone();
        wrong_length["length"] = ((image.len() + 1) as u64).into();
        let mut wrong_digest = head.clone();
        wrong_digest["sha256"] = "0".repeat(64).into();
        let mut unknown_field = head.clone();
        unknown_field["unknown"] = "field".into();
        let mut oversized = vec![0x00, 0x00, 0x10, 0x01];
        oversized.extend_from_slice(&body[4..]);
        for (what, framed) in [
            ("truncated", body[..body.len() - 1].to_vec()),
            ("cut head", body[..10].to_vec()),
            ("wrong length", head_with(wrong_length)),
            ("wrong digest", head_with(wrong_digest)),
            ("unknown head field", head_with(unknown_field)),
            ("oversized head", oversized),
            ("not a frame", b"not a frame".to_vec()),
        ] {
            assert!(
                matches!(decode_image(&framed), Err(ImageResolveError::Unavailable)),
                "{what}"
            );
        }
    }

    #[test]
    fn image_resolve_refusal_vector_is_unavailable() {
        assert!(matches!(
            decode_image(&image_vector_body("image-unavailable.json")),
            Err(ImageResolveError::Unavailable)
        ));
    }

    #[test]
    fn image_resolve_unknown_field_vector_is_refused() {
        // A malformed request is refused with `invalid_request`; from the host's side that is
        // Cerebellum's refusal, answered `image_unavailable` like any other.
        assert!(matches!(
            decode_image(&image_vector_body("unknown-field.json")),
            Err(ImageResolveError::Unavailable)
        ));
    }

    // The reply bodies of Cerebellum's private-content-query-v2 vectors (commit 400f1f4e3,
    // tests/fixtures/private-content-query-v2), unchanged from v1. The test below checks each
    // against its vector.
    const CEREBELLUM_MARKED: &[u8] = br#"{"private_content":true,"sources":["signed_in_site"]}"#;
    const CEREBELLUM_UNMARKED: &[u8] = br#"{"private_content":false,"sources":[]}"#;
    const CEREBELLUM_REFUSAL: &[u8] = br#"{"context":null,"detail":{"field":"owner","reason_code":"unknown_field"},"outcome":"invalid_request","session":null}"#;

    #[test]
    fn cerebellum_bare_success_fixtures_decode() {
        for (name, body) in [
            ("success-marked.json", CEREBELLUM_MARKED),
            ("success-unmarked.json", CEREBELLUM_UNMARKED),
            ("unknown-field.json", CEREBELLUM_REFUSAL),
        ] {
            let case = vector_case("private-content-query-v2", name);
            assert_eq!(vector_body(&case, "reply"), body, "{name}");
        }
        assert_eq!(CEREBELLUM_MARKED.len(), 53);
        assert_eq!(CEREBELLUM_UNMARKED.len(), 38);
        let marked = decode(Ok(Ok(CEREBELLUM_MARKED.to_vec()))).unwrap();
        assert!(marked.marked);
        assert_eq!(marked.sources, vec![SourceKind::SignedInSite]);
        assert_eq!(
            decode(Ok(Ok(CEREBELLUM_UNMARKED.to_vec()))).unwrap(),
            PrivateContent::unmarked()
        );
    }

    #[test]
    fn answers_decode_marks_and_keep_unknown_sources() {
        let answer = decode(Ok(Ok(serde_json::to_vec(&json!({
            "private_content": true, "sources": ["person_browser", "desktop_app", "signed_in_site", "future_kind"]
        }))
        .unwrap())))
        .unwrap();
        assert!(answer.marked);
        assert_eq!(
            answer.sources,
            vec![
                SourceKind::PersonBrowser,
                SourceKind::DesktopApp,
                SourceKind::SignedInSite,
                SourceKind::Other("future_kind".into())
            ]
        );
    }

    #[test]
    fn cerebellum_refusal_names_only_diagnostic_tokens() {
        assert_eq!(CEREBELLUM_REFUSAL.len(), 116);
        let error = decode(Ok(Ok(CEREBELLUM_REFUSAL.to_vec()))).unwrap_err();
        assert_eq!(error.code(), Some("invalid_request"));
        assert!(error.to_string().contains("unknown_field"));
        assert!(error.to_string().contains("owner"));
        let error = decode(Ok(Ok(br#"{"outcome":"invalid_request","context":"PRIVATE_CONTEXT","session":"PRIVATE_SESSION","detail":{"field":"scope_ref","message":"PRIVATE_DETAIL"}}"#.to_vec()))).unwrap_err();
        assert!(error.to_string().contains("scope_ref"));
        assert!(!error.to_string().contains("PRIVATE_"));
    }

    #[test]
    fn cerebellum_session_unverified_is_not_an_ordinary_refusal() {
        for (body, expected_detail) in [
            (br#"{"outcome":"session_unverified","context":null,"session":null,"detail":{"retry":true}}"#.as_slice(), Some(json!({}))),
            (br#"{"outcome":"session_unverified","context":"PRIVATE_CONTEXT","session":"PRIVATE_SESSION","detail":{"retry":false,"reason_code":"unknown_session","message":"PRIVATE_DETAIL"}}"#, Some(json!({"reason_code":"unknown_session"}))),
            (br#"{"outcome":"session_unverified"}"#, None),
        ] {
            let error = decode(Ok(Ok(body.to_vec()))).unwrap_err();
            assert_eq!(error.code(), Some("session_unverified"));
            assert!(!error.to_string().contains("PRIVATE_"));
            assert_eq!(
                error,
                PrivateContentError::SessionUnverified { detail: expected_detail }
            );
        }

        let body = br#"{"outcome":"unavailable","detail":{"retry":true}}"#;
        let error = decode(Ok(Ok(body.to_vec()))).unwrap_err();
        assert!(
            matches!(error, PrivateContentError::Refused { code, .. } if code == "unavailable")
        );

        let error = decode(Ok(Err(subc_protocol::ErrorBody::new(
            "session_unverified",
            "not a private-content outcome body",
        ))))
        .unwrap_err();
        assert!(
            matches!(error, PrivateContentError::Refused { code, .. } if code == "session_unverified")
        );
    }

    #[test]
    fn protocol_errors_name_keys_without_values() {
        for bytes in [
            br#"{"result":{"private_content":false},"secret":"PRIVATE_VALUE"}"#.as_slice(),
            br#"{"private_content":"PRIVATE_VALUE","sources":[]}"#,
            br#"{"private_content":false}"#,
            br#"["PRIVATE_VALUE"]"#,
            b"not JSON PRIVATE_VALUE",
        ] {
            let error = decode(Ok(Ok(bytes.to_vec()))).unwrap_err();
            assert!(matches!(error, PrivateContentError::Protocol(_)));
            let diagnostic = error.to_string();
            assert!(diagnostic.contains("top-level keys"));
            assert!(!diagnostic.contains("PRIVATE_VALUE"));
        }
        let error = decode(Ok(Ok(br#"{"unexpected":"PRIVATE_VALUE"}"#.to_vec()))).unwrap_err();
        assert!(error.to_string().contains("unexpected"));
    }

    #[test]
    fn a_refusal_is_not_an_unmarked_answer() {
        let error = decode(Ok(Err(subc_protocol::ErrorBody::new(
            "private_content_unavailable",
            "cerebellum cannot tell",
        ))))
        .unwrap_err();
        assert_eq!(error.code(), Some("private_content_unavailable"));
    }

    /// A typed refusal frame can carry context or session data in its message and detail, as a
    /// JSON refusal body can. Its display is logged, so it keeps only the same diagnostic tokens.
    #[test]
    fn a_refusal_frame_names_only_diagnostic_tokens() {
        let error = decode(Ok(Err(subc_protocol::ErrorBody::new(
            "invalid_request",
            "PRIVATE_MESSAGE",
        )
        .with_detail(json!({
            "field": "scope_ref",
            "reason_code": "unknown_field",
            "context": "PRIVATE_CONTEXT",
        })))))
        .unwrap_err();
        assert_eq!(error.code(), Some("invalid_request"));
        let diagnostic = error.to_string();
        assert!(diagnostic.contains("scope_ref"), "{diagnostic}");
        assert!(diagnostic.contains("unknown_field"), "{diagnostic}");
        assert!(!diagnostic.contains("PRIVATE_"), "{diagnostic}");
    }
}
