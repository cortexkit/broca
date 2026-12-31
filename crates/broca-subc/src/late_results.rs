//! The consumer half of the tool-provider `late_results` feed.
//!
//! broca is the custodian of every call it dispatches: it holds the call's `call_key`, so a
//! provider settles that call later and broca pulls the entry. The provider never pushes. Each
//! entry is served only to the connection whose verified principal is its custodian, so a feed
//! belongs to one (provider module, broca's principal) pair, with one cursor and one ack stream.
//!
//! This module is only the wire: one unscoped route per provider module, the two operations, and
//! the typed decoding of their replies. Which entry is delivered, acked or retried is decided by
//! the intake that drives it.

use std::{sync::Arc, time::Duration};

use broca_protocol::BindIdentity;
use cortexkit_role_tool_provider::late_results::{
    AckRequest, Cursor, LateResultsReply, LateResultsRequest,
};
use serde::Serialize;
use subc_protocol::{error_codes::SCOPE_NOT_LIVE, ErrorBody};

use crate::connection::{
    never_delivered, not_coming_back, refused_before_delivery, ConnError, RouteHandle,
    SubcConnection,
};
use crate::route_close::OwnRoute;
use crate::subc_plane::{followed_scope_selector, frozen_scope_selector, SCOPE_ENDED};
use crate::ScopeDescriber;

/// What a provider answered to a withdrawal: the caller policy's verdict and the answer as it came.
type Withdrawn = (
    cortexkit_role_tool_provider::withdraw::WithdrawVerdict,
    serde_json::Value,
);

/// How long a withdrawal may take before it is sent: the daemon's lists and the route open. The
/// caller gives a whole attempt longer than this, so an attempt it gives up had been sent.
const BEFORE_SEND_TIMEOUT: Duration = Duration::from_secs(20);

/// Ask under the call's frozen scope first, using its original carrier's connection. A refused
/// route open can follow the same session to a later epoch; a provider reply cannot.
///
/// `Err` says why the withdrawal never reached the provider although it may later: the provider is
/// restarting, or the connection to the daemon is being made again. It is the refusal as JSON, for
/// diagnostics. Nothing was withdrawn, and the same withdrawal may be sent again.
pub async fn withdraw_held_call(
    conn: &SubcConnection,
    describer: &dyn ScopeDescriber,
    call: &broca_core::tool_plane::LateResultRegistration,
    session_identity: bool,
) -> Result<Withdrawn, serde_json::Value> {
    withdraw_held_call_with_reason(conn, describer, call, session_identity, None).await
}

pub async fn withdraw_held_call_with_reason(
    conn: &SubcConnection,
    describer: &dyn ScopeDescriber,
    call: &broca_core::tool_plane::LateResultRegistration,
    session_identity: bool,
    reason: Option<&str>,
) -> Result<Withdrawn, serde_json::Value> {
    if conn.consumer_module_id().is_none() {
        return Ok(withdraw_error(
            false,
            ConnError::Protocol(
                "tool.withdraw requires the original carrier's consumer identity".into(),
            ),
        ));
    }
    let federated = routed_withdrawal(call);
    let open = open_session_route(
        conn,
        describer,
        &call.module,
        &call.bind,
        call.scope.as_ref(),
        session_identity,
    );
    let (route, later_epoch) = match tokio::time::timeout(BEFORE_SEND_TIMEOUT, open).await {
        Ok(Ok(opened)) => opened,
        Ok(Err(error)) => return before_delivery(federated, error),
        Err(_) => {
            return Err(serde_json::json!({
                "code": "target_unavailable",
                "message": format!("no route for tool.withdraw within {BEFORE_SEND_TIMEOUT:?}"),
            }))
        }
    };
    let result = withdraw_on_route(conn, &route.handle, &call.call_key, federated, reason).await;
    drop(route);
    if let (Some(epoch), Ok((_, answer))) = (later_epoch, &result) {
        if answer["code"] == "withdraw_not_permitted" {
            tracing::warn!(target: "late_results", module = %call.module, call_key = %call.call_key,
                scope_epoch = epoch,
                "The provider refused to withdraw the held call at the later scope epoch.");
        } else if answer["answer"] == "unknown_call" {
            tracing::warn!(target: "late_results", module = %call.module, call_key = %call.call_key,
                scope_epoch = epoch,
                "The provider did not recognize the held call at the later scope epoch.");
        }
    }
    result
}

/// A route of its own to `module` for one request of the session `bind`, with the later epoch it
/// followed the session's `scope` to, if it did. It carries the identity that the session's tool
/// calls to the module carry. It closes when dropped: the caller may stop waiting for the answer.
pub(crate) async fn open_session_route(
    conn: &SubcConnection,
    describer: &dyn ScopeDescriber,
    module: &str,
    bind: &BindIdentity,
    scope: Option<&broca_protocol::SessionScope>,
    session_identity: bool,
) -> Result<(OwnRoute, Option<u64>), ConnError> {
    let selector = scope
        .map(frozen_scope_selector)
        .transpose()
        .map_err(ConnError::Protocol)?;
    if selector.is_some() {
        scoped_route_admitted(conn).await?;
    }
    let catalog = conn.provider_catalog().await?;
    let policy = crate::connection::ToolProviderRoutePolicy::for_provider(
        &catalog,
        module,
        session_identity,
    );
    let open = |selector| {
        conn.route_open_tool_provider_with_policy(module, bind, selector, policy.clone())
    };
    let mut later_epoch = None;
    let opened = match (open(selector).await, scope) {
        (Err(error), Some(scope))
            if matches!(&error, ConnError::Rejected(refusal)
                if matches!(refusal.code(), SCOPE_ENDED | SCOPE_NOT_LIVE)) =>
        {
            // A refused open made no route and sent no request. Only this path may ask again at a
            // later epoch; what is stored about the session or its call keeps its own epoch.
            match followed_scope_selector(Some(describer), scope, None, bind, module).await {
                Ok(later)
                    if later
                        .selector
                        .scope_epoch
                        .is_some_and(|epoch| epoch > scope.scope_epoch) =>
                {
                    later_epoch = later.selector.scope_epoch;
                    open(Some(later.selector)).await
                }
                _ => Err(error),
            }
        }
        (opened, _) => opened,
    };
    Ok((OwnRoute::new(opened?, conn.route_closer()), later_epoch))
}

fn routed_withdrawal(call: &broca_core::tool_plane::LateResultRegistration) -> bool {
    call.routed && call.module.starts_with("fed:")
}

/// Whether the daemon admits a scoped route: one without scopes/v1 drops the selector and opens an
/// unscoped route, so a scoped request is refused rather than sent on an unscoped bind, as scoped
/// dispatch is.
async fn scoped_route_admitted(conn: &SubcConnection) -> Result<(), ConnError> {
    let capabilities = conn.server_capabilities().await?;
    if capabilities
        .iter()
        .any(|cap| cap == subc_protocol::scope::CAP_SCOPES_V1)
    {
        Ok(())
    } else {
        Err(ConnError::Protocol(format!(
            "the subc daemon does not advertise {}, so a scoped request isn't sent",
            subc_protocol::scope::CAP_SCOPES_V1
        )))
    }
}

async fn withdraw_on_route(
    conn: &SubcConnection,
    route: &RouteHandle,
    call_key: &str,
    federated: bool,
    mut reason: Option<&str>,
) -> Result<Withdrawn, serde_json::Value> {
    use cortexkit_role_tool_provider::withdraw::{caller_verdict, refuses_the_reason};
    loop {
        return match conn
            .route_request_terminal_with_deadline(
                route,
                withdraw_body(call_key, reason),
                REPLY_TIMEOUT,
            )
            .await
        {
            Ok(Ok(bytes)) => {
                let body = serde_json::from_slice(&bytes)
                    .unwrap_or_else(|_| serde_json::json!({"unreadable_body": bytes}));
                Ok((caller_verdict(Ok(&body)), body))
            }
            Ok(Err(bytes)) => {
                let raw = serde_json::from_slice(&bytes)
                    .unwrap_or_else(|_| serde_json::json!({"unreadable_body": bytes}));
                let error = serde_json::from_slice::<ErrorBody>(&bytes).unwrap_or_else(|error| {
                    ErrorBody::new("invalid_withdraw_reply", error.to_string())
                });
                if reason.is_some() && refuses_the_reason(&error) {
                    reason = None;
                    continue;
                }
                if refused_before_delivery(&error.code) {
                    return Err(raw);
                }
                let verdict = withdrawal_refusal(federated, error);
                Ok((verdict, raw))
            }
            Err(error) if never_delivered(&error) => before_delivery(federated, error),
            // The request was sent, or may have been: nothing says that the provider didn't get it.
            Err(error) => Ok(withdraw_error(federated, error)),
        };
    }
}

pub(crate) fn withdraw_body(call_key: &str, reason: Option<&str>) -> Vec<u8> {
    use cortexkit_role_tool_provider::withdraw::WithdrawArguments;
    let mut args = WithdrawArguments::new(call_key);
    if let Some(reason) = reason {
        args = args.with_reason(reason);
    }
    serde_json::to_vec(&args.into_request()).expect("withdraw request serializes")
}

/// A withdrawal ended by `error` before it was sent: `Err` when it may be sent again, and its
/// verdict when no wait would help, as for an ended scope or a provider that won't come back.
fn before_delivery(federated: bool, error: ConnError) -> Result<Withdrawn, serde_json::Value> {
    use cortexkit_role_tool_provider::withdraw::WithdrawVerdict;
    let gone = matches!(&error, ConnError::Rejected(refusal) if not_coming_back(refusal));
    match withdraw_error(federated, error) {
        (WithdrawVerdict::Retry(_), refusal) if !gone => Err(refusal),
        ended => Ok(ended),
    }
}

fn withdraw_error(federated: bool, error: ConnError) -> Withdrawn {
    use cortexkit_role_tool_provider::withdraw::WithdrawVerdict;
    let lost = matches!(
        error,
        ConnError::Transport(_) | ConnError::StaleRouteHandle(_)
    );
    let body = match error {
        ConnError::Rejected(refusal) => {
            let mut body = ErrorBody::new(refusal.code(), refusal.to_string());
            body.detail = refusal.provider_detail().cloned();
            body
        }
        ConnError::Protocol(message) => ErrorBody::new("invalid_withdraw_reply", message),
        other => ErrorBody::new("target_unavailable", other.to_string()),
    };
    let raw = serde_json::to_value(&body).expect("error serializes");
    let verdict = if federated && lost {
        WithdrawVerdict::Retry(body)
    } else {
        withdrawal_refusal(federated, body)
    };
    (verdict, raw)
}

/// Refusals that reject the withdrawal as written, so repeating it cannot help.
const PERMANENT_FED_WITHDRAWAL_REFUSALS: &[&str] = &[
    "fed_bad_call",
    "fed_bad_route",
    "fed_body_too_large",
    "fed_claim_mismatch",
    "fed_claim_unsupported",
    "fed_duplicate_effect",
    "fed_effects_unsupported",
    "fed_limits_unsupported",
    "fed_not_authorized",
    "fed_not_deferrable",
    "fed_not_exposed",
    "fed_outcome_expired",
    "fed_payload_not_accepted",
    "fed_payload_too_large",
    "fed_subscription_unsupported",
    "fed_tombstoned",
    "fed_unknown_module",
];

pub(crate) fn withdrawal_refusal(
    federated: bool,
    error: ErrorBody,
) -> cortexkit_role_tool_provider::withdraw::WithdrawVerdict {
    use crate::connection::{classify_tool_route_code, ToolRouteRefusal};
    use cortexkit_role_tool_provider::withdraw::{caller_verdict, WithdrawVerdict};

    // The request can be repeated even if the federation layer might have forwarded it.
    if federated
        && ((error.code.starts_with("fed_")
            && !PERMANENT_FED_WITHDRAWAL_REFUSALS.contains(&error.code.as_str()))
            || matches!(
                classify_tool_route_code(&error.code),
                ToolRouteRefusal::Reopen | ToolRouteRefusal::OutcomeUnknown
            ))
    {
        WithdrawVerdict::Retry(error)
    } else {
        caller_verdict(Err(&error))
    }
}

/// Pull once. Served by a provider that declares the `late_results` session capability.
pub const LATE_RESULTS: &str = cortexkit_role_tool_provider::ops::LATE_RESULTS;
/// Acknowledge entries through a cursor the provider returned.
pub const LATE_RESULTS_ACK: &str = cortexkit_role_tool_provider::ops::LATE_RESULTS_ACK;

/// The daemon refused the `since` cursor: it is from another provider incarnation, or past the
/// entries this one has. The reader then re-reads from the start and dedupes on `IntakeKey`.
pub const CURSOR_INCARNATION_CHANGED: &str =
    cortexkit_role_tool_provider::late_results::CURSOR_INCARNATION_CHANGED;

/// A pull or ack may make the provider scan its whole log, which legitimately takes longer than
/// a tool call's route silence bound.
const REPLY_TIMEOUT: Duration = Duration::from_secs(20);

#[derive(Debug)]
pub enum LateResultsError {
    /// The provider or the daemon answered with a typed refusal carrying `code`.
    Refused {
        code: String,
        message: String,
        detail: Option<serde_json::Value>,
    },
    /// The request may have reached the provider; nothing can be concluded from the failure.
    Transport(String),
    /// The provider or daemon answered something this build cannot read.
    Protocol(String),
}

impl LateResultsError {
    pub fn is_cursor_incarnation_changed(&self) -> bool {
        matches!(self, LateResultsError::Refused { code, .. } if code == CURSOR_INCARNATION_CHANGED)
    }

    /// A role-declaration refusal needs a corrected route, not another pull on the same one.
    /// Other refusals may lift; a transport failure says nothing about the feed.
    pub fn is_permanent(&self) -> bool {
        matches!(self, LateResultsError::Protocol(_))
            || matches!(self, Self::Refused { code, .. } if code == cortexkit_role_tool_provider::errors::TOOL_ROLE_NOT_DECLARED)
    }
}

impl std::fmt::Display for LateResultsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LateResultsError::Refused {
                code,
                message,
                detail,
            } => {
                write!(f, "{code} — {message}")?;
                if let Some(detail) = detail {
                    write!(f, " — {detail}")?;
                }
                Ok(())
            }
            LateResultsError::Transport(message) => write!(f, "late_results transport: {message}"),
            LateResultsError::Protocol(message) => write!(f, "late_results protocol: {message}"),
        }
    }
}

impl std::error::Error for LateResultsError {}

impl From<ConnError> for LateResultsError {
    fn from(error: ConnError) -> Self {
        match error {
            ConnError::Rejected(refusal) => LateResultsError::Refused {
                code: refusal.code().to_owned(),
                message: refusal.to_string(),
                detail: refusal.provider_detail().cloned(),
            },
            ConnError::Protocol(message) => LateResultsError::Protocol(message),
            other => LateResultsError::Transport(other.to_string()),
        }
    }
}

/// A role op on a tool route travels as a call-shaped body naming the op, exactly as the
/// tool-provider conformance kit sends `late_results` and `late_results.ack`.
#[derive(Serialize)]
struct Request<'a, P> {
    name: &'a str,
    arguments: P,
}

/// One provider module's feed on the consumer-identity connection.
pub struct LateResultsFeed {
    conn: Arc<SubcConnection>,
    route: RouteHandle,
    reply_timeout: Duration,
}

impl LateResultsFeed {
    /// Open the feed's one unscoped route. The custodian comes from this connection's consumer
    /// identity, not from `identity`, which only names the bind this route is opened under.
    pub async fn open(
        conn: Arc<SubcConnection>,
        module: &str,
        identity: &BindIdentity,
    ) -> Result<Self, LateResultsError> {
        if conn.consumer_module_id().is_none() {
            return Err(LateResultsError::Refused {
                code: "consumer_identity_required".into(),
                message:
                    "a late-results feed is served only to a connection with a consumer identity"
                        .into(),
                detail: None,
            });
        }
        let catalog = conn.provider_catalog().await?;
        // Calls keep the id their module had when they were made; the feed opens under the id
        // the daemon lists now, so a renamed module's late results reach its old calls.
        let live = crate::provider_catalog::live_module_id(&catalog, module);
        // The feed aggregates the custodian's calls across conversations; its dedicated
        // maintenance identity must never become a conversation's compaction identity.
        let policy =
            crate::connection::ToolProviderRoutePolicy::for_provider(&catalog, &live, false);
        let route = conn
            .route_open_tool_provider_with_policy(&live, identity, None, policy)
            .await?;
        Ok(Self {
            conn,
            route,
            reply_timeout: REPLY_TIMEOUT,
        })
    }

    /// Pull the entries after `since`; `None` reads from the start of this incarnation.
    pub async fn pull(
        &self,
        since: Option<&Cursor>,
        limit: Option<u32>,
    ) -> Result<LateResultsReply, LateResultsError> {
        let mut request = LateResultsRequest::new();
        if let Some(since) = since {
            request = request.with_since(since.clone());
        }
        if let Some(limit) = limit {
            request = request.with_limit(limit);
        }
        let body = self.body(LATE_RESULTS, &request).await?;
        let reply: LateResultsReply = serde_json::from_slice(&body).map_err(|error| {
            LateResultsError::Protocol(format!("decode late_results reply: {error}"))
        })?;
        Ok(reply)
    }

    /// Acknowledge every entry up to and including a cursor a reply returned.
    pub async fn ack(&self, through: &Cursor) -> Result<(), LateResultsError> {
        let request = AckRequest {
            through: through.clone(),
        };
        let body = self.body(LATE_RESULTS_ACK, &request).await?;
        // Only an empty body or an empty object acknowledges: the caller then records the
        // cursor and stops asking for those entries, so anything else must not read as success.
        let acknowledged = body.is_empty()
            || serde_json::from_slice::<serde_json::Value>(&body)
                .is_ok_and(|value| value.as_object().is_some_and(serde_json::Map::is_empty));
        if !acknowledged {
            return Err(LateResultsError::Protocol(format!(
                "late_results.ack answered {:?} where an empty object was expected",
                String::from_utf8_lossy(&body)
            )));
        }
        Ok(())
    }

    pub async fn close(&self) -> Result<(), LateResultsError> {
        self.conn.route_close(&self.route).await.map_err(Into::into)
    }

    async fn body<P: Serialize>(
        &self,
        method: &str,
        params: &P,
    ) -> Result<Vec<u8>, LateResultsError> {
        let body = serde_json::to_vec(&Request {
            name: method,
            arguments: params,
        })
        .map_err(|error| LateResultsError::Protocol(error.to_string()))?;
        let terminal = self
            .conn
            .route_request_terminal_with_deadline(&self.route, body, self.reply_timeout)
            .await?;
        match terminal {
            Ok(body) => Ok(body),
            Err(error) => Err(crate::connection::ConnError::Rejected(
                crate::connection::decode_error_body(&error),
            )
            .into()),
        }
    }
}

/// The tool result a late entry settles its held call with, or `None` for an entry that is not
/// a settlement (`progress`, or a kind this build does not know).
///
/// The entry IS the call's answer: a held call is never dispatched again to obtain it.
///
/// - `result` is the reply the held call's synchronous answer would have been. The held call
///   was sent on a route declaring `content/v1`, to a tool that opted into it, so the body is
///   read with the same `content/v1` mapper a synchronous reply goes through. A body that does
///   not validate, or that is itself held again, closes the call with an error naming the
///   problem rather than letting interim content reach the model. Its pictures and other files
///   come with the result, for the chat to take ([`broca_core::UncutResult::capture_files`]).
/// - `reduced: true` means the provider kept only the call's outcome code (contract §7), so the
///   model is told the call finished and that only its outcome survives.
/// - `not_started` and `expired` are the contract's terminal answers: the call never ran, or its
///   result was dropped before broca collected it. Both close the call as an error result;
///   neither is guessed from the absence of an entry.
pub fn late_entry_tool_result(
    tool_call_id: &broca_protocol::ToolCallId,
    entry: &cortexkit_role_tool_provider::late_results::LateEntry,
) -> Option<broca_core::UncutResult> {
    use cortexkit_role_tool_provider::late_results::EntryKind;
    let by_runner = broca_core::UncutResult::by_runner;
    let error = |message: String| broca_protocol::ToolResult {
        tool_call_id: tool_call_id.clone(),
        output: broca_protocol::ToolOutput::error(message),
        cut: None,
        provider_error_code: None,
        refused: false,
        is_error: true,
    };
    let unknown = |reason: &str| {
        by_runner(broca_core::tool_results::live_outcome_unknown_result(
            tool_call_id,
            reason,
        ))
    };
    match entry.kind() {
        EntryKind::Result if entry.reduced => Some(by_runner(error(format!(
            "This call finished, but its provider kept only its outcome ({}), not its result.",
            entry.outcome.as_deref().unwrap_or("unknown")
        )))),
        EntryKind::Result => Some(match &entry.result {
            None => unknown("its provider settled the call without a result"),
            Some(body) => {
                let mut raw = body.clone();
                // Never part of what the model gets; only hooks that ask for it are given it.
                let data = raw
                    .as_object_mut()
                    .and_then(|fields| fields.remove("structuredContent"));
                serde_json::from_value(raw.clone())
                    .ok()
                    .and_then(|reply| {
                        crate::subc_plane::answer_with_files(tool_call_id, &reply, &raw).ok()
                    })
                    .unwrap_or_else(|| by_runner(crate::content_v1::no_model_content(tool_call_id)))
                    .with_data(data)
            }
        }),
        // Whatever the reason, which is an open word: the contract treats each of them as a call
        // that never ran, so none is a failure of the tool.
        EntryKind::NotStarted => Some(by_runner(broca_protocol::ToolResult {
            refused: true,
            ..error(never_ran(entry.reason.as_deref()).to_owned())
        })),
        EntryKind::Expired => Some(unknown(
            "its result expired at the provider before it was collected",
        )),
        _ => None,
    }
}

/// What the model reads about a call that never ran. A reason that this build doesn't know is left
/// out: its code would mean nothing to the model, and the tool's own log has it.
fn never_ran(reason: Option<&str>) -> &'static str {
    use cortexkit_role_tool_provider::late_results::reasons;
    use cortexkit_role_tool_provider::withdraw::{answers::WITHDRAWN, reasons::DENIED};
    match reason {
        Some(reasons::RESTART_BEFORE_DISPATCH) => {
            "This call never ran: the tool's program restarted before it started. You can call it \
             again."
        }
        Some(reasons::SCOPE_ENDED) => {
            "This call never ran: the session that asked for it had ended."
        }
        Some(WITHDRAWN) => "This call never ran: it was stopped before it started.",
        Some(DENIED) => "This call never ran: it was denied.",
        _ => "This call never ran.",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection::InProcessModuleEnd;
    use crate::content_v1::stored;
    use cortexkit_role_tool_provider::late_results::{kinds, LateEntry};
    use serde_json::json;

    #[test]
    fn role_refusal_is_permanent_for_feeds_and_withdrawals_and_keeps_detail() {
        let refusal = cortexkit_role_tool_provider::errors::tool_role_not_declared(Some("v2"));
        let error = || {
            ConnError::Rejected(crate::connection::decode_error_body(
                &serde_json::to_vec(&refusal).unwrap(),
            ))
        };
        let feed = LateResultsError::from(error());
        assert!(feed.is_permanent());
        assert!(
            matches!(feed, LateResultsError::Refused { code, detail, .. }
            if code == "tool_role_not_declared" && detail == refusal.detail)
        );
        let (verdict, raw) = withdraw_error(false, error());
        assert!(!verdict.retries());
        assert_eq!(raw["code"], "tool_role_not_declared");
        assert_eq!(
            raw["detail"],
            json!({"role":"tool-provider", "declared":"v2"})
        );
    }

    #[tokio::test]
    async fn a_scoped_withdrawal_needs_a_daemon_that_admits_scopes() {
        for (capabilities, admitted) in [(vec![], false), (vec!["scopes/v1"], true)] {
            let (conn, _, mut daemon) = SubcConnection::in_process_for_test(5, 3);
            let (result, ()) = tokio::join!(scoped_route_admitted(&conn), async {
                let request = daemon.next_request().await;
                let reply = subc_control::ClientControlResponse::ServerDescribe {
                    protocol_ver: 1,
                    subc_ops: vec![],
                    capabilities: capabilities.iter().map(|cap| (*cap).into()).collect(),
                    connected_clients: 1,
                    counters: None,
                    build_git_sha: None,
                    build_lock_digest: None,
                    capability_requirements: vec![],
                    machine_id: None,
                    config_path: None,
                    pid: None,
                    uptime_ms: None,
                    disk: None,
                };
                assert!(daemon.reply(&request, serde_json::to_vec(&reply).unwrap()));
            });
            assert_eq!(result.is_ok(), admitted, "{capabilities:?}: {result:?}");
        }
    }

    fn entry(key: &str, event: &str) -> LateEntry {
        LateEntry::new(
            kinds::RESULT,
            "owner",
            "ref-1",
            3,
            "reserved:broca",
            key,
            event,
            1_761_220_000_000,
        )
        .with_result(json!({"content": [{"type": "text", "text": "late"}]}))
    }

    fn reply(entries: &[LateEntry], seq: u64, more: bool) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "entries": entries,
            "cursor": {"provider_incarnation": "inc-1", "seq": seq},
            "more": more,
        }))
        .unwrap()
    }

    fn feed(reply_timeout: Duration) -> (LateResultsFeed, InProcessModuleEnd) {
        let (conn, route, module) = SubcConnection::in_process_for_test(5, 3);
        (
            LateResultsFeed {
                conn: Arc::new(conn),
                route,
                reply_timeout,
            },
            module,
        )
    }

    #[tokio::test]
    async fn withdraw_route_sends_the_pinned_request_and_reads_a_bare_answer() {
        let (feed, mut module) = feed(Duration::from_millis(500));
        let provider = tokio::spawn(async move {
            let request = module.next_request().await;
            let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
            assert_eq!(
                body,
                json!({"name": "tool.withdraw", "arguments": {"call_key": "lineage:4"}})
            );
            module.reply(&request, br#"{"answer":"withdrawn"}"#.to_vec());
        });
        let (verdict, raw) = withdraw_on_route(&feed.conn, &feed.route, "lineage:4", false, None)
            .await
            .unwrap();
        assert_eq!(
            verdict,
            cortexkit_role_tool_provider::withdraw::WithdrawVerdict::NeverRan
        );
        assert_eq!(raw, json!({"answer": "withdrawn"}));
        provider.await.unwrap();
    }

    #[tokio::test]
    async fn withdraw_route_preserves_final_unclassified_and_refused_answers() {
        for raw in [
            json!({"answer": "future_answer", "detail": 1}),
            json!({"answer": "refused", "reason": "denied"}),
            json!({"result": {"answer": "withdrawn"}}),
        ] {
            let (feed, mut module) = feed(Duration::from_millis(500));
            let answer = raw.clone();
            let provider = tokio::spawn(async move {
                let request = module.next_request().await;
                module.reply(&request, serde_json::to_vec(&answer).unwrap());
            });
            let (verdict, body) =
                withdraw_on_route(&feed.conn, &feed.route, "lineage:4", false, None)
                    .await
                    .unwrap();
            assert!(!verdict.retries());
            assert_eq!(body, raw);
            provider.await.unwrap();
        }
    }

    /// An older provider that refuses the member has withdrawn nothing, so its approval card would
    /// stay open. It is asked once more without the reason, and for no other refused field.
    #[tokio::test]
    async fn withdraw_route_asks_once_more_without_a_refused_reason() {
        use cortexkit_role_tool_provider::errors::invalid_request;
        use cortexkit_role_tool_provider::withdraw::{
            withdraw_reasons::PERSON_STOPPED, WithdrawVerdict, REASON_FIELD, TARGET_CALL_KEY_FIELD,
        };

        for (refused, asks) in [
            (vec![REASON_FIELD], 2),
            (vec![REASON_FIELD, REASON_FIELD], 2),
            (vec![TARGET_CALL_KEY_FIELD], 1),
        ] {
            let (feed, mut module) = feed(Duration::from_millis(500));
            let ((verdict, _), arguments) = tokio::join!(
                async {
                    withdraw_on_route(
                        &feed.conn,
                        &feed.route,
                        "lineage:4",
                        false,
                        Some(PERSON_STOPPED),
                    )
                    .await
                    .unwrap()
                },
                async {
                    let mut arguments = Vec::new();
                    for ask in 0..asks {
                        let request = module.next_request().await;
                        let body: serde_json::Value =
                            serde_json::from_slice(&request.body).unwrap();
                        arguments.push(body["arguments"].clone());
                        match refused.get(ask) {
                            Some(field) => {
                                module.refuse_with(&request, &invalid_request(field, "refused"))
                            }
                            None => module.reply(&request, br#"{"answer":"withdrawn"}"#.to_vec()),
                        };
                    }
                    arguments
                }
            );
            let named = json!({"call_key": "lineage:4", "reason": PERSON_STOPPED});
            let bare = json!({"call_key": "lineage:4"});
            assert_eq!(arguments, [named, bare][..asks], "{refused:?}");
            assert_eq!(
                verdict == WithdrawVerdict::NeverRan,
                refused.len() < asks,
                "{refused:?}: {verdict:?}"
            );
            assert!(!verdict.retries(), "{refused:?}");
            assert!(module.take_written_for_test().is_empty(), "{refused:?}");
        }
    }

    #[tokio::test]
    async fn withdraw_route_retries_only_transient_refusals() {
        for (code, retries) in [
            ("scope_not_synced", true),
            ("target_unavailable", true),
            ("withdraw_not_permitted", false),
            ("unknown_operation", false),
        ] {
            let (feed, mut module) = feed(Duration::from_millis(500));
            let provider = tokio::spawn(async move {
                let request = module.next_request().await;
                module.refuse(&request, code);
            });
            let (verdict, raw) =
                withdraw_on_route(&feed.conn, &feed.route, "lineage:4", false, None)
                    .await
                    .unwrap();
            assert_eq!(verdict.retries(), retries, "{code}");
            assert_eq!(raw["code"], code);
            provider.await.unwrap();
        }
    }

    #[tokio::test]
    async fn routed_withdrawal_retries_until_a_refusal_rules_out_repeating_it() {
        use cortexkit_role_tool_provider::withdraw::WithdrawVerdict;

        for (code, retries) in [
            ("fed_peer_away", true),
            ("fed_partition", true),
            ("fed_busy", true),
            ("fed_not_ready", true),
            ("fed_deadline", true),
            ("fed_unlisted_code", true),
            ("fed_ledger_full", true),
            ("fed_not_exposed", false),
            ("fed_tombstoned", false),
            ("fed_unknown_module", false),
            ("fed_not_authorized", false),
            ("executor_error", false),
            ("withdraw_not_permitted", false),
        ] {
            let (feed, mut module) = feed(Duration::from_millis(500));
            let ((verdict, raw), ()) = tokio::join!(
                async {
                    let answer =
                        withdraw_on_route(&feed.conn, &feed.route, "lineage:4", true, None);
                    answer.await.unwrap()
                },
                async {
                    let request = module.next_request().await;
                    module.refuse(&request, code);
                }
            );
            assert_eq!(verdict.retries(), retries, "{code}");
            assert_eq!(raw["code"], code);
        }

        let (feed, mut module) = feed(Duration::from_millis(500));
        let ((verdict, raw), ()) = tokio::join!(
            async {
                let answer = withdraw_on_route(&feed.conn, &feed.route, "lineage:4", true, None);
                answer.await.unwrap()
            },
            async {
                let request = module.next_request().await;
                module.reply(&request, br#"{"answer":"withdrawn"}"#.to_vec());
            }
        );
        assert_eq!(verdict, WithdrawVerdict::NeverRan);
        assert_eq!(raw, json!({"answer":"withdrawn"}));
        assert!(
            withdraw_error(true, ConnError::Transport("route closed".into()))
                .0
                .retries()
        );
        assert!(
            !withdraw_error(true, ConnError::Protocol("missing scopes/v1".into()))
                .0
                .retries()
        );
        for code in [
            "tool_role_not_declared",
            "scope_ended",
            "scope_not_live",
            "unknown_module",
        ] {
            let refusal =
                crate::connection::RejectedMessage::structured(code.into(), "permanent".into());
            assert!(
                !withdraw_error(true, ConnError::Rejected(refusal))
                    .0
                    .retries(),
                "{code}"
            );
        }
    }

    #[test]
    fn direct_federated_held_call_keeps_legacy_withdrawal_policy_and_bytes() {
        let call = broca_core::tool_plane::LateResultRegistration {
            module: "fed:paired:aft".into(),
            lineage: "lineage".into(),
            call_key: "lineage:4".into(),
            bind: BindIdentity::new("/project", "runner", "session"),
            scope: None,
            routed: false,
        };
        let value = serde_json::to_value(&call).unwrap();
        assert!(value.get("routed").is_none());
        assert_eq!(
            serde_json::from_value::<broca_core::tool_plane::LateResultRegistration>(value)
                .unwrap(),
            call
        );
        let error = ConnError::Rejected(crate::connection::RejectedMessage::structured(
            "tool_role_not_declared".into(),
            "not a provider".into(),
        ));
        assert!(!routed_withdrawal(&call));
        assert!(!withdraw_error(routed_withdrawal(&call), error).0.retries());
    }

    #[tokio::test]
    async fn a_pull_sends_the_operation_and_decodes_the_reply_verbatim() {
        let (feed, mut module) = feed(Duration::from_millis(500));
        let provider = tokio::spawn(async move {
            let request = module.next_request().await;
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&request.body).unwrap(),
                json!({"name": "late_results", "arguments": {"since": null}})
            );
            module.reply(&request, reply(&[entry("lin_9:4", "ev-1")], 1, false));
            module
        });
        let pulled = feed.pull(None, None).await.unwrap();
        assert_eq!(pulled.entries.len(), 1);
        assert_eq!(pulled.cursor.seq, 1);
        assert!(!pulled.more);
        provider.await.unwrap();
    }

    #[tokio::test]
    async fn a_limited_re_pull_names_its_cursor_and_limit_and_the_ack_sends_that_cursor() {
        let (feed, mut module) = feed(Duration::from_millis(500));
        let provider = tokio::spawn(async move {
            let request = module.next_request().await;
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&request.body).unwrap(),
                json!({
                    "name": "late_results",
                    "arguments": {"since": {"provider_incarnation": "inc-1", "seq": 1}, "limit": 1}
                })
            );
            module.reply(&request, reply(&[entry("lin_9:4", "ev-1")], 2, false));
            let request = module.next_request().await;
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&request.body).unwrap(),
                json!({
                    "name": "late_results.ack",
                    "arguments": {"through": {"provider_incarnation": "inc-1", "seq": 2}}
                })
            );
            module.reply(&request, b"{}".to_vec());
            module
        });
        let pulled = feed
            .pull(
                Some(&Cursor {
                    provider_incarnation: "inc-1".into(),
                    seq: 1,
                }),
                Some(1),
            )
            .await
            .unwrap();
        feed.ack(&pulled.cursor).await.unwrap();
        provider.await.unwrap();
    }

    #[tokio::test]
    async fn a_refused_cursor_is_reported_as_an_incarnation_change() {
        let (feed, mut module) = feed(Duration::from_millis(500));
        let provider = tokio::spawn(async move {
            let request = module.next_request().await;
            module.refuse(&request, CURSOR_INCARNATION_CHANGED);
            module
        });
        let error = feed
            .pull(
                Some(&Cursor {
                    provider_incarnation: "inc-0".into(),
                    seq: 9,
                }),
                None,
            )
            .await
            .unwrap_err();
        assert!(error.is_cursor_incarnation_changed(), "{error}");
        assert!(!error.is_permanent());
        provider.await.unwrap();
    }

    #[tokio::test]
    async fn an_ack_that_answers_a_body_is_not_taken_for_success() {
        // A nonempty object, a value that isn't an object, and text that isn't JSON.
        for body in [
            &br#"{"acknowledged": false}"#[..],
            b"false",
            b"[]",
            b"not json",
        ] {
            let (feed, mut module) = feed(Duration::from_millis(500));
            let provider = tokio::spawn(async move {
                let request = module.next_request().await;
                module.reply(&request, body.to_vec());
                module
            });
            let error = feed
                .ack(&Cursor {
                    provider_incarnation: "inc-1".into(),
                    seq: 2,
                })
                .await
                .unwrap_err();
            assert!(error.is_permanent(), "{error}");
            provider.await.unwrap();
        }
    }

    #[tokio::test]
    async fn an_unreadable_pull_reply_is_a_protocol_error_not_a_retry() {
        let (feed, mut module) = feed(Duration::from_millis(500));
        let provider = tokio::spawn(async move {
            let request = module.next_request().await;
            module.reply(&request, br#"{"entries": "nope"}"#.to_vec());
            module
        });
        let error = feed.pull(None, None).await.unwrap_err();
        assert!(error.is_permanent(), "{error}");
        provider.await.unwrap();
    }

    fn settled(kind: &str) -> LateEntry {
        LateEntry::new(
            kind,
            "owner",
            "ref-1",
            3,
            "reserved:broca",
            "lin_9:4",
            "ev-1",
            1_761_220_000_000,
        )
    }

    #[test]
    fn late_program_data_never_changes_saved_or_rendered_bytes() {
        let id = broca_protocol::ToolCallId("late".into());
        for raw in [
            json!({}),
            json!({"content":[]}),
            json!({"content":"bad"}),
            json!({"content":[{"type":"text","text":"ok"}]}),
            json!({"isError":true,"errorCode":"not_found","content":[{"type":"text","text":"failed"}]}),
        ] {
            let check = |body: serde_json::Value| {
                let result = late_entry_tool_result(&id, &settled(kinds::RESULT).with_result(body))
                    .map(stored)
                    .unwrap();
                let saved = serde_json::to_vec(&result).unwrap();
                let rendered = crate::content_v1::tests::render_model_request(
                    serde_json::from_slice(&saved).unwrap(),
                );
                assert!(!rendered.is_empty());
                (saved, rendered)
            };
            let expected = check(raw.clone());
            for value in [
                json!({"marker":"first"}),
                json!({"marker":"different"}),
                json!({"marker":"x".repeat(61_440)}),
            ] {
                let mut other = raw.clone();
                other["structuredContent"] = value;
                assert_eq!(expected, check(other));
            }
        }
    }

    #[test]
    fn late_payload_is_cut_only_above_the_byte_limit() {
        let id = broca_protocol::ToolCallId("late".into());
        for (bytes, cut) in [
            (51_200, None),
            (51_201, Some(broca_protocol::content::ResultCut::new(0, 1))),
        ] {
            let mut entry = settled("result");
            entry.result =
                Some(serde_json::json!({"content":[{"type":"text","text":"x".repeat(bytes)}]}));
            let stored = late_entry_tool_result(&id, &entry).map(stored).unwrap();
            assert!(!stored.is_error);
            assert_eq!(stored.cut, cut);
        }
    }

    #[test]
    fn late_result_cut_measures_only_the_negotiated_payload() {
        let id = broca_protocol::ToolCallId("late".into());
        let kept = "q\n".repeat(2_000);
        let mut entry = settled("result");
        entry.result = Some(
            json!({"content":[{"type":"text","text":format!("{kept}q\n")}],
            "structuredContent":{"long":"ignored".repeat(20_000)}}),
        );
        let cut = late_entry_tool_result(&id, &entry).map(stored).unwrap();
        let expected = broca_protocol::content::ResultCut::new(1, 2);
        assert_eq!(cut.cut, Some(expected));
        assert_eq!(
            cut.output.model_text().strip_prefix(&kept),
            Some(cortexkit_role_llm_runner::tool_result_limit::cut_note(&expected).as_str())
        );
    }

    /// Three held calls that never started, for three reasons, one of them unknown to this build:
    /// the third result is told as its provider settled it, with no advice to try another way.
    #[test]
    fn held_calls_that_never_started_earn_no_repetition_guidance() {
        use broca_protocol::{ContentBlock, Message, Role, ToolCall, ToolCallId};
        let mut prompt = Vec::new();
        for (at, reason) in ["denied", "restart_before_dispatch", "a_reason_from_later"]
            .into_iter()
            .enumerate()
        {
            let id = ToolCallId(format!("c{at}"));
            let entry = settled(kinds::NOT_STARTED).with_reason(reason);
            prompt.push(Message::new(
                Role::Assistant,
                vec![ContentBlock::ToolCall(ToolCall {
                    tool_call_id: id.clone(),
                    tool_name: "open_page".into(),
                    input: json!({ "at": at }).into(),
                    thought_signature: None,
                    provider_state: None,
                })],
            ));
            prompt.push(Message::new(
                Role::Tool,
                vec![ContentBlock::ToolResult(stored(
                    late_entry_tool_result(&id, &entry).unwrap(),
                ))],
            ));
        }
        let guided = |mut prompt: Vec<Message>| {
            broca_core::repetition::restore_repetition_guidance(
                &mut prompt,
                broca_core::tool_repetition::WarningRules::Cycles,
            );
            match &prompt[5].content[0] {
                ContentBlock::ToolResult(result) => result.output.model_text(),
                other => panic!("the last message holds the third result: {other:?}"),
            }
        };
        let told = "This call never ran.";
        assert_eq!(guided(prompt.clone()), told);

        // The same results as an earlier build stored them, without the mark, still count.
        for message in &mut prompt {
            for block in &mut message.content {
                if let ContentBlock::ToolResult(result) = block {
                    result.refused = false;
                }
            }
        }
        assert!(guided(prompt).starts_with(&format!(
            "{told}\n\nTool repetition guidance: open_page has failed 3 times in a row."
        )));
    }

    /// The model-facing text of every terminal a late entry can write, pinned byte for byte:
    /// the result body through the `content/v1` mapper, the reduced outcome, and the two
    /// terminal kinds. Progress and unknown kinds settle nothing.
    #[test]
    fn a_late_entry_becomes_its_held_calls_result_with_pinned_text() {
        let id = broca_protocol::ToolCallId("tc_1".into());
        let render = |entry: &LateEntry| {
            late_entry_tool_result(&id, entry)
                .map(|result| serde_json::to_value(stored(result)).unwrap())
        };
        // A result body is read exactly as the synchronous reply would have been.
        let body = json!({"content": [{"type": "text", "text": "the answer"}], "isError": true, "errorCode": "not_found"});
        let synchronous = crate::content_v1::map_content_v1_result(
            &id,
            &serde_json::from_value(body.clone()).unwrap(),
        )
        .map(stored)
        .unwrap();
        assert_eq!(
            render(&settled(kinds::RESULT).with_result(body)),
            Some(serde_json::to_value(synchronous).unwrap())
        );
        assert_eq!(
            render(
                &settled(kinds::RESULT)
                    .with_reduced(true)
                    .with_outcome("completed")
            ),
            Some(
                json!({"tool_call_id": "tc_1", "output": {"kind": "error", "message": "This call finished, but its provider kept only its outcome (completed), not its result."}, "is_error": true})
            )
        );
        assert_eq!(
            render(&settled(kinds::NOT_STARTED).with_reason("restart_before_dispatch")),
            Some(
                json!({"tool_call_id": "tc_1", "output": {"kind": "error", "message": "This call never ran: the tool's program restarted before it started. You can call it again."}, "is_error": true})
            )
        );
        assert_eq!(
            render(&settled(kinds::NOT_STARTED).with_reason("scope_ended")),
            Some(
                json!({"tool_call_id": "tc_1", "output": {"kind": "error", "message": "This call never ran: the session that asked for it had ended."}, "is_error": true})
            )
        );
        for (reason, told) in [
            (
                "withdrawn",
                "This call never ran: it was stopped before it started.",
            ),
            ("denied", "This call never ran: it was denied."),
            ("a_reason_from_later", "This call never ran."),
        ] {
            let rendered = render(&settled(kinds::NOT_STARTED).with_reason(reason)).unwrap();
            assert_eq!(rendered["output"]["message"], told);
        }
        assert_eq!(
            render(&settled(kinds::EXPIRED)),
            Some(
                json!({"tool_call_id": "tc_1", "output": {"kind": "error", "code": "outcome_unknown", "message": "outcome_unknown: this tool call was sent and may have run, but no usable result was received: its result expired at the provider before it was collected. Check before trying again."}, "is_error": true})
            )
        );
        // Only a call that never started is marked as refused, and for any reason, also one this
        // build has never seen.
        for entry in [
            settled(kinds::NOT_STARTED).with_reason("denied"),
            settled(kinds::NOT_STARTED).with_reason("scope_ended"),
            settled(kinds::NOT_STARTED).with_reason("a_reason_from_later"),
            settled(kinds::NOT_STARTED),
        ] {
            assert!(stored(late_entry_tool_result(&id, &entry).unwrap()).refused);
        }
        for entry in [
            settled(kinds::EXPIRED),
            settled(kinds::RESULT)
                .with_reduced(true)
                .with_outcome("denied"),
            settled(kinds::RESULT).with_result(json!({
                "content": [{"type": "text", "text": "no"}],
                "isError": true,
                "errorCode": "permission_denied"
            })),
        ] {
            assert!(!stored(late_entry_tool_result(&id, &entry).unwrap()).refused);
        }
        // A late body that is itself held again never reaches the model as interim content.
        let rehold = render(&settled(kinds::RESULT).with_result(json!({
            "content": [{"type": "text", "text": "STILL WAITING"}],
            "held": {"reason": "running"}
        })))
        .unwrap();
        assert_eq!(rehold["is_error"], true);
        assert_eq!(rehold["output"]["code"], "outcome_unknown");
        assert!(!rehold.to_string().contains("STILL WAITING"), "{rehold}");
        assert_eq!(
            render(&settled(kinds::PROGRESS).with_text("half way")),
            None
        );
        assert_eq!(render(&settled("later_kind")), None);
    }

    #[test]
    fn a_short_late_error_keeps_its_code_and_runner_terminals_keep_theirs() {
        let id = broca_protocol::ToolCallId("late-code".into());
        let coded = settled(kinds::RESULT).with_result(json!({
            "content": [{"type": "text", "text": "failed"}],
            "isError": true,
            "errorCode": "not_found"
        }));
        let result = crate::content_v1::stored(late_entry_tool_result(&id, &coded).unwrap());
        assert!(result.is_error);
        assert_eq!(result.cut, None);
        assert_eq!(result.provider_error_code.as_deref(), Some("not_found"));
        assert_eq!(result.output, broca_protocol::ToolOutput::error("failed"));

        // Over-long code on a late answer: dropped, not cut, and the text is not cut either.
        let too_long = settled(kinds::RESULT).with_result(json!({
            "content": [{"type": "text", "text": "failed"}],
            "isError": true,
            "errorCode": "a".repeat(129)
        }));
        let dropped = crate::content_v1::stored(late_entry_tool_result(&id, &too_long).unwrap());
        assert!(dropped.is_error);
        assert_eq!(dropped.cut, None);
        assert_eq!(dropped.provider_error_code, None);
        assert_eq!(dropped.output, broca_protocol::ToolOutput::error("failed"));

        // The runner's own terminal entries never take a `provider_error_code`.
        for entry in [
            settled(kinds::NOT_STARTED).with_reason("restart_before_dispatch"),
            settled(kinds::EXPIRED),
            settled(kinds::RESULT)
                .with_reduced(true)
                .with_outcome("completed"),
        ] {
            let runner = crate::content_v1::stored(late_entry_tool_result(&id, &entry).unwrap());
            assert!(runner.is_error);
            assert_eq!(runner.provider_error_code, None);
            assert!(serde_json::to_value(&runner)
                .unwrap()
                .get("provider_error_code")
                .is_none());
        }
    }
}
