//! The management-surface CLIENT — the consumer leg of the broca module surface.
//!
//! The inverse of the serve loop: where `serve.rs` is the MODULE (subc supervises it,
//! clients route to it), `SessionClient` is a CONSUMER driving a module's session lifecycle
//! over the wire — `route.open` the ManagementSurface, then `session.send` / `run.status` /
//! `run.cancel` / `session.retract` (request/response) and `session.subscribe` (a held-open
//! StreamData drain). It builds the SAME wire types the serve loop decodes
//! ([`crate::wire`] + [`broca_module::serve`]), so the client and server can't drift.
//!
//! It rides [`broca_subc::SubcConnection`]'s consumer demux (the same machinery the
//! `SubcToolPlane` tool-provider consumer uses), so one connection can carry a client's
//! management routes alongside (a different process's) tool routes.

use broca_module::serve::{
    CancelResponse, RetractResponse, RunStatusResponse, SessionImportResponse, SessionReadResponse,
    StatusResponse, SubscribeFrom,
};
use broca_protocol::request::Tool;
use broca_protocol::BindIdentity;
use broca_subc::connection::{
    ConnError, RouteHandle, RouteOpenRetry, SubcConnection, SubscribeStream,
    ROUTE_OPEN_RETRY_INTERVAL,
};

use crate::wire::{
    AuthParams, CancelParams, FromWire, ImportOriginKind, ImportOriginParams, ImportParams,
    ImportResult, ModelParams, ReadParams, ReadResult, RetractParams, SendParams, SendResult,
    StatusParams, SubscribeParams,
};

use broca_wire::RunResultParams;

pub use broca_wire::{decode_subscribe_event, SubscribeEvent, UnrecognizedRunState};

/// A client for one session on a module. Short requests like send/status/cancel/retract use
/// the shared command channel because they complete quickly, and replies are matched by
/// channel plus correlation id. `subscribe` gets its own channel because it stays open for
/// the whole stream; otherwise it would monopolize the shared command channel and delay later
/// requests.
pub struct SessionClient {
    conn: SubcConnection,
    cmd_route: RouteHandle,
    module_id: String,
    session: BindIdentity,
}

/// Arguments for one `session.send` request.
#[derive(Debug)]
pub struct SendSpec<'a> {
    /// The user prompt for this turn.
    pub prompt: &'a str,
    /// Optional role-scoped system prompt for this send.
    pub system: Option<&'a str>,
    pub provider: &'a str,
    pub model: &'a str,
    /// The requested reasoning variant, sent inside the wire `model` object. `None` omits it.
    pub variant: Option<&'a str>,
    /// The requested service tier, sent top-level. `None` omits it (the provider's default).
    pub service_tier: Option<broca_protocol::request::ServiceTier>,
    /// `None` omits the wire field and inherits; `Some([])` requests a tool-less run.
    pub tools: Option<Vec<Tool>>,
    pub send_id: Option<&'a str>,
    /// Per-send output-token cap, forwarded as `generation.max_output_tokens`.
    pub max_output_tokens: Option<u64>,
    pub cache: Option<cortexkit_role_llm_runner::cache::Cache>,
    pub budget: Option<broca_protocol::BudgetConfig>,
    pub auth: Option<AuthParams>,
    /// `Some(true)` skips transcript materialization while keeping the log readable.
    pub one_shot: Option<bool>,
    /// `None` omits the wire field: inherit the session's value, or take the process default
    /// on its first episode.
    pub context_management: Option<broca_protocol::request::ContextManagement>,
    /// Class to freeze on the first send; `None` omits the field and preserves an existing class.
    pub session_class: Option<&'a str>,
    /// Fetch plan admitted by the daemon before it decodes the ordinary send fields.
    pub plan: Option<serde_json::Value>,
}

/// What a `send` produced: an active run, an already-finished run, or a durably-queued submission.
#[derive(Debug, Clone, PartialEq)]
///
/// Pause and finish reasons are open: a reason from a newer runner arrives as
/// [`broca_protocol::OpenState::Unknown`], which says only that the run paused or ended for a
/// reason this client cannot interpret. It is not an error and not a re-authentication pause.
pub enum SendOutcome {
    Paused {
        run_id: String,
        pause_reason: broca_protocol::OpenPauseReason,
    },
    Active {
        run_id: String,
    },
    Finished {
        run_id: String,
        reason: broca_protocol::OpenRunFinishReason,
    },
    Pending {
        submission_id: String,
    },
    /// The session's storage was damaged while the message waited, or the session came from a
    /// backup made while it waited, so nobody can tell whether it was delivered. It may have run,
    /// so it isn't sent again.
    DeliveryUnknown {
        submission_id: Option<String>,
    },
}

#[derive(serde::Serialize)]
struct RequestRef<'a, P: serde::Serialize> {
    method: &'a str,
    params: &'a P,
}

#[derive(serde::Deserialize)]
struct Envelope<T> {
    result: T,
}

fn unwrap_result_envelope(mut envelope: serde_json::Value) -> Result<serde_json::Value, ConnError> {
    if let Some(result) = envelope
        .as_object_mut()
        .and_then(|object| object.remove("result"))
    {
        Ok(result)
    } else {
        Err(ConnError::Protocol(format!(
            "response missing 'result' field: {envelope}"
        )))
    }
}

fn decode_result_envelope<T: serde::de::DeserializeOwned>(
    body: &[u8],
    error_context: &str,
) -> Result<T, ConnError> {
    match serde_json::from_slice::<Envelope<T>>(body) {
        Ok(envelope) => Ok(envelope.result),
        Err(_) => {
            // Re-run only failed responses through the legacy Value path so malformed JSON,
            // missing-result envelopes, and result type errors keep their existing diagnostics.
            let envelope: serde_json::Value = serde_json::from_slice(body)
                .map_err(|e| ConnError::Protocol(format!("decode route response: {e}")))?;
            let result = unwrap_result_envelope(envelope)?;
            serde_json::from_value(result)
                .map_err(|e| ConnError::Protocol(format!("{error_context}: {e}")))
        }
    }
}

fn send_outcome(result: SendResult) -> Result<SendOutcome, ConnError> {
    match result {
        SendResult::Finished { run_id, reason } => Ok(SendOutcome::Finished { run_id, reason }),
        SendResult::Paused {
            run_id,
            pause_reason,
        } => Ok(SendOutcome::Paused {
            run_id,
            pause_reason,
        }),
        SendResult::Active { run_id } => Ok(SendOutcome::Active { run_id }),
        SendResult::Pending { submission_id } => Ok(SendOutcome::Pending { submission_id }),
        SendResult::DeliveryUnknown { submission_id, .. } => {
            Ok(SendOutcome::DeliveryUnknown { submission_id })
        }
        SendResult::Unknown => Err(ConnError::Protocol(
            "session.send returned an unrecognized runner state".into(),
        )),
    }
}

impl SessionClient {
    /// Open a management-surface route to `module_id` for `session` (the inverse of the
    /// serve loop's route.bind). Subsequent ops ride the returned route channel.
    pub async fn bind(
        conn: SubcConnection,
        module_id: &str,
        session: BindIdentity,
    ) -> Result<Self, ConnError> {
        Self::bind_with_timeout(conn, module_id, session, std::time::Duration::ZERO).await
    }

    /// Like [`bind`](Self::bind) but RETRIES the route.open until `timeout` elapses. A
    /// supervised module HELLO-registers ASYNCHRONOUSLY after subc binds, so a client that
    /// connects the instant the daemon is up sees `target_unavailable` (the module is
    /// "running" but not yet "live"). Retrying absorbs that startup window — the same
    /// discipline the tool-route `warm_bind` uses. `Duration::ZERO` ⇒ a single attempt.
    pub async fn bind_with_timeout(
        conn: SubcConnection,
        module_id: &str,
        session: BindIdentity,
        timeout: std::time::Duration,
    ) -> Result<Self, ConnError> {
        Self::bind_route(conn, module_id, session, timeout, false).await
    }

    /// Like [`bind_with_timeout`](Self::bind_with_timeout), but the route declares the
    /// `classifier/v1` role, so the module answers it as a classifier: `role.describe` is the
    /// classifier's, and the session ops are refused.
    pub async fn bind_classifier_with_timeout(
        conn: SubcConnection,
        module_id: &str,
        session: BindIdentity,
        timeout: std::time::Duration,
    ) -> Result<Self, ConnError> {
        Self::bind_route(conn, module_id, session, timeout, true).await
    }

    async fn bind_route(
        conn: SubcConnection,
        module_id: &str,
        session: BindIdentity,
        timeout: std::time::Duration,
        classifier: bool,
    ) -> Result<Self, ConnError> {
        session
            .validate_keyable()
            .map_err(|message| ConnError::Rejected(message.into()))?;
        let deadline = std::time::Instant::now() + timeout;
        // The connection layer retries a temporary refusal within the caller's timeout (so
        // `Duration::ZERO` stays a single attempt); this loop additionally retries every other
        // error, which the startup window can also produce.
        let retry = || RouteOpenRetry {
            budget: deadline.saturating_duration_since(std::time::Instant::now()),
            max_interval: ROUTE_OPEN_RETRY_INTERVAL,
        };
        let cmd_route = loop {
            let opened = if classifier {
                conn.route_open_classifier_within(module_id, &session, retry())
                    .await
            } else {
                conn.route_open_management_within(module_id, &session, retry())
                    .await
            };
            match opened {
                Ok(ch) => break ch,
                Err(e) => {
                    if std::time::Instant::now() >= deadline {
                        return Err(e);
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
            }
        };
        Ok(Self {
            conn,
            cmd_route,
            module_id: module_id.to_string(),
            session,
        })
    }

    /// `session.send`: start a run (idle lineage) or durably queue it (active). Arguments
    /// are bundled in `SendSpec` so the call stays tidy.
    pub async fn send(&self, spec: SendSpec<'_>) -> Result<SendOutcome, ConnError> {
        self.send_with_deadline(spec, broca_subc::connection::RESPONSE_TIMEOUT)
            .await
    }

    /// Like [`Self::send`], with an explicit budget for the admission reply, not the run.
    pub async fn send_with_deadline(
        &self,
        spec: SendSpec<'_>,
        deadline: std::time::Duration,
    ) -> Result<SendOutcome, ConnError> {
        let body = request_body("session.send", &send_params(spec))?;
        let response = self
            .conn
            .route_request_raw_with_deadline(&self.cmd_route, body, deadline)
            .await?;
        send_outcome(decode_result_envelope(&response, "decode send result")?)
    }

    /// `session.import`: seed canonical history as one completed provider-free episode.
    pub async fn import(
        &self,
        messages: Vec<broca_protocol::Message>,
        import_id: &str,
        source_ref: &str,
    ) -> Result<SessionImportResponse, ConnError> {
        let params = ImportParams {
            messages,
            import_id: import_id.to_string(),
            origin: ImportOriginParams {
                kind: ImportOriginKind::Import,
                source_ref: source_ref.to_string(),
            },
        };
        let result: ImportResult = self
            .request("session.import", &params, "decode session.import")
            .await?;
        Ok(result)
    }

    /// `vault.audit` lists credentials covered by the vault's grants and compares them with
    /// the credentials routed by the daemon's configuration. The audit is daemon-scoped;
    /// the bound session route is only the transport attachment.
    pub async fn vault_audit(&self) -> Result<crate::wire::VaultAuditResponse, ConnError> {
        self.request(
            crate::manifest::OP_VAULT_AUDIT,
            &crate::wire::VaultAuditParams::default(),
            "decode vault.audit",
        )
        .await
    }

    /// `run.status`: the lineage's current SESSION state (Idle|Active).
    pub async fn status(&self) -> Result<StatusResponse, ConnError> {
        self.request("run.status", &serde_json::json!({}), "decode status")
            .await
    }

    /// `run.status{run_id}`: the run-KEYED three-tier status of a specific run (the durable
    /// run index's wire surface — a finished/crashed run's outcome, reachable even when it's
    /// not in a live subscription).
    pub async fn run_status(&self, run_id: &str) -> Result<RunStatusResponse, ConnError> {
        let params = StatusParams {
            run_id: Some(run_id.to_string()),
        };
        self.request("run.status", &params, "decode run_status")
            .await
    }

    /// [`Self::run_status`] as the wire answers it, including broca's answer for the run id of
    /// a queued send that is not a run (see [`broca_wire::RunStatusReply`]).
    pub async fn run_status_reply(
        &self,
        run_id: &str,
    ) -> Result<broca_wire::RunStatusReply, ConnError> {
        let params = StatusParams {
            run_id: Some(run_id.to_string()),
        };
        self.request("run.status", &params, "decode run_status")
            .await
    }

    /// `run.status{run_id}` as the daemon returned it, before JSON decoding.
    pub async fn run_status_raw(&self, run_id: &str) -> Result<Vec<u8>, ConnError> {
        let params = StatusParams {
            run_id: Some(run_id.to_string()),
        };
        self.request_raw("run.status", &params).await
    }

    /// `run.result{run_id}`: a run's state and, once completed, its final message.
    pub async fn run_result(
        &self,
        run_id: &str,
    ) -> Result<broca_wire::RunResultResponse, ConnError> {
        let params = RunResultParams {
            run_id: run_id.to_string(),
        };
        self.request("run.result", &params, "decode run_result")
            .await
    }

    /// `run.result{run_id}` as the daemon returned it, before JSON decoding.
    pub async fn run_result_raw(&self, run_id: &str) -> Result<Vec<u8>, ConnError> {
        let params = RunResultParams {
            run_id: run_id.to_string(),
        };
        self.request_raw("run.result", &params).await
    }

    /// `run.event.get{event_key}` as the daemon returned it, before JSON decoding: the exact
    /// claim-check reply a bus consumer reads. The daemon answers `absent` unless this client is
    /// bound to the session that owns the event.
    pub async fn run_event_get_raw(&self, event_key: &str) -> Result<Vec<u8>, ConnError> {
        self.request_raw(
            "run.event.get",
            &serde_json::json!({ "event_key": event_key }),
        )
        .await
    }

    /// `role.describe` as the running daemon returned it, before JSON decoding: the groups and
    /// capabilities the deployed build actually advertises, which a source golden cannot show.
    pub async fn role_describe_raw(&self) -> Result<Vec<u8>, ConnError> {
        self.request_raw("role.describe", &serde_json::json!({}))
            .await
    }

    /// `session.read`: read a durable transcript page. An omitted `from_ordinal` returns the
    /// newest page; an explicit ordinal starts a forward range.
    pub async fn read(
        &self,
        from_ordinal: Option<u64>,
        limit: Option<u64>,
    ) -> Result<SessionReadResponse, ConnError> {
        self.read_with_tools(from_ordinal, limit, false).await
    }

    /// `session.read` that can also ask for the latest episode's frozen tool list.
    pub async fn read_with_tools(
        &self,
        from_ordinal: Option<u64>,
        limit: Option<u64>,
        include_tools: bool,
    ) -> Result<SessionReadResponse, ConnError> {
        let params = ReadParams {
            from_ordinal,
            limit,
            include_tools,
            ..ReadParams::default()
        };
        let result: ReadResult = self
            .request("session.read", &params, "decode session.read")
            .await?;
        Ok(result)
    }

    /// `run.cancel`: cooperatively stop a run by id.
    pub async fn cancel(&self, run_id: &str) -> Result<CancelResponse, ConnError> {
        let params = CancelParams {
            at: None,
            run_id: run_id.to_string(),
        };
        self.request("run.cancel", &params, "decode cancel").await
    }

    /// `session.retract`: retract a durably-queued submission by id.
    pub async fn retract(&self, submission_id: &str) -> Result<RetractResponse, ConnError> {
        let params = RetractParams {
            submission_id: submission_id.to_string(),
        };
        self.request("session.retract", &params, "decode retract")
            .await
    }

    /// `session.promote`: move the caller's queued send into the running turn. Repeating
    /// `request_id` for the same send repeats the first answer.
    pub async fn promote(
        &self,
        send_id: &str,
        request_id: &str,
    ) -> Result<cortexkit_role_llm_runner::promote::PromoteReply, ConnError> {
        use cortexkit_role_llm_runner::{ops, promote::PromoteRequest};
        let params = PromoteRequest::new(send_id, request_id);
        self.request(ops::SESSION_PROMOTE, &params, "decode promote")
            .await
    }

    /// `session.subscribe`: open the held-open control stream from `from` on a DEDICATED
    /// route (a subscribe holds the route's credit until the stream ends, so it gets its own
    /// channel, never the command channel). Returns the raw frame stream; decode each event
    /// with [`decode_subscribe_event`].
    pub async fn subscribe(&self, from: SubscribeFrom) -> Result<SubscribeStream, ConnError> {
        let params = SubscribeParams {
            lanes: None,
            limits: None,
            block_order: false,
            from: Some(match from {
                SubscribeFrom::Start => FromWire::Named("start".into()),
                SubscribeFrom::Live => FromWire::Named("live".into()),
                SubscribeFrom::Resume { cursor } => FromWire::Cursor(cursor),
                SubscribeFrom::After { wal_seq, sub_index } => {
                    FromWire::Cursor(broca_wire::CursorWire::new(wal_seq, sub_index))
                }
            }),
        };
        let body = request_body("session.subscribe", &params)?;
        // A dedicated management route for the stream (same session, own channel).
        let sub_route = self
            .conn
            .route_open_management(&self.module_id, &self.session)
            .await?;
        self.conn.subscribe(&sub_route, body).await
    }

    /// Build a `{method, params}` body, send it, and decode the typed result directly from the
    /// server's `{"result": <payload>}` envelope.
    async fn request<P, T>(
        &self,
        method: &str,
        params: &P,
        error_context: &str,
    ) -> Result<T, ConnError>
    where
        P: serde::Serialize,
        T: serde::de::DeserializeOwned,
    {
        let response = self.request_raw(method, params).await?;
        decode_result_envelope(&response, error_context)
    }

    /// `memory.report`: what the daemon's open sessions and shared caches hold in memory, for
    /// the operator. Daemon-scoped: the bound session route is only the transport attachment.
    pub async fn memory_report(&self) -> Result<crate::wire::MemoryReport, ConnError> {
        self.request(
            crate::manifest::OP_MEMORY_REPORT,
            &crate::wire::MemoryReportParams::default(),
            "decode memory.report",
        )
        .await
    }

    /// Replay a unary management operation without decoding either its reply or refusal body.
    pub async fn management_raw(
        &self,
        method: &str,
        params: &serde_json::Value,
    ) -> Result<Result<Vec<u8>, Vec<u8>>, ConnError> {
        self.conn
            .route_request_terminal(&self.cmd_route, request_body(method, params)?)
            .await
    }

    /// [`Self::management_raw`] with the caller's own reply budget, for an operation that does
    /// more work than a read.
    pub async fn management_raw_with_deadline(
        &self,
        method: &str,
        params: &serde_json::Value,
        deadline: std::time::Duration,
    ) -> Result<Result<Vec<u8>, Vec<u8>>, ConnError> {
        self.conn
            .route_request_terminal_with_deadline(
                &self.cmd_route,
                request_body(method, params)?,
                deadline,
            )
            .await
    }

    /// Return the response body unchanged so callers that need byte fidelity can read it before
    /// any JSON decoding takes place.
    async fn request_raw<P: serde::Serialize>(
        &self,
        method: &str,
        params: &P,
    ) -> Result<Vec<u8>, ConnError> {
        let body = request_body(method, params)?;
        self.conn.route_request_raw(&self.cmd_route, body).await
    }
}

fn request_body<P: serde::Serialize>(method: &str, params: &P) -> Result<Vec<u8>, ConnError> {
    let req = RequestRef { method, params };
    serde_json::to_vec(&req)
        .map_err(|error| ConnError::Transport(format!("encode {method} params: {error}")))
}

#[derive(serde::Serialize)]
struct SendRequest {
    #[serde(flatten)]
    params: SendParams,
    #[serde(skip_serializing_if = "Option::is_none")]
    plan: Option<serde_json::Value>,
}

fn send_params(spec: SendSpec<'_>) -> SendRequest {
    SendRequest {
        plan: spec.plan,
        params: SendParams {
            urgent_yield: false,
            account_route: None,
            route_decision_id: None,
            content: Vec::new(),
            directives: None,
            session_class: spec.session_class.map(str::to_owned),
            title: None,
            client_message_id: None,
            on_restart: None,
            on_spend_limit: None,
            retention: None,
            retention_policy: None,
            conversation_key: None,
            service_tier: spec.service_tier,
            reasoning_mode: None,
            prompt: spec.prompt.to_string(),
            prompt_blocks: None,
            system: spec.system.map(str::to_owned),
            send_id: spec.send_id.map(str::to_owned),
            model: Some(ModelParams {
                provider: spec.provider.to_string(),
                model: spec.model.to_string(),
                variant: spec.variant.map(str::to_owned),
            }),
            tools: spec.tools,
            tool_choice: Default::default(),
            generation: broca_protocol::request::GenerationConfig {
                max_output_tokens: spec.max_output_tokens,
                ..Default::default()
            },
            stop_when: Vec::new(),
            cache: spec.cache,
            budget: spec.budget,
            structured_output: None,
            auth: spec.auth,
            context_limit: None,
            work_class: None,
            one_shot: spec.one_shot,
            delivery: None,
            dedupe_key: None,
            expires_at_ms: None,
            template: None,
            // Inert (back-compat wire field); the coordinator decides append-vs-no-op from
            // run_id identity. A fresh send over an idle lineage auto-appends a new episode.
            append_episode: false,
            context_management: spec.context_management,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_protocol::{ContentBlock, Message, Role};

    fn assert_request_preserves_legacy_shape<P: serde::Serialize>(method: &str, params: &P) {
        let legacy = crate::wire::RouteRequest {
            method: method.to_string(),
            params: serde_json::to_value(params).unwrap(),
        };
        let legacy: serde_json::Value =
            serde_json::from_slice(&serde_json::to_vec(&legacy).unwrap()).unwrap();
        let direct: serde_json::Value =
            serde_json::from_slice(&serde_json::to_vec(&RequestRef { method, params }).unwrap())
                .unwrap();

        assert_eq!(direct, legacy);
        let envelope = direct.as_object().unwrap();
        assert_eq!(envelope.len(), 2);
        assert!(envelope.contains_key("method"));
        assert!(envelope.contains_key("params"));
    }

    #[test]
    fn unwrap_result_envelope_moves_payload_and_preserves_errors() {
        let envelope = serde_json::json!({
            "result": {
                "messages": [
                    {"ordinal": 1, "text": "hello"},
                    {"ordinal": 2, "text": "world"}
                ],
                "next": 3
            },
            "metadata": "ignored"
        });
        let legacy = envelope.get("result").cloned().unwrap();
        assert_eq!(unwrap_result_envelope(envelope).unwrap(), legacy);

        for malformed in [
            serde_json::json!({"error": "missing result"}),
            serde_json::json!(["bare", "array"]),
        ] {
            let expected = format!("response missing 'result' field: {malformed}");
            match unwrap_result_envelope(malformed).unwrap_err() {
                ConnError::Protocol(message) => assert_eq!(message, expected),
                other => panic!("unexpected envelope error: {other}"),
            }
        }
    }

    fn legacy_decode_result<T: serde::de::DeserializeOwned>(
        body: &[u8],
        error_context: &str,
    ) -> Result<T, ConnError> {
        let envelope: serde_json::Value = serde_json::from_slice(body)
            .map_err(|e| ConnError::Protocol(format!("decode route response: {e}")))?;
        let result = unwrap_result_envelope(envelope)?;
        serde_json::from_value(result)
            .map_err(|e| ConnError::Protocol(format!("{error_context}: {e}")))
    }

    fn response_body<T: serde::Serialize>(result: &T) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "result": result,
            "metadata": "ignored"
        }))
        .unwrap()
    }

    fn assert_typed_response_matches_legacy<T>(result: &T, error_context: &str)
    where
        T: serde::Serialize + serde::de::DeserializeOwned + std::fmt::Debug + PartialEq,
    {
        let body = response_body(result);
        let typed: T = decode_result_envelope(&body, error_context).unwrap();
        let legacy: T = legacy_decode_result(&body, error_context).unwrap();
        assert_eq!(typed, legacy);
        assert_eq!(&typed, result);
    }

    #[test]
    fn typed_client_decoder_accepts_an_unknown_run_status_state() {
        let body = br#"{"result":{"state":"future_runner_state","extra":"future field"}}"#;
        let status: RunStatusResponse = decode_result_envelope(body, "decode run status").unwrap();
        assert!(matches!(status, RunStatusResponse::Unknown));
    }

    #[test]
    fn unknown_send_state_uses_an_explicit_protocol_fallback() {
        let body = br#"{"result":{"state":"future_send_state"}}"#;
        let result: SendResult = decode_result_envelope(body, "decode send result").unwrap();

        assert!(matches!(result, SendResult::Unknown));
        match send_outcome(result) {
            Err(ConnError::Protocol(message)) => {
                assert!(message.contains("unrecognized runner state"));
            }
            other => panic!("unknown send state must remain non-actionable: {other:?}"),
        }
    }

    #[test]
    fn a_send_of_unknown_delivery_reaches_the_caller_without_a_run() {
        for submission_id in [None, Some("sub-r1".to_owned())] {
            let mut reply = serde_json::json!({
                "result": {"state": "finished", "delivered": {"as": "unknown"}}
            });
            if let Some(submission_id) = &submission_id {
                reply["result"]["submission_id"] = submission_id.as_str().into();
            }
            let body = serde_json::to_vec(&reply).unwrap();
            let result: SendResult = decode_result_envelope(&body, "decode send result").unwrap();
            assert_eq!(
                send_outcome(result).unwrap(),
                SendOutcome::DeliveryUnknown { submission_id }
            );
        }
    }

    #[test]
    fn unknown_send_pause_and_finish_reasons_reach_the_caller_as_unknown() {
        let body = br#"{"result":{"state":"finished","run_id":"run-1","reason":"future_finish"}}"#;
        let result: SendResult = decode_result_envelope(body, "decode send result").unwrap();
        assert_eq!(
            send_outcome(result).unwrap(),
            SendOutcome::Finished {
                run_id: "run-1".into(),
                reason: broca_protocol::OpenState::Unknown("future_finish".into()),
            }
        );

        let body =
            br#"{"result":{"state":"paused","run_id":"run-1","pause_reason":"future_pause"}}"#;
        let result: SendResult = decode_result_envelope(body, "decode send result").unwrap();
        assert_eq!(
            send_outcome(result).unwrap(),
            SendOutcome::Paused {
                run_id: "run-1".into(),
                pause_reason: broca_protocol::OpenState::Unknown("future_pause".into()),
            }
        );
    }

    #[test]
    fn typed_read_matches_legacy_double_parse() {
        let read = ReadResult {
            row_shape: None,
            history_version: 1,
            incarnation: "00112233445566778899aabbccddeeff".into(),
            next_late_after: None,
            deferred_calls: None,
            late_approvals: None,
            open_batch: None,
            // An unframed legacy log has a minted snapshot incarnation, but no lineage frame.
            lineage_id: None,
            messages: vec![broca_wire::SessionReadMessage {
                send_id: None,
                speaks_for: None,
                notice: false,
                keep: false,
                sender: None,
                notices: Vec::new(),
                created_at: None,
                completed_at: None,
                reasoning_summaries: Vec::new(),
                client_message_id: None,
                tool_times: Vec::new(),
                rich_ui: None,
                reply_method: None,
                turn_end_word: None,
                model_fallback: None,
                reply_model: None,
                written_at: None,
                delivered_as: None,
                part_keys: None,
                part_orders: Vec::new(),
                host_parts: Vec::new(),
                host_frames: None,
                joined_sends: Vec::new(),
                runner_entry: None,
                file_names: Vec::new(),
                changed_by: Vec::new(),
                run: None,
                ordinal: 7,
                mid: "m7".into(),
                message: Message::new(
                    Role::User,
                    vec![ContentBlock::Text {
                        text: "paged payload".into(),
                    }],
                ),
                tool_calls: Vec::new(),
                described: None,
                digest: None,
                part_digests: None,
            }],
            next_from_ordinal: Some(8),
            head: Some(broca_wire::CursorWire::new(11, 2)),
            lineage_state: broca_wire::SessionReadLineageState {
                last_run_id: Some("run-1".into()),
                state: "idle".into(),
                reason: Some("completed".into()),
                error: None,
                usage: None,
            },
            // Absent: a legacy page predates the tools opt-in, so it never carries them.
            tools: None,
            tools_run_id: None,
        };
        assert_typed_response_matches_legacy(&read, "decode session.read");
    }

    #[test]
    fn generic_typed_decoder_supports_every_other_unary_result() {
        assert_typed_response_matches_legacy(
            &SendResult::Finished {
                run_id: "run-1".into(),
                reason: broca_protocol::RunFinishReason::Interrupted.into(),
            },
            "decode finished send result",
        );
        assert_typed_response_matches_legacy(
            &SendResult::Active {
                run_id: "run-1".into(),
            },
            "decode send result",
        );
        assert_typed_response_matches_legacy(
            &ImportResult {
                run_id: "run-import".into(),
                synthesized_tool_results: 1,
                dropped_orphan_tool_results: 2,
                dropped_system_messages: Some(3),
                already_imported: false,
            },
            "decode session.import",
        );
        assert_typed_response_matches_legacy(
            &StatusResponse::Active {
                run_id: "run-1".into(),
                step: 4,
            },
            "decode status",
        );
        assert_typed_response_matches_legacy(&RunStatusResponse::Unknown, "decode run_status");
        assert_typed_response_matches_legacy(&CancelResponse::Ack, "decode cancel");
        assert_typed_response_matches_legacy(&RetractResponse::Retracted, "decode retract");
    }

    #[test]
    fn typed_decoder_preserves_legacy_envelope_errors() {
        for (body, expected) in [
            (
                br#"{"error":"missing result"}"#.as_slice(),
                "response missing 'result' field: {\"error\":\"missing result\"}",
            ),
            (
                br#"["bare","array"]"#.as_slice(),
                "response missing 'result' field: [\"bare\",\"array\"]",
            ),
            (
                br#"{"result":"#.as_slice(),
                "decode route response: EOF while parsing a value at line 1 column 10",
            ),
            (
                br#"{"result":false}"#.as_slice(),
                "decode session.read: invalid type: boolean `false`, expected struct SessionReadResponse",
            ),
        ] {
            let error = decode_result_envelope::<ReadResult>(body, "decode session.read")
                .expect_err("fixture must fail");
            match error {
                ConnError::Protocol(message) => assert_eq!(message, expected),
                other => panic!("unexpected envelope error: {other}"),
            }
        }
    }

    #[test]
    fn session_send_body_keeps_class_and_fetch_plan() {
        let plan = serde_json::json!({"tool_items": [{"provider": "aft", "preset": "reader"}]});
        let params = send_params(SendSpec {
            prompt: "hello",
            system: None,
            provider: "provider",
            model: "model",
            variant: None,
            service_tier: None,
            tools: None,
            send_id: None,
            max_output_tokens: Some(32),
            cache: None,
            budget: None,
            auth: None,
            one_shot: None,
            context_management: None,
            session_class: Some("acceptance"),
            plan: Some(plan.clone()),
        });
        let body = request_body("session.send", &params).unwrap();
        let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(request["params"]["session_class"], "acceptance");
        assert_eq!(request["params"]["plan"], plan);
        assert!(request["params"].get("tools").is_none());
    }

    #[test]
    fn session_send_body_keeps_output_cap_and_cache_key_verbatim() {
        let cache_key = "shared:prompt/東京:\"quoted\"\\path";
        let params = send_params(SendSpec {
            prompt: "test prompt",
            system: None,
            provider: "provider",
            model: "model",
            variant: None,
            service_tier: None,
            tools: None,
            send_id: None,
            max_output_tokens: Some(137),
            cache: Some({
                let mut cache = cortexkit_role_llm_runner::cache::Cache::default();
                cache.ttl = Some(cortexkit_role_llm_runner::cache::Ttl::Long);
                cache.key = Some(cache_key.into());
                cache
            }),
            budget: None,
            auth: None,
            one_shot: None,
            context_management: None,
            session_class: None,
            plan: None,
        });
        let body = request_body("session.send", &params).unwrap();
        let request: serde_json::Value = serde_json::from_slice(&body).unwrap();

        assert_eq!(request["method"], "session.send");
        assert_eq!(request["params"]["generation"]["max_output_tokens"], 137);
        assert_eq!(request["params"]["cache"]["key"], cache_key);
        assert!(request["params"].get("plan").is_none());
        assert!(request["params"].get("session_class").is_none());
        assert!(body
            .windows(b"\"max_output_tokens\":137".len())
            .any(|window| window == b"\"max_output_tokens\":137"));
        let exact_key_bytes = serde_json::to_vec(cache_key).unwrap();
        assert!(body
            .windows(exact_key_bytes.len())
            .any(|window| window == exact_key_bytes));
    }

    #[test]
    fn request_ref_preserves_import_and_send_json_shapes() {
        let import = ImportParams {
            messages: vec![
                Message::new(
                    Role::User,
                    vec![ContentBlock::Text {
                        text: "hello, 世界 🧪".into(),
                    }],
                ),
                Message::new(
                    Role::Assistant,
                    vec![ContentBlock::Text {
                        text: "réponse".into(),
                    }],
                ),
            ],
            import_id: "import-1".into(),
            origin: ImportOriginParams {
                kind: ImportOriginKind::Import,
                source_ref: "fixture://unicode".into(),
            },
        };
        assert_request_preserves_legacy_shape("session.import", &import);

        let send = SendParams {
            urgent_yield: false,
            account_route: None,
            route_decision_id: None,
            content: Vec::new(),
            directives: None,
            session_class: None,
            title: None,
            on_restart: None,
            on_spend_limit: None,
            retention: None,
            retention_policy: None,
            conversation_key: None,
            service_tier: None,
            reasoning_mode: None,
            prompt: "ship it 🦀".into(),
            prompt_blocks: None,
            system: Some("be concise".into()),
            send_id: Some("send-1".into()),
            model: Some(ModelParams {
                provider: "provider".into(),
                model: "model".into(),
                variant: None,
            }),
            tools: None,
            tool_choice: Default::default(),
            generation: Default::default(),
            stop_when: Vec::new(),
            cache: None,
            budget: None,
            structured_output: None,
            auth: None,
            context_limit: None,
            work_class: None,
            one_shot: None,
            delivery: None,
            dedupe_key: None,
            expires_at_ms: None,
            template: None,
            append_episode: false,
            context_management: None,
            client_message_id: None,
        };
        assert_request_preserves_legacy_shape("session.send", &send);

        let result = RunResultParams {
            run_id: "run-1".into(),
        };
        let request: serde_json::Value = serde_json::from_slice(
            &serde_json::to_vec(&RequestRef {
                method: "run.result",
                params: &result,
            })
            .unwrap(),
        )
        .unwrap();
        assert_eq!(
            request,
            serde_json::json!({"method": "run.result", "params": {"run_id": "run-1"}})
        );
    }
}
