//! ck-bus JWT custody and the real JetStream claim-check adapter.
//!
//! ck-bus keeps exactly one current user key per module: every `ckbus.credential` call mints
//! the next key and retires the one before it. So the process holds one [`CredentialHolder`],
//! made once at boot, and every NATS connection it opens authenticates through it. Two
//! holders in one process would retire each other's keys on every issue.

use crate::account_routing::ListingCache;
use crate::bus_events::{now_ms, BusConnection, BusConnector};
use crate::grant_revokes::{self, Applied, Delivery, Inbox, InitialDrain};
use async_nats::jetstream::consumer::PullConsumer;
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine};
use broca_protocol::BindIdentity;
use broca_store::bus_events::{BusPublisher, Publication};
use broca_subc::{connection::RouteOpenRetry, SubcConnection};
use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_nats::{
    CloseOutcome, ConnectConfig, NatsConnection, NatsConnectionState, NatsStream,
};
use cortexkit_bus_trait::{DurableOwner, PublishReceipt, Stream, StreamCursor};
use futures::StreamExt;
use serde::Deserialize;
use std::{
    collections::HashMap,
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::sync::{watch, Mutex};

mod reconnect_log;
mod routing_hints;
use reconnect_log::ReconnectLog;
use routing_hints::LiveMessages;

/// ck-bus's answer when the named key is no longer the module's current one.
pub const CODE_SUPERSEDED: &str = "ckbus_credential_superseded";
/// ck-bus's renewal answer for a key it has revoked.
pub const CODE_REVOKED: &str = "ckbus_credential_revoked";
/// ck-bus's answer when the supervisor shows no live generation for this module, which
/// means this process is being replaced.
pub const CODE_GENERATION_NOT_LIVE: &str = "ckbus_generation_not_live";

/// Renew a credential this long before its JWT expires.
const RENEW_MARGIN_MS: u64 = 300_000;
/// How soon to try a renewal again after one failed while the JWT is still valid.
const RENEW_RETRY_MS: u64 = 30_000;
/// First and longest wait between failed `ckbus.credential` issues.
const ISSUE_BACKOFF_FIRST: Duration = Duration::from_secs(1);
const ISSUE_BACKOFF_CAP: Duration = Duration::from_secs(60);

// Credential bodies deliberately have no Debug implementation and are never logged.
#[derive(Clone, Deserialize)]
struct Credential {
    jwt: String,
    exp: u64,
    acct: String,
    inbox_prefix: String,
    server_url: String,
    credential_public: String,
}

impl Credential {
    fn refresh_at_ms(&self) -> u64 {
        self.exp
            .saturating_mul(1000)
            .saturating_sub(RENEW_MARGIN_MS)
    }
    fn expired(&self) -> bool {
        self.exp.saturating_mul(1000) <= now_ms()
    }
}

/// Why a ck-bus credential call failed. A refusal keeps ck-bus's own code and message, so
/// the log names the cause and the holder can tell a retired key from an outage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CkbusError {
    /// ck-bus answered with a typed refusal.
    Refused {
        method: &'static str,
        code: String,
        message: String,
    },
    /// No answer arrived in time.
    TimedOut { method: &'static str },
    /// The `ckbus` route could not be opened or the request could not be carried.
    RouteUnavailable {
        method: &'static str,
        detail: String,
    },
    /// ck-bus answered, but not in the documented shape.
    Malformed {
        method: &'static str,
        what: &'static str,
    },
    /// ck-bus reported this process's generation is not live; the holder makes no further
    /// ck-bus calls in this process.
    Stopped,
    /// A recent issue failed, and the next is not due yet.
    Backoff,
}

impl CkbusError {
    fn code(&self) -> Option<&str> {
        match self {
            Self::Refused { code, .. } => Some(code),
            _ => None,
        }
    }
    /// The named key is retired: every connection must move to a freshly issued one.
    fn key_retired(&self) -> bool {
        matches!(self.code(), Some(CODE_SUPERSEDED | CODE_REVOKED))
    }
    fn generation_not_live(&self) -> bool {
        self.code() == Some(CODE_GENERATION_NOT_LIVE)
    }
    fn method(&self) -> Option<&'static str> {
        match self {
            Self::Refused { method, .. }
            | Self::TimedOut { method }
            | Self::RouteUnavailable { method, .. }
            | Self::Malformed { method, .. } => Some(method),
            Self::Stopped | Self::Backoff => None,
        }
    }
    /// What distinguishes one cause from another for logging: the refusal code, not its
    /// message, which may carry a changing detail.
    fn cause(&self) -> String {
        match self {
            Self::Refused { code, .. } => format!("refused:{code}"),
            Self::TimedOut { .. } => "timed_out".into(),
            Self::RouteUnavailable { .. } => "route_unavailable".into(),
            Self::Malformed { what, .. } => format!("malformed:{what}"),
            Self::Stopped => "stopped".into(),
            Self::Backoff => "backoff".into(),
        }
    }
}

impl std::fmt::Display for CkbusError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused {
                method,
                code,
                message,
            } => write!(f, "{method} refused with {code}: {message}"),
            Self::TimedOut { method } => write!(f, "{method} timed out"),
            Self::RouteUnavailable { method, detail } => {
                write!(f, "{method}: ckbus route unavailable: {detail}")
            }
            Self::Malformed { method, what } => write!(f, "{method}: malformed reply: {what}"),
            Self::Stopped => {
                f.write_str("ck-bus credentials stopped: this process's generation is not live")
            }
            Self::Backoff => f.write_str("ck-bus credential issue is backing off after a failure"),
        }
    }
}

impl std::error::Error for CkbusError {}

struct Credentials {
    conn: Arc<SubcConnection>,
    bind: BindIdentity,
}
#[async_trait]
trait CredentialRoute: Send + Sync {
    async fn call(
        &self,
        method: &'static str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, CkbusError>;
}
impl Credentials {
    fn new(conn: Arc<SubcConnection>) -> Self {
        Self {
            conn,
            bind: BindIdentity::new("/", "broca", "bus-events"),
        }
    }
}
#[async_trait]
impl CredentialRoute for Credentials {
    async fn call(
        &self,
        method: &'static str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, CkbusError> {
        let request = serde_json::to_vec(&serde_json::json!({"method":method,"params":params}))
            .map_err(|_| CkbusError::Malformed {
                method,
                what: "request could not be encoded",
            })?;
        let mut upgrade = broca_subc::daemon_upgrade::Retry::default();
        let body = loop {
            let opening = self.conn.route_open_management_within(
                "ckbus",
                &self.bind,
                RouteOpenRetry {
                    budget: Duration::from_secs(5),
                    max_interval: Duration::from_millis(250),
                },
            );
            let route = match upgrade.deadline() {
                Some(deadline) => tokio::time::timeout_at(deadline, opening)
                    .await
                    .map_err(|_| CkbusError::TimedOut { method })?,
                None => opening.await,
            }
            .map_err(|error| CkbusError::RouteUnavailable {
                method,
                detail: error.to_string(),
            })?;
            let answer = tokio::time::timeout(
                Duration::from_secs(5),
                self.conn.route_request_terminal(&route, request.clone()),
            )
            .await;
            let _ = self.conn.route_close(&route).await;
            match answer {
                Err(_) => return Err(CkbusError::TimedOut { method }),
                Ok(Err(error)) => {
                    return Err(CkbusError::RouteUnavailable {
                        method,
                        detail: error.to_string(),
                    })
                }
                Ok(Ok(Err(refusal))) => {
                    if upgrade.after_frame(&refusal, &self.conn).await {
                        continue;
                    }
                    return Err(refusal_of(method, &refusal));
                }
                Ok(Ok(Ok(body))) => break body,
            }
        };
        let value: serde_json::Value =
            serde_json::from_slice(&body).map_err(|_| CkbusError::Malformed {
                method,
                what: "response is not JSON",
            })?;
        value.get("result").cloned().ok_or(CkbusError::Malformed {
            method,
            what: "response has no result",
        })
    }
}

/// A typed `ERROR` frame body as a refusal, keeping its code and message.
fn refusal_of(method: &'static str, body: &[u8]) -> CkbusError {
    match serde_json::from_slice::<subc_protocol::ErrorBody>(body) {
        Ok(error) => CkbusError::Refused {
            method,
            code: error.code,
            message: error.message,
        },
        Err(_) => CkbusError::Refused {
            method,
            code: "unstructured".into(),
            message: String::from_utf8_lossy(body).into_owned(),
        },
    }
}

async fn issue(route: &dyn CredentialRoute) -> Result<Credential, CkbusError> {
    const METHOD: &str = "ckbus.credential";
    serde_json::from_value(route.call(METHOD, serde_json::json!({})).await?).map_err(|_| {
        CkbusError::Malformed {
            method: METHOD,
            what: "credential fields missing or mistyped",
        }
    })
}
async fn renew(
    route: &dyn CredentialRoute,
    credential: &Credential,
) -> Result<Credential, CkbusError> {
    const METHOD: &str = "ckbus.credential_renew";
    let value = route
        .call(
            METHOD,
            serde_json::json!({"credential_public":credential.credential_public}),
        )
        .await?;
    if value["credential_public"].as_str() != Some(&credential.credential_public) {
        return Err(CkbusError::Malformed {
            method: METHOD,
            what: "renewal changed the credential public key",
        });
    }
    let (Some(jwt), Some(exp)) = (value["jwt"].as_str(), value["exp"].as_u64()) else {
        return Err(CkbusError::Malformed {
            method: METHOD,
            what: "renewal has no jwt or exp",
        });
    };
    let mut renewed = credential.clone();
    renewed.jwt = jwt.into();
    renewed.exp = exp;
    Ok(renewed)
}
async fn nonce_signature(
    route: &dyn CredentialRoute,
    public: &str,
    nonce: &[u8],
) -> Result<Vec<u8>, CkbusError> {
    const METHOD: &str = "ckbus.nonce_sign";
    let result = route
        .call(
            METHOD,
            serde_json::json!({"credential_public":public,"nonce_b64":STANDARD.encode(nonce)}),
        )
        .await?;
    let signature =
        result
            .get("signature_b64")
            .and_then(|v| v.as_str())
            .ok_or(CkbusError::Malformed {
                method: METHOD,
                what: "signature_b64 absent",
            })?;
    STANDARD
        .decode(signature)
        .map_err(|_| CkbusError::Malformed {
            method: METHOD,
            what: "signature_b64 is not base64",
        })
}

/// Logs each ck-bus failure once per distinct cause and method, so a connection retrying
/// every few seconds leaves one WARN line rather than one per attempt. A success on a method
/// clears its entry, so the same cause returning later is logged again.
#[derive(Default)]
struct WarnOnce(std::sync::Mutex<HashMap<&'static str, String>>);
impl WarnOnce {
    /// Returns whether this failure was logged.
    fn failed(&self, error: &CkbusError) -> bool {
        let Some(method) = error.method() else {
            return false;
        };
        let cause = error.cause();
        let mut seen = self.0.lock().unwrap();
        if seen.get(method) == Some(&cause) {
            return false;
        }
        seen.insert(method, cause);
        drop(seen);
        tracing::warn!(target: "bus", method, code = error.code().unwrap_or(""), %error, "ck-bus credential call failed");
        true
    }
    fn succeeded(&self, method: &'static str) {
        self.0.lock().unwrap().remove(method);
    }
}

struct HolderState {
    current: Option<Credential>,
    /// Set by `ckbus_generation_not_live`: this process is stale, so it stops calling ck-bus.
    stopped: bool,
    /// No issue is attempted before this, after a failed one.
    issue_after: Option<tokio::time::Instant>,
    issue_backoff: Duration,
    /// No renewal is attempted before this, after one failed while the JWT still worked.
    renew_after: Option<tokio::time::Instant>,
    /// The retired key the latest re-issue replaced, so its WARN is written once.
    reissued_for: Option<String>,
}

/// The process's one ck-bus credential: issued on first use, renewed before it expires, and
/// re-issued once, for every connection at once, when ck-bus says its key is retired.
///
/// Every ck-bus call that reads or replaces the credential runs under one lock, so concurrent
/// callers that find the same key retired cause one `ckbus.credential` issue between them:
/// the first issues, and the rest find the key already replaced.
pub struct CredentialHolder {
    route: Arc<dyn CredentialRoute>,
    state: Mutex<HolderState>,
    warnings: WarnOnce,
    reconnect_log: Arc<ReconnectLog>,
}

impl CredentialHolder {
    /// Create the process's holder. Call it once at boot and share the result with every
    /// connection: ck-bus revokes the previous key whenever any holder issues a new one.
    pub fn new(conn: Arc<SubcConnection>) -> Arc<Self> {
        Self::with_route(Arc::new(Credentials::new(conn)))
    }

    fn with_route(route: Arc<dyn CredentialRoute>) -> Arc<Self> {
        Arc::new(Self {
            route,
            state: Mutex::new(HolderState {
                current: None,
                stopped: false,
                issue_after: None,
                issue_backoff: ISSUE_BACKOFF_FIRST,
                renew_after: None,
                reissued_for: None,
            }),
            warnings: WarnOnce::default(),
            reconnect_log: Arc::new(ReconnectLog::default()),
        })
    }

    /// Forgets the wait after a refused issue, so the next caller asks ck-bus at once.
    async fn forget_backoff(&self) {
        let mut state = self.state.lock().await;
        state.issue_after = None;
        state.issue_backoff = ISSUE_BACKOFF_FIRST;
    }

    /// The live credential: issued if there is none, renewed when it is near expiry.
    async fn current(&self) -> Result<Credential, CkbusError> {
        let mut state = self.state.lock().await;
        if state.stopped {
            return Err(CkbusError::Stopped);
        }
        let Some(credential) = state.current.clone() else {
            return self.issue_locked(&mut state).await;
        };
        if credential.refresh_at_ms() > now_ms() {
            return Ok(credential);
        }
        // A renewal failed a moment ago while the JWT still works. Each attempt holds this lock
        // for up to the route's whole budget, and every publish and handshake needs the lock,
        // so the renewal is tried again only once its retry delay has passed.
        if !credential.expired()
            && state
                .renew_after
                .is_some_and(|at| tokio::time::Instant::now() < at)
        {
            return Ok(credential);
        }
        match renew(self.route.as_ref(), &credential).await {
            Ok(renewed) => {
                self.warnings.succeeded("ckbus.credential_renew");
                state.renew_after = None;
                state.current = Some(renewed.clone());
                Ok(renewed)
            }
            Err(error) => {
                self.warnings.failed(&error);
                if error.generation_not_live() {
                    self.stop(&mut state);
                    Err(error)
                } else if error.key_retired() {
                    self.retire_locked(&mut state, &credential.credential_public, &error)
                        .await
                } else if credential.expired() {
                    state.current = None;
                    self.issue_locked(&mut state).await
                } else {
                    // An outage, not a retired key: the JWT still works, and the first caller
                    // after the retry delay tries the renewal again.
                    state.renew_after =
                        Some(tokio::time::Instant::now() + Duration::from_millis(RENEW_RETRY_MS));
                    Ok(credential)
                }
            }
        }
    }

    /// Replace `stale_public`, which ck-bus reported retired with `cause`, unless another
    /// caller already has. Every connection then moves to the one fresh key.
    async fn refetch(
        &self,
        stale_public: &str,
        cause: &CkbusError,
    ) -> Result<Credential, CkbusError> {
        let mut state = self.state.lock().await;
        if state.stopped {
            return Err(CkbusError::Stopped);
        }
        self.retire_locked(&mut state, stale_public, cause).await
    }

    async fn retire_locked(
        &self,
        state: &mut HolderState,
        stale_public: &str,
        cause: &CkbusError,
    ) -> Result<Credential, CkbusError> {
        if let Some(current) = state
            .current
            .as_ref()
            .filter(|c| c.credential_public != stale_public)
        {
            return Ok(current.clone());
        }
        state.current = None;
        if state.reissued_for.as_deref() != Some(stale_public) {
            state.reissued_for = Some(stale_public.to_owned());
            tracing::warn!(target: "bus", method = cause.method().unwrap_or(""), code = cause.code().unwrap_or(""), "ck-bus retired this process's credential; re-issuing one for every connection");
        }
        self.issue_locked(state).await
    }

    async fn issue_locked(&self, state: &mut HolderState) -> Result<Credential, CkbusError> {
        if state
            .issue_after
            .is_some_and(|at| tokio::time::Instant::now() < at)
        {
            return Err(CkbusError::Backoff);
        }
        match issue(self.route.as_ref()).await {
            Ok(credential) => {
                self.warnings.succeeded("ckbus.credential");
                state.issue_after = None;
                state.issue_backoff = ISSUE_BACKOFF_FIRST;
                state.renew_after = None;
                state.current = Some(credential.clone());
                Ok(credential)
            }
            Err(error) => {
                self.warnings.failed(&error);
                if error.generation_not_live() {
                    self.stop(state);
                } else {
                    self.reconnect_log.credential_issue_failed();
                    state.issue_after = Some(tokio::time::Instant::now() + state.issue_backoff);
                    state.issue_backoff = (state.issue_backoff * 2).min(ISSUE_BACKOFF_CAP);
                }
                Err(error)
            }
        }
    }

    fn stop(&self, state: &mut HolderState) {
        if !state.stopped {
            state.stopped = true;
            state.current = None;
            tracing::warn!(target: "bus", "ck-bus reports this process's generation is not live; no credential is issued or renewed again in this process");
        }
    }

    /// Answer a broker's connect nonce: the current JWT and the nonce signed with its key.
    /// A key ck-bus reports retired is replaced, once for every connection, and the nonce is
    /// signed again with the replacement, so a connection the broker kicked reconnects
    /// naming the current key.
    async fn authenticate(&self, nonce: &[u8]) -> Result<(Credential, Vec<u8>), CkbusError> {
        let credential = self.current().await?;
        let error = match nonce_signature(self.route.as_ref(), &credential.credential_public, nonce)
            .await
        {
            Ok(signature) => {
                self.warnings.succeeded("ckbus.nonce_sign");
                return Ok((credential, signature));
            }
            Err(error) => error,
        };
        self.warnings.failed(&error);
        if error.generation_not_live() {
            self.stop(&mut *self.state.lock().await);
            return Err(error);
        }
        if !error.key_retired() {
            return Err(error);
        }
        let fresh = self.refetch(&credential.credential_public, &error).await?;
        match nonce_signature(self.route.as_ref(), &fresh.credential_public, nonce).await {
            Ok(signature) => {
                self.warnings.succeeded("ckbus.nonce_sign");
                Ok((fresh, signature))
            }
            Err(error) => {
                self.warnings.failed(&error);
                Err(error)
            }
        }
    }
}

pub struct NatsPublisher {
    pub stream: NatsStream,
    pub account: AccountNames,
    pub connection: NatsConnection,
}
#[async_trait]
impl BusPublisher for NatsPublisher {
    async fn publish(&self, event: &Publication) -> Result<PublishReceipt, String> {
        if event.inline {
            return self.publish_inline(event).await;
        }
        self.stream
            .publish(
                &event.subject,
                &event.event_key,
                event.digest(),
                event.headers.clone(),
            )
            .await
            .map_err(|_| "ckbus publish failed".into())
    }
}
impl NatsPublisher {
    /// Publish `event` with its body as the payload and its event key as the NATS message id
    /// (which JetStream deduplicates on), as `BusClient::publish_event` in the
    /// `cortexkit-bus-client` crate publishes other modules' events. The stream's own `publish`
    /// sends an empty payload carrying the body's digest, which suits run events (read back with
    /// `run.event.get`) but would put no notice in a send state message.
    async fn publish_inline(&self, event: &Publication) -> Result<PublishReceipt, String> {
        let mut headers = async_nats::HeaderMap::new();
        headers.insert(
            async_nats::header::NATS_MESSAGE_ID,
            event.event_key.as_str(),
        );
        for (name, value) in &event.headers {
            if name.eq_ignore_ascii_case(async_nats::header::NATS_MESSAGE_ID.as_ref()) {
                return Err("an inline publication's header collides with its message id".into());
            }
            let name = name
                .parse::<async_nats::header::HeaderName>()
                .map_err(|_| "invalid NATS header name")?;
            headers.insert(name, value.as_str());
        }
        let ack = async_nats::jetstream::new(self.connection.client())
            .publish_with_headers(event.subject.clone(), headers, event.body.clone().into())
            .await
            .map_err(|_| "ckbus publish failed")?
            .await
            .map_err(|_| "ckbus publish failed")?;
        Ok(PublishReceipt::new(ack.sequence, ack.duplicate))
    }

    /// Connect using `credential`'s inbox prefix. Every handshake, including each reconnect
    /// async-nats makes on its own, asks `holder` for the JWT and nonce signature, so a
    /// reconnect presents the current key and JWT rather than the ones this connection
    /// started with.
    async fn connect(
        holder: Arc<CredentialHolder>,
        credential: &Credential,
    ) -> Result<Self, String> {
        let config = ConnectConfig::new(&credential.credential_public)
            .map_err(|_| "invalid ckbus credential public key")?;
        if config.inbox_prefix() != credential.inbox_prefix {
            return Err("ckbus inbox prefix does not match credential".into());
        }
        let account =
            AccountNames::derive(&credential.acct).map_err(|_| "invalid ckbus account")?;
        let observe = holder.reconnect_log.observe_dial();
        let hint_subject = routing_hints::subject(&account).ok();
        let options = async_nats::ConnectOptions::with_auth_callback(move |nonce| {
            let holder = holder.clone();
            // async-nats requires a Sync future; a JoinHandle wraps the Send-only subc RPC future.
            let handshake = tokio::spawn(async move { holder.authenticate(&nonce).await });
            async move {
                let (credential, signature) = handshake
                    .await
                    .map_err(async_nats::AuthError::new)?
                    .map_err(async_nats::AuthError::new)?;
                let mut auth = async_nats::Auth::new();
                auth.jwt = Some(credential.jwt);
                auth.signature = Some(signature);
                Ok(auth)
            }
        })
        .connection_timeout(Duration::from_secs(5));
        let conn = NatsConnection::connect_observed(
            &credential.server_url,
            options,
            config,
            None,
            move |event| {
                if !hint_subject
                    .as_deref()
                    .is_some_and(|subject| routing_hints::subscription_denied(&event, subject))
                {
                    observe(event);
                }
            },
        )
        .await
        .map_err(|_| "ckbus connect failed")?;
        Ok(Self {
            stream: conn.stream(account.streams().event.clone()),
            account,
            connection: conn,
        })
    }
}

/// One live broker connection, bound to the key whose inbox prefix it subscribes under.
#[async_trait]
trait Link: Send + Sync {
    fn credential_public(&self) -> &str;
    fn closed(&self) -> bool;
    async fn publish(&self, event: &Publication) -> Result<PublishReceipt, String>;
    async fn publish_live(&self, subject: &str, body: Vec<u8>) -> Result<(), String>;
    async fn attach_live(&self, subject: &str) -> Result<LiveMessages, String>;
    async fn attach_compaction(&self) -> Result<Box<dyn StreamCursor>, String>;
    async fn attach_revokes(&self) -> Result<PullConsumer, String>;
    async fn close(&self, deadline: Duration) -> Result<CloseOutcome, String>;
}

/// Opens [`Link`]s; a seam so tests can stand in for the broker.
#[async_trait]
trait Dialer: Send + Sync {
    async fn dial(
        &self,
        holder: &Arc<CredentialHolder>,
        credential: &Credential,
    ) -> Result<Box<dyn Link>, String>;
}

struct NatsLink {
    publisher: NatsPublisher,
    credential_public: String,
}
#[async_trait]
impl Link for NatsLink {
    fn credential_public(&self) -> &str {
        &self.credential_public
    }
    fn closed(&self) -> bool {
        *self.publisher.connection.connection_state().borrow() == NatsConnectionState::Closed
    }
    async fn publish(&self, event: &Publication) -> Result<PublishReceipt, String> {
        self.publisher.publish(event).await
    }
    async fn publish_live(&self, subject: &str, body: Vec<u8>) -> Result<(), String> {
        self.publisher
            .connection
            .client()
            .publish(subject.to_owned(), body.into())
            .await
            .map_err(|_| "ckbus live publish failed".into())
    }
    async fn attach_live(&self, subject: &str) -> Result<LiveMessages, String> {
        let subscription = self
            .publisher
            .connection
            .client()
            .subscribe(subject.to_owned())
            .await
            .map_err(|_| "ckbus live subscription unavailable")?;
        Ok(Box::pin(subscription))
    }
    async fn attach_compaction(&self) -> Result<Box<dyn StreamCursor>, String> {
        attach_compaction(&self.publisher.connection, &self.publisher.account).await
    }
    async fn attach_revokes(&self) -> Result<PullConsumer, String> {
        event_consumer(
            &self.publisher.connection,
            &self.publisher.account,
            grant_revokes::DURABLE,
        )
        .await
    }
    async fn close(&self, deadline: Duration) -> Result<CloseOutcome, String> {
        self.publisher
            .connection
            .close(deadline)
            .await
            .map_err(|_| "ckbus close failed".into())
    }
}

struct NatsDialer;
#[async_trait]
impl Dialer for NatsDialer {
    async fn dial(
        &self,
        holder: &Arc<CredentialHolder>,
        credential: &Credential,
    ) -> Result<Box<dyn Link>, String> {
        Ok(Box::new(NatsLink {
            publisher: NatsPublisher::connect(holder.clone(), credential).await?,
            credential_public: credential.credential_public.clone(),
        }))
    }
}

/// Account discovery is independent of connecting to NATS, so broker outages still queue events.
pub struct NatsConnector {
    holder: Arc<CredentialHolder>,
    dialer: Arc<dyn Dialer>,
    publisher: Mutex<Option<Arc<LazyPublisher>>>,
    publisher_changed: watch::Sender<()>,
    try_again: Arc<tokio::sync::Notify>,
}
impl NatsConnector {
    /// `holder` is the process's one credential holder; see [`CredentialHolder::new`].
    pub fn new(holder: Arc<CredentialHolder>) -> Self {
        Self {
            holder,
            dialer: Arc::new(NatsDialer),
            publisher: Mutex::new(None),
            publisher_changed: watch::Sender::default(),
            try_again: Arc::default(),
        }
    }

    /// Wakes the event service to connect at once, when something it waited for is there.
    pub fn try_again_signal(&self) -> Arc<tokio::sync::Notify> {
        self.try_again.clone()
    }

    /// ck-bus can't issue a login while the vault is locked, which can last hours, so by the time
    /// it opens the delays between tries have grown to a minute each, and turns that start
    /// meanwhile would go unreported. The first listing of the sign-ins says that it's open.
    pub async fn connect_when_the_vault_opens(&self, listing: &ListingCache) {
        let mut changed = listing.watch();
        while listing.get().is_none() {
            if changed.changed().await.is_err() {
                return;
            }
        }
        self.try_again_now().await;
    }

    /// Connects without waiting out the delay after the last refusal.
    async fn try_again_now(&self) {
        self.holder.forget_backoff().await;
        self.try_again.notify_one();
    }

    /// The event publisher and `m_broca` pull consumer share this NATS link. The late-results
    /// feed uses SUBC provider routes, not a bus connection.
    pub(crate) fn bus_unreachable(&self) -> bool {
        self.holder.reconnect_log.bus_unreachable()
    }

    /// The one shared publisher, made by `connect` when there is none yet.
    async fn shared_publisher(&self) -> Result<Arc<LazyPublisher>, String> {
        if let Some(publisher) = self.publisher.lock().await.clone() {
            return Ok(publisher);
        }
        self.connect().await?;
        self.publisher
            .lock()
            .await
            .clone()
            .ok_or_else(|| "ckbus publisher absent".into())
    }

    pub fn spawn_grant_revokes(
        self: &Arc<Self>,
        store: Arc<broca_store::grants::GrantsStore>,
        drain: Arc<InitialDrain>,
        stop: tokio_util::sync::CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        let connector = self.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = stop.cancelled() => (),
                _ = grant_revokes::run(&store, &drain, crate::llm_tools::held::epoch_ms, || connector.revoke_inbox()) => (),
            }
        })
    }

    async fn revoke_inbox(&self) -> Result<Box<dyn Inbox>, String> {
        let publisher = self.shared_publisher().await?;
        let link = publisher.connected_link().await?;
        let consumer = match link.attach_revokes().await {
            Ok(consumer) => consumer,
            Err(error) => {
                // A missing durable is a topology problem, not a reason to interrupt
                // everyone else using this connection. Replace it only if it cannot reconnect.
                if link.closed() {
                    publisher.redial_after(&link).await;
                }
                return Err(error);
            }
        };
        let confirmation_subject = publisher
            .account
            .event_subject_with_reader("broca", "grant_revoke_applied", 1, "cingulate")
            .map_err(|error| error.to_string())?;
        let revoke_subject = publisher
            .account
            .event_subject_with_reader("cingulate", "grant_revoke", 1, "broca")
            .map_err(|error| error.to_string())?;
        Ok(Box::new(RevokeInbox {
            consumer,
            publisher,
            confirmation_subject,
            revoke_subject,
        }))
    }
}

struct RevokeInbox {
    consumer: PullConsumer,
    publisher: Arc<LazyPublisher>,
    confirmation_subject: String,
    revoke_subject: String,
}

#[async_trait]
impl Inbox for RevokeInbox {
    async fn pull(&self, draining: bool) -> Result<Option<Box<dyn Delivery>>, String> {
        // Check for a backlog immediately on startup. Once caught up, let the broker wait
        // for the next event instead of sending repeated no-wait requests to an idle durable.
        let expires = Duration::from_secs(1);
        let mut batch = if draining {
            self.consumer
                .fetch()
                .max_messages(1)
                .expires(expires)
                .messages()
                .await
        } else {
            self.consumer
                .batch()
                .max_messages(1)
                .expires(expires)
                .messages()
                .await
        }
        .map_err(|error| format!("pull {}: {error}", grant_revokes::DURABLE))?;
        // The broker expires an empty batch. If it never answers, reconnect with backoff
        // rather than treating the client's local timeout as an empty broker response.
        let Some(message) = tokio::time::timeout(expires + Duration::from_secs(2), batch.next())
            .await
            .map_err(|_| format!("{} pull timed out", grant_revokes::DURABLE))?
            .transpose()
            .map_err(|error| format!("read {}: {error}", grant_revokes::DURABLE))?
        else {
            return Ok(None);
        };
        let info = message
            .info()
            .map_err(|_| "grant revoke is missing JetStream delivery metadata")?;
        if message.subject.as_str() != self.revoke_subject
            || info.stream != self.publisher.account.streams().event
            || info.consumer != grant_revokes::DURABLE
        {
            return Err("grant revoke delivery does not match the bound consumer".into());
        }
        let sequence = info.stream_sequence;
        Ok(Some(Box::new(RevokeDelivery { message, sequence })))
    }

    async fn is_empty(&self) -> Result<bool, String> {
        let info = self
            .consumer
            .get_info()
            .await
            .map_err(|error| format!("read {} backlog: {error}", grant_revokes::DURABLE))?;
        Ok(info.num_pending == 0 && info.num_ack_pending == 0)
    }

    async fn confirm(&self, applied: &Applied) -> Result<(), String> {
        // A duplicate receipt is also success: the same revoke already has a confirmation
        // stored on the broker, but its source message may not have been acked yet.
        let _receipt = self
            .publisher
            .publish(&Publication {
                event_key: format!("broca:grant_revoke_applied:{}", applied.revoke_id),
                subject: self.confirmation_subject.clone(),
                headers: Default::default(),
                body: serde_json::to_vec(applied).map_err(|e| e.to_string())?,
                digest: None,
                inline: true,
            })
            .await?;
        Ok(())
    }
}

struct RevokeDelivery {
    message: async_nats::jetstream::Message,
    sequence: u64,
}

#[async_trait]
impl Delivery for RevokeDelivery {
    fn body(&self) -> &[u8] {
        &self.message.payload
    }

    fn subject_and_sequence(&self) -> (&str, u64) {
        (self.message.subject.as_str(), self.sequence)
    }

    async fn ack(&self) -> Result<(), String> {
        self.message
            .double_ack()
            .await
            .map_err(|error| format!("ack grant revoke: {error}"))
    }

    async fn term(&self) -> Result<(), String> {
        self.message
            .double_ack_with(async_nats::jetstream::AckKind::Term)
            .await
            .map_err(|error| format!("terminate grant revoke: {error}"))
    }
}

#[async_trait]
impl crate::step_events::StepEventPublisher for NatsConnector {
    async fn live_subject(&self, runner: &str) -> Result<String, String> {
        let publisher = self.shared_publisher().await?;
        Ok(format!(
            "ck.{}.live.{runner}.step.finished.v1",
            publisher.account.account()
        ))
    }

    async fn publish(&self, subject: &str, body: Vec<u8>) -> Result<(), String> {
        let publisher = self.shared_publisher().await?;
        let link = publisher.connected_link().await?;
        let result = link.publish_live(subject, body).await;
        if result.is_err() {
            publisher.redial_after(&link).await;
        }
        result
    }
}
#[async_trait]
impl crate::route_facts::RouteFactPublisher for NatsConnector {
    async fn publish_route_fact(
        &self,
        op: &str,
        params: &serde_json::Value,
        fact_id: &str,
    ) -> Result<(), String> {
        let publisher = self.shared_publisher().await?;
        crate::route_facts::publish(publisher.as_ref(), &publisher.account, op, params, fact_id)
            .await
    }
}
#[async_trait]
impl BusConnector for NatsConnector {
    async fn connect(&self) -> Result<BusConnection, String> {
        let credential = self.holder.current().await.map_err(|e| e.to_string())?;
        let account =
            AccountNames::derive(&credential.acct).map_err(|_| "invalid ckbus account")?;
        let now = now_ms();
        // A renewal that failed during an outage leaves a JWT that still works for a while;
        // come back soon to renew it rather than at a refresh point already passed.
        let refresh_at_ms = match credential.refresh_at_ms() {
            at if at > now => at,
            _ => now + RENEW_RETRY_MS,
        };
        let mut shared = self.publisher.lock().await;
        let publisher = match shared.as_ref().filter(|p| p.account == account) {
            Some(publisher) => publisher.clone(),
            None => {
                let publisher = Arc::new(LazyPublisher {
                    holder: self.holder.clone(),
                    dialer: self.dialer.clone(),
                    account: account.clone(),
                    state: Mutex::new(LazyState {
                        link: None,
                        needs_redial: false,
                    }),
                    live_link: watch::Sender::default(),
                });
                *shared = Some(publisher.clone());
                self.publisher_changed.send_modify(|_| {});
                publisher
            }
        };
        Ok(BusConnection {
            publisher,
            account,
            refresh_at_ms,
        })
    }

    async fn compaction_consumer(&self) -> Result<Box<dyn StreamCursor>, String> {
        let publisher = self.shared_publisher().await?;
        let link = publisher.connected_link().await?;
        let result = link.attach_compaction().await;
        if result.is_err() {
            publisher.redial_after(&link).await;
        }
        result
    }
}

/// Bootstrap owns topology. Attaching only reads configuration and never creates or updates it.
pub async fn attach_compaction(
    connection: &NatsConnection,
    account: &AccountNames,
) -> Result<Box<dyn StreamCursor>, String> {
    event_consumer(connection, account, "m_broca").await?;
    let cursor = connection
        .stream(account.streams().event.clone())
        .consumer(DurableOwner::Module("broca"))
        .await
        .map_err(|_| "m_broca attach failed")?;
    Ok(Box::new(cursor))
}

async fn event_consumer(
    connection: &NatsConnection,
    account: &AccountNames,
    durable: &str,
) -> Result<PullConsumer, String> {
    let spec = cortexkit_bus_naming::event_consumer_specs(account)
        .map_err(|e| e.to_string())?
        .into_iter()
        .find(|spec| spec.consumer.durable == durable)
        .ok_or_else(|| format!("{durable} consumer spec absent"))?;
    let consumer = async_nats::jetstream::new(connection.client())
        .get_consumer_from_stream::<async_nats::jetstream::consumer::pull::Config, _, _>(
            &spec.consumer.durable,
            &spec.consumer.stream,
        )
        .await
        .map_err(|_| format!("{durable} consumer unavailable"))?;
    let config = &consumer.cached_info().config;
    if config.durable_name.as_deref() != Some(durable)
        || config.deliver_subject.is_some()
        || config.ack_policy != async_nats::jetstream::consumer::AckPolicy::Explicit
        || config.deliver_policy != async_nats::jetstream::consumer::DeliverPolicy::All
        || config.ack_wait != spec.ack_wait
        || config.max_ack_pending != spec.max_ack_pending
        || config.filter_subjects != spec.consumer.filter_subjects
        || !config.filter_subject.is_empty()
    {
        return Err(format!(
            "{durable} consumer configuration does not match ModuleEventConsumerSpec"
        ));
    }
    Ok(consumer)
}

/// The connection every publish and the compaction consumer share, opened on first use.
struct LazyPublisher {
    holder: Arc<CredentialHolder>,
    dialer: Arc<dyn Dialer>,
    account: AccountNames,
    state: Mutex<LazyState>,
    live_link: watch::Sender<Option<Weak<dyn Link>>>,
}
struct LazyState {
    /// Shared so a publish can use the link after releasing this state's lock: only opening
    /// and replacing the link has to be serialized, not each publish and its acknowledgement.
    link: Option<Arc<dyn Link>>,
    /// Keep a failed link until its replacement is installed, so it can be closed too.
    needs_redial: bool,
}
const CLOSE_DEADLINE: Duration = Duration::from_secs(2);
/// Links opened by one `ensure_connected` before it gives up: the first, and one more after a
/// handshake replaced a retired key, plus one spare for a key replaced again meanwhile.
const MAX_DIALS: u32 = 3;
impl LazyPublisher {
    /// Leave `state` holding a link on the holder's current key. A link on any other key is
    /// replaced: its inbox prefix belongs to a key ck-bus has retired. The handshake can
    /// itself replace a retired key, which leaves the new link on the old key's inbox prefix,
    /// so the check repeats after each dial.
    async fn ensure_connected(&self, state: &mut LazyState) -> Result<(), String> {
        let mut dials = 0;
        loop {
            let credential = self.holder.current().await.map_err(|e| e.to_string())?;
            if credential.acct != self.account.account() {
                return Err("ckbus account changed during this process".into());
            }
            if let Some(link) = state.link.as_ref().filter(|link| {
                link.credential_public() == credential.credential_public && !state.needs_redial
            }) {
                let link = Arc::downgrade(link);
                self.live_link.send_if_modified(|current| {
                    if current.as_ref().is_some_and(|old| old.ptr_eq(&link)) {
                        return false;
                    }
                    *current = Some(link);
                    true
                });
                return Ok(());
            }
            self.live_link
                .send_if_modified(|link| link.take().is_some());
            if dials == MAX_DIALS {
                return Err("ck-bus credential kept changing while connecting".into());
            }
            dials += 1;
            let replacement = self.dialer.dial(&self.holder, &credential).await?;
            let old = state.link.replace(Arc::from(replacement));
            state.needs_redial = false;
            if let Some(old) = old {
                if old.credential_public() != credential.credential_public {
                    let old_key_prefix: String = old.credential_public().chars().take(8).collect();
                    let new_key_prefix: String =
                        credential.credential_public.chars().take(8).collect();
                    tracing::info!(target: "bus", old_key_prefix, new_key_prefix, "ck-bus connection swapped to re-issued credential");
                }
                // No permission-violation observer is attached to retired connections:
                // their old inbox resubscriptions must not become publisher diagnostics.
                // Pending still queues a drain. The authentication callback uses the
                // current credential even for old connections, so they can reconnect
                // and process their queued drains.
                match old.close(CLOSE_DEADLINE).await {
                    Ok(CloseOutcome::Closed) => {
                        tracing::info!(target: "bus", "ck-bus old connection closed");
                    }
                    Ok(_) => {
                        tracing::warn!(target: "bus", "ck-bus old connection close pending");
                    }
                    Err(_) => {
                        tracing::warn!(target: "bus", "ck-bus old connection close failed");
                    }
                }
            }
        }
    }

    /// A link on the holder's current key, opened if need be. The state's lock is held only
    /// while the link is checked or replaced, so callers use the link concurrently.
    async fn connected_link(&self) -> Result<Arc<dyn Link>, String> {
        let mut state = self.state.lock().await;
        self.ensure_connected(&mut state).await?;
        state
            .link
            .clone()
            .ok_or_else(|| "ckbus connection absent".into())
    }

    /// `link` failed a request: the next caller dials again on whatever key the holder then
    /// has, then closes it. A link another caller already replaced is left alone.
    async fn redial_after(&self, link: &Arc<dyn Link>) {
        let mut state = self.state.lock().await;
        if state
            .link
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, link))
        {
            state.needs_redial = true;
        }
    }
}
#[async_trait]
impl BusPublisher for LazyPublisher {
    async fn publish(&self, event: &Publication) -> Result<PublishReceipt, String> {
        let link = self.connected_link().await?;
        let result = link.publish(event).await;
        if result.is_err() {
            // Only ck-bus reporting retirement reissues a key; a failed publish just redials.
            self.redial_after(&link).await;
        }
        result
    }
}

#[cfg(test)]
mod tests {
    mod routing_hints;

    use super::*;
    use crate::serve::{bus_health_tests::probe, VaultGauge};
    use async_nats::{ClientError, ConnectError, ConnectErrorKind, Event};
    use broca_store::{
        bus_events::{DrainResult, RunEventStore as _},
        SqliteStore,
    };
    use cortexkit_bus_nats::NatsConnectionEvent;
    use serde_json::json;
    use std::{
        collections::VecDeque,
        sync::{
            atomic::{AtomicBool, Ordering},
            Mutex as StdMutex,
        },
    };
    use subc_protocol::session::HealthStatus;
    type ExpectedCall = (
        &'static str,
        serde_json::Value,
        Result<serde_json::Value, CkbusError>,
    );
    struct FakeRoute(StdMutex<VecDeque<ExpectedCall>>);
    #[async_trait]
    impl CredentialRoute for FakeRoute {
        async fn call(
            &self,
            method: &'static str,
            params: serde_json::Value,
        ) -> Result<serde_json::Value, CkbusError> {
            let (expected, body, result) = self
                .0
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected credential request");
            assert_eq!(method, expected);
            assert_eq!(params, body);
            result
        }
    }
    fn refused(method: &'static str, code: &str) -> CkbusError {
        CkbusError::Refused {
            method,
            code: code.into(),
            message: format!("fixture refusal {code}"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn bus_health_degrades_at_sixty_seconds_and_recovers() {
        let connector = NatsConnector::new(CredentialHolder::with_route(Arc::new(FakeRoute(
            StdMutex::default(),
        ))));
        let vault = VaultGauge::not_in_use();
        assert_eq!(probe(&connector, &vault).await, (HealthStatus::Ok, None));

        let observe = connector.holder.reconnect_log.observe_dial();
        observe(NatsConnectionEvent::Event(&Event::Connected));
        observe(NatsConnectionEvent::Event(&Event::Disconnected));
        let failure = Event::ClientError(ClientError::Other(ConnectErrorKind::Io.to_string()));
        observe(NatsConnectionEvent::Event(&failure));
        tokio::time::advance(Duration::from_secs(59)).await;
        observe(NatsConnectionEvent::Event(&failure));
        assert_eq!(probe(&connector, &vault).await, (HealthStatus::Ok, None));

        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(
            probe(&connector, &vault).await,
            (HealthStatus::Degraded, Some("bus_unreachable".into()))
        );
        let vault_disconnected = VaultGauge::disconnected();
        assert_eq!(
            probe(&connector, &vault_disconnected).await,
            (
                HealthStatus::Degraded,
                Some("vault: credentials module not catalog-live; bus_unreachable".into()),
            )
        );

        observe(NatsConnectionEvent::Event(&Event::Connected));
        assert_eq!(probe(&connector, &vault).await, (HealthStatus::Ok, None));
        assert_eq!(
            probe(&connector, &vault_disconnected).await,
            (
                HealthStatus::Degraded,
                Some("vault: credentials module not catalog-live".into()),
            )
        );
    }

    /// While the vault is locked, ck-bus refuses each login and the waits between tries grow. The
    /// first try after the vault opened doesn't wait for the last of them.
    #[tokio::test(start_paused = true)]
    async fn a_connector_told_to_try_again_does_not_wait_out_the_last_refusal() {
        let method = "ckbus.credential";
        let locked = || (method, json!({}), Err(refused(method, "vault_locked")));
        let issued = json!({
            "jwt": "fixture-jwt", "exp": 4102444800u64, "acct": "box_test",
            "inbox_prefix": "_INBOX.U_fixture", "server_url": "nats://127.0.0.1:4222",
            "credential_public": "U_fixture"
        });
        let route = Arc::new(FakeRoute(StdMutex::new(VecDeque::from([
            locked(),
            locked(),
            (method, json!({}), Ok(issued)),
        ]))));
        let connector = NatsConnector::new(CredentialHolder::with_route(route.clone()));
        assert!(connector.connect().await.is_err());
        tokio::time::advance(ISSUE_BACKOFF_FIRST).await;
        assert!(connector.connect().await.is_err());
        assert!(connector.connect().await.is_err());
        assert_eq!(route.0.lock().unwrap().len(), 1, "the wait after a refusal");

        let listing = ListingCache::default();
        let opened = connector.connect_when_the_vault_opens(&listing);
        tokio::pin!(opened);
        assert!(futures::poll!(&mut opened).is_pending(), "nothing listed");
        listing.store(broca_subc::vault::ScopedList {
            credentials: Vec::new(),
            grants: 0,
            grant_tuples: Vec::new(),
            view: String::new(),
        });
        opened.await;
        assert!(connector.connect().await.is_ok());
        assert!(route.0.lock().unwrap().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn bus_health_counts_failed_credential_issues_before_the_first_dial() {
        let vault = VaultGauge::not_in_use();
        let method = "ckbus.credential";
        for error in [
            CkbusError::TimedOut { method },
            refused(method, "authorization_violation"),
        ] {
            let issued = json!({
                "jwt": "fixture-jwt", "exp": 4102444800u64, "acct": "box_test",
                "inbox_prefix": "_INBOX.U_fixture", "server_url": "nats://127.0.0.1:4222",
                "credential_public": "U_fixture"
            });
            let route = Arc::new(FakeRoute(StdMutex::new(VecDeque::from([
                (method, json!({}), Err(error.clone())),
                (method, json!({}), Err(error)),
                (method, json!({}), Ok(issued)),
            ]))));
            let connector = NatsConnector::new(CredentialHolder::with_route(route));
            assert!(connector.connect().await.is_err());
            tokio::time::advance(Duration::from_secs(59)).await;
            assert!(connector.connect().await.is_err());
            assert_eq!(probe(&connector, &vault).await, (HealthStatus::Ok, None));
            tokio::time::advance(Duration::from_secs(1)).await;
            let degraded = (HealthStatus::Degraded, Some("bus_unreachable".into()));
            assert_eq!(probe(&connector, &vault).await, degraded);

            tokio::time::advance(Duration::from_secs(1)).await;
            assert!(connector.connect().await.is_ok());
            assert_eq!(probe(&connector, &vault).await, degraded);
            let observe = connector.holder.reconnect_log.observe_dial();
            observe(NatsConnectionEvent::Event(&Event::Connected));
            assert_eq!(probe(&connector, &vault).await, (HealthStatus::Ok, None));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn bus_health_ignores_a_deliberately_closed_link() {
        let connector = NatsConnector::new(CredentialHolder::with_route(Arc::new(FakeRoute(
            StdMutex::default(),
        ))));
        let old = connector.holder.reconnect_log.observe_dial();
        old(NatsConnectionEvent::Event(&Event::Connected));
        let replacement = connector.holder.reconnect_log.observe_dial();
        replacement(NatsConnectionEvent::Event(&Event::Connected));
        // The publisher installs the replacement before closing the old connection.
        old(NatsConnectionEvent::Event(&Event::Disconnected));
        old(NatsConnectionEvent::Event(&Event::ClientError(
            ClientError::Other(ConnectErrorKind::Io.to_string()),
        )));
        replacement(NatsConnectionEvent::Event(&Event::Draining));
        replacement(NatsConnectionEvent::Event(&Event::Closed));
        tokio::time::advance(Duration::from_secs(60)).await;
        assert_eq!(
            probe(&connector, &VaultGauge::not_in_use()).await,
            (HealthStatus::Ok, None)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn bus_health_counts_broker_authorization_failures() {
        for automatic_reconnect in [false, true] {
            let connector = NatsConnector::new(CredentialHolder::with_route(Arc::new(FakeRoute(
                StdMutex::default(),
            ))));
            let observe = connector.holder.reconnect_log.observe_dial();
            let kind = ConnectErrorKind::AuthorizationViolation;
            if automatic_reconnect {
                observe(NatsConnectionEvent::Event(&Event::Connected));
                observe(NatsConnectionEvent::Event(&Event::Disconnected));
                observe(NatsConnectionEvent::Event(&Event::ClientError(
                    ClientError::Other(kind.to_string()),
                )));
            } else {
                observe(NatsConnectionEvent::ConnectFailed(&ConnectError::new(kind)));
            }
            tokio::time::advance(Duration::from_secs(60)).await;
            assert_eq!(
                probe(&connector, &VaultGauge::not_in_use()).await,
                (HealthStatus::Degraded, Some("bus_unreachable".into()))
            );
        }
    }

    #[tokio::test]
    async fn bus_credentials_issue_sign_and_renew_documented_ckbus_shapes() {
        let issued = json!({"jwt":"fixture-initial-jwt","exp":1900000900u64,"acct":"box_test","account_public":"A_fixture","inbox_prefix":"_INBOX.U_fixture","server_url":"nats://127.0.0.1:4222","credential_public":"U_fixture","user_jwt_id":"j1","spawn_generation":"g1","credential_epoch":1});
        let renewed = json!({"jwt":"fixture-renewed-jwt","exp":1900001800u64,"user_jwt_id":"j2","credential_public":"U_fixture","spawn_generation":"g1","credential_epoch":1});
        let route = FakeRoute(StdMutex::new(VecDeque::from([
            ("ckbus.credential", json!({}), Ok(issued)),
            (
                "ckbus.nonce_sign",
                json!({"nonce_b64":STANDARD.encode(b"fixture nonce"),"credential_public":"U_fixture"}),
                Ok(json!({"signature_b64":STANDARD.encode([7u8;64])})),
            ),
            (
                "ckbus.credential_renew",
                json!({"credential_public":"U_fixture"}),
                Ok(renewed),
            ),
        ])));
        let credential = issue(&route).await.unwrap();
        assert_eq!(credential.acct, "box_test");
        assert_eq!(
            nonce_signature(&route, &credential.credential_public, b"fixture nonce")
                .await
                .unwrap(),
            [7u8; 64]
        );
        let credential = renew(&route, &credential).await.unwrap();
        assert_eq!(credential.jwt, "fixture-renewed-jwt");
        assert_eq!(credential.exp, 1900001800);
        assert_eq!(credential.credential_public, "U_fixture");
        assert!(route.0.lock().unwrap().is_empty());
    }
    #[tokio::test]
    async fn bus_credentials_refusal_and_bad_renewal_do_not_replace_live_credential() {
        let route = FakeRoute(StdMutex::new(VecDeque::from([
            (
                "ckbus.credential",
                json!({}),
                Err(refused("ckbus.credential", "ckbus_not_ready")),
            ),
            (
                "ckbus.credential_renew",
                json!({"credential_public":"U_fixture"}),
                Ok(json!({"jwt":"bad","exp":42,"credential_public":"other"})),
            ),
            (
                "ckbus.nonce_sign",
                json!({"nonce_b64":STANDARD.encode(b"n"),"credential_public":"U_fixture"}),
                Ok(json!({"signature_b64":"!"})),
            ),
        ])));
        assert!(issue(&route).await.is_err());
        let credential = Credential {
            jwt: "original".into(),
            exp: 10,
            acct: "box_test".into(),
            inbox_prefix: "_INBOX.U_fixture".into(),
            server_url: "nats://127.0.0.1:4222".into(),
            credential_public: "U_fixture".into(),
        };
        assert!(renew(&route, &credential).await.is_err());
        assert_eq!(credential.jwt, "original");
        assert_eq!(credential.exp, 10);
        assert!(nonce_signature(&route, "U_fixture", b"n").await.is_err());
    }

    /// A refusal reaches the caller and the log with ck-bus's own code and message, decoded
    /// from the route's `ERROR` frame body, not as one fixed string for every cause.
    #[tokio::test]
    async fn a_refused_nonce_sign_keeps_its_refusal_code() {
        let decoded = refusal_of(
            "ckbus.nonce_sign",
            br#"{"code":"ckbus_credential_superseded","message":"U_old is not the current key"}"#,
        );
        assert_eq!(
            decoded,
            CkbusError::Refused {
                method: "ckbus.nonce_sign",
                code: CODE_SUPERSEDED.into(),
                message: "U_old is not the current key".into(),
            }
        );
        let route = FakeRoute(StdMutex::new(VecDeque::from([(
            "ckbus.nonce_sign",
            json!({"nonce_b64":STANDARD.encode(b"n"),"credential_public":"U_old"}),
            Err(decoded),
        )])));
        let error = nonce_signature(&route, "U_old", b"n").await.unwrap_err();
        assert_eq!(error.code(), Some(CODE_SUPERSEDED));
        assert!(error.key_retired());
        assert_eq!(
            error.to_string(),
            "ckbus.nonce_sign refused with ckbus_credential_superseded: U_old is not the current key"
        );
        // A body that is not a typed error still arrives as a refusal, with its text kept.
        assert_eq!(
            refusal_of("ckbus.credential", b"daemon said no").to_string(),
            "ckbus.credential refused with unstructured: daemon said no"
        );
    }

    /// ck-bus as it keeps credentials: one current key per module, each issue minting the
    /// next key and retiring the one before it. Renewing or signing with a retired key is
    /// refused with the codes ck-bus uses.
    #[derive(Default)]
    struct CkBus(StdMutex<CkBusState>);
    #[derive(Default)]
    struct CkBusState {
        current: Option<String>,
        /// `ckbus.credential` calls broca made.
        issued: u32,
    }
    impl CkBus {
        fn mint(state: &mut CkBusState) -> String {
            let key = nkeys::KeyPair::new_user().public_key();
            state.current = Some(key.clone());
            key
        }
        /// Something other than broca's holder issues a credential, retiring broca's key.
        fn issue_elsewhere(&self) {
            Self::mint(&mut self.0.lock().unwrap());
        }
        fn issued(&self) -> u32 {
            self.0.lock().unwrap().issued
        }
        fn current(&self) -> Option<String> {
            self.0.lock().unwrap().current.clone()
        }
    }
    #[async_trait]
    impl CredentialRoute for CkBus {
        async fn call(
            &self,
            method: &'static str,
            params: serde_json::Value,
        ) -> Result<serde_json::Value, CkbusError> {
            // Every real call crosses the subc route, so concurrent callers interleave here.
            tokio::task::yield_now().await;
            let mut state = self.0.lock().unwrap();
            let named = params["credential_public"].as_str().map(str::to_owned);
            let current = named.is_some() && named == state.current;
            let exp = now_ms() / 1000 + 3600;
            match method {
                "ckbus.credential" => {
                    state.issued += 1;
                    let key = Self::mint(&mut state);
                    Ok(
                        json!({"jwt":format!("jwt-{key}"),"exp":exp,"acct":"box_test",
                        "inbox_prefix":format!("_INBOX.{key}"),"server_url":"nats://127.0.0.1:1",
                        "credential_public":key}),
                    )
                }
                "ckbus.credential_renew" if current => Ok(
                    json!({"jwt":format!("jwt-renewed-{}", named.clone().unwrap()),"exp":exp,"credential_public":named}),
                ),
                "ckbus.credential_renew" => Err(refused(method, CODE_REVOKED)),
                "ckbus.nonce_sign" if current => {
                    Ok(json!({"signature_b64":STANDARD.encode(named.unwrap())}))
                }
                "ckbus.nonce_sign" => Err(refused(method, CODE_SUPERSEDED)),
                other => panic!("unexpected ck-bus method {other}"),
            }
        }
    }

    /// A broker stand-in. A link authenticates through the holder, as the real handshake
    /// does, and publishes only while the key it authenticated with is ck-bus's current one
    /// and its inbox prefix belongs to that key: the real broker kicks a connection whose
    /// key was revoked, and refuses subscriptions outside a user's own inbox.
    struct Broker {
        live: StdMutex<Vec<(String, Vec<u8>)>>,
        routing: routing_hints::LiveSubscriptions,
        ckbus: Arc<CkBus>,
        published: StdMutex<Vec<String>>,
        /// The key each handshake authenticated with, in order.
        auths: StdMutex<Vec<String>>,
        connections: StdMutex<Vec<Arc<FakeConnection>>>,
        closed: StdMutex<Vec<String>>,
        close_pending: AtomicBool,
        closing_violations: StdMutex<Vec<String>>,
        /// A JetStream publish waits for a read guard, so a test holding the write guard
        /// stands for a broker slow to acknowledge.
        publish_gate: tokio::sync::RwLock<()>,
        /// JetStream publishes that reached the broker, acknowledged or not.
        publishes_started: std::sync::atomic::AtomicUsize,
    }
    impl Broker {
        fn new(ckbus: Arc<CkBus>) -> Arc<Self> {
            Arc::new(Self {
                live: StdMutex::new(vec![]),
                routing: Default::default(),
                ckbus,
                published: StdMutex::new(vec![]),
                auths: StdMutex::new(vec![]),
                connections: StdMutex::new(vec![]),
                closed: StdMutex::new(vec![]),
                close_pending: AtomicBool::new(false),
                closing_violations: StdMutex::new(vec![]),
                publish_gate: tokio::sync::RwLock::new(()),
                publishes_started: Default::default(),
            })
        }
    }
    struct FakeLink {
        broker: Arc<Broker>,
        connection: Arc<FakeConnection>,
        auth_key: String,
    }
    struct FakeConnection {
        inbox_key: String,
        inbox_prefix: String,
        closed: AtomicBool,
    }
    #[async_trait]
    impl Link for FakeLink {
        fn credential_public(&self) -> &str {
            &self.connection.inbox_key
        }
        fn closed(&self) -> bool {
            self.connection.closed.load(Ordering::SeqCst)
        }
        async fn publish_live(&self, subject: &str, body: Vec<u8>) -> Result<(), String> {
            self.broker
                .live
                .lock()
                .unwrap()
                .push((subject.into(), body));
            Ok(())
        }
        async fn publish(&self, event: &Publication) -> Result<PublishReceipt, String> {
            self.broker.publishes_started.fetch_add(1, Ordering::SeqCst);
            let _acknowledged = self.broker.publish_gate.read().await;
            if self.connection.closed.load(Ordering::SeqCst) {
                return Err("connection closed".into());
            }
            if self.broker.ckbus.current().as_deref() != Some(self.auth_key.as_str()) {
                return Err("connection kicked: user authentication revoked".into());
            }
            if self.connection.inbox_key != self.auth_key {
                return Err("permissions violation for the inbox prefix".into());
            }
            let mut published = self.broker.published.lock().unwrap();
            published.push(event.event_key.clone());
            Ok(PublishReceipt::new(published.len() as u64, false))
        }
        async fn attach_compaction(&self) -> Result<Box<dyn StreamCursor>, String> {
            Err("the fake broker has no compaction stream".into())
        }
        async fn attach_live(&self, subject: &str) -> Result<LiveMessages, String> {
            self.broker.routing.attach(subject).await
        }
        async fn attach_revokes(&self) -> Result<PullConsumer, String> {
            Err("the fake broker has no grant revoke consumer".into())
        }
        async fn close(&self, deadline: Duration) -> Result<CloseOutcome, String> {
            assert!(deadline <= Duration::from_secs(3));
            self.broker
                .closed
                .lock()
                .unwrap()
                .push(self.connection.inbox_key.clone());
            // Reconnecting with the current grant can reject the old inbox subscription.
            // These asynchronous events are separate from a publication's result.
            self.broker
                .closing_violations
                .lock()
                .unwrap()
                .push(self.connection.inbox_prefix.clone());
            if self.broker.close_pending.load(Ordering::SeqCst) {
                Ok(CloseOutcome::Pending)
            } else {
                self.connection.closed.store(true, Ordering::SeqCst);
                Ok(CloseOutcome::Closed)
            }
        }
    }
    #[async_trait]
    impl Dialer for Arc<Broker> {
        async fn dial(
            &self,
            holder: &Arc<CredentialHolder>,
            credential: &Credential,
        ) -> Result<Box<dyn Link>, String> {
            let (auth, signature) = holder
                .authenticate(b"broker nonce")
                .await
                .map_err(|e| e.to_string())?;
            assert_eq!(signature, auth.credential_public.as_bytes());
            self.auths
                .lock()
                .unwrap()
                .push(auth.credential_public.clone());
            let connection = Arc::new(FakeConnection {
                inbox_key: credential.credential_public.clone(),
                inbox_prefix: ConnectConfig::new(&credential.credential_public)
                    .unwrap()
                    .inbox_prefix(),
                closed: AtomicBool::new(false),
            });
            self.connections.lock().unwrap().push(connection.clone());
            Ok(Box::new(FakeLink {
                broker: self.clone(),
                connection,
                auth_key: auth.credential_public,
            }))
        }
    }

    /// Queue one run's start and end for `session` in the outbox, as a session in the store
    /// records them when the barrier that wrote them is durable.
    fn queue_run(store: &SqliteStore, session: &BindIdentity, run_id: &str, seq: u64) {
        use broca_protocol::run_events::{RunEvent, RunEventDetail};
        let event = |seq: u64, detail: RunEventDetail| RunEvent {
            v: 1,
            session_ref: broca_core::session_refs::agent_session_ref(session),
            run_id: run_id.into(),
            seq,
            at_ms: now_ms(),
            detail,
        };
        let mut events = [
            event(
                seq,
                RunEventDetail::Started {
                    session: None,
                    start_mid: None,
                    system_mid: None,
                },
            ),
            event(
                seq + 1,
                RunEventDetail::Ended {
                    terminal: broca_protocol::RunFinishReason::Completed,
                    error_class: None,
                    structured_output: Some(
                        broca_protocol::run_events::StructuredOutputStatus::Absent,
                    ),
                },
            ),
        ];
        assert!(store
            .record_run_events(session, "epoch", &mut events, now_ms())
            .unwrap());
    }

    /// Drain until the outbox is empty, allowing for publish failures; returns how many
    /// publications succeeded, or `None` when the outbox never emptied.
    async fn drain(store: &SqliteStore, publisher: &dyn BusPublisher) -> Option<usize> {
        let mut published = 0;
        for _ in 0..20 {
            match store.drain_bus_event(publisher, now_ms()).await.unwrap() {
                DrainResult::Published => published += 1,
                DrainResult::Empty => return Some(published),
                DrainResult::Retry => {}
            }
        }
        None
    }

    #[tokio::test]
    async fn step_events_use_the_attested_account_and_shared_plain_connection() {
        use crate::step_events::StepEventPublisher;
        let ckbus = Arc::new(CkBus::default());
        let broker = Broker::new(ckbus.clone());
        let connector = NatsConnector {
            holder: CredentialHolder::with_route(ckbus.clone()),
            dialer: Arc::new(broker.clone()),
            publisher: Mutex::new(None),
            publisher_changed: watch::Sender::default(),
            try_again: Arc::default(),
        };
        let bus = connector.connect().await.unwrap();
        let subject = connector.live_subject("broca").await.unwrap();
        assert_eq!(subject, "ck.box_test.live.broca.step.finished.v1");
        StepEventPublisher::publish(&connector, &subject, b"step body".to_vec())
            .await
            .unwrap();
        assert_eq!(
            *broker.live.lock().unwrap(),
            vec![(subject, b"step body".to_vec())]
        );
        assert!(
            broker.published.lock().unwrap().is_empty(),
            "live hints must not use JetStream"
        );
        let store = SqliteStore::open_in_memory().unwrap();
        store.enable_bus_events("box_test").unwrap();
        queue_run(
            &store,
            &BindIdentity::new("/test", "test", "shared"),
            "run",
            1,
        );
        assert_eq!(drain(&store, bus.publisher.as_ref()).await, Some(2));
        assert_eq!(broker.connections.lock().unwrap().len(), 1);
        assert_eq!(ckbus.issued(), 1);
    }

    /// When ck-bus retires the process's key and the broker kicks its connection, the next
    /// handshake finds the nonce signing refused, re-issues once, reconnects on the new key,
    /// and the events queued meanwhile all drain. Later publishes issue nothing more.
    #[tokio::test]
    async fn a_retired_key_is_reissued_once_and_the_queued_outbox_drains() {
        let ckbus = Arc::new(CkBus::default());
        let broker = Broker::new(ckbus.clone());
        let connector = NatsConnector {
            holder: CredentialHolder::with_route(ckbus.clone()),
            dialer: Arc::new(broker.clone()),
            publisher: Mutex::new(None),
            publisher_changed: watch::Sender::default(),
            try_again: Arc::default(),
        };
        let store = SqliteStore::open_in_memory().unwrap();
        store.enable_bus_events("box_test").unwrap();
        let session = BindIdentity::new("/test", "test", "reissue");
        let bus = connector.connect().await.unwrap();
        queue_run(&store, &session, "before", 1);
        assert_eq!(drain(&store, bus.publisher.as_ref()).await, Some(2));
        assert_eq!(ckbus.issued(), 1);

        ckbus.issue_elsewhere();
        queue_run(&store, &session, "during", 3);
        queue_run(&store, &session, "after", 5);
        assert_eq!(
            drain(&store, bus.publisher.as_ref()).await,
            Some(4),
            "the events queued after the key was retired never drained"
        );
        assert!(store.pending_bus_event().unwrap().is_none());
        assert_eq!(
            ckbus.issued(),
            2,
            "exactly one re-issue serves the reconnect"
        );
        assert_eq!(broker.published.lock().unwrap().len(), 6);

        // The next refresh and publish reuse the re-issued key.
        let bus = connector.connect().await.unwrap();
        queue_run(&store, &session, "later", 7);
        assert_eq!(drain(&store, bus.publisher.as_ref()).await, Some(2));
        assert_eq!(ckbus.issued(), 2);
    }

    /// Two connections whose handshakes both find the key retired share one re-issue: both
    /// end up on the same new key, and neither retires the other's by issuing again.
    #[tokio::test]
    async fn two_connections_finding_the_key_retired_share_one_reissue() {
        let ckbus = Arc::new(CkBus::default());
        let broker = Broker::new(ckbus.clone());
        let holder = CredentialHolder::with_route(ckbus.clone());
        let first = holder.current().await.unwrap();
        ckbus.issue_elsewhere();
        let (a, b) = tokio::join!(broker.dial(&holder, &first), broker.dial(&holder, &first));
        assert!(
            a.is_ok() && b.is_ok(),
            "a handshake failed after the re-issue"
        );
        let current = ckbus.current().unwrap();
        assert_ne!(current, first.credential_public);
        assert_eq!(
            ckbus.issued(),
            2,
            "both connections were served by one re-issue"
        );
        assert_eq!(
            *broker.auths.lock().unwrap(),
            [current.clone(), current.clone()],
            "both handshakes must name the one current key"
        );
        // Each connection, rebuilt on the current key's inbox prefix, publishes, and nothing
        // issues again.
        let rebuilt = holder.current().await.unwrap();
        assert_eq!(rebuilt.credential_public, current);
        for _ in 0..2 {
            let link = broker.dial(&holder, &rebuilt).await.unwrap();
            let _receipt = link.publish(&publication()).await.unwrap();
        }
        assert_eq!(ckbus.issued(), 2, "no further issue");
    }

    fn publication() -> Publication {
        Publication {
            event_key: "fixture".into(),
            subject: "ck.box_test.event.broca.run.started.v1".into(),
            headers: Default::default(),
            body: vec![],
            digest: None,
            inline: false,
        }
    }

    async fn rotation_fixture() -> (NatsConnector, Arc<Broker>, Arc<dyn BusPublisher>) {
        let ckbus = Arc::new(CkBus::default());
        let broker = Broker::new(ckbus.clone());
        let connector = NatsConnector {
            holder: CredentialHolder::with_route(ckbus),
            dialer: Arc::new(broker.clone()),
            publisher: Mutex::new(None),
            publisher_changed: watch::Sender::default(),
            try_again: Arc::default(),
        };
        let publisher = connector.connect().await.unwrap().publisher;
        let _receipt = publisher.publish(&publication()).await.unwrap();
        (connector, broker, publisher)
    }

    async fn rotate(holder: &CredentialHolder, broker: &Broker) -> Credential {
        broker.ckbus.issue_elsewhere();
        // The old connection's authentication callback must still accept the replacement,
        // so a reconnecting connection can process its queued drain.
        let (credential, signature) = holder.authenticate(b"reconnect nonce").await.unwrap();
        assert_eq!(signature, credential.credential_public.as_bytes());
        credential
    }

    #[tokio::test]
    async fn rotation_key_change_closes_old_link_and_moves_held_publisher() {
        let (connector, broker, publisher) = rotation_fixture().await;
        let old = broker.connections.lock().unwrap()[0].clone();
        let replacement = rotate(&connector.holder, &broker).await;
        let _receipt = publisher.publish(&publication()).await.unwrap();
        assert_eq!(
            broker.closed.lock().unwrap().as_slice(),
            std::slice::from_ref(&old.inbox_key)
        );
        assert!(old.closed.load(Ordering::SeqCst));
        let connections = broker.connections.lock().unwrap();
        assert_eq!(connections.len(), 2);
        assert_eq!(
            connections[1].inbox_prefix,
            format!("_INBOX.{}", replacement.credential_public)
        );
        assert_eq!(broker.published.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn rotation_same_key_renewal_preserves_link_before_and_after_swap() {
        let (connector, broker, publisher) = rotation_fixture().await;
        for after_swap in [false, true] {
            if after_swap {
                rotate(&connector.holder, &broker).await;
                let _receipt = publisher.publish(&publication()).await.unwrap();
                assert_eq!(broker.closed.lock().unwrap().len(), 1);
            }
            let before = connector.holder.current().await.unwrap();
            let dials = broker.connections.lock().unwrap().len();
            let closes = broker.closed.lock().unwrap().len();
            connector
                .holder
                .state
                .lock()
                .await
                .current
                .as_mut()
                .unwrap()
                .exp = now_ms() / 1000 + 60;
            let _receipt = publisher.publish(&publication()).await.unwrap();
            let renewed = connector.holder.current().await.unwrap();
            assert_eq!(before.credential_public, renewed.credential_public);
            assert_ne!(before.jwt, renewed.jwt);
            assert_eq!(broker.connections.lock().unwrap().len(), dials);
            assert_eq!(broker.closed.lock().unwrap().len(), closes);
        }
    }

    #[tokio::test]
    async fn rotation_pending_close_warns_and_keeps_replacement() {
        let (connector, broker, publisher) = rotation_fixture().await;
        broker.close_pending.store(true, Ordering::SeqCst);
        rotate(&connector.holder, &broker).await;
        let (_, logs) = broca_test_support::capture_logs(async {
            let _receipt = publisher.publish(&publication()).await.unwrap();
            let _receipt = publisher.publish(&publication()).await.unwrap();
        })
        .await;
        assert_eq!(broker.closed.lock().unwrap().len(), 1);
        assert_eq!(broker.connections.lock().unwrap().len(), 2);
        assert_eq!(broker.published.lock().unwrap().len(), 3);
        assert!(logs.iter().any(|event| event.target == "bus"
            && event.level == tracing::Level::WARN
            && event.message() == "ck-bus old connection close pending"));
    }

    #[tokio::test]
    async fn rotation_initial_handshake_race_closes_stale_prefix() {
        let ckbus = Arc::new(CkBus::default());
        let broker = Broker::new(ckbus.clone());
        let connector = NatsConnector {
            holder: CredentialHolder::with_route(ckbus.clone()),
            dialer: Arc::new(broker.clone()),
            publisher: Mutex::new(None),
            publisher_changed: watch::Sender::default(),
            try_again: Arc::default(),
        };
        let publisher = connector.connect().await.unwrap().publisher;
        let initial = connector.holder.current().await.unwrap();
        ckbus.issue_elsewhere();
        let _receipt = publisher.publish(&publication()).await.unwrap();
        assert_eq!(
            broker.closed.lock().unwrap().as_slice(),
            std::slice::from_ref(&initial.credential_public)
        );
        let connections = broker.connections.lock().unwrap();
        assert_eq!(connections.len(), 2);
        assert_eq!(connections[0].inbox_prefix, initial.inbox_prefix);
        assert_eq!(
            connections[1].inbox_prefix,
            format!("_INBOX.{}", ckbus.current().unwrap())
        );
        assert!(connections[0].closed.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn rotation_closing_permission_violations_do_not_reach_health() {
        let (connector, broker, publisher) = rotation_fixture().await;
        let store = SqliteStore::open_in_memory().unwrap();
        store.enable_bus_events("box_test").unwrap();
        rotate(&connector.holder, &broker).await;
        queue_run(
            &store,
            &BindIdentity::new("/test", "test", "closing"),
            "closing",
            1,
        );
        let (_, logs) = broca_test_support::capture_logs(async {
            assert_eq!(drain(&store, publisher.as_ref()).await, Some(2));
        })
        .await;
        assert_eq!(
            broker.closing_violations.lock().unwrap().len(),
            1,
            "the old connection must have emitted its closing inbox violation"
        );
        assert_eq!(store.bus_metrics().snapshot()["bus_publish_failures"], 0);
        assert!(!logs
            .iter()
            .any(|event| event.message().contains("permission")));
    }

    #[tokio::test]
    async fn rotation_swap_info_logs_only_public_key_prefixes() {
        let (connector, broker, publisher) = rotation_fixture().await;
        let old = connector.holder.current().await.unwrap();
        let new = rotate(&connector.holder, &broker).await;
        let (_, logs) = broca_test_support::capture_logs(async {
            let _receipt = publisher.publish(&publication()).await.unwrap();
            let _receipt = publisher.publish(&publication()).await.unwrap();
        })
        .await;
        let swaps: Vec<_> = logs
            .iter()
            .filter(|event| {
                event.target == "bus"
                    && event.message() == "ck-bus connection swapped to re-issued credential"
            })
            .collect();
        assert_eq!(swaps.len(), 1);
        assert_eq!(swaps[0].level, tracing::Level::INFO);
        assert_eq!(
            swaps[0].fields["old_key_prefix"],
            old.credential_public[..8]
        );
        assert_eq!(
            swaps[0].fields["new_key_prefix"],
            new.credential_public[..8]
        );
        assert_eq!(
            swaps[0].fields.len(),
            3,
            "only the message and two prefixes belong in the swap log"
        );
        assert!(logs.iter().any(|event| event.level == tracing::Level::INFO
            && event.message() == "ck-bus old connection closed"));
        let logged = format!("{logs:?}");
        for secret in [
            &old.credential_public,
            &new.credential_public,
            &old.jwt,
            &new.jwt,
        ] {
            assert!(!logged.contains(secret));
        }
        assert!(!logged.contains(&STANDARD.encode(new.credential_public.as_bytes())));
    }

    /// A renewal ck-bus refuses as revoked replaces the key instead of failing every
    /// connection until the JWT expires.
    #[tokio::test]
    async fn a_renewal_refused_as_revoked_reissues() {
        let ckbus = Arc::new(CkBus::default());
        let holder = CredentialHolder::with_route(ckbus.clone());
        let first = holder.current().await.unwrap();
        holder.state.lock().await.current.as_mut().unwrap().exp = now_ms() / 1000 + 60;
        ckbus.issue_elsewhere();
        let renewed = holder.current().await.unwrap();
        assert_ne!(renewed.credential_public, first.credential_public);
        assert_eq!(Some(renewed.credential_public), ckbus.current());
        assert_eq!(ckbus.issued(), 2);
    }

    /// A renewal that fails while the JWT still works is tried again only after
    /// `RENEW_RETRY_MS`, not by every caller in between: each attempt holds the holder's lock
    /// for up to the route's whole budget, and every publish and handshake needs that lock.
    #[tokio::test(start_paused = true)]
    async fn a_failed_renewal_waits_its_retry_delay_before_the_next_attempt() {
        let exp = now_ms() / 1000 + 60;
        let renew_call = "ckbus.credential_renew";
        let route = Arc::new(FakeRoute(StdMutex::new(VecDeque::from([
            (
                "ckbus.credential",
                json!({}),
                Ok(
                    json!({"jwt":"fixture","exp":exp,"acct":"box_test","inbox_prefix":"_INBOX.U_fixture","server_url":"nats://127.0.0.1:1","credential_public":"U_fixture"}),
                ),
            ),
            (
                renew_call,
                json!({"credential_public":"U_fixture"}),
                Err(CkbusError::TimedOut { method: renew_call }),
            ),
        ]))));
        let holder = CredentialHolder::with_route(route.clone());
        // Issued already inside the refresh margin, so the next call renews, and fails.
        assert_eq!(holder.current().await.unwrap().jwt, "fixture");
        assert_eq!(holder.current().await.unwrap().jwt, "fixture");
        assert!(route.0.lock().unwrap().is_empty());
        // Within the retry delay the working JWT is served with no ck-bus call: FakeRoute
        // panics on a request it doesn't expect.
        tokio::time::advance(Duration::from_millis(RENEW_RETRY_MS - 1)).await;
        assert_eq!(holder.current().await.unwrap().jwt, "fixture");
        // Once it has passed, the next caller renews.
        route.0.lock().unwrap().push_back((
            renew_call,
            json!({"credential_public":"U_fixture"}),
            Ok(json!({"jwt":"renewed","exp":exp + 3600,"credential_public":"U_fixture"})),
        ));
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(holder.current().await.unwrap().jwt, "renewed");
        assert!(route.0.lock().unwrap().is_empty());
    }

    /// A broker slow to acknowledge one JetStream publish holds up only that publish: a live
    /// step event goes out on the same connection meanwhile, rather than queueing behind the
    /// acknowledgement on the shared connection's lock.
    #[tokio::test(start_paused = true)]
    async fn a_slow_acknowledgement_does_not_hold_up_live_step_events() {
        use crate::step_events::StepEventPublisher;
        let (connector, broker, publisher) = rotation_fixture().await;
        let subject = connector.live_subject("broca").await.unwrap();
        let started = broker.publishes_started.load(Ordering::SeqCst);
        let unacknowledged = broker.publish_gate.write().await;
        let slow = tokio::spawn(async move { publisher.publish(&publication()).await });
        while broker.publishes_started.load(Ordering::SeqCst) == started {
            tokio::task::yield_now().await;
        }
        // The clock is paused, so this bound passes only once every task is blocked: a live
        // publish that waits behind the acknowledgement times out at once.
        let live = tokio::time::timeout(
            Duration::from_secs(5),
            StepEventPublisher::publish(&connector, &subject, b"step body".to_vec()),
        )
        .await;
        assert!(
            live.is_ok(),
            "a live step event waited behind an unacknowledged publish"
        );
        live.unwrap().unwrap();
        drop(unacknowledged);
        let _receipt = slow.await.unwrap().unwrap();
        assert_eq!(broker.live.lock().unwrap().len(), 1);
        assert_eq!(broker.connections.lock().unwrap().len(), 1);
    }

    /// `ckbus_generation_not_live` means this process is being replaced: the holder issues
    /// nothing in answer and makes no further ck-bus calls.
    #[tokio::test]
    async fn generation_not_live_stops_without_reissuing() {
        let exp = now_ms() / 1000 + 3600;
        let route = Arc::new(FakeRoute(StdMutex::new(VecDeque::from([
            (
                "ckbus.credential",
                json!({}),
                Ok(
                    json!({"jwt":"fixture","exp":exp,"acct":"box_test","inbox_prefix":"_INBOX.U_fixture","server_url":"nats://127.0.0.1:1","credential_public":"U_fixture"}),
                ),
            ),
            (
                "ckbus.nonce_sign",
                json!({"nonce_b64":STANDARD.encode(b"n"),"credential_public":"U_fixture"}),
                Err(refused("ckbus.nonce_sign", CODE_GENERATION_NOT_LIVE)),
            ),
        ]))));
        let holder = CredentialHolder::with_route(route.clone());
        let error = holder.authenticate(b"n").await.err().unwrap();
        assert_eq!(error.code(), Some(CODE_GENERATION_NOT_LIVE));
        // FakeRoute panics on any further call, so these prove no ck-bus request is made.
        assert_eq!(holder.current().await.err().unwrap(), CkbusError::Stopped);
        assert_eq!(
            holder.authenticate(b"n").await.err().unwrap(),
            CkbusError::Stopped
        );
        assert!(route.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn bus_account_discovery_and_renewal_do_not_wait_for_broker_connection() {
        let exp = now_ms() / 1000 + 900;
        let route = Arc::new(FakeRoute(StdMutex::new(VecDeque::from([
            (
                "ckbus.credential",
                json!({}),
                Ok(
                    json!({"jwt":"fixture","exp":exp,"acct":"box_test","inbox_prefix":"_INBOX.U_fixture","server_url":"nats://127.0.0.1:1","credential_public":"U_fixture"}),
                ),
            ),
            (
                "ckbus.credential_renew",
                json!({"credential_public":"U_fixture"}),
                Ok(json!({"jwt":"renewed","exp":exp,"credential_public":"U_fixture"})),
            ),
        ]))));
        let connector = NatsConnector {
            holder: CredentialHolder::with_route(route.clone()),
            dialer: Arc::new(NatsDialer),
            publisher: Mutex::new(None),
            publisher_changed: watch::Sender::default(),
            try_again: Arc::default(),
        };
        let connection = connector.connect().await.unwrap();
        assert_eq!(connection.account.account(), "box_test");
        connector
            .holder
            .state
            .lock()
            .await
            .current
            .as_mut()
            .unwrap()
            .exp = now_ms() / 1000 + 60;
        let renewed = connector.connect().await.unwrap();
        assert!(renewed.refresh_at_ms > now_ms());
        assert!(route.0.lock().unwrap().is_empty());
    }

    /// ck-bus minting real user credentials from a private broker's trust chain, with one
    /// current key as ck-bus keeps it. Keys are minted up front because the trust chain
    /// belongs to the broker the test owns.
    struct RealCkBus {
        acct: String,
        server_url: String,
        /// Keys not yet issued, each with its user JWT.
        unissued: StdMutex<VecDeque<(Arc<nkeys::KeyPair>, String)>>,
        current: StdMutex<Option<Arc<nkeys::KeyPair>>>,
        issued: std::sync::atomic::AtomicU32,
    }
    impl RealCkBus {
        fn mint(&self) -> (Arc<nkeys::KeyPair>, String) {
            let (key, jwt) = self.unissued.lock().unwrap().pop_front().unwrap();
            *self.current.lock().unwrap() = Some(key.clone());
            (key, jwt)
        }
    }
    #[async_trait]
    impl CredentialRoute for RealCkBus {
        async fn call(
            &self,
            method: &'static str,
            params: serde_json::Value,
        ) -> Result<serde_json::Value, CkbusError> {
            match method {
                "ckbus.credential" => {
                    self.issued
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let (key, jwt) = self.mint();
                    let public = key.public_key();
                    Ok(
                        json!({"jwt":jwt,"exp":now_ms() / 1000 + 3600,"acct":self.acct,
                        "inbox_prefix":ConnectConfig::new(public.clone()).unwrap().inbox_prefix(),
                        "server_url":self.server_url,"credential_public":public}),
                    )
                }
                "ckbus.nonce_sign" => {
                    let current = self.current.lock().unwrap().clone().unwrap();
                    if params["credential_public"].as_str() != Some(&current.public_key()) {
                        return Err(refused(method, CODE_SUPERSEDED));
                    }
                    let nonce = STANDARD
                        .decode(params["nonce_b64"].as_str().unwrap())
                        .unwrap();
                    Ok(json!({"signature_b64":STANDARD.encode(current.sign(&nonce).unwrap())}))
                }
                other => panic!("unexpected ck-bus method {other}"),
            }
        }
    }

    fn account_jwt(signer: &nkeys::KeyPair, subject: &str, nats: serde_json::Value) -> String {
        use base64::engine::general_purpose::URL_SAFE_NO_PAD;
        use sha2::{Digest, Sha256};
        let iat = cortexkit_bus_testkit::trust::unix_now() - 120;
        let mut claims =
            json!({"jti":"","iat":iat,"iss":signer.public_key(),"sub":subject,"nats":nats});
        claims["jti"] = format!("{:X}", Sha256::digest(claims.to_string())).into();
        let input = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(br#"{"alg":"ed25519-nkey","typ":"JWT"}"#),
            URL_SAFE_NO_PAD.encode(claims.to_string())
        );
        format!(
            "{input}.{}",
            URL_SAFE_NO_PAD.encode(signer.sign(input.as_bytes()).unwrap())
        )
    }

    /// The real handshake against a private broker. ck-bus retired the process's key before
    /// the connection opened, so the broker's nonce cannot be signed with it: the holder
    /// re-issues once, the connection authenticates on the new key, and the queued outbox
    /// drains through JetStream.
    #[tokio::test]
    async fn real_broker_handshake_reissues_a_retired_key_and_the_outbox_drains() {
        use cortexkit_bus_testkit::{
            trust::{box_root_id, signer_root_id, unix_now},
            BusOptions, BusServer,
        };
        let dir = broca_test_support::scratch_root().join(format!(
            "bus-reissue-{}-{}",
            std::process::id(),
            now_ms()
        ));
        let bus = match BusServer::start(BusOptions {
            directory: Some(dir.join("broker")),
            ..Default::default()
        })
        .await
        {
            Ok(bus) => bus,
            Err(error) => {
                cortexkit_bus_testkit::skip_or_fail(error);
                return;
            }
        };
        // The testkit's default account has no JetStream quota; provision a disposable one.
        let account = nkeys::KeyPair::new_account();
        let claims = json!({"type":"account","version":2,"signing_keys":[bus.trust.box_root_public()],"limits":{"subs":-1,"data":-1,"payload":-1,"imports":-1,"exports":-1,"wildcards":true,"conn":-1,"leaf":-1,"mem_storage":-1,"disk_storage":-1,"streams":-1,"consumer":-1},"default_permissions":{"pub":{},"sub":{}}});
        std::fs::write(
            bus.dir
                .join("jwt")
                .join(format!("{}.jwt", account.public_key())),
            account_jwt(
                &bus.trust.signer.root(&signer_root_id()).pair,
                &account.public_key(),
                claims,
            ),
        )
        .unwrap();
        let user_jwt = |user: &nkeys::KeyPair| {
            bus.trust
                .user_jwt(&box_root_id(), &account.public_key(), user, unix_now() - 60)
        };
        let names = AccountNames::derive("box_broca_test").unwrap();
        // Provision the event stream over a connection of its own.
        let admin = Arc::new(nkeys::KeyPair::new_user());
        let admin_options = async_nats::ConnectOptions::with_jwt(user_jwt(&admin), {
            let admin = admin.clone();
            move |nonce| {
                let admin = admin.clone();
                async move { admin.sign(&nonce).map_err(async_nats::AuthError::new) }
            }
        });
        let admin_conn = NatsConnection::connect(
            &bus.url,
            admin_options,
            ConnectConfig::new(admin.public_key()).unwrap(),
        )
        .await
        .unwrap();
        async_nats::jetstream::new(admin_conn.client())
            .create_stream(async_nats::jetstream::stream::Config {
                name: names.streams().event.clone(),
                subjects: vec![names.event_binding()],
                duplicate_window: Duration::from_secs(120),
                ..Default::default()
            })
            .await
            .unwrap();
        let ckbus = Arc::new(RealCkBus {
            acct: names.account().to_owned(),
            server_url: bus.url.clone(),
            unissued: StdMutex::new(
                (0..3)
                    .map(|_| {
                        let user = Arc::new(nkeys::KeyPair::new_user());
                        let jwt = user_jwt(&user);
                        (user, jwt)
                    })
                    .collect(),
            ),
            current: StdMutex::new(None),
            issued: Default::default(),
        });
        let connector = Arc::new(NatsConnector::new(CredentialHolder::with_route(
            ckbus.clone(),
        )));
        let connection = connector.connect().await.unwrap();
        let first = connector.holder.current().await.unwrap().credential_public;
        // Another issue retires the key the holder has, before any connection is open.
        ckbus.mint();
        let store = SqliteStore::open_in_memory().unwrap();
        store.enable_bus_events(names.account()).unwrap();
        let session = BindIdentity::new("/test", "test", "real-reissue");
        queue_run(&store, &session, "queued", 1);
        assert_eq!(
            drain(&store, connection.publisher.as_ref()).await,
            Some(2),
            "the queued events never reached JetStream"
        );
        let current = connector.holder.current().await.unwrap().credential_public;
        assert_ne!(current, first);
        assert_eq!(
            Some(current),
            ckbus
                .current
                .lock()
                .unwrap()
                .as_ref()
                .map(|k| k.public_key())
        );
        assert_eq!(
            ckbus.issued.load(std::sync::atomic::Ordering::Relaxed),
            2,
            "one re-issue serves the connection"
        );
        let info = async_nats::jetstream::new(admin_conn.client())
            .get_stream(names.streams().event.clone())
            .await
            .unwrap()
            .info()
            .await
            .unwrap()
            .state
            .messages;
        assert_eq!(info, 2);
        routing_hints::check_live_link(&connector, &admin_conn, &names).await;
        assert_eq!(ckbus.issued.load(Ordering::Relaxed), 2);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
