// Included in executor::tests so these drive the executor's real `decide_auth` against a real
// `VaultClient`; only the daemon on the other end of the socket is a stand-in.

/// A subc daemon stand-in hosting only the credentials module. It answers the catalog and
/// route-open control requests a `VaultClient` makes, answers every `credential.get_scoped`
/// with a token for the credential's current record_version or a scripted reply, and keeps
/// the method and params of every vault request exactly as they arrived.
/// A `credential.get` is answered too, so a regression that sends one is recorded and seen by
/// the assertions rather than failing somewhere less legible.
struct CapturingVaultDaemon {
    connection_file: std::path::PathBuf,
    /// Every vault request, in arrival order: (method, params).
    requests: Arc<std::sync::Mutex<Vec<(String, serde_json::Value)>>>,
    /// The consumer identity's module id presented on each route open, in order.
    route_open_identities: Arc<std::sync::Mutex<Vec<Option<String>>>>,
    route_opens: Arc<std::sync::atomic::AtomicUsize>,
    route_open_starts: Arc<std::sync::Mutex<Vec<tokio::time::Instant>>>,
    errors: Arc<std::sync::Mutex<Vec<String>>>,
    /// The records the stand-in serves, shared with its connections.
    record: Arc<std::sync::Mutex<StandInRecord>>,
    server: tokio::task::JoinHandle<()>,
}

/// How the stand-in answers the credentials module's `route.open`: the refusals a restarting
/// module produces come from the daemon, before the vault sees anything.
#[derive(Clone, Copy)]
enum RouteOpenScript {
    Accept,
    /// Refuse the first `refusals` opens with `code`, then accept.
    RefuseThenAccept {
        code: &'static str,
        refusals: usize,
    },
    /// Refuse every open with `code`.
    RefuseForever(&'static str),
}

impl CapturingVaultDaemon {
    async fn start(root: &std::path::Path) -> Self {
        Self::start_with(root, RouteOpenScript::Accept).await
    }

    async fn start_with(root: &std::path::Path, script: RouteOpenScript) -> Self {
        Self::start_scripted(
            root,
            script,
            false,
            ReportScript::MarksStale,
            ExpiryScript::default(),
        )
        .await
    }

    /// As [`Self::start`], handling failure reports as `reports` says.
    async fn start_handling_reports(root: &std::path::Path, reports: ReportScript) -> Self {
        Self::start_scripted(
            root,
            RouteOpenScript::Accept,
            false,
            reports,
            ExpiryScript::default(),
        )
        .await
    }

    /// As [`Self::start`], serving tokens that expire as `expiry` says.
    async fn start_expiring(root: &std::path::Path, expiry: ExpiryScript) -> Self {
        Self::start_scripted(
            root,
            RouteOpenScript::Accept,
            false,
            ReportScript::MarksStale,
            expiry,
        )
        .await
    }

    /// As [`Self::start`], answering every `credential.get_scoped` with the vault's
    /// `not_found` refusal, the answer for both an unknown id and a missing grant.
    async fn start_refusing_scoped_reads(root: &std::path::Path) -> Self {
        Self::start_scripted(
            root,
            RouteOpenScript::Accept,
            true,
            ReportScript::MarksStale,
            ExpiryScript::default(),
        )
        .await
    }

    async fn start_scripted(
        root: &std::path::Path,
        script: RouteOpenScript,
        scoped_not_found: bool,
        reports: ReportScript,
        expiry: ExpiryScript,
    ) -> Self {
        use subc_transport::connection_file::{ConnectionInfo, Endpoint, SCHEMA_VERSION};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let key = vec![0x7e; 32];
        let daemon_id = [0xe7; 16];
        let connection_file = root.join("vault-connection.json");
        subc_transport::connection_file::write_atomic(
            &connection_file,
            &ConnectionInfo {
                schema: SCHEMA_VERSION,
                wire_version: None,
                endpoints: vec![Endpoint {
                    host: "127.0.0.1".into(),
                    port,
                }],
                key: key.clone(),
                daemon_id,
                pid: std::process::id(),
                daemon_ver: "capturing-vault".into(),
            },
        )
        .unwrap();
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let route_open_identities = Arc::new(std::sync::Mutex::new(Vec::new()));
        let route_opens = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let route_open_starts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let errors = Arc::new(std::sync::Mutex::new(Vec::new()));
        let record = Arc::new(std::sync::Mutex::new(StandInRecord::default()));
        let shared_record = record.clone();
        let server = {
            let requests = requests.clone();
            let route_open_identities = route_open_identities.clone();
            let route_opens = route_opens.clone();
            let errors = errors.clone();
            tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        return;
                    };
                    let (key, requests, errors) = (key.clone(), requests.clone(), errors.clone());
                    let route_open_identities = route_open_identities.clone();
                    let route_opens = route_opens.clone();
                    let record = record.clone();
                    tokio::spawn(async move {
                        if let Err(error) = serve_capturing_vault(
                            stream,
                            key,
                            daemon_id,
                            CapturedTraffic {
                                requests,
                                route_open_identities,
                                route_opens,
                            },
                            script,
                            scoped_not_found,
                            reports,
                            expiry,
                            record,
                        )
                        .await
                        {
                            errors.lock().unwrap().push(error);
                        }
                    });
                }
            })
        };
        Self {
            connection_file,
            requests,
            route_open_identities,
            route_opens,
            route_open_starts,
            errors,
            record: shared_record,
            server,
        }
    }

    /// Serves `payload` as the value of the deployment-key record `credential_id`, or answers
    /// `not_found` for it when `None`, as claustrum does for a missing record or grant.
    fn serve_deployment_key(&self, credential_id: &str, payload: Option<Vec<u8>>) {
        let mut record = self.record.lock().unwrap();
        match payload {
            Some(payload) => record
                .deployment_keys
                .insert(credential_id.to_string(), payload),
            None => record.deployment_keys.remove(credential_id),
        };
    }

    fn hold_next_scoped_read(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (arrived, request) = tokio::sync::oneshot::channel();
        let (release, resume) = tokio::sync::oneshot::channel();
        self.record.lock().unwrap().held_read = Some(HeldScopedRead {
            arrived,
            resume: Some(resume),
        });
        (request, release)
    }

    /// Withhold the next read's reply without blocking later requests on the connection.
    #[cfg(feature = "test-clock")]
    fn leave_next_scoped_read_unanswered(&self) -> tokio::sync::oneshot::Receiver<()> {
        let (arrived, request) = tokio::sync::oneshot::channel();
        self.record.lock().unwrap().held_read = Some(HeldScopedRead {
            arrived,
            resume: None,
        });
        request
    }

    /// Refuse successive scoped reads before forwarding them. Keep refusing with the last
    /// code if extra reads arrive, so an unexpected read cannot admit a run with a fake token.
    fn refuse_scoped_reads_from_daemon(&self, codes: [&'static str; 2]) {
        self.record.lock().unwrap().scoped_daemon_refusals = codes.into();
    }

    /// The params of every `credential.get_scoped`, in arrival order.
    fn scoped_reads(&self) -> Vec<serde_json::Value> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(method, _)| method == "credential.get_scoped")
            .map(|(_, params)| params.clone())
            .collect()
    }

    fn requests(&self) -> Vec<(String, serde_json::Value)> {
        self.requests.lock().unwrap().clone()
    }

    fn route_open_count(&self) -> usize {
        self.route_opens.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn assert_healthy(&self) {
        assert!(
            self.errors.lock().unwrap().is_empty(),
            "vault stand-in failed: {:?}",
            self.errors.lock().unwrap()
        );
    }
}

impl Drop for CapturingVaultDaemon {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// How the stand-in handles `credential.report_auth_failure`, modelled on claustrum's read
/// surface: a report naming the CURRENT record_version marks the record stale, and the next
/// scoped read of a stale record refreshes it to a higher version.
#[derive(Clone, Copy)]
enum ReportScript {
    /// The vault's real behaviour: a current-version report marks the record stale.
    MarksStale,
    /// The report changes nothing, as for a version the vault no longer holds: the next read
    /// serves the same version again.
    NotApplied,
    /// Another reader refreshed the record between broca's read and its report, so the report
    /// names a superseded version and is not applied, and the re-read serves the newer token.
    AnotherReaderRefreshed,
    /// After the report the credential needs re-authentication: the refresh token is dead.
    NeedsReauth,
}

/// When the stand-in's tokens expire, and which read it refuses. The default serves tokens
/// that never expire (as for an API key) and refuses nothing.
#[derive(Clone, Copy, Default)]
struct ExpiryScript {
    /// Remaining life of the admission token (version 1) when it is served. A token served by a
    /// refresh has an hour left. `None` serves every token without an expiry.
    first_ttl_ms: Option<i64>,
    /// The 1-based `credential.get_scoped` read the stand-in refuses with `refresh_failed`.
    refuse_read: Option<usize>,
    /// The provider account the token belongs to. `None` models older vault responses that
    /// returned a token without identifying its account.
    account_id: Option<&'static str>,
    /// Drop the connection on this 1-based scoped read without a vault reply.
    drop_read: Option<usize>,
    /// Serve the current version unchanged even when the requested TTL is not met.
    unchanged_read: Option<usize>,
    /// Script a JWT and, optionally, a different vault account after rotation.
    chatgpt_jwt: bool,
    refreshed_account_id: Option<&'static str>,
    refreshed_jwt_other_account: bool,
    /// A credential id the stand-in answers `not_found` for, as the vault does for a credential
    /// this principal holds no grant for. Every other credential is served.
    missing_credential: Option<&'static str>,
}

/// The life a token served by a refresh has left.
const REFRESHED_TTL_MS: i64 = 60 * 60 * 1000;

/// The one credential record the stand-in serves, shared across its connections.
#[derive(Default)]
struct StandInRecord {
    listing: Option<ListingReply>,
    scoped_daemon_refusals: std::collections::VecDeque<&'static str>,
    /// Per-credential read scripts; the final reply remains until the test changes it.
    credential_replies:
        std::collections::HashMap<String, std::collections::VecDeque<serde_json::Value>>,
    /// Bumped by each refresh; 0 means "not read yet" and is shown as version 1.
    version: u64,
    stale: bool,
    reported: bool,
    /// When the current version expires, in Unix milliseconds; `None` for no expiry.
    expires_at_ms: Option<i64>,
    /// How many `credential.get_scoped` reads have arrived.
    scoped_reads: usize,
    held_read: Option<HeldScopedRead>,
    /// The deployment-key records (`opaque:broca-deployment:<id>`) and their values. A
    /// deployment-key id not listed is answered `not_found`.
    deployment_keys: std::collections::HashMap<String, Vec<u8>>,
    /// Whether a read of a deployment key is answered `vault_locked`.
    keys_locked: bool,
}

struct HeldScopedRead {
    arrived: tokio::sync::oneshot::Sender<()>,
    resume: Option<tokio::sync::oneshot::Receiver<()>>,
}

#[derive(Clone)]
enum ListingReply {
    Silent,
    Locked,
    Listed {
        listing: Arc<broca_subc::vault::ScopedList>,
        release: Option<Arc<tokio::sync::Notify>>,
    },
}

/// The token the stand-in serves at `version`: version 1 is the admission token.
fn stand_in_token(version: u64) -> String {
    if version <= 1 {
        "stand-in-token".into()
    } else {
        format!("stand-in-token-v{version}")
    }
}

/// What the stand-in records, shared across its connections.
struct CapturedTraffic {
    requests: Arc<std::sync::Mutex<Vec<(String, serde_json::Value)>>>,
    route_open_identities: Arc<std::sync::Mutex<Vec<Option<String>>>>,
    route_opens: Arc<std::sync::atomic::AtomicUsize>,
}

#[allow(clippy::too_many_arguments)]
async fn serve_capturing_vault(
    mut stream: tokio::net::TcpStream,
    key: Vec<u8>,
    daemon_id: [u8; 16],
    captured: CapturedTraffic,
    script: RouteOpenScript,
    scoped_not_found: bool,
    reports: ReportScript,
    expiry: ExpiryScript,
    record: Arc<std::sync::Mutex<StandInRecord>>,
) -> Result<(), String> {
    let CapturedTraffic {
        requests,
        route_open_identities,
        route_opens,
    } = captured;
    use subc_control::{CatalogEntry, ClientControlRequest, ClientControlResponse};
    use subc_protocol::{Flags, Frame, FrameType, Priority};
    use subc_transport::{read_frame, write_frame};

    async fn respond(
        stream: &mut tokio::net::TcpStream,
        request: &Frame,
        priority: Priority,
        body: Vec<u8>,
    ) -> Result<(), String> {
        let response = Frame::build(
            FrameType::Response,
            Flags::new(false, priority, false),
            request.header.channel,
            request.header.epoch,
            request.header.corr,
            body,
        )
        .map_err(|error| format!("build response: {error}"))?;
        write_frame(stream, &response)
            .await
            .map_err(|error| format!("write response: {error}"))
    }

    subc_transport::authenticate_server(
        &mut stream,
        &key,
        &daemon_id,
        "capturing-vault",
        broca_test_support::STAND_IN_AUTH_DEADLINE,
    )
    .await
    .map_err(|error| format!("authenticate: {error}"))?;
    let mut next_route: u16 = 10;
    while let Some(frame) = read_frame(&mut stream)
        .await
        .map_err(|error| format!("read frame: {error}"))?
    {
        match (frame.header.channel, frame.header.ty) {
            (0, FrameType::Ping) => {
                let pong = Frame::build(
                    FrameType::Pong,
                    frame.header.flags,
                    0,
                    0,
                    frame.header.corr,
                    Vec::new(),
                )
                .map_err(|error| format!("build pong: {error}"))?;
                write_frame(&mut stream, &pong)
                    .await
                    .map_err(|error| format!("write pong: {error}"))?;
            }
            (0, FrameType::Request) => {
                let request = serde_json::from_slice::<ClientControlRequest>(&frame.body)
                    .map_err(|error| format!("decode control request: {error}"))?;
                if let ClientControlRequest::RouteOpen {
                    consumer_identity, ..
                } = &request
                {
                    route_open_identities.lock().unwrap().push(
                        consumer_identity
                            .as_ref()
                            .map(|identity| identity.module_id.clone()),
                    );
                }
                if matches!(request, ClientControlRequest::RouteOpen { .. }) {
                    let seen = route_opens.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let refusal = match script {
                        RouteOpenScript::Accept => None,
                        RouteOpenScript::RefuseThenAccept { code, refusals } => {
                            (seen < refusals).then_some(code)
                        }
                        RouteOpenScript::RefuseForever(code) => Some(code),
                    };
                    if let Some(code) = refusal {
                        let body = serde_json::to_vec(&serde_json::json!({
                            "code": code,
                            "message": "stand-in refusal"
                        }))
                        .map_err(|error| error.to_string())?;
                        let refused = Frame::build(
                            FrameType::Error,
                            Flags::new(false, Priority::Passive, false),
                            frame.header.channel,
                            frame.header.epoch,
                            frame.header.corr,
                            body,
                        )
                        .map_err(|error| format!("build refusal: {error}"))?;
                        write_frame(&mut stream, &refused)
                            .await
                            .map_err(|error| format!("write refusal: {error}"))?;
                        continue;
                    }
                }
                let response = match request {
                    ClientControlRequest::CatalogList { .. } => {
                        ClientControlResponse::CatalogList {
                            generation: 1,
                            modules: vec![CatalogEntry::new(
                                broca_module_serve::consumer_routes::CREDENTIALS_MODULE_ID,
                                Vec::new(),
                                vec![
                                    "credential.get".into(),
                                    "credential.get_scoped".into(),
                                    "credential.status".into(),
                                    "credential.report_auth_failure".into(),
                                ],
                            )
                            .with_module_version(Some("stand-in".into()))
                            .with_ready(true)],
                            subc_ops: Vec::new(),
                        }
                    }
                    ClientControlRequest::RouteOpen { .. } => {
                        next_route += 1;
                        ClientControlResponse::RouteOpen {
                            route_channel: next_route,
                            route_epoch: 1,
                            request_window: None,
                            watch_window: None,
                        }
                    }
                    other => return Err(format!("unexpected control request: {other:?}")),
                };
                let body = serde_json::to_vec(&response).map_err(|error| error.to_string())?;
                respond(&mut stream, &frame, Priority::Passive, body).await?;
            }
            (channel, FrameType::Request) if channel != 0 => {
                let request: serde_json::Value = serde_json::from_slice(&frame.body)
                    .map_err(|error| format!("decode route request: {error}"))?;
                let method = request["method"].as_str().unwrap_or_default().to_string();
                if method == "credential.list_scoped" {
                    let script = record.lock().unwrap().listing.clone();
                    if let Some(script) = script {
                        requests
                            .lock()
                            .unwrap()
                            .push((method, request["params"].clone()));
                        match script {
                            ListingReply::Silent => {}
                            ListingReply::Locked => {
                                let body =
                                    br#"{"result":{"error":{"code":"vault_locked"}}}"#.to_vec();
                                respond(&mut stream, &frame, Priority::Interactive, body).await?;
                            }
                            ListingReply::Listed { listing, release } => {
                                if let Some(release) = release {
                                    release.notified().await;
                                }
                                let body = serde_json::to_vec(
                                    &serde_json::json!({"result": listing.as_ref()}),
                                )
                                .map_err(|error| error.to_string())?;
                                respond(&mut stream, &frame, Priority::Interactive, body).await?;
                            }
                        }
                        continue;
                    }
                }
                let token = |version: u64, expires_at_ms: Option<i64>| {
                    let secret = if expiry.chatgpt_jwt {
                        chatgpt_test_token(version, expiry.refreshed_jwt_other_account)
                    } else {
                        stand_in_token(version)
                    };
                    let account_id = if version > 1 {
                        expiry.refreshed_account_id.or(expiry.account_id)
                    } else {
                        expiry.account_id
                    };
                    serde_json::json!({"result": {
                        "payload": secret.into_bytes(),
                        "expires_at_ms": expires_at_ms,
                        "record_version": version.max(1),
                        "account_id": account_id,
                        // The stand-in providers listen on the loopback.
                        "hosts": ["127.0.0.1", "localhost"]
                    }})
                };
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis() as i64;
                // The vault's refusal shape, as claustrum's read surface sends it.
                let not_found = serde_json::json!({"result": {"error": {
                    "class": "permanent",
                    "code": "not_found"
                }}});
                let daemon_refusal = if method == "credential.get_scoped" {
                    let held = record.lock().unwrap().held_read.take();
                    if let Some(held) = held {
                        let _ = held.arrived.send(());
                        if let Some(resume) = held.resume {
                            let _ = resume.await;
                        } else {
                            requests
                                .lock()
                                .unwrap()
                                .push((method, request["params"].clone()));
                            record.lock().unwrap().scoped_reads += 1;
                            continue;
                        }
                    }
                    let mut state = record.lock().unwrap();
                    if expiry
                        .drop_read
                        .is_some_and(|wanted| state.scoped_reads + 1 >= wanted)
                    {
                        state.scoped_reads += 1;
                        return Ok(());
                    }
                    let codes = &mut state.scoped_daemon_refusals;
                    let code = if codes.len() > 1 {
                        codes.pop_front()
                    } else {
                        codes.front().copied()
                    };
                    if code.is_some() {
                        state.scoped_reads += 1;
                    }
                    code
                } else {
                    None
                };
                if let Some(code) = daemon_refusal {
                    requests
                        .lock()
                        .unwrap()
                        .push((method, request["params"].clone()));
                    let body = serde_json::to_vec(&serde_json::json!({
                        "code": code,
                        "message": "stand-in refusal"
                    }))
                    .map_err(|error| error.to_string())?;
                    let refused = Frame::build(
                        FrameType::Error,
                        Flags::new(false, Priority::Interactive, false).with_daemon_origin(),
                        frame.header.channel,
                        frame.header.epoch,
                        frame.header.corr,
                        body,
                    )
                    .map_err(|error| format!("build scoped read refusal: {error}"))?;
                    write_frame(&mut stream, &refused)
                        .await
                        .map_err(|error| format!("write scoped read refusal: {error}"))?;
                    continue;
                }
                let scripted = if method == "credential.get_scoped" {
                    let mut state = record.lock().unwrap();
                    let replies = request["params"]["credential_id"]
                        .as_str()
                        .and_then(|id| state.credential_replies.get_mut(id));
                    let reply = replies.and_then(|replies| {
                        if replies.len() > 1 {
                            replies.pop_front()
                        } else {
                            replies.front().cloned()
                        }
                    });
                    if reply.is_some() {
                        state.scoped_reads += 1;
                    }
                    reply
                } else {
                    None
                };
                let reply = match method.as_str() {
                    _ if scripted.is_some() => scripted.unwrap(),
                    "credential.get" => token(1, None),
                    "credential.get_scoped"
                        if request["params"]["credential_id"]
                            .as_str()
                            .is_some_and(|id| id.starts_with("opaque:broca-deployment:")) =>
                    {
                        let id = request["params"]["credential_id"].as_str().unwrap();
                        let record = record.lock().unwrap();
                        match record.deployment_keys.get(id) {
                            _ if record.keys_locked => {
                                serde_json::json!({"result": {"error": {"code": "vault_locked"}}})
                            }
                            Some(payload) => serde_json::json!({"result": {
                                "payload": payload,
                                "expires_at_ms": null,
                                "record_version": 1,
                                "credential_id": id
                            }}),
                            None => not_found,
                        }
                    }
                    "credential.get_scoped"
                        if scoped_not_found
                            || expiry.missing_credential.is_some_and(|missing| {
                                request["params"]["credential_id"] == missing
                            }) =>
                    {
                        not_found
                    }
                    "credential.get_scoped" => {
                        let mut record = record.lock().unwrap();
                        record.scoped_reads += 1;
                        if record.reported && matches!(reports, ReportScript::NeedsReauth) {
                            serde_json::json!({"result": {"error": {
                                "class": "permanent",
                                "code": "needs_reauth"
                            }}})
                        } else if expiry.refuse_read == Some(record.scoped_reads) {
                            serde_json::json!({"result": {"error": {
                                "class": "transient",
                                "code": "refresh_failed"
                            }}})
                        } else {
                            if record.version == 0 {
                                // The admission read. Its token is served with whatever life
                                // the script gives it, standing in for a token read long ago.
                                record.version = 1;
                                record.expires_at_ms = expiry.first_ttl_ms.map(|ttl| now_ms + ttl);
                            } else {
                                // A stale record, or one whose token cannot meet the read's
                                // `min_ttl_ms`, refreshes on this read, as claustrum's engine
                                // does.
                                let min_ttl_ms =
                                    request["params"]["min_ttl_ms"].as_i64().unwrap_or(0);
                                let too_short = record
                                    .expires_at_ms
                                    .is_some_and(|expires| expires < now_ms + min_ttl_ms);
                                if (record.stale || too_short)
                                    && expiry.unchanged_read != Some(record.scoped_reads)
                                {
                                    record.version += 1;
                                    record.stale = false;
                                    record.expires_at_ms =
                                        expiry.first_ttl_ms.map(|_| now_ms + REFRESHED_TTL_MS);
                                }
                            }
                            token(record.version, record.expires_at_ms)
                        }
                    }
                    "credential.report_auth_failure" => {
                        let mut record = record.lock().unwrap();
                        record.reported = true;
                        if matches!(reports, ReportScript::AnotherReaderRefreshed) {
                            record.version = record.version.max(1) + 1;
                        }
                        let reported = request["params"]["record_version"].as_u64();
                        if matches!(reports, ReportScript::MarksStale)
                            && reported == Some(record.version.max(1))
                        {
                            record.stale = true;
                        }
                        // claustrum answers every accepted report this way, applied or not.
                        serde_json::json!({"result": {"accepted": true}})
                    }
                    other => return Err(format!("unexpected route request: {other}")),
                };
                requests
                    .lock()
                    .unwrap()
                    .push((method, request["params"].clone()));
                let body = serde_json::to_vec(&reply).map_err(|error| error.to_string())?;
                respond(&mut stream, &frame, Priority::Interactive, body).await?;
            }
            (_, FrameType::Goodbye) => {}
            (_, other) => return Err(format!("unexpected frame type: {other:?}")),
        }
    }
    Ok(())
}

/// The executor wired exactly as production wires it for the vault auth source, pointed at
/// the stand-in, on a connection presenting the broca module's consumer identity. There is no
/// handle file anywhere: the daemon reads every credential by grant.
async fn executor_with_capturing_vault(
    root: &std::path::Path,
    daemon: &CapturingVaultDaemon,
) -> LiveLoopExecutor {
    executor_with_capturing_vault_within(root, daemon, Duration::from_secs(2)).await
}

/// As [`executor_with_capturing_vault`], with the vault client's readiness budget chosen.
async fn executor_with_capturing_vault_within(
    root: &std::path::Path,
    daemon: &CapturingVaultDaemon,
    ready_timeout: Duration,
) -> LiveLoopExecutor {
    executor_with_vault_addressing(
        root,
        daemon,
        ready_timeout,
        listed_credentials([]),
        supervised_broca_identity(),
    )
    .await
}

/// The consumer identity the daemon gives a module it spawned, here the broca module's.
fn supervised_broca_identity() -> Option<subc_control::ConsumerIdentity> {
    Some(subc_control::ConsumerIdentity {
        module_id: "broca".into(),
        launch_nonce: "stand-in-nonce".into(),
    })
}

/// As [`executor_with_capturing_vault_within`], with cached credential rows and the
/// consumer identity the vault connection presents chosen explicitly. The identity is passed
/// in rather than read from the environment, which is shared by every test in this binary.
async fn executor_with_vault_addressing(
    root: &std::path::Path,
    daemon: &CapturingVaultDaemon,
    ready_timeout: Duration,
    listing: Arc<broca_module_serve::account_routing::ListingCache>,
    consumer_identity: Option<subc_control::ConsumerIdentity>,
) -> LiveLoopExecutor {
    let mut vault_conn = broca_subc::SubcConnection::connect_with_consumer_identity(
        &daemon.connection_file,
        consumer_identity,
    )
    .await
    .unwrap();
    vault_conn.record_route_open_attempts_for_test(Arc::clone(&daemon.route_open_starts));
    let tool_conn = broca_subc::SubcConnection::connect(&daemon.connection_file)
        .await
        .unwrap();
    LiveLoopExecutor::new(
        root,
        Arc::new(SubcToolPlane::new(tool_conn, "unused")),
        None,
    )
    .with_vault(VaultAuth {
        client: broca_subc::VaultClient::new(
            Arc::new(vault_conn),
            broca_module_serve::consumer_routes::CREDENTIALS_MODULE_ID,
            &broca_protocol::BindIdentity::new(root, "broca", "vault"),
            ready_timeout,
        ),
        addressing: broca_module_serve::VaultAddressing::new(Arc::clone(&listing)),
        methods: broca_module_serve::MethodConfig::from_listing(Arc::clone(&listing)),
        gauge: broca_module_serve::serve::VaultGauge::disconnected(),
        cache: VaultLkgCache::default(),
        listing,
    })
}

/// ADMISSION READS EVERY CREDENTIAL KIND BY GRANT, AND NEVER SENDS `credential.get`.
///
/// An OAuth credential and an API key are admitted with no handle file anywhere, and the vault
/// sees exactly one `credential.get_scoped` per admission, by credential id. Each run's frozen
/// `vault_request` is compared with the request as the stand-in captured it off the socket,
/// not with broca's own constants, so a call whose arguments drift from the record fails here.
#[tokio::test]
async fn admission_reads_every_credential_kind_by_grant_and_never_sends_credential_get() {
    let root = fresh_vault_root("scoped-every-kind");
    assert!(
        !root.join("vault-handles.json").exists(),
        "no handle file exists for this admission to read"
    );
    let daemon = CapturingVaultDaemon::start(&root).await;
    let executor = executor_with_capturing_vault(&root, &daemon).await;

    let mut selections = Vec::new();
    for (provider, method, key) in [
        ("anthropic", AuthMethod::Oauth, "oauth:anthropic"),
        ("deepseek", AuthMethod::ApiKey, "apikey:deepseek"),
    ] {
        let auth = executor
            .decide_auth(provider, None, true, Some(method), None)
            .await
            .unwrap_or_else(|error| {
                daemon.assert_healthy();
                panic!("vault-resolved admission of {key}: {error:?}")
            });
        let selection = auth
            .selection
            .expect("a fresh vault run freezes a selection");
        assert_eq!(selection.credential_id, key);
        selections.push(selection);
    }
    daemon.assert_healthy();

    let requests = daemon.requests();
    assert_eq!(
        methods(&requests),
        vec!["credential.get_scoped", "credential.get_scoped"],
        "one scoped read per credential, and no credential.get at all: {requests:?}"
    );
    for ((_, sent), (selection, key)) in requests.iter().zip(
        selections
            .iter()
            .zip(["oauth:anthropic", "apikey:deepseek"]),
    ) {
        assert_eq!(sent["credential_id"], key);
        assert_eq!(sent.get("handle"), None);
        assert_eq!(sent.get("force_refresh"), None);
        let received = broca_core::VaultRequest {
            min_ttl_ms: sent.get("min_ttl_ms").map(|value| value.as_i64().unwrap()),
            force_refresh: None,
            op: Some(broca_core::VaultReadOp::GetScoped),
        };
        assert!(
            received.min_ttl_ms.is_some(),
            "broca demands a validity floor today; a vacuous None-to-None match proves nothing"
        );
        assert_eq!(selection.vault_request, Some(received));
        let frozen = serde_json::to_value(selection).unwrap();
        assert_eq!(frozen["vault_request"]["op"], "get_scoped");
        assert_eq!(frozen["vault_request"]["min_ttl_ms"], sent["min_ttl_ms"]);
    }

    drop(executor);
    drop(daemon);
    let _ = std::fs::remove_dir_all(root);
}

fn fresh_vault_root(label: &str) -> std::path::PathBuf {
    let root = broca_test_support::scratch_root()
        .join(format!("broca-vault-{label}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

/// A credentials module that is restarting refuses `route.open` with `target_unavailable`
/// until it is back. Admission must wait that out and get a fresh token from the vault.
///
/// The cache is asserted EMPTY first, as it is after every broca restart: with a warm cache the
/// run would be admitted on a cached token even if the route open were never retried, and this
/// test would prove nothing.
#[tokio::test]
async fn a_temporarily_refused_vault_route_is_retried_and_served_by_the_vault() {
    let root = fresh_vault_root("route-refused-then-accepted");
    let daemon = CapturingVaultDaemon::start_with(
        &root,
        RouteOpenScript::RefuseThenAccept {
            code: "target_unavailable",
            refusals: 3,
        },
    )
    .await;
    let executor =
        executor_with_capturing_vault_within(&root, &daemon, crate::VAULT_READY_TIMEOUT).await;
    let vault = executor
        .vault
        .as_ref()
        .expect("the vault auth source is wired");
    assert!(
        vault.cache.get("apikey:deepseek").is_none(),
        "the cache must start empty, or a cached token could admit the run"
    );

    let auth = executor
        .decide_auth("deepseek", None, true, Some(AuthMethod::ApiKey), None)
        .await
        .unwrap_or_else(|error| {
            daemon.assert_healthy();
            panic!("a refusal that clears within the budget must not fail admission: {error:?}")
        });
    daemon.assert_healthy();

    assert!(
        matches!(&auth.mode, AuthMode::Secret(token) if token == "stand-in-token"),
        "the token must be the one the vault served"
    );
    assert_eq!(
        daemon.route_open_count(),
        4,
        "three refusals, then the open that succeeded"
    );
    assert_eq!(daemon.scoped_reads().len(), 1, "the vault got the request");

    drop(executor);
    drop(daemon);
    let _ = std::fs::remove_dir_all(root);
}

/// A terminal refusal is not retried: `unknown_module` will not change by waiting, so admission
/// fails at once after exactly one route open.
#[tokio::test]
async fn a_terminal_vault_route_refusal_fails_at_once_without_retry() {
    let root = fresh_vault_root("route-refused-terminal");
    let daemon =
        CapturingVaultDaemon::start_with(&root, RouteOpenScript::RefuseForever("unknown_module"))
            .await;
    let executor =
        executor_with_capturing_vault_within(&root, &daemon, crate::VAULT_READY_TIMEOUT).await;

    let result = broca_test_support::wait_for(
        "terminal vault refusal",
        executor.decide_auth("deepseek", None, true, Some(AuthMethod::ApiKey), None),
        || format!("route opens: {}", daemon.route_open_count()),
    )
    .await;
    daemon.assert_healthy();

    assert!(
        matches!(result, Err(RunError::Config(ref message)) if message.contains("unknown_module")),
        "the terminal wire refusal must reach admission: {:?}",
        result.err()
    );
    assert_eq!(
        daemon.route_open_count(),
        1,
        "a terminal refusal is never retried"
    );
    assert!(daemon.requests().is_empty());

    drop(executor);
    drop(daemon);
    let _ = std::fs::remove_dir_all(root);
}

/// A retryable refusal uses one readiness deadline. Advance that clock after observing a
/// retry, then require the last wire refusal without allowing another post-deadline open.
#[tokio::test]
async fn a_vault_route_refusal_that_never_clears_gives_up_within_the_ready_budget() {
    let root = fresh_vault_root("route-refused-forever");
    let daemon = CapturingVaultDaemon::start_with(
        &root,
        RouteOpenScript::RefuseForever("target_unavailable"),
    )
    .await;
    // Setup and socket authentication use real time. A long injected budget keeps the
    // observed retry barrier independent of runner speed; expiration itself is virtual.
    let budget = Duration::from_secs(3600);
    let executor = executor_with_capturing_vault_within(&root, &daemon, budget).await;
    let auth = tokio::spawn(async move {
        executor
            .decide_auth("deepseek", None, true, Some(AuthMethod::ApiKey), None)
            .await
    });
    broca_test_support::wait_until("a retry of the vault route", || async {
        if daemon.route_open_count() > 1 {
            Ok(())
        } else {
            Err(format!(
                "opens: {}, auth finished: {}",
                daemon.route_open_count(),
                auth.is_finished()
            ))
        }
    })
    .await;
    assert!(
        !auth.is_finished(),
        "a retryable refusal must wait for its deadline"
    );
    tokio::time::pause();
    tokio::time::advance(budget).await;
    let expired = tokio::time::Instant::now();
    // Resume before waiting on TCP: an idle paused runtime can auto-advance socket
    // reply timers ahead of the OS delivering a refusal that is already in flight.
    tokio::time::resume();
    let result = broca_test_support::wait_for("vault readiness deadline", auth, || {
        format!("route opens: {}", daemon.route_open_count())
    })
    .await
    .unwrap();
    assert!(
        matches!(result, Err(RunError::Transient(ref message)) if message.contains("target_unavailable")),
        "the last retryable wire refusal must reach admission as transient: {:?}",
        result.err()
    );
    daemon.assert_healthy();
    assert!(daemon.route_open_count() > 1);
    // The daemon can receive a route-open frame after the clock advance even if the client
    // started the open beforehand.
    let starts = daemon.route_open_starts.lock().unwrap().clone();
    assert!(starts.len() > 1, "the client must have recorded its retry");
    assert!(
        starts.iter().all(|at| *at < expired),
        "no route open may start after the readiness deadline"
    );
    assert!(daemon.requests().is_empty());
    drop(daemon);
    let _ = std::fs::remove_dir_all(root);
}

/// A ROUTE OPEN THE DAEMON REFUSED RECORDS NO REQUEST -- and the cached token is still served.
///
/// The refusal comes from the daemon, so the vault never saw a credential.get. It outlasts
/// the retry budget, so the warm cache has to serve the run.
#[tokio::test]
async fn a_refused_vault_route_served_from_cache_records_no_request() {
    let root = fresh_vault_root("route-refused-cache-served");
    let daemon = CapturingVaultDaemon::start_with(
        &root,
        RouteOpenScript::RefuseForever("target_unavailable"),
    )
    .await;
    let executor =
        executor_with_capturing_vault_within(&root, &daemon, Duration::from_secs(1)).await;
    let vault = executor
        .vault
        .as_ref()
        .expect("the vault auth source is wired");
    vault.cache.insert(
        "apikey:deepseek".to_string(),
        VaultToken {
            hosts: None,
            token: "cached-token".into(),
            expires_at_ms: None,
            record_version: 3,
            project_id: None,
            account_id: None,
            resolved_credential_id: None,
            gateway: None,
        },
    );

    let auth = executor
        .decide_auth("deepseek", None, true, Some(AuthMethod::ApiKey), None)
        .await
        .unwrap_or_else(|error| {
            daemon.assert_healthy();
            panic!("a warm cache must admit the run while the route is refused: {error:?}")
        });
    daemon.assert_healthy();

    assert!(
        matches!(&auth.mode, AuthMode::Secret(token) if token == "cached-token"),
        "the cached token must be served"
    );
    assert!(
        daemon.route_open_count() > 1,
        "the refusal must have been retried before the cache was used"
    );
    assert!(
        daemon.requests().is_empty(),
        "the vault never received a read"
    );
    let selection = auth
        .selection
        .expect("a fresh vault run freezes a selection");
    assert_eq!(
        selection.vault_request, None,
        "the vault never saw the request, so the run must not claim one"
    );

    drop(executor);
    drop(daemon);
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn an_undecodable_vault_reply_refuses_even_with_a_cached_token() {
    let root = fresh_vault_root("undecodable-vault-reply");
    let daemon = CapturingVaultDaemon::start(&root).await;
    let executor = executor_with_capturing_vault(&root, &daemon).await;

    executor
        .decide_auth("deepseek", None, true, Some(AuthMethod::ApiKey), None)
        .await
        .unwrap_or_else(|error| panic!("the initial read must warm the cache: {error:?}"));
    daemon.record.lock().unwrap().credential_replies.insert(
        "apikey:deepseek".into(),
        [serde_json::json!({"result": {"unknown_field": true}})].into(),
    );

    let result = executor
        .decide_auth("deepseek", None, true, Some(AuthMethod::ApiKey), None)
        .await;
    daemon.assert_healthy();
    assert_eq!(daemon.scoped_reads().len(), 2);
    assert!(
        matches!(result, Err(RunError::Config(ref message)) if message.contains("decode credential.get")),
        "an undecodable vault answer must refuse permanently despite the warm cache: {:?}",
        result.err()
    );

    drop(executor);
    drop(daemon);
    let _ = std::fs::remove_dir_all(root);
}

const DOUBLE_VAULT_RELOAD: [&str; 2] = ["module_reloading"; 2];
const VAULT_RELOAD_TRANSIENT_TEXT: &str = "credentials service unreachable (transient — retry): \
    vault transport error: vault route remained unavailable: module_reloading — stand-in refusal";

fn assert_scoped_refusal_pair(daemon: &CapturingVaultDaemon) {
    daemon.assert_healthy();
    assert_eq!(methods(&daemon.requests()), ["credential.get_scoped"; 2]);
    assert_eq!(daemon.route_open_count(), 2);
}

fn vault_reload_test_request(root: &std::path::Path) -> broca_core::RunRequest {
    let mut req = drift_request(root);
    req.model = broca_protocol::request::ModelHandle::new("deepseek", "alias-model");
    req.input = vec![broca_protocol::Message::new(
        broca_protocol::Role::User,
        vec![broca_protocol::ContentBlock::Text {
            text: "hello".into(),
        }],
    )];
    req
}

async fn fresh_store_run_refused_by_vault(
    label: &str,
    codes: [&'static str; 2],
    queued: bool,
) -> RunError {
    use broca_module::executor::{StoreRunError, StoreRunMode};
    let root = fresh_vault_root(label);
    let daemon = CapturingVaultDaemon::start(&root).await;
    daemon.refuse_scoped_reads_from_daemon(codes);
    let provider = resume_http_fixture().await;
    let executor = executor_with_capturing_vault(&root, &daemon)
        .await
        .with_provider_overrides(runtime_overrides(&provider.url));
    let mut session = store_session().await;
    let parts = broca_session_loop::parts::SharedParts::new(Box::new(
        broca_session_loop::parts::MemoryParts::default(),
    ));
    let mut req = vault_reload_test_request(&root);
    if queued {
        req.submission_id = Some(broca_protocol::SubmissionId("fixture-submission".into()));
    }
    let end = serve_store_run(&executor, &mut session, &parts, req, StoreRunMode::Fresh).await;
    assert_scoped_refusal_pair(&daemon);
    assert!(
        session.operations.run.is_none(),
        "refused admission must not write RunStart"
    );
    assert!(provider.requests.lock().unwrap().is_empty());

    drop(executor);
    drop(daemon);
    std::fs::remove_dir_all(root).unwrap();
    match end.result {
        Err(StoreRunError::Admission(error)) => error,
        other => panic!("expected a pre-start admission refusal, got {other:?}"),
    }
}

#[tokio::test]
async fn vault_reload_proof_requires_both_scoped_refusals_on_a_fresh_queued_run() {
    let _catalog = install_deepseek_test_catalog();
    let proved =
        fresh_store_run_refused_by_vault("queued-double-reload", DOUBLE_VAULT_RELOAD, true).await;
    let control = fresh_store_run_refused_by_vault(
        "queued-mixed-refusals",
        ["unknown_channel", "module_reloading"],
        true,
    )
    .await;
    let RunError::VaultReloadRefused(proved_text) = &proved else {
        panic!("expected the double reload proof, got {proved:?}");
    };
    let RunError::Transient(control_text) = &control else {
        panic!("a stale route then reload must stay transient, got {control:?}");
    };
    assert_eq!(proved_text, VAULT_RELOAD_TRANSIENT_TEXT);
    assert_eq!(proved_text, control_text);
    assert_eq!(proved.to_string(), control.to_string());
}

#[tokio::test]
async fn vault_reload_proof_also_marks_fresh_direct_admission() {
    let _catalog = install_deepseek_test_catalog();
    let error =
        fresh_store_run_refused_by_vault("direct-double-reload", DOUBLE_VAULT_RELOAD, false).await;
    assert!(
        matches!(error, RunError::VaultReloadRefused(ref text) if text == VAULT_RELOAD_TRANSIENT_TEXT),
        "{error:?}"
    );
}

#[tokio::test]
async fn vault_reload_proof_does_not_change_resume_refusal() {
    use broca_module::executor::{StoreRunError, StoreRunMode};
    let _catalog = install_deepseek_test_catalog();
    let root = fresh_vault_root("resume-double-reload");
    let daemon =
        CapturingVaultDaemon::start_handling_reports(&root, ReportScript::NeedsReauth).await;
    daemon.record.lock().unwrap().reported = true;
    let provider = resume_http_fixture().await;
    let executor = executor_with_capturing_vault(&root, &daemon)
        .await
        .with_provider_overrides(runtime_overrides(&provider.url));
    let mut session = store_session().await;
    let parts = broca_session_loop::parts::SharedParts::new(Box::new(
        broca_session_loop::parts::MemoryParts::default(),
    ));
    // Let the first admission write a real RunStart but pause without calling the provider.
    let mut req = vault_reload_test_request(&root);
    let paused = serve_store_run(
        &executor,
        &mut session,
        &parts,
        req.clone(),
        StoreRunMode::Fresh,
    )
    .await
    .result
    .unwrap();
    assert_eq!(
        paused.paused,
        Some(broca_protocol::PauseReason::AuthRequired)
    );
    assert_eq!(methods(&daemon.requests()), ["credential.get_scoped"]);
    assert_eq!(daemon.route_open_count(), 1);

    daemon.refuse_scoped_reads_from_daemon(DOUBLE_VAULT_RELOAD);
    req.input.clear();
    let end = serve_store_run(&executor, &mut session, &parts, req, StoreRunMode::Resume).await;
    daemon.assert_healthy();
    assert_eq!(methods(&daemon.requests()), ["credential.get_scoped"; 3]);
    assert_eq!(daemon.route_open_count(), 2);
    assert!(provider.requests.lock().unwrap().is_empty());
    let Err(StoreRunError::Admission(error @ RunError::Transient(_))) = end.result else {
        panic!(
            "a resumed run must keep the original transient refusal, got {:?}",
            end.result
        );
    };
    let original = RunError::Transient(VAULT_RELOAD_TRANSIENT_TEXT.into());
    assert_eq!(error.to_string(), original.to_string());
    assert_eq!(format!("{error:?}"), format!("{original:?}"));

    drop(executor);
    drop(daemon);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn vault_reload_proof_does_not_survive_serving_a_cached_token() {
    if !run_catalog_drift_child("vault_reload_proof_does_not_survive_serving_a_cached_token") {
        return;
    }
    let root = fresh_vault_root("cached-double-reload");
    let daemon = CapturingVaultDaemon::start(&root).await;
    daemon.refuse_scoped_reads_from_daemon(DOUBLE_VAULT_RELOAD);
    let executor = executor_with_capturing_vault(&root, &daemon).await;
    let vault = executor.vault.as_ref().unwrap();
    let token = cached_token(None);
    vault.cache.insert("apikey:deepseek".into(), token.clone());

    let auth = executor
        .decide_auth("deepseek", None, true, Some(AuthMethod::ApiKey), None)
        .await
        .unwrap_or_else(|error| panic!("the cached credential must admit the run: {error}"));
    assert_scoped_refusal_pair(&daemon);
    assert!(matches!(auth.mode, AuthMode::Secret(served) if served == token.token));
    assert_eq!(auth.selection.unwrap().vault_request, None);
    assert_vault_health_serving_cached(&root, Arc::clone(&vault.gauge)).await;

    drop(executor);
    drop(daemon);
    std::fs::remove_dir_all(root).unwrap();
}

/// Observe the executor's vault gauge through the same health probe as a daemon would.
async fn assert_vault_health_serving_cached(
    root: &std::path::Path,
    gauge: Arc<broca_module_serve::serve::VaultGauge>,
) {
    use subc_protocol::session::{HealthStatus, ModuleControlRequest, ModuleControlResponse};
    use subc_protocol::{Flags, Frame, FrameType, ModuleHelloAckBody, Priority, PROTOCOL_VERSION};
    use subc_transport::{read_frame, write_frame};

    let opener = broca_module::DefaultOpener::new(
        Arc::new(broca_core::FileLeaseStore::new(root.join("leases"))),
        Arc::new(NeverRuns),
        Arc::new(broca_module::store_open::StoreSlot::awaiting_key(
            root, None,
        )),
    );
    let registry = Arc::new(broca_module::LineageRegistry::new(Arc::new(opener)));
    let (mut client, server) = tokio::io::duplex(64 * 1024);
    let (read, write) = tokio::io::split(server);
    let serve = broca_module_serve::serve_connection(
        read,
        write,
        "broca",
        registry.clone(),
        registry,
        gauge,
    );
    let probe = async move {
        let flags = Flags::new(false, Priority::Passive, false);
        let hello = read_frame(&mut client).await.unwrap().unwrap();
        assert_eq!(hello.header.ty, FrameType::Hello);
        let ack = Frame::build(
            FrameType::HelloAck,
            flags,
            0,
            0,
            hello.header.corr,
            serde_json::to_vec(&ModuleHelloAckBody {
                resume_token: None,
                negotiated_ver: PROTOCOL_VERSION,
                subc_ops: vec![],
                subc_capabilities: vec![],
                storage: None,
                machine_id: None,
            })
            .unwrap(),
        )
        .unwrap();
        write_frame(&mut client, &ack).await.unwrap();
        let probe = Frame::build(
            FrameType::Request,
            flags,
            0,
            0,
            2,
            serde_json::to_vec(&ModuleControlRequest::HealthCheck {}).unwrap(),
        )
        .unwrap();
        write_frame(&mut client, &probe).await.unwrap();
        let reply = read_frame(&mut client).await.unwrap().unwrap();
        assert_eq!(
            (reply.header.ty, reply.header.channel, reply.header.corr),
            (FrameType::Response, 0, 2)
        );
        serde_json::from_slice::<ModuleControlResponse>(&reply.body).unwrap()
    };
    let (served, health) = broca_test_support::wait_for(
        "the vault health reply",
        async { tokio::join!(serve, probe) },
        || "the health probe uses an in-memory connection".into(),
    )
    .await;
    served.unwrap();
    let ModuleControlResponse::HealthCheck {
        status,
        detail,
        metrics,
        ..
    } = health
    else {
        panic!("expected a health.check response");
    };
    assert_eq!(status, HealthStatus::Degraded);
    assert_eq!(
        detail.as_deref(),
        Some("vault unreachable; serving cached credentials")
    );
    assert_eq!(metrics.unwrap()["vault"], "broken");
}

/// Rows for scoped-read tests: the synthetic key has one metadata match whose id differs,
/// and the other provider keys have exact matches.
fn synthetic_rows() -> Arc<broca_module_serve::account_routing::ListingCache> {
    listed_credentials([("apikey:synthetic", "apikey:synthetic:main")])
}

#[tokio::test]
async fn a_missing_paid_account_pin_does_not_read_the_only_other_account() {
    let root = fresh_vault_root("missing-paid-account-pin");
    let daemon = CapturingVaultDaemon::start(&root).await;
    let executor = executor_with_vault_addressing(
        &root,
        &daemon,
        Duration::from_secs(2),
        synthetic_rows(),
        supervised_broca_identity(),
    )
    .await;

    let result = executor
        .decide_auth(
            "synthetic",
            None,
            true,
            Some(AuthMethod::ApiKey),
            Some("removed"),
        )
        .await;
    daemon.assert_healthy();
    assert!(
        matches!(result, Err(RunError::Config(ref message)) if message.contains("apikey:synthetic:removed")),
        "the missing pin must refuse permanently instead of charging the listed account: {:?}",
        result.err()
    );
    assert!(daemon.scoped_reads().is_empty());

    let listed_pin = executor
        .decide_auth(
            "synthetic",
            None,
            true,
            Some(AuthMethod::ApiKey),
            Some("main"),
        )
        .await
        .unwrap_or_else(|error| panic!("the listed pin must still resolve: {error:?}"));
    assert_eq!(
        listed_pin
            .selection
            .unwrap()
            .resolved_credential_id
            .as_deref(),
        Some("apikey:synthetic:main")
    );
    let reads = daemon.scoped_reads();
    assert_eq!(reads.len(), 1);
    assert_eq!(reads[0]["credential_id"], "apikey:synthetic:main");

    drop(executor);
    drop(daemon);
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn a_remapped_key_cannot_use_the_old_vault_record_during_an_outage() {
    let root = fresh_vault_root("remapped-key-outage");
    let daemon = CapturingVaultDaemon::start_expiring(
        &root,
        ExpiryScript {
            drop_read: Some(2),
            ..ExpiryScript::default()
        },
    )
    .await;
    let listing = synthetic_rows();
    let executor = executor_with_vault_addressing(
        &root,
        &daemon,
        Duration::from_secs(2),
        Arc::clone(&listing),
        supervised_broca_identity(),
    )
    .await;

    let admit = || executor.decide_auth("synthetic", None, true, Some(AuthMethod::ApiKey), None);
    let initial = admit()
        .await
        .unwrap_or_else(|error| panic!("initial read failed: {error:?}"));
    let selection = initial.selection.unwrap();
    assert_eq!(selection.credential_id, "apikey:synthetic");
    assert_eq!(
        selection.resolved_credential_id.as_deref(),
        Some("apikey:synthetic:main")
    );

    let cached = admit()
        .await
        .unwrap_or_else(|error| panic!("the same record should serve from cache: {error:?}"));
    let selection = cached.selection.unwrap();
    assert_eq!(
        selection.resolved_credential_id.as_deref(),
        Some("apikey:synthetic:main")
    );
    assert!(
        selection.vault_request.is_none(),
        "the stand-in dropped the read"
    );

    let replacement = listed_credentials([("apikey:synthetic", "apikey:synthetic:replacement")]);
    listing.store((*replacement.get().unwrap().0).clone());
    let result = admit().await;
    assert!(
        matches!(result, Err(RunError::Transient(_))),
        "an outage reading a different record must refuse rather than serve the old token: {:?}",
        result.err()
    );
    daemon.assert_healthy();

    drop(executor);
    drop(daemon);
    let _ = std::fs::remove_dir_all(root);
}

/// A key is read by grant as its resolved vault row id.
///
/// It sends `credential.get_scoped` with the credential id and the ttl demand, and neither a
/// handle nor `force_refresh`, which the operation does not have. The run records what was
/// sent: `op: get_scoped` and no `force_refresh` at all. The route it went out on presented
/// the broca module's consumer identity, which is what lets the vault's grant apply.
#[tokio::test]
async fn a_key_is_read_by_grant_as_its_resolved_row_and_records_get_scoped() {
    let root = fresh_vault_root("scoped-read");
    let daemon = CapturingVaultDaemon::start(&root).await;
    let executor = executor_with_vault_addressing(
        &root,
        &daemon,
        Duration::from_secs(2),
        synthetic_rows(),
        supervised_broca_identity(),
    )
    .await;

    let mapped = executor
        .decide_auth("synthetic", None, true, Some(AuthMethod::ApiKey), None)
        .await
        .unwrap_or_else(|error| {
            daemon.assert_healthy();
            panic!("a granted scoped read admits the run: {error:?}")
        });
    let unmapped = executor
        .decide_auth("other", None, true, Some(AuthMethod::ApiKey), None)
        .await
        .unwrap_or_else(|error| {
            daemon.assert_healthy();
            panic!("a granted scoped read admits the run: {error:?}")
        });
    daemon.assert_healthy();

    assert!(matches!(&mapped.mode, AuthMode::Secret(token) if token == "stand-in-token"));
    let requests = daemon.requests();
    assert_eq!(
        requests,
        vec![
            (
                "credential.get_scoped".to_string(),
                serde_json::json!({"credential_id": "apikey:synthetic:main", "min_ttl_ms": VAULT_MIN_TTL_MS})
            ),
            (
                "credential.get_scoped".to_string(),
                serde_json::json!({"credential_id": "apikey:other", "min_ttl_ms": VAULT_MIN_TTL_MS})
            ),
        ],
        "the mapped id, then the key itself; never a handle, never force_refresh"
    );
    assert!(daemon
        .route_open_identities
        .lock()
        .unwrap()
        .iter()
        .all(|identity| identity.as_deref() == Some("broca")));

    for (auth, key) in [(mapped, "apikey:synthetic"), (unmapped, "apikey:other")] {
        let selection = auth
            .selection
            .expect("a fresh vault run freezes a selection");
        // The routing key is what the run froze; the alias only changes what the vault is asked.
        assert_eq!(selection.credential_id, key);
        assert_eq!(
            selection.vault_request,
            Some(broca_core::VaultRequest {
                min_ttl_ms: Some(VAULT_MIN_TTL_MS),
                force_refresh: None,
                op: Some(broca_core::VaultReadOp::GetScoped),
            })
        );
        let frozen = serde_json::to_value(&selection).unwrap();
        assert_eq!(frozen["vault_request"]["op"], "get_scoped");
        assert_eq!(frozen["vault_request"]["min_ttl_ms"], VAULT_MIN_TTL_MS);
        assert!(
            frozen["vault_request"].get("force_refresh").is_none(),
            "get_scoped sends no force_refresh, so none is recorded: {frozen}"
        );
    }

    drop(executor);
    drop(daemon);
    let _ = std::fs::remove_dir_all(root);
}

/// A RESUME KEEPS ITS FROZEN SELECTION, AND NOTHING RE-DERIVES IT.
///
/// A selection frozen with its `auth_method` names the vault's own credential id: the resume
/// reads exactly that id, with no parse or row lookup, and takes
/// the method from the frozen field. Here the ids would parse to another method (`apikey:...`)
/// or not at all (`work-claude`), and the listing holds a different id for that key; neither matters.
/// A selection without the field is a broca key and resolves its row with the method from the
/// key. A frozen method this build does not know refuses the
/// resume rather than guess.
#[tokio::test]
async fn a_resume_reads_its_frozen_selection_verbatim_or_as_a_broca_key() {
    let root = fresh_vault_root("frozen-method-resume");
    let daemon = CapturingVaultDaemon::start(&root).await;
    let executor = executor_with_vault_addressing(
        &root,
        &daemon,
        Duration::from_secs(2),
        listed_credentials([
            ("oauth:anthropic:work", "vault-alias-id"),
            ("apikey:openai:x", "aliased-key"),
        ]),
        supervised_broca_identity(),
    )
    .await;
    let resume = |frozen: &'static str, method: Option<&'static str>| {
        let executor = &executor;
        async move {
            executor
                .decide_auth_with_account(
                    "anthropic",
                    Some(frozen),
                    method,
                    None,
                    false,
                    None,
                    None,
                    &AccountChoice::NotApplicable,
                    None,
                    false,
                    false,
                )
                .await
        }
    };
    for (frozen, method, read, expected) in [
        (
            "work-claude",
            Some("oauth"),
            "work-claude",
            AuthMethod::Oauth,
        ),
        (
            "apikey:openai:x",
            Some("oauth"),
            "apikey:openai:x",
            AuthMethod::Oauth,
        ),
        (
            "oauth:anthropic:work",
            Some("oauth"),
            "oauth:anthropic:work",
            AuthMethod::Oauth,
        ),
        (
            "oauth:anthropic:work",
            None,
            "vault-alias-id",
            AuthMethod::Oauth,
        ),
    ] {
        let before = daemon.requests().len();
        let resolved = resume(frozen, method).await.unwrap_or_else(|error| {
            daemon.assert_healthy();
            panic!("{frozen} resumes: {error:?}")
        });
        let requests = daemon.requests();
        assert_eq!(requests.len(), before + 1, "{frozen}: one read");
        assert_eq!(requests[before].1["credential_id"], read, "{frozen}");
        assert_eq!(resolved.method, Some(expected), "{frozen}");
        let selection = resolved.selection.expect("a resume keeps its selection");
        assert_eq!(
            selection.credential_id, frozen,
            "the frozen id is kept verbatim"
        );
        assert_eq!(selection.auth_method.as_deref(), method, "{frozen}");
    }
    let before = daemon.requests().len();
    match resume("work-claude", Some("some-future-method")).await {
        Err(RunError::Config(message)) => {
            assert!(message.contains("some-future-method"), "{message}")
        }
        _ => panic!("an unknown frozen method must refuse the resume"),
    }
    assert_eq!(daemon.requests().len(), before, "nothing is read for it");
    daemon.assert_healthy();
    drop(executor);
    drop(daemon);
    let _ = std::fs::remove_dir_all(root);
}

/// A SCOPED NOT_FOUND IS FINAL: it is never retried any other way. The refusal keeps
/// not_found's class (a configuration failure of admission) and says what it can mean: it
/// names the id asked for and the principal, both causes, and `ck auth events`.
#[tokio::test]
async fn a_scoped_not_found_is_final_and_names_both_causes() {
    let root = fresh_vault_root("scoped-not-found");
    let daemon = CapturingVaultDaemon::start_refusing_scoped_reads(&root).await;
    let executor = executor_with_vault_addressing(
        &root,
        &daemon,
        Duration::from_secs(2),
        synthetic_rows(),
        supervised_broca_identity(),
    )
    .await;

    let refusal = match executor
        .decide_auth("synthetic", None, true, Some(AuthMethod::ApiKey), None)
        .await
    {
        Ok(_) => panic!("a scoped not_found must not admit the run"),
        Err(error) => error,
    };
    daemon.assert_healthy();

    assert_eq!(
        daemon
            .requests()
            .iter()
            .map(|(method, _)| method.as_str())
            .collect::<Vec<_>>(),
        vec!["credential.get_scoped"],
        "exactly one scoped read and no credential.get: a fallback would hide the misconfiguration"
    );
    let RunError::Config(message) = refusal else {
        panic!("a scoped not_found stays a configuration refusal, got {refusal:?}");
    };
    for needle in [
        "ck auth events",
        "apikey:synthetic:main",
        "reserved:broca",
        "no read grant",
        "no credential has id",
    ] {
        assert!(message.contains(needle), "missing {needle:?} in: {message}");
    }

    drop(executor);
    drop(daemon);
    let _ = std::fs::remove_dir_all(root);
}

/// WITHOUT A CONSUMER IDENTITY A SCOPED READ IS REFUSED HERE, and nothing reaches the vault:
/// no route open, no request. Sent anyway, it would arrive as an anonymous caller and come
/// back not_found with nothing to say why.
#[tokio::test]
async fn a_scoped_read_without_a_consumer_identity_is_refused_before_sending() {
    let root = fresh_vault_root("scoped-no-identity");
    let daemon = CapturingVaultDaemon::start(&root).await;
    let executor = executor_with_vault_addressing(
        &root,
        &daemon,
        Duration::from_secs(2),
        synthetic_rows(),
        None,
    )
    .await;

    let refusal = match executor
        .decide_auth("synthetic", None, true, Some(AuthMethod::ApiKey), None)
        .await
    {
        Ok(_) => panic!("no identity, no scoped read"),
        Err(error) => error,
    };
    daemon.assert_healthy();

    assert!(daemon.requests().is_empty(), "the stand-in saw a request");
    assert_eq!(
        daemon.route_open_count(),
        0,
        "the stand-in saw a route open"
    );
    let RunError::Config(message) = refusal else {
        panic!("a missing identity is a configuration refusal, got {refusal:?}");
    };
    assert!(
        message.contains("no supervised consumer identity"),
        "{message}"
    );
    assert!(message.contains("supervised broca module"), "{message}");
    assert!(message.contains("apikey:synthetic:main"), "{message}");

    drop(executor);
    drop(daemon);
    let _ = std::fs::remove_dir_all(root);
}

/// A wire-auth failure is reported by the credential id the read used (the alias target when
/// the key has one), with the served record_version the vault fences on and `reporter_source`
/// `direct`, and nothing else: exactly the shape claustrum's wire contract pins for the id form.
#[tokio::test]
async fn a_wire_auth_failure_is_reported_by_credential_id_on_the_exact_wire_shape() {
    let root = fresh_vault_root("report-address");
    let daemon = CapturingVaultDaemon::start(&root).await;
    let executor = executor_with_vault_addressing(
        &root,
        &daemon,
        Duration::from_secs(2),
        synthetic_rows(),
        supervised_broca_identity(),
    )
    .await;
    let vault = executor
        .vault
        .as_ref()
        .expect("the vault auth source is wired");

    let key = |credential_id: &str| broca_core::AuthSelection {
        billing_vault_facts: None,
        credential_id: credential_id.into(),
        account_ref: None,
        resolved_credential_id: None,
        vault_request: None,
        account_decision: None,
        auth_method: None,
    };
    report_wire_auth_failure(vault, &key("apikey:synthetic"), 401, 5)
        .await
        .expect("the aliased report is accepted");
    report_wire_auth_failure(vault, &key("oauth:anthropic"), 401, 6)
        .await
        .expect("the unaliased report is accepted");
    // A selection frozen with its method names the vault's own id: reported verbatim, never
    // through the alias its spelling happens to match.
    let routed = broca_core::AuthSelection {
        auth_method: Some("oauth".into()),
        ..key("apikey:synthetic")
    };
    report_wire_auth_failure(vault, &routed, 401, 7)
        .await
        .expect("the verbatim report is accepted");
    daemon.assert_healthy();

    assert_eq!(
        daemon.requests(),
        vec![
            (
                "credential.report_auth_failure".to_string(),
                serde_json::json!({
                    "credential_id": "apikey:synthetic:main",
                    "provider_status": 401,
                    "reporter_source": "direct",
                    "record_version": 5
                })
            ),
            (
                "credential.report_auth_failure".to_string(),
                serde_json::json!({
                    "credential_id": "oauth:anthropic",
                    "provider_status": 401,
                    "reporter_source": "direct",
                    "record_version": 6
                })
            ),
            (
                "credential.report_auth_failure".to_string(),
                serde_json::json!({
                    "credential_id": "apikey:synthetic",
                    "provider_status": 401,
                    "reporter_source": "direct",
                    "record_version": 7
                })
            ),
        ]
    );

    drop(executor);
    drop(daemon);
    let _ = std::fs::remove_dir_all(root);
}

/// What one in-step 401 recovery produced.
struct Recovery {
    refreshed: Option<broca_provider::credential_refresh::RefreshedSecret>,
    logs: Vec<String>,
    /// The run's served version afterwards.
    served: u64,
    /// The record_version the refresher already sent a failure report for.
    reported: Option<u64>,
    /// The version this process's cache holds afterwards.
    cached: Option<u64>,
    requests: Vec<(String, serde_json::Value)>,
}

/// Admit a deepseek run against a stand-in that handles failure reports as `reports` says,
/// then ask the run's in-step refresher for a fresh token as the transport does after a 401.
async fn refresh_after_a_401(label: &str, reports: ReportScript) -> Recovery {
    refresh_after_a_rejection(label, reports, 401).await
}

/// [`refresh_after_a_401`] for a rejection the provider answered with `status`.
async fn refresh_after_a_rejection(label: &str, reports: ReportScript, status: u16) -> Recovery {
    let root = fresh_vault_root(label);
    let daemon = CapturingVaultDaemon::start_handling_reports(&root, reports).await;
    let executor = executor_with_capturing_vault(&root, &daemon).await;
    let auth = executor
        .decide_auth("deepseek", None, true, Some(AuthMethod::ApiKey), None)
        .await
        .unwrap_or_else(|error| panic!("vault-resolved admission: {error:?}"));
    let refresh = auth
        .in_run_refresh
        .expect("a token served by the vault can be recovered after a 401");
    assert_eq!(refresh.served_version.load(Ordering::SeqCst), 1);
    // Admission's own request stays on the frozen selection, unchanged by any later refresh.
    assert_eq!(
        auth.selection.unwrap().vault_request.unwrap().op,
        Some(broca_core::VaultReadOp::GetScoped)
    );

    let (refreshed, logs) = capture_credential_logs(async {
        refresh
            .refresher
            .0
            .refresh_rejected_secret(status)
            .await
            .into_token()
    })
    .await;
    daemon.assert_healthy();
    let cached = executor
        .vault
        .as_ref()
        .unwrap()
        .cache
        .get("apikey:deepseek")
        .map(|token| token.record_version);
    let recovery = Recovery {
        refreshed,
        logs,
        served: refresh.served_version.load(Ordering::SeqCst),
        reported: *refresh.reported_version.lock().unwrap(),
        cached,
        requests: daemon.requests(),
    };
    drop(executor);
    drop(daemon);
    let _ = std::fs::remove_dir_all(root);
    recovery
}

fn methods(requests: &[(String, serde_json::Value)]) -> Vec<&str> {
    requests.iter().map(|(method, _)| method.as_str()).collect()
}

/// Admission, the report that is the refresh trigger, and the re-read, in that order.
const REPORT_THEN_REREAD: [&str; 3] = [
    "credential.get_scoped",
    "credential.report_auth_failure",
    "credential.get_scoped",
];

/// An applied report followed by a newer token re-sends once: the refresher returns the
/// newer token with evidence naming `get_scoped` and the new record_version, and moves the
/// run and the cache to it.
#[tokio::test]
async fn an_applied_report_then_a_newer_token_re_sends_once() {
    let recovery = refresh_after_a_401("in-run-applied", ReportScript::MarksStale).await;
    let refreshed = recovery
        .refreshed
        .expect("the re-read served a newer token");
    assert!(
        refreshed.secret == "stand-in-token-v2",
        "the refreshed secret is the newer token: false"
    );
    assert_eq!(
        refreshed.evidence,
        broca_protocol::CredentialRefresh {
            vault_op: "get_scoped".into(),
            min_ttl_ms: Some(VAULT_MIN_TTL_MS),
            force_refresh: false,
            record_version: Some(2),
            reason: Some("rejected".into()),
        }
    );
    assert_eq!(recovery.served, 2, "the run now uses the refreshed version");
    assert_eq!(
        recovery.cached,
        Some(2),
        "the cache holds the refreshed token"
    );
    assert_eq!(
        recovery.reported,
        Some(1),
        "the rejected version counts as reported"
    );
    assert_eq!(recovery.logs.len(), 1);
    assert!(
        recovery.logs[0].contains("outcome=refreshed")
            && recovery.logs[0].contains("old_version=1")
            && recovery.logs[0].contains("new_version=2"),
        "{}",
        recovery.logs[0]
    );
    assert!(!recovery.logs[0].contains("stand-in-token"));
    assert_eq!(methods(&recovery.requests), REPORT_THEN_REREAD);
    let (admission, report, reread) = (
        &recovery.requests[0].1,
        &recovery.requests[1].1,
        &recovery.requests[2].1,
    );
    assert_eq!(
        reread, admission,
        "the re-read is the same credential and demand"
    );
    assert_eq!(
        report,
        &serde_json::json!({
            "credential_id": "apikey:deepseek",
            "provider_status": 401,
            "reporter_source": "direct",
            "record_version": 1
        })
    );
}

/// The in-step report carries the status the provider actually answered, not a fixed 401. The
/// transport sends only 401s here today; 403 stands in for any other rejection status so a
/// hard-coded 401 cannot pass.
#[tokio::test]
async fn the_in_step_report_carries_the_rejections_own_status() {
    let recovery = refresh_after_a_rejection("in-run-status", ReportScript::MarksStale, 403).await;
    assert_eq!(methods(&recovery.requests), REPORT_THEN_REREAD);
    assert_eq!(
        recovery.requests[1].1,
        serde_json::json!({
            "credential_id": "apikey:deepseek",
            "provider_status": 403,
            "reporter_source": "direct",
            "record_version": 1
        })
    );
    assert_eq!(recovery.reported, Some(1));
}

/// A report that is not applied, with the version unchanged on the re-read, means the token
/// broca holds is the current one: the 401 is not staleness. No token comes back, so the
/// transport keeps the 401 and the run pauses with no re-send and no loop.
#[tokio::test]
async fn a_not_applied_report_with_an_unchanged_version_pauses_without_re_sending() {
    let recovery = refresh_after_a_401("in-run-not-applied", ReportScript::NotApplied).await;
    assert!(
        recovery.refreshed.is_none(),
        "an unchanged version must not be re-sent"
    );
    assert_eq!(recovery.served, 1);
    assert_eq!(
        recovery.cached, None,
        "the rejected version is not cached again"
    );
    assert_eq!(recovery.reported, Some(1));
    assert_eq!(methods(&recovery.requests), REPORT_THEN_REREAD);
    assert_eq!(recovery.logs.len(), 1);
    assert!(
        recovery.logs[0].starts_with("message=credential reread "),
        "{}",
        recovery.logs[0]
    );
    assert!(
        recovery.logs[0].contains("outcome=same_version")
            && recovery.logs[0].contains("rejected_version=1")
            && recovery.logs[0].contains("served_version=1")
            && recovery.logs[0].contains("expires_at_ms=none"),
        "{}",
        recovery.logs[0]
    );
    assert!(!recovery.logs[0].contains("stand-in-token"));
}

/// Another reader refreshed the credential first, so the report names a superseded version
/// and is not applied; the re-read still returns the newer token, and the run re-sends once.
#[tokio::test]
async fn a_stale_report_then_a_newer_token_from_another_reader_re_sends_once() {
    let recovery =
        refresh_after_a_401("in-run-other-reader", ReportScript::AnotherReaderRefreshed).await;
    let refreshed = recovery.refreshed.expect("the newer token is used");
    assert_eq!(refreshed.evidence.record_version, Some(2));
    assert_eq!(recovery.served, 2);
    assert_eq!(recovery.cached, Some(2));
    assert_eq!(methods(&recovery.requests), REPORT_THEN_REREAD);
}

/// `needs_reauth` on the re-read: no fresh token, so the transport keeps the 401 and the run
/// pauses without a re-send. The rejected version is out of the cache.
#[tokio::test]
async fn needs_reauth_on_the_re_read_yields_no_token() {
    let recovery = refresh_after_a_401("in-run-reauth", ReportScript::NeedsReauth).await;
    assert!(
        recovery.refreshed.is_none(),
        "needs_reauth must not produce a token"
    );
    assert_eq!(recovery.served, 1);
    assert_eq!(
        recovery.cached, None,
        "neither the rejected token nor anything else is cached"
    );
    assert_eq!(methods(&recovery.requests), REPORT_THEN_REREAD);
    assert_eq!(recovery.logs.len(), 1);
    assert!(
        recovery.logs[0].contains("outcome=reread_failed")
            && recovery.logs[0].contains("error_class=CredentialUnusable")
            && recovery.logs[0].contains("vault_replied=true"),
        "{}",
        recovery.logs[0]
    );
    assert!(!recovery.logs[0].contains("stand-in-token"));
}

/// What the pre-send check produced, and what a 401 recovery after it produced.
struct PreSend {
    refreshed: Option<broca_provider::credential_refresh::RefreshedSecret>,
    logs: Vec<String>,
    /// The run's served version and its expiry right after the pre-send check.
    served: u64,
    served_expires_at_ms: Option<i64>,
    reported: Option<u64>,
    cached: Option<u64>,
    /// Every vault request up to and including the pre-send check.
    requests: Vec<(String, serde_json::Value)>,
    /// The 401 recovery run after the check, when asked for.
    after_401: Option<broca_provider::credential_refresh::RefreshedSecret>,
}

/// Admit a deepseek run against a stand-in serving tokens that expire as `expiry` says, then
/// run the check the transport makes before each attempt. With `then_401`, also ask for a
/// fresh token as the transport does after a 401.
async fn pre_send_check(label: &str, expiry: ExpiryScript, then_401: bool) -> PreSend {
    let root = fresh_vault_root(label);
    let daemon = CapturingVaultDaemon::start_expiring(&root, expiry).await;
    let executor = executor_with_capturing_vault(&root, &daemon).await;
    let auth = executor
        .decide_auth("deepseek", None, true, Some(AuthMethod::ApiKey), None)
        .await
        .unwrap_or_else(|error| panic!("vault-resolved admission: {error:?}"));
    let refresh = auth
        .in_run_refresh
        .expect("a token served by the vault has an in-run refresher");
    assert_eq!(refresh.served_version.load(Ordering::SeqCst), 1);

    let (refreshed, logs) = capture_credential_logs(async {
        let first = refresh.refresher.0.refresh_expiring_secret().await;
        if refresh.served_expires_at_ms.lock().unwrap().is_none() {
            let second = refresh.refresher.0.refresh_expiring_secret().await;
            assert!(matches!(second, ExpiringRefresh::Unavailable));
        }
        match first {
            ExpiringRefresh::Token(token) => Some(token),
            ExpiringRefresh::Unavailable => None,
            ExpiringRefresh::NeedsReauth { .. } => panic!("this script never loses its sign-in"),
        }
    })
    .await;
    daemon.assert_healthy();
    let served = refresh.served_version.load(Ordering::SeqCst);
    let served_expires_at_ms = *refresh.served_expires_at_ms.lock().unwrap();
    let reported = *refresh.reported_version.lock().unwrap();
    let cached = executor
        .vault
        .as_ref()
        .unwrap()
        .cache
        .get("apikey:deepseek")
        .map(|token| token.record_version);
    let requests = daemon.requests();
    let after_401 = if then_401 {
        refresh
            .refresher
            .0
            .refresh_rejected_secret(401)
            .await
            .into_token()
    } else {
        None
    };
    daemon.assert_healthy();
    drop(executor);
    drop(daemon);
    let _ = std::fs::remove_dir_all(root);
    PreSend {
        refreshed,
        logs,
        served,
        served_expires_at_ms,
        reported,
        cached,
        requests,
        after_401,
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

/// A held token with two minutes left is replaced before the send by a plain re-read of the
/// same credential with the same `min_ttl_ms`. No failure report reaches the vault, because
/// nothing rejected the token. The `CredentialRefresh` the attempt record will carry has
/// `reason: "expiring"`, and the run, its tracked expiry, and the cache all move to the new
/// token.
#[tokio::test]
async fn an_expiring_token_is_re_read_before_the_send_without_a_failure_report() {
    let check = pre_send_check(
        "pre-send-expiring",
        ExpiryScript {
            first_ttl_ms: Some(2 * 60 * 1000),
            refuse_read: None,
            ..ExpiryScript::default()
        },
        false,
    )
    .await;
    let refreshed = check.refreshed.expect("the expiring token is replaced");
    assert!(
        refreshed.secret == "stand-in-token-v2",
        "the pre-send secret is the newer token: false"
    );
    assert_eq!(
        refreshed.evidence,
        broca_protocol::CredentialRefresh {
            vault_op: "get_scoped".into(),
            min_ttl_ms: Some(VAULT_MIN_TTL_MS),
            force_refresh: false,
            record_version: Some(2),
            reason: Some("expiring".into()),
        }
    );
    assert_eq!(
        methods(&check.requests),
        ["credential.get_scoped", "credential.get_scoped"],
        "admission and one re-read, and no failure report"
    );
    assert_eq!(
        check.requests[1].1, check.requests[0].1,
        "the same credential and demand"
    );
    assert_eq!(check.served, 2, "the run now uses the refreshed version");
    assert!(
        check
            .served_expires_at_ms
            .is_some_and(|expires| expires > now_ms() + 50 * 60 * 1000),
        "the tracked expiry is the refreshed token's: {:?}",
        check.served_expires_at_ms
    );
    assert_eq!(check.cached, Some(2), "the cache holds the refreshed token");
    assert_eq!(check.reported, None, "no version counts as reported");
}

/// A held token with thirty minutes left has room for any request: the check asks the vault
/// nothing.
#[tokio::test]
async fn a_token_with_thirty_minutes_left_is_not_re_read() {
    let check = pre_send_check(
        "pre-send-fresh",
        ExpiryScript {
            first_ttl_ms: Some(30 * 60 * 1000),
            refuse_read: None,
            ..ExpiryScript::default()
        },
        false,
    )
    .await;
    assert!(check.refreshed.is_none());
    assert_eq!(
        methods(&check.requests),
        ["credential.get_scoped"],
        "admission only"
    );
    assert_eq!(check.served, 1);
}

/// An API key has no expiry, so the check never asks the vault anything.
#[tokio::test]
async fn an_api_key_without_an_expiry_is_never_re_read() {
    let check = pre_send_check("pre-send-api-key", ExpiryScript::default(), false).await;
    assert!(check.refreshed.is_none());
    assert_eq!(
        methods(&check.requests),
        ["credential.get_scoped"],
        "admission only"
    );
    assert_eq!(check.served, 1);
    assert_eq!(check.served_expires_at_ms, None);
    assert_eq!(check.logs.len(), 1);
    assert!(check.logs[0].contains("has no expiry"));
    assert!(!check.logs[0].contains("stand-in-token"));
}

/// The vault refuses the pre-send re-read: no token comes back, so the attempt goes out with
/// the held one and the run keeps its version. When the provider then answers 401, the
/// rejection path still reports and re-reads, and recovers with a newer token.
#[tokio::test]
async fn a_failed_pre_send_re_read_keeps_the_held_token_and_a_401_still_recovers() {
    let check = pre_send_check(
        "pre-send-refused",
        ExpiryScript {
            first_ttl_ms: Some(2 * 60 * 1000),
            refuse_read: Some(2),
            ..ExpiryScript::default()
        },
        true,
    )
    .await;
    assert!(
        check.refreshed.is_none(),
        "a refused re-read yields no token"
    );
    assert_eq!(check.served, 1, "the run keeps the held version");
    let recovered = check.after_401.expect("the 401 path still recovers");
    assert_eq!(recovered.evidence.record_version, Some(2));
    assert_eq!(recovered.evidence.reason.as_deref(), Some("rejected"));
}

/// ONE REPORT PER REJECTION, for the version the run's last attempt sent. The in-step report is
/// the refresh trigger, so the run-end report never repeats it. A rejection of the refreshed
/// token that the step could not recover from is reported once, with its own status and
/// version. A run with no in-step refresher reports the version it sent.
#[test]
fn the_run_end_report_names_only_a_rejection_nothing_has_reported() {
    struct NeverRefreshes;
    impl broca_provider::credential_refresh::SecretRefresher for NeverRefreshes {
        fn refresh_rejected_secret(
            &self,
            _status: u16,
        ) -> broca_provider::credential_refresh::RefreshFuture<
            '_,
            broca_provider::credential_refresh::RefreshedSecret,
        > {
            Box::pin(async { broca_provider::credential_refresh::RejectedRefresh::Unavailable })
        }
    }
    let in_run = |served: u64, reported: Option<u64>, unreported: Option<UnreportedRejection>| {
        InRunRefresh {
            refresher: broca_provider::credential_refresh::SharedSecretRefresher(Arc::new(
                NeverRefreshes,
            )),
            served_version: Arc::new(AtomicU64::new(served)),
            served_expires_at_ms: Arc::new(std::sync::Mutex::new(None)),
            reported_version: Arc::new(std::sync::Mutex::new(reported)),
            unreported_rejection: Arc::new(std::sync::Mutex::new(unreported)),
        }
    };
    let rejection = |status, record_version| UnreportedRejection {
        status,
        record_version,
    };
    // In-step refresh already reported v1, the version the run last sent.
    assert_eq!(
        run_end_report_target(Some(&in_run(2, Some(1), None)), 1, 401),
        None
    );
    // The refreshed v2 was sent and rejected too: report v2 alone, with its own status.
    assert_eq!(
        run_end_report_target(Some(&in_run(2, Some(1), Some(rejection(403, 2)))), 2, 401),
        Some(rejection(403, 2))
    );
    // The refresher reported v1, but the run last sent v2 and nothing reported that: report
    // v2 with the run's terminal status.
    assert_eq!(
        run_end_report_target(Some(&in_run(2, Some(1), None)), 2, 401),
        Some(rejection(401, 2))
    );
    // A refresher that never ran: report the version the run sent.
    assert_eq!(
        run_end_report_target(Some(&in_run(3, None, None)), 3, 401),
        Some(rejection(401, 3))
    );
    // A run with no in-step refresher reports the version it sent (7).
    assert_eq!(run_end_report_target(None, 7, 401), Some(rejection(401, 7)));
}

struct ChatgptRouting {
    requests: std::sync::Mutex<Vec<serde_json::Value>>,
}

#[async_trait::async_trait]
impl broca_module_serve::account_routing::RoutingTransport for ChatgptRouting {
    async fn request(&self, body: Vec<u8>) -> broca_module_serve::account_routing::RoutingReply {
        self.requests
            .lock()
            .unwrap()
            .push(serde_json::from_slice(&body).unwrap());
        Ok(Ok(serde_json::to_vec(&serde_json::json!({"result": {
            "account": {"provider": "openai", "method": "chatgpt", "account_id": "chatgpt-b", "credential_id": "chatgpt:openai:second"},
            "reason": {"decision_id": "chatgpt-decision"}
        }})).unwrap()))
    }
}

async fn routed_chatgpt_choice() -> AccountChoice {
    use broca_module_serve::account_routing::{
        choose_account, ChoiceInputs, RoutingClient, ADMISSION_BUDGET,
    };
    let routing = Arc::new(ChatgptRouting {
        requests: Default::default(),
    });
    let client = RoutingClient::new(
        routing.clone(),
        broca_module_serve::account_routing::AccountSelectionConfig::default(),
    );
    let candidates = [
        ("chatgpt:openai", "chatgpt-a"),
        ("chatgpt:openai:second", "chatgpt-b"),
    ]
    .into_iter()
    .map(|(id, account)| broca_subc::vault::ScopedCredential {
        id: id.into(),
        categories: vec!["openai".into()],
        credential_type: "chatgpt".into(),
        serves: vec!["openai".into()],
        refresh_adapter: Some("openai".into()),
        state: "active".into(),
        record_version: 1,
        operations: vec!["read".into()],
        account_id: Some(account.into()),
        email: None,
        org_name: None,
        provider_ids: vec!["openai".into()],
        auth_method: Some("chatgpt".into()),
        charge_basis: None,
        charge_basis_source: None,
        charge_basis_until_ms: None,
        incarnation: None,
    })
    .collect();
    let listing = Arc::new(broca_subc::vault::ScopedList {
        credentials: candidates,
        grants: 1,
        grant_tuples: Vec::new(),
        view: "chatgpt-view".into(),
    });
    let credential = broca_module_serve::CredentialId::parse("chatgpt:openai").unwrap();
    let choice = choose_account(
        &client,
        ChoiceInputs {
            catalog_serves: &|_: &str| true,
            decision_id: None,
            account_route: None,
            service_tier: None,
            pool: None,
            credential_id: None,
            hold_cap: Default::default(),
            conversation_key: None,
            inherited_conversation_key: None,
            static_credential: &credential,
            caller_named_account: false,
            model: "gpt-6.1",
            session: &broca_protocol::BindIdentity::new("/tmp", "broca", "chatgpt"),
            send_id: None,
            run_id: "chatgpt-run",
            initial_input_bytes: 42,
            head_turn: false,
            warm_credential: None,
        },
        async { Some(listing) },
        tokio::time::Instant::now() + ADMISSION_BUDGET,
    )
    .await
    .unwrap();
    let requests = routing.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0]["params"]["provider"], "openai");
    assert_eq!(
        requests[0]["params"]["candidates"]["accounts"],
        serde_json::json!([
            {"account_id": "chatgpt-a", "credential_id": "chatgpt:openai"},
            {"account_id": "chatgpt-b", "credential_id": "chatgpt:openai:second"}
        ])
    );
    choice
}

#[tokio::test]
async fn routed_chatgpt_reads_the_second_credential_and_freezes_the_decision() {
    let root = fresh_vault_root("chatgpt-routed");
    let daemon = CapturingVaultDaemon::start_expiring(
        &root,
        ExpiryScript {
            account_id: Some("chatgpt-b"),
            ..ExpiryScript::default()
        },
    )
    .await;
    let executor = executor_with_capturing_vault(&root, &daemon).await;
    let choice = routed_chatgpt_choice().await;
    let resolved = executor
        .decide_auth_with_account(
            "openai",
            None,
            None,
            None,
            true,
            Some(AuthMethod::Chatgpt),
            None,
            &choice,
            None,
            false,
            false,
        )
        .await
        .unwrap();
    let selection = resolved.selection.unwrap();
    assert_eq!(selection.credential_id, "chatgpt:openai:second");
    assert_eq!(selection.account_ref.as_deref(), Some("chatgpt-b"));
    // Routing chose it by the vault's own id, so the selection freezes the metadata's method.
    assert_eq!(selection.auth_method.as_deref(), Some("chatgpt"));
    let frozen = serde_json::to_value(selection).unwrap();
    assert_eq!(frozen["account_decision"]["path"], "routed");
    assert_eq!(
        frozen["account_decision"]["decision_id"],
        "chatgpt-decision"
    );
    let requests = daemon.requests();
    assert_eq!(methods(&requests), ["credential.get_scoped"]);
    assert_eq!(requests[0].1["credential_id"], "chatgpt:openai:second");
    assert_eq!(resolved.method, Some(AuthMethod::Chatgpt));
    daemon.assert_healthy();
}

#[tokio::test]
async fn routed_chatgpt_refuses_a_different_vault_account_identity() {
    let root = fresh_vault_root("chatgpt-mismatch");
    let daemon = CapturingVaultDaemon::start_expiring(
        &root,
        ExpiryScript {
            account_id: Some("chatgpt-wrong"),
            ..ExpiryScript::default()
        },
    )
    .await;
    let executor = executor_with_capturing_vault(&root, &daemon).await;
    let choice = routed_chatgpt_choice().await;
    match executor
        .decide_auth_with_account(
            "openai",
            None,
            None,
            None,
            true,
            Some(AuthMethod::Chatgpt),
            None,
            &choice,
            None,
            false,
            false,
        )
        .await
    {
        Err(RunError::Config(message)) => assert!(
            message.starts_with("account_identity_mismatch:"),
            "{message}"
        ),
        _ => panic!("a token for another account must refuse admission"),
    }
    assert_eq!(
        daemon.requests()[0].1["credential_id"],
        "chatgpt:openai:second"
    );
    daemon.assert_healthy();
}

#[tokio::test]
async fn account_mismatch_does_not_populate_lkg() {
    let root = fresh_vault_root("chatgpt-mismatch-cache");
    let daemon = CapturingVaultDaemon::start_expiring(
        &root,
        ExpiryScript {
            account_id: Some("chatgpt-wrong"),
            ..ExpiryScript::default()
        },
    )
    .await;
    let mut executor = executor_with_capturing_vault(&root, &daemon).await;
    let choice = routed_chatgpt_choice().await;
    let credential_id = "chatgpt:openai:second";
    match executor
        .decide_auth_with_account(
            "openai",
            None,
            None,
            None,
            true,
            Some(AuthMethod::Chatgpt),
            None,
            &choice,
            None,
            false,
            false,
        )
        .await
    {
        Err(RunError::Config(message)) => assert!(
            message.starts_with("account_identity_mismatch:"),
            "{message}"
        ),
        _ => panic!("a token for another account must refuse admission"),
    }
    assert!(
        executor
            .vault
            .as_ref()
            .unwrap()
            .cache
            .get(credential_id)
            .is_none(),
        "the refused account must not enter the shared fallback cache"
    );
    daemon.assert_healthy();

    // Keep the same cache, but point its client at a restarting vault that cannot open
    // a route. Both routed and static admissions must refuse rather than resurrect it.
    let outage_root = fresh_vault_root("chatgpt-mismatch-outage");
    let outage_daemon = CapturingVaultDaemon::start_with(
        &outage_root,
        RouteOpenScript::RefuseForever("target_unavailable"),
    )
    .await;
    let mut outage_executor = executor_with_capturing_vault_within(
        &outage_root,
        &outage_daemon,
        Duration::from_millis(100),
    )
    .await;
    let outage_vault = Arc::try_unwrap(outage_executor.vault.take().unwrap())
        .unwrap_or_else(|_| panic!("outage fixture must own its vault"));
    Arc::get_mut(executor.vault.as_mut().unwrap())
        .unwrap()
        .client = outage_vault.client;

    assert!(
        matches!(executor.decide_auth_with_account("openai", None, None, None, true,
        Some(AuthMethod::Chatgpt), None, &choice, None, false, false).await,
        Err(RunError::Transient(message)) if message.contains("target_unavailable")),
        "a routed admission must not serve the mismatched token during an outage"
    );
    assert!(
        matches!(executor.decide_auth("openai", None, true,
        Some(AuthMethod::Chatgpt), Some("second")).await,
        Err(RunError::Transient(message)) if message.contains("target_unavailable")),
        "a static admission sharing the credential key must not serve the mismatched token"
    );
    assert!(outage_daemon.requests().is_empty());
    assert!(outage_daemon.route_open_count() >= 2);
    outage_daemon.assert_healthy();
    drop(executor);
    drop(outage_executor);
    drop(daemon);
    drop(outage_daemon);
    let _ = std::fs::remove_dir_all(root);
    let _ = std::fs::remove_dir_all(outage_root);
}

/// Collect formatted credentials events while exercising a real refresher.
async fn capture_credential_logs<F: std::future::Future>(future: F) -> (F::Output, Vec<String>) {
    let (output, events) = broca_test_support::capture_logs(future).await;
    let logs = events
        .into_iter()
        .filter(|event| event.target == "credentials")
        .map(|event| {
            let mut line = format!("message={} ", event.message());
            for (key, value) in &event.fields {
                if key != "message" {
                    line.push_str(&format!("{key}={value} "));
                }
            }
            line
        })
        .collect();
    (output, logs)
}

#[tokio::test]
async fn rejected_reread_with_no_reply_is_logged_once_without_secret() {
    let root = fresh_vault_root("in-run-no-reply-log");
    let daemon = CapturingVaultDaemon::start_scripted(
        &root,
        RouteOpenScript::Accept,
        false,
        ReportScript::NotApplied,
        ExpiryScript {
            drop_read: Some(2),
            ..ExpiryScript::default()
        },
    )
    .await;
    let executor = executor_with_capturing_vault(&root, &daemon).await;
    let auth = executor
        .decide_auth("deepseek", None, true, Some(AuthMethod::ApiKey), None)
        .await
        .unwrap();
    let refresh = auth.in_run_refresh.unwrap();
    let (_, logs) =
        capture_credential_logs(async { refresh.refresher.0.refresh_rejected_secret(401).await })
            .await;
    assert_eq!(logs.len(), 1);
    assert!(
        logs[0].contains("outcome=reread_failed")
            && logs[0].contains("rejected_version=1")
            && logs[0].contains("vault_replied=false")
            && logs[0].contains("error_class=Connectivity"),
        "{}",
        logs[0]
    );
    assert!(!logs[0].contains("stand-in-token"));
    drop(executor);
    drop(daemon);
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn pre_send_same_version_is_logged_once_without_secret() {
    let check = pre_send_check(
        "pre-send-same-version-log",
        ExpiryScript {
            first_ttl_ms: Some(2 * 60 * 1000),
            unchanged_read: Some(2),
            ..ExpiryScript::default()
        },
        false,
    )
    .await;
    assert_eq!(check.logs.len(), 1);
    assert!(
        check.logs[0].contains("outcome=same_version")
            && check.logs[0].contains("served_version=1"),
        "{}",
        check.logs[0]
    );
    assert!(!check.logs[0].contains("stand-in-token"));
}

fn chatgpt_test_token(version: u64, other_account: bool) -> String {
    let claims = if version > 1 && other_account {
        "eyJjaGF0Z3B0X2FjY291bnRfaWQiOiJhY2N0LW90aGVyIn0"
    } else {
        "eyJjaGF0Z3B0X2FjY291bnRfaWQiOiJhY2N0LWNoYXRncHQifQ"
    };
    format!("e30.{claims}.test-signature-{version}")
}

struct ChatgptRefreshRun {
    summary: broca_session_loop::run::Finished,
    requests: Vec<(String, serde_json::Value)>,
    sent: Vec<(String, Vec<u8>)>,
    attempts: Vec<Option<broca_protocol::CredentialRefresh>>,
    pause_code: Option<String>,
}

/// Drive one run through the production executor on a session in the session store: real vault
/// admission, catalog auth shaping, transport, the run loop's pause mapping and the run-end
/// report. Only the vault daemon and the ChatGPT HTTP backend are scripted locally.
async fn chatgpt_refresh_run(
    label: &str,
    reports: ReportScript,
    expiry: ExpiryScript,
    reject_first: bool,
) -> ChatgptRefreshRun {
    chatgpt_refresh_run_rejecting(label, reports, expiry, usize::from(reject_first)).await
}

/// [`chatgpt_refresh_run`] whose upstream answers the first `rejections` requests with a 401.
async fn chatgpt_refresh_run_rejecting(
    label: &str,
    reports: ReportScript,
    mut expiry: ExpiryScript,
    rejections: usize,
) -> ChatgptRefreshRun {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let root = fresh_vault_root(label);
    expiry.chatgpt_jwt = true;
    expiry.account_id = Some("acct-chatgpt");
    let daemon = CapturingVaultDaemon::start_scripted(
        &root,
        RouteOpenScript::Accept,
        false,
        reports,
        expiry,
    )
    .await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let sent = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = sent.clone();
    let server = tokio::spawn(async move {
        // Continue accepting so an erroneous extra resend fails a count assertion, not a timeout.
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            let mut buf = [0; 4096];
            let (headers, body_start, body_len) = loop {
                let n = socket.read(&mut buf).await.unwrap();
                assert!(n > 0, "complete HTTP request headers");
                bytes.extend_from_slice(&buf[..n]);
                if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                    let headers = String::from_utf8(bytes[..end].to_vec()).unwrap();
                    let len = headers
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().unwrap())
                        })
                        .unwrap_or(0);
                    break (headers, end + 4, len);
                }
            };
            // The transport tries a WebSocket first; refusing the upgrade makes it send over
            // HTTPS, so this fixture counts and answers model requests only.
            if headers.starts_with("GET ") {
                socket
                    .write_all(b"HTTP/1.1 426 Upgrade Required\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .await
                    .unwrap();
                continue;
            }
            while bytes.len() < body_start + body_len {
                let n = socket.read(&mut buf).await.unwrap();
                assert!(n > 0, "complete HTTP request body");
                bytes.extend_from_slice(&buf[..n]);
            }
            let rejected = {
                let mut sent = captured.lock().unwrap();
                let rejected = sent.len() < rejections;
                sent.push((headers, bytes[body_start..body_start + body_len].to_vec()));
                rejected
            };
            let (status, content_type, body) = if rejected {
                (
                    "401 Unauthorized",
                    "application/json",
                    "{\"error\":{\"code\":\"token_expired\",\"message\":\"token expired\"}}",
                )
            } else {
                ("200 OK", "text/event-stream",
                 "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_test\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":0}}}\n\n")
            };
            let response = format!("HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
            socket.write_all(response.as_bytes()).await.unwrap();
        }
    });
    let _catalog = install_test_catalog();
    let mut executor = executor_with_capturing_vault(&root, &daemon).await;
    executor.provider_overrides = broca_module_serve::provider_overrides::ProviderOverrides::parse(
        &serde_json::json!({"providers": {"openai": {"base_url": url}}}).to_string(),
    )
    .unwrap();
    let mut req = drift_request(&root);
    req.run_id = broca_protocol::RunId(label.into());
    req.model = broca_protocol::request::ModelHandle::new("openai", "gpt-5");
    req.generation.max_output_tokens = Some(128);
    req.input = vec![broca_protocol::Message::new(
        broca_protocol::Role::User,
        vec![broca_protocol::ContentBlock::Text { text: "hi".into() }],
    )];
    req.stop_when = vec![broca_protocol::request::StopCondition::StepCount { n: 1 }];
    let mut session = store_session().await;
    let parts = broca_session_loop::parts::SharedParts::new(Box::new(
        broca_session_loop::parts::MemoryParts::default(),
    ));
    let end = serve_store_run_with_control(
        &executor,
        &mut session,
        &parts,
        req,
        broca_module::executor::StoreRunMode::Fresh,
        Default::default(),
        Some(broca_protocol::AuthRequest {
            method: "chatgpt".into(),
            account: None,
            pool: None,
            credential_id: None,
        }),
    )
    .await;
    let summary = end
        .result
        .unwrap_or_else(|error| panic!("the ChatGPT run ends: {error:?}"));
    server.abort();
    let records: Vec<_> = session
        .records_from(0)
        .await
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        .collect();
    let attempts = records
        .iter()
        .filter_map(|record| match record {
            broca_session_store::record::Record::Attempt(attempt) => Some(
                attempt
                    .telemetry
                    .as_ref()
                    .and_then(|telemetry| telemetry.parse()["credential_refresh"].clone().into())
                    .and_then(|refresh: serde_json::Value| serde_json::from_value(refresh).ok()),
            ),
            _ => None,
        })
        .collect();
    let pause_code = records.iter().find_map(|record| match record {
        broca_session_store::record::Record::Pause(pause) => pause
            .error
            .as_ref()
            .and_then(|error| error.parse()["provider_code"].as_str().map(str::to_owned)),
        _ => None,
    });
    daemon.assert_healthy();
    let result = ChatgptRefreshRun {
        summary,
        requests: daemon.requests(),
        sent: sent.lock().unwrap().clone(),
        attempts,
        pause_code,
    };
    drop(executor);
    drop(daemon);
    let _ = std::fs::remove_dir_all(root);
    result
}

/// Compare only booleans so even a failing assertion never formats an access token.
fn chatgpt_header_is(headers: &str, name: &str, expected: &str) -> bool {
    headers.lines().any(|line| {
        line.split_once(':')
            .is_some_and(|(key, value)| key.eq_ignore_ascii_case(name) && value.trim() == expected)
    })
}

fn assert_chatgpt_refreshed_headers(headers: &str) {
    assert!(chatgpt_header_is(
        headers,
        "authorization",
        &format!("Bearer {}", chatgpt_test_token(2, false))
    ));
    assert!(chatgpt_header_is(
        headers,
        "chatgpt-account-id",
        "acct-chatgpt"
    ));
    // The session's prompt-cache key, which broca derives from the session.
    assert!(headers
        .lines()
        .any(|line| line.split_once(':').is_some_and(|(key, value)| key
            .eq_ignore_ascii_case("session-id")
            && !value.trim().is_empty())));
    assert!(chatgpt_header_is(headers, "originator", "codex_cli_rs"));
    assert!(headers.lines().any(|line| line
        .to_ascii_lowercase()
        .starts_with("user-agent: codex_cli_rs/")));
}

#[tokio::test]
async fn chatgpt_expiring_token_refreshes_before_send() {
    let run = chatgpt_refresh_run(
        "chatgpt-expiring",
        ReportScript::MarksStale,
        ExpiryScript {
            first_ttl_ms: Some(120_000),
            ..Default::default()
        },
        false,
    )
    .await;
    assert_eq!(run.summary.paused, None);
    assert_eq!(run.sent.len(), 1);
    assert_chatgpt_refreshed_headers(&run.sent[0].0);
    assert_eq!(
        methods(&run.requests),
        ["credential.get_scoped", "credential.get_scoped"]
    );
    assert_eq!(run.attempts.len(), 1);
    assert_eq!(
        run.attempts[0].as_ref().unwrap().reason.as_deref(),
        Some("expiring")
    );
}

#[tokio::test]
async fn chatgpt_rejected_token_refreshes_and_resends_once() {
    let run = chatgpt_refresh_run(
        "chatgpt-rejected",
        ReportScript::AnotherReaderRefreshed,
        ExpiryScript::default(),
        true,
    )
    .await;
    assert_eq!(run.summary.paused, None);
    assert_eq!(run.sent.len(), 2);
    assert!(chatgpt_header_is(
        &run.sent[0].0,
        "authorization",
        &format!("Bearer {}", chatgpt_test_token(1, false))
    ));
    assert_chatgpt_refreshed_headers(&run.sent[1].0);
    assert!(
        run.sent[0].1 == run.sent[1].1,
        "refresh preserves rendered request bytes"
    );
    assert_eq!(
        methods(&run.requests),
        [
            "credential.get_scoped",
            "credential.report_auth_failure",
            "credential.get_scoped"
        ]
    );
    assert_eq!(run.requests[1].1["record_version"], 1);
    assert_eq!(run.attempts.len(), 2);
    assert!(run.attempts[0].is_none());
    assert_eq!(
        run.attempts[1].as_ref().unwrap().reason.as_deref(),
        Some("rejected")
    );
    assert_eq!(run.attempts[1].as_ref().unwrap().record_version, Some(2));
}

#[tokio::test]
async fn chatgpt_rejected_same_version_pauses_auth_required() {
    let run = chatgpt_refresh_run(
        "chatgpt-same-version",
        ReportScript::NotApplied,
        ExpiryScript::default(),
        true,
    )
    .await;
    assert_eq!(run.sent.len(), 1);
    assert_eq!(run.summary.paused, Some(PauseReason::AuthRequired));
    assert_eq!(run.attempts.len(), 1);
}

/// Every vault failure report the run sent, as (provider_status, record_version), in order.
fn failure_reports(requests: &[(String, serde_json::Value)]) -> Vec<(u64, u64)> {
    requests
        .iter()
        .filter(|(method, _)| method == "credential.report_auth_failure")
        .map(|(_, params)| {
            (
                params["provider_status"].as_u64().unwrap(),
                params["record_version"].as_u64().unwrap(),
            )
        })
        .collect()
}

/// ONE REJECTION, ONE REPORT. The vault had no newer token, so the in-step report of v1 is the
/// only rejection; the run-end report adds nothing.
#[tokio::test]
async fn chatgpt_rejected_same_version_is_reported_once() {
    let run = chatgpt_refresh_run_rejecting(
        "chatgpt-same-version-once",
        ReportScript::NotApplied,
        ExpiryScript::default(),
        1,
    )
    .await;
    assert_eq!(run.summary.paused, Some(PauseReason::AuthRequired));
    assert_eq!(run.sent.len(), 1);
    assert_eq!(failure_reports(&run.requests), [(401, 1)]);
}

/// The refreshed token is rejected too: v1 is reported in-step (the refresh trigger) and v2,
/// which nothing reported, once at run end. Never v1 twice and never v2 twice.
#[tokio::test]
async fn chatgpt_refreshed_token_rejected_again_is_reported_once_per_version() {
    let run = chatgpt_refresh_run_rejecting(
        "chatgpt-rejected-twice",
        ReportScript::MarksStale,
        ExpiryScript::default(),
        2,
    )
    .await;
    assert_eq!(run.summary.paused, Some(PauseReason::AuthRequired));
    assert_eq!(
        run.sent.len(),
        2,
        "one in-step recovery, then the step ends"
    );
    assert_chatgpt_refreshed_headers(&run.sent[1].0);
    assert_eq!(failure_reports(&run.requests), [(401, 1), (401, 2)]);
}

/// A refresh that recovers leaves nothing to report at run end: only the in-step report of v1.
#[tokio::test]
async fn chatgpt_recovered_rejection_sends_no_run_end_report() {
    let run = chatgpt_refresh_run_rejecting(
        "chatgpt-recovered-once",
        ReportScript::MarksStale,
        ExpiryScript::default(),
        1,
    )
    .await;
    assert_eq!(run.summary.paused, None);
    assert_eq!(run.sent.len(), 2);
    assert_eq!(failure_reports(&run.requests), [(401, 1)]);
}

#[tokio::test]
async fn chatgpt_refreshed_vault_account_mismatch_is_never_sent() {
    let run = chatgpt_refresh_run(
        "chatgpt-vault-account",
        ReportScript::AnotherReaderRefreshed,
        ExpiryScript {
            refreshed_account_id: Some("acct-other"),
            ..Default::default()
        },
        true,
    )
    .await;
    assert_eq!(run.sent.len(), 1);
    assert_eq!(run.summary.paused, Some(PauseReason::AuthRequired));
    assert_eq!(run.pause_code.as_deref(), Some("account_changed"));
}

#[tokio::test]
async fn chatgpt_refreshed_jwt_account_mismatch_is_never_sent() {
    let run = chatgpt_refresh_run(
        "chatgpt-jwt-account",
        ReportScript::AnotherReaderRefreshed,
        ExpiryScript {
            refreshed_jwt_other_account: true,
            ..Default::default()
        },
        true,
    )
    .await;
    assert_eq!(run.sent.len(), 1);
    assert_eq!(run.summary.paused, Some(PauseReason::AuthRequired));
    assert_eq!(run.pause_code.as_deref(), Some("account_changed"));
}

#[tokio::test]
async fn chatgpt_expiring_vault_account_mismatch_is_never_sent() {
    let run = chatgpt_refresh_run(
        "chatgpt-expiring-vault-account",
        ReportScript::MarksStale,
        ExpiryScript {
            first_ttl_ms: Some(120_000),
            refreshed_account_id: Some("acct-other"),
            ..Default::default()
        },
        false,
    )
    .await;
    assert!(run.sent.is_empty());
    assert_eq!(run.summary.paused, Some(PauseReason::AuthRequired));
    assert_eq!(run.pause_code.as_deref(), Some("account_changed"));
}

#[tokio::test]
async fn chatgpt_expiring_jwt_account_mismatch_is_never_sent() {
    let run = chatgpt_refresh_run(
        "chatgpt-expiring-jwt-account",
        ReportScript::MarksStale,
        ExpiryScript {
            first_ttl_ms: Some(120_000),
            refreshed_jwt_other_account: true,
            ..Default::default()
        },
        false,
    )
    .await;
    assert!(run.sent.is_empty());
    assert_eq!(run.summary.paused, Some(PauseReason::AuthRequired));
    assert_eq!(run.pause_code.as_deref(), Some("account_changed"));
}

/// Preload the metadata the stand-in vault would list, without adding list calls to read tests.
fn listed_credentials<const N: usize>(
    pairs: [(&str, &str); N],
) -> Arc<broca_module_serve::account_routing::ListingCache> {
    let mut rows = std::collections::BTreeMap::from([
        ("oauth:anthropic", "oauth:anthropic"),
        ("apikey:deepseek", "apikey:deepseek"),
        ("chatgpt:openai", "chatgpt:openai"),
        ("apikey:openai", "apikey:openai"),
        ("antigravity:google", "antigravity:google"),
        ("apikey:other", "apikey:other"),
    ]);
    rows.retain(|key, _| {
        let key = broca_module_serve::CredentialId::parse(key).unwrap();
        !pairs.iter().any(|(replacement, _)| {
            let replacement = broca_module_serve::CredentialId::parse(replacement).unwrap();
            replacement.method == key.method && replacement.provider == key.provider
        })
    });
    rows.extend(pairs);
    let credentials: Vec<broca_subc::vault::ScopedCredential> = rows.into_iter().map(|(key, id)| {
        let key = broca_module_serve::CredentialId::parse(key).unwrap();
        serde_json::from_value(serde_json::json!({"id":id, "type":key.method.as_token(),
            "categories":["llm"], "serves":[], "state":"active", "record_version":1,
            "operations":["read"], "auth_method":key.method.as_token(), "provider_ids":[key.provider]})).unwrap()
    }).collect();
    let cache = Arc::new(broca_module_serve::account_routing::ListingCache::default());
    cache.store(broca_subc::vault::ScopedList {
        credentials,
        grants: 1,
        grant_tuples: vec![],
        view: "fixture".into(),
    });
    cache
}

/// A listing of paid Anthropic keys filed the way the vault files them: under the
/// `anthropic-platform` route, serving the catalog's `anthropic` rows. `extra` adds rows as JSON.
fn pool_listing(
    extra: &[serde_json::Value],
) -> Arc<broca_module_serve::account_routing::ListingCache> {
    let mut rows: Vec<serde_json::Value> = ["acct1", "acct2"]
        .iter()
        .map(|label| {
            serde_json::json!({
        "id": format!("apikey:anthropic:{label}"), "type": "apikey", "categories": ["llm"],
        "serves": ["anthropic"], "state": "active", "record_version": 1, "operations": ["read"],
        "auth_method": "apikey", "provider_ids": ["anthropic-platform"]})
        })
        .collect();
    rows.extend(extra.iter().cloned());
    let credentials = rows
        .into_iter()
        .map(|row| serde_json::from_value(row).unwrap())
        .collect();
    let cache = Arc::new(broca_module_serve::account_routing::ListingCache::default());
    cache.store(broca_subc::vault::ScopedList {
        credentials,
        grants: 1,
        grant_tuples: vec![],
        view: "fixture".into(),
    });
    cache
}

/// A run on a provider the catalog lacks borrows the rows of the one catalog provider its
/// credentials serve; a provider the catalog carries borrows nothing; credentials naming no
/// catalog provider, or several, refuse; and an unread listing is retryable, never "no rows".
#[tokio::test]
async fn a_provider_outside_the_catalog_borrows_the_rows_its_credentials_serve() {
    // It replaces the process-wide catalog, so it runs in a child process of its own.
    if !run_catalog_drift_child(
        "a_provider_outside_the_catalog_borrows_the_rows_its_credentials_serve",
    ) {
        return;
    }
    let _catalog = install_test_catalog();
    let loaded = broca_catalog::catalog().unwrap();
    let root = fresh_vault_root("served-provider");
    let daemon = CapturingVaultDaemon::start(&root).await;
    let other = serde_json::json!({"id": "apikey:corp:gw", "type": "apikey", "categories": ["llm"],
        "serves": ["anthropic", "openai"], "state": "active", "record_version": 1,
        "operations": ["read"], "auth_method": "apikey", "provider_ids": ["corp"]});
    let unserved = serde_json::json!({"id": "apikey:nowhere", "type": "apikey", "categories": ["llm"],
        "serves": ["not-a-catalog-provider"], "state": "active", "record_version": 1,
        "operations": ["read"], "auth_method": "apikey", "provider_ids": ["nowhere"]});
    let executor = executor_with_vault_addressing(
        &root,
        &daemon,
        Duration::from_secs(2),
        pool_listing(&[other, unserved]),
        supervised_broca_identity(),
    )
    .await;

    let model = "claude-haiku-4-5";
    assert_eq!(
        executor
            .served_provider_for("anthropic-platform", model, Some(&loaded))
            .await
            .unwrap()
            .as_deref(),
        Some("anthropic")
    );
    assert_eq!(
        executor
            .served_provider_for("anthropic", model, Some(&loaded))
            .await
            .unwrap(),
        None
    );
    for (provider, why) in [
        ("corp", "several catalog providers"),
        ("nowhere", "name no catalog provider"),
    ] {
        match executor
            .served_provider_for(provider, model, Some(&loaded))
            .await
        {
            Err(RunError::Config(message)) => {
                assert!(message.contains(why), "{provider}: {message}")
            }
            other => panic!("{provider}: {other:?}"),
        }
    }
    assert!(
        matches!(executor.served_provider_for("unlisted", model, Some(&loaded)).await,
        Err(RunError::ProviderNotSignedIn(refusal))
            if refusal.provider == "unlisted" && refusal.model.as_deref() == Some(model))
    );

    drop(executor);

    // The serving check reads the same answer: a plan naming the pool route is checked against
    // Anthropic's rows and accepted, where the catalog alone has no such provider. One key, so
    // the check needs no routing to find it; a model Anthropic lacks is still refused.
    let one_key = pool_listing(&[]);
    let mut list = one_key.get().unwrap().0.as_ref().clone();
    list.credentials.truncate(1);
    one_key.store(list);
    let mut single = executor_with_vault_addressing(
        &root,
        &daemon,
        Duration::from_secs(2),
        one_key,
        supervised_broca_identity(),
    )
    .await;
    single.provider_base_url = None;
    let plan = |model: &str| serde_json::json!({"model": {"provider": "anthropic-platform", "model": model}});
    let selected = single.check_plan_selection(&plan("claude-haiku-4-5")).await;
    assert!(
        matches!(&selected, Ok(Some(model)) if model.provider == "anthropic-platform"),
        "{selected:?}"
    );
    assert_eq!(
        single
            .check_plan_selection(&plan("not-an-anthropic-model"))
            .await,
        Err(cortexkit_role_llm_runner::head_selection::PlanModelProblem::UnsupportedModel)
    );
    drop(single);
    let unread = executor_with_vault_addressing(
        &root,
        &daemon,
        Duration::from_secs(2),
        Arc::new(broca_module_serve::account_routing::ListingCache::default()),
        supervised_broca_identity(),
    )
    .await;
    assert!(matches!(
        unread
            .served_provider_for("anthropic-platform", model, Some(&loaded))
            .await,
        Err(RunError::CredentialsUnavailable)
    ));
    drop(unread);
    daemon.assert_healthy();
    std::fs::remove_dir_all(root).unwrap();
}
