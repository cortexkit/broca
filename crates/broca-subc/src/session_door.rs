//! ENGRAM's session-door client. Admits a frozen session log as hex-encoded opaque bytes and
//! reads sealed cuts, whose pages include the stream's sealed SHA-256 digest. It can also hash
//! and read back the door's own durable stream, so broca can check the bytes the door already
//! holds against its local copy before it appends to them. Requests carry
//! a session reference and byte offsets; the caller principal determines the stream, never a
//! request field. Wire provenance: ENGRAM commit 50d65fc70ccc3e0082eaf1bde882ffaf7b2c2bcd on
//! `integrate/session-door`.

use std::{fmt, sync::Arc, time::Duration};

use broca_protocol::BindIdentity;
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{json, Value};
use tokio::{
    sync::Mutex,
    time::{sleep_until, timeout_at, Instant},
};

use crate::connection::{RouteHandle, RouteOpenRetry, SubcConnection};

/// The door caps admits and reads at 1 MiB raw bytes: hex encoding in JSON doubles
/// the payload, which must fit the daemon's 4 MiB frame including its envelope.
pub const MAX_CALL_BYTES: usize = 1_048_576;
const FIRST_BACKOFF: Duration = Duration::from_millis(50);
const MAX_BACKOFF: Duration = Duration::from_secs(1);
const END_MOVED: &str =
    "session-door durable end moved past the checked prefix while admitting the stream";

/// An unavailable door, retaining the door's refusal code when it supplied one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionDoorError {
    pub door_code: Option<String>,
    pub message: String,
}

impl fmt::Display for SessionDoorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "session-door unavailable")?;
        if let Some(code) = &self.door_code {
            write!(f, " ({code})")?;
        }
        write!(f, ": {}", self.message)
    }
}

impl std::error::Error for SessionDoorError {}

fn unavailable(message: impl Into<String>) -> SessionDoorError {
    SessionDoorError {
        door_code: None,
        message: message.into(),
    }
}

fn refused(error: &subc_protocol::ErrorBody) -> SessionDoorError {
    SessionDoorError {
        door_code: Some(error.code.clone()),
        message: format!("session-door refused: {}", error.message),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DoorCoverage {
    pub durable_offset: u64,
    pub cloud_offset: u64,
}

/// The state of a SHA-256 after a stream's first bytes: the eight words after the last full block
/// of 64 bytes, big-endian, and the bytes after that block, both in lowercase hex.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct DoorMidstate {
    pub chaining: String,
    pub tail: String,
}

/// A cut-bound page, including the sealed digest over the entire `[0, stream_end)` stream.
/// The importer must hash all pages and compare with this digest before staging a session log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DoorRead {
    pub bytes: Vec<u8>,
    pub from_offset: u64,
    pub end_offset: u64,
    pub stream_end: u64,
    pub digest: String,
    /// Where the bytes that the cut still holds begin. What came before was discarded.
    pub floor: u64,
    /// The digest state at `floor`. A door from before streams could be discarded sends none.
    pub midstate: Option<DoorMidstate>,
}

/// One page of the door's own durable stream, read without a cut (`session.read` with no
/// `cutId`). It carries no digest: check what it returns against [`DoorDigest`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DoorPage {
    pub bytes: Vec<u8>,
    pub from_offset: u64,
    pub end_offset: u64,
    /// The door's durable end when it answered.
    pub stream_end: u64,
}

/// The door's SHA-256 of its own stream `[0, end)` (`session.digest`). Bytes below `floor`
/// can no longer be read back from the door.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DoorDigest {
    pub end: u64,
    pub digest: String,
    pub floor: u64,
    /// The digest state at `floor`.
    #[serde(default)]
    pub midstate: Option<DoorMidstate>,
}

#[derive(Deserialize)]
struct Reply<T> {
    result: T,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReadReply {
    bytes: String,
    from_offset: u64,
    end_offset: u64,
    stream_end: u64,
    digest: String,
    #[serde(default)]
    floor: u64,
    #[serde(default)]
    midstate: Option<DoorMidstate>,
}

#[derive(Deserialize)]
struct DiscardReply {
    floor: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PageReply {
    bytes: String,
    from_offset: u64,
    end_offset: u64,
    stream_end: u64,
}

/// Uses a connection authenticated as the daemon-launched broca module. The daemon stamps that
/// principal on the route bind, and ENGRAM derives `reserved:broca` from it, not from parameters.
/// Each call has a caller-supplied deadline, including route opening and retries.
pub struct SessionDoorClient {
    conn: Arc<SubcConnection>,
    identity: BindIdentity,
    route: Mutex<Option<RouteHandle>>,
}

impl SessionDoorClient {
    pub fn new(conn: Arc<SubcConnection>, identity: BindIdentity) -> Self {
        Self {
            conn,
            identity,
            route: Mutex::new(None),
        }
    }

    /// The locally durable byte end and the byte end already confirmed in the cloud, which can lag
    /// behind local admission. A ref the door has never seen answers zero for both. Broca only
    /// resumes an export from the durable end and never waits on the cloud, so it reads
    /// `session.offsets`, which answers at once, rather than `session.cover`, which first drives
    /// a cloud upload and can take minutes on a backlog.
    pub async fn offsets(
        &self,
        session_ref: &str,
        deadline: Instant,
    ) -> Result<DoorCoverage, SessionDoorError> {
        let answer = self
            .call(
                "session.offsets",
                json!({"sessionRef": session_ref}),
                deadline,
            )
            .await?
            .map_err(|error| refused(&error))?;
        decode_coverage(answer)
    }

    /// Admit a frozen session log's complete `[0, endOffset)` bytes, resuming from the door's
    /// durable end. Already durable bytes are not resent. This never waits for cloud coverage or
    /// seals a cut.
    pub async fn admit(
        &self,
        session_ref: &str,
        log: &[u8],
        deadline: Instant,
    ) -> Result<DoorCoverage, SessionDoorError> {
        self.admit_chunks(
            session_ref,
            log.len() as u64,
            "session-door durableOffset exceeds frozen log endOffset",
            None,
            deadline,
            |from, end| std::future::ready(Ok(encode_hex(&log[from as usize..end as usize]))),
        )
        .await
    }

    /// Admit a device-local ciphertext stream without allocating its older snapshots.
    /// The caller must keep the file unchanged throughout this call. The file is opened and
    /// read on the blocking pool, a chunk of up to [`MAX_CALL_BYTES`] at a time, so the reads
    /// never stall the async workers.
    pub async fn admit_file(
        &self,
        session_ref: &str,
        path: &std::path::Path,
        deadline: Instant,
    ) -> Result<DoorCoverage, SessionDoorError> {
        self.admit_file_at(session_ref, path, 0, None, deadline)
            .await
    }

    /// Like [`Self::admit_file`], for a caller that has checked the door's bytes below
    /// `verified` against the file (with [`Self::digest`]). The door's durable end must still be
    /// `verified` when admission starts, and nothing else may advance it while this call
    /// admits; otherwise it refuses without sending anything more. Bytes another writer added
    /// are unchecked, and appending after them could seal a stream that differs from the file.
    pub async fn admit_file_from(
        &self,
        session_ref: &str,
        path: &std::path::Path,
        verified: u64,
        deadline: Instant,
    ) -> Result<DoorCoverage, SessionDoorError> {
        self.admit_file_at(session_ref, path, 0, Some(verified), deadline)
            .await
    }

    /// Like [`Self::admit_file_from`], for a file that holds the stream only from `base` on. What
    /// comes before must be in the door already.
    pub async fn admit_copy_from(
        &self,
        session_ref: &str,
        path: &std::path::Path,
        base: u64,
        verified: u64,
        deadline: Instant,
    ) -> Result<DoorCoverage, SessionDoorError> {
        if verified < base {
            return Err(unavailable(
                "the door doesn't hold the stream up to where the copy begins",
            ));
        }
        self.admit_file_at(session_ref, path, base, Some(verified), deadline)
            .await
    }

    async fn admit_file_at(
        &self,
        session_ref: &str,
        path: &std::path::Path,
        base: u64,
        verified: Option<u64>,
        deadline: Instant,
    ) -> Result<DoorCoverage, SessionDoorError> {
        let path = path.to_owned();
        let (file, len) = blocking(move || {
            let file = std::fs::File::open(&path)?;
            let len = file.metadata()?.len();
            Ok((Arc::new(std::sync::Mutex::new(file)), len))
        })
        .await?;
        let end = base
            .checked_add(len)
            .ok_or_else(|| unavailable("local stream copy offset overflow"))?;
        self.admit_chunks(
            session_ref,
            end,
            "durable stream end exceeds local stream copy",
            verified,
            deadline,
            |from, end| {
                let file = Arc::clone(&file);
                blocking(move || {
                    use std::io::{Read as _, Seek as _};
                    let mut bytes = vec![0; (end - from) as usize];
                    let mut file = file.lock().unwrap();
                    file.seek(std::io::SeekFrom::Start(from - base))?;
                    file.read_exact(&mut bytes)?;
                    Ok(encode_hex(&bytes))
                })
            },
        )
        .await
    }

    /// Send `[durable end, len)` of a stream to `session.admit`, one chunk of at most
    /// [`MAX_CALL_BYTES`] per call, resuming from the door's durable end. `hex_chunk(from, end)`
    /// supplies the hex of the stream's bytes `[from, end)`. `overrun` names the error when the
    /// door's durable end lies past `len`. With `verified`, admission starts only at that
    /// durable end and stops when another writer moves the door's end.
    async fn admit_chunks<F, Fut>(
        &self,
        session_ref: &str,
        len: u64,
        overrun: &'static str,
        verified: Option<u64>,
        deadline: Instant,
        mut hex_chunk: F,
    ) -> Result<DoorCoverage, SessionDoorError>
    where
        F: FnMut(u64, u64) -> Fut,
        Fut: std::future::Future<Output = Result<String, SessionDoorError>>,
    {
        let mut coverage = self.offsets(session_ref, deadline).await?;
        if verified.is_some_and(|verified| verified != coverage.durable_offset) {
            return Err(unavailable(END_MOVED));
        }
        let mut offset = coverage.durable_offset;
        let mut mismatch_backoff = FIRST_BACKOFF;
        loop {
            if offset > len {
                return Err(unavailable(overrun));
            }
            if offset == len {
                return Ok(coverage);
            }
            let end = offset.saturating_add(MAX_CALL_BYTES as u64).min(len);
            let bytes = hex_chunk(offset, end).await?;
            let answer = self
                .call(
                    "session.admit",
                    json!({
                        "sessionRef": session_ref,
                        "fromOffset": offset,
                        "bytes": bytes,
                    }),
                    deadline,
                )
                .await?;
            match answer {
                Ok(value) => {
                    coverage = decode_coverage(value)?;
                    if coverage.durable_offset != end {
                        return Err(unavailable(
                            "session.admit returned an unexpected durableOffset",
                        ));
                    }
                    offset = end;
                    mismatch_backoff = FIRST_BACKOFF;
                }
                Err(error) if error.code == "offset_mismatch" => {
                    let expected = error
                        .detail
                        .as_ref()
                        .and_then(|detail| detail.get("expectedOffset"))
                        .and_then(Value::as_u64)
                        .ok_or_else(|| refused(&error))?;
                    coverage = self.offsets(session_ref, deadline).await?;
                    // Cover can advance after the refusal, but cannot precede its durable end.
                    if coverage.durable_offset < expected {
                        return Err(refused(&error));
                    }
                    if coverage.durable_offset == offset {
                        backoff(deadline, &mut mismatch_backoff, &error).await?;
                    } else if verified.is_some() {
                        return Err(unavailable(END_MOVED));
                    }
                    offset = coverage.durable_offset;
                }
                Err(error) => return Err(refused(&error)),
            }
        }
    }

    /// Read one page of a sealed cut. An unbound read or a missing sealed digest is never accepted.
    pub async fn read(
        &self,
        session_ref: &str,
        from_offset: u64,
        limit: usize,
        cut_id: &str,
        deadline: Instant,
    ) -> Result<DoorRead, SessionDoorError> {
        if limit == 0 || limit > MAX_CALL_BYTES {
            return Err(unavailable(format!(
                "session.read limit must be in 1..={MAX_CALL_BYTES}"
            )));
        }
        let answer = self.call("session.read", json!({
            "sessionRef": session_ref, "fromOffset": from_offset, "limit": limit, "cutId": cut_id,
        }), deadline).await?.map_err(|error| refused(&error))?;
        cut_page(answer, from_offset, limit)
    }

    /// The first page of a sealed cut that the door still holds: from the start of the stream, or
    /// from the cut's floor when what came before was discarded.
    pub async fn read_retained(
        &self,
        session_ref: &str,
        cut_id: &str,
        deadline: Instant,
    ) -> Result<DoorRead, SessionDoorError> {
        let params = json!({
            "sessionRef": session_ref, "fromOffset": 0, "limit": MAX_CALL_BYTES, "cutId": cut_id,
        });
        let error = match self.call("session.read", params, deadline).await? {
            Ok(answer) => return cut_page(answer, 0, MAX_CALL_BYTES),
            Err(error) => error,
        };
        let floor = error.detail.as_ref().and_then(|detail| detail.get("floor"));
        match floor.and_then(Value::as_u64) {
            Some(floor) if error.code == "below_floor" => {
                self.read(session_ref, floor, MAX_CALL_BYTES, cut_id, deadline)
                    .await
            }
            _ => Err(refused(&error)),
        }
    }

    /// Discards what the door holds of its own stream. Offsets don't start again: the stream goes
    /// on at its end, which is the new floor that this answers. The door refuses it
    /// (`trim_cut_reserved`) while a cut still needs the stream.
    pub async fn discard(
        &self,
        session_ref: &str,
        deadline: Instant,
    ) -> Result<u64, SessionDoorError> {
        let answer = self
            .call(
                "session.discard",
                json!({"sessionRef": session_ref}),
                deadline,
            )
            .await?
            .map_err(|error| refused(&error))?;
        decode::<DiscardReply>(answer).map(|reply| reply.floor)
    }

    /// The door's SHA-256 of its own stream `[0, end)`. `end` should be a durable end the
    /// door answered, which is always a record end; the door refuses any other offset
    /// (`digest_unindexed`). Retries a door that is briefly `unavailable`.
    pub async fn digest(
        &self,
        session_ref: &str,
        end: u64,
        deadline: Instant,
    ) -> Result<DoorDigest, SessionDoorError> {
        let answer = self
            .call_retrying(
                "session.digest",
                json!({"sessionRef": session_ref, "end": end}),
                deadline,
            )
            .await?
            .map_err(|error| refused(&error))?;
        let reply: DoorDigest = decode(answer)?;
        if !is_digest(&reply.digest) {
            return Err(unavailable("session.digest returned an invalid digest"));
        }
        if reply.end != end || reply.floor > end {
            return Err(unavailable("session.digest answered for another range"));
        }
        Ok(reply)
    }

    /// Read one page of the door's own durable stream, not bound to any cut. The page has no
    /// digest, so the caller checks the bytes it assembles against [`Self::digest`]. Retries a
    /// door that is briefly `unavailable`.
    pub async fn read_stream(
        &self,
        session_ref: &str,
        from_offset: u64,
        limit: usize,
        deadline: Instant,
    ) -> Result<DoorPage, SessionDoorError> {
        if limit == 0 || limit > MAX_CALL_BYTES {
            return Err(unavailable(format!(
                "session.read limit must be in 1..={MAX_CALL_BYTES}"
            )));
        }
        let answer = self
            .call_retrying(
                "session.read",
                json!({"sessionRef": session_ref, "fromOffset": from_offset, "limit": limit}),
                deadline,
            )
            .await?
            .map_err(|error| refused(&error))?;
        let reply: PageReply = decode(answer)?;
        let bytes = decode_hex(&reply.bytes)
            .ok_or_else(|| unavailable("session.read returned invalid hex bytes"))?;
        if reply.from_offset != from_offset
            || from_offset > reply.stream_end
            || reply.end_offset
                != from_offset
                    .checked_add(bytes.len() as u64)
                    .ok_or_else(|| unavailable("session.read offset overflow"))?
            || bytes.len() as u64 != (reply.stream_end - from_offset).min(limit as u64)
        {
            return Err(unavailable(
                "session.read returned inconsistent byte range offsets",
            ));
        }
        Ok(DoorPage {
            bytes,
            from_offset,
            end_offset: reply.end_offset,
            stream_end: reply.stream_end,
        })
    }

    /// [`Self::call`], also retrying the door's `unavailable` until `deadline`.
    async fn call_retrying(
        &self,
        method: &str,
        params: Value,
        deadline: Instant,
    ) -> Result<Result<Value, subc_protocol::ErrorBody>, SessionDoorError> {
        let mut delay = FIRST_BACKOFF;
        loop {
            match self.call(method, params.clone(), deadline).await? {
                Err(error) if error.code == "unavailable" => {
                    backoff(deadline, &mut delay, &error).await?;
                }
                answer => return Ok(answer),
            }
        }
    }

    async fn call(
        &self,
        method: &str,
        params: Value,
        deadline: Instant,
    ) -> Result<Result<Value, subc_protocol::ErrorBody>, SessionDoorError> {
        if self.conn.consumer_module_id() != Some("broca") {
            return Err(unavailable(
                "session-door requires broca's supervised consumer identity",
            ));
        }
        let body = serde_json::to_vec(&json!({"method": method, "params": params}))
            .map_err(|error| unavailable(format!("encode session-door request: {error}")))?;
        let mut delay = FIRST_BACKOFF;
        loop {
            let answer = self.exchange(body.clone(), deadline).await?;
            // Oversize calls are a client bug, not a transient lease failure.
            // In particular, record_too_large must never be retried.
            match &answer {
                Err(error)
                    if error.code == "lease_unavailable" || error.code == "lease_acquiring" =>
                {
                    backoff(deadline, &mut delay, error).await?;
                }
                _ => return Ok(answer),
            }
        }
    }

    async fn exchange(
        &self,
        body: Vec<u8>,
        deadline: Instant,
    ) -> Result<Result<Value, subc_protocol::ErrorBody>, SessionDoorError> {
        if Instant::now() >= deadline {
            return Err(unavailable("session-door request deadline expired"));
        }
        timeout_at(deadline, async {
            let mut cached = self.route.lock().await;
            let mut lease = RouteLease {
                conn: self.conn.clone(),
                route: cached.take(),
            };
            if lease
                .route
                .is_some_and(|route| !self.conn.route_is_open(&route))
            {
                lease.route = None;
            }
            if lease.route.is_none() {
                lease.route = Some(
                    self.conn
                        .route_open_internal_service_within(
                            "engram",
                            "session-door",
                            &self.identity,
                            RouteOpenRetry {
                                budget: deadline.saturating_duration_since(Instant::now()),
                                max_interval: MAX_BACKOFF,
                            },
                        )
                        .await
                        .map_err(|error| unavailable(error.to_string()))?,
                );
            }
            let answer = self
                .conn
                .route_unary_reply(
                    lease.route.as_ref().unwrap(),
                    body,
                    deadline.saturating_duration_since(Instant::now()),
                )
                .await
                .map_err(|error| unavailable(error.to_string()))?;
            *cached = lease.route.take();
            match answer {
                Ok(bytes) => {
                    let reply: Reply<Value> = serde_json::from_slice(&bytes).map_err(|error| {
                        unavailable(format!("decode session-door result envelope: {error}"))
                    })?;
                    Ok(Ok(reply.result))
                }
                Err(error) => Ok(Err(error)),
            }
        })
        .await
        .unwrap_or_else(|_| Err(unavailable("session-door request deadline expired")))
    }
}

impl Drop for SessionDoorClient {
    fn drop(&mut self) {
        drop(RouteLease {
            conn: self.conn.clone(),
            route: self.route.get_mut().take(),
        });
    }
}

// A cancelled or timed-out call must not leave a possibly live route in the cache.
struct RouteLease {
    conn: Arc<SubcConnection>,
    route: Option<RouteHandle>,
}

impl Drop for RouteLease {
    fn drop(&mut self) {
        if let (Some(route), Ok(runtime)) =
            (self.route.take(), tokio::runtime::Handle::try_current())
        {
            let conn = self.conn.clone();
            runtime.spawn(async move {
                let _ = conn.route_close(&route).await;
            });
        }
    }
}

async fn backoff(
    deadline: Instant,
    delay: &mut Duration,
    error: &subc_protocol::ErrorBody,
) -> Result<(), SessionDoorError> {
    let wake = (Instant::now() + *delay).min(deadline);
    sleep_until(wake).await;
    if Instant::now() >= deadline {
        let mut exhausted = refused(error);
        exhausted.message = format!("session-door retry deadline expired after {}", error.code);
        return Err(exhausted);
    }
    *delay = delay.saturating_mul(2).min(MAX_BACKOFF);
    Ok(())
}

/// The page of a sealed cut in `answer`, which must be the one asked for: `limit` bytes from
/// `from_offset`, or fewer at the stream's end.
fn cut_page(answer: Value, from_offset: u64, limit: usize) -> Result<DoorRead, SessionDoorError> {
    let reply: ReadReply = decode(answer)?;
    if !is_digest(&reply.digest) {
        return Err(unavailable(
            "session.read returned an invalid sealed digest",
        ));
    }
    let bytes = decode_hex(&reply.bytes)
        .ok_or_else(|| unavailable("session.read returned invalid hex bytes"))?;
    if reply.from_offset != from_offset
        || from_offset > reply.stream_end
        || reply.end_offset
            != from_offset
                .checked_add(bytes.len() as u64)
                .ok_or_else(|| unavailable("session.read offset overflow"))?
        || bytes.len() as u64 != (reply.stream_end - from_offset).min(limit as u64)
    {
        return Err(unavailable(
            "session.read returned inconsistent byte range offsets",
        ));
    }
    Ok(DoorRead {
        bytes,
        from_offset,
        end_offset: reply.end_offset,
        stream_end: reply.stream_end,
        digest: reply.digest,
        floor: reply.floor,
        midstate: reply.midstate,
    })
}

fn decode<T: DeserializeOwned>(value: Value) -> Result<T, SessionDoorError> {
    serde_json::from_value(value)
        .map_err(|error| unavailable(format!("decode session-door reply: {error}")))
}

fn decode_coverage(value: Value) -> Result<DoorCoverage, SessionDoorError> {
    let coverage: DoorCoverage = decode(value)?;
    if coverage.cloud_offset > coverage.durable_offset {
        return Err(unavailable(
            "session-door cloudOffset exceeds durableOffset",
        ));
    }
    Ok(coverage)
}

/// Run file IO on the blocking pool. An IO error, or a task that panicked or was cancelled,
/// leaves the door unavailable.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> std::io::Result<T> + Send + 'static,
) -> Result<T, SessionDoorError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| unavailable(error.to_string()))?
        .map_err(|error| unavailable(error.to_string()))
}

/// A lowercase hex SHA-256, as the door spells digests.
fn is_digest(digest: &str) -> bool {
    digest.len() == 64
        && digest
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn encode_hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut result = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        result.push(DIGITS[(byte >> 4) as usize] as char);
        result.push(DIGITS[(byte & 15) as usize] as char);
    }
    result
}

fn decode_hex(hex: &str) -> Option<Vec<u8>> {
    let (pairs, remainder) = hex.as_bytes().as_chunks::<2>();
    if !remainder.is_empty() {
        return None;
    }
    pairs
        .iter()
        .map(|pair| Some(nibble(pair[0])?.checked_mul(16)? + nibble(pair[1])?))
        .collect()
}

fn nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}
