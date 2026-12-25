//! THE single-client / single-turn REAL-MODULE end-to-end proof (Phase 4 (a)+(b) merge).
//!
//! Drives the WHOLE module against a real spine — nothing mocked but the LLM:
//!
//! ```text
//!   broca-session (client binary)
//!        │  route.open ManagementSurface + session.subscribe + session.send  (real wire)
//!        ▼
//!   real subc-core daemon ── supervises ──► broca MODULE (broca-module-serve binary)
//!        │                                        │  the coordinator drives run_loop;
//!        │                                        │  dispatches a tool:
//!        │                                        ▼  SubcToolPlane (CONSUMER) ──► real subc
//!        └────────────────────────────────────────────────────────────────────► fake-aft-stub
//!                                                  the LLM provider (HTTP) ─────► aimock
//! ```
//!
//! This is the FIRST test that drives the real `broca-module-serve` binary (the dual-subc-role
//! module) end to end: a real client route.binds its management surface, sends a turn, and
//! the module runs the agentic loop — model → tool dispatch through real subc to the tool
//! provider → model → final text — streaming the control units back over the subscribe route.
//!
//! ANTI-FALSE-GREEN: the proof keys on BOTH the client's streamed wire events (RUN_STARTED →
//! TOOL_CALL → TOOL_RESULT → RUN_FINISHED) AND the on-disk durable state (the module's log
//! exists for the session). A hung loop that merely times out can't produce the terminal
//! event, and a run that didn't persist leaves no log — neither can read as a pass.

use std::cell::RefCell;
use std::collections::HashSet;

use super::session_client::{self, ClientRun, CLIENT_DEADLINE};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use broca_module_serve::{client::SessionClient, wire::VaultAuditResponse};
use broca_protocol::caller::PauseReason;
use broca_protocol::BindIdentity;
use broca_session_store::record::Record;
use broca_subc::SubcConnection;
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::process::Command;
use tokio::task::JoinHandle;
use tokio::time::{timeout, Instant};

// ───────────────────────── binary discovery ─────────────────────────

/// The module + client binaries cargo built for this crate's integration tests (cargo sets
/// CARGO_BIN_EXE_<name> for every [[bin]] in the crate under test).
fn module_serve_bin() -> PathBuf {
    broca_test_support::ckdev_binary(
        env!("CARGO_BIN_EXE_ck-broca"),
        broca_test_support::scratch_root(),
    )
}
fn broca_session_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_broca-session"))
}

/// A sibling-checkout subc binary (subc-core / fake-aft-stub), env-overridable. Appends the
/// platform exe suffix so the default path resolves on Windows too.
fn subc_bin(name: &str, env_key: &str) -> PathBuf {
    let path = broca_test_support::subc_bin(name, env_key);
    if name.starts_with("ck-") && path.exists() {
        broca_test_support::ckdev_binary(path, broca_test_support::scratch_root())
    } else {
        path
    }
}

/// A sibling-checkout claustrum binary (the credentials vault), env-overridable.
///
/// `CARGO_BIN_EXE_*` resolves only for binaries in the crate under test, so the vault is found
/// the same way the subc binaries are. Release rather than debug: claustrum ships built there,
/// and a debug path that is usually absent would make this skip on every machine but one.
fn claustrum_bin() -> PathBuf {
    std::env::var("CK_CLAUSTRUM_BIN")
        .map(PathBuf::from)
        .unwrap_or_else(|_| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("../../../claustrum/target/release")
                .join(format!("ck-claustrum{}", std::env::consts::EXE_SUFFIX))
        })
}

/// The vault's offline CLI, used to seed a credential before the supervisor starts.
fn ck_auth_bin() -> PathBuf {
    std::env::var("CK_AUTH_BIN")
        .map(PathBuf::from)
        .unwrap_or_else(|_| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("../../../claustrum/target/release")
                .join(format!("ck-auth{}", std::env::consts::EXE_SUFFIX))
        })
}

/// CI requires the real-subc binaries (anti-masking: a silent skip would give zero coverage
/// while showing green). Locally, absent binaries are a clean skip.
/// Whether skipping is explicitly permitted for this run.
///
/// The one word that turns a loud refusal back into a silent skip. It exists because a
/// contributor without sibling checkouts still needs to run the rest of the suite.
fn skip_allowed() -> bool {
    std::env::var("BROCA_ALLOW_SKIP").is_ok_and(|v| !v.is_empty())
}

/// REQUIRED BY DEFAULT. The BROCA_REQUIRE_* variables and CI=true remain readable as explicit
/// arming and as the reason reported on refusal, but they no longer decide the question: an
/// invocation that sets nothing is required, not optional.
///
/// The default used to be the reverse and it cost a published wrong conclusion. Using this suite
/// as an instrument to test itself, I ran it unguarded and read a 15s silent skip as a slow pass,
/// twice, because the number repeated. The guards existed the whole time. Remembering to set them
/// is not a mechanism, and the person most likely to forget is exactly the one using the suite to
/// measure something rather than to test something.
fn subc_required() -> bool {
    !skip_allowed()
}

/// CI (which runs `npm ci`) requires aimock to boot — a silent skip on a boot failure would
/// hide a real regression while showing green. Locally without aimock it's a clean skip.
/// Which trigger made this run mandatory, for a panic that has to name its own cause.
///
/// Two conditions force these gates, and a message that names only one sends the reader to
/// check a variable that is not set. The gate exists to stop a silent skip reading as a pass;
/// a gate that misreports why it fired reintroduces the same confusion one layer in.
fn required_because() -> Option<&'static str> {
    // REQUIRED BY DEFAULT, opt out explicitly. The old default was the reverse, and it cost a
    // published wrong conclusion: I used this suite to test itself, ran it without arming
    // anything, and read a 15s silent skip as a slow pass -- twice, because the number repeated.
    // The guards existed the whole time. Remembering to set them is not a mechanism, and the
    // person most likely to forget is the one using the suite as an instrument rather than as a
    // test.
    //
    // So an unguarded invocation is now the LOUD one. Skipping still works and now costs a
    // deliberate word, which is the right price for a run that will report `ok` having executed
    // nothing.
    if std::env::var("BROCA_ALLOW_SKIP").is_ok_and(|v| !v.is_empty()) {
        return None;
    }
    if std::env::var_os("BROCA_REQUIRE_AIMOCK").is_some() {
        return Some("BROCA_REQUIRE_AIMOCK");
    }
    if std::env::var_os("BROCA_REQUIRE_SUBC").is_some() {
        return Some("BROCA_REQUIRE_SUBC");
    }
    if std::env::var("CI").map(|v| v == "true").unwrap_or(false) {
        return Some("CI=true");
    }
    Some("the default (set BROCA_ALLOW_SKIP=1 to permit skipping)")
}

/// Whether this run must actually exercise the credential vault.
///
/// Non-EMPTY, not merely present: a per-platform workflow expression writes an empty string on
/// the legs it excludes, and reading that as "required" arms the guard on exactly the platform
/// that opted out.
fn vault_required() -> bool {
    std::env::var("BROCA_REQUIRE_VAULT").is_ok_and(|v| !v.is_empty())
}

/// Unwrap a vault-backed rig, refusing to let a skip masquerade as a pass.
///
/// The vault binary check panics when the binaries are missing, but the constructor returns
/// `None` for every other setup failure too, and the call sites spelled that `else { return }` --
/// which reports `ok`. CI showed PASS on these arms at 0.007s, less time than spawning a daemon
/// takes, and they stayed dark for two days behind it. The binary guard was never the hole; the
/// hole was every OTHER way the rig can decline to start.
fn required_vault_daemon(daemon: Option<Daemon>) -> Option<Daemon> {
    if daemon.is_none() && vault_required() {
        panic!(
            "single_turn_module_e2e: the vault rig did not start, but this run is REQUIRED by \
             BROCA_REQUIRE_VAULT. The binaries resolved (a missing one panics earlier with its \
             path), so the refusal came from the rig setup itself -- daemon spawn, module \
             readiness, or the credential seed. Re-run without BROCA_REQUIRE_VAULT to see the \
             skip notice naming which."
        );
    }
    daemon
}

fn aimock_required() -> bool {
    !skip_allowed()
}

fn aimock_argv() -> Vec<PathBuf> {
    if let Ok(cmd) = std::env::var("AIMOCK_CMD") {
        return cmd.split_whitespace().map(PathBuf::from).collect();
    }
    let cli = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../node_modules/@copilotkit/aimock/dist/cli.js");
    vec![PathBuf::from("node"), cli]
}

// ───────────────────────── the rig ─────────────────────────

/// A booted aimock LLM on an ephemeral port (killed + cleaned on drop).
struct AiMock {
    child: tokio::process::Child,
    base_url: String,
    dir: PathBuf,
}

struct ResponsesCapture {
    base_url: String,
    task: Option<JoinHandle<Vec<u8>>>,
}

impl ResponsesCapture {
    async fn start() -> Self {
        Self::start_replying(concat!(
            "data: {\"type\":\"response.output_item.added\",\"output_index\":0,",
            "\"item\":{\"id\":\"msg_meta\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[]}}\n\n",
            "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,",
            "\"content_index\":0,\"delta\":\"META-MUSE-OK\"}\n\n",
            "data: {\"type\":\"response.output_text.done\",\"output_index\":0,",
            "\"content_index\":0,\"text\":\"META-MUSE-OK\"}\n\n",
            "data: {\"type\":\"response.output_item.done\",\"output_index\":0,",
            "\"item\":{\"id\":\"msg_meta\",\"type\":\"message\",\"role\":\"assistant\",",
            "\"content\":[{\"type\":\"output_text\",\"text\":\"META-MUSE-OK\"}]}}\n\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_meta\",",
            "\"status\":\"completed\",\"usage\":{\"input_tokens\":4,\"output_tokens\":3}}}\n\n"
        ))
        .await
    }

    /// Accept one provider request, record it, and answer with `body` as an SSE stream.
    async fn start_replying(body: &'static str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("provider request");
            let mut request = Vec::new();
            let mut chunk = [0; 4096];
            let header_end = loop {
                let read = socket.read(&mut chunk).await.expect("read request");
                assert_ne!(read, 0, "provider closed before sending HTTP headers");
                request.extend_from_slice(&chunk[..read]);
                if let Some(position) = request.windows(4).position(|part| part == b"\r\n\r\n") {
                    break position + 4;
                }
            };
            let headers = String::from_utf8_lossy(&request[..header_end]);
            let content_length = headers
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().ok())
                        .flatten()
                })
                .unwrap_or(0);
            while request.len() < header_end + content_length {
                let read = socket.read(&mut chunk).await.expect("read request body");
                assert_ne!(read, 0, "provider closed before sending its request body");
                request.extend_from_slice(&chunk[..read]);
            }

            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            socket
                .write_all(response.as_bytes())
                .await
                .expect("write Responses stream");
            request
        });
        Self {
            base_url: format!("http://{address}/v1"),
            task: Some(task),
        }
    }

    async fn finish(mut self) -> Vec<u8> {
        timeout(
            Duration::from_secs(10),
            self.task.take().expect("capture task is present"),
        )
        .await
        .expect("Responses capture completed")
        .expect("Responses capture task succeeded")
    }
}

impl Drop for ResponsesCapture {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

impl Drop for AiMock {
    fn drop(&mut self) {
        broca_test_support::kill_and_reap(&mut self.child);
        broca_test_support::dump_rig_process_logs_on_failure(&self.dir, "aimock");
        broca_test_support::remove_rig_dir(&self.dir);
    }
}

impl AiMock {
    /// Boot aimock on a port the kernel picks and read the real address from its stdout.
    ///
    /// aimock's CLI passes `--port 0` straight to Node's `server.listen`, so 0 really is an
    /// ephemeral port. There is deliberately no way to ask for a fixed port: a fixed port is
    /// one some unrelated local app can already hold, and the rig then fails for a reason that
    /// has nothing to do with the code under test.
    async fn start(tag: &str, fixtures_json: &str) -> Option<AiMock> {
        let dir = broca_test_support::scratch_root()
            .join(format!("broca-mod-aimock-{}-{tag}", std::process::id()));
        broca_test_support::remove_rig_dir(&dir);
        setup("create aimock dir", std::fs::create_dir_all(&dir).ok())?;
        let fixture_path = dir.join("fixtures.json");
        setup(
            "write aimock fixtures",
            std::fs::write(&fixture_path, fixtures_json).ok(),
        )?;

        let argv = aimock_argv();
        let (program, base_args) = setup("resolve aimock argv", argv.split_first())?;
        let mut child = match broca_test_support::tokio_rig_command(program, &dir, "aimock")
            .unwrap_or_else(|error| panic!("cannot configure aimock log files: {error}"))
            .args(base_args)
            .arg("--fixtures")
            .arg(&fixture_path)
            .arg("--port")
            .arg("0")
            .arg("--host")
            .arg("127.0.0.1")
            .kill_on_drop(true)
            .spawn()
        {
            Ok(c) => c,
            Err(e) => {
                if aimock_required() {
                    let why = required_because().unwrap_or("unknown");
                    panic!(
                        "single_turn_module_e2e: cannot spawn aimock ({program:?}): {e} \
                         (REQUIRED by {why})"
                    );
                }
                eprintln!(
                    "SKIP single_turn_module_e2e: cannot spawn aimock ({program:?}): {e}. This \
                     reports `ok` -- set BROCA_REQUIRE_AIMOCK=1 to make it a failure instead."
                );
                return None;
            }
        };
        let base_url = match timeout(Duration::from_secs(20), async {
            loop {
                let logs =
                    std::fs::read_to_string(dir.join("aimock.stdout.log")).unwrap_or_default();
                if let Some(addr) = logs.lines().find_map(parse_listening_addr) {
                    return Some(addr);
                }
                if child.try_wait().ok().flatten().is_some() {
                    return None;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        {
            Ok(Some(addr)) => format!("http://{addr}"),
            _ => {
                broca_test_support::kill_and_reap(&mut child);
                eprintln!("{}", broca_test_support::rig_process_logs(&dir, "aimock"));
                let cause = aimock_port_conflict(&dir)
                    .unwrap_or_else(|| "aimock never reported a listening port".to_string());
                if aimock_required() {
                    let why = required_because().unwrap_or("unknown");
                    panic!("single_turn_module_e2e: {cause} (REQUIRED by {why})");
                }
                eprintln!(
                    "SKIP single_turn_module_e2e: {cause}. This reports `ok` -- set \
                     BROCA_REQUIRE_AIMOCK=1 to make it a failure instead."
                );
                return None;
            }
        };
        Some(AiMock {
            child,
            base_url,
            dir,
        })
    }
}

/// Name the cause when aimock exited because its listen address was already taken.
///
/// Node reports that on stderr as `Error: listen EADDRINUSE: address already in use
/// 127.0.0.1:1337`. Quoting the address in the panic saves the reader opening the log.
fn aimock_port_conflict(dir: &std::path::Path) -> Option<String> {
    let stderr = std::fs::read_to_string(dir.join("aimock.stderr.log")).ok()?;
    let line = stderr.lines().find(|line| line.contains("EADDRINUSE"))?;
    let address = line
        .split_once("address already in use")
        .map_or(line, |(_, address)| address)
        .trim();
    Some(format!(
        "aimock could not listen on {address}: EADDRINUSE, another process already holds \
         that port"
    ))
}

fn parse_listening_addr(line: &str) -> Option<String> {
    let start = line.find("http://")? + "http://".len();
    let rest = &line[start..];
    let end = rest.find(char::is_whitespace).unwrap_or(rest.len());
    let addr = rest[..end].trim_end_matches('/');
    addr.contains(':').then(|| addr.to_string())
}

/// Seed one credential into a fresh offline vault and return its handle.
///
/// Returns `None` if any step fails, so a half-seeded vault can never reach a test as if it
/// were set up. A live credential stops after minting. Dead-credential scenarios vary whether
/// invalidation happens before or after handle minting; the CLI's `status` prints `needs_reauth`
/// for both, so their run assertions distinguish a live handle from a revoked one.
fn seed_vault_credential(
    vault_dir: &std::path::Path,
    key_path: &std::path::Path,
    ck_auth: &std::path::Path,
    seed: &VaultSeed,
) -> Option<String> {
    let run = |args: &[&str]| -> Option<std::process::Output> {
        let out = broca_test_support::retry_executable_file_busy(|| {
            broca_test_support::ckdev_command(ck_auth, broca_test_support::scratch_root())
                .arg("--data-dir")
                .arg(vault_dir)
                .arg("--key-path")
                .arg(key_path)
                .args(args)
                .output()
        })
        .ok()?;
        out.status.success().then_some(out)
    };
    run(&["bootstrap"])?;
    // Broca asks routing for every run's account and offers it only the credentials whose
    // listing names the run's sign-in method and provider, and for a subscription its account.
    // So the seed stores each credential as its own kind, with its provider and account.
    let (method, provider) = match seed.credential_id.split(':').collect::<Vec<_>>()[..] {
        [method, provider, ..] => (method, provider),
        _ => return None,
    };
    match method {
        "oauth" => {
            // A subscription sign-in is imported in opencode's `auth.json` shape. The access
            // token is what the provider sees; the refresh token is never used, because the
            // expiry is far off.
            let file = vault_dir.with_extension("auth.json");
            let auth = serde_json::json!({provider: {
                "type": "oauth",
                "access": "sk-rig-only",
                "refresh": "rig-refresh-unused",
                "expires": 4_102_444_800_000_u64,
            }});
            std::fs::write(&file, auth.to_string()).ok()?;
            let file = file.to_str()?;
            run(&[
                "import",
                "--source",
                "opencode",
                "--id",
                &seed.credential_id,
                "--json",
                file,
                "--provider",
                provider,
                "--account-id",
                RIG_ACCOUNT,
            ])?;
            // An import names no catalog provider, and keeps its account id only as metadata
            // the vault may not list; set both as an operator would.
            run(&[
                "set-providers",
                "--id",
                &seed.credential_id,
                "--set",
                provider,
            ])?;
            run(&[
                "set-identity",
                &seed.credential_id,
                "--account-id",
                RIG_ACCOUNT,
            ])?;
        }
        _ => {
            // `ck auth put` takes the secret from a file, never from argv: claustrum refuses
            // `--payload`. The file sits beside the vault, in the rig's scratch folder.
            let payload = vault_dir.with_extension("payload");
            std::fs::write(&payload, "sk-rig-only").ok()?;
            let payload = payload.to_str()?;
            run(&[
                "put",
                "--id",
                &seed.credential_id,
                "--payload-file",
                payload,
                "--provider-id",
                provider,
            ])?;
        }
    }
    // The broca daemon reads every credential by grant (credential.get_scoped) as its
    // supervised principal, never by handle, so the rig grants that principal a read on the
    // seeded credential exactly as an operator does. The handle minted below is only for the
    // wire-shape probes that call the vault directly.
    run(&[
        "grant",
        "--principal",
        "reserved:broca",
        "--selector-kind",
        "exact",
        "--selector",
        &seed.credential_id,
        "--operation",
        "read",
    ])?;

    // The handle is stdout; the "store it now" note is stderr. Merged output captures the note.
    let mint = || -> Option<String> {
        let out = run(&["mint-handle", "--id", &seed.credential_id])?;
        let handle = String::from_utf8(out.stdout).ok()?.trim().to_string();
        handle.starts_with("ckh_").then_some(handle)
    };
    let handle = match seed.order {
        VaultSeedOrder::PutThenMint => mint()?,
        VaultSeedOrder::InvalidateThenMint => {
            run(&["invalidate", "--id", &seed.credential_id])?;
            mint()?
        }
        VaultSeedOrder::MintThenRevokeHandle => {
            let h = mint()?;
            run(&["revoke-handle", "--handle", &h])?;
            h
        }
    };
    Some(handle)
}

/// What the seed does after storing the credential.
#[derive(Clone, Copy, PartialEq)]
enum VaultSeedOrder {
    /// Mints a handle: the ordinary live credential.
    PutThenMint,
    /// Marks the credential for re-authentication, then mints: a dead credential with a live
    /// handle, production's shape after a provider refused the key.
    InvalidateThenMint,
    /// Mints a handle and revokes it: a live credential whose handle is gone.
    MintThenRevokeHandle,
}

struct VaultSeed {
    credential_id: String,
    order: VaultSeedOrder,
}

/// The account a seeded subscription sign-in belongs to.
const RIG_ACCOUNT: &str = "acct1";

/// Where the rig sends one provider's traffic instead of its catalog endpoint.
///
/// Both variants use the module's operator endpoint override (`providers.<id>.base_url` in the
/// file named by `BROCA_CONFIG_PATH`), never `BROCA_PROVIDER_BASE_URL`: that mock override
/// skips credential resolution, and the arms using these routes exist to exercise it.
#[derive(Clone, Copy)]
enum ProviderRoute<'a> {
    /// Meta and Anthropic go to a capture server; the URL is its `http://host:port/v1` base.
    MetaCapture(&'a str),
    /// `atomic-chat` goes to aimock; the URL is aimock's bare `http://host:port` base.
    ///
    /// The shipped catalog points `atomic-chat` at `127.0.0.1:1337`, a port real desktop apps
    /// also listen on. Routing it to aimock's own ephemeral port keeps the rig independent of
    /// whatever else is running on the machine.
    AtomicChat(&'a str),
}

/// Whether the rig's broca finds a model list that Model Catalog vouches for.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ModelList {
    Verified,
    /// Neither a list nor a trust record, as on a computer whose Model Catalog never answered.
    /// No model call can be shown with it.
    None,
}

/// The real subc-core daemon supervising the broca module + the fake-aft tool provider.
struct Daemon {
    child: RefCell<broca_test_support::RigChild>,
    dir: PathBuf,
    connection_file: PathBuf,
    // Only direct credential.get wire probes use a handle; the supervised module uses its grant.
    vault_probe_handle: Option<String>,
    /// The routing stand-in every run's account decision goes to.
    routing: tokio::task::JoinHandle<()>,
    trace_session_open: bool,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if self.trace_session_open {
            self.print_session_open_timings();
        }
        if std::thread::panicking() {
            eprintln!(
                "{}",
                broca_test_support::rig_log_diagnostics(
                    &self.dir.join("runtime/data-home/cortexkit"),
                    &self.dir.join("runtime/broca-state"),
                )
            );
        }
        self.routing.abort();
        broca_test_support::kill_and_reap_tree(self.child.get_mut());
        if !std::thread::panicking() {
            broca_test_support::remove_rig_dir(&self.dir);
        }
    }
}

impl Daemon {
    async fn health_metrics(&self) -> Result<serde_json::Value, String> {
        let connection = SubcConnection::connect(&self.connection_file)
            .await
            .map_err(|error| format!("connect for health probe: {error}"))?;
        connection
            .supervisor_health_probe("broca")
            .await
            .map_err(|error| format!("health probe: {error}"))?
            .metrics
            .ok_or_else(|| "health probe omitted metrics".to_owned())
    }

    /// Print session creation timings to test stderr even when the test succeeds.
    fn print_session_open_timings(&self) {
        use std::io::BufRead;

        let directory = self.dir.join("runtime/data-home/cortexkit/broca/logs");
        let mut files: Vec<_> = std::fs::read_dir(directory)
            .into_iter()
            .flatten()
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .collect();
        files.sort();
        eprintln!("--- session open timings: {} ---", self.dir.display());
        let mut count = 0;
        for path in files {
            if let Ok(file) = std::fs::File::open(path) {
                for line in std::io::BufReader::new(file).lines().map_while(Result::ok) {
                    if line.contains("session open timing") {
                        eprintln!("{line}");
                        count += 1;
                    }
                }
            }
        }
        eprintln!("--- {count} session open timing rows ---");
    }

    /// Spawn subc-core with a TWO-module config: `broca` (the real module-serve binary,
    /// pointed at aimock for its provider + fake-aft for tools) and `aft` (the stub). Returns
    /// None when a required binary is absent (skip locally / panic in CI).
    async fn start(tag: &str, aimock_base_url: &str) -> Option<Daemon> {
        Self::start_with_env(tag, aimock_base_url, &[], &[]).await
    }

    /// Like [`start`](Self::start) but with extra env vars for the fake-aft stub.
    async fn start_with_aft_env(
        tag: &str,
        aimock_base_url: &str,
        aft_env: &[(&str, &str)],
    ) -> Option<Daemon> {
        Self::start_with_env(tag, aimock_base_url, &[], aft_env).await
    }

    /// Boot the real broca module with dependency-related environment overrides.
    async fn start_with_broca_env(
        tag: &str,
        aimock_base_url: &str,
        broca_env: &[(&str, &str)],
    ) -> Option<Daemon> {
        Self::start_with_env(tag, aimock_base_url, broca_env, &[]).await
    }

    async fn start_with_env(
        tag: &str,
        aimock_base_url: &str,
        broca_env: &[(&str, &str)],
        aft_env: &[(&str, &str)],
    ) -> Option<Daemon> {
        Self::start_with_env_and_aft_modules(
            tag,
            aimock_base_url,
            broca_env,
            aft_env,
            &[],
            None,
            None,
            ModelList::Verified,
        )
        .await
    }

    /// Boot a rig that is there to show broca without a model list and without a trust record.
    async fn start_without_model_list(tag: &str) -> Option<Daemon> {
        Self::start_with_env_and_aft_modules(tag, "", &[], &[], &[], None, None, ModelList::None)
            .await
    }

    /// Boot the same real daemon rig with one fake-aft process per test session. The stub's
    /// canned result is process-scoped, so separate provider modules let the test keep the tool
    /// name identical while assigning a distinct result to each session through `Tool.module`.
    async fn start_with_aft_modules(
        tag: &str,
        aimock_base_url: &str,
        aft_modules: &[(&str, &str)],
    ) -> Option<Daemon> {
        Self::start_with_env_and_aft_modules(
            tag,
            aimock_base_url,
            &[],
            &[],
            aft_modules,
            None,
            None,
            ModelList::Verified,
        )
        .await
    }

    /// Boot the rig with a real credentials vault holding one DEAD credential.
    ///
    /// Seeds offline, before the supervisor starts, because the vault takes a single-writer
    /// lease once its daemon is up and refuses an offline write then. The seed ORDER is
    /// load-bearing: `invalidate` is a compound OPERATOR verb that also revokes existing
    /// handles, so minting first leaves a REVOKED handle -- a state production never reaches,
    /// since a consumer reporting a dead token is not authority to destroy grants. Minting
    /// after invalidate lands on production's shape (dead credential, live handle), because
    /// nothing refuses minting for a dead credential and the compound verb has no handle to
    /// revoke yet.
    async fn start_with_dead_vault_credential(tag: &str, credential_id: &str) -> Option<Daemon> {
        Self::start_with_vault(tag, credential_id, VaultSeedOrder::InvalidateThenMint, None).await
    }

    /// Boot the rig with a real credentials vault holding one LIVE credential, with
    /// `atomic-chat` traffic sent to the aimock at `aimock_base_url`.
    async fn start_with_live_vault_credential(
        tag: &str,
        credential_id: &str,
        aimock_base_url: &str,
    ) -> Option<Daemon> {
        Self::start_with_vault(
            tag,
            credential_id,
            VaultSeedOrder::PutThenMint,
            Some(ProviderRoute::AtomicChat(aimock_base_url)),
        )
        .await
    }

    async fn start_with_live_vault_credential_and_provider_override(
        tag: &str,
        credential_id: &str,
        provider_base_url: &str,
    ) -> Option<Daemon> {
        Self::start_with_vault(
            tag,
            credential_id,
            VaultSeedOrder::PutThenMint,
            Some(ProviderRoute::MetaCapture(provider_base_url)),
        )
        .await
    }

    async fn start_with_vault(
        tag: &str,
        credential_id: &str,
        order: VaultSeedOrder,
        provider_route: Option<ProviderRoute<'_>>,
    ) -> Option<Daemon> {
        let claustrum = claustrum_bin();
        let ck_auth = ck_auth_bin();
        if !claustrum.exists() || !ck_auth.exists() {
            let missing = if claustrum.exists() {
                ck_auth
            } else {
                claustrum
            };
            // Deliberately NOT folded into `subc_required()`, which CI sets on every run. The
            // vault lives in a third sibling repository that CI does not check out or build, so
            // requiring it there fails every CI run on a binary it was never going to have. Same
            // exemption the live-provider suites get: a run that CANNOT obtain a dependency must
            // skip, and only a run that can should be held to it.
            // Non-EMPTY, not merely present. A workflow that sets this per-platform writes an
            // empty string on the platforms it means to exclude, and an `is_some()` check reads
            // that as "required" -- turning a deliberate exclusion into a panic on exactly the
            // leg that was opted out.
            if std::env::var("BROCA_REQUIRE_VAULT").is_ok_and(|v| !v.is_empty()) {
                panic!(
                    "single_turn_module_e2e: the credentials vault is missing at {missing:?}, \
                     but this run is REQUIRED by BROCA_REQUIRE_VAULT. Build it in the MAIN \
                     checkout (cd <cortexkit>/claustrum && cargo build --release), then point \
                     this run at it with CK_CLAUSTRUM_BIN and CK_AUTH_BIN. A relative sibling \
                     path does not resolve from a git worktree, which is where this most \
                     often fires."
                );
            }
            eprintln!(
                "SKIP single_turn_module_e2e: vault binary missing at {missing:?}. This reports \
                 `ok` -- set BROCA_REQUIRE_VAULT=1 to make it a failure instead."
            );
            return None;
        }
        Self::start_with_env_and_aft_modules(
            tag,
            "",
            &[],
            &[],
            &[],
            Some(VaultSeed {
                credential_id: credential_id.to_string(),
                order,
            }),
            provider_route,
            ModelList::Verified,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_with_env_and_aft_modules(
        tag: &str,
        aimock_base_url: &str,
        broca_env: &[(&str, &str)],
        aft_env: &[(&str, &str)],
        aft_modules: &[(&str, &str)],
        vault_seed: Option<VaultSeed>,
        provider_route: Option<ProviderRoute<'_>>,
        model_list: ModelList,
    ) -> Option<Daemon> {
        // A test process running under subc supervision inherits that daemon's
        // attestation env (SUBC_MODULE_ID / SUBC_LAUNCH_NONCE); presenting it to THIS
        // rig's fresh daemon fails route opens with `bad_consumer_identity`. Scrub once
        // so the test's clients stay Direct. The supervised modules the rig daemon
        // spawns get their own correct attestation from that daemon, unaffected.
        static SCRUB_ATTESTATION: std::sync::Once = std::sync::Once::new();
        SCRUB_ATTESTATION.call_once(|| {
            std::env::remove_var("SUBC_MODULE_ID");
            std::env::remove_var("SUBC_LAUNCH_NONCE");
        });
        let subc_core = resolve_required("ck-subc", "SUBC_CORE_BIN")?;
        let fake_aft = resolve_required("fake-aft-stub", "FAKE_AFT_STUB_BIN")?;
        let module_serve = module_serve_bin();
        assert!(
            module_serve.exists(),
            "broca-module-serve binary missing at {module_serve:?} (cargo should have built it)"
        );
        let vault_binaries = if vault_seed.is_some() {
            let claustrum = claustrum_bin();
            let ck_auth = ck_auth_bin();
            if !claustrum.exists() || !ck_auth.exists() {
                if subc_required() || vault_required() {
                    panic!(
                        "single_turn_module_e2e: required vault binaries are missing: \
                         ck-claustrum={claustrum:?}, ck-auth={ck_auth:?}"
                    );
                }
                eprintln!(
                    "SKIP single_turn_module_e2e: real vault binaries are missing: \
                     ck-claustrum={claustrum:?}, ck-auth={ck_auth:?}"
                );
                return None;
            }
            Some(broca_test_support::ckdev_binary_pair(
                &claustrum,
                &ck_auth,
                broca_test_support::scratch_root(),
            ))
        } else {
            None
        };

        let dir = broca_test_support::scratch_root()
            .join(format!("broca-mod-rig-{}-{tag}", std::process::id()));
        broca_test_support::remove_rig_dir(&dir);
        let config_home = dir.join("config");
        let runtime_dir = dir.join("runtime");
        let config_path = config_home.join("cortexkit").join("subc.jsonc");
        setup(
            "create subc config dir",
            std::fs::create_dir_all(config_path.parent().unwrap()).ok(),
        )?;
        setup(
            "create runtime dir",
            std::fs::create_dir_all(&runtime_dir).ok(),
        )?;
        // Seed a last-known-good catalog. Since the fusiform cutover the module carries no
        // compiled-in catalog, so with no fusiform module beside it every model resolution
        // refuses -- correctly, but it takes the rig's credential arms down with it, and the
        // refusal surfaces as a send error rather than anything naming a catalog.
        //
        // Seeding the LKG rather than faking a fusiform module keeps the rig on a path
        // production actually takes (a cold start with fusiform unreachable serves from this
        // same file) instead of inventing a test-only bypass around the refusal.
        // Seeded ONLY for the credential arms, which is what `vault_seed` marks: those drive a
        // real model resolution to reach the vault, and since the fusiform cutover the module
        // carries no compiled-in catalog, so with no fusiform module beside it every resolution
        // refuses and the arm dies before it tests anything.
        //
        // The other rigs get a minimal list with their trust record below, except the health arm.
        // It asserts the opposite state -- that a rig with NEITHER fusiform NOR an LKG reports
        // both sources missing -- so it starts with `ModelList::None`. Seeding an LKG rather than faking a fusiform module keeps the rig on a path
        // production takes: a cold start with fusiform unreachable serves from this same file.
        //
        // The state root is the `broca-state` directory this rig names in the module's
        // BROCA_STATE_ROOT below, not the connection file's own directory. The module names the
        // full path in its refusal, which is the only reason this landed on the second try
        // rather than the tenth.
        if vault_seed.is_some() {
            let lkg_dir = runtime_dir.join("broca-state").join("catalog");
            setup("create catalog dir", std::fs::create_dir_all(&lkg_dir).ok())?;
            let mut lkg: serde_json::Value =
                serde_json::from_str(include_str!("../fixtures/fusiform-lkg-minimal.json"))
                    .expect("the checked-in minimal fusiform LKG is valid JSON");
            if matches!(provider_route, Some(ProviderRoute::AtomicChat(_))) {
                // This synthetic Chat route keeps the original loopback root as its published
                // endpoint; ProviderRoute::AtomicChat must override it with aimock's own address.
                // BROCA_PROVIDER_BASE_URL stays unset because that mock override skips credential
                // resolution and would make the credential-cache proof vacuous.
                lkg["models"]["atomic-chat/cache-eviction-probe"] = json!({
                    "capability.attachment": false,
                    "capability.reasoning": false,
                    "capability.tool_call": false,
                    "wire.npm": {"value":"@ai-sdk/openai-compatible", "from":"fixture"},
                    "wire.api": {"value":"http://127.0.0.1:1337/v1", "from":"fixture"},
                    "existence": "present",
                    "limit.context": 8192
                });
            }
            if matches!(provider_route, Some(ProviderRoute::MetaCapture(_))) {
                lkg["models"]["meta/muse-spark-1.1"] = json!({
                    "capability.attachment": false,
                    "capability.reasoning": true,
                    "capability.tool_call": true,
                    "existence": "present",
                    "limit.context": 1048576
                });
                lkg["models"]["anthropic/claude-opus-4-8"] = json!({
                    "capability.attachment": true,
                    "capability.reasoning": true,
                    "capability.tool_call": true,
                    "existence": "present",
                    "limit.context": 200000,
                    "limit.output": 32000
                });
            }
            // Real model routing comes from the same captured fact plane as the other daemon rigs.
            // The synthetic cache probe above declares its transport explicitly instead.
            lkg = super::routing_fixture::with_served_routing(lkg);
            setup(
                "seed lkg catalog",
                std::fs::write(
                    lkg_dir.join("fusiform-lkg.json"),
                    serde_json::to_vec_pretty(&lkg).unwrap(),
                )
                .ok(),
            )?;
        }
        if model_list == ModelList::Verified {
            broca_test_support::save_verified_model_list(
                &runtime_dir.join("data-home"),
                &runtime_dir.join("broca-state"),
            );
        }
        let default_tool_module = aft_modules
            .first()
            .map(|(module_id, _)| *module_id)
            .unwrap_or("aft");

        // The module's state root is named explicitly and lives under the rig. Left unset, it
        // would default to the data home, which the daemon spawn below also pins into the rig;
        // naming it here keeps the session's log where the on-disk anti-false-green check
        // reads it back and where the catalog LKG above is seeded.
        let mut config = json!({
            "version": 1,
            "modules": {
                "broca": {
                    "program": module_serve.to_string_lossy(),
                    "args": [],
                    "env": {
                        "BROCA_STATE_ROOT": runtime_dir.join("broca-state").to_string_lossy(),
                        // Drive the provider through aimock (openai-compatible) — no creds.
                        "BROCA_PROVIDER_BASE_URL": aimock_base_url,
                        // Dispatch tools to the fake-aft stub.
                        "BROCA_TOOL_MODULE": default_tool_module,
                    },
                    "enabled": true,
                },
                "aft": {
                    "program": fake_aft.to_string_lossy(),
                    "args": [],
                    "env": {
                        "FAKE_AFT_MODULE_ID": "aft",
                        "FAKE_AFT_TOOLS": "get_time",
                        "FAKE_AFT_TOOLCALL_RESULT": "MADRID-12:00",
                    },
                    "enabled": true,
                }
            }
        });
        for (key, value) in broca_env {
            config["modules"]["broca"]["env"][*key] = json!(value);
        }
        let trace_session_open = cfg!(feature = "test-clock")
            && matches!(tag, "shared-tool-module" | "vault-provider-401");
        if trace_session_open {
            config["modules"]["broca"]["env"]["BROCA_TEST_SESSION_OPEN_TIMINGS"] = json!("1");
        }
        // No deployment-key vault here: sessions are stored plain. A provider route adds its
        // URL overrides to the same file.
        let mut broca_config = super::stored_log::plain_storage();
        broca_config["account_selection"] = super::first_offer_routing::broca_config();
        if let Some(route) = provider_route {
            let providers = match route {
                // Anthropic points at the same capture host; its family appends
                // `/v1/messages` itself, so it takes the host without the `/v1` suffix.
                ProviderRoute::MetaCapture(base_url) => json!({
                    "meta": {"base_url": base_url},
                    "anthropic": {"base_url": base_url.trim_end_matches("/v1")}
                }),
                // The catalog base for this OpenAI-Chat provider ends in `/v1`, and aimock
                // serves `/v1/chat/completions`, so the override keeps that suffix.
                ProviderRoute::AtomicChat(aimock_base_url) => json!({
                    "atomic-chat": {"base_url": format!("{aimock_base_url}/v1")}
                }),
            };
            broca_config["providers"] = providers;
        }
        let broca_config_path = dir.join("broca.jsonc");
        setup(
            "write broca config",
            std::fs::write(
                &broca_config_path,
                serde_json::to_vec(&broca_config).unwrap(),
            )
            .ok(),
        )?;
        config["modules"]["broca"]["env"]["BROCA_CONFIG_PATH"] =
            json!(broca_config_path.to_string_lossy());
        if aft_modules.is_empty() {
            for (key, value) in aft_env {
                config["modules"]["aft"]["env"][*key] = json!(value);
            }
        } else {
            config["modules"].as_object_mut().unwrap().remove("aft");
            for &(module_id, result) in aft_modules {
                config["modules"][module_id] = json!({
                    "program": fake_aft.to_string_lossy(),
                    "args": [],
                    "env": {
                        "FAKE_AFT_MODULE_ID": module_id,
                        "FAKE_AFT_TOOLS": "get_time",
                        "FAKE_AFT_TOOLCALL_RESULT": result,
                    },
                    "enabled": true,
                });
            }
        }
        if vault_seed.is_some() {
            // Point BROCA_AUTH_METHODS_PATH at an explicit file so developer settings cannot
            // leak into the rig. The Meta capture case declares its OAuth method here; other
            // vault cases declare no overrides and use the API-key fallback. The file must
            // exist: an explicitly named missing file is refused so a typo cannot start
            // cleanly and route every provider to API keys. The rig writes an isolated file
            // containing only the defaults the test intends to exercise.
            let method_defaults = if matches!(provider_route, Some(ProviderRoute::MetaCapture(_))) {
                json!({"defaults": {"meta": "oauth", "anthropic": "oauth"}})
            } else {
                json!({"defaults": {}})
            };
            let methods_path = dir.join("auth-methods.json");
            setup(
                "write isolated auth-methods",
                std::fs::write(&methods_path, serde_json::to_vec(&method_defaults).unwrap()).ok(),
            )?;
            config["modules"]["broca"]["env"]["BROCA_AUTH_METHODS_PATH"] =
                json!(methods_path.to_string_lossy());
        }
        // Seed the vault and declare its module BEFORE the supervisor starts: the vault holds a
        // single-writer lease once its daemon is up, and `reserved` is required because the
        // module echoes the launch nonce to prove it is the process the supervisor spawned.
        let mut vault_probe_handle = None;
        if let Some(seed) = vault_seed.as_ref() {
            let (vault_binary, ck_auth_binary) = vault_binaries.as_ref()?;
            let data_home = dir.join("vault-data");
            // subc resolves module storage to <data_home>/cortexkit/<module_id>. Seeding
            // anywhere else yields a vault the daemon cannot see, which presents as a broken
            // module rather than a misplaced file.
            let vault_dir = data_home.join("cortexkit").join("claustrum");
            // Outside the data dir: the vault's resolver rejects a master key stored beside the
            // ciphertext it protects.
            let key_path = dir.join("vault-master.key");
            setup(
                "create vault data dir",
                std::fs::create_dir_all(&vault_dir).ok(),
            )?;
            vault_probe_handle = Some(setup(
                "seed the vault credential",
                seed_vault_credential(&vault_dir, &key_path, ck_auth_binary, seed),
            )?);

            config["storage"] =
                json!({ "backend": "sqlite", "data_home": data_home.to_string_lossy() });
            let vault_program = {
                #[cfg(unix)]
                {
                    if seed.order == VaultSeedOrder::PutThenMint {
                        // The cache arm must keep claustrum unavailable after killing it, while
                        // leaving broca alive. This wrapper starts the real binary normally, then
                        // makes supervisor respawns exit before registration once the test writes
                        // the sentinel. It avoids racing a newly registered vault between kill polls.
                        let wrapper = dir.join("claustrum-test-wrapper.sh");
                        setup(
                            "write claustrum outage wrapper",
                            std::fs::write(
                                &wrapper,
                                "#!/bin/sh\nif [ -e \"$CK_TEST_VAULT_DISABLED\" ]; then\n  exit 75\nfi\necho $$ > \"$CK_TEST_VAULT_PID_PATH\"\nexec \"$CK_REAL_CLAUSTRUM_BIN\" \"$@\"\n",
                            )
                            .ok(),
                        )?;
                        use std::os::unix::fs::PermissionsExt;
                        setup(
                            "make claustrum outage wrapper executable",
                            std::fs::set_permissions(
                                &wrapper,
                                std::fs::Permissions::from_mode(0o700),
                            )
                            .ok(),
                        )?;
                        wrapper
                    } else {
                        vault_binary.clone()
                    }
                }
                #[cfg(not(unix))]
                {
                    vault_binary.clone()
                }
            };
            config["modules"]["claustrum"] = json!({
                "program": vault_program.to_string_lossy(),
                "args": [],
                "reserved": true,
                "env": {
                    "CK_MASTER_KEY_PATH": key_path.to_string_lossy(),
                    "CK_REAL_CLAUSTRUM_BIN": vault_binary.to_string_lossy(),
                    "CK_TEST_VAULT_DISABLED": dir.join("vault-disabled").to_string_lossy(),
                    "CK_TEST_VAULT_PID_PATH": dir.join("vault.pid").to_string_lossy(),
                },
                "enabled": true,
            });
            config["modules"]["broca"]["env"]["BROCA_CREDENTIAL_VAULT_MODULE_ID"] =
                json!("claustrum");
        }
        setup(
            "write subc config",
            std::fs::write(&config_path, serde_json::to_string_pretty(&config).unwrap()).ok(),
        )?;

        let connection_file = runtime_dir.join("subc-connection.json");
        let child = broca_test_support::retry_executable_file_busy(|| {
            broca_test_support::tokio_rig_command(&subc_core, &dir, "daemon")?
                // The daemon derives its per-module capture directory from the DATA home
                // (`<data-home>/cortexkit/run/logs/<module_id>.stderr.log`), not from
                // XDG_RUNTIME_DIR. A rig that leaves it unset appends its own "broca" module's
                // stderr into the OPERATOR'S production capture file, where placement gates read
                // seal-line counts. Pinning it under the rig keeps the count about production.
                .env("XDG_CONFIG_HOME", &config_home)
                .env("XDG_RUNTIME_DIR", &runtime_dir)
                .env("XDG_DATA_HOME", runtime_dir.join("data-home"))
                // The broca module is given its own BROCA_STATE_ROOT in the config above; dropping
                // any inherited copy keeps every other module the daemon spawns off it as well.
                .env_remove("BROCA_STATE_ROOT")
                .env("SUBC_PORT", "0")
                .kill_on_drop(true)
                .spawn()
        })
        .expect("spawn subc-core");
        let mut child = broca_test_support::RigChild::new(child, &dir, "daemon");
        broca_test_support::wait_for_daemon_ready(
            &mut child,
            &connection_file,
            &dir,
            &runtime_dir.join("data-home"),
            SubcConnection::connect,
        )
        .await;

        // broca asks routing for every run's account, so the stand-in is up before any send.
        let routing = super::first_offer_routing::serve(&connection_file).await;
        let mut daemon = Daemon {
            child: RefCell::new(child),
            dir,
            connection_file,
            vault_probe_handle,
            routing,
            trace_session_open,
        };
        // Wait until the broca MODULE is actually LIVE (registered + bindable), not just
        // until subc is up. A supervised module spawns + HELLO-registers ASYNCHRONOUSLY after
        // the daemon binds, so a client that races in sees `state=running, live=false` and its
        // route.open is rejected `target_unavailable`. The orchestrator waits for readiness
        // before driving the client (the same discipline cortexkit-e2e uses for aft). A module
        // that never goes live is a real failure once the bins are present — fail loud in CI.
        if !daemon.wait_for_module_live("broca").await {
            let msg = daemon.readiness_diagnosis("broca");
            let msg = msg.as_str();
            if subc_required() {
                let why = required_because().unwrap_or("unknown");
                panic!("single_turn_module_e2e: {msg} (bins present, REQUIRED by {why})");
            }
            eprintln!(
                "SKIP: {msg}. This reports `ok` -- set BROCA_REQUIRE_SUBC=1 to make it a \
                 failure instead."
            );
            return None;
        }
        Some(daemon)
    }

    /// How long a supervised module gets to register and become bindable. Named because the
    /// diagnosis message quotes it: a reader who sees "never became live within 15s" can weigh
    /// that against what the host was doing, which a bare timeout denies them.
    const READINESS_TIMEOUT_SECS: u64 = 15;

    /// Name which process failed when a module never becomes live.
    ///
    /// The authenticated connection above proves the supervisor is alive; it proves nothing about
    /// the supervised child, and both read as "the daemon" to whoever is looking at the
    /// failure. A module dying at boot (an unwritable state root, say) leaves a live supervisor
    /// publishing its file, so the bare message sent an investigation at the harness while the
    /// module was the thing that died.
    fn readiness_diagnosis(&mut self, module_id: &str) -> String {
        match self.child.borrow_mut().try_wait() {
            // The supervisor itself exited: the harness or its config is the suspect, and the
            // module may never have been spawned at all.
            Ok(Some(status)) => format!(
                "the subc supervisor exited ({status}) before module '{module_id}' became live"
            ),
            // Supervisor alive, module absent. Four causes share this arm and it cannot
            // separate them, so it must not pretend to: the module failed to boot, booted and
            // failed to register, registered and never became bindable, OR WAS STILL STARTING
            // WHEN THE DEADLINE EXPIRED. The last one is not hypothetical -- on a shared host
            // under a fleet-wide compile load this arm fires against unmodified master, so a
            // message naming only the first three sends the reader to bisect a diff that is
            // not involved.
            Ok(None) => format!(
                "module '{module_id}' never became live within {}s while \
                 the subc supervisor stayed up (it failed to boot, failed to register, never \
                 became bindable, or was still starting when the deadline expired -- check host \
                 load before suspecting the diff)",
                Self::READINESS_TIMEOUT_SECS
            ),
            Err(e) => format!(
                "module '{module_id}' never became live and the supervisor's state is unreadable \
                 ({e})"
            ),
        }
    }

    /// Poll until `module_id`'s management surface is bindable (a `route.open` succeeds),
    /// proving the module finished registering. Opens a throwaway consumer connection, tries
    /// the bind on a dummy session, and closes it. Returns false if it never becomes live.
    async fn wait_for_module_live(&self, module_id: &str) -> bool {
        let probe_session = broca_protocol::BindIdentity::new(&self.dir, "probe", "readiness");
        let deadline = Instant::now() + Duration::from_secs(Self::READINESS_TIMEOUT_SECS);
        loop {
            if let Ok(conn) = broca_subc::SubcConnection::connect(&self.connection_file).await {
                if conn
                    .route_open_management(module_id, &probe_session)
                    .await
                    .is_ok()
                {
                    return true; // the module is live + bindable
                }
            }
            if Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn broca_health(&self) -> broca_subc::ModuleHealthSnapshot {
        let conn = broca_subc::SubcConnection::connect(&self.connection_file)
            .await
            .expect("connect health probe consumer");
        conn.supervisor_health_probe("broca")
            .await
            .expect("probe broca health")
    }

    fn ck_auth_command(&self) -> std::process::Command {
        let mut command =
            broca_test_support::ckdev_command(ck_auth_bin(), broca_test_support::scratch_root());
        command
            .arg("--data-dir")
            .arg(
                self.dir
                    .join("vault-data")
                    .join("cortexkit")
                    .join("claustrum"),
            )
            .arg("--key-path")
            .arg(self.dir.join("vault-master.key"))
            .arg("--subc")
            .arg(&self.connection_file);
        command
    }

    /// Return a seeded credential to active, the way a re-login does.
    ///
    /// Commits THROUGH the running vault module (`--subc`) rather than offline: the vault holds
    /// a single-writer lease while its daemon is up, so the offline path is refused outright.
    /// That is also how a real re-login writes, so the resume under test is reached the way
    /// production reaches it. A failed repair is asserted here rather than left to surface
    /// later as a resume that did not happen.
    fn repair_vault_credential(&self, credential_id: &str) {
        let payload = self.dir.join("repaired.payload");
        std::fs::write(&payload, "sk-repaired").expect("write the repaired credential's payload");
        let out = broca_test_support::retry_executable_file_busy(|| {
            self.ck_auth_command()
                .args(["put", "--id", credential_id, "--payload-file"])
                .arg(&payload)
                .arg("--replace")
                // The repaired key keeps naming its provider, so routing is still offered it.
                .args([
                    "--provider-id",
                    credential_id.split(':').nth(1).unwrap_or_default(),
                ])
                .output()
        })
        .expect("run ck-auth put --replace");
        assert!(
            out.status.success(),
            "ck-auth could not restore {credential_id} to active: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    /// Wait until the running vault has applied the provider-auth-failure report.
    ///
    /// The cache eviction happens before that report is sent, so this vault-side state change is
    /// also a barrier proving the first run completed its post-run credential handling before the
    /// test removes vault connectivity.
    async fn wait_for_vault_needs_reauth(&self) -> bool {
        broca_test_support::wait_until("vault applies provider auth failure", || async {
            let output = broca_test_support::retry_executable_file_busy(|| {
                self.ck_auth_command().arg("status").output()
            });
            match output {
                Ok(output) => {
                    let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
                    text.push_str(&String::from_utf8_lossy(&output.stderr));
                    if output.status.success() && text.contains("needs_reauth") {
                        Ok(true)
                    } else {
                        Err(format!("auth status={}, output={text}", output.status))
                    }
                }
                Err(error) => Err(format!("auth status probe: {error}")),
            }
        })
        .await
    }

    #[cfg(unix)]
    async fn make_vault_unavailable(&self) -> bool {
        if std::fs::write(self.dir.join("vault-disabled"), b"disabled").is_err() {
            return false;
        }
        let pid = std::fs::read_to_string(self.dir.join("vault.pid"))
            .expect("the live vault wrapper must publish its PID")
            .trim()
            .parse::<i32>()
            .expect("vault PID must be numeric");
        assert!(pid > 1, "vault PID must identify a child process");
        // The wrapper execs the vault. Signal its published PID rather than
        // depending on a process listing's executable name and parent matching.
        unsafe { libc::kill(pid, libc::SIGKILL) == 0 }
    }

    #[cfg(windows)]
    async fn make_vault_unavailable(&self) -> bool {
        // The control pipe's acknowledged disable keeps only the vault down; broca's
        // process-local credential cache must survive the outage.
        let consumer = subc_client_rs::SubcConsumer::connect_local(
            &self.connection_file,
            subc_client_rs::ConsumerOptions {
                call_timeout: broca_test_support::EVENT_HANG_GUARD,
                ..Default::default()
            },
        )
        .await
        .expect("connect to the rig daemon's control pipe");
        let ack = consumer
            .supervisor_set_enabled("claustrum", false)
            .await
            .expect("disable the vault without restarting broca");
        ack.module_id == "claustrum" && ack.applied
    }

    /// The state root the rig gives the module (its BROCA_STATE_ROOT).
    fn broca_state_root(&self) -> PathBuf {
        self.connection_file.parent().unwrap().join("broca-state")
    }
}

/// Unwrap a rig SETUP step, refusing to continue silently when the run is required.
///
/// A bare `?` on a fallible setup call ends the arm with no output at all, and -- worse -- it
/// exits before any guard is consulted, so `BROCA_REQUIRE_SUBC=1` cannot turn it into a
/// failure. That combination produces a green run on every platform that tested nothing and
/// said nothing, which is strictly worse than having no guard, because the guard's existence
/// is what makes the result feel accounted for.
///
/// Required runs panic naming the step and the trigger. Optional runs still return `None`, so
/// a developer without the sibling binaries keeps a clean skip.
fn setup<T>(what: &str, result: Option<T>) -> Option<T> {
    if result.is_none() {
        if let Some(why) = required_because() {
            panic!(
                "single_turn_module_e2e: rig setup failed at '{what}', and this run is REQUIRED \
                 by {why}. The arm would otherwise end here silently and report ok."
            );
        }
        eprintln!(
            "SKIP single_turn_module_e2e: rig setup failed at '{what}'. This reports `ok` -- set \
             BROCA_REQUIRE_SUBC=1 to make it a failure instead."
        );
    }
    result
}

fn resolve_required(name: &str, env_key: &str) -> Option<PathBuf> {
    let path = subc_bin(name, env_key);
    if path.exists() {
        return Some(path);
    }
    if subc_required() {
        panic!(
            "{name} is missing at {path:?}, but the real-subc module e2e is REQUIRED by {why}. \
             Build it: (cd ../subconscious && cargo build -p subc-core --bins).",
            why = required_because().unwrap_or("unknown")
        );
    }
    eprintln!(
        "SKIP single_turn_module_e2e: {name} missing at {path:?}. This reports `ok` -- set \
         BROCA_REQUIRE_SUBC=1 to make it a failure instead."
    );
    None
}

/// A captured broca-session run: its greppable stdout lines + exit code.
impl ClientRun {
    fn saw(&self, marker: &str) -> bool {
        self.lines.iter().any(|l| l.contains(marker))
    }
}

/// A per-session model/tool identity used by the mixed-family test. The model ids are catalog
/// ids, so the real module chooses the wire family instead of the test constructing providers.
///
/// Each session names its own tool module, which is what lets every session have a distinct
/// tool-result sentinel: the stub serves one fixed result per process. That is a real routing
/// path -- a caller pinning a tool to a module -- but it is not the deployed shape, where the
/// tool module is unset and every session shares the default. Sharing one module is the
/// stronger test of the route map and the dispatch fence, since separate modules keep sessions
/// apart even under a map keyed without a session identity. The sibling test below covers it,
/// trading distinct tool results for shared-module contention.
struct MixedSlot {
    label: &'static str,
    session: String,
    model: &'static str,
    aft_module: String,
    prompt: String,
    tool_result: String,
    final_text: String,
}

impl MixedSlot {
    fn new(label: &'static str, session_index: usize, model: &'static str) -> Self {
        MixedSlot {
            label,
            session: format!("mixed-{session_index}"),
            model,
            aft_module: format!("aft-{session_index}"),
            prompt: format!("Run the coordinator isolation probe for {label}-{session_index}."),
            tool_result: format!("TOOL-SENTINEL-{label}-{session_index}"),
            final_text: format!("FINAL-SENTINEL-{label}-{session_index}"),
        }
    }

    fn tools_json(&self) -> String {
        json!([{
            "name": "get_time",
            "description": "Get the current time in a timezone.",
            "input_schema": {
                "type": "object",
                "properties": { "timezone": { "type": "string" } }
            },
            "module": self.aft_module.as_str(),
        }])
        .to_string()
    }
}

/// Aimock routes the first and second model requests by the unique user prompt. This keeps one
/// server shared by every family while giving each session a distinct final response.
fn mixed_family_fixtures(slots: &[MixedSlot]) -> String {
    let fixtures = slots
        .iter()
        .flat_map(|slot| {
            [
                json!({
                    "match": { "userMessage": slot.prompt.as_str(), "hasToolResult": false },
                    // Hold the first model response briefly so the five admission barriers can
                    // all be observed before any tool turn and final response can finish. The
                    // test asserts only that barrier, never relative session timing.
                    "latency": 1000,
                    "response": {
                        "toolCalls": [{
                            "name": "get_time",
                            "arguments": { "timezone": slot.label }
                        }]
                    }
                }),
                json!({
                    "match": { "userMessage": slot.prompt.as_str(), "hasToolResult": true },
                    "response": { "content": slot.final_text.as_str() }
                }),
            ]
        })
        .collect::<Vec<_>>();
    json!({ "fixtures": fixtures }).to_string()
}

/// Observed client markers for the required admission barrier: no run may finish until every
/// client has reported an active send. This checks overlap without imposing timing/order between
/// the sessions themselves.
///
/// The expected count is supplied at construction rather than written in, because this assertion
/// weakens quietly if the two drift: with a count below the number of sessions, the barrier stops
/// flagging once that many are admitted, and the remaining sessions are free to finish early
/// without the probe noticing. Deriving it from the slot list keeps the two in step.
struct ConcurrencyProbe {
    expected: usize,
    admitted: AtomicUsize,
    finished: AtomicUsize,
    finished_before_all_admitted: AtomicBool,
}

impl ConcurrencyProbe {
    fn new(expected: usize) -> Self {
        Self {
            expected,
            admitted: AtomicUsize::new(0),
            finished: AtomicUsize::new(0),
            finished_before_all_admitted: AtomicBool::new(false),
        }
    }

    fn observe(&self, line: &str) {
        if line.contains("SEND state=active") {
            self.admitted.fetch_add(1, Ordering::SeqCst);
        }
        if line.contains("RUN_FINISHED") {
            if self.admitted.load(Ordering::SeqCst) < self.expected {
                self.finished_before_all_admitted
                    .store(true, Ordering::SeqCst);
            }
            self.finished.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// Run the broca-session client binary to completion against the daemon.
/// Poll a module's session store until every marker appears in one file, or time out.
///
/// The durable record is the barrier rather than a wire line: a client can report a state the
/// session has not yet stored, and a test that proceeds on the report races the write it
/// actually depends on.
async fn wait_for_stored(
    daemon: &Daemon,
    session: &str,
    what: &str,
    holds: impl Fn(&[Record]) -> bool,
) -> bool {
    let state_root = daemon.broca_state_root();
    let identity = client_identity(session);
    broca_test_support::wait_until(what, || async {
        let records = super::stored_log::stored_records(&state_root, &identity).await;
        holds(&records)
            .then_some(true)
            .ok_or_else(|| format!("{session}'s stored records: {records:?}"))
    })
    .await
}

/// The identity `run_client` binds `session` under: the client's own `broca` harness, which the
/// daemon keys under the unscoped root, since the client's route carries no scope.
fn client_identity(session: &str) -> BindIdentity {
    BindIdentity::new(
        broca_protocol::session::UNSCOPED_SESSION_ROOT,
        "broca",
        session,
    )
}

/// `session`'s stored records, as `run_client` bound it. Empty while it stored nothing.
async fn stored_session(daemon: &Daemon, session: &str) -> Vec<Record> {
    super::stored_log::stored_records(&daemon.broca_state_root(), &client_identity(session)).await
}

/// Whether `records` hold a pause for re-authentication.
fn paused_for_sign_in(records: &[Record]) -> bool {
    records.iter().any(|record| {
        matches!(record, Record::Pause(pause) if matches!(pause.reason, PauseReason::AuthRequired))
    })
}

async fn run_client(
    daemon: &Daemon,
    project_root: &Path,
    session: &str,
    args: &[&str],
) -> ClientRun {
    run_client_with_probe(daemon, project_root, session, args, None).await
}

/// [`run_client`] for the first send on a rig with a live vault. Broca loads the vault's
/// credential listing on the first send that needs it, and refuses that send with the contract's
/// retryable `transient` until the listing arrives; a refused send starts no run, so a client
/// sends it again, as core does. A send that started is returned as it finished.
async fn run_client_when_listed(
    daemon: &Daemon,
    project_root: &Path,
    session: &str,
    args: &[&str],
) -> ClientRun {
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let run = run_client(daemon, project_root, session, args).await;
        let unlisted =
            run.saw("vault credential listing has not loaded yet") && !run.saw("SEND state=active");
        if !unlisted || std::time::Instant::now() >= deadline {
            return run;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Run one `broca-session` command and return its raw stdout and stderr, for byte comparisons.
async fn run_client_output(
    daemon: &Daemon,
    project_root: &Path,
    session: &str,
    args: &[&str],
) -> std::process::Output {
    let mut command = Command::new(broca_session_bin());
    command
        .arg("--subc")
        .arg(&daemon.connection_file)
        .arg("--project-root")
        .arg(project_root)
        .arg("--session")
        .arg(session)
        .args(args)
        .kill_on_drop(true);
    timeout(CLIENT_DEADLINE, command.output())
        .await
        .expect("raw broca-session request deadline")
        .expect("run broca-session")
}

/// Observe admission/finish markers as they arrive, rather than inferring concurrency
/// from how quickly client processes exit. All clients share the same deadline evidence.
async fn run_client_with_probe(
    daemon: &Daemon,
    project_root: &Path,
    session: &str,
    args: &[&str],
    probe: Option<std::sync::Arc<ConcurrencyProbe>>,
) -> ClientRun {
    let mut command = Command::new(broca_session_bin());
    command
        .arg("--subc")
        .arg(&daemon.connection_file)
        .arg("--project-root")
        .arg(project_root)
        .arg("--session")
        .arg(session);
    session_client::client_args(&mut command, args);
    session_client::run_with_deadline(
        &mut command,
        CLIENT_DEADLINE,
        |line| {
            if let Some(probe) = probe.as_ref() {
                probe.observe(line);
            }
        },
        || session_client::daemon_diagnostics(&daemon.dir, session, &mut daemon.child.borrow_mut()),
    )
    .await
    .unwrap_or_else(|diagnostics| panic!("client deadline expired\n{diagnostics}"))
}

async fn run_mixed_client(
    daemon: &Daemon,
    project_root: &Path,
    slot: &MixedSlot,
    probe: Arc<ConcurrencyProbe>,
) -> ClientRun {
    let tools = slot.tools_json();
    let args = [
        "run",
        "--prompt",
        slot.prompt.as_str(),
        "--model",
        slot.model,
        "--tools",
        tools.as_str(),
    ];
    run_client_with_probe(daemon, project_root, &slot.session, &args, Some(probe)).await
}

/// Like `run_mixed_client`, but the tool carries NO module hint, so dispatch falls to the
/// configured default and every session contends for the same target.
async fn run_shared_module_client(
    daemon: &Daemon,
    project_root: &Path,
    slot: &MixedSlot,
    probe: Arc<ConcurrencyProbe>,
) -> ClientRun {
    let tools = json!([{
        "name": "get_time",
        "description": "Get the current time in a timezone.",
        "input_schema": {
            "type": "object",
            "properties": { "timezone": { "type": "string" } }
        }
    }])
    .to_string();
    let args = [
        "run",
        "--prompt",
        slot.prompt.as_str(),
        "--model",
        slot.model,
        "--tools",
        tools.as_str(),
    ];
    run_client_with_probe(daemon, project_root, &slot.session, &args, Some(probe)).await
}

// ───────────────────────── the test ─────────────────────────

/// The model script: turn 1 calls `get_time`, turn 2 (after the tool result) answers.
const FIXTURES: &str = r#"{
  "fixtures": [
    { "match": { "hasToolResult": false },
      "response": { "toolCalls": [{ "name": "get_time", "arguments": { "timezone": "Europe/Madrid" } }] } },
    { "match": { "hasToolResult": true },
      "response": { "content": "The tool returned MADRID-12:00." } }
  ]
}"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn single_client_single_turn_through_the_real_module() {
    let Some(aimock) = AiMock::start("single-turn", FIXTURES).await else {
        return;
    };
    let Some(daemon) = Daemon::start("single-turn", &aimock.base_url).await else {
        return;
    };

    // A real project root for the session identity (subc canonicalizes it at route.open, so
    // it MUST exist on disk).
    let project_root = daemon.dir.join("project");
    std::fs::create_dir_all(&project_root).unwrap();
    let session = "s1";

    // The tool the turn may call (the model picks `get_time`).
    let tools = json!([{
        "name": "get_time",
        "description": "Get the current time in a timezone.",
        "input_schema": { "type": "object", "properties": { "timezone": { "type": "string" } } }
    }])
    .to_string();

    // Drive the COMBINED single-turn flow through the real module: subscribe → send → drain
    // the control stream to RUN_FINISHED.
    let run = run_client(
        &daemon,
        &project_root,
        session,
        &[
            "run",
            "--prompt",
            "What time is it in Madrid? Use the tool.",
            "--model",
            "mock/mock-model",
            "--tools",
            &tools,
        ],
    )
    .await;

    // ANTI-FALSE-GREEN 1: the WIRE events prove the full round-trip happened over the real
    // wire — the run started, the model called the tool, the tool result came back (through
    // real subc → fake-aft), and the run reached its terminal.
    assert!(run.saw("BOUND"), "client bound the management surface");
    assert!(
        run.saw("SEND state=active"),
        "the send started a run (not queued)"
    );
    assert!(run.saw("RUN_STARTED"), "the run's control stream started");
    assert!(
        run.saw("TOOL_CALL") && run.saw("name=get_time"),
        "the model called get_time over the wire"
    );
    assert!(
        run.saw("TOOL_RESULT") && run.saw("MADRID-12:00"),
        "the tool result (from fake-aft through real subc) streamed back"
    );
    assert!(
        run.saw("RUN_FINISHED") && run.saw("reason=Completed"),
        "the run reached a clean terminal"
    );
    assert_eq!(run.exit_code, 0, "a clean single-turn run exits 0");

    let run_id = run
        .lines
        .iter()
        .find(|line| line.starts_with("RUN_STARTED "))
        .and_then(|line| {
            line.split_whitespace()
                .find_map(|field| field.strip_prefix("run_id="))
        })
        .expect("the completed turn printed its run id")
        .to_owned();

    // Capture the module's response body through the transport's raw API, independently of the
    // CLI process. Comparing bytes rather than parsed JSON catches any output decoding or rewrite.
    let raw_conn = SubcConnection::connect(&daemon.connection_file)
        .await
        .expect("connect a raw response observer");
    let identity = BindIdentity::new(&project_root, "broca", session);
    let route = raw_conn
        .route_open_management("broca", &identity)
        .await
        .expect("open a raw response route");
    let result_request = serde_json::to_vec(&json!({
        "method": "run.result",
        "params": {"run_id": run_id},
    }))
    .unwrap();
    let expected_result = raw_conn
        .route_request_raw(&route, result_request)
        .await
        .expect("read raw run.result reply");
    let status_request = serde_json::to_vec(&json!({
        "method": "run.status",
        "params": {"run_id": run_id},
    }))
    .unwrap();
    let expected_status = raw_conn
        .route_request_raw(&route, status_request)
        .await
        .expect("read raw run.status reply");

    let raw_result = run_client_output(
        &daemon,
        &project_root,
        session,
        &["result", "--run-id", &run_id, "--raw"],
    )
    .await;
    assert_eq!(raw_result.status.code(), Some(0));
    assert_eq!(raw_result.stdout, expected_result);
    assert_eq!(
        raw_result.stderr,
        format!(
            "RAW bytes={} sha256={:x}\n",
            expected_result.len(),
            Sha256::digest(&expected_result)
        )
        .as_bytes()
    );

    let raw_status = run_client_output(
        &daemon,
        &project_root,
        session,
        &["status", "--run-id", &run_id, "--raw"],
    )
    .await;
    assert_eq!(raw_status.status.code(), Some(0));
    assert_eq!(raw_status.stdout, expected_status);
    assert_eq!(
        raw_status.stderr,
        format!(
            "RAW bytes={} sha256={:x}\n",
            expected_status.len(),
            Sha256::digest(&expected_status)
        )
        .as_bytes()
    );

    let result_summary = run_client(
        &daemon,
        &project_root,
        session,
        &["result", "--run-id", &run_id],
    )
    .await;
    assert_eq!(result_summary.exit_code, 0);
    assert!(
        result_summary
            .lines
            .iter()
            .any(|line| line.starts_with(&format!("RUN_RESULT run_id={run_id} result="))),
        "result prints a decoded summary like status: {:?}",
        result_summary.lines
    );

    // ANTI-FALSE-GREEN 2: the run actually PERSISTED: the module stored the session's run to its
    // end. A run that merely produced wire events but didn't persist (or never ran) would leave
    // no stored end.
    let records = stored_session(&daemon, session).await;
    assert!(
        records
            .iter()
            .any(|record| matches!(record, Record::RunEnd(_))),
        "the module stored the session's run to its end: {records:?}"
    );
    #[cfg(unix)]
    {
        let state_root = daemon.broca_state_root();
        let public = broca_test_support::public_tree_entries(&state_root).unwrap();
        assert!(
            public.is_empty(),
            "state-root entries with group/world permissions: {public:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn meta_muse_oauth_uses_responses_bearer_and_subscription_billing() {
    let server = ResponsesCapture::start().await;
    let Some(daemon) = Daemon::start_with_live_vault_credential_and_provider_override(
        "meta-muse-oauth",
        "oauth:meta:test",
        &server.base_url,
    )
    .await
    else {
        return;
    };

    let project_root = daemon.dir.join("meta-muse-project");
    std::fs::create_dir_all(&project_root).unwrap();
    let session = "meta-muse";
    let run = run_client_when_listed(
        &daemon,
        &project_root,
        session,
        &[
            "run",
            "--prompt",
            "Reply with the test response.",
            "--model",
            "meta/muse-spark-1.1",
            "--tools",
            "[]",
            "--auth-method",
            "oauth",
            "--auth-account",
            "test",
        ],
    )
    .await;
    let captured = server.finish().await;

    assert!(run.saw("RUN_STARTED"), "the run started");
    assert!(
        run.saw("RUN_FINISHED") && run.saw("reason=Completed"),
        "the run completed against the loopback provider: {:?}",
        run.lines
    );
    assert_eq!(run.exit_code, 0, "the Responses turn exits successfully");

    let header_end = captured
        .windows(4)
        .position(|part| part == b"\r\n\r\n")
        .expect("captured HTTP request has headers")
        + 4;
    let headers = String::from_utf8_lossy(&captured[..header_end]);
    let request_line = headers.lines().next().expect("HTTP request line");
    assert_eq!(request_line, "POST /v1/responses HTTP/1.1");
    let authorization = headers.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("authorization")
            .then_some(value.trim())
    });
    assert_eq!(authorization, Some("Bearer sk-rig-only"));
    for forbidden in ["chatgpt-account-id", "session-id", "originator"] {
        assert!(
            !headers.lines().any(|line| {
                line.split_once(':')
                    .is_some_and(|(name, _)| name.eq_ignore_ascii_case(forbidden))
            }),
            "the first-party Responses request must not send {forbidden}: {headers}"
        );
    }
    let request_body: serde_json::Value =
        serde_json::from_slice(&captured[header_end..]).expect("Responses body is JSON");
    assert_eq!(request_body["model"], "muse-spark-1.1");
    assert!(
        request_body.get("reasoning").is_none(),
        "a Muse model without a variant does not add reasoning settings: {request_body}"
    );
    // Meta reuses a cached prefix only for a request that names a cache scope. A send without a
    // cache key gets its session id as the scope, frozen at admission.
    assert_eq!(
        request_body.get("prompt_cache_key"),
        Some(&serde_json::json!(session)),
        "the Meta request names the session as its prompt cache scope: {request_body}"
    );

    let admission =
        super::stored_log::stored_admissions(&daemon.broca_state_root(), &client_identity(session))
            .await
            .into_iter()
            .next()
            .expect("the completed Meta run is stored");
    assert_eq!(
        admission
            .auth_selection
            .as_ref()
            .map(|selection| selection.credential_id.as_str()),
        Some("oauth:meta:test"),
        "the run's start records the Meta credential selection"
    );
    assert_eq!(
        admission.render_config.get("prompt_cache_key"),
        Some(&serde_json::json!(session)),
        "the run's start freezes the key, so a resume renders the same scope"
    );

    // The run's segment fact is written when the run ends, which the client may report first,
    // and the attempt's fact is written earlier, when its request ends. Wait for the segment, so
    // a read between the two writes doesn't find only the attempt.
    let state_root = daemon.broca_state_root();
    let facts = broca_test_support::wait_until("the Meta run's segment fact", || async {
        let facts: Vec<serde_json::Value> = super::stored_log::stored_spend_facts(&state_root)
            .into_iter()
            .filter(|fact| fact["run_id"] == admission.run_id.as_str())
            .collect();
        facts
            .iter()
            .any(|fact| fact["kind"] != "model_attempt")
            .then_some(facts)
            .ok_or_else(|| "no segment fact yet".to_owned())
    })
    .await;
    // One segment for the turn, and one `model_attempt` fact for its one provider request,
    // which carries the usage the segment sums and marks it so it isn't billed twice.
    let (attempts, segments): (Vec<_>, Vec<_>) = facts
        .into_iter()
        .partition(|fact| fact["kind"] == "model_attempt");
    assert_eq!(
        segments.len(),
        1,
        "one completed turn yields one billing fact"
    );
    assert_eq!(
        attempts.len(),
        1,
        "one provider request yields one attempt fact"
    );
    assert_eq!(segments[0]["usage_in_attempts"], true);
    for fact in [&segments[0], &attempts[0]] {
        assert_eq!(fact["provider"], "meta");
        assert_eq!(fact["auth_selection"], "oauth:meta:test");
        assert!(fact.get("charge_basis").is_none(), "{fact}");
    }
}

/// An Anthropic OAuth run admitted through the real module speaks as Claude Code: the request the
/// module sends leads its system with the billing block (signed `cch`), carries
/// `metadata.user_id`, goes to `?beta=true`, and has the Claude Code headers, with the session id
/// header equal to `metadata.user_id.session_id`. This is the executor's own admission path
/// (install id loaded at boot, persona built and frozen at admission), not a hand-built config.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn anthropic_oauth_run_through_the_module_sends_the_claude_code_persona() {
    let server = ResponsesCapture::start_replying(concat!(
        "event: message_start\n",
        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_persona\",\"type\":\"message\",",
        "\"role\":\"assistant\",\"model\":\"claude-opus-4-8\",\"content\":[],\"stop_reason\":null,",
        "\"usage\":{\"input_tokens\":4,\"output_tokens\":1}}}\n\n",
        "event: content_block_start\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
        "event: content_block_delta\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"PERSONA-OK\"}}\n\n",
        "event: content_block_stop\n",
        "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
        "event: message_delta\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":3}}\n\n",
        "event: message_stop\n",
        "data: {\"type\":\"message_stop\"}\n\n"
    ))
    .await;
    let Some(daemon) = Daemon::start_with_live_vault_credential_and_provider_override(
        "anthropic-persona",
        "oauth:anthropic:test",
        &server.base_url,
    )
    .await
    else {
        return;
    };

    let project_root = daemon.dir.join("anthropic-persona-project");
    std::fs::create_dir_all(&project_root).unwrap();
    let run = run_client_when_listed(
        &daemon,
        &project_root,
        "anthropic-persona",
        &[
            "run",
            "--prompt",
            "Summarise the README in two sentences.",
            "--model",
            "anthropic/claude-opus-4-8",
            "--tools",
            "[]",
            "--auth-method",
            "oauth",
            "--auth-account",
            "test",
        ],
    )
    .await;
    let captured = server.finish().await;
    assert!(
        run.saw("RUN_FINISHED") && run.saw("reason=Completed"),
        "the run completed against the loopback provider: {:?}",
        run.lines
    );

    let header_end = captured
        .windows(4)
        .position(|part| part == b"\r\n\r\n")
        .expect("captured HTTP request has headers")
        + 4;
    let headers = String::from_utf8_lossy(&captured[..header_end]).into_owned();
    let header = |wanted: &str| {
        headers.lines().find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.trim()
                .eq_ignore_ascii_case(wanted)
                .then(|| value.trim().to_string())
        })
    };
    assert_eq!(
        headers.lines().next(),
        Some("POST /v1/messages?beta=true HTTP/1.1")
    );
    assert_eq!(
        header("authorization").as_deref(),
        Some("Bearer sk-rig-only")
    );
    assert_eq!(
        header("user-agent").as_deref(),
        Some("claude-cli/2.1.358 (external, cli)")
    );
    assert_eq!(header("x-app").as_deref(), Some("cli"));
    assert_eq!(
        header("anthropic-dangerous-direct-browser-access").as_deref(),
        Some("true")
    );
    assert_eq!(header("x-stainless-retry-count").as_deref(), Some("0"));
    assert_eq!(
        header("x-stainless-package-version").as_deref(),
        Some("0.128.0")
    );
    assert_eq!(
        header("x-stainless-runtime-version").as_deref(),
        Some("v26.12.1")
    );
    assert!(header("x-client-request-id").is_some_and(|id| id.len() == 36));
    let betas = header("anthropic-beta").expect("anthropic-beta header");
    assert!(
        betas.starts_with("claude-code-20250219,oauth-2025-04-20,"),
        "{betas}"
    );
    assert_eq!(
        header("x-claude-code-request-class").as_deref(),
        Some("main")
    );
    assert_eq!(header("x-claude-1p-request-class").as_deref(), Some("main"));

    let body_text = std::str::from_utf8(&captured[header_end..]).expect("UTF-8 body");
    assert!(
        body_text.starts_with("{\"model\":\"claude-opus-4-8\",\"messages\":"),
        "the body is in the persona's key order: {body_text}"
    );
    let body: serde_json::Value = serde_json::from_str(body_text).expect("JSON body");
    let billing = body["system"][0]["text"].as_str().expect("system[0] text");
    assert!(
        billing.starts_with("x-anthropic-billing-header: cc_version=2.1.358.")
            && billing.contains(" cc_entrypoint=cli; cch=")
            && !billing.contains("cch=00000;"),
        "the billing block leads the system and is signed: {billing}"
    );
    assert!(billing.ends_with("cc_turn_origin=human; cc_prompt_index=1; cc_turn_index=1;"));
    let prompt_id = header("x-claude-code-prompt-id").expect("prompt id header");
    assert!(billing.contains(&format!("cc_prompt_id={prompt_id};")));
    assert_eq!(
        body["system"][1]["text"],
        "You are Claude Code, Anthropic's official CLI for Claude."
    );
    let user_id: serde_json::Value = serde_json::from_str(
        body["metadata"]["user_id"]
            .as_str()
            .expect("metadata.user_id is a JSON string"),
    )
    .expect("metadata.user_id parses");
    assert_eq!(
        user_id["device_id"].as_str().map(str::len),
        Some(64),
        "{user_id}"
    );
    assert_eq!(
        header("x-claude-code-session-id").as_deref(),
        user_id["session_id"].as_str(),
        "the session header is metadata.user_id.session_id"
    );
}

/// Five concurrent sessions exercise three catalog-selected families: Anthropic Messages,
/// OpenAI Chat, and Gemini. Duplicate slots within the first two families are intentional: a
/// family-scoped cache or map keyed without a run/session identity is only exposed by overlap
/// between siblings of the same family.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_mixed_family_sessions_through_the_real_module_are_isolated() {
    let slots = vec![
        MixedSlot::new("anthropic", 0, "anthropic/claude-opus-5"),
        MixedSlot::new("anthropic", 1, "anthropic/claude-opus-5"),
        MixedSlot::new("openai-chat", 2, "deepseek/deepseek-v4-flash"),
        MixedSlot::new("openai-chat", 3, "deepseek/deepseek-v4-flash"),
        MixedSlot::new("gemini", 4, "google/gemini-2.5-flash"),
    ];

    let sentinels = slots
        .iter()
        .flat_map(|slot| [&slot.tool_result, &slot.final_text])
        .collect::<Vec<_>>();
    let unique_sentinels = sentinels.iter().collect::<HashSet<_>>();
    assert_eq!(
        unique_sentinels.len(),
        sentinels.len(),
        "all tool-result and final-text sentinels must be unique so exclusion checks are non-vacuous"
    );

    let fixtures = mixed_family_fixtures(&slots);
    let Some(aimock) = AiMock::start("mixed-family-concurrency", &fixtures).await else {
        return;
    };
    let aft_modules = slots
        .iter()
        .map(|slot| (slot.aft_module.as_str(), slot.tool_result.as_str()))
        .collect::<Vec<_>>();
    let Some(daemon) =
        Daemon::start_with_aft_modules("mixed-family-concurrency", &aimock.base_url, &aft_modules)
            .await
    else {
        return;
    };

    let project_root = daemon.dir.join("mixed-project");
    std::fs::create_dir_all(&project_root).unwrap();
    // subc canonicalizes bind identities before handing them to the module, including macOS's
    // /private prefix. Use the same canonical path when deriving the expected log names.
    let project_root = std::fs::canonicalize(project_root).unwrap();
    let probe = Arc::new(ConcurrencyProbe::new(slots.len()));

    // `join!` polls every real client future together. The probe observes the clients' wire
    // markers and proves all five sends were admitted before any run reached its terminal.
    let (r0, r1, r2, r3, r4) = tokio::join!(
        run_mixed_client(&daemon, &project_root, &slots[0], Arc::clone(&probe)),
        run_mixed_client(&daemon, &project_root, &slots[1], Arc::clone(&probe)),
        run_mixed_client(&daemon, &project_root, &slots[2], Arc::clone(&probe)),
        run_mixed_client(&daemon, &project_root, &slots[3], Arc::clone(&probe)),
        run_mixed_client(&daemon, &project_root, &slots[4], Arc::clone(&probe)),
    );
    let runs = [r0, r1, r2, r3, r4];

    assert_eq!(
        probe.admitted.load(Ordering::SeqCst),
        slots.len(),
        "all five sessions reached the admitted/active barrier"
    );
    assert_eq!(
        probe.finished.load(Ordering::SeqCst),
        slots.len(),
        "all five sessions reached a terminal event"
    );
    assert!(
        !probe.finished_before_all_admitted.load(Ordering::SeqCst),
        "every session must be admitted before any session finishes"
    );

    for (index, (slot, run)) in slots.iter().zip(runs.iter()).enumerate() {
        assert_eq!(run.exit_code, 0, "slot {index} exited cleanly");
        assert!(
            run.saw("BOUND"),
            "{} bound the management surface",
            slot.session
        );
        assert!(
            run.saw("SEND state=active"),
            "{} was admitted rather than queued",
            slot.session
        );
        assert!(
            run.saw("RUN_STARTED"),
            "{} emitted RunStarted",
            slot.session
        );
        assert!(
            run.saw("TOOL_CALL") && run.saw("name=get_time"),
            "{} called the shared tool name",
            slot.session
        );
        assert!(
            run.saw(&slot.tool_result),
            "{} saw its own tool-result sentinel",
            slot.session
        );
        assert!(
            run.saw(&slot.final_text),
            "{} saw its own final-text sentinel",
            slot.session
        );
        assert!(
            run.saw("RUN_FINISHED") && run.saw("reason=Completed"),
            "{} completed cleanly",
            slot.session
        );

        // Check the entire captured stream, not just the typed tool-result line: a foreign
        // sentinel in final/display text is the same isolation failure as a foreign tool result.
        for (other_index, other) in slots.iter().enumerate() {
            if other_index == index {
                continue;
            }
            assert!(
                !run.saw(&other.tool_result),
                "{} saw foreign tool-result sentinel {}",
                slot.session,
                other.tool_result
            );
            assert!(
                !run.saw(&other.final_text),
                "{} saw foreign final-text sentinel {}",
                slot.session,
                other.final_text
            );
        }
    }

    // Each session's stored records hold its own sentinels and no other session's: durability
    // did not merge payloads. Each is read back under its own identity, so a session that stored
    // nothing reads empty and fails here.
    for slot in slots.iter() {
        let text = format!("{:?}", stored_session(&daemon, &slot.session).await);
        assert!(
            text.contains(&slot.tool_result),
            "{}'s stored records hold its own tool-result sentinel",
            slot.session
        );
        for other in slots.iter().filter(|other| other.session != slot.session) {
            assert!(
                !text.contains(&other.tool_result) && !text.contains(&other.final_text),
                "{}'s stored records carry {}'s sentinels",
                slot.session,
                other.session
            );
        }
    }
}

/// The same overlap, but with every session dispatching to ONE tool module -- the deployed
/// shape, where no tool names a module and they all fall to the default.
///
/// This is the arrangement in which the route map and the dispatch fence actually contend: five
/// sessions resolving the same module id at the same time, so an entry keyed on the module
/// alone would be shared rather than merely coexisting. The sibling test above cannot show
/// that, because giving each session its own module keeps them apart however the key is built.
///
/// The trade is that one stub serves one fixed tool result, so tool-result sentinels cannot
/// distinguish sessions here. Isolation is asserted on the final text instead, which still
/// travels the full path: model response, through the loop, out over that session's stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_sessions_sharing_one_tool_module_are_isolated() {
    let slots = vec![
        MixedSlot::new("anthropic", 10, "anthropic/claude-opus-5"),
        MixedSlot::new("anthropic", 11, "anthropic/claude-opus-5"),
        MixedSlot::new("openai-chat", 12, "deepseek/deepseek-v4-flash"),
        MixedSlot::new("openai-chat", 13, "deepseek/deepseek-v4-flash"),
        MixedSlot::new("gemini", 14, "google/gemini-2.5-flash"),
    ];

    let finals = slots
        .iter()
        .map(|slot| slot.final_text.as_str())
        .collect::<HashSet<_>>();
    assert_eq!(
        finals.len(),
        slots.len(),
        "final-text sentinels must be unique or the exclusion checks prove nothing"
    );

    let fixtures = mixed_family_fixtures(&slots);
    let Some(aimock) = AiMock::start("shared-tool-module", &fixtures).await else {
        return;
    };
    // One tool module for every session: the rig points BROCA_TOOL_MODULE at it, and no tool
    // carries a module hint, so all five dispatches resolve the same target.
    let Some(daemon) = Daemon::start_with_aft_modules(
        "shared-tool-module",
        &aimock.base_url,
        &[("aft", "SHARED-TOOL-RESULT")],
    )
    .await
    else {
        return;
    };

    let project_root = daemon.dir.join("shared-project");
    std::fs::create_dir_all(&project_root).unwrap();
    let project_root = std::fs::canonicalize(project_root).unwrap();
    let probe = Arc::new(ConcurrencyProbe::new(slots.len()));

    let (r0, r1, r2, r3, r4) = tokio::join!(
        run_shared_module_client(&daemon, &project_root, &slots[0], Arc::clone(&probe)),
        run_shared_module_client(&daemon, &project_root, &slots[1], Arc::clone(&probe)),
        run_shared_module_client(&daemon, &project_root, &slots[2], Arc::clone(&probe)),
        run_shared_module_client(&daemon, &project_root, &slots[3], Arc::clone(&probe)),
        run_shared_module_client(&daemon, &project_root, &slots[4], Arc::clone(&probe)),
    );
    let runs = [r0, r1, r2, r3, r4];

    assert_eq!(
        probe.admitted.load(Ordering::SeqCst),
        slots.len(),
        "all five sessions reached the admitted barrier while sharing one tool module"
    );
    assert!(
        !probe.finished_before_all_admitted.load(Ordering::SeqCst),
        "every session must be admitted before any session finishes"
    );

    for (index, (slot, run)) in slots.iter().zip(runs.iter()).enumerate() {
        assert_eq!(run.exit_code, 0, "slot {index} exited cleanly");
        assert!(
            run.saw("TOOL_CALL") && run.saw("name=get_time"),
            "{} dispatched through the shared module",
            slot.session
        );
        assert!(
            run.saw("SHARED-TOOL-RESULT"),
            "{} received the shared module's result",
            slot.session
        );
        assert!(
            run.saw(&slot.final_text),
            "{} saw its own final text",
            slot.session
        );
        for (other_index, other) in slots.iter().enumerate() {
            if other_index == index {
                continue;
            }
            assert!(
                !run.saw(&other.final_text),
                "{} saw foreign final text {} while sharing a tool module",
                slot.session,
                other.final_text
            );
        }
    }
}

/// A model script for a run that needs no tools: it answers directly.
const NO_TOOL_FIXTURES: &str = r#"{
  "fixtures": [
    { "match": {},
      "response": { "content": "ONESHOT-ANSWER-NO-TOOLS." } }
  ]
}"#;

/// A TOOL-LESS send must complete even when the tool module rejects every bind. The
/// executor only warms the tool route for runs that carry tools, so a rejecting (or absent,
/// or misconfigured) tool module cannot stall a run that never needed it. Before this held,
/// an empty-tools send blocked behind a 30s warm-bind retry loop against the rejecting
/// module and the client timed out — the tool plane's availability must never gate a run
/// with no tools to dispatch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn empty_tools_send_completes_when_tool_module_rejects_binds() {
    let Some(aimock) = AiMock::start("no-tools-reject", NO_TOOL_FIXTURES).await else {
        return;
    };
    let Some(daemon) = Daemon::start_with_aft_env(
        "no-tools-reject",
        &aimock.base_url,
        &[("FAKE_AFT_REJECT_ATTACH", "1")],
    )
    .await
    else {
        return;
    };

    let project_root = daemon.dir.join("project");
    std::fs::create_dir_all(&project_root).unwrap();

    let send_timeout = broca_subc::connection::RESPONSE_TIMEOUT
        .as_secs()
        .to_string();
    let started = Instant::now();
    let run = run_client(
        &daemon,
        &project_root,
        "s-no-tools",
        &[
            "run",
            "--prompt",
            "Answer directly, no tools.",
            "--model",
            "mock/mock-model",
            "--tools",
            "[]",
            "--send-timeout-secs",
            &send_timeout,
        ],
    )
    .await;
    let elapsed = started.elapsed();

    assert!(
        run.saw("RUN_FINISHED") && run.saw("reason=Completed"),
        "a tool-less run completes even with a bind-rejecting tool module"
    );
    assert!(
        run.saw("ONESHOT-ANSWER-NO-TOOLS"),
        "the model text came back"
    );
    assert_eq!(run.exit_code, 0);
    // The stall this pins against was the full 30s warm-bind window; a healthy tool-less
    // run finishes in low single-digit seconds even on a loaded CI box.
    assert!(
        elapsed < Duration::from_secs(15),
        "tool-less send must not wait out the tool-module bind window (took {elapsed:?})"
    );
}

/// A missing credentials module degrades health without preventing broca from registering.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vault_dependency_is_resolved_after_registering() {
    let Some(daemon) = Daemon::start_without_model_list("vault-register-first").await else {
        return;
    };

    let health = daemon.broca_health().await;
    assert_eq!(
        health.status,
        subc_protocol::session::HealthStatus::Degraded
    );
    let detail = health
        .detail
        .as_deref()
        .expect("degraded health has detail");
    assert!(detail.contains("vault: credentials module not catalog-live"));
    // The rig runs no model catalog module, so broca's first catalog polls find none. Within its
    // first minutes that reads as startup warm-up, not a catalog fault; the vault keeps the
    // status degraded.
    assert!(
        detail.contains("waiting for the model catalog's first release"),
        "a rig with no catalog module reports catalog warm-up beside the vault: {detail}"
    );
    assert_eq!(
        health.metrics.unwrap()["vault"],
        serde_json::json!("disconnected")
    );
}

/// A send that needs the missing credentials module is refused before any run starts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_send_without_a_credentials_module_is_refused_without_a_run() {
    let Some(daemon) = Daemon::start_with_broca_env("vault-missing-send", "", &[]).await else {
        return;
    };
    assert_eq!(
        daemon.broca_health().await.metrics.unwrap()["vault"],
        serde_json::json!("disconnected")
    );

    let project_root = daemon.dir.join("vault-project");
    std::fs::create_dir_all(&project_root).unwrap();
    let run = timeout(
        Duration::from_secs(40),
        run_client(
            &daemon,
            &project_root,
            "vault-missing",
            &[
                "run",
                "--prompt",
                "This request needs provider authentication.",
                "--model",
                "openai/gpt-4o-mini",
                "--tools",
                "[]",
            ],
        ),
    )
    .await
    .expect("the bounded per-call vault readiness wait must terminate");

    assert_ne!(run.exit_code, 0);
    // With no credentials module, the vault listing never loads, so admission refuses with the
    // contract's retryable code `transient` (cause `credentials_unavailable` in `detail`, pinned
    // in broca-module's admission_refusal tests) before any credential is fetched; the client
    // prints only the code and message.
    assert!(
        run.saw("transient"),
        "admission returns the typed transient refusal: {:?}",
        run.lines
    );
    assert!(
        run.saw("vault credential listing"),
        "the admission error names the unavailable vault listing: {:?}",
        run.lines
    );
    assert!(
        !run.saw("SEND state=active"),
        "failed vault resolution does not admit a ghost run"
    );
}

/// A lone dead API key is refused before any run is written.
///
/// Broca asks routing for every run's account and offers it only credentials that can serve, so
/// a key the vault has marked dead is never offered. With no other key, routing has nothing to
/// choose and the send is refused for good: no run starts, so nothing waits on a sign-in that
/// may never come. (A run whose credential dies while it runs still pauses for sign-in; see
/// `a_repaired_credential_resumes_the_paused_run`.) The empty provider base url takes the real
/// credential path, and the refusal comes before any provider call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lone_dead_api_key_is_refused_before_any_run() {
    let Some(daemon) = required_vault_daemon(
        Daemon::start_with_dead_vault_credential("vault-dead-cred", "apikey:openai").await,
    ) else {
        return;
    };

    let project_root = daemon.dir.join("vault-dead-project");
    std::fs::create_dir_all(&project_root).unwrap();

    let run = timeout(
        Duration::from_secs(60),
        run_client_when_listed(
            &daemon,
            &project_root,
            "dead-cred",
            &[
                "run",
                "--prompt",
                "This needs a credential the vault has marked dead.",
                "--model",
                "openai/gpt-4o-mini",
                "--tools",
                "[]",
            ],
        ),
    )
    .await
    .expect("a refused send must terminate the client, not hang it");

    assert_ne!(run.exit_code, 0, "{:?}", run.lines);
    assert!(
        run.saw("account_selection_final"),
        "routing had no account to choose, a final refusal: {:?}",
        run.lines
    );
    assert!(
        !run.saw("SEND state=active") && !run.saw("RUN_PAUSED"),
        "no run starts or waits for a sign-in: {:?}",
        run.lines
    );
    let records = records_after_actor_close(
        &daemon.broca_state_root(),
        &client_identity("dead-cred"),
        || daemon.health_metrics(),
    )
    .await;
    assert!(
        !records
            .iter()
            .any(|record| matches!(record, Record::RunStart(_))),
        "a refused send writes no run: {records:?}"
    );
}

/// In an otherwise idle rig, wait for the actor to finish closing before reading its files.
/// A creating send can be refused before the actor removes the provisional session. During
/// removal, a head lookup can fail on Windows even though the session is about to be absent.
async fn records_after_actor_close<F>(
    state_root: &Path,
    identity: &BindIdentity,
    health: impl FnMut() -> F,
) -> Vec<Record>
where
    F: std::future::Future<Output = Result<serde_json::Value, String>>,
{
    wait_until_actors_closed(health).await;
    super::stored_log::stored_records(state_root, identity).await
}

async fn wait_until_actors_closed<F>(mut health: impl FnMut() -> F)
where
    F: std::future::Future<Output = Result<serde_json::Value, String>>,
{
    broca_test_support::wait_until("broca's actors to finish closing", || {
        let probe = health();
        async {
            let metrics = probe.await?;
            // The actor stays in the registry until the discard and lease release finish.
            ["active_sessions", "opening", "closing"]
                .iter()
                .all(|key| metrics[*key].as_u64() == Some(0))
                .then_some(())
                .ok_or_else(|| metrics.to_string())
        }
    })
    .await;
}

#[tokio::test]
async fn refused_send_records_wait_for_actor_cleanup() {
    use broca_records::session_storage::{session_storage_head, StorageClass};

    let state_root = broca_test_support::scratch_root()
        .join(format!("refused-send-cleanup-{}", std::process::id()));
    let identity = client_identity("dead-cred");
    let head = session_storage_head(
        &state_root,
        StorageClass::Ordinary,
        &broca_core::session_addr(&identity),
    );
    // Keep an unreadable head until the closing observation has been returned. A directory
    // at the head path forces the disk read to fail on every platform, without racing a delete.
    std::fs::create_dir_all(&head).unwrap();
    let mut probes = 0;
    let records = records_after_actor_close(&state_root, &identity, || {
        probes += 1;
        let metrics = match probes {
            1 => json!({"active_sessions": 1, "opening": 0, "closing": 0}),
            2 => json!({"active_sessions": 0, "opening": 0, "closing": 1}),
            3 => {
                std::fs::remove_dir(&head).unwrap();
                json!({"active_sessions": 0, "opening": 0, "closing": 0})
            }
            _ => panic!("the closed actor must let the read proceed"),
        };
        std::future::ready(Ok(metrics))
    })
    .await;
    assert!(records.is_empty(), "the refused session was removed");
    broca_test_support::remove_rig_dir(&state_root);
}

/// The loopback address the shipped catalog overlay gives the `atomic-chat` provider.
const ATOMIC_CHAT_CATALOG_ADDR: &str = "127.0.0.1:1337";

/// Make sure something is listening on [`ATOMIC_CHAT_CATALOG_ADDR`] for as long as the
/// returned guard lives.
///
/// Returns the listener when this test bound the port, or `None` when another process
/// already holds it, which leaves the port just as occupied.
fn occupy_atomic_chat_catalog_port() -> Option<std::net::TcpListener> {
    match std::net::TcpListener::bind(ATOMIC_CHAT_CATALOG_ADDR) {
        Ok(listener) => Some(listener),
        Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {
            eprintln!(
                "single_turn_module_e2e: {ATOMIC_CHAT_CATALOG_ADDR} is already held by another \
                 process; the 401 arm runs with it occupied either way"
            );
            None
        }
        Err(error) => panic!(
            "single_turn_module_e2e: cannot occupy {ATOMIC_CHAT_CATALOG_ADDR} to prove the rig \
             does not depend on it: {error}"
        ),
    }
}

const VAULT_REJECTION_FIXTURES: &str = r#"{
  "fixtures": [
    {
      "match": {},
      "response": {
        "error": {
          "message": "Invalid API key",
          "type": "invalid_request_error",
          "code": "invalid_api_key"
        },
        "status": 401
      }
    }
  ]
}"#;

async fn audited_credential_state(client: &SessionClient, credential_id: &str) -> String {
    let audit = client.vault_audit().await.expect("request vault audit");
    match audit {
        VaultAuditResponse::Checked { rows, .. } => {
            rows.into_iter()
                .find(|row| row.credential_id == credential_id)
                .unwrap_or_else(|| panic!("broca's scoped listing did not include {credential_id}"))
                .state
        }
        VaultAuditResponse::Unanswered { reason } => {
            panic!("broca could not list the vault: {reason}")
        }
    }
}

/// A provider 401 evicts the CURRENT real-vault credential from the process cache.
///
/// After the first run, broca is given an active listing but the vault is made unreachable. With
/// a correctly evicted entry, broca has no token and temporarily refuses the second send before
/// it starts a run.
/// If the rejected entry survived, connectivity fallback would serve it and aimock would produce
/// another durable auth pause. Those run outcomes expose cache state without inspecting logs.
///
/// This deliberately covers only the non-stale case: the failed run carries the version currently
/// served by the real vault. A stale race requires run A to retain version N while a rotation caches
/// N+1 before A's late 401, and that interleave cannot be scheduled deterministically from outside
/// the process. The version-mismatch arm therefore remains unit-covered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_provider_401_evicts_the_current_real_vault_credential_from_process_cache() {
    const CREDENTIAL_ID: &str = "apikey:atomic-chat";
    // The rig's synthetic catalog points `atomic-chat` at this loopback port, and real desktop apps
    // listen on it too. Keep it occupied for the whole test -- by this listener when it is free,
    // by whatever already holds it otherwise -- so the arm passes only when aimock boots on its
    // own port and the provider route really reaches it. When this test binds the port, its
    // listener never accepts, so a request that strays there hangs into the run timeout instead
    // of receiving aimock's 401; when another process owns it, that process decides the reply,
    // which is still not aimock's 401.
    let _catalog_port = occupy_atomic_chat_catalog_port();
    let aimock = AiMock::start("vault-provider-401", VAULT_REJECTION_FIXTURES).await;
    if aimock.is_none() && vault_required() {
        panic!(
            "single_turn_module_e2e: aimock did not start, but this run is REQUIRED by \
             BROCA_REQUIRE_VAULT"
        );
    }
    let Some(aimock) = aimock else {
        return;
    };
    let Some(daemon) = required_vault_daemon(
        Daemon::start_with_live_vault_credential(
            "vault-provider-401",
            CREDENTIAL_ID,
            &aimock.base_url,
        )
        .await,
    ) else {
        return;
    };

    let project_root = daemon.dir.join("vault-provider-401-project");
    std::fs::create_dir_all(&project_root).unwrap();
    let run_args = [
        "run",
        "--prompt",
        "Use the live vault credential that the provider will reject.",
        "--model",
        "atomic-chat/cache-eviction-probe",
        "--tools",
        "[]",
    ];

    let rejected = timeout(
        Duration::from_secs(60),
        run_client_when_listed(
            &daemon,
            &project_root,
            "vault-provider-rejection",
            &run_args,
        ),
    )
    .await
    .expect("the provider-rejected run must terminate");
    assert!(
        rejected.saw("RUN_PAUSED") && rejected.saw("Invalid API key"),
        "the live vault token must reach aimock and receive its 401: {:?}",
        rejected.lines
    );
    assert!(
        daemon.wait_for_vault_needs_reauth().await,
        "the vault must apply the first run's provider-auth-failure report before the outage"
    );

    // Routing only offers active rows. The audit refreshes broca's cached listing without
    // reading a token. Observe the rejected row, then replace it and confirm the refreshed
    // listing is active before the outage, without reopening the paused run.
    let conn = SubcConnection::connect(&daemon.connection_file)
        .await
        .expect("connect the vault audit client");
    let audit = SessionClient::bind(conn, "broca", client_identity("vault-provider-401-audit"))
        .await
        .expect("bind the vault audit client");
    let rejected_state = audited_credential_state(&audit, CREDENTIAL_ID).await;
    assert_eq!(rejected_state, "needs_reauth");
    daemon.repair_vault_credential(CREDENTIAL_ID);
    assert_eq!(
        audited_credential_state(&audit, CREDENTIAL_ID).await,
        "active"
    );

    // Keep only claustrum unavailable across supervisor respawns. Broca must remain alive because
    // its process-local cache is the state this arm observes.
    assert!(
        daemon.make_vault_unavailable().await,
        "the rig must actually stop the supervised vault before testing cache fallback"
    );

    let uncached_result = timeout(
        Duration::from_secs(60),
        run_client(
            &daemon,
            &project_root,
            "vault-provider-rejection-after-outage",
            &run_args,
        ),
    )
    .await;
    let uncached = uncached_result.expect("vault-unavailable admission must terminate");

    assert_ne!(uncached.exit_code, 0);
    assert!(
        // The refusal names no cause any more (broca logs it); the run not starting below is
        // what shows the evicted token was not used.
        uncached.saw("transient")
            && uncached.saw("broca could not start a run for your message right now"),
        "evicting the current served version leaves no token for connectivity fallback: {:?}",
        uncached.lines
    );
    assert!(
        !uncached.saw("SEND state=active") && !uncached.saw("RUN_PAUSED"),
        "an evicted credential fails admission; a surviving cache entry would reach aimock and \
         pause again: {:?}",
        uncached.lines
    );
}

/// aimock's replies for the repair arm: the first request is refused as a bad key, and every
/// later one answers.
const REFUSE_ONCE_FIXTURES: &str = r#"{
  "fixtures": [
    {
      "match": { "sequenceIndex": 0 },
      "response": {
        "error": {
          "message": "Invalid API key",
          "type": "invalid_request_error",
          "code": "invalid_api_key"
        },
        "status": 401
      }
    },
    { "match": {}, "response": { "content": "REPAIRED-ANSWER." } }
  ]
}"#;

/// A repaired credential RESUMES the run its failure paused, instead of starting a second one.
///
/// The provider refuses the key mid-run, so the run pauses for sign-in and broca reports the
/// key to the vault, which marks it for re-authentication. The key is then repaired the way a
/// re-login writes it, and the same send is sent again. A resume and a fresh run both report
/// `state=active` on the wire, so the assertions are on the stored records: a model step after
/// the pause (the run re-entered its loop) and exactly one run start (the same run continued).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repaired_credential_resumes_the_paused_run() {
    let aimock = AiMock::start("vault-resume", REFUSE_ONCE_FIXTURES).await;
    if aimock.is_none() && vault_required() {
        panic!("single_turn_module_e2e: aimock did not start, but BROCA_REQUIRE_VAULT requires it");
    }
    let Some(aimock) = aimock else {
        return;
    };
    let Some(daemon) = required_vault_daemon(
        Daemon::start_with_live_vault_credential(
            "vault-resume",
            "apikey:atomic-chat",
            &aimock.base_url,
        )
        .await,
    ) else {
        return;
    };

    let project_root = daemon.dir.join("vault-resume-project");
    std::fs::create_dir_all(&project_root).unwrap();
    let send_args = [
        "send",
        "--prompt",
        "Pause on the refused key, then resume once it is repaired.",
        "--model",
        "atomic-chat/cache-eviction-probe",
        "--send-id",
        "resume-probe",
    ];

    timeout(
        Duration::from_secs(60),
        run_client_when_listed(&daemon, &project_root, "resume", &send_args),
    )
    .await
    .expect("the first send must terminate");
    // Repair only once the pause is stored and the vault has taken the failure report, so the
    // resume is known to start from the stored pause.
    assert!(
        wait_for_stored(
            &daemon,
            "resume",
            "a stored sign-in pause",
            paused_for_sign_in
        )
        .await,
        "the refused key must pause the run before the repair"
    );
    assert!(
        daemon.wait_for_vault_needs_reauth().await,
        "the vault must mark the refused key before the repair"
    );

    daemon.repair_vault_credential("apikey:atomic-chat");

    let second = timeout(
        Duration::from_secs(60),
        run_client(&daemon, &project_root, "resume", &send_args),
    )
    .await
    .expect("the second send must terminate");
    assert!(
        !second.saw("credential needs re-authentication"),
        "the repaired credential must serve the resume: {:?}",
        second.lines
    );

    // A run that stayed paused has one run start too, since the paused run wrote it. What
    // separates a resumed run is that it re-enters its loop: a model step after the pause.
    let stepped = wait_for_stored(&daemon, "resume", "a step after the pause", |records| {
        records
            .iter()
            .position(|record| paused_for_sign_in(std::slice::from_ref(record)))
            .is_some_and(|pause| {
                records[pause..]
                    .iter()
                    .any(|record| matches!(record, Record::StepStart(_)))
            })
    })
    .await;
    assert!(
        stepped,
        "the repaired credential must resume the paused run into a model step"
    );
    let records = stored_session(&daemon, "resume").await;
    let starts = records
        .iter()
        .filter(|record| matches!(record, Record::RunStart(_)))
        .count();
    assert_eq!(
        starts, 1,
        "a resumed session carries one run start; {starts} means the repair started a new run \
         instead of continuing the paused one"
    );
}

/// aimock's reply for the handle arm: every request answers.
const ANSWER_FIXTURES: &str =
    r#"{ "fixtures": [ { "match": {}, "response": { "content": "GRANT-READ-ANSWER." } } ] }"#;

/// Handles do not matter to the daemon: it reads credentials by grant, so a key whose handle was
/// revoked still serves its runs.
///
/// While broca read by handle, a revoked handle failed admission with "credential handle not
/// found". The run here reaching aimock and finishing shows the daemon consults no handle.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_revoked_handle_does_not_change_a_grant_read() {
    let aimock = AiMock::start("vault-revoked-handle", ANSWER_FIXTURES).await;
    if aimock.is_none() && vault_required() {
        panic!("single_turn_module_e2e: aimock did not start, but BROCA_REQUIRE_VAULT requires it");
    }
    let Some(aimock) = aimock else {
        return;
    };
    let Some(daemon) = required_vault_daemon(
        Daemon::start_with_vault(
            "vault-revoked-handle",
            "apikey:atomic-chat",
            VaultSeedOrder::MintThenRevokeHandle,
            Some(ProviderRoute::AtomicChat(&aimock.base_url)),
        )
        .await,
    ) else {
        return;
    };

    let project_root = daemon.dir.join("vault-handle-project");
    std::fs::create_dir_all(&project_root).unwrap();
    let run = timeout(
        Duration::from_secs(60),
        run_client_when_listed(
            &daemon,
            &project_root,
            "revoked-handle",
            &[
                "run",
                "--prompt",
                "The handle for this key was revoked; the daemon reads by grant.",
                "--model",
                "atomic-chat/cache-eviction-probe",
                "--tools",
                "[]",
            ],
        ),
    )
    .await
    .expect("the run must terminate the client");

    assert!(
        !run.saw("credential handle not found") && !run.saw("not_found"),
        "a grant read never sees the revoked handle: {:?}",
        run.lines
    );
    assert!(
        run.saw("GRANT-READ-ANSWER."),
        "the key read by grant serves the run: {:?}",
        run.lines
    );
}

/// The context management each run of `session` froze at its start, in the order the runs
/// started, as its JSON. Empty when the session stored no run.
async fn frozen_context_management(daemon: &Daemon, session: &str) -> Vec<serde_json::Value> {
    super::stored_log::stored_admissions(&daemon.broca_state_root(), &client_identity(session))
        .await
        .into_iter()
        .map(|admission| serde_json::to_value(admission.context_management).unwrap())
        .collect()
}

/// Poll `run.status` until the session reports idle. A client exits on RUN_FINISHED, a moment
/// before the coordinator retires the run; a send in that moment is QUEUED, and its admission
/// (and any refusal) happens at drain rather than in the send reply this test reads.
async fn wait_until_session_idle(daemon: &Daemon, project_root: &Path, session: &str) {
    broca_test_support::wait_until(&format!("session {session} becomes idle"), || async {
        let status = run_client(daemon, project_root, session, &["status"]).await;
        status
            .saw("STATUS Idle")
            .then_some(())
            .ok_or_else(|| format!("status lines={:?}", status.lines))
    })
    .await;
}

/// Context management is a per-session choice frozen at the session's first episode.
///
/// `{"transform": ...}` named the whole-array prompt transform, which broca no longer runs: a
/// send naming one is refused by name before anything is written, never run as `"none"`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn context_management_is_chosen_per_session_and_frozen_at_first_admission() {
    let Some(aimock) = AiMock::start("context-management", NO_TOOL_FIXTURES).await else {
        return;
    };
    // Let the two successful sessions close promptly too, so the daemon's actor counts
    // can confirm the refused sessions have been discarded before we read the store.
    let Some(daemon) = Daemon::start_with_broca_env(
        "context-management",
        &aimock.base_url,
        &[("BROCA_IDLE_TTL_MS", "1000")],
    )
    .await
    else {
        return;
    };
    let project_root = daemon.dir.join("context-management-project");
    std::fs::create_dir_all(&project_root).unwrap();
    let turn = |session: &'static str, extra: &'static [&'static str]| {
        let daemon = &daemon;
        let project_root = &project_root;
        async move {
            let mut args = vec![
                "run",
                "--prompt",
                "Answer without tools.",
                "--model",
                "mock/mock-model",
            ];
            args.extend_from_slice(extra);
            timeout(
                Duration::from_secs(30),
                run_client(daemon, project_root, session, &args),
            )
            .await
            .expect("every send must terminate the client")
        }
    };

    let none_first = turn("cm-none", &["--context-management", "none"]).await;
    assert!(
        none_first.saw("ONESHOT-ANSWER-NO-TOOLS"),
        "a none session renders straight to the provider: {:?}",
        none_first.lines
    );

    // A new session that names nothing takes the process default, which is "none" with no
    // broca.jsonc section.
    let defaulted = turn("cm-default", &[]).await;
    assert!(
        defaulted.saw("ONESHOT-ANSWER-NO-TOOLS"),
        "an unnamed session runs unmanaged: {:?}",
        defaulted.lines
    );

    // The none session's second send omits the field and inherits "none".
    wait_until_session_idle(&daemon, &project_root, "cm-none").await;
    let none_inherited = turn("cm-none", &[]).await;
    assert!(
        none_inherited.saw("ONESHOT-ANSWER-NO-TOOLS"),
        "an omitted field inherits the frozen none: {:?}",
        none_inherited.lines
    );

    // A different value on the bound session is refused, naming both, and nothing runs.
    wait_until_session_idle(&daemon, &project_root, "cm-none").await;
    let changed = turn(
        "cm-none",
        &["--context-management", r#"{"transform":"magic-context"}"#],
    )
    .await;
    assert!(
        changed.saw("context_management_changed")
            && changed.saw("fixed at \"none\"")
            && changed.saw(r#"asked for {"transform": "magic-context"}"#)
            && !changed.saw("SEND state=active"),
        "a changed value is refused at admission: {:?}",
        changed.lines
    );

    // "compaction" is refused at admission, never run as "none".
    let compaction = turn("cm-compaction", &["--context-management", "compaction"]).await;
    assert!(
        compaction.saw("context_management_unavailable")
            && compaction.saw("not available yet")
            && !compaction.saw("SEND state=active")
            && !compaction.saw("ONESHOT-ANSWER-NO-TOOLS"),
        "compaction is refused: {:?}",
        compaction.lines
    );

    // A new session naming a transform is refused by name, never run as "none".
    let transform = turn(
        "cm-transform",
        &["--context-management", r#"{"transform":"magic-context"}"#],
    )
    .await;
    assert!(
        transform.saw("context_management_unavailable")
            && transform.saw("no longer runs whole-array prompt transforms")
            && transform.saw("'magic-context'")
            && !transform.saw("SEND state=active")
            && !transform.saw("ONESHOT-ANSWER-NO-TOOLS"),
        "a transform is refused at admission: {:?}",
        transform.lines
    );

    // Durable proof: the none session froze "none" on BOTH admitted runs (the inherited one
    // included) and the refused send stored nothing; the refused sessions stored no run.
    wait_until_actors_closed(|| daemon.health_metrics()).await;
    assert_eq!(
        frozen_context_management(&daemon, "cm-none").await,
        vec![json!("none"), json!("none")],
        "each admitted run freezes the session's value"
    );
    assert_eq!(
        frozen_context_management(&daemon, "cm-default").await,
        vec![json!("none")]
    );
    for refused in ["cm-compaction", "cm-transform"] {
        assert_eq!(
            frozen_context_management(&daemon, refused).await,
            Vec::<serde_json::Value>::new(),
            "{refused} was refused before its run started"
        );
    }
}

// The shape you never probe is the shape you will assert is impossible. These strict,
// test-only mirrors audit live claustrum replies; production vault.rs remains forward-compatible.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
struct StrictVaultSuccess {
    payload: Vec<u8>,
    expires_at_ms: Option<i64>,
    record_version: u64,
    project_id: Option<String>,
    account_id: Option<String>,
    credential_id: Option<String>,
}

// Refusals deliberately omit identity/version metadata to hide whether an address exists
// but belongs to somebody else. Do not widen this mirror with the success-only fields.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct StrictVaultRefusal {
    error: StrictVaultReadError,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct StrictVaultReadError {
    code: String,
    // Production maps code to VaultError; the producer's class is redundant but audited here.
    class: String,
}

fn assert_vault_shape<T: serde::de::DeserializeOwned>(body: &serde_json::Value) -> T {
    serde_json::from_value(body.clone()).unwrap_or_else(|error| {
        panic!("the vault's reply carries a field this decoder does not read, or changed a known field: {error}; update broca-subc/src/vault.rs and its strict shape mirror")
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_vault_reply_shapes_match_the_decoder() {
    let Some(mut daemon) = required_vault_daemon(
        Daemon::start_with_vault(
            "vault-wire-shapes",
            "apikey:wire-probe",
            VaultSeedOrder::PutThenMint,
            None,
        )
        .await,
    ) else {
        return;
    };
    assert!(
        daemon.wait_for_module_live("claustrum").await,
        "vault must be ready for wire probes: {}; seeded by {:?}, served by {:?}. \
         If stderr reports different store/binary schemas, these artifacts are from different builds: {:?}",
        daemon.readiness_diagnosis("claustrum"),
        ck_auth_bin(),
        claustrum_bin(),
        std::fs::read_to_string(daemon.dir.join("runtime/data-home/cortexkit/run/logs/claustrum.stderr.log")),
    );
    let handle = daemon
        .vault_probe_handle
        .as_deref()
        .expect("wire probe needs the handle minted while seeding the isolated vault");
    let conn = broca_subc::SubcConnection::connect(&daemon.connection_file)
        .await
        .unwrap();
    let session = broca_protocol::BindIdentity::new(&daemon.dir, "probe", "wire-shapes");
    let route = conn
        .route_open_management("claustrum", &session)
        .await
        .unwrap();
    for address in [
        handle,
        "ckh_0000000000000000000000000000000000000000000000000000000000000000",
    ] {
        let reply = timeout(
            Duration::from_secs(10),
            conn.route_request(
                &route,
                serde_json::to_vec(&json!({
                    "method": "credential.get", "params": {"handle": address}
                }))
                .unwrap(),
            ),
        )
        .await
        .expect("live credential.get probe must answer")
        .unwrap();
        let body = reply.get("result").expect("credential.get result envelope");
        assert!(
            body.as_object().is_some_and(|fields| !fields.is_empty()),
            "live reply must carry a non-empty field set"
        );
        if address == handle {
            assert_eq!(body["credential_id"], "apikey:wire-probe");
            assert!(body["payload"]
                .as_array()
                .is_some_and(|bytes| !bytes.is_empty()));
            assert!(body["record_version"].as_u64().is_some());
            let _: StrictVaultSuccess = assert_vault_shape(body);
            let mut future = body.clone();
            future["future_vault_field"] = json!(true);
            assert!(
                serde_json::from_value::<StrictVaultSuccess>(future).is_err(),
                "success mirror must reject unknown fields"
            );
        } else {
            assert_eq!(
                body["error"]["code"], "not_found",
                "probe must reach the non-resolving refusal shape"
            );
            let refusal: StrictVaultRefusal = assert_vault_shape(body);
            assert_eq!(refusal.error.code, "not_found");
            assert_eq!(refusal.error.class, "permanent");
            let mut future = body.clone();
            future["credential_id"] = json!("must-not-leak");
            assert!(
                serde_json::from_value::<StrictVaultRefusal>(future).is_err(),
                "refusal mirror must reject identity leakage"
            );
            let mut future_error = body.clone();
            future_error["error"]["future_vault_field"] = json!(true);
            assert!(
                serde_json::from_value::<StrictVaultRefusal>(future_error).is_err(),
                "refusal error mirror must reject unknown fields"
            );
        }
    }

    // credential.get_scoped, in the exact shape broca sends it. This connection belongs to the
    // test process, so it opens routes as a `Direct` principal that no grant can cover, and the
    // vault must refuse a credential that EXISTS with the same not_found it gives an unknown id.
    // That is the refusal broca's scoped-read message is written for, and the probe proves the
    // vault accepts these request bytes (a params mismatch would come back as an Error frame or
    // invalid_params, not not_found). The success reply is the same result type as
    // credential.get's, which the handle probe above pins; a test process cannot reach it here,
    // because a Reserved principal needs a launch nonce only the daemon's supervisor can issue.
    let reply = timeout(
        Duration::from_secs(10),
        conn.route_request(
            &route,
            serde_json::to_vec(&json!({
                "method": "credential.get_scoped",
                "params": {"credential_id": "apikey:wire-probe", "min_ttl_ms": 600_000}
            }))
            .unwrap(),
        ),
    )
    .await
    .expect("live credential.get_scoped probe must answer")
    .unwrap();
    let body = reply
        .get("result")
        .expect("credential.get_scoped result envelope");
    let refusal: StrictVaultRefusal = assert_vault_shape(body);
    assert_eq!(
        refusal.error.code, "not_found",
        "an ungranted principal must get not_found, whether or not the credential exists"
    );
    assert_eq!(refusal.error.class, "permanent");
}
