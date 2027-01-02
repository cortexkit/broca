//! The broca subc module serve binary.
//!
//! Lifecycle (the canonical module handshake): read `--subc <connection-file>`,
//! HMAC-authenticate as a client to subc, HELLO-register the manifest, then serve the
//! frame loop (route.bind → ack, session.*/run.* route requests → the coordinator).
#![forbid(unsafe_code)]
// Test rigs spawn the store actor directly, so the binary's test build proves its future is Send.
#![cfg_attr(all(test, feature = "test-clock"), recursion_limit = "256")]

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::{Duration, Instant};

use broca_module::{
    chat_parts::PartFolder, executor::RunExecutor, store_open::StoreRuntimeSetup, LineageRegistry,
};
use broca_module_serve::{
    bus_events::StoreRunEvents, settings::Settings, spawn_catalog_poll, CatalogPoller,
    ConsumerRoutes, ServeEnd, ServeIoError,
};
use broca_store::SqliteStore;
use broca_subc::{SubcConnection, SubcToolPlane};
use cortexkit_cli_output::{errln, out, outln};
use subc_protocol::SUBC_MODULE_ID_ENV;
use subc_transport::{authenticate_client, connection_file};
use tokio::net::TcpStream;

mod doctor;
mod log_crate_policy;
mod restore_command;
mod restore_start;
mod state_format;
#[cfg(all(test, feature = "test-clock"))]
mod store_runtime_wiring_tests;

const DEFAULT_MODULE_ID: &str = "broca";
const AUTH_DEADLINE: Duration = Duration::from_secs(2);
/// The registration channel exists once per process, so its handshake can't be tried again. The
/// daemon has only just started broca, often together with every other module after a login.
const CHANNEL_AUTH_DEADLINE: Duration = Duration::from_secs(10);
/// How often a start tries each of its own connections to the daemon, and the pause in between.
/// One try gives the connect and the handshake two seconds each, which a slow computer can miss
/// while all modules start at once. Few and quick tries, because a daemon that is gone must not
/// keep this process, and the lock on its data folder, in the way of the next one.
const CONNECT_TRIES: u32 = 4;
const CONNECT_PAUSE: Duration = Duration::from_millis(250);
const EMBEDDED_ENGRAM_CATALOG: &[u8] = include_bytes!("../../../engram-catalog.json");
/// Maximum time a credential-resolving call keeps STARTING work toward the credentials module:
/// waiting for it to register, and retrying its temporary route-open refusals. Boot never spends
/// this budget, and it stays below the 10-second response deadline a caller of broca ordinarily
/// waits, so an absent or restarting credentials module reaches that caller as a typed vault
/// error instead of a transport timeout.
///
/// It does not cut off a route open already in flight: that one may run to
/// `broca_subc::ROUTE_OPEN_ATTEMPT_TIMEOUT` (15s), because the daemon can legitimately take up to
/// 12s to relay the bind. Shrinking this budget would not shorten that wait, only start fewer
/// opens. When a bind is that slow the caller may time out first, but the route that opens is
/// cached, so the caller's next attempt finds it ready rather than binding again.
const VAULT_READY_TIMEOUT: Duration = Duration::from_secs(5);
/// How long a start waits for the previous process's System One batch owners to let go of
/// their locks before it leaves their batches claimed.
const SYSTEM_ONE_RELEASE_WAIT: Duration = Duration::from_secs(5);
/// How long after a start the one-time lease file sweep waits, so boot recovery and the first
/// sends read the session store before it lists every session's head.
const LEASE_SWEEP_DELAY: Duration = Duration::from_secs(300);

/// Set from the first database a start opens until the start serves. An error in between may come
/// from damage that no open noticed.
static OPENING_DATABASES: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

fn main() -> Result<ExitCode, Box<dyn std::error::Error>> {
    // Before any thread starts and any large buffer is freed. See the function for why.
    broca_memory_relief::map_large_buffers();
    // Doctor owns stdout and must run before TLS, diagnostics, launch handoff, argument parsing,
    // logging, settings or any store can initialize. In particular, a discovery check cannot take
    // the state-root lock or create a log segment merely by inspecting a stopped installation.
    if std::env::args_os().nth(1).as_deref() == Some(std::ffi::OsStr::new("doctor")) {
        let args: Vec<_> = std::env::args_os().skip(2).collect();
        return Ok(doctor::run(&args));
    }
    let mut args = std::env::args_os().skip(1);
    match args.next().as_deref().and_then(std::ffi::OsStr::to_str) {
        Some("--causes") if args.next().is_none() => {
            println!(
                "{}",
                serde_json::to_string(&restore_command::CAUSES.to_list())?
            );
            return Ok(ExitCode::SUCCESS);
        }
        Some("restore") => {
            let (call, since_ms) = match cortexkit_restore::call::Call::parse_with_since(args) {
                Ok(parsed) => parsed,
                Err(error) => error.exit_process(),
            };
            return Ok(run_runtime(restore_command::run(&call, since_ms))?);
        }
        _ => (),
    }
    broca_provider::tls::install_crypto_provider();
    let startup_at = Instant::now();
    broca_module::diagnostics::initialize();
    broca_module_serve::serve::initialize_session_readers();
    let served = run_runtime(serve_main(startup_at))?;
    // Returning an error only prints it on stderr, so without this line broca's log ends with no
    // reason for the stop. Before the logger is installed the line goes nowhere.
    if let Err(error) = &served {
        tracing::error!(target: "lifecycle", %error, "ck-broca stops because of an error");
        if OPENING_DATABASES.load(std::sync::atomic::Ordering::Relaxed) {
            if let Ok(root) = broca_module_serve::state_root::resolve_state_root() {
                broca_module_serve::start_databases::note_failed_start(&root, error);
            }
        }
    }
    served?;
    Ok(ExitCode::SUCCESS)
}

fn run_runtime<F: std::future::Future>(work: F) -> std::io::Result<F::Output> {
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder
        .on_thread_start(broca_owner_only::thread::protect_current_thread_or_exit)
        // A model step is one deep chain of futures, and an overflow ends the whole process. Tokio's
        // default is 2 MiB. Only the pages a thread touches take memory. Tests get the same size
        // from `.cargo/config.toml`.
        .thread_stack_size(8 * 1024 * 1024)
        .enable_all();
    let runtime = builder.build()?;
    let result = runtime.block_on(work);
    // The main future explicitly joins durability work before returning. Startup export
    // catch-up is replayable from the durable outbox, and archive prewarm is only a cache;
    // neither may prolong process exit through Tokio's implicit blocking-pool join.
    runtime.shutdown_background();
    Ok(result)
}

struct StartupPhases {
    started: Instant,
    phase_started: Instant,
}

impl StartupPhases {
    fn finished(&mut self, phase: &'static str) {
        let now = Instant::now();
        tracing::debug!(
            target: "lifecycle",
            phase,
            elapsed_ms = now.duration_since(self.phase_started).as_millis() as u64,
            "startup phase complete"
        );
        self.phase_started = now;
    }
}

async fn serve_main(startup_at: Instant) -> Result<(), Box<dyn std::error::Error>> {
    // READ THE LAUNCH NONCE BEFORE ANYTHING ELSE. The daemon hands it over as an inherited pipe
    // (named by SUBC_LAUNCH_NONCE_FD), and that descriptor stays inheritable until it is read:
    // a process spawned before this line would inherit the pipe and could read broca's secret.
    // The accessor reads it once, closes it and caches the answer; HELLO and every route open
    // later ask the same accessor and get the cached value. An error is reported below, once the
    // logger exists, rather than here, so the probes that follow keep working in a shell that
    // inherited the variable without the pipe.
    let launch_nonce = subc_os::launch_nonce();
    // TAKE THE REGISTRATION CHANNEL NOW TOO, for the same reason: the daemon's socket for broca
    // stays inheritable until it is taken. broca registers over it when the daemon gave one; see
    // `broca_subc::registration`. Its errors are reported once the logger exists, below.
    let registration_channel = broca_subc::registration::adopt();
    // Reject stray invocations before opening logs or reading config: discovery probes are
    // not daemon boots and must not leave records in the operator's production log.
    let args = parse_launch_args(std::env::args_os().skip(1)).unwrap_or_else(|error| {
        errln!("ck-broca: {error}\nRun 'ck-broca --help' for usage.");
        std::process::exit(2);
    });
    let conn_path = match args {
        LaunchArgs::Help => {
            out!("{USAGE}");
            return Ok(());
        }
        LaunchArgs::Version => {
            outln!("ck-broca {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        LaunchArgs::WalKnownFeatures => {
            // Placement must never accept a partial list of storage features.
            let mut names: Vec<_> = broca_records::floor::placement_features().collect();
            names.sort_unstable();
            let list: String = names.iter().map(|name| format!("{name}\n")).collect();
            cortexkit_cli_output::write_all(list.as_bytes())
                .map_err(|error| format!("could not write the storage feature list: {error}"))?;
            return Ok(());
        }
        LaunchArgs::Manifest => {
            // `ck daemon lint` reads this to check the capability grammar and protocol version:
            // the manifest HELLO would send, as one JSON line, built without the daemon,
            // settings or state. Only `ready` differs: registration adds it, this leaves it out.
            let manifest = broca_module_serve::serve::hello_manifest(
                &launch_module_id(),
                &launch_consumer_routes(launch_mock_provider_path()),
            );
            let mut line = serde_json::to_vec(&manifest)?;
            line.push(b'\n');
            cortexkit_cli_output::write_all(&line)
                .map_err(|error| format!("could not write the module manifest: {error}"))?;
            return Ok(());
        }
        LaunchArgs::Daemon(path) => path,
    };
    // BROCA RESOLVES ITS OWN MODULE ID AND THE LOGGER USES THAT ANSWER. Reading the variable
    // here rather than letting the logging crate read it again is the whole point: the crate's
    // zero-argument constructor REFUSES when `SUBC_MODULE_ID` is absent, which would replace
    // the documented fallback below with a hard failure. An operator running this binary by
    // hand to check a config -- the case the provider-override boot test stands for -- would
    // then be told the module id is missing instead of what is wrong with their config. One
    // variable, one reader, and the fallback stays where it is documented.
    let module_id = launch_module_id();
    // INSTALL THE LOGGER BEFORE ANYTHING THAT CAN LOG, which is everything below this line.
    // The next statement is one of them: loading the archive config warns when the retention
    // knob is set below the safe floor, and a subscriber installed any later would drop that
    // record with nothing to show it had been written. Checked rather than assumed -- the
    // provider-override load only returns errors, but
    // `WalArchiveConfig::parse` really does warn.
    //
    // It goes after argument validation and the fast probes: neither a usage refusal nor
    // a provenance query should create a log segment.
    //
    // KNOWN GAP: this constructor does not read the daemon's retention knobs
    // (`CK_LOG_MAX_AGE_DAYS`, `CK_LOG_ALARM_SEGMENT_MB`), so segments keep cortexkit-log's
    // default age window and oversize alarm. Only `Config::from_env` reads them, and that is
    // the same constructor that insists on naming the module itself. cortexkit-log 0.3.2 adds
    // `with_env_retention`, which applies those knobs to a config the caller has already
    // named; adopt it there and this paragraph goes away.
    //
    // The logger makes its own `logs` folder readable only by the owner, but the folders above it
    // as the process umask says, which on some Linux systems lets the owner's group in. The one
    // above it is the state root, unless BROCA_STATE_ROOT names another, so that is made first.
    // If it can't be made, its lock says so below, where the message reaches the log.
    if let Ok(root) = broca_module_serve::state_root::resolve_state_root() {
        let _ = broca_module_serve::state_root_lock::create_root_if_missing(&root);
    }
    // The guard is bound for the whole of `main`: dropping it stops logging, so this must not
    // become a `let _ =`.
    let _log = cortexkit_log::init_with_crates(
        cortexkit_log::Config::for_module(&module_id),
        log_crate_policy::for_broca(),
    )?;
    let mut startup = StartupPhases {
        started: startup_at,
        phase_started: startup_at,
    };
    startup.finished("launch_handoff_and_logger");
    // A descriptor that was named but could not be read (empty, closed, not the named pipe) means
    // the handoff went wrong. Refuse to start, with the accessor's own message, and never fall
    // back to the environment copy: that would hide the broken handoff, and in a process that
    // inherited the variable from a module it would let that process act as broca.
    if let Err(error) = &launch_nonce {
        tracing::error!(
            target: "lifecycle",
            error = %error,
            "refusing to start: launch nonce unavailable",
        );
        return Err(ServeIoError(format!("launch nonce: {error}")).into());
    }
    // A channel the daemon handed over that can't be used stops the start, as a broken nonce
    // handoff does: registering over the connection file instead would hide it.
    let registration_channel = match registration_channel {
        Ok(channel) => channel,
        Err(error) => {
            tracing::error!(
                target: "lifecycle",
                error = %error,
                "refusing to start",
            );
            return Err(ServeIoError(error).into());
        }
    };
    if let Some(refusal) = broca_subc::registration::refusal() {
        tracing::warn!(target: "lifecycle", %refusal, "registration channel not adopted; registering with the launch nonce");
    }
    // Before any broca.jsonc loader: each of them reads a missing file as "no overrides".
    broca_module_serve::config_home::require_explicit_file(
        broca_module_serve::cache_routing::CONFIG_PATH_ENV,
        "broca.jsonc",
    )
    .map_err(ServeIoError)?;
    // Where the session store, leases and run index live. Resolved before any connection is
    // made so a machine that cannot place its durable state refuses to start by name instead
    // of first registering and then failing. See `state_root` for the rule, and for why the
    // location is a contract with astrocyte rather than a private choice. Resolving writes
    // nothing.
    let state_root = broca_module_serve::state_root::resolve_state_root()
        .map_err(|e| ServeIoError(e.to_string()))?;
    #[cfg(all(windows, feature = "test-clock"))]
    hold_test_registration(&state_root).await?;
    // broca's settings, read once: every component they shape reads its own section from here.
    // broca registers first, and takes the daemon's settings when the daemon manages them;
    // then it never reads the file. Under a daemon that doesn't, it reads broca.jsonc.
    let mock_provider_path = launch_mock_provider_path();
    // One broca per state root: take the lock before settings arrive and before any store opens.
    let root_lock = lock_state_root(&state_root)?;
    startup.finished("state_root_lock");
    // Retry delays, listings and connections from before a laptop's sleep are checked again after
    // it only when someone notices the wake.
    tokio::spawn(broca_core::clock::watch_for_wakes());
    let catalog_trust = broca_module_serve::CatalogTrustReader::open_locked(&state_root).await;
    // A profiling build answers heap snapshot requests from a folder in its state root, so it
    // starts only once this process holds the root.
    #[cfg(feature = "heap-profile")]
    broca_heap_profile::start(state_root.join("heap-profile"));
    let (settings, gated) = match start_gated(
        &conn_path,
        registration_channel,
        &module_id,
        mock_provider_path,
        &mut startup,
    )
    .await?
    {
        Some(started) => started,
        None => return Ok(()),
    };
    let session_storage =
        broca_module_serve::config::SessionStorageConfig::from_settings(&settings)
            .map_err(ServeIoError)?;
    // Before any session opens: every sync the session store makes follows it.
    broca_session_store::durable::configure_full_flush(
        broca_module_serve::config::StorageSyncConfig::from_settings(&settings)
            .map_err(ServeIoError)?
            .full_flush,
    );
    let backup_classes = broca_module_serve::session_class::BackupClasses::from_settings(&settings)
        .map_err(ServeIoError)?;
    let provider_overrides =
        broca_module_serve::provider_overrides::ProviderOverrides::from_settings(&settings)
            .map_err(ServeIoError)?;
    // System One's provider endpoints honour the same boot override a chat
    // provider does.
    let typesafe_base_url = provider_overrides.base_url("typesafe").map(str::to_owned);
    let openai_decisions_base_url = provider_overrides
        .base_url(broca_module_serve::system_one::openai_decisions::PROVIDER_ID)
        .map(str::to_owned);
    let workers_ai_base_url = provider_overrides
        .base_url(broca_module_serve::system_one::workers_ai::PROVIDER_ID)
        .map(str::to_owned);
    let part_folders = broca_module_serve::part_folders::part_folders();
    let stop_signal = shutdown_signal()?;
    // The restore needs the service registration, but must finish before the
    // databases, session recovery or any work from a previous run can start.
    let outgoing_receipts = match Box::pin(restore_start::complete(root_lock, &gated, &conn_path))
        .await
    {
        Ok(snapshot) => snapshot,
        Err(error) => {
            // While a restore is running, the module stays unready and the transaction
            // writes progress markers for the service. Serve diagnostics only after it stops.
            tracing::error!(target: "lifecycle", %error, "chat restore blocked startup");
            let controls = broca_module_serve::serve::serve_blocked(
                &conn_path,
                gated.connection,
                gated.registration,
                &module_id,
                gated.consumer_routes,
                &state_root,
                broca_module_serve::serve::StartupBlock::RESTORE,
            );
            return tokio::select! {
                _ = stop_signal => die_as_signalled(),
                end = controls => match end? {
                    ServeEnd::Goodbye => Ok(()),
                    end => Err(ServeIoError(format!("lost the diagnostic connection: {}", end.label())).into()),
                },
            };
        }
    };
    // Refuse unsupported markers before the stall log or any durable store is opened.
    state_format::prepare(&state_root).map_err(ServeIoError)?;
    let _stall_watchdog = broca_module_serve::stall::start(&state_root)?;
    // An optional provider base_url override (the mock/openai-compatible path; e.g. aimock).
    // When unset, the run's model id is resolved through the catalog.
    let provider_base_url = std::env::var("BROCA_PROVIDER_BASE_URL")
        .ok()
        .filter(|v| !v.trim().is_empty());
    // `mock_provider_path` (read at start): whether a mock/openai-compatible base_url override is
    // set. On that path every run authenticates with AuthMode::None, so the vault is never
    // consulted (and a mock rig runs no credentials module to open it against). Gates the vault
    // connection below.

    // Real provider calls use a second outbound consumer connection for handle-keyed vault
    // credentials. Mock providers need no credential route.

    // EVERY OUTBOUND MODULE ID COMES FROM HERE, and so does the manifest's `consumes`
    // declaration, which is handed the same struct below. Routes below read these fields
    // rather than re-reading the environment, so what broca declares and what it dials
    // cannot diverge.
    //
    // - tool_module: the default provider the SubcToolPlane dispatches tools to.
    // - vault_module: present only when a real provider call will resolve credentials from
    //   the vault.
    // Per-session context-management defaults. A malformed section refuses boot by name, like
    // the provider overrides: a default that silently fell back to "none" would let sessions
    // reach the window their operator believed was managed.
    let context_management =
        broca_module_serve::context_management::ContextManagementConfig::from_settings(&settings)
            .map_err(ServeIoError)?;
    // The `account_selection` section: which routing module new runs ask for their provider
    // account, and the switch that bypasses it. A malformed section refuses boot by name.
    let account_selection =
        broca_module_serve::account_routing::AccountSelectionConfig::from_settings(&settings)
            .map_err(ServeIoError)?;
    // How a Claude refusal is handled (`anthropic_fallbacks.mode`). A malformed block refuses
    // boot by name, like the sections above; without one, the mode is `client`.
    let anthropic_fallbacks =
        broca_module_serve::config::AnthropicFallbackConfig::from_settings(&settings)
            .map_err(ServeIoError)?;
    let account_limit_pause =
        broca_module_serve::config::AccountLimitPauseConfig::from_settings(&settings)
            .map_err(ServeIoError)?;
    // HELLO already fixed what broca consumes, before the settings were known.
    let consumer_routes = gated.consumer_routes.clone();
    // How long an idle lineage holds its lease before the coordinator closes it. A real
    // operational parameter: a server hosting many sessions wants a short value to free leases
    // quickly; a desktop wants longer to avoid the cost of restarting a closed session.
    // Default 30s. Read from the environment for now (same pattern as BROCA_PROVIDER_BASE_URL);
    // the long-term home is the module's config file.
    // A NON-EMPTY but unparseable value is a misconfiguration — fail loud at startup rather
    // than silently falling back to the default (which would hide the operator's mistake).
    let idle_ttl = match std::env::var("BROCA_IDLE_TTL_MS") {
        Ok(v) if v.trim().is_empty() => None,
        Ok(v) => Some(Duration::from_millis(v.trim().parse::<u64>().map_err(
            |_| {
                ServeIoError(format!(
                    "BROCA_IDLE_TTL_MS must be a non-negative integer (ms), got {v:?}"
                ))
            },
        )?)),
        Err(_) => None,
    };
    startup.finished("validate_settings_and_state_format");

    // The module holds TWO subc roles in this one process: it serves session.* as a MODULE
    // (the inbound connection below), AND dispatches tools as a CONSUMER (this outbound
    // connection). The LLM provider is NOT subc — it's a direct HTTP/SSE call the executor
    // makes. One SHARED consumer connection carries per-session tool routes; the executor
    // frees a session's route on close (so the shared connection doesn't leak channels).
    // Every long-lived consumer connection follows the daemon's catalog generation, so the
    // catalog is read again only when it changed (`SubcConnection::follow_catalog`).
    let tool_conn = Arc::new(connect_to_daemon(&conn_path, "tool-plane consumer connect").await?);
    tool_conn.follow_catalog();
    // Whether the daemon admits routes under scopes (`scopes/v1`) decides how an unstamped
    // send into a scoped session is refused. When the question cannot be asked, serve falls
    // back to the same list in its own connection's HELLO_ACK.
    let daemon_capabilities = match tool_conn.server_capabilities().await {
        Ok(capabilities) => Some(capabilities),
        Err(error) => {
            tracing::warn!(
                target: "scope",
                error = %error,
                "server.describe failed, reading scopes/v1 from HELLO_ACK instead",
            );
            None
        }
    };
    let plane = SubcToolPlane::new(tool_conn, consumer_routes.tool_module.clone());
    startup.finished("tool_consumer_and_capabilities");

    // The coordinator: a registry over the session store, the file leases and the run index.
    // The module owns its state_root: the leases and the session store are its durability
    // domain, and the session store is the system of record for runs. The run index holds
    // session refs and export facts beside it, and is the only record of scope reservations.
    //
    // `state_root` was resolved at startup: BROCA_STATE_ROOT when set, otherwise the durable
    // data home, `<data home>/cortexkit/broca`, and never the daemon's runtime directory, whose
    // files cleanup removes. Astrocyte reads `run-index.db` at that data-home path, so the
    // default location is a contract with another module, not a local preference.
    // Create the state root up front so the SQLite run index can open its file (the file
    // stores create their own subdirs lazily, but SqliteStore::open needs the dir to exist).
    create_state_directories(&state_root)?;
    // The catalog only guides external backup capture; a filesystem refusal must not take
    // session service offline.
    if let Err(error) = write_engram_catalog(&state_root) {
        tracing::error!(
            target: "engram",
            path = %state_root.join("engram-catalog.json").display(),
            error = %error,
            "could not publish the backup catalog; continuing to serve",
        )
    }
    let lease_store = Arc::new(broca_core::session_leases(&state_root));
    // The session classes whose new sessions start in the backed-up root.
    let backup_class_names = backup_classes.0.clone();
    startup.finished("state_directories_and_backup_catalog");

    // The provider-held runtime: the slots a held call waits in, and the intake that pulls each
    // provider's late results under broca's own principal and hands them to the run's batch.
    // Its feeds ride a consumer connection of their own, apart from the tool routes. Installing
    // this runtime declares held-reply support on dispatch routes in every build.
    let feed_conn = Arc::new(connect_to_daemon(&conn_path, "late-results consumer connect").await?);
    startup.finished("late_results_consumer_connect");
    feed_conn.follow_catalog();
    // The daemon answers scope.describe only on a registered module's connection. The serve
    // loop attaches the describer used by both the tool plane and held releases once registered.
    let scope_describer = Arc::new(broca_subc::ModuleScopeDescriber::new());
    let held_resumer = Arc::new(broca_module_serve::held_runtime::LateBoundResumer::default());
    let held_routes = Arc::new(broca_module_serve::held_runtime::FeedRoutes::new(
        Arc::clone(&feed_conn),
        broca_module::late_results_puller::LateResultsIntake::feed_identity(&state_root),
        scope_describer.clone(),
    ));
    let database_started_at = std::time::SystemTime::now();
    let databases = broca_module_serve::start_databases::StartDatabases::begin(
        broca_module_serve::start_databases::LOCK_WAIT,
    );
    databases.check_after_failed_start(&state_root);
    OPENING_DATABASES.store(true, std::sync::atomic::Ordering::Relaxed);
    // Let the previous process release its SQLite lock before an open error can trigger a rebuild.
    databases.wait_for_lock(&state_root.join(broca_module_serve::held_runtime::LATE_RESULTS_DB));
    let held_runtime = broca_module_serve::held_runtime::HeldRuntime::build(
        &state_root,
        feed_conn
            .consumer_module_id()
            .map(str::to_owned)
            .unwrap_or_default(),
        held_routes.clone(),
        held_routes.clone(),
        held_resumer.clone(),
    )
    .map_err(|e| ServeIoError(format!("open late-results store: {e}")))?;
    held_runtime.install_held_release(held_routes.clone());
    startup.finished("late_results_store_open");
    held_runtime.publish_for_health();
    let plane =
        plane.with_provider_held_support(held_runtime.store.clone(), held_runtime.slots.clone());
    // The plane saves the whole text of tool results that are cut, and retention removes it again.
    let output_folder = broca_module_serve::state_root::output_folder();
    let plane = match &output_folder {
        Some(folder) => plane.with_output_folder(folder.clone()),
        None => plane,
    };
    let plane = Arc::new(plane);
    plane.set_scope_describer(scope_describer.clone());
    startup.finished("late_results_io_install");
    let index =
        Arc::new(state_format::open_run_index(&state_root, &databases).map_err(ServeIoError)?);
    let run_index = Some(Arc::clone(&index));
    startup.finished("run_index");
    // Load the last-known-good before any admission is possible. The fetch leg gets its own
    // consumer connection, but construction performs no fusiform route.open; only the detached
    // poll below can dial that sibling module.
    broca_module_serve::diagnostics::install(state_root.clone());
    let catalog_cache = Arc::new(
        broca_catalog::CatalogCache::open(state_root.join("catalog/fusiform-lkg.json"))
            .with_feature_floor(state_root.join(broca_records::FEATURE_FLOOR_FILENAME)),
    );
    if let Some(error) = catalog_cache.lkg_load_error() {
        tracing::warn!(
            target: "catalog",
            error = %error,
            "catalog LKG could not be loaded; admission will refuse until a poll succeeds",
        )
    }
    if catalog_cache.snapshot().is_ok() || catalog_cache.lkg_load_error().is_some() {
        // Reading the saved copy freed several times what its index holds. The first run of the
        // relief hook, below, gives those pages back. A start without a copy leaves that turn to
        // the first poll.
        broca_memory_relief::note_freed();
    }
    broca_catalog::install_global_catalog_cache(Arc::clone(&catalog_cache));
    let catalog_conn = Arc::new(connect_to_daemon(&conn_path, "catalog consumer connect").await?);
    catalog_conn.follow_catalog();
    let catalog_identity = broca_protocol::BindIdentity::new(
        state_root.to_string_lossy().to_string(),
        "broca",
        "catalog-refresh",
    );
    catalog_trust.attach_status(catalog_conn.clone(), catalog_identity.clone());
    // Overrides the catalog does not serve are named once, against a loaded catalog: now when
    // a last-known-good copy is loaded, otherwise after the first successful refresh.
    let catalog_poller = CatalogPoller::new(
        catalog_conn,
        catalog_identity,
        Arc::clone(&catalog_cache),
        Some(catalog_trust.clone()),
    );
    let catalog_poller = if broca_session_loop::paid_extras::enabled() {
        catalog_poller.with_credit_prices()
    } else {
        catalog_poller
    };
    let catalog_poller = Arc::new(provider_overrides.report_unserved(
        &catalog_cache,
        catalog_poller,
        broca_module_serve::provider_overrides::warn_unserved_provider_override,
    ));
    let _catalog_poll = spawn_catalog_poll(catalog_poller.clone());
    startup.finished("catalog_snapshot_and_consumer");

    // The retired method file is only checked for presence, never opened.
    let _obsolete_methods = method_config_for_launch(mock_provider_path, || {
        broca_module_serve::MethodConfig::load_resolved(
            broca_module_serve::MethodConfig::default_path(),
        )
    })
    .map_err(ServeIoError)?;

    // Admission and execution use the same role adapter and consumer connection. Hook routes
    // are cached by caller session, independently of the tool plane's dispatch routes.
    // Compaction shares this connection but owns a separate role-route cache and channels.
    let plan_conn = Arc::new(connect_to_daemon(&conn_path, "fetch-plan consumer connect").await?);
    plan_conn.follow_catalog();
    let tool_route_health_plane = Arc::clone(&plane);
    let executor_impl =
        executor::LiveLoopExecutor::new(state_root.clone(), plane, provider_base_url)
            .with_runner_module(module_id.clone());
    let mut executor_impl = executor_impl
    .with_provider_held_lifecycle(held_runtime.slots.clone())
    .with_hook_plane(Arc::new(
        broca_subc::SubcHookPlane::new(plan_conn.clone())
            .with_scope_describer(scope_describer.clone()),
    ))
    .with_provider_overrides(provider_overrides)
    .with_claude_code_install_id(
        match broca_module_serve::claude_code_identity::load_or_create_install_id(&state_root) {
            Ok(install_id) => Some(install_id),
            Err(error) => {
                // Without an install id there is no stable device id, so OAuth episodes are
                // admitted without the Claude Code persona rather than with an unstable one.
                tracing::warn!(%error, "Claude Code install id unavailable; OAuth runs omit the persona");
                None
            }
        },
    );
    let cache_table =
        broca_module_serve::CacheTtlTable::from_settings(&settings).map_err(ServeIoError)?;
    executor_impl = executor_impl.with_cache_table(cache_table);
    // Both content-filter fallback switches, read above with the other early config so the
    // refusal mapping can take its own switch from the same block.
    executor_impl = executor_impl.with_anthropic_fallbacks(anthropic_fallbacks);
    executor_impl =
        executor_impl.with_max_same_account_wait(account_limit_pause.max_same_account_wait);
    let send_list = if broca_module_serve::catalog_trust::ENFORCED {
        use broca_module_serve::catalog_trust::SendList;
        let send_list = SendList::new(catalog_trust.clone(), catalog_poller);
        executor_impl = executor_impl
            .with_catalog_trust(catalog_trust.clone())
            .with_send_list(send_list.clone());
        Some(send_list)
    } else {
        None
    };
    // One log of each sign-in's vault charge-basis answer, shared by the listing cache and
    // System One's own vault client so neither repeats a line the other already wrote.
    let charge_basis_log = Arc::new(broca_module_serve::account_routing::ChargeBasisLog::default());
    let listing_cache = Arc::new(
        broca_module_serve::account_routing::ListingCache::with_charge_basis_log(Arc::clone(
            &charge_basis_log,
        )),
    );
    // Sessions and System One's own batches ask the spending service over one connection.
    let budget_client = spend_budget::Client::new(
        plan_conn.clone(),
        broca_protocol::BindIdentity::new(&state_root, "broca", "budget"),
        scope_describer.clone(),
        listing_cache.clone(),
    );
    let waits_for_spending_checks = broca_module::spend_card::waits_for_spending_checks();
    let spend_budget = Arc::new(if waits_for_spending_checks {
        budget_client.start_locked(&state_root).await?
    } else {
        budget_client
    });
    executor_impl = executor_impl.with_spend_budget(spend_budget.clone());
    startup.finished("plan_consumer_and_executor");
    let mut vault_gauge = broca_module_serve::serve::VaultGauge::not_in_use();
    let mut classifier_router = None;
    // The routing client `llm.complete/v1` asks for its model, when broca reaches routing.
    let complete_routing: Option<Arc<broca_module_serve::account_routing::RoutingClient>>;
    // Where the session store's deployment key is read from: the vault, by grant. `None`
    // when the module reads no vault, so sessions kept in the session store stay refused.
    let mut store_key_source: Option<Arc<dyn broca_module_serve::store_key::DeploymentKeySource>> =
        None;
    let mut store_key_listing = None;
    // The vault's scoped-inventory watch and the listing it keeps current, started once the
    // registry can tell it when the module stops.
    let mut scoped_watch: Option<(
        Arc<dyn broca_module_serve::listing_watch::ScopedWatchSource>,
        Arc<broca_module_serve::account_routing::ListingCache>,
    )> = None;
    // System One's provider credentials. Without a vault (the mock provider path) their
    // requests carry none, as every run's do there.
    let mut system_one_credential: Arc<
        dyn broca_module_serve::system_one::credential::CredentialSource,
    > = Arc::new(broca_module_serve::system_one::credential::NoCredential);
    let mut workers_ai_credential: Arc<
        dyn broca_module_serve::system_one::credential::CredentialSource,
    > = Arc::new(broca_module_serve::system_one::credential::NoCredential);
    let mut openai_decisions_credential: Arc<
        dyn broca_module_serve::system_one::credential::CredentialSource,
    > = Arc::new(broca_module_serve::system_one::credential::NoCredential);
    // Open the vault only when a real provider call will actually be made. A mock base_url
    // path authenticates with AuthMode::None for every run (see `decide_auth`), so the vault
    // is unused there — skip it. The default is now the vault, but the mock path never needs
    // it, which keeps the mock-based e2e rigs (no credentials module) working unchanged.
    if let Some(vault_module) = consumer_routes.vault_module.clone() {
        // Every credential is read by grant, by credential id. The daemon deliberately never
        // opens the capability-handle file: the vault revokes this module's handles once no
        // placed build reads them, so a handle read here would fail for every run.
        store_key_listing = Some(Arc::clone(&listing_cache));
        let addressing = broca_module_serve::VaultAddressing::new(Arc::clone(&listing_cache));
        // A process-global identity for broca's vault calls, not a conversation identity.
        // Only harness/session travel in the wire bind; the local storage-root field is not sent.
        let vault_bind = broca_protocol::BindIdentity::new(
            state_root.to_string_lossy().to_string(),
            "broca",
            "vault",
        );
        let vault_conn = Arc::new(connect_to_daemon(&conn_path, "vault consumer connect").await?);
        vault_conn.follow_catalog();
        vault_gauge = broca_module_serve::serve::VaultGauge::disconnected();
        // A detached catalog watch keeps health truthful without delaying this module's own
        // HELLO: it polls until the credentials module is catalog-live, stamps the gauge, and
        // exits. Without the stamp an idle server would report a degraded vault forever, since
        // only real credential calls otherwise update the gauge. Actual vault calls overwrite
        // this reachability signal with call-outcome truth either way.
        let readiness_conn = Arc::clone(&vault_conn);
        let readiness_gauge = vault_gauge.clone();
        let readiness_module = vault_module.clone();
        tokio::spawn(async move {
            let mut warned = false;
            loop {
                let live = readiness_conn
                    .catalog_list()
                    .await
                    .map(|modules| {
                        modules
                            .iter()
                            .any(|module| module.module_id == readiness_module)
                    })
                    .unwrap_or(false);
                if live {
                    // Deliberately one-shot, so the retained CONNECTED state is STALE-ABLE: if
                    // claustrum later disappears nothing here notices, and health keeps saying
                    // connected until a real vault call stamps a failure. On a busy daemon that
                    // is the next admission needing credentials; on an idle one it is unbounded.
                    //
                    // Not fixed by polling forever: this gauge exists to keep health truthful
                    // WITHOUT idle IO, and a permanent catalog poll buys freshness for a window
                    // in which, by construction, no work is failing. What the reader gets
                    // instead is provenance. This stamp moves the state word only and never
                    // touches last_ok_ms, so health emits vault=connected with NO vault_ok_age_s.
                    // Connected WITHOUT an age means catalog-live was seen once and no call has
                    // ever succeeded; connected WITH a growing age means calls used to work and
                    // none has run since. Reading those two as the same green is the misreading.
                    readiness_gauge.stamp_ok_if_disconnected();
                    return;
                }
                if !warned {
                    tracing::warn!(
                        target: "credentials",
                        module = %readiness_module,
                        "credentials module is not catalog-live; serving with degraded health until it registers",
                    );
                    warned = true;
                }
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
        });
        // The vault consumer carries the shared unscoped routing route. A scoped session's
        // account selection instead uses the session's tool-plane consumer and scope.
        let routing = Arc::new(broca_module_serve::account_routing::RoutingClient::new(
            Arc::new(
                broca_module_serve::account_routing::SubcRoutingTransport::new(
                    Arc::clone(&vault_conn),
                    account_selection.routing_module.clone(),
                    broca_protocol::BindIdentity::new(
                        state_root.to_string_lossy().to_string(),
                        "broca",
                        "accounts",
                    ),
                ),
            ),
            account_selection,
        ));
        broca_module_serve::account_routing::publish_counters(routing.counters());
        broca_module_serve::usage_observe::start(
            Arc::clone(&vault_conn),
            broca_protocol::BindIdentity::new(
                state_root.to_string_lossy().to_string(),
                "broca",
                "quota",
            ),
        );
        // System One reads its provider keys by grant like a run does, on a vault route of its
        // own so its credential reads never queue behind a session's. The providers share it.
        let system_one_vault = Arc::new(broca_subc::VaultClient::new(
            Arc::clone(&vault_conn),
            &vault_module,
            &vault_bind,
            VAULT_READY_TIMEOUT,
        ));
        classifier_router = Some(broca_module_serve::system_one::Routing {
            client: routing.clone(),
            credentials: Arc::new(broca_module_serve::system_one::VaultRoutingCredentials(
                system_one_vault.clone(),
                Arc::clone(&charge_basis_log),
            )),
            module_id: "broca".into(),
        });
        let system_one_vault_credential = |credential_id: &str| {
            Arc::new(
                broca_module_serve::system_one::credential::VaultCredential {
                    client: Arc::clone(&system_one_vault),
                    credential_id: credential_id.to_owned(),
                    addressing: Some(addressing.clone()),
                },
            )
        };
        system_one_credential =
            system_one_vault_credential(broca_module_serve::system_one::typesafe::CREDENTIAL_ID);
        workers_ai_credential =
            system_one_vault_credential(broca_module_serve::system_one::workers_ai::CREDENTIAL_ID);
        openai_decisions_credential = system_one_vault_credential(
            broca_module_serve::system_one::openai_decisions::CREDENTIAL_ID,
        );
        // The deployment key is read on a route of its own, so its retries while the record is
        // missing never queue behind a run's credential read.
        store_key_source = Some(Arc::new(broca_subc::VaultClient::new(
            Arc::clone(&vault_conn),
            &vault_module,
            &vault_bind,
            VAULT_READY_TIMEOUT,
        )));
        // The inventory watch is held on a route of its own, so ending it closes only that route.
        scoped_watch = Some((
            Arc::new(broca_subc::VaultClient::new(
                Arc::clone(&vault_conn),
                &vault_module,
                &vault_bind,
                VAULT_READY_TIMEOUT,
            )),
            Arc::clone(&listing_cache),
        ));
        let client = broca_subc::VaultClient::new(
            vault_conn,
            &vault_module,
            &vault_bind,
            VAULT_READY_TIMEOUT,
        );
        // INFO: the startup census. It answers "which credentials does this process hold",
        // which is a question asked when something is already wrong -- so it must be IN the log,
        // and it is not itself a warning. No per-call log line is needed for the same purpose:
        // this line plus the durable resolved_credential_id on every export fact answers it.
        tracing::info!(
            target: "credentials",
            principal = %client.scoped_principal().unwrap_or_else(|| "nobody (no supervised consumer identity)".to_string()),
            "auth source = vault (every credential is read by grant; credentials resolved from listed rows)",
        );
        broca_module_serve::account_routing::publish_unmapped(listing_cache.unmapped());
        executor_impl = executor_impl.with_vault(executor::VaultAuth {
            client,
            addressing,
            methods: broca_module_serve::MethodConfig::from_listing(Arc::clone(&listing_cache)),
            gauge: vault_gauge.clone(),
            cache: executor::VaultLkgCache::following(Arc::clone(&listing_cache)),
            listing: Arc::clone(&listing_cache),
        });
        executor_impl = executor_impl.with_routing(routing);
        executor_impl.prime_account_listing();
    }
    startup.finished("vault_and_account_clients");

    executor_impl = executor_impl.with_context_management(context_management);
    let vault_auditor = executor_impl.vault_auditor();
    let gateway_listing = executor_impl.gateway_listing();
    let store_reader = run_index
        .clone()
        .map(|store| store as Arc<dyn broca_core::RunEventBodies>);
    let retention = Arc::new(
        broca_module::retention::RetentionService::new(&state_root, lease_store.clone())
            .map_err(|error| ServeIoError(format!("retention clock: {error}")))?,
    );
    executor_impl = executor_impl.with_compaction_plane(Arc::new(
        broca_subc::SubcCompactionPlane::new(plan_conn.clone())
            .with_scope_describer(scope_describer.clone()),
    ));
    let executor = Arc::new(executor_impl.with_clock(retention.clock.clone()));
    // The vault's plan end times are read on the same clock as the run's other deadlines.
    listing_cache.use_clock(retention.clock.clone());
    // The session store. Its runtime opens here, without the deployment key, and serves plain sessions from the
    // start; each encrypted session is served once its key loads from the vault. Without a
    // configured id, `store_key` follows the scoped listing for new encrypted data.
    let store_slot = Arc::new(
        broca_module::store_open::StoreSlot::awaiting_key(&state_root, None)
            .creating(session_storage.new_sessions()),
    );
    if store_key_source.is_some() {
        store_slot.expect_keys();
    }
    let sweep_store = Arc::clone(&store_slot);
    retention.set_exchange_sweeper(move |now, stopping| {
        let runtime = sweep_store.runtime();
        let unloaded = broca_session_store::keys::DeploymentKey::unloaded(None);
        let deployment = runtime
            .as_ref()
            .map_or(&unloaded, |runtime| runtime.deployment());
        broca_module_serve::store_replacement::sweep_exchanges(root_lock, deployment, now, stopping)
    });
    broca_module_serve::store_key::publish(Arc::clone(&store_slot));
    // Session writers hand durable run events to the bus service, which queues them for publication.
    let store_run_events = StoreRunEvents::new(index.clone());
    let mut store_setup = serving_store_setup(
        &state_root,
        &settings,
        executor.clone(),
        idle_ttl.unwrap_or(broca_module::actor::IDLE_TTL),
        index,
        &store_run_events,
        part_folders,
    )?;
    store_setup.outgoing_receipts = outgoing_receipts.map(Arc::new);
    if let Err(error) = store_slot.open_without_key(&store_setup).await {
        // Plain sessions stay unserved until the key loads, which opens the runtime again.
        tracing::warn!(
            target: "session_storage",
            error = %error,
            "the new storage could not be opened without its deployment key",
        )
    }
    startup.finished("open_session_store_without_key");
    let store_move_leases: Arc<dyn broca_core::LeaseStore> = lease_store.clone();
    // Both live hints and durable run events share this process's credential and broker link.
    let bus_connector = Arc::new(broca_module_serve::bus_events_nats::NatsConnector::new(
        broca_module_serve::bus_events_nats::CredentialHolder::new(plan_conn.clone()),
    ));
    let step_events = Arc::new(broca_module_serve::step_events::StepEvents::start_on_bus(
        bus_connector.clone(),
    ));
    // Account observations also go on the bus as route facts (routing 0.7.36 §8.1). A run's end
    // also stores its `run_finished` fact in the outbox, and routing's answer settles it there.
    if let Some(routing) = &classifier_router {
        routing.client.set_route_facts(bus_connector.clone());
        routing
            .client
            .set_route_fact_outbox(store_run_events.clone());
    }
    let mut opener_builder =
        broca_module::DefaultOpener::new(lease_store, executor.clone(), Arc::clone(&store_slot))
            .with_backup_classes(backup_class_names)
            .with_step_events(step_events.clone());
    if let Some(ttl) = idle_ttl {
        opener_builder = opener_builder.with_idle_ttl(ttl);
    }
    let registry = LineageRegistry::new_with_run_index(
        Arc::new(opener_builder),
        store_reader,
        &store_setup.part_folders,
    );
    registry.set_session_address_inventory(run_index.as_ref().unwrap().clone());
    registry.set_session_stopper(held_routes);
    let registry = Arc::new(registry);
    let _ended_cards = executor::ended_cards::install(
        &registry,
        &executor,
        &held_runtime.store,
        &spend_budget,
        &scope_describer,
    )
    .await;
    // `session.restore_from_backup` repairs sessions kept in the session store after their files
    // came back from a backup, holding each one it writes as a move does.
    registry.set_store_restorer(Arc::new(
        broca_module_serve::store_restore::StoreRestore::new(
            &state_root,
            Arc::clone(&store_slot),
            Arc::clone(&store_move_leases),
        ),
    ));
    // Deletes what sealed changes left behind in sessions kept in the session store that no actor
    // holds, such as finished workers' sessions (see `store_collect`). An actor collects the
    // session it serves itself.
    let _store_collect = tokio::spawn(
        Arc::new(
            broca_module::store_collect::StoreCollectSweep::for_registry(
                state_root.clone(),
                Arc::clone(&store_slot),
                Arc::clone(&store_move_leases),
                registry.as_ref().clone(),
            ),
        )
        .run(registry.stopping_signal()),
    );
    held_runtime.bind_stopping_signal(registry.stopping_signal());
    registry.set_tool_route_health(Arc::new(move |open| {
        tool_route_health_plane.tool_routes_health(open)
    }));
    retention.set_withdraw_before_delete(held_runtime.withdraw_before_delete());
    if let Some(folder) = output_folder {
        retention.set_output_folder(folder);
    }
    registry.set_retention_service(retention);
    startup.finished("session_registry_and_event_routing");
    // System One: decision models served in this process with no session. Its batch record
    // is kept in `system-one.db`, separate from the session inventory and its reservations.
    let llm_tools_config = broca_module_serve::config::LlmToolsConfig::from_settings(&settings)
        .map_err(ServeIoError)?;
    let llm_tools_identity = broca_protocol::BindIdentity::new(
        state_root.to_string_lossy().to_string(),
        "broca",
        "llm-tools",
    );
    let cerebellum = Arc::new(broca_subc::PrivateContentClient::new(
        plan_conn.clone(),
        llm_tools_identity.clone(),
    ));
    let system_one = {
        use broca_module_serve::start_databases::{decision_db_failed, DECISION_DB};
        let path = state_root.join(DECISION_DB);
        let store = databases
            .open_decision_store(&path, |path| broca_store::SystemOneStore::open(path))
            .map_err(|e| ServeIoError(format!("open System One batch store: {e}")))?
            .map(|store| {
                Arc::new(
                    store
                        .with_feature_floor(state_root.join(broca_records::FEATURE_FLOOR_FILENAME)),
                )
            });
        startup.finished("classifier_store_open");
        let config = broca_module_serve::system_one::Config::default();
        let openai_decisions =
            broca_module_serve::system_one::openai_decisions::OpenAiDecisions::new(
                openai_decisions_base_url.as_deref(),
                openai_decisions_credential,
                config.attempt_timeout,
            )
            .map_err(ServeIoError)?;
        let typesafe = broca_module_serve::system_one::typesafe::TypeSafe::new(
            typesafe_base_url.as_deref(),
            Arc::clone(&system_one_credential),
            config.attempt_timeout,
        )
        .map_err(ServeIoError)?;
        let workers_ai = |model_path: &'static str| {
            broca_module_serve::system_one::workers_ai::WorkersAi::new(
                workers_ai_base_url.as_deref(),
                model_path,
                Arc::clone(&workers_ai_credential),
                config.attempt_timeout,
            )
            .map(Arc::new)
            .map_err(ServeIoError)
        };
        let clef = workers_ai(broca_module_serve::system_one::workers_ai::CLEF_MODEL_PATH)?;
        let clef_flash =
            workers_ai(broca_module_serve::system_one::workers_ai::CLEF_FLASH_MODEL_PATH)?;
        let clairic = workers_ai(broca_module_serve::system_one::CLAIRIC_MODEL_PATH)?;
        let service = broca_module_serve::system_one::SystemOne::new(
            store,
            broca_module_serve::serve::process_launch_id(),
            Arc::new(broca_module_serve::system_one::LiveCatalog),
            {
                let typesafe = Arc::new(typesafe);
                vec![
                    broca_module_serve::system_one::ModelPin::jev(typesafe.clone()),
                    broca_module_serve::system_one::ModelPin::jev_1_14(typesafe.clone()),
                    broca_module_serve::system_one::ModelPin::jev_1_16(typesafe),
                    broca_module_serve::system_one::ModelPin::clef(clef),
                    broca_module_serve::system_one::ModelPin::clef_flash(clef_flash),
                    broca_module_serve::system_one::ModelPin::openai_decisions(Arc::new(
                        openai_decisions,
                    )),
                ]
            },
            config,
            registry.batches_in_flight_gauge(),
        );
        complete_routing = classifier_router
            .as_ref()
            .map(|routing| routing.client.clone());
        let service = if let Some(routing) = classifier_router {
            service.with_routing(routing)
        } else {
            service
        };
        let service = service.with_image_resolver(cerebellum.clone());
        let service = service
            .with_export(run_index.as_ref().unwrap().clone())
            .with_clairic(clairic)
            .with_spend_budget(spend_budget.clone());
        // Model tools may send only with a sign-in the vault lists as billed per token. Attached
        // after `with_clairic`, which this rebuilds, and before the tool forks are made, so
        // every fork inherits it. Without a vault the tools present no credential to check.
        let service = match &store_key_listing {
            Some(listing) => {
                let listing = Arc::clone(listing);
                service.with_tool_billing(Arc::new(move |id: &str| listing.charge_basis(id)))
            }
            None => service,
        };
        let service = if let Some(list) = send_list {
            service
                .with_catalog_trust(catalog_trust.clone())
                .with_send_list(list)
        } else {
            service
        };
        startup.finished("classifier_providers");
        // The previous process may still be closing its files, so the release waits a little
        // for a batch owner that holds its lock (see `release_abandoned_within`).
        let (service, (released, held)) = if service.store_damaged() {
            (service, (0, 0))
        } else {
            tokio::task::spawn_blocking(move || -> Result<_, ServeIoError> {
                match service.release_abandoned_within(SYSTEM_ONE_RELEASE_WAIT) {
                    Ok(counts) => Ok((service, counts)),
                    Err(error) => {
                        // Close the writer before the independent probe. On Unix closing a raw
                        // reader of the file can drop locks held by this process's writer.
                        let service = service.without_damaged_store();
                        if decision_db_failed(&path, &error) {
                            Ok((service, (0, 0)))
                        } else {
                            Err(ServeIoError(format!(
                                "release System One batches left running: {error}"
                            )))
                        }
                    }
                }
            })
            .await
            .map_err(|e| ServeIoError(format!("release System One batches left running: {e}")))??
        };
        if released > 0 {
            tracing::info!(target: "system_one", released,
                "released batches a previous process left running; their unanswered items are asked again on re-send");
        }
        if held > 0 {
            tracing::warn!(target: "system_one", held,
                "batches stay claimed while the previous owner holds its lock; the first re-send of each after that owner exits recovers the batch");
        }
        startup.finished("classifier_batch_recovery");
        Arc::new(service)
    };
    let _decision_workers = (!system_one.store_damaged()).then(|| {
        (
            system_one.spawn_routing_recovery(registry.stopping_signal()),
            system_one.spawn_sweeper(registry.stopping_signal()),
        )
    });
    // Private-content admission asks cerebellum whether a scope read the person's private
    // content and Basal which providers a flow's approved version allows. Both questions ride
    // the module connection `plan_conn` presents under broca's own principal; cerebellum and
    // Basal admit only `reserved:broca`.
    let llm_tools_asks = Arc::new(broca_module_serve::llm_tools::SubcAsks::new(
        cerebellum,
        Arc::new(broca_subc::FlowProvidersClient::new(
            plan_conn.clone(),
            llm_tools_identity.clone(),
        )),
    ));
    let grants_store = Arc::new(
        databases
            .open(&state_root.join("grants.db"), |path| {
                broca_store::grants::GrantsStore::open(path)
            })
            .map_err(|error| ServeIoError(format!("open grants store: {error}")))?
            .with_feature_floor(state_root.join(broca_records::FEATURE_FLOOR_FILENAME)),
    );
    startup.finished("llm_tools_store_open");
    let revoke_drain = Arc::new(broca_module_serve::grant_revokes::InitialDrain::default());
    let _grant_revokes = bus_connector.spawn_grant_revokes(
        grants_store.clone(),
        revoke_drain.clone(),
        registry.stopping_signal(),
    );
    let _routing_hints = bus_connector.spawn_routing_hints(registry.stopping_signal(), {
        let registry = registry.clone();
        move || registry.routing_changed()
    });
    let held_calls = Arc::new(broca_module_serve::llm_tools::held::HeldCalls::new(
        grants_store,
        broca_module_serve::serve::process_launch_id().into(),
    ));
    held_calls
        .expire_due(broca_module_serve::llm_tools::held::epoch_ms())
        .map_err(|error| ServeIoError(format!("recover held deadlines: {error}")))?;
    let _held_timers = held_calls.spawn_timers(registry.stopping_signal());
    let llm_tools = {
        let tools = broca_module_serve::llm_tools::LlmTools::new(
            Arc::new(system_one.fork_for_tools()),
            llm_tools_config,
            llm_tools_asks,
        );
        let tools = match &store_key_listing {
            Some(listing) => tools.with_listing(listing.clone()),
            None => tools,
        };
        match complete_routing {
            Some(routing) => {
                tools.with_complete(Arc::new(system_one.complete(routing, registry.clone())))
            }
            None => tools,
        }
    };
    let llm_tools = Arc::new(
        llm_tools.with_held(held_calls.clone()).with_consent(
            Arc::new(
                broca_module_serve::llm_tools::consent::Consent::new(
                    held_calls.store.clone(),
                    Arc::new(broca_module_serve::llm_tools::consent::SubcConsentIo::new(
                        plan_conn.clone(),
                        llm_tools_identity,
                        scope_describer.clone(),
                    )),
                )
                .with_revoke_drain(revoke_drain),
            ),
            registry.stopping_signal(),
        ),
    );
    llm_tools
        .recover_authorized()
        .map_err(|error| ServeIoError(format!("recover authorized held calls: {error}")))?;
    llm_tools
        .recover_consent()
        .map_err(|error| ServeIoError(format!("recover consent cards: {error}")))?;
    startup.finished("llm_tools_recovery");
    let door = Arc::new(broca_subc::session_door::SessionDoorClient::new(
        plan_conn.clone(),
        broca_protocol::BindIdentity::new(state_root.clone(), "broca", "agent-data"),
    ));
    let agent_data = Arc::new({
        let legacy = run_index.as_ref().unwrap();
        broca_module_serve::agent_data::AgentDataService::new(
            state_root.clone(),
            registry.as_ref().clone(),
            legacy.clone(),
            door,
        )
    });
    let phase_started = std::time::Instant::now();
    agent_data
        .reconcile_boot()
        .await
        .map_err(|error| ServeIoError(format!("agent-data boot recovery: {}", error.message)))?;
    tracing::info!(target: "lifecycle", elapsed_ms = phase_started.elapsed().as_millis() as u64,
        "agent-data boot recovery complete");
    startup.finished("agent_data_recovery");
    let retention_sweep = Some(spawn_retention_sweep(
        registry.clone(),
        scope_describer.clone(),
    ));
    let bus_stop = tokio_util::sync::CancellationToken::new();
    let _bus_stop_guard = bus_stop.clone().drop_guard();
    // Compaction v2 uses session-bound calls. Legacy sessions no longer consume
    // provider announcements or replay the retired compaction bus outbox.
    // Records the self-diagnosis findings each time they change, as `findings_changed` events
    // the bus service below publishes.
    let _findings_watch = broca_module_serve::findings_watch::spawn(
        Arc::clone(run_index.as_ref().unwrap()),
        state_root.clone(),
        {
            let catalog_cache = Arc::clone(&catalog_cache);
            move |now| broca_module_serve::diagnostics::catalog_age(Some(&catalog_cache), now)
        },
        bus_stop.clone(),
    );
    let event_store: Arc<dyn broca_store::bus_events::RunEventStore> =
        run_index.as_ref().unwrap().clone();
    let _bus_events = broca_module_serve::bus_events::Service {
        store: event_store,
        registry: registry.as_ref().clone(),
        connector: bus_connector.clone(),
        store_events: store_run_events,
        try_again: bus_connector.try_again_signal(),
        stop: bus_stop,
    }
    .spawn();
    let _bus_after_vault = store_key_listing.clone().map(|listing| {
        let bus = bus_connector.clone();
        tokio::spawn(async move { bus.connect_when_the_vault_opens(&listing).await })
    });
    // The packages of chats that come here from other runners.
    registry.read_packages_through(Arc::new(broca_module_serve::package_routes::PackageRoutes(
        plan_conn.clone(),
    )));
    // Fetch-plan admission uses a consumer connection of its own, keeping its short-lived fetch
    // routes apart from the long-lived routes the model's tool calls are dispatched on.
    registry.set_plan_admitter(Arc::new(
        broca_subc::SubcPlanAdmitter::new(plan_conn).with_scope_describer(scope_describer.clone()),
    ));
    // What each session's frozen config declares about its prompt cache, for `session.warm`,
    // the admission reply and `session.baseline`.
    registry.set_cache_declarer(Arc::new(
        broca_module_serve::cache_warm::ProviderCacheDeclarer,
    ));
    // The vault's inventory watch wakes the listing refresher below when the inventory changes.
    let _scoped_watch = scoped_watch.map(|(source, listing)| {
        tokio::spawn(broca_module_serve::listing_watch::follow_scoped_watch(
            source,
            listing,
            registry.stopping_signal(),
        ))
    });
    // Runs that wait for a sign-in go on when the listing has it again.
    let _sign_ins = store_key_listing.clone().map(|listing| {
        let registry = registry.as_ref().clone();
        tokio::spawn(async move {
            let stopping = registry.stopping_signal();
            broca_module_serve::sign_in_follow::follow_sign_ins(&listing, stopping, || {
                registry.sign_ins_changed()
            })
            .await
        })
    });
    // Store recovery has one owner: plain sessions open now, encrypted candidates wait for
    // the deployment key. Neither pass waits for discovery of the session's log.
    let _store_key = {
        let registry = registry.as_ref().clone();
        let store_slot = Arc::clone(&store_slot);
        let ready = scope_describer.clone();
        let agent_data = agent_data.clone();
        tokio::spawn(async move {
            ready.wait_registered().await;
            registry.enable_restart_resumes();
            let loader = broca_module_serve::store_key::KeyLoader {
                source: store_key_source,
                slot: Arc::clone(&store_slot),
                setup: store_setup,
                backoff: Default::default(),
            };
            if let Some(listing) = store_key_listing {
                // Finishing a pending session move may need the key that encrypted the moved
                // data, not the current write key.
                loader.run_following(registry, listing, || async {
                    if let Err(error) = agent_data.reconcile_pending_cuts().await {
                        tracing::warn!(target: "lifecycle", error = %error.message,
                            "agent-data move recovery after a deployment key loaded failed; a retry of the move finishes it");
                    }
                }).await;
            } else {
                loader.run(registry).await;
            }
        })
    };
    // Late results reach a run through its session's actor, so delivery waits for the registry.
    // The intake reads an open session through its actor too, from memory.
    held_resumer.bind(registry.clone());
    held_runtime.intake.set_registry(registry.clone());
    // Boot recovery for provider-held calls runs off the startup path, once the dependency
    // routes are registered: a lost intake store is rebuilt from the live WALs first, every
    // registered session is opened so its open-time recovery runs, and then each module that
    // still needs its feed gets its puller.
    let _held_recovery = {
        let registry = registry.clone();
        let describer = scope_describer.clone();
        let runtime = held_runtime.clone();
        tokio::spawn(async move {
            describer.wait_registered().await;
            runtime.recover(registry).await;
        })
    };
    // Return freed heap pages to the system after a peak. The hook wakes once per
    // `MIN_INTERVAL` and does nothing unless a run finished, a session closed or the model list
    // was read since the last release, so an idle daemon pays one timer wake a minute.
    let _memory_relief = {
        let stopping = registry.stopping_signal();
        tokio::spawn(async move {
            loop {
                broca_module_serve::memory_relief::release_if_due().await;
                // Counted from the end of this release. On a fixed schedule the next one could
                // come a moment before the interval has passed and wait a whole further one.
                tokio::select! {
                    biased;
                    _ = stopping.cancelled() => return,
                    _ = tokio::time::sleep(broca_memory_relief::MIN_INTERVAL) => {}
                }
            }
        })
    };
    // Once per state root, a pass removes the lease files of sessions that no longer exist,
    // left from before broca removed a session's lease file as it let go of the lease (see
    // `broca_module::lease_sweep`). It waits until a start's own recovery has had its turn, then
    // runs off the runtime's threads, and stops where it is when the module stops.
    let _lease_sweep = {
        let stopping = registry.stopping_signal();
        let state_root = state_root.clone();
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = stopping.cancelled() => return,
                _ = tokio::time::sleep(LEASE_SWEEP_DELAY) => {}
            }
            let leases = broca_core::session_leases(&state_root);
            let began = std::time::SystemTime::now();
            let stop = stopping.clone();
            let swept = tokio::task::spawn_blocking(move || {
                broca_module::lease_sweep::sweep_once(
                    &state_root,
                    began,
                    |name| leases.remove_if_free(name),
                    || stop.is_cancelled(),
                )
            })
            .await;
            match swept {
                Ok(Ok(Some(swept))) => tracing::info!(target: "lifecycle",
                    kept = swept.kept, removed = swept.removed, skipped = swept.skipped,
                    "removed the lease files of sessions that are gone"),
                Ok(Ok(None)) => {}
                Ok(Err(error)) => tracing::warn!(
                    target: "lifecycle",
                    error = %error,
                    "the lease file sweep stopped and runs again at the next start",
                ),
                Err(error) => tracing::warn!(
                    target: "lifecycle",
                    error = %error,
                    "the lease file sweep ended without an answer",
                ),
            }
        })
    };
    startup.finished("start_background_services");
    OPENING_DATABASES.store(false, std::sync::atomic::Ordering::Relaxed);
    let serving = broca_module_serve::serve::serve_supervised(
        &conn_path,
        gated.connection,
        gated.registration,
        &module_id,
        registry.clone(),
        registry.clone(),
        vault_gauge,
        Some(bus_connector),
        Some(catalog_cache),
        consumer_routes,
        vault_auditor,
        daemon_capabilities,
        Some(scope_describer),
        Some(agent_data),
        broca_module_serve::start_databases::health_faults(
            &state_root,
            database_started_at,
            system_one.store_damaged(),
        ),
        Some(system_one),
        Some(llm_tools),
        gateway_listing,
    );
    tokio::pin!(serving);
    tokio::select! {
        biased;
        _ = stop_signal => {
            // Read BEFORE stopping: stop_and_seal cancels admission first, so a count taken after
            // it would report the drain's own effect rather than what the signal interrupted.
            let in_flight_at_signal = registry.slot_counts().runs_in_flight;
            let stopping = registry.stop_and_seal();
            tokio::pin!(stopping);
            // Keep the wire loop live for health probes and typed admission refusals while
            // actors drain. Losing the connection must not abandon the durable session jobs.
            // Actor sealing owns final log syncs and lease release; transport loss cannot
            // abandon those durability jobs before the bounded seal attempt completes.
            let sealed = tokio::select! {
                biased;
                sealed = &mut stopping => sealed,
                _ = &mut serving => stopping.await,
            };
            let report = registry.shutdown_report().expect("stop records its outcome");
            // LOG BOTH ARMS. Logging only the failure made SUCCESS AND NEVER-RAN IDENTICAL: a
            // quiet-window stop seals nothing, returns true, and said nothing -- exactly what a
            // handler that never fired would produce. Since every placement happens on a quiet
            // window by design, that silence was the permanent reading, and the FIRST live
            // measurement of this handler was spent arguing about which of the two it meant.
            //
            // The ambiguity ran in the reassuring direction, which is why it had to go: a
            // decorative handler and a working one were indistinguishable from outside forever.
            log_signal_shutdown(sealed, in_flight_at_signal, &report);
            catalog_trust.close_after(&registry).await;
            // Stop the sweep supervisor so it cannot start another deletion. Interrupted
            // blocking deletions are recoverable from their durable tombstones on next boot;
            // joining this supervisor is not a blocking-pool drain.
            if let Some(sweep) = retention_sweep {
                let _ = sweep.await;
            }
            // Tokio runtime destruction waits for blocking filesystem tasks. A stuck fsync must
            // not turn the bounded seal attempt into an unbounded shutdown -- so the process ends
            // here rather than by returning. HOW it ends is the part that matters:
            die_as_signalled();
        }
        // A `ck module restart` drains routes, sends `module.draining` (starting the step-boundary
        // stop), then GOODBYE on channel 0, then waits for child exit before SIGKILL. Serve returning
        // starts the final grace and seal. A daemon cut that SIGTERMs the module reaches the signal
        // arm above instead. Both call the same stop_and_seal, so which arm fires changes only the
        // log line. Errors seal too: transport death leaves runs executing just as GOODBYE does.
        result = &mut serving => {
            // WHY serve returned is a `cause` field on both records, beside the fixed
            // sentences operators match on: `goodbye` is a planned stop the daemon announced
            // on channel 0, `eof` and `reset` are the connection ending without one, `error` is a fault.
            let cause = ServeEnd::cause_of(&result);
            let in_flight_at_goodbye = registry.slot_counts().runs_in_flight;
            // Wait for final actor log syncs and lease release before dropping the runtime.
            let sealed = registry.stop_and_seal().await;
            let report = registry.shutdown_report().expect("stop records its outcome");
            catalog_trust.close_after(&registry).await;
            // Stop the sweep supervisor; incomplete deletions recover from durable tombstones.
            if let Some(sweep) = retention_sweep {
                let _ = sweep.await;
            }
                // STAYS AT WARN, and it looks exactly like the boot statements demoted to info
                // in this same commit: true on every clean shutdown, naming no fault. The
                // difference is that ITS ABSENCE IS A FINDING. subc greps this line at every
                // placement, and a missing line means the trigger never fired -- a real outcome,
                // measured once already when the seal hung off a SIGTERM the daemon never sends.
                // At info, an operator filtering to `warn` sees silence, and silence would then
                // mean either "no seal" or "you filtered it" -- exactly the ambiguity this line
                // exists to remove. Do not demote it while that grep is part of the placement.
            log_serve_return_shutdown(sealed, cause, in_flight_at_goodbye, &report);
            let end = result?;
            if waits_for_spending_checks
                && matches!(end, ServeEnd::Goodbye) && sealed && report.complete
            {
                spend_budget.save_after_drain().await;
            }
            // A registration channel can't be dialled again, so a broca that loses it must be
            // started anew, and the daemon's supervisor treats a clean exit it didn't ask for as a
            // stop. Only the daemon's own GOODBYE ends such a broca cleanly.
            if broca_subc::registration::adopted() && !matches!(end, ServeEnd::Goodbye) {
                return Err(ServeIoError(format!(
                    "the daemon ended broca's registration channel without GOODBYE (cause: {cause})"
                ))
                .into());
            }
        }
    }
    Ok(())
}

fn serving_store_setup(
    state_root: &Path,
    settings: &Settings,
    executor: Arc<dyn RunExecutor>,
    idle_ttl: Duration,
    index: Arc<SqliteStore>,
    store_run_events: &Arc<StoreRunEvents>,
    part_folders: Vec<PartFolder>,
) -> Result<StoreRuntimeSetup, ServeIoError> {
    Ok(StoreRuntimeSetup {
        state_root: state_root.to_path_buf(),
        run_index: Some(Arc::clone(&index)),
        outgoing_receipts: None,
        executor,
        idle_ttl,
        import_roots: broca_module_serve::config::ImportConfig::from_settings(settings)
            .map_err(ServeIoError)?
            .roots,
        omp_agent_folders: broca_module::store_import::OmpAgentFolders::from_home(
            std::env::var_os("HOME").as_deref().map(Path::new),
            std::env::var_os("XDG_DATA_HOME").as_deref().map(Path::new),
        ),
        // A run that ends on a session in the session store is billed into the usage export.
        billing: Some(broca_module::store_billing::StoreBilling { index }),
        run_events: Some(store_run_events.clone()),
        send_states: Some(store_run_events.clone()),
        part_folders,
    })
}

#[cfg(test)]
mod runtime_shutdown_tests {
    use super::run_runtime;

    #[test]
    fn runtime_exit_joins_durability_but_not_unrelated_blocking_jobs() {
        let (durability_started, durability_entered) = std::sync::mpsc::channel();
        let (release_durability, durability_gate) = std::sync::mpsc::channel();
        let (unrelated_started, unrelated_entered) = std::sync::mpsc::channel();
        let (release_unrelated, unrelated_gate) = std::sync::mpsc::channel();
        let (finished, exit) = std::sync::mpsc::channel();
        let process = std::thread::spawn(move || {
            run_runtime(async move {
                tokio::task::spawn_blocking(move || {
                    unrelated_started.send(()).unwrap();
                    unrelated_gate.recv().unwrap();
                });
                let durability = tokio::task::spawn_blocking(move || {
                    durability_started.send(()).unwrap();
                    durability_gate.recv().unwrap();
                });
                durability.await.unwrap();
            })
            .unwrap();
            finished.send(()).unwrap();
        });
        durability_entered.recv().unwrap();
        unrelated_entered.recv().unwrap();
        assert!(
            matches!(exit.try_recv(), Err(std::sync::mpsc::TryRecvError::Empty)),
            "exit must wait for the durability join"
        );
        release_durability.send(()).unwrap();
        // The timeout is a deadlock watchdog, not the ordering assertion: the unrelated
        // job remains behind its gate until after exit has been observed.
        let result = exit.recv_timeout(std::time::Duration::from_secs(5));
        release_unrelated.send(()).unwrap();
        process.join().unwrap();
        result.expect("an unrelated blocking job delayed runtime exit");
    }
}

/// Runs the retention sweeper once the module connection has registered. A stop ends the wait
/// too: the signal arm joins this task before the process exits, and a SIGTERM during startup
/// arrives before registration, which then never happens. Waiting on registration alone kept
/// such a process alive, holding the state-root lock, until something killed it.
fn spawn_retention_sweep(
    registry: Arc<LineageRegistry>,
    ready: Arc<broca_subc::ModuleScopeDescriber>,
) -> tokio::task::JoinHandle<()> {
    let stopping = registry.stopping_signal();
    tokio::spawn(async move {
        tokio::select! {
            biased;
            _ = stopping.cancelled() => return,
            _ = ready.wait_registered() => {}
        }
        if registry.run_retention_sweeper().await.is_err() {
            tracing::warn!(target: "retention", "retention sweep stopped; durable recovery required");
        }
    })
}

#[cfg(test)]
mod retention_sweep_tests {
    use super::*;
    use broca_module::registry::{
        ActorHandle, LineageKey, LineageOpener, OpenError, RegistryHandle,
    };

    struct NeverOpen;
    #[async_trait::async_trait]
    impl LineageOpener for NeverOpen {
        /// A session store whose runtime never opens: this opener keeps no sessions.
        fn store_slot(&self) -> &Arc<broca_module::store_open::StoreSlot> {
            static SLOT: std::sync::OnceLock<Arc<broca_module::store_open::StoreSlot>> =
                std::sync::OnceLock::new();
            SLOT.get_or_init(|| {
                Arc::new(broca_module::store_open::StoreSlot::awaiting_key(
                    Path::new("/nonexistent-broca-test-store"),
                    1,
                ))
            })
        }
        async fn open(
            &self,
            _: &LineageKey,
            _: u64,
            _: RegistryHandle,
        ) -> Result<ActorHandle, OpenError> {
            panic!("the retention task must not open a session")
        }
    }

    /// The module never registers: the stop came first. Joining the task, as the signal arm
    /// does, must still finish.
    #[tokio::test]
    async fn a_stop_before_registration_ends_the_retention_task() {
        let registry = Arc::new(LineageRegistry::new(Arc::new(NeverOpen)));
        let unregistered = Arc::new(broca_subc::ModuleScopeDescriber::new());
        let sweep = spawn_retention_sweep(registry.clone(), unregistered.clone());
        assert!(registry.stop_and_seal().await);
        tokio::time::timeout(Duration::from_secs(10), sweep)
            .await
            .expect("the retention task kept waiting for a registration after the stop")
            .unwrap();
    }
}

fn log_signal_shutdown(
    sealed: bool,
    runs_in_flight: usize,
    report: &broca_module::registry::ShutdownReport,
) {
    if sealed {
        tracing::warn!(
            target: "lifecycle",
            runs_in_flight,
            report = %report,
            "shutdown seal complete"
        );
    } else {
        tracing::warn!(
            target: "lifecycle",
            report = %report,
            "shutdown incomplete; unsealed WALs require replay"
        );
    }
}

fn log_serve_return_shutdown(
    sealed: bool,
    cause: &'static str,
    runs_in_flight: usize,
    report: &broca_module::registry::ShutdownReport,
) {
    if sealed {
        tracing::warn!(
            target: "lifecycle",
            cause,
            runs_in_flight,
            report = %report,
            "shutdown seal complete on serve return"
        );
    } else {
        tracing::warn!(
            target: "lifecycle",
            cause,
            report = %report,
            "shutdown incomplete on serve return; unsealed WALs require replay"
        );
    }
}

/// ONE BROCA PER STATE ROOT, decided before anything touches the root: the state-format
/// decision, the stall log, store opens and every
/// boot recovery step (fence-index rebuild, cut reconcile, crash-orphan seal, System One release)
/// assume no other process is doing the same work on the same files. A held lock exits at once,
/// non-zero, so the daemon counts a failed start and backs off; see `state_root_lock`.
fn lock_state_root(
    state_root: &std::path::Path,
) -> Result<&'static broca_module_serve::state_root_lock::StateRootLock, ServeIoError> {
    match broca_module_serve::state_root_lock::acquire(state_root) {
        Ok(lock) => {
            let held = lock.hold_until_exit();
            broca_module_serve::state_root_lock::advertise_to_doctor(state_root);
            Ok(held)
        }
        Err(error) => {
            tracing::error!(
                target: "lifecycle",
                root = %state_root.display(),
                error = %error,
                "could not lock state root",
            );
            Err(ServeIoError(error.to_string()))
        }
    }
}

/// The module connection registered unready, waiting to serve once broca is built.
struct Gated {
    connection: Arc<broca_module_serve::module_connection::ModuleConnection>,
    registration: broca_module_serve::serve::GatedRegistration,
    /// What HELLO declared broca consumes: the settings can't change it any more.
    consumer_routes: ConsumerRoutes,
}

/// Registers broca unready and gets its settings: the daemon's view when it has a settings gate,
/// else `broca.jsonc`. `None` when the daemon stopped broca before any view arrived.
async fn start_gated(
    conn_path: &PathBuf,
    channel: Option<Box<dyn broca_subc::registration::DaemonStream>>,
    module_id: &str,
    mock_provider_path: bool,
    startup: &mut StartupPhases,
) -> Result<Option<(broca_module_serve::settings::Settings, Gated)>, ServeIoError> {
    use broca_module_serve::settings::{daemon_settings_file, gate, Settings};
    let consumer_routes = launch_consumer_routes(mock_provider_path);
    const CONFIG_PATH_ENV: &str = broca_module_serve::cache_routing::CONFIG_PATH_ENV;
    let explicit_path = std::env::var_os(CONFIG_PATH_ENV).filter(|value| !value.is_empty());
    let explicit = explicit_path.is_some();
    // A file named by BROCA_CONFIG_PATH is read where it is and never copied into the config
    // home. Otherwise broca reads the same settings file the service reads
    // (`<config home>/cortexkit/broca.jsonc`). Neither is moved, rewritten or converted here,
    // and the former `cortexkit/broca/` folder is never read.
    let user_file = match explicit_path {
        Some(path) => PathBuf::from(path),
        None => daemon_settings_file().map_err(ServeIoError)?,
    };
    startup.finished("prepare_settings_path");
    let (mut read_half, mut write_half) =
        tokio::io::split(registered_stream(conn_path, channel).await?);
    let ack = broca_module_serve::serve::register_unready(
        &mut read_half,
        &mut write_half,
        module_id,
        &consumer_routes,
    )
    .await?;
    startup.finished("register_unready");
    let gated = ack
        .subc_capabilities
        .iter()
        .any(|capability| capability == subc_protocol::config::CONFIG_GATE_CAPABILITY);
    let (settings, gate) = if gated {
        if explicit {
            return Err(ServeIoError(format!(
                "{CONFIG_PATH_ENV} names {}, but the daemon manages broca's settings and reads \
                 them only from {}; unset {CONFIG_PATH_ENV}",
                user_file.display(),
                daemon_settings_file()
                    .map(|path| path.display().to_string())
                    .unwrap_or_else(|error| error),
            )));
        }
        let user_file = user_file.display().to_string();
        match gate::wait_for_settings(
            &mut read_half,
            &mut write_half,
            ack.negotiated_ver,
            &user_file,
        )
        .await?
        {
            gate::GateStart::Settings(settings, gate) => (settings, gate),
            gate::GateStart::Stopped(end) => {
                tracing::info!(target: "lifecycle", ?end, "stopped before broca's settings arrived");
                return Ok(None);
            }
        }
    } else {
        // A daemon without the gate: read the same file the service reads, as written.
        if !user_file.exists() {
            tracing::info!(target: "config", file = %user_file.display(),
                "no settings file; Model Runner uses its defaults");
        }
        broca_module_serve::transport_config::use_file(&user_file).map_err(ServeIoError)?;
        let settings = Settings::read(&user_file).map_err(ServeIoError)?;
        let gate = gate::Gate::ungated(ack.negotiated_ver);
        (settings, gate)
    };
    gate.record_startup(startup.started);
    let connection = Arc::new(
        broca_module_serve::module_connection::ModuleConnection::new(
            Box::new(read_half.unsplit(write_half)),
            gate.clone(),
        ),
    );
    if broca_subc::registration::adopted() {
        broca_subc::registration::install_minter(connection.clone());
        tracing::info!(target: "lifecycle", "registered over the daemon's registration channel");
    }
    startup.finished("load_settings");
    let registration = broca_module_serve::serve::GatedRegistration { ack, gate };
    Ok(Some((
        settings,
        Gated {
            connection,
            registration,
            consumer_routes,
        },
    )))
}

/// End the process AS IF THE SIGTERM HAD NOT BEEN HANDLED, after the seal has run.
///
/// The supervisor's contract (subc, stated 2026-09-23): an unrequested EXIT 0 means "I stopped on
/// purpose" and is left down, while a death BY SIGNAL is a crash and is respawned. The signal
/// arm used to end in `exit(0)`, which turned an operator's `kill -TERM` from "respawned" into
/// "left down" -- the defect callosum and astrocyte both shipped and found the same afternoon.
/// The seal is the handler's whole job; how the process then ends has to be what the parent would
/// have seen with no handler at all.
///
/// So: restore the default disposition and re-raise. The log record is already in the kernel --
/// cortexkit-log writes each line with an unbuffered `write_all` -- so dying by signal loses
/// nothing the seal logged.
///
/// Only the signal arm re-raises. The serve-return arm ends with the ordinary return from
/// `main`: the daemon went away or asked us to stop, and exit 0 is the true answer there.
fn die_as_signalled() -> ! {
    #[cfg(unix)]
    {
        let _ = signal_hook::low_level::emulate_default_handler(signal_hook::consts::SIGTERM);
    }
    // Unreachable on unix unless re-raising itself failed. 128 + SIGTERM is the conventional
    // "terminated by signal" status, so even that fallback does not read as a deliberate stop.
    std::process::exit(143)
}

#[cfg(all(windows, feature = "test-clock"))]
async fn hold_test_registration(state_root: &std::path::Path) -> std::io::Result<()> {
    let Ok(guard_ms) = std::env::var("BROCA_TEST_REGISTRATION_GUARD_MS") else {
        return Ok(());
    };
    let hold = state_root.join("hold-registration");
    if !hold.try_exists()? {
        return Ok(());
    }
    let guard_ms = guard_ms
        .parse()
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))?;
    // Keep the daemon-launched PID and its authenticated handoff while the test checks
    // the route barrier. A Windows launcher cannot exec broca into its own process.
    std::fs::write(state_root.join("registration-held"), b"held")?;
    tokio::time::timeout(std::time::Duration::from_millis(guard_ms), async {
        while hold.try_exists()? {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        Ok::<_, std::io::Error>(())
    })
    .await
    .map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "test registration hold expired before release",
        )
    })?
}

/// The SIGTERM trigger for the seal. Not a backstop: until subc gives modules their own process
/// groups, it is how every DAEMON CUT reaches broca, because launchd SIGTERMs the daemon's whole
/// group (measured: 3 of 3 cuts on 2026-09-23 logged this arm). A module restart reaches the
/// other arm, via `serve` returning.
///
/// The non-unix arm below stays pending because SIGTERM has no equivalent there; a module stop
/// on Windows is the channel-0 GOODBYE, which the serve-return arm handles.
fn shutdown_signal() -> std::io::Result<impl std::future::Future<Output = ()>> {
    #[cfg(unix)]
    {
        let mut signal = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        Ok(async move {
            signal.recv().await;
        })
    }
    #[cfg(not(unix))]
    {
        tracing::warn!(
            target: "lifecycle",
            "graceful-stop trigger unavailable: awaiting channel-0 route.closing protocol"
        );
        Ok(std::future::pending())
    }
}

/// Launches only check whether the obsolete method file exists so the operator can delete it.
/// Mock launches may warn too, but neither path reads method defaults.
fn method_config_for_launch<F>(
    _mock_provider_path: bool,
    load: F,
) -> Result<broca_module_serve::MethodConfig, String>
where
    F: FnOnce() -> Result<broca_module_serve::MethodConfig, String>,
{
    // Checking for an obsolete file is safe even for mocks: no credential values are read.
    load()
}

/// The stream broca registers on, authenticated: the registration channel when the daemon gave
/// one, else a socket dialled from the connection file. The handshake is the same on both.
async fn registered_stream(
    conn_path: &PathBuf,
    channel: Option<Box<dyn broca_subc::registration::DaemonStream>>,
) -> Result<Box<dyn broca_subc::registration::DaemonStream>, ServeIoError> {
    let Some(mut channel) = channel else {
        return Ok(Box::new(connect(conn_path).await?));
    };
    let conn = connection_file::read(conn_path).map_err(|e| ServeIoError(e.to_string()))?;
    authenticate_client(&mut channel, &conn, CHANNEL_AUTH_DEADLINE)
        .await
        .map_err(|e| ServeIoError(format!("authenticate on the registration channel: {e}")))?;
    Ok(channel)
}

/// Opens one of the connections broca keeps to the daemon while it builds itself. An error here
/// ends the start, and after four quick ends the daemon waits ten minutes before the next.
async fn connect_to_daemon(
    conn_path: &Path,
    purpose: &'static str,
) -> Result<SubcConnection, ServeIoError> {
    let mut tries = 1;
    loop {
        match SubcConnection::connect(conn_path).await {
            Ok(connection) => return Ok(connection),
            Err(error) if tries < CONNECT_TRIES => {
                tracing::warn!(target: "lifecycle", tries, purpose, %error,
                    "a connection to the daemon failed during the start; trying again");
                tries += 1;
                tokio::time::sleep(CONNECT_PAUSE).await;
            }
            Err(error) => return Err(ServeIoError(format!("{purpose}: {error}"))),
        }
    }
}

async fn connect(conn_path: &PathBuf) -> Result<TcpStream, ServeIoError> {
    let conn = connection_file::read(conn_path).map_err(|e| ServeIoError(e.to_string()))?;
    let mut stream = broca_subc::tcp_connect::connect_endpoints(
        conn.endpoints
            .iter()
            .map(|endpoint| (endpoint.host.as_str(), endpoint.port)),
    )
    .await
    .map_err(|e| ServeIoError(format!("connect: {e}")))?;
    authenticate_client(&mut stream, &conn, AUTH_DEADLINE)
        .await
        .map_err(|e| ServeIoError(format!("authenticate: {e}")))?;
    Ok(stream)
}

#[cfg(test)]
mod endpoint_connect_tests {
    use super::*;
    use subc_transport::connection_file::{ConnectionInfo, Endpoint, SCHEMA_VERSION};

    /// Serves `listener` as the daemon's handshake would, after dropping the first `dropped`
    /// connections, and answers how many arrived once `broca` has finished.
    async fn connect_with_dropped_handshakes(
        dropped: u32,
    ) -> (Result<SubcConnection, ServeIoError>, u32) {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let key = vec![0x5c; 32];
        let path = broca_test_support::scratch_root().join(format!(
            "start-connect-{}-{dropped}.json",
            std::process::id()
        ));
        connection_file::write_atomic(
            &path,
            &ConnectionInfo {
                schema: SCHEMA_VERSION,
                wire_version: None,
                endpoints: vec![Endpoint {
                    host: "127.0.0.1".into(),
                    port: listener.local_addr().unwrap().port(),
                }],
                key: key.clone(),
                daemon_id: [0xc5; 16],
                pid: std::process::id(),
                daemon_ver: "test".into(),
            },
        )
        .unwrap();
        let arrived = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let count = Arc::clone(&arrived);
        let server = tokio::spawn(async move {
            let mut open = Vec::new();
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                if count.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < dropped {
                    continue;
                }
                subc_transport::authenticate_server(
                    &mut stream,
                    &key,
                    &[0xc5; 16],
                    "test",
                    broca_test_support::STAND_IN_AUTH_DEADLINE,
                )
                .await
                .unwrap();
                open.push(stream);
            }
        });
        let connected = connect_to_daemon(&path, "test connect").await;
        server.abort();
        std::fs::remove_file(path).unwrap();
        (connected, arrived.load(std::sync::atomic::Ordering::SeqCst))
    }

    /// A handshake the daemon was too busy for doesn't end the start, and a daemon that never
    /// answers ends it after a few tries, with the connection's purpose in the error.
    #[tokio::test]
    async fn a_start_tries_a_failed_daemon_connection_again() {
        let (connected, arrived) = connect_with_dropped_handshakes(2).await;
        connected.expect("the third handshake succeeds");
        assert_eq!(arrived, 3);
        let (refused, arrived) = connect_with_dropped_handshakes(u32::MAX).await;
        let Err(refused) = refused else {
            panic!("no handshake was answered");
        };
        assert!(refused.to_string().contains("test connect: "), "{refused}");
        assert_eq!(arrived, CONNECT_TRIES);
    }

    #[tokio::test]
    async fn ipv6_endpoint_connects_after_failed_first() {
        // The first endpoint must refuse every connect for the whole test. A socket that is
        // bound but never listening does that, and keeps the port reserved. Closing a listener
        // instead frees its port, and a parallel test in this process can be handed that
        // port: the client then connects to the other test's listener and fails the handshake
        // with "Connection reset by peer" rather than falling back to IPv6.
        let first = tokio::net::TcpSocket::new_v4().unwrap();
        first
            .bind(std::net::SocketAddr::from(([127, 0, 0, 1], 0)))
            .unwrap();
        let listener = tokio::net::TcpListener::bind(("::1", 0)).await.unwrap();
        let key = vec![0x5c; 32];
        let path = broca_test_support::scratch_root()
            .join(format!("module-connect-{}.json", std::process::id()));
        connection_file::write_atomic(
            &path,
            &ConnectionInfo {
                schema: SCHEMA_VERSION,
                wire_version: None,
                endpoints: vec![
                    Endpoint {
                        host: "127.0.0.1".into(),
                        port: first.local_addr().unwrap().port(),
                    },
                    Endpoint {
                        host: "::1".into(),
                        port: listener.local_addr().unwrap().port(),
                    },
                ],
                key: key.clone(),
                daemon_id: [0xc5; 16],
                pid: std::process::id(),
                daemon_ver: "test".into(),
            },
        )
        .unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            subc_transport::authenticate_server(
                &mut stream,
                &key,
                &[0xc5; 16],
                "test",
                broca_test_support::STAND_IN_AUTH_DEADLINE,
            )
            .await
            .unwrap();
            stream
        });
        let stream = connect(&path)
            .await
            .expect("module socket must fall back to raw IPv6");
        assert!(stream.peer_addr().unwrap().is_ipv6());
        server.await.unwrap();
        drop(first);
        std::fs::remove_file(path).unwrap();
    }
}

/// broca's module id: `SUBC_MODULE_ID` when the daemon set it, else the documented default.
fn launch_module_id() -> String {
    std::env::var(SUBC_MODULE_ID_ENV)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_MODULE_ID.to_string())
}

/// Whether `BROCA_PROVIDER_BASE_URL` points every provider at a mock or other override.
fn launch_mock_provider_path() -> bool {
    std::env::var("BROCA_PROVIDER_BASE_URL").is_ok_and(|value| !value.trim().is_empty())
}

/// The routes broca consumes. They are named before its settings are known, and no setting
/// changes them, so registration and `--manifest` declare the same ones.
fn launch_consumer_routes(mock_provider_path: bool) -> ConsumerRoutes {
    ConsumerRoutes::resolve(
        std::env::var(broca_module_serve::consumer_routes::TOOL_MODULE_ENV)
            .ok()
            .as_deref(),
        !mock_provider_path,
    )
    .with_bus_events()
}

/// What `ck-broca --help` prints. The daemon starts `ck-broca`; a person runs `ck-broca` only for
/// the probe arguments listed here.
const USAGE: &str = "\
ck-broca: Model Runner, the CortexKit module that runs model sessions.
The CortexKit daemon starts ck-broca. Run it by hand only for the probes below.

Usage:
  ck-broca --subc <connection-file>  serve the daemon connection named in <connection-file>
  ck-broca --version, -V             print the version
  ck-broca --known-features          print the storage features this build can read, one per line
  ck-broca --manifest                print the module manifest broca registers with, as one JSON line
  ck-broca --help, -h                print this help
";

enum LaunchArgs {
    Daemon(PathBuf),
    Help,
    Manifest,
    Version,
    WalKnownFeatures,
}

fn parse_launch_args(args: impl IntoIterator<Item = OsString>) -> Result<LaunchArgs, String> {
    let mut args = args.into_iter();
    let mut conn_path = None;
    let mut version = false;
    let mut known_features = false;
    let mut help = false;
    let mut manifest = false;
    while let Some(arg) = args.next() {
        if arg == "--help" || arg == "-h" {
            help = true;
        } else if arg == "--subc" {
            if conn_path.is_some() {
                return Err("duplicate --subc argument".into());
            }
            let value = args.next().ok_or("missing value for --subc")?;
            if value.is_empty() || value.to_string_lossy().starts_with('-') {
                return Err(format!("missing value for --subc; got {value:?}"));
            }
            conn_path = Some(PathBuf::from(value));
        } else if arg == "--version" || arg == "-V" {
            version = true;
        } else if arg == "--known-features" {
            known_features = true;
        } else if arg == "--manifest" {
            manifest = true;
        } else {
            return Err(format!("unknown argument {arg:?}"));
        }
    }
    if help {
        return Ok(LaunchArgs::Help);
    }
    if version {
        return Ok(LaunchArgs::Version);
    }
    if known_features {
        return Ok(LaunchArgs::WalKnownFeatures);
    }
    if manifest {
        return Ok(LaunchArgs::Manifest);
    }
    conn_path
        .map(LaunchArgs::Daemon)
        .ok_or_else(|| "missing required --subc <connection-file>".into())
}

/// The real-loop executor: drives core's admitted writer loop with a live provider resolved
/// from the catalog plus the real `SubcToolPlane`. Kept in a submodule so the binary's
/// wiring is the only place that builds a live provider.
mod executor;
mod spend_budget;

fn create_state_directories(state_root: &std::path::Path) -> Result<(), ServeIoError> {
    broca_owner_only::create_dir_all(state_root)
        .map_err(|e| ServeIoError(format!("create state root {}: {e}", state_root.display())))?;
    broca_owner_only::create_dir(state_root.join("leases"))
        .or_else(|error| {
            if error.kind() == std::io::ErrorKind::AlreadyExists {
                Ok(())
            } else {
                Err(error)
            }
        })
        .map_err(|e| ServeIoError(format!("create lease directory: {e}")))?;

    // Storage folders are created here, not on their first write, because the backup
    // descriptor names them, and engram refuses a capture whose declared path is missing.
    for name in [
        broca_records::session_storage::SESSION_STORAGE_DURABLE_DIR,
        broca_records::SESSION_STORAGE_DIR,
        broca_records::session_storage::SESSION_STORAGE_EPHEMERAL_DIR,
        broca_records::session_storage::SESSION_STORAGE_MOVES_DIR,
    ] {
        let path = state_root.join(name);
        match broca_owner_only::create_dir(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists && path.is_dir() => {}
            Err(error) => {
                return Err(ServeIoError(format!(
                    "create state directory {}: {error}",
                    path.display()
                )));
            }
        }
    }

    broca_module::store_open::recovery::prepare_directories(state_root)
        .map_err(|error| ServeIoError(format!("create recovery candidate directories: {error}")))?;
    broca_core::media_uploads::create_upload_directories(state_root)
        .map_err(|error| ServeIoError(error.to_string()))?;
    Ok(())
}

fn write_engram_catalog(state_root: &Path) -> std::io::Result<()> {
    let path = state_root.join("engram-catalog.json");
    match std::fs::symlink_metadata(&path) {
        Ok(metadata) if !metadata.file_type().is_file() => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("{} is not a regular file", path.display()),
            ));
        }
        Ok(_) => {
            if std::fs::read(&path)? == EMBEDDED_ENGRAM_CATALOG {
                ensure_engram_catalog_owner_only(&path)?;
                return Ok(());
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }

    broca_records::move_fence::atomic_json_bytes(state_root, &path, EMBEDDED_ENGRAM_CATALOG)
}

fn ensure_engram_catalog_owner_only(path: &Path) -> std::io::Result<()> {
    let metadata = std::fs::symlink_metadata(path)?;
    if !metadata.file_type().is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("{} is not a regular file", path.display()),
        ));
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        if metadata.permissions().mode() & 0o7777 != 0o600 {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
        }
    }
    #[cfg(windows)]
    {
        if broca_owner_only::validate(path).is_err() {
            broca_owner_only::repair(path)?;
        }
    }

    Ok(())
}

#[cfg(all(test, windows))]
mod windows_acl_tests {
    use super::*;
    use broca_owner_only::test_support::{assert_protected_private as assert_private, BroadParent};
    #[test]
    fn windows_state_and_lease_directories_are_private() {
        let fixture = BroadParent::new("state");
        let root = fixture.path.join("state");
        create_state_directories(&root).unwrap();
        write_engram_catalog(&root).unwrap();
        assert_private(&root);
        assert_private(&root.join("leases"));
        assert_private(&root.join("session-store-durable"));
        assert_private(&root.join("session-store"));
        assert_private(&root.join("session-store-ephemeral"));
        assert_private(&root.join("session-store-moves"));
        assert_private(&root.join("engram-catalog.json"));
    }

    fn junction(link: &Path, target: &Path) {
        let made = std::process::Command::new("cmd.exe")
            .args(["/C", "mklink", "/J"])
            .args([link, target])
            .output()
            .unwrap();
        assert!(
            made.status.success(),
            "{}",
            String::from_utf8_lossy(&made.stderr)
        );
    }

    /// Somebody moved the data folder and left a junction in its place. The start uses the folder
    /// it leads to: it takes the lock, makes its folders and opens its databases there, and the
    /// access list of that folder decides whether that is allowed.
    #[test]
    fn windows_a_data_folder_behind_a_junction_starts() {
        use broca_module_serve::{state_root::follow_link, state_root_lock};
        let fixture = BroadParent::new("junction-root");
        let moved = fixture.path.join("other-drive");
        broca_owner_only::create_dir(&moved).unwrap();
        let link = fixture.path.join("broca");
        junction(&link, &moved);
        create_state_directories(&link).expect_err("a junction itself is no private folder");

        let root = follow_link(link.clone());
        // Compared in full: the temporary folder's own name can be a short one, such as `RUNNER~1`.
        assert!(!root.starts_with(&link), "{}", root.display());
        let full = |path: &Path| std::fs::canonicalize(path).unwrap();
        assert_eq!(full(&root), full(&moved));
        let lock = state_root_lock::acquire(&root).unwrap();
        create_state_directories(&root).unwrap();
        write_engram_catalog(&root).unwrap();
        for name in [
            "leases",
            "session-store",
            "media-uploads",
            "engram-catalog.json",
        ] {
            assert_private(&moved.join(name));
        }
        let database = root.join("system-one.db");
        drop(broca_store::system_one::SystemOneStore::open(&database).unwrap());
        broca_owner_only::test_support::broaden(&moved);
        let refused = broca_store::system_one::SystemOneStore::open(&database);
        assert!(refused.is_err(), "the target's access list counts");
        broca_owner_only::test_support::reset_acl(&moved);
        drop(lock);

        // The folder above can be the moved one, before broca ever made its own in it.
        let inner = Path::new("cortexkit").join("broca");
        let below = follow_link(link.join(&inner));
        assert!(below.ends_with(&inner), "{}", below.display());
        assert_eq!(full(below.ancestors().nth(2).unwrap()), full(&moved));
        // An ordinary folder keeps the name it was given.
        assert_eq!(follow_link(moved.join("leases")), moved.join("leases"));

        // A junction whose drive isn't there must not start with an empty folder.
        let nowhere = fixture.path.join("nowhere");
        std::fs::create_dir(&nowhere).unwrap();
        let dangling = fixture.path.join("dangling");
        junction(&dangling, &nowhere);
        std::fs::remove_dir(&nowhere).unwrap();
        assert_eq!(follow_link(dangling.clone()), dangling);
        assert!(state_root_lock::acquire(&dangling).is_err());
        assert!(!nowhere.exists());
        for link in [link, dangling] {
            std::fs::remove_dir(link).unwrap();
        }
    }
}

#[cfg(test)]
mod state_directory_tests {
    use super::{create_state_directories, write_engram_catalog, EMBEDDED_ENGRAM_CATALOG};
    use std::path::PathBuf;

    // broca's owner-only scratch root, not the system temp directory: on Windows the owner-only
    // checks refuse state under a shared temp folder.
    fn fresh_root(tag: &str) -> PathBuf {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock after Unix epoch")
            .as_nanos();
        broca_test_support::scratch_root().join(format!(
            "broca-state-directory-{tag}-{}-{nonce}",
            std::process::id()
        ))
    }

    #[test]
    fn first_boot_writes_the_tracked_engram_catalog_bytes() {
        let state_root = fresh_root("catalog-first-boot");
        create_state_directories(&state_root).expect("create startup state directories");

        write_engram_catalog(&state_root).expect("write the embedded backup catalog");

        let catalog_path = state_root.join("engram-catalog.json");
        assert_eq!(
            std::fs::read(&catalog_path).expect("read the written backup catalog"),
            EMBEDDED_ENGRAM_CATALOG,
            "the state-root catalog must exactly match the tracked source"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&catalog_path)
                    .expect("read catalog permissions")
                    .permissions()
                    .mode()
                    & 0o777,
                0o600,
                "the backup catalog must be owner-only"
            );
        }
        #[cfg(windows)]
        broca_owner_only::validate(&catalog_path)
            .expect("the backup catalog ACL must be owner-only");
        let _ = std::fs::remove_dir_all(&state_root);
    }

    #[test]
    fn identical_engram_catalog_is_not_rewritten() {
        let state_root = fresh_root("catalog-identical");
        create_state_directories(&state_root).expect("create startup state directories");
        let catalog_path = state_root.join("engram-catalog.json");
        let mut options = broca_owner_only::OpenOptions::new();
        options.write(true).create_new(true);
        use std::io::Write;
        options
            .open(&catalog_path)
            .expect("create the existing catalog")
            .write_all(EMBEDDED_ENGRAM_CATALOG)
            .expect("write the existing catalog");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&catalog_path, std::fs::Permissions::from_mode(0o644))
                .expect("make the existing catalog readable to others");
        }
        let before = std::fs::metadata(&catalog_path).expect("read existing catalog metadata");
        let modified_before = before.modified().expect("read existing catalog mtime");
        #[cfg(unix)]
        let identity_before = {
            use std::os::unix::fs::MetadataExt;
            (before.dev(), before.ino())
        };

        write_engram_catalog(&state_root).expect("leave the identical catalog in place");

        let after = std::fs::metadata(&catalog_path).expect("read catalog metadata after boot");
        assert_eq!(
            after.modified().expect("read catalog mtime after boot"),
            modified_before,
            "an identical catalog must keep its mtime"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            use std::os::unix::fs::PermissionsExt;
            assert_eq!((after.dev(), after.ino()), identity_before);
            assert_eq!(
                after.permissions().mode() & 0o777,
                0o600,
                "an existing matching catalog must remain owner-only"
            );
        }
        let _ = std::fs::remove_dir_all(&state_root);
    }

    #[test]
    fn differing_engram_catalog_is_replaced_with_the_embedded_file() {
        let state_root = fresh_root("catalog-replaced");
        create_state_directories(&state_root).expect("create startup state directories");
        let catalog_path = state_root.join("engram-catalog.json");
        std::fs::write(&catalog_path, b"stale catalog").expect("write stale catalog");
        #[cfg(unix)]
        let identity_before = {
            use std::os::unix::fs::MetadataExt;
            let metadata = std::fs::metadata(&catalog_path).expect("read stale catalog metadata");
            (metadata.dev(), metadata.ino())
        };

        write_engram_catalog(&state_root).expect("replace the stale catalog");

        assert_eq!(
            std::fs::read(&catalog_path).expect("read replaced catalog"),
            EMBEDDED_ENGRAM_CATALOG
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let metadata =
                std::fs::metadata(&catalog_path).expect("read replaced catalog metadata");
            assert_ne!((metadata.dev(), metadata.ino()), identity_before);
        }
        assert!(
            std::fs::read_dir(&state_root)
                .expect("list state root")
                .all(|entry| !entry
                    .expect("read state root entry")
                    .file_name()
                    .to_string_lossy()
                    .contains("engram-catalog.json.tmp")),
            "atomic publication must leave no temporary catalog file"
        );
        let _ = std::fs::remove_dir_all(&state_root);
    }

    #[test]
    fn portable_descriptor_directories_are_created_before_any_session() {
        let state_root = fresh_root("portable");
        create_state_directories(&state_root).expect("create startup state directories");
        let descriptor_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join("engram-catalog.json");
        let placed_descriptor = state_root.join("engram-catalog.json");
        std::fs::copy(&descriptor_path, &placed_descriptor)
            .expect("place the tracked backup descriptor in the scratch state root");
        let descriptor: serde_json::Value = serde_json::from_slice(
            &std::fs::read(&placed_descriptor).expect("read placed backup descriptor"),
        )
        .expect("placed descriptor is JSON");

        let entries = descriptor["entries"]
            .as_array()
            .expect("placed descriptor entries are a list");
        let mut portable_entries = 0;
        for entry in entries.iter().filter(|entry| entry["class"] == "portable") {
            portable_entries += 1;
            let entry_id = entry["entry_id"]
                .as_str()
                .expect("portable entry has an id");
            assert_eq!(
                entry["mechanism"], "filetree",
                "portable entry {entry_id} must name a boot-created directory"
            );
            let relative_path = entry["path"]
                .as_str()
                .unwrap_or_else(|| panic!("portable entry {entry_id} has no path"));
            let path = state_root.join(relative_path);
            assert!(
                path.is_dir(),
                "portable entry {entry_id} names {}, but startup did not create that directory",
                path.display()
            );
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = std::fs::metadata(&path)
                    .expect("read portable directory metadata")
                    .permissions()
                    .mode()
                    & 0o777;
                assert_eq!(mode, 0o700, "portable entry {entry_id} must be owner-only");
            }
            let mut actual: Vec<_> = std::fs::read_dir(&path)
                .expect("read newly created portable directory")
                .map(|entry| entry.unwrap().file_name())
                .collect();
            actual.sort();
            let expected: &[&str] = match relative_path {
                broca_records::session_storage::SESSION_STORAGE_DURABLE_DIR => {
                    &["recovery-candidates"]
                }
                _ => &[],
            };
            assert_eq!(
                actual, expected.iter().map(|name| std::ffi::OsString::from(*name)).collect::<Vec<_>>(),
                "boot must create {entry_id} and only its structural subdirectories before any session writes a log"
            );
        }
        assert!(
            portable_entries > 0,
            "placed descriptor has no portable entries"
        );
        let _ = std::fs::remove_dir_all(&state_root);
    }

    /// The class roots contain only their empty recovery-candidate directories before any
    /// session is placed. They and the empty moves folder are owner-only, and the descriptor
    /// names each with its backup class: only the durable root is captured.
    #[test]
    fn session_store_class_roots_exist_before_catalog_and_match_backup_classes() {
        let state_root = fresh_root("session-store-classes");
        create_state_directories(&state_root).unwrap();
        write_engram_catalog(&state_root).unwrap();
        let catalog: serde_json::Value =
            serde_json::from_slice(&std::fs::read(state_root.join("engram-catalog.json")).unwrap())
                .unwrap();
        let entries = catalog["entries"].as_array().unwrap();
        for (path, class) in [
            (
                broca_records::session_storage::SESSION_STORAGE_DURABLE_DIR,
                "portable",
            ),
            (broca_records::SESSION_STORAGE_DIR, "excluded"),
            (
                broca_records::session_storage::SESSION_STORAGE_EPHEMERAL_DIR,
                "excluded",
            ),
            (
                broca_records::session_storage::SESSION_STORAGE_MOVES_DIR,
                "device-local",
            ),
        ] {
            let folder = state_root.join(path);
            assert!(folder.is_dir(), "startup must create {}", folder.display());
            broca_owner_only::validate(&folder).unwrap();
            if path == broca_records::session_storage::SESSION_STORAGE_MOVES_DIR {
                assert_eq!(std::fs::read_dir(&folder).unwrap().count(), 0, "{path}");
            } else {
                let children: Vec<_> = std::fs::read_dir(&folder)
                    .unwrap()
                    .map(|entry| entry.unwrap().file_name())
                    .collect();
                assert_eq!(
                    children,
                    vec![std::ffi::OsString::from("recovery-candidates")]
                );
                let candidates = folder.join("recovery-candidates");
                broca_owner_only::validate(&candidates).unwrap();
                assert_eq!(std::fs::read_dir(candidates).unwrap().count(), 0);
            }
            let matching: Vec<_> = entries
                .iter()
                .filter(|entry| entry["path"] == path)
                .collect();
            assert_eq!(matching.len(), 1, "one catalog entry for {path}");
            assert_eq!(matching[0]["class"], class, "backup class for {path}");
            if class == "excluded" {
                assert!(!matching[0]["reason"].as_str().unwrap().is_empty());
            }
        }
        // The placement rule's classes name exactly these roots.
        for class in broca_records::session_storage::StorageClass::ALL {
            assert!(class.store_root(&state_root).is_dir(), "{class}");
        }
        let _ = std::fs::remove_dir_all(state_root);
    }

    #[test]
    fn the_upload_tree_exists_before_catalog_and_is_excluded() {
        let state_root = fresh_root("media-catalog");
        create_state_directories(&state_root).unwrap();
        assert!(!state_root.join("engram-catalog.json").exists());
        for child in ["objects", "refs"] {
            let path = state_root.join("media-uploads").join(child);
            assert!(path.is_dir(), "startup must create {}", path.display());
            broca_owner_only::validate(&path).unwrap();
        }
        write_engram_catalog(&state_root).unwrap();
        let catalog: serde_json::Value =
            serde_json::from_slice(&std::fs::read(state_root.join("engram-catalog.json")).unwrap())
                .unwrap();
        let entries = catalog["entries"].as_array().unwrap();
        let matching: Vec<_> = entries
            .iter()
            .filter(|entry| entry["path"] == "media-uploads")
            .collect();
        assert_eq!(matching.len(), 1, "one catalog entry for media-uploads");
        assert_eq!(matching[0]["class"], "excluded");
        assert!(!matching[0]["reason"].as_str().unwrap().is_empty());
        let _ = std::fs::remove_dir_all(state_root);
    }

    #[cfg(unix)]
    #[test]
    fn startup_does_not_change_modes_of_existing_durable_directories() {
        use std::os::unix::fs::PermissionsExt;

        let state_root = fresh_root("existing");
        std::fs::create_dir_all(&state_root).expect("create existing state root");
        let expected = [
            (
                broca_records::session_storage::SESSION_STORAGE_DURABLE_DIR,
                0o750,
            ),
            (
                broca_records::session_storage::SESSION_STORAGE_MOVES_DIR,
                0o755,
            ),
        ];
        for (name, mode) in expected {
            let path = state_root.join(name);
            std::fs::create_dir(&path).expect("create existing durable directory");
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode))
                .expect("set existing directory mode");
        }

        create_state_directories(&state_root).expect("leave existing directories in place");

        for (name, mode) in expected {
            let path = state_root.join(name);
            let actual = std::fs::metadata(path)
                .expect("read existing directory metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(actual, mode, "startup changed existing {name} permissions");
        }
        let _ = std::fs::remove_dir_all(&state_root);
    }

    #[test]
    fn startup_directory_errors_name_the_path() {
        let state_root = fresh_root("blocked");
        std::fs::create_dir_all(&state_root).expect("create blocked state root");
        let blocked = state_root.join(broca_records::session_storage::SESSION_STORAGE_DURABLE_DIR);
        std::fs::write(&blocked, "not a directory").expect("occupy durable directory path");

        let error =
            create_state_directories(&state_root).expect_err("file blocks directory creation");

        assert!(
            error.to_string().contains(&blocked.display().to_string()),
            "startup error must name the path {}: {error}",
            blocked.display()
        );
        let _ = std::fs::remove_dir_all(&state_root);
    }
}
