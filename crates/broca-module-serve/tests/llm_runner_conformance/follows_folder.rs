use super::*;
#[cfg(all(debug_assertions, feature = "test-hooks"))]
use broca_module::store_actor::folder_test_hooks::{Hold, SILENT};
use cortexkit_role_llm_runner_conformance::{
    FollowsFolderEmptyScope as Empty, FollowsFolderScenario as Scenario,
};

pub(super) const PREFIX: &str = "follows_folder_";
pub(super) const HAS_HOOKS: bool = cfg!(all(debug_assertions, feature = "test-hooks"));
const BARRIER_APP: [&str; 2] = ["head_barrier_silent", "head_barrier_restart"];
const IN_FLIGHT_DIRECT: &str = "head_barrier_direct_start";
const OLD_STAMP: &str = "follows_folder_head_barrier_old_stamp";
pub(super) const STALE_REASON: &str =
    "The real daemon makes a superseded scope route stale before the request reaches the runner";
const CWD: &str = "folder-probe-cwd: ";

pub(super) fn ordinary_case(name: &str) -> bool {
    // The daemon rejects an old route before the request reaches the runner.
    name != OLD_STAMP
}

#[derive(Clone)]
struct Epoch {
    path: Option<PathBuf>,
    stamp: RouteStamp,
    head: bool,
    silent: bool,
}

#[derive(Default)]
pub(super) struct Fixtures {
    epochs: Mutex<HashMap<String, Epoch>>,
    folder_epochs: Mutex<HashMap<(String, PathBuf), u64>>,
    private_runs: Mutex<HashMap<String, Arc<Live>>>,
}

impl Fixtures {
    pub(super) fn stop_private_runs(&self) {
        // The private daemons can keep fixture tasks alive after an outcome assertion fails.
        let runs = std::mem::take(&mut *self.private_runs.lock().unwrap());
        drop(runs);
    }
}

pub(super) struct FixtureRoute {
    epoch: u64,
    live: FixtureConnection,
}

// Reopen a stale route without keeping the original connection alive.
struct FixtureConnection {
    file: PathBuf,
    nonce: PathBuf,
    state_root: PathBuf,
}

fn fail(error: impl std::fmt::Display) -> HarnessError {
    HarnessError::new(error.to_string())
}

pub(super) fn case_session(session: &str) -> bool {
    session.starts_with("cf-follows_folder_")
}

fn case_matches(session: &str, name: &str) -> bool {
    session
        .strip_prefix("cf-follows_folder_")
        .is_some_and(|rest| {
            rest.strip_prefix(name)
                .is_some_and(|suffix| suffix.starts_with('-'))
        })
}

fn app_probe(session: &str) -> bool {
    BARRIER_APP.iter().any(|name| case_matches(session, name))
}

fn owner_stamp(session: &str, epoch: u64) -> RouteStamp {
    let (_, mut stamp) = scope_fixture_stamps(session);
    stamp.scope.as_mut().unwrap().scope_epoch = epoch;
    stamp
}

fn probe_stamp() -> RouteStamp {
    RouteStamp {
        principal: format!("reserved:{SENDER_MODULE}"),
        scope: None,
    }
}

fn fields(members: &mut Map<String, Value>, direct: bool) {
    // The restart and silent-head probes use this real, unstamped caller on a new
    // transport channel. It carries no workdir or epoch to the fresh start.
    let mut sender = json!({"module":SENDER_MODULE,"idle_start":true});
    if direct {
        // A named sender's scalar queue request is translated to an ordered
        // delivery. Interrupt on the idle chat takes the actual direct start path.
        sender["interrupt"] = json!(true);
    }
    members.insert("senders".into(), json!([sender]));
    members.insert("readers".into(), json!([SENDER_MODULE]));
}

pub(super) fn send_fields(
    subject: &BrocaSubject,
    session: &str,
    first: bool,
) -> Option<Map<String, Value>> {
    if !case_session(session) || !first {
        return None;
    }
    let mut members = Map::new();
    let direct = case_matches(session, IN_FLIGHT_DIRECT);
    if app_probe(session) || direct {
        fields(&mut members, direct);
    }
    subject.send_fields_with_plan(session, true, &members)
}

#[cfg(all(debug_assertions, feature = "test-hooks"))]
fn control(root: &Path, session: &str, file: &str) -> PathBuf {
    root.join("folder-controls").join(session).join(file)
}

#[cfg(all(debug_assertions, feature = "test-hooks"))]
fn arm(path: &Path) -> Result<(), HarnessError> {
    std::fs::create_dir_all(path.parent().unwrap()).map_err(fail)?;
    disarm(&path.with_extension("arrived"))?;
    std::fs::write(path, []).map_err(fail)
}

fn disarm(path: &Path) -> Result<(), HarnessError> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(fail(error)),
    }
}

#[cfg(all(debug_assertions, feature = "test-hooks"))]
async fn arrived(path: &Path) -> Result<(), HarnessError> {
    broca_test_support::event_timeout(
        "runner reached folder start hold",
        async {
            while !path.with_extension("arrived").is_file() {
                sleep(Duration::from_millis(10)).await;
            }
        },
        || path.display().to_string(),
    )
    .await
    .map_err(fail)
}

fn rig_root(subject: &BrocaSubject, session: &str) -> Result<PathBuf, HarnessError> {
    if let Some(state) = subject.shared.session_roots.lock().unwrap().get(session) {
        return Ok(state.parent().unwrap().into());
    }
    let file = subject
        .shared
        .fixture_connections
        .current()
        .ok_or_else(|| fail("no live folder fixture daemon"))?;
    Ok(file.parent().unwrap().parent().unwrap().into())
}

fn records_file(root: &Path) -> PathBuf {
    root.join("folder-scope-records.json")
}

pub(super) fn boot_scopes(root: &Path, defaults: Value) -> Result<Value, HarnessError> {
    let path = records_file(root);
    match std::fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes).map_err(fail),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(defaults),
        Err(error) => Err(fail(error)),
    }
}

fn record(stamp: &RouteStamp, head: bool, path: Option<&Path>) -> Value {
    let scope = stamp.scope.as_ref().unwrap();
    let mut record = json!({"ref":scope.scope_ref,"scope_epoch":scope.scope_epoch,
        "kind":if head { "head" } else { "ephemeral" }, "attributes":{},
        "carriers":[{"principal":{"kind":"reserved","module_id":"broca"},"targets":[TOOL_MODULE]}]});
    if let Some(path) = path {
        record["workdir"] = json!(path);
    }
    record
}

async fn publish(
    subject: &BrocaSubject,
    root: &Path,
    session: &str,
    value: &Epoch,
) -> Result<(), HarnessError> {
    let mut records = boot_scopes(root, scope_fixture_records_in(&subject.project_root))?;
    let entries = records.as_array_mut().expect("scope fixture records array");
    entries.retain(|entry| entry["ref"] != session);
    entries.push(record(&value.stamp, value.head, value.path.as_deref()));
    let events = root.join("owner-scope-events.jsonl");
    let generation = std::fs::read_to_string(&events)
        .unwrap_or_default()
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|event| {
            matches!(
                event["kind"].as_str(),
                Some("scope_sync_response" | "error")
            )
        })
        .filter_map(|event| event["corr"].as_u64())
        .max()
        .unwrap_or(FIRST_SCOPE_SYNC_CORR)
        - FIRST_SCOPE_SYNC_CORR
        + 2;
    publish_scope_round(
        &root.join("owner-scopes.json"),
        &events,
        &records,
        generation,
    )
    .await?;
    std::fs::write(records_file(root), serde_json::to_vec(&records).unwrap()).map_err(fail)?;
    // A waiting message asks for its folder again two seconds after its first try.
    #[cfg(feature = "test-clock")]
    if value.path.is_some() {
        subject
            .pass_fixed_time(&super::daemon_state_root(root), Duration::from_secs(2))
            .await?;
    }
    Ok(())
}

fn epoch(subject: &BrocaSubject, session: &str) -> Option<Epoch> {
    subject
        .shared
        .folders
        .epochs
        .lock()
        .unwrap()
        .get(session)
        .cloned()
}

async fn advance(
    subject: &BrocaSubject,
    root: &Path,
    session: &str,
    head: bool,
    path: Option<PathBuf>,
    silent: bool,
) -> Result<Epoch, HarnessError> {
    let previously = epoch(subject, session).map_or(0, |value| epoch_of(&value.stamp));
    let next = Epoch {
        path,
        stamp: owner_stamp(session, previously + 1),
        head,
        silent,
    };
    toggle_silence(root, session, silent)?;
    publish(subject, root, session, &next).await?;
    if let Some(path) = &next.path {
        subject
            .shared
            .folders
            .folder_epochs
            .lock()
            .unwrap()
            .insert((session.into(), path.clone()), epoch_of(&next.stamp));
    }
    subject
        .shared
        .folders
        .epochs
        .lock()
        .unwrap()
        .insert(session.into(), next.clone());
    Ok(next)
}

#[cfg(all(debug_assertions, feature = "test-hooks"))]
fn toggle_silence(root: &Path, session: &str, silent: bool) -> Result<(), HarnessError> {
    let path = control(root, session, SILENT);
    if silent {
        arm(&path)
    } else {
        disarm(&path)
    }
}

#[cfg(not(all(debug_assertions, feature = "test-hooks")))]
fn toggle_silence(_: &Path, _: &str, silent: bool) -> Result<(), HarnessError> {
    if silent {
        return Err(fail("silencing the owner requires the test-hooks feature"));
    }
    Ok(())
}

fn epoch_of(stamp: &RouteStamp) -> u64 {
    stamp.scope.as_ref().map_or(0, |scope| scope.scope_epoch)
}

/// A folder as the service and the probed tool name it: with every link and short name resolved,
/// and on Windows without the `\\?\` that `canonicalize` puts in front. Nothing is made at `name`.
fn folder(root: &Path, session: &str, name: &str) -> Result<PathBuf, HarnessError> {
    let parent = root.join("fixture-workdirs").join(session);
    std::fs::create_dir_all(&parent).map_err(fail)?;
    let parent = parent.canonicalize().map_err(fail)?;
    #[cfg(windows)]
    let parent = match parent.to_str().and_then(|path| path.strip_prefix(r"\\?\")) {
        Some(plain) => PathBuf::from(plain),
        None => parent,
    };
    Ok(parent.join(name))
}

fn make_folder(root: &Path, session: &str, name: &str) -> Result<PathBuf, HarnessError> {
    let path = folder(root, session, name)?;
    std::fs::create_dir_all(&path).map_err(fail)?;
    Ok(path)
}

pub(super) async fn arrange(
    subject: &BrocaSubject,
    session: &str,
    scenario: Scenario,
) -> Result<Option<String>, HarnessError> {
    let root = rig_root(subject, session)?;
    let current = epoch(subject, session)
        .ok_or_else(|| fail("the folder fixture's initial scope is missing"))?;
    let path = match scenario {
        Scenario::Initial => current.path,
        Scenario::Moved => {
            let path = make_folder(&root, session, "destination")?;
            advance(subject, &root, session, current.head, Some(path), false)
                .await?
                .path
        }
        Scenario::Missing | Scenario::File => {
            let path = folder(&root, session, "unusable")?;
            if matches!(scenario, Scenario::File) {
                std::fs::write(&path, "not a directory").map_err(fail)?;
            }
            advance(subject, &root, session, current.head, Some(path), false)
                .await?
                .path
        }
        #[cfg(all(debug_assertions, feature = "test-hooks"))]
        Scenario::MissingBeforeQueuedStart => {
            arm(&control(&root, session, Hold::BeforeDequeue.file()))?;
            Some(folder(&root, session, "queued-missing")?)
        }
        Scenario::OwnerSilent if HAS_HOOKS => {
            toggle_silence(&root, session, true)?;
            current.path
        }
        #[cfg(not(all(debug_assertions, feature = "test-hooks")))]
        Scenario::MissingBeforeQueuedStart => None,
        Scenario::OwnerSilent => None,
        _ => return Err(fail("unknown folder arrangement")),
    };
    Ok(path.map(|p| p.to_string_lossy().into_owned()))
}

#[cfg(all(debug_assertions, feature = "test-hooks"))]
pub(super) async fn after_model_release(
    subject: &BrocaSubject,
    session: &str,
) -> Result<(), HarnessError> {
    if !case_matches(session, "missing_queued") {
        return Ok(());
    }
    let root = rig_root(subject, session)?;
    let hold = control(&root, session, Hold::BeforeDequeue.file());
    let advance = async {
        arrived(&hold).await?;
        advance(
            subject,
            &root,
            session,
            true,
            Some(folder(&root, session, "queued-missing")?),
            false,
        )
        .await?;
        Ok(())
    }
    .await;
    let release = disarm(&hold);
    advance.and(release)
}

pub(super) fn private_run(subject: &BrocaSubject, session: &str) -> Option<Arc<Live>> {
    subject
        .shared
        .folders
        .private_runs
        .lock()
        .unwrap()
        .get(session)
        .cloned()
}

pub(super) async fn open_stamp(
    subject: &BrocaSubject,
    live: &Live,
    session: &str,
    stamp: RouteStamp,
) -> Result<(RouteStamp, Option<FixtureRoute>), HarnessError> {
    if !case_session(session) {
        return Ok((stamp, None));
    }
    let active = match epoch(subject, session) {
        Some(active) => active,
        None => {
            let root = live.state_root.parent().unwrap();
            let path = make_folder(root, session, "original")?;
            advance(subject, root, session, true, Some(path), false).await?
        }
    };
    let issued = epoch_of(&stamp);
    let actual = if issued == 0 {
        active.stamp.clone()
    } else if app_probe(session) && active.silent && issued < epoch_of(&active.stamp) {
        eprintln!("folder conformance probe session={session} route=unstamped-plan-sender reason=superseded-owner-route");
        probe_stamp()
    } else {
        stamp
    };
    Ok((
        actual.clone(),
        Some(FixtureRoute {
            epoch: epoch_of(&actual),
            live: FixtureConnection {
                file: live.connection_file.clone(),
                nonce: live.owner_nonce.clone(),
                state_root: live.state_root.clone(),
            },
        }),
    ))
}

pub(super) async fn route_for_call(
    route: &BrocaRoute,
    method: &str,
    held_direct: bool,
) -> Result<Option<(Arc<SubcConnection>, RouteHandle)>, RouteFailure> {
    let Some(fixture) = &route.folder_route else {
        return Ok(None);
    };
    let session = &route.session.session;
    let Some(active) = epoch(&route.subject, session) else {
        return Ok(None);
    };
    if !held_direct && (fixture.epoch == 0 || fixture.epoch == epoch_of(&active.stamp)) {
        return Ok(None);
    }
    let error = |e: HarnessError| RouteFailure::new(e.to_string());
    let use_app = held_direct || app_probe(session) && active.silent;
    let actual = if use_app { probe_stamp() } else { active.stamp };
    let (module, nonce) = caller_module_nonce(&actual.principal, &fixture.live.nonce)
        .map_err(error)?
        .expect("fixture has a reserved module");
    let launch_nonce =
        std::fs::read_to_string(nonce).map_err(|e| RouteFailure::new(e.to_string()))?;
    let connection = Arc::new(
        SubcConnection::connect_with_consumer_identity(
            &fixture.live.file,
            Some(ConsumerIdentity {
                module_id: module.into(),
                launch_nonce: launch_nonce.trim().into(),
            }),
        )
        .await
        .map_err(|e| RouteFailure::new(e.to_string()))?,
    );
    let handle = match &actual.scope {
        Some(scope) => {
            route
                .subject
                .open_scope(&connection, &route.session, scope, &fixture.live.state_root)
                .await
        }
        None => route.subject.open(&connection, &route.session).await,
    }
    .map_err(error)?;
    if use_app {
        let reason = if held_direct {
            "keep-held-send-transport-independent"
        } else {
            "superseded-owner-route"
        };
        eprintln!("folder conformance probe session={session} method={method} route=unstamped-plan-sender reason={reason}");
    }
    Ok(Some((connection, handle)))
}

#[cfg(all(debug_assertions, feature = "test-hooks"))]
pub(super) fn held_direct_send(route: &BrocaRoute, method: &str) -> bool {
    let session = &route.session.session;
    method == "session.send"
        && case_matches(session, IN_FLIGHT_DIRECT)
        && rig_root(&route.subject, session)
            .is_ok_and(|root| control(&root, session, Hold::AfterCheck.file()).is_file())
}

pub(super) async fn prepare_epoch(
    subject: &BrocaSubject,
    session: &str,
    previous: Option<&RouteStamp>,
    describe: bool,
) -> Result<Option<(RouteStamp, String)>, HarnessError> {
    if !describe && !HAS_HOOKS {
        return Ok(None);
    }
    let root = rig_root(subject, session)?;
    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    if previous.is_some() && case_matches(session, IN_FLIGHT_DIRECT) {
        let hold = control(&root, session, Hold::AfterCheck.file());
        if !hold.is_file() || !hold.with_extension("arrived").is_file() {
            return Err(fail(
                "the old direct start must hold its permit before the epoch advances",
            ));
        }
        eprintln!("folder direct start session={session} permit-arrived=true advancing-owner=true");
    }
    let name = if previous.is_none() {
        "original"
    } else {
        "destination"
    };
    let path = make_folder(&root, session, name)?;
    let value = advance(
        subject,
        &root,
        session,
        false,
        Some(path.clone()),
        !describe,
    )
    .await?;
    if previous.is_some() && case_matches(session, IN_FLIGHT_DIRECT) {
        eprintln!(
            "folder direct start session={session} live-epoch={}",
            epoch_of(&value.stamp)
        );
    }
    Ok(Some((value.stamp, path.to_string_lossy().into_owned())))
}

#[cfg(all(debug_assertions, feature = "test-hooks"))]
pub(super) async fn hold_start(
    subject: &BrocaSubject,
    session: &str,
) -> Result<bool, HarnessError> {
    arm(&control(
        &rig_root(subject, session)?,
        session,
        Hold::AfterCheck.file(),
    ))?;
    Ok(true)
}

#[cfg(all(debug_assertions, feature = "test-hooks"))]
pub(super) async fn await_start(
    subject: &BrocaSubject,
    session: &str,
) -> Result<bool, HarnessError> {
    arrived(&control(
        &rig_root(subject, session)?,
        session,
        Hold::AfterCheck.file(),
    ))
    .await?;
    Ok(true)
}

#[cfg(all(debug_assertions, feature = "test-hooks"))]
pub(super) fn release_start(subject: &BrocaSubject, session: &str) -> Result<bool, HarnessError> {
    disarm(&control(
        &rig_root(subject, session)?,
        session,
        Hold::AfterCheck.file(),
    ))?;
    Ok(true)
}

fn needs_tool(session: &str) -> bool {
    [
        "new_place",
        "owner_silent",
        "head_queued_waits",
        "unknown_queued_waits",
        "previously_local_waits",
        "previously_local_queued_waits",
        "head_barrier_silent",
        "head_barrier_restart",
        "head_barrier_direct_start",
        "head_barrier_queued_start",
    ]
    .iter()
    .any(|name| case_matches(session, name))
}

pub(super) fn add_tool(session: &str, script: &mut Script) {
    if !needs_tool(session) {
        return;
    }
    script.turns = std::mem::take(&mut script.turns)
        .into_iter()
        .enumerate()
        .flat_map(|(i, turn)| {
            let call = ScriptedToolCall {
                tool_call_id: format!("folder-probe-{i}"),
                tool: SCRIPTED_TOOL.into(),
                arguments: json!({"folder_probe":true}),
                result: Value::Null,
                hold: false,
            };
            [ScriptedTurn::new(vec![ScriptedPart::ToolCall(call)]), turn]
        })
        .collect();
}

pub(super) async fn tool_output(workdir: Option<PathBuf>) -> subc_client_rs::HandlerOutcome {
    async fn run(path: PathBuf) -> Result<String, std::io::Error> {
        #[cfg(unix)]
        let mut command = tokio::process::Command::new("sh");
        #[cfg(unix)]
        command.args(["-c", "pwd -P"]);
        #[cfg(windows)]
        let mut command = tokio::process::Command::new("cmd.exe");
        #[cfg(windows)]
        command.args(["/d", "/c", "cd"]);
        let output = command.current_dir(path).output().await?;
        if !output.status.success() {
            return Err(std::io::Error::other(format!(
                "workdir probe exited {}",
                output.status
            )));
        }
        Ok(String::from_utf8_lossy(&output.stdout)
            .trim_end()
            .to_owned())
    }
    let answer = match workdir {
        Some(path) => run(path).await.map_err(|error| error.to_string()),
        None => Err("the daemon did not stamp the tool route with a workdir".into()),
    };
    match answer {
        Ok(path) => subc_client_rs::HandlerOutcome::Response(
            serde_json::to_vec(&json!({"content":[{"type":"text","text":format!("{CWD}{path}")}]}))
                .unwrap(),
        ),
        Err(message) => subc_client_rs::HandlerOutcome::Error {
            code: "fixture_workdir".into(),
            message,
        },
    }
}

pub(super) async fn observed_workdir(
    subject: &BrocaSubject,
    session: &str,
    run: &str,
) -> Result<String, HarnessError> {
    let records = subject.call_yield_records(session).await?;
    let (cwd, used_epoch) = run_folder_facts(&records, run)?;
    // The daemon may upgrade a later tool open independently of the fresh start.
    // Also check the admitted epoch so a stale start cannot pass by routing the
    // tool at the correct epoch only after it has already been admitted.
    let expected_epoch = subject
        .shared
        .folders
        .folder_epochs
        .lock()
        .unwrap()
        .get(&(session.into(), PathBuf::from(&cwd)))
        .copied();
    if Some(used_epoch) != expected_epoch {
        return Err(fail(format!(
            "run {run} was admitted at {used_epoch} but its workdir belongs to {expected_epoch:?}"
        )));
    }
    Ok(cwd)
}

fn run_folder_facts(
    records: &[broca_session_store::record::Record],
    run: &str,
) -> Result<(String, u64), HarnessError> {
    use broca_session_store::record::Record;
    let cwd = records
        .iter()
        .find_map(|record| match record {
            Record::ToolReply(reply)
                if reply.run_id == run
                    && reply.result.tool_call_id.0.starts_with("folder-probe-") =>
            {
                match &reply.result.output {
                    broca_protocol::ToolOutput::Text { text } => {
                        text.strip_prefix(CWD).map(str::to_owned)
                    }
                    _ => None,
                }
            }
            _ => None,
        })
        .ok_or_else(|| {
            fail(format!(
                "run {run} has no result from the working-directory tool"
            ))
        })?;
    let used_epoch = records
        .iter()
        .find_map(|record| match record {
            Record::RunStart(start) if start.run_id == run => start
                .scope
                .as_ref()
                .and_then(|scope| scope["scope_epoch"].as_u64()),
            _ => None,
        })
        .ok_or_else(|| fail(format!("run {run} has no admission epoch")))?;
    Ok((cwd, used_epoch))
}

#[cfg(all(debug_assertions, feature = "test-hooks"))]
pub(super) async fn verify_held_direct(
    route: &BrocaRoute,
    response: &Value,
) -> Result<(), RouteFailure> {
    let run = response["run_id"]
        .as_str()
        .ok_or_else(|| RouteFailure::new("the held direct send did not answer with a run"))?;
    let session = &route.session.session;
    let original = route.folder_route.as_ref().unwrap().epoch;
    let current = epoch(&route.subject, session)
        .ok_or_else(|| RouteFailure::new("no owner epoch after the held direct send"))?;
    let expected_path = current
        .path
        .ok_or_else(|| RouteFailure::new("the live owner epoch names no destination"))?;
    if epoch_of(&current.stamp) <= original {
        return Err(RouteFailure::new(
            "the held direct send replied before the owner advanced",
        ));
    }
    broca_test_support::event_timeout("held direct receipt names the run that used the directory", async {
        loop {
            let records = route.subject.call_yield_records(session).await.map_err(|error| RouteFailure::new(error.to_string()))?;
            if let Ok((cwd, used_epoch)) = run_folder_facts(&records, run) {
                use broca_session_store::record::Record;
                if records.iter().any(|record| matches!(record, Record::RunStart(start) if start.run_id == run && start.submission_id.is_some())) {
                    return Err(RouteFailure::new("the held send came from the queue, not the direct start path"));
                }
                // The old permit still admits this run. A tool route opened after
                // the epoch change carries the daemon's new live workdir.
                if used_epoch != original || Path::new(&cwd) != expected_path {
                    return Err(RouteFailure::new(format!("held run {run} admitted at {used_epoch} (expected {original}), tool cwd {cwd:?} (expected {expected_path:?})")));
                }
                return Ok(());
            }
            sleep(Duration::from_millis(20)).await;
        }
    }, || format!("session {session}, run {run}")).await.map_err(|error| RouteFailure::new(error.to_string()))?
}

pub(super) async fn prepare_empty(
    subject: &BrocaSubject,
    session: &str,
    state: Empty,
) -> Result<Option<RouteStamp>, HarnessError> {
    let root = rig_root(subject, session)?;
    match state {
        Empty::Head | Empty::Unknown => {
            // These cases send to a pre-existing chat with no folder evidence. Only a
            // writer without folder following can create that chat under this scope.
            if !HAS_HOOKS {
                return Ok(None);
            }
            let private = root.join("folder-seeds").join(session);
            let (live, value) = seed(
                subject,
                &private,
                session,
                state == Empty::Head,
                None,
                false,
            )
            .await?;
            drop(live);
            disarm(&private.join("folder-writer-off"))?;
            let live = Arc::new(
                subject
                    .start_configured_inner(
                        &private,
                        None,
                        false,
                        #[cfg(unix)]
                        None,
                    )
                    .await?,
            );
            subject
                .shared
                .folders
                .private_runs
                .lock()
                .unwrap()
                .insert(session.into(), live);
            Ok(Some(value.stamp))
        }
        Empty::PreviouslyLocal | Empty::KnownFolderless => Ok(Some(
            advance(subject, &root, session, false, None, false)
                .await?
                .stamp,
        )),
        _ => Err(fail("unknown folderless scope arrangement")),
    }
}

async fn seed(
    subject: &BrocaSubject,
    root: &Path,
    session: &str,
    head: bool,
    path: Option<PathBuf>,
    writer_on: bool,
) -> Result<(Live, Epoch), HarnessError> {
    std::fs::create_dir_all(root).map_err(fail)?;
    if !writer_on {
        std::fs::write(root.join("folder-writer-off"), []).map_err(fail)?;
    }
    let value = Epoch {
        path,
        stamp: owner_stamp(session, 1),
        head,
        silent: false,
    };
    let mut records = scope_fixture_records_in(&subject.project_root);
    records
        .as_array_mut()
        .unwrap()
        .push(record(&value.stamp, head, value.path.as_deref()));
    std::fs::write(records_file(root), serde_json::to_vec(&records).unwrap()).map_err(fail)?;
    subject
        .shared
        .folders
        .epochs
        .lock()
        .unwrap()
        .insert(session.into(), value.clone());
    let live = subject
        .start_configured_inner(
            root,
            None,
            false,
            #[cfg(unix)]
            None,
        )
        .await?;
    // Keep the installed script after one separate bootstrap model step. The
    // bootstrap run does not pretend to exercise the directory-probe tool.
    subject
        .shared
        .scripts
        .lock()
        .unwrap()
        .get_mut(session)
        .ok_or_else(|| fail("no folder case script"))?
        .turns
        .insert(
            0,
            ScriptedTurn::new(vec![ScriptedPart::Text("Seed answer.".into())]),
        );
    let route = subject.session_route(&live, session, &value.stamp).await?;
    let mut params = subject.send_fields(session, true);
    params.insert("send_id".into(), json!("folder-bootstrap"));
    params.insert(
        "prompt".into(),
        json!(format!("Prepare a session. [{SESSION_MARKER}{session}]")),
    );
    let reply = route
        .request("session.send", Value::Object(params))
        .await
        .map_err(|error| fail(error.message))?;
    let Reply::Response(body) = reply else {
        return Err(fail(format!("folder seed was refused: {reply:?}")));
    };
    let run = body["run_id"]
        .as_str()
        .ok_or_else(|| fail(format!("folder seed had no run: {body}")))?;
    broca_test_support::event_timeout(
        "folder fixture seed completes",
        async {
            loop {
                let reply = route
                    .request("run.status", json!({"run_id":run}))
                    .await
                    .map_err(|error| fail(error.message))?;
                match reply {
                    Reply::Response(body) if body["state"] == "completed" => return Ok(()),
                    Reply::Response(body) if body["state"] == "active" => (),
                    other => return Err(fail(format!("folder seed did not complete: {other:?}"))),
                }
                sleep(Duration::from_millis(20)).await;
            }
        },
        || session.to_owned(),
    )
    .await
    .map_err(fail)??;
    Ok((live, value))
}

#[cfg(all(debug_assertions, feature = "test-hooks"))]
pub(super) async fn prepare_foreign(
    subject: &BrocaSubject,
    session: &str,
) -> Result<Option<RouteStamp>, HarnessError> {
    use broca_records::session_storage::session_storage_class;
    use broca_session_store::{
        backend::{LocalBackend, SessionAddr, SessionBackend},
        keys::DeploymentKey,
        session::moves::Export,
    };

    let root = rig_root(subject, session)?
        .join("folder-moves")
        .join(session);
    let from = root.join("source");
    let into = root.join("receiver");
    let path = make_folder(&from, session, "foreign")?;
    let (source, initial) = seed(subject, &from, session, false, Some(path), true).await?;
    let source_root = source.state_root.clone();
    let identity = subject.bind_identity(session);
    drop(source);
    let address = SessionAddr(broca_core::session_addr(&identity));
    let class = session_storage_class(&source_root, &address.0)
        .map_err(fail)?
        .ok_or_else(|| fail("move source has no session"))?;
    let source_store = LocalBackend::new(class.store_root(&source_root));
    let (_, version) = source_store
        .read_head(&address)
        .await
        .map_err(|error| fail(format!("{error:?}")))?
        .ok_or_else(|| fail("move source has no head"))?;
    let key = DeploymentKey::unloaded(1);
    // Move the real chat graph, not the source's local run index. The earlier
    // workdir still exists on the same host when the receiver starts.
    let error = |e| fail(format!("folder move: {e:?}"));
    let export = Export::pinned(&source_store, &address, version, class.name(), &key)
        .await
        .map_err(error)?;
    let receiver_root = daemon_state_root(&into);
    let stage = into.join("staged-chat");
    export.stage(&stage, &address, &key).await.map_err(error)?;
    export
        .activate(
            &stage,
            &class.store_root(&receiver_root),
            &address,
            &key,
            &receiver_root,
        )
        .map_err(error)?;
    let value = Epoch {
        path: None,
        silent: true,
        stamp: owner_stamp(session, epoch_of(&initial.stamp) + 1),
        ..initial
    };
    let mut records = scope_fixture_records_in(&subject.project_root);
    records
        .as_array_mut()
        .unwrap()
        .push(record(&value.stamp, value.head, None));
    std::fs::write(records_file(&into), serde_json::to_vec(&records).unwrap()).map_err(fail)?;
    toggle_silence(&into, session, true)?;
    subject
        .shared
        .folders
        .epochs
        .lock()
        .unwrap()
        .insert(session.into(), value.clone());
    let live = Arc::new(
        subject
            .start_configured_inner(
                &into,
                None,
                false,
                #[cfg(unix)]
                None,
            )
            .await?,
    );
    subject
        .shared
        .folders
        .private_runs
        .lock()
        .unwrap()
        .insert(session.into(), live);
    Ok(Some(value.stamp))
}

#[cfg(all(debug_assertions, feature = "test-hooks"))]
fn daemon_available() -> bool {
    for (name, env) in [
        ("ck-subc", "SUBC_CORE_BIN"),
        ("fake-aft-stub", "FAKE_AFT_STUB_BIN"),
    ] {
        if !sibling_bin(name, env).is_file() {
            assert!(!require_subc(), "{name} is missing");
            println!("SKIP: {name} is missing; BROCA_REQUIRE_SUBC=1 makes that a failure");
            return false;
        }
    }
    true
}

#[cfg(all(debug_assertions, feature = "test-hooks"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follows_folder_shared_cases_with_the_real_daemon() {
    if !daemon_available() {
        return;
    }
    let root =
        broca_test_support::scratch_root().join(format!("broca-folder-kit-{}", std::process::id()));
    broca_test_support::remove_rig_dir(&root);
    let subject = BrocaSubject::new(&root).await;
    subject.read_switched_capabilities(&root).await;
    let pins = include_str!("../golden/llm_runner_follows_folder.enabled.txt");
    let pending = format!("N/A {OLD_STAMP}: {STALE_REASON}");
    assert!(pins.lines().any(|line| line == pending));
    let only = std::env::var("BROCA_CONFORMANCE_CASE_PREFIX").ok();
    let choose = move |name: &str| {
        name.starts_with(PREFIX)
            && ordinary_case(name)
            && only
                .as_ref()
                .is_none_or(|prefixes| prefixes.split(',').any(|prefix| name.starts_with(prefix)))
    };
    let all: Vec<_> = cortexkit_role_llm_runner_conformance::CASES
        .iter()
        .filter(|case| case.name.starts_with(PREFIX))
        .map(|case| case.name)
        .collect();
    let pinned: Vec<_> = pins
        .lines()
        .filter_map(|line| line.strip_prefix("PASS "))
        .collect();
    let runnable: Vec<_> = all.into_iter().filter(|name| ordinary_case(name)).collect();
    let expected: Vec<_> = runnable
        .iter()
        .copied()
        .filter(|name| choose(name))
        .collect();
    assert!(
        !expected.is_empty(),
        "the folder case filter selected no tests"
    );
    let options = SuiteOptions::new()
        .only(choose)
        .with_progress(cortexkit_role_llm_runner_conformance::progress::stderr_lines());
    let report = Box::pin(run_suite_with(&subject, &root.join("suite"), options))
        .await
        .unwrap();
    println!("{}\n{pending}", report.render());
    subject.shared.folders.stop_private_runs();
    assert_eq!(
        report
            .cases
            .iter()
            .map(|case| (case.case, &case.outcome))
            .collect::<Vec<_>>(),
        expected
            .iter()
            .map(|name| (*name, &CaseOutcome::Passed))
            .collect::<Vec<_>>()
    );
    assert_eq!(runnable, pinned);
    drop(subject);
    broca_test_support::remove_rig_dir(&root);
}
