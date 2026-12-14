use super::{
    caller_module_nonce, send_reply, sibling_bin, BrocaRoute, BrocaSubject, Live, RouteStamp,
    Script, ScriptedPart, ScriptedTurn, OWNER_MODULE, SENDER_MODULE, SESSION_MARKER,
};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use broca_core::SessionRefIndex;
use broca_subc::SubscribeStream;
use cortexkit_role_llm_runner_conformance::{LlmRunnerSubject, Reply, RunnerRoute};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs, path::Path, time::Duration};

pub(super) const OWNER: &str = "prefrontal";
pub(super) const CHAT_VIEWS: &str = "occipital";
const SCOPE: &str = "quick-session-scope";
const SESSION: &str = "quick-session-direct";
const DENIED: &str = "quick-session-owner-only";
const DELETED: &str = "quick-session-deleted";
const NEVER_CREATED: &str = "quick-session-never-created";
const AMBIGUOUS: &str = "quick-session-ambiguous";
const SECOND_SEND: &str = "chat-views-follow-up";
const PICTURE_PROMPT: &str = "Look at the sample picture.";
const PNG: &[u8] = include_bytes!("../../../broca-provider/examples/media-live/fixtures/image.png");
const SAMPLE_DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/samples/quick-session-direct-v1"
);

pub(super) fn configure_callers(config: &mut Value, project_root: &Path) -> Value {
    config["scope_authority_owners"] = json!([OWNER]);
    let modules = config["modules"].as_object_mut().unwrap();
    for (old, new) in [(OWNER_MODULE, OWNER), (SENDER_MODULE, CHAT_VIEWS)] {
        let mut stub = modules.remove(old).unwrap();
        stub["env"]["FAKE_AFT_MODULE_ID"] = json!(new);
        assert!(modules.insert(new.into(), stub).is_none());
    }
    json!([{
        "ref":SCOPE, "scope_epoch":1, "kind":"head", "project_id":"sample-project",
        "workdir":project_root, "attributes":{}, "carriers":[]
    }])
}

fn views() -> RouteStamp {
    RouteStamp {
        principal: format!("reserved:{CHAT_VIEWS}"),
        scope: None,
    }
}

fn owner() -> RouteStamp {
    let principal = format!("reserved:{OWNER}");
    RouteStamp {
        principal: principal.clone(),
        scope: Some(cortexkit_role_harness::ScopeStamp {
            owner: principal,
            scope_ref: SCOPE.into(),
            scope_epoch: 1,
        }),
    }
}

fn start_params(session: &str) -> Value {
    let composition = json!({"providers":[],"step_transform_items":[]});
    // The local model uses a marker to pick the script, and this catalog row accepts images.
    let plan = json!({
        "tool_items":[], "system_text_items":[], "step_transform_items":[],
        "model":{"provider":"xai","model":"conformance-media-true"},
        "composition":composition,
        "composition_digest":cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),
        "readers":if session == DENIED { json!([]) } else { json!([CHAT_VIEWS]) },
        "senders":if session == DENIED { json!([]) } else {
            json!([{"module":CHAT_VIEWS,"idle_start":true,"interrupt":true}])
        },
    });
    // Keep the effective plan free of tools; the marker travels in the owner's synthetic prompt.
    json!({
        "prompt":format!("Start the sample chat. [{SESSION_MARKER}{session}]"),
        "send_id":"owner-first", "session_class":"head", "plan":plan
    })
}

fn read_params() -> Value {
    json!({"include_display_facts":true, "include_rich_ui":true, "media":"media_refs", "tool_media":"refs"})
}

fn add_text(send_id: &str, prompt: &str) -> Value {
    json!({"send_id":send_id, "prompt":prompt, "delivery":["idle_start"]})
}

fn body(method: &str, params: Value) -> Vec<u8> {
    serde_json::to_vec(&json!({"method":method,"params":params})).unwrap()
}

fn decode(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap()
}

fn success(reply: Reply) -> Value {
    match reply {
        Reply::Response(body) => body,
        other => panic!("expected a successful reply: {other:?}"),
    }
}

async fn request(route: &BrocaRoute, method: &'static str, params: Value) -> Value {
    success(route.request(method, params).await.unwrap())
}

async fn wait_for_state(route: &BrocaRoute, run: Option<&Value>, state: &str) {
    broca_test_support::wait_until("quick session lifecycle state", || async {
        let params = run.map_or_else(|| json!({}), |id| json!({"run_id":id}));
        let status = request(route, "run.status", params).await;
        if status["state"] == state {
            return Ok(());
        }
        assert!(
            matches!(
                status["state"].as_str(),
                Some("active" | "pending" | "completed" | "cancelled")
            ),
            "unexpected run status {status}"
        );
        Err(format!("waiting for {state} on {run:?}: {status}"))
    })
    .await;
}

type Samples = BTreeMap<String, Vec<u8>>;

async fn capture(
    samples: &mut Samples,
    route: &BrocaRoute,
    label: &str,
    method: &'static str,
    params: Value,
    refusal: Option<&str>,
) -> Value {
    let request = body(method, params);
    let reply = route
        .connection
        .route_request_terminal_with_deadline(
            &route.route,
            request.clone(),
            send_reply::deadline(method),
        )
        .await
        .unwrap();
    let reply = match (reply, refusal) {
        (Ok(bytes), None) => bytes,
        (Err(bytes), Some(code)) => {
            assert_eq!(
                decode(&bytes)["code"],
                code,
                "{label}: {}",
                String::from_utf8_lossy(&bytes)
            );
            bytes
        }
        (Ok(bytes) | Err(bytes), expected) => panic!(
            "{label}: expected {expected:?}, got {}",
            String::from_utf8_lossy(&bytes)
        ),
    };
    let decoded = decode(&reply);
    store_pair(samples, label, request, reply);
    if refusal.is_some() {
        decoded
    } else {
        decoded.get("result").unwrap().clone()
    }
}

fn store_pair(samples: &mut Samples, label: &str, request: Vec<u8>, reply: Vec<u8>) {
    assert!(samples
        .insert(format!("{label}.request.json"), request)
        .is_none());
    assert!(samples
        .insert(format!("{label}.reply.json"), reply)
        .is_none());
}

async fn subscribe(route: &BrocaRoute, from: Value) -> (Vec<u8>, SubscribeStream) {
    // Keep commands on their own route because the subscription stays open without a reply.
    let handle = route
        .connection
        .route_open_management("broca", &route.session)
        .await
        .unwrap();
    let request = body("session.subscribe", json!({"from":from}));
    let stream = route
        .connection
        .subscribe(&handle, request.clone())
        .await
        .unwrap();
    (request, stream)
}

async fn through(stream: &mut SubscribeStream, frames: &mut Vec<u8>, event: &str) -> Value {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        loop {
            let bytes = stream
                .next()
                .await
                .unwrap()
                .expect("subscription ended early");
            let frame = decode(&bytes);
            frames.extend_from_slice(&bytes);
            frames.push(b'\n');
            if frame["event"]["type"] == event {
                return frame;
            }
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "subscription did not reach {event}: {}",
            String::from_utf8_lossy(frames)
        )
    })
}

fn store_stream(samples: &mut Samples, label: &str, request: Vec<u8>, frames: Vec<u8>) {
    samples.insert(format!("{label}.request.json"), request);
    samples.insert(format!("{label}.frames.jsonl"), frames);
}

async fn capture_turn(samples: &mut Samples, subject: &BrocaSubject, route: &BrocaRoute) {
    let (live_request, mut live) = subscribe(route, json!("live")).await;
    let mut frames = Vec::new();
    through(&mut live, &mut frames, "display_reset").await;
    subject.hold_next_model_step(SESSION).await.unwrap();
    let sent = capture(
        samples,
        route,
        "session.send.follow-up",
        "session.send",
        add_text(SECOND_SEND, "Tell me one more sample detail."),
        None,
    )
    .await;
    assert_eq!(sent["state"], "active", "{sent}");
    let run = &sent["run_id"];
    let start = through(&mut live, &mut frames, "run_started").await;
    assert_eq!(start["event"]["run_id"], *run);
    let cursor = start["cursor"].clone();
    assert!(cursor.is_object(), "{start}");
    let status = capture(
        samples,
        route,
        "session.send_status",
        "session.send_status",
        json!({"send_id":SECOND_SEND}),
        None,
    )
    .await;
    assert_eq!(status["state"], "active", "{status}");
    assert_eq!(status["run_id"], *run);
    subject.release_model_step(SESSION).await.unwrap();
    let end = through(&mut live, &mut frames, "run_finished").await;
    assert_eq!(end["event"]["run_id"], *run);
    assert_eq!(end["event"]["reason"], "completed");
    drop(live);
    store_stream(samples, "session.subscribe.live", live_request, frames);

    let (request, mut replay) = subscribe(route, cursor).await;
    let mut frames = Vec::new();
    let replay_end = through(&mut replay, &mut frames, "run_finished").await;
    assert_eq!(replay_end["cursor"], end["cursor"]);
    assert_eq!(replay_end["event"], end["event"]);
    assert!(!frames_json(&frames)
        .iter()
        .any(|frame| frame["event"]["type"] == "run_started"));
    store_stream(samples, "session.subscribe.reconnect", request, frames);
    wait_for_state(route, None, "idle").await;
}

async fn capture_stop(
    samples: &mut Samples,
    subject: &BrocaSubject,
    owner: &BrocaRoute,
    views: &BrocaRoute,
) {
    // Cancel an owner-started turn, not the sender's own run, to exercise the interrupt grant.
    subject.hold_next_model_step(SESSION).await.unwrap();
    let sent = request(
        owner,
        "session.send",
        add_text("owner-held", "Hold this turn for the Stop sample."),
    )
    .await;
    assert_eq!(sent["state"], "active", "{sent}");
    subject.await_model_step(SESSION).await.unwrap();
    let run = &sent["run_id"];
    let ack = capture(
        samples,
        views,
        "run.cancel",
        "run.cancel",
        json!({"run_id":run,"at":"now"}),
        None,
    )
    .await;
    assert_eq!(ack, "ack");
    wait_for_state(views, Some(run), "cancelled").await;
    let status = capture(
        samples,
        views,
        "run.status.cancelled",
        "run.status",
        json!({"run_id":run}),
        None,
    )
    .await;
    assert_eq!(status["state"], "cancelled");
    subject.release_model_step(SESSION).await.unwrap();
    wait_for_state(views, None, "idle").await;
}

async fn capture_picture(samples: &mut Samples, views: &BrocaRoute) {
    let sha = format!("{:x}", Sha256::digest(PNG));
    let begun = capture(
        samples,
        views,
        "session.upload_begin",
        "session.upload_begin",
        json!({"mime":"image/png","bytes":PNG.len(),"sha256":sha}),
        None,
    )
    .await;
    let upload = begun["upload_id"].as_str().unwrap();
    let split = PNG.len() / 2;
    for (label, offset, bytes) in [("first", 0, &PNG[..split]), ("last", split, &PNG[split..])] {
        let appended = capture(
            samples,
            views,
            &format!("session.upload_append.{label}"),
            "session.upload_append",
            json!({"upload_id":upload,"offset":offset,"data":STANDARD.encode(bytes)}),
            None,
        )
        .await;
        assert_eq!(appended["received"], offset + bytes.len());
        if offset == 0 {
            let status = capture(
                samples,
                views,
                "session.upload_status",
                "session.upload_status",
                json!({"upload_id":upload}),
                None,
            )
            .await;
            assert_eq!(status, json!({"state":"open","received":split}));
        }
    }
    let committed = capture(
        samples,
        views,
        "session.upload_commit",
        "session.upload_commit",
        json!({"upload_id":upload}),
        None,
    )
    .await;
    assert_eq!(
        committed,
        json!({"state":"committed","sha256":sha,"mime":"image/png","bytes":PNG.len()})
    );
    let mut send = add_text("chat-views-picture", PICTURE_PROMPT);
    send["content"] = json!([{"type":"upload","upload_id":upload}]);
    let sent = capture(
        samples,
        views,
        "session.send.picture",
        "session.send",
        send,
        None,
    )
    .await;
    assert_eq!(sent["state"], "active", "{sent}");
    wait_for_state(views, Some(&sent["run_id"]), "completed").await;
    let page = capture(
        samples,
        views,
        "session.read.picture",
        "session.read",
        read_params(),
        None,
    )
    .await;
    let reference = picture_ref(&page);
    assert_eq!(reference["sha256"], sha);
    let media = capture(
        samples,
        views,
        "session.media_read",
        "session.media_read",
        json!({"sha256":reference["sha256"],"offset":0,"length":reference["byte_size"]}),
        None,
    )
    .await;
    assert_eq!(
        media,
        json!({"data":STANDARD.encode(PNG),"size":PNG.len(),"mime":"image/png"})
    );
}

fn picture_ref(page: &Value) -> &Value {
    let message = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| {
            row["message"]["role"] == "user"
                && row["message"]["content"][0]["text"] == PICTURE_PROMPT
        })
        .unwrap_or_else(|| panic!("the picture message is missing: {page}"));
    let reference = &message["message"]["content"][1];
    assert_eq!(message["sender"], CHAT_VIEWS, "{message}");
    assert_eq!(reference["type"], "media_ref", "{message}");
    reference
}

async fn open_by(
    subject: &BrocaSubject,
    live: &Live,
    session: &str,
    caller: RouteStamp,
) -> BrocaRoute {
    subject.session_route(live, session, &caller).await.unwrap()
}

async fn capture_absence(samples: &mut Samples, subject: &BrocaSubject, live: &Live) {
    let never = open_by(subject, live, NEVER_CREATED, views()).await;
    for (label, method) in [
        ("session.read.never-created", "session.read"),
        ("session.head.never-created", "session.head"),
    ] {
        let reply = capture(samples, &never, label, method, json!({}), None).await;
        assert_eq!(reply["incarnation"], "unwritten", "{reply}");
        if method == "session.read" {
            assert_eq!(reply["messages"], json!([]));
        }
    }

    for session in [DENIED, DELETED] {
        let owner_route = open_by(subject, live, session, owner()).await;
        let sent = request(&owner_route, "session.send", start_params(session)).await;
        wait_for_state(&owner_route, Some(&sent["run_id"]), "completed").await;
        wait_for_state(&owner_route, None, "idle").await;
        if session == DELETED {
            let released = request(&owner_route, "session.release", json!({})).await;
            assert_eq!(released["state"], "deleted", "{released}");
        }
        let views_route = open_by(subject, live, session, views()).await;
        if session == DELETED {
            capture(
                samples,
                &views_route,
                "session.read.deleted",
                "session.read",
                json!({}),
                Some("unknown_session"),
            )
            .await;
        } else {
            capture(
                samples,
                &views_route,
                "session.send.not-granted",
                "session.send",
                add_text("chat-views-refused", "Do not admit this send."),
                Some("scope_owner_mismatch"),
            )
            .await;
        }
    }
}

async fn capture_ambiguous(samples: &mut Samples, live: &Live, project_root: &Path) {
    use subc_control::{ClientControlRequest, ConsumerIdentity};
    use subc_protocol::{Flags, Frame, FrameType, Priority};
    use subc_transport::{authenticate_client, connection_file, read_frame, write_frame};

    // Normal scoped opens reuse the unique existing root. Seed the duplicate inventory rows
    // to model two independently stored projects reaching the same inventory.
    let other_root = project_root.with_file_name("another-project");
    fs::create_dir_all(&other_root).unwrap();
    let db = broca_store::SqliteStore::open(live.state_root.join("run-index.db")).unwrap();
    for root in [project_root.to_owned(), other_root] {
        let identity = broca_protocol::BindIdentity::new(root, "broca", AMBIGUOUS);
        db.record_session(&broca_core::session_addr(&identity), &identity)
            .unwrap();
    }
    drop(db);

    // The high-level client decodes route-open errors; use a raw request for the refusal body.
    let (module, nonce) = caller_module_nonce(&views().principal, &live.owner_nonce)
        .unwrap()
        .map(|(module, path)| (module.to_owned(), fs::read_to_string(path).unwrap()))
        .unwrap();
    let mut open = ClientControlRequest::RouteOpen {
        target: subc_protocol::RouteTarget::ManagementSurface {
            module_id: "broca".into(),
        },
        identity: subc_protocol::BindIdentity::new("broca", AMBIGUOUS),
        consumer_identity: Some(ConsumerIdentity {
            module_id: module,
            launch_nonce: nonce.trim().into(),
        }),
        scope: None,
        role_versions: None,
        consumer_capabilities: None,
        admission_facts: None,
        busy_refusals: None,
    };
    let connection = connection_file::read(&live.connection_file).unwrap();
    let endpoint = &connection.endpoints[0];
    let mut socket = tokio::net::TcpStream::connect((endpoint.host.as_str(), endpoint.port))
        .await
        .unwrap();
    authenticate_client(&mut socket, &connection, Duration::from_secs(10))
        .await
        .unwrap();
    let request = Frame::build(
        FrameType::Request,
        Flags::new(false, Priority::Interactive, false),
        0,
        0,
        1,
        serde_json::to_vec(&open).unwrap(),
    )
    .unwrap();
    write_frame(&mut socket, &request).await.unwrap();
    let reply = tokio::time::timeout(
        broca_test_support::EVENT_HANG_GUARD,
        read_frame(&mut socket),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    let error = decode(&reply.body);
    assert_eq!(reply.header.ty, FrameType::Error, "{error}");
    assert_eq!(error["code"], "session_address_ambiguous", "{error}");

    // Do not store the daemon's launch credential, even though the rig is private and temporary.
    let ClientControlRequest::RouteOpen {
        consumer_identity: Some(identity),
        ..
    } = &mut open
    else {
        unreachable!()
    };
    identity.launch_nonce = "<redacted>".into();
    store_pair(
        samples,
        "route.open.ambiguous",
        serde_json::to_vec(&open).unwrap(),
        reply.body,
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn record_quick_session_direct_samples() {
    if std::env::var_os("BROCA_RECORD_QUICK_SESSION_DIRECT").is_none() {
        return;
    }
    for (name, env) in [
        ("ck-subc", "SUBC_CORE_BIN"),
        ("fake-aft-stub", "FAKE_AFT_STUB_BIN"),
    ] {
        let binary = sibling_bin(name, env);
        assert!(
            binary.is_file(),
            "missing sample rig binary: {}",
            binary.display()
        );
    }
    let scratch = broca_test_support::scratch_root()
        .join(format!("quick-session-direct-{}", std::process::id()));
    broca_test_support::remove_rig_dir(&scratch);
    fs::create_dir_all(&scratch).unwrap();
    let mut subject = BrocaSubject::new(&scratch).await;
    subject.test_tool_routes = false;
    subject.quick_session_direct = true;
    for (session, replies) in [
        (
            SESSION,
            &[
                "The sample shelf is ready.",
                "The shelf has one sample detail.",
                "This reply should be cancelled before it appears.",
                "I can see the sample picture.",
            ][..],
        ),
        (DENIED, &["This is the owner's private sample."]),
        (DELETED, &["This sample will be deleted."]),
    ] {
        subject
            .install_script(
                session,
                Script {
                    turns: replies
                        .iter()
                        .map(|&text| ScriptedTurn::new(vec![ScriptedPart::Text(text.into())]))
                        .collect(),
                },
            )
            .await
            .unwrap();
    }
    let live = subject.start(&scratch.join("root")).await.unwrap();
    let owner_route = open_by(&subject, &live, SESSION, owner()).await;
    let sent = request(&owner_route, "session.send", start_params(SESSION)).await;
    wait_for_state(&owner_route, Some(&sent["run_id"]), "completed").await;
    wait_for_state(&owner_route, None, "idle").await;
    assert_eq!(
        subject.bind_identity(SESSION).project_root,
        subject.project_root
    );

    let mut samples = Samples::new();
    let views_route = open_by(&subject, &live, SESSION, views()).await;
    let describe = capture(
        &mut samples,
        &views_route,
        "role.describe",
        "role.describe",
        json!({}),
        None,
    )
    .await;
    cortexkit_role_llm_runner::describe::check_describe(&describe).unwrap();
    let head = capture(
        &mut samples,
        &views_route,
        "session.head",
        "session.head",
        json!({}),
        None,
    )
    .await;
    check_sender(&head);
    let newest = capture(
        &mut samples,
        &views_route,
        "session.read",
        "session.read",
        read_params(),
        None,
    )
    .await;
    let assistant = newest["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["message"]["role"] == "assistant")
        .unwrap();
    assert_eq!(
        assistant["message"]["content"][0]["text"],
        "The sample shelf is ready."
    );
    let history = capture(
        &mut samples,
        &views_route,
        "session.history",
        "session.history",
        json!({"from_mid":assistant["mid"],"limit":1}),
        None,
    )
    .await;
    assert_eq!(history["messages"].as_array().unwrap().len(), 1);
    assert_eq!(history["messages"][0]["mid"], assistant["mid"]);

    capture_turn(&mut samples, &subject, &views_route).await;
    capture_stop(&mut samples, &subject, &owner_route, &views_route).await;
    capture_picture(&mut samples, &views_route).await;
    capture_absence(&mut samples, &subject, &live).await;
    capture_ambiguous(&mut samples, &live, &subject.project_root).await;

    // Validate the entire in-memory capture before replacing any fixture file.
    samples.insert(
        "README.md".into(),
        fs::read(Path::new(SAMPLE_DIR).join("README.md")).unwrap(),
    );
    check_samples(&samples);
    let sums = checksums(&samples);
    for (name, bytes) in samples {
        if name != "README.md" {
            fs::write(Path::new(SAMPLE_DIR).join(name), bytes).unwrap();
        }
    }
    fs::write(Path::new(SAMPLE_DIR).join("SHA256SUMS"), sums).unwrap();
    drop(views_route);
    drop(owner_route);
    drop(live);
    broca_test_support::remove_rig_dir(&scratch);
}

fn frames_json(bytes: &[u8]) -> Vec<Value> {
    std::str::from_utf8(bytes)
        .unwrap()
        .lines()
        .map(|line| decode(line.as_bytes()))
        .collect()
}

fn checksums(samples: &Samples) -> String {
    samples
        .iter()
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
        .collect()
}

fn check_sender(head: &Value) {
    assert_eq!(
        head["sender"],
        json!({"modes":["tool_result","turn_system","steer","idle_start"],"interrupt":true})
    );
}

fn check_samples(samples: &Samples) {
    let request = |label: &str| decode(&samples[&format!("{label}.request.json")]);
    let reply = |label: &str| decode(&samples[&format!("{label}.reply.json")]);
    for (name, bytes) in samples {
        if name.ends_with(".json") {
            assert!(decode(bytes).is_object(), "{name}");
        }
        if name.ends_with(".jsonl") {
            let frames = frames_json(bytes);
            assert!(
                !frames.is_empty() && frames.iter().all(Value::is_object),
                "{name}"
            );
        }
    }
    check_sender(&reply("session.head")["result"]);
    for (label, code) in [
        ("session.send.not-granted", "scope_owner_mismatch"),
        ("session.read.deleted", "unknown_session"),
        ("route.open.ambiguous", "session_address_ambiguous"),
    ] {
        assert_eq!(reply(label)["code"], code, "{label}");
    }
    assert_eq!(
        reply("session.read.never-created")["result"]["messages"],
        json!([])
    );
    for label in ["session.read.never-created", "session.head.never-created"] {
        assert_eq!(
            reply(label)["result"]["incarnation"],
            "unwritten",
            "{label}"
        );
    }

    let upload_id = reply("session.upload_begin")["result"]["upload_id"].clone();
    assert_eq!(
        request("session.send.picture")["params"]["content"][0]["upload_id"],
        upload_id
    );
    let mut uploaded = Vec::new();
    for label in ["session.upload_append.first", "session.upload_append.last"] {
        let append = request(label);
        let params = &append["params"];
        assert_eq!(params["upload_id"], upload_id);
        assert_eq!(params["offset"], uploaded.len());
        uploaded.extend(STANDARD.decode(params["data"].as_str().unwrap()).unwrap());
    }
    let page = reply("session.read.picture");
    let reference = picture_ref(&page["result"]);
    let digest = json!(format!("{:x}", Sha256::digest(&uploaded)));
    assert_eq!(reply("session.upload_commit")["result"]["sha256"], digest);
    assert_eq!(reference["sha256"], digest);
    assert_eq!(reference["byte_size"], uploaded.len());
    let media_request = request("session.media_read");
    assert_eq!(media_request["params"]["sha256"], digest);
    let read = reply("session.media_read");
    assert_eq!(read["result"]["mime"], "image/png");
    assert_eq!(read["result"]["mime"], reference["mime"]);
    assert_eq!(read["result"]["size"], uploaded.len());
    assert_eq!(
        STANDARD
            .decode(read["result"]["data"].as_str().unwrap())
            .unwrap(),
        uploaded
    );
    assert_eq!(uploaded, PNG);
}

#[test]
fn quick_session_direct_samples_decode_and_match_grants_refusals_and_picture() {
    let mut files = fs::read_dir(SAMPLE_DIR)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let name = entry.file_name().into_string().unwrap();
            (name, fs::read(entry.path()).unwrap())
        })
        .collect::<Samples>();
    let sums = files.remove("SHA256SUMS").unwrap();
    assert_eq!(sums, checksums(&files).as_bytes());
    check_samples(&files);
}
