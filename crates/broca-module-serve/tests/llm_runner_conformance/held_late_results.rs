//! Provider-held calls end to end: a real `ck-subc`, a supervised `ck-broca` whose tool routes
//! declare `tool-result/v1` and `held-reply/v1`, and a scripted tool
//! provider answering one call `held` and settling it later through its `late_results` feed.
//!
//! What these cases hold broca to:
//! - the held reply parks the run durably (`ToolCallProviderHeld`, then `RunPaused {tool_held}`)
//!   with nothing sent to the model and the interim text never in any prompt;
//! - the late entry is pulled under broca's own principal, written as the held call's
//!   `ToolResult` in its original batch, synced, acked through the provider's cursor, and the run
//!   continues in the same turn;
//! - the held call is sent to the provider exactly once, whatever is killed when: a kill between
//!   the pause and the pull, or after the result is written and before its ack, neither writes the
//!   result twice nor runs the call again.

use super::*;
use broca_session_store::record::Record;
use cortexkit_role_llm_runner_conformance::{ScriptedToolCall, ScriptedTurn};
use cortexkit_role_tool_provider::late_results::{kinds, LateEntry};

// SUBC only supports in-place daemon upgrade on Linux and macOS.
#[cfg(unix)]
#[path = "held_daemon_upgrade.rs"]
mod daemon_upgrade;
#[cfg(unix)]
pub(super) use daemon_upgrade::DaemonUpgradeRig;

/// The scripted provider's one incarnation: it lives in the test process, so a broca restart
/// does not restart it.
const INCARNATION: &str = "conformance-provider-1";
/// The interim content of every held reply. It must never reach the model.
const INTERIM: &str = "HELD INTERIM: the answer comes later";

struct WaitingYield {
    route: (u16, u32),
    requested: tokio::sync::oneshot::Sender<()>,
    blocked: Option<Arc<HoldGate>>,
}

/// The scripted provider's held calls and its `late_results` feed.
#[derive(Default)]
pub(super) struct FeedState {
    yield_sessions: BTreeSet<String>,
    /// Whether each yieldable call (keyed by its minted arguments) withholds its answer.
    yield_arguments: HashMap<String, bool>,
    yield_routes: BTreeSet<(u16, u32)>,
    release_routes: BTreeSet<(u16, u32)>,
    /// Armed release results by the original tool arguments; consumed at settlement.
    release_arguments: HashMap<String, Value>,
    waiting_yields: HashMap<String, WaitingYield>,
    yield_requests: Vec<Value>,
    /// One observation order for store reads and provider answers, not the store's log order.
    yield_sequence: u64,
    staged_steers: HashMap<(String, String), u64>,
    yield_answers: HashMap<String, u64>,
    /// Withdrawals paired with the session on their actual provider bind.
    withdrawals: Vec<(String, Value)>,
    withdrawal_received: Arc<Notify>,
    withdraw_without_reason_sessions: BTreeSet<String>,
    /// The catalog declares `late_results` and `tool-result/v1`, and calls in `hold` are held.
    enabled: bool,
    /// Arguments (as JSON text) of the calls the provider holds.
    hold: BTreeSet<String>,
    /// Hold the wire reply itself open, so a daemon cut can strand a still-dispatched call.
    cut_replies: BTreeSet<String>,
    /// Sessions whose sends need a plan to record the provider's late-results declarations
    /// in their session manifest.
    sessions: BTreeSet<String>,
    reasons: HashMap<String, String>,
    /// Route channels whose bind declared both `tool-result/v1` and `held-reply/v1`.
    declared_routes: BTreeSet<(u16, u32)>,
    /// The call key each held call carried, by its arguments' JSON text.
    held_keys: HashMap<String, String>,
    /// Every entry published, in order; an entry's position is its index plus one.
    entries: Vec<LateEntry>,
    /// The highest position acked.
    acked: u64,
    /// Every ack's position, in order.
    acks: Vec<u64>,
    /// Every ack that landed, with when it landed, for a failure's account.
    ack_log: Vec<(u64, std::time::Instant)>,
    /// When the provider published its first entry.
    published_at: Option<std::time::Instant>,
    /// How many acks arrived, including those held unanswered.
    ack_attempts: usize,
    /// Leave acks unanswered (and unrecorded), so the rig can kill broca while one is in flight.
    hold_acks: bool,
}

impl FeedState {
    fn publish(&mut self, entry: LateEntry) {
        self.published_at
            .get_or_insert_with(std::time::Instant::now);
        self.entries.push(entry);
    }

    /// Each ack that landed: its position, and how long before (negative) or after the first
    /// publication it landed.
    fn ack_account(&self) -> Vec<String> {
        self.ack_log
            .iter()
            .map(|(seq, at)| match self.published_at {
                Some(published) if *at >= published => {
                    format!(
                        "seq {seq} {} ms after publication",
                        (*at - published).as_millis()
                    )
                }
                Some(published) => {
                    format!(
                        "seq {seq} {} ms before publication",
                        (published - *at).as_millis()
                    )
                }
                None => format!("seq {seq} with nothing published"),
            })
            .collect()
    }
}

/// Only held-fixture sessions negotiate typed results. Other fixtures return legacy replies,
/// even while this provider's feed remains available for an earlier held session.
pub(super) fn declare_in_catalog(shared: &Shared, session: &str, answer: &mut Value) {
    if !shared.held_feed.lock().unwrap().sessions.contains(session) {
        return;
    }
    answer["capabilities"] = json!({"late_results": true});
    if let Some(tools) = answer["tools"].as_array_mut() {
        for tool in tools {
            tool["result_format"] = json!("tool-result/v1");
            if yields_session(shared, session) {
                tool["capabilities"] = json!(["call.yield/v1"]);
            }
        }
    }
}

/// The preset a session's plan names this provider with. Broca keeps each provider's transport
/// declarations for a minute by provider and preset, as a real provider declares the same to
/// every session. This one declares held results and yields only to the sessions that use them,
/// so those sessions name presets of their own, and never read another session's declarations.
pub(super) fn preset(shared: &Shared, session: &str) -> &'static str {
    if yields_session(shared, session) {
        "conformance-yield"
    } else if shared.held_feed.lock().unwrap().sessions.contains(session) {
        "conformance-held"
    } else {
        "conformance"
    }
}

pub(super) fn yields_session(shared: &Shared, session: &str) -> bool {
    shared
        .held_feed
        .lock()
        .unwrap()
        .yield_sessions
        .contains(session)
}

/// Remember whether a route's bind declared both held-reply capabilities: the provider holds a
/// call only on such a route (contract §4.1).
pub(super) fn note_bind(shared: &Shared, route: (u16, u32), capabilities: Option<&[String]>) {
    let mut feed = shared.held_feed.lock().unwrap();
    feed.release_routes.remove(&route);
    if cortexkit_role_tool_provider::consumer_reads_held_release_v1(capabilities) {
        feed.release_routes.insert(route);
    }
    if capabilities.is_some_and(|caps| caps.iter().any(|cap| cap == "call-yield/v1")) {
        feed.yield_routes.insert(route);
    }
    let declared = capabilities.is_some_and(|capabilities| {
        cortexkit_role_tool_provider::consumer_reads_held_reply_v1(Some(capabilities))
    });
    if declared {
        feed.declared_routes.insert(route);
    }
}

pub(super) async fn answer_yield(
    shared: &Shared,
    route: (u16, u32),
    request: &Value,
) -> Option<subc_client_rs::HandlerOutcome> {
    if request["name"] != "tool.yield" {
        return None;
    }
    // Broca asks a call to hand back on restart or when an admitted steer requests it.
    assert!(
        matches!(
            request["arguments"]["reason"].as_str(),
            Some("runner_restart" | "person_message" | "urgent_notice")
        ),
        "{request}"
    );
    assert!(request.get("call_key").is_none());
    let key = request["arguments"]["call_key"].as_str().unwrap();
    let accepted = {
        let mut feed = shared.held_feed.lock().unwrap();
        feed.yield_requests.push(request.clone());
        if feed.try_release(route, key, request["arguments"]["reason"].as_str().unwrap()) {
            return Some(subc_client_rs::HandlerOutcome::Response(
                br#"{"answer":"accepted"}"#.to_vec(),
            ));
        }
        if feed
            .waiting_yields
            .get(key)
            .is_some_and(|call| call.route == route)
        {
            let call = feed.waiting_yields.remove(key).unwrap();
            // Signal receipt before observers can see the request and release the call.
            call.requested.send(()).unwrap();
            Some(call.blocked)
        } else {
            None
        }
    };
    let answer = if let Some(blocked) = accepted {
        if let Some(gate) = blocked {
            HoldGate::wait(&gate.released, &gate.released_wake).await;
        }
        let mut feed = shared.held_feed.lock().unwrap();
        feed.yield_sequence += 1;
        let sequence = feed.yield_sequence;
        feed.yield_answers.entry(key.to_owned()).or_insert(sequence);
        "accepted"
    } else {
        "unknown_call"
    };
    Some(subc_client_rs::HandlerOutcome::Response(
        serde_json::to_vec(&json!({"answer":answer})).unwrap(),
    ))
}

/// The original request stays open until the runner that dispatched it asks it to yield. Only that final
/// held frame hands custody to the late-results feed; the yield acknowledgement is not a result.
pub(super) async fn answer_waiting_yield(
    shared: &Shared,
    route: (u16, u32),
    arguments: &str,
    request: &Value,
) -> Option<subc_client_rs::HandlerOutcome> {
    let gate = shared.holds.lock().unwrap().get(arguments).cloned();
    let (mut requested, key, blocked) = {
        let mut feed = shared.held_feed.lock().unwrap();
        if !feed.yield_routes.contains(&route) {
            return None;
        }
        let block_answer = *feed.yield_arguments.get(arguments)?;
        let blocked = block_answer.then(|| gate.clone().expect("blocked yield has a release gate"));
        let Some(key) = request["call_key"].as_str().map(str::to_owned) else {
            return Some(subc_client_rs::HandlerOutcome::Error {
                code: "fixture_call_key_missing".into(),
                message: "the scripted yield fixture received an unkeyed call".into(),
            });
        };
        feed.held_keys.insert(arguments.to_owned(), key.clone());
        let (sender, requested) = tokio::sync::oneshot::channel();
        assert!(feed
            .waiting_yields
            .insert(
                key.clone(),
                WaitingYield {
                    route,
                    requested: sender,
                    blocked: blocked.clone(),
                },
            )
            .is_none());
        (requested, key, blocked)
    };
    *shared
        .invocations
        .lock()
        .unwrap()
        .entry(arguments.to_owned())
        .or_default() += 1;
    // If released without a yield request, finish as an ordinary call. Once a yield was
    // accepted, release must allow the held final frame instead.
    match gate {
        Some(gate) => {
            HoldGate::set(&gate.arrived, &gate.arrived_wake);
            tokio::select! {
                yielded = &mut requested => yielded.expect("runner asked the live call to yield"),
                () = HoldGate::wait(&gate.released, &gate.released_wake) => {
                    if shared.held_feed.lock().unwrap().waiting_yields.remove(&key).is_some() {
                        return None;
                    }
                    requested.await.expect("accepted yield was signalled");
                }
            }
        }
        None => requested
            .await
            .expect("runner asked the live call to yield"),
    }
    if let Some(gate) = blocked {
        HoldGate::wait(&gate.released, &gate.released_wake).await;
    }
    Some(subc_client_rs::HandlerOutcome::Response(
        serde_json::to_vec(&json!({
            "content":[{"type":"text","text":INTERIM}],"held":{"reason":"running","yielded":true}
        }))
        .unwrap(),
    ))
}

pub(super) fn install_held_reply(shared: &Shared, session: &str, arguments: &Value, reason: &str) {
    let mut feed = shared.held_feed.lock().unwrap();
    feed.enabled = true;
    feed.sessions.insert(session.into());
    feed.hold.insert(arguments.to_string());
    feed.reasons.insert(arguments.to_string(), reason.into());
}

pub(super) fn install_held_release(
    shared: &Shared,
    session: &str,
    arguments: &Value,
    result: Value,
) {
    install_held_reply(shared, session, arguments, "running");
    mark_call_yield_session(shared, session);
    shared
        .held_feed
        .lock()
        .unwrap()
        .release_arguments
        .insert(arguments.to_string(), result);
}

impl FeedState {
    fn try_release(&mut self, route: (u16, u32), key: &str, reason: &str) -> bool {
        if !matches!(reason, "person_message" | "urgent_notice")
            || !self.release_routes.contains(&route)
            || self.entries.iter().any(|entry| entry.call_key == key)
        {
            return false;
        }
        let Some(arguments) = self
            .held_keys
            .iter()
            .find_map(|(arguments, held)| (held == key).then_some(arguments))
        else {
            return false;
        };
        let Some(result) = self.release_arguments.remove(arguments) else {
            return false;
        };
        let text = result
            .as_str()
            .map_or_else(|| result.to_string(), str::to_owned);
        let number = self.entries.len() + 1;
        self.publish(
            LateEntry::new(
                kinds::RESULT,
                "reserved:broca",
                "none",
                0,
                "reserved:broca",
                key,
                format!("event-{number}"),
                1_761_220_000_000,
            )
            .with_result(json!({"content":[{"type":"text","text":text}]})),
        );
        true
    }
}

pub(super) fn needs_plan(shared: &Shared, session: &str) -> bool {
    shared.held_feed.lock().unwrap().sessions.contains(session)
}

pub(super) async fn await_held_reply(
    shared: &Shared,
    arguments: &Value,
) -> Result<String, HarnessError> {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(key) = shared
            .held_feed
            .lock()
            .unwrap()
            .held_keys
            .get(&arguments.to_string())
            .cloned()
        {
            return Ok(key);
        }
        if Instant::now() >= deadline {
            return Err(HarnessError::new(
                "the provider never received the keyed held call",
            ));
        }
        sleep(Duration::from_millis(20)).await;
    }
}

pub(super) fn publish_late_entry(
    shared: &Shared,
    arguments: &Value,
    scripted: ScriptedLateEntry,
) -> Result<(), HarnessError> {
    let mut feed = shared.held_feed.lock().unwrap();
    let key = feed
        .held_keys
        .get(&arguments.to_string())
        .cloned()
        .ok_or_else(|| HarnessError::new("the provider has not held these arguments"))?;
    let number = feed.entries.len() + 1;
    let mut entry = LateEntry::new(
        scripted.kind(),
        "reserved:broca",
        "none",
        0,
        "reserved:broca",
        key,
        format!("event-{number}"),
        1_761_220_000_000,
    );
    if let Some(result) = scripted.result_body() {
        let text = match result {
            Value::String(text) => text.clone(),
            value => value.to_string(),
        };
        entry = entry.with_result(json!({"content":[{"type":"text","text":text}]}));
    }
    if let Some(reason) = scripted.reason() {
        entry = entry.with_reason(reason);
    }
    feed.publish(entry);
    Ok(())
}

/// Answer a call the provider holds with a held reply, counting it as an invocation. `None`
/// for every other call, which the scripted provider answers as usual.
pub(super) fn answer_held(
    shared: &Shared,
    route: (u16, u32),
    arguments: &str,
    request: &Value,
) -> Option<subc_client_rs::HandlerOutcome> {
    let mut feed = shared.held_feed.lock().unwrap();
    if !feed.enabled || !feed.hold.contains(arguments) || !feed.declared_routes.contains(&route) {
        return None;
    }
    // A provider may hold only a call that carried a key (contract §4.1).
    let key = request["call_key"].as_str()?.to_owned();
    feed.held_keys.insert(arguments.to_owned(), key);
    let reason = feed
        .reasons
        .get(arguments)
        .cloned()
        .unwrap_or_else(|| "running".into());
    drop(feed);
    *shared
        .invocations
        .lock()
        .unwrap()
        .entry(arguments.to_owned())
        .or_default() += 1;
    Some(subc_client_rs::HandlerOutcome::Response(
        serde_json::to_vec(&json!({
            "content": [{"type": "text", "text": INTERIM}],
            "held": {"reason": reason, "detail": {"ticket": "t-1"}}
        }))
        .unwrap(),
    ))
}

pub(super) fn cut_wire_reply(shared: &Shared, arguments: &str) -> bool {
    shared
        .held_feed
        .lock()
        .unwrap()
        .cut_replies
        .contains(arguments)
}

pub(super) fn reject_withdraw_reason(shared: &Shared, session: &str) {
    shared
        .held_feed
        .lock()
        .unwrap()
        .withdraw_without_reason_sessions
        .insert(session.into());
}

/// Stop seals the run without waiting for the provider. For a cancelled held fixture, wait
/// for a request on the bound session before reading the evidence. The conformance test still
/// checks the withdrawal's key, reason and count.
pub(super) async fn await_cancelled_hold_withdrawal(
    shared: &Shared,
    session: &str,
    arguments: &Value,
) -> Result<(), HarnessError> {
    let received = {
        let feed = shared.held_feed.lock().unwrap();
        if !feed.hold.contains(&arguments.to_string()) {
            return Ok(());
        }
        feed.withdrawal_received.clone()
    };
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        loop {
            let arrival = received.notified();
            if shared
                .held_feed
                .lock()
                .unwrap()
                .withdrawals
                .iter()
                .any(|(bound_session, _)| bound_session == session)
            {
                break;
            }
            arrival.await;
        }
    })
    .await
    .map_err(|_| {
        HarnessError::new(format!(
            "no tool.withdraw reached the provider for {session}"
        ))
    })
}

/// Serve the late-results feed and withdrawal operations; `None` for other requests.
pub(super) async fn serve_feed(
    shared: &Shared,
    session: &str,
    request: &Value,
) -> Option<subc_client_rs::HandlerOutcome> {
    match request["name"].as_str()? {
        "tool.withdraw" => {
            assert!(
                request.get("call_key").is_none(),
                "withdraw has no key of its own"
            );
            let mut feed = shared.held_feed.lock().unwrap();
            feed.withdrawals.push((session.to_owned(), request.clone()));
            feed.withdrawal_received.notify_waiters();
            if feed.withdraw_without_reason_sessions.contains(session)
                && request["arguments"].get("reason").is_some()
            {
                let refusal = cortexkit_role_tool_provider::errors::invalid_request(
                    "arguments.reason",
                    "this provider does not accept a withdrawal reason",
                );
                return Some(subc_client_rs::HandlerOutcome::ErrorWithDetail {
                    code: refusal.code,
                    message: refusal.message,
                    detail: refusal
                        .detail
                        .expect("invalid_request names the refused field"),
                });
            }
            Some(subc_client_rs::HandlerOutcome::Response(
                br#"{"answer":"withdrawn"}"#.to_vec(),
            ))
        }
        "late_results" => {
            let feed = shared.held_feed.lock().unwrap();
            let since = &request["arguments"]["since"];
            let from = if since.is_null() {
                0
            } else {
                let seq = since["seq"].as_u64().unwrap_or(u64::MAX);
                if since["provider_incarnation"] != INCARNATION || seq > feed.entries.len() as u64 {
                    return Some(subc_client_rs::HandlerOutcome::Error {
                        code:
                            cortexkit_role_tool_provider::late_results::CURSOR_INCARNATION_CHANGED
                                .into(),
                        message: "that cursor is not from this provider incarnation".into(),
                    });
                }
                seq
            };
            let start = from.max(feed.acked) as usize;
            let entries: Vec<&LateEntry> = feed.entries.iter().skip(start).collect();
            let reply = json!({
                "entries": entries,
                "cursor": {"provider_incarnation": INCARNATION, "seq": feed.entries.len() as u64},
                "more": false,
            });
            Some(subc_client_rs::HandlerOutcome::Response(
                serde_json::to_vec(&reply).unwrap(),
            ))
        }
        "late_results.ack" => {
            let seq = request["arguments"]["through"]["seq"].as_u64().unwrap_or(0);
            let held = {
                let mut feed = shared.held_feed.lock().unwrap();
                feed.ack_attempts += 1;
                feed.hold_acks
            };
            if held {
                shared.released.notified().await;
                return Some(subc_client_rs::HandlerOutcome::Error {
                    code: "conformance_killed".into(),
                    message: "the runner was killed while this ack was held".into(),
                });
            }
            let mut feed = shared.held_feed.lock().unwrap();
            feed.acked = feed.acked.max(seq);
            feed.acks.push(seq);
            feed.ack_log.push((seq, std::time::Instant::now()));
            Some(subc_client_rs::HandlerOutcome::Response(b"{}".to_vec()))
        }
        _ => None,
    }
}

#[tokio::test]
async fn withdraw_observer_keeps_every_request_on_the_bound_session() {
    use subc_client_rs::HandlerOutcome::{ErrorWithDetail, Response};

    let shared = Shared::default();
    let arguments = json!({"nonce":"call"});
    let reasoned = json!({"name":"tool.withdraw", "arguments": {
        "call_key":"lineage:6", "reason":"person_stopped"
    }});
    let retry = json!({"name":"tool.withdraw", "arguments":{"call_key":"lineage:6"}});
    let other_key = json!({"name":"tool.withdraw", "arguments":{"call_key":"lineage:7"}});
    install_held_reply(&shared, "old-provider", &arguments, "running");
    reject_withdraw_reason(&shared, "old-provider");
    let receipt = await_cancelled_hold_withdrawal(&shared, "old-provider", &arguments);
    tokio::pin!(receipt);
    assert!(futures::poll!(receipt.as_mut()).is_pending());
    assert!(matches!(
        serve_feed(&shared, "old-provider", &reasoned).await,
        Some(ErrorWithDetail { code, detail, .. })
            if code == "invalid_request" && detail["field"] == "arguments.reason"
    ));
    for (session, request) in [
        ("old-provider", &retry),
        ("old-provider", &other_key),
        ("new-provider", &reasoned),
    ] {
        assert!(matches!(
            serve_feed(&shared, session, request).await,
            Some(Response(body)) if body == br#"{"answer":"withdrawn"}"#
        ));
    }
    receipt.await.unwrap();
    let observed = yields_seen(&shared, "old-provider", &arguments, "send");
    assert_eq!(observed.withdraw_requests, [reasoned, retry, other_key]);
}

/// Whether the real-daemon prerequisites are here; a missing one fails under
/// `BROCA_REQUIRE_SUBC` and is a printed skip otherwise.
fn rig_ready() -> bool {
    if !sibling_bin("ck-subc", "SUBC_CORE_BIN").exists()
        || !sibling_bin("fake-aft-stub", "FAKE_AFT_STUB_BIN").exists()
    {
        assert!(!require_subc(), "the subc rig binaries are missing");
        println!("SKIP: the subc rig binaries are missing");
        return false;
    }
    std::env::remove_var("SUBC_MODULE_ID");
    std::env::remove_var("SUBC_LAUNCH_NONCE");
    true
}

/// One case's rig: a subject whose broca declares the held-reply capabilities and whose provider
/// holds `call`, and the session's script (one held call, then a closing text turn).
struct HeldCase {
    scratch: PathBuf,
    root: PathBuf,
    subject: BrocaSubject,
    session: &'static str,
    call: ScriptedToolCall,
}

impl HeldCase {
    async fn new(session: &'static str) -> Self {
        let scratch = broca_test_support::scratch_root()
            .join(format!("broca-held-{session}-{}", std::process::id()));
        broca_test_support::remove_rig_dir(&scratch);
        std::fs::create_dir_all(&scratch).unwrap();
        let held_subject = BrocaSubject::new(&scratch).await;
        let root = scratch.join("root");
        std::fs::create_dir_all(&root).unwrap();
        let call = ScriptedToolCall {
            tool_call_id: "held_call".into(),
            tool: SCRIPTED_TOOL.into(),
            arguments: json!({"marker": format!("held-{session}")}),
            result: json!({"marker": "never answered synchronously"}),
            hold: false,
        };
        install_held_reply(&held_subject.shared, session, &call.arguments, "running");
        let turn = |parts| {
            ScriptedTurn::new(parts).with_usage(
                cortexkit_role_llm_runner_conformance::ScriptedUsage::new(1, 0, 0, 1),
            )
        };
        held_subject
            .install_script(
                session,
                Script {
                    turns: vec![
                        turn(vec![ScriptedPart::ToolCall(call.clone())]),
                        turn(vec![ScriptedPart::Text(
                            "done after the late result".into(),
                        )]),
                    ],
                },
            )
            .await
            .unwrap();
        Self {
            scratch,
            root,
            subject: held_subject,
            session,
            call,
        }
    }

    /// Admit the session under a plan, so the provider's declarations freeze into its manifest,
    /// and send the turn whose one call the provider holds.
    async fn send(&self, live: &Live) -> BrocaRoute {
        let route = self
            .subject
            .session_route(live, self.session, &self.subject.owner_stamp())
            .await
            .unwrap();
        self.send_on(&route).await;
        route
    }

    async fn send_on(&self, route: &BrocaRoute) {
        let mut fields = self
            .subject
            .send_fields_with_plan(self.session, true, &Map::new())
            .expect("a plan send");
        fields.insert("prompt".into(), json!("ask and wait"));
        fields.insert("send_id".into(), json!("held-send"));
        match route
            .request("session.send", Value::Object(fields))
            .await
            .unwrap()
        {
            Reply::Response(_) => {}
            Reply::Error(error) => panic!("send refused: {} {}", error.code, error.message),
        }
    }

    /// Wait until the session's log satisfies `ready`, failing after a minute with `what`.
    async fn wait_for(
        &self,
        live: &Live,
        what: &str,
        ready: impl Fn(&[Record]) -> bool,
    ) -> Vec<Record> {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let records = self.subject.records(live, self.session).await;
            if ready(&records) {
                return records;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {what}; the log holds {records:#?}"
            );
            sleep(Duration::from_millis(50)).await;
        }
    }

    /// Wait for the held reply's durable pause and return the key the held call carried.
    async fn await_pause(&self, live: &Live) -> String {
        let records = self
            .wait_for(live, "the held pause", |records| {
                records.iter().any(|record| {
                    matches!(
                        record,
                        Record::Pause(pause) if pause.reason == broca_protocol::PauseReason::ToolHeld
                    )
                })
            })
            .await;
        let held_at = records
            .iter()
            .position(|record| matches!(record, Record::ToolHeld(_)))
            .expect("the held record precedes the pause");
        let paused_at = records
            .iter()
            .position(|record| matches!(record, Record::Pause(_)))
            .unwrap();
        assert!(
            held_at < paused_at,
            "the held record is durable before the pause"
        );
        assert_eq!(
            self.model_requests(),
            1,
            "nothing goes to the model while the call is held"
        );
        self.subject
            .shared
            .held_feed
            .lock()
            .unwrap()
            .held_keys
            .get(&self.call.arguments.to_string())
            .cloned()
            .expect("the held call carried its key")
    }

    /// Publish the held call's answer on the provider's feed.
    fn publish(&self, call_key: &str) {
        let entry = LateEntry::new(
            kinds::RESULT,
            "reserved:broca",
            "none",
            0,
            "reserved:broca",
            call_key,
            "event-1",
            1_761_220_000_000,
        )
        .with_result(json!({"content": [{"type": "text", "text": self.late_text()}]}));
        self.subject.shared.held_feed.lock().unwrap().publish(entry);
    }

    fn late_text(&self) -> String {
        format!("LATE ANSWER for {}", self.session)
    }

    fn model_requests(&self) -> usize {
        self.subject
            .shared
            .requests
            .lock()
            .unwrap()
            .get(self.session)
            .map_or(0, Vec::len)
    }

    /// Check the one outcome every case shares: the entry was acked through the provider's
    /// cursor; the held call has exactly one terminal, the late result, written in its original
    /// batch; the provider ran the call once; and no model request ever held the interim
    /// content. With `completes`, the run also finished the turn: the result precedes its batch's
    /// commit and the model's next request carries it.
    async fn assert_delivered_once(&self, live: &Live, completes: bool) {
        self.assert_terminal_once(live, completes, true).await;
    }

    async fn assert_terminal_once(&self, live: &Live, completes: bool, accepted: bool) {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let acks = self.subject.shared.held_feed.lock().unwrap().acks.clone();
            if acks.contains(&1) {
                // The feed's whole ack history, for the run's log.
                eprintln!(
                    "{} acks: {:?}",
                    self.session,
                    self.subject.shared.held_feed.lock().unwrap().ack_account()
                );
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the entry was never acked: {acks:?}"
            );
            sleep(Duration::from_millis(50)).await;
        }
        let records = if completes {
            self.wait_for(live, "the resumed run to finish", |records| {
                records
                    .iter()
                    .any(|record| matches!(record, Record::RunEnd(_)))
            })
            .await
        } else {
            self.subject.records(live, self.session).await
        };
        let held_batch = records
            .iter()
            .find_map(|record| match record {
                Record::ToolHeld(held) => Some(held.batch_id.clone()),
                _ => None,
            })
            .expect("a held record");
        let terminals: Vec<(usize, &Record)> = records
            .iter()
            .enumerate()
            .filter(|(_, record)| {
                matches!(record, Record::ToolOutcome(outcome) if outcome.tool_call_id.0 == self.call.tool_call_id)
            })
            .collect();
        assert_eq!(
            terminals.len(),
            1,
            "the held call has exactly one terminal: {records:#?}"
        );
        let (at, terminal) = terminals[0];
        let Record::ToolOutcome(outcome) = terminal else {
            unreachable!()
        };
        assert_eq!(
            outcome.batch_id, held_batch,
            "written under the original batch"
        );
        let result = records
            .iter()
            .find_map(|record| match record {
                Record::ToolReply(reply)
                    if reply.result.tool_call_id.0 == self.call.tool_call_id =>
                {
                    Some(&reply.result)
                }
                _ => None,
            })
            .expect("the late result is stored");
        let terminal = serde_json::to_value(result).unwrap();
        assert_eq!(terminal.to_string().contains(&self.late_text()), accepted);
        if !accepted {
            assert_eq!(
                outcome.outcome,
                broca_session_store::record::CallOutcome::Unknown
            );
            assert_eq!(outcome.reason.as_deref(), Some("outcome_unknown"));
            assert_eq!(terminal["output"]["code"], "outcome_unknown", "{terminal}");
            assert!(terminal.to_string().contains("may have run"));
        }
        assert_eq!(
            self.subject.tool_invocations(&self.call.arguments).await,
            1,
            "the held call is sent to its provider once and never again"
        );
        let requests = self
            .subject
            .shared
            .requests
            .lock()
            .unwrap()
            .get(self.session)
            .cloned()
            .unwrap_or_default();
        let text = Value::Array(requests.iter().flatten().cloned().collect()).to_string();
        assert!(
            !text.contains(INTERIM),
            "interim content reached the model: {text}"
        );
        if completes {
            let committed_at = records
                .iter()
                .position(
                    |record| matches!(record, Record::BatchEnd(end) if end.batch_id == held_batch),
                )
                .expect("the held batch commits");
            assert!(at < committed_at, "the result precedes its batch's commit");
            assert_eq!(requests.len(), 2, "one request before the hold, one after");
            assert_eq!(text.contains(&self.late_text()), accepted, "{text}");
            if !accepted {
                assert!(text.contains("may have run"), "{text}");
            }
        }
    }

    fn finish(self) {
        broca_test_support::remove_rig_dir(&self.scratch);
    }
}

/// The flagship: a held reply parks the run with nothing sent to the model; the provider then
/// publishes the answer, broca pulls it, writes it as the call's result at the call's position,
/// acks it, and the run completes in the same turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_call_pauses_then_its_late_result_completes_the_turn() {
    if !rig_ready() {
        return;
    }
    let case = HeldCase::new("held-flagship").await;
    let live = case.subject.spawn(&case.root).await.unwrap();
    let route = case.send(&live).await;
    let call_key = case.await_pause(&live).await;
    case.publish(&call_key);
    case.assert_delivered_once(&live, true).await;
    drop(route);
    drop(live);
    case.finish();
}

/// Preserve StreamData bodies exactly as served; decoding is only for finding the cut.
async fn capture_through(
    stream: &mut broca_subc::SubscribeStream,
    frames: &mut Vec<Vec<u8>>,
    ready: impl Fn(&Value) -> bool,
) {
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let body = stream
                .next()
                .await
                .unwrap()
                .expect("subscription stays open");
            let decoded: Value = serde_json::from_slice(&body).unwrap();
            frames.push(body);
            if ready(&decoded) {
                break;
            }
        }
    })
    .await
    .expect("the subscription reached the requested durable boundary");
}

fn save_status_sample(name: &str, frames: &[Vec<u8>]) {
    if let Some(directory) = std::env::var_os("BROCA_HELD_STATUS_SAMPLES") {
        let directory = PathBuf::from(directory);
        std::fs::create_dir_all(&directory).unwrap();
        let mut bytes = Vec::new();
        for frame in frames {
            bytes.extend(frame);
            bytes.push(b'\n');
        }
        std::fs::write(directory.join(format!("{name}.jsonl")), bytes).unwrap();
    }
}

fn durable_frames(frames: &[Vec<u8>]) -> Vec<Value> {
    frames
        .iter()
        .map(|body| serde_json::from_slice::<Value>(body).unwrap())
        .filter(|frame| frame["kind"] == "control")
        .map(|mut frame| {
            // Display deltas consume stream sequence numbers but are not replayed.
            frame.as_object_mut().unwrap().remove("seq");
            frame
        })
        .collect()
}

fn check_status_stream(frames: &[Vec<u8>]) {
    for (index, body) in frames.iter().enumerate() {
        let frame: cortexkit_role_llm_runner::subscribe::SubscribeEvent =
            serde_json::from_slice(body).unwrap();
        assert_eq!(frame.seq(), Some(index as u64 + 1));
        assert!(!matches!(
            frame.live_event(),
            Some(cortexkit_role_llm_runner::live::LiveEvent::RunPaused(_))
        ));
        if frame
            .body
            .get("unit")
            .is_some_and(|unit| unit["type"] == "status")
        {
            assert_eq!(frame.live_event(), None);
            assert!(!frame.body.contains_key("event"));
            assert_eq!(frame.body["state"], "active");
            assert_eq!(
                frame.body.contains_key("held_calls"),
                !frame.held_calls().unwrap().is_empty()
            );
        }
    }
}

/// The same real serve path supplies both the live reader and reconnecting readers.
/// Set BROCA_HELD_STATUS_SAMPLES to retain the untouched bodies as JSONL reader fixtures.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn held_status_live_and_replay_samples() {
    if !rig_ready() {
        return;
    }
    for (session, kind) in [
        ("status-late", Some(kinds::RESULT)),
        ("status-expired", Some(kinds::EXPIRED)),
        ("status-ordinary", None),
    ] {
        let case = HeldCase::new(session).await;
        if kind.is_none() {
            case.subject.shared.held_feed.lock().unwrap().hold.clear();
        }
        let live = case.subject.spawn(&case.root).await.unwrap();
        let route = case
            .subject
            .session_route(&live, session, &case.subject.owner_stamp())
            .await
            .unwrap();
        let subscription = route
            .connection
            .route_open_management("broca", &route.session)
            .await
            .unwrap();
        let mut stream = route
            .connection
            .subscribe(
                &subscription,
                br#"{"method":"session.subscribe","params":{"from":"live"}}"#.to_vec(),
            )
            .await
            .unwrap();
        let mut frames = Vec::new();
        capture_through(&mut stream, &mut frames, |frame| frame["kind"] == "display").await;
        case.send_on(&route).await;
        if let Some(kind) = kind {
            let call_key = case.await_pause(&live).await;
            capture_through(&mut stream, &mut frames, |frame| {
                frame["unit"]["type"] == "status"
            })
            .await;
            let frame: cortexkit_role_llm_runner::subscribe::SubscribeEvent =
                serde_json::from_slice(frames.last().unwrap()).unwrap();
            let Reply::Response(status) = route
                .request(
                    "run.status",
                    json!({"run_id": frame.body["unit"]["run_id"]}),
                )
                .await
                .unwrap()
            else {
                panic!("run.status refused");
            };
            let status: cortexkit_role_llm_runner::run::RunStatus =
                serde_json::from_value(status).unwrap();
            assert_eq!(status.state, "active");
            assert_eq!(frame.held_calls().unwrap(), status.held_calls());
            assert_eq!(status.held_calls().len(), 1);
            assert_eq!(status.held_calls()[0].call_key(), call_key);
            save_status_sample(&format!("{session}-listed-live"), &frames);
            let replay_route = route
                .connection
                .route_open_management("broca", &route.session)
                .await
                .unwrap();
            let mut replay = route
                .connection
                .subscribe(
                    &replay_route,
                    br#"{"method":"session.subscribe","params":{"from":"start"}}"#.to_vec(),
                )
                .await
                .unwrap();
            let mut replay_frames = Vec::new();
            capture_through(&mut replay, &mut replay_frames, |frame| {
                frame["unit"]["type"] == "status"
            })
            .await;
            save_status_sample(&format!("{session}-listed-replay"), &replay_frames);
            assert_eq!(durable_frames(&frames), durable_frames(&replay_frames));
            drop(replay);
            let _ = route.connection.route_close(&replay_route).await;
            let entry = LateEntry::new(
                kind,
                "reserved:broca",
                "none",
                0,
                "reserved:broca",
                call_key,
                "event-1",
                1_761_220_000_000,
            );
            let entry = if kind == kinds::RESULT {
                entry.with_result(json!({"content":[{"type":"text","text":case.late_text()}]}))
            } else {
                entry
            };
            case.subject.shared.held_feed.lock().unwrap().publish(entry);
        }
        capture_through(&mut stream, &mut frames, |frame| {
            frame["unit"]["type"] == "run_finished"
        })
        .await;
        save_status_sample(&format!("{session}-settled-live"), &frames);
        let replay_route = route
            .connection
            .route_open_management("broca", &route.session)
            .await
            .unwrap();
        let mut replay = route
            .connection
            .subscribe(
                &replay_route,
                br#"{"method":"session.subscribe","params":{"from":"start"}}"#.to_vec(),
            )
            .await
            .unwrap();
        let mut replay_frames = Vec::new();
        capture_through(&mut replay, &mut replay_frames, |frame| {
            frame["unit"]["type"] == "run_finished"
        })
        .await;
        save_status_sample(&format!("{session}-settled-replay"), &replay_frames);
        check_status_stream(&frames);
        check_status_stream(&replay_frames);
        let changes: Vec<cortexkit_role_llm_runner::subscribe::SubscribeEvent> = frames
            .iter()
            .map(|body| serde_json::from_slice(body).unwrap())
            .filter(
                |frame: &cortexkit_role_llm_runner::subscribe::SubscribeEvent| {
                    frame
                        .body
                        .get("unit")
                        .is_some_and(|unit| unit["type"] == "status")
                },
            )
            .collect();
        if kind.is_some() {
            assert_eq!(changes.len(), 2, "listed then cleared, once each");
            assert!(changes[1].held_calls().unwrap().is_empty());
            let Reply::Response(status) = route
                .request(
                    "run.status",
                    json!({"run_id": changes[1].body["unit"]["run_id"]}),
                )
                .await
                .unwrap()
            else {
                panic!("run.status refused");
            };
            let status: cortexkit_role_llm_runner::run::RunStatus =
                serde_json::from_value(status).unwrap();
            assert_eq!(changes[1].held_calls().unwrap(), status.held_calls());
        } else {
            assert!(
                changes.is_empty(),
                "ordinary sessions gain no status frames"
            );
            assert!(frames
                .iter()
                .all(|body| !String::from_utf8_lossy(body).contains("held_calls")));
        }
        assert_eq!(durable_frames(&frames), durable_frames(&replay_frames));
        assert_eq!(case.subject.tool_invocations(&case.call.arguments).await, 1);
        drop(replay);
        drop(stream);
        drop(route);
        drop(live);
        case.finish();
    }
}

/// Killed after the run paused and before the late result was pulled: the restarted daemon
/// keeps the run paused, pulls the entry, and delivers it once without re-sending the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kill_between_the_pause_and_the_pull_still_delivers_once() {
    if !rig_ready() {
        return;
    }
    let case = HeldCase::new("held-kill-paused").await;
    let mut live = case.subject.spawn(&case.root).await.unwrap();
    let route = case.send(&live).await;
    let call_key = case.await_pause(&live).await;
    drop(route);
    assert!(live.kill_all(), "ck-broca was killed");
    drop(live);

    let live = case.subject.restart(&case.root).await.unwrap();
    // The answer arrives only after the restart.
    case.publish(&call_key);
    case.assert_delivered_once(&live, true).await;
    drop(live);
    case.finish();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_command_sent_under_a_newer_scope_takes_its_own_reply_after_a_restart() {
    restored_reply("held-newer", false, 3, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restored_reply_rebuilt_from_the_run_accepts_the_intermediate_epoch() {
    restored_reply("held-rebuild", true, 3, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restored_reply_wrong_epoch_finishes_unknown_without_the_payload() {
    restored_reply("held-mismatch", false, 5, false).await;
}

async fn restored_reply(name: &'static str, rebuild: bool, reply_epoch: u64, accepted: bool) {
    if !rig_ready() {
        return;
    }
    let case = HeldCase::new(name).await;
    let subject = &case.subject;
    let mut live = subject.spawn(&case.root).await.unwrap();
    let (_, owner) = scope_fixture_stamps(PLAIN_SCOPE_REF);
    let route = subject
        .session_route(&live, case.session, &owner)
        .await
        .unwrap();
    subject.hold_next_model_step(case.session).await.unwrap();
    case.send_on(&route).await;
    subject.await_model_step(case.session).await.unwrap();
    let records = subject.records(&live, case.session).await;
    let start = records
        .iter()
        .find_map(|r| match r {
            Record::RunStart(s) => s.scope.as_ref(),
            _ => None,
        })
        .unwrap();
    assert_eq!(start["scope_epoch"], 1);
    let mut scopes = scope_fixture_records_in(&subject.project_root);
    scopes[0]["scope_epoch"] = json!(3);
    publish_scope_round(
        &case.root.join("owner-scopes.json"),
        &case.root.join("owner-scope-events.jsonl"),
        &scopes,
        2,
    )
    .await
    .unwrap();
    subject.release_model_step(case.session).await.unwrap();
    let key = case.await_pause(&live).await;
    let db = live.state_root.join("late-results.db");
    drop(route);
    assert!(live.kill_all());
    drop(live);
    {
        let rows = broca_module::late_results_store::LateResultsStore::open(&db).unwrap();
        let call = rows.registration(TOOL_MODULE, &key).unwrap().unwrap().call;
        let scope = call.scope.unwrap();
        assert_eq!(scope.owner.as_owner_string(), owner.principal);
        assert_eq!(scope.scope_ref, PLAIN_SCOPE_REF);
        assert_eq!(scope.scope_epoch, 3);
        eprintln!("killed with run epoch 1, durable command epoch 3");
    }
    if rebuild {
        std::fs::remove_file(db).unwrap();
    }
    std::fs::write(case.root.join("at-epoch-five"), b"5").unwrap();
    let live = subject.restart(&case.root).await.unwrap();
    let entry = LateEntry::new(
        kinds::RESULT,
        owner.principal,
        PLAIN_SCOPE_REF,
        reply_epoch,
        "reserved:broca",
        key,
        "event-1",
        1_761_220_000_000,
    )
    .with_result(json!({"content":[{"type":"text","text":case.late_text()}]}));
    subject.shared.held_feed.lock().unwrap().publish(entry);
    case.assert_terminal_once(&live, true, accepted).await;
    eprintln!(
        "restarted at epoch 5: one tool invocation, one terminal, one follow-up model request"
    );
    drop(live);
    case.finish();
}

/// Killed after the late result was written as the call's terminal and before the provider saw
/// the ack: the restarted daemon re-reads the entry, finds the call already answered, acks it as
/// a no-op, and the result is never written twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kill_after_the_result_is_written_and_before_its_ack_never_writes_it_twice() {
    if !rig_ready() {
        return;
    }
    let case = HeldCase::new("held-kill-unacked").await;
    let mut live = case.subject.spawn(&case.root).await.unwrap();
    let route = case.send(&live).await;
    let call_key = case.await_pause(&live).await;
    case.subject.shared.held_feed.lock().unwrap().hold_acks = true;
    case.publish(&call_key);
    let tool_call_id = case.call.tool_call_id.clone();
    case.wait_for(&live, "the delivered terminal", |records| {
        records.iter().any(|record| {
            matches!(record, Record::ToolOutcome(outcome) if outcome.tool_call_id.0 == tool_call_id)
        })
    })
    .await;
    let deadline = Instant::now() + Duration::from_secs(60);
    while case.subject.shared.held_feed.lock().unwrap().ack_attempts == 0 {
        assert!(Instant::now() < deadline, "broca never tried to ack");
        sleep(Duration::from_millis(50)).await;
    }
    drop(route);
    assert!(live.kill_all(), "ck-broca was killed");
    drop(live);
    {
        let mut feed = case.subject.shared.held_feed.lock().unwrap();
        assert!(
            feed.acks.is_empty(),
            "the ack was held, so none landed: {:?}",
            feed.ack_account()
        );
        feed.hold_acks = false;
    }

    // The run may have gone on past its batch's commit before the kill, so how its turn ends
    // after the restart depends on where the kill landed; what must hold is that the late
    // result was written once and the call never ran again.
    let live = case.subject.restart(&case.root).await.unwrap();
    case.assert_delivered_once(&live, false).await;
    drop(live);
    case.finish();
}

/// After the cancel seal is durable, broca withdraws the held call through a real tool route.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn held_cancel_sends_one_real_withdraw_and_restart_does_not_repeat_it() {
    if !rig_ready() {
        return;
    }
    let case = HeldCase::new("held-cancel-withdraw").await;
    let live = case.subject.spawn(&case.root).await.unwrap();
    let route = case.send(&live).await;
    let key = case.await_pause(&live).await;
    let records = case
        .wait_for(&live, "run start", |records| {
            records
                .iter()
                .any(|record| matches!(record, Record::RunStart(_)))
        })
        .await;
    let run_id = records
        .iter()
        .find_map(|record| match record {
            Record::RunStart(start) => Some(broca_protocol::RunId(start.run_id.clone())),
            _ => None,
        })
        .unwrap();
    assert!(matches!(
        route
            .request("run.cancel", json!({"run_id": run_id, "at": "now"}))
            .await
            .unwrap(),
        Reply::Response(_)
    ));
    case.wait_for(&live, "cancel seal", |records| {
        records.iter().any(|record| {
            matches!(
                record,
                Record::RunEnd(end) if end.reason == broca_protocol::RunFinishReason::Cancelled
            )
        })
    })
    .await;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if !case
                .subject
                .shared
                .held_feed
                .lock()
                .unwrap()
                .withdrawals
                .is_empty()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("cancel reaches tool.withdraw");
    assert_eq!(
        case.subject.shared.held_feed.lock().unwrap().withdrawals,
        [(
            case.session.into(),
            json!({"name": "tool.withdraw", "arguments": {"call_key": key}})
        )]
    );
    // Receipt at the provider is not a durable reply at broca. Restart only after the
    // outbox committed completion; a lost reply is explicitly safe to withdraw again.
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let done = broca_module::late_results_store::LateResultsStore::open(
                &live.state_root.join("late-results.db"),
            )
            .and_then(|store| store.withdrawal_rows())
            .is_ok_and(|rows| rows.iter().all(|(call, _, _)| call.call_key != key));
            if done {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("withdrawal completion commits before restart");
    drop(route);
    drop(live);
    let live = case.subject.restart(&case.root).await.unwrap();
    let route = case
        .subject
        .session_route(&live, case.session, &case.subject.owner_stamp())
        .await
        .unwrap();
    assert!(matches!(
        route
            .request("run.result", json!({"run_id": run_id}))
            .await
            .unwrap(),
        Reply::Response(_)
    ));
    assert_eq!(
        case.subject
            .shared
            .held_feed
            .lock()
            .unwrap()
            .withdrawals
            .len(),
        1
    );
    assert_eq!(case.model_requests(), 1);
    drop(route);
    drop(live);
    case.finish();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn named_sender_cancel_survives_real_kill_and_withdraws_without_redispatch() {
    if !rig_ready() {
        return;
    }
    let case = HeldCase::new("held-sender-cancel-kill").await;
    let mut live = case.subject.spawn(&case.root).await.unwrap();
    let owner = case
        .subject
        .session_route(&live, case.session, &case.subject.owner_stamp())
        .await
        .unwrap();
    let identity = case.subject.plan_sender().unwrap();
    let mut fields = case
        .subject
        .send_fields_with_plan(case.session, true, &Map::new())
        .unwrap();
    fields.get_mut("plan").unwrap()["senders"] = json!([{
        "module": SENDER_MODULE, "idle_start": true, "interrupt": true
    }]);
    fields.insert("prompt".into(), json!("ask and wait"));
    fields.insert("send_id".into(), json!("sender-held-send"));
    let run = match owner
        .request("session.send", Value::Object(fields))
        .await
        .unwrap()
    {
        Reply::Response(reply) => reply["run_id"].clone(),
        Reply::Error(error) => panic!("send refused: {error:?}"),
    };
    let key = case.await_pause(&live).await;
    let sender = case
        .subject
        .session_route(&live, case.session, &identity.stamp)
        .await
        .unwrap();
    assert!(
        matches!(sender.request("run.cancel", json!({"run_id":run})).await.unwrap(), Reply::Response(reply) if reply == json!("ack"))
    );
    assert!(case
        .subject
        .records(&live, case.session)
        .await
        .iter()
        .any(|record| matches!(record, Record::CancelRequest(_))));
    assert!(
        live.kill_all(),
        "the accepted stop is followed by a real process kill"
    );
    drop(sender);
    drop(owner);
    drop(live);
    let live = case.subject.restart(&case.root).await.unwrap();
    let sender = case
        .subject
        .session_route(&live, case.session, &identity.stamp)
        .await
        .unwrap();
    case.wait_for(
        &live,
        "one cancelled terminal after accepted stop",
        |records| {
            records.iter().any(|record| {
                matches!(
                    record,
                    Record::RunEnd(end) if end.reason == broca_protocol::RunFinishReason::Cancelled
                )
            })
        },
    )
    .await;
    assert!(
        matches!(sender.request("run.cancel", json!({"run_id":run})).await.unwrap(), Reply::Response(reply) if reply == json!("not_active"))
    );
    broca_test_support::wait_until(
        "named sender cancellation reaches tool.withdraw",
        || async {
            if case
                .subject
                .shared
                .held_feed
                .lock()
                .unwrap()
                .withdrawals
                .is_empty()
            {
                Err("no withdrawal observed at the provider".into())
            } else {
                Ok(())
            }
        },
    )
    .await;
    assert!(case
        .subject
        .shared
        .held_feed
        .lock()
        .unwrap()
        .withdrawals
        .iter()
        .all(|(session, request)| session == case.session
            && request == &json!({"name":"tool.withdraw","arguments":{"call_key":key}})));
    assert_eq!(case.subject.tool_invocations(&case.call.arguments).await, 1);
    assert_eq!(case.model_requests(), 1);
    assert_eq!(
        case.subject
            .records(&live, case.session)
            .await
            .iter()
            .filter(|record| matches!(record, Record::RunEnd(_)))
            .count(),
        1
    );
    drop(sender);
    drop(live);
    case.finish();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn held_shutdown_and_restart_send_no_real_withdraw() {
    if !rig_ready() {
        return;
    }
    let case = HeldCase::new("held-shutdown-no-withdraw").await;
    let live = case.subject.spawn(&case.root).await.unwrap();
    let route = case.send(&live).await;
    let key = case.await_pause(&live).await;
    drop(route);
    drop(live);
    assert!(case
        .subject
        .shared
        .held_feed
        .lock()
        .unwrap()
        .withdrawals
        .is_empty());
    let live = case.subject.restart(&case.root).await.unwrap();
    case.publish(&key);
    case.assert_delivered_once(&live, true).await;
    assert!(case
        .subject
        .shared
        .held_feed
        .lock()
        .unwrap()
        .withdrawals
        .is_empty());
    drop(live);
    case.finish();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_persons_steer_releases_a_held_call_after_broca_restarts() {
    if !rig_ready() {
        return;
    }
    let case = HeldCase::new("held-person-release-after-restart").await;
    install_held_release(
        &case.subject.shared,
        case.session,
        &case.call.arguments,
        json!(case.late_text()),
    );
    let live = case.subject.spawn(&case.root).await.unwrap();
    let owner = case
        .subject
        .session_route(&live, case.session, &case.subject.owner_stamp())
        .await
        .unwrap();
    let mut fields = case
        .subject
        .send_fields_with_plan(case.session, true, &Map::new())
        .unwrap();
    fields["plan"]["senders"] = json!([{"module":SENDER_MODULE, "idle_start":true, "person":true}]);
    fields.insert("prompt".into(), json!("hold a call"));
    fields.insert("send_id".into(), json!("hold-first"));
    assert!(matches!(
        owner
            .request("session.send", Value::Object(fields))
            .await
            .unwrap(),
        Reply::Response(_)
    ));
    let key = case.await_pause(&live).await;
    drop(owner);
    drop(live);

    let live = case.subject.restart(&case.root).await.unwrap();
    let sender = case.subject.plan_sender().unwrap();
    let route = case
        .subject
        .session_route(&live, case.session, &sender.stamp)
        .await
        .unwrap();
    let steer = "person's steer while waiting";
    let mut fields = case.subject.fixture_send_fields(case.session, false);
    fields.remove("tools");
    fields.insert("prompt".into(), json!(steer));
    fields.insert("send_id".into(), json!("release-steer"));
    fields.insert("delivery".into(), json!(["steer", "idle_start"]));
    let reply = route
        .request("session.send", Value::Object(fields))
        .await
        .unwrap();
    assert!(matches!(reply, Reply::Response(_)), "{reply:?}");
    case.assert_delivered_once(&live, true).await;
    let observed = case
        .subject
        .observe_held_release(case.session, &case.call.arguments)
        .await
        .unwrap();
    assert_eq!(observed.call_key, key);
    assert_eq!(
        observed.yield_requests,
        [json!({"name":"tool.yield", "arguments":{"call_key":key,"reason":"person_message"}})]
    );
    assert!(observed.notices.is_empty());
    let requests = case.subject.model_requests(case.session).await.unwrap();
    assert!(requests[1].rendered.join("\n").contains(steer));
    let records = case.subject.records(&live, case.session).await;
    assert_eq!(
        records
            .iter()
            .filter(|record| matches!(record, Record::RunStart(_)))
            .count(),
        1
    );
    assert!(!records.iter().any(
        |record| matches!(record, Record::ToolOutcome(outcome) if outcome.yielded_by.is_some())
    ));
    drop(route);
    drop(live);
    case.finish();
}

/// The pid the daemon's roster lists for broca, read the way the other real-daemon tests read
/// it. A child-process listing matched by command name found no broca in this rig on macOS.
fn supervised_broca_pid(root: &std::path::Path) -> Option<u32> {
    let roster = std::fs::read(root.join("data-home/cortexkit/run/live-children.json")).ok()?;
    let roster: serde_json::Value = serde_json::from_slice(&roster).ok()?;
    roster["children"]
        .as_array()?
        .iter()
        .find(|child| child["module_id"] == "broca")
        .and_then(|child| child["pid"].as_u64())
        .and_then(|pid| u32::try_from(pid).ok())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graceful_restart_yields_running_tool_and_resumes_same_run_once() {
    if !rig_ready() {
        return;
    }
    let case = HeldCase::new("held-yield-graceful-restart").await;
    install_call_yield(
        &case.subject.shared,
        case.session,
        &case.call.arguments,
        false,
    );
    // The call keeps running until the restart asks it to yield. The case's own held reply would
    // answer it at once.
    case.subject
        .shared
        .held_feed
        .lock()
        .unwrap()
        .hold
        .remove(&case.call.arguments.to_string());
    let live = case.subject.spawn(&case.root).await.unwrap();
    let route = case.send(&live).await;
    let key = await_held_reply(&case.subject.shared, &case.call.arguments)
        .await
        .unwrap();
    let early = case.subject.records(&live, case.session).await;
    let early = early
        .iter()
        .find(|record| matches!(record, Record::ToolHeld(_) | Record::RunEnd(_)));
    assert!(early.is_none(), "the call still runs: {early:?}");
    let old_pid = supervised_broca_pid(&case.root).expect("broca child before restart");
    let cli = sibling_bin("ck-subc", "SUBC_CORE_BIN")
        .with_file_name(format!("ck{}", std::env::consts::EXE_SUFFIX));
    assert!(
        cli.is_file(),
        "graceful restart requires the ck CLI beside ck-subc: {cli:?}"
    );
    let cli = broca_test_support::ckdev_binary(&cli, broca_test_support::scratch_root());
    let mut command = tokio::process::Command::new(cli);
    #[cfg(windows)]
    command.arg("--subc").arg(&live.connection_file);
    command
        .env("XDG_CONFIG_HOME", case.root.join("config"))
        .env("XDG_RUNTIME_DIR", case.root.join("runtime"))
        .env("XDG_DATA_HOME", case.root.join("data-home"))
        .env("HOME", case.root.join("home"))
        .env_remove("BROCA_STATE_ROOT")
        .args(["module", "restart", "broca"]);
    let output = broca_test_support::wait_for(
        "graceful broca restart acknowledgement",
        command.output(),
        || "ck module restart broca has not returned".into(),
    )
    .await
    .unwrap();
    assert!(output.status.success(), "ck restart failed: {output:?}");
    assert_eq!(case.await_pause(&live).await, key);
    let paused = case.subject.records(&live, case.session).await;
    assert!(
        !paused
            .iter()
            .any(|record| matches!(record, Record::RunEnd(_))),
        "a held pause is not an interrupted terminal"
    );
    broca_test_support::wait_until("replacement broca child", || async {
        if supervised_broca_pid(&case.root).is_some_and(|pid| pid != old_pid) {
            Ok(())
        } else {
            Err("old broca has not been replaced".into())
        }
    })
    .await;
    drop(route);
    case.publish(&key);
    case.assert_delivered_once(&live, true).await;
    let records = case.subject.records(&live, case.session).await;
    assert_eq!(
        records
            .iter()
            .filter(|record| matches!(record, Record::RunStart(_)))
            .count(),
        1,
        "late result continues the original run"
    );
    let resumed = records
        .iter()
        .position(|record| matches!(record, Record::Resumed(_)))
        .expect("held recovery resumes the run");
    assert!(!records[..resumed]
        .iter()
        .any(|record| matches!(record, Record::RunEnd(_))));
    assert_eq!(
        case.subject
            .shared
            .held_feed
            .lock()
            .unwrap()
            .yield_requests
            .len(),
        1
    );
    drop(live);
    case.finish();
}

/// Arm a waiting call. Blocked yields share the call's existing release gate, so the kit's
/// `release_call_yield` can use its default `release_tool_call` without releasing another call.
pub(super) fn install_call_yield(
    shared: &Shared,
    session: &str,
    arguments: &Value,
    block_answer: bool,
) {
    mark_call_yield_session(shared, session);
    let arguments = arguments.to_string();
    if block_answer {
        shared
            .holds
            .lock()
            .unwrap()
            .entry(arguments.clone())
            .or_default();
    }
    let mut feed = shared.held_feed.lock().unwrap();
    feed.yield_arguments.insert(arguments, block_answer);
}

/// Declare late results and `call.yield/v1` to `session`'s routes.
pub(super) fn mark_call_yield_session(shared: &Shared, session: &str) {
    let mut feed = shared.held_feed.lock().unwrap();
    feed.enabled = true;
    feed.sessions.insert(session.into());
    feed.yield_sessions.insert(session.into());
}

/// Record an observation only after the reader finds the exact steer's durable admission.
pub(super) fn note_staged_steer(
    shared: &Shared,
    session: &str,
    send_id: &str,
    records: &[Record],
) -> bool {
    // An ordered steer first lands as a queued send; it need not have reached a step boundary.
    let ordered = records.windows(2).any(|pair| {
        matches!(pair, [Record::DeliveryOrdered(order), Record::QueuedSend(queued)]
            if order.submission_id == queued.submission_id
                && order.order["modes"][0] == "steer"
                && queued.send_id.as_deref() == Some(send_id))
    });
    let found = ordered
        || records.iter().any(|record| match record {
            Record::Steer(steer) => steer
                .receipt
                .as_ref()
                .is_some_and(|receipt| receipt.parse()["send_id"] == send_id),
            _ => false,
        });
    if found {
        let mut feed = shared.held_feed.lock().unwrap();
        feed.yield_sequence += 1;
        let sequence = feed.yield_sequence;
        feed.staged_steers
            .entry((session.into(), send_id.into()))
            .or_insert(sequence);
    }
    found
}

pub(super) fn yields_seen(
    shared: &Shared,
    session: &str,
    arguments: &Value,
    send_id: &str,
) -> cortexkit_role_llm_runner_conformance::CallYieldObservation {
    let feed = shared.held_feed.lock().unwrap();
    let key = feed
        .held_keys
        .get(&arguments.to_string())
        .cloned()
        .unwrap_or_default();
    let of_call = |requests: &[Value]| {
        requests
            .iter()
            .filter(|request| !key.is_empty() && request["arguments"]["call_key"] == key)
            .cloned()
            .collect::<Vec<_>>()
    };
    let mut observation = cortexkit_role_llm_runner_conformance::CallYieldObservation::default();
    observation.yield_requests = of_call(&feed.yield_requests);
    observation.withdraw_requests = feed
        .withdrawals
        .iter()
        .filter(|(bound_session, _)| bound_session == session)
        .map(|(_, request)| request.clone())
        .collect();
    observation.steer_stored_sequence = feed
        .staged_steers
        .get(&(session.into(), send_id.into()))
        .copied();
    observation.first_yield_answer_sequence = feed.yield_answers.get(&key).copied();
    observation.call_key = key;
    observation
}
