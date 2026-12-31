use std::collections::{BTreeMap, BTreeSet};

use super::{
    fixture::{completed, Chats},
    json, run,
    script::Calls,
    send, Ids, Outcomes, Sample, Script, Value, Wire, HEAD, OWNER, SEND,
};

const STRANGER: &str = "stranger";
const STATUS: [&str; 2] = ["session.send_status", "send.status"];
const UNKNOWN: &str = "outcome_unknown";
const READ: &str = "session.read";
const HISTORY: &str = "session.history";
const INTERRUPT: &str = "session.interrupt";

pub(super) type Pages = BTreeMap<&'static str, [Sample; 3]>;

pub(super) async fn initial(wire: &mut Wire, chats: &Chats) -> Pages {
    let mut pages = BTreeMap::new();
    for &chat in chats.keys() {
        let channel = wire.bind(chat, true).await;
        let head = wire
            .call(channel, OWNER, "initial_head", HEAD, json!({}))
            .await;
        let read = wire
            .call(
                channel,
                OWNER,
                "initial_read",
                READ,
                json!({"include_display_facts":true}),
            )
            .await;
        let history = wire
            .call(
                channel,
                OWNER,
                "initial_read",
                HISTORY,
                json!({"form":"display"}),
            )
            .await;
        pages.insert(chat, [head, read, history]);
    }
    pages
}

pub(super) fn record_initial(exchange: &'static str, pages: &Pages, outcomes: &mut Outcomes) {
    for (&chat, replies) in pages {
        for reply in replies {
            outcomes.record(exchange, chat, reply.clone());
        }
    }
}

pub(super) fn check_epoch(
    exchange: &str,
    chat: &str,
    old: &Sample,
    new: &Sample,
    same: bool,
    outcomes: &mut Outcomes,
) {
    let old_epoch = old.result()["head"]["incarnation"].clone();
    let new_epoch = new.result()["head"]["incarnation"].clone();
    outcomes.check(
        &format!("{exchange}: head has the expected history epoch"),
        chat,
        old_epoch.is_string() && new_epoch.is_string() && ((old_epoch == new_epoch) == same),
        &[old, new],
    );
}

pub(super) fn check_initial(
    exchange: &str,
    chats: &Chats,
    before: &Pages,
    now: &Pages,
    outcomes: &mut Outcomes,
) {
    for (&chat, data) in chats {
        let [head, read, history] = &now[chat];
        let prev = &before[chat];
        if chat == "carried" {
            outcomes.observe(
                "a source chat missing from the backup stays absent here",
                chat,
                read.frame == "error" && history.frame == "error",
                &[head, read, history],
            );
            continue;
        }
        check_epoch(exchange, chat, &prev[0], head, false, outcomes);
        if let Some(wait) = &data.wait {
            let id = wait["client_message_id"].as_str().unwrap();
            for page in [read, history] {
                outcomes.check(
                    "the restored display never shows the original waiter's client_message_id",
                    chat,
                    page.frame == "response" && !page.body.contains(id),
                    &[page],
                );
            }
        }
    }
}

pub(super) async fn local_chats(
    wire: &mut Wire,
    exchange: &'static str,
    chats: &Chats,
    before: &Pages,
    outcomes: &mut Outcomes,
) {
    let pages = initial(wire, chats).await;
    for (&chat, data) in chats {
        for (old, now) in before[chat].iter().zip(&pages[chat]).skip(1) {
            outcomes.observe("a local chat keeps its exact transcript and display except for history identity and clock", chat, comparable(old) == comparable(now), &[old, now]);
        }
        receipt(
            wire,
            exchange,
            chat,
            "carried_receipt",
            &data.shared,
            &data.shared_receipt,
            outcomes,
        )
        .await;
    }
    record_initial(exchange, &pages, outcomes);
}

fn comparable(sample: &Sample) -> Vec<u8> {
    let result = sample.result();
    // The exchange advances the history version alongside the epoch. Replace only the named
    // coordinates in the wire body so layout and every other byte still have to agree.
    let mut body = sample.body.clone();
    for (key, value) in [
        ("history_version", &result["history_version"]),
        ("updated_at", &result["updated_at"]),
        ("updated_at_ms", &result["updated_at_ms"]),
        ("incarnation", &result["head"]["incarnation"]),
        ("incarnation", &result["incarnation"]),
    ] {
        if !value.is_null() {
            body = body.replace(&format!("\"{key}\":{value}"), &format!("\"{key}\":null"));
        }
    }
    body.into_bytes()
}

fn permanent_unknown(reply: &Sample) -> bool {
    reply.has_error(UNKNOWN) && reply.value()["detail"]["class"] == "permanent"
}

async fn uncertain(
    wire: &mut Wire,
    exchange: &'static str,
    chat: &'static str,
    caller: &'static str,
    params: &Value,
    outcomes: &mut Outcomes,
) -> bool {
    let route = sender_route(wire, chat, caller).await;
    let mut changed = params.clone();
    changed["prompt"] = json!("These are different synthetic words.");
    let mut ran = false;
    for (method, params) in [
        (SEND, params.clone()),
        (SEND, changed),
        (STATUS[0], json!({"send_id": params["send_id"]})),
        (STATUS[1], json!({"send_id": params["send_id"]})),
    ] {
        let reply = wire.call(route, caller, "list_only", method, params).await;
        ran |= method == SEND && reply.frame == "response";
        outcomes.check(
            &format!("{exchange}: an outgoing-only send is permanently unknown, never unsent"),
            chat,
            permanent_unknown(&reply),
            &[&reply],
        );
        outcomes.record(exchange, chat, reply);
    }
    ran
}

pub(super) async fn cursor_expired(
    wire: &mut Wire,
    exchange: &'static str,
    chat: &'static str,
    cursor: &Value,
    outcomes: &mut Outcomes,
) {
    let owner = wire.bind(chat, true).await;
    let params = json!({"from":cursor});
    let corr = wire
        .send_frame(
            owner,
            &json!({"method":"session.subscribe","params":params}),
        )
        .await;
    let reply = wire.reply(corr).await;
    if matches!(
        reply.header.ty,
        subc_protocol::FrameType::Response | subc_protocol::FrameType::Error
    ) {
        let reply = Sample::from_frame("old_cursor", OWNER, "session.subscribe", params, reply);
        outcomes.check(
            "the previous history cursor expires before replay",
            chat,
            if exchange == "undo" {
                reply.frame == "error"
            } else {
                reply.has_error("cursor_expired")
            },
            &[&reply],
        );
        outcomes.record(exchange, chat, reply);
    } else {
        outcomes.check(
            &format!(
                "the previous history cursor streamed a frame: {}",
                String::from_utf8_lossy(&reply.body)
            ),
            chat,
            false,
            &[],
        );
    }
    let outsider = wire.bind(chat, false).await;
    let params = json!({"from":cursor});
    let corr = wire
        .send_frame(
            outsider,
            &json!({"method":"session.subscribe","params":params}),
        )
        .await;
    let denied = wire.reply(corr).await;
    if matches!(
        denied.header.ty,
        subc_protocol::FrameType::Response | subc_protocol::FrameType::Error
    ) {
        let denied =
            Sample::from_frame("old_cursor", STRANGER, "session.subscribe", params, denied);
        outcomes.check(
            "a stranger cannot use another chat's subscription cursor",
            chat,
            denied.frame == "error" && !denied.has_error("cursor_expired"),
            &[&denied],
        );
        outcomes.record(exchange, chat, denied);
    } else {
        outcomes.check(
            &format!(
                "a stranger's subscription streamed a frame: {}",
                String::from_utf8_lossy(&denied.body)
            ),
            chat,
            false,
            &[],
        );
    }
}

async fn receipt(
    wire: &mut Wire,
    exchange: &'static str,
    chat: &'static str,
    case: &'static str,
    params: &Value,
    original: &Sample,
    outcomes: &mut Outcomes,
) {
    let owner = wire.bind(chat, true).await;
    for (method, arguments) in [
        (SEND, params.clone()),
        (STATUS[0], json!({"send_id":params["send_id"]})),
        (STATUS[1], json!({"send_id":params["send_id"]})),
    ] {
        let reply = wire.call(owner, OWNER, case, method, arguments).await;
        let id = original.result()["run_id"].clone();
        outcomes.check(
            "the present store's own receipt takes precedence over the list",
            chat,
            reply.frame == "response" && id.is_string() && reply.result()["run_id"] == id,
            &[original, &reply],
        );
        outcomes.record(exchange, chat, reply);
    }
}

async fn strangers(
    wire: &mut Wire,
    exchange: &'static str,
    chat: &'static str,
    listed: &Value,
    old_run: &Value,
    fork: Option<&Value>,
    outcomes: &mut Outcomes,
) {
    let route = wire.bind(chat, false).await;
    let installed = exchange != "undo" && chat != "carried";
    for method in [SEND, STATUS[0], STATUS[1]] {
        let params = if method == SEND {
            listed.clone()
        } else {
            json!({"send_id":listed["send_id"]})
        };
        let first = wire
            .call(route, STRANGER, "stranger_listed", method, params.clone())
            .await;
        let mut unused = params;
        unused["send_id"] = json!("not-on-either-store");
        let second = wire
            .call(route, STRANGER, "stranger_unlisted", method, unused)
            .await;
        outcomes.check(
            "unauthorized callers get the same bytes for listed and unused ids",
            chat,
            first.frame == "error"
                && second.frame == first.frame
                && second.body == first.body
                && (!installed || first.has_error("scope_owner_mismatch")),
            &[&first, &second],
        );
        outcomes.record(exchange, chat, first);
        outcomes.record(exchange, chat, second);
    }
    for (method, params) in [
        (HEAD, json!({})),
        (READ, json!({"include_display_facts":true})),
        (HISTORY, json!({"form":"display"})),
        (INTERRUPT, json!({})),
        ("run.status", json!({"run_id":old_run})),
        ("run.result", json!({"run_id":old_run})),
        ("run.cancel", json!({"run_id":old_run})),
    ]
    .into_iter()
    .chain(fork.map(|fork| ("session.fork_ask", fork.clone())))
    {
        let reply = wire
            .call(route, STRANGER, "stranger_listed", method, params)
            .await;
        if installed {
            outcomes.check(
                "an unauthorized caller cannot read or act on the chat",
                chat,
                reply.frame == "error",
                &[&reply],
            );
        } else {
            outcomes.observe(
                "an unauthorized caller on an absent chat answered without a refusal",
                chat,
                reply.frame == "error",
                &[&reply],
            );
        }
        outcomes.record(exchange, chat, reply);
    }
}

pub(super) async fn probe(
    wire: &mut Wire,
    exchange: &'static str,
    chats: &Chats,
    cursor: &Value,
    script: &Script,
    outcomes: &mut Outcomes,
) {
    let calls = script.calls();
    let restore = exchange != "undo";
    cursor_expired(wire, exchange, "quick", cursor, outcomes).await;
    for (&chat, data) in chats {
        let owner = wire.bind(chat, true).await;
        let installed = restore && chat != "carried";
        if installed {
            receipt(
                wire,
                exchange,
                chat,
                "shared_receipt",
                &data.shared,
                &data.shared_receipt,
                outcomes,
            )
            .await;
        } else {
            source_miss(
                wire,
                exchange,
                owner,
                chat,
                &data.shared,
                !restore && chat != "carried",
                outcomes,
            )
            .await;
        }
        if let Some((params, sent)) = &data.later {
            source_miss(wire, exchange, owner, chat, params, false, outcomes).await;
            for method in ["run.status", "run.result"] {
                let reply = wire
                    .call(owner, OWNER, "old_run", method, json!({"run_id":run(sent)}))
                    .await;
                outcomes.check(
                    "a later source run is not known on this computer",
                    chat,
                    if installed && method == "run.status" {
                        reply.frame == "response" && reply.result()["state"] == "unknown"
                    } else if installed {
                        reply.has_error("unknown_run")
                    } else {
                        reply.frame == "error" || reply.result()["state"] == "unknown"
                    },
                    &[&reply],
                );
                outcomes.record(exchange, chat, reply);
            }
        }
        if let Some(params) = &data.wait {
            for method in STATUS {
                let reply = wire
                    .call(
                        owner,
                        OWNER,
                        "backup_waiter",
                        method,
                        json!({"send_id":params["send_id"]}),
                    )
                    .await;
                let value = reply.result();
                if installed {
                    outcomes.check(
                        "a backup waiter has an unknown delivery receipt, not a resubmission",
                        chat,
                        reply.frame == "response" && value["delivered"]["as"] == "unknown",
                        &[&reply],
                    );
                } else {
                    outcomes.check(
                        "an accepted backup waiter is known only to the list after Undo",
                        chat,
                        permanent_unknown(&reply),
                        &[&reply],
                    );
                }
                outcomes.record(exchange, chat, reply);
            }
        }
        if let Some(id) = data.cut_run.as_ref().filter(|_| installed) {
            let reply = wire
                .call(
                    owner,
                    OWNER,
                    "backup_run",
                    "run.result",
                    json!({"run_id":id}),
                )
                .await;
            outcomes.check(
                "an unfinished backup turn is interrupted in private",
                chat,
                reply.frame == "response"
                    && (!restore
                        || (reply.result()["state"] == "interrupted"
                            && reply.body.contains("restored_from_backup"))),
                &[&reply],
            );
            outcomes.record(exchange, chat, reply);
            if chat == "running" {
                let calls = wire
                    .call(
                        owner,
                        OWNER,
                        "backup_call",
                        "run.tool_calls",
                        json!({"run_id":id}),
                    )
                    .await;
                outcomes.check(
                    "the call dispatched at the backup cut has unknown outcome",
                    chat,
                    calls.frame == "response"
                        && calls.result()["calls"].as_array().is_some_and(|calls| {
                            calls.iter().any(|call| call["outcome"] == "indeterminate")
                        }),
                    &[&calls],
                );
                outcomes.record(exchange, chat, calls);
            }
        }
        if let Some((params, original)) = &data.fork {
            let reply = wire
                .call(
                    owner,
                    OWNER,
                    "kept_invocation",
                    "session.fork_ask",
                    params.clone(),
                )
                .await;
            outcomes.check(
                "the other computer's device-local side question is not imported",
                chat,
                reply.has_error("unknown_fork"),
                &[original, &reply],
            );
            outcomes.record(exchange, chat, reply);
        }
        let interrupt = wire
            .call(owner, OWNER, "interrupt", INTERRUPT, json!({}))
            .await;
        outcomes.record(exchange, chat, interrupt);
        let (listed, old) = data
            .later
            .as_ref()
            .map_or((&data.shared, &data.shared_receipt), |(params, sent)| {
                (params, sent)
            });
        let cancel = wire
            .call(
                owner,
                OWNER,
                "interrupt",
                "run.cancel",
                json!({"run_id":old.result()["run_id"]}),
            )
            .await;
        outcomes.record(exchange, chat, cancel);
        strangers(
            wire,
            exchange,
            chat,
            listed,
            &old.result()["run_id"],
            data.fork.as_ref().map(|(params, _)| params),
            outcomes,
        )
        .await;
    }
    outcomes.observe(
        &format!("{exchange}: activity during read, cancel and repeat probes changed from {calls:?} to {:?}", script.calls()),
        "all chats",
        calls == script.calls(),
        &[],
    );
}

async fn source_miss(
    wire: &mut Wire,
    exchange: &'static str,
    route: u16,
    chat: &'static str,
    params: &Value,
    displaced: bool,
    outcomes: &mut Outcomes,
) {
    for method in STATUS {
        let reply = wire
            .call(
                route,
                OWNER,
                if displaced {
                    "list_only"
                } else {
                    "source_only"
                },
                method,
                json!({"send_id":params["send_id"]}),
            )
            .await;
        outcomes.check(
            "only a send this computer held may be known to its displacement list",
            chat,
            if displaced {
                permanent_unknown(&reply)
            } else {
                reply.has_error("unknown_send")
            },
            &[&reply],
        );
        outcomes.record(exchange, chat, reply);
    }
}

pub(super) type Fresh = BTreeMap<&'static str, (&'static str, Value)>;

pub(super) async fn check_displaced(
    wire: &mut Wire,
    exchange: &'static str,
    displaced: &Fresh,
    script: &Script,
    outcomes: &mut Outcomes,
) -> bool {
    let before = script.calls();
    let mut ran = false;
    for (&chat, &(caller, ref params)) in displaced {
        ran |= uncertain(wire, exchange, chat, caller, params, outcomes).await;
    }
    let unchanged = before == script.calls();
    outcomes.check(
        "repeated displaced sends must never start model, tool, approval or spending work",
        "restored chats",
        unchanged,
        &[],
    );
    unchanged && !ran
}

pub(super) async fn fresh(
    wire: &mut Wire,
    exchange: &'static str,
    chats: &Chats,
    script: &Script,
    ids: &mut Ids,
    outcomes: &mut Outcomes,
) -> Fresh {
    let mut sent = Fresh::new();
    for &chat in chats.keys().filter(|&&chat| chat != "carried") {
        if let Some(params) = fresh_ids(wire, exchange, chat, script, ids, outcomes).await {
            sent.insert(chat, params);
        }
    }
    sent
}

async fn fresh_ids(
    wire: &mut Wire,
    exchange: &'static str,
    chat: &'static str,
    script: &Script,
    ids: &mut Ids,
    outcomes: &mut Outcomes,
) -> Option<(&'static str, Value)> {
    // Each sender is new to the same restored log position. Reusing the exact send key
    // makes this check sensitive to a runner that hashes the key but not the new history.
    let (caller, id) = match (chat, exchange) {
        ("quick", "restore") => (OWNER, "same-position-key".to_owned()),
        ("quick", "second_restore") => ("second-restore-sender", "same-position-key".to_owned()),
        _ => (OWNER, format!("{exchange}-new-id")),
    };
    let route = sender_route(wire, chat, caller).await;
    let params = send(&id, "use-tool: the genuinely new message", false);
    {
        for method in STATUS {
            let reply = wire
                .call(
                    route,
                    caller,
                    "sender_unused",
                    method,
                    json!({"send_id":params["send_id"]}),
                )
                .await;
            outcomes.check(
                "a genuinely unused sender id is not listed",
                chat,
                reply.has_error("unknown_send"),
                &[&reply],
            );
            outcomes.record(exchange, chat, reply);
        }
    }
    let before = script.calls();
    let reply = wire
        .call(route, caller, "fresh_send", SEND, params.clone())
        .await;
    let sent = if let Some(id) = reply.result()["run_id"].as_str() {
        let owner = wire.bind(chat, true).await;
        completed(wire, owner, id).await;
        ids.insert_new(exchange, chat, &before, &script.calls(), &reply, outcomes);
        Some((caller, params))
    } else {
        outcomes.check(
            "the current chat accepts a genuinely new message",
            chat,
            false,
            &[&reply],
        );
        None
    };
    outcomes.record(exchange, chat, reply);
    sent
}

async fn sender_route(wire: &mut Wire, chat: &str, caller: &str) -> u16 {
    if caller == OWNER {
        wire.bind(chat, true).await
    } else {
        wire.bind_as(chat, caller, false).await
    }
}

impl Ids {
    pub fn include_baseline(&mut self, calls: &Calls, chats: &Chats) {
        self.runs
            .extend(chats.values().filter_map(|chat| chat.cut_run.clone()));
        self.include_calls(calls);
        assert!(
            !calls.model.is_empty()
                && !self.tools.is_empty()
                && !self.spending.is_empty()
                && !calls.cards.is_empty(),
            "the original store must exercise every external request counter: {calls:?}"
        );
    }

    pub fn include_calls(&mut self, calls: &Calls) {
        self.runs.extend(calls.model.iter().cloned());
        self.tools
            .extend(calls.tool.iter().map(|(_, key)| key.clone()));
        self.spending.extend(spend_ids(&calls.spend));
    }

    fn insert_new(
        &mut self,
        exchange: &str,
        chat: &str,
        before: &Calls,
        after: &Calls,
        reply: &Sample,
        outcomes: &mut Outcomes,
    ) {
        let run = run(reply);
        let dispatches = &after.tool[before.tool.len()..];
        let tools: BTreeSet<_> = dispatches.iter().map(|(_, key)| key.clone()).collect();
        let requests = spend_ids(&after.spend[before.spend.len()..]);
        outcomes.check(
            &format!("{exchange}: the new run id was never used"),
            chat,
            self.runs.insert(run.clone()),
            &[reply],
        );
        outcomes.check(
            &format!("{exchange}: a new tool dispatch uses a new call key: {tools:?}"),
            chat,
            dispatches.len() == 1 && dispatches[0].0 == run && tools.is_disjoint(&self.tools),
            &[reply],
        );
        outcomes.check(
            &format!("{exchange}: new spending requests use new ids: {requests:?}"),
            chat,
            requests.contains(&run) && requests.is_disjoint(&self.spending),
            &[reply],
        );
        self.tools.extend(tools);
        self.spending.extend(requests);
    }
}

fn spend_ids(requests: &[Value]) -> BTreeSet<String> {
    requests
        .iter()
        .map(|request| {
            request["request_id"]
                .as_str()
                .expect("budget request id")
                .to_owned()
        })
        .collect()
}
