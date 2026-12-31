use std::{collections::BTreeMap, sync::atomic::Ordering};

use super::{
    accepted, backup, finish, json, run, send, Rig, Sample, Script, Value, Wire, OWNER, SEND,
};

pub(super) const NAMES: [&str; 8] = [
    "fonso",
    "quick",
    "worker",
    "waiting_to_start",
    "queued",
    "running",
    "carried",
    "spent",
];

pub(super) struct Chat {
    pub shared: Value,
    pub shared_receipt: Sample,
    pub later: Option<(Value, Sample)>,
    pub wait: Option<Value>,
    pub fork: Option<(Value, Sample)>,
    pub cut_run: Option<String>,
}

pub(super) type Chats = BTreeMap<&'static str, Chat>;

pub(super) async fn populate(
    rig: &Rig,
    wire: &mut Wire,
    script: &Script,
    clock: &mut u64,
) -> Chats {
    script.release_spend.store(true, Ordering::SeqCst);
    let mut chats = BTreeMap::new();
    let mut channels = BTreeMap::new();
    for chat in NAMES.into_iter().filter(|chat| *chat != "carried") {
        let channel = wire.bind(chat, true).await;
        let params = opening(chat, "The first synthetic message.");
        let chat_fixture = first(wire, channel, params).await;
        channels.insert(chat, channel);
        chats.insert(chat, chat_fixture);
    }

    let mut forks = BTreeMap::new();
    for chat in ["fonso", "quick"] {
        let fork = wire
            .call(
                channels[chat],
                OWNER,
                "fork_prepare",
                "session.fork_prepare",
                json!({}),
            )
            .await;
        let id = accepted(&fork)["fork_id"].clone();
        assert!(id.is_string(), "{fork:?}");
        forks.insert(chat, id);
    }

    let idle = channels["waiting_to_start"];
    let mut idle_wait = waiter("waiting_to_start");
    idle_wait["prompt"] =
        json!("vault-waiter: this send waits for the credential vault to return.");
    idle_wait["delivery"] = json!(["idle_start"]);
    let waiting = wire
        .call(idle, OWNER, "backup_waiter", SEND, idle_wait.clone())
        .await;
    let accepted_wait = accepted(&waiting);
    assert_eq!(accepted_wait["state"], "pending", "{waiting:?}");
    assert_eq!(
        accepted_wait["send_awaits"]["reason"], "credential_vault_unavailable",
        "{waiting:?}"
    );

    let queued = channels["queued"];
    let queue_cut = start(
        wire,
        queued,
        "queue-cut",
        "queue-cut: wait before the first answer",
    )
    .await;
    script.queued.entered().await;
    let queued_wait = waiter("queued");
    let queued_message = wire
        .call(queued, OWNER, "backup_waiter", SEND, queued_wait.clone())
        .await;
    assert_eq!(
        accepted(&queued_message)["state"],
        "pending",
        "{queued_message:?}"
    );

    let running = channels["running"];
    let tool_cut = start(
        wire,
        running,
        "tool-cut",
        "tool-cut: the provider has received the call",
    )
    .await;
    script.running.entered().await;
    let spent = channels["spent"];
    script.release_spend.store(false, Ordering::SeqCst);
    let spend_cut = start(
        wire,
        spent,
        "spend-cut",
        "Wait at the synthetic spending limit.",
    )
    .await;
    await_pause(wire, spent, &run(&spend_cut)).await;
    for (chat, cut) in [
        ("queued", &queue_cut),
        ("running", &tool_cut),
        ("spent", &spend_cut),
    ] {
        chats.get_mut(chat).unwrap().cut_run = Some(run(cut));
    }

    backup(rig);

    for (chat, fork) in forks {
        let ask = json!({"fork_id":fork,"ask_id":"side-one","question":"What was the synthetic subject?"});
        let answer = wire
            .call(
                channels[chat],
                OWNER,
                "kept_invocation",
                "session.fork_ask",
                ask.clone(),
            )
            .await;
        assert_eq!(
            accepted(&answer)["answer"],
            "A synthetic side answer.",
            "{answer:?}"
        );
        chats.get_mut(chat).unwrap().fork = Some((ask, answer));
    }

    script.queued.release();
    script.running.release();
    finish(wire, queued, &run(&queue_cut)).await;
    finish(wire, running, &run(&tool_cut)).await;
    script.vault_ready.store(true, Ordering::SeqCst);
    *clock += 30_000;
    wire.advance(&rig.state, *clock);
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(30)).await;
    tokio::time::resume();
    for (chat, params) in [("waiting_to_start", idle_wait), ("queued", queued_wait)] {
        let resolved = receipt(wire, channels[chat], params["send_id"].as_str().unwrap()).await;
        finish(wire, channels[chat], &run(&resolved)).await;
        chats.get_mut(chat).unwrap().wait = Some(params);
    }
    script.release_spend.store(true, Ordering::SeqCst);
    let cancel = wire
        .call(
            spent,
            OWNER,
            "cancel_spent",
            "run.cancel",
            json!({"run_id":run(&spend_cut)}),
        )
        .await;
    accepted(&cancel);
    finish(wire, spent, &run(&spend_cut)).await;

    for chat in [
        "fonso",
        "quick",
        "worker",
        "waiting_to_start",
        "queued",
        "running",
        "spent",
    ] {
        let channel = channels[chat];
        let text = if matches!(chat, "fonso" | "quick") {
            "use-tool: the later head message"
        } else {
            "The later synthetic message."
        };
        let params = send("later", text, false);
        let reply = wire
            .call(channel, OWNER, "kept_receipt", SEND, params.clone())
            .await;
        completed(wire, channel, &run(&reply)).await;
        chats.get_mut(chat).unwrap().later = Some((params, reply));
    }
    let carried = wire.bind("carried", true).await;
    let common = first(
        wire,
        carried,
        opening("carried", "This chat was made after the backup."),
    )
    .await;
    chats.insert("carried", common);
    chats
}

pub(super) async fn first(wire: &mut Wire, channel: u16, params: Value) -> Chat {
    let reply = wire
        .call(channel, OWNER, "shared_receipt", SEND, params.clone())
        .await;
    completed(wire, channel, &run(&reply)).await;
    Chat {
        shared: params,
        shared_receipt: reply,
        later: None,
        wait: None,
        fork: None,
        cut_run: None,
    }
}

pub(super) async fn completed(wire: &mut Wire, channel: u16, id: &str) {
    let result = finish(wire, channel, id).await;
    assert_eq!(result.result()["state"], "completed", "{result:?}");
}

async fn start(wire: &mut Wire, channel: u16, id: &str, text: &str) -> Sample {
    wire.call(channel, OWNER, "before_backup", SEND, send(id, text, false))
        .await
}

async fn await_pause(wire: &mut Wire, channel: u16, id: &str) {
    broca_test_support::wait_for(
        "durable spend limit pause",
        async {
            loop {
                let reply = wire
                    .call(
                        channel,
                        OWNER,
                        "spend_pause",
                        "run.status",
                        json!({"run_id":id}),
                    )
                    .await;
                if reply.result()["state"] == "paused" {
                    assert_eq!(reply.result()["reason"], "spend_limit", "{reply:?}");
                    break;
                }
                assert!(
                    reply.frame == "response"
                        && !matches!(
                            reply.result()["state"].as_str(),
                            Some("completed" | "cancelled" | "interrupted" | "error")
                        ),
                    "the run ended without a spend-limit pause: {reply:?}"
                );
                tokio::task::yield_now().await;
            }
        },
        || id.to_owned(),
    )
    .await;
}

async fn receipt(wire: &mut Wire, channel: u16, id: &str) -> Sample {
    broca_test_support::wait_for(
        "waiting send to reach its run",
        async {
            loop {
                let reply = wire
                    .call(
                        channel,
                        OWNER,
                        "backup_waiter",
                        "session.send_status",
                        json!({"send_id":id}),
                    )
                    .await;
                if reply.result()["run_id"].is_string() && reply.result()["state"] != "pending" {
                    return reply;
                }
                tokio::task::yield_now().await;
            }
        },
        || id.to_owned(),
    )
    .await
}

fn waiter(chat: &str) -> Value {
    let mut params = send(
        "backup-waiter",
        "Only the original answered this waiting message.",
        false,
    );
    params["client_message_id"] = json!(format!("{chat}-client-message"));
    params
}

pub(super) fn opening(chat: &str, text: &str) -> Value {
    let mut params = send("first", text, true);
    params["session_class"] = json!(if chat == "worker" { "worker" } else { "head" });
    params["plan"] = plan(chat);
    params
}

fn plan(chat: &str) -> Value {
    let composition = json!({"providers":[{"provider":"fixture-tools","tools":[{"name":"work","capabilities":[]}]}],"step_transform_items":[]});
    let senders = if chat == "quick" {
        json!([
            {"module":"restore-sender","idle_start":true},
            {"module":"undo-sender","idle_start":true},
            {"module":"second-restore-sender","idle_start":true}
        ])
    } else {
        json!([{"module":"integration-sender","idle_start":true}])
    };
    json!({
        "tool_items":[{"provider":"fixture-tools","preset":if chat == "worker" { "worker" } else { "head" },"params":{}}],
        "readers":[],
        "system_text_items":[], "step_transform_items":[],
        "composition_digest": cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),
        "composition": composition,
        "fork_callers":["prefrontal-core"],
        "senders": senders,
    })
}
