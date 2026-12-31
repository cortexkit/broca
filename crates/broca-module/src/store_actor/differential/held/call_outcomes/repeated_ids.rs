//! A step whose model repeats a call id: each copy keeps its own facts, on every surface, from
//! before the repeat is answered until long after the step closed.
//!
//! What each position should show comes from the call's own beginning: the key and pin its
//! provider was sent it with, or the key its refusal was stored under. It is never looked up by
//! the call's id, which the copies share.

use super::super::super::super::tests::text_step;
use super::*;
use cortexkit_role_llm_runner::tool_calls::ToolCallsRequest;

/// Everything a surface shows of the call at one position of its message.
#[derive(Debug, Clone, PartialEq)]
struct Row {
    seen: Seen,
    key: Option<String>,
    pin: Option<String>,
    /// How far past `T` it was sent.
    started: Option<u64>,
}

impl Row {
    fn of(value: &Value) -> Self {
        let (seen, key) = Seen::of(value);
        assert!(value.get("call_carrier").is_none(), "{value}");
        Self {
            seen,
            key,
            pin: value["schema_pin"].as_str().map(str::to_owned),
            started: value["started_at"].as_u64().map(|at| at - T),
        }
    }

    /// A call sent to `tool` with `key`, 5 ms past `T`.
    fn sent(seen: Seen, key: &str, tool: &str) -> Self {
        Self {
            seen,
            key: Some(key.to_owned()),
            pin: Some(served_pin(tool)),
            started: Some(5),
        }
    }

    /// A call never sent, with the key of its refusal once it is refused.
    fn refused(seen: Seen, key: Option<&str>) -> Self {
        Self {
            seen,
            key: key.map(str::to_owned),
            pin: None,
            started: None,
        }
    }

    /// What a live event tells of this call's end.
    fn live(&self) -> Value {
        let (at, outcome, bytes) = self.seen.end.clone().expect("the call ended");
        json!({
            "tool_call_id": self.seen.id, "call_key": self.key, "schema_pin": self.pin,
            "finished_at": at, "outcome": outcome, "output_bytes": bytes,
        })
    }
}

/// The same members of a live event as [`Row::live`] gives.
fn told(end: &ToolFinished) -> Value {
    json!({
        "tool_call_id": end.tool_call_id, "call_key": end.call_key, "schema_pin": end.schema_pin,
        "finished_at": end.finished_at, "outcome": end.outcome, "output_bytes": end.output_bytes,
    })
}

impl Live {
    fn told_rows(&self, rows: &[&Row]) {
        let ends: Vec<_> = self.ends.iter().map(told).collect();
        let rows: Vec<_> = rows.iter().map(|row| row.live()).collect();
        assert_eq!(ends, rows);
    }
}

impl Side {
    /// Checks every position of the step on both display reads, and the keys the plain reads
    /// give the same calls. While the step is open, `session.read`'s `tool_calls` may leave out
    /// a key; no read may give another one.
    async fn shows_rows(&self, when: &str, rows: &[Row]) {
        let read = self
            .registry
            .read(opted_request(&self.key, (None, None), (true, false, false)))
            .await
            .unwrap();
        let read = serde_json::to_value(read).unwrap();
        let display = self.display(Value::Null).await;
        let messages = read["messages"].as_array().unwrap();
        let step = messages
            .iter()
            .position(|message| message["tool_times"].is_array())
            .expect("the step that made the calls is served");
        let read_rows: Vec<_> = messages[step]["tool_times"]
            .as_array()
            .unwrap()
            .iter()
            .map(Row::of)
            .collect();
        assert_eq!(read_rows, rows, "session.read, {when}");
        let display_rows: Vec<_> = display["messages"][step]["row"]["parts"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|part| part["type"] == "tool_call")
            .map(Row::of)
            .collect();
        assert_eq!(display_rows, rows, "the history display, {when}");

        let attributed = messages[step]["tool_calls"].as_array().unwrap();
        assert_eq!(attributed.len(), rows.len(), "{when}: {attributed:?}");
        for (call, row) in attributed.iter().zip(rows) {
            assert_eq!(call["tool_call_id"], row.seen.id, "{when}");
            let key = call.get("call_key").and_then(Value::as_str);
            assert!(key.is_none() || key == row.key.as_deref(), "{when}: {call}");
        }

        let listed = self
            .registry
            .run_tool_calls(&self.key, ToolCallsRequest::new("r1"))
            .await
            .unwrap();
        // A call neither sent nor answered isn't listed.
        let listed: Vec<_> = listed
            .calls
            .into_iter()
            .map(|call| {
                (
                    call.position.map(|at| at as usize),
                    call.tool_call_id,
                    call.call_key,
                )
            })
            .collect();
        let keyed: Vec<_> = rows
            .iter()
            .enumerate()
            .filter(|(_, row)| row.key.is_some())
            .map(|(at, row)| (Some(at), row.seen.id.clone(), row.key.clone()))
            .collect();
        assert_eq!(listed, keyed, "run.tool_calls, {when}");
    }

    /// Starts a second run, `r2`, under the plan and tools of the first.
    pub(super) async fn runs_again(&self) {
        let mut request = request("again");
        request.tools = None;
        request.inherit_frozen = broca_protocol::request::InheritedParam::ALL
            .iter()
            .map(|(param, _)| *param)
            .filter(|param| *param != broca_protocol::request::InheritedParam::Model)
            .collect();
        let sent = self
            .registry
            .route_submission(
                &self.key,
                crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(RunId("r2".into())),
                    request: Box::new(request),
                    kind: RunKind::FreshOrResume,
                    key: SendKey::Minted,
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: None,
                    order: None,
                },
            )
            .await
            .unwrap();
        assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    }
}

cipher_tests!(each_copy_of_a_repeated_id_keeps_its_own_facts);

/// The first copy answers and its answer is stored alone. Its repeat, never sent, is refused in
/// a second write once the step's third call is held, and the run then waits with the step
/// open. The process may end there: the next one sends nothing again. When the held call's
/// answer comes, the step closes.
async fn each_copy_of_a_repeated_id_keeps_its_own_facts(cipher: Cipher) {
    let side = Side::scripted(
        cipher,
        Script::new(
            &[("same", Answer::Text("quick")), ("held", Answer::Held)],
            &["same", "held"],
        ),
        vec![
            calls_step(&[("same", "read"), ("same", "say"), ("held", "read")]),
            text_step("last", "done"),
            text_step("again", "done"),
        ],
    )
    .await;
    let script = side.script();
    script.at(5);
    let mut live = Live::of(&side).await;
    side.send_planned(false).await;
    script.all_sent(&["same", "held"]).await;
    let (first_key, held_key) = (script.sent_key("same"), script.sent_key("held"));
    assert_ne!(first_key, held_key);
    let held_open = Row::sent(running("held"), &held_key, "read");
    side.shows_rows(
        "both sent calls run",
        &[
            Row::sent(running("same"), &first_key, "read"),
            Row::refused(running("same"), None),
            held_open.clone(),
        ],
    )
    .await;

    script.at(20);
    script.let_answer("same");
    live.ends(1).await;
    let first = Row::sent(ended("same", 20, "ok", 5, None), &first_key, "read");
    side.shows_rows(
        "the first copy answered",
        &[
            first.clone(),
            Row::refused(running("same"), None),
            held_open.clone(),
        ],
    )
    .await;
    live.told_rows(&[&first]);
    let stored = side.outcomes().await;
    assert_eq!(stored.len(), 1, "the first copy's answer is stored alone");

    script.at(40);
    script.let_answer("held");
    live.ends(2).await;
    side.idle().await;
    let stored = side.outcomes().await;
    let [_, refusal] = stored.as_slice() else {
        panic!("the repeat was refused: {stored:?}");
    };
    assert_eq!(refusal.tool_call_id.0, "same");
    let repeat_key = refusal.call_key.clone().expect("a refusal has its own key");
    assert!(![&first_key, &held_key].contains(&&repeat_key));
    let repeat = Row::refused(ended("same", 40, "error", 36, None), Some(&repeat_key));
    let parked = [first.clone(), repeat.clone(), held_open];
    side.shows_rows("the run waits for the held call", &parked)
        .await;
    live.told_rows(&[&first, &repeat]);

    // What a process that ended here leaves. Reading it, and opening it, tell nothing new.
    let next = side
        .restarted_with_steps(vec![text_step("last", "done"), text_step("again", "done")])
        .await;
    next.shows_rows("restarted while the run waits", &parked)
        .await;
    let sweep = next.registry.recover_store_crash_orphans().await.unwrap();
    assert!(sweep.failed.is_empty(), "{sweep:?}");
    next.idle().await;
    next.shows_rows("reopened while the run waits", &parked)
        .await;
    let mut replayed = Live::of(&next).await;
    replayed.ends(2).await;
    replayed.told_rows(&[&first, &repeat]);
    let resumed = Live::from(&next, live.last()).await;

    let held = Row::sent(ended("held", 60, "ok", 4, None), &held_key, "read");
    let all = [first.clone(), repeat.clone(), held.clone()];
    script.at(60);
    // Whether the same process or the next one closes the step, the held call's end is the only
    // one told from here on: the first process told two, so the call's whole life tells three.
    for (side, mut live, ends) in [
        (&side, live, vec![&first, &repeat, &held]),
        (&next, resumed, vec![&held]),
    ] {
        side.answers_held("held", &held_key).await;
        live.run_end().await;
        live.told_rows(&ends);
        side.shows_rows("the step closed", &all).await;
        side.idle().await;

        let last = live.last();
        drop(live);
        // The replaying subscriber is a second one, and keeps its session's actor open too.
        if std::ptr::eq(side, &next) {
            replayed.run_end().await;
            replayed.told_rows(&[&first, &repeat, &held]);
            drop(std::mem::replace(
                &mut replayed,
                Live::over(mpsc::channel(1).1),
            ));
        }
        side.closed().await;
        let mut session = side.stored().await;
        session.seal(None, 1).await.unwrap();
        session.close().await.unwrap();
        side.shows_rows("sealed", &all).await;
        let cold = side
            .restarted_with_steps(vec![text_step("again", "done")])
            .await;
        cold.shows_rows("reopened after the step closed", &all)
            .await;
        // A subscriber that has everything hears of the next run, and of no call.
        let mut after = Live::from(&cold, last).await;
        cold.runs_again().await;
        after.run_end().await;
        after.told_rows(&[]);
        let mut whole = Live::of(&cold).await;
        whole.run_end().await;
        whole.told_rows(&[&first, &repeat, &held]);
        cold.shows_rows("after another run", &all).await;
        assert!(cold.registry.stop_and_seal().await);
    }
    assert_eq!(script.sent_key("same"), first_key, "nothing was sent again");
    assert!(next.registry.stop_and_seal().await);
    assert!(side.registry.stop_and_seal().await);
}
