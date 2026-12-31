//! A whole session compared with the same script run by broca at commit `debfa389d`, the last
//! one that stored no ends: what it stores, serves and sends besides the ends is the same.
//!
//! The pins were recorded there, by this file. To record them again, check out that commit's
//! crates; put over them, from here, `subscribe_tests.rs`, `differential/held.rs`,
//! `held/intake.rs`, `held/call_outcomes.rs` with every module declaration but `one_barrier` and
//! `unchanged` taken out, and those two modules; and run the test with `BROCA_UPDATE_GOLDEN=1`.
//! Pins recorded from a later commit would compare it with itself.

use super::super::super::super::tests::idle;
use super::one_barrier::{step_count, Direct};
use super::*;
use crate::actor::LineageCmd;
use crate::store_reads::{PageRequest, StoreReadOutcome, StoreReadReply, StoreReadRequest};
use broca_test_support::pins::Text;
use cortexkit_role_llm_runner::tool_result_limit::ResultCut;
use tokio::sync::oneshot;

/// The note a provider sends while the step runs. It is delivered as the step's batch closes,
/// on the last of its results, which is the one of the call `noted`.
pub(super) const NOTE: &str = "a note for the model";

/// A step with a call whose result was cut at intake, one the policy refuses, one that fails,
/// one whose answer is lost and one whose result a note is delivered on, all sent or refused,
/// with [`NOTE`] waiting. No call answers until the test lets it.
pub(super) async fn step(hold_batch: bool) -> Direct {
    let gated = ["slow", "clipped", "failed", "lost", "noted"];
    let mut script = Script::new(
        &[
            ("slow", Answer::Text("done slowly")),
            (
                "clipped",
                Answer::Cut("kept".into(), ResultCut::new(2, 5_000)),
            ),
            ("failed", Answer::Error(ToolOutput::error("no voice"))),
            ("lost", Answer::Lost),
            ("noted", Answer::Text("quick")),
        ],
        &gated,
    );
    if hold_batch {
        script.close = Some(Default::default());
    }
    let run = Direct::run(
        script,
        &[
            ("slow", "read"),
            ("clipped", "read"),
            ("forbidden", "forbidden"),
            ("failed", "say"),
            ("lost", "read"),
            ("noted", "read"),
        ],
        step_count(9),
        None,
    )
    .await;
    run.script().all_sent(&gated).await;

    let mut note = request(NOTE);
    note.tools = None;
    note.policy_allowed = Default::default();
    note.principal = Some(broca_protocol::BindPrincipal::Reserved {
        module_id: "tools".into(),
    });
    let (reply, answer) = oneshot::channel();
    run.commands
        .send(LineageCmd::Send {
            send: crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId("note".into())),
                request: Box::new(run.commands.caller().shape("note", &SendKey::Minted, note)),
                kind: RunKind::FreshOrResume,
                key: SendKey::Minted,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: None,
                order: Some(Box::new(
                    serde_json::from_value(json!({"modes": ["tool_result"]})).unwrap(),
                )),
            },
            reply,
        })
        .unwrap();
    let sent = answer.await.unwrap();
    assert!(matches!(sent, SendOutcome::Pending { .. }), "{sent:?}");
    run
}

/// The members of a call's `tool_times` item that tell its end.
const END: [&str; 4] = ["finished_at", "outcome", "output_bytes", "unanswered"];

/// Everything the reads tell of a session at one moment.
#[derive(Debug)]
pub(super) struct Told {
    /// A `session.read` page asked for nothing more.
    pub(super) plain: Value,
    /// The same page with its display facts.
    pub(super) opted: Value,
    /// Each message's content digest and the digest of each of its parts.
    pub(super) digests: Vec<Value>,
    pub(super) head: Value,
}

impl Told {
    pub(super) async fn by(run: &Direct) -> Self {
        let mut plain = Direct::opted();
        plain.include_display_facts = false;
        let mut pages = Vec::new();
        for request in [plain, Direct::opted()] {
            let request = StoreReadRequest::Page(PageRequest::of(&request));
            let StoreReadOutcome::Served(reply) = run.reads(request).await else {
                panic!("the open actor answers from memory");
            };
            let StoreReadReply::Page(Ok(page)) = *reply else {
                panic!("a page answers a page");
            };
            pages.push(page.response);
        }
        let digests = pages[0]
            .messages
            .clone()
            .into_iter()
            .map(|mut message| {
                message.describe().unwrap();
                let message = serde_json::to_value(message).unwrap();
                assert!(message["digest"].is_string() && message["part_digests"].is_array());
                json!([message["digest"], message["part_digests"]])
            })
            .collect();
        Self {
            plain: serde_json::to_value(&pages[0]).unwrap(),
            opted: serde_json::to_value(&pages[1]).unwrap(),
            digests,
            head: serde_json::to_value(run.head().await).unwrap(),
        }
    }

    /// What an end must leave as it was: all of it but the ends themselves, whether a call is
    /// still unanswered (which every page says of it, as it did before ends were stored), when
    /// the head says the session last changed, and where a reader of the live stream resumes.
    pub(super) fn besides_ends(&self) -> Value {
        let mut told = json!({
            "plain": self.plain, "opted": self.opted, "digests": self.digests,
            "head": self.head,
        });
        for page in ["plain", "opted", "head"] {
            told[page].as_object_mut().unwrap().remove("head").unwrap();
        }
        let head = told["head"].as_object_mut().unwrap();
        head.remove("updated_at").unwrap();
        for page in ["plain", "opted"] {
            for message in told[page]["messages"].as_array_mut().unwrap() {
                for call in message["tool_calls"].as_array_mut().into_iter().flatten() {
                    call.as_object_mut()
                        .unwrap()
                        .remove("indeterminate")
                        .unwrap();
                }
            }
        }
        for message in told["opted"]["messages"].as_array_mut().unwrap() {
            for call in message["tool_times"].as_array_mut().into_iter().flatten() {
                for member in END {
                    call.as_object_mut().unwrap().remove(member);
                }
            }
        }
        told
    }

    /// The ends of the step's calls, by position: each finish time past `T`, outcome and size.
    pub(super) fn ends(&self) -> Vec<Option<(u64, String, u64)>> {
        let messages = self.opted["messages"].as_array().unwrap();
        let step = messages
            .iter()
            .find(|message| message["tool_times"].is_array())
            .unwrap();
        let calls = step["tool_times"].as_array().unwrap();
        calls
            .iter()
            .map(|call| {
                let (seen, _) = Seen::of(call);
                seen.end
                    .map(|(at, outcome, bytes)| (at - T, outcome, bytes))
            })
            .collect()
    }

    pub(super) fn updated(&self) -> u64 {
        self.head["updated_at"].as_u64().unwrap() - T
    }

    /// Where a reader of the page resumes the live stream from.
    pub(super) fn cursor(&self) -> (u64, u64) {
        let at = |member: &str| self.plain["head"][member].as_u64().unwrap();
        (at("wal_seq"), at("sub_index"))
    }
}

/// The ids a session mints for itself, each with the name a comparison shows it under. No other
/// value is replaced.
struct Minted(Vec<(String, String)>);

impl Minted {
    /// The random ids of `session`: its incarnation; the generation of its writer, which starts
    /// the id of every message and the key of a call that was never sent; and the id that starts
    /// the key of every call that was sent. `sent` is one such key.
    fn of(session: &Session<&'static MemoryBackend>, sent: &str) -> Self {
        let (keys, position) = sent
            .split_once(':')
            .expect("a sent call's key has two parts");
        // Check the ordinary call key before masking its session ID. Keep each intent's
        // position in the transcript comparison.
        assert_eq!(
            keys,
            broca_session_store::codec::hex(&session.head().session_id.0)
        );
        assert!(position.parse::<u64>().is_ok(), "ordinary call key: {sent}");
        Self(vec![
            (format!("{keys}:"), "<sent calls>:".into()),
            (
                broca_session_store::codec::hex(&session.head().incarnation.0),
                "<incarnation>".into(),
            ),
            (session.message_id_prefix(), "<generation>".into()),
        ])
    }

    fn named(&self, value: &Value) -> Text {
        let mut text = serde_json::to_string_pretty(value).unwrap();
        for (id, name) in &self.0 {
            text = text.replace(id, name);
        }
        Text(text)
    }
}

/// The same scripted session, run to its end, stores the same records in the same order, tells
/// the live stream the same units at the same cursors, groups the same results, and sends the
/// same next model request as broca did before it stored ends.
#[tokio::test]
async fn a_session_matches_one_from_before_ends_were_stored() {
    let mut run = step(false).await;
    let mut live = run.live();
    live.ends(1).await;
    let mut told = vec![Told::by(&run).await];
    for (count, id) in ["clipped", "noted", "failed", "lost", "slow"]
        .into_iter()
        .enumerate()
    {
        run.script().at(10 * (count as u64 + 1));
        run.script().let_answer(id);
        live.ends(count + 2).await;
        // The step closes on its own once its last call ends.
        if id != "slow" {
            told.push(Told::by(&run).await);
        }
    }
    live.run_end().await;
    idle(&run.commands).await;
    let ended = Told::by(&run).await;
    let session = run.stops().await;
    let minted = Minted::of(&session, &run.script().sent_key("slow"));

    let names: std::collections::BTreeMap<u64, &str> = session
        .records_from(0)
        .await
        .unwrap()
        .iter()
        .map(|(seq, record)| (*seq, record.name()))
        .collect();
    let order: Vec<_> = names
        .iter()
        .map(|(seq, name)| format!("{seq} {name}"))
        .collect();
    broca_test_support::pin!("the records, in order", Text(order.join("\n")));

    for unit in &live.units {
        // What an end tells grew with the stored facts, so only whose it is can be compared.
        let event = match &unit.2 {
            Some(LiveEvent::ToolFinished(end)) => json!({"tool_finished": end.tool_call_id}),
            event => json!(event),
        };
        let at = unit.0;
        broca_test_support::pin!(
            "a unit of the live stream",
            minted.named(&json!({
                "at": [at.wal_seq, at.sub_index],
                "record": names.get(&at.wal_seq),
                "unit": unit.1,
                "event": event,
            }))
        );
    }

    for told in &told {
        let messages = told.plain["messages"].as_array().unwrap();
        let calls = &messages.last().unwrap()["tool_calls"];
        broca_test_support::pin!("the step's calls, as they end", minted.named(calls));
    }
    let grouped = ended.opted["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["message"]["role"] == "tool")
        .expect("the results are grouped");
    assert!(grouped.to_string().contains(NOTE));
    let mut opted = ended.opted.clone();
    for (message, digests) in opted["messages"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .zip(&ended.digests)
    {
        let mut times = message["tool_times"].take();
        broca_test_support::pin!("a message, read", minted.named(message));
        broca_test_support::pin!("its digests", minted.named(digests));
        for call in times.as_array_mut().into_iter().flatten() {
            // Older reads had no outcome and no size, and no finish time for a call with no
            // answer.
            let time = call.as_object_mut().unwrap();
            time.remove("outcome");
            time.remove("output_bytes");
            if time.contains_key("unanswered") {
                time.remove("finished_at");
            }
            broca_test_support::pin!("a call it made", minted.named(call));
        }
    }
    let mut head = ended.head.clone();
    for moves in ["updated_at", "head"] {
        head.as_object_mut().unwrap().remove(moves).unwrap();
    }
    broca_test_support::pin!("the head", minted.named(&head));

    let requests = run.executor.provider.inner.calls();
    assert_eq!(requests.len(), 2);
    let mut next = serde_json::to_value(&requests[1]).unwrap();
    let prompt = next["prompt"].take();
    broca_test_support::pin!("the next model request", minted.named(&next));
    for message in prompt.as_array().unwrap() {
        broca_test_support::pin!("a message it sends", minted.named(message));
    }
    broca_test_support::pins_checked!();
}
