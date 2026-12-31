use super::*;
use crate::placement::{entry_facts, lifetime_tag_high};
use crate::record::{DeliveredMessage, Delivery, EntryFacts, QueuedSend, Steer, SteerPlace};

cipher_tests!(
    messages_that_lost_their_facts_are_served_and_numbered,
    a_waiting_call_that_lost_its_facts_is_answered,
    a_message_that_lost_its_facts_keeps_the_id_its_sends_receipt_names,
);

fn started(run: &str, contract: bool) -> Record {
    let Record::RunStart(mut started) = start(run) else {
        unreachable!("`start` builds a run start");
    };
    started.compaction_plan_version = contract.then_some(1);
    started.send_id = Some(format!("send {run}"));
    Record::RunStart(started)
}

fn facts(of: &Record, ordinal: u64, run: &str, tag_base: u64) -> Record {
    let mid = format!("m{}", ordinal - 1);
    let mut facts = entry_facts(of, ordinal, mid, Some(ordinal), tag_base, false);
    facts.run_id = Some(run.into());
    Record::EntryFacts(facts.into())
}

fn timed(record: Record, at: u64) -> Record {
    let Record::Input(mut input) = record else {
        unreachable!("only inputs are timed");
    };
    input.written_at_ms = Some(at);
    Record::Input(input)
}

/// Appends `records` to `session` as one batch that no sync confirms. Returns where the record at
/// `at` begins, measured in a copy of `backend` that takes only the records before it.
async fn append_and_place(
    backend: &MemoryBackend,
    session: &mut Session<&MemoryBackend>,
    records: &[Record],
    at: usize,
    cipher: Cipher,
) -> u64 {
    let copy = backend.snapshot();
    let mut measured = Session::load(&copy, addr(), &triple(), &deployment(cipher))
        .await
        .unwrap();
    let before = measured.open_log().1;
    measured.append(&records[..at], false).await.unwrap();
    let length = measured.open_log().1 - before;
    let end = session.open_log().1;
    session.append(records, false).await.unwrap();
    end + length
}

fn served(session: &Session<&MemoryBackend>) -> Vec<std::sync::Arc<EntryFacts>> {
    let entries = block_on(session.entries(1, usize::MAX)).unwrap();
    entries
        .into_iter()
        .map(|entry| entry.state.facts.expect("every message has its facts"))
        .collect()
}

/// Two messages of one send, whose facts follow both. The damage takes the first facts, alone or
/// with the second. The session opens again, serves both messages and the notice, each under its
/// own id and number, and takes the next run. Without the facts, the notice couldn't be numbered
/// on the compaction contract, so the repair failed at each open.
fn messages_that_lost_their_facts_are_served_and_numbered(cipher: Cipher) {
    for contract in [false, true] {
        for both in [false, true] {
            let context = format!("contract {contract}, both {both}");
            let backend = MemoryBackend::default();
            let at = block_on(async {
                let mut session =
                    Session::create(&backend, addr(), triple(), &deployment(cipher), false)
                        .await
                        .unwrap();
                let asked = timed(input("a", "ask a"), 1);
                let answered = assistant("a", 1, vec![text("answer a")]);
                let run = [
                    started("a", contract),
                    asked.clone(),
                    facts(&asked, 1, "a", 0),
                    answered.clone(),
                    facts(&answered, 2, "a", 1),
                    end("a"),
                ];
                session.append(&run, true).await.unwrap();
                let (one, two) = (timed(input("b", "one"), 3), timed(input("b", "two"), 4));
                let mut run = vec![
                    started("b", contract),
                    one.clone(),
                    two.clone(),
                    facts(&one, 3, "b", 2),
                ];
                if !both {
                    run.push(facts(&two, 4, "b", 3));
                }
                append_and_place(&backend, &mut session, &run, 3, cipher).await
            });
            damage(&backend, at + 60, cipher);
            let Recovery::Recovered(recovered) = recover(&backend, 1_000, cipher).unwrap() else {
                panic!("{context}: nothing recovered");
            };
            assert_eq!(recovered.interrupted_runs, ["b"], "{context}");
            let mut session = load(&backend, cipher).unwrap();
            let window = texts(&session.conversation.held_messages().unwrap());
            assert_eq!(&window[..4], ["ask a", "answer a", "one", "two"]);
            assert!(window[4].starts_with("Storage damage removed records"));
            let facts = served(&session);
            assert_eq!(facts.len(), 5, "{context}");
            for kept in &facts[2..4] {
                assert_eq!(kept.run_id.as_deref(), Some("b"), "{context}");
                assert!(!kept.native, "{context}: a person wrote it");
                assert_eq!(kept.written_at_ms, Some(kept.ordinal), "{context}");
            }
            assert_eq!(facts[2].send_id.as_deref(), Some("send b"), "{context}");
            assert_eq!(facts[3].mid == "m3", !both, "the stored facts are used");
            for facts in &facts {
                let found = block_on(session.find_message(&facts.mid)).unwrap();
                assert_eq!(found, Some(facts.ordinal), "{context}: {}", facts.mid);
            }
            if contract {
                let numbers: Vec<u64> = facts.iter().map(|facts| facts.tag_base).collect();
                assert_eq!(numbers, [0, 1, 2, 3, 4], "{context}");
                let high = lifetime_tag_high(&session.conversation, &session.operations);
                assert_eq!(high, Ok(5), "{context}");
            }
            let next = [started("c", contract), input("c", "ask c")];
            block_on(session.append(&next, true)).unwrap();
            block_on(session.close()).unwrap();
            assert_eq!(load(&backend, cipher).unwrap().conversation.placed, 6);
        }
    }
}

/// The damage takes the facts of a message that calls a tool, before the call was sent. The
/// message gets the id its step announced, and its call the result that it may not have run.
fn a_waiting_call_that_lost_its_facts_is_answered(cipher: Cipher) {
    let backend = MemoryBackend::default();
    let at = block_on(async {
        let mut session = Session::create(&backend, addr(), triple(), &deployment(cipher), false)
            .await
            .unwrap();
        let asked = timed(input("a", "ask a"), 1);
        let Record::StepStart(mut first) = step("a", 1) else {
            unreachable!("`step` builds a step's start");
        };
        first.mid = Some("announced".into());
        let run = [
            started("a", true),
            asked.clone(),
            facts(&asked, 1, "a", 0),
            Record::StepStart(first),
        ];
        session.append(&run, true).await.unwrap();
        let answered = assistant("a", 1, vec![call("c1")]);
        let mut lost = entry_facts(&answered, 2, "announced".into(), Some(2), 1, false);
        lost.run_id = Some("a".into());
        let reply = [answered, Record::EntryFacts(lost.into())];
        append_and_place(&backend, &mut session, &reply, 1, cipher).await
    });
    damage(&backend, at + 60, cipher);
    recover(&backend, 1_000, cipher).unwrap();
    let session = load(&backend, cipher).unwrap();
    assert!(session.conversation.open_tool_turn().is_none());
    let facts = served(&session);
    assert_eq!(
        facts.len(),
        4,
        "the question, the call, its result, the notice"
    );
    assert_eq!(facts[1].mid, "announced");
    assert!(facts[1].native);
    let numbers: Vec<u64> = facts.iter().map(|facts| facts.tag_base).collect();
    assert_eq!(numbers, [0, 1, 2, 2]);
}

/// A send that arrives while a turn runs is placed when the next step starts: `text` as the
/// message it became, accepted by the record at `receipt`.
fn sent(text: &str, placement: Placement, receipt: u64) -> Record {
    let Record::Input(mut placed) = timed(input("a", text), 3) else {
        unreachable!("`timed` returns an input");
    };
    placed.placement = placement;
    placed.receipt_seq = Some(receipt);
    Record::Input(placed)
}

fn queued(submission: &str, send_id: Option<&str>) -> Record {
    Record::QueuedSend(QueuedSend {
        wait_for_account: None,
        replaces_send_id: None,
        refuse_spend_limit: None,
        submission_id: submission.into(),
        send_id: send_id.map(Into::into),
        input: Vec::new(),
        setup: Vec::new(),
        written_at_ms: None,
        ts_ms: None,
        request: None,
        receipt: None,
        delivery: None,
        media: Vec::new(),
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
    })
}

fn delivered(submission: &str, mode: &str, mid: &str) -> Record {
    let Record::Input(message) = input("a", submission) else {
        unreachable!("`input` builds an input");
    };
    Record::Delivery(Delivery {
        submission_id: submission.into(),
        run_id: "a".into(),
        mode: mode.into(),
        input: vec![(*message.message).clone()],
        tool_call_id: None,
        appended_text: None,
        written_at_ms: Some(3),
        tags_v1: None,
        input_listed: Some(true),
        message: Some(DeliveredMessage {
            mid: Some(mid.into()),
            call_key: None,
        }),
    })
}

/// A step's start places a steer of two messages, a queued message and a turn-scoped system
/// message, and the damage takes the facts of all four. The first message of each send gets the
/// id its receipt names, so a client still finds it, and every message its send's id. The steer's
/// second message, which no receipt names, gets an id of its own.
fn a_message_that_lost_its_facts_keeps_the_id_its_sends_receipt_names(cipher: Cipher) {
    for contract in [false, true] {
        let context = format!("contract {contract}");
        let backend = MemoryBackend::default();
        let (at, mids) = block_on(async {
            let mut session =
                Session::create(&backend, addr(), triple(), &deployment(cipher), false)
                    .await
                    .unwrap();
            let asked = timed(input("a", "ask a"), 1);
            let answered = assistant("a", 1, vec![text("answer a")]);
            let run = [
                started("a", contract),
                asked.clone(),
                facts(&asked, 1, "a", 0),
                step("a", 1),
                answered.clone(),
                facts(&answered, 2, "a", 1),
            ];
            session.append(&run, true).await.unwrap();
            let steer = Record::Steer(Steer {
                input: Vec::new(),
                written_at_ms: Some(3),
                tags_v1: None,
                receipt: Some(serde_json::json!({"send_id": "send steer"}).into()),
                media: Vec::new(),
                message_marks: None,
                named_speaker: None,
                kept_notice: None,
            });
            let accepted = [
                steer,
                queued("sub-1", Some("send 1")),
                queued("sub-2", None),
            ];
            let steer = session.append(&accepted, true).await.unwrap();

            // The boundary's records, and the seqs of the facts that follow them.
            let first = session.next_seq();
            let mids = [7, 9, 10].map(|place| session.message_id(place));
            let Record::StepStart(mut next) = step("a", 2) else {
                unreachable!("`step` builds a step's start");
            };
            next.steers = vec![SteerPlace {
                seq: steer,
                mid: Some(mids[0].clone()),
            }];
            let one = sent("one", Placement::Steer, steer);
            let boundary = [
                delivered("sub-1", "steer", &mids[1]),
                delivered("sub-2", "turn_system", &mids[2]),
                one.clone(),
                sent("two", Placement::Steer, steer),
                sent("queued", Placement::Delivered, first),
                sent("system", Placement::DeliveredTurnSystem, first + 1),
                Record::StepStart(next),
                facts(&one, 3, "a", 2),
            ];
            let at = append_and_place(&backend, &mut session, &boundary, 7, cipher).await;
            (at, mids)
        });
        damage(&backend, at + 60, cipher);
        let Recovery::Recovered(_) = recover(&backend, 1_000, cipher).unwrap() else {
            panic!("{context}: nothing recovered");
        };
        let session = load(&backend, cipher).unwrap();
        let window = texts(&session.conversation.held_messages().unwrap());
        assert_eq!(&window[2..6], ["one", "two", "queued", "system"]);
        let facts = served(&session);
        assert_eq!(facts.len(), 7, "{context}: the notice follows");
        let named = [&facts[2].mid, &facts[4].mid, &facts[5].mid];
        assert_eq!(named, [&mids[0], &mids[1], &mids[2]], "{context}");
        let sends: Vec<_> = facts[2..6].iter().map(|f| f.send_id.as_deref()).collect();
        let steer = Some("send steer");
        assert_eq!(sends, [steer, steer, Some("send 1"), Some("sub-2")]);
        for facts in &facts {
            let found = block_on(session.find_message(&facts.mid)).unwrap();
            assert_eq!(found, Some(facts.ordinal), "{context}: {}", facts.mid);
        }
    }
}
