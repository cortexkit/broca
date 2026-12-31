//! An import into the session in which a chat goes on. It takes what a request to a model needs
//! and what a chat that ran here before brings back, and a sealed part takes neither.

use super::imports::{end, ids, import, receipt, start, Import, ROWS};
use super::*;
use crate::head::SessionBeginning;
use crate::record::{Notice, ResultAppend};
use crate::session::{Carry, NewInputMedia, PageDirection, SealedPart};

cipher_tests!(
    a_chat_that_goes_on_takes_a_text_delivered_with_a_result,
    a_chat_that_came_back_keeps_the_ids_this_store_minted,
    an_own_message_is_found_beside_an_id_with_its_number,
    a_row_the_import_adds_has_an_id_the_session_mints,
    a_chat_goes_on_with_no_message_in_use,
    a_receipt_can_follow_the_rows,
    numbers_given_to_messages_that_are_gone_stay_taken,
    facts_are_read_back_without_the_messages,
    a_joined_message_must_be_one_of_its_own_sends,
);

const FIRST: u64 = START.first_ordinal;

/// The empty replacement of a session in which a chat goes on after message 900.
async fn staged(backend: &MemoryBackend, cipher: Cipher) -> Session<&MemoryBackend> {
    let live = MemoryBackend::default();
    let session = Session::create(&live, addr(), triple(), &deployment(cipher), false)
        .await
        .unwrap();
    let beginning = SessionBeginning {
        start: START,
        earlier: Vec::new(),
    };
    session
        .stage_replacement(backend, 7, Some(beginning))
        .await
        .unwrap()
}

/// Imports into a session that goes on, and into a sealed part that starts at the same message.
async fn both(cipher: Cipher, one: &Import) -> [Result<(), String>; 2] {
    let (going, part) = (MemoryBackend::default(), MemoryBackend::default());
    let mut going = staged(&going, cipher).await;
    let mut part = try_create(&part, cipher, START).await.unwrap();
    let mut answers = Vec::new();
    for session in [&mut going, &mut part] {
        let written = super::imports::write(session, one, ids(&[one])).await;
        answers.push(written.map_err(|error| format!("{error:?}")));
    }
    answers.try_into().unwrap()
}

fn delivered(run: &str, call: &str) -> Record {
    Record::ResultAppend(ResultAppend {
        run_id: run.into(),
        tool_call_id: broca_protocol::ToolCallId(call.into()),
        text: "\n\na reminder".into(),
        notice: Some(Notice {
            sender: "example-module".into(),
            template: None,
            answer_check: None,
        }),
        written_at_ms: None,
        send_id: Some("s-1".into()),
        ride: None,
    })
}

fn a_chat_that_goes_on_takes_a_text_delivered_with_a_result(cipher: Cipher) {
    block_on(async {
        // The records are the start, then an input and its facts for each row. The result is
        // in the third row, whose input is the sixth record.
        let mut one = import("one", FIRST);
        one.records.insert(6, delivered("one", "c1"));
        let [going, part] = both(cipher, &one).await;
        assert_eq!(going, Ok(()));
        assert!(part.unwrap_err().contains("isn't imported history"));

        let backend = MemoryBackend::default();
        let mut session = staged(&backend, cipher).await;
        super::imports::write(&mut session, &one, ids(&[&one]))
            .await
            .unwrap();
        session.close().await.unwrap();
        let session = load(&backend, cipher).await.unwrap();
        let entries = session.entries(FIRST, 10).await.unwrap();
        assert_eq!(entries.len() as u64, ROWS);
        assert_eq!(entries[1].state.delivered.len(), 1);
        assert_eq!(entries[1].state.delivered[0].text, "\n\na reminder");
        assert_eq!(
            *entries[2].message, one.messages[2],
            "the result is as it was"
        );

        for (at, record) in [
            (6, delivered("one", "c2")),
            (6, delivered("other", "c1")),
            (2, delivered("one", "c1")),
        ] {
            let mut wrong = import("one", FIRST);
            wrong.records.insert(at, record);
            let [going, _] = both(cipher, &wrong).await;
            let refused = going.unwrap_err();
            assert!(refused.contains("doesn't follow the row with its call's result"));
        }
    });
}

/// Names row `at` of `one` anew, on the row and in the map.
fn rename(one: &mut Import, at: usize, mid: &str) {
    let Record::EntryFacts(facts) = &mut one.records[2 + 2 * at] else {
        panic!("a row's facts");
    };
    std::sync::Arc::make_mut(facts).mid = mid.into();
    one.ids[at].0 = mid.into();
}

const MINTED: &str = "g0123456789abcdef.7";

fn a_chat_that_came_back_keeps_the_ids_this_store_minted(cipher: Cipher) {
    block_on(async {
        let mut one = import("one", FIRST);
        rename(&mut one, 0, MINTED);
        // This one would point at message 903, if it said where its message is.
        rename(&mut one, 1, "m902");
        rename(&mut one, 3, "gfeed.902");
        let [going, part] = both(cipher, &one).await;
        assert_eq!(going, Ok(()));
        assert!(part.unwrap_err().contains("has a form reserved"));

        let backend = MemoryBackend::default();
        let mut session = staged(&backend, cipher).await;
        super::imports::write(&mut session, &one, ids(&[&one]))
            .await
            .unwrap();
        super::imports::reads(&session, cipher, &[&one]).await;
        assert_eq!(
            session.find_message("g0123456789abcdef.8").await.unwrap(),
            None
        );
        assert_eq!(session.find_message("m903").await.unwrap(), None);
        // A run of its own ends the turn, so that the imported messages can be sealed.
        let next = FIRST + ROWS;
        let run = [
            of_run(start("r1"), "r1"),
            of_run(input(vec![text("and now?")]), "r1"),
            facts(next, session.message_id(2), 190, None),
            end("r1"),
        ];
        session.append(&run, true).await.unwrap();
        session
            .seal_at_entry(next, &Carry::default(), 1)
            .await
            .unwrap()
            .unwrap();
        for (mid, ordinal) in &one.ids {
            let found = session.find_message(mid).await.unwrap();
            assert_eq!(found, Some(*ordinal), "{mid}");
        }

        let named = session.sealed_part().await.unwrap().unwrap();
        let part = SealedPart::open(&backend, &deployment(cipher), &named)
            .await
            .unwrap();
        for (mid, ordinal) in &one.ids {
            let entry = part.entry_by_mid(mid).await.unwrap().unwrap();
            assert_eq!(entry.ordinal, *ordinal, "{mid}");
        }
        assert_eq!(part.entry_by_mid("m903").await.unwrap(), None);
    });
}

fn of_run(mut record: Record, run: &str) -> Record {
    match &mut record {
        Record::RunStart(start) => start.seeded = None,
        Record::Input(input) => input.run_id = run.into(),
        Record::Assistant(assistant) => assistant.run_id = run.into(),
        _ => {}
    }
    record
}

fn an_own_message_is_found_beside_an_id_with_its_number(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = staged(&backend, cipher).await;
        // The import takes the numbers up to that of its last record, and the run after it ends
        // with an answer whose id names the record that starts its step.
        let mut one = import("one", FIRST);
        let step = session.next_seq() + one.records.len() as u64 + 3;
        rename(&mut one, 0, &format!("gfeedfeedfeedfeed.{step}"));
        super::imports::write(&mut session, &one, ids(&[&one]))
            .await
            .unwrap();
        let next = FIRST + ROWS;
        let asked = session.message_id(2);
        let answered = session.message_id(3);
        assert!(answered.ends_with(&format!(".{step}")));
        let mut answer = facts(next + 1, answered.clone(), 200, None);
        if let Record::EntryFacts(facts) = &mut answer {
            std::sync::Arc::make_mut(facts).run_id = Some("r1".into());
        }
        session
            .append(
                &[
                    of_run(start("r1"), "r1"),
                    of_run(input(vec![text("and now?")]), "r1"),
                    facts(next, asked.clone(), 190, None),
                    Record::StepStart(crate::record::StepStart {
                        run_id: "r1".into(),
                        answer_check: None,
                        step_id: 1,
                        mid: Some(answered.clone()),
                        started_at_ms: None,
                        account_ref: None,
                        steers: Vec::new(),
                    }),
                    of_run(assistant(vec![text("done")]), "r1"),
                    answer,
                    end("r1"),
                ],
                true,
            )
            .await
            .unwrap();
        for (mid, ordinal) in [
            (&asked, next),
            (&answered, next + 1),
            (&one.ids[0].0, FIRST),
        ] {
            assert_eq!(
                session.find_message(mid).await.unwrap(),
                Some(ordinal),
                "{mid}"
            );
        }
    });
}

fn a_row_the_import_adds_has_an_id_the_session_mints(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = staged(&backend, cipher).await;
        let mut one = import("one", FIRST);
        let mid = session.message_id(6);
        rename(&mut one, 2, &mid);
        let map = |one: &Import| {
            let mut ids = one.ids.clone();
            ids.remove(2);
            ids
        };
        // Its id has to name its own record, and the map can't name such an id: it would name
        // whichever message takes that record.
        let mut wrong = one.clone();
        rename(&mut wrong, 2, &session.message_id(7));
        let refused = super::imports::write(&mut session, &wrong, map(&wrong)).await;
        assert!(
            format!("{refused:?}").contains("doesn't give"),
            "{refused:?}"
        );
        let refused = super::imports::write(&mut session, &one, one.ids.clone()).await;
        assert!(format!("{refused:?}").contains("this session mints itself"));
        super::imports::write(&mut session, &one, map(&one))
            .await
            .unwrap();
        super::imports::reads(&session, cipher, &[&one]).await;
    });
}

fn a_chat_goes_on_with_no_message_in_use(cipher: Cipher) {
    block_on(async {
        let none = Import {
            records: vec![start("one"), end("one")],
            media: Vec::<NewInputMedia>::new(),
            ids: Vec::new(),
            messages: Vec::new(),
        };
        let [going, part] = both(cipher, &none).await;
        assert_eq!(going, Ok(()));
        assert!(part.unwrap_err().contains("placed nothing"));
    });
}

fn a_receipt_can_follow_the_rows(cipher: Cipher) {
    block_on(async {
        let one = import("one", FIRST);
        let backend = MemoryBackend::default();
        let mut session = staged(&backend, cipher).await;
        assert!(session
            .store_import_receipt(&receipt(), None)
            .await
            .is_err());
        let prepared = session
            .prepare_import_without_receipt(&one.records, one.media.clone(), ids(&[&one]))
            .await
            .unwrap();
        let (first, rest) = prepared.records.split_at(3);
        session.append_import_batch(&prepared, first).await.unwrap();
        assert!(session
            .store_import_receipt(&receipt(), None)
            .await
            .is_err());
        session.append_import_batch(&prepared, rest).await.unwrap();
        assert!(session.import_receipt().await.is_err());
        session
            .store_import_receipt(&receipt(), None)
            .await
            .unwrap();
        session.close().await.unwrap();
        let session = load(&backend, cipher).await.unwrap();
        assert_eq!(session.import_receipt().await.unwrap(), Some(receipt()));
        super::imports::reads(&session, cipher, &[&one]).await;
    });
}

fn facts_are_read_back_without_the_messages(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = staged(&backend, cipher).await;
        // Messages of several blocks, sealed in two segments.
        for n in 0..12u64 {
            let run = format!("run-{n}");
            let ordinal = FIRST + n;
            let placed = facts(ordinal, session.message_id(2), 100 + 10 * n, None);
            let said = text(&format!("ask {n} {}", "x".repeat(9_000)));
            let records = [
                of_run(start(&run), &run),
                of_run(input(vec![said]), &run),
                placed,
                end(&run),
            ];
            session.append(&records, true).await.unwrap();
            if [5, 10].contains(&n) {
                let sealed = session.seal_at_entry(ordinal, &Carry::default(), 1).await;
                sealed.unwrap().unwrap();
            }
        }
        let named = session.sealed_part().await.unwrap().unwrap();
        let last = named.through.ordinal;
        assert_eq!(last, FIRST + 9);
        let part = SealedPart::open(&backend, &deployment(cipher), &named)
            .await
            .unwrap();
        let all = part.entries(FIRST, PageDirection::Forward, 100).await;
        let all: Vec<_> = all
            .unwrap()
            .into_iter()
            .map(|entry| entry.state.facts.unwrap())
            .collect();
        assert_eq!(all.len(), 10);
        for (from, limit, wanted) in [
            (last, 100, 0..10),
            (u64::MAX - 1, 3, 7..10),
            (FIRST + 6, 4, 3..7),
            (FIRST, 5, 0..1),
            (FIRST - 1, 5, 0..0),
            (last, 0, 0..0),
        ] {
            let read = part.facts_back(from, limit).await.unwrap();
            assert_eq!(read, all[wanted], "{from} {limit}");
        }
    });
}

/// A message that says it is a send which its list doesn't have is refused before anything is
/// written. The same message with a send of the list is taken.
fn a_joined_message_must_be_one_of_its_own_sends(cipher: Cipher) {
    use super::imports::{joined, write};
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = staged(&backend, cipher).await;
        let mut other = joined("one", FIRST);
        other.facts(0).client_message_id = Some("app-3".into());
        let before = snapshot(&backend).await;
        let refused = write(&mut session, &other, ids(&[&other])).await;
        let refused = format!("{:?}", refused.unwrap_err());
        assert!(refused.contains("joined_sends: contradicts"), "{refused}");
        assert_eq!(snapshot(&backend).await, before);

        let one = joined("one", FIRST);
        write(&mut session, &one, ids(&[&one])).await.unwrap();
        super::imports::reads(&session, cipher, &[&one]).await;
    });
}

fn numbers_given_to_messages_that_are_gone_stay_taken(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = staged(&backend, cipher).await;
        let mut one = import("one", FIRST);
        let Record::RunStart(start) = &mut one.records[0] else {
            panic!("a run start");
        };
        start.run_choices = Some(serde_json::json!({
            "config": {"computed_tags": {"checkpoint": 5_000}},
        }));
        super::imports::write(&mut session, &one, ids(&[&one]))
            .await
            .unwrap();
        // The messages keep their lower numbers, and the next one counts on from the highest.
        super::imports::reads(&session, cipher, &[&one]).await;
        session.close().await.unwrap();
        let high = |session: &Session<&MemoryBackend>| {
            crate::placement::lifetime_tag_high(&session.conversation, &session.operations)
        };
        let session = load(&backend, cipher).await.unwrap();
        assert_eq!(high(&session), Ok(5_000));
        session.close().await.unwrap();

        // The first log's checkpoint has no copy. Its loss must not free the numbers.
        let log = backend.log_names(&addr())[0];
        let end = backend.log_end(&addr(), &log).await.unwrap();
        let mut bytes = backend.read_log(&addr(), &log, 0..end).await.unwrap();
        bytes[60] ^= 0x40;
        backend.set_log(&addr(), &log, bytes);
        let recovered =
            Session::recover(&backend, addr(), &triple(), &deployment(cipher), 1_000).await;
        recovered.unwrap();
        let session = load(&backend, cipher).await.unwrap();
        assert_eq!(high(&session), Ok(5_000));
    });
}
