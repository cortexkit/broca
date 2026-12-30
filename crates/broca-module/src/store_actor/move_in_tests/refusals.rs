//! What a chat isn't taken in for.

use super::*;
use crate::move_in::compare::compare;

fn text(number: u64, mid: &str) -> Entry {
    serde_json::from_value(json!({
        "source_entry": number, "source_mid": mid, "role": "user",
        "parts": [{"kind": "text", "id": "p", "text": format!("words of {mid}")}], "at_ms": 5,
        "facts": {"written_at": 5},
    }))
    .unwrap()
}

fn long_chat(border: bool) -> Vec<Entry> {
    let before = if border { BORDER } else { 0 };
    (1..=30)
        .map(|number| text(before + number, &format!("mid-{number}")))
        .collect()
}

/// What the import of `packed` ends in, asked once more after it was refused.
async fn answers(packed: Packed, request: ImportRequest, parts: Told) -> [StoreOutcome; 2] {
    let packed = Arc::new(packed);
    let mut actor = empty(None).await;
    let first = asked(&mut actor, command(&packed, request.clone(), parts.clone())).await;
    assert!(
        actor.empty() || matches!(first, StoreOutcome::MovedIn(_)),
        "a refusal leaves nothing"
    );
    let second = asked(&mut actor, command(&packed, request, parts)).await;
    [first, second]
}

/// A known closing word must not make an otherwise valid move fail. A fact the
/// receiver doesn't understand still stops the move at the offending message.
#[tokio::test]
async fn a_known_closing_word_is_accepted_but_an_unknown_fact_still_stops_the_move() {
    let reply = json!({
        "source_entry": 2, "source_mid": "answer", "role": "assistant", "at_ms": 6,
        "parts": [{"kind": "text", "id": "p", "text": "Done."}],
        "facts": {"written_at": 6, "reply_method": "say"},
    });
    for word in [None, Some(json!("sent")), Some(Value::Null)] {
        let mut answer = reply.clone();
        if let Some(word) = &word {
            answer["facts"]["turn_end_word"] = word.clone();
        }
        let entries = [text(1, "question"), serde_json::from_value(answer).unwrap()];
        let packed = Packed::of(&entries, &BTreeMap::new(), header(false));
        let request = packed.request();
        for outcome in answers(packed, request, Told::default()).await {
            assert!(matches!(outcome, StoreOutcome::MovedIn(_)), "{outcome:?}");
        }
        if word.is_none() {
            continue;
        }
        let mut packed = Packed::of(&entries, &BTreeMap::new(), header(false));
        let lines = std::str::from_utf8(&packed.bytes).unwrap();
        assert_eq!(lines.matches("\"turn_end_word\"").count(), 1);
        packed.bytes = lines
            .replace("\"turn_end_word\"", "\"unknown_stamp\"")
            .into_bytes();
        let request = packed.request();
        for outcome in answers(packed, request, Told::default()).await {
            let error = refusal(outcome);
            assert_eq!(error.code, "harness_move_package_invalid");
            assert_eq!(
                error.detail.unwrap(),
                json!({"reason": "malformed_line", "line": 3})
            );
        }
    }
}

#[tokio::test]
async fn a_page_that_isnt_what_it_says_is_read_again_and_then_refused() {
    for (fault, refused) in [
        (
            Fault::Changed {
                at: 1_000,
                times: 2,
            },
            None,
        ),
        (
            Fault::Changed {
                at: 1_000,
                times: 9,
            },
            Some("page_digest_mismatch"),
        ),
        (Fault::Short, Some("size_mismatch")),
    ] {
        let packed = Packed::of(&long_chat(true), &BTreeMap::new(), header(true));
        assert!(packed.bytes.len() > 3 * PAGE);
        *packed.fault.lock().unwrap() = Some(fault);
        let request = packed.request();
        let [first, _] = answers(packed, request, Told::default()).await;
        match refused {
            None => assert!(matches!(first, StoreOutcome::MovedIn(_)), "{first:?}"),
            Some(reason) => {
                let refusal = refusal(first);
                assert_eq!(refusal.code, "harness_move_package_invalid");
                assert_eq!(refusal.detail.unwrap()["reason"], reason);
            }
        }
    }
}

/// A source that can't be reached now refuses, retryably, and the same request then goes through.
#[tokio::test]
async fn a_page_refused_once_is_served_to_the_same_request_later() {
    let packed = Packed::of(&long_chat(false), &BTreeMap::new(), header(false));
    *packed.fault.lock().unwrap() = Some(Fault::Once);
    let request = packed.request();
    let [first, second] = answers(packed, request, Told::default()).await;
    let first = refusal(first);
    assert_eq!(first.code, "harness_move_source_unavailable");
    assert!(cortexkit_role_llm_runner::errors::is_retryable(first.code));
    assert!(matches!(second, StoreOutcome::MovedIn(_)), "{second:?}");
}

/// A model that this runner doesn't have refuses the chat for good. While the runner can't tell,
/// the same request may be asked again, and goes through once it can.
#[tokio::test]
async fn a_model_that_cannot_be_looked_up_yet_is_no_final_refusal() {
    let packed = Arc::new(Packed::of(
        &long_chat(false),
        &BTreeMap::new(),
        header(false),
    ));
    let mut actor = empty(None).await;
    let ask = || command(&packed, packed.request(), Told::default());
    let known = actor.executor.clone();

    actor.executor = Arc::new(Unanswered(ModelFactsError::NoSuchModel("no such".into())));
    let refused = refusal(asked(&mut actor, ask()).await);
    assert_eq!(refused.code, "invalid_params");
    assert_eq!(refused.message, "no such");
    assert_eq!(refused.detail.unwrap(), json!({"field": "model"}));

    actor.executor = Arc::new(Unanswered(ModelFactsError::NotYet("in a moment".into())));
    let later = asked(&mut actor, ask()).await;
    assert!(
        matches!(&later, StoreOutcome::Transient(said) if said == "in a moment"),
        "{later:?}"
    );
    assert!(actor.empty());

    actor.executor = known;
    let taken = asked(&mut actor, ask()).await;
    assert!(matches!(taken, StoreOutcome::MovedIn(_)), "{taken:?}");
}

/// The session that a refused chat didn't get into is given back by whoever asks. A send that
/// waits in it, or a start that may be lost, makes it somebody's, though no principal is recorded.
#[tokio::test]
async fn an_empty_session_is_given_back_unless_it_may_be_somebodys() {
    use crate::actor::ReleaseOutcome;
    let anybody = || Some(crate::store_actor::import_tests::core());
    let mut actor = empty(None).await;
    let released = actor.release(anybody(), &Default::default(), None).await;
    assert!(released.is_ok(), "{released:?}");

    let mut actor = empty(None).await;
    let waiting = crate::store_actor::promote_tests::waiting();
    actor.append_own(waiting).await.unwrap();
    let refused = actor.release(anybody(), &Default::default(), None).await;
    assert!(
        matches!(refused, Err(ReleaseOutcome::Unowned)),
        "{refused:?}"
    );

    // An empty session that its records name an owner for, such as an import without a message.
    let mut actor = empty(None).await;
    let start = crate::store_output_refs::block_order_tests::start("first");
    actor.session.operations.owner.first_start = Some(start);
    assert!(actor.empty());
    let refused = actor.release(anybody(), &Default::default(), None).await;
    assert!(
        matches!(refused, Err(ReleaseOutcome::Unowned)),
        "{refused:?}"
    );

    // A repair couldn't rule out that the start of a first run was lost.
    let mut actor = empty(None).await;
    actor.session.operations.unattributed_risk = true;
    let refused = actor.release(anybody(), &Default::default(), None).await;
    assert!(
        matches!(refused, Err(ReleaseOutcome::Unowned)),
        "{refused:?}"
    );
}

#[tokio::test]
async fn a_medium_that_is_missing_refuses_the_chat() {
    let packed = samples::sample("pi", json!({"tag_floor": 0}));
    *packed.fault.lock().unwrap() = Some(Fault::NoMedia);
    let request = packed.request();
    let [first, _] = answers(packed, request, Told::default()).await;
    let first = refusal(first);
    assert_eq!(first.code, "harness_move_package_invalid");
    assert_eq!(first.detail.unwrap()["reason"], "read_failed");
}

/// Everything the first line and the request have to agree on, and to say.
#[tokio::test]
async fn a_header_that_says_something_else_refuses_the_chat() {
    let packed = |header: Value| Packed::of(&long_chat(true), &BTreeMap::new(), header);
    let with = |name: &str, value: Value| {
        let mut header = header(true);
        header[name] = value;
        header
    };
    let whole = |change: &dyn Fn(&mut ImportRequest)| {
        let packed = packed(header(true));
        let mut request = packed.request();
        change(&mut request);
        (packed, request)
    };
    let of = |header: Value| {
        let packed = packed(header);
        let request = packed.request();
        (packed, request)
    };
    let mut no_floor = packed(header(true));
    let end = no_floor
        .bytes
        .iter()
        .position(|byte| *byte == b'\n')
        .unwrap();
    no_floor.header.as_object_mut().unwrap().remove("tag_floor");
    let mut line = serde_json::to_vec(&no_floor.header).unwrap();
    line.extend_from_slice(&no_floor.bytes[end..]);
    no_floor.bytes = line;
    let no_floor = (no_floor.request(), no_floor);
    let packed_again = packed(header(true));
    let end = packed_again.bytes.iter().position(|byte| *byte == b'\n');
    let (line, rest) = packed_again.bytes.split_at(end.unwrap());
    let other = json!({"package_id": "package-2"});
    let mut another = Packed::with_header(line, rest, BTreeMap::new(), other);
    another.header["package_id"] = json!("package-1");
    let another = (another.request(), another);
    let mut later = sealed();
    later.parts[0].through.tag_checkpoint = 41;
    for ((packed, request), reason) in [
        (
            of(with("tag_floor", json!(BORDER_TAG - 1))),
            "invalid_tag_floor",
        ),
        ((no_floor.1, no_floor.0), "invalid_tag_floor"),
        // Nothing above it could be numbered.
        (
            of(with("tag_floor", json!(9_007_199_254_740_991_u64))),
            "invalid_tag_floor",
        ),
        ((another.1, another.0), "header_mismatch"),
        (
            of(with("compaction", json!({"provider": PROVIDER}))),
            "malformed_line",
        ),
        (
            of(with(
                "compaction",
                json!({"provider": "", "preset": "head"}),
            )),
            "invalid_compaction",
        ),
        (
            of(with(
                "compaction",
                json!({"provider": PROVIDER, "preset": "head", "view": {"version": 1}}),
            )),
            "invalid_compaction",
        ),
        (of(with("later", json!(1))), "malformed_line"),
        (
            of(with("format", json!("harness-move/v9"))),
            "unsupported_format",
        ),
        (whole(&|request| request.sealed = None), "sealed_mismatch"),
        (
            whole(&|request| request.sealed = Some(later.clone())),
            "sealed_mismatch",
        ),
        (
            whole(&|request| request.package.bytes -= 1),
            "size_mismatch",
        ),
        (
            whole(&|request| request.package.sha256 = "0".repeat(64)),
            "digest_mismatch",
        ),
        (
            whole(&|request| request.package.runner_module = "other".into()),
            "header_mismatch",
        ),
        (
            whole(&|request| request.package.bytes = 64 * 1024 * 1024 + 1),
            "too_large",
        ),
    ] {
        let [first, _] = answers(packed, request, Told::default()).await;
        let refusal = refusal(first);
        assert_eq!(refusal.code, "harness_move_package_invalid", "{reason}");
        assert_eq!(refusal.detail.unwrap()["reason"], reason);
    }
}

#[tokio::test]
async fn a_request_that_cant_be_meant_for_this_session_is_refused() {
    let change = |change: &dyn Fn(&mut ImportRequest)| {
        let packed = Packed::of(&long_chat(true), &BTreeMap::new(), header(true));
        let mut request = packed.request();
        change(&mut request);
        (packed, request)
    };
    for ((packed, request), code, detail) in [
        (
            change(&|r| r.to = "pi".into()),
            "harness_move_unsupported",
            json!({"harness": "pi"}),
        ),
        (
            change(&|r| r.session_name = None),
            "invalid_params",
            json!({"field": "session_name"}),
        ),
        (
            change(&|r| r.session_name = Some("other".into())),
            "invalid_params",
            json!({"field": "session_name"}),
        ),
        (
            change(&|r| r.move_id = "x".repeat(129)),
            "invalid_params",
            json!({"field": "move_id"}),
        ),
        (
            change(&|r| r.request_key.clear()),
            "invalid_params",
            json!({"field": "request_key"}),
        ),
    ] {
        let [first, _] = answers(packed, request, Told::default()).await;
        let refusal = refusal(first);
        assert_eq!((refusal.code, refusal.detail.unwrap()), (code, detail));
    }
}

/// A message id that a sealed part has already, and one that the package has twice.
#[tokio::test]
async fn an_id_that_the_chat_has_already_refuses_the_chat() {
    let told = Told {
        mids: BTreeSet::from(["mid-7".to_owned()]),
        ..Told::default()
    };
    let packed = Packed::of(&long_chat(true), &BTreeMap::new(), header(true));
    let request = packed.request();
    let [first, _] = answers(packed, request, told.clone()).await;
    let first = refusal(first);
    assert_eq!(first.code, "message_id_repeated");
    assert_eq!(first.detail.unwrap(), json!({"mid": "mid-7"}));
    let looked = told.lookups.lock().unwrap().len();
    assert!(
        looked <= 14,
        "each id is looked up once in each try: {looked}"
    );

    let mut twice = long_chat(false);
    twice[9].source_mid = "mid-3".into();
    let packed = Packed::of(&twice, &BTreeMap::new(), header(false));
    let request = packed.request();
    let [first, _] = answers(packed, request, Told::default()).await;
    let first = refusal(first);
    assert_eq!(
        (first.code, first.detail.unwrap()),
        ("message_id_repeated", json!({"mid": "mid-3"}))
    );
}

/// The key that locks a part may load later, so the same request can be asked again.
#[tokio::test]
async fn a_part_behind_an_absent_key_refuses_for_now() {
    let told = Told {
        error: Some(PartError::KeyUnavailable),
        ..Told::default()
    };
    let packed = Packed::of(&long_chat(true), &BTreeMap::new(), header(true));
    let request = packed.request();
    let [first, _] = answers(packed, request, told).await;
    let first = refusal(first);
    assert_eq!(first.code, "sealed_part_unreadable");
    let detail = first.detail.unwrap();
    assert_eq!(detail["reason"], "key_unavailable");
    assert_eq!(detail["through"]["mid"], "border");
    assert!(cortexkit_role_llm_runner::errors::is_retryable_with_detail(
        first.code,
        Some(&detail)
    ));
}

/// A chat whose stored messages don't lead back to the package isn't published, and the session
/// stays empty.
#[tokio::test]
async fn a_chat_that_differs_from_its_package_isnt_published() {
    let packed = Arc::new(samples::sample("pi", json!({"tag_floor": 0})));
    let mut actor = empty(None).await;
    let command = command(&packed, packed.request(), Told::default());
    let mut prepared = actor.prepare_move_in(&command).await.unwrap();
    let places = &mut prepared.converted.places.messages;
    let place = places.iter_mut().find(|place| place.parts.len() > 1);
    let place = place.unwrap();
    let source = place.source;
    let first = place.parts[0].block;
    place.parts[0].block = place.parts[1].block;
    place.parts[1].block = first;
    let staging = actor.import_staging.clone().unwrap();
    let staged = actor.move_in_staged(staging.as_ref(), "a", &command, prepared, "d".into());
    let (error, retire) = staged.await.unwrap_err();
    let crate::move_in::MoveInError::Refused(refused) = error else {
        panic!("{error:?}");
    };
    assert_eq!(refused.code, "harness_move_numbering_differs");
    assert_eq!(refused.detail.unwrap(), json!({"source_entry": source}));
    assert!(actor.empty() && !retire);
}

/// The comparison finds a stored message, part or result that isn't where its source says.
#[tokio::test]
async fn a_message_at_another_place_is_found_before_anybody_sees_it() {
    use crate::move_in::package;
    use crate::move_in::seed;
    use broca_neutral::BlockPlace;
    let packed = Arc::new(samples::sample("claude-code", json!({"tag_floor": 0})));
    let request = packed.request();
    let package = package::read(packed.as_ref(), &request).await.unwrap();
    let media = package::read_media(packed.as_ref(), &package)
        .await
        .unwrap();
    let start = broca_session_store::head::SessionStart {
        first_ordinal: 1,
        tag_before: 0,
    };
    let converted = seed::rows(&package, &request, start, media, None).unwrap();
    let (actor, _) = taken_in(
        samples::sample("claude-code", json!({"tag_floor": 0})),
        None,
    )
    .await;
    let stored = actor.session.entries(1, 100).await.unwrap();
    assert_eq!(compare(&package.entries, &converted, &stored), Ok(()));

    // Two results of one message exchanged.
    let carrier = converted
        .places
        .messages
        .iter()
        .position(|place| place.results.len() > 1);
    let carrier = carrier.unwrap();
    let mut wrong = converted.clone();
    let results = &mut wrong.places.messages[carrier].results;
    let one = results[0].block;
    results[0].block = results[1].block;
    results[1].block = one;
    let source = wrong.places.messages[carrier].source;
    assert_eq!(compare(&package.entries, &wrong, &stored), Err(source));

    // A part that says it became a block of another message.
    let mut wrong = converted.clone();
    let place = &mut wrong.places.messages[0];
    let source = place.source;
    place.parts[0].block = Some(BlockPlace { row: 2, block: 0 });
    assert_eq!(compare(&package.entries, &wrong, &stored), Err(source));

    // A stored message that lost a block, and one that is missing.
    let mut lost = stored.clone();
    Arc::make_mut(&mut lost[0].message).content.pop();
    assert_eq!(compare(&package.entries, &converted, &lost), Err(source));
    let last = converted.places.messages.last().unwrap().source;
    assert_eq!(
        compare(&package.entries, &converted, &stored[..stored.len() - 1]),
        Err(last)
    );
}

/// The chat's compaction provider finds what it knows of the chat by the source session's own
/// name. A list without it would be refused there, after the chat is gone from its source.
#[tokio::test]
async fn a_list_needs_the_name_of_its_source() {
    let mut header = header(true);
    header["compaction"] = json!({"provider": PROVIDER, "preset": "head"});
    header["source"] = json!({"runner_module": RUNNER, "harness": "opencode2",
        "session_ref": "source-chat", "model": {"provider": "provider", "model": "model"}});
    let packed = Arc::new(Packed::of(&[], &BTreeMap::new(), header));
    let mut actor = empty(None).await;
    let command = command(&packed, packed.request(), Told::default());
    let refused = refusal(asked(&mut actor, command).await);
    assert_eq!(refused.code, "harness_move_package_invalid");
    assert_eq!(
        refused.detail,
        Some(json!({"reason": "missing_source_session", "line": 1}))
    );
    assert!(actor.session.earlier().is_empty(), "nothing is taken in");
}

/// Serves the pages that `page` makes of a package's bytes.
struct Strange {
    bytes: Vec<u8>,
    page: fn(&[u8], u64) -> Page,
    reads: std::sync::atomic::AtomicUsize,
}

#[async_trait]
impl PackageSource for Strange {
    async fn page(&self, read: PageRead<'_>) -> Result<Page, PageError> {
        let before = self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if before > 20 {
            return Err(PageError::Unavailable("it is read on and on".into()));
        }
        Ok((self.page)(&self.bytes, read.offset))
    }
}

/// A source whose pages don't add up to the package it named: each is refused at the page that is
/// wrong, though its bytes have the digest it says.
#[tokio::test]
async fn pages_that_dont_add_up_are_refused() {
    fn page(bytes: &[u8], next_offset: Option<u64>) -> Page {
        Page::new(bytes.to_vec(), next_offset)
    }
    let mut words = text(1, "mid-1");
    let Part::Text(part) = &mut words.parts[0] else {
        unreachable!("the message is a text");
    };
    // More than one page may have.
    part.text = "x".repeat(1_200_000);
    let packed = Packed::of(&[words], &BTreeMap::new(), header(false));
    for (name, make, pages) in [
        (
            "too much at once",
            (|bytes, _| page(bytes, None)) as fn(&[u8], u64) -> Page,
            1,
        ),
        (
            "more than it named",
            |bytes, offset| {
                let most = &bytes[..1_000_000];
                page(most, Some(offset + most.len() as u64))
            },
            2,
        ),
        (
            "a next page somewhere else",
            |bytes, offset| {
                let half = bytes.len() / 2;
                match offset {
                    0 => page(&bytes[..half], Some(half as u64 + 1)),
                    _ => page(&bytes[half..], None),
                }
            },
            1,
        ),
    ] {
        let source = Strange {
            bytes: packed.bytes.clone(),
            page: make,
            reads: Default::default(),
        };
        let read = crate::move_in::package::read(&source, &packed.request()).await;
        let Err(crate::move_in::MoveInError::Refused(refused)) = read else {
            panic!("{name}: {read:?}");
        };
        assert_eq!(refused.code, "harness_move_package_invalid", "{name}");
        assert_eq!(refused.detail.unwrap()["reason"], "size_mismatch", "{name}");
        let reads = source.reads.load(std::sync::atomic::Ordering::SeqCst);
        assert_eq!(reads, pages, "{name}");
    }
    // The same bytes in halves are the package.
    let source = Strange {
        bytes: packed.bytes.clone(),
        page: |bytes, offset| {
            let half = bytes.len() / 2;
            match offset {
                0 => page(&bytes[..half], Some(half as u64)),
                _ => page(&bytes[half..], None),
            }
        },
        reads: Default::default(),
    };
    let read = crate::move_in::package::read(&source, &packed.request()).await;
    assert_eq!(read.unwrap().entries.len(), 1);
}
