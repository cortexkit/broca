//! A chat whose older messages are in parts moves with all of them, or not at all.
use super::source::{deletes, release};
use super::*;
use cortexkit_role_llm_runner::errors::{SEALED_HISTORY_NOT_CARRIED, SEALED_PART_IN_USE};
use sha2::Digest as _;

const NEXT: &str = "dddddddddddddddddddddddddddddddd";

/// Makes `session` one that a mover can name, as binding it does.
pub(super) fn known(rig: &Rig, session: &BindIdentity) {
    broca_core::SessionRefIndex::record_session(rig.index.as_ref(), &addr(session).0, session)
        .unwrap();
}

/// Moves the chat in `now` with its parts, as the mover does with one request per computer and
/// step. `others` is what the cut holds of other modules.
pub(super) async fn carry(
    from: &Rig,
    to: &Rig,
    cut: &str,
    now: &BindIdentity,
    parts: [&BindIdentity; 2],
    others: Value,
) {
    let mut source = Wire::new(from, entorhinal(), true).await;
    let mut receiver = Wire::new(to, entorhinal(), true).await;
    let refs = json!([session_ref(now), part_ref(parts[0]), part_ref(parts[1])]);
    let params = json!({"cutId": cut, "refs": refs});
    let idle = json!({"refs": [{"state": "idle"}, {"state": "idle"}, {"state": "idle"}]});
    let busy = source.call("busy", json!({"refs": refs})).await.unwrap();
    assert_eq!(busy, idle);
    let mut prepare = params.clone();
    prepare["others"] = others;
    let prepared = source.call("prepare", prepare).await.unwrap();
    assert_format_as_described(&mut source, &prepared).await;
    source.call("export", params.clone()).await.unwrap();
    from.door.seal(cut);
    let diverged = receiver.call("diverged", params.clone()).await.unwrap();
    let at_cut = json!({"state": "at_cut"});
    assert_eq!(diverged, json!({"refs": [at_cut, at_cut, at_cut]}));
    receiver.call("import", params.clone()).await.unwrap();
    receiver.call("activate", params.clone()).await.unwrap();
    let mut done = params;
    done["holder"] = json!("the other computer");
    source.call("release", done).await.unwrap();
    from.door.end_cut(cut);
    for part in parts {
        for rig in [from, to] {
            assert!(matches!(
                rig.registry.check_move(part, true),
                Err(OpenError::SessionLeft)
            ));
        }
    }
    to.registry.check_move(now, true).unwrap();
    assert!(matches!(
        from.registry.check_move(now, false),
        Err(OpenError::SessionMoved { .. })
    ));
}

/// What a person can open of the chat: its messages, the old picture, and what the old numbers
/// stand for.
async fn opened(rig: &Rig, now: &BindIdentity) -> (Vec<Value>, Vec<u8>, Vec<Value>) {
    let messages = messages(rig, now).await;
    let times = |message: &Value| message["tool_times"].get(0).cloned();
    let call = messages.iter().find_map(times).unwrap();
    let call_key = call["call_key"].as_str().unwrap();
    assert!(messages
        .iter()
        .any(|message| message.to_string().contains("file contents")));
    let mut numbers = Vec::new();
    for tag in 1..=3 {
        numbers.push(numbered(rig, now, tag, call_key).await);
    }
    (messages, picture(rig, now).await, numbers)
}

/// There and back, with a message in between. The chat's first part is the session it lived in on
/// the computer it comes home to. Where it left, its parts go once nobody there needs them.
#[tokio::test]
async fn a_chat_goes_there_and_back_with_its_parts() {
    let chat = switched("whole-chat").await;
    let (home, away, now) = (&chat.home, &chat.away, &chat.now);
    let parts = [&chat.lived, &chat.between];
    let start = first_start(&open(away, &chat.lived).await).await;
    // A fork that stays behind needs the parts there.
    let fork = away.session("fork");
    go_on(away, &fork, &chat.parts).await;
    say(away, &fork, &start, "said in the fork", false).await;
    known(away, now);
    for rig in [home, away] {
        deletes(rig);
        rig.registry.complete_part_names().await;
    }

    let before = opened(away, now).await;
    carry(away, home, BACK, now, parts, json!([])).await;
    assert_eq!(opened(home, now).await, before);
    assert_eq!(before.1, PHOTO);
    for part in &chat.parts {
        assert_eq!(release(away, part).await, Err(SEALED_PART_IN_USE));
    }
    for file in away.stored(&fork).into_keys() {
        std::fs::remove_file(file).unwrap();
    }
    // The newest first: a session that was left still needs the ones before it.
    for (part, session) in chat.parts.iter().zip(parts).rev() {
        assert_eq!(release(away, part).await, Ok(true));
        assert!(!holds(away, session));
    }
    // Where the chat is now, it needs them, and a restart knows that too.
    let restarted = home.reopen().await;
    deletes(&restarted);
    for part in &chat.parts {
        assert_eq!(release(home, part).await, Err(SEALED_PART_IN_USE));
        assert_eq!(release(&restarted, part).await, Err(SEALED_PART_IN_USE));
    }
    drop(restarted);

    say(home, now, &start, "seventh", false).await;
    let after = opened(home, now).await;
    assert_eq!(after.0.len(), before.0.len() + 1);
    assert_eq!(after.0[..before.0.len()], before.0);
    carry(home, away, NEXT, now, parts, json!([])).await;
    assert_eq!(opened(away, now).await, after);
    for part in chat.parts.iter().rev() {
        assert_eq!(release(home, part).await, Ok(true));
        assert_eq!(release(away, part).await, Err(SEALED_PART_IN_USE));
    }
}

/// An archive takes the parts along, and bringing it back on the other computer gives the whole
/// chat again.
#[tokio::test]
async fn an_archive_holds_a_chats_parts() {
    let chat = switched("whole-archive").await;
    let (home, away, now) = (&chat.home, &chat.away, &chat.now);
    known(away, now);
    let before = opened(away, now).await;
    let refs = json!([
        session_ref(now),
        part_ref(&chat.lived),
        part_ref(&chat.between)
    ]);
    let params = json!({"cutId": NEXT, "refs": refs});
    let mut source = Wire::new(away, entorhinal(), true).await;
    // Even with every part in the request, a mover that doesn't say so is an older one.
    assert_code(
        source.call("prepare", params.clone()).await,
        "participant_failed",
    );
    let mut prepare = params.clone();
    prepare["others"] = json!([]);
    let prepared = source.call("prepare", prepare).await.unwrap();
    assert_format_as_described(&mut source, &prepared).await;
    source.call("export", params.clone()).await.unwrap();
    chat.door.seal(NEXT);
    let mut done = params.clone();
    done["archive"] = json!("11112222333344445555666677778888");
    source.call("release", done).await.unwrap();

    // The archive's streams come back under the restore's own cut.
    for session in [now, &chat.lived, &chat.between] {
        let stream = stream_of(&chat, session);
        let bytes = chat.door.sealed_at(NEXT, &stream);
        chat.door.plant(BACK, &stream, bytes);
    }
    let restore = json!({"cutId": BACK, "refs": refs, "sourceCutId": NEXT});
    let mut receiver = Wire::new(home, entorhinal(), true).await;
    receiver.call("import", restore.clone()).await.unwrap();
    receiver.call("activate", restore).await.unwrap();
    assert_eq!(opened(home, now).await, before);
}

/// A chat with a part in another module's store as well, and the refs of its three parts.
async fn mixed(chat: &Switched) -> (BindIdentity, Vec<contract::refs::Ref>) {
    let last = &chat.parts[1].part;
    let mut elsewhere = last.clone();
    elsewhere.locator = "a part of the other module".into();
    elsewhere.first = last.through.ordinal + 1;
    elsewhere.tag_before = last.through.tag_checkpoint;
    elsewhere.through.ordinal += 2;
    elsewhere.through.tag_checkpoint += 2;
    let mut parts = chat.parts.clone();
    parts.push(EarlierPart {
        store: THEIR_STORE.into(),
        part: elsewhere.clone(),
    });
    let session = chat.away.session("mixed");
    go_on(&chat.away, &session, &parts).await;
    let start = first_start(&open(&chat.away, &chat.lived).await).await;
    say(&chat.away, &session, &start, "said here", false).await;
    known(&chat.away, &session);
    let refs = vec![
        part_ref(&chat.lived),
        part_ref(&chat.between),
        contract::refs::Ref::new("thalamus-sealed-part", elsewhere.locator),
    ];
    (session, refs)
}

/// The chat's own request needs every part named, whichever module holds it and whichever request
/// brings it. What was decided then holds for the rest of the cut.
#[tokio::test]
async fn a_chat_is_prepared_only_with_every_part_in_the_cut() {
    let chat = switched("whole-refused").await;
    let (session, parts) = mixed(&chat).await;
    let away = &chat.away;
    let mut source = Wire::new(away, entorhinal(), true).await;
    let own = json!({"cutId": BACK, "refs": [session_ref(&session)]});
    let with = |others: &[contract::refs::Ref]| {
        let mut request = own.clone();
        request["others"] = json!(others);
        request
    };
    let before = away.stored(&session);
    let calls = chat.door.calls.load(Ordering::SeqCst);
    let mut lacking = vec![own.clone(), with(&[])];
    for missing in 0..parts.len() {
        let mut others = parts.clone();
        others.remove(missing);
        lacking.push(with(&others));
        // The same ref under another kind is another piece of data.
        let kind = "somebody-elses-part";
        others.push(contract::refs::Ref::new(kind, &parts[missing].r#ref));
        lacking.push(with(&others));
    }
    for request in lacking {
        let refusal = assert_code(
            source.call("prepare", request.clone()).await,
            "participant_failed",
        );
        assert_eq!(
            refusal["detail"],
            json!({"reason": SEALED_HISTORY_NOT_CARRIED}),
            "{request}"
        );
    }
    // Nothing froze, was sent or written down, and the chat goes on.
    assert_eq!(away.stored(&session), before);
    assert!(!away.fence(&session).with_extension("moving").exists());
    assert_eq!(chat.door.calls.load(Ordering::SeqCst), calls);
    away.registry.check_move(&session, true).unwrap();

    // The parts can be in the same request or in another one.
    let mut both = with(&parts[1..]);
    both["refs"] = json!([session_ref(&session), parts[0]]);
    source.call("prepare", both.clone()).await.unwrap();
    both["others"].as_array_mut().unwrap().reverse();
    source.call("prepare", both.clone()).await.unwrap();
    both["others"].as_array_mut().unwrap().pop();
    assert_code(source.call("prepare", both.clone()).await, "id_reused");
    let named = json!({"cutId": BACK, "refs": both["refs"]});
    source.call("abort", named).await.unwrap();

    let mut params = own.clone();
    params["cutId"] = json!(NEXT);
    let mut request = with(&parts);
    request["cutId"] = json!(NEXT);
    source.call("prepare", request).await.unwrap();
    drop(source);
    let away = away.reopen().await;
    away.service.reconcile_boot().await.unwrap();
    let mut source = Wire::new(&away, entorhinal(), true).await;
    source.call("export", params.clone()).await.unwrap();
    params["holder"] = json!("the other computer");
    source.call("release", params).await.unwrap();
}

/// The files of a recorded sample set, by name.
type Samples = BTreeMap<String, Vec<u8>>;

fn samples_folder() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/samples/broca-move-with-parts-v1")
}

/// A body without what differs from one recording to the next.
fn steady(body: &[u8]) -> Value {
    let mut body: Value = serde_json::from_slice(body).unwrap();
    fn clear(value: &mut Value) {
        match value {
            Value::Object(members) => {
                for (name, value) in members {
                    match name.as_str() {
                        "digest" => *value = json!("a digest"),
                        "endOffset" => *value = json!("an end"),
                        _ => clear(value),
                    }
                }
            }
            Value::Array(values) => values.iter_mut().for_each(clear),
            _ => {}
        }
    }
    clear(&mut body);
    body
}

/// A whole move of a chat with parts, and then its archive, as this module is asked and as it
/// answers: the bodies that the mover's author reads. `BROCA_RECORD_MOVE_WITH_PARTS` writes them
/// again.
#[tokio::test]
async fn a_move_with_parts_is_recorded_for_the_movers_author() {
    let chat = switched("whole-samples").await;
    let (session, parts) = mixed(&chat).await;
    let mut away = Wire::new(&chat.away, entorhinal(), true).await;
    let mut home = Wire::new(&chat.home, entorhinal(), true).await;
    let mut samples = Samples::new();
    let mut keep = |name: &str, request: Value, (ty, reply): (FrameType, Vec<u8>)| {
        let refused = name.contains("refused");
        assert_eq!(ty == FrameType::Error, refused, "{name}");
        let mut request = serde_json::to_vec_pretty(&request).unwrap();
        request.push(b'\n');
        samples.insert(format!("{name}.request.json"), request);
        samples.insert(format!("{name}.reply.json"), reply);
    };
    // In the order in which the mover sends them.
    let mut refs = vec![session_ref(&session), parts[0].clone(), parts[1].clone()];
    refs.sort_by_key(|named| (named.ref_kind.clone(), named.r#ref.clone()));
    let params = json!({"cutId": BACK, "refs": refs});
    let archive = json!({"cutId": NEXT, "refs": refs});
    let with = |params: &Value, name: &str, value: Value| {
        let mut request = params.clone();
        request[name] = value;
        request
    };
    let method =
        |op: &str, params: &Value| json!({"method": format!("agent_data.{op}"), "params": params});
    let released = with(&params, "holder", json!("the other computer"));
    let released = with(&released, "holderBox", json!("1".repeat(32)));
    let archived = with(&archive, "archive", json!("2".repeat(32)));
    let elsewhere = json!([parts[2]]);
    let whole = with(&params, "others", elsewhere.clone());
    let lacking = with(&params, "others", json!([]));
    let to_archive = with(&archive, "others", elsewhere);
    // The chat is archived where the move brought it.
    for (at_home, name, request) in [
        (false, "01-describe", &json!({})),
        (false, "02-prepare-refused-without-others", &params),
        (false, "03-prepare-refused-a-part-missing", &lacking),
        (false, "04-prepare", &whole),
        (false, "05-export", &params),
        (true, "06-import", &params),
        (true, "07-activate", &params),
        (false, "08-release", &released),
        (true, "09-archive-prepare", &to_archive),
        (true, "10-archive-export", &archive),
        (true, "11-archive-release", &archived),
    ] {
        let mut words = name
            .split('-')
            .skip(1)
            .skip_while(|word| *word == "archive");
        let op = words.next().unwrap();
        let wire = if at_home { &mut home } else { &mut away };
        let answered = wire.call_bytes(op, request.clone()).await;
        keep(name, method(op, request), answered);
        if op == "export" {
            chat.door.seal(request["cutId"].as_str().unwrap());
        }
    }

    let folder = samples_folder();
    if std::env::var_os("BROCA_RECORD_MOVE_WITH_PARTS").is_some() {
        let mut sums = String::new();
        for (name, body) in &samples {
            sums += &format!("{:x}  {name}\n", sha2::Sha256::digest(body));
            std::fs::write(folder.join(name), body).unwrap();
        }
        std::fs::write(folder.join("SHA256SUMS"), sums).unwrap();
        return;
    }
    let sums = std::fs::read_to_string(folder.join("SHA256SUMS")).unwrap();
    let mut recorded = Samples::new();
    for line in sums.lines() {
        let (sum, name) = line.split_once("  ").unwrap();
        let body = std::fs::read(folder.join(name)).unwrap();
        assert_eq!(format!("{:x}", sha2::Sha256::digest(&body)), sum, "{name}");
        recorded.insert(name.to_owned(), body);
    }
    assert!(recorded.keys().eq(samples.keys()));
    for (name, body) in &samples {
        assert_eq!(steady(&recorded[name]), steady(body), "{name}");
    }
}
