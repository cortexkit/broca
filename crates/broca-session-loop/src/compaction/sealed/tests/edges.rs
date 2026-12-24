//! Single rules about the messages that come back, each in the smallest chat that needs it.

use super::*;

fn signed(run: &str) -> Vec<ContentBlock> {
    vec![thinking(run, true), text(format!("done {run}"))]
}

fn floor(sent: &[CallOptions]) -> Option<u64> {
    sent[0].render_episodes.signed_floor
}

/// A view that waits for its step boundary brings messages into the transcript. When the step
/// refuses it, the step's request is made under the earlier view, which still cuts them, so no
/// reply after them loses its signature.
#[tokio::test]
async fn a_waiting_view_that_is_refused_moves_no_cutoff() {
    let config = anthropic(true);
    let mut chat = Chat::new(true, &config, false).await;
    cut_twice(std::slice::from_mut(&mut chat), signed).await;
    // It keeps the reply that was signed under the cut before, which the rules don't allow.
    let view = chat.view(3, &[Does::Cut(2)], &[]).await;
    chat.accept(view).await;
    let sent = chat
        .run("next", vec![person("on")], vec![Step(signed("next"))])
        .await;
    assert_eq!(chat.applied().await, Some(2), "view 3 was refused");
    assert_eq!(chat.pruned().await, [2, 4, 6]);
    assert_eq!(floor(&sent), None);
    assert!(body(&config, &sent[0]).contains("signature-v2"));
}

/// The cutoff goes through a reply that called a tool, and later that reply is sealed with the
/// call's result. Only the reply lost something, and the cutoff covers it, so a view that brings
/// both back leaves the cutoff where it is.
#[tokio::test]
async fn a_tools_result_that_comes_back_moves_no_cutoff() {
    let config = anthropic(true);
    let mut chat = Chat::new(true, &config, false).await;
    cut_twice(std::slice::from_mut(&mut chat), signed).await;
    // Messages 11 to 13: the input, the reply that calls the tool, and the result.
    let calls = vec![thinking("tools", true), call("c", "src/main.rs")];
    chat.run("tools", vec![person("on")], vec![Step(calls)])
        .await;
    let mut before = None;
    for (version, cut, run) in [(3, 2, "back"), (4, 13, "forward"), (5, 2, "again")] {
        let view = cutting(std::slice::from_ref(&chat), version, Some(cut), before)
            .await
            .remove(0);
        chat.accept(view).await;
        let sent = chat
            .run(run, vec![person("on")], vec![Step(signed(run))])
            .await;
        assert_eq!(chat.applied().await, Some(version));
        assert_eq!(floor(&sent), Some(12), "{run}");
        before = floor(&sent);
    }
    assert_eq!(chat.window_start(), 14);
    assert_eq!(chat.pruned().await, [2, 4, 6, 8, 10, 12]);
}

/// A view cuts inside a long sealed run. The warnings of the calls that come back count the calls
/// before the cut too, back to the run's first, however many batches they are read in.
#[tokio::test]
async fn warnings_count_a_sealed_run_from_its_first_call() {
    let mut old_rules = anthropic(false);
    crate::repetition::remove_warning_rules(&mut old_rules);
    for config in [anthropic(false), old_rules] {
        let mut chats = Chat::pair(&config).await;
        let mut sent = Vec::new();
        for chat in &mut chats {
            // Messages 1 to 18: the input, eight equal calls with their results, and the end.
            let mut steps: Steps = (0..8)
                .map(|at| Step(vec![call(&format!("c{at}"), "src/same.rs")]))
                .collect();
            steps.push(Step(vec![text("done")]));
            chat.run("long", vec![person("go")], steps).await;
            for (version, cut) in [(1, 18), (2, 13)] {
                let view = chat.view(version, &[Does::Cut(cut)], &[]).await;
                chat.accept(view).await;
                let run = format!("v{version}");
                let steps = vec![Step(vec![text("ok")])];
                let requests = chat.run(&run, vec![person("on")], steps).await;
                assert_eq!(chat.applied().await, Some(version));
                if version == 2 {
                    sent.extend(requests);
                }
            }
        }
        assert_eq!(chats[0].window_start(), 19);
        const { assert!(13 > 2 * SEALED_BATCH, "the calls before the cut take three") };
        same_request("cut at 13", &config, &sent[0], &sent[1], &[], None);
        assert!(body(&config, &sent[0]).contains("Tool repetition guidance"));
    }
}

/// Refused calls that come back from sealed history get no warning, whether the calls counted
/// before the cut were refused too or not, just as in a chat that never sealed.
#[tokio::test]
async fn refused_calls_from_sealed_history_get_no_warning() {
    let config = anthropic(false);
    let mut chats = Chat::pair(&config).await;
    let mut sent = Vec::new();
    for chat in &mut chats {
        chat.offers_read = true;
        // Messages 1 to 18: the input, eight refused calls with their results, and the end.
        let mut steps: Steps = (0..8)
            .map(|at| {
                Step(vec![call(
                    &format!("c{at}"),
                    &format!("refused/{}", at / 4),
                )])
            })
            .collect();
        steps.push(Step(vec![text("done")]));
        chat.run("long", vec![person("go")], steps).await;
        for (version, cut) in [(1, 18), (2, 5)] {
            let view = chat.view(version, &[Does::Cut(cut)], &[]).await;
            chat.accept(view).await;
            let steps = vec![Step(vec![text("ok")])];
            let run = format!("v{version}");
            let requests = chat.run(&run, vec![person("on")], steps).await;
            assert_eq!(chat.applied().await, Some(version));
            if version == 2 {
                sent.extend(requests);
            }
        }
    }
    assert_eq!(chats[0].window_start(), 19);
    same_request("cut at 5", &config, &sent[0], &sent[1], &[], None);
    let body = body(&config, &sent[0]);
    assert_eq!(body.matches("not this path").count(), 6, "{body}");
    assert!(!body.contains("Tool repetition guidance"), "{body}");
}

/// The model signs each reply over the notes about plan changes that it saw before it. A view that
/// brings back message 3 would show the note after it again, in front of replies signed without
/// it, so it is refused. A note that the view before showed too, at the same place, refuses
/// nothing. A chat that never sealed answers the same. The sealed replies had no signature, so no
/// cutoff covers the later ones.
#[tokio::test]
async fn a_view_that_shows_a_note_again_before_a_signed_reply_is_refused() {
    let answer = |run: &str| {
        let sealed = run.starts_with('r');
        vec![thinking(run, !sealed), text(format!("done {run}"))]
    };
    for (noted, applied) in [(None, 3), (Some(3), 2), (Some(7), 3)] {
        let mut chats = Chat::pair(&anthropic(true)).await;
        cut_twice(&mut chats, answer).await;
        assert!(chats[0].pruned().await.is_empty());
        for chat in &mut chats {
            if let Some(anchor) = noted {
                chat.append(generated::plan_note(1, anchor)).await;
            }
            let view = chat.view(3, &[], &[]).await;
            chat.accept(view).await;
            let steps = vec![Step(answer("next"))];
            chat.run("next", vec![person("on")], steps).await;
            let seals = chat.seals;
            assert_eq!(chat.applied().await, Some(applied), "{noted:?}, {seals}");
        }
    }
}

/// A request can be rebuilt from the chat's whole history too, without the state of the log its
/// step ran in. What was sealed by then is told by the furthest cut, not the latest: the messages
/// that came back were read from sealed history, without what the seal removed.
#[tokio::test]
async fn a_request_after_a_cut_went_back_is_rebuilt_from_the_whole_history() {
    let config = anthropic(false);
    let mut chat = Chat::new(true, &config, false).await;
    cut_twice(std::slice::from_mut(&mut chat), |run| {
        let hidden = ContentBlock::RedactedReasoning {
            data: format!("hidden-{run}").into(),
            provider_format: None,
        };
        vec![hidden, text(format!("done {run}"))]
    })
    .await;
    let view = chat.view(3, &[Does::Cut(2)], &[]).await;
    chat.accept(view).await;
    let steps = vec![Step(vec![text("ok")])];
    let sent = chat.run("back", vec![person("on")], steps).await;
    assert_eq!(chat.pruned().await, [2, 4, 6]);
    let records = chat.session.records_from(1).await.unwrap();
    let rebuilt = crate::recorded_request::rebuild(
        &chat.session,
        &records,
        &chat.parts,
        &bind(),
        "back",
        Some(1),
        Through::Request,
    )
    .await
    .unwrap();
    same_messages("rebuilt", &rebuilt.opts.prompt, &sent[0].prompt);
    assert_eq!(body(&config, &rebuilt.opts), body(&config, &sent[0]));
}

/// A message can say how many of its first blocks belong to the cached prefix. A block that goes
/// from among them lowers that number by one, and one behind them doesn't.
#[test]
fn a_block_that_goes_moves_the_end_of_the_cached_prefix() {
    let emptied = || ContentBlock::RedactedReasoning {
        data: "".into(),
        provider_format: None,
    };
    let content = vec![emptied(), text("a"), emptied(), text("b"), emptied()];
    let entry = Entry::new(
        1,
        "m1",
        cortexkit_role_compaction::read::Role::Assistant,
        0,
        Vec::new(),
    );
    let mut sealed = SealedEntry::stand_in(entry);
    sealed.pruned = true;
    let front = Front {
        messages: vec![Arc::new(sealed)],
        from: Some(1),
    };
    for (marked, left) in [(0, 0), (1, 0), (2, 1), (3, 1), (4, 2), (5, 2)] {
        let mut message = Message::new(Role::Assistant, content.clone());
        message.ordinal = Some(0);
        message.cache_prefix_blocks = Some(marked);
        let mut prompt = [message];
        without_pruned(&mut prompt, &front, &json!({}));
        assert_eq!(prompt[0].content, [text("a"), text("b")]);
        assert_eq!(prompt[0].cache_prefix_blocks, Some(left), "{marked}");
    }
}
