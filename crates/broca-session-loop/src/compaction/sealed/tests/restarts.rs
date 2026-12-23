//! A process that dies anywhere between the acceptance of a view that goes back and the end of the
//! next run sends, once restarted, the requests it would have sent.

use broca_protocol::RunFinishReason;

use super::*;

fn steps() -> Steps {
    vec![
        Step(vec![thinking("call", true), call("last-0", "src/main.rs")]),
        Step(vec![thinking("end", true), text("the end")]),
    ]
}

fn answer(run: &str) -> Vec<ContentBlock> {
    vec![thinking(run, true), text(format!("done {run}"))]
}

/// How many of the run's model answers `chat` holds, `before` being those of earlier runs.
fn answered(chat: &Chat, before: usize) -> usize {
    let conversation = &chat.session.conversation;
    let placed = (conversation.window_start()..=conversation.placed)
        .filter_map(|ordinal| conversation.window_message(ordinal))
        .filter(|message| message.role() == Role::Assistant)
        .count();
    placed + usize::from(conversation.open_entry().is_some()) - before
}

#[tokio::test]
async fn a_restart_at_any_write_sends_the_same_requests() {
    let config = anthropic(true);
    let mut chat = Chat::new(true, &config, false).await;
    cut_twice(std::slice::from_mut(&mut chat), answer).await;
    let start: &'static MemoryBackend = Box::leak(Box::new(chat.backend.snapshot()));
    let fresh = || Box::leak(Box::new(start.snapshot()));

    let mut whole = chat.opened(fresh()).await;
    let answers = answered(&whole, 0);
    let view = cutting(std::slice::from_ref(&whole), 3, Some(2), None)
        .await
        .remove(0);
    whole.accept(view.clone()).await;
    let want = whole.run("last", vec![person("on")], steps()).await;
    assert_eq!(want.len(), 2);
    let floor = want[0].render_episodes.signed_floor;
    assert_eq!(floor, Some(10), "the cutoff goes through the newest reply");
    let floor_of = |opts: &CallOptions| opts.render_episodes.signed_floor;
    assert_eq!(floor_of(&want[1]), floor, "and moves once");

    let (mut resumed, mut landed) = (0, 0);
    for writes in 0.. {
        let context = format!("after {writes} writes");
        let backend = fresh();
        let mut chat = chat.opened(backend).await;
        backend.crash_after(Some(writes));
        let mut sent = Vec::new();
        let mut whole_run = false;
        if chat.try_accept(view.clone()).await.is_ok() {
            let input = vec![person("on")];
            let (ran, requests) = chat.try_run("last", input, steps(), "m", true).await;
            sent = requests;
            whole_run = ran.is_ok();
        }
        // The process died here: a new one opens what was written.
        let mut chat = chat.opened(Box::leak(Box::new(backend.snapshot()))).await;
        if chat.views.state.lock().await.latest().unwrap().version < 3 {
            chat.accept(view.clone()).await;
        }
        let run = |chat: &Chat| {
            let run = chat.session.operations.run.as_ref().unwrap();
            (run.run_id.clone(), run.finished)
        };
        match run(&chat) {
            (id, _) if id != "last" => {
                sent.extend(chat.run("last", vec![person("on")], steps()).await);
            }
            (_, None) => {
                let left = steps().split_off(answered(&chat, answers).min(2));
                sent.extend(chat.resume(left).await);
                resumed += 1;
            }
            _ => {}
        }
        for got in &sent {
            // The second request holds the call and its result, and a call that ran when the
            // process died answers something else.
            let second = got.prompt.len() > want[0].prompt.len();
            let want = &want[usize::from(second)];
            let context = format!("{context}, second {second}");
            assert_eq!(floor_of(got), floor, "{context}");
            let compared = want.prompt.len() - usize::from(second);
            same_messages(&context, &got.prompt[..compared], &want.prompt[..compared]);
            if !second {
                assert_eq!(body(&config, got), body(&config, want), "{context}");
            }
        }
        assert_eq!(run(&chat).1, Some(RunFinishReason::Completed), "{context}");
        assert_eq!(chat.applied().await, Some(3), "{context}");
        landed += usize::from(chat.window_start() == 7);
        // What is stored rebuilds the first request too.
        let rebuilt = chat.rebuilt("last", 1).await.expect("sealed history");
        let context = format!("{context}, rebuilt");
        same_messages(&context, &rebuilt.prompt, &want[0].prompt);
        assert_eq!(floor_of(&rebuilt), floor, "{context}");
        if whole_run {
            break;
        }
    }
    assert!(resumed > 5, "{resumed}");
    assert!(landed > 5, "nothing sealed was unsealed: {landed}");
}

/// The cutoff moves at the step that applies the view, through the newest reply then, and stays
/// for later runs, a restart, and a view that goes back one message further.
#[tokio::test]
async fn the_cutoff_of_signed_reasoning_moves_once() {
    let config = anthropic(true);
    let mut chat = Chat::new(true, &config, false).await;
    cut_twice(std::slice::from_mut(&mut chat), answer).await;
    let floor = |sent: &[CallOptions]| sent[0].render_episodes.signed_floor;
    let view = cutting(std::slice::from_ref(&chat), 3, Some(3), None)
        .await
        .remove(0);
    chat.accept(view).await;
    let first = chat
        .run("back", vec![person("on")], vec![Step(answer("back"))])
        .await;
    assert_eq!(floor(&first), Some(10));
    let again = chat
        .run("again", vec![person("on")], vec![Step(answer("again"))])
        .await;
    assert_eq!(floor(&again), Some(10), "the next run");
    let sent = body(&config, &again[0]);
    assert!(sent.contains("signature-back"), "a reply from after it");
    assert!(!sent.contains("signature-v2"), "a reply from before it");

    let mut chat = chat
        .opened(Box::leak(Box::new(chat.backend.snapshot())))
        .await;
    let restarted = chat
        .run(
            "restarted",
            vec![person("on")],
            vec![Step(answer("restarted"))],
        )
        .await;
    assert_eq!(floor(&restarted), Some(10), "a restart");
    // Message 2 lost its signature in a seal as well, and stands before the cutoff.
    let view = cutting(std::slice::from_ref(&chat), 4, Some(1), Some(10))
        .await
        .remove(0);
    chat.accept(view).await;
    let further = chat
        .run("further", vec![person("on")], vec![Step(answer("further"))])
        .await;
    assert_eq!(floor(&further), Some(10), "a view that goes back further");
    let last = chat
        .run("last", vec![person("on")], vec![Step(answer("last"))])
        .await;
    assert_eq!(floor(&last), Some(10));
    assert!(body(&config, &last[0]).contains("signature-further"));
}
