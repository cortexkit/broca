//! The provider can answer a ride, the call a step makes when something changed since the last
//! request, with a view of its own. One whose cut goes back takes the messages back too.

use super::*;

fn answer(run: &str) -> Vec<ContentBlock> {
    vec![thinking(run, true), text(format!("done {run}"))]
}

#[tokio::test]
async fn a_rides_view_whose_cut_goes_back_sends_the_messages_after_it_again() {
    for binds in [false, true] {
        for cut in [Some(2), None] {
            let config = anthropic(binds);
            let mut chats = Chat::pair(&config).await;
            cut_twice(&mut chats, answer).await;
            let mut sent = Vec::new();
            let views = cutting(&chats, 3, cut, None).await;
            for (chat, view) in chats.iter_mut().zip(views) {
                chat.plane.rides.lock().unwrap().push(view);
                chat.plane.notices.lock().unwrap().clear();
                // The model refuses the first request as too long, so the step rides.
                let steps = vec![
                    Step(Vec::new()),
                    Step(vec![thinking("call", true), call("c", "src/main.rs")]),
                    Step(answer("ridden")),
                ];
                let mut requests = chat.run("ridden", vec![person("on")], steps).await;
                assert!(chat.plane.rides.lock().unwrap().is_empty(), "it rode");
                assert_eq!(chat.applied().await, Some(3));
                assert_eq!(requests.len(), 3);
                requests.remove(0);
                sent.push(requests);
            }
            let pruned = chats[0].pruned().await;
            assert_eq!(pruned, [2, 4, 6]);
            let floor = binds.then_some(10);
            assert_eq!((sent[0].len(), sent[1].len()), (2, 2));
            for (step, (got, want)) in sent[0].iter().zip(&sent[1]).enumerate() {
                let context = format!("binds {binds}, cut {cut:?}, step {}", step + 1);
                same_request(&context, &config, got, want, &pruned, floor);
                let rebuilt = chats[0].rebuilt("ridden", step as u64 + 1).await.unwrap();
                same_messages(&format!("{context}, rebuilt"), &rebuilt.prompt, &got.prompt);
                assert_eq!(rebuilt.render_episodes.signed_floor, floor, "{context}");
            }
            assert_eq!(chats[0].window_start(), 7);
            // Every notice from the ride's answer on states the cutoff, the one the same step sends
            // before its request included.
            let entries = chats[0].entries().await;
            let through = floor.map(|floor| entries[floor as usize - 1].mid.clone());
            let notices = chats[0].plane.notices.lock().unwrap();
            let told: Vec<_> = notices
                .iter()
                .filter(|notice| notice["applied_view"]["version"] == 3)
                .map(|notice| notice["conditions"]["signed_floor"]["through"].as_str())
                .collect();
            assert!(told.len() > 1, "{notices:?}");
            for told in &told {
                assert_eq!(*told, through.as_deref(), "binds {binds}, cut {cut:?}");
            }
        }
    }
}

/// The notice of the step that applied a waiting view states the cutoff it moved, and so does
/// every one after it, so the provider makes its next view for the replies that are still signed.
#[tokio::test]
async fn the_provider_is_told_the_moved_cutoff_in_the_same_step() {
    let mut chat = Chat::new(true, &anthropic(true), false).await;
    cut_twice(std::slice::from_mut(&mut chat), answer).await;
    let view = cutting(std::slice::from_ref(&chat), 3, Some(2), None)
        .await
        .remove(0);
    chat.accept(view).await;
    chat.plane.notices.lock().unwrap().clear();
    chat.run("back", vec![person("on")], vec![Step(answer("back"))])
        .await;
    let entries = chat.entries().await;
    let notices = chat.plane.notices.lock().unwrap();
    assert!(!notices.is_empty());
    for notice in notices.iter() {
        assert_eq!(
            notice["conditions"]["signed_floor"]["through"].as_str(),
            Some(entries[9].mid.as_str()),
            "{notice}"
        );
    }
}

/// The marker's checkpoint is the highest part number of the messages the view cut. A new run
/// numbers its parts after it, so it doesn't go down when a cut does.
#[tokio::test]
async fn a_cut_that_goes_back_keeps_the_highest_part_number() {
    let mut chat = Chat::new(true, &anthropic(false), false).await;
    cut_twice(std::slice::from_mut(&mut chat), answer).await;
    let before = chat.session.conversation.marker.clone().unwrap();
    let view = cutting(std::slice::from_ref(&chat), 3, Some(2), None)
        .await
        .remove(0);
    chat.accept(view).await;
    chat.run("back", vec![person("on")], vec![Step(answer("back"))])
        .await;
    let after = chat.session.conversation.marker.clone().unwrap();
    assert_eq!((after.view_version, after.first_kept_ordinal), (3, 3));
    assert!(before.checkpoint > 0);
    assert_eq!(after.checkpoint, before.checkpoint);
}
