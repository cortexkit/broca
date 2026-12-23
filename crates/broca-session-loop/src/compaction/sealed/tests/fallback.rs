//! When a run's own model refuses, another model can answer some of its steps. A request back to
//! the own model leaves out what that other model thought in the same turn, or Claude refuses it.

use super::*;

/// `source` as a new process finds it when the one that ran it died before the start of step
/// `died_at`, and as if another model had written the thinking of step `other`.
async fn died(source: &Chat, seals: bool, died_at: u64, other: u64) -> Chat {
    let mut chat = Chat::new(seals, &source.config, false).await;
    chat.parts.parts.clone_from(&source.parts.parts);
    let records = source.session.records_from(1).await.unwrap();
    let mut records: Vec<Record> = records
        .into_iter()
        .map(|(_, record)| record)
        // The new session has its own, so each record keeps its number, which message ids name.
        .filter(|record| !matches!(record, Record::WriterOpened(_)))
        .take_while(
            |record| !matches!(record, Record::StepStart(start) if start.step_id == died_at),
        )
        .collect();
    let mut marked = 0;
    for record in &mut records {
        if let Record::Assistant(assistant) = record {
            if assistant.step_id == other {
                assistant.fallback_reasoning = vec![0];
                marked += 1;
            }
        }
    }
    assert_eq!(marked, 1);
    chat.session.require_cycle_guidance().await.unwrap();
    chat.session.append(&records, true).await.unwrap();
    chat.opened(chat.backend).await
}

/// A cut inside the run seals the other model's answer, which keeps its signature, since the run
/// goes on. A view that a later step's ride brings sends it again, and the request to the own
/// model leaves that thinking out as it does for a chat that never sealed.
#[tokio::test]
async fn another_models_thinking_that_comes_back_is_not_sent_to_the_runs_own() {
    let config = anthropic(false);
    let calling = |name: &str| {
        Step(vec![
            thinking(name, true),
            call(&format!("call-{name}"), &format!("src/{name}.rs")),
        ])
    };
    let mut source = Chat::new(true, &config, false).await;
    let steps = ["own", "other", "third", "fourth", "fifth"].map(calling);
    source.run("long", vec![person("go")], steps.to_vec()).await;

    let mut sent = Vec::new();
    let mut chats = Vec::new();
    for seals in [true, false] {
        let mut chat = died(&source, seals, 4, 2).await;
        // Through the results of the second step.
        let forward = chat.view(1, &[Does::Cut(5)], &[]).await;
        chat.accept(forward).await;
        let back = chat.view(2, &[], &[]).await;
        chat.plane.rides.lock().unwrap().push(back);
        // The model refuses the fifth step's request as too long, so that step rides.
        let steps = vec![calling("fourth"), Step(Vec::new()), calling("fifth")];
        sent.push(chat.resume(steps).await);
        assert_eq!(chat.applied().await, Some(2));
        chats.push(chat);
    }
    assert_eq!(chats[0].window_start(), 6, "the cut was sealed");
    assert!(chats[0].pruned().await.is_empty(), "the run hadn't ended");
    let [got, want] = [&sent[0], &sent[1]].map(|sent| {
        assert_eq!(sent.len(), 3);
        &sent[2]
    });
    same_request("the ride's request", &config, got, want, &[], None);
    let bytes = body(&config, got);
    assert!(bytes.contains("signature-own"), "the messages came back");
    assert!(!bytes.contains("signature-other"));
    let rebuilt = chats[0].rebuilt("long", 5).await.unwrap();
    assert_eq!(body(&config, &rebuilt), bytes, "rebuilt");
}
