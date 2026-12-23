//! The bytes a provider is sent for a chat that begins after thousands of messages.

use super::revision14::{body, route, signed, start};
use super::*;
use crate::chat_start::{self, AT_ONE, LONG, START};

/// Two runs of a session that shows part numbers, the first with a tool call and signed
/// thinking: the bytes of each request, with the numbers shown in its text moved back.
async fn sent(wire: &FrozenRenderConfig, compacts: bool) -> Vec<String> {
    let mut scenario = tagged_scenario();
    if compacts {
        scenario.manifest = Some(compacted_manifest(&scenario.tools));
    }
    scenario.steps = vec![signed("c1", true), signed("the reply", false)];
    let first = new_source(&scenario, None, scenario.steps.clone()).await;
    let mut requests = first.outcome.requests.clone();
    scenario.input = vec![user("once more")];
    scenario.steps = vec![signed("the last reply", false)];
    let second = FRESH_RUN
        .scope(
            "r2",
            new_source(&scenario, Some(start(first)), scenario.steps.clone()),
        )
        .await;
    requests.extend(second.outcome.requests);
    requests.iter().map(|request| body(wire, request)).collect()
}

/// A chat's place in a longer one changes nothing a provider is sent but the part numbers in its
/// text: the bytes are those of the same chat beginning at message 1, whatever the numbers'
/// length.
#[tokio::test]
async fn a_request_in_a_long_chat_differs_only_in_the_numbers_it_shows() {
    let (model, wire) = route("claude-opus-5-5", 4);
    // Without a compaction provider, and with one, whose view then shows the numbers.
    for layout in LAYOUTS {
        let script = layout.map(|_| {
            Arc::new(CompactionScript {
                context_limit: 100_000,
                rides: Vec::new(),
            })
        });
        let at = |start| {
            let sent = Box::pin(sent(&wire, layout.is_some()));
            let sent = ROUTE.scope((model.clone(), wire.clone()), sent);
            let sent = COMPACTION.scope(script.clone(), sent);
            chat_start::beginning_at(start, LAYOUT.scope(layout, sent))
        };
        let at_one = at(AT_ONE).await;
        assert_eq!(at_one.len(), 3, "two steps, then one");
        assert!(at_one[2].contains("§1§ read a"), "{}", at_one[2]);
        assert!(at_one[2].contains("once more"), "{}", at_one[2]);
        for start in [START, LONG] {
            assert_eq!(at(start).await, at_one, "{layout:?} {start:?}");
        }
    }
}
