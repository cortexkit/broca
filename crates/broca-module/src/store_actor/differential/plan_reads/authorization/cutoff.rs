use super::*;
use crate::store_authorization::frozen_plan_bytes;
use broca_core::SessionOwnershipV1;
use broca_session_store::held::serde_heap_bytes;

const RUN: &str = "first";

async fn closed_with_reader(reader: &str) -> Module {
    use super::super::super::super::tests::text_step;

    let m = both_in(vec![text_step("a1", "one")], Cipher::None).await;
    let plan = policy("first", reader, json!([]));
    send(&m, RUN, "claude-sonnet-4-5", Some(plan), true).await;
    m
}

async fn full_ownership(
    m: &Module,
) -> (broca_session_store::session::Position, SessionOwnershipV1) {
    let view = full_view(m).await;
    let store = runtime(m);
    let parts = store.parts_for(CLASS, view.head().cipher());
    let owner = broca_session_loop::owner::ownership_with_plan(&view.operations, parts).unwrap();
    (view.position(), owner)
}

fn counted_bytes(owner: &SessionOwnershipV1) -> usize {
    let first = owner.first_episode.as_ref().unwrap();
    std::mem::size_of::<SessionOwnershipV1>()
        + serde_heap_bytes(owner)
        + frozen_plan_bytes(first.plan.as_deref().unwrap())
}

#[tokio::test]
async fn closed_authorization_full_ownership_retains_exactly_through_8192_bytes() {
    let calibration = closed_with_reader("x").await;
    let (_, owner) = full_ownership(&calibration).await;
    // Each additional ASCII character in the reader name adds one byte to the frozen plan,
    // without changing the owner fields or the sizes of the plan's other members.
    let fixed_bytes = counted_bytes(&owner) - 1;
    drop(calibration);

    let request = StoreReadRequest::AuthorizationOwnership;
    for (bytes, retained) in [(8191, true), (8192, true), (8193, false)] {
        let m = closed_with_reader(&"x".repeat(bytes - fixed_bytes)).await;
        let (position, expected) = full_ownership(&m).await;
        assert_eq!(counted_bytes(&expected), bytes);
        let expected_bytes = serde_json::to_vec(&expected).unwrap();
        let store = runtime(&m);
        let addr = addr(&m);
        let assert_retention = || {
            let facts = store.authorization().get(&m.key, CLASS, position).unwrap();
            assert_eq!(
                facts.reply(&addr.0, &request).is_some(),
                retained,
                "retention at {bytes} bytes"
            );
        };
        assert_retention();

        let before = view_counts(&m);
        for _ in 0..2 {
            let StoreReadReply::AuthorizationOwnership(Ok(actual)) =
                served(&m, request.clone()).await
            else {
                panic!("expected full ownership at {bytes} bytes");
            };
            assert_eq!(serde_json::to_vec(&actual).unwrap(), expected_bytes);
            // The frozen plan is skipped by serde, so compare it in memory too.
            assert_eq!(actual, expected);
            assert_retention();
        }
        assert_eq!(
            view_counts(&m),
            before,
            "whole-view access at {bytes} bytes"
        );
    }
}
