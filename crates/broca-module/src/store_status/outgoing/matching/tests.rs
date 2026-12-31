use super::super::tests::{chat, sender, verified_batch};
use super::*;
use crate::store_status::outgoing::Snapshot;
use broca_records::record::OpaqueJson;
use broca_session_store::head::SessionTriple;
use serde_json::{json, Value};
use std::sync::Arc;

fn key(id: &str) -> SendKey {
    SendKey::SendId(id.into())
}

fn accepted(entries: Value) -> Vec<PlanSender> {
    let plan = json!({"senders": entries});
    cortexkit_role_llm_runner::delivery_order::plan_senders(plan.as_object().unwrap()).unwrap()
}

fn first_plan(plan: Value) -> SendPlan {
    SendPlan {
        identity: "first-plan".into(),
        manifest: Some(Arc::new(broca_records::record::PlanManifest {
            plan: OpaqueJson::from_json_text(plan.to_string()).unwrap(),
            plan_identity: "first-plan".into(),
            composition_digest: "composition".into(),
            rich_ui: None,
            route_providers: vec![],
            fetches: vec![],
            tools: Arc::default(),
            system_text: String::new(),
            system_digest: "system".into(),
            join_version: 1,
            role_versions: Default::default(),
            declarations: vec![],
        })),
        model_check: None,
    }
}

#[tokio::test]
async fn outgoing_matching_uses_the_canonical_sender_and_the_selected_chat() {
    let other = SessionTriple {
        session: "another-chat".into(),
        ..chat()
    };
    let snapshot = Snapshot::new([
        verified_batch(&chat(), &[("same-id", "prefrontal-core")]).await,
        verified_batch(&other, &[("same-id", "independent")]).await,
    ]);
    let first = snapshot.select(&chat()).unwrap();
    let second = snapshot.select(&other).unwrap();
    let same = key("same-id");
    for (module, first_hit, second_hit) in [
        ("prefrontal-core", true, false),
        ("prefrontal", true, false),
        ("independent", false, true),
        ("owner", false, false),
    ] {
        let actual_sender = sender(module);
        assert_eq!(
            first.matches_send(&same, Some(&actual_sender), SenderList::Accepted(&[])),
            Ok(first_hit),
            "sender {module} in the first chat",
        );
        assert_eq!(
            second.matches_send(&same, Some(&actual_sender), SenderList::Accepted(&[])),
            Ok(second_hit),
            "sender {module} in the second chat",
        );
    }
    assert_eq!(snapshot.counts(), (2, 8));
}

#[tokio::test]
async fn outgoing_matching_checks_only_one_predecessor_from_the_accepted_list() {
    let batch = verified_batch(
        &chat(),
        &[
            ("predecessor-id", "prefrontal-core"),
            ("older-id", "earlier"),
            ("own-id", "successor"),
        ],
    )
    .await;
    let current = accepted(json!([
        {"module": "earlier"},
        {"module": "prefrontal", "succeeds": "earlier"},
        {"module": "successor", "succeeds": "prefrontal"}
    ]));
    let older = accepted(json!([{"module": "successor"}]));
    let actual_sender = sender("successor");
    for (id, current_hit, older_hit) in [
        ("predecessor-id", true, false),
        ("older-id", false, false),
        ("own-id", true, true),
    ] {
        for (senders, hit) in [(&current, current_hit), (&older, older_hit)] {
            assert_eq!(
                batch.matches_send(
                    &key(id),
                    Some(&actual_sender),
                    SenderList::Accepted(senders)
                ),
                Ok(hit),
                "{id} with expected hit {hit}",
            );
        }
    }
}

#[tokio::test]
async fn outgoing_matching_uses_only_the_first_sends_fetched_declaration() {
    let batch = verified_batch(
        &chat(),
        &[("own-id", "successor"), ("other-id", "predecessor")],
    )
    .await;
    let unlisted = first_plan(json!({"senders": [{"module": "predecessor"}]}));
    let no_predecessor = first_plan(json!({"senders": [{"module": "successor"}]}));
    let declares_predecessor = first_plan(json!({"senders": [
        {"module": "predecessor"},
        {"module": "successor", "succeeds": "predecessor"}
    ]}));
    let unfetched = SendPlan {
        manifest: None,
        ..declares_predecessor.clone()
    };
    let unreadable = first_plan(json!({"senders": false}));
    let actual_sender = sender("successor");
    for (name, plan, hits) in [
        ("no plan", None, [Ok(true), Ok(false)]),
        ("unlisted", Some(&unlisted), [Ok(true), Ok(false)]),
        (
            "no predecessor",
            Some(&no_predecessor),
            [Ok(true), Ok(false)],
        ),
        (
            "declared predecessor",
            Some(&declares_predecessor),
            [Ok(true), Ok(true)],
        ),
        (
            "unfetched",
            Some(&unfetched),
            [Ok(true), Err(UndeterminedSender)],
        ),
        (
            "unreadable",
            Some(&unreadable),
            [Ok(true), Err(UndeterminedSender)],
        ),
    ] {
        for (index, id) in ["own-id", "other-id"].into_iter().enumerate() {
            assert_eq!(
                batch.matches_send(&key(id), Some(&actual_sender), SenderList::FirstSend(plan)),
                hits[index],
                "{name}: {id}",
            );
        }
    }
}

#[tokio::test]
async fn outgoing_matching_distinguishes_uncertainty_from_a_miss_only_for_guarded_send_ids() {
    let snapshot = Snapshot::new([verified_batch(&chat(), &[("id", "sender")]).await]);
    let batch = snapshot.select(&chat()).unwrap();
    let empty = verified_batch(&chat(), &[]).await;
    let unknown = BindPrincipal::Unknown(json!({"kind": "future"}));
    let another_sender = sender("another");

    for principal in [None, Some(&unknown), Some(&another_sender)] {
        assert_eq!(
            batch.matches_send(&key("id"), principal, SenderList::Unavailable),
            Err(UndeterminedSender),
        );
        assert_eq!(
            empty.matches_send(&key("id"), principal, SenderList::Unavailable),
            Ok(false),
        );
        for internal in [SendKey::RunId, SendKey::Minted] {
            assert_eq!(
                batch.matches_send(&internal, principal, SenderList::Unavailable),
                Ok(false),
            );
        }
    }
    for principal in [None, Some(&unknown)] {
        assert_eq!(
            batch.matches_send(&key("id"), principal, SenderList::Accepted(&[])),
            Err(UndeterminedSender),
        );
    }
    assert_eq!(snapshot.counts(), (1, 1));
    for principal in [BindPrincipal::Direct, BindPrincipal::Unverified] {
        assert_eq!(
            batch.matches_send(&key("id"), Some(&principal), SenderList::Unavailable),
            Ok(false),
        );
    }
    assert_eq!(snapshot.counts(), (1, 3));
}
