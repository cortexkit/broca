use std::{sync::Arc, time::Instant};

use broca_session_loop::parts::Parts;
use serde_json::json;

use super::{both_in, core, head_scope, runtime, send_titled, Cipher, Module, CLASS};
use crate::actor::{SendOutcome, SendPlan};
use crate::reader_admission::ReadAccess;
use crate::serve::ServeHandler;

async fn authorize(m: &Module, op: &str) {
    m.registry
        .authorize_session_read(
            &m.key,
            &ReadAccess {
                principal: Some(core()),
                op: op.into(),
                send: None,
                run: None,
            },
        )
        .await
        .unwrap();
}

async fn head(m: &Module) -> broca_wire::HeadResponse {
    authorize(m, "session.head").await;
    m.registry
        .head_for(&m.key, Some(&core()), &head_scope(core()))
        .await
        .unwrap()
}

async fn page(m: &Module, ordinal: u64) -> broca_wire::SessionReadResponse {
    authorize(m, "session.read").await;
    let mut request = crate::serve::SessionReadRequest::new(m.key.clone(), Some(ordinal), Some(1));
    request.include_tools = true;
    m.registry.read(request).await.unwrap()
}

#[tokio::test]
async fn open_head_and_pages_reuse_decoded_setup_without_changing_reply_bytes() {
    use super::super::super::tests::{plan_manifest, text_step, untooled};

    let m = both_in(vec![text_step("a1", "done")], Cipher::None).await;
    let mut manifest = plan_manifest(
        "large-setup",
        json!({"readers": ["fixture-reader"], "senders": [{"module": "occipital"}]}),
    );
    manifest.system_text = "Synthetic system text. ".repeat(1024);
    manifest.tools = Arc::new(
        (0..100)
            .map(|n| {
                serde_json::from_value(json!({
                    "name": format!("fixture.tool_{n}"),
                    "description": "A synthetic tool description. ".repeat(107),
                    "input_schema": {"type": "object"},
                    "module": "fixture",
                }))
                .unwrap()
            })
            .collect(),
    );
    let plan = SendPlan {
        identity: manifest.plan_identity.clone(),
        manifest: Some(Arc::new(manifest)),
        model_check: None,
    };
    let mut request = untooled("hello");
    request.principal = Some(core());
    request.scope = head_scope(core());
    assert!(matches!(
        send_titled(&m, "r1", request, None, Some(plan)).await,
        SendOutcome::Active { .. }
    ));
    m.closed().await;

    // Both paths describe the same completed session; compare all serialized fields, including
    // the cursor and ordinals, not just the tool list or a normalized head.
    let expected_head = serde_json::to_vec(&head(&m).await).unwrap();
    let first = page(&m, 1).await;
    assert_eq!(first.tools.as_ref().unwrap().len(), 100);
    let expected_pages =
        [first, page(&m, 2).await].map(|reply| serde_json::to_vec(&reply).unwrap());
    let _actor = m.registry.actor_for(&m.key).await.unwrap();
    assert_eq!(serde_json::to_vec(&head(&m).await).unwrap(), expected_head);
    assert!(serde_json::to_vec(&page(&m, 1).await).unwrap() == expected_pages[0]);

    let runtime = runtime(&m);
    let usage = || runtime.parts_for(CLASS, Cipher::None).usage().unwrap();
    let before = usage();
    let start = Instant::now();
    let mut heads = Vec::new();
    for _ in 0..50 {
        heads.push(head(&m).await);
    }
    let elapsed = start.elapsed();
    let after = usage();
    let head_bytes = after.decoded_bytes - before.decoded_bytes;
    let head_disk_bytes = after.store_read_bytes - before.store_read_bytes;
    eprintln!("50 open session.head checks: {elapsed:?}, {head_bytes} decoded bytes, {head_disk_bytes} setup bytes from disk");
    for reply in heads {
        assert_eq!(serde_json::to_vec(&reply).unwrap(), expected_head);
    }

    let before_pages = usage();
    for (ordinal, expected) in (1..=2).zip(expected_pages) {
        assert!(
            serde_json::to_vec(&page(&m, ordinal).await).unwrap() == expected,
            "page starting at ordinal {ordinal} changed bytes"
        );
    }
    let after_pages = usage();
    let page_bytes = after_pages.decoded_bytes - before_pages.decoded_bytes;
    assert_eq!(m.registry.slot_state(&m.key), Some("open"));
    assert_eq!(head_disk_bytes, 0);
    assert!(
        head_bytes < 16 * 1024,
        "50 open head checks decoded {head_bytes} setup bytes"
    );
    assert_eq!(after_pages.store_read_bytes, before_pages.store_read_bytes);
    assert!(
        page_bytes < 16 * 1024,
        "two open pages decoded {page_bytes} setup bytes"
    );
}
