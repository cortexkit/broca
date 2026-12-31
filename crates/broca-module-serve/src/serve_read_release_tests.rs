use super::*;

use broca_module::retention::RetentionService;
use broca_records::move_fence::left::{self, Left, LeftSession};
use serde_json::json;

const HISTORY: &str = "session.history";

async fn chat(name: &str) -> ChatCopy {
    let copy = ChatCopy::new(BrocaBindIdentity::new("/synthetic/project", "broca", name));
    let mut writer = Session::create(
        copy.backend(),
        copy.addr(),
        store_open::triple(&copy.bind),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    for (index, text) in ["one", "two", "three", "four", "five"]
        .into_iter()
        .enumerate()
    {
        let ordinal = index as u64 + 1;
        append_finished_turn(
            &mut writer,
            &format!("r{ordinal}"),
            text,
            ordinal,
            ordinal * 100,
        )
        .await;
    }
    writer.close().await.unwrap();
    copy
}

struct Route<'a> {
    copy: &'a ChatCopy,
    registry: Arc<LineageRegistry>,
}

impl<'a> Route<'a> {
    async fn new(copy: &'a ChatCopy) -> Self {
        let registry = Arc::new(copy.runtime().await);
        let leases = Arc::new(FileLeaseStore::new(copy.root.join("leases")));
        registry
            .set_retention_service(Arc::new(RetentionService::new(&copy.root, leases).unwrap()));
        Self { copy, registry }
    }

    async fn request(&self, method: &str, params: Value) -> Result<Value, Value> {
        let (writer, mut frames) = broca_diagnostics::channel(4, Arc::default());
        broca_test_support::wait_for(
            method,
            execute_route_request(
                RouteRequest {
                    method: method.into(),
                    params,
                },
                &writer,
                PROTOCOL_VERSION,
                1,
                1,
                1,
                &self.copy.bind,
                &BindObservation::default(),
                &self.registry,
                None,
            ),
            String::new,
        )
        .await
        .unwrap();
        let frame = frames.try_recv().expect("route sent a reply");
        let body: Value = serde_json::from_slice(&frame.body).unwrap();
        match frame.header.ty {
            FrameType::Response => Ok(body.get("result").expect("result envelope").clone()),
            FrameType::Error => Err(body),
            other => panic!("{method} sent {other:?}: {body}"),
        }
    }

    async fn head(&self) -> Value {
        self.request(OP_HEAD, json!({})).await.unwrap()
    }

    async fn refusal(&self, method: &str, params: Value, code: &str) -> Value {
        let error = self.request(method, params).await.unwrap_err();
        assert_eq!(error["code"], code, "{method}: {error}");
        error
    }
}

fn assert_revision(page: &Value, head: &Value) {
    assert_eq!(page["incarnation"], head["incarnation"]);
    assert_eq!(page["history_version"], head["history_version"]);
}

fn assert_ordinals(page: &Value, expected: &[u64]) {
    let ordinals: Vec<_> = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["ordinal"].as_u64().unwrap())
        .collect();
    assert_eq!(ordinals, expected);
}

fn next_history(form: &str, page: &Value) -> Value {
    let cursor = page["newer"].as_str().expect("a later page is available");
    json!({"form": form, "limit": 2, "cursor": cursor})
}

async fn history_walk(route: &Route<'_>, head: &Value, form: &str) -> (Value, Vec<Value>) {
    let first = json!({"form": form, "from_ordinal": 1, "limit": 2});
    let first = route.request(HISTORY, first).await.unwrap();
    let saved = next_history(form, &first);
    let second = route.request(HISTORY, saved.clone()).await.unwrap();
    let third = route
        .request(HISTORY, next_history(form, &second))
        .await
        .unwrap();
    let pages = [first, second, third];
    for (page, ordinals) in pages.iter().zip([&[1, 2][..], &[3, 4], &[5]]) {
        assert_revision(page, head);
        assert_ordinals(page, ordinals);
        assert!(page.get("head").is_none());
    }
    assert!(pages[2].get("newer").is_none());
    (
        saved,
        pages
            .into_iter()
            .map(|page| page["messages"].clone())
            .collect(),
    )
}

#[tokio::test]
async fn history_cursors_bind_identity_and_version_but_read_pins_bind_only_version() {
    let original = chat("chat").await;
    let marked = original.fork();
    let identity = Id128([33; 16]);
    marked.mark(identity, 0).await;
    let raised = marked.fork();
    raised.rewrite_history(None, 5).await;
    let foreign = chat("other-chat").await;
    assert_ne!(original.addr(), foreign.addr());
    assert_eq!(
        original.stored_head().0.incarnation,
        marked.stored_head().0.incarnation
    );
    assert_eq!(original.log_bytes(), marked.log_bytes());
    assert_eq!(marked.log_bytes(), raised.log_bytes());

    let original = Route::new(&original).await;
    let marked = Route::new(&marked).await;
    let raised = Route::new(&raised).await;
    let foreign = Route::new(&foreign).await;
    let old_head = original.head().await;
    let marked_head = marked.head().await;
    let raised_head = raised.head().await;
    let foreign_head = foreign.head().await;
    assert_ne!(old_head["incarnation"], marked_head["incarnation"]);
    assert_eq!(marked_head["incarnation"], hex(&identity.0));
    assert_eq!(marked_head["history_version"], old_head["history_version"]);
    assert_eq!(raised_head["incarnation"], marked_head["incarnation"]);
    let prior_high = [&old_head, &marked_head]
        .map(|head| head["history_version"].as_u64().unwrap())
        .into_iter()
        .max()
        .unwrap();
    assert!(raised_head["history_version"].as_u64().unwrap() > prior_high);
    assert_ne!(foreign_head["incarnation"], old_head["incarnation"]);
    assert_eq!(foreign_head["history_version"], old_head["history_version"]);
    for head in [&old_head, &marked_head, &raised_head, &foreign_head] {
        assert_eq!(head["last_ordinal"], 5);
    }

    for form in ["raw", "display"] {
        let (old_token, old_messages) = history_walk(&original, &old_head, form).await;
        let (marked_token, marked_messages) = history_walk(&marked, &marked_head, form).await;
        let (_, raised_messages) = history_walk(&raised, &raised_head, form).await;
        assert_eq!(old_messages, marked_messages);
        assert_eq!(marked_messages, raised_messages);
        // The foreign chat accepts a token minted at its own identical page boundary.
        history_walk(&foreign, &foreign_head, form).await;
        marked
            .refusal(HISTORY, old_token.clone(), "cursor_expired")
            .await;
        foreign.refusal(HISTORY, old_token, "cursor_expired").await;
        raised
            .refusal(HISTORY, marked_token, "cursor_expired")
            .await;
    }

    let first = original
        .request(OP_READ, json!({"from_ordinal": 1, "limit": 1}))
        .await
        .unwrap();
    assert_revision(&first, &old_head);
    assert_ordinals(&first, &[1]);
    assert_eq!(first["head"], old_head["head"]);
    let version = &first["history_version"];
    for params in [
        json!({"from_ordinal": 2, "limit": 1, "history_version": version}),
        json!({"after_mid": first["messages"][0]["mid"], "limit": 1, "history_version": version}),
    ] {
        let old_page = original.request(OP_READ, params.clone()).await.unwrap();
        assert_ordinals(&old_page, &[2]);
        let marked_page = marked.request(OP_READ, params.clone()).await.unwrap();
        assert_eq!(marked_page["messages"], old_page["messages"]);
        assert_revision(&marked_page, &marked_head);
        assert_eq!(marked_page["head"], marked_head["head"]);
        assert_eq!(
            marked_page["head"]["incarnation"],
            marked_head["incarnation"]
        );
        raised.refusal(OP_READ, params, "history_changed").await;
    }
    let raised_page = raised
        .request(
            OP_READ,
            json!({
                "after_mid": first["messages"][0]["mid"], "limit": 1,
                "history_version": raised_head["history_version"],
            }),
        )
        .await
        .unwrap();
    assert_revision(&raised_page, &raised_head);
    assert_ordinals(&raised_page, &[2]);
}

fn release_expect(head: &Value) -> Value {
    json!({"expect": {
        "incarnation": head["incarnation"],
        "history_version": head["history_version"],
        "last_ordinal": head["last_ordinal"],
    }})
}

fn assert_identity_only(old: &Value, current: &Value, identity: Id128) {
    assert_eq!(current["incarnation"], hex(&identity.0));
    assert_ne!(old["incarnation"], current["incarnation"]);
    assert_eq!(old["history_version"], current["history_version"]);
    assert_eq!(old["last_ordinal"], current["last_ordinal"]);
    assert_eq!(current["last_ordinal"], 5);
}

#[tokio::test]
async fn conditional_release_refuses_displaced_revision_in_actor() {
    let original = chat("actor").await;
    let old = Route::new(&original).await.head().await;
    let replacement = original.fork();
    let identity = Id128([34; 16]);
    replacement.mark(identity, 0).await;
    let route = Route::new(&replacement).await;
    route.registry.actor_for(&replacement.bind).await.unwrap();
    assert_eq!(route.registry.slot_state(&replacement.bind), Some("open"));
    let current = route.head().await;
    assert_identity_only(&old, &current, identity);
    let read = json!({"from_ordinal": 1, "limit": 5});
    let before = route.request(OP_READ, read.clone()).await.unwrap();
    assert_revision(&before, &current);
    assert_ordinals(&before, &[1, 2, 3, 4, 5]);

    let error = route
        .refusal(OP_RELEASE, release_expect(&old), "revision_changed")
        .await;
    assert_eq!(error["detail"]["head"], current);
    assert_eq!(route.head().await, current);
    assert_eq!(route.request(OP_READ, read).await.unwrap(), before);
    assert_eq!(
        route
            .request(OP_RELEASE, release_expect(&current))
            .await
            .unwrap(),
        json!({"state": "deleted"})
    );
    assert!(replacement
        .backend()
        .read_stored_head(&replacement.addr())
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn conditional_release_refuses_displaced_revision_in_left_session() {
    let original = chat("left").await;
    let old = Route::new(&original).await.head().await;
    let left_copy = original.fork();
    let identity = Id128([35; 16]);
    left_copy.mark(identity, 0).await;
    // The left mark fences ordinary reads. Use the same stored bytes without the mark to
    // obtain the ordinary head and read the complete transcript.
    let control = left_copy.fork();
    let control = Route::new(&control).await;
    let current = control.head().await;
    assert_identity_only(&old, &current, identity);
    let read = json!({"from_ordinal": 1, "limit": 5});
    let transcript = control.request(OP_READ, read.clone()).await.unwrap();
    assert_revision(&transcript, &current);
    assert_ordinals(&transcript, &[1, 2, 3, 4, 5]);

    let stored = |copy: &ChatCopy| {
        (
            copy.backend()
                .read_stored_head(&copy.addr())
                .unwrap()
                .unwrap(),
            copy.log_bytes(),
        )
    };
    let before = stored(control.copy);
    assert_eq!(stored(&left_copy), before);
    let physical = left_copy.stored_head().0.incarnation;
    let triple = store_open::triple(&left_copy.bind);
    let mark = Left::new(
        LeftSession {
            project_root: triple.project_root,
            harness: triple.harness,
            session: triple.session,
        },
        "moved-elsewhere",
        "left-chat",
        600,
        hex(&physical.0),
        false,
    )
    .with_history(Some(&hex(&identity.0)));
    left::write_left(&left_copy.root, &left_copy.addr().0, &mark).unwrap();
    let route = Route::new(&left_copy).await;
    let head_refusal = route.refusal(OP_HEAD, json!({}), "session_left").await;
    let read_refusal = route.refusal(OP_READ, read.clone(), "session_left").await;

    let error = route
        .refusal(OP_RELEASE, release_expect(&old), "revision_changed")
        .await;
    assert_eq!(error["detail"]["head"], current);
    assert_eq!(
        route.refusal(OP_HEAD, json!({}), "session_left").await,
        head_refusal
    );
    assert_eq!(
        route.refusal(OP_READ, read, "session_left").await,
        read_refusal
    );
    assert_eq!(stored(&left_copy), before);
    assert_eq!(
        left::read_history(
            &left_copy.root,
            &left_copy.addr().0,
            Some(&hex(&identity.0))
        )
        .unwrap(),
        Some(mark)
    );
    assert_eq!(route.registry.slot_state(&left_copy.bind), None);

    assert_eq!(
        route
            .request(OP_RELEASE, release_expect(&current))
            .await
            .unwrap(),
        json!({"state": "deleted"})
    );
    assert!(left_copy
        .backend()
        .read_stored_head(&left_copy.addr())
        .unwrap()
        .is_none());
    assert_eq!(route.registry.slot_state(&left_copy.bind), None);
}
