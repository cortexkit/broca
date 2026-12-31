use super::*;

#[test]
fn fork_sessions_are_named_after_their_head() {
    let head = BindIdentity::new("/p", "opencode", "ses_head");
    let fork = fork_session(&head, "fork-0123456789abcdef0123456789abcdef");
    assert_eq!(
        fork.session,
        "ses_head:fork:fork-0123456789abcdef0123456789abcdef"
    );
    assert_eq!(
        (fork.project_root.clone(), fork.harness.clone()),
        (head.project_root.clone(), head.harness.clone())
    );
    assert_eq!(
        head_of(&fork, "fork-0123456789abcdef0123456789abcdef"),
        head
    );
    assert_eq!(
        fork_of(&fork),
        Some((head.clone(), "fork-0123456789abcdef0123456789abcdef"))
    );
    assert_eq!(fork_of(&head), None);
    assert_eq!(fork_of(&fork_session(&head, "a-name-of-its-own")), None);
}

#[test]
fn only_minted_fork_ids_name_a_session() {
    let session = BindIdentity::new("project", "harness", "session");
    let minted = mint_fork_id(&session, "run").unwrap();
    assert!(minted_fork_id(&minted), "{minted}");
    assert_ne!(minted, mint_fork_id(&session, "run").unwrap());
    for foreign in [
        "",
        "fork-",
        "fork-0123456789ABCDEF0123456789abcdef",
        "fork-0123456789abcdef0123456789abcde",
        "fork-0123456789abcdef0123456789abcdef0",
        "../fork-0123456789abcdef0123456789abcdef",
        "x-0123456789abcdef0123456789abcdef",
    ] {
        assert!(!minted_fork_id(foreign), "{foreign}");
    }
}

#[test]
fn account_refusals_carry_the_contract_detail() {
    let held = ForkError::AccountHeld {
        routing_code: None,
        mismatch: Some("credential".into()),
        retry_after_s: None,
    };
    assert_eq!(held.code(), "fork_account_held");
    assert_eq!(held.detail(), Some(json!({"mismatch": "credential"})));
    assert_eq!(
        held.message(),
        "the head's account is held; retry later",
        "no time was named"
    );
    for (seconds, wait) in [
        (30, "30 seconds"),
        (900, "15 minutes"),
        (18_000, "5 hours"),
        (518_400, "6 days"),
    ] {
        let held = ForkError::AccountHeld {
            routing_code: Some("account_hold".into()),
            mismatch: None,
            retry_after_s: Some(seconds),
        };
        assert_eq!(
            held.detail(),
            Some(
                json!({"routing_code": "account_hold", "retry_after_s": seconds,
                "retry_after_secs": seconds as f64})
            )
        );
        assert_eq!(
            held.message(),
            format!("the head's account is held; retry in {wait}")
        );
    }
    let blocked = ForkError::AccountBlocked {
        routing_code: "no_account".into(),
    };
    assert_eq!(
        blocked.detail(),
        Some(json!({"routing_code": "no_account"}))
    );
    assert_eq!(ForkError::UnknownFork.detail(), None);
}

/// Without a cause the list is withdrawn, and only then the message says so.
#[test]
fn a_withdrawn_list_refuses_an_ask_as_the_contract_words_it() {
    let refusal = |cause: Option<&str>| {
        let cause = cause.map(str::to_owned);
        ForkError::CatalogWithdrawn(CatalogWithdrawn { cause })
    };
    let withdrawn = refusal(None);
    assert_eq!(withdrawn.code(), "catalog_withdrawn");
    assert_eq!(withdrawn.detail(), Some(json!({})));
    assert!(withdrawn.message().contains("withdrawn"));
    let unreadable = refusal(Some("trust_record_unreadable"));
    assert_eq!(
        unreadable.detail(),
        Some(json!({"cause": "trust_record_unreadable"}))
    );
    assert!(!unreadable.message().contains("withdrawn"));
}

/// An ask's hint lowers its answer's effort through the provider's rule, read from the render
/// config the base's run froze; a run with none lowers nothing.
#[test]
fn an_ask_lowers_its_effort_from_the_base_runs_frozen_config() {
    use broca_provider::variant::{FrozenVariant, VariantRequest};
    let mut opus = broca_provider::families::anthropic_apikey_frozen_config("claude-opus-5-5");
    opus.effort_change_cache = true;
    opus.variant = Some(FrozenVariant {
        name: "high".into(),
        request: VariantRequest::Anthropic {
            thinking: Some(json!({"type": "adaptive"})),
            effort: Some("high".into()),
        },
    });
    let frozen = serde_json::to_value(&opus).unwrap();
    assert_eq!(lowered_effort(&frozen, "low").as_deref(), Some("low"));
    assert_eq!(lowered_effort(&frozen, "high"), None);
    assert_eq!(lowered_effort(&Value::Null, "low"), None);
}

#[test]
fn a_numbered_base_recorded_before_answer_cleaning_replays_raw_text() {
    let recorded: Value = serde_json::from_str(include_str!(
        "fork_answer_tests/numbered_base_before_cleanup.json"
    ))
    .unwrap();
    let base: Base = serde_json::from_value(recorded.clone()).unwrap();
    assert!(base.config.render_tags);
    assert!(!base.answer_cleaned);
    assert_eq!(serde_json::to_value(&base).unwrap(), recorded);

    let raw = "§57481§ Yes, §3§ it does.";
    let stored = crate::fork_state::StoredAnswer {
        answer: raw.into(),
        finish: "end_turn".into(),
        usage: usage_value(&RunUsage::default()),
        effort_applied: None,
        at_ms: 0,
    };
    let key = BindIdentity::new("/p", "runner", "head");
    let reply = stored_reply(&key, &stored, base.answer_cleaned).unwrap();
    assert_eq!(serde_json::to_value(reply).unwrap()["answer"], raw);
}

#[test]
fn note_free_fork_matches_the_0149_primary_and_actual_fallback_bytes() {
    use broca_protocol::{CallOptions, ContentBlock, Message, ModelHandle, Role};
    use broca_provider::{
        families::anthropic_apikey_frozen_config,
        wire::{FrozenRenderConfig, RefusalFallbackConfig},
    };
    let mut primary = anthropic_apikey_frozen_config("claude-opus-5-5");
    let mut fallback = anthropic_apikey_frozen_config("claude-opus-4-8");
    primary.cache = None;
    fallback.cache = None;
    let source = ModelHandle::new("anthropic", "claude-opus-5-5");
    let target = ModelHandle::new("anthropic", "claude-opus-4-8");
    let mut opts = CallOptions::new(vec![Message::new(
        Role::User,
        vec![ContentBlock::Text {
            text: "fork question".into(),
        }],
    )]);
    opts.target_model = Some(source.clone());
    let config = |frozen: &FrozenRenderConfig| {
        serde_json::from_value(json!({"model":source,"tools":[],"tool_choice":broca_protocol::request::ToolChoice::Auto,"generation":broca_protocol::request::GenerationConfig::default(),"response_format":broca_protocol::request::ResponseFormat::default(),"context_epoch":0,"renderer_version":2,"frozen_render_config":frozen})).unwrap()
    };
    let primary_pin = br#"{"max_tokens":2048,"messages":[{"content":[{"text":"fork question","type":"text"}],"role":"user"}],"model":"claude-opus-5-5","stream":true,"system":[]}"#;
    assert_eq!(render(&config(&primary), &opts).unwrap(), primary_pin);
    primary.refusal_fallback = Some(Box::new(RefusalFallbackConfig {
        model: target.clone(),
        context_limit: None,
        frozen: fallback,
    }));
    assert_eq!(render(&config(&primary), &opts).unwrap(), primary_pin);
    opts.target_model = Some(target);
    // 0.4.149's no-media fork helper incorrectly selected the primary for a routed retry.
    // The pin is the exact body its fallback renderer sent, not that incorrect reconstruction.
    let fallback_pin = br#"{"max_tokens":2048,"messages":[{"content":[{"text":"fork question","type":"text"}],"role":"user"}],"model":"claude-opus-4-8","stream":true,"system":[]}"#;
    assert_eq!(render(&config(&primary), &opts).unwrap(), fallback_pin);
}

/// A fork's session names the parts its head's chat depends on, before it exists; and a head
/// that was left has no forks any more.
#[tokio::test]
async fn a_fork_names_its_heads_earlier_parts() {
    use broca_records::move_fence::left::{write_left, Left, LeftSession};
    use broca_session_store::head::{EarlierPart, SessionBeginning, SessionStart};
    use broca_session_store::keys::DeploymentKey;
    use broca_session_store::session::{PartRef, PartThrough};

    struct NoRuns;
    #[async_trait::async_trait]
    impl crate::executor::RunExecutor for NoRuns {}

    let root =
        broca_test_support::scratch_root().join(format!("fork-part-names-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let deployment = || DeploymentKey::new(1, &[7; 32]);
    let head = BindIdentity::new(root.join("project"), "runner", "head");
    let addr = SessionAddr(broca_core::session_addr(&head));
    let live = LocalBackend::new(root.join("empty"));
    let empty = Session::create(
        &live,
        addr.clone(),
        crate::store_open::triple(&head),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    let part = |store: &str, address: &str, first: u64| EarlierPart {
        store: store.into(),
        part: PartRef {
            locator: format!("p1.{address}.{}", "a".repeat(64)),
            incarnation: "b".repeat(32),
            position: "s1.9".into(),
            first,
            tag_before: 0,
            through: PartThrough {
                ordinal: first,
                mid: format!("m{first}"),
                tag_checkpoint: 0,
            },
        },
    };
    let ours = "0123456789abcdef";
    let session = empty
        .stage_replacement(
            LocalBackend::for_state_root(StorageClass::Durable.store_root(&root), &root),
            1,
            Some(SessionBeginning {
                start: SessionStart {
                    first_ordinal: 3,
                    tag_before: 0,
                },
                earlier: vec![
                    part("thalamus-harness", "fedcba9876543210", 1),
                    part("broca", ours, 2),
                ],
            }),
        )
        .await
        .unwrap();
    let incarnation = broca_session_store::codec::hex(&session.head().incarnation.0);
    session.close().await.unwrap();
    let runtime = Arc::new(
        StoreRuntime::open(
            &root,
            deployment(),
            Arc::new(NoRuns),
            std::time::Duration::from_secs(600),
        )
        .await
        .unwrap(),
    );
    broca_records::part_names::finish(&root).unwrap();
    let forks = ForkManager::new(runtime, broca_core::Clock::default());
    let read = forks.head(&head).await.unwrap().unwrap();
    let fork = fork_session(&head, "fork-0123456789abcdef0123456789abcdef");
    drop(forks.create_session(&read, &fork, "run").await.unwrap());
    let names = |part: &str| {
        broca_records::part_names::list(&root, part)
            .unwrap()
            .unwrap()
    };
    assert_eq!(names(ours), [broca_core::session_addr(&fork)]);
    assert!(names("fedcba9876543210").is_empty());

    write_left(
        &root,
        &addr.0,
        &Left::new(
            LeftSession {
                project_root: head.project_root.display().to_string(),
                harness: head.harness.clone(),
                session: head.session.clone(),
            },
            "move-one",
            "leave-one",
            1,
            incarnation,
            false,
        ),
    )
    .unwrap();
    assert_eq!(forks.head(&head).await.err(), Some(ForkError::SessionLeft));
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn transient_logs_fixed_sentence_with_operation_and_error_fields() {
    let session = BindIdentity::new("project", "harness", "session");
    let capture = broca_test_support::LogCapture::new();
    let error = capture.in_scope(|| {
        transient(
            &session,
            Some("run-1"),
            "read the head",
            "broca could not read this fork. Try again.",
            "store read failed",
        )
    });
    assert!(matches!(error, ForkError::Transient(_)));
    let events = capture.events();
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].target, "fork");
    assert_eq!(events[0].level, tracing::Level::WARN);
    assert_eq!(events[0].message(), "fork operation failed");
    assert_eq!(
        events[0].fields.get("operation").map(String::as_str),
        Some("read the head")
    );
    assert!(events[0]
        .fields
        .get("error")
        .is_some_and(|e| e.contains("store read failed")));
}

async fn cut_test_forks(name: &str) -> (std::path::PathBuf, ForkManager, BindIdentity) {
    struct NoRuns;
    #[async_trait::async_trait]
    impl crate::executor::RunExecutor for NoRuns {}

    let root =
        broca_test_support::scratch_root().join(format!("fork-cut-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let runtime = StoreRuntime::open(
        &root,
        broca_session_store::keys::DeploymentKey::new(1, &[7; 32]),
        Arc::new(NoRuns),
        std::time::Duration::from_secs(600),
    )
    .await
    .unwrap();
    let forks = ForkManager::new(Arc::new(runtime), broca_core::Clock::default());
    let head = BindIdentity::new(root.join("project"), "runner", "head");
    (root, forks, head)
}

fn cut_test_slot(forks: &ForkManager, head: &BindIdentity, fork_id: &str) -> Arc<ForkSlot> {
    let key = fork_session(head, fork_id);
    let addr = broca_core::session_addr(&key);
    let slot = Arc::new(ForkSlot {
        addr: addr.clone(),
        key,
        open: Arc::clone(&forks.open),
        loaded: tokio::sync::Mutex::new(None),
        question: watch::channel(SlotQuestion::Idle).0,
    });
    forks
        .open
        .lock()
        .unwrap()
        .insert(addr, Arc::downgrade(&slot));
    slot
}

/// A stop waits up to its deadline for a question to finish preparing.
#[tokio::test]
async fn a_question_still_being_prepared_is_reported_as_not_stopped() {
    let (root, forks, head) = cut_test_forks("preparing").await;
    let other = BindIdentity::new(root.join("project"), "runner", "other");
    let fork_id = "fork-0123456789abcdef0123456789abcdef";
    let slot = cut_test_slot(&forks, &head, fork_id);
    let other_slot = cut_test_slot(&forks, &other, fork_id);
    let loaded = slot.loaded.lock().await;
    let mut preparing = Question::preparing(&slot.question);
    let other_question = Question::preparing(&other_slot.question);
    let began = tokio::time::Instant::now();
    let deadline = began + std::time::Duration::from_millis(200);
    let items = forks.cut_asks(&head, deadline).await;
    assert!(began.elapsed() >= std::time::Duration::from_millis(200));
    assert_eq!(
        serde_json::to_value(&items).unwrap(),
        json!([{"kind": "side_question", "id": fork_id, "label": "Side question",
            "outcome": "could_not_stop",
            "reason": "it was still being prepared when the time was up"}])
    );
    let soon = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    let mut cutting = Box::pin(forks.cut_asks(&head, soon));
    assert!(futures::poll!(&mut cutting).is_pending());
    let active = preparing.admit();
    assert_eq!(
        serde_json::to_value(cutting.await).unwrap(),
        json!([{"kind": "side_question", "id": fork_id, "label": "Side question",
            "outcome": "stopped"}])
    );
    assert!(active.cancel.is_cancelled());
    drop(preparing);
    assert!(forks.cut_asks(&head, soon).await.is_empty());
    drop(other_question);
    drop(loaded);
    drop(slot);
    drop(other_slot);
    drop(forks);
    std::fs::remove_dir_all(&root).unwrap();
}

#[tokio::test]
async fn stop_all_omits_an_idle_fork_even_when_its_slot_is_locked() {
    let (root, forks, head) = cut_test_forks("idle").await;
    let slot = cut_test_slot(&forks, &head, "fork-0123456789abcdef0123456789abcdef");
    let loading = slot.loaded.lock().await;
    let items = forks.cut_asks(&head, tokio::time::Instant::now()).await;
    assert!(items.is_empty(), "a load is not a question: {items:?}");
    drop(loading);
    drop(slot);
    drop(forks);
    std::fs::remove_dir_all(&root).unwrap();
}
