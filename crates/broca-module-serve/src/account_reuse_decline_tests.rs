//! Why a fresh run did not reuse its session's previous account when routing gave no answer:
//! each condition [`AccountReuse::selection`] checks has its own reason, and the
//! `routing_unavailable` warning names it.

use super::*;
use broca_protocol::caller::RunFinishReason;
use broca_session_store::fold::operations::Operations;
use broca_session_store::record::{Record, RunEnd, RunStart};

const PREVIOUS: &str = "opaque-previous-credential";
const PREVIOUS_ACCOUNT: &str = "acct-previous";

/// The selection a routed anthropic subscription run froze.
fn routed_selection() -> Value {
    json!({
        "credential_id": PREVIOUS,
        "resolved_credential_id": PREVIOUS,
        "account_ref": PREVIOUS_ACCOUNT,
        "auth_method": "oauth",
        "account_decision": {"path": "routed", "admission_id": "adm-previous", "decision_id": "acd-previous"},
    })
}

/// A previous run that started with `selection` on `provider`, and ended with `error` (none
/// for a run that completed).
#[derive(Clone)]
struct Previous {
    provider: &'static str,
    model: &'static str,
    selection: Option<Value>,
    run_choices: Option<Value>,
    error: Option<Value>,
}

impl Default for Previous {
    fn default() -> Self {
        Self {
            provider: "anthropic",
            model: "fixture-model",
            selection: Some(routed_selection()),
            run_choices: None,
            error: None,
        }
    }
}

impl Previous {
    fn fold(&self) -> Run {
        let start = RunStart {
            run_id: "previous".into(),
            model: broca_protocol::request::ModelHandle::new(self.provider, self.model),
            setup: Vec::new(),
            renderer_version: 1,
            submission_id: None,
            send_id: None,
            request_identity_digest: None,
            ts_ms: None,
            written_at_ms: None,
            session_class: None,
            retention_secs: None,
            title: None,
            context_limit: None,
            service_tier: None,
            route_decision_id: None,
            compaction_plan_version: None,
            auth_selection: self.selection.clone(),
            run_choices: self.run_choices.clone(),
            origin: None,
            principal: None,
            scope: None,
            hooks: None,
            keep_warm: None,
            on_restart: None,
            seeded: None,
            refusal_schedule: None,
            imported_ids: None,
            render_identity: None,
            model_follow: None,
            refuse_spend_limit: None,
            message_marks: None,
            named_speaker: None,
            kept_notice: None,
        };
        let end = RunEnd {
            run_id: start.run_id.clone(),
            reason: if self.error.is_some() {
                RunFinishReason::Error
            } else {
                RunFinishReason::Completed
            },
            usage: None,
            ts_ms: None,
            retries_used: 0,
            interrupt_reason: None,
            error: self
                .error
                .as_ref()
                .map(broca_protocol::json::Json::from_value),
        };
        let mut operations = Operations::default();
        operations
            .apply(&Record::RunStart(Box::new(start)))
            .unwrap();
        operations.apply(&Record::RunEnd(end)).unwrap();
        operations.run.expect("the fold keeps the previous run")
    }
}

/// The vault listing broca holds, with the previous credential in `state`, or without it.
fn cache(previous_state: Option<&str>) -> ListingCache {
    let mut rows = vec![anthropic("oauth:anthropic:other", "acct-other")];
    if let Some(state) = previous_state {
        let mut previous = anthropic(PREVIOUS, PREVIOUS_ACCOUNT);
        previous.state = state.into();
        rows.push(previous);
    }
    let cache = ListingCache::default();
    cache.store(ScopedList {
        credentials: rows,
        grants: 1,
        grant_tuples: Vec::new(),
        view: "vault-view-1".into(),
    });
    cache
}

/// What the fresh send asks for; the default is a worker's plain send with no auth hints.
#[derive(Default)]
struct Send {
    pool: Option<&'static str>,
    decision_id: Option<&'static str>,
    credential_id: Option<&'static str>,
    account_route: Option<broca_protocol::request::AccountRoute>,
    service_tier: Option<&'static str>,
    /// The caller's pinned method and the account it named.
    pin: Option<(AuthMethod, &'static str)>,
}

fn inputs<'a>(
    send: &'a Send,
    static_credential: &'a CredentialId,
    session: &'a BindIdentity,
) -> ChoiceInputs<'a> {
    ChoiceInputs {
        catalog_serves: &|_: &str| true,
        account_route: send.account_route.as_ref(),
        pool: send.pool,
        credential_id: send.credential_id,
        service_tier: send.service_tier,
        decision_id: send.decision_id,
        hold_cap: Default::default(),
        conversation_key: None,
        inherited_conversation_key: None,
        static_credential,
        caller_named_account: send.pin.is_some(),
        model: "fixture-model",
        session,
        send_id: Some("fixture-send"),
        run_id: "fresh-run",
        initial_input_bytes: 0,
        head_turn: false,
        warm_credential: None,
    }
}

fn static_credential(send: &Send) -> CredentialId {
    match send.pin {
        Some((method, account)) => {
            CredentialId::parse(&format!("{}:anthropic:{account}", method.as_token())).unwrap()
        }
        None => CredentialId::parse("oauth:anthropic").unwrap(),
    }
}

/// What [`AccountReuse::selection`] answers for a fresh send after `previous`, checked against
/// `listing` (none: broca holds no listing).
fn decide(
    previous: &Previous,
    listing: Option<&ListingCache>,
    send: &Send,
) -> Result<(AuthSelection, AuthMethod), ReuseDecline> {
    let run = previous.fold();
    let empty = ListingCache::default();
    let reuse = AccountReuse {
        previous: &run,
        previous_config: None,
        caller_method: send.pin.map(|(method, _)| method),
        clock: None,
        listing: listing.unwrap_or(&empty),
    };
    let static_credential = static_credential(send);
    let session = session();
    reuse.selection(&inputs(send, &static_credential, &session), false)
}

fn declined(previous: Previous, listing: Option<&ListingCache>, send: Send) -> &'static str {
    match decide(&previous, listing, &send) {
        Ok((selection, _)) => panic!("expected a decline, reused {}", selection.credential_id),
        Err(declined) => declined.as_str(),
    }
}

#[test]
fn chatgpt_reuse_reads_the_applied_level_for_the_exact_credential() {
    let mut config: broca_records::record::RunConfig = serde_json::from_value(json!({
        "model":{"provider_module_id":"openai","model_id":"fixture"},
        "tools":[], "tool_choice":{"type":"auto"}, "generation":{},
        "response_format":{"type":"text"}, "context_epoch":0, "renderer_version":1,
        "auth_selection":{
            "credential_id":"chatgpt:openai", "resolved_credential_id":"chatgpt-old",
            "account_ref":"account", "auth_method":"chatgpt"
        },
        "frozen_render_config":{"service_tier":"priority"}
    }))
    .unwrap();
    let selected = config.auth_selection.clone().unwrap();
    let mut run = Previous::default().fold();
    assert!(previous_chatgpt_tier_matches(
        Some(&config),
        &run,
        &selected,
        "fast"
    ));
    config.frozen_render_config["service_tier_applied"] = json!("ultrafast");
    assert!(!previous_chatgpt_tier_matches(
        Some(&config),
        &run,
        &selected,
        "fast"
    ));
    assert!(previous_chatgpt_tier_matches(
        Some(&config),
        &run,
        &selected,
        "ultrafast"
    ));
    run.refrozen_render = Some(json!({"render_config":{"service_tier_applied":"fast"}}));
    assert!(previous_chatgpt_tier_matches(
        Some(&config),
        &run,
        &selected,
        "fast"
    ));
    let mut moved = selected.clone();
    moved.resolved_credential_id = Some("chatgpt-new".into());
    run.refrozen_auth = Some(serde_json::to_value(moved).unwrap());
    assert!(!previous_chatgpt_tier_matches(
        Some(&config),
        &run,
        &selected,
        "fast"
    ));
    assert!(!previous_chatgpt_tier_matches(
        None, &run, &selected, "fast"
    ));
}

/// The fixture the decline cases vary: a completed routed run on a still-listed credential is
/// reused, so each case below declines for the one thing it changes.
#[test]
fn a_completed_routed_run_on_a_listed_credential_is_reused() {
    let listing = cache(Some("active"));
    let (selection, method) =
        decide(&Previous::default(), Some(&listing), &Send::default()).unwrap();
    assert_eq!(selection.credential_id, PREVIOUS);
    assert_eq!(method, AuthMethod::Oauth);
    // A caller naming the previous account by its exact credential keeps it too.
    let pinned = Send {
        pin: Some((AuthMethod::Oauth, PREVIOUS_ACCOUNT)),
        ..Send::default()
    };
    let previous = Previous {
        selection: Some(json!({
            "credential_id": format!("oauth:anthropic:{PREVIOUS_ACCOUNT}"),
            "account_ref": PREVIOUS_ACCOUNT,
            "auth_method": "oauth",
            "account_decision": {"path": "unreachable"},
        })),
        ..Previous::default()
    };
    let listing = ListingCache::default();
    listing.store(ScopedList {
        credentials: vec![anthropic(
            &format!("oauth:anthropic:{PREVIOUS_ACCOUNT}"),
            PREVIOUS_ACCOUNT,
        )],
        grants: 1,
        grant_tuples: Vec::new(),
        view: "vault-view-1".into(),
    });
    assert!(decide(&previous, Some(&listing), &pinned).is_ok());
}

#[test]
fn different_catalog_or_routing_model_declines_account_reuse() {
    let listing = cache(Some("active"));
    let mut previous = Previous::default();
    assert!(decide(&previous, Some(&listing), &Send::default()).is_ok());
    previous.model = "another-model";
    assert_eq!(
        declined(previous, Some(&listing), Send::default()),
        "other_model"
    );

    let previous = Previous {
        run_choices: Some(
            json!({"config":{"account_route":{"provider":"anthropic","model":"pool-a"}}}),
        ),
        ..Previous::default()
    };
    let routed = |model| Send {
        account_route: Some(broca_protocol::request::AccountRoute::new(
            "anthropic",
            model,
        )),
        ..Send::default()
    };
    assert!(decide(&previous, Some(&listing), &routed("pool-a")).is_ok());
    // The same pool can hold several models of the catalog.
    let other_model = Previous {
        model: "another-model",
        ..previous.clone()
    };
    assert_eq!(
        declined(other_model, Some(&listing), routed("pool-a")),
        "other_model"
    );
    assert_eq!(
        declined(previous, Some(&listing), routed("pool-b")),
        "other_model"
    );
}

#[test]
fn each_send_constraint_declines_with_its_own_reason() {
    let listing = cache(Some("active"));
    let cases: [(Send, &str); 5] = [
        (
            Send {
                pool: Some("team"),
                ..Send::default()
            },
            "pool",
        ),
        (
            Send {
                decision_id: Some("acd-caller"),
                ..Send::default()
            },
            "decision_id",
        ),
        (
            Send {
                credential_id: Some("oauth:anthropic:other"),
                ..Send::default()
            },
            "credential_pin",
        ),
        (
            Send {
                pin: Some((AuthMethod::ApiKey, "work")),
                ..Send::default()
            },
            "method_pin",
        ),
        (
            Send {
                pin: Some((AuthMethod::Oauth, "acct-other")),
                ..Send::default()
            },
            "account_pin",
        ),
    ];
    for (send, reason) in cases {
        assert_eq!(declined(Previous::default(), Some(&listing), send), reason);
    }
}

#[test]
fn a_different_provider_or_routing_provider_declines() {
    let listing = cache(Some("active"));
    let other = Previous {
        provider: "openai",
        ..Previous::default()
    };
    assert_eq!(
        declined(other, Some(&listing), Send::default()),
        "other_provider"
    );
    let routed_elsewhere = Previous {
        run_choices: Some(json!({"config": {"account_route": {"provider": "anthropic-platform"}}})),
        ..Previous::default()
    };
    assert_eq!(
        declined(routed_elsewhere, Some(&listing), Send::default()),
        "other_routing_provider"
    );
}

#[test]
fn a_previous_selection_routing_did_not_make_declines() {
    let listing = cache(Some("active"));
    let missing = Previous {
        selection: None,
        ..Previous::default()
    };
    assert_eq!(
        declined(missing, Some(&listing), Send::default()),
        "no_auth_selection"
    );
    for decision in [
        json!({"path": "pinned"}),
        json!({"path": "disabled"}),
        Value::Null,
    ] {
        let mut selection = routed_selection();
        selection["account_decision"] = decision.clone();
        if decision.is_null() {
            selection
                .as_object_mut()
                .unwrap()
                .remove("account_decision");
        }
        let previous = Previous {
            selection: Some(selection),
            ..Previous::default()
        };
        assert_eq!(
            declined(previous, Some(&listing), Send::default()),
            "not_routed",
            "{decision}"
        );
    }
    let mut selection = routed_selection();
    selection["auth_method"] = json!("carrier-pigeon");
    let unknown = Previous {
        selection: Some(selection),
        ..Previous::default()
    };
    assert_eq!(
        declined(unknown, Some(&listing), Send::default()),
        "unknown_method"
    );
}

#[test]
fn a_previous_credential_broca_cannot_use_now_declines() {
    assert_eq!(
        declined(Previous::default(), None, Send::default()),
        "no_listing"
    );
    let listing = cache(None);
    assert_eq!(
        declined(Previous::default(), Some(&listing), Send::default()),
        "credential_not_listed"
    );
    let listing = cache(Some("needs_reauth"));
    assert_eq!(
        declined(Previous::default(), Some(&listing), Send::default()),
        "credential_unusable"
    );
}

#[test]
fn a_previous_run_ending_on_an_account_wall_declines() {
    let listing = cache(Some("active"));
    for error in [
        json!({"class": "transient", "message": "quota reached",
            "provider_code": "account_limit_exhausted", "resets_at_ms": u64::MAX,
            "account_ref": PREVIOUS_ACCOUNT, "credential_id": PREVIOUS}),
        json!({"class": "permanent", "message": "the provider refused the credential",
            "provider_code": "credential_refused", "credential_id": PREVIOUS}),
    ] {
        let previous = Previous {
            error: Some(error.clone()),
            ..Previous::default()
        };
        assert_eq!(
            declined(previous, Some(&listing), Send::default()),
            "account_wall",
            "{error}"
        );
    }
}

/// Run `choose_account_with_reuse` for a worker-shaped send after a routed run, with routing
/// silent past the admission budget or unreachable, and return the refusal warning's fields.
async fn refusal_warning(
    routing: Arc<FakeRouting>,
    previous: Option<&Previous>,
    send: Send,
) -> BTreeMap<String, String> {
    let client = client(&routing);
    let static_credential = static_credential(&send);
    let listing = cache(Some("active"));
    let run = previous.map(Previous::fold);
    let reuse = run.as_ref().map(|run| AccountReuse {
        previous: run,
        previous_config: None,
        caller_method: send.pin.map(|(method, _)| method),
        clock: None,
        listing: &listing,
    });
    let snapshot = listing.get().unwrap().0;
    let session = session();
    let (choice, events) = broca_test_support::capture_logs(choose_account_with_reuse(
        &client,
        inputs(&send, &static_credential, &session),
        async { Some(snapshot) },
        tokio::time::Instant::now() + ADMISSION_BUDGET,
        reuse,
    ))
    .await;
    assert!(
        matches!(choice, Err(ChoiceRefusal::Unavailable(_))),
        "{choice:?}"
    );
    events
        .into_iter()
        .find(|event| {
            event.level == tracing::Level::WARN
                && event.message().contains("refused routing_unavailable")
        })
        .expect("the refusal is logged")
        .fields
}

// Paused clock: routing's silence costs the admission budget in virtual time only.
#[tokio::test(start_paused = true)]
async fn the_no_decision_warning_names_why_the_previous_account_was_not_reused() {
    let fields = refusal_warning(
        FakeRouting::hung(),
        Some(&Previous::default()),
        Send {
            decision_id: Some("acd-caller"),
            ..Send::default()
        },
    )
    .await;
    assert_eq!(
        fields.get("reuse_declined").map(String::as_str),
        Some("decision_id")
    );
    assert_eq!(
        fields.get("send_id").map(String::as_str),
        Some("fixture-send")
    );
    let fields = refusal_warning(FakeRouting::hung(), None, Send::default()).await;
    assert_eq!(
        fields.get("reuse_declined").map(String::as_str),
        Some("no_previous_run")
    );
}

#[tokio::test]
async fn the_unreachable_warning_names_why_the_previous_account_was_not_reused() {
    let fields = refusal_warning(
        FakeRouting::answering(Err("route.open refused: target_unavailable".into())),
        Some(&Previous::default()),
        Send {
            pool: Some("team"),
            ..Send::default()
        },
    )
    .await;
    assert_eq!(
        fields.get("reuse_declined").map(String::as_str),
        Some("pool")
    );
}

/// The scoped routing route could not open because the run's scope ended: routing was never
/// asked, so the session's previous account (one the fixture would otherwise reuse) is not
/// used, and the send is refused as transient, naming the ended scope. A queued send doesn't wait
/// for it to pass.
#[tokio::test]
async fn a_routing_route_refused_for_an_ended_scope_does_not_reuse_the_previous_account() {
    let routing = Arc::new(FakeRouting {
        reply: Mutex::new(Some(Err(
            "route.open to routing module 'striatum': scope refused: scope_ended".into(),
        ))),
        ended_scope: Some("scope_ended".into()),
        ..FakeRouting::default()
    });
    let client = client(&routing);
    let send = Send::default();
    let static_credential = static_credential(&send);
    let listing = cache(Some("active"));
    let run = Previous::default().fold();
    let reuse = AccountReuse {
        previous: &run,
        previous_config: None,
        caller_method: None,
        clock: None,
        listing: &listing,
    };
    let snapshot = listing.get().unwrap().0;
    let session = session();
    let (choice, events) = broca_test_support::capture_logs(choose_account_with_reuse(
        &client,
        inputs(&send, &static_credential, &session),
        async { Some(snapshot) },
        tokio::time::Instant::now() + ADMISSION_BUDGET,
        Some(reuse),
    ))
    .await;
    let refusal = match choice {
        Err(refusal @ ChoiceRefusal::ScopeEnded { .. }) => refusal,
        other => panic!("expected the ended scope's refusal, got {other:?}"),
    };
    assert!(
        !events.iter().any(|event| event
            .message()
            .contains("reusing the session's previous account")),
        "the previous credential {PREVIOUS} was not used"
    );
    let error = broca_core::RunError::from(refusal);
    assert_eq!(error.admission_error_class(), ErrorClass::Transient);
    assert!(
        matches!(&error, broca_core::RunError::WaitingCantHelp(reason) if reason.contains("scope_ended")),
        "{error:?}"
    );
}

/// The usable preceding account, whose run applied `level`, as `choose_account_with_reuse` sees
/// it for a send naming `asked`.
async fn choose_after(
    routing: &Arc<FakeRouting>,
    level: Option<&str>,
    path: &str,
    asked: Option<&'static str>,
) -> Result<AccountChoice, ChoiceRefusal> {
    let mut selection = routed_selection();
    selection["account_decision"] = json!({ "path": path });
    let mut config: broca_records::record::RunConfig = serde_json::from_value(json!({
        "model":{"provider_module_id":"anthropic","model_id":"fixture-model"},
        "tools":[], "tool_choice":{"type":"auto"}, "generation":{},
        "response_format":{"type":"text"}, "context_epoch":0, "renderer_version":1,
        "auth_selection":selection, "frozen_render_config":{"service_tier":"priority"}
    }))
    .unwrap();
    if let Some(level) = level {
        config.frozen_render_config["service_tier_applied"] = json!(level);
    }
    let run = Previous {
        selection: Some(selection),
        ..Previous::default()
    }
    .fold();
    let send = Send {
        service_tier: asked,
        ..Send::default()
    };
    let static_credential = static_credential(&send);
    let listing = cache(Some("active"));
    let snapshot = listing.get().unwrap().0;
    let session = session();
    choose_account_with_reuse(
        &client(routing),
        inputs(&send, &static_credential, &session),
        async { Some(snapshot) },
        tokio::time::Instant::now() + ADMISSION_BUDGET,
        Some(AccountReuse {
            previous: &run,
            previous_config: Some(&config),
            caller_method: None,
            clock: None,
            listing: &listing,
        }),
    )
    .await
}

/// A level routing may not answer ends the admission, although the preceding account is usable
/// and ran at that very level. The outage at the end is the control: the same send reuses it.
#[tokio::test]
async fn a_refused_service_tier_never_reuses_the_previous_account() {
    let refused = |routing: Arc<FakeRouting>, asked| async move {
        let choice = choose_after(&routing, asked, "routed", asked).await;
        let Err(refusal @ ChoiceRefusal::ServiceTier(_)) = choice else {
            panic!("asked {asked:?}: {choice:?}");
        };
        let error = broca_core::RunError::from(refusal);
        assert_eq!(error.admission_error_class(), ErrorClass::Permanent);
    };
    for (asked, answered) in [
        (Some("spot"), "fast"),
        (Some("priority"), "flex"),
        (Some("flex"), "standard"),
        (Some("ultrafast"), "flex"),
        (Some("fast"), "ultrafast"),
        (None, "fast"),
        (None, "spot"),
    ] {
        let routing = Arc::new(FakeRouting {
            tiers: true,
            reply: Mutex::new(Some(Ok(Ok(serde_json::to_vec(&json!({"result":{
                "account":{"account_id":"acct-other","credential_id":"oauth:anthropic:other"},
                "service_tier_chosen":answered}}))
            .unwrap())))),
            ..FakeRouting::default()
        });
        refused(routing, asked).await;
    }
    for asked in ["flex", "standard"] {
        let routing = Arc::new(FakeRouting::default());
        refused(routing.clone(), Some(asked)).await;
        assert!(routing.requests.lock().unwrap().is_empty(), "{asked}");
    }

    let outage = Arc::new(FakeRouting {
        tiers: true,
        reply: Mutex::new(Some(Err("fixture could not open the route".into()))),
        ..FakeRouting::default()
    });
    let choice = choose_after(&outage, Some("standard"), "routed", Some("flex")).await;
    assert!(
        matches!(choice, Ok(AccountChoice::Reused(..))),
        "{choice:?}"
    );
}

/// While routing's description can't be read, nobody knows whether routing would approve a
/// nonstandard level. Only a level routing itself approved for the same account may go on.
#[tokio::test]
async fn an_unreadable_routing_description_reuses_only_an_approved_level() {
    for (applied, path, asked, reused) in [
        (Some("standard"), "routed", Some("flex"), false),
        (Some("fast"), "routed", Some("flex"), false),
        (Some("flex"), "unreachable", Some("flex"), false),
        // The render sent Fast's bytes, but its record names no applied level.
        (None, "routed", Some("fast"), false),
        (Some("flex"), "routed", Some("flex"), true),
        (Some("flex"), "routed", Some("standard"), true),
    ] {
        let routing = Arc::new(FakeRouting {
            tiers_unreadable: true,
            ..FakeRouting::default()
        });
        let choice = choose_after(&routing, applied, path, asked).await;
        let label = format!("applied {applied:?} ({path}), asked {asked:?}: {choice:?}");
        if reused {
            assert!(matches!(choice, Ok(AccountChoice::Reused(..))), "{label}");
        } else {
            assert!(
                matches!(choice, Err(ChoiceRefusal::Unavailable(_))),
                "{label}"
            );
        }
        assert!(routing.requests.lock().unwrap().is_empty(), "{label}");
    }
}
