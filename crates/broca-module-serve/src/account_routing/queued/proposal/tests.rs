use std::sync::{atomic::AtomicUsize, atomic::Ordering, Mutex};
use std::time::Duration;

use broca_protocol::{request::AccountRoute, BindIdentity, BindPrincipal};
use broca_records::record::ConversationKeySource;
use broca_subc::vault::ScopedCredential;
use cortexkit_role_routing::capabilities::{
    ACCOUNT_FOR_CARD, ACCOUNT_HEAD_TURN, ACCOUNT_WARM_CREDENTIAL,
};
use serde_json::{json, Value};

use super::*;
use crate::account_routing::{
    choose_account, AccountChoice, AccountHoldCap, AccountSelectionConfig, ChoiceRefusal,
    RoutingReply, RoutingTransport, ACCOUNT_FOR_OP, ADMISSION_BUDGET,
};
use crate::auth_routing::{AuthMethod, CredentialId};

#[derive(Default)]
struct Capture {
    declared: Option<&'static [&'static str]>,
    hang_on: Option<&'static str>,
    probes: Mutex<Vec<String>>,
    tier_probes: AtomicUsize,
    requests: Mutex<Vec<Value>>,
}

#[async_trait::async_trait]
impl RoutingTransport for Capture {
    async fn capability(&self, name: &str) -> CapabilitySupport {
        self.probes.lock().unwrap().push(name.to_owned());
        if self.hang_on == Some(name) {
            std::future::pending::<()>().await;
        }
        match self.declared {
            Some(groups) if groups.contains(&name) => CapabilitySupport::Declared,
            Some(_) => CapabilitySupport::NotDeclared,
            None => CapabilitySupport::Unknown,
        }
    }

    async fn service_tier_supported(&self) -> Result<bool, String> {
        self.tier_probes.fetch_add(1, Ordering::SeqCst);
        Ok(true)
    }

    async fn request(&self, body: Vec<u8>) -> RoutingReply {
        self.requests
            .lock()
            .unwrap()
            .push(serde_json::from_slice(&body).unwrap());
        Ok(Err(br#"{"code":"auth_required"}"#.to_vec()))
    }
}

impl Capture {
    fn client(self: &Arc<Self>) -> RoutingClient {
        RoutingClient::new(self.clone(), AccountSelectionConfig::default())
    }

    fn assert_proposal_only(&self, expected_probes: &[&str]) {
        assert!(self.requests.lock().unwrap().is_empty());
        assert_eq!(self.tier_probes.load(Ordering::SeqCst), 0);
        assert_eq!(self.probes.lock().unwrap().as_slice(), expected_probes);
    }

    async fn ordinary_params(
        self: &Arc<Self>,
        inputs: ChoiceInputs<'_>,
        listing: Arc<ScopedList>,
        deadline: Instant,
    ) -> Value {
        let result =
            choose_account(&self.client(), inputs, async { Some(listing) }, deadline).await;
        assert!(matches!(result, Ok(AccountChoice::AuthRequired(_))));
        let mut requests = self.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let mut request = requests.pop().unwrap();
        assert_eq!(request["method"], ACCOUNT_FOR_OP);
        request["params"].take()
    }
}

fn row(id: &str, account: &str, provider: &str, method: AuthMethod) -> ScopedCredential {
    ScopedCredential {
        id: id.into(),
        categories: vec!["llm-provider".into()],
        credential_type: method.as_token().into(),
        serves: vec![provider.into()],
        refresh_adapter: (method == AuthMethod::Oauth).then(|| provider.into()),
        state: "active".into(),
        record_version: 1,
        operations: vec!["read".into()],
        account_id: Some(account.into()),
        email: None,
        org_name: None,
        provider_ids: vec![provider.into()],
        auth_method: Some(method.as_token().into()),
        charge_basis: None,
        charge_basis_source: None,
        charge_basis_until_ms: None,
        incarnation: None,
    }
}

fn listing(credentials: Vec<ScopedCredential>) -> Arc<ScopedList> {
    Arc::new(ScopedList {
        credentials,
        grants: 1,
        grant_tuples: Vec::new(),
        view: "fixture-view".into(),
    })
}

fn oauth_listing() -> Arc<ScopedList> {
    listing(vec![
        row(
            "oauth:anthropic:work",
            "acct-work",
            "anthropic",
            AuthMethod::Oauth,
        ),
        row(
            "oauth:anthropic:home",
            "acct-home",
            "anthropic",
            AuthMethod::Oauth,
        ),
    ])
}

fn session() -> BindIdentity {
    BindIdentity::new("/fixture/project", "fixture-runner", "fixture-session")
}

fn inputs<'a>(session: &'a BindIdentity, credential: &'a CredentialId) -> ChoiceInputs<'a> {
    ChoiceInputs {
        account_route: None,
        decision_id: None,
        service_tier: None,
        pool: None,
        credential_id: None,
        catalog_serves: &|provider| provider == "anthropic",
        conversation_key: None,
        inherited_conversation_key: None,
        static_credential: credential,
        caller_named_account: false,
        model: "catalog-model",
        session,
        send_id: Some("fixture-send"),
        run_id: "run-proposal",
        initial_input_bytes: 42,
        hold_cap: AccountHoldCap {
            max_s: 9,
            evidence_unknown: false,
        },
        head_turn: false,
        warm_credential: None,
    }
}

fn options(deadline: Instant) -> QueuedProposalOptions<'static> {
    QueuedProposalOptions {
        catalog_provider: "anthropic",
        scope: None,
        base_wire_model_id: None,
        requires_no_card: false,
        deadline,
    }
}

#[tokio::test]
async fn alternate_route_proposal_preserves_the_full_body_and_catalog_names() {
    let bind = session();
    let key = CredentialId::parse("apikey:fixture-named").unwrap();
    let route = AccountRoute::new("fixture-platform", "routing-model");
    let rows = listing(vec![
        row("key-z", "route-z", "fixture-platform", AuthMethod::ApiKey),
        row(
            "catalog-key",
            "catalog",
            "catalog-provider",
            AuthMethod::ApiKey,
        ),
        row("named-key", "named", "fixture-named", AuthMethod::ApiKey),
        row("key-a", "route-a", "fixture-platform", AuthMethod::ApiKey),
    ]);
    let scope = SessionScope {
        owner: BindPrincipal::Direct,
        scope_ref: "fixture-scope".into(),
        scope_epoch: 7,
        flow_id: None,
        sender: None,
        agent_id: None,
        run_id: None,
        agent_id_frozen: true,
    };

    for (account_route, level) in [
        (None, None),
        (Some(&route), Some("fast")),
        (Some(&route), Some("flex")),
    ] {
        let requested = if account_route.is_some() {
            "key-z"
        } else {
            "named-key"
        };
        let make_inputs = || ChoiceInputs {
            account_route,
            pool: Some("fixture-pool"),
            credential_id: Some(requested),
            decision_id: Some("fixture-decision"),
            service_tier: level,
            conversation_key: Some("caller-key"),
            inherited_conversation_key: Some("older-key"),
            warm_credential: Some("key-a"),
            ..inputs(&bind, &key)
        };
        let transport = Arc::new(Capture::default());
        let deadline = Instant::now() + ADMISSION_BUDGET;
        let proposed = propose_queued_account(
            &transport.client(),
            make_inputs(),
            rows.clone(),
            QueuedProposalOptions {
                catalog_provider: "catalog-provider",
                scope: Some(&scope),
                base_wire_model_id: Some("base-wire-model"),
                requires_no_card: false,
                deadline,
            },
        )
        .await
        .unwrap();
        transport.assert_proposal_only(&[]);
        let params = serde_json::to_value(&proposed.params).unwrap();
        assert_eq!(
            params,
            transport
                .ordinary_params(make_inputs(), rows.clone(), deadline)
                .await
        );
        assert_eq!(
            transport.tier_probes.load(Ordering::SeqCst),
            usize::from(level.is_some())
        );
        assert_eq!(
            (proposed.provider.as_str(), proposed.model.as_str()),
            ("catalog-provider", "catalog-model")
        );
        assert_eq!(proposed.auth_method, AuthMethod::ApiKey);
        assert_eq!(proposed.pinned_credential_id, None);
        assert_eq!(
            proposed.base_wire_model_id.as_deref(),
            Some("base-wire-model")
        );
        assert_eq!(proposed.scope.as_ref(), Some(&scope));
        assert_eq!(
            proposed.conversation_key_source,
            ConversationKeySource::Caller
        );
        if account_route.is_some() {
            assert_eq!(params["provider"], "fixture-platform");
            assert_eq!(params["model"], "routing-model");
            assert_eq!(
                params["candidates"]["accounts"],
                json!([
                    {"account_id": "route-a", "credential_id": "key-a"},
                    {"account_id": "route-z", "credential_id": "key-z"}
                ])
            );
        } else {
            assert_eq!(params["provider"], "fixture-named");
            assert_eq!(params["model"], "catalog-model");
            assert_eq!(
                params["candidates"]["accounts"],
                json!([
                    {"account_id": "named", "credential_id": "named-key"}
                ])
            );
        }
        assert_eq!(params["admission_id"], "run-proposal");
        assert_eq!(params["conversation_key"], "caller-key");
        assert_eq!(params["hold_wait_max_s"], 9);
        assert_eq!(params["decision_id"], "fixture-decision");
        assert_eq!(params["pool"], "fixture-pool");
        assert_eq!(
            params["requested_account"],
            json!({"credential_id": requested})
        );
        assert_eq!(
            params.get("service_tier"),
            level.map(|level| json!(level)).as_ref()
        );
        assert_eq!(params.get("warm_credential"), None);
    }
}

#[tokio::test]
async fn pinned_oauth_proposal_offers_only_the_pin_and_uses_inherited_affinity() {
    let bind = session();
    let key = CredentialId::parse("oauth:anthropic:work").unwrap();
    let make_inputs = || ChoiceInputs {
        caller_named_account: true,
        inherited_conversation_key: Some("durable-key"),
        warm_credential: Some("oauth:anthropic:home"),
        ..inputs(&bind, &key)
    };
    let transport = Arc::new(Capture::default());
    let deadline = Instant::now() + ADMISSION_BUDGET;
    let proposed = propose_queued_account(
        &transport.client(),
        make_inputs(),
        oauth_listing(),
        options(deadline),
    )
    .await
    .unwrap();
    transport.assert_proposal_only(&[]);
    let params = serde_json::to_value(proposed.params).unwrap();
    assert_eq!(
        params,
        transport
            .ordinary_params(make_inputs(), oauth_listing(), deadline)
            .await
    );
    assert_eq!(proposed.auth_method, AuthMethod::Oauth);
    assert_eq!(
        proposed.pinned_credential_id.as_deref(),
        Some("oauth:anthropic:work")
    );
    assert_eq!(
        proposed.conversation_key_source,
        ConversationKeySource::Inherited
    );
    assert_eq!(params["conversation_key"], "durable-key");
    assert_eq!(params.get("warm_credential"), None);
    assert_eq!(
        params["candidates"]["accounts"],
        json!([
            {"account_id": "acct-work", "credential_id": "oauth:anthropic:work"}
        ])
    );
}

#[tokio::test]
async fn session_affinity_and_optional_hints_match_ordinary_turns() {
    let bind = session();
    let key = CredentialId::parse("oauth:anthropic:work").unwrap();
    let make_inputs = || ChoiceInputs {
        head_turn: true,
        warm_credential: Some("oauth:anthropic:work"),
        ..inputs(&bind, &key)
    };
    const GROUPS: &[Option<&[&str]>] = &[
        Some(&[ACCOUNT_HEAD_TURN, ACCOUNT_WARM_CREDENTIAL]),
        Some(&[ACCOUNT_HEAD_TURN]),
        Some(&[ACCOUNT_WARM_CREDENTIAL]),
        Some(&[]),
        None,
    ];
    for &declared in GROUPS {
        let transport = Arc::new(Capture {
            declared,
            ..Capture::default()
        });
        let deadline = Instant::now() + ADMISSION_BUDGET;
        let proposed = propose_queued_account(
            &transport.client(),
            make_inputs(),
            oauth_listing(),
            options(deadline),
        )
        .await
        .unwrap();
        transport.assert_proposal_only(&[ACCOUNT_HEAD_TURN, ACCOUNT_WARM_CREDENTIAL]);
        let params = serde_json::to_value(proposed.params).unwrap();
        assert_eq!(
            params,
            transport
                .ordinary_params(make_inputs(), oauth_listing(), deadline)
                .await
        );
        assert_eq!(
            proposed.conversation_key_source,
            ConversationKeySource::Session
        );
        assert_eq!(params["conversation_key"], conversation_key(&bind));
        let declared = declared.unwrap_or_default();
        assert_eq!(
            params.get("head_turn"),
            declared
                .contains(&ACCOUNT_HEAD_TURN)
                .then_some(&json!(true))
        );
        assert_eq!(
            params.get("warm_credential"),
            declared
                .contains(&ACCOUNT_WARM_CREDENTIAL)
                .then_some(&json!("oauth:anthropic:work"))
        );
    }
}

#[tokio::test]
async fn only_the_queued_callers_explicit_policy_requests_card_never() {
    let bind = broca_module::completion_session::completion_session("fixture", 12, 1);
    let key = CredentialId::parse("oauth:anthropic:work").unwrap();
    let transport = Arc::new(Capture {
        declared: Some(&[ACCOUNT_FOR_CARD]),
        ..Capture::default()
    });
    let deadline = Instant::now() + ADMISSION_BUDGET;

    let unrestricted = propose_queued_account(
        &transport.client(),
        inputs(&bind, &key),
        oauth_listing(),
        options(deadline),
    )
    .await
    .unwrap();
    transport.assert_proposal_only(&[]);
    assert_eq!(
        serde_json::to_value(unrestricted.params)
            .unwrap()
            .get("card"),
        None
    );

    let required = propose_queued_account(
        &transport.client(),
        inputs(&bind, &key),
        oauth_listing(),
        QueuedProposalOptions {
            requires_no_card: true,
            ..options(deadline)
        },
    )
    .await
    .unwrap();
    transport.assert_proposal_only(&[ACCOUNT_FOR_CARD]);
    assert!(required.params.card_never());
    let params = serde_json::to_value(required.params).unwrap();
    assert_eq!(params["card"], "never");
    assert_eq!(
        params,
        transport
            .ordinary_params(inputs(&bind, &key), oauth_listing(), deadline)
            .await
    );
}

#[tokio::test]
async fn required_card_policy_fails_closed_without_a_declaration() {
    let bind = session();
    let key = CredentialId::parse("oauth:anthropic:work").unwrap();
    const CASES: &[(Option<&[&str]>, CapabilitySupport)] = &[
        (Some(&[]), CapabilitySupport::NotDeclared),
        (None, CapabilitySupport::Unknown),
    ];
    for &(declared, expected) in CASES {
        let transport = Arc::new(Capture {
            declared,
            ..Capture::default()
        });
        let result = propose_queued_account(
            &transport.client(),
            inputs(&bind, &key),
            oauth_listing(),
            QueuedProposalOptions {
                requires_no_card: true,
                ..options(Instant::now() + ADMISSION_BUDGET)
            },
        )
        .await;
        assert!(
            matches!(result, Err(QueuedProposalError::CardSupportUnconfirmed(support)) if support == expected)
        );
        transport.assert_proposal_only(&[ACCOUNT_FOR_CARD]);
    }
}

#[tokio::test]
async fn incompatible_hints_preserve_the_ordinary_refusal_and_static_pin_is_not_a_proposal() {
    let bind = session();
    let key = CredentialId::parse("apikey:anthropic:paid").unwrap();
    let transport = Arc::new(Capture::default());
    let client = transport.client();
    let deadline = Instant::now() + ADMISSION_BUDGET;
    let rows = listing(vec![]);
    for (pool, credential_id) in [(Some("fixture-pool"), None), (None, Some("fixture-id"))] {
        let make_inputs = || ChoiceInputs {
            caller_named_account: true,
            pool,
            credential_id,
            ..inputs(&bind, &key)
        };
        let Err(ChoiceRefusal::Refused(ordinary)) = choose_account(
            &client,
            make_inputs(),
            async { Some(rows.clone()) },
            deadline,
        )
        .await
        else {
            panic!("expected ordinary invalid request refusal");
        };
        let Err(QueuedProposalError::InvalidRequest(proposal)) =
            propose_queued_account(&client, make_inputs(), rows.clone(), options(deadline)).await
        else {
            panic!("expected queued invalid request refusal");
        };
        assert_eq!(ordinary, proposal);
        assert_eq!(proposal.routing_code, "invalid_request");
        assert_eq!(
            proposal.routing_detail.as_deref(),
            Some(&json!({"field": "auth.account"}))
        );
    }

    let result = propose_queued_account(
        &client,
        ChoiceInputs {
            caller_named_account: true,
            ..inputs(&bind, &key)
        },
        rows,
        QueuedProposalOptions {
            requires_no_card: true,
            ..options(deadline)
        },
    )
    .await;
    assert!(matches!(
        result,
        Err(QueuedProposalError::StaticPinnedApiKey)
    ));
    transport.assert_proposal_only(&[]);
}

#[tokio::test(start_paused = true)]
async fn proposal_uses_the_original_deadline_before_and_during_discovery() {
    let bind = session();
    let key = CredentialId::parse("oauth:anthropic:work").unwrap();
    let transport = Arc::new(Capture {
        hang_on: Some(ACCOUNT_FOR_CARD),
        ..Capture::default()
    });
    let client = transport.client();
    let opt = |deadline| QueuedProposalOptions {
        requires_no_card: true,
        ..options(deadline)
    };
    let deadline = Instant::now();
    let result =
        propose_queued_account(&client, inputs(&bind, &key), oauth_listing(), opt(deadline)).await;
    assert!(matches!(result, Err(QueuedProposalError::DeadlineElapsed)));
    transport.assert_proposal_only(&[]);

    let deadline = Instant::now() + Duration::from_millis(25);
    let result =
        propose_queued_account(&client, inputs(&bind, &key), oauth_listing(), opt(deadline)).await;
    assert!(matches!(result, Err(QueuedProposalError::DeadlineElapsed)));
    let finished = Instant::now();
    assert!(finished >= deadline && finished < deadline + Duration::from_millis(2));
    transport.assert_proposal_only(&[ACCOUNT_FOR_CARD]);
}
