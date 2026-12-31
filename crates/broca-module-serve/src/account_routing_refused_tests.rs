//! Only a refusal at a spending limit keeps the request, exactly as it was sent.

use super::*;
use broca_session_store::record::{Pause, Record};
use std::sync::Mutex;

const PAUSE_KIND: u32 = 77;

/// A router declaring every optional group or none, which keeps the params of each
/// `route.account_for` it receives and answers each with `reply`.
struct Router {
    declares: bool,
    sent: Mutex<Vec<Value>>,
    reply: RoutingReply,
}

impl Router {
    fn new(declares: bool, reply: RoutingReply) -> Arc<Self> {
        Arc::new(Self {
            declares,
            sent: Mutex::default(),
            reply,
        })
    }

    fn sent(&self) -> Vec<Value> {
        self.sent.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl RoutingTransport for Router {
    async fn capability(&self, _: &str) -> crate::routing_capabilities::CapabilitySupport {
        if self.declares {
            crate::routing_capabilities::CapabilitySupport::Declared
        } else {
            crate::routing_capabilities::CapabilitySupport::Unknown
        }
    }

    async fn service_tier_supported(&self) -> Result<bool, String> {
        Ok(self.declares)
    }

    async fn request(&self, body: Vec<u8>) -> RoutingReply {
        let request: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(request["method"], ACCOUNT_FOR_OP);
        self.sent.lock().unwrap().push(request["params"].clone());
        self.reply.clone()
    }
}

fn refusal(code: &str) -> RoutingReply {
    Ok(Err(serde_json::to_vec(&json!({
        "code": code, "message": "refused",
        "detail": {"limit": {"scope": "overall", "period": "day", "limit_nanos": 20,
            "spent_nanos": 20, "resets_at_ms": 30}},
    }))
    .unwrap()))
}

fn chosen(params: &Value) -> RoutingReply {
    Ok(Ok(serde_json::to_vec(&json!({"result": {
        "admission": {"id": params["admission_id"], "state": "reserved"},
        "account": {"account_id": "account-a", "credential_id": "credit-a"},
        "reason": {"decision_id": params["decision_id"]},
        "service_tier_chosen": params["service_tier"],
    }}))
    .unwrap()))
}

/// The golden pause bytes the session record codec commits for this request, the pause they
/// decode to, and the request params saved on it.
fn golden() -> (Vec<u8>, Pause, Value) {
    let bytes: Vec<u8> =
        include_str!("../../broca-session-store/src/codec/fixtures/routing-admission-pause.hex")
            .split_whitespace()
            .flat_map(|line| {
                (0..line.len())
                    .step_by(2)
                    .map(move |at| u8::from_str_radix(&line[at..at + 2], 16).unwrap())
            })
            .collect();
    let Record::Pause(pause) = Record::decode(PAUSE_KIND, &bytes).unwrap() else {
        unreachable!()
    };
    let saved = pause.validated_routing_admission(true).unwrap().unwrap();
    let params = saved.params_json();
    (bytes, pause, params)
}

fn client(router: &Arc<Router>) -> RoutingClient {
    RoutingClient::new(router.clone(), Default::default())
}

fn deadline() -> tokio::time::Instant {
    tokio::time::Instant::now() + std::time::Duration::from_secs(5)
}

/// Routing refuses at a spending limit: the kept request is exactly the params routing received,
/// with the members a router that doesn't declare them never sees left out, and nothing added.
/// A service level is never left out: only a send that names none asks such a router.
#[tokio::test]
async fn a_spend_refusal_keeps_exactly_the_request_routing_received() {
    let (_, _, golden) = golden();
    for declares in [true, false] {
        let mut params = golden.clone();
        if !declares {
            params.as_object_mut().unwrap().remove("service_tier");
        }
        let router = Router::new(declares, refusal(SPEND_LIMIT_REACHED));
        let Admission {
            outcome,
            refused_params: kept,
            ..
        } = client(&router)
            .account_for_inner(params.clone(), deadline(), AccountCall::Turn)
            .await;
        assert!(matches!(outcome, AccountForOutcome::Refused(ref r)
            if r.routing_code == SPEND_LIMIT_REACHED));
        let kept = *kept.expect("a spend refusal keeps its request");
        let sent = router.sent();
        assert_eq!(sent.len(), 1, "one request, never asked again");
        assert_eq!(kept, sent[0], "declares {declares}: the exact request sent");
        for stripped in ["service_tier", "head_turn", "warm_credential"] {
            assert_eq!(
                kept.get(stripped).is_some(),
                declares,
                "declares {declares}: {stripped}"
            );
        }
        let mut negotiated = params.clone();
        if !declares {
            for stripped in ["head_turn", "warm_credential"] {
                negotiated.as_object_mut().unwrap().remove(stripped);
            }
        }
        assert_eq!(kept, negotiated, "nothing else changes");
    }
}

/// Only a chat can pause to ask again. A fork or completion returns the refusal directly.
#[tokio::test]
async fn only_an_ordinary_spend_refusal_keeps_its_request() {
    let (_, _, params) = golden();
    for (label, reply, call) in [
        ("chosen", chosen(&params), AccountCall::Turn),
        ("account hold", refusal("account_hold"), AccountCall::Turn),
        ("no route", refusal("no_route"), AccountCall::Turn),
        (
            "pinned fork",
            refusal(SPEND_LIMIT_REACHED),
            AccountCall::Fork,
        ),
        (
            "completion",
            refusal(SPEND_LIMIT_REACHED),
            AccountCall::Completion,
        ),
    ] {
        let router = Router::new(true, reply);
        let Admission {
            outcome,
            refused_params: kept,
            ..
        } = client(&router)
            .account_for_inner(params.clone(), deadline(), call)
            .await;
        if label == "chosen" {
            assert!(
                matches!(outcome, AccountForOutcome::Chosen { .. }),
                "a successful admission must actually have been chosen: {outcome:?}"
            );
        } else {
            assert!(
                matches!(outcome, AccountForOutcome::Refused(_)),
                "{label}: {outcome:?}"
            );
        }
        assert!(kept.is_none(), "{label}");
        assert_eq!(router.sent().len(), 1, "{label}");
    }
}

/// A pause keeps a refused request only if it was made under the run id. `RoutingAdmission` checks
/// that when the pause is recorded, and the runner then logs an error, because a request that can't
/// be kept is a fault there. A request under a new id is no fault, so it isn't kept to begin with.
#[tokio::test]
async fn a_request_under_a_new_admission_id_is_not_kept() {
    let router = Router::new(true, refusal(SPEND_LIMIT_REACHED));
    let client = client(&router).for_unstarted_run();
    let key = json!({"id": "apikey:example", "type": "apikey", "categories": ["llm"],
        "serves": [], "state": "active", "record_version": 1, "operations": ["read"],
        "auth_method": "apikey", "provider_ids": ["example"]});
    let listing = Arc::new(ScopedList {
        credentials: vec![serde_json::from_value(key).unwrap()],
        grants: 1,
        grant_tuples: vec![],
        view: "example-view".into(),
    });
    let ask = || async {
        let mut kept = None;
        let refused = choose_account_keeping_refused(
            &client,
            ChoiceInputs {
                catalog_serves: &|_: &str| true,
                account_route: None,
                pool: None,
                credential_id: None,
                service_tier: None,
                decision_id: None,
                hold_cap: Default::default(),
                conversation_key: None,
                inherited_conversation_key: None,
                static_credential: &CredentialId::parse("apikey:example").unwrap(),
                caller_named_account: false,
                model: "example-model",
                session: &BindIdentity::new("/example", "runner", "session"),
                send_id: None,
                run_id: "run",
                initial_input_bytes: 42,
                head_turn: false,
                warm_credential: None,
            },
            async { Some(listing.clone()) },
            deadline(),
            None,
            &mut kept,
        )
        .await;
        assert!(
            matches!(&refused, Err(ChoiceRefusal::Refused(refusal))
                if refusal.routing_code == SPEND_LIMIT_REACHED),
            "{refused:?}"
        );
        kept
    };
    assert!(ask().await.is_some(), "a request under the run id is kept");
    client.new_ids.renew("run");
    assert!(ask().await.is_none(), "a request under a new id isn't");
    let sent = router.sent();
    assert_eq!(sent[0]["admission_id"], "run");
    assert_ne!(sent[1]["admission_id"], "run");
}

/// The record a spend refusal keeps is byte for byte the golden record older builds read, and
/// its `Debug` names none of its private values.
#[tokio::test]
async fn the_kept_request_records_the_golden_pause() {
    let (bytes, golden, params) = golden();
    let router = Router::new(true, refusal(SPEND_LIMIT_REACHED));
    let kept = client(&router)
        .account_for_inner(params, deadline(), AccountCall::Turn)
        .await
        .refused_params;
    let request = RefusedAdmission::new(
        *kept.unwrap(),
        AuthMethod::ApiKey,
        ConversationKeySource::Caller,
        None,
    );
    assert_eq!(format!("{request:?}"), "RefusedAdmission([redacted])");
    let record = request
        .into_record("run", Some("synthetic-wire-base".into()), true)
        .unwrap();
    let pause = Pause {
        routing_admission: Some(Box::new(record)),
        ..golden.clone()
    };
    assert_eq!(Record::Pause(pause).encode_body(), bytes);
}

/// A base wire model id is kept only for a run whose render config froze a mode, a pinned
/// credential only as given, and evidence the record refuses is an error, not a partial record.
#[tokio::test]
async fn the_record_keeps_local_metadata_only_where_it_applies() {
    let (_, _, mut params) = golden();
    let accounts = params["candidates"]["accounts"].as_array_mut().unwrap();
    accounts.truncate(1);
    let request = |params: Value, pinned: Option<&str>| {
        RefusedAdmission::new(
            params,
            AuthMethod::ApiKey,
            ConversationKeySource::Session,
            pinned.map(str::to_owned),
        )
    };
    let record = request(params.clone(), Some("credit-a"))
        .into_record("run", Some("base".into()), false)
        .unwrap();
    let pause = Pause {
        routing_admission: Some(Box::new(record)),
        ..golden().1
    };
    let saved = pause.validated_routing_admission(false).unwrap().unwrap();
    assert_eq!(saved.base_wire_model_id, None);
    assert_eq!(saved.pinned_credential_id.as_deref(), Some("credit-a"));
    assert_eq!(
        saved.conversation_key_source,
        ConversationKeySource::Session
    );
    assert_eq!(saved.params_json(), params);
    // A pin naming a credential the candidates don't, or a request for another run.
    assert!(request(params.clone(), Some("credit-z"))
        .into_record("run", None, false)
        .is_err());
    assert!(request(params, None)
        .into_record("other-run", None, false)
        .is_err());
}
