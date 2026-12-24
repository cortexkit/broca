//! Route facts on the bus (routing 0.7.36 §8.1). Each account observation broca reports to
//! routing is also published as a `route_fact.v1` event, `{op, params}`, under the fact's own
//! `event_id` as the bus message id. While routing declares `route_fact_stream` (its bus reader
//! is bound and covers every route fact), an acknowledged publish is the whole delivery. While it
//! doesn't, or its description can't be read, the fact also goes out as the direct call, as it
//! always has. A publish the bus doesn't acknowledge also falls back to the direct call, so a
//! bus that is down never loses a fact. Routing applies a fact that arrives both ways once.

use async_trait::async_trait;
use broca_store::bus_events::BusPublisher;
pub use broca_store::bus_events::{
    route_fact_body as fact_body, MAX_ROUTE_FACT_BYTES, ROUTE_FACT_EVENT, ROUTE_FACT_VERSION,
};
use serde_json::Value;

/// Publishes route facts on the bus.
#[async_trait]
pub trait RouteFactPublisher: Send + Sync {
    /// Publish `{op, params}` under the bus message id `fact_id`. `Ok` only once the stream has
    /// acknowledged it.
    async fn publish_route_fact(
        &self,
        op: &str,
        params: &Value,
        fact_id: &str,
    ) -> Result<(), String>;
}

/// Where routing reports that a run's end stored (see `broca_module::store_run_events`) are
/// settled once the run's own report reaches routing, so the stored copy is not sent again.
pub trait RouteFactOutbox: Send + Sync {
    fn settle(&self, fact_id: &str);
}

/// The publication of one route fact on `account`'s event stream: broca's `route_fact.v1`
/// subject, the fact id as message id, and the body inline with its digest header.
pub fn publication(
    account: &cortexkit_bus_naming::AccountNames,
    op: &str,
    params: &Value,
    fact_id: &str,
) -> Result<broca_store::bus_events::Publication, String> {
    broca_store::bus_events::route_fact_publication(account, fact_id, fact_body(op, params)?)
}

/// Publish one route fact through `publisher`, the account's shared bus link.
pub async fn publish(
    publisher: &dyn BusPublisher,
    account: &cortexkit_bus_naming::AccountNames,
    op: &str,
    params: &Value,
    fact_id: &str,
) -> Result<(), String> {
    let publication = publication(account, op, params, fact_id)?;
    publisher.publish(&publication).await.map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_fact_is_its_op_and_params_on_broca_route_fact_subject() {
        let account = cortexkit_bus_naming::AccountNames::derive("box_test").unwrap();
        let params = json!({"event_id": "adm1:run_finished", "kind": "run_finished"});
        let publication = publication(
            &account,
            "route.account_observe",
            &params,
            "adm1:run_finished",
        )
        .unwrap();
        assert_eq!(publication.subject, "ck.box_test.event.broca.route_fact.v1");
        assert_eq!(publication.event_key, "adm1:run_finished");
        assert!(publication.inline);
        let body: Value = serde_json::from_slice(&publication.body).unwrap();
        assert_eq!(
            body,
            json!({"op": "route.account_observe", "params": params})
        );
        assert_eq!(
            publication.headers.get("Ck-Content-Digest"),
            Some(&publication.digest().to_string())
        );
    }

    use crate::account_routing::{
        AccountSelectionConfig, RoutingClient, RoutingReply, RoutingTransport, ACCOUNT_OBSERVE_OP,
    };
    use crate::routing_capabilities::CapabilitySupport;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    /// Routing that describes `route_fact_stream` as `stream` and returns a scripted reply.
    struct Routing {
        stream: CapabilitySupport,
        requests: Mutex<Vec<Value>>,
        reply: RoutingReply,
        delay: Duration,
    }

    #[async_trait]
    impl RoutingTransport for Routing {
        async fn capability(&self, name: &str) -> CapabilitySupport {
            match name {
                cortexkit_role_routing::capabilities::ROUTE_FACT_STREAM => self.stream,
                _ => CapabilitySupport::NotDeclared,
            }
        }
        async fn request(&self, body: Vec<u8>) -> RoutingReply {
            self.requests
                .lock()
                .unwrap()
                .push(serde_json::from_slice(&body).unwrap());
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            self.reply.clone()
        }
    }

    /// A bus that acknowledges each publish when `acks`, recording what it was given.
    struct Bus {
        acks: bool,
        published: Mutex<Vec<(String, Value, String)>>,
        delay: Duration,
    }

    #[async_trait]
    impl RouteFactPublisher for Bus {
        async fn publish_route_fact(
            &self,
            op: &str,
            params: &Value,
            fact_id: &str,
        ) -> Result<(), String> {
            self.published
                .lock()
                .unwrap()
                .push((op.into(), params.clone(), fact_id.into()));
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            if self.acks {
                Ok(())
            } else {
                Err("no acknowledgement".into())
            }
        }
    }

    /// Reports one observation with routing describing `stream` and a bus that `acks` (none
    /// when `None`), and returns the direct calls and the publishes it made.
    async fn observe(
        stream: CapabilitySupport,
        acks: Option<bool>,
    ) -> (Vec<Value>, Vec<(String, Value, String)>) {
        let (requests, published, _) = observe_settling(stream, acks, observe_ok()).await;
        (requests, published)
    }

    /// [`observe`] with a scripted direct reply, also returning the stored facts it settled.
    async fn observe_settling(
        stream: CapabilitySupport,
        acks: Option<bool>,
        reply: RoutingReply,
    ) -> (Vec<Value>, Vec<(String, Value, String)>, Vec<String>) {
        let routing = Arc::new(Routing {
            stream,
            requests: Mutex::default(),
            reply,
            delay: Duration::ZERO,
        });
        let outbox = Arc::new(Settled::default());
        let client = RoutingClient::new(routing.clone(), AccountSelectionConfig::default());
        let bus = acks.map(|acks| {
            Arc::new(Bus {
                acks,
                published: Mutex::default(),
                delay: Duration::ZERO,
            })
        });
        if let Some(bus) = &bus {
            client.set_route_facts(bus.clone());
        }
        client.set_route_fact_outbox(outbox.clone());
        client.observe(observation()).await;
        let requests = routing.requests.lock().unwrap().clone();
        let published = bus.map_or_else(Vec::new, |bus| bus.published.lock().unwrap().clone());
        let settled = outbox.0.lock().unwrap().clone();
        (requests, published, settled)
    }

    /// The stored facts settled, in order.
    #[derive(Default)]
    struct Settled(Mutex<Vec<String>>);

    impl RouteFactOutbox for Settled {
        fn settle(&self, fact_id: &str) {
            self.0.lock().unwrap().push(fact_id.into());
        }
    }

    fn observe_ok() -> RoutingReply {
        Ok(Ok(br#"{"result":{}}"#.to_vec()))
    }

    /// A run's end report settles its stored copy once routing has it, by an acknowledged
    /// publish or an answered call. When neither reached routing (it and the bus were away, as
    /// at a daemon cut), the stored copy stays, for the outbox to deliver.
    #[tokio::test]
    async fn a_delivered_end_report_settles_its_stored_copy_and_an_undelivered_one_keeps_it() {
        let settled = |requests_reached: bool| {
            if requests_reached {
                vec!["adm1:run_finished".to_string()]
            } else {
                Vec::new()
            }
        };
        let away = Err("routing is away".into());
        let (_, _, by_publish) =
            observe_settling(CapabilitySupport::Declared, Some(true), away.clone()).await;
        assert_eq!(
            by_publish,
            settled(true),
            "an acknowledged publish delivers it"
        );
        let (_, _, by_call) =
            observe_settling(CapabilitySupport::NotDeclared, None, observe_ok()).await;
        assert_eq!(by_call, settled(true), "an answered call delivers it");
        let (_, _, by_refusal) = observe_settling(
            CapabilitySupport::NotDeclared,
            None,
            Ok(Err(br#"{"code":"account_selection_disabled"}"#.to_vec())),
        )
        .await;
        assert_eq!(by_refusal, settled(true), "routing itself answered it");
        let (requests, published, kept) =
            observe_settling(CapabilitySupport::Declared, Some(false), away).await;
        assert_eq!((requests.len(), published.len()), (1, 1));
        assert_eq!(kept, settled(false), "neither reached routing");
    }

    #[tokio::test]
    async fn a_daemon_non_delivery_keeps_the_end_fact_pending() {
        let (requests, published, settled) = observe_settling(
            CapabilitySupport::Declared,
            Some(false),
            Ok(Err(br#"{"code":"target_unavailable"}"#.to_vec())),
        )
        .await;
        assert_eq!(published, [the_fact()]);
        assert_eq!(requests, [the_call()]);
        assert_eq!(settled, Vec::<String>::new(), "routing never got the end");
    }

    /// Routing that says "not yet" to a report hasn't got it, whatever it names as the cause.
    #[tokio::test]
    async fn an_end_report_routing_cannot_take_yet_stays_pending() {
        for code in ["routing_not_ready", "account_selection_unavailable"] {
            let body = json!({"code": code, "message": "loading", "detail": {}});
            let reply = Ok(Err(serde_json::to_vec(&body).unwrap()));
            let (requests, _, settled) =
                observe_settling(CapabilitySupport::NotDeclared, None, reply).await;
            assert_eq!(requests, [the_call()], "{code}");
            assert_eq!(settled, Vec::<String>::new(), "{code}");
        }
    }

    /// While routing can't be asked whether it reads the bus, a report goes both ways. Offered
    /// again, it isn't put on the bus again.
    #[tokio::test(start_paused = true)]
    async fn a_report_offered_again_is_published_once() {
        let not_ready = br#"{"code":"routing_not_ready","message":"loading"}"#;
        let routing = Arc::new(Routing {
            stream: CapabilitySupport::Unknown,
            requests: Mutex::default(),
            reply: Ok(Err(not_ready.to_vec())),
            delay: Duration::ZERO,
        });
        let bus = Arc::new(Bus {
            acks: true,
            published: Mutex::default(),
            delay: Duration::ZERO,
        });
        let client = RoutingClient::new(routing.clone(), AccountSelectionConfig::default());
        client.set_route_facts(bus.clone());
        let reporter = crate::account_routing::RunReporter::start(
            Arc::new(client),
            "adm1".into(),
            "run-1".into(),
            None,
            Arc::new(std::sync::atomic::AtomicU64::new(100)),
            "published-once".into(),
        );
        broca_core::AccountReporter::run_started(reporter.as_ref(), 1);
        tokio::time::sleep(Duration::from_secs(60)).await;
        let offered = routing.requests.lock().unwrap().len();
        assert!(offered > 3, "{offered}");
        assert_eq!(bus.published.lock().unwrap().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_timed_out_bus_publish_leaves_the_full_direct_observation_budget() {
        let routing = Arc::new(Routing {
            stream: CapabilitySupport::Declared,
            requests: Mutex::default(),
            reply: observe_ok(),
            delay: Duration::from_secs(4),
        });
        let bus = Arc::new(Bus {
            acks: true,
            published: Mutex::default(),
            delay: Duration::from_secs(3),
        });
        let outbox = Arc::new(Settled::default());
        let client = RoutingClient::new(routing.clone(), AccountSelectionConfig::default());
        client.set_route_facts(bus.clone());
        client.set_route_fact_outbox(outbox.clone());
        client.observe(observation()).await;
        assert_eq!(*bus.published.lock().unwrap(), [the_fact()]);
        assert_eq!(*routing.requests.lock().unwrap(), [the_call()]);
        assert_eq!(*outbox.0.lock().unwrap(), ["adm1:run_finished"]);
    }

    fn observation() -> Value {
        json!({"event_id": "adm1:run_finished", "kind": "run_finished", "admission_id": "adm1"})
    }

    fn the_fact() -> (String, Value, String) {
        (
            ACCOUNT_OBSERVE_OP.into(),
            observation(),
            "adm1:run_finished".into(),
        )
    }

    fn the_call() -> Value {
        json!({"method": ACCOUNT_OBSERVE_OP, "params": observation()})
    }

    #[tokio::test]
    async fn while_routing_reads_route_facts_an_acknowledged_publish_is_the_whole_delivery() {
        let (requests, published) = observe(CapabilitySupport::Declared, Some(true)).await;
        assert_eq!(published, [the_fact()]);
        assert!(requests.is_empty(), "no direct call: {requests:?}");
    }

    #[tokio::test]
    async fn a_publish_the_bus_does_not_acknowledge_also_goes_as_the_direct_call() {
        let (requests, published) = observe(CapabilitySupport::Declared, Some(false)).await;
        assert_eq!(published, [the_fact()]);
        assert_eq!(requests, [the_call()]);
    }

    #[tokio::test]
    async fn while_routing_reads_no_route_facts_an_observation_goes_both_ways() {
        // An unread description is not a declaration.
        for stream in [CapabilitySupport::NotDeclared, CapabilitySupport::Unknown] {
            let (requests, published) = observe(stream, Some(true)).await;
            assert_eq!(published, [the_fact()], "{stream:?}");
            assert_eq!(requests, [the_call()], "{stream:?}");
        }
    }

    #[tokio::test]
    async fn without_a_bus_link_an_observation_goes_only_as_the_direct_call() {
        let (requests, _) = observe(CapabilitySupport::Declared, None).await;
        assert_eq!(requests, [the_call()]);
    }

    /// With `BROCA_ROUTE_FACT_SAMPLES` set to a folder, writes the publications of an
    /// admission start and a run finish, built from the real observation bodies, for routing to
    /// check its reader against.
    #[test]
    fn route_fact_samples() {
        let Some(folder) = std::env::var_os("BROCA_ROUTE_FACT_SAMPLES") else {
            return;
        };
        let folder = std::path::PathBuf::from(folder);
        std::fs::create_dir_all(&folder).unwrap();
        let account = cortexkit_bus_naming::AccountNames::derive("box_test").unwrap();
        let headers = std::collections::BTreeMap::from([(
            "x-ratelimit-remaining-requests".to_string(),
            "41".to_string(),
        )]);
        for (name, params) in [
            (
                "admission-started",
                crate::account_routing::admission_started_body(
                    "adm1:admission_started",
                    "adm1",
                    "run-1",
                ),
            ),
            (
                "run-finished",
                crate::account_routing::run_finished_body(
                    "adm1:run_finished",
                    "adm1",
                    "run-1",
                    broca_protocol::RunFinishReason::Completed,
                    Some(&headers),
                ),
            ),
        ] {
            let fact_id = params["event_id"].as_str().unwrap().to_owned();
            let publication = publication(&account, ACCOUNT_OBSERVE_OP, &params, &fact_id).unwrap();
            let sample = json!({
                "subject": publication.subject,
                "nats_msg_id": publication.event_key,
                "headers": publication.headers,
                "body": String::from_utf8(publication.body.clone()).unwrap(),
            });
            std::fs::write(
                folder.join(format!("{name}.json")),
                serde_json::to_vec_pretty(&sample).unwrap(),
            )
            .unwrap();
        }
    }

    #[test]
    fn a_fact_over_the_event_limit_is_refused() {
        let params = json!({"event_id": "e", "note": "x".repeat(MAX_ROUTE_FACT_BYTES)});
        assert!(fact_body("route.account_observe", &params).is_err());
    }
}
