//! The live words of a reply that copied its part number, as subscribers get them: on the plain
//! lane and the block-order lane, live and in the snapshot a late subscriber attaches with.

use super::*;
use crate::serve::{ServeHandler, SessionReadRequest, SubscribeFrom};
use crate::Delivery;
use broca_protocol::DisplayEvent;

/// What the model writes, in the pieces it streams: a copied number split inside it, and one in
/// the middle. The provider waits for its gate after the first [`BEFORE_GATE`] pieces.
const PIECES: [&str; 5] = ["§574", "81§ The entry", " in §3", "§ is", " there."];
const BEFORE_GATE: usize = 3;

/// Streams [`PIECES`] as one text block, announced first when its messages are ordered.
struct Slow {
    ordered: bool,
    gate: Arc<Notify>,
}

#[async_trait]
impl broca_core::provider::Provider for Slow {
    fn announces_block_order(&self) -> bool {
        self.ordered
    }

    async fn step(
        &self,
        _: broca_protocol::StepId,
        _: &broca_protocol::request::CallOptions,
    ) -> mpsc::Receiver<NormalizedEvent> {
        let (tx, rx) = mpsc::channel(64);
        let gate = Arc::clone(&self.gate);
        tokio::spawn(async move {
            let mut events = vec![NormalizedEvent::Display(DisplayEvent::BlockStarted {
                mid: None,
                order: 0,
                kind: "text".into(),
                tool_call_id: None,
                name: None,
            })];
            events.extend(PIECES.map(|piece| {
                NormalizedEvent::Display(DisplayEvent::TextDelta {
                    mid: None,
                    part: Some(0),
                    message_id: MessageId("a1".into()),
                    tool_call_id: None,
                    delta: piece.into(),
                })
            }));
            events.extend(text_step("a1", &PIECES.concat()));
            for (at, event) in events.into_iter().enumerate() {
                if at == BEFORE_GATE + 1 {
                    gate.notified().await;
                }
                if tx.send(event).await.is_err() {
                    return;
                }
            }
        });
        rx
    }
}

async fn slow_side(ordered: bool) -> (Side, Arc<Notify>) {
    let dir = broca_test_support::scratch_root().join(format!(
        "store-live-replies-{ordered}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let gate = Arc::new(Notify::new());
    let executor: Arc<dyn RunExecutor> = Arc::new(Loops {
        store: Slow {
            ordered,
            gate: Arc::clone(&gate),
        },
        compaction: Some(Arc::new(ReadyProvider)),
        hooks: None,
    });
    let runtime = crate::store_open::StoreRuntime::open(
        &dir,
        broca_session_store::keys::DeploymentKey::new(1, &[7; 32]),
        executor.clone(),
        Duration::from_secs(600),
    )
    .await
    .unwrap();
    let opener = crate::opener::DefaultOpener::new(
        Arc::new(FileLeaseStore::new(dir.join("leases"))),
        executor,
        Arc::new(crate::store_open::StoreSlot::loaded(Arc::new(runtime))),
    );
    let side = Side {
        key: BindIdentity::new(dir.join("project"), "store-entries", "s1"),
        dir,
        keep_storage: false,
        registry: LineageRegistry::new(Arc::new(opener)),
        gate: None,
        provider: broca_core::provider::StubProvider::new(Vec::new()),
        caller: Default::default(),
    };
    (side, gate)
}

/// A subscriber and what it got so far.
struct Reader {
    label: &'static str,
    deliveries: mpsc::Receiver<Delivery>,
    got: Vec<Delivery>,
}

impl Reader {
    async fn attach(side: &Side, label: &'static str, block_order: bool) -> Self {
        let (sink, deliveries) = mpsc::channel(4096);
        side.registry
            .subscribe_ordered(&side.key, SubscribeFrom::Live, block_order, sink)
            .await
            .unwrap();
        Self {
            label,
            deliveries,
            got: Vec::new(),
        }
    }

    /// Reads until `done` says the deliveries so far are enough.
    async fn until(&mut self, done: impl Fn(&[Delivery]) -> bool) {
        while !done(&self.got) {
            let label = self.label;
            let next =
                broca_test_support::wait_for(label, self.deliveries.recv(), || label.to_owned())
                    .await
                    .expect("the subscription stays open");
            self.got.push(next);
        }
    }
}

/// The text shown since the last reset, after checking that no delta is empty.
fn shown(got: &[Delivery]) -> String {
    let mut text = String::new();
    for delivery in got {
        let Delivery::Display(event) = delivery else {
            continue;
        };
        match &**event {
            DisplayEvent::DisplayReset => text.clear(),
            DisplayEvent::TextDelta { delta, part, .. } => {
                assert!(!delta.is_empty(), "an empty delta went out: {got:?}");
                assert_eq!(*part, Some(0));
                text.push_str(delta);
            }
            _ => {}
        }
    }
    text
}

/// The text of the assistant messages in the control lane's units.
fn unit_texts(got: &[Delivery]) -> Vec<Value> {
    assistant_units(got)
        .iter()
        .map(|unit| unit["unit"]["message"]["content"][0]["text"].clone())
        .collect()
}

/// Subscribers of either lane are shown a reply's words as its reads serve them, whether they
/// follow it from the start or attach in the middle: the attach snapshot is cleaned, and what
/// follows it completes the served text without a reset. The control lane's unit keeps the
/// model's own text.
#[tokio::test]
async fn subscribers_see_the_served_text_of_a_reply_live_and_on_attach() {
    let written = PIECES.concat();
    for ordered in [false, true] {
        let (side, gate) = slow_side(ordered).await;
        // The session's first run makes the session the readers attach to.
        gate.notify_one();
        assert!(matches!(
            side.send_request(
                "r1",
                untooled("first"),
                Some(planned("plan-1", Some(compacting_manifest(true))))
            )
            .await,
            SendOutcome::Active { .. }
        ));
        side.settled("r1").await;
        side.assert_completed("r1").await;

        let mut readers = vec![
            Reader::attach(&side, "plain from the start", false).await,
            Reader::attach(&side, "block order from the start", true).await,
        ];
        assert!(matches!(
            side.send_request("r2", untooled("second"), Some(planned("plan-1", None)))
                .await,
            SendOutcome::Active { .. } | SendOutcome::Pending { .. }
        ));
        for reader in &mut readers {
            reader.until(|got| shown(got).contains("entry in")).await;
            let label = reader.label;
            assert_eq!(
                shown(&reader.got),
                "The entry in",
                "{label}, ordered {ordered}"
            );
        }
        for (label, block_order) in [("plain attached", false), ("block order attached", true)] {
            let mut late = Reader::attach(&side, label, block_order).await;
            late.until(|got| !shown(got).is_empty()).await;
            assert_eq!(
                shown(&late.got),
                "The entry in",
                "{label}, ordered {ordered}"
            );
            readers.push(late);
        }
        gate.notify_one();
        side.settled("r2").await;
        side.assert_completed("r2").await;

        let read = side
            .registry
            .read(SessionReadRequest::new(side.key.clone(), Some(1), None))
            .await
            .unwrap();
        let read = serde_json::to_value(&read).unwrap();
        let served = assistant_texts(read["messages"].as_array().unwrap());
        assert_eq!(served.len(), 2, "{read}");
        for reader in &mut readers {
            let at = format!("{}, ordered {ordered}", reader.label);
            reader.until(|got| !unit_texts(got).is_empty()).await;
            // The plain lane may still hold its last words when the unit arrives.
            reader.until(|got| shown(got).ends_with("there.")).await;
            assert_eq!(vec![shown(&reader.got)], served[1], "{at}");
            assert_eq!(unit_texts(&reader.got), [json!(written)], "{at}");
            let withdrawn = reader
                .got
                .iter()
                .skip_while(|delivery| {
                    !matches!(delivery, Delivery::Display(event) if event.delta().is_some())
                })
                .filter(|delivery| {
                    matches!(delivery, Delivery::Display(event)
                        if matches!(**event, DisplayEvent::DisplayReset))
                })
                .count();
            assert_eq!(withdrawn, 0, "{at}: {:?}", reader.got);
        }
        assert!(side.registry.stop_and_seal().await);
    }
}
