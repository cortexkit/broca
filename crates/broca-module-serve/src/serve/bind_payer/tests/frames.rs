use std::io;
use std::sync::mpsc;

use broca_session_store::backend::before_next_log_sync_for_test;
use broca_session_store::keys::Cipher;
use tokio::io::DuplexStream;
use tokio::task::JoinHandle;

use super::super::super::{
    accepting_drain, connection, drain_writer, read_frame, write_frame, CancellationToken,
    ModuleControlResponse, ModuleHelloAckBody, ServeEnd, ServeIoError, PROTOCOL_VERSION,
};
use super::*;

mod claims;
mod closed;
mod cold;
mod creating_send;
mod resolved;

const BIND: u64 = 10;
const ROUTE: u16 = 7;

struct Peer {
    wire: DuplexStream,
    loop_task: JoinHandle<Result<ServeEnd, ServeIoError>>,
    writer_task: JoinHandle<Result<(), ServeIoError>>,
    describer: Arc<broca_subc::ModuleScopeDescriber>,
    scope_lookups: usize,
}

impl Peer {
    async fn connect(rig: &Rig, timing: TestTiming) -> Self {
        Self::connect_with_reader(rig, timing, None).await
    }

    async fn connect_with_reader(
        rig: &Rig,
        timing: TestTiming,
        reader_state: Option<Arc<crate::stall::State>>,
    ) -> Self {
        let hello_state = reader_state.clone();
        let (wire, module) = tokio::io::duplex(64 * 1024);
        let (mut reader, writer) = tokio::io::split(module);
        let (tx, rx) = broca_diagnostics::channel(16, Arc::default());
        let registry = Arc::new(rig.registry.clone());
        let describer = Arc::new(broca_subc::ModuleScopeDescriber::new());
        let services = connection::Services {
            startup_block: None,
            module_id: "broca".into(),
            handler: registry.clone(),
            health_registry: registry,
            vault_gauge: VaultGauge::not_in_use(),
            bus_connector: None,
            serves: Default::default(),
            consumer_routes: Default::default(),
            vault_auditor: None,
            scope_describer: Some(describer.clone()),
            agent_data: None,
            system_one: None,
            llm_tools: None,
            database_faults: Vec::new(),
        };
        let mut peer = Self {
            wire,
            describer,
            scope_lookups: 0,
            writer_task: tokio::spawn(drain_writer(writer, rx)),
            loop_task: tokio::spawn(async move {
                let drain = accepting_drain::Drain::default();
                let serve = connection::run_frame_loop(
                    &mut reader,
                    tx,
                    &services,
                    CancellationToken::new(),
                    None,
                    None,
                    &drain,
                    None,
                    Some((DECLARED, timing)),
                );
                match reader_state {
                    Some(state) => crate::stall::READER.scope(state, serve).await,
                    None => serve.await,
                }
            }),
        };
        if let Some(gate) = hello_state.as_ref().and_then(|state| state.gate.as_ref()) {
            guarded(gate.entered.notified()).await;
            gate.release.notify_one();
        }
        let hello = peer.recv().await;
        assert_eq!(hello.header.ty, FrameType::Hello);
        peer.send(frame(
            FrameType::HelloAck,
            0,
            0,
            hello.header.corr,
            serde_json::to_vec(&ModuleHelloAckBody {
                resume_token: None,
                negotiated_ver: PROTOCOL_VERSION,
                subc_ops: vec![],
                subc_capabilities: vec![subc_protocol::scope::CAP_SCOPES_V1.into()],
                storage: None,
                machine_id: None,
            })
            .unwrap(),
        ))
        .await;
        guarded(peer.describer.wait_registered()).await;
        peer
    }

    async fn send(&mut self, frame: Frame) {
        guarded(write_frame(&mut self.wire, &frame)).await.unwrap();
    }

    async fn recv(&mut self) -> Frame {
        let reply = guarded(read_frame(&mut self.wire)).await.unwrap().unwrap();
        if reply.header.ty == FrameType::Request && body(&reply)["op"] == "scope.describe" {
            self.scope_lookups += 1;
        }
        reply
    }

    async fn bind(&mut self, rig: &Rig, corr: u64, stamp: ScopeStamp) {
        self.send(Input::owner(rig, stamp).frame(corr)).await;
    }

    async fn health(&mut self, corr: u64) {
        self.send(frame(
            FrameType::Request,
            0,
            0,
            corr,
            serde_json::to_vec(&ModuleControlRequest::HealthCheck {}).unwrap(),
        ))
        .await;
        let reply = self.recv().await;
        expect_header(&reply, FrameType::Response, 0, 0, corr);
        assert!(matches!(
            serde_json::from_slice::<ModuleControlResponse>(&reply.body).unwrap(),
            ModuleControlResponse::HealthCheck { .. }
        ));
    }

    async fn route_probe(&mut self, bind: u64, installed: bool) {
        let epoch = u32::try_from(bind).unwrap();
        let corr = 100 + bind;
        // A published route answers this malformed request inline; an unpublished one drops it
        // before decoding. The loop answers the Ping only after handling the earlier frame.
        self.send(frame(FrameType::Request, ROUTE, epoch, corr, vec![b'{']))
            .await;
        self.send(frame(FrameType::Ping, 0, 0, corr + 100, vec![]))
            .await;
        if installed {
            let reply = self.recv().await;
            expect_header(&reply, FrameType::Error, ROUTE, epoch, corr);
            assert_eq!(body(&reply)["code"], "invalid_request");
        }
        expect_header(&self.recv().await, FrameType::Pong, 0, 0, corr + 100);
    }

    async fn goodbye(&mut self, channel: u16, epoch: u32) {
        self.send(frame(FrameType::Goodbye, channel, epoch, 0, vec![]))
            .await;
    }

    async fn finish(mut self) {
        self.goodbye(0, 0).await;
        let end = guarded(self.loop_task).await.unwrap().unwrap();
        assert!(matches!(end, ServeEnd::Goodbye));
        self.describer.detach();
        assert!(
            guarded(read_frame(&mut self.wire)).await.unwrap().is_none(),
            "the wire carried a late or duplicate reply"
        );
        guarded(self.writer_task).await.unwrap().unwrap();
    }
}

fn frame(ty: FrameType, channel: u16, epoch: u32, corr: u64, body: Vec<u8>) -> Frame {
    Frame::build(ty, control_flags(), channel, epoch, corr, body).unwrap()
}

fn expect_header(frame: &Frame, ty: FrameType, channel: u16, epoch: u32, corr: u64) {
    let header = &frame.header;
    assert_eq!(
        (header.ty, header.channel, header.epoch, header.corr),
        (ty, channel, epoch, corr)
    );
}

fn body(frame: &Frame) -> serde_json::Value {
    serde_json::from_slice(&frame.body).unwrap()
}

fn acknowledged(reply: &Frame, corr: u64) {
    expect_header(reply, FrameType::Response, 0, 0, corr);
    assert_eq!(
        body(reply),
        serde_json::to_value(ModuleControlResponse::RouteBindAck {}).unwrap()
    );
}

fn refused(reply: &Frame, corr: u64) {
    expect_header(reply, FrameType::Error, 0, 0, corr);
    assert_eq!(
        body(reply),
        json!({"code": "transient", "detail": {"class": "transient"}, "message": TRANSIENT_MESSAGE})
    );
}

struct WalCut {
    reached: tokio::sync::oneshot::Receiver<()>,
    release: mpsc::Sender<io::Result<()>>,
}

impl WalCut {
    fn arm(rig: &Rig) -> Self {
        Self::at_sync(rig, false)
    }

    fn arm_lock(rig: &Rig) -> Self {
        Self::at_sync(rig, true)
    }

    fn at_sync(rig: &Rig, after_writer_open: bool) -> Self {
        let (reached, reception) = tokio::sync::oneshot::channel();
        let (release, verdict) = mpsc::channel();
        let root = StorageClass::Ordinary.store_root(&rig.root);
        let cut = move || {
            reached
                .send(())
                .map_err(|_| io::Error::other("WAL cut observer dropped"))?;
            verdict
                .recv_timeout(EVENT_HANG_GUARD)
                .map_err(io::Error::other)?
        };
        if after_writer_open {
            before_next_log_sync_for_test(root.clone(), move || {
                before_next_log_sync_for_test(root, cut);
                Ok(())
            });
        } else {
            before_next_log_sync_for_test(root, cut);
        }
        Self {
            reached: reception,
            release,
        }
    }

    async fn held(&mut self) {
        guarded(&mut self.reached).await.unwrap();
    }

    fn release(self, verdict: io::Result<()>) {
        self.release.send(verdict).unwrap();
    }
}

async fn opened(name: &str, cipher: Cipher) -> (Rig, ActorHandle, BillingBinding) {
    let rig = Rig::new(&format!("frame-{name}-{}", cipher.label())).await;
    let original = incumbent(true);
    rig.seed_with(
        &Rig::deployment().creating(cipher),
        Some(&stored_scope()),
        std::slice::from_ref(&original),
        &[],
    )
    .await;
    let handle = rig.open().await;
    (rig, handle, original)
}

async fn check_lock(rig: &Rig, cipher: Cipher, original: BillingBinding) {
    let lock = original.locked_copy().unwrap();
    let reopened = rig.check_records(&[original, lock.clone()]).await;
    assert_eq!(reopened.head().cipher(), cipher);
    assert_eq!(reopened.operations.owner.billing_binding(), Some(&lock));
}

fn long_window() -> TestTiming {
    TestTiming {
        window: Some(EVENT_HANG_GUARD + LONG_WINDOW),
        ..TestTiming::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bind_waits_for_the_sync_barrier_without_blocking_health() {
    for cipher in Cipher::ALL {
        let (rig, _, original) = opened("sync", cipher).await;
        let mut peer = Peer::connect(&rig, long_window()).await;
        let mut cut = WalCut::arm(&rig);
        peer.bind(&rig, BIND, stamp("changed")).await;
        cut.held().await;
        peer.route_probe(BIND, false).await;
        peer.health(20).await;

        cut.release(Ok(()));
        acknowledged(&peer.recv().await, BIND);
        peer.route_probe(BIND, true).await;
        check_lock(&rig, cipher, original).await;
        peer.finish().await;
    }
}

const TIMELY: Duration = Duration::from_secs(5);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_real_one_second_deadline_refuses_while_the_sync_is_held() {
    let cipher = Cipher::XChaCha20Poly1305;
    let (rig, _, original) = opened("one-second", cipher).await;
    let mut peer = Peer::connect(&rig, TestTiming::default()).await;
    let mut cut = WalCut::arm(&rig);
    let start = Instant::now();
    peer.bind(&rig, BIND, stamp("changed")).await;
    cut.held().await;
    let reply = tokio::time::timeout_at(start + Duration::from_millis(1750), peer.recv())
        .await
        .expect("the bind did not refuse while the WAL was still held");
    assert!(start.elapsed() >= Duration::from_secs(1));
    refused(&reply, BIND);
    peer.route_probe(BIND, false).await;

    cut.release(Ok(()));
    check_lock(&rig, cipher, original).await;
    peer.route_probe(BIND, false).await;
    peer.finish().await;
}

/// A chat that is busy, as while it prepares a turn, lets the owner of a scope in that pays for
/// itself: nobody else's account is at stake. An expired stamp opens nothing even then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_busy_chat_lets_an_owner_in_that_pays_for_itself() {
    let cipher = Cipher::XChaCha20Poly1305;
    let (rig, _, original) = opened("busy", cipher).await;
    let mut expiring = ordinary("incumbent");
    expiring.expires_at_ms = Some(wall_ms() + 500);
    // One is still asking when its window ends, one only gets to ask after that, and one has a
    // stamp that expires first. Their owner is checked before the chat gets busy.
    let mut own = Vec::new();
    for (window, stamp, opens) in [
        (Duration::from_secs(4), ordinary("incumbent"), true),
        (Duration::from_secs(1), ordinary("incumbent"), true),
        (Duration::from_secs(4), expiring, false),
    ] {
        let pause = Arc::new(TestPause::default());
        let timing = TestTiming {
            window: Some(window),
            before_dispatch: Some(pause.clone()),
            ..TestTiming::default()
        };
        let mut peer = Peer::connect(&rig, timing).await;
        peer.bind(&rig, BIND, stamp).await;
        guarded(pause.reached.notified()).await;
        own.push((peer, pause, opens));
    }
    let mut peer = Peer::connect(&rig, TestTiming::default()).await;
    let mut cut = WalCut::arm(&rig);
    peer.bind(&rig, BIND, stamp("changed")).await;
    cut.held().await;
    refused(&peer.recv().await, BIND);

    for (own, pause, opens) in &mut own {
        pause.release.notify_one();
        let reply = own.recv().await;
        if *opens {
            acknowledged(&reply, BIND);
        } else {
            refused(&reply, BIND);
        }
        own.route_probe(BIND, *opens).await;
    }
    cut.release(Ok(()));
    check_lock(&rig, cipher, original).await;
    for (own, ..) in own {
        own.finish().await;
    }
    peer.finish().await;
}

fn wall_ms() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn earlier_stamp_expiry_refuses_while_the_sync_is_held() {
    let cipher = Cipher::None;
    let (rig, _, original) = opened("stamp-expiry", cipher).await;
    let mut peer = Peer::connect(&rig, long_window()).await;
    let mut cut = WalCut::arm(&rig);
    let mut changing = stamp("changed");
    let expiry = wall_ms() + 800;
    changing.expires_at_ms = Some(expiry);
    let start = Instant::now();
    peer.bind(&rig, BIND, changing).await;
    cut.held().await;
    let reply = tokio::time::timeout_at(start + TIMELY, peer.recv())
        .await
        .expect("the bind used the longer observation window instead of the stamp expiry");
    assert!(wall_ms() >= expiry);
    refused(&reply, BIND);
    peer.route_probe(BIND, false).await;

    cut.release(Ok(()));
    check_lock(&rig, cipher, original).await;
    peer.route_probe(BIND, false).await;
    peer.finish().await;
}

#[tokio::test]
async fn a_successful_completion_is_refused_if_its_deadline_passes_before_publication() {
    let cipher = Cipher::None;
    let (rig, _, original) = opened("late-result", cipher).await;
    let result = Arc::new(TestPause::default());
    let timing = TestTiming {
        before_result: Some(result.clone()),
        ..long_window()
    };
    let window = timing.window.unwrap();
    let mut peer = Peer::connect(&rig, timing).await;
    peer.bind(&rig, BIND, stamp("changed")).await;
    guarded(result.reached.notified()).await;
    peer.route_probe(BIND, false).await;
    tokio::time::pause();
    tokio::time::advance(window).await;
    tokio::time::resume();
    result.release.notify_one();

    refused(&peer.recv().await, BIND);
    peer.route_probe(BIND, false).await;
    check_lock(&rig, cipher, original).await;
    peer.finish().await;
}

#[tokio::test]
async fn a_successful_completion_cannot_publish_after_actor_replacement() {
    let cipher = Cipher::XChaCha20Poly1305;
    let (rig, old, original) = opened("replaced-actor", cipher).await;
    let result = Arc::new(TestPause::default());
    let mut peer = Peer::connect(
        &rig,
        TestTiming {
            before_result: Some(result.clone()),
            ..long_window()
        },
    )
    .await;
    peer.bind(&rig, BIND, stamp("changed")).await;
    guarded(result.reached.notified()).await;
    peer.route_probe(BIND, false).await;
    rig.retire().await;
    assert_ne!(rig.open().await.gen, old.gen);
    result.release.notify_one();

    refused(&peer.recv().await, BIND);
    peer.route_probe(BIND, false).await;
    check_lock(&rig, cipher, original).await;
    peer.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn route_goodbye_cancels_the_waiter_but_not_the_accepted_lock() {
    let cipher = Cipher::None;
    let (rig, _, original) = opened("cancelled", cipher).await;
    let result = Arc::new(TestPause::default());
    let mut peer = Peer::connect(
        &rig,
        TestTiming {
            before_result: Some(result.clone()),
            ..long_window()
        },
    )
    .await;
    let mut cut = WalCut::arm(&rig);
    peer.bind(&rig, BIND, stamp("changed")).await;
    cut.held().await;
    peer.goodbye(ROUTE, u32::try_from(BIND).unwrap()).await;
    // The task stops waiting while the actor still cannot answer. A health round trip proves
    // the frame loop remains available after reading the cancellation.
    guarded(result.reached.notified()).await;
    peer.health(20).await;
    result.release.notify_one();
    guarded(result.handled.notified()).await;
    cut.release(Ok(()));

    check_lock(&rig, cipher, original).await;
    peer.route_probe(BIND, false).await;
    peer.finish().await;
}

#[tokio::test]
async fn a_successful_completion_cannot_publish_after_its_mailbox_closes() {
    let cipher = Cipher::XChaCha20Poly1305;
    let closing = Arc::new(TestPause::default());
    let rig = Rig::with_pauses("frame-closed-mailbox", None, Some(closing.clone())).await;
    let original = incumbent(true);
    rig.seed(Some(&stored_scope()), std::slice::from_ref(&original), &[])
        .await;
    rig.open().await;
    let OwnerPayerTargetSlot::Open(target) = rig.registry.capture_owner_payer_target(&rig.key)
    else {
        panic!("expected a real open actor");
    };
    assert!(target.is_current(&rig.registry));

    let result = Arc::new(TestPause::default());
    let mut peer = Peer::connect(
        &rig,
        TestTiming {
            before_result: Some(result.clone()),
            ..long_window()
        },
    )
    .await;
    peer.bind(&rig, BIND, stamp("changed")).await;
    guarded(result.reached.notified()).await;
    let registry = rig.registry.clone();
    let stop = tokio::spawn(async move { registry.stop_and_seal().await });
    // Shutdown closes the receiver before the executor's close callback, but leaves the open
    // slot intact until the callback returns. The final gate must look past the slot state.
    guarded(closing.reached.notified()).await;
    assert_eq!(rig.registry.slot_state(&rig.key), Some("open"));
    assert!(!target.is_current(&rig.registry));
    result.release.notify_one();
    refused(&peer.recv().await, BIND);
    peer.route_probe(BIND, false).await;
    assert_eq!(rig.registry.slot_state(&rig.key), Some("open"));

    closing.release.notify_one();
    assert!(guarded(stop).await.unwrap());
    check_lock(&rig, cipher, original).await;
    peer.finish().await;
}

#[tokio::test]
async fn a_stale_success_does_not_publish_or_acknowledge_the_pending_replacement() {
    let cipher = Cipher::None;
    let (rig, _, original) = opened("stale-bind", cipher).await;
    let result = Arc::new(TestPause::default());
    let mut peer = Peer::connect(
        &rig,
        TestTiming {
            before_result: Some(result.clone()),
            ..long_window()
        },
    )
    .await;
    peer.bind(&rig, BIND, stamp("changed")).await;
    guarded(result.reached.notified()).await;
    let replacement = BIND + 1;
    let address = rig.resolver.address.arm();
    peer.bind(&rig, replacement, stamp("incumbent")).await;
    guarded(rig.resolver.address.reached.notified()).await;

    result.release.notify_one();
    guarded(result.handled.notified()).await;
    peer.route_probe(BIND, false).await;
    peer.route_probe(replacement, false).await;
    address.send(()).unwrap();
    acknowledged(&peer.recv().await, replacement);
    peer.route_probe(BIND, false).await;
    peer.route_probe(replacement, true).await;
    check_lock(&rig, cipher, original).await;
    peer.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_failed_sync_barrier_never_grants_a_route() {
    for cipher in Cipher::ALL {
        let (rig, _, _) = opened("failed-sync", cipher).await;
        let mut peer = Peer::connect(&rig, long_window()).await;
        let mut cut = WalCut::arm(&rig);
        peer.bind(&rig, BIND, stamp("changed")).await;
        cut.held().await;
        peer.route_probe(BIND, false).await;
        cut.release(Err(io::Error::other("synthetic WAL sync failure")));

        refused(&peer.recv().await, BIND);
        peer.route_probe(BIND, false).await;
        peer.finish().await;
        // The cut is after append, so replay can see the bytes even though the actor could not
        // confirm the barrier. A failed barrier makes no claim about crash durability.
        guarded(rig.registry.wait_for_session_close(&rig.key)).await;
    }
}
