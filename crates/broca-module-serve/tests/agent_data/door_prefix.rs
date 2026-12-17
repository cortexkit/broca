//! A move's prepare and export check the bytes the session door already holds for a session's
//! stream against the stream copy cached here, because an export sends only the bytes past the
//! door's durable end while the cut seals everything the door holds.
use super::*;
use broca_session_store::{keys::Cipher, keys::DeploymentKey, session::moves};

/// Encrypted export frames carry fresh randomness, so two exports of one snapshot have the same
/// length and different bytes.
fn key() -> DeploymentKey {
    DeploymentKey::new(7, &[4; 32]).creating(Cipher::XChaCha20Poly1305)
}

fn sha(bytes: &[u8]) -> String {
    broca_records::move_fence::digest(bytes)
}

struct Source {
    rig: Rig,
    door: Arc<FakeDoor>,
    session: BindIdentity,
    reference: String,
    cache: PathBuf,
    wire: Wire,
}

impl Source {
    async fn new(tag: &str) -> Self {
        let door = Arc::new(FakeDoor::default());
        let rig = rig(root(tag), door.clone(), key()).await;
        let session = rig.session(tag);
        rig.seed(&session, true).await;
        let reference = rig.params(CUT, std::slice::from_ref(&session))["refs"][0]["ref"]
            .as_str()
            .unwrap()
            .to_owned();
        let cache = rig
            .root
            .join("session-store-moves/streams")
            .join(broca_core::session_addr(&session));
        let wire = Wire::new(&rig, entorhinal(), true).await;
        Self {
            rig,
            door,
            session,
            reference,
            cache,
            wire,
        }
    }
    fn params(&self, cut: &str) -> Value {
        self.rig.params(cut, std::slice::from_ref(&self.session))
    }
    async fn call(&mut self, op: &str, cut: &str) -> Result<Value, Value> {
        let params = self.params(cut);
        self.wire.call(op, params).await
    }
    fn door_stream(&self) -> Vec<u8> {
        self.door
            .streams
            .lock()
            .unwrap()
            .get(&self.reference)
            .cloned()
            .unwrap_or_default()
    }
    fn set_door_stream(&self, bytes: Vec<u8>) {
        self.door
            .streams
            .lock()
            .unwrap()
            .insert(self.reference.clone(), bytes);
    }
    fn cached(&self) -> Vec<u8> {
        std::fs::read(&self.cache).unwrap()
    }
    /// One finished move out and back: the door and the copy here then hold the same stream.
    async fn moved_once(&mut self) -> Vec<u8> {
        self.call("prepare", CUT).await.unwrap();
        self.call("export", CUT).await.unwrap();
        self.call("abort", CUT).await.unwrap();
        let held = self.door_stream();
        assert_eq!(held, self.cached());
        held
    }
    /// A prepare that reads the door's durable end as zero, as a door that lags behind an
    /// admission it has not yet applied answers, rewriting the copy from the start with a new
    /// encoding of the same snapshot.
    async fn rewrite_while_the_door_lags(&mut self, cut: &str) {
        let held = self.door.streams.lock().unwrap().remove(&self.reference);
        self.call("prepare", cut).await.unwrap();
        self.call("abort", cut).await.unwrap();
        if let Some(held) = held {
            self.set_door_stream(held);
        }
    }
    fn counts(&self) -> (usize, usize) {
        (
            self.door.digests.load(Ordering::SeqCst),
            self.door.stream_reads.load(Ordering::SeqCst),
        )
    }
}

/// The door holds the first frame in one encoding and the copy here holds another of the same
/// length. A later prepare must report the digest of what the door will seal: it repairs the
/// copy from the door first, so the export appends to the door's own bytes.
#[tokio::test]
async fn prepare_repairs_a_copy_whose_bytes_below_the_door_end_differ() {
    let mut source = Source::new("door-prefix-repair").await;
    let held = source.moved_once().await;
    source
        .rewrite_while_the_door_lags("11111111111111111111111111111111")
        .await;
    let rewritten = source.cached();
    assert_eq!(rewritten.len(), held.len());
    assert_ne!(
        rewritten, held,
        "the snapshot was encoded the same way twice"
    );
    let third = "22222222222222222222222222222222";
    let prepared = source.call("prepare", third).await.unwrap();
    source.call("export", third).await.unwrap();
    let admitted = source.door_stream();
    assert!(admitted.starts_with(&held));
    assert!(admitted.len() > held.len());
    assert_eq!(
        prepared["items"][0]["digest"],
        json!(sha(&admitted)),
        "prepare reported a digest the door's stream will never seal"
    );
    assert_eq!(prepared["items"][0]["endOffset"], json!(admitted.len()));
    assert_eq!(source.cached(), admitted);
    assert!(
        source.counts().1 > 0,
        "the copy was not read back from the door"
    );
}

/// A door stream whose frame fails its own hash can't be repaired or sealed over: prepare
/// refuses it for good, names it, and changes nothing.
#[tokio::test]
async fn prepare_refuses_a_door_stream_whose_frame_fails_its_hash() {
    let mut source = Source::new("door-prefix-corrupt").await;
    let held = source.moved_once().await;
    let mut corrupt = held.clone();
    corrupt[moves::STREAM.len() + 40 + 5] ^= 1;
    source.set_door_stream(corrupt.clone());
    let refusal = assert_code(
        source
            .call("prepare", "11111111111111111111111111111111")
            .await,
        "participant_failed",
    );
    assert_eq!(
        refusal["detail"],
        json!({"reason": "door_stream_invalid"}),
        "{refusal}"
    );
    let message = refusal.to_string();
    assert!(message.contains(&source.reference), "{message}");
    assert!(
        message.contains(&format!("offset {}", moves::STREAM.len())),
        "{message}"
    );
    assert_eq!(source.door_stream(), corrupt, "the door was written");
    assert_eq!(source.cached(), held, "the copy changed");
    assert!(!source
        .rig
        .fence(&source.session)
        .with_extension("moving")
        .exists());
}

/// When the door's bytes are the copy's, each check costs one digest and nothing is read back.
#[tokio::test]
async fn a_door_that_matches_the_copy_is_only_asked_for_its_digest() {
    let mut source = Source::new("door-prefix-equal").await;
    source.moved_once().await;
    source.door.digests.store(0, Ordering::SeqCst);
    let cut = "11111111111111111111111111111111";
    let prepared = source.call("prepare", cut).await.unwrap();
    // One when prepare plans, one before it appends to the copy.
    assert_eq!(source.counts(), (2, 0));
    source.call("export", cut).await.unwrap();
    assert_eq!(source.counts(), (3, 0));
    assert_eq!(
        prepared["items"][0]["digest"],
        json!(sha(&source.door_stream()))
    );
}

/// The door's end moved between prepare and export. An export refuses, as a retry, while what
/// the door gained differs from the copy, and goes ahead once it is the copy's own bytes.
#[tokio::test]
async fn export_refuses_a_door_end_that_moved_onto_other_bytes() {
    let mut source = Source::new("door-prefix-moved").await;
    let prepared = source.call("prepare", CUT).await.unwrap();
    let cached = source.cached();
    let gained = cached.len() / 2;
    let mut other = cached[..gained].to_vec();
    other[gained - 1] ^= 1;
    source.set_door_stream(other.clone());
    let refusal = assert_code(source.call("export", CUT).await, "unavailable");
    assert!(
        refusal.to_string().contains("door_prefix_changed"),
        "{refusal}"
    );
    assert_eq!(source.door_stream(), other, "the export admitted bytes");
    source.set_door_stream(cached[..gained].to_vec());
    source.call("export", CUT).await.unwrap();
    assert_eq!(source.door_stream(), cached);
    assert_eq!(prepared["items"][0]["digest"], json!(sha(&cached)));
}

/// An admission that lands at the door after the move that sent it gave up, carrying an earlier
/// encoding of the stream, while a later prepare rewrote the copy from the door's then-empty
/// end. The export finds the door's end moved onto bytes that aren't the copy's and refuses;
/// the next prepare repairs the copy, and the move then seals what it reported.
#[tokio::test]
async fn a_late_admission_of_an_earlier_encoding_is_caught_and_repaired() {
    let mut source = Source::new("door-prefix-late").await;
    source.call("prepare", CUT).await.unwrap();
    let abandoned = source.cached();
    source.call("abort", CUT).await.unwrap();
    let second = "11111111111111111111111111111111";
    source.call("prepare", second).await.unwrap();
    assert_ne!(source.cached(), abandoned);
    source.set_door_stream(abandoned.clone());
    let refusal = assert_code(source.call("export", second).await, "unavailable");
    assert!(
        refusal.to_string().contains("door_prefix_changed"),
        "{refusal}"
    );
    assert_eq!(source.door_stream(), abandoned);
    source.call("abort", second).await.unwrap();
    let third = "22222222222222222222222222222222";
    let prepared = source.call("prepare", third).await.unwrap();
    source.call("export", third).await.unwrap();
    let admitted = source.door_stream();
    assert!(admitted.starts_with(&abandoned));
    assert_eq!(prepared["items"][0]["digest"], json!(sha(&admitted)));
}
