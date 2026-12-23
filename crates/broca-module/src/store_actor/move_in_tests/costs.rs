//! What taking a chat in costs, however long its sealed history is.

use broca_session_store::session::SealedPart as OpenedPart;
use broca_session_store::synthetic::{write_long, Long};

use super::*;

/// The messages of the two chats.
const SHORT: usize = 2_000;
const LONG: usize = 32_000;

/// The parts in one memory store.
struct Stored(&'static MemoryBackend);

#[async_trait]
impl PartStores for Stored {
    async fn open(&self, part: &EarlierPart) -> Result<Box<dyn OpenPart>, PartError> {
        let opened = OpenedPart::open(self.0, &deployment(), &part.part).await?;
        Ok(Box::new(opened))
    }

    async fn name_parts(
        &self,
        _parts: &[EarlierPart],
        _naming: &SessionAddr,
    ) -> Result<Box<dyn Send + Sync>, String> {
        Ok(Box::new(()))
    }
}

/// How long the import of a chat with `messages` messages took, and the objects it read of the
/// sealed part and their bytes. The last 40 or so messages are in use.
async fn cost(messages: usize) -> (std::time::Duration, usize, usize, usize) {
    let long = Long {
        run_messages: 8,
        window: 40,
        ..Long::new(messages)
    };
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let triple = SessionTriple {
        project_root: "/project".into(),
        harness: "broca".into(),
        session: "long-chat".into(),
    };
    let addr = SessionAddr("0123456789abcdef".into());
    let mut session = Session::create(backend, addr, triple, &deployment(), false)
        .await
        .unwrap();
    write_long(&mut session, &long, |_| {}).await.unwrap();
    let part = session.sealed_part().await.unwrap().unwrap();
    let newest = Served::of(&session).newest;
    let after = part.through.ordinal;
    let parts = MemoryParts::default();
    let in_use = neutral_messages(&session, &parts, after, newest, &unread())
        .await
        .unwrap();
    let count = in_use.len();
    let media = media_of(&session, &in_use).await.unwrap();
    let header = json!({"tag_floor": 9_000_000, "sealed": {"parts": [reference(&part)]}});
    let packed = Arc::new(Packed::of(&to_package(&in_use).unwrap(), &media, header));
    let mut actor = empty(None).await;
    let mut command = command(&packed, packed.request(), Told::default());
    command.parts = Arc::new(Stored(backend));

    let before = (backend.object_reads(), backend.object_bytes_read());
    let begun = std::time::Instant::now();
    let outcome = asked(&mut actor, command).await;
    let took = begun.elapsed();
    assert!(matches!(outcome, StoreOutcome::MovedIn(_)), "{outcome:?}");
    let objects = backend.object_reads() - before.0;
    (took, count, objects, backend.object_bytes_read() - before.1)
}

/// The sealed history is sixteen times as long. Its length only shows in the depth of the tree that
/// finds a message in it, and in the list of its sealed pieces, which every open of a session reads
/// and which has a few bytes for each message here.
#[tokio::test]
async fn a_long_chat_comes_in_like_a_short_one() {
    let short = cost(SHORT).await;
    let long = cost(LONG).await;
    println!("time, messages in use, objects and bytes read: {short:?} and {long:?}");
    assert_eq!(short.1, long.1, "the same messages are in use");
    assert!(long.2 <= 2 * short.2, "{short:?} and {long:?}");
    assert!(
        long.3 <= short.3 + 4 * (LONG - SHORT),
        "{short:?} and {long:?}"
    );
}
