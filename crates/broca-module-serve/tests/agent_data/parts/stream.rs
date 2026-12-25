//! The stream that carries a part: what a computer takes from it has to be all that was sealed, and
//! nobody discards it while a move needs it.
use super::source::{holder, only, stream};
use super::*;
use broca_records::move_fence::hold;

const LEAVING: &str = "11112222333344441111222233334444";
const OTHER: &str = "55556666777788885555666677778888";

/// The copy that `away` sends of the first part, and one that differs in when it was left. Both are
/// whole, and equally long.
async fn two_copies(chat: &Switched) -> [Vec<u8>; 2] {
    let runtime = chat.away.registry.store_runtime().unwrap();
    let copy = part::export(&runtime, &chat.lived).await.unwrap();
    let address = addr(&chat.lived).0;
    let kept = left::read_left(&chat.away.root, &address).unwrap().unwrap();
    let mut other = kept.clone();
    other.left_at_ms += 1;
    left::write_left(&chat.away.root, &address, &other).unwrap();
    let other = part::export(&runtime, &chat.lived).await.unwrap();
    left::write_left(&chat.away.root, &address, &kept).unwrap();
    assert_eq!(copy.len(), other.len());
    assert_ne!(copy, other);
    [copy, other]
}

/// A copy is checked by itself, but only the digest of the whole stream says that it is the one that
/// was sealed. A stream that isn't is refused, whichever part of it differs, and nothing is taken.
#[tokio::test]
async fn a_stream_that_is_not_the_sealed_one_is_refused() {
    let chat = switched("part-stream-damaged").await;
    let [copy, other] = two_copies(&chat).await;
    // An earlier move's copy still stands in front of the one to take.
    let sealed = [&copy[..], &copy[..]].concat();
    let mut damaged = sealed.clone();
    damaged[copy.len() / 2] ^= 1;
    let replaced = [&copy[..], &other[..]].concat();
    let at = stream(&chat.lived);
    let params = only(BACK, &chat.lived);
    let digest = broca_records::move_fence::digest(&sealed);
    *chat.door.digest.lock().unwrap() = Some(digest);
    let mut to = Wire::new(&chat.home, entorhinal(), true).await;
    for (what, served) in [("damaged", &damaged), ("replaced", &replaced)] {
        chat.door.plant(BACK, &at, served.clone());
        refused(&chat, &params, "digest_mismatch").await;
        let diverged = to.call("diverged", params.clone()).await.unwrap();
        assert_eq!(diverged["refs"][0]["state"], "unknown", "{what}");
    }

    // What was sealed is taken, and only that is put in place.
    chat.door.plant(BACK, &at, sealed.clone());
    to.call("import", params.clone()).await.unwrap();
    let before = chat.home.stored(&chat.lived);
    for served in [damaged, replaced] {
        chat.door.plant(BACK, &at, served);
        assert_code(to.call("activate", params.clone()).await, "digest_mismatch");
        assert_eq!(chat.home.stored(&chat.lived), before);
        assert!(left::left_addresses(&chat.home.root).unwrap().is_empty());
    }
    chat.door.plant(BACK, &at, sealed);
    to.call("activate", params).await.unwrap();
    assert!(matches!(
        chat.home.registry.check_move(&chat.lived, false),
        Err(OpenError::SessionLeft)
    ));
}

/// A second move that wants the part is refused before it touches what the first one sent.
#[tokio::test]
async fn a_second_move_leaves_the_stream_that_the_first_one_filled() {
    let chat = switched("part-stream-second").await;
    let session = &chat.lived;
    let [copy, _] = two_copies(&chat).await;
    let mut from = Wire::new(&chat.away, entorhinal(), true).await;
    let params = only(LEAVING, session);
    from.call("prepare", params.clone()).await.unwrap();
    from.call("export", params.clone()).await.unwrap();
    // The mover hasn't sealed the cut yet, so the door would let the stream go.
    assert_code(from.call("prepare", only(OTHER, session)).await, "busy");
    assert_eq!(chat.door.floor(&stream(session)), 0);
    assert_eq!(chat.door.streams.lock().unwrap()[&stream(session)], copy);
    assert_eq!(holder(&chat.away, session).as_deref(), Some(LEAVING));
    chat.door.seal(LEAVING);
    let mut to = Wire::new(&chat.home, entorhinal(), true).await;
    to.call("import", params).await.unwrap();
}

/// Lets the rig discard what it noted, and waits until it looked at every note.
async fn discards(rig: &Rig, done: &BindIdentity) {
    let done = locator_of(done);
    // Looks follow one another. So once the note of the second round is gone, the look that began
    // with the first one is over.
    for _ in 0..2 {
        hold::note_used_stream(&rig.root, &done).unwrap();
        rig.service.reconcile_boot().await.unwrap();
        broca_test_support::wait_until("the noted streams are looked at", async || {
            match hold::used_part_streams(&rig.root).unwrap() {
                noted if noted.contains(&done) => Err(format!("{noted:?}")),
                _ => Ok(()),
            }
        })
        .await;
    }
}

/// A stream that an earlier move left to be discarded waits while another move fills it again.
#[tokio::test]
async fn a_noted_stream_is_not_discarded_while_a_move_fills_it() {
    let chat = switched("part-stream-noted").await;
    let (away, door, session) = (&chat.away, &chat.door, &chat.lived);
    let mut from = Wire::new(away, entorhinal(), true).await;
    // The first move was called off after it sent something, and the door still keeps its cut.
    let params = only(OTHER, session);
    from.call("prepare", params.clone()).await.unwrap();
    from.call("export", params.clone()).await.unwrap();
    door.seal(OTHER);
    from.call("abort", params).await.unwrap();

    let params = only(LEAVING, session);
    from.call("prepare", params.clone()).await.unwrap();
    from.call("export", params.clone()).await.unwrap();
    door.end_cut(OTHER);
    discards(away, &chat.between).await;
    let noted = hold::used_part_streams(&away.root).unwrap();
    assert_eq!(noted, [locator_of(session)]);
    assert_eq!(door.floor(&stream(session)), 0);
    door.seal(LEAVING);
    let mut to = Wire::new(&chat.home, entorhinal(), true).await;
    to.call("import", params.clone()).await.unwrap();

    // Once that move is over the stream goes.
    let mut done = params;
    done["holder"] = json!("the other computer");
    from.call("release", done).await.unwrap();
    door.end_cut(LEAVING);
    discards(away, &chat.between).await;
    assert!(hold::used_part_streams(&away.root).unwrap().is_empty());
    let end = door.streams.lock().unwrap()[&stream(session)].len() as u64;
    assert_eq!(door.floor(&stream(session)), end);
}
