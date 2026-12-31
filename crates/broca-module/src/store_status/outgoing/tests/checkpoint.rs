use super::*;
use crate::session_cmd::SendKey;
use std::num::NonZeroU128;
use std::sync::Arc;

fn exchange(id: u128) -> NonZeroU128 {
    NonZeroU128::new(id).unwrap()
}

fn encode(snapshot: &Snapshot) -> Vec<u8> {
    let mut bytes = Vec::new();
    snapshot.write_checkpoint(&mut bytes).unwrap();
    bytes
}

#[test]
fn outgoing_checkpoint_empty_selection_never_hashes_group_keys() {
    let built = Snapshot::for_exchange(exchange(8), []);
    let bytes = encode(&built);
    let reopened = Snapshot::read_checkpoint(bytes.as_slice(), bytes.len() as u64).unwrap();
    let agent = OpeningAgentId::new("agent-without-receipts").unwrap();
    for snapshot in [built, reopened] {
        let subject = chat();
        let selected = snapshot.select_names(&subject, Some(&agent), None);
        assert_eq!(selected.groups().count(), 0);
        assert!(!snapshot.covers_reference(&subject));
        assert!(snapshot
            .with_incoming(&selected, None, Some(&agent))
            .is_none());
        assert_eq!(snapshot.counts(), (0, 0));
        assert_eq!(snapshot.group_key_hashes(), 0);
    }
}

#[tokio::test]
async fn outgoing_checkpoint_collected_batches_encode_in_canonical_order() {
    let a = chat();
    let b = SessionTriple {
        session: "other".into(),
        ..a.clone()
    };
    let make = |batches| Snapshot::for_exchange(exchange(11), batches);
    let first = make([
        verified_batch(&a, &[("third", "sender"), ("first", "sender")]).await,
        verified_batch(&b, &[("other", "sender")]).await,
        verified_batch(&a, &[("first", "sender"), ("second", "sender")]).await,
    ]);
    let second = make([
        verified_batch(&a, &[("second", "sender"), ("first", "sender")]).await,
        verified_batch(&b, &[("other", "sender")]).await,
        verified_batch(&a, &[("first", "sender"), ("third", "sender")]).await,
    ]);
    let bytes = encode(&first);
    assert_eq!(bytes, encode(&second));
    let reopened = Snapshot::read_checkpoint(bytes.as_slice(), bytes.len() as u64).unwrap();
    assert_eq!(reopened.exchange_id(), exchange(11));
    assert_eq!(
        first.history_for_creation(&a, 7),
        reopened.history_for_creation(&a, 7)
    );
    assert_eq!(reopened.counts(), (0, 0));
    assert_eq!(reopened.group_key_hashes(), 0);
    assert!(reopened.covers_reference(&a));
    assert_eq!(reopened.group_key_hashes(), 1);
    let group = reopened.select(&a).unwrap();
    assert_eq!(group.entries().len(), 3);
    assert!(Arc::ptr_eq(&group, &reopened.select(&a).unwrap()));
    assert_eq!(reopened.group_key_hashes(), 3);
    assert_eq!(reopened.counts(), (2, 0));
    assert_eq!(
        group.matches_send(&SendKey::RunId, None, SenderList::Unavailable),
        Ok(false)
    );
    assert_eq!(reopened.counts(), (2, 0));
}

#[cfg(feature = "test-clock")]
mod local;
