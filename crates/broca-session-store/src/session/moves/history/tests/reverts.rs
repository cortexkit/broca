use super::{Verdict::*, *};
use crate::session::{Loaded, Reverted};

cipher_tests!(
    reverts_cannot_reuse_restored_ordinals,
    a_shared_revert_is_identified_by_change_and_body
);

pub(super) fn exchange(run: &str, text: &str, ordinal: u64, mid: &str) -> Vec<Record> {
    let placed = input(run, text);
    let entry = entry(facts(&placed, ordinal, mid));
    vec![started(run), placed, entry, ended(run)]
}

pub(super) async fn revert(
    session: &mut Session<&LocalBackend>,
    target: &str,
    run: &str,
) -> String {
    let mut resend = exchange(run, "replayed message", 1, "filled by undo");
    resend.pop();
    let Reverted::Applied { mid, .. } = session.revert(target, resend, None, 100).await.unwrap()
    else {
        panic!("the revert must replace the branch");
    };
    session.append(&[ended(run)], true).await.unwrap();
    mid
}

fn reverts_cannot_reuse_restored_ordinals(cipher: Cipher) {
    block_on(async {
        let fixture = Fixture::new(cipher);
        let first = fixture
            .extend(
                &fixture.empty().await,
                &exchange("one", "keep this", 1, "first"),
            )
            .await;
        let original = fixture
            .extend(&first, &exchange("two", "undo this", 2, "m1"))
            .await;
        let root = Root::new();
        let store = fixture.install(&original, &root).await;
        let mut session = fixture.open(&store).await;
        let mid = revert(&mut session, "m1", "redo").await;
        session.close().await.unwrap();
        let undone = fixture.export(&store).await;

        fixture
            .check("revert of later work only", &undone, &first, Preserved)
            .await;
        fixture
            .check("common revert", &undone, &undone, Preserved)
            .await;
        assert!(undone
            .continues(&original, &fixture.addr, &fixture.deployment)
            .await
            .unwrap());
        fixture
            .check(
                "ordinary continuation allows losing a restored message",
                &undone,
                &original,
                Different,
            )
            .await;

        // Construct the exact transcript the undo wrote, but on a branch that never undid
        // the restored ordinal. Its synthetic facts carry the same message ID as the replacement.
        let replayed = fixture
            .extend(&first, &exchange("redo", "replayed message", 2, &mid))
            .await;
        fixture
            .check(
                "exact contents without the revert",
                &replayed,
                &replayed,
                Preserved,
            )
            .await;
        assert!(transcript(&fixture, &undone).await == transcript(&fixture, &replayed).await);
        fixture
            .check(
                "new revert with the same canonical prefix",
                &undone,
                &replayed,
                Different,
            )
            .await;
    });
}

async fn transcript(fixture: &Fixture, export: &Export) -> Vec<Digest> {
    let view = export
        .checked_history(&fixture.addr, &fixture.deployment)
        .await
        .unwrap();
    let key = session_key(&view.key);
    let mut digests = Vec::new();
    visit_once(&view, |_, record| {
        if record.stream() == Stream::Transcript {
            digests.push(content(record, &key));
        }
    })
    .await
    .unwrap();
    digests
}

async fn ledger_undo(fixture: &Fixture, export: &Export) -> (u64, TranscriptReverted) {
    let view = export
        .checked_history(&fixture.addr, &fixture.deployment)
        .await
        .unwrap();
    let mut found = None;
    visit_once(&view, |seq, record| {
        if let Record::TranscriptReverted(revert) = record {
            assert!(found.replace((seq, revert.clone())).is_none());
        }
    })
    .await
    .unwrap();
    found.unwrap()
}

fn a_shared_revert_is_identified_by_change_and_body(cipher: Cipher) {
    block_on(async {
        let fixture = Fixture::new(cipher);
        let original = fixture
            .extend(
                &fixture.empty().await,
                &exchange("run", "undo this", 1, "m0"),
            )
            .await;
        let mut forks = Vec::new();
        for _ in 0..2 {
            let root = Root::new();
            let store = fixture.install(&original, &root).await;
            // These are isolated forks of the same pinned writer. Opening a new writer on each
            // would give the replacements different message IDs and obscure the ledger check.
            let Loaded::Open { mut session, .. } = Session::read(
                &store,
                fixture.addr.clone(),
                &fixture.triple,
                &fixture.deployment,
                None,
                true,
            )
            .await
            .unwrap() else {
                panic!("the original writer must have a readable checkpoint");
            };
            revert(&mut session, "m0", "redo").await;
            session.close().await.unwrap();
            forks.push(fixture.export(&store).await);
        }
        let (first_seq, first) = ledger_undo(&fixture, &forks[0]).await;
        let (second_seq, mut second) = ledger_undo(&fixture, &forks[1]).await;
        assert!(first_seq == second_seq && first.change != second.change);
        second.change = first.change;
        assert!(first == second);
        assert!(transcript(&fixture, &forks[0]).await == transcript(&fixture, &forks[1]).await);
        fixture
            .check("same revert", &forks[0], &forks[0], Preserved)
            .await;
        fixture
            .check(
                "different revert at the same sequence",
                &forks[1],
                &forks[0],
                Different,
            )
            .await;
    });
}
