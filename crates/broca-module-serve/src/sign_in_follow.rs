//! A run that waits for a person to sign in again goes on when the sign-in is back. This follows
//! the vault's listing and says when there is a usable sign-in that wasn't there before; the
//! registry then has the waiting sessions look (see `LineageRegistry::sign_ins_changed`).

use std::collections::BTreeSet;
use std::future::Future;

use broca_subc::vault::{ScopedCredential, ScopedList};
use tokio_util::sync::CancellationToken;

use crate::account_routing::ListingCache;

/// One usable sign-in: its id, and what tells a new sign-in under the same id from the old one.
///
/// The record version isn't part of it for a sign-in that the vault renews by itself, because
/// every renewal raises it. A provider that refuses a sign-in whose renewals succeed would then be
/// asked again after each refusal, without an end. The version of a key changes only when a person
/// enters another one.
type SignIn = (String, Option<String>, Option<u64>);

fn sign_in(row: &ScopedCredential) -> Option<SignIn> {
    (row.state == "active").then(|| {
        let renews = row.refresh_adapter.is_some();
        (
            row.id.clone(),
            row.incarnation.clone(),
            (!renews).then_some(row.record_version),
        )
    })
}

fn usable(listing: &ScopedList) -> BTreeSet<SignIn> {
    listing.credentials.iter().filter_map(sign_in).collect()
}

/// Calls `came_back` for the first listing and for each later one with a usable sign-in that the
/// listing before it didn't have, until `stopping` fires. Changes that arrive while a call is
/// under way are taken together afterwards.
pub async fn follow_sign_ins<F, Fut>(
    listing: &ListingCache,
    stopping: CancellationToken,
    came_back: F,
) where
    F: Fn() -> Fut,
    Fut: Future<Output = ()>,
{
    let mut changed = listing.watch();
    let mut before = BTreeSet::new();
    let mut first = true;
    loop {
        changed.borrow_and_update();
        if let Some((rows, _)) = listing.get() {
            let now = usable(&rows);
            if std::mem::take(&mut first) || !now.is_subset(&before) {
                came_back().await;
            }
            before = now;
        }
        tokio::select! {
            biased;
            _ = stopping.cancelled() => return,
            alive = changed.changed() => if alive.is_err() { return },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    fn row(
        id: &str,
        state: &str,
        version: u64,
        renews: bool,
        incarnation: &str,
    ) -> ScopedCredential {
        let mut row = serde_json::json!({
            "id": id, "categories": ["llm"], "type": if renews { "oauth" } else { "apikey" },
            "serves": ["anthropic"], "state": state, "record_version": version,
            "operations": ["read"], "incarnation": incarnation,
        });
        if renews {
            row["refresh_adapter"] = "anthropic".into();
        }
        serde_json::from_value(row).unwrap()
    }

    fn listing(rows: Vec<ScopedCredential>) -> ScopedList {
        ScopedList {
            credentials: rows,
            grants: 1,
            grant_tuples: Vec::new(),
            view: "view".into(),
        }
    }

    /// Only a sign-in that a run could wait for counts: one that is usable and wasn't. A renewed
    /// token, a sign-in that went away and the same listing again don't.
    #[tokio::test]
    async fn only_a_sign_in_that_came_back_counts() {
        let cache = Arc::new(ListingCache::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let stopping = CancellationToken::new();
        let task = tokio::spawn({
            let (cache, calls, stopping) = (cache.clone(), calls.clone(), stopping.clone());
            async move {
                follow_sign_ins(&cache, stopping, || {
                    let calls = calls.clone();
                    async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                    }
                })
                .await
            }
        });
        let key = |version| row("apikey:deepseek", "active", version, false, "k");
        let claude = |state, version, incarnation| {
            row("oauth:anthropic:1", state, version, true, incarnation)
        };
        for (what, rows, expected) in [
            (
                "the first listing",
                vec![claude("active", 1, "a"), key(1)],
                1,
            ),
            ("the same again", vec![claude("active", 1, "a"), key(1)], 1),
            ("a renewed token", vec![claude("active", 2, "a"), key(1)], 1),
            (
                "a lost sign-in",
                vec![claude("needs_reauth", 2, "a"), key(1)],
                1,
            ),
            (
                "the sign-in is back",
                vec![claude("active", 3, "a"), key(1)],
                2,
            ),
            (
                "a new sign-in in its place",
                vec![claude("active", 4, "b"), key(1)],
                3,
            ),
            ("another key", vec![claude("active", 4, "b"), key(2)], 4),
            ("a removed key", vec![claude("active", 4, "b")], 4),
        ] {
            cache.store(listing(rows));
            // The follower runs on this thread: it has taken the listing once it waits again.
            for _ in 0..10 {
                tokio::task::yield_now().await;
            }
            assert_eq!(calls.load(Ordering::SeqCst), expected, "{what}");
        }
        stopping.cancel();
        task.await.unwrap();
    }
}
