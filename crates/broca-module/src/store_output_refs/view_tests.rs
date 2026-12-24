//! The view that a request was sent under is found in the log, however the log holds it.

use broca_core::compaction_v2::received::ReceivedView;
use broca_session_loop::compaction::view_record;
use serde_json::json;

use super::*;

/// A log that holds these records, and nothing else that rows can be asked for.
struct Log(Vec<(u64, Record)>);

impl Rows for Log {
    async fn entries(
        &self,
        _: u64,
        _: PageDirection,
        _: usize,
    ) -> Result<Vec<StoredEntry>, SessionError> {
        unreachable!("a view is a record")
    }

    async fn compaction_entries(
        &self,
        _: u64,
        _: PageDirection,
        _: usize,
    ) -> Result<Vec<StoredEntry>, SessionError> {
        unreachable!("a view is a record")
    }

    async fn by_mid(&self, _: &str) -> Result<Option<StoredEntry>, SessionError> {
        unreachable!("a view is a record")
    }

    async fn by_number(&self, _: u64) -> Result<Option<(u64, usize)>, SessionError> {
        unreachable!("a view is a record")
    }

    async fn records_by_id(&self, _: IdKind, _: &str) -> Result<Vec<(u64, Record)>, SessionError> {
        unreachable!("no record names its view by an id")
    }

    async fn record(&self, _: u64) -> Result<Option<Record>, SessionError> {
        unreachable!("nobody knows where a view is")
    }

    async fn records_between(
        &self,
        first: u64,
        last: u64,
    ) -> Result<Vec<(u64, Record)>, SessionError> {
        let records = self.0.iter();
        let within = records.filter(|(seq, _)| (first..=last).contains(seq));
        Ok(within.cloned().collect())
    }
}

/// Three views, each of which leaves out one more message than the one before.
fn views() -> [ReceivedView; 3] {
    [1, 2, 3].map(|version| {
        let edits = (1..=version).map(|since| {
            let edit = json!({"since": since, "op": "drop", "mid": format!("m{since}")});
            serde_json::from_value(edit).unwrap()
        });
        View::seal(version, edits.collect()).into()
    })
}

/// `view` as it is stored after `before`: whole, or as its difference to that one.
fn stored(before: Option<&ReceivedView>, view: &ReceivedView) -> Record {
    view_record(before, view, None).unwrap()
}

/// Looks `view` up in `log` for a run that has the seqs `start` to `start + 10`.
async fn found(log: &Log, start: u64, view: &ReceivedView) -> Option<Arc<View>> {
    let named = ViewRef {
        version: view.view().version,
        checksum: view.view().checksum.to_string(),
    };
    view_named(log, start, start + 10, &named).await.unwrap()
}

#[tokio::test]
async fn the_named_view_is_found_among_others() {
    let [one, two, three] = views();
    let log = Log(vec![
        (90, stored(None, &one)),
        (91, stored(Some(&one), &two)),
    ]);
    for view in [&one, &two] {
        let found = found(&log, 100, view).await;
        assert_eq!(found.as_deref(), Some(view.view()));
    }
    assert_eq!(found(&log, 100, &three).await, None);
}

/// A view can be much older than the run, and so can the one that it is stored as a difference to.
#[tokio::test]
async fn a_view_is_found_however_far_back_it_is() {
    let [one, two, _] = views();
    let far = 3 * MOST_VIEW_SEQS;
    let log = Log(vec![
        (1, stored(None, &one)),
        (far, stored(Some(&one), &two)),
    ]);
    // The newer view alone is in the first stretch that is read.
    for start in [far + 1, 2 * far] {
        for view in [&one, &two] {
            let found = found(&log, start, view).await;
            assert_eq!(found.as_deref(), Some(view.view()), "from {start}");
        }
    }
}

/// A seal writes the views in force again, whole. The views after it are differences to those.
#[tokio::test]
async fn a_view_is_found_after_a_seal_wrote_the_one_before_again() {
    let [one, two, three] = views();
    let log = Log(vec![
        (90, stored(None, &one)),
        (91, stored(Some(&one), &two)),
        (95, stored(None, &two)),
        (96, stored(Some(&two), &three)),
    ]);
    for view in [&one, &two, &three] {
        let found = found(&log, 100, view).await;
        assert_eq!(found.as_deref(), Some(view.view()));
    }
}
