//! A reply names an output that came along only as far as the request behind that reply showed it.

use broca_session_store::backend::LocalBackend;
use broca_session_store::codec::Id128;
use broca_session_store::idindex::IdKind;
use broca_session_store::record::Record;
use broca_session_store::session::{PageDirection, Session, SessionError, StoredEntry};

use super::super::tag_map_tests::{noted_session, writer};
use super::super::tag_read_tests::movers_run;
use super::moved_in::{apply, moved, newest_citation};
use super::named::cited;
use super::*;
use crate::chat_parts::Rows;
use crate::store_output_refs::showed_in;

/// The number of the output that comes along, `file contents`.
const OUTPUT: u64 = 5;

fn cites(step: &str) -> Vec<NormalizedEvent> {
    text_step(step, "It says $$tc(5).")
}

/// A session's rows without its views, as if the log had lost them.
struct WithoutViews<'a>(&'a Session<LocalBackend>);

impl Rows for WithoutViews<'_> {
    async fn entries(
        &self,
        from: u64,
        direction: PageDirection,
        limit: usize,
    ) -> Result<Vec<StoredEntry>, SessionError> {
        Rows::entries(self.0, from, direction, limit).await
    }

    async fn compaction_entries(
        &self,
        from: u64,
        direction: PageDirection,
        limit: usize,
    ) -> Result<Vec<StoredEntry>, SessionError> {
        Rows::compaction_entries(self.0, from, direction, limit).await
    }

    async fn by_mid(&self, mid: &str) -> Result<Option<StoredEntry>, SessionError> {
        Rows::by_mid(self.0, mid).await
    }

    async fn by_number(&self, number: u64) -> Result<Option<(u64, usize)>, SessionError> {
        Rows::by_number(self.0, number).await
    }

    async fn records_by_id(
        &self,
        kind: IdKind,
        id: &str,
    ) -> Result<Vec<(u64, Record)>, SessionError> {
        Rows::records_by_id(self.0, kind, id).await
    }

    async fn record(&self, seq: u64) -> Result<Option<Record>, SessionError> {
        Rows::record(self.0, seq).await
    }

    async fn records_between(
        &self,
        first: u64,
        last: u64,
    ) -> Result<Vec<(u64, Record)>, SessionError> {
        let mut records = Rows::records_between(self.0, first, last).await?;
        records.retain(|(_, record)| !matches!(record, Record::View(_)));
        Ok(records)
    }
}

/// Each reply is held against the view of its own request, also when several of one session are
/// looked at one after the other. Where the view can't be found, it can't be told what the request
/// showed, and the number names nothing.
#[test]
fn each_reply_is_held_against_its_own_request() {
    on_a_large_stack("each_reply_is_held_against_its_own_request", || async {
        let steps = vec![cites("b1"), cites("b2"), cites("b3")];
        let mut side = noted_session(steps).await;
        let (_, border) = moved(&mut side, "r2", "read a").await;
        let plan = || Some(compacting_manifest(true));
        movers_run(&side, "m1", "go on", plan()).await;
        let last_closed = read_one(&side, &side.key, border).await["mid"].clone();
        let select = json!({"by": "after", "after_ordinal": border});
        let page = entries(&side, &side.key, select).await.unwrap();
        let holds = |entry: &&Value| {
            let mut parts = entry["parts"].as_array().unwrap().iter();
            parts.any(|part| part["tag"] == OUTPUT)
        };
        let output = page["entries"].as_array().unwrap().iter().find(holds);
        let output = output.unwrap()["mid"].clone();
        let edit = |edit: Value| serde_json::from_value(edit).unwrap();
        let cut = || edit(json!({"since": 1, "op": "cut", "through": last_closed}));

        // This view leaves out nothing that came along, and the next one the output.
        apply(&side, 1, vec![cut()]).await;
        movers_run(&side, "m2", "and now", plan()).await;
        let hides = edit(json!({"since": 2, "op": "drop", "mid": output}));
        apply(&side, 2, vec![hides, cut()]).await;
        movers_run(&side, "m3", "and then", plan()).await;

        let page = history(&side, &side.key, json!({"form": "display", "limit": 1})).await;
        let newest = page["messages"][0]["ordinal"].as_u64().unwrap();
        let replies = [newest - 4, newest - 2, newest];
        let mut opened = Vec::new();
        for reply in replies {
            let cited = cited(&side, &side.key, reply).await;
            assert_eq!(cited.len(), 1, "message {reply}");
            opened.push(cited[0].1.clone());
        }
        let output = Some("file contents".to_owned());
        assert_eq!(opened, [output.clone(), output, None]);

        closed(&side).await;
        let session = writer(&side).await;
        let rows = WithoutViews(&session);
        // Views are kept by session, so the rows without them are another one's.
        let other = Id128([1; 16]);
        let mut showed = Vec::new();
        for reply in replies {
            showed.push(showed_in(&rows, other, reply, OUTPUT).await.unwrap());
        }
        // The first request was sent under no view.
        assert_eq!(showed, [true, false, false]);
        session.close().await.unwrap();
    });
}

/// Where a run shows its model no part numbers, a number in the reply is no reference. Its own
/// messages are counted all the same, but no model was shown those numbers either.
#[test]
fn a_run_without_part_numbers_names_nothing() {
    on_a_large_stack("a_run_without_part_numbers_names_nothing", || async {
        let mut side = noted_session(vec![cites("b1")]).await;
        moved(&mut side, "r2", "read a").await;
        let mut plan = compacting_manifest(false);
        plan.plan = broca_records::record::OpaqueJson::from_json_text("{}").unwrap();
        movers_run(&side, "m1", "go on", Some(plan)).await;
        let sent = serde_json::to_string(&side.sent().last().unwrap().prompt).unwrap();
        assert!(sent.contains("file contents"), "{sent}");
        assert!(!sent.contains("§5§"), "{sent}");
        let (record, output) = newest_citation(&side).await;
        assert_eq!(record["reason"], "unknown_tag", "{record}");
        assert_eq!(output, None);

        closed(&side).await;
        let session = writer(&side).await;
        let newest = session.conversation.placed;
        let own = Rows::compaction_entries(&session, newest - 1, PageDirection::Forward, 2);
        let own = own.await.unwrap();
        let own = own.iter().flat_map(|row| {
            let entry = broca_session_loop::entries::project(row).unwrap();
            entry.parts.into_iter().filter_map(|part| part.tag)
        });
        let own: Vec<u64> = own.collect();
        assert_eq!(own.len(), 2, "the question and the reply are counted");
        session.close().await.unwrap();
        let place = async |number: u64| {
            let place = side.registry.tag_location(&side.key, number).await;
            place.unwrap().unwrap().found
        };
        assert!(place(OUTPUT).await.is_some());
        for number in own {
            assert_eq!(place(number).await, None, "number {number}");
        }
    });
}
