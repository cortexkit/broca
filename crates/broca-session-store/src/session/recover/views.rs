//! The compaction views a repair keeps.
//!
//! A view is stored as its change against the one accepted before it, and only the compaction
//! code can turn that back into a whole view. A seal is handed whole copies. A repair has no
//! compaction code to ask, so it carries the records themselves: every view the damaged log holds
//! in order, back to the whole copies the log started with, and each step's use of one.

use crate::fold::operations::{AppliedView, Operations, ViewSlot};
use crate::record::{Record, ViewApplied};

/// The records the new log rebuilds the session's views from, out of `kept`: the damaged log's
/// ledger records in seq order, up to the first place where one may be missing. A view after such
/// a place may be a change against a view that is gone, so none is kept from there on.
///
/// `settled` names the views these records rebuild afterwards. It may have named a later one, or
/// one whose record is gone, and a session that names a view its log can't rebuild can't go on.
pub(super) fn carry<'r>(
    settled: &mut Operations,
    kept: impl Iterator<Item = &'r Record>,
) -> Vec<Record> {
    let mut carried = Vec::new();
    let mut accepted: Option<ViewSlot> = None;
    let mut applied: Option<AppliedView> = None;
    for record in kept {
        match record {
            Record::View(view) => {
                accepted = Some(ViewSlot {
                    version: view.version,
                    checksum: view.checksum.clone(),
                });
                carried.push(record.clone());
            }
            Record::ViewApplied(step) => {
                let view = ViewSlot {
                    version: step.version,
                    checksum: step.checksum.clone(),
                };
                let rebuilt = accepted.as_ref() == Some(&view)
                    || applied.as_ref().is_some_and(|applied| applied.view == view);
                if !rebuilt {
                    continue;
                }
                // `head_kept` as a seal's copies have it: the step used the view long ago, so the
                // copy says nothing about a rebuilt prompt cache.
                carried.push(Record::ViewApplied(ViewApplied {
                    head_kept: Some(true),
                    ..step.clone()
                }));
                applied = Some(AppliedView {
                    step_id: step.step_id,
                    view,
                });
            }
            _ => {}
        }
    }
    settled.view_accepted = accepted;
    settled.view_applied = applied;
    carried
}
