use crate::backend::SessionBackend;
use crate::fold::operations::Operations;
use crate::record::Record;

use super::{media::real_activity_after, Session, SessionError};

impl<B: SessionBackend> Session<B> {
    /// Stamp new display-bearing tool outcomes in the order they will be appended. Hold exclusive
    /// access to the session writer from stamping through append, so no other batch can advance
    /// activity in between. Do not call for copied history. Existing watermarks and outcomes
    /// without a display fact are unchanged.
    /// On error neither the batch nor the session was modified.
    pub fn record_tool_outcome_watermarks(
        &self,
        records: &mut [Record],
    ) -> Result<(), SessionError> {
        if self.poisoned() {
            return Err(SessionError::Poisoned);
        }
        DisplayActivity::new(self.open_log_activity_ms(), &self.operations).stamp(records)
    }
}

/// A provisional view of activity in append order. The real activity and the recorded
/// watermark are still folded separately once the batch is appended.
pub(super) struct DisplayActivity {
    real: Option<u64>,
    run_start: Option<u64>,
    watermark: Option<u64>,
}

impl DisplayActivity {
    pub(super) fn new(real: Option<u64>, operations: &Operations) -> Self {
        Self {
            real,
            run_start: operations
                .run
                .as_ref()
                .and_then(|run| run.start.as_ref())
                .and_then(|start| start.written_at_ms.or(start.ts_ms)),
            watermark: operations.activity_watermark_ms,
        }
    }

    pub(super) fn note(&mut self, record: &Record) {
        self.real = real_activity_after(self.real, record);
        match record {
            Record::RunStart(start) => self.run_start = start.written_at_ms.or(start.ts_ms),
            Record::ToolOutcome(outcome) => {
                self.watermark = self.watermark.max(outcome.activity_watermark_ms);
            }
            _ => {}
        }
    }

    pub(super) fn stamp(mut self, records: &mut [Record]) -> Result<(), SessionError> {
        let mut stamps = Vec::new();
        for (index, record) in records.iter().enumerate() {
            let new_fact = match record {
                Record::ToolOutcome(outcome) if outcome.activity_watermark_ms.is_none() => {
                    outcome.display_fact.as_ref()
                }
                _ => None,
            };
            if let Some(fact) = new_fact {
                let finish = fact.finished_at_ms.ok_or_else(|| {
                    SessionError::Fold("new display fact lacks a finish time".into())
                })?;
                // Advance past the last update session.head would report, not just the last
                // watermark. The head uses the run start only if no log time is known.
                let previous = self.real.or(self.run_start).max(self.watermark);
                let next = match previous {
                    Some(at) => at.checked_add(1).ok_or_else(|| {
                        SessionError::Fold("tool outcome activity watermark overflow".into())
                    })?,
                    None => 0,
                };
                let watermark = next.max(finish);
                self.watermark = Some(watermark);
                stamps.push((index, watermark));
            }
            self.note(record);
        }
        for (index, watermark) in stamps {
            let Record::ToolOutcome(outcome) = &mut records[index] else {
                unreachable!("only tool outcomes were stamped");
            };
            outcome.activity_watermark_ms = Some(watermark);
        }
        Ok(())
    }
}
