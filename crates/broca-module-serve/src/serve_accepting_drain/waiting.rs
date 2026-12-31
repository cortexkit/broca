use super::{
    control_flags, now_epoch_ms, Duration, EgressSender, Frame, FrameType, Instant, LineageRegistry,
};
use broca_module::registry::WaitingStep;
use futures::FutureExt;
use subc_protocol::session::{
    DrainWaitingWork, ModuleDrainWaiting, ModuleDrainWaitingReply, DRAIN_WAITING_MAX_ROWS,
};

// Channel zero uses 1 for HELLO, 2 for readiness, and numbers from 2^36 for settings.
const FIRST_REPORT: u64 = 3;

#[derive(Clone, Default)]
pub(super) struct Reports {
    next: Option<Instant>,
    corr: u64,
    last: Option<Summary>,
}

/// Compare start times, not the advancing ages. The service ages each report itself.
#[derive(Clone, PartialEq, Eq)]
struct Summary {
    rows: Vec<WaitingStep>,
    more: usize,
}

impl Summary {
    fn new(mut rows: Vec<WaitingStep>) -> Self {
        let more = rows.len().saturating_sub(DRAIN_WAITING_MAX_ROWS);
        rows.sort_unstable();
        rows.truncate(DRAIN_WAITING_MAX_ROWS);
        Self { rows, more }
    }

    fn report(&self, now: u64) -> ModuleDrainWaiting {
        let waiting = self
            .rows
            .iter()
            .map(|row| {
                DrainWaitingWork::new(row.kind, now.saturating_sub(row.started_at_ms))
                    .with_phase(row.phase)
            })
            .collect();
        ModuleDrainWaiting::new(waiting, (self.more != 0).then_some(self.more as u64))
    }
}

impl Reports {
    pub(super) fn offer(
        &mut self,
        registry: &LineageRegistry,
        writer: &EgressSender<Frame>,
        ver: u8,
        now: Instant,
    ) {
        if self.next.is_some_and(|due| now < due) {
            return;
        }
        self.next = Some(now + Duration::from_secs(1));
        let Some(rows) = registry.waiting_steps() else {
            return;
        };
        let summary = Summary::new(rows);
        if self.last.as_ref() == Some(&summary) {
            return;
        }
        let report = summary.report(now_epoch_ms().max(0) as u64);
        let body = serde_json::to_vec(&report).expect("anonymous work summary encodes");
        let corr = (self.corr + 1).max(FIRST_REPORT);
        let frame =
            Frame::build_with_version(ver, FrameType::Request, control_flags(), 0, 0, corr, body)
                .expect("valid work summary frame");
        // A report has no bearing on the restart. Never wait for egress capacity or its ack.
        if matches!(writer.send(frame).now_or_never(), Some(Ok(()))) {
            self.corr = corr;
            self.last = Some(summary);
        }
    }

    pub(super) fn received(&mut self, frame: &Frame) -> bool {
        let h = &frame.header;
        if h.channel != 0
            || h.epoch != 0
            || !(FIRST_REPORT..=self.corr).contains(&h.corr)
            || !matches!(h.ty, FrameType::Response | FrameType::Error)
        {
            return false;
        }
        if h.corr == self.corr
            && (h.ty == FrameType::Error
                || serde_json::from_slice::<ModuleDrainWaitingReply>(&frame.body).is_err())
        {
            self.last = None;
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_sixteen_are_oldest_and_more_counts_only_the_remainder() {
        let row = |started_at_ms| WaitingStep {
            started_at_ms,
            kind: "consultation",
            phase: "answer",
        };
        let summary = Summary::new((1..=19).rev().map(row).collect());
        let report = summary.report(500);
        assert_eq!(report.more, Some(3));
        assert_eq!(report.waiting.len(), 16);
        assert!(report
            .waiting
            .iter()
            .enumerate()
            .all(|(i, r)| r.since_ms == 499 - i as u64));
        assert_eq!(
            Summary::new((1..=16).map(row).collect()).report(500).more,
            None
        );
        let one = Summary::new(vec![row(10_000)]);
        assert_eq!(
            serde_json::to_string(&one.report(550_000)).unwrap(),
            r#"{"op":"module.drain_waiting","waiting":[{"kind":"consultation","phase":"answer","since_ms":540000}]}"#
        );
        assert_eq!(one.report(9_000).waiting[0].since_ms, 0);
        assert_eq!(
            serde_json::to_string(&Summary::new(vec![]).report(1)).unwrap(),
            r#"{"op":"module.drain_waiting","waiting":[]}"#
        );
    }
}
