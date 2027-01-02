use broca_protocol::tool_repetition::{CycleWindow, SettledDigest, STOP_REPEATS, WINDOW_CAP};
use broca_protocol::{ToolCall, ToolResult};

/// Keep the stop window behind a pointer so every actor future that carries a conversation
/// snapshot does not also carry the inline checkpoint seed and counters.
#[derive(Debug, Default, Clone)]
pub(super) struct ToolRepetitionState {
    pub(super) window: Option<Box<ToolRepetition>>,
    /// The fold only reads messages back, and nobody asks it whether a call repeats.
    pub(super) unused: bool,
}

/// Reads only the stop counters from core's repetition checkpoint. The warning counters can
/// grow with distinct calls and are not needed to decide whether to dispatch the next batch.
#[derive(Debug, Default, Clone, serde::Deserialize)]
pub(super) struct ToolRepetition {
    #[serde(default)]
    cycle_window: CycleWindow,
    consecutive: Option<ConsecutiveSeed>,
    #[serde(skip)]
    retained: usize,
    #[serde(skip)]
    newest_tool: Option<u64>,
}

#[derive(Debug, Clone, serde::Deserialize)]
struct ConsecutiveSeed {
    name: String,
    input: [u8; 32],
    result: [u8; 32],
    identical_results: usize,
}

impl crate::held::HeldBytes for ToolRepetitionState {
    fn heap_bytes(&self) -> usize {
        self.window.as_ref().map_or(0, |history| {
            std::mem::size_of::<ToolRepetition>()
                + history.cycle_window.heap_bytes()
                + history
                    .consecutive
                    .as_ref()
                    .map_or(0, |seed| seed.name.capacity())
        })
    }
}

impl ToolRepetition {
    pub(super) fn observe(&mut self, ordinal: u64, call: &ToolCall, result: &ToolResult) {
        self.newest_tool = Some(ordinal);
        self.retained = (self.retained + 1).min(WINDOW_CAP);
        self.cycle_window.push(SettledDigest::new(call, result));
    }

    pub(super) fn replace_result(&mut self, ordinal: u64, back: usize, result: &ToolResult) {
        // A joined delivery can update a result only in the newest tool turn. Ignore a result
        // from an earlier episode or one that no longer fits in the bounded window.
        if self.newest_tool == Some(ordinal) && back < self.retained {
            self.cycle_window.replace_result(back, result);
        }
    }

    pub(super) fn stop_period(&self, call: &ToolCall, allow_single: bool) -> Option<usize> {
        if allow_single && self.stops_single(call) {
            Some(1)
        } else {
            self.cycle_window.stop_period(call)
        }
    }

    fn stops_single(&self, call: &ToolCall) -> bool {
        // Use the old checkpoint streak for k = 1: a checkpoint may omit a one-call streak even
        // when the cycle window contains that call.
        let seed = self.consecutive.as_ref().map(|seed| {
            (
                SettledDigest::from_digests(&seed.name, seed.input, seed.result),
                seed.identical_results,
            )
        });
        let Some((last, count)) = self.cycle_window.identical_tail(self.retained) else {
            return seed
                .is_some_and(|(entry, count)| count >= STOP_REPEATS && entry.matches_call(call));
        };
        last.matches_call(call)
            && (count >= STOP_REPEATS
                || (count == self.retained
                    && seed.is_some_and(|(entry, earlier)| {
                        entry == last && earlier >= STOP_REPEATS - count
                    })))
    }
}
