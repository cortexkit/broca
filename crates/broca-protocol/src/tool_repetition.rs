//! Identities and bounded suffix matching shared by repetition guidance and the run stop.

use crate::{ToolCall, ToolResult};
use sha2::{Digest, Sha256};
use std::collections::VecDeque;

pub const STOP_REPEATS: usize = 19;
const MAX_PERIOD: usize = 8;
pub const WINDOW_CAP: usize = STOP_REPEATS * MAX_PERIOD;

pub fn arguments_digest(call: &ToolCall) -> [u8; 32] {
    Sha256::digest(call.input.text().as_bytes()).into()
}

pub fn result_digest(result: &ToolResult) -> [u8; 32] {
    struct DigestWriter(Sha256);
    impl std::io::Write for DigestWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.update(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut digest = DigestWriter(Sha256::new());
    digest.0.update([u8::from(result.is_error)]);
    // Include the output kind and structured data, not only the text shown to the model.
    serde_json::to_writer(&mut digest, &result.output).expect("tool output serializes");
    digest.0.finalize().into()
}

/// A call/result pair with no correlation ID or tool-owned text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SettledDigest {
    call: [u8; 32],
    result: [u8; 32],
}

impl SettledDigest {
    pub fn new(call: &ToolCall, result: &ToolResult) -> Self {
        Self::from_digests(
            &call.tool_name,
            arguments_digest(call),
            result_digest(result),
        )
    }

    pub fn from_digests(name: &str, input: [u8; 32], result: [u8; 32]) -> Self {
        Self {
            call: call_digest(name, input),
            result,
        }
    }

    pub fn matches_call(&self, call: &ToolCall) -> bool {
        self.call == call_digest(&call.tool_name, arguments_digest(call))
    }
}

fn call_digest(name: &str, input: [u8; 32]) -> [u8; 32] {
    let mut digest = Sha256::new();
    // The argument digest has fixed width, so it cannot collide by shifting the name boundary.
    digest.update(name.as_bytes());
    digest.update(input);
    digest.finalize().into()
}

#[derive(Debug, Default, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "VecDeque<SettledDigest>")]
pub struct CycleWindow(VecDeque<SettledDigest>);

impl TryFrom<VecDeque<SettledDigest>> for CycleWindow {
    type Error = &'static str;

    fn try_from(mut entries: VecDeque<SettledDigest>) -> Result<Self, Self::Error> {
        if entries.len() > WINDOW_CAP {
            return Err("oversized tool repetition window");
        }
        if entries.capacity() > WINDOW_CAP {
            entries.shrink_to_fit();
        }
        Ok(Self(entries))
    }
}

impl CycleWindow {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn heap_bytes(&self) -> usize {
        self.0.capacity() * std::mem::size_of::<SettledDigest>()
    }

    pub fn push(&mut self, entry: SettledDigest) {
        if self.0.len() == WINDOW_CAP {
            self.0.pop_front();
        } else if self.0.len() == self.0.capacity() {
            // Grow in steps without reserving more slots than the window can ever use.
            let capacity = (self.0.capacity() * 2).clamp(4, WINDOW_CAP);
            self.0.reserve_exact(capacity - self.0.len());
        }
        self.0.push_back(entry);
    }

    pub fn replace_result(&mut self, back: usize, result: &ToolResult) {
        if let Some(at) = self.0.len().checked_sub(back + 1) {
            self.0[at].result = result_digest(result);
        }
    }

    /// The length of the newest identical streak, considering only the last `limit` entries.
    pub fn identical_tail(&self, limit: usize) -> Option<(SettledDigest, usize)> {
        let last = *self.0.back()?;
        let count = self
            .0
            .iter()
            .rev()
            .take(limit)
            .take_while(|&&entry| entry == last)
            .count();
        (count != 0).then_some((last, count))
    }

    pub fn warning_period(&self) -> Option<usize> {
        (2..=MAX_PERIOD).find(|&k| self.repeats(k, 3))
    }

    pub fn stop_period(&self, candidate: &ToolCall) -> Option<usize> {
        if self.0.len() < 2 * STOP_REPEATS {
            return None;
        }
        let candidate = call_digest(&candidate.tool_name, arguments_digest(candidate));
        (2..=MAX_PERIOD)
            .find(|&k| self.0[self.0.len() - k].call == candidate && self.repeats(k, STOP_REPEATS))
    }

    fn repeats(&self, period: usize, times: usize) -> bool {
        let size = period * times;
        self.0.len() >= size
            && self
                .0
                .iter()
                .rev()
                .take(size - period)
                .zip(self.0.iter().rev().skip(period))
                .all(|(entry, earlier)| entry == earlier)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ToolCallId, ToolOutput};

    fn call(n: usize) -> ToolCall {
        ToolCall {
            tool_call_id: ToolCallId("not an identity".into()),
            tool_name: "lookup".into(),
            input: serde_json::json!({"slot": n}).into(),
            thought_signature: None,
            provider_state: None,
        }
    }

    fn result() -> ToolResult {
        ToolResult {
            tool_call_id: ToolCallId("not an identity".into()),
            output: ToolOutput::Json {
                value: serde_json::json!({"rows": 2}).into(),
            },
            cut: None,
            provider_error_code: None,
            refused: false,
            is_error: false,
        }
    }

    #[test]
    fn every_short_cycle_warns_and_stops_at_its_smallest_period() {
        for k in 2..=8 {
            let mut window = CycleWindow::default();
            let result = result();
            for n in 0..19 * k {
                assert_eq!(
                    window.stop_period(&call(n % k)),
                    None,
                    "period {k}, entry {n}"
                );
                window.push(SettledDigest::new(&call(n % k), &result));
                assert_eq!(window.warning_period(), (n + 1 >= 3 * k).then_some(k));
            }
            assert_eq!(window.stop_period(&call(0)), Some(k));
            assert_eq!(window.stop_period(&call(1)), None);
            // Both the shortest repeating period and larger multiples can match a long suffix.
            for n in 19 * k..152 {
                window.push(SettledDigest::new(&call(n % k), &result));
            }
            assert_eq!(window.stop_period(&call(152 % k)), Some(k));
            window.push(SettledDigest::new(&call(152 % k), &result));
            assert_eq!(window.0.len(), 152);
            assert_eq!(window.0.capacity(), 152);
            assert_eq!(window.stop_period(&call(153 % k)), Some(k));
        }
    }

    #[test]
    fn result_identity_includes_error_flag_and_output_kind() {
        let json = result();
        let mut error = json.clone();
        error.is_error = true;
        let mut text = json.clone();
        text.output = ToolOutput::Text {
            text: "{\"rows\":2}".into(),
        };
        let mut other_id = json.clone();
        other_id.tool_call_id = ToolCallId("different id".into());
        assert_ne!(result_digest(&json), result_digest(&error));
        assert_ne!(result_digest(&json), result_digest(&text));
        assert_eq!(result_digest(&json), result_digest(&other_id));
    }
}
