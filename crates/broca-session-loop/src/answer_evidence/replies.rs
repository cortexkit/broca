use std::collections::{hash_map::Entry, BTreeMap, HashMap};

use broca_protocol::{ContentBlock, ToolCallId, ToolOutput};
use broca_session_store::interned::Interned;
use broca_session_store::record::{
    Assistant, BatchStart, CallOutcome, Record, ToolOutcome, ViewRef,
};

use super::{interval::PlacementEvidence, Reason};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    pub mid: String,
    pub ordinal: u64,
    pub step_id: u64,
    pub step_start_seq: u64,
    pub attempt_seq: Option<u64>,
    pub generated_under: Option<Interned<ViewRef>>,
}

#[derive(Clone)]
struct Request {
    seq: u64,
    mid: Option<String>,
    attempt_seq: Option<u64>,
}

/// A projection of the interval visitor, not a second read of the transcript. Only identities,
/// positions and the flags needed to establish an occurrence are retained.
pub(super) struct Replies<'a> {
    run_id: &'a str,
    tool: &'a str,
    requests: HashMap<u64, Request>,
    turns: BTreeMap<u64, Turn>,
}

impl<'a> Replies<'a> {
    pub(super) fn new(run_id: &'a str, tool: &'a str) -> Self {
        Self {
            run_id,
            tool,
            requests: HashMap::new(),
            turns: BTreeMap::new(),
        }
    }

    pub(super) fn visit(&mut self, seq: u64, record: &Record) {
        match record {
            Record::StepStart(start) if start.run_id == self.run_id => {
                self.requests.insert(
                    start.step_id,
                    Request {
                        seq,
                        mid: start.mid.clone(),
                        attempt_seq: None,
                    },
                );
            }
            Record::StepRefused(refused) if refused.run_id == self.run_id => {
                if let Some(request) = self.requests.get_mut(&refused.step_id) {
                    request.attempt_seq = None;
                }
            }
            Record::Attempt(attempt)
                if attempt.run_id == self.run_id
                    && matches!(
                        attempt.outcome.as_str(),
                        "complete" | "tool_args_trailing_garbage"
                    )
                    && attempt.is_cut() =>
            {
                if let Some(request) = self.requests.get_mut(&attempt.step_id) {
                    request.attempt_seq = Some(seq);
                }
            }
            Record::Assistant(assistant) if assistant.run_id == self.run_id => {
                let request = self.requests.get(&assistant.step_id).cloned();
                self.turns
                    .insert(seq, Turn::new(assistant, request, self.tool));
            }
            _ => {
                if let Some(turn) = self.turns.last_entry() {
                    turn.into_mut().visit(self.run_id, seq, record);
                }
            }
        }
    }

    pub(super) fn after(
        &self,
        source_seq: u64,
        ordinals: &BTreeMap<u64, PlacementEvidence>,
    ) -> Vec<(u64, Result<Candidate, Reason>)> {
        use std::ops::Bound::{Excluded, Unbounded};

        self.turns
            .range((Excluded(source_seq), Unbounded))
            .filter_map(|(&seq, turn)| {
                let placement = ordinals.get(&seq);
                turn.candidate(source_seq, placement)
                    .map(|result| (seq, result))
            })
            .collect()
    }

    pub(super) fn has_call_key(
        &self,
        assistant_seq: u64,
        at_seq: u64,
        id: &ToolCallId,
        key: &str,
    ) -> bool {
        // A tool-result delivery identifies the carrying call as of the ResultAppend. Missing
        // or damaged terminal evidence does not erase an otherwise unambiguous key.
        self.turns.get(&assistant_seq).is_some_and(|turn| {
            turn.batch_conflict.is_none_or(|conflict| conflict > at_seq)
                && turn
                    .calls
                    .get(id)
                    .is_some_and(|call| call.has_key(at_seq, key))
        })
    }
}

#[derive(Default)]
struct Occurrences {
    count: usize,
    first_requested: bool,
    requested: bool,
    link_conflict: Option<u64>,
    intent: Option<Option<String>>,
    keys: HashMap<String, u64>,
    own_terminals: usize,
    first_terminal: Option<FirstTerminal>,
    result: Option<ResultFlags>,
    pair_conflict: bool,
}

struct ResultFlags {
    is_error: bool,
    accepted: bool,
}

struct FirstTerminal {
    status: CallOutcome,
    is_error: bool,
    yielded: bool,
    accepted: bool,
    unsent_key: Option<String>,
}

impl Occurrences {
    fn intent(&mut self, seq: u64, key: Option<&str>) {
        if self.intent.is_some() {
            self.link_conflict.get_or_insert(seq);
            return;
        }
        self.intent = Some(key.map(str::to_owned));
        if let Some(key) = key {
            self.add_key(seq, key);
        }
        self.check_own_capacity(seq);
    }

    fn outcome(&mut self, seq: u64, outcome: &ToolOutcome) {
        // Only a result since the last terminal for this id can be this outcome's result.
        // Calls of other ids do not advance this cursor.
        let result = self.result.take();
        self.pair_conflict |= result
            .as_ref()
            .is_none_or(|result| result.is_error != outcome.is_error);

        if outcome.unsent_intent_key.is_none() {
            if let Some(key) = outcome.call_key.as_deref() {
                self.own_terminals += 1;
                self.check_own_capacity(seq);
                if self.link_conflict.is_none() {
                    self.add_key(seq, key);
                }
                return;
            }
        }
        if self.first_terminal.is_some() {
            self.pair_conflict = true;
            return;
        }
        self.first_terminal = Some(FirstTerminal {
            status: outcome.outcome,
            is_error: outcome.is_error,
            yielded: outcome.yielded_by.is_some(),
            accepted: result.is_some_and(|result| result.accepted),
            unsent_key: outcome.unsent_intent_key.clone(),
        });
        self.check_own_capacity(seq);
    }

    fn check_own_capacity(&mut self, seq: u64) {
        // Without an intent or a first-copy terminal, even the first copy may be answered by
        // the runner. Once either exists, only its undispatched siblings can have own keys.
        let reserved = usize::from(self.intent.is_some() || self.first_terminal.is_some());
        if self.own_terminals + reserved > self.count {
            self.link_conflict.get_or_insert(seq);
        }
    }

    fn add_key(&mut self, seq: u64, key: &str) {
        match self.keys.entry(key.into()) {
            Entry::Vacant(slot) => {
                slot.insert(seq);
            }
            Entry::Occupied(_) => {
                self.link_conflict.get_or_insert(seq);
            }
        }
    }

    fn has_key(&self, at_seq: u64, key: &str) -> bool {
        self.link_conflict.is_none_or(|conflict| conflict > at_seq)
            && self.keys.get(key).is_some_and(|&seq| seq <= at_seq)
    }

    fn success(&self, ended: bool) -> Result<bool, ()> {
        let terminals = self.own_terminals + usize::from(self.first_terminal.is_some());
        if self.link_conflict.is_some()
            || self.pair_conflict
            || self.result.is_some()
            || (ended && terminals != self.count)
        {
            return Err(());
        }
        let Some(terminal) = &self.first_terminal else {
            return Ok(false);
        };
        if let Some(unsent) = &terminal.unsent_key {
            let key = self.intent.as_ref().and_then(Option::as_ref);
            return if Some(unsent) == key
                && matches!(
                    terminal.status,
                    CallOutcome::NotDispatched | CallOutcome::Interrupted
                ) {
                Ok(false)
            } else {
                Err(())
            };
        }
        if terminal.status != CallOutcome::Completed || terminal.is_error {
            return Ok(false);
        }
        if self.intent.is_none() {
            return Err(());
        }
        Ok(!terminal.yielded && terminal.accepted)
    }
}

struct Turn {
    step_id: u64,
    request: Option<Request>,
    calls: HashMap<ToolCallId, Occurrences>,
    batch: Option<Batch>,
    batch_conflict: Option<u64>,
}

struct Batch {
    id: String,
    planned: HashMap<ToolCallId, usize>,
    has_call_evidence: bool,
    ended: bool,
}

impl Turn {
    fn new(assistant: &Assistant, request: Option<Request>, tool: &str) -> Self {
        let mut calls = HashMap::<_, Occurrences>::new();
        if assistant.budget_finalize != Some(true) {
            for block in &assistant.message.content {
                if let ContentBlock::ToolCall(call) = block {
                    let copies = calls.entry(call.tool_call_id.clone()).or_default();
                    let requested = call.tool_name == tool;
                    if copies.count == 0 {
                        copies.first_requested = requested;
                    }
                    copies.requested |= requested;
                    copies.count += 1;
                }
            }
        }
        Self {
            step_id: assistant.step_id,
            request,
            calls,
            batch: None,
            batch_conflict: None,
        }
    }

    fn visit(&mut self, run_id: &str, seq: u64, record: &Record) {
        match record {
            Record::BatchStart(batch)
                if batch.run_id == run_id && batch.step_id == self.step_id =>
            {
                self.start_batch(seq, batch);
            }
            Record::BatchEnd(end) if end.run_id == run_id => {
                if let Some(batch) = self.batch.as_mut().filter(|batch| batch.id == end.batch_id) {
                    batch.ended = true;
                }
            }
            Record::ToolIntent(intent) if intent.run_id == run_id => {
                if let Some(call) = self.link(seq, &intent.tool_call_id, Some(&intent.batch_id)) {
                    call.intent(seq, intent.call_key.as_deref());
                }
            }
            Record::ToolReply(reply) if reply.run_id == run_id => {
                let result = &reply.result;
                if let Some(call) = self.link(seq, &result.tool_call_id, reply.batch_id.as_deref())
                {
                    let accepted = !result.refused
                        && !matches!(
                            result.output,
                            ToolOutput::Error { .. } | ToolOutput::Denied { .. }
                        );
                    if call
                        .result
                        .replace(ResultFlags {
                            is_error: result.is_error,
                            accepted,
                        })
                        .is_some()
                    {
                        call.pair_conflict = true;
                    }
                }
            }
            Record::ToolOutcome(outcome) if outcome.run_id == run_id => {
                if let Some(call) = self.link(seq, &outcome.tool_call_id, Some(&outcome.batch_id)) {
                    call.outcome(seq, outcome);
                }
            }
            _ => {}
        }
    }

    fn start_batch(&mut self, seq: u64, start: &BatchStart) {
        if self
            .batch
            .as_ref()
            .is_some_and(|batch| batch.has_call_evidence)
        {
            self.batch_conflict.get_or_insert(seq);
            return;
        }
        let mut planned = HashMap::new();
        for id in &start.planned {
            *planned.entry(id.clone()).or_default() += 1;
        }
        self.batch = Some(Batch {
            id: start.batch_id.clone(),
            planned,
            has_call_evidence: false,
            ended: false,
        });
    }

    fn link(
        &mut self,
        seq: u64,
        id: &ToolCallId,
        batch_id: Option<&str>,
    ) -> Option<&mut Occurrences> {
        let planned = self
            .batch
            .as_mut()
            .filter(|batch| Some(batch.id.as_str()) == batch_id)
            .and_then(|batch| {
                let planned = batch.planned.get(id).copied()?;
                batch.has_call_evidence = true;
                Some(planned)
            });
        let call = self.calls.get_mut(id)?;
        if planned == Some(call.count) {
            Some(call)
        } else {
            call.link_conflict.get_or_insert(seq);
            None
        }
    }

    fn candidate(
        &self,
        source_seq: u64,
        placement: Option<&PlacementEvidence>,
    ) -> Option<Result<Candidate, Reason>> {
        let facts = placement.and_then(|entry| entry.facts.as_ref());
        if facts.is_some_and(|facts| !facts.native) {
            return None;
        }
        let request = self.request.as_ref().filter(|start| {
            start
                .mid
                .as_ref()
                .is_none_or(|mid| facts.is_some_and(|facts| &facts.mid == mid))
        });
        if request.is_some_and(|start| start.seq <= source_seq) {
            return None;
        }

        let mut requested = self.calls.values().filter(|call| call.requested).peekable();
        requested.peek()?;
        if self.batch_conflict.is_some() {
            return Some(Err(Reason::CallEvidence));
        }
        let ended = self.batch.as_ref().is_some_and(|batch| batch.ended);
        let mut success = false;
        let mut doubt = false;
        for call in requested {
            match call.success(ended) {
                Ok(made_call) => success |= made_call && call.first_requested,
                Err(()) => doubt = true,
            }
        }
        if success && facts.is_none() {
            return Some(Err(Reason::PlacementFacts));
        }
        if doubt || (success && request.is_none()) {
            return Some(Err(Reason::CallEvidence));
        }
        let ((entry, facts), request) = placement.zip(facts).zip(request).filter(|_| success)?;
        Some(Ok(Candidate {
            mid: facts.mid.clone(),
            ordinal: entry.ordinal,
            step_id: self.step_id,
            step_start_seq: request.seq,
            attempt_seq: request.attempt_seq,
            generated_under: facts.generated_under.clone(),
        }))
    }
}
