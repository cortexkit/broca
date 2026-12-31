use std::{collections::btree_map::Entry, sync::Arc};

use broca_protocol::content::Message;
use broca_records::record::SendEndReason;

use super::*;
use crate::{
    prune::PrunedOpaque,
    record::{Delivery, Input, InputMedia, Placement, ResultAppend, Steer},
    session::{message_media, stored_media},
};

#[derive(Default)]
pub(super) struct Queue {
    submissions: BTreeMap<Digest, Submission>,
    last_start: Option<Digest>,
    placements: Placements,
    copies: Copies,
}

#[derive(Default)]
struct Placements {
    steers: BTreeMap<u64, SteerPlacement>,
    inputs: BTreeMap<u64, InputDelivery>,
    results: Vec<PendingAppend>,
    unproved: bool,
}

#[derive(Default)]
struct Submission {
    send: Option<Send>,
    order: Option<Digest>,
    duplicate_order: bool,
    start: Option<Start>,
    delivered: bool,
    end: Option<End>,
    ambiguous: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Send {
    body: Digest,
    id: Option<Digest>,
}

#[derive(Clone, Copy)]
struct End {
    body: Digest,
    kind: EndKind,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum EndKind {
    Retracted,
    Unknown,
    ExpiredOrSuperseded,
    Known,
}

impl EndKind {
    fn reason(reason: Option<&serde_json::Value>) -> Self {
        match reason.and_then(|reason| SendEndReason::from_stored(reason).ok()) {
            None | Some(SendEndReason::DeliveryUnknown) => Self::Unknown,
            Some(SendEndReason::Expired | SendEndReason::Superseded { .. }) => {
                Self::ExpiredOrSuperseded
            }
            Some(_) => Self::Known,
        }
    }
}

impl Queue {
    pub(super) fn accept_restored(
        &mut self,
        seq: u64,
        record: &Record,
        key: &Digest,
        copied: bool,
    ) {
        self.accept(seq, record, key, copied, true);
    }

    pub(super) fn accept_incoming(
        &mut self,
        seq: u64,
        record: &Record,
        key: &Digest,
        copied: bool,
    ) {
        self.accept(seq, record, key, copied, false);
    }

    fn accept(&mut self, seq: u64, record: &Record, key: &Digest, copied: bool, restored: bool) {
        let id = submission_id(record).map(digest);
        let tracked = id.is_some_and(|id| restored || self.submissions.contains_key(&id));
        let boundary =
            !copied && matches!(record, Record::RunStart(_)) && self.last_start.is_some();
        let steer = restored && matches!(record, Record::Steer(steer) if !steer.input.is_empty());
        self.copies
            .observe(seq, record, key, copied, tracked || boundary || steer);
        if copied {
            return;
        }
        if !restored && matches!(record, Record::RunStart(_)) {
            // Every run bounds the preceding start, even if it did not come from a queue.
            if let Some(start) = self
                .last_start
                .take()
                .and_then(|id| self.submissions.get_mut(&id))
                .and_then(|state| state.start.as_mut())
            {
                start.next = Some(seq);
            }
        }
        if let Record::Steer(steer) = record {
            if restored && !steer.input.is_empty() {
                self.placements
                    .steers
                    .insert(seq, SteerPlacement::new(steer, key));
            }
            return;
        }
        let Some(id) = id else {
            return;
        };
        let state = if restored {
            self.submissions.entry(id).or_default()
        } else if let Some(state) = self.submissions.get_mut(&id) {
            state
        } else {
            return;
        };
        match record {
            Record::QueuedSend(send) => {
                state.ambiguous |= state
                    .send
                    .replace(Send {
                        body: content(record, key),
                        id: send.send_id.as_deref().map(digest),
                    })
                    .is_some();
            }
            Record::DeliveryOrdered(_) => {
                state.duplicate_order |= state.order.replace(content(record, key)).is_some();
            }
            Record::RunStart(start) => {
                state.ambiguous |= state
                    .start
                    .replace(Start {
                        seq,
                        next: None,
                        run: digest(&start.run_id),
                        send_id: start.send_id.as_deref().map(digest),
                    })
                    .is_some();
                if !restored {
                    self.last_start = Some(id);
                }
            }
            Record::Retraction(end) => {
                let kind = match &end.ended {
                    Some(ended) => EndKind::reason(Some(&ended.reason)),
                    None if end.failure.is_some() => EndKind::Known,
                    None => EndKind::Retracted,
                };
                state.end(kind, record, key);
            }
            Record::SendEnded(end) => {
                state.end(EndKind::reason(end.reason.as_ref()), record, key);
            }
            Record::Delivery(delivery) => {
                state.ambiguous |= std::mem::replace(&mut state.delivered, true);
                self.placements.delivery(seq, delivery, key);
            }
            _ => unreachable!("only submission records reach the queue"),
        }
    }

    pub(super) fn incoming(&self) -> Self {
        Self {
            submissions: self
                .submissions
                .iter()
                .filter(|(_, state)| state.needs_proof())
                .map(|(&id, _)| (id, Submission::default()))
                .collect(),
            ..Self::default()
        }
    }

    pub(super) fn settled(&self) -> bool {
        !self.copies.disagrees
            && self.submissions.values().all(|state| {
                state.consistent()
                    && (!state.needs_proof() || (state.send.is_some() && !state.duplicate_order))
                    && (state.send.is_none() || state.outcomes() == 1)
            })
    }

    pub(super) async fn prove_incoming(
        self,
        restored: &Self,
        own_part: bool,
        view: &SessionView<MemoryBackend>,
        key: &Digest,
    ) -> Result<bool, Error> {
        if self.copies.disagrees {
            return Ok(false);
        }
        let mut starts = BTreeMap::new();
        for (id, incoming) in &self.submissions {
            let local = &restored.submissions[id];
            if !incoming.proves(local, own_part) {
                return Ok(false);
            }
            if let Some(start) = incoming.start {
                starts.insert(
                    start.seq,
                    RunPlacement {
                        start,
                        placed: false,
                        cut: false,
                    },
                );
            }
        }
        self.placements
            .prove(view, key, &self.submissions, None, starts)
            .await
    }

    pub(super) async fn prove_placements(
        &mut self,
        view: &SessionView<MemoryBackend>,
        key: &Digest,
        entries: &BTreeMap<u64, EntryEvidence>,
    ) -> Result<bool, Error> {
        std::mem::take(&mut self.placements)
            .prove(view, key, &self.submissions, Some(entries), BTreeMap::new())
            .await
    }
}

fn submission_id(record: &Record) -> Option<&str> {
    match record {
        Record::QueuedSend(send) => Some(&send.submission_id),
        Record::DeliveryOrdered(order) => Some(&order.submission_id),
        Record::RunStart(start) => start.submission_id.as_deref(),
        Record::Retraction(end) => Some(&end.submission_id),
        Record::SendEnded(end) => Some(&end.submission_id),
        Record::Delivery(delivery) => Some(&delivery.submission_id),
        _ => None,
    }
}

#[derive(Default)]
struct Copies {
    bodies: BTreeMap<u64, Digest>,
    disagrees: bool,
}

impl Copies {
    fn observe(&mut self, seq: u64, record: &Record, key: &Digest, copied: bool, relevant: bool) {
        if copied {
            let first = self.bodies.get(&seq);
            if relevant || first.is_some() {
                self.disagrees |= first != Some(&content(record, key));
            }
        } else if relevant {
            self.bodies.insert(seq, content(record, key));
        }
    }
}

impl Submission {
    fn end(&mut self, kind: EndKind, record: &Record, key: &Digest) {
        self.ambiguous |= self
            .end
            .replace(End {
                kind,
                body: content(record, key),
            })
            .is_some();
    }

    fn outcomes(&self) -> usize {
        usize::from(self.end.is_some())
            + usize::from(self.start.is_some())
            + usize::from(self.delivered)
    }

    fn consistent(&self) -> bool {
        !self.ambiguous && self.outcomes() <= 1 && (!self.delivered || self.send.is_some())
    }

    fn needs_proof(&self) -> bool {
        self.end
            .is_some_and(|end| matches!(end.kind, EndKind::Retracted | EndKind::Unknown))
    }

    fn proves(&self, restored: &Self, own_part: bool) -> bool {
        let Some(send) = self.send else {
            return false;
        };
        if !self.consistent()
            || self.duplicate_order
            || Some(send) != restored.send
            || self.order != restored.order
        {
            return false;
        }
        let Some(end) = restored.end else {
            return false;
        };
        if end.kind == EndKind::Unknown {
            // An uncertain end is evidence only when the exact same outcome was kept.
            return self.end.is_some_and(|incoming| incoming.body == end.body);
        }
        if let Some(end) = self.end {
            return matches!(end.kind, EndKind::Retracted | EndKind::ExpiredOrSuperseded);
        }
        if let Some(start) = self.start {
            return start
                .send_id
                .zip(send.id)
                .is_none_or(|(started, queued)| started == queued);
        }
        self.delivered || own_part
    }
}

#[derive(Clone, Copy)]
struct Start {
    seq: u64,
    next: Option<u64>,
    run: Digest,
    send_id: Option<Digest>,
}

struct RunPlacement {
    start: Start,
    placed: bool,
    cut: bool,
}

fn run_at(starts: &mut BTreeMap<u64, RunPlacement>, seq: u64) -> Option<&mut RunPlacement> {
    let (_, run) = starts.range_mut(..seq).next_back()?;
    run.start.next.is_none_or(|next| seq < next).then_some(run)
}

impl Placements {
    fn delivery(&mut self, seq: u64, delivery: &Delivery, key: &Digest) {
        match delivery.mode.as_str() {
            "steer" | "turn_system" if !delivery.input.is_empty() => {
                self.inputs.insert(seq, InputDelivery::new(delivery, key));
            }
            "tool_result" => match PendingAppend::new(delivery) {
                Some(pending) => self.results.push(pending),
                None => self.unproved = true,
            },
            _ => self.unproved = true,
        }
    }

    async fn prove(
        mut self,
        view: &SessionView<MemoryBackend>,
        key: &Digest,
        submissions: &BTreeMap<Digest, Submission>,
        entries: Option<&BTreeMap<u64, EntryEvidence>>,
        mut starts: BTreeMap<u64, RunPlacement>,
    ) -> Result<bool, Error> {
        if self.unproved {
            return Ok(false);
        }
        if self.steers.is_empty()
            && self.inputs.is_empty()
            && self.results.is_empty()
            && starts.is_empty()
        {
            return Ok(true);
        }
        let mut results = ResultPlacements::default();
        for pending in self.results {
            let Some(send) = submissions[&pending.submission].send else {
                return Ok(false);
            };
            if !results.expect(send.id.unwrap_or(pending.submission), pending) {
                return Ok(false);
            }
        }
        let mut media = BTreeMap::new();
        let relevant: BTreeSet<_> = self.inputs.values().map(|input| input.submission).collect();
        let sends: BTreeSet<_> = results.appends.keys().map(|(_, _, send)| *send).collect();
        let mut claimants: BTreeMap<Digest, BTreeSet<Digest>> = BTreeMap::new();
        if !relevant.is_empty() || !sends.is_empty() {
            visit_with_copies(view, |_, record, copied| {
                if let Record::QueuedSend(send) = record {
                    let submission = digest(&send.submission_id);
                    let id = send.send_id.as_deref().map_or(submission, digest);
                    if !copied && relevant.contains(&submission) {
                        media.insert(submission, index_media(record));
                    }
                    // Even a conflicting copy cannot make an overlapping claim unambiguous.
                    if sends.contains(&id) {
                        claimants.entry(submission).or_default().insert(id);
                    }
                }
            })
            .await?;
        }
        let mut fold = Ordinals::new(view.head());
        let mut mids = Mids::default();
        let mut copies = Copies::default();
        let mut shared_append = false;
        visit_with_copies(view, |seq, record, copied| {
            if record.stream() != Stream::Transcript {
                let mut competitor = false;
                let cut = match record {
                    Record::TranscriptReverted(revert) => Some(revert.from_seq),
                    Record::RecoveryCut(cut) => cut.transcript_from,
                    Record::Delivery(delivery) if delivery.mode == "tool_result" => {
                        competitor = results.has_competitor(delivery, &claimants);
                        None
                    }
                    _ => None,
                };
                let cut = cut.and_then(|seq| run_at(&mut starts, seq));
                copies.observe(seq, record, key, copied, competitor || cut.is_some());
                if !copied {
                    shared_append |= competitor;
                    if let Some(run) = cut {
                        run.cut = true;
                    }
                }
                return;
            }
            if copied {
                return;
            }
            let before = fold.placed();
            fold.apply(record);
            let ordinal = fold.placed();
            if let Record::Input(input) = record {
                if input.placement == Placement::RunInput {
                    if let Some(run) = run_at(&mut starts, seq) {
                        run.placed |= run.start.run == digest(&input.run_id);
                    }
                }
                if let Some(steer) = input.receipt_seq.and_then(|seq| self.steers.get_mut(&seq)) {
                    steer.place(input, key);
                }
                if let Some(delivery) = input.receipt_seq.and_then(|seq| self.inputs.get_mut(&seq))
                {
                    delivery.place(
                        input,
                        key,
                        media.get(&delivery.submission),
                        ordinal,
                        &mut mids,
                    );
                }
            }
            results.observe(record, before, ordinal, &mut mids);
        })
        .await?;
        let placed = !shared_append
            && !copies.disagrees
            && starts.values().all(|run| run.placed && !run.cut)
            && self.steers.values().all(|steer| steer.messages.complete())
            && self
                .inputs
                .values()
                .all(|delivery| delivery.messages.complete())
            && results.complete();
        Ok(placed && mids.complete(view, entries).await?)
    }
}

#[derive(Default)]
struct Mids {
    required: BTreeMap<u64, (Digest, Option<Digest>)>,
    conflicting: bool,
}

impl Mids {
    fn require(&mut self, ordinal: u64, mid: Option<Digest>) {
        if let Some(mid) = mid {
            self.conflicting |= self
                .required
                .insert(ordinal, (mid, None))
                .is_some_and(|(previous, _)| previous != mid);
        }
    }

    async fn complete(
        mut self,
        view: &SessionView<MemoryBackend>,
        entries: Option<&BTreeMap<u64, EntryEvidence>>,
    ) -> Result<bool, Error> {
        if self.conflicting || self.required.is_empty() {
            return Ok(!self.conflicting);
        }
        if let Some(entries) = entries {
            return Ok(self.required.iter().all(|(ordinal, (expected, _))| {
                entries
                    .get(ordinal)
                    .is_some_and(|entry| entry.mid == *expected)
            }));
        }
        // The last EntryFacts for a message supply its ID. Keep IDs only for ordinals that
        // a delivery has to prove, not for the whole incoming transcript.
        visit_once(view, |_, record| {
            if let Record::EntryFacts(facts) = record {
                if let Some((_, actual)) = self.required.get_mut(&facts.ordinal) {
                    *actual = Some(digest(&facts.mid));
                }
            }
        })
        .await?;
        Ok(self
            .required
            .values()
            .all(|(expected, actual)| *actual == Some(*expected)))
    }
}

/// Compares copies in placement order without keeping either message body.
struct Messages {
    expected: Vec<Digest>,
    placed: usize,
    differs: bool,
}

impl Messages {
    fn new(expected: impl Iterator<Item = Digest>) -> Self {
        Self {
            expected: expected.collect(),
            placed: 0,
            differs: false,
        }
    }

    fn place(&mut self, actual: Digest, links_match: bool) {
        self.differs |= !links_match || self.expected.get(self.placed) != Some(&actual);
        self.placed += 1;
    }

    fn complete(&self) -> bool {
        !self.differs && self.placed == self.expected.len()
    }
}

fn message_content(message: Arc<Message>, pruned: Vec<PrunedOpaque>, key: &Digest) -> Digest {
    // Delivery transforms can change the queued payload. Compare the placed Input with the
    // message the receipt actually lists, not its placement metadata or opaque data before a cut.
    content(
        &Record::Input(Input {
            run_id: String::new(),
            placement: Placement::Imported,
            message,
            written_at_ms: None,
            submission_id: None,
            notice: None,
            tags_v1: None,
            receipt_seq: None,
            pruned,
            media: Vec::new(),
        }),
        key,
    )
}

fn placed_content(input: &Input, key: &Digest) -> Digest {
    message_content(Arc::clone(&input.message), input.pruned.clone(), key)
}

struct SteerPlacement {
    messages: Messages,
    run: Option<Digest>,
}

impl SteerPlacement {
    fn new(steer: &Steer, key: &Digest) -> Self {
        let mut media: BTreeMap<u32, Sha256> = BTreeMap::new();
        let mut out_of_range = false;
        for stored in &steer.media {
            if stored.message as usize >= steer.input.len() {
                out_of_range = true;
                continue;
            }
            media
                .entry(stored.message)
                .or_default()
                .update(media_entry(&InputMedia {
                    block: stored.block,
                    part: stored.part,
                    log: stored.log,
                    generation: stored.generation,
                    seq: stored.seq,
                }));
        }
        let mut messages = Messages::new(steer.input.iter().enumerate().map(|(index, message)| {
            let message = message_content(Arc::new(message.clone()), Vec::new(), key);
            with_media(message, media.remove(&(index as u32)).unwrap_or_default())
        }));
        messages.differs = out_of_range;
        Self {
            messages,
            run: None,
        }
    }

    fn place(&mut self, input: &Input, key: &Digest) {
        let run = digest(&input.run_id);
        let same_run = *self.run.get_or_insert(run) == run;
        let mut media = Sha256::new();
        for stored in &input.media {
            media.update(media_entry(stored));
        }
        self.messages.place(
            with_media(placed_content(input, key), media),
            input.placement == Placement::Steer && same_run,
        );
    }
}

fn media_entry(media: &InputMedia) -> Digest {
    digest(media.encode())
}

fn with_media(message: Digest, mut media: Sha256) -> Digest {
    media.update(message);
    media.finalize().into()
}

type Object = (Id128, Id128, u64);
type Media = BTreeMap<Digest, BTreeSet<Object>>;

fn index_media(record: &Record) -> Media {
    let mut media = Media::new();
    for (sha256, object) in stored_media(record) {
        media.entry(digest(sha256)).or_default().insert((
            object.log,
            object.generation,
            object.seq,
        ));
    }
    media
}

fn media_matches(input: &Input, media: &Media) -> bool {
    let actual: BTreeMap<_, _> = input
        .media
        .iter()
        .map(|stored| {
            (
                (stored.block, stored.part),
                (stored.log, stored.generation, stored.seq),
            )
        })
        .collect();
    if actual.len() != input.media.len() {
        return false;
    }
    let mut expected = 0;
    for (block, part, medium) in message_media(&input.message) {
        if let Some(objects) = media.get(&digest(&medium.sha256)) {
            expected += 1;
            if !actual
                .get(&(block, part))
                .is_some_and(|object| objects.contains(object))
            {
                return false;
            }
        }
    }
    actual.len() == expected
}

struct InputDelivery {
    submission: Digest,
    run: Digest,
    placement: Placement,
    mid: Option<Digest>,
    messages: Messages,
}

impl InputDelivery {
    fn new(delivery: &Delivery, key: &Digest) -> Self {
        Self {
            submission: digest(&delivery.submission_id),
            run: digest(&delivery.run_id),
            placement: if delivery.mode == "steer" {
                Placement::Delivered
            } else {
                Placement::DeliveredTurnSystem
            },
            mid: delivery
                .message
                .as_ref()
                .and_then(|message| message.mid.as_deref().map(digest)),
            messages: Messages::new(
                delivery
                    .input
                    .iter()
                    .map(|message| message_content(Arc::new(message.clone()), Vec::new(), key)),
            ),
        }
    }

    fn place(
        &mut self,
        input: &Input,
        key: &Digest,
        media: Option<&Media>,
        ordinal: u64,
        mids: &mut Mids,
    ) {
        if self.messages.placed == 0 {
            mids.require(ordinal, self.mid);
        }
        self.messages.place(
            placed_content(input, key),
            input.placement == self.placement
                && input.submission_id.as_deref().map(digest) == Some(self.submission)
                && digest(&input.run_id) == self.run
                && media.is_some_and(|media| media_matches(input, media)),
        );
    }
}

type Call = (Digest, Digest);

struct PendingAppend {
    submission: Digest,
    call: Call,
    text: Digest,
    mid: Option<Digest>,
    call_key: Option<Digest>,
    found: bool,
    unproved: bool,
}

impl PendingAppend {
    fn new(delivery: &Delivery) -> Option<Self> {
        let message = delivery.message.as_ref();
        Some(Self {
            submission: digest(&delivery.submission_id),
            call: (
                digest(&delivery.run_id),
                digest(&delivery.tool_call_id.as_ref()?.0),
            ),
            text: digest(delivery.appended_text.as_ref()?),
            mid: message.and_then(|message| message.mid.as_deref().map(digest)),
            call_key: message.and_then(|message| message.call_key.as_deref().map(digest)),
            found: false,
            unproved: false,
        })
    }

    fn place(&mut self, append: &ResultAppend, ordinal: Option<u64>, mids: &mut Mids) {
        self.unproved |= self.found
            || ordinal.is_none()
            || self.call_key.is_some_and(|key| {
                append
                    .ride
                    .as_ref()
                    .is_none_or(|ride| digest(&ride.call_key) != key)
            });
        if let Some(ordinal) = ordinal {
            mids.require(ordinal, self.mid);
        }
        self.found = true;
    }
}

#[derive(Default)]
struct ResultPlacements {
    appends: BTreeMap<(Call, Digest, Digest), PendingAppend>,
    carriers: BTreeMap<Digest, Option<Carrier>>,
    open_run: Option<Digest>,
    pending: BTreeMap<Digest, bool>,
}

#[derive(Clone, Copy)]
struct Carrier {
    run: Digest,
    ordinal: u64,
}

impl ResultPlacements {
    fn has_competitor(
        &self,
        delivery: &Delivery,
        claimants: &BTreeMap<Digest, BTreeSet<Digest>>,
    ) -> bool {
        let submission = digest(&delivery.submission_id);
        let (Some(sends), Some(call), Some(text)) = (
            claimants.get(&submission),
            &delivery.tool_call_id,
            &delivery.appended_text,
        ) else {
            return false;
        };
        let call = (digest(&delivery.run_id), digest(&call.0));
        let text = digest(text);
        // Even a delivery unrelated to the restored queue cannot claim the same append.
        sends.iter().any(|send| {
            self.appends
                .get(&(call, text, *send))
                .is_some_and(|pending| pending.submission != submission)
        })
    }

    fn expect(&mut self, send: Digest, pending: PendingAppend) -> bool {
        self.carriers.insert(pending.call.1, None);
        // Two receipts with the same append key would claim the same transcript record.
        match self.appends.entry((pending.call, pending.text, send)) {
            Entry::Vacant(entry) => {
                entry.insert(pending);
                true
            }
            Entry::Occupied(_) => false,
        }
    }

    fn observe(&mut self, record: &Record, before: u64, placed: u64, mids: &mut Mids) {
        if self.appends.is_empty() {
            return;
        }
        match record {
            Record::Assistant(assistant) => {
                self.pending.clear();
                self.open_run = Some(digest(&assistant.run_id));
            }
            Record::Input(_) => {
                self.pending.clear();
                self.open_run = None;
            }
            Record::ToolReply(reply) => {
                let id = digest(&reply.result.tool_call_id.0);
                if self.carriers.contains_key(&id) {
                    *self.pending.entry(id).or_insert(true) &=
                        self.open_run == Some(digest(&reply.run_id));
                }
                if before != placed {
                    // Conversation attaches an append to the newest placed caller by call ID,
                    // regardless of run. An unfinished turn has not yet replaced that caller.
                    for (id, matching_run) in std::mem::take(&mut self.pending) {
                        let carrier = self.open_run.filter(|_| matching_run).map(|run| Carrier {
                            run,
                            ordinal: placed,
                        });
                        self.carriers.insert(id, carrier);
                    }
                }
            }
            Record::ResultAppend(append) => {
                let Some(send) = append.send_id.as_deref() else {
                    return;
                };
                let call = (digest(&append.run_id), digest(&append.tool_call_id.0));
                if let Some(proof) =
                    self.appends
                        .get_mut(&(call, digest(&append.text), digest(send)))
                {
                    let ordinal = self.carriers[&call.1]
                        .filter(|carrier| carrier.run == call.0)
                        .map(|carrier| carrier.ordinal);
                    proof.place(append, ordinal, mids);
                }
            }
            _ => {}
        }
    }

    fn complete(&self) -> bool {
        self.appends
            .values()
            .all(|append| append.found && !append.unproved)
    }
}
