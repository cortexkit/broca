//! A stand-in for Engram's session door: the streams of one computer, and the cuts that take them
//! to another one through the hub.
//!
//! It isn't Engram. It answers the calls that broca makes, and the cut calls that the mover makes
//! around them, by Engram's written contract (`SESSION_WRITER_CONTRACT.md` at the tag
//! `engram-session-door-v1.2`). Engram's own recorded requests and replies are asked of it in
//! [`it_answers_as_engram_did_when_it_was_recorded`], so that the two can't drift apart unnoticed.
//!
//! What it leaves out: the cloud backup with its leases, archives, calling a cut off, damaged or
//! missing history, and the time that an upload or a takeover takes. A seal here is ready at once,
//! and so is a takeover, which gets no key and no manifest digest. The recorded samples say
//! nothing about the `cut.` calls, so those follow the contract's text alone.
use super::super::*;
use super::{hex, unhex};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// What Engram answers instead of a result.
#[derive(Debug)]
pub(super) struct Refusal {
    pub(super) code: &'static str,
    pub(super) message: String,
    pub(super) detail: Option<Value>,
}

fn refuse(code: &'static str) -> Refusal {
    Refusal {
        code,
        message: code.into(),
        detail: None,
    }
}

fn refuse_with(code: &'static str, detail: Value) -> Refusal {
    Refusal {
        detail: Some(detail),
        ..refuse(code)
    }
}

fn invalid(field: &str) -> Refusal {
    Refusal {
        message: format!("parameter {field} is missing or malformed"),
        ..refuse_with("invalid_request", json!({"field": field}))
    }
}

/// One module's stream in one session.
#[derive(Default)]
struct Stream {
    /// The stream from its very beginning. What lies below the floor is kept only to work out
    /// digests; no call answers it.
    bytes: Vec<u8>,
    /// Where each admitted record ends.
    ends: BTreeSet<u64>,
    /// Where the bytes begin that can still be read.
    floor: u64,
}

impl Stream {
    fn end(&self) -> u64 {
        self.bytes.len() as u64
    }

    fn page(&self, from: u64, limit: u64) -> Result<Value, Refusal> {
        if limit > MAX_CALL_BYTES as u64 {
            return Err(refuse_with(
                "record_too_large",
                json!({"cap": MAX_CALL_BYTES}),
            ));
        }
        if from > self.end() {
            return Err(self.past_the_end());
        }
        if from < self.floor {
            return Err(self.below_the_floor());
        }
        let to = self.end().min(from + limit);
        let bytes = hex(&self.bytes[from as usize..to as usize]);
        Ok(json!({"bytes": bytes, "fromOffset": from, "endOffset": to, "streamEnd": self.end()}))
    }

    fn past_the_end(&self) -> Refusal {
        refuse_with("offset_out_of_range", json!({"streamEnd": self.end()}))
    }

    fn below_the_floor(&self) -> Refusal {
        refuse_with("below_floor", json!({"floor": self.floor}))
    }

    /// The SHA-256 state at the floor, from which a reader goes on.
    fn midstate(&self) -> Value {
        let state = midstate(&self.bytes[..self.floor as usize]);
        json!({"chaining": state.chaining, "tail": state.tail})
    }

    fn digest(&self, end: u64) -> String {
        broca_records::move_fence::digest(&self.bytes[..end as usize])
    }
}

/// A stream as a cut froze it. This is also what the hub carries.
#[derive(Clone, Serialize, Deserialize)]
struct Frozen {
    session: String,
    stream: String,
    bytes: String,
    ends: BTreeSet<u64>,
    floor: u64,
}

impl Frozen {
    fn stream(&self) -> Stream {
        Stream {
            bytes: unhex(&self.bytes),
            ends: self.ends.clone(),
            floor: self.floor,
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Manifest {
    author: String,
    receiver: String,
    items: Vec<Frozen>,
}

/// How far a cut is on one computer: `Sealed` and `HandedOff` where it leaves, `Taken` and
/// `Accepted` where it arrives.
#[derive(Clone, Copy, PartialEq)]
enum Step {
    Sealed,
    HandedOff,
    Taken,
    Accepted,
    Released,
}

struct Cut {
    step: Step,
    items: Vec<Frozen>,
}

impl Cut {
    fn names(&self, session: &str) -> bool {
        self.items.iter().any(|item| item.session == session)
    }
}

/// The session door of one computer.
pub(super) struct Door {
    /// The computer's id on the hub.
    computer: String,
    /// The folder that stands for the hub, which both computers reach.
    hub: PathBuf,
    streams: BTreeMap<(String, String), Stream>,
    cuts: BTreeMap<String, Cut>,
    /// The sessions that went to another computer and didn't come back.
    handed_off: BTreeSet<String>,
    /// Every discard that was asked for, with what came of it.
    discards: Vec<Value>,
}

impl Door {
    pub(super) fn new(computer: String, hub: PathBuf) -> Self {
        Self {
            computer,
            hub,
            streams: BTreeMap::new(),
            cuts: BTreeMap::new(),
            handed_off: BTreeSet::new(),
            discards: Vec::new(),
        }
    }

    /// What the module `caller` is answered. Its name says which stream of a session is its own.
    pub(super) fn call(
        &mut self,
        caller: &str,
        method: &str,
        params: &Value,
    ) -> Result<Value, Refusal> {
        if method.starts_with("cut.") || method.starts_with("stand_in.") {
            if caller != "entorhinal" {
                return Err(refuse("caller_forbidden"));
            }
            return self.mover(method, params);
        }
        let session = params["sessionRef"]
            .as_str()
            .filter(|session| contract::refs::is_session_ref(session))
            .ok_or_else(|| invalid("sessionRef"))?
            .to_owned();
        let own = (session, format!("reserved:{caller}"));
        match method {
            "session.offsets" => {
                let end = self.streams.get(&own).map_or(0, Stream::end);
                Ok(json!({"durableOffset": end, "cloudOffset": 0, "cloudBackup": false}))
            }
            "session.admit" => self.admit(own, params),
            "session.read" => self.read(&own, params),
            "session.digest" => {
                let nothing = Stream::default();
                let stream = self.streams.get(&own).unwrap_or(&nothing);
                let end = match params.get("end") {
                    None => stream.end(),
                    Some(end) => end.as_u64().ok_or_else(|| invalid("end"))?,
                };
                if end > stream.end() {
                    return Err(stream.past_the_end());
                }
                if end < stream.floor {
                    return Err(stream.below_the_floor());
                }
                if end != 0 && end != stream.floor && !stream.ends.contains(&end) {
                    return Err(refuse("digest_unindexed"));
                }
                Ok(
                    json!({"end": end, "digest": stream.digest(end), "floor": stream.floor,
                    "midstate": stream.midstate()}),
                )
            }
            "session.discard" => {
                let answer = self.discard(&own);
                self.discards.push(json!({"sessionRef": own.0, "caller": caller,
                    "answer": answer.as_ref().map_or_else(|refusal| json!(refusal.code), |floor| json!(floor))}));
                answer.map(|floor| json!({"floor": floor}))
            }
            other => panic!("the stand-in doesn't know {other}"),
        }
    }

    fn admit(&mut self, own: (String, String), params: &Value) -> Result<Value, Refusal> {
        let from = params["fromOffset"]
            .as_u64()
            .ok_or_else(|| invalid("fromOffset"))?;
        let bytes = unhex(params["bytes"].as_str().ok_or_else(|| invalid("bytes"))?);
        if bytes.len() > MAX_CALL_BYTES {
            return Err(refuse_with(
                "record_too_large",
                json!({"cap": MAX_CALL_BYTES}),
            ));
        }
        let leaving = |cut: &Cut| cut.step == Step::Sealed && cut.names(&own.0);
        if self.arriving(&own.0) || self.cuts.values().any(leaving) {
            return Err(refuse("cut_pending_handoff"));
        }
        if self.handed_off.contains(&own.0) {
            return Err(refuse("container_handed_off"));
        }
        let stream = self.streams.entry(own).or_default();
        if from != stream.end() {
            return Err(refuse_with(
                "offset_mismatch",
                json!({"expectedOffset": stream.end()}),
            ));
        }
        stream.bytes.extend_from_slice(&bytes);
        stream.ends.insert(stream.end());
        Ok(json!({"durableOffset": stream.end(), "cloudOffset": 0}))
    }

    fn read(&self, own: &(String, String), params: &Value) -> Result<Value, Refusal> {
        let number = |name: &str| params[name].as_u64().ok_or_else(|| invalid(name));
        let (from, limit) = (number("fromOffset")?, number("limit")?);
        let Some(id) = params.get("cutId") else {
            let nothing = Stream::default();
            let stream = self.streams.get(own).unwrap_or(&nothing);
            return stream.page(from, limit);
        };
        let id = id.as_str().ok_or_else(|| invalid("cutId"))?;
        let cut = self
            .cuts
            .get(id)
            .ok_or_else(|| refuse("cut_not_published"))?;
        if cut.step == Step::Released {
            return Err(refuse("cut_takeover_closed"));
        }
        let item = cut
            .items
            .iter()
            .find(|item| (&item.session, &item.stream) == (&own.0, &own.1))
            .ok_or_else(|| refuse("cut_item_missing"))?;
        let stream = item.stream();
        let mut page = stream.page(from, limit)?;
        page["digest"] = json!(stream.digest(stream.end()));
        page["floor"] = json!(stream.floor);
        page["midstate"] = stream.midstate();
        Ok(page)
    }

    fn discard(&mut self, own: &(String, String)) -> Result<u64, Refusal> {
        let Some(stream) = self.streams.get_mut(own) else {
            return Ok(0);
        };
        if stream.floor < stream.end() {
            let reserves = |cut: &Cut| cut.step != Step::Released && cut.names(&own.0);
            if self.cuts.values().any(reserves) {
                return Err(refuse("trim_cut_reserved"));
            }
            stream.floor = stream.end();
        }
        Ok(stream.floor)
    }

    /// Whether a cut brought the session here that nobody has accepted yet.
    fn arriving(&self, session: &str) -> bool {
        let arriving = |cut: &Cut| cut.step == Step::Taken && cut.names(session);
        self.cuts.values().any(arriving)
    }

    /// The calls that only the mover may make.
    fn mover(&mut self, method: &str, params: &Value) -> Result<Value, Refusal> {
        let text = |name: &str| {
            let given = params[name].as_str().ok_or_else(|| invalid(name));
            given.map(str::to_owned)
        };
        // Not a call of Engram's: what a test looks at to see what broca did.
        if method == "stand_in.stream" {
            let own = (text("sessionRef")?, text("stream")?);
            let stream = self.streams.get(&own).expect("the door has the stream");
            let of_it = |discard: &&Value| discard["sessionRef"] == own.0;
            let discards: Vec<_> = self.discards.iter().filter(of_it).collect();
            return Ok(json!({"bytes": hex(&stream.bytes), "floor": stream.floor,
                "discards": discards}));
        }
        let id = text("cutId")?;
        if method == "cut.seal" {
            return self.seal(id, &text("receiver")?, params);
        }
        if method == "cut.takeover" {
            return self.take_over(id, &text("author")?);
        }
        let cut = self.cuts.get_mut(&id).ok_or_else(|| refuse("not_found"))?;
        match (method, cut.step) {
            ("cut.read", Step::Released) => return Err(refuse("cut_not_published")),
            ("cut.read", _) => {
                let items = cut.items.iter().map(|item| {
                    let stream = item.stream();
                    json!({"sessionRef": item.session, "stream": item.stream, "floor": item.floor,
                        "endOffset": stream.end(), "digest": stream.digest(stream.end())})
                });
                return Ok(json!({"items": items.collect::<Vec<_>>()}));
            }
            ("cut.handoff", Step::Sealed) => {
                cut.step = Step::HandedOff;
                let sessions = cut.items.iter().map(|item| item.session.clone());
                self.handed_off.extend(sessions);
            }
            ("cut.accept", Step::Taken) => {
                cut.step = Step::Accepted;
                for item in &cut.items {
                    self.handed_off.remove(&item.session);
                }
            }
            ("cut.release", Step::Sealed) => return Err(refuse("cut_handoff_required")),
            ("cut.release", Step::Taken) => return Err(refuse("cut_takeover_incomplete")),
            ("cut.release", _) => cut.step = Step::Released,
            (method, _) => panic!("the stand-in doesn't take {method} at this step"),
        }
        Ok(json!({}))
    }

    /// Freezes the streams that the cut names, which have to be exactly what the door holds, and
    /// gives them to the hub.
    fn seal(&mut self, id: String, receiver: &str, params: &Value) -> Result<Value, Refusal> {
        assert!(!self.cuts.contains_key(&id), "every cut has a new id");
        let mut items = Vec::new();
        for item in params["items"].as_array().ok_or_else(|| invalid("items"))? {
            let own = (
                item["sessionRef"].as_str().unwrap().to_owned(),
                item["stream"].as_str().unwrap().to_owned(),
            );
            if self.handed_off.contains(&own.0) {
                return Err(refuse("container_handed_off"));
            }
            if self.arriving(&own.0) {
                return Err(refuse("cut_pending_handoff"));
            }
            let stream = self
                .streams
                .get(&own)
                .ok_or_else(|| refuse("cut_item_unknown"))?;
            if item["endOffset"] != stream.end() {
                return Err(refuse("cut_end_mismatch"));
            }
            if item["digest"] != stream.digest(stream.end()) {
                return Err(refuse("cut_digest_mismatch"));
            }
            items.push(Frozen {
                session: own.0,
                stream: own.1,
                bytes: hex(&stream.bytes),
                ends: stream.ends.clone(),
                floor: stream.floor,
            });
        }
        let named = |own: &(String, String)| {
            let mut items = items.iter();
            items.any(|item| (&item.session, &item.stream) == (&own.0, &own.1))
        };
        for own in self.streams.keys() {
            if items.iter().any(|item| item.session == own.0) && !named(own) {
                return Err(refuse("cut_container_incomplete"));
            }
        }
        let manifest = Manifest {
            author: self.computer.clone(),
            receiver: receiver.into(),
            items,
        };
        let bytes = serde_json::to_vec(&manifest).unwrap();
        std::fs::create_dir_all(&self.hub).unwrap();
        std::fs::write(self.hub.join(&id), bytes).unwrap();
        let (step, items) = (Step::Sealed, manifest.items);
        self.cuts.insert(id, Cut { step, items });
        Ok(json!({"state": "sealed"}))
    }

    /// Takes in what the hub holds of the cut. Each stream is then here as it was sealed, also
    /// where this computer had discarded some of it.
    fn take_over(&mut self, id: String, author: &str) -> Result<Value, Refusal> {
        assert!(
            !self.cuts.contains_key(&id),
            "a cut is taken over once, and elsewhere"
        );
        let bytes = std::fs::read(self.hub.join(&id)).expect("the hub has the cut");
        let manifest: Manifest = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            (manifest.author.as_str(), manifest.receiver.as_str()),
            (author, self.computer.as_str())
        );
        for item in &manifest.items {
            let own = (item.session.clone(), item.stream.clone());
            let sealed = item.stream();
            let here = self.streams.get(&own);
            if here.is_some_and(|here| !sealed.bytes.starts_with(&here.bytes)) {
                return Err(refuse("cut_import_conflict"));
            }
            self.streams.insert(own, sealed);
        }
        let (step, items) = (Step::Taken, manifest.items);
        self.cuts.insert(id, Cut { step, items });
        Ok(json!({"takeover": "taken"}))
    }
}

/// Engram's recorded samples, copied with their checksums (see the README beside them).
struct Recorded(PathBuf);

impl Recorded {
    fn open() -> Self {
        let folder = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/samples/engram-session-door-v1.2");
        let sums = std::fs::read_to_string(folder.join("SHA256SUMS")).unwrap();
        for line in sums.lines() {
            let (sum, name) = line.split_once("  ").unwrap();
            let bytes = std::fs::read(folder.join(name)).unwrap();
            assert_eq!(broca_records::move_fence::digest(&bytes), sum, "{name}");
        }
        Self(folder)
    }

    /// Asks `door` what the sample `name` asked of Engram, and compares the whole answer.
    fn ask(&self, door: &mut Door, caller: &str, name: &str) {
        let sample = std::fs::read(self.0.join(name)).unwrap();
        let sample: Value = serde_json::from_slice(&sample).unwrap();
        // The two sets of samples are laid out differently.
        let request = sample.get("request").unwrap_or(&sample);
        let expected = sample.get("reply").or(sample.get("error")).unwrap();
        let method = request["method"].as_str().unwrap();
        let answer = match door.call(caller, method, &request["params"]) {
            Ok(result) => json!({"result": result}),
            Err(refusal) => {
                let mut body = json!({"code": refusal.code, "message": refusal.message});
                if let Some(detail) = refusal.detail {
                    body["detail"] = detail;
                }
                body
            }
        };
        assert_eq!(answer, *expected, "{name}");
    }
}

/// Every sample that is about something the stand-in does, in the order in which Engram's tests
/// recorded them.
#[test]
fn it_answers_as_engram_did_when_it_was_recorded() {
    let recorded = Recorded::open();
    let hub = root("recorded-door-hub");
    let [here, elsewhere] = ["1", "2"].map(|digit| digit.repeat(32));
    let mut door = Door::new(here.clone(), hub.clone());
    let admit = |door: &mut Door, caller: &str, session: &str, from: usize, bytes: &[u8]| {
        let params = json!({"sessionRef": session, "fromOffset": from, "bytes": hex(bytes)});
        door.call(caller, "session.admit", &params).unwrap();
    };
    let seal = |door: &mut Door, receiver: &str, cut: &str, items: Value| {
        let params = json!({"cutId": cut, "receiver": receiver, "items": items});
        door.call("entorhinal", "cut.seal", &params).unwrap();
    };
    let item = |session: &str, stream: &str, bytes: &[u8]| {
        json!([{"sessionRef": session, "stream": stream, "endOffset": bytes.len(),
            "digest": broca_records::move_fence::digest(bytes)}])
    };

    let session = "0c".repeat(16);
    admit(&mut door, "basal", &session, 0, b"abc");
    admit(&mut door, "basal", &session, 3, b"defg");
    for name in [
        "read-mid-stream",
        "read-end",
        "read-out-of-range",
        "read-too-large",
        "read-invalid-session",
        "digest-durable-end",
        "digest-earlier-end",
        "digest-empty",
        "digest-out-of-range",
        "digest-unindexed",
        "discard-local-floor",
        "read-below-floor",
        "digest-below-floor",
    ] {
        let name = format!("engram-session-door-v1/{name}.json");
        recorded.ask(&mut door, "basal", &name);
    }

    let session = "21".repeat(16);
    admit(&mut door, "basal", &session, 0, b"abcdefg");
    let items = item(&session, "reserved:basal", b"abcdefg");
    seal(&mut door, &elsewhere, &"11".repeat(16), items);
    // A cut that came here and is over.
    let mut other = Door::new(elsewhere.clone(), hub);
    let over = "18".repeat(16);
    seal(&mut other, &here, &over, json!([]));
    for method in ["cut.takeover", "cut.accept", "cut.release"] {
        let params = json!({"cutId": over, "author": elsewhere});
        door.call("entorhinal", method, &params).unwrap();
    }
    for name in [
        "read-cut-page",
        "read-cut-not-published",
        "read-cut-item-missing",
        "read-cut-closed-released",
    ] {
        let name = format!("engram-session-door-v1/{name}.json");
        recorded.ask(&mut door, "basal", &name);
    }

    let discard = |door: &mut Door, caller: &str, name: &str| {
        recorded.ask(door, caller, &format!("session-discard-v1/{name}.json"));
    };
    discard(&mut door, "mc", "01-empty");
    admit(&mut door, "mc", &"01".repeat(16), 0, b"prefix");
    for name in [
        "02-populated",
        "03-repeated",
        "04-read-below-floor",
        "05-admit-at-end",
    ] {
        discard(&mut door, "mc", name);
    }
    let session = "02".repeat(16);
    admit(&mut door, "mc", &session, 0, b"bytes");
    let items = item(&session, "reserved:mc", b"bytes");
    seal(&mut door, &elsewhere, &"03".repeat(16), items);
    discard(&mut door, "mc", "06-cut-with-stream");
    discard(&mut door, "broca", "07-cut-without-stream");
    discard(&mut door, "mc", "09-invalid-session-ref");
}
